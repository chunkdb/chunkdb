// Statements on a sharded table (docs/reference/tables/range-statements.md):
// which range answers, every statement against a range that is here, frozen,
// ended or somewhere else, transactions, and what shows the table as one.

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog_feed.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "range_change.hpp"
#include "range_records.hpp"
#include "range_route.hpp"
#include "replication_cluster.hpp"
#include "replication_range_steps.hpp"
#include "store_manifest.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using Kind = TableUse::Kind;

// The group that gets the upper half.
const StoreId kOther = Number(0xbU);

void ExpectError(const std::string& reply, std::string_view code, std::string_view reason) {
    const auto want = "-ERR " + std::string(code) + " reason=" + std::string(reason) + " ";
    if (!reply.starts_with(want)) Expect(reply, want);
}

void ExpectFine(const std::string& statement, const std::string& reply) {
    if (!reply.empty() && reply.front() != '-') return;
    Expect(statement + ": " + reply, "a result");
}

void ExpectAbsent(const std::string& reply, std::string_view part) {
    if (reply.find(part) != std::string::npos) Expect(reply, "no " + std::string(part));
}

// A word and its value in a RESP map.
std::string Bulk(std::string_view text) { return "$" + std::to_string(text.size()) + "\r\n" + std::string(text) + "\r\n"; }
std::string Pair(std::string_view key, const std::string& value) { return Bulk(key) + value; }

TableUse UseOf(const cql::Statement& statement) { return TableUseOf(statement); }

void EveryStatementIsDecided() {
    const auto check = [](const std::string& line, Kind kind, bool writes = false, std::optional<RangeId> range = std::nullopt) {
        const auto parsed = cql::Parse(line);
        const auto use = UseOf(parsed.statement);
        if (use.kind != kind || use.writes != writes || use.range != range) Expect(line, "another decision");
        if (kind != Kind::kNone) assert(use.table != nullptr && *use.table == "world");
    };
    for (const std::string read : {"GET BLOCK 0 0 FROM world", "GET BLOCKS (0 0), (1 1) FROM world", "GET CHUNK 0 0 FROM world",
             "GET AREA 0 0 TO 1 1 FROM world", "GET BLOCKS 0 0 TO 1 1 FROM world", "EXPLAIN GET AREA 0 0 TO 1 1 FROM world",
             "AGGREGATE CHUNK 0 0 FROM world COUNT(*)", "SCAN CHUNKS FROM world", "WATCH world", "SHOW TABLE STATS world",
             "CHECK TABLE world", "GET BLOCKS FROM world WHERE n = 1"})
        check(read, Kind::kRange);
    for (const std::string named : {"SCAN CHUNKS FROM world RANGE 7 AREA 0 0 TO 1 1", "WATCH world RANGE 7 NO BEFORE",
             "SHOW TABLE STATS world RANGE 7", "CHECK TABLE world RANGE 7 CHUNK 0 0", "GET BLOCKS FROM world RANGE 7 WHERE n = 1"})
        check(named, Kind::kRange, false, 7U);
    for (const std::string write : {"SET BLOCK 0 0 IN world n = 1", "DELETE BLOCK 0 0 FROM world", "SET CHUNK 0 0 IN world $1",
             "SET CHUNKS IN world (0 0 $1)", "SET AREA 0 0 TO 1 1 IN world n = 1", "DELETE AREA 0 0 TO 1 1 FROM world",
             "COPY AREA 0 0 TO 1 1 FROM world INTO world AT 0 0", "MOVE AREA 0 0 TO 1 1 IN world AT 0 0"})
        check(write, Kind::kRange, true);
    check("DESCRIBE world", Kind::kTable);
    check("DESCRIBE world RANGE 7", Kind::kTable, false, 7U);
    check("SHOW SLOTS ON world", Kind::kTable);
    for (const std::string refused : {"ALTER TABLE world DROP COLUMN n", "ALTER TABLE world RENAME TO other", "DROP TABLE IF EXISTS world",
             "CREATE INDEX i ON world (n)", "DROP INDEX i ON world", "CREATE SLOT 's' ON world", "DROP SLOT 's' ON world",
             "WATCH world SLOT 's'", "WATCH world REPLICATION", "COMPACT TOMBSTONES world BEFORE 5", "RECOVER TABLE world",
             "PROMOTE TABLE world", "SWAP TABLES world, other", "RESTORE TABLE world FROM 'b'",
             "MIGRATE 'm' ALTER TABLE world DROP COLUMN n"})
        check(refused, Kind::kRefused);
    for (const std::string none : {"SHOW TABLES", "PING", "BEGIN", "COMMIT", "CREATE TABLE world (n u16)", "WATCH CATALOG",
             "WATCH AREA 0 0 TO 1 1", "GRANT READ ON world TO reader", "FLUSH WAL"})
        check(none, Kind::kNone);

    // Both tables count, and every step of a migration.
    const auto copy = cql::Parse("COPY AREA 0 0 TO 1 1 FROM plan INTO world AT 0 0");
    assert(*UseOf(copy.statement).other == "plan" && UseOf(copy.statement).right == Right::kWrite);
    const auto steps = cql::Parse("MIGRATE 'm' CREATE TABLE a (n u16); DROP TABLE world; ALTER TABLE b DROP COLUMN n");
    const auto use = UseOf(steps.statement);
    assert(use.kind == Kind::kRefused && *use.table == "world" && use.more.size() == 1U && *use.more[0] == "b");
}

void ChunksOfStatements() {
    GeometryConfig shape;
    shape.chunk_width_blocks = 4U;
    shape.chunk_height_blocks = 8U;
    GeometryConfig small;
    small.chunk_width_blocks = small.chunk_height_blocks = 2U;
    using Corners = std::pair<ChunkCoord, ChunkCoord>;
    const auto check = [&](const std::string& line, const std::optional<Corners>& want, bool named = true) {
        const auto parsed = cql::Parse(line);
        const bool plan = UseOf(parsed.statement).other != nullptr;
        NamedChunks expected{named, {}};
        if (want) expected.box = RangeBox{want->first, want->second};
        if (ChunksOf(parsed.statement, shape, plan ? small : shape) != expected) Expect(line, "other chunks");
    };
    check("GET BLOCK -1 8 FROM t", Corners{{-1, 1, 0}, {-1, 1, 0}});
    check("GET BLOCKS (0 0), (9 -1), (-5 3) FROM t", Corners{{-2, -1, 0}, {2, 0, 0}});
    check("SET CHUNKS IN t (3 4 $1), (-1 9 $2)", Corners{{-1, 4, 0}, {3, 9, 0}});
    check("GET BLOCKS 3 7 TO 4 8 FROM t", Corners{{0, 0, 0}, {1, 1, 0}});
    check("DELETE AREA AROUND 5 5 RADIUS 2 FROM t", Corners{{3, 3, 0}, {7, 7, 0}});
    check("AGGREGATE AREA AROUND 0 0 RADIUS 10 WITHIN 5 0 TO 9 9 FROM t COUNT(*)", Corners{{5, 0, 0}, {9, 8, 0}});
    // Nothing is selected, which every range can answer.
    check("GET AREA AROUND 0 0 RADIUS 10 WITHIN 9 9 TO 20 20 FROM t", std::nullopt);
    check("SCAN CHUNKS FROM t AREA 1 2 TO 3 4 AFTER -9 0", Corners{{1, 2, 0}, {3, 4, 0}});
    check("SCAN CHUNKS FROM t BLOCKS 0 0 TO 4 8", Corners{{0, 0, 0}, {1, 1, 0}});
    check("SCAN CHUNKS FROM t AFTER 0 0", std::nullopt, false);
    check("WATCH t AREA 0 0 TO 1 1, AREA 5 5 TO 6 6", Corners{{0, 0, 0}, {6, 6, 0}});
    check("WATCH t", std::nullopt, false);
    check("GET BLOCKS FROM t WHERE n = 1", std::nullopt, false);
    // The source and where its blocks go.
    check("COPY BLOCKS 0 0 TO 3 7 FROM t INTO t AT 7 0", Corners{{0, 0, 0}, {2, 0, 0}});
    check("MOVE AREA 0 0 TO 0 0 IN t AT -4 -8", Corners{{-1, -1, 0}, {0, 0, 0}});
    // Chunks of two sizes, and a ball whose corner counts although WITHIN cuts it off.
    check("COPY AREA 0 0 TO 1 1 FROM plan INTO t AT 0 0", Corners{{0, 0, 0}, {1, 1, 0}});
    check("COPY AREA AROUND 0 0 RADIUS 2 WITHIN 0 0 TO 2 2 FROM t INTO t AT 0 0", Corners{{0, 0, 0}, {4, 4, 0}});
    // What leaves int64 is left to the statement.
    check("COPY BLOCKS 0 0 TO 3 3 FROM t INTO t AT 9223372036854775807 0", Corners{{0, 0, 0}, {0, 0, 0}});

    const auto refused = [&](const std::string& line) {
        const auto parsed = cql::Parse(line);
        assert(Throws([&] { (void)ChunksOf(parsed.statement, shape, shape); }));
    };
    refused("GET BLOCK 0 0 0 FROM t");
    refused("GET AREA 1 0 TO 0 0 FROM t");
    refused("SCAN CHUNKS FROM t AREA 0 0 0 TO 1 1 1");
    shape.dims = 3U;
    shape.chunk_depth_blocks = 2U;
    check("GET BLOCK 0 0 -1 FROM t", Corners{{0, 0, -1}, {0, 0, -1}});
}

// One map over the space: range 1 ended and was divided at x = 8 into 2, which is
// here, and 3, which is in another group. Range 2 was divided at y = 0 later: 4 is
// here and frozen, and 5 is still copied.
void TheRangeOfChunks() {
    const auto own = Number(1U);
    RangeRecords records;
    records.cluster = ClusterRecord{};
    records.cluster->group = own;
    records.groups[kOther].endpoints.push_back("chunks://b.example:4242/");
    records.tables["world"].map = "terrain";
    records.tables["empty"].map = "void";
    const auto add = [&](RangeId id, const RangeBox& box, RangeState state, RangeId parent, RangeChangeId change) -> LocalRange& {
        LocalRange range;
        range.map = "terrain";
        range.box = box;
        range.state = state;
        range.parent = parent;
        range.change = change;
        return records.ranges[id] = range;
    };
    const auto [lower, upper] = SplitBox(RangeBox{}, 0U, kBorder);
    const auto [south, north] = SplitBox(lower, 1U, 0);
    add(1U, RangeBox{}, RangeState::kRetired, 0U, 1U).successors = {{2U, own, lower}, {3U, kOther, upper}};
    add(2U, lower, RangeState::kRetired, 1U, 2U).successors = {{4U, own, south}, {5U, own, north}};
    add(4U, south, RangeState::kServing, 2U, 2U);
    add(5U, north, RangeState::kImporting, 2U, 2U);

    std::optional<RangeRoutes> routes;
    const auto refresh = [&] { routes.emplace(std::make_shared<const RangeRecords>(records)); };
    const auto at = [](std::int64_t x0, std::int64_t y0, std::int64_t x1, std::int64_t y1) {
        return NamedChunks{true, RangeBox{{x0, y0, 0}, {x1, y1, 0}}};
    };
    const auto find = [&](const NamedChunks& chunks, std::optional<RangeId> range = std::nullopt, bool writes = false) {
        return routes->Find("world", own, chunks, range, writes);
    };
    const auto refusal = [&](const NamedChunks& chunks, std::optional<RangeId> range = std::nullopt, bool writes = false) {
        std::string text;
        try {
            (void)find(chunks, range, writes);
        } catch (const RangeRefusedError& error) {
            text = (error.busy() ? "BUSY " : "") + error.reason();
            for (const auto& [key, value] : error.fields()) text += " " + key + "=" + value;
        }
        return text;
    };
    const NamedChunks nothing{true, std::nullopt};
    const auto next = [&](RangeId range, const StoreId& group, const std::string& endpoint) {
        return std::to_string(range) + "@" + StoreIdHex(group) + "@" + endpoint;
    };
    const auto divided = "range_moved range=1 next=" + next(2U, own, "") + "," +
        next(3U, kOther, "chunks://b.example:4242/") + " axis=0 at=8";

    refresh();
    assert(find(at(0, -5, 7, -1)) == 4U && find(at(0, -5, 7, -1), 4U, true) == 4U && find({}, 4U) == 4U && find(nothing) == 4U);
    Expect(refusal({}), "range_required");
    // The last range that had all of these chunks knows the way.
    Expect(refusal(at(8, 0, 8, 0)), divided);
    Expect(refusal(at(0, -5, 9, -5)), divided);
    Expect(refusal(at(0, -5, 0, 5)),
        "range_moved range=2 next=" + next(4U, own, "") + "," + next(5U, own, "") + " axis=1 at=0");
    Expect(refusal({}, 1U), divided);
    // Its copy is not ready, here or by its name.
    Expect(refusal(at(0, 0, 0, 0)), "range_not_here");
    Expect(refusal({}, 5U), "range_not_here");
    Expect(refusal({}, 3U), "range_not_here");
    Expect(refusal(at(8, 0, 8, 0), 4U), "cross_range");
    const auto readable = routes->Readable("world", own);
    assert(readable == std::vector<RangeId>{4U} && routes->Reads(4U, own) && !routes->Reads(5U, own) && !routes->Reads(2U, own));

    // A frozen range answers reads, and an empty area has nothing to write.
    records.ranges.at(4U).state = RangeState::kFrozen;
    refresh();
    assert(find(at(0, -1, 0, -1)) == 4U && find(nothing, std::nullopt, true) == 4U);
    Expect(refusal(at(0, -1, 0, -1), std::nullopt, true), "BUSY range_frozen range=4");

    // Without the records of the past only the border is known.
    records.ranges.erase(1U);
    records.ranges.erase(2U);
    records.ranges.at(4U).state = RangeState::kServing;
    refresh();
    Expect(refusal(at(0, -5, 9, -5)), "cross_range");
    Expect(refusal(at(8, 0, 8, 0)), "range_not_here");
    // Range 5 can still go away with its border.
    Expect(refusal(at(0, 0, 9, 9)), "range_not_here");

    // A move keeps the box, and has no axis.
    auto& moved = records.ranges.at(4U);
    moved.state = RangeState::kRetired;
    moved.successors = {{6U, kOther, moved.box}};
    refresh();
    Expect(refusal(at(0, -5, 7, -1)), "range_moved range=4 next=" + next(6U, kOther, "chunks://b.example:4242/"));
    Expect(refusal(nothing), "range_not_here");

    // A restored group owns nothing, and a map can have no range here.
    moved.state = RangeState::kServing;
    refresh();
    assert(routes->Find("world", own, at(0, -1, 0, -1), std::nullopt, false) == 4U);
    assert(Throws([&] { (void)routes->Find("world", kOther, at(0, -1, 0, -1), std::nullopt, false); }));
    assert(Throws([&] { (void)routes->Find("world", kOther, {}, 4U, false); }) && !routes->Reads(4U, kOther));
    assert(Throws([&] { (void)routes->Find("empty", own, at(0, 0, 0, 0), std::nullopt, false); }));
    assert(routes->Readable("empty", own).empty() && !routes->Sharded("plain"));
}

std::string At(std::int64_t x, std::int64_t y = 0) { return std::to_string(x) + " " + std::to_string(y); }

// Every statement that names chunks, on the chunks from `first` to `last` of the row.
std::vector<std::string> Reads(std::int64_t first, std::int64_t last) {
    const auto low = first * 4;
    const auto high = last * 4 + 3;
    std::vector<std::string> reads{
        "GET BLOCKS (" + At(low) + "), (" + At(high) + ") FROM world",
        "GET AREA " + At(first) + " TO " + At(last) + " FROM world",
        "GET AREA " + At(first) + " TO " + At(last, 1) + " FROM world LIMIT 1 AFTER " + At(first - 5),
        "GET AREA " + At(first) + " TO " + At(last) + " FROM world SCALE 2 USING FIRST",
        "GET AREA AROUND " + At(first) + " RADIUS 30 WITHIN " + At(first) + " TO " + At(last) + " FROM world",
        "GET BLOCKS " + At(low) + " TO " + At(high, 3) + " FROM world WHERE n > 0",
        "EXPLAIN GET AREA " + At(first) + " TO " + At(last) + " FROM world",
        "EXPLAIN SCAN CHUNKS FROM world AREA " + At(first) + " TO " + At(last),
        "AGGREGATE AREA " + At(first) + " TO " + At(last) + " FROM world COUNT(*), COUNT(n), SUM(n)",
        "AGGREGATE BLOCKS " + At(low) + " TO " + At(high) + " FROM world SUM(n) BY CHUNK",
        "SCAN CHUNKS FROM world AREA " + At(first) + " TO " + At(last) + " AFTER -100 0",
        "SCAN CHUNKS FROM world BLOCKS " + At(low) + " TO " + At(high) + " WITH DATA",
        "CHECK TABLE world AREA " + At(first) + " TO " + At(last)};
    if (first == last) {
        reads.push_back("GET BLOCK " + At(low) + " FROM world");
        reads.push_back("GET CHUNK " + At(first) + " FROM world");
        reads.push_back("AGGREGATE CHUNK " + At(first) + " FROM world COUNT(*)");
    }
    return reads;
}

std::vector<std::string> Writes(std::int64_t first, std::int64_t last) {
    const auto low = first * 4;
    const auto high = last * 4 + 3;
    std::vector<std::string> writes{
        "SET AREA " + At(first) + " TO " + At(last) + " IN world n = 3",
        "SET BLOCKS " + At(low) + " TO " + At(high) + " IN world n = n + 1 WHERE n > 0",
        "COPY BLOCKS " + At(low) + " TO " + At(low) + " FROM world INTO world AT " + At(high, 1),
        "COPY AREA " + At(first) + " TO " + At(last) + " FROM world INTO extra AT " + At(low),
        "MOVE BLOCKS " + At(low) + " TO " + At(low) + " IN world AT " + At(high, 2),
        "DELETE BLOCKS " + At(low, 3) + " TO " + At(high, 3) + " FROM world",
        "DELETE AREA " + At(first) + " TO " + At(last) + " FROM world"};
    if (first == last) {
        writes.push_back("SET BLOCK " + At(low) + " IN world n = 5");
        writes.push_back("SET BLOCK " + At(low) + " IN world n = n + 1 RETURNING NEW *");
        writes.push_back("DELETE BLOCK " + At(low, 1) + " FROM world");
    }
    return writes;
}

struct Fixture {
    Cluster group{};
    Leader leader;
    Session session;

    Fixture() : leader((group.Elect(0U, 1U), Of(group, 0U, 1U))), session(group.catalogs[0]) {
        MakeCluster(leader);
        assert(AddTable(leader, "world"));
        assert(AddTable(leader, "extra"));
    }
    std::string Run(const std::string& line, const Parameters& parameters = {}) {
        return group.Write(0U, 1U, session, line, parameters);
    }
    // Runs statements that are refused before anything reaches the log.
    void Refused(const std::vector<std::string>& statements, std::string_view code, std::string_view reason) {
        const auto last = group[0].Status().last;
        for (const auto& statement : statements) {
            const auto reply = Run(statement);
            if (!reply.starts_with("-ERR " + std::string(code) + " reason=" + std::string(reason) + " "))
                Expect(statement + ": " + reply, reason);
        }
        assert(group[0].Status().last == last);
    }
    void Fine(const std::vector<std::string>& statements) {
        for (const auto& statement : statements) ExpectFine(statement, Run(statement));
    }

    // The upper half goes to another group. This one freezes, decides and serves the
    // lower half.
    void PlanTheMove() {
        bool changed = leader.Records([](const RangeRecords& records) {
            auto known = records;
            GroupRecord other;
            other.name = "two";
            other.endpoints.push_back("chunks://b.example:4242/");
            known.groups.emplace(kOther, other);
            return PlanSplit(known, kFirst, 0U, kBorder, kOther);
        });
        assert(changed);
        changed = leader.Records([](const RangeRecords& records) { return AcceptPlan(records, kSplit, records.changes.at(kSplit)); });
        assert(changed);
        changed = leader.Parts(
            [](const RangeRecords& records) {
                return BeginImport(records, kLower, kSplit, records.changes.at(kSplit), AnswerAbout(records, kFirst, kSplit));
            },
            [&](const std::string& table, RangeId) {
                return ReadStoreManifest(leader.Root() / "tables" / PartName(table, kFirst)).value();
            });
        assert(changed);
    }
    void HandOverTheRange() {
        bool changed = leader.Records([](const RangeRecords& records) {
            const auto answer = AnswerAbout(records, kFirst, kSplit);
            return CompleteImport(records, kLower, answer, answer.ends);
        });
        assert(changed);
        changed = leader.Records([](const RangeRecords& records) {
            const auto& source = records.ranges.at(kFirst);
            RangeReport other;
            other.range = kUpper;
            other.freeze = source.freeze;
            other.ends = source.ends;
            return HandOver(records, kFirst, std::vector<RangeReport>{ReportOf(records, kLower).value(), other});
        });
        assert(changed);
    }
    void ServeTheLowerHalf() {
        const bool changed = leader.Records(
            [](const RangeRecords& records) { return FinishImport(records, kLower, AnswerAbout(records, kFirst, kSplit)); });
        assert(changed);
    }
    void Move() {
        PlanTheMove();
        assert(Freeze(leader));
        HandOverTheRange();
        ServeTheLowerHalf();
    }
};

std::vector<std::string> Together(std::vector<std::string> first, const std::vector<std::string>& second) {
    first.insert(first.end(), second.begin(), second.end());
    return first;
}

void StatementsFollowTheirRange() {
    Fixture f;
    // One range has everything.
    f.Fine(Together(Writes(7, 8), Reads(7, 8)));
    f.Fine(Together(Writes(0, 0), Reads(0, 0)));
    ExpectFine("a write with an ID", f.Run("SET BLOCK 32 2 IN world n = 77 ID $1", {"first"}));
    const auto written = f.Run("SET BLOCK 32 2 IN world n = 77 ID $1", {"first"});
    Expect(f.Run("GET BLOCK 32 2 FROM world"), Row(77U));

    f.PlanTheMove();
    // The copy of the lower half is hidden.
    f.Fine(Together(Writes(0, 0), Reads(0, 0)));
    f.Refused({"SCAN CHUNKS FROM world RANGE 2"}, "INVALID_ARGUMENT", "range_not_here");

    assert(Freeze(f.leader));
    f.Fine(Together(Reads(0, 0), Reads(7, 8)));
    f.Fine({"SCAN CHUNKS FROM world RANGE 1", "GET BLOCKS FROM world RANGE 1 WHERE n = 77 ALLOW SCAN"});
    f.Refused(Together(Writes(0, 0), Writes(7, 8)), "BUSY", "range_frozen");

    f.HandOverTheRange();
    // The lower half came back to this group and does not serve yet.
    f.Refused(Together(Reads(0, 0), Writes(0, 0)), "INVALID_ARGUMENT", "range_not_here");
    f.ServeTheLowerHalf();
    f.Fine(Together(Writes(0, 7), Reads(0, 7)));
    f.Fine({"SCAN CHUNKS FROM world RANGE 2", "GET BLOCKS FROM world RANGE 2 WHERE n = 3 ALLOW SCAN"});
    // What moved, by its chunks, over the border and by its name.
    f.Refused(Together(Reads(8, 8), Writes(8, 8)), "INVALID_ARGUMENT", "range_moved");
    f.Refused(Together(Reads(7, 8), Writes(7, 8)), "INVALID_ARGUMENT", "range_moved");
    f.Refused({"SCAN CHUNKS FROM world RANGE 1", "SHOW TABLE STATS world RANGE 1", "WATCH world RANGE 1", "DESCRIBE world RANGE 1",
        "CHECK TABLE world RANGE 1"}, "INVALID_ARGUMENT", "range_moved");
    f.Refused({"SCAN CHUNKS FROM world RANGE 3"}, "INVALID_ARGUMENT", "range_not_here");
    f.Refused({"SCAN CHUNKS FROM world RANGE 2 AREA 7 0 TO 8 0"}, "INVALID_ARGUMENT", "cross_range");
    const auto own = StoreIdHex(f.group.Group(0U).membership.group);
    ExpectPart(f.Run("GET CHUNK 9 9 FROM world"), " range=1 next=2@" + own + "@chunks://a.example:4242/,3@" + StoreIdHex(kOther) +
        "@chunks://b.example:4242/ axis=0 at=8 ");
    // An area without a chunk belongs to every range.
    Expect(f.Run("AGGREGATE AREA AROUND 20 0 RADIUS 2 WITHIN 30 0 TO 31 1 FROM world COUNT(*)"), "%1\r\n" + Pair("count(*)", ":0\r\n"));
    // The first result of a write stays known, and nothing is written twice.
    Expect(f.Run("SET BLOCK 32 2 IN world n = 77 ID $1", {"first"}), written);
    ExpectError(f.Run("SET BLOCK 32 2 IN world n = 78 ID $1", {"second"}), "INVALID_ARGUMENT", "range_moved");

    // The other member serves the same ranges, and only for reads.
    f.group.CatchUp(0U, 1U);
    Session follower(f.group.catalogs[1]);
    ExpectFine("a read on another member", follower.Run("GET AREA 0 0 TO 7 0 FROM world"));
    ExpectError(follower.Run("GET BLOCK 32 0 FROM world"), "INVALID_ARGUMENT", "range_moved");

    // Once nobody remembers range 1, only the border is known.
    PublishTheSplit(f.leader);
    const bool dropped = f.leader.Parts([](const RangeRecords& records) {
        RangeReport other;
        other.range = kUpper;
        other.active = true;
        return DropRange(records, kFirst, std::vector<RangeReport>{ReportOf(records, kLower).value(), other}, 0U);
    });
    assert(dropped);
    f.Refused(Together(Reads(7, 8), Writes(7, 8)), "INVALID_ARGUMENT", "cross_range");
    f.Refused(Together(Reads(8, 8), Writes(8, 8)), "INVALID_ARGUMENT", "range_not_here");
    f.Fine(Reads(0, 7));
}

void WhatNeedsAnotherStatement() {
    Fixture f;
    f.Refused({"SCAN CHUNKS FROM world", "SCAN CHUNKS FROM world AFTER 0 0", "GET BLOCKS FROM world WHERE n = 1 ALLOW SCAN",
        "SHOW TABLE STATS world", "CHECK TABLE world", "WATCH world"}, "INVALID_ARGUMENT", "range_required");
    f.Refused({"ALTER TABLE world SET checkpoint_updates = 9", "ALTER TABLE world RENAME TO earth", "DROP TABLE world",
        "DROP TABLE IF EXISTS world", "DROP INDEX i ON world", "CREATE INDEX i ON world (n)", "CREATE SLOT 's' ON world",
        "DROP SLOT 's' ON world", "COMPACT TOMBSTONES world BEFORE 9", "SWAP TABLES t, world",
        "MIGRATE 'm' ALTER TABLE t ADD COLUMN x u8 DEFAULT 0; DROP TABLE world", "WATCH world REPLICATION", "WATCH world SLOT 's'"},
        "INVALID_ARGUMENT", "sharded_table");
    f.Refused({"SCAN CHUNKS FROM t RANGE 1", "DESCRIBE t RANGE 1", "SHOW TABLE STATS t RANGE 1", "WATCH t RANGE 1",
        "CHECK TABLE t RANGE 1", "GET BLOCKS FROM t RANGE 1 WHERE n = 1 ALLOW SCAN"}, "INVALID_ARGUMENT", "not_sharded");
    f.Refused({"COPY AREA 0 0 TO 0 0 FROM world INTO t AT 0 0", "COPY AREA 0 0 TO 0 0 FROM t INTO world AT 0 0"},
        "INVALID_ARGUMENT", "cross_range");
    ExpectPart(f.Run("CREATE TABLE world (n u16)"), "-ERR TABLE_EXISTS ");
    ExpectPart(f.Run("GET BLOCK 0 0 FROM nowhere"), "-ERR NO_TABLE ");
    ExpectPart(f.Run("GET BLOCK 0 0 0 FROM world"), "coordinate dimensions differ");
    // A plain table beside it works as ever, also one that comes later.
    ExpectFine("a write", f.Run("SET BLOCK 0 0 IN t n = 2"));
    Expect(f.Run("GET BLOCK 0 0 FROM t"), Row(2U));
    Expect(f.Run("CREATE TABLE later (n u16)"), "+OK\r\n");
    Expect(f.Run("GET BLOCK 0 0 FROM later"), "_\r\n");
    Expect(f.Run("DROP TABLE later"), "+OK\r\n");
    assert(AddTable(f.leader, "later"));
    Expect(f.Run("SCAN CHUNKS FROM later RANGE 1 LIMIT 1").substr(0U, 1U), "%");
    assert(RemoveTable(f.leader, "later"));
    ExpectPart(f.Run("GET BLOCK 0 0 FROM later"), "-ERR NO_TABLE ");
}

// A transaction takes its snapshot from one range, or from the other tables.
void ATransactionHasOneRange() {
    Fixture f;
    ExpectFine("a write", f.Run("SET BLOCK 0 0 IN world n = 1"));
    ExpectFine("a write", f.Run("SET BLOCK 32 0 IN world n = 1"));
    const auto begin = [&] { Expect(f.Run("BEGIN"), "+OK\r\n"); };
    const auto refused = [&](const std::string& line) { ExpectError(f.Run(line), "INVALID_ARGUMENT", "cross_range"); };

    // Both tables of a range commit together. A snapshot that nothing used goes.
    begin();
    Expect(f.Run("PING"), "+PONG\r\n");
    ExpectFine("a private write", f.Run("SET BLOCK 0 0 IN world n = 2"));
    ExpectFine("a private write", f.Run("SET BLOCK 1 0 IN extra n = 3"));
    refused("GET BLOCK 0 0 FROM t");
    refused("SET BLOCK 0 0 IN t n = 9");
    refused("COPY AREA 0 0 TO 0 0 FROM world INTO t AT 0 0");
    ExpectPart(f.Run("GET BLOCK 0 0 FROM nowhere"), "-ERR NO_TABLE ");
    Expect(f.Run("GET BLOCK 0 0 FROM world"), Row(2U));
    ExpectPart(f.Run("DESCRIBE world"), Pair("range", ":1\r\n"));
    const auto last = f.group[0].Status().last.index;
    ExpectFine("COMMIT", f.Run("COMMIT"));
    assert(f.group[0].Status().last.index == last + 1U);
    Expect(f.Run("GET BLOCK 1 0 FROM extra"), Row(3U));

    // The first table that is read decides. A description reads none.
    begin();
    ExpectPart(f.Run("DESCRIBE world"), Pair("epoch", "_\r\n"));
    Expect(f.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    refused("GET BLOCK 0 0 FROM world");
    refused("SET BLOCK 0 0 IN world n = 9");
    ExpectFine("a private write", f.Run("SET BLOCK 0 0 IN other n = 4"));
    ExpectFine("COMMIT", f.Run("COMMIT"));
    Expect(f.Run("BEGIN READ ONLY"), "+OK\r\n");
    ExpectFine("a scan", f.Run("SCAN CHUNKS FROM world RANGE 1"));
    ExpectFine("a scan", f.Run("SCAN CHUNKS FROM world AREA 0 0 TO 8 0"));
    // Not even here a scan of one range passes for the table.
    ExpectError(f.Run("SCAN CHUNKS FROM world"), "INVALID_ARGUMENT", "range_required");
    refused("SCAN CHUNKS FROM world RANGE 2");
    ExpectFine("COMMIT", f.Run("COMMIT"));

    // Transactions that are open while their range goes away.
    Session reader(f.group.catalogs[0]);
    Session writer(f.group.catalogs[0]);
    const auto run = [&](Session& session, const std::string& line) { return f.group.Write(0U, 1U, session, line); };
    for (auto* const session : {&reader, &writer}) Expect(run(*session, "BEGIN"), "+OK\r\n");
    Expect(run(reader, "GET BLOCK 32 0 FROM world"), Row(1U));
    ExpectFine("a private write", run(writer, "SET BLOCK 32 1 IN world n = 5"));
    f.PlanTheMove();
    assert(Freeze(f.leader));
    const auto unchanged = f.group[0].Status().last;
    Expect(run(reader, "GET BLOCK 0 0 FROM world"), Row(2U));
    ExpectError(run(writer, "COMMIT"), "BUSY", "range_frozen");
    assert(f.group[0].Status().last == unchanged);
    // What a transaction writes is private until COMMIT.
    Expect(run(writer, "BEGIN"), "+OK\r\n");
    ExpectFine("a private write", run(writer, "SET BLOCK 32 1 IN world n = 6"));
    f.HandOverTheRange();
    const auto decided = f.group[0].Status().last;
    ExpectError(run(writer, "COMMIT"), "CONFLICT", "range_moved");
    ExpectError(run(reader, "GET BLOCK 32 0 FROM world"), "CONFLICT", "range_moved");
    ExpectError(run(reader, "GET BLOCK 0 0 FROM t"), "CONFLICT", "range_moved");
    Expect(run(reader, "ROLLBACK"), "+OK\r\n");
    assert(f.group[0].Status().last == decided);
    f.ServeTheLowerHalf();
    begin();
    Expect(f.Run("GET BLOCK 0 0 FROM world"), "_\r\n");
    refused("GET BLOCK 32 0 FROM world");
    ExpectFine("COMMIT", f.Run("COMMIT"));
}

std::size_t Count(std::string_view text, std::string_view part) {
    std::size_t count = 0U;
    for (auto at = text.find(part); at != std::string_view::npos; at = text.find(part, at + part.size())) ++count;
    return count;
}

// What lists tables has one table, and what belongs to a range says so.
void TheTableIsShownAsOne() {
    Fixture f;
    ExpectFine("a write", f.Run("SET BLOCK 0 0 IN world n = 1"));
    f.group.CatchUp(0U, 1U);
    Session watcher(f.group.catalogs[1]);
    ExpectFine("WATCH CATALOG", watcher.Run("WATCH CATALOG"));
    const auto frames = [&] {
        std::string text;
        while (const auto frame = watcher.state.catalog_watch->Next()) text += *frame->bytes;
        ExpectAbsent(text, "world.");
        return text;
    };
    const auto whole = frames();
    ExpectPart(whole, Pair("table", Bulk("world")) + Pair("map", Bulk("terrain")));
    ExpectPart(whole, Pair("table", Bulk("t")));

    // No statement makes a slot in a range yet.
    const auto part = f.group.catalogs[0]->FindPart("world", kFirst);
    f.leader.pump([&] {
        f.group.catalogs[0]->ChangeDirectory(CatalogChange::kSlot, f.group.Writes(0U).ServingTerm(),
            [&] { f.group.catalogs[0]->CreateFeedSlot(part, "s", false, {}, std::nullopt, false, 1U); });
    });
    for (const std::string line : {"SHOW SLOTS", "SHOW SLOTS ON world"}) {
        const auto slots = f.Run(line);
        ExpectPart(slots, "*1\r\n");
        ExpectPart(slots, Pair("table", Bulk("world")) + Pair("range", ":1\r\n") + Pair("name", Bulk("s")));
        ExpectAbsent(slots, "world.");
    }
    Expect(f.Run("SHOW SLOTS ON extra"), "*0\r\n");

    const auto tables = f.Run("SHOW TABLES");
    ExpectPart(tables, Bulk("world"));
    ExpectAbsent(tables, "world.");
    const auto described = f.Run("DESCRIBE world");
    ExpectPart(described, Pair("table", Bulk("world")) + Pair("map", Bulk("terrain")));
    ExpectPart(described, Pair("epoch", "_\r\n") + Pair("revision", "_\r\n"));
    ExpectAbsent(described, Bulk("range"));
    const auto range = f.Run("DESCRIBE world RANGE 1");
    ExpectPart(range, Pair("table", Bulk("world")) + Pair("map", Bulk("terrain")) + Pair("range", ":1\r\n"));
    ExpectAbsent(range, Pair("epoch", "_\r\n"));
    ExpectPart(f.Run("SHOW TABLE STATS world RANGE 1"), Pair("range", ":1\r\n"));
    const auto status = f.Run("SHOW STATUS");
    ExpectPart(status, Pair("name", Bulk("world")) + Pair("range", ":1\r\n"));
    ExpectAbsent(status, "world.");

    // Two parts here, and one sample.
    f.PlanTheMove();
    const auto metrics = f.Run("SHOW METRICS");
    assert(Count(metrics, "chunkdb_checkpoints_total{table=\"world\"}") == 1U);
    assert(Count(metrics, "chunkdb_table_fenced{table=\"world\"} 0") == 1U);
    ExpectAbsent(metrics, "world.");

    f.group.CatchUp(0U, 1U);
    // A new part is no change of the table.
    ExpectAbsent(frames(), Bulk("world"));
    const bool cancelled = f.leader.Records([](const RangeRecords& records) { return CancelChange(records, kFirst, kSplit); });
    assert(cancelled);
    const bool dropped = f.leader.Parts([](const RangeRecords& records) {
        return FinishImport(records, kLower, AnswerAbout(records, kFirst, kSplit));
    });
    assert(dropped);
    const bool closed = f.leader.Records([](const RangeRecords& records) {
        return CloseChange(records, kSplit, AnswerAbout(records, kFirst, kSplit));
    });
    assert(closed && AddTable(f.leader, "third"));
    f.group.CatchUp(0U, 1U);
    const auto added = frames();
    ExpectPart(added, Bulk("create"));
    ExpectPart(added, Bulk("third"));
    ExpectAbsent(added, "third.");
    assert(RemoveTable(f.leader, "third"));
    f.group.CatchUp(0U, 1U);
    const auto removed = frames();
    ExpectPart(removed, Bulk("drop"));
    ExpectPart(removed, Bulk("third"));
}

void AWatchStaysInItsRange() {
    Fixture f;
    Session early(f.group.catalogs[0]);
    ExpectFine("WATCH", early.Run("WATCH world AREA 0 0 TO 8 0, AREA 20 0 TO 21 0"));
    ExpectFine("other areas", early.Run("WATCH AREA 7 0 TO 9 0"));
    f.Move();
    // Nothing more comes from the range that ended, so it takes no new areas.
    ExpectError(early.Run("WATCH AREA 0 0 TO 1 1"), "INVALID_ARGUMENT", "range_moved");
    Session later(f.group.catalogs[0]);
    ExpectError(later.Run("WATCH world AREA 0 0 TO 1 1, AREA 8 0 TO 8 0"), "INVALID_ARGUMENT", "range_moved");
    ExpectFine("WATCH", later.Run("WATCH world RANGE 2"));
    ExpectError(later.Run("WATCH AREA 0 0 TO 8 0"), "INVALID_ARGUMENT", "cross_range");
    ExpectFine("other areas", later.Run("WATCH AREA 0 0 TO 7 0"));
}
}  // namespace

int main() {
    EveryStatementIsDecided();
    ChunksOfStatements();
    TheRangeOfChunks();
    StatementsFollowTheirRange();
    WhatNeedsAnotherStatement();
    ATransactionHasOneRange();
    TheTableIsShownAsOne();
    AWatchStaysInItsRange();
    return 0;
}
