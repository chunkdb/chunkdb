// Definitions of a sharded table in a replication group
// (docs/reference/tables/range-statements.md, Statements on a whole table): one
// entry changes all parts, a range that changes holds a definition back, and a part
// never differs from the others. The crash tests are in
// replication_ranges_tests.cpp.

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkdb/table_catalog.hpp"
#include "feed_slots.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/schema.hpp"
#include "migrations_records.hpp"
#include "range_change.hpp"
#include "range_records.hpp"
#include "range_store.hpp"
#include "replication_cluster.hpp"
#include "replication_range_steps.hpp"
#include "replication_write_entry.hpp"
#include "store_manifest.hpp"
#include "table_part.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;

const std::string kCreate = "CREATE TABLE world (n u16, w text(8) NULL) CHUNK 4 x 4 IN MAP terrain";

void ExpectError(const std::string& statement, const std::string& reply, std::string_view want) {
    if (!reply.starts_with("-ERR " + std::string(want))) Expect(statement + ": " + reply, want);
}

struct Fixture {
    Cluster group;
    Leader leader;
    Session session;

    explicit Fixture(const std::vector<std::string>& seeding = {})
        : group(3U, 0U, seeding), leader((group.Elect(0U, 1U), Of(group, 0U, 1U))), session(group.catalogs[0]) {
        MakeCluster(leader);
    }
    std::string Run(const std::string& line) { return group.Write(0U, 1U, session, line); }
    [[nodiscard]] std::uint64_t Last() const { return group[0].Status().last.index; }
    // One statement is one entry, or none.
    void Makes(std::uint64_t entries, const std::string& line, const std::string& reply = "+OK\r\n") {
        const auto before = Last();
        const auto got = Run(line);
        if (got != reply) Expect(line + ": " + got, reply);
        if (Last() != before + entries) Expect(line + " made " + std::to_string(Last() - before) + " entries", std::to_string(entries));
    }
    void Writes(const std::string& line) {
        const auto reply = Run(line);
        if (reply.starts_with('-')) Expect(line + ": " + reply, "a result");
    }
    // Nothing reaches the log, and no table changes.
    void Refused(const std::string& line, std::string_view want) {
        const auto before = group[0].Status().last;
        ExpectError(line, Run(line), want);
        assert(group[0].Status().last == before);
    }
    void Split() {
        PlanTheSplit(leader);
        BeginImports(leader);
        assert(Freeze(leader));
        HandOverAll(leader);
        PublishTheSplit(leader);
    }
    [[nodiscard]] TableInfo Part(std::size_t member, RangeId range, const std::string& table = "world") const {
        return group.catalogs[member]->Require(PartName(table, range))->Info();
    }
    // Every member has the same definition in every range that serves.
    void ExpectEqualParts(const std::string& table = "world") {
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        const auto first = Part(0U, kLower, table);
        for (std::size_t member = 0U; member < 3U; ++member) {
            for (const auto range : {kLower, kUpper}) {
                const auto part = Part(member, range, table);
                assert(part.schema == first.schema && part.chunk_schema == first.chunk_schema && part.indexes == first.indexes);
                assert(EncodeTableOptions(part.options) == EncodeTableOptions(first.options));
            }
        }
    }
    [[nodiscard]] std::vector<std::string> Slots(std::size_t member, RangeId range) const {
        std::vector<std::string> names;
        for (const auto& slot : group.catalogs[member]->Require(PartName("world", range))->ListFeedSlots(true)) names.push_back(slot.name);
        return names;
    }
};

void ATableComesAndGoes() {
    Fixture f;
    f.Makes(1U, kCreate);
    assert(f.group.catalogs[0]->Ranges()->tables.at("world").map == "terrain");
    f.Writes("SET BLOCK 0 0 IN world n = 1, w = 'one'");
    f.Refused(kCreate, "TABLE_EXISTS ");
    f.Makes(0U, "CREATE TABLE IF NOT EXISTS world (n u16) IN MAP terrain");
    f.Refused("CREATE TABLE t (n u16) IN MAP terrain", "TABLE_EXISTS ");
    f.Refused("CREATE TABLE late (n u16) IN MAP nowhere", "INVALID_ARGUMENT reason=unknown_map ");
    f.Refused("CREATE TABLE " + std::string(kMaxShardedTableName + 1U, 'w') + " (n u16) IN MAP terrain", "INVALID_ARGUMENT ");
    f.Refused("CREATE TABLE late (n u16) IN MAP terrain IN MAP terrain", "SYNTAX ");
    // A map over two axes has room for a third one in the table.
    f.Makes(1U, "CREATE TABLE deep (n u16) CHUNK 4 x 4 x 4 IN MAP terrain WITH checkpoint_updates = 9");
    f.Writes("SET BLOCK 0 0 900 IN deep n = 5");
    Expect(f.Run("GET BLOCK 0 0 900 FROM deep"), Row(5U));

    f.Split();
    f.Makes(1U, "CREATE TABLE late (n u16) IN MAP terrain");
    for (const auto range : {kLower, kUpper}) assert(f.group.catalogs[0]->FindPart("late", range));
    assert(!f.group.catalogs[0]->Find(PartName("late", kFirst)));
    f.ExpectEqualParts("late");

    f.Makes(1U, "DROP TABLE world");
    f.group.CatchUp(0U, 1U);
    for (const std::size_t member : {0U, 1U})
        for (const auto range : {kLower, kUpper}) assert(!f.group.catalogs[member]->Find(PartName("world", range)));
    ExpectError("a read", f.Run("GET BLOCK 0 0 FROM world"), "NO_TABLE ");
    f.Refused("DROP TABLE world", "NO_TABLE ");
    f.Makes(0U, "DROP TABLE IF EXISTS world");
    f.Makes(1U, kCreate);
    Expect(f.Run("GET BLOCK 0 0 FROM world"), "_\r\n");
}

void OneEntryChangesAllParts() {
    Fixture f({"ENABLE FEATURE 'secondary_indexes'", "CREATE TABLE indexed (n u16, w text(8) NULL) CHUNK 4 x 4",
        "CREATE INDEX by_n ON indexed (n)"});
    assert(AddTable(f.leader, "world", "indexed"));
    f.Split();
    f.Writes("SET BLOCK 0 0 IN world n = 1");
    f.Writes("SET BLOCK 32 0 IN world n = 500, w = 'upper'");
    const auto ended = f.Part(0U, kFirst);

    f.Makes(1U, "ALTER TABLE world ADD COLUMN x u8 DEFAULT 7");
    for (const auto* const block : {"0 0", "32 0"})
        ExpectPart(f.Run("GET BLOCK " + std::string(block) + " FROM world"), ":7\r\n");
    f.Makes(0U, "ALTER TABLE world ADD COLUMN IF NOT EXISTS x u8 DEFAULT 7");
    f.Makes(1U, "ALTER TABLE world RENAME COLUMN x TO y");
    f.Makes(1U, "ALTER TABLE world SET checkpoint_updates = 9");
    assert(f.Part(0U, kUpper).options.checkpoint_update_interval == 9U);
    f.Makes(1U, "ALTER TABLE world ADD CHUNK COLUMN note text(8) NULL");

    // The value in one range decides for both.
    f.Refused("ALTER TABLE world ALTER COLUMN n TYPE u8", "INVALID_ARGUMENT ");
    f.Refused("ALTER TABLE world ADD CHECK small (n < 100)", "CHECK_FAILED ");
    f.Refused("ALTER TABLE world ALTER COLUMN w DROP NULL", "INVALID_ARGUMENT ");
    f.Refused("ALTER TABLE world ADD COLUMN must u8 REQUIRED", "INVALID_ARGUMENT ");
    f.Refused("ALTER TABLE world DROP COLUMN nothing", "INVALID_ARGUMENT ");
    f.Writes("SET BLOCK 32 0 IN world n = 50");
    f.Makes(1U, "ALTER TABLE world ADD CHECK small (n < 100)");
    ExpectError("a write", f.Run("SET BLOCK 32 0 IN world n = 500"), "CHECK_FAILED ");
    ExpectError("a write", f.Run("SET BLOCK 0 0 IN world n = 500"), "CHECK_FAILED ");
    f.Makes(1U, "ALTER TABLE world DROP CHECK small");

    f.Refused("DROP INDEX other ON world", "INVALID_ARGUMENT reason=index_not_found ");
    f.Makes(0U, "DROP INDEX IF EXISTS other ON world");
    f.Makes(1U, "DROP INDEX by_n ON world");
    for (const auto range : {kLower, kUpper}) assert(f.Part(0U, range).indexes.empty());
    f.Makes(1U, "ALTER TABLE world ALTER COLUMN n TYPE u8");
    f.ExpectEqualParts();
    // It never serves again.
    assert(f.Part(0U, kFirst).schema == ended.schema && f.Part(0U, kFirst).indexes == ended.indexes);
    // Another member goes on after a restart and as leader.
    f.group.Crash(1U);
    f.group.CatchUp(0U, 1U);
    f.ExpectEqualParts();
    // One read is in one range.
    Session member(f.group.catalogs[1]);
    Expect(member.Run("GET BLOCKS (0 0) FROM world COLUMNS n, y"), "*1\r\n*2\r\n:1\r\n:7\r\n");
    Expect(member.Run("GET BLOCKS (32 0) FROM world COLUMNS n, y"), "*1\r\n*2\r\n:50\r\n:7\r\n");
}

void ASlotIsInEveryRange() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Split();
    const std::vector<std::string> one{"s"};
    f.Makes(1U, "CREATE SLOT 's' ON world AREA -2 -2 TO 20 20 PARTITIONS 4 NO BEFORE");
    f.Refused("CREATE SLOT 's' ON world", "INVALID_ARGUMENT ");
    f.Makes(0U, "CREATE SLOT IF NOT EXISTS 's' ON world AREA -2 -2 TO 20 20 PARTITIONS 4 NO BEFORE");
    f.Refused("CREATE SLOT IF NOT EXISTS 's' ON world AREA -2 -2 TO 20 20 PARTITIONS 5 NO BEFORE", "INVALID_ARGUMENT ");
    f.Refused("CREATE SLOT 'x' ON world COLUMNS nothing", "INVALID_ARGUMENT ");
    f.Refused("CREATE SLOT 'x' ON world IF EPOCH '" + StoreIdHex(f.Part(0U, kLower).store_id) + "'", "INVALID_ARGUMENT reason=sharded_table ");
    f.group.CatchUp(0U, 1U);
    for (const std::size_t member : {0U, 1U})
        for (const auto range : {kLower, kUpper}) assert(f.Slots(member, range) == one);
    f.group.Crash(1U);
    f.group.CatchUp(0U, 1U);
    for (const auto range : {kLower, kUpper}) assert(f.Slots(1U, range) == one);

    // A consumer has one range.
    f.Makes(1U, "CREATE SLOT 'all' ON world");
    f.Refused("WATCH world SLOT 'all'", "INVALID_ARGUMENT reason=range_required ");
    Session watch(f.group.catalogs[0]);
    ExpectPart(f.group.Write(0U, 1U, watch, "WATCH world RANGE 3 SLOT 'all'"), StoreIdHex(f.Part(0U, kUpper).store_id));

    f.Refused("DROP SLOT 'other' ON world", "INVALID_ARGUMENT ");
    f.Makes(0U, "DROP SLOT IF EXISTS 'other' ON world");
    f.Makes(1U, "DROP SLOT 's' ON world");
    f.group.CatchUp(0U, 1U);
    for (const std::size_t member : {0U, 1U})
        for (const auto range : {kLower, kUpper}) assert(f.Slots(member, range) == std::vector<std::string>{"all"});
}

void AMigrationHasOneEntry() {
    Fixture f;
    f.Makes(1U, "MIGRATE 'made' " + kCreate, "+applied\r\n");
    f.Makes(0U, "MIGRATE 'made' " + kCreate, "+skipped\r\n");
    f.Makes(1U, "MIGRATE 'again' CREATE TABLE IF NOT EXISTS world (n u16) IN MAP terrain", "+applied\r\n");
    f.Refused("MIGRATE 'two' CREATE TABLE more (n u16) IN MAP terrain; ALTER TABLE world ADD COLUMN x u8 NULL", "INVALID_ARGUMENT ");
    // A repeat is skipped also when its range could take no change.
    PlanTheSplit(f.leader);
    f.Makes(0U, "MIGRATE 'made' " + kCreate, "+skipped\r\n");
    BeginImports(f.leader);
    assert(Freeze(f.leader));
    HandOverAll(f.leader);
    PublishTheSplit(f.leader);
    f.Writes("SET BLOCK 32 0 IN world n = 500");
    f.Makes(1U, "CREATE TABLE extra (n u16) IN MAP terrain");
    f.Makes(1U, "MIGRATE 'both' ALTER TABLE world ADD COLUMN x u8 DEFAULT 1; ALTER TABLE extra ADD COLUMN x u8 DEFAULT 2; "
        "CREATE SLOT 's' ON world; ALTER TABLE world RENAME COLUMN x TO y", "+applied\r\n");
    f.ExpectEqualParts();
    f.ExpectEqualParts("extra");
    for (const auto range : {kLower, kUpper}) assert(f.Slots(1U, range) == std::vector<std::string>{"s"});
    assert(f.group.catalogs[1]->Ranges()->tables.at("world").version == 2U);
    // Other tables belong to this group alone.
    f.Refused("MIGRATE 'mixed' ALTER TABLE world ADD COLUMN z u8 NULL; ALTER TABLE t ADD COLUMN z u8 NULL", "INVALID_ARGUMENT ");
    // One step that fails takes the others with it.
    f.Refused("MIGRATE 'no' ALTER TABLE world ALTER COLUMN n TYPE u8; ALTER TABLE extra DROP COLUMN x", "INVALID_ARGUMENT ");
    f.Refused("MIGRATE 'no' ALTER TABLE world ADD COLUMN z u8 NULL; ALTER TABLE extra DROP COLUMN z", "INVALID_ARGUMENT ");
    f.Makes(1U, "MIGRATE 'gone' DROP TABLE world", "+applied\r\n");
    f.Makes(0U, "MIGRATE 'gone' DROP TABLE world", "+skipped\r\n");
    f.Makes(1U, "MIGRATE 'nothing' DROP TABLE IF EXISTS world", "+applied\r\n");
    f.group.CatchUp(0U, 1U);
    assert(f.group.catalogs[1]->Migrations().size() == 5U && !f.group.catalogs[1]->FindPart("world"));
}

const std::vector<std::string> kDefinitions{"ALTER TABLE world ADD COLUMN x u8 NULL", "ALTER TABLE world SET checkpoint_updates = 9",
    "DROP TABLE world", "CREATE TABLE late (n u16) IN MAP terrain", "CREATE SLOT 's' ON world", "DROP SLOT 'kept' ON world",
    "MIGRATE 'm' ALTER TABLE world ADD COLUMN x u8 NULL; ALTER TABLE world ADD COLUMN y u8 NULL", "MIGRATE 'd' DROP TABLE world"};

// While a range changes, its copies and a range that could serve again would miss
// the definition.
void ARangeThatChangesKeepsItsDefinition() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Makes(1U, "CREATE SLOT 'kept' ON world");
    unsigned int updates = 9U;
    const auto busy = [&] {
        for (const auto& line : kDefinitions) f.Refused(line, "INVALID_ARGUMENT reason=range_busy ");
        f.Refused("COMPACT TOMBSTONES world RANGE 1 BEFORE 9", "INVALID_ARGUMENT reason=range_busy ");
        // Another table changes as ever.
        f.Makes(1U, "ALTER TABLE other SET checkpoint_updates = " + std::to_string(++updates));
    };
    f.Writes("SET BLOCK 0 0 IN world n = 1");
    f.Writes("DELETE BLOCK 0 0 FROM world");
    PlanTheSplit(f.leader);
    busy();
    BeginImports(f.leader);
    busy();
    assert(Freeze(f.leader));
    busy();
    HandOverAll(f.leader);
    PublishTheSplit(f.leader);
    f.Makes(1U, kDefinitions.front());
    f.ExpectEqualParts();
    DropTheOldRange(f.leader);
    f.Makes(1U, "ALTER TABLE world DROP COLUMN x");
    f.ExpectEqualParts();
}

// A change that ended without a new range leaves the one part as it was.
void ACancelledChangeServesAgain() {
    Fixture f;
    f.Makes(1U, kCreate);
    PlanTheSplit(f.leader);
    assert(Freeze(f.leader));
    const bool cancelled = f.leader.Records([](const RangeRecords& records) { return CancelChange(records, kFirst, kSplit); });
    assert(cancelled);
    const bool closed = f.leader.Records([](const RangeRecords& records) {
        return CloseChange(records, kSplit, AnswerAbout(records, kFirst, kSplit));
    });
    assert(closed);
    f.Makes(1U, "ALTER TABLE world ADD COLUMN x u8 DEFAULT 3");
    f.Writes("SET BLOCK 0 0 IN world n = 1");
    ExpectPart(f.Run("GET BLOCK 0 0 FROM world"), ":3\r\n");
}

// Both groups of a move have to know the same tables with the same definitions.
void AnImportNeedsTheSameDefinitions() {
    Fixture f;
    f.Makes(1U, kCreate);
    PlanTheSplit(f.leader);
    const auto import = [&](const std::function<void(std::vector<RangeTable>&)>& change) {
        return f.leader.Parts(
            [&](const RangeRecords& records) {
                auto answer = AnswerAbout(records, kFirst, kSplit);
                change(answer.tables);
                return BeginImport(records, kLower, kSplit, records.changes.at(kSplit), answer);
            },
            [&](const std::string& table, RangeId) { return f.Part(0U, kFirst, table).store_id; });
    };
    const auto before = f.Last();
    const auto differs = [&](const std::function<void(std::vector<RangeTable>&)>& change) {
        std::string reason;
        try {
            (void)import(change);
        } catch (const RangeStepRefusedError& error) {
            reason = error.reason();
        }
        Expect(reason, "range_differs");
        assert(f.Last() == before && !f.group.catalogs[0]->Find(PartName("world", kLower)));
    };
    differs([](auto& tables) { tables.clear(); });
    differs([](auto& tables) { tables.front().id = Number(9U); });
    differs([](auto& tables) { ++tables.front().version; });
    differs([](auto& tables) { tables.front().definition.front() ^= 1U; });
    differs([](auto& tables) { tables.push_back({"zoo", Number(8U), 1U, {}}); });
    const bool imported = import([](auto&) {});
    assert(imported);
}

// The revision belongs to one range.
void ACompactionHasOneRange() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Split();
    for (const auto* const block : {"0 0", "32 0"}) {
        f.Writes("SET BLOCK " + std::string(block) + " IN world n = 1");
        f.Writes("DELETE BLOCK " + std::string(block) + " FROM world");
    }
    f.Refused("COMPACT TOMBSTONES world BEFORE 9", "INVALID_ARGUMENT reason=range_required ");
    f.Refused("COMPACT TOMBSTONES world RANGE 1 BEFORE 9", "INVALID_ARGUMENT reason=range_moved ");
    f.Refused("COMPACT TOMBSTONES t RANGE 1 BEFORE 9", "INVALID_ARGUMENT reason=not_sharded ");
    const auto floor = [&](RangeId range) {
        return f.group.catalogs[0]->Require(PartName("world", range))->Acquire()->store().RetainedDeletionFloor();
    };
    const auto other = floor(kUpper);
    const auto reply = f.Run("COMPACT TOMBSTONES world RANGE 2 BEFORE 18446744073709551615");
    assert(floor(kLower) != 0U && reply == ":" + std::to_string(floor(kLower)) + "\r\n" && floor(kUpper) == other);
}

const auto kOther = Number(0xbU);

// The cluster gets a second group, which this one knows.
void AddGroup(const Leader& leader) {
    const bool changed = leader.Records([](const RangeRecords& records) {
        auto known = records;
        GroupRecord two;
        two.name = "two";
        two.endpoints.push_back("chunks://b.example:4242/");
        known.groups.emplace(kOther, two);
        return known;
    });
    assert(changed);
}

// The only range goes to the other group.
void MoveAway(const Leader& leader) {
    bool changed = leader.Records([](const RangeRecords& records) { return PlanMove(records, kFirst, kOther); });
    assert(changed);
    changed = leader.Records([](const RangeRecords& records) { return AcceptPlan(records, kSplit, records.changes.at(kSplit)); });
    assert(changed && Freeze(leader));
    changed = leader.Records([](const RangeRecords& records) {
        const auto& source = records.ranges.at(kFirst);
        RangeReport report;
        report.range = records.changes.at(kSplit).targets.front().range;
        report.freeze = source.freeze;
        report.ends = source.ends;
        return HandOver(records, kFirst, std::vector<RangeReport>{report});
    });
    assert(changed);
    changed = leader.Records([](const RangeRecords& records) {
        return CloseChange(records, kSplit, AnswerAbout(records, kFirst, kSplit));
    });
    assert(changed);
}

const TableRecord& Record(const RangeRecords& records) { return records.tables.at("world"); }

std::string At(const StoreId& key) { return " AT DEFINITION '" + StoreIdHex(key) + "' "; }
std::string Id(std::uint8_t number) { return " ID '" + StoreIdHex(Number(number)) + "'"; }

// A group of a cluster with two, which has the table.
struct Member : Fixture {
    explicit Member(const std::vector<std::string>& seeding = {}) : Fixture(seeding) { AddGroup(leader); }
    [[nodiscard]] TableRecord Table() const { return Record(*group.catalogs[0]->Ranges()); }
    // The clause for the present definition.
    [[nodiscard]] std::string Now() const { return At(DefinitionKey(Table())); }
    [[nodiscard]] std::string Shown() const {
        return "definition=" + std::to_string(Table().version) + " key=" + StoreIdHex(DefinitionKey(Table())) + " ";
    }
};

// A group without a range of the table keeps its definition, and a part that comes
// later has it.
void AGroupWithoutAPartKeepsTheDefinition() {
    Member f({"ENABLE FEATURE 'secondary_indexes'"});
    f.Makes(1U, kCreate + Id(1U));
    MoveAway(f.leader);
    f.Makes(1U, "ALTER TABLE world" + f.Now() + "ADD COLUMN x u8 DEFAULT 7");
    f.Makes(1U, "CREATE SLOT 's' ON world" + f.Now() + "NO BEFORE OWNER alice");
    // A migration makes one definition of all its steps.
    f.Makes(1U, "MIGRATE 'm' ALTER TABLE world" + f.Now() + "ADD COLUMN y u8 NULL; ALTER TABLE world SET checkpoint_updates = 9",
        "+applied\r\n");
    // Stored values are a matter of the group that has them.
    f.Makes(1U, "ALTER TABLE world" + f.Now() + "ADD CHECK small (n < 100)");
    f.Makes(1U, "CREATE INDEX by_n ON world" + f.Now() + "(n)");
    const auto key = StoreIdHex(DefinitionKey(f.Table()));
    const auto described = f.Run("DESCRIBE world");
    for (const auto& part : {std::string("$10\r\ndefinition\r\n:6\r\n"), "$14\r\ndefinition_key\r\n$32\r\n" + key + "\r\n",
             std::string("$1\r\nx\r\n"), std::string("$1\r\ny\r\n"), std::string("$5\r\nsmall\r\n")})
        ExpectPart(described, part);
    // The chunk size is known here, so the client learns where the chunk went.
    ExpectError("a read", f.Run("GET BLOCK 0 0 FROM world"), "INVALID_ARGUMENT reason=range_moved ");
    f.group.CatchUp(0U, 1U);
    f.group.Crash(1U);
    f.group.CatchUp(0U, 1U);
    assert(*f.group.catalogs[1]->Ranges() == *f.group.catalogs[0]->Ranges());
    assert(f.Table().version == 6U && f.Table().definition.slots().slots.size() == 1U);

    // The range comes back under another ID.
    bool changed = f.leader.Records([](const RangeRecords& held) {
        return PlanMove(held, 2U, held.cluster->group);
    });
    assert(changed);
    changed = f.leader.Parts(
        [](const RangeRecords& held) {
            const auto& plan = held.changes.at(2U);
            RangeAnswer answer;
            answer.kind = RangeAnswer::Kind::kOpen;
            answer.successors = plan.targets;
            answer.tables.push_back({"world", Record(held).id, Record(held).version, Record(held).definition.digest()});
            return BeginImport(held, 3U, 2U, plan, answer);
        },
        [](const std::string&, RangeId) { return Number(0xeeU); });
    assert(changed);
    const auto part = f.Part(0U, 3U);
    assert(part.schema.columns.size() == 4U && part.schema.checks.size() == 1U && part.options.checkpoint_update_interval == 9U);
    assert(part.indexes.size() == 1U && part.indexes.front().name == "by_n");
    f.Refused("ALTER TABLE world" + f.Now() + "ADD COLUMN z u8 NULL", "INVALID_ARGUMENT reason=range_busy ");
}

// Each group gets the statements one after another, and some of them twice.
void AStatementNamesTheDefinitionThatItChanges() {
    Member f;
    f.Refused(kCreate, "INVALID_ARGUMENT reason=table_id_required ");
    f.Makes(1U, kCreate + Id(1U));
    const auto first = f.Now();
    f.Refused("ALTER TABLE world ADD COLUMN x u8 NULL", "INVALID_ARGUMENT reason=definition_required " + f.Shown());
    f.Refused("DROP INDEX i ON world", "INVALID_ARGUMENT reason=definition_required ");
    f.Refused("MIGRATE 'm' ALTER TABLE world ADD COLUMN x u8 NULL", "INVALID_ARGUMENT reason=definition_required ");
    f.Refused("ALTER TABLE world" + At(Number(7U)) + "ADD COLUMN x u8 NULL", "INVALID_ARGUMENT reason=other_definition " + f.Shown());
    f.Refused("MIGRATE 'm' ALTER TABLE world" + first + "ADD COLUMN x u8 NULL; ALTER TABLE world" + first + "ADD COLUMN y u8 NULL",
        "INVALID_ARGUMENT ");
    const auto alter = "ALTER TABLE world" + first + "ADD COLUMN x u8 NULL";
    f.Makes(1U, alter);
    f.Makes(0U, alter);
    // Another statement cannot pass for a repeat.
    f.Refused("ALTER TABLE world" + first + "ADD COLUMN y u8 NULL", "INVALID_ARGUMENT reason=other_definition ");
    // What changes nothing leaves the definition as it is.
    const auto second = f.Now();
    f.Makes(0U, "ALTER TABLE world" + second + "ADD COLUMN IF NOT EXISTS x u8 NULL");
    assert(f.Now() == second);
    // The session of each group can have another user.
    f.Refused("CREATE SLOT 's' ON world" + second, "INVALID_ARGUMENT reason=owner_required ");
    f.Makes(1U, "CREATE SLOT 's' ON world" + second + "OWNER alice");
    assert(f.Table().definition.slots().slots.front().owner == "alice");
    f.Refused(alter, "INVALID_ARGUMENT reason=other_definition ");
    // The same content is another definition, because it came later.
    const auto third = f.Now();
    f.Makes(1U, "DROP SLOT 's' ON world" + third);
    assert(f.Now() != second && f.Table().version == 4U);
    f.Refused("ALTER TABLE t" + third + "ADD COLUMN x u8 NULL", "INVALID_ARGUMENT reason=not_sharded ");
    f.Refused("ALTER TABLE nowhere" + third + "ADD COLUMN x u8 NULL", "NO_TABLE ");
    f.Refused("ALTER TABLE world AT DEFINITION 4 ADD COLUMN x u8 NULL", "SYNTAX ");
}

void ATableIdBelongsToOneTable() {
    Member f;
    const auto create = kCreate + Id(1U);
    f.Makes(1U, create);
    f.Makes(0U, create);
    assert(f.Table().id == Number(1U));
    f.Refused("CREATE TABLE world (n u8) IN MAP terrain" + Id(1U), "INVALID_ARGUMENT reason=other_table ");
    f.Refused("CREATE TABLE IF NOT EXISTS world (n u16, w text(8) NULL) CHUNK 4 x 4 IN MAP terrain" + Id(9U),
        "INVALID_ARGUMENT reason=other_table ");
    f.Refused("CREATE TABLE late (n u16) IN MAP terrain" + Id(1U), "INVALID_ARGUMENT reason=other_table ");
    // The first definition stays known after a change.
    f.Makes(1U, "ALTER TABLE world" + f.Now() + "ADD COLUMN x u8 NULL");
    f.Makes(0U, create);
    f.Refused("CREATE TABLE world (n u16, w text(8) NULL, x u8 NULL) CHUNK 4 x 4 IN MAP terrain" + Id(1U),
        "INVALID_ARGUMENT reason=other_table ");

    f.Refused("DROP TABLE world", "INVALID_ARGUMENT reason=table_id_required ");
    f.Refused("DROP TABLE world" + Id(9U), "NO_TABLE ");
    f.Makes(1U, "DROP TABLE world" + Id(1U));
    f.Makes(0U, "DROP TABLE world" + Id(1U));
    // A late repeat neither brings the table back nor touches the next one.
    f.Refused(create, "INVALID_ARGUMENT reason=table_dropped ");
    f.Makes(1U, kCreate + Id(2U));
    f.Makes(0U, "DROP TABLE IF EXISTS world" + Id(1U));
    assert(f.Table().id == Number(2U));
    // The ID of the table under another name is a mistake, and nothing goes.
    for (const std::string line : {"DROP TABLE IF EXISTS wrld", "DROP TABLE wrld"}) {
        f.Refused(line + Id(2U), "INVALID_ARGUMENT reason=other_table ");
        ExpectPart(f.Run(line + Id(2U)), "table 'world' has this ID");
    }
    // A group that never had the table remembers the drop too.
    f.Makes(1U, "DROP TABLE IF EXISTS never" + Id(3U));
    f.Refused("CREATE TABLE never (n u16) IN MAP terrain" + Id(3U), "INVALID_ARGUMENT reason=table_dropped ");
    f.Makes(0U, "DROP TABLE IF EXISTS never" + Id(3U));
    const auto records = f.group.catalogs[0]->Ranges();
    assert(records->dropped_tables == std::vector{Number(1U)} && records->unknown_tables == std::vector{Number(3U)});
    f.group.CatchUp(0U, 1U);
    f.group.Crash(1U);
    f.group.CatchUp(0U, 1U);
    assert(*f.group.catalogs[1]->Ranges() == *f.group.catalogs[0]->Ranges());
}

// Two tools sent different statements. The groups have the same number, and no
// statement passes for both.
void GroupsThatDifferStayApart() {
    Member one;
    Member two;
    for (auto* const f : {&one, &two}) f->Makes(1U, kCreate + Id(1U));
    const auto first = one.Now();
    assert(two.Now() == first && one.Table().id == two.Table().id);
    // The same text gives the same definition.
    const auto same = "CREATE SLOT 's' ON world" + first + "OWNER alice";
    for (auto* const f : {&one, &two}) f->Makes(1U, same);
    const auto second = one.Now();
    assert(two.Now() == second && one.Table() == two.Table());
    one.Makes(1U, "ALTER TABLE world" + second + "ADD COLUMN x u8 NULL");
    two.Makes(1U, "ALTER TABLE world" + second + "ADD COLUMN x u16 NULL");
    assert(one.Table().version == two.Table().version && one.Now() != two.Now());
    const auto third = "ALTER TABLE world" + one.Now() + "ADD COLUMN y u8 NULL";
    one.Makes(1U, third);
    two.Refused(third, "INVALID_ARGUMENT reason=other_definition " + two.Shown());
    // The ID still ends the table in both.
    for (auto* const f : {&one, &two}) f->Makes(1U, "DROP TABLE world" + Id(1U));
}

// The parts of a new range have no slot yet, and the statement is about the table.
void ASlotGoesWhereAPartLacksIt() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Makes(1U, "CREATE SLOT 's' ON world");
    f.Split();
    assert(f.Slots(0U, kLower).empty());
    f.Refused("CREATE SLOT 's' ON world", "INVALID_ARGUMENT ");
    f.Makes(1U, "DROP SLOT 's' ON world");
    f.Makes(1U, "CREATE SLOT 's' ON world");
    f.group.CatchUp(0U, 1U);
    for (const std::size_t member : {0U, 1U})
        for (const auto range : {kLower, kUpper}) assert(f.Slots(member, range) == std::vector<std::string>{"s"});
}

// A restart makes the last change of a table again, and the ranges can have changed
// after it.
void LaterRangesStayAfterARestart() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Makes(1U, "ALTER TABLE world ADD COLUMN x u8 DEFAULT 7");
    f.Writes("SET BLOCK 0 0 IN world n = 1");
    PlanTheSplit(f.leader);
    assert(Freeze(f.leader));
    f.group.CatchUp(0U, 1U);
    f.group.Crash(1U);
    f.group.CatchUp(0U, 1U);
    const auto records = f.group.catalogs[1]->Ranges();
    assert(*records == *f.group.catalogs[0]->Ranges() && records->ranges.at(kFirst).state == RangeState::kFrozen);
    assert(Record(*records).version == 2U && f.Part(1U, kFirst).schema.columns.size() == 3U);
}

// Runs once when a statement is about to read the stored values.
struct AtScan final : MigrationTestHook {
    std::function<void()> run;
    void Run(Point point, std::string_view) override {
        if (point == Point::kBeforeNarrowingScan && run) std::exchange(run, nullptr)();
    }
};

// Records can change while a statement reads its parts. The last look is under the
// lock that orders the log.
void ARangeChangesDuringACheck() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Writes("SET BLOCK 0 0 IN world n = 1");
    auto& writes = f.group.Writes(0U);
    AtScan hook;
    f.group.catalogs[0]->SetMigrationTestHook(&hook);
    const auto during = [&](const ReplicationWrites::RangeStep& step) {
        hook.run = [&writes, step] {
            // The test drives the thread of this statement already.
            const bool changed = writes.ChangeRanges(writes.ServingTerm(), step);
            assert(changed);
        };
    };
    // One that does not concern the map.
    during([](const RangeRecords& records) {
        auto next = records;
        next.groups.begin()->second.endpoints.push_back("chunks://a2.example:4242/");
        return next;
    });
    f.Makes(2U, "ALTER TABLE world ADD CHECK small (n < 100)");
    assert(!hook.run);
    const auto refused = [&](const ReplicationWrites::RangeStep& step, const std::string& line, const std::string& reason) {
        during(step);
        const auto before = f.Last();
        ExpectError(line, f.Run(line), "INVALID_ARGUMENT reason=" + reason + " ");
        assert(!hook.run && f.Last() == before + 1U && !writes.Failed());
    };
    // The cluster gets a second group, which would not hear of the statement.
    refused([](const RangeRecords& records) {
        auto next = records;
        GroupRecord two;
        two.name = "two";
        two.endpoints.push_back("chunks://b.example:4242/");
        next.groups.emplace(kOther, two);
        return next;
    }, "ALTER TABLE world ADD CHECK big (n > 0)", "definition_required");
    const auto key = StoreIdHex(DefinitionKey(Record(*f.group.catalogs[0]->Ranges())));
    refused([](const RangeRecords& records) { return PlanMove(records, kFirst, kOther); },
        "ALTER TABLE world AT DEFINITION '" + key + "' ADD CHECK big (n > 0)", "range_busy");
    f.group.catalogs[0]->SetMigrationTestHook(nullptr);
    const auto part = f.Part(0U, kFirst);
    assert(part.schema.checks.size() == 1U && Record(*f.group.catalogs[0]->Ranges()).version == 2U);
    f.Writes("SET BLOCK 0 0 IN world n = 2");
}

// What has a part open sees a definition as with any other table.
void OthersUseThePartsMeanwhile() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Makes(1U, "CREATE SLOT 's' ON world");
    f.Split();
    f.Writes("SET BLOCK 0 0 IN world n = 1");
    Session reader(f.group.catalogs[0]);
    Session writer(f.group.catalogs[0]);
    Session watcher(f.group.catalogs[0]);
    const auto begin = [&] {
        for (auto* const session : {&reader, &writer}) Expect(session->Run("BEGIN"), "+OK\r\n");
        assert(reader.Run("GET BLOCK 0 0 FROM world").starts_with('*'));
        assert(!writer.Run("SET BLOCK 1 0 IN world n = 2").starts_with('-'));
    };
    assert(watcher.Run("WATCH world RANGE 2").starts_with('%'));
    begin();
    f.Makes(1U, "ALTER TABLE world ADD COLUMN x u8 DEFAULT 7");
    ExpectPart(reader.Run("GET BLOCK 0 0 FROM world"), "CONFLICT reason=table_changed");
    ExpectPart(f.group.Write(0U, 1U, writer, "COMMIT"), "CONFLICT reason=table_changed");
    Expect(reader.Run("ROLLBACK"), "+OK\r\n");
    Expect(f.Run("GET BLOCK 1 0 FROM world"), "_\r\n");
    // The watch goes on.
    const auto written = Revision(f.Run("SET BLOCK 0 0 IN world n = 3"));
    for (;;) {
        const auto entry = watcher.state.watch->Next(10s);
        assert(entry);
        if (entry->position.revision >= written) break;
    }
    begin();
    f.Makes(1U, "DROP TABLE world");
    ExpectPart(f.group.Write(0U, 1U, writer, "COMMIT"), "CONFLICT reason=");
    ExpectPart(reader.Run("GET BLOCK 0 0 FROM world"), "-ERR ");
}

// The limits count before a part closes or an entry is staged.
void AChangeThatIsTooLargeIsRefused() {
    Fixture f;
    std::vector<std::string> steps;
    for (unsigned int i = 0U; i < 22U; ++i) {
        const auto name = "world" + std::to_string(i);
        f.Makes(1U, "CREATE TABLE " + name + " (n u16) IN MAP terrain");
        steps.push_back("ALTER TABLE " + name + " ADD COLUMN x u8 NULL");
    }
    const auto migrate = [&](std::size_t count) {
        std::string line = "MIGRATE 'm" + std::to_string(count) + "' ";
        for (std::size_t i = 0U; i < count; ++i) line += (i == 0U ? "" : "; ") + steps[i];
        return line;
    };
    // Three parts for each table.
    PlanTheSplit(f.leader);
    BeginImports(f.leader);
    assert(Freeze(f.leader));
    HandOverAll(f.leader);
    PublishTheSplit(f.leader);
    const auto group = f.group.Group(0U).membership.group;
    bool changed = f.leader.Records([&](const RangeRecords& records) { return PlanSplit(records, kUpper, 1U, 0, group); });
    assert(changed);
    changed = f.leader.Records([](const RangeRecords& records) { return AcceptPlan(records, 2U, records.changes.at(2U)); });
    assert(changed);
    for (const RangeId range : {RangeId{4U}, RangeId{5U}}) {
        changed = f.leader.Parts(
            [&](const RangeRecords& records) {
                return BeginImport(records, range, 2U, records.changes.at(2U), AnswerAbout(records, kUpper, 2U));
            },
            [&](const std::string& table, RangeId) { return f.Part(0U, kUpper, table).store_id; });
        assert(changed);
    }
    auto ends = Ends(f.leader, kUpper);
    changed = f.leader.Records([&](const RangeRecords& records) { return FreezeRange(records, kUpper, 2U, ends); });
    assert(changed);
    for (const RangeId range : {RangeId{4U}, RangeId{5U}}) {
        changed = f.leader.Records([&](const RangeRecords& records) {
            const auto answer = AnswerAbout(records, kUpper, 2U);
            return CompleteImport(records, range, answer, answer.ends);
        });
        assert(changed);
    }
    changed = f.leader.Records([](const RangeRecords& records) {
        const std::vector<RangeReport> reports{ReportOf(records, 4U).value(), ReportOf(records, 5U).value()};
        return HandOver(records, kUpper, reports);
    });
    assert(changed);
    for (const RangeId range : {RangeId{4U}, RangeId{5U}}) {
        changed = f.leader.Records([&](const RangeRecords& records) {
            return FinishImport(records, range, AnswerAbout(records, kUpper, 2U));
        });
        assert(changed);
    }
    changed = f.leader.Records([](const RangeRecords& records) {
        return CloseChange(records, 2U, AnswerAbout(records, kUpper, 2U));
    });
    assert(changed);
    // 66 parts, and then 63.
    f.Refused(migrate(22U), "INVALID_ARGUMENT reason=range_limit ");
    f.Makes(1U, migrate(21U), "+applied\r\n");
    f.group.CatchUp(0U, 1U);
    for (const RangeId range : {kLower, RangeId{4U}, RangeId{5U}}) {
        assert(f.Part(1U, range, "world20").schema.columns.size() == 2U);
        assert(f.Part(1U, range, "world21").schema.columns.size() == 1U);
    }
}

// The entry has a definition once, however many parts there are. A member checks that
// all of them get it.
void AnEntryHasTheDefinitionOnce() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Split();
    const auto records = f.group.catalogs[0]->Ranges();
    const auto& before = Record(*records).definition.manifest();
    auto manifest = before;
    manifest.schema = AddColumn(manifest.schema, Column{.id = manifest.schema.next_column_id, .name = "x",
        .type = {.kind = ColumnKind::kUnsigned, .size = 8U}, .nullable = true, .default_value = {}}, true);
    AlignManifestSchemaDomains(&manifest, before.schema, before.chunk_schema.value());
    manifest.geometry.block_bits = FixedBitsPerBlock(manifest.schema);
    auto after = *records;
    auto& table = after.tables.at("world");
    table.previous = DefinitionKey(table);
    ++table.version;
    table.definition = SharedDefinition(table.id, manifest, {});

    ChangeEntry entry;
    entry.ranges = MakeRangeEntry(*records, after);
    for (const auto range : {kLower, kUpper})
        entry.tables.push_back({.action = ChangeTable::Action::kAlter, .aspects = kChangeColumns, .epoch = f.Part(0U, range).store_id,
            .name = PartName("world", range), .revision = 9U, .schema_before = 1U, .schema_after = 2U});
    std::ranges::sort(entry.tables, {}, &ChangeTable::epoch);
    const auto follow = [&](const ChangeEntry& made) {
        FollowedRanges ranges{RangeRecordsDigest(*records), records};
        const DirectoryLogEntry stored{{1U, 2U}, EncodeChangeEntry(made)};
        CheckTableEntry(stored);
        FollowRanges(stored, kFeatureRangeParts, &ranges);
        assert(*ranges.records == after);
    };
    follow(entry);
    const auto refused = [&](const std::function<void(ChangeEntry&)>& change) {
        auto other = entry;
        change(other);
        try {
            follow(other);
        } catch (const std::runtime_error&) {
            return;
        }
        assert(false);
    };
    refused([](ChangeEntry& other) { other.tables.pop_back(); });
    refused([](ChangeEntry& other) { other.tables.clear(); });
    refused([](ChangeEntry& other) { other.tables[0].name = PartName("world", kFirst); });
    refused([](ChangeEntry& other) { other.tables[0].schema_after = 1U; });
    refused([](ChangeEntry& other) { other.ranges.reset(); });
    refused([](ChangeEntry& other) {
        other.tables[0] = {.action = ChangeTable::Action::kDrop, .epoch = other.tables[0].epoch, .name = other.tables[0].name};
        other.version_floor = 1U;
    });
}

}  // namespace

int main() {
    ATableComesAndGoes();
    OneEntryChangesAllParts();
    ASlotIsInEveryRange();
    AMigrationHasOneEntry();
    ARangeThatChangesKeepsItsDefinition();
    ACancelledChangeServesAgain();
    AnImportNeedsTheSameDefinitions();
    ACompactionHasOneRange();
    AGroupWithoutAPartKeepsTheDefinition();
    AStatementNamesTheDefinitionThatItChanges();
    ATableIdBelongsToOneTable();
    GroupsThatDifferStayApart();
    ASlotGoesWhereAPartLacksIt();
    LaterRangesStayAfterARestart();
    ARangeChangesDuringACheck();
    OthersUseThePartsMeanwhile();
    AChangeThatIsTooLargeIsRefused();
    AnEntryHasTheDefinitionOnce();
    return 0;
}
