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

constexpr const char* kCreate = "CREATE TABLE world (n u16, w text(8) NULL) CHUNK 4 x 4 IN MAP terrain";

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
    Expect(Session(f.group.catalogs[1]).Run("GET BLOCKS (0 0), (32 0) FROM world COLUMNS n, y"),
        "*2\r\n*2\r\n:1\r\n:7\r\n*2\r\n:50\r\n:7\r\n");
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
    f.Makes(1U, std::string("MIGRATE 'made' ") + kCreate, "+applied\r\n");
    f.Makes(0U, std::string("MIGRATE 'made' ") + kCreate, "+skipped\r\n");
    f.Makes(1U, "MIGRATE 'again' CREATE TABLE IF NOT EXISTS world (n u16) IN MAP terrain", "+applied\r\n");
    f.Refused("MIGRATE 'two' CREATE TABLE more (n u16) IN MAP terrain; ALTER TABLE world ADD COLUMN x u8 NULL", "INVALID_ARGUMENT ");
    // A repeat is skipped also when its range could take no change.
    PlanTheSplit(f.leader);
    f.Makes(0U, std::string("MIGRATE 'made' ") + kCreate, "+skipped\r\n");
    BeginImports(f.leader);
    assert(Freeze(f.leader));
    HandOverAll(f.leader);
    PublishTheSplit(f.leader);
    f.Writes("SET BLOCK 32 0 IN world n = 500");
    f.Makes(1U, "MIGRATE 'both' ALTER TABLE world ADD COLUMN x u8 DEFAULT 1; ALTER TABLE t ADD COLUMN x u8 DEFAULT 2; "
        "CREATE SLOT 's' ON world; ALTER TABLE world RENAME COLUMN x TO y", "+applied\r\n");
    f.ExpectEqualParts();
    for (const auto range : {kLower, kUpper}) assert(f.Slots(1U, range) == std::vector<std::string>{"s"});
    assert(f.group.catalogs[1]->Require("t")->Info().schema.columns.size() == 2U);
    // One step that fails takes the others with it.
    f.Refused("MIGRATE 'no' ALTER TABLE world ALTER COLUMN n TYPE u8; ALTER TABLE t DROP COLUMN x", "INVALID_ARGUMENT ");
    f.Refused("MIGRATE 'no' ALTER TABLE world ADD COLUMN z u8 NULL; ALTER TABLE t DROP COLUMN z", "INVALID_ARGUMENT ");
    f.Makes(1U, "MIGRATE 'gone' DROP TABLE world", "+applied\r\n");
    f.Makes(0U, "MIGRATE 'gone' DROP TABLE world", "+skipped\r\n");
    f.Makes(1U, "MIGRATE 'nothing' DROP TABLE IF EXISTS world", "+applied\r\n");
    f.group.CatchUp(0U, 1U);
    assert(f.group.catalogs[1]->Migrations().size() == 5U && !f.group.catalogs[1]->FindPart("world"));
}

const std::vector<std::string> kDefinitions{"ALTER TABLE world ADD COLUMN x u8 NULL", "ALTER TABLE world SET checkpoint_updates = 9",
    "DROP TABLE world", "CREATE TABLE late (n u16) IN MAP terrain", "CREATE SLOT 's' ON world", "DROP SLOT 'kept' ON world",
    "MIGRATE 'm' ALTER TABLE t ADD COLUMN x u8 NULL; ALTER TABLE world ADD COLUMN x u8 NULL", "MIGRATE 'd' DROP TABLE world"};

// While a range changes, its copies and a range that could serve again would miss
// the definition.
void ARangeThatChangesKeepsItsDefinition() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Makes(1U, "CREATE SLOT 'kept' ON world");
    unsigned int updates = 9U;
    const auto busy = [&] {
        for (const auto& line : kDefinitions) f.Refused(line, "INVALID_ARGUMENT reason=range_busy ");
        const auto compact = std::string("COMPACT TOMBSTONES world RANGE 1 BEFORE 9");
        ExpectError(compact, f.Run(compact), f.group.catalogs[0]->Ranges()->ranges.at(kFirst).state == RangeState::kFrozen
            ? "BUSY reason=range_frozen " : "INVALID_ARGUMENT reason=range_busy ");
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

void ANewPartIsLikeTheOthers() {
    Fixture f;
    f.Makes(1U, kCreate);
    PlanTheSplit(f.leader);
    const auto import = [&](RangeId range, const std::function<void(StoreManifest&)>& change) {
        return f.leader.Parts(
            [&](const RangeRecords& records) {
                return BeginImport(records, range, kSplit, records.changes.at(kSplit), AnswerAbout(records, kFirst, kSplit));
            },
            [&](const std::string& table, RangeId) {
                auto manifest = ReadStoreManifest(f.leader.Root() / "tables" / PartName(table, kFirst)).value();
                change(manifest);
                return manifest;
            });
    };
    const auto before = f.Last();
    std::string reason;
    try {
        (void)import(kLower, [](StoreManifest& manifest) {
            auto options = DecodeTableOptions(manifest.options);
            options.checkpoint_update_interval = 77U;
            ReplaceTableOptions(&manifest, options);
        });
    } catch (const RangeStepRefusedError& error) {
        reason = error.reason();
    }
    Expect(reason, "range_differs");
    assert(f.Last() == before && !f.group.catalogs[0]->Find(PartName("world", kLower)));
    const bool imported = import(kLower, [](StoreManifest&) {});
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

// This group knows the table and has no range of it any more.
void AGroupWithoutAPartAnswersOk() {
    Fixture f;
    f.Makes(1U, kCreate);
    const auto other = Number(0xbU);
    bool changed = f.leader.Records([&](const RangeRecords& records) {
        auto known = records;
        GroupRecord two;
        two.name = "two";
        two.endpoints.push_back("chunks://b.example:4242/");
        known.groups.emplace(other, two);
        return PlanMove(known, kFirst, other);
    });
    assert(changed);
    changed = f.leader.Records([](const RangeRecords& records) { return AcceptPlan(records, kSplit, records.changes.at(kSplit)); });
    assert(changed && Freeze(f.leader));
    changed = f.leader.Records([&](const RangeRecords& records) {
        const auto& source = records.ranges.at(kFirst);
        RangeReport report;
        report.range = records.changes.at(kSplit).targets.front().range;
        report.freeze = source.freeze;
        report.ends = source.ends;
        return HandOver(records, kFirst, std::vector<RangeReport>{report});
    });
    assert(changed);
    changed = f.leader.Records([&](const RangeRecords& records) {
        return CloseChange(records, kSplit, AnswerAbout(records, kFirst, kSplit));
    });
    assert(changed);

    f.Makes(0U, "ALTER TABLE world ADD COLUMN x u8 NULL");
    f.Makes(0U, "CREATE SLOT 's' ON world");
    f.Makes(0U, "DROP SLOT 's' ON world");
    f.Makes(1U, "MIGRATE 'm' ALTER TABLE world ADD COLUMN x u8 NULL", "+applied\r\n");
    f.Makes(1U, "CREATE TABLE late (n u16) IN MAP terrain");
    f.Makes(1U, "DROP TABLE world");
    assert(!f.group.catalogs[0]->Ranges()->tables.contains("world"));
}

// What no leader decides, a member refuses before it stores the entry.
void AnEntryChangesPartsOfOneTable() {
    Fixture f;
    f.Makes(1U, kCreate);
    f.Split();
    const auto altered = [&](RangeId range) {
        const auto name = PartName("world", range);
        ChangeTable table;
        table.action = ChangeTable::Action::kAlter;
        table.aspects = kChangeColumns;
        table.name = name;
        const auto manifest = ReadStoreManifest(f.leader.Root() / "tables" / name).value();
        table.epoch = manifest.store_id;
        table.schema_before = manifest.schema.version;
        table.schema_after = manifest.schema.version;
        table.manifest = SerializeStoreManifest(manifest);
        return table;
    };
    ChangeEntry entry;
    entry.tables = {altered(kLower), altered(kUpper)};
    RequireApplicable(entry);
    const auto refused = [&](const std::function<void(ChangeEntry&)>& change) {
        auto other = entry;
        change(other);
        try {
            RequireApplicable(other);
        } catch (const std::runtime_error&) {
            return;
        }
        assert(false);
    };
    refused([](ChangeEntry& other) { other.tables[1].name = PartName("extra", kUpper); });
    refused([](ChangeEntry& other) { other.tables[1].name = "t"; });
    refused([](ChangeEntry& other) { other.tables[1].aspects = kChangeIndexes; });
    refused([](ChangeEntry& other) { ++other.tables[1].schema_after; });
    refused([](ChangeEntry& other) {
        ChangeSlot slot;
        slot.action = ChangeSlot::Action::kDrop;
        slot.epoch = other.tables[0].epoch;
        slot.name = "s";
        other.slots.push_back(slot);
    });

    const auto records = f.group.catalogs[0]->Ranges();
    RequireWholeTables(*records, entry.tables);
    entry.tables.pop_back();
    bool incomplete = false;
    try {
        RequireWholeTables(*records, entry.tables);
    } catch (const std::logic_error&) {
        incomplete = true;
    }
    assert(incomplete);
}

}  // namespace

int main() {
    ATableComesAndGoes();
    OneEntryChangesAllParts();
    ASlotIsInEveryRange();
    AMigrationHasOneEntry();
    ARangeThatChangesKeepsItsDefinition();
    ACancelledChangeServesAgain();
    ANewPartIsLikeTheOthers();
    ACompactionHasOneRange();
    AGroupWithoutAPartAnswersOk();
    AnEntryChangesPartsOfOneTable();
    return 0;
}
