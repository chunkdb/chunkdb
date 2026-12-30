// Ranges of a cluster in a replication group
// (docs/design/SYNCHRONOUS_WRITES.md, Ranges): the same records and parts on
// every member, what a range refuses, copies, backups, damage, and a crash at
// every durable step.
//
// The group of replication_cluster.hpp runs step by step. It has every range of
// its cluster, so a split stays on it. No chunk is copied here: the new parts
// stay empty.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "backup.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "range_change.hpp"
#include "range_map.hpp"
#include "range_records.hpp"
#include "range_store.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_startup.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "store_manifest.hpp"
#include "table_part.hpp"
#include "test_utils.hpp"
#include "txn_group.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using Path = std::filesystem::path;

constexpr RangeId kFirst = 1U;
constexpr RangeId kLower = 2U;
constexpr RangeId kUpper = 3U;
constexpr RangeChangeId kSplit = 1U;
// The first chunk of the upper range.
constexpr std::int64_t kBorder = 8;

StoreId Number(std::uint8_t number) {
    StoreId id{};
    id.back() = number;
    return id;
}

// Runs changes on a leader. `pump` makes the group work until its argument is
// done.
struct Leader {
    std::shared_ptr<TableCatalog> catalog;
    std::function<void(const std::function<void()>&)> pump;

    [[nodiscard]] ReplicationWrites& Writes() const { return *catalog->replication_group()->writes; }
    [[nodiscard]] Path Root() const { return catalog->data_dir(); }

    // One entry with records alone.
    [[nodiscard]] bool Records(const ReplicationWrites::RangeStep& step) const {
        bool changed = false;
        pump([&] { changed = Writes().ChangeRanges(Writes().ServingTerm(), step); });
        return changed;
    }
    // One entry with the parts that come and go too.
    [[nodiscard]] bool Parts(const TableCatalog::RangeStep& step, const TableCatalog::PartDefinition& define = {}) const {
        bool changed = false;
        pump([&] {
            catalog->ChangeDirectory(CatalogChange::kParts, Writes().ServingTerm(),
                [&] { changed = catalog->ChangeParts(step, define); });
        });
        return changed;
    }
    // Gives the first block of a chunk a new value, and returns the revision.
    std::uint64_t Write(const std::string& part, const ChunkCoord& coord) const {
        const auto lease = catalog->Require(part)->Acquire();
        auto& store = lease->store();
        const std::uint64_t value = store.CompletedRevision().value() % 60000U + 1U;
        TxnGroupEdit edit{.coord = coord, .apply = [&](ChunkState& state, std::uint64_t) {
            store.SetBlockInState(state, coord.x * 4, coord.y * 4, {{"n", value}});
            return true;
        }};
        pump([&] {
            std::vector<TxnGroupTable> tables;
            tables.push_back(TxnGroupTable{.store = &store, .snapshot = nullptr, .name = part, .reads = {},
                .writer = true, .edit = &edit});
            (void)Writes().Commit(std::move(tables), 60s, nullptr, Writes().ServingTerm());
        });
        assert(edit.applied);
        return edit.revision;
    }
    // The reason of the refusal of such a write, or nothing.
    [[nodiscard]] std::string Refusal(const std::string& part, const ChunkCoord& coord) const {
        try {
            (void)Write(part, coord);
        } catch (const TableArgumentError& error) {
            return error.reason();
        }
        return {};
    }
};

Leader Of(const Cluster& group, std::size_t leader, std::size_t voter) {
    return {group.catalogs[leader], [&group, leader, voter](const std::function<void()>& call) {
        group.Pump(leader, voter, call);
    }};
}

// The columns and the options of table t, for a table without content.
StoreManifest Definition(const Path& root) {
    auto manifest = ReadStoreManifest(root / "tables" / "t").value();
    manifest.store_id = StoreId{};
    return manifest;
}

void EnableRanges(const Leader& leader) {
    Session s(leader.catalog);
    leader.pump([&] { Expect(s.Run("ENABLE FEATURE 'range_parts'"), "+OK\r\n"); });
}

// This group has the maps and one range over everything.
RangeRecords FirstRecords(const StoreId& group) {
    RangeRecords records;
    ClusterRecord cluster;
    cluster.id = Number(0xc1U);
    cluster.map_group = group;
    cluster.group = group;
    cluster.version = 1U;
    cluster.last_range = kFirst;
    records.cluster = cluster;
    GroupRecord own;
    own.name = "one";
    own.endpoints.push_back("chunks://a.example:4242/");
    records.groups.emplace(group, own);
    records.maps.emplace("terrain", MapRecord{RangeMap(2U, kFirst, group), {}});
    LocalRange range;
    range.map = "terrain";
    records.ranges.emplace(kFirst, range);
    return records;
}

void MakeCluster(const Leader& leader) {
    EnableRanges(leader);
    const auto group = leader.catalog->replication_group()->membership.group;
    const bool made = leader.Records([&](const RangeRecords& records) {
        assert(records == RangeRecords{});
        return FirstRecords(group);
    });
    assert(made);
}

bool AddTable(const Leader& leader, const std::string& table) {
    return leader.Parts([&](const RangeRecords& records) { return AddShardedTable(records, table, "terrain"); },
        [&](const std::string&, RangeId) { return Definition(leader.Root()); });
}

bool RemoveTable(const Leader& leader, const std::string& table) {
    return leader.Parts([&](const RangeRecords& records) { return RemoveShardedTable(records, table); });
}

std::vector<RangeEnd> Ends(const Leader& leader, RangeId range) {
    std::vector<RangeEnd> ends;
    for (const auto& [name, _] : leader.catalog->Ranges()->tables) {
        const auto part = leader.catalog->Require(PartName(name, range));
        const auto lease = part->Acquire();
        RangeEnd end;
        end.table = name;
        end.epoch = part->store_id();
        end.revision = lease->store().CompletedRevision().value();
        ends.push_back(std::move(end));
    }
    return ends;
}

void PlanTheSplit(const Leader& leader) {
    const auto group = leader.catalog->replication_group()->membership.group;
    bool changed = leader.Records([&](const RangeRecords& records) { return PlanSplit(records, kFirst, 0U, kBorder, group); });
    assert(changed);
    changed = leader.Records([](const RangeRecords& records) {
        return AcceptPlan(records, kSplit, records.changes.at(kSplit));
    });
    assert(changed);
    // A request that comes twice makes no entry.
    changed = leader.Records([](const RangeRecords& records) {
        return AcceptPlan(records, kSplit, records.changes.at(kSplit));
    });
    assert(!changed);
}

void BeginImports(const Leader& leader) {
    for (const auto range : {kLower, kUpper}) {
        const bool changed = leader.Parts(
            [&](const RangeRecords& records) {
                return BeginImport(records, range, kSplit, records.changes.at(kSplit), AnswerAbout(records, kFirst, kSplit));
            },
            [&](const std::string& table, RangeId) {
                return ReadStoreManifest(leader.Root() / "tables" / PartName(table, kFirst)).value();
            });
        assert(changed);
    }
}

bool Freeze(const Leader& leader) {
    const auto ends = Ends(leader, kFirst);
    return leader.Records([&](const RangeRecords& records) { return FreezeRange(records, kFirst, kSplit, ends); });
}

void HandOverAll(const Leader& leader) {
    for (const auto range : {kLower, kUpper}) {
        const bool changed = leader.Records([&](const RangeRecords& records) {
            const auto answer = AnswerAbout(records, kFirst, kSplit);
            return CompleteImport(records, range, answer, answer.ends);
        });
        assert(changed);
    }
    bool changed = leader.Records([](const RangeRecords& records) {
        const std::vector<RangeReport> reports{ReportOf(records, kLower).value(), ReportOf(records, kUpper).value()};
        return HandOver(records, kFirst, reports);
    });
    assert(changed);
    for (const auto range : {kLower, kUpper}) {
        changed = leader.Records([&](const RangeRecords& records) {
            return FinishImport(records, range, AnswerAbout(records, kFirst, kSplit));
        });
        assert(changed);
    }
}

void DropTheOldRange(const Leader& leader) {
    bool changed = leader.Records([](const RangeRecords& records) {
        return CloseChange(records, kSplit, AnswerAbout(records, kFirst, kSplit));
    });
    assert(changed);
    changed = leader.Records([](const RangeRecords& records) { return MarkPublished(records, kFirst, records); });
    assert(changed);
    changed = leader.Parts([](const RangeRecords& records) {
        const std::vector<RangeReport> reports{ReportOf(records, kLower).value(), ReportOf(records, kUpper).value()};
        return DropRange(records, kFirst, reports);
    });
    assert(changed);
}

std::vector<std::string> PartNames(const TableCatalog& catalog) {
    std::vector<std::string> names;
    for (const auto& table : catalog.List())
        if (ParsePartName(table.name)) names.push_back(table.name);
    std::ranges::sort(names);
    return names;
}

std::string Report(const Path& root) {
    std::ostringstream report;
    (void)VerifyDataDirectory(root, report);
    return report.str();
}

void ExpectVerified(const Path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
}

// These members have the same records, in memory and on disk, and the same parts.
// Each of them has applied the last entry.
void ExpectSameRanges(const Cluster& group, const std::vector<std::size_t>& members) {
    const auto first = members.front();
    const auto directory = [&](std::size_t member) { return ReadDataDirManifest(group.Path(member)).value(); };
    const auto want = ReadRangeFile(group.Path(first), directory(first).data_dir_id).value();
    const auto parts = PartNames(*group.catalogs[first]);
    for (const auto member : members) {
        const auto& root = group.Path(member);
        assert(!group.Writes(member).Failed());
        const auto have = ReadRangeFile(root, directory(member).data_dir_id).value();
        assert(have.records == want.records && have.applied == want.applied);
        assert(*group.catalogs[member]->Ranges() == want.records);
        CheckRangeDirectory(root, directory(member));
        assert(PartNames(*group.catalogs[member]) == parts);
        for (const auto& name : parts) {
            const auto mine = ReadStoreManifest(root / "tables" / name).value();
            const auto theirs = ReadStoreManifest(group.Path(first) / "tables" / name).value();
            assert(SerializeStoreManifest(mine) == SerializeStoreManifest(theirs));
            assert(*group.catalogs[member]->Require(name)->part() == *mine.part);
            assert(group.Position(member, name) == group.Position(first, name));
        }
    }
}

// A table, a split of its range and the end of the table, each step one entry on
// every member.
void EveryMemberKeepsTheRanges() {
    Cluster group;
    group.Elect(0U, 1U);
    const auto leader = Of(group, 0U, 1U);
    const auto same = [&] {
        group.CatchUp(0U, 1U);
        ExpectSameRanges(group, {0U, 1U});
    };
    MakeCluster(leader);
    same();
    const auto before = group[0].Status().last.index;
    assert(AddTable(leader, "world"));
    assert(group[0].Status().last.index == before + 1U);
    same();
    const auto old_part = PartName("world", kFirst);
    assert(old_part == "world.0000000000000001");
    assert(PartNames(*group.catalogs[1]) == std::vector<std::string>{old_part});
    const auto first = leader.Write(old_part, {0, 0, 0});
    assert(leader.Write(old_part, {kBorder, 0, 0}) == first + 1U);
    same();

    PlanTheSplit(leader);
    BeginImports(leader);
    same();
    assert(PartNames(*group.catalogs[1]).size() == 3U);
    const auto lower = PartName("world", kLower);
    const auto upper = PartName("world", kUpper);
    const auto epoch = group.catalogs[1]->Require(old_part)->store_id();
    assert(group.catalogs[1]->Require(lower)->part()->parent_epoch == epoch);
    // A copy has only the revisions of its source.
    assert(leader.Refusal(lower, {0, 0, 0}) == "range_not_here");
    (void)leader.Write(old_part, {1, 0, 0});

    assert(Freeze(leader));
    const auto last = group[0].Status().last;
    assert(leader.Refusal(old_part, {0, 0, 0}) == "range_not_here");
    assert(group[0].Status().last == last);
    same();
    HandOverAll(leader);
    same();
    assert(leader.Refusal(old_part, {0, 0, 0}) == "range_not_here");
    (void)leader.Write(lower, {kBorder - 1, 0, 0});
    (void)leader.Write(upper, {kBorder, 0, 0});
    assert(leader.Refusal(lower, {kBorder, 0, 0}) == "cross_range");
    DropTheOldRange(leader);
    same();
    assert((PartNames(*group.catalogs[0]) == std::vector<std::string>{lower, upper}));
    assert(!std::filesystem::exists(group.Path(1U) / "tables" / old_part));

    // A second table gets its parts at once, and its end takes all of them away.
    assert(AddTable(leader, "extra"));
    assert(RemoveTable(leader, "world"));
    same();
    assert(PartNames(*group.catalogs[1]).size() == 2U && !group.catalogs[1]->Find(lower));
    // The same name can come back.
    assert(AddTable(leader, "world"));
    (void)leader.Write(lower, {0, 0, 0});
    (void)leader.Write(upper, {kBorder, 0, 0});

    // C makes all of it at once, and every restart ends with the same.
    group.CatchUp(0U, 2U);
    group.CatchUp(0U, 1U);
    ExpectSameRanges(group, {0U, 1U, 2U});
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        ExpectSameRanges(group, {0U, 1U, 2U});
        group.ExpectClean(i);
    }
}

template <class Error, class Call>
void Refused(std::string_view part, const Call& call) {
    std::string message = "no refusal";
    try {
        call();
    } catch (const Error& error) {
        message = error.what();
    }
    ExpectPart(message, part);
}

void WhatDoesNotFitIsRefused() {
    Cluster group;
    group.Elect(0U, 1U);
    const auto leader = Of(group, 0U, 1U);
    const auto own = group.Group(0U).membership.group;
    auto last = group[0].Status().last;
    const auto unchanged = [&] { assert(group[0].Status().last == last && !group.Writes(0U).Failed()); };
    Refused<FeatureAdmissionError>("'range_parts' is disabled",
        [&] { (void)leader.Records([&](const RangeRecords&) { return FirstRecords(own); }); });
    unchanged();
    MakeCluster(leader);
    assert(AddTable(leader, "world"));
    last = group[0].Status().last;

    // A name belongs to one table, sharded or not.
    Refused<TableExistsError>("is not sharded", [&] { (void)AddTable(leader, "other"); });
    {
        Session s(group.catalogs[0]);
        ExpectPart(group.Write(0U, 1U, s, "CREATE TABLE world (n u16) CHUNK 4 x 4"), "sharded table 'world'");
        ExpectPart(group.Write(0U, 1U, s, "ALTER TABLE other RENAME TO world"), "sharded table 'world'");
        const auto tables = group.Write(0U, 1U, s, "SHOW TABLES");
        ExpectPart(tables, "other");
        assert(tables.find("world") == std::string::npos);
    }
    unchanged();
    // A part goes only with its range.
    Refused<TableArgumentError>("goes only with its range", [&] {
        leader.pump([&] {
            group.catalogs[0]->ChangeDirectory(CatalogChange::kTable, group.Writes(0U).ServingTerm(),
                [&] { group.catalogs[0]->Drop(PartName("world", kFirst)); });
        });
    });
    Refused<std::invalid_argument>("only together with its parts",
        [&] { (void)leader.Records([](const RangeRecords& records) { return RemoveShardedTable(records, "world"); }); });
    Refused<std::invalid_argument>("only together with its table directory", [&] {
        (void)leader.Records([](const RangeRecords& records) {
            auto next = records;
            next.ranges.clear();
            return next;
        });
    });
    unchanged();

    // A freeze names the parts by their epochs, and all of them.
    PlanTheSplit(leader);
    last = group[0].Status().last;
    auto ends = Ends(leader, kFirst);
    const auto freeze = [&] {
        (void)leader.Records([&](const RangeRecords& records) { return FreezeRange(records, kFirst, kSplit, ends); });
    };
    ends.front().epoch = Number(9U);
    Refused<RangeStepRefusedError>("does not end with the part", freeze);
    ends.clear();
    Refused<std::invalid_argument>("does not name the end", freeze);
    // No table comes while a range changes.
    Refused<RangeStepRefusedError>("being split or moved", [&] { (void)AddTable(leader, "late"); });
    unchanged();

    // The records change while a statement prepares its parts.
    Refused<TableArgumentError>("changed meanwhile", [&] {
        bool begun = false;
        (void)leader.Parts(
            [&](const RangeRecords& records) {
                return BeginImport(records, kLower, kSplit, records.changes.at(kSplit), AnswerAbout(records, kFirst, kSplit));
            },
            [&](const std::string& table, RangeId) {
                // This thread already runs a statement that the test drives.
                if (!std::exchange(begun, true)) {
                    const bool cancelled = group.Writes(0U).ChangeRanges(group.Writes(0U).ServingTerm(),
                        [](const RangeRecords& records) { return CancelChange(records, kFirst, kSplit); });
                    assert(cancelled);
                }
                return ReadStoreManifest(leader.Root() / "tables" / PartName(table, kFirst)).value();
            });
    });
    assert(group[0].Status().last.index == last.index + 1U && !group.Writes(0U).Failed());
    assert(std::filesystem::is_empty(group.Path(0U) / ".chunkdb.staging"));
    (void)leader.Write(PartName("world", kFirst), {0, 0, 0});
    group.CatchUp(0U, 1U);
    ExpectSameRanges(group, {0U, 1U});
}

// What a member refuses before it stores the entry.
void WrongEntriesAreNotStored() {
    const auto group = Number(1U);
    const auto before = FirstRecords(group);
    auto after = AddShardedTable(before, "world", "terrain");
    const auto stored = [](std::vector<std::uint8_t> payload) { return DirectoryLogEntry{{1U, 2U}, std::move(payload)}; };

    const auto records = stored(EncodeRangeEntry(MakeRangeEntry({}, before)));
    CheckTableEntry(records);
    auto digest = RangeRecordsDigest({});
    Refused<std::runtime_error>("before the feature", [&] { FollowRanges(records, 0U, &digest); });
    FollowRanges(records, kFeatureRangeParts, &digest);
    assert(digest == RangeRecordsDigest(before));
    Refused<std::runtime_error>("does not follow", [&] { FollowRanges(records, kFeatureRangeParts, &digest); });

    // A table without its parts, and parts without their range.
    Refused<std::runtime_error>("together with its parts",
        [&] { CheckTableEntry(stored(EncodeRangeEntry(MakeRangeEntry(before, after)))); });
    ChangeEntry change;
    change.version_floor = 1U;
    change.tables.push_back({.action = ChangeTable::Action::kDrop, .epoch = Number(7U), .name = PartName("world", kFirst)});
    Refused<std::runtime_error>("only with its range", [&] { CheckTableEntry(stored(EncodeChangeEntry(change))); });
    change.ranges = MakeRangeEntry(after, before);
    const auto dropping = stored(EncodeChangeEntry(change));
    CheckTableEntry(dropping);
    assert(DecodeChangeEntry(dropping.payload) == change);
    digest = RangeRecordsDigest(after);
    FollowRanges(dropping, kFeatureRangeParts, &digest);
    assert(digest == RangeRecordsDigest(before));
    change.tables.front().name = "world";
    Refused<std::runtime_error>("only with new and dropped parts", [&] { CheckTableEntry(stored(EncodeChangeEntry(change))); });

    RangeImportEntry piece;
    piece.change = kSplit;
    piece.epoch = Number(8U);
    piece.deletion_floor = 0U;
    Refused<std::runtime_error>("upgrade this member", [&] { CheckTableEntry(stored(EncodeRangeImportEntry(piece))); });
}

// One entry makes at most 64 parts.
void OneEntryHasSixtyFourParts() {
    const auto divided = [](const StoreId& group, std::size_t ranges) {
        auto records = FirstRecords(group);
        std::vector<RangePart> parts{{kFirst, group, RangeBox{}}};
        records.ranges.clear();
        for (RangeId id = 2U; id <= ranges; ++id) {
            const auto [below, rest] = SplitBox(parts.back().box, 0U, static_cast<std::int64_t>(id));
            parts.back().box = below;
            parts.push_back({id, group, rest});
        }
        for (const auto& part : parts) {
            LocalRange range;
            range.map = "terrain";
            range.box = part.box;
            records.ranges.emplace(part.range, range);
        }
        records.maps.at("terrain").map = RangeMap::FromParts(2U, parts);
        records.cluster->last_range = ranges;
        return records;
    };
    for (const std::size_t ranges : {std::size_t{65U}, std::size_t{64U}}) {
        Cluster group;
        group.Elect(0U, 1U);
        const auto leader = Of(group, 0U, 1U);
        EnableRanges(leader);
        const bool made = leader.Records(
            [&](const RangeRecords&) { return divided(group.Group(0U).membership.group, ranges); });
        assert(made);
        const auto last = group[0].Status().last;
        if (ranges > 64U) {
            Refused<TableArgumentError>("at most 64 parts", [&] { (void)AddTable(leader, "world"); });
            assert(group[0].Status().last == last && PartNames(*group.catalogs[0]).empty());
            continue;
        }
        assert(AddTable(leader, "world"));
        assert(PartNames(*group.catalogs[0]).size() == ranges);
        group.CatchUp(0U, 1U);
        group.Crash(1U);
        ExpectSameRanges(group, {0U, 1U});
        assert(RemoveTable(leader, "world"));
        assert(PartNames(*group.catalogs[0]).empty());
    }
}

// The leadership ends while a change of parts waits for its quorum. The next
// leader has all of it or nothing.
void ANewLeaderDecidesAChange() {
    for (const bool kept : {false, true}) {
        Cluster group;
        group.Elect(0U, 1U);
        MakeCluster(Of(group, 0U, 1U));
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        auto change = std::async(std::launch::async, [&] {
            const Leader waiting{group.catalogs[0], [](const std::function<void()>& call) { call(); }};
            return Throws([&] { (void)AddTable(waiting, "world"); });
        });
        group.AwaitPending(0U, 1U);
        assert(group[0].SyncLog());
        if (kept) {
            // B stores the entry, and its receipt is lost with the leader.
            const auto request = group[0].Request(Id("b")).value();
            assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
        }
        group.Elect(1U, 2U);
        assert(PartNames(*group.catalogs[1]).size() == (kept ? 1U : 0U));
        group.CatchUp(1U, 0U);
        assert(change.get());
        // The next leader goes on with the records that it has.
        const auto next = Of(group, 1U, 2U);
        if (!kept) assert(AddTable(next, "world"));
        (void)next.Write(PartName("world", kFirst), {0, 0, 0});
        group.CatchUp(1U, 0U);
        group.CatchUp(1U, 2U);
        ExpectSameRanges(group, {0U, 1U, 2U});
    }
}

// A member that cannot write its ranges stops, and its start goes on.
void AFailedWriteStopsTheMember() {
    Cluster group;
    group.Elect(0U, 1U);
    const auto leader = Of(group, 0U, 1U);
    MakeCluster(leader);
    assert(AddTable(leader, "world"));
    group.CatchUp(0U, 1U);
    for (const bool parts : {false, true}) {
        if (parts) assert(RemoveTable(leader, "world"));
        else PlanTheSplit(leader);
        while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
        {
            const txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RANGES_WRITE_FAIL_ONCE", "1");
            group.Drain(1U);
        }
        assert(group.Writes(1U).Failed());
        group.Crash(1U);
        group.CatchUp(0U, 1U);
        ExpectSameRanges(group, {0U, 1U});
        if (parts) return;
        const bool cancelled = leader.Records([](const RangeRecords& records) {
            auto next = CancelChange(records, kFirst, kSplit);
            return CloseChange(next.value(), kSplit, AnswerAbout(next.value(), kFirst, kSplit));
        });
        assert(cancelled);
        group.CatchUp(0U, 1U);
    }
}

CatalogConfig Standalone(const Path& root) {
    CatalogConfig config;
    config.data_dir = root;
    return config;
}

CatalogConfig SingleConfig(const Path& root) {
    auto config = Standalone(root);
    config.replication = std::make_shared<const ReplicationOptions>();
    return config;
}

// A group of one voter decides alone, so its own threads finish a statement.
Leader Serve(const std::shared_ptr<TableCatalog>& catalog) {
    const auto& group = *catalog->replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
    return {catalog, [](const std::function<void()>& call) { call(); }};
}

// A group in the middle of a split, with a grant on its table.
void PrepareSplitting(const Leader& leader) {
    MakeCluster(leader);
    assert(AddTable(leader, "world"));
    (void)leader.Write(PartName("world", kFirst), {0, 0, 0});
    PlanTheSplit(leader);
    BeginImports(leader);
    assert(Freeze(leader));
}

void CopiesAndBackupsHaveTheRanges() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    const auto leader = Of(group, 0U, 1U);
    PrepareSplitting(leader);
    group.CatchUp(0U, 1U);
    const auto records = *group.catalogs[1]->Ranges();
    const auto root = std::filesystem::canonical(group.temp.path());
    (void)group.catalogs[1]->BackupTo(root / "backup", {});
    ExpectVerified(root / "backup");
    RestoreBackup(root / "backup", root / "restored");
    ExpectVerified(root / "restored");
    {
        const auto manifest = ReadDataDirManifest(root / "restored").value();
        const auto file = ReadRangeFile(root / "restored", manifest.data_dir_id).value();
        assert(file.applied == DirectoryLogPosition{} && file.records.cluster == records.cluster);
        // The tables have new epochs, and the ends name them.
        const auto part = ReadStoreManifest(root / "restored" / "tables" / PartName("world", kFirst)).value();
        assert(file.records.ranges.at(kFirst).ends.front().epoch == part.store_id);
        assert(records.ranges.at(kFirst).ends.front().epoch != part.store_id);
    }
    for (const auto mode : {AccessMode::kReadWrite, AccessMode::kReadOnly})
        Refused<std::invalid_argument>("--replication-create", [&] {
            auto config = Standalone(root / "restored");
            config.access_mode = mode;
            const TableCatalog refused(std::move(config));
        });
    ReplicationStartupRequest request;
    request.member = "a";
    request.endpoint = "chunks://a.example:4242/";
    request.create = true;
    CreateReplicationGroup(Standalone(root / "restored"), std::nullopt, request);
    {
        const auto restored = Serve(std::make_shared<TableCatalog>(SingleConfig(root / "restored")));
        const auto kept = restored.catalog->Ranges();
        assert(kept->ranges.size() == records.ranges.size() && PartNames(*restored.catalog).size() == 3U);
        // The ranges belong to the old group until a record says otherwise.
        const bool thawed = restored.Records([](const RangeRecords& held) { return CancelChange(held, kFirst, kSplit); });
        assert(thawed && restored.catalog->Ranges()->ranges.at(kFirst).writable());
        assert(restored.Refusal(PartName("world", kFirst), {0, 0, 0}) == "range_not_here");
    }
    ExpectVerified(root / "restored");

    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    TakeDirectory(group, 0U);
    group.CatchUp(0U, 2U);
    ExpectSameRanges(group, {0U, 2U});
    group.Crash(2U);
    ExpectSameRanges(group, {0U, 2U});
    // It goes on from there, also as leader.
    group.CatchUp(0U, 1U);
    group.Elect(2U, 1U);
    const auto next = Of(group, 2U, 1U);
    HandOverAll(next);
    DropTheOldRange(next);
    group.CatchUp(2U, 0U);
    group.CatchUp(2U, 1U);
    ExpectSameRanges(group, {0U, 1U, 2U});
}

void DamageIsFound() {
    Cluster group;
    group.Elect(0U, 1U);
    MakeCluster(Of(group, 0U, 1U));
    assert(AddTable(Of(group, 0U, 1U), "world"));
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    group.Kill(1U);
    ExpectVerified(group.Path(1U));
    const auto damaged = group.temp.path() / "damaged";
    const auto found = [&](std::string_view part, const std::function<void(const Path&)>& damage) {
        std::filesystem::remove_all(damaged);
        CopyDirectory(group.Path(1U), damaged);
        damage(damaged);
        ExpectPart(Report(damaged), part);
        assert(Throws([&] { const TableCatalog refused(SingleConfig(damaged)); }));
    };
    const auto rewrite = [&](const Path& root, const auto& change) {
        auto file = ReadRangeFile(root, ReadDataDirManifest(root).value().data_dir_id).value();
        change(file);
        AtomicWrite(root / kRangesFileName, EncodeRangeFile(file), true, true);
    };
    found("ranges_invalid", [](const Path& root) {
        auto bytes = LoadFile(root / kRangesFileName, kMaxRangeFileBytes);
        bytes[bytes.size() / 2U] ^= 1U;
        AtomicWrite(root / kRangesFileName, bytes, true, true);
    });
    found("ranges_invalid", [](const Path& root) { std::filesystem::remove(root / kRangesFileName); });
    found("ranges_invalid", [&](const Path& root) {
        rewrite(root, [](RangeFile& file) { file.directory = Number(5U); });
    });
    found("replication_log_invalid", [&](const Path& root) {
        rewrite(root, [](RangeFile& file) { ++file.records.cluster->version; });
    });
    found("replication_log_invalid", [&](const Path& root) {
        rewrite(root, [](RangeFile& file) { --file.applied.index; });
    });
    found("is missing", [](const Path& root) {
        std::filesystem::remove_all(root / "tables" / PartName("world", kFirst));
    });
    found("ranges_invalid", [](const Path& root) {
        const auto tables = root / "tables";
        std::filesystem::rename(tables / PartName("world", kFirst), tables / PartName("world", kLower));
    });
    group.Open(1U);
}

constexpr const char* kBeforeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE";
constexpr const char* kAfterMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE";
constexpr const char* kFileBefore = "CHUNKDB_FAILPOINT_CRASH_RANGES_BEFORE_REPLACE_ONCE";
constexpr const char* kFileAfter = "CHUNKDB_FAILPOINT_CRASH_RANGES_AFTER_REPLACE_ONCE";
constexpr const char* kUsersBefore = "CHUNKDB_FAILPOINT_CRASH_USERS_BEFORE_RENAME_ONCE";
constexpr const char* kUsersAfter = "CHUNKDB_FAILPOINT_CRASH_USERS_AFTER_RENAME_ONCE";
constexpr const char* kUndecided = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_BEFORE_DECISION_ONCE";
constexpr const char* kStep1 = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_BEFORE_STEP_1_ONCE";
constexpr const char* kStep2 = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_BEFORE_STEP_2_ONCE";
constexpr const char* kStep3 = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_BEFORE_STEP_3_ONCE";
constexpr const char* kStep4 = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_BEFORE_STEP_4_ONCE";
constexpr const char* kStep5 = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_BEFORE_STEP_5_ONCE";
constexpr const char* kOpened = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_AFTER_OPEN_ONCE";

struct Point {
    const char* name;
    // Whether this member has begun the change there, so that its start finishes
    // it without a leader.
    bool begun = true;
};

// What a crash interrupts: "add" and "remove" a table with its part, "freeze" a
// range.
std::vector<Point> Points(std::string_view change) {
    if (change == "freeze")
        return {{"CHUNKDB_FAILPOINT_CRASH_REPLICATION_RANGES_BEFORE_FILE_ONCE", false}, {kFileBefore, false}, {kFileAfter},
            {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_RANGES_AFTER_FILE_ONCE"}};
    if (change == "add")
        return {{kBeforeMarker, false}, {kAfterMarker}, {kStep1}, {"CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE"},
            {kStep2}, {kFileBefore}, {kFileAfter}, {kStep3}, {kStep4}, {kStep5}, {kOpened}};
    return {{kBeforeMarker, false}, {kAfterMarker}, {kStep1}, {kStep2}, {kFileBefore}, {kFileAfter}, {kStep3},
        {"CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_RENAME_ONCE"}, {kStep4}, {kUsersBefore}, {kUsersAfter}, {kStep5}, {kOpened}};
}

// Everything before the change. The user reader gets a right on the table.
void Prepare(const Leader& leader, std::string_view change) {
    MakeCluster(leader);
    if (change == "add") return;
    assert(AddTable(leader, "world"));
    const auto users = std::make_shared<UserRegistry>(leader.Root(), std::nullopt, std::array<std::uint8_t, 32>{});
    leader.catalog->AttachUsers(users);
    leader.pump([&] {
        leader.catalog->ChangeDirectory(CatalogChange::kUsers, leader.Writes().ServingTerm(),
            [&] { users->Grant("reader", "world", Right::kRead); });
    });
    if (change == "freeze") PlanTheSplit(leader);
}

void Make(const Leader& leader, std::string_view change) {
    if (change != "add") (void)leader.Write(PartName("world", kFirst), {0, 0, 0});
    if (change == "add") (void)AddTable(leader, "world");
    else if (change == "remove") (void)RemoveTable(leader, "world");
    else (void)Freeze(leader);
}

// Every part of the change is there, or none is.
void ExpectState(const TableCatalog& catalog, std::string_view change, bool made) {
    const auto& root = catalog.data_dir();
    const auto records = catalog.Ranges();
    CheckRangeDirectory(root, ReadDataDirManifest(root).value());
    const bool table = change == "freeze" || (change == "add") == made;
    assert(records->tables.contains("world") == table);
    assert(std::filesystem::exists(root / "tables" / PartName("world", kFirst)) == table);
    assert(static_cast<bool>(catalog.Find(PartName("world", kFirst))) == table);
    assert((records->ranges.at(kFirst).state == RangeState::kFrozen) == (change == "freeze" && made));
    if (change != "add") {
        const auto users = ReadUsersFile(root).value();
        assert(users.users.at("reader").grants.contains("world") == table);
    }
    for (const auto* const directory : {".chunkdb.staging", ".chunkdb.dropped"})
        assert(!std::filesystem::exists(root / directory) || std::filesystem::is_empty(root / directory));
}

int LeaderChild(const Path& root, std::string_view change, const char* point) {
    const auto leader = Serve(std::make_shared<TableCatalog>(SingleConfig(root)));
    const txn_test::ScopedEnv failpoint(point, "1");
    Make(leader, change);
    return 3;
}

// The same on B, which follows. The parent finds its directory in `out`.
int FollowerChild(const Path& out, std::string_view change, const char* point) {
    Cluster group;
    group.Elect(0U, 1U);
    const auto leader = Of(group, 0U, 1U);
    Prepare(leader, change);
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    Make(leader, change);
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    std::ofstream(out) << group.Path(1U).string();
    const txn_test::ScopedEnv failpoint(point, "1");
    group.Drain(1U);
    return 3;
}

// C stops while it installs a copy of the leader's directory.
int CopyChild(const Path& out, const char* point) {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    PrepareSplitting(Of(group, 0U, 1U));
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    std::ofstream(out) << group.Path(2U).string();
    TakeDirectory(group, 0U, [&] {
        // Only the installation is of interest.
        static std::optional<txn_test::ScopedEnv> failpoint;
        failpoint.emplace(point, "1");
    });
    return 3;
}

// Stops again while the start finishes the change.
int OpenChild(const Path& root, const char* point) {
    const txn_test::ScopedEnv failpoint(point, "1");
    (void)std::make_shared<TableCatalog>(SingleConfig(root));
    return 3;
}

void ExpectCrash(const std::string& executable, const std::vector<std::string>& arguments) {
    test::ChildProcess child(executable, arguments);
    if (const auto code = child.Wait(); code != 86)
        Expect(arguments.back() + " exited " + std::to_string(code) + '\n' + child.Output(), "86");
}

constexpr std::array<const char*, 3U> kChanges{"add", "remove", "freeze"};

void LeaderCrashBoundaries(const std::string& executable) {
    Cluster group(1U);
    group.catalogs[0].reset();
    const auto prepared = group.temp.path() / "prepared";
    const auto root = group.temp.path() / "crashed";
    for (const char* const change : kChanges) {
        std::filesystem::remove_all(prepared);
        CopyDirectory(group.Path(0U), prepared);
        Prepare(Serve(std::make_shared<TableCatalog>(SingleConfig(prepared))), change);
        auto points = Points(change);
        if (std::string_view(change) != "freeze") points.push_back({kUndecided, false});
        for (const auto& point : points) {
            std::filesystem::remove_all(root);
            CopyDirectory(prepared, root);
            ExpectCrash(executable, {"--leader-child", root.string(), change, point.name});
            ExpectVerified(root);
            {
                const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
                if (point.begun) ExpectState(*catalog, change, true);
                // The only voter keeps the entry in its next term if it has it.
                const auto leader = Serve(catalog);
                const bool made = std::string_view(point.name) != kUndecided;
                ExpectState(*catalog, change, made);
                if (!made) {
                    Make(leader, change);
                    ExpectState(*catalog, change, true);
                }
            }
            ExpectVerified(root);
        }
    }
}

std::string Written(const Path& out) {
    std::string directory;
    std::ifstream input(out);
    std::getline(input, directory);
    return directory;
}

void FollowerCrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-ranges"};
    const auto out = temp.path() / "directory";
    for (const char* const change : kChanges) {
        const auto points = Points(change);
        for (const auto& point : points) {
            ExpectCrash(executable, {"--follower-child", out.string(), change, point.name});
            const Path root(Written(out));
            ExpectVerified(root);
            // Each later point stops one start, and the next one goes on.
            if (std::string_view(point.name) == kAfterMarker) {
                for (std::size_t later = 2U; later < points.size(); ++later) {
                    ExpectCrash(executable, {"--open-child", root.string(), points[later].name});
                    ExpectVerified(root);
                }
            }
            for (unsigned int i = 0U; i < 2U; ++i) {
                ExpectState(*std::make_shared<TableCatalog>(SingleConfig(root)), change, point.begun);
                ExpectVerified(root);
            }
            std::filesystem::remove_all(root.parent_path());
        }
    }
    // An installed copy brings the ranges after its tables. Before the guard is in
    // place the member has only the feature and an empty file.
    constexpr const char* kFeatures = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_AFTER_FEATURES_ONCE";
    for (const char* const point : {kFileBefore, kFileAfter, kFeatures,
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_RANGES_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_AFTER_RANGES_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_LOG_ONCE"}) {
        ExpectCrash(executable, {"--copy-child", out.string(), point});
        const Path root(Written(out));
        ExpectVerified(root);
        const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
        if (point == kFileBefore || point == kFileAfter || point == kFeatures) {
            assert(*catalog->Ranges() == RangeRecords{} && PartNames(*catalog).empty());
        } else {
            assert(catalog->Ranges()->ranges.at(kFirst).state == RangeState::kFrozen && PartNames(*catalog).size() == 3U);
        }
        CheckRangeDirectory(root, ReadDataDirManifest(root).value());
        std::filesystem::remove_all(root.parent_path());
    }
}

void NamesOfParts() {
    assert(PartName("world", 7U) == "world.0000000000000007");
    assert(PartName(std::string(kMaxShardedTableName, 'w'), std::numeric_limits<RangeId>::max()).size() == kMaxTableNameLength);
    assert((ParsePartName("a.00000000000000ff") == std::pair(std::string("a"), RangeId{255U})));
    for (const std::string name : {"world", "world.", "world.7", "world.0000000000000000", "world.000000000000000G",
             "world.00000000000000FF", ".0000000000000007", "con.0000000000000007", "a.b.0000000000000007"}) {
        assert(!ParsePartName(name));
        assert(IsTableDirectoryName(name) == IsValidTableName(name));
    }
    assert(!ParsePartName(std::string(kMaxShardedTableName + 1U, 'w') + ".0000000000000007"));
    assert(!IsValidTableName("world.0000000000000007") && IsTableDirectoryName("world.0000000000000007"));

    TablePart part;
    part.map = "terrain";
    part.range = 7U;
    part.box = SplitBox(RangeBox{}, 1U, -3).second;
    part.parent_epoch = Number(4U);
    assert(DecodeTablePart(EncodeTablePart(part)) == part);
    part.dims = 3U;
    part.box = SplitBox(part.box, 2U, 5).first;
    const auto bytes = EncodeTablePart(part);
    assert(DecodeTablePart(bytes) == part);
    for (std::size_t size = 0U; size < bytes.size(); ++size)
        assert(Throws([&] { (void)DecodeTablePart(std::span(bytes).first(size)); }));
    // A map over two axes does not limit z.
    part.dims = 2U;
    assert(Throws([&] { (void)EncodeTablePart(part); }));
}

}  // namespace

int main(int argc, char** argv) {
    const std::string_view mode = argc > 1 ? argv[1] : "";
    if (argc == 5 && mode == "--leader-child") return LeaderChild(argv[2], argv[3], argv[4]);
    if (argc == 5 && mode == "--follower-child") return FollowerChild(argv[2], argv[3], argv[4]);
    if (argc == 4 && mode == "--copy-child") return CopyChild(argv[2], argv[3]);
    if (argc == 4 && mode == "--open-child") return OpenChild(argv[2], argv[3]);
    if (argc == 2 && mode == "--crash") {
        LeaderCrashBoundaries(argv[0]);
        return 0;
    }
    if (argc == 2 && mode == "--follower-crash") {
        FollowerCrashBoundaries(argv[0]);
        return 0;
    }
    NamesOfParts();
    WrongEntriesAreNotStored();
    EveryMemberKeepsTheRanges();
    WhatDoesNotFitIsRefused();
    OneEntryHasSixtyFourParts();
    ANewLeaderDecidesAChange();
    AFailedWriteStopsTheMember();
    CopiesAndBackupsHaveTheRanges();
    DamageIsFound();
    return 0;
}
