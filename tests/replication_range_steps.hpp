#pragma once

// The steps of a cluster with one group, for tests with the harness of
// replication_cluster.hpp: a map, sharded tables, and a split that stays in the
// group. No chunk is copied, so the new parts stay empty.

#include <cassert>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "chunkdb/table_catalog.hpp"
#include "range_change.hpp"
#include "range_map.hpp"
#include "range_records.hpp"
#include "range_store.hpp"
#include "replication_cluster.hpp"
#include "replication_group.hpp"
#include "replication_writes.hpp"
#include "store_manifest.hpp"
#include "table_part.hpp"
#include "txn_group.hpp"

namespace chunkdb::replication_test {

inline constexpr RangeId kFirst = 1U;
inline constexpr RangeId kLower = 2U;
inline constexpr RangeId kUpper = 3U;
inline constexpr RangeChangeId kSplit = 1U;
// The first chunk of the upper range.
inline constexpr std::int64_t kBorder = 8;

inline StoreId Number(std::uint8_t number) {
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
    [[nodiscard]] std::filesystem::path Root() const { return catalog->data_dir(); }

    // One entry with records alone.
    [[nodiscard]] bool Records(const ReplicationWrites::RangeStep& step) const {
        bool changed = false;
        pump([&] { changed = Writes().ChangeRanges(Writes().ServingTerm(), step); });
        return changed;
    }
    // One entry with the parts that come and go too.
    [[nodiscard]] bool Parts(const TableCatalog::RangeStep& step, const TableCatalog::PartSource& source = {}) const {
        bool changed = false;
        pump([&] {
            catalog->ChangeDirectory(CatalogChange::kParts, Writes().ServingTerm(),
                [&] { changed = catalog->ChangeParts(step, source); });
        });
        return changed;
    }
    // Gives the first block of a chunk a new value, and returns the revision.
    std::uint64_t Write(const std::string& part, const ChunkCoord& coord) const {
        return Edit(part, coord, [&](ChunkStore& store, ChunkState& state) {
            const std::uint64_t value = store.CompletedRevision().value() % 60000U + 1U;
            store.SetBlockInState(state, coord.x * 4, coord.y * 4, {{"n", value}});
        });
    }
    std::uint64_t Edit(const std::string& part, const ChunkCoord& coord,
        const std::function<void(ChunkStore&, ChunkState&)>& change) const {
        const auto lease = catalog->Require(part)->Acquire();
        auto& store = lease->store();
        TxnGroupEdit edit{.coord = coord, .apply = [&](ChunkState& state, std::uint64_t) {
            change(store, state);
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

inline Leader Of(const Cluster& group, std::size_t leader, std::size_t voter) {
    return {group.catalogs[leader], [&group, leader, voter](const std::function<void()>& call) {
        group.Pump(leader, voter, call);
    }};
}

// A new table of the map with the definition of another one.
inline TableRecord RecordLike(const StoreManifest& manifest, const StoreId& id = NewStoreId()) {
    TableRecord record;
    record.map = "terrain";
    record.id = id;
    record.definition = SharedDefinition(id, manifest, {});
    record.created = record.definition.digest();
    return record;
}
// A definition with one column and 4 x 4 chunks, for records without a directory.
inline TableRecord SmallTable(std::uint8_t id = 0xaaU) {
    StoreManifest manifest;
    manifest.geometry.chunk_width_blocks = manifest.geometry.chunk_height_blocks = 4U;
    manifest.schema = SingleBitsColumnSchema(manifest.geometry.block_bits);
    return RecordLike(manifest, Number(id));
}

inline void EnableRanges(const Leader& leader) {
    Session s(leader.catalog);
    leader.pump([&] { Expect(s.Run("ENABLE FEATURE 'range_parts'"), "+OK\r\n"); });
}

// This group has the maps and one range over everything.
inline RangeRecords FirstRecords(const StoreId& group) {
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

inline void MakeCluster(const Leader& leader) {
    EnableRanges(leader);
    const auto group = leader.catalog->replication_group()->membership.group;
    const bool made = leader.Records([&](const RangeRecords& records) {
        assert(records == RangeRecords{});
        return FirstRecords(group);
    });
    assert(made);
}

inline bool AddTable(const Leader& leader, const std::string& table, const std::string& like = "t") {
    const auto record = RecordLike(ReadStoreManifest(leader.Root() / "tables" / like).value());
    return leader.Parts([&](const RangeRecords& records) { return AddShardedTable(records, table, record); });
}

inline bool RemoveTable(const Leader& leader, const std::string& table) {
    return leader.Parts([&](const RangeRecords& records) { return RemoveShardedTable(records, table); });
}

inline std::vector<RangeEnd> Ends(const Leader& leader, RangeId range) {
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

inline void PlanTheSplit(const Leader& leader) {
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

inline void BeginImports(const Leader& leader) {
    for (const auto range : {kLower, kUpper}) {
        const bool changed = leader.Parts(
            [&](const RangeRecords& records) {
                return BeginImport(records, range, kSplit, records.changes.at(kSplit), AnswerAbout(records, kFirst, kSplit));
            },
            [&](const std::string& table, RangeId) {
                return leader.catalog->Require(PartName(table, kFirst))->store_id();
            });
        assert(changed);
    }
}

inline bool Freeze(const Leader& leader) {
    const auto ends = Ends(leader, kFirst);
    return leader.Records([&](const RangeRecords& records) { return FreezeRange(records, kFirst, kSplit, ends); });
}

inline void HandOverAll(const Leader& leader) {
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

inline void PublishTheSplit(const Leader& leader) {
    bool changed = leader.Records([](const RangeRecords& records) {
        return CloseChange(records, kSplit, AnswerAbout(records, kFirst, kSplit));
    });
    assert(changed);
    changed = leader.Records([](const RangeRecords& records) { return MarkPublished(records, kFirst, records); });
    assert(changed);
}

inline void DropTheOldRange(const Leader& leader) {
    const bool changed = leader.Parts([](const RangeRecords& records) {
        const std::vector<RangeReport> reports{ReportOf(records, kLower).value(), ReportOf(records, kUpper).value()};
        return DropRange(records, kFirst, reports);
    });
    assert(changed);
}

}  // namespace chunkdb::replication_test
