// Statements on sharded tables (docs/reference/tables/range-statements.md, Statements
// on a whole table). The range records have the definition of each table, in every
// group of the cluster. A statement changes the record first, also in a group without a
// range of the table, and then the parts that this group has, all in one entry.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "chunk_store_internal.hpp"
#include "chunkdb/byte_budget.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slot_records.hpp"
#include "migration_unit.hpp"
#include "migrations.hpp"
#include "migrations_records.hpp"
#include "range_route.hpp"
#include "range_store.hpp"
#include "replication_group.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "statement_control.hpp"
#include "table_indexes.hpp"
#include "store_manifest.hpp"
#include "table_part.hpp"
#include "user_registry.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {

using Kind = MigrationRequest::Kind;

// Groups learn of a statement one after another, so with several of them it has to say
// what it changes.
bool IsOnlyGroup(const RangeRecords& records) {
    return records.cluster->group == records.cluster->map_group && records.groups.size() <= 1U;
}

RangeRefusedError OtherDefinition(const char* reason, const std::string& message, const TableRecord& table) {
    const auto key = StoreIdHex(DefinitionKey(table));
    return {reason, message + "; this group has definition " + std::to_string(table.version) + " with the key '" + key +
        "'; nothing was changed", {{"definition", std::to_string(table.version)}, {"key", key}}};
}

// Groups can join while a statement runs, so this is asked again under the order mutex.
void RequireKey(const MigrationRequest& step, const RangeRecords& records, const TableRecord& table) {
    if (step.at_definition || IsOnlyGroup(records)) return;
    throw OtherDefinition("definition_required", "the cluster has several groups, so a statement on table '" + step.table +
        "' has to name the definition that it changes with AT DEFINITION", table);
}

// Whether the statement is still to be made here. A repeat of the last one is not.
// `first` is its first step on the table.
bool Follows(const MigrationRequest& first, const crypto::Sha256Digest& statement, const RangeRecords& records,
    const TableRecord& table) {
    RequireKey(first, records, table);
    if (!first.at_definition || *first.at_definition == DefinitionKey(table)) return true;
    if (table.version != 1U && *first.at_definition == table.previous && table.change == statement) return false;
    throw OtherDefinition("other_definition", "table '" + first.table + "' does not have the definition '" +
        StoreIdHex(*first.at_definition) + "' in this group", table);
}

// A definition while the steps change it.
struct Work {
    TableRecord record{};
    // The first step on the table.
    const MigrationRequest* first = nullptr;
    StoreManifest manifest{};
    FeedSlotRecords slots{};
    std::set<std::string> dropped_slots{};
    // A repeat changes nothing.
    bool follows = false;
};

bool AlterDefinition(const MigrationRequest& step, bool first, StoreManifest& manifest) {
    if (step.columns_if_needed && !step.columns_if_needed(step.chunk_column ? *manifest.chunk_schema : manifest.schema)) return false;
    const auto schema = manifest.schema;
    const auto chunk_schema = *manifest.chunk_schema;
    if (auto checked = WithStoredValueCheck(step, schema)) {
        if (!first)
            throw std::invalid_argument("a step that checks stored values, as a narrowing does, can only be the first one of a migration");
        manifest.schema = step.add_check ? AddPendingCheck(*checked)
            : step.drop_null ? DropColumnNull(*checked, *step.drop_null)
            : NarrowColumnType(*checked, step.narrowing->first, step.narrowing->second);
    } else if (step.narrowing) {
        manifest.schema = ChangeColumnType(schema, step.narrowing->first, step.narrowing->second, Conversion::kExact);
    } else {
        step.alter(manifest);
    }
    AlignManifestSchemaDomains(&manifest, schema, chunk_schema);
    RequireCompatibleIndexColumns(manifest.indexes, schema, manifest.schema);
    if (const auto reason = UnsupportedSchemaReason(manifest.schema); !reason.empty()) throw std::invalid_argument(reason);
    manifest.geometry.block_bits = FixedBitsPerBlock(manifest.schema);
    (void)Geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    RequireValidTableOptions(DecodeTableOptions(manifest.options));
    return true;
}

// Every group picks the same ID, because it belongs to the definition.
void CreateIndexOf(const MigrationRequest& step, const FeatureFlags& features, StoreManifest& manifest) {
    if (!IsValidIndexName(step.index)) throw std::invalid_argument("invalid secondary index name");
    RequireFeature(features, *FindFeature("secondary_indexes"));
    if (std::ranges::find(manifest.indexes, step.index, &TableIndexDefinition::name) != manifest.indexes.end()) {
        if (step.if_not_exists) return;
        throw TableArgumentError("index_exists", "index '" + step.index + "' already exists on table '" + step.table + "'");
    }
    if (manifest.indexes.size() == kMaxTableIndexes) throw std::invalid_argument("table has too many indexes");
    const auto column = std::ranges::find(manifest.schema.columns, step.index_column, &Column::name);
    if (column == manifest.schema.columns.end()) throw std::invalid_argument("unknown block column '" + step.index_column + "'");
    TableIndexDefinition definition{.name = step.index, .id = 1U, .column_id = column->id, .prefix = step.index_prefix};
    (void)RequireIndexColumn(manifest.schema, definition);
    while (std::ranges::find(manifest.indexes, definition.id, &TableIndexDefinition::id) != manifest.indexes.end()) ++definition.id;
    manifest.indexes.push_back(std::move(definition));
}

void DropIndexOf(const MigrationRequest& step, StoreManifest& manifest) {
    if (std::erase_if(manifest.indexes, [&](const auto& index) { return index.name == step.index; }) != 0U) return;
    if (step.if_exists) return;
    throw TableArgumentError("index_not_found", "index '" + step.index + "' does not exist on table '" + step.table + "'");
}

void CreateSlotOf(const MigrationRequest& step, const FeatureFlags& features, Work& work) {
    RequireValidFeedSlotName(step.slot);
    RequireFeature(features, *FindFeature("feed_slots"));
    const auto filters = MigrationSlotFilters(step, work.slots.dims, work.manifest.schema);
    const std::size_t partitions = step.slot_partitions > 1U ? step.slot_partitions : 0U;
    if (const auto at = std::ranges::find(work.slots.slots, step.slot, &FeedSlotRecord::name); at != work.slots.slots.end()) {
        if (!step.if_not_exists) throw std::invalid_argument("feed slot already exists: " + step.slot);
        if (at->filters != filters) throw FeedSlotFiltersError("feed slot filters differ from existing slot");
        if (at->partitions.size() != partitions) throw FeedSlotFiltersError("feed slot partitions differ from existing slot");
        if (step.slot_owner_given && at->owner != step.slot_owner)
            throw FeedSlotFiltersError("feed slot owner differs from existing slot");
        return;
    }
    // The definition would be the same as before, but the positions would not.
    if (work.dropped_slots.contains(step.slot))
        throw std::invalid_argument("a migration of a sharded table cannot drop slot '" + step.slot + "' and create it again; use two");
    // Without OWNER it is the user of the session, who can differ between the groups.
    if (work.first->at_definition && !step.slot_owner_given)
        throw TableArgumentError("owner_required", "a statement for several groups has to name the OWNER of slot '" + step.slot +
            "'; nothing was changed");
    RequireUserFeedSlotName(step.slot);
    if (step.slot_owner) RequireValidFeedSlotOwner(*step.slot_owner);
    if (partitions > kMaxFeedSlotPartitions) throw std::invalid_argument("PARTITIONS must be between 1 and 256");
    if (!filters.empty()) RequireFeature(features, *FindFeature("slot_filters"));
    if (partitions != 0U) RequireFeature(features, *FindFeature("slot_partitions"));
    FeedSlotRecord created;
    created.name = step.slot;
    created.filters = filters;
    created.owner = step.slot_owner;
    created.partitions.assign(partitions, FeedSlotPartition{0U, false});
    RequireFeedSlotRoom(work.slots, created);
    work.slots.slots.push_back(std::move(created));
}

void DropSlotOf(const MigrationRequest& step, Work& work) {
    RequireValidFeedSlotName(step.slot);
    if (std::erase_if(work.slots.slots, [&](const auto& slot) { return slot.name == step.slot; }) != 0U) {
        work.dropped_slots.insert(step.slot);
        return;
    }
    if (step.if_exists) return;
    throw FeedSlotNotFoundError("unknown feed slot: " + step.slot);
}

bool Has(const FeedSlotRecords& slots, const std::string& name) {
    return std::ranges::find(slots.slots, name, &FeedSlotRecord::name) != slots.slots.end();
}

// The slots of one part that the new definition adds or no longer has.
void AddSlotChanges(const SharedDefinition& before, const SharedDefinition& after, const StoreId& epoch, ChangeEntry& entry) {
    for (const auto& slot : after.slots().slots)
        if (!Has(before.slots(), slot.name))
            entry.slots.push_back({.action = ChangeSlot::Action::kCreate, .epoch = epoch, .name = slot.name, .position = 1U,
                .record = EncodeSlotRecord(epoch, after.slots().dims, slot)});
    for (const auto& slot : before.slots().slots)
        if (!Has(after.slots(), slot.name))
            entry.slots.push_back({.action = ChangeSlot::Action::kDrop, .epoch = epoch, .name = slot.name});
}

// Chunks that lack a REQUIRED column would have no value for it.
void RequireContent(const StoreManifest& before, const StoreManifest& after, ChunkStore& store) {
    for (const auto& column : after.chunk_schema->columns) {
        if (!column.required || column.has_default ||
            std::ranges::find(before.chunk_schema->columns, column.id, &Column::id) != before.chunk_schema->columns.end()) continue;
        if (store.HasWrittenChunkIdentities())
            throw std::invalid_argument("chunk column " + column.name +
                ": a REQUIRED column added to a table needs a DEFAULT for its written chunk identities");
        return;
    }
}

}  // namespace

bool TableCatalog::ChangesSharded(const MigrationRequest& request) const {
    const auto records = Ranges();
    bool sharded = false;
    bool other = false;
    const auto look = [&](const MigrationRequest& step) {
        if (step.kind == Kind::kGrant) return;
        // One that names a definition or a table ID is not for another table.
        (step.map || step.table_id || step.at_definition || records->tables.contains(step.table) ? sharded : other) = true;
    };
    look(request);
    for (const auto& step : request.then) look(step);
    if (sharded && other)
        throw std::invalid_argument("a migration changes sharded tables or other tables, not both; use two migrations");
    return sharded;
}

bool TableCatalog::ChangeSharded(const MigrationRequest& change, UserRegistry* users) {
    RequireWritable("ALTER TABLE");
    if (!managed_writes_)
        throw std::invalid_argument("a sharded table needs a replication group with the feature 'range_parts'");
    if (change.then.empty() && change.map) return CreateSharded(change);
    if (change.map || std::ranges::any_of(change.then, [](const MigrationRequest& step) { return step.map.has_value(); }))
        throw std::invalid_argument("CREATE TABLE ... IN MAP is a migration of its own; put the other steps into a later one");
    if (change.kind == Kind::kCreate) RequireUnshardedName(change.table);
    if (change.then.empty() && change.kind == Kind::kDrop) return DropSharded(change);
    return ChangeDefinitions(change, users);
}

bool TableCatalog::CreateSharded(const MigrationRequest& request) {
    const auto& name = request.table;
    const auto& map = *request.map;
    RequireNewTableName(name);
    if (name.size() > kMaxShardedTableName)
        throw std::invalid_argument("the name of a sharded table has at most " + std::to_string(kMaxShardedTableName) + " bytes");
    const auto given = request.definition();
    if (given.follower_epoch) throw std::invalid_argument("a sharded table cannot be a follower");
    RequireValidTableOptions(given.options);
    const auto step = [&](const RangeRecords& records) -> std::optional<RangeRecords> {
        RequireOwnRanges(records);
        if (!request.table_id && !IsOnlyGroup(records))
            throw TableArgumentError("table_id_required", "the cluster has several groups, so CREATE TABLE has to give each of them "
                "the same new ID '...' for table '" + name + "'; nothing was changed");
        TableRecord record;
        record.map = map;
        record.id = request.table_id.value_or(NewStoreId());
        record.definition = SharedDefinition(record.id, StoreManifest{.geometry = given.geometry, .store_id = record.id,
            .options = EncodeTableOptions(given.options),
            .schema = given.schema.value_or(SingleBitsColumnSchema(given.geometry.block_bits)), .chunk_schema = given.chunk_schema}, {});
        record.change = request.statement;
        record.created = record.definition.digest();
        if (const auto found = records.tables.find(name); found != records.tables.end()) {
            const auto& held = found->second;
            if (!request.table_id && !request.if_not_exists)
                throw TableExistsError("table '" + name + "' already exists; use another name or CREATE TABLE IF NOT EXISTS");
            if (held.map != map)
                throw TableArgumentError("other_map", "table '" + name + "' exists in map '" + held.map + "', not in '" + map + "'");
            if (request.table_id && (held.id != record.id || held.created != record.created))
                throw TableArgumentError("other_table", "the cluster has another table '" + name + "' with the ID '" +
                    StoreIdHex(held.id) + "'; nothing was changed");
            return std::nullopt;
        }
        for (const auto& [other, held] : records.tables)
            if (held.id == record.id)
                throw TableArgumentError("other_table", "table '" + other + "' has this ID; nothing was changed");
        if (WasDropped(records, record.id))
            throw TableArgumentError("table_dropped", "the table with the ID '" + StoreIdHex(record.id) +
                "' was dropped; a new table needs a new ID; nothing was changed");
        std::optional<std::uint8_t> dims;
        if (const auto found = records.maps.find(map); found != records.maps.end()) dims = found->second.map.dims();
        for (const auto& [_, range] : records.ranges)
            if (range.map == map) dims = range.dims;
        const bool known = dims || std::ranges::any_of(records.tables, [&](const auto& table) { return table.second.map == map; });
        if (!known) throw TableArgumentError("unknown_map", "this group does not know the map '" + map + "'");
        if (dims && given.geometry.dims < *dims)
            throw std::invalid_argument("map '" + map + "' divides three axes and the table has two; use a map with two dimensions");
        RequireQuietMap(records, map);
        return AddShardedTable(records, name, std::move(record));
    };
    return ChangeParts(step, {}, request.recorded ? &request : nullptr);
}

bool TableCatalog::EndShardedBuilds(const RangeRecords& records, const std::string& table, const std::string* index) const {
    const auto found = records.tables.find(table);
    if (found == records.tables.end()) return false;
    const auto active = [&] {
        std::vector<PreparedIndex> builds;
        for (const auto& [id, range] : records.ranges) {
            if (range.map != found->second.map || range.state == RangeState::kRetired) continue;
            const auto part = Find(PartName(table, id));
            if (!part) continue;
            auto build = CurrentIndexBuild(part);
            if (build && (index == nullptr || build.build->definition.name == *index)) builds.push_back(std::move(build));
        }
        return builds;
    };
    auto ending = active();
    if (ending.empty()) return false;
    // As DROP INDEX of any other table, this no longer stops once a build does.
    if (index != nullptr) EnterStatementDecision();
    const auto end = [](const PreparedIndex& build) {
        build.build->dropped.store(true);
        build.build->stop.request_stop();
    };
    for (const auto& build : ending) end(build);
    // Another part, or this one again, can have begun meanwhile. A build that begins after
    // this finds one that was dropped, and does not scan.
    for (auto& build : active()) {
        end(build);
        ending.push_back(std::move(build));
    }
    // Their statement gives them up without its turn among the changes.
    for (const auto& build : ending) {
        std::unique_lock lock(build.build->mutex);
        build.build->completed.wait(lock, [&] { return build.build->finished; });
    }
    return true;
}

bool TableCatalog::DropSharded(const MigrationRequest& request) {
    return ChangeParts([&](const RangeRecords& records) -> std::optional<RangeRecords> {
        RequireOwnRanges(records);
        if (!request.table_id && !IsOnlyGroup(records))
            throw TableArgumentError("table_id_required", "the cluster has several groups, so DROP TABLE has to name the ID '...' of "
                "table '" + request.table + "'; nothing was changed");
        const auto found = records.tables.find(request.table);
        if (request.table_id)
            for (const auto& [other, held] : records.tables)
                if (held.id == *request.table_id && other != request.table)
                    throw TableArgumentError("other_table", "table '" + other + "' has this ID, not '" + request.table +
                        "'; nothing was changed");
        // Another table with this name is not the one that goes.
        if (found == records.tables.end() || (request.table_id && found->second.id != *request.table_id)) {
            if (request.table_id && WasDropped(records, *request.table_id))
                return std::nullopt;
            if (request.table_id && request.if_exists) {
                // A CREATE that comes later than this must not make the table.
                auto next = records;
                NoteUnknownTable(next, *request.table_id);
                return next;
            }
            if (!request.if_exists)
                throw TableNotFoundError("table '" + request.table + "'" +
                    (request.table_id ? " with the ID '" + StoreIdHex(*request.table_id) + "'" : std::string()) + " does not exist");
            return std::nullopt;
        }
        RequireQuietMap(records, found->second.map);
        (void)EndShardedBuilds(records, request.table, nullptr);
        return RemoveShardedTable(records, request.table);
    }, {}, request.recorded ? &request : nullptr);
}

void TableCatalog::CreateShardedIndex(const MigrationRequest& change, std::uint64_t leader_term) {
    RequireWritable("CREATE INDEX");
    if (!managed_writes_)
        throw std::invalid_argument("a sharded table needs a replication group with the feature 'range_parts'");
    auto& writes = *replication_group_->writes;
    struct Part {
        std::shared_ptr<Table> table{};
        std::size_t builds = 0U;
    };
    // In the order of the builds.
    std::vector<Part> parts;
    TableRecord record;
    TableIndexDefinition index;
    const auto capture_budget = std::make_shared<ServerByteBudget>(kPartsCaptureBytes);
    // `before` is the build that this one takes the place of.
    const auto build = [&](const ReplicationWrites::IndexOffering& offering, Part& part, std::span<const PreparedIndex> others,
                           const PreparedIndex& before) {
        ++part.builds;
        return PrepareIndex(part.table, index, [&](const PreparedIndex& captured, const ChangeTable&) {
            offering.add(captured);
            // A DROP that waits for the end of another one does not wait for this scan.
            for (const auto& other : others)
                if (other && !other.build->Outgrown()) RequireReadyBuild(other);
            // From here another statement on the table is refused or ends the build.
            const auto held = writes.StagedRanges().records;
            const auto now = held->tables.find(change.table);
            if (now == held->tables.end() || now->second != record || (before && before.build->dropped.load()))
                throw TableArgumentError("index_build_cancelled", "another statement changed the table during its index build");
        }, capture_budget);
    };
    writes.CreateIndex(leader_term, [&](const ReplicationWrites::IndexOffering& offering, std::vector<PreparedIndex>& builds) {
        const auto staged = writes.StagedRanges();
        const auto& records = *staged.records;
        const auto found = records.tables.find(change.table);
        // The change itself gives the reason, and it makes the definition without a part.
        if (found == records.tables.end()) return true;
        record = found->second;
        RequireOwnRanges(records);
        if (!Follows(change, change.statement, records, record)) return false;
        const auto root = ReadDataDirManifest(config_.data_dir);
        if (!root) throw std::runtime_error("data directory manifest disappeared");
        auto manifest = record.definition.manifest();
        CreateIndexOf(change, root->features, manifest);
        if (manifest.indexes == record.definition.manifest().indexes) return false;
        index = manifest.indexes.back();

        // The offer names the revision that each part has not given yet. A member that
        // has everything before it has the same columns and indexes.
        ChangeEntry offer;
        for (const auto& [id, range] : records.ranges) {
            if (range.map != record.map || range.state == RangeState::kRetired) continue;
            const auto name = PartName(change.table, id);
            ThrowIfFenced(name);
            const auto table = Find(name);
            const auto lease = table ? table->Acquire() : std::nullopt;
            // Its CREATE TABLE is still under way.
            if (!lease) throw TableNotFoundError("table '" + change.table + "' does not exist");
            const auto version = manifest.schema.version;
            offer.tables.push_back({.action = ChangeTable::Action::kAlter, .aspects = kChangeIndexes,
                .epoch = table->store_id(), .name = name, .revision = lease->store().CompletedRevision().value_or(0U) + 1U,
                .schema_before = version, .schema_after = version});
            parts.push_back({.table = table});
        }
        if (parts.empty()) return true;
        // Before every member scans its parts.
        RequireQuietMap(records, record.map);
        std::ranges::sort(offer.tables, {}, &ChangeTable::epoch);
        auto next = records;
        auto& made = next.tables.at(change.table);
        made.previous = DefinitionKey(record);
        ++made.version;
        made.definition = SharedDefinition(record.id, manifest, record.definition.slots());
        offer.ranges = MakeRangeEntry(records, next, &staged.digest);
        offering.offer(std::move(offer));
        for (auto& part : parts) {
            builds.push_back(build(offering, part, builds, {}));
            // One that ended for good takes the others with it.
            const auto& made_build = *builds.back().build;
            if (made_build.state() != TableIndexBuild::State::kReady && !made_build.Outgrown()) break;
        }
        return true;
    }, [&](std::span<const PreparedIndex> builds) { (void)ChangeDefinitions(change, nullptr, builds); },
    [&](const ReplicationWrites::IndexOffering& offering, std::vector<PreparedIndex>& builds) {
        std::vector<std::size_t> outgrown;
        for (std::size_t i = 0U; i < builds.size(); ++i) {
            if (builds[i].build->state() == TableIndexBuild::State::kReady) continue;
            if (!builds[i].build->Outgrown() || parts[i].builds >= kMaxPartBuilds) return false;
            outgrown.push_back(i);
        }
        for (const auto i : outgrown) {
            const auto before = std::exchange(builds[i], {});
            DiscardIndex(before);
            LogMessage(LogLevel::kInfo, LogComponent::kStore, "an index build of one part begins again after too many writes",
                {{"table", parts[i].table->name()}, {"index", index.name}});
            builds[i] = build(offering, parts[i], builds, before);
        }
        return !outgrown.empty();
    });
}

bool TableCatalog::ChangeDefinitions(const MigrationRequest& request, UserRegistry* users,
    std::span<const PreparedIndex> builds) {
    std::vector<const MigrationRequest*> steps{&request};
    for (const auto& step : request.then) steps.push_back(&step);
    RequireMigrationUnit(steps);
    ChangeEntry entry;
    if (request.recorded) {
        entry.migration = PlanReplicatedRecord(request);
        if (!entry.migration) return false;
    }
    const auto root = ReadDataDirManifest(config_.data_dir);
    if (!root) throw std::runtime_error("data directory manifest disappeared");

    // The new definitions first. No other change of a table runs beside this one, so
    // the records keep their tables until this statement ends.
    const auto staged = replication_group_->writes->StagedRanges();
    const auto& records = staged.records;
    RequireOwnRanges(*records);
    std::map<std::string, Work> tables;
    // What the stored values of the first table have to fit.
    std::optional<TableSchema> checked;
    bool grants = false;
    for (std::size_t i = 0U; i < steps.size(); ++i) {
        const auto& step = *steps[i];
        if (step.kind == Kind::kGrant) {
            grants = true;
            continue;
        }
        const auto found = records->tables.find(step.table);
        if (found == records->tables.end()) {
            if (Find(step.table))
                throw TableArgumentError("not_sharded", "table '" + step.table + "' is not sharded, so it has no numbered definition; "
                    "leave out AT DEFINITION");
            throw TableNotFoundError("table '" + step.table + "' does not exist");
        }
        const auto [at, added] = tables.try_emplace(step.table);
        auto& work = at->second;
        if (added) {
            work = {.record = found->second, .first = &step, .manifest = found->second.definition.manifest(),
                .slots = found->second.definition.slots()};
            work.follows = Follows(step, request.statement, *records, work.record);
        } else if (step.at_definition) {
            throw std::invalid_argument("only the first step on table '" + step.table + "' names a definition; the others follow it");
        }
        if (!work.follows) continue;
        const auto schema = work.manifest.schema;
        switch (step.kind) {
            case Kind::kAlter:
                if (AlterDefinition(step, i == 0U, work.manifest) && i == 0U) checked = WithStoredValueCheck(step, schema);
                break;
            case Kind::kCreateIndex: CreateIndexOf(step, root->features, work.manifest); break;
            case Kind::kDropIndex:
                if (std::ranges::find(work.manifest.indexes, step.index, &TableIndexDefinition::name) == work.manifest.indexes.end() &&
                    EndShardedBuilds(*records, step.table, &step.index))
                    break;
                DropIndexOf(step, work.manifest);
                break;
            case Kind::kCreateSlot: CreateSlotOf(step, root->features, work); break;
            case Kind::kDropSlot: DropSlotOf(step, work); break;
            case Kind::kCreate:
            case Kind::kDrop:
            case Kind::kGrant: throw std::logic_error("this step changes no definition");
        }
    }
    for (auto& [_, work] : tables) {
        // All steps make one definition. An option can keep its value.
        SharedDefinition next(work.record.id, work.manifest, work.slots);
        if (next == work.record.definition) continue;
        if (work.record.version == std::numeric_limits<std::uint64_t>::max()) throw std::overflow_error("a table has too many definitions");
        work.record.previous = DefinitionKey(work.record);
        ++work.record.version;
        work.record.change = request.statement;
        work.record.definition = std::move(next);
    }
    std::erase_if(tables, [&](const auto& table) { return table.second.record == records->tables.at(table.first); });
    if (tables.empty() && !request.recorded) return false;

    const RangeStep follow = [&](const RangeRecords& held) -> std::optional<RangeRecords> {
        auto next = held;
        for (const auto& [name, work] : tables) {
            RequireKey(*work.first, held, records->tables.at(name));
            RequireQuietMap(held, work.record.map);
            auto& record = next.tables.at(name);
            if (record != records->tables.at(name)) throw std::logic_error("another statement changed table '" + name + "'");
            record = work.record;
        }
        return next;
    };

    // Then the parts. Whatever can refuse the entry does it before one of them closes.
    std::map<std::string, MigrationMember> members;
    std::vector<std::string> first_parts;
    std::map<std::string, const Work*> work_of;
    for (const auto& [name, work] : tables) {
        const auto& before = records->tables.at(name).definition;
        const auto& after = work.record.definition;
        const bool altered = before.manifest_bytes() != after.manifest_bytes();
        for (const auto& [id, range] : records->ranges) {
            if (range.map != work.record.map || range.state == RangeState::kRetired) continue;
            const auto part = PartName(name, id);
            ThrowIfFenced(part);
            auto& member = members[part];
            member.table = Require(part);
            work_of.emplace(part, &work);
            if (name == request.table) first_parts.push_back(part);
            const auto& epoch = member.table->store_id();
            const auto& old_schema = before.manifest().schema;
            const auto& new_schema = after.manifest().schema;
            // The revisions and positions are only placeholders until the decision.
            if (altered)
                entry.tables.push_back({.action = ChangeTable::Action::kAlter,
                    .aspects = static_cast<std::uint16_t>(before.manifest().indexes == after.manifest().indexes ? kChangeColumns : kChangeIndexes),
                    .epoch = epoch, .name = part, .revision = new_schema.version, .schema_before = old_schema.version,
                    .schema_after = new_schema.version});
            AddSlotChanges(before, after, epoch, entry);
        }
    }
    if (entry.tables.size() > kMaxChangeTables || entry.slots.size() > kMaxChangeSlots)
        throw TableArgumentError("range_limit", "one change has at most " + std::to_string(kMaxChangeTables) + " parts and " +
            std::to_string(kMaxChangeSlots) + " slots in them; use several migrations");
    std::ranges::sort(entry.tables, {}, &ChangeTable::epoch);
    std::ranges::sort(entry.slots, [](const ChangeSlot& a, const ChangeSlot& b) {
        return std::tie(a.epoch, a.name) < std::tie(b.epoch, b.name);
    });
    if (!tables.empty()) {
        const auto after = follow(*records);
        try {
            entry.ranges = MakeRangeEntry(*records, *after, &staged.digest);
        } catch (const std::invalid_argument& error) {
            throw TableArgumentError("range_limit", error.what());
        }
    }
    if (!tables.empty() || entry.migration) {
        try {
            (void)EncodeChangeEntry(entry);
        } catch (const std::invalid_argument& error) {
            throw TableArgumentError("entry_too_large", error.what());
        }
    }
    entry.ranges.reset();
    if (request.kind == Kind::kCreateIndex) {
        const auto& made = tables.begin()->second.manifest.indexes.back();
        const bool complete = members.size() == builds.size() && std::ranges::all_of(builds, [&](const PreparedIndex& index) {
            return members.contains(index.table->name()) && index.build->definition == made;
        });
        if (!complete)
            throw TableArgumentError("index_build_cancelled", "the ranges of the table changed during its index build");
    }
    // Only this change ends the builds from here, unless it is refused.
    struct Taken {
        std::span<const PreparedIndex> builds;
        ~Taken() { Set(false); }
        void Set(bool taken) const noexcept {
            for (const auto& index : builds) index.build->taken.store(taken);
        }
    };
    const Taken taken{builds};
    taken.Set(true);

    const auto topology = LockTopologyShared(request.cancelled);
    const auto feature_metadata = LockFeatureMetadataShared();
    // A backup copies all parts before the change or after it.
    if (!backup_metadata_gate_.lock_shared(StatementStopToken())) CheckStatementCancellation();
    const std::shared_lock backup_metadata(backup_metadata_gate_, std::adopt_lock);
    for (auto& [_, member] : members) {
        member.ddl = std::unique_lock(member.table->ddl_mutex_);
        member.previous = member.table->Info().options;
        member.next_options = member.previous;
    }
    std::function<void(ChunkStore&)> check;
    if (checked)
        check = [&](ChunkStore& store) {
            if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
                hook->Run(MigrationTestHook::Point::kBeforeNarrowingScan, request.table);
            if (const auto misfit = FindUnfitValue(store, *checked)) RefuseStoredValue(request, checked->pending.value(), *misfit);
        };
    if (!CloseReplicatedUnit(members, request.cancelled, first_parts, check)) throw std::runtime_error("the statement was cancelled");

    // Declared before the lock, so that the callbacks of a change of users run
    // without it.
    std::optional<DecidedUsersChange> decided_users;
    const std::lock_guard operations(operations_mutex_);
    bool decided = false;
    try {
        migration_health_->Check();
        PreparedUnit unit{.members = members, .images = {}, .creation_admission = nullptr, .user_change = std::nullopt,
            .builds = builds};
        for (const auto& index : builds) RequireReadyBuild(index);
        if (entry.migration) unit.images.ledger.assign(1U, RecordOf(*entry.migration));
        for (auto& [name, member] : members) {
            auto& store = *member.store;
            store.ThrowIfDurabilityPoisoned();
            if (store.SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
            store.StopMaintenanceThread();
            member.maintenance_stopped = true;
            store.FlushWalBatchesForReopen();
            const auto& after = work_of.at(name)->record.definition;
            const auto& before = records->tables.at(ParsePartName(name)->first).definition;
            const auto manifest = ReadStoreManifest(member.table->dir_);
            if (!manifest || manifest->store_id != member.table->store_id() || !before.Fits(*manifest))
                throw std::runtime_error("part '" + name + "' does not have the definition of its table");
            RequireCompatibleColumnAdditions(before.manifest().schema, after.manifest().schema, store);
            RequireContent(before.manifest(), after.manifest(), store);
            member.next_options = DecodeTableOptions(after.manifest().options);
            RequireCompatibleTableOptions(manifest->features, member.next_options);
            for (const auto& slot : before.slots().slots)
                if (!Has(after.slots(), slot.name)) member.dropped_slots.push_back(slot.name);
            if (std::ranges::all_of(after.slots().slots, [&](const auto& slot) { return Has(before.slots(), slot.name); })) continue;
            // The history of a new slot starts at this entry on every member.
            const std::unique_lock eviction(store.resources_->stores_mutex_);
            member.table->PrepareFeedSlotBaseline(store);
        }
        if (grants) {
            if (users == nullptr) throw std::invalid_argument("this server runs without users (--auth none)");
            decided_users.emplace(config_.data_dir, users);
            if (auto patch = decided_users->Plan([&](Users& planned) {
                    for (const auto* const step : steps) {
                        if (step->kind != Kind::kGrant) continue;
                        const auto at = planned.users.find(step->user);
                        if (at == planned.users.end()) throw std::invalid_argument("user " + step->user + " does not exist");
                        ApplyGrant(at->second, step->table, step->right, step->server_rights, step->revoke);
                    }
                }))
                entry.users = MakeChangeUsers(std::move(*patch));
            else
                decided_users.reset();
        }
        PublishReplicatedUnit(unit, std::move(entry), decided_users ? &*decided_users : nullptr, decided,
            tables.empty() ? RangeStep{} : follow);
        return true;
    } catch (const std::exception&) {
        if (decided) migration_health_->failed.store(true, std::memory_order_release);
        ReleaseUnit(members);
        throw;
    }
}

}  // namespace chunkdb
