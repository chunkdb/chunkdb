// The ranges of a cluster in a replication group
// (docs/design/SYNCHRONOUS_WRITES.md, Ranges). One entry of the log has the new
// range records and the parts that come and go with them. It is the journal.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_owner_bootstrap.hpp"
#include "durability_io.hpp"
#include "feature_flags.hpp"
#include "file_permissions.hpp"
#include "migration_unit.hpp"
#include "migrations.hpp"
#include "migrations_records.hpp"
#include "range_change.hpp"
#include "range_route.hpp"
#include "range_store.hpp"
#include "replication_group.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_part.hpp"
#include "user_registry.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {

using Action = ChangeTable::Action;

// A new part in its private directory, which one rename publishes.
struct StagedPart {
    std::string name{};
    std::filesystem::path directory{};
    StoreManifest manifest{};
    TableOptions options{};
    std::shared_ptr<const CommitOwnerContext> admission{};
};

// Crash tests stop before each step and after the last one.
void CrashBeforeStep(int step) {
    CrashAtFailpoint(("CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_BEFORE_STEP_" + std::to_string(step) + "_ONCE").c_str());
}

// What all parts of a sharded table have in common.
struct PartsDefinition {
    std::array<std::uint32_t, 4> shape{};
    TableSchema schema{};
    TableSchema chunk_schema{};
    std::vector<std::uint8_t> options{};
    // Without the ID, which only names the files of one part.
    std::vector<std::tuple<std::string, std::uint32_t, std::uint32_t>> indexes{};
    friend bool operator==(const PartsDefinition&, const PartsDefinition&) = default;
};

template <class Source>
PartsDefinition PartsDefinitionOf(const Source& source, TableSchema chunk_schema, const TableOptions& options) {
    const auto& geometry = source.geometry;
    PartsDefinition definition;
    definition.shape = {geometry.dims, geometry.chunk_width_blocks, geometry.chunk_height_blocks, geometry.chunk_depth_blocks};
    definition.schema = source.schema;
    definition.chunk_schema = std::move(chunk_schema);
    definition.options = EncodeTableOptions(options);
    for (const auto& index : source.indexes) definition.indexes.emplace_back(index.name, index.column_id, index.prefix);
    return definition;
}

PartsDefinition DefinitionOf(const Table& table) {
    auto info = table.Info();
    auto chunk_schema = std::move(info.chunk_schema);
    return PartsDefinitionOf(info, std::move(chunk_schema), info.options);
}

PartsDefinition DefinitionOf(const StoreManifest& manifest) {
    return PartsDefinitionOf(manifest, manifest.chunk_schema.value(), DecodeTableOptions(manifest.options));
}

std::string OperationName(const std::string& part) { return part + "." + StoreIdHex(NewStoreId()).substr(0U, 16U); }

void Move(const std::filesystem::path& from, const std::filesystem::path& to) {
    if (const auto error = MoveDirectoryNoReplace(from, to))
        throw std::runtime_error("cannot move table directory " + from.string() + " to " + to.string() + ": " + error.message());
}

}  // namespace

std::shared_ptr<const RangeRecords> TableCatalog::Ranges() const {
    return ranges_ ? ranges_->Records() : std::make_shared<const RangeRecords>();
}

std::uint64_t TableCatalog::PublishedRoutes() const noexcept { return ranges_->routes_version(); }

std::shared_ptr<const RangeRoutes> TableCatalog::Routes() const { return ranges_->Routes(); }

std::shared_ptr<Table> TableCatalog::FindPart(const std::string& table) const {
    if (RoutesVersion() == 0U) return nullptr;
    const auto routes = Routes();
    if (!routes->Sharded(table)) return nullptr;
    for (const auto range : routes->Held(table))
        if (auto part = FindPart(table, range)) return part;
    return nullptr;
}

std::shared_ptr<Table> TableCatalog::FindPart(const std::string& table, std::uint64_t range) const {
    return Find(PartName(table, range));
}

void TableCatalog::RequireRangeParts() const {
    FeatureFlags held;
    if (ranges_ && ranges_->exists()) held.incompat = kFeatureRangeParts;
    RequireFeature(held, *FindFeature("range_parts"));
}

HeldTables TableCatalog::HeldNow() const {
    HeldTables held;
    const std::shared_lock lock(tables_mutex_);
    for (const auto& [name, table] : tables_) {
        if (const auto* const part = table->part()) held.parts.push_back({name, table->store_id(), *part});
        else held.names.insert(name);
    }
    return held;
}

void TableCatalog::CheckRanges() const { CheckHeldTables(*Ranges(), HeldNow()); }

void TableCatalog::RequireUnshardedName(std::string_view name) const {
    if (Ranges()->tables.contains(std::string(name)))
        throw TableExistsError("the cluster has the sharded table '" + std::string(name) + "'; use another name");
}

void TableCatalog::RequireOwnRanges(const RangeRecords& records) const {
    if (!records.cluster || records.cluster->group != replication_group_->membership.group)
        throw RangeRefusedError("range_not_here", "this group is a copy that owns no ranges yet; nothing was changed");
}

std::vector<std::string> TableCatalog::PartsToChange(const std::string& table) const {
    const auto records = Ranges();
    const auto& map = records->tables.at(table).map;
    RequireOwnRanges(*records);
    RequireQuietMap(*records, map);
    std::vector<std::string> names;
    std::optional<PartsDefinition> first;
    for (const auto& [id, range] : records->ranges) {
        if (range.map != map || range.state == RangeState::kRetired) continue;
        names.push_back(PartName(table, id));
        ThrowIfFenced(names.back());
        auto definition = DefinitionOf(*Require(names.back()));
        if (!first) first = std::move(definition);
        else if (*first != definition)
            throw std::runtime_error("the parts of the sharded table '" + table + "' have different definitions");
    }
    return names;
}

bool TableCatalog::CreateSharded(const std::string& name, const std::string& map,
    const std::function<TableDefinition()>& definition, bool if_not_exists, const MigrationRequest* migration) {
    RequireWritable("CREATE TABLE");
    if (!managed_writes_)
        throw std::invalid_argument("CREATE TABLE ... IN MAP needs a replication group with the feature 'range_parts'");
    RequireNewTableName(name);
    if (name.size() > kMaxShardedTableName)
        throw std::invalid_argument("the name of a sharded table has at most " + std::to_string(kMaxShardedTableName) + " bytes");
    // Checked also for a group that has no range of the map.
    const auto given = definition();
    if (given.follower_epoch) throw std::invalid_argument("a sharded table cannot be a follower");
    RequireValidTableOptions(given.options);
    const auto schema = given.schema.value_or(SingleBitsColumnSchema(given.geometry.block_bits));
    if (const auto reason = UnsupportedSchemaReason(schema); !reason.empty()) throw std::invalid_argument(reason);
    const auto geometry = given.chunk_schema ? Geometry(given.geometry, schema, *given.chunk_schema) : Geometry(given.geometry, schema);
    const auto step = [&](const RangeRecords& records) -> std::optional<RangeRecords> {
        RequireOwnRanges(records);
        if (const auto found = records.tables.find(name); found != records.tables.end()) {
            if (!if_not_exists) throw TableExistsError("table '" + name + "' already exists; use another name or CREATE TABLE IF NOT EXISTS");
            if (found->second.map != map)
                throw TableArgumentError("other_map", "table '" + name + "' exists in map '" + found->second.map + "', not in '" + map + "'");
            return std::nullopt;
        }
        std::optional<std::uint8_t> dims;
        if (const auto found = records.maps.find(map); found != records.maps.end()) dims = found->second.map.dims();
        for (const auto& [_, range] : records.ranges)
            if (range.map == map) dims = range.dims;
        const bool known = dims || std::ranges::any_of(records.tables, [&](const auto& table) { return table.second.map == map; });
        if (!known) throw TableArgumentError("unknown_map", "this group does not know the map '" + map + "'");
        if (dims && given.geometry.dims < *dims)
            throw std::invalid_argument("map '" + map + "' divides three axes and the table has two; use a map with two dimensions");
        RequireQuietMap(records, map);
        return AddShardedTable(records, name, map);
    };
    return ChangeParts(step, [&](const std::string&, RangeId) {
        return StoreManifest{.features = {}, .geometry = given.geometry, .store_id = StoreId{},
            .options = EncodeTableOptions(given.options), .schema = schema, .chunk_schema = geometry.chunk_schema()};
    }, migration);
}

bool TableCatalog::DropSharded(const std::string& name, bool if_exists, const MigrationRequest* migration) {
    RequireWritable("DROP TABLE");
    return ChangeParts([&](const RangeRecords& records) -> std::optional<RangeRecords> {
        const auto found = records.tables.find(name);
        if (found == records.tables.end()) {
            if (!if_exists) throw TableNotFoundError("table '" + name + "' does not exist");
            return std::nullopt;
        }
        RequireOwnRanges(records);
        RequireQuietMap(records, found->second.map);
        return RemoveShardedTable(records, name);
    }, {}, migration);
}

void TableCatalog::ChangeSharded(const MigrationRequest& change) {
    if (change.recorded || !change.then.empty()) throw std::logic_error("a change of a sharded table is one step without a record");
    RequireWritable("ALTER TABLE");
    if (!Ranges()->tables.contains(change.table)) throw TableNotFoundError("table '" + change.table + "' does not exist");
    const auto topology = LockTopologyShared(change.cancelled);
    (void)MigrateUnit(change, nullptr);
}

bool TableCatalog::ChangeParts(const RangeStep& step, const PartDefinition& define, const MigrationRequest* migration) {
    if (!managed_writes_ || !ReplicationWrites::DecidingChange())
        throw std::logic_error("only a statement on the leader of a replication group changes parts");
    RequireRangeParts();
    ChangeEntry entry;
    if (migration != nullptr) {
        entry.migration = PlanReplicatedRecord(*migration);
        if (!entry.migration) return false;
    }
    const auto [digest, before] = replication_group_->writes->StagedRanges();
    auto made = step(*before);
    if (!made) {
        if (!entry.migration) return false;
        // Only the name is recorded.
        const std::lock_guard operations(operations_mutex_);
        const auto record = *entry.migration;
        (void)ReplicationWrites::DecideDefinition({}, std::move(entry));
        RecordReplicatedMigration(config_.data_dir, record.ledger_count, RecordOf(record));
        return true;
    }
    const auto next = std::make_shared<const RangeRecords>(std::move(*made));
    const auto old_parts = PartsOf(*before);
    const auto new_parts = PartsOf(*next);
    if (new_parts.size() > kMaxGroupParts && new_parts.size() > old_parts.size())
        throw TableArgumentError("range_limit", "a group has at most " + std::to_string(kMaxGroupParts) + " parts of sharded tables");
    for (const auto& [name, _] : next->tables) {
        if (before->tables.contains(name)) continue;
        // No other change of a table runs beside this one.
        ThrowIfFenced(name);
        if (Find(name)) throw TableExistsError("table '" + name + "' already exists and is not sharded; use another name");
    }

    entry.ranges = MakeRangeEntry(*before, *next, &digest);
    // The parts of one table that stay or come are equal, so that a later change fits
    // all of them. A range that ended never serves again.
    std::map<std::string, PartsDefinition> definitions;
    for (const auto& [name, held] : old_parts) {
        const auto range = next->ranges.find(held.range);
        if (range == next->ranges.end() || range->second.state == RangeState::kRetired || !new_parts.contains(name)) continue;
        const auto table = ParsePartName(name).value().first;
        if (!definitions.contains(table)) definitions.emplace(table, DefinitionOf(*Require(name)));
    }
    const auto root = ReadDataDirManifest(config_.data_dir);
    if (!root) throw std::runtime_error("data directory manifest disappeared");
    for (const auto& [name, wanted] : new_parts) {
        if (old_parts.contains(name)) continue;
        const auto table = ParsePartName(name).value().first;
        auto manifest = define(table, wanted.range);
        const auto source = std::exchange(manifest.store_id, NewStoreId());
        if (wanted.importing != (source != StoreId{}))
            throw std::invalid_argument("only a part that is copied has the epoch of another one");
        if (manifest.schema.pending) throw std::invalid_argument("a part cannot begin with an unfinished column change");
        if (const auto reason = UnsupportedSchemaReason(manifest.schema); !reason.empty()) throw std::invalid_argument(reason);
        const auto options = DecodeTableOptions(manifest.options);
        RequireValidTableOptions(options);
        if (!manifest.chunk_schema) manifest.chunk_schema = Geometry(manifest.geometry, manifest.schema).chunk_schema();
        auto definition = DefinitionOf(manifest);
        if (const auto [other, first] = definitions.try_emplace(table, definition); !first && other->second != definition)
            throw RangeStepRefusedError("range_differs", "the new part of table '" + table + "' in range " +
                std::to_string(wanted.range) + " has other columns, options or indexes than its parts here; run the same "
                "statements on both groups");
        manifest.features = NewTableFeatures(root->features, options);
        manifest.features.incompat |= kFeatureRangeParts;
        if (!manifest.indexes.empty()) {
            RequireFeature(root->features, *FindFeature("secondary_indexes"));
            manifest.features.incompat |= kFeatureSecondaryIndexes;
        }
        manifest.commit_owner = root->commit_owner;
        manifest.lineage.reset();
        manifest.follower.reset();
        manifest.name_floor = 0U;
        manifest.part = TablePart{.map = wanted.map, .dims = wanted.dims, .range = wanted.range, .box = wanted.box,
            .parent_epoch = source};
        entry.tables.push_back({.action = Action::kCreate, .epoch = manifest.store_id, .name = name,
            .manifest = SerializeStoreManifest(manifest)});
    }
    for (const auto& [name, _] : old_parts)
        if (!new_parts.contains(name))
            entry.tables.push_back({.action = Action::kDrop, .epoch = Require(name)->store_id(), .name = name});
    if (entry.tables.size() > kMaxChangeTables)
        throw TableArgumentError("range_limit", "one change makes or drops at most " + std::to_string(kMaxChangeTables) + " parts");
    std::ranges::sort(entry.tables, {}, &ChangeTable::epoch);
    // A range that ended keeps its part of a table that goes. A later table of the
    // name must not give the versions of that part again.
    for (const auto& table : RemovedTables(*entry.ranges))
        for (const auto& [_, range] : next->ranges)
            for (const auto& end : range.ends)
                if (end.table == table) entry.version_floor = std::max(entry.version_floor, end.revision + 1U);
    // No member can refuse the entry later.
    RequireApplicable(entry);
    RequireDecidedParts(*before, *next, entry.tables);
    RequireHeldParts(*before, *next, HeldNow());
    MakePartsChange(std::move(entry), next);
    return true;
}

void TableCatalog::MakePartsChange(ChangeEntry entry, std::shared_ptr<const RangeRecords> made) {
    const bool applying = ReplicationWrites::ApplyingDefinition();
    // A restart can find the records changed, and everything before them made.
    const bool recorded = applying && ranges_->applied().index >= ReplicationWrites::DecidedPosition().index;
    const auto topology = LockTopologyShared(StatementStopToken());
    const auto feature_metadata = LockFeatureMetadataShared();
    // A backup has all parts of a range or none.
    if (!backup_metadata_gate_.lock_shared(StatementStopToken())) CheckStatementCancellation();
    const std::shared_lock backup_metadata(backup_metadata_gate_, std::adopt_lock);

    std::map<std::string, MigrationMember> dropped;
    std::vector<StagedPart> created;
    bool creates = false;
    for (const auto& table : entry.tables) {
        auto found = FindByEpoch(table.epoch);
        if (found && found->name() != table.name)
            throw std::runtime_error("a replicated change of ranges names another part '" + table.name + "'");
        if (table.action == Action::kDrop) {
            if (found) dropped[table.name].table = std::move(found);
            else if (!recorded) throw std::runtime_error("a replicated change of ranges drops the unknown part '" + table.name + "'");
            continue;
        }
        creates = true;
        if (found) continue;
        if (recorded) throw std::runtime_error("the part '" + table.name + "' of a finished change of ranges is missing");
        auto& part = created.emplace_back();
        part.name = table.name;
        part.manifest = ParseStoreManifest(table.manifest);
        part.options = DecodeTableOptions(part.manifest.options);
    }
    for (auto& [_, member] : dropped) {
        member.ddl = std::unique_lock(member.table->ddl_mutex_);
        member.previous = member.table->Info().options;
    }
    if (!CloseReplicatedUnit(dropped)) throw std::runtime_error("a replicated change of ranges was cancelled");

    // Declared before the lock, so that the callbacks of a change of users run
    // without it.
    std::optional<DecidedUsersChange> users;
    const std::lock_guard operations(operations_mutex_);
    bool decided = false;
    FollowedRanges next;
    // The records that this entry follows are in the file once everything before
    // it is applied. An applying thread has that from the start.
    const auto plan = [&] {
        const auto before = ranges_->Followed();
        const auto& change = entry.ranges.value();
        if (!made)
            made = std::make_shared<const RangeRecords>(ApplyRangeEntry(*before.records, change, &before.digest));
        else if (before.digest != change.before)
            throw std::runtime_error("chunkdb.ranges differs from the ranges of the replication log");
        next = {change.after, made};
        RequireDecidedParts(*before.records, *made, entry.tables);
    };
    try {
        migration_health_->Check();
        if (applying && !recorded) plan();
        // Another ledger stops this member before its first effect.
        if (const auto& migration = entry.migration)
            (void)HasReplicatedMigration(ReadMigrationRecords(config_.data_dir), migration->ledger_count, RecordOf(*migration));
        std::uint64_t floor = 0U;
        for (auto& [_, member] : dropped) {
            auto& store = *member.store;
            store.StopMaintenanceThread();
            member.maintenance_stopped = true;
            if (Table::StoreFenceReason(store) == nullptr) store.FlushWalBatchesForReopen();
            floor = std::max(floor, store.version_clock_ceiling_.load(std::memory_order_acquire));
            member.unsynced = std::make_shared<ChunkStore::UnsyncedArtifacts>();
        }
        // A later table of the name must not give a version again.
        if (!applying && !dropped.empty()) entry.version_floor = std::max<std::uint64_t>({entry.version_floor, floor, 1U});
        RaiseVersionFloor(std::max(entry.version_floor, floor));
        const auto gone = RemovedTables(*entry.ranges);
        if (applying ? entry.users.has_value() : !gone.empty()) {
            users.emplace(config_.data_dir, users_.get());
            if (applying) {
                users->Plan(UsersPatchOf(*entry.users));
            } else if (auto patch = users->Plan([&](Users& planned) {
                           for (auto& [_, user] : planned.users)
                               for (const auto& table : gone) user.grants.erase(table);
                       })) {
                entry.users = MakeChangeUsers(std::move(*patch));
            } else {
                users.reset();
            }
        }
        if (!created.empty()) EnsureDirectoryPathExists(StagingDir(), /*durable_sync=*/true);
        for (auto& part : created) {
            RequireUnusedEpoch(part.manifest.store_id);
            const auto target = TablesDir() / part.name;
            if (std::filesystem::symlink_status(target).type() != std::filesystem::file_type::not_found)
                throw TableExistsError("cannot create part '" + part.name + "': " + target.string() +
                    " exists but is not a table this server opened");
            const auto operation = OperationName(part.name);
            if (!CreateOwnerOnlyDirectory(StagingDir() / operation)) throw std::runtime_error("the stage of a part already exists");
            part.directory = StagingDir() / operation;
            const Geometry geometry(part.manifest.geometry, part.manifest.schema, part.manifest.chunk_schema.value());
            if (!ChunkCoordinateIndex::InitializeEmpty(part.directory, geometry, part.manifest.store_id))
                throw std::runtime_error("coordinate inventory appeared in the stage of a part");
            if (!PublishNewFile(StoreManifestPath(part.directory), SerializeStoreManifest(part.manifest)))
                throw std::runtime_error("the stage of a part has a manifest already");
            if (commit_owner_context_) part.admission = commit_owner_context_->ForStagedTable(operation, part.manifest.store_id);
        }
        if (!created.empty()) SyncDirectoryPath(StagingDir());

        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_BEFORE_DECISION_ONCE");
        entry = ReplicationWrites::DecideDefinition({}, std::move(entry), made);
        decided = true;
        if (!applying) plan();
        CrashBeforeStep(1);
        for (const auto& part : created) {
            Move(part.directory, TablesDir() / part.name);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE");
        }
        if (creates) {
            // Also after a restart that finds them there.
            SyncDirectoryPath(TablesDir());
            (void)SyncDirectoryPathIfPresent(StagingDir());
        }
        // The new parts before the records that ask for them, and the old ones
        // after the records that no longer do.
        CrashBeforeStep(2);
        if (!recorded) ranges_->Write(std::move(next), ReplicationWrites::DecidedPosition());
        CrashBeforeStep(3);
        std::vector<std::filesystem::path> trees;
        if (!dropped.empty()) EnsureDirectoryPathExists(DroppedDir(), /*durable_sync=*/true);
        for (auto& [name, member] : dropped) {
            member.store->HandOverUnsyncedOnClose(member.unsynced);
            member.store.reset();
            trees.push_back(DroppedDir() / OperationName(name));
            Move(member.table->dir_, trees.back());
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_RENAME_ONCE");
        }
        if (recorded || !dropped.empty()) {
            SyncDirectoryPath(TablesDir());
            (void)SyncDirectoryPathIfPresent(DroppedDir());
        }
        CrashBeforeStep(4);
        if (users) users->Publish();
        CrashBeforeStep(5);
        if (const auto& migration = entry.migration)
            RecordReplicatedMigration(config_.data_dir, migration->ledger_count, RecordOf(*migration));

        std::vector<std::shared_ptr<Table>> opened;
        for (auto& part : created) {
            const auto target = TablesDir() / part.name;
            auto store = OpenStore(part.name, target, part.manifest.geometry, 0U, part.options, std::move(part.admission));
            auto geometry = store->geometry();
            opened.push_back(std::shared_ptr<Table>(new Table(part.name, target, part.manifest.store_id, std::move(geometry),
                part.options, std::move(store), config_.feed_buffer_bytes, migration_health_, config_.feed_linger)));
        }
        {
            const std::unique_lock lock(tables_mutex_);
            for (auto& table : opened) {
                const auto name = table->name();
                tables_.emplace(name, std::move(table));
            }
        }
        ranges_->Publish();
        for (auto& [_, member] : dropped) {
            member.admitted = false;
            RetireTable(*member.table, member.previous, FeedEndCause::kDropped);
        }
        for (const auto& tree : trees) RemoveDroppedTree(tree);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_PARTS_AFTER_OPEN_ONCE");
    } catch (const std::exception&) {
        // This member stops with the change. Statements that wait for its tables
        // still get an answer.
        if (decided) migration_health_->failed.store(true, std::memory_order_release);
        ReleaseUnit(dropped);
        if (!decided) {
            for (auto& part : created) {
                part.admission.reset();
                std::error_code ignored;
                if (!part.directory.empty()) std::filesystem::remove_all(part.directory, ignored);
            }
        }
        throw;
    }
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "replicated ranges changed",
        {{"parts_created", std::to_string(created.size())}, {"parts_dropped", std::to_string(dropped.size())}});
}

}  // namespace chunkdb
