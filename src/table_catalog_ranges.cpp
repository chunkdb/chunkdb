// The ranges of a cluster in a replication group
// (docs/design/SYNCHRONOUS_WRITES.md, Ranges). One entry of the log has the new
// range records and the parts that come and go with them. It is the journal.

#include <algorithm>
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
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cluster_report.hpp"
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

// The manifest of a new part: the definition of its table, and what one directory has
// of its own.
StoreManifest PartManifest(const RangeRecords& records, const WantedPart& wanted, const ChangeTable& created,
    const DataDirManifest& root) {
    auto manifest = records.tables.at(ParsePartName(created.name).value().first).definition.manifest();
    manifest.store_id = created.epoch;
    manifest.features.incompat |= TableScopedFeatures(root.features).incompat | kFeatureRangeParts;
    manifest.commit_owner = root.commit_owner;
    manifest.part = PartOfTable(wanted, created.parent);
    return manifest;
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

void TableCatalog::CheckRanges() const {
    auto held = HeldNow();
    for (auto& part : held.parts) {
        auto manifest = ReadStoreManifest(TablesDir() / part.name);
        if (!manifest) throw std::runtime_error("part '" + part.name + "' has no manifest");
        part.manifest = std::make_shared<const StoreManifest>(std::move(*manifest));
    }
    CheckHeldTables(*Ranges(), held);
}

void TableCatalog::RequireUnshardedName(std::string_view name) const {
    if (Ranges()->tables.contains(std::string(name)))
        throw TableExistsError("the cluster has the sharded table '" + std::string(name) + "'; use another name");
}

void TableCatalog::RequireOwnRanges(const RangeRecords& records) const {
    if (!records.cluster || records.cluster->group != replication_group_->membership.group)
        throw RangeRefusedError("range_not_here", "this group is a copy that owns no ranges yet; nothing was changed");
}

void TableCatalog::RequireClusterGroup() const {
    if (!managed_writes_)
        throw std::invalid_argument("a cluster needs a replication group with the feature 'range_parts'");
}

void TableCatalog::CreateCluster(const std::string& name, bool if_not_exists) {
    RequireClusterGroup();
    if (!IsValidTableName(name)) throw std::invalid_argument("a group has a name with the syntax of a table name");
    GroupRecord own;
    own.name = name;
    own.endpoints = MemberEndpoints(*replication_group_);
    const auto id = NewStoreId();
    (void)ChangeParts([&](const RangeRecords& records) {
        return MakeCluster(records, id, replication_group_->membership.group, own, if_not_exists);
    });
}

void TableCatalog::CreateRangeMap(const std::string& map, std::uint8_t dims, bool if_not_exists) {
    RequireClusterGroup();
    if (!IsValidTableName(map)) throw std::invalid_argument("invalid map name");
    (void)ChangeParts([&](const RangeRecords& records) {
        if (records.cluster) RequireOwnRanges(records);
        return AddRangeMap(records, map, dims, if_not_exists);
    });
}

bool TableCatalog::RefreshOwnEndpoints() {
    if (!replication_group_ || !managed_writes_) return false;
    // As every statement, so that no directory is installed meanwhile.
    const std::shared_lock publication(replication_group_->publication, std::try_to_lock);
    const auto term = publication && !replication_group_->recovery_required ? replication_group_->writes->ServingTerm() : 0U;
    if (term == 0U) return false;
    const auto group = replication_group_->membership.group;
    const auto endpoints = MemberEndpoints(*replication_group_);
    const auto stale = [&](const RangeRecords& records) {
        const auto own = records.groups.find(group);
        return own != records.groups.end() && own->second.endpoints != endpoints;
    };
    // Mostly there is nothing to do, and then no statement waits for this one.
    if (const auto records = OwnCluster(); !records || !stale(*records)) return false;
    bool changed = false;
    ChangeDirectory(CatalogChange::kParts, term, [&] {
        changed = ChangeParts([&](const RangeRecords& records) -> std::optional<RangeRecords> {
            if (!records.cluster || records.cluster->group != group || !stale(records)) return std::nullopt;
            auto next = records;
            next.groups.at(group).endpoints = endpoints;
            return next;
        });
    });
    return changed;
}

std::shared_ptr<const RangeRecords> TableCatalog::OwnCluster() const {
    auto records = Ranges();
    if (!replication_group_ || !records->cluster || records->cluster->group != replication_group_->membership.group) return nullptr;
    return records;
}

FollowedRanges TableCatalog::RangesAfter(const RangeEntry& entry) const {
    auto held = ranges_->Followed();
    // A restart makes its last change again, and later entries can have changed the
    // records since. They leave the tables as that change made them.
    if (ranges_->applied().index >= ReplicationWrites::DecidedPosition().index) return held;
    return {entry.after, std::make_shared<const RangeRecords>(ApplyRangeEntry(*held.records, entry, &held.digest))};
}

bool TableCatalog::ChangeParts(const RangeStep& step, const PartSource& source, const MigrationRequest* migration) {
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
    const auto next = std::make_shared<const RangeRecords>(WithMapVersion(*before, std::move(*made)));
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
    for (const auto& [name, wanted] : new_parts) {
        if (old_parts.contains(name)) continue;
        const auto table = ParsePartName(name).value().first;
        if (!next->tables.at(table).definition.manifest().indexes.empty()) {
            const auto root = ReadDataDirManifest(config_.data_dir);
            if (!root) throw std::runtime_error("data directory manifest disappeared");
            RequireFeature(root->features, *FindFeature("secondary_indexes"));
        }
        entry.tables.push_back({.action = Action::kCreate, .epoch = NewStoreId(), .name = name,
            .parent = source ? source(table, wanted.range) : StoreId{}});
        if (wanted.importing != (entry.tables.back().parent != StoreId{}))
            throw std::invalid_argument("only a part that is copied has the epoch of another one");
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
        if (!created.empty()) {
            const auto root = ReadDataDirManifest(config_.data_dir);
            if (!root) throw std::runtime_error("data directory manifest disappeared");
            const auto wanted = PartsOf(*made);
            for (auto& part : created) {
                part.manifest = PartManifest(*made, wanted.at(part.name),
                    *std::ranges::find(entry.tables, part.name, &ChangeTable::name), *root);
                part.options = DecodeTableOptions(part.manifest.options);
            }
        }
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
