// MIGRATE in a replication group
// (docs/design/SYNCHRONOUS_WRITES.md, Migrations). One entry of the log has the
// tables, slots and users of all steps and the record of the ledger. It is the
// journal, so chunkdb.migration.pending of a standalone directory never exists
// here. A statement on a sharded table changes all of its parts in the same way,
// and its entry has no record.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <set>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "durability_io.hpp"
#include "feature_flags.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slot_records.hpp"
#include "feed_slots.hpp"
#include "file_permissions.hpp"
#include "migration_unit.hpp"
#include "migrations.hpp"
#include "migrations_records.hpp"
#include "range_store.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"
#include "table_part.hpp"
#include "user_registry.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {

// Crash tests stop before each part and after the last one. The parts count
// from 1.
class PartSteps {
  public:
    void Next() {
        CrashAtFailpoint(("CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_" + std::to_string(++part_) +
            "_ONCE").c_str());
    }

  private:
    std::size_t part_ = 0U;
};

// A member takes from the manifest of the entry only what the change is about,
// like an ALTER.
// `shared` is the definition of the sharded table that a part belongs to, or null.
void ReplaceDefinition(const std::filesystem::path& dir, const ChangeTable& change, const SharedDefinition* shared) {
    const auto path = StoreManifestPath(dir);
    auto manifest = ReadStoreManifest(dir);
    if (!manifest || manifest->store_id != change.epoch)
        throw std::runtime_error("the manifest of table '" + change.name + "' is not that of the migration");
    const auto before = SerializeStoreManifest(*manifest);
    const auto image = shared != nullptr ? shared->manifest() : ParseStoreManifest(change.manifest);
    ReplaceTableOptions(&*manifest, DecodeTableOptions(image.options));
    manifest->geometry.block_bits = image.geometry.block_bits;
    manifest->schema = image.schema;
    manifest->chunk_schema = image.chunk_schema;
    if (shared != nullptr) {
        // The table opens without the files of an index that is gone.
        manifest->indexes = image.indexes;
        if (image.indexes.empty()) manifest->features.incompat &= ~kFeatureSecondaryIndexes;
        else manifest->features.incompat |= kFeatureSecondaryIndexes;
    }
    const auto after = SerializeStoreManifest(*manifest);
    if (after == before) {
        // A restart can find a replacement that nothing synced.
        SyncFilePath(path);
        SyncDirectoryPath(dir);
        return;
    }
    AtomicWrite(path, after, true, true, nullptr, nullptr, false, {}, "CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_AFTER_RENAME_ONCE");
}

// The slots of one closed table, whose positions are in its file.
void ReplaceSlots(const std::filesystem::path& dir, std::uint8_t dims, std::span<const ChangeSlot> changes) {
    const auto& epoch = changes.front().epoch;
    FeedSlotRecords records;
    if (auto stored = ReadFeedSlotRecords(dir, epoch, dims)) {
        records = std::move(*stored);
    } else {
        records.epoch = epoch;
        records.dims = dims;
    }
    bool changed = false;
    for (const auto& change : changes) {
        const auto held = std::ranges::find(records.slots, change.name, &FeedSlotRecord::name);
        const bool exists = held != records.slots.end();
        if (change.action == ChangeSlot::Action::kDrop) {
            if (!exists) continue;
            records.slots.erase(held);
        } else {
            // A restart can find the new slot, and its positions can have moved on.
            // An earlier slot of the name, also a lost one, is below the revision
            // that the new one takes.
            if (exists && held->written >= change.position) continue;
            if (exists) records.slots.erase(held);
            auto created = DecodeSlotRecord(change).value();
            SetFeedSlotRecordPosition(created, change.position);
            records.durable_watermark = std::max(records.durable_watermark, change.position);
            records.filter_format = records.filter_format || !created.filters.empty();
            records.partition_format = records.partition_format || !created.partitions.empty();
            records.slots.push_back(std::move(created));
        }
        changed = true;
    }
    if (changed) {
        WriteFeedSlotRecords(dir, records);
        return;
    }
    (void)SyncFilePathIfPresent(dir / kFeedSlotsFileName);
    SyncDirectoryPath(dir);
}

// The revision that each table of the entry ends with, or nothing for a table
// that takes none.
std::uint64_t LastRevision(const ChangeEntry& entry, const StoreId& epoch) {
    std::uint64_t last = 0U;
    for (const auto& table : entry.tables)
        if (table.epoch == epoch) last = std::max(last, table.revision);
    for (const auto& slot : entry.slots)
        if (slot.epoch == epoch) last = std::max(last, slot.position);
    return last;
}

}  // namespace

std::optional<ChangeMigration> TableCatalog::PlanReplicatedRecord(const MigrationRequest& request) const {
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeAdmission, request.record.name);
    // No other change of a definition runs beside this statement, so what this
    // finds stays as it is without the lock.
    const std::lock_guard operations(operations_mutex_);
    migration_health_->Check();
    const auto root = ReadDataDirManifest(config_.data_dir);
    if (!root) throw std::runtime_error("data directory manifest disappeared");
    RequireFeature(root->features, *FindFeature("migrations"));
    if (HasAppliedMigration(request, config_.data_dir)) return std::nullopt;
    auto ledger = ReadMigrationRecords(config_.data_dir);
    auto record = request.record;
    record.applied_ms = UnixMillisNow();
    auto migration = MakeChangeMigration(ledger.size(), record);
    ledger.push_back(std::move(record));
    // The ledger has its own limits, and no member can refuse later.
    (void)EncodeMigrationRecords(root->data_dir_id, ledger);
    return migration;
}

bool TableCatalog::MigrateReplicatedDrop(const MigrationRequest& request) {
    ChangeEntry decision;
    decision.migration = PlanReplicatedRecord(request);
    if (!decision.migration) return false;
    {
        const std::lock_guard operations(operations_mutex_);
        ThrowIfFenced(request.table);
        if (!Find(request.table)) {
            if (!request.if_exists) throw TableNotFoundError("table '" + request.table + "' does not exist");
            // Only the name is recorded.
            const auto migration = *decision.migration;
            (void)ReplicationWrites::DecideDefinition({}, std::move(decision));
            RecordReplicatedMigration(config_.data_dir, migration.ledger_count, RecordOf(migration));
            return true;
        }
    }
    DropAdmitted(request.table, nullptr, /*if_exists=*/false, std::nullopt, nullptr, &*decision.migration);
    return true;
}

bool TableCatalog::CloseReplicatedUnit(std::map<std::string, MigrationMember>& members, std::stop_token cancelled,
    std::span<const std::string> checked, const std::function<void(ChunkStore&)>& check) {
    std::vector<MigrationMember*> closing;
    std::vector<std::shared_ptr<Table>> tables;
    Table::ContentCheck content;
    content.run = check;
    for (auto& [name, member] : members) {
        if (!member.table) continue;
        // Its pin would hold up the log until the scan ends. The leader refuses the
        // statement while it builds an index, and nothing has changed yet.
        StopIndexBuild(*member.table);
        if (std::ranges::find(checked, name) != checked.end()) content.tables.push_back(tables.size());
        closing.push_back(&member);
        tables.push_back(member.table);
    }
    auto stores = Table::BeginExclusiveAll(tables, std::move(cancelled), check ? &content : nullptr);
    if (stores.size() != tables.size()) return false;
    for (std::size_t i = 0U; i < stores.size(); ++i) {
        closing[i]->store = std::move(stores[i]);
        closing[i]->admitted = true;
    }
    return true;
}

void TableCatalog::AddMemberChanges(PreparedUnit& unit, ChangeEntry* entry) {
    if (!unit.images.staged.empty()) {
        auto& created = entry->tables.emplace_back();
        created.action = ChangeTable::Action::kCreate;
        created.name = unit.images.first_table;
        const auto& image = unit.images.tables.at(created.name);
        created.epoch = image.epoch;
        created.manifest = SerializeStoreManifest(image.manifest.value());
    }
    for (auto& [name, member] : unit.members) {
        if (!member.admitted) continue;
        const auto& epoch = member.table->store_id();
        if (member.manifest_changed) {
            auto& altered = entry->tables.emplace_back();
            altered.action = ChangeTable::Action::kAlter;
            altered.aspects = kChangeColumns;
            altered.epoch = epoch;
            altered.name = name;
            altered.schema_before = member.table->Info().schema.version;
            altered.schema_after = member.manifest.schema.version;
            altered.manifest = SerializeStoreManifest(member.manifest);
        }
        // The slots before the first step and after the last one. A slot that was
        // dropped and created again has only the creation.
        const auto slots = entry->slots.size();
        if (member.slots_changed) {
            std::set<std::string> remaining;
            for (const auto& record : member.slots.value().slots) {
                remaining.insert(record.name);
                if (!member.created_slots.contains(record.name)) continue;
                auto& created = entry->slots.emplace_back();
                created.action = ChangeSlot::Action::kCreate;
                created.epoch = epoch;
                created.name = record.name;
                created.record = EncodeSlotRecord(epoch, member.slots->dims, record);
            }
            for (const auto& earlier : member.earlier_slots) {
                if (remaining.contains(earlier)) continue;
                auto& dropped = entry->slots.emplace_back();
                dropped.action = ChangeSlot::Action::kDrop;
                dropped.epoch = epoch;
                dropped.name = earlier;
            }
        }
        if (member.manifest_changed || entry->slots.size() != slots) continue;
        member.store->StartMaintenanceThread();
        member.admitted = false;
        member.table->EndExclusive(std::move(member.store), member.previous);
    }
    std::ranges::sort(entry->tables, {}, &ChangeTable::epoch);
    std::ranges::sort(entry->slots, [](const ChangeSlot& a, const ChangeSlot& b) {
        return std::tie(a.epoch, a.name) < std::tie(b.epoch, b.name);
    });
}

void TableCatalog::PublishReplicatedUnit(PreparedUnit& unit, ChangeEntry entry, DecidedUsersChange* users, bool& decided,
    const RangeStep& step) {
    if (!unit.images.staged.empty()) {
        // After the decision this member could only stop.
        const auto target = TablesDir() / unit.images.first_table;
        if (std::filesystem::symlink_status(target).type() != std::filesystem::file_type::not_found)
            throw TableExistsError("cannot create table '" + unit.images.first_table + "': " + target.string() +
                " exists but is not a table this server opened");
    }
    std::vector<const ChunkStore*> stores;
    for (auto& [_, member] : unit.members) {
        if (!member.admitted) continue;
        // A restart takes every write and position before the decision for durable.
        // The table also opens again at its last revision if this change gives it
        // none.
        member.store->MakeAppliedDurable();
        member.store->PersistManagedPosition();
        stores.push_back(member.store.get());
    }
    for (const auto& index : unit.builds) {
        const auto member = std::ranges::find_if(unit.members, [&](const auto& item) { return item.second.table == index.table; });
        // The leader refuses the statement. Elsewhere the index is decided, and the table
        // builds it as it opens.
        const auto unusable = [&](const std::exception& error) {
            if (!ReplicationWrites::ApplyingDefinition()) throw;
            LogMessage(LogLevel::kWarn, LogComponent::kStore, "a prepared index could not be used, so its table builds it again",
                {{"table", member->first}, {"index", index.build->definition.name}, {"error", error.what()}});
        };
        try {
            FinishIndexFiles(*member->second.store, *index.build);
        } catch (const TableArgumentError& error) {
            unusable(error);
        } catch (const std::runtime_error& error) {
            unusable(error);
        }
    }
    PublishUnit(unit, [&](const std::function<void()>& after_decision) {
        entry = step ? ReplicationWrites::DecideSharedDefinition(stores, std::move(entry), step)
                     : ReplicationWrites::DecideDefinition(stores, std::move(entry));
        decided = true;
        for (auto& [_, member] : unit.members) {
            if (!member.admitted) continue;
            member.revision = LastRevision(entry, member.table->store_id());
            // No file names a revision above the reserved ones.
            if (member.revision != 0U) member.store->ReserveReplicatedRevision(member.revision);
        }
        after_decision();
        MakeReplicatedParts(unit, entry, users);
    });
    // Statements find the new chunk sizes, columns and versions with the parts open.
    if (entry.ranges) ranges_->Publish();
    for (const auto& index : unit.builds) EndPublishedBuild(*index.table, index.build);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_AFTER_OPEN_ONCE");
    const auto tables = std::to_string(entry.tables.size());
    const auto slots = std::to_string(entry.slots.size());
    if (entry.migration)
        LogMessage(LogLevel::kInfo, LogComponent::kStore, "replicated migration applied",
            {{"migration", entry.migration->name}, {"tables", tables}, {"slots", slots}});
    else
        LogMessage(LogLevel::kInfo, LogComponent::kStore, "replicated change of a sharded table applied",
            {{"parts", tables}, {"slots", slots}});
}

void TableCatalog::MakeReplicatedParts(const PreparedUnit& unit, const ChangeEntry& entry, DecidedUsersChange* users) {
    const auto table_of = [&](const StoreId& epoch) -> const Table& {
        const auto member = std::ranges::find_if(unit.members,
            [&](const auto& item) { return item.second.table && item.second.table->store_id() == epoch; });
        return *member->second.table;
    };
    PartSteps parts;
    if (std::ranges::any_of(entry.tables, [](const ChangeTable& table) { return table.action == ChangeTable::Action::kCreate; }))
        parts.Next();
    if (!unit.images.staged.empty()) {
        const auto target = TablesDir() / unit.images.first_table;
        if (const auto error = MoveDirectoryNoReplace(StagingDir() / unit.images.staged, target))
            throw std::runtime_error("cannot publish table " + target.string() + ": " + error.message());
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE");
        SyncDirectoryPath(TablesDir());
        SyncDirectoryPath(StagingDir());
    }
    std::optional<FollowedRanges> ranges;
    if (entry.ranges) ranges = RangesAfter(*entry.ranges);
    // The columns before the slots, because a table that opens between the two
    // marks a slot of an unknown column as lost.
    for (const auto& table : entry.tables) {
        if (table.action != ChangeTable::Action::kAlter) continue;
        parts.Next();
        ReplaceDefinition(table_of(table.epoch).dir_, table,
            ranges ? &ranges->records->tables.at(ParsePartName(table.name).value().first).definition : nullptr);
    }
    for (auto first = entry.slots.begin(); first != entry.slots.end();) {
        const auto last = std::find_if(first, entry.slots.end(),
            [&](const ChangeSlot& slot) { return slot.epoch != first->epoch; });
        parts.Next();
        const auto& table = table_of(first->epoch);
        ReplaceSlots(table.dir_, table.geometry().dims(), std::span(first, last));
        first = last;
    }
    if (ranges) {
        parts.Next();
        // A restart can find it changed.
        if (ranges_->applied().index < ReplicationWrites::DecidedPosition().index)
            ranges_->Write(std::move(*ranges), ReplicationWrites::DecidedPosition());
    }
    if (entry.users) {
        parts.Next();
        users->Publish();
    }
    if (const auto& migration = entry.migration) {
        parts.Next();
        RecordReplicatedMigration(config_.data_dir, migration->ledger_count, RecordOf(*migration));
    }
    parts.Next();
}

bool TableCatalog::ApplyReplicatedUnit(const ChangeEntry& entry, const std::stop_token& stop) {
    using Action = ChangeTable::Action;
    // The definitions of the parts in the entry. A restart can find them recorded.
    std::optional<FollowedRanges> ranges;
    if (entry.ranges) ranges = RangesAfter(*entry.ranges);
    // For a new index the builds that this member prepared, or a scan beside the reads,
    // before any part closes.
    std::vector<PreparedIndex> builds;
    const auto release = [&] {
        for (const auto& index : builds) {
            index.build->taken.store(false);
            DiscardIndex(index);
        }
    };
    for (const auto& change : entry.tables) {
        const auto table = ranges && change.aspects == kChangeIndexes ? FindByEpoch(change.epoch) : nullptr;
        if (!table) continue;
        const auto held = table->Info().indexes;
        const auto& wanted = ranges->records->tables.at(ParsePartName(change.name).value().first).definition.manifest().indexes;
        if (wanted.size() != held.size() + 1U || !std::equal(held.begin(), held.end(), wanted.begin())) continue;
        if (auto index = TakeIndex(table, wanted.back(), stop)) builds.push_back(std::move(index));
        if (!stop.stop_requested()) continue;
        release();
        return false;
    }
    const auto topology = LockTopologyShared(StatementStopToken());
    const auto feature_metadata = LockFeatureMetadataShared();
    // As a statement: a backup copies all tables before the migration or after it.
    if (!backup_metadata_gate_.lock_shared(StatementStopToken())) CheckStatementCancellation();
    const std::shared_lock backup_metadata(backup_metadata_gate_, std::adopt_lock);

    std::map<std::string, MigrationMember> members;
    const auto join = [&](const StoreId& epoch, const std::string& what) -> MigrationMember& {
        auto table = FindByEpoch(epoch);
        if (!table) throw std::runtime_error("a replicated change of several tables names " + what + " of an unknown table");
        auto& member = members[table->name()];
        member.table = std::move(table);
        return member;
    };
    // The new table, unless a restart finds it.
    const ChangeTable* created = nullptr;
    for (const auto& table : entry.tables) {
        if (table.action == Action::kAlter) (void)join(table.epoch, "columns or options");
        else if (!FindByEpoch(table.epoch)) created = &table;
        // Its directory can have come without a sync.
        else SyncDirectoryPath(TablesDir());
    }
    for (const auto& slot : entry.slots) (void)join(slot.epoch, "slot '" + slot.name + "'");
    for (auto& [_, member] : members) {
        member.ddl = std::unique_lock(member.table->ddl_mutex_);
        member.previous = member.table->Info().options;
        member.next_options = member.previous;
    }
    for (const auto& table : entry.tables) {
        if (table.action != Action::kAlter) continue;
        auto& member = join(table.epoch, "columns or options");
        const auto image = ranges ? ranges->records->tables.at(ParsePartName(table.name).value().first).definition.manifest()
                                  : ParseStoreManifest(table.manifest);
        const auto version = member.table->Info().schema.version;
        // Changes run one after another, so the table is right before this one or
        // right after it.
        if (image.schema.version != table.schema_after || !image.chunk_schema ||
                (version != table.schema_before && version != table.schema_after))
            throw std::runtime_error("a replicated change does not continue the columns of table '" + table.name + "'");
        member.next_options = DecodeTableOptions(image.options);
    }
    for (const auto& slot : entry.slots) join(slot.epoch, "slots").dropped_slots.push_back(slot.name);
    if (!CloseReplicatedUnit(members)) throw std::runtime_error("a replicated change of several tables was cancelled");

    // Declared before the lock, so that the callbacks of a change of users run
    // without it.
    std::optional<DecidedUsersChange> users;
    const std::lock_guard operations(operations_mutex_);
    bool decided = false;
    std::filesystem::path staging;
    try {
        migration_health_->Check();
        PreparedUnit unit{.members = members, .images = {}, .creation_admission = nullptr, .user_change = std::nullopt,
            .builds = builds};
        if (const auto& migration = entry.migration) {
            unit.images.ledger.assign(1U, RecordOf(*migration));
            // Another ledger stops this member before its first effect.
            (void)HasReplicatedMigration(ReadMigrationRecords(config_.data_dir), migration->ledger_count, unit.images.ledger.back());
        }
        for (auto& [_, member] : members) {
            auto& store = *member.store;
            store.ThrowIfDurabilityPoisoned();
            if (store.SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
            store.StopMaintenanceThread();
            member.maintenance_stopped = true;
            store.FlushWalBatchesForReopen();
        }
        if (created != nullptr) {
            const auto image = ParseStoreManifest(created->manifest);
            if (image.store_id != created->epoch || Find(created->name))
                throw std::runtime_error("a replicated migration cannot create table '" + created->name + "' here");
            RequireNewTableName(created->name);
            RequireUnusedEpoch(created->epoch);
            EnsureDirectoryPathExists(StagingDir(), /*durable_sync=*/true);
            const auto name = created->name + "." + StoreIdHex(NewStoreId()).substr(0U, 16U);
            if (!CreateOwnerOnlyDirectory(StagingDir() / name)) throw std::runtime_error("migration stage already exists");
            staging = StagingDir() / name;
            const Geometry geometry(image.geometry, image.schema, image.chunk_schema.value());
            if (!ChunkCoordinateIndex::InitializeEmpty(staging, geometry, image.store_id))
                throw std::runtime_error("coordinate inventory appeared in migration staging");
            if (!PublishNewFile(StoreManifestPath(staging), created->manifest))
                throw std::runtime_error("migration stage manifest already exists");
            SyncDirectoryPath(StagingDir());
            if (commit_owner_context_) unit.creation_admission = commit_owner_context_->ForStagedTable(name, image.store_id);
            members[created->name].next_options = DecodeTableOptions(image.options);
            unit.images.staged = name;
            unit.images.first_table = created->name;
            auto& table = unit.images.tables[created->name];
            table.epoch = image.store_id;
            table.manifest = image;
        }
        for (const auto& slot : entry.slots) {
            if (slot.action != ChangeSlot::Action::kCreate) continue;
            auto& member = join(slot.epoch, "slots");
            if (std::exchange(member.baseline_prepared, true)) continue;
            // The history of the slot starts at this entry on every member.
            const std::unique_lock eviction(member.store->resources_->stores_mutex_);
            member.table->PrepareFeedSlotBaseline(*member.store);
        }
        if (entry.users) {
            users.emplace(config_.data_dir, users_.get());
            users->Plan(UsersPatchOf(*entry.users));
        }
        PublishReplicatedUnit(unit, entry, users ? &*users : nullptr, decided);
        return true;
    } catch (const std::exception&) {
        // This member stops with the change. Statements that wait for its tables
        // still get an answer.
        if (decided) migration_health_->failed.store(true, std::memory_order_release);
        ReleaseUnit(members);
        std::error_code ignored;
        if (!decided && !staging.empty()) std::filesystem::remove_all(staging, ignored);
        throw;
    }
}

}  // namespace chunkdb
