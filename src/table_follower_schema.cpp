#include <algorithm>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "migrations_records.hpp"
#include "replication_push.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "user_registry.hpp"

namespace chunkdb {
namespace {
// Leaves RewriteManifest before it changes anything.
struct AlreadyApplied {};
}  // namespace

// One manifest replacement holds the next schema version and, as the
// follower's base revision, the revision the source gave it. A follower never
// starts with the version but below its revision, and its chunks keep their
// files: images and WAL frames translate from the version they name.
bool TableCatalog::ApplyReplicatedSchema(const std::shared_ptr<Table>& table, const TableSchema& blocks,
    const TableSchema& chunks, std::uint64_t revision) {
    RequireWritable("APPLY");
    auto metadata = LockFeatureMetadataShared();
    const std::lock_guard ddl(table->ddl_mutex_);
    if (const auto reason = UnsupportedSchemaReason(blocks); !reason.empty()) throw std::invalid_argument(reason);
    auto options = table->Info().options;
    // The source drops or retypes its expiry column only once its option is
    // clear. Options are local, so the follower's own option goes here.
    const auto expires = std::find_if(blocks.columns.begin(), blocks.columns.end(),
        [&](const Column& column) { return column.id == options.expire_column; });
    if (expires == blocks.columns.end() || expires->type != ColumnType{.kind = ColumnKind::kUnsigned, .size = 64U})
        options.expire_column = 0U;
    try {
        RewriteManifest(
            *table, options,
            [&](StoreManifest* manifest) {
                if (!manifest->follower) throw std::logic_error("APPLY into a table that is not a follower");
                const auto current = manifest->schema.version;
                if (blocks.version != current + 1U || chunks.version != blocks.version ||
                    !ContinuesSchema(blocks, manifest->schema) || !ContinuesSchema(chunks, *manifest->chunk_schema))
                    throw std::invalid_argument("the push's schema history does not continue schema version " +
                        std::to_string(current) + " of the follower");
                ReplaceTableOptions(manifest, options);
                manifest->geometry.block_bits = FixedBitsPerBlock(blocks);
                manifest->schema = blocks;
                manifest->chunk_schema = chunks;
                manifest->follower = revision;
            },
            "CHUNKDB_FAILPOINT_ALTER_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", std::nullopt, nullptr,
            [&](ChunkStore& store) {
                // An APPLY of the same push can win the exclusive admission.
                if (const auto completed = store.CompletedRevision(); completed && *completed >= revision) throw AlreadyApplied{};
                // The reopened follower starts its clock at this revision.
                store.ReserveReplicatedRevision(revision);
            });
    } catch (const AlreadyApplied&) {
        return false;
    }
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "follower schema changed",
        {{"table", table->name_}, {"schema_version", std::to_string(blocks.version)}});
    return true;
}

bool TableCatalog::PublishReplicatedIndex(const std::shared_ptr<Table>& table, const StoreManifest& image,
    std::stop_token stop) {
    const auto info = table->Info();
    if (info.schema.version != image.schema.version || image.indexes.size() != info.indexes.size() + 1U ||
            !std::equal(info.indexes.begin(), info.indexes.end(), image.indexes.begin()))
        return false;
    const auto index = TakeIndex(table, image.indexes.back(), stop);
    if (!index) return false;
    try {
        PublishIndex(index);
    } catch (const TableArgumentError& error) {
        // A checkpoint of earlier writes can still end the capture before the
        // cut. Nothing is decided by then.
        if (error.reason() != "index_build_cancelled") throw;
        return false;
    }
    return true;
}

void TableCatalog::ApplyReplicatedRecords(const ChangeEntry& entry) {
    const std::lock_guard operations(operations_mutex_);
    std::optional<DecidedUsersChange> change;
    if (entry.users) {
        change.emplace(config_.data_dir, users_.get());
        change->Plan(UsersPatchOf(*entry.users));
    }
    (void)ReplicationWrites::DecideDefinition({}, entry);
    if (change) {
        change->Publish();
        LogMessage(LogLevel::kInfo, LogComponent::kStore, "replicated users changed",
            {{"users", std::to_string(entry.users->users.size())}});
    }
    if (const auto& migration = entry.migration)
        RecordReplicatedMigration(config_.data_dir, migration->ledger_count, RecordOf(*migration));
}

void TableCatalog::ApplyReplicatedNames(const ChangeEntry& entry) {
    // Changes run one after another, so the tables have their names from right
    // before this one or from right after it. Two tables exchange them in one
    // step.
    std::size_t moved = 0U;
    for (const auto& name : entry.names) {
        const auto table = FindByEpoch(name.epoch);
        if (table && table->name() == name.new_name) ++moved;
        else if (!table || table->name() != name.old_name)
            throw std::runtime_error("a replicated change names another table '" + name.old_name + "'");
    }
    const auto& first = entry.names.front();
    if (moved == 0U) {
        const auto topology = LockTopologyShared(StatementStopToken());
        if (entry.names.size() == 2U) SwapAdmitted(first.old_name, first.new_name, {}, std::nullopt, &entry);
        else RenameAdmitted(first.old_name, first.new_name, nullptr, {}, std::nullopt, &entry);
        return;
    }
    if (moved != entry.names.size())
        throw std::runtime_error("only one table of a replicated swap has its new name '" + first.new_name + "'");
    // A restart after the move and before its sync or its grants. The marker
    // of this entry came before the move, so the tables are durable.
    SyncDirectoryPath(TablesDir());
    ApplyReplicatedRecords(entry);
}

bool TableCatalog::ApplyReplicatedDefinition(const ChangeEntry& entry, std::stop_token stop) {
    using Action = ChangeTable::Action;
    RequireApplicable(entry);
    if (entry.version_floor != 0U) {
        // The leader's floor, so that every member can lead with a later table
        // of a name that this change frees.
        const std::lock_guard operations(operations_mutex_);
        RaiseVersionFloor(entry.version_floor);
    }
    if (entry.features != 0U) return ChangeFeatures(entry, /*decided=*/true);
    if (entry.ranges) {
        // Parts that stay get a new definition, or parts come and go. Without a part here
        // only the records change.
        if (!entry.slots.empty() || (!entry.tables.empty() && entry.tables.front().action == Action::kAlter))
            return ApplyReplicatedUnit(entry, stop);
        MakePartsChange(entry);
        return true;
    }
    if (entry.migration && (entry.tables.empty() || entry.tables.front().action != Action::kDrop)) {
        return ApplyReplicatedUnit(entry);
    }
    if (!entry.names.empty()) {
        ApplyReplicatedNames(entry);
        return true;
    }
    if (!entry.slots.empty()) {
        const auto table = FindByEpoch(entry.slots.front().epoch);
        if (!table)
            throw std::runtime_error("a replicated change of slot '" + entry.slots.front().name + "' names an unknown table");
        const std::lock_guard ddl(table->ddl_mutex_);
        MakeSlotChange(table, entry);
        return true;
    }
    if (entry.tables.empty()) {
        ApplyReplicatedRecords(entry);
        return true;
    }
    const auto& change = entry.tables.front();
    if (change.action == Action::kCreate) {
        if (FindByEpoch(change.epoch)) return true;
        const auto image = std::make_shared<const StoreManifest>(ParseStoreManifest(change.manifest));
        if (image->store_id != change.epoch) throw std::runtime_error("a replicated table has another epoch");
        if (image->part) throw std::runtime_error("a replicated part of a table comes without its range");
        (void)Create(change.name, [&] {
            return TableDefinition{.geometry = image->geometry, .options = DecodeTableOptions(image->options),
                .schema = image->schema, .chunk_schema = image->chunk_schema, .replicated = image};
        });
        return true;
    }
    if (change.action == Action::kDrop) {
        ThrowIfFenced(change.name);
        const auto table = Find(change.name);
        if (table && table->store_id() == change.epoch) {
            const auto topology = LockTopologyShared(StatementStopToken());
            DropAdmitted(change.name, nullptr, false, std::nullopt, &entry);
        } else {
            // A restart after the table went and before its grants or the record
            // of its migration.
            ApplyReplicatedRecords(entry);
        }
        return true;
    }

    const auto table = Require(change.name);
    if (table->store_id() != change.epoch)
        throw std::runtime_error("a replicated change names another table '" + change.name + "'");
    const auto image = ParseStoreManifest(change.manifest);
    const bool indexes = change.aspects == kChangeIndexes;
    const auto changed = [&] {
        LogMessage(LogLevel::kInfo, LogComponent::kStore, "replicated table definition changed",
            {{"table", table->name_}, {"schema_version", std::to_string(image.schema.version)}});
        return true;
    };
    if (indexes) {
        if (PublishReplicatedIndex(table, image, stop)) return changed();
        // The build at a reopen would hold up whoever stopped this one.
        if (stop.stop_requested()) return false;
    }
    auto metadata = LockFeatureMetadataShared();
    const std::lock_guard ddl(table->ddl_mutex_);
    const auto info = table->Info();
    const auto options = indexes ? info.options : DecodeTableOptions(image.options);
    // Changes run one after another, so the table is right before this one or
    // right after it.
    if (image.schema.version != change.schema_after || !image.chunk_schema ||
            (info.schema.version != change.schema_before && info.schema.version != change.schema_after))
        throw std::runtime_error("a replicated change does not continue the columns of table '" + change.name + "'");
    if (info.schema.version == change.schema_after && (indexes ? info.indexes == image.indexes
            : EncodeTableOptions(info.options) == EncodeTableOptions(options))) {
        // A restart can find a replacement that nothing synced, and a change
        // can leave everything as it was. It is decided like any other, so
        // that the table is durable before the next change, and it has its
        // revision in the table.
        SyncFilePath(StoreManifestPath(table->dir_));
        SyncDirectoryPath(table->dir_);
        auto lease = table->AcquireForApply();
        if (!lease) throw std::runtime_error("table '" + change.name + "' closed under a replicated change");
        lease->store().MakeAppliedDurable();
        (void)ReplicationWrites::DecideDefinition({}, entry);
        (void)lease->store().ApplyReplicatedProgress(change.revision);
        return true;
    }
    if (indexes) {
        // The reopen removes the runs of a dropped index and builds a new one.
        bool uncertain = false;
        RewriteManifest(*table, options, [&](StoreManifest* manifest) {
            manifest->indexes = image.indexes;
            if (image.indexes.empty()) manifest->features.incompat &= ~kFeatureSecondaryIndexes;
            else manifest->features.incompat |= kFeatureSecondaryIndexes;
        }, nullptr, std::nullopt, &uncertain);
        return changed();
    }
    RewriteManifest(
        *table, options,
        [&](StoreManifest* manifest) {
            ReplaceTableOptions(manifest, options);
            manifest->geometry.block_bits = image.geometry.block_bits;
            manifest->schema = image.schema;
            manifest->chunk_schema = image.chunk_schema;
        },
        "CHUNKDB_FAILPOINT_ALTER_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
    WakeDiskSampler();
    return changed();
}

}  // namespace chunkdb
