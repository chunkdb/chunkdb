#include <algorithm>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "replication_push.hpp"
#include "replication_write_entry.hpp"
#include "store_manifest.hpp"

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

void TableCatalog::ApplyReplicatedDefinition(const DefinitionEntry& entry) {
    using Action = DefinitionEntry::Action;
    if (entry.action == Action::kCreate) {
        if (FindByEpoch(entry.epoch)) return;
        const auto image = std::make_shared<const StoreManifest>(ParseStoreManifest(entry.manifest));
        if (image->store_id != entry.epoch) throw std::runtime_error("a replicated table has another epoch");
        (void)Create(entry.name, [&] {
            return TableDefinition{.geometry = image->geometry, .options = DecodeTableOptions(image->options),
                .schema = image->schema, .chunk_schema = image->chunk_schema, .replicated = image};
        });
        return;
    }
    if (entry.action == Action::kDrop) {
        {
            // The leader's floor, so that every member can lead with a later
            // table of this name.
            const std::lock_guard operations(operations_mutex_);
            RaiseVersionFloor(entry.revision);
        }
        ThrowIfFenced(entry.name);
        const auto table = Find(entry.name);
        if (table && table->store_id() == entry.epoch) Drop(entry.name);
        return;
    }

    const auto table = Require(entry.name);
    if (table->store_id() != entry.epoch)
        throw std::runtime_error("a replicated change names another table '" + entry.name + "'");
    const auto image = ParseStoreManifest(entry.manifest);
    const auto options = DecodeTableOptions(image.options);
    auto metadata = LockFeatureMetadataShared();
    const std::lock_guard ddl(table->ddl_mutex_);
    const auto info = table->Info();
    if (image.schema.version != entry.schema_after || !image.chunk_schema ||
            (info.schema.version < entry.schema_before))
        throw std::runtime_error("a replicated change does not continue the columns of table '" + entry.name + "'");
    // A later change is there, or this very one.
    if (info.schema.version > entry.schema_after || (info.schema.version == entry.schema_after &&
            EncodeTableOptions(info.options) == EncodeTableOptions(options))) {
        // A restart can find a replacement that nothing synced. The change
        // has its revision in the table even if it changed nothing.
        SyncFilePath(StoreManifestPath(table->dir_));
        SyncDirectoryPath(table->dir_);
        auto lease = table->AcquireForApply();
        if (!lease) throw std::runtime_error("table '" + entry.name + "' closed under a replicated change");
        (void)lease->store().ApplyReplicatedProgress(entry.revision);
        return;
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
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "replicated table definition changed",
        {{"table", table->name_}, {"schema_version", std::to_string(image.schema.version)}});
}

}  // namespace chunkdb
