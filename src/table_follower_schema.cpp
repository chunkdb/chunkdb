#include <algorithm>
#include <mutex>
#include <stdexcept>
#include <string>

#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "replication_push.hpp"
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

}  // namespace chunkdb
