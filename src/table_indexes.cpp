#include "table_indexes.hpp"

#include <algorithm>
#include <array>

#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "file_permissions.hpp"
#include "durability_io.hpp"
#include "chunkdb/logging.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace chunkdb {
namespace {

bool DirectoryPresent(const std::filesystem::path& path) {
    const auto status = std::filesystem::symlink_status(path);
    if (!std::filesystem::exists(status)) return false;
    if (!std::filesystem::is_directory(status))
        throw std::runtime_error("secondary index path is not a plain directory: " + path.string());
#ifdef _WIN32
    const auto attributes = GetFileAttributesW(path.c_str());
    if (attributes == INVALID_FILE_ATTRIBUTES || (attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U)
        throw std::runtime_error("secondary index path is a reparse point: " + path.string());
#endif
    return true;
}

std::vector<std::uint8_t> IndexOwner(const StoreId& epoch, std::uint32_t id) {
    std::vector<std::uint8_t> bytes{'C', 'K', 'X', 'O'};
    bytes.insert(bytes.end(), epoch.begin(), epoch.end());
    WriteLe32(bytes, id);
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

bool HasIndexOwner(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id) {
    try {
        if (!DirectoryPresent(path.parent_path()) || !DirectoryPresent(path)) return false;
        const auto owner = path / kIndexOwnerFile;
        if (!std::filesystem::is_regular_file(std::filesystem::symlink_status(owner))) return false;
        SharedFileInput input(owner);
        const auto expected = IndexOwner(epoch, id);
        std::array<std::uint8_t, 28> bytes{};
        input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
        return input && std::equal(bytes.begin(), bytes.end(), expected.begin(), expected.end()) &&
            input.peek() == std::char_traits<char>::eof() && !input.bad();
    } catch (const std::runtime_error&) {
        // A path that cannot prove its ownership is left alone.
        return false;
    }
}

std::filesystem::path PrivateIndexPath(const std::filesystem::path& path, const StoreId& epoch, std::string_view operation) {
    return path.parent_path() / (".chunkdb-index-" + StoreIdHex(epoch) + "-" + path.filename().string() + "-" +
        std::string(operation));
}

void RemoveIndexContents(const std::filesystem::path& path) {
    for (const auto& entry : std::filesystem::directory_iterator(path)) {
        if (entry.path().filename() != kIndexOwnerFile) std::filesystem::remove(entry.path());
    }
    SyncDirectoryPath(path);
    std::filesystem::remove(path / kIndexOwnerFile);
}

void FinishPrivateIndexRemoval(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id) {
    if (!DirectoryPresent(path)) return;
    if (HasIndexOwner(path, epoch, id)) RemoveIndexContents(path);
    // The owner may have been unlinked just before an interruption. An
    // unowned directory can only be removed if empty.
    if (std::filesystem::is_empty(path)) std::filesystem::remove(path);
}

void PrepareTableIndexDirectory(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id) {
    EnsureDirectoryPathExists(path.parent_path(), true);
    (void)DirectoryPresent(path.parent_path());
    if (HasIndexOwner(path, epoch, id)) return;
    if (DirectoryPresent(path))
        throw std::runtime_error("secondary index directory has no matching table owner: " + path.string());
    const auto stage = PrivateIndexPath(path, epoch, "creating");
    if (!CreateOwnerOnlyDirectory(stage) && !DirectoryPresent(stage))
        throw std::runtime_error("secondary index staging path is unavailable: " + stage.string());
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_INDEX_DIRECTORY_BEFORE_OWNER_ONCE")) ExitAbruptly(86);
    if (!HasIndexOwner(stage, epoch, id)) {
        CleanupAtomicTmpArtifacts(stage / kIndexOwnerFile);
        if (!std::filesystem::is_empty(stage))
            throw std::runtime_error("secondary index staging path has unexpected contents: " + stage.string());
        AtomicWrite(stage / kIndexOwnerFile, IndexOwner(epoch, id), true, true);
    }
    SyncDirectoryPath(stage);
    if (const auto error = MoveDirectoryNoReplace(stage, path); error)
        throw std::system_error(error, "failed to publish secondary index directory " + path.string());
    SyncDirectoryPath(path.parent_path());
}

void RemoveUnlistedIndexes(const std::filesystem::path& root, const StoreManifest& manifest) {
    if (!std::filesystem::is_directory(std::filesystem::symlink_status(root / kIndexesDirectoryName))) return;
    for (std::uint32_t id = 1U; id <= kMaxTableIndexes; ++id) {
        const auto path = TableIndexDirectory(root, id);
        FinishPrivateIndexRemoval(PrivateIndexPath(path, manifest.store_id, "removing"), manifest.store_id, id);
        if (std::any_of(manifest.indexes.begin(), manifest.indexes.end(),
                [id](const TableIndexDefinition& index) { return index.id == id; })) continue;
        const auto stage = PrivateIndexPath(path, manifest.store_id, "creating");
        if (DirectoryPresent(stage) && !HasIndexOwner(stage, manifest.store_id, id))
            CleanupAtomicTmpArtifacts(stage / kIndexOwnerFile);
        FinishPrivateIndexRemoval(stage, manifest.store_id, id);
        if (!OwnsTableIndexDirectory(root, manifest.store_id, id)) continue;
        // A previous process can exit after replacing the table manifest but
        // before syncing its directory. Confirm the visible removal first.
        SyncDirectoryPath(root);
        RemoveOwnedTableIndex(root, manifest.store_id, id);
    }
}

}  // namespace

IndexIdentity TableIndexIdentity(const StoreManifest& manifest, const TableIndexDefinition& definition) {
    return {.epoch = manifest.store_id, .dims = manifest.geometry.dims,
        .index_id = definition.id, .column_id = definition.column_id, .schema_version = manifest.schema.version};
}

std::filesystem::path TableIndexDirectory(const std::filesystem::path& root, std::uint32_t id) {
    return root / kIndexesDirectoryName / std::to_string(id);
}

bool OwnsTableIndexDirectory(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id) {
    return HasIndexOwner(TableIndexDirectory(root, id), epoch, id);
}

bool TableIndexSlotAvailable(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id) {
    const auto path = TableIndexDirectory(root, id);
    if (!DirectoryPresent(path.parent_path())) return true;
    return !std::filesystem::exists(std::filesystem::symlink_status(path)) || HasIndexOwner(path, epoch, id);
}

void RemoveOwnedTableIndex(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id) {
    const auto path = TableIndexDirectory(root, id);
    if (!HasIndexOwner(path, epoch, id)) return;
    const auto retired = PrivateIndexPath(path, epoch, "removing");
    FinishPrivateIndexRemoval(retired, epoch, id);
    if (const auto error = MoveDirectoryNoReplace(path, retired); error)
        throw std::system_error(error, "failed to retire secondary index directory " + path.string());
    // Make the slot durably vacant before erasing the proof of ownership.
    SyncDirectoryPath(path.parent_path());
    RemoveIndexContents(retired);
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_INDEX_DIRECTORY_AFTER_OWNER_REMOVED_ONCE")) ExitAbruptly(86);
    std::filesystem::remove(retired);
    SyncDirectoryPath(path.parent_path());
}

void InvalidateTableIndexes(const std::filesystem::path& root, const StoreManifest& manifest) {
    if (manifest.indexes.empty() || !DirectoryPresent(root / kIndexesDirectoryName)) return;
    for (const auto& definition : manifest.indexes) {
        const auto path = TableIndexDirectory(root, definition.id);
        if (!HasIndexOwner(path, manifest.store_id, definition.id)) continue;
        std::filesystem::remove(SecondaryIndex::ManifestPath(path));
        SyncDirectoryPath(path);
    }
}

void ChunkStore::InitializeSecondaryIndexes(const StoreManifest& manifest) {
    if (!manifest.indexes.empty())
        index_definitions_ = std::make_shared<const std::vector<TableIndexDefinition>>(manifest.indexes);
    // Read-only commands use the definition. Candidate reads will need to
    // establish and refresh a stable view of the layers when those reads exist.
    if (access_mode_ == AccessMode::kReadOnly || allow_multiple_processes_) return;
    if (!manifest.indexes.empty()) SyncDirectoryPath(data_dir_);
    RemoveUnlistedIndexes(data_dir_, manifest);
    if (manifest.indexes.empty()) return;
    auto indexes = std::make_unique<TableSecondaryIndexes>();
    const auto coordinates = CoordinateIndexForScan();
    const IndexChunkSource source{
        .for_each = [&](const auto& visit) {
            bool have_cursor = false;
            ChunkCoord cursor{};
            for (;;) {
                const auto page = coordinates->CurrentIdentities(have_cursor, cursor);
                if (page.empty()) break;
                for (const auto& item : page) visit(item.coord, item.revision, item.populated);
                cursor = page.back().coord;
                have_cursor = true;
            }
        },
        .read = [&](const ChunkCoord& coord) {
            auto loaded = LoadChunkPayload(coord, false, coordinates);
            BringToCurrentSchema(geometry_, loaded.schema_version, loaded.presence_bitmap, &loaded.payload, &loaded.vars);
            return ChunkState{.version = loaded.revision, .payload = std::move(loaded.payload),
                .presence_bitmap = std::move(loaded.presence_bitmap), .vars = std::move(loaded.vars)};
        },
        .retain_empty_revisions = true,
    };
    for (const auto& definition : manifest.indexes) {
        const auto column = RequireFixedIndexColumn(manifest.schema, definition.column_id);
        const auto path = TableIndexDirectory(data_dir_, definition.id);
        PrepareTableIndexDirectory(path, manifest.store_id, definition.id);
        // A live checkpoint may have failed between manifest replacement
        // and directory sync. Confirm that visible manifest before reopening.
        SyncDirectoryPath(path);
        auto index = std::make_unique<SecondaryIndex>(path, geometry_.layout(), column,
            TableIndexIdentity(manifest, definition), false, kTableIndexStageBytes);
        const auto report = index->Open(source);
        if (report.recomputed != 0U) index->Flush();
        if (!report.rebuilt.empty())
            LogMessage(LogLevel::kInfo, LogComponent::kRecovery, "rebuilt secondary index",
                {{"table_dir", data_dir_.string()}, {"index", definition.name}, {"reason", report.rebuilt}});
        indexes->indexes.push_back({column, std::move(index)});
    }
    secondary_indexes_ = std::move(indexes);
}

void ChunkStore::BuildSecondaryIndex(const TableIndexDefinition& definition) {
    const auto column = RequireFixedIndexColumn(geometry_.layout().schema(), definition.column_id);
    const auto path = TableIndexDirectory(data_dir_, definition.id);
    PrepareTableIndexDirectory(path, store_id_, definition.id);
    SecondaryIndex index(path, geometry_.layout(), column,
        {.epoch = store_id_, .dims = geometry_.dims(), .index_id = definition.id,
         .column_id = definition.column_id, .schema_version = geometry_.layout().schema().version}, false, kTableIndexStageBytes, CheckStatementCancellation);
    const auto total = coordinate_index_->populated_count();
    std::uint64_t done = 0U;
    const auto progress = [&] { ReportStatementProgress({.chunks_done = done, .chunks_total = total}); };
    progress();
    const IndexChunkSource source{
        .for_each = [&](const auto& visit) {
            bool have_cursor = false;
            ChunkCoord cursor{};
            for (;;) {
                CheckStatementCancellation();
                const auto page = coordinate_index_->CurrentIdentities(have_cursor, cursor);
                if (page.empty()) break;
                for (const auto& item : page) {
                    visit(item.coord, item.revision, item.populated);
                    if (item.populated) {
                        ++done;
                        progress();
                    }
                }
                cursor = page.back().coord;
                have_cursor = true;
            }
        },
        .read = [&](const ChunkCoord& coord) {
            auto chunk = GetOrLoadRegularChunk(coord);
            auto lock = LockStatementChunkShared(chunk->mutex);
            return ChunkState{.version = chunk->version, .payload = chunk->payload,
                .presence_bitmap = chunk->presence_bitmap};
        },
        .retain_empty_revisions = true,
    };
    // A recycled slot may have an orphaned run from a dropped definition.
    // Rebuild always replaces it before the new definition can be admitted.
    index.Rebuild(source);
    CheckStatementCancellation();
    // A previous attempt could have created this entry and failed its sync.
    SyncDirectoryPath(path.parent_path());
}

void TableSecondaryIndexes::NoteFailedLayersLocked() noexcept {
    if (std::any_of(indexes.begin(), indexes.end(), [](const auto& index) { return index.layers->failed(); }))
        recovery_required.store(true, std::memory_order_release);
}

void TableSecondaryIndexes::FlushLocked() {
    try {
        for (const auto& index : indexes) index.layers->Flush();
    } catch (const std::exception&) {
        NoteFailedLayersLocked();
        throw;
    }
}

std::unique_lock<StatementMutex> ChunkStore::LockSecondaryIndexMutation(TableSecondaryIndexes& indexes) {
#ifdef CHUNKDB_FAILPOINTS
    if (const auto* hook = indexes.before_admission_for_tests.load(std::memory_order_acquire)) (*hook)();
#endif
    std::unique_lock admission(indexes.staging);
    if (indexes.recovery_required.load(std::memory_order_acquire))
        throw SecondaryIndexRecoveryRequiredError();
    return admission;
}

bool ChunkStore::SecondaryIndexRecoveryRequired() const noexcept {
    return secondary_indexes_ && secondary_indexes_->recovery_required.load(std::memory_order_acquire);
}

void ChunkStore::RequireSecondaryIndexWrite(TableSecondaryIndexes& owner, std::size_t reserved_bytes) {
    std::lock_guard lock(owner.mutex);
    const auto budget = owner.staging_budget;
    std::size_t bytes = reserved_bytes;
    bool flush = bytes >= budget;
    for (const auto& index : owner.indexes) {
        if (index.layers->failed())
            throw SecondaryIndexRecoveryRequiredError();
        bytes += std::min(budget - bytes, index.layers->delta_bytes());
        flush = flush || bytes >= budget || index.layers->has_pending_run();
    }
    if (flush) owner.FlushLocked();
}

void ChunkStore::FlushSecondaryIndexes(ChunkStore& store) {
    if (store.secondary_indexes_) FlushKnownSecondaryIndexes(store);
}

void ChunkStore::FlushKnownSecondaryIndexes(ChunkStore& store) {
    auto& indexes = *store.secondary_indexes_;
    std::lock_guard lock(indexes.mutex);
    indexes.FlushLocked();
}

}  // namespace chunkdb
