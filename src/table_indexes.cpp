#include "table_indexes.hpp"

#include <algorithm>
#include <array>
#include <list>

#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "decimal.hpp"
#include "file_permissions.hpp"
#include "durability_io.hpp"
#include "chunkdb/logging.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "snapshot_generation.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <sys/resource.h>
#endif

namespace chunkdb {
namespace {

#ifdef CHUNKDB_FAILPOINTS
std::atomic<const IndexBuildTestHook*> index_build_hook{nullptr};
#endif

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

bool CheckIndexOwner(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id) {
    if (!DirectoryPresent(path.parent_path()) || !DirectoryPresent(path)) return false;
    const auto owner = path / kIndexOwnerFile;
    if (!std::filesystem::is_regular_file(std::filesystem::symlink_status(owner))) return false;
    SharedFileInput input(owner);
    const auto expected = IndexOwner(epoch, id);
    std::array<std::uint8_t, 28> bytes{};
    input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    return input && std::equal(bytes.begin(), bytes.end(), expected.begin(), expected.end()) &&
        input.peek() == std::char_traits<char>::eof() && !input.bad();
}

bool HasIndexOwner(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id) try {
    return CheckIndexOwner(path, epoch, id);
} catch (const std::runtime_error&) {
    // A path that cannot prove its ownership is left alone.
    return false;
}

std::filesystem::path NumericIndexSlot(const std::filesystem::path& root, std::uint32_t id) {
    return root / kIndexesDirectoryName / std::to_string(id);
}

std::filesystem::path PrivateIndexPath(const std::filesystem::path& path, const StoreId& epoch, std::string_view operation) {
    return path.parent_path() / (".chunkdb-index-" + StoreIdHex(epoch) + "-" + path.filename().string() + "-" +
        std::string(operation));
}

std::filesystem::path BuildWorkspace(const std::filesystem::path& slot, const StoreId& epoch) {
    return PrivateIndexPath(slot, epoch, "building");
}

class InvalidIndexLocation : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

std::vector<std::uint8_t> IndexLocation(const StoreId& epoch, std::uint32_t id, const StoreId& location) {
    std::vector<std::uint8_t> bytes{'C', 'K', 'X', 'L'};
    bytes.insert(bytes.end(), epoch.begin(), epoch.end());
    WriteLe32(bytes, id);
    bytes.insert(bytes.end(), location.begin(), location.end());
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

std::filesystem::path ReplacementIndexPath(const std::filesystem::path& slot, const StoreId& epoch, const StoreId& location) {
    return PrivateIndexPath(slot, epoch, "replacement-" + StoreIdHex(location));
}

std::filesystem::path ReadIndexLocation(const std::filesystem::path& slot, const StoreId& epoch, std::uint32_t id) {
    if (!DirectoryPresent(slot.parent_path())) return slot;
    const auto path = PrivateIndexPath(slot, epoch, "location");
    const auto status = std::filesystem::symlink_status(path);
    if (!std::filesystem::exists(status)) return slot;
    const auto invalid = [&] { return InvalidIndexLocation("invalid secondary index location: " + path.string()); };
    if (!std::filesystem::is_regular_file(status)) throw invalid();
    SharedFileInput input(path);
    std::array<std::uint8_t, 44> bytes{};
    input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (!input || input.peek() != std::char_traits<char>::eof() || input.bad()) throw invalid();
    StoreId location{};
    std::copy_n(bytes.begin() + 24U, location.size(), location.begin());
    const auto expected = IndexLocation(epoch, id, location);
    if (location == StoreId{} || !std::equal(bytes.begin(), bytes.end(), expected.begin(), expected.end()))
        throw invalid();
    return ReplacementIndexPath(slot, epoch, location);
}

std::filesystem::path PrepareIndexLocation(const std::filesystem::path& slot, const StoreId& epoch, std::uint32_t id) {
    const auto mapping = PrivateIndexPath(slot, epoch, "location");
    if (DirectoryPresent(slot.parent_path())) CleanupAtomicTmpArtifacts(mapping);
    std::filesystem::path path;
    try {
        path = ReadIndexLocation(slot, epoch, id);
    } catch (const InvalidIndexLocation&) {
        if (!std::filesystem::is_regular_file(std::filesystem::symlink_status(mapping))) throw;
        // The mapping is derived state. A fresh location avoids touching
        // either the directory it might have named or the numeric slot.
    }
    if (!path.empty() && (!std::filesystem::exists(std::filesystem::symlink_status(path)) || HasIndexOwner(path, epoch, id))) {
        // Complete a visible mapping replacement before using its target.
        if (path != slot) SyncDirectoryPath(slot.parent_path());
        return path;
    }
    const auto location = NewStoreId();
    path = ReplacementIndexPath(slot, epoch, location);
    if (std::filesystem::exists(std::filesystem::symlink_status(path)))
        throw std::runtime_error("secondary index replacement location already exists: " + path.string());
    // The mapping may name a missing directory on restart. Its owner and
    // runs are installed by the normal indexed-table open.
    AtomicWrite(mapping, IndexLocation(epoch, id, location), true, true);
    return path;
}

void RemoveIndexContents(const std::filesystem::path& path) {
    for (const auto& entry : std::filesystem::directory_iterator(path)) {
        if (entry.path().filename() != kIndexOwnerFile) std::filesystem::remove(entry.path());
    }
    SyncDirectoryPath(path);
    std::filesystem::remove(path / kIndexOwnerFile);
}

void FinishPrivateIndexRemoval(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id) {
    if (!DirectoryPresent(path.parent_path()) || !DirectoryPresent(path)) return;
    // A visible retirement rename may have survived a process exit before
    // its parent sync. Confirm the numeric slot is durably vacant first.
    SyncDirectoryPath(path.parent_path());
    if (HasIndexOwner(path, epoch, id)) RemoveIndexContents(path);
    // The owner may have been unlinked just before an interruption. An
    // unowned directory can only be removed if empty.
    if (std::filesystem::is_empty(path)) std::filesystem::remove(path);
}

void PrepareTableIndexDirectory(const std::filesystem::path& path, const std::filesystem::path& slot,
    const StoreId& epoch, std::uint32_t id) {
    const ScopedDurabilitySync derived(nullptr);
    EnsureDirectoryPathExists(path.parent_path(), true);
    (void)DirectoryPresent(path.parent_path());
    if (HasIndexOwner(path, epoch, id)) return;
    if (DirectoryPresent(path))
        throw std::runtime_error("secondary index directory has no matching table owner: " + path.string());
    const auto stage = PrivateIndexPath(slot, epoch, "creating");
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
    const auto indexes = root / kIndexesDirectoryName;
    if (!std::filesystem::is_directory(std::filesystem::symlink_status(indexes))) return;
#ifdef _WIN32
    const auto attributes = GetFileAttributesW(indexes.c_str());
    if (attributes != INVALID_FILE_ATTRIBUTES && (attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U) return;
#endif
    for (std::uint32_t id = 1U; id <= kMaxTableIndexes; ++id) {
        const auto slot = NumericIndexSlot(root, id);
        try {
            RemoveTableIndexBuildWorkspace(root, manifest.store_id, id);
        } catch (const std::runtime_error& error) {
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "cannot retire an unpublished index workspace",
                {{"table_dir", root.string()}, {"error", error.what()}});
        }
        FinishPrivateIndexRemoval(PrivateIndexPath(slot, manifest.store_id, "removing"), manifest.store_id, id);
        if (std::any_of(manifest.indexes.begin(), manifest.indexes.end(),
                [id](const TableIndexDefinition& index) { return index.id == id; })) continue;
        const auto stage = PrivateIndexPath(slot, manifest.store_id, "creating");
        if (DirectoryPresent(stage) && !HasIndexOwner(stage, manifest.store_id, id))
            CleanupAtomicTmpArtifacts(stage / kIndexOwnerFile);
        FinishPrivateIndexRemoval(stage, manifest.store_id, id);
        std::filesystem::path path;
        try {
            path = ReadIndexLocation(slot, manifest.store_id, id);
        } catch (const InvalidIndexLocation&) {
            continue;
        }
        if (!HasIndexOwner(path, manifest.store_id, id)) continue;
        // A previous process can exit after replacing the table manifest but
        // before syncing its directory. Confirm the visible removal first.
        SyncDirectoryPath(root);
        RemoveOwnedTableIndex(root, manifest.store_id, id);
    }
}

}  // namespace

IndexIdentity TableIndexIdentity(const StoreManifest& manifest, const TableIndexDefinition& definition) {
    return {.epoch = manifest.store_id, .dims = manifest.geometry.dims,
        .index_id = definition.id, .column_id = definition.column_id, .prefix = definition.prefix,
        .schema_version = manifest.schema.version};
}

std::filesystem::path TableIndexDirectory(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id) {
    return ReadIndexLocation(NumericIndexSlot(root, id), epoch, id);
}

bool OwnsTableIndexDirectory(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id) {
    return HasIndexOwner(path, epoch, id);
}

bool OwnsTableIndexDirectory(const std::filesystem::path& path, const StoreId& epoch) {
    const auto name = path.filename().string();
    const std::string prefix = ".chunkdb-index-" + StoreIdHex(epoch) + "-";
    std::string_view slot = name;
    if (slot.starts_with(prefix)) {
        slot.remove_prefix(prefix.size());
        const auto suffix_at = slot.find("-replacement-");
        if (suffix_at == std::string_view::npos) return false;
        const auto location = slot.substr(suffix_at + std::string_view("-replacement-").size());
        if (location.size() != 32U || !std::all_of(location.begin(), location.end(), [](char c) {
                return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
            })) return false;
        slot = slot.substr(0U, suffix_at);
    }
    const auto id = ParseDecimal<std::uint32_t>(slot);
    return id && *id > 0U && *id <= kMaxTableIndexes && slot == std::to_string(*id) &&
        HasIndexOwner(path, epoch, *id);
}

bool TableIndexSlotAvailable(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id) {
    try {
        const auto slot = NumericIndexSlot(root, id);
        const auto workspace = BuildWorkspace(slot, epoch);
        if (std::filesystem::exists(std::filesystem::symlink_status(workspace)) &&
            !HasIndexOwner(workspace, epoch, id)) return false;
        if (std::filesystem::exists(std::filesystem::symlink_status(PrivateIndexPath(slot, epoch, "building-retired"))))
            return false;
        const auto path = TableIndexDirectory(root, epoch, id);
        return !std::filesystem::exists(std::filesystem::symlink_status(path)) || HasIndexOwner(path, epoch, id);
    } catch (const InvalidIndexLocation&) {
        return false;
    }
}

void RemoveOwnedTableIndex(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id) {
    const auto slot = NumericIndexSlot(root, id);
    const auto path = ReadIndexLocation(slot, epoch, id);
    if (!HasIndexOwner(path, epoch, id)) return;
    const auto retired = PrivateIndexPath(slot, epoch, "removing");
    FinishPrivateIndexRemoval(retired, epoch, id);
    if (const auto error = MoveDirectoryNoReplace(path, retired); error)
        throw std::system_error(error, "failed to retire secondary index directory " + path.string());
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_INDEX_DIRECTORY_BEFORE_RETIRE_SYNC_ONCE")) ExitAbruptly(86);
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
        const auto path = TableIndexDirectory(root, manifest.store_id, definition.id);
        if (!HasIndexOwner(path, manifest.store_id, definition.id)) continue;
        std::filesystem::remove(SecondaryIndex::ManifestPath(path));
        SyncDirectoryPath(path);
    }
}

void ChunkStore::InitializeSecondaryIndexes(const StoreManifest& manifest) try {
    if (!manifest.indexes.empty())
        index_definitions_ = std::make_shared<const std::vector<TableIndexDefinition>>(manifest.indexes);
    if (access_mode_ == AccessMode::kReadOnly) {
        if (!manifest.indexes.empty()) read_only_secondary_indexes_ = std::make_unique<ReadOnlySecondaryIndexes>();
        return;
    }
    if (allow_multiple_processes_) return;
    if (!manifest.indexes.empty()) SyncDirectoryPath(data_dir_);
    RemoveUnlistedIndexes(data_dir_, manifest);
    if (manifest.indexes.empty()) return;
    auto indexes = std::make_unique<TableSecondaryIndexes>(secondary_index_recovery_required_);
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
        const auto column = RequireIndexColumn(manifest.schema, definition);
        const auto slot = NumericIndexSlot(data_dir_, definition.id);
        const auto path = PrepareIndexLocation(slot, manifest.store_id, definition.id);
        PrepareTableIndexDirectory(path, slot, manifest.store_id, definition.id);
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
        indexes->indexes.push_back({.column = column, .id = definition.id, .prefix = definition.prefix,
            .layers = std::move(index)});
    }
    secondary_indexes_ = std::move(indexes);
} catch (const std::runtime_error& error) {
    if (manifest.indexes.empty()) throw;
    throw IndexRecoveryError(error.what());
}

bool IndexFileResourceExhausted(const std::error_code& code) {
#ifdef _WIN32
    if (code.category() == std::system_category() &&
        (code.value() == ERROR_TOO_MANY_OPEN_FILES || code.value() == ERROR_NOT_ENOUGH_MEMORY ||
            code.value() == ERROR_OUTOFMEMORY || code.value() == ERROR_NO_SYSTEM_RESOURCES))
        return true;
#endif
    return code == std::errc::too_many_files_open || code == std::errc::too_many_files_open_in_system ||
        code == std::errc::not_enough_memory || code == std::errc::no_buffer_space ||
        code == std::errc::resource_unavailable_try_again;
}

std::size_t ReadOnlyIndexHandleLimit() noexcept {
    constexpr std::size_t max_handles = 16U;
#ifndef _WIN32
    struct rlimit limit {};
    if (getrlimit(RLIMIT_NOFILE, &limit) == 0 && limit.rlim_cur != RLIM_INFINITY) {
        if (limit.rlim_cur < kWalOpenStreamsFdReserve + max_handles) {
            const auto soft = static_cast<std::size_t>(limit.rlim_cur);
            return soft - std::min(soft, kWalOpenStreamsFdReserve);
        }
    }
#endif
    return max_handles;
}

struct ReadOnlyIndexBudget {
    ServerByteBudget bytes{64U * 1024U * 1024U};
    ServerByteBudget handles{ReadOnlyIndexHandleLimit()};
};

struct ReadOnlyIndexCharge {
    explicit ReadOnlyIndexCharge(std::shared_ptr<ReadOnlyIndexBudget> shared_budget) : budget(std::move(shared_budget)) {}
    ReadOnlyIndexCharge(const ReadOnlyIndexCharge&) = delete;
    ReadOnlyIndexCharge& operator=(const ReadOnlyIndexCharge&) = delete;
    ~ReadOnlyIndexCharge() {
        budget->bytes.Release(bytes);
        budget->handles.Release(handles);
    }
    const std::shared_ptr<ReadOnlyIndexBudget> budget{};
    std::size_t bytes = 0U;
    std::size_t handles = 0U;
};

namespace {

// Includes stream buffers and bounded run-validation scratch. Charge map
// nodes in batches before allocating each batch, including allocator overhead.
constexpr std::size_t kReadOnlyIndexLoadBytes = 256U * 1024U;
constexpr std::size_t kReadOnlyIndexCoverBytes = 128U;
constexpr std::size_t kReadOnlyIndexCoverBatch = 256U;

class ReadOnlyIndexCache {
  public:
    [[nodiscard]] static ReadOnlyIndexCache& Get() {
        static ReadOnlyIndexCache cache;
        return cache;
    }

    void Reserve(ReadOnlyIndexCharge& charge, std::size_t bytes, std::size_t handles) {
        const auto exhausted = [] {
            return IndexLookupBusyError("read-only index cache resources are exhausted", "index_resource");
        };
        if (bytes > budget->bytes.limit() - charge.bytes || handles > budget->handles.limit() - charge.handles)
            throw exhausted();
        const std::lock_guard lock(mutex_);
        const auto reserve = [&] {
            if (!budget->bytes.TryReserve(bytes)) return false;
            if (budget->handles.TryReserve(handles)) return true;
            budget->bytes.Release(bytes);
            return false;
        };
        while (!reserve()) {
            const auto idle = std::find_if(entries_.begin(), entries_.end(),
                [](const auto& owner) { return owner.use_count() == 1; });
            if (idle == entries_.end()) throw exhausted();
            entries_.erase(idle);
        }
        charge.bytes += bytes;
        charge.handles += handles;
    }

    void Remember(const std::shared_ptr<TableSecondaryIndexes>& owner) {
        const std::lock_guard lock(mutex_);
        const auto at = std::find(entries_.begin(), entries_.end(), owner);
        if (at == entries_.end()) entries_.push_back(owner);
        else entries_.splice(entries_.end(), entries_, at);
    }

    void Retire(ReadOnlySecondaryIndexes::Slot& slot) {
        if (const auto owner = slot.owner.lock()) {
            const std::lock_guard lock(mutex_);
            const auto at = std::find(entries_.begin(), entries_.end(), owner);
            if (at != entries_.end()) entries_.erase(at);
        }
        slot = {};
    }

    const std::shared_ptr<ReadOnlyIndexBudget> budget = std::make_shared<ReadOnlyIndexBudget>();
  private:
    std::mutex mutex_;
    std::list<std::shared_ptr<TableSecondaryIndexes>> entries_;
};

}  // namespace

ReadOnlySecondaryIndexes::~ReadOnlySecondaryIndexes() {
    for (auto& slot : slots)
        if (!slot.owner.expired()) ReadOnlyIndexCache::Get().Retire(slot);
}

void ChunkStore::ValidateReadOnlyIndex(const ReadOnlyIndexLookup& lookup) const {
    const auto generation = StableSnapshotGeneration(snapshot_generation_path_, snapshot_generation_record_seen_);
    if (!generation || *generation != lookup.generation)
        throw IndexLookupBusyError("the table changed during the read-only index lookup; retry the page", "index_changed");
    if (lookup.owner && lookup.owner->read_only_failed.load(std::memory_order_acquire))
        throw IndexLookupBusyError("the read-only index changed during the lookup; retry the page", "index_changed");
}

ReadOnlyIndexLookup ChunkStore::OpenReadOnlyIndex(std::uint32_t id) {
    if (!read_only_secondary_indexes_) return {};
    const std::lock_guard refresh(read_only_secondary_indexes_->mutex);
    CheckStatementCancellation();
    const auto generation = StableSnapshotGeneration(snapshot_generation_path_, snapshot_generation_record_seen_);
    if (!generation)
        throw IndexLookupBusyError("the table is publishing changes; retry the page", "index_changed");
    ReadOnlyIndexLookup lookup{.generation = *generation};
    auto& cache = ReadOnlyIndexCache::Get();
    auto& slot = read_only_secondary_indexes_->slots.at(id - 1U);
    const auto unavailable = [&] {
        cache.Retire(slot);
        return ReadOnlyIndexLookup{};
    };
    ReadOnlyIndexCharge probe(cache.budget);
    cache.Reserve(probe, 0U, 1U);
    const auto table = ReadStoreManifest(data_dir_);
    if (!table || table->store_id != store_id_ || table->schema.version != geometry_.layout().schema().version) {
        for (auto& cached_slot : read_only_secondary_indexes_->slots) cache.Retire(cached_slot);
        return {};
    }
    for (const auto& opened : *index_definitions_) {
        if (std::find(table->indexes.begin(), table->indexes.end(), opened) == table->indexes.end())
            cache.Retire(read_only_secondary_indexes_->slots.at(opened.id - 1U));
    }
    const auto definition = std::ranges::find(table->indexes, id, &TableIndexDefinition::id);
    if (definition == table->indexes.end() ||
        std::find(index_definitions_->begin(), index_definitions_->end(), *definition) == index_definitions_->end())
        return {};

    IndexManifest manifest;
    bool same = false;
    try {
        const auto path = TableIndexDirectory(data_dir_, store_id_, id);
        if (!CheckIndexOwner(path, store_id_, id)) return unavailable();
        manifest = ReadIndexManifest(path);
        auto cached = slot.owner.lock();
        same = cached && !cached->read_only_failed.load(std::memory_order_acquire) && slot.manifest == manifest &&
            cached->indexes.front().layers->directory() == path && cached->indexes.front().layers->PersistedRunsStillNamed();
        if (same) {
            lookup.owner = std::move(cached);
        } else {
            cache.Retire(slot);
            cached.reset();
            auto charge = std::make_shared<ReadOnlyIndexCharge>(cache.budget);
            cache.Reserve(*charge, kReadOnlyIndexLoadBytes, manifest.runs.size());
            const auto column = RequireIndexColumn(table->schema, *definition);
            auto layers = std::make_unique<SecondaryIndex>(path, geometry_.layout(), column,
                TableIndexIdentity(*table, *definition), true);
            std::size_t reserved = 0U;
            layers->OpenPersisted(manifest, [&] {
                if (reserved == 0U) {
                    cache.Reserve(*charge, kReadOnlyIndexCoverBytes * kReadOnlyIndexCoverBatch, 0U);
                    reserved = kReadOnlyIndexCoverBatch;
                }
                --reserved;
            });
            if (!layers->PersistedRunsStillNamed()) return unavailable();
            lookup.owner = std::make_shared<TableSecondaryIndexes>(secondary_index_recovery_required_);
            lookup.owner->read_only_charge = std::move(charge);
            lookup.owner->indexes.push_back({.column = column, .id = id, .prefix = definition->prefix,
                .layers = std::move(layers)});
        }
    } catch (const StatementStoppedError&) {
        throw;
    } catch (const IndexLookupBusyError&) {
        throw;
    } catch (const std::system_error& error) {
        if (IndexFileResourceExhausted(error.code()))
            throw IndexLookupBusyError("index file resources are temporarily exhausted", "index_resource");
        ValidateReadOnlyIndex(lookup);
        return unavailable();
    } catch (const std::runtime_error&) {
        ValidateReadOnlyIndex(lookup);
        return unavailable();
    }
    if (same && slot.generation == *generation) {
        ValidateReadOnlyIndex(lookup);
        cache.Remember(lookup.owner);
        return lookup;
    }

    std::shared_ptr<ChunkCoordinateIndex> coordinates;
    SnapshotCoordinateChanges changes;
    try {
        coordinates = CoordinateIndexForScan();
        changes = ReadSnapshotCoordinateChanges(data_dir_, *generation,
            same && slot.generation.first == generation->first ? slot.changes_cursor : std::nullopt);
    } catch (const StatementStoppedError&) {
        throw;
    } catch (const std::runtime_error&) {
        CheckStatementCancellation();
        ValidateReadOnlyIndex(lookup);
        throw;
    }
    const auto& layers = *lookup.owner->indexes.front().layers;
    const auto covered = [&](const ChunkCoord& coord, std::uint64_t revision) {
        std::uint64_t producing = 0U;
        return revision == 0U || (layers.Covered(coord, &producing) && producing == revision);
    };
    bool complete = true;
    if (same && changes.complete) {
        for (const auto& coord : changes.coordinates) {
            CheckStatementCancellation();
            if (!(complete = covered(coord, coordinates->CurrentRevision(coord)))) break;
        }
    } else {
        bool have_cursor = false;
        ChunkCoord cursor{};
        for (;;) {
            CheckStatementCancellation();
            const auto page = coordinates->CurrentIdentities(have_cursor, cursor);
            if (page.empty()) break;
            complete = std::all_of(page.begin(), page.end(), [&](const auto& chunk) {
                return covered(chunk.coord, chunk.revision);
            });
            if (!complete) break;
            cursor = page.back().coord;
            have_cursor = true;
        }
    }
    ValidateReadOnlyIndex(lookup);
    if (!complete) {
        if (!same) return unavailable();
        return {};
    }
    cache.Remember(lookup.owner);
    slot.manifest = std::move(manifest);
    slot.owner = lookup.owner;
    slot.generation = lookup.generation;
    slot.changes_cursor = changes.cursor;
    return lookup;
}

TableSecondaryIndexes::Index PrepareTableIndexBuild(
    const std::filesystem::path& root, const StoreManifest& manifest, const ChunkLayout& layout, const TableIndexBuild& build) {
    const auto& definition = build.definition;
    const auto column = RequireIndexColumn(manifest.schema, definition);
    const auto slot = NumericIndexSlot(root, definition.id);
    const auto path = ReadIndexLocation(slot, manifest.store_id, definition.id);
    RemoveTableIndexBuildWorkspace(root, manifest.store_id, definition.id);
    RemoveOwnedTableIndex(root, manifest.store_id, definition.id);
    PrepareTableIndexDirectory(path, slot, manifest.store_id, definition.id);
    auto layers = std::make_unique<SecondaryIndex>(path, layout, column,
        TableIndexIdentity(manifest, definition), false, kTableIndexStageBytes);
    return {.column = column, .id = definition.id, .prefix = definition.prefix,
        .layers = std::move(layers), .build_stop = build.stop,
        .captured = CaptureCharge(build.capture_budget), .reached = build.reached};
}

void RemoveTableIndexBuildWorkspace(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id) {
    const auto slot = NumericIndexSlot(root, id);
    const auto workspace = BuildWorkspace(slot, epoch);
    const auto retired = PrivateIndexPath(slot, epoch, "building-retired");
    FinishPrivateIndexRemoval(retired, epoch, id);
    if (!HasIndexOwner(workspace, epoch, id)) return;
    if (const auto error = MoveDirectoryNoReplace(workspace, retired); error)
        throw std::system_error(error, "failed to retire secondary index workspace " + workspace.string());
    FinishPrivateIndexRemoval(retired, epoch, id);
}

#ifdef CHUNKDB_FAILPOINTS
void SetIndexBuildHookForTests(const IndexBuildTestHook* hook) noexcept {
    index_build_hook.store(hook, std::memory_order_release);
}
void RunIndexBuildHookForTests(IndexBuildTestPoint point, std::stop_token stopped) {
    if (const auto* hook = index_build_hook.load(std::memory_order_acquire)) (*hook)(point, stopped);
}
#endif

TableIndexBuild::State TableIndexBuild::state() const {
    const std::lock_guard lock(mutex);
    if (failure || stop.stop_requested() || store_owner.expired()) return State::kFailed;
    return scanned ? State::kReady : State::kScanning;
}

bool TableIndexBuild::Outgrown() const {
    const std::lock_guard lock(mutex);
    if (!scanned || dropped.load()) return false;
    const auto limit = reached->load();
    // One that reached its own limit during its own scan would do so again.
    return limit == CaptureLimit::kStatement || (limit == CaptureLimit::kTable && !failure);
}

void TableIndexBuild::EndScan(SecondaryIndex::BuildBase scanned_base, std::exception_ptr scan_failure) {
    {
        const std::lock_guard lock(mutex);
        base = std::move(scanned_base);
        failure = std::move(scan_failure);
        scanned = true;
    }
    completed.notify_all();
}

bool TableIndexBuild::AwaitScan(std::stop_token stopped) {
    std::unique_lock lock(mutex);
    return completed.wait(lock, std::move(stopped), [&] { return scanned; });
}

SecondaryIndex::BuildBase TableIndexBuild::Scan(ChunkStore& store, const std::optional<ChunkCoord>& last,
    const std::filesystem::path& directory, std::uint64_t generation) {
    const auto cancelled = [&] {
        CheckStatementCancellation();
        if (stop.stop_requested()) throw std::runtime_error("secondary index build cancelled");
    };
    cancelled();
    const auto& layout = store.geometry_.layout();
    const auto epoch = store.store_id_;
    const auto column = RequireIndexColumn(layout.schema(), definition);
    const auto slot = NumericIndexSlot(store.data_dir_, definition.id);
    const auto scratch = BuildWorkspace(slot, epoch);
    PrepareTableIndexDirectory(scratch, slot, epoch, definition.id);
    SecondaryIndex index(scratch, layout, column,
        {.epoch = epoch, .dims = store.geometry_.dims(), .index_id = definition.id,
         .column_id = definition.column_id, .prefix = definition.prefix, .schema_version = layout.schema().version},
        false, kTableIndexStageBytes, cancelled);
    std::uint64_t done = 0U;
    const auto progress = [&] {
        chunks_done.store(done, std::memory_order_relaxed);
        ReportStatementProgress({.chunks_done = done,
            .chunks_total = std::max(done, chunks_total.load(std::memory_order_relaxed))});
    };
    progress();
    IndexChunkSource source{
        .for_each = [&](const auto& visit) {
            if (!last) return;
            std::optional<ChunkCoord> cursor;
            for (;;) {
                cancelled();
                const auto page = store.coordinate_index_->IndexBuildPage(cursor, *last);
                if (page.empty()) break;
                for (const auto& item : page) {
                    if (item.revision == 0U) continue;
                    visit(item.coord, item.revision, item.populated);
                    if (item.populated) {
                        ++done;
                        progress();
#ifdef CHUNKDB_FAILPOINTS
                        RunIndexBuildHookForTests(IndexBuildTestPoint::kAfterChunk, stop.get_token());
#endif
                    }
                }
                cursor = page.back().coord;
            }
        },
        .read = [&](const ChunkCoord& coord) {
            auto chunk = store.GetOrLoadRegularChunk(coord, cancelled, std::nullopt, stop.get_token());
            if (!chunk->mutex.lock_shared(stop.get_token())) {
                cancelled();
                throw std::logic_error("online index chunk lock was not acquired");
            }
            const std::shared_lock lock(chunk->mutex, std::adopt_lock);
            cancelled();
            ChunkState state{.version = chunk->version, .presence_bitmap = chunk->presence_bitmap};
            if (definition.prefix == 0U) state.payload = chunk->payload;
            else state.vars = chunk->vars;
            return state;
        },
        .retain_empty_revisions = true,
    };
    index.Rebuild(source);
#ifdef CHUNKDB_FAILPOINTS
    RunIndexBuildHookForTests(IndexBuildTestPoint::kAfterScan, stop.get_token());
#endif
    cancelled();
    auto base = index.ExportBuildBase(directory, generation);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_AFTER_BASE_ONCE");
    RemoveTableIndexBuildWorkspace(store.data_dir_, epoch, definition.id);
    return base;
}

void TableSecondaryIndexes::NoteFailedLayersLocked() noexcept {
    for (auto& index : indexes) {
        if (!index.layers->failed()) continue;
        if (index.build_stop) index.build_stop->request_stop();
        else recovery_required.store(true, std::memory_order_release);
    }
}

void TableSecondaryIndexes::FlushLocked(ChunkStore& store, bool include_capture) {
    for (auto& index : indexes) {
        if (!index.build_stop) {
            try {
                index.layers->Flush(kNoOpenSnapshot, &store);
            } catch (const std::exception&) {
                NoteFailedLayersLocked();
                throw;
            }
            continue;
        }
        if (!include_capture || index.build_stop->stop_requested() || index.layers->delta_chunks() == 0U) continue;
        // A full capture merges its own runs, which leaves a slot for the
        // scanner's base. Its budget bounds that merge. Nothing needs a private
        // build, so its files never fail a checkpoint of the table.
        try {
            index.layers->Flush(kNoOpenSnapshot, nullptr);
        } catch (const std::exception& error) {
            index.build_stop->request_stop();
            LogMessage(LogLevel::kWarn, LogComponent::kStore, "an index build ended, because its captured writes could not be stored",
                {{"table_dir", store.data_dir().string()}, {"index_id", std::to_string(index.id)}, {"error", error.what()}});
        }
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
    return secondary_index_recovery_required_.load(std::memory_order_acquire);
}

void ChunkStore::RequireSecondaryIndexWrite(TableSecondaryIndexes& owner, std::size_t reserved_bytes) {
    std::lock_guard lock(owner.mutex);
    const auto budget = owner.staging_budget;
    std::size_t bytes = reserved_bytes;
    bool flush = bytes >= budget;
    for (const auto& index : owner.indexes) {
        if (index.build_stop) continue;
        if (index.layers->failed())
            throw SecondaryIndexRecoveryRequiredError();
        bytes += std::min(budget - bytes, index.layers->delta_bytes());
        flush = flush || bytes >= budget || index.layers->has_pending_run();
    }
    if (flush) owner.FlushLocked(*this, /*include_capture=*/false);
}

void ChunkStore::FlushSecondaryIndexes(ChunkStore& store) {
    if (store.secondary_indexes_) FlushKnownSecondaryIndexes(store);
}

void ChunkStore::FlushKnownSecondaryIndexes(ChunkStore& store) {
    auto& indexes = *store.secondary_indexes_;
    std::lock_guard lock(indexes.mutex);
    indexes.FlushLocked(store);
}

}  // namespace chunkdb
