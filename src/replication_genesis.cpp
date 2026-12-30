#include "replication_genesis.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "backup.hpp"
#include "checkpoint.hpp"
#include "chunk_check.hpp"
#include "commit_owner_bootstrap.hpp"
#include "feed_slot_records.hpp"
#include "feed_slots.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"
#include "replication_snapshot.hpp"
#include "replication_tree.hpp"
#include "shared_durability_log.hpp"
#include "shared_file_input.hpp"
#include "snapshot_generation.hpp"
#include "store_manifest.hpp"
#include "txn_history.hpp"
#include "wal_archive.hpp"
#include "wal_replay.hpp"

namespace chunkdb {
namespace {

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'G', 'I'};
constexpr std::size_t kHeaderBytes = 40U;
constexpr std::size_t kFloorBytes = 8U;  // Version 2 only.
constexpr std::size_t kArtifactBytes = 41U;  // Type, length and SHA-256.
constexpr std::size_t kWriteBufferBytes = 65536U;
// SHA-256 represents its message length in a 64-bit bit count.
constexpr auto kMaxInventoryBytes = std::numeric_limits<std::uint64_t>::max() / 8U;

[[noreturn]] void BadCut(std::string_view reason, const std::filesystem::path& path) {
    throw std::runtime_error("replication genesis inventory: " + std::string(reason) + ": " + path.string());
}

bool Excluded(const std::filesystem::path& relative) {
    const auto leaf = relative.filename().string();
    if (leaf == ".chunkdb.lock") return true;
    if (!relative.parent_path().empty())
        return leaf == "chunkdb.snapshot.live" || leaf == "chunkdb.snapshot.changes";
    return leaf == kDataDirManifestFileName || leaf == kReplicationGenesisFileName || leaf == kReplicationApplyName ||
        leaf == kReplicationInstallName || leaf.starts_with("chunkdb.replication.install.tmp.") ||
        leaf == kReplicationDirectoryLogName || leaf == kReplicationInventoryName || leaf == kReplicationAppliedName ||
        leaf.starts_with("chunkdb.replication.applied.tmp.") ||
        leaf.starts_with("chunkdb.replication.log.tmp.") || leaf.starts_with("chunkdb.replication.inventory.tmp.") ||
        leaf.starts_with("chunkdb.manifest.tmp.") || leaf.starts_with("chunkdb.feature.pending.tmp.") ||
        leaf.starts_with("chunkdb.replication.pending.tmp.") || leaf.starts_with("chunkdb.replication.apply.tmp.") ||
        leaf.starts_with("chunkdb.replication.apply.users.tmp.") || leaf.starts_with("chunkdb.replication.apply.catalog.tmp.");
}

struct CutName {
    std::string name;
    bool directory = false;
    bool deferred = false;
    bool archive = false;
    bool intent = false;
};

// With `native`, refuses tables that still have to be converted from the shared
// log.
std::vector<CutName> CutNames(const std::filesystem::path& root, bool native = true) {
    std::vector<CutName> entries;
    for (auto it = std::filesystem::recursive_directory_iterator(root);
            it != std::filesystem::recursive_directory_iterator(); ++it) {
        const auto relative = it->path().lexically_relative(root);
        // Other entries of a volume root, such as lost+found, are not part of the
        // group. They can be unreadable, and they change on their own.
        if (relative.parent_path().empty() && !IsDataDirEntryName(relative.string())) {
            it.disable_recursion_pending();
            continue;
        }
        const auto type = it->symlink_status().type();
        if (native && relative.parent_path().parent_path() == "tables") {
            if (relative.filename() == kNativeWalConversionFileName)
                BadCut("native WAL conversion is pending; rerun with --convert-shared-durability-log", it->path());
            if (relative.filename() == kSharedDurabilityDirectory)
                BadCut("managed replication requires native WAL tables without shared_durability_log; use --convert-shared-durability-log", it->path());
        }
        if (Excluded(relative)) {
            it.disable_recursion_pending();
            continue;
        }
        const bool directory = type == std::filesystem::file_type::directory;
        if (!directory && type != std::filesystem::file_type::regular)
            BadCut("expected a plain file or directory", it->path());
        RequirePlainPath(it->path(), directory);
        entries.push_back({relative.generic_string(), directory});
    }
    std::ranges::sort(entries, {}, &CutName::name);
    return entries;
}

// Live chunk images and WALs are checked at load, and a feed archive by the
// reader that replays it. Durable indexes are checked at open.
bool DeferredPayload(const std::filesystem::path& relative) {
    const auto extension = relative.extension();
    if (extension != ".wal" && extension != ".chk") return false;
    const auto large = relative.parent_path();
    const auto table = large.parent_path();
    if (table.parent_path() != "tables" || !IsValidTableName(table.filename().string())) return false;
    const auto leaf = relative.stem().string();
    const auto parent = large.filename().string();
    ChunkCoord coord;
    LargeChunkCoord large_coord;
    return (ParseChunkFileStem(leaf, 2U, &coord) && ParseLargeChunkName(parent, 2U, &large_coord)) ||
        (ParseChunkFileStem(leaf, 3U, &coord) && ParseLargeChunkName(parent, 3U, &large_coord));
}

bool ArchivedPayload(const std::filesystem::path& relative) {
    const auto archive = relative.parent_path();
    const auto table = archive.parent_path();
    return archive.filename() == kFeedArchiveDirName && table.parent_path() == "tables" &&
        IsValidTableName(table.filename().string());
}

bool IntentArtifact(const std::filesystem::path& relative) {
    const auto directory = relative.parent_path();
    return directory.filename() == kConditionalIntentDirName && directory.parent_path().parent_path() == "tables";
}

std::vector<std::uint8_t> GenesisManifest(const DataDirManifest& manifest) {
    return SerializeDataDirManifest(StandaloneManifest(manifest));
}

void HashNumber(crypto::Sha256& hash, std::uint64_t value) {
    std::array<std::uint8_t, 8> bytes{};
    for (auto& byte : bytes) {
        byte = static_cast<std::uint8_t>(value);
        value >>= 8U;
    }
    hash.Update(bytes);
}

crypto::Sha256Digest HashFile(SharedFileHandle& input, const std::filesystem::path& path, std::uint64_t left,
    crypto::Sha256* genesis = nullptr) {
    crypto::Sha256 hash;
    std::array<std::uint8_t, 65536> buffer{};
    while (left != 0U) {
        const auto got = input.Read(std::span(buffer).first(static_cast<std::size_t>(
            std::min<std::uint64_t>(left, buffer.size()))));
        if (got == 0U) BadCut("file shortened during verification", path);
        const auto bytes = std::span(buffer).first(got);
        hash.Update(bytes);
        if (genesis) genesis->Update(bytes);
        left -= got;
    }
    if (input.Read(std::span(buffer).first(1U)) != 0U) BadCut("file grew during verification", path);
    return hash.Finish();
}

struct InventoryRecord {
    std::string name{};
    std::vector<std::uint8_t> encoded{};
    std::uint64_t size = 0;
    std::uint64_t position = 0;
};

// The checked header and raw records of an inventory, read in order.
class InventoryInput {
  public:
    explicit InventoryInput(const std::filesystem::path& path)
        : path_(path), input_(path), size_(input_.Size()), left_(size_) {
        if (size_ > kMaxInventoryBytes) BadCut("record exceeds SHA-256 length limit", path_);
        header_ = Take(kHeaderBytes);
        const auto version = ReadLe16(header_, 4U);
        if (!std::ranges::equal(kMagic, std::span(header_).first(4U)) || (version != 1U && version != 2U) ||
            ReadLe16(header_, 6U) != 0U)
            BadCut("invalid record header", path_);
        if (version == 1U) return;
        version_floor_ = ReadLe64(Take(kFloorBytes), 0U);
        if (version_floor_ == 0U) BadCut("version floor is zero", path_);
    }

    [[nodiscard]] std::vector<std::uint8_t> Take(std::size_t count) {
        if (count > left_) BadCut("truncated record", path_);
        std::vector<std::uint8_t> bytes(count);
        if (input_.ReadSome(bytes) != count) BadCut("truncated record", path_);
        left_ -= count;
        hash_.Update(bytes);
        return bytes;
    }

    // The end of the file also requires the expected digest.
    [[nodiscard]] std::optional<InventoryRecord> Next(const crypto::Sha256Digest& expected) {
        if (left_ == 0U) {
            if (hash_.Finish() != expected) BadCut("inventory digest differs from the directory log", path_);
            return std::nullopt;
        }
        InventoryRecord record{.position = size_ - left_};
        record.encoded = Take(4U);
        const auto length = ReadLe32(record.encoded, 0U);
        if (length == 0U || length > 65536U) BadCut("invalid inventory name length", path_);
        const auto name = Take(length);
        const auto artifact = Take(kArtifactBytes);
        record.name.assign(name.begin(), name.end());
        record.size = ReadLe64(artifact, 1U);
        record.encoded.insert(record.encoded.end(), name.begin(), name.end());
        record.encoded.insert(record.encoded.end(), artifact.begin(), artifact.end());
        return record;
    }

    [[nodiscard]] std::span<const std::uint8_t> manifest_digest() const { return std::span(header_).subspan(8U, 32U); }
    [[nodiscard]] std::uint64_t version_floor() const noexcept { return version_floor_; }

  private:
    const std::filesystem::path path_;
    SharedFileInput input_;
    std::uint64_t size_ = 0;
    std::uint64_t left_ = 0;
    std::uint64_t version_floor_ = 0;
    std::vector<std::uint8_t> header_{};
    crypto::Sha256 hash_;
};

using InventoryEntrySink = std::function<void(std::string_view, bool, std::uint64_t, const crypto::Sha256Digest&)>;

crypto::Sha256Digest HashGenesis(const std::filesystem::path& root, std::span<const std::uint8_t> envelope,
    bool sync, const InventoryEntrySink& sink = {}) {
    crypto::Sha256 hash;
    hash.Update("chunkdb replication genesis v1");
    HashNumber(hash, envelope.size());
    hash.Update(envelope);
    const auto names = CutNames(root);
    HashNumber(hash, names.size());
    for (const auto& entry : names) {
        HashNumber(hash, entry.name.size());
        hash.Update(entry.name);
        hash.Update(entry.directory ? "D" : "F");
        std::uint64_t size = 0U;
        crypto::Sha256Digest digest{};
        if (!entry.directory) {
            const auto path = root / entry.name;
            if (sync) SyncFilePath(path);
            SharedFileHandle input(path, true);
            size = input.Size();
            HashNumber(hash, size);
            digest = HashFile(input, path, size, &hash);
        }
        if (sink) sink(entry.name, entry.directory, size, digest);
    }
    if (sync) {
        for (auto it = names.rbegin(); it != names.rend(); ++it)
            if (it->directory) SyncDirectoryPath(root / it->name);
        SyncDirectoryPath(root);
    }
    return hash.Finish();
}

void ConvertFeedArchive(const std::filesystem::path& table, const Geometry& geometry, const StoreManifest& manifest) {
    const auto directory = table / kFeedArchiveDirName;
    if (std::filesystem::symlink_status(directory).type() == std::filesystem::file_type::not_found) return;
    RequirePlainPath(directory, true);
    std::vector<std::filesystem::path> archives;
    for (const auto& file : std::filesystem::directory_iterator(directory))
        if (file.path().extension() == ".wal") archives.push_back(file.path());
    for (const auto& path : archives) {
        RequirePlainPath(path);
        const auto name = ParseFeedArchiveWalName(path.filename().string(), geometry.dims());
        if (!name) BadCut("invalid feed archive WAL name", path);
        const auto [coord, first, last] = *name;
        (void)CleanupAtomicTmpArtifacts(path, /*exclusively_owned=*/true);
        const ChunkFileContext context{geometry.dims(), manifest.store_id, coord, manifest.features};
        std::vector<WalFrameBoundary> boundaries;
        bool marked_frame = false;
        bool marked_header = false;
        std::uint64_t size = 0U;
        {
            SharedFileInput input(path);
            size = input.Size();
            auto end = ChunkWalHeaderBytes(geometry.dims());
            const auto info = VisitWalStream(input, size, geometry, coord, manifest.store_id, manifest.features,
                [&](const FeedFrameInfo& frame, std::span<const std::uint8_t> bytes) {
                    end += bytes.size();
                    boundaries.push_back({frame.revision, end});
                    marked_frame |= (bytes[20U] & kWalFrameSharedDurability) != 0U;
                });
            if (end != size || info.first != first || info.last != last)
                BadCut("feed archive WAL has an incomplete or mismatched revision range", path);
            std::vector<std::uint8_t> header(ChunkWalHeaderBytes(geometry.dims()));
            input.Reposition(0U);
            if (input.ReadSome(header) != header.size()) BadCut("feed archive WAL header was shortened", path);
            marked_header = (ParseChunkWalHeader(header, context).incompat & kFeatureSharedDurabilityLog) != 0U;
        }
        if (marked_header || marked_frame) {
            AtomicWriteStream(path, [&](const AtomicFileSink& sink) {
                SharedFileHandle input(path);
                CopyNativeWal(input, size, context, boundaries, sink);
            }, true, true, nullptr, nullptr, false);
        } else {
            // A prior attempt may have replaced this name just before a crash.
            SyncFilePath(path);
        }
    }
    SyncDirectoryPath(directory);
    SyncDirectoryPath(table);
}

}  // namespace

void ReplicationGenesis::ConvertSharedLogs(const std::filesystem::path& root, const ProcessLock& writer) {
    const auto owner = CommitOwnerBootstrap::AdmitDirectory(root, AccessMode::kReadWrite);
    const auto tables = root / "tables";
    RequirePlainPath(tables, true);
    std::vector<std::filesystem::path> paths;
    for (const auto& entry : std::filesystem::directory_iterator(tables)) {
        if (!IsValidTableName(entry.path().filename().string()) ||
            entry.symlink_status().type() != std::filesystem::file_type::directory) continue;
        RequirePlainPath(entry.path(), true);
        paths.push_back(entry.path());
    }
    std::ranges::sort(paths);
    for (const auto& path : paths) {
        const auto manifest = ReadStoreManifest(path);
        if (!manifest) BadCut("table manifest is missing", path);
        const auto pending = path / kNativeWalConversionFileName;
        const auto decision = ReadOptionalRegularFile(pending, kStoreManifestMaxSize, "native WAL conversion decision");
        const bool marked = (manifest->features.incompat & kFeatureSharedDurabilityLog) != 0U;
        if (!marked && !decision) {
            RemoveSharedDurabilityPreparation(path, manifest->store_id, manifest->geometry.dims);
            continue;
        }
        auto native = *manifest;
        native.features.incompat &= ~kFeatureSharedDurabilityLog;
        const auto replacement = SerializeStoreManifest(native);
        if (decision && *decision != replacement) BadCut("native WAL conversion decision does not match table manifest", pending);
        if (manifest->schema.pending) BadCut("finish pending table schema recovery before conversion", path);
        (void)CleanupAtomicTmpArtifacts(pending, /*exclusively_owned=*/true);
        if (!decision) {
            // The checkpoints below seal segments that no archive gets, and
            // the others are written again. So an archive chain ends here.
            RemoveWalArchiveStaging(root, /*sync_if_missing=*/true);
            const auto options = DecodeTableOptions(manifest->options);
            {
                StoreConfig config;
                config.data_dir = path;
                config.geometry_fields = 0U;
                config.durability_mode = options.durability_mode;
                config.checkpoint_update_interval = options.checkpoint_update_interval;
                config.checkpoint_wal_bytes = options.checkpoint_wal_bytes;
                config.wal_group_commit_updates = options.wal_group_commit_updates;
                config.checkpoint_compression = options.checkpoint_compression;
                config.var_max_chunk_bytes = options.var_max_chunk_bytes;
                config.slot_max_bytes = options.slot_max_bytes.value_or(config.slot_max_bytes);
                config.acquire_process_lock = false;
                config.bootstrap_process_lock = &writer;
                if (owner) config.commit_owner_context = owner->ForTable(path.filename().string());
                ChunkStore store(config);
                store.feed_slots_->Stop();
                store.StopMaintenanceThread();
                store.WalBarrier();
                const auto& geometry = store.geometry();
                for (const auto& coord : ChunkFileCoordinates(path, geometry, [] {})) {
                    const auto wal = ChunkWalPath(path, geometry, coord);
                    const auto image = ChunkDataPath(path, geometry, coord);
                    RequireNoPathLinks(path, wal.lexically_relative(path));
                    RequireNoPathLinks(path, image.lexically_relative(path));
                    // The persisted image may predate the current schema and
                    // the WAL may still be needed for retained feed history.
                    const auto chunk = store.GetOrLoadRegularChunk(coord);
                    std::unique_lock lock(chunk->mutex);
                    store.AwaitChunkFilesLocked(lock, *chunk);
                    if (!store.CheckpointChunk(coord, chunk)) BadCut("could not checkpoint chunk during conversion", image);
                    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_CHECKPOINT_ONCE");
                }
                store.WalBarrier();
                ConvertFeedArchive(path, geometry, *manifest);
            }
            const auto snapshot = path / "chunkdb.snapshot";
            const auto generation = StableSnapshotGeneration(snapshot, /*record_required=*/true);
            if (!generation || (generation->first & 1U) != 0U) BadCut("could not close the converted table snapshot", snapshot);
            SyncFilePath(snapshot);
            SyncDirectoryPath(path);
            const auto current = ReadStoreManifest(path);
            if (!current || SerializeStoreManifest(*current) != SerializeStoreManifest(*manifest))
                BadCut("table manifest changed during conversion preparation", path);
        }
        const Geometry geometry(manifest->geometry, manifest->schema, *manifest->chunk_schema);
        for (const auto& coord : ChunkFileCoordinates(path, geometry, [] {})) {
            const auto wal = ChunkWalPath(path, geometry, coord);
            if (std::filesystem::symlink_status(wal).type() != std::filesystem::file_type::not_found)
                BadCut("conversion requires every live WAL to be checkpointed", wal);
        }
        if (!decision) {
            // Only a closed store with durable native files can authorize
            // removing the log. Keep the decision until that removal is durable.
            AtomicWrite(pending, replacement, true, true);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_DECISION_ONCE");
        }
        SyncFilePath(pending);
        SyncDirectoryPath(path);
        const auto manifest_path = StoreManifestPath(path);
        (void)CleanupAtomicTmpArtifacts(manifest_path, /*exclusively_owned=*/true);
        if (marked)
            AtomicWrite(manifest_path, replacement, true, true, nullptr, nullptr, false, {},
                "CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_MANIFEST_RENAME_ONCE");
        SyncFilePath(manifest_path);
        SyncDirectoryPath(path);
        RetireConvertedSharedDurabilityLog(path);
        SyncDirectoryPath(path);
        std::filesystem::remove(pending);
        SyncDirectoryPath(path);
    }
}

void ReplicationGenesis::CheckFiles(const std::filesystem::path& root) {
    for (const auto& entry : CutNames(root, false))
        if (!entry.directory) (void)SharedFileHandle(root / entry.name, true);
}

crypto::Sha256Digest ReplicationGenesis::Digest(const std::filesystem::path& root,
    const DataDirManifest& manifest, bool sync) {
    return HashGenesis(root, GenesisManifest(manifest), sync);
}

crypto::Sha256Digest ReplicationGenesis::Seal(const std::filesystem::path& root,
    const DataDirManifest& manifest, bool sync, const crypto::Sha256Digest& expected,
    const std::function<void()>& before_publish) {
    const auto path = root / kReplicationInventoryName;
    crypto::Sha256 inventory_hash;
    AtomicWriteStream(path, [&](const AtomicFileSink& write) {
        const auto envelope = GenesisManifest(manifest);
        const auto manifest_digest = crypto::Sha256Of(envelope);
        std::vector<std::uint8_t> bytes;
        bytes.reserve(kWriteBufferBytes);
        bytes.insert(bytes.end(), kMagic.begin(), kMagic.end());
        WriteLe16(bytes, 1U);
        WriteLe16(bytes, 0U);
        bytes.insert(bytes.end(), manifest_digest.begin(), manifest_digest.end());
        std::uint64_t written = 0U;
        const auto flush = [&] {
            if (bytes.size() > kMaxInventoryBytes - written) BadCut("record exceeds SHA-256 length limit", path);
            inventory_hash.Update(bytes);
            write(bytes);
            written += bytes.size();
            bytes.clear();
        };
        const auto genesis = HashGenesis(root, envelope, sync, [&](std::string_view name, bool directory,
                std::uint64_t size, const crypto::Sha256Digest& digest) {
            if (name.size() > std::numeric_limits<std::uint32_t>::max()) BadCut("artifact pathname too long", path);
            WriteLe32(bytes, static_cast<std::uint32_t>(name.size()));
            bytes.insert(bytes.end(), name.begin(), name.end());
            bytes.push_back(directory ? 'D' : 'F');
            WriteLe64(bytes, size);
            bytes.insert(bytes.end(), digest.begin(), digest.end());
            if (bytes.size() >= kWriteBufferBytes) flush();
        });
        if (genesis != expected) throw std::invalid_argument("replication group: directory differs from the sealed genesis cut");
        if (!bytes.empty()) flush();
    }, true, true, nullptr, nullptr, false, before_publish,
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INVENTORY_AFTER_RENAME_ONCE");
    return inventory_hash.Finish();
}

bool DeferredReplicationPayload(const std::filesystem::path& relative) {
    return DeferredPayload(relative) || ArchivedPayload(relative);
}

ReplicationInventoryTables ReplicationGenesis::ReadTables(const std::filesystem::path& path,
    const crypto::Sha256Digest& expected) {
    InventoryInput input(path);
    ReplicationTreeDigest tree;
    std::optional<std::uint64_t> offset;
    while (const auto record = input.Next(expected)) {
        if (!record->name.starts_with(kReplicationTreePrefix)) continue;
        if (!offset) offset = record->position;
        tree.Add(record->encoded, record->size);
    }
    return {.records = {.file = path, .offset = offset.value_or(0U), .tree = tree.Finish()},
        .version_floor = input.version_floor()};
}

crypto::Sha256Digest ReplicationGenesis::StageTableInventory(const std::filesystem::path& root,
    const std::filesystem::path& stage, const crypto::Sha256Digest& expected,
    const ReplicationInventoryTables& tables) {
    InventoryInput input(root / kReplicationInventoryName);
    if (tables.version_floor < input.version_floor()) BadCut("table version floor would regress", root);
    crypto::Sha256 after;
    AtomicWriteStream(stage / kReplicationInventoryName, [&](const AtomicFileSink& sink) {
        const auto emit = [&](std::span<const std::uint8_t> bytes) {
            after.Update(bytes);
            sink(bytes);
        };
        std::vector<std::uint8_t> header(kMagic.begin(), kMagic.end());
        WriteLe16(header, tables.version_floor == 0U ? 1U : 2U);
        WriteLe16(header, 0U);
        const auto manifest = input.manifest_digest();
        header.insert(header.end(), manifest.begin(), manifest.end());
        if (tables.version_floor != 0U) WriteLe64(header, tables.version_floor);
        emit(header);
        // Keep the original order around the replaced table records.
        bool placed = false;
        const auto place = [&] {
            if (std::exchange(placed, true)) return;
            ReplicationTreeReader reader(tables.records);
            while (const auto record = reader.Next()) {
                std::vector<std::uint8_t> encoded;
                AppendTreeRecord(encoded, *record);
                emit(encoded);
            }
        };
        while (const auto record = input.Next(expected)) {
            if (record->name.starts_with(kReplicationTreePrefix)) continue;
            if (record->name > kReplicationTreePrefix) place();
            emit(record->encoded);
        }
        place();
    }, true, true);
    return after.Finish();
}

std::shared_ptr<const ReplicationGenesis> ReplicationGenesis::Read(const std::filesystem::path& root,
    const DataDirManifest& manifest, const crypto::Sha256Digest& digest, bool verify_all,
    std::span<const ReplicationMetadataCut> metadata) {
    const auto path = root / kReplicationInventoryName;
    if (std::filesystem::symlink_status(path).type() == std::filesystem::file_type::not_found)
        BadCut("required file is missing", path);
    SharedFileInput input(path);
    std::uint64_t remaining = input.Size();
    if (remaining > kMaxInventoryBytes) BadCut("record exceeds SHA-256 length limit", path);
    crypto::Sha256 inventory_hash;
    std::vector<std::uint8_t> bytes;
    const auto read = [&](std::size_t count) {
        if (count > remaining) BadCut("truncated record", path);
        bytes.resize(count);
        if (input.ReadSome(bytes) != count) BadCut("truncated record", path);
        remaining -= count;
        inventory_hash.Update(bytes);
    };
    read(kHeaderBytes);
    const auto version = ReadLe16(bytes, 4U);
    if (!std::ranges::equal(kMagic, std::span(bytes).first(4U)) || (version != 1U && version != 2U) ||
        ReadLe16(bytes, 6U) != 0U)
        BadCut("invalid record header", path);
    const auto manifest_digest = crypto::Sha256Of(GenesisManifest(manifest));
    if (!std::ranges::equal(manifest_digest, std::span(bytes).subspan(8U, 32U)))
        BadCut("data-directory manifest differs from the sealed genesis", root);

    auto inventory = std::make_shared<ReplicationGenesis>();
    inventory->root_ = root;
    auto& tables = inventory->tables_;
    if (version == 2U) {
        read(kFloorBytes);
        tables.version_floor = ReadLe64(bytes, 0U);
        if (tables.version_floor == 0U) BadCut("version floor is zero", path);
    }
    ReplicationTreeDigest tree;
    std::optional<std::uint64_t> tree_offset;
    auto names = CutNames(root);
    const auto check_metadata = [&](const auto& change, const auto& file) {
        const auto bytes = ReadOptionalRegularFile(file, change.max_bytes, "managed metadata");
        const auto actual = bytes ? std::optional{crypto::Sha256Of(*bytes)} : std::nullopt;
        if (actual != change.live && (!change.pending || actual != change.pending))
            BadCut("metadata differs from the applied or guarded cut", file);
    };
    std::size_t matched_metadata = 0U;
    for (const auto& change : metadata) {
        if (change.genesis) continue;
        // A legacy cut without this file has no inventory record to consume.
        // Still validate the live path before removing it from the name walk.
        check_metadata(change, root / change.name);
        std::erase_if(names, [&](const CutName& name) { return name.name == change.name; });
        ++matched_metadata;
    }
    if (!verify_all) {
        std::size_t artifacts = 0U;
        std::size_t name_bytes = 0U;
        for (auto& entry : names) {
            if (entry.directory) continue;
            const std::filesystem::path relative(entry.name);
            entry.deferred = DeferredPayload(relative);
            entry.archive = !entry.deferred && ArchivedPayload(relative);
            entry.intent = IntentArtifact(relative);
            if (entry.deferred || entry.intent) {
                if (entry.name.size() > inventory->artifact_names_.max_size() - name_bytes)
                    BadCut("retained pathnames exceed the addressable size", path);
                name_bytes += entry.name.size();
                ++artifacts;
            }
        }
        inventory->artifact_names_.reserve(name_bytes);
        inventory->artifacts_.reserve(artifacts);
    }
    for (const auto& entry : names) {
        const auto& name = entry.name;
        const auto file = root / name;
        if (remaining < 4U + kArtifactBytes) BadCut("unexpected artifact", file);
        const bool table = name.starts_with(kReplicationTreePrefix);
        if (table && !tree_offset) tree_offset = input.Size() - remaining;
        read(4U);
        if (ReadLe32(bytes, 0U) != name.size()) BadCut("artifact names differ from the sealed genesis", file);
        if (table) tree.Add(bytes, 0U);
        read(name.size());
        if (name != std::string_view(reinterpret_cast<const char*>(bytes.data()), bytes.size()))
            BadCut("artifact names differ from the sealed genesis", file);
        if (table) tree.Add(bytes, 0U);
        read(kArtifactBytes);
        if (table) tree.Add(bytes, ReadLe64(bytes, 1U));
        if (bytes.front() != (entry.directory ? 'D' : 'F')) BadCut("artifact type differs from the sealed genesis", file);
        Artifact artifact{.size = ReadLe64(bytes, 1U)};
        std::ranges::copy(std::span(bytes).subspan(9U), artifact.digest.begin());
        if (entry.directory) {
            if (artifact.size != 0U || artifact.digest != crypto::Sha256Digest{}) BadCut("invalid directory record", file);
            continue;
        }
        if (const auto change = std::ranges::find(metadata, std::string_view(name), &ReplicationMetadataCut::name);
                change != metadata.end()) {
            if (artifact.digest != change->genesis) BadCut("metadata history does not start at genesis", file);
            check_metadata(*change, file);
            ++matched_metadata;
            continue;
        }
        if (std::filesystem::file_size(file) != artifact.size) BadCut("artifact size differs from the sealed genesis", file);
        if (!entry.deferred && !entry.archive) {
            SharedFileHandle payload(file, true);
            if (HashFile(payload, file, artifact.size) != artifact.digest)
                BadCut("artifact bytes differ from the sealed genesis", file);
        }
        if (entry.deferred || entry.intent) {
            inventory->artifact_names_.append(name);
            artifact.name_end = inventory->artifact_names_.size();
            inventory->artifacts_.push_back(artifact);
        }
        if (entry.intent && IsTxnIntentFileName(file.filename().string()))
            ++inventory->txn_intent_counts_[file.parent_path()];
    }
    if (matched_metadata != metadata.size()) BadCut("managed metadata is missing from the sealed cut", root);
    std::array<std::uint8_t, 1U> extra{};
    if (remaining != 0U || input.ReadSome(extra) != 0U) BadCut("sealed artifacts are missing", root);
    if (inventory_hash.Finish() != digest) BadCut("inventory digest differs from the directory log", path);
    tables.records = {.file = path, .offset = tree_offset.value_or(0U), .tree = tree.Finish()};
    return inventory;
}

void ReplicationGenesis::CheckTxnIntentCount(const std::filesystem::path& directory, std::size_t count) const {
    const auto expected = txn_intent_counts_.find(directory);
    if (count != (expected == txn_intent_counts_.end() ? 0U : expected->second))
        BadCut("transaction intents differ from the sealed genesis", directory);
}

const ReplicationGenesis::Artifact* ReplicationGenesis::FindArtifact(const std::filesystem::path& path) const {
    const auto name = path.lexically_relative(root_).generic_string();
    const auto name_of = [&](const Artifact& artifact) {
        const auto start = &artifact == artifacts_.data() ? 0U : (&artifact - 1)->name_end;
        return std::string_view(artifact_names_.data() + start, artifact.name_end - start);
    };
    const auto expected = std::ranges::lower_bound(artifacts_, std::string_view(name), {}, name_of);
    return expected != artifacts_.end() && name_of(*expected) == name ? &*expected : nullptr;
}

void ReplicationGenesis::CheckArtifact(const std::filesystem::path& path, bool present,
    std::span<const std::uint8_t> bytes) const {
    const auto* expected = FindArtifact(path);
    if (present != (expected != nullptr) ||
        (present && (bytes.size() != expected->size || crypto::Sha256Of(bytes) != expected->digest)))
        BadCut("chunk artifact differs from the sealed genesis", path);
}

std::optional<std::vector<std::uint8_t>> ReplicationGenesis::ReadWal(const std::filesystem::path& path) const {
    const auto* expected = FindArtifact(path);
    std::optional<SharedFileHandle> input;
    try {
        input.emplace(path, true);
    } catch (const std::system_error& error) {
        if (error.code() != std::errc::no_such_file_or_directory) throw;
        if (!expected) return std::nullopt;
        BadCut("chunk artifact differs from the sealed genesis", path);
    }
    if (!expected) BadCut("chunk artifact differs from the sealed genesis", path);
    if (input->Size() != expected->size) BadCut("WAL extent differs from the sealed genesis", path);
    auto bytes = ReadMeasuredFile(*input, expected->size, path);
    if (crypto::Sha256Of(bytes) != expected->digest) BadCut("chunk artifact differs from the sealed genesis", path);
    return bytes;
}

}  // namespace chunkdb
