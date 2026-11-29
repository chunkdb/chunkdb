#include "backup.hpp"
#include "backup_directory.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <set>
#include <sstream>
#include <system_error>

#include "archive_base_format.hpp"
#include "checkpoint.hpp"
#include "catalog_revision.hpp"
#include "chunkdb/logging.hpp"
#include "chunk_file_header.hpp"
#include "file_permissions.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slot_records.hpp"
#include "store_manifest.hpp"
#include "commit_owner_bootstrap.hpp"
#include "verify.hpp"
#include "migrations_records.hpp"
#include "wal_replay.hpp"
#include "wal_archive.hpp"
#include "chunk_coordinate_index.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "area_cursor.hpp"
#include "populated_index_format.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/syscall.h>
#endif
#endif

namespace chunkdb {
namespace {
void Crash(const char* point) noexcept { if (ConsumeFailpointEnv(point)) ExitAbruptly(86); }
void ExclusiveMove(const std::filesystem::path& from, const std::filesystem::path& to) {
#ifdef _WIN32
    if (MoveFileExW(from.wstring().c_str(), to.wstring().c_str(), MOVEFILE_WRITE_THROUGH) == 0)
        throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "restore exclusive directory rename failed");
#elif defined(__APPLE__)
    if (::renamex_np(from.c_str(), to.c_str(), RENAME_EXCL) != 0)
        throw std::system_error(errno, std::generic_category(), "restore exclusive directory rename failed");
#elif defined(__linux__) && defined(SYS_renameat2)
    if (::syscall(SYS_renameat2, AT_FDCWD, from.c_str(), AT_FDCWD, to.c_str(), 1U) != 0)
        throw std::system_error(errno, std::generic_category(), "restore exclusive directory rename failed");
#else
    (void)from; (void)to;
    throw std::runtime_error("restore requires atomic exclusive directory rename support");
#endif
}

void PublishFreshTableRestore(const std::filesystem::path& from, const std::filesystem::path& to, bool was_empty) {
    if (!was_empty) {
        ExclusiveMove(from, to);
        return;
    }
#ifdef _WIN32
    // Windows cannot replace a directory in a rename. RemoveDirectoryW can
    // remove only an empty directory, so a competing writer's files stay put.
    const bool removed = RemoveDirectoryW(to.c_str()) != 0;
    if (!removed) {
        const auto error = GetLastError();
        if (error != ERROR_FILE_NOT_FOUND && error != ERROR_PATH_NOT_FOUND)
            throw std::system_error(static_cast<int>(error), std::system_category(), "cannot replace empty restore destination");
    }
    try {
        ExclusiveMove(from, to);
    } catch (const std::system_error& failure) {
        if (removed) {
            std::error_code recreate;
            (void)std::filesystem::create_directory(to, recreate);
            if (recreate) throw std::runtime_error(std::string(failure.what()) +
                "; could not recreate the empty destination: " + recreate.message());
        }
        throw;
    }
#else
    // A directory rename can replace only another directory that is empty.
    std::filesystem::rename(from, to);
#endif
}
ChunkCoord Coordinate(const std::filesystem::path& path, const Geometry& geometry) {
    ChunkCoord coord{};
    if (!ParseChunkFilePath(path, geometry, &coord))
        throw std::runtime_error("invalid restored chunk name");
    return coord;
}
struct RecoveredWal {
    std::uint64_t bytes = 0U;
    std::uint64_t latest = 0U;
};

RecoveredWal RecoverWal(const std::filesystem::path& path, const Geometry& geometry,
    ChunkCoord coord, const StoreId& epoch, FeatureFlags features, const ChunkCoordinateIndex& retained,
    const std::function<void()>& check_cancelled, bool allow_missing = false) {
    std::vector<std::uint8_t> payload(geometry.ChunkPayloadBytes(), 0U), presence(ChunkPresenceBitmapBytes(geometry), 0U);
    ChunkVars vars; std::uint64_t revision = 0U, schema = 0U, time = 0U;
    std::shared_ptr<const ChunkColumnState> chunk_columns;
    auto image_path = path; image_path.replace_extension(".chk");
    if (std::filesystem::exists(image_path)) {
        auto image = ParseChunkImage(LoadChunkImageFile(image_path, geometry, coord, epoch, features),
            geometry, coord, epoch, features);
        revision = image.revision; schema = image.schema_version; time = image.commit_time_ms;
        payload = std::move(image.payload); presence = std::move(image.presence_bitmap); vars = std::move(image.vars);
        chunk_columns = std::move(image.chunk_columns);
    }
    const auto boundary = retained.EmptyBoundary(coord);
    if (boundary)
        (void)ApplyRetainedEmptyBase(geometry, *boundary, revision, time, schema,
            payload, presence, vars, chunk_columns);
    if (allow_missing && !std::filesystem::exists(path)) return {.bytes = 0U, .latest = revision};
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("cannot open restored WAL");
    const auto size = std::filesystem::file_size(path);
    const auto replay = ReplayWalStream(input, size, geometry, coord, epoch, features, revision, schema,
        &payload, &presence, &vars, nullptr, &chunk_columns, check_cancelled, time,
        boundary ? std::optional{WalKnownIdentity{boundary->revision, boundary->commit_time_ms}} : std::nullopt);
    if (replay.torn_creation) return {.bytes = 0U, .latest = revision};
    if (!replay.replayable || (replay.tail_truncated_or_corrupt && !replay.stopped_at_crash_tail) || !replay.vars_problem.empty())
        throw std::runtime_error("restored WAL is damaged: " + path.string());
    return {.bytes = replay.tail_truncated_or_corrupt ? replay.valid_end : size,
        .latest = std::max(revision, replay.revision)};
}

void CopyWalPrefix(std::istream& input, std::uint64_t remaining, const AtomicFileSink& sink,
    const std::function<void()>& check_cancelled = {}) {
    std::array<std::uint8_t, 65536U> block{};
    while (remaining != 0U) {
        if (check_cancelled) check_cancelled();
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(remaining, block.size()));
        input.read(reinterpret_cast<char*>(block.data()), static_cast<std::streamsize>(count));
        if (!input) throw std::runtime_error("restored WAL shortened during copy");
        sink(std::span(block).first(count));
        remaining -= count;
    }
}

class SinkBuffer final : public std::streambuf {
  public:
    explicit SinkBuffer(const AtomicFileSink& sink) : sink_(sink) {}
  private:
    std::streamsize xsputn(const char* data, std::streamsize count) override {
        sink_(std::span(reinterpret_cast<const std::uint8_t*>(data), static_cast<std::size_t>(count)));
        return count;
    }
    int_type overflow(int_type value) override {
        if (traits_type::eq_int_type(value, traits_type::eof())) return traits_type::not_eof(value);
        const auto byte = static_cast<std::uint8_t>(traits_type::to_char_type(value));
        sink_(std::span(&byte, 1U));
        return value;
    }
    const AtomicFileSink& sink_;
};

void RewriteRetainedIndex(const std::filesystem::path& directory, const Geometry& geometry,
    const StoreId& old_epoch, const StoreId& new_epoch) {
    const auto inventory_path = directory / kChunkIndexFileName;
    SharedFileInput inventory(inventory_path);
    if (!inventory) throw std::runtime_error("restored coordinate inventory is missing");
    std::vector<IndexInventoryEntry> entries;
    auto header = ReadIndexInventory(inventory, std::filesystem::file_size(inventory_path), geometry, old_epoch,
        [&](const auto& entry) { entries.push_back(entry); });
    inventory.close();
    if (header.compaction_pending) throw std::runtime_error("restored coordinate compaction is pending");
    for (const auto& entry : entries) {
        const auto path = LargeChunkDirectory(directory, entry.coord, geometry.dims()) / kChunkIndexFileName;
        {
            SharedFileInput input(path);
            if (!input) throw std::runtime_error("restored coordinate log is missing");
            (void)ReadChunkIndexLog(input, std::filesystem::file_size(path), geometry, old_epoch,
                entry.coord, entry.committed_bytes);
        }
        const auto log_header = SerializeChunkIndexHeader({new_epoch, geometry.dims(), entry.coord});
        AtomicWriteStream(path, [&](const AtomicFileSink& sink) {
            SharedFileInput input(path);
            if (!input) throw std::runtime_error("failed to reopen restored coordinate log");
            input.seekg(static_cast<std::streamoff>(log_header.size()));
            if (!input) throw std::runtime_error("failed to seek restored coordinate log");
            sink(log_header);
            std::array<std::uint8_t, 65536> bytes;
            auto remaining = entry.committed_bytes - log_header.size();
            while (remaining != 0U) {
                const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(remaining, bytes.size()));
                input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(count));
                if (input.gcount() != static_cast<std::streamsize>(count))
                    throw std::runtime_error("restored coordinate log changed during identity rewrite");
                sink(std::span(bytes.data(), count));
                remaining -= count;
            }
        }, true, true);
        Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_INDEX_LOG_ONCE");
    }
    header.table_id = new_epoch;
    AtomicWriteStream(inventory_path, [&](const AtomicFileSink& sink) {
        SinkBuffer buffer(sink);
        std::ostream output(&buffer);
        WriteIndexInventory(output, header, entries);
        if (!output) throw std::runtime_error("failed to rewrite restored coordinate inventory");
    }, true, true);
    Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_INDEX_ONCE");
}
} // namespace
StoreId RebindRestoredTable(const std::filesystem::path& directory, const BackupTableCut& cut,
    const std::vector<std::filesystem::path>& files, const std::optional<CommitOwnerScope>& owner,
    const BackupCancel& cancelled, bool enable_write_tags) {
    const auto check_cancelled = [&] { if (cancelled.stop_requested()) throw std::runtime_error("backup cancelled"); };
    auto manifest = *ReadStoreManifest(directory);
    RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
    if (cut.revision == std::numeric_limits<std::uint64_t>::max())
        throw std::overflow_error("restore fork revision has no successor");
    Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    const auto old_epoch = cut.epoch; const auto new_epoch = NewStoreId();
    if (new_epoch == old_epoch) throw std::runtime_error("restore generated an existing epoch");
    ChunkCoordinateIndex retained(directory, geometry, old_epoch, true);
    // Chunk files lie one level below the table, in their large-chunk directory.
    const auto chunk_file = [](const std::filesystem::path& relative) {
        return std::distance(relative.begin(), relative.end()) == 2;
    };
    // Normalize crash-consistent WAL tails while the checkpoint still has
    // its old epoch, then rewrite the identity without changing history.
    for (const auto& relative : files) {
        check_cancelled();
        if (!chunk_file(relative) || relative.extension() != ".wal") continue;
        const auto path = directory / relative;
        const auto coord = Coordinate(relative, geometry);
        const auto size = RecoverWal(path, geometry, coord, old_epoch, manifest.features, retained, check_cancelled).bytes;
        if (size == 0U) {
            std::filesystem::remove(path);
            if (backup_detail::DirectoryEntries(path.parent_path()) == backup_detail::DirectoryEntries{})
                std::filesystem::remove(path.parent_path());
        } else {
            AtomicWriteStream(path, [&](const AtomicFileSink& sink) {
                SharedFileInput input(path);
                if (!input) throw std::runtime_error("cannot reopen restored WAL");
                std::vector<std::uint8_t> header(ChunkWalHeaderBytes(geometry.dims()));
                if (size < header.size()) throw std::runtime_error("restored WAL is shorter than its header");
                input.read(reinterpret_cast<char*>(header.data()), static_cast<std::streamsize>(header.size()));
                if (!input) throw std::runtime_error("cannot read restored WAL header");
                const auto remaining = size - header.size();
                sink(RewriteWalStoreId(std::move(header), coord, old_epoch, new_epoch, manifest.features, geometry.dims()));
                CopyWalPrefix(input, remaining, sink, check_cancelled);
            }, true, true);
        }
    }
    for (const auto& relative : files) {
        check_cancelled();
        if (!chunk_file(relative)) continue;
        const auto path = directory / relative;
        if (relative.extension() == ".chk") {
            const auto coord = Coordinate(relative, geometry);
            auto bytes = RewriteChunkImageStoreId(LoadChunkImageFile(path, geometry, coord, old_epoch, manifest.features),
                geometry, coord, old_epoch, new_epoch, manifest.features);
            AtomicWrite(path, bytes, true, true);
        }
        Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_FILE_ONCE");
    }
    RewriteRetainedIndex(directory, geometry, old_epoch, new_epoch);
    if (auto slots = ReadFeedSlotRecords(directory, old_epoch, geometry.dims())) {
        slots->epoch = new_epoch; slots->durable_watermark = cut.revision;
        // A consumer's position is not the cut: its next watch resyncs.
        for (auto& slot : slots->slots) {
            SetFeedSlotRecordPosition(slot, cut.revision);
            if (slot.schema_filter_lost) MarkFeedSlotRecordLost(slot);
            else { slot.lost = false; MarkFeedSlotRecordResync(slot); }
        }
        WriteFeedSlotRecords(directory, *slots);
    }
    // The verified backup contains every committed image/WAL/slot at
    // or below this cut. Reservations above it belonged to the old
    // epoch, so publish its checked successor before the new identity.
    AtomicWrite(directory / "chunkdb.version", SerializeVersionClockRecord(cut.revision + 1U), true, true);
    Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_FORK_CLOCK_ONCE");
    // A narrowing or DROP NULL check running when the backup was taken
    // belongs to the backed-up table, not to this one.
    manifest.schema = WithoutPendingNarrowing(manifest.schema);
    manifest.store_id = new_epoch;
    // The table joins the destination directory's owner. Only INACTIVE
    // owners exist in this build, so no grouped artifact refers to the old one.
    manifest.commit_owner = owner;
    if (owner) manifest.features.incompat |= kFeatureCommitGroups;
    else manifest.features.incompat &= ~kFeatureCommitGroups;
    if (enable_write_tags) manifest.features.incompat |= kFeatureWriteTags;
    manifest.lineage = TableLineage{old_epoch, cut.revision};
    // A new epoch is no copy of a primary: the restored table takes writes.
    manifest.follower.reset();
    AtomicWrite(StoreManifestPath(directory), SerializeStoreManifest(manifest), true, true);
    Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_TABLE_ONCE");
    return new_epoch;
}
namespace {
// The revisions a copied chunk's image and WAL frames hold.
std::set<std::uint64_t> ChunkRevisions(const std::filesystem::path& directory, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& epoch, FeatureFlags features, const ChunkCoordinateIndex& retained,
    const std::function<void()>& check_cancelled) {
    std::set<std::uint64_t> revisions;
    std::vector<std::uint8_t> payload(geometry.ChunkPayloadBytes(), 0U), presence(ChunkPresenceBitmapBytes(geometry), 0U);
    ChunkVars vars; std::uint64_t revision = 0U, schema = 0U, time = 0U;
    std::shared_ptr<const ChunkColumnState> chunk_columns;
    const auto image_path = ChunkDataPath(directory, geometry, coord);
    if (std::filesystem::exists(image_path)) {
        auto image = ParseChunkImage(LoadChunkImageFile(image_path, geometry, coord, epoch, features),
            geometry, coord, epoch, features);
        revision = image.revision; schema = image.schema_version; time = image.commit_time_ms;
        payload = std::move(image.payload); presence = std::move(image.presence_bitmap); vars = std::move(image.vars);
        chunk_columns = std::move(image.chunk_columns);
        revisions.insert(revision);
    }
    const auto wal_path = ChunkWalPath(directory, geometry, coord);
    if (!std::filesystem::exists(wal_path)) return revisions;
    const auto boundary = retained.EmptyBoundary(coord);
    if (boundary)
        (void)ApplyRetainedEmptyBase(geometry, *boundary, revision, time, schema, payload, presence, vars, chunk_columns);
    SharedFileInput input(wal_path);
    if (!input) throw std::runtime_error("failed to read restored WAL: " + wal_path.string());
    std::vector<WalFrameBoundary> frames;
    const auto replay = ReplayWalStream(input, std::filesystem::file_size(wal_path), geometry, coord, epoch, features,
        revision, schema, &payload, &presence, &vars, &frames, &chunk_columns, check_cancelled, time,
        boundary ? std::optional{WalKnownIdentity{boundary->revision, boundary->commit_time_ms}} : std::nullopt);
    if (!replay.torn_creation &&
        (!replay.replayable || (replay.tail_truncated_or_corrupt && !replay.stopped_at_crash_tail) || !replay.vars_problem.empty()))
        throw std::runtime_error("restored WAL is damaged: " + wal_path.string());
    for (const auto& frame : frames) revisions.insert(frame.revision);
    return revisions;
}
} // namespace

RestoredArea SelectRestoredArea(const std::filesystem::path& directory, const BackupTableCut& cut,
    const std::vector<std::filesystem::path>& files, const ChunkAreaSelector& area, bool allow_split,
    const BackupCancel& cancelled) {
    const std::function<void()> check_cancelled = [&] {
        if (cancelled.stop_requested()) throw std::runtime_error("backup cancelled");
    };
    const auto manifest = *ReadStoreManifest(directory);
    const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    if (area.dims != geometry.dims())
        throw std::invalid_argument("table " + cut.name + " has " + std::to_string(geometry.dims()) +
            " dimensions; give the area one coordinate for each");
    const detail::AreaCursor selected(area);
    std::set<ChunkCoord> chunks;
    for (const auto& relative : files)
        if (std::distance(relative.begin(), relative.end()) == 2 && (relative.extension() == ".chk" || relative.extension() == ".wal"))
            chunks.insert(Coordinate(relative, geometry));
    // Only a transaction commits several chunks at one revision; every
    // other write, and MIGRATE, gives each chunk a revision of its own.
    std::set<std::uint64_t> inside, outside;
    RestoredArea result;
    const auto inventory_path = directory / kChunkIndexFileName;
    std::vector<IndexInventoryEntry> entries;
    IndexInventoryHeader header;
    {
        SharedFileInput inventory(inventory_path);
        if (!inventory) throw std::runtime_error("restored coordinate inventory is missing");
        header = ReadIndexInventory(inventory, std::filesystem::file_size(inventory_path), geometry, cut.epoch,
            [&](const auto& entry) { entries.push_back(entry); });
    }
    if (header.compaction_pending) throw std::runtime_error("restored coordinate compaction is pending");
    {
        const ChunkCoordinateIndex retained(directory, geometry, cut.epoch, true);
        for (const auto& coord : chunks) {
            check_cancelled();
            const bool in = selected.Contains(coord);
            if (in) ++result.chunks;
            for (const auto revision : ChunkRevisions(directory, geometry, coord, cut.epoch, manifest.features,
                     retained, check_cancelled))
                (in ? inside : outside).insert(revision);
        }
    }
    // A deletion boundary keeps the revision of the commit that emptied its
    // chunk, also after collection removed the chunk's files.
    for (const auto& entry : entries) {
        check_cancelled();
        const auto path = LargeChunkDirectory(directory, entry.coord, geometry.dims()) / kChunkIndexFileName;
        SharedFileInput input(path);
        if (!input) throw std::runtime_error("restored coordinate log is missing");
        const auto log = ReadChunkIndexLog(input, std::filesystem::file_size(path), geometry, cut.epoch, entry.coord, entry.committed_bytes);
        for (const auto& [coord, boundary] : log.empty_boundaries)
            (selected.Contains(coord) ? inside : outside).insert(boundary.revision);
    }
    std::set_intersection(inside.begin(), inside.end(), outside.begin(), outside.end(), std::back_inserter(result.split_revisions));
    if (!result.split_revisions.empty() && !allow_split) {
        std::string listed;
        for (std::size_t i = 0; i < result.split_revisions.size() && i < 10U; ++i)
            listed += (i == 0U ? "" : ", ") + std::to_string(result.split_revisions[i]);
        if (result.split_revisions.size() > 10U) listed += ", ...";
        throw std::invalid_argument("the area splits " + std::to_string(result.split_revisions.size()) +
            " commits that also changed chunks outside it (revisions " + listed + "); give --allow-split to restore it anyway");
    }
    // Images and WALs of chunks outside the area go.
    for (const auto& relative : files) {
        const bool chunk_file = std::distance(relative.begin(), relative.end()) == 2 &&
            (relative.extension() == ".chk" || relative.extension() == ".wal");
        if (chunk_file && !selected.Contains(Coordinate(relative, geometry))) {
            std::filesystem::remove(directory / relative);
            continue;
        }
        result.files.push_back(relative);
    }
    // So do their coordinate-index records: the restored table has no
    // identity, live or deleted, outside the area.
    // Fixed-size records: length, kind, coordinates, revision, time, schema, CRC32.
    const std::size_t record_bytes = 36U + 8U * geometry.dims();
    for (auto& entry : entries) {
        check_cancelled();
        const auto path = LargeChunkDirectory(directory, entry.coord, geometry.dims()) / kChunkIndexFileName;
        {
            SharedFileInput input(path);
            if (!input) throw std::runtime_error("restored coordinate log is missing");
            (void)ReadChunkIndexLog(input, std::filesystem::file_size(path), geometry, cut.epoch, entry.coord, entry.committed_bytes);
        }
        const auto bytes = LoadFile(path);
        auto kept = SerializeChunkIndexHeader({cut.epoch, geometry.dims(), entry.coord});
        const auto header_bytes = kept.size();
        if (entry.committed_bytes < header_bytes || (entry.committed_bytes - header_bytes) % record_bytes != 0U)
            throw std::runtime_error("restored coordinate log has partial records");
        for (std::size_t at = header_bytes; at < entry.committed_bytes; at += record_bytes) {
            const std::span record(bytes.data() + at, record_bytes);
            if (selected.Contains(ParseChunkIndexRecord(record, geometry, entry.coord).coord))
                kept.insert(kept.end(), record.begin(), record.end());
        }
        if (kept.size() == entry.committed_bytes) continue;
        AtomicWrite(path, kept, true, true);
        entry.committed_bytes = kept.size();
    }
    AtomicWriteStream(inventory_path, [&](const AtomicFileSink& sink) {
        SinkBuffer buffer(sink);
        std::ostream output(&buffer);
        WriteIndexInventory(output, header, entries);
        if (!output) throw std::runtime_error("failed to rewrite restored coordinate inventory");
    }, true, true);
    return result;
}

TableRestoreResult RestoreTableOffline(const std::filesystem::path& data_dir, const TableRestoreRequest& request) {
    const auto status = std::filesystem::symlink_status(data_dir);
    const bool absent = status.type() == std::filesystem::file_type::not_found;
    const bool empty = std::filesystem::is_directory(status) && std::filesystem::is_empty(data_dir);
    CatalogConfig config;
    // Offline restore must not expire blocks while it has the catalog open.
    config.expiry_interval = std::chrono::milliseconds::zero();
    if (!absent && !empty) {
        config.data_dir = data_dir;
        TableCatalog catalog(config);
        bool entered = false;
        ScopedDecisionHook mark([&] { MarkCatalogRevision(data_dir); }, entered);
        return catalog.RestoreTable(request);
    }

    const auto parent = data_dir.parent_path();
    EnsureDirectoryPathExists(parent, true);
    const auto staging = parent / (".chunkdb.restore-table." + StoreIdHex(NewStoreId()));
    if (!CreateOwnerOnlyDirectory(staging)) throw std::runtime_error("table restore temporary directory already exists");
    struct StagingCleanup {
        const std::filesystem::path& path;
        bool published = false;
        ~StagingCleanup() { if (!published) RemoveBackupStaging(path); }
    } cleanup{staging};
    TableRestoreResult result;
    config.data_dir = staging;
    {
        TableCatalog catalog(config);
        result = catalog.RestoreTable(request);
    }
    // Close the stores and release the lock, including Windows' exclusive
    // handle, before syncing and moving the private tree.
    SyncBackupTree(staging, request.cancelled);
    if (request.cancelled.stop_requested()) throw std::runtime_error("table restore cancelled before publication");
    PublishFreshTableRestore(staging, data_dir, empty);
    cleanup.published = true;
    try {
        SyncDirectoryPath(parent);
    } catch (const std::system_error& failure) {
        throw BackupPublicationUnknownError(std::string("table restore publication outcome is unknown: ") + failure.what());
    }
    return result;
}

namespace {
struct ArchiveRestorePlan {
    WalArchiveRecord seal{};
    std::map<StoreId, std::map<std::string, WalArchiveFile>> files{};
    std::map<std::string, std::string> source_names{};
    std::vector<std::string> skipped{};
    std::vector<std::uint8_t> users{};
    std::vector<std::uint8_t> ledger{};
};

ArchiveRestorePlan ReadArchivePlan(const std::filesystem::path& archive, const StoreId& directory,
    std::uint64_t captured_ms, const BackupRecord& backup) {
    if (!backup.archive_anchor) throw std::runtime_error("backup has no WAL archive chain anchor");
    const auto& anchor = *backup.archive_anchor;
    ArchiveRestorePlan plan;
    const auto root = archive / WalArchiveDirectoryDirName(directory);
    std::set<std::uint64_t> seals;
    std::set<std::uint64_t> predecessors;
    for (const auto& name : ListBackupSourceDirectory(root)) {
        const auto stamp = ParseWalArchiveRecordName(name.string());
        if (!stamp) continue;
        const auto record = ReadWalArchiveRecord(root / name);
        if (record.directory != directory || record.captured_ms != *stamp)
            throw std::runtime_error("WAL archive seal does not match its path");
        if (record.chain != anchor.chain) continue;
        seals.insert(*stamp);
        if (record.predecessor_ms != 0U && !predecessors.insert(record.predecessor_ms).second)
            throw std::runtime_error("WAL archive seal chain has a fork");
    }
    auto next = captured_ms;
    if (!seals.contains(next)) throw std::runtime_error("selected seal is outside the backup's WAL archive chain");
    plan.seal = ReadWalArchiveRecord(root / WalArchiveRecordName(next));
    if (plan.seal.directory != directory || plan.seal.chain != anchor.chain || plan.seal.captured_ms != next)
        throw std::runtime_error("WAL archive seal does not match its path");
    std::set<StoreId> selected_epochs;
    for (const auto& table : plan.seal.tables)
        if (table.state == WalArchiveTableState::kSealed) selected_epochs.insert(table.epoch);
    std::set<StoreId> boundary_epochs;
    while (next != 0U) {
        const auto path = root / WalArchiveRecordName(next);
        if (!seals.contains(next)) throw std::runtime_error("WAL archive seal is missing from the backup's chain: " + path.string());
        auto record = ReadWalArchiveRecord(path);
        if (record.directory != directory || record.chain != anchor.chain || record.captured_ms != next)
            throw std::runtime_error("WAL archive seal does not match its path");
        for (const auto& table : record.tables) {
            if (!selected_epochs.contains(table.epoch)) continue;
            for (const auto& file : table.files) {
                const auto [it, inserted] = plan.files[table.epoch].try_emplace(file.name, file);
                if (!inserted && it->second != file) throw std::runtime_error("conflicting WAL archive inventory for " + file.name);
            }
        }
        if (record.captured_ms == anchor.seal) {
            for (const auto& table : record.tables)
                if (table.state != WalArchiveTableState::kDetached) boundary_epochs.insert(table.epoch);
            next = 0U;
        } else next = record.predecessor_ms;
        if (next == 0U && record.captured_ms != anchor.seal)
            throw std::runtime_error("WAL archive chain does not reach the backup anchor");
    }
    if (!plan.seal.users.empty())
        plan.users = ReadWalArchiveMetadata(root, plan.seal.users, "users", "", kMaxUsersFileBytes);
    if (!plan.seal.ledger.empty())
        plan.ledger = ReadWalArchiveMetadata(root, plan.seal.ledger, "migrations", "", kMaxMigrationRecordsBytes);
    for (const auto& entry : plan.seal.tables) {
        if (entry.state == WalArchiveTableState::kDetached) continue;
        if (entry.state != WalArchiveTableState::kSealed) {
            auto reason = "skipped table '" + entry.name + "': " + std::string(WalArchiveStateName(entry.state));
            if (!entry.reason.empty()) reason += " (" + entry.reason + ")";
            if (entry.revision) reason += "; last sealed revision " + std::to_string(*entry.revision);
            else reason += "; no previous seal";
            plan.skipped.push_back(std::move(reason));
            continue;
        }
        const auto base = std::find_if(backup.tables.begin(), backup.tables.end(), [&](const auto& table) {
            return table.epoch == entry.epoch;
        });
        if (base != backup.tables.end()) {
            if (std::any_of(backup.skipped.begin(), backup.skipped.end(),
                    [&](const auto& chunk) { return chunk.table == base->name; }))
                throw std::runtime_error("WAL archive restore requires a complete backup of table '" + base->name + "'");
            if (*entry.revision < base->revision) throw std::runtime_error("archive seal predates backup cut of '" + entry.name + "'");
            plan.source_names.emplace(base->name, entry.name);
        } else if (boundary_epochs.contains(entry.epoch))
            throw std::runtime_error("the backup does not contain the existing epoch of '" + entry.name + "'");
        (void)OpenBackupSourceFile(archive / WalArchiveTableDirName(entry.epoch) / entry.manifest);
    }
    return plan;
}

struct ArchivedSegment {
    const WalArchiveFile* file = nullptr;
    std::uint64_t first = 0U;
    std::uint64_t last = 0U;
};

void RollForwardTable(const std::filesystem::path& copy, const std::filesystem::path& archive,
    const WalArchiveTableEntry& table, const std::map<std::string, WalArchiveFile>& inventory, std::uint64_t base_cut) {
    const auto prefix = "table." + std::to_string(table.schema_version);
    const auto bytes = ReadWalArchiveMetadata(archive, table.manifest, prefix, ".manifest", kStoreManifestMaxSize);
    const auto manifest = ParseStoreManifest(bytes);
    if (manifest.store_id != table.epoch || manifest.schema.version != table.schema_version)
        throw std::runtime_error("WAL archive manifest has the wrong identity for '" + table.name + "'");
    RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
    if ((manifest.features.incompat & kFeatureTableLineage) == 0U)
        throw std::runtime_error("archive restore requires table_lineage for '" + table.name + "'");
    const auto cut = *table.revision;
    if (cut == std::numeric_limits<std::uint64_t>::max())
        throw std::overflow_error("restore fork revision has no successor");
    Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    const bool new_table = !std::filesystem::exists(copy);
    if (new_table) {
        if (manifest.lineage) throw std::runtime_error("archive table '" + table.name + "' needs a backup of its restored epoch");
        if (manifest.follower.value_or(0U) != 0U)
            throw std::runtime_error("archive follower '" + table.name + "' needs a backup of its base revision");
        EnsureDirectoryPathExists(copy, true);
        if (!ChunkCoordinateIndex::InitializeEmpty(copy, geometry, table.epoch))
            throw std::runtime_error("restore table coordinate inventory already exists");
        AtomicWrite(copy / "chunkdb.snapshot", SerializeSnapshotGenerationRecord(2U), true, true);
        AtomicWrite(copy / ".chunkdb.initialized", SerializeInitializedStoreMarker(), true, true);
    }
    AtomicWrite(StoreManifestPath(copy), bytes, true, true);
    const ChunkCoordinateIndex retained(copy, geometry, table.epoch, true);
    std::map<ChunkCoord, std::vector<ArchivedSegment>> chunks;
    for (const auto& [name, file] : inventory) {
        // The seal parser has checked every inventory kind. Only WALs and
        // descriptors additionally need to match this table's dimensions.
        if (name.ends_with(".manifest")) continue;
        if (name.ends_with(".base")) {
            ChunkCoord coord{};
            std::uint64_t first = 0U;
            if (!ParseArchiveBaseFileName(name, geometry.dims(), &coord, &first) ||
                ArchiveBaseFileName(coord, geometry.dims(), first) != name)
                throw std::runtime_error("invalid archived WAL descriptor name " + name);
            continue;
        }
        const auto segment = ParseWalArchiveSegmentName(name, geometry.dims());
        if (!segment) throw std::runtime_error("invalid archived WAL name " + name);
        if (segment->last > base_cut && segment->first <= cut)
            chunks[segment->coord].push_back({&file, segment->first, segment->last});
    }
    for (auto& [coord, segments] : chunks) {
        std::sort(segments.begin(), segments.end(), [](const auto& left, const auto& right) { return left.first < right.first; });
        const auto wal = ChunkWalPath(copy, geometry, coord);
        const auto base = RecoverWal(wal, geometry, coord, table.epoch, manifest.features, retained, {}, /*allow_missing=*/true);
        auto latest = base.latest;
        AtomicWriteStream(wal, [&](const AtomicFileSink& sink) {
            if (base.bytes == 0U) {
                sink(BuildWalHeader(coord, table.epoch, manifest.features, geometry.dims()));
            } else {
                SharedFileInput input(wal);
                if (!input) throw std::runtime_error("cannot reopen restored WAL");
                CopyWalPrefix(input, base.bytes, sink);
            }
            bool first_segment = true;
            for (const auto& segment : segments) {
                const auto descriptor_name = ArchiveBaseFileName(coord, geometry.dims(), segment.first);
                const auto listed = inventory.find(descriptor_name);
                if (listed == inventory.end()) throw std::runtime_error("WAL archive does not list " + descriptor_name);
                if (listed->second.size != ArchiveBaseDescriptorBytes(geometry.dims()))
                    throw std::runtime_error("invalid archived WAL descriptor size: " + descriptor_name);
                const auto descriptor_input = OpenWalArchiveInventoryFile(archive, listed->second);
                std::vector<std::uint8_t> descriptor_bytes(ArchiveBaseDescriptorBytes(geometry.dims()));
                descriptor_input->read(reinterpret_cast<char*>(descriptor_bytes.data()),
                    static_cast<std::streamsize>(descriptor_bytes.size()));
                if (!*descriptor_input) throw std::runtime_error("cannot read archived WAL descriptor: " + descriptor_name);
                const auto descriptor = ParseArchiveBaseDescriptor(descriptor_bytes, geometry.dims(), table.epoch,
                    coord, segment.first, kMaxChunkImageFileBytes);
                (void)geometry.LayoutAt(descriptor.base_schema);
                if (descriptor.base_revision > latest || (!first_segment && descriptor.base_revision != latest))
                    throw std::runtime_error("WAL archive chunk chain has a gap before " + segment.file->name);
                const auto input = OpenWalArchiveInventoryFile(archive, *segment.file);
                const auto inspected = VisitWalStream(*input, segment.file->size, geometry, coord, table.epoch, manifest.features,
                    [&](const FeedFrameInfo& frame, std::span<const std::uint8_t> raw) {
                        if (frame.revision <= base_cut && frame.revision > latest)
                            throw std::runtime_error("backup is missing a frame at its cut: " + segment.file->name);
                        if (frame.revision <= base_cut || frame.revision > cut) return;
                        if (frame.revision <= latest) throw std::runtime_error("overlapping WAL archive segments: " + segment.file->name);
                        sink(raw);
                        latest = frame.revision;
                    });
                if (inspected.first != segment.first || inspected.last != segment.last)
                    throw std::runtime_error("archive WAL range differs from its name: " + segment.file->name);
                first_segment = false;
            }
        }, true, true);
    }
    // Owner restore validates this staged inventory before rebinding epochs.
    // It needs a checked ceiling above the rolled-forward cut.
    const auto clock = copy / "chunkdb.version";
    std::uint64_t ceiling = 0U;
    if (!new_table && !TryParseVersionClockRecord(LoadFile(clock), &ceiling))
        throw std::runtime_error("invalid backed-up revision clock for '" + table.name + "'");
    if (ceiling <= cut)
        AtomicWrite(clock, SerializeVersionClockRecord(cut + 1U), true, true);
}

std::vector<std::string> RestoreBackupImpl(const std::filesystem::path& source, const std::filesystem::path& destination,
    const std::filesystem::path& archive, std::uint64_t captured_ms) {
    RequireBackupTarget(source, destination);
    if (std::filesystem::is_regular_file(source)) {
        if (!archive.empty()) throw std::invalid_argument("archive restore requires a directory backup from BACKUP TO");
        RestoreBackupStream(source, destination);
        return {};
    }
#ifdef _WIN32
    const auto backup = CanonicalBackupPath(source);
#else
    const auto backup = std::filesystem::canonical(source);
#endif
    const auto target = CanonicalBackupPath(destination);
    const auto source_record = ReadBackupRecord(backup);
    ValidateBackupInventory(backup, source_record);
    auto record = source_record;
    std::optional<ArchiveRestorePlan> archive_plan;
    if (!archive.empty()) {
        RequireBackupTarget(archive, target);
        const auto directory = ReadDataDirManifest(backup)->data_dir_id;
        archive_plan = ReadArchivePlan(archive, directory, captured_ms, source_record);
        // The plan rejected skipped chunks in every table it will restore.
        record.skipped.clear();
    }
    for (const auto& cut : source_record.tables) {
        if (archive_plan && !archive_plan->source_names.contains(cut.name)) continue;
        const auto manifest = ReadStoreManifest(backup / "tables" / cut.name);
        if (!manifest || (manifest->features.incompat & kFeatureTableLineage) == 0U)
            throw FeatureAdmissionError("feature_disabled", "table_lineage",
                "restore requires table_lineage on backed-up tables; enable it on the source and create another backup");
        if (cut.revision == std::numeric_limits<std::uint64_t>::max())
            throw std::overflow_error("restore fork revision has no successor");
    }
    std::ostringstream findings;
    const auto verified = VerifyDataDirectory(backup, findings);
    if (verified.errors != 0U) throw std::runtime_error("backup storage verification failed: " + findings.str());
    Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_VERIFY_ONCE");
    EnsureDirectoryPathExists(target.parent_path(), true);
    for (const auto& entry : backup_detail::DirectoryEntries(target.parent_path()))
        if (entry.path().filename().string().rfind(".chunkdb.restore.", 0U) == 0U)
            throw std::runtime_error("an interrupted restore temporary copy remains: " + entry.path().string());
    const auto temporary = target.parent_path() / (".chunkdb.restore." + StoreIdHex(NewStoreId()));
    if (!CreateOwnerOnlyDirectory(temporary)) throw std::runtime_error("restore temporary directory already exists");
    bool moved = false;
    try {
        // Keep the guard inside the renamed tree, so every visible partial target
        // is refused independently of the name of its temporary sibling.
        if (!PublishNewFile(temporary / kRestoreIncompleteName, std::vector<std::uint8_t>{'C', 'K', 'R', 'I'}))
            throw std::runtime_error("restore temporary directory is already owned");
        SyncDirectoryPath(target.parent_path());
        Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_GUARD_ONCE");
        EnsureDirectoryPathExists(temporary / "tables", true);
        for (const auto& file : source_record.files) {
            auto target_path = file.relative_path;
            if (archive_plan && *target_path.begin() == "tables") {
                const auto old_name = *std::next(target_path.begin());
                const auto it = archive_plan->source_names.find(old_name.string());
                if (it == archive_plan->source_names.end()) continue;
                target_path = std::filesystem::path("tables") / it->second /
                    target_path.lexically_relative(std::filesystem::path("tables") / old_name);
            }
            const auto copied = CopyBackupFile(backup / file.relative_path, temporary, target_path, file.size);
            if (copied.crc32 != file.crc32) throw std::runtime_error("backup changed while being restored");
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RESTORE_COPY_FAIL_ONCE"))
                throw std::runtime_error("injected restore copy failure");
            Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_COPY_FILE_ONCE");
        }
        Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_COPY_ONCE");
        auto directory_manifest = *ReadDataDirManifest(temporary);
        RequireOpenableFeatures(directory_manifest.features, AccessMode::kReadWrite);
        const auto old_directory_id = directory_manifest.data_dir_id;
        if (archive_plan) {
            const auto& seal = archive_plan->seal;
            if (seal.users.empty()) std::filesystem::remove(temporary / kUsersFileName);
            else AtomicWrite(temporary / kUsersFileName, archive_plan->users, true, true);
            if (seal.ledger.empty()) std::filesystem::remove(temporary / kMigrationsFileName);
            else AtomicWrite(temporary / kMigrationsFileName, archive_plan->ledger, true, true);
            record.tables.clear();
            for (const auto& entry : seal.tables) {
                if (entry.state != WalArchiveTableState::kSealed) continue;
                const auto archived_table = archive / WalArchiveTableDirName(entry.epoch);
                const auto base = std::find_if(source_record.tables.begin(), source_record.tables.end(), [&](const auto& table) {
                    return table.epoch == entry.epoch;
                });
                RollForwardTable(temporary / "tables" / entry.name, archived_table, entry,
                    archive_plan->files[entry.epoch], base == source_record.tables.end() ? 0U : base->revision);
                record.tables.push_back({entry.name, entry.epoch, *entry.revision});
            }
            record.files.clear();
            backup_detail::WalkDirectory(temporary, [&](const auto& entry) {
                if (!entry.is_regular_file() || entry.path().filename() == kRestoreIncompleteName) return;
                const auto path = entry.path().lexically_relative(temporary);
                record.files.push_back(InspectBackupFile(temporary, path));
            });
            std::sort(record.files.begin(), record.files.end(), [](const auto& left, const auto& right) {
                return left.relative_path.generic_string() < right.relative_path.generic_string();
            });
        }
        const auto migrations = ReadMigrationRecords(temporary);
        if (directory_manifest.commit_owner)
            directory_manifest = CommitOwnerBootstrap::RewriteInactiveRestore(temporary, record);
        else directory_manifest.data_dir_id = NewStoreId();
        if (directory_manifest.data_dir_id == old_directory_id) throw std::runtime_error("restore generated an existing data-directory id");
        AtomicWrite(DataDirManifestPath(temporary), SerializeDataDirManifest(directory_manifest), true, true);
        if (std::filesystem::exists(temporary / kMigrationsFileName))
            AtomicWrite(temporary / kMigrationsFileName, EncodeMigrationRecords(directory_manifest.data_dir_id, migrations), true, true);
        for (auto& cut : record.tables) {
            const auto prefix = std::filesystem::path("tables") / cut.name;
            std::vector<std::filesystem::path> files;
            for (const auto& file : record.files) {
                auto relative = file.relative_path.lexically_relative(prefix);
                if (!relative.empty() && relative.begin()->string() != "..") files.push_back(std::move(relative));
            }
            cut.epoch = RebindRestoredTable(temporary / prefix, cut, files, directory_manifest.commit_owner);
        }
        std::erase_if(record.files, [&](const auto& file) { return !std::filesystem::exists(temporary / file.relative_path); });
        for (auto& file : record.files) file = InspectBackupFile(temporary, file.relative_path);
        ValidateBackupContents(temporary, record);
        SyncBackupTree(temporary);
        Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_SYNC_ONCE");
        // An initially empty target may still be used, but only if it is empty
        // now. The final exclusive rename never overwrites a competing entry.
        RequireBackupTarget(backup, target);
        if (std::filesystem::exists(target) && !std::filesystem::remove(target))
            throw std::runtime_error("restore destination ceased to be empty");
        ExclusiveMove(temporary, target);
        moved = true;
        Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_RENAME_ONCE");
        SyncDirectoryPath(target.parent_path());
        Crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_PARENT_SYNC_ONCE");
        CompleteBackupGuard(target, kRestoreIncompleteName, "RESTORE");
        // No cleanup or fallible callback follows the completion point.
    } catch (const CommitOwnerRestoreOwnershipError&) {
        // The detected replacement is not our private tree to clean up.
        // Retain the guard/name and preserve the original ownership failure.
        try {
            LogMessage(LogLevel::kWarn, LogComponent::kStore,
                "restore kept its private copy because the copy no longer admits its name",
                {{"path", temporary.string()}});
        } catch (const std::exception&) {
            // The log line is best effort; the ownership failure is reported.
        }
        throw;
    } catch (const std::exception& failure) {
        if (!moved) {
            const auto error = RemoveBackupTemporaryTree(temporary);
            if (error) throw std::runtime_error(std::string(failure.what()) + "; restore temporary cleanup failed: " + temporary.string() + ": " + error.message());
        }
        throw;
    }
    return archive_plan ? std::move(archive_plan->skipped) : std::vector<std::string>{};
}
} // namespace

void RestoreBackup(const std::filesystem::path& source, const std::filesystem::path& destination) {
    (void)RestoreBackupImpl(source, destination, {}, 0U);
}

std::vector<std::string> RestoreArchiveSeal(const std::filesystem::path& backup, const std::filesystem::path& target,
    const std::filesystem::path& archive, std::uint64_t captured_ms) {
    if (archive.empty() || captured_ms == 0U) throw std::invalid_argument("archive restore requires an archive and a seal timestamp");
    return RestoreBackupImpl(backup, target, CanonicalBackupPath(archive), captured_ms);
}
} // namespace chunkdb
