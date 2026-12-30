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
#include <utility>

#include "archive_base_format.hpp"
#include "archive_txn_cuts.hpp"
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
#include "shared_durability_log.hpp"
#include "snapshot_generation.hpp"
#include "commit_owner_bootstrap.hpp"
#include "commit_txn.hpp"
#include "commit_owner_artifact_identity.hpp"
#include "chunkdb/crc32.hpp"
#include "verify.hpp"
#include "migrations_records.hpp"
#include "wal_replay.hpp"
#include "wal_archive.hpp"
#include "chunk_coordinate_index.hpp"
#include "process_lock.hpp"
#include "range_store.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "area_cursor.hpp"
#include "populated_index_format.hpp"
#include "txn_group.hpp"
#include "txn_requests.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/syscall.h>
#endif
#endif

namespace chunkdb {
namespace {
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

void NormalizeArchiveState(ChunkStateImage& state, const Geometry& geometry) {
    BringToCurrentSchema(geometry, state.schema_version, state.presence_bitmap, &state.payload, &state.vars);
    BringChunkColumnsToSchema(geometry, state.schema_version, geometry.chunk_schema().version, &state.chunk_columns);
    state.schema_version = geometry.layout().schema().version;
    geometry.layout().ClearEmptyValues(state.presence_bitmap, &state.payload);
    geometry.layout().MaskPadding(&state.payload);
}

RecoveredWal RecoverWal(const std::filesystem::path& path, const Geometry& geometry,
    ChunkCoord coord, const StoreId& epoch, FeatureFlags features, const ChunkCoordinateIndex& retained,
    const std::function<void()>& check_cancelled, bool allow_missing = false, ChunkStateImage* join = nullptr) {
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
    const auto finish = [&](std::uint64_t bytes) {
        if (join) {
            *join = {.payload = std::move(payload), .presence_bitmap = std::move(presence),
                .revision = revision, .commit_time_ms = time, .features = features, .vars = std::move(vars),
                .schema_version = schema, .chunk_columns = std::move(chunk_columns)};
            NormalizeArchiveState(*join, geometry);
        }
        return RecoveredWal{.bytes = bytes, .latest = revision};
    };
    if (allow_missing && !std::filesystem::exists(path)) return finish(0U);
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("cannot open restored WAL");
    const auto size = std::filesystem::file_size(path);
    const auto replay = ReplayWalStream(input, size, geometry, coord, epoch, features, revision, schema,
        &payload, &presence, &vars, nullptr, &chunk_columns, check_cancelled, time,
        boundary ? std::optional{WalKnownIdentity{boundary->revision, boundary->commit_time_ms}} : std::nullopt);
    // Replay normalizes even a torn creation's base to the current schema.
    schema = geometry.layout().schema().version;
    if (replay.torn_creation) return finish(0U);
    if (!replay.replayable || (replay.tail_truncated_or_corrupt && !replay.stopped_at_crash_tail) || !replay.vars_problem.empty())
        throw std::runtime_error("restored WAL is damaged: " + path.string());
    if (replay.revision > revision) {
        revision = replay.revision;
        time = replay.commit_time_ms;
    }
    return finish(replay.tail_truncated_or_corrupt ? replay.valid_end : size);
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
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_INDEX_LOG_ONCE");
    }
    header.table_id = new_epoch;
    AtomicWriteStream(inventory_path, [&](const AtomicFileSink& sink) {
        SinkBuffer buffer(sink);
        std::ostream output(&buffer);
        WriteIndexInventory(output, header, entries);
        if (!output) throw std::runtime_error("failed to rewrite restored coordinate inventory");
    }, true, true);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_INDEX_ONCE");
}
} // namespace
StoreId RebindRestoredTable(const std::filesystem::path& directory, const BackupTableCut& cut,
    const std::vector<std::filesystem::path>& files, const std::optional<CommitOwnerScope>& owner,
    const BackupCancel& cancelled, bool enable_write_tags, bool discarded_chunks,
    const std::function<void(const CommitTxn&)>& on_transaction) {
    const auto check_cancelled = [&] { if (cancelled.stop_requested()) throw std::runtime_error("backup cancelled"); };
    const auto copied_manifest = ReadStoreManifest(directory);
    if (!copied_manifest) throw std::runtime_error("restore copy is missing its table manifest: " + directory.string());
    auto manifest = *copied_manifest;
    RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite, kKnownFeatures);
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
                if ((manifest.features.incompat & kFeatureCommitGroups) == 0U) {
                    CopyWalPrefix(input, remaining, sink, check_cancelled);
                    return;
                }
                input.clear();
                input.seekg(0);
                (void)VisitWalStream(input, size, geometry, coord, old_epoch, manifest.features,
                    [&](const FeedFrameInfo& frame, std::span<const std::uint8_t> raw) {
                        check_cancelled();
                        if (!frame.txn) {
                            sink(raw);
                            return;
                        }
                        sink(FrameWithoutCommitTxn(raw));
                        if (on_transaction) on_transaction(*frame.txn);
                    });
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
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_FILE_ONCE");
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
    // Reservations above the cut belonged to the old epoch. Publish the
    // cut's checked successor before the new identity, even for a partial restore.
    AtomicWrite(directory / "chunkdb.version", SerializeVersionClockRecord(cut.revision + 1U), true, true);
    if ((manifest.features.incompat & kFeatureSharedDurabilityLog) != 0U) {
        const auto log = BuildMaterializedDurabilityCut(new_epoch, geometry.dims(), cut.revision, 2U);
        const auto log_dir = directory / kSharedDurabilityDirectory;
        AtomicWrite(log_dir / log.segment_name, log.segment, true, true);
        AtomicWrite(log_dir / kSharedDurabilitySettled, log.settled, true, true);
        AtomicWrite(directory / "chunkdb.snapshot", SerializeSnapshotGenerationRecord(2U), true, true);
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_FORK_CLOCK_ONCE");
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
    // A parent position cannot describe a table that dropped chunks at the cut.
    // A backup reserves its cut past revisions a crash may have lost, except
    // at the last one: nothing proves that cut, so its readers rebuild too.
    const bool last_revision = cut.revision == std::numeric_limits<std::uint64_t>::max() - 1U;
    manifest.lineage = TableLineage{old_epoch, cut.revision, discarded_chunks || last_revision};
    // A new epoch is no copy of a primary: the restored table takes writes.
    manifest.follower.reset();
    AtomicWrite(StoreManifestPath(directory), SerializeStoreManifest(manifest), true, true);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_TABLE_ONCE");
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
    // Transactions and follower APPLY can put one revision in several chunks.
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
            result.discarded_chunks = true;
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
        result.discarded_chunks = true;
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

std::vector<std::uint64_t> WalArchiveRestoreChain(const std::map<std::uint64_t, std::uint64_t>& seals,
    std::uint64_t anchor_ms, std::uint64_t selected_ms) {
    std::set<std::uint64_t> predecessors;
    for (const auto& [_, predecessor] : seals) {
        if (predecessor != 0U && !predecessors.insert(predecessor).second)
            throw std::runtime_error("WAL archive seal chain has a fork at " + WalArchiveRecordName(predecessor));
    }
    const auto first = seals.find(anchor_ms);
    if (first == seals.end())
        throw std::runtime_error("WAL archive backup anchor is missing: " + WalArchiveRecordName(anchor_ms));
    if (selected_ms != 0U && (selected_ms < anchor_ms || !seals.contains(selected_ms)))
        throw std::runtime_error("selected seal is outside the backup's WAL archive chain");
    std::vector<std::uint64_t> chain{anchor_ms};
    for (auto it = std::next(first); it != seals.end() && (selected_ms == 0U || it->first <= selected_ms); ++it) {
        if (it->second != chain.back())
            throw std::runtime_error("WAL archive seal chain has a gap or out-of-order predecessor at " +
                WalArchiveRecordName(it->first) + ": expected " + WalArchiveRecordName(chain.back()) +
                ", got " + (it->second == 0U ? "chain start" : WalArchiveRecordName(it->second)));
        chain.push_back(it->first);
    }
    return chain;
}

WalArchiveRevisionSeal SelectWalArchiveRevision(std::span<const WalArchiveRevisionSeal> positions, std::string_view table,
    std::uint64_t backup_revision, std::uint64_t requested_revision, std::uint64_t backup_floor) {
    std::optional<std::uint64_t> last_sealed;
    std::optional<WalArchiveRevisionSeal> selected;
    std::string_view ended;
    for (const auto& position : positions) {
        if (position.deletion_floor < backup_floor) continue;
        if (position.deletion_floor > backup_floor) {
            ended = "; tombstone compaction ended coverage; take a new backup";
            break;
        }
        if (last_sealed && position.revision < *last_sealed) {
            if (position.follower) {
                ended = "; follower progress regressed after restart; take a new backup";
                break;
            }
            throw std::runtime_error("WAL archive seal revision went backwards for '" + std::string(table) +
                "' at " + WalArchiveRecordName(position.captured_ms));
        }
        last_sealed = position.revision;
        if (!selected && requested_revision >= backup_revision && requested_revision <= position.revision)
            selected = position;
    }
    if (selected) return *selected;
    const auto range = last_sealed && *last_sealed >= backup_revision
        ? "available range [" + std::to_string(backup_revision) + ", " + std::to_string(*last_sealed) + "]"
        : "available range is empty (backup cut " + std::to_string(backup_revision) + ", last sealed revision " +
            (last_sealed ? std::to_string(*last_sealed) : "none") + ")";
    throw std::runtime_error("revision " + std::to_string(requested_revision) + " is outside the WAL archive range for '" +
        std::string(table) + "': " + range + std::string(ended));
}

namespace {
struct ArchiveRestorePoint {
    std::uint64_t seal_ms = 0U;
    std::optional<std::uint64_t> revision{};
    std::optional<std::uint64_t> until_ms{};
    std::string_view table{};
    BackupTestHook* hook = nullptr;
    // Restore the part of a commit whose other tables are left out.
    bool allow_split = false;
    ArchiveTxnReport* report = nullptr;
    // Receives the origin of a full restore before it is published.
    std::optional<ReplicationOrigin>* origin = nullptr;
};

struct ArchiveRestorePlan {
    WalArchiveRecord seal{};
    std::map<StoreId, std::map<std::string, WalArchiveFile>> files{};
    std::map<StoreId, WalArchiveTableEntry> scan_tables{};
    std::map<std::string, std::string> source_names{};
    std::vector<std::string> skipped{};
    std::vector<std::uint8_t> users{};
    std::vector<std::uint8_t> ledger{};
    ArchiveTxnCatalog txn_catalog{};
    ArchiveTxnReport txns{};
    // From the seals between the anchor and the last one that bounds a table:
    // their ID files, and the greatest transaction that they name.
    std::vector<WalArchiveFile> request_files{};
    std::uint64_t last_txn = 0U;
    void AddCommits(const WalArchiveCommits& commits) {
        request_files.insert(request_files.end(), commits.request_files.begin(), commits.request_files.end());
        last_txn = std::max({last_txn, commits.last_txn, commits.request_txn});
    }
};

WalArchiveRecord ReadArchiveSeal(const std::filesystem::path& path, const StoreId& directory, std::uint64_t stamp) {
    WalArchiveRecord record;
    try {
        record = ReadWalArchiveRecord(path);
    } catch (const std::runtime_error& error) {
        throw std::runtime_error("cannot read WAL archive seal " + path.string() + ": " + error.what());
    }
    if (record.directory != directory || record.captured_ms != stamp)
        throw std::runtime_error("WAL archive seal does not match its path: " + path.string());
    return record;
}

// With `first_named`, also finds the first seal of the chain that names each table.
std::vector<std::uint64_t> ReadArchiveChain(const std::filesystem::path& root, const StoreId& directory,
    const BackupRecord::ArchiveAnchor& anchor, std::uint64_t captured_ms,
    std::map<StoreId, std::uint64_t>* first_named = nullptr) {
    std::map<std::uint64_t, std::uint64_t> seals;
    for (const auto& name : ListBackupSourceDirectory(root)) {
        const auto stamp = ParseWalArchiveRecordName(name.string());
        if (!stamp) continue;
        const auto record = ReadArchiveSeal(root / name, directory, *stamp);
        if (record.chain != anchor.chain) continue;
        seals.emplace(*stamp, record.predecessor_ms);
        if (!first_named) continue;
        for (const auto& table : record.tables) {
            const auto [it, added] = first_named->try_emplace(table.epoch, *stamp);
            if (!added) it->second = std::min(it->second, *stamp);
        }
    }
    return WalArchiveRestoreChain(seals, anchor.seal, captured_ms);
}

WalArchiveRecord ReadAnchoredSeal(const std::filesystem::path& root, const StoreId& directory,
    const BackupRecord::ArchiveAnchor& anchor, std::uint64_t stamp, std::uint64_t predecessor) {
    const auto path = root / WalArchiveRecordName(stamp);
    auto record = ReadArchiveSeal(path, directory, stamp);
    // The backup anchor can follow a seal outside the restore chain.
    if (record.chain != anchor.chain || (predecessor != 0U && record.predecessor_ms != predecessor))
        throw std::runtime_error("WAL archive seal changed chains or predecessors: " + path.string());
    return record;
}

const BackupTableCut& SelectBackupTable(const BackupRecord& backup, std::string_view name) {
    if (name.empty()) {
        if (backup.tables.size() != 1U) throw std::invalid_argument("--until-revision requires --table when the backup does not contain exactly one table");
        return backup.tables.front();
    }
    const auto it = std::find_if(backup.tables.begin(), backup.tables.end(), [&](const auto& table) { return table.name == name; });
    if (it == backup.tables.end()) throw std::invalid_argument("the backup does not contain table '" + std::string(name) + "'");
    return *it;
}

// The tables that a commit can name, before the selection removes any.
ArchiveTxnCatalog ArchiveTxnCatalogOf(const WalArchiveRecord& seal) {
    ArchiveTxnCatalog catalog;
    catalog.last_txn = seal.commits.last_txn;
    for (const auto& table : seal.tables) {
        // The files of a dropped table do not make it part of the catalog.
        if (table.state == WalArchiveTableState::kDetached) continue;
        if (table.epoch == StoreId{}) catalog.unknown_epoch = true;
        else catalog.epochs.insert(table.epoch);
    }
    return catalog;
}

void RequireWholeTransactions(const std::set<std::uint64_t>& split, bool allow_split) {
    if (split.empty() || allow_split) return;
    std::string listed;
    std::size_t count = 0U;
    for (const auto txn : split) {
        if (++count > 10U) break;
        listed += (count == 1U ? "" : ", ") + std::to_string(txn);
    }
    if (split.size() > 10U) listed += ", ...";
    throw TableArgumentError("split_transactions", "the restore splits " + std::to_string(split.size()) +
        " transactions that also changed tables it leaves out (txn " + listed +
        "); restore all these tables at one point, or give --allow-split to restore this part anyway");
}

ArchiveRestorePlan ReadArchivePlan(const std::filesystem::path& archive, const StoreId& directory,
    const ArchiveRestorePoint& point, const BackupRecord& backup, const std::filesystem::path& backup_root) {
    const auto& anchor = backup.archive_anchor.value();
    ArchiveRestorePlan plan;
    const auto root = archive / WalArchiveDirectoryDirName(directory);
    std::map<StoreId, std::uint64_t> first_named;
    const auto chain = ReadArchiveChain(root, directory, anchor, point.seal_ms, &first_named);
    std::set<StoreId> selected_epochs;
    auto selected_stamp = chain.back();
    std::optional<WalArchiveRevisionSeal> selected_revision;
    if (point.revision) {
        const auto& base = SelectBackupTable(backup, point.table);
        const auto table_path = backup_root / "tables" / base.name;
        const auto manifest = ReadStoreManifest(table_path);
        if (!manifest) throw std::runtime_error("backup table manifest disappeared: " + table_path.string());
        const Geometry geometry(manifest->geometry, manifest->schema, *manifest->chunk_schema);
        const ChunkCoordinateIndex retained(table_path, geometry, base.epoch, true);
        std::vector<WalArchiveRevisionSeal> positions;
        std::uint64_t predecessor = 0U;
        for (const auto stamp : chain) {
            const auto record = ReadAnchoredSeal(root, directory, anchor, stamp, predecessor);
            predecessor = stamp;
            const auto entry = std::find_if(record.tables.begin(), record.tables.end(), [&](const auto& table) {
                return table.epoch == base.epoch && table.state == WalArchiveTableState::kSealed;
            });
            if (entry != record.tables.end())
                positions.push_back({stamp, *entry->revision, entry->deletion_floor, manifest->follower.has_value()});
        }
        selected_revision = SelectWalArchiveRevision(positions, base.name, base.revision, *point.revision,
            retained.retained_deletion_floor());
        selected_stamp = selected_revision->captured_ms;
        selected_epochs.insert(base.epoch);
    }
    const auto selected = std::lower_bound(chain.begin(), chain.end(), selected_stamp);
    const auto previous = selected == chain.begin() ? 0U : *std::prev(selected);
    plan.seal = ReadAnchoredSeal(root, directory, anchor, selected_stamp, previous);
    plan.txn_catalog = ArchiveTxnCatalogOf(plan.seal);
    for (const auto& [epoch, stamp] : first_named)
        if (stamp > selected_stamp) plan.txn_catalog.later.insert(epoch);
    if (selected_revision) {
        plan.txn_catalog.one_table = true;
        std::erase_if(plan.seal.tables, [&](const auto& table) { return !selected_epochs.contains(table.epoch); });
        if (plan.seal.tables.size() != 1U || plan.seal.tables.front().state != WalArchiveTableState::kSealed ||
            plan.seal.tables.front().revision != std::optional{selected_revision->revision})
            throw std::runtime_error("WAL archive seal changed the selected table position: " + WalArchiveRecordName(selected_stamp));
        plan.seal.tables.front().revision = point.revision;
    } else {
        for (const auto& table : plan.seal.tables)
            if (table.state == WalArchiveTableState::kSealed) selected_epochs.insert(table.epoch);
    }
    std::set<StoreId> boundary_epochs;
    std::uint64_t predecessor = 0U;
    for (const auto stamp : chain) {
        if (stamp > plan.seal.captured_ms) break;
        const auto record = ReadAnchoredSeal(root, directory, anchor, stamp, predecessor);
        predecessor = stamp;
        plan.AddCommits(record.commits);
        for (const auto& table : record.tables) {
            if (!selected_epochs.contains(table.epoch)) continue;
            for (const auto& file : table.files) {
                const auto [it, inserted] = plan.files[table.epoch].try_emplace(file.name, file);
                if (!inserted && it->second != file)
                    throw std::runtime_error("conflicting WAL archive inventory for " + file.name);
            }
        }
        if (stamp == anchor.seal) {
            for (const auto& table : record.tables)
                if (table.state != WalArchiveTableState::kDetached) boundary_epochs.insert(table.epoch);
        }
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
            if (backup.HasSkippedChunks(base->name))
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

ArchiveBaseDescriptor ReadArchivedBase(const std::filesystem::path& archive, const WalArchiveFile& file,
    const Geometry& geometry, const StoreId& epoch, const ChunkCoord& coord, std::uint64_t first) {
    std::vector<std::uint8_t> bytes(ArchiveBaseDescriptorBytes(geometry.dims()));
    if (file.size != bytes.size()) throw std::runtime_error("invalid archived WAL descriptor size: " + file.name);
    const auto input = OpenWalArchiveInventoryFile(archive, file);
    input->read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (!*input) throw std::runtime_error("cannot read archived WAL descriptor: " + file.name);
    try {
        auto descriptor = ParseArchiveBaseDescriptor(bytes, geometry.dims(), epoch, coord, first, kMaxChunkImageFileBytes);
        (void)geometry.LayoutAt(descriptor.base_schema);
        return descriptor;
    } catch (const std::invalid_argument& error) {
        throw std::runtime_error("invalid archived WAL descriptor " + file.name + ": " + error.what());
    }
}

using ArchiveFrameVisitor = std::function<void(const FeedFrameInfo&, std::span<const std::uint8_t>)>;

std::unique_ptr<SharedFileInput> VisitArchivedSegment(const std::filesystem::path& archive, const ArchivedSegment& segment,
    const Geometry& geometry, const ChunkCoord& coord, const StoreManifest& manifest, const ArchiveFrameVisitor& visit) {
    auto input = OpenWalArchiveInventoryFile(archive, *segment.file);
    try {
        const auto inspected = VisitWalStream(*input, segment.file->size, geometry, coord, manifest.store_id, manifest.features, visit);
        if (inspected.first != segment.first || inspected.last != segment.last)
            throw std::runtime_error("WAL range differs from its name");
    } catch (const std::runtime_error& error) {
        throw std::runtime_error("invalid archived WAL segment " + segment.file->name + ": " + error.what());
    }
    return input;
}

ChunkStateImage ReadArchiveJoinBase(const std::filesystem::path& archive, const ArchiveBaseDescriptor& base,
    const std::map<std::string, WalArchiveFile>& inventory, const Geometry& geometry, FeatureFlags features) {
    if (base.kind == ArchiveBaseKind::kImage) {
        auto name = ArchiveBaseFileName(base.coord, base.dims, base.first);
        name.replace(name.size() - 5U, 5U, ".chk");
        const auto listed = inventory.find(name);
        if (listed == inventory.end()) throw std::runtime_error("WAL archive does not list the pinned base image: " + name);
        if (listed->second.size != base.image_length)
            throw std::runtime_error("archived base image length does not match its descriptor: " + name);
        const auto input = OpenWalArchiveInventoryFile(archive, listed->second);
        std::vector<std::uint8_t> bytes(static_cast<std::size_t>(base.image_length));
        input->read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
        if (!*input) throw std::runtime_error("cannot read archived base image: " + name);
        auto state = ParseChunkImage(bytes, geometry, base.coord, base.epoch, features);
        ValidatePinnedArchiveBaseImage(base, {base.dims, base.epoch, base.coord, state.revision,
            state.commit_time_ms, state.schema_version}, bytes, kMaxChunkImageFileBytes);
        state.features = features;
        return state;
    }
    const auto schema = base.kind == ArchiveBaseKind::kNeverWritten ? 0U : base.base_schema;
    return {.payload = std::vector<std::uint8_t>(schema == 0U ? geometry.ChunkPayloadBytes() :
                geometry.LayoutAt(schema).payload_bytes(), 0U),
        .presence_bitmap = std::vector<std::uint8_t>(ChunkPresenceBitmapBytes(geometry), 0U),
        .revision = base.base_revision, .commit_time_ms = base.base_time_ms, .features = features,
        .vars = {}, .schema_version = schema, .chunk_columns = DefaultChunkColumnsAt(geometry, schema)};
}

ChunkStateImage ReplayArchiveJoin(std::istream& input, std::uint64_t length, const ArchiveBaseDescriptor& descriptor,
    const Geometry& geometry, ChunkStateImage state) {
    if (length > ChunkWalHeaderBytes(geometry.dims())) {
        const auto replay = ReplayWalStream(input, length, geometry, descriptor.coord, descriptor.epoch, state.features,
            state.revision, state.schema_version, &state.payload, &state.presence_bitmap, &state.vars, nullptr,
            &state.chunk_columns, {}, state.commit_time_ms);
        if (!replay.replayable || replay.tail_truncated_or_corrupt || !replay.vars_problem.empty() || replay.valid_end != length)
            throw std::runtime_error("cannot replay checked archive boundary for " +
                ArchiveBaseFileName(descriptor.coord, descriptor.dims, descriptor.first));
        state.revision = replay.revision;
        state.commit_time_ms = replay.commit_time_ms;
        state.schema_version = geometry.layout().schema().version;
    }
    NormalizeArchiveState(state, geometry);
    return state;
}

bool SameArchiveState(const ChunkStateImage& left, const ChunkStateImage& right) {
    const auto column_bytes = [](const auto& state) -> std::span<const std::uint8_t> {
        if (!state.chunk_columns) return {};
        return state.chunk_columns->bytes;
    };
    return left.revision == right.revision && left.commit_time_ms == right.commit_time_ms &&
        left.payload == right.payload && left.presence_bitmap == right.presence_bitmap && left.vars == right.vars &&
        std::ranges::equal(column_bytes(left), column_bytes(right));
}

std::pair<StoreManifest, std::vector<std::uint8_t>> ReadArchiveTableManifest(const std::filesystem::path& archive,
    const WalArchiveTableEntry& table) {
    const auto prefix = "table." + std::to_string(table.schema_version);
    auto bytes = ReadWalArchiveMetadata(archive, table.manifest, prefix, ".manifest", kStoreManifestMaxSize);
    auto manifest = ParseStoreManifest(bytes);
    if (manifest.store_id != table.epoch || manifest.schema.version != table.schema_version)
        throw std::runtime_error("WAL archive manifest has the wrong identity for '" + table.name + "'");
    return {std::move(manifest), std::move(bytes)};
}

// Visits the archived frames of one table above `base` and through `bound`.
void VisitArchivedFrames(const std::filesystem::path& archive, const StoreManifest& manifest,
    const std::map<std::string, WalArchiveFile>& files, std::uint64_t base, std::uint64_t bound,
    const std::function<void(const FeedFrameInfo&)>& visit) {
    const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    for (const auto& [name, file] : files) {
        if (!name.ends_with(".wal")) continue;
        const auto segment = ParseWalArchiveSegmentName(name, geometry.dims());
        if (!segment) throw std::runtime_error("invalid archived WAL name " + name);
        if (segment->last <= base || segment->first > bound) continue;
        (void)VisitArchivedSegment(archive, {&file, segment->first, segment->last}, geometry, segment->coord, manifest,
            [&](const FeedFrameInfo& frame, std::span<const std::uint8_t>) {
                if (frame.revision > base && frame.revision <= bound) visit(frame);
            });
    }
}

// Lowers the cuts of a seal restore until each commit is in all of its
// restored tables or in none. Another table of the seal can have been sealed
// before or after the commit.
void AlignSealCuts(ArchiveRestorePlan& plan, const std::filesystem::path& archive, const BackupRecord& backup) {
    ArchiveTxnLists lists;
    std::vector<ArchiveTxnTable> tables;
    std::vector<WalArchiveTableEntry*> entries;
    for (auto& entry : plan.seal.tables) {
        if (entry.state != WalArchiveTableState::kSealed) continue;
        const auto directory = archive / WalArchiveTableDirName(entry.epoch);
        const auto manifest = ReadArchiveTableManifest(directory, entry).first;
        ArchiveTxnTable table;
        table.epoch = entry.epoch;
        table.name = entry.name;
        table.cut = *entry.revision;
        table.sealed_txn = plan.seal.commits.last_txn;
        table.follower = manifest.follower.has_value();
        // No frame of a table without this feature names a transaction.
        if ((manifest.features.incompat & kFeatureCommitGroups) != 0U) {
            const auto base = std::find_if(backup.tables.begin(), backup.tables.end(),
                [&](const auto& cut) { return cut.epoch == entry.epoch; });
            VisitArchivedFrames(directory, manifest, plan.files[entry.epoch], base == backup.tables.end() ? 0U : base->revision,
                table.cut, [&](const FeedFrameInfo& frame) {
                    if (frame.txn) table.commits.push_back({frame.txn->id, frame.revision, lists.Intern(*frame.txn)});
                });
        }
        tables.push_back(std::move(table));
        entries.push_back(&entry);
    }
    plan.txns = AlignArchiveTxnCuts(plan.txn_catalog, tables);
    for (std::size_t i = 0U; i < tables.size(); ++i) entries[i]->revision = tables[i].cut;
}

struct TimeBackupTable {
    BackupTableCut cut{};
    std::uint64_t deletion_floor = 0U;
    std::uint64_t schema_version = 0U;
};

struct TimedTableFrontier {
    std::size_t record_index = 0U;
    std::uint64_t revision = 0U;
    std::uint64_t time_bound_ms = 0U;
    bool compacted = false;
};

std::vector<const WalArchiveTableEntry*> CatalogTablesAtTime(const WalArchiveRecord& record, std::string_view table) {
    std::vector<const WalArchiveTableEntry*> tables;
    for (const auto& entry : record.tables) {
        if (entry.state != WalArchiveTableState::kDetached && (table.empty() || table == entry.name)) tables.push_back(&entry);
    }
    return tables;
}

ArchiveRestorePlan ReadTimeArchivePlan(const std::filesystem::path& archive, const StoreId& directory,
    std::uint64_t until_ms, std::string_view table_name, const BackupRecord& backup,
    const std::filesystem::path& backup_root, std::uint64_t snapshot_time_ms) {
    if (!backup.archive_anchor || backup.archive_anchor->captured_through_ms == 0U)
        throw std::runtime_error("backup has no certified archive capture time; take a new BACKUP TO after a time seal");
    const auto& anchor = *backup.archive_anchor;
    const auto earliest = std::max(snapshot_time_ms, anchor.captured_through_ms);
    const auto root = archive / WalArchiveDirectoryDirName(directory);
    const auto chain = ReadArchiveChain(root, directory, anchor, 0U);

    std::map<StoreId, TimeBackupTable> bases;
    for (const auto& cut : backup.tables) {
        const auto path = backup_root / "tables" / cut.name;
        const auto manifest = ReadStoreManifest(path);
        if (!manifest) throw std::runtime_error("backup table manifest disappeared: " + path.string());
        const Geometry geometry(manifest->geometry, manifest->schema, *manifest->chunk_schema);
        const ChunkCoordinateIndex retained(path, geometry, cut.epoch, true);
        bases.emplace(cut.epoch, TimeBackupTable{cut, retained.retained_deletion_floor(), manifest->schema.version});
    }
    const auto base_for = [&](const StoreId& epoch) -> const TimeBackupTable& {
        static const TimeBackupTable empty;
        const auto found = bases.find(epoch);
        return found == bases.end() ? empty : found->second;
    };
    std::set<StoreId> anchor_epochs;
    std::map<StoreId, TimedTableFrontier> frontiers;
    std::vector<crypto::Sha256Digest> coverage;
    coverage.reserve(chain.size());
    const auto load = [&](std::size_t i) {
        return ReadAnchoredSeal(root, directory, anchor, chain[i], i == 0U ? 0U : chain[i - 1U]);
    };
    const auto after = std::upper_bound(chain.begin(), chain.end(), until_ms);
    const auto selected_index = after == chain.begin() ? chain.size() :
        static_cast<std::size_t>(std::distance(chain.begin(), after) - 1);
    const bool has_catalog_seal = selected_index < chain.size();
    auto catalog_seal = has_catalog_seal ? load(selected_index) : WalArchiveRecord{};
    for (auto& entry : catalog_seal.tables) std::vector<WalArchiveFile>{}.swap(entry.files);
    std::set<StoreId> selected_epochs;
    for (const auto* entry : CatalogTablesAtTime(catalog_seal, table_name)) selected_epochs.insert(entry->epoch);
    const auto compatible = [&](const WalArchiveTableEntry& entry) {
        const auto& base = base_for(entry.epoch);
        return entry.state == WalArchiveTableState::kSealed && entry.deletion_floor == base.deletion_floor &&
            *entry.revision >= base.cut.revision && entry.time_bound_ms != 0U;
    };
    const auto advance = [&](const WalArchiveTableEntry& entry, std::size_t i) {
        if (entry.state != WalArchiveTableState::kSealed) return;
        auto& frontier = frontiers[entry.epoch];
        if (entry.deletion_floor > base_for(entry.epoch).deletion_floor) frontier.compacted = true;
        if (frontier.compacted || !compatible(entry)) return;
        if (*entry.revision < frontier.revision || entry.time_bound_ms < frontier.time_bound_ms)
            throw std::runtime_error("WAL archive certified time frontier went backwards for '" + entry.name + "'");
        frontier = {i, *entry.revision, entry.time_bound_ms};
    };
    // Keep terminal frontiers only for the requested catalog. Save each
    // record's digest so an inventory read cannot see a different chain.
    for (std::size_t i = 0; i < chain.size(); ++i) {
        const auto record = load(i);
        if (!record.certified_time_bounds)
            throw std::runtime_error("WAL archive seal has no certified time bounds; take a new backup: " + WalArchiveRecordName(chain[i]));
        coverage.push_back(record.coverage.value());
        if (i == selected_index && record.coverage != catalog_seal.coverage)
            throw std::runtime_error("WAL archive seal changed while selecting a time cut");
        if (i == 0U)
            for (const auto* entry : CatalogTablesAtTime(record, {})) anchor_epochs.insert(entry->epoch);
        for (const auto& entry : record.tables)
            if (selected_epochs.contains(entry.epoch)) advance(entry, i);
    }
    const auto load_checked = [&](std::size_t i) {
        auto record = load(i);
        if (record.coverage != coverage[i]) throw std::runtime_error("WAL archive seal changed while selecting a time cut");
        return record;
    };
    const auto interval = [&](const WalArchiveRecord& record, std::size_t i, std::string* reason) {
        const auto lo = std::max(earliest, chain[i]);
        auto hi = i + 1U == chain.size() ? chain[i] : chain[i + 1U] - 1U;
        const auto tables = CatalogTablesAtTime(record, table_name);
        if (!table_name.empty() && tables.empty()) {
            if (reason) *reason = "table '" + std::string(table_name) + "' is absent at the catalog seal";
            return std::pair{lo, std::uint64_t{0U}};
        }
        for (const auto* entry : tables) {
            const auto position = frontiers.find(entry->epoch);
            const auto& base = base_for(entry->epoch);
            if (entry->state != WalArchiveTableState::kSealed || entry->deletion_floor != base.deletion_floor ||
                entry->schema_version < base.schema_version || (base.cut.name.empty() && anchor_epochs.contains(entry->epoch)) ||
                position == frontiers.end() || position->second.time_bound_ms == 0U || position->second.record_index < i) {
                if (reason) *reason = "no compatible time seal for table '" + entry->name + "' at the catalog cut";
                return std::pair{lo, std::uint64_t{0U}};
            }
            hi = std::min(hi, position->second.time_bound_ms - 1U);
        }
        return std::pair{lo, hi};
    };
    std::string unavailable;
    const auto [requested_lo, requested_hi] = has_catalog_seal ? interval(catalog_seal, selected_index, &unavailable) :
        std::pair{earliest, std::uint64_t{0U}};
    if (!has_catalog_seal || until_ms < requested_lo || until_ms > requested_hi) {
        // Report actual intervals, including holes, without retaining each
        // seal's catalog merely to format an out-of-range diagnostic.
        frontiers.clear();
        for (std::size_t i = 0; i < chain.size(); ++i) {
            const auto record = load_checked(i);
            for (const auto& entry : record.tables) advance(entry, i);
        }
        std::string message = "time " + std::to_string(until_ms) + " is outside the WAL archive range";
        if (!unavailable.empty()) message += ". " + unavailable;
        message += ". Available time range";
        std::optional<std::pair<std::uint64_t, std::uint64_t>> range;
        const auto append = [&] {
            message += " [" + std::to_string(range->first) + ", " + std::to_string(range->second) + "]";
        };
        for (std::size_t i = 0; i < chain.size(); ++i) {
            const auto [lo, hi] = interval(load_checked(i), i, nullptr);
            if (lo > hi) continue;
            if (range && lo - 1U == range->second) range->second = hi;
            else {
                if (range) append();
                range = std::pair{lo, hi};
            }
        }
        if (range) append();
        else message += " is empty (backup through " + std::to_string(earliest) + ")";
        throw std::runtime_error(message);
    }

    ArchiveRestorePlan plan;
    plan.seal = std::move(catalog_seal);
    plan.txn_catalog = ArchiveTxnCatalogOf(plan.seal);
    plan.txn_catalog.one_table = !table_name.empty();
    std::erase_if(plan.seal.tables, [&](const auto& entry) {
        return entry.state == WalArchiveTableState::kDetached || (!table_name.empty() && entry.name != table_name);
    });
    std::map<StoreId, std::map<std::uint64_t, std::string>> manifests;
    std::map<StoreId, std::uint64_t> certified_txns;
    std::size_t remaining = plan.seal.tables.size();
    for (std::size_t i = 0; i < chain.size() && (remaining != 0U || i <= selected_index); ++i) {
        auto record = load_checked(i);
        plan.AddCommits(record.commits);
        for (auto& entry : record.tables) {
            if (!selected_epochs.contains(entry.epoch) || plan.scan_tables.contains(entry.epoch)) continue;
            for (const auto& file : entry.files) {
                const auto [it, added] = plan.files[entry.epoch].try_emplace(file.name, file);
                if (!added && it->second != file) throw std::runtime_error("conflicting WAL archive inventory for " + file.name);
            }
            if (i < selected_index) continue;
            if (!entry.manifest.empty()) manifests[entry.epoch].try_emplace(entry.schema_version, entry.manifest);
            if (i <= frontiers.at(entry.epoch).record_index && compatible(entry) && entry.time_bound_ms > until_ms) {
                std::vector<WalArchiveFile>{}.swap(entry.files);
                certified_txns.emplace(entry.epoch, record.commits.last_txn);
                plan.scan_tables.emplace(entry.epoch, std::move(entry));
                --remaining;
            }
        }
    }
    if (remaining != 0U) throw std::runtime_error("WAL archive lost a selected time certificate");
    ArchiveTxnLists lists;
    std::vector<ArchiveTxnTable> cuts;
    std::vector<std::map<std::uint64_t, std::uint64_t>> schemas;
    for (const auto& entry : plan.seal.tables) {
        const auto& base = base_for(entry.epoch);
        if (backup.HasSkippedChunks(base.cut.name))
            throw std::runtime_error("WAL archive restore requires a complete backup of table '" + base.cut.name + "'");
        if (!base.cut.name.empty()) plan.source_names.emplace(base.cut.name, entry.name);
        const auto& bound = plan.scan_tables.at(entry.epoch);
        const auto table_archive = archive / WalArchiveTableDirName(entry.epoch);
        const auto manifest = ReadArchiveTableManifest(table_archive, bound).first;
        ArchiveTxnTable table;
        table.epoch = entry.epoch;
        table.name = entry.name;
        table.cut = *bound.revision;
        table.sealed_txn = certified_txns.at(entry.epoch);
        auto& first_revision_by_schema = schemas.emplace_back();
        VisitArchivedFrames(table_archive, manifest, plan.files[entry.epoch], base.cut.revision, *bound.revision,
            [&](const FeedFrameInfo& frame) {
                if (frame.commit_time_ms > until_ms) table.cut = std::min(table.cut, frame.revision - 1U);
                if (frame.txn) table.commits.push_back({frame.txn->id, frame.revision, lists.Intern(*frame.txn)});
                const auto [it, added] = first_revision_by_schema.try_emplace(frame.schema_version, frame.revision);
                if (!added) it->second = std::min(it->second, frame.revision);
            });
        cuts.push_back(std::move(table));
    }
    // A commit has one time in all its tables, so the cuts above rarely split
    // one. A lower revision with a later time or a table that is newer than
    // the catalog can.
    plan.txns = AlignArchiveTxnCuts(plan.txn_catalog, cuts);
    for (std::size_t i = 0U; i < cuts.size(); ++i) {
        auto& entry = plan.seal.tables[i];
        entry.revision = cuts[i].cut;
        auto schema = entry.schema_version;
        for (const auto& [version, revision] : schemas[i])
            if (revision <= cuts[i].cut) schema = std::max(schema, version);
        // A later manifest can omit columns that existed at the cut.
        // Use exactly the applied schema or refuse an uncertifiable result.
        if (entry.schema_version < schema) {
            const auto& options = manifests.at(entry.epoch);
            const auto found = options.find(schema);
            if (found == options.end())
                throw std::runtime_error("WAL archive has no manifest for the applied schema of '" + entry.name + "'");
            entry.schema_version = schema;
            entry.manifest = found->second;
        }
    }
    if (!plan.seal.users.empty()) plan.users = ReadWalArchiveMetadata(root, plan.seal.users, "users", "", kMaxUsersFileBytes);
    if (!plan.seal.ledger.empty()) plan.ledger = ReadWalArchiveMetadata(root, plan.seal.ledger, "migrations", "", kMaxMigrationRecordsBytes);
    return plan;
}

// Whether the restored tables hold the commit of an ID result. Otherwise a
// repeat would be told that a write was applied that the data does not have.
bool HoldsRequest(const ArchiveTxnCatalog& catalog, const std::map<StoreId, std::uint64_t>& cuts,
    const CommitGroupDecision& result) {
    bool changed = false;
    for (const auto& version : result.versions) {
        if (version.revision == 0U) continue;
        changed = true;
        if (const auto cut = cuts.find(version.table_epoch); cut != cuts.end()) {
            if (version.revision > cut->second) return false;
        } else if (catalog.one_table || ClassifyArchiveTxnAbsence(catalog, /*follower=*/false, result.txn,
                version.table_epoch) != ArchiveTxnAbsence::kWhole) {
            return false;
        }
    }
    return changed || (!catalog.one_table && result.txn <= catalog.last_txn);
}

// Replaces the transaction files of the private copy, still in the scope of
// the backup: the results of request IDs whose commits the final cuts hold, and
// a counter above every transaction that the backup and the seals name.
std::size_t RestoreTxnRequests(const std::filesystem::path& copy, const std::filesystem::path& archive,
    const DataDirManifest& directory, const ArchiveRestorePlan& plan, const std::vector<BackupTableCut>& tables,
    std::uint64_t point_ms) {
    std::map<StoreId, std::uint64_t> cuts;
    for (const auto& table : tables) cuts.emplace(table.epoch, table.revision);
    const auto& limits = plan.seal.commits;
    TxnRequestSelection selection(limits.request_window_ms, limits.request_max_bytes, point_ms);
    const auto select = [&](std::vector<std::uint8_t>&& record, CommitGroupDecision&& result) {
        if (HoldsRequest(plan.txn_catalog, cuts, result)) selection.Add(std::move(record), result);
    };
    const auto backed_up = TxnGroupJournal::Open(copy, directory.commit_owner, TxnGroupOpen::kSettled);
    (void)ReadTxnRequests(copy / kTxnRequestsFile, directory.data_dir_id, select);
    for (const auto& file : plan.request_files)
        (void)ReadWalArchiveRequests(archive / WalArchiveDirectoryDirName(directory.data_dir_id), file, directory.data_dir_id, select);
    const auto records = selection.Take();
    if (!directory.commit_owner) {
        if (!records.empty())
            throw std::runtime_error("the backup is older than the feature commit_groups and cannot take the results of "
                "request IDs in the archive; take a new backup");
        return 0U;
    }
    const auto last_txn = std::max(plan.last_txn, backed_up);
    if (last_txn == 0U) return 0U;
    const auto last_request = records.empty() ? std::uint64_t{0U}
        : ParseCommitGroupDecision(records.back(), directory.data_dir_id).txn;
    const auto files = BuildTxnGroupFiles(*directory.commit_owner, last_txn, last_request, records);
    if (files.requests.empty()) std::filesystem::remove(copy / kTxnRequestsFile);
    else AtomicWrite(copy / kTxnRequestsFile, files.requests, true, true);
    AtomicWrite(copy / kTxnGroupOwner, files.owner, true, true);
    AtomicWrite(copy / kTxnGroupFile, files.slot, true, true);
    return records.size();
}

enum class ArchiveReplayPhase { kVerifyAndAppend, kVerify, kAppend };

// The options of a catalog seal can be older than the shared durability log.
// Only a synced table gets that log and keeps it, so its mode was synced by then.
void RequireSyncedWrites(StoreManifest& manifest) {
    auto options = DecodeTableOptions(manifest.options);
    if (options.durability_mode != DurabilityMode::kRelaxed) return;
    options.durability_mode = DurabilityMode::kFsyncWal;
    manifest.options = EncodeTableOptions(options);
}

FeatureFlags RollForwardTable(const std::filesystem::path& copy, const std::filesystem::path& archive,
    const WalArchiveTableEntry& table, const std::map<std::string, WalArchiveFile>& inventory, std::uint64_t base_cut,
    bool revision_restore, const WalArchiveTableEntry* scan_table, ArchiveReplayPhase phase) {
    auto [manifest, bytes] = ReadArchiveTableManifest(archive, table);
    RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite, kKnownFeatures);
    if ((manifest.features.incompat & kFeatureTableLineage) == 0U)
        throw std::runtime_error("archive restore requires table_lineage for '" + table.name + "'");
    // The catalog seal can be older than the backup. A feature enabled between
    // them admits the frames of the backup's WALs. A table without a backup has
    // no manifest here yet.
    if (const auto backed_up = ReadStoreManifest(copy)) {
        const auto added = backed_up->features.incompat & ~manifest.features.incompat &
            (kFeatureWriteTags | kFeatureCommitGroups | kFeatureSharedDurabilityLog);
        if (added != 0U) {
            manifest.features.incompat |= added;
            if ((added & kFeatureCommitGroups) != 0U) manifest.commit_owner = backed_up->commit_owner;
            if ((added & kFeatureSharedDurabilityLog) != 0U) RequireSyncedWrites(manifest);
            bytes = SerializeStoreManifest(manifest);
        }
    }
    const auto cut = *table.revision;
    if (cut == std::numeric_limits<std::uint64_t>::max())
        throw std::overflow_error("restore fork revision has no successor");
    Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    const auto validation = scan_table && scan_table->manifest != table.manifest
        ? std::optional{ReadArchiveTableManifest(archive, *scan_table).first} : std::nullopt;
    const auto& scan_manifest = validation ? *validation : manifest;
    const Geometry scan_geometry(scan_manifest.geometry, scan_manifest.schema, *scan_manifest.chunk_schema);
    const auto scan_frame_features = scan_manifest.features.incompat &
        (kFeatureWriteTags | kFeatureCommitGroups | kFeatureSharedDurabilityLog);
    auto join_features = manifest.features;
    join_features.incompat |= scan_frame_features;
    // The catalog seal can be older than the feature that the frames need.
    const bool takes_txns = (manifest.features.incompat & kFeatureCommitGroups) != 0U;
    bool copied_write_tag = false, copied_marked_frame = false;
    const bool verify = phase != ArchiveReplayPhase::kAppend;
    const bool verify_inventory = verify && (revision_restore || scan_table != nullptr);
    const bool new_table = !std::filesystem::exists(copy);
    if (new_table) {
        if (revision_restore) throw std::runtime_error("restore copy is missing the backup of table '" + table.name + "'");
        if (manifest.lineage) throw std::runtime_error("archive table '" + table.name + "' needs a backup of its restored epoch");
        if (manifest.follower.value_or(0U) != 0U)
            throw std::runtime_error("archive follower '" + table.name + "' needs a backup of its base revision");
        EnsureDirectoryPathExists(copy, true);
        if (!ChunkCoordinateIndex::InitializeEmpty(copy, geometry, table.epoch))
            throw std::runtime_error("restore table coordinate inventory already exists");
        AtomicWrite(copy / "chunkdb.snapshot", SerializeSnapshotGenerationRecord(2U), true, true);
        AtomicWrite(copy / ".chunkdb.initialized", SerializeInitializedStoreMarker(), true, true);
        AtomicWrite(copy / "chunkdb.version", SerializeVersionClockRecord(1U), true, true);
    }
    const ChunkCoordinateIndex retained(copy, geometry, table.epoch, true);
    if (table.deletion_floor != retained.retained_deletion_floor())
        throw std::runtime_error("WAL archive tombstone compaction boundary differs from the backup of '" + table.name + "'; take a new backup");
    std::map<ChunkCoord, std::vector<ArchivedSegment>> chunks;
    for (const auto& [name, file] : inventory) {
        // The seal parser has checked every inventory kind. Only WALs and
        // descriptors additionally need to match this table's dimensions.
        if (name.ends_with(".manifest")) {
            if (verify_inventory) (void)OpenWalArchiveInventoryFile(archive, file);
            continue;
        }
        if (name.ends_with(".base")) {
            ChunkCoord coord{};
            std::uint64_t first = 0U;
            if (!ParseArchiveBaseFileName(name, geometry.dims(), &coord, &first) ||
                ArchiveBaseFileName(coord, geometry.dims(), first) != name)
                throw std::runtime_error("invalid archived WAL descriptor name " + name);
            if (verify_inventory) (void)ReadArchivedBase(archive, file, scan_geometry, table.epoch, coord, first);
            continue;
        }
        if (name.ends_with(".chk")) {
            if (verify_inventory) (void)OpenWalArchiveInventoryFile(archive, file);
            continue;
        }
        const auto segment = ParseWalArchiveSegmentName(name, geometry.dims());
        if (!segment) throw std::runtime_error("invalid archived WAL name " + name);
        const ArchivedSegment archived{&file, segment->first, segment->last};
        if (segment->last > base_cut && segment->first <= cut)
            chunks[segment->coord].push_back(archived);
        else if (verify_inventory)
            (void)VisitArchivedSegment(archive, archived, scan_geometry, segment->coord, scan_manifest, [](const auto&, auto) {});
    }
    for (auto& [_, segments] : chunks)
        std::sort(segments.begin(), segments.end(), [](const auto& left, const auto& right) { return left.first < right.first; });

    const auto walk_segments = [&](const ChunkCoord& coord, const std::vector<ArchivedSegment>& segments,
                                   const RecoveredWal& base, ChunkStateImage* join, const AtomicFileSink* sink) {
        auto latest = base.latest;
        std::optional<std::uint64_t> previous_last;
        for (const auto& segment : segments) {
            const auto descriptor_name = ArchiveBaseFileName(coord, geometry.dims(), segment.first);
            const auto listed = inventory.find(descriptor_name);
            if (listed == inventory.end()) throw std::runtime_error("WAL archive does not list " + descriptor_name);
            const auto descriptor = ReadArchivedBase(archive, listed->second, geometry, table.epoch, coord, segment.first);
            if (previous_last && segment.first <= *previous_last)
                throw std::runtime_error("overlapping or reordered WAL archive segments: " + segment.file->name);
            if (descriptor.base_revision > latest || (previous_last && descriptor.base_revision != *previous_last))
                throw std::runtime_error("WAL archive chunk chain has a gap before " + segment.file->name +
                    ": base revision " + std::to_string(descriptor.base_revision) + ", expected " +
                    std::to_string(previous_last.value_or(latest)));
            auto archived_base = descriptor.base_revision;
            std::uint64_t overlap_end = ChunkWalHeaderBytes(geometry.dims());
            const auto input = VisitArchivedSegment(archive, segment, scan_geometry, coord, scan_manifest,
                [&](const FeedFrameInfo& frame, std::span<const std::uint8_t> raw) {
                    if (frame.revision <= base_cut) {
                        if (frame.revision > latest)
                            throw std::runtime_error("backup is missing a frame at its cut");
                        archived_base = frame.revision;
                        overlap_end += raw.size();
                        return;
                    }
                    if (!previous_last && archived_base != base.latest)
                        throw std::runtime_error("archived base does not reach the backup chunk revision " + std::to_string(base.latest));
                    if (frame.revision > cut) return;
                    if (frame.revision <= latest) throw std::runtime_error("overlapping WAL archive revisions");
                    if (sink) {
                        // The new epoch drops this identity anyway.
                        if (frame.txn && !takes_txns) (*sink)(FrameWithoutCommitTxn(raw));
                        else (*sink)(raw);
                        if (frame.tag) copied_write_tag = true;
                        if ((raw[20U] & kWalFrameSharedDurability) != 0U) copied_marked_frame = true;
                    }
                    latest = frame.revision;
                });
            if (join) {
                NormalizeArchiveState(*join, geometry);
                const auto origin = ReadArchiveJoinBase(archive, descriptor, inventory, geometry, join_features);
                const auto overlap = ReplayArchiveJoin(*input, overlap_end, descriptor, geometry, origin);
                if (!SameArchiveState(*join, overlap))
                    throw std::runtime_error("archived chunk state differs at the replay boundary before " + segment.file->name);
                if (&segment != &segments.back())
                    *join = ReplayArchiveJoin(*input, segment.file->size, descriptor, geometry, origin);
            }
            previous_last = segment.last;
        }
    };

    std::map<ChunkCoord, RecoveredWal> bases;
    for (const auto& [coord, segments] : chunks) {
        const auto wal = ChunkWalPath(copy, geometry, coord);
        ChunkStateImage join;
        auto* join_state = verify ? &join : nullptr;
        const auto base = RecoverWal(wal, geometry, coord, table.epoch, manifest.features, retained, {}, /*allow_missing=*/true,
            join_state);
        bases.emplace(coord, base);
        // A later time certificate can validate tagged or grouped frames
        // beyond the catalog seal. Use its admission only for the archived
        // side of the join.
        if (join_state) join_state->features.incompat |= scan_frame_features;
        if (verify) walk_segments(coord, segments, base, join_state, nullptr);
    }
    if (phase == ArchiveReplayPhase::kVerify) return manifest.features;

    for (const auto& [coord, segments] : chunks) {
        const auto wal = ChunkWalPath(copy, geometry, coord);
        const auto& base = bases.at(coord);
        AtomicWriteStream(wal, [&](const AtomicFileSink& sink) {
            if (base.bytes == 0U) {
                sink(BuildWalHeader(coord, table.epoch, manifest.features, geometry.dims()));
            } else {
                SharedFileInput input(wal);
                if (!input) throw std::runtime_error("cannot reopen restored WAL");
                CopyWalPrefix(input, base.bytes, sink);
            }
            walk_segments(coord, segments, base, nullptr, &sink);
        }, true, true);
    }
    if (copied_write_tag && (manifest.features.incompat & kFeatureWriteTags) == 0U) {
        manifest.features.incompat |= kFeatureWriteTags;
        bytes = SerializeStoreManifest(manifest);
    }
    if (copied_marked_frame && (manifest.features.incompat & kFeatureSharedDurabilityLog) == 0U) {
        manifest.features.incompat |= kFeatureSharedDurabilityLog;
        RequireSyncedWrites(manifest);
        bytes = SerializeStoreManifest(manifest);
    }
    if ((manifest.features.incompat & kFeatureSharedDurabilityLog) != 0U) {
        // The log of the backup certifies the marked frames through its own cut.
        // The next open would drop all later ones as an unmatched tail.
        const auto log_dir = copy / kSharedDurabilityDirectory;
        std::filesystem::remove_all(log_dir);
        const auto log = BuildMaterializedDurabilityCut(table.epoch, geometry.dims(), cut, 2U);
        EnsureDirectoryPathExists(log_dir, true);
        AtomicWrite(log_dir / log.segment_name, log.segment, true, true);
        AtomicWrite(log_dir / kSharedDurabilitySettled, log.settled, true, true);
        AtomicWrite(copy / "chunkdb.snapshot", SerializeSnapshotGenerationRecord(2U), true, true);
    }
    AtomicWrite(StoreManifestPath(copy), bytes, true, true);
    // Owner restore validates this staged inventory before rebinding epochs.
    // It needs a checked ceiling above the rolled-forward cut.
    const auto clock = copy / "chunkdb.version";
    std::uint64_t ceiling = 0U;
    if (!new_table && !TryParseVersionClockRecord(LoadFile(clock), &ceiling))
        throw std::runtime_error("invalid backed-up revision clock for '" + table.name + "'");
    if (ceiling <= cut)
        AtomicWrite(clock, SerializeVersionClockRecord(cut + 1U), true, true);
    return manifest.features;
}

// An outer guard grants permission to restart the revision restore at this
// destination. Ordinary restore keeps its own signature and publication path.
constexpr std::string_view kRevisionRestoreClaim = "chunkdb archive revision restore\n";
struct InstalledArchiveRestore {
    crypto::Sha256Digest seal{};
    crypto::Sha256Digest request{};
    crypto::Sha256Digest output{};
};
struct RevisionRestoreClaim {
    std::map<std::string, CommitOwnerNativeIdentity> entries{};
    bool installed = false;
    std::optional<InstalledArchiveRestore> identity{};
};

constexpr std::size_t kRestoreClaimMaxBytes = 4096U;

std::vector<std::uint8_t> EncodeRevisionRestoreClaim(const RevisionRestoreClaim& claim) {
    std::vector<std::uint8_t> bytes(kRevisionRestoreClaim.begin(), kRevisionRestoreClaim.end());
    bytes.push_back(claim.identity ? 3U : 0U);
    if (claim.identity) {
        for (const auto* digest : {&claim.identity->seal, &claim.identity->request, &claim.identity->output})
            bytes.insert(bytes.end(), digest->begin(), digest->end());
    }
    for (const auto& [name, identity] : claim.entries) {
        if (name.empty() || name.size() > 255U) throw std::runtime_error("invalid revision restore entry name");
        bytes.push_back(static_cast<std::uint8_t>(name.size()));
        bytes.insert(bytes.end(), name.begin(), name.end());
        WriteLe64(bytes, identity.volume);
        bytes.insert(bytes.end(), identity.file.begin(), identity.file.end());
    }
    WriteLe32(bytes, Crc32(bytes));
    if (bytes.size() > kRestoreClaimMaxBytes) throw std::runtime_error("revision restore claim is too large");
    return bytes;
}

std::optional<RevisionRestoreClaim> ReadRevisionRestoreClaim(const std::filesystem::path& target) {
    const auto path = target / kRestoreIncompleteName;
    if (std::filesystem::symlink_status(path).type() == std::filesystem::file_type::not_found) return std::nullopt;
    const auto input = OpenBackupSourceFile(path);
    std::vector<std::uint8_t> bytes(kRestoreClaimMaxBytes + 1U);
    input->read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (input->bad()) throw std::runtime_error("cannot read incomplete restore guard: " + path.string());
    bytes.resize(static_cast<std::size_t>(input->gcount()));
    if (bytes.size() < kRevisionRestoreClaim.size() || !std::equal(kRevisionRestoreClaim.begin(), kRevisionRestoreClaim.end(), bytes.begin()))
        return std::nullopt;
    if (bytes.size() <= kRevisionRestoreClaim.size() + 4U || bytes.size() > kRestoreClaimMaxBytes ||
        Crc32(bytes.data(), bytes.size() - 4U) != ReadLe32(bytes, bytes.size() - 4U))
        throw std::runtime_error("damaged revision restore ownership claim: " + path.string());
    const auto end = bytes.size() - 4U;
    auto at = kRevisionRestoreClaim.size();
    const auto installed = bytes[at++];
    if (installed > 3U) throw std::runtime_error("invalid revision restore claim state: " + path.string());
    RevisionRestoreClaim claim{.installed = installed != 0U};
    if (installed == 2U) {
        if (end - at < crypto::Sha256Digest{}.size()) throw std::runtime_error("truncated time restore request identity: " + path.string());
        at += crypto::Sha256Digest{}.size();
    } else if (installed == 3U) {
        auto& identity = claim.identity.emplace();
        for (auto* digest : {&identity.seal, &identity.request, &identity.output}) {
            if (end - at < digest->size()) throw std::runtime_error("truncated archive restore identity: " + path.string());
            std::copy_n(bytes.data() + at, digest->size(), digest->begin());
            at += digest->size();
        }
    }
    while (at < end) {
        const auto name_size = bytes[at++];
        CommitOwnerNativeIdentity identity;
        if (name_size == 0U || end - at < name_size + 8U + identity.file.size())
            throw std::runtime_error("truncated revision restore ownership claim: " + path.string());
        const std::string name(reinterpret_cast<const char*>(bytes.data() + at), name_size);
        at += name_size;
        identity.volume = ReadLe64(bytes, at);
        at += 8U;
        std::copy_n(bytes.data() + at, identity.file.size(), identity.file.begin());
        at += identity.file.size();
        if (!claim.entries.emplace(name, identity).second)
            throw std::runtime_error("duplicate revision restore ownership entry: " + path.string());
    }
    return claim;
}

CommitOwnerNativeIdentity RevisionRestoreIdentity(const std::filesystem::path& path) {
#ifdef _WIN32
    struct Handle {
        HANDLE value = INVALID_HANDLE_VALUE;
        ~Handle() { if (value != INVALID_HANDLE_VALUE) CloseHandle(value); }
    } handle{CreateFileW(path.c_str(), FILE_READ_ATTRIBUTES, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        nullptr, OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr)};
    if (handle.value == INVALID_HANDLE_VALUE)
        throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "cannot open restore entry " + path.string());
    FILE_ATTRIBUTE_TAG_INFO attributes{};
    if (!GetFileInformationByHandleEx(handle.value, FileAttributeTagInfo, &attributes, sizeof(attributes)))
        throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "cannot identify restore entry " + path.string());
    if ((attributes.FileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DEVICE)) != 0U)
        throw std::runtime_error("cannot identify unsafe restore entry " + path.string());
    return ReadCommitOwnerNativeIdentity(handle.value);
#else
    struct stat status{};
    if (::lstat(path.c_str(), &status) != 0)
        throw std::system_error(errno, std::generic_category(), "cannot identify restore entry " + path.string());
    if (!S_ISDIR(status.st_mode) && !S_ISREG(status.st_mode))
        throw std::runtime_error("cannot identify unsafe restore entry " + path.string());
    CommitOwnerNativeIdentity identity{.volume = static_cast<std::uint64_t>(status.st_dev)};
    const auto inode = static_cast<std::uint64_t>(status.st_ino);
    for (std::size_t i = 0; i < sizeof(inode); ++i) identity.file[i] = static_cast<std::uint8_t>(inode >> (8U * i));
    return identity;
#endif
}

void RequireRevisionRestoreIdentity(const RevisionRestoreClaim& claim, const std::filesystem::path& path) {
    const auto it = claim.entries.find(path.filename().string());
    if (it == claim.entries.end() || it->second != RevisionRestoreIdentity(path))
        throw std::runtime_error("cannot verify ownership of incomplete restore entry " + path.string());
}

void WriteRevisionRestoreClaim(const std::filesystem::path& target, const RevisionRestoreClaim& claim) {
    // Temporary writes stay in the lock directory. An interrupted update
    // leaves either the prior guard or the new one at the destination.
    const auto next = target / kProcessLockDirName / "restore-claim.next";
    const auto guard = target / kRestoreIncompleteName;
    AtomicWrite(next, EncodeRevisionRestoreClaim(claim), true, true);
#ifdef _WIN32
    if (!MoveFileExW(next.c_str(), guard.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH))
        throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "cannot replace revision restore guard");
#else
    std::filesystem::rename(next, guard);
#endif
    SyncDirectoryPath(target);
    SyncDirectoryPath(next.parent_path());
}

struct RevisionRestoreDestination {
    std::unique_ptr<ProcessLock> lock{};
    RevisionRestoreClaim claim{};
};

struct PrivateRestoreCleanup {
    const std::filesystem::path& path;
    bool released = false;
    ~PrivateRestoreCleanup() { if (!released) RemoveBackupStaging(path); }
};

// Keep ownership outside the strict backup inventory. A copied marker or
// a directory moved from another target cannot authorize removal.
std::vector<std::uint8_t> StreamInputOwner(const std::filesystem::path& scratch,
    const crypto::Sha256Digest& target, const std::filesystem::path& input) {
    std::vector<std::uint8_t> bytes{'C', 'K', 'B', 'U'};
    bytes.insert(bytes.end(), target.begin(), target.end());
    const auto operation = scratch.filename().string();
    bytes.insert(bytes.end(), operation.begin(), operation.end());
    for (const auto& path : {scratch, input}) {
        RequirePlainPath(path, true);
        const auto identity = RevisionRestoreIdentity(path);
        WriteLe64(bytes, identity.volume);
        bytes.insert(bytes.end(), identity.file.begin(), identity.file.end());
    }
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

void ReclaimStreamInputs(const std::filesystem::path& source, const std::filesystem::path& parent,
    const std::string& prefix, const crypto::Sha256Digest& target) {
    std::vector<std::filesystem::path> candidates;
    for (const auto& entry : backup_detail::DirectoryEntries(parent)) {
        const auto name = entry.path().filename().string();
        if (name.starts_with(prefix) && name.size() == prefix.size() + 32U &&
            name.find_first_not_of("0123456789abcdef", prefix.size()) == std::string::npos)
            candidates.push_back(entry.path());
    }
    for (const auto& scratch : candidates) {
        RequireDisjointBackupPaths(source, scratch);
        RequirePlainPath(scratch, true);
        const auto owner = scratch / "owner";
        const auto input = scratch / "input";
        const auto removing = scratch / "removing";
        const bool moved = std::filesystem::symlink_status(removing).type() != std::filesystem::file_type::not_found;
        // A crash before publication of the owner or after deletion of
        // the payload may leave a shell that cannot authorize any removal.
        if (std::filesystem::symlink_status(owner).type() == std::filesystem::file_type::not_found ||
            (!moved && std::filesystem::symlink_status(input).type() == std::filesystem::file_type::not_found)) {
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "unclaimed backup stream workspace retained",
                {{"path", scratch.string()}});
            continue;
        }
        const auto& payload = moved ? removing : input;
        const auto expected = StreamInputOwner(scratch, target, payload);
        if (LoadFile(owner, expected.size()) != expected)
            throw std::runtime_error("unverified backup stream temporary copy retained: " + scratch.string());
        {
            // The creating restore holds this OS lock before the marker
            // becomes visible. A live owner or an uncertain lock stops retry.
            RequirePlainPath(scratch / kProcessLockDirName, true);
            RequirePlainPath(scratch / kProcessLockDirName / "writer.lock");
            ProcessLock lock(scratch);
            if (StreamInputOwner(scratch, target, payload) != expected || LoadFile(owner, expected.size()) != expected)
                throw std::runtime_error("backup stream temporary copy changed: " + scratch.string());
            for (const auto& name : ListBackupSourceDirectory(scratch)) {
                if (name != "owner" && name != payload.filename() && name != kProcessLockDirName)
                    throw std::runtime_error("unexpected entry in backup stream temporary directory: " + scratch.string());
            }
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "removing interrupted backup stream input",
                {{"path", scratch.string()}});
            if (!moved) ExclusiveMove(input, removing);
            if (StreamInputOwner(scratch, target, removing) != expected)
                throw std::runtime_error("backup stream temporary copy changed during cleanup: " + removing.string());
            SyncDirectoryPath(scratch);
            if (const auto error = RemoveBackupTemporaryTree(removing))
                throw std::system_error(error, "cannot remove interrupted backup stream input " + scratch.string());
            SyncDirectoryPath(scratch);
        }
        RemoveBackupStaging(scratch);
    }
}

// Publish each newly created ancestor with its sync debt already in it.
// On retry this stops at the first existing ancestor with no restore debt.
void EnsureRestoreParent(const std::filesystem::path& directory) {
    constexpr std::string_view marker_name = ".chunkdb.restore-parent";
    const auto marker = directory / marker_name;
    const auto status = std::filesystem::symlink_status(directory);
    const bool create = status.type() == std::filesystem::file_type::not_found;
    if (!create && !std::filesystem::is_directory(status))
        throw std::runtime_error("restore parent is not a directory: " + directory.string());
    if (!create && std::filesystem::symlink_status(marker).type() == std::filesystem::file_type::not_found) return;
    const auto parent = directory.parent_path();
    if (parent.empty() || parent == directory) throw std::runtime_error("cannot create or repair restore root: " + directory.string());
    EnsureRestoreParent(parent);
    if (create) {
        const auto scratch = parent / (".chunkdb.restore-parent." + StoreIdHex(NewStoreId()));
        if (!CreateOwnerOnlyDirectory(scratch)) throw std::runtime_error("restore parent staging directory already exists");
        PrivateRestoreCleanup cleanup{scratch};
        if (!PublishNewFile(scratch / marker_name, {'C', 'K', 'R', 'P'}))
            throw std::runtime_error("restore parent staging directory is already owned");
        SyncDirectoryPath(scratch);
        ExclusiveMove(scratch, directory);
        cleanup.released = true;
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_DIR_CREATE_BEFORE_PARENT_SYNC_ONCE"))
            throw std::runtime_error("injected directory durability failure before parent sync: " + directory.string());
    }
    {
        const auto input = OpenBackupSourceFile(marker);
        std::array<char, 4U> bytes{};
        input->read(bytes.data(), static_cast<std::streamsize>(bytes.size()));
        if (!*input || bytes != std::array{'C', 'K', 'R', 'P'} || input->peek() != std::char_traits<char>::eof() || input->bad())
            throw std::runtime_error("invalid restore parent sync marker: " + marker.string());
    }
    SyncDirectoryPath(parent);
    RemoveBackupSourceFiles(directory, {std::filesystem::path(marker_name)});
}

void RemoveOwnedRestoreEntry(const std::filesystem::path& path, const RevisionRestoreClaim& claim,
    BackupTestHook* hook) {
    RequireRevisionRestoreIdentity(claim, path);
    const auto cleanup = path.parent_path().parent_path() / (".chunkdb.restore-cleanup." + StoreIdHex(NewStoreId()));
    if (!CreateOwnerOnlyDirectory(cleanup)) throw std::runtime_error("restore cleanup directory already exists");
    SyncParentDirectory(cleanup);
    const auto moved = cleanup / path.filename();
    if (hook) hook->Run(BackupTestHook::Point::kBeforeRestoreCleanupMove, path.filename().string(), 0U);
    ExclusiveMove(path, moved);
    try {
        RequireRevisionRestoreIdentity(claim, moved);
    } catch (const std::runtime_error& mismatch) {
        // Put a foreign object back only if the original name is vacant.
        // If the move fails, preserve it under the private cleanup name.
        try {
            ExclusiveMove(moved, path);
        } catch (const std::system_error& failure) {
            throw std::runtime_error(std::string(mismatch.what()) + ". Preserved entry at " + moved.string() + ". " + failure.what());
        }
        SyncDirectoryPath(path.parent_path());
        SyncDirectoryPath(cleanup);
        std::filesystem::remove(cleanup);
        throw;
    }
    SyncDirectoryPath(cleanup);
    SyncDirectoryPath(path.parent_path());
    if (const auto error = RemoveBackupTemporaryTree(moved))
        throw std::system_error(error, "cannot remove owned restore entry " + moved.string());
    std::filesystem::remove(cleanup);
}

RevisionRestoreDestination GuardRevisionRestore(const std::filesystem::path& backup, const std::filesystem::path& target,
    BackupTestHook* hook) {
    if (!ReadRevisionRestoreClaim(target)) {
        const bool was_empty = RequireBackupTarget(backup, target);
        EnsureRestoreParent(target.parent_path());
        const auto claim = target.parent_path() / (".chunkdb.restore-claim." + StoreIdHex(NewStoreId()));
        if (!CreateOwnerOnlyDirectory(claim)) throw std::runtime_error("restore claim directory already exists");
        PrivateRestoreCleanup cleanup{claim};
        if (!PublishNewFile(claim / kRestoreIncompleteName, EncodeRevisionRestoreClaim({})))
            throw std::runtime_error("restore claim directory is already owned");
        PublishFreshTableRestore(claim, target, was_empty);
        cleanup.released = true;
    }
    auto lock = std::make_unique<ProcessLock>(target);
    // A concurrent invocation may have completed between the first check and the lock.
    auto claim = ReadRevisionRestoreClaim(target);
    if (!claim) throw std::runtime_error("restore destination has already been completed");
    EnsureRestoreParent(target.parent_path());
    SyncDirectoryPath(target.parent_path());
    std::vector<std::filesystem::path> owned;
    for (const auto& name : ListBackupSourceDirectory(target)) {
        if (name == kRestoreIncompleteName || name == kProcessLockDirName) continue;
        owned.push_back(target / name);
        RequireRevisionRestoreIdentity(*claim, owned.back());
    }
    if (claim->installed) {
        if (owned.size() != claim->entries.size()) throw std::runtime_error("installed restore is missing an owned entry");
        SyncDirectoryPath(target);
        return {std::move(lock), std::move(*claim)};
    }
    for (const auto& path : owned) RemoveOwnedRestoreEntry(path, *claim, hook);
    SyncDirectoryPath(target);
    return {std::move(lock), {}};
}

void StageRevisionRestore(const std::filesystem::path& target, const std::filesystem::path& private_copy,
    RevisionRestoreClaim& claim) {
    const auto scratch = target.parent_path() / (".chunkdb.restore-work." + StoreIdHex(NewStoreId()));
    if (!CreateOwnerOnlyDirectory(scratch)) throw std::runtime_error("restore workspace directory already exists");
    PrivateRestoreCleanup cleanup{scratch};
    if (!PublishNewFile(scratch / kRestoreIncompleteName, BackupGuardBytes(kRestoreIncompleteName)))
        throw std::runtime_error("restore workspace directory is already owned");
    claim.entries.emplace(private_copy.filename().string(), RevisionRestoreIdentity(scratch));
    WriteRevisionRestoreClaim(target, claim);
    ExclusiveMove(scratch, private_copy);
    cleanup.released = true;
}

struct BackupRestoreResult {
    std::vector<std::string> skipped{};
    std::vector<BackupTableCut> tables{};
};

crypto::Sha256Digest ArchiveRestoreRequestIdentity(const BackupRecord& record, const std::filesystem::path& backup,
    const std::filesystem::path& archive, const ArchiveRestorePoint& point, const crypto::Sha256Digest& seal) {
    auto bytes = SerializeBackupRecord(record);
    bytes.insert(bytes.end(), seal.begin(), seal.end());
    bytes.push_back(static_cast<std::uint8_t>((point.until_ms ? 1U : 0U) | (point.allow_split ? 2U : 0U)));
    WriteLe64(bytes, point.until_ms ? *point.until_ms : point.revision.value());
    for (const auto& path : {backup, archive}) {
        const auto name = path.generic_u8string();
        WriteLe64(bytes, name.size());
        bytes.insert(bytes.end(), name.begin(), name.end());
    }
    bytes.insert(bytes.end(), point.table.begin(), point.table.end());
    return crypto::Sha256Of(bytes);
}

crypto::Sha256Digest InstalledArchiveRestoreOutput(const std::filesystem::path& root, std::vector<BackupTableCut>* result = nullptr) {
    const auto directory = ReadDataDirManifest(root);
    if (!directory) throw BackupPublicationUnknownError("installed restore is missing its directory manifest");
    crypto::Sha256 digest;
    digest.Update(crypto::Sha256Of(SerializeDataDirManifest(*directory)));
    const auto tables_dir = root / "tables";
    auto names = ListBackupSourceDirectory(tables_dir);
    std::sort(names.begin(), names.end());
    for (const auto& entry : names) {
        const auto name = entry.string();
        if (!IsTableDirectoryName(name)) throw BackupPublicationUnknownError("unexpected table in installed restore: " + name);
        const auto table = ReadStoreManifest(tables_dir / entry);
        if (!table || !table->lineage) throw BackupPublicationUnknownError("installed restore is missing lineage for '" + name + "'");
        const auto size = static_cast<std::uint8_t>(name.size());
        digest.Update(std::span(&size, 1U));
        digest.Update(name);
        digest.Update(crypto::Sha256Of(SerializeStoreManifest(*table)));
        if (result) result->push_back({name, table->store_id, table->lineage->fork_revision});
    }
    return digest.Finish();
}

// What a restore needs of a backed-up table besides sound files.
void RequireRestorableTable(const std::filesystem::path& backup, const BackupTableCut& cut) {
    const auto manifest = ReadStoreManifest(backup / "tables" / cut.name);
    if (!manifest || (manifest->features.incompat & kFeatureTableLineage) == 0U)
        throw FeatureAdmissionError("feature_disabled", "table_lineage",
            "restore requires table_lineage on backed-up tables; enable it on the source and create another backup");
    if (cut.revision == std::numeric_limits<std::uint64_t>::max())
        throw std::overflow_error("restore fork revision has no successor");
    RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite, kKnownFeatures);
}

void RequireSoundStorage(const std::filesystem::path& backup) {
    std::ostringstream findings;
    const auto verified = VerifyDataDirectory(backup, findings);
    if (verified.errors != 0U) throw std::runtime_error("backup storage verification failed: " + findings.str());
}

void RequireNoInterruptedRestore(const std::filesystem::path& parent) {
    for (const auto& entry : backup_detail::DirectoryEntries(parent))
        if (entry.path().filename().string().rfind(".chunkdb.restore.", 0U) == 0U)
            throw std::runtime_error("an interrupted restore temporary copy remains: " + entry.path().string());
}

void RestoreBackupStream(const std::filesystem::path& stream, const std::filesystem::path& destination,
    const ArchiveRestorePoint& point);

// A stream restore passes whether the destination existed before it unpacked
// its input. Otherwise the check here is the first look at the destination.
BackupRestoreResult RestoreBackupImpl(const std::filesystem::path& source, const std::filesystem::path& destination,
    const std::filesystem::path& archive, const ArchiveRestorePoint& point, bool destination_existed = true) {
    const bool revision_restore = point.revision.has_value();
    const bool guarded_restore = revision_restore || point.until_ms.has_value();
    if (std::filesystem::is_regular_file(source)) {
        if (!archive.empty()) throw std::invalid_argument("archive restore requires a directory backup from BACKUP TO");
        RestoreBackupStream(source, destination, point);
        return {};
    }
    bool was_empty = false;
    if (guarded_restore) RequireDisjointBackupPaths(source, destination);
    else was_empty = RequireBackupTarget(source, destination) && destination_existed;
#ifdef _WIN32
    const auto backup = CanonicalBackupPath(source);
#else
    const auto backup = std::filesystem::canonical(source);
#endif
    const auto target = CanonicalBackupPath(destination);
    const auto source_record = ReadBackupRecord(backup);
    // Before the destination is claimed, because no other archive can help.
    if (!archive.empty() && !source_record.archive_anchor)
        throw std::runtime_error("backup has no WAL archive chain anchor: it was taken before the first seal, or on a "
            "member of a replication group, which never archives");
    RevisionRestoreDestination revision_destination;
    if (guarded_restore) {
        RequireDisjointBackupPaths(archive, target);
        revision_destination = GuardRevisionRestore(backup, target, point.hook);
    }
    if (revision_destination.claim.installed) {
        const auto& identity = revision_destination.claim.identity;
        if (!identity || ArchiveRestoreRequestIdentity(source_record, backup, archive, point, identity->seal) != identity->request)
            throw BackupPublicationUnknownError("destination has an installed restore from a different or unidentified request; installed files were preserved");
        BackupRestoreResult result;
        if (InstalledArchiveRestoreOutput(target, &result.tables) != identity->output)
            throw BackupPublicationUnknownError("installed restore catalog identity changed; installed files were preserved");
        CompleteBackupGuard(target, kRestoreIncompleteName, "RESTORE", BackupGuardSyncFailure::kPreserve, point.hook);
        return result;
    }
    std::uint64_t snapshot_time_ms = 0U;
    ValidateBackupInventory(backup, source_record, point.until_ms ? &snapshot_time_ms : nullptr);
    auto record = source_record;
    std::optional<ArchiveRestorePlan> archive_plan;
    if (!archive.empty()) {
        if (!guarded_restore) RequireBackupTarget(archive, target);
        if (point.hook) point.hook->Run(BackupTestHook::Point::kBeforeRestoreManifestRead, {}, 0U);
        const auto manifest = ReadDataDirManifest(backup);
        if (!manifest) throw std::runtime_error("backup data-directory manifest disappeared: " + DataDirManifestPath(backup).string());
        archive_plan = point.until_ms ? ReadTimeArchivePlan(archive, manifest->data_dir_id, *point.until_ms,
            point.table, source_record, backup, snapshot_time_ms) : ReadArchivePlan(archive, manifest->data_dir_id, point, source_record, backup);
        if (!guarded_restore) AlignSealCuts(*archive_plan, archive, source_record);
        // The plan rejected skipped chunks in every table it will restore.
        record.skipped.clear();
        RequireWholeTransactions(archive_plan->txns.split, point.allow_split);
    }
    for (const auto& cut : source_record.tables) {
        if (archive_plan && !archive_plan->source_names.contains(cut.name)) continue;
        RequireRestorableTable(backup, cut);
    }
    RequireSoundStorage(backup);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_VERIFY_ONCE");
    const auto staging_parent = guarded_restore ? target : target.parent_path();
    if (!guarded_restore) {
        EnsureRestoreParent(staging_parent);
        RequireNoInterruptedRestore(staging_parent);
    }
    const auto temporary = staging_parent / (".chunkdb.restore." + StoreIdHex(NewStoreId()));
    if (guarded_restore) StageRevisionRestore(target, temporary, revision_destination.claim);
    else if (!CreateOwnerOnlyDirectory(temporary)) throw std::runtime_error("restore temporary directory already exists");
    bool moved = false;
    try {
        // The private store must also refuse opens while it is incomplete.
        if (!guarded_restore && !PublishNewFile(temporary / kRestoreIncompleteName, BackupGuardBytes(kRestoreIncompleteName)))
            throw std::runtime_error("restore temporary directory is already owned");
        SyncDirectoryPath(staging_parent);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_GUARD_ONCE");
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
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_COPY_FILE_ONCE");
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_COPY_ONCE");
        const auto copied_manifest = ReadDataDirManifest(temporary);
        if (!copied_manifest) throw std::runtime_error("restore copy is missing its data-directory manifest");
        auto directory_manifest = *copied_manifest;
        RequireOpenableFeatures(directory_manifest.features, AccessMode::kReadWrite);
        if ((directory_manifest.features.incompat & kFeatureQuorumFailover) != 0U)
            throw std::invalid_argument("ordinary restore cannot install managed replication membership");
        const auto old_directory_id = directory_manifest.data_dir_id;
        std::uint32_t archived_directory_features = 0U;
        if (archive_plan) {
            const auto& seal = archive_plan->seal;
            record.tables.clear();
            const auto replay = [&](const WalArchiveTableEntry& entry, ArchiveReplayPhase phase) {
                const auto archived_table = archive / WalArchiveTableDirName(entry.epoch);
                const auto base = std::find_if(source_record.tables.begin(), source_record.tables.end(), [&](const auto& table) {
                    return table.epoch == entry.epoch;
                });
                const auto scan = archive_plan->scan_tables.find(entry.epoch);
                return RollForwardTable(temporary / "tables" / entry.name, archived_table, entry,
                    archive_plan->files[entry.epoch], base == source_record.tables.end() ? 0U : base->revision,
                    revision_restore, scan != archive_plan->scan_tables.end() ? &scan->second : nullptr, phase);
            };
            if (point.until_ms) {
                // Validate every selected table's joins before appending any
                // table's frames into the private catalog.
                for (const auto& entry : seal.tables) replay(entry, ArchiveReplayPhase::kVerify);
            }
            for (const auto& entry : seal.tables) {
                if (entry.state != WalArchiveTableState::kSealed) continue;
                const auto features = replay(entry, point.until_ms ? ArchiveReplayPhase::kAppend : ArchiveReplayPhase::kVerifyAndAppend);
                // The archived cut can require features enabled after the full backup.
                archived_directory_features |= features.incompat & (kFeatureSecondaryIndexes | kFeatureWriteTags);
                record.tables.push_back({entry.name, entry.epoch, *entry.revision});
            }
            if (seal.users.empty()) std::filesystem::remove(temporary / kUsersFileName);
            else AtomicWrite(temporary / kUsersFileName, archive_plan->users, true, true);
            if (seal.ledger.empty()) std::filesystem::remove(temporary / kMigrationsFileName);
            else AtomicWrite(temporary / kMigrationsFileName, archive_plan->ledger, true, true);
            archive_plan->txns.request_ids = RestoreTxnRequests(temporary, archive, *copied_manifest, *archive_plan,
                record.tables, point.until_ms.value_or(seal.captured_ms));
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
        directory_manifest.features.incompat |= archived_directory_features;
        if (directory_manifest.data_dir_id == old_directory_id) throw std::runtime_error("restore generated an existing data-directory id");
        if (point.origin) *point.origin = DataDirReplicationOrigin(directory_manifest);
        AtomicWrite(DataDirManifestPath(temporary), SerializeDataDirManifest(directory_manifest), true, true);
        if (std::filesystem::exists(temporary / kMigrationsFileName))
            AtomicWrite(temporary / kMigrationsFileName, EncodeMigrationRecords(directory_manifest.data_dir_id, migrations), true, true);
        std::set<StoreId> restored;
        for (const auto& cut : record.tables) restored.insert(cut.epoch);
        std::map<StoreId, StoreId> epochs;
        for (auto& cut : record.tables) {
            const auto prefix = std::filesystem::path("tables") / cut.name;
            std::vector<std::filesystem::path> files;
            for (const auto& file : record.files) {
                auto relative = file.relative_path.lexically_relative(prefix);
                if (!relative.empty() && relative.begin()->string() != "..") files.push_back(std::move(relative));
            }
            std::function<void(const CommitTxn&)> on_transaction;
            if (archive_plan) {
                const auto copied = ReadStoreManifest(temporary / prefix);
                // The cut is final here, also for the commits that only the
                // backup's WALs hold. So a table that is newer than the
                // catalog splits a commit like one that is left out.
                on_transaction = [&, follower = copied && copied->follower.has_value()](const CommitTxn& txn) {
                    if (std::any_of(txn.tables.begin(), txn.tables.end(), [&](const auto& table) {
                            return !restored.contains(table.epoch) &&
                                ClassifyArchiveTxnAbsence(archive_plan->txn_catalog, follower, txn.id, table.epoch) !=
                                    ArchiveTxnAbsence::kWhole;
                        })) archive_plan->txns.split.insert(txn.id);
                };
            }
            const auto old_epoch = cut.epoch;
            cut.epoch = RebindRestoredTable(temporary / prefix, cut, files, directory_manifest.commit_owner, {},
                (archived_directory_features & kFeatureWriteTags) != 0U, record.HasSkippedChunks(cut.name), on_transaction);
            epochs.emplace(old_epoch, cut.epoch);
        }
        if (auto ranges = ReadRangeFile(temporary, old_directory_id)) {
            // The new directory has no log and gives its tables new epochs. What the
            // parents of the ranges had keeps its names, as in the parts.
            ranges->directory = directory_manifest.data_dir_id;
            ranges->applied = {};
            for (auto& [_, range] : ranges->records.ranges)
                for (auto& end : range.ends)
                    if (const auto renewed = epochs.find(end.epoch); renewed != epochs.end()) end.epoch = renewed->second;
            AtomicWrite(temporary / kRangesFileName, EncodeRangeFile(*ranges), true, true);
        }
        if (copied_manifest->commit_owner && directory_manifest.commit_owner)
            RebindTxnGroupFiles(temporary, *copied_manifest->commit_owner, *directory_manifest.commit_owner, epochs);
        if (archive_plan) {
            RequireWholeTransactions(archive_plan->txns.split, point.allow_split);
            if (point.report) *point.report = archive_plan->txns;
        }
        std::erase_if(record.files, [&](const auto& file) { return !std::filesystem::exists(temporary / file.relative_path); });
        for (auto& file : record.files) file = InspectBackupFile(temporary, file.relative_path);
        ValidateBackupContents(temporary, record);
        SyncBackupTree(temporary);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_SYNC_ONCE");
        if (guarded_restore) {
            auto& claim = revision_destination.claim;
            const auto seal = archive_plan->seal.coverage.value();
            const InstalledArchiveRestore installed{seal, ArchiveRestoreRequestIdentity(source_record, backup, archive, point, seal),
                InstalledArchiveRestoreOutput(temporary)};
            RequireRevisionRestoreIdentity(claim, temporary);
            auto entries = ListBackupSourceDirectory(temporary);
            std::erase(entries, std::filesystem::path(kRestoreIncompleteName));
            // A reader that observes the new manifest can only see a complete catalog.
            std::erase(entries, std::filesystem::path(kDataDirManifestFileName));
            entries.emplace_back(kDataDirManifestFileName);
            for (const auto& name : entries) {
                if (!claim.entries.emplace(name.string(), RevisionRestoreIdentity(temporary / name)).second)
                    throw std::runtime_error("conflicting revision restore entry: " + name.string());
            }
            WriteRevisionRestoreClaim(target, claim);
            for (const auto& name : entries) {
                RequireRevisionRestoreIdentity(claim, temporary / name);
                ExclusiveMove(temporary / name, target / name);
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_INSTALL_ENTRY_ONCE");
            }
            RemoveOwnedRestoreEntry(temporary, claim, nullptr);
            SyncDirectoryPath(target);
            claim.entries.erase(temporary.filename().string());
            claim.installed = true;
            claim.identity = installed;
            WriteRevisionRestoreClaim(target, claim);
        } else {
            // A new destination must still be absent at the rename.
            const bool still_empty = RequireBackupTarget(backup, target);
            if (point.hook) point.hook->Run(BackupTestHook::Point::kAfterTargetValidation, {}, 0U);
            PublishFreshTableRestore(temporary, target, was_empty && still_empty);
            moved = true;
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_RENAME_ONCE");
        SyncDirectoryPath(target.parent_path());
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_PARENT_SYNC_ONCE");
        if (guarded_restore)
            CompleteBackupGuard(target, kRestoreIncompleteName, "RESTORE", BackupGuardSyncFailure::kPreserve, point.hook);
        else CompleteBackupGuard(target, kRestoreIncompleteName, "RESTORE");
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
        if (!moved && !guarded_restore) {
            const auto error = RemoveBackupTemporaryTree(temporary);
            if (error) throw std::runtime_error(std::string(failure.what()) + "; restore temporary cleanup failed: " + temporary.string() + ": " + error.message());
        }
        throw;
    }
    if (guarded_restore) return {.tables = std::move(record.tables)};
    return {.skipped = archive_plan ? std::move(archive_plan->skipped) : std::vector<std::string>{}};
}

// Checks the target and reclaims the inputs earlier runs abandoned.
void RestoreBackupStream(const std::filesystem::path& stream, const std::filesystem::path& destination,
    const ArchiveRestorePoint& point) {
    const auto source = CanonicalBackupPath(stream);
    RequirePlainPath(source);
    RequireDisjointBackupPaths(source, destination);
    const auto target = CanonicalBackupPath(destination);
    // A destination that appears after this point belongs to someone else,
    // even if it is still empty when the unpacked copy is installed.
    const bool existed = std::filesystem::exists(std::filesystem::symlink_status(target));
    const auto parent = target.parent_path();
    EnsureRestoreParent(parent);
    crypto::Sha256 hash;
    const auto spelling = target.generic_u8string();
    hash.Update({reinterpret_cast<const std::uint8_t*>(spelling.data()), spelling.size()});
    const auto digest = hash.Finish();
    StoreId id{};
    std::copy_n(digest.begin(), id.size(), id.begin());
    // A short name leaves room for the unpacked paths. The owner record
    // holds the full digest.
    const auto prefix = ".chunkdb.backup-input." + StoreIdHex(id).substr(0U, 16U) + ".";
    ReclaimStreamInputs(source, parent, prefix, digest);
    const bool was_empty = RequireBackupTarget(source, target) && existed;
    // Do not unpack another full input when an earlier installation
    // already prevents restore. Recheck at installation after extraction.
    RequireNoInterruptedRestore(parent);
    const auto scratch = parent / (prefix + StoreIdHex(NewStoreId()));
    if (!CreateOwnerOnlyDirectory(scratch)) throw std::runtime_error("backup stream temporary directory already exists");
    PrivateRestoreCleanup cleanup{scratch};
    ProcessLock lock(scratch);
    const auto unpacked = scratch / "input";
    if (!CreateOwnerOnlyDirectory(unpacked) || !PublishNewFile(scratch / "owner", StreamInputOwner(scratch, digest, unpacked)))
        throw std::runtime_error("backup stream temporary copy is already owned");
    SyncDirectoryPath(parent);
    ExtractBackupStream(source, unpacked);
    (void)RestoreBackupImpl(unpacked, target, {}, point, was_empty);
}
} // namespace

void RestoreBackup(const std::filesystem::path& source, const std::filesystem::path& destination, BackupTestHook* hook,
    std::optional<ReplicationOrigin>* origin) {
    (void)RestoreBackupImpl(source, destination, {}, {.hook = hook, .origin = origin});
}

std::vector<std::string> RestoreArchiveSeal(const std::filesystem::path& backup, const std::filesystem::path& target,
    const std::filesystem::path& archive, std::uint64_t captured_ms, bool allow_split, ArchiveTxnReport* report) {
    if (archive.empty() || captured_ms == 0U) throw std::invalid_argument("archive restore requires an archive and a seal timestamp");
    return RestoreBackupImpl(backup, target, CanonicalBackupPath(archive), {.seal_ms = captured_ms,
        .allow_split = allow_split, .report = report}).skipped;
}

BackupTableCut RestoreArchiveRevision(const std::filesystem::path& backup, const std::filesystem::path& target,
    const std::filesystem::path& archive, std::uint64_t revision, std::string_view table, BackupTestHook* hook,
    bool allow_split, ArchiveTxnReport* report) {
    if (archive.empty()) throw std::invalid_argument("revision restore requires a WAL archive");
    auto result = RestoreBackupImpl(backup, target, CanonicalBackupPath(archive), {.revision = revision, .table = table,
        .hook = hook, .allow_split = allow_split, .report = report});
    return std::move(result.tables.front());
}

std::vector<BackupTableCut> RestoreArchiveTime(const std::filesystem::path& backup, const std::filesystem::path& target,
    const std::filesystem::path& archive, std::uint64_t until_ms, std::string_view table, bool allow_split,
    ArchiveTxnReport* report) {
    if (archive.empty()) throw std::invalid_argument("time restore requires a WAL archive");
    return RestoreBackupImpl(backup, target, CanonicalBackupPath(archive), {.until_ms = until_ms, .table = table,
        .allow_split = allow_split, .report = report}).tables;
}

BackupRecord CheckBackup(const std::filesystem::path& source, std::optional<ReplicationOrigin>* origin) {
    const auto backup = CanonicalBackupPath(source);
    if (std::filesystem::is_regular_file(backup)) {
        // The storage checks read files, so the stream needs a copy of them.
        const auto scratch = CanonicalBackupPath(std::filesystem::temp_directory_path()) /
            ("chunkdb-backup-check." + StoreIdHex(NewStoreId()));
        if (!CreateOwnerOnlyDirectory(scratch)) throw std::runtime_error("backup check directory already exists");
        const PrivateRestoreCleanup cleanup{scratch};
        const auto unpacked = scratch / "input";
        if (!CreateOwnerOnlyDirectory(unpacked)) throw std::runtime_error("backup check directory is already owned");
        ExtractBackupStream(backup, unpacked);
        return CheckBackup(unpacked, origin);
    }
    auto record = ReadBackupRecord(backup);
    ValidateBackupInventory(backup, record);
    const auto manifest = ReadDataDirManifest(backup);
    if (!manifest) throw std::runtime_error("backup data-directory manifest disappeared: " + DataDirManifestPath(backup).string());
    // The restored directory must open for writing in this version.
    RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite);
    for (const auto& cut : record.tables) RequireRestorableTable(backup, cut);
    RequireSoundStorage(backup);
    if (origin) *origin = DataDirReplicationOrigin(*manifest);
    return record;
}
} // namespace chunkdb
