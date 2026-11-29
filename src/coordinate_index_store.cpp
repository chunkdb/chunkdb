#include "chunk_coordinate_index.hpp"
#include "statement_control.hpp"

#include <algorithm>
#include <array>
#include <fstream>
#include <set>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/crc32.hpp"
#include "snapshot_generation.hpp"
#include "store_manifest.hpp"
#include "wal_replay.hpp"
#include "shared_file_input.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace chunkdb {

namespace {
std::atomic<CoordinateArtifactTestHook*> artifact_hook{nullptr};
std::uint64_t FileBytes(std::istream& input, const std::filesystem::path& path) {
    input.seekg(0, std::ios::end);
    const auto bytes = input.tellg();
    if (bytes < 0) throw std::runtime_error("failed to measure coordinate artifact " + path.string());
    input.seekg(0);
    if (!input) throw std::runtime_error("failed to rewind coordinate artifact " + path.string());
    return static_cast<std::uint64_t>(bytes);
}
std::vector<std::uint8_t> Prefix(std::istream& input, std::size_t count) {
    std::vector<std::uint8_t> bytes(count);
    input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(count));
    if (input.gcount() != static_cast<std::streamsize>(count))
        throw std::runtime_error("coordinate artifact header is truncated");
    return bytes;
}
void RequirePlainPath(const std::filesystem::path& path, bool directory) {
    const auto status = std::filesystem::symlink_status(path);
    if (directory ? !std::filesystem::is_directory(status) : !std::filesystem::is_regular_file(status))
        throw std::runtime_error("coordinate artifact is not an owned plain path: " + path.string());
#ifdef _WIN32
    const auto attributes = GetFileAttributesW(path.c_str());
    if (attributes == INVALID_FILE_ATTRIBUTES || (attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U)
        throw std::runtime_error("coordinate artifact is a reparse point: " + path.string());
#endif
}
}

void SetCoordinateArtifactTestHook(CoordinateArtifactTestHook* hook) noexcept {
    artifact_hook.store(hook, std::memory_order_release);
}

std::vector<ChunkCoord> ChunkStore::AdmitCoordinateArtifacts(ChunkCoordinateIndex& index) {
    std::set<ChunkCoord> coordinates;
    for (const auto& directory : std::filesystem::directory_iterator(data_dir_)) {
        const auto name = directory.path().filename().string();
        if (!name.starts_with("L_")) continue;
        if (std::filesystem::is_regular_file(directory.symlink_status()) && name.size() > 2U) {
            const auto first = name[2U];
            // Foreign notes are not coordinate storage. Numeric-looking
            // names and every directory/link still require strict admission.
            if ((first < '0' || first > '9') && first != '-' && first != '+' && first != '_') continue;
        }
        LargeChunkCoord large;
        if (!ParseLargeChunkName(name, geometry_.dims(), &large))
            throw std::runtime_error("coordinate directory has noncanonical dimensions or spelling: " + name);
        RequirePlainPath(directory.path(), true);
        for (const auto& file : std::filesystem::directory_iterator(directory.path())) {
            const auto path = file.path();
            const auto file_name = path.filename().string();
            if (file_name == kChunkIndexFileName) {
                RequirePlainPath(path, false);
                index.AdmitUnlistedLog(large);
                continue;
            }
            ChunkCoord coord;
            if (IsChunkCountFileName(path)) {
                if (access_mode_ != AccessMode::kReadOnly) {
                    if (!ParseChunkCountPath(path.lexically_relative(data_dir_), geometry_, &coord))
                        throw std::runtime_error("coordinate count has noncanonical placement: " + path.string());
                    RequirePlainPath(path, false);
                    index.AdmitCount(path, coord);
                }
                continue;
            }
            if (access_mode_ != AccessMode::kReadOnly) {
                const auto temp = file_name.find(".count.tmp.");
                if (temp != std::string::npos && ParseChunkCountPath(
                    (path.parent_path() / file_name.substr(0U, temp + kChunkCountExtension.size())).lexically_relative(data_dir_),
                    geometry_, &coord)) {
                    RequirePlainPath(path, false);
                    index.AdmitCountTemporary(path);
                }
            }
            if (path.extension() != ".wal" && path.extension() != ".chk") continue;
            if (!ParseChunkFilePath(path.lexically_relative(data_dir_), geometry_, &coord))
                throw std::runtime_error("coordinate artifact has noncanonical placement: " + path.string());
            if (!AdmitCoordinateArtifact(path, coord)) continue;
            coordinates.insert(coord);
        }
    }
    return {coordinates.begin(), coordinates.end()};
}

bool ChunkStore::AdmitCoordinateArtifact(const std::filesystem::path& path, const ChunkCoord& coord) {
    if (auto* hook = artifact_hook.load(std::memory_order_acquire)) hook->BeforeStatus(path);
    RequirePlainPath(path, false);
    SharedFileInput input(path);
    if (!input) {
        if (access_mode_ == AccessMode::kReadOnly && !std::filesystem::exists(path)) return false;
        throw std::runtime_error("failed to admit coordinate artifact " + path.string());
    }
    const auto size = FileBytes(input, path);
    if (path.extension() == ".wal") {
        const auto header_size = ChunkWalHeaderBytes(geometry_.dims());
        const auto header = Prefix(input, static_cast<std::size_t>(std::min<std::uint64_t>(size, header_size)));
        if (header.size() >= 10U && ReadLe16(header, 8U) == 1U) throw EarlierDevelopmentFormatError();
        const bool complete = header.size() == header_size &&
            ReadLe32(header, header_size - 4U) == Crc32(header.data(), header_size - 4U);
        if (!complete && IsInterruptedWalCreation(header, coord, store_id_, geometry_.dims())) {
            std::array<char, 65536> suffix;
            while (input) {
                input.read(suffix.data(), static_cast<std::streamsize>(suffix.size()));
                if (std::any_of(suffix.begin(), suffix.begin() + input.gcount(), [](char byte) { return byte != 0; }))
                    throw std::runtime_error("interrupted WAL creation has a nonzero suffix");
            }
            if (!input.eof()) throw std::runtime_error("failed to read interrupted WAL creation");
        } else {
            ValidateWalHeader(header, coord, store_id_, features_, geometry_.dims());
        }
    } else {
        if (size < 12U) throw std::runtime_error("coordinate image header is truncated");
        const auto first = Prefix(input, 12U);
        if (ReadLe16(first, 8U) == 1U) throw EarlierDevelopmentFormatError();
        const auto count = ReadLe16(first, 10U);
        if (count > kImageMaxSections) throw std::runtime_error("coordinate image has too many sections");
        const auto header_size = ChunkImageHeaderBytes(geometry_.dims(), count);
        input.seekg(0);
        const auto header = Prefix(input, header_size);
        (void)ParseChunkImageHeader(header, size,
            {.dims = geometry_.dims(), .epoch = store_id_, .coord = coord, .admitted_features = features_},
            {.max_file_bytes = kMaxChunkImageFileBytes, .max_section_stored_bytes = kMaxChunkImageFileBytes,
                .max_section_raw_bytes = kMaxChunkImageRawBytes, .max_total_raw_bytes = kMaxChunkImageRawBytes});
    }
    return true;
}

void ChunkStore::PrepareCoordinateIndex() {
    coordinate_index_ = std::make_shared<ChunkCoordinateIndex>(data_dir_, geometry_, store_id_,
        access_mode_ == AccessMode::kReadOnly);
    // A live writer may remove enumerated artifacts before a read-only opener
    // stats them; point snapshots and whole-index scans own their brackets.
    if (access_mode_ != AccessMode::kReadOnly)
        coordinate_startup_candidates_ = AdmitCoordinateArtifacts(*coordinate_index_);
}

void ChunkStore::InitializeCoordinateIndex() {
    if (access_mode_ == AccessMode::kReadOnly) {
        read_only_retained_index_ = coordinate_index_;
        std::vector<ChunkCoord>{}.swap(coordinate_startup_candidates_);
        return;
    }
    for (const auto& coord : coordinate_startup_candidates_) {
        auto loaded = LoadChunkPayload(coord, false, coordinate_index_);
        BringChunkColumnsToSchema(geometry_, loaded.schema_version, geometry_.chunk_schema().version, &loaded.chunk_columns);
        BringToCurrentSchema(geometry_, loaded.schema_version, loaded.presence_bitmap, &loaded.payload, &loaded.vars);
        coordinate_index_->ObserveRecovered(coord, ChunkState{.version = loaded.revision,
            .payload = std::move(loaded.payload), .presence_bitmap = std::move(loaded.presence_bitmap),
            .vars = std::move(loaded.vars), .written = loaded.revision != 0U,
            .commit_time_ms = loaded.commit_time_ms, .chunk_columns = std::move(loaded.chunk_columns)});
    }
    coordinate_index_->CompleteRecovery();
    if (const auto highest = coordinate_index_->maximum_recovered_revision(); highest != 0U && !follower_base_)
        RaiseVersionClockAbove(highest);
    coordinate_index_complete_ = true;
    std::vector<ChunkCoord>{}.swap(coordinate_startup_candidates_);
}

std::shared_ptr<ChunkCoordinateIndex> ChunkStore::RetainedIndexForSnapshot() {
    RequireStoreStillOnDisk();
    const auto path = data_dir_ / kChunkIndexFileName;
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("read-only table is missing its coordinate inventory");
    const auto header = ReadIndexInventoryHeader(input, FileBytes(input, path), geometry_, store_id_);
    if (header.compaction_pending) throw std::runtime_error("coordinate compaction requires writer recovery");
    {
        std::lock_guard lock(read_only_retained_index_mutex_);
        if (read_only_retained_index_ && read_only_retained_index_->inventory_generation() == header.generation)
            return read_only_retained_index_;
    }
    auto candidate = std::make_shared<ChunkCoordinateIndex>(data_dir_, geometry_, store_id_, true);
    if (candidate->inventory_generation() != header.generation)
        throw std::runtime_error("coordinate inventory changed during snapshot observation");
    return candidate;
}

void ChunkStore::RememberReadOnlyRetainedIndex(const std::shared_ptr<ChunkCoordinateIndex>& candidate) {
    std::shared_ptr<ChunkCoordinateIndex> retired;
    {
        std::lock_guard lock(read_only_retained_index_mutex_);
        if (!read_only_retained_index_ || read_only_retained_index_->inventory_generation() < candidate->inventory_generation())
            retired = std::exchange(read_only_retained_index_, candidate);
    }
}

std::optional<ChunkIndexRecord> ChunkStore::RetainedEmptyBoundaryForArchive(const ChunkCoord& coord) {
    const auto boundary = coordinate_index_->EmptyBoundary(coord);
    if (boundary && boundary->kind == ChunkIndexKind::kDeleted) return boundary;
    return std::nullopt;
}

std::uint64_t ChunkStore::PopulatedChunkCount() {
    return CoordinateIndexForScan()->populated_count();
}

StoreCoordinateStats ChunkStore::CoordinateStats() {
    return CoordinateIndexForScan()->stats();
}

std::optional<std::uint64_t> ChunkStore::SampledPresentBlocks() const noexcept {
    if (access_mode_ != AccessMode::kReadOnly)
        return coordinate_index_->failed() ? std::nullopt : std::optional{coordinate_index_->present_blocks()};
    if (!read_only_present_blocks_valid_.load(std::memory_order_acquire)) return std::nullopt;
    return read_only_present_blocks_.load(std::memory_order_relaxed);
}

std::uint64_t ChunkStore::RetainedTombstoneCount() {
    return CoordinateIndexForScan()->tombstone_count();
}

std::uint64_t ChunkStore::RetainedDeletionFloor() {
    return CoordinateIndexForScan()->retained_deletion_floor();
}

std::shared_ptr<ChunkCoordinateIndex> ChunkStore::CoordinateIndexForScan(bool only_if_idle) {
    if (access_mode_ != AccessMode::kReadOnly) return coordinate_index_;
    std::unique_lock refresh(coordinate_index_refresh_mutex_, std::defer_lock);
    if (!only_if_idle) refresh.lock();
    else if (!refresh.try_lock()) return {};
    CheckStatementCancellation();
    RequireStoreStillOnDisk();
    const auto before = ReadSnapshotGenerationForScan(snapshot_generation_path_, snapshot_generation_record_seen_);
    if ((before.second & 1U) != 0U) throw std::runtime_error("read-only coordinate scan is unstable during writer publication");
    if (coordinate_index_complete_ && coordinate_index_generation_ == before) return coordinate_index_;
    auto changes = ReadSnapshotCoordinateChanges(data_dir_, before,
        coordinate_index_complete_ && coordinate_index_generation_.first == before.first
            ? coordinate_index_changes_cursor_ : std::nullopt);
    const auto incremental = coordinate_index_complete_ && changes.complete;
    std::shared_ptr<ChunkCoordinateIndex> candidate;
    if (incremental) {
        const auto path = data_dir_ / kChunkIndexFileName;
        SharedFileInput input(path);
        if (!input) throw std::runtime_error("read-only table is missing its coordinate inventory");
        const auto header = ReadIndexInventoryHeader(input, FileBytes(input, path), geometry_, store_id_);
        if (header.compaction_pending) throw std::runtime_error("coordinate compaction requires writer recovery");
        if (header.generation == coordinate_index_->inventory_generation()) candidate = coordinate_index_;
    }
    if (!candidate) candidate = std::make_shared<ChunkCoordinateIndex>(data_dir_, geometry_, store_id_, true);
    std::vector<ChunkCoord> coordinates;
    try {
        if (incremental) {
            coordinates = std::move(changes.coordinates);
            std::sort(coordinates.begin(), coordinates.end());
            coordinates.erase(std::unique(coordinates.begin(), coordinates.end()), coordinates.end());
            for (const auto& coord : coordinates) {
                const auto directory = LargeChunkDirectory(data_dir_, geometry_.ChunkToLarge(coord), geometry_.dims());
                if (std::filesystem::exists(std::filesystem::symlink_status(directory))) RequirePlainPath(directory, true);
                for (const auto& path : {ChunkDataPath(data_dir_, geometry_, coord), ChunkWalPath(data_dir_, geometry_, coord)}) {
                    if (std::filesystem::exists(std::filesystem::symlink_status(path)))
                        (void)AdmitCoordinateArtifact(path, coord);
                }
            }
        } else coordinates = AdmitCoordinateArtifacts(*candidate);
    } catch (const std::exception&) {
        if (ReadSnapshotGenerationForScan(snapshot_generation_path_, snapshot_generation_record_seen_) != before)
            throw std::runtime_error("read-only coordinate index changed during artifact admission");
        throw;
    }
    std::vector<RecoveredCoordinateIdentity> updates;
    for (const auto& coord : coordinates) {
        CheckStatementCancellation();
        auto loaded = LoadChunkPayload(coord, false, candidate);
        BringChunkColumnsToSchema(geometry_, loaded.schema_version, geometry_.chunk_schema().version, &loaded.chunk_columns);
        BringToCurrentSchema(geometry_, loaded.schema_version, loaded.presence_bitmap, &loaded.payload, &loaded.vars);
        const auto count = static_cast<std::uint32_t>(PresentBlockCount(loaded.presence_bitmap));
        updates.push_back({coord, loaded.revision,
            count != 0U || ChunkColumnsPopulated(geometry_, loaded.chunk_columns.get()), count});
    }
    std::vector<std::pair<ChunkCoord, std::shared_ptr<RegularChunk>>> cached;
    {
        std::lock_guard registry(large_chunks_mutex_);
        for (const auto& [large_coord, large] : large_chunks_) {
            (void)large_coord;
            std::lock_guard container(large->mutex);
            for (const auto& entry : large->chunks) cached.emplace_back(entry.first, entry.second);
        }
    }
    for (const auto& [coord, chunk] : cached) {
        CheckStatementCancellation();
        auto lock = LockStatementChunkShared(chunk->mutex);
        if (chunk->read_only_generation != before) continue;
        if (chunk->written != (chunk->version != 0U))
            throw std::logic_error("cached coordinate has an inconsistent producing identity");
        updates.push_back({coord, chunk->version,
            chunk->present_blocks != 0U || ChunkColumnsPopulated(geometry_, chunk->chunk_columns.get()),
            static_cast<std::uint32_t>(chunk->present_blocks)});
    }
    const auto validate = [&] {
        const auto after = ReadSnapshotGenerationForScan(snapshot_generation_path_, snapshot_generation_record_seen_);
        if (before != after || (after.second & 1U) != 0U)
            throw std::runtime_error("read-only coordinate index changed during collection");
    };
    if (incremental) coordinate_index_->RefreshReadOnly(updates, *candidate, validate);
    else {
        for (const auto& update : updates)
            candidate->ObserveRecoveredIdentity(update);
        validate();
        coordinate_index_ = candidate;
    }
    RememberReadOnlyRetainedIndex(candidate);
    coordinate_index_generation_ = before;
    coordinate_index_changes_cursor_ = changes.cursor;
    coordinate_index_complete_ = true;
    read_only_present_blocks_.store(coordinate_index_->present_blocks(), std::memory_order_relaxed);
    read_only_present_blocks_valid_.store(true, std::memory_order_release);
    return coordinate_index_;
}

}  // namespace chunkdb
