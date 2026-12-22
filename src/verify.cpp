// Offline, read-only integrity verification of a chunkdb data directory, as
// chunkdb_verify runs it (see verify.hpp for the output format).

#include "verify.hpp"
#include "chunk_check.hpp"
#include "quarantine_record.hpp"
#include "chunkdb/crc32.hpp"
#include "backup.hpp"
#include "backup_directory.hpp"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <map>
#include <ostream>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "chunk_store_internal.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/table_catalog.hpp"
#include "catalog_revision.hpp"
#include "txn_group.hpp"
#include "txn_requests.hpp"
#include "catalog_apply.hpp"
#include "feature_flags.hpp"
#include "shared_durability_log.hpp"
#include "feature_activation_records.hpp"
#include "feed_archive.hpp"
#include "feed_prefix.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "replication_group.hpp"
#include "replication_snapshot.hpp"
#include "table_swap_guard.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"
#include "commit_owner_bootstrap.hpp"
#include "txn_history.hpp"
#include "wal_replay.hpp"
#include "populated_index_format.hpp"
#include "statement_control.hpp"
#include "chunk_coordinate_index.hpp"
#include "archive_base_format.hpp"
#include "txn_intent_format.hpp"
#include "shared_file_input.hpp"
#include "snapshot_generation.hpp"
#include "commit_group_coordinator.hpp"
#include "wal_archive.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace {

// The public counters plus the stream findings go to.
struct VerifyCounters : chunkdb::VerifyCounters {
    std::ostream* out = nullptr;
    bool features = false;
    // The highest revision seen in the table being checked.
    std::uint64_t highest_revision = 0;
    // Set by SurveyRevisions: errors a version-clock rebuild cannot repair, and
    // the highest revision of each table.
    std::uint64_t* damage = nullptr;
    std::vector<chunkdb::TableRevisions>* tables = nullptr;
};

void ObserveRevision(VerifyCounters* counters, std::uint64_t revision) {
    counters->highest_revision = std::max(counters->highest_revision, revision);
}

// Emits `text` as a double-quoted token with C-style escapes, so a path or
// detail containing spaces, quotes, or control characters cannot break the
// one-finding-per-line, space-separated field format.
[[nodiscard]] std::string QuoteToken(const std::string& text) {
    std::string out;
    out.reserve(text.size() + 2);
    out.push_back('"');
    for (const unsigned char ch : text) {
        switch (ch) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (ch < 0x20 || ch == 0x7F) {
                    static const char* kHex = "0123456789abcdef";
                    out += "\\x";
                    out.push_back(kHex[ch >> 4]);
                    out.push_back(kHex[ch & 0x0F]);
                } else {
                    out.push_back(static_cast<char>(ch));
                }
        }
    }
    out.push_back('"');
    return out;
}

void Report(
    VerifyCounters* counters,
    bool is_error,
    const std::string& code,
    const std::filesystem::path& path,
    const std::string& detail) {
    if (is_error) {
        ++counters->errors;
        if (counters->damage != nullptr && code != "version_clock_missing" && code != "version_clock_invalid" &&
            code != "version_bookkeeping_missing" && code != "initialized_marker_invalid")
            ++*counters->damage;
    } else {
        ++counters->warnings;
    }
    std::ostream& out = *counters->out;
    out << "VERIFY " << (is_error ? "error" : "warning") << " " << code << " "
        << QuoteToken(path.string());
    if (!detail.empty()) {
        out << " " << QuoteToken(detail);
    }
    out << "\n";
}

void ReportInfo(
    VerifyCounters* counters,
    const std::string& code,
    const std::filesystem::path& path,
    const std::string& detail) {
    std::ostream& out = *counters->out;
    out << "VERIFY info " << code << " " << QuoteToken(path.string());
    if (!detail.empty()) {
        out << " " << QuoteToken(detail);
    }
    out << "\n";
}

constexpr const char* kGroupOwnerName = "chunkdb.groups.owner";
constexpr const char* kGroupObjectsName = "chunkdb.groups.objects";

// Commit group owner state. A data directory and a standalone store with the
// commit_groups feature claim only their canonical INACTIVE root here; object,
// journal and counter artifacts, and any of these names elsewhere, are not admitted
// by this build, which never publishes an ACTIVE owner.
[[nodiscard]] bool IsGroupOwnerName(const std::string& name) {
    return name == kGroupOwnerName || name == kGroupObjectsName || name == chunkdb::kCommitJournalDirectoryName ||
        name == chunkdb::kCommitCounterName;
}
void ReportUnclaimedGroupOwner(VerifyCounters* counters, const std::filesystem::path& path) {
    Report(counters, false, "group_owner_unclaimed", path, "commit group owner state is not admitted by this build");
}

void ReportFeatures(VerifyCounters* counters, const std::filesystem::path& path, const chunkdb::FeatureFlags& flags) {
    if (!counters->features) return;
    std::string names;
    for (const auto& feature : chunkdb::kFeatureRegistry) {
        if ((flags.incompat & feature.incompat) == 0U) continue;
        if (!names.empty()) names += ',';
        names += feature.name;
    }
    ReportInfo(counters, "features", path, chunkdb::DescribeFeatures(flags) + " enabled=[" + names + "]");
}

[[nodiscard]] bool IsTmpArtifactName(const std::string& name) {
    return name.find(".tmp.") != std::string::npos;
}

bool Present(const std::filesystem::path& path) {
    return std::filesystem::symlink_status(path).type() != std::filesystem::file_type::not_found;
}

struct CheckedIndex {
    struct Artifact { std::uint64_t revision, time; bool populated; };
    chunkdb::IndexInventoryHeader inventory;
    std::map<chunkdb::ChunkCoord, chunkdb::ChunkIndexRecord> retained;
    std::map<chunkdb::ChunkCoord, chunkdb::ChunkIndexRecord> unpublished;
    std::multimap<chunkdb::ChunkCoord, chunkdb::ChunkIndexRecord> counted;
    std::map<chunkdb::ChunkCoord, Artifact> artifacts;
    std::map<chunkdb::ChunkCoord, std::uint64_t> wal_cuts;
};

std::vector<std::uint8_t> ReadSmallRecord(const std::filesystem::path& path, std::size_t limit) {
    chunkdb::RequirePlainPath(path);
    chunkdb::SharedFileInput input(path);
    if (!input) throw std::runtime_error("cannot open checked record " + path.string());
    std::vector<std::uint8_t> bytes(limit + 1U);
    input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    const auto count = input.gcount();
    if (input.bad() || count > static_cast<std::streamsize>(limit))
        throw std::runtime_error("checked record exceeds its format bound " + path.string());
    bytes.resize(static_cast<std::size_t>(count));
    return bytes;
}

std::uint64_t Measure(std::istream& input, const std::filesystem::path& path) {
    input.seekg(0, std::ios::end);
    const auto size = input.tellg();
    if (size < 0) throw std::runtime_error("cannot measure " + path.string());
    input.seekg(0);
    if (!input) throw std::runtime_error("cannot rewind " + path.string());
    return static_cast<std::uint64_t>(size);
}

// A wrong extent is format damage. Only an I/O failure is unreadable.
std::vector<std::uint8_t> ReadFixedStoreRecord(const std::filesystem::path& path, std::uint64_t size) {
    chunkdb::SharedFileHandle input(path);
    if (input.Size() != size) return {};
    return chunkdb::ReadMeasuredFile(input, size, path);
}

bool MatchesReplacement(const std::filesystem::path& path, const chunkdb::IndexInventoryEntry& entry) {
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error == std::errc::no_such_file_or_directory || (!error && !std::filesystem::exists(status))) return false;
    if (error || !std::filesystem::is_regular_file(status))
        throw std::runtime_error("invalid compaction replacement " + path.string());
    chunkdb::SharedFileInput input(path);
    if (!input) throw std::runtime_error("cannot open " + path.string());
    const auto bytes = Measure(input, path);
    return bytes == entry.replacement_bytes && chunkdb::IndexFileDigest(input, bytes) == entry.replacement_sha256;
}

CheckedIndex VerifyIndex(const std::filesystem::path& root, const chunkdb::Geometry& geometry,
    const chunkdb::StoreManifest& manifest, VerifyCounters* counters) {
    CheckedIndex result;
    std::map<chunkdb::LargeChunkCoord, chunkdb::IndexInventoryEntry> entries;
    const auto path = root / chunkdb::kChunkIndexFileName;
    ++counters->checked;
    chunkdb::RequirePlainPath(path);
    chunkdb::SharedFileInput inventory(path);
    if (!inventory) throw std::runtime_error("missing or unreadable coordinate inventory");
    result.inventory = chunkdb::ReadIndexInventory(inventory, Measure(inventory, path), geometry,
        manifest.store_id, [&](const auto& entry) { entries.emplace(entry.coord, entry); });
    ObserveRevision(counters, result.inventory.retained_deletion_floor);
    const auto read_log = [&](const std::filesystem::path& log_path, const chunkdb::LargeChunkCoord& large,
        std::optional<std::uint64_t> cut, bool listed) {
        ++counters->checked;
        chunkdb::RequirePlainPath(log_path);
        chunkdb::SharedFileInput input(log_path);
        if (!input) throw std::runtime_error("missing or unreadable coordinate log " + log_path.string());
        const auto size = Measure(input, log_path);
        const auto checked = chunkdb::ReadChunkIndexLog(input, size, geometry, manifest.store_id, large, cut,
            [&](const auto& record) { result.counted.emplace(record.coord, record); });
        if (size > checked.valid_bytes)
            Report(counters, false, "index_log_unpublished_suffix", log_path,
                "published_bytes=" + std::to_string(checked.valid_bytes));
        for (const auto& [coord, record] : checked.latest) {
            (void)coord;
            (void)geometry.LayoutAt(record.schema_version);
            ObserveRevision(counters, record.revision);
        }
        for (const auto& [coord, boundary] : checked.empty_boundaries) {
            ObserveRevision(counters, boundary.revision);
            if (boundary.kind == chunkdb::ChunkIndexKind::kForget &&
                (!listed || boundary.revision > result.inventory.retained_deletion_floor))
                throw std::runtime_error("coordinate forget record has no matching inventory floor");
            (listed ? result.retained : result.unpublished).emplace(coord, boundary);
        }
    };
    for (const auto& [large, entry] : entries) {
        auto selected = chunkdb::LargeChunkDirectory(root, large, geometry.dims()) / chunkdb::kChunkIndexFileName;
        chunkdb::RequirePlainPath(selected.parent_path(), true);
        auto cut = entry.committed_bytes;
        if (result.inventory.compaction_pending) {
            if (!MatchesReplacement(selected, entry)) {
                selected += ".compact";
                if (!MatchesReplacement(selected, entry))
                    throw std::runtime_error("missing or corrupt decided compaction replacement " + selected.string());
            }
            cut = entry.replacement_bytes;
        }
        read_log(selected, large, cut, true);
    }
    for (const auto& directory : chunkdb::backup_detail::DirectoryEntries(root)) {
        chunkdb::LargeChunkCoord large{};
        if (!chunkdb::ParseLargeChunkName(directory.path().filename().string(), geometry.dims(), &large)) continue;
        chunkdb::RequirePlainPath(directory.path(), true);
        const auto log = directory.path() / chunkdb::kChunkIndexFileName;
        if (!entries.contains(large) && std::filesystem::exists(log)) {
            read_log(log, large, {}, false);
            Report(counters, false, "index_log_unlisted", log, "requires writer admission before authorizing collection");
        }
        for (const auto& file : chunkdb::backup_detail::DirectoryEntries(directory.path())) {
            if (!chunkdb::IsChunkCountFileName(file.path())) continue;
            ++counters->checked;
            chunkdb::ChunkCoord coord;
            if (!chunkdb::ParseChunkCountPath(file.path().lexically_relative(root), geometry, &coord))
                throw std::runtime_error("coordinate count has noncanonical placement: " + file.path().string());
            chunkdb::RequirePlainPath(file.path());
            const auto record = chunkdb::ReadChunkCountRecord(file.path(), geometry, manifest.store_id, coord);
            result.counted.emplace(coord, record);
        }
    }
    if (result.inventory.compaction_pending)
        Report(counters, false, "index_compaction_pending", path, "requires writer recovery; no files were changed");
    return result;
}

std::map<chunkdb::ChunkCoord, std::uint64_t> VisibilityCuts(const std::filesystem::path& root,
    const chunkdb::Geometry& geometry, const chunkdb::StoreManifest& manifest, bool use_shared_redo) {
    auto cuts = chunkdb::ReadWalRollbackCuts(root, geometry, manifest.store_id);
    if (!use_shared_redo) {
        for (const auto& [coord, cut] : cuts) {
            if (cut == 0U) continue;
            const auto path = chunkdb::ChunkWalPath(root, geometry, coord);
            chunkdb::RequirePlainPath(path);
            if (std::filesystem::file_size(path) < cut)
                throw std::runtime_error("rollback WAL is shorter than its committed cut");
        }
    }
    return cuts;
}

void ApplyBoundary(const chunkdb::Geometry& geometry, const chunkdb::ChunkIndexRecord& boundary,
    std::uint64_t& revision, std::uint64_t& time, std::uint64_t& schema,
    std::vector<std::uint8_t>& payload, std::vector<std::uint8_t>& presence,
    chunkdb::ChunkVars& vars, std::shared_ptr<const chunkdb::ChunkColumnState>& columns) {
    if (revision == boundary.revision && revision != 0U && time != boundary.commit_time_ms)
        throw std::runtime_error("retained boundary commit time differs from equal-version artifact");
    (void)chunkdb::ApplyRetainedEmptyBase(geometry, boundary, revision, time, schema,
        payload, presence, vars, columns);
}


chunkdb::ChunkFileCheck VerifyChunkArtifacts(const std::filesystem::path& root, const chunkdb::Geometry& geometry,
    const chunkdb::StoreManifest& manifest, const chunkdb::ChunkCoord& coord,
    CheckedIndex* index, VerifyCounters* counters, chunkdb::ChunkState* state = nullptr,
    const chunkdb::SharedDurabilityRecovery* shared_redo = nullptr) {
    std::optional<chunkdb::ChunkIndexRecord> retained;
    std::optional<std::uint64_t> wal_cut;
    if (index != nullptr) {
        if (const auto boundary = index->retained.find(coord); boundary != index->retained.end()) retained = boundary->second;
        if (const auto cut = index->wal_cuts.find(coord); cut != index->wal_cuts.end()) wal_cut = cut->second;
    }
    const auto check_count = [&](const std::filesystem::path& artifact, std::uint64_t revision,
        std::uint64_t time, const std::vector<std::uint8_t>& presence) {
        if (!index) return;
        const auto [first, last] = index->counted.equal_range(coord);
        for (auto at = first; at != last; ++at) {
            const auto& record = at->second;
            if (record.revision != revision) continue;
            const auto count = chunkdb::PresentBlockCount(presence);
            if (record.commit_time_ms != time || *record.present_blocks != count)
                Report(counters, true, "index_present_blocks_mismatch", artifact,
                    "revision=" + std::to_string(revision) + " index=" + std::to_string(*record.present_blocks) +
                    " chunk=" + std::to_string(count) + " index_time=" + std::to_string(record.commit_time_ms) +
                    " chunk_time=" + std::to_string(time));
        }
    };
    // Without an index, retained-base admission failed independently: only
    // the image is checked.
    const auto check = chunkdb::CheckChunkFiles(root, geometry, manifest.store_id, manifest.features, coord,
        retained, wal_cut, index != nullptr, std::nullopt, {}, check_count, state, shared_redo);
    counters->checked += check.files;
    for (const auto revision : check.revisions) ObserveRevision(counters, revision);
    for (const auto& finding : check.findings) Report(counters, finding.error, finding.code, finding.path, finding.detail);
    if (index != nullptr && check.complete && index->unpublished.contains(coord))
        index->artifacts.emplace(coord, CheckedIndex::Artifact{check.revision, check.commit_time_ms, check.populated});
    return check;
}

void VerifySecondaryIndexes(const std::filesystem::path& root, const chunkdb::Geometry& geometry,
    const chunkdb::StoreManifest& manifest, const chunkdb::IndexChunkSource& source, VerifyCounters* counters) {
    if (manifest.indexes.empty()) return;
    const auto indexes = root / chunkdb::kIndexesDirectoryName;
    try {
        if (Present(indexes)) chunkdb::RequirePlainPath(indexes, true);
    } catch (const std::runtime_error& error) {
        Report(counters, true, "secondary_index_invalid", indexes, error.what());
        return;
    }
    for (const auto& definition : manifest.indexes) {
        auto path = indexes / std::to_string(definition.id);
        ++counters->checked;
        try {
            const auto directory = chunkdb::TableIndexDirectory(root, manifest.store_id, definition.id);
            path = chunkdb::SecondaryIndex::ManifestPath(directory);
            if (Present(directory)) {
                chunkdb::RequirePlainPath(directory, true);
                if (!chunkdb::OwnsTableIndexDirectory(directory, manifest.store_id, definition.id))
                    throw std::runtime_error("secondary index directory has no matching table owner");
            }
            if (!Present(path)) {
                // Backups omit runs. The table is usable after rebuilding
                // this derived state, even if the files were removed.
                Report(counters, false, "secondary_index_missing", path, "writer open will rebuild the index");
                continue;
            }
            const auto column = chunkdb::RequireIndexColumn(manifest.schema, definition);
            chunkdb::SecondaryIndex index(directory, geometry.layout(), column,
                chunkdb::TableIndexIdentity(manifest, definition), true);
            index.OpenForVerification(source);
            for (const auto& problem : index.Verify(source))
                Report(counters, true, "secondary_index_invalid", path, problem);
        } catch (const std::runtime_error& error) {
            Report(counters, true, "secondary_index_invalid", path, error.what());
        }
    }
}

template <typename T>
[[nodiscard]] bool ParseNumber(std::string_view text, T* value) {
    if (text.empty()) return false;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), *value);
    return error == std::errc{} && end == text.data() + text.size();
}

struct ArchiveBase {
    chunkdb::ArchiveBaseDescriptor descriptor;
    std::optional<chunkdb::ChunkStateImage> image;
};

ArchiveBase ReadArchiveBase(const std::filesystem::path& directory, const chunkdb::Geometry& geometry,
    const chunkdb::StoreManifest& manifest, chunkdb::ChunkCoord coord, std::uint64_t first) {
    const auto path = directory / chunkdb::ArchiveBaseFileName(coord, geometry.dims(), first);
    const auto size = chunkdb::ArchiveBaseDescriptorBytes(geometry.dims());
    const auto bytes = ReadSmallRecord(path, size);
    if (bytes.size() != size)
        throw std::runtime_error("archive base descriptor has wrong length");
    ArchiveBase result{.descriptor = chunkdb::ParseArchiveBaseDescriptor(bytes, geometry.dims(), manifest.store_id,
        coord, first, chunkdb::kMaxChunkImageFileBytes), .image = {}};
    (void)geometry.LayoutAt(result.descriptor.base_schema);
    const auto linked = directory / (chunkdb::ChunkFileStem(coord, geometry.dims()) + "." + std::to_string(first) + ".chk");
    if (result.descriptor.kind == chunkdb::ArchiveBaseKind::kImage) {
        const auto raw = chunkdb::LoadChunkImageFile(linked, geometry, coord, manifest.store_id, manifest.features);
        auto image = chunkdb::ParseChunkImage(raw, geometry, coord, manifest.store_id, manifest.features);
        chunkdb::ValidatePinnedArchiveBaseImage(result.descriptor, {.dims = geometry.dims(), .epoch = manifest.store_id,
            .coord = coord, .revision = image.revision, .commit_time_ms = image.commit_time_ms,
            .schema_version = image.schema_version}, raw, chunkdb::kMaxChunkImageFileBytes);
        result.image = std::move(image);
    } else if (std::filesystem::exists(linked)) {
        throw std::runtime_error("non-image archive base has an unexpected pinned image");
    }
    return result;
}

void VerifyFeedArtifacts(
    const std::filesystem::path& root,
    const chunkdb::Geometry& geometry,
    const chunkdb::StoreManifest& manifest,
    VerifyCounters* counters) {
    const bool enabled = (manifest.features.incompat & chunkdb::kFeatureFeedSlots) != 0U;
    const auto records_path = root / chunkdb::kFeedSlotsFileName;
    try {
        const auto records = chunkdb::ReadFeedSlotRecords(root, manifest.store_id, geometry.dims());
        if (records) {
            ++counters->checked;
            ObserveRevision(counters, records->durable_watermark);
            for (const auto& slot : records->slots) {
                ObserveRevision(counters, slot.written);
                for (const auto& partition : slot.partitions) ObserveRevision(counters, partition.written);
            }
            if (!enabled) Report(counters, true, "feed_slots_without_feature", records_path, "feed slots feature is absent");
            if (records->filter_format && (manifest.features.incompat & chunkdb::kFeatureSlotFilters) == 0U)
                Report(counters, true, "slot_filters_without_feature", records_path, "slot filters feature is absent");
            if (records->partition_format && (manifest.features.incompat & chunkdb::kFeatureSlotPartitions) == 0U)
                Report(counters, true, "slot_partitions_without_feature", records_path, "slot partitions feature is absent");
        }
    } catch (const std::exception& error) {
        ++counters->checked;
        Report(counters, true, "feed_slots_invalid", records_path, error.what());
    }
    const auto directory = root / chunkdb::kFeedArchiveDirName;
    if (!std::filesystem::exists(directory)) return;
    if (!enabled) Report(counters, true, "feed_archives_without_feature", directory, "feed slots feature is absent");
    if (!std::filesystem::is_directory(directory)) {
        Report(counters, true, "feed_archive_directory_invalid", directory, "expected a directory");
        return;
    }
    bool has_archive = false;
    for (const auto& file : chunkdb::backup_detail::DirectoryEntries(directory)) {
        const auto name = file.path().filename().string();
        if (!file.is_regular_file()) {
            Report(counters, false, "unexpected_entry", file.path(), "");
            continue;
        }
        if (IsTmpArtifactName(name)) {
            Report(counters, false, "tmp_artifact", file.path(), "");
            continue;
        }
        ++counters->checked;
        chunkdb::ChunkCoord coord{};
        std::uint64_t first = 0U, last = 0U;
        const auto dot = name.find('.');
        const auto extension = file.path().extension().string();
        const auto range = dot == std::string::npos ? std::string_view{} :
            std::string_view(name).substr(dot + 1U, name.size() - dot - 1U - extension.size());
        const bool base = extension == ".chk";
        const bool descriptor = extension == ".base";
        if (extension == ".wal") {
            try {
                const auto segment = chunkdb::ParseFeedArchiveWalName(name, geometry.dims());
                if (!segment) {
                    ReportInfo(counters, "foreign_entry", file.path(), "not an archived WAL");
                    continue;
                }
                coord = segment->coord;
                first = segment->first;
                last = segment->last;
            } catch (const std::runtime_error& error) {
                Report(counters, true, "feed_archive_name_invalid", file.path(), error.what());
                continue;
            }
        } else if ((!base && !descriptor) || dot == std::string::npos ||
            !chunkdb::ParseChunkFileStem(name.substr(0U, dot), geometry.dims(), &coord) ||
            !ParseNumber(range, &first) || first == 0U || range != std::to_string(first)) {
            Report(counters, true, "feed_archive_name_invalid", file.path(), "");
            continue;
        }
        try {
            if (descriptor) {
                const auto binding = ReadArchiveBase(directory, geometry, manifest, coord, first);
                ObserveRevision(counters, binding.descriptor.base_revision);
                continue;
            }
            if (base) {
                const auto image = chunkdb::ParseChunkImage(chunkdb::LoadChunkImageFile(file.path(), geometry,
                    coord, manifest.store_id, manifest.features), geometry,
                    coord, manifest.store_id, manifest.features);
                if (image.revision >= first) throw std::runtime_error("base revision overlaps the archive WAL");
                ObserveRevision(counters, image.revision);
                const auto descriptor_path = directory / chunkdb::ArchiveBaseFileName(coord, geometry.dims(), first);
                if (std::filesystem::exists(descriptor_path)) {
                    (void)ReadArchiveBase(directory, geometry, manifest, coord, first);
                } else {
                    const auto current = chunkdb::ChunkDataPath(root, geometry, coord);
                    if (!std::filesystem::exists(current) ||
                        chunkdb::LoadChunkImageFile(current, geometry, coord, manifest.store_id, manifest.features) !=
                            chunkdb::LoadChunkImageFile(file.path(), geometry, coord, manifest.store_id, manifest.features))
                        throw std::runtime_error("staged archive image has no matching original live image");
                }
                // A base without an archive is valid after a crash before the
                // WAL rename, or during deletion of an acknowledged segment.
                continue;
            }
            has_archive = true;
            auto payload = std::vector<std::uint8_t>(geometry.ChunkPayloadBytes(), 0U);
            auto presence = std::vector<std::uint8_t>(chunkdb::ChunkPresenceBitmapBytes(geometry), 0U);
            chunkdb::ChunkVars vars;
            std::shared_ptr<const chunkdb::ChunkColumnState> chunk_columns;
            auto binding = ReadArchiveBase(directory, geometry, manifest, coord, first);
            const auto base_revision = binding.descriptor.base_revision;
            const auto base_schema = binding.descriptor.base_schema;
            if (binding.image) {
                auto image = std::move(*binding.image);
                payload = std::move(image.payload);
                presence = std::move(image.presence_bitmap);
                vars = std::move(image.vars);
                chunk_columns = std::move(image.chunk_columns);
            } else {
                payload.assign(geometry.LayoutAt(base_schema).payload_bytes(), 0U);
                if (base_revision != 0U) chunk_columns = chunkdb::DefaultChunkColumnsAt(geometry, base_schema);
            }
            chunkdb::SharedFileInput input(file.path());
            const auto extent = Measure(input, file.path());
            const auto header_size = chunkdb::ChunkWalHeaderBytes(geometry.dims());
            if (extent < header_size + 12U) throw std::runtime_error("archive WAL has no producing frame");
            std::vector<std::uint8_t> first_revision(8U);
            input.seekg(static_cast<std::streamoff>(header_size + 4U));
            input.read(reinterpret_cast<char*>(first_revision.data()), static_cast<std::streamsize>(first_revision.size()));
            if (input.gcount() != static_cast<std::streamsize>(first_revision.size()))
                throw std::runtime_error("archive first revision read failed");
            input.seekg(0);
            const auto replay = chunkdb::ReplayWalStream(input, extent, geometry, coord, manifest.store_id,
                manifest.features, base_revision, base_schema, &payload, &presence, &vars, nullptr, &chunk_columns,
                {}, binding.descriptor.base_time_ms);
            if (!replay.replayable || replay.tail_truncated_or_corrupt || !replay.vars_problem.empty())
                throw std::runtime_error("archive WAL is damaged: " + replay.stop_reason + " " + replay.vars_problem);
            if (replay.applied_frames == 0U || chunkdb::ReadLe64(first_revision, 0U) != first || replay.revision != last)
                throw std::runtime_error("archive revision range disagrees with its name");
            ObserveRevision(counters, last);
        } catch (const std::exception& error) {
            Report(counters, true, base || descriptor ? "feed_archive_base_invalid" : "feed_archive_wal_invalid", file.path(), error.what());
        }
    }
    if (has_archive) {
        try {
            // Each archived WAL was checked above. Its order with the live
            // ones is settled only once a writer has recovered them.
            const auto snapshot = root / "chunkdb.snapshot";
            std::uint64_t generation = 0U;
            if (Present(snapshot) && chunkdb::TryParseSnapshotGenerationRecord(
                    ReadFixedStoreRecord(snapshot, chunkdb::kSnapshotGenerationRecordSize), &generation) &&
                (generation & 1U) != 0U) {
                Report(counters, false, "feed_archive_history_unchecked", directory,
                    "an open or interrupted writer session; the next read-write open runs recovery");
                return;
            }
            auto reader = chunkdb::FeedArchiveAccess::Create(root, geometry, manifest.store_id,
                {manifest.store_id, 0U}, std::numeric_limits<std::uint64_t>::max(), {}, manifest.features);
            while (reader.Next()) {}
        } catch (const std::exception& error) {
            Report(counters, true, "feed_archive_history_invalid", directory, error.what());
        }
    }
}

enum class TableVerifyContext { kCatalog, kDetached, kStandalone };

// Verifies one table directory (a store): its manifest, bookkeeping, chunk
// images, WALs and conditional intents.
void VerifyTable(const std::filesystem::path& data_dir, VerifyCounters* counters,
    std::optional<chunkdb::CommitOwnerScope> owner_scope, TableVerifyContext context = TableVerifyContext::kCatalog,
    std::span<const chunkdb::CommitGroupMember> group = {}) {
    counters->highest_revision = 0;
    bool initialized_marker_present = false;

    // Chunk artifacts are interpreted with the geometry the store was
    // created with, which only the manifest records.
    const auto manifest_path = chunkdb::StoreManifestPath(data_dir);
    std::optional<chunkdb::Geometry> store_geometry;
    std::optional<chunkdb::StoreManifest> store_manifest;
    ++counters->checked;
    try {
        const auto manifest = chunkdb::ReadStoreManifest(data_dir);
        if (manifest.has_value()) {
            if (context != TableVerifyContext::kCatalog) owner_scope = manifest->commit_owner;
            if (context == TableVerifyContext::kStandalone && owner_scope &&
                owner_scope->role != chunkdb::CommitOwnerRole::kStandalone) {
                Report(counters, true, "feature_ownership_invalid", manifest_path, "verify the catalog that owns this table");
                return;
            }
            if (manifest->commit_owner != owner_scope)
                throw std::runtime_error("table owner scope differs from its admitted catalog");
            ReportFeatures(counters, manifest_path, manifest->features);
            if ((manifest->features.incompat & chunkdb::kFeatureActivation) != 0U ||
                (manifest->features.incompat & chunkdb::kFeatureMigrations) != 0U)
                Report(counters, true, "table_directory_feature", manifest_path, "directory-only feature on table");
            const bool supports_shared_redo = (manifest->features.incompat & chunkdb::kFeatureSharedDurabilityLog) != 0U &&
                !manifest->follower &&
                chunkdb::DecodeTableOptions(manifest->options).durability_mode != chunkdb::DurabilityMode::kRelaxed;
            const auto unknown = chunkdb::UnknownFeatures(manifest->features,
                supports_shared_redo ? chunkdb::kKnownFeatures : chunkdb::kCommonOpenFeatures);
            if (unknown.incompat != 0U) {
                Report(
                    counters,
                    true,
                    "manifest_unknown_features",
                    manifest_path,
                    "store uses features this build does not support (unknown " +
                        chunkdb::DescribeFeatures(unknown) +
                        "); chunk artifacts were not checked");
            } else {
                if (unknown.ro_compat != 0U || unknown.compat != 0U) {
                    Report(
                        counters,
                        false,
                        "manifest_unknown_features",
                        manifest_path,
                        "unknown " + chunkdb::DescribeFeatures(unknown) +
                            "; data owned by those features was not checked");
                }
                store_geometry.emplace(manifest->geometry, manifest->schema, *manifest->chunk_schema);
                if (manifest->lineage) ObserveRevision(counters, manifest->lineage->fork_revision);
                store_manifest = manifest;
            }
        } else {
            Report(
                counters,
                true,
                "manifest_missing",
                manifest_path,
                "table without a manifest; its chunk artifacts were not checked");
        }
    } catch (const std::exception& e) {
        Report(
            counters,
            true,
            "manifest_invalid",
            manifest_path,
            std::string(e.what()) + "; chunk artifacts were not checked");
    }

    const bool standalone_owner = store_manifest && owner_scope && owner_scope->role == chunkdb::CommitOwnerRole::kStandalone;
    if (standalone_owner) {
        const auto path = data_dir / kGroupOwnerName;
        ++counters->checked;
        try {
            if (!Present(path)) {
                Report(counters, true, "group_owner_missing", path, "standalone store without its canonical owner root");
                return;
            }
            (void)chunkdb::CommitOwnerBootstrap::ReadInactiveRoot(data_dir, *owner_scope);
        } catch (const std::invalid_argument& error) {
            Report(counters, true, "group_owner_invalid", path, error.what());
            return;
        } catch (const std::runtime_error& error) {
            Report(counters, true, "group_owner_invalid", path, error.what());
            return;
        }
    }

    std::optional<chunkdb::SharedDurabilityRecovery> shared_redo;
    if (store_manifest && (store_manifest->features.incompat & chunkdb::kFeatureSharedDurabilityLog) != 0U) {
        const auto path = data_dir / chunkdb::kSharedDurabilityDirectory;
        ++counters->checked;
        try {
            shared_redo.emplace(data_dir, *store_geometry, store_manifest->store_id, store_manifest->features);
            if (shared_redo->has_torn_group())
                Report(counters, false, "shared_durability_group_torn", shared_redo->active_path(),
                    "writer recovery will remove the last group");
        } catch (const std::runtime_error& error) {
            Report(counters, true, "shared_durability_log_invalid", path, error.what());
            return;
        }
    }

    std::optional<CheckedIndex> index;
    if (store_geometry && store_manifest) {
        try { index = VerifyIndex(data_dir, *store_geometry, *store_manifest, counters); }
        catch (const std::exception& error) {
            Report(counters, true, "coordinate_index_invalid", data_dir / chunkdb::kChunkIndexFileName, error.what());
        }
        if (index) {
            try {
                index->wal_cuts = VisibilityCuts(data_dir, *store_geometry, *store_manifest, shared_redo.has_value());
                // The directory preflight checked the entire suffix, including
                // installed members. Native replay checks the preceding cut.
                for (const auto& member : group) {
                    if (member.table_epoch == store_manifest->store_id &&
                        !index->wal_cuts.emplace(member.coord, member.wal_before_bytes).second)
                        throw std::runtime_error("overlapping group and table rollback cuts");
                }
            } catch (const std::exception& error) {
                Report(counters, true, "rollback_visibility_invalid", chunkdb::ConditionalIntentDirectory(data_dir), error.what());
                index.reset();
            }
        }
        VerifyFeedArtifacts(data_dir, *store_geometry, *store_manifest, counters);
    }

    std::uint64_t feed_recovery_ceiling = 0U;
    const auto feed_recovery_path = data_dir / chunkdb::kFeedRecoveryFileName;
    try {
        if (const auto ceiling = chunkdb::ReadFeedRecoveryCeiling(data_dir)) {
            ++counters->checked;
            feed_recovery_ceiling = *ceiling;
            // Revisions below the ceiling may have reached a reader.
            ObserveRevision(counters, *ceiling - 1U);
        }
    } catch (const std::exception& e) {
        ++counters->checked;
        Report(counters, true, "feed_recovery_invalid", feed_recovery_path, e.what());
    }

    const auto version_path = data_dir / "chunkdb.version";
    std::error_code version_exists_ec;
    const bool version_present =
        std::filesystem::exists(version_path, version_exists_ec);
    if (version_exists_ec) {
        Report(
            counters,
            true,
            "version_clock_uninspectable",
            version_path,
            version_exists_ec.message());
    } else if (version_present) {
        ++counters->checked;
        try {
            const auto bytes = ReadFixedStoreRecord(version_path, chunkdb::kVersionClockRecordSize);
            std::uint64_t ceiling = 0;
            if (!chunkdb::TryParseVersionClockRecord(bytes, &ceiling)) {
                Report(
                    counters,
                    true,
                    "version_clock_invalid",
                    version_path,
                    bytes.empty() ? "expected exactly 16 bytes" : "expected checked CKVR/u64/CRC32 record");
            } else if (ceiling < feed_recovery_ceiling) {
                Report(counters, true, "version_clock_invalid", version_path,
                    "ceiling " + std::to_string(ceiling) + " is below the live watch recovery ceiling " +
                        std::to_string(feed_recovery_ceiling) + "; run chunkdb_admin rebuild-version-clock offline");
            }
        } catch (const std::exception& e) {
            Report(
                counters,
                true,
                "version_clock_unreadable",
                version_path,
                e.what());
        }
    }

    const auto position_path = data_dir / chunkdb::kTablePositionFileName;
    if (Present(position_path)) {
        ++counters->checked;
        try {
            (void)chunkdb::ParseTablePosition(ReadFixedStoreRecord(position_path, chunkdb::kTablePositionRecordSize));
        } catch (const std::exception& error) {
            Report(counters, true, "table_position_invalid", position_path, error.what());
        }
    }

    const auto snapshot_path = data_dir / "chunkdb.snapshot";
    std::error_code snapshot_exists_ec;
    if (std::filesystem::exists(
            snapshot_path, snapshot_exists_ec)) {
        ++counters->checked;
        try {
            std::uint64_t generation = 0;
            const auto bytes = ReadFixedStoreRecord(snapshot_path, chunkdb::kSnapshotGenerationRecordSize);
            if (!chunkdb::TryParseSnapshotGenerationRecord(
                    bytes,
                    &generation)) {
                Report(
                    counters,
                    true,
                    "snapshot_generation_invalid",
                    snapshot_path,
                    bytes.empty() ? "expected exactly 16 bytes" : "expected checked CKSG/u64/CRC32 record");
            } else if ((generation & 1U) != 0U) {
                // The fence is odd for the whole writer session, so every
                // crash leaves it odd: the next writer open runs recovery.
                // That is pending work, not damage; artifact checks below
                // still report any real damage as errors.
                Report(
                    counters,
                    false,
                    "snapshot_generation_recovery_required",
                    snapshot_path,
                    "odd generation=" +
                        std::to_string(generation) +
                        " names an open writer session or a crashed writer;"
                        " the next read-write open runs recovery");
            }
        } catch (const std::exception& e) {
            Report(
                counters,
                true,
                "snapshot_generation_unreadable",
                snapshot_path,
                e.what());
        }
    } else if (snapshot_exists_ec) {
        Report(
            counters,
            true,
            "snapshot_generation_uninspectable",
            snapshot_path,
            snapshot_exists_ec.message());
    }

    const auto initialized_path = data_dir / ".chunkdb.initialized";
    std::error_code initialized_exists_ec;
    if (std::filesystem::exists(initialized_path, initialized_exists_ec)) {
        initialized_marker_present = true;
        ++counters->checked;
        try {
            const auto bytes = ReadFixedStoreRecord(initialized_path, chunkdb::kInitializedMarkerRecordSize);
            if (!chunkdb::IsValidInitializedStoreMarker(
                    bytes)) {
                Report(
                    counters,
                    true,
                    "initialized_marker_invalid",
                    initialized_path,
                    bytes.empty() ? "expected exactly 16 bytes" : "expected checked CKID/u64(1)/CRC32 record");
            }
        } catch (const std::exception& e) {
            Report(
                counters,
                true,
                "initialized_marker_unreadable",
                initialized_path,
                e.what());
        }
    } else if (initialized_exists_ec) {
        Report(
            counters,
            true,
            "store_marker_uninspectable",
            initialized_path,
            initialized_exists_ec.message());
    }

    std::set<chunkdb::ChunkCoord> checked_coords;
    const bool verify_secondary = counters->damage == nullptr && index && !store_manifest->indexes.empty();
    std::map<chunkdb::ChunkCoord, std::pair<std::uint64_t, bool>> secondary_chunks;
    std::map<chunkdb::ChunkCoord, std::uint64_t> secondary_checkpoints;
    const auto check_coord = [&](const chunkdb::ChunkCoord& coord) {
        if (!checked_coords.insert(coord).second) return;
        const auto check = VerifyChunkArtifacts(data_dir, *store_geometry, *store_manifest, coord,
            index ? &*index : nullptr, counters, nullptr, shared_redo ? &*shared_redo : nullptr);
        if (verify_secondary && check.complete && check.revision != 0U)
            secondary_chunks.emplace(coord, std::pair{check.revision, check.populated});
        if (verify_secondary && check.checkpoint_revision != 0U)
            secondary_checkpoints.emplace(coord, check.checkpoint_revision);
    };
    for (const auto& entry : chunkdb::backup_detail::DirectoryEntries(data_dir)) {
        const auto name = entry.path().filename().string();

        // chunkdb_admin quarantine set these chunk files aside; the table
        // no longer reads them.
        if (name == chunkdb::kQuarantineDirName && entry.is_directory()) {
            for (const auto& quarantined : chunkdb::backup_detail::DirectoryEntries(entry.path())) {
                const auto record_path = quarantined.path() / std::string(chunkdb::kQuarantineRecordName);
                if (!std::filesystem::exists(record_path)) {
                    Report(counters, false, "quarantine_interrupted", quarantined.path(),
                        "no record; run chunkdb_admin quarantine for this chunk again before starting the server");
                    continue;
                }
                try {
                    const auto record = chunkdb::ParseQuarantineRecord(chunkdb::LoadFile(record_path));
                    std::string files;
                    for (const auto& file : record.files) files += (files.empty() ? "" : ", ") + file.name;
                    ReportInfo(counters, "chunk_quarantined", quarantined.path(), files);
                    // A live file the record holds: the tool stopped before it
                    // removed it, and the table may still refuse to open.
                    const bool own = store_geometry && store_manifest && record.table_epoch == store_manifest->store_id;
                    for (const auto& file : own ? record.files : std::vector<chunkdb::QuarantineFile>{}) {
                        const auto live = file.name.ends_with(".wal") ? chunkdb::ChunkWalPath(data_dir, *store_geometry, record.coord)
                                                                       : chunkdb::ChunkDataPath(data_dir, *store_geometry, record.coord);
                        if (!std::filesystem::is_regular_file(std::filesystem::symlink_status(live))) continue;
                        const auto bytes = chunkdb::LoadFile(live);
                        if (bytes.size() == file.size && chunkdb::Crc32(bytes) == file.crc32)
                            Report(counters, false, "quarantine_interrupted", live,
                                "run chunkdb_admin quarantine for this chunk again before starting the server");
                    }
                } catch (const std::exception& error) {
                    Report(counters, false, "quarantine_record_invalid", record_path, error.what());
                }
            }
            continue;
        }

        // Process-lock artifacts and OS metadata are not storage state.
        if (name.rfind(".chunkdb", 0) == 0 || name.rfind(".", 0) == 0) {
            continue;
        }
        if (name == chunkdb::kIndexesDirectoryName) continue;
        if (name == kGroupOwnerName && standalone_owner) continue;
        if (IsGroupOwnerName(name)) {
            ReportUnclaimedGroupOwner(counters, entry.path());
            continue;
        }

        if (entry.is_regular_file()) {
            if (IsTmpArtifactName(name)) {
                Report(counters, false, "tmp_artifact", entry.path(), "");
                continue;
            }
            if (name == chunkdb::kStoreManifestFileName || name.rfind("chunkdb.", 0) == 0) {
                continue;
            }
            const auto ext = entry.path().extension();
            if (ext == ".chk" || ext == ".wal" || ext == ".rgn" || ext == ".rollback") {
                // Chunk data outside any chunk directory is never read.
                Report(counters, name.starts_with("C_"), "unexpected_file", entry.path(), "");
            } else {
                ReportInfo(counters, "foreign_entry", entry.path(), "not chunkdb data; ignored");
            }
            continue;
        }

        if (!entry.is_directory()) {
            if (name.starts_with("L_")) Report(counters, true, "large_chunk_path_invalid", entry.path(), "expected a plain directory");
            continue;
        }

        if (!store_geometry) continue;
        chunkdb::LargeChunkCoord large{};
        if (!chunkdb::ParseLargeChunkName(name, store_geometry->dims(), &large)) {
            if (name.starts_with("L_")) {
                Report(counters, true, "large_chunk_name_invalid", entry.path(), "noncanonical or wrong-dimensional coordinate");
                continue;
            }
            ReportInfo(counters, "foreign_entry", entry.path(), "not chunkdb data; ignored");
            continue;
        }
        try { chunkdb::RequirePlainPath(entry.path(), true); }
        catch (const std::exception& error) {
            Report(counters, true, "large_chunk_path_invalid", entry.path(), error.what());
            continue;
        }
        const chunkdb::Geometry& geometry = *store_geometry;

        for (const auto& file : chunkdb::backup_detail::DirectoryEntries(entry.path())) {
            const auto file_name = file.path().filename().string();
            if (!file.is_regular_file()) {
                Report(counters, file_name.starts_with("C_"), "unexpected_entry", file.path(), "");
                continue;
            }
            if (IsTmpArtifactName(file_name)) {
                Report(counters, false, "tmp_artifact", file.path(), "");
                continue;
            }
            const auto ext = file.path().extension();
            chunkdb::ChunkCoord coord{};
            const bool coord_ok =
                chunkdb::ParseChunkFileStem(file.path().stem().string(), geometry.dims(), &coord);

            if (ext == ".chk" || ext == ".wal") {
                try { chunkdb::RequirePlainPath(file.path()); }
                catch (const std::exception& error) {
                    Report(counters, true, "chunk_path_invalid", file.path(), error.what());
                    continue;
                }
                if (!coord_ok) {
                    ++counters->checked;
                    Report(counters, true, ext == ".chk" ? "chunk_name_invalid" : "wal_name_invalid", file.path(), "noncanonical or wrong-dimensional coordinate");
                    continue;
                }
                const auto expected = geometry.ChunkToLarge(coord);
                if (expected != large) {
                    ++counters->checked;
                    Report(counters, true, ext == ".chk" ? "chunk_misplaced" : "wal_misplaced", file.path(),
                        "expected_dir=" + chunkdb::LargeChunkDirectory({}, expected, geometry.dims()).string());
                    continue;
                }
                check_coord(coord);
            } else if (chunkdb::IsChunkCountFileName(file.path())) {
                // Verified with the shard's coordinate index.
            } else if (file_name == chunkdb::kChunkIndexFileName || file_name == std::string(chunkdb::kChunkIndexFileName) + ".compact") {
                if (file_name.ends_with(".compact") && index && !index->inventory.compaction_pending)
                    Report(counters, false, "index_compaction_staging_unpublished", file.path(), "no pending inventory decision");
            } else if (ext == ".rollback") {
                // Conditional intents live in `.chunkdb.intents/`;
                // startup recovery no longer scans chunk directories
                // for them, so an intent here would never be repaired.
                ++counters->checked;
                Report(
                    counters,
                    true,
                    "conditional_intent_misplaced",
                    file.path(),
                    "expected under " +
                        chunkdb::ConditionalIntentDirectory(data_dir).string());
            } else {
                Report(counters, false, "unexpected_file", file.path(), "");
            }
        }
    }
    if (shared_redo) {
        for (const auto& coord : shared_redo->RedoCoordinates()) check_coord(coord);
        if (index) {
            for (const auto& [coord, cut] : index->wal_cuts)
                if (cut != 0U) check_coord(coord);
        }
    }
    if (verify_secondary) {
        // A durable tombstone can be the entire replay base: checkpoint
        // removes both chunk files once the empty boundary is published.
        for (const auto& [coord, boundary] : index->retained) {
            if (boundary.kind != chunkdb::ChunkIndexKind::kDeleted) continue;
            secondary_chunks.try_emplace(coord, std::pair{boundary.revision, false});
            auto& checkpoint = secondary_checkpoints[coord];
            checkpoint = std::max(checkpoint, boundary.revision);
        }
        const chunkdb::IndexChunkSource source{
            .for_each = [&](const auto& visit) {
                for (const auto& [coord, state] : secondary_chunks) visit(coord, state.first, state.second);
            },
            .read = [&](const chunkdb::ChunkCoord& coord) {
                chunkdb::ChunkState state;
                VerifyChunkArtifacts(data_dir, *store_geometry, *store_manifest, coord, &*index, counters, &state,
                    shared_redo ? &*shared_redo : nullptr);
                if (state.version != secondary_chunks.at(coord).first)
                    throw std::runtime_error("chunk changed while verifying its secondary index");
                return state;
            },
            .retain_empty_revisions = true,
            .checkpoints = [&](const auto& visit) {
                for (const auto& [coord, revision] : secondary_checkpoints) visit(coord, revision);
            },
        };
        VerifySecondaryIndexes(data_dir, *store_geometry, *store_manifest, source, counters);
    }
    if (index && store_geometry) for (const auto& [coord, boundary] : index->unpublished) {
        const auto artifact = index->artifacts.find(coord);
        bool valid = artifact != index->artifacts.end() && artifact->second.revision >= boundary.revision;
        if (valid && artifact->second.revision == boundary.revision) {
            valid = artifact->second.time == boundary.commit_time_ms && !artifact->second.populated;
        }
        if (!valid) Report(counters, true, "index_unpublished_boundary_without_artifact",
            chunkdb::LargeChunkDirectory(data_dir, store_geometry->ChunkToLarge(coord), store_geometry->dims()) /
                chunkdb::kChunkIndexFileName, "unlisted empty boundary has no matching committed artifact");
    }
    // Conditional-intent artifacts live in one dedicated shallow
    // directory; validate each record and surface pending recovery work.
    const auto intent_dir = chunkdb::ConditionalIntentDirectory(data_dir);
    std::error_code intent_dir_ec;
    if (std::filesystem::exists(intent_dir, intent_dir_ec) && !intent_dir_ec) {
        for (const auto& file : chunkdb::backup_detail::DirectoryEntries(intent_dir)) {
            const auto file_name = file.path().filename().string();
            if (!file.is_regular_file()) {
                Report(counters, false, "unexpected_entry", file.path(), "");
                continue;
            }
            if (IsTmpArtifactName(file_name)) {
                Report(counters, false, "tmp_artifact", file.path(), "");
                continue;
            }
            if (file.path().extension() != ".rollback") {
                Report(counters, false, "unexpected_file", file.path(), "");
                continue;
            }
            if (chunkdb::IsTxnIntentArtifactName(file_name)) {
                // A checked transaction intent the next writer start
                // resolves.
                ++counters->checked;
                if (!store_manifest) {
                    Report(counters, true, "txn_intent_uncheckable", file.path(), "table manifest was not admitted");
                    continue;
                }
                try {
                    chunkdb::TxnIntent intent;
                    if (!chunkdb::IsTxnIntentFileName(file_name) ||
                        !chunkdb::TryParseTxnIntent(chunkdb::LoadRecoveryTxnIntent(file.path(),
                            store_manifest->geometry.dims, store_manifest->store_id), &intent,
                            store_manifest->geometry.dims, store_manifest->store_id) ||
                        file_name != chunkdb::TxnIntentPath(data_dir, intent.version).filename().string()) {
                        Report(
                            counters,
                            true,
                            "txn_intent_invalid",
                            file.path(),
                            "expected a checked transaction intent named txn-<version>.rollback");
                        continue;
                    }
                    ObserveRevision(counters, intent.version);
                    Report(
                        counters,
                        false,
                        intent.state == chunkdb::TxnIntentState::kRollback ? "txn_rollback_pending"
                                                                           : "txn_commit_cleanup_pending",
                        file.path(),
                        intent.state == chunkdb::TxnIntentState::kRollback
                            ? "startup will truncate " + std::to_string(intent.entries.size()) +
                                  " WALs to their boundaries"
                            : "startup will keep the committed frames of " + std::to_string(intent.entries.size()) +
                                  " chunks and remove the marker");
                } catch (const std::invalid_argument& e) {
                    // The loader names the file for startup errors; the report already has it.
                    std::string detail = e.what();
                    const auto named = "invalid transaction intent: " + file.path().string() + ": ";
                    if (detail.starts_with(named)) detail.erase(0, named.size());
                    Report(counters, true, "txn_intent_invalid", file.path(), detail);
                } catch (const std::exception& e) {
                    Report(counters, true, "txn_intent_unreadable", file.path(), e.what());
                }
                continue;
            }
            ++counters->checked;
            try {
                const auto intent_bytes = ReadSmallRecord(file.path(), 16U);
                std::uint64_t committed_wal_size = 0;
                chunkdb::ConditionalIntentState intent_state =
                    chunkdb::ConditionalIntentState::kRollback;
                if (!chunkdb::TryParseConditionalIntent(
                        intent_bytes, &intent_state, &committed_wal_size)) {
                    Report(
                        counters,
                        true,
                        "conditional_rollback_invalid",
                        file.path(),
                        "expected 16-byte CKRB-or-CKRC/u64/CRC32 record");
                    continue;
                }
                chunkdb::ChunkCoord coord;
                if (!store_geometry || !chunkdb::ParseConditionalIntentFileName(file_name, *store_geometry, &coord)) {
                    Report(
                        counters,
                        true,
                        "conditional_rollback_invalid",
                        file.path(),
                        store_geometry ? "expected the canonical WAL path flattened into a .rollback name"
                                       : "table manifest was not admitted");
                    continue;
                }
                Report(
                    counters,
                    false,
                    intent_state ==
                            chunkdb::ConditionalIntentState::kRollback
                        ? "conditional_rollback_pending"
                        : "conditional_commit_cleanup_pending",
                    file.path(),
                    intent_state ==
                            chunkdb::ConditionalIntentState::kRollback
                        ? "startup will restore WAL boundary=" +
                              std::to_string(committed_wal_size)
                        : "startup will preserve committed WAL and "
                          "remove marker; prior boundary=" +
                              std::to_string(committed_wal_size));
            } catch (const std::exception& e) {
                Report(
                    counters,
                    true,
                    "conditional_rollback_unreadable",
                    file.path(),
                    e.what());
            }
        }
    }

    if (!version_present && !version_exists_ec && initialized_marker_present) {
        Report(
            counters,
            true,
            "version_clock_missing",
            version_path,
            "initialized store cannot safely issue deterministic chunk versions; "
            "run chunkdb_admin rebuild-version-clock offline");
    } else if (!version_present && !version_exists_ec && !initialized_exists_ec && store_geometry) {
        const auto inventory = chunkdb::ScanStartupRecovery(data_dir);
        if (inventory.scan_error) {
            Report(counters, true, "version_clock_uninspectable", version_path,
                "both version records are missing and the startup inventory is unavailable: " +
                    inventory.scan_error.message() +
                    "; restore access to the table files before running chunkdb_admin rebuild-version-clock offline");
        } else if (inventory.wal_files != 0U || inventory.checkpoint_files != 0U || inventory.scan_capped ||
                   feed_recovery_ceiling != 0U) {
            Report(
                counters,
                true,
                "version_bookkeeping_missing",
                version_path,
                "both version records are missing and the startup inventory cannot prove this is a new store; "
                "run chunkdb_admin rebuild-version-clock offline");
        }
    }
}

// Verifies a catalog or, when allowed, a standalone store using its own manifest.
void VerifyDataDirectoryImpl(const std::filesystem::path& data_dir, VerifyCounters* counters, bool allow_standalone = false) {
    const auto manifest_path = chunkdb::DataDirManifestPath(data_dir);
    bool check_tables = false;
    bool standalone = false;
    std::optional<chunkdb::CommitOwnerScope> owner_scope;
    std::optional<chunkdb::DataDirManifest> manifest;
    try {
        const auto pending = chunkdb::CommitOwnerBootstrap::ReadPending(data_dir);
        const bool standalone_decision = pending && pending->kind == chunkdb::CommitOwnerBootstrapKind::kStandalone;
        standalone = allow_standalone && !Present(manifest_path) &&
            (pending ? standalone_decision : Present(chunkdb::StoreManifestPath(data_dir)));
        if (pending) {
            if (standalone_decision != standalone)
                throw std::runtime_error("standalone creation decision is not a catalog decision");
            std::optional<std::vector<std::uint8_t>> existing;
            if (standalone) {
                if (const auto manifest = chunkdb::ReadStoreManifest(data_dir))
                    existing = chunkdb::SerializeStoreManifest(*manifest);
            } else if (const auto manifest = chunkdb::ReadDataDirManifest(data_dir)) {
                existing = chunkdb::SerializeDataDirManifest(*manifest);
            }
            if (existing && *existing != pending->manifest)
                throw std::runtime_error("manifest differs from creation decision");
            Report(counters, false, "owner_bootstrap_pending", data_dir / chunkdb::kCommitOwnerBootstrapName,
                "initial owner publication requires a read-write open");
            if (!existing) return;
        }
    } catch (const std::exception& error) {
        Report(counters, true, "owner_bootstrap_invalid", data_dir, error.what()); return;
    }
    if (standalone) {
        VerifyTable(data_dir, counters, {}, TableVerifyContext::kStandalone);
        return;
    }
    ++counters->checked;
    try {
        manifest = chunkdb::ReadDataDirManifest(data_dir);
        if (!manifest.has_value()) {
            Report(
                counters, true, "data_dir_manifest_missing", manifest_path,
                "not an initialized chunkdb data directory; tables were not checked");
        } else {
            owner_scope = manifest->commit_owner;
            if (owner_scope) (void)chunkdb::CommitOwnerBootstrap::ReadInactiveRoot(data_dir, *owner_scope);
            else if (std::filesystem::symlink_status(data_dir / "chunkdb.groups.owner").type() != std::filesystem::file_type::not_found) {
                const auto pending = chunkdb::ReadFeatureActivationJournal(data_dir);
                if (!pending || pending->feature != chunkdb::kFeatureCommitGroups || !pending->commit_owner)
                    throw std::runtime_error("unclaimed canonical commit owner exists");
                chunkdb::ValidateFeatureActivationJournal(data_dir, *pending);
                (void)chunkdb::CommitOwnerBootstrap::ReadInactiveRoot(data_dir, *pending->commit_owner);
            }
            ReportFeatures(counters, manifest_path, manifest->features);
            const auto unknown = chunkdb::UnknownFeatures(manifest->features, chunkdb::kCommonOpenFeatures);
            if (unknown.incompat != 0U) {
                Report(
                    counters, true, "data_dir_manifest_unknown_features", manifest_path,
                    "data directory uses features this build does not support (unknown " +
                        chunkdb::DescribeFeatures(unknown) + "); tables were not checked");
            } else {
                if (unknown.ro_compat != 0U || unknown.compat != 0U) {
                    Report(
                        counters, false, "data_dir_manifest_unknown_features", manifest_path,
                        "unknown " + chunkdb::DescribeFeatures(unknown) +
                            "; data owned by those features was not checked");
                }
                check_tables = true;
            }
        }
    } catch (const std::exception& e) {
        Report(
            counters, true, "data_dir_manifest_invalid", manifest_path,
            std::string(e.what()) + "; tables were not checked");
    }

    std::string parked_swap_table;
    chunkdb::PendingPromotion promotion;
    const auto& promotion_successor = promotion.successor;
    bool promotion_inventory_valid = false;
    std::vector<chunkdb::CommitGroupMember> pending_group;
    if (check_tables) {
        if (Present(data_dir / chunkdb::kTxnGroupFile) || Present(data_dir / chunkdb::kTxnGroupOwner) ||
                Present(data_dir / chunkdb::kTxnRequestsFile)) {
            ++counters->checked;
            // A member with synchronous writes settles commits in its log.
            const bool synchronous = owner_scope && manifest->replication_term_vote &&
                manifest->replication_term_vote->synchronous;
            try {
                if (synchronous) {
                    if (!chunkdb::CheckManagedTxnFiles(data_dir, *owner_scope))
                        Report(counters, false, "transaction_requests_pending", data_dir / chunkdb::kTxnGroupFile,
                            "the next start finishes the publication of the retained request IDs");
                } else {
                    (void)chunkdb::TxnGroupJournal::Open(data_dir, owner_scope,
                        chunkdb::TxnGroupOpen::kSettled, &pending_group);
                }
                if (!pending_group.empty())
                    Report(counters, false, "transaction_group_pending", data_dir / chunkdb::kTxnGroupFile,
                        "checked all members, exclusive writer recovery required");
            } catch (const std::exception& error) {
                Report(counters, true, "transaction_group_invalid", data_dir / chunkdb::kTxnGroupFile, error.what());
            }
        }
        ++counters->checked;
        try {
            (void)chunkdb::ReadMigrationRecords(data_dir);
        } catch (const std::exception& error) {
            Report(counters, true, "migration_records_invalid", data_dir / chunkdb::kMigrationsFileName, error.what());
        }
        ++counters->checked;
        try {
            if (const auto journal = chunkdb::ReadMigrationJournal(data_dir)) {
                const auto state = chunkdb::ValidateMigrationJournal(data_dir, *journal);
                Report(counters, false, "migration_recovery_pending", data_dir / chunkdb::kMigrationPendingFileName,
                       (journal->catalog_operation ? "DROP TABLE or RENAME TO of table '" + journal->table + "'"
                                                   : "migration '" + journal->record.name + "'") +
                           (state == chunkdb::MigrationJournalState::kPrepared
                                ? " was not decided and requires a writer start to discard its preparation"
                                : " requires a writer start to finish publication"));
            }
        } catch (const std::exception& error) {
            Report(counters, true, "migration_pending_invalid", data_dir / chunkdb::kMigrationPendingFileName, error.what());
        }
        ++counters->checked;
        try {
            if (chunkdb::ValidatePendingTableSwap(data_dir, &parked_swap_table, &promotion)) {
                if (promotion_successor.empty()) {
                    Report(counters, false, "swap_recovery_pending", data_dir / chunkdb::kTableSwapPendingFileName,
                        "table swap requires a read-write start to finish");
                } else {
                    promotion.VerifyInventory();
                    promotion_inventory_valid = true;
                }
            }
        } catch (const std::exception& error) {
            Report(counters, true, "swap_pending_invalid", data_dir / chunkdb::kTableSwapPendingFileName, error.what());
        }
    }

    std::uint32_t pending_feature = 0U;
    std::optional<chunkdb::CommitOwnerScope> pending_owner;
    ++counters->checked;
    try {
        if (const auto journal = chunkdb::ReadFeatureActivationJournal(data_dir)) {
            chunkdb::ValidateFeatureActivationJournal(data_dir, *journal);
            pending_feature = journal->feature;
            pending_owner = journal->commit_owner;
            Report(counters, false, "feature_recovery_pending", data_dir / chunkdb::kFeaturePendingFileName,
                "activation decision requires a read-write start to finish publication");
        }
    } catch (const std::exception& error) {
        Report(counters, true, "feature_pending_invalid", data_dir / chunkdb::kFeaturePendingFileName, error.what());
        if (owner_scope) return;
    }

    const auto replication_pending_path = data_dir / chunkdb::kReplicationGenesisFileName;
    std::optional<chunkdb::ReplicationMembership> replication_pending;
    if (Present(replication_pending_path)) {
        ++counters->checked;
        try {
            if (!manifest) throw std::runtime_error("bootstrap decision has no valid data-directory manifest");
            replication_pending = chunkdb::ReadReplicationDecision(data_dir, *manifest);
            if (!replication_pending)
                throw std::runtime_error("bootstrap decision disappeared during verification");
            if (chunkdb::ReplicationGenesis::Digest(data_dir, *manifest, false) != replication_pending->genesis)
                throw std::runtime_error("bootstrap cut differs from the decided genesis");
            Report(counters, false, "replication_recovery_pending", replication_pending_path,
                "genesis decision requires a managed server start to finish bootstrap");
        } catch (const std::exception& error) {
            Report(counters, true, "replication_pending_invalid", replication_pending_path, error.what());
        }
    }
    const auto replication_log_path = data_dir / chunkdb::kReplicationDirectoryLogName;
    const auto replication_inventory_path = data_dir / chunkdb::kReplicationInventoryName;
    const auto replication_apply_path = data_dir / chunkdb::kReplicationApplyName;
    const auto replication_applied_path = data_dir / chunkdb::kReplicationAppliedName;
    const auto install = data_dir / chunkdb::kReplicationInstallName;
    if (Present(install)) {
        ++counters->checked;
        try {
            if (!manifest) throw std::runtime_error("snapshot install has no valid data-directory manifest");
            chunkdb::VerifyReplicationInstall(data_dir, *manifest);
            Report(counters, false, "replication_install_pending", install,
                "managed server startup must finish the guarded snapshot installation");
        } catch (const std::exception& error) {
            Report(counters, true, "replication_install_invalid", install, error.what());
        }
        return;
    }
    if ((manifest && manifest->replication_log_required) || Present(replication_log_path) ||
            Present(replication_inventory_path) || Present(replication_apply_path) || Present(replication_applied_path)) {
        ++counters->checked;
        try {
            if (!manifest) throw std::runtime_error("directory log has no valid data-directory manifest");
            const auto log = chunkdb::ReplicationDirectoryLog::Read(data_dir, *manifest, replication_pending);
            if (!log && Present(replication_apply_path))
                throw std::runtime_error("apply decision requires a committed directory log");
            if (!log && !manifest->replication_membership && !replication_pending)
                throw std::runtime_error("genesis inventory has no bootstrap or membership owner");
            // After the first synchronous write the tables no longer equal the
            // genesis. Reading the log checked every batch of it.
            const bool written = manifest->replication_term_vote && manifest->replication_term_vote->synchronous;
            if (log) {
                if (!written) chunkdb::VerifyManagedCatalog(data_dir, *manifest, *log);
            } else
                Report(counters, false, "replication_inventory_pending", replication_inventory_path,
                    "genesis inventory requires a managed server start to finish publication");
            if (log && written && log->committed() != log->applied()) {
                Report(counters, false, "replication_apply_pending", replication_log_path,
                    "the next start applies the replicated writes that the tables miss");
            } else if (log && (log->committed() != log->applied() || Present(replication_apply_path))) {
                Report(counters, false, "replication_apply_pending", replication_log_path,
                    "managed server startup must finish committed catalog replay");
            }
        } catch (const std::exception& error) {
            Report(counters, true, "replication_log_invalid", replication_log_path, error.what());
        }
    }

    for (const auto& entry : chunkdb::backup_detail::DirectoryEntries(data_dir)) {
        const auto name = entry.path().filename().string();
        if (name == chunkdb::kDataDirManifestFileName || name == chunkdb::kBackupMarkerName || name == "tables" ||
            name == chunkdb::kMigrationsFileName || name == chunkdb::kMigrationPendingFileName || name == chunkdb::kFeaturePendingFileName ||
            name == "chunkdb.groups.owner" || name == chunkdb::kCommitOwnerBootstrapName ||
            name == chunkdb::kTableSwapPendingFileName || name == chunkdb::kReplicationGenesisFileName ||
            name == chunkdb::kReplicationDirectoryLogName || name == chunkdb::kReplicationSegmentsName ||
            name == chunkdb::kReplicationInventoryName || name == chunkdb::kReplicationApplyName ||
            name == chunkdb::kReplicationAppliedName ||
            name.rfind(".chunkdb.lock", 0) == 0) {
            continue;
        }
        if (name == chunkdb::kCatalogRevisionFileName) {
            ++counters->checked;
            try {
                if (!chunkdb::ReadCatalogRevision(data_dir))
                    throw std::runtime_error("catalog revision record disappeared during verification");
            } catch (const std::exception& error) {
                // The next catalog statement or catalog watch replaces it with a new epoch.
                Report(counters, false, "catalog_revision_invalid", entry.path(), error.what());
            }
            continue;
        }
        if (name == chunkdb::kAppliedCatalogFileName) {
            ++counters->checked;
            try {
                (void)chunkdb::ReadAppliedCatalog(data_dir);
            } catch (const std::exception& error) {
                Report(counters, true, "applied_catalog_invalid", entry.path(), error.what());
            }
            continue;
        }
        if (name == chunkdb::kUsersFileName) {
            ++counters->checked;
            try {
                if (!std::filesystem::is_regular_file(entry.symlink_status()))
                    throw std::runtime_error("users record is not a regular file");
                const auto image = chunkdb::ReadUsersFileImage(data_dir);
                if (!image) throw std::runtime_error("users record disappeared");
                chunkdb::ValidateUsersImage(*image);
            } catch (const std::exception& error) {
                Report(counters, true, "users_invalid", entry.path(), error.what());
            }
            continue;
        }
        if (name == ".chunkdb.staging" || name == ".chunkdb.dropped" || name == chunkdb::kBackupStagingName) {
            const bool staging = name == ".chunkdb.staging";
            const bool backup = name == chunkdb::kBackupStagingName;
            for (const auto& leftover : chunkdb::backup_detail::DirectoryEntries(entry.path())) {
                if (staging && (leftover.path() == promotion_successor || leftover.path() == promotion.inventory)) continue;
                Report(
                    counters, false,
                    backup ? "interrupted_backup" : staging ? "interrupted_table_create" : "interrupted_table_drop",
                    leftover.path(),
                    backup ? "backup staging remains; the next backup or writer start removes recognized copies owned by this data directory; inspect unrecognized entries"
                            : staging ? "an unpublished table remains; a writer with the exclusive lock removes it"
                            : "a dropped table remains; a writer with the exclusive lock removes it");
            }
            continue;
        }
        if (IsTmpArtifactName(name)) {
            Report(counters, false, "tmp_artifact", entry.path(), "");
            continue;
        }
        if (name.rfind(".", 0) == 0) {
            continue;  // OS metadata
        }
        if (IsGroupOwnerName(name)) {
            ReportUnclaimedGroupOwner(counters, entry.path());
            continue;
        }
        if (name == chunkdb::kTxnGroupFile || name == chunkdb::kTxnGroupOwner || name == chunkdb::kTxnRequestsFile) continue;
        if (chunkdb::IsStoreEntryName(name)) {
            // Store state belongs inside a table; chunkdb never reads it here.
            Report(counters, false, "unexpected_entry", entry.path(), "not inside a table");
            continue;
        }
        ReportInfo(counters, "foreign_entry", entry.path(), "not chunkdb data; ignored");
    }

    const auto tables_dir = data_dir / "tables";
    if (!check_tables) return;
    const auto expected = pending_owner ? pending_owner : owner_scope;
    if (expected) {
        if (!Present(tables_dir)) return;
        try {
            chunkdb::RequirePlainPath(tables_dir, true);
        } catch (const std::runtime_error& error) {
            Report(counters, true, "feature_ownership_invalid", tables_dir, error.what());
            return;
        }
    } else if (!std::filesystem::is_directory(tables_dir)) {
        return;
    }
    std::vector<std::filesystem::path> tables;
    bool scopes_valid = true;
    for (const auto& entry : chunkdb::backup_detail::DirectoryEntries(tables_dir)) {
        const auto name = entry.path().filename().string();
        if (chunkdb::IsValidTableName(name) || name == parked_swap_table) {
            if (expected) {
                const auto status = entry.symlink_status();
                if (std::filesystem::is_symlink(status)) {
                    scopes_valid = false;
                    Report(counters, true, "feature_ownership_invalid", entry.path(), "redirected managed table directory");
                    continue;
                }
                if (std::filesystem::is_directory(status)) {
                    tables.push_back(entry.path());
                    continue;
                }
            } else if (entry.is_directory()) {
                tables.push_back(entry.path());
                continue;
            }
        }
        ReportInfo(counters, "foreign_entry", entry.path(), "not a table; ignored");
    }
    // A checked promotion successor still in staging is part of the verified
    // catalog even when the live name is empty.
    if (!promotion_successor.empty() && promotion_successor.parent_path() != tables_dir)
        tables.push_back(promotion_successor);
    std::sort(tables.begin(), tables.end());
    // Every table's owner context is checked before any table's chunks.
    std::set<chunkdb::StoreId> epochs;
    std::vector<std::optional<chunkdb::CommitOwnerScope>> table_scopes;
    for (const auto& table : tables) {
        std::optional<chunkdb::StoreManifest> manifest;
        try {
            manifest = chunkdb::ReadStoreManifest(table);
        } catch (const std::runtime_error& error) {
            if (expected) {
                ++counters->checked;
                Report(counters, true, "manifest_invalid", chunkdb::StoreManifestPath(table),
                    std::string(error.what()) + "; chunk artifacts were not checked");
                scopes_valid = false;
                continue;
            }
            // VerifyTable reports unreadable manifests in ungrouped catalogs.
        }
        if (!manifest) {
            if (expected) {
                ++counters->checked;
                Report(counters, true, "manifest_missing", chunkdb::StoreManifestPath(table),
                    "table without a manifest; chunk artifacts were not checked");
                scopes_valid = false;
            }
            table_scopes.push_back(expected);
            continue;
        }
        if (!epochs.insert(manifest->store_id).second) {
            scopes_valid = false;
            Report(counters, true, "feature_ownership_invalid", table, "duplicate table epoch");
        } else if (manifest->commit_owner != expected && !(pending_owner && !manifest->commit_owner)) {
            scopes_valid = false;
            Report(counters, true, "feature_ownership_invalid", table, "table owner scope differs from its admitted catalog");
        }
        table_scopes.push_back(manifest->commit_owner ? expected : std::optional<chunkdb::CommitOwnerScope>{});
    }
    if (!scopes_valid) return;
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        const auto& table = tables[i];
        const auto errors = counters->errors;
        VerifyTable(table, counters, table_scopes[i], TableVerifyContext::kCatalog, pending_group);
        if (counters->tables != nullptr) counters->tables->push_back({table, counters->highest_revision});
        if (check_tables) {
            try {
                const auto root = chunkdb::ReadDataDirManifest(data_dir);
                const auto manifest = chunkdb::ReadStoreManifest(table);
                if (root && manifest) {
                    const auto missing = chunkdb::TableScopedFeatures(root->features).incompat &
                        ~manifest->features.incompat & ~pending_feature;
                    if (missing != 0U) Report(counters, true, "feature_owner_missing", chunkdb::StoreManifestPath(table),
                        "directory enables missing table-owned bits " + chunkdb::DescribeFeatures({.incompat = missing}));
                }
            } catch (const std::exception& error) {
                Report(counters, true, "feature_ownership_invalid", table, error.what());
            }
        }
        if (table == promotion_successor && promotion_inventory_valid && counters->errors == errors)
            Report(counters, false, "swap_recovery_pending", data_dir / chunkdb::kTableSwapPendingFileName,
                "table promotion requires a read-write start to finish");
    }
}

}  // namespace


chunkdb::VerifyCounters chunkdb::VerifyDataDirectory(
    const std::filesystem::path& data_dir,
    std::ostream& out, bool features) {
    ::VerifyCounters counters;
    counters.out = &out;
    counters.features = features;
    if (Present(data_dir / kBackupIncompleteName) || Present(data_dir / kRestoreIncompleteName)) {
        Report(&counters, true, "backup_incomplete", data_dir, "copy publication has not completed");
        return counters;
    }
    const bool backup = Present(data_dir / kBackupMarkerName);
    if (backup) {
        ++counters.checked;
        std::vector<BackupSkippedChunk> skipped;
        try {
            auto record = ReadBackupRecord(data_dir);
            ValidateBackupInventory(data_dir, record);
            skipped = std::move(record.skipped);
        } catch (const std::exception& error) {
            Report(&counters, true, "backup_invalid", data_dir / kBackupMarkerName, error.what());
            return counters;
        }
        // BACKUP ... SKIP DAMAGED left these chunks out: the copy lacks them.
        for (const auto& chunk : skipped) {
            std::string coordinates = std::to_string(chunk.coord.x) + "," + std::to_string(chunk.coord.y);
            if (chunk.dims == 3U) coordinates += "," + std::to_string(chunk.coord.z);
            Report(&counters, false, "backup_chunk_skipped", data_dir / "tables" / chunk.table,
                "chunk " + coordinates + " was left out as damaged: " + chunk.code);
        }
    }
    VerifyDataDirectoryImpl(data_dir, &counters, !backup);
    return counters;
}

chunkdb::VerifyCounters chunkdb::VerifyWalArchive(const std::filesystem::path& source, std::ostream& out) {
    ::VerifyCounters counters;
    counters.out = &out;
    const auto archive = CanonicalBackupPath(source);
    for (const auto& name : ListBackupSourceDirectory(archive)) {
        const auto directory_name = name.string();
        if (!directory_name.starts_with("directory.")) continue;
        const auto directory = archive / name;
        std::map<std::uint64_t, std::filesystem::path> seals;
        try {
            for (const auto& file : ListBackupSourceDirectory(directory))
                if (const auto capture = ParseWalArchiveRecordName(file.string())) seals.emplace(*capture, directory / file);
        } catch (const std::exception& error) {
            Report(&counters, true, "wal_archive_directory_invalid", directory, error.what());
            continue;
        }
        std::map<StoreId, std::uint64_t> previous;
        std::map<std::filesystem::path, WalArchiveFile> files;
        std::set<std::filesystem::path> legacy_files;
        std::set<std::filesystem::path> metadata;
        std::map<std::filesystem::path, std::pair<StoreId, std::uint64_t>> manifests;
        std::map<StoreId, StoreManifest> definitions;
        for (const auto& [capture, path] : seals) {
            ++counters.checked;
            try {
                const auto seal = ReadWalArchiveRecord(path);
                const auto prior = previous.find(seal.chain);
                if (seal.captured_ms != capture || WalArchiveDirectoryDirName(seal.directory) != directory_name ||
                    (prior != previous.end() && seal.predecessor_ms != prior->second))
                    throw std::runtime_error("seal identity or predecessor does not match the archive inventory");
                previous[seal.chain] = capture;
                if (!seal.users.empty()) {
                    const auto users = directory / seal.users;
                    if (!metadata.contains(users)) {
                        (void)DecodeUsers(ReadWalArchiveMetadata(directory, seal.users, "users", "", kMaxUsersFileBytes));
                        metadata.insert(users);
                        ++counters.checked;
                    }
                }
                if (!seal.ledger.empty()) {
                    const auto ledger = directory / seal.ledger;
                    if (!metadata.contains(ledger)) {
                        (void)DecodeMigrationRecords(ReadWalArchiveMetadata(directory, seal.ledger,
                            "migrations", "", kMaxMigrationRecordsBytes), seal.directory);
                        metadata.insert(ledger);
                        ++counters.checked;
                    }
                }
                for (const auto& table : seal.tables) {
                    if (table.manifest.empty() && table.files.empty()) continue;
                    const auto parent = archive / WalArchiveTableDirName(table.epoch);
                    if (!table.manifest.empty()) {
                        const auto manifest = parent / table.manifest;
                        auto known = manifests.find(manifest);
                        if (known == manifests.end()) {
                            auto decoded = ParseStoreManifest(ReadWalArchiveMetadata(parent, table.manifest,
                                "table." + std::to_string(table.schema_version), ".manifest", kStoreManifestMaxSize));
                            known = manifests.emplace(manifest, std::pair{decoded.store_id, decoded.schema.version}).first;
                            const auto definition = definitions.find(table.epoch);
                            if (decoded.store_id == table.epoch &&
                                (definition == definitions.end() || definition->second.schema.version <= decoded.schema.version))
                                definitions.insert_or_assign(table.epoch, std::move(decoded));
                            ++counters.checked;
                        }
                        if (known->second != std::pair{table.epoch, table.schema_version})
                            throw std::runtime_error("archive table manifest has the wrong identity: " + manifest.string());
                    }
                    for (const auto& file : table.files) {
                        const auto [it, inserted] = files.try_emplace(parent / file.name, file);
                        if (inserted && !seal.coverage) legacy_files.insert(parent / file.name);
                        if (!inserted && !SameWalArchiveFile(it->second, file))
                            throw std::runtime_error("conflicting WAL archive inventory for " + file.name);
                        if (!it->second.digest && file.digest) it->second = file;
                    }
                }
            } catch (const std::exception& error) {
                Report(&counters, true, "wal_archive_seal_invalid", path, error.what());
            }
        }
        for (const auto& [path, entry] : files) {
            ++counters.checked;
            try {
                const auto input = OpenWalArchiveInventoryFile(path.parent_path(), entry);
                const auto epoch = *ParseWalArchiveTableDirName(path.parent_path().filename().string());
                if (entry.name.ends_with(".base")) {
                    for (const auto dims : {std::uint8_t{2U}, std::uint8_t{3U}}) {
                        ChunkCoord coord{};
                        std::uint64_t first = 0U;
                        if (!ParseArchiveBaseFileName(entry.name, dims, &coord, &first)) continue;
                        std::vector<std::uint8_t> bytes(ArchiveBaseDescriptorBytes(dims));
                        if (entry.size != bytes.size()) throw std::runtime_error("invalid archive descriptor length");
                        input->read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
                        if (!*input) throw std::runtime_error("cannot read archive descriptor");
                        const auto base = ParseArchiveBaseDescriptor(bytes, dims, epoch, coord, first, kMaxChunkImageFileBytes);
                        if (base.kind == ArchiveBaseKind::kImage && !legacy_files.contains(path)) {
                            auto image = path;
                            image.replace_extension(".chk");
                            const auto listed = files.find(image);
                            if (listed == files.end()) throw std::runtime_error("archive does not list the pinned base image: " + image.string());
                            if (listed->second.size != base.image_length || listed->second.digest != base.image_sha256)
                                throw std::runtime_error("pinned base image differs from its descriptor: " + image.string());
                        }
                        break;
                    }
                } else if (entry.name.ends_with(".wal")) {
                    auto definition = definitions.find(epoch);
                    if (definition == definitions.end()) {
                        // Detached epochs can outlive the last seal naming their manifest.
                        for (const auto& name : ListBackupSourceDirectory(path.parent_path())) {
                            const auto spelling = name.string();
                            if (!spelling.starts_with("table.") || !spelling.ends_with(".manifest")) continue;
                            const auto dot = spelling.find('.', 6U);
                            if (dot == std::string::npos) continue;
                            auto decoded = ParseStoreManifest(ReadWalArchiveMetadata(path.parent_path(), spelling,
                                spelling.substr(0U, dot), ".manifest", kStoreManifestMaxSize));
                            if (decoded.store_id != epoch) throw std::runtime_error("archive table manifest has the wrong epoch");
                            if (definition == definitions.end() || definition->second.schema.version <= decoded.schema.version)
                                definition = definitions.insert_or_assign(epoch, std::move(decoded)).first;
                        }
                    }
                    if (definition == definitions.end()) throw std::runtime_error("archive WAL has no table manifest");
                    const auto& manifest = definition->second;
                    const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
                    const auto segment = ParseWalArchiveSegmentName(entry.name, geometry.dims());
                    if (!segment) throw std::runtime_error("archive WAL name has the wrong dimensions");
                    if (!legacy_files.contains(path) && !files.contains(path.parent_path() /
                            ArchiveBaseFileName(segment->coord, geometry.dims(), segment->first)))
                        throw std::runtime_error("archive WAL does not list its replay descriptor");
                    const auto range = InspectWalStream(*input, entry.size, geometry, segment->coord, epoch, manifest.features);
                    if (range.first != segment->first || range.last != segment->last)
                        throw std::runtime_error("archive WAL range differs from its name");
                }
            }
            catch (const std::exception& error) { Report(&counters, true, "wal_archive_file_invalid", path, error.what()); }
        }
    }
    return counters;
}

chunkdb::RevisionSurvey chunkdb::SurveyRevisions(const std::filesystem::path& data_dir, std::ostream& out) {
    RevisionSurvey survey;
    ::VerifyCounters counters;
    counters.out = &out;
    counters.damage = &survey.damage;
    counters.tables = &survey.tables;
    VerifyDataDirectoryImpl(data_dir, &counters);
    survey.counters = static_cast<const chunkdb::VerifyCounters&>(counters);
    // A damaged root manifest is already counted as damage.
    if (survey.damage == 0U) {
        if (const auto root = ReadDataDirManifest(data_dir)) survey.version_floor = DataDirVersionFloor(*root);
    }
    return survey;
}

chunkdb::VerifyCounters chunkdb::VerifyTableDirectory(
    const std::filesystem::path& table_dir,
    std::ostream& out, std::uint64_t* highest_revision) {
    ::VerifyCounters counters;
    counters.out = &out;
    VerifyTable(table_dir, &counters, {}, TableVerifyContext::kDetached);
    if (highest_revision) *highest_revision = counters.highest_revision;
    return counters;
}

chunkdb::ChunkFileCheck chunkdb::CheckChunkFiles(const std::filesystem::path& root, const Geometry& geometry,
    const StoreId& epoch, FeatureFlags features, const ChunkCoord& coord,
    const std::optional<ChunkIndexRecord>& retained, std::optional<std::uint64_t> wal_cut, bool check_wal,
    std::optional<std::uint64_t> wal_bytes, const std::function<void()>& read_checkpoint,
    const ChunkPresenceVisitor& visit_presence, ChunkState* state, const SharedDurabilityRecovery* shared_redo) {
    ChunkFileCheck result;
    const auto report = [&result](bool error, std::string code, const std::filesystem::path& path, std::string detail) {
        result.findings.push_back({error, std::move(code), path, std::move(detail)});
    };
    const auto image_path = ChunkDataPath(root, geometry, coord);
    const auto wal_path = ChunkWalPath(root, geometry, coord);
    std::vector<std::uint8_t> payload(geometry.ChunkPayloadBytes(), 0U);
    std::vector<std::uint8_t> presence(ChunkPresenceBitmapBytes(geometry), 0U);
    ChunkVars vars;
    std::shared_ptr<const ChunkColumnState> columns;
    std::uint64_t revision = 0U, time = 0U, schema = 0U;
    if (std::filesystem::exists(image_path)) {
        ++result.files;
        try {
            FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kImageRead, coord);
            auto image = ParseChunkImage(LoadChunkImageFile(image_path, geometry, coord, epoch, features),
                geometry, coord, epoch, features);
            payload = std::move(image.payload); presence = std::move(image.presence_bitmap);
            vars = std::move(image.vars); columns = std::move(image.chunk_columns);
            revision = image.revision; time = image.commit_time_ms; schema = image.schema_version;
            result.revisions.push_back(revision);
            result.checkpoint_revision = revision;
            if (visit_presence) visit_presence(image_path, revision, time, presence);
        } catch (const std::exception& error) {
            report(true, "chunk_image_invalid", image_path, error.what());
            return result; // An invalid image grants no empty replay base.
        }
    }
    if (!check_wal) return result;
    const auto image_revision = revision;
    try {
        if (retained) ApplyBoundary(geometry, *retained, revision, time, schema, payload, presence, vars, columns);
        auto view = shared_redo ? shared_redo->OpenWal(coord, wal_cut) : SharedDurabilityWal{};
        std::optional<SharedFileInput> native;
        if (view.input) {
            ++result.files;
        } else if (!shared_redo && std::filesystem::exists(wal_path)) {
            ++result.files;
            RequirePlainPath(wal_path);
            native.emplace(wal_path);
            view.bytes = Measure(*native, wal_path);
        }
        if (view.needs_repair)
            report(false, "shared_durability_wal_repair_pending", wal_path, "writer recovery will reconcile the native WAL");
        if (auto* input = view.input ? view.input.get() : (native ? &*native : nullptr)) {
            auto measured = view.bytes;
            if (wal_bytes) {
                if (*wal_bytes > measured) throw std::runtime_error("WAL shorter than its pinned prefix");
                measured = *wal_bytes;
            }
            const auto admitted = wal_cut.value_or(measured);
            if (admitted > measured) throw std::runtime_error("rollback WAL shortened before verification");
            if (admitted != 0U || (!wal_cut && !shared_redo)) {
                const auto replay = ReplayWalStream(*input, admitted, geometry, coord, epoch, features,
                    revision, schema, &payload, &presence, &vars, nullptr, &columns, read_checkpoint, time, retained ?
                        std::optional{WalKnownIdentity{retained->revision, retained->commit_time_ms}} : std::nullopt);
                if (replay.torn_creation) {
                    report(wal_cut.has_value(), wal_cut ? "wal_damaged" : "wal_torn_creation",
                        wal_path, "interrupted creation holds no mutation");
                    if (wal_cut) return result;
                } else if (!replay.replayable) {
                    report(true, "wal_not_replayable", wal_path, replay.stop_reason);
                    return result;
                } else if (replay.tail_truncated_or_corrupt) {
                    const bool repairable = replay.stopped_at_crash_tail && !wal_cut;
                    report(!repairable, repairable ? "wal_tail_truncated" : "wal_damaged", wal_path,
                        replay.stop_reason + " at byte " + std::to_string(replay.valid_end));
                    if (!repairable) return result;
                }
                if (!replay.vars_problem.empty()) {
                    report(true, "wal_vars_inconsistent", wal_path, replay.vars_problem);
                    return result;
                }
                if (replay.applied_frames != 0U) {
                    revision = replay.revision; time = replay.commit_time_ms;
                    result.revisions.push_back(revision);
                }
                if (revision != 0U) schema = geometry.layout().schema().version;
            }
        } else if (shared_redo && wal_cut.value_or(0U) != 0U) {
            throw std::runtime_error("rollback WAL is absent from the checked shared durability view");
        }
        if (visit_presence && revision != image_revision) visit_presence(wal_path, revision, time, presence);
        BringChunkColumnsToSchema(geometry, schema, geometry.chunk_schema().version, &columns);
        result.populated = ChunkPopulated(geometry, presence, columns.get());
        if (state != nullptr) {
            BringToCurrentSchema(geometry, schema, presence, &payload, &vars);
            *state = ChunkState{.version = revision, .payload = std::move(payload),
                .presence_bitmap = std::move(presence), .vars = std::move(vars),
                .written = revision != 0U, .commit_time_ms = time, .chunk_columns = std::move(columns)};
        }
        result.revision = revision;
        result.commit_time_ms = time;
        result.complete = true;
    } catch (const StatementStoppedError&) {
        throw;
    } catch (const CheckTableShutdownError&) {
        throw;
    } catch (const std::exception& error) {
        report(true, "chunk_state_invalid", wal_path, error.what());
    }
    return result;
}

chunkdb::VerifyCounters chunkdb::VerifyCommitGroupOwner(
    const std::filesystem::path& directory, const CommitOwnerScope& scope, std::ostream& out) {
    ::VerifyCounters counters;
    counters.out = &out;
    ++counters.checked;
    const auto owner_path = directory / kGroupOwnerName;
    const CommitGroupCoordinator coordinator(directory, scope);
    std::optional<CommitOwnerRootArtifact> owner;
    try {
        owner = coordinator.ReadOwner();
    } catch (const std::exception& error) {
        Report(&counters, true, "group_owner_invalid", owner_path, error.what());
        return counters;
    }
    if (!owner) {
        Report(&counters, true, "group_owner_missing", owner_path, "");
        return counters;
    }
    // Staged objects and journal generations under an INACTIVE root are not admitted.
    if (owner->value.state == CommitOwnerState::kInactive) return counters;
    if (owner->value.state == CommitOwnerState::kPending) {
        Report(&counters, false, "group_owner_pending", owner_path, "replacement plan is not checked by this build");
        return counters;
    }
    ++counters.checked;
    // The journal leaf names a finding once its context is known.
    auto journal_path = directory / kGroupObjectsName;
    try {
        const CommitOwnerArtifactIo io(directory, scope);
        const auto context = io.ReadJournalInventory(owner->value.journal_inventory).value.context;
        journal_path = directory / std::string(kCommitJournalDirectoryName) / CommitJournalLeafName(context);
        const auto selection = coordinator.AdmitSelection(owner->value);
        const auto& scan = selection.scan;
        if (scan.measured_bytes != scan.complete_bytes) {
            Report(&counters, false, "group_journal_tail", journal_path,
                std::to_string(scan.measured_bytes - scan.complete_bytes) +
                    " bytes after the last complete record above the certified cut confer no durability");
        }
        ReportInfo(&counters, "group_journal", journal_path,
            "generation " + std::to_string(context.generation) + " certified " +
                std::to_string(scan.certified.cut.bytes) + " bytes uncertified " +
                std::to_string(scan.uncertified.size()) + " records; members not checked");
    } catch (const std::exception& error) {
        Report(&counters, true, "group_journal_invalid", journal_path, error.what());
    }
    return counters;
}
