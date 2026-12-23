// Offline, read-only checks of a WAL archive, as chunkdb_verify --archive runs
// them (see verify.hpp for the output format).

#include "verify.hpp"

#include <cstdint>
#include <filesystem>
#include <map>
#include <ostream>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "archive_base_format.hpp"
#include "backup.hpp"
#include "backup_directory.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/geometry.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "users.hpp"
#include "verify_report.hpp"
#include "wal_archive.hpp"
#include "wal_replay.hpp"

namespace chunkdb {
namespace {

// What the next seal of a chain is compared with.
struct ChainPosition {
    std::uint64_t captured_ms = 0U;
    std::uint64_t last_txn = 0U;
    std::uint64_t request_txn = 0U;
};

}  // namespace

VerifyCounters VerifyWalArchive(const std::filesystem::path& source, std::ostream& out) {
    VerifyCounters counters;
    const auto report = [&](const std::string& code, const std::filesystem::path& path, const std::string& detail) {
        ++counters.errors;
        WriteVerifyFinding(out, "error", code, path, detail);
    };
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
            report("wal_archive_directory_invalid", directory, error.what());
            continue;
        }
        std::map<StoreId, ChainPosition> previous;
        std::map<std::filesystem::path, WalArchiveFile> files;
        std::set<std::filesystem::path> metadata;
        std::map<std::filesystem::path, std::pair<StoreId, std::uint64_t>> manifests;
        std::map<StoreId, StoreManifest> definitions;
        for (const auto& [capture, path] : seals) {
            ++counters.checked;
            try {
                const auto seal = ReadWalArchiveRecord(path);
                const auto prior = previous.find(seal.chain);
                if (seal.captured_ms != capture || WalArchiveDirectoryDirName(seal.directory) != directory_name ||
                    (prior != previous.end() && seal.predecessor_ms != prior->second.captured_ms))
                    throw std::runtime_error("seal identity or predecessor does not match the archive inventory");
                if (prior != previous.end() && (seal.commits.last_txn < prior->second.last_txn ||
                        seal.commits.request_txn < prior->second.request_txn))
                    throw std::runtime_error("seal transactions fall below the previous seal of the chain");
                previous[seal.chain] = {capture, seal.commits.last_txn, seal.commits.request_txn};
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
                        if (!inserted && it->second != file)
                            throw std::runtime_error("conflicting WAL archive inventory for " + file.name);
                    }
                }
            } catch (const std::exception& error) {
                report("wal_archive_seal_invalid", path, error.what());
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
                        if (base.kind == ArchiveBaseKind::kImage) {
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
                    if (!files.contains(path.parent_path() /
                            ArchiveBaseFileName(segment->coord, geometry.dims(), segment->first)))
                        throw std::runtime_error("archive WAL does not list its replay descriptor");
                    const auto range = InspectWalStream(*input, entry.size, geometry, segment->coord, epoch, manifest.features);
                    if (range.first != segment->first || range.last != segment->last)
                        throw std::runtime_error("archive WAL range differs from its name");
                }
            }
            catch (const std::exception& error) { report("wal_archive_file_invalid", path, error.what()); }
        }
    }
    return counters;
}

}  // namespace chunkdb
