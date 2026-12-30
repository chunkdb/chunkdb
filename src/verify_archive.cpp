// Offline, read-only checks of a WAL archive, as chunkdb_verify --archive runs
// them (see verify.hpp for the output format).

#include "verify.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iterator>
#include <map>
#include <optional>
#include <ostream>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "archive_base_format.hpp"
#include "archive_txn_cuts.hpp"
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

// The seals of one chain, as the check of its commits needs them.
struct ChainTransactions {
    struct Seal {
        std::uint64_t captured_ms = 0U;
        std::uint64_t last_txn = 0U;
    };
    // The seals [first, end) that seal a table without a pause.
    struct Run {
        std::size_t first = 0U;
        std::size_t end = 0U;
    };
    struct SealedTable {
        std::string name{};
        std::vector<Run> runs{};
    };
    std::vector<Seal> seals{};
    std::map<StoreId, SealedTable> tables{};
    // The first seal that lists each segment.
    std::map<std::filesystem::path, std::size_t> segments{};

    void Add(const WalArchiveRecord& record, const std::filesystem::path& archive) {
        const auto index = seals.size();
        seals.push_back({record.captured_ms, record.commits.last_txn});
        for (const auto& table : record.tables) {
            for (const auto& file : table.files)
                if (file.name.ends_with(".wal")) segments.try_emplace(archive / WalArchiveTableDirName(table.epoch) / file.name, index);
            if (table.state != WalArchiveTableState::kSealed) continue;
            auto& sealed = tables[table.epoch];
            sealed.name = table.name;
            if (sealed.runs.empty() || sealed.runs.back().end != index) sealed.runs.push_back({index, index});
            sealed.runs.back().end = index + 1U;
        }
    }

    // The first seal through which `table` must have its frame of `txn`.
    [[nodiscard]] std::optional<std::size_t> FirstSeal(const SealedTable& table, std::uint64_t txn) const {
        const auto seal = static_cast<std::size_t>(std::distance(seals.begin(), std::lower_bound(seals.begin(), seals.end(), txn,
            [](const Seal& entry, std::uint64_t value) { return entry.last_txn < value; })));
        const auto run = std::upper_bound(table.runs.begin(), table.runs.end(), seal,
            [](std::size_t value, const Run& entry) { return value < entry.end; });
        if (run == table.runs.end()) return std::nullopt;
        return std::max(seal, run->first);
    }
};

// One commit over several tables, as a segment of one of them names it.
struct SegmentCommit {
    std::uint64_t txn = 0U;
    StoreId table{};
    const ArchiveTxnTables* tables = nullptr;
    const std::filesystem::path* segment = nullptr;
};

// Reports each commit that a seal should hold in all its tables, but that has
// no frame in one of them. Commits through the oldest seal are not checked:
// the chain or the retention can start between their tables.
template <typename Report>
void CheckArchivedTransactions(const ChainTransactions& chain, const std::vector<SegmentCommit>& commits,
    const std::filesystem::path& directory, const Report& report) {
    if (chain.seals.empty()) return;
    // The first seal with the frame of each table.
    std::map<std::pair<std::uint64_t, StoreId>, std::size_t> found;
    std::map<std::uint64_t, const ArchiveTxnTables*> checked;
    for (const auto& commit : commits) {
        const auto listed = chain.segments.find(*commit.segment);
        if (listed == chain.segments.end() || commit.txn <= chain.seals.front().last_txn) continue;
        const auto [it, added] = found.try_emplace({commit.txn, commit.table}, listed->second);
        if (!added) it->second = std::min(it->second, listed->second);
        checked.try_emplace(commit.txn, commit.tables);
    }
    for (const auto& [txn, tables] : checked) {
        for (const auto& epoch : *tables) {
            const auto table = chain.tables.find(epoch);
            if (table == chain.tables.end()) continue;
            const auto seal = chain.FirstSeal(table->second, txn);
            if (!seal) continue;
            const auto frame = found.find({txn, epoch});
            if (frame != found.end() && frame->second <= *seal) continue;
            report("wal_archive_transaction_split", directory / WalArchiveRecordName(chain.seals[*seal].captured_ms),
                "table '" + table->second.name + "' has no frame of transaction " + std::to_string(txn));
        }
    }
}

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
        // With the last transaction of each ID file, zero for a damaged one.
        std::map<std::filesystem::path, std::pair<WalArchiveFile, std::uint64_t>> requests;
        std::map<std::filesystem::path, std::pair<StoreId, std::uint64_t>> manifests;
        std::map<StoreId, StoreManifest> definitions;
        // A feature can change without a new schema version, and the segments keep
        // what they were written with. So a table has the features of all its manifests.
        // With equal versions the manifest of the later seal wins over any other one.
        const auto define = [&definitions](StoreManifest decoded, bool sealed) {
            const auto [known, added] = definitions.try_emplace(decoded.store_id, decoded);
            if (added) return;
            const auto features = UnionFeatures(known->second.features, decoded.features);
            const auto version = known->second.schema.version;
            if (version < decoded.schema.version || (sealed && version == decoded.schema.version))
                known->second = std::move(decoded);
            known->second.features = features;
        };
        // The tables whose definition has every manifest that the archive holds.
        std::set<StoreId> defined;
        std::map<StoreId, ChainTransactions> chains;
        ArchiveTxnLists lists;
        std::vector<SegmentCommit> commits;
        // A damaged seal or segment has its own finding. Without it, the
        // commits cannot be compared.
        bool complete = true;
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
                // A result reaches the chain only in an ID file.
                if (seal.commits.request_files.empty() && (prior != previous.end() || seal.predecessor_ms == 0U) &&
                        seal.commits.request_txn != (prior == previous.end() ? 0U : prior->second.request_txn))
                    throw std::runtime_error("seal has request ID results without their file");
                for (const auto& file : seal.commits.request_files) {
                    const auto [listed, added] = requests.try_emplace(directory / file.name, file, 0U);
                    if (added) ++counters.checked;
                    else if (listed->second.first != file) throw std::runtime_error("conflicting WAL archive inventory for " + file.name);
                    try {
                        if (added) listed->second.second = ReadWalArchiveRequests(directory, file, seal.directory);
                        if (listed->second.second != 0U && listed->second.second != seal.commits.request_txn)
                            throw std::runtime_error("the ID file ends at another transaction than its seal");
                    } catch (const std::exception& error) {
                        report("wal_archive_file_invalid", listed->first, error.what());
                    }
                }
                previous[seal.chain] = {capture, seal.commits.last_txn, seal.commits.request_txn};
                chains[seal.chain].Add(seal, archive);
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
                            if (decoded.store_id == table.epoch) define(std::move(decoded), /*sealed=*/true);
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
                complete = false;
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
                    if (!defined.contains(epoch)) {
                        // The seals name only the manifest of a table's position. A
                        // table that was busy or dropped since can have segments of a
                        // newer one, and a detached epoch can outlive its last name.
                        for (const auto& name : ListBackupSourceDirectory(path.parent_path())) {
                            const auto spelling = name.string();
                            if (!spelling.starts_with("table.") || !spelling.ends_with(".manifest")) continue;
                            const auto dot = spelling.find('.', 6U);
                            if (dot == std::string::npos) continue;
                            auto decoded = ParseStoreManifest(ReadWalArchiveMetadata(path.parent_path(), spelling,
                                spelling.substr(0U, dot), ".manifest", kStoreManifestMaxSize));
                            if (decoded.store_id != epoch) throw std::runtime_error("archive table manifest has the wrong epoch");
                            define(std::move(decoded), /*sealed=*/false);
                        }
                        defined.insert(epoch);
                    }
                    const auto definition = definitions.find(epoch);
                    if (definition == definitions.end()) throw std::runtime_error("archive WAL has no table manifest");
                    const auto& manifest = definition->second;
                    const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
                    const auto segment = ParseWalArchiveSegmentName(entry.name, geometry.dims());
                    if (!segment) throw std::runtime_error("archive WAL name has the wrong dimensions");
                    if (!files.contains(path.parent_path() /
                            ArchiveBaseFileName(segment->coord, geometry.dims(), segment->first)))
                        throw std::runtime_error("archive WAL does not list its replay descriptor");
                    // The transactions of a follower are those of its source.
                    const bool own = !manifest.follower.has_value();
                    const auto* source_segment = &path;
                    const auto range = VisitWalStream(*input, entry.size, geometry, segment->coord, epoch, manifest.features,
                        [&](const FeedFrameInfo& frame, std::span<const std::uint8_t>) {
                            if (own && frame.txn) commits.push_back({frame.txn->id, epoch, lists.Intern(*frame.txn), source_segment});
                        });
                    if (range.first != segment->first || range.last != segment->last)
                        throw std::runtime_error("archive WAL range differs from its name");
                }
            }
            catch (const std::exception& error) {
                complete = false;
                report("wal_archive_file_invalid", path, error.what());
            }
        }
        if (!complete) continue;
        for (const auto& [_, chain] : chains) CheckArchivedTransactions(chain, commits, directory, report);
    }
    return counters;
}

}  // namespace chunkdb
