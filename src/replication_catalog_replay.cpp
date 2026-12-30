#include "replication_catalog_replay.hpp"

#include <algorithm>
#include <array>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>

#include "catalog_revision.hpp"
#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "migrations_records.hpp"
#include "range_store.hpp"
#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "replication_members.hpp"
#include "replication_snapshot.hpp"
#include "replication_write_entry.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
using Digest = crypto::Sha256Digest;
constexpr std::array<std::uint8_t, 4> kElectionMagic{'C', 'K', 'M', 'E'};
constexpr std::array<std::uint8_t, 4> kMarkerMagic{'C', 'K', 'M', 'A'};
constexpr std::size_t kMarkerTermOffset = 24U;
constexpr std::size_t kMarkerIndexOffset = 32U;
constexpr std::size_t kMarkerPayloadOffset = 40U;
constexpr std::size_t kMarkerBytes = 76U;

[[noreturn]] void BadReplay(const char* detail) {
    throw std::runtime_error(std::string("replicated directory: ") + detail);
}

}  // namespace

Bytes EncodeApplyDecision(const StoreId& directory, DirectoryLogPosition position, const Digest& payload) {
    Bytes bytes(kMarkerMagic.begin(), kMarkerMagic.end());
    bytes.reserve(kMarkerBytes);
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory.begin(), directory.end());
    WriteLe64(bytes, position.term);
    WriteLe64(bytes, position.index);
    bytes.insert(bytes.end(), payload.begin(), payload.end());
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

std::optional<std::uint64_t> ReadChangeMarker(const std::filesystem::path& root, const StoreId& directory,
    const ReplicationDirectoryLog& log) {
    const auto marker = ReadOptionalRegularFile(root / kReplicationApplyName, kMarkerBytes, "replication change marker");
    if (!marker) return std::nullopt;
    if (marker->size() != kMarkerBytes) BadReplay("invalid apply decision length");
    const DirectoryLogPosition position{ReadLe64(*marker, kMarkerTermOffset), ReadLe64(*marker, kMarkerIndexOffset)};
    Digest payload{};
    std::ranges::copy(std::span(*marker).subspan(kMarkerPayloadOffset, payload.size()), payload.begin());
    // An entry has one encoding, so this covers the header, the directory and
    // the checksum too.
    if (*marker != EncodeApplyDecision(directory, position, payload)) BadReplay("invalid apply decision");
    if (position.index <= log.applied()) return std::nullopt;
    if (position.index > log.last().index) BadReplay("the log lacks the last change that began here");
    const auto& entry = log.entries()[static_cast<std::size_t>(
        position.index - log.snapshot().entry.position.index - 1U)];
    if (entry.position != position || crypto::Sha256Of(entry.payload) != payload || !ScopeOfChange(entry))
        BadReplay("the log has another entry in place of the last change that began here");
    return position.index;
}

bool IsElectionEntry(const DirectoryLogEntry& entry) {
    return entry.payload.size() >= 4U && std::ranges::equal(kElectionMagic, std::span(entry.payload).first(4U));
}

std::optional<Digest> CheckReplicatedHistory(const ReplicationMembership& membership, const ReplicationDirectoryLog& log) {
    const auto& base = log.snapshot().entry;
    auto preceding = base.position;
    auto members = FoundingMembers(membership);
    // Unknown before the first election record.
    std::optional<Digest> users;
    Digest catalog{};
    const auto take = [&](MembersEntry record) {
        users = record.users;
        catalog = record.catalog;
        members = std::move(record.members);
    };
    if (base.position.index != 0U) take(DecodeMembersEntry(base));
    std::optional<Digest> applied;
    if (base.position.index == log.applied()) applied = users;
    bool changed_later = false;
    for (const auto& entry : log.entries()) {
        if (IsTableEntry(entry)) {
            CheckTableEntry(entry);
            if (users) FollowUsers(entry, &*users);
        } else {
            auto record = DecodeMembersEntry(entry);
            CheckMembersTransition(record, entry.position, members, preceding);
            if (users && (record.users != *users || record.catalog != catalog))
                BadReplay("election records differ in the settled catalog");
            take(std::move(record));
        }
        preceding = entry.position;
        if (entry.position.index == log.applied()) applied = users;
        else if (entry.position.index > log.applied() && UsersDigestsOf(entry)) changed_later = true;
    }
    return changed_later ? std::nullopt : applied;
}

namespace {

// Features and the migration ledger of the leader's directory.
void CheckDirectoryRecords(const std::filesystem::path& root, const DataDirManifest& manifest,
    const RetainedCommits& commits) {
    // The installation sets those that an entry can enable. Only another
    // program or another seed can have a further one that this directory lacks.
    if (const auto missing = commits.features & ~manifest.features.incompat & ~kReplicatedFeatures; missing != 0U) {
        const auto known = std::ranges::find_if(kFeatureRegistry,
            [&](const FeatureDefinition& feature) { return (missing & feature.incompat) != 0U; });
        throw std::runtime_error("replicated directory: the leader's directory has the feature " +
            (known == kFeatureRegistry.end() ? "bits " + std::to_string(missing) : "'" + std::string(known->name) + "'") +
            ", which this member lacks");
    }
    const auto held = ReadMigrationRecords(root);
    const auto next = commits.ledger.empty() ? std::vector<MigrationRecord>{}
        : DecodeMigrationRecords(commits.ledger, manifest.data_dir_id);
    if (held.size() > next.size() || !std::equal(held.begin(), held.end(), next.begin()))
        BadReplay("snapshot migration ledger would lose an applied migration");
    if (commits.ranges.empty()) return;
    const auto ranges = DecodeRangeFile(commits.ranges);
    if (const auto own = ReadRangeFile(root, manifest.data_dir_id); own && own->applied.index > ranges.applied.index)
        BadReplay("snapshot ranges are older than those of this member");
}

// Checks the metadata files of a snapshot against its election record and the
// local cut.
void CheckSnapshot(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReceivedSnapshot& snapshot) {
    if (!manifest.replication_membership || !(manifest.features.incompat & kFeatureCatalogRevision))
        BadReplay("snapshot requires membership and catalog_revision");
    const auto record = DecodeMembersEntry(snapshot.boundary.entry);
    (void)DecodeUsers(snapshot.users);  // checks them
    if (crypto::Sha256Of(snapshot.users) != record.users || crypto::Sha256Of(snapshot.catalog) != record.catalog)
        BadReplay("snapshot metadata differs from its election record");
    const auto prior = ReadCatalogRevision(root);
    const auto after = DecodeCatalogRevision(snapshot.catalog);
    // An election record names the metadata by digest, so a member can already
    // hold the same catalog and lack only the log and its voters.
    if (after.in_progress ||
        (prior && prior != after && (prior->epoch != after.epoch || prior->revision >= after.revision)))
        BadReplay("snapshot catalog epoch or revision would regress or change lineage");
    CheckDirectoryRecords(root, manifest, snapshot.commits);
}

DataDirManifest WithFeatures(DataDirManifest manifest, const RetainedCommits& commits) {
    manifest.features.incompat |= commits.features;
    return manifest;
}

// Before the guard, which names the bytes of this file. A stop in between leaves
// a directory whose bits are ahead of its tables. That is harmless: the group has
// enabled them, so the log or the next copy brings those tables up to date before
// this member can lead.
void PublishFeatures(const std::filesystem::path& root, DataDirManifest& manifest, const RetainedCommits& commits) {
    if ((commits.features & ~manifest.features.incompat) == 0U) return;
    const auto live = ReadDataDirManifest(root);
    if (!live || SerializeDataDirManifest(*live) != SerializeDataDirManifest(manifest))
        BadReplay("the directory manifest changed before the installation");
    auto next = WithFeatures(manifest, commits);
    // The bit says that the file is there. Without records it is what a directory
    // has right after the group enabled the feature.
    if ((next.features.incompat & ~manifest.features.incompat & kFeatureRangeParts) != 0U)
        RangeStore(root, manifest.data_dir_id, /*required=*/false).Create();
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(next), true, true, nullptr, nullptr, false);
    manifest = std::move(next);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_AFTER_FEATURES_ONCE");
}

}  // namespace

void StageElectionDirectory(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage) {
    CheckSnapshot(root, manifest, snapshot);
    if (stage) stage(snapshot.tree, snapshot.tables);
    // The tables of the cut have to have what its directory has.
    CheckStagedTables(root, WithFeatures(manifest, snapshot.commits), snapshot.tree, snapshot.tables);
    CheckHeldTables(snapshot.commits.ranges.empty() ? RangeRecords{} : DecodeRangeFile(snapshot.commits.ranges).records,
        ReadHeldTables(StagedReplicationTables(root, snapshot.tree.digest)));
}

void InstallElectionDirectory(const std::filesystem::path& root, DataDirManifest& manifest,
    ReplicationDirectoryLog& log, const ReceivedSnapshot& snapshot) {
    if (!manifest.replication_term_vote || manifest.replication_term_vote->term < snapshot.boundary.entry.position.term)
        BadReplay("a snapshot requires its term in the directory manifest");
    CheckSnapshot(root, manifest, snapshot);
    PublishFeatures(root, manifest, snapshot.commits);
    const auto held = ReplicationGenesis::ReadTables(root / kReplicationInventoryName, log.inventory_digest());
    PublishReplicationCut(root, manifest, log, snapshot, std::max(snapshot.version_floor, held.version_floor));
    PruneReplicationTrees(root, {}, /*reuse=*/false);
    DiscardUnfinishedReplicationTree(root);
}

}  // namespace chunkdb
