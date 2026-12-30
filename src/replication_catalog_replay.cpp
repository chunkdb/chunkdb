#include "replication_catalog_replay.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "migrations_records.hpp"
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
constexpr std::array<std::uint8_t, 4> kEntryMagic{'C', 'K', 'M', 'C'};
constexpr std::array<std::uint8_t, 4> kElectionMagic{'C', 'K', 'M', 'E'};
constexpr std::array<std::uint8_t, 4> kGuardMagic{'C', 'K', 'M', 'A'};
constexpr std::size_t kUsersDigestOffset = 8U;
constexpr std::size_t kBeforeCatalogOffset = kUsersDigestOffset + Digest{}.size();
constexpr std::size_t kAfterCatalogOffset = kBeforeCatalogOffset + kCatalogRevisionFileSize;
constexpr std::size_t kUsersOffset = kAfterCatalogOffset + kCatalogRevisionFileSize;
constexpr std::size_t kGuardTermOffset = 24U;
constexpr std::size_t kGuardIndexOffset = 32U;
constexpr std::size_t kGuardPayloadOffset = 40U;
constexpr std::size_t kGuardBytes = 76U;

[[noreturn]] void BadReplay(const char* detail) {
    throw std::runtime_error(std::string("managed catalog replay: ") + detail);
}

struct Change {
    std::optional<MembersEntry> election{};
    std::optional<ManagedTableChange> tables{};
    Digest before_users{};
    std::optional<Digest> before_catalog{};
    Digest after_users{};
    Digest after_catalog{};
    std::span<const std::uint8_t> users{};
    Bytes catalog{};
};

Change Decode(const DirectoryLogEntry& entry) {
    Change change;
    if (IsElectionEntry(entry)) {
        auto record = DecodeMembersEntry(entry);
        change.before_users = change.after_users = record.users;
        change.before_catalog = change.after_catalog = record.catalog;
        change.election = std::move(record);
        return change;
    }
    std::span<const std::uint8_t> input;
    change.tables = DecodeManagedTables(entry, input);
    if (input.size() <= kUsersOffset || !std::ranges::equal(kEntryMagic, input.first(4U)) ||
        input[4] != 1U || input[5] != 0U || input[6] != 0U || input[7] != 0U)
        BadReplay("unsupported committed directory-log payload");
    const auto before = input.subspan(kBeforeCatalogOffset, kCatalogRevisionFileSize);
    const auto after = input.subspan(kAfterCatalogOffset, kCatalogRevisionFileSize);
    std::ranges::copy(input.subspan(kUsersDigestOffset, Digest{}.size()), change.before_users.begin());
    change.after_catalog = crypto::Sha256Of(after);
    change.catalog.assign(after.begin(), after.end());
    const auto to = DecodeCatalogRevision(change.catalog);
    if (to.in_progress) BadReplay("catalog after-image is not settled");
    if (std::ranges::all_of(before, [](auto byte) { return byte == 0U; })) {
        if (entry.position.index != 1U || to.revision == 0U) BadReplay("invalid absent catalog baseline");
    } else {
        change.before_catalog = crypto::Sha256Of(before);
        const auto from = DecodeCatalogRevision(Bytes(before.begin(), before.end()));
        const bool exhausted = entry.position.index == 1U && from.revision == std::numeric_limits<std::uint64_t>::max();
        const bool advance = from.epoch == to.epoch && to.revision > from.revision;
        const bool reset = exhausted && from.epoch != to.epoch && to.revision != 0U;
        if ((from.in_progress && entry.position.index != 1U) || (!advance && !reset))
            BadReplay("catalog epoch or revision would regress or change lineage");
    }
    change.users = input.subspan(kUsersOffset);
    if (change.users.size() > kMaxUsersFileBytes) BadReplay("users image is too large");
    const auto users = DecodeUsers(Bytes(change.users.begin(), change.users.end()));
    if (std::ranges::none_of(users.users, [](const auto& user) { return user.second.manages_users; }))
        BadReplay("users image removes the last user manager");
    change.after_users = crypto::Sha256Of(change.users);
    return change;
}

Bytes Guard(const DataDirManifest& manifest, const DirectoryLogEntry& entry) {
    return EncodeApplyDecision(manifest.data_dir_id, entry.position, crypto::Sha256Of(entry.payload));
}

struct ReplayPlan {
    std::vector<Change> committed{};
    std::array<ReplicationMetadataCut, 2U> metadata{};
    std::uint64_t pending = 0U;
    std::optional<Digest> applied_tables{};
    // Known only when an applied entry sets it.
    std::optional<std::uint64_t> version_floor{};
};

ReplayPlan Plan(const std::filesystem::path& root, const DataDirManifest& manifest, const ReplicationDirectoryLog& log) {
    ReplayPlan plan;
    const auto& snapshot = log.snapshot();
    const auto base = snapshot.entry.position.index;
    if (const auto guard = ReadOptionalRegularFile(root / kReplicationApplyName, kGuardBytes, "replication apply decision")) {
        if (guard->size() != kGuardBytes) BadReplay("invalid apply decision length");
        plan.pending = ReadLe64(*guard, kGuardIndexOffset);
        if (plan.pending <= base || plan.pending < log.applied() || plan.pending - log.applied() > 1U ||
                plan.pending > log.committed() || IsElectionEntry(log.entries()[plan.pending - base - 1U]) ||
                *guard != Guard(manifest, log.entries()[plan.pending - base - 1U]))
            BadReplay("apply decision does not match the committed prefix");
    }
    if (log.committed() == 0U) return plan;
    if (!manifest.replication_membership || (manifest.features.incompat & kFeatureCatalogRevision) == 0U)
        BadReplay("catalog replay requires membership and catalog_revision");
    std::optional<Change> compacted;
    auto members = FoundingMembers(*manifest.replication_membership);
    auto previous = DirectoryLogPosition{};
    bool participating = false;
    const auto check_transition = [&](const Change& change, DirectoryLogPosition position, bool retained_base) {
        if (change.election) {
            if (!manifest.replication_term_vote || !manifest.replication_term_vote->participating)
                BadReplay("election entry requires durable election admission");
            if (!retained_base || position.index == 1U) {
                if (!participating && change.election->kind != MembersEntry::Kind::kTermStart)
                    BadReplay("election history must begin with a term start");
                CheckMembersTransition(*change.election, position, members, previous);
            }
            members = change.election->members;
            participating = true;
        } else if (participating) {
            BadReplay("legacy catalog entry after election admission");
        }
        previous = position;
    };
    if (base != 0U) {
        compacted = Decode(snapshot.entry);
        check_transition(*compacted, snapshot.entry.position, true);
        if (compacted->tables) {
            plan.applied_tables = compacted->tables->tree.digest;
            plan.version_floor = compacted->tables->version_floor;
        }
        if (base == 1U && (compacted->before_users != snapshot.genesis.users ||
                compacted->before_catalog != snapshot.genesis.catalog))
            BadReplay("snapshot entry does not start at genesis");
    }
    auto tables = plan.applied_tables;
    auto version_floor = plan.version_floor.value_or(0U);
    for (const auto& entry : log.entries().first(static_cast<std::size_t>(log.committed() - base))) {
        auto change = Decode(entry);
        check_transition(change, entry.position, false);
        if (change.tables) {
            if (tables && *tables != change.tables->before) BadReplay("table history is discontinuous");
            if (change.tables->version_floor < version_floor) BadReplay("table version floor would regress");
            version_floor = change.tables->version_floor;
            if (entry.position.index > log.applied() && !plan.applied_tables)
                plan.applied_tables = change.tables->before;
            tables = change.tables->tree.digest;
            if (entry.position.index <= log.applied()) {
                plan.applied_tables = tables;
                plan.version_floor = version_floor;
            }
            if (entry.position.index == plan.pending) BadReplay("table payload requires an install guard");
        }
        const auto* preceding = compacted ? &*compacted : nullptr;
        if (!plan.committed.empty()) preceding = &plan.committed.back();
        if (preceding && (change.before_users != preceding->after_users || change.before_catalog != preceding->after_catalog))
            BadReplay("catalog entry does not extend the preceding cut");
        plan.committed.push_back(std::move(change));
    }
    const auto genesis_users = compacted ? snapshot.genesis.users : plan.committed.front().before_users;
    const auto genesis_catalog = compacted ? snapshot.genesis.catalog : plan.committed.front().before_catalog;
    plan.metadata = {
        ReplicationMetadataCut{.name = kUsersFileName, .genesis = genesis_users,
            .live = compacted ? compacted->after_users : genesis_users,
            .max_bytes = kMaxUsersFileBytes},
        ReplicationMetadataCut{.name = kCatalogRevisionFileName, .genesis = genesis_catalog,
            .live = compacted ? std::optional<Digest>(compacted->after_catalog) : genesis_catalog,
            .max_bytes = kCatalogRevisionFileSize},
    };
    if (log.applied() > base) {
        const auto& applied = plan.committed[log.applied() - base - 1U];
        plan.metadata[0].live = applied.after_users;
        plan.metadata[1].live = applied.after_catalog;
    }
    if (plan.pending > log.applied()) {
        const auto& successor = plan.committed[plan.pending - base - 1U];
        plan.metadata[0].pending = successor.after_users;
        plan.metadata[1].pending = successor.after_catalog;
    }
    return plan;
}

std::shared_ptr<const ReplicationGenesis> VerifyCut(const std::filesystem::path& root,
    const DataDirManifest& manifest, const ReplicationDirectoryLog& log, const ReplayPlan& plan, bool full) {
    const auto metadata = log.committed() == 0U ? std::span<const ReplicationMetadataCut>{}
        : std::span<const ReplicationMetadataCut>(plan.metadata);
    auto inventory = ReplicationGenesis::Read(root, manifest, log.inventory_digest(), full, metadata);
    const auto& tables = inventory->tables();
    if ((plan.applied_tables && *plan.applied_tables != tables.records.tree.digest) ||
        (plan.version_floor && *plan.version_floor != tables.version_floor))
        BadReplay("tables differ from the applied cut");
    return inventory;
}

DirectoryLogCatalogGenesis CatalogGenesis(const ReplayPlan& plan) {
    return {.users = plan.metadata[0].genesis.value(), .catalog = plan.metadata[1].genesis};
}

// The names and the tree that remain after every committed table change.
struct PendingTables {
    TableNamespace names{};
    const ManagedTableChange* last = nullptr;
};

PendingTables ComposeTables(const std::filesystem::path& root, std::span<const Change> changes) {
    PendingTables result;
    for (const auto& change : changes) {
        if (!change.tables) continue;
        if (!result.last) result.names = ReadTableNamespace(root / "tables");
        ApplyTableNames(result.names, change.tables->names);
        result.last = &*change.tables;
    }
    return result;
}

void VerifyAfter(const std::filesystem::path& root, const Change& change) {
    const auto users = ReadUsersFileImage(root);
    const auto catalog = ReadOptionalRegularFile(root / kCatalogRevisionFileName, kCatalogRevisionFileSize, "catalog after-image");
    if (!users || crypto::Sha256Of(*users) != change.after_users || !catalog || *catalog != change.catalog)
        BadReplay("published files differ from the prepared after-images");
}

void Apply(const std::filesystem::path& root, ReplicationDirectoryLog& log, const DirectoryLogEntry& entry,
    const Change& change) {
    // Replacing an already applied file with the same bytes is safe when a
    // surviving guard names the entry and the entire cut was verified first.
    Bytes users(change.users.begin(), change.users.end());
    AtomicWrite(root / kUsersFileName, users, true, true, nullptr, nullptr, false, [] {
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_USERS_RENAME_ONCE");
    }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_USERS_RENAME_ONCE", true, kReplicationApplyUsersTempStem);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_USERS_SYNC_ONCE");
    AtomicWrite(root / kCatalogRevisionFileName, change.catalog, true, true, nullptr, nullptr, false, [] {
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_CATALOG_RENAME_ONCE");
    }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_CATALOG_RENAME_ONCE", true, kReplicationApplyCatalogTempStem);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_CATALOG_SYNC_ONCE");
    VerifyAfter(root, change);
    log.AdvanceApplied(entry.position);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_POSITION_ONCE");
}

void Retire(const std::filesystem::path& root) {
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_REMOVE_ONCE");
    if (!std::filesystem::remove(root / kReplicationApplyName)) BadReplay("apply decision disappeared");
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_AFTER_UNLINK_ONCE");
    SyncDirectoryPath(root);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_AFTER_REMOVE_ONCE");
}

}  // namespace

Bytes EncodeApplyDecision(const StoreId& directory, DirectoryLogPosition position, const Digest& payload) {
    Bytes bytes(kGuardMagic.begin(), kGuardMagic.end());
    bytes.reserve(kGuardBytes);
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
    const auto marker = ReadOptionalRegularFile(root / kReplicationApplyName, kGuardBytes, "replication change marker");
    if (!marker) return std::nullopt;
    if (marker->size() != kGuardBytes) BadReplay("invalid apply decision length");
    const DirectoryLogPosition position{ReadLe64(*marker, kGuardTermOffset), ReadLe64(*marker, kGuardIndexOffset)};
    Digest payload{};
    std::ranges::copy(std::span(*marker).subspan(kGuardPayloadOffset, payload.size()), payload.begin());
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
    DirectoryLogPosition preceding{};
    auto members = FoundingMembers(membership);
    // Unknown before the first election record.
    std::optional<Digest> users;
    Digest catalog{};
    std::optional<Digest> applied;
    bool changed_later = false;
    // The log of a new group can begin with the entries of a time without
    // elections, which its replay has checked. They change no member.
    const auto read = [&](const DirectoryLogEntry& entry, bool follows) {
        if (!IsElectionEntry(entry)) {
            if (IsTableEntry(entry)) {
                CheckTableEntry(entry);
                if (users) FollowUsers(entry, &*users);
            } else if (users) {
                BadReplay("legacy catalog entry after election admission");
            }
            return;
        }
        auto record = DecodeMembersEntry(entry);
        if (follows) CheckMembersTransition(record, entry.position, members, preceding);
        if (users && (record.users != *users || record.catalog != catalog))
            BadReplay("election records differ in the settled catalog");
        users = record.users;
        catalog = record.catalog;
        members = std::move(record.members);
    };
    if (base.position.index != 0U) read(base, base.position.index == 1U && !log.base_covers_writes());
    preceding = base.position;
    if (base.position.index == log.applied()) applied = users;
    for (const auto& entry : log.entries()) {
        read(entry, true);
        preceding = entry.position;
        if (entry.position.index == log.applied()) applied = users;
        else if (entry.position.index > log.applied() && UsersDigestsOf(entry)) changed_later = true;
    }
    return changed_later ? std::nullopt : applied;
}

Bytes EncodeManagedCatalogEntry(const ManagedCatalogEntry& entry) {
    if (entry.after_users.size() > kMaxUsersFileBytes) BadReplay("users image is too large");
    Bytes bytes(kEntryMagic.begin(), kEntryMagic.end());
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), entry.before_users.begin(), entry.before_users.end());
    const auto before = entry.before_catalog == CatalogRevisionRecord{}
        ? Bytes(kCatalogRevisionFileSize, 0U) : EncodeCatalogRevision(entry.before_catalog);
    const auto after = EncodeCatalogRevision(entry.after_catalog);
    bytes.insert(bytes.end(), before.begin(), before.end());
    bytes.insert(bytes.end(), after.begin(), after.end());
    bytes.insert(bytes.end(), entry.after_users.begin(), entry.after_users.end());
    return bytes;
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
        throw std::runtime_error("managed catalog replay: the leader's directory has the feature " +
            (known == kFeatureRegistry.end() ? "bits " + std::to_string(missing) : "'" + std::string(known->name) + "'") +
            ", which this member lacks");
    }
    const auto held = ReadMigrationRecords(root);
    const auto next = commits.ledger.empty() ? std::vector<MigrationRecord>{}
        : DecodeMigrationRecords(commits.ledger, manifest.data_dir_id);
    if (held.size() > next.size() || !std::equal(held.begin(), held.end(), next.begin()))
        BadReplay("snapshot migration ledger would lose an applied migration");
}

// Checks the metadata files of a snapshot against its election record and the
// local cut.
void CheckSnapshot(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReceivedSnapshot& snapshot) {
    if (!manifest.replication_membership || !(manifest.features.incompat & kFeatureCatalogRevision))
        BadReplay("snapshot requires membership and catalog_revision");
    if (!IsElectionEntry(snapshot.boundary.entry)) BadReplay("election snapshot requires an election record");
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
    if (snapshot.commits) CheckDirectoryRecords(root, manifest, *snapshot.commits);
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
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(next), true, true, nullptr, nullptr, false);
    manifest = std::move(next);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_AFTER_FEATURES_ONCE");
}

DirectoryLogCatalogGenesis SnapshotGenesis(const std::filesystem::path& root, const ReplicationDirectoryLog& log,
    const ReplayPlan& plan) {
    if (log.committed()) return CatalogGenesis(plan);
    const auto users = ReadUsersFileImage(root);
    if (!users) BadReplay("missing users baseline");
    const auto catalog = ReadCatalogRevision(root);
    return {.users = crypto::Sha256Of(*users),
        .catalog = catalog ? std::optional{crypto::Sha256Of(EncodeCatalogRevision(*catalog))} : std::nullopt};
}

}  // namespace

void StageElectionDirectory(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage) {
    // The tables of the two kinds of members follow different logs.
    const bool synchronous = manifest.replication_term_vote && manifest.replication_term_vote->synchronous;
    if (synchronous != snapshot.boundary.covered.has_value())
        BadReplay("the leader and this member differ in --replication-sync-writes");
    CheckSnapshot(root, manifest, snapshot);
    if (stage) stage(snapshot.tree, snapshot.tables);
    // The tables of the cut have to have what its directory has.
    CheckStagedTables(root, snapshot.commits ? WithFeatures(manifest, *snapshot.commits) : manifest, snapshot.tree,
        snapshot.tables, snapshot.version_floor, synchronous);
}

std::shared_ptr<const ReplicationGenesis> InstallElectionDirectory(const std::filesystem::path& root,
    DataDirManifest& manifest, ReplicationDirectoryLog& log, ReceivedSnapshot& snapshot) {
    const auto position = snapshot.boundary.entry.position;
    if (!manifest.replication_term_vote || !manifest.replication_term_vote->participating ||
            manifest.replication_term_vote->term < position.term)
        BadReplay("election snapshot requires durable election admission in its term");
    if (snapshot.boundary.covered) {
        CheckSnapshot(root, manifest, snapshot);
        PublishFeatures(root, manifest, snapshot.commits.value());
        const auto held = ReplicationGenesis::ReadTables(root / kReplicationInventoryName, log.inventory_digest());
        PublishReplicationCut(root, manifest, log, &snapshot.boundary, {.tree = snapshot.tree,
            .version_floor = std::max(snapshot.version_floor, held.version_floor), .users = snapshot.users,
            .catalog = snapshot.catalog, .commits = &snapshot.commits.value()});
        PruneManagedTables(root, log);
        DiscardUnfinishedReplicationTree(root);
        // The tables change with the next write, so no inventory seals them.
        return nullptr;
    }
    const auto plan = Plan(root, manifest, log);
    if (plan.pending || log.applied() != log.committed() || position.index <= log.committed() ||
            position.term < log.applied_position().term)
        BadReplay("election snapshot requires a newer cut");
    CheckSnapshot(root, manifest, snapshot);
    snapshot.boundary.genesis = SnapshotGenesis(root, log, plan);
    PublishReplicationCut(root, manifest, log, &snapshot.boundary, {.tree = snapshot.tree,
        .version_floor = snapshot.version_floor, .users = snapshot.users, .catalog = snapshot.catalog});
    auto inventory = ReplayManagedCatalog(root, manifest, log);
    PruneManagedTables(root, log);
    DiscardUnfinishedReplicationTree(root);
    return inventory;
}

void InstallElectionBase(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, DirectoryLogSnapshot base) {
    const auto plan = Plan(root, manifest, log);
    const auto position = base.entry.position;
    // Startup refuses a participant whose log is ahead of its stored term.
    if (!manifest.replication_term_vote || !manifest.replication_term_vote->participating ||
            manifest.replication_term_vote->term < position.term)
        BadReplay("election base requires durable election admission in its term");
    if (plan.pending || log.applied() != log.committed() || position.index <= log.committed() ||
            position.term < log.applied_position().term)
        BadReplay("election base requires a newer cut");
    const auto record = DecodeMembersEntry(base.entry);
    const auto users = ReadUsersFileImage(root);
    const auto catalog = ReadOptionalRegularFile(root / kCatalogRevisionFileName, kCatalogRevisionFileSize,
        "catalog baseline");
    if (!users || !catalog || crypto::Sha256Of(*users) != record.users || crypto::Sha256Of(*catalog) != record.catalog)
        BadReplay("election base differs from the applied catalog");
    base.genesis = log.committed() ? CatalogGenesis(plan)
        : DirectoryLogCatalogGenesis{record.users, record.catalog};
    PublishElectionBase(root, manifest, log, base);
}

void PruneManagedTables(const std::filesystem::path& root, const ReplicationDirectoryLog& log,
    const std::optional<crypto::Sha256Digest>& wanted, bool reuse) {
    std::vector<Digest> retained;
    if (wanted) retained.push_back(*wanted);
    const auto applied = static_cast<std::size_t>(log.applied() - log.snapshot().entry.position.index);
    for (const auto& entry : log.entries().subspan(applied)) {
        std::span<const std::uint8_t> catalog;
        if (const auto change = DecodeManagedTables(entry, catalog)) retained.push_back(change->tree.digest);
    }
    PruneReplicationTrees(root, retained, reuse);
}

std::shared_ptr<const ReplicationGenesis> ReplayManagedCatalog(const std::filesystem::path& root,
    const DataDirManifest& manifest, ReplicationDirectoryLog& log) {
    const auto plan = Plan(root, manifest, log);
    auto inventory = VerifyCut(root, manifest, log, plan, false);
    const auto base = log.snapshot().entry.position.index;
    const auto guard = root / kReplicationApplyName;
    if (plan.pending != 0U) {
        SyncFilePath(guard);
        SyncDirectoryPath(root);
        CleanupAtomicTmpArtifacts(root / kReplicationApplyUsersTempStem);
        CleanupAtomicTmpArtifacts(root / kReplicationApplyCatalogTempStem);
        if (plan.pending > log.applied()) {
            const auto offset = plan.pending - base - 1U;
            Apply(root, log, log.entries()[offset], plan.committed[offset]);
        }
        Retire(root);
    }
    // A table change names a complete after-image, so the last committed one
    // replaces every earlier one. Publish it with the final metadata.
    const auto unapplied = std::span(plan.committed).subspan(log.applied() - base);
    if (const auto pending = ComposeTables(root, unapplied); pending.last) {
        // Election records carry the digests of the metadata, not its bytes.
        // Each table entry has the bytes, so one is always present here.
        const auto metadata = std::find_if(unapplied.rbegin(), unapplied.rend(),
            [](const Change& change) { return !change.election; });
        CheckStagedTables(root, manifest, pending.last->tree, pending.names, pending.last->version_floor);
        PublishReplicationCut(root, manifest, log, nullptr, {.tree = pending.last->tree,
            .version_floor = pending.last->version_floor, .users = metadata->users, .catalog = metadata->catalog});
        return ReplayManagedCatalog(root, manifest, log);
    }
    while (log.applied() < log.committed()) {
        const auto offset = log.applied() - base;
        const auto& entry = log.entries()[offset];
        if (plan.committed[offset].election) {
            // The configuration lives in the log itself. Neither metadata
            // file changes, so the checked applied position is the only write.
            log.AdvanceApplied(entry.position);
            continue;
        }
        AtomicWrite(guard, Guard(manifest, entry), true, true, nullptr, nullptr, false, [] {
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_GUARD_ONCE");
        }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_GUARD_RENAME_ONCE");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_GUARD_SYNC_ONCE");
        Apply(root, log, entry, plan.committed[offset]);
        Retire(root);
    }
    CleanupAtomicTmpArtifacts(guard);
    CleanupAtomicTmpArtifacts(root / kReplicationAppliedName);
    if (!plan.committed.empty()) log.CompactApplied(CatalogGenesis(plan));
    return inventory;
}

void VerifyManagedCatalog(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationDirectoryLog& log, bool contents) {
    const auto plan = Plan(root, manifest, log);
    (void)VerifyCut(root, manifest, log, plan, contents);
    const auto base = log.snapshot().entry.position.index;
    // A committed table change must still have the tree that it names.
    const auto pending = ComposeTables(root, std::span(plan.committed).subspan(log.applied() - base));
    if (pending.last)
        CheckReplicationTree(StagedReplicationRecords(root, pending.last->tree),
            StagedReplicationTables(root, pending.last->tree.digest),
            contents ? ReplicationTreeCheck::kContents : ReplicationTreeCheck::kMetadata);
}

DirectoryLogCatalogGenesis VerifyManagedCatalogCompaction(const std::filesystem::path& root,
    const DataDirManifest& manifest, const ReplicationDirectoryLog& log) {
    const auto plan = Plan(root, manifest, log);
    if (plan.pending != 0U) BadReplay("compaction requires retiring the apply decision");
    (void)VerifyCut(root, manifest, log, plan, false);
    return CatalogGenesis(plan);
}

}  // namespace chunkdb
