#include "replication_catalog_replay.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "replication_snapshot.hpp"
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
constexpr std::size_t kGuardBytes = 76U;

[[noreturn]] void BadReplay(const char* detail) {
    throw std::runtime_error(std::string("managed catalog replay: ") + detail);
}

struct Change {
    std::optional<ElectionCatalogEntry> election{};
    std::optional<ManagedTableChange> tables{};
    Digest before_users{};
    std::optional<Digest> before_catalog{};
    Digest after_users{};
    Digest after_catalog{};
    std::span<const std::uint8_t> users{};
    Bytes catalog{};
};

Change Decode(const DirectoryLogEntry& entry, const ReplicationMembership& membership) {
    if (IsElectionEntry(entry)) {
        const auto control = DecodeElectionEntry(entry, membership);
        return {.election = control, .before_users = control.users, .before_catalog = control.catalog,
            .after_users = control.users, .after_catalog = control.catalog};
    }
    Change change;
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
    for (const auto& voter : membership.voters) {
        if (!users.users.contains(voter.user)) BadReplay("users image removes a peer identity");
    }
    if (std::ranges::none_of(users.users, [](const auto& user) { return user.second.manages_users; }))
        BadReplay("users image removes the last user manager");
    change.after_users = crypto::Sha256Of(change.users);
    return change;
}

Bytes Guard(const DataDirManifest& manifest, const DirectoryLogEntry& entry) {
    Bytes bytes(kGuardMagic.begin(), kGuardMagic.end());
    bytes.reserve(kGuardBytes);
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), manifest.data_dir_id.begin(), manifest.data_dir_id.end());
    WriteLe64(bytes, entry.position.term);
    WriteLe64(bytes, entry.position.index);
    const auto digest = crypto::Sha256Of(entry.payload);
    bytes.insert(bytes.end(), digest.begin(), digest.end());
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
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
        plan.pending = ReadLe64(*guard, 32U);
        if (plan.pending <= base || plan.pending < log.applied() || plan.pending - log.applied() > 1U ||
                plan.pending > log.committed() || IsElectionEntry(log.entries()[plan.pending - base - 1U]) ||
                *guard != Guard(manifest, log.entries()[plan.pending - base - 1U]))
            BadReplay("apply decision does not match the committed prefix");
    }
    if (log.committed() == 0U) return plan;
    if (!manifest.replication_membership || (manifest.features.incompat & kFeatureCatalogRevision) == 0U)
        BadReplay("catalog replay requires membership and catalog_revision");
    std::optional<Change> compacted;
    auto configuration = BootstrapConfiguration(*manifest.replication_membership);
    auto previous = DirectoryLogPosition{};
    bool participating = false;
    const auto check_transition = [&](const Change& change, DirectoryLogPosition position, bool retained_base) {
        if (change.election) {
            if (!manifest.replication_term_vote || !manifest.replication_term_vote->participating)
                BadReplay("election entry requires durable election admission");
            if (!retained_base || position.index == 1U) {
                if (!participating && change.election->kind != ElectionRecord::kTermStart)
                    BadReplay("election history must begin with a term start");
                CheckElectionTransition(*change.election, position, configuration, previous);
            }
            configuration = change.election->configuration;
            participating = true;
        } else if (participating) {
            BadReplay("legacy catalog entry after election admission");
        }
        previous = position;
    };
    if (base != 0U) {
        compacted = Decode(snapshot.entry, *manifest.replication_membership);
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
        auto change = Decode(entry, *manifest.replication_membership);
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

bool VoterConfiguration::Quorum(std::uint64_t receipts) const {
    const auto majority = [receipts](std::uint64_t set) {
        return std::popcount(receipts & set) > std::popcount(set) / 2;
    };
    return majority(voters) && (!incoming || majority(incoming));
}

VoterConfiguration VoterConfiguration::Final() const {
    if (!incoming) BadReplay("no joint configuration to finalize");
    return {.voters = incoming, .retired = retired | (voters & ~incoming)};
}

VoterConfiguration BootstrapConfiguration(const ReplicationMembership& membership) {
    if (membership.voters.empty() || membership.voters.size() > 64U) BadReplay("invalid bootstrap roster size");
    const auto all = ~std::uint64_t{0} >> (64U - membership.voters.size());
    return {.voters = all & ~membership.initial_learners};
}

Bytes EncodeElectionEntry(const ElectionCatalogEntry& entry) {
    Bytes bytes(kElectionMagic.begin(), kElectionMagic.end());
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, static_cast<std::uint16_t>(entry.kind));
    WriteLe64(bytes, entry.configuration.voters);
    WriteLe64(bytes, entry.configuration.incoming);
    WriteLe64(bytes, entry.configuration.retired);
    bytes.insert(bytes.end(), entry.users.begin(), entry.users.end());
    bytes.insert(bytes.end(), entry.catalog.begin(), entry.catalog.end());
    return bytes;
}

bool IsElectionEntry(const DirectoryLogEntry& entry) {
    return entry.payload.size() >= 4U && std::ranges::equal(kElectionMagic, std::span(entry.payload).first(4U));
}

ElectionCatalogEntry DecodeElectionEntry(const DirectoryLogEntry& entry, const ReplicationMembership& membership) {
    const auto& bytes = entry.payload;
    if (bytes.size() != 96U || !IsElectionEntry(entry) || ReadLe16(bytes, 4U) != 1U)
        BadReplay("invalid election catalog payload");
    ElectionCatalogEntry result{
        .kind = static_cast<ElectionRecord>(ReadLe16(bytes, 6U)),
        .configuration = {ReadLe64(bytes, 8U), ReadLe64(bytes, 16U), ReadLe64(bytes, 24U)}};
    const auto [voters, incoming, retired] = result.configuration;
    const auto initial = BootstrapConfiguration(membership).voters;
    if (!voters || ((voters | incoming | retired) & ~(initial | membership.initial_learners)) ||
            (retired & (voters | incoming)) || (initial & ~(voters | retired)) ||
            (incoming && !std::has_single_bit(voters ^ incoming)) ||
            (result.kind != ElectionRecord::kTermStart && result.kind !=
                (incoming ? ElectionRecord::kJoint : ElectionRecord::kFinal)))
        BadReplay("invalid election voter configuration");
    std::ranges::copy(std::span(bytes).subspan(32U, 32U), result.users.begin());
    std::ranges::copy(std::span(bytes).subspan(64U), result.catalog.begin());
    return result;
}

void CheckElectionTransition(const ElectionCatalogEntry& entry, DirectoryLogPosition position,
    VoterConfiguration previous, DirectoryLogPosition preceding) {
    const auto& next = entry.configuration;
    if (entry.kind == ElectionRecord::kTermStart) {
        if (position.term <= preceding.term || next != previous)
            BadReplay("term start changes membership or repeats a term");
    } else if (position.term != preceding.term || (entry.kind == ElectionRecord::kJoint
            ? previous.incoming || next.voters != previous.voters || next.retired != previous.retired
            : next != previous.Final())) {
        BadReplay("invalid joint membership transition");
    }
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

void ValidateManagedCatalogAppend(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationDirectoryLog& log, std::span<const DirectoryLogEntry> entries,
    const ReplicationTreeStager& stage) {
    if (!manifest.replication_membership || (manifest.features.incompat & kFeatureCatalogRevision) == 0U)
        BadReplay("catalog replay requires membership and catalog_revision");
    const auto users = ReadUsersFileImage(root);
    if (!users) BadReplay("users baseline is missing");
    auto users_digest = crypto::Sha256Of(*users);
    const auto catalog = ReadOptionalRegularFile(root / kCatalogRevisionFileName, kCatalogRevisionFileSize,
        "catalog baseline");
    std::optional<Digest> catalog_digest;
    if (catalog) catalog_digest = crypto::Sha256Of(*catalog);
    const auto held = ReplicationGenesis::ReadTables(root / kReplicationInventoryName, log.inventory_digest());
    auto tables = held.records.tree.digest;
    auto version_floor = held.version_floor;
    std::vector<Change> changes;
    changes.reserve(entries.size());
    for (const auto& entry : entries) {
        if (IsElectionEntry(entry)) BadReplay("pinned import cannot authorize election entries");
        auto change = Decode(entry, *manifest.replication_membership);
        if (change.before_users != users_digest || change.before_catalog != catalog_digest)
            BadReplay("received entry does not extend the applied catalog cut");
        if (change.tables) {
            if (tables != change.tables->before) BadReplay("received entry does not extend the applied tables");
            if (change.tables->version_floor < version_floor) BadReplay("table version floor would regress");
            tables = change.tables->tree.digest;
            version_floor = change.tables->version_floor;
        }
        users_digest = change.after_users;
        catalog_digest = change.after_catalog;
        changes.push_back(std::move(change));
    }
    // Replay publishes the last committed cut at once. Earlier trees serve
    // only as links in the checked history, so nobody has to supply them.
    const auto pending = ComposeTables(root, changes);
    if (!pending.last) return;
    if (stage) stage(pending.last->tree, pending.names);
    CheckStagedTables(root, manifest, pending.last->tree, pending.names, pending.last->version_floor);
}

namespace {

// The catalog after-images of a snapshot, checked against the local cut.
struct SnapshotFiles {
    std::span<const std::uint8_t> users{};
    std::span<const std::uint8_t> catalog{};
    Change change{};
};

SnapshotFiles CheckSnapshot(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReceivedSnapshot& snapshot) {
    if (!manifest.replication_membership || !(manifest.features.incompat & kFeatureCatalogRevision))
        BadReplay("snapshot requires membership and catalog_revision");
    SnapshotFiles files{.change = Decode(snapshot.boundary.entry, *manifest.replication_membership)};
    if (files.change.election) {
        const auto users = DecodeUsers(snapshot.users);
        for (const auto& voter : manifest.replication_membership->voters)
            if (!users.users.contains(voter.user)) BadReplay("users image removes a peer identity");
        if (crypto::Sha256Of(snapshot.users) != files.change.after_users ||
            crypto::Sha256Of(snapshot.catalog) != files.change.after_catalog)
            BadReplay("snapshot metadata differs from its election record");
        files.users = snapshot.users;
        files.catalog = snapshot.catalog;
    } else {
        files.users = files.change.users;
        files.catalog = files.change.catalog;
    }
    const auto prior = ReadCatalogRevision(root);
    const auto after = DecodeCatalogRevision(Bytes(files.catalog.begin(), files.catalog.end()));
    // An election record names the metadata by digest, so a member can already
    // hold the same catalog and lack only the log and its voters.
    const bool same = files.change.election && prior == after;
    if (after.in_progress || (!same && prior && (prior->epoch != after.epoch || prior->revision >= after.revision)))
        BadReplay("snapshot catalog epoch or revision would regress or change lineage");
    if (files.change.tables && (files.change.tables->tree != snapshot.tree ||
            files.change.tables->version_floor != snapshot.version_floor))
        BadReplay("snapshot tables differ from its boundary entry");
    return files;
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

void InstallManagedSnapshot(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage,
    const std::function<void()>& recheck) {
    const auto plan = Plan(root, manifest, log);
    const auto position = snapshot.boundary.entry.position;
    if (plan.pending || log.applied() != log.committed() || position.index <= log.committed() ||
        position.term < log.last().term)
        BadReplay("snapshot requires a newer cut and a current term");
    // Only the election can judge a voter configuration and its leader.
    if (IsElectionEntry(snapshot.boundary.entry)) BadReplay("pinned import cannot authorize election entries");
    const auto held = VerifyCut(root, manifest, log, plan, false);
    const auto files = CheckSnapshot(root, manifest, snapshot);
    snapshot.boundary.genesis = SnapshotGenesis(root, log, plan);
    const auto& change = files.change;
    if (position.index - log.applied() == 1U) {
        const auto users = ReadUsersFileImage(root).value();
        const auto catalog = ReadCatalogRevision(root);
        if (snapshot.boundary.preceding_prefix != log.applied_prefix() ||
            change.before_users != crypto::Sha256Of(users) ||
            change.before_catalog != (catalog ? std::optional{crypto::Sha256Of(EncodeCatalogRevision(*catalog))}
                                             : std::nullopt) ||
            (change.tables && change.tables->before != held->tables().records.tree.digest))
            BadReplay("snapshot does not extend the local cut");
    }
    if (stage) stage(snapshot.tree, snapshot.tables);
    CheckStagedTables(root, manifest, snapshot.tree, snapshot.tables, snapshot.version_floor);
    PublishReplicationCut(root, manifest, log, &snapshot.boundary, {.tree = snapshot.tree,
        .version_floor = snapshot.version_floor, .users = files.users, .catalog = files.catalog}, recheck);
}

void StageElectionDirectory(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage) {
    if (!IsElectionEntry(snapshot.boundary.entry)) BadReplay("election snapshot requires an election record");
    // The tables of the two kinds of members follow different logs.
    const bool synchronous = manifest.replication_term_vote && manifest.replication_term_vote->synchronous;
    if (synchronous != snapshot.boundary.covered.has_value())
        BadReplay("the leader and this member differ in --replication-sync-writes");
    (void)CheckSnapshot(root, manifest, snapshot);
    if (stage) stage(snapshot.tree, snapshot.tables);
    CheckStagedTables(root, manifest, snapshot.tree, snapshot.tables, snapshot.version_floor, synchronous);
}

std::shared_ptr<const ReplicationGenesis> InstallElectionDirectory(const std::filesystem::path& root,
    const DataDirManifest& manifest, ReplicationDirectoryLog& log, ReceivedSnapshot& snapshot) {
    const auto position = snapshot.boundary.entry.position;
    if (!manifest.replication_term_vote || !manifest.replication_term_vote->participating ||
            manifest.replication_term_vote->term < position.term)
        BadReplay("election snapshot requires durable election admission in its term");
    if (snapshot.boundary.covered) {
        const auto files = CheckSnapshot(root, manifest, snapshot);
        const auto held = ReplicationGenesis::ReadTables(root / kReplicationInventoryName, log.inventory_digest());
        PublishReplicationCut(root, manifest, log, &snapshot.boundary, {.tree = snapshot.tree,
            .version_floor = std::max(snapshot.version_floor, held.version_floor), .users = files.users,
            .catalog = files.catalog, .commits = &snapshot.commits.value()}, {});
        PruneManagedTables(root, log);
        DiscardUnfinishedReplicationTree(root);
        // The tables change with the next write, so no inventory seals them.
        return nullptr;
    }
    const auto plan = Plan(root, manifest, log);
    if (plan.pending || log.applied() != log.committed() || position.index <= log.committed() ||
            position.term < log.applied_position().term)
        BadReplay("election snapshot requires a newer cut");
    const auto files = CheckSnapshot(root, manifest, snapshot);
    if (!files.change.election) BadReplay("election snapshot requires an election record");
    snapshot.boundary.genesis = SnapshotGenesis(root, log, plan);
    PublishReplicationCut(root, manifest, log, &snapshot.boundary, {.tree = snapshot.tree,
        .version_floor = snapshot.version_floor, .users = files.users, .catalog = files.catalog}, {});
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
    const auto record = DecodeElectionEntry(base.entry, manifest.replication_membership.value());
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
    const DataDirManifest& manifest, ReplicationDirectoryLog& log, bool tables_checked) {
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
        if (!tables_checked)
            CheckStagedTables(root, manifest, pending.last->tree, pending.names, pending.last->version_floor);
        PublishReplicationCut(root, manifest, log, nullptr, {.tree = pending.last->tree,
            .version_floor = pending.last->version_floor, .users = metadata->users, .catalog = metadata->catalog}, {});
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
