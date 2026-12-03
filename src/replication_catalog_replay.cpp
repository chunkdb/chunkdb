#include "replication_catalog_replay.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
using Digest = crypto::Sha256Digest;
constexpr std::array<std::uint8_t, 4> kEntryMagic{'C', 'K', 'M', 'C'};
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
    Digest before_users{};
    std::optional<Digest> before_catalog{};
    Digest after_users{};
    Digest after_catalog{};
    std::span<const std::uint8_t> users{};
    Bytes catalog{};
};

Change Decode(const DirectoryLogEntry& entry, const ReplicationMembership& membership) {
    const auto& bytes = entry.payload;
    if (bytes.size() <= kUsersOffset || !std::ranges::equal(kEntryMagic, std::span(bytes).first(4U)) ||
        ReadLe16(bytes, 4U) != 1U || ReadLe16(bytes, 6U) != 0U)
        BadReplay("unsupported committed directory-log payload");
    const auto input = std::span(bytes);
    const auto before = input.subspan(kBeforeCatalogOffset, kCatalogRevisionFileSize);
    const auto after = input.subspan(kAfterCatalogOffset, kCatalogRevisionFileSize);
    Change change;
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
};

ReplayPlan Plan(const std::filesystem::path& root, const DataDirManifest& manifest, const ReplicationDirectoryLog& log) {
    ReplayPlan plan;
    if (const auto guard = ReadOptionalRegularFile(root / kReplicationApplyName, kGuardBytes, "replication apply decision")) {
        if (guard->size() != kGuardBytes) BadReplay("invalid apply decision length");
        plan.pending = ReadLe64(*guard, 32U);
        if (plan.pending == 0U || plan.pending < log.applied() || plan.pending > log.applied() + 1U ||
                plan.pending > log.committed() || *guard != Guard(manifest, log.entries()[plan.pending - 1U]))
            BadReplay("apply decision does not match the committed prefix");
    }
    if (log.committed() == 0U) return plan;
    if (!manifest.replication_membership || (manifest.features.incompat & kFeatureCatalogRevision) == 0U)
        BadReplay("catalog replay requires membership and catalog_revision");
    for (const auto& entry : log.entries().first(static_cast<std::size_t>(log.committed()))) {
        auto change = Decode(entry, *manifest.replication_membership);
        if (!plan.committed.empty() && (change.before_users != plan.committed.back().after_users ||
                change.before_catalog != plan.committed.back().after_catalog))
            BadReplay("catalog entry does not extend the preceding cut");
        plan.committed.push_back(std::move(change));
    }
    const auto& first = plan.committed.front();
    plan.metadata = {
        ReplicationMetadataCut{.name = kUsersFileName, .genesis = first.before_users, .live = first.before_users,
            .max_bytes = kMaxUsersFileBytes},
        ReplicationMetadataCut{.name = kCatalogRevisionFileName, .genesis = first.before_catalog, .live = first.before_catalog,
            .max_bytes = kCatalogRevisionFileSize},
    };
    if (log.applied() != 0U) {
        const auto& applied = plan.committed[log.applied() - 1U];
        plan.metadata[0].live = applied.after_users;
        plan.metadata[1].live = applied.after_catalog;
    }
    if (plan.pending > log.applied()) {
        const auto& successor = plan.committed[plan.pending - 1U];
        plan.metadata[0].pending = successor.after_users;
        plan.metadata[1].pending = successor.after_catalog;
    }
    return plan;
}

std::shared_ptr<const ReplicationGenesis> VerifyCut(const std::filesystem::path& root,
    const DataDirManifest& manifest, const ReplicationDirectoryLog& log, const ReplayPlan& plan, bool full) {
    const auto metadata = plan.committed.empty() ? std::span<const ReplicationMetadataCut>{}
        : std::span<const ReplicationMetadataCut>(plan.metadata);
    return ReplicationGenesis::Read(root, manifest, log.inventory_digest(), full, metadata);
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

std::shared_ptr<const ReplicationGenesis> ReplayManagedCatalog(const std::filesystem::path& root,
    const DataDirManifest& manifest, ReplicationDirectoryLog& log) {
    const auto plan = Plan(root, manifest, log);
    auto inventory = VerifyCut(root, manifest, log, plan, false);
    const auto guard = root / kReplicationApplyName;
    if (plan.pending != 0U) {
        SyncFilePath(guard);
        SyncDirectoryPath(root);
        CleanupAtomicTmpArtifacts(root / kReplicationApplyUsersTempStem);
        CleanupAtomicTmpArtifacts(root / kReplicationApplyCatalogTempStem);
        if (plan.pending > log.applied())
            Apply(root, log, log.entries()[plan.pending - 1U], plan.committed[plan.pending - 1U]);
        Retire(root);
    }
    while (log.applied() < log.committed()) {
        const auto index = log.applied();
        const auto& entry = log.entries()[index];
        AtomicWrite(guard, Guard(manifest, entry), true, true, nullptr, nullptr, false, [] {
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_GUARD_ONCE");
        }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_GUARD_RENAME_ONCE");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_GUARD_SYNC_ONCE");
        Apply(root, log, entry, plan.committed[index]);
        Retire(root);
    }
    CleanupAtomicTmpArtifacts(guard);
    CleanupAtomicTmpArtifacts(root / kReplicationAppliedName);
    return inventory;
}

void VerifyManagedCatalog(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationDirectoryLog& log) {
    (void)VerifyCut(root, manifest, log, Plan(root, manifest, log), true);
}

}  // namespace chunkdb
