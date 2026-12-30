#include "feature_activation_records.hpp"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <map>
#include <set>
#include <stdexcept>
#include <system_error>

#include "shared_file_input.hpp"
#include "checkpoint.hpp"
#include "statement_control.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "store_manifest.hpp"
#include "shared_durability_log.hpp"
#include "commit_owner_bootstrap.hpp"
#include "table_swap_guard.hpp"

namespace chunkdb {
namespace {
constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'F', 'A'};
[[noreturn]] void Bad(const std::string& why) {
    throw std::runtime_error("invalid feature activation metadata: " + why);
}

void ValidateStructure(const FeatureActivationJournal& journal) {
    if (journal.data_dir_id == StoreId{}) Bad("zero data-directory identity");
    const auto known = std::find_if(kFeatureRegistry.begin(), kFeatureRegistry.end(),
        [&](const auto& entry) { return entry.incompat == journal.feature && entry.incompat != kFeatureActivation; });
    if (known == kFeatureRegistry.end()) Bad("unknown or directory-only feature");
    if (journal.feature == kFeatureCommitGroups) {
        if (!journal.commit_owner || journal.commit_owner->role != CommitOwnerRole::kCatalog ||
            journal.commit_owner->directory_id != journal.data_dir_id) Bad("missing or incompatible group owner scope");
        (void)SerializeCommitOwnerScope(*journal.commit_owner);
    } else if (journal.commit_owner) Bad("owner scope on a nongroup decision");
    if (journal.tables.size() > kMaxFeatureJournalTables) Bad("too many tables");
    std::string_view previous;
    std::set<StoreId> epochs;
    for (const auto& target : journal.tables) {
        if (!IsTableDirectoryName(target.name)) Bad("invalid table name");
        if (!previous.empty() && previous >= target.name) Bad("tables are duplicated or unordered");
        if (target.table_id == StoreId{}) Bad("zero table identity");
        if (!epochs.insert(target.table_id).second) Bad("duplicate table epoch");
        previous = target.name;
    }
}

class Reader {
  public:
    explicit Reader(const std::vector<std::uint8_t>& bytes) : bytes_(bytes) {
        if (bytes.size() < 36U || bytes.size() > kMaxFeatureJournalBytes) Bad("file size");
        end_ = bytes.size() - 4U;
        version_ = ReadLe16(bytes, 4U);
        if (!std::equal(kMagic.begin(), kMagic.end(), bytes.begin()) ||
            (version_ != 1U && version_ != 2U) || ReadLe16(bytes, 6U) != 0U)
            Bad("magic, version or reserved field");
        if (ReadLe32(bytes, end_) != Crc32(bytes.data(), end_)) Bad("checksum");
    }
    std::uint32_t U32() { Need(4U); auto value = ReadLe32(bytes_, at_); at_ += 4U; return value; }
    std::optional<CommitOwnerScope> Scope(std::uint32_t feature) {
        if (version_ == 1U) {
            if (feature == kFeatureCommitGroups) Bad("historical journal cannot own commit_groups");
            return {};
        }
        Need(kCommitOwnerScopeBytes);
        const auto bytes = std::span(bytes_).subspan(at_, kCommitOwnerScopeBytes); at_ += kCommitOwnerScopeBytes;
        if (feature == kFeatureCommitGroups) return ParseCommitOwnerScope(bytes);
        if (!std::all_of(bytes.begin(), bytes.end(), [](auto byte) { return byte == 0U; })) Bad("nongroup scope is not zero");
        return {};
    }
    StoreId Id() {
        Need(16U); StoreId id;
        std::copy_n(bytes_.begin() + static_cast<std::ptrdiff_t>(at_), id.size(), id.begin());
        at_ += id.size(); return id;
    }
    std::string Name() {
        Need(1U); const auto length = bytes_[at_++]; Need(length);
        std::string value(bytes_.begin() + static_cast<std::ptrdiff_t>(at_),
            bytes_.begin() + static_cast<std::ptrdiff_t>(at_ + length));
        at_ += length; return value;
    }
    void End() const { if (at_ != end_) Bad("trailing bytes"); }
    std::size_t Remaining() const noexcept { return end_ - at_; }
  private:
    void Need(std::size_t count) const { if (count > end_ - at_) Bad("truncated field"); }
    const std::vector<std::uint8_t>& bytes_;
    std::size_t at_ = 8U, end_ = 0U;
    std::uint16_t version_ = 0U;
};

struct Participants {
    DataDirManifest directory;
    std::vector<StoreManifest> tables;
};

Participants ValidateParticipants(const std::filesystem::path& root, const FeatureActivationJournal& journal, bool require_activation = true) {
    ValidateStructure(journal);
    const auto directory = ReadDataDirManifest(root);
    if (!directory || directory->data_dir_id != journal.data_dir_id) Bad("data-directory identity changed");
    RequireOpenableFeatures(directory->features, AccessMode::kReadWrite);
    if ((directory->features.incompat & kFeatureQuorumFailover) != 0U &&
        (journal.feature != kFeatureQuorumFailover || directory->replication_membership))
        Bad("managed replication forbids feature activation after bootstrap");
    if (journal.feature == kFeatureQuorumFailover && !journal.tables.empty() && !directory->commit_owner)
        Bad("replication with tables requires checked commit_groups catalog ownership");
    if (directory->commit_owner || journal.feature == kFeatureCommitGroups)
        CommitOwnerBootstrap::ValidateManagedDirectories(root);
    if (journal.feature == kFeatureCommitGroups && directory->commit_owner && directory->commit_owner != journal.commit_owner)
        Bad("directory owner differs from activation decision");
    const auto owner_scope = directory->commit_owner ? directory->commit_owner : journal.commit_owner;
    if (owner_scope) {
        CommitOwnerArtifactIo owner(root, *owner_scope);
        const auto selected = owner.ReadCanonicalRoot();
        CommitOwnerRoot inactive; inactive.scope = *owner_scope;
        if (selected && selected->value != inactive) Bad("owner is not the initial INACTIVE state");
        if (directory->commit_owner && !selected) Bad("claimed canonical owner is missing");
        if (!directory->commit_owner && selected && ReadFeatureActivationJournal(root) != std::optional(journal))
            Bad("unclaimed canonical owner has no matching persisted activation");
    } else if (std::filesystem::symlink_status(root / "chunkdb.groups.owner").type() != std::filesystem::file_type::not_found) {
        Bad("unclaimed canonical owner exists");
    }
    if (require_activation && (directory->features.incompat & kFeatureActivation) == 0U) Bad("missing feature_activation ownership");
    std::error_code pending_error;
    const auto migration = std::filesystem::symlink_status(root / "chunkdb.migration.pending", pending_error);
    if (pending_error && pending_error != std::errc::no_such_file_or_directory)
        throw std::filesystem::filesystem_error("cannot inspect migration decision", root, pending_error);
    if (!pending_error && migration.type() != std::filesystem::file_type::not_found)
        Bad("migration and feature activation decisions conflict");
    RequireNoPendingTableSwap(root);
    const auto tables_dir = root / "tables";
    const auto directory_status = std::filesystem::symlink_status(tables_dir);
    if (directory_status.type() != std::filesystem::file_type::directory) Bad("tables directory is not a directory");
    std::map<std::string, std::filesystem::path> inventory;
    // Match catalog inventory rules: foreign names and non-directory entries
    // are not tables. Listing or inspection errors never become an empty set.
    for (const auto& entry : std::filesystem::directory_iterator(tables_dir)) {
        const auto name = entry.path().filename().string();
        if (!IsTableDirectoryName(name)) continue;
        if (entry.symlink_status().type() != std::filesystem::file_type::directory) continue;
        inventory.emplace(name, entry.path());
        if (inventory.size() > kMaxFeatureJournalTables) Bad("too many tables");
    }
    if (inventory.size() != journal.tables.size()) Bad("table inventory changed");
    Participants result{*directory, {}};
    result.tables.reserve(journal.tables.size());
    auto found = inventory.begin();
    for (const auto& target : journal.tables) {
        if (found->first != target.name) Bad("table inventory changed");
        auto manifest = ReadStoreManifest(found->second);
        if (!manifest || manifest->store_id != target.table_id) Bad("table identity changed: " + target.name);
        RequireOpenableFeatures(manifest->features, AccessMode::kReadWrite, kKnownFeatures);
        if ((manifest->features.incompat & kFeatureActivation) != 0U) Bad("directory-only feature on table: " + target.name);
        if (journal.feature == kFeatureCommitGroups) {
            if (manifest->commit_owner && manifest->commit_owner != journal.commit_owner) Bad("table owner differs from activation decision");
            if (manifest->commit_owner && !directory->commit_owner) Bad("table owner was published before the directory owner");
        } else if (manifest->commit_owner != directory->commit_owner) Bad("existing table owner differs from its directory");
        result.tables.push_back(std::move(*manifest)); ++found;
    }
    return result;
}

bool EligibleForSharedDurability(const StoreManifest& manifest) {
    return !manifest.follower && DecodeTableOptions(manifest.options).durability_mode == DurabilityMode::kFsyncWal;
}

void PrepareSharedDurabilityParticipants(const std::filesystem::path& root,
    const FeatureActivationJournal& journal, const Participants& participants, std::uint64_t segment_bytes,
    std::size_t* attempted = nullptr) {
    if (journal.feature != kFeatureSharedDurabilityLog) return;
    for (std::size_t i = 0; i < journal.tables.size(); ++i) {
        const auto& manifest = participants.tables[i];
        if (EligibleForSharedDurability(manifest) && (manifest.features.incompat & journal.feature) == 0U) {
            if (attempted) *attempted = i + 1U;
            InitializeSharedDurabilityLog(root / "tables" / journal.tables[i].name, manifest.store_id, manifest.geometry.dims,
                !DecodeTableOptions(manifest.options).max_disk_bytes, segment_bytes);
        }
    }
}

void DiscardSharedDurabilityPreparation(const std::filesystem::path& root, const FeatureActivationJournal& journal,
    const Participants& participants, std::size_t attempted) {
    for (std::size_t i = 0U; i < attempted; ++i) {
        const auto& manifest = participants.tables[i];
        if (!EligibleForSharedDurability(manifest) || (manifest.features.incompat & journal.feature) != 0U) continue;
        try {
            RemoveSharedDurabilityPreparation(root / "tables" / journal.tables[i].name,
                manifest.store_id, manifest.geometry.dims);
        } catch (const std::exception& error) {
            // Keep cleaning earlier participants even if one path is unusable.
            DeferLogMessage(LogLevel::kWarn, LogComponent::kStore, "could not discard shared durability preparation",
                {{"table", journal.tables[i].name}, {"error", error.what()}});
        }
    }
}
}  // namespace

std::vector<std::uint8_t> EncodeFeatureActivationJournal(const FeatureActivationJournal& journal) {
    ValidateStructure(journal);
    std::vector<std::uint8_t> bytes(kMagic.begin(), kMagic.end());
    WriteLe16(bytes, 2U); WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), journal.data_dir_id.begin(), journal.data_dir_id.end());
    WriteLe32(bytes, journal.feature); WriteLe32(bytes, static_cast<std::uint32_t>(journal.tables.size()));
    if (journal.commit_owner) {
        const auto scope = SerializeCommitOwnerScope(*journal.commit_owner);
        bytes.insert(bytes.end(), scope.begin(), scope.end());
    } else bytes.resize(bytes.size() + kCommitOwnerScopeBytes, 0U);
    for (const auto& target : journal.tables) {
        bytes.push_back(static_cast<std::uint8_t>(target.name.size()));
        bytes.insert(bytes.end(), target.name.begin(), target.name.end());
        bytes.insert(bytes.end(), target.table_id.begin(), target.table_id.end());
    }
    if (bytes.size() > kMaxFeatureJournalBytes - 4U) Bad("file size");
    WriteLe32(bytes, Crc32(bytes)); return bytes;
}

FeatureActivationJournal DecodeFeatureActivationJournal(const std::vector<std::uint8_t>& bytes) {
    Reader reader(bytes);
    FeatureActivationJournal journal;
    journal.data_dir_id = reader.Id(); journal.feature = reader.U32();
    const auto count = reader.U32();
    journal.commit_owner = reader.Scope(journal.feature);
    if (count > kMaxFeatureJournalTables || count > reader.Remaining() / 18U) Bad("table count");
    journal.tables.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) journal.tables.push_back({reader.Name(), reader.Id()});
    reader.End(); ValidateStructure(journal); return journal;
}

std::optional<FeatureActivationJournal> ReadFeatureActivationJournal(const std::filesystem::path& root) {
    const auto path = root / kFeaturePendingFileName;
    const auto bytes = ReadOptionalRegularFile(path, kMaxFeatureJournalBytes, "feature activation decision");
    if (!bytes) return std::nullopt;
    return DecodeFeatureActivationJournal(*bytes);
}

void ValidateFeatureInventory(const std::filesystem::path& root, const StoreId& directory_id,
    const std::vector<FeatureActivationTarget>& tables) {
    (void)ValidateParticipants(root, FeatureActivationJournal{directory_id, kFeatureFeedSlots, tables}, false);
}

void ValidateFeatureActivationJournal(const std::filesystem::path& root, const FeatureActivationJournal& journal) {
    (void)ValidateParticipants(root, journal);
}

void WriteFeatureActivationJournal(const std::filesystem::path& root, const FeatureActivationJournal& journal,
    bool* published, std::uint64_t segment_bytes) {
    const auto participants = ValidateParticipants(root, journal);
    if (ReadFeatureActivationJournal(root)) Bad("a decision is already pending");
    const auto path = root / kFeaturePendingFileName;
    bool local_publication = false;
    if (!published) published = &local_publication;
    *published = false;
    std::size_t attempted = 0U;
    try {
        PrepareSharedDurabilityParticipants(root, journal, participants, segment_bytes, &attempted);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_DECISION_ONCE");
        AtomicWrite(path, EncodeFeatureActivationJournal(journal), true, true, published,
            "CHUNKDB_FAILPOINT_FEATURE_DECISION_SYNC_FAIL_ONCE", false, EnterStatementDecision);
    } catch (const std::exception&) {
        if (attempted != 0U && !*published) {
            // A replacement can fail after the new name became visible.
            // Keep every participant unless the decision is confirmed absent.
            std::error_code error;
            const auto status = std::filesystem::symlink_status(path, error);
            *published = error ? error != std::errc::no_such_file_or_directory
                               : status.type() != std::filesystem::file_type::not_found;
            if (!*published) DiscardSharedDurabilityPreparation(root, journal, participants, attempted);
        }
        throw;
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_DECISION_ONCE");
}

void CompleteFeatureActivationJournal(const std::filesystem::path& root, const FeatureActivationJournal& journal,
    const ProcessLock* exclusive_lock, std::uint64_t segment_bytes) {
    if ((journal.feature == kFeatureQuorumFailover || journal.feature == kFeatureSharedDurabilityLog) && !exclusive_lock)
        Bad("activation requires the exclusive writer lock");
    auto participants = ValidateParticipants(root, journal);
    const auto decision = ReadFeatureActivationJournal(root);
    if (!decision || *decision != journal) Bad("decision identity changed");
    // A process restart can see a rename that never reached stable storage.
    // Make the decision durable before publishing any participant.
    SyncFilePath(root / kFeaturePendingFileName);
    SyncDirectoryPath(root);
    PrepareSharedDurabilityParticipants(root, journal, participants, segment_bytes);
    if (journal.feature == kFeatureCommitGroups) {
        if (!exclusive_lock) Bad("group activation requires its native exclusive owner");
        CommitOwnerBootstrap::CompleteFeatureOwner(root, *exclusive_lock);
        participants.directory.commit_owner = journal.commit_owner;
    }
    const bool shared_log = journal.feature == kFeatureSharedDurabilityLog;
    if (!shared_log) {
        participants.directory.features.incompat |= journal.feature;
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_BEFORE_PUBLISH_ONCE");
        AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(participants.directory), true, true,
            nullptr, "CHUNKDB_FAILPOINT_FEATURE_ROOT_SYNC_FAIL_ONCE", false);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_AFTER_PUBLISH_ONCE");
    }
    const bool table_scoped = (journal.feature & kTableScopedFeatures.incompat) != 0U;
    for (std::size_t i = 0; table_scoped && i < journal.tables.size(); ++i) {
        auto& manifest = participants.tables[i];
        const auto table = root / "tables" / journal.tables[i].name;
        if (shared_log) {
            if (!EligibleForSharedDurability(manifest)) continue;
            // Finish a possibly interrupted manifest sync. An earlier
            // activation may already have admitted appends to this log.
            if ((manifest.features.incompat & journal.feature) != 0U) {
                SyncDirectoryPath(table);
                continue;
            }
        }
        manifest.features.incompat |= journal.feature;
        if (journal.feature == kFeatureCommitGroups) manifest.commit_owner = journal.commit_owner;
        const auto prefix = "CHUNKDB_FAILPOINT_FEATURE_TABLE_" + std::to_string(i);
        CrashAtFailpoint((prefix + "_BEFORE_PUBLISH_ONCE").c_str());
        const auto failure = prefix + "_SYNC_FAIL_ONCE";
        AtomicWrite(StoreManifestPath(table), SerializeStoreManifest(manifest), true, true, nullptr, failure.c_str(), false);
        CrashAtFailpoint((prefix + "_AFTER_PUBLISH_ONCE").c_str());
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_PENDING_REMOVE_ONCE");
    if (!std::filesystem::remove(root / kFeaturePendingFileName)) Bad("decision disappeared before completion");
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_FEATURE_PENDING_REMOVE_SYNC_FAIL_ONCE"))
        throw std::system_error(std::make_error_code(std::errc::io_error), "feature decision removal directory sync failed");
    SyncDirectoryPath(root);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_PENDING_REMOVE_ONCE");
}

void RecoverFeatureActivation(const std::filesystem::path& root, AccessMode access_mode, const ProcessLock* exclusive_lock,
    std::uint64_t segment_bytes) {
    if (const auto journal = ReadFeatureActivationJournal(root)) {
        ValidateFeatureActivationJournal(root, *journal);
        if (access_mode == AccessMode::kReadOnly)
            throw std::runtime_error("feature activation recovery requires a read-write open");
        CompleteFeatureActivationJournal(root, *journal, exclusive_lock, segment_bytes);
    }
    if (access_mode == AccessMode::kReadWrite) CleanupAtomicTmpArtifacts(root / kFeaturePendingFileName);
}

}  // namespace chunkdb
