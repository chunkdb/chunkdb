#pragma once

#include <filesystem>
#include <cstdint>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "catalog_revision.hpp"
#include "crypto.hpp"

namespace chunkdb {

struct DataDirManifest;
struct DirectoryLogEntry;
struct DirectoryLogPosition;
struct ReplicationMembership;
struct DirectoryLogCatalogGenesis;
struct DirectoryLogSnapshot;
struct ReceivedSnapshot;
class ReplicationDirectoryLog;
class ReplicationGenesis;

inline constexpr std::string_view kReplicationApplyName = "chunkdb.replication.apply";
inline constexpr std::string_view kReplicationApplyUsersTempStem = "chunkdb.replication.apply.users";
inline constexpr std::string_view kReplicationApplyCatalogTempStem = "chunkdb.replication.apply.catalog";

// Prepared registry bytes and catalog positions assigned by the producer.
struct ManagedCatalogEntry {
    crypto::Sha256Digest before_users{};
    CatalogRevisionRecord before_catalog{};
    CatalogRevisionRecord after_catalog{};
    std::vector<std::uint8_t> after_users{};
};

[[nodiscard]] std::vector<std::uint8_t> EncodeManagedCatalogEntry(const ManagedCatalogEntry& entry);

// The stable configuration has no incoming set. A joint configuration
// requires a separate majority of each set, including during recovery.
struct VoterConfiguration {
    std::uint64_t voters = 0;
    std::uint64_t incoming = 0;
    std::uint64_t retired = 0;
    [[nodiscard]] bool Quorum(std::uint64_t receipts) const;
    [[nodiscard]] VoterConfiguration Final() const;
    friend bool operator==(const VoterConfiguration&, const VoterConfiguration&) = default;
};

enum class ElectionRecord : std::uint16_t { kTermStart = 1, kJoint = 2, kFinal = 3 };
struct ElectionCatalogEntry {
    ElectionRecord kind{};
    VoterConfiguration configuration{};
    crypto::Sha256Digest users{};
    crypto::Sha256Digest catalog{};
};

[[nodiscard]] VoterConfiguration BootstrapConfiguration(const ReplicationMembership& membership);
[[nodiscard]] std::vector<std::uint8_t> EncodeElectionEntry(const ElectionCatalogEntry& entry);
[[nodiscard]] bool IsElectionEntry(const DirectoryLogEntry& entry);
[[nodiscard]] ElectionCatalogEntry DecodeElectionEntry(const DirectoryLogEntry& entry,
    const ReplicationMembership& membership);
void CheckElectionTransition(const ElectionCatalogEntry& entry, DirectoryLogPosition position,
    VoterConfiguration previous, DirectoryLogPosition preceding);

// Before committing a received suffix, verify the supported payloads and
// continuity from the already confirmed live cut under startup admission.
void ValidateManagedCatalogAppend(const std::filesystem::path& root, const DataDirManifest& manifest,
    std::span<const DirectoryLogEntry> entries);
void InstallManagedSnapshot(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, ReceivedSnapshot& snapshot, const std::function<void()>& recheck);

// Replace history through a committed election record supplied by the elected
// leader. The catalog and tables stay as they are: the record names the
// digests this member has already applied. The caller owns the election,
// authenticates the leader and compares the voter configurations. After an
// error the outcome is unknown and startup must recover the log.
void InstallElectionBase(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, DirectoryLogSnapshot base);

// Startup owns the exclusive member lock and has not opened client or peer
// service. Verify-only admission performs the same checks without mutation.
[[nodiscard]] std::shared_ptr<const ReplicationGenesis> ReplayManagedCatalog(const std::filesystem::path& root,
    const DataDirManifest& manifest, ReplicationDirectoryLog& log);
void VerifyManagedCatalog(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationDirectoryLog& log);
// Append may reclaim a checked applied prefix under log space pressure. It
// must hold publication admission and leave a guarded entry for replay.
[[nodiscard]] DirectoryLogCatalogGenesis VerifyManagedCatalogCompaction(const std::filesystem::path& root,
    const DataDirManifest& manifest, const ReplicationDirectoryLog& log);

}  // namespace chunkdb
