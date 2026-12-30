#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "catalog_revision.hpp"
#include "crypto.hpp"
#include "replication_tree.hpp"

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

// The bytes of chunkdb.replication.apply for one entry of the directory log.
[[nodiscard]] std::vector<std::uint8_t> EncodeApplyDecision(const StoreId& directory, DirectoryLogPosition position,
    const crypto::Sha256Digest& payload);
// On a member with synchronous writes the file stays and names the last change
// that began here: that entry is committed, every change before it is
// finished, and the earlier writes of its tables are durable. The index of
// that entry, or nothing if the applied position covers it. Throws
// std::runtime_error if the log does not hold the entry.
[[nodiscard]] std::optional<std::uint64_t> ReadChangeMarker(const std::filesystem::path& root, const StoreId& directory,
    const ReplicationDirectoryLog& log);

// Prepared registry bytes and catalog positions assigned by the producer.
struct ManagedCatalogEntry {
    crypto::Sha256Digest before_users{};
    CatalogRevisionRecord before_catalog{};
    CatalogRevisionRecord after_catalog{};
    std::vector<std::uint8_t> after_users{};
};

[[nodiscard]] std::vector<std::uint8_t> EncodeManagedCatalogEntry(const ManagedCatalogEntry& entry);

// Whether the payload is an election record (replication_members.hpp).
[[nodiscard]] bool IsElectionEntry(const DirectoryLogEntry& entry);
// Checks every entry of the log of a member with synchronous writes: the ones
// that change tables or users, and the members and the users from one election
// record to the next. Throws std::runtime_error. The digest that chunkdb.users
// has after the applied position. Nothing if the log does not tell it, or if a
// later entry changes the users and can have reached the file already.
[[nodiscard]] std::optional<crypto::Sha256Digest> CheckReplicatedHistory(const ReplicationMembership& membership,
    const ReplicationDirectoryLog& log);

// The two steps of a complete directory from the elected leader. Staging
// reads only the metadata files, so appends can continue. The install needs
// exclusive publication admission, closed table stores and the election's
// lock. The election compares the leader, the term and the members itself. A
// cut through writes returns no inventory.
void StageElectionDirectory(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage);
// The directory first gets the features of the cut, also in `manifest`.
[[nodiscard]] std::shared_ptr<const ReplicationGenesis> InstallElectionDirectory(const std::filesystem::path& root,
    DataDirManifest& manifest, ReplicationDirectoryLog& log, ReceivedSnapshot& snapshot);

// Replace history through a committed election record supplied by the elected
// leader. The catalog and tables stay as they are: the record names the
// digests this member has already applied. The caller owns the election,
// authenticates the leader and compares the members. After an
// error the outcome is unknown and startup must recover the log.
void InstallElectionBase(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, DirectoryLogSnapshot base);

// Startup owns the exclusive member lock and has not opened client or peer
// service. Verify-only admission performs the same checks without mutation.
// `contents` also reads the chunk files.
[[nodiscard]] std::shared_ptr<const ReplicationGenesis> ReplayManagedCatalog(const std::filesystem::path& root,
    const DataDirManifest& manifest, ReplicationDirectoryLog& log);
// Remove staged trees that neither an unapplied log entry nor `wanted` names.
// `reuse` keeps the files of one of them for the next transfer.
void PruneManagedTables(const std::filesystem::path& root, const ReplicationDirectoryLog& log,
    const std::optional<crypto::Sha256Digest>& wanted = std::nullopt, bool reuse = false);
void VerifyManagedCatalog(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationDirectoryLog& log, bool contents = true);
// Append may reclaim a checked applied prefix under log space pressure. It
// must hold publication admission and leave a guarded entry for replay.
[[nodiscard]] DirectoryLogCatalogGenesis VerifyManagedCatalogCompaction(const std::filesystem::path& root,
    const DataDirManifest& manifest, const ReplicationDirectoryLog& log);

}  // namespace chunkdb
