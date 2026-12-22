#pragma once

#include <filesystem>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "catalog_revision.hpp"
#include "crypto.hpp"

namespace chunkdb {

struct DataDirManifest;
struct DirectoryLogEntry;
struct DirectoryLogCatalogGenesis;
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

// Before committing a received suffix, verify the supported payloads and
// continuity from the already confirmed live cut under startup admission.
void ValidateManagedCatalogAppend(const std::filesystem::path& root, const DataDirManifest& manifest,
    std::span<const DirectoryLogEntry> entries);
void InstallManagedSnapshot(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, ReceivedSnapshot& snapshot, const std::function<void()>& recheck);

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
