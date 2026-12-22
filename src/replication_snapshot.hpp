#pragma once

#include <filesystem>
#include <functional>
#include <optional>
#include <span>
#include <vector>

#include "replication_directory_log.hpp"

namespace chunkdb {

inline constexpr std::string_view kReplicationInstallName = "chunkdb.replication.install";
inline constexpr std::size_t kReplicationSnapshotBytes = 2U * kReplicationLogMaxBytes + 1024U;

// Prepared table changes contain the complete successor tables tree. The
// digest of the preceding tree prevents splicing a change onto another cut.
struct ManagedTableImage {
    crypto::Sha256Digest before{};
    std::span<const std::uint8_t> image{};
};

[[nodiscard]] std::vector<std::uint8_t> CaptureReplicationTables(const std::filesystem::path& tables);
[[nodiscard]] std::vector<std::uint8_t> EncodeManagedTableEntry(const std::filesystem::path& before,
    const std::filesystem::path& after, std::span<const std::uint8_t> catalog);
[[nodiscard]] std::optional<ManagedTableImage> DecodeManagedTables(const DirectoryLogEntry& entry,
    std::span<const std::uint8_t>& catalog);

struct ReceivedSnapshot {
    DirectoryLogSnapshot boundary{};
    std::vector<std::uint8_t> tables{};
};

[[nodiscard]] std::vector<std::uint8_t> EncodeReplicationSnapshot(const std::filesystem::path& root,
    const ReplicationMembership& membership, const ReplicationLogFetchView& view);
[[nodiscard]] ReceivedSnapshot DecodeReplicationSnapshot(const std::vector<std::uint8_t>& bytes,
    const ReplicationMembership& membership, DirectoryLogPosition expected);

// One receiver stages at a time. Managed stores are read-only, so staging can
// run while they serve. `recheck` runs just before the guard rename and leaves
// the caller with exclusive publication admission and closed table stores. An
// install that has passed that rename must finish before opening stores.
void StageReplicationTables(const std::filesystem::path& root, const DataDirManifest& manifest,
    std::span<const std::uint8_t> image);
void PublishReplicationCut(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, const DirectoryLogSnapshot* received,
    std::span<const std::uint8_t> users, const std::vector<std::uint8_t>& catalog,
    const std::function<void()>& recheck);
// Switch only the log and its applied proof to a base from the elected
// leader. The catalog and tables must already match the base entry.
void PublishElectionBase(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, const DirectoryLogSnapshot& base);
void RecoverReplicationInstall(const std::filesystem::path& root, const DataDirManifest& manifest);
void VerifyReplicationInstall(const std::filesystem::path& root, const DataDirManifest& manifest);

}  // namespace chunkdb
