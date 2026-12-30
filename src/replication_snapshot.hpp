#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <span>
#include <string_view>
#include <vector>

#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "replication_tree.hpp"

namespace chunkdb {

inline constexpr std::string_view kReplicationInstallName = "chunkdb.replication.install";
// A snapshot holds metadata and names its table tree. The users and the ranges at
// their size limits fit, and as many bytes of the results that request IDs keep.
inline constexpr std::size_t kReplicationSnapshotBytes = 192U * 1024U * 1024U + 1024U;

[[nodiscard]] TableNamespace ReadTableNamespace(const std::filesystem::path& tables);

// What a member keeps besides its tables, users and catalog: the last
// transaction ID, the results of commits with a request ID, the applied
// migrations, its feature bits and the ranges of a cluster.
struct RetainedCommits {
    std::uint64_t last_txn = 0U;
    // Oldest first, as in the request ID inventory.
    std::vector<std::vector<std::uint8_t>> requests{};
    // The bytes of chunkdb.migrations, or none without that file.
    std::vector<std::uint8_t> ledger{};
    // Incompatible bits of the directory manifest.
    std::uint32_t features = 0U;
    // The bytes of chunkdb.ranges. They are there exactly with range_parts.
    std::vector<std::uint8_t> ranges{};
};
// Reads the last three of them from the directory at `root`.
void ReadDirectoryRecords(const std::filesystem::path& root, RetainedCommits* commits);

// The leader's directory at one position of the log, without its tables.
struct ReceivedSnapshot {
    DirectoryLogSnapshot boundary{};
    ReplicationTree tree{};
    std::uint64_t version_floor = 0U;
    TableNamespace tables{};
    // The election record of the boundary names both files by digest.
    std::vector<std::uint8_t> users{};
    std::vector<std::uint8_t> catalog{};
    RetainedCommits commits{};
};

// For a private copy of the tables, whose names are `names`. The caller read
// `users`, the bytes of chunkdb.users, at the boundary, because the live file
// goes on with the log.
[[nodiscard]] std::vector<std::uint8_t> EncodeReplicationSnapshot(const std::filesystem::path& root,
    const ReplicationMembership& membership, const DirectoryLogSnapshot& boundary,
    const ReplicationInventoryTables& tables, const TableNamespace& names, std::span<const std::uint8_t> users,
    const RetainedCommits& commits);
[[nodiscard]] ReceivedSnapshot DecodeReplicationSnapshot(const std::vector<std::uint8_t>& bytes,
    const ReplicationMembership& membership, DirectoryLogPosition expected);

// One receiver stages at a time, and the live tables change meanwhile. Checks
// the staged tree against the names it must hold and against the tables it
// replaces. The log proves that the cut is newer than they are.
void CheckStagedTables(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationTree& tree, const TableNamespace& expected);

// Replaces the tables, the users, the catalog and the log with a staged
// snapshot. The caller has exclusive publication admission and closed table
// stores. An install that has passed the guard rename must finish before opening
// stores.
void PublishReplicationCut(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, const ReceivedSnapshot& snapshot, std::uint64_t version_floor);
void RecoverReplicationInstall(const std::filesystem::path& root, const DataDirManifest& manifest);
void VerifyReplicationInstall(const std::filesystem::path& root, const DataDirManifest& manifest);

}  // namespace chunkdb
