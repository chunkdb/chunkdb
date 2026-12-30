#pragma once

#include <filesystem>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "replication_tree.hpp"

namespace chunkdb {

inline constexpr std::string_view kReplicationInstallName = "chunkdb.replication.install";
// A snapshot holds metadata and names its table tree. Two user registries at
// their size limit fit: one in the boundary entry, one beside it.
inline constexpr std::size_t kReplicationSnapshotBytes = 2U * kReplicationLogMaxBytes + 1024U;

// One change of the table namespace. An empty `from` creates a table and an
// empty `to` drops one. Equal epochs rename a table. Equal names replace it
// with another epoch. All changes of an entry take effect together, so two
// renames can exchange names.
struct TableNameChange {
    std::string from{};
    StoreId from_epoch{};
    std::string to{};
    StoreId to_epoch{};
    friend bool operator==(const TableNameChange&, const TableNameChange&) = default;
};

// A prepared table change names the complete successor tree. The digest of
// the preceding tree prevents splicing the change onto another cut.
struct ManagedTableChange {
    crypto::Sha256Digest before{};
    ReplicationTree tree{};
    std::uint64_t version_floor = 0U;
    std::vector<TableNameChange> names{};
};

[[nodiscard]] TableNamespace ReadTableNamespace(const std::filesystem::path& tables);
void ApplyTableNames(TableNamespace& tables, std::span<const TableNameChange> changes);

// Stage the `after` tree in the member at `root` and describe its difference
// from `before`. The version floor covers every table that gives up its name.
// `catalog` is the encoded catalog entry which commits with the tables.
[[nodiscard]] std::vector<std::uint8_t> PrepareManagedTableEntry(const std::filesystem::path& root,
    const std::filesystem::path& before, const std::filesystem::path& after, std::uint64_t version_floor,
    std::span<const std::uint8_t> catalog);
[[nodiscard]] std::vector<std::uint8_t> EncodeManagedTableEntry(const ManagedTableChange& change,
    std::span<const std::uint8_t> catalog);
[[nodiscard]] std::optional<ManagedTableChange> DecodeManagedTables(const DirectoryLogEntry& entry,
    std::span<const std::uint8_t>& catalog);

// What a directory with synchronous writes keeps besides its tables, users and
// catalog: the last transaction ID, the results of commits with a request ID,
// the applied migrations and its feature bits.
struct RetainedCommits {
    std::uint64_t last_txn = 0U;
    // Oldest first, as in the request ID inventory.
    std::vector<std::vector<std::uint8_t>> requests{};
    // The bytes of chunkdb.migrations, or none without that file.
    std::vector<std::uint8_t> ledger{};
    // Incompatible bits of the directory manifest.
    std::uint32_t features = 0U;
};
// Reads the last two of them from the directory at `root`.
void ReadDirectoryRecords(const std::filesystem::path& root, RetainedCommits* commits);

struct ReceivedSnapshot {
    DirectoryLogSnapshot boundary{};
    ReplicationTree tree{};
    std::uint64_t version_floor = 0U;
    TableNamespace tables{};
    // Present only when the boundary is an election record, which names both
    // files by digest. Other boundary entries carry their after-images.
    std::vector<std::uint8_t> users{};
    std::vector<std::uint8_t> catalog{};
    // Present only for a boundary that covers writes.
    std::optional<RetainedCommits> commits{};
};

// The caller holds publication admission for the cut that `boundary` ends.
[[nodiscard]] std::vector<std::uint8_t> EncodeReplicationSnapshot(const std::filesystem::path& root,
    const ReplicationMembership& membership, const DirectoryLogSnapshot& boundary,
    const ReplicationInventoryTables& tables);
// The same for a private copy of the tables, whose names are `names`, of a
// directory with synchronous writes at a boundary that covers them. The caller
// read `users`, the bytes of chunkdb.users, at that boundary, because the live
// file goes on with the log.
[[nodiscard]] std::vector<std::uint8_t> EncodeReplicationSnapshot(const std::filesystem::path& root,
    const ReplicationMembership& membership, const DirectoryLogSnapshot& boundary,
    const ReplicationInventoryTables& tables, const TableNamespace& names, std::span<const std::uint8_t> users,
    const RetainedCommits* commits);
[[nodiscard]] ReceivedSnapshot DecodeReplicationSnapshot(const std::vector<std::uint8_t>& bytes,
    const ReplicationMembership& membership, DirectoryLogPosition expected);

// One receiver stages at a time. Managed stores are read-only, so staging can
// run while they serve. Checks the staged tree against the names it must
// hold and against the tables it replaces. With `synchronous` the live tables
// still change, and the log proves that the cut is newer than they are.
void CheckStagedTables(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationTree& tree, const TableNamespace& expected, std::uint64_t version_floor, bool synchronous = false);

struct ReplicationCut {
    ReplicationTree tree{};
    std::uint64_t version_floor = 0U;
    std::span<const std::uint8_t> users{};
    std::span<const std::uint8_t> catalog{};
    // For a cut that covers writes.
    const RetainedCommits* commits = nullptr;
};
// The caller has exclusive publication admission and closed table stores. An
// install that has passed the guard rename must finish before opening stores.
void PublishReplicationCut(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, const DirectoryLogSnapshot* received, const ReplicationCut& cut);
// Switch only the log and its applied proof to a base from the elected
// leader. The catalog and tables must already match the base entry.
void PublishElectionBase(const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, const DirectoryLogSnapshot& base);
void RecoverReplicationInstall(const std::filesystem::path& root, const DataDirManifest& manifest);
void VerifyReplicationInstall(const std::filesystem::path& root, const DataDirManifest& manifest);

}  // namespace chunkdb
