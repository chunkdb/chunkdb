#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string_view>
#include <vector>

#include "crypto.hpp"
#include "replication_tree.hpp"

namespace chunkdb {

struct DataDirManifest;
struct DirectoryLogEntry;
struct DirectoryLogPosition;
struct ReplicationMembership;
struct ReceivedSnapshot;
class ReplicationDirectoryLog;

inline constexpr std::string_view kReplicationApplyName = "chunkdb.replication.apply";

// The bytes of chunkdb.replication.apply for one entry of the directory log.
[[nodiscard]] std::vector<std::uint8_t> EncodeApplyDecision(const StoreId& directory, DirectoryLogPosition position,
    const crypto::Sha256Digest& payload);
// The file names the last change that began here: that entry is committed, every
// change before it is finished, and the earlier writes of its tables are
// durable. The index of that entry, or nothing if the applied position covers
// it. Throws std::runtime_error if the log does not hold the entry.
[[nodiscard]] std::optional<std::uint64_t> ReadChangeMarker(const std::filesystem::path& root, const StoreId& directory,
    const ReplicationDirectoryLog& log);

// Whether the payload is an election record (replication_members.hpp).
[[nodiscard]] bool IsElectionEntry(const DirectoryLogEntry& entry);
// Checks every entry of a log: the ones that change tables or users, and the
// members and the users from one election record to the next. Throws
// std::runtime_error. The digest that chunkdb.users has after the applied
// position. Nothing if the log does not tell it, or if a later entry changes the
// users and can have reached the file already.
[[nodiscard]] std::optional<crypto::Sha256Digest> CheckReplicatedHistory(const ReplicationMembership& membership,
    const ReplicationDirectoryLog& log);

// The two steps of a complete directory from the elected leader. Staging
// reads only the metadata files, so appends can continue. The install needs
// exclusive publication admission, closed table stores and the election's
// lock. The election compares the leader, the term and the members itself.
void StageElectionDirectory(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage);
// The directory first gets the features of the cut, also in `manifest`.
void InstallElectionDirectory(const std::filesystem::path& root, DataDirManifest& manifest,
    ReplicationDirectoryLog& log, const ReceivedSnapshot& snapshot);

}  // namespace chunkdb
