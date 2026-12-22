#pragma once

#include "chunk_connection.hpp"
#include "replication_snapshot.hpp"

namespace chunkdb {

using ReplicationQuery = std::function<ChunkReplyMap(std::string_view)>;

struct ReplicationTransfer {
    DirectoryLogPosition previous{};
    crypto::Sha256Digest prefix{};
    std::uint64_t term = 0U;
    std::optional<ReceivedSnapshot> snapshot{};
    std::vector<DirectoryLogEntry> entries{};
    ReplicationQuery confirm{};
    std::uint64_t observed = 0U;
};

// One bounded cut. The transport authenticates the selected voter. A newer
// commit can prove this cut even when the sender continues to append.
[[nodiscard]] ReplicationTransfer ReceiveReplicationTransfer(const ReplicationMembership& membership,
    const ReplicationDirectoryLog& log, std::uint64_t term, ReplicationQuery query);

// Staging and the last exchange with the peer finish before `admit` runs. It
// takes exclusive publication admission and closes the stores being replaced.
// Every change to the local cut follows it. Startup already has admission.
[[nodiscard]] std::shared_ptr<const ReplicationGenesis> ApplyReplicationTransfer(
    const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, ReplicationTransfer& transfer, const std::function<void()>& admit = {});

}  // namespace chunkdb
