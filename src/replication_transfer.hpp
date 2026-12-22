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
    // The same authenticated source, for table pieces and the last check.
    // Without it a table payload must already be staged.
    ReplicationQuery confirm{};
    std::uint64_t observed = 0U;
};

// One bounded cut. The transport authenticates the selected voter. A newer
// commit can prove this cut even when the sender continues to append.
[[nodiscard]] ReplicationTransfer ReceiveReplicationTransfer(const ReplicationMembership& membership,
    const ReplicationDirectoryLog& log, std::uint64_t term, ReplicationQuery query);

// The leader with synchronous writes is still copying its directory.
class ReplicationCopyPending final : public std::runtime_error {
  public:
    ReplicationCopyPending() : std::runtime_error("the leader is still copying its directory") {}
};

// Receive the metadata of the source's committed cut at or above `observed`.
[[nodiscard]] ReceivedSnapshot ReceiveReplicationSnapshot(const ReplicationMembership& membership,
    const ReplicationQuery& query, std::uint64_t term, std::uint64_t& observed);

// The source no longer serves the requested tree. Its log names the next one.
class ReplacedReplicationTree final : public std::runtime_error {
  public:
    ReplacedReplicationTree() : std::runtime_error("the source replaced its tables during the transfer") {}
};

// Fetch the missing pieces of a tree into private storage. A local file of a
// table with the same epoch replaces a fetch if its bytes match. Pieces stay
// staged after an error, so a later call continues from them.
void StageTreeFromPeer(const std::filesystem::path& root, const ReplicationQuery& query,
    const ReplicationTree& tree, const TableNamespace& names,
    const std::function<void(const ChunkReplyMap&)>& authority = {});

// Staging and the last exchange with the peer finish before `admit` runs. It
// takes exclusive publication admission and closes the stores being replaced.
// Every change to the local cut follows it. Startup already has admission.
[[nodiscard]] std::shared_ptr<const ReplicationGenesis> ApplyReplicationTransfer(
    const std::filesystem::path& root, const DataDirManifest& manifest,
    ReplicationDirectoryLog& log, ReplicationTransfer& transfer, const std::function<void()>& admit = {});

}  // namespace chunkdb
