#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <stdexcept>
#include <string_view>

#include "chunk_connection.hpp"
#include "replication_snapshot.hpp"

namespace chunkdb {

using ReplicationQuery = std::function<ChunkReplyMap(std::string_view)>;

// The leader with synchronous writes is still copying its directory.
class ReplicationCopyPending final : public std::runtime_error {
  public:
    ReplicationCopyPending() : std::runtime_error("the leader is still copying its directory") {}
};

// Receive the metadata of the leader's committed cut at or above `observed`.
[[nodiscard]] ReceivedSnapshot ReceiveReplicationSnapshot(const ReplicationMembership& membership,
    const ReplicationQuery& query, std::uint64_t term, std::uint64_t& observed);

// Fetch the missing pieces of a tree into private storage. A local file of a
// table with the same epoch replaces a fetch if its bytes match. Pieces stay
// staged after an error, so a later call continues from them.
void StageTreeFromPeer(const std::filesystem::path& root, const ReplicationQuery& query,
    const ReplicationTree& tree, const TableNamespace& names);

}  // namespace chunkdb
