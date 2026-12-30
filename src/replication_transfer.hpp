#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include "chunk_connection.hpp"
#include "replication_election.hpp"
#include "replication_snapshot.hpp"
#include "replication_tree.hpp"

namespace chunkdb {

using ReplicationQuery = std::function<ChunkReplyMap(std::string_view)>;

// The leader is still copying its directory.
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
    const ReplicationTree& tree, const TableNamespace& names, const ReplicationTreeReport& report = {});

// The fields of a receipt that say how far the copy of its sender is, and their number.
// A number that the sender does not know has no field.
std::size_t AppendCopyFields(std::string& reply, const ElectionCopy& copy);
// Nothing for a receipt without them: the sender takes no copy, or its program is older.
// Throws std::runtime_error for what no member sends.
[[nodiscard]] std::optional<ElectionCopy> ReadCopyFields(const ChunkReplyMap& reply);

}  // namespace chunkdb
