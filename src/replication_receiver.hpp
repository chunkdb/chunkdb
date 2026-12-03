#pragma once

#include <cstdint>
#include <string>

#include "replication_directory_log.hpp"

namespace chunkdb {

struct ReplicationCatchUpOptions {
    std::string source{};
    std::uint64_t term = 0U;
    std::string password_file{};
    std::string ca_file{};
};

// Read a stable committed suffix from the explicitly selected roster member.
// The local cut is held under the exclusive startup locks throughout.
[[nodiscard]] std::vector<DirectoryLogEntry> FetchReplicationSuffix(const ReplicationCatchUpOptions& options,
    const ReplicationMembership& membership, const ReplicationDirectoryLog& log);

}  // namespace chunkdb
