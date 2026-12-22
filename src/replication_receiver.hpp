#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <thread>

#include "replication_directory_log.hpp"

namespace chunkdb {

struct ReplicationCatchUpOptions {
    std::string source{};
    std::uint64_t term = 0U;
    std::string password_file{};
    std::string ca_file{};
    std::optional<std::chrono::milliseconds> timeout{};
};

// Read a stable committed suffix from the explicitly selected roster member.
// The local cut is held under the exclusive startup locks throughout.
[[nodiscard]] std::vector<DirectoryLogEntry> FetchReplicationSuffix(const ReplicationCatchUpOptions& options,
    const ReplicationMembership& membership, const ReplicationDirectoryLog& log);

// The caller owns the directory and stops all workers before closing it.
[[nodiscard]] std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationCatchUpOptions& credentials);

}  // namespace chunkdb
