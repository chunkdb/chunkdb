#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>

#include "replication_transfer.hpp"

namespace chunkdb {

struct ReplicationCatchUpOptions {
    std::string source{};
    std::uint64_t term = 0U;
    std::string password_file{};
    std::string ca_file{};
    std::optional<std::chrono::milliseconds> timeout{};
};

// The authenticated connection stays alive through snapshot confirmation.
[[nodiscard]] ReplicationTransfer FetchReplicationCut(const ReplicationCatchUpOptions& options,
    const ReplicationMembership& membership, const ReplicationDirectoryLog& log, std::stop_token stop = {});

// The caller owns the directory and stops all workers before closing it.
[[nodiscard]] std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationCatchUpOptions& credentials);

}  // namespace chunkdb
