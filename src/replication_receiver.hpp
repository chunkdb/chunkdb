#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>

#include "replication_election.hpp"
#include "replication_transfer.hpp"

namespace chunkdb {

struct ReplicationCatchUpOptions {
    std::string source{};
    std::uint64_t term = 0U;
    std::string password_file{};
    std::string ca_file{};
    // Covers the connection and the log. Every table piece gets it anew.
    std::optional<std::chrono::milliseconds> timeout{};
};

// The returned transfer keeps the authenticated source for table pieces and
// the final confirmation. `membership` must outlive it.
[[nodiscard]] ReplicationTransfer FetchReplicationCut(const ReplicationCatchUpOptions& options,
    const ReplicationMembership& membership, const ReplicationDirectoryLog& log, std::stop_token stop = {});

// Installs a complete directory from the elected leader, with a stager that
// fetches its tables.
using ElectionDirectoryInstall = std::function<void(const ElectionDirectory&, ReceivedSnapshot&,
    const ReplicationTreeStager&)>;

// The caller owns the directory at `root` and stops all workers before closing
// it.
[[nodiscard]] std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationCatchUpOptions& credentials, const std::filesystem::path& root, ElectionDirectoryInstall install);

}  // namespace chunkdb
