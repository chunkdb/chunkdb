#pragma once

#include <filesystem>
#include <functional>
#include <string>
#include <thread>
#include <vector>

#include "replication_election.hpp"
#include "replication_transfer.hpp"

namespace chunkdb {

// How this member logs in to the others and checks their certificates.
struct ReplicationPeerCredentials {
    std::string password_file{};
    std::string ca_file{};
};

// Installs a complete directory from the elected leader, with a stager that
// fetches its tables.
using ElectionDirectoryInstall = std::function<void(const ElectionDirectory&, ReceivedSnapshot&,
    const ReplicationTreeStager&)>;

// The caller owns the directory at `root` and stops all workers before closing
// it.
[[nodiscard]] std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationPeerCredentials& credentials, const std::filesystem::path& root, ElectionDirectoryInstall install);

}  // namespace chunkdb
