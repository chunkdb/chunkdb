#pragma once

#include <filesystem>
#include <functional>
#include <memory>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "replication_election.hpp"
#include "replication_peer_secret.hpp"
#include "replication_startup.hpp"
#include "replication_transfer.hpp"

namespace chunkdb {

// How this member logs in to the others and checks their certificates.
struct ReplicationPeerCredentials {
    std::shared_ptr<const PeerSecret> secret{};
    std::string ca_file{};
};

// Asks the server at `endpoint` whether it is in a group or waits for one. What
// goes wrong is in the answer.
[[nodiscard]] ReplicationProbeAnswer ProbeReplicationPeer(const std::string& endpoint,
    const ReplicationPeerCredentials& credentials, std::stop_token stop);

// Asks the member at `endpoint` for a place in its group. What goes wrong is in
// the answer.
[[nodiscard]] ReplicationJoinAnswer JoinReplicationGroup(const std::string& endpoint,
    const ReplicationJoinRequest& request, const ReplicationPeerCredentials& credentials, std::stop_token stop);

// Installs a complete directory from the elected leader, with a stager that
// fetches its tables.
using ElectionDirectoryInstall = std::function<void(const ElectionDirectory&, ReceivedSnapshot&,
    const ReplicationTreeStager&)>;

// The caller owns the directory at `root` and stops all workers before closing
// it.
[[nodiscard]] std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationPeerCredentials& credentials, const std::filesystem::path& root, ElectionDirectoryInstall install);

}  // namespace chunkdb
