#pragma once

#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "chunk_connection.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_peer_secret.hpp"
#include "replication_startup.hpp"
#include "replication_transfer.hpp"

namespace chunkdb {

// How this member logs in to the others and checks their certificates.
struct ReplicationPeerCredentials {
    std::shared_ptr<const PeerSecret> secret{};
    std::string ca_file{};
};

// Asks the other servers for one that has no group. It keeps the connection to
// each between two questions, because a server without a group can ask for days and
// every login is a line in the audit log of the other one. A server that refuses
// the login is asked again after a pause that grows. Safe for concurrent use.
class ReplicationPeerClient {
  public:
    explicit ReplicationPeerClient(ReplicationPeerCredentials credentials);
    ~ReplicationPeerClient();
    ReplicationPeerClient(const ReplicationPeerClient&) = delete;
    ReplicationPeerClient& operator=(const ReplicationPeerClient&) = delete;

    // Whether the server at `endpoint` is in a group or waits for one. What goes
    // wrong is in the answer, here and below.
    [[nodiscard]] ReplicationProbeAnswer Probe(const std::string& endpoint, std::stop_token stop);
    // Asks a member for a place in its group.
    [[nodiscard]] ReplicationJoinAnswer Join(const std::string& endpoint, const ReplicationJoinRequest& request,
        std::stop_token stop);

  private:
    // Complete in the source file alone, so nothing here may destroy one.
    struct Line;
    [[nodiscard]] Line& Open(const std::string& endpoint);
    [[nodiscard]] ChunkReplyMap Query(Line& line, const std::string& endpoint, const ReplicationStatement& statement,
        std::stop_token stop);

    const ReplicationPeerCredentials credentials_;
    std::mutex mutex_;
    std::map<std::string, std::unique_ptr<Line>> lines_;
};

// Installs a complete directory from the elected leader, with a stager that
// fetches its tables.
using ElectionDirectoryInstall = std::function<void(const ElectionDirectory&, ReceivedSnapshot&,
    const ReplicationTreeStager&)>;

// The caller owns the directory at `root` and stops all workers before closing
// it. A joined member that no member connects to asks at `peers`, and at the
// endpoint that admitted it, whether it still has its place.
[[nodiscard]] std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationPeerCredentials& credentials, const std::filesystem::path& root, ElectionDirectoryInstall install,
    std::vector<std::string> peers = {});

}  // namespace chunkdb
