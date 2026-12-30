#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "chunk_connection.hpp"
#include "chunkdb/chunk_store.hpp"
#include "replication_receiver.hpp"
#include "replication_transfer.hpp"

namespace chunkdb {

class TableCatalog;

// The connection to the leader of another group of the cluster (docs/protocol/cluster.md,
// Between groups). It stays open between two questions. When it ends, the next question
// looks for the leader again, and after a search without one the next search waits for a
// pause that grows. One thread uses it.
class ClusterPeer {
  public:
    // For a connection with its login and the probe, and for each question.
    static constexpr std::chrono::milliseconds kAnswerTime{5000};

    // `group` is the only one that it talks to, whoever answers at an endpoint.
    ClusterPeer(StoreId group, ReplicationPeerCredentials credentials, std::chrono::milliseconds answer_time = kAnswerTime);
    ~ClusterPeer();
    ClusterPeer(const ClusterPeer&) = delete;
    ClusterPeer& operator=(const ClusterPeer&) = delete;

    // Asks the leader. `endpoints` are those of the group's record. The statement can
    // arrive twice, when the connection ends before the answer. Throws ServerReplyError
    // for a refusal, ChunkConnectionStopped for a stop and std::runtime_error if no leader
    // answers.
    [[nodiscard]] ChunkReplyMap Ask(const std::vector<std::string>& endpoints, const ReplicationStatement& statement,
        std::stop_token stop);
    // Where the last question went. Empty without a connection.
    [[nodiscard]] std::string Leader() const;

  private:
    // Complete in the source file alone, so nothing here may destroy one.
    struct Line;
    [[nodiscard]] ChunkReplyMap Query(const ReplicationStatement& statement, std::stop_token stop) const;
    void FindLeader(const std::vector<std::string>& endpoints, std::stop_token stop);

    const StoreId group_;
    const ReplicationPeerCredentials credentials_;
    const std::chrono::milliseconds answer_time_;
    std::unique_ptr<Line> line_;
};

// Keeps the record of the own group in step with its members, whenever this server leads
// the group. The caller stops the thread before it closes the catalog.
[[nodiscard]] std::jthread StartClusterWorker(TableCatalog& catalog);

}  // namespace chunkdb
