#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"

namespace chunkdb {

using ElectionClock = std::chrono::steady_clock;
inline constexpr std::chrono::milliseconds kReplicationHeartbeat{200};

struct ReplicationElectionOptions {
    std::function<ElectionClock::time_point()> now = ElectionClock::now;
    std::optional<std::uint64_t> seed{};
};

// A committed election record of the leader at the request's preceding
// position. It carries the voter configuration and the digests of the applied
// catalog. A receiver with another catalog needs the leader's directory.
struct ElectionSnapshot {
    crypto::Sha256Digest preceding{};
    std::vector<std::uint8_t> payload{};
};

// The authenticated session supplies group, sender and destination. Requests
// are correlated by the caller on a single, ordered peer connection.
struct ElectionRequest {
    bool vote = false;
    std::uint64_t term = 0;
    DirectoryLogPosition previous{};
    crypto::Sha256Digest prefix{};
    std::uint64_t commit = 0;
    std::optional<DirectoryLogEntry> entry{};
    // Sent without an entry to a peer whose log ends below the leader's base.
    std::optional<ElectionSnapshot> snapshot{};
    // Local only. A delayed reply cannot refresh a newer probe's deadline.
    std::uint64_t sequence = 0;
    ElectionClock::time_point sent{};
};

// A member of the election whose catalog is older than the leader's asks for
// the complete directory of that leader, at `position` or above.
struct ElectionDirectory {
    std::string leader{};
    std::uint64_t term = 0;
    DirectoryLogPosition position{};
};

struct ElectionReply {
    std::uint64_t term = 0;
    bool accepted = false;
    std::uint64_t index = 0;
    crypto::Sha256Digest prefix{};
};

struct ElectionStatus {
    ReplicationTermVote state{};
    std::string_view role{};
    std::string leader{};
    DirectoryLogPosition last{};
    DirectoryLogPosition committed{};
    VoterConfiguration configuration{};
    bool enabled = false;
    bool serving = false;
    ElectionClock::time_point deadline{};
};

struct MembershipProposal {
    std::uint64_t term = 0;
    std::uint64_t index = 0;
    std::string_view refusal{};
};

// All durable and volatile election state is serialized here, under both
// lifetime directory locks. No network operation holds the election mutex.
class ReplicationElection {
  public:
    ReplicationElection(const std::filesystem::path& root, const DataDirManifest& manifest,
        const ReplicationElectionOptions* options);
    ~ReplicationElection();
    ReplicationElection(const ReplicationElection&) = delete;
    ReplicationElection& operator=(const ReplicationElection&) = delete;

    const std::string instance;
    [[nodiscard]] std::string CatalogCut() const;
    // Whether the two ends may differ in their catalog cut: one of them is
    // not a voter in this member's latest configuration.
    [[nodiscard]] bool MayHoldAnotherCatalog(std::string_view peer) const;
    [[nodiscard]] ElectionStatus Status() const;
    void Tick();

    // Register the incarnation observed at the peer's configured TLS
    // endpoint. Clear it when the outbound control connection closes.
    void SetPeerInstance(std::string_view peer, std::string instance_id);
    [[nodiscard]] std::optional<ElectionRequest> Request(std::string_view peer);
    [[nodiscard]] ElectionReply Receive(std::string_view peer, std::string_view instance_id,
        const ElectionRequest& request);
    void Observe(std::string_view peer, const ElectionRequest& request, const ElectionReply& reply);

    // The last committed record while this member leads and serves its term.
    [[nodiscard]] std::optional<DirectoryLogSnapshot> CommittedCut() const;
    [[nodiscard]] std::optional<ElectionDirectory> WantedDirectory() const;
    // Replace the whole directory with a snapshot from `source`. Staging runs
    // without the lock. `admit` then takes exclusive publication admission,
    // and `begin` closes the table stores once the snapshot is still valid. An
    // error before `begin` changes nothing. A later one fences this member.
    [[nodiscard]] std::shared_ptr<const ReplicationGenesis> InstallDirectory(const ElectionDirectory& source,
        ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage, const std::function<void()>& admit,
        const std::function<void()>& begin);

    [[nodiscard]] std::string_view WriteFence(std::uint64_t session_term) const;
    [[nodiscard]] MembershipProposal Propose(std::uint64_t session_term, bool add, std::string_view member);
    // The caller can poll or wait for commitment and a current-term quorum
    // confirming the final cut. A lost term leaves a staged outcome unknown.
    [[nodiscard]] std::string_view Result(const MembershipProposal& proposal, bool wait);

  private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace chunkdb
