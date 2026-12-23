#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"

namespace chunkdb {

using ElectionClock = std::chrono::steady_clock;
inline constexpr std::chrono::milliseconds kReplicationHeartbeat{200};
// One request carries entries up to this many bytes, or a single larger one.
inline constexpr std::size_t kReplicationAppendBytes = 1024U * 1024U;
// Entries that a member holds and has not applied. Beyond this it takes no
// more, so a slow member holds up the quorum instead of filling its memory.
inline constexpr std::size_t kReplicationBacklogBytes = 64U * 1024U * 1024U;
inline constexpr std::size_t kReplicationBacklogEntries = 4096U;

struct ReplicationElectionOptions {
    std::function<ElectionClock::time_point()> now = ElectionClock::now;
    std::optional<std::uint64_t> seed{};
};

// A committed election record of the leader at the request's preceding
// position. It carries the voter configuration and the digests of the applied
// catalog. A receiver with another catalog needs the leader's directory. With
// synchronous writes every receiver does: the record then only states the
// configuration at that position, and the entry there can be a write.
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
    // Contiguous entries after `previous`. A member without synchronous
    // writes gets at most one.
    std::vector<DirectoryLogEntry> entries{};
    // Sent without entries to a peer whose log ends below the leader's base.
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

struct ElectionPeerStatus {
    std::string member{};
    std::uint64_t matched = 0;
    // Its log ends below this member's retained entries.
    bool needs_snapshot = false;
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
    bool synchronous = false;
    std::uint64_t durable = 0;
    // The end of the log that a restart need not apply again.
    std::uint64_t applied_durable = 0;
    // On the leader only.
    std::vector<ElectionPeerStatus> peers{};
};

// What the thread that applies committed writes has to act on.
struct ElectionProgress {
    std::uint64_t term = 0;
    bool leading = false;
    // False after a failed log write: this member takes no further part.
    bool enabled = false;
    // Entries through here are committed and in the durable local log.
    std::uint64_t ready = 0;
    friend bool operator==(const ElectionProgress&, const ElectionProgress&) = default;
};

struct MembershipProposal {
    std::uint64_t term = 0;
    // The final entry, or the joint one where other entries can come between.
    std::uint64_t index = 0;
    bool joint = false;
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

    // Raises the version floor of the directory manifest, which also holds
    // the term and the vote. Durable on return.
    void RaiseVersionFloor(std::uint64_t floor);

    // Register the incarnation observed at the peer's configured TLS
    // endpoint. Clear it when the outbound control connection closes.
    void SetPeerInstance(std::string_view peer, std::string instance_id, bool synchronous = false);
    [[nodiscard]] std::optional<ElectionRequest> Request(std::string_view peer);
    [[nodiscard]] ElectionReply Receive(std::string_view peer, std::string_view instance_id,
        const ElectionRequest& request);
    void Observe(std::string_view peer, const ElectionRequest& request, const ElectionReply& reply);
    // A heartbeat on a second connection while an append is still on its way
    // to the peer, so that a large entry does not look like silence.
    [[nodiscard]] std::optional<ElectionRequest> Pulse(std::string_view peer);
    void ObservePulse(std::string_view peer, const ElectionRequest& request, const ElectionReply& reply);

    // The last committed record while this member leads and serves its term.
    [[nodiscard]] std::optional<DirectoryLogSnapshot> CommittedCut() const;
    [[nodiscard]] std::optional<ElectionDirectory> WantedDirectory() const;
    // The same for a leader with synchronous writes, at an entry of its term
    // that its tables have.
    [[nodiscard]] std::optional<DirectoryLogSnapshot> CutAt(DirectoryLogPosition position) const;
    // The prefix digest at a committed position that the log still reaches, on
    // any member and in any term: every later leader keeps such a prefix.
    // Nothing once this member is fenced.
    [[nodiscard]] std::optional<crypto::Sha256Digest> AppliedCut(DirectoryLogPosition position) const;
    // Replace the whole directory with a snapshot from `source`. Staging runs
    // without the lock. `admit` then takes exclusive publication admission,
    // which can wait for a long statement while peer messages go on. If the
    // snapshot is still valid, this member starts no election from there on,
    // `pause` stops the application of the log, and `begin` closes the table
    // stores. An error before `begin` changes nothing. A later one fences this
    // member.
    [[nodiscard]] std::shared_ptr<const ReplicationGenesis> InstallDirectory(const ElectionDirectory& source,
        ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage, const std::function<void()>& admit,
        const std::function<void()>& pause, const std::function<void()>& begin);
    // The stores of an installed directory are open. Until then this member
    // starts no election, whatever time their recovery takes.
    void FinishInstall();

    [[nodiscard]] std::string_view WriteFence(std::uint64_t session_term) const;
    [[nodiscard]] MembershipProposal Propose(std::uint64_t session_term, bool add, std::string_view member);
    // The caller can poll or wait for commitment and a current-term quorum
    // confirming the final cut. A lost term leaves a staged outcome unknown.
    [[nodiscard]] std::string_view Result(const MembershipProposal& proposal, bool wait);

    // Synchronous writes (docs/design/SYNCHRONOUS_WRITES.md). The mode is durable, so
    // it never changes while a directory is open.
    [[nodiscard]] bool synchronous() const noexcept;
    // Why an application write is refused now, or nothing.
    [[nodiscard]] std::string_view ApplicationFence(std::uint64_t session_term) const;
    // Puts one write entry at the end of the leader's log, or answers why
    // not. Staging does not wait for the disk or the network.
    [[nodiscard]] std::string_view StageWrite(std::uint64_t session_term, std::vector<std::uint8_t> payload,
        DirectoryLogPosition& position);
    // Writes and syncs every staged entry as one batch. False without work.
    // Throws when the log failed; this member is then fenced.
    bool SyncLog();
    void WaitForLogWork(std::stop_token stop);
    // Until the peer has something to receive, or the deadline.
    void WaitForPeerWork(std::string_view peer, ElectionClock::time_point deadline, std::stop_token stop);
    [[nodiscard]] ElectionProgress Progress() const;
    [[nodiscard]] ElectionProgress WaitForProgress(const ElectionProgress& seen,
        std::optional<ElectionClock::time_point> deadline, std::stop_token stop);
    [[nodiscard]] DirectoryLogEntry ReadyEntry(std::uint64_t index) const;
    // The tables are durable through `index`. Drops the oldest entries it
    // covers once the log holds more than `retain_bytes` of payload.
    void RecordApplied(std::uint64_t index, std::uint64_t retain_bytes,
        std::uint64_t hold = std::numeric_limits<std::uint64_t>::max());
    // The tables have this entry, durably or not.
    void NoteApplied(std::uint64_t index);
    // A member that cannot apply a committed entry leaves the group.
    void Fence() noexcept;

  private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace chunkdb
