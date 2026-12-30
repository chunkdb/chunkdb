#pragma once

#include <array>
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

#include "replication_directory_log.hpp"
#include "replication_members.hpp"
#include "replication_tree.hpp"

namespace chunkdb {

struct RangeRecords;
struct ReceivedSnapshot;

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

// The authenticated session supplies group, sender and destination. Requests
// are correlated by the caller on a single, ordered peer connection.
struct ElectionRequest {
    bool vote = false;
    std::uint64_t term = 0;
    DirectoryLogPosition previous{};
    crypto::Sha256Digest prefix{};
    std::uint64_t commit = 0;
    // Contiguous entries after `previous`.
    std::vector<DirectoryLogEntry> entries{};
    // Sent without entries to a peer whose log ends below the leader's base, which
    // then needs the leader's directory: an election record that states the members
    // at `previous`. The entry there can be a write.
    std::optional<std::vector<std::uint8_t>> snapshot{};
    // Local only. A delayed reply cannot refresh a newer probe's deadline.
    std::uint64_t sequence = 0;
    ElectionClock::time_point sent{};
    // Local only. The last round of reads that began before this request.
    std::uint64_t reads = 0;
    // The leader, whose log ends at `previous` and is committed through there, asks
    // the receiver to campaign at once.
    bool transfer = false;
};

// A member of the election whose catalog is older than the leader's asks for
// the complete directory of that leader, at `position` or above.
struct ElectionDirectory {
    MemberIdentity leader{};
    std::uint64_t term = 0;
    DirectoryLogPosition position{};
};

// The longest wait for the answer to a question to lead. Its receiver stores a new
// term and its own vote first. Then the connection ends.
inline constexpr std::chrono::milliseconds kReplicationAnswerTime = 10 * kReplicationHeartbeat;

// How far a member is with its copy of the leader's directory.
struct ElectionCopy {
    // `waiting`: it needs a copy and no try is running. `preparing`: the leader makes
    // the private copy that it will serve. `copying`: the tables arrive. `installing`:
    // all of them are here, and the member checks them and switches to them.
    std::string state{"waiting"};
    // Of the present try, or of the last one while it waits.
    std::uint64_t bytes = 0;
    std::uint64_t files = 0;
    // Nothing until the leader has said it.
    std::optional<std::uint64_t> total_bytes{};
    std::optional<std::uint64_t> total_files{};
    // Tries that failed since the member began to need this copy.
    std::uint64_t failed_tries = 0;
    // Since a try last had more of the tables than every one before it, or since the end
    // of the preparation if that was later.
    std::chrono::milliseconds idle{0};
};

struct ElectionReply {
    std::uint64_t term = 0;
    bool accepted = false;
    std::uint64_t index = 0;
    crypto::Sha256Digest prefix{};
    // The last entry that the tables of the receiver have. Of an append only.
    std::uint64_t applied = 0;
    // Of an append only, and only while the receiver needs a copy.
    std::optional<ElectionCopy> copy{};
};

// What the program of a member can store, as its greeting says.
struct MemberVersions {
    // kReplicationEntryVersion of that program, 0 while unknown.
    std::uint64_t entry_version = 0;
    // The incompatible feature bits that it can open.
    std::uint64_t known_features = 0;
};

struct ElectionPeerStatus {
    std::string member{};
    MemberIdentity identity{};
    // This member has a session at the endpoint of the peer.
    bool connected = false;
    std::uint64_t matched = 0;
    std::uint64_t applied = 0;
    // Its log ends below this member's retained entries.
    bool needs_snapshot = false;
    // What it said last. A new leader forgets that of a member that is away, because it
    // can come back with another program.
    MemberVersions versions{};
    // What it said last, with the time since then in `idle`. Nothing if it takes no copy
    // or has not said so to this leader.
    std::optional<ElectionCopy> copy{};
};

// A change of the members that is not complete.
struct ElectionChange {
    // `join` for a server that becomes a learner, otherwise the statement that makes
    // such a change: `add`, `remove` or `replace`.
    std::string_view kind{};
    // `proposed`: the first entry is not committed. `joint`: it is, and the final one is
    // not. `waiting`: a learner has the promise of the vote of `member` and catches up.
    std::string_view state{};
    // Whom the change is about. Of a replacement, whoever loses the vote.
    std::string member{};
    MemberIdentity identity{};
    // Of a replacement only: whoever gets the vote.
    std::string successor{};
    MemberIdentity successor_identity{};
    // The configuration before the first entry of the change. Nothing if the log does
    // not reach back that far.
    std::optional<std::uint64_t> from{};
};

// Every value of ElectionStatus::role. The metrics have a sample for each.
inline constexpr std::array<std::string_view, 7U> kElectionRoles{
    "follower", "candidate", "leader", "learner", "joining", "removed", "fenced"};

struct ElectionStatus {
    ReplicationTermVote state{};
    // Name of the member that got the vote, or its identity in hex if it left.
    std::string voted_for{};
    std::string_view role{};
    // The leader, or the member that this one handed the leadership to, until it is
    // known who won.
    std::string leader{};
    std::string leader_endpoint{};
    DirectoryLogPosition last{};
    DirectoryLogPosition committed{};
    // The members at the committed position.
    std::shared_ptr<const GroupMembers> members{};
    bool enabled = false;
    // This member leads with a quorum now, as WriteFence says.
    bool serving = false;
    ElectionClock::time_point deadline{};
    // Both are 0 while `enabled` is false: the log can have failed.
    std::uint64_t durable = 0;
    // The end of the log that a restart need not apply again.
    std::uint64_t applied_durable = 0;
    // On the leader only, in name order.
    std::vector<ElectionPeerStatus> peers{};
    // Servers that asked to join under the name of a member that keeps it. On the
    // leader only.
    std::vector<MemberRecord> joining{};
    // How many more voters can fail now without a stop of the writes. On the
    // leader only.
    std::optional<std::uint64_t> failures_tolerated{};
    // In the order of the log, and those that wait last. On the leader only.
    std::vector<ElectionChange> changes{};
    // What a program has to know to read the log and the directory of this member, with
    // the entries that are not committed. The entry version counts every entry that the
    // log had since the start of this member.
    MemberVersions needed{};
    // How often this member learned of a leader in another term than that of
    // the leader before, since its start.
    std::uint64_t leader_changes = 0;
    // This member needs a copy of the leader's directory.
    bool wants_directory = false;
    // How far that copy is, until the member has switched to it.
    std::optional<ElectionCopy> copy{};
};

struct ElectionPeer {
    MemberRecord record{};
    // The version that began with it. A member that left and came back, or that
    // has another endpoint now, needs a new connection.
    std::uint64_t since = 0;
};

// The other members that this one has to reach.
struct ElectionPeers {
    std::uint64_t version = 0;
    std::vector<ElectionPeer> members{};
};

// What the thread that applies committed writes has to act on.
struct ElectionProgress {
    std::uint64_t term = 0;
    bool leading = false;
    // False after a failed log write: this member takes no further part.
    bool enabled = false;
    // Entries through here are committed and in the durable local log.
    std::uint64_t ready = 0;
    // A quorum answered requests of this leader that it sent after this round
    // of reads began (RequestRead).
    std::uint64_t reads = 0;
    // The group took this member out.
    bool removed = false;
    friend bool operator==(const ElectionProgress&, const ElectionProgress&) = default;
};

// A leader that has to know that it still leads, for a read of the latest state
// (docs/design/READ_POSITIONS.md) or for a statement that found nothing to do.
struct ElectionRead {
    std::uint64_t term = 0;
    std::uint64_t round = 0;
    std::string_view refusal{};
};

// Whom a leader waits for before it decides what the members have to prepare.
struct ElectionFollowers {
    // Of this leader, 0 if this member does not lead.
    std::uint64_t term = 0;
    MemberIdentity leader{};
    // The latest configuration.
    std::shared_ptr<const GroupMembers> members{};
    // The members besides the leader, with or without a vote, that are
    // connected and close to its log. Whoever leaves this list is not waited for.
    std::vector<MemberIdentity> following{};
};

// Whom a leader chose to take its place, or why nobody can.
struct ElectionSuccessor {
    MemberIdentity identity{};
    std::string member{};
    std::string endpoint{};
    // How many other members can be tried after it.
    std::size_t others = 0;
    // The caller named this leader itself. No handover began.
    bool self = false;
    std::string_view refusal{};
};

// How far a handover has come, as the member that was the leader sees it.
struct ElectionHandover {
    enum class State {
        // This member still leads in its term, and the successor has not answered.
        kWaiting,
        // The same, and the successor said no.
        kRefused,
        // The same, and the connection to the successor ended after the question. Or it
        // does not follow closely any more and was not asked yet.
        kSilent,
        // This member leads no more. No entry of a later leader is committed here.
        kOpen,
        // Another member leads: the start of its term is committed here.
        kMoved,
        // This member was elected again.
        kKept
    };
    State state = State::kWaiting;
    // The successor may have got the question.
    bool asked = false;
    // Of the leader after the move.
    std::string leader{};
    std::string leader_endpoint{};
    std::uint64_t term = 0;
};

// What the group answers to a server that asks to join.
struct ElectionJoin {
    enum class State {
        // Never as it asks now. `refusal` says why.
        kRefused,
        // Ask again later, or ask the leader that is named.
        kNoLeader,
        kRedirect,
        // The entry that admits it is not committed yet, or another change is on
        // its way.
        kPending,
        // A member has its name and keeps it.
        kWaiting,
        // It is a learner since the entry `admitted`.
        kAdmitted
    };
    State state = State::kNoLeader;
    std::string_view refusal{};
    std::string leader{};
    std::string leader_endpoint{};
    std::uint64_t admitted = 0;
};

// A change of the voters or learners that an administrator asks for.
struct MembershipChange {
    enum class Kind { kAdd, kRemove, kReplace };
    Kind kind = Kind::kAdd;
    std::string member{};
    // Of a replacement: the learner that takes the vote. Without it the server
    // that waits under the name of the lost member does.
    std::optional<std::string> successor{};
    // The committed configuration for which the change was decided.
    std::optional<std::uint64_t> configuration{};
};

struct MembershipProposal {
    std::uint64_t term = 0;
    // The entry that was staged. Other entries can come between a joint one and
    // its final one.
    std::uint64_t index = 0;
    bool joint = false;
    std::string_view refusal{};
};

// All durable and volatile election state is serialized here, under both
// lifetime directory locks. No network operation holds the election mutex.
class ReplicationElection {
  public:
    ReplicationElection(const std::filesystem::path& root, const DataDirManifest& manifest,
        const ReplicationElectionOptions& options);
    ~ReplicationElection();
    ReplicationElection(const ReplicationElection&) = delete;
    ReplicationElection& operator=(const ReplicationElection&) = delete;

    const std::string instance;
    // The record of a member in the latest or in the committed configuration,
    // or the one it introduced itself with.
    [[nodiscard]] std::optional<MemberRecord> Member(const MemberIdentity& identity) const;
    // The record that this member shows to the others.
    [[nodiscard]] MemberRecord Self() const;
    // A member that proved the peer secret names itself. The log here can lag
    // behind the one that admitted it, although that member may already lead or
    // need a vote. It is then a peer until its admission commits here: this
    // member connects to it, may vote for it and takes its entries. It counts in
    // no quorum, and this member asks it for nothing. The answer is kRemoved if
    // both configurations lack it although its admission is committed here: the
    // group took it out. One that claims to be a founder and is none gets
    // kMismatch while nothing is committed.
    enum class Introduction { kMember, kMismatch, kRemoved, kFull };
    [[nodiscard]] Introduction Introduce(const MemberRecord& member);
    // Another member said so of this one, which then starts no election any
    // more. Whether that is news.
    bool NoteRemoved();
    // A server that proved the peer secret asks for a place as a learner, which
    // later wants a vote or not. The leader puts it into the log and answers at
    // once. The server asks again with the same identity until the entry is
    // committed, also another leader, and never gets a second one. It takes the
    // name of a learner that has been away for an election timeout, so that a
    // server with a new disk comes back by itself. A name with a vote stays: only
    // an operator knows whether that member is lost. An identity that was taken out
    // before its server heard of the admission gets a new entry. Such a server has
    // nothing of the group yet, so it cannot have voted. Every later one is a
    // member that shows its admitted index, and Introduce tells it.
    [[nodiscard]] ElectionJoin Join(const MemberRecord& request, bool wants_vote, const MemberVersions& versions,
        const MemberVersions& needed);
    // Every member of both configurations but this one, and those that
    // introduced themselves. The second call waits until they differ from a
    // version that the caller has seen.
    [[nodiscard]] ElectionPeers Peers() const;
    [[nodiscard]] ElectionPeers WaitForPeers(std::uint64_t seen, std::stop_token stop);
    [[nodiscard]] ElectionStatus Status() const;
    // Starts and ends elections. A leader also gives votes to the learners that
    // want one and have caught up.
    void Tick();

    // Raises the version floor of the directory manifest, which also holds
    // the term and the vote. Durable on return.
    void RaiseVersionFloor(std::uint64_t floor);
    // Sets incompatible feature bits in the same file, durably. An entry of the
    // log enabled them, and the tables have theirs.
    void EnableFeatures(std::uint32_t features);

    // Register the incarnation observed at the peer's configured TLS
    // endpoint. Clear it when the outbound control connection closes. A peer
    // that left the group has no part in any of these calls.
    void SetPeerInstance(const MemberIdentity& peer, std::string instance_id, MemberVersions versions = {});
    // Whether every other voter has said in this term that it can store such
    // entries. A majority is not enough: a voter that refuses one stays out
    // until its upgrade, and the next failure then stops the writes. A learner
    // counts only if it has said that it cannot. The caller knows its own
    // version. The second call names those that stand in the way.
    [[nodiscard]] bool EveryVoterKnows(const MemberVersions& needed) const;
    [[nodiscard]] std::vector<std::string> MembersWithout(const MemberVersions& needed) const;
    [[nodiscard]] ElectionFollowers Followers() const;
    // Whether `leader`, in this run of its server, leads this member in `term`.
    [[nodiscard]] bool FollowsLeader(const MemberIdentity& leader, std::string_view instance_id,
        std::uint64_t term) const;
    // While this member scans a table for a change from the log, it lets others
    // campaign first: as a leader it could take no write before the scan ends.
    void DelayCampaign(bool delay);
    // This server is about to stop. It starts no election any more and takes no
    // leadership that is offered to it, but it still votes, and a leader goes on.
    void StopCampaigning();

    // Who could take the place of this leader: the voter `name`, or the one with the
    // most of the log and of the tables that is not in `tried`. It has to be connected
    // and close behind in both. The members must not be changing. Only a leader that
    // `leaves` with that change hands over in the middle of it, to a voter that stays.
    // Members whose tables have the entry `settled` come first. A voter that is to be
    // replaced comes later, and a leader that is to be replaced itself does not choose
    // one, because the two would pass the leadership to each other.
    [[nodiscard]] ElectionSuccessor ChooseSuccessor(std::uint64_t session_term, const std::optional<std::string>& name,
        const std::vector<MemberIdentity>& tried, bool leaves, std::uint64_t settled = 0) const;
    // The same, and begins a handover to it. The members do not change until
    // EndHandover. One handover at a time, and the caller sees to that.
    [[nodiscard]] ElectionSuccessor BeginHandover(std::uint64_t session_term, const std::optional<std::string>& name,
        const std::vector<MemberIdentity>& tried, bool leaves, std::uint64_t settled = 0);
    // Until the tables of the successor have this entry and no change of a table runs
    // there before it. False if that did not happen in time, or it does not follow or
    // this member does not lead any more.
    [[nodiscard]] bool AwaitSuccessor(std::uint64_t applied, ElectionClock::time_point deadline, std::stop_token stop);
    // The caller stages nothing any more. The successor is asked to campaign as soon
    // as it has the end of the log. Terms and votes alone decide what comes of it.
    void AskSuccessor();
    // Waits until the state is another one than `seen`.
    [[nodiscard]] ElectionHandover AwaitHandover(ElectionHandover::State seen, ElectionClock::time_point deadline,
        std::stop_token stop);
    // Asks the successor no more. False, and nothing changed, if it may have been asked.
    [[nodiscard]] bool CancelHandover();
    void EndHandover();
    // This leader loses its vote with a change of the members that others are ready
    // for. For a while it lets another voter lead first, so that no write ends with an
    // unknown outcome. Then the change goes on without that.
    [[nodiscard]] bool WantsSuccessor() const;
    [[nodiscard]] std::optional<ElectionRequest> Request(const MemberIdentity& peer);
    [[nodiscard]] ElectionReply Receive(const MemberIdentity& peer, std::string_view instance_id,
        const ElectionRequest& request);
    void Observe(const MemberIdentity& peer, const ElectionRequest& request, const ElectionReply& reply);
    // A heartbeat on a second connection while an append is still on its way
    // to the peer, so that a large entry does not look like silence.
    [[nodiscard]] std::optional<ElectionRequest> Pulse(const MemberIdentity& peer);
    void ObservePulse(const MemberIdentity& peer, const ElectionRequest& request, const ElectionReply& reply);

    [[nodiscard]] std::optional<ElectionDirectory> WantedDirectory() const;
    // The first commit index of a leader through which this member knew the whole log
    // since its start, or nothing. That leader had committed an entry of its own term,
    // so nothing that a group acknowledged before is above it.
    [[nodiscard]] std::optional<std::uint64_t> CatchUpTarget();
    // What the thread that takes a copy tells about it: the leader still makes its own
    // one, a try failed, or a part of the tables is here. The rest is known from
    // InstallDirectory and FinishInstall.
    void NoteCopyPreparing();
    void NoteCopyFailed();
    void NoteCopied(const ReplicationTreeProgress& progress);
    // The members and the prefix digest at an entry of its term that the tables of
    // this leader have. Nothing if it does not lead any more.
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
    void InstallDirectory(const ElectionDirectory& source, const ReceivedSnapshot& snapshot,
        const ReplicationTreeStager& stage, const std::function<void()>& admit, const std::function<void()>& pause,
        const std::function<void()>& begin);
    // The stores of an installed directory are open. Until then this member
    // starts no election, whatever time their recovery takes.
    void FinishInstall();

    // Why a write or a change of the members is refused now, or nothing.
    [[nodiscard]] std::string_view WriteFence(std::uint64_t session_term) const;
    // Stages one change of the members, or answers why not. A vote moves through a
    // joint entry. A learner that leaves, or a server that is admitted to replace a
    // lost voter, needs one entry that changes no majority. The new member gets
    // the vote later like every learner that wants one.
    [[nodiscard]] MembershipProposal Propose(std::uint64_t session_term, const MembershipChange& change);
    [[nodiscard]] MembershipProposal Propose(std::uint64_t session_term, bool add, std::string_view member) {
        MembershipChange change;
        change.kind = add ? MembershipChange::Kind::kAdd : MembershipChange::Kind::kRemove;
        change.member = member;
        return Propose(session_term, change);
    }
    // The caller can poll or wait for commitment and a current-term quorum
    // confirming the final cut. A lost term leaves a staged outcome unknown.
    [[nodiscard]] std::string_view Result(const MembershipProposal& proposal, bool wait);

    // Writes to the tables (docs/design/SYNCHRONOUS_WRITES.md).
    // Puts one write entry at the end of the leader's log, or answers why
    // not. Staging does not wait for the disk or the network. An entry that
    // enables features or needs a later entry version than the first gets
    // member_feature while EveryVoterKnows is false for them. `ranges` are the range
    // records that the leader made an entry from, so that it need not apply the entry
    // to get them.
    [[nodiscard]] std::string_view StageWrite(std::uint64_t session_term, std::vector<std::uint8_t> payload,
        DirectoryLogPosition& position, std::shared_ptr<const RangeRecords> ranges = {});
    // Writes and syncs every staged entry as one batch. False without work.
    // Throws when the log failed; this member is then fenced.
    bool SyncLog();
    void WaitForLogWork(std::stop_token stop);
    // Until the peer has something to receive, or the deadline.
    void WaitForPeerWork(const MemberIdentity& peer, ElectionClock::time_point deadline, std::stop_token stop);
    [[nodiscard]] ElectionProgress Progress() const;
    [[nodiscard]] ElectionProgress WaitForProgress(const ElectionProgress& seen,
        std::optional<ElectionClock::time_point> deadline, std::stop_token stop);
    [[nodiscard]] DirectoryLogEntry ReadyEntry(std::uint64_t index) const;
    // Begins a round that a quorum has to answer in this term, or answers why
    // this member does not lead. Progress reports the answer.
    [[nodiscard]] ElectionRead RequestRead();
    // The commit index of the serving leader in this term. It covers everything
    // that any leader acknowledged before a round that Progress now reports.
    [[nodiscard]] std::optional<std::uint64_t> ReadIndex(std::uint64_t term) const;
    // The tables are durable through `index`. Drops the oldest entries it
    // covers once the log holds more than `retain_bytes` of payload.
    void RecordApplied(std::uint64_t index, std::uint64_t retain_bytes,
        std::uint64_t hold = std::numeric_limits<std::uint64_t>::max());
    // The applying thread has passed this entry. The tables have everything through
    // `complete`, durably or not, which is less while a change of a table runs.
    void NoteApplied(std::uint64_t index, std::uint64_t complete);
    // A member that cannot apply a committed entry leaves the group.
    void Fence() noexcept;

  private:
    // Receive without the report of a copy.
    [[nodiscard]] ElectionReply Answer(const MemberIdentity& peer, std::string_view instance_id,
        const ElectionRequest& request);

    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace chunkdb
