#include "replication_election.hpp"

#include <algorithm>
#include <array>
#include <condition_variable>
#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <random>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "catalog_revision.hpp"
#include "checkpoint.hpp"
#include "chunkdb/logging.hpp"
#include "range_store.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_genesis.hpp"
#include "replication_snapshot.hpp"
#include "replication_write_entry.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "users.hpp"
#include "wait_test_hook.hpp"

namespace chunkdb {
namespace {

using Time = ElectionClock::time_point;
using Kind = MembersEntry::Kind;
using Members = std::shared_ptr<const GroupMembers>;

// The state of the log after one entry.
struct Boundary {
    DirectoryLogPosition position{};
    crypto::Sha256Digest prefix{};
    // Shared by all boundaries between two changes of the members.
    Members members{};
    // SHA-256 of the users file after every entry through this one, applied
    // here or not. An election record repeats it.
    crypto::Sha256Digest users{};
    // The feature bits that entries through this one set, applied here or not.
    // The directory manifest has those of every applied entry.
    std::uint32_t features = 0U;
    // The range records after every entry through this one, applied here or not.
    // Before the commit index only their digest is known, because the log is never
    // cut there. A member without the file has no records.
    FollowedRanges ranges{};
    // The highest EntryVersionOf through this one, since the start of this member.
    std::uint64_t entry_version = 1U;

    void Count(const DirectoryLogEntry& entry) {
        features |= FeaturesOf(entry);
        entry_version = std::max(entry_version, EntryVersionOf(entry));
    }
};

struct Peer {
    std::string endpoint{};
    std::uint64_t since = 0;
    std::string instance{};
    std::uint64_t sequence = 0;
    std::uint64_t probe = 0;
    std::uint64_t matched = 0;
    std::uint64_t confirmed = 0;
    // The commit index of the last request.
    std::uint64_t announced = 0;
    // The last entry that its tables have, as it reported.
    std::uint64_t applied = 0;
    MemberVersions versions{};
    // How far its copy is, as it said with its last receipt, and when that was.
    std::optional<ElectionCopy> copy{};
    Time copy_heard{};
    // The run of its server that said so, also after the connection has ended.
    std::string last_instance{};
    // It granted its vote in the running election.
    bool voted = false;
    // It answered in this round of heartbeats.
    bool contact = false;
    // It took only a part of the last append, or none.
    bool stalled = false;
    // An append is on its way since `sent`.
    bool in_flight = false;
    Time sent{};
    // It joined and still has no copy of the directory, so no entry helps it.
    bool empty = false;
    // When this member began to look for it, or last heard of it.
    Time heard{};
    // The last round of reads in a request to it, and in one that it answered.
    std::uint64_t reads_sent = 0;
    std::uint64_t reads_answered = 0;
    // On the leader, as its last tick saw it: since when the member has confirmed
    // positions without a break.
    std::optional<Time> steady{};
    // The log says that its vote waits for a voter that does not keep up.
    bool held = false;
    // It got no request yet in this election, or from this leader. The first one does
    // not wait for the next heartbeat.
    bool fresh = false;
};

// A leader that lets another voter take its place.
struct Handover {
    MemberIdentity target{};
    std::uint64_t term = 0;
    // The end of the log stays where it is, so the target can be asked.
    bool ready = false;
    bool asked = false;
    bool refused = false;
    // The connection ended after the question.
    bool silent = false;
};

// A server that waits for the name of a member.
struct Applicant {
    MemberRecord record{};
    MemberVersions versions{};
    // When it last asked.
    Time asked{};
};

// A learner this far behind the commit index counts as caught up when
// entries keep arriving.
constexpr std::uint64_t kLearnerLag = 1024U;

// The longest time that a voter waits for its leader.
constexpr auto kLongestSilence = 10 * kReplicationHeartbeat;

// How long a learner has to follow without a break before it gets its vote. A
// vote of a server that comes and goes would only make writes wait.
constexpr auto kVoteTrial = kLongestSilence;

// How long a learner waits for a second one if its vote alone would make the
// number of voters even. Servers that start together so become voters together.
constexpr auto kVotePairing = 150 * kReplicationHeartbeat;

// How much longer a voter waits that could not serve yet as a leader.
constexpr auto kCampaignDelay = 3 * kLongestSilence;

// How long a leader that loses its vote tries to hand over before it steps down with
// the change.
constexpr auto kLeavePatience = 5 * kLongestSilence;

// A server that has not repeated its request to join for so long is gone.
constexpr auto kJoinMemory = 50 * kReplicationHeartbeat;

enum class Role { kFollower, kCandidate, kLeader };

ReplicationDirectoryLog OpenLog(const std::filesystem::path& root, const DataDirManifest& manifest) {
    auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt);
    if (!log || log->committed() != log->applied())
        throw std::invalid_argument("elections require a fully replayed log");
    log->Confirm();
    return std::move(*log);
}

// The digest of the users file at the base of the log. A log that starts at
// its genesis names it in the first entry that has one, because the file can
// be further by now. Nothing if no entry names it.
std::optional<crypto::Sha256Digest> UsersAtBase(const ReplicationDirectoryLog& log) {
    const auto named = [](const DirectoryLogEntry& entry) -> std::optional<crypto::Sha256Digest> {
        if (IsElectionEntry(entry)) return DecodeMembersEntry(entry).users;
        const auto digests = UsersDigestsOf(entry);
        return digests ? std::optional(digests->before) : std::nullopt;
    };
    const auto& base = log.snapshot().entry;
    if (base.position.index != 0U)
        if (auto users = named(base)) return users;
    for (const auto& entry : log.entries())
        if (auto users = named(entry)) return users;
    return std::nullopt;
}

// The same for the range records, which only the entries name that change them.
std::optional<crypto::Sha256Digest> RangesAtBase(const ReplicationDirectoryLog& log) {
    for (const auto& entry : log.entries())
        if (const auto digests = RangesDigestsOf(entry)) return digests->before;
    return std::nullopt;
}

}  // namespace

struct ReplicationElection::State {
    mutable std::mutex mutex;
    std::condition_variable changed;
    // The thread that writes the log, the one that applies, and the peers'.
    std::condition_variable_any log_work;
    std::condition_variable_any apply_work;
    std::condition_variable_any peer_work;
    const std::filesystem::path root;
    DataDirManifest manifest;
    ReplicationDirectoryLog log;
    const ReplicationMembership membership;
    const MemberIdentity local;
    // Every member of the latest and of the committed configuration but this
    // one, and the introduced ones. A caller that waits keeps its peer, which
    // can leave meanwhile.
    std::map<MemberIdentity, std::shared_ptr<Peer>> peers{};
    // Members whose admission is not committed here, as they named themselves.
    // One stays even while the log names it, because a later entry that is not
    // committed either can take it out again.
    std::map<MemberIdentity, MemberRecord> introduced{};
    // On the leader: servers that wait for a name.
    std::map<MemberIdentity, Applicant> joining{};
    // Both configurations as SyncPeers last saw them, and how often the set of
    // peers has changed.
    std::array<Members, 2U> dialed{};
    std::uint64_t peers_version = 1U;
    // The first boundary is the snapshot (or genesis), followed by the
    // retained durable suffix, including uncommitted configuration changes.
    std::vector<Boundary> boundaries;
    std::uint64_t committed = 0;
    crypto::Sha256Digest catalog{};
    std::function<Time()> now;
    std::mt19937_64 random;
    Time deadline{};
    Time round_start{};
    Role role = Role::kFollower;
    // Zero while unknown.
    MemberIdentity leader{};
    // Whoever this member asked to lead in its place, until it is known who does.
    MemberIdentity successor{};
    std::optional<Handover> handover{};
    // Since when this leader could lose its vote, if another voter led instead.
    std::optional<Time> leaving{};
    // Who led when another member said that the group took this one out.
    MemberIdentity last_leader{};
    // The term of the last known leader, and how often it changed.
    std::uint64_t led_term = 0;
    std::uint64_t leader_changes = 0;
    // Another member said that the group took this one out.
    bool removed = false;
    // The committed configuration here says so.
    bool left = false;
    // See DelayCampaign.
    bool delayed = false;
    // See StopCampaigning.
    bool stopping = false;
    bool enabled = true;
    // One owner of the log file at a time. A batch is written without the
    // mutex, so that votes, receipts and new entries do not wait for a disk.
    bool log_busy = false;
    // Others that wait for the file. The next batch lets them go first, or
    // constant writes would keep it busy for good.
    std::size_t log_waiters = 0;
    std::uint64_t writing_through = 0;
    // The last entry that the applying thread has passed, and the last one that the
    // tables have, durably or not. A change of a table runs beside that thread.
    std::uint64_t consumed = 0;
    std::uint64_t complete = 0;
    // Rounds of reads that began, and through which a quorum answered. They
    // never start over, so an answer to an earlier term counts for no later
    // round.
    std::uint64_t reads_begun = 0;
    std::uint64_t reads_confirmed = 0;
    // The leader's last offer that appends alone cannot satisfy.
    std::optional<ElectionDirectory> wanted{};
    bool installing = false;
    // The copy that this member needs or takes, also from one leader to the next.
    ElectionCopy copy{};
    // When it last got further, or when it was first needed.
    Time copy_moved{};
    // The committed index at which it was needed, or nothing if none is. A member that
    // has committed more since then went on without that copy.
    std::optional<std::uint64_t> copy_needed_at{};
    // The most that any try had of each tree. Only more than that is movement, because
    // every try first finds what the ones before it left.
    struct CopyReach {
        std::uint64_t bytes = 0;
        std::uint64_t files = 0;
    };
    std::map<crypto::Sha256Digest, CopyReach> copy_reached{};
    crypto::Sha256Digest copy_tree{};
    // The leader has made its private copy for this member, and no try began since.
    bool copy_prepared = false;
    bool copy_running = false;
    // See CatchUpTarget.
    std::optional<std::uint64_t> catch_up_target{};

    State(const std::filesystem::path& directory, const DataDirManifest& admitted,
        const ReplicationElectionOptions& options)
        : root(directory), manifest(admitted), log(OpenLog(root, manifest)),
          membership(*manifest.replication_membership), local(membership.identity), committed(log.committed()),
          now(options.now), random(options.seed ? *options.seed : std::random_device{}()), consumed(log.applied()),
          complete(log.applied()) {
        const auto registry = ReadUsersFileImage(root);
        const auto revision = ReadCatalogRevision(root);
        // The first copy brings the users of a joined member.
        if ((!registry && !Joining()) || !revision || revision->in_progress)
            throw std::invalid_argument("elections require a settled catalog");
        catalog = crypto::Sha256Of(EncodeCatalogRevision(*revision));
        const auto& base = log.snapshot();
        Boundary first;
        first.position = base.entry.position;
        first.prefix = base.prefix;
        const auto stored = registry ? crypto::Sha256Of(*registry) : crypto::Sha256Digest{};
        first.users = UsersAtBase(log).value_or(stored);
        const auto ranges = ReadFollowedRanges(root, manifest.data_dir_id);
        first.ranges.digest = RangesAtBase(log).value_or(ranges.digest);
        // What follows the applied entries is checked against the records.
        const auto settle = [&](Boundary& boundary) {
            if (boundary.position.index == committed) boundary.ranges.records = ranges.records;
        };
        settle(first);
        first.members = std::make_shared<const GroupMembers>(
            first.position.index ? Decode(base.entry, first.users).members : FoundingMembers(membership));
        if (first.position.index != 0U) first.Count(base.entry);
        boundaries.push_back(std::move(first));
        for (const auto& entry : log.entries()) {
            Boundary next = boundaries.back();
            if (IsTableEntry(entry)) {
                Follow(entry, &next);
            } else {
                const auto record = Decode(entry, next.users);
                CheckMembersTransition(record, entry.position, *next.members, next.position);
                Take(record, &next);
            }
            next.Count(entry);
            next.position = entry.position;
            next.prefix = ExtendDirectoryLogPrefix(next.prefix, entry);
            settle(next);
            boundaries.push_back(std::move(next));
        }
        if (committed != log.applied() || At(committed).prefix != log.applied_prefix() || Last().term > Hard().term)
            throw std::invalid_argument("election log and durable member state disagree");
        // The applied entries made this file, so another one was put there.
        if (At(committed).users != stored)
            throw std::invalid_argument("chunkdb.users differs from the users of the replication log");
        if (At(committed).ranges.digest != ranges.digest)
            throw std::invalid_argument("chunkdb.ranges differs from the ranges of the replication log");
        if ((At(committed).features & ~manifest.features.incompat) != 0U)
            throw std::invalid_argument("chunkdb.manifest lacks a feature that the replication log enabled");
        SyncPeers();
        ResetDeadline();
        // The only voter has no leader to wait for.
        if (Electable() && Alone()) deadline = now();
    }

    // A joined member without its first copy of the leader's directory. It knows
    // no member, stores no entry and has no vote.
    bool Joining() const { return membership.joined && committed == 0U; }
    const ReplicationTermVote& Hard() const { return *manifest.replication_term_vote; }
    DirectoryLogPosition Last() const { return boundaries.back().position; }
    const Boundary& At(std::uint64_t index) const {
        return boundaries.at(static_cast<std::size_t>(index - boundaries.front().position.index));
    }
    // The newest configuration in the log counts, committed or not.
    const GroupMembers& Latest() const { return *boundaries.back().members; }
    const GroupMembers& Settled() const { return *At(committed).members; }
    // Whether the position is committed and not below the log's base.
    bool Committed(DirectoryLogPosition position) const {
        return position.index <= committed && position.index >= boundaries.front().position.index &&
            At(position.index).position == position;
    }
    // A removal takes effect when the final entry commits. Until then the
    // leaving voter may hold the only log that can still win an election.
    const MemberRecord* Known(const MemberIdentity& identity) const {
        const auto* const member = Latest().Find(identity);
        return member ? member : Settled().Find(identity);
    }
    // The same, or a member that only introduced itself.
    const MemberRecord* Reachable(const MemberIdentity& identity) const {
        if (const auto* const member = Known(identity)) return member;
        const auto found = introduced.find(identity);
        return found == introduced.end() ? nullptr : &found->second;
    }
    std::shared_ptr<Peer> FindPeer(const MemberIdentity& identity) const {
        const auto found = peers.find(identity);
        return found == peers.end() ? nullptr : found->second;
    }
    static bool Votes(const MemberRecord* member) {
        return member != nullptr && (member->voter || member->incoming);
    }
    bool Eligible(const MemberIdentity& identity) const { return Votes(Latest().Find(identity)); }
    bool Electable() const { return !removed && !stopping && Votes(Known(local)); }
    bool Alone() const {
        return Latest().Quorum([this](const MemberIdentity& identity) { return identity == local; });
    }
    // Whether this member and the peers with this mark are a quorum.
    bool Marked(bool Peer::*mark) const {
        return Latest().Quorum([&](const MemberIdentity& identity) {
            if (identity == local) return true;
            const auto found = peers.find(identity);
            return found != peers.end() && (*found->second).*mark;
        });
    }
    // Every feature that this member has or gets with an entry of its log.
    std::uint64_t Features() const { return manifest.features.incompat | boundaries.back().features; }
    // Whether the program of another member can store such entries. A voter has
    // to say so in this term. A learner only must not have said the opposite: no
    // write waits for it, and one that is away for good would hold this up.
    bool Knows(const MemberRecord& member, const MemberVersions& needed) const {
        const auto peer = FindPeer(member.identity);
        const auto versions = peer ? peer->versions : MemberVersions{};
        if (!Votes(&member) && versions.entry_version == 0U) return true;
        return versions.entry_version >= needed.entry_version &&
            (needed.known_features & ~versions.known_features) == 0U;
    }
    std::vector<std::string> MembersWithout(const MemberVersions& needed) const {
        std::vector<std::string> names;
        for (const auto& member : Latest().members)
            if (member.identity != local && !Knows(member, needed)) names.push_back(member.name);
        std::ranges::sort(names);
        return names;
    }
    // Whether nothing has been heard of a member for longer than a voter waits
    // for its leader. A lost connection alone says little.
    bool Away(const MemberIdentity& identity) const {
        const auto peer = FindPeer(identity);
        return !peer || (peer->instance.empty() && now() - peer->heard >= kLongestSilence);
    }
    void Unmark(bool Peer::*mark) {
        for (const auto& peer : peers) (*peer.second).*mark = false;
    }
    // Whether the peer follows this leader closely. One that is away, or waits
    // for a copy of the directory, has confirmed nothing in this term.
    bool Follows(const Peer& peer) const {
        return !peer.instance.empty() && peer.matched != 0U &&
            peer.matched + kLearnerLag >= committed;
    }
    // Whether this member leads and is about to let another one lead.
    bool HandsOver() const {
        return handover && role == Role::kLeader && enabled && Hard().term == handover->term;
    }
    // The entries that are only in the tables of the leader delay the first write of
    // the next one, so the tables have to be close too.
    bool CanSucceed(const Peer& peer) const {
        return Follows(peer) && peer.applied != 0U && peer.applied + kLearnerLag >= committed;
    }
    // Whether a learner is to take the vote of this member.
    bool Replaced(const MemberIdentity& identity) const {
        return std::ranges::any_of(Latest().members,
            [&](const MemberRecord& member) { return member.wants_vote && member.replaces == identity; });
    }
    // The voter that has the most, so that it leads soonest. Whoever leaves with the
    // change under way would only have to hand over again. So would one that is to be
    // replaced later: it comes last, and never from a leader that loses its own vote
    // and does not stop. `others` gets the number of further ones.
    const MemberRecord* BestSuccessor(const std::optional<std::string>& name, const std::vector<MemberIdentity>& tried,
        std::uint64_t settled = 0, std::size_t* others = nullptr) const {
        const MemberRecord* best = nullptr;
        std::tuple<bool, bool, std::uint64_t, std::uint64_t> most{};
        const bool lasting = !name && !stopping && (Replaced(local) || LeavesWithJoint());
        std::size_t count = 0;
        for (const auto& member : Latest().members) {
            if (!member.voter || member.identity == local || (Latest().joint() && !member.incoming) ||
                    (name && member.name != *name) || std::ranges::find(tried, member.identity) != tried.end())
                continue;
            const auto peer = FindPeer(member.identity);
            if (!peer || !CanSucceed(*peer)) continue;
            const bool replaced = Replaced(member.identity);
            if (replaced && lasting) continue;
            ++count;
            const std::tuple has(peer->applied >= settled, !replaced, peer->matched, peer->applied);
            if (best != nullptr && has <= most) continue;
            best = &member;
            most = has;
        }
        if (others != nullptr && count != 0U) *others = count - 1U;
        return best;
    }
    // Whether the successor can be asked now. Everything that this leader has is
    // committed then, and the successor has all of it.
    bool AsksToLead(const MemberIdentity& identity, const Peer& peer) const {
        return HandsOver() && handover->ready && !handover->asked && !handover->refused && handover->target == identity &&
            committed == Last().index && peer.matched == Last().index;
    }
    ElectionHandover::State HandoverState() const {
        using State = ElectionHandover::State;
        if (HandsOver()) {
            if (handover->refused) return State::kRefused;
            const auto peer = FindPeer(handover->target);
            const bool gone = !handover->asked && (!peer || !CanSucceed(*peer));
            return handover->silent || gone ? State::kSilent : State::kWaiting;
        }
        if (role == Role::kLeader) return State::kKept;
        // The next leader can take this member out before it says that its term began.
        return removed || (leader != MemberIdentity{} && At(committed).position.term == Hard().term) ? State::kMoved : State::kOpen;
    }
    // Whether this leader still waits for another one before it loses its vote.
    bool Lingers() {
        if (BestSuccessor(std::nullopt, {}) == nullptr) return false;
        if (!leaving) leaving = now();
        return now() - *leaving < kLeavePatience;
    }
    // The final entry takes the vote of this leader away.
    bool LeavesWithJoint() const {
        const auto* const self = Latest().Find(local);
        return Latest().joint() && (self == nullptr || !self->incoming);
    }
    ElectionSuccessor ChooseSuccessor(std::uint64_t session_term, const std::optional<std::string>& name,
        const std::vector<MemberIdentity>& tried, bool leaves, std::uint64_t settled) const {
        ElectionSuccessor chosen;
        const auto refuse = [&](std::string_view reason) {
            chosen.refusal = reason;
            return chosen;
        };
        const auto fill = [&](const MemberRecord& member) {
            chosen.identity = member.identity;
            chosen.member = member.name;
            chosen.endpoint = member.endpoint;
        };
        if (const auto reason = Fence(session_term); !reason.empty()) return refuse(reason);
        const auto& members = Latest();
        if (name) {
            // A voter and the learner that replaces it share one name.
            const MemberRecord* named = nullptr;
            for (const auto& member : members.members)
                if (member.name == *name && (named == nullptr || member.voter)) named = &member;
            if (named == nullptr) return refuse("unknown_member");
            if (!named->voter) return refuse("invalid_membership");
            if (named->identity == local) {
                fill(*named);
                chosen.self = true;
                return chosen;
            }
        }
        if (members.index > committed || (members.joint() && !(leaves && LeavesWithJoint())))
            return refuse("membership_pending");
        const auto* const best = BestSuccessor(name, tried, settled, &chosen.others);
        if (best == nullptr) return refuse("transfer_failed");
        fill(*best);
        return chosen;
    }
    // Whether this voter can confirm writes now. A connection alone is not enough.
    bool Healthy(const MemberIdentity& identity) const {
        const auto found = peers.find(identity);
        return identity == local || (found != peers.end() && Follows(*found->second));
    }
    // How many healthy voters the group has above the majority that it needs,
    // the lower number during a joint change. Below zero no write can commit.
    std::int64_t Spare(const GroupMembers& group) const {
        const auto spare = [&](bool MemberRecord::*set) {
            std::int64_t all = 0;
            std::int64_t healthy = 0;
            for (const auto& member : group.members) {
                if (!(member.*set)) continue;
                ++all;
                if (Healthy(member.identity)) ++healthy;
            }
            return healthy - (all / 2 + 1);
        };
        const auto voters = spare(&MemberRecord::voter);
        return group.joint() ? std::min(voters, spare(&MemberRecord::incoming)) : voters;
    }
    std::uint64_t FailuresTolerated() const {
        return static_cast<std::uint64_t>(std::max<std::int64_t>(Spare(Latest()), 0));
    }
    // The configuration before the entry at `index`.
    std::optional<std::uint64_t> ConfigurationBefore(std::uint64_t index) const {
        if (index <= boundaries.front().position.index) return std::nullopt;
        return At(index - 1U).members->index;
    }
    void AddChange(std::vector<ElectionChange>* changes, std::string_view kind, std::string_view state,
        const MemberRecord& member, const MemberRecord* taker, std::uint64_t began) const {
        auto& change = changes->emplace_back();
        change.kind = kind;
        change.state = state;
        change.member = member.name;
        change.identity = member.identity;
        if (taker != nullptr) {
            change.successor = taker->name;
            change.successor_identity = taker->identity;
        }
        change.from = ConfigurationBefore(began);
    }
    // The changes of one record, and those that wait, by member ID like every other list.
    static void SortFrom(std::vector<ElectionChange>* changes, std::size_t first) {
        std::ranges::sort(std::span(*changes).subspan(first), [](const auto& one, const auto& other) {
            return std::tie(one.member, one.identity) < std::tie(other.member, other.identity);
        });
    }
    // What a joint record does. One statement moves one vote at most, and the leader
    // gives several in one record, where a replacement names the voter that it replaces.
    void AddJoint(std::vector<ElectionChange>* changes, std::string_view state, const GroupMembers& joint) const {
        const auto known = changes->size();
        std::vector<const MemberRecord*> gains;
        std::vector<const MemberRecord*> loses;
        for (const auto& member : joint.members)
            if (member.voter != member.incoming) (member.voter ? loses : gains).push_back(&member);
        for (const auto* const member : loses) {
            auto taker = std::ranges::find(gains, member->identity, &MemberRecord::replaces);
            if (taker == gains.end() && gains.size() == 1U) taker = gains.begin();
            const bool replaced = taker != gains.end();
            AddChange(changes, replaced ? "replace" : "remove", state, *member, replaced ? *taker : nullptr, joint.index);
            if (replaced) gains.erase(taker);
        }
        for (const auto* const member : gains) AddChange(changes, "add", state, *member, nullptr, joint.index);
        SortFrom(changes, known);
    }
    // What a record of learners does. A server that takes the place of a learner is one
    // change.
    void AddLearners(std::vector<ElectionChange>* changes, const GroupMembers& before, const GroupMembers& after) const {
        const auto known = changes->size();
        for (const auto& member : after.members) {
            if (before.Find(member.identity) != nullptr) continue;
            const auto* const voter = after.Find(member.replaces);
            if (voter != nullptr) AddChange(changes, "replace", "proposed", *voter, &member, after.index);
            else AddChange(changes, "join", "proposed", member, nullptr, after.index);
        }
        if (changes->size() != known) return;
        for (const auto& member : before.members)
            if (after.Find(member.identity) == nullptr)
                AddChange(changes, "remove", "proposed", member, nullptr, after.index);
    }
    // Every change of the members between its first entry and its end. All of it comes
    // from the log, so a new leader also names a change that an earlier one began. That
    // leader can have several, because it learns only later how much was committed.
    std::vector<ElectionChange> Changes() const {
        std::vector<ElectionChange> changes;
        if (Settled().joint()) AddJoint(&changes, "joint", Settled());
        if (Latest().index > committed) {
            for (auto i = Offset(committed) + 1U; i < boundaries.size(); ++i) {
                const auto& before = boundaries[i - 1U].members;
                const auto& after = boundaries[i].members;
                // A final record ends the joint change that is in the list already.
                if (before == after || before->joint()) continue;
                if (after->joint()) AddJoint(&changes, "proposed", *after);
                else AddLearners(&changes, *before, *after);
            }
        }
        const auto known = changes.size();
        for (const auto& member : Latest().members) {
            if (Votes(&member) || !member.wants_vote || member.admitted > committed) continue;
            if (const auto* const voter = Latest().Find(member.replaces))
                AddChange(&changes, "replace", "waiting", *voter, &member, member.admitted);
        }
        SortFrom(&changes, known);
        return changes;
    }
    // Whether another member has this address.
    bool EndpointTaken(const MemberRecord& request) const {
        const auto endpoint = EndpointKey(request.endpoint);
        return std::ranges::any_of(Latest().members, [&](const MemberRecord& member) {
            return member.name != request.name && EndpointKey(member.endpoint) == endpoint;
        });
    }
    // The peers of the current configurations. Whoever connects to them learns
    // of a change.
    void SyncPeers() {
        const auto& latest = boundaries.back().members;
        const auto& settled = At(committed).members;
        // The committed log now says itself whether that member is in the group.
        const bool decided = std::erase_if(introduced,
            [this](const auto& entry) { return entry.second.admitted <= committed; }) != 0U;
        if (dialed[0] == latest && dialed[1] == settled && !decided) return;
        dialed = {latest, settled};
        left = !settled->members.empty() && settled->Find(local) == nullptr;
        Dial();
    }
    void Dial() {
        // One batch of entries can remove a member and add it at another
        // endpoint. What the old one confirmed says nothing about the new one.
        bool changes = std::erase_if(peers, [this](const auto& peer) {
            const auto* const member = Reachable(peer.first);
            return member == nullptr || member->endpoint != peer.second->endpoint;
        }) != 0U;
        const auto add = [&](const MemberRecord& member) {
            if (member.identity == local || peers.contains(member.identity)) return;
            auto peer = std::make_shared<Peer>();
            peer->endpoint = member.endpoint;
            peer->since = peers_version + 1U;
            peer->probe = Last().index;
            peer->heard = now();
            peers.emplace(member.identity, std::move(peer));
            changes = true;
        };
        // The latest configuration first, as in Reachable.
        for (const auto& group : dialed)
            for (const auto& member : group->members) add(member);
        for (const auto& member : introduced) add(member.second);
        if (!changes) return;
        ++peers_version;
        peer_work.notify_all();
    }
    // What an entry that is no election record changes. Throws std::runtime_error
    // if it does not follow the state before it.
    void Follow(const DirectoryLogEntry& entry, Boundary* boundary) const {
        FollowUsers(entry, &boundary->users);
        boundary->features |= FeaturesOf(entry);
        FollowRanges(entry, manifest.features.incompat | boundary->features, &boundary->ranges);
    }
    // The members and digests after a checked record.
    static void Take(const MembersEntry& record, Boundary* boundary) {
        if (record.kind != Kind::kTermStart) boundary->members = std::make_shared<const GroupMembers>(record.members);
        boundary->users = record.users;
    }
    MembersEntry Decode(const DirectoryLogEntry& entry, const crypto::Sha256Digest& users) const {
        auto record = DecodeMembersEntry(entry);
        if (record.users != users || record.catalog != catalog)
            throw std::invalid_argument("election record differs from the applied catalog");
        return record;
    }
    // States the members at a boundary, in place of the entry there.
    std::vector<std::uint8_t> Record(const Boundary& boundary) const {
        MembersEntry record;
        record.users = boundary.users;
        record.catalog = catalog;
        record.members = *boundary.members;
        return EncodeMembersEntry(record);
    }

    void ResetDeadline() {
        const auto interval = kReplicationHeartbeat.count();
        deadline = now() + std::chrono::milliseconds(
            std::uniform_int_distribution<std::int64_t>(5 * interval, 10 * interval)(random));
    }
    void Follow(const MemberIdentity& identity = {}) {
        if (role == Role::kLeader && enabled) DropUnwritten();
        // Writers and watches end now. They can go straight to the member that was
        // asked, which most likely wins.
        successor = identity == MemberIdentity{} && HandsOver() && handover->asked && !handover->refused
            ? handover->target : MemberIdentity{};
        role = Role::kFollower;
        leader = identity;
        leaving.reset();
        joining.clear();
        NoteLeader();
        Unmark(&Peer::voted);
        Unmark(&Peer::contact);
        NotifyAll();
    }
    // One term has one leader at most.
    void NoteLeader() {
        if (leader == MemberIdentity{} || led_term == Hard().term) return;
        if (led_term != 0U) ++leader_changes;
        led_term = Hard().term;
    }
    void NotifyAll() {
        changed.notify_all();
        log_work.notify_all();
        apply_work.notify_all();
        peer_work.notify_all();
    }

    std::size_t Offset(std::uint64_t index) const {
        return static_cast<std::size_t>(index - boundaries.front().position.index);
    }
    // Everything through `index` is committed. The records are large, so only the
    // boundaries where an entry can still follow keep them.
    void Settle(std::uint64_t index) {
        for (auto at = std::max(committed, boundaries.front().position.index); at < index; ++at)
            boundaries[Offset(at)].ranges.records.reset();
        committed = index;
    }
    void Cut(std::uint64_t index) {
        boundaries.erase(boundaries.begin() + static_cast<std::ptrdiff_t>(Offset(index) + 1U), boundaries.end());
    }
    // Entries that no batch holds were never durable here, and no peer can
    // count this member for them. A quorum of peers can commit one before
    // the local sync, and a committed entry stays.
    void DropUnwritten() {
        const auto kept = std::max(log_busy ? writing_through : log.durable(), committed);
        if (Last().index <= kept) return;
        log.DropStaged(kept);
        Cut(kept);
        SyncPeers();
    }
    // An append of another leader replaces the file's end.
    void WaitForLog(std::unique_lock<std::mutex>& lock) {
        if (!log_busy) return;
#ifdef CHUNKDB_FAILPOINTS
        WaitTestHook::Notify(WaitTestHook::Point::kReplicationLog);
#endif
        ++log_waiters;
        changed.wait(lock, [this] { return !log_busy; });
        --log_waiters;
        log_work.notify_all();
    }
    // A former leader can hold committed entries that it has not written yet.
    // A receipt covers them, so they reach the disk before it.
    void WriteStaged() {
        if (log.durable() == Last().index) return;
        Publish([&] {
            const auto batch = log.EncodePending();
            try {
                log.Write(batch);
            } catch (const std::exception&) {
                log.FinishPending(batch, false);
                throw;
            }
            log.FinishPending(batch, true);
        });
        apply_work.notify_all();
    }

    // A failed sync may have replaced a file. Never resume voting or
    // acknowledge a receipt from this instance until startup checks it.
    template <class Action>
    void Publish(Action action) {
        try {
            action();
        } catch (const std::exception&) {
            Disable();
            throw;
        }
    }
    void Disable() {
        enabled = false;
        Follow();
    }

    void Persist(std::uint64_t term, const MemberIdentity& vote) {
        Publish([&] { PersistReplicationTermVote(root, manifest, {term, vote}); });
    }

    // Changes the directory manifest beside the vote in it. `edit` says whether
    // there is anything to write.
    void UpdateManifest(const std::function<bool(DataDirManifest&)>& edit) {
        auto live = ReadDataDirManifest(root);
        if (!live || live->data_dir_id != manifest.data_dir_id ||
                live->replication_term_vote != manifest.replication_term_vote)
            throw std::runtime_error("the directory manifest changed since election admission");
        // A failure can leave the new file visible. The next change of the term
        // reads the live manifest, so nothing in it is lost.
        if (edit(*live))
            AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(*live), true, true, nullptr, nullptr, false);
        manifest = std::move(*live);
    }

    void Higher(std::uint64_t term) {
        Follow();
        Persist(term, {});
    }

    // The caller first validates the preceding position, prefix and members, and
    // `added` has the boundary of each entry. The log limits commit to the matched
    // part of the RPC. Application belongs to the thread that owns the tables, so
    // the applied position does not move here.
    void Append(DirectoryLogPosition previous, std::span<const DirectoryLogEntry> entries,
        std::vector<Boundary>&& added, std::uint64_t commit) {
        const auto matched = entries.empty() ? previous : entries.back().position;
        const auto before = committed;
        Publish([&] {
            if (log.Append(previous, entries, commit) != matched)
                throw std::runtime_error("replication append lost its checked predecessor");
            for (auto& boundary : added) {
                const auto index = boundary.position.index;
                if (index <= Last().index) {
                    if (At(index).position == boundary.position) continue;
                    Cut(index - 1U);
                }
                boundaries.push_back(std::move(boundary));
            }
            Settle(log.committed());
        });
        SyncPeers();
        if (committed != before) apply_work.notify_all();
        changed.notify_all();
    }

    // Whether a committed record of the leader can replace local history. The
    // caller has checked the sender's term. Throws std::runtime_error if both
    // logs give one configuration index to different members.
    std::optional<MembersEntry> CheckBase(const DirectoryLogSnapshot& base, std::uint64_t commit) const {
        const auto position = base.entry.position;
        const auto& held = At(committed);
        if (position.index <= committed || commit < position.index || position.term < held.position.term ||
                position.term > Hard().term || !IsElectionEntry(base.entry))
            return std::nullopt;
        // Committed changes only follow each other, so a record with an older
        // configuration is no later state. This member never takes a directory
        // that lacks it.
        auto record = DecodeMembersEntry(base.entry);
        const auto& known = *held.members;
        if (record.members.index < known.index) return std::nullopt;
        // No later offer can help here, so the operator has to know.
        if (record.members.index == known.index && record.members != known)
            throw std::runtime_error("replication election: the leader names other members at the same configuration "
                "index; one of the two logs is not of this group");
        if (record.members.Find(local) == nullptr) return std::nullopt;
        return record;
    }

    // The log starts at an installed directory and has no entry yet.
    void Rebase(const MembersEntry& record) {
        Boundary base;
        base.position = log.snapshot().entry.position;
        base.prefix = log.snapshot().prefix;
        base.members = std::make_shared<const GroupMembers>(record.members);
        base.users = record.users;
        base.ranges = ReadFollowedRanges(root, manifest.data_dir_id);
        base.Count(log.snapshot().entry);
        catalog = record.catalog;
        boundaries.assign(1U, std::move(base));
        committed = log.committed();
        consumed = complete = log.applied();
        wanted.reset();
        SyncPeers();
    }

    // The first of the leader's records that this log cannot continue from.
    // Its tables follow the log, so only a copy of the directory helps.
    void Want(const ElectionRequest& request) {
        const auto position = request.previous;
        const DirectoryLogSnapshot base{.entry = {position, *request.snapshot}, .prefix = request.prefix};
        if (CheckBase(base, request.commit)) Need(ElectionDirectory{leader, Hard().term, position});
    }

    // The same for a member that has no directory of the group yet. The copy must
    // reach the entry that admitted it, or it would not name this member. Later
    // offers of the same leader change nothing, so that an interrupted transfer
    // goes on with the same copy.
    void WantFirst(const ElectionRequest& request) {
        if (request.commit < membership.admitted) return;
        if (wanted && wanted->leader == leader && wanted->term == Hard().term) return;
        Need(ElectionDirectory{leader, Hard().term, {request.term, request.commit}});
    }

    void Need(const ElectionDirectory& directory) {
        if (!copy_running && copy_needed_at != committed) {
            copy = {};
            copy_moved = now();
            copy_needed_at = committed;
            copy_reached.clear();
            copy_prepared = false;
        }
        wanted = directory;
    }
    static std::chrono::milliseconds Between(Time then, Time later) {
        return std::max(std::chrono::duration_cast<std::chrono::milliseconds>(later - then), std::chrono::milliseconds(0));
    }
    std::optional<ElectionCopy> Copying() const {
        if (!enabled || (!copy_running && !WantsDirectory())) return std::nullopt;
        auto report = copy;
        report.idle = Between(copy_moved, now());
        return report;
    }

    // How many of these entries fit into the backlog of the applying thread.
    // An empty backlog takes one of any size.
    std::size_t RoomFor(std::span<const DirectoryLogEntry> entries) const {
        std::size_t count = 0;
        std::size_t bytes = 0;
        const auto held = std::max(consumed, boundaries.front().position.index);
        for (const auto& entry : log.entries().subspan(Offset(held))) {
            ++count;
            bytes += entry.payload.size();
        }
        std::size_t taken = 0;
        for (const auto& entry : entries) {
            if (entry.position.index > Last().index) {
                if (count >= kReplicationBacklogEntries ||
                        (count != 0U && entry.payload.size() > kReplicationBacklogBytes - std::min(bytes, kReplicationBacklogBytes)))
                    break;
                ++count;
                bytes += entry.payload.size();
            }
            ++taken;
        }
        return taken;
    }

    void Contact(Peer& peer, Time sent) {
        if (sent < round_start) return;
        peer.contact = true;
        if (!Marked(&Peer::contact)) return;
        Unmark(&Peer::contact);
        round_start = now();
        ResetDeadline();
    }

    // An answer in this term to a request from after the round proves that the
    // member had voted for no later leader by then. A quorum of them leaves no
    // majority that could have elected one, whatever any clock says.
    void Answered(Peer& peer, const ElectionRequest& request) {
        peer.reads_answered = std::max(peer.reads_answered, request.reads);
        ConfirmReads();
    }
    void ConfirmReads() {
        if (reads_confirmed == reads_begun) return;
        auto best = reads_confirmed;
        const auto consider = [&](std::uint64_t round) {
            if (round > best && Latest().Quorum([&](const MemberIdentity& identity) {
                    if (identity == local) return true;
                    const auto found = peers.find(identity);
                    return found != peers.end() && found->second->reads_answered >= round;
                })) best = round;
        };
        consider(reads_begun);
        for (const auto& peer : peers) consider(peer.second->reads_answered);
        if (best == reads_confirmed) return;
        reads_confirmed = best;
        apply_work.notify_all();
    }

    void Stage(Kind kind, Members members) {
        if (Last().index == std::numeric_limits<std::uint64_t>::max())
            throw std::overflow_error("replication log index exhausted");
        Boundary after = boundaries.back();
        after.position = {Hard().term, Last().index + 1U};
        after.members = std::move(members);
        MembersEntry record;
        record.kind = kind;
        record.users = after.users;
        record.catalog = catalog;
        record.members = *after.members;
        DirectoryLogEntry entry{after.position, EncodeMembersEntry(record)};
        after.Count(entry);
        after.prefix = ExtendDirectoryLogPrefix(after.prefix, entry);
        StageEntry(std::move(entry), std::move(after));
    }
    void StageFinal() {
        Stage(Kind::kFinal, std::make_shared<const GroupMembers>(Latest().Final(Last().index + 1U)));
    }

    // The latest members with the next set of voters: the present ones without
    // `out`, and `in`.
    std::shared_ptr<GroupMembers> Moved(const std::vector<MemberIdentity>& in,
        const std::vector<MemberIdentity>& out) const {
        const auto next = std::make_shared<GroupMembers>(Latest());
        next->index = Last().index + 1U;
        const auto has = [](const std::vector<MemberIdentity>& list, const MemberIdentity& identity) {
            return std::ranges::find(list, identity) != list.end();
        };
        for (auto& member : next->members)
            member.incoming = member.voter ? !has(out, member.identity) : has(in, member.identity);
        return next;
    }

    // Gives votes to the learners that want one. What a learner waits for is in
    // the log, so a new leader goes on where the last one stopped. A vote is taken
    // away only for a replacement that an administrator ordered, so a voter that
    // comes and goes changes no configuration.
    void GiveVotes() {
        if (!enabled || role != Role::kLeader) return;
        const auto time = now();
        struct Vote {
            const MemberRecord* member;
            Peer* peer;
        };
        std::vector<Vote> ready;
        for (const auto& member : Latest().members) {
            const auto found = peers.find(member.identity);
            if (found == peers.end()) continue;
            auto& peer = *found->second;
            if (peer.instance.empty() || peer.matched == 0U) {
                peer.steady.reset();
                continue;
            }
            if (!peer.steady) peer.steady = time;
            if (!member.wants_vote) continue;
            // Its program must be able to store whatever the log has.
            const bool knows = peer.versions.entry_version >= kReplicationEntryVersion &&
                (Features() & ~peer.versions.known_features) == 0U;
            // A lag that comes and goes under load does not begin the trial anew, or a
            // busy group would never give a vote.
            if (time - *peer.steady >= kVoteTrial && Follows(peer) && peer.applied != 0U && knows)
                ready.push_back({&member, &peer});
        }
        // A successor needs the end of the log to stay where it is.
        if (Latest().joint() || HandsOver()) return;
        // Whether another member is to take the vote of this one can change again.
        const bool leaves = std::ranges::any_of(ready, [&](const Vote& vote) { return vote.member->replaces == local; });
        if (!leaves) leaving.reset();
        if (ready.empty() || Latest().index > committed || !Fence(Hard().term).empty() ||
                Last().index > std::numeric_limits<std::uint64_t>::max() - 2U) return;
        // Replacements first. They do not change the number of voters.
        const auto adds = [](const Vote& vote) { return vote.member->replaces == MemberIdentity{}; };
        std::ranges::sort(ready, {}, [&](const Vote& vote) { return std::pair(adds(vote), vote.member->admitted); });
        const auto voters = std::ranges::count_if(Latest().members, &MemberRecord::voter);
        const auto added = std::ranges::count_if(ready, adds);
        // An even number of voters tolerates no more failures than the odd one
        // below it, and every write needs one member more. So the last learner waits
        // for a second one, but not for ever: a group can be meant to have two
        // members, or to grow one by one. While a voter is away the extra vote would
        // only make the group depend on the learner too. It then waits until
        // that voter returns or an administrator takes it out or replaces it. One good
        // moment is no return, so every voter has to pass the trial of a learner.
        if (added != 0 && (voters + added) % 2 == 0) {
            auto& last = *ready.back().peer;
            const bool waited = time - *last.steady >= kVotePairing;
            const auto away = std::ranges::find_if(Latest().members, [&](const MemberRecord& member) {
                if (!member.voter || member.identity == local) return false;
                const auto peer = FindPeer(member.identity);
                return !peer || !Follows(*peer) || !peer->steady || time - *peer->steady < kVoteTrial;
            });
            // Under the mutex a log that blocks would stop the leader.
            if (waited && away != Latest().members.end() && !std::exchange(last.held, true))
                DeferLogMessage(LogLevel::kWarn, LogComponent::kServer,
                    "a learner gets no vote while a voter does not keep up; replace or remove that voter if it is lost",
                    {{"learner", ready.back().member->name}, {"voter", away->name}});
            if (!waited || away != Latest().members.end()) ready.pop_back();
        }
        if (ready.empty()) return;
        std::vector<MemberIdentity> in;
        std::vector<MemberIdentity> out;
        std::string names;
        for (const auto& vote : ready) {
            in.push_back(vote.member->identity);
            if (!adds(vote)) out.push_back(vote.member->replaces);
            names += (names.empty() ? "" : ", ") + vote.member->name;
        }
        const auto next = Moved(in, out);
        // The change never costs a tolerated failure. It can take out this leader, if
        // the member that is replaced came back and was elected. Then another voter
        // leads first. If that does not work, the leader steps down when the change
        // commits.
        if (const auto spare = Spare(Latest()); spare < 0 || Spare(*next) < spare) return;
        if (leaves && Lingers()) return;
        Stage(Kind::kJoint, next);
        DeferLogMessage(LogLevel::kInfo, LogComponent::kServer, "members that caught up get a vote",
            {{"members", names}});
        Advance();
    }

    // `after` has the position of the entry.
    void StageEntry(DirectoryLogEntry entry, Boundary after) {
        boundaries.push_back(std::move(after));
        try {
            log.Stage(std::move(entry));
        } catch (const std::exception&) {
            boundaries.pop_back();
            throw;
        }
        SyncPeers();
        log_work.notify_all();
        peer_work.notify_all();
    }

    // Whether a quorum of `group` holds the log through `index` durably, or
    // with `confirmed` also knows that it is committed.
    bool Stored(const GroupMembers& group, std::uint64_t index, bool confirmed) const {
        return group.Quorum([&](const MemberIdentity& identity) {
            if (identity == local) return log.durable() >= index;
            const auto found = peers.find(identity);
            return found != peers.end() && (confirmed ? found->second->confirmed : found->second->matched) >= index;
        });
    }

    // The highest entry of this term that a quorum of the latest
    // configuration holds durably. Every entry before it is then safe too.
    std::uint64_t QuorumIndex() const {
        std::uint64_t best = 0;
        const auto consider = [&](std::uint64_t index) {
            if (index > best && index > committed && index <= Last().index && At(index).position.term == Hard().term &&
                    Stored(Latest(), index, false))
                best = index;
        };
        consider(log.durable());
        for (const auto& peer : peers) consider(peer.second->matched);
        return best;
    }

    void Advance() {
        while (role == Role::kLeader) {
            const auto index = QuorumIndex();
            if (index == 0U) return;
            log.Commit(index);
            Settle(index);
            apply_work.notify_all();
            peer_work.notify_all();
            changed.notify_all();
            // The change itself is still on its way.
            const bool settled = Latest().index <= committed;
            SyncPeers();
            if (!settled) continue;
            if (!Eligible(local)) Follow();
            // EndLinger stages it after a handover that failed.
            else if (Latest().joint() && !HandsOver() && !(LeavesWithJoint() && Lingers())) StageFinal();
        }
    }
    // The final entry that Advance held back, because no other voter took the
    // leadership.
    void EndLinger() {
        if (!enabled || role != Role::kLeader || HandsOver() || !LeavesWithJoint() ||
                Latest().index > committed || At(committed).position.term != Hard().term || Lingers()) return;
        StageFinal();
        Advance();
    }

    void Elect() {
        if (!Marked(&Peer::voted)) return;
        for (const auto& [identity, peer] : peers) {
            peer->probe = Last().index;
            peer->matched = peer->confirmed = peer->announced = peer->applied = 0;
            peer->stalled = peer->in_flight = peer->empty = peer->held = false;
            peer->fresh = true;
            peer->steady.reset();
            peer->copy.reset();
            // One that is away can return with another program.
            if (peer->instance.empty()) peer->versions = {};
        }
        Stage(Kind::kTermStart, boundaries.back().members);
        role = Role::kLeader;
        leader = local;
        NoteLeader();
        Unmark(&Peer::contact);
        round_start = now();
        ResetDeadline();
        Advance();
    }

    void Tick() {
        if (!enabled || installing || now() < deadline) return;
        if (role == Role::kLeader) {
            if (!Alone()) Follow();
            ResetDeadline();
            return;
        }
        if (!Electable()) return;
        if (delayed && !Alone() && now() < deadline + kCampaignDelay) return;
        Campaign();
    }

    void Campaign() {
        if (Hard().term == std::numeric_limits<std::uint64_t>::max()) {
            Follow();
            enabled = false;
            return;
        }
        Persist(Hard().term + 1U, local);
        role = Role::kCandidate;
        leader = successor = {};
        Unmark(&Peer::voted);
        for (const auto& peer : peers) peer.second->fresh = true;
        ResetDeadline();
        Elect();
        peer_work.notify_all();
    }

    // `announced` is the commit index of the leader in this term.
    void NoteCommit(std::uint64_t announced) {
        if (catch_up_target || announced > committed || At(committed).position.term != Hard().term) return;
        catch_up_target = committed;
    }

    bool WantsDirectory() const {
        return enabled && wanted && wanted->leader == leader && wanted->term == Hard().term &&
            wanted->position.index > committed;
    }

    std::string_view Fence(std::uint64_t session_term) const {
        if (!enabled) return "replication_fenced";
        if (session_term != Hard().term) return "stale_term";
        if (role != Role::kLeader) return "not_leader";
        if ((now() >= deadline && !Alone()) || At(committed).position.term != Hard().term)
            return "no_quorum";
        return {};
    }

    std::string_view Outcome(const MembershipProposal& proposal) const {
        if (!proposal.refusal.empty()) return proposal.refusal;
        if (!Fence(proposal.term).empty()) return "outcome_unknown";
        // The entry can have left the log since, because the tables are durable
        // through it. The base then has the members after it.
        auto index = std::max(proposal.index, boundaries.front().position.index);
        // The final entry follows once the joint one commits.
        if (proposal.joint)
            while (index <= Last().index && At(index).members->joint()) ++index;
        if (committed < index || !Stored(*At(index).members, index, true)) return "pending";
        return {};
    }

    ElectionProgress Progress() const {
        return {.term = Hard().term, .leading = role == Role::kLeader, .enabled = enabled,
            .ready = enabled ? std::min(committed, log.durable()) : 0U, .reads = reads_confirmed,
            .removed = removed || left};
    }
};

ReplicationElection::ReplicationElection(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationElectionOptions& options)
    : instance(StoreIdHex(NewStoreId())), state_(std::make_unique<State>(root, manifest, options)) {}

ReplicationElection::~ReplicationElection() = default;

std::optional<MemberRecord> ReplicationElection::Member(const MemberIdentity& identity) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto* const member = s.Reachable(identity);
    return member ? std::optional(*member) : std::nullopt;
}

MemberRecord ReplicationElection::Self() const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (const auto* const member = s.Known(s.local)) return *member;
    // A log that no longer names this member. The others tell from the
    // admitted index that it left.
    MemberRecord own;
    own.identity = s.local;
    own.admitted = s.membership.joined ? s.membership.admitted : 1U;
    own.name = s.membership.local_member;
    own.endpoint = s.membership.endpoint;
    return own;
}

ReplicationElection::Introduction ReplicationElection::Introduce(const MemberRecord& member) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto* const reachable = s.Reachable(member.identity);
    // The rights of a member change, but not what others dial.
    if (reachable && (reachable->name != member.name || reachable->endpoint != member.endpoint))
        return Introduction::kMismatch;
    // The founder counts as known from the start, before anything commits. A
    // stranger that claims to be it comes from another group.
    if (member.admitted <= std::max(s.committed, s.Settled().index)) {
        if (reachable) return Introduction::kMember;
        return member.admitted <= s.committed ? Introduction::kRemoved : Introduction::kMismatch;
    }
    if (s.introduced.contains(member.identity)) return Introduction::kMember;
    if (s.introduced.size() >= kMaxGroupMembers) return reachable ? Introduction::kMember : Introduction::kFull;
    s.introduced.emplace(member.identity, member);
    s.Dial();
    return Introduction::kMember;
}

bool ReplicationElection::NoteRemoved() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (std::exchange(s.removed, true)) return false;
    s.last_leader = s.leader;
    s.Follow();
    return true;
}

ElectionJoin ReplicationElection::Join(const MemberRecord& request, bool wants_vote, const MemberVersions& versions,
    const MemberVersions& needed) {
    using Answer = ElectionJoin::State;
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto refuse = [](std::string_view reason) {
        ElectionJoin answer;
        answer.state = Answer::kRefused;
        answer.refusal = reason;
        return answer;
    };
    const auto reply = [](Answer state) {
        ElectionJoin answer;
        answer.state = state;
        return answer;
    };
    if (!s.enabled) return refuse("replication_fenced");
    if (!s.Fence(s.Hard().term).empty()) {
        const auto* const leader = s.leader == s.local ? nullptr : s.Reachable(s.leader);
        auto answer = reply(leader ? Answer::kRedirect : Answer::kNoLeader);
        if (leader) {
            answer.leader = leader->name;
            answer.leader_endpoint = leader->endpoint;
        }
        return answer;
    }
    const auto& members = s.Latest();
    if (const auto* const known = members.Find(request.identity)) {
        if (known->name != request.name || known->endpoint != request.endpoint) return refuse("peer_mismatch");
        // It is about to start, so nobody takes its name meanwhile.
        if (const auto peer = s.FindPeer(request.identity)) peer->heard = s.now();
        // Only a committed entry is there for good.
        auto answer = reply(s.Settled().Find(request.identity) ? Answer::kAdmitted : Answer::kPending);
        answer.admitted = known->admitted;
        return answer;
    }
    // An entry on its way can enable more than the directory has yet.
    const auto features = needed.known_features | s.Features();
    if (versions.entry_version < needed.entry_version || (features & ~versions.known_features) != 0U)
        return refuse("member_feature");
    if (members.joint() || members.index > s.committed || s.HandsOver()) return reply(Answer::kPending);
    if (s.EndpointTaken(request)) return refuse("endpoint_in_use");
    const auto named = [&](const MemberRecord& member) { return member.name == request.name; };
    if (std::ranges::any_of(members.members, [&](const MemberRecord& member) {
            return named(member) && (member.voter || !s.Away(member.identity));
        })) {
        const auto now = s.now();
        std::erase_if(s.joining, [&](const auto& entry) { return now - entry.second.asked >= kJoinMemory; });
        if (s.joining.contains(request.identity) || s.joining.size() < kMaxGroupMembers)
            s.joining.insert_or_assign(request.identity, Applicant{request, versions, now});
        return reply(Answer::kWaiting);
    }
    const auto next = std::make_shared<GroupMembers>(members);
    // At most one learner has the name, and it is away.
    std::erase_if(next->members, named);
    if (next->members.size() >= kMaxGroupMembers) return refuse("group_full");
    if (s.Last().index == std::numeric_limits<std::uint64_t>::max()) return refuse("log_exhausted");
    next->index = s.Last().index + 1U;
    auto& added = next->members.emplace_back(request);
    added.wants_vote = wants_vote;
    added.replaces = {};
    added.admitted = next->index;
    std::ranges::sort(next->members, {}, &MemberRecord::identity);
    EnterStatementDecision();
    s.Stage(Kind::kLearners, next);
    // Its program counts from here on, also before it connects.
    if (const auto peer = s.FindPeer(request.identity)) peer->versions = versions;
    s.joining.erase(request.identity);
    s.Advance();
    return reply(Answer::kPending);
}

ElectionPeers ReplicationElection::Peers() const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    ElectionPeers peers{.version = s.peers_version, .members = {}};
    for (const auto& peer : s.peers) {
        const auto* const member = s.Reachable(peer.first);
        if (member == nullptr) continue;
        auto& entry = peers.members.emplace_back();
        entry.record = *member;
        entry.since = peer.second->since;
    }
    return peers;
}

ElectionPeers ReplicationElection::WaitForPeers(std::uint64_t seen, std::stop_token stop) {
    {
        auto& s = *state_;
        std::unique_lock lock(s.mutex);
        (void)s.peer_work.wait(lock, stop, [&] { return s.peers_version != seen; });
    }
    return Peers();
}

void ReplicationElection::FinishInstall() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.installing = false;
    s.copy_running = false;
    s.copy_needed_at.reset();
    s.ResetDeadline();
}

std::optional<DirectoryLogSnapshot> ReplicationElection::CutAt(DirectoryLogPosition position) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (!s.enabled || s.role != Role::kLeader || position.term != s.Hard().term || !s.Committed(position))
        return std::nullopt;
    const auto& boundary = s.At(position.index);
    return DirectoryLogSnapshot{.entry = {position, s.Record(boundary)}, .prefix = boundary.prefix};
}

std::optional<crypto::Sha256Digest> ReplicationElection::AppliedCut(DirectoryLogPosition position) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (!s.enabled || !s.Committed(position)) return std::nullopt;
    return s.At(position.index).prefix;
}

std::optional<ElectionDirectory> ReplicationElection::WantedDirectory() const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    return s.WantsDirectory() ? s.wanted : std::nullopt;
}

std::optional<std::uint64_t> ReplicationElection::CatchUpTarget() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (!s.enabled) return std::nullopt;
    if (s.role == Role::kLeader) s.NoteCommit(s.committed);
    return s.catch_up_target;
}

void ReplicationElection::InstallDirectory(const ElectionDirectory& source, const ReceivedSnapshot& snapshot,
    const ReplicationTreeStager& stage, const std::function<void()>& admit, const std::function<void()>& pause,
    const std::function<void()>& begin) {
    auto& s = *state_;
    const auto position = snapshot.boundary.entry.position;
    // A new term, another leader or a newer local cut can overtake a slow
    // transfer. Check under the lock that serializes all three with the guard.
    const auto check = [&] {
        std::optional<MembersEntry> record;
        if (s.enabled && s.role == Role::kFollower && s.leader == source.leader && s.Hard().term == source.term)
            record = s.CheckBase(snapshot.boundary, position.index);
        if (!record) throw std::runtime_error("replication election: the directory snapshot is superseded");
        return *record;
    };
    DataDirManifest admitted;
    crypto::Sha256Digest inventory{};
    {
        std::unique_lock lock(s.mutex);
        s.WaitForLog(lock);
        (void)check();
        admitted = s.manifest;
        inventory = s.log.inventory_digest();
        const std::array<crypto::Sha256Digest, 1U> keep{snapshot.tree.digest};
        PruneReplicationTrees(s.root, keep, /*reuse=*/true);
        s.copy.state = "copying";
        s.copy.bytes = s.copy.files = 0U;
        s.copy.total_bytes = snapshot.tree.content_bytes;
        s.copy.total_files.reset();
        s.copy_tree = snapshot.tree.digest;
        // The preparation can have taken much longer than any piece will.
        if (std::exchange(s.copy_prepared, false)) s.copy_moved = s.now();
        s.copy_running = true;
    }
    // Declared before every lock below, so it takes the mutex after they are gone.
    struct Try {
        State& s;
        bool complete = false;
        ~Try() {
            if (complete) return;
            const std::lock_guard end(s.mutex);
            s.copy.state = "waiting";
            s.copy_running = false;
        }
    } attempt{s};
    // The switch needs the inventory after the tables have closed, and only another
    // installation replaces it. So a damaged one is refused before the transfer, and
    // again after it, because that can take long.
    const auto check_inventory = [&] {
        (void)ReplicationGenesis::ReadTables(s.root / kReplicationInventoryName, inventory);
    };
    check_inventory();
    StageElectionDirectory(s.root, admitted, snapshot, stage);
    check_inventory();
    {
        // A statement that runs can hold up the switch for as long as it likes.
        const std::lock_guard lock(s.mutex);
        s.copy.state = "installing";
    }
    admit();
    std::unique_lock lock(s.mutex);
    s.WaitForLog(lock);
    // This member can lead by now, with writes of its own in flight. Only a
    // follower goes on, and it starts no election until the end.
    (void)check();
    s.installing = true;
    const auto superseded = [&] {
        s.installing = false;
        s.ResetDeadline();
    };
    lock.unlock();
    try {
        pause();
    } catch (const std::exception&) {
        lock.lock();
        superseded();
        throw;
    }
    lock.lock();
    s.WaitForLog(lock);
    std::optional<MembersEntry> current;
    try {
        current = check();
    } catch (const std::runtime_error&) {
        superseded();
        throw;
    }
    const auto& record = *current;
    begin();
    s.Publish([&] {
        InstallElectionDirectory(s.root, s.manifest, s.log, snapshot);
        s.Rebase(record);
    });
    attempt.complete = true;
    s.ResetDeadline();
    s.changed.notify_all();
}

void ReplicationElection::NoteCopyPreparing() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.copy.state = "preparing";
    s.copy_prepared = true;
}

void ReplicationElection::NoteCopyFailed() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.copy.state = "waiting";
    ++s.copy.failed_tries;
}

void ReplicationElection::NoteCopied(const ReplicationTreeProgress& progress) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    auto& reached = s.copy_reached[s.copy_tree];
    if (progress.bytes > reached.bytes || progress.files > reached.files) s.copy_moved = s.now();
    reached.bytes = std::max(reached.bytes, progress.bytes);
    reached.files = std::max(reached.files, progress.files);
    s.copy.bytes = progress.bytes;
    s.copy.files = progress.files;
    s.copy.total_files = progress.total_files;
}

ElectionStatus ReplicationElection::Status() const {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const bool left = s.removed || (!s.Latest().members.empty() && s.Latest().Find(s.local) == nullptr);
    ElectionStatus status;
    status.state = s.Hard();
    status.role = !s.enabled ? "fenced" : s.role == Role::kLeader ? "leader" :
        s.role == Role::kCandidate ? "candidate" : left ? "removed" : s.Joining() ? "joining" :
        s.Eligible(s.local) ? "follower" : "learner";
    if (const auto& vote = s.Hard().voted_for; vote != MemberIdentity{}) {
        const auto* const member = s.Reachable(vote);
        status.voted_for = member ? member->name : StoreIdHex(vote);
    }
    if (const auto* const leader = s.Reachable(s.leader != MemberIdentity{} ? s.leader : s.successor)) {
        status.leader = leader->name;
        status.leader_endpoint = leader->endpoint;
    }
    status.last = s.Last();
    status.committed = s.At(s.committed).position;
    status.members = s.At(s.committed).members;
    status.enabled = s.enabled;
    status.serving = s.Fence(s.Hard().term).empty();
    status.deadline = s.deadline;
    status.leader_changes = s.leader_changes;
    status.wants_directory = s.WantsDirectory();
    status.needed = {s.boundaries.back().entry_version, s.Features()};
    if (!s.enabled) return status;
    status.durable = s.log.durable();
    status.applied_durable = s.log.applied();
    status.copy = s.Copying();
    if (s.role != Role::kLeader) return status;
    for (const auto& [identity, peer] : s.peers) {
        const auto* const member = s.Known(identity);
        if (member == nullptr) continue;
        auto& entry = status.peers.emplace_back();
        entry.member = member->name;
        entry.identity = identity;
        entry.connected = !peer->instance.empty();
        entry.matched = peer->matched;
        entry.applied = peer->applied;
        entry.needs_snapshot = peer->empty || peer->probe < s.boundaries.front().position.index;
        entry.versions = peer->versions;
        if (peer->copy) {
            entry.copy = peer->copy;
            entry.copy->idle += State::Between(peer->copy_heard, s.now());
        }
    }
    std::ranges::sort(status.peers, [](const auto& first, const auto& second) {
        return std::tie(first.member, first.identity) < std::tie(second.member, second.identity);
    });
    status.failures_tolerated = s.FailuresTolerated();
    status.changes = s.Changes();
    for (const auto& [identity, entry] : s.joining)
        if (s.now() - entry.asked < kJoinMemory) status.joining.push_back(entry.record);
    return status;
}

void ReplicationElection::Tick() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.Tick();
    s.GiveVotes();
    s.EndLinger();
}

void ReplicationElection::RaiseVersionFloor(std::uint64_t floor) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.UpdateManifest([&](DataDirManifest& manifest) {
        if (DataDirVersionFloor(manifest) >= floor) return false;
        SetDataDirVersionFloor(&manifest, floor);
        return true;
    });
}

void ReplicationElection::EnableFeatures(std::uint32_t features) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.UpdateManifest([&](DataDirManifest& manifest) {
        if ((features & ~manifest.features.incompat) == 0U) return false;
        manifest.features.incompat |= features;
        return true;
    });
}

void ReplicationElection::SetPeerInstance(const MemberIdentity& identity, std::string instance_id,
    MemberVersions versions) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto found = s.FindPeer(identity);
    if (!found) return;
    auto& peer = *found;
    if (!instance_id.empty() || !peer.instance.empty()) peer.heard = s.now();
    // A closed connection says nothing about the member's program.
    if (!instance_id.empty()) {
        peer.versions = versions;
        // Another run of the member begins its copy anew. A new connection alone does not.
        if (std::exchange(peer.last_instance, instance_id) != instance_id) peer.copy.reset();
    }
    if (peer.instance != instance_id) {
        peer.instance = std::move(instance_id);
        ++peer.sequence;
        peer.matched = peer.confirmed = peer.announced = 0;
        peer.stalled = peer.in_flight = peer.empty = false;
        peer.steady.reset();
        if (s.HandsOver() && s.handover->target == identity) {
            // It can have the question, but this run of it answers no more.
            s.handover->silent = s.handover->asked;
            s.changed.notify_all();
        }
    }
}

bool ReplicationElection::EveryVoterKnows(const MemberVersions& needed) const {
    return MembersWithout(needed).empty();
}

std::vector<std::string> ReplicationElection::MembersWithout(const MemberVersions& needed) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    return s.MembersWithout(needed);
}

ElectionFollowers ReplicationElection::Followers() const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    ElectionFollowers followers;
    if (!s.enabled || s.role != Role::kLeader) return followers;
    followers.term = s.Hard().term;
    followers.leader = s.local;
    followers.members = s.boundaries.back().members;
    for (const auto& member : followers.members->members) {
        const auto peer = s.FindPeer(member.identity);
        if (peer && s.Follows(*peer)) followers.following.push_back(member.identity);
    }
    return followers;
}

bool ReplicationElection::FollowsLeader(const MemberIdentity& leader, std::string_view instance_id,
    std::uint64_t term) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto peer = s.FindPeer(leader);
    return s.enabled && s.role == Role::kFollower && s.leader == leader && s.Hard().term == term && peer &&
        !instance_id.empty() && peer->instance == instance_id;
}

void ReplicationElection::DelayCampaign(bool delay) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.delayed = delay;
}

void ReplicationElection::StopCampaigning() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.stopping = true;
    if (s.role == Role::kCandidate) s.Follow();
}

ElectionSuccessor ReplicationElection::ChooseSuccessor(std::uint64_t session_term, const std::optional<std::string>& name,
    const std::vector<MemberIdentity>& tried, bool leaves, std::uint64_t settled) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    return s.ChooseSuccessor(session_term, name, tried, leaves, settled);
}

ElectionSuccessor ReplicationElection::BeginHandover(std::uint64_t session_term, const std::optional<std::string>& name,
    const std::vector<MemberIdentity>& tried, bool leaves, std::uint64_t settled) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.handover.reset();
    auto chosen = s.ChooseSuccessor(session_term, name, tried, leaves, settled);
    if (chosen.self || !chosen.refusal.empty()) return chosen;
    s.handover = Handover{};
    s.handover->target = chosen.identity;
    s.handover->term = session_term;
    return chosen;
}

bool ReplicationElection::AwaitSuccessor(std::uint64_t applied, ElectionClock::time_point deadline, std::stop_token stop) {
    auto& s = *state_;
    const std::stop_callback wake(stop, [&s] {
        { const std::lock_guard lock(s.mutex); }
        s.changed.notify_all();
    });
    std::unique_lock lock(s.mutex);
    bool ready = false;
    (void)s.changed.wait_until(lock, deadline, [&] {
        const auto peer = s.HandsOver() ? s.FindPeer(s.handover->target) : nullptr;
        const bool follows = peer && s.CanSucceed(*peer);
        ready = follows && peer->applied >= applied;
        return ready || !follows || stop.stop_requested();
    });
    return ready && !stop.stop_requested();
}

void ReplicationElection::AskSuccessor() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (!s.HandsOver()) return;
    s.handover->ready = true;
    s.peer_work.notify_all();
}

ElectionHandover ReplicationElection::AwaitHandover(ElectionHandover::State seen, ElectionClock::time_point deadline,
    std::stop_token stop) {
    auto& s = *state_;
    const std::stop_callback wake(stop, [&s] {
        { const std::lock_guard lock(s.mutex); }
        s.changed.notify_all();
    });
    std::unique_lock lock(s.mutex);
    (void)s.changed.wait_until(lock, deadline, [&] { return s.HandoverState() != seen || stop.stop_requested(); });
    ElectionHandover seen_now;
    seen_now.state = s.HandoverState();
    seen_now.asked = s.handover && s.handover->asked;
    if (seen_now.state != ElectionHandover::State::kMoved) return seen_now;
    seen_now.term = s.Hard().term;
    if (const auto* const leader = s.Reachable(s.leader != MemberIdentity{} ? s.leader : s.last_leader)) {
        seen_now.leader = leader->name;
        seen_now.leader_endpoint = leader->endpoint;
    }
    return seen_now;
}

bool ReplicationElection::CancelHandover() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (s.handover && s.handover->asked) return false;
    s.handover.reset();
    return true;
}

void ReplicationElection::EndHandover() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.handover.reset();
}

bool ReplicationElection::WantsSuccessor() const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    return s.enabled && s.role == Role::kLeader && s.leaving && s.now() - *s.leaving < kLeavePatience;
}

std::optional<ElectionRequest> ReplicationElection::Request(const MemberIdentity& identity) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto found = s.FindPeer(identity);
    if (!found) return std::nullopt;
    auto& peer = *found;
    peer.fresh = false;
    if (!s.enabled || peer.instance.empty() || s.role == Role::kFollower || !s.Known(identity) ||
            (s.role == Role::kCandidate && (!s.Eligible(identity) || peer.voted)))
        return std::nullopt;
    const bool vote = s.role == Role::kCandidate;
    const auto base = s.boundaries.front().position.index;
    const auto previous = vote ? s.Last().index : std::max(peer.probe, base);
    const auto& boundary = s.At(previous);
    ElectionRequest request{vote, s.Hard().term, boundary.position, boundary.prefix, vote ? 0U : s.committed};
    if (s.AsksToLead(identity, peer)) {
        const auto& end = s.boundaries.back();
        request.previous = end.position;
        request.prefix = end.prefix;
        request.transfer = s.handover->asked = true;
        request.sequence = ++peer.sequence;
        request.sent = s.now();
        return request;
    }
    if (!vote && peer.probe < base) {
        request.snapshot = s.Record(boundary);
    } else if (!vote && previous < s.Last().index && !peer.empty) {
        // Entries go out before the local sync completes. Only a receipt for
        // a durable copy counts, here as on the peer.
        std::size_t bytes = 0;
        for (const auto& entry : s.log.entries().subspan(static_cast<std::size_t>(previous - base))) {
            if (!request.entries.empty() && entry.payload.size() > kReplicationAppendBytes - bytes) break;
            request.entries.push_back(entry);
            bytes = std::min(kReplicationAppendBytes, bytes + entry.payload.size());
        }
    }
    peer.announced = request.commit;
    peer.reads_sent = request.reads = s.reads_begun;
    request.sequence = ++peer.sequence;
    peer.sent = request.sent = s.now();
    peer.in_flight = !request.entries.empty();
    return request;
}

ElectionReply ReplicationElection::Receive(const MemberIdentity& sender, std::string_view instance_id,
    const ElectionRequest& request) {
    auto reply = Answer(sender, instance_id, request);
    if (request.vote) return reply;
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    reply.copy = s.Copying();
    return reply;
}

ElectionReply ReplicationElection::Answer(const MemberIdentity& sender, std::string_view instance_id,
    const ElectionRequest& request) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    if (!request.vote) s.WaitForLog(lock);
    const auto reject = [&] {
        ElectionReply reply{s.Hard().term, false, s.Last().index};
        if (s.enabled && !request.vote) reply.applied = s.complete;
        return reply;
    };
    // This log can lack the entry that gave the sender a vote. Only a
    // committed removal ends its authority to campaign or lead.
    const auto peer = s.FindPeer(sender);
    if (!s.enabled || !peer || instance_id.empty() || peer->instance != instance_id ||
            !request.term || request.term < s.Hard().term || request.previous.term > request.term ||
            ((request.previous.term == 0) != (request.previous.index == 0)))
        return reject();
    EnterStatementDecision();
    if (request.term > s.Hard().term) s.Higher(request.term);
    if (request.vote) {
        // The candidate counts votes by its own configuration. It can need
        // this member before the entry granting its voting rights arrives.
        const auto choice = s.Hard().voted_for;
        if (s.Joining() || (choice != MemberIdentity{} && choice != sender) ||
                request.previous.term < s.Last().term ||
                (request.previous.term == s.Last().term && request.previous.index < s.Last().index) ||
                (request.previous == s.Last() && request.prefix != s.boundaries.back().prefix))
            return reject();
        if (choice == MemberIdentity{}) s.Persist(request.term, sender);
        s.ResetDeadline();
        return {s.Hard().term, true, request.previous.index, request.prefix};
    }
    if (s.role == Role::kLeader || (s.leader != MemberIdentity{} && s.leader != sender)) return reject();
    s.Follow(sender);
    s.ResetDeadline();
    if (s.Joining()) {
        // The tables that the entries change are not here, also if the leader
        // still has every entry since its genesis.
        s.WantFirst(request);
        return reject();
    }
    s.WriteStaged();
    const auto previous = request.previous;
    const bool present = previous.index >= s.boundaries.front().position.index && previous.index <= s.Last().index &&
        s.At(previous.index).position == previous;
    if (!present) {
        if (request.snapshot) s.Want(request);
        // The entry is compacted here, or another one has its place. Prove
        // the committed cut instead, so that the leader can continue above it.
        const auto& held = s.At(s.committed);
        return {s.Hard().term, false, held.position.index, held.prefix, s.complete};
    }
    if (s.At(previous.index).prefix != request.prefix) return reject();
    if (request.transfer) {
        // A question that arrives late finds another end of the log. Whoever scans a
        // table for the log could take no write as a leader.
        if (previous != s.Last() || !s.Electable() || !s.Eligible(s.local) || s.delayed || s.installing)
            return reject();
        s.Append(previous, {}, {}, previous.index);
        s.Campaign();
        return {s.Hard().term, true, previous.index, request.prefix, s.complete};
    }
    // The state after the last checked entry.
    Boundary end = s.At(previous.index);
    const auto& matched = end.position;
    const auto entries = std::span(request.entries).first(s.RoomFor(request.entries));
    std::vector<Boundary> added;
    added.reserve(entries.size());
    for (const auto& entry : entries) {
        if (matched.index == std::numeric_limits<std::uint64_t>::max() ||
                entry.position.index != matched.index + 1U || entry.position.term < matched.term ||
                !entry.position.term || entry.position.term > request.term) return reject();
        const auto prefix = ExtendDirectoryLogPrefix(end.prefix, entry);
        if (entry.position.index <= s.Last().index) {
            const auto& local = s.At(entry.position.index);
            if (local.position == entry.position) {
                // The digest proves that this is the entry that was checked before.
                if (local.prefix != prefix) return reject();
                end = local;
                added.push_back(end);
                continue;
            }
            if (entry.position.index <= s.committed) return reject();
        }
        if (IsTableEntry(entry)) {
            // An entry this version cannot apply must not count as stored.
            CheckTableEntry(entry);
            s.Follow(entry, &end);
        } else {
            const auto record = s.Decode(entry, end.users);
            CheckMembersTransition(record, entry.position, *end.members, matched);
            // The joint record has to be committed before its final one.
            if (record.kind == Kind::kFinal && end.members->index > std::max(request.commit, s.committed))
                return reject();
            State::Take(record, &end);
        }
        end.Count(entry);
        end.position = entry.position;
        end.prefix = prefix;
        added.push_back(end);
    }
    s.Append(previous, entries, std::move(added), request.commit);
    // A slow local sync must not count as silence of the leader.
    s.ResetDeadline();
    s.NoteCommit(request.commit);
    return {s.Hard().term, true, matched.index, s.At(matched.index).prefix, s.complete};
}

void ReplicationElection::Observe(const MemberIdentity& identity, const ElectionRequest& request,
    const ElectionReply& reply) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto found = s.FindPeer(identity);
    if (!s.enabled || !found || found->instance.empty()) return;
    // One that only introduced itself can have left the group in entries that
    // are not here yet. Its greeting then has no say about the term.
    if (!s.Known(identity)) return;
    auto& peer = *found;
    // A learner can hold a higher term from an abandoned joint change. The
    // leader must pass that term before the learner accepts its appends.
    if (reply.term > s.Hard().term) {
        s.Higher(reply.term);
        return;
    }
    if (request.transfer) {
        // A successor that campaigns answers with its new term. A late answer of the
        // one before says nothing about this one.
        if (s.HandsOver() && request.term == s.handover->term && s.handover->target == identity && s.handover->asked &&
                !reply.accepted) {
            s.handover->refused = true;
            s.changed.notify_all();
        }
        return;
    }
    if (reply.term != s.Hard().term || request.term != s.Hard().term ||
            request.sequence != peer.sequence || s.now() >= s.deadline) return;
    ++peer.sequence;
    peer.in_flight = false;
    if (request.vote) {
        if (s.role != Role::kCandidate || !s.Eligible(identity) || !reply.accepted ||
                reply.index != request.previous.index || reply.prefix != request.prefix) return;
        peer.voted = true;
        s.Elect();
        return;
    }
    if (s.role != Role::kLeader) return;
    peer.applied = reply.applied;
    peer.copy = reply.copy;
    peer.copy_heard = s.now();
    // Every other member has at least the entry of its first copy.
    const auto* const member = s.Known(identity);
    peer.empty = !reply.accepted && reply.index == 0U && member->admitted > 1U;
    if (!reply.accepted) {
        const bool held = reply.index >= s.boundaries.front().position.index && reply.index <= s.Last().index &&
            reply.prefix == s.At(reply.index).prefix;
        // This is still only a hint. The next append checks the position.
        if (held) peer.probe = reply.index;
        else if (peer.probe) peer.probe = std::min(peer.probe - 1U, reply.index);
        // Probe again at the heartbeat, not at once.
        peer.matched = 0U;
        peer.steady.reset();
        peer.stalled = false;
        if (s.HandsOver()) s.changed.notify_all();
        return;
    }
    // A receiver with a full backlog takes a part of the batch.
    if (reply.index < request.previous.index || reply.index - request.previous.index > request.entries.size()) return;
    const auto taken = static_cast<std::size_t>(reply.index - request.previous.index);
    const auto matched = taken == 0U ? request.previous : request.entries[taken - 1U].position;
    if (matched.index < s.boundaries.front().position.index || matched.index > s.Last().index ||
            s.At(matched.index).position != matched || reply.prefix != s.At(matched.index).prefix) return;
    peer.stalled = taken != request.entries.size();
    peer.probe = peer.matched = matched.index;
    // A receipt for a write and a later confirmation of its committed cut
    // are different messages. Neither can authorize a subsequent write.
    peer.confirmed = std::min(request.commit, matched.index);
    s.Contact(peer, request.sent);
    s.Answered(peer, request);
    s.Advance();
    s.changed.notify_all();
}

std::optional<ElectionRequest> ReplicationElection::Pulse(const MemberIdentity& identity) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto peer = s.FindPeer(identity);
    if (!s.enabled || !peer || s.role != Role::kLeader || peer->instance.empty() ||
            !peer->in_flight || s.now() - peer->sent < kReplicationHeartbeat)
        return std::nullopt;
    const auto& boundary = s.At(std::max(peer->matched, s.boundaries.front().position.index));
    ElectionRequest request{false, s.Hard().term, boundary.position, boundary.prefix, s.committed};
    request.sent = s.now();
    request.reads = s.reads_begun;
    return request;
}

void ReplicationElection::ObservePulse(const MemberIdentity& identity, const ElectionRequest& request,
    const ElectionReply& reply) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto peer = s.FindPeer(identity);
    if (!s.enabled || !peer || peer->instance.empty()) return;
    if (reply.term > s.Hard().term) {
        s.Higher(reply.term);
        return;
    }
    if (reply.accepted && reply.term == s.Hard().term && request.term == s.Hard().term && s.role == Role::kLeader &&
            s.now() < s.deadline) {
        peer->applied = reply.applied;
        s.Contact(*peer, request.sent);
        s.Answered(*peer, request);
    }
}

std::string_view ReplicationElection::WriteFence(std::uint64_t session_term) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    return s.Fence(session_term);
}

MembershipProposal ReplicationElection::Propose(std::uint64_t session_term, const MembershipChange& change) {
    using Change = MembershipChange::Kind;
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (const auto reason = s.Fence(session_term); !reason.empty()) return {.refusal = reason};
    // The committed configuration, as SHOW reports it. A change on its way has the
    // next reason, because it can still be replaced.
    if (change.configuration && *change.configuration != s.Settled().index) return {.refusal = "configuration_changed"};
    const auto& members = s.Latest();
    if (members.joint() || members.index > s.committed || s.HandsOver())
        return {.refusal = "membership_pending"};
    if (s.Last().index > std::numeric_limits<std::uint64_t>::max() - 2U) return {.refusal = "log_exhausted"};
    const auto stage = [&](Kind kind, const std::shared_ptr<GroupMembers>& next) -> MembershipProposal {
        const MembershipProposal proposal{session_term, next->index, kind == Kind::kJoint};
        EnterStatementDecision();
        try {
            s.Stage(kind, next);
            s.Advance();
        } catch (const std::runtime_error& failure) {
            if (s.enabled) throw;
            DeferLogMessage(LogLevel::kError, LogComponent::kRecovery, "membership publication requires recovery",
                {{"error", failure.what()}});
            return {.refusal = "outcome_unknown"};
        }
        return proposal;
    };
    // A voter and the learner that replaces it share one name.
    const auto find = [&](std::string_view name, bool votes) -> const MemberRecord* {
        const auto found = std::ranges::find_if(members.members,
            [&](const MemberRecord& record) { return record.voter == votes && record.name == name; });
        return found == members.members.end() ? nullptr : &*found;
    };
    const auto* const voter = find(change.member, true);
    const auto* const learner = find(change.member, false);
    if (voter == nullptr && learner == nullptr) return {.refusal = "unknown_member"};
    const auto next = std::make_shared<GroupMembers>(members);
    next->index = s.Last().index + 1U;
    // Whoever gets a vote, and whoever loses it.
    const MemberRecord* in = nullptr;
    const MemberRecord* out = nullptr;
    switch (change.kind) {
        case Change::kAdd:
            if (learner == nullptr) return {.refusal = "invalid_membership"};
            in = learner;
            out = members.Find(learner->replaces);
            break;
        case Change::kRemove:
            if (learner != nullptr) {
                // Also one that would replace a voter, which then keeps its vote.
                std::erase_if(next->members,
                    [&](const MemberRecord& record) { return record.identity == learner->identity; });
                return stage(Kind::kLearners, next);
            }
            if (std::ranges::count_if(members.members, &MemberRecord::voter) == 1)
                return {.refusal = "invalid_membership"};
            out = voter;
            break;
        case Change::kReplace: {
            if (voter == nullptr) return {.refusal = "invalid_membership"};
            if (change.successor) {
                in = find(*change.successor, false);
                if (in == nullptr)
                    return {.refusal = find(*change.successor, true) ? "invalid_membership" : "unknown_member"};
                // The vote is promised to another learner, or this one waits for
                // another vote.
                if ((learner != nullptr && learner != in) ||
                        (in->replaces != MemberIdentity{} && in->replaces != voter->identity))
                    return {.refusal = "ambiguous_replacement"};
                out = voter;
                break;
            }
            // Two servers with one name would both answer the clients, and mostly at one
            // address. So the old one has to be away.
            if (voter->identity == s.local || !s.Away(voter->identity)) return {.refusal = "member_alive"};
            if (learner != nullptr && !s.Away(learner->identity)) return {.refusal = "membership_pending"};
            const Applicant* found = nullptr;
            const auto time = s.now();
            for (const auto& entry : s.joining) {
                const auto& applicant = entry.second;
                if (applicant.record.name != change.member || time - applicant.asked >= kJoinMemory) continue;
                if (found != nullptr) return {.refusal = "ambiguous_replacement"};
                found = &applicant;
            }
            if (found == nullptr) return {.refusal = "no_replacement"};
            // A copy, because a failure below ends the leadership and clears the list.
            const auto applicant = *found;
            // The group can have changed since it asked.
            if (applicant.versions.entry_version < kReplicationEntryVersion ||
                    (s.Features() & ~applicant.versions.known_features) != 0U) return {.refusal = "member_feature"};
            if (s.EndpointTaken(applicant.record)) return {.refusal = "endpoint_in_use"};
            // An earlier replacement that was lost too gives its place.
            if (learner != nullptr)
                std::erase_if(next->members,
                    [&](const MemberRecord& record) { return record.identity == learner->identity; });
            if (next->members.size() >= kMaxGroupMembers) return {.refusal = "group_full"};
            auto& added = next->members.emplace_back(applicant.record);
            added.wants_vote = true;
            added.replaces = voter->identity;
            added.admitted = next->index;
            std::ranges::sort(next->members, {}, &MemberRecord::identity);
            const auto proposal = stage(Kind::kLearners, next);
            if (const auto peer = s.FindPeer(applicant.record.identity)) peer->versions = applicant.versions;
            s.joining.erase(applicant.record.identity);
            return proposal;
        }
    }
    // It would step down with writes on their way. Another member leads first.
    if (out != nullptr && out->identity == s.local) return {.refusal = "leader_removal"};
    std::vector<MemberIdentity> gains;
    std::vector<MemberIdentity> loses;
    if (in != nullptr) {
        const auto peer = s.FindPeer(in->identity);
        if (!peer || !s.Follows(*peer))
            return {.refusal = "learner_behind"};
        // It can still lack an entry that its program would refuse.
        if ((s.Features() & ~peer->versions.known_features) != 0U)
            return {.refusal = "member_feature"};
        gains.push_back(in->identity);
    }
    if (out != nullptr) loses.push_back(out->identity);
    const auto moved = s.Moved(gains, loses);
    // The change itself needs both majorities, and a voter that is connected but
    // far behind confirms nothing.
    if (s.Spare(*moved) < 0) return {.refusal = "would_lose_quorum"};
    return stage(Kind::kJoint, moved);
}

std::string_view ReplicationElection::Result(const MembershipProposal& proposal, bool wait) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    if (wait && !s.changed.wait_for(lock, 25 * kReplicationHeartbeat, [&] {
            return s.Outcome(proposal) != "pending";
        })) return "outcome_unknown";
    return s.Outcome(proposal);
}

std::string_view ReplicationElection::StageWrite(std::uint64_t session_term, std::vector<std::uint8_t> payload,
    DirectoryLogPosition& position, std::shared_ptr<const RangeRecords> ranges) {
    const auto digest = crypto::Sha256Of(payload);
    DirectoryLogEntry entry{{}, std::move(payload)};
    const auto users = UsersDigestsOf(entry);
    const auto digests = RangesDigestsOf(entry);
    const auto features = FeaturesOf(entry);
    const auto version = EntryVersionOf(entry);
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (const auto reason = s.Fence(session_term); !reason.empty()) return reason;
    // Under the same lock as every change of the members and of their programs. Every
    // member of a group can store the first version.
    if ((version > 1U || features != 0U) && !s.MembersWithout({version, features}).empty()) return "member_feature";
    if (s.Last().index == std::numeric_limits<std::uint64_t>::max()) return "log_exhausted";
    const DirectoryLogPosition next{s.Hard().term, s.Last().index + 1U};
    Boundary after = s.boundaries.back();
    if (users) {
        if (users->before != after.users)
            throw std::runtime_error("replication election: the users of this member are not those of its log");
        after.users = users->after;
    }
    after.features |= features;
    if (digests && ranges) {
        if (digests->before != after.ranges.digest)
            throw std::runtime_error("replication election: the ranges of this member are not those of its log");
        after.ranges = {digests->after, std::move(ranges)};
    } else if (digests) {
        FollowRanges(entry, s.manifest.features.incompat | after.features, &after.ranges);
    }
    after.entry_version = std::max(after.entry_version, version);
    after.position = entry.position = next;
    after.prefix = ExtendDirectoryLogPrefix(after.prefix, next, entry.payload.size(), digest);
    s.StageEntry(std::move(entry), std::move(after));
    position = next;
    return {};
}

bool ReplicationElection::SyncLog() {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    if (!s.enabled || s.log_busy || s.log_waiters != 0U || s.log.durable() == s.Last().index)
        return false;
    const auto batch = s.log.EncodePending();
    s.log_busy = true;
    s.writing_through = batch.through;
    lock.unlock();
    std::exception_ptr failure;
    try {
        s.log.Write(batch);
    } catch (const std::exception&) {
        failure = std::current_exception();
    }
    lock.lock();
    s.log_busy = false;
    if (failure) {
        // The end of the file is unknown. Only a restart may read it again.
        s.enabled = false;
        s.log.FinishPending(batch, false);
        s.Follow();
        std::rethrow_exception(failure);
    }
    s.log.FinishPending(batch, true);
    if (s.enabled) s.Advance();
    s.NotifyAll();
    return true;
}

void ReplicationElection::WaitForLogWork(std::stop_token stop) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    (void)s.log_work.wait(lock, stop, [&] {
        return s.enabled && !s.log_busy && s.log_waiters == 0U && s.log.durable() != s.Last().index;
    });
}

void ReplicationElection::WaitForPeerWork(const MemberIdentity& identity, ElectionClock::time_point deadline,
    std::stop_token stop) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    (void)s.peer_work.wait_until(lock, stop, deadline, [&] {
        // The peer can leave during the wait. One that rejected the last
        // request is retried by the heartbeat.
        const auto found = s.peers.find(identity);
        if (found == s.peers.end()) return false;
        const auto& peer = *found->second;
        if (!s.enabled) return false;
        if (s.role == Role::kCandidate) return peer.fresh && s.Eligible(identity);
        return s.role == Role::kLeader && (peer.fresh || s.AsksToLead(identity, peer) || (peer.matched != 0U && !peer.stalled &&
            (s.Last().index > peer.matched || s.committed > peer.announced ||
                s.reads_begun > peer.reads_sent)));
    });
}

ElectionProgress ReplicationElection::Progress() const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    return s.Progress();
}

ElectionProgress ReplicationElection::WaitForProgress(const ElectionProgress& seen,
    std::optional<ElectionClock::time_point> deadline, std::stop_token stop) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    const auto news = [&] { return s.Progress() != seen; };
    if (deadline) (void)s.apply_work.wait_until(lock, stop, *deadline, news);
    else (void)s.apply_work.wait(lock, stop, news);
    return s.Progress();
}

DirectoryLogEntry ReplicationElection::ReadyEntry(std::uint64_t index) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto base = s.boundaries.front().position.index;
    if (index <= base || index > s.Progress().ready) throw std::logic_error("the log entry is not ready to apply");
    return s.log.entries()[static_cast<std::size_t>(index - base - 1U)];
}

ElectionRead ReplicationElection::RequestRead() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (!s.enabled) return {.refusal = "replication_fenced"};
    if (s.role != Role::kLeader) return {.refusal = "not_leader"};
    ++s.reads_begun;
    // A single voter is a quorum by itself.
    s.ConfirmReads();
    s.peer_work.notify_all();
    return {.term = s.Hard().term, .round = s.reads_begun};
}

std::optional<std::uint64_t> ReplicationElection::ReadIndex(std::uint64_t term) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    // Before its term start commits, a leader does not know how much of its
    // log an earlier one has committed.
    if (!s.enabled || s.role != Role::kLeader || s.Hard().term != term || s.At(s.committed).position.term != term)
        return std::nullopt;
    return s.committed;
}

void ReplicationElection::NoteApplied(std::uint64_t index, std::uint64_t complete) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.consumed = std::max(s.consumed, index);
    s.complete = std::max(s.complete, complete);
}

void ReplicationElection::RecordApplied(std::uint64_t index, std::uint64_t retain_bytes, std::uint64_t hold) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    s.WaitForLog(lock);
    if (!s.enabled || index <= s.log.applied()) return;
    s.Publish([&] {
        s.log.RecordApplied(s.At(index).position, s.At(index).prefix);
        std::uint64_t retained = 0;
        for (const auto& entry : s.log.entries()) retained += entry.payload.size();
        if (retained <= retain_bytes) return;
        // Move well below the bound, so that the header rarely changes.
        auto base = s.boundaries.front().position.index;
        for (const auto& entry : s.log.entries()) {
            if (retained <= retain_bytes / 2U || base == index) break;
            // A member still reads a copy of the directory at `hold` and then
            // needs what follows. It delays the cut, but does not prevent it.
            if (base == hold && retained / 2U <= retain_bytes) break;
            retained -= entry.payload.size();
            ++base;
        }
        const auto boundary = s.At(base);
        s.log.MoveBase(boundary.position, boundary.prefix, s.Record(boundary));
        s.boundaries.erase(s.boundaries.begin(), s.boundaries.begin() + static_cast<std::ptrdiff_t>(s.Offset(base)));
    });
    s.changed.notify_all();
}

void ReplicationElection::Fence() noexcept {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.Disable();
}

}  // namespace chunkdb
