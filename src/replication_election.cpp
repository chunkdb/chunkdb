#include "replication_election.hpp"

#include <algorithm>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <random>
#include <stdexcept>
#include <utility>
#include <vector>

#include "chunkdb/logging.hpp"
#include "replication_snapshot.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {

using Time = ElectionClock::time_point;
using Mask = std::uint64_t;

Mask Bit(std::size_t index) { return Mask{1} << index; }

struct Boundary {
    DirectoryLogPosition position{};
    crypto::Sha256Digest prefix{};
    VoterConfiguration configuration{};
};

struct Peer {
    std::string instance{};
    std::uint64_t sequence = 0;
    std::uint64_t probe = 0;
    std::uint64_t matched = 0;
    std::uint64_t confirmed = 0;
};

enum class Role { kFollower, kCandidate, kLeader };

ReplicationDirectoryLog OpenLog(const std::filesystem::path& root, const DataDirManifest& manifest) {
    if (!manifest.replication_membership || !manifest.replication_term_vote ||
            !HasDistinctReplicationEndpoints(*manifest.replication_membership))
        throw std::invalid_argument("elections require membership, a durable term and distinct endpoints");
    auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt);
    if (!log || log->committed() != log->applied())
        throw std::invalid_argument("elections require a fully replayed log");
    log->Confirm();
    return std::move(*log);
}

}  // namespace

struct ReplicationElection::State {
    mutable std::mutex mutex;
    std::condition_variable changed;
    const std::filesystem::path root;
    DataDirManifest manifest;
    ReplicationDirectoryLog log;
    const ReplicationMembership membership;
    const std::size_t local;
    std::vector<Peer> peers;
    // The first boundary is the snapshot (or genesis), followed by the
    // retained durable suffix, including uncommitted configuration changes.
    std::vector<Boundary> boundaries;
    std::uint64_t legacy_end = 0;
    std::uint64_t committed = 0;
    crypto::Sha256Digest users{};
    crypto::Sha256Digest catalog{};
    std::function<Time()> now;
    std::mt19937_64 random;
    Time deadline{};
    Time round_start{};
    Role role = Role::kFollower;
    std::string leader{};
    Mask votes = 0;
    Mask contacts = 0;
    bool enabled;
    // The leader's last offer that appends alone cannot satisfy.
    std::optional<ElectionDirectory> wanted{};

    State(const std::filesystem::path& directory, const DataDirManifest& admitted,
        const ReplicationElectionOptions* options)
        : root(directory), manifest(admitted), log(OpenLog(root, manifest)),
          membership(*manifest.replication_membership), local(Index(membership.local_member)),
          peers(membership.voters.size()), committed(log.committed()),
          now(options ? options->now : ElectionClock::now),
          random(options && options->seed ? *options->seed : std::random_device{}()), enabled(options != nullptr) {
        const auto registry = ReadUsersFileImage(root);
        const auto revision = ReadCatalogRevision(root);
        if (!registry || !revision || revision->in_progress)
            throw std::invalid_argument("elections require a settled catalog");
        users = crypto::Sha256Of(*registry);
        catalog = crypto::Sha256Of(EncodeCatalogRevision(*revision));
        const auto& base = log.snapshot();
        Boundary first{.position = base.entry.position, .configuration = BootstrapConfiguration(membership)};
        if (first.position.index) {
            first.prefix = ExtendDirectoryLogPrefix(base.preceding_prefix, base.entry);
            if (IsElectionEntry(base.entry)) first.configuration = Decode(base.entry).configuration;
            else legacy_end = first.position.index;
        }
        boundaries.push_back(first);
        for (const auto& entry : log.entries()) {
            auto configuration = Latest();
            if (IsElectionEntry(entry)) {
                if (!Hard().participating) throw std::invalid_argument("election record before election admission");
                const auto record = Decode(entry);
                CheckElectionTransition(record, entry.position, configuration, Last());
                configuration = record.configuration;
            } else {
                if (entry.position.index > committed)
                    throw std::invalid_argument("cannot elect with an unverified legacy suffix");
                legacy_end = entry.position.index;
            }
            boundaries.push_back({entry.position, ExtendDirectoryLogPrefix(boundaries.back().prefix, entry), configuration});
        }
        if (At(committed).prefix != log.applied_prefix() || Last().term > Hard().term)
            throw std::invalid_argument("election log and durable member state disagree");
        if (!enabled) return;
        // Check room for every future vote before making participation
        // durable, even on a member with a nearly full manifest.
        auto check = manifest;
        for (const auto& peer : membership.voters) {
            check.replication_term_vote = ReplicationTermVote{1U, peer.member, true};
            (void)SerializeDataDirManifest(check);
        }
        Persist(Hard().term, Hard().voted_for);
        ResetDeadline();
    }

    const ReplicationTermVote& Hard() const { return *manifest.replication_term_vote; }
    DirectoryLogPosition Last() const { return boundaries.back().position; }
    VoterConfiguration Latest() const { return boundaries.back().configuration; }
    const Boundary& At(std::uint64_t index) const {
        return boundaries.at(static_cast<std::size_t>(index - boundaries.front().position.index));
    }
    std::size_t Index(std::string_view name) const {
        const auto found = std::ranges::find(membership.voters, name, &ReplicationVoter::member);
        if (found == membership.voters.end()) throw std::invalid_argument("unknown replication member");
        return static_cast<std::size_t>(found - membership.voters.begin());
    }
    bool Eligible(std::size_t id) const {
        return ((Latest().voters | Latest().incoming) & Bit(id)) != 0U;
    }
    // Retirement takes effect when the final entry commits. Until then the
    // removed voter may hold the only log that can still win an election.
    bool Removed(std::size_t id) const { return (At(committed).configuration.retired & Bit(id)) != 0U; }
    bool Electable() const { return (Eligible(local) || (Latest().retired & Bit(local))) && !Removed(local); }
    ElectionCatalogEntry Decode(const DirectoryLogEntry& entry) const {
        const auto record = DecodeElectionEntry(entry, membership);
        if (entry.position.index == legacy_end + 1U && record.kind != ElectionRecord::kTermStart)
            throw std::invalid_argument("election history must begin with a term start");
        if (record.users != users || record.catalog != catalog)
            throw std::invalid_argument("election record differs from the applied catalog");
        return record;
    }

    void ResetDeadline() {
        const auto interval = kReplicationHeartbeat.count();
        deadline = now() + std::chrono::milliseconds(
            std::uniform_int_distribution<std::int64_t>(5 * interval, 10 * interval)(random));
    }
    void Follow(std::string_view id = {}) {
        role = Role::kFollower;
        leader = id;
        votes = contacts = 0;
        changed.notify_all();
    }

    // A failed sync may have replaced a file. Never resume voting or
    // acknowledge a receipt from this instance until startup checks it.
    template <class Action>
    void Publish(Action action) {
        try {
            action();
        } catch (const std::exception&) {
            enabled = false;
            Follow();
            throw;
        }
    }

    void Persist(std::uint64_t term, std::string vote) {
        Publish([&] { PersistReplicationTermVote(root, manifest, {term, std::move(vote), true}); });
    }

    void Higher(std::uint64_t term) {
        Follow();
        Persist(term, {});
    }

    // The caller first validates the preceding position, prefix and
    // configuration. The log limits commit to the matched part of the RPC.
    void Append(DirectoryLogPosition previous, const DirectoryLogEntry* entry, VoterConfiguration configuration,
        std::uint64_t commit) {
        const auto matched = entry ? entry->position : previous;
        const bool replaces = entry && (matched.index > Last().index || At(matched.index).position != matched);
        if (!replaces && (commit <= committed || matched.index <= committed)) return;
        const auto prefix = replaces ? ExtendDirectoryLogPrefix(At(previous.index).prefix, *entry)
                                     : crypto::Sha256Digest{};
        Publish([&] {
            const auto batch = entry ? std::span(entry, 1U) : std::span<const DirectoryLogEntry>{};
            if (log.Append(previous, batch, commit) != matched)
                throw std::runtime_error("replication append lost its checked predecessor");
            if (replaces) {
                const auto base = log.snapshot().entry.position.index;
                const auto drop = base - boundaries.front().position.index;
                boundaries.erase(boundaries.begin(), boundaries.begin() + static_cast<std::ptrdiff_t>(drop));
                boundaries.resize(static_cast<std::size_t>(matched.index - base));
                boundaries.push_back({matched, prefix, configuration});
            }
            while (log.applied() < log.committed()) log.AdvanceApplied(At(log.applied() + 1U).position);
            committed = log.committed();
        });
        changed.notify_all();
    }

    // Whether a committed record of the leader can replace local history. The
    // caller has checked the sender's term.
    std::optional<ElectionCatalogEntry> CheckBase(const DirectoryLogSnapshot& base, std::uint64_t commit) const {
        const auto position = base.entry.position;
        const auto& held = At(committed);
        if (position.index <= committed || commit < position.index || position.term < held.position.term ||
                position.term > Hard().term || !IsElectionEntry(base.entry) ||
                (position.index == committed + 1U && base.preceding_prefix != held.prefix))
            return std::nullopt;
        // A committed member never leaves this record: a voter stays one or
        // retires, and a retired identity cannot return. A committed joint
        // change can still be pending there, but it cannot disappear.
        const auto record = DecodeElectionEntry(base.entry, membership);
        const auto& configuration = record.configuration;
        const auto& known = held.configuration;
        const auto settled = configuration.voters | configuration.retired;
        if (((known.voters | known.retired) & ~settled) || (known.incoming & ~(settled | configuration.incoming)) ||
                (known.retired & ~configuration.retired))
            return std::nullopt;
        return record;
    }

    void Rebase(DirectoryLogPosition position, const crypto::Sha256Digest& prefix, VoterConfiguration configuration) {
        boundaries.assign(1U, Boundary{position, prefix, configuration});
        // A private suffix that matches the new base stays in the log.
        for (const auto& entry : log.entries()) {
            const auto extended = ExtendDirectoryLogPrefix(boundaries.back().prefix, entry);
            boundaries.push_back({entry.position, extended, DecodeElectionEntry(entry, membership).configuration});
        }
        committed = log.committed();
        legacy_end = 0;
        wanted.reset();
    }

    // Replace local history with the leader's committed base. The caller has
    // checked the sender's term and that this log lacks the position. If the
    // record names the applied catalog, it completes the cut. Otherwise this
    // member needs the leader's whole directory, which arrives separately.
    bool Install(const ElectionRequest& request) {
        const auto position = request.previous;
        DirectoryLogSnapshot base{.entry = {position, request.snapshot->payload},
            .preceding_prefix = request.snapshot->preceding};
        const auto record = CheckBase(base, request.commit);
        if (!record || ExtendDirectoryLogPrefix(base.preceding_prefix, base.entry) != request.prefix) return false;
        if (record->users != users || record->catalog != catalog) {
            wanted = ElectionDirectory{leader, Hard().term, position};
            return false;
        }
        (void)Decode(base.entry);
        Publish([&] {
            InstallElectionBase(root, manifest, log, std::move(base));
            Rebase(position, request.prefix, record->configuration);
        });
        // Slow storage must not count as silence of the leader.
        ResetDeadline();
        changed.notify_all();
        return true;
    }

    void Stage(ElectionRecord kind, VoterConfiguration configuration) {
        if (Last().index == std::numeric_limits<std::uint64_t>::max())
            throw std::overflow_error("replication log index exhausted");
        const DirectoryLogEntry entry{{Hard().term, Last().index + 1U},
            EncodeElectionEntry({kind, configuration, users, catalog})};
        Append(Last(), &entry, configuration, committed);
    }

    Mask Receipts(std::uint64_t index, bool confirmed) const {
        Mask receipts = Bit(local);
        for (std::size_t i = 0; i < peers.size(); ++i) {
            if ((confirmed ? peers[i].confirmed : peers[i].matched) >= index) receipts |= Bit(i);
        }
        return receipts;
    }

    void Advance() {
        // There is at most one current-term proposal outstanding. Committing
        // its prefix can also finish an inherited joint configuration.
        while (role == Role::kLeader && Last().index > committed && Last().term == Hard().term &&
                Latest().Quorum(Receipts(Last().index, false))) {
            Append(Last(), nullptr, Latest(), Last().index);
            if (!Eligible(local)) {
                Follow();
            } else if (Latest().incoming) {
                Stage(ElectionRecord::kFinal, Latest().Final());
            }
        }
    }

    void Elect() {
        if (!Latest().Quorum(votes)) return;
        for (auto& peer : peers) {
            peer.probe = Last().index;
            peer.matched = peer.confirmed = 0;
        }
        Stage(ElectionRecord::kTermStart, Latest());
        role = Role::kLeader;
        leader = membership.local_member;
        contacts = Bit(local);
        round_start = now();
        ResetDeadline();
        Advance();
    }

    void Tick() {
        if (!enabled || now() < deadline) return;
        if (role == Role::kLeader) {
            if (!Latest().Quorum(Bit(local))) Follow();
            ResetDeadline();
            return;
        }
        if (!Electable()) return;
        if (Hard().term == std::numeric_limits<std::uint64_t>::max()) {
            Follow();
            enabled = false;
            return;
        }
        Persist(Hard().term + 1U, membership.local_member);
        role = Role::kCandidate;
        leader.clear();
        votes = Bit(local);
        ResetDeadline();
        Elect();
    }

    std::string_view Fence(std::uint64_t session_term) const {
        if (!enabled) return "replication_fenced";
        if (session_term != Hard().term) return "stale_term";
        if (role != Role::kLeader) return "not_leader";
        if ((now() >= deadline && !Latest().Quorum(Bit(local))) || At(committed).position.term != Hard().term)
            return "no_quorum";
        return {};
    }

    std::string_view Outcome(const MembershipProposal& proposal) const {
        if (!proposal.refusal.empty()) return proposal.refusal;
        if (!Fence(proposal.term).empty()) return "outcome_unknown";
        if (committed < proposal.index || !At(proposal.index).configuration.Quorum(Receipts(proposal.index, true)))
            return "pending";
        return {};
    }
};

ReplicationElection::ReplicationElection(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationElectionOptions* options)
    : instance(StoreIdHex(NewStoreId())), state_(std::make_unique<State>(root, manifest, options)) {}

ReplicationElection::~ReplicationElection() = default;

std::string ReplicationElection::CatalogCut() const {
    // Legacy pinned receivers can share genesis but differ in the catalog
    // they installed. Only identical settled metadata can enter one election.
    std::lock_guard lock(state_->mutex);
    crypto::Sha256 digest;
    digest.Update(state_->users);
    digest.Update(state_->catalog);
    return ReplicationDigestHex(digest.Finish());
}

bool ReplicationElection::MayHoldAnotherCatalog(std::string_view name) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    // Voters must start from one settled catalog. A member without a vote can
    // take a newer one from the leader.
    return !s.Eligible(s.local) || !s.Eligible(s.Index(name));
}

std::optional<DirectoryLogSnapshot> ReplicationElection::CommittedCut() const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto& boundary = s.At(s.committed);
    if (!s.enabled || s.role != Role::kLeader || boundary.position.term != s.Hard().term) return std::nullopt;
    const auto& base = s.log.snapshot();
    if (base.entry.position.index == s.committed) return base;
    const auto offset = static_cast<std::size_t>(s.committed - base.entry.position.index - 1U);
    return DirectoryLogSnapshot{.entry = s.log.entries()[offset], .preceding_prefix = s.At(s.committed - 1U).prefix};
}

std::optional<ElectionDirectory> ReplicationElection::WantedDirectory() const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (!s.enabled || !s.wanted || s.wanted->leader != s.leader || s.wanted->term != s.Hard().term ||
            s.wanted->position.index <= s.committed) return std::nullopt;
    return s.wanted;
}

std::shared_ptr<const ReplicationGenesis> ReplicationElection::InstallDirectory(const ElectionDirectory& source,
    ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage, const std::function<void()>& admit,
    const std::function<void()>& begin) {
    auto& s = *state_;
    const auto position = snapshot.boundary.entry.position;
    // A new term, another leader or a newer local cut can overtake a slow
    // transfer. Check under the lock that serializes all three with the guard.
    const auto check = [&] {
        std::optional<ElectionCatalogEntry> record;
        if (s.enabled && s.role == Role::kFollower && s.leader == source.leader && s.Hard().term == source.term)
            record = s.CheckBase(snapshot.boundary, position.index);
        if (!record) throw std::runtime_error("replication election: the directory snapshot is superseded");
        return *record;
    };
    DataDirManifest admitted;
    {
        std::lock_guard lock(s.mutex);
        (void)check();
        admitted = s.manifest;
        PruneManagedTables(s.root, s.log, snapshot.tree.digest, /*reuse=*/true);
    }
    StageElectionDirectory(s.root, admitted, snapshot, stage);
    admit();
    std::lock_guard lock(s.mutex);
    const auto record = check();
    begin();
    std::shared_ptr<const ReplicationGenesis> inventory;
    s.Publish([&] {
        inventory = chunkdb::InstallElectionDirectory(s.root, s.manifest, s.log, snapshot);
        s.users = record.users;
        s.catalog = record.catalog;
        s.Rebase(position, s.log.applied_prefix(), record.configuration);
    });
    s.ResetDeadline();
    s.changed.notify_all();
    return inventory;
}

ElectionStatus ReplicationElection::Status() const {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto role = !s.enabled ? "fenced" : s.role == Role::kLeader ? "leader" :
        s.role == Role::kCandidate ? "candidate" : s.Eligible(s.local) ? "follower" :
        (s.Latest().retired & Bit(s.local)) ? "removed" : "learner";
    return {s.Hard(), role, s.leader, s.Last(), s.At(s.committed).position, s.At(s.committed).configuration,
        s.enabled, s.Fence(s.Hard().term).empty(), s.deadline};
}

void ReplicationElection::Tick() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.Tick();
}

void ReplicationElection::SetPeerInstance(std::string_view name, std::string instance_id) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    auto& peer = s.peers[s.Index(name)];
    if (peer.instance != instance_id) {
        peer.instance = std::move(instance_id);
        ++peer.sequence;
        peer.matched = peer.confirmed = 0;
    }
}

std::optional<ElectionRequest> ReplicationElection::Request(std::string_view name) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto id = s.Index(name);
    auto& peer = s.peers[id];
    if (!s.enabled || id == s.local || peer.instance.empty() || s.role == Role::kFollower ||
            (s.role == Role::kCandidate && (!s.Eligible(id) || (s.votes & Bit(id)))))
        return std::nullopt;
    const bool vote = s.role == Role::kCandidate;
    // Only election records are eligible for live transfer on this connection.
    // Older after-images reach a member inside the leader's directory.
    const auto previous = vote ? s.Last().index :
        std::max({peer.probe, s.boundaries.front().position.index, s.legacy_end});
    const auto& boundary = s.At(previous);
    ElectionRequest request{vote, s.Hard().term, boundary.position, boundary.prefix, vote ? 0U : s.committed};
    const auto base = s.boundaries.front().position.index;
    if (!vote && peer.probe < std::max(base, s.legacy_end)) {
        // The peer ends below the retained suffix or conflicts at the base.
        // An older after-image at the base cannot be sent, so name the last
        // committed record instead.
        const auto offered = s.legacy_end < base ? base : s.committed;
        if (offered > s.legacy_end) {
            const auto& snapshot = s.log.snapshot();
            const auto& record = s.At(offered);
            request.previous = record.position;
            request.prefix = record.prefix;
            request.snapshot = offered == base
                ? ElectionSnapshot{snapshot.preceding_prefix, snapshot.entry.payload}
                : ElectionSnapshot{s.At(offered - 1U).prefix,
                    s.log.entries()[static_cast<std::size_t>(offered - base - 1U)].payload};
        }
    } else if (!vote && previous < s.Last().index) {
        request.entry = s.log.entries()[static_cast<std::size_t>(previous - base)];
    }
    request.sequence = ++peer.sequence;
    request.sent = s.now();
    return request;
}

ElectionReply ReplicationElection::Receive(std::string_view name, std::string_view instance_id,
    const ElectionRequest& request) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto id = s.Index(name);
    const auto reject = [&] { return ElectionReply{s.Hard().term, false, s.Last().index}; };
    if (!s.enabled || id == s.local || instance_id.empty() || s.peers[id].instance != instance_id ||
            !request.term || request.term < s.Hard().term || request.previous.term > request.term ||
            ((request.previous.term == 0) != (request.previous.index == 0)))
        return reject();
    // This log can lack the entry that admitted the sender as a voter. Only
    // a committed removal ends its authority to campaign or lead.
    if (s.Removed(id)) return reject();
    EnterStatementDecision();
    if (request.term > s.Hard().term) s.Higher(request.term);
    if (request.vote) {
        // The candidate counts votes by its own configuration. It can need
        // this member before the entry granting its voting rights arrives.
        const auto& choice = s.Hard().voted_for;
        if ((!choice.empty() && choice != name) ||
                request.previous.term < s.Last().term ||
                (request.previous.term == s.Last().term && request.previous.index < s.Last().index) ||
                (request.previous == s.Last() && request.prefix != s.boundaries.back().prefix))
            return reject();
        if (choice.empty()) s.Persist(request.term, std::string(name));
        s.ResetDeadline();
        return {s.Hard().term, true, request.previous.index, request.prefix};
    }
    if (s.role == Role::kLeader || (!s.leader.empty() && s.leader != name)) return reject();
    s.Follow(name);
    s.ResetDeadline();
    const auto previous = request.previous;
    const bool present = previous.index >= s.boundaries.front().position.index && previous.index <= s.Last().index &&
        s.At(previous.index).position == previous;
    if (!present && request.snapshot && s.Install(request))
        return {s.Hard().term, true, previous.index, request.prefix};
    if (previous.index < s.boundaries.front().position.index) {
        // The entry is compacted here. Prove the committed cut instead, so
        // that the leader can continue above it.
        const auto& held = s.At(s.committed);
        return {s.Hard().term, false, held.position.index, held.prefix};
    }
    if (!present || s.At(previous.index).prefix != request.prefix) return reject();
    auto configuration = s.At(previous.index).configuration;
    auto matched = previous;
    if (request.entry) {
        const auto& entry = *request.entry;
        if (previous.index == std::numeric_limits<std::uint64_t>::max() ||
                entry.position.index != previous.index + 1U || entry.position.term < previous.term ||
                !entry.position.term || entry.position.term > request.term) return reject();
        const auto record = s.Decode(entry);
        CheckElectionTransition(record, entry.position, configuration, previous);
        if (record.kind == ElectionRecord::kFinal && previous.index > std::max(request.commit, s.committed))
            return reject();
        configuration = record.configuration;
        matched = entry.position;
        if (matched.index <= s.Last().index) {
            const auto& local = s.At(matched.index);
            if (local.position == matched) {
                if (local.prefix != ExtendDirectoryLogPrefix(request.prefix, entry)) return reject();
            } else if (matched.index <= s.committed) return reject();
        }
    }
    s.Append(previous, request.entry ? &*request.entry : nullptr, configuration, request.commit);
    return {s.Hard().term, true, matched.index, s.At(matched.index).prefix};
}

void ReplicationElection::Observe(std::string_view name, const ElectionRequest& request, const ElectionReply& reply) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto id = s.Index(name);
    auto& peer = s.peers[id];
    if (!s.enabled || id == s.local || peer.instance.empty()) return;
    // A learner can hold a higher term from an abandoned joint change. The
    // leader must pass that term before the learner accepts its appends.
    if (reply.term > s.Hard().term && !s.Removed(id)) {
        s.Higher(reply.term);
        return;
    }
    if (reply.term != s.Hard().term || request.term != s.Hard().term ||
            request.sequence != peer.sequence || s.now() >= s.deadline) return;
    ++peer.sequence;
    if (request.vote) {
        if (s.role != Role::kCandidate || !s.Eligible(id) || !reply.accepted ||
                reply.index != request.previous.index || reply.prefix != request.prefix) return;
        s.votes |= Bit(id);
        s.Elect();
        return;
    }
    if (s.role != Role::kLeader) return;
    if (!reply.accepted) {
        const bool held = reply.index > request.previous.index &&
            reply.index >= s.boundaries.front().position.index && reply.index <= s.Last().index &&
            reply.prefix == s.At(reply.index).prefix;
        // This is still only a hint. The next append checks the position.
        if (held) peer.probe = reply.index;
        else if (peer.probe) peer.probe = std::min(peer.probe - 1U, reply.index);
        return;
    }
    const auto matched = request.entry ? request.entry->position : request.previous;
    if (reply.index != matched.index || matched.index < s.boundaries.front().position.index ||
            matched.index > s.Last().index || s.At(matched.index).position != matched ||
            reply.prefix != s.At(matched.index).prefix) return;
    peer.probe = peer.matched = matched.index;
    // A receipt for a write and a later confirmation of its committed cut
    // are different messages. Neither can authorize a subsequent write.
    peer.confirmed = std::min(request.commit, matched.index);
    if (request.sent >= s.round_start) {
        s.contacts |= Bit(id);
        if (s.Latest().Quorum(s.contacts)) {
            s.contacts = Bit(s.local);
            s.round_start = s.now();
            s.ResetDeadline();
        }
    }
    s.Advance();
    s.changed.notify_all();
}

std::string_view ReplicationElection::WriteFence(std::uint64_t session_term) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    return s.Fence(session_term);
}

MembershipProposal ReplicationElection::Propose(std::uint64_t session_term, bool add, std::string_view member) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (const auto reason = s.Fence(session_term); !reason.empty()) return {.refusal = reason};
    auto joint = s.Latest();
    if (joint.incoming || s.committed != s.Last().index)
        return {.refusal = "membership_pending"};
    const auto& members = s.membership.voters;
    const auto found = std::ranges::find(members, member, &ReplicationVoter::member);
    if (found == members.end()) return {.refusal = "unknown_member"};
    const auto id = s.Index(member);
    if (add == s.Eligible(id) || (joint.retired & Bit(id)) || (!add && joint.voters == Bit(id)))
        return {.refusal = "invalid_membership"};
    if (add && s.peers[id].confirmed < s.committed) return {.refusal = "learner_behind"};
    if (s.committed > std::numeric_limits<std::uint64_t>::max() - 2U)
        return {.refusal = "log_exhausted"};
    joint.incoming = joint.voters ^ Bit(id);
    const MembershipProposal proposal{session_term, s.committed + 2U};
    EnterStatementDecision();
    try {
        s.Stage(ElectionRecord::kJoint, joint);
        s.Advance();
    } catch (const std::runtime_error& failure) {
        if (s.enabled) throw;
        LogMessage(LogLevel::kError, LogComponent::kRecovery, "membership publication requires recovery",
            {{"error", failure.what()}});
        return {.refusal = "outcome_unknown"};
    }
    return proposal;
}

std::string_view ReplicationElection::Result(const MembershipProposal& proposal, bool wait) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    if (wait && !s.changed.wait_for(lock, 25 * kReplicationHeartbeat, [&] {
            return s.Outcome(proposal) != "pending";
        })) return "outcome_unknown";
    return s.Outcome(proposal);
}

}  // namespace chunkdb
