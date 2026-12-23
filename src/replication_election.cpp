#include "replication_election.hpp"

#include <algorithm>
#include <condition_variable>
#include <exception>
#include <limits>
#include <mutex>
#include <random>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunkdb/logging.hpp"
#include "replication_snapshot.hpp"
#include "replication_write_entry.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "users.hpp"
#include "wait_test_hook.hpp"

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
    // The commit index of the last request.
    std::uint64_t announced = 0;
    bool synchronous = false;
    // It took only a part of the last append, or none.
    bool stalled = false;
    // An append is on its way since `sent`.
    bool in_flight = false;
    Time sent{};
};

// A learner this far behind the commit index counts as caught up when
// entries keep arriving.
constexpr std::uint64_t kLearnerLag = 1024U;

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
    // The thread that writes the log, the one that applies, and the peers'.
    std::condition_variable_any log_work;
    std::condition_variable_any apply_work;
    std::condition_variable_any peer_work;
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
    const bool synchronous;
    // One owner of the log file at a time. A batch is written without the
    // mutex, so that votes, receipts and new entries do not wait for a disk.
    bool log_busy = false;
    // Others that wait for the file. The next batch lets them go first, or
    // constant writes would keep it busy for good.
    std::size_t log_waiters = 0;
    std::uint64_t writing_through = 0;
    // The last entry that changed the voter configuration, 0 before any.
    std::uint64_t configured = 0;
    // The last entry that the tables have, durably or not.
    std::uint64_t consumed = 0;
    // The leader's last offer that appends alone cannot satisfy.
    std::optional<ElectionDirectory> wanted{};
    bool installing = false;

    State(const std::filesystem::path& directory, const DataDirManifest& admitted,
        const ReplicationElectionOptions* options)
        : root(directory), manifest(admitted), log(OpenLog(root, manifest)),
          membership(*manifest.replication_membership), local(Index(membership.local_member)),
          peers(membership.voters.size()), committed(log.committed()),
          now(options ? options->now : ElectionClock::now),
          random(options && options->seed ? *options->seed : std::random_device{}()), enabled(options != nullptr),
          synchronous(manifest.replication_term_vote->synchronous), consumed(log.applied()) {
        const auto registry = ReadUsersFileImage(root);
        const auto revision = ReadCatalogRevision(root);
        if (!registry || !revision || revision->in_progress)
            throw std::invalid_argument("elections require a settled catalog");
        users = crypto::Sha256Of(*registry);
        catalog = crypto::Sha256Of(EncodeCatalogRevision(*revision));
        const auto& base = log.snapshot();
        Boundary first{.position = base.entry.position, .configuration = BootstrapConfiguration(membership)};
        if (first.position.index) {
            first.prefix = log.base_prefix();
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
                if (record.configuration != configuration) configured = entry.position.index;
                configuration = record.configuration;
            } else if (IsTableEntry(entry)) {
                if (!synchronous) throw std::invalid_argument("a write entry requires synchronous writes");
            } else {
                if (entry.position.index > committed)
                    throw std::invalid_argument("cannot elect with an unverified legacy suffix");
                legacy_end = entry.position.index;
            }
            boundaries.push_back({entry.position, ExtendDirectoryLogPrefix(boundaries.back().prefix, entry), configuration});
        }
        if (committed != log.applied() || At(committed).prefix != log.applied_prefix() || Last().term > Hard().term)
            throw std::invalid_argument("election log and durable member state disagree");
        if (!enabled) return;
        // Check room for every future vote before making participation
        // durable, even on a member with a nearly full manifest.
        auto check = manifest;
        if (synchronous) SetDataDirVersionFloor(&check, std::numeric_limits<std::uint64_t>::max());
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
    // Whether the position is committed and not below the log's base.
    bool Committed(DirectoryLogPosition position) const {
        return position.index <= committed && position.index >= boundaries.front().position.index &&
            At(position.index).position == position;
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
        if (synchronous && role == Role::kLeader && enabled) DropUnwritten();
        role = Role::kFollower;
        leader = id;
        votes = contacts = 0;
        NotifyAll();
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
    void Cut(std::uint64_t index) {
        boundaries.erase(boundaries.begin() + static_cast<std::ptrdiff_t>(Offset(index) + 1U), boundaries.end());
        // The configuration can only have changed at a dropped entry.
        while (configured > index) {
            auto at = index;
            while (at > boundaries.front().position.index && At(at - 1U).configuration == At(at).configuration) --at;
            configured = at > boundaries.front().position.index ? at : 0U;
        }
    }
    // Entries that no batch holds were never durable here, and no peer can
    // count this member for them. A quorum of peers can commit one before
    // the local sync, and a committed entry stays.
    void DropUnwritten() {
        const auto kept = std::max(log_busy ? writing_through : log.durable(), committed);
        if (Last().index <= kept) return;
        log.DropStaged(kept);
        Cut(kept);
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

    // The same for a segmented log. Application belongs to the thread that
    // owns the tables, so the applied position does not move here.
    void AppendSegmented(DirectoryLogPosition previous, std::span<const DirectoryLogEntry> entries,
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
                if (boundary.configuration != Latest()) configured = index;
                boundaries.push_back(std::move(boundary));
            }
            committed = log.committed();
        });
        if (committed != before) apply_work.notify_all();
        changed.notify_all();
    }

    // Whether a committed record of the leader can replace local history. The
    // caller has checked the sender's term.
    std::optional<ElectionCatalogEntry> CheckBase(const DirectoryLogSnapshot& base, std::uint64_t commit) const {
        const auto position = base.entry.position;
        const auto& held = At(committed);
        if (position.index <= committed || commit < position.index || position.term < held.position.term ||
                position.term > Hard().term || !IsElectionEntry(base.entry) ||
                (!synchronous && position.index == committed + 1U && base.preceding_prefix != held.prefix))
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
        consumed = log.applied();
        configured = legacy_end = 0;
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

    // The first of the leader's records that this log cannot continue from.
    // Its tables follow the log, so only a copy of the directory helps.
    void Want(const ElectionRequest& request) {
        const auto position = request.previous;
        const DirectoryLogSnapshot base{.entry = {position, request.snapshot->payload}};
        if (CheckBase(base, request.commit)) wanted = ElectionDirectory{leader, Hard().term, position};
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

    void Contact(std::size_t id, Time sent) {
        if (sent < round_start) return;
        contacts |= Bit(id);
        if (!Latest().Quorum(contacts)) return;
        contacts = Bit(local);
        round_start = now();
        ResetDeadline();
    }

    void Stage(ElectionRecord kind, VoterConfiguration configuration) {
        if (Last().index == std::numeric_limits<std::uint64_t>::max())
            throw std::overflow_error("replication log index exhausted");
        DirectoryLogEntry entry{{Hard().term, Last().index + 1U},
            EncodeElectionEntry({kind, configuration, users, catalog})};
        if (!synchronous) {
            Append(Last(), &entry, configuration, committed);
            return;
        }
        const auto prefix = ExtendDirectoryLogPrefix(boundaries.back().prefix, entry);
        StageEntry(std::move(entry), prefix, configuration);
    }

    void StageEntry(DirectoryLogEntry entry, const crypto::Sha256Digest& prefix, VoterConfiguration configuration) {
        const auto position = entry.position;
        const bool changes = configuration != Latest();
        boundaries.push_back({position, prefix, configuration});
        try {
            log.Stage(std::move(entry));
        } catch (const std::exception&) {
            boundaries.pop_back();
            throw;
        }
        if (changes) configured = position.index;
        log_work.notify_all();
        peer_work.notify_all();
    }

    std::uint64_t Durable() const { return synchronous ? log.durable() : Last().index; }

    Mask Receipts(std::uint64_t index, bool confirmed) const {
        Mask receipts = Durable() >= index ? Bit(local) : Mask{0};
        for (std::size_t i = 0; i < peers.size(); ++i) {
            if ((confirmed ? peers[i].confirmed : peers[i].matched) >= index) receipts |= Bit(i);
        }
        return receipts;
    }

    // The highest entry of this term that a quorum of the latest
    // configuration holds durably. Every entry before it is then safe too.
    std::uint64_t QuorumIndex() const {
        std::uint64_t best = 0;
        const auto consider = [&](std::uint64_t index) {
            if (index > best && index > committed && index <= Last().index && At(index).position.term == Hard().term &&
                    Latest().Quorum(Receipts(index, false)))
                best = index;
        };
        consider(Durable());
        for (const auto& peer : peers) consider(peer.matched);
        return best;
    }

    void AdvanceSegmented() {
        while (role == Role::kLeader) {
            const auto index = QuorumIndex();
            if (index == 0U) return;
            log.Commit(index);
            committed = index;
            apply_work.notify_all();
            peer_work.notify_all();
            changed.notify_all();
            if (configured > committed) continue;
            if (!Eligible(local)) Follow();
            else if (Latest().incoming) Stage(ElectionRecord::kFinal, Latest().Final());
        }
    }

    void Advance() {
        if (synchronous) return AdvanceSegmented();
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
            peer.matched = peer.confirmed = peer.announced = 0;
            peer.stalled = peer.in_flight = false;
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
        if (!enabled || installing || now() < deadline) return;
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
        auto index = proposal.index;
        if (proposal.joint) {
            // The final entry follows once the joint one commits. Both leave
            // the log only after every table is durable through them.
            if (index < boundaries.front().position.index) return {};
            while (index <= Last().index && At(index).configuration.incoming) ++index;
        }
        if (committed < index || !At(index).configuration.Quorum(Receipts(index, true))) return "pending";
        return {};
    }

    std::string_view ApplicationFence(std::uint64_t session_term) const {
        if (!synchronous) return "replication_fenced";
        if (const auto reason = Fence(session_term); !reason.empty()) return reason;
        // A member without the mode cannot store a write entry.
        Mask ready = Bit(local);
        for (std::size_t i = 0; i < peers.size(); ++i)
            if (peers[i].synchronous) ready |= Bit(i);
        return Latest().Quorum(ready) ? std::string_view{} : std::string_view{"no_quorum"};
    }

    ElectionProgress Progress() const {
        return {.term = Hard().term, .leading = role == Role::kLeader, .enabled = enabled,
            .ready = enabled ? std::min(committed, Durable()) : 0U};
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

void ReplicationElection::FinishInstall() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.installing = false;
    s.ResetDeadline();
}

std::optional<DirectoryLogSnapshot> ReplicationElection::CutAt(DirectoryLogPosition position) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (!s.enabled || s.role != Role::kLeader || position.term != s.Hard().term || !s.Committed(position))
        return std::nullopt;
    const auto& boundary = s.At(position.index);
    return DirectoryLogSnapshot{.entry = {position,
        EncodeElectionEntry({ElectionRecord::kTermStart, boundary.configuration, s.users, s.catalog})},
        .covered = boundary.prefix};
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
    if (!s.enabled || !s.wanted || s.wanted->leader != s.leader || s.wanted->term != s.Hard().term ||
            s.wanted->position.index <= s.committed) return std::nullopt;
    return s.wanted;
}

std::shared_ptr<const ReplicationGenesis> ReplicationElection::InstallDirectory(const ElectionDirectory& source,
    ReceivedSnapshot& snapshot, const ReplicationTreeStager& stage, const std::function<void()>& admit,
    const std::function<void()>& pause, const std::function<void()>& begin) {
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
        std::unique_lock lock(s.mutex);
        s.WaitForLog(lock);
        (void)check();
        admitted = s.manifest;
        PruneManagedTables(s.root, s.log, snapshot.tree.digest, /*reuse=*/true);
    }
    StageElectionDirectory(s.root, admitted, snapshot, stage);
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
    std::optional<ElectionCatalogEntry> current;
    try {
        current = check();
    } catch (const std::runtime_error&) {
        superseded();
        throw;
    }
    const auto& record = *current;
    begin();
    s.installing = s.synchronous;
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
    ElectionStatus status{s.Hard(), role, s.leader, s.Last(), s.At(s.committed).position,
        s.At(s.committed).configuration, s.enabled, s.Fence(s.Hard().term).empty(), s.deadline};
    status.synchronous = s.synchronous;
    if (!s.enabled) return status;
    status.durable = s.Durable();
    status.applied_durable = s.log.applied();
    if (!s.synchronous || s.role != Role::kLeader) return status;
    for (std::size_t i = 0; i < s.peers.size(); ++i) {
        if (i == s.local) continue;
        status.peers.push_back({.member = s.membership.voters[i].member, .matched = s.peers[i].matched,
            .needs_snapshot = s.peers[i].probe < std::max(s.boundaries.front().position.index, s.legacy_end)});
    }
    return status;
}

void ReplicationElection::Tick() {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.Tick();
}

void ReplicationElection::RaiseVersionFloor(std::uint64_t floor) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    auto live = ReadDataDirManifest(s.root);
    if (!live || live->data_dir_id != s.manifest.data_dir_id ||
            live->replication_term_vote != s.manifest.replication_term_vote)
        throw std::runtime_error("the directory manifest changed since election admission");
    // A failure can leave the higher floor visible. That is harmless, and the
    // next change of the term reads the live manifest.
    if (DataDirVersionFloor(*live) < floor) {
        SetDataDirVersionFloor(&*live, floor);
        AtomicWrite(DataDirManifestPath(s.root), SerializeDataDirManifest(*live), true, true, nullptr, nullptr, false);
    }
    s.manifest = std::move(*live);
}

void ReplicationElection::SetPeerInstance(std::string_view name, std::string instance_id, bool synchronous) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    auto& peer = s.peers[s.Index(name)];
    // A closed connection says nothing about the member's directory.
    if (!instance_id.empty()) peer.synchronous = synchronous;
    if (peer.instance != instance_id) {
        peer.instance = std::move(instance_id);
        ++peer.sequence;
        peer.matched = peer.confirmed = peer.announced = 0;
        peer.stalled = peer.in_flight = false;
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
    const bool behind = !vote && peer.probe < std::max(base, s.legacy_end);
    // A member without the mode takes one entry, and no write.
    const bool batches = s.synchronous && peer.synchronous;
    if (behind && batches) {
        request.snapshot = ElectionSnapshot{boundary.prefix,
            EncodeElectionEntry({ElectionRecord::kTermStart, boundary.configuration, s.users, s.catalog})};
    } else if (behind && !s.log.base_covers_writes()) {
        // The base of a log that covers writes is no record to install.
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
        // Entries go out before the local sync completes. Only a receipt for
        // a durable copy counts, here as on the peer.
        std::size_t bytes = 0;
        for (const auto& entry : s.log.entries().subspan(static_cast<std::size_t>(previous - base))) {
            if (!batches && (!request.entries.empty() || IsTableEntry(entry))) break;
            if (!request.entries.empty() && entry.payload.size() > kReplicationAppendBytes - bytes) break;
            request.entries.push_back(entry);
            bytes = std::min(kReplicationAppendBytes, bytes + entry.payload.size());
        }
    }
    peer.announced = request.commit;
    request.sequence = ++peer.sequence;
    peer.sent = request.sent = s.now();
    peer.in_flight = !request.entries.empty();
    return request;
}

ElectionReply ReplicationElection::Receive(std::string_view name, std::string_view instance_id,
    const ElectionRequest& request) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    if (!request.vote) s.WaitForLog(lock);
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
    if (s.synchronous) s.WriteStaged();
    const auto previous = request.previous;
    const bool present = previous.index >= s.boundaries.front().position.index && previous.index <= s.Last().index &&
        s.At(previous.index).position == previous;
    if (!present && request.snapshot) {
        if (s.synchronous) s.Want(request);
        else if (s.Install(request)) return {s.Hard().term, true, previous.index, request.prefix};
    }
    if (previous.index < s.boundaries.front().position.index || (!present && s.synchronous)) {
        // The entry is compacted here, or another one has its place. Prove
        // the committed cut instead, so that the leader can continue above it.
        const auto& held = s.At(s.committed);
        return {s.Hard().term, false, held.position.index, held.prefix};
    }
    if (!present || s.At(previous.index).prefix != request.prefix) return reject();
    if (request.entries.size() > 1U && !s.synchronous) return reject();
    auto configuration = s.At(previous.index).configuration;
    // Where a joint configuration began, for the check that it committed
    // before its final entry.
    auto joint = previous.index;
    while (configuration.incoming && joint > s.boundaries.front().position.index &&
            s.At(joint - 1U).configuration == configuration) --joint;
    auto matched = previous;
    auto prefix = request.prefix;
    const auto entries = std::span(request.entries).first(
        s.synchronous ? s.RoomFor(request.entries) : request.entries.size());
    std::vector<Boundary> added;
    added.reserve(entries.size());
    for (const auto& entry : entries) {
        if (matched.index == std::numeric_limits<std::uint64_t>::max() ||
                entry.position.index != matched.index + 1U || entry.position.term < matched.term ||
                !entry.position.term || entry.position.term > request.term) return reject();
        if (IsTableEntry(entry)) {
            if (!s.synchronous) return reject();
            // An entry this version cannot apply must not count as stored.
            CheckTableEntry(entry);
        } else {
            const auto record = s.Decode(entry);
            CheckElectionTransition(record, entry.position, configuration, matched);
            if (record.kind == ElectionRecord::kFinal && joint > std::max(request.commit, s.committed)) return reject();
            if (record.kind == ElectionRecord::kJoint) joint = entry.position.index;
            configuration = record.configuration;
        }
        matched = entry.position;
        prefix = ExtendDirectoryLogPrefix(prefix, entry);
        if (matched.index <= s.Last().index) {
            const auto& local = s.At(matched.index);
            if (local.position == matched) {
                if (local.prefix != prefix) return reject();
            } else if (matched.index <= s.committed) return reject();
        }
        added.push_back({matched, prefix, configuration});
    }
    if (s.synchronous) {
        s.AppendSegmented(previous, entries, std::move(added), request.commit);
        // A slow local sync must not count as silence of the leader.
        s.ResetDeadline();
    } else s.Append(previous, request.entries.empty() ? nullptr : &request.entries.front(), configuration, request.commit);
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
    peer.in_flight = false;
    if (request.vote) {
        if (s.role != Role::kCandidate || !s.Eligible(id) || !reply.accepted ||
                reply.index != request.previous.index || reply.prefix != request.prefix) return;
        s.votes |= Bit(id);
        s.Elect();
        return;
    }
    if (s.role != Role::kLeader) return;
    if (!reply.accepted) {
        const bool held = reply.index >= s.boundaries.front().position.index && reply.index <= s.Last().index &&
            reply.prefix == s.At(reply.index).prefix;
        // This is still only a hint. The next append checks the position.
        if (held) peer.probe = reply.index;
        else if (peer.probe) peer.probe = std::min(peer.probe - 1U, reply.index);
        // Probe again at the heartbeat, not at once.
        if (s.synchronous) peer.matched = 0U;
        peer.stalled = false;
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
    s.Contact(id, request.sent);
    s.Advance();
    s.changed.notify_all();
}

std::optional<ElectionRequest> ReplicationElection::Pulse(std::string_view name) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto id = s.Index(name);
    const auto& peer = s.peers[id];
    if (!s.enabled || !s.synchronous || id == s.local || s.role != Role::kLeader || peer.instance.empty() ||
            !peer.in_flight || s.now() - peer.sent < kReplicationHeartbeat)
        return std::nullopt;
    const auto& boundary = s.At(std::max(peer.matched, s.boundaries.front().position.index));
    ElectionRequest request{false, s.Hard().term, boundary.position, boundary.prefix, s.committed};
    request.sent = s.now();
    return request;
}

void ReplicationElection::ObservePulse(std::string_view name, const ElectionRequest& request, const ElectionReply& reply) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    const auto id = s.Index(name);
    if (!s.enabled || s.peers[id].instance.empty()) return;
    if (reply.term > s.Hard().term && !s.Removed(id)) {
        s.Higher(reply.term);
        return;
    }
    if (reply.accepted && reply.term == s.Hard().term && request.term == s.Hard().term && s.role == Role::kLeader &&
            s.now() < s.deadline)
        s.Contact(id, request.sent);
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
    if (joint.incoming || (s.synchronous ? s.configured > s.committed : s.committed != s.Last().index))
        return {.refusal = "membership_pending"};
    const auto& members = s.membership.voters;
    const auto found = std::ranges::find(members, member, &ReplicationVoter::member);
    if (found == members.end()) return {.refusal = "unknown_member"};
    const auto id = s.Index(member);
    if (add == s.Eligible(id) || (joint.retired & Bit(id)) || (!add && joint.voters == Bit(id)))
        return {.refusal = "invalid_membership"};
    // The allowance is for a learner that follows now. One that is away, or
    // waits for a copy of the directory, has confirmed nothing in this term.
    const auto& peer = s.peers[id];
    const bool follows = !peer.instance.empty() && peer.synchronous && peer.matched != 0U &&
        peer.matched + kLearnerLag >= s.committed;
    if (add && (s.synchronous ? !follows : peer.confirmed < s.committed)) return {.refusal = "learner_behind"};
    if (s.Last().index > std::numeric_limits<std::uint64_t>::max() - 2U)
        return {.refusal = "log_exhausted"};
    joint.incoming = joint.voters ^ Bit(id);
    const MembershipProposal proposal{session_term, s.Last().index + (s.synchronous ? 1U : 2U), s.synchronous};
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

bool ReplicationElection::synchronous() const noexcept { return state_->synchronous; }

std::string_view ReplicationElection::ApplicationFence(std::uint64_t session_term) const {
    const auto& s = *state_;
    std::lock_guard lock(s.mutex);
    return s.ApplicationFence(session_term);
}

std::string_view ReplicationElection::StageWrite(std::uint64_t session_term, std::vector<std::uint8_t> payload,
    DirectoryLogPosition& position) {
    const auto digest = crypto::Sha256Of(payload);
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    if (const auto reason = s.ApplicationFence(session_term); !reason.empty()) return reason;
    if (s.Last().index == std::numeric_limits<std::uint64_t>::max()) return "log_exhausted";
    const DirectoryLogPosition next{s.Hard().term, s.Last().index + 1U};
    const auto prefix = ExtendDirectoryLogPrefix(s.boundaries.back().prefix, next, payload.size(), digest);
    s.StageEntry({next, std::move(payload)}, prefix, s.Latest());
    position = next;
    return {};
}

bool ReplicationElection::SyncLog() {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    if (!s.synchronous || !s.enabled || s.log_busy || s.log_waiters != 0U || s.log.durable() == s.Last().index)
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

void ReplicationElection::WaitForPeerWork(std::string_view name, ElectionClock::time_point deadline,
    std::stop_token stop) {
    auto& s = *state_;
    std::unique_lock lock(s.mutex);
    const auto& peer = s.peers[s.Index(name)];
    (void)s.peer_work.wait_until(lock, stop, deadline, [&] {
        // A peer that rejected the last request is retried by the heartbeat.
        return s.synchronous && s.enabled && s.role == Role::kLeader && peer.matched != 0U && !peer.stalled &&
            ((peer.synchronous && s.Last().index > peer.matched) || s.committed > peer.announced);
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

void ReplicationElection::NoteApplied(std::uint64_t index) {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.consumed = std::max(s.consumed, index);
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
        s.log.MoveBase(boundary.position, boundary.prefix,
            EncodeElectionEntry({ElectionRecord::kTermStart, boundary.configuration, s.users, s.catalog}));
        s.boundaries.erase(s.boundaries.begin(), s.boundaries.begin() + static_cast<std::ptrdiff_t>(s.Offset(base)));
        if (s.configured <= base) s.configured = 0U;
    });
    s.changed.notify_all();
}

void ReplicationElection::Fence() noexcept {
    auto& s = *state_;
    std::lock_guard lock(s.mutex);
    s.Disable();
}

}  // namespace chunkdb
