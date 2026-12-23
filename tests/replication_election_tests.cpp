#include <algorithm>
#include <array>
#include <barrier>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "checkpoint.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "durability_io.hpp"
#include "process_lock.hpp"
#include "replication_election.hpp"
#include "replication_push.hpp"
#include "replication_snapshot.hpp"
#include "replication_test_members.hpp"
#include "replication_transfer.hpp"
#include "replication_tree.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;

// Each member has its own checked directory, log and pair of process locks.
// Only explicitly delivered messages can cross the test network.
struct Cluster {
    static constexpr std::array names{"a", "b", "c", "d"};
    test::ScopedTempDir temp{"chunkdb-election"};
    ElectionClock::time_point now{};
    std::array<std::shared_ptr<TableCatalog>, 4> catalogs{};

    // With `advanced`, the voters have applied a table and a catalog change
    // before their election. D keeps the sealed cut, as from an old backup.
    explicit Cluster(bool advanced = false) {
        const auto seed = temp.path() / "seed";
        {
            CatalogConfig config;
            config.data_dir = seed;
            TableCatalog initial(config);
            const auto verifier = scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations);
            UserRegistry users(seed, std::make_pair(std::string("admin"), verifier), std::array<std::uint8_t, 32>{});
        }
        const auto prepared = temp.path() / "prepared";
        if (advanced) Write(seed, {"CREATE TABLE blocks (n u8) CHUNK 2 x 2", "SET BLOCK 0 0 IN blocks n = 42"});
        std::ofstream roster(temp.path() / "roster");
        roster << "group a0123456789abcdef0123456789abcde\ngenesis " << PrintReplicationGenesis(seed) << '\n';
        for (const auto* name : names)
            roster << (std::string_view(name) == "d" ? "learner " : "voter ") << name <<
                " chunks://" << name << ".example:4242/\n";
        roster.close();
        assert(roster);
        if (advanced) {
            std::filesystem::copy(seed, prepared, std::filesystem::copy_options::recursive);
            Write(prepared, {"DROP TABLE blocks", "CREATE TABLE blocks (n u8) CHUNK 2 x 2",
                "SET BLOCK 0 0 IN blocks n = 91"});
        }
        for (std::size_t i = 0; i < names.size(); ++i) {
            std::filesystem::copy(seed, Path(i), std::filesystem::copy_options::recursive);
            if (advanced && i != 3U) Advance(i, prepared);
        }
        for (std::size_t i = 0; i < names.size(); ++i) Open(i, true);
    }

    static void Write(const std::filesystem::path& root, const std::vector<std::string>& statements) {
        CatalogConfig config;
        config.data_dir = root;
        CommandEngine engine(EngineConfig{.require_auth = false}, std::make_shared<TableCatalog>(config));
        SessionState session;
        (void)engine.Execute(session, "HELLO 3\r\n");
        for (const auto& statement : statements) assert(!engine.Execute(session, statement + "\r\n").starts_with('-'));
        assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
    }

    // Commit the prepared tables and one more catalog entry before elections.
    void Advance(std::size_t i, const std::filesystem::path& prepared) const {
        const auto root = Path(i);
        {
            CatalogConfig config;
            config.data_dir = root;
            config.replication_bootstrap = temp.path() / "roster";
            config.replication_member = names[i];
            TableCatalog member(config);
        }
        const auto users = ReadUsersFileImage(root).value();
        const auto catalog = ReadCatalogRevision(root).value();
        ManagedCatalogEntry change{.before_users = crypto::Sha256Of(users), .before_catalog = catalog,
            .after_catalog = catalog, .after_users = users};
        ++change.after_catalog.revision;
        std::vector<DirectoryLogEntry> entries;
        entries.push_back({{1U, 1U}, PrepareManagedTableEntry(root, root / "tables", prepared / "tables",
            DataDirVersionFloor(ReadDataDirManifest(prepared).value()), EncodeManagedCatalogEntry(change))});
        change.before_catalog = change.after_catalog;
        ++change.after_catalog.revision;
        entries.push_back({{1U, 2U}, EncodeManagedCatalogEntry(change)});
        const ProcessLock writer(root);
        auto log = ReplicationDirectoryLog::Read(root, ReadDataDirManifest(root).value(), std::nullopt).value();
        assert(log.Append({}, entries, 2U) == entries.back().position);
    }

    std::string Read(std::size_t i, const std::string& table) const {
        CommandEngine engine(EngineConfig{.require_auth = false}, catalogs[i]);
        SessionState session;
        (void)engine.Execute(session, "HELLO 3\r\n");
        return engine.Execute(session, "GET BLOCK 0 0 FROM " + table + "\r\n");
    }

    // A wins the first term with B. Nothing reaches C or D yet.
    void LeadWithB() {
        Expire(0);
        assert(Deliver(0, 1).accepted && Deliver(0, 1).accepted && Deliver(0, 1).accepted);
        assert((*this)[0].Status().serving);
    }

    std::filesystem::path Path(std::size_t i) const { return temp.path() / names[i]; }
    ReplicationElection& operator[](std::size_t i) const { return *catalogs[i]->replication_group()->election; }

    void Open(std::size_t i, bool bootstrap = false) {
        catalogs[i].reset();
        CatalogConfig config;
        config.data_dir = Path(i);
        if (bootstrap) {
            config.replication_bootstrap = temp.path() / "roster";
            config.replication_member = names[i];
        }
        auto options = std::make_shared<ReplicationElectionOptions>();
        options->now = [this] { return now; };
        options->seed = 10U + i;
        config.replication_elections = std::move(options);
        catalogs[i] = std::make_shared<TableCatalog>(config);
        for (std::size_t j = 0; j < catalogs.size(); ++j) {
            if (j == i || !catalogs[j]) continue;
            (*this)[j].SetPeerInstance(Id(names[i]), (*this)[i].instance);
            (*this)[i].SetPeerInstance(Id(names[j]), (*this)[j].instance);
        }
    }

    void Expire(std::size_t i) {
        now = std::max(now, (*this)[i].Status().deadline);
        (*this)[i].Tick();
    }

    ElectionReply Deliver(std::size_t from, std::size_t to) const {
        auto& sender = (*this)[from];
        const auto request = sender.Request(Id(names[to])).value();
        const auto reply = (*this)[to].Receive(Id(names[from]), sender.instance, request);
        sender.Observe(Id(names[to]), request, reply);
        return reply;
    }

    void CatchUp(std::size_t from, std::size_t to) const {
        const auto matches = [&] {
            const auto source = (*this)[from].Status();
            const auto receiver = (*this)[to].Status();
            return receiver.committed == source.committed && receiver.last == source.last;
        };
        for (unsigned int i = 0; i < 16U && !matches(); ++i) (void)Deliver(from, to);
        assert(matches());
    }

    void ElectA() {
        Expire(0);
        assert(Deliver(0, 1).accepted);
        assert((*this)[0].Status().role == "leader");
        assert((*this)[0].WriteFence(1) == "no_quorum");
        assert(Deliver(0, 1).accepted);
        assert((*this)[0].Status().serving);
        for (std::size_t i = 1; i < names.size(); ++i) {
            assert(Deliver(0, i).accepted);
            assert((*this)[i].Status().committed.index == 1);
        }
    }

    // B and D elect A again and store its term start.
    void LeadWithBAndD() {
        for (unsigned int i = 0; i < 2 && (*this)[0].Status().role != "candidate"; ++i) Expire(0);
        assert(Deliver(0, 1).accepted && Deliver(0, 3).accepted);
        assert((*this)[0].Status().role == "leader");
    }

    // D gains a vote while C is away. A then restarts past its compaction
    // cut, so its log no longer holds the entry that follows C's last one.
    void CompactPastC() {
        ElectA();
        assert((*this)[0].Propose(1, true, "d").refusal.empty());
        for (unsigned int i = 0; i < 2; ++i) assert(Deliver(0, 1).accepted && Deliver(0, 3).accepted);
        assert(Voters(*(*this)[0].Status().members) == 15);
        for (std::uint64_t index = 4; index <= 64; ++index) {
            LeadWithBAndD();
            assert(Deliver(0, 1).accepted && Deliver(0, 3).accepted);
            assert((*this)[0].Status().committed.index == index);
        }
        Open(0);
        assert((*this)[2].Status().last.index == 1 && Voters(*(*this)[2].Status().members) == 7);
    }
};

void SplitVote() {
    Cluster group;
    const auto first = group[0].Status().deadline;
    assert(first >= group.now + 1s && first <= group.now + 2s);
    group.now += 2s;
    for (std::size_t i = 0; i < 4; ++i) group[i].Tick();
    assert(group[3].Status().role == "learner" && !group[3].Request(Id("a")));
    for (std::size_t i = 0; i < 3; ++i) {
        assert(group[i].Status().role == "candidate");
        assert(!group.Deliver(i, (i + 1) % 3).accepted);
        assert(group[i].Status().committed.index == 0);
    }
    const auto a = group[0].Status().deadline;
    const auto b = group[1].Status().deadline;
    const auto c = group[2].Status().deadline;
    assert(a != b || b != c);
    const auto next = std::min({a, b, c});
    group.now = next - 1ms;
    for (std::size_t i = 0; i < 3; ++i) {
        group[i].Tick();
        assert(group[i].Status().state.term == 1);
    }
    group.now = next;
    for (std::size_t i = 0; i < 3; ++i) group[i].Tick();
    const std::size_t candidate = next == a ? 0 : next == b ? 1 : 2;
    const std::size_t voter = next != a ? 0 : next != b ? 1 : 2;
    assert(group.Deliver(candidate, voter).accepted);
    assert(group.Deliver(candidate, voter).accepted);
    assert(group[candidate].Status().serving && group[candidate].Status().state.term == 2);
}

void VoteSurvivesRestart() {
    Cluster group;
    group.now += 2s;
    group[0].Tick();
    group[2].Tick();
    const auto a = group[0].Request(Id("b")).value();
    const auto c = group[2].Request(Id("b")).value();
    assert(!group[1].Receive(Id("a"), "copied-credentials", a).accepted);
    assert(group[1].Status().state.term == 0);
    assert(group[1].Receive(Id("a"), group[0].instance, a).accepted);
    group.Open(1);
    assert(group[1].Status().voted_for == "a" && group[1].Status().role == "follower");
    assert(!group[1].Receive(Id("c"), group[2].instance, c).accepted);
    assert(group[1].Receive(Id("a"), group[0].instance, a).accepted);
    assert(ReadDataDirManifest(group.Path(1))->replication_term_vote->voted_for == Id("a"));
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 1).accepted);
    // A higher term always revokes leadership, even if the candidate
    // cannot win because it lacks the committed log.
    group.Expire(2);
    assert(!group.Deliver(2, 0).accepted);
    assert(group[0].Status().role == "follower" && group[0].Status().state.term == 2);
    assert(group[0].Status().voted_for.empty());
    assert(!group[0].Receive(Id("c"), group[2].instance, c).accepted);
    group.Open(0);
    assert(group[0].Status().state.term == 2 && !group[0].Status().serving);
}

void MinorityAndHeal() {
    Cluster group;
    group.ElectA();
    CommandEngine engine(EngineConfig{.require_auth = false}, group.catalogs[0]);
    SessionState old_session;
    assert(engine.Execute(old_session, "HELLO 3\r\n").find("leader") != std::string::npos);
    assert(old_session.replication_term == 1);
    assert(group[1].Propose(1, false, "c").refusal == "not_leader");
    const auto isolated = group[0].Propose(1, false, "c");
    assert(isolated.refusal.empty() && group[0].Result(isolated, false) == "pending");
    const auto old_append = group[0].Request(Id("b")).value();
    assert(group[0].Status().committed.index == 1 && Incoming(*group[0].Status().members) == 0);
    group.Expire(1);
    assert(group.Deliver(1, 2).accepted);
    assert(group.Deliver(1, 2).accepted);
    assert(group[1].Status().serving && group[1].Status().committed.term == 2);
    const auto rejection = group[1].Receive(Id("a"), group[0].instance, old_append);
    assert(!rejection.accepted && rejection.term == 2);
    group[0].Observe(Id("b"), old_append, rejection);
    assert(group[0].Status().role == "follower" && group[0].Status().committed.index == 1);
    assert(group[0].Result(isolated, false) == "outcome_unknown");
    assert(group[0].WriteFence(1) == "stale_term");
    assert(engine.Execute(old_session, "ALTER REPLICATION GROUP REMOVE MEMBER 'c'\r\n").find(
        "reason=stale_term") != std::string::npos);
    assert(engine.Execute(old_session, "SET BLOCK 0 0 IN t n = 42\r\n").find("reason=stale_term") != std::string::npos);
    SessionState fresh;
    (void)engine.Execute(fresh, "HELLO 3\r\n");
    assert(engine.Execute(fresh, "SET BLOCK 0 0 IN t n = 42\r\n").find("reason=not_leader") != std::string::npos);
    // The new leader's term start replaces A's private joint entry.
    assert(group.Deliver(1, 0).accepted);
    assert(group[0].Status().committed == group[1].Status().committed);
    assert(Voters(*group[0].Status().members) == 7 && Incoming(*group[0].Status().members) == 0);
    group.Expire(1);
    assert(group[1].Status().role == "follower" && !group[1].Status().serving);
}

void MembershipAndRestart() {
    Cluster group;
    group.ElectA();
    assert(group[0].Propose(1, true, "e").refusal == "unknown_member");
    group.Open(3);
    assert(group[0].Propose(1, true, "d").refusal == "learner_behind");
    assert(group.Deliver(0, 3).accepted);
    const auto add = group[0].Propose(1, true, "d");
    assert(add.refusal.empty());
    assert(group[0].Propose(1, false, "c").refusal == "membership_pending");
    const auto joint = group[0].Request(Id("b")).value();
    const auto receipt = group[1].Receive(Id("a"), group[0].instance, joint);
    assert(receipt.accepted);
    group[0].Observe(Id("b"), joint, receipt);
    group[0].Observe(Id("b"), joint, receipt);
    // A and B are a majority of the old three, short of the new four.
    assert(group[0].Status().committed.index == 1);
    assert(Incoming(*group[0].Status().members) == 0);
    group.Open(1);
    assert(Incoming(*group[1].Status().members) == 0 && group[1].Status().last.index == 2);
    assert(group.Deliver(0, 1).accepted);
    assert(group.Deliver(0, 2).accepted);
    assert(Incoming(*group[0].Status().members) == 15 && group[0].Status().committed.index == 2);
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 2).accepted);
    assert(group[0].Status().committed.index == 3);
    // Final-entry receipts alone do not confirm the committed cut.
    assert(group[0].Result(add, false) == "pending");
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 2).accepted);
    assert(group[0].Result(add, false).empty());
    assert(group.Deliver(0, 3).accepted && group.Deliver(0, 3).accepted);
    group.Open(3);
    assert(Voters(*group[3].Status().members) == 15 && group[3].Status().role == "follower");
    const auto remove = group[0].Propose(1, false, "c");
    assert(remove.refusal.empty());
    assert(group.Deliver(0, 1).accepted);
    // A and B have a majority of the proposed three but not the old four.
    assert(group[0].Status().committed.index == 3);
    assert(group.Deliver(0, 3).accepted);
    assert(group[0].Status().committed.index == 4);
    assert(group.Deliver(0, 1).accepted);
    assert(Voters(*group[0].Status().members) == 11);
    assert(group.Deliver(0, 1).accepted && group[0].Result(remove, false).empty());
    assert(group.Deliver(0, 3).accepted);
    // C is no peer any more, and its own log does not say so.
    assert(!group[0].Request(Id("c")) && group[2].Status().last.index == 3);
    assert(!group[0].Member(Id("c")) && group[0].Peers().members.size() == 2U);
    for (const std::size_t i : {0U, 1U, 3U}) {
        group.Open(i);
        const auto status = group[i].Status();
        assert(Voters(*status.members) == 11 && Everyone(*status.members) == 11);
        assert(status.committed.index == 5 && Incoming(*status.members) == 0 && status.members->index == 5);
        assert(!status.serving);
    }
    group.Expire(2);
    assert(group[2].Status().role == "candidate");
    // Its higher term does not count, and the refusal tells it why.
    const auto vote = group[2].Request(Id("b")).value();
    assert(!group[1].Receive(Id("c"), group[2].instance, vote).accepted && group[1].Status().state.term == 1);
    {
        CommandEngine engine(EngineConfig{.require_auth = false}, group.catalogs[1]);
        SessionState peer;
        (void)engine.Execute(peer, "HELLO 3\r\n");
        peer.replication_peer = std::make_shared<const MemberRecord>(group[2].Self());
        const auto statement = ReplicationRpcStatement(group[2].instance, vote);
        assert(engine.Execute(peer, statement.line + "\r\n").starts_with("-ERR AUTH_FAILED reason=member_removed "));
    }
    assert(group[2].NoteRemoved() && !group[2].NoteRemoved());
    group.Expire(2);
    assert(group[2].Status().role == "removed" && !group[2].Request(Id("b")));
    group.Expire(3);
    assert(group.Deliver(3, 1).accepted && group.Deliver(3, 1).accepted);
    assert(group[3].Status().serving);
    assert(group[3].Propose(2, true, "c").refusal == "unknown_member");
}

// Accepts one more entry of the leader, A by default, at B, as if it had sent it.
ElectionReply AppendAtB(const Cluster& group, MembersEntry::Kind kind, const GroupMembers& members,
    DirectoryLogPosition position, std::uint64_t commit, std::size_t leader = 0U) {
    const auto held = group[1].Status();
    auto beat = group[leader].Request(Id("b")).value();
    assert(beat.previous == held.last && beat.entries.empty());
    const auto root = group.Path(1);
    MembersEntry record;
    record.kind = kind;
    record.users = crypto::Sha256Of(ReadUsersFileImage(root).value());
    record.catalog = crypto::Sha256Of(EncodeCatalogRevision(ReadCatalogRevision(root).value()));
    record.members = members;
    beat.commit = commit;
    beat.entries.push_back({position, EncodeMembersEntry(record)});
    return group[1].Receive(Id(Cluster::names[leader]), group[leader].instance, beat);
}

// The log alone says who the peers are. A learner that no bootstrap file names
// is one from its entry on, and no longer once another entry replaces it.
void PeersFollowTheLog() {
    Cluster group;
    group.ElectA();
    assert(group.Deliver(0, 1).accepted);
    const auto before = group[1].Peers();
    const auto founders = *group[1].Status().members;
    assert(before.members.size() == 3U && founders.index == 1U);
    auto grown = founders;
    grown.index = 2U;
    MemberRecord joiner;
    joiner.identity.fill(0xffU);
    joiner.admitted = 2U;
    joiner.name = "e";
    joiner.endpoint = "chunks://e.example:4242/";
    grown.members.push_back(joiner);
    auto promoted = grown;
    promoted.members.back().voter = true;
    bool refused = false;
    try {
        (void)AppendAtB(group, MembersEntry::Kind::kLearners, promoted, {1U, 2U}, 1U);
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find("no learner of this entry") != std::string_view::npos;
    }
    assert(refused && group[1].Status().last.index == 1U && group[1].Peers().version == before.version);

    assert(AppendAtB(group, MembersEntry::Kind::kLearners, grown, {1U, 2U}, 1U).accepted);
    const auto after = group[1].Peers();
    assert(after.version != before.version && after.members.size() == 4U);
    assert(group[1].Member(joiner.identity) == joiner && group[1].Status().members->index == 1U);
    assert(group[1].WaitForPeers(before.version, {}).version == after.version);
    // It is known now, so its higher term counts like that of any other learner.
    group[1].SetPeerInstance(joiner.identity, "joiner");
    const ElectionRequest higher{.vote = true, .term = 2U, .previous = {1U, 2U}};
    assert(group[1].Receive(joiner.identity, "joiner", higher).term == 2U);
    group.Open(1);
    const auto reopened = group[1].Peers();
    assert(group[1].Member(joiner.identity) == joiner && reopened.members.size() == 4U);

    // Only B has the entry, so the next leader replaces it.
    group.Expire(2);
    assert(group.Deliver(2, 0).accepted && group.Deliver(2, 0).accepted && group[2].Status().serving);
    group.CatchUp(2, 1);
    assert(!group[1].Member(joiner.identity) && group[1].Peers().members.size() == 3U);
    assert(*group[1].Status().members == founders);
    // This log has committed the index of its admission without it.
    using Introduction = ReplicationElection::Introduction;
    assert(group[1].Status().committed.index == 2U && group[1].Introduce(joiner) == Introduction::kRemoved);
    // One that names a later entry than this log has committed is not removed.
    // The log may still be on its way.
    joiner.admitted = 3U;
    assert(group[1].Introduce(joiner) == Introduction::kMember);

    // It comes back under the same identity. A caller that saw neither change
    // can still tell that the connection to it has to begin again, and only
    // that one.
    grown.index = 3U;
    grown.members.back() = joiner;
    assert(AppendAtB(group, MembersEntry::Kind::kLearners, grown, {group[2].Status().state.term, 3U}, 2U, 2U).accepted);
    const auto returned = group[1].Peers();
    const auto since = [](const ElectionPeers& peers, const MemberIdentity& identity) {
        const auto found = std::ranges::find_if(peers.members,
            [&](const ElectionPeer& peer) { return peer.record.identity == identity; });
        assert(found != peers.members.end());
        return found->since;
    };
    assert(returned.members.size() == 4U && since(returned, joiner.identity) != since(reopened, joiner.identity));
    for (const auto* name : {"a", "c", "d"}) assert(since(returned, Id(name)) == since(reopened, Id(name)));
}

void RestartDuringJointChange() {
    Cluster group;
    group.ElectA();
    const auto change = group[0].Propose(1, true, "d");
    assert(change.refusal.empty());
    assert(group.Deliver(0, 1).accepted);
    group.Open(0);
    group.Open(1);
    group.Expire(1);
    assert(group.Deliver(1, 0).accepted);
    assert(group[1].Status().role == "candidate");
    assert(group.Deliver(1, 2).accepted);
    assert(group[1].Status().role == "leader" && !group[1].Status().serving);
    assert(group.Deliver(1, 0).accepted);
    assert(!group.Deliver(1, 2).accepted); // C is missing the joint entry.
    assert(group.Deliver(1, 2).accepted && group.Deliver(1, 2).accepted);
    assert(group[1].Status().committed.index == 3 && Incoming(*group[1].Status().members) == 15);
    assert(group.Deliver(1, 0).accepted && group.Deliver(1, 2).accepted);
    assert(Voters(*group[1].Status().members) == 15);
    assert(group[1].Result(change, false) == "outcome_unknown");
    group.Open(1);
    assert(group[1].Status().committed.index == 4 && Voters(*group[1].Status().members) == 15);
}

void StaleConfirmationCannotFinishWrite() {
    Cluster group;
    group.ElectA();
    const auto change = group[0].Propose(1, false, "c");
    assert(change.refusal.empty());
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 1).accepted);
    const auto confirmation = group[0].Request(Id("b")).value();
    const auto receipt = group[1].Receive(Id("a"), group[0].instance, confirmation);
    assert(receipt.accepted && group[0].Result(change, false) == "pending");
    group.Expire(1);
    assert(group.Deliver(1, 0).accepted);
    assert(group.Deliver(1, 0).accepted && group[1].Status().serving);
    group[0].Observe(Id("b"), confirmation, receipt);
    assert(group[0].Result(change, false) == "outcome_unknown");
    assert(group[0].Status().state.term == 2);
}

void FailedPublicationFencesTheMember() {
    Cluster group;
    group.Expire(0);
    const auto vote = group[0].Request(Id("b")).value();
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_REPLICATION_TERM_SYNC_FAIL_ONCE", "1");
        try {
            (void)group[1].Receive(Id("a"), group[0].instance, vote);
            assert(false);
        } catch (const SyncFailedError&) {
            assert(!group[1].Status().enabled);
            assert(!group[1].Receive(Id("a"), group[0].instance, vote).accepted);
        }
    }
    group.Open(1);
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 1).accepted);
    assert(group.Deliver(0, 2).accepted);
    const auto state = group[2].Status();
    assert(state.voted_for.empty() && state.state.term == state.last.term);
    group.catalogs[2].reset();
    CatalogConfig config;
    config.data_dir = group.Path(2);
    // Its election state is there, but this start does not take part.
    TableCatalog reader(config);
    assert(!reader.replication_group()->election->Status().enabled);
}

void CompactedMembership() {
    Cluster group;
    group.ElectA();
    const auto change = group[0].Propose(1, false, "c");
    for (unsigned int i = 0; i < 3; ++i) assert(group.Deliver(0, 1).accepted);
    assert(group[0].Result(change, false).empty());
    // Repeated leadership changes reach the normal startup compaction cut.
    for (std::uint64_t index = 4; index <= 64; ++index) {
        group.Expire(0);
        group.Expire(0);
        assert(group.Deliver(0, 1).accepted && group.Deliver(0, 1).accepted);
        assert(group[0].Status().committed.index == index);
    }
    group.Open(0);
    assert(Everyone(*group[0].Status().members) == 11);
    group.catalogs[0].reset();
    const auto root = group.Path(0);
    const auto manifest = ReadDataDirManifest(root).value();
    const auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
    assert(log.snapshot().entry.position.index == 64 && log.applied() == 64);
    std::ostringstream output;
    assert(VerifyDataDirectory(root, output).errors == 0);
}

void CompactedLeaderRestoresALaggingMember() {
    Cluster group;
    group.CompactPastC();
    group.LeadWithBAndD();
    assert(!group.Deliver(0, 2).accepted && group[2].Status().last.index == 1);
    const auto base = group[0].Request(Id("c")).value();
    assert(base.snapshot && base.entries.empty() && base.previous.index == 64 && base.commit == 64);
    const auto membership = group.catalogs[2]->replication_group()->membership.value();
    const auto record = DecodeMembersEntry({base.previous, base.snapshot->payload});
    assert(Voters(record.members) == 15);

    auto damaged = base;
    damaged.snapshot->preceding.front() ^= 1U;
    assert(!group[2].Receive(Id("a"), group[0].instance, damaged).accepted);
    auto uncommitted = base;
    uncommitted.commit = 63;
    assert(!group[2].Receive(Id("a"), group[0].instance, uncommitted).accepted);
    assert(group[2].Status().committed.index == 1);
    {
        CommandEngine engine(EngineConfig{.require_auth = false}, group.catalogs[2]);
        SessionState peer;
        (void)engine.Execute(peer, "HELLO 3\r\n");
        peer.replication_peer = std::make_shared<const MemberRecord>(group[2].Member(Id("a")).value());
        const auto statement = ReplicationRpcStatement(group[0].instance, base);
        assert(statement.line.find(" 64 SNAPSHOT '") != std::string::npos && statement.line.ends_with("' $1"));
        const std::vector<std::optional<std::string>> parameters{
            std::string(statement.parameter->begin(), statement.parameter->end())};
        assert(engine.Execute(peer, statement.line + "\r\n", parameters).find("matched\r\n#t\r\n") != std::string::npos);
    }
    const auto installed = group[2].Status();
    assert(installed.enabled && installed.role == "follower" && installed.last == base.previous);
    assert(installed.committed == base.previous && *installed.members == record.members);
    // The first reply was lost. The same base matches the installed log.
    assert(group.Deliver(0, 2).accepted);
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 3).accepted);
    assert(group[0].Status().serving && group[0].Status().committed.index == 65);
    group.CatchUp(0, 2);

    // Neither an old base nor one with older members can move C back.
    assert(group[2].Receive(Id("a"), group[0].instance, base).accepted);
    assert(group[2].Status().committed.index == 65);
    auto older = base;
    auto founding = record;
    founding.members = FoundingMembers(membership);
    assert(founding.kind == MembersEntry::Kind::kTermStart && founding.members.index < record.members.index);
    const DirectoryLogEntry forged{{base.term, 100U}, EncodeMembersEntry(founding)};
    older.previous = forged.position;
    older.commit = forged.position.index;
    older.snapshot->payload = forged.payload;
    older.prefix = ExtendDirectoryLogPrefix(older.snapshot->preceding, forged);
    assert(!group[2].Receive(Id("a"), group[0].instance, older).accepted);
    group.Expire(1);
    assert(group.Deliver(1, 2).accepted && group.Deliver(1, 3).accepted);
    const auto stale = group[2].Receive(Id("a"), group[0].instance, base);
    assert(!stale.accepted && stale.term > base.term);
    assert(group[2].Status().committed.index == 65 && Voters(*group[2].Status().members) == 15);

    group.Open(2);
    assert(group[2].Status().committed.index == 65 && Voters(*group[2].Status().members) == 15);
    group.catalogs[2].reset();
    const auto root = group.Path(2);
    const auto log = ReplicationDirectoryLog::Read(root, ReadDataDirManifest(root).value(), std::nullopt).value();
    assert(log.snapshot().entry.position == base.previous && log.applied() == 65);
    std::ostringstream output;
    assert(VerifyDataDirectory(root, output).errors == 0);
}

// The admitted peer session of D at another member.
struct PeerSession {
    CommandEngine engine;
    SessionState session{};

    PeerSession(const Cluster& group, std::size_t source)
        : engine(EngineConfig{.require_auth = false}, group.catalogs[source]) {
        (void)engine.Execute(session, "HELLO 3\r\n");
        session.replication_peer = std::make_shared<const MemberRecord>(group[source].Member(Id("d")).value());
    }
    ChunkReplyMap Query(std::string_view statement) {
        const auto wire = engine.Execute(session, std::string(statement) + "\r\n");
        const auto reply = DecodeReplicationValue(wire);
        assert(reply.type == '%');
        ChunkReplyMap fields;
        for (std::size_t i = 0U; i < reply.items.size(); i += 2U) {
            const auto& field = reply.items[i + 1U];
            fields.emplace(std::string(reply.items[i].text), ChunkReplyField{field.type,
                field.type == '$' ? std::string(field.text) : std::to_string(field.unsigned_value)});
        }
        return fields;
    }
};

// What a test changes in the replies of the leader and in the snapshot.
struct Damage {
    std::function<void(std::string_view, ChunkReplyMap&)> reply{};
    std::function<void(ReceivedSnapshot&)> snapshot{};
};

// D fetches the committed directory of `source` and installs it. `staged`
// runs after the last transfer and before D checks the snapshot again.
void TakeDirectory(const Cluster& group, std::size_t source, const ElectionDirectory& wanted,
    const std::function<void()>& staged = {}, const Damage& damage = {}) {
    PeerSession peer(group, source);
    const ReplicationQuery query = [&](std::string_view statement) {
        auto reply = peer.Query(statement);
        if (damage.reply) damage.reply(statement, reply);
        return reply;
    };
    auto observed = wanted.position.index;
    auto snapshot = ReceiveReplicationSnapshot(*group.catalogs[3]->replication_group()->membership, query,
        wanted.term, observed);
    if (damage.snapshot) damage.snapshot(snapshot);
    UserRegistry users(group.Path(3), std::nullopt, std::array<std::uint8_t, 32>{}, true);
    group.catalogs[3]->InstallElectionDirectory(wanted, snapshot,
        [&](const ReplicationTree& tree, const TableNamespace& names) {
            StageTreeFromPeer(group.Path(3), query, tree, names);
            if (staged) staged();
        }, users);
}

template <class Action>
void RequireSuperseded(Action action) {
    bool superseded = false;
    try {
        action();
    } catch (const std::runtime_error& error) {
        superseded = std::string_view(error.what()).find("snapshot is superseded") != std::string_view::npos;
    }
    assert(superseded);
}

ElectionDirectory OfferDirectory(const Cluster& group, std::size_t leader) {
    for (unsigned int i = 0; i < 3U && !group[3].WantedDirectory(); ++i) assert(!group.Deliver(leader, 3).accepted);
    return group[3].WantedDirectory().value();
}

// D starts from the old sealed cut under its own fresh identity. It takes the
// place of C, whose directory is lost, and then keeps the group available.
void RestoredLearnerReplacesALostVoter() {
    Cluster group(true);
    std::ostringstream backup;
    assert(VerifyDataDirectory(group.temp.path() / "seed", backup).errors == 0);
    assert(ReadCatalogRevision(group.Path(0)) != ReadCatalogRevision(group.Path(3)));
    group.catalogs[2].reset();
    std::filesystem::remove_all(group.Path(2));
    group.LeadWithB();
    const auto wanted = OfferDirectory(group, 0);
    const auto term = group[0].Status().state.term;
    assert(wanted.leader == Id("a") && wanted.term == term && wanted.position == group[0].Status().committed);
    assert(group.Read(3, "blocks") == "*1\r\n:42\r\n");
    TakeDirectory(group, 0, wanted);
    assert(!group[3].WantedDirectory() && group[3].Status().role == "learner");
    assert(group[3].Status().committed == wanted.position);
    assert(ReadCatalogRevision(group.Path(0)) == ReadCatalogRevision(group.Path(3)));
    assert(group.Read(3, "blocks") == "*1\r\n:91\r\n");
    const auto installed = group[3].Receive(Id("a"), group[0].instance,
        ElectionRequest{.term = term, .previous = {1, 2}, .commit = wanted.position.index});
    // The entry is compacted on D, which names its committed cut instead.
    assert(!installed.accepted && installed.index == wanted.position.index);
    assert(installed.prefix != crypto::Sha256Digest{});

    assert(group.Deliver(0, 3).accepted);
    const auto add = group[0].Propose(term, true, "d");
    assert(add.refusal.empty());
    for (unsigned int i = 0; i < 3; ++i) assert(group.Deliver(0, 1).accepted && group.Deliver(0, 3).accepted);
    assert(group[0].Result(add, false).empty());
    const auto remove = group[0].Propose(term, false, "c");
    assert(remove.refusal.empty());
    for (unsigned int i = 0; i < 3; ++i) assert(group.Deliver(0, 1).accepted && group.Deliver(0, 3).accepted);
    assert(group[0].Result(remove, false).empty());
    assert(group[0].Propose(term, true, "c").refusal == "unknown_member");
    // A is lost as well. B and the restored member still form a majority.
    group.Open(3);
    group.catalogs[0].reset();
    group.Expire(3);
    assert(group.Deliver(3, 1).accepted && group.Deliver(3, 1).accepted);
    assert(group[3].Status().serving && Voters(*group[3].Status().members) == 11);
    assert(group.Read(3, "blocks") == "*1\r\n:91\r\n");
    group.catalogs[3].reset();
    std::ostringstream report;
    assert(VerifyDataDirectory(group.Path(3), report).errors == 0);
}

// A damaged reply or snapshot ends the transfer. D keeps its cut, and the next
// attempt continues from the pieces that arrived.
void DamagedDirectoryIsRefused() {
    Cluster group(true);
    group.LeadWithB();
    const auto wanted = OfferDirectory(group, 0);
    const auto root = group.Path(3);
    const auto catalog = ReadCatalogRevision(root);
    const auto users = ReadUsersFileImage(root);
    const auto tables = DescribeReplicationTree(root / "tables");
    PeerSession peer(group, 0);
    const auto unknown = peer.Query("REPLICATION FETCH TREE '" + std::string(64U, '0') + "'");
    assert(unknown.at("state").text == "no_tree" && !unknown.contains("data"));
    const auto& served = group.catalogs[0]->replication_group()->inventory->tables().records.tree;
    const auto fetch = "REPLICATION FETCH TREE '" + ReplicationDigestHex(served.digest) + "'";
    assert(peer.Query(fetch).at("data").text.size() == served.record_bytes);
    for (const auto* outside : {" OFFSET 99999999", " FILE 99999999", " FILE 0 OFFSET 99999999"})
        assert(peer.engine.Execute(peer.session, fetch + outside + "\r\n").find("INVALID_ARGUMENT") != std::string::npos);
    SessionState stranger;
    (void)peer.engine.Execute(stranger, "HELLO 3\r\n");
    assert(peer.engine.Execute(stranger, fetch + "\r\n").find("peer_required") != std::string::npos);

    const auto in_state = [](std::string_view state, auto change) {
        return Damage{.reply = [state, change](std::string_view statement, ChunkReplyMap& reply) {
            if (reply.at("state").text == state) change(statement, reply);
        }};
    };
    const auto flip = [](ChunkReplyMap& reply) { reply.at("data").text.back() ^= 1; };
    const std::pair<Damage, std::string_view> cases[]{
        {in_state("snapshot", [&](std::string_view, ChunkReplyMap& reply) { flip(reply); }), "snapshot checksum"},
        {in_state("snapshot", [](std::string_view, ChunkReplyMap& reply) {
            reply.at("snapshot_size").text = std::to_string(kReplicationSnapshotBytes + 1U);
        }), "snapshot header"},
        {in_state("snapshot", [](std::string_view, ChunkReplyMap& reply) { reply.at("commit_term").text = "9"; }),
            "another committed term"},
        {in_state("tree", [&](std::string_view, ChunkReplyMap& reply) { flip(reply); }), "piece checksum"},
        // A consistent piece with other bytes fails the checksum of its file.
        {in_state("tree", [&](std::string_view statement, ChunkReplyMap& reply) {
            if (statement.find(" FILE ") == std::string_view::npos) return;
            flip(reply);
            const auto checksum = crypto::Sha256Of(crypto::Bytes(reply.at("data").text));
            reply.at("sha256").text.assign(checksum.begin(), checksum.end());
        }), "artifact checksum"},
        {in_state("tree", [](std::string_view statement, ChunkReplyMap& reply) {
            if (statement.find(" FILE ") != std::string_view::npos) reply.at("state").text = "no_tree";
        }), "replaced its tables"},
        {Damage{.snapshot = [](ReceivedSnapshot& snapshot) { snapshot.catalog.back() ^= 1U; }},
            "differs from its election record"},
        {Damage{.snapshot = [](ReceivedSnapshot& snapshot) { snapshot.boundary.entry.payload = {42U}; }}, "superseded"},
        {Damage{.snapshot = [](ReceivedSnapshot& snapshot) { snapshot.tables.begin()->second = NewStoreId(); }},
            "table epoch"},
    };
    for (const auto& [damage, detail] : cases) {
        std::string refusal;
        try {
            TakeDirectory(group, 0, wanted, {}, damage);
        } catch (const std::exception& error) {
            refusal = error.what();
        }
        assert(refusal.find(detail) != std::string::npos);
        assert(!group.catalogs[3]->replication_group()->RecoveryRequired());
        assert(!std::filesystem::exists(root / kReplicationInstallName));
        assert(group[3].Status().enabled && group[3].Status().committed.index == 0);
        assert(ReadCatalogRevision(root) == catalog && ReadUsersFileImage(root) == users);
        assert(DescribeReplicationTree(root / "tables") == tables);
    }
    TakeDirectory(group, 0, wanted);
    assert(group[3].Status().committed == wanted.position);
    assert(group.Read(3, "blocks") == "*1\r\n:91\r\n");
}

// The old table is parked and the new one is not yet in place. That state
// must stay private, although the name exists before and after the change.
void ReadersWaitWhileADirectoryIsReplaced() {
    Cluster group(true);
    group.LeadWithB();
    const auto wanted = OfferDirectory(group, 0);
    const auto root = group.Path(3);
    const auto before = ReadCatalogRevision(root);
    std::barrier step(2);
    bool paused = false;
    struct ResetObserver {
        ~ResetObserver() { SetDirectorySyncObserverForTests({}); }
    } reset_observer;
    SetDirectorySyncObserverForTests([&](const auto&) {
        if (paused || std::filesystem::exists(root / "tables")) return;
        paused = true;
        step.arrive_and_wait();
        step.arrive_and_wait();
    });
    std::thread receiver([&] { TakeDirectory(group, 0, wanted); });
    step.arrive_and_wait();
    // The catalog and the statement gate still belong to the previous cut.
    assert(ReadCatalogRevision(root) == before);
    assert(!group.catalogs[3]->replication_group()->publication.try_lock_shared());
    std::string seen;
    std::thread reader([&] { seen = group.Read(3, "blocks"); });
    step.arrive_and_wait();
    receiver.join();
    reader.join();
    assert(paused && seen == "*1\r\n:91\r\n");
    assert(ReadCatalogRevision(root) != before);
}

// The leader's term ends while its snapshot waits in private storage.
void SnapshotOfAnOldTermIsRefused() {
    Cluster group(true);
    group.LeadWithB();
    const auto wanted = OfferDirectory(group, 0);
    RequireSuperseded([&] {
        TakeDirectory(group, 0, wanted, [&] {
            group.Expire(1);
            assert(group.Deliver(1, 2).accepted);
            group.CatchUp(1, 2);
            (void)group.Deliver(1, 3);
            assert(group[3].Status().state.term == wanted.term + 1 && group[3].Status().leader == "b");
        });
    });
    // The refusal changed nothing, and the member still serves its old cut.
    assert(!group.catalogs[3]->replication_group()->RecoveryRequired());
    assert(group[3].Status().enabled && group[3].Status().committed.index == 0);
    assert(group.Read(3, "blocks") == "*1\r\n:42\r\n");
    TakeDirectory(group, 1, OfferDirectory(group, 1));
    assert(group[3].Status().committed == group[1].Status().committed);
    assert(group.Read(3, "blocks") == "*1\r\n:91\r\n");
}

// D applies entries past the snapshot while the transfer is paused.
void SnapshotBelowTheAppliedCutIsRefused() {
    Cluster group;
    group.LeadWithB();
    const auto first = group[0].Status().committed;
    // D knows its leader but lacks every entry of the log.
    assert(!group[3].Receive(Id("a"), group[0].instance, ElectionRequest{.term = 1, .previous = {1, 9}}).accepted);
    assert(first.index == 1 && group[3].Status().committed.index == 0);
    RequireSuperseded([&] {
        TakeDirectory(group, 0, {.leader = Id("a"), .term = 1, .position = first}, [&] {
            assert(group[0].Propose(1, false, "c").refusal.empty());
            for (unsigned int i = 0; i < 3; ++i) assert(group.Deliver(0, 1).accepted);
            group.CatchUp(0, 3);
            assert(group[3].Status().committed.index == 3);
        });
    });
    const auto status = group[3].Status();
    assert(status.enabled && status.committed.index == 3 && Everyone(*status.members) == 11);
    assert(!group.catalogs[3]->replication_group()->RecoveryRequired());
    group.Open(3);
    assert(group[3].Status().committed.index == 3 && Voters(*group[3].Status().members) == 3);
}

int Child(const std::string& command) {
#ifdef _WIN32
    return std::system(("\"" + command + "\"").c_str());
#else
    const auto result = std::system(command.c_str());
    return result >= 0 && WIFEXITED(result) ? WEXITSTATUS(result) : -1;
#endif
}

void ElectionBaseCrashBoundaries(const std::string& executable) {
    Cluster group;
    group.CompactPastC();
    for (auto& catalog : group.catalogs) catalog.reset();
    for (const auto* point : {
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_RENAME_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_LOG_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE"}) {
        const auto root = group.temp.path() / "crashed";
        std::filesystem::remove_all(root);
        std::filesystem::copy(group.Path(2), root, std::filesystem::copy_options::recursive);
        const auto quoted = [](const std::string& text) { return '"' + text + '"'; };
        assert(Child(quoted(executable) + " --base-child " + quoted(root.string()) + ' ' +
            quoted(group.Path(0).string()) + ' ' + point) == 86);
        const bool before = std::string_view(point).ends_with("BEFORE_GUARD_ONCE");
        const bool retired = std::string_view(point).ends_with("RETIRED_ONCE");
        assert(std::filesystem::exists(root / kReplicationInstallName) == (!before && !retired));
        if (!before && !retired) {
            std::ostringstream pending;
            assert(VerifyDataDirectory(root, pending).errors == 0);
            assert(pending.str().find("replication_install_pending") != std::string::npos);
        }
        CatalogConfig config;
        config.data_dir = root;
        {
            TableCatalog member(config);
            const auto status = member.replication_group()->election->Status();
            assert(status.committed.index == (before ? 1U : 64U) && status.last == status.committed);
            assert(Voters(*status.members) == (before ? 7U : 15U));
        }
        assert(!std::filesystem::exists(root / kReplicationInstallName));
        assert(!std::filesystem::exists(root / ".chunkdb.lock" / "replication.stage"));
        std::ostringstream output;
        assert(VerifyDataDirectory(root, output).errors == 0);
    }
}

// D stops at each step of replacing its old directory with the leader's.
void ElectionDirectoryCrashBoundaries(const std::string& executable) {
    Cluster group(true);
    group.LeadWithB();
    const auto committed = group[0].Status().committed;
    for (auto& catalog : group.catalogs) catalog.reset();
    for (const auto* point : {
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_PIECE_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_STAGED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_RENAME_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_LOG_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE"}) {
        const auto root = group.temp.path() / "crashed";
        std::filesystem::remove_all(root);
        std::filesystem::copy(group.Path(3), root, std::filesystem::copy_options::recursive);
        const auto quoted = [](const std::string& text) { return '"' + text + '"'; };
        assert(Child(quoted(executable) + " --directory-child " + quoted(root.string()) + ' ' +
            quoted(group.Path(0).string()) + ' ' + point) == 86);
        const bool before = std::string_view(point).find("REPLICATION_TREE") != std::string_view::npos ||
            std::string_view(point).ends_with("BEFORE_GUARD_ONCE");
        const bool retired = std::string_view(point).ends_with("RETIRED_ONCE");
        assert(std::filesystem::exists(root / kReplicationInstallName) == (!before && !retired));
        std::ostringstream pending;
        assert(VerifyDataDirectory(root, pending).errors == 0);
        CatalogConfig config;
        config.data_dir = root;
        {
            const auto member = std::make_shared<TableCatalog>(config);
            const auto status = member->replication_group()->election->Status();
            assert(status.committed == (before ? DirectoryLogPosition{} : committed) && status.last == status.committed);
            assert(Voters(*status.members) == 7U && status.state.term == committed.term);
            assert(member->replication_group()->membership->local_member == "d");
            CommandEngine engine(EngineConfig{.require_auth = false}, member);
            SessionState session;
            (void)engine.Execute(session, "HELLO 3\r\n");
            assert(engine.Execute(session, "GET BLOCK 0 0 FROM blocks\r\n") ==
                (before ? "*1\r\n:42\r\n" : "*1\r\n:91\r\n"));
        }
        assert(!std::filesystem::exists(root / kReplicationInstallName));
        assert(!std::filesystem::exists(root / ".chunkdb.lock" / "replication.stage"));
        std::ostringstream output;
        assert(VerifyDataDirectory(root, output).errors == 0);
    }
}

void UncertainMembershipAppendFencesTheLeader() {
    Cluster group;
    group.ElectA();
    txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_DIRECTORY_LOG_SYNC_FAIL_ONCE", "1");
    const auto proposal = group[0].Propose(1, false, "c");
    assert(group[0].Result(proposal, false) == "outcome_unknown");
    assert(!group[0].Status().enabled && !group[0].Request(Id("b")));
    assert(group[0].Propose(1, false, "b").refusal == "replication_fenced");
    group.Open(0);
    assert(group[0].Status().committed.index == 1 && Voters(*group[0].Status().members) == 7);
}

// D is the only survivor that holds the entry granting its voting rights.
void NewVoterLeadsMembersMissingItsAdmission() {
    Cluster group;
    group.ElectA();
    assert(group[0].Propose(1, true, "d").refusal.empty());
    for (unsigned int i = 0; i < 2; ++i) assert(group.Deliver(0, 1).accepted && group.Deliver(0, 3).accepted);
    assert(Voters(*group[0].Status().members) == 15 && group[2].Status().last.index == 1);
    // A is gone. The log of C still lists D as a learner.
    group.Expire(3);
    assert(group.Deliver(3, 2).accepted);
    assert(group[3].Status().role == "candidate");
    assert(group.Deliver(3, 1).accepted);
    assert(group[3].Status().role == "leader");
    assert(group.Deliver(3, 1).accepted);
    assert(!group.Deliver(3, 2).accepted);
    for (unsigned int i = 0; i < 3; ++i) assert(group.Deliver(3, 2).accepted);
    assert(group[3].Status().serving && group[3].Status().committed.index == 4);
    group.CatchUp(3, 2);
    assert(Voters(*group[2].Status().members) == 15);
}

void LearnerVotesBeforeReceivingItsAdmission() {
    Cluster group;
    group.ElectA();
    assert(group[0].Propose(1, true, "d").refusal.empty());
    for (unsigned int i = 0; i < 2; ++i) assert(group.Deliver(0, 1).accepted && group.Deliver(0, 2).accepted);
    assert(Voters(*group[0].Status().members) == 15 && group[3].Status().role == "learner");
    // Three of the four voters remain. B needs D, whose log ends before the change.
    group.Expire(1);
    assert(group.Deliver(1, 2).accepted);
    assert(group[1].Status().role == "candidate");
    assert(group.Deliver(1, 3).accepted);
    assert(group[1].Status().role == "leader" && group[3].Status().voted_for == "b");
    group.Open(3);
    assert(group[3].Status().voted_for == "b" && group[3].Status().role == "learner");
    assert(group.Deliver(1, 2).accepted && !group[1].Status().serving);
    group.CatchUp(1, 3);
    assert(group[1].Status().serving && group[3].Status().role == "follower");
}

// A abandons a joint change held only by D. D then campaigns past the term of
// the group and must still return to the elected leader's log.
void AbandonedLearnerTermReachesTheLeader() {
    Cluster group;
    group.ElectA();
    assert(group[0].Propose(1, true, "d").refusal.empty());
    assert(group.Deliver(0, 3).accepted);
    group.Expire(1);
    assert(group.Deliver(1, 2).accepted && group.Deliver(1, 2).accepted);
    assert(group[1].Status().serving && group[1].Status().state.term == 2);
    group.Expire(3);
    group.Expire(3);
    assert(group[3].Status().state.term == 3);
    assert(!group.Deliver(1, 3).accepted);
    assert(group[1].Status().role == "follower" && group[1].Status().state.term == 3);
    group.Expire(1);
    assert(group.Deliver(1, 2).accepted && group.Deliver(1, 2).accepted);
    assert(group[1].Status().serving && group[1].Status().state.term == 4);
    group.CatchUp(1, 3);
    assert(group[3].Status().role == "learner" && Incoming(*group[3].Status().members) == 0);
}

// Only C holds the final entry of its own removal when the leader is lost.
void RemovedVoterFinishesItsRemoval() {
    Cluster group;
    group.ElectA();
    assert(group[0].Propose(1, true, "d").refusal.empty());
    for (unsigned int i = 0; i < 2; ++i) assert(group.Deliver(0, 1).accepted && group.Deliver(0, 2).accepted);
    for (std::size_t i = 1; i < 4; ++i) group.CatchUp(0, i);
    assert(group[0].Propose(1, false, "c").refusal.empty());
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 3).accepted);
    assert(group.Deliver(0, 2).accepted && group.Deliver(0, 2).accepted);
    assert(group[2].Status().last.index == 5 && group[2].Status().committed.index == 4);
    // B and D need C for a majority of the old four. C has the longer log.
    group.Expire(1);
    assert(group.Deliver(1, 3).accepted && !group.Deliver(1, 2).accepted);
    assert(group[1].Status().role == "candidate");
    group.Expire(2);
    assert(group[2].Status().role == "candidate" && group[2].Status().state.term == 3);
    assert(group.Deliver(2, 1).accepted && group.Deliver(2, 3).accepted);
    assert(group[2].Status().role == "leader" && !group[2].Status().serving);
    for (const std::size_t voter : {1U, 3U}) {
        assert(!group.Deliver(2, voter).accepted);
        assert(group.Deliver(2, voter).accepted && group.Deliver(2, voter).accepted);
    }
    assert(group[2].Status().role == "removed" && group[2].Status().committed.index == 6);
    group.Expire(2);
    assert(group[2].Status().role == "removed" && group[2].Status().state.term == 3);
    group.Expire(1);
    assert(group.Deliver(1, 3).accepted && group.Deliver(1, 3).accepted);
    assert(group[1].Status().serving && Voters(*group[1].Status().members) == 11);
}

void PeerReconnectsPastADeadSession() {
    Cluster group;
    const auto& receiver = *group.catalogs[0]->replication_group();
    const auto& membership = receiver.membership.value();
    const auto own = group[1].Self();
    const auto admit = [&](const MemberRecord& sender, std::shared_ptr<const MemberRecord>& ticket) {
        return receiver.AdmitPeer(StoreIdHex(membership.group), StoreIdHex(sender.identity),
            ReplicationDigestHex(membership.genesis), EncodeMemberRecord(sender), ticket);
    };
    std::shared_ptr<const MemberRecord> partitioned;
    std::shared_ptr<const MemberRecord> healed;
    // The group dials the endpoint in its log, not the one a member claims.
    auto moved = own;
    moved.endpoint = "chunks://elsewhere.example:4242/";
    assert(admit(moved, partitioned) == ReplicationGroup::Admission::kMismatch && !partitioned);
    // Only a request to join has no admitted index.
    auto joining = own;
    joining.admitted = 0U;
    assert(admit(joining, partitioned) == ReplicationGroup::Admission::kMismatch);
    assert(admit(own, partitioned) == ReplicationGroup::Admission::kAccepted && *partitioned == own);
    assert(admit(own, healed) == ReplicationGroup::Admission::kAccepted);
    assert(admit(own, healed) == ReplicationGroup::Admission::kDuplicate);

    group.ElectA();
    assert(group[0].Propose(1, false, "b").refusal.empty());
    for (unsigned int i = 0; i < 2; ++i) assert(group.Deliver(0, 1).accepted && group.Deliver(0, 2).accepted);
    // Until the final entry commits, B can hold the only log that can win.
    assert(Voters(*group[0].Status().members) == 5);
    std::shared_ptr<const MemberRecord> late;
    assert(admit(own, late) == ReplicationGroup::Admission::kRemoved && !late);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 5 && std::string_view(argv[1]) == "--base-child") {
        const std::filesystem::path root(argv[2]);
        const std::filesystem::path leader(argv[3]);
        const ProcessLock writer(root);
        const ProcessLock serving(root, ProcessLock::Mode::kServingManaged);
        auto manifest = ReadDataDirManifest(root).value();
        auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
        log.Confirm();
        const auto source = ReplicationDirectoryLog::Read(leader, ReadDataDirManifest(leader).value(), std::nullopt).value();
        // A member stores the sender's term before it handles the base.
        PersistReplicationTermVote(root, manifest,
            {.term = source.snapshot().entry.position.term, .participating = true});
        txn_test::ScopedEnv failpoint(argv[4], "1");
        InstallElectionBase(root, manifest, log, source.snapshot());
        return 3;
    }
    if (argc == 5 && std::string_view(argv[1]) == "--directory-child") {
        const std::filesystem::path root(argv[2]);
        const std::filesystem::path leader(argv[3]);
        const ProcessLock writer(root);
        const ProcessLock serving(root, ProcessLock::Mode::kServingManaged);
        auto manifest = ReadDataDirManifest(root).value();
        auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
        log.Confirm();
        const auto source_manifest = ReadDataDirManifest(leader).value();
        const auto source = ReplicationDirectoryLog::Read(leader, source_manifest, std::nullopt).value();
        assert(source.snapshot().entry.position.index == 0U && source.applied() == source.entries().size());
        DirectoryLogSnapshot boundary{.entry = source.entries().back()};
        for (const auto& entry : source.entries().first(source.entries().size() - 1U))
            boundary.preceding_prefix = ExtendDirectoryLogPrefix(boundary.preceding_prefix, entry);
        auto snapshot = DecodeReplicationSnapshot(EncodeReplicationSnapshot(leader,
            source_manifest.replication_membership.value(), boundary,
            ReplicationGenesis::ReadTables(leader / kReplicationInventoryName, source.inventory_digest())),
            manifest.replication_membership.value(), boundary.entry.position);
        PersistReplicationTermVote(root, manifest, {.term = boundary.entry.position.term, .participating = true});
        txn_test::ScopedEnv failpoint(argv[4], "1");
        StageElectionDirectory(root, manifest, snapshot, [&](const ReplicationTree& tree, const TableNamespace&) {
            const auto staged = StageLocalReplicationTree(root, leader / "tables");
            assert(staged == tree);
        });
        (void)InstallElectionDirectory(root, manifest, log, snapshot);
        return 3;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        ElectionBaseCrashBoundaries(argv[0]);
        ElectionDirectoryCrashBoundaries(argv[0]);
        return 0;
    }
    SplitVote();
    VoteSurvivesRestart();
    MinorityAndHeal();
    MembershipAndRestart();
    PeersFollowTheLog();
    RestartDuringJointChange();
    StaleConfirmationCannotFinishWrite();
    FailedPublicationFencesTheMember();
    CompactedMembership();
    CompactedLeaderRestoresALaggingMember();
    RestoredLearnerReplacesALostVoter();
    DamagedDirectoryIsRefused();
    ReadersWaitWhileADirectoryIsReplaced();
    SnapshotOfAnOldTermIsRefused();
    SnapshotBelowTheAppliedCutIsRefused();
    UncertainMembershipAppendFencesTheLeader();
    NewVoterLeadsMembersMissingItsAdmission();
    LearnerVotesBeforeReceivingItsAdmission();
    AbandonedLearnerTermReachesTheLeader();
    RemovedVoterFinishesItsRemoval();
    PeerReconnectsPastADeadSession();
}
