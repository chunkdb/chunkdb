// Elections and changes of the members, one message at a time, and what a member
// does with the directory that its leader offers.

#include <algorithm>
#include <array>
#include <barrier>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "catalog_revision.hpp"
#include "checkpoint.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "durability_io.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"
#include "replication_snapshot.hpp"
#include "replication_transfer.hpp"
#include "replication_tree.hpp"
#include "store_manifest.hpp"
#include "txn_test_utils.hpp"
#include "users.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;

// The voters A, B and C and the learner D. Every log starts at the position
// {1, 1}, so the first election has the term 2 and its first entry the index 2.
// The log thread of a sender has always synced what it has.
struct Quartet : Cluster {
    Quartet() : Cluster(4U, 1U) {}

    void Expire(std::size_t i) {
        now = std::max(now, (*this)[i].Status().deadline);
        (*this)[i].Tick();
    }

    ElectionReply Send(std::size_t from, std::size_t to) const {
        auto& sender = (*this)[from];
        while (sender.SyncLog()) {}
        const auto request = sender.Request(Id(names[to])).value();
        const auto reply = (*this)[to].Receive(Id(names[from]), sender.instance, request);
        sender.Observe(Id(names[to]), request, reply);
        return reply;
    }

    // Applies what is committed and stops cleanly, so the directory keeps the
    // position.
    void Restart(std::size_t i) {
        Drain(i);
        Open(i);
    }

    void ElectA() {
        Expire(0U);
        assert(Send(0U, 1U).accepted);
        assert((*this)[0].Status().role == "leader");
        assert((*this)[0].WriteFence(2U) == "no_quorum");
        assert(Send(0U, 1U).accepted);
        assert((*this)[0].Status().serving);
        for (std::size_t i = 1U; i < members; ++i) {
            assert(Send(0U, i).accepted);
            assert((*this)[i].Status().committed.index == 2U);
        }
    }
};

void SplitVote() {
    Quartet group;
    const auto first = group[0].Status().deadline;
    assert(first >= group.now + 1s && first <= group.now + 2s);
    group.now += 2s;
    for (std::size_t i = 0U; i < 4U; ++i) group[i].Tick();
    assert(group[3].Status().role == "learner" && !group[3].Request(Id("a")));
    for (std::size_t i = 0U; i < 3U; ++i) {
        assert(group[i].Status().role == "candidate");
        assert(!group.Send(i, (i + 1U) % 3U).accepted);
        assert(group[i].Status().committed.index == 1U);
    }
    const auto a = group[0].Status().deadline;
    const auto b = group[1].Status().deadline;
    const auto c = group[2].Status().deadline;
    assert(a != b || b != c);
    const auto next = std::min({a, b, c});
    group.now = next - 1ms;
    for (std::size_t i = 0U; i < 3U; ++i) {
        group[i].Tick();
        assert(group[i].Status().state.term == 2U);
    }
    group.now = next;
    for (std::size_t i = 0U; i < 3U; ++i) group[i].Tick();
    const std::size_t candidate = next == a ? 0U : next == b ? 1U : 2U;
    const std::size_t voter = next != a ? 0U : next != b ? 1U : 2U;
    assert(group.Send(candidate, voter).accepted);
    assert(group.Send(candidate, voter).accepted);
    assert(group[candidate].Status().serving && group[candidate].Status().state.term == 3U);
}

void VoteSurvivesRestart() {
    Quartet group;
    group.now += 2s;
    group[0].Tick();
    group[2].Tick();
    const auto a = group[0].Request(Id("b")).value();
    const auto c = group[2].Request(Id("b")).value();
    assert(!group[1].Receive(Id("a"), "copied-credentials", a).accepted);
    assert(group[1].Status().state.term == 1U);
    assert(group[1].Receive(Id("a"), group[0].instance, a).accepted);
    group.Open(1U);
    assert(group[1].Status().voted_for == "a" && group[1].Status().role == "follower");
    assert(!group[1].Receive(Id("c"), group[2].instance, c).accepted);
    assert(group[1].Receive(Id("a"), group[0].instance, a).accepted);
    assert(ReadDataDirManifest(group.Path(1U))->replication_term_vote->voted_for == Id("a"));
    assert(group.Send(0U, 1U).accepted && group.Send(0U, 1U).accepted);
    // A higher term always revokes leadership, even if the candidate
    // cannot win because it lacks the committed log.
    group.Expire(2U);
    assert(!group.Send(2U, 0U).accepted);
    assert(group[0].Status().role == "follower" && group[0].Status().state.term == 3U);
    assert(group[0].Status().voted_for.empty());
    assert(!group[0].Receive(Id("c"), group[2].instance, c).accepted);
    group.Open(0U);
    assert(group[0].Status().state.term == 3U && !group[0].Status().serving);
}

void MinorityAndHeal() {
    Quartet group;
    group.ElectA();
    CommandEngine engine(EngineConfig{.require_auth = false}, group.catalogs[0]);
    SessionState old_session;
    assert(engine.Execute(old_session, "HELLO 3\r\n").find("leader") != std::string::npos);
    assert(old_session.replication_term == 2U);
    assert(group[1].Propose(2U, false, "c").refusal == "not_leader");
    const auto isolated = group[0].Propose(2U, false, "c");
    assert(isolated.refusal.empty() && group[0].SyncLog() && group[0].Result(isolated, false) == "pending");
    const auto old_append = group[0].Request(Id("b")).value();
    assert(group[0].Status().committed.index == 2U && Incoming(*group[0].Status().members) == 0U);
    group.Expire(1U);
    assert(group.Send(1U, 2U).accepted);
    assert(group.Send(1U, 2U).accepted);
    assert(group[1].Status().serving && group[1].Status().committed.term == 3U);
    const auto rejection = group[1].Receive(Id("a"), group[0].instance, old_append);
    assert(!rejection.accepted && rejection.term == 3U);
    group[0].Observe(Id("b"), old_append, rejection);
    assert(group[0].Status().role == "follower" && group[0].Status().committed.index == 2U);
    assert(group[0].Status().last.index == 3U);
    assert(group[0].Result(isolated, false) == "outcome_unknown");
    assert(group[0].WriteFence(2U) == "stale_term");
    assert(engine.Execute(old_session, "ALTER REPLICATION GROUP REMOVE MEMBER 'c'\r\n").find(
        "reason=stale_term") != std::string::npos);
    assert(engine.Execute(old_session, "SET BLOCK 0 0 IN t n = 42\r\n").find("reason=stale_term") != std::string::npos);
    SessionState fresh;
    (void)engine.Execute(fresh, "HELLO 3\r\n");
    assert(engine.Execute(fresh, "SET BLOCK 0 0 IN t n = 42\r\n").find("reason=not_leader") != std::string::npos);
    // The new leader's term start replaces A's private joint entry.
    assert(group.Send(1U, 0U).accepted);
    assert(group[0].Status().committed == group[1].Status().committed);
    assert(Voters(*group[0].Status().members) == 7U && Incoming(*group[0].Status().members) == 0U);
    group.Expire(1U);
    assert(group[1].Status().role == "follower" && !group[1].Status().serving);
}

void MembershipAndRestart() {
    Quartet group;
    group.ElectA();
    assert(group[0].Propose(2U, true, "e").refusal == "unknown_member");
    group.Open(3U);
    assert(group[0].Propose(2U, true, "d").refusal == "learner_behind");
    assert(group.Send(0U, 3U).accepted);
    const auto add = group[0].Propose(2U, true, "d");
    assert(add.refusal.empty());
    assert(group[0].Propose(2U, false, "c").refusal == "membership_pending");
    assert(group[0].SyncLog());
    const auto joint = group[0].Request(Id("b")).value();
    const auto receipt = group[1].Receive(Id("a"), group[0].instance, joint);
    assert(receipt.accepted);
    group[0].Observe(Id("b"), joint, receipt);
    group[0].Observe(Id("b"), joint, receipt);
    // A and B are a majority of the old three, short of the new four.
    assert(group[0].Status().committed.index == 2U);
    assert(Incoming(*group[0].Status().members) == 0U);
    group.Open(1U);
    assert(Incoming(*group[1].Status().members) == 0U && group[1].Status().last.index == 3U);
    assert(group.Send(0U, 1U).accepted);
    assert(group.Send(0U, 2U).accepted);
    assert(Incoming(*group[0].Status().members) == 15U && group[0].Status().committed.index == 3U);
    assert(group.Send(0U, 1U).accepted && group.Send(0U, 2U).accepted);
    assert(group[0].Status().committed.index == 4U);
    // Final-entry receipts alone do not confirm the committed cut.
    assert(group[0].Result(add, false) == "pending");
    assert(group.Send(0U, 1U).accepted && group.Send(0U, 2U).accepted);
    assert(group[0].Result(add, false).empty());
    assert(group.Send(0U, 3U).accepted);
    group.Restart(3U);
    assert(Voters(*group[3].Status().members) == 15U && group[3].Status().role == "follower");
    const auto remove = group[0].Propose(2U, false, "c");
    assert(remove.refusal.empty());
    assert(group.Send(0U, 1U).accepted);
    // A and B have a majority of the proposed three but not the old four.
    assert(group[0].Status().committed.index == 4U);
    assert(group.Send(0U, 3U).accepted);
    assert(group[0].Status().committed.index == 5U);
    assert(group.Send(0U, 1U).accepted);
    assert(Voters(*group[0].Status().members) == 11U);
    assert(group.Send(0U, 1U).accepted && group[0].Result(remove, false).empty());
    assert(group.Send(0U, 3U).accepted);
    // C is no peer any more, and its own log does not say so.
    assert(!group[0].Request(Id("c")) && group[2].Status().last.index == 4U);
    assert(!group[0].Member(Id("c")) && group[0].Peers().members.size() == 2U);
    for (const std::size_t i : {0U, 1U, 3U}) {
        group.Restart(i);
        const auto status = group[i].Status();
        assert(Voters(*status.members) == 11U && Everyone(*status.members) == 11U);
        assert(status.committed.index == 6U && Incoming(*status.members) == 0U && status.members->index == 6U);
        assert(!status.serving);
    }
    group.Expire(2U);
    assert(group[2].Status().role == "candidate");
    // Its higher term does not count, and the refusal tells it why.
    const auto vote = group[2].Request(Id("b")).value();
    assert(!group[1].Receive(Id("c"), group[2].instance, vote).accepted && group[1].Status().state.term == 2U);
    {
        CommandEngine engine(EngineConfig{.require_auth = false}, group.catalogs[1]);
        SessionState peer;
        (void)engine.Execute(peer, "HELLO 3\r\n");
        peer.replication_peer = std::make_shared<const MemberRecord>(group[2].Self());
        const auto statement = ReplicationRpcStatement(group[2].instance, vote);
        assert(engine.Execute(peer, statement.line + "\r\n").starts_with("-ERR AUTH_FAILED reason=member_removed "));
    }
    assert(group[2].NoteRemoved() && !group[2].NoteRemoved());
    group.Expire(2U);
    assert(group[2].Status().role == "removed" && !group[2].Request(Id("b")));
    group.Expire(3U);
    assert(group.Send(3U, 1U).accepted && group.Send(3U, 1U).accepted);
    assert(group[3].Status().serving);
    assert(group[3].Propose(3U, true, "c").refusal == "unknown_member");
}

// Accepts one more entry of the leader, A by default, at B, as if it had sent it.
ElectionReply AppendAtB(const Quartet& group, MembersEntry::Kind kind, const GroupMembers& members,
    DirectoryLogPosition position, std::uint64_t commit, std::size_t leader = 0U) {
    const auto held = group[1].Status();
    auto beat = group[leader].Request(Id("b")).value();
    assert(beat.previous == held.last && beat.entries.empty());
    const auto root = group.Path(1U);
    MembersEntry record;
    record.kind = kind;
    record.users = crypto::Sha256Of(ReadUsersFileImage(root).value());
    record.catalog = crypto::Sha256Of(EncodeCatalogRevision(ReadCatalogRevision(root).value()));
    record.members = members;
    beat.commit = commit;
    beat.entries.push_back({position, EncodeMembersEntry(record)});
    return group[1].Receive(Id(group.names[leader]), group[leader].instance, beat);
}

// The log alone says who the peers are. A learner is one from its entry on, and no
// longer once another entry replaces it.
void PeersFollowTheLog() {
    Quartet group;
    group.ElectA();
    assert(group.Send(0U, 1U).accepted);
    const auto before = group[1].Peers();
    const auto first = *group[1].Status().members;
    assert(before.members.size() == 3U && first.index == 1U);
    auto grown = first;
    grown.index = 3U;
    MemberRecord joiner;
    joiner.identity.fill(0xffU);
    joiner.admitted = 3U;
    joiner.name = "e";
    joiner.endpoint = "chunks://e.example:4242/";
    grown.members.push_back(joiner);
    auto promoted = grown;
    promoted.members.back().voter = true;
    bool refused = false;
    try {
        (void)AppendAtB(group, MembersEntry::Kind::kLearners, promoted, {2U, 3U}, 2U);
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find("no learner of this entry") != std::string_view::npos;
    }
    assert(refused && group[1].Status().last.index == 2U && group[1].Peers().version == before.version);

    assert(AppendAtB(group, MembersEntry::Kind::kLearners, grown, {2U, 3U}, 2U).accepted);
    const auto after = group[1].Peers();
    assert(after.version != before.version && after.members.size() == 4U);
    assert(group[1].Member(joiner.identity) == joiner && group[1].Status().members->index == 1U);
    assert(group[1].WaitForPeers(before.version, {}).version == after.version);
    // It is known now, so its higher term counts like that of any other learner.
    group[1].SetPeerInstance(joiner.identity, "joiner");
    const ElectionRequest higher{.vote = true, .term = 3U, .previous = {2U, 3U}};
    assert(group[1].Receive(joiner.identity, "joiner", higher).term == 3U);
    group.Open(1U);
    const auto reopened = group[1].Peers();
    assert(group[1].Member(joiner.identity) == joiner && reopened.members.size() == 4U);

    // Only B has the entry, so the next leader replaces it.
    group.Expire(2U);
    assert(group.Send(2U, 0U).accepted && group.Send(2U, 0U).accepted && group[2].Status().serving);
    group.CatchUp(2U, 1U);
    assert(!group[1].Member(joiner.identity) && group[1].Peers().members.size() == 3U);
    assert(*group[1].Status().members == first);
    // This log has committed the index of its admission without it.
    using Introduction = ReplicationElection::Introduction;
    assert(group[1].Status().committed.index == 3U && group[1].Introduce(joiner) == Introduction::kRemoved);
    // One that names a later entry than this log has committed is not removed.
    // The log may still be on its way.
    joiner.admitted = 4U;
    assert(group[1].Introduce(joiner) == Introduction::kMember);

    // It comes back under the same identity. A caller that saw neither change
    // can still tell that the connection to it has to begin again, and only
    // that one.
    grown.index = 4U;
    grown.members.back() = joiner;
    assert(AppendAtB(group, MembersEntry::Kind::kLearners, grown, {group[2].Status().state.term, 4U}, 3U, 2U).accepted);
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
    Quartet group;
    group.ElectA();
    const auto change = group[0].Propose(2U, true, "d");
    assert(change.refusal.empty());
    assert(group.Send(0U, 1U).accepted);
    group.Open(0U);
    group.Open(1U);
    group.Expire(1U);
    assert(group.Send(1U, 0U).accepted);
    assert(group[1].Status().role == "candidate");
    assert(group.Send(1U, 2U).accepted);
    assert(group[1].Status().role == "leader" && !group[1].Status().serving);
    assert(group.Send(1U, 0U).accepted);
    assert(!group.Send(1U, 2U).accepted);  // C is missing the joint entry.
    assert(group.Send(1U, 2U).accepted);
    assert(group[1].Status().committed.index == 4U && Incoming(*group[1].Status().members) == 15U);
    assert(group.Send(1U, 0U).accepted && group.Send(1U, 2U).accepted);
    assert(Voters(*group[1].Status().members) == 15U);
    assert(group[1].Result(change, false) == "outcome_unknown");
    group.Restart(1U);
    assert(group[1].Status().committed.index == 5U && Voters(*group[1].Status().members) == 15U);
}

void StaleConfirmationCannotFinishWrite() {
    Quartet group;
    group.ElectA();
    const auto change = group[0].Propose(2U, false, "c");
    assert(change.refusal.empty());
    assert(group.Send(0U, 1U).accepted && group.Send(0U, 1U).accepted);
    const auto confirmation = group[0].Request(Id("b")).value();
    const auto receipt = group[1].Receive(Id("a"), group[0].instance, confirmation);
    assert(receipt.accepted && group[0].Result(change, false) == "pending");
    group.Expire(1U);
    assert(group.Send(1U, 0U).accepted);
    assert(group.Send(1U, 0U).accepted && group[1].Status().serving);
    group[0].Observe(Id("b"), confirmation, receipt);
    assert(group[0].Result(change, false) == "outcome_unknown");
    assert(group[0].Status().state.term == 3U);
}

void FailedPublicationFencesTheMember() {
    Quartet group;
    group.Expire(0U);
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
    group.Open(1U);
    assert(group.Send(0U, 1U).accepted && group.Send(0U, 1U).accepted);
    assert(group.Send(0U, 2U).accepted);
    const auto state = group[2].Status();
    assert(state.voted_for.empty() && state.state.term == state.last.term);
}

void UncertainMembershipEntryFencesTheLeader() {
    Quartet group;
    group.ElectA();
    const auto proposal = group[0].Propose(2U, false, "c");
    assert(proposal.refusal.empty());
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_REPLICATION_LOG_SYNC_FAIL_ONCE", "1");
        assert(Throws([&] { (void)group[0].SyncLog(); }));
    }
    assert(group[0].Result(proposal, false) == "outcome_unknown");
    assert(!group[0].Status().enabled && !group[0].Request(Id("b")));
    assert(group[0].Propose(2U, false, "b").refusal == "replication_fenced");
    group.Open(0U);
    assert(group[0].Status().committed.index == 2U && Voters(*group[0].Status().members) == 7U);
}

// D is the only survivor that holds the entry granting its voting rights.
void NewVoterLeadsMembersMissingItsAdmission() {
    Quartet group;
    group.ElectA();
    assert(group[0].Propose(2U, true, "d").refusal.empty());
    for (unsigned int i = 0U; i < 2U; ++i) assert(group.Send(0U, 1U).accepted && group.Send(0U, 3U).accepted);
    assert(Voters(*group[0].Status().members) == 15U && group[2].Status().last.index == 2U);
    // A is gone. The log of C still lists D as a learner.
    group.Expire(3U);
    assert(group.Send(3U, 2U).accepted);
    assert(group[3].Status().role == "candidate");
    assert(group.Send(3U, 1U).accepted);
    assert(group[3].Status().role == "leader");
    assert(group.Send(3U, 1U).accepted);
    assert(!group.Send(3U, 2U).accepted);
    assert(group.Send(3U, 2U).accepted);
    assert(group[3].Status().serving && group[3].Status().committed.index == 5U);
    group.CatchUp(3U, 2U);
    assert(Voters(*group[2].Status().members) == 15U);
}

void LearnerVotesBeforeReceivingItsAdmission() {
    Quartet group;
    group.ElectA();
    assert(group[0].Propose(2U, true, "d").refusal.empty());
    for (unsigned int i = 0U; i < 2U; ++i) assert(group.Send(0U, 1U).accepted && group.Send(0U, 2U).accepted);
    assert(Voters(*group[0].Status().members) == 15U && group[3].Status().role == "learner");
    // Three of the four voters remain. B needs D, whose log ends before the change.
    group.Expire(1U);
    assert(group.Send(1U, 2U).accepted);
    assert(group[1].Status().role == "candidate");
    assert(group.Send(1U, 3U).accepted);
    assert(group[1].Status().role == "leader" && group[3].Status().voted_for == "b");
    group.Open(3U);
    assert(group[3].Status().voted_for == "b" && group[3].Status().role == "learner");
    assert(group.Send(1U, 2U).accepted && !group[1].Status().serving);
    group.CatchUp(1U, 3U);
    assert(group[1].Status().serving && group[3].Status().role == "follower");
}

// A abandons a joint change held only by D. D then campaigns past the term of
// the group and must still return to the elected leader's log.
void AbandonedLearnerTermReachesTheLeader() {
    Quartet group;
    group.ElectA();
    assert(group[0].Propose(2U, true, "d").refusal.empty());
    assert(group.Send(0U, 3U).accepted);
    group.Expire(1U);
    assert(group.Send(1U, 2U).accepted && group.Send(1U, 2U).accepted);
    assert(group[1].Status().serving && group[1].Status().state.term == 3U);
    group.Expire(3U);
    group.Expire(3U);
    assert(group[3].Status().state.term == 4U);
    assert(!group.Send(1U, 3U).accepted);
    assert(group[1].Status().role == "follower" && group[1].Status().state.term == 4U);
    group.Expire(1U);
    assert(group.Send(1U, 2U).accepted && group.Send(1U, 2U).accepted);
    assert(group[1].Status().serving && group[1].Status().state.term == 5U);
    group.CatchUp(1U, 3U);
    assert(group[3].Status().role == "learner" && Incoming(*group[3].Status().members) == 0U);
}

// Only C holds the final entry of its own removal when the leader is lost.
void RemovedVoterFinishesItsRemoval() {
    Quartet group;
    group.ElectA();
    assert(group[0].Propose(2U, true, "d").refusal.empty());
    for (unsigned int i = 0U; i < 2U; ++i) assert(group.Send(0U, 1U).accepted && group.Send(0U, 2U).accepted);
    for (std::size_t i = 1U; i < 4U; ++i) group.CatchUp(0U, i);
    assert(group[0].Propose(2U, false, "c").refusal.empty());
    assert(group.Send(0U, 1U).accepted && group.Send(0U, 3U).accepted);
    assert(group.Send(0U, 2U).accepted);
    assert(group[2].Status().last.index == 6U && group[2].Status().committed.index == 5U);
    // B and D need C for a majority of the old four. C has the longer log.
    group.Expire(1U);
    assert(group.Send(1U, 3U).accepted && !group.Send(1U, 2U).accepted);
    assert(group[1].Status().role == "candidate");
    group.Expire(2U);
    assert(group[2].Status().role == "candidate" && group[2].Status().state.term == 4U);
    assert(group.Send(2U, 1U).accepted && group.Send(2U, 3U).accepted);
    assert(group[2].Status().role == "leader" && !group[2].Status().serving);
    for (const std::size_t voter : {1U, 3U}) {
        assert(!group.Send(2U, voter).accepted);
        assert(group.Send(2U, voter).accepted);
    }
    assert(group[2].Status().role == "removed" && group[2].Status().committed.index == 7U);
    group.Expire(2U);
    assert(group[2].Status().role == "removed" && group[2].Status().state.term == 4U);
    group.Expire(1U);
    assert(group.Send(1U, 3U).accepted && group.Send(1U, 3U).accepted);
    assert(group[1].Status().serving && Voters(*group[1].Status().members) == 11U);
}

void PeerReconnectsPastADeadSession() {
    Quartet group;
    const auto& receiver = group.Group(0U);
    const auto& membership = receiver.membership;
    const auto own = group[1].Self();
    const auto admit = [&](const MemberRecord& sender, std::shared_ptr<const MemberRecord>& ticket) {
        return receiver.AdmitPeer(StoreIdHex(membership.group), StoreIdHex(sender.identity),
            ReplicationDigestHex(membership.genesis), EncodeMemberRecord(sender), ticket);
    };
    using Admission = ReplicationGroup::Admission;
    std::shared_ptr<const MemberRecord> partitioned;
    std::shared_ptr<const MemberRecord> healed;
    // The group dials the endpoint in its log, not the one a member claims.
    auto moved = own;
    moved.endpoint = "chunks://elsewhere.example:4242/";
    assert(admit(moved, partitioned) == Admission::kMismatch && !partitioned);
    // Only a request to join has no admitted index.
    auto joining = own;
    joining.admitted = 0U;
    assert(admit(joining, partitioned) == Admission::kMismatch);
    assert(admit(own, partitioned) == Admission::kAccepted && *partitioned == own);
    assert(admit(own, healed) == Admission::kAccepted);
    assert(admit(own, healed) == Admission::kDuplicate);

    group.ElectA();
    assert(group[0].Propose(2U, false, "b").refusal.empty());
    for (unsigned int i = 0U; i < 2U; ++i) assert(group.Send(0U, 1U).accepted && group.Send(0U, 2U).accepted);
    // Until the final entry commits, B can hold the only log that can win.
    assert(Voters(*group[0].Status().members) == 5U);
    std::shared_ptr<const MemberRecord> late;
    assert(admit(own, late) == Admission::kRemoved && !late);
}

// C misses entries that the log of A no longer has.
ElectionDirectory OfferDirectory(const Cluster& group) {
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    const auto wanted = group[2].WantedDirectory().value();
    assert(wanted.leader == Id("a") && wanted.term == group[0].Status().state.term);
    return wanted;
}

// A leader whose log starts later offers its directory with the members there. An
// offer that can be no later state of the group changes nothing.
void OnlyAnOfferOfTheGroupIsTaken() {
    Quartet group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Expire(0U);
    for (unsigned int i = 0U; i < 3U; ++i) assert(group.Send(0U, 1U).accepted);
    assert(group.Send(0U, 3U).accepted);
    assert(group[0].Propose(2U, true, "d").refusal.empty());
    for (unsigned int i = 0U; i < 3U; ++i) assert(group.Send(0U, 1U).accepted && group.Send(0U, 3U).accepted);
    assert(Voters(*group[0].Status().members) == 15U && group[1].Status().members->index == 4U);
    group.Drain(0U);
    group.Writes(0U).MakeAppliedDurable();
    const auto base = group[0].Request(Id("c")).value();
    assert(base.snapshot && base.entries.empty() && base.previous.index == 4U && base.commit == 4U);
    const auto record = DecodeMembersEntry({base.previous, *base.snapshot});
    assert(Voters(record.members) == 15U && record.members.index == 4U);
    const auto statement = ReplicationRpcStatement(group[0].instance, base);
    assert(statement.line.ends_with(" 4 SNAPSHOT $1") && statement.parameter == base.snapshot);

    const auto wants = [&](std::size_t member, const ElectionRequest& request) {
        assert(!group[member].Receive(Id("a"), group[0].instance, request).accepted);
        return group[member].WantedDirectory().has_value();
    };
    auto uncommitted = base;
    uncommitted.commit = 3U;
    assert(!wants(2U, uncommitted));
    // The members do not name C.
    auto stranger = record;
    std::erase_if(stranger.members.members, [](const MemberRecord& member) { return member.name == "c"; });
    auto foreign = base;
    foreign.snapshot = EncodeMembersEntry(stranger);
    assert(!wants(2U, foreign));
    // B has committed later members than these.
    auto founding = record;
    founding.members = *group[2].Status().members;
    assert(founding.members.index < record.members.index);
    auto older = base;
    older.previous.index = older.commit = 100U;
    older.snapshot = EncodeMembersEntry(founding);
    assert(!wants(1U, older));
    assert(wants(2U, base) && group[2].WantedDirectory()->position == base.previous);
    assert(group[2].Status().enabled && group[2].Status().committed.index == 1U);
}

// What a test changes in the replies of the leader and in the snapshot.
struct Damage {
    std::function<void(std::string_view, ChunkReplyMap&)> reply{};
    std::function<void(ReceivedSnapshot&)> snapshot{};
};

// A damaged reply or snapshot ends the transfer. C keeps its cut, and the next
// attempt continues from the pieces that arrived.
void DamagedDirectoryIsRefused() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 91"));
    group.CatchUp(0U, 1U);
    const auto wanted = OfferDirectory(group);
    const auto root = group.Path(2U);
    const auto catalog = ReadCatalogRevision(root);
    const auto users = ReadUsersFileImage(root);
    PeerSession peer(group, 0U);
    (void)group.Writes(0U).RequestCopy(wanted.term, wanted.position.index);
    group.Writes(0U).MakeCopy();
    const auto unknown = peer.Query("REPLICATION FETCH TREE '" + std::string(64U, '0') + "'");
    assert(unknown.at("state").text == "no_tree" && !unknown.contains("data"));
    const auto served = group.Writes(0U).CurrentCopy()->records.tree;
    const auto fetch = "REPLICATION FETCH TREE '" + ReplicationDigestHex(served.digest) + "'";
    assert(peer.Query(fetch).at("data").text.size() == served.record_bytes);
    for (const auto* outside : {" OFFSET 99999999", " FILE 99999999", " FILE 0 OFFSET 99999999"})
        assert(peer.engine.Execute(peer.session, fetch + outside + "\r\n").find("INVALID_ARGUMENT") != std::string::npos);
    SessionState stranger;
    (void)peer.engine.Execute(stranger, "HELLO 3\r\n");
    assert(peer.engine.Execute(stranger, fetch + "\r\n").find("peer_required") != std::string::npos);

    const auto take = [&](const Damage& damage) {
        const ReplicationQuery query = [&](std::string_view statement) {
            auto reply = peer.Query(statement);
            if (damage.reply) damage.reply(statement, reply);
            return reply;
        };
        auto observed = wanted.position.index;
        auto snapshot = ReceiveReplicationSnapshot(group.Group(2U).membership, query, wanted.term, observed);
        if (damage.snapshot) damage.snapshot(snapshot);
        group.catalogs[2]->InstallElectionDirectory(wanted, snapshot,
            [&](const ReplicationTree& tree, const TableNamespace& names) { StageTreeFromPeer(root, query, tree, names); });
    };
    const auto in_state = [](std::string_view state, auto change) {
        return Damage{.reply = [state, change](std::string_view statement, ChunkReplyMap& reply) {
            if (reply.at("state").text == state) change(statement, reply);
        }, .snapshot = {}};
    };
    const auto in_snapshot = [](std::function<void(ReceivedSnapshot&)> change) {
        return Damage{.reply = {}, .snapshot = std::move(change)};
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
        {in_snapshot([](ReceivedSnapshot& snapshot) { snapshot.catalog.back() ^= 1U; }), "differs from its election record"},
        {in_snapshot([](ReceivedSnapshot& snapshot) { snapshot.boundary.entry.payload = {42U}; }), "superseded"},
        {in_snapshot([](ReceivedSnapshot& snapshot) { snapshot.tables.begin()->second = NewStoreId(); }), "table epoch"},
    };
    for (const auto& [damage, detail] : cases) {
        std::string refusal;
        try {
            take(damage);
        } catch (const std::exception& error) {
            refusal = error.what();
        }
        ExpectPart(refusal, detail);
        assert(!group.Group(2U).RecoveryRequired());
        assert(!std::filesystem::exists(root / kReplicationInstallName));
        assert(group[2].Status().enabled && group[2].Status().committed.index == 1U);
        assert(ReadCatalogRevision(root) == catalog && ReadUsersFileImage(root) == users);
        Session member(group.catalogs[2]);
        Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    }
    take({});
    assert(group[2].Status().committed == group.Writes(0U).CurrentCopy()->position);
    Session member(group.catalogs[2]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(91U));
}

// The old tables are parked and the new ones are not yet in place. That state
// must stay private, although each name exists before and after the change.
void ReadersWaitWhileADirectoryIsReplaced() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 91"));
    group.CatchUp(0U, 1U);
    (void)OfferDirectory(group);
    const auto root = group.Path(2U);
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
    std::thread receiver([&] { TakeDirectory(group, 0U); });
    step.arrive_and_wait();
    // The statement gate still belongs to the installation.
    assert(!group.Group(2U).publication.try_lock_shared());
    std::string seen;
    std::thread reader([&] {
        Session member(group.catalogs[2]);
        seen = member.Run("GET BLOCK 0 0 FROM t");
    });
    step.arrive_and_wait();
    receiver.join();
    reader.join();
    assert(paused);
    Expect(seen, Row(91U));
}

}  // namespace

int main() {
    SplitVote();
    VoteSurvivesRestart();
    MinorityAndHeal();
    MembershipAndRestart();
    PeersFollowTheLog();
    RestartDuringJointChange();
    StaleConfirmationCannotFinishWrite();
    FailedPublicationFencesTheMember();
    UncertainMembershipEntryFencesTheLeader();
    NewVoterLeadsMembersMissingItsAdmission();
    LearnerVotesBeforeReceivingItsAdmission();
    AbandonedLearnerTermReachesTheLeader();
    RemovedVoterFinishesItsRemoval();
    PeerReconnectsPastADeadSession();
    OnlyAnOfferOfTheGroupIsTaken();
    DamagedDirectoryIsRefused();
    ReadersWaitWhileADirectoryIsReplaced();
}
