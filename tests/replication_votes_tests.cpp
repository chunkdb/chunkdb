// Who has a vote in a replication group: learners that catch up, a lost voter and its
// replacement, members that leave, and what the leader refuses. Each change is also
// stopped at every step, with a new leader and with a restart of the old one.

#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "crypto.hpp"
#include "feature_flags.hpp"
#include "replication_election.hpp"
#include "replication_joined_group.hpp"
#include "replication_members.hpp"
#include "replication_write_entry.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using Change = MembershipChange::Kind;

constexpr auto kBeat = kReplicationHeartbeat;
// As in replication_election.cpp: when a silent member counts as away and a steady
// learner gets its vote, and how long one learner waits for another.
constexpr auto kSilence = 10 * kBeat;
constexpr auto kPairing = 150 * kBeat;
// How long a leader that loses its vote waits for another leader. No thread of these
// servers hands over, so it steps down after that.
constexpr auto kLeaving = 5 * kSilence;
// Time for a vote whose wait is over: the trial, the joint entry and the final one.
constexpr auto kSoon = kSilence + 10 * kBeat;

constexpr std::string_view kOk = "+OK\r\n";

void Refuses(JoinedGroup& group, const std::string& change, std::string_view reason) {
    const auto before = group.Status().last;
    ExpectPart(group.Alter(change), "ERR INVALID_ARGUMENT reason=" + std::string(reason) + " ");
    assert(group.Status().last == before);
}

// A group of "a", "b" and so on, all with a vote.
void Form(JoinedGroup& group, std::size_t voters) {
    const JoinedGroup::Labels labels{"b", "c", "d", "e"};
    for (std::size_t i = 0U; i + 1U < voters; ++i) group.Bring(labels.at(i));
    group.Pass(kSoon);
    assert(group.Voters().size() == voters && group.Learners().empty());
}

MembershipProposal Propose(const JoinedGroup& group, Change kind, const std::string& member,
    const std::string& successor = {}) {
    MembershipChange change;
    change.kind = kind;
    change.member = member;
    if (!successor.empty()) change.successor = successor;
    auto& election = group[group.Leader()].Election();
    return election.Propose(election.Status().state.term, change);
}

// All servers that start together become voters in one change, except for one that
// asked for no vote.
void ServersThatStartTogetherVoteTogether() {
    JoinedGroup group;
    group.Bring("b");
    group.Bring("c");
    group.Bring("d", "d", true);
    const auto end = group.Status().last.index;
    group.Pass(kSilence);
    assert(group.Voters() == "a" && group.Status().last.index == end);
    group.Pass(kSoon);
    // One joint entry and one final entry.
    assert(group.Voters() == "abc" && group.Status().members->index == end + 2U);
    assert(group.Tolerated() == 1U);
    group.Pass(2 * kPairing);
    assert(group.Voters() == "abc" && group.Learners() == "d" && group.Status().members->index == end + 2U);
    const auto show = group.Run("SHOW REPLICATION GROUP");
    ExpectPart(show, "$18\r\nfailures_tolerated\r\n:1\r\n");
    ExpectPart(show, "$7\r\njoining\r\n*0\r\n");
    ExpectPart(show, "$8\r\nlearners\r\n*1\r\n%4\r\n$9\r\nmember_id\r\n$1\r\nd\r\n");
    // Only a statement gives that one a vote, and it does not wait.
    Expect(group.Alter("ADD MEMBER 'd'"), kOk);
    assert(group.Voters() == "abcd" && group.Tolerated() == 1U);
}

// Two voters tolerate no more than one, and four no more than three.
void AnEvenNumberWaitsForASecondLearner() {
    JoinedGroup group;
    group.Bring("b");
    group.Pass(kPairing - 5 * kBeat);
    assert(group.Voters() == "a");
    // A second one never came, and a group can be meant to have two members.
    group.Pass(20 * kBeat);
    assert(group.Voters() == "ab" && group.Tolerated() == 0U);
    group.Bring("c");
    group.Pass(kSoon);
    assert(group.Voters() == "abc" && group.Tolerated() == 1U);

    // While C is away the vote of D would only make the group depend on D too.
    group.Bring("d");
    group.Cut("c");
    group.Pass(2 * kPairing);
    assert(group.Voters() == "abc" && group.Learners() == "d" && group.Tolerated() == 0U);
    // From here on no vote ever costs a tolerated failure, also not for a moment.
    group.Heal("c");
    std::uint64_t tolerated = 0U;
    const auto watch = [&] {
        const auto next = group.Tolerated();
        assert(next >= tolerated);
        tolerated = next;
    };
    group.Pass(kSoon, watch);
    assert(group.Voters() == "abcd" && tolerated == 1U);
    group.Bring("e");
    group.Pass(kSoon, watch);
    assert(group.Voters() == "abcde" && tolerated == 2U);
}

void AThirdLearnerDoesNotHoldUpTwo() {
    JoinedGroup group;
    for (const auto* label : {"b", "c", "d"}) group.Bring(label);
    group.Pass(kSoon);
    assert(group.Voters() == "abc" && group.Learners() == "d");
    group.Pass(kPairing);
    assert(group.Voters() == "abcd");
}

// C comes and goes. It gets no vote, does not hold up B for good, and as a voter that
// comes and goes it changes nothing any more.
void AnUnsteadyServerGetsNoVote() {
    JoinedGroup group;
    group.Bring("b");
    group.Bring("c");
    const auto flap = [&](unsigned int times) {
        for (unsigned int i = 0U; i < times; ++i) {
            group.Pass(5 * kBeat);
            group.Cut("c");
            group.Pass(2 * kBeat);
            group.Heal("c");
        }
    };
    flap(16U);
    assert(group.Voters() == "a");
    flap(8U);
    assert(group.Voters() == "ab");
    group.Pass(kSoon);
    assert(group.Voters() == "abc");
    const auto settled = group.Status().members->index;
    flap(8U);
    group.Pass(kPairing);
    assert(group.Voters() == "abc" && group.Status().members->index == settled && group.Tolerated() == 1U);
}

// D has waited long enough, but C comes and goes. A good moment of C is not enough for
// an even number of voters.
void AFlappingVoterHoldsUpAnEvenNumber() {
    JoinedGroup group;
    Form(group, 3U);
    group.Bring("d");
    const auto settled = group.Status().members->index;
    for (unsigned int i = 0U; i < 30U; ++i) {
        group.Pass(5 * kBeat);
        assert(group.Tolerated() == 1U);
        group.Cut("c");
        group.Pass(2 * kBeat);
        group.Heal("c");
    }
    assert(group.Voters() == "abc" && group.Learners() == "d" && group.Status().members->index == settled);
    group.Pass(kSoon);
    assert(group.Voters() == "abcd" && group.Tolerated() == 1U);
}

// A new disk takes over the vote of the lost one, after a statement.
void AServerWithANewDiskTakesTheVote() {
    JoinedGroup group;
    Form(group, 3U);
    group.Write();
    const auto lost = group["c"].Identity();
    group.Lose("c");
    Refuses(group, "REPLACE MEMBER 'c'", "member_alive");
    Refuses(group, "REPLACE MEMBER 'a'", "member_alive");
    Refuses(group, "REPLACE MEMBER 'z'", "unknown_member");
    group.Pass(kSilence + kBeat);
    Refuses(group, "REPLACE MEMBER 'c'", "no_replacement");
    // Two servers want the place. The one that gives up is forgotten.
    assert(group.Ask("y", "c").reason == "name_in_use");
    group.Pass(30 * kBeat);
    assert(group.Ask("x", "c").reason == "name_in_use");
    ExpectPart(group.Run("SHOW REPLICATION GROUP"), "$7\r\njoining\r\n*2\r\n");
    Refuses(group, "REPLACE MEMBER 'c'", "ambiguous_replacement");
    group.Pass(25 * kBeat);
    Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);

    // The old vote stays until the new member has the data, so the majority is two
    // of three all the time.
    assert(group.Voters() == "abc" && group.Status().joining.empty() && group.Tolerated() == 0U);
    ExpectPart(group.Run("SHOW REPLICATION GROUP"), "$8\r\nreplaces\r\n$32\r\n" + StoreIdHex(lost) + "\r\n");
    Refuses(group, "REPLACE MEMBER 'c'", "membership_pending");
    group.Write();
    group.Bring("x", "c");
    assert(group.Voters() == "abc" && group.Learners() == "x");
    group.Pass(kSoon);
    const auto status = group.Status();
    assert(group.Voters() == "abx" && status.members->members.size() == 3U && group.Tolerated() == 1U);
    assert(status.members->Find(lost) == nullptr);
    group.Write();
    group.Pass(2 * kBeat);
    group.ExpectData("x");
    // Its vote counts: B is gone, and the group goes on.
    group.Lose("b");
    group.Write();
}

// The replacement loses its disk too, before it had a copy.
void AReplacementIsReplaced() {
    JoinedGroup group;
    Form(group, 3U);
    group.Lose("c");
    group.Pass(kSilence + kBeat);
    (void)group.Ask("x", "c");
    Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
    std::filesystem::remove_all(group.Root("x"));
    group.Pass(kSilence + kBeat);
    // The member ID belongs to a voter, so the next disk waits for a statement too.
    Refuses(group, "REPLACE MEMBER 'c'", "no_replacement");
    assert(group.Ask("y", "c").reason == "name_in_use");
    Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
    assert(group.Status().members->members.size() == 4U);
    group.Bring("y", "c");
    group.Pass(kSoon);
    assert(group.Voters() == "aby" && group.Learners().empty() && group.Tolerated() == 1U);
}

// The successor has its own member ID and copied the data before the statement.
void AMemberTakesTheVoteOfAnother() {
    JoinedGroup group;
    Form(group, 3U);
    group.Bring("d", "d", true);
    group.Bring("e", "e", true);
    group.Write();
    Refuses(group, "REPLACE MEMBER 'a' WITH 'd'", "leader_removal");
    Refuses(group, "REPLACE MEMBER 'b' WITH 'c'", "invalid_membership");
    Refuses(group, "REPLACE MEMBER 'd' WITH 'e'", "invalid_membership");
    Refuses(group, "REPLACE MEMBER 'b' WITH 'z'", "unknown_member");
    Refuses(group, "REPLACE MEMBER 'z' WITH 'd'", "unknown_member");
    group.Cut("d");
    Refuses(group, "REPLACE MEMBER 'c' WITH 'd'", "learner_behind");
    group.Heal("d");
    group.Pass(kBeat);
    group.Kill("c");
    const auto before = group.Status().last.index;
    Expect(group.Alter("REPLACE MEMBER 'c' WITH 'd'"), kOk);
    assert(group.Voters() == "abd" && group.Learners() == "e" && group.Tolerated() == 1U);
    assert(group.Status().members->index == before + 2U);
    group.Write();
    group.Pass(2 * kBeat);
    group.ExpectData("d");

    // C comes back with a log that still gives it a vote. The others tell it, and it
    // starts no election.
    group.Start("c");
    group.Pass(2 * kBeat);
    assert(group["c"].Status().role == "removed" && group.Voters("c") == "abc");
    const auto term = group.Status().state.term;
    group.Pass(2 * kSilence);
    group["c"].Election().Tick();
    group.Pass(kSilence);
    assert(group["c"].Status().role == "removed" && group.Status().state.term == term && group.Voters() == "abd");

    // The old member can also be there, as when its server is to be retired.
    Expect(group.Alter("REPLACE MEMBER 'b' WITH 'e'"), kOk);
    group.Pass(2 * kBeat);
    assert(group.Voters() == "ade" && group["b"].Status().role == "removed" && group.Tolerated() == 1U);
    group.Write();
    group.Pass(2 * kBeat);
    group.ExpectData("e");
}

// A statement can name the configuration that it was decided for. A repeat after an
// unknown outcome then changes nothing twice.
void AChangeCanNameItsConfiguration() {
    JoinedGroup group;
    Form(group, 3U);
    group.Bring("d", "d", true);
    const auto at = [&](std::uint64_t index) { return " AT CONFIGURATION " + std::to_string(index); };
    const auto seen = [&] { return group.Status().members->index; };
    for (const std::string change : {"ADD MEMBER 'd'", "REMOVE MEMBER 'c'", "REMOVE MEMBER 'd'", "REPLACE MEMBER 'c'",
             "REPLACE MEMBER 'c' WITH 'd'"}) {
        Refuses(group, change + at(seen() + 1U), "configuration_changed");
        Refuses(group, change + at(seen() - 1U), "configuration_changed");
    }
    const auto first = seen();
    Expect(group.Alter("REPLACE MEMBER 'c' WITH 'd'" + at(first)), kOk);
    Refuses(group, "REPLACE MEMBER 'c' WITH 'd'" + at(first), "configuration_changed");
    // Writes and elections do not count.
    const auto second = seen();
    group.Write();
    group.Pass(2 * kBeat);
    group.Elect("b");
    assert(seen() == second);
    Expect(group.Alter("REMOVE MEMBER 'd'" + at(second)), kOk);
    assert(group.Voters() == "ab");
}

void LearnersCanLeave() {
    JoinedGroup group;
    Form(group, 3U);
    group.Bring("d", "d", true);
    Expect(group.Alter("REMOVE MEMBER 'd'"), kOk);
    assert(group.Status().members->members.size() == 3U);
    group.Pass(2 * kBeat);
    assert(group["d"].Status().role == "removed");
    Refuses(group, "REMOVE MEMBER 'd'", "unknown_member");

    // C is back before its replacement could take the vote. The first statement ends
    // the replacement, and C keeps its vote.
    group.Kill("c");
    group.Pass(kSilence + kBeat);
    (void)group.Ask("x", "c");
    Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
    group.Bring("x", "c");
    group.Start("c");
    group.Pass(2 * kBeat);
    assert(group.Voters() == "abc" && group.Learners() == "x" && group.Tolerated() == 1U);
    Expect(group.Alter("REMOVE MEMBER 'c'"), kOk);
    group.Pass(2 * kPairing);
    assert(group.Voters() == "abc" && group.Learners().empty() && group["x"].Status().role == "removed");
}

// An administrator takes a server out before it has heard of its admission. It has
// nothing of the group and never voted, so its next request is a new one.
void AnUnheardAdmissionBeginsAnew() {
    JoinedGroup group;
    assert(group.Ask("e", "e").reason == "admission_pending");
    group.Turn();
    const auto first = *group.Status().members;
    assert(first.members.size() == 2U);
    Expect(group.Alter("REMOVE MEMBER 'e'"), kOk);
    assert(group.Status().members->members.size() == 1U);
    assert(group.Ask("e", "e").reason == "admission_pending");
    group.Bring("e");
    const auto second = *group.Status().members;
    assert(second.members.size() == 2U && group.Learners() == "e");
    const auto* const member = second.Find(group["e"].Identity());
    assert(first.Find(group["e"].Identity()) != nullptr && member->admitted > first.index);
    // From then on the admitted index says that the group took it out.
    const auto self = group["e"].Election().Self();
    Expect(group.Alter("REMOVE MEMBER 'e'"), kOk);
    assert(group["a"].Election().Introduce(self) == ReplicationElection::Introduction::kRemoved);
}

// A change that would leave no majority of voters that follow is refused.
void TheQuorumIsKept() {
    JoinedGroup group;
    Form(group, 3U);
    // B is connected, but has confirmed nothing since then.
    group["a"].Election().SetPeerInstance(group["b"].Identity(), "another run",
        {kReplicationEntryVersion, kKnownFeatures.incompat});
    const auto status = group.Status();
    assert(status.peers.front().connected && status.peers.front().matched == 0U && status.failures_tolerated == 0U);
    assert(Propose(group, Change::kRemove, "c").refusal == "would_lose_quorum");
    group.Pass(2 * kBeat);
    assert(group.Tolerated() == 1U);
    group.Bring("d", "d", true);
    group.Cut("b");
    group.Pass(kBeat);
    Refuses(group, "REMOVE MEMBER 'c'", "would_lose_quorum");
    // D takes the place of the healthy one, so the majority stays.
    Expect(group.Alter("REPLACE MEMBER 'c' WITH 'd'"), kOk);
    Refuses(group, "REMOVE MEMBER 'd'", "would_lose_quorum");
    Refuses(group, "REMOVE MEMBER 'a'", "leader_removal");
    Expect(group.Alter("REMOVE MEMBER 'b'"), kOk);
    assert(group.Voters() == "ad");
    Expect(group.Alter("REMOVE MEMBER 'd'"), kOk);
    Refuses(group, "REMOVE MEMBER 'a'", "invalid_membership");
    group.Write();
}

void OneChangeAtATime() {
    JoinedGroup group;
    Form(group, 3U);
    group.Bring("d", "d", true);
    group.Bring("e");
    const auto change = Propose(group, Change::kAdd, "d");
    assert(change.refusal.empty());
    const auto last = group.Status().last;
    assert(Propose(group, Change::kRemove, "c").refusal == "membership_pending");
    assert(Propose(group, Change::kReplace, "c", "e").refusal == "membership_pending");
    assert(group.Ask("x", "x").reason == "admission_pending");
    assert(group.Status().last == last && group["a"].Election().Result(change, false) == "pending");
    // The vote of E waits for its turn too.
    group.Pass(kSoon);
    assert(group["a"].Election().Result(change, false).empty());
    assert(group.Voters() == "abcde" && group.Learners().empty());
}

// The lost member returns during the copy of its replacement and even leads. It is
// a voter until the replacement has caught up, and then it leaves.
void TheReplacedMemberLeads() {
    JoinedGroup group;
    Form(group, 3U);
    group.Kill("c");
    group.Pass(kSilence + kBeat);
    group.Write();
    (void)group.Ask("x", "c");
    Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
    group.Start("c");
    group.Pass(2 * kBeat);
    group.Elect("c");
    group.Write();
    group.Bring("x", "c");
    assert(group.Leader() == "c" && group.Voters() == "abc" && group.Learners() == "x");
    group.Pass(kSoon);
    assert(group.Leader() == "c" && group.Voters() == "abc");
    group.Pass(kLeaving);
    assert(group["c"].Status().role == "removed" && group.Voters("c") == "abx");
    group.Elect("a");
    group.Pass(2 * kBeat);
    assert(group.Voters() == "abx" && group.Tolerated() == 1U);
    group.Write();
    group.Pass(2 * kBeat);
    for (const auto* label : {"a", "b", "x"}) group.ExpectData(label);
}

// The group has room for 64 members, and a replacement needs a place too, because the
// lost member keeps its own until the end.
void AFullGroupAdmitsNobody() {
    using Answer = ElectionJoin::State;
    JoinedGroup group;
    Form(group, 3U);
    const MemberVersions versions{kReplicationEntryVersion, kKnownFeatures.incompat};
    const auto join = [&](const std::string& name) {
        MemberRecord request;
        request.identity = NewStoreId();
        request.name = name;
        request.endpoint = JoinedGroup::Endpoint(name);
        return group["a"].Election().Join(request, false, versions, versions);
    };
    for (std::size_t i = 4U; i <= kMaxGroupMembers; ++i) {
        const auto answer = join("m" + std::to_string(i));
        assert(answer.state == Answer::kPending);
        group.Turn();
    }
    assert(group.Status().members->members.size() == kMaxGroupMembers);
    const auto late = join("late");
    assert(late.state == Answer::kRefused && late.refusal == "group_full");
    group.Lose("c");
    group.Pass(kSilence + kBeat);
    const auto waiting = join("c");
    assert(waiting.state == Answer::kWaiting);
    Refuses(group, "REPLACE MEMBER 'c'", "group_full");
    Expect(group.Alter("REMOVE MEMBER 'm4'"), kOk);
    Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
    assert(group.Status().members->members.size() == kMaxGroupMembers);
}

// Where a joint change of a leader stops.
enum class Step {
    // The joint entry is in memory only, then on the leader alone, then on the others
    // while the leader does not know that.
    kStaged,
    kSynced,
    kStored,
    // The leader has committed it and has the final entry in memory, then on its own
    // disk, and then the others have it.
    kJoint,
    kFinalSynced,
    kFinalStored,
    // Only the leader knows that the change is complete.
    kDone
};
constexpr Step kSteps[]{Step::kStaged, Step::kSynced, Step::kStored, Step::kJoint, Step::kFinalSynced,
    Step::kFinalStored, Step::kDone};

// The leader has staged the joint entry.
void Reach(const JoinedGroup& group, const std::string& leader, Step step, const JoinedGroup::Labels& others) {
    const auto start = group[leader].Status();
    assert(!start.members->joint() && start.committed.index < start.last.index);
    const auto joint = start.last.index;
    if (step == Step::kStaged) return;
    group.Sync(leader);
    if (step == Step::kSynced) return;
    // Up to the commit, so that nobody else knows of it.
    const auto send = [&](std::uint64_t index, bool answered) {
        for (const auto& label : others)
            if (group[leader].Status().committed.index < index) (void)group.Deliver(leader, label, answered);
    };
    send(joint, step != Step::kStored);
    auto status = group[leader].Status();
    if (step == Step::kStored) {
        assert(status.last.index == joint && !status.members->joint());
        return;
    }
    assert(status.committed.index == joint && status.members->joint() && status.last.index == joint + 1U);
    if (step == Step::kJoint) return;
    group.Sync(leader);
    if (step != Step::kFinalSynced) send(joint + 1U, step == Step::kDone);
    status = group[leader].Status();
    assert(status.last.index == joint + 1U && status.members->joint() == (step != Step::kDone));
    assert(status.committed.index == (step == Step::kDone ? joint + 1U : joint));
}

// The next leader has finished the change or never had it.
void ExpectNoChange(const JoinedGroup& group) {
    const auto status = group.Status();
    assert(!status.members->joint() && status.committed == status.last);
}

// A dies at the step. Then either B leads and A comes back later, or A restarts and
// leads again.
void FailOver(JoinedGroup& group, bool restart) {
    group.Kill("a");
    if (restart) {
        group.Start("a");
        group.Elect("a");
    } else {
        group.Elect("b");
    }
    group.Pass(2 * kBeat);
    ExpectNoChange(group);
}

void ExpectSettled(JoinedGroup& group, const JoinedGroup::Labels& voters) {
    if (!group.Runs("a")) group.Start("a");
    group.Write();
    group.Pass(5 * kBeat);
    const auto members = *group.Status().members;
    assert(members.members.size() == voters.size() && group.Tolerated() == (voters.size() - 1U) / 2U);
    for (const auto& label : voters) {
        assert(*group[label].Status().members == members && members.Find(group[label].Identity())->voter);
        group.ExpectData(label);
    }
}

// Saves a group of A, B and C with the learner D, and returns how much it has.
std::uint64_t SaveWithLearner(const std::filesystem::path& saved) {
    JoinedGroup group;
    Form(group, 3U);
    group.Bring("d", "d", true);
    group.Write();
    group.Pass(2 * kBeat);
    const auto written = group.written();
    group.Save(saved);
    return written;
}

// D takes the vote of C while the leader fails at each step.
void AReplacementSurvivesEveryStep() {
    const test::ScopedTempDir saved{"chunkdb-votes"};
    const auto written = SaveWithLearner(saved.path());
    for (const bool restart : {false, true}) {
        for (const auto step : kSteps) {
            JoinedGroup group(saved.path(), {"a", "b", "c", "d"}, written);
            group.Write();
            const auto change = Propose(group, Change::kReplace, "c", "d");
            assert(change.refusal.empty());
            Reach(group, "a", step, {"b", "d"});
            FailOver(group, restart);
            // An entry that only the lost leader had is gone, unless it leads again.
            const bool kept = step != Step::kStaged && (restart || step != Step::kSynced);
            assert(group.Voters() == (kept ? "abd" : "abc"));
            assert(group[group.Leader()].Election().Result(change, false) == "outcome_unknown");
            if (!kept) Expect(group.Alter("REPLACE MEMBER 'c' WITH 'd'"), kOk);
            assert(group.Voters() == "abd");
            ExpectSettled(group, {"a", "b", "d"});
            assert(group["c"].Status().role == "removed");
        }
    }
}

// All servers die at once while D takes the vote of C, and then start again. B leads,
// which has less than A at some steps, so A gives up what only it had.
void AReplacementSurvivesTheEndOfAllServers() {
    const test::ScopedTempDir saved{"chunkdb-votes"};
    const auto written = SaveWithLearner(saved.path());
    const JoinedGroup::Labels all{"a", "b", "c", "d"};
    for (const auto step : kSteps) {
        JoinedGroup group(saved.path(), all, written);
        group.Write();
        const auto change = Propose(group, Change::kReplace, "c", "d");
        assert(change.refusal.empty());
        Reach(group, "a", step, {"b", "d"});
        for (const auto& label : all) group.Kill(label);
        for (const auto& label : all) group.Start(label);
        group.Elect("b");
        group.Pass(2 * kBeat);
        ExpectNoChange(group);
        const bool kept = step != Step::kStaged && step != Step::kSynced;
        assert(group.Voters() == (kept ? "abd" : "abc"));
        if (!kept) Expect(group.Alter("REPLACE MEMBER 'c' WITH 'd'"), kOk);
        ExpectSettled(group, {"a", "b", "d"});
        assert(group["c"].Status().role == "removed");
    }
}

// The change starts over after a leader that never had it, and then ends.
void ExpectLostAndRepeated(JoinedGroup& group, const JoinedGroup::Labels& holders) {
    ExpectNoChange(group);
    const auto end = group.Status().last;
    assert(group.Voters() == "abc" && group.Learners() == "d");
    for (const auto& label : holders) {
        const auto status = group[label].Status();
        assert(status.last == end && group.Voters(label) == "abc");
    }
    Expect(group.Alter("REPLACE MEMBER 'c' WITH 'd'"), kOk);
    ExpectSettled(group, {"a", "b", "d"});
    assert(group["c"].Status().role == "removed");
}

// The entry goes out before the leader has it on its disk. So after a crash only the
// member that leaves, or only the one that comes, can have the joint entry. The others
// elect a leader without it, and that member goes back to the old voters.
void AMinorityLosesTheJointEntry() {
    const test::ScopedTempDir saved{"chunkdb-votes"};
    const auto written = SaveWithLearner(saved.path());
    for (const std::string holder : {"c", "d"}) {
        JoinedGroup group(saved.path(), {"a", "b", "c", "d"}, written);
        group.Write();
        const auto before = group.Status().last.index;
        assert(Propose(group, Change::kReplace, "c", "d").refusal.empty());
        const bool stored = group.Deliver("a", holder);
        assert(stored && group[holder].Status().last.index == before + 1U);
        group.Kill("a");
        group.Start("a");
        assert(group["a"].Status().last.index == before && group["b"].Status().last.index == before);
        group.Elect("b");
        group.Pass(3 * kBeat);
        ExpectLostAndRepeated(group, {"a", holder});
    }
}

// A partition leaves the leader and D with the joint entry. They are a majority of the
// next voters and not of the present ones, so nothing commits there. B and C go on
// without it, and the old leader gives it up when it hears of them.
void AnOldLeaderGivesUpItsChange() {
    const test::ScopedTempDir saved{"chunkdb-votes"};
    const auto written = SaveWithLearner(saved.path());
    JoinedGroup group(saved.path(), {"a", "b", "c", "d"}, written);
    group.Write();
    const auto before = group.Status().last.index;
    const auto change = Propose(group, Change::kReplace, "c", "d");
    assert(change.refusal.empty());
    group.Sync("a");
    const bool stored = group.Deliver("a", "d");
    assert(stored);
    group.Cut("a");
    group.Cut("d");
    group.Elect("b");
    group.Write();
    assert(group.Leader() == "b");
    for (const auto* label : {"a", "d"}) {
        const auto status = group[label].Status();
        assert(status.last.index == before + 1U && status.committed.index <= before);
    }
    assert(group["a"].Status().role == "leader");
    group.Heal("a");
    group.Heal("d");
    group.Pass(3 * kBeat);
    assert(group["a"].Status().role == "follower");
    assert(group["a"].Election().Result(change, false) == "outcome_unknown");
    ExpectLostAndRepeated(group, {"a", "d"});
}

// C came back before its replacement X had the data, and leads. It is lost for good
// after the joint entry of its own removal has committed. A finishes the change.
void ALeavingLeaderDies() {
    const test::ScopedTempDir saved{"chunkdb-votes"};
    std::uint64_t written = 0U;
    {
        JoinedGroup group;
        Form(group, 3U);
        group.Kill("c");
        group.Pass(kSilence + kBeat);
        (void)group.Ask("x", "c");
        Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
        group.Start("c");
        group.Bring("x", "c");
        group.Write();
        group.Pass(2 * kBeat);
        assert(group.Voters() == "abc" && group.Learners() == "x");
        written = group.written();
        group.Save(saved.path());
    }
    for (const auto step : {Step::kJoint, Step::kFinalSynced, Step::kFinalStored}) {
        JoinedGroup group(saved.path(), {"c", "a", "b", "x"}, written);
        group.Write();
        assert(group.Leader() == "c");
        const auto before = group.Status().last;
        group.Pass(kLeaving);
        assert(group.Status().last == before);
        for (unsigned int i = 0U; i < 20U && group.Status().last == before; ++i) group.Pass(kBeat);
        Reach(group, "c", step, {"a", "b", "x"});
        group.Kill("c");
        group.Elect("a");
        group.Pass(3 * kBeat);
        ExpectNoChange(group);
        assert(group.Voters() == "abx" && group.Tolerated() == 1U);
        group.Start("c");
        ExpectSettled(group, {"a", "b", "x"});
        assert(group["c"].Status().role == "removed");
    }
}

// D and E get their votes by themselves while the leader fails at each step. What they
// wait for is in the log, so the next leader needs no statement.
void AutomaticVotesSurviveEveryStep() {
    const test::ScopedTempDir saved{"chunkdb-votes"};
    std::uint64_t written = 0U;
    {
        JoinedGroup group;
        Form(group, 3U);
        group.Bring("d");
        group.Bring("e");
        group.Write();
        written = group.written();
        group.Save(saved.path());
    }
    for (const bool restart : {false, true}) {
        for (const auto step : kSteps) {
            JoinedGroup group(saved.path(), {"a", "b", "c", "d", "e"}, written);
            group.Write();
            assert(group.Voters() == "abc" && group.Learners() == "de");
            const auto before = group.Status().last;
            for (unsigned int i = 0U; i < 20U && group.Status().last == before; ++i) group.Pass(kBeat);
            Reach(group, "a", step, {"b", "c", "d", "e"});
            FailOver(group, restart);
            group.Write();
            group.Pass(kSoon);
            assert(group.Voters() == "abcde" && group.Learners().empty());
            ExpectSettled(group, {"a", "b", "c", "d", "e"});
        }
    }
}

// The admission of a replacement is one entry. A new leader has it or not, and then the
// statement can be repeated.
void TheAdmissionOfAReplacementSurvives() {
    for (const bool stored : {false, true}) {
        JoinedGroup group;
        Form(group, 3U);
        group.Lose("c");
        group.Pass(kSilence + kBeat);
        (void)group.Ask("x", "c");
        assert(Propose(group, Change::kReplace, "c").refusal.empty());
        if (stored) {
            group.Sync("a");
            (void)group.Deliver("a", "b", false);
        }
        // A does not die, because without C both others are needed.
        group.Elect("b");
        assert(group.Learners() == (stored ? "?" : ""));
        if (!stored) {
            // The new leader learns of the waiting server with its next request.
            Refuses(group, "REPLACE MEMBER 'c'", "no_replacement");
            assert(group.Ask("x", "c").reason == "name_in_use");
            Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
        }
        group.Bring("x", "c");
        group.Pass(kSoon);
        assert(group.Voters() == "abx");
        ExpectSettled(group, {"a", "b", "x"});
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        AReplacementSurvivesEveryStep();
        AReplacementSurvivesTheEndOfAllServers();
        AMinorityLosesTheJointEntry();
        AnOldLeaderGivesUpItsChange();
        ALeavingLeaderDies();
        AutomaticVotesSurviveEveryStep();
        TheAdmissionOfAReplacementSurvives();
        return 0;
    }
    ServersThatStartTogetherVoteTogether();
    AnEvenNumberWaitsForASecondLearner();
    AThirdLearnerDoesNotHoldUpTwo();
    AnUnsteadyServerGetsNoVote();
    AFlappingVoterHoldsUpAnEvenNumber();
    AServerWithANewDiskTakesTheVote();
    AReplacementIsReplaced();
    AMemberTakesTheVoteOfAnother();
    AChangeCanNameItsConfiguration();
    LearnersCanLeave();
    AnUnheardAdmissionBeginsAnew();
    TheQuorumIsKept();
    OneChangeAtATime();
    TheReplacedMemberLeads();
    AFullGroupAdmitsNobody();
    return 0;
}
