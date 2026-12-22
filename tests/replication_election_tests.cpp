#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "durability_io.hpp"
#include "replication_election.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace std::chrono_literals;

// Each member has its own checked directory, log and pair of process locks.
// Only explicitly delivered messages can cross the test network.
struct Cluster {
    static constexpr std::array names{"a", "b", "c", "d"};
    test::ScopedTempDir temp{"chunkdb-election"};
    ElectionClock::time_point now{};
    std::array<std::shared_ptr<TableCatalog>, 4> catalogs{};

    Cluster() {
        const auto seed = temp.path() / "seed";
        {
            CatalogConfig config;
            config.data_dir = seed;
            TableCatalog initial(config);
            const auto verifier = scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations);
            UserRegistry users(seed, std::make_pair(std::string("admin"), verifier), std::array<std::uint8_t, 32>{});
            for (const auto* name : names) users.Create("peer_" + std::string(name), verifier, false);
        }
        std::ofstream roster(temp.path() / "roster");
        roster << "group a0123456789abcdef0123456789abcde\ngenesis " << PrintReplicationGenesis(seed) << '\n';
        for (const auto* name : names)
            roster << (std::string_view(name) == "d" ? "learner " : "voter ") << name <<
                " chunks://" << name << ".example:4242/ peer_" << name << '\n';
        roster.close();
        assert(roster);
        for (std::size_t i = 0; i < names.size(); ++i) {
            std::filesystem::copy(seed, Path(i), std::filesystem::copy_options::recursive);
            Open(i, true);
        }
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
            (*this)[j].SetPeerInstance(names[i], (*this)[i].instance);
            (*this)[i].SetPeerInstance(names[j], (*this)[j].instance);
        }
    }

    void Expire(std::size_t i) {
        now = std::max(now, (*this)[i].Status().deadline);
        (*this)[i].Tick();
    }

    ElectionReply Deliver(std::size_t from, std::size_t to) const {
        auto& sender = (*this)[from];
        const auto request = sender.Request(names[to]).value();
        const auto reply = (*this)[to].Receive(names[from], sender.instance, request);
        sender.Observe(names[to], request, reply);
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
};

void SplitVote() {
    Cluster group;
    const auto first = group[0].Status().deadline;
    assert(first >= group.now + 1s && first <= group.now + 2s);
    group.now += 2s;
    for (std::size_t i = 0; i < 4; ++i) group[i].Tick();
    assert(group[3].Status().role == "learner" && !group[3].Request("a"));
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
    const auto a = group[0].Request("b").value();
    const auto c = group[2].Request("b").value();
    assert(!group[1].Receive("a", "copied-credentials", a).accepted);
    assert(group[1].Status().state.term == 0);
    assert(group[1].Receive("a", group[0].instance, a).accepted);
    group.Open(1);
    assert(group[1].Status().state.voted_for == "a" && group[1].Status().role == "follower");
    assert(!group[1].Receive("c", group[2].instance, c).accepted);
    assert(group[1].Receive("a", group[0].instance, a).accepted);
    assert(ReadDataDirManifest(group.Path(1))->replication_term_vote->voted_for == "a");
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 1).accepted);
    // A higher term always revokes leadership, even if the candidate
    // cannot win because it lacks the committed log.
    group.Expire(2);
    assert(!group.Deliver(2, 0).accepted);
    assert(group[0].Status().role == "follower" && group[0].Status().state.term == 2);
    assert(group[0].Status().state.voted_for.empty());
    assert(!group[0].Receive("c", group[2].instance, c).accepted);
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
    const auto old_append = group[0].Request("b").value();
    assert(group[0].Status().committed.index == 1 && group[0].Status().configuration.incoming == 0);
    group.Expire(1);
    assert(group.Deliver(1, 2).accepted);
    assert(group.Deliver(1, 2).accepted);
    assert(group[1].Status().serving && group[1].Status().committed.term == 2);
    const auto rejection = group[1].Receive("a", group[0].instance, old_append);
    assert(!rejection.accepted && rejection.term == 2);
    group[0].Observe("b", old_append, rejection);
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
    assert(group[0].Status().configuration.voters == 7 && group[0].Status().configuration.incoming == 0);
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
    const auto joint = group[0].Request("b").value();
    const auto receipt = group[1].Receive("a", group[0].instance, joint);
    assert(receipt.accepted);
    group[0].Observe("b", joint, receipt);
    group[0].Observe("b", joint, receipt);
    // A and B are a majority of the old three, short of the new four.
    assert(group[0].Status().committed.index == 1);
    assert(group[0].Status().configuration.incoming == 0);
    group.Open(1);
    assert(group[1].Status().configuration.incoming == 0 && group[1].Status().last.index == 2);
    assert(group.Deliver(0, 1).accepted);
    assert(group.Deliver(0, 2).accepted);
    assert(group[0].Status().configuration.incoming == 15 && group[0].Status().committed.index == 2);
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 2).accepted);
    assert(group[0].Status().committed.index == 3);
    // Final-entry receipts alone do not confirm the committed cut.
    assert(group[0].Result(add, false) == "pending");
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 2).accepted);
    assert(group[0].Result(add, false).empty());
    assert(group.Deliver(0, 3).accepted && group.Deliver(0, 3).accepted);
    group.Open(3);
    assert(group[3].Status().configuration.voters == 15 && group[3].Status().role == "follower");
    const auto remove = group[0].Propose(1, false, "c");
    assert(remove.refusal.empty());
    assert(group.Deliver(0, 1).accepted);
    // A and B have a majority of the proposed three but not the old four.
    assert(group[0].Status().committed.index == 3);
    assert(group.Deliver(0, 3).accepted);
    assert(group[0].Status().committed.index == 4);
    assert(group.Deliver(0, 1).accepted);
    assert(group[0].Status().configuration.voters == 11);
    assert(group.Deliver(0, 1).accepted && group[0].Result(remove, false).empty());
    assert(group.Deliver(0, 2).accepted && group.Deliver(0, 2).accepted);
    assert(group.Deliver(0, 3).accepted);
    for (std::size_t i = 0; i < 4; ++i) {
        group.Open(i);
        const auto status = group[i].Status();
        assert(status.configuration.voters == 11 && status.configuration.retired == 4);
        assert(status.committed.index == 5 && status.configuration.incoming == 0);
        assert(!status.serving);
    }
    group.Expire(2);
    assert(group[2].Status().role == "removed" && !group[2].Request("b"));
    group.Expire(3);
    assert(group.Deliver(3, 1).accepted && group.Deliver(3, 1).accepted);
    assert(group[3].Status().serving);
    assert(group[3].Propose(2, true, "c").refusal == "invalid_membership");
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
    assert(group[1].Status().committed.index == 3 && group[1].Status().configuration.incoming == 15);
    assert(group.Deliver(1, 0).accepted && group.Deliver(1, 2).accepted);
    assert(group[1].Status().configuration.voters == 15);
    assert(group[1].Result(change, false) == "outcome_unknown");
    group.Open(1);
    assert(group[1].Status().committed.index == 4 && group[1].Status().configuration.voters == 15);
}

void StaleConfirmationCannotFinishWrite() {
    Cluster group;
    group.ElectA();
    const auto change = group[0].Propose(1, false, "c");
    assert(change.refusal.empty());
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 1).accepted);
    const auto confirmation = group[0].Request("b").value();
    const auto receipt = group[1].Receive("a", group[0].instance, confirmation);
    assert(receipt.accepted && group[0].Result(change, false) == "pending");
    group.Expire(1);
    assert(group.Deliver(1, 0).accepted);
    assert(group.Deliver(1, 0).accepted && group[1].Status().serving);
    group[0].Observe("b", confirmation, receipt);
    assert(group[0].Result(change, false) == "outcome_unknown");
    assert(group[0].Status().state.term == 2);
}

void FailedPublicationAndPinnedImport() {
    Cluster group;
    group.Expire(0);
    const auto vote = group[0].Request("b").value();
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_REPLICATION_TERM_SYNC_FAIL_ONCE", "1");
        try {
            (void)group[1].Receive("a", group[0].instance, vote);
            assert(false);
        } catch (const SyncFailedError&) {
            assert(!group[1].Status().enabled);
            assert(!group[1].Receive("a", group[0].instance, vote).accepted);
        }
    }
    group.Open(1);
    assert(group.Deliver(0, 1).accepted && group.Deliver(0, 1).accepted);
    assert(group.Deliver(0, 2).accepted);
    const auto state = group[2].Status();
    assert(state.state.voted_for.empty() && state.state.term == state.last.term);
    group.catalogs[2].reset();
    CatalogConfig config;
    config.data_dir = group.Path(2);
    config.replication_startup_fetch = [](const auto&, const auto&) {
        assert(false);
        return std::vector<DirectoryLogEntry>{};
    };
    try {
        TableCatalog refused(config);
        assert(false);
    } catch (const std::invalid_argument& error) {
        assert(std::string_view(error.what()).find("authenticated current leader") != std::string_view::npos);
    }
    config.replication_startup_fetch = {};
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
    assert(group[0].Status().configuration.retired == 4);
    group.catalogs[0].reset();
    const auto root = group.Path(0);
    const auto manifest = ReadDataDirManifest(root).value();
    const auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
    assert(log.snapshot().entry.position.index == 64 && log.applied() == 64);
    std::ostringstream output;
    assert(VerifyDataDirectory(root, output).errors == 0);
}

void UncertainMembershipAppendFencesTheLeader() {
    Cluster group;
    group.ElectA();
    txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_DIRECTORY_LOG_SYNC_FAIL_ONCE", "1");
    const auto proposal = group[0].Propose(1, false, "c");
    assert(group[0].Result(proposal, false) == "outcome_unknown");
    assert(!group[0].Status().enabled && !group[0].Request("b"));
    assert(group[0].Propose(1, false, "b").refusal == "replication_fenced");
    group.Open(0);
    assert(group[0].Status().committed.index == 1 && group[0].Status().configuration.voters == 7);
}

// D is the only survivor that holds the entry granting its voting rights.
void NewVoterLeadsMembersMissingItsAdmission() {
    Cluster group;
    group.ElectA();
    assert(group[0].Propose(1, true, "d").refusal.empty());
    for (unsigned int i = 0; i < 2; ++i) assert(group.Deliver(0, 1).accepted && group.Deliver(0, 3).accepted);
    assert(group[0].Status().configuration.voters == 15 && group[2].Status().last.index == 1);
    // A is gone. C still has the roster that lists D as a learner.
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
    assert(group[2].Status().configuration.voters == 15);
}

void LearnerVotesBeforeReceivingItsAdmission() {
    Cluster group;
    group.ElectA();
    assert(group[0].Propose(1, true, "d").refusal.empty());
    for (unsigned int i = 0; i < 2; ++i) assert(group.Deliver(0, 1).accepted && group.Deliver(0, 2).accepted);
    assert(group[0].Status().configuration.voters == 15 && group[3].Status().role == "learner");
    // Three of the four voters remain. B needs D, whose log ends before the change.
    group.Expire(1);
    assert(group.Deliver(1, 2).accepted);
    assert(group[1].Status().role == "candidate");
    assert(group.Deliver(1, 3).accepted);
    assert(group[1].Status().role == "leader" && group[3].Status().state.voted_for == "b");
    group.Open(3);
    assert(group[3].Status().state.voted_for == "b" && group[3].Status().role == "learner");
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
    assert(group[3].Status().role == "learner" && group[3].Status().configuration.incoming == 0);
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
    assert(group[1].Status().serving && group[1].Status().configuration.voters == 11);
}

void PeerReconnectsPastADeadSession() {
    Cluster group;
    const auto& receiver = *group.catalogs[0]->replication_group();
    const auto& membership = receiver.membership.value();
    const auto admit = [&](std::shared_ptr<const ReplicationVoter>& ticket) {
        return receiver.AdmitPeer("peer_b", true, StoreIdHex(membership.group), "b",
            ReplicationDigestHex(membership.genesis), receiver.roster_digest, ticket);
    };
    std::shared_ptr<const ReplicationVoter> partitioned;
    std::shared_ptr<const ReplicationVoter> healed;
    assert(admit(partitioned) == ReplicationGroup::Admission::kAccepted);
    assert(admit(healed) == ReplicationGroup::Admission::kAccepted);
    assert(admit(healed) == ReplicationGroup::Admission::kDuplicate);
}

}  // namespace

int main() {
    SplitVote();
    VoteSurvivesRestart();
    MinorityAndHeal();
    MembershipAndRestart();
    RestartDuringJointChange();
    StaleConfirmationCannotFinishWrite();
    FailedPublicationAndPinnedImport();
    CompactedMembership();
    UncertainMembershipAppendFencesTheLeader();
    NewVoterLeadsMembersMissingItsAdmission();
    LearnerVotesBeforeReceivingItsAdmission();
    AbandonedLearnerTermReachesTheLeader();
    RemovedVoterFinishesItsRemoval();
    PeerReconnectsPastADeadSession();
}
