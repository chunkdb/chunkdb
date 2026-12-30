// How a leader hands its place to another member: by a statement, before a planned stop
// and before it loses its vote. The handover is also stopped at every message, and the
// group then has a leader that serves or elects one as after any other failure.
//
// No thread of these servers sends a message. A test delivers each one, so it decides
// which one gets lost. After every round the harness checks that no term had two leaders.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <future>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "chunk_store_internal.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/migration_health.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "feed_slots.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_indexes.hpp"
#include "replication_joined_group.hpp"
#include "replication_members.hpp"
#include "replication_reads.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "test_utils.hpp"
#include "wait_test_utils.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
    // A statement that waits for a position or for a quorum.
    static void AwaitRead(const ReplicationWrites& writes) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (!writes.reads_->any()) {
            assert(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }
    }
    // The owner of the gate, and `count` - 1 that wait for it.
    static void AwaitExclusive(ReplicationWrites& writes, std::size_t count) {
        const auto queued = [&] {
            std::lock_guard lock(writes.exclusive_.mutex_);
            return writes.exclusive_.queue_.size();
        };
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (queued() < count) {
            assert(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using State = HandoverResult::State;

constexpr auto kBeat = kReplicationHeartbeat;
// As in replication_election.cpp: when a steady learner gets its vote, and how long a
// leader that loses its vote waits for another leader.
constexpr auto kSilence = 10 * kBeat;
constexpr auto kLeaving = 5 * kSilence;
constexpr auto kSoon = kSilence + 10 * kBeat;

const std::string kTransfer = "ALTER REPLICATION GROUP TRANSFER LEADERSHIP";
constexpr const char* kWrite = "SET BLOCK 0 8 IN t n = 7";

std::string Text(const std::string& value) { return "$" + std::to_string(value.size()) + "\r\n" + value + "\r\n"; }

// The reply to a transfer after which this member leads.
std::string Leads(const std::string& member, std::uint64_t term) {
    return "%3\r\n" + Text("leader_id") + Text(member) + Text("leader_endpoint") + Text(JoinedGroup::Endpoint(member)) +
        Text("term") + ":" + std::to_string(term) + "\r\n";
}

// A group of "a", "b" and so on, all with a vote, led by "a".
void Form(JoinedGroup& group, std::size_t voters) {
    const JoinedGroup::Labels labels{"b", "c", "d", "e"};
    for (std::size_t i = 0U; i + 1U < voters; ++i) group.Bring(labels.at(i));
    group.Pass(kSoon);
    assert(group.Voters().size() == voters && group.Leader() == "a");
}

std::uint64_t Term(const JoinedGroup& group, const std::string& label) { return group[label].Status().state.term; }

template <class Result>
bool Ready(const std::future<Result>& result) { return result.wait_for(0s) == std::future_status::ready; }

// Every message arrives until the call returns.
template <class Result>
Result Finish(JoinedGroup& group, std::future<Result>& result) {
    while (!Ready(result)) {
        group.Turn();
        std::this_thread::yield();
    }
    return result.get();
}

// The new leader takes writes.
void AwaitLeader(JoinedGroup& group, const std::string& label) {
    for (unsigned int i = 0U; i < 64U && !JoinedGroup::Serves(group[label]); ++i) group.Turn();
    assert(group.Leader() == label);
}

void Refuses(JoinedGroup& group, const std::string& target, std::string_view reason) {
    const auto before = group.Status();
    ExpectPart(group.Run(kTransfer + target), "ERR INVALID_ARGUMENT reason=" + std::string(reason) + " ");
    const auto after = group.Status();
    assert(after.last == before.last && after.state.term == before.state.term);
}

// All voters have the same members and all data, also those that were away.
void ExpectSettled(JoinedGroup& group, const JoinedGroup::Labels& voters) {
    for (const auto& label : voters)
        if (!group.Runs(label)) group.Start(label);
    group.Write();
    group.Pass(5 * kBeat);
    const auto members = *group.Status().members;
    assert(members.members.size() == voters.size() && group.Tolerated() == (voters.size() - 1U) / 2U);
    for (const auto& label : voters) {
        const auto status = group[label].Status();
        assert(*status.members == members && !group[label].Writes().Failed());
        group.ExpectData(label);
    }
}

// ---------------------------------------------------------------- the statement

void ATransferMovesTheLeadership() {
    JoinedGroup group;
    Form(group, 3U);
    group.Write();
    const auto term = Term(group, "a");
    Expect(group.Run(kTransfer + " TO 'b'"), Leads("b", term + 1U));
    AwaitLeader(group, "b");

    // The reply can get lost. A repeat changes nothing, whoever gets it.
    const auto last = group.Status().last;
    Expect(group.Run(kTransfer + " TO 'b'"), Leads("b", term + 1U));
    assert(group.Status().last == last && Term(group, "b") == term + 1U);
    ExpectPart(group["a"].Run(kTransfer + " TO 'b'"),
        "ERR INVALID_ARGUMENT reason=not_leader leader_id=b leader_endpoint=chunks://b.example:4242/ ");
    group.Write();
    Expect(group.Run(kTransfer + " TO 'a'"), Leads("a", term + 2U));
    AwaitLeader(group, "a");
    ExpectSettled(group, {"a", "b", "c"});
}

void TheBestMemberIsChosen() {
    JoinedGroup group;
    Form(group, 3U);
    auto& election = group["a"].Election();
    const auto term = Term(group, "a");
    const auto choose = [&](const std::vector<MemberIdentity>& tried) {
        return election.ChooseSuccessor(term, std::nullopt, tried, false);
    };
    // B is connected, but has confirmed nothing since then.
    election.SetPeerInstance(group["b"].Identity(), "another run", true, {kReplicationEntryVersion, kKnownFeatures.incompat});
    assert(choose({}).member == "c");
    const std::vector<MemberIdentity> tried{group["c"].Identity()};
    assert(choose(tried).refusal == "transfer_failed");
    group.Pass(2 * kBeat);
    assert(choose(tried).member == "b");

    group.Cut("b");
    Expect(group.Run(kTransfer), Leads("c", term + 1U));
    AwaitLeader(group, "c");
    group.Heal("b");
    ExpectSettled(group, {"a", "b", "c"});
}

void WhatCannotLeadIsRefused() {
    JoinedGroup group;
    // A group of one has nobody else, but its only member does lead.
    Refuses(group, "", "transfer_failed");
    Expect(group.Run(kTransfer + " TO 'a'"), Leads("a", Term(group, "a")));
    Form(group, 3U);
    group.Bring("d", "d", true);
    Refuses(group, " TO 'z'", "unknown_member");
    Refuses(group, " TO 'd'", "invalid_membership");
    group.Cut("b");
    Refuses(group, " TO 'b'", "transfer_failed");
    group.Heal("b");
    group.Pass(2 * kBeat);
    {
        // The members change, and nobody sends the entry.
        MembershipChange change;
        change.member = "d";
        const auto proposal = group["a"].Election().Propose(Term(group, "a"), change);
        assert(proposal.refusal.empty());
        ExpectPart(group["a"].Run(kTransfer), "reason=membership_pending ");
        group.Pass(2 * kBeat);
        assert(group.Voters() == "abcd");
    }
    // Without a quorum this leader cannot even say that it leads.
    group.Cut("a");
    group.now += kSilence;
    for (const auto* const target : {"", " TO 'b'", " TO 'a'"})
        ExpectPart(group["a"].Run(kTransfer + target), "reason=no_quorum ");
}

// Writers go on through several transfers and repeat only what was refused. None of
// them ever has an unknown outcome, so every number is exact at the end.
void NoWriteIsLostOrMadeTwice() {
    JoinedGroup group;
    Form(group, 3U);
    constexpr std::size_t kWriters = 3U;
    const auto place = [](std::size_t writer) { return "0 " + std::to_string(8U + 4U * writer); };
    for (std::size_t i = 0U; i < kWriters; ++i) (void)Revision(group.Run("SET BLOCK " + place(i) + " IN t n = 0"));
    std::array<std::atomic<std::uint64_t>, kWriters> made{};
    std::atomic<bool> stop{false};
    const auto write = [&](std::size_t writer) {
        const std::array<std::string, 3U> labels{"a", "b", "c"};
        for (std::size_t at = 0U; !stop.load();) {
            const auto reply = group[labels.at(at)].Run("SET BLOCK " + place(writer) + " IN t n = n + 1");
            if (reply.starts_with(':')) {
                made.at(writer).fetch_add(1U);
                continue;
            }
            ExpectPart(reply, "ERR INVALID_ARGUMENT reason=");
            at = (at + 1U) % labels.size();
            std::this_thread::yield();
        }
    };
    std::vector<std::future<void>> writers;
    for (std::size_t i = 0U; i < kWriters; ++i)
        writers.emplace_back(std::async(std::launch::async, [&write, i] { write(i); }));
    const auto more = [&] {
        for (auto& count : made) {
            const auto target = count.load() + 5U;
            while (count.load() < target) {
                group.Turn();
                std::this_thread::yield();
            }
        }
    };
    more();
    auto term = Term(group, "a");
    for (const std::string target : {"b", "c", "a", "b"}) {
        Expect(group.Run(kTransfer + " TO '" + target + "'"), Leads(target, ++term));
        AwaitLeader(group, target);
        more();
    }
    stop.store(true);
    for (auto& writer : writers) Finish(group, writer);
    group.Pass(5 * kBeat);
    for (const auto* const label : {"a", "b", "c"})
        for (std::size_t i = 0U; i < kWriters; ++i)
            Expect(group[label].Run("GET BLOCK " + place(i) + " FROM t"), Row(made.at(i).load()));
    ExpectSettled(group, {"a", "b", "c"});
}

// The consumer gets nothing again that it acknowledged before a planned change of the
// leader, although no entry had its position yet.
void AcknowledgedPositionsGoAlong() {
    JoinedGroup group;
    Form(group, 3U);
    Expect(group.Run("CREATE SLOT 's' ON t"), "+OK\r\n");
    group.Write();
    const auto table = group["a"].catalog->Require("t");
    std::uint64_t written = 0U;
    {
        const auto lease = table->Acquire();
        written = lease->store().CompletedRevision().value();
        auto& slots = FeedSlotTestAccess::Slots(lease->store());
        slots.Sync(written);
        slots.StageAck("s", {table->store_id(), written}, {}, group["a"].Writes().ServingTerm());
    }
    const auto acked = [&](const std::string& label) {
        const auto slots = group[label].catalog->FindByEpoch(table->store_id())->ListFeedSlots(true);
        assert(slots.size() == 1U);
        return slots.front().position.revision;
    };
    assert(acked("a") < written);
    const auto term = Term(group, "a");
    Expect(group.Run(kTransfer + " TO 'c'"), Leads("c", term + 1U));
    AwaitLeader(group, "c");
    group.Pass(2 * kBeat);
    for (const auto* const label : {"a", "b", "c"}) assert(acked(label) == written);
}

// ------------------------------------------------- tables and indexes during a handover

// One round of every message in a group of replication_cluster.hpp. It waits for no
// change of a table, because a test can hold one.
void Round(const Cluster& group) {
    for (std::size_t from = 0U; from < group.members; ++from) {
        const auto role = group[from].Status().role;
        if (role != "leader" && role != "candidate") continue;
        while (group[from].SyncLog()) {}
        for (std::size_t to = 0U; to < group.members; ++to)
            if (to != from) (void)group.Deliver(from, to);
    }
    for (std::size_t i = 0U; i < group.members; ++i)
        while (group.Writes(i).Step()) {}
}

// Until B has told the leader of this term what its tables have. Nobody hands over to a
// member that has not.
void AwaitReport(const Cluster& group) {
    while (group[0].Status().peers.front().applied == 0U) Round(group);
}

template <class Result>
Result Finish(const Cluster& group, std::future<Result>& result) {
    while (!Ready(result)) {
        Round(group);
        std::this_thread::yield();
    }
    return result.get();
}

std::future<std::string> Start(Session& session, const std::string& line) {
    return std::async(std::launch::async, [&session, line] { return session.Run(line); });
}

// Holds the change of a table at its begin on one member.
class HeldChange {
  public:
    explicit HeldChange(ReplicationWrites& writes) {
        writes.SetTableChangeHookForTests([this](const std::string&) {
            reached_.store(true);
            released_.wait();
        });
    }
    [[nodiscard]] bool reached() const { return reached_.load(); }
    void Release() { release_.set_value(); }

  private:
    std::promise<void> release_{};
    const std::shared_future<void> released_ = release_.get_future().share();
    std::atomic<bool> reached_{false};
};

// B has the entry and still changes the table. As a leader it could take no write, so
// A goes on with its writes until B is done.
void AMemberThatChangesATableIsWaitedFor() {
    Cluster group;
    group.Elect(0U, 1U);
    HeldChange held(group.Writes(1U));
    Session s(group.catalogs[0]);
    auto created = Start(s, "CREATE TABLE u (n u16) CHUNK 4 x 4");
    Expect(Finish(group, created), "+OK\r\n");
    while (!held.reached()) Round(group);
    // What B reports leaves the table out, although it has passed the entry.
    Round(group);
    const auto status = group[0].Status();
    const auto& peer = status.peers.front();
    assert(peer.member == "b" && peer.matched == status.last.index && peer.applied < status.last.index);

    Session admin(group.catalogs[0]);
    auto transfer = Start(admin, kTransfer + " TO 'b'");
    ReplicationWritesTestAccess::AwaitExclusive(group.Writes(0U), 1U);
    for (unsigned int i = 0U; i < 3U; ++i) {
        auto written = Start(s, "SET BLOCK 0 0 IN t n = " + std::to_string(2U + i));
        (void)Revision(Finish(group, written));
    }
    assert(!Ready(transfer));
    held.Release();
    Expect(Finish(group, transfer), Leads("b", status.state.term + 1U));
    while (group.Writes(1U).ServingTerm() == 0U) Round(group);
    Session b(group.catalogs[1]);
    auto written = Start(b, "SET BLOCK 0 0 IN u n = 1");
    (void)Revision(Finish(group, written));
}

// B has the most of the log, but changes a table without end. C is ready and gets its
// turn, although nobody named it.
void ASlowMemberLeavesTimeForAnother() {
    Cluster group;
    group.Elect(0U, 1U);
    HeldChange held(group.Writes(1U));
    Session s(group.catalogs[0]);
    auto created = Start(s, "CREATE TABLE u (n u16) CHUNK 4 x 4");
    Expect(Finish(group, created), "+OK\r\n");
    while (!held.reached()) Round(group);
    const auto settled = group[0].Status().last.index;
    while (group[0].Status().peers.back().applied < settled) Round(group);
    // C misses this one.
    auto written = Start(s, "SET BLOCK 0 0 IN t n = 2");
    while (!Ready(written)) {
        (void)group[0].SyncLog();
        (void)group.Deliver(0U, 1U);
        (void)group.Writes(0U).Step();
        std::this_thread::yield();
    }
    (void)Revision(written.get());
    auto& election = group[0];
    const auto term = group.Writes(0U).ServingTerm();
    assert(election.ChooseSuccessor(term, std::nullopt, {}, false).member == "b");
    assert(election.ChooseSuccessor(term, std::nullopt, {}, false, settled).member == "c");
    // Neither has the last write as this begins, so B is first.
    HandoverRequest request;
    request.term = term;
    request.time = 10s;
    auto moving = std::async(std::launch::async, [&] { return group.Writes(0U).HandOver(request); });
    MembershipChange nobody;
    nobody.kind = MembershipChange::Kind::kRemove;
    nobody.member = "z";
    // The members do not change during a handover, whoever is asked for.
    while (election.Propose(term, nobody).refusal != "membership_pending") {
        assert(!Ready(moving));
        std::this_thread::yield();
    }
    const auto result = Finish(group, moving);
    assert(result.state == State::kMoved && result.leader == "c" && result.term == term + 1U);
    held.Release();
    assert(group.Writes(1U).AwaitTableChange());
}

// A candidate asks for the votes and a new leader sends its first entry without the wait
// for a heartbeat. Each wait here would otherwise end only after an hour.
void TheFirstMessagesDoNotWait() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    auto& election = group[1];
    const auto wakes = [&](const char* peer) {
        const auto until = ElectionClock::now() + 1h;
        election.WaitForPeerWork(Id(peer), until, {});
        return ElectionClock::now() < until;
    };
    const auto rests = [&](const char* peer) {
        const auto until = ElectionClock::now() + 1ms;
        election.WaitForPeerWork(Id(peer), until, {});
        return ElectionClock::now() >= until;
    };
    assert(rests("a") && rests("c"));
    auto waiting = std::async(std::launch::async, [&] { return wakes("c"); });
    group.now = election.Status().deadline;
    election.Tick();
    assert(election.Status().role == "candidate" && waiting.get() && wakes("a"));
    const auto question = election.Request(Id("a"));
    assert(question && question->vote && rests("a"));
    assert(group.Deliver(1U, 2U) && election.Status().role == "leader");
    assert(wakes("a") && wakes("c"));
    const auto first = election.Request(Id("c"));
    assert(first && !first->vote && first->entries.size() == 1U && rests("c"));
}

// The leader itself changes a table. The handover does not wait for longer than its
// time, and nothing has happened then.
void AChangeOfTheLeaderHasALimit() {
    Cluster group;
    group.Elect(0U, 1U);
    AwaitReport(group);
    HeldChange held(group.Writes(0U));
    Session s(group.catalogs[0]);
    auto created = Start(s, "CREATE TABLE u (n u16) CHUNK 4 x 4");
    while (!held.reached()) {
        assert(!Ready(created));
        Round(group);
    }
    HandoverRequest request;
    request.term = group.Writes(0U).ServingTerm();
    request.time = 1ms;
    const auto result = group.Writes(0U).HandOver(request);
    assert(result.state == State::kFailed && result.reason == "transfer_failed" && !result.detail.empty());
    // A planned stop has the same limit, and the server can stop after it.
    group.Writes(0U).LeaveLeadership(1ms);
    assert(group.Writes(0U).ServingTerm() == request.term && !Ready(created));
    held.Release();
    Expect(Finish(group, created), "+OK\r\n");
}

// The scan can take hours, so a handover does not wait for it. The statement ends with
// the leadership and names the next leader, where it can be sent again.
void AnIndexBuildEndsWithTheLeadership() {
    const std::vector<std::string> seeding{"ENABLE FEATURE 'secondary_indexes'"};
    Cluster group(3U, 0U, seeding);
    group.Elect(0U, 1U);
    AwaitReport(group);
    Session s(group.catalogs[0]);
    const auto term = group.Writes(0U).ServingTerm();
    // No connection passes the offer to the others, so the statement waits for them.
    auto building = Start(s, "CREATE INDEX idx ON t (n)");
    while (!group.Writes(0U).Indexes().Offered()) {
        assert(!Ready(building));
        std::this_thread::yield();
    }
    Session admin(group.catalogs[0]);
    auto transfer = Start(admin, kTransfer + " TO 'b'");
    Expect(Finish(group, transfer), Leads("b", term + 1U));
    ExpectPart(Finish(group, building), "ERR INVALID_ARGUMENT reason=not_leader leader_id=b ");
    assert(group.catalogs[0]->Require("t")->Info().indexes.empty());
}

// ------------------------------------------------------------- a handover that fails

struct Attempt {
    std::stop_source stop{};
    std::future<HandoverResult> result{};
};

Attempt Begin(const JoinedGroup& group, const std::string& leader, const std::optional<std::string>& target) {
    Attempt attempt;
    HandoverRequest request;
    request.term = Term(group, leader);
    request.target = target;
    auto& writes = group[leader].Writes();
    attempt.result = std::async(std::launch::async,
        [&writes, request, stop = attempt.stop.get_token()] { return writes.HandOver(request, stop); });
    return attempt;
}

// The group goes on until the leader asks this member to lead. The question is on its
// way then, and new writes wait.
ElectionRequest Question(const JoinedGroup& group, const std::string& leader, const std::string& target) {
    auto& from = group[leader].Election();
    for (;;) {
        group.Sync(leader);
        for (const auto& label : group.Running()) {
            if (label == leader) continue;
            if (label != target) {
                (void)group.Deliver(leader, label);
                continue;
            }
            auto request = from.Request(group[target].Identity());
            assert(request);
            if (request->transfer) return std::move(*request);
            const auto reply = group[target].Election().Receive(group[leader].Identity(), from.instance, *request);
            from.Observe(group[target].Identity(), *request, reply);
        }
        for (const auto& label : group.Running()) group.Apply(label);
        std::this_thread::yield();
    }
}

ElectionReply Ask(const JoinedGroup& group, const std::string& leader, const std::string& target,
    const ElectionRequest& question) {
    return group[target].Election().Receive(group[leader].Identity(), group[leader].Election().instance, question);
}

void Answer(const JoinedGroup& group, const std::string& leader, const std::string& target, const ElectionRequest& question,
    const ElectionReply& reply) {
    group[leader].Election().Observe(group[target].Identity(), question, reply);
}

// A write that has to wait until the handover is over.
std::future<std::string> HeldWrite(const JoinedGroup& group, const std::string& leader) {
    return test::RunUntilWaiting(test::WaitPoint::kWritePause, [&group, leader] { return group[leader].Run(kWrite); });
}

constexpr std::string_view kNextIsB = "ERR INVALID_ARGUMENT reason=not_leader leader_id=b leader_endpoint=chunks://b.example:4242/ ";

// A write that waits gets the name of the next leader, before that one is even elected.
void AWaitingWriteLearnsTheNextLeader(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    const auto term = Term(group, "a");
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    auto waiting = HeldWrite(group, "a");
    const auto reply = Ask(group, "a", "b", question);
    assert(reply.accepted && reply.term == term + 1U && group["b"].Status().role == "candidate");
    assert(group["a"].Status().role == "leader");
    Answer(group, "a", "b", question, reply);
    group.Apply("a");
    ExpectPart(waiting.get(), kNextIsB);
    assert(group["a"].Status().role == "follower" && !Ready(attempt.result));
    const auto result = Finish(group, attempt.result);
    assert(result.state == State::kMoved && result.leader == "b" && result.term == term + 1U);
    AwaitLeader(group, "b");
    ExpectSettled(group, {"a", "b", "c"});
}

// The question never arrives. The leader learns that with the end of the connection,
// and goes on in its term at once.
void TheQuestionIsLost(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    const auto term = Term(group, "a");
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    auto waiting = HeldWrite(group, "a");
    group.Cut("b");
    (void)Revision(Finish(group, waiting));
    assert(!Ready(attempt.result) && group.Leader() == "a" && Term(group, "a") == term);
    (void)attempt.stop.request_stop();
    assert(attempt.result.get().state == State::kUnknown);
    group.Heal("b");
    group.Pass(2 * kBeat);
    // It arrives after all, but the log has gone on.
    const auto late = Ask(group, "a", "b", question);
    assert(!late.accepted && late.term == term && group["b"].Status().role == "follower");
    ExpectSettled(group, {"a", "b", "c"});
    assert(Term(group, "a") == term);
}

// B stores its new term and dies. If A never hears of that, it leads on. Otherwise the
// others elect a leader as after any crash.
void TheNextLeaderDies(const std::filesystem::path& saved, std::uint64_t written) {
    for (const bool answered : {false, true}) {
        JoinedGroup group(saved, {"a", "b", "c"}, written);
        const auto term = Term(group, "a");
        auto attempt = Begin(group, "a", "b");
        const auto question = Question(group, "a", "b");
        auto waiting = HeldWrite(group, "a");
        const auto reply = Ask(group, "a", "b", question);
        assert(reply.accepted);
        if (answered) {
            Answer(group, "a", "b", question, reply);
            group.Apply("a");
            ExpectPart(waiting.get(), kNextIsB);
        }
        group.Kill("b");
        if (answered) {
            group.Elect("c");
            // The leadership moved, but not to the member that was asked for.
            const auto result = Finish(group, attempt.result);
            assert(result.state == State::kMoved && result.leader == "c" && result.term == Term(group, "c"));
        } else {
            (void)Revision(Finish(group, waiting));
            assert(group.Leader() == "a" && Term(group, "a") == term);
            (void)attempt.stop.request_stop();
            assert(attempt.result.get().state == State::kUnknown);
            // Its term is higher now, so the group needs an election when it returns.
            group.Start("b");
            group.Turn();
            assert(group["a"].Status().role == "follower");
            group.Elect("a");
        }
        ExpectSettled(group, {"a", "b", "c"});
    }
}

// B campaigns, and the old leader dies before it could vote. No time has to pass until
// the group has a leader.
void TheOldLeaderDies(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    const auto term = Term(group, "a");
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    const auto reply = Ask(group, "a", "b", question);
    assert(reply.accepted);
    // The thread of this process has to end before the server can.
    (void)attempt.stop.request_stop();
    assert(attempt.result.get().state == State::kUnknown);
    group.Kill("a");
    for (unsigned int i = 0U; i < 4U; ++i) group.Turn();
    AwaitLeader(group, "b");
    assert(Term(group, "b") == term + 1U);
    ExpectSettled(group, {"a", "b", "c"});
}

// B campaigns and no message of it arrives any more. A is elected again and says so.
void APartitionEndsTheElection(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    const auto term = Term(group, "a");
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    const auto reply = Ask(group, "a", "b", question);
    Answer(group, "a", "b", question, reply);
    group.Cut("b");
    group.Elect("a");
    assert(Term(group, "a") > term + 1U && group["b"].Status().role == "candidate");
    const auto result = Finish(group, attempt.result);
    assert(result.state == State::kFailed && result.reason == "transfer_failed");
    group.Write();
    group.Heal("b");
    ExpectSettled(group, {"a", "b", "c"});
}

// The leader never gets to the question, because B stores nothing more. Without one
// nothing can happen later, so the answer is definite.
void TheTimeIsOver(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    auto& writes = group["a"].Writes();
    const auto term = Term(group, "a");
    // An entry that nobody has yet, so the writes do not come to an end.
    auto waiting = std::async(std::launch::async, [&] { return group["a"].Run(kWrite); });
    while (writes.Pending() == 0U) std::this_thread::yield();
    HandoverRequest request;
    request.term = term;
    request.target = "b";
    request.time = 1ms;
    assert(writes.HandOver(request).state == State::kFailed);
    writes.LeaveLeadership(1ms);
    assert(writes.ServingTerm() == term && !Ready(waiting));
    (void)Revision(Finish(group, waiting));
    ExpectSettled(group, {"a", "b", "c"});
    assert(Term(group, "a") == term);
}

// The answer takes longer than new writes should wait for the question. They wait on,
// because the other member can be elected at any moment.
void ASlowAnswerKeepsTheWritesWaiting(const std::filesystem::path& saved, std::uint64_t written) {
    constexpr auto kPause = 2s;
    JoinedGroup group(saved, {"a", "b", "c"}, written, kPause);
    const auto term = Term(group, "a");
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    auto waiting = HeldWrite(group, "a");
    assert(waiting.wait_for(kPause + 200ms) == std::future_status::timeout && group["a"].Writes().Pending() == 0U);
    Answer(group, "a", "b", question, Ask(group, "a", "b", question));
    group.Apply("a");
    ExpectPart(waiting.get(), kNextIsB);
    assert(Finish(group, attempt.result).leader == "b");
    AwaitLeader(group, "b");
    assert(Term(group, "b") == term + 1U);
    ExpectSettled(group, {"a", "b", "c"});
}

// B goes away before it is asked, so nothing is to wait for. An answer that B gave
// late does not count for C.
void ASuccessorThatIsGoneIsLeft(const std::filesystem::path& saved, std::uint64_t written) {
    using Handover = ElectionHandover::State;
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    auto& election = group["a"].Election();
    const auto term = Term(group, "a");
    const auto begin = [&](const std::string& target) {
        const auto chosen = election.BeginHandover(term, target, {}, false);
        assert(chosen.member == target && chosen.refusal.empty());
        election.AskSuccessor();
    };
    const auto state = [&] { return election.AwaitHandover(Handover::kWaiting, ElectionClock::now(), {}).state; };
    begin("b");
    auto gone = std::async(std::launch::async,
        [&] { return election.AwaitHandover(Handover::kWaiting, ElectionClock::now() + 1h, {}); });
    group.Cut("b");
    const auto seen = gone.get();
    assert(seen.state == Handover::kSilent && !seen.asked && election.CancelHandover());
    group.Heal("b");
    group.Pass(2 * kBeat);

    begin("b");
    const auto question = election.Request(group["b"].Identity());
    assert(question && question->transfer);
    begin("c");
    const ElectionReply refusal{.term = term};
    Answer(group, "a", "b", *question, refusal);
    assert(state() == Handover::kWaiting);
    const auto next = election.Request(group["c"].Identity());
    assert(next && next->transfer);
    Answer(group, "a", "b", *question, refusal);
    assert(state() == Handover::kWaiting);
    Answer(group, "a", "c", *next, refusal);
    assert(state() == Handover::kRefused);
    const auto beat = election.Request(group["c"].Identity());
    assert(beat && !beat->transfer);
    election.EndHandover();
    ExpectSettled(group, {"a", "b", "c"});
    assert(Term(group, "a") == term);
}

// The old leader hears that it is out of the group, but not who leads. It must not name
// nobody as the new leader.
void ALeaderWithoutANameIsUnknown(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    Answer(group, "a", "b", question, Ask(group, "a", "b", question));
    assert(group["a"].Status().role == "follower" && group["a"].Election().NoteRemoved());
    assert(attempt.result.get().state == State::kUnknown);
}

// The second statement waits for the first one and is then sent to the new leader.
void TwoTransfersAtOnce(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    const auto term = Term(group, "a");
    auto first = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    auto second = std::async(std::launch::async, [&] { return group["a"].Run(kTransfer + " TO 'c'"); });
    ReplicationWritesTestAccess::AwaitExclusive(group["a"].Writes(), 2U);
    Answer(group, "a", "b", question, Ask(group, "a", "b", question));
    assert(Finish(group, first.result).leader == "b");
    ExpectPart(Finish(group, second), kNextIsB);
    AwaitLeader(group, "b");
    assert(Term(group, "b") == term + 1U);
    Expect(group.Run(kTransfer + " TO 'c'"), Leads("c", term + 2U));
    AwaitLeader(group, "c");
    ExpectSettled(group, {"a", "b", "c"});
}

// Sees whether a statement closes or scans table t.
class TableTouched final : public MigrationTestHook {
  public:
    explicit TableTouched(TableCatalog& catalog) : catalog_(catalog) { catalog_.SetMigrationTestHook(this); }
    ~TableTouched() override { catalog_.SetMigrationTestHook(nullptr); }
    void Run(Point point, std::string_view table) override {
        if (table == "t" && (point == Point::kBeforeTableExclusive || point == Point::kBeforeNarrowingScan)) touched_.store(true);
    }
    [[nodiscard]] bool touched() const { return touched_.load(); }

  private:
    TableCatalog& catalog_;
    std::atomic<bool> touched_{false};
};

// A change of a table that waited behind the handover does no work for a leader that
// is none any more.
void AChangeBehindAHandoverIsRefused(const std::filesystem::path& saved, std::uint64_t written) {
    for (const std::string statement : {"MIGRATE 'small' ALTER TABLE t ADD CHECK small (n < 60000)",
             "ALTER TABLE t ADD CHECK small (n < 60000)", "COMPACT TOMBSTONES t BEFORE 18446744073709551615"}) {
        JoinedGroup group(saved, {"a", "b", "c"}, written);
        {
            const TableTouched table(*group["a"].catalog);
            auto first = Begin(group, "a", "b");
            const auto question = Question(group, "a", "b");
            auto waiting = std::async(std::launch::async, [&] { return group["a"].Run(statement); });
            ReplicationWritesTestAccess::AwaitExclusive(group["a"].Writes(), 2U);
            Answer(group, "a", "b", question, Ask(group, "a", "b", question));
            assert(Finish(group, first.result).leader == "b");
            ExpectPart(Finish(group, waiting), kNextIsB);
            assert(!table.touched());
        }
        AwaitLeader(group, "b");
        ExpectSettled(group, {"a", "b", "c"});
    }
}

// B stops too, so it does not take over. A named member gets no substitute.
void AMemberThatStopsIsPassedOver(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    const auto term = Term(group, "a");
    group["b"].Election().StopCampaigning();
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    auto waiting = HeldWrite(group, "a");
    const auto reply = Ask(group, "a", "b", question);
    assert(!reply.accepted && reply.term == term);
    Answer(group, "a", "b", question, reply);
    (void)Revision(Finish(group, waiting));
    const auto result = Finish(group, attempt.result);
    assert(result.state == State::kFailed && result.reason == "transfer_failed" && Term(group, "a") == term);
    Expect(group.Run(kTransfer), Leads("c", term + 1U));
    AwaitLeader(group, "c");
    ExpectSettled(group, {"a", "b", "c"});
}

// ------------------------------------------------------------------ a planned stop

void APlannedStopHandsOver(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    const auto term = Term(group, "a");
    // The member that is asked first stops as well, so the other one has to take over.
    const auto first = group["a"].Election().ChooseSuccessor(term, std::nullopt, {}, true).member;
    const std::string second = first == "b" ? "c" : "b";
    // A follower has nothing to hand over.
    group[first].Writes().LeaveLeadership(1h);
    assert(group.Leader() == "a" && Term(group, "a") == term);
    auto leaving = std::async(std::launch::async, [&] { group["a"].Writes().LeaveLeadership(1h); });
    Finish(group, leaving);
    AwaitLeader(group, second);
    assert(Term(group, second) == term + 1U);
    // Nobody elects a member that is about to stop, and it does not try.
    Refuses(group, " TO 'a'", "transfer_failed");
    const auto time = std::exchange(group.now, std::max(group.now, group["a"].Status().deadline));
    group["a"].Election().Tick();
    assert(group["a"].Status().role == "follower" && Term(group, "a") == term + 1U);
    // The new leader did not notice that.
    group.now = time;
    group.Kill("a");
    group.Write();
    ExpectSettled(group, {"a", "b", "c"});
}

// A transfer by a statement is under way when the stop begins. The stop waits for it and
// reports that another member leads.
void AStopAfterATransferIsAHandover(const std::filesystem::path& saved, std::uint64_t written) {
    std::mutex mutex;
    std::vector<std::string> lines;
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    SetLogSinkForTests([&](const std::string& line) {
        const std::lock_guard lock(mutex);
        lines.push_back(line);
    });
    auto leaving = std::async(std::launch::async, [&] { group["a"].Writes().LeaveLeadership(1h); });
    ReplicationWritesTestAccess::AwaitExclusive(group["a"].Writes(), 2U);
    Answer(group, "a", "b", question, Ask(group, "a", "b", question));
    assert(Finish(group, attempt.result).leader == "b");
    Finish(group, leaving);
    ResetLogSinkForTests();
    const auto says = [&](std::string_view text) {
        return std::ranges::any_of(lines, [&](const std::string& line) { return line.find(text) != std::string::npos; });
    };
    assert(says("another member leads, so this one can stop") && !says("stops without a handover"));
}

// Nobody can take over, so there is nothing to wait for.
void AStopWithoutASuccessorIsQuick(const std::filesystem::path& saved, std::uint64_t written) {
    {
        JoinedGroup group(saved, {"a", "b", "c"}, written);
        group.Cut("b");
        group.Cut("c");
        group["a"].Writes().LeaveLeadership(1h);
        assert(group["a"].Status().role == "leader");
    }
    JoinedGroup alone;
    alone["a"].Writes().LeaveLeadership(1h);
    alone.Write();
}

// ------------------------------------------------------- read positions and a handover

std::string After(const JoinedServer& server, DirectoryLogPosition entry, const std::string& statement,
    unsigned int within = 60000U) {
    return "AFTER POSITION '" + FormatReadPosition({server.Group().membership->group, entry}) + "' WITHIN " +
        std::to_string(within) + ' ' + statement;
}

// The last block that the group wrote.
std::string LastBlock(const JoinedGroup& group) { return "GET BLOCK " + std::to_string(group.written()) + " 0 FROM t"; }

std::future<std::string> Start(const JoinedGroup& group, const std::string& label, const std::string& line) {
    return std::async(std::launch::async, [&server = group[label], line] { return server.Run(line); });
}

// A position of the old leader holds on the new one at once, and one of the new leader
// on the old one. A wait for a position does not end with the leadership.
void APositionHoldsAcrossATransfer(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    group.Write();
    const auto& a = group["a"];
    const auto old = a.Writes().Reached();
    const auto last = group.Status().last;
    // The next term begins with the entry behind this one, so the old term has none there.
    auto next = Start(group, "a", After(a, {last.term + 1U, last.index + 1U}, "PING"));
    ReplicationWritesTestAccess::AwaitRead(a.Writes());
    auto never = Start(group, "a", After(a, {last.term, last.index + 1U}, "PING"));
    assert(!Ready(next));
    Expect(group.Run(kTransfer + " TO 'b'"), Leads("b", last.term + 1U));
    AwaitLeader(group, "b");
    Expect(Finish(group, next), "+PONG\r\n");
    ExpectPart(Finish(group, never), "ERR INVALID_ARGUMENT reason=position_unknown ");
    Expect(group["b"].Run(After(a, old, LastBlock(group), 0U)), Row(group.written()));
    auto third = Start(group, "c", After(a, old, LastBlock(group)));
    Expect(Finish(group, third), Row(group.written()));

    group.Cut("a");
    group.Write();
    const auto fresh = group["b"].Writes().Reached();
    assert(fresh.term == last.term + 1U);
    auto late = Start(group, "a", After(a, fresh, LastBlock(group)));
    ReplicationWritesTestAccess::AwaitRead(a.Writes());
    group.Turn();
    assert(!Ready(late));
    group.Heal("a");
    Expect(Finish(group, late), Row(group.written()));
    ExpectSettled(group, {"a", "b", "c"});
}

// The old leader answers a read of the latest state as long as a majority follows it,
// also after its question. Once B has a majority, A can still take itself for the
// leader, and then it must not answer.
void ALatestReadDuringATransfer(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    const auto term = Term(group, "a");
    const std::string latest = "AFTER LATEST WITHIN 60000 ";
    auto attempt = Begin(group, "a", "b");
    const auto question = Question(group, "a", "b");
    auto read = Start(group, "a", latest + "GET BLOCK 1 0 FROM t");
    ReplicationWritesTestAccess::AwaitRead(group["a"].Writes());
    (void)group.Deliver("a", "c");
    group.Apply("a");
    Expect(read.get(), Row(1U));

    auto late = Start(group, "a", latest + "GET BLOCK 1 0 FROM t");
    ReplicationWritesTestAccess::AwaitRead(group["a"].Writes());
    assert(Ask(group, "a", "b", question).accepted);
    // A hears nothing of the next term.
    group.Cut("a");
    AwaitLeader(group, "b");
    group.Write();
    Expect(group.Run(latest + LastBlock(group)), Row(group.written()));
    assert(!Ready(late) && group["a"].Status().role == "leader" && Term(group, "a") == term);
    group.Heal("a");
    ExpectPart(Finish(group, late), "ERR INVALID_ARGUMENT reason=not_leader ");
    const auto result = Finish(group, attempt.result);
    assert(result.state == State::kMoved && result.leader == "b" && result.term == term + 1U);
    ExpectSettled(group, {"a", "b", "c"});
}

// A client keeps its position when the leader stops for good, and the server that
// starts again takes a later one.
void APositionHoldsAcrossAPlannedStop(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"a", "b", "c"}, written);
    group.Write();
    const auto old = group["a"].Writes().Reached();
    auto leaving = std::async(std::launch::async, [&] { group["a"].Writes().LeaveLeadership(1h); });
    Finish(group, leaving);
    const std::string next = group["b"].Status().role == "follower" ? "c" : "b";
    AwaitLeader(group, next);
    group.Kill("a");
    Expect(group[next].Run(After(group[next], old, LastBlock(group), 0U)), Row(group.written()));
    group.Write();
    const auto fresh = group[next].Writes().Reached();
    assert(fresh.term > old.term && fresh.index > old.index);
    group.Start("a");
    auto read = Start(group, "a", After(group["a"], fresh, LastBlock(group)));
    Expect(Finish(group, read), Row(group.written()));
    ExpectSettled(group, {"a", "b", "c"});
}

// ------------------------------------------------------ a leader that loses its vote

// C lost its disk for the group, came back with it and leads. Its replacement X has a
// copy now. C lets another member lead before X takes its vote.
std::uint64_t SaveReplacedLeader(const std::filesystem::path& saved) {
    JoinedGroup group;
    Form(group, 3U);
    group.Kill("c");
    group.Pass(kSilence + kBeat);
    (void)group.Ask("x", "c");
    Expect(group.Alter("REPLACE MEMBER 'c'"), "+OK\r\n");
    group.Start("c");
    group.Bring("x", "c");
    group.Write();
    group.Pass(2 * kBeat);
    const auto written = group.written();
    group.Save(saved);
    return written;
}

void HandOverBeforeTheVoteGoes(JoinedGroup& group) {
    const auto term = Term(group, "c");
    assert(group["c"].Election().WantsSuccessor());
    auto yields = std::async(std::launch::async, [&] { return group["c"].Writes().YieldLeadership(); });
    assert(Finish(group, yields));
    for (unsigned int i = 0U; i < 64U && !JoinedGroup::Serves(group["a"]) && !JoinedGroup::Serves(group["b"]); ++i)
        group.Turn();
    assert(group.Leader() != "c" && Term(group, group.Leader()) == term + 1U);
    // The next leader gives X the vote, or finishes the change that has begun.
    group.Write();
    group.Pass(kSoon);
    assert(group.Voters() == "abx" && group["c"].Status().role == "removed");
    ExpectSettled(group, {"a", "b", "x"});
}

void AReplacedLeaderHandsOver(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"c", "a", "b", "x"}, written);
    group.Write();
    assert(!group["c"].Election().WantsSuccessor() && !group["c"].Writes().YieldLeadership());
    group.Pass(kSoon);
    // It has staged nothing that would take its vote.
    assert(group.Leader() == "c" && group.Voters() == "abc" && !group.Status().members->joint());
    HandOverBeforeTheVoteGoes(group);
}

// C has the first entry of the change in its log and is elected again. It holds back
// the entry that ends its vote.
void ElectInTheMiddle(JoinedGroup& group) {
    group.Write();
    const auto before = group.Status().last;
    group.Pass(kLeaving);
    for (unsigned int i = 0U; i < 20U && group.Status().last == before; ++i) group.Pass(kBeat);
    assert(group.Status().last.index == before.index + 1U && !group.Status().members->joint());
    group.Sync("c");
    (void)group.Deliver("c", "a", false);
    group.Kill("c");
    group.Start("c");
    group.Elect("c");
    assert(group.Status().members->joint());
    group.Pass(2 * kBeat);
    assert(group.Leader() == "c" && group.Status().members->joint());
    group.Write();
}

void ALeaderInTheMiddleOfItsRemovalHandsOver(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"c", "a", "b", "x"}, written);
    ElectInTheMiddle(group);
    HandOverBeforeTheVoteGoes(group);
}

// Its patience ends while another member gets ready to lead. The entry that ends its
// vote would move the end of the log, so it comes after the handover.
void ThePatienceEndsDuringAHandover(const std::filesystem::path& saved, std::uint64_t written) {
    JoinedGroup group(saved, {"c", "a", "b", "x"}, written);
    ElectInTheMiddle(group);
    auto& election = group["c"].Election();
    assert(election.BeginHandover(Term(group, "c"), std::nullopt, {}, true).refusal.empty());
    group.Pass(kLeaving);
    assert(!election.WantsSuccessor());
    const auto before = group.Status().last.index;
    group.Write();
    assert(group.Status().last.index == before + 1U && group.Status().members->joint());
    election.EndHandover();
    group.Pass(2 * kBeat);
    assert(group["c"].Status().role == "removed" && group.Voters("c") == "abx");
    group.Elect("a");
    ExpectSettled(group, {"a", "b", "x"});
}

// B and C both lost their disks, came back with them and are to be replaced. C leads and
// A is away. If C let B lead, B would do the same, and nobody would ever leave.
void TwoReplacedVotersDoNotTakeTurns() {
    JoinedGroup group;
    Form(group, 3U);
    group.Write();
    group.Kill("c");
    group.Pass(kSilence + kBeat);
    (void)group.Ask("x", "c");
    Expect(group.Alter("REPLACE MEMBER 'c'"), "+OK\r\n");
    group.Start("c");
    group.Pass(2 * kBeat);
    {
        // On a leader that keeps its vote, a voter that is to be replaced comes last.
        const auto& election = group["a"].Election();
        const auto term = Term(group, "a");
        const std::vector<MemberIdentity> tried{group["b"].Identity()};
        assert(election.ChooseSuccessor(term, std::nullopt, {}, false).member == "b");
        assert(election.ChooseSuccessor(term, std::nullopt, tried, false).member == "c");
    }
    group.Kill("b");
    group.Pass(kSilence + kBeat);
    (void)group.Ask("y", "b");
    Expect(group.Alter("REPLACE MEMBER 'b'"), "+OK\r\n");
    group.Start("b");
    group.Pass(2 * kBeat);
    group.Elect("c");
    group.Bring("x", "c");
    group.Bring("y", "b");
    assert(group.Leader() == "c" && group.Voters() == "abc" && group.Learners() == "xy");
    group.Cut("a");
    const auto term = Term(group, "c");
    group.Pass(kSoon);
    // It gave up its vote without a wait, and nobody else led meanwhile.
    assert(group["c"].Status().role == "removed" && group.Voters("c") == "axy");
    for (const auto* const label : {"b", "c", "x", "y"}) assert(Term(group, label) == term);
    group.Heal("a");
    group.Elect("x");
    ExpectSettled(group, {"a", "x", "y"});
}

std::uint64_t SaveThree(const std::filesystem::path& saved) {
    JoinedGroup group;
    Form(group, 3U);
    group.Write();
    group.Pass(2 * kBeat);
    const auto written = group.written();
    group.Save(saved);
    return written;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        const test::ScopedTempDir three{"chunkdb-handover"};
        const auto written = SaveThree(three.path());
        AWaitingWriteLearnsTheNextLeader(three.path(), written);
        TheQuestionIsLost(three.path(), written);
        TheNextLeaderDies(three.path(), written);
        TheOldLeaderDies(three.path(), written);
        APartitionEndsTheElection(three.path(), written);
        TheTimeIsOver(three.path(), written);
        ASlowAnswerKeepsTheWritesWaiting(three.path(), written);
        ASuccessorThatIsGoneIsLeft(three.path(), written);
        ALeaderWithoutANameIsUnknown(three.path(), written);
        TwoTransfersAtOnce(three.path(), written);
        AChangeBehindAHandoverIsRefused(three.path(), written);
        AMemberThatStopsIsPassedOver(three.path(), written);
        APlannedStopHandsOver(three.path(), written);
        AStopWithoutASuccessorIsQuick(three.path(), written);
        AStopAfterATransferIsAHandover(three.path(), written);
        APositionHoldsAcrossATransfer(three.path(), written);
        ALatestReadDuringATransfer(three.path(), written);
        APositionHoldsAcrossAPlannedStop(three.path(), written);
        const test::ScopedTempDir replaced{"chunkdb-handover"};
        const auto kept = SaveReplacedLeader(replaced.path());
        AReplacedLeaderHandsOver(replaced.path(), kept);
        ALeaderInTheMiddleOfItsRemovalHandsOver(replaced.path(), kept);
        ThePatienceEndsDuringAHandover(replaced.path(), kept);
        TwoReplacedVotersDoNotTakeTurns();
        return 0;
    }
    ATransferMovesTheLeadership();
    TheBestMemberIsChosen();
    WhatCannotLeadIsRefused();
    NoWriteIsLostOrMadeTwice();
    AcknowledgedPositionsGoAlong();
    AMemberThatChangesATableIsWaitedFor();
    ASlowMemberLeavesTimeForAnother();
    TheFirstMessagesDoNotWait();
    AChangeOfTheLeaderHasALimit();
    AnIndexBuildEndsWithTheLeadership();
    return 0;
}
