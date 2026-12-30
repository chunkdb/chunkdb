// AFTER before a statement and the positions of replies on the members of a
// replication group (docs/design/READ_POSITIONS.md).
//
// The group of replication_cluster.hpp runs step by step, so a statement that
// waits does so until the test delivers what it needs.

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_reads.hpp"
#include "replication_writes.hpp"
#include "statement_control.hpp"
#include "test_utils.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
    static void AwaitRead(const ReplicationWrites& writes) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (!writes.reads_->any()) {
            assert(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }
    }
    static bool AnyRead(const ReplicationWrites& writes) { return writes.reads_->any(); }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using Waits = ReplicationWritesTestAccess;

// A reply without its attribute, and what that said.
struct Positioned {
    std::string position{};
    std::uint64_t index = 0U;
    std::string reply{};
};

Positioned Split(const std::string& reply) {
    std::string_view rest = reply;
    const auto line = [&] {
        const auto end = rest.find("\r\n");
        assert(end != std::string_view::npos);
        const auto text = rest.substr(0U, end);
        rest.remove_prefix(end + 2U);
        return std::string(text);
    };
    Expect(line(), "|2");
    Expect(line(), "$8");
    Expect(line(), "position");
    (void)line();
    Positioned result;
    result.position = line();
    Expect(line(), "$14");
    Expect(line(), "position_index");
    result.index = Revision(line());
    result.reply = std::string(rest);
    return result;
}

// Logs in again and asks for positions.
void AskForPositions(Session& session) {
    session.state = SessionState{};
    const auto hello = session.engine->Execute(session.state, "HELLO 3 WITH positions=true\r\n");
    assert(hello.starts_with('%'));
    ExpectPart(hello, "$9\r\npositions\r\n#t\r\n");
    ExpectPart(hello, "$14\r\nread_positions\r\n");
}

std::string After(const std::string& position, const std::string& statement, unsigned int within = 60000U) {
    return "AFTER POSITION '" + position + "' WITHIN " + std::to_string(within) + ' ' + statement;
}

std::string TestPosition(DirectoryLogPosition entry) { return FormatReadPosition({kTestGroupId, entry}); }

std::future<std::string> Start(Session& session, const std::string& line) {
    return std::async(std::launch::async, [&session, line] { return session.Run(line); });
}

void ExpectWaiting(const std::future<std::string>& reply) { assert(reply.wait_for(0s) != std::future_status::ready); }

std::string RefusedPosition(std::string_view text) {
    try {
        (void)ParseReadPosition(text);
    } catch (const TableArgumentError& error) {
        return error.reason();
    }
    return {};
}

void ThePositionText() {
    const std::string group(kTestGroup);
    const ReadPosition position{kTestGroupId, {3U, 17U}};
    Expect(FormatReadPosition(position), "1:" + group + ":3:17");
    assert(ParseReadPosition(FormatReadPosition(position)) == position);
    assert((ParseReadPosition("1:" + group + ":0:0") == ReadPosition{kTestGroupId, {}}));
    // A later version can have any other fields.
    for (const auto* text : {"2", "2:", "0:x", "2:anything:else", "18446744073709551615:x"})
        Expect(RefusedPosition(text), "position_version");
    Expect(RefusedPosition("2:" + group + ":3:17"), "position_version");
    for (const auto* text : {"", "1", "x", "1:abc:3:17"}) Expect(RefusedPosition(text), "position_invalid");
    Expect(RefusedPosition(group + ":3:17"), "position_invalid");
    Expect(RefusedPosition(":" + group + ":3:17"), "position_invalid");
    for (const auto* fields : {"", ":3", ":3:", ":3:17:", ":3:17:4", ":-3:17", ":0:17", ":3:0"})
        Expect(RefusedPosition("1:" + group + fields), "position_invalid");

    const std::string line = "after position '1:" + group + ":3:17' within 20 GET BLOCK 0 0 FROM t\r\n";
    const auto prefix = TakeReadPrefix(line);
    assert(prefix.requirement.position == position && prefix.requirement.within == 20ms);
    Expect(line.substr(prefix.bytes), " GET BLOCK 0 0 FROM t\r\n");
    const auto latest = TakeReadPrefix("AFTER LATEST PING");
    assert(!latest.requirement.position && latest.requirement.within == kDefaultReadWait);
    for (const auto* bad : {"AFTER", "AFTER PING", "AFTER POSITION PING", "AFTER POSITION $1 PING",
             "AFTER LATEST WITHIN PING", "AFTER LATEST WITHIN -1 PING", "AFTER LATEST WITHIN 60001 PING"}) {
        bool refused = false;
        try {
            (void)TakeReadPrefix(bad);
        } catch (const cql::ParseError&) {
            refused = true;
        }
        assert(refused);
    }
}

// Only a session that asks sees anything new.
void ASessionLearnsPositions() {
    Cluster group;
    group.Elect(0U, 1U);
    Session plain(group.catalogs[0]);
    Session asking(group.catalogs[0]);
    AskForPositions(asking);
    Expect(plain.Run("PING"), "+PONG\r\n");
    (void)Revision(group.Write(0U, 1U, plain, "SET BLOCK 0 0 IN t n = 2"));

    const auto write = Split(group.Write(0U, 1U, asking, "SET BLOCK 0 0 IN t n = 3"));
    (void)Revision(write.reply);
    const auto committed = group[0].Status().committed;
    Expect(write.position, TestPosition(committed));
    assert(write.index == committed.index);
    // Reads, errors and writes that change nothing cover what they have seen.
    const auto read = Split(asking.Run("GET BLOCK 0 0 FROM t"));
    Expect(read.reply, Row(3U));
    assert(read.position == write.position);
    // Such a write asks a quorum first, so it needs the pump too.
    const auto refused = Split(group.Write(0U, 1U, asking, "SET BLOCK 0 0 IN t n = 4 IF VERSION 1"));
    ExpectPart(refused.reply, "VERSION_MISMATCH");
    assert(refused.position == write.position);
    const auto same = Split(group.Write(0U, 1U, asking, "SET BLOCK 0 0 IN t n = 3"));
    (void)Revision(same.reply);
    assert(same.position == write.position);
    Expect(plain.Run("GET BLOCK 0 0 FROM t"), Row(3U));
    // A server takes large replies in slices, here of a few bytes.
    for (const auto* line : {"GET CHUNK 0 0 FROM t", "GET AREA 0 0 TO 1 1 FROM t", "SCAN CHUNKS FROM t"}) {
        std::unique_ptr<ReplyContinuation> rest;
        auto sliced = asking.engine->Execute(asking.state, std::string(line) + "\r\n", {}, &rest);
        assert(sliced.empty() && rest);
        const auto size = rest->encoded_size();
        while (rest) {
            sliced += rest->Next(7U);
            if (rest->done()) rest.reset();
        }
        assert(sliced.size() == size);
        const auto whole = Split(sliced);
        Expect(whole.reply, plain.Run(line));
        assert(whole.position == write.position);
    }

    // It works on the member that gave it, at once.
    Expect(plain.Run(After(write.position, "GET BLOCK 0 0 FROM t", 0U)), Row(3U));
}

// C lacks a write that A and B acknowledged.
void AFollowerWaitsUntilItIsThere() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session writer(group.catalogs[0]);
    AskForPositions(writer);
    Session reader(group.catalogs[2]);
    Session other(group.catalogs[2]);
    const auto write = Split(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 7"));
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    const auto late = reader.Run(After(write.position, "GET BLOCK 0 0 FROM t", 0U));
    ExpectPart(late, "-ERR TIMEOUT reason=position_timeout applied=false applied_index=" +
        std::to_string(group.Writes(2U).Applied()) + " ");
    ExpectPart(reader.Run(After(write.position, "GET BLOCK 0 0 FROM t", 5U)), "reason=position_timeout");
    assert(!Waits::AnyRead(group.Writes(2U)));

    auto waiting = Start(reader, After(write.position, "GET BLOCK 0 0 FROM t"));
    Waits::AwaitRead(group.Writes(2U));
    // Another session of this member goes on, with the older state.
    Expect(other.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    // The entry in the log is not enough: the tables have to follow.
    assert(group.Deliver(0U, 2U));
    ExpectWaiting(waiting);
    group.CatchUp(0U, 2U);
    Expect(waiting.get(), Row(7U));
    assert(!Waits::AnyRead(group.Writes(2U)));
}

void EveryWaitEnds() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const auto last = group[0].Status().last;
    const auto beyond = TestPosition({last.term, last.index + 5U});
    const auto line = After(beyond, "GET BLOCK 0 0 FROM t");
    const auto wait = [&](std::size_t member, const std::function<void()>& end) {
        Session session(group.catalogs[member]);
        auto reply = Start(session, line);
        Waits::AwaitRead(group.Writes(member));
        ExpectWaiting(reply);
        end();
        auto text = reply.get();
        assert(!Waits::AnyRead(group.Writes(member)));
        return text;
    };
    {
        Session session(group.catalogs[2]);
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        auto reply = std::async(std::launch::async, [&] {
            const ScopedStatementControl scope(&control);
            return session.Run(line);
        });
        Waits::AwaitRead(group.Writes(2U));
        assert(control.RequestStop(StatementStopReason::kCancelled));
        ExpectPart(reply.get(), "-ERR CANCELLED applied=false");
        assert(!Waits::AnyRead(group.Writes(2U)));
    }
    // The group takes B out, and B hears of it.
    ExpectPart(wait(1U, [&] {
        assert(group[1].NoteRemoved());
        (void)group.Writes(1U).Step();
    }), "INVALID_ARGUMENT reason=replication_fenced");
    ExpectPart(wait(2U, [&] {
        group[2].Fence();
        (void)group.Writes(2U).Step();
    }), "INVALID_ARGUMENT reason=replication_fenced");
    // The end of the server.
    ExpectPart(wait(0U, [&] { group.Writes(0U).Stop(); }), "INVALID_ARGUMENT reason=replication_fenced");
    Session after(group.catalogs[0]);
    ExpectPart(after.Run(line), "INVALID_ARGUMENT reason=replication_fenced");
}

// B leads after a write that it acknowledged with A. C never saw that write.
void ANewLeaderKeepsTheRule() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session writer(group.catalogs[0]);
    AskForPositions(writer);
    const auto write = Split(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 8"));
    Session third(group.catalogs[2]);
    auto waiting = Start(third, After(write.position, "GET BLOCK 0 0 FROM t"));
    Waits::AwaitRead(group.Writes(2U));
    group.Elect(1U, 2U);
    group.CatchUp(1U, 2U);
    Expect(waiting.get(), Row(8U));
    Session second(group.catalogs[1]);
    Expect(second.Run(After(write.position, "GET BLOCK 0 0 FROM t", 0U)), Row(8U));
}

// A staged an entry that nobody else has. B leads and uses its index again.
// A position of the cut entry never came from a reply, and no member takes the
// new entry for it.
void ACutEntryIsNoPosition() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    Session old(group.catalogs[0]);
    AskForPositions(old);
    auto lost = Start(old, "SET BLOCK 0 0 IN t n = 40");
    group.AwaitPending(0U, 1U);
    assert(group[0].SyncLog());
    const auto cut = group[0].Status().last;
    const auto line = After(TestPosition(cut), "GET BLOCK 0 0 FROM t");
    Session third(group.catalogs[2]);
    auto waiting = Start(third, line);
    Waits::AwaitRead(group.Writes(2U));

    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    AskForPositions(next);
    const auto kept = Split(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 41"));
    assert(kept.index > cut.index);
    group.CatchUp(1U, 2U);
    group.CatchUp(1U, 0U);
    ExpectPart(waiting.get(), "INVALID_ARGUMENT reason=position_unknown");
    // The unknown outcome names only what was committed.
    const auto unknown = Split(lost.get());
    ExpectPart(unknown.reply, "OUTCOME_UNKNOWN");
    assert(unknown.position != TestPosition(cut));
    for (std::size_t i = 0U; i < 3U; ++i) {
        Session session(group.catalogs[i]);
        ExpectPart(session.Run(line), "INVALID_ARGUMENT reason=position_unknown");
        Expect(session.Run(After(kept.position, "GET BLOCK 0 0 FROM t", 0U)), Row(41U));
        Expect(session.Run(After(unknown.position, "GET BLOCK 0 0 FROM t", 0U)), Row(41U));
    }
}

void LatestNeedsAnAnswerFromAfterwards() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session leader(group.catalogs[0]);
    Session follower(group.catalogs[1]);
    ExpectPart(follower.Run("AFTER LATEST GET BLOCK 0 0 FROM t"),
        "INVALID_ARGUMENT reason=not_leader leader_id=a leader_endpoint=chunks://a.example:4242/ ");
    ExpectPart(leader.Run("AFTER LATEST WITHIN 0 GET BLOCK 0 0 FROM t"), "INVALID_ARGUMENT reason=no_quorum");

    // B answers before the read begins, and the answer arrives afterwards.
    const auto before = group[0].Request(Id("b")).value();
    const auto answer = group[1].Receive(Id("a"), group[0].instance, before);
    assert(answer.accepted);
    auto read = Start(leader, "AFTER LATEST WITHIN 60000 GET BLOCK 0 0 FROM t");
    Waits::AwaitRead(group.Writes(0U));
    group[0].Observe(Id("b"), before, answer);
    (void)group.Writes(0U).Step();
    std::this_thread::yield();
    ExpectWaiting(read);
    assert(Waits::AnyRead(group.Writes(0U)));
    assert(group.Deliver(0U, 1U));
    (void)group.Writes(0U).Step();
    Expect(read.get(), Row(1U));
}

// The applying thread can be busy with a disk or a table when the answer
// comes. Nobody steps the leader here.
void AnAnswerCountsWithoutTheApplyingThread() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session leader(group.catalogs[0]);
    // Whoever brought the answer looks at the waiting reads.
    auto read = Start(leader, "AFTER LATEST WITHIN 60000 GET BLOCK 0 0 FROM t");
    Waits::AwaitRead(group.Writes(0U));
    assert(group.Deliver(0U, 1U));
    Expect(read.get(), Row(1U));
    // Even if nobody does, the end of the wait finds it.
    read = Start(leader, "AFTER LATEST WITHIN 3000 GET BLOCK 0 0 FROM t");
    Waits::AwaitRead(group.Writes(0U));
    const auto request = group[0].Request(Id("b")).value();
    group[0].Observe(Id("b"), request, group[1].Receive(Id("a"), group[0].instance, request));
    Expect(read.get(), Row(1U));
}

// Two of five are no quorum, however often the second one answers.
void OneAnswerOfFourIsNotEnough() {
    Cluster group(5U);
    group.now = group[0].Status().deadline;
    group[0].Tick();
    assert(group.Deliver(0U, 1U) && group.Deliver(0U, 2U) && group[0].Status().role == "leader");
    for (unsigned int i = 0U; i < 8U && group.Writes(0U).ServingTerm() == 0U; ++i) {
        (void)group[0].SyncLog();
        (void)group.Deliver(0U, 1U);
        (void)group.Deliver(0U, 2U);
        while (group.Writes(0U).Step()) {}
    }
    assert(group.Writes(0U).ServingTerm() != 0U);
    Session leader(group.catalogs[0]);
    std::shared_ptr<ReadTicket> ticket;
    const ReadRequirement latest{.position = {}, .within = 60s};
    assert(!leader.engine->AdmitRead(ticket, latest, {}) && ticket);
    for (unsigned int i = 0U; i < 3U; ++i) {
        assert(group.Deliver(0U, 1U));
        (void)group.Writes(0U).Step();
        assert(!leader.engine->AdmitRead(ticket, latest, {}) && ticket && !ticket->Confirmed());
    }
    assert(group.Deliver(0U, 2U));
    (void)group.Writes(0U).Step();
    assert(!leader.engine->AdmitRead(ticket, latest, {}) && !ticket);
}

void ASingleVoterIsAQuorum() {
    Cluster group(1U);
    group.now = group[0].Status().deadline;
    group[0].Tick();
    while (group[0].SyncLog()) {}
    while (group.Writes(0U).Step()) {}
    Session session(group.catalogs[0]);
    Expect(session.Run("AFTER LATEST WITHIN 0 GET BLOCK 0 0 FROM t"), Row(1U));
}

// The others elected B, and A has not heard of it.
void ADeposedLeaderDoesNotKnowTheLatest() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    (void)Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 9"));
    Session old(group.catalogs[0]);
    assert(group[0].Status().role == "leader");
    Expect(old.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    ExpectPart(old.Run("AFTER LATEST WITHIN 5 GET BLOCK 0 0 FROM t"), "INVALID_ARGUMENT reason=no_quorum");

    auto read = Start(old, "AFTER LATEST WITHIN 60000 GET BLOCK 0 0 FROM t");
    Waits::AwaitRead(group.Writes(0U));
    // The answers of the others refuse its term.
    (void)group.Deliver(0U, 2U);
    (void)group.Writes(0U).Step();
    ExpectPart(read.get(), "INVALID_ARGUMENT reason=not_leader");

    auto latest = Start(next, "AFTER LATEST WITHIN 60000 GET BLOCK 0 0 FROM t");
    Waits::AwaitRead(group.Writes(1U));
    assert(group.Deliver(1U, 2U));
    (void)group.Writes(1U).Step();
    Expect(latest.get(), Row(9U));
}

void ARestartKeepsTheRule() {
    Cluster group;
    group.Elect(0U, 1U);
    Session writer(group.catalogs[0]);
    AskForPositions(writer);
    const auto write = Split(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 10"));
    group.Crash(1U);
    Session reader(group.catalogs[1]);
    auto read = Start(reader, After(write.position, "GET BLOCK 0 0 FROM t"));
    group.CatchUp(0U, 1U);
    Expect(read.get(), Row(10U));
    // The restarted member no longer has the terms from before its start, and
    // still refuses a term that is too high.
    AskForPositions(reader);
    const auto seen = Split(reader.Run("GET BLOCK 0 0 FROM t"));
    const auto entry = ParseReadPosition(seen.position).entry;
    ExpectPart(Split(reader.Run("PING")).reply, "PONG");
    Session plain(group.catalogs[1]);
    ExpectPart(plain.Run(After(TestPosition({entry.term + 1U, 1U}), "PING", 0U)), "reason=position_unknown");
}

void APositionNamesItsGroup() {
    Cluster group;
    group.Elect(0U, 1U);
    Session member(group.catalogs[0]);
    auto other = kTestGroupId;
    other.back() ^= 1U;
    const auto foreign = After(FormatReadPosition({other, {1U, 1U}}), "GET BLOCK 0 0 FROM t");
    ExpectPart(member.Run(foreign), "INVALID_ARGUMENT reason=position_group");
    ExpectPart(member.Run(After("2:x", "GET BLOCK 0 0 FROM t")), "INVALID_ARGUMENT reason=position_version");
    ExpectPart(member.Run(After("x", "GET BLOCK 0 0 FROM t")), "INVALID_ARGUMENT reason=position_invalid");

    // A standalone server has one state, and no positions.
    const test::ScopedTempDir temp{"chunkdb-reads"};
    CatalogConfig config;
    config.data_dir = temp.path() / "alone";
    Session alone(std::make_shared<TableCatalog>(config));
    AskForPositions(alone);
    Expect(alone.Run("CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n");
    (void)Revision(alone.Run("SET BLOCK 0 0 IN t n = 1"));
    Expect(alone.Run("AFTER LATEST GET BLOCK 0 0 FROM t"), Row(1U));
    ExpectPart(alone.Run(foreign), "INVALID_ARGUMENT reason=position_group");
    ExpectPart(alone.Run("AFTER LATEST"), "SYNTAX");
    ExpectPart(alone.Run("AFTER LATEST SHOW CONNECTIONS"), "SYNTAX");
    ExpectPart(alone.Run("AFTER LATEST AFTER LATEST PING"), "SYNTAX");
    alone.Close();
}

void ATransactionTakesItAtBegin() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session writer(group.catalogs[0]);
    AskForPositions(writer);
    const auto write = Split(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 11"));
    Session reader(group.catalogs[2]);
    ExpectPart(reader.Run(After(write.position, "BEGIN READ ONLY", 0U)), "reason=position_timeout");
    assert(!reader.state.transaction);
    auto begin = Start(reader, After(write.position, "BEGIN READ ONLY"));
    Waits::AwaitRead(group.Writes(2U));
    group.CatchUp(0U, 2U);
    Expect(begin.get(), "+OK\r\n");
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(11U));
    // Its snapshot does not move any more.
    ExpectPart(reader.Run(After(write.position, "GET BLOCK 0 0 FROM t", 0U)), "reason=position_in_transaction");
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(11U));
    Expect(reader.Run("COMMIT"), "_\r\n");

    // The position is no part of what an ID compares.
    Session repeat(group.catalogs[0]);
    const auto commit = [&](const std::string& position) {
        Expect(repeat.Run(After(position, "BEGIN ID $1", 0U), {"once"}), "+OK\r\n");
        Expect(repeat.Run("SET BLOCK 1 0 IN t n = 12"), "_\r\n");
        return group.Write(0U, 1U, repeat, "COMMIT");
    };
    const auto first = commit(write.position);
    const auto later = Split(group.Write(0U, 1U, writer, "SET BLOCK 2 0 IN t n = 13"));
    Expect(commit(later.position), first);
}

// While a table changes, the writes of other tables are acknowledged before the
// applied position passes them. Their positions must still cover them.
void AWriteBesideATableChangeIsCovered() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    AskForPositions(writer);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 40 0 IN t n = 1"));
    (void)Revision(group.Write(0U, 1U, s, "DELETE BLOCK 40 0 FROM t"));
    std::promise<void> reached;
    std::promise<void> release;
    group.Writes(0U).SetTableChangeHookForTests([&](const std::string&) {
        reached.set_value();
        release.get_future().wait();
    });
    auto compact = Start(s, "COMPACT TOMBSTONES t BEFORE 18446744073709551615");
    const auto held = reached.get_future();
    while (held.wait_for(0s) != std::future_status::ready) {
        (void)group[0].SyncLog();
        if (group[0].Status().last != group[0].Status().committed) (void)group.Deliver(0U, 1U);
        (void)group.Writes(0U).Step();
        std::this_thread::yield();
    }
    const auto write = Split(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN other n = 14"));
    assert(write.index > group.Writes(0U).Applied());
    Session here(group.catalogs[0]);
    auto read = Start(here, After(write.position, "GET BLOCK 0 0 FROM other"));
    Waits::AwaitRead(group.Writes(0U));
    ExpectWaiting(read);
    release.set_value();
    (void)Revision(compact.get());
    Expect(read.get(), Row(14U));
    group.Writes(0U).SetTableChangeHookForTests({});
    group.CatchUp(0U, 2U);
    Session third(group.catalogs[2]);
    Expect(third.Run(After(write.position, "GET BLOCK 0 0 FROM other", 0U)), Row(14U));
}

// Changes of names and features have positions, although no table gets a revision
// from them. C finds the table under its new name once the wait is over.
void AChangeOfNamesHasItsPosition() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session writer(group.catalogs[0]);
    AskForPositions(writer);
    Session reader(group.catalogs[2]);
    (void)Split(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN other n = 6"));
    group.CatchUp(0U, 2U);
    struct Change {
        std::string line;
        std::string read;
        std::string reply;
    };
    for (const auto& change : {Change{"ALTER TABLE t RENAME TO moved", "GET BLOCK 0 0 FROM moved", Row(1U)},
             Change{"SWAP TABLES moved, other", "GET BLOCK 0 0 FROM other", Row(1U)},
             Change{"ENABLE FEATURE 'secondary_indexes'", "GET BLOCK 0 0 FROM moved", Row(6U)}}) {
        const auto done = Split(group.Write(0U, 1U, writer, change.line));
        Expect(done.reply, "+OK\r\n");
        Expect(done.position, TestPosition(group[0].Status().last));
        auto waiting = Start(reader, After(done.position, change.read));
        Waits::AwaitRead(group.Writes(2U));
        ExpectWaiting(waiting);
        group.CatchUp(0U, 2U);
        Expect(waiting.get(), change.reply);
    }
}

// CREATE INDEX answers after the log has the index and the table shows it.
void AnIndexHasItsPosition() {
    Cluster group(1U, 0U, {"ENABLE FEATURE 'secondary_indexes'"});
    group.now = group[0].Status().deadline;
    group[0].Tick();
    while (group[0].SyncLog()) {}
    while (group.Writes(0U).Step()) {}
    Session session(group.catalogs[0]);
    AskForPositions(session);
    for (const std::string line : {"CREATE INDEX idx ON t (n)", "DROP INDEX idx ON t"}) {
        const auto before = group[0].Status().last;
        auto reply = Start(session, line);
        while (reply.wait_for(0s) != std::future_status::ready) {
            (void)group[0].SyncLog();
            (void)group.Writes(0U).Step();
            std::this_thread::yield();
        }
        const auto done = Split(reply.get());
        Expect(done.reply, "+OK\r\n");
        assert(done.index == before.index + 1U && group.Writes(0U).Applied() == done.index);
        Expect(done.position, TestPosition(group[0].Status().last));
    }
}

// The directory that C waits for ends the wait. A statement that waited inside
// the publication gate would hold up that installation.
void AnInstallationEndsAWait() {
    Cluster group;
    group.options.retain_bytes = 512U;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session writer(group.catalogs[0]);
    AskForPositions(writer);
    (void)group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 30");
    (void)group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN words w = 'copied'");
    const auto write = Split(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN other n = 31 ID $1", {"copied"}));
    Session reader(group.catalogs[2]);
    auto read = Start(reader, After(write.position, "GET BLOCK 0 0 FROM other"));
    Waits::AwaitRead(group.Writes(2U));
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    TakeDirectory(group, 0U);
    Expect(read.get(), Row(31U));
}

// The calls of the server, which keeps no thread for a statement that waits.
void AServerGivesItsWorkerBack() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session writer(group.catalogs[0]);
    AskForPositions(writer);
    const auto write = Split(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 15"));
    Session reader(group.catalogs[2]);
    auto& engine = *reader.engine;

    // The table is not here yet. That refuses nothing before the wait is over.
    const auto line = After(write.position, "SET BLOCK 0 0 IN later n = $1") + "\r\n";
    const auto plan = engine.PlanPayload(reader.state, line);
    assert(plan.plan == CommandEngine::PayloadPlan::kParameters && plan.after && plan.parameter_limits.size() == 1U);
    Expect(line.substr(plan.after_bytes), " SET BLOCK 0 0 IN later n = $1\r\n");
    // What no table decides keeps its limit.
    const auto limits = engine.PlanPayload(reader.state,
        After(write.position, "SET BLOCK 0 0 IN later n = $1 PUBLISH 'c' $2 TAG $3 ID $4") + "\r\n").parameter_limits;
    assert(limits.size() == 4U && limits[0] > kMaxFeedMessageBytes && limits[1] == kMaxFeedMessageBytes &&
        limits[2] == 256U && limits[3] == 64U);
    // A member that has the position has the tables too.
    const auto here = After(TestPosition({}), "SET BLOCK 0 0 IN t n = $1") + "\r\n";
    assert(engine.PlanPayload(reader.state, here).parameter_limits.at(0U) == 8U);
    const auto absent = engine.PlanPayload(reader.state,
        After(TestPosition({}), "SET BLOCK 0 0 IN later n = $1") + "\r\n");
    assert(absent.plan == CommandEngine::PayloadPlan::kDiscard && !absent.after);
    const auto refused = engine.PlanPayload(reader.state, "AFTER NOTHING SET BLOCK 0 0 IN t n = $1\r\n");
    assert(refused.plan == CommandEngine::PayloadPlan::kDiscard && !refused.after && refused.frame_count == 1U);
    ExpectPart(refused.reject_response, "SYNTAX");
    assert(!engine.PlanPayload(reader.state, "GET BLOCK 0 0 FROM t\r\n").after);

    std::atomic<unsigned int> notified{0U};
    const auto notify = [&] { ++notified; };
    std::shared_ptr<ReadTicket> ticket;
    assert(!engine.AdmitRead(ticket, *plan.after, notify) && ticket && !ticket->done());
    // Its owner leaves, for example because the client is gone.
    ticket.reset();
    assert(!Waits::AnyRead(group.Writes(2U)));
    assert(!engine.AdmitRead(ticket, *plan.after, notify) && ticket);
    assert(!engine.AdmitRead(ticket, *plan.after, notify) && ticket && notified.load() == 0U);
    group.CatchUp(0U, 2U);
    assert(ticket->done() && notified.load() == 1U);
    assert(!engine.AdmitRead(ticket, *plan.after, notify) && !ticket);
    assert(!engine.AdmitRead(ticket, *plan.after, notify) && !ticket && notified.load() == 1U);
}

}  // namespace

int main() {
    ThePositionText();
    ASessionLearnsPositions();
    AFollowerWaitsUntilItIsThere();
    EveryWaitEnds();
    ANewLeaderKeepsTheRule();
    ACutEntryIsNoPosition();
    LatestNeedsAnAnswerFromAfterwards();
    AnAnswerCountsWithoutTheApplyingThread();
    OneAnswerOfFourIsNotEnough();
    ASingleVoterIsAQuorum();
    ADeposedLeaderDoesNotKnowTheLatest();
    ARestartKeepsTheRule();
    APositionNamesItsGroup();
    ATransactionTakesItAtBegin();
    AWriteBesideATableChangeIsCovered();
    AChangeOfNamesHasItsPosition();
    AnIndexHasItsPosition();
    AnInstallationEndsAWait();
    AServerGivesItsWorkerBack();
    return 0;
}
