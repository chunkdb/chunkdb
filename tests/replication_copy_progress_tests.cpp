// How far a member is with its copy of the leader's directory: what it says itself, what
// the leader knows of it, and when the copy counts as one that moves.

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "chunk_connection.hpp"
#include "chunkdb/table_catalog.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_joined_group.hpp"
#include "replication_push.hpp"
#include "replication_transfer.hpp"
#include "replication_tree.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;

const ReplicationPushValue& Get(const ReplicationPushValue& map, std::string_view key) {
    assert(map.type == '%');
    for (std::size_t i = 0U; i < map.items.size(); i += 2U)
        if (map.items[i].text == key) return map.items[i + 1U];
    Expect("no field", key);
    std::abort();
}

// A copy as `state bytes/total_bytes files/total_files failed_tries idle_ms`, with a
// question mark for what is not known, or `none`.
std::string Text(const ReplicationPushValue& at) {
    const auto& copy = Get(at, "copy");
    if (copy.type == '_') return "none";
    const auto number = [&](std::string_view key) {
        const auto& value = Get(copy, key);
        if (value.type == '_') return std::string("?");
        assert(value.type == ':' || value.type == '(');
        return std::to_string(value.unsigned_value);
    };
    return std::string(Get(copy, "state").text) + " " + number("bytes") + "/" + number("total_bytes") + " " +
        number("files") + "/" + number("total_files") + " " + number("failed_tries") + " " + number("idle_ms");
}
std::string Own(const std::string& wire) { return Text(DecodeReplicationValue(wire)); }
// What a leader says about the member at `position` in its list.
std::string Known(const std::string& wire, std::size_t position) {
    return Text(Get(DecodeReplicationValue(wire), "progress").items.at(position));
}

// A leads with B, and its log does not reach back to what C has.
class Copies {
  public:
    Copies() {
        group.options.retain_bytes = 1U;
        for (const std::size_t i : {0U, 1U}) group.Open(i);
        group.Elect(0U, 1U);
        Session session(group.catalogs[0]);
        for (const auto* const n : {"5", "6"})
            (void)Revision(group.Write(0U, 1U, session, std::string("SET BLOCK 0 0 IN t n = ") + n));
    }
    void Offer() {
        group.Writes(0U).MakeAppliedDurable();
        for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
        assert(group[2].WantedDirectory());
    }
    // B keeps the leader in office.
    void Pass(std::chrono::milliseconds time) {
        while (time > 0ms) {
            const auto step = std::min<std::chrono::milliseconds>(time, kReplicationHeartbeat);
            group.now += step;
            time -= step;
            (void)group.Deliver(0U, 1U);
        }
    }
    std::string Show(std::size_t member) const {
        Session session(group.catalogs[member]);
        return session.Run("SHOW REPLICATION GROUP");
    }
    [[nodiscard]] std::string C() const { return Own(Show(2U)); }
    [[nodiscard]] std::string OfC() const { return Known(Show(0U), 1U); }
    // One try of C, as the thread of chunkdb_server makes it.
    void Try(const std::function<void(const ReplicationTree&, const ReplicationTreeProgress&)>& watch,
        const std::function<void()>& staged = {}) {
        PeerSession peer(group, 0U);
        const ReplicationQuery query = [&](std::string_view statement) { return peer.Query(statement); };
        const auto wanted = group[2].WantedDirectory().value();
        const auto receive = [&] {
            auto observed = wanted.position.index;
            return ReceiveReplicationSnapshot(group.Group(2U).membership, query, wanted.term, observed);
        };
        std::optional<ReceivedSnapshot> snapshot;
        try {
            snapshot.emplace(receive());
        } catch (const ReplicationCopyPending&) {
            group.Writes(0U).MakeCopy();
            snapshot.emplace(receive());
        }
        group.catalogs[2]->InstallElectionDirectory(wanted, *snapshot,
            [&](const ReplicationTree& tree, const TableNamespace& names) {
                StageTreeFromPeer(group.Path(2U), query, tree, names, [&](const ReplicationTreeProgress& progress) {
                    group[2].NoteCopied(progress);
                    watch(tree, progress);
                });
                if (staged) staged();
            });
    }

    Cluster group;
};

void AFollowerSaysHowFarItsCopyIs() {
    Copies copies;
    auto& c = copies.group[2];
    Expect(copies.C(), "none");
    Expect(copies.OfC(), "none");
    copies.Offer();
    Expect(copies.C(), "waiting 0/? 0/? 0 0");
    copies.Pass(700ms);
    // The leader makes its own copy first, and a try can fail before it has one byte.
    c.NoteCopyPreparing();
    Expect(copies.C(), "preparing 0/? 0/? 0 700");
    c.NoteCopyFailed();
    Expect(copies.C(), "waiting 0/? 0/? 1 700");
    // The leader learns it with the next receipt and counts on from there.
    (void)copies.group.Deliver(0U, 2U);
    Expect(copies.OfC(), "waiting 0/? 0/? 1 700");
    copies.Pass(300ms);
    Expect(copies.OfC(), "waiting 0/? 0/? 1 1000");

    // The connection of the first try ends after its first bytes.
    std::string cut;
    std::uint64_t total = 0U;
    std::uint64_t files = 0U;
    ReplicationTreeProgress reached;
    const auto numbers = [&](const ReplicationTreeProgress& progress) {
        return std::to_string(progress.bytes) + "/" + std::to_string(total) + " " + std::to_string(progress.files) +
            "/" + std::to_string(progress.total_files);
    };
    bool failed = false;
    try {
        copies.Try([&](const ReplicationTree& tree, const ReplicationTreeProgress& progress) {
            total = tree.content_bytes;
            files = progress.total_files;
            assert(progress.bytes <= total && progress.files <= files && files != 0U);
            // The leader has prepared its copy, so this one has just begun.
            Expect(copies.C(), "copying " + numbers(progress) + " 1 0");
            if (progress.bytes == 0U && progress.files == 0U) return;
            cut = numbers(progress);
            reached = progress;
            throw std::runtime_error("cut");
        });
    } catch (const std::runtime_error& error) {
        Expect(error.what(), "cut");
        failed = true;
    }
    assert(failed && !cut.empty());
    c.NoteCopyFailed();
    copies.Pass(400ms);
    Expect(copies.C(), "waiting " + cut + " 2 400");

    // The next one begins with what the first one left, and that is no movement. It ends
    // there too.
    bool again = false;
    failed = false;
    try {
        copies.Try([&](const ReplicationTree&, const ReplicationTreeProgress& progress) {
            const bool further = progress.bytes > reached.bytes || progress.files > reached.files;
            if (further) {
                reached = progress;
                throw std::runtime_error("cut");
            }
            again = again || progress.bytes != 0U || progress.files != 0U;
            Expect(copies.C(), "copying " + numbers(progress) + " 2 400");
        });
    } catch (const std::runtime_error& error) {
        Expect(error.what(), "cut");
        failed = true;
    }
    assert(failed && again);
    c.NoteCopyFailed();
    copies.Pass(300ms);

    // The last one has everything. While it waits for its turn to switch, both say so.
    std::uint64_t last = 0U;
    bool moved = false;
    const std::string complete = std::to_string(total) + "/" + std::to_string(total) + " " + std::to_string(files) + "/" +
        std::to_string(files);
    copies.Try([&](const ReplicationTree& tree, const ReplicationTreeProgress& progress) {
        assert(tree.content_bytes == total && progress.total_files == files && progress.bytes >= last);
        last = progress.bytes;
        moved = moved || progress.bytes > reached.bytes || progress.files > reached.files;
    }, [&] {
        const auto want = "copying " + complete + " 3 " + (moved ? "0" : "300");
        Expect(copies.C(), want);
        (void)copies.group.Deliver(0U, 2U);
        Expect(copies.OfC(), want);
    });
    Expect(copies.C(), "none");
    (void)copies.group.Deliver(0U, 2U);
    Expect(copies.OfC(), "none");

    // The next copy has numbers of its own.
    {
        Session session(copies.group.catalogs[0]);
        for (const auto* const n : {"7", "8"})
            (void)Revision(copies.group.Write(0U, 1U, session, std::string("SET BLOCK 0 0 IN t n = ") + n));
    }
    copies.Offer();
    Expect(copies.C(), "waiting 0/? 0/? 0 0");
}

// A statement on C runs when all the tables are there. The switch waits for it.
void ARunningStatementHoldsUpTheSwitch() {
    Copies copies;
    copies.Offer();
    std::shared_lock statement(copies.group.Group(2U).publication);
    auto copied = std::async(std::launch::async, [&] {
        copies.Try([](const ReplicationTree&, const ReplicationTreeProgress&) {});
    });
    // SHOW would wait behind the switch.
    const auto state = [&] {
        const auto copy = copies.group[2].Status().copy;
        return copy ? copy->state : std::string("none");
    };
    while (state() != "installing") {
        assert(copied.wait_for(1ms) == std::future_status::timeout);
    }
    const auto copy = copies.group[2].Status().copy.value();
    assert(copy.bytes == copy.total_bytes && copy.files == copy.total_files);
    statement.unlock();
    copied.get();
    Expect(copies.C(), "none");
}

// C still needs a copy when B takes over, so its tries and its time go on.
void AnotherLeaderEndsNoNeed() {
    Copies copies;
    copies.Offer();
    copies.group[2].NoteCopyFailed();
    copies.Pass(400ms);
    Expect(copies.C(), "waiting 0/? 0/? 1 400");
    // B has the same log as A and gives it up as far.
    copies.group.CatchUp(0U, 1U);
    copies.group.Writes(1U).MakeAppliedDurable();
    const auto before = copies.group.now;
    copies.group.Elect(1U, 0U);
    for (unsigned int i = 0U; i < 3U; ++i) (void)copies.group.Deliver(1U, 2U);
    assert(copies.group[2].WantedDirectory().value().leader == Id("b"));
    const auto passed = std::chrono::duration_cast<std::chrono::milliseconds>(copies.group.now - before) + 400ms;
    Expect(copies.C(), "waiting 0/? 0/? 1 " + std::to_string(passed.count()));
}

// The leader keeps what a member said last, and a new run of that member begins anew.
void TheLeaderForgetsAnotherRun() {
    Copies copies;
    copies.Offer();
    copies.group[2].NoteCopyFailed();
    (void)copies.group.Deliver(0U, 2U);
    copies.group[0].SetPeerInstance(Id("c"), {});
    copies.Pass(200ms);
    Expect(copies.OfC(), "waiting 0/? 0/? 1 200");
    copies.group[0].SetPeerInstance(Id("c"), copies.group[2].instance);
    Expect(copies.OfC(), "waiting 0/? 0/? 1 200");
    copies.group[0].SetPeerInstance(Id("c"), "another run");
    Expect(copies.OfC(), "none");
}

// A joining member has its report too, and the leader has it by then.
void AJoiningMemberSaysIt() {
    JoinedGroup group;
    bool admitted = false;
    for (unsigned int i = 0U; i < 8U && !admitted; ++i) {
        admitted = group.Ask("b", "b").admitted;
        if (!admitted) group.Turn();
    }
    assert(admitted);
    FinishReplicationJoin(group.Root("b"));
    group.Start("b");
    Expect(Own(group["b"].Run("SHOW REPLICATION GROUP")), "none");
    for (unsigned int i = 0U; i < 2U; ++i) group.Turn();
    assert(group["b"].Status().role == "joining");
    Expect(Own(group["b"].Run("SHOW REPLICATION GROUP")), "waiting 0/? 0/? 0 0");
    Expect(Known(group["a"].Run("SHOW REPLICATION GROUP"), 0U), "waiting 0/? 0/? 0 0");
}

// The fields of a receipt, as a member sends them and as the leader reads them.
void AReceiptCarriesTheReport() {
    Copies copies;
    copies.Offer();
    copies.group[2].NoteCopyFailed();
    // The next request of the leader A to a member, over the statement for it.
    const auto ask = [&](std::size_t member) {
        PeerSession leader(copies.group, member, 0U);
        const auto request = copies.group[0].Request(Id(copies.group.names[member])).value();
        const auto statement = ReplicationRpcStatement(copies.group[0].instance, request);
        Parameters parameters;
        if (statement.parameter) parameters.emplace_back(std::string(statement.parameter->begin(), statement.parameter->end()));
        return leader.Query(statement.line, parameters);
    };
    auto fields = ask(2U);
    assert(fields.size() == 10U && !fields.contains("copy_total_bytes") && !fields.contains("copy_total_files"));
    auto copy = ReadCopyFields(fields).value();
    assert(copy.state == "waiting" && copy.failed_tries == 1U && !copy.total_bytes && !copy.total_files);
    fields.emplace("copy_total_bytes", ChunkReplyField{':', "4096"});
    fields.emplace("copy_total_files", ChunkReplyField{':', "3"});
    fields.at("copy_state").text = "a_later_state";
    fields.at("copy_idle_ms").text = "18446744073709551615";
    copy = ReadCopyFields(fields).value();
    assert(copy.state == "a_later_state" && copy.total_bytes == 4096U && copy.total_files == 3U && copy.idle > 1h);
    for (const auto* const state : {"", "A", "with space", "a_state_that_is_much_longer_than_any_word"}) {
        fields.at("copy_state").text = state;
        assert(Throws([&] { (void)ReadCopyFields(fields); }));
    }
    fields.at("copy_state").text = "copying";
    fields.erase("copy_bytes");
    assert(Throws([&] { (void)ReadCopyFields(fields); }));
    // A member without a copy, or with an older program, says nothing.
    fields.erase("copy_state");
    assert(!ReadCopyFields(fields));
    assert(ask(1U).size() == 5U);
}

}  // namespace

int main() {
    AFollowerSaysHowFarItsCopyIs();
    ARunningStatementHoldsUpTheSwitch();
    AnotherLeaderEndsNoNeed();
    TheLeaderForgetsAnotherRun();
    AJoiningMemberSaysIt();
    AReceiptCarriesTheReport();
}
