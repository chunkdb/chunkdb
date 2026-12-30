// Slots in a replication group with synchronous writes
// (docs/design/SYNCHRONOUS_WRITES.md, Slots): their statements, the entries with
// acknowledged positions, the archive of each member, and a consumer that goes on
// with the next leader.
//
// The group of replication_cluster.hpp runs step by step. A consumer has no
// socket: each of its steps is one of the worker that serves it.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "feed_slots.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_reads.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "slot_watch.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "verify.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
    // A statement that waits for a position.
    static void AwaitRead(const ReplicationWrites& writes) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (!writes.reads_->any()) {
            assert(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using Revisions = std::vector<std::uint64_t>;

constexpr const char* kCompact = "COMPACT TOMBSTONES t BEFORE 18446744073709551615";

// The slots of the table with this epoch, whatever its name is.
std::vector<FeedSlot> Slots(const std::shared_ptr<TableCatalog>& catalog, const StoreId& epoch) {
    const auto table = catalog->FindByEpoch(epoch);
    assert(table);
    return table->ListFeedSlots(true);
}

StoreId Epoch(const Cluster& group, const std::string& table, std::size_t member = 0U) {
    return group.catalogs[member]->Require(table)->store_id();
}

FeedSlot Slot(const std::shared_ptr<TableCatalog>& catalog, const StoreId& epoch, std::string_view name = "s") {
    const auto slots = Slots(catalog, epoch);
    const auto found = std::ranges::find_if(slots, [&](const FeedSlot& slot) { return slot.name == name; });
    if (found == slots.end()) Expect("no slot " + std::string(name), "a slot");
    return *found;
}

FeedSlot Slot(const Cluster& group, std::size_t member, const std::string& table = "t", std::string_view name = "s") {
    return Slot(group.catalogs[member], Epoch(group, table, member), name);
}

std::uint64_t Acked(const Cluster& group, std::size_t member) { return Slot(group, member).position.revision; }

// The slot file of a member without its frontier, which belongs to the member.
std::vector<std::uint8_t> SlotFile(const Cluster& group, std::size_t member, const std::string& table) {
    const auto epoch = Epoch(group, table, member);
    auto records = ReadFeedSlotRecords(group.Path(member) / "tables" / table, epoch).value();
    records.durable_watermark = group.Position(member, table);
    return SerializeFeedSlotRecords(records);
}

std::size_t Segments(const std::filesystem::path& root, const std::string& table = "t") {
    const auto archive = root / "tables" / table / kFeedArchiveDirName;
    if (!std::filesystem::exists(archive)) return 0U;
    std::size_t count = 0U;
    for (const auto& file : std::filesystem::directory_iterator(archive))
        if (file.path().extension() == ".wal") ++count;
    return count;
}

// Moves the WAL of chunk 0 0 to the archive.
void Seal(const Cluster& group, std::size_t member) {
    const auto lease = group.catalogs[member]->Require("t")->Acquire();
    lease->store().CheckpointForTests(0, 0);
}

// The revisions after a position, as a slot delivers them.
Revisions History(const std::shared_ptr<TableCatalog>& catalog, std::uint64_t after) {
    const auto table = catalog->Require("t");
    {
        const auto lease = table->Acquire();
        FeedSlotTestAccess::Slots(lease->store()).Sync(lease->store().CompletedRevision().value());
    }
    auto reader = table->ReadFeedArchive({table->store_id(), after});
    Revisions revisions;
    while (const auto entry = reader.Next()) revisions.push_back(entry->position.revision);
    return revisions;
}

std::uint64_t Write(const Cluster& group, std::size_t leader, std::size_t voter, Session& session, unsigned int value) {
    return Revision(group.Write(leader, voter, session, "SET BLOCK 0 0 IN t n = " + std::to_string(value)));
}

// One round of the thread that puts acknowledged positions into the log. Whether
// it staged an entry.
bool MoveSlots(const Cluster& group, std::size_t leader, std::size_t voter, bool check_limits = false) {
    return group.Pump(leader, voter, [&] { return group.Writes(leader).StageSlotProgress(check_limits); });
}

class Consumer {
  public:
    explicit Consumer(Session& session, const std::string& line = "WATCH t SLOT 's'") {
        const auto reply = session.Run(line);
        if (!reply.starts_with('%')) Expect(reply, "an open watch");
        watch_ = std::exchange(session.state.slot_watch, nullptr);
        (void)watch_->Activate();
    }
    explicit Consumer(std::shared_ptr<SlotWatch> watch) : watch_(std::move(watch)) { (void)watch_->Activate(); }
    ~Consumer() {
        watch_->Cancel();
        (void)watch_->WorkStep();
    }
    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;

    [[nodiscard]] SlotWatch& watch() const noexcept { return *watch_; }
    [[nodiscard]] std::uint64_t start() const noexcept { return watch_->position().revision; }

    // The changes that arrive until one is at `through`.
    Revisions Read(std::uint64_t through) {
        Revisions changes;
        while (changes.empty() || changes.back() < through) {
            (void)watch_->WorkStep();
            Drain(&changes);
            if (watch_->Finished()) Expect(last_, "another change");
            std::this_thread::yield();
        }
        return changes;
    }
    // Returns once the member has the acknowledgement for its next entry.
    void Ack(const Cluster& group, std::size_t leader, std::uint64_t revision, const std::string& table = "t") {
        assert(watch_->Ack(revision) == SlotWatch::AckResult::kAccepted);
        const auto term = group.Writes(leader).ServingTerm();
        const auto found = group.catalogs[leader]->Require(table);
        for (;;) {
            (void)watch_->WorkStep();
            const auto lease = found->Acquire();
            if (!FeedSlotTestAccess::Slots(lease->store()).DecideProgress(term, false).empty()) return;
            std::this_thread::yield();
        }
    }
    // The last output of a watch that the member ends.
    std::string End() {
        while (!watch_->Finished()) {
            (void)watch_->WorkStep();
            Drain(nullptr);
            std::this_thread::yield();
        }
        Drain(nullptr);
        return last_;
    }

  private:
    void Drain(Revisions* changes) {
        while (const auto output = watch_->Take(kDefaultFeedBufferBytes)) {
            last_ = *output->bytes;
            if (output->revision) watch_->Sent(*output->revision);
            watch_->Consumed(output->bytes->size());
            if (changes && output->revision && last_.find("\r\nchange\r\n") != std::string::npos)
                changes->push_back(*output->revision);
        }
    }
    std::shared_ptr<SlotWatch> watch_;
    std::string last_{};
};

// Every option of both statements has the same effect on every member. Only the
// leader takes them and delivers a slot.
void EveryMemberHasTheSameSlots() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN words n = 4"));
    const auto epoch = Epoch(group, "words");
    const auto before = group.Position(0U, "words");
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 'parts' ON words PARTITIONS 4"), "+OK\r\n");
    // The slot starts at a revision that no write has.
    const auto parts = Slot(group, 0U, "words", "parts");
    assert(parts.position.revision == before + 1U && group.Position(0U, "words") == before + 1U);
    assert(parts.partitions.size() == 4U && !parts.owner);
    const std::string some = "CREATE SLOT 'some' ON words IF EPOCH '" + StoreIdHex(epoch) +
        "' AREA 0 0 TO 1 1, AREA 4 4 TO 5 5 COLUMNS n NO BEFORE CHUNKS OWNER reader CHANNEL 'b', 'a'";
    Expect(group.Write(0U, 1U, s, some), "+OK\r\n");
    const auto filtered = Slot(group, 0U, "words", "some");
    assert(filtered.filters.areas.size() == 2U && filtered.filters.column_ids && filtered.filters.no_before &&
        filtered.filters.chunks && filtered.filters.channels.size() == 2U && filtered.owner == "reader");

    // Nothing of this gets an entry.
    const auto last = group[0].Status().last;
    const std::string kept = "CREATE SLOT IF NOT EXISTS 'parts' ON words PARTITIONS ";
    Expect(group.Write(0U, 1U, s, kept + "4"), "+OK\r\n");
    ExpectPart(group.Write(0U, 1U, s, kept + "3"), "reason=slot_filters");
    ExpectPart(group.Write(0U, 1U, s, "CREATE SLOT 'parts' ON words"), "already exists");
    ExpectPart(group.Write(0U, 1U, s, "CREATE SLOT 'x' ON words IF EPOCH '" + StoreIdHex(Epoch(group, "t")) + "'"), "IF EPOCH");
    ExpectPart(group.Write(0U, 1U, s, "CREATE SLOT 'chunkdb_x' ON words"), "reserved");
    ExpectPart(group.Write(0U, 1U, s, "CREATE SLOT 'x' ON words COLUMNS missing"), "INVALID_ARGUMENT");
    ExpectPart(group.Write(0U, 1U, s, "DROP SLOT 'x' ON words"), "unknown feed slot");
    Expect(group.Write(0U, 1U, s, "DROP SLOT IF EXISTS 'x' ON words"), "+OK\r\n");
    ExpectPart(s.Run("ACK 5"), "no slot watch is open");
    assert(group[0].Status().last == last && Slots(group.catalogs[0], epoch).size() == 2U);

    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    for (std::size_t i = 0U; i < 3U; ++i) {
        assert(group.Position(i, "words") == group.Position(0U, "words"));
        group.Writes(i).MakeAppliedDurable();
        assert(SlotFile(group, i, "words") == SlotFile(group, 0U, "words"));
        const auto slot = Slot(group, i, "words", "parts");
        assert(slot.position == parts.position && slot.partitions == parts.partitions);
    }
    Session follower(group.catalogs[1]);
    for (const char* const line : {"CREATE SLOT 'x' ON words", "DROP SLOT 'some' ON words", "WATCH words SLOT 'parts'"})
        ExpectPart(follower.Run(line), "INVALID_ARGUMENT reason=not_leader leader_id=a leader_endpoint=chunks://a.example:4242/");
    ExpectPart(follower.Run("SHOW SLOTS ON words"), "\r\nparts\r\n");

    Expect(group.Write(0U, 1U, s, "DROP SLOT 'some' ON words"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "DROP SLOT IF EXISTS 'parts' ON words IF EPOCH '" + StoreIdHex(epoch) + "'"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    for (std::size_t i = 0U; i < 3U; ++i) {
        assert(Slots(group.catalogs[i], epoch).empty() && group.Position(i, "words") == group.Position(0U, "words"));
        assert(!group.Writes(i).Failed());
    }
}

// All slots and partitions that moved share an entry, and a slot whose
// partitions moved together takes one position of it. Nothing to say makes none.
void AcknowledgementsShareOneEntry() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t PARTITIONS 256"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON other"), "+OK\r\n");
    const auto first = Write(group, 0U, 1U, s, 2U);
    const auto second = Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 2"));
    Consumer parts(s);
    Consumer single(s, "WATCH other SLOT 's'");
    assert(parts.Read(first) == Revisions{first} && single.Read(second) == Revisions{second});
    assert(!MoveSlots(group, 0U, 1U));

    const auto created = Acked(group, 0U);
    parts.Ack(group, 0U, first);
    single.Ack(group, 0U, second, "other");
    // Until the entry is applied, nobody sees the new position.
    assert(Acked(group, 0U) == created);
    const auto last = group[0].Status().last.index;
    assert(MoveSlots(group, 0U, 1U));
    assert(group[0].Status().last.index == last + 1U && !MoveSlots(group, 0U, 1U));
    const auto entry = DecodeSlotProgressEntry(group[0].ReadyEntry(last + 1U).payload);
    assert(entry.tables.size() == 2U);
    for (const auto& table : entry.tables) {
        assert(table.positions.size() == 1U && table.positions.front().partition == kWholeSlot);
        assert(table.positions.front().position == (table.name == "t" ? first : second));
    }
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    for (std::size_t i = 0U; i < 3U; ++i) {
        assert(Acked(group, i) == first && Slot(group, i, "other").position.revision == second);
        assert(std::ranges::all_of(Slot(group, i).partitions, [&](const auto& part) { return part.written == first; }));
    }
}

// An entry with acknowledged positions writes no block, but it moves the position of a
// member like any other. A statement that waits for it goes on and sees them.
void AnEntryWithSlotsHasAPosition() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    const auto written = Write(group, 0U, 1U, s, 2U);
    group.CatchUp(0U, 2U);
    {
        Consumer consumer(s);
        (void)consumer.Read(written);
        consumer.Ack(group, 0U, written);
    }
    const auto before = group.Writes(0U).Reached();
    assert(MoveSlots(group, 0U, 1U));
    const auto moved = group.Writes(0U).Reached();
    assert(moved.index == before.index + 1U && moved == group[0].Status().last);
    assert(IsSlotProgressEntry(group[0].ReadyEntry(moved.index)));

    Session follower(group.catalogs[2]);
    const auto line = "AFTER POSITION '" + FormatReadPosition({kTestGroupId, moved}) + "' WITHIN 60000 SHOW SLOTS ON t";
    auto shown = std::async(std::launch::async, [&] { return follower.Run(line); });
    ReplicationWritesTestAccess::AwaitRead(group.Writes(2U));
    assert(Acked(group, 2U) < written && shown.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    group.CatchUp(0U, 2U);
    ExpectPart(shown.get(), "$5\r\nacked\r\n:" + std::to_string(written) + "\r\n");
    assert(Acked(group, 2U) == written);
}

// More positions than an entry takes go into the next ones, and no slot has to
// wait for good.
void AFullEntryLeavesTheRestForTheNext() {
    constexpr std::size_t kSlots = 20U;
    constexpr std::size_t kMoved = 255U;
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto name = [](std::size_t i) { return "s" + std::to_string(i); };
    for (std::size_t i = 0U; i < kSlots; ++i)
        Expect(group.Write(0U, 1U, s, "CREATE SLOT '" + name(i) + "' ON t PARTITIONS 256"), "+OK\r\n");
    const auto written = Write(group, 0U, 1U, s, 2U);
    const auto table = group.catalogs[0]->Require("t");
    const auto acknowledge = [&](std::size_t slot) {
        const auto lease = table->Acquire();
        auto& slots = FeedSlotTestAccess::Slots(lease->store());
        slots.Sync(written);
        // Without the last partition the slot does not move as a whole.
        for (std::size_t part = 0U; part < kMoved; ++part)
            slots.StageAck(name(slot), {table->store_id(), written}, {static_cast<std::uint16_t>(part)},
                group.Writes(0U).ServingTerm());
    };
    for (std::size_t i = 0U; i < kSlots; ++i) acknowledge(i);
    std::size_t entries = 0U;
    std::size_t positions = 0U;
    while (MoveSlots(group, 0U, 1U)) {
        ++entries;
        const auto logged = group[0].ReadyEntry(group[0].Status().last.index);
        assert(logged.payload.size() <= kMaxSlotProgressBytes);
        const auto progress = DecodeSlotProgressEntry(logged.payload);
        for (const auto& moved : progress.tables) positions += moved.positions.size();
    }
    assert(entries == 2U && positions == kSlots * kMoved);
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < kSlots; ++i) {
        const auto slot = Slot(group, 1U, "t", name(i));
        for (std::size_t part = 0U; part < slot.partitions.size(); ++part)
            assert((slot.partitions[part].written == written) == (part < kMoved));
    }
}

// The leadership goes round. The consumer goes on after the last committed
// position, gets what it had not acknowledged there again, and misses nothing.
// An acknowledgement that no entry has yet ends with the term.
void AConsumerMovesWithTheLeader() {
    Cluster group;
    group.Elect(0U, 1U);
    {
        Session s(group.catalogs[0]);
        Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    }
    auto acked = Acked(group, 0U);
    Revisions written;
    std::size_t leader = 0U;
    std::size_t voter = 1U;
    for (unsigned int round = 0U; round < 7U; ++round) {
        const auto third = 3U - leader - voter;
        // Of the last term here, if there was one.
        assert(!MoveSlots(group, leader, voter) && Acked(group, leader) == acked);
        auto s = std::make_unique<Session>(group.catalogs[leader]);
        auto consumer = std::make_unique<Consumer>(*s);
        assert(consumer->start() == acked);
        for (unsigned int n = 0U; n < 3U; ++n) {
            written.push_back(Write(group, leader, voter, *s, 10U * round + n + 2U));
            // History comes from archives, WALs and the live feed.
            if (n == round % 3U) Seal(group, leader);
        }
        Revisions expected;
        std::ranges::copy_if(written, std::back_inserter(expected), [&](auto revision) { return revision > acked; });
        assert(consumer->Read(written.back()) == expected);
        const auto middle = written[written.size() - 2U];
        consumer->Ack(group, leader, middle);
        assert(MoveSlots(group, leader, voter));
        assert(middle > acked && Acked(group, leader) == middle);
        acked = middle;
        consumer->Ack(group, leader, written.back());
        group.CatchUp(leader, voter);
        group.CatchUp(leader, third);

        const bool crashes = round % 3U == 1U;
        if (crashes) {
            consumer.reset();
            s.reset();
            group.Crash(leader);
        }
        group.Elect(voter, third);
        group.CatchUp(voter, third);
        group.CatchUp(voter, leader);
        if (!crashes) {
            const auto end = consumer->End();
            ExpectPart(end, "-ERR INVALID_ARGUMENT reason=not_leader leader_id=" + group.names[voter] + " leader_endpoint=chunks://" +
                group.names[voter] + ".example:4242/");
        }
        for (std::size_t i = 0U; i < 3U; ++i) assert(Acked(group, i) == acked && !group.Writes(i).Failed());
        leader = std::exchange(voter, third);
    }
}

// The leader stages an entry and then loses its term. The next leader keeps the
// entry if it has it. Otherwise the changes come again.
void AnEntryInFlightIsKeptOrCut() {
    for (const bool reaches : {false, true}) {
        Cluster group;
        group.Elect(0U, 1U);
        Session s(group.catalogs[0]);
        Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
        const auto created = Acked(group, 0U);
        const auto written = Write(group, 0U, 1U, s, 2U);
        Consumer consumer(s);
        (void)consumer.Read(written);
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        consumer.Ack(group, 0U, written);
        auto moving = std::async(std::launch::async, [&] { return group.Writes(0U).StageSlotProgress(false); });
        group.AwaitPending(0U, 1U);
        assert(group[0].SyncLog());
        while (reaches && group[1].Status().last != group[0].Status().last) (void)group.Deliver(0U, 1U);
        assert(Acked(group, 0U) == created);

        group.Elect(1U, 2U);
        group.CatchUp(1U, 2U);
        const auto kept = reaches ? written : created;
        assert(Acked(group, 1U) == kept);
        group.CatchUp(1U, 0U);
        assert(moving.get());
        ExpectPart(consumer.End(), "reason=not_leader leader_id=b");
        assert(Acked(group, 0U) == kept);
        Session next(group.catalogs[1]);
        Consumer again(next);
        assert(again.start() == kept);
        const auto later = Write(group, 1U, 2U, next, 3U);
        assert(again.Read(later) == (reaches ? Revisions{later} : Revisions{written, later}));
    }
}

// A leader without a quorum takes acknowledgements but commits none. A statement
// that needs the table is refused instead of waiting behind the entry for good.
void WithoutAQuorumNothingMoves() {
    Cluster group;
    group.Elect(0U, 1U);
    std::uint64_t written = 0U;
    {
        Session first(group.catalogs[0]);
        Expect(group.Write(0U, 1U, first, "CREATE SLOT 's' ON t"), "+OK\r\n");
        written = Write(group, 0U, 1U, first, 2U);
        group.CatchUp(0U, 1U);
    }
    const auto created = Acked(group, 0U);
    // Only the waits that are meant to end use this.
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Consumer consumer(s);
    (void)consumer.Read(written);
    consumer.Ack(group, 0U, written);
    auto moving = std::async(std::launch::async, [&] { return group.Writes(0U).StageSlotProgress(false); });
    group.AwaitPending(0U, 1U);
    // Without the wait limit the entry would keep the table from the statement.
    ExpectPart(s.Run("DROP SLOT 's' ON t"), "reason=no_quorum");
    assert(moving.wait_for(0s) != std::future_status::ready && Acked(group, 0U) == created);
    group.Commit(0U, 1U);
    assert(moving.get() && Acked(group, 0U) == written);
    assert(!MoveSlots(group, 0U, 1U));
    Expect(group.Write(0U, 1U, s, "DROP SLOT 's' ON t"), "+OK\r\n");
    ExpectPart(consumer.End(), "SLOT_LOST reason=slot_watch_failed slot_reason=slot_dropped");
}

// UNWATCH ends a watch only once the group has its position. A takeover ends the
// old watch at once, and the new one begins at the position that the group has then.
void AWatchEndsAfterItsPosition() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    const auto first = Write(group, 0U, 1U, s, 2U);
    const auto second = Write(group, 0U, 1U, s, 3U);
    {
        Consumer consumer(s);
        (void)consumer.Read(second);
        consumer.Ack(group, 0U, first);
        consumer.watch().Unwatch();
        for (unsigned int i = 0U; i < 3U; ++i) assert(!consumer.watch().WorkStep() && !consumer.watch().Finished());
        assert(MoveSlots(group, 0U, 1U));
        Expect(consumer.End(), "+OK\r\n");
        assert(Acked(group, 0U) == first);
    }
    Consumer old(s);
    assert(old.Read(second) == Revisions{second});
    old.watch().MarkTakeoverReady();
    old.Ack(group, 0U, second);
    Session other(group.catalogs[0]);
    ExpectPart(other.Run("WATCH t SLOT 's'"), "SLOT_BUSY reason=slot_attached");
    auto reply = std::async(std::launch::async, [&] { return other.Run("WATCH t SLOT 's' TAKEOVER"); });
    while (!old.watch().TakingOver()) std::this_thread::yield();
    // A server that stops runs the old watch only once more.
    assert(old.watch().WorkStep() && old.watch().Finished());
    old.watch().SocketClosed();
    assert(Acked(group, 0U) == first && reply.wait_for(0s) != std::future_status::ready);
    assert(MoveSlots(group, 0U, 1U));
    assert(reply.get().starts_with('%'));
    const Consumer next(std::exchange(other.state.slot_watch, nullptr));
    assert(next.start() == second);
}

// The first user of a slot without an owner becomes that on every member.
void TheFirstOwnerGoesThroughTheLog() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t PARTITIONS 2"), "+OK\r\n");
    const auto& catalog = group.catalogs[0];
    const auto table = catalog->Require("t");
    const auto term = group.Writes(0U).ServingTerm();
    const auto attach = [&](std::uint16_t partition, const std::string& user) {
        const std::function<void(std::string_view)> authorize = [&](std::string_view owner) {
            if (owner != user) throw std::invalid_argument("another owner");
        };
        FeedOptions options;
        options.partitions = {partition};
        const auto watch = SlotWatch::Create(table, "s", options, false, user, authorize, {}, catalog->LeadSlots(term));
        const Consumer consumer(watch);
        return group.Pump(0U, 1U, [&] { return catalog->BindFeedSlotOwner(*watch, table, term, authorize); });
    };
    assert(attach(0U, "reader") == "reader");
    const auto last = group[0].Status().last;
    assert(attach(1U, "reader") == "reader" && Throws([&] { (void)attach(1U, "writer"); }));
    assert(group[0].Status().last == last);
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < 2U; ++i) {
        const auto slot = Slot(group, i);
        assert(slot.owner == "reader" && slot.partitions.size() == 2U);
        group.Writes(i).MakeAppliedDurable();
    }
    group.Crash(1U);
    assert(Slot(group, 1U).owner == "reader");
}

// Each member keeps the history that its slot file still needs, because its
// restart goes on from there.
void EveryMemberRetainsByItsOwnFile() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    const auto created = Acked(group, 0U);
    Revisions written;
    for (unsigned int value = 2U; value <= 4U; ++value) {
        written.push_back(Write(group, 0U, 1U, s, value));
        group.CatchUp(0U, 1U);
        for (std::size_t i = 0U; i < 2U; ++i) Seal(group, i);
    }
    {
        Consumer consumer(s);
        assert(consumer.Read(written[2]) == written);
        consumer.Ack(group, 0U, written[1]);
        assert(MoveSlots(group, 0U, 1U));
    }
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < 2U; ++i) {
        FeedSlotTestAccess::Retain(*group.catalogs[i]->Require("t"));
        assert(Acked(group, i) == written[1] && Segments(group.Path(i)) == 3U);
        assert(ReadFeedSlotRecords(group.Path(i) / "tables" / "t", Epoch(group, "t"))->slots.front().written == created);
    }
    // The log brings the position again.
    group.Crash(1U);
    group.CatchUp(0U, 1U);
    assert(Acked(group, 1U) == written[1]);
    for (std::size_t i = 0U; i < 2U; ++i) {
        group.Writes(i).MakeAppliedDurable();
        assert(Segments(group.Path(i)) == 1U);
        assert(History(group.catalogs[i], written[1]) == Revisions{written[2]});
    }
}

// Only the leader measures the archive, after the acknowledgements that it has.
// Every member then loses the slot at the same entry.
void TheLeaderDecidesALoss() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET slot_max_bytes = 1"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 'idle' ON t"), "+OK\r\n");
    const auto written = Write(group, 0U, 1U, s, 2U);
    Consumer consumer(s);
    Consumer idle(s, "WATCH t SLOT 'idle'");
    (void)consumer.Read(written);
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < 2U; ++i) Seal(group, i);
    assert(!group.Writes(1U).StageSlotProgress(true));
    consumer.Ack(group, 0U, written);
    assert(MoveSlots(group, 0U, 1U, /*check_limits=*/true) && !MoveSlots(group, 0U, 1U, /*check_limits=*/true));
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < 2U; ++i) {
        assert(Acked(group, i) == written && !Slot(group, i).lost);
        assert(Slot(group, i, "t", "idle").lost && Segments(group.Path(i)) == 1U);
        group.Writes(i).MakeAppliedDurable();
        assert(Segments(group.Path(i)) == 0U);
    }
    ExpectPart(idle.End(), "SLOT_LOST reason=slot_watch_failed slot_reason=retention_limit");
    const auto later = Write(group, 0U, 1U, s, 3U);
    assert(consumer.Read(later) == Revisions{later});
}

// A restart takes everything before a change of the table for durable, and a
// reopened table reads its slots from their file. So the positions are in it
// before the marker of every change.
void APositionIsDurableBeforeAChange() {
    for (const std::string statement : {"ALTER TABLE t ADD COLUMN m u16 DEFAULT 4", "ALTER TABLE t SET checkpoint_updates = 77",
             "ALTER TABLE t SET slot_max_bytes = 1048576", kCompact, "ALTER TABLE t RENAME TO moved",
             "SWAP TABLES t, words", "CREATE SLOT 'late' ON t", "DROP SLOT 'gone' ON t", "ENABLE FEATURE 'messages'"}) {
        // The members start from a directory that has slots. One of the changes
        // leaves the table as it is.
        Cluster group(3U, 0U, {"ALTER TABLE t SET slot_max_bytes = 1048576", "CREATE SLOT 's' ON t", "CREATE SLOT 'gone' ON t"}, {},
            kFeatureMessages);
        const auto epoch = Epoch(group, "t");
        group.Elect(0U, 1U);
        Session s(group.catalogs[0]);
        const auto written = Write(group, 0U, 1U, s, 2U);
        {
            Consumer consumer(s);
            (void)consumer.Read(written);
            consumer.Ack(group, 0U, written);
            assert(MoveSlots(group, 0U, 1U));
        }
        const auto reply = group.Write(0U, 1U, s, statement);
        if (statement == kCompact) (void)Revision(reply);
        else Expect(reply, "+OK\r\n");
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        const bool swapped = statement.starts_with("SWAP");
        const auto check = [&](std::size_t i) {
            const auto table = group.catalogs[i]->FindByEpoch(epoch);
            const auto slot = Slot(group.catalogs[i], epoch);
            assert(slot.position.revision == written && !slot.lost && slot.resync == swapped);
            const auto saved = ReadFeedSlotRecords(group.Path(i) / "tables" / table->name(), epoch).value();
            assert(std::ranges::any_of(saved.slots, [&](const auto& in) { return in.name == "s" && in.written == written; }));
        };
        check(0U);
        check(1U);
        const auto position = group.Position(0U, group.catalogs[0]->FindByEpoch(epoch)->name());
        s.Close();
        group.Crash(1U);
        check(1U);
        // The revision of a finished change stays given, also that of a new slot.
        assert(group.Position(1U, group.catalogs[1]->FindByEpoch(epoch)->name()) == position);
        group.Elect(1U, 2U);
        Session next(group.catalogs[1]);
        const auto name = group.catalogs[1]->FindByEpoch(epoch)->name();
        Consumer consumer(next, "WATCH " + name + " SLOT 's'");
        assert(consumer.start() == written);
        const auto later = Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN " + name + " n = 9"));
        assert(later > position && consumer.Read(later) == Revisions{later});
    }
}

// The redo of a start passes over the loss of a slot that a later change
// replaced. Its successor of the same name keeps its position.
void AnEarlierLossSparesTheNextSlot() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET slot_max_bytes = 1"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    (void)Write(group, 0U, 1U, s, 2U);
    Seal(group, 0U);
    assert(MoveSlots(group, 0U, 1U, /*check_limits=*/true) && Slot(group, 0U).lost);
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET slot_max_bytes = 1000000"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "DROP SLOT 's' ON t"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    const auto created = Acked(group, 0U);
    Expect(group.Write(0U, 1U, s, "ALTER TABLE words SET checkpoint_updates = 77"), "+OK\r\n");
    const auto written = Write(group, 0U, 1U, s, 3U);
    group.CatchUp(0U, 1U);
    group.Crash(1U);
    assert(!Slot(group, 1U).lost && Acked(group, 1U) == created);
    assert(History(group.catalogs[1], created) == Revisions{written});
}

// A dropped column loses the slots that show it, at the same entry everywhere.
void ADroppedColumnLosesItsSlots() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON words COLUMNS w"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 'other' ON words COLUMNS n"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "ALTER TABLE words DROP COLUMN w"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < 2U; ++i) {
        assert(Slot(group, i, "words").schema_filter_lost && !Slot(group, i, "words", "other").lost);
        group.Writes(i).MakeAppliedDurable();
    }
    assert(SlotFile(group, 0U, "words") == SlotFile(group, 1U, "words"));
    ExpectPart(s.Run("WATCH words SLOT 's'"), "SLOT_LOST reason=schema_filter");
}

// A tombstone hides what a chunk was before its live WAL. A chunk that a client
// wrote and deleted since then keeps both changes for the slot.
void ACollectedChunkKeepsItsHistory() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    const auto created = Acked(group, 0U);
    Revisions written;
    for (unsigned int round = 0U; round < 2U; ++round) {
        written.push_back(Revision(group.Write(0U, 1U, s, "SET BLOCK 40 0 IN t n = 5")));
        written.push_back(Revision(group.Write(0U, 1U, s, "DELETE BLOCK 40 0 FROM t")));
        assert(group.Pump(0U, 1U, [&] {
            group.Writes(0U).MakeAppliedDurable();
            return group.Writes(0U).CollectEmptyChunks();
        }) != 0U);
    }
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < 2U; ++i) {
        assert(!group.Writes(i).Failed() && Segments(group.Path(i)) == 2U);
        assert(History(group.catalogs[i], created) == written);
    }
    group.Crash(1U);
    assert(History(group.catalogs[1], created) == written);
    Consumer consumer(s);
    assert(consumer.Read(written.back()) == written);
}

// The syncs of the files of a table.
class TableSyncs {
  public:
    explicit TableSyncs(std::string table) : table_(std::move(table)) {
        SetFileSyncObserverForTests([this](const std::filesystem::path& path) { Note(path, files_); });
        SetDirectorySyncObserverForTests([this](const std::filesystem::path& path) { Note(path, directories_); });
    }
    ~TableSyncs() {
        SetFileSyncObserverForTests({});
        SetDirectorySyncObserverForTests({});
    }
    TableSyncs(const TableSyncs&) = delete;
    TableSyncs& operator=(const TableSyncs&) = delete;
    [[nodiscard]] std::size_t files() const { return files_.load(); }
    [[nodiscard]] std::size_t directories() const { return directories_.load(); }

  private:
    void Note(const std::filesystem::path& path, std::atomic<std::size_t>& count) const {
        if (path.generic_string().find(table_) != std::string::npos) count.fetch_add(1U);
    }
    const std::string table_;
    std::atomic<std::size_t> files_{0U};
    std::atomic<std::size_t> directories_{0U};
};

// The entries behind a collection wait for it, so its chunks share what they can.
void ACollectionSharesItsSyncs() {
    constexpr std::size_t kChunks = 48U;
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto at = [](std::size_t i) { return std::to_string(4U * (i % 8U)) + " " + std::to_string(4U * (i / 8U)); };
    // One half of the chunks has an image from before the slot, which is their base.
    for (std::size_t i = 0U; i < kChunks / 2U; ++i)
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK " + at(i) + " IN t n = 3"));
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    const auto created = Acked(group, 0U);
    Revisions written;
    for (std::size_t i = 0U; i < kChunks; ++i) {
        written.push_back(Revision(group.Write(0U, 1U, s, "SET BLOCK " + at(i) + " IN t n = 5")));
        written.push_back(Revision(group.Write(0U, 1U, s, "DELETE BLOCK " + at(i) + " FROM t")));
    }
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < 2U; ++i) group.Writes(i).MakeAppliedDurable();
    const auto last = group[0].Status().last.index;
    assert(group.Pump(0U, 1U, [&] { return group.Writes(0U).CollectEmptyChunks(); }) == kChunks);
    assert(group[0].Status().last.index == last + 1U);
    {
        const TableSyncs syncs("/b/tables/t/");
        group.CatchUp(0U, 1U);
        // A base, a descriptor and a WAL, and a few files of the table.
        assert(syncs.files() >= kChunks && syncs.files() <= 3U * kChunks + 16U);
        assert(syncs.directories() != 0U && syncs.directories() < kChunks);
    }
    assert(!group.Writes(1U).Failed() && Segments(group.Path(1U)) == kChunks);
    assert(History(group.catalogs[1], created) == written);
    group.Crash(1U);
    assert(History(group.catalogs[1], created) == written);
    group.ExpectClean(1U);
}

// Retention lets others at the files while it removes many of them, and stops for
// a reader.
void RetentionLetsOthersIn() {
    constexpr unsigned int kSegments = 80U;
    // The worker of the table retains too, so both threads can be here.
    struct Between final : FeedSlotTestHook {
        FeedSlots* slots = nullptr;
        std::mutex mutex;
        bool pin = true;
        unsigned int calls = 0U;
        FeedSlots::Capture copy{};
        void Run(Point point, std::uint64_t) override {
            if (point != Point::kBetweenRetentionBatches) return;
            const std::lock_guard lock(mutex);
            ++calls;
            // These take the locks of a checkpoint, of the files and of the records.
            assert(slots->List(true).size() == 1U);
            if (pin && !copy.archive) copy = slots->CaptureRecords(/*keep_archive=*/true);
        }
    } between;
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    std::uint64_t written = 0U;
    for (unsigned int i = 0U; i < kSegments; ++i) {
        written = Write(group, 0U, 1U, s, i + 2U);
        Seal(group, 0U);
    }
    {
        Consumer consumer(s);
        (void)consumer.Read(written);
        consumer.Ack(group, 0U, written);
        assert(MoveSlots(group, 0U, 1U));
    }
    assert(Segments(group.Path(0U)) == kSegments);

    const auto table = group.catalogs[0]->Require("t");
    {
        const auto lease = table->Acquire();
        between.slots = &FeedSlotTestAccess::Slots(lease->store());
    }
    FeedSlotTestAccess::SetHook(*table, &between);
    group.Writes(0U).MakeAppliedDurable();
    // The copy can still need the files.
    const auto left = Segments(group.Path(0U));
    assert(left != 0U && left < kSegments);
    {
        const std::lock_guard lock(between.mutex);
        assert(between.calls != 0U && between.copy.archive);
        between.pin = false;
        between.copy.archive.reset();
    }
    while (Segments(group.Path(0U)) != 0U) FeedSlotTestAccess::Retain(*table);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

// No term begins once a member stops, because nothing would apply its entries.
void NoTermBeginsAfterAStop() {
    Cluster group;
    group.Elect(0U, 1U);
    auto& writes = group.Writes(0U);
    writes.Stop();
    assert(group[0].Status().role == "leader" && writes.ServingTerm() == 0U);
    assert(!writes.Step() && writes.ServingTerm() == 0U && !writes.StageSlotProgress(false));
}

CatalogConfig SingleConfig(const std::filesystem::path& root) {
    CatalogConfig config;
    config.data_dir = root;
    config.replication_elections = std::make_shared<ReplicationElectionOptions>();
    config.replication_sync_writes = std::make_shared<const ReplicationWriteOptions>();
    return config;
}

// A group of one voter decides alone, so its own threads finish everything.
void Serve(const std::shared_ptr<TableCatalog>& catalog) {
    const auto& group = *catalog->replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
}

// The threads of a member find an acknowledgement and an archive over its limit
// by themselves.
void TheThreadsMoveTheSlots() {
    Cluster group(1U);
    group.catalogs[0].reset();
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(group.Path(0U)));
    Serve(catalog);
    Session s(catalog);
    const auto epoch = catalog->Require("t")->store_id();
    Expect(s.Run("ALTER TABLE t SET slot_max_bytes = 1"), "+OK\r\n");
    Expect(s.Run("CREATE SLOT 's' ON t"), "+OK\r\n");
    Expect(s.Run("CREATE SLOT 'idle' ON t"), "+OK\r\n");
    const auto written = Revision(s.Run("SET BLOCK 0 0 IN t n = 7"));
    Consumer consumer(s);
    (void)consumer.Read(written);
    assert(consumer.watch().Ack(written) == SlotWatch::AckResult::kAccepted);
    consumer.watch().Unwatch();
    Expect(consumer.End(), "+OK\r\n");
    assert(Slot(catalog, epoch).position.revision == written);
    {
        const auto lease = catalog->Require("t")->Acquire();
        lease->store().CheckpointForTests(0, 0);
    }
    while (!Slot(catalog, epoch, "idle").lost) std::this_thread::yield();
    assert(!Slot(catalog, epoch).lost);
}

// One change of a slot, and whether a directory has it.
struct Change {
    const char* statement;
    std::function<bool(const std::vector<FeedSlot>&)> made;
};

std::vector<Change> Changes() {
    const auto has = [](const std::vector<FeedSlot>& slots, std::string_view name) {
        return std::ranges::any_of(slots, [&](const FeedSlot& slot) { return slot.name == name; });
    };
    std::vector<Change> changes;
    changes.push_back({"CREATE SLOT 'late' ON t PARTITIONS 2", [has](const auto& slots) { return has(slots, "late"); }});
    changes.push_back({"DROP SLOT 'gone' ON t", [has](const auto& slots) { return !has(slots, "gone"); }});
    return changes;
}

constexpr const char* kBeforeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE";
constexpr const char* kAfterMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE";
constexpr const char* kBeforeFile = "CHUNKDB_FAILPOINT_CRASH_SLOT_RECORDS_BEFORE_REPLACE_ONCE";
constexpr const char* kAfterFile = "CHUNKDB_FAILPOINT_CRASH_SLOT_RECORDS_AFTER_REPLACE_ONCE";
constexpr const char* kAfterRecords = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_SLOT_AFTER_RECORDS_ONCE";
constexpr const char* kAfterStage = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_SLOTS_AFTER_STAGE_ONCE";
constexpr const char* kRedo = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_REDO_AFTER_ENTRY_ONCE";
constexpr const char* kCollect = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_COLLECT_AFTER_ARCHIVE_BASE_ONCE";
// The steps of a collection, each at the first chunk that gets there.
constexpr std::array<const char*, 5U> kCollectPoints{"CHUNKDB_FAILPOINT_CRASH_REPLICATION_COLLECT_AFTER_LINKS_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_BASE_LINK_ONCE", kCollect, "CHUNKDB_FAILPOINT_CRASH_EMPTY_GC_AFTER_TOMBSTONE_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_WAL_RENAME_ONCE"};
constexpr std::array<const char*, 5U> kChangePoints{kBeforeMarker, kAfterMarker, kBeforeFile, kAfterFile, kAfterRecords};

// The parent finds the directory in `out`, because the child cannot clean up.
int FollowerChild(const std::filesystem::path& out, const char* statement, const char* point) {
    Cluster group(3U, 0U, {"CREATE SLOT 's' ON t", "CREATE SLOT 'gone' ON t"});
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    Session s(group.catalogs[0]);
    (void)Write(group, 0U, 1U, s, 7U);
    Expect(group.Write(0U, 1U, s, statement), "+OK\r\n");
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    std::ofstream(out) << group.Path(1U).string();
    const txn_test::ScopedEnv failpoint(point, "1");
    group.Drain(1U);
    return 3;
}

int LeaderChild(const std::filesystem::path& root, const char* statement, const char* point) {
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(catalog);
    Session s(catalog);
    (void)Revision(s.Run("SET BLOCK 0 0 IN t n = 7"));
    const txn_test::ScopedEnv failpoint(point, "1");
    (void)s.Run(statement);
    return 3;
}

// Acknowledges the only write and makes its position durable.
int AckChild(const std::filesystem::path& root, const char* point) {
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(catalog);
    Session s(catalog);
    const auto written = Revision(s.Run("SET BLOCK 0 0 IN t n = 7"));
    const txn_test::ScopedEnv failpoint(point, "1");
    Consumer consumer(s);
    (void)consumer.Read(written);
    assert(consumer.watch().Ack(written) == SlotWatch::AckResult::kAccepted);
    consumer.watch().Unwatch();
    Expect(consumer.End(), "+OK\r\n");
    catalog->replication_group()->writes->MakeAppliedDurable();
    return 3;
}

int CollectChild(const std::filesystem::path& root, const char* point) {
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(catalog);
    Session s(catalog);
    // The background thread can collect a chunk at any time.
    const txn_test::ScopedEnv failpoint(point, "1");
    // The first one has an image from before the slot.
    for (const std::string at : {"0 0", "40 0"}) {
        (void)Revision(s.Run("SET BLOCK " + at + " IN t n = 7"));
        (void)Revision(s.Run("DELETE BLOCK " + at + " FROM t"));
    }
    (void)catalog->replication_group()->writes->CollectEmptyChunks();
    return 3;
}

// Stops again while the start finishes what the log has.
int OpenChild(const std::filesystem::path& root, const char* point) {
    const txn_test::ScopedEnv failpoint(point, "1");
    (void)std::make_shared<TableCatalog>(SingleConfig(root));
    return 3;
}

void ExpectCrash(const std::string& executable, const std::vector<std::string>& arguments) {
    test::ChildProcess child(executable, arguments);
    if (const auto code = child.Wait(); code != 86)
        Expect(arguments.back() + " exited " + std::to_string(code) + '\n' + child.Output(), "86");
}

std::string Verified(const std::filesystem::path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
    return report.str();
}

// The change is complete or absent, the other slot is as it was, and its history
// has the write before the change.
void ExpectState(const std::shared_ptr<TableCatalog>& catalog, const Change& change, bool made) {
    const auto epoch = catalog->Require("t")->store_id();
    assert(change.made(Slots(catalog, epoch)) == made);
    const auto start = Slot(catalog, epoch).position.revision;
    const auto history = History(catalog, start);
    assert(history.size() == 1U);
    if (!made || !std::string_view(change.statement).starts_with("CREATE")) return;
    const auto late = Slot(catalog, epoch, "late");
    assert(late.partitions.size() == 2U && late.position.revision > history.front());
    const auto lease = catalog->Require("t")->Acquire();
    assert(lease->store().CompletedRevision().value() >= late.position.revision);
}

// A group of one member with the slots `s` and `gone`, for each child.
class Seed {
  public:
    Seed() { group_.catalogs[0].reset(); }
    [[nodiscard]] std::filesystem::path Fresh() const {
        const auto root = group_.temp.path() / "crashed";
        std::filesystem::remove_all(root);
        CopyDirectory(group_.Path(0U), root);
        return root;
    }

  private:
    Cluster group_{1U, 0U, {"CREATE SLOT 's' ON t", "CREATE SLOT 'gone' ON t"}};
};

void ChangeCrashBoundaries(const std::string& executable) {
    const Seed seed;
    const test::ScopedTempDir temp{"chunkdb-slot-changes"};
    const auto out = temp.path() / "directory";
    for (const auto& change : Changes()) {
        for (const char* const point : kChangePoints) {
            const bool began = std::string_view(point) != kBeforeMarker;
            const auto root = seed.Fresh();
            ExpectCrash(executable, {"--leader-child", root.string(), change.statement, point});
            (void)Verified(root);
            auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
            if (began) ExpectState(catalog, change, true);
            // The only voter has the entry, so its next term keeps it.
            Serve(catalog);
            ExpectState(catalog, change, true);
            catalog.reset();
            (void)Verified(root);

            ExpectCrash(executable, {"--follower-child", out.string(), change.statement, point});
            std::string directory;
            std::getline(std::ifstream(out), directory);
            (void)Verified(directory);
            if (std::string_view(point) == kAfterMarker)
                for (const char* const again : {kBeforeFile, kAfterRecords}) ExpectCrash(executable, {"--open-child", directory, again});
            for (unsigned int i = 0U; i < 2U; ++i) {
                ExpectState(std::make_shared<TableCatalog>(SingleConfig(directory)), change, began);
                (void)Verified(directory);
            }
            std::filesystem::remove_all(std::filesystem::path(directory).parent_path());
        }
    }
}

// An acknowledged position is the old one or the new one. An entry that the
// member has applied brings the new one.
void PositionCrashBoundaries(const std::string& executable) {
    const Seed seed;
    for (const char* const point : {kAfterStage, kBeforeFile, kAfterFile}) {
        const bool staged = std::string_view(point) == kAfterStage;
        const auto root = seed.Fresh();
        const auto table = root / "tables" / "t";
        const auto before = ReadFeedSlotRecords(table, ReadStoreManifest(table)->store_id).value().slots.front().written;
        ExpectCrash(executable, {"--ack-child", root.string(), point});
        (void)Verified(root);
        if (!staged) ExpectCrash(executable, {"--open-child", root.string(), kRedo});
        auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
        Serve(catalog);
        const auto epoch = catalog->Require("t")->store_id();
        const auto acked = Slot(catalog, epoch).position.revision;
        const auto written = History(catalog, Slot(catalog, epoch, "gone").position.revision);
        assert(written.size() == 1U);
        assert(acked == written.front() || (staged && acked == before));
        catalog.reset();
        (void)Verified(root);
    }
}

void CollectionCrashBoundaries(const std::string& executable) {
    const Seed seed;
    for (const char* const point : kCollectPoints) {
        const auto root = seed.Fresh();
        ExpectCrash(executable, {"--collect-child", root.string(), point});
        (void)Verified(root);
        auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
        Serve(catalog);
        const auto start = Slot(catalog, catalog->Require("t")->store_id()).position.revision;
        // The child can stop between its writes, but only after a deletion.
        const auto history = History(catalog, start);
        assert(history.size() >= 2U && history.size() <= 4U && !catalog->replication_group()->writes->Failed());
        (void)catalog->replication_group()->writes->CollectEmptyChunks();
        assert(History(catalog, start) == history);
        catalog.reset();
        (void)Verified(root);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 5 && std::string_view(argv[1]) == "--leader-child") return LeaderChild(argv[2], argv[3], argv[4]);
    if (argc == 5 && std::string_view(argv[1]) == "--follower-child") return FollowerChild(argv[2], argv[3], argv[4]);
    if (argc == 4 && std::string_view(argv[1]) == "--ack-child") return AckChild(argv[2], argv[3]);
    if (argc == 4 && std::string_view(argv[1]) == "--collect-child") return CollectChild(argv[2], argv[3]);
    if (argc == 4 && std::string_view(argv[1]) == "--open-child") return OpenChild(argv[2], argv[3]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        ChangeCrashBoundaries(argv[0]);
        PositionCrashBoundaries(argv[0]);
        CollectionCrashBoundaries(argv[0]);
        return 0;
    }
    EveryMemberHasTheSameSlots();
    AcknowledgementsShareOneEntry();
    AnEntryWithSlotsHasAPosition();
    AFullEntryLeavesTheRestForTheNext();
    AConsumerMovesWithTheLeader();
    AnEntryInFlightIsKeptOrCut();
    WithoutAQuorumNothingMoves();
    AWatchEndsAfterItsPosition();
    TheFirstOwnerGoesThroughTheLog();
    EveryMemberRetainsByItsOwnFile();
    TheLeaderDecidesALoss();
    APositionIsDurableBeforeAChange();
    AnEarlierLossSparesTheNextSlot();
    ADroppedColumnLosesItsSlots();
    ACollectedChunkKeepsItsHistory();
    ACollectionSharesItsSyncs();
    RetentionLetsOthersIn();
    NoTermBeginsAfterAStop();
    TheThreadsMoveTheSlots();
    return 0;
}
