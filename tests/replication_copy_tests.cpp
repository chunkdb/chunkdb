// The slots and the feed archive in the copy of a member's directory
// (docs/design/SYNCHRONOUS_WRITES.md, Copying the directory).
//
// Only the position of a slot moves on the tables of one member here, without
// an entry of the log.

#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "archive_base_format.hpp"
#include "backup.hpp"
#include "checkpoint.hpp"
#include "chunkdb/table_catalog.hpp"
#include "durability_io.hpp"
#include "feed_slot_records.hpp"
#include "feed_slots.hpp"
#include "file_permissions.hpp"
#include "replication_cluster.hpp"
#include "replication_writes.hpp"
#include "txn_test_utils.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;

// Stops a copy when it first reaches a point of table t, until the test lets
// it go.
class HeldCopy final : public BackupTestHook {
  public:
    HeldCopy(TableCatalog& catalog, Point point) : catalog_(catalog), point_(point) { catalog_.SetBackupHookForTests(this); }
    ~HeldCopy() override { catalog_.SetBackupHookForTests(nullptr); }
    void Run(Point point, std::string_view table, std::uint64_t) override {
        if (point != point_ || table != "t") return;
        std::unique_lock lock(mutex_);
        if (std::exchange(reached_, true)) return;
        changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, 60s, [&] { return reached_; }));
    }
    void Release() {
        std::lock_guard lock(mutex_);
        released_ = true;
        changed_.notify_all();
    }

  private:
    TableCatalog& catalog_;
    const Point point_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool reached_ = false;
    bool released_ = false;
};

struct Change {
    std::uint64_t revision = 0U;
    std::uint64_t value = 0U;
    friend bool operator==(const Change&, const Change&) = default;
};
using Changes = std::vector<Change>;

std::filesystem::path TablePath(const std::filesystem::path& root) { return root / "tables" / "t"; }
std::filesystem::path ArchivePath(const std::filesystem::path& root) { return TablePath(root) / kFeedArchiveDirName; }

std::size_t Segments(const std::filesystem::path& root) {
    const auto archive = ArchivePath(root);
    if (!std::filesystem::exists(archive)) return 0U;
    std::size_t count = 0U;
    for (const auto& file : std::filesystem::directory_iterator(archive))
        if (file.path().extension() == ".wal") ++count;
    return count;
}

// The descriptor of the state before the segment that starts at `first`.
std::filesystem::path BasePath(const std::filesystem::path& root, std::uint64_t first) {
    return ArchivePath(root) / ArchiveBaseFileName({0, 0}, 2U, first);
}

// Creates slot `s` of table t with A as the leader and returns its position.
std::uint64_t CreateSlot(const Cluster& group) {
    Session session(group.catalogs[0]);
    Expect(group.Write(0U, 1U, session, "CREATE SLOT 's' ON t"), "+OK\r\n");
    return group.catalogs[0]->Require("t")->ListFeedSlots(true).front().position.revision;
}

FeedSlot Slot(const Cluster& group, std::size_t member) {
    const auto slots = group.catalogs[member]->Require("t")->ListFeedSlots(true);
    assert(slots.size() == 1U && slots.front().name == "s");
    return slots.front();
}

// What an entry of the log does with the slot. Its file still has the old
// record.
void Decide(const Cluster& group, std::size_t member, const FeedSlotDecision& decision) {
    const std::vector<FeedSlotDecision> decisions{decision};
    const auto lease = group.catalogs[member]->Require("t")->Acquire();
    FeedSlotTestAccess::Slots(lease->store()).ApplyProgress(lease->store().CompletedRevision().value(), decisions);
}

// Moves the WAL of chunk 0 0 to the archive.
void Seal(const Cluster& group, std::size_t member) {
    const auto lease = group.catalogs[member]->Require("t")->Acquire();
    lease->store().CheckpointForTests(0, 0);
}

// Every change after a position, as a slot delivers it.
Changes History(const Cluster& group, std::size_t member, std::uint64_t after) {
    const auto table = group.catalogs[member]->Require("t");
    {
        const auto lease = table->Acquire();
        FeedSlotTestAccess::Slots(lease->store()).Sync(lease->store().CompletedRevision().value());
    }
    auto reader = table->ReadFeedArchive({table->store_id(), after});
    Changes changes;
    while (const auto entry = reader.Next()) {
        assert(entry->blocks.size() == 1U);
        changes.push_back({entry->position.revision, std::get<std::uint64_t>(entry->blocks.front().after.value().at(0U))});
    }
    return changes;
}

// Writes block 0 0 of table t and returns the change.
Change Write(const Cluster& group, std::size_t leader, std::size_t voter, Session& session, std::uint64_t value) {
    return {Revision(group.Write(leader, voter, session, "SET BLOCK 0 0 IN t n = " + std::to_string(value))), value};
}

// C needs entries that the log of A no longer has.
void OfferDirectory(const Cluster& group) {
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    assert(group[2].WantedDirectory()->leader == Id("a"));
}

std::filesystem::path CopyPath(const Cluster& group) { return std::filesystem::canonical(group.temp.path()) / "copy"; }

// The copy that MakeCopy takes, on any member.
void CopyTables(const Cluster& group, std::size_t member) {
    const auto target = CopyPath(group);
    std::filesystem::remove_all(target);
    if (!CreateOwnerOnlyDirectory(target)) Expect("an existing copy", "a new directory");
    const auto cut = group.Writes(member).CutForCopy();
    BackupOptions options;
    options.private_copy = true;
    options.cut = cut.get();
    options.feed_archive = true;
    (void)group.catalogs[member]->BackupTo(target, options);
    std::ostringstream report;
    if (VerifyTableDirectory(TablePath(target), report).errors != 0U) Expect(report.str(), "a clean table");
}

FeedSlotRecord CopiedSlot(const Cluster& group, std::size_t member, const std::filesystem::path& root) {
    const auto epoch = group.catalogs[member]->Require("t")->store_id();
    auto records = ReadFeedSlotRecords(TablePath(root), epoch, 2U).value();
    assert(records.slots.size() == 1U && records.slots.front().name == "s");
    return std::move(records.slots.front());
}

// C gets its directory from A, slot and history included. It keeps both over a
// restart, goes on with the log and serves the slot as the next leader.
void ACopiedMemberHasTheHistoryOfASlot() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    const auto created = CreateSlot(group);
    Session s(group.catalogs[0]);
    Changes changes;
    for (std::uint64_t value = 2U; value <= 5U; ++value) {
        changes.push_back(Write(group, 0U, 1U, s, value));
        if (value != 5U) Seal(group, 0U);
    }
    // The file of the slot still has its first position, so A keeps the
    // segment before this one. The copy needs neither.
    const auto acknowledged = changes.front().revision;
    Decide(group, 0U, {.name = "s", .position = acknowledged});
    changes.erase(changes.begin());
    assert(created < acknowledged && Segments(group.Path(0U)) == 3U && History(group, 0U, acknowledged) == changes);

    OfferDirectory(group);
    TakeDirectory(group, 0U);
    const auto expect = [&] {
        const auto slot = Slot(group, 2U);
        assert(slot.position.revision == acknowledged && !slot.lost && !slot.resync);
        assert(History(group, 2U, acknowledged) == changes);
    };
    expect();
    assert(Segments(group.Path(2U)) == 2U);
    group.Crash(2U);
    expect();

    // The WAL that came with the copy becomes a segment here.
    changes.push_back(Write(group, 0U, 1U, s, 6U));
    group.CatchUp(0U, 2U);
    Seal(group, 2U);
    assert(Segments(group.Path(2U)) == 3U);
    expect();

    s.Close();
    group.Kill(0U);
    group.Elect(2U, 1U);
    Session next(group.catalogs[2]);
    changes.push_back(Write(group, 2U, 1U, next, 7U));
    expect();
    next.Close();
    group.ExpectClean(2U);
}

// The slot moves on while the files are linked. What the copied position needs
// stays until then, and goes afterwards.
void ASlotThatMovesOnLeavesTheCopyWhole() {
    Cluster group;
    group.Elect(0U, 1U);
    const auto created = CreateSlot(group);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    std::uint64_t last = 0U;
    for (std::uint64_t value = 2U; value <= 4U; ++value) {
        last = Write(group, 0U, 1U, s, value).revision;
        group.CatchUp(0U, 1U);
        if (value != 4U) Seal(group, 1U);
    }
    const auto retain = [&](const auto& work) {
        const auto lease = group.catalogs[1]->Require("t")->Acquire();
        work(FeedSlotTestAccess::Slots(lease->store()));
    };
    {
        HeldCopy held(*group.catalogs[1], BackupTestHook::Point::kAfterCut);
        auto copying = std::async(std::launch::async, [&] { CopyTables(group, 1U); });
        held.Wait();
        Decide(group, 1U, {.name = "s", .position = last});
        retain([](FeedSlots& slots) { slots.MakeProgressDurable(); });
        const auto held_back = Segments(group.Path(1U));
        // Lets the copy end before the test reports it.
        held.Release();
        copying.get();
        assert(held_back == 2U);
    }
    assert(CopiedSlot(group, 1U, CopyPath(group)).written == created && Segments(CopyPath(group)) == 2U);
    assert(Slot(group, 1U).position.revision == last);
    retain([](FeedSlots& slots) { slots.Retain(); });
    assert(Segments(group.Path(1U)) == 0U);
}

// A stopped checkpoint leaves the new image beside its WAL, and only the
// archive has the state before that WAL. A stopped removal leaves a descriptor
// without its image, which no reader needs and C would refuse.
void ACopyHasTheBasesOfItsHistory() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    (void)CreateSlot(group);
    Session s(group.catalogs[0]);
    const auto removed = Write(group, 0U, 1U, s, 2U).revision;
    Seal(group, 0U);
    const auto descriptor = LoadFile(BasePath(group.Path(0U), removed));
    Decide(group, 0U, {.name = "s", .position = removed});
    {
        const auto lease = group.catalogs[0]->Require("t")->Acquire();
        FeedSlotTestAccess::Slots(lease->store()).MakeProgressDurable();
    }
    assert(!std::filesystem::exists(BasePath(group.Path(0U), removed)));

    Changes changes{Write(group, 0U, 1U, s, 3U)};
    AtomicWrite(BasePath(group.Path(0U), removed), descriptor, true, true);
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_CHECKPOINT_WAL_REMOVE_FAIL_ONCE", "1");
        assert(Throws([&] { Seal(group, 0U); }));
    }
    const auto first = changes.front().revision;
    assert(Segments(group.Path(0U)) == 0U && std::filesystem::exists(BasePath(group.Path(0U), first)));
    changes.push_back(Write(group, 0U, 1U, s, 4U));

    OfferDirectory(group);
    TakeDirectory(group, 0U);
    assert(!std::filesystem::exists(BasePath(group.Path(2U), removed)));
    assert(std::filesystem::exists(BasePath(group.Path(2U), first)));
    assert(History(group, 2U, removed) == changes);
    Seal(group, 2U);
    assert(Segments(group.Path(2U)) == 1U && History(group, 2U, removed) == changes);
    group.ExpectClean(2U);
}

// A backup has the slots of its cut, not of their file, and no archive. A lost
// slot needs none in a copy either.
void OnlyALiveSlotOfAMemberNeedsTheArchive() {
    Cluster group;
    group.Elect(0U, 1U);
    const auto created = CreateSlot(group);
    Session s(group.catalogs[0]);
    const auto written = Write(group, 0U, 1U, s, 2U).revision;
    Seal(group, 0U);
    (void)Write(group, 0U, 1U, s, 3U);
    Seal(group, 0U);
    Decide(group, 0U, {.name = "s", .position = written});
    const auto backup = std::filesystem::canonical(group.temp.path()) / "backup";
    (void)group.catalogs[0]->BackupTo(backup, {});
    assert(CopiedSlot(group, 0U, group.Path(0U)).written == created);
    assert(CopiedSlot(group, 0U, backup).written == written);
    assert(!std::filesystem::exists(ArchivePath(backup)));

    Decide(group, 0U, {.name = "s", .lost = true});
    CopyTables(group, 0U);
    assert(CopiedSlot(group, 0U, CopyPath(group)).lost);
    assert(Segments(group.Path(0U)) == 2U && !std::filesystem::exists(ArchivePath(CopyPath(group))));
}

}  // namespace

int main() {
    ACopiedMemberHasTheHistoryOfASlot();
    ASlotThatMovesOnLeavesTheCopyWhole();
    ACopyHasTheBasesOfItsHistory();
    OnlyALiveSlotOfAMemberNeedsTheArchive();
    return 0;
}
