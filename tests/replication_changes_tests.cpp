// Changes of whole tables in a replication group with synchronous writes
// (docs/design/SYNCHRONOUS_WRITES.md): the marker that names the last change
// begun in a directory, what a restart takes from it, and tables that entries
// find by their epoch.
//
// The group of replication_cluster.hpp runs step by step.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <ios>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using Bytes = std::vector<std::uint8_t>;

constexpr const char* kBeforeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE";
constexpr const char* kAfterMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE";
constexpr const char* kCompact = "COMPACT TOMBSTONES t BEFORE 18446744073709551615";

// Empty if there is none.
Bytes Marker(const std::filesystem::path& root) {
    const auto path = root / kReplicationApplyName;
    return std::filesystem::exists(path) ? LoadFile(path) : Bytes{};
}

StoreId DirectoryId(const std::filesystem::path& root) { return ReadDataDirManifest(root).value().data_dir_id; }

// The marker of the last entry that this member applied.
Bytes MarkerOfLast(const Cluster& group, std::size_t member) {
    const auto entry = group[member].ReadyEntry(group[member].Status().committed.index);
    return EncodeApplyDecision(DirectoryId(group.Path(member)), entry.position, crypto::Sha256Of(entry.payload));
}

std::uint64_t CheckpointUpdates(const std::shared_ptr<TableCatalog>& catalog, const std::string& table) {
    return catalog->Require(table)->Info().options.checkpoint_update_interval;
}

std::uint64_t DeletionFloor(const std::shared_ptr<TableCatalog>& catalog, const std::string& table) {
    const auto lease = catalog->Require(table)->Acquire();
    return lease->store().RetainedDeletionFloor();
}

std::string Verified(const std::filesystem::path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
    return report.str();
}

// Every member names the change it begins, also one that changes nothing
// there. Writes leave the marker alone.
void EveryChangeLeavesItsMarker() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    for (std::size_t i = 0U; i < 2U; ++i) assert(Marker(group.Path(i)).empty());
    unsigned int value = 1U;
    for (const std::string statement : {"CREATE TABLE fresh (n u16) CHUNK 4 x 4", "ALTER TABLE t ADD COLUMN m u16 DEFAULT 4",
             "ALTER TABLE t SET checkpoint_updates = 77", "ALTER TABLE t SET checkpoint_updates = 77", kCompact,
             "DROP TABLE other"}) {
        const auto reply = group.Write(0U, 1U, s, statement);
        if (statement == kCompact) (void)Revision(reply);
        else Expect(reply, "+OK\r\n");
        group.CatchUp(0U, 1U);
        for (std::size_t i = 0U; i < 2U; ++i) {
            const auto marker = Marker(group.Path(i));
            assert(!marker.empty() && marker == MarkerOfLast(group, i));
        }
        const auto entry = group[1].ReadyEntry(group[1].Status().committed.index);
        assert(ScopeOfChange(entry));
        if (IsDefinitionEntry(entry)) assert(DecodeChangeEntry(entry.payload).created_ms != 0U);
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = " + std::to_string(++value)));
        group.CatchUp(0U, 1U);
        for (std::size_t i = 0U; i < 2U; ++i) assert(Marker(group.Path(i)) != MarkerOfLast(group, i));
    }
    // The file stays. Only a marker above the applied position is work.
    group.Kill(1U);
    ExpectPart(Verified(group.Path(1U)), "replication_apply_pending");
    group.Open(1U);
    group.catalogs[1].reset();
    assert(!Marker(group.Path(1U)).empty());
    assert(Verified(group.Path(1U)).find("replication_apply_pending") == std::string::npos);
    group.Open(1U);
}

// The marker says that every earlier write of the table is durable, so the WAL
// must be synced before it. A restart skips those writes.
void AMarkerFollowsTheWritesOfItsTable() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    unsigned int value = 1U;
    for (const std::string statement : {kCompact, "ALTER TABLE t ADD COLUMN m u16 DEFAULT 4",
             "ALTER TABLE t SET checkpoint_updates = 77", "ALTER TABLE t SET checkpoint_updates = 77"}) {
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = " + std::to_string(++value)));
        group.CatchUp(0U, 1U);
        const std::array<Bytes, 2U> before{Marker(group.Path(0U)), Marker(group.Path(1U))};
        std::array<std::atomic<bool>, 2U> durable{};
        SetFileSyncObserverForTests([&](const std::filesystem::path& path) {
            if (path.extension() != ".wal") return;
            for (std::size_t i = 0U; i < 2U; ++i)
                if (path.generic_string().find('/' + group.names[i] + "/tables/t/") != std::string::npos &&
                        Marker(group.Path(i)) == before[i])
                    durable[i] = true;
        });
        const auto reply = group.Write(0U, 1U, s, statement);
        group.CatchUp(0U, 1U);
        SetFileSyncObserverForTests({});
        if (statement == kCompact) (void)Revision(reply);
        else Expect(reply, "+OK\r\n");
        for (std::size_t i = 0U; i < 2U; ++i) assert(durable[i] && Marker(group.Path(i)) != before[i]);
    }
}

// A change of options leaves nothing in the table that tells it from an
// earlier one. The marker proves that its entry was committed, and nothing
// proves that of the entry after it.
void AMarkerProvesItsOwnCommit() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = 77"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    const auto first = group[0].Status().committed;
    group.Crash(1U);
    assert(group[1].Status().committed == first && group.Writes(1U).Applied() == first.index);

    auto reply = std::async(std::launch::async, [&] { return s.Run("ALTER TABLE t SET checkpoint_updates = 88"); });
    group.AwaitPending(0U, 1U);
    while (group[1].Status().last != group[0].Status().last) (void)group.Deliver(0U, 1U);
    assert(group[1].Status().committed == first);
    group.Crash(1U);
    assert(group[1].Status().committed == first && group[1].Status().last != first);
    assert(CheckpointUpdates(group.catalogs[1], "t") == 77U);
    group.Commit(0U, 2U);
    Expect(reply.get(), "+OK\r\n");
    group.CatchUp(0U, 1U);
    assert(CheckpointUpdates(group.catalogs[1], "t") == 88U);
}

// The next change must not begin once one failed, also if that happened after
// the applying thread took its entry. Its marker would declare the failed one
// finished, and a restart would never make it.
void AChangeAfterAFailedOneNeverBegins() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = 77"), "+OK\r\n");
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    const auto second = group[1].Status().committed;
    std::vector<std::string> began;
    std::promise<void> release;
    group.Writes(1U).SetTableChangeHookForTests([&](const std::string& table) {
        began.push_back(table);
        if (table != "fresh") return;
        release.get_future().wait();
        throw std::runtime_error("no space");
    });
    bool reached = false;
    group.Writes(1U).SetEntryHookForTests([&](DirectoryLogPosition position) {
        if (position != second) return;
        reached = true;
        release.set_value();
        group.Writes(1U).AwaitTableChange();
    });
    group.Drain(1U);
    assert(reached && group.Writes(1U).Failed());
    assert(began == std::vector<std::string>{"fresh"} && Marker(group.Path(1U)).empty());
    group.Crash(1U);
    group.CatchUp(0U, 1U);
    assert(group.catalogs[1]->Find("fresh") && CheckpointUpdates(group.catalogs[1], "t") == 77U);
}

// A member can also fail for another reason while a change waits for its first
// step, on the leader in the statement and on another member in its thread.
void AFailedMemberMarksNoChange() {
    for (const std::size_t member : {0U, 1U}) {
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        Session s(group.catalogs[0]);
        group.Writes(member).SetTableChangeHookForTests([&](const std::string&) {
            group[member].Fence();
            (void)group.Writes(member).Step();
        });
        const auto reply = group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = 77");
        if (member == 0U) {
            ExpectPart(reply, "OUTCOME_UNKNOWN stage=replication_quorum reason=storage");
        } else {
            Expect(reply, "+OK\r\n");
            while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
            group.Drain(1U);
        }
        assert(group.Writes(member).Failed() && Marker(group.Path(member)).empty());
        s.Close();
        group.Crash(member);
        if (member == 0U) group.Elect(1U, 2U);
        group.CatchUp(1U - member, member);
        assert(CheckpointUpdates(group.catalogs[member], "t") == 77U);
    }
}

// A restart passes over a finished change and the writes before it. The table
// keeps the revision that only the change has, so that this member never gives
// it again as a leader, and the results of the writes stay. Only the marker
// tells that the last change was committed.
void AFinishedChangeKeepsItsRevision() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 4 0 IN t n = 5 ID $1", {"kept"}));
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 40 0 IN other n = 5"));
    (void)Revision(group.Write(0U, 1U, s, "DELETE BLOCK 40 0 FROM other"));
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = 77"), "+OK\r\n");
    (void)Revision(group.Write(0U, 1U, s, "COMPACT TOMBSTONES other BEFORE 18446744073709551615"));
    // Its marker makes the two others finished ones.
    Expect(group.Write(0U, 1U, s, "ALTER TABLE words SET checkpoint_updates = 88"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    const std::array<std::uint64_t, 3U> positions{group.Position(0U, "t"), group.Position(0U, "other"),
        group.Position(0U, "words")};
    s.Close();
    const auto last = group[1].Status().committed;
    assert(Marker(group.Path(1U)) == MarkerOfLast(group, 1U));
    group.Crash(1U);
    assert(group[1].Status().committed == last && group.Writes(1U).Applied() == last.index);
    assert(group.Position(1U, "t") == positions[0] && group.Position(1U, "other") == positions[1]);
    assert(group.Position(1U, "words") == positions[2]);
    assert(CheckpointUpdates(group.catalogs[1], "t") == 77U && CheckpointUpdates(group.catalogs[1], "words") == 88U);
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    Expect(next.Run("GET BLOCK 4 0 FROM t"), Row(5U));
    Expect(next.Run("GET BLOCK 40 0 FROM other"), "_\r\n");
    assert(next.Run("SHOW COMMIT $1", {"kept"}).starts_with('%'));
    assert(Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 6")) > positions[0]);
    assert(Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN other n = 6")) > positions[1]);
}

// The entries of a table name it as it was called when they were staged. Here
// the directory of a stopped member has another name, as after a rename.
void EntriesFollowTheEpochOfTheirTable() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto write = [&](unsigned int value) {
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = " + std::to_string(value)));
        group.CatchUp(0U, 1U);
        for (const auto& file : std::filesystem::recursive_directory_iterator(group.Path(1U) / "tables" / "t"))
            if (file.path().extension() == ".wal" && file.path().string().find("feed") == std::string::npos)
                return file.path();
        assert(false);
        return std::filesystem::path{};
    };
    const auto wal = write(69U);
    group.Writes(1U).MakeAppliedDurable();
    const auto kept = std::filesystem::file_size(wal);
    (void)write(70U);
    const auto first = std::filesystem::file_size(wal);
    (void)write(71U);
    group.Kill(1U);
    // A power loss keeps the second unsynced frame and not the first.
    {
        std::fstream file(wal, std::ios::binary | std::ios::in | std::ios::out);
        file.seekp(static_cast<std::streamoff>(kept));
        const std::string hole(static_cast<std::size_t>(first - kept), '\0');
        file.write(hole.data(), static_cast<std::streamsize>(hole.size()));
        assert(file.good());
    }
    const auto tables = group.Path(1U) / "tables";
    std::filesystem::rename(tables / "t", tables / "moved");
    group.Open(1U);
    group.CatchUp(0U, 1U);
    Session member(group.catalogs[1]);
    ExpectPart(member.Run("GET BLOCK 0 0 FROM t"), "NO_TABLE");
    Expect(member.Run("GET BLOCK 0 0 FROM moved"), Row(71U));
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 72"));
    group.CatchUp(0U, 1U);
    Expect(member.Run("GET BLOCK 0 0 FROM moved"), Row(72U));
    group.Writes(1U).MakeAppliedDurable();
    assert(group[1].Status().applied_durable == group[1].Status().committed.index);
    member.Close();
    group.ExpectClean(1U);
}

// After a DROP the start looks for the table under every name in tables/. A
// file there is no table, also with a valid name.
void AStartPassesOverForeignFiles() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 7"));
    Expect(group.Write(0U, 1U, s, "DROP TABLE other"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = 77"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.Kill(1U);
    for (const char* const name : {"notes", "other"}) {
        std::ofstream file(group.Path(1U) / "tables" / name);
        file << "not a table";
        assert(file.good());
    }
    group.Open(1U);
    assert(!group.catalogs[1]->Find("other") && !group.catalogs[1]->Find("notes"));
    assert(CheckpointUpdates(group.catalogs[1], "t") == 77U);
}

// The entry of the marker is in the log of this directory, or its tables have
// a change that nothing here describes.
void AMarkerWithoutItsEntryStopsTheStart() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = 77"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    const auto entry = group[1].ReadyEntry(group[1].Status().committed.index);
    group.Kill(1U);
    const auto root = group.Path(1U);
    const auto path = root / kReplicationApplyName;
    const auto valid = Marker(root);
    const auto directory = DirectoryId(root);
    const auto payload = crypto::Sha256Of(entry.payload);
    auto other = payload;
    other[0] ^= 1U;
    auto foreign = directory;
    foreign[0] ^= 1U;
    auto later = entry.position;
    ++later.index;
    auto term = entry.position;
    ++term.term;
    auto damaged = valid;
    damaged.back() ^= 1U;
    const std::vector<Bytes> refused{EncodeApplyDecision(directory, entry.position, other),
        EncodeApplyDecision(foreign, entry.position, payload), EncodeApplyDecision(directory, later, payload),
        EncodeApplyDecision(directory, term, payload), damaged, Bytes(valid.begin(), valid.end() - 1)};
    for (const auto& marker : refused) {
        AtomicWrite(path, marker, true, true);
        assert(Throws([&] { group.Open(1U); }));
        std::ostringstream report;
        assert(VerifyDataDirectory(root, report).errors != 0U);
        ExpectPart(report.str(), "replication_log_invalid");
    }
    AtomicWrite(path, valid, true, true);
    group.Open(1U);
    assert(CheckpointUpdates(group.catalogs[1], "t") == 77U);
}

void VerifyNamesTheOrigin() {
    const test::ScopedTempDir temp{"chunkdb-origin"};
    const auto root = temp.path() / "data";
    CatalogConfig config;
    config.data_dir = root;
    (void)std::make_shared<TableCatalog>(config);
    assert(Verified(root).find("replication_origin") == std::string::npos);
    auto manifest = ReadDataDirManifest(root).value();
    ReplicationOrigin origin;
    origin.group[0] = 0xabU;
    origin.position = {3U, 41U};
    SetDataDirReplicationOrigin(&manifest, origin);
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(manifest), true, true);
    const auto report = Verified(root);
    ExpectPart(report, "VERIFY info replication_origin");
    ExpectPart(report, "group=" + StoreIdHex(origin.group) + " term=3 index=41");
}

// One change, the points inside it, and whether a directory has it.
struct Change {
    const char* statement;
    // In the order in which the change reaches them.
    std::array<const char*, 2U> points;
    std::function<bool(const std::shared_ptr<TableCatalog>&)> made;
};

std::vector<Change> Changes() {
    std::vector<Change> changes;
    changes.push_back({"CREATE TABLE fresh (n u16) CHUNK 4 x 4",
        {"CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_BEFORE_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE"},
        [](const auto& catalog) { return catalog->Find("fresh") != nullptr; }});
    changes.push_back({"ALTER TABLE t ADD COLUMN m u16 DEFAULT 4",
        {"CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_BEFORE_RENAME_ONCE", "CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_AFTER_RENAME_ONCE"},
        [](const auto& catalog) { return catalog->Require("t")->Info().schema.columns.size() == 2U; }});
    changes.push_back({"ALTER TABLE t SET checkpoint_updates = 77",
        {"CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_BEFORE_RENAME_ONCE", "CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_AFTER_RENAME_ONCE"},
        [](const auto& catalog) { return CheckpointUpdates(catalog, "t") == 77U; }});
    changes.push_back({"DROP TABLE other",
        {"CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_JOURNAL_ONCE", "CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_RENAME_ONCE"},
        [](const auto& catalog) { return catalog->Find("other") == nullptr; }});
    changes.push_back({kCompact,
        {"CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_DECISION_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_FINAL_INVENTORY_ONCE"},
        [](const auto& catalog) { return DeletionFloor(catalog, "t") != 0U; }});
    return changes;
}

CatalogConfig SingleConfig(const std::filesystem::path& root) {
    CatalogConfig config;
    config.data_dir = root;
    config.replication_elections = std::make_shared<ReplicationElectionOptions>();
    config.replication_sync_writes = std::make_shared<const ReplicationWriteOptions>();
    return config;
}

// A group of one voter decides alone, so its own threads finish a statement.
void Serve(const std::shared_ptr<TableCatalog>& catalog) {
    const auto& group = *catalog->replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
}

// Runs a change on the leader after writes that nothing made durable.
int LeaderChild(const std::filesystem::path& root, const char* statement, const char* point) {
    auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(catalog);
    Session s(catalog);
    (void)Revision(s.Run("SET BLOCK 0 0 IN t n = 7"));
    (void)Revision(s.Run("SET BLOCK 0 0 IN other n = 7"));
    txn_test::ScopedEnv failpoint(point, "1");
    (void)s.Run(statement);
    return 3;
}

// The same on B, where the change follows the log. Nothing in the files of B
// says that its entry was committed. The parent finds the directory in `out`.
int FollowerChild(const std::filesystem::path& out, const char* statement, const char* point) {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 7"));
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 7"));
    (void)group.Write(0U, 1U, s, statement);
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    std::ofstream(out) << group.Path(1U).string();
    txn_test::ScopedEnv failpoint(point, "1");
    group.Drain(1U);
    return 3;
}

// Stops again while the start finishes the change.
int OpenChild(const std::filesystem::path& root, const char* point) {
    txn_test::ScopedEnv failpoint(point, "1");
    (void)std::make_shared<TableCatalog>(SingleConfig(root));
    return 3;
}

void ExpectCrash(const std::string& executable, const std::vector<std::string>& arguments) {
    test::ChildProcess child(executable, arguments);
    if (const auto code = child.Wait(); code != 86)
        Expect(arguments.back() + " exited " + std::to_string(code) + '\n' + child.Output(), "86");
}

// The writes before the change are there, whether the marker covers them or
// not, and the change is complete or absent.
void ExpectState(const std::shared_ptr<TableCatalog>& catalog, const Change& change, bool made) {
    assert(change.made(catalog) == made);
    Session s(catalog);
    ExpectPart(s.Run("GET BLOCK 0 0 FROM t"), "\r\n:7\r\n");
    if (catalog->Find("other")) Expect(s.Run("GET BLOCK 0 0 FROM other"), Row(7U));
}

void LeaderCrashBoundaries(const std::string& executable) {
    Cluster group(1U);
    group.catalogs[0].reset();
    const auto root = group.temp.path() / "crashed";
    for (const auto& change : Changes()) {
        for (const char* const point : {kBeforeMarker, kAfterMarker, change.points[0], change.points[1]}) {
            std::filesystem::remove_all(root);
            CopyDirectory(group.Path(0U), root);
            ExpectCrash(executable, {"--leader-child", root.string(), change.statement, point});
            (void)Verified(root);
            auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
            if (point != kBeforeMarker) ExpectState(catalog, change, true);
            // The only voter has the entry, so its next term keeps it.
            Serve(catalog);
            ExpectState(catalog, change, true);
            catalog.reset();
            assert(Verified(root).find("replication_apply_pending") == std::string::npos);
        }
    }
}

void FollowerCrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-changes"};
    const auto out = temp.path() / "directory";
    for (const auto& change : Changes()) {
        for (const char* const point : {kBeforeMarker, kAfterMarker, change.points[0], change.points[1]}) {
            ExpectCrash(executable, {"--follower-child", out.string(), change.statement, point});
            std::string directory;
            std::getline(std::ifstream(out), directory);
            const std::filesystem::path root(directory);
            const bool began = point != kBeforeMarker;
            ExpectPart(Verified(root), "replication_apply_pending");
            if (point == kAfterMarker) ExpectCrash(executable, {"--open-child", directory, change.points[0]});
            for (unsigned int i = 0U; i < 2U; ++i) {
                ExpectState(std::make_shared<TableCatalog>(SingleConfig(root)), change, began);
                assert(Verified(root).find("replication_apply_pending") == std::string::npos);
            }
            std::filesystem::remove_all(root.parent_path());
        }
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 5 && std::string_view(argv[1]) == "--leader-child") return LeaderChild(argv[2], argv[3], argv[4]);
    if (argc == 5 && std::string_view(argv[1]) == "--follower-child") return FollowerChild(argv[2], argv[3], argv[4]);
    if (argc == 4 && std::string_view(argv[1]) == "--open-child") return OpenChild(argv[2], argv[3]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        LeaderCrashBoundaries(argv[0]);
        FollowerCrashBoundaries(argv[0]);
        return 0;
    }
    EveryChangeLeavesItsMarker();
    AMarkerFollowsTheWritesOfItsTable();
    AMarkerProvesItsOwnCommit();
    AChangeAfterAFailedOneNeverBegins();
    AFailedMemberMarksNoChange();
    AFinishedChangeKeepsItsRevision();
    EntriesFollowTheEpochOfTheirTable();
    AStartPassesOverForeignFiles();
    AMarkerWithoutItsEntryStopsTheStart();
    VerifyNamesTheOrigin();
}
