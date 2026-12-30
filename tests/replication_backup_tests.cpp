// BACKUP on the members of a replication group (docs/design/BACKUP_DESIGN.md):
// one applied entry for every table, users, request IDs and the manifest,
// beside writes, table changes, new leaders and installed directories.
//
// The group of replication_cluster.hpp runs step by step.
//
// --measure-pause <chunks> prints how long a backup of so many chunk files
// holds up writes.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "backup.hpp"
#include "backup_metadata_test_access.hpp"
#include "checkpoint.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "file_permissions.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_push.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
    // A copy that has the exclusive gate waits only for the change of a table
    // that runs.
    static void AwaitCopyBehindAChange(ReplicationWrites& writes) { AwaitQueue(writes.exclusive_, 1U); }
    // Somebody else owns the gate.
    static void AwaitCopyAtTheApplyGate(ReplicationWrites& writes) { AwaitQueue(writes.apply_, 2U); }

  private:
    // The owner counts too.
    static void AwaitQueue(WriteGate& gate, std::size_t count) {
        const auto queued = [&] {
            std::lock_guard lock(gate.mutex_);
            return gate.queue_.size();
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

// Stops a backup when it first reaches a point, until the test lets it go.
class HeldBackup final : public BackupTestHook {
  public:
    HeldBackup(TableCatalog& catalog, Point point, std::string_view table = {})
        : catalog_(catalog), point_(point), table_(table) {
        catalog_.SetBackupHookForTests(this);
    }
    ~HeldBackup() override { catalog_.SetBackupHookForTests(nullptr); }
    void Run(Point point, std::string_view table, std::uint64_t) override {
        if (point != point_ || (!table_.empty() && table != table_)) return;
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
    const std::string table_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool reached_ = false;
    bool released_ = false;
};

std::filesystem::path Root(const Cluster& group) { return std::filesystem::canonical(group.temp.path()); }

// The --backup-dir of every server of a test.
std::filesystem::path Backups(const Cluster& group) {
    const auto path = Root(group) / "backups";
    if (!std::filesystem::exists(path) && !CreateOwnerOnlyDirectory(path)) Expect("no directory", "the backup directory");
    return path;
}

// A session that takes backups, on a member or on a standalone directory.
struct Server {
    std::shared_ptr<TableCatalog> catalog;
    CommandEngine engine;
    SessionState state{};

    Server(const Cluster& group, std::shared_ptr<TableCatalog> source)
        : catalog(std::move(source)),
          engine(EngineConfig{.require_auth = false, .backup_dir = Backups(group), .txn_max_duration = 60s}, catalog) {
        assert(Run("HELLO 3").starts_with('%'));
    }
    std::string Run(const std::string& line, const Parameters& parameters = {}, BackupStreamTransport* stream = nullptr) {
        return engine.Execute(state, line + "\r\n", parameters, nullptr, nullptr, stream);
    }
};

struct Position {
    std::string group{};
    std::string member{};
    DirectoryLogPosition entry{};
};

// The last field of a reply of BACKUP TO with this many fields.
Position ReplyPosition(const std::string& reply, std::size_t fields = 5U) {
    if (!reply.starts_with('%')) Expect(reply, "the reply of a backup");
    const auto map = DecodeReplicationValue(reply);
    assert(map.items.size() == 2U * fields && map.items[2U * fields - 2U].text == "replication");
    const auto& cut = map.items.back();
    assert(cut.type == '%' && cut.items.size() == 8U);
    assert(cut.items[0].text == "group_id" && cut.items[2].text == "member_id");
    assert(cut.items[4].text == "term" && cut.items[6].text == "index");
    return {.group = std::string(cut.items[1].text), .member = std::string(cut.items[3].text),
        .entry = {cut.items[5].unsigned_value, cut.items[7].unsigned_value}};
}

// Restores a backup of `source`, a directory or a stream file, and opens it
// as a standalone writer.
std::shared_ptr<TableCatalog> Restore(const std::filesystem::path& source) {
    const auto target = source.parent_path().parent_path() / ("restored-" + source.filename().string());
    RestoreBackup(source, target);
    std::ostringstream report;
    if (VerifyDataDirectory(target, report).errors != 0U) Expect(report.str(), "a clean directory");
    CatalogConfig config;
    config.data_dir = target;
    return std::make_shared<TableCatalog>(config);
}

struct Chunk {
    std::string table;
    std::int64_t x = 0;
};

void ExpectSameChunk(TableCatalog& source, TableCatalog& restored, const Chunk& chunk) {
    const auto expected = source.Require(chunk.table)->Acquire();
    const auto actual = restored.Require(chunk.table)->Acquire();
    const auto revision = expected->store().GetChunkVersion(chunk.x, 0);
    assert(revision != 0U && actual->store().GetChunkVersion(chunk.x, 0) == revision);
    assert(actual->store().ChunkCommitTimeForTests(chunk.x, 0) == expected->store().ChunkCommitTimeForTests(chunk.x, 0));
}

void ExpectStandalone(const Cluster& group, std::size_t member, const std::filesystem::path& backup, const Position& cut) {
    assert(cut.group == StoreIdHex(group.Group(member).membership->group) && cut.member == group.names[member]);
    const auto manifest = ReadDataDirManifest(backup).value();
    assert((manifest.features.incompat & kFeatureQuorumFailover) == 0U && !manifest.replication_membership);
    assert(!manifest.replication_term_vote);
    const auto origin = DataDirReplicationOrigin(manifest).value();
    assert(origin.group == group.Group(member).membership->group);
    assert(origin.genesis == group.Group(member).membership->genesis);
    assert(origin.position == cut.entry && origin.prefix == group[member].AppliedCut(cut.entry).value());
    for (const auto& entry : std::filesystem::recursive_directory_iterator(backup)) {
        const auto name = entry.path().filename().string();
        assert(!name.starts_with("chunkdb.replication") && name != "chunkdb.position");
    }
}

// A leader with an undecided entry and a follower with an entry that it has
// not applied each copy what they applied.
void EveryMemberBacksUpWhatItApplied() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto write = [&](const std::string& line) { return group.Write(0U, 1U, s, line); };
    (void)Revision(write("SET BLOCK 0 0 IN t n = 20"));
    (void)Revision(write("SET BLOCK 4 0 IN t n = 21"));
    (void)Revision(write("SET BLOCK 0 0 IN words w = 'copied'"));
    (void)Revision(write("SET BLOCK 40 0 IN t n = 1"));
    // An empty chunk that the leader has not collected.
    (void)Revision(write("DELETE BLOCK 40 0 FROM t"));
    Expect(write("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    (void)Revision(write("SET BLOCK 4 0 IN other n = 22"));
    group.CatchUp(0U, 1U);
    const auto followed = group[0].Status().committed;
    (void)Revision(write("SET BLOCK 0 0 IN other n = 23"));
    auto undecided = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 4 0 IN t n = 99"); });
    group.AwaitPending(0U, 1U);

    const std::array<DirectoryLogPosition, 2U> applied{group[0].Status().committed, followed};
    for (std::size_t i = 0U; i < 2U; ++i) {
        const auto name = group.names[i];
        Server member(group, group.catalogs[i]);
        const auto cut = ReplyPosition(member.Run("BACKUP TO '" + name + "'"));
        assert(cut.entry == applied[i]);
        ExpectStandalone(group, i, Backups(group) / name, cut);
        // The position follows the damaged chunks.
        const auto skipping = member.Run("BACKUP TO '" + name + "-checked' SKIP DAMAGED");
        assert(ReplyPosition(skipping, 6U).entry == applied[i]);

        Server restored(group, Restore(Backups(group) / name));
        const std::vector<Chunk> chunks{{"t", 0}, {"t", 1}, {"words", 0}, {"other", 1}};
        for (const auto& chunk : chunks) ExpectSameChunk(*group.catalogs[i], *restored.catalog, chunk);
        Expect(restored.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:20\r\n:4\r\n");
        Expect(restored.Run("GET BLOCK 4 0 FROM t"), "*2\r\n:21\r\n:4\r\n");
        Expect(restored.Run("GET BLOCK 40 0 FROM t"), "_\r\n");
        Expect(restored.Run("GET BLOCK 0 0 FROM other"), i == 0U ? Row(23U) : "_\r\n");
        // It is a standalone server, which also takes one table of the backup.
        (void)Revision(restored.Run("SET BLOCK 40 0 IN t n = 5"));
        assert(restored.Run("RESTORE TABLE t FROM '" + name + "' AS again").starts_with('%'));
        Expect(restored.Run("GET BLOCK 4 0 FROM again"), "*2\r\n:21\r\n:4\r\n");
        // A later backup of it still names the group.
        assert(restored.Run("BACKUP TO '" + name + "-later'").starts_with("%4\r\n"));
        assert(DataDirReplicationOrigin(ReadDataDirManifest(Backups(group) / (name + "-later")).value())->position == cut.entry);
    }
    group.Commit(0U, 1U);
    (void)Revision(undecided.get());
}

// A member can be copied before its first entry.
void AMemberWithoutEntriesHasABackup() {
    Cluster group(1U);
    Server member(group, group.catalogs[0]);
    const auto cut = ReplyPosition(member.Run("BACKUP TO 'first'"));
    assert(cut.entry == DirectoryLogPosition{});
    ExpectStandalone(group, 0U, Backups(group) / "first", cut);
    Server restored(group, Restore(Backups(group) / "first"));
    Expect(restored.Run("GET BLOCK 0 0 FROM t"), Row(1U));
}

// Every backup beside transactions over two tables has each of them completely
// or not at all.
void ABackupHasWholeTransactions() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    // The value of both tables by log index.
    std::map<std::uint64_t, std::uint64_t> expected;
    const auto commit = [&](std::uint64_t n) {
        const auto value = std::to_string(n);
        // A backup beside it may hold a table while the transaction begins.
        txn_test::BeginWithWrites([&] { return s.Run("BEGIN"); }, [&](const std::string& line) { return s.Run(line); },
            {"SET BLOCK 0 0 IN t n = " + value, "SET BLOCK 0 0 IN other n = " + value});
        ExpectPart(group.Write(0U, 1U, s, "COMMIT"), "versions");
        expected.emplace(group[0].Status().committed.index, n);
        group.CatchUp(0U, 1U);
    };
    commit(10U);
    std::atomic<bool> done{false};
    const auto root = Backups(group);
    std::vector<std::future<std::vector<BackupResult>>> members;
    for (std::size_t i = 0U; i < 2U; ++i)
        members.push_back(std::async(std::launch::async, [&, i] {
            std::vector<BackupResult> copies;
            do copies.push_back(group.catalogs[i]->BackupTo(root / (group.names[i] + std::to_string(copies.size())), {}));
            while (!done);
            return copies;
        }));
    for (std::uint64_t n = 11U; n < 21U; ++n) commit(n);
    done = true;
    for (std::size_t i = 0U; i < 2U; ++i) {
        const auto copies = members[i].get();
        for (std::size_t n = 0U; n < copies.size(); ++n) {
            Session restored(Restore(root / (group.names[i] + std::to_string(n))));
            const auto value = Row(expected.at(copies[n].replication.value().index));
            Expect(restored.Run("GET BLOCK 0 0 FROM t"), value);
            Expect(restored.Run("GET BLOCK 0 0 FROM other"), value);
        }
    }
}

// The change of a table waits for a pin of the backup, and the next entry of
// that table for the change. The backup gives way and has the change whole.
void ABackupGivesWayToATableChange() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Server member(group, group.catalogs[1]);
    // Every other table is pinned here.
    HeldBackup held(*group.catalogs[1], BackupTestHook::Point::kBeforeTablePin, "words");
    auto copying = std::async(std::launch::async, [&] { return member.Run("BACKUP TO 'changed'"); });
    held.Wait();
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    const auto altered = group[0].Status().committed;
    while (group[1].Status().committed != altered) (void)group.Deliver(0U, 1U);
    while (group.Writes(1U).Step()) {}
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5, m = 6"));
    const auto written = group[0].Status().committed;
    while (group[1].Status().committed != written) (void)group.Deliver(0U, 1U);
    auto applying = std::async(std::launch::async, [&] {
        while (group.Writes(1U).Step()) {}
    });
    held.Release();
    const auto cut = ReplyPosition(copying.get());
    applying.get();
    group.Drain(1U);
    assert(cut.entry == altered || cut.entry == written);
    Session restored(Restore(Backups(group) / "changed"));
    Expect(restored.Run("GET BLOCK 0 0 FROM t"), cut.entry == written ? "*2\r\n:5\r\n:6\r\n" : "*2\r\n:1\r\n:4\r\n");
}

// Leaders change before and after the cut, and at last nobody is left to form
// a quorum.
void ABackupNeedsNoLeader() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
    for (std::size_t i = 1U; i < 3U; ++i) group.CatchUp(0U, i);
    const auto root = Backups(group);
    const auto start = [&](std::size_t i, const std::string& name) {
        return std::async(std::launch::async, [&, i, name] { return group.catalogs[i]->BackupTo(root / name, {}); });
    };
    {
        HeldBackup leaving(*group.catalogs[0], BackupTestHook::Point::kBeforeTablePin);
        HeldBackup coming(*group.catalogs[1], BackupTestHook::Point::kBeforeTablePin);
        auto old = start(0U, "leaving");
        auto next = start(1U, "coming");
        leaving.Wait();
        coming.Wait();
        group.Elect(1U, 2U);
        group.CatchUp(1U, 0U);
        leaving.Release();
        coming.Release();
        const auto committed = group[1].Status().committed;
        for (auto* copy : {&old, &next}) {
            const auto cut = copy->get().replication.value();
            assert((DirectoryLogPosition{cut.term, cut.index} == committed));
        }
    }
    {
        const auto cut = group[1].Status().committed;
        HeldBackup held(*group.catalogs[1], BackupTestHook::Point::kBeforeCopy);
        auto copy = start(1U, "after");
        held.Wait();
        group.Elect(0U, 2U);
        group.CatchUp(0U, 1U);
        assert(group[1].Status().role == "follower" && group[1].Status().committed.index > cut.index);
        held.Release();
        assert(copy.get().replication.value().index == cut.index);
    }
    group.catalogs[1].reset();
    group.catalogs[2].reset();
    group.now += 1h;
    Server alone(group, group.catalogs[0]);
    ExpectPart(alone.Run("SET BLOCK 0 0 IN t n = 6"), "INVALID_ARGUMENT reason=");
    const auto last = ReplyPosition(alone.Run("BACKUP TO 'alone'"));
    assert(last.entry == group[0].Status().committed);
    for (const auto* name : {"leaving", "coming", "after", "alone"}) {
        Session restored(Restore(root / name));
        Expect(restored.Run("GET BLOCK 0 0 FROM t"), Row(5U));
    }
}

// A member that lost its vote keeps what it applied.
void ARemovedMemberHasABackup() {
    Cluster group;
    group.Elect(0U, 1U);
    for (std::size_t i = 1U; i < 3U; ++i) group.CatchUp(0U, i);
    const auto change = group[0].Propose(group[0].Status().state.term, false, "c");
    assert(change.refusal.empty());
    for (unsigned int i = 0U; i < 6U; ++i) {
        (void)group[0].SyncLog();
        (void)group.Deliver(0U, 1U);
        (void)group.Writes(0U).Step();
    }
    assert(group[0].Result(change, false).empty());
    Server removed(group, group.catalogs[2]);
    const auto cut = ReplyPosition(removed.Run("BACKUP TO 'removed'"));
    assert(cut.member == "c" && cut.entry.index == group.Writes(2U).Applied());
}

// A member whose log failed has no cut, and one without synchronous writes has
// no log to take it from. Neither refuses because of who leads.
void AMemberWithoutACutRefuses() {
    Cluster group;
    group.Elect(0U, 1U);
    const auto refused = [](const std::string& reply) {
        ExpectPart(reply, "INVALID_ARGUMENT reason=replication_fenced");
        assert(reply.find("the write was not applied") == std::string::npos);
    };
    {
        Session s(group.catalogs[0]);
        auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 95"); });
        group.AwaitPending(0U, 1U);
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_REPLICATION_LOG_SYNC_FAIL_ONCE", "1");
        assert(Throws([&] { (void)group[0].SyncLog(); }));
        assert(group.Writes(0U).Step() && group.Writes(0U).Failed());
        ExpectPart(reply.get(), "reason=storage");
        Server member(group, group.catalogs[0]);
        refused(member.Run("BACKUP TO 'failed'"));
        assert(!std::filesystem::exists(Backups(group) / "failed" / kBackupMarkerName));
    }
    const auto plain = Root(group) / "plain";
    std::filesystem::copy(group.temp.path() / "seed", plain, std::filesystem::copy_options::recursive);
    auto config = group.Config(0U, true);
    config.data_dir = plain;
    config.replication_sync_writes = nullptr;
    Server member(group, std::make_shared<TableCatalog>(config));
    refused(member.Run("BACKUP TO 'plain'"));
}

// Restore refuses a table without table_lineage, so no backup may promise it.
void ATableWithoutLineageHasNoBackup() {
    Cluster group(1U);
    {
        const auto lease = group.catalogs[0]->Require("other")->Acquire();
        BackupTestAccess::ClearFeature(lease->store(), kFeatureTableLineage);
    }
    Server member(group, group.catalogs[0]);
    ExpectPart(member.Run("BACKUP TO 'old'"), "INVALID_ARGUMENT reason=feature_disabled feature=table_lineage");
    assert(!std::filesystem::exists(Backups(group) / "old" / kBackupMarkerName));
}

// C installs the leader's directory while it is being backed up. Until the
// files are linked the installation waits. After that it ends first, and the
// backup keeps the state before it.
void AnInstallationPassesALongCopy(BackupTestHook::Point point) {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const auto before = group[0].Status().committed;
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 30"));
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    Server member(group, group.catalogs[2]);
    HeldBackup held(*group.catalogs[2], point);
    auto copying = std::async(std::launch::async, [&] { return member.Run("BACKUP TO 'before'"); });
    held.Wait();
    auto installing = std::async(std::launch::async, [&] { TakeDirectory(group, 0U); });
    if (point == BackupTestHook::Point::kBeforeCopy) {
        const bool passed = installing.wait_for(60s) == std::future_status::ready;
        // Lets the backup end before the test reports it.
        if (!passed) held.Release();
        assert(passed);
        Session reader(group.catalogs[2]);
        Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(30U));
        assert(copying.wait_for(0s) != std::future_status::ready);
    } else {
        auto& gate = group.Group(2U).publication;
        while (gate.SharedAdmissionOpen()) std::this_thread::yield();
        assert(installing.wait_for(0s) != std::future_status::ready);
    }
    held.Release();
    const auto cut = ReplyPosition(copying.get());
    installing.get();
    assert(cut.entry == before && group.Writes(2U).Applied() > before.index);
    Session restored(Restore(Backups(group) / "before"));
    Expect(restored.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    // The next backup has the installed tables.
    assert(ReplyPosition(member.Run("BACKUP TO 'after'")).entry.index == group.Writes(2U).Applied());
}

class StreamTransport final : public BackupStreamTransport {
  public:
    void Prepare(const std::function<std::unique_ptr<BackupStreamSource>()>& prepare) override { source = prepare(); }
    bool DeferCompletion(std::chrono::steady_clock::time_point, StatementLogInfo&&) override { return true; }
    std::unique_ptr<BackupStreamSource> source{};
};

// A stream keeps the only place for a backup until its client has it. The copy
// for a member that is behind needs neither that place nor its files.
void AStreamLetsACopyForAMemberPass() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
    const auto cut = group[0].Status().committed;
    Server leader(group, group.catalogs[0]);
    StreamTransport stream;
    Expect(leader.Run("BACKUP STREAM", {}, &stream), "");
    const auto file = Backups(group) / "stream";
    std::ofstream out(file, std::ios::binary);
    const auto read = [&] {
        const auto fragment = stream.source->Next();
        out.write(reinterpret_cast<const char*>(fragment.bytes.data()), static_cast<std::streamsize>(fragment.bytes.size()));
        return !fragment.last;
    };
    bool more = read();
    assert(more);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 6"));
    ExpectPart(leader.Run("BACKUP TO 'second'"), "-ERR BUSY");
    group.Writes(0U).MakeCopy();
    assert(group.Writes(0U).CurrentCopy()->position == group[0].Status().committed);
    while (more) more = read();
    out.close();
    assert(out);
    // The whole stream gives the place back.
    assert(ReplyPosition(leader.Run("BACKUP TO 'second'")).entry == group[0].Status().committed);
    const auto catalog = Restore(file);
    assert(DataDirReplicationOrigin(ReadDataDirManifest(catalog->data_dir()).value())->position == cut);
    Session restored(catalog);
    Expect(restored.Run("GET BLOCK 0 0 FROM t"), Row(5U));
}

// A backup and the copy for a member link their files one after the other. The
// one that waits leaves the leader's tables free to change.
void AWaitingCaptureStopsNoTableChange(bool copy_first) {
    Cluster group;
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    auto& catalog = *group.catalogs[0];
    const auto target = Backups(group) / "beside";
    std::array<std::function<void()>, 2U> captures{
        [&] { (void)catalog.BackupTo(target, {}); }, [&] { group.Writes(0U).MakeCopy(); }};
    if (copy_first) std::swap(captures[0], captures[1]);
    HeldBackup held(catalog, BackupTestHook::Point::kAfterCut);
    auto linking = std::async(std::launch::async, captures[0]);
    held.Wait();
    auto waiting = std::async(std::launch::async, captures[1]);
    BackupTestAccess::WaitQueuedCapture(catalog);
    const auto before = group[0].Status().committed;
    Expect(group.Write(0U, 1U, s, "CREATE TABLE late (n u16) CHUNK 4 x 4"), "+OK\r\n");
    const auto after = group[0].Status().committed;
    held.Release();
    linking.get();
    waiting.get();
    // Each has the state of its own cut.
    assert(group.Writes(0U).CurrentCopy()->position == (copy_first ? before : after));
    const auto restored = Restore(target);
    assert(DataDirReplicationOrigin(ReadDataDirManifest(restored->data_dir()).value())->position ==
        (copy_first ? after : before));
}

// Every ID through the cut answers its result after a restore, also one that
// came after the last start or whose table is gone. A later one runs.
void ABackupKeepsRequestIds() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto write = [&](const std::string& line, const Parameters& parameters = {}) {
        return group.Write(0U, 1U, s, line, parameters);
    };
    const auto kept = Revision(write("SET BLOCK 0 0 IN t n = 5 ID $1", {"kept"}));
    (void)Revision(write("SET BLOCK 0 0 IN other n = 6 ID $1", {"dropped"}));
    Expect(s.Run("BEGIN ID $1", {"both"}), "+OK\r\n");
    Expect(s.Run("SET BLOCK 4 0 IN t n = 7"), "_\r\n");
    Expect(s.Run("SET BLOCK 4 0 IN other n = 7"), "_\r\n");
    ExpectPart(write("COMMIT"), "versions");
    Expect(write("DROP TABLE other"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    HeldBackup held(*group.catalogs[0], BackupTestHook::Point::kAfterCut);
    auto copying = std::async(std::launch::async,
        [&] { return group.catalogs[0]->BackupTo(Backups(group) / "leader", {}); });
    held.Wait();
    (void)Revision(write("SET BLOCK 8 0 IN t n = 8 ID $1", {"later"}));
    held.Release();
    (void)copying.get();
    (void)group.catalogs[1]->BackupTo(Backups(group) / "follower", {});
    for (const auto* name : {"leader", "follower"}) {
        Session restored(Restore(Backups(group) / name));
        for (const auto* id : {"kept", "dropped", "both"})
            ExpectPart(restored.Run("SHOW COMMIT $1", {id}), "durability");
        Expect(restored.Run("SHOW COMMIT $1", {"later"}), "_\r\n");
        assert(Revision(restored.Run("SET BLOCK 0 0 IN t n = 5 ID $1", {"kept"})) == kept);
        Expect(restored.Run("GET BLOCK 8 0 FROM t"), "_\r\n");
        assert(Revision(restored.Run("SET BLOCK 8 0 IN t n = 8 ID $1", {"later"})) > kept);
        Expect(restored.Run("GET BLOCK 8 0 FROM t"), Row(8U));
    }
}

// The users of a backup are the ones that the member serves at its cut.
void ABackupHasTheServedUsers() {
    Cluster group(1U);
    constexpr std::array<std::uint8_t, 32> kSecret{};
    const UserRegistry served(group.Path(0U), std::nullopt, kSecret, true);
    {
        UserRegistry file(group.Path(0U), std::nullopt, kSecret);
        file.Create("late", scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations), false);
    }
    const auto users = [&](const std::string& name, const UserRegistry* registry) {
        BackupOptions options;
        options.users = registry;
        (void)group.catalogs[0]->BackupTo(Backups(group) / name, options);
        return ReadUsersFile(Restore(Backups(group) / name)->data_dir()).value();
    };
    const auto published = users("served", &served);
    assert(published == served.Snapshot() && !published.users.contains("late"));
    assert(RightOn(published.users.at("reader"), "words") == Right::kRead);
    // Without logins the server has only the file.
    assert(users("file", nullptr).users.contains("late"));
}

// Each wait of a backup ends with its stop, and the next backup runs.
void ACancelledBackupLeavesNothingBehind() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    auto& catalog = *group.catalogs[1];
    auto& writes = group.Writes(1U);
    const auto root = Backups(group);
    // Stops a backup once it waits, which `await_wait` sees.
    const auto cancel = [&](const std::string& name, const std::function<void()>& await_wait) {
        std::stop_source stop;
        auto copy = std::async(std::launch::async, [&] {
            BackupOptions options;
            options.cancelled = stop.get_token();
            return Throws([&] { (void)catalog.BackupTo(root / name, options); });
        });
        await_wait();
        stop.request_stop();
        assert(copy.wait_for(60s) == std::future_status::ready && copy.get());
        assert(std::filesystem::exists(root / name / kBackupIncompleteName));
    };
    Session s(group.catalogs[0]);
    {
        std::promise<void> release;
        writes.SetTableChangeHookForTests([&](const std::string&) { release.get_future().wait(); });
        Expect(group.Write(0U, 1U, s, "ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
        while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
        while (writes.Step()) {}
        cancel("behind-a-change", [&] { ReplicationWritesTestAccess::AwaitCopyBehindAChange(writes); });
        release.set_value();
        group.Drain(1U);
        writes.SetTableChangeHookForTests({});
    }
    {
        const auto pause = writes.PauseApplication();
        cancel("with-pins", [&] { ReplicationWritesTestAccess::AwaitCopyAtTheApplyGate(writes); });
    }
    {
        const auto target = root / "linking";
        if (!CreateOwnerOnlyDirectory(target)) Expect("an existing copy", "a new directory");
        HeldBackup held(catalog, BackupTestHook::Point::kAfterCut);
        auto linking = std::async(std::launch::async, [&] {
            const auto cut = writes.CutForCopy();
            BackupOptions options;
            options.private_copy = true;
            options.cut = cut.get();
            (void)catalog.BackupTo(target, options);
        });
        held.Wait();
        cancel("behind-a-copy", [&] { BackupTestAccess::WaitQueuedCapture(catalog); });
        held.Release();
        linking.get();
    }
    assert(std::filesystem::is_empty(group.Path(1U) / kBackupStagingName));
    Expect(group.Write(0U, 1U, s, "ALTER TABLE other ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    Server member(group, group.catalogs[1]);
    assert(ReplyPosition(member.Run("BACKUP TO 'next'")).entry == group[0].Status().committed);
}

// A copy that still names its group could be started as a second member.
void ACopyWithAMembershipIsNoBackup() {
    Cluster group(1U);
    const auto copy = Backups(group) / "member";
    (void)group.catalogs[0]->BackupTo(copy, {});
    auto record = ReadBackupRecord(copy);
    const std::filesystem::path name(kDataDirManifestFileName);
    AtomicWrite(copy / name, LoadFile(group.Path(0U) / name, kDataDirManifestMaxSize), true, true);
    const auto file = std::ranges::find(record.files, name, &BackupFileRecord::relative_path);
    assert(file != record.files.end());
    *file = InspectBackupFile(copy, name);

    std::filesystem::remove(copy / kBackupMarkerName);
    AtomicWrite(copy / kBackupIncompleteName, BackupGuardBytes(kBackupIncompleteName), true, true);
    std::string refusal;
    try {
        CompleteBackup(copy, record);
    } catch (const std::runtime_error& error) {
        refusal = error.what();
    }
    ExpectPart(refusal, "replication group membership");
    assert(!std::filesystem::exists(copy / kBackupMarkerName));

    std::filesystem::remove(copy / kBackupIncompleteName);
    AtomicWrite(copy / kBackupMarkerName, SerializeBackupRecord(record), true, true);
    std::ostringstream report;
    assert(VerifyDataDirectory(copy, report).errors == 1U);
    ExpectPart(report.str(), "backup_invalid");
    assert(Throws([&] { (void)Restore(copy); }));
}

// The longest write to the table that has the files and to another one, before
// and during a backup of a group of one voter.
int MeasurePause(std::size_t chunks) {
    constexpr std::size_t kChunksPerWrite = 256U;
    Cluster group(1U);
    group.catalogs[0].reset();
    auto config = group.Config(0U);
    config.replication_elections = std::make_shared<ReplicationElectionOptions>();
    const auto catalog = std::make_shared<TableCatalog>(config);
    const auto& member = *catalog->replication_group();
    member.writes->Start();
    while (member.writes->ServingTerm() == 0U) {
        member.election->Tick();
        std::this_thread::yield();
    }
    Session fill(catalog);
    for (std::size_t i = 0U; i * kChunksPerWrite < chunks; ++i) {
        const auto y = std::to_string(4U * (i + 1U));
        const auto reply = fill.Run("SET BLOCKS 0 " + y + " TO " + std::to_string(4U * kChunksPerWrite - 1U) + ' ' + y +
            " IN t n = 1 WHERE NOT EXISTS");
        if (!reply.starts_with('%')) Expect(reply, "a filled area");
    }
    const auto longest = [&](const std::string& table, const std::atomic<bool>& done) {
        Session s(catalog);
        std::chrono::steady_clock::duration slowest{};
        for (std::uint64_t n = 0U; !done; ++n) {
            const auto start = std::chrono::steady_clock::now();
            (void)Revision(s.Run("SET BLOCK 0 0 IN " + table + " n = " + std::to_string(n % 1000U)));
            slowest = std::max(slowest, std::chrono::steady_clock::now() - start);
        }
        return std::chrono::duration<double, std::milli>(slowest).count();
    };
    const auto measure = [&](const char* phase, const std::function<void()>& work) {
        std::atomic<bool> done{false};
        auto same = std::async(std::launch::async, [&] { return longest("t", done); });
        auto other = std::async(std::launch::async, [&] { return longest("other", done); });
        const auto start = std::chrono::steady_clock::now();
        work();
        const std::chrono::duration<double> seconds = std::chrono::steady_clock::now() - start;
        done = true;
        const auto same_ms = same.get();
        const auto other_ms = other.get();
        std::printf("%s: %.1f s, longest write %.1f ms in the large table, %.1f ms in another one\n", phase,
            seconds.count(), same_ms, other_ms);
    };
    measure("no backup", [] { std::this_thread::sleep_for(10s); });
    measure("backup", [&] {
        const auto files = catalog->BackupTo(Backups(group) / "large", {}).files_count;
        std::printf("%llu files\n", static_cast<unsigned long long>(files));
    });
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 3 && std::string_view(argv[1]) == "--measure-pause")
        return MeasurePause(static_cast<std::size_t>(std::stoull(argv[2])));
    EveryMemberBacksUpWhatItApplied();
    AMemberWithoutEntriesHasABackup();
    ABackupHasWholeTransactions();
    ABackupGivesWayToATableChange();
    ABackupNeedsNoLeader();
    ARemovedMemberHasABackup();
    AMemberWithoutACutRefuses();
    ATableWithoutLineageHasNoBackup();
    AnInstallationPassesALongCopy(BackupTestHook::Point::kAfterCut);
    AnInstallationPassesALongCopy(BackupTestHook::Point::kBeforeCopy);
    AStreamLetsACopyForAMemberPass();
    AWaitingCaptureStopsNoTableChange(false);
    AWaitingCaptureStopsNoTableChange(true);
    ABackupKeepsRequestIds();
    ABackupHasTheServedUsers();
    ACancelledBackupLeavesNothingBehind();
    ACopyWithAMembershipIsNoBackup();
    return 0;
}
