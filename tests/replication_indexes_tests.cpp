// CREATE INDEX and DROP INDEX in a replication group
// (docs/design/INDEXES.md, Replication groups): the build on every member before
// the log publishes it, members that are away, slow or fail, a new leader at each
// point, other statements beside a build, and crashes.
//
// The group of replication_cluster.hpp runs step by step. Besides the statement
// of the leader, only the builds of the members have threads.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_indexes.hpp"
#include "replication_members.hpp"
#include "replication_range_steps.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "secondary_index.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "verify.hpp"
#include "wait_test_utils.hpp"

namespace chunkdb {
struct TableIndexTestAccess {
    static void SetCaptureBudget(ChunkStore& store, std::size_t bytes) {
        std::lock_guard lock(store.secondary_indexes_->staging);
        store.secondary_indexes_->capture_budget = bytes;
    }
};
struct ReplicationWritesTestAccess {
    // The statement whose turn it is and those that wait for theirs.
    static std::size_t Statements(ReplicationWrites& writes) {
        std::lock_guard lock(writes.exclusive_.mutex_);
        return writes.exclusive_.queue_.size();
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using BuildState = TableIndexBuild::State;
using ReportState = IndexReport::State;

const std::vector<std::string> kSeed{"ENABLE FEATURE 'secondary_indexes'"};
constexpr const char* kCreate = "CREATE INDEX idx ON t (n)";
constexpr const char* kLookup = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";
constexpr const char* kEveryTombstone = "COMPACT TOMBSTONES t BEFORE 18446744073709551615";

constexpr const char* kAfterCapture = "CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_AFTER_CAPTURE_ONCE";
constexpr const char* kAfterBase = "CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_AFTER_BASE_ONCE";
constexpr const char* kBeforeDecision = "CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_BEFORE_DEFINITION_ONCE";
constexpr const char* kBeforeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE";
constexpr const char* kAfterMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE";
constexpr const char* kBeforeSync = "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_BEFORE_SYNC_ONCE";
constexpr const char* kAfterSync = "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_AFTER_SYNC_ONCE";

template <class Reached>
void Until(const Reached& reached) {
    const auto deadline = std::chrono::steady_clock::now() + 60s;
    while (!reached()) {
        assert(std::chrono::steady_clock::now() < deadline);
        std::this_thread::yield();
    }
}

// Counts the scans of all members, and holds each one at its end until it is
// released or stopped. It has its pin until then. Allow lets the first ones pass.
class Scans {
  public:
    explicit Scans(bool hold = false) : released_(!hold) { SetIndexBuildHookForTests(&hook_); }
    ~Scans() {
        Release();
        SetIndexBuildHookForTests(nullptr);
    }
    Scans(const Scans&) = delete;
    Scans& operator=(const Scans&) = delete;
    void Await(int count) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, 60s, [&] { return count_ >= count; }));
    }
    void Release() {
        const std::lock_guard lock(mutex_);
        released_ = true;
        changed_.notify_all();
    }
    void Allow(int count) {
        const std::lock_guard lock(mutex_);
        allowed_ = count;
        changed_.notify_all();
    }
    [[nodiscard]] int count() const {
        const std::lock_guard lock(mutex_);
        return count_;
    }

  private:
    void Run(IndexBuildTestPoint point, std::stop_token stop) {
        if (point != IndexBuildTestPoint::kAfterScan) return;
        std::unique_lock lock(mutex_);
        const auto number = ++count_;
        changed_.notify_all();
        (void)changed_.wait(lock, std::move(stop), [&] { return released_ || number <= allowed_; });
    }

    mutable std::mutex mutex_;
    std::condition_variable_any changed_;
    int count_ = 0;
    int allowed_ = 0;
    bool released_;
    const IndexBuildTestHook hook_ = [this](IndexBuildTestPoint point, std::stop_token stop) { Run(point, std::move(stop)); };
};

// The connection on which the leader offers an index to one member.
class Link {
  public:
    Link(const Cluster& group, std::size_t leader, std::size_t member)
        : member(member), group_(group), leader_(leader), peer_(group, member, leader) {}

    const std::size_t member;
    // Whether Exchange applies the log here.
    bool applies = true;

    // Asks once, if the leader has an offer.
    std::optional<IndexReport> Ask() {
        auto& indexes = group_.Writes(leader_).Indexes();
        const auto offer = indexes.Offered();
        if (!offer) return std::nullopt;
        const auto report = ReadIndexReport(peer_.Query(Line(*offer), Payload(*offer)));
        indexes.Observe(Id(group_.names[member]), *offer, report);
        return report;
    }
    void AwaitState(ReportState state) {
        Until([&] {
            const auto report = Ask();
            return report && report->state == state;
        });
    }
    std::string Send(const IndexOffer& offer) {
        return peer_.engine.Execute(peer_.session, std::string(Line(offer)) + "\r\n", Payload(offer));
    }

  private:
    std::string Line(const IndexOffer& offer) const { return IndexOfferStatement(group_[leader_].instance, offer).line; }
    static Parameters Payload(const IndexOffer& offer) {
        Parameters parameters;
        parameters.push_back(std::string(offer.payload.begin(), offer.payload.end()));
        return parameters;
    }

    const Cluster& group_;
    const std::size_t leader_;
    PeerSession peer_;
};
using Links = std::vector<std::unique_ptr<Link>>;

Links Connect(const Cluster& group, std::size_t leader, std::initializer_list<std::size_t> members) {
    Links links;
    for (const auto member : members) links.push_back(std::make_unique<Link>(group, leader, member));
    return links;
}

// One round of heartbeats, offers and application.
void Exchange(const Cluster& group, std::size_t leader, const Links& links) {
    (void)group[leader].SyncLog();
    for (const auto& link : links) {
        (void)group.Deliver(leader, link->member);
        (void)link->Ask();
        while (link->applies && group.Writes(link->member).Step()) {}
    }
    (void)group.Writes(leader).Step();
    std::this_thread::yield();
}

std::string Finish(const Cluster& group, std::size_t leader, const Links& links, std::future<std::string>& reply) {
    while (reply.wait_for(0s) != std::future_status::ready) Exchange(group, leader, links);
    return reply.get();
}

std::future<std::string> Start(Session& session, const std::string& line) {
    return std::async(std::launch::async, [&session, line] { return session.Run(line); });
}

std::string Run(const Cluster& group, std::size_t leader, const Links& links, Session& session, const std::string& line) {
    auto reply = Start(session, line);
    return Finish(group, leader, links, reply);
}

void AwaitOffer(const Cluster& group, std::size_t leader) {
    Until([&] { return group.Writes(leader).Indexes().Offered() != nullptr; });
}

void AwaitOwnBuild(const Cluster& group, std::size_t leader) {
    const auto table = group.catalogs[leader]->Require("t");
    Until([&] {
        const auto index = TableCatalog::CurrentIndexBuild(table);
        return index && index.build->state() == BuildState::kReady;
    });
}

void AwaitPreparations(const Cluster& group, std::size_t member, std::size_t count) {
    Until([&] { return group.Writes(member).Indexes().Preparations() == count; });
}

std::size_t IndexFiles(const Cluster& group, std::size_t member) {
    const auto directory = group.Path(member) / "tables" / "t" / "indexes";
    if (!std::filesystem::exists(directory)) return 0U;
    std::size_t files = 0U;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(directory))
        if (entry.is_regular_file()) ++files;
    return files;
}

// The lookup of each member uses the index, agrees with a scan and with the
// lookup of every other member.
void ExpectIndex(const Cluster& group, std::initializer_list<std::size_t> members) {
    std::string rows;
    std::vector<TableIndexDefinition> definitions;
    for (const auto member : members) {
        Session session(group.catalogs[member]);
        const auto found = session.Run(kLookup);
        if (!found.starts_with('%')) Expect(found, "the rows of an index");
        Expect(found, session.Run("GET BLOCKS FROM t COLUMNS n WHERE NOT (NOT (n = 7)) ALLOW SCAN"));
        const auto indexes = group.catalogs[member]->Require("t")->Info().indexes;
        assert(!indexes.empty() && !group.Writes(member).Failed());
        assert(rows.empty() || (found == rows && indexes == definitions));
        rows = found;
        definitions = indexes;
    }
}

void ExpectNoIndex(const Cluster& group, std::initializer_list<std::size_t> members) {
    for (const auto member : members) {
        assert(group.catalogs[member]->Require("t")->Info().indexes.empty() && !group.Writes(member).Failed());
        assert(!TableCatalog::CurrentIndexBuild(group.catalogs[member]->Require("t")));
        assert(IndexFiles(group, member) == 0U);
    }
}

// Two blocks with the value that the lookups ask for, on every member.
void Fill(const Cluster& group, Session& session, std::initializer_list<std::size_t> members) {
    (void)Revision(group.Write(0U, 1U, session, "SET BLOCK 0 0 IN t n = 7"));
    (void)Revision(group.Write(0U, 1U, session, "SET BLOCK 4 0 IN t n = 7"));
    for (const auto member : members) group.CatchUp(0U, member);
}

// Every member scans once and publishes its own build with the same entry.
void StatementsReachEveryMember() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Scans scans;
    {
        Session s(group.catalogs[0]);
        Session follower(group.catalogs[1]);
        Fill(group, s, {1U, 2U});
        const auto links = Connect(group, 0U, {1U, 2U});
        const auto change = [&](const std::string& line, int scanned) {
            const auto before = group[0].Status().last.index;
            const auto count = scans.count();
            Expect(Run(group, 0U, links, s, line), "+OK\r\n");
            assert(group[0].Status().last.index == before + 1U);
            group.CatchUp(0U, 1U);
            group.CatchUp(0U, 2U);
            assert(scans.count() == count + scanned);
            const auto entry = DecodeChangeEntry(group[1].ReadyEntry(before + 1U).payload);
            assert(entry.tables.size() == 1U && entry.tables.front().aspects == kChangeIndexes);
            for (const std::size_t i : {1U, 2U}) AwaitPreparations(group, i, 0U);
        };
        const auto nothing = [&](const std::string& line, const std::string& part) {
            const auto before = group[0].Status().last.index;
            ExpectPart(Run(group, 0U, links, s, line), part);
            assert(group[0].Status().last.index == before && !group.Writes(0U).Indexes().Offered());
        };

        change(kCreate, 3);
        ExpectIndex(group, {0U, 1U, 2U});
        nothing("CREATE INDEX IF NOT EXISTS idx ON t (n)", "+OK");
        nothing(kCreate, "reason=index_exists");
        nothing("CREATE INDEX other ON t (nothing)", "unknown block column");
        nothing("DROP INDEX IF EXISTS other ON t", "+OK");
        nothing("DROP INDEX other ON t", "reason=index_not_found");
        for (const char* const line : {"CREATE INDEX i ON t (n)", "DROP INDEX idx ON t", "CREATE INDEX IF NOT EXISTS idx ON t (n)",
                 "DROP INDEX IF EXISTS other ON t"})
            ExpectPart(follower.Run(line), "reason=not_leader leader_id=a");

        change("CREATE INDEX by_word ON words (w PREFIX 8)", 3);
        // The members keep the index up to date with later writes.
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 9"));
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 9 9 IN t n = 7"));
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        ExpectIndex(group, {0U, 1U, 2U});
        change("DROP INDEX idx ON t", 0);
        ExpectNoIndex(group, {0U, 1U, 2U});
        change(kCreate, 3);
        ExpectIndex(group, {0U, 1U, 2U});

        // Only the leader of the term may ask, and only a member may at all.
        ExpectPart(s.Run("REPLICATION PREPARE 'x' 1 $1", {std::string("x")}), "AUTH_FAILED reason=peer_required");
        IndexOffer offer;
        offer.term = group[0].Status().state.term;
        offer.payload.push_back(1U);
        ExpectPart(links.front()->Send(offer), "-ERR");
        ++offer.term;
        ExpectPart(links.front()->Send(offer), "reason=stale_term");
        ExpectPart(Link(group, 1U, 2U).Send(offer), "reason=stale_term");
        assert(group.Writes(1U).Indexes().Preparations() == 0U);
    }
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        assert(group.catalogs[i]->Require("t")->Info().indexes.size() == 1U);
        group.ExpectClean(i);
    }
}

// B has not applied the first index when the leader offers the second one. It
// keeps the first build for the log and begins the second after it.
void TheNextOfferLeavesABuildToTheLog() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Scans scans;
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto links = Connect(group, 0U, {1U, 2U});
    links.front()->applies = false;
    Expect(Run(group, 0U, links, s, kCreate), "+OK\r\n");
    assert(scans.count() == 3 && group.catalogs[1]->Require("t")->Info().indexes.empty());
    auto second = Start(s, "CREATE INDEX second ON t (n)");
    AwaitOffer(group, 0U);
    assert(links.front()->Ask()->state == ReportState::kBuilding);
    assert(group.Writes(1U).Indexes().Preparations() == 2U);
    links.front()->applies = true;
    Expect(Finish(group, 0U, links, second), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    assert(scans.count() == 6);
    ExpectIndex(group, {0U, 1U, 2U});
    assert(group.catalogs[1]->Require("t")->Info().indexes.size() == 2U);
}

// While all members scan, writes, other statements and copies go on. Only a
// change of the same table has to wait for its turn, and it says so.
void ALongBuildHoldsUpNothing() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Scans scans(/*hold=*/true);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    Fill(group, other, {1U, 2U});
    const auto links = Connect(group, 0U, {1U, 2U});
    auto reply = Start(s, kCreate);
    AwaitOffer(group, 0U);
    for (const auto& link : links) (void)link->Ask();
    scans.Await(3);
    const auto last = group[0].Status().last;
    const auto run = [&](const std::string& line) { return group.Write(0U, 1U, other, line); };
    for (int x = 8; x <= 40; x += 4)
        for (const std::string table : {"t", "other"})
            (void)Revision(run("SET BLOCK " + std::to_string(x) + " 0 IN " + table + " n = 7"));
    (void)Revision(run("DELETE BLOCK 0 0 FROM t"));
    Expect(run("CREATE TABLE late (n u16) CHUNK 4 x 4"), "+OK\r\n");
    Expect(run("ALTER TABLE other ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    Expect(run("DROP TABLE late"), "+OK\r\n");
    for (const char* const line : {"ALTER TABLE t ADD COLUMN m u16 DEFAULT 4", "ALTER TABLE t SET checkpoint_updates = 7",
             "ALTER TABLE t RENAME TO moved", "SWAP TABLES other, t", kEveryTombstone})
        ExpectPart(run(line), "reason=index_build_in_progress");
    for (const std::size_t i : {1U, 2U}) {
        group.CatchUp(0U, i);
        assert(group.Writes(i).Applied() == group[0].Status().committed.index);
    }
    group.Writes(0U).MakeCopy();
    assert(group.Writes(0U).CurrentCopy() && !group.Writes(0U).Failed());
    group.now += kReplicationHeartbeat;
    group.CatchUp(0U, 1U);
    assert(group[0].Status().role == "leader" && group[0].Status().last.index > last.index);
    assert(scans.count() == 3 && reply.wait_for(0s) != std::future_status::ready);
    scans.Release();
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    assert(scans.count() == 3);
    ExpectIndex(group, {0U, 1U, 2U});
    Expect(run("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
}

// The entry that enables secondary_indexes gives no table a revision. C has it in
// its log and not in its directory, so it waits for that and does not fail.
void AMemberWithoutTheFeatureIsNotReady() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    Expect(group.Write(0U, 1U, s, kSeed.front()), "+OK\r\n");
    group.CatchUp(0U, 1U);
    while (group[2].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 2U);
    const auto links = Connect(group, 0U, {1U, 2U});
    links.back()->applies = false;
    auto reply = Start(s, kCreate);
    AwaitOffer(group, 0U);
    AwaitOwnBuild(group, 0U);
    links.front()->AwaitState(ReportState::kReady);
    for (unsigned int i = 0U; i < 200U; ++i) {
        assert(links.back()->Ask()->state == ReportState::kBuilding);
        std::this_thread::yield();
    }
    assert(group.Writes(2U).Indexes().Preparations() == 1U && reply.wait_for(0s) != std::future_status::ready);
    links.back()->applies = true;
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
    for (const std::size_t i : {1U, 2U}) group.CatchUp(0U, i);
    ExpectIndex(group, {0U, 1U, 2U});
}

// C is behind an entry that closes all tables for a feature. It stops its scan
// for that and begins it again. On the leader the next such statement is refused
// while the index is built, and one for the directory alone is not.
void AFeatureInterruptsABuild() {
    Cluster group(3U, 0U, kSeed, {}, kFeatureMessages | kFeatureWriteTags | kFeatureMigrations);
    group.Elect(0U, 1U);
    Scans scans(/*hold=*/true);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    Expect(group.Write(0U, 1U, s, "ENABLE FEATURE 'messages'"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    while (group[2].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 2U);
    const auto links = Connect(group, 0U, {1U, 2U});
    links.back()->applies = false;
    auto reply = Start(s, kCreate);
    AwaitOffer(group, 0U);
    for (const auto& link : links) (void)link->Ask();
    scans.Await(3);
    const auto last = group[0].Status().last;
    ExpectPart(group.Write(0U, 1U, other, "ENABLE FEATURE 'write_tags'"), "reason=index_build_in_progress");
    assert(group[0].Status().last == last);
    (void)Revision(group.Write(0U, 1U, other, "SET BLOCK 8 0 IN t n = 7"));
    Expect(group.Write(0U, 1U, other, "ENABLE FEATURE 'migrations'"), "+OK\r\n");

    links.back()->applies = true;
    group.CatchUp(0U, 2U);
    scans.Await(4);
    assert(links.back()->Ask()->state == ReportState::kBuilding);
    {
        const auto lease = group.catalogs[2]->Require("t")->Acquire();
        assert((lease->store().features().incompat & kFeatureMessages) != 0U);
    }
    scans.Release();
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
    for (const std::size_t i : {1U, 2U}) group.CatchUp(0U, i);
    assert(scans.count() == 4);
    ExpectIndex(group, {0U, 1U, 2U});
    Expect(group.Write(0U, 1U, other, "ENABLE FEATURE 'write_tags'"), "+OK\r\n");
}

// A move takes no revision either. C renames the table after it began its scan.
void ARenameInterruptsABuild() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Scans scans(/*hold=*/true);
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    Expect(group.Write(0U, 1U, s, "SWAP TABLES t, other"), "+OK\r\n");
    Expect(group.Write(0U, 1U, s, "SWAP TABLES t, other"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    while (group[2].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 2U);
    const auto links = Connect(group, 0U, {1U, 2U});
    links.back()->applies = false;
    auto reply = Start(s, kCreate);
    AwaitOffer(group, 0U);
    for (const auto& link : links) (void)link->Ask();
    scans.Await(3);
    links.back()->applies = true;
    group.CatchUp(0U, 2U);
    scans.Release();
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
    for (const std::size_t i : {1U, 2U}) group.CatchUp(0U, i);
    ExpectIndex(group, {0U, 1U, 2U});
}

// The leader waits for a slow member as long as that one follows. A member that
// went away scans when it meets the index in its log.
void AMemberThatLeavesIsNotWaitedFor() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    {
        Scans scans;
        const auto links = Connect(group, 0U, {1U});
        auto reply = Start(s, kCreate);
        AwaitOwnBuild(group, 0U);
        links.front()->AwaitState(ReportState::kReady);
        assert(reply.wait_for(0s) != std::future_status::ready && group.Writes(0U).Pending() == 0U);
        // What the connection to C does at its end.
        group[0].SetPeerInstance(Id("c"), {});
        group.Writes(0U).Indexes().Forget(Id("c"));
        Expect(Finish(group, 0U, links, reply), "+OK\r\n");
        group.CatchUp(0U, 1U);
        assert(scans.count() == 2);
        ExpectIndex(group, {0U, 1U});
    }

    // As a leader C could take no write before its scan ends, so it lets the
    // others campaign first.
    group[0].SetPeerInstance(Id("c"), group[2].instance);
    Scans scans(/*hold=*/true);
    while (group[2].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 2U);
    while (group.Writes(2U).Step()) {}
    scans.Await(1);
    const auto deadline = group[2].Status().deadline;
    for (const auto later : {0ms, 3000ms, 5999ms}) {
        group.now = deadline + later;
        group[2].Tick();
        assert(group[2].Status().role == "follower");
    }
    group.now = deadline + 6000ms;
    group[2].Tick();
    assert(group[2].Status().role == "candidate");
    scans.Release();
    assert(group.Writes(2U).AwaitTableChange());
    ExpectIndex(group, {0U, 2U});
}

// A learner that follows is waited for too, but it is no part of a quorum.
void ALearnerBuildsButDoesNotCount() {
    Cluster group(4U, 1U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    // C never answered this leader.
    Fill(group, s, {1U, 3U});
    const auto links = Connect(group, 0U, {1U, 3U});
    for (const bool learner_first : {true, false}) {
        auto reply = Start(s, kCreate);
        AwaitOwnBuild(group, 0U);
        links[learner_first ? 1U : 0U]->AwaitState(ReportState::kReady);
        assert(reply.wait_for(0s) != std::future_status::ready && group.Writes(0U).Pending() == 0U);
        Expect(Finish(group, 0U, links, reply), "+OK\r\n");
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 3U);
        ExpectIndex(group, {0U, 1U, 3U});
        Expect(Run(group, 0U, links, s, "DROP INDEX idx ON t"), "+OK\r\n");
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 3U);
    }
    // Only the learner follows now, and it is ready.
    auto reply = Start(s, kCreate);
    AwaitOwnBuild(group, 0U);
    group[0].SetPeerInstance(Id("b"), {});
    links[1]->AwaitState(ReportState::kReady);
    assert(reply.wait_for(0s) != std::future_status::ready && group.Writes(0U).Pending() == 0U);
    group[0].SetPeerInstance(Id("b"), group[1].instance);
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
}

// One member that cannot build the index is enough for none to have it. The
// others drop their builds once the leader does not ask for them any more.
void AFailedBuildIsRefusedEverywhere() {
    Cluster group(3U, 0U, kSeed);
    group.options.index_idle = 0ms;
    for (std::size_t i = 0U; i < 3U; ++i) group.Open(i);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto links = Connect(group, 0U, {1U, 2U});
    const auto last = group[0].Status().last;
    const auto forgotten = [&] {
        for (const std::size_t i : {1U, 2U}) {
            (void)group.Writes(i).ExpireIndexBuilds();
            AwaitPreparations(group, i, 0U);
        }
        ExpectNoIndex(group, {0U, 1U, 2U});
    };

    // Somebody else's directory has the place of the index on B.
    const auto foreign = group.Path(1U) / "tables" / "t" / "indexes" / "1";
    std::filesystem::create_directories(foreign);
    std::ofstream(foreign / "keep") << "foreign";
    auto refused = Start(s, kCreate);
    AwaitOffer(group, 0U);
    links[1]->AwaitState(ReportState::kReady);
    ExpectPart(Finish(group, 0U, links, refused), "INVALID_ARGUMENT reason=index_build_failed member=b");
    assert(group[0].Status().last == last);
    std::filesystem::remove_all(foreign);
    forgotten();

    // B is ready, and then the writes beside its build become too many.
    auto late = Start(s, kCreate);
    AwaitOffer(group, 0U);
    links[0]->AwaitState(ReportState::kReady);
    TableIndexTestAccess::SetCaptureBudget(group.catalogs[1]->Require("t")->Acquire()->store(),
        SecondaryIndex::StageBytes(1U, 2U) + 1U);
    for (const char* const line : {"SET BLOCK 8 0 IN t n = 7", "SET BLOCK 12 0 IN t n = 7"}) {
        (void)Revision(group.Write(0U, 1U, writer, line));
        group.CatchUp(0U, 1U);
    }
    links[0]->AwaitState(ReportState::kFailed);
    ExpectPart(late.get(), "INVALID_ARGUMENT reason=index_build_failed member=b");
    group.CatchUp(0U, 2U);
    forgotten();

    // The same statement starts over on every member.
    Expect(Run(group, 0U, links, s, kCreate), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    ExpectIndex(group, {0U, 1U, 2U});
}

// The leadership ends during the scans. Nothing was decided, and every member
// drops its build.
void ANewLeaderEndsABuild() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session a(group.catalogs[0]);
    Fill(group, a, {1U, 2U});
    {
        Scans scans(/*hold=*/true);
        const auto links = Connect(group, 0U, {1U, 2U});
        auto reply = Start(a, kCreate);
        AwaitOffer(group, 0U);
        for (const auto& link : links) (void)link->Ask();
        scans.Await(3);
        group.Elect(1U, 2U);
        group.CatchUp(1U, 0U);
        group.CatchUp(1U, 2U);
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=not_leader leader_id=b");
        for (const std::size_t i : {1U, 2U}) AwaitPreparations(group, i, 0U);
        ExpectNoIndex(group, {0U, 1U, 2U});
    }
    ExpectPart(a.Run(kCreate), "reason=stale_term");
    Session b(group.catalogs[1]);
    const auto links = Connect(group, 1U, {0U, 2U});
    Expect(Run(group, 1U, links, b, kCreate), "+OK\r\n");
    group.CatchUp(1U, 0U);
    group.CatchUp(1U, 2U);
    ExpectIndex(group, {0U, 1U, 2U});
}

// The leadership ends while the publication waits for its quorum. The next
// leader keeps the entry or replaces it, and the statement cannot know. If it
// keeps it, the members still have their builds for it.
void ANewLeaderDecidesAPublication() {
    for (const bool kept : {false, true}) {
        Cluster group(3U, 0U, kSeed);
        group.Elect(0U, 1U);
        Scans scans;
        Session a(group.catalogs[0]);
        Fill(group, a, {1U, 2U});
        const auto links = Connect(group, 0U, {1U, 2U});
        auto reply = Start(a, kCreate);
        Until([&] {
            for (const auto& link : links) (void)link->Ask();
            return group.Writes(0U).Pending() == 1U;
        });
        assert(scans.count() == 3 && group[0].SyncLog());
        if (kept) {
            // B stores the entry, and its receipt is lost with the leader.
            const auto request = group[0].Request(Id("b")).value();
            assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
        }
        group.Elect(1U, 2U);
        assert(scans.count() == 3);
        group.CatchUp(1U, 2U);
        assert(scans.count() == 3);
        group.CatchUp(1U, 0U);
        ExpectPart(reply.get(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
        for (const std::size_t i : {1U, 2U}) AwaitPreparations(group, i, 0U);
        if (kept) ExpectIndex(group, {0U, 1U, 2U});
        else ExpectNoIndex(group, {0U, 1U, 2U});

        Session b(group.catalogs[1]);
        const auto next = Connect(group, 1U, {0U, 2U});
        Expect(Run(group, 1U, next, b, "CREATE INDEX IF NOT EXISTS idx ON t (n)"), "+OK\r\n");
        group.CatchUp(1U, 0U);
        group.CatchUp(1U, 2U);
        ExpectIndex(group, {0U, 1U, 2U});
    }
}

// A leader whose clock stands still does not know of the next one. It confirms
// its leadership before it says that there is nothing to do.
void AnOldLeaderFindsNothingToDo() {
    for (const char* const line : {"CREATE INDEX IF NOT EXISTS idx ON t (n)", "DROP INDEX IF EXISTS other ON t"}) {
        Cluster group(3U, 0U, kSeed);
        group.Elect(0U, 1U);
        Session a(group.catalogs[0]);
        Fill(group, a, {1U, 2U});
        const auto links = Connect(group, 0U, {1U, 2U});
        Expect(Run(group, 0U, links, a, kCreate), "+OK\r\n");
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        group.slow[0] = 1h;
        group.Elect(1U, 2U);
        assert(group[0].Status().role == "leader" && group.Writes(0U).ServingTerm() != 0U);
        auto reply = Start(a, line);
        Until([&] { return group.Writes(0U).Confirming() != 0U; });
        (void)group.Deliver(0U, 2U);
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=stale_term");
    }
}

// The build of B is gone after its restart. The leader asks again.
void ARestartForgetsAPreparation() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    Scans scans;
    auto reply = Start(s, kCreate);
    AwaitOffer(group, 0U);
    Connect(group, 0U, {1U}).front()->AwaitState(ReportState::kReady);
    assert(IndexFiles(group, 1U) != 0U);
    group.Crash(1U);
    group.Writes(0U).Indexes().Forget(Id("b"));
    assert(IndexFiles(group, 1U) == 0U && group.catalogs[1]->Require("t")->Info().indexes.empty());
    {
        const auto links = Connect(group, 0U, {1U, 2U});
        Expect(Finish(group, 0U, links, reply), "+OK\r\n");
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        assert(scans.count() == 4);
        ExpectIndex(group, {0U, 1U, 2U});

        // A clean stop ends a build too, and does not wait for the leader.
        Expect(Run(group, 0U, links, s, "DROP INDEX idx ON t"), "+OK\r\n");
        group.CatchUp(0U, 2U);
    }
    Scans held(/*hold=*/true);
    auto stopped = Start(s, kCreate);
    AwaitOffer(group, 0U);
    (void)Connect(group, 0U, {2U}).front()->Ask();
    held.Await(2);
    group.Open(2U);
    assert(IndexFiles(group, 2U) == 0U);
    held.Release();
    const auto links = Connect(group, 0U, {1U, 2U});
    Expect(Finish(group, 0U, links, stopped), "+OK\r\n");
    group.CatchUp(0U, 2U);
    ExpectIndex(group, {0U, 2U});
}

// C scans when the log does not reach it any more, and the leader copies its
// tables beside its own scan. The installation ends the build of C, which begins
// again on the new tables.
void AnInstallationBeginsABuildAgain() {
    Cluster group(3U, 0U, kSeed);
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    Scans scans(/*hold=*/true);
    const auto links = Connect(group, 0U, {1U, 2U});
    auto reply = Start(s, kCreate);
    AwaitOffer(group, 0U);
    for (const auto& link : links) (void)link->Ask();
    scans.Await(3);
    (void)Revision(group.Write(0U, 1U, writer, "SET BLOCK 8 0 IN t n = 7"));
    group.CatchUp(0U, 1U);
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    TakeDirectory(group, 0U);
    scans.Await(4);
    scans.Release();
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    assert(scans.count() == 4);
    ExpectIndex(group, {0U, 1U, 2U});
}

// A change waits for the DDL mutex while a build starts. Once it has the mutex
// the build has its owner, so the change is refused and the build goes on.
void AChangeMeetsABuildThatStarts() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto table = group.catalogs[0]->Require("t");
    for (unsigned int i = 0U; i < 8U; ++i) {
        // The capture waits for this lease, with the DDL mutex.
        auto lease = table->Acquire();
        auto reply = Start(s, kCreate);
        Until([&] { return !table->TryAcquire(); });
        auto refused = test::RunUntilWaiting(test::WaitPoint::kStatementMutex,
            [&] { return other.Run("ALTER TABLE t SET checkpoint_updates = 7"); });
        lease.reset();
        ExpectPart(refused.get(), "reason=index_build_in_progress");
        // B and C are not asked, so the statement still waits.
        AwaitOwnBuild(group, 0U);
        Expect(group.Write(0U, 1U, other, "DROP INDEX idx ON t"), "+OK\r\n");
        ExpectPart(reply.get(), "reason=index_build_cancelled");
    }
}

// B needs a merge of what its build captured to apply an entry, and that merge
// fails. The build is over, and B goes on with the log.
void AFailedMergeEndsOnlyTheBuild() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto links = Connect(group, 0U, {1U, 2U});
    auto reply = Start(s, kCreate);
    AwaitOffer(group, 0U);
    links[0]->AwaitState(ReportState::kReady);
    const auto write = [&](const std::string& line) {
        (void)Revision(group.Write(0U, 1U, writer, line));
        group.CatchUp(0U, 1U);
    };
    for (std::size_t n = 1U; n < kMaxIndexRuns; ++n) {
        write("SET BLOCK 0 0 IN t n = " + std::to_string(20U + n));
        group.catalogs[1]->Require("t")->Acquire()->store().CheckpointForTests(0, 0);
    }
    write("DELETE BLOCK 4 0 FROM t");
    assert(group.Pump(0U, 1U, [&] { return group.Writes(0U).CollectEmptyChunks(); }) == 1U);
    {
        const txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_MERGE_FAIL_ONCE", "1");
        group.CatchUp(0U, 1U);
    }
    assert(!group.Writes(1U).Failed() && group.Writes(1U).Applied() == group[0].Status().committed.index);
    links[0]->AwaitState(ReportState::kFailed);
    ExpectPart(reply.get(), "INVALID_ARGUMENT reason=index_build_failed member=b");
    write("SET BLOCK 0 0 IN t n = 7");
    Expect(Run(group, 0U, links, s, kCreate), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    ExpectIndex(group, {0U, 1U, 2U});
}

// DROP INDEX and DROP TABLE end a build at every member.
void ADropEndsABuild() {
    Cluster group(3U, 0U, kSeed);
    group.options.index_idle = 0ms;
    for (std::size_t i = 0U; i < 3U; ++i) group.Open(i);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto links = Connect(group, 0U, {1U});
    for (const bool held : {true, false}) {
        Scans scans(held);
        auto reply = Start(s, kCreate);
        AwaitOffer(group, 0U);
        (void)links.front()->Ask();
        // C follows and is not asked, so the statement waits after its scan.
        if (held) scans.Await(2);
        else AwaitOwnBuild(group, 0U);
        const auto last = group[0].Status().last;
        Expect(group.Write(0U, 1U, other, "DROP INDEX idx ON t"), "+OK\r\n");
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=index_build_cancelled");
        assert(group[0].Status().last == last);
        (void)group.Writes(1U).ExpireIndexBuilds();
        AwaitPreparations(group, 1U, 0U);
        ExpectNoIndex(group, {0U, 1U});
    }
    {
        Scans scans(/*hold=*/true);
        auto reply = Start(s, kCreate);
        AwaitOffer(group, 0U);
        (void)links.front()->Ask();
        scans.Await(2);
        Expect(group.Write(0U, 1U, other, "DROP TABLE t"), "+OK\r\n");
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=index_build_cancelled");
        // The scan of B has a pin on the table that the log drops.
        group.CatchUp(0U, 1U);
        assert(!group.catalogs[1]->Find("t") && !group.Writes(1U).Failed());
        (void)group.Writes(1U).ExpireIndexBuilds();
        AwaitPreparations(group, 1U, 0U);
    }
    Expect(group.Write(0U, 1U, other, "CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n");
    const auto both = Connect(group, 0U, {1U, 2U});
    Expect(Run(group, 0U, both, s, kCreate), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    ExpectIndex(group, {0U, 1U, 2U});
}

// The leader asks B for its last time. The definition is in the log of B, behind
// a change of another table that takes long. The build waits for it.
void ADefinitionInTheLogKeepsItsBuild() {
    Cluster group(3U, 0U, kSeed);
    group.options.index_idle = 0ms;
    for (std::size_t i = 0U; i < 3U; ++i) group.Open(i);
    group.Elect(0U, 1U);
    Scans scans;
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto links = Connect(group, 0U, {1U, 2U});
    links.front()->applies = false;
    Expect(Run(group, 0U, links, s, "ALTER TABLE other ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    Expect(Run(group, 0U, links, s, kCreate), "+OK\r\n");
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);

    std::promise<void> reached;
    std::promise<void> released;
    group.Writes(1U).SetTableChangeHookForTests([&](const std::string& table) {
        if (table != "other") return;
        reached.set_value();
        released.get_future().wait();
    });
    (void)group.Writes(1U).ExpireIndexBuilds();
    auto applying = std::async(std::launch::async, [&] { while (group.Writes(1U).Step()) {} });
    reached.get_future().wait();
    for (unsigned int i = 0U; i < 2U; ++i) {
        (void)group.Writes(1U).ExpireIndexBuilds();
        assert(group.Writes(1U).Indexes().Preparations() == 1U);
    }
    released.set_value();
    applying.get();
    group.Drain(1U);
    group.Writes(1U).SetTableChangeHookForTests({});
    group.CatchUp(0U, 2U);
    AwaitPreparations(group, 1U, 0U);
    assert(scans.count() == 3);
    ExpectIndex(group, {0U, 1U, 2U});
}

// The leader waits for its last other member, and that one is taken out of the
// group. No answer and no build here tells the statement so.
void ARemovedMemberIsNotWaitedFor() {
    Cluster group(2U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    Fill(group, s, {1U});
    auto reply = Start(s, kCreate);
    AwaitOwnBuild(group, 0U);
    Expect(group.Write(0U, 1U, other, "ALTER REPLICATION GROUP REMOVE MEMBER 'b'"), "+OK\r\n");
    Expect(Finish(group, 0U, {}, reply), "+OK\r\n");
    ExpectIndex(group, {0U});
}

// A finished build is worth more than the limit for the turn among the changes.
void AFinishedBuildWaitsForItsTurn() {
    Cluster group(3U, 0U, kSeed);
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    const auto links = Connect(group, 0U, {1U, 2U});
    auto altered = Start(other, "ALTER TABLE other ADD COLUMN m u16 DEFAULT 4");
    group.AwaitPending(0U, 1U);
    auto reply = Start(s, kCreate);
    Until([&] {
        for (const auto& link : links) (void)link->Ask();
        return ReplicationWritesTestAccess::Statements(group.Writes(0U)) == 2U;
    });
    // Longer than the limit of every other statement.
    assert(reply.wait_for(20ms) != std::future_status::ready);
    Expect(Finish(group, 0U, links, altered), "+OK\r\n");
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    ExpectIndex(group, {0U, 1U, 2U});
}

// A member without room refuses before it writes anything.
void AFullMemberRefusesABuild() {
    Cluster group(3U, 0U, kSeed);
    group.min_free_disk_bytes = 1U;
    group.Open(1U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto links = Connect(group, 0U, {1U, 2U});
    const auto room = [&](std::uint64_t bytes) {
        group.catalogs[1]->SetDiskSpaceProbeForTests([bytes](const std::filesystem::path&) { return std::optional(bytes); });
        group.catalogs[1]->SampleDisk();
    };
    room(0U);
    ExpectPart(Run(group, 0U, links, s, kCreate), "INVALID_ARGUMENT reason=index_build_failed member=b");
    assert(IndexFiles(group, 1U) == 0U);
    room(std::uint64_t{1U} << 40U);
    Expect(Run(group, 0U, links, s, kCreate), "+OK\r\n");
    group.CatchUp(0U, 1U);
    ExpectIndex(group, {0U, 1U});
}

// A build that is about to end has the table of B, as that of a statement which
// B began as an earlier leader. That is no failure of the offered build.
void ABusyTableHoldsUpABuild() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto links = Connect(group, 0U, {1U, 2U});
    auto& catalog = *group.catalogs[1];
    const auto table = catalog.Require("t");
    const auto column = table->Info().schema.columns.front().id;
    const auto earlier = catalog.PrepareIndex(table, {.name = "earlier", .id = 1U, .column_id = column});
    assert(earlier.build->state() == BuildState::kReady);
    auto reply = Start(s, kCreate);
    AwaitOffer(group, 0U);
    for (unsigned int i = 0U; i < 100U; ++i) {
        const auto report = links.front()->Ask();
        assert(report && report->state == ReportState::kBuilding);
        std::this_thread::yield();
    }
    catalog.DiscardIndex(earlier);
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    ExpectIndex(group, {0U, 1U, 2U});
}

// Only the member itself or a program that cannot read the offer says that a
// build failed. Everything else is the state of one connection or server.
void ARefusedOfferIsNoFailedBuild() {
    for (const char* const reply : {"ERR BUSY reason=reply_budget reply admission budget is full",
             "ERR CANCELLED applied=false reason=connection_killed killed", "ERR TIMEOUT applied=false late",
             "ERR AUTH_FAILED reason=member_removed gone", "ERR INTERNAL internal error"})
        assert(!ReadIndexRefusal(reply));
    for (const char* const reply : {"ERR INVALID_ARGUMENT reason=stale_term early",
             "ERR INVALID_ARGUMENT reason=replication_fenced failed"})
        assert(ReadIndexRefusal(reply)->state == ReportState::kBuilding);
    for (const char* const reply : {"ERR SYNTAX column 13: unexpected word", "ERR UNKNOWN_COMMAND unknown",
             "ERR INVALID_ARGUMENT the offered change is no index"}) {
        const auto report = ReadIndexRefusal(reply);
        assert(report->state == ReportState::kFailed && report->reason == reply);
    }
}

// The start of a member scans for an index from its log. A signal ends it there,
// and the next start does it all.
void AStopEndsAStart() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    group.Writes(2U).MakeAppliedDurable();
    group[0].SetPeerInstance(Id("c"), {});
    Expect(Run(group, 0U, Connect(group, 0U, {1U}), s, kCreate), "+OK\r\n");
    group[0].SetPeerInstance(Id("c"), group[2].instance);
    while (group[2].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 2U);
    // This entry tells the log of C that the one before is committed.
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 8 0 IN t n = 7"));
    while (group[2].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 2U);
    group.Kill(2U);
    for (const bool scanning : {false, true}) {
        Scans scans(/*hold=*/true);
        std::stop_source stopped;
        if (!scanning) (void)stopped.request_stop();
        auto config = group.Config(2U);
        config.startup_stop = stopped.get_token();
        auto ended = std::async(std::launch::async, [&] {
            try {
                const TableCatalog started(std::move(config));
            } catch (const StartupStoppedError&) {
                return true;
            }
            return false;
        });
        if (scanning) {
            scans.Await(1);
            (void)stopped.request_stop();
        }
        assert(ended.get());
    }
    group.Open(2U);
    group.CatchUp(0U, 2U);
    ExpectIndex(group, {0U, 2U});
    group.ExpectClean(2U);
}

std::atomic<std::int64_t> clock_ms{0};
StatementControl::Clock::time_point TestNow() noexcept {
    return StatementControl::Clock::time_point(std::chrono::milliseconds(clock_ms.load()));
}

// CANCEL and the statement timeout end the scan of the leader and its wait for
// the others. The members forget the index.
void AStoppedStatementLeavesNothing() {
    Cluster group(3U, 0U, kSeed);
    group.options.index_idle = 0ms;
    for (std::size_t i = 0U; i < 3U; ++i) group.Open(i);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto links = Connect(group, 0U, {1U});
    const auto last = group[0].Status().last;
    for (const auto reason : {StatementStopReason::kCancelled, StatementStopReason::kTimeout}) {
        for (const bool scanning : {true, false}) {
            Scans scans(scanning);
            StatementControl control(TestNow(), reason == StatementStopReason::kTimeout ? 1000U : 0U, &TestNow);
            assert(control.Start());
            auto reply = std::async(std::launch::async, [&] {
                const ScopedStatementControl statement(&control);
                return s.Run(kCreate);
            });
            AwaitOffer(group, 0U);
            (void)links.front()->Ask();
            if (scanning) scans.Await(2);
            else AwaitOwnBuild(group, 0U);
            clock_ms += 1000;
            assert(control.RequestStop(reason));
            ExpectPart(reply.get(), reason == StatementStopReason::kTimeout ? "TIMEOUT applied=false" : "CANCELLED applied=false");
            assert(group[0].Status().last == last && !group.Writes(0U).Indexes().Offered());
            (void)group.Writes(1U).ExpireIndexBuilds();
            AwaitPreparations(group, 1U, 0U);
            ExpectNoIndex(group, {0U, 1U});
        }
    }
    Expect(group.Write(0U, 1U, other, "ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
}

// The right to the table goes during the build. The change of the user comes
// first in the log, so the index must not follow it.
void ABuildLosesItsRight() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Fill(group, s, {1U, 2U});
    const auto users = std::make_shared<UserRegistry>(group.Path(0U), std::nullopt, std::array<std::uint8_t, 32>{});
    EngineConfig config;
    config.users = users;
    CommandEngine engine(std::move(config), group.catalogs[0]);
    const auto run = [&](SessionState& session, const std::string& line, const Parameters& parameters = {}) {
        return engine.Execute(session, line + "\r\n", parameters);
    };
    const auto open = [&](const std::string& user) {
        auto session = std::make_unique<SessionState>();
        const auto login = scram::StartClientLogin(user, scram::NewNonce());
        const auto first = run(*session, "HELLO 3 USER " + user + " $1", {login.first});
        assert(first.starts_with("+SCRAM "));
        const auto end = scram::FinishClientLogin(login, "secret", first.substr(7U, first.size() - 9U));
        const auto greeting = run(*session, "AUTH $1", {end.message});
        if (!greeting.starts_with('%')) Expect(greeting, "a login");
        return session;
    };
    const auto admin = open("admin");
    const auto change = [&](const std::string& line) {
        Expect(group.Pump(0U, 1U, [&] { return run(*admin, line); }), "+OK\r\n");
    };
    change("GRANT ADMIN ON t TO reader");
    const auto reader = open("reader");
    const auto links = Connect(group, 0U, {1U, 2U});
    Scans scans(/*hold=*/true);
    auto reply = std::async(std::launch::async, [&] { return run(*reader, kCreate); });
    AwaitOffer(group, 0U);
    for (const auto& link : links) (void)link->Ask();
    scans.Await(3);
    change("REVOKE ADMIN ON t FROM reader");
    const auto last = group[0].Status().last;
    scans.Release();
    ExpectPart(Finish(group, 0U, links, reply), "PERMISSION_DENIED");
    assert(group[0].Status().last == last);
    ExpectNoIndex(group, {0U});
    // The table is open again.
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 40 0 IN t n = 4"));
}

CatalogConfig SingleConfig(const std::filesystem::path& root) {
    CatalogConfig config;
    config.data_dir = root;
    config.replication = std::make_shared<const ReplicationOptions>();
    return config;
}

// A group of one voter decides alone, so its own threads finish a statement.
constexpr const char* kCreateSharded = "CREATE INDEX idx ON world (n)";

// A sharded table with a part for x below 32 and one for the rest. Two blocks in each
// have the value of the lookups.
void MakeSharded(const Cluster& group, Session& session) {
    const auto leader = Of(group, 0U, 1U);
    MakeCluster(leader);
    Expect(group.Write(0U, 1U, session, "CREATE TABLE world (n u16) CHUNK 4 x 4 IN MAP terrain ID '" +
        StoreIdHex(Number(9U)) + "'"), "+OK\r\n");
    PlanTheSplit(leader);
    BeginImports(leader);
    assert(Freeze(leader));
    HandOverAll(leader);
    PublishTheSplit(leader);
    for (const std::string block : {"0 0", "9 9", "32 0", "50 1"})
        (void)Revision(group.Write(0U, 1U, session, "SET BLOCK " + block + " IN world n = 7"));
    (void)Revision(group.Write(0U, 1U, session, "SET BLOCK 1 1 IN world n = 8"));
    for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
}

// Both parts of a member have the index of the table and find `rows` blocks with it.
void ExpectShardedIndex(const std::shared_ptr<TableCatalog>& catalog, const std::map<RangeId, std::size_t>& rows) {
    Session session(catalog);
    const auto definition = catalog->Ranges()->tables.at("world").definition.manifest().indexes;
    assert(definition.size() == 1U);
    for (const auto& [range, count] : rows) {
        assert(catalog->Require(PartName("world", range))->Info().indexes == definition);
        const auto lookup = "GET BLOCKS FROM world RANGE " + std::to_string(range) + " COLUMNS n WHERE ";
        const auto found = session.Run(lookup + "n = 7");
        ExpectPart(found, "$4\r\nrows\r\n*" + std::to_string(count) + "\r\n");
        Expect(found, session.Run(lookup + "NOT (NOT (n = 7)) ALLOW SCAN"));
    }
}

void ExpectNoShardedIndex(const std::shared_ptr<TableCatalog>& catalog) {
    assert(catalog->Ranges()->tables.at("world").definition.manifest().indexes.empty());
    for (const auto range : {kLower, kUpper}) {
        const auto part = catalog->Require(PartName("world", range));
        assert(part->Info().indexes.empty() && !TableCatalog::CurrentIndexBuild(part));
        const auto directory = catalog->data_dir() / "tables" / PartName("world", range) / "indexes";
        if (!std::filesystem::exists(directory)) continue;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(directory)) assert(!entry.is_regular_file());
    }
}

// One offer and one entry for all parts, and each member scans each of them once.
void AnIndexIsInEveryRange() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Scans scans;
    {
        Session s(group.catalogs[0]);
        MakeSharded(group, s);
        const auto links = Connect(group, 0U, {1U, 2U});
        const auto change = [&](const std::string& line, int scanned) {
            const auto before = group[0].Status().last.index;
            const auto count = scans.count();
            Expect(Run(group, 0U, links, s, line), "+OK\r\n");
            assert(group[0].Status().last.index == before + 1U);
            for (const std::size_t member : {1U, 2U}) {
                group.CatchUp(0U, member);
                AwaitPreparations(group, member, 0U);
            }
            assert(scans.count() == count + scanned);
            const auto entry = DecodeChangeEntry(group[1].ReadyEntry(before + 1U).payload);
            assert(entry.tables.size() == 2U && entry.ranges && entry.tables.front().aspects == kChangeIndexes);
        };
        const auto expect = [&](const std::map<RangeId, std::size_t>& rows) {
            for (std::size_t member = 0U; member < 3U; ++member) {
                assert(!group.Writes(member).Failed());
                ExpectShardedIndex(group.catalogs[member], rows);
            }
        };
        change(kCreateSharded, 6);
        expect({{kLower, 2U}, {kUpper, 2U}});
        assert(group.catalogs[0]->Require(PartName("world", kFirst))->Info().indexes.empty());
        const auto last = group[0].Status().last;
        Expect(Run(group, 0U, links, s, "CREATE INDEX IF NOT EXISTS idx ON world (n)"), "+OK\r\n");
        ExpectPart(Run(group, 0U, links, s, kCreateSharded), "reason=index_exists");
        ExpectPart(Run(group, 0U, links, s, "CREATE INDEX other ON world (nothing)"), "unknown block column");
        assert(group[0].Status().last == last);
        // Later writes reach the index of their part.
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 60 0 IN world n = 7"));
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN world n = 9"));
        for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
        expect({{kLower, 1U}, {kUpper, 3U}});
        change("DROP INDEX idx ON world", 0);
        for (const auto& catalog : group.catalogs) ExpectNoShardedIndex(catalog);
        change(kCreateSharded, 6);
        expect({{kLower, 1U}, {kUpper, 3U}});
    }
    for (std::size_t member = 0U; member < 3U; ++member) {
        group.Crash(member);
        ExpectShardedIndex(group.catalogs[member], {{kLower, 1U}, {kUpper, 3U}});
        group.ExpectClean(member);
    }
}

// Writes go on beside the builds, and what they change is in the index. Other
// statements on the table are refused or end all builds.
void OthersMeetTheBuildsOfAShardedTable() {
    Cluster group(3U, 0U, kSeed);
    group.options.index_idle = 0ms;
    for (std::size_t i = 0U; i < 3U; ++i) group.Open(i);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    MakeSharded(group, s);
    const auto run = [&](const std::string& line) { return group.Write(0U, 1U, other, line); };
    {
        const auto links = Connect(group, 0U, {1U, 2U});
        Scans scans(/*hold=*/true);
        auto reply = Start(s, kCreateSharded);
        AwaitOffer(group, 0U);
        // The first part of the leader has its scan, and the second one not yet.
        scans.Await(1);
        (void)Revision(run("SET BLOCK 2 2 IN world n = 7"));
        (void)Revision(run("SET BLOCK 40 0 IN world n = 7"));
        ExpectPart(run("ALTER TABLE world ADD COLUMN x u8 NULL"), "reason=index_build_in_progress");
        ExpectPart(run("CREATE INDEX second ON world (n)"), "reason=index_build_in_progress");
        scans.Release();
        Expect(Finish(group, 0U, links, reply), "+OK\r\n");
        for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
        for (const auto& catalog : group.catalogs) ExpectShardedIndex(catalog, {{kLower, 3U}, {kUpper, 3U}});
        Expect(run("DROP INDEX idx ON world"), "+OK\r\n");
        for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
    }
    const auto links = Connect(group, 0U, {1U});
    const auto ended = [&](const std::string& line) {
        Scans scans(/*hold=*/true);
        auto reply = Start(s, kCreateSharded);
        AwaitOffer(group, 0U);
        (void)links.front()->Ask();
        // One part of each member.
        scans.Await(2);
        Expect(run(line), "+OK\r\n");
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=index_build_cancelled");
        group.CatchUp(0U, 1U);
        (void)group.Writes(1U).ExpireIndexBuilds();
        AwaitPreparations(group, 1U, 0U);
        assert(!group.Writes(0U).Failed() && !group.Writes(1U).Failed());
    };
    ended("DROP INDEX idx ON world");
    ExpectNoShardedIndex(group.catalogs[0]);
    ExpectNoShardedIndex(group.catalogs[1]);
    ended("DROP TABLE world");
    assert(!group.catalogs[1]->Ranges()->tables.contains("world"));
}

// A split that begins during the scans comes first, and no part gets the index.
void ASplitMeetsTheBuildsOfAShardedTable() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    MakeSharded(group, s);
    const auto links = Connect(group, 0U, {1U, 2U});
    Scans scans(/*hold=*/true);
    auto reply = Start(s, kCreateSharded);
    AwaitOffer(group, 0U);
    scans.Await(1);
    const auto own = group.Group(0U).membership.group;
    const bool planned = Of(group, 0U, 1U).Records([&](const RangeRecords& records) { return PlanSplit(records, kUpper, 1U, 0, own); });
    assert(planned);
    scans.Release();
    ExpectPart(Finish(group, 0U, links, reply), "INVALID_ARGUMENT reason=range_busy");
    for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
    ExpectNoShardedIndex(group.catalogs[0]);
    ExpectPart(Run(group, 0U, links, s, kCreateSharded), "INVALID_ARGUMENT reason=range_busy");
}

std::shared_ptr<Table> PartOf(const Cluster& group, std::size_t member, RangeId range) {
    return group.catalogs[member]->Require(PartName("world", range));
}

// The leadership ends while the parts are scanned.
void ANewLeaderEndsTheBuildsOfAShardedTable() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session a(group.catalogs[0]);
    MakeSharded(group, a);
    {
        // The leader has its first part and scans the second one.
        Scans scans(/*hold=*/true);
        const auto links = Connect(group, 0U, {1U, 2U});
        auto reply = Start(a, kCreateSharded);
        AwaitOffer(group, 0U);
        scans.Await(1);
        scans.Allow(1);
        scans.Await(2);
        for (const auto& link : links) (void)link->Ask();
        scans.Await(4);
        group.Elect(1U, 2U);
        group.CatchUp(1U, 0U);
        group.CatchUp(1U, 2U);
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=not_leader leader_id=b");
        for (const std::size_t i : {1U, 2U}) AwaitPreparations(group, i, 0U);
        for (const auto& catalog : group.catalogs) ExpectNoShardedIndex(catalog);
    }
    Session b(group.catalogs[1]);
    const auto links = Connect(group, 1U, {0U, 2U});
    Expect(Run(group, 1U, links, b, kCreateSharded), "+OK\r\n");
    group.CatchUp(1U, 0U);
    group.CatchUp(1U, 2U);
    for (const auto& catalog : group.catalogs) ExpectShardedIndex(catalog, {{kLower, 2U}, {kUpper, 2U}});
}

// The entry waits for a quorum when the leader goes. All members have it or none.
void ANewLeaderDecidesTheIndexOfAShardedTable() {
    for (const bool kept : {false, true}) {
        Cluster group(3U, 0U, kSeed);
        group.Elect(0U, 1U);
        Session a(group.catalogs[0]);
        MakeSharded(group, a);
        Scans scans;
        const auto links = Connect(group, 0U, {1U, 2U});
        auto reply = Start(a, kCreateSharded);
        Until([&] {
            for (const auto& link : links) (void)link->Ask();
            return group.Writes(0U).Pending() == 1U;
        });
        assert(scans.count() == 6 && group[0].SyncLog());
        if (kept) {
            const auto request = group[0].Request(Id("b")).value();
            assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
        }
        group.Elect(1U, 2U);
        group.CatchUp(1U, 2U);
        assert(scans.count() == 6);
        group.CatchUp(1U, 0U);
        ExpectPart(reply.get(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
        for (const std::size_t i : {1U, 2U}) AwaitPreparations(group, i, 0U);
        for (const auto& catalog : group.catalogs) {
            if (kept) ExpectShardedIndex(catalog, {{kLower, 2U}, {kUpper, 2U}});
            else ExpectNoShardedIndex(catalog);
        }
        Session b(group.catalogs[1]);
        const auto next = Connect(group, 1U, {0U, 2U});
        Expect(Run(group, 1U, next, b, "CREATE INDEX IF NOT EXISTS idx ON world (n)"), "+OK\r\n");
        group.CatchUp(1U, 0U);
        group.CatchUp(1U, 2U);
        for (const auto& catalog : group.catalogs) ExpectShardedIndex(catalog, {{kLower, 2U}, {kUpper, 2U}});
    }
}

// C is away during the builds. It scans both parts when the entry reaches it.
void AMemberIsAwayDuringTheBuildsOfAShardedTable() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    MakeSharded(group, s);
    group[0].SetPeerInstance(Id("c"), {});
    group.Writes(0U).Indexes().Forget(Id("c"));
    Scans scans;
    const auto links = Connect(group, 0U, {1U});
    Expect(Run(group, 0U, links, s, kCreateSharded), "+OK\r\n");
    group.CatchUp(0U, 1U);
    assert(scans.count() == 4);
    group[0].SetPeerInstance(Id("c"), group[2].instance);
    group.CatchUp(0U, 2U);
    assert(scans.count() == 6);
    for (const auto& catalog : group.catalogs) ExpectShardedIndex(catalog, {{kLower, 2U}, {kUpper, 2U}});
}

// Two writes to one part, of which the second one is too much for its capture on one
// member. The build of that part has to be there.
void Outgrow(const Cluster& group, Session& writer, std::size_t member, RangeId range) {
    TableIndexTestAccess::SetCaptureBudget(PartOf(group, member, range)->Acquire()->store(),
        SecondaryIndex::StageBytes(1U, 2U) + 1U);
    const std::string row = range == kLower ? "2 2" : "40 0";
    for (const char* const value : {"5", "7"})
        (void)Revision(group.Write(0U, 1U, writer, "SET BLOCK " + row + " IN world n = " + value));
    group.CatchUp(0U, 1U);
}

// The first part waits for the others and gets too many writes meanwhile. Only that
// part is scanned again, on the leader and on another member.
void APartOutgrowsItsCapture() {
    Cluster group(3U, 0U, kSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    MakeSharded(group, s);
    const auto links = Connect(group, 0U, {1U, 2U});
    {
        Scans scans(/*hold=*/true);
        auto reply = Start(s, kCreateSharded);
        AwaitOffer(group, 0U);
        scans.Await(1);
        scans.Allow(1);
        // Here the leader has the build of its first part and scans the second one.
        scans.Await(2);
        const auto first = TableCatalog::CurrentIndexBuild(PartOf(group, 0U, kLower));
        assert(first.build->state() == BuildState::kReady);
        Outgrow(group, writer, 0U, kLower);
        assert(first.build->state() == BuildState::kFailed && first.build->Outgrown());
        scans.Release();
        Expect(Finish(group, 0U, links, reply), "+OK\r\n");
        for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
        assert(scans.count() == 7);
        for (const auto& catalog : group.catalogs) ExpectShardedIndex(catalog, {{kLower, 3U}, {kUpper, 2U}});
        Expect(group.Write(0U, 1U, writer, "DROP INDEX idx ON world"), "+OK\r\n");
        for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
    }
    Scans scans;
    auto reply = Start(s, kCreateSharded);
    AwaitOffer(group, 0U);
    // C is not asked, so the statement waits.
    links[0]->AwaitState(ReportState::kReady);
    Until([&] { return scans.count() == 4; });
    Outgrow(group, writer, 1U, kUpper);
    Until([&] { return scans.count() == 5; });
    links[0]->AwaitState(ReportState::kReady);
    Expect(Finish(group, 0U, links, reply), "+OK\r\n");
    for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
    assert(scans.count() == 7);
    for (const auto& catalog : group.catalogs) ExpectShardedIndex(catalog, {{kLower, 3U}, {kUpper, 3U}});
}

// One part fails for good, and then no part of any member has the index.
void APartFailsForGood() {
    Cluster group(3U, 0U, kSeed);
    group.options.index_idle = 0ms;
    for (std::size_t i = 0U; i < 3U; ++i) group.Open(i);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    MakeSharded(group, s);
    const auto links = Connect(group, 0U, {1U, 2U});
    const auto forgotten = [&] {
        for (const std::size_t i : {1U, 2U}) {
            (void)group.Writes(i).ExpireIndexBuilds();
            AwaitPreparations(group, i, 0U);
        }
        for (const auto& catalog : group.catalogs) ExpectNoShardedIndex(catalog);
    };
    // Somebody else's directory has the place of the index in the second part.
    for (const std::size_t member : {0U, 1U}) {
        const auto last = group[0].Status().last;
        const auto foreign = group.Path(member) / "tables" / PartName("world", kUpper) / "indexes" / "1";
        std::filesystem::create_directories(foreign);
        std::ofstream(foreign / "keep") << "foreign";
        ExpectPart(Run(group, 0U, links, s, kCreateSharded), member == 0U ? "the index directory is occupied"
            : "INVALID_ARGUMENT reason=index_build_failed member=b");
        assert(group[0].Status().last == last);
        std::filesystem::remove_all(foreign);
        forgotten();
    }

    // One that outgrows its capture again and again is given up.
    {
        Scans scans;
        auto reply = Start(s, kCreateSharded);
        AwaitOffer(group, 0U);
        links[0]->AwaitState(ReportState::kReady);
        Until([&] { return scans.count() == 4; });
        for (std::size_t round = 1U; round <= kMaxPartBuilds; ++round) {
            Outgrow(group, writer, 1U, kLower);
            links[0]->AwaitState(round < kMaxPartBuilds ? ReportState::kReady : ReportState::kFailed);
        }
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=index_build_failed member=b");
        assert(scans.count() == 7);
        group.CatchUp(0U, 2U);
        forgotten();
    }
    // The leader waits for the others after its own builds.
    Scans scans;
    auto reply = Start(s, kCreateSharded);
    const auto ready = [&] {
        const auto build = TableCatalog::CurrentIndexBuild(PartOf(group, 0U, kUpper));
        const auto first = TableCatalog::CurrentIndexBuild(PartOf(group, 0U, kLower));
        return build && first && build.build->state() == BuildState::kReady && first.build->state() == BuildState::kReady;
    };
    for (std::size_t round = 1U; round <= kMaxPartBuilds; ++round) {
        Until(ready);
        Outgrow(group, writer, 0U, kUpper);
    }
    ExpectPart(reply.get(), "INVALID_ARGUMENT reason=index_build_cancelled");
    group.CatchUp(0U, 2U);
    forgotten();
}

// Two groups of one cluster get the same statement. Their definitions agree, and a
// repeat is known in both.
void TwoGroupsBuildTheSameIndex() {
    std::vector<StoreId> keys;
    std::vector<TableRecord> records;
    for (const bool first : {true, false}) {
        Cluster group(3U, 0U, kSeed);
        group.Elect(0U, 1U);
        Session s(group.catalogs[0]);
        MakeSharded(group, s);
        const bool joined = Of(group, 0U, 1U).Records([](const RangeRecords& held) {
            auto next = held;
            GroupRecord other;
            other.name = "two";
            other.endpoints.push_back("chunks://b.example:4242/");
            next.groups.emplace(Number(0xb2U), other);
            return next;
        });
        assert(joined);
        for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
        const auto links = Connect(group, 0U, {1U, 2U});
        const auto table = [&] { return group.catalogs[0]->Ranges()->tables.at("world"); };
        const auto before = StoreIdHex(DefinitionKey(table()));
        const auto create = "CREATE INDEX idx ON world AT DEFINITION '" + before + "' (n)";
        // The second group has other blocks and builds meanwhile.
        if (!first) (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 60 0 IN world n = 7"));
        ExpectPart(Run(group, 0U, links, s, kCreateSharded), "INVALID_ARGUMENT reason=definition_required");
        Expect(Run(group, 0U, links, s, create), "+OK\r\n");
        const auto last = group[0].Status().last;
        Expect(Run(group, 0U, links, s, create), "+OK\r\n");
        assert(group[0].Status().last == last);
        for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
        for (const auto& catalog : group.catalogs) ExpectShardedIndex(catalog, {{kLower, 2U}, {kUpper, first ? 2U : 3U}});
        keys.push_back(DefinitionKey(table()));
        records.push_back(table());
    }
    assert(keys[0] == keys[1] && records[0] == records[1] && records[0].version == 2U);
}

const std::vector<const char*> kShardedPoints{kAfterMarker, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_1_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_AFTER_RENAME_ONCE", "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_2_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_3_ONCE", "CHUNKDB_FAILPOINT_CRASH_RANGES_BEFORE_REPLACE_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_RANGES_AFTER_REPLACE_ONCE", "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_4_ONCE",
    "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_AFTER_OPEN_ONCE"};

// B crashes while it applies the index with the builds that it has.
int ShardedChild(const std::filesystem::path& out, const char* point) {
    Cluster group(3U, 0U, kSeed);
    std::ofstream(out) << group.Path(1U).string();
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    MakeSharded(group, s);
    auto links = Connect(group, 0U, {1U, 2U});
    links.front()->applies = false;
    group.Writes(1U).MakeAppliedDurable();
    Expect(Run(group, 0U, links, s, kCreateSharded), "+OK\r\n");
    // C changes its tables on a thread of its own, which must not meet the failpoint.
    group.CatchUp(0U, 2U);
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    const txn_test::ScopedEnv failpoint(point, "1");
    group.Drain(1U);
    return 3;
}

void Serve(const TableCatalog& catalog) {
    const auto& group = *catalog.replication_group();
    group.writes->Start();
    Until([&] {
        group.election->Tick();
        return group.writes->ServingTerm() != 0U;
    });
}

// The statement on a leader, after a write that nothing made durable.
int LeaderChild(const std::filesystem::path& root, bool drop, const char* point) {
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(*catalog);
    Session session(catalog);
    if (drop) Expect(session.Run(kCreate), "+OK\r\n");
    (void)Revision(session.Run("SET BLOCK 0 0 IN t n = 7"));
    const txn_test::ScopedEnv failpoint(point, "1");
    (void)session.Run(drop ? "DROP INDEX idx ON t" : kCreate);
    return 3;
}

bool InPreparation(std::string_view point) { return point == kAfterCapture || point == kAfterBase; }

// B crashes while it builds the offered index, or while it applies the entry
// with the build that it has. The parent finds its directory in `out`. With
// `known` the entry reaches B after its commit, and the log of B says so. Else B
// is a part of the quorum, and nothing on its disk says that the entry committed.
int FollowerChild(const std::filesystem::path& out, bool drop, bool known, const char* point) {
    Cluster group(3U, 0U, kSeed);
    std::ofstream(out) << group.Path(1U).string();
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    const auto links = Connect(group, 0U, {1U, 2U});
    if (drop) {
        Expect(Run(group, 0U, links, s, kCreate), "+OK\r\n");
        group.CatchUp(0U, 1U);
    }
    group.Writes(1U).MakeAppliedDurable();
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 7"));
    // An offered build begins once a member has applied this write.
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    auto reply = Start(s, drop ? "DROP INDEX idx ON t" : kCreate);
    if (InPreparation(point)) {
        // The failpoint belongs to B alone once A has its build.
        AwaitOwnBuild(group, 0U);
        const txn_test::ScopedEnv failpoint(point, "1");
        links.front()->AwaitState(ReportState::kReady);
        // The statement would wait for C.
        std::_Exit(3);
    }
    Until([&] {
        for (const auto& link : links) (void)link->Ask();
        return group.Writes(0U).Pending() == 1U;
    });
    group.Commit(0U, known ? 2U : 1U);
    Expect(reply.get(), "+OK\r\n");
    group.CatchUp(0U, 2U);
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    const txn_test::ScopedEnv failpoint(point, "1");
    group.Drain(1U);
    return 3;
}

// Stops again while the start finishes the change.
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

void ExpectVerified(const std::filesystem::path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
}

// The index is complete or absent without a file, and the write before the
// statement is there.
void ExpectMember(const std::shared_ptr<TableCatalog>& catalog, bool present) {
    Session session(catalog);
    Expect(session.Run("GET BLOCK 0 0 FROM t"), Row(7U));
    const auto rows = session.Run(kLookup);
    if (present) ExpectPart(rows, "$4\r\nrows\r\n*1\r\n");
    else ExpectPart(rows, "reason=no_index");
    if (present) return;
    const auto indexes = catalog->data_dir() / "tables" / "t" / "indexes";
    if (!std::filesystem::exists(indexes)) return;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(indexes)) assert(!entry.is_regular_file());
}

void LeaderCrashBoundaries(const std::string& executable) {
    Cluster group(1U, 0U, kSeed);
    group.catalogs[0].reset();
    const auto root = group.temp.path() / "crashed";
    for (const bool drop : {false, true}) {
        for (const char* const point : {kAfterCapture, kAfterBase, kBeforeDecision, kBeforeMarker, kAfterMarker, kBeforeSync,
                 kAfterSync}) {
            const bool staged = !InPreparation(point) && point != kBeforeDecision;
            if (drop && !staged) continue;
            std::filesystem::remove_all(root);
            CopyDirectory(group.Path(0U), root);
            ExpectCrash(executable, {"--leader-child", root.string(), drop ? "drop" : "create", point});
            {
                const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
                if (staged && point != kBeforeMarker) ExpectMember(catalog, !drop);
                // The only voter has the entry, so its next term keeps it.
                Serve(*catalog);
                ExpectMember(catalog, staged && !drop);
                Session session(catalog);
                Expect(session.Run(drop ? "DROP INDEX IF EXISTS idx ON t" : "CREATE INDEX IF NOT EXISTS idx ON t (n)"), "+OK\r\n");
                ExpectMember(catalog, !drop);
            }
            ExpectVerified(root);
        }
    }
}

void ShardedCrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-sharded-indexes"};
    const auto out = temp.path() / "directory";
    for (const char* const point : kShardedPoints) {
        ExpectCrash(executable, {"--sharded-child", out.string(), point});
        std::string line;
        {
            std::ifstream input(out);
            std::getline(input, line);
        }
        const std::filesystem::path root(line);
        ExpectVerified(root);
        for (unsigned int i = 0U; i < 2U; ++i) {
            ExpectShardedIndex(std::make_shared<TableCatalog>(SingleConfig(root)), {{kLower, 2U}, {kUpper, 2U}});
            ExpectVerified(root);
        }
        std::filesystem::remove_all(root.parent_path());
    }
}

void FollowerCrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-group-indexes"};
    const auto out = temp.path() / "directory";
    const auto expect = [](const std::filesystem::path& root, bool present) {
        for (unsigned int i = 0U; i < 2U; ++i) {
            ExpectMember(std::make_shared<TableCatalog>(SingleConfig(root)), present);
            ExpectVerified(root);
        }
    };
    for (const bool drop : {false, true}) {
        for (const char* const point : {kAfterCapture, kAfterBase, kBeforeDecision, kBeforeMarker, kAfterMarker, kBeforeSync,
                 kAfterSync}) {
            const bool begun = !InPreparation(point) && point != kBeforeDecision && point != kBeforeMarker;
            if (drop && (InPreparation(point) || point == kBeforeDecision)) continue;
            for (const bool known : {false, true}) {
                // After the marker the start finishes the change in any case.
                if (known && (begun || InPreparation(point))) continue;
                ExpectCrash(executable, {"--follower-child", out.string(), drop ? "drop" : "create",
                    known ? "known" : "unknown", point});
                std::string line;
                {
                    std::ifstream input(out);
                    std::getline(input, line);
                }
                const std::filesystem::path root(line);
                if (!drop && point == kAfterMarker) {
                    // The start scans by itself, and it can stop at each step too.
                    const auto again = temp.path() / "again";
                    for (const char* const later : {kAfterCapture, kAfterBase, kBeforeDecision, kBeforeSync, kAfterSync}) {
                        std::filesystem::remove_all(again);
                        CopyDirectory(root, again);
                        ExpectCrash(executable, {"--open-child", again.string(), later});
                        expect(again, true);
                    }
                }
                // A start applies what its log knows as committed, also a change
                // that never began here.
                expect(root, (begun || known) != drop);
                std::filesystem::remove_all(root.parent_path());
            }
        }
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 5 && std::string_view(argv[1]) == "--leader-child")
        return LeaderChild(argv[2], std::string_view(argv[3]) == "drop", argv[4]);
    if (argc == 6 && std::string_view(argv[1]) == "--follower-child")
        return FollowerChild(argv[2], std::string_view(argv[3]) == "drop", std::string_view(argv[4]) == "known", argv[5]);
    if (argc == 4 && std::string_view(argv[1]) == "--open-child") return OpenChild(argv[2], argv[3]);
    if (argc == 4 && std::string_view(argv[1]) == "--sharded-child") return ShardedChild(argv[2], argv[3]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        LeaderCrashBoundaries(argv[0]);
        FollowerCrashBoundaries(argv[0]);
        ShardedCrashBoundaries(argv[0]);
        return 0;
    }
    StatementsReachEveryMember();
    TheNextOfferLeavesABuildToTheLog();
    ALongBuildHoldsUpNothing();
    AMemberWithoutTheFeatureIsNotReady();
    AFeatureInterruptsABuild();
    ARenameInterruptsABuild();
    AMemberThatLeavesIsNotWaitedFor();
    ALearnerBuildsButDoesNotCount();
    AFailedBuildIsRefusedEverywhere();
    ANewLeaderEndsABuild();
    ANewLeaderDecidesAPublication();
    AnOldLeaderFindsNothingToDo();
    ARestartForgetsAPreparation();
    AnInstallationBeginsABuildAgain();
    ADropEndsABuild();
    AChangeMeetsABuildThatStarts();
    AnIndexIsInEveryRange();
    OthersMeetTheBuildsOfAShardedTable();
    ASplitMeetsTheBuildsOfAShardedTable();
    ANewLeaderEndsTheBuildsOfAShardedTable();
    ANewLeaderDecidesTheIndexOfAShardedTable();
    AMemberIsAwayDuringTheBuildsOfAShardedTable();
    APartOutgrowsItsCapture();
    APartFailsForGood();
    TwoGroupsBuildTheSameIndex();
    AFailedMergeEndsOnlyTheBuild();
    ADefinitionInTheLogKeepsItsBuild();
    ARemovedMemberIsNotWaitedFor();
    AFinishedBuildWaitsForItsTurn();
    AFullMemberRefusesABuild();
    ABusyTableHoldsUpABuild();
    ARefusedOfferIsNoFailedBuild();
    AStopEndsAStart();
    AStoppedStatementLeavesNothing();
    ABuildLosesItsRight();
    return 0;
}
