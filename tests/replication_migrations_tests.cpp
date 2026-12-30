// MIGRATE in a replication group
// (docs/design/SYNCHRONOUS_WRITES.md, Migrations): one entry for all steps on
// every member, the ledger, leaders that change, the check of stored values,
// copies and backups, and a crash at every durable step.
//
// The group of replication_cluster.hpp runs step by step.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "backup.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunkdb/migration_health.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feed_slots.hpp"
#include "migrations.hpp"
#include "migrations_records.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_reads.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "verify.hpp"
#include "wait_test_utils.hpp"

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
    // The statement whose turn it is, and `count` - 1 that wait for theirs.
    static void AwaitStatements(ReplicationWrites& writes, std::size_t count) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        const auto reached = [&] {
            std::lock_guard lock(writes.exclusive_.mutex_);
            return writes.exclusive_.queue_.size() >= count;
        };
        while (!reached()) {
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

constexpr const char* kApplied = "+applied\r\n";
constexpr const char* kSkipped = "+skipped\r\n";

// A member that takes logins, as chunkdb_server does.
struct Server {
    std::shared_ptr<TableCatalog> catalog;
    std::shared_ptr<UserRegistry> users;
    std::unique_ptr<CommandEngine> engine;

    explicit Server(std::shared_ptr<TableCatalog> source) : catalog(std::move(source)) {
        users = std::make_shared<UserRegistry>(catalog->data_dir(), std::nullopt, std::array<std::uint8_t, 32>{});
        EngineConfig config;
        config.users = users;
        config.txn_max_duration = 60s;
        engine = std::make_unique<CommandEngine>(std::move(config), catalog);
    }
    std::string Run(SessionState& session, const std::string& line, const Parameters& parameters = {}) const {
        return engine->Execute(session, line + "\r\n", parameters);
    }
    std::unique_ptr<SessionState> Open(const std::string& user) const {
        auto session = std::make_unique<SessionState>();
        const auto login = scram::StartClientLogin(user, scram::NewNonce());
        auto reply = Run(*session, "HELLO 3 USER " + user + " $1", {login.first});
        if (reply.starts_with("+SCRAM ")) {
            const auto last = scram::FinishClientLogin(login, "secret", reply.substr(7U, reply.size() - 9U));
            reply = Run(*session, "AUTH $1", {last.message});
        }
        if (!reply.starts_with('%')) Expect(reply, "a login");
        return session;
    }
};

// Stops a thread each time it reaches a point of a table, until the test lets it
// go.
class HeldPoint final : public MigrationTestHook {
  public:
    HeldPoint(TableCatalog& catalog, Point point, std::string table)
        : catalog_(catalog), point_(point), table_(std::move(table)) {
        catalog_.SetMigrationTestHook(this);
    }
    ~HeldPoint() override { catalog_.SetMigrationTestHook(nullptr); }
    void Run(Point point, std::string_view table) override {
        if (point != point_ || table != table_) return;
        std::unique_lock lock(mutex_);
        reached_ = true;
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

StoreManifest TableManifest(const std::filesystem::path& root, const std::string& table) {
    return ReadStoreManifest(root / "tables" / table).value();
}

bool HasBlockColumn(const std::filesystem::path& root, const std::string& table, std::string_view name) {
    const auto manifest = TableManifest(root, table);
    return std::ranges::any_of(manifest.schema.columns, [&](const Column& column) { return column.name == name; });
}

std::vector<FeedSlot> Slots(TableCatalog& catalog, const std::string& table) {
    return catalog.Require(table)->ListFeedSlots(true);
}

std::optional<FeedSlot> FindSlot(TableCatalog& catalog, const std::string& table, std::string_view name) {
    for (const auto& slot : Slots(catalog, table))
        if (slot.name == name) return slot;
    return std::nullopt;
}

// The number of migrations in the ledger of a member.
std::size_t Recorded(const Cluster& group, std::size_t member) {
    const auto ledger = ReadMigrationRecords(group.Path(member));
    return ledger.size();
}

ChangeEntry LastChange(const Cluster& group, std::size_t member) {
    return DecodeChangeEntry(group[member].ReadyEntry(group[member].Status().committed.index).payload);
}

void DeliverCommitted(const Cluster& group, std::size_t from, std::size_t to) {
    while (group[to].Status().committed != group[from].Status().committed) (void)group.Deliver(from, to);
}

void ExpectVerified(const std::filesystem::path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
}

// What a consumer depends on. The member and the table only say where a difference is.
std::string Describe(const std::string& member, const std::string& table, const std::optional<FeedSlot>& slot) {
    const auto place = "member " + member + ", table " + table + ": ";
    if (!slot) return place + "no such slot";
    std::string columns;
    if (slot->filters.column_ids)
        for (const auto id : *slot->filters.column_ids) columns += " " + std::to_string(id);
    return place + "slot " + slot->name + " at " + std::to_string(slot->position.revision) + " of " +
        StoreIdHex(slot->position.epoch) + ", owner " + slot->owner.value_or("(none)") + ", areas " +
        std::to_string(slot->filters.areas.size()) + ", columns" + (slot->filters.column_ids ? columns : " (all)") +
        ", channels " + std::to_string(slot->filters.channels.size()) + (slot->filters.no_before ? ", no before" : "") +
        (slot->filters.chunks ? ", chunks" : "") + (slot->lost ? ", lost" : "") + (slot->resync ? ", resync" : "");
}

// These members have the same ledger, users and tables, in memory and on disk. Each
// of them has applied the last entry: a restarted one knows only from its leader
// that an entry with slot positions is committed.
void ExpectSameState(const Cluster& group, const std::vector<std::size_t>& members) {
    const auto first = members.front();
    const auto ledger = ReadMigrationRecords(group.Path(first));
    const auto users = LoadFile(group.Path(first) / kUsersFileName);
    const auto tables = group.catalogs[first]->List();
    for (const auto member : members) {
        const auto root = group.Path(member);
        const auto stored = ReadMigrationRecords(root);
        const auto listed = group.catalogs[member]->Migrations();
        const auto logins = LoadFile(root / kUsersFileName);
        assert(stored == ledger && listed == ledger && logins == users);
        assert(!std::filesystem::exists(root / kMigrationPendingFileName) && !group.Writes(member).Failed());
        assert(group.catalogs[member]->TableCount() == tables.size());
        for (const auto& table : tables) {
            const auto want = TableManifest(group.Path(first), table.name);
            const auto have = TableManifest(root, table.name);
            assert(have.store_id == want.store_id && have.schema == want.schema && have.chunk_schema == want.chunk_schema);
            assert(!have.schema.pending);
            const auto served = group.catalogs[member]->Require(table.name)->Info();
            const auto options = EncodeTableOptions(table.options);
            const auto stored_options = EncodeTableOptions(DecodeTableOptions(have.options));
            const auto served_options = EncodeTableOptions(served.options);
            assert(served.schema == want.schema && stored_options == options && served_options == options);
            assert(group.Position(member, table.name) == group.Position(first, table.name));
            const auto wanted = Slots(*group.catalogs[first], table.name);
            const auto slots = Slots(*group.catalogs[member], table.name);
            assert(slots.size() == wanted.size());
            for (const auto& slot : wanted) {
                const auto same = FindSlot(*group.catalogs[member], table.name, slot.name);
                Expect(Describe(group.names[member], table.name, same), Describe(group.names[member], table.name, slot));
                assert(same->filters == slot.filters);
            }
        }
    }
}

// Each migration is one entry, whatever its steps are, and every member ends with
// the same files. A repeat and a refused migration leave nothing.
void EveryStepReachesEveryMember() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    {
        const Server a(group.catalogs[0]);
        const Server b(group.catalogs[1]);
        const auto admin = a.Open("admin");
        const auto manager = b.Open("admin");
        const auto run = [&](const std::string& line) { return group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }); };
        const auto migrate = [&](const std::string& line) {
            const auto before = group[0].Status().last.index;
            const auto records = Recorded(group, 0U);
            Expect(run(line), kApplied);
            assert(group[0].Status().last.index == before + 1U);
            auto change = LastChange(group, 0U);
            assert(change.migration && change.migration->ledger_count == records);
            group.CatchUp(0U, 1U);
            ExpectSameState(group, {0U, 1U});
            assert(a.Run(*admin, "SHOW MIGRATIONS") == b.Run(*manager, "SHOW MIGRATIONS"));
            return change;
        };
        const auto nothing = [&](const std::string& line, std::string_view part) {
            const auto before = group[0].Status().last;
            const auto records = Recorded(group, 0U);
            ExpectPart(run(line), part);
            assert(group[0].Status().last == before && Recorded(group, 0U) == records);
            for (const auto& table : group.catalogs[0]->List())
                assert(group.catalogs[0]->Require(table.name)->TryAcquire().has_value());
        };
        // Every revision after these follows without a gap.
        for (const char* const table : {"t", "other", "words"})
            (void)Revision(run("SET BLOCK 0 0 IN " + std::string(table) + " n = 7"));
        const auto position = group.Position(0U, "t");

        const std::string world = "MIGRATE 'world' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; ALTER TABLE words DROP COLUMN w; "
            "ALTER TABLE t ADD COLUMN k u8 NULL; ALTER TABLE t SET checkpoint_updates = 77; CREATE SLOT 's' ON t; "
            "CREATE SLOT 'cols' ON t COLUMNS m; GRANT READ ON t TO reader; REVOKE READ ON words FROM reader";
        const auto change = migrate(world);
        assert(change.tables.size() == 2U && change.slots.size() == 2U && change.users);
        assert(b.users->Find("reader")->grants.contains("t") && !b.users->Find("reader")->grants.contains("words"));
        // The slots come first, and each schema version has its own revision.
        assert(FindSlot(*group.catalogs[1], "t", "cols")->position.revision == position + 1U);
        assert(FindSlot(*group.catalogs[1], "t", "s")->position.revision == position + 2U);
        assert(group.Position(1U, "t") == position + 4U);
        const auto info = group.catalogs[1]->Require("t")->Info();
        assert(info.schema.version == 3U && info.options.checkpoint_update_interval == 77U);
        (void)Revision(run("SET BLOCK 0 0 IN t m = 9"));

        nothing(world, "+skipped");
        nothing("MIGRATE 'world' ALTER TABLE t DROP COLUMN m", "MIGRATION_MISMATCH");
        ExpectPart(b.Run(*manager, world), "INVALID_ARGUMENT reason=not_leader leader_id=a");

        // A new table, its grant and a change of another one.
        const auto made = migrate("MIGRATE 'made' CREATE TABLE made (n u16) CHUNK 4 x 4; ALTER TABLE made ADD COLUMN x u8 NULL; "
            "ALTER TABLE other ADD COLUMN y u8 NULL; GRANT WRITE ON made TO reader");
        assert(made.tables.size() == 2U && HasBlockColumn(group.Path(1U), "made", "x"));
        (void)Revision(run("SET BLOCK 0 0 IN made n = 3"));

        // A slot that one migration replaces starts above the one before.
        const auto earlier = FindSlot(*group.catalogs[0], "t", "s")->position.revision;
        const auto again = migrate("MIGRATE 'again' DROP SLOT 's' ON t; CREATE SLOT 's' ON t NO BEFORE; "
            "CREATE SLOT 'short' ON t; DROP SLOT 'short' ON t");
        assert(again.slots.size() == 1U && again.slots.front().action == ChangeSlot::Action::kCreate);
        const auto replaced = FindSlot(*group.catalogs[1], "t", "s").value();
        assert(replaced.filters.no_before && replaced.position.revision > earlier && replaced.owner == "admin");

        // Conditions that hold already leave only the name.
        const auto idle = migrate("MIGRATE 'idle' ALTER TABLE t ADD COLUMN IF NOT EXISTS m u16 DEFAULT 4; "
            "CREATE SLOT IF NOT EXISTS 'cols' ON t COLUMNS m; GRANT READ ON t TO reader");
        assert(idle.tables.empty() && idle.slots.empty() && !idle.users);
        const auto single = migrate("MIGRATE 'single' DROP SLOT 'cols' ON t");
        assert(single.slots.size() == 1U && single.tables.empty());
        const auto rights = migrate("MIGRATE 'rights' REVOKE READ ON t FROM reader");
        assert(rights.users && rights.tables.empty());

        const auto dropped = migrate("MIGRATE 'gone' DROP TABLE made");
        assert(dropped.tables.size() == 1U && dropped.users && dropped.version_floor != 0U);
        assert(!group.catalogs[1]->Find("made") && !b.users->Find("reader")->grants.contains("made"));
        const auto never = migrate("MIGRATE 'never' DROP TABLE IF EXISTS made");
        assert(never.tables.empty() && never.migration->ledger_count == 7U);

        // One bad step refuses all of them before anything is decided.
        nothing("MIGRATE 'bad' ALTER TABLE t ADD COLUMN z u8 NULL; ALTER TABLE other DROP COLUMN nothing", "INVALID_ARGUMENT");
        nothing("MIGRATE 'bad' CREATE TABLE late (n u16) CHUNK 4 x 4; ALTER TABLE other DROP COLUMN nothing", "INVALID_ARGUMENT");
        nothing("MIGRATE 'bad' ALTER TABLE t ADD COLUMN z u8 NULL; GRANT READ ON t TO nobody", "does not exist");
        nothing("MIGRATE 'bad' DROP TABLE made", "NO_TABLE");
        nothing("MIGRATE 'bad' CREATE TABLE t (n u16) CHUNK 4 x 4", "already exists");
        assert(std::filesystem::is_empty(group.Path(0U) / ".chunkdb.staging"));
        migrate("MIGRATE 'bad' ALTER TABLE other ADD COLUMN z u8 NULL");
    }
    // C makes all of it at once, and every restart ends with the same.
    group.CatchUp(0U, 2U);
    ExpectSameState(group, {0U, 1U, 2U});
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        ExpectSameState(group, {0U, 1U, 2U});
        group.ExpectClean(i);
    }
}

// Without logins the grants of a dropped table still go, and a grant is refused.
void MembersWithoutLoginsMigrate() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    ExpectPart(group.Write(0U, 1U, s, "MIGRATE 'a' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; GRANT READ ON t TO reader"),
        "without users");
    Expect(group.Write(0U, 1U, s, "MIGRATE 'a' DROP TABLE words"), kApplied);
    Expect(group.Write(0U, 1U, s, "MIGRATE 'b' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), kApplied);
    group.CatchUp(0U, 1U);
    ExpectSameState(group, {0U, 1U});
    assert(ReadUsersFile(group.Path(1U)).value().users.at("reader").grants.empty());
}

// Only the tables that change wait for the group. One whose steps have nothing to
// do serves again before that.
void TablesWithoutAChangeServe() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session reader(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] {
        return s.Run("MIGRATE 'partly' ALTER TABLE t ADD COLUMN IF NOT EXISTS n u16; ALTER TABLE other ADD COLUMN m u16 DEFAULT 4");
    });
    group.AwaitPending(0U, 1U);
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    assert(!group.catalogs[0]->Require("other")->TryAcquire());
    group.Pump(0U, 1U, [&] {
        reply.wait();
        return true;
    });
    Expect(reply.get(), kApplied);
    const auto change = LastChange(group, 0U);
    assert(change.tables.size() == 1U && change.tables.front().name == "other");
}

// The leadership ends while a migration waits for its quorum. The next leader has
// all of it or nothing, and a repeat of the statement there tells which.
void ANewLeaderDecidesAMigration() {
    const std::string statement = "MIGRATE 'both' CREATE TABLE made (n u16) CHUNK 4 x 4; ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; "
        "CREATE SLOT 's' ON other; GRANT READ ON made TO reader";
    for (const bool kept : {false, true}) {
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        const Server a(group.catalogs[0]);
        const Server b(group.catalogs[1]);
        const auto admin = a.Open("admin");
        const auto made = [&](std::size_t member) {
            const bool applied = Recorded(group, member) != 0U;
            assert((group.catalogs[member]->Find("made") != nullptr) == applied);
            assert(HasBlockColumn(group.Path(member), "t", "m") == applied);
            assert(FindSlot(*group.catalogs[member], "other", "s").has_value() == applied);
            assert((member == 0U ? a : b).users->Find("reader")->grants.contains("made") == applied);
            return applied;
        };
        auto reply = std::async(std::launch::async, [&] { return a.Run(*admin, statement); });
        group.AwaitPending(0U, 1U);
        assert(group[0].SyncLog());
        if (kept) {
            // B stores the entry, and its receipt is lost with the leader.
            const auto request = group[0].Request(Id("b")).value();
            assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
        }
        group.Elect(1U, 2U);
        assert(made(1U) == kept);
        group.CatchUp(1U, 0U);
        ExpectPart(reply.get(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
        assert(made(0U) == kept);

        const auto next = b.Open("admin");
        const auto run = [&](const std::string& line) { return group.Pump(1U, 2U, [&] { return b.Run(*next, line); }); };
        Expect(run(statement), kept ? kSkipped : kApplied);
        Expect(run(statement), kSkipped);
        ExpectPart(run("MIGRATE 'both' DROP TABLE t"), "MIGRATION_MISMATCH");
        group.CatchUp(1U, 0U);
        group.CatchUp(1U, 2U);
        ExpectSameState(group, {0U, 1U, 2U});
        ExpectPart(a.Run(*admin, statement), "reason=stale_term");
    }
}

// A leader whose clock stands still does not know the next one. It says that a
// migration is recorded only after a quorum has answered it.
void AnOldLeaderAnswersNoRepeat() {
    const std::string statement = "MIGRATE 'once' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4";
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, statement), kApplied);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    Expect(group.Write(0U, 1U, s, statement), kSkipped);
    group.slow[0] = 1h;
    group.Elect(1U, 2U);
    assert(group[0].Status().role == "leader" && group.Writes(0U).ServingTerm() != 0U);
    auto reply = std::async(std::launch::async, [&] { return s.Run(statement); });
    while (group.Writes(0U).Confirming() == 0U) std::this_thread::yield();
    (void)group.Deliver(0U, 2U);
    ExpectPart(reply.get(), "INVALID_ARGUMENT reason=stale_term");
}

// The right of one step can go while the migration waits behind other changes.
void AWaitingMigrationLosesItsRight() {
    const std::string statement = "MIGRATE 'mine' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; ALTER TABLE other ADD COLUMN m u16 DEFAULT 4";
    Cluster group;
    group.Elect(0U, 1U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    const auto bot = a.Open("reader");
    const auto run = [&](const std::string& line) { return group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }); };
    for (const std::string taken : {"t", "other"}) {
        for (const char* const table : {"t", "other"}) Expect(run("GRANT ADMIN ON " + std::string(table) + " TO reader"), "+OK\r\n");
        auto change = std::async(std::launch::async, [&] { return a.Run(*admin, "REVOKE READ ON " + taken + " FROM reader"); });
        group.AwaitPending(0U, 1U);
        auto late = std::async(std::launch::async, [&] { return a.Run(*bot, statement); });
        ReplicationWritesTestAccess::AwaitStatements(group.Writes(0U), 2U);
        const auto last = group[0].Status().last;
        group.Pump(0U, 1U, [&] {
            change.wait();
            late.wait();
            return true;
        });
        Expect(change.get(), "+OK\r\n");
        const auto reply = late.get();
        if (reply.find("NO_TABLE") == std::string::npos) ExpectPart(reply, "PERMISSION_DENIED");
        assert(group[0].Status().last == last && Recorded(group, 0U) == 0U);
    }
    // The tables are open again.
    Expect(run(statement), kApplied);
}

// A check of stored values can take long. Writes of all other tables go on
// meanwhile, also of one that the same migration changes later.
void ACheckOfValuesHoldsUpNoOtherTable() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    const auto set = [&](const std::string& what) { return group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN " + what); };
    {
        HeldPoint held(*group.catalogs[0], MigrationTestHook::Point::kBeforeNarrowingScan, "t");
        auto reply = std::async(std::launch::async, [&] {
            return s.Run("MIGRATE 'small' ALTER TABLE t ADD CHECK small (n < 100); ALTER TABLE other ADD COLUMN m u16 DEFAULT 4");
        });
        held.Wait();
        (void)Revision(set("other n = 2"));
        (void)Revision(set("words n = 2"));
        assert(!group.catalogs[0]->Require("t")->TryAcquire() && group.catalogs[0]->Require("other")->TryAcquire());
        assert(reply.wait_for(0s) == std::future_status::timeout);
        held.Release();
        group.Pump(0U, 1U, [&] {
            reply.wait();
            return true;
        });
        Expect(reply.get(), kApplied);
    }
    ExpectPart(set("t n = 100"), "CHECK_FAILED");
    (void)Revision(set("t n = 99"));
    group.CatchUp(0U, 1U);
    ExpectSameState(group, {0U, 1U});

    // A stored value that does not fit refuses every step.
    const auto last = group[0].Status().last;
    const auto refused = [&](const std::string& line, std::string_view part) {
        ExpectPart(group.Write(0U, 1U, s, line), part);
        assert(group[0].Status().last == last && Recorded(group, 0U) == 1U);
        for (const auto& table : group.catalogs[0]->List()) {
            assert(group.catalogs[0]->Require(table.name)->TryAcquire().has_value());
            assert(!TableManifest(group.Path(0U), table.name).schema.pending);
        }
    };
    refused("MIGRATE 'tiny' ALTER TABLE t ADD CHECK tiny (n < 99); ALTER TABLE other ADD COLUMN x u8 NULL", "CHECK_FAILED");
    refused("MIGRATE 'narrow' ALTER TABLE other ALTER COLUMN n TYPE u1; ALTER TABLE t ADD COLUMN x u8 NULL", "cannot be narrowed to u1");
    refused("MIGRATE 'filled' ALTER TABLE words ALTER COLUMN w DROP NULL", "cannot drop NULL");
    (void)Revision(set("words w = 'x'"));
    for (const char* const line : {"MIGRATE 'narrow' ALTER TABLE other ALTER COLUMN n TYPE u2; ALTER TABLE t ADD COLUMN x u8 NULL",
             "MIGRATE 'filled' ALTER TABLE words ALTER COLUMN w DROP NULL"})
        Expect(group.Write(0U, 1U, s, line), kApplied);
    group.CatchUp(0U, 1U);
    ExpectSameState(group, {0U, 1U});
    ExpectPart(s.Run("GET BLOCK 0 0 FROM t"), "\r\n:99\r\n");
}

// An entry whose statement gave up reaches the table after the check of its
// values, while the migration waits for another table. The check sees it.
void AnAbandonedWriteIsCheckedToo() {
    Cluster group;
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    ExpectPart(writer.Run("SET BLOCK 0 0 IN t n = 500"), "OUTCOME_UNKNOWN");
    assert(group.Writes(0U).Pending() == 1U);
    std::optional<Table::Lease> lease;
    {
        auto acquired = group.catalogs[0]->Require("other")->Acquire();
        lease.emplace(std::move(acquired.value()));
    }
    auto reply = test::RunUntilWaiting(test::WaitPoint::kLeases, [&] {
        return s.Run("MIGRATE 'small' ALTER TABLE t ADD CHECK small (n < 100); ALTER TABLE other ADD COLUMN m u16 DEFAULT 4");
    });
    group.Commit(0U, 1U);
    const auto last = group[0].Status().last;
    assert(group.Writes(0U).Pending() == 0U && reply.wait_for(0s) == std::future_status::timeout);
    lease.reset();
    ExpectPart(reply.get(), "CHECK_FAILED");
    assert(group[0].Status().last == last && Recorded(group, 0U) == 0U);
    Expect(writer.Run("GET BLOCK 0 0 FROM t"), Row(500U));
}

// The leadership ends during such a check, and the check ends with it. The old
// leader follows the next one, also in the table that it checks, and the migration
// changes nothing.
void ALeadershipEndsDuringACheck() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    HeldPoint held(*group.catalogs[0], MigrationTestHook::Point::kBeforeNarrowingScan, "t");
    auto reply = std::async(std::launch::async, [&] {
        return s.Run("MIGRATE 'small' ALTER TABLE t ADD CHECK small (n < 100); ALTER TABLE other ADD COLUMN m u16 DEFAULT 4");
    });
    held.Wait();
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    // The check does not get as far as this value.
    (void)Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 500"));
    group.CatchUp(1U, 0U);
    assert(reply.wait_for(0s) == std::future_status::timeout);
    held.Release();
    ExpectPart(reply.get(), "INVALID_ARGUMENT reason=not_leader leader_id=b");
    Session member(group.catalogs[0]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(500U));
    ExpectSameState(group, {0U, 1U});
    Expect(group.Write(1U, 2U, next, "MIGRATE 'small' ALTER TABLE t ADD CHECK small (n < 1000)"), kApplied);
    group.CatchUp(1U, 0U);
    ExpectSameState(group, {0U, 1U});
}

// The applying thread, which ends the service of a term, waits for the table when an
// entry of a write that gave up is next. The check of an ALTER ends all the same.
void ACheckEndsWithoutTheApplyingThread() {
    Cluster group;
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    ExpectPart(writer.Run("SET BLOCK 0 0 IN t n = 7"), "OUTCOME_UNKNOWN");
    {
        HeldPoint held(*group.catalogs[0], MigrationTestHook::Point::kBeforeCatalogAdmission, "t");
        auto reply = std::async(std::launch::async, [&] { return s.Run("ALTER TABLE t ADD CHECK small (n < 100)"); });
        held.Wait();
        group.Elect(1U, 2U);
        while (group[0].Status().role == "leader") (void)group.Deliver(1U, 0U);
        // No step of the applying thread ran since then.
        assert(group.Writes(0U).ServingTerm() != 0U);
        held.Release();
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=not_leader leader_id=b");
    }
    group.CatchUp(1U, 0U);
    ExpectSameState(group, {0U, 1U});
    Session member(group.catalogs[0]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(1U));
}

// A replication watch gets each schema version, on every member at the same
// revision.
void WatchesGetEveryVersion() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
    group.CatchUp(0U, 1U);
    const auto position = group.Position(0U, "t");
    std::vector<std::unique_ptr<FeedSubscription>> watches;
    for (std::size_t i = 0U; i < 2U; ++i) {
        FeedOptions options;
        options.replication = true;
        watches.push_back(group.catalogs[i]->Require("t")->SubscribeFeed(options));
    }
    Expect(group.Write(0U, 1U, s, "MIGRATE 'three' ALTER TABLE t ADD COLUMN a u8 NULL; ALTER TABLE t ADD COLUMN b u8 NULL; "
        "CREATE SLOT 's' ON t; ALTER TABLE t DROP COLUMN a"), kApplied);
    const auto written = Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 6"));
    group.CatchUp(0U, 1U);
    for (const auto& watch : watches) {
        std::uint64_t version = 1U;
        for (;;) {
            const auto event = watch->Next(30s);
            assert(event);
            if (event->kind == FeedEntry::Kind::kProgress) continue;
            if (event->kind == FeedEntry::Kind::kReplication) {
                assert(event->position.revision == written);
                break;
            }
            // The slot has the first revision after the write.
            assert(event->kind == FeedEntry::Kind::kSchema && event->schema_version == version + 1U);
            assert(event->position.revision == position + version + 1U);
            ++version;
        }
        assert(version == 4U && written > position + 4U);
    }
}

// The marker of a migration stays the last one, so a start makes it again after
// writes and slot positions that followed it. They stay as they were. The files of
// the member do not say that the last positions are committed. It learns that from
// its leader, or applies them before it takes a consumer as leader itself.
void ARepeatKeepsWhatFollowed(bool durable, bool leads) {
    Cluster group(3U, 0U, {"CREATE SLOT 's' ON t"});
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
    Expect(group.Write(0U, 1U, s, "MIGRATE 'next' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; DROP SLOT 's' ON t; CREATE SLOT 's' ON t; "
        "CREATE SLOT 'late' ON other"), kApplied);
    const auto created = FindSlot(*group.catalogs[0], "t", "s")->position.revision;
    const auto written = Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t m = 9"));
    assert(written > created);
    {
        const auto table = group.catalogs[0]->Require("t");
        const auto lease = table->Acquire();
        auto& slots = FeedSlotTestAccess::Slots(lease->store());
        slots.Sync(written);
        slots.StageAck("s", {table->store_id(), written}, {}, group.Writes(0U).ServingTerm());
    }
    assert(group.Pump(0U, 1U, [&] { return group.Writes(0U).StageSlotProgress(false); }));
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    ExpectSameState(group, {0U, 1U, 2U});
    assert(FindSlot(*group.catalogs[1], "t", "s")->position.revision == written);
    if (durable) {
        // The tables have everything on disk, and the log does not know it.
        for (const char* const name : {"t", "other"}) {
            const auto lease = group.catalogs[1]->Require(name)->Acquire();
            FeedSlotTestAccess::Slots(lease->store()).MakeProgressDurable();
        }
    }
    group.Crash(1U);
    // Its chunks prove the write, and nothing proves the entry with the position. The
    // slot has what its file had, which the repeat of the migration must not lower.
    assert(group[1].Status().committed.index + 1U == group[1].Status().last.index);
    assert(FindSlot(*group.catalogs[1], "t", "s")->position.revision == (durable ? written : created));
    {
        Session member(group.catalogs[1]);
        ExpectPart(member.Run("GET BLOCK 0 0 FROM t"), ":5\r\n:9\r\n");
    }
    if (!leads) {
        group.CatchUp(0U, 1U);
        ExpectSameState(group, {0U, 1U, 2U});
    }
    // The revisions of the migration stay given.
    group.Elect(1U, 2U);
    assert(FindSlot(*group.catalogs[1], "t", "s")->position.revision == written);
    group.CatchUp(1U, 0U);
    group.CatchUp(1U, 2U);
    ExpectSameState(group, {0U, 1U, 2U});
    Session next(group.catalogs[1]);
    assert(Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 6")) > written);
    assert(Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN other n = 6")) > group.Position(0U, "other"));
}

// The entry says how many records come before its own. A member with another
// ledger stops before it changes a table, and goes on after a repair.
void AnotherLedgerStopsAMember() {
    for (const std::string statement : {"MIGRATE 'mine' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4", "MIGRATE 'mine' DROP TABLE t"}) {
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        const auto ledger = group.Path(1U) / kMigrationsFileName;
        const auto directory = ReadDataDirManifest(group.Path(1U)).value().data_dir_id;
        AtomicWrite(ledger, EncodeMigrationRecords(directory, {{"foreign", 1U, "", "DROP TABLE x"}}), true, true);
        Session s(group.catalogs[0]);
        Expect(group.Write(0U, 1U, s, statement), kApplied);
        DeliverCommitted(group, 0U, 1U);
        group.Drain(1U);
        assert(group.Writes(1U).Failed() && group.catalogs[1]->Find("t") && !HasBlockColumn(group.Path(1U), "t", "m"));
        assert(Recorded(group, 1U) == 1U);
        group.Kill(1U);
        std::filesystem::remove(ledger);
        group.Open(1U);
        group.CatchUp(0U, 1U);
        ExpectSameState(group, {0U, 1U});
    }
}

// Something breaks after the decision. A follower stops, and so does the leader,
// which cannot say that the migration is applied. Their starts finish it.
void AFailedMemberFinishesAtItsStart() {
    constexpr const char* kFail = "CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE";
    const std::string later = "MIGRATE 'later' ALTER TABLE other ADD COLUMN m u16 DEFAULT 4; DROP SLOT 's' ON other";
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "MIGRATE 'both' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; CREATE SLOT 's' ON other"), kApplied);
    DeliverCommitted(group, 0U, 1U);
    {
        Session member(group.catalogs[1]);
        const txn_test::ScopedEnv fail(kFail, "1");
        group.Drain(1U);
        // Nothing of the half that is there is served.
        ExpectPart(member.Run("GET BLOCK 0 0 FROM t"), "INTERNAL");
    }
    assert(group.Writes(1U).Failed() && Recorded(group, 1U) == 0U);
    group.Crash(1U);
    assert(HasBlockColumn(group.Path(1U), "t", "m") && FindSlot(*group.catalogs[1], "other", "s"));
    ExpectSameState(group, {0U, 1U});

    {
        const txn_test::ScopedEnv fail(kFail, "1");
        ExpectPart(group.Write(0U, 1U, s, later), "OUTCOME_UNKNOWN stage=replication_quorum reason=storage");
    }
    assert(group.Writes(0U).Failed());
    s.Close();
    group.Crash(0U);
    assert(Recorded(group, 0U) == 2U && !FindSlot(*group.catalogs[0], "other", "s"));
    group.Elect(1U, 2U);
    group.CatchUp(1U, 0U);
    ExpectSameState(group, {0U, 1U});
    Session next(group.catalogs[1]);
    Expect(group.Write(1U, 2U, next, later), kSkipped);
}

// The group has a change that its leader cannot make. The leader opens the table
// again as it was, and no write that waited for it may follow the change in the log:
// it would fit no member.
void NoWriteFollowsAFailedChange() {
    constexpr const char* kMarkerFails = "CHUNKDB_FAILPOINT_REPLICATION_CHANGE_MARKER_FAIL_ONCE";
    constexpr const char* kMoveFails = "CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE";
    struct Case {
        std::string statement;
        const char* failure;
    };
    const std::vector<Case> cases{
        {"MIGRATE 'both' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; ALTER TABLE other ADD COLUMN m u16 DEFAULT 4", kMarkerFails},
        {"ALTER TABLE t ADD COLUMN m u16 DEFAULT 4", kMarkerFails},
        {"DROP TABLE t", kMarkerFails},
        {"DROP TABLE t", kMoveFails},
    };
    for (const auto& item : cases) {
        const bool marked = item.failure == kMoveFails;
        const bool drops = item.statement.starts_with("DROP");
        Cluster group(3U, 0U, {"CREATE SLOT 's' ON t"});
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        Session s(group.catalogs[0]);
        Session first(group.catalogs[0]);
        Session second(group.catalogs[0]);
        const auto written = Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
        {
            const auto table = group.catalogs[0]->Require("t");
            const auto lease = table->Acquire();
            auto& slots = FeedSlotTestAccess::Slots(lease->store());
            slots.Sync(written);
            slots.StageAck("s", {table->store_id(), written}, {}, group.Writes(0U).ServingTerm());
        }
        std::atomic<bool> ended{false};
        std::atomic<bool> failed_before{false};
        std::promise<void> told;
        group.Writes(0U).SetTableChangeEndHookForTests([&, go = told.get_future().share()] {
            failed_before.store(group.Writes(0U).Failed());
            ended.store(true);
            go.wait();
        });
        DirectoryLogPosition last{};
        {
            const txn_test::ScopedEnv fail(item.failure, "1");
            auto reply = std::async(std::launch::async, [&] { return s.Run(item.statement); });
            group.AwaitPending(0U, 1U);
            last = group[0].Status().last;
            auto early = test::RunUntilWaiting(test::WaitPoint::kTableBusy, [&] { return first.Run("SET BLOCK 0 0 IN t n = 6"); });
            while (!ended.load()) {
                (void)group[0].SyncLog();
                (void)group.Deliver(0U, 1U);
                (void)group.Writes(0U).Step();
                std::this_thread::yield();
            }
            // Without its marker the member failed before the table opened again.
            // After that the table is open, and the log does not know yet how the
            // change ended.
            assert(failed_before.load() != marked);
            std::future<std::string> late;
            const auto write = [&] { return second.Run("SET BLOCK 40 0 IN t n = 6"); };
            if (marked) late = test::RunUntilWaiting(test::WaitPoint::kWritePause, write);
            else late = std::async(std::launch::async, write);
            assert(!group.Writes(0U).StageSlotProgress(false));
            assert(group[0].Status().last == last);
            told.set_value();
            ExpectPart(reply.get(), "OUTCOME_UNKNOWN");
            for (auto* const refused : {&early, &late}) ExpectPart(refused->get(), "ERR INVALID_ARGUMENT reason=");
        }
        assert(group.Writes(0U).Failed() && group[0].Status().last == last);
        for (auto* const session : {&s, &first, &second}) session->Close();

        // Another member leads, and all of them start again with the change.
        group.Elect(1U, 2U);
        group.Crash(0U);
        for (const std::size_t i : {std::size_t{0U}, std::size_t{2U}}) group.CatchUp(1U, i);
        {
            Session next(group.catalogs[1]);
            (void)Revision(group.Write(1U, 2U, next, std::string("SET BLOCK 0 0 IN ") + (drops ? "other" : "t") + " n = 7"));
        }
        group.CatchUp(1U, 0U);
        group.CatchUp(1U, 2U);
        for (std::size_t i = 0U; i < 3U; ++i) {
            group.Crash(i);
            ExpectSameState(group, {0U, 1U, 2U});
            assert((group.catalogs[i]->Find("t") == nullptr) == drops);
            if (!drops) assert(HasBlockColumn(group.Path(i), "t", "m"));
        }
    }
}

std::string After(DirectoryLogPosition entry, const std::string& statement, unsigned int within = 60000U) {
    return "AFTER POSITION '" + FormatReadPosition({kTestGroupId, entry}) + "' WITHIN " + std::to_string(within) + ' ' +
        statement;
}

// C waits for a reader before it can migrate its closed table. Statements that wait
// for a write behind the migration hold nothing that it needs, and then see both.
void AReadWaitsForAWriteBehindAMigration() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "MIGRATE 'm' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; CREATE SLOT 's' ON t"), kApplied);
    const auto migrated = group.Writes(0U).Reached();
    assert(migrated == group[0].Status().last);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t m = 9"));
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN words n = 2"));
    const auto written = group.Writes(0U).Reached();
    DeliverCommitted(group, 0U, 2U);

    const auto table = group.catalogs[2]->Require("t");
    auto lease = table->Acquire();
    assert(lease);
    auto applying = std::async(std::launch::async, [&] { group.Drain(2U); });
    while (table->TryAcquire()) std::this_thread::yield();
    Session first(group.catalogs[2]);
    Session second(group.catalogs[2]);
    auto changed = std::async(std::launch::async, [&] { return first.Run(After(written, "GET BLOCK 0 0 FROM t")); });
    auto other = std::async(std::launch::async, [&] { return second.Run(After(migrated, "SHOW SLOTS ON t")); });
    ReplicationWritesTestAccess::AwaitRead(group.Writes(2U));
    assert(changed.wait_for(0s) == std::future_status::timeout && other.wait_for(0s) == std::future_status::timeout);
    lease.reset();
    Expect(changed.get(), "*2\r\n:1\r\n:9\r\n");
    ExpectPart(other.get(), "$1\r\ns\r\n");
    applying.get();
    group.CatchUp(0U, 2U);
    ExpectSameState(group, {0U, 2U});
}

// The leader cannot begin a change that the group has. It never gets to a later
// position, so it says that at once. The others have the change.
// Its applied position stays before the change, whether the statement or the applying
// thread is done with the entry first.
void AFailedChangeEndsTheWaits(bool statement_first) {
    Cluster group;
    if (statement_first)
        group.Writes(0U).SetTableChangeBegunHookForTests([&] { (void)group.Writes(0U).AwaitTableChange(); });
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session reader(group.catalogs[0]);
    const auto last = group[0].Status().last;
    const DirectoryLogPosition change{last.term, last.index + 1U};
    const auto read = After(change, "GET BLOCK 0 0 FROM t");
    auto waiting = std::async(std::launch::async, [&] { return reader.Run(read); });
    ReplicationWritesTestAccess::AwaitRead(group.Writes(0U));
    {
        const txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_REPLICATION_CHANGE_MARKER_FAIL_ONCE", "1");
        ExpectPart(group.Write(0U, 1U, s, "MIGRATE 'm' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "OUTCOME_UNKNOWN");
    }
    assert(group.Writes(0U).Failed());
    assert(group.Writes(0U).Applied() == last.index);
    ExpectPart(waiting.get(), "INVALID_ARGUMENT reason=replication_fenced ");
    for (const auto& line : {read, std::string("AFTER LATEST WITHIN 60000 PING")})
        ExpectPart(reader.Run(line), "INVALID_ARGUMENT reason=replication_fenced ");
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    Expect(next.Run(After(change, "GET BLOCK 0 0 FROM t", 0U)), "*2\r\n:1\r\n:4\r\n");
}

// A migration of many tables goes through the log as long as its entry has at
// most 20 MiB. A larger one is refused before it is staged.
void TheLogTakesLargeMigrations() {
    constexpr std::size_t kTables = 22U;
    constexpr std::size_t kFits = 8U;
    // A manifest has the column twice, once in its history, and at most 1 MiB.
    constexpr std::size_t kDefaultBytes = 500'000U;
    std::vector<std::string> seeding;
    for (std::size_t i = 0U; i < kTables; ++i) seeding.push_back("CREATE TABLE big_" + std::to_string(i) + " (n u16) CHUNK 4 x 4");
    Cluster group(3U, 0U, seeding);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const auto migrate = [&](const std::string& name, std::size_t tables) {
        MigrationRequest request;
        const auto fill = [&](MigrationRequest& step, std::size_t i) {
            step.kind = MigrationRequest::Kind::kAlter;
            step.table = "big_" + std::to_string(i);
            step.alter = [](StoreManifest& manifest) {
                Column column;
                column.id = manifest.schema.next_column_id;
                column.name = "large";
                column.type.kind = ColumnKind::kBytes;
                column.type.size = static_cast<std::uint32_t>(kDefaultBytes);
                column.has_default = true;
                column.default_value.assign(kDefaultBytes, 7U);
                manifest.schema = AddColumn(manifest.schema, std::move(column));
            };
        };
        request.record.name = name;
        request.record.statement = "the steps of " + name;
        fill(request, 0U);
        for (std::size_t i = 1U; i < tables; ++i) fill(request.then.emplace_back(), i);
        return group.Pump(0U, 1U, [&] {
            bool applied = false;
            group.catalogs[0]->ChangeDirectory(CatalogChange::kMigration, group.Writes(0U).ServingTerm(),
                [&] { applied = group.catalogs[0]->Migrate(request, nullptr); });
            return applied;
        });
    };
    const auto last = group[0].Status().last;
    bool refused = false;
    try {
        (void)migrate("all", kTables);
    } catch (const TableArgumentError& error) {
        refused = error.reason() == "entry_too_large";
    }
    assert(refused && group[0].Status().last == last && Recorded(group, 0U) == 0U);
    for (std::size_t i = 0U; i < kTables; ++i) {
        const auto name = "big_" + std::to_string(i);
        assert(group.catalogs[0]->Require(name)->TryAcquire() && !HasBlockColumn(group.Path(0U), name, "large"));
    }
    assert(migrate("some", kFits));
    assert(group[0].ReadyEntry(group[0].Status().committed.index).payload.size() > kFits * 2U * kDefaultBytes);
    group.CatchUp(0U, 1U);
    group.Crash(1U);
    ExpectSameState(group, {0U, 1U});
}

// The ledger is part of a copy and of a backup. A member that took the copy knows
// the names as leader, and so does a restored server.
void CopiesAndBackupsHaveTheLedger() {
    const std::string first = "MIGRATE 'first' ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; CREATE SLOT 's' ON t; GRANT READ ON t TO reader";
    const std::string second = "MIGRATE 'second' CREATE TABLE made (n u16) CHUNK 4 x 4; ALTER TABLE other ADD COLUMN m u16 DEFAULT 4";
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    const auto run = [&](const std::string& line) { return group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }); };
    Expect(run(first), kApplied);
    Expect(run(second), kApplied);
    const auto ledger = ReadMigrationRecords(group.Path(0U));
    const auto root = std::filesystem::canonical(group.temp.path());
    {
        BackupOptions options;
        options.users = a.users.get();
        (void)group.catalogs[0]->BackupTo(root / "backup", options);
        RestoreBackup(root / "backup", root / "restored");
        ExpectVerified(root / "restored");
        CatalogConfig config;
        config.data_dir = root / "restored";
        Session restored(std::make_shared<TableCatalog>(config));
        const auto kept = restored.catalog->Migrations();
        assert(kept == ledger);
        Expect(restored.Run(second), kSkipped);
        ExpectPart(restored.Run("MIGRATE 'first' DROP TABLE t"), "MIGRATION_MISMATCH");
        Expect(restored.Run("MIGRATE 'third' DROP TABLE made"), kApplied);
    }

    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    assert(Recorded(group, 2U) == 0U);
    TakeDirectory(group, 0U);
    group.CatchUp(0U, 2U);
    ExpectSameState(group, {0U, 2U});
    group.Crash(2U);
    ExpectSameState(group, {0U, 2U});
    group.CatchUp(0U, 1U);
    group.Elect(2U, 1U);
    const Server c(group.catalogs[2]);
    const auto next = c.Open("admin");
    const auto lead = [&](const std::string& line) { return group.Pump(2U, 1U, [&] { return c.Run(*next, line); }); };
    Expect(lead(first), kSkipped);
    Expect(lead("MIGRATE 'third' ALTER TABLE made ADD COLUMN x u8 NULL; DROP SLOT 's' ON t"), kApplied);
    group.CatchUp(2U, 0U);
    ExpectSameState(group, {0U, 2U});
}

// Migrations of two tables while other statements write to one and copy between
// both. Nothing waits for good, and every member and redo ends with the same.
void MigrationsUnderWrites() {
    constexpr unsigned int kMigrations = 12U;
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session changes(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    Session copier(group.catalogs[0]);
    group.Pump(0U, 1U, [&] {
        const auto migrating = std::async(std::launch::async, [&] {
            for (unsigned int i = 0U; i < kMigrations; ++i) {
                const auto name = "c" + std::to_string(i);
                Expect(changes.Run("MIGRATE '" + name + "' ALTER TABLE t ADD COLUMN " + name + " u8 NULL; CREATE SLOT '" + name +
                    "' ON other; ALTER TABLE other ADD COLUMN " + name + " u8 NULL"), kApplied);
            }
        });
        const auto writing = std::async(std::launch::async, [&] {
            for (unsigned int i = 0U; i < 60U; ++i) {
                const auto reply = writer.Run("SET BLOCK 0 0 IN " + std::string(i % 2U == 0U ? "t" : "other") + " n = " + std::to_string(i));
                if (!reply.starts_with(':')) ExpectPart(reply, "CONFLICT");
            }
        });
        for (unsigned int i = 0U; i < 60U; ++i) {
            const auto reply = copier.Run("COPY BLOCKS 0 0 TO 3 0 FROM t INTO other AT 0 4");
            assert(reply.find("INTERNAL") == std::string::npos && reply.find("OUTCOME_UNKNOWN") == std::string::npos);
        }
        migrating.wait();
        writing.wait();
        return true;
    });
    for (auto* const session : {&changes, &writer, &copier}) session->Close();
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    ExpectSameState(group, {0U, 1U, 2U});
    assert(Recorded(group, 2U) == kMigrations);
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        ExpectSameState(group, {0U, 1U, 2U});
        group.ExpectClean(i);
    }
}

// One migration with every kind of part, and the DROP that stands alone.
struct Change {
    std::string statement;
    // Before the entry is staged, on the leader.
    const char* undecided;
    // In the order of one run.
    std::vector<const char*> points;
};

constexpr const char* kBeforeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE";
constexpr const char* kAfterMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE";
constexpr const char* kUsersBefore = "CHUNKDB_FAILPOINT_CRASH_USERS_BEFORE_RENAME_ONCE";
constexpr const char* kUsersAfter = "CHUNKDB_FAILPOINT_CRASH_USERS_AFTER_RENAME_ONCE";
constexpr const char* kLedgerBefore = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_LEDGER_BEFORE_REPLACE_ONCE";
constexpr const char* kLedgerAfter = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_LEDGER_AFTER_REPLACE_ONCE";
constexpr const char* kDropped = "CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_RENAME_ONCE";

std::vector<Change> Changes() {
    std::vector<Change> changes(2U);
    changes[0].statement = "MIGRATE 'all' CREATE TABLE made (n u16) CHUNK 4 x 4; ALTER TABLE t ADD COLUMN m u16 DEFAULT 4; "
        "ALTER TABLE words ADD COLUMN m u16 DEFAULT 4; DROP SLOT 'gone' ON t; CREATE SLOT 'gone' ON t COLUMNS m; "
        "CREATE SLOT 'late' ON words; GRANT READ ON t TO reader";
    changes[0].undecided = "CHUNKDB_FAILPOINT_CRASH_MIGRATION_UNIT_STEP_4_ONCE";
    // The new table, two manifests, two slot files, the users and the ledger.
    changes[0].points = {kBeforeMarker, kAfterMarker, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_1_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_2_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_AFTER_RENAME_ONCE", "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_3_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_4_ONCE", "CHUNKDB_FAILPOINT_CRASH_SLOT_RECORDS_BEFORE_REPLACE_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_SLOT_RECORDS_AFTER_REPLACE_ONCE", "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_5_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_6_ONCE", kUsersBefore, kUsersAfter,
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_7_ONCE", kLedgerBefore, kLedgerAfter,
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_BEFORE_PART_8_ONCE", "CHUNKDB_FAILPOINT_CRASH_REPLICATION_MIGRATION_AFTER_OPEN_ONCE"};
    changes[1].statement = "MIGRATE 'gone' DROP TABLE words";
    changes[1].undecided = nullptr;
    changes[1].points = {kBeforeMarker, kAfterMarker, kDropped, kUsersBefore, kUsersAfter, kLedgerBefore, kLedgerAfter};
    return changes;
}

const std::vector<std::string>& CrashSeed() {
    static const std::vector<std::string> seeding{"CREATE SLOT 's' ON t", "CREATE SLOT 'gone' ON t"};
    return seeding;
}

// Every part of the change is there, or none is.
void ExpectState(const std::shared_ptr<TableCatalog>& catalog, const Change& change, bool made) {
    const auto& root = catalog->data_dir();
    const auto ledger = catalog->Migrations();
    assert(ledger.size() == (made ? 1U : 0U));
    if (made) assert("MIGRATE '" + ledger.front().name + "' " + ledger.front().statement == change.statement);
    const auto grants = ReadUsersFile(root).value().users.at("reader").grants;
    Session s(catalog);
    ExpectPart(s.Run("GET BLOCK 0 0 FROM t"), "\r\n:7\r\n");
    if (change.undecided == nullptr) {
        assert(static_cast<bool>(catalog->Find("words")) != made && grants.contains("words") != made);
        assert(std::filesystem::exists(root / "tables" / "words") != made);
        return;
    }
    assert(static_cast<bool>(catalog->Find("made")) == made && grants.contains("t") == made);
    assert(HasBlockColumn(root, "t", "m") == made && HasBlockColumn(root, "words", "m") == made);
    assert(FindSlot(*catalog, "words", "late").has_value() == made);
    // The slot of the seed has the write before the migration, and the new one of
    // the name follows it.
    const auto kept = FindSlot(*catalog, "t", "s").value();
    const auto replaced = FindSlot(*catalog, "t", "gone").value();
    assert(!kept.lost && !replaced.lost && replaced.filters.column_ids.has_value() == made);
    assert((replaced.position.revision > kept.position.revision) == made);
}

CatalogConfig SingleConfig(const std::filesystem::path& root) {
    CatalogConfig config;
    config.data_dir = root;
    config.replication = std::make_shared<const ReplicationOptions>();
    return config;
}

// A group of one voter decides alone, so its own threads finish a statement.
void Serve(const TableCatalog& catalog) {
    const auto& group = *catalog.replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
}

// Runs the statement on the leader after a write that nothing made durable.
int LeaderChild(const std::filesystem::path& root, const char* statement, const char* point) {
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    const Server server(catalog);
    Serve(*catalog);
    const auto admin = server.Open("admin");
    (void)Revision(server.Run(*admin, "SET BLOCK 0 0 IN t n = 7"));
    const txn_test::ScopedEnv failpoint(point, "1");
    (void)server.Run(*admin, statement);
    return 3;
}

// The same on B, which follows. The parent finds its directory in `out`.
int FollowerChild(const std::filesystem::path& out, const char* statement, const char* point) {
    Cluster group(3U, 0U, CrashSeed());
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    const Server a(group.catalogs[0]);
    const Server b(group.catalogs[1]);
    const auto admin = a.Open("admin");
    (void)Revision(group.Pump(0U, 1U, [&] { return a.Run(*admin, "SET BLOCK 0 0 IN t n = 7"); }));
    Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, statement); }), kApplied);
    DeliverCommitted(group, 0U, 1U);
    std::ofstream(out) << group.Path(1U).string();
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

void LeaderCrashBoundaries(const std::string& executable) {
    Cluster group(1U, 0U, CrashSeed());
    group.catalogs[0].reset();
    const auto root = group.temp.path() / "crashed";
    for (const auto& change : Changes()) {
        auto points = change.points;
        if (change.undecided != nullptr) points.push_back(change.undecided);
        for (const char* const point : points) {
            const bool decided = point != change.undecided;
            std::filesystem::remove_all(root);
            CopyDirectory(group.Path(0U), root);
            ExpectCrash(executable, {"--leader-child", root.string(), change.statement, point});
            ExpectVerified(root);
            {
                const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
                if (decided && point != kBeforeMarker) ExpectState(catalog, change, true);
                // The only voter keeps the entry in its next term if it has it.
                const Server server(catalog);
                Serve(*catalog);
                ExpectState(catalog, change, decided);
                // The client did not get an answer, and a repeat gives it one.
                const auto admin = server.Open("admin");
                Expect(server.Run(*admin, change.statement), decided ? kSkipped : kApplied);
                ExpectState(catalog, change, true);
                assert(server.users->Snapshot() == ReadUsersFile(root).value());
            }
            ExpectVerified(root);
        }
    }
}

void FollowerCrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-migrations"};
    const auto out = temp.path() / "directory";
    for (const auto& change : Changes()) {
        for (const char* const point : change.points) {
            ExpectCrash(executable, {"--follower-child", out.string(), change.statement, point});
            std::string directory;
            std::getline(std::ifstream(out), directory);
            const std::filesystem::path root(directory);
            ExpectVerified(root);
            // Each later point stops one start, and the next one goes on.
            if (point == kAfterMarker) {
                const auto at = std::ranges::find(change.points, point);
                for (auto later = std::next(at); later != change.points.end(); ++later) {
                    ExpectCrash(executable, {"--open-child", directory, *later});
                    ExpectVerified(root);
                }
            }
            for (unsigned int i = 0U; i < 2U; ++i) {
                ExpectState(std::make_shared<TableCatalog>(SingleConfig(root)), change, point != kBeforeMarker);
                ExpectVerified(root);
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
        return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--follower-crash") {
        FollowerCrashBoundaries(argv[0]);
        return 0;
    }
    EveryStepReachesEveryMember();
    MembersWithoutLoginsMigrate();
    TablesWithoutAChangeServe();
    ANewLeaderDecidesAMigration();
    AnOldLeaderAnswersNoRepeat();
    AWaitingMigrationLosesItsRight();
    ACheckOfValuesHoldsUpNoOtherTable();
    AnAbandonedWriteIsCheckedToo();
    ALeadershipEndsDuringACheck();
    ACheckEndsWithoutTheApplyingThread();
    WatchesGetEveryVersion();
    for (const bool durable : {false, true})
        for (const bool leads : {false, true}) ARepeatKeepsWhatFollowed(durable, leads);
    AnotherLedgerStopsAMember();
    AFailedMemberFinishesAtItsStart();
    NoWriteFollowsAFailedChange();
    AReadWaitsForAWriteBehindAMigration();
    for (const bool statement_first : {false, true}) AFailedChangeEndsTheWaits(statement_first);
    TheLogTakesLargeMigrations();
    CopiesAndBackupsHaveTheLedger();
    MigrationsUnderWrites();
    return 0;
}
