// ALTER TABLE ... RENAME TO and SWAP TABLES in a replication group with
// synchronous writes (docs/design/SYNCHRONOUS_WRITES.md, Renames and swaps): one
// entry with the moves, the version floor and the grants, tables that every
// later step finds by their epoch, and restarts at every step.
//
// The group of replication_cluster.hpp runs step by step.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <ios>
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
#include "backup_metadata_test_access.hpp"
#include "catalog_feed.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunkdb/migration_health.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_members.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "table_swap_guard.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "verify.hpp"
#include "wait_test_utils.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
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
using Bytes = std::vector<std::uint8_t>;

constexpr const char* kBeforeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE";
constexpr const char* kAfterMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE";
constexpr const char* kRenameSynced = "CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_SYNC_ONCE";
[[maybe_unused]] constexpr const char* kSwapSynced = "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_SYNC_ONCE";
constexpr const char* kNoExchange = "CHUNKDB_FAILPOINT_SWAP_TABLES_EXCHANGE_UNSUPPORTED_ONCE";

Bytes UsersFile(const std::filesystem::path& root) { return LoadFile(root / kUsersFileName); }

StoreManifest TableManifest(const std::filesystem::path& root, const std::string& table) {
    return ReadStoreManifest(root / "tables" / table).value();
}

StoreId EpochOf(const Cluster& group, std::size_t member, const std::string& table) {
    return group.catalogs[member]->Require(table)->store_id();
}

// The version that a client sees for chunk 0 0.
std::uint64_t ChunkVersion(const Cluster& group, std::size_t member, const std::string& table) {
    const auto lease = group.catalogs[member]->Require(table)->Acquire();
    return lease->store().GetChunkVersion(0, 0);
}

ChangeEntry LastChange(const Cluster& group, std::size_t member) {
    return DecodeChangeEntry(group[member].ReadyEntry(group[member].Status().committed.index).payload);
}

// The digest that an election record of this member would have now.
crypto::Sha256Digest NamedUsers(const Cluster& group, std::size_t leader) {
    const auto cut = group[leader].CutAt(group[leader].Status().committed).value();
    return DecodeMembersEntry(cut.entry).users;
}

// The committed entries of the leader reach the member, which applies none.
void DeliverCommitted(const Cluster& group, std::size_t from, std::size_t to) {
    while (group[to].Status().committed != group[from].Status().committed) (void)group.Deliver(from, to);
}

void ExpectVerified(const std::filesystem::path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
}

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
        const auto first = Run(*session, "HELLO 3 USER " + user + " $1", {login.first});
        if (!first.starts_with("+SCRAM ")) Expect(first, "a challenge");
        const auto last = scram::FinishClientLogin(login, "secret", first.substr(7U, first.size() - 9U));
        const auto reply = Run(*session, "AUTH $1", {last.message});
        if (!reply.starts_with('%')) Expect(reply, "a login");
        return session;
    }
};

// Every one of these members has the same tables under the same names, with
// one floor and one version for each, and the same users.
void ExpectSameNames(const Cluster& group, const std::vector<std::size_t>& members) {
    const auto want = members.front();
    const auto tables = group.catalogs[want]->List();
    for (const auto member : members) {
        assert(UsersFile(group.Path(member)) == UsersFile(group.Path(want)));
        assert(group.catalogs[member]->TableCount() == tables.size());
        for (const auto& table : tables) {
            assert(EpochOf(group, member, table.name) == EpochOf(group, want, table.name));
            assert(ChunkVersion(group, member, table.name) == ChunkVersion(group, want, table.name));
            assert(group.Position(member, table.name) == group.Position(want, table.name));
            assert(TableManifest(group.Path(member), table.name).name_floor ==
                TableManifest(group.Path(want), table.name).name_floor);
        }
    }
}

// A rename is one entry with its grants, and a swap leaves them with the
// names. What cannot happen leaves no entry and every table open.
void NamesAndGrantsReachEveryMember() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    {
        const Server a(group.catalogs[0]);
        const Server b(group.catalogs[1]);
        const auto admin = a.Open("admin");
        const auto here = a.Open("reader");
        const auto there = b.Open("reader");
        const auto run = [&](const std::string& line) { return group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }); };
        const auto change = [&](const std::string& line) {
            const auto before = group[0].Status().last.index;
            Expect(run(line), "+OK\r\n");
            assert(group[0].Status().last.index == before + 1U);
            assert(NamedUsers(group, 0U) == crypto::Sha256Of(UsersFile(group.Path(0U))));
            group.CatchUp(0U, 1U);
            ExpectSameNames(group, {0U, 1U});
        };
        const auto refused = [&](const std::string& line, const std::string& part) {
            const auto before = group[0].Status().last;
            ExpectPart(run(line), part);
            assert(group[0].Status().last == before && group.Writes(0U).Pending() == 0U);
        };

        const auto first = Revision(run("SET BLOCK 0 0 IN words n = 7"));
        (void)Revision(run("SET BLOCK 0 0 IN other n = 8"));
        change("GRANT WRITE ON moved TO reader");
        change("GRANT READ ON wor* TO reader");
        const auto epoch = EpochOf(group, 0U, "words");
        change("ALTER TABLE words RENAME TO moved");
        {
            const auto entry = LastChange(group, 1U);
            assert(entry.tables.empty() && entry.names.size() == 1U && entry.version_floor != 0U);
            assert(entry.names[0].epoch == epoch && entry.names[0].old_name == "words" && entry.names[0].new_name == "moved");
            assert(entry.users && entry.users->users.size() == 1U && entry.users->users.front().name == "reader");
            for (std::size_t i = 0U; i < 2U; ++i)
                assert(TableManifest(group.Path(i), "moved").name_floor == entry.version_floor);
        }
        for (const auto* const server : {&a, &b}) {
            assert(!server->catalog->Find("words") && server->catalog->Require("moved")->store_id() == epoch);
            // The higher right of the two names stays, and so does the prefix.
            const auto reader = server->users->Find("reader").value();
            assert(reader.grants.size() == 1U && reader.grants.at("moved") == Right::kWrite);
            assert(reader.prefix_grants.contains("wor"));
        }
        for (const auto& [server, session] : {std::pair(&a, here.get()), std::pair(&b, there.get())}) {
            ExpectPart(server->Run(*session, "GET BLOCK 0 0 FROM moved"), ":7\r\n");
            ExpectPart(server->Run(*session, "GET BLOCK 0 0 FROM words"), "NO_TABLE");
        }

        refused("ALTER TABLE moved RENAME TO other", "TABLE_EXISTS");
        refused("ALTER TABLE moved RENAME TO moved", "already has the name");
        refused("ALTER TABLE words RENAME TO again", "NO_TABLE");
        refused("SWAP TABLES t, words", "NO_TABLE");
        refused("SWAP TABLES t, t", "two different tables");
        std::filesystem::create_directory(group.Path(0U) / "tables" / "taken");
        refused("ALTER TABLE moved RENAME TO taken", "TABLE_EXISTS");
        std::filesystem::remove(group.Path(0U) / "tables" / "taken");
        const auto manager = b.Open("admin");
        for (const char* const line : {"ALTER TABLE moved RENAME TO words", "SWAP TABLES t, other"})
            ExpectPart(b.Run(*manager, line), "reason=not_leader leader_id=a");
        // Every table that a refusal closed takes writes again.
        (void)Revision(run("SET BLOCK 0 0 IN moved n = 9"));

        const auto users = UsersFile(group.Path(0U));
        const auto old = ChunkVersion(group, 0U, "other");
        change("SWAP TABLES moved, other");
        {
            const auto entry = LastChange(group, 1U);
            assert(entry.names.size() == 2U && !entry.users && entry.version_floor != 0U);
            for (const char* const table : {"moved", "other"})
                assert(TableManifest(group.Path(1U), table).name_floor == entry.version_floor);
        }
        assert(UsersFile(group.Path(0U)) == users && EpochOf(group, 1U, "other") == epoch);
        Expect(a.Run(*here, "GET BLOCK 0 0 FROM moved"), Row(8U));
        Expect(b.Run(*there, "GET BLOCK 0 0 FROM moved"), Row(8U));
        // A version from before a move matches no chunk of either name.
        ExpectPart(run("SET BLOCK 0 0 IN moved n = 1 IF VERSION " + std::to_string(old)), "VERSION_MISMATCH");
        const auto floor = ChunkVersion(group, 0U, "moved");
        assert(floor > old && Revision(run("SET BLOCK 0 0 IN moved n = 1 IF VERSION " + std::to_string(floor))) > floor);

        // A new table of a free name inherits no grant and no version.
        change("CREATE TABLE words (n u16) CHUNK 4 x 4");
        assert(Revision(run("SET BLOCK 0 0 IN words n = 1")) > first);
        change("REVOKE READ ON wor* FROM reader");
        ExpectPart(a.Run(*here, "GET BLOCK 0 0 FROM words"), "NO_TABLE");
    }

    // C makes all of it at once, and every restart ends with the same names.
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        ExpectSameNames(group, {0U, 1U, 2U});
        group.ExpectClean(i);
    }
}

// Without logins a member has no registry. The file follows the log all the
// same. Catalog watches of a member that did not decide the change see it.
void MembersWithoutLoginsMoveTheGrants() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session watcher(group.catalogs[1]);
    ExpectPart(watcher.Run("WATCH CATALOG"), "epoch");
    const auto& watch = watcher.state.catalog_watch;
    assert(watch->Next() && !watch->Next());
    for (const std::string line : {"ALTER TABLE words RENAME TO moved", "SWAP TABLES moved, other"}) {
        Expect(group.Write(0U, 1U, s, line), "+OK\r\n");
        group.CatchUp(0U, 1U);
        const auto seen = watch->Next();
        assert(seen && seen->bytes->find("moved") != std::string::npos);
        assert(seen->bytes->find(line.starts_with("ALTER") ? "words" : "other") != std::string::npos);
    }
    ExpectSameNames(group, {0U, 1U});
    const auto reader = ReadUsersFile(group.Path(1U)).value().users.at("reader");
    assert(reader.grants.size() == 1U && reader.grants.contains("moved"));
    watcher.Close();
    s.Close();
    group.Crash(1U);
    group.ExpectClean(1U);
}

std::shared_ptr<const FeedEntry> NextEvent(FeedSubscription& watch) {
    auto event = watch.Next(30s);
    while (event && event->kind == FeedEntry::Kind::kProgress) event = watch.Next(30s);
    return event;
}

// Neither statement takes a revision, and the table is another object after
// it. The last revision can belong to a change that no chunk holds, so losing
// it would give it twice.
void ATableKeepsItsPosition() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    const auto run = [&](const std::string& line) {
        const auto reply = group.Write(0U, 1U, s, line);
        if (reply.starts_with('-')) Expect(reply, "a success");
        group.CatchUp(0U, 1U);
    };
    run("SET BLOCK 0 0 IN t n = 5");
    run("ALTER TABLE t SET checkpoint_updates = 77");
    run("SET BLOCK 40 0 IN other n = 5");
    run("DELETE BLOCK 40 0 FROM other");
    run("COMPACT TOMBSTONES other BEFORE 18446744073709551615");
    const auto first = group.Position(0U, "t");
    const auto second = group.Position(0U, "other");

    // The watch of the old name ends on every member.
    std::vector<std::unique_ptr<FeedSubscription>> watches;
    for (std::size_t i = 0U; i < 2U; ++i) watches.push_back(group.catalogs[i]->Require("t")->SubscribeFeed());
    run("ALTER TABLE t RENAME TO moved");
    for (const auto& watch : watches) {
        const auto ended = NextEvent(*watch);
        assert(ended && ended->kind == FeedEntry::Kind::kEnd && ended->protocol_frame);
        ExpectPart(*ended->protocol_frame, "renamed");
    }
    watches.clear();
    for (std::size_t i = 0U; i < 2U; ++i) assert(group.Position(i, "moved") == first);
    {
        // One of the new name goes on in the same epoch.
        FeedOptions after;
        after.after = FeedPosition{EpochOf(group, 1U, "moved"), first};
        const auto next = group.catalogs[1]->Require("moved")->SubscribeFeed(after);
        const auto written = Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN moved n = 6"));
        group.CatchUp(0U, 1U);
        const auto event = NextEvent(*next);
        assert(event && event->kind == FeedEntry::Kind::kChange && event->position.revision == written && written > first);
    }

    run("ALTER TABLE moved SET checkpoint_updates = 78");
    const auto third = group.Position(0U, "moved");
    run("SWAP TABLES moved, other");
    for (std::size_t i = 0U; i < 2U; ++i)
        assert(group.Position(i, "other") == third && group.Position(i, "moved") == second);
    s.Close();
    group.Crash(1U);
    assert(group.Position(1U, "other") == third && group.Position(1U, "moved") == second);
    group.CatchUp(0U, 2U);
    group.Elect(1U, 2U);
    Session leader(group.catalogs[1]);
    assert(Revision(group.Write(1U, 2U, leader, "SET BLOCK 0 0 IN other n = 7")) > third);
    assert(Revision(group.Write(1U, 2U, leader, "SET BLOCK 0 0 IN moved n = 7")) > second);
}

// B stands still while the leader writes under names that go to other tables.
// Every entry reaches the table that it was staged for, and so does the redo
// of a restart. Results of request IDs keep the names of their commits.
void EntriesUnderOldNamesFindTheirTables() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    const auto change = [&](const std::string& line) { Expect(group.Write(0U, 1U, s, line), "+OK\r\n"); };
    const auto write = [&](const std::string& table, unsigned int value) {
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN " + table + " n = " + std::to_string(value)));
    };
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 4 0 IN t n = 20 ID $1", {"kept"}));
    write("t", 10U);
    write("other", 30U);
    change("ALTER TABLE t RENAME TO moved");
    write("moved", 11U);
    change("CREATE TABLE t (n u16) CHUNK 4 x 4");
    write("t", 40U);
    change("SWAP TABLES moved, other");
    write("moved", 31U);
    write("other", 12U);
    change("ALTER TABLE t RENAME TO last");
    change("ALTER TABLE moved RENAME TO t");
    write("t", 32U);
    s.Close();

    const auto expect = [&](std::size_t member) {
        Session session(group.catalogs[member]);
        Expect(session.Run("GET BLOCK 0 0 FROM other"), Row(12U));
        Expect(session.Run("GET BLOCK 4 0 FROM other"), Row(20U));
        Expect(session.Run("GET BLOCK 0 0 FROM t"), Row(32U));
        Expect(session.Run("GET BLOCK 0 0 FROM last"), Row(40U));
        ExpectPart(session.Run("GET BLOCK 0 0 FROM moved"), "NO_TABLE");
        assert(session.Run("SHOW COMMIT $1", {"kept"}).starts_with('%'));
    };
    // B gets all of it before it applies the first entry.
    DeliverCommitted(group, 0U, 1U);
    group.Drain(1U);
    expect(1U);
    group.Writes(1U).MakeAppliedDurable();
    assert(group[1].Status().applied_durable == group[1].Status().committed.index);
    group.CatchUp(0U, 2U);
    ExpectSameNames(group, {0U, 1U, 2U});
    // The applied positions of A and C still lie before all of it.
    for (const std::size_t i : {0U, 2U}) {
        group.Crash(i);
        expect(i);
        group.ExpectClean(i);
    }
    ExpectSameNames(group, {0U, 1U, 2U});
}

std::filesystem::path WalOf(const Cluster& group, std::size_t member, const std::string& table) {
    for (const auto& file : std::filesystem::recursive_directory_iterator(group.Path(member) / "tables" / table))
        if (file.path().extension() == ".wal" && file.path().string().find("feed") == std::string::npos) return file.path();
    assert(false);
    return {};
}

// A power loss keeps a later unsynced frame and not the one before it. The
// entries of the frames name a table that has another name in the directory by
// then, and in the second round another table has that name.
void ATornWalIsRepairedUnderEitherName() {
    for (const bool made : {false, true}) {
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        Session s(group.catalogs[0]);
        const auto write = [&](const std::string& table, unsigned int value) {
            (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN " + table + " n = " + std::to_string(value)));
        };
        const auto change = [&](const std::string& line) { Expect(group.Write(0U, 1U, s, line), "+OK\r\n"); };
        write("t", 69U);
        write("other", 5U);
        group.CatchUp(0U, 1U);
        group.Writes(1U).MakeAppliedDurable();
        if (made) {
            // Nothing after this is durable for the applied position, but the
            // marker of the swap covers the first of the writes.
            write("t", 70U);
            change("SWAP TABLES t, other");
            group.CatchUp(0U, 1U);
        }
        const std::string table = made ? "other" : "t";
        write(table, 71U);
        group.CatchUp(0U, 1U);
        const auto wal = WalOf(group, 1U, table);
        const auto kept = std::filesystem::file_size(wal);
        write(table, 72U);
        group.CatchUp(0U, 1U);
        const auto first = std::filesystem::file_size(wal);
        write(table, 73U);
        group.CatchUp(0U, 1U);
        assert(first > kept && std::filesystem::file_size(wal) > first);
        if (!made) {
            // B has these in its log only. Its directory keeps the old name.
            change("ALTER TABLE t RENAME TO moved");
            write("moved", 74U);
            change("ALTER TABLE other RENAME TO t");
            write("t", 6U);
            DeliverCommitted(group, 0U, 1U);
        }
        group.Kill(1U);
        {
            std::fstream file(wal, std::ios::binary | std::ios::in | std::ios::out);
            file.seekp(static_cast<std::streamoff>(kept));
            const std::string hole(static_cast<std::size_t>(first - kept), '\0');
            file.write(hole.data(), static_cast<std::streamsize>(hole.size()));
            assert(file.good());
        }
        group.Open(1U);
        group.CatchUp(0U, 1U);
        Session member(group.catalogs[1]);
        Expect(member.Run("GET BLOCK 0 0 FROM " + std::string(made ? "other" : "moved")), Row(made ? 73U : 74U));
        Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(made ? 5U : 6U));
        ExpectSameNames(group, {0U, 1U});
        member.Close();
        s.Close();
        group.ExpectClean(1U);
    }
}

// The leadership ends while the statement waits for its quorum. The entry is
// lost with the old leader, or the next one keeps it. The statement cannot
// know, and its tables are open again.
void ANewLeaderDecidesAMove() {
    for (const std::string statement : {"ALTER TABLE words RENAME TO moved", "SWAP TABLES t, words"}) {
        for (const bool kept : {false, true}) {
            Cluster group;
            group.Elect(0U, 1U);
            group.CatchUp(0U, 1U);
            const Server a(group.catalogs[0]);
            const Server b(group.catalogs[1]);
            const auto admin = a.Open("admin");
            const auto epoch = EpochOf(group, 0U, "words");
            const std::string name = statement.starts_with("SWAP") ? "t" : "moved";
            const auto made = [&](std::size_t member) {
                const auto table = group.catalogs[member]->Find(name);
                return table && table->store_id() == epoch;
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
            assert(made(1U) == kept && !made(0U));
            assert(NamedUsers(group, 1U) == crypto::Sha256Of(UsersFile(group.Path(1U))));
            group.CatchUp(1U, 0U);
            ExpectPart(reply.get(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
            assert(made(0U) == kept);
            ExpectSameNames(group, {0U, 1U});

            // The next change goes on from there.
            const auto next = b.Open("admin");
            const std::string back = !kept ? statement
                : statement.starts_with("SWAP") ? statement : "ALTER TABLE moved RENAME TO words";
            Expect(group.Pump(1U, 2U, [&] { return b.Run(*next, back); }), "+OK\r\n");
            group.CatchUp(1U, 0U);
            assert(made(0U) != kept && made(1U) != kept);
            ExpectSameNames(group, {0U, 1U});
            ExpectPart(a.Run(*admin, "SWAP TABLES t, other"), "reason=stale_term");
        }
    }
}

// The right to a name can go while the statement waits behind other changes.
void AWaitingMoveLosesItsRight() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    const auto bot = a.Open("reader");
    const auto run = [&](const std::string& line) {
        Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }), "+OK\r\n");
    };
    for (const std::string statement : {"ALTER TABLE t RENAME TO moved", "SWAP TABLES other, t"}) {
        for (const std::string taken : {statement.starts_with("SWAP") ? "other" : "moved", "t"}) {
            for (const char* const name : {"t", "other", "moved"}) run("GRANT ADMIN ON " + std::string(name) + " TO reader");
            auto change = std::async(std::launch::async,
                [&] { return a.Run(*admin, "REVOKE READ ON " + taken + " FROM reader"); });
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
            assert(group[0].Status().last == last && group.catalogs[0]->Find("t") && !group.catalogs[0]->Find("moved"));
        }
    }
    // The tables are open again.
    Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, "SWAP TABLES other, t"); }), "+OK\r\n");
}

// A transaction that read or wrote the table before the move cannot commit,
// as on a standalone server.
void ATransactionEndsWithItsTable() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    Session reader(group.catalogs[1]);
    Expect(writer.Run("BEGIN"), "+OK\r\n");
    Expect(writer.Run("SET BLOCK 0 0 IN t n = 9"), "_\r\n");
    Expect(reader.Run("BEGIN READ ONLY"), "+OK\r\n");
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t RENAME TO moved"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    const auto last = group[0].Status().last;
    ExpectPart(group.Write(0U, 1U, writer, "COMMIT"), "CONFLICT reason=table_changed");
    ExpectPart(reader.Run("GET BLOCK 0 0 FROM t"), "CONFLICT reason=table_changed");
    assert(group[0].Status().last == last);
    Expect(s.Run("GET BLOCK 0 0 FROM moved"), Row(1U));
}

// A rename keeps the position of a slot, and a swap marks the slots of both
// tables.
void SlotsFollowTheirTable() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 2"));
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = 77"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    const auto created = group.catalogs[1]->Require("t")->ListFeedSlots(true).front().position;
    assert(created.revision == group.Position(1U, "t"));
    const auto slot = [&](const std::string& table) {
        const auto slots = group.catalogs[1]->Require(table)->ListFeedSlots(true);
        assert(slots.size() == 1U && slots.front().name == "s" && !slots.front().lost);
        return slots.front();
    };
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t RENAME TO moved"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    assert(slot("moved").position == created && !slot("moved").resync);
    Expect(group.Write(0U, 1U, s, "SWAP TABLES moved, other"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    assert(slot("other").position.epoch == created.epoch && slot("other").resync);
    assert(group.catalogs[1]->Require("moved")->ListFeedSlots(true).empty());
}

// A member without an atomic exchange cannot refuse what the group decided. It
// moves the tables in three steps under a guard.
void AMemberSwapsWithoutAnExchange() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 8"));
    group.CatchUp(0U, 1U);
    {
        const txn_test::ScopedEnv missing(kNoExchange, "1");
        Expect(group.Write(0U, 1U, s, "SWAP TABLES t, other"), "+OK\r\n");
    }
    {
        const txn_test::ScopedEnv missing(kNoExchange, "1");
        group.CatchUp(0U, 1U);
    }
    group.CatchUp(0U, 2U);
    ExpectSameNames(group, {0U, 1U, 2U});
    s.Close();
    for (std::size_t i = 0U; i < 3U; ++i) {
        assert(!TableSwapPending(group.Path(i)));
        group.Crash(i);
        Session member(group.catalogs[i]);
        Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(8U));
        Expect(member.Run("GET BLOCK 0 0 FROM other"), Row(1U));
        member.Close();
        group.ExpectClean(i);
    }
}

// Something on the disk of one member stands in the way. That member stops
// before its marker, and the start after a repair makes the move.
void AMemberThatCannotMoveStops() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t RENAME TO moved"), "+OK\r\n");
    const auto obstacle = group.Path(1U) / "tables" / "moved";
    std::filesystem::create_directory(obstacle);
    DeliverCommitted(group, 0U, 1U);
    group.Drain(1U);
    assert(group.Writes(1U).Failed() && group.catalogs[1]->Find("t"));
    group.Kill(1U);
    std::filesystem::remove(obstacle);
    group.Open(1U);
    group.CatchUp(0U, 1U);
    ExpectSameNames(group, {0U, 1U});
}

// Stops a backup after its cut, until the test lets it go.
class HeldBackup final : public BackupTestHook {
  public:
    explicit HeldBackup(TableCatalog& catalog) : catalog_(catalog) { catalog_.SetBackupHookForTests(this); }
    ~HeldBackup() override { catalog_.SetBackupHookForTests(nullptr); }
    void Run(Point point, std::string_view table, std::uint64_t) override {
        if (point != Point::kAfterCut || table != "t") return;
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
    std::mutex mutex_;
    std::condition_variable changed_;
    bool reached_ = false;
    bool released_ = false;
};

// Signals when a thread first reaches a point of a table.
class ReachedPoint final : public MigrationTestHook {
  public:
    ReachedPoint(TableCatalog& catalog, Point point, std::string table)
        : catalog_(catalog), point_(point), table_(std::move(table)) {
        catalog_.SetMigrationTestHook(this);
    }
    ~ReachedPoint() override { catalog_.SetMigrationTestHook(nullptr); }
    void Run(Point point, std::string_view table) override {
        if (point != point_ || table != table_) return;
        std::lock_guard lock(mutex_);
        reached_ = true;
        changed_.notify_all();
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, 60s, [&] { return reached_; }));
    }

  private:
    TableCatalog& catalog_;
    const Point point_;
    const std::string table_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool reached_ = false;
};

void ExpectInTime(const std::function<void()>& call) {
    const auto done = std::async(std::launch::async, call);
    assert(done.wait_for(60s) == std::future_status::ready);
}

// Two moves with no write between them. Each name shows a higher version after
// each, or a client could change a table that it never read. A new leader goes
// on above the floors that it only applied.
void EveryMoveRaisesTheVersions() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    std::size_t leader = 0U;
    auto s = std::make_unique<Session>(group.catalogs[0]);
    const auto run = [&](const std::string& line) { return group.Write(leader, 1U - leader, *s, line); };
    const auto change = [&](const std::string& line) {
        Expect(run(line), "+OK\r\n");
        group.CatchUp(leader, 1U - leader);
        ExpectSameNames(group, {0U, 1U});
    };
    const auto version = [&](const std::string& table) { return ChunkVersion(group, leader, table); };
    const auto stale = [&](const std::string& table, std::uint64_t seen) {
        ExpectPart(run("SET BLOCK 0 0 IN " + table + " n = 9 IF VERSION " + std::to_string(seen)), "VERSION_MISMATCH");
        assert(version(table) > seen);
    };
    (void)Revision(run("SET BLOCK 0 0 IN other n = 2"));
    (void)Revision(run("SET BLOCK 0 0 IN words n = 3"));
    for (const bool another : {false, true}) {
        change("SWAP TABLES t, other");
        const auto first = version("t");
        const auto second = version("other");
        if (another) {
            group.CatchUp(0U, 2U);
            group.Elect(1U, 2U);
            leader = 1U;
            s = std::make_unique<Session>(group.catalogs[1]);
            group.CatchUp(1U, 0U);
        }
        change("SWAP TABLES t, other");
        stale("t", first);
        stale("other", second);
    }

    // The table moves on, and another one takes the name.
    change("ALTER TABLE t RENAME TO u");
    const auto moved = version("u");
    change("ALTER TABLE u RENAME TO v");
    assert(version("v") > moved);
    change("ALTER TABLE words RENAME TO u");
    stale("u", moved);

    // The first revision of a new table lies above the floor too.
    const auto dropped = version("v");
    change("DROP TABLE v");
    change("CREATE TABLE v (n u16) CHUNK 4 x 4");
    const auto created = Revision(run("SET BLOCK 0 0 IN v n = 1"));
    assert(created > dropped);
    stale("v", dropped);

    // No table gets a revision twice, whichever member leads.
    const auto last = Revision(run("SET BLOCK 0 0 IN u n = 4"));
    group.CatchUp(1U, 0U);
    group.CatchUp(1U, 2U);
    group.Elect(0U, 2U);
    leader = 0U;
    s = std::make_unique<Session>(group.catalogs[0]);
    group.CatchUp(0U, 1U);
    change("SWAP TABLES u, v");
    assert(Revision(run("SET BLOCK 0 0 IN v n = 5")) > last);
    assert(Revision(run("SET BLOCK 0 0 IN u n = 5")) > created);
    s.reset();
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    for (std::size_t i = 0U; i < 3U; ++i) {
        ExpectSameNames(group, {0U, 1U, 2U});
        group.Crash(i);
    }
    ExpectSameNames(group, {0U, 1U, 2U});
}

// Neither table is closed, also not by a statement that still waits.
void ExpectOpen(const Cluster& group, std::size_t member, const std::array<std::string, 2U>& tables) {
    for (const auto& table : tables) assert(group.catalogs[member]->Require(table)->TryAcquire().has_value());
}

// A swap waits for the pin of one table or for a statement on it. An entry for
// the other one, whose statement gave up, is applied meanwhile. A backup keeps
// the swap out before that, so the pin here is like that of an index scan.
void AWaitingSwapHoldsUpNoEntry() {
    struct Case {
        std::string held;
        std::string other;
        bool pinned;
    };
    std::vector<Case> cases;
    for (const bool pinned : {true, false}) {
        cases.push_back({"words", "t", pinned});
        cases.push_back({"t", "words", pinned});
    }
    for (const auto& item : cases) {
        Cluster group;
        group.options.quorum_timeout = 1ms;
        group.Open(0U);
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        Session s(group.catalogs[0]);
        Session writer(group.catalogs[0]);
        const auto epoch = EpochOf(group, 0U, item.other);
        const auto table = group.catalogs[0]->Require(item.held);
        std::optional<decltype(BackupTestAccess::Pin(*table))> pin;
        std::optional<Table::Lease> lease;
        if (item.pinned) {
            pin.emplace(BackupTestAccess::Pin(*table));
        } else {
            auto acquired = table->Acquire();
            lease.emplace(std::move(acquired.value()));
        }
        ExpectPart(writer.Run("SET BLOCK 0 0 IN " + item.other + " n = 5"), "OUTCOME_UNKNOWN");
        assert(group.Writes(0U).Pending() == 1U);
        auto reply = test::RunUntilWaiting(item.pinned ? test::WaitPoint::kTablePins : test::WaitPoint::kLeases,
            [&] { return s.Run("SWAP TABLES t, words"); });
        // No table is closed while the other one still has a pin.
        if (item.pinned) ExpectOpen(group, 0U, {"t", "words"});
        ExpectInTime([&] { group.Commit(0U, 1U); });
        assert(group.Writes(0U).Pending() == 0U && reply.wait_for(0s) == std::future_status::timeout);
        if (item.pinned) {
            ExpectOpen(group, 0U, {"t", "words"});
            ExpectPart(writer.Run("GET BLOCK 0 0 FROM " + item.other), "\r\n:5\r\n");
        }
        lease.reset();
        pin.reset();
        group.Pump(0U, 1U, [&] {
            reply.wait();
            return true;
        });
        Expect(reply.get(), "+OK\r\n");
        ExpectPart(s.Run("GET BLOCK 0 0 FROM " + item.held), "\r\n:5\r\n");
        assert(EpochOf(group, 0U, item.held) == epoch);
        group.CatchUp(0U, 1U);
        ExpectSameNames(group, {0U, 1U});
    }
}

// The same while another member takes the lead. The old leader follows it with
// the swap still waiting, which is refused in the end.
void AWaitingSwapDoesNotStopAnOldLeader() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    const auto table = group.catalogs[0]->Require("words");
    std::optional<decltype(BackupTestAccess::Pin(*table))> pin;
    pin.emplace(BackupTestAccess::Pin(*table));
    auto reply = test::RunUntilWaiting(test::WaitPoint::kTablePins, [&] { return s.Run("SWAP TABLES t, words"); });
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    (void)Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 6"));
    ExpectInTime([&] { group.CatchUp(1U, 0U); });
    assert(reply.wait_for(0s) == std::future_status::timeout);
    ExpectOpen(group, 0U, {"t", "words"});
    Session member(group.catalogs[0]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(6U));
    pin.reset();
    ExpectPart(reply.get(), "INVALID_ARGUMENT reason=not_leader leader_id=b");
    // Both tables take entries again.
    (void)Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN words n = 7"));
    Expect(group.Write(1U, 2U, next, "SWAP TABLES t, words"), "+OK\r\n");
    group.CatchUp(1U, 0U);
    ExpectSameNames(group, {0U, 1U});
    Expect(member.Run("GET BLOCK 0 0 FROM words"), Row(6U));
}

// COPY and MOVE against a change of the names that they use. A statement that
// has its tables comes first. One that waits behind the change looks the name
// up again, and with two tables it reports a conflict.
void CopiesAndMovesBesideAChange() {
    const std::string copy = "COPY BLOCKS 0 0 TO 0 0 FROM t INTO other AT 4 0";
    const std::string move = "MOVE BLOCKS 0 0 TO 0 0 IN t AT 4 0";
    const std::string absent = "_\r\n";
    struct Case {
        bool swap;
        bool copies;
        bool first;
    };
    std::vector<Case> cases;
    for (const bool swap : {false, true})
        for (const bool copies : {false, true})
            for (const bool first : {false, true}) cases.push_back({swap, copies, first});
    for (const auto& item : cases) {
        const std::string statement = item.swap ? "SWAP TABLES t, other" : "ALTER TABLE t RENAME TO moved";
        const std::string& line = item.copies ? copy : move;
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        Session s(group.catalogs[0]);
        Session writer(group.catalogs[0]);
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 8"));
        // A chunk that a move empties has no version to compare.
        for (const char* const table : {"t", "other"})
            (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 3 3 IN " + std::string(table) + " n = 5"));
        // A copy waits for the table with the lower epoch if both are closed.
        const bool source = !item.swap || EpochOf(group, 0U, "t") < EpochOf(group, 0U, "other");
        ReachedPoint waits(*group.catalogs[0], MigrationTestHook::Point::kBeforeTxnLeaseWait, source ? "t" : "other");
        const auto write = [&] { return writer.Run(line); };
        const auto change = [&] { return s.Run(statement); };
        std::future<std::string> written;
        std::future<std::string> changed;
        if (item.first) {
            written = std::async(std::launch::async, write);
            group.AwaitPending(0U, 1U);
            changed = test::RunUntilWaiting(test::WaitPoint::kLeases, change);
        } else {
            changed = std::async(std::launch::async, change);
            group.AwaitPending(0U, 1U);
            if (item.copies) {
                written = std::async(std::launch::async, write);
                waits.Wait();
            } else {
                written = test::RunUntilWaiting(test::WaitPoint::kTableBusy, write);
            }
        }
        group.Pump(0U, 1U, [&] {
            written.wait();
            changed.wait();
            return true;
        });
        Expect(changed.get(), "+OK\r\n");
        const auto reply = written.get();
        const bool found = item.swap && !item.copies;
        // A move changes the place that a block leaves too.
        if (item.first || found) ExpectPart(reply, item.copies ? "$6\r\nblocks\r\n:1\r\n" : "$6\r\nblocks\r\n:2\r\n");
        else ExpectPart(reply, item.copies ? "CONFLICT reason=table_changed" : "NO_TABLE");
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        ExpectSameNames(group, {0U, 1U, 2U});

        // Each table under the name that it has now.
        const std::string was_t = item.swap ? "other" : "moved";
        const std::string was_other = item.swap ? "t" : "other";
        const bool moved_t = item.first && !item.copies;
        const bool moved_other = !item.first && found;
        const bool copied = item.first && item.copies;
        for (std::size_t i = 0U; i < 3U; ++i) {
            Session member(group.catalogs[i]);
            Expect(member.Run("GET BLOCK 0 0 FROM " + was_t), moved_t ? absent : Row(1U));
            Expect(member.Run("GET BLOCK 4 0 FROM " + was_t), moved_t ? Row(1U) : absent);
            Expect(member.Run("GET BLOCK 0 0 FROM " + was_other), moved_other ? absent : Row(8U));
            Expect(member.Run("GET BLOCK 4 0 FROM " + was_other), moved_other ? Row(8U) : copied ? Row(1U) : absent);
        }
    }
}

// Many of them at once. Each table has one block in the first row, and a move
// only changes its place. Every member and every redo ends with the same.
void MovesUnderConstantSwaps() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session names(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, names, "SET BLOCK 0 0 IN other n = 1"));
    for (const char* const table : {"t", "other"})
        (void)Revision(group.Write(0U, 1U, names, "SET BLOCK 3 3 IN " + std::string(table) + " n = 5"));
    group.Pump(0U, 1U, [&] {
        const auto changes = std::async(std::launch::async, [&] {
            for (unsigned int i = 0U; i < 8U; ++i)
                for (const char* const line : {"SWAP TABLES t, other", "ALTER TABLE t RENAME TO moved", "ALTER TABLE moved RENAME TO t"})
                    Expect(names.Run(line), "+OK\r\n");
        });
        const std::array<std::string, 5U> lines{"MOVE BLOCKS 0 0 TO 3 0 IN t AT 4 0", "MOVE BLOCKS 4 0 TO 7 0 IN other AT 0 0",
            "COPY BLOCKS 0 0 TO 7 0 FROM t INTO other AT 0 4", "MOVE BLOCKS 4 0 TO 7 0 IN t AT 0 0",
            "MOVE BLOCKS 0 0 TO 3 0 IN other AT 4 0"};
        for (std::size_t i = 0U; i < 60U; ++i) {
            const auto reply = writer.Run(lines[i % lines.size()]);
            if (!reply.starts_with('%') && reply.find("NO_TABLE") == std::string::npos)
                ExpectPart(reply, "CONFLICT reason=table_changed");
        }
        changes.wait();
        return true;
    });
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    names.Close();
    writer.Close();
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        ExpectSameNames(group, {0U, 1U, 2U});
    }
    for (const std::string table : {"t", "other"}) {
        std::vector<std::string> rows;
        for (std::size_t i = 0U; i < 3U; ++i) {
            Session member(group.catalogs[i]);
            const auto left = member.Run("GET BLOCK 0 0 FROM " + table);
            const auto right = member.Run("GET BLOCK 4 0 FROM " + table);
            assert((left == Row(1U) && right == "_\r\n") || (left == "_\r\n" && right == Row(1U)));
            rows.push_back(left + right + member.Run("GET BLOCK 0 4 FROM " + table) + member.Run("GET BLOCK 4 4 FROM " + table));
        }
        assert(rows[0] == rows[1] && rows[0] == rows[2]);
    }
    for (std::size_t i = 0U; i < 3U; ++i) group.ExpectClean(i);
}

// A backup has the names and grants of its cut, also when the move waits for
// it. A member that takes the directory finds its own tables under their new
// names, serves them and can lead.
void CopiesHaveTheNamesOfTheirCut() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    const auto run = [&](const std::string& line) {
        Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }), "+OK\r\n");
    };
    run("GRANT READ ON t TO reader");
    const auto epoch = EpochOf(group, 0U, "t");
    const auto backup = std::filesystem::canonical(group.temp.path()) / "backup";
    {
        HeldBackup held(*group.catalogs[0]);
        auto copying = std::async(std::launch::async, [&] {
            BackupOptions options;
            options.users = a.users.get();
            (void)group.catalogs[0]->BackupTo(backup, options);
        });
        held.Wait();
        auto reply = std::async(std::launch::async, [&] { return a.Run(*admin, "ALTER TABLE t RENAME TO moved"); });
        ReplicationWritesTestAccess::AwaitStatements(group.Writes(0U), 1U);
        assert(group.catalogs[0]->Find("t") && group.Writes(0U).Pending() == 0U);
        held.Release();
        group.Pump(0U, 1U, [&] {
            reply.wait();
            return true;
        });
        Expect(reply.get(), "+OK\r\n");
        copying.get();
    }
    assert(TableManifest(backup, "t").store_id == epoch && !std::filesystem::exists(backup / "tables" / "moved"));
    assert(ReadUsersFile(backup).value().users.at("reader").grants.contains("t"));

    run("SWAP TABLES moved, other");
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    assert(group.catalogs[2]->Find("t"));
    TakeDirectory(group, 0U);
    group.CatchUp(0U, 2U);
    ExpectSameNames(group, {0U, 2U});
    assert(EpochOf(group, 2U, "other") == epoch && !group.catalogs[2]->Find("t"));
    group.Crash(2U);
    group.CatchUp(0U, 2U);
    ExpectSameNames(group, {0U, 2U});
    group.Elect(2U, 1U);
    Session next(group.catalogs[2]);
    Expect(group.Write(2U, 1U, next, "ALTER TABLE other RENAME TO t"), "+OK\r\n");
    group.CatchUp(2U, 0U);
    ExpectSameNames(group, {0U, 2U});
    assert(EpochOf(group, 0U, "t") == epoch);
}

// One statement and the points inside its change.
struct Move {
    const char* statement;
    // Before the entry is staged, on the leader.
    const char* undecided;
    std::vector<const char*> points;
    // A start that finds the move does not reach this one again.
    const char* once;
    // The file system has no atomic exchange.
    bool guarded = false;
};

std::vector<Move> Moves() {
    std::vector<Move> moves;
    moves.push_back({"ALTER TABLE words RENAME TO moved", "CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_VERSION_FLOOR_ONCE",
        {kBeforeMarker, kAfterMarker, "CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_NAME_FLOOR_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_RENAME_ONCE", kRenameSynced,
            "CHUNKDB_FAILPOINT_CRASH_USERS_BEFORE_RENAME_ONCE", "CHUNKDB_FAILPOINT_CRASH_USERS_AFTER_RENAME_ONCE"},
        kRenameSynced});
#ifndef _WIN32
    moves.push_back({"SWAP TABLES t, words", "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_VERSION_FLOOR_ONCE",
        {kBeforeMarker, kAfterMarker, "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_FIRST_NAME_FLOOR_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_NAME_FLOOR_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_BEFORE_EXCHANGE_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_EXCHANGE_ONCE", kSwapSynced},
        kSwapSynced});
#endif
    // The start settles the guard before it reads the log.
    moves.push_back({"SWAP TABLES t, words", nullptr,
        {"CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_BEFORE_GUARD_PUBLISH_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_GUARD_SYNC_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_PARK_FIRST_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_MOVE_SECOND_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_MOVE_PARKED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_TABLES_SYNC_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_GUARD_REMOVE_ONCE"},
        nullptr, true});
    return moves;
}

// The name that table words has after the statement.
std::string NewName(const Move& move) { return std::string_view(move.statement).starts_with("SWAP") ? "t" : "moved"; }

// Another process leaves nothing but the directory, so the tables tell their
// epochs by what the writes before the change left in them.
void ExpectState(const std::shared_ptr<TableCatalog>& catalog, const Move& move, bool made) {
    Session s(catalog);
    ExpectPart(s.Run("GET BLOCK 0 0 FROM " + (made ? NewName(move) : std::string("words"))), ":77\r\n");
    const auto& root = catalog->data_dir();
    const auto grants = ReadUsersFile(root).value().users.at("reader").grants;
    const bool swap = NewName(move) == "t";
    assert(grants.size() == 1U && grants.contains(made && !swap ? "moved" : "words"));
    if (swap) Expect(s.Run("GET BLOCK 0 0 FROM " + std::string(made ? "words" : "t")), Row(7U));
    else assert(static_cast<bool>(catalog->Find("moved")) == made && static_cast<bool>(catalog->Find("words")) != made);
    // Every member has the floor of the entry once the move is done.
    if (made) {
        const auto floor = TableManifest(root, NewName(move)).name_floor;
        assert(floor != 0U && floor <= DataDirVersionFloor(ReadDataDirManifest(root).value()));
        if (swap) assert(TableManifest(root, "words").name_floor == floor);
    }
    s.Close();
    assert(!TableSwapPending(root));
}

CatalogConfig SingleConfig(const std::filesystem::path& root) {
    CatalogConfig config;
    config.data_dir = root;
    config.replication_elections = std::make_shared<ReplicationElectionOptions>();
    config.replication_sync_writes = std::make_shared<const ReplicationWriteOptions>();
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

// Runs the statement on the leader after writes that nothing made durable.
int LeaderChild(const std::filesystem::path& root, const char* statement, const char* point, std::string_view kind) {
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(*catalog);
    Session s(catalog);
    (void)Revision(s.Run("SET BLOCK 0 0 IN t n = 7"));
    (void)Revision(s.Run("SET BLOCK 0 0 IN words n = 77"));
    std::optional<txn_test::ScopedEnv> missing;
    if (kind == "guarded") missing.emplace(kNoExchange, "1");
    const txn_test::ScopedEnv failpoint(point, "1");
    (void)s.Run(statement);
    return 3;
}

// The same on B, which follows. The parent finds its directory in `out`.
int FollowerChild(const std::filesystem::path& out, const char* statement, const char* point, std::string_view kind) {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 7"));
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN words n = 77"));
    Expect(group.Write(0U, 1U, s, statement), "+OK\r\n");
    DeliverCommitted(group, 0U, 1U);
    std::ofstream(out) << group.Path(1U).string();
    std::optional<txn_test::ScopedEnv> missing;
    if (kind == "guarded") missing.emplace(kNoExchange, "1");
    const txn_test::ScopedEnv failpoint(point, "1");
    group.Drain(1U);
    return 3;
}

// Stops again while the start finishes the change.
int OpenChild(const std::filesystem::path& root, const char* point, std::string_view kind) {
    std::optional<txn_test::ScopedEnv> missing;
    if (kind == "guarded") missing.emplace(kNoExchange, "1");
    const txn_test::ScopedEnv failpoint(point, "1");
    (void)std::make_shared<TableCatalog>(SingleConfig(root));
    return 3;
}

void ExpectCrash(const std::string& executable, const std::vector<std::string>& arguments, const std::string& point) {
    test::ChildProcess child(executable, arguments);
    if (const auto code = child.Wait(); code != 86)
        Expect(point + " exited " + std::to_string(code) + '\n' + child.Output(), "86");
}

const char* Kind(const Move& move) { return move.guarded ? "guarded" : "plain"; }

void LeaderCrashBoundaries(const std::string& executable) {
    Cluster group(1U);
    group.catalogs[0].reset();
    const auto root = group.temp.path() / "crashed";
    for (const auto& move : Moves()) {
        auto points = move.points;
        if (move.undecided != nullptr) points.push_back(move.undecided);
        for (const char* const point : points) {
            std::filesystem::remove_all(root);
            CopyDirectory(group.Path(0U), root);
            ExpectCrash(executable, {"--leader-child", root.string(), move.statement, point, Kind(move)}, point);
            ExpectVerified(root);
            {
                const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
                if (point != kBeforeMarker && point != move.undecided) ExpectState(catalog, move, true);
                // The only voter keeps the entry in its next term if it has it.
                Serve(*catalog);
                ExpectState(catalog, move, point != move.undecided);
            }
            ExpectVerified(root);
        }
    }
}

void FollowerCrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-renames"};
    const auto out = temp.path() / "directory";
    for (const auto& move : Moves()) {
        for (const char* const point : move.points) {
            ExpectCrash(executable, {"--follower-child", out.string(), move.statement, point, Kind(move)}, point);
            std::string directory;
            std::getline(std::ifstream(out), directory);
            const std::filesystem::path root(directory);
            ExpectVerified(root);
            // Each later point stops one start, and the next one goes on.
            if (point == kAfterMarker || (move.guarded && point == move.points.front())) {
                const auto at = std::ranges::find(move.points, point);
                for (auto later = std::next(at); later != move.points.end(); ++later) {
                    if (*later == move.once) continue;
                    ExpectCrash(executable, {"--open-child", directory, *later, Kind(move)}, *later);
                    ExpectVerified(root);
                }
            }
            for (unsigned int i = 0U; i < 2U; ++i) {
                ExpectState(std::make_shared<TableCatalog>(SingleConfig(root)), move, point != kBeforeMarker);
                ExpectVerified(root);
            }
            std::filesystem::remove_all(root.parent_path());
        }
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 6 && std::string_view(argv[1]) == "--leader-child") return LeaderChild(argv[2], argv[3], argv[4], argv[5]);
    if (argc == 6 && std::string_view(argv[1]) == "--follower-child") return FollowerChild(argv[2], argv[3], argv[4], argv[5]);
    if (argc == 5 && std::string_view(argv[1]) == "--open-child") return OpenChild(argv[2], argv[3], argv[4]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        LeaderCrashBoundaries(argv[0]);
        FollowerCrashBoundaries(argv[0]);
        return 0;
    }
    NamesAndGrantsReachEveryMember();
    MembersWithoutLoginsMoveTheGrants();
    ATableKeepsItsPosition();
    EntriesUnderOldNamesFindTheirTables();
    ATornWalIsRepairedUnderEitherName();
    ANewLeaderDecidesAMove();
    AWaitingMoveLosesItsRight();
    ATransactionEndsWithItsTable();
    SlotsFollowTheirTable();
    AMemberSwapsWithoutAnExchange();
    AMemberThatCannotMoveStops();
    CopiesHaveTheNamesOfTheirCut();
    EveryMoveRaisesTheVersions();
    AWaitingSwapHoldsUpNoEntry();
    AWaitingSwapDoesNotStopAnOldLeader();
    CopiesAndMovesBesideAChange();
    MovesUnderConstantSwaps();
    return 0;
}
