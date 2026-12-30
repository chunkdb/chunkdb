// Users and grants of a replication group with synchronous writes
// (docs/design/SYNCHRONOUS_WRITES.md, Users and grants): one entry for each
// statement on every member, the digest that election records repeat, restarts
// with any users file, copies and backups, and the sessions that are open.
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
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_members.hpp"
#include "replication_reads.hpp"
#include "replication_transfer.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
    // The statement whose turn it is, and `count` - 1 that wait for theirs.
    static void AwaitStatements(ReplicationWrites& writes, std::size_t count) {
        Await([&] {
            std::lock_guard lock(writes.exclusive_.mutex_);
            return writes.exclusive_.queue_.size() >= count;
        });
    }
    // The write that has a chunk, and `count` - 1 that wait for the same one.
    static void AwaitClaims(ReplicationWrites& writes, std::size_t count) {
        Await([&] {
            std::lock_guard lock(writes.mutex_);
            return std::ranges::any_of(writes.claims_.queues_, [&](const auto& queue) { return queue.second.size() >= count; });
        });
    }
    static bool AnyClaim(ReplicationWrites& writes) {
        std::lock_guard lock(writes.mutex_);
        return !writes.claims_.queues_.empty();
    }
    static void AwaitConfirming(ReplicationWrites& writes) { Await([&] { return writes.Confirming() != 0U; }); }

  private:
    static void Await(const std::function<bool()>& reached) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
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
constexpr const char* kTableMoved = "CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_RENAME_ONCE";
constexpr const char* kBeforeUsers = "CHUNKDB_FAILPOINT_CRASH_USERS_BEFORE_RENAME_ONCE";
constexpr const char* kAfterUsers = "CHUNKDB_FAILPOINT_CRASH_USERS_AFTER_RENAME_ONCE";

std::string Verifier(const std::string& password) {
    return scram::FormatVerifier(scram::MakeVerifier(password, crypto::RandomBytes(16U), scram::kMinIterations));
}

Bytes UsersFile(const std::filesystem::path& root) { return LoadFile(root / kUsersFileName); }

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
    // The last reply of a login.
    std::string Login(SessionState& session, const std::string& user, const std::string& password) const {
        const auto login = scram::StartClientLogin(user, scram::NewNonce());
        const auto first = Run(session, "HELLO 3 USER " + user + " $1", {login.first});
        if (!first.starts_with("+SCRAM ")) return first;
        const auto last = scram::FinishClientLogin(login, password, first.substr(7U, first.size() - 9U));
        return Run(session, "AUTH $1", {last.message});
    }
    std::unique_ptr<SessionState> Open(const std::string& user, const std::string& password = "secret") const {
        auto session = std::make_unique<SessionState>();
        const auto reply = Login(*session, user, password);
        if (!reply.starts_with('%')) Expect(reply, "a login");
        return session;
    }
};

// Every one of these members has the same users, in memory and on its disk.
void ExpectSameUsers(const Cluster& group, const std::vector<std::pair<std::size_t, const Server*>>& members) {
    const auto want = UsersFile(group.Path(members.front().first));
    for (const auto& [member, server] : members) {
        assert(UsersFile(group.Path(member)) == want);
        if (server != nullptr) assert(server->users->Snapshot() == DecodeUsers(want));
    }
}

DirectoryLogEntry LastEntry(const Cluster& group, std::size_t member) {
    return group[member].ReadyEntry(group[member].Status().committed.index);
}

// The digest that an election record of this member would have now.
crypto::Sha256Digest NamedUsers(const Cluster& group, std::size_t leader) {
    const auto cut = group[leader].CutAt(group[leader].Status().committed).value();
    return DecodeMembersEntry(cut.entry).users;
}

// Each statement is one entry, which the open sessions of every member notice.
// A repeat that changes nothing and a refused statement make none.
void StatementsReachEveryMember() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    {
        const Server a(group.catalogs[0]);
        const Server b(group.catalogs[1]);
        const auto admin = a.Open("admin");
        const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
            return group.Pump(0U, 1U, [&] { return a.Run(*admin, line, parameters); });
        };
        const auto change = [&](const std::string& line, const Parameters& parameters = {}) {
            const auto before = group[0].Status().last.index;
            const auto users = crypto::Sha256Of(UsersFile(group.Path(0U)));
            Expect(run(line, parameters), "+OK\r\n");
            assert(group[0].Status().last.index == before + 1U);
            const auto digests = UsersDigestsOf(LastEntry(group, 0U)).value();
            assert(digests.before == users && digests.after == crypto::Sha256Of(UsersFile(group.Path(0U))));
            assert(NamedUsers(group, 0U) == digests.after);
            group.CatchUp(0U, 1U);
            ExpectSameUsers(group, {{0U, &a}, {1U, &b}});
        };
        const auto nothing = [&](const std::string& line, const std::string& part, const Parameters& parameters = {}) {
            const auto before = group[0].Status().last.index;
            const auto file = UsersFile(group.Path(0U));
            ExpectPart(run(line, parameters), part);
            assert(group[0].Status().last.index == before && UsersFile(group.Path(0U)) == file);
        };

        change("CREATE USER bot VERIFIER $1", {Verifier("first")});
        change("GRANT READ ON t TO bot");
        change("GRANT WRITE ON o* TO bot");
        change("GRANT MONITOR ON * TO bot");
        change("ALTER USER bot LIMIT max_connections = 9");
        const auto here = a.Open("bot", "first");
        const auto there = b.Open("bot", "first");
        for (const auto& [server, session] : {std::pair(&a, here.get()), std::pair(&b, there.get())}) {
            Expect(server->Run(*session, "GET BLOCK 0 0 FROM t"), Row(1U));
            ExpectPart(server->Run(*session, "SHOW USERS"), "PERMISSION_DENIED");
        }

        nothing("GRANT READ ON t TO bot", "+OK");
        nothing("CREATE USER IF NOT EXISTS bot VERIFIER $1", "+OK", {Verifier("other")});
        nothing("DROP USER IF EXISTS nobody", "+OK");
        nothing("CREATE USER bot VERIFIER $1", "already exists", {Verifier("other")});
        nothing("GRANT READ ON t TO nobody", "does not exist");
        nothing("DROP USER admin", "the last user");

        // A follower knows the leader and changes nothing.
        const auto manager = b.Open("admin");
        for (const char* const line : {"DROP USER bot", "GRANT READ ON t TO bot", "REVOKE READ ON t FROM bot",
                 "ALTER USER bot MANAGES USERS", "ALTER USER admin DROP OLD VERIFIER"})
            ExpectPart(b.Run(*manager, line), "reason=not_leader leader_id=a");
        ExpectPart(b.Run(*manager, "CREATE USER late VERIFIER $1", {Verifier("late")}), "reason=not_leader");

        change("ALTER USER bot MANAGES USERS");
        for (const auto& [server, session] : {std::pair(&a, here.get()), std::pair(&b, there.get())})
            assert(server->Run(*session, "SHOW USERS").starts_with('*'));
        change("ALTER USER bot NO MANAGES USERS");
        change("REVOKE READ ON t FROM bot");
        for (const auto& [server, session] : {std::pair(&a, here.get()), std::pair(&b, there.get())}) {
            ExpectPart(server->Run(*session, "SHOW USERS"), "PERMISSION_DENIED");
            ExpectPart(server->Run(*session, "GET BLOCK 0 0 FROM t"), "NO_TABLE");
        }
        change("DROP USER bot");
        // Another user of this name gives the old sessions nothing.
        change("CREATE USER bot VERIFIER $1 MANAGES USERS", {Verifier("first")});
        for (const auto& [server, session] : {std::pair(&a, here.get()), std::pair(&b, there.get())})
            ExpectPart(server->Run(*session, "SHOW USERS"), "AUTH_REQUIRED reason=user_dropped");
    }

    // C makes all of it at once, and every restart ends with the same users.
    group.CatchUp(0U, 2U);
    const auto file = UsersFile(group.Path(0U));
    for (std::size_t i = 0U; i < 3U; ++i) {
        assert(UsersFile(group.Path(i)) == file);
        group.Crash(i);
        assert(UsersFile(group.Path(i)) == file);
        group.ExpectClean(i);
    }
}

void AUserChangesTheOwnPassword() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const Server a(group.catalogs[0]);
    const Server b(group.catalogs[1]);
    const auto reader = a.Open("reader");
    const auto remote = b.Open("reader");
    ExpectPart(b.Run(*remote, "ALTER USER reader VERIFIER $1", {Verifier("next")}), "reason=not_leader");
    Expect(group.Pump(0U, 1U, [&] { return a.Run(*reader, "ALTER USER reader VERIFIER $1", {Verifier("next")}); }), "+OK\r\n");
    // B still has the old password until it applies the entry.
    {
        SessionState early;
        assert(b.Login(early, "reader", "secret").starts_with('%'));
    }
    group.CatchUp(0U, 1U);
    ExpectSameUsers(group, {{0U, &a}, {1U, &b}});
    for (const auto* const server : {&a, &b}) {
        SessionState old;
        ExpectPart(server->Login(old, "reader", "secret"), "AUTH_FAILED");
        (void)server->Open("reader", "next");
    }
    // The sessions stay open, and so does the right on table words.
    ExpectPart(a.Run(*reader, "GET BLOCK 0 0 FROM words"), "_");
    ExpectPart(b.Run(*remote, "GET BLOCK 0 0 FROM words"), "_");
    ExpectPart(a.Run(*reader, "ALTER USER admin VERIFIER $1", {Verifier("stolen")}), "PERMISSION_DENIED");
}

// Statements wait for each other, so the second one starts from the users of
// the first. It has only the rights that are left by then.
void ConcurrentChangesFollowEachOther() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    const auto other = a.Open("admin");
    const auto change = [&](SessionState& session, const std::string& line, const Parameters& parameters = {}) {
        return std::async(std::launch::async, [&a, &session, line, parameters] { return a.Run(session, line, parameters); });
    };
    // Commits what the two stage, one after the other.
    const auto finish = [&](const std::future<std::string>& one, const std::future<std::string>& two) {
        group.Pump(0U, 1U, [&] {
            one.wait();
            two.wait();
            return true;
        });
    };
    const auto before = group[0].Status().last.index;
    auto first = change(*admin, "GRANT READ ON t TO reader");
    group.AwaitPending(0U, 1U);
    auto second = change(*other, "GRANT WRITE ON other TO reader");
    ReplicationWritesTestAccess::AwaitStatements(group.Writes(0U), 2U);
    // Nobody sees an undecided change, and nobody waits for it.
    assert(!a.users->Find("reader")->grants.contains("t"));
    (void)a.Open("reader");
    finish(first, second);
    Expect(first.get(), "+OK\r\n");
    Expect(second.get(), "+OK\r\n");
    assert(group[0].Status().last.index == before + 2U);
    const auto grants = a.users->Find("reader")->grants;
    assert(grants.size() == 3U && grants.at("t") == Right::kRead && grants.at("other") == Right::kWrite);

    Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, "CREATE USER boss VERIFIER $1 MANAGES USERS", {Verifier("boss")}); }),
        "+OK\r\n");
    const auto boss = a.Open("boss", "boss");
    auto taken = change(*admin, "ALTER USER boss NO MANAGES USERS");
    group.AwaitPending(0U, 1U);
    auto late = change(*boss, "CREATE USER evil VERIFIER $1 MANAGES USERS", {Verifier("evil")});
    ReplicationWritesTestAccess::AwaitStatements(group.Writes(0U), 2U);
    finish(taken, late);
    Expect(taken.get(), "+OK\r\n");
    ExpectPart(late.get(), "PERMISSION_DENIED");
    assert(!a.users->Find("evil"));
    group.CatchUp(0U, 1U);
    ExpectSameUsers(group, {{0U, &a}, {1U, nullptr}});
}

// The entry of a DROP takes the grants on exactly this name away. It names no
// users if there are none.
void ADropTakesTheGrantsOfItsTable() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const Server a(group.catalogs[0]);
    const Server b(group.catalogs[1]);
    const auto admin = a.Open("admin");
    const auto run = [&](const std::string& line) {
        Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }), "+OK\r\n");
    };
    run("GRANT READ ON wor* TO reader");
    run("GRANT WRITE ON t TO reader");
    group.CatchUp(0U, 1U);

    struct Seen {
        std::vector<std::string> tables;
        bool all;
        bool before;
        bool operator==(const Seen&) const = default;
    };
    std::vector<Seen> seen;
    group.Writes(1U).ObserveDefinitions(&seen, [&](const ChangedDefinitions& changed, bool before) {
        seen.push_back({changed.tables, changed.all, before});
    });
    const auto first = group[0].Status().last.index;
    run("DROP TABLE words");
    assert(group[0].Status().last.index == first + 1U);
    const auto entry = DecodeChangeEntry(LastEntry(group, 0U).payload);
    assert(entry.tables.size() == 1U && entry.users && entry.users->users.size() == 1U);
    assert(entry.users->users.front().name == "reader");
    group.CatchUp(0U, 1U);
    for (const auto* const server : {&a, &b}) {
        const auto reader = server->users->Find("reader").value();
        assert(reader.grants.size() == 1U && reader.grants.contains("t") && reader.prefix_grants.contains("wor"));
    }
    run("REVOKE READ ON wor* FROM reader");
    run("DROP TABLE other");
    assert(!DecodeChangeEntry(LastEntry(group, 0U).payload).users);
    group.CatchUp(0U, 1U);
    ExpectSameUsers(group, {{0U, &a}, {1U, &b}});
    // One call around each entry, whatever it changes.
    const std::vector<std::string> words{"words"};
    const std::vector<std::string> other{"other"};
    const std::vector<Seen> want{{words, false, true}, {words, false, false}, {{}, false, true}, {{}, false, false},
        {other, false, true}, {other, false, false}};
    assert(seen == want);
    group.Writes(1U).ObserveDefinitions(&seen, {});

    // A later table of the name starts without the old grants.
    run("CREATE TABLE words (n u16) CHUNK 4 x 4");
    const auto reader = a.Open("reader");
    ExpectPart(a.Run(*reader, "GET BLOCK 0 0 FROM words"), "NO_TABLE");
}

// Without logins a member has no registry. The file follows the log all the
// same, or the member could not start again.
void MembersWithoutLoginsKeepTheFile() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    {
        Session s(group.catalogs[0]);
        Expect(group.Write(0U, 1U, s, "DROP TABLE words"), "+OK\r\n");
    }
    group.CatchUp(0U, 1U);
    ExpectSameUsers(group, {{0U, nullptr}, {1U, nullptr}});
    assert(ReadUsersFile(group.Path(1U)).value().users.at("reader").grants.empty());
    group.Crash(1U);
    group.ExpectClean(1U);
}

// The leadership ends while a change waits for its quorum. The entry is lost
// with the old leader, or the next one keeps it. The statement cannot know.
void ANewLeaderDecidesAChange() {
    for (const bool kept : {false, true}) {
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        const Server a(group.catalogs[0]);
        const Server b(group.catalogs[1]);
        const auto admin = a.Open("admin");
        const auto file = UsersFile(group.Path(0U));
        auto reply = std::async(std::launch::async, [&] { return a.Run(*admin, "GRANT READ ON t TO reader"); });
        group.AwaitPending(0U, 1U);
        assert(group[0].SyncLog());
        if (kept) {
            // B stores the entry, and its receipt is lost with the leader.
            const auto request = group[0].Request(Id("b")).value();
            assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
        }
        // The term start of B follows the entry, or takes its place.
        group.Elect(1U, 2U);
        assert(b.users->Find("reader")->grants.contains("t") == kept);
        assert(NamedUsers(group, 1U) == crypto::Sha256Of(UsersFile(group.Path(1U))));
        assert(UsersFile(group.Path(0U)) == file);
        group.CatchUp(1U, 0U);
        ExpectPart(reply.get(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
        ExpectSameUsers(group, {{0U, &a}, {1U, &b}});

        // The registry of A is free again, and A follows the next change.
        const auto next = b.Open("admin");
        Expect(group.Pump(1U, 2U, [&] { return b.Run(*next, "GRANT WRITE ON other TO reader"); }), "+OK\r\n");
        group.CatchUp(1U, 0U);
        ExpectSameUsers(group, {{0U, &a}, {1U, &b}});
        assert(a.users->Find("reader")->grants.contains("t") == kept);
        ExpectPart(a.Run(*admin, "REVOKE READ ON t FROM reader"), "reason=stale_term");
    }
}

// C gets a change of users and the record of the next term in one append. The
// record has the digest after the change, which C has not applied.
void ARecordBehindAChangeInOneAppend() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, "GRANT READ ON t TO reader"); }), "+OK\r\n");
    group.Elect(1U, 0U);
    const auto old = crypto::Sha256Of(UsersFile(group.Path(2U)));
    bool together = false;
    for (unsigned int i = 0U; i < 16U && !together; ++i) {
        const auto request = group[1].Request(Id("c")).value();
        const auto change = std::ranges::find_if(request.entries, IsDefinitionEntry);
        together = std::any_of(change, request.entries.end(), IsElectionEntry);
        if (together) {
            // The same change of other users continues no log of this group.
            auto other = request;
            auto& entry = other.entries.at(static_cast<std::size_t>(change - request.entries.begin()));
            auto definition = DecodeChangeEntry(entry.payload);
            definition.users->before[0] ^= 1U;
            entry.payload = EncodeChangeEntry(definition);
            const auto last = group[2].Status().last;
            assert(Throws([&] { (void)group[2].Receive(Id("b"), group[1].instance, other); }));
            assert(group[2].Status().last == last && group[2].Status().enabled);
        }
        const auto reply = group[2].Receive(Id("b"), group[1].instance, request);
        assert(!together || reply.accepted);
        group[1].Observe(Id("c"), request, reply);
    }
    assert(together && crypto::Sha256Of(UsersFile(group.Path(2U))) == old);
    // A restart checks the same chain from the file as it is.
    group.Crash(2U);
    group.CatchUp(1U, 2U);
    ExpectSameUsers(group, {{0U, nullptr}, {1U, nullptr}, {2U, nullptr}});
    group.ExpectClean(2U);
}

// A right that is given, taken and given again leaves the same file twice. Only
// the marker tells which changes are made, and that the last one is committed.
void ARestartFindsItsPlaceInTheLog() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    std::vector<Bytes> files;
    for (const char* const line : {"GRANT READ ON t TO reader", "REVOKE READ ON t FROM reader", "GRANT READ ON t TO reader"}) {
        Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }), "+OK\r\n");
        group.CatchUp(0U, 1U);
        files.push_back(UsersFile(group.Path(1U)));
    }
    assert(files[0] == files[2] && files[0] != files[1]);
    const auto made = group[1].Status().committed;
    auto reply = std::async(std::launch::async, [&] { return a.Run(*admin, "REVOKE READ ON t FROM reader"); });
    group.AwaitPending(0U, 1U);
    (void)group[0].SyncLog();
    const auto request = group[0].Request(Id("b")).value();
    assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
    // Nothing in the files of B says how far the log is committed.
    assert(group[1].Status().applied_durable < made.index && group[1].Status().committed == made);
    group.Crash(1U);
    assert(group[1].Status().committed == made && UsersFile(group.Path(1U)) == files[2]);
    group.Commit(0U, 2U);
    Expect(reply.get(), "+OK\r\n");
    group.CatchUp(0U, 1U);
    assert(UsersFile(group.Path(1U)) == files[1]);
}

// The log says which users a directory has. A start repeats the change that it
// began last, and it refuses every other file.
void ARestartRefusesOtherUsers() {
    for (const bool durable : {false, true}) {
        Cluster group;
        group.options.retain_bytes = 1U;
        group.Open(1U);
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        const Server a(group.catalogs[0]);
        const auto admin = a.Open("admin");
        std::vector<Bytes> files{UsersFile(group.Path(1U))};
        for (const char* const line : {"GRANT READ ON t TO reader", "GRANT READ ON other TO reader"}) {
            Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, line); }), "+OK\r\n");
            group.CatchUp(0U, 1U);
            files.push_back(UsersFile(group.Path(1U)));
        }
        // Then the entries are gone, and only the base of the log has a digest.
        if (durable) group.Writes(1U).MakeAppliedDurable();
        group.Kill(1U);
        const auto root = group.Path(1U);
        auto newer = DecodeUsers(files[2]);
        newer.users.at("reader").max_connections = 3U;
        const auto refused = [&](const Bytes& file) {
            AtomicWrite(root / kUsersFileName, file, true, true);
            assert(Throws([&] { group.Open(1U); }));
            assert(UsersFile(root) == file);
        };
        refused(files[0]);
        refused(EncodeUsers(newer));
        if (durable) {
            std::ostringstream report;
            assert(VerifyDataDirectory(root, report).errors != 0U);
            ExpectPart(report.str(), "chunkdb.users differs from the users that the log names");
            refused(files[1]);
            AtomicWrite(root / kUsersFileName, files[2], true, true);
        } else {
            // As after a crash between the marker and the file.
            AtomicWrite(root / kUsersFileName, files[1], true, true);
        }
        group.Open(1U);
        assert(UsersFile(root) == files[2]);
        Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, "REVOKE READ ON t FROM reader"); }), "+OK\r\n");
        group.CatchUp(0U, 1U);
        ExpectSameUsers(group, {{0U, &a}, {1U, nullptr}});
        group.ExpectClean(1U);
    }
}

// A group has no follower tables, a member recovers by a restart or a copy, and
// the data of a restored table does not go through the log.
void OnlyAStandaloneServerTakesThese() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session leader(group.catalogs[0]);
    Session follower(group.catalogs[1]);
    const auto last = group[0].Status().last;
    for (auto* const session : {&leader, &follower}) {
        for (const char* const line : {"RECOVER TABLE t", "PROMOTE TABLE t", "RESTORE TABLE t FROM 'snapshot' AS restored"})
            ExpectPart(session->Run(line), "reason=replication_fenced");
        ExpectPart(session->Run("APPLY $1", {std::string("x")}), "reason=replication_fenced");
        ExpectPart(session->Run("CREATE TABLE f (n u16) CHUNK 4 x 4 WITH follower = '0123456789abcdef0123456789abcdef'"),
            "reason=replication_fenced");
    }
    assert(group[0].Status().last == last && group.Writes(0U).Pending() == 0U);
}

// Statements that find nothing to do on A.
const std::vector<std::string>& Idle() {
    static const std::vector<std::string> lines{"REVOKE READ ON t FROM reader", "GRANT READ ON words TO reader",
        "DROP USER IF EXISTS nobody", "ALTER USER reader DROP OLD VERIFIER", "CREATE TABLE IF NOT EXISTS t (n u16) CHUNK 4 x 4",
        "DROP TABLE IF EXISTS nothing", "ALTER TABLE t DROP COLUMN IF EXISTS nothing", "SET BLOCK 0 0 IN t n = 1",
        "SET BLOCK 0 0 IN t n = 2 IF VERSION 0", "DELETE BLOCK 1 0 FROM t", "SET AREA 0 0 TO 0 0 IN t n = n",
        "COMPACT TOMBSTONES t BEFORE 1", "ENABLE FEATURE 'feed_slots'", "DROP SLOT IF EXISTS 'nothing' ON t"};
    return lines;
}

// A leader whose clock stands still does not know that B leads by now and has
// given the right. It answers no statement as done before a quorum has answered
// it, and here a member tells it of the later term.
void AnOldLeaderFindsNothingToDo() {
    for (const auto& line : Idle()) {
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        group.slow[0] = 1h;
        const Server a(group.catalogs[0]);
        const Server b(group.catalogs[1]);
        const auto old = a.Open("admin");
        group.Elect(1U, 2U);
        const auto next = b.Open("admin");
        Expect(group.Pump(1U, 2U, [&] { return b.Run(*next, "GRANT READ ON t TO reader"); }), "+OK\r\n");
        assert(group[0].Status().role == "leader" && group.Writes(0U).ServingTerm() != 0U);
        auto reply = std::async(std::launch::async, [&] { return a.Run(*old, line); });
        ReplicationWritesTestAccess::AwaitConfirming(group.Writes(0U));
        (void)group.Deliver(0U, 2U);
        ExpectPart(reply.get(), "INVALID_ARGUMENT reason=stale_term");
        assert(b.users->Find("reader")->grants.contains("t"));
    }
}

// Alone it gives up at the wait limit. With a quorum the same statements answer
// as on a standalone server and leave no entry.
void NothingToDoNeedsAQuorum() {
    Cluster group;
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const auto last = group[0].Status().last;
    {
        const Server a(group.catalogs[0]);
        const auto admin = a.Open("admin");
        for (const auto& line : Idle()) ExpectPart(a.Run(*admin, line), "INVALID_ARGUMENT reason=no_quorum");
    }
    group.options.quorum_timeout = 60s;
    group.Crash(0U);
    group.Elect(0U, 1U);
    const auto begun = group[0].Status().last;
    assert(begun.index == last.index + 1U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    for (const auto& line : Idle()) {
        const auto reply = group.Pump(0U, 1U, [&] { return a.Run(*admin, line); });
        if (reply.starts_with('-')) ExpectPart(reply, "VERSION_MISMATCH");
    }
    assert(group[0].Status().last == begun && group.Writes(0U).Confirming() == 0U);

    // An answer to a request from before the statement proves nothing.
    const auto early = group[0].Request(Id("b")).value();
    auto reply = std::async(std::launch::async, [&] { return a.Run(*admin, "DROP USER IF EXISTS nobody"); });
    ReplicationWritesTestAccess::AwaitConfirming(group.Writes(0U));
    const auto confirmed = group[0].Progress().reads;
    const auto receipt = group[1].Receive(Id("a"), group[0].instance, early);
    assert(receipt.accepted);
    group[0].Observe(Id("b"), early, receipt);
    assert(group[0].Progress().reads == confirmed && group.Writes(0U).Confirming() == 1U);
    assert(group.Deliver(0U, 1U) && group[0].Progress().reads == confirmed + 1U);
    Expect(reply.get(), "+OK\r\n");
}

// A change of users has the position of its entry, and a statement that finds
// nothing to do has one that covers what it found.
void ChangesOfUsersHavePositions() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const Server a(group.catalogs[0]);
    const Server c(group.catalogs[2]);
    const auto admin = a.Open("admin");
    admin->hello_options.positions = true;
    const auto run = [&](const std::string& line) {
        const auto reply = group.Pump(0U, 1U, [&] { return a.Run(*admin, line); });
        assert(reply.starts_with("|2\r\n$8\r\nposition\r\n$") && reply.ends_with("\r\n+OK\r\n"));
        const auto start = reply.find("\r\n", reply.find("position\r\n") + 10U) + 2U;
        return reply.substr(start, reply.find("\r\n", start) - start);
    };
    const auto reader = c.Open("reader");
    ExpectPart(c.Run(*reader, "GET BLOCK 0 0 FROM t"), "NO_TABLE");
    const auto granted = run("GRANT READ ON t TO reader");
    const auto last = group[0].Status().last;
    assert(granted == FormatReadPosition({kTestGroupId, last}));
    // No entry, and the same state.
    for (const auto* line : {"GRANT READ ON t TO reader", "DROP USER IF EXISTS nobody", "DROP TABLE IF EXISTS nothing"})
        assert(run(line) == granted);
    assert(group[0].Status().last == last);
    const auto line = [&](const std::string& within) {
        return "AFTER POSITION '" + granted + "' WITHIN " + within + " GET BLOCK 0 0 FROM t";
    };
    ExpectPart(c.Run(*reader, line("0")), "reason=position_timeout");
    group.CatchUp(0U, 2U);
    Expect(c.Run(*reader, line("0")), Row(1U));
}

// A write waits for the chunk of another one, and the right to it goes
// meanwhile. The change of the user comes first in the log and is acknowledged
// before the chunk is free, so the write must not follow it.
void AWaitingWriteLosesItsRight() {
    const auto form = [](const std::string& reply) {
        const auto start = reply.find("\r\n") + 2U;
        assert(reply.starts_with('$'));
        return reply.substr(start, reply.size() - start - 2U);
    };
    for (const bool dropped : {false, true}) {
        Cluster group;
        group.Elect(0U, 1U);
        const Server a(group.catalogs[0]);
        const auto admin = a.Open("admin");
        const auto writer = a.Open("admin");
        const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
            Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, line, parameters); }), "+OK\r\n");
        };
        // The applying thread takes the next entry once the change is over.
        group.Writes(0U).SetEntryHookForTests([&](DirectoryLogPosition) { group.Writes(0U).AwaitTableChange(); });
        std::uint64_t value = 1U;
        for (const std::string line : {"SET BLOCK 0 0 IN t n = 60000", "DELETE BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = n + 1",
                 "SET BLOCKS 0 0 TO 1 1 IN t n = 60000", "SET CHUNK 0 0 IN t $1", "SET CHUNKS IN t (0 0 $1)", "COMMIT"}) {
            run("CREATE USER bot VERIFIER $1", {Verifier("bot")});
            run("GRANT WRITE ON t TO bot");
            run("GRANT WRITE ON other TO bot");
            const auto bot = a.Open("bot", "bot");
            Parameters parameters;
            if (line.find("$1") != std::string::npos) parameters.push_back(form(a.Run(*bot, "GET CHUNK 0 0 FROM t")));
            if (line == "COMMIT") {
                Expect(a.Run(*bot, "BEGIN"), "+OK\r\n");
                // The same chunk, but no conflict.
                Expect(a.Run(*bot, "SET BLOCK 1 0 IN t n = 60000"), "_\r\n");
                Expect(a.Run(*bot, "SET BLOCK 0 0 IN other n = 60000"), "_\r\n");
            }
            const auto change = std::async(std::launch::async,
                [&] { return a.Run(*admin, dropped ? "DROP USER bot" : "REVOKE WRITE ON t FROM bot"); });
            group.AwaitPending(0U, 1U);
            ++value;
            const auto first = std::async(std::launch::async,
                [&] { return a.Run(*writer, "SET BLOCK 0 0 IN t n = " + std::to_string(value)); });
            group.AwaitPending(0U, 2U);
            const auto last = group[0].Status().last;
            auto late = std::async(std::launch::async, [&] { return a.Run(*bot, line, parameters); });
            ReplicationWritesTestAccess::AwaitClaims(group.Writes(0U), 2U);
            group.Pump(0U, 1U, [&] {
                change.wait();
                first.wait();
                late.wait();
                return true;
            });
            // As before its wait: without any right the table is not named.
            ExpectPart(late.get(), dropped ? "NO_TABLE" : "PERMISSION_DENIED");
            assert(group[0].Status().last == last && !ReplicationWritesTestAccess::AnyClaim(group.Writes(0U)));
            Expect(a.Run(*admin, "GET BLOCK 0 0 FROM t"), Row(value));
            Expect(a.Run(*admin, "GET BLOCK 0 0 FROM other"), "_\r\n");
            if (!dropped) run("DROP USER bot");
        }
        group.Writes(0U).SetEntryHookForTests({});
    }
}

// A compaction first collects empty chunks with an entry of its own. The right
// can go between that one and the entry of the compaction.
void ACompactionLosesItsRight() {
    Cluster group;
    group.Elect(0U, 1U);
    const Server a(group.catalogs[0]);
    const auto admin = a.Open("admin");
    const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
        return group.Pump(0U, 1U, [&] { return a.Run(*admin, line, parameters); });
    };
    Expect(run("CREATE USER bot VERIFIER $1", {Verifier("bot")}), "+OK\r\n");
    Expect(run("GRANT ADMIN ON t TO bot"), "+OK\r\n");
    (void)Revision(run("SET BLOCK 40 0 IN t n = 3"));
    (void)Revision(run("DELETE BLOCK 40 0 FROM t"));
    const auto bot = a.Open("bot", "bot");
    group.Writes(0U).SetEntryHookForTests([&](DirectoryLogPosition) { group.Writes(0U).AwaitTableChange(); });
    auto change = std::async(std::launch::async, [&] { return a.Run(*admin, "REVOKE ADMIN ON t FROM bot"); });
    group.AwaitPending(0U, 1U);
    auto late = std::async(std::launch::async, [&] { return a.Run(*bot, "COMPACT TOMBSTONES t BEFORE 18446744073709551615"); });
    group.AwaitPending(0U, 2U);
    const auto last = group[0].Status().last;
    group.Pump(0U, 1U, [&] {
        change.wait();
        late.wait();
        return true;
    });
    Expect(change.get(), "+OK\r\n");
    ExpectPart(late.get(), "PERMISSION_DENIED");
    assert(group[0].Status().last == last);
    group.Writes(0U).SetEntryHookForTests({});
    // The table is open again.
    (void)Revision(run("SET BLOCK 40 0 IN t n = 4"));
}

// Stops a copy or a backup after its cut, until the test lets it go.
class HeldCopy final : public BackupTestHook {
  public:
    explicit HeldCopy(TableCatalog& catalog) : catalog_(catalog) { catalog_.SetBackupHookForTests(this); }
    ~HeldCopy() override { catalog_.SetBackupHookForTests(nullptr); }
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

// Users change while a copy and a backup link their files. Both have the users
// of their cut. The member that installs the copy serves them at once and gets
// the later change from the log.
void ACopyHasTheUsersOfItsCut() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    const Server a(group.catalogs[0]);
    const Server c(group.catalogs[2]);
    const auto admin = a.Open("admin");
    const auto kept = c.Open("admin");
    const auto reader = c.Open("reader");
    const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
        Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, line, parameters); }), "+OK\r\n");
    };
    run("DROP USER reader");
    run("CREATE USER reader VERIFIER $1", {Verifier("another")});
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    const auto wanted = group[2].WantedDirectory().value();

    const auto held_copy = [&](const std::function<void()>& copy, const std::string& change) {
        HeldCopy held(*group.catalogs[0]);
        auto copying = std::async(std::launch::async, copy);
        held.Wait();
        const auto cut = a.users->Snapshot();
        run(change);
        held.Release();
        copying.get();
        assert(a.users->Snapshot() != cut);
        return cut;
    };
    const auto backup = std::filesystem::canonical(group.temp.path()) / "backup";
    const auto saved = held_copy([&] {
        BackupOptions options;
        options.users = a.users.get();
        (void)group.catalogs[0]->BackupTo(backup, options);
    }, "GRANT READ ON t TO reader");
    assert(ReadUsersFile(backup).value() == saved);
    const auto cut = held_copy([&] { group.Writes(0U).MakeCopy(); }, "GRANT READ ON other TO reader");

    PeerSession peer(group, 0U);
    const ReplicationQuery query = [&](std::string_view statement) { return peer.Query(statement); };
    auto observed = wanted.position.index;
    auto snapshot = ReceiveReplicationSnapshot(*group.Group(2U).membership, query, wanted.term, observed);
    assert(DecodeUsers(snapshot.users) == cut);
    group.catalogs[2]->InstallElectionDirectory(wanted, snapshot,
        [&](const ReplicationTree& tree, const TableNamespace& names) { StageTreeFromPeer(group.Path(2U), query, tree, names); });
    assert(c.users->Snapshot() == cut && UsersFile(group.Path(2U)) == EncodeUsers(cut));
    // The session of admin goes on. The other user of the name gets nothing
    // from the session of the one before.
    assert(c.Run(*kept, "SHOW USERS").starts_with('*'));
    ExpectPart(c.Run(*reader, "GET BLOCK 0 0 FROM t"), "AUTH_REQUIRED reason=user_dropped");
    const auto later = c.Open("reader", "another");
    Expect(c.Run(*later, "GET BLOCK 0 0 FROM t"), Row(1U));
    ExpectPart(c.Run(*later, "GET BLOCK 0 0 FROM other"), "NO_TABLE");
    group.CatchUp(0U, 2U);
    ExpectSameUsers(group, {{0U, &a}, {2U, &c}});
    Expect(c.Run(*later, "GET BLOCK 0 0 FROM other"), "_\r\n");

    // C can lead with these users.
    group.Elect(2U, 1U);
    const auto next = c.Open("admin");
    Expect(group.Pump(2U, 1U, [&] { return c.Run(*next, "DROP USER reader"); }), "+OK\r\n");
    group.CatchUp(2U, 0U);
    ExpectSameUsers(group, {{0U, &a}, {2U, &c}});
}

// One statement, the points inside its change, and whether a directory has it.
struct Change {
    const char* statement;
    std::vector<const char*> points;
    std::function<bool(const std::filesystem::path&)> made;
};

std::vector<Change> Changes() {
    const auto reader = [](const std::filesystem::path& root) { return ReadUsersFile(root).value().users.at("reader"); };
    std::vector<Change> changes;
    changes.push_back({"GRANT READ ON t TO reader", {kBeforeMarker, kAfterMarker, kBeforeUsers, kAfterUsers},
        [=](const std::filesystem::path& root) { return reader(root).grants.contains("t"); }});
    changes.push_back({"DROP TABLE words", {kBeforeMarker, kAfterMarker, kTableMoved, kBeforeUsers, kAfterUsers},
        [=](const std::filesystem::path& root) {
            const bool dropped = !std::filesystem::exists(root / "tables" / "words");
            // The start ends with both or with neither.
            assert(dropped == reader(root).grants.empty());
            return dropped;
        }});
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
void Serve(const TableCatalog& catalog) {
    const auto& group = *catalog.replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
}

int LeaderChild(const std::filesystem::path& root, const char* statement, const char* point) {
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    const Server server(catalog);
    Serve(*catalog);
    const auto admin = server.Open("admin");
    txn_test::ScopedEnv failpoint(point, "1");
    (void)server.Run(*admin, statement);
    return 3;
}

// The same on B, which follows. The parent finds its directory in `out`.
int FollowerChild(const std::filesystem::path& out, const char* statement, const char* point) {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const Server a(group.catalogs[0]);
    const Server b(group.catalogs[1]);
    const auto admin = a.Open("admin");
    Expect(group.Pump(0U, 1U, [&] { return a.Run(*admin, statement); }), "+OK\r\n");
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

void ExpectVerified(const std::filesystem::path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
}

void LeaderCrashBoundaries(const std::string& executable) {
    Cluster group(1U);
    group.catalogs[0].reset();
    const auto root = group.temp.path() / "crashed";
    for (const auto& change : Changes()) {
        for (const char* const point : change.points) {
            std::filesystem::remove_all(root);
            CopyDirectory(group.Path(0U), root);
            ExpectCrash(executable, {"--leader-child", root.string(), change.statement, point});
            ExpectVerified(root);
            {
                const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
                if (point != kBeforeMarker) assert(change.made(root));
                // The only voter has the entry, so its next term keeps it.
                const Server server(catalog);
                Serve(*catalog);
                assert(change.made(root) && server.users->Snapshot() == ReadUsersFile(root).value());
                const auto admin = server.Open("admin");
                Expect(server.Run(*admin, "GRANT WRITE ON other TO reader"), "+OK\r\n");
            }
            ExpectVerified(root);
        }
    }
}

void FollowerCrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-users"};
    const auto out = temp.path() / "directory";
    for (const auto& change : Changes()) {
        for (const char* const point : change.points) {
            ExpectCrash(executable, {"--follower-child", out.string(), change.statement, point});
            std::string directory;
            std::getline(std::ifstream(out), directory);
            const std::filesystem::path root(directory);
            ExpectVerified(root);
            // The start stops at each later point too, and the next one goes on.
            if (point != kBeforeMarker) {
                const auto at = std::ranges::find(change.points, point);
                for (auto later = std::next(at); later != change.points.end(); ++later) {
                    ExpectCrash(executable, {"--open-child", directory, *later});
                    ExpectVerified(root);
                    // The file of the users is the last part.
                    if (*later == kAfterUsers) break;
                }
            }
            for (unsigned int i = 0U; i < 2U; ++i) {
                (void)std::make_shared<TableCatalog>(SingleConfig(root));
                assert(change.made(root) == (point != kBeforeMarker));
                ExpectVerified(root);
            }
            std::filesystem::remove_all(root.parent_path());
        }
    }
}

// A session of a user who was dropped, and perhaps created again, while its WATCH
// ran does not become the owner of the slot. The new user of the name can.
void ADroppedUserBecomesNoOwner() {
    struct Replace final : CommandEngineTestHook {
        std::function<void()> call;
        void Run(Point point, std::string_view) override {
            if (point == Point::kBeforeSlotOwnerBind && call) std::exchange(call, nullptr)();
        }
    };
    const auto check = [](const Server& server, const std::function<std::string(const std::function<std::string()>&)>& pump) {
        const auto admin = server.Open("admin");
        const auto run = [&](const std::string& line) { Expect(pump([&] { return server.Run(*admin, line); }), "+OK\r\n"); };
        const auto table = server.catalog->Require("words");
        Replace hook;
        for (const bool again : {false, true}) {
            const auto reader = server.Open("reader");
            hook.call = [&] {
                // On the thread of the WATCH, which holds nothing yet.
                Expect(server.Run(*admin, "DROP USER reader"), "+OK\r\n");
                if (!again) return;
                Expect(server.Run(*admin, "CREATE USER reader VERIFIER '" + Verifier("secret") + "'"), "+OK\r\n");
                Expect(server.Run(*admin, "GRANT READ ON words TO reader"), "+OK\r\n");
            };
            server.engine->SetHookForTests(&hook);
            ExpectPart(pump([&] { return server.Run(*reader, "WATCH words SLOT 's'"); }), "AUTH_REQUIRED reason=user_dropped");
            server.engine->SetHookForTests(nullptr);
            assert(!hook.call && !table->ListFeedSlots(true).front().owner);
            if (again) continue;
            run("CREATE USER reader VERIFIER '" + Verifier("secret") + "'");
            run("GRANT READ ON words TO reader");
        }
        const auto reader = server.Open("reader");
        const auto reply = pump([&] { return server.Run(*reader, "WATCH words SLOT 's'"); });
        if (!reply.starts_with('%')) Expect(reply, "an open watch");
        assert(table->ListFeedSlots(true).front().owner == "reader");
    };
    {
        Cluster group(3U, 0U, {"CREATE SLOT 's' ON words"});
        group.Elect(0U, 1U);
        const Server server(group.catalogs[0]);
        check(server, [&](const auto& call) { return group.Pump(0U, 1U, call); });
        group.CatchUp(0U, 1U);
        assert(group.catalogs[1]->Require("words")->ListFeedSlots(true).front().owner == "reader");
    }
    const test::ScopedTempDir temp{"chunkdb-standalone-owner"};
    CatalogConfig config;
    config.data_dir = temp.path();
    const auto catalog = std::make_shared<TableCatalog>(config);
    {
        Session seed(catalog);
        Expect(seed.Run("CREATE TABLE words (n u16) CHUNK 4 x 4"), "+OK\r\n");
        Expect(seed.Run("CREATE SLOT 's' ON words"), "+OK\r\n");
        const auto verifier = scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations);
        UserRegistry users(temp.path(), std::make_pair(std::string("admin"), verifier), std::array<std::uint8_t, 32>{});
        users.Create("reader", verifier, false);
        users.Grant("reader", "words", Right::kRead);
    }
    check(Server(catalog), [](const auto& call) { return call(); });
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
    StatementsReachEveryMember();
    AUserChangesTheOwnPassword();
    ConcurrentChangesFollowEachOther();
    ADropTakesTheGrantsOfItsTable();
    MembersWithoutLoginsKeepTheFile();
    ANewLeaderDecidesAChange();
    ARecordBehindAChangeInOneAppend();
    ARestartFindsItsPlaceInTheLog();
    ARestartRefusesOtherUsers();
    OnlyAStandaloneServerTakesThese();
    AnOldLeaderFindsNothingToDo();
    NothingToDoNeedsAQuorum();
    ChangesOfUsersHavePositions();
    AWaitingWriteLosesItsRight();
    ACompactionLosesItsRight();
    ACopyHasTheUsersOfItsCut();
    ADroppedUserBecomesNoOwner();
    return 0;
}
