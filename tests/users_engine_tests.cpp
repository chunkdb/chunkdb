// Users through the engine (docs/design/USERS_DESIGN.md): SCRAM-SHA-256 login in
// HELLO, the user statements, and the right every statement needs.

#include <algorithm>
#include <cassert>
#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <barrier>
#include <thread>
#include <cstdio>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <filesystem>

#ifndef _WIN32
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "catalog_test_utils.hpp"
#include "wait_test_utils.hpp"
#include "checkpoint.hpp"
#include "audit_log.hpp"
#include "scram.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"

namespace {

using chunkdb::CommandEngine;
using chunkdb::SessionState;
using Parameters = std::vector<std::optional<std::string>>;

bool Contains(const std::string& text, const std::string& part) {
    return text.find(part) != std::string::npos;
}

void ExpectReply(const std::string& reply, const std::string& want) {
    if (reply != want) {
        std::fprintf(stderr, "expected '%s', got '%s'\n", want.c_str(), reply.c_str());
        assert(false);
    }
}

void ExpectError(const std::string& reply, const std::string& part) {
    const auto space = part.find(' ');
    const auto code = part.substr(0, space);
    constexpr std::string_view known_codes[] = {
        "PROTOCOL", "AUTH_REQUIRED", "AUTH_FAILED", "SYNTAX", "UNKNOWN_COMMAND",
        "INVALID_ARGUMENT", "OUT_OF_RANGE", "NO_TABLE", "PERMISSION_DENIED", "TABLE_EXISTS",
        "VERSION_MISMATCH", "SCHEMA_MISMATCH", "CONFLICT", "MIGRATION_MISMATCH", "SLOT_BUSY",
        "SLOT_LOST", "BUSY", "INTERNAL", "OUTCOME_UNKNOWN", "DISK_FULL", "RATE_LIMITED"};
    const bool has_code = std::find(std::begin(known_codes), std::end(known_codes), code) != std::end(known_codes);
    const bool matches = has_code
        ? reply.starts_with("-ERR " + code + " ") &&
          (space == std::string::npos || Contains(reply, part.substr(space + 1U)))
        : Contains(reply, part);
    if (reply.rfind("-ERR ", 0) != 0 || !matches) {
        std::fprintf(stderr, "expected an error with '%s', got '%s'\n", part.c_str(), reply.c_str());
        assert(false);
    }
}

std::string VerifierText(const std::string& password) {
    return chunkdb::scram::FormatVerifier(
        chunkdb::scram::MakeVerifier(password, chunkdb::crypto::RandomBytes(16), chunkdb::scram::kMinIterations));
}

struct Server {
    chunkdb::test::ScopedTempDir dir{"chunkdb-users-engine"};
    std::shared_ptr<chunkdb::TableCatalog> catalog;
    std::shared_ptr<chunkdb::UserRegistry> users;
    std::unique_ptr<CommandEngine> engine;

    explicit Server(bool require_auth = true, bool require_channel_binding = false, std::filesystem::path backup_dir = {}) {
        chunkdb::CatalogConfig config;
        config.data_dir = dir.path();
        catalog = std::make_shared<chunkdb::TableCatalog>(config);
        (void)chunkdb::test::CreateBitsTable(*catalog, chunkdb::GeometryConfig{});
        if (require_auth) {
            users = std::make_shared<chunkdb::UserRegistry>(
                dir.path(),
                std::make_pair(
                    std::string("admin"),
                    chunkdb::scram::MakeVerifier("secret", chunkdb::crypto::RandomBytes(16), chunkdb::scram::kMinIterations)),
                std::array<std::uint8_t, 32>{7});
        }
        engine = std::make_unique<CommandEngine>(
            chunkdb::EngineConfig{
                .require_auth = require_auth,
                .backup_dir = std::move(backup_dir),
                .users = users,
                .max_auth_failures = 5,
                .require_channel_binding = require_channel_binding,
                .txn_max_duration = chunkdb::txn_test::kTxnDuration,
            },
            catalog);
    }

    std::string Run(SessionState& session, const std::string& line, const Parameters& parameters = {}) {
        return engine->Execute(session, line + "\r\n", parameters);
    }

    // HELLO 3 USER and AUTH; the final reply, after checking the server's
    // signature when the login succeeds. With a `binding_type` the login is
    // bound to `binding_data`, what the client sees of its connection.
    std::string Login(
        SessionState& session,
        const std::string& user,
        const std::string& password,
        std::string_view binding_type = {},
        std::span<const std::uint8_t> binding_data = {}) {
        const auto login = chunkdb::scram::StartClientLogin(user, chunkdb::scram::NewNonce(), binding_type);
        const std::string first = Run(session, "HELLO 3 USER " + user + " $1", Parameters{login.first});
        if (first.rfind("+SCRAM ", 0) != 0) {
            return first;
        }
        const std::string server_first = first.substr(7, first.size() - 9);
        const auto final_message = chunkdb::scram::FinishClientLogin(login, password, server_first, binding_data);
        const std::string reply = Run(session, "AUTH $1", Parameters{final_message.message});
        if (reply.rfind("%15\r\n", 0) == 0) {
            assert(Contains(
                reply,
                "$16\r\nserver_signature\r\n$" + std::to_string(final_message.server_signature.size()) + "\r\n" +
                    final_message.server_signature + "\r\n"));
        }
        return reply;
    }

    SessionState LoggedIn(const std::string& user, const std::string& password) {
        SessionState session;
        const std::string reply = Login(session, user, password);
        assert(reply.rfind("%15\r\n", 0) == 0 && session.greeted && session.user == user);
        return session;
    }
};

// The challenge for an unknown user has the iteration count and salt length
// of the users that exist.
void TestUnknownUserChallengeShape() {
    Server server;
    server.users->SetVerifier("admin", chunkdb::scram::MakeVerifier("secret", chunkdb::crypto::RandomBytes(32), 5000U));
    const auto challenge = [&](const std::string& user) {
        SessionState session;
        const auto login = chunkdb::scram::StartClientLogin(user, chunkdb::scram::NewNonce());
        const std::string first = server.Run(session, "HELLO 3 USER " + user + " $1", Parameters{login.first});
        assert(first.rfind("+SCRAM ", 0) == 0);
        const auto salt = first.find(",s="), iterations = first.find(",i=");
        assert(salt != std::string::npos && iterations != std::string::npos);
        return std::make_pair(first.substr(iterations), iterations - salt);
    };
    assert(challenge("ghost") == challenge("admin"));
    assert(challenge("ghost").first == ",i=5000\r\n");
}

void TestLogin() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    ExpectError(server.Run(admin, "HELLO 3"), "PROTOCOL reason=protocol HELLO was already sent");

    SessionState wrong;
    ExpectReply(server.Login(wrong, "admin", "Secret"), "-ERR AUTH_FAILED reason=auth_failed invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password\r\n");
    assert(!wrong.greeted);
    SessionState ghost;
    ExpectReply(server.Login(ghost, "ghost", "secret"), "-ERR AUTH_FAILED reason=auth_failed invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password\r\n");

    SessionState anonymous;
    ExpectError(server.Run(anonymous, "HELLO 3"), "AUTH_REQUIRED reason=auth_required log in with a user name and password");
    SessionState token;
    ExpectError(server.Run(token, "HELLO 3 AUTH secret"), "SYNTAX column");
    SessionState early;
    ExpectError(server.Run(early, "AUTH $1", Parameters{std::string("c=biws,r=x,p=AAAA")}), "PROTOCOL AUTH follows HELLO 3 USER");
    assert(early.close_after_reply);
    SessionState authzid;
    ExpectError(server.Run(authzid, "HELLO 3 USER admin $1", Parameters{std::string("n,a=bot,n=admin,r=abc")}), "INVALID_ARGUMENT");
    SessionState other_name;
    ExpectError(
        server.Run(other_name, "HELLO 3 USER admin $1", Parameters{std::string("n,,n=bot,r=abc")}),
        "names another user than HELLO");

    // Before HELLO SCRAM is bounded; other parameter frames drain opaquely.
    SessionState fresh;
    const auto hello_plan = server.engine->PlanPayload(fresh, "HELLO 3 USER admin $1\r\n");
    assert(hello_plan.plan == CommandEngine::PayloadPlan::kParameters && hello_plan.parameter_limits.size() == 1);
    assert(server.engine->PlanPayload(fresh, "AUTH $1\r\n").plan == CommandEngine::PayloadPlan::kParameters);
    assert(server.engine->PlanPayload(fresh, "SET BLOCK 0 0 IN default bits = $1\r\n").plan == CommandEngine::PayloadPlan::kDiscard);

    // A statement before logging in closes the connection.
    SessionState idle;
    ExpectError(server.Run(idle, "GET BLOCK 0 0 FROM default"), "PROTOCOL expected HELLO 3");
    assert(idle.close_after_reply);
}

// A right proof made against credentials that changed before AUTH: a new
// verifier or a new incarnation fails like a wrong password, and a verifier
// changed and changed back is a stale login that counts no failure.
void TestStaleAuthenticationProofs() {
    enum class Change { kReplace, kRecreate, kRestore };
    for (const auto change : {Change::kReplace, Change::kRecreate, Change::kRestore}) {
        Server server;
        const auto verifier = chunkdb::scram::MakeVerifier("original", std::vector<std::uint8_t>(16U, 7U), chunkdb::scram::kMinIterations);
        const auto replacement = chunkdb::scram::MakeVerifier("replacement", std::vector<std::uint8_t>(16U, 8U), chunkdb::scram::kMinIterations);
        server.users->Create("bot", verifier, false);
        SessionState session;
        const auto client = chunkdb::scram::StartClientLogin("bot", chunkdb::scram::NewNonce());
        const auto first = server.Run(session, "HELLO 3 USER bot $1", Parameters{client.first});
        assert(first.starts_with("+SCRAM "));
        const auto final = chunkdb::scram::FinishClientLogin(client, "original", first.substr(7, first.size() - 9));
        if (change == Change::kRecreate) {
            server.users->Drop("bot");
            server.users->Create("bot", verifier, false);
        } else {
            server.users->SetVerifier("bot", replacement);
            if (change == Change::kRestore) server.users->SetVerifier("bot", verifier);
        }
        const auto reply = server.Run(session, "AUTH $1", Parameters{final.message});
        if (change == Change::kRestore) {
            ExpectError(reply, "AUTH_FAILED reason=stale_login");
            assert(session.failed_auth_attempts == 0U);
        } else {
            ExpectError(reply, "AUTH_FAILED reason=auth_failed");
            assert(session.failed_auth_attempts == 1U);
        }
        assert(!session.greeted && !session.authenticated && !session.user_ticket);
        assert(server.users->AuthenticationSnapshot("bot")->state->connections == 0U);
    }
}

void TestUserLimitStatementsAndAdmissionHook() {
    Server server;
    auto admin = server.LoggedIn("admin", "secret");
    server.users->Create("bot", chunkdb::scram::MakeVerifier("secret", std::vector<std::uint8_t>(16U, 7U), chunkdb::scram::kMinIterations), false);
    server.users->Grant("bot", "default", chunkdb::Right::kRead);
    ExpectReply(server.Run(admin, "ALTER USER bot LIMIT max_connections = 1"), "+OK\r\n");
    auto bot = server.LoggedIn("bot", "secret");
    assert(bot.user_ticket && bot.user_incarnation != 0U);
    SessionState refused;
    ExpectError(server.Login(refused, "bot", "secret"), "RATE_LIMITED reason=max_connections");
    assert(!refused.greeted && !refused.user_ticket && refused.failed_auth_attempts == 0U);
    ExpectReply(server.Run(bot, "BEGIN"), "+OK\r\n");
    auto* transaction = bot.transaction.get();
    server.users->SetLimits("bot", std::nullopt, 1U);
    {
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_USER_ADMISSION_HISTORY_ALLOC_FAIL_ONCE", "1");
        ExpectError(server.Run(bot, "PING"), "BUSY reason=user_admission_memory");
        assert(bot.transaction.get() == transaction);
    }
    assert(!server.engine->AdmitUserStatement(bot, "PING"));
    const auto limited = server.engine->AdmitUserStatement(bot, "SET BLOCK 0 0 IN default bits = b'1000'");
    assert(limited && limited->starts_with("-ERR RATE_LIMITED reason=statements_per_sec "));
    assert(bot.transaction.get() == transaction);
    for (const auto line : {"CANCEL 1", "kill connection 1", " \tROLLBACK\t", "cancel\t1"})
        assert(!server.engine->AdmitUserStatement(bot, line));
    ExpectReply(server.Run(bot, "ROLLBACK"), "+OK\r\n");
    server.users->SetLimits("bot", std::nullopt, 0U);
    ExpectError(server.Run(bot, "ALTER USER bot LIMIT max_connections = 4"), "PERMISSION_DENIED");
    const auto before = server.users->Snapshot();
    ExpectError(server.Run(admin, "ALTER USER bot LIMIT max_connections = 0, max_connections = 2"), "SYNTAX");
    assert(server.users->Snapshot() == before);
    const auto old_incarnation = bot.user_incarnation;
    server.users->Drop("bot");
    server.users->Create("bot", chunkdb::scram::MakeVerifier("secret", std::vector<std::uint8_t>(16U, 7U), chunkdb::scram::kMinIterations), false);
    server.users->Grant("bot", "default", chunkdb::Right::kAdmin);
    const auto stale = server.Run(bot, "GET BLOCK 0 0 FROM default");
    assert(stale.starts_with("-ERR AUTH_REQUIRED reason=user_dropped ") && bot.close_after_reply);
    auto replacement = server.LoggedIn("bot", "secret");
    assert(replacement.user_incarnation > old_incarnation);
    ExpectReply(server.Run(replacement, "GET BLOCK 0 0 FROM default"), "_\r\n");
}

void TestRights() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE TABLE world (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE TABLE other (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE SLOT 'consumer' ON world"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE SLOT 'hidden' ON other"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("hunter2")}), "+OK\r\n");
    ExpectError(server.Run(admin, "CREATE USER bot2 VERIFIER 'pencil'"), "INVALID_ARGUMENT a verifier is SCRAM-SHA-256$");

    SessionState bot = server.LoggedIn("bot", "hunter2");
    // No right at all: the tables read as absent.
    ExpectError(server.Run(bot, "GET BLOCK 0 0 FROM world"), "NO_TABLE table 'world' does not exist");
    // EXPLAIN needs the rights of the read it explains.
    const std::string explained[] = {"GET AREA 0 0 TO 1 1 FROM world", "GET BLOCKS FROM world WHERE EXISTS ALLOW SCAN",
        "SCAN CHUNKS FROM world", "AGGREGATE CHUNK 0 0 FROM world COUNT(*)"};
    for (const auto& read : explained) {
        const auto refused = server.Run(bot, "EXPLAIN " + read);
        ExpectError(refused, "NO_TABLE table 'world' does not exist");
        assert(refused == server.Run(bot, read));
    }
    ExpectReply(server.Run(bot, "SHOW TABLES"), "*0\r\n");
    ExpectReply(server.Run(bot, "SHOW SLOTS"), "*0\r\n");
    ExpectError(server.Run(bot, "SHOW SLOTS ON world"), "NO_TABLE");
    ExpectError(server.Run(bot, "CREATE SLOT 'mine' ON world"), "NO_TABLE");
    const auto hidden = server.engine->PlanPayload(bot, "SET BLOCK 0 0 IN world bits = $1\r\n");
    assert(hidden.plan == CommandEngine::PayloadPlan::kDiscard && Contains(hidden.reject_response, "NO_TABLE"));

    ExpectReply(server.Run(admin, "GRANT READ ON world TO bot"), "+OK\r\n");
    ExpectReply(server.Run(bot, "GET BLOCK 0 0 FROM world"), "_\r\n");
    for (const auto& read : explained) assert(server.Run(bot, "EXPLAIN " + read).starts_with("%9\r\n"));
    ExpectReply(server.Run(bot, "SHOW TABLES"), "*1\r\n$5\r\nworld\r\n");
    const auto visible_slots = server.Run(bot, "SHOW SLOTS");
    assert(visible_slots.starts_with("*1\r\n") && Contains(visible_slots, "consumer") && !Contains(visible_slots, "hidden"));
    assert(server.Run(bot, "SHOW SLOTS ON world") == visible_slots);
    ExpectError(server.Run(bot, "CREATE SLOT 'mine' ON world"), "PERMISSION_DENIED ADMIN on world");
    ExpectError(server.Run(bot, "DROP SLOT 'consumer' ON world"), "PERMISSION_DENIED ADMIN on world");
    assert(server.Run(bot, "DESCRIBE world").rfind("%10\r\n", 0) == 0);
    const auto scan = server.Run(bot, "SCAN CHUNKS FROM world");
    assert(scan.starts_with("%5\r\n$6\r\nchunks\r\n*0\r\n$4\r\nmore\r\n#f\r\n$5\r\nepoch\r\n$32\r\n"));
    assert(scan.ends_with("\r\n$8\r\nposition\r\n:0\r\n$23\r\nretained_deletion_floor\r\n:0\r\n"));
    ExpectError(server.Run(bot, "SET BLOCK 0 0 IN world bits = b'1010'"), "PERMISSION_DENIED WRITE on world");
    ExpectError(server.Run(bot, "SET BLOCK 0 0 IN world bits = b'1010'"), "ask an administrator to grant this right");
    ExpectError(server.Run(bot, "FLUSH WAL"), "PERMISSION_DENIED WRITE on a table");

    ExpectReply(server.Run(admin, "GRANT WRITE ON world TO bot"), "+OK\r\n");
    assert(server.Run(bot, "SET BLOCK 0 0 IN world bits = b'1010'").rfind(":", 0) == 0);
    assert(server.Run(bot, "DELETE BLOCK 0 0 FROM world").rfind(":", 0) == 0);
    ExpectReply(server.Run(bot, "FLUSH WAL"), "+OK\r\n");
    ExpectError(server.Run(bot, "CREATE INDEX by_bits ON world (bits)"), "PERMISSION_DENIED ADMIN on world");
    ExpectError(server.Run(bot, "DROP INDEX IF EXISTS by_bits ON world"), "PERMISSION_DENIED ADMIN on world");
    ExpectReply(server.Run(admin, "GRANT ADMIN ON world TO bot"), "+OK\r\n");
    ExpectError(server.Run(bot, "CREATE INDEX by_bits ON world (bits)"), "feature_disabled");
    ExpectError(server.Run(bot, "ENABLE FEATURE 'secondary_indexes'"), "PERMISSION_DENIED ADMIN on *");
    ExpectReply(server.Run(admin, "ENABLE FEATURE 'secondary_indexes'"), "+OK\r\n");
    ExpectReply(server.Run(bot, "CREATE INDEX by_bits ON world (bits)"), "+OK\r\n");
    assert(Contains(server.Run(bot, "DESCRIBE world"), "$7\r\nby_bits\r\n"));
    ExpectReply(server.Run(admin, "DROP INDEX by_bits ON world"), "+OK\r\n");
    ExpectReply(server.Run(admin, "REVOKE ADMIN ON world FROM bot"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT WRITE ON world TO bot"), "+OK\r\n");
    ExpectError(server.Run(bot, "ALTER TABLE world ADD COLUMN extra u8 NULL"), "PERMISSION_DENIED ADMIN on world");
    ExpectError(server.Run(bot, "DROP TABLE world"), "PERMISSION_DENIED ADMIN on world");
    ExpectError(server.Run(bot, "CREATE TABLE mine (bits bits(4)) CHUNK 4 x 4"), "PERMISSION_DENIED ADMIN on mine");
    ExpectError(server.Run(bot, "SHOW METRICS"), "PERMISSION_DENIED MONITOR or ADMIN on *");
    ExpectError(server.Run(bot, "SHOW STATUS"), "PERMISSION_DENIED MONITOR or ADMIN on *");
    ExpectError(server.Run(bot, "ENABLE FEATURE 'feed_slots'"), "PERMISSION_DENIED ADMIN on *");
    ExpectError(server.Run(bot, "GET BLOCK 0 0 FROM other"), "NO_TABLE");

    // A user may change their own password, nothing else on users.
    ExpectError(server.Run(bot, "CREATE USER eve VERIFIER $1", Parameters{VerifierText("x")}), "PERMISSION_DENIED MANAGES USERS");
    ExpectError(server.Run(bot, "GRANT ADMIN ON * TO bot"), "PERMISSION_DENIED MANAGES USERS");
    ExpectError(server.Run(bot, "SHOW USERS"), "PERMISSION_DENIED MANAGES USERS");
    ExpectError(server.Run(bot, "ALTER USER admin VERIFIER $1", Parameters{VerifierText("x")}), "PERMISSION_DENIED MANAGES USERS");
    ExpectReply(server.Run(bot, "ALTER USER bot VERIFIER $1", Parameters{VerifierText("new")}), "+OK\r\n");
    SessionState old_password;
    ExpectError(server.Login(old_password, "bot", "hunter2"), "AUTH_FAILED");
    (void)server.LoggedIn("bot", "new");

    // Rights change for a session already logged in.
    ExpectReply(server.Run(admin, "REVOKE WRITE ON world FROM bot"), "+OK\r\n");
    ExpectError(server.Run(bot, "SET BLOCK 0 0 IN world bits = b'1010'"), "PERMISSION_DENIED WRITE on world");
    ExpectReply(server.Run(bot, "GET BLOCK 0 0 FROM world"), "_\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON * TO bot"), "+OK\r\n");
    ExpectReply(server.Run(bot, "SHOW TABLES"), "*3\r\n$7\r\ndefault\r\n$5\r\nother\r\n$5\r\nworld\r\n");

    // Dropping a table forgets its grants; * still covers a new one.
    ExpectReply(server.Run(admin, "DROP TABLE world"), "+OK\r\n");
    assert(!server.users->Find("bot")->grants.contains("world"));
    ExpectReply(server.Run(admin, "CREATE TABLE world (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    ExpectReply(server.Run(bot, "GET BLOCK 0 0 FROM world"), "_\r\n");
    ExpectError(server.Run(bot, "SET BLOCK 0 0 IN world bits = b'1010'"), "PERMISSION_DENIED WRITE on world");

    const std::string users = server.Run(admin, "SHOW USERS");
    assert(users.rfind("*2\r\n", 0) == 0 && Contains(users, "$5\r\nadmin\r\n") && Contains(users, "$1\r\n*\r\n$4\r\nREAD\r\n"));
    ExpectError(server.Run(admin, "ALTER USER admin NO MANAGES USERS"), "the last user who manages users");

    // A session whose user was dropped has no user any more and closes.
    ExpectReply(server.Run(admin, "DROP USER bot"), "+OK\r\n");
    ExpectError(server.Run(bot, "GET BLOCK 0 0 FROM world"), "AUTH_REQUIRED reason=user_dropped");
    assert(bot.close_after_reply);
    SessionState gone;
    ExpectError(server.Login(gone, "bot", "new"), "AUTH_FAILED");
}

// Another table takes the name between a statement's right check and its
// lookup: the grant went with the dropped table, so the statement neither
// reads nor changes the new one.
void TestRightsFollowTheTableUsed() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("pw")}), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE TABLE u (n u8) CHUNK 4 x 4"), "+OK\r\n");
    // ADMIN on the other table of SWAP TABLES and the new name of RENAME TO.
    ExpectReply(server.Run(admin, "GRANT ADMIN ON u TO bot"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT ADMIN ON u2 TO bot"), "+OK\r\n");
    SessionState bot = server.LoggedIn("bot", "pw");
    struct Replace final : chunkdb::CommandEngineTestHook {
        std::function<void()> replace;
        // The table the statement names first.
        std::string named = "t";
        void Run(Point point, std::string_view table) override {
            if (point != Point::kAfterTableRightCheck || table != named || !replace) return;
            // On another connection's thread, and once: its statements pass here too.
            const auto run = std::exchange(replace, nullptr);
            std::async(std::launch::async, run).get();
        }
    } hook;
    server.engine->SetHookForTests(&hook);
    const std::string seven = "*1\r\n:7\r\n";
    bool grant_again = false;
    const auto replace = [&] {
        ExpectReply(server.Run(admin, "DROP TABLE IF EXISTS t"), "+OK\r\n");
        ExpectReply(server.Run(admin, "CREATE TABLE t (n u8) CHUNK 4 x 4"), "+OK\r\n");
        assert(server.Run(admin, "SET BLOCK 0 0 IN t n = 7").starts_with(":"));
        ExpectReply(server.Run(admin, "CREATE SLOT 'kept' ON t"), "+OK\r\n");
        if (grant_again) ExpectReply(server.Run(admin, "GRANT READ ON t TO bot"), "+OK\r\n");
    };
    replace();
    // Runs `statement` as bot while the table is replaced; `cached`: the
    // session already holds the table of its last statement.
    const auto run = [&](const std::string& statement, bool cached, const Parameters& parameters = {}) {
        ExpectReply(server.Run(admin, "GRANT ADMIN ON t TO bot"), "+OK\r\n");
        bot.table.reset();
        if (cached) ExpectReply(server.Run(bot, "GET BLOCK 0 0 FROM t"), seven);
        hook.replace = replace;
        auto reply = server.Run(bot, statement, parameters);
        assert(!hook.replace);
        return reply;
    };
    const auto refused = [&](const std::string& statement, bool cached, const Parameters& parameters = {}) {
        ExpectError(run(statement, cached, parameters), "NO_TABLE table 't' does not exist");
        assert(!bot.Watching());
        const auto table = server.catalog->Find("t");
        assert(table && table->Info().schema.version == 1U && table->ListFeedSlots().size() == 1U);
        assert(table->Info().indexes.empty());
        ExpectReply(server.Run(admin, "GET BLOCK 0 0 FROM t"), seven);
    };
    for (const std::string statement : {
             "GET BLOCK 0 0 FROM t", "GET BLOCKS (0 0) FROM t", "GET BLOCKS FROM t COLUMNS n WHERE n = 7",
             "GET CHUNK 0 0 FROM t", "GET AREA 0 0 TO 0 0 FROM t", "AGGREGATE AREA 0 0 TO 0 0 FROM t COUNT(*)",
             "SCAN CHUNKS FROM t", "SET BLOCK 0 0 IN t n = 9", "SET BLOCK 0 0 IN t n = 9 RETURNING NEW n",
             "DELETE BLOCK 0 0 FROM t", "SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n = 9)",
             "SET AREA 0 0 TO 0 0 IN t n = 9", "SET AREA AROUND 0 0 RADIUS 1 IN t n = 9 RETURNING OLD n",
             "SET BLOCKS 0 0 TO 1 0 IN t n = 9 WHERE NOT EXISTS OR n = 7",
             "DELETE AREA 0 0 TO 0 0 FROM t", "DELETE BLOCKS 0 0 TO 1 0 FROM t WHERE n = 7 RETURNING n",
             "COPY AREA 0 0 TO 0 0 FROM t INTO t AT 1 0", "MOVE BLOCKS 0 0 TO 1 0 IN t AT 1 0"}) {
        refused(statement, /*cached=*/false);
        refused(statement, /*cached=*/true);
    }
    // A write with an ID waits for its ID before the lookup, and a refusal
    // leaves the ID free. The table is refused before a chunk is decoded.
    const std::vector<std::pair<std::string, Parameters>> with_parameters{
        {"SET CHUNK 0 0 IN t $1", {"chunk"}},
        {"SET CHUNKS IN t (0 0 $1), (1 0 $2 IF ABSENT)", {"chunk", "chunk"}},
        {"SET BLOCK 0 0 IN t n = 9 ID $1", {"once"}},
        {"SET BLOCK 0 0 IN t n = n + 1 IF n = 7 RETURNING OLD n ID $1", {"once"}},
        {"DELETE BLOCK 0 0 FROM t ID $1", {"once"}},
        {"SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n = 9) ID $1", {"once"}},
    };
    for (const auto& [statement, parameters] : with_parameters) {
        refused(statement, /*cached=*/false, parameters);
        refused(statement, /*cached=*/true, parameters);
        ExpectReply(server.Run(bot, "SHOW COMMIT $1", Parameters{"once"}), "_\r\n");
    }
    // Statements that look the name up themselves or through the catalog.
    for (const std::string statement : {
             "DESCRIBE t", "SHOW TABLE STATS t", "CHECK TABLE t", "SHOW SLOTS ON t", "WATCH t",
             "CREATE SLOT 'mine' ON t", "DROP SLOT 'kept' ON t", "ALTER TABLE t ADD COLUMN extra u8 NULL",
             "ALTER TABLE t DROP COLUMN absent", "ALTER TABLE t DROP COLUMN IF EXISTS absent",
             "ALTER TABLE t RENAME TO u2", "SWAP TABLES t, u", "COMPACT TOMBSTONES t BEFORE 0", "RECOVER TABLE t",
             "DROP TABLE t", "MIGRATE 'step' ALTER TABLE t ADD COLUMN extra u8 NULL",
             "MIGRATE 'pair' ALTER TABLE t ADD COLUMN extra u8 NULL; ALTER TABLE u ADD COLUMN extra u8 NULL"})
        refused(statement, false);
    ExpectReply(server.Run(admin, "ENABLE FEATURE 'secondary_indexes'"), "+OK\r\n");
    for (const std::string statement : {
             "CREATE INDEX by_n ON t (n)", "DROP INDEX by_n ON t", "DROP INDEX IF EXISTS by_n ON t"}) refused(statement, false);
    // The replaced table can be a later step's: no step applies.
    hook.named = "u";
    refused("MIGRATE 'pair' ALTER TABLE u ADD COLUMN extra u8 NULL; ALTER TABLE t ADD COLUMN extra u8 NULL", false);
    hook.named = "t";
    const auto other = server.catalog->Find("u");
    assert(other && other->TryAcquire() && other->Info().schema.version == 1U);
    ExpectReply(server.Run(admin, "SHOW MIGRATIONS"), "*0\r\n");
    // A right granted on the new table serves the same statement.
    grant_again = true;
    for (const bool cached : {false, true}) {
        ExpectReply(run("GET BLOCK 0 0 FROM t", cached), seven);
        ExpectError(run("DROP TABLE t", cached), "PERMISSION_DENIED ADMIN on t");
    }
    // Dropping the table takes the grant the statement ran with.
    ExpectReply(server.Run(admin, "GRANT ADMIN ON t TO bot"), "+OK\r\n");
    ExpectReply(server.Run(bot, "DROP TABLE t"), "+OK\r\n");
    server.engine->SetHookForTests(nullptr);
}

// The rights a catalog watch starts with and the generation its feed checks
// from are one: a user change while the watch is admitted is not missed.
void TestCatalogWatchRightsDuringAdmission() {
    using chunkdb::ReadRightCheck;
    using chunkdb::ServerRight;
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    enum class Change { kRevoke, kDrop, kUsers, kUnrelated };
    for (const auto change : {Change::kRevoke, Change::kDrop, Change::kUsers, Change::kUnrelated}) {
        ExpectReply(server.Run(admin, "CREATE USER mon VERIFIER $1", Parameters{VerifierText("pw")}), "+OK\r\n");
        ExpectReply(server.Run(admin, "GRANT MONITOR ON * TO mon"), "+OK\r\n");
        ExpectReply(server.Run(admin, "ALTER USER mon MANAGES USERS"), "+OK\r\n");
        SessionState mon = server.LoggedIn("mon", "pw");
        mon.reserve_watch = [&] {
            switch (change) {
                case Change::kRevoke:
                    server.users->Revoke("mon", "*", std::nullopt, static_cast<std::uint8_t>(ServerRight::kMonitor));
                    break;
                case Change::kDrop: server.users->Drop("mon"); break;
                case Change::kUsers: server.users->SetManagesUsers("mon", false); break;
                case Change::kUnrelated: server.users->Grant("mon", "default", chunkdb::Right::kRead); break;
            }
            return true;
        };
        assert(server.Run(mon, "WATCH CATALOG").starts_with("%2\r\n") && mon.catalog_watch && mon.watch_right);
        const auto state = mon.watch_right->Check();
        assert(state == (change == Change::kDrop ? ReadRightCheck::State::kNoUser
                         : change == Change::kUnrelated ? ReadRightCheck::State::kHeld : ReadRightCheck::State::kNoRight));
        if (change != Change::kDrop) server.users->Drop("mon");
    }
}

// MONITOR, BACKUP and REPLICATION: server rights granted ON *, apart from
// table rights and MANAGES USERS.
void TestServerRights() {
    chunkdb::test::ScopedTempDir backups{"chunkdb-users-backups"};
    Server server(true, false, backups.path());
    auto admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE TABLE world (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE SLOT 'consumer' ON world"), "+OK\r\n");
    for (const std::string name : {"mon", "bk", "rep"})
        ExpectReply(server.Run(admin, "CREATE USER " + name + " VERIFIER $1", {VerifierText("pw")}), "+OK\r\n");
    auto mon = server.LoggedIn("mon", "pw");
    auto bk = server.LoggedIn("bk", "pw");
    auto rep = server.LoggedIn("rep", "pw");
    for (auto* session : {&mon, &bk, &rep}) {
        ExpectError(server.Run(*session, "SHOW METRICS"), "PERMISSION_DENIED MONITOR or ADMIN on *");
        ExpectError(server.Run(*session, "SHOW STATUS"), "PERMISSION_DENIED MONITOR or ADMIN on *");
        ExpectError(server.Run(*session, "BACKUP TO 'b0'"), "PERMISSION_DENIED BACKUP or MANAGES USERS");
    }
    ExpectError(server.Run(admin, "GRANT MONITOR ON world TO mon"), "SYNTAX");
    ExpectReply(server.Run(admin, "GRANT MONITOR ON * TO mon"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT BACKUP ON * TO bk"), "+OK\r\n");
    ExpectReply(server.Run(admin, "MIGRATE 'replication' GRANT REPLICATION ON * TO rep"), "+applied\r\n");

    // MONITOR: status statements over every table, without data or changes.
    assert(server.Run(mon, "SHOW METRICS").rfind("-ERR", 0) != 0);
    assert(server.Run(mon, "SHOW STATUS").starts_with("%8\r\n"));
    assert(server.Run(mon, "SHOW TABLE STATS world").starts_with("%22\r\n"));
    ExpectError(server.Run(mon, "SHOW TABLE STATS absent"), "NO_TABLE");
    const auto slots = server.Run(mon, "SHOW SLOTS");
    assert(slots.starts_with("*1\r\n") && Contains(slots, "consumer"));
    assert(server.Run(mon, "SHOW SLOTS ON world") == slots);
    ExpectError(server.Run(mon, "GET BLOCK 0 0 FROM world"), "NO_TABLE");
    ExpectError(server.Run(mon, "SET BLOCK 0 0 IN world bits = b'1010'"), "NO_TABLE");
    ExpectReply(server.Run(mon, "SHOW TABLES"), "*0\r\n");
    ExpectError(server.Run(mon, "CREATE TABLE mine (bits bits(4)) CHUNK 4 x 4"), "PERMISSION_DENIED ADMIN on mine");
    ExpectError(server.Run(mon, "RELOAD TLS"), "PERMISSION_DENIED ADMIN on *");
    ExpectError(server.Run(mon, "SHOW USERS"), "PERMISSION_DENIED MANAGES USERS");
    // MONITOR lists every connection and controls only its own.
    auto callbacks = std::make_shared<chunkdb::SessionControlCallbacks>();
    chunkdb::SessionControlAccess seen;
    callbacks->enumerate = [&](const auto& access, const auto&) { seen = access; };
    callbacks->cancel = [&](const auto& access, std::uint64_t) { seen = access; return false; };
    mon.connection_controls = callbacks;
    bk.connection_controls = callbacks;
    admin.connection_controls = callbacks;
    ExpectReply(server.Run(mon, "SHOW CONNECTIONS"), "*0\r\n");
    assert(seen.list_all && !seen.admin_all);
    ExpectReply(server.Run(mon, "CANCEL 71"), "%1\r\n$9\r\ncancelled\r\n#f\r\n");
    assert(seen.list_all && !seen.admin_all);
    ExpectReply(server.Run(bk, "SHOW CONNECTIONS"), "*0\r\n");
    assert(!seen.list_all && !seen.admin_all);
    ExpectReply(server.Run(admin, "SHOW CONNECTIONS"), "*0\r\n");
    assert(seen.list_all && seen.admin_all);

    // BACKUP: BACKUP TO and RESTORE TABLE without MANAGES USERS.
    const auto backup = server.Run(bk, "BACKUP TO 'b1'");
    assert(backup.starts_with("%4\r\n") && Contains(backup, "cuts"));
    // RESTORE TABLE needs ADMIN on the new name too, as CREATE TABLE does.
    ExpectError(server.Run(bk, "RESTORE TABLE world FROM 'b1' AS world_copy"), "PERMISSION_DENIED ADMIN on world_copy");
    ExpectReply(server.Run(admin, "GRANT READ ON world_copy TO bk"), "+OK\r\n");
    ExpectError(server.Run(bk, "RESTORE TABLE world FROM 'b1' AS world_copy"), "PERMISSION_DENIED ADMIN on world_copy");
    ExpectReply(server.Run(admin, "GRANT ADMIN ON bk_* TO bk"), "+OK\r\n");
    assert(server.Run(bk, "RESTORE TABLE world FROM 'b1' AS bk_world").starts_with("%6\r\n"));
    ExpectReply(server.Run(bk, "GET BLOCK 0 0 FROM bk_world"), "_\r\n");
    ExpectError(server.Run(bk, "GET BLOCK 0 0 FROM world"), "NO_TABLE");
    ExpectError(server.Run(admin, "GET BLOCK 0 0 FROM world_copy"), "NO_TABLE");
    // A user change once RESTORE TABLE has read the user: the checks keep
    // reading that user, not one read again and the first freed.
    struct RevokeBackup final : chunkdb::CommandEngineTestHook {
        chunkdb::UserRegistry* users = nullptr;
        bool revoked = false;
        void Run(Point point, std::string_view table) override {
            if (point != Point::kAfterRestoreUserRead || table != "bk_again" || revoked) return;
            users->Revoke("bk", "*", std::nullopt, static_cast<std::uint8_t>(chunkdb::ServerRight::kBackup));
            revoked = true;
        }
    } revoke_backup;
    revoke_backup.users = server.users.get();
    server.engine->SetHookForTests(&revoke_backup);
    assert(server.Run(bk, "RESTORE TABLE world FROM 'b1' AS bk_again").starts_with("%6\r\n"));
    server.engine->SetHookForTests(nullptr);
    assert(revoke_backup.revoked);
    ExpectError(server.Run(bk, "RESTORE TABLE world FROM 'b1' AS bk_third"), "PERMISSION_DENIED BACKUP, MANAGES USERS or ADMIN on *");
    ExpectReply(server.Run(admin, "GRANT BACKUP ON * TO bk"), "+OK\r\n");
    ExpectError(server.Run(bk, "SHOW METRICS"), "PERMISSION_DENIED");
    ExpectError(server.Run(bk, "CREATE USER eve VERIFIER $1", {VerifierText("x")}), "PERMISSION_DENIED MANAGES USERS");
    ExpectError(server.Run(mon, "RESTORE TABLE world FROM 'b1' AS world_other"),
                "PERMISSION_DENIED BACKUP, MANAGES USERS or ADMIN on *");

    // REPLICATION: APPLY, follower tables, and replication watches, without table rights.
    ExpectError(server.Run(rep, "SHOW METRICS"), "PERMISSION_DENIED");
    ExpectError(server.Run(rep, "BACKUP TO 'b2'"), "PERMISSION_DENIED");
    ExpectError(server.Run(rep, "GET BLOCK 0 0 FROM world"), "NO_TABLE");
    const std::string epoch(32U, 'a');
    const std::string catalog = ">8\r\n$7\r\ncatalog\r\n$32\r\n" + epoch + "\r\n:1\r\n:1\r\n_\r\n*0\r\n_\r\n$8\r\nsnapshot\r\n";
    constexpr std::string_view group = "APPLY GROUP $1 $2\r\n";
    for (auto* session : {&admin, &mon, &bk}) {
        ExpectError(server.Run(*session, "APPLY $1", {std::string("_\r\n")}), "PERMISSION_DENIED REPLICATION");
        ExpectError(server.Run(*session, "APPLY GROUP $1 $2", {catalog, catalog}), "PERMISSION_DENIED REPLICATION");
        ExpectError(server.Run(*session, "APPLY CATALOG $1", {catalog}), "PERMISSION_DENIED REPLICATION");
        ExpectError(server.Run(*session, "SHOW APPLIED CATALOG"), "PERMISSION_DENIED REPLICATION");
        const auto plan = server.engine->PlanPayload(*session, group);
        assert(plan.plan == CommandEngine::PayloadPlan::kDiscard && plan.frame_count == 2U);
        ExpectError(plan.reject_response, "PERMISSION_DENIED REPLICATION");
    }
    const auto group_plan = server.engine->PlanPayload(rep, group);
    assert(group_plan.plan == CommandEngine::PayloadPlan::kParameters && group_plan.frame_count == 2U);
    assert(group_plan.parameter_limits == std::vector<std::size_t>(2U, server.catalog->feed_buffer_bytes()));
    assert(group_plan.parameter_bytes_limit == server.catalog->feed_buffer_bytes());
    ExpectReply(server.Run(rep, "SHOW APPLIED CATALOG"), "_\r\n");
    const auto position = "%2\r\n$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n$8\r\nrevision\r\n:1\r\n";
    ExpectReply(server.Run(rep, "APPLY CATALOG $1", {catalog}), position);
    auto reconnected = server.LoggedIn("rep", "pw");
    ExpectReply(server.Run(reconnected, "SHOW APPLIED CATALOG"), position);
    ExpectError(server.Run(reconnected, "SHOW STATUS"), "PERMISSION_DENIED MONITOR or ADMIN on *");
    ExpectError(server.Run(rep, "APPLY $1", {std::string("_\r\n")}), "INVALID_ARGUMENT");
    const std::string follower = "CREATE TABLE copy (bits bits(4)) CHUNK 4 x 4 WITH follower = '" + std::string(32U, 'b') + "'";
    ExpectError(server.Run(admin, follower), "PERMISSION_DENIED REPLICATION");
    ExpectError(server.Run(rep, follower), "PERMISSION_DENIED ADMIN on copy");
    assert(server.Run(rep, "WATCH world REPLICATION").starts_with("%2\r\n"));
    assert(rep.watch_right && rep.watch_right->Check() == chunkdb::ReadRightCheck::State::kHeld);
    ExpectReply(server.Run(admin, "GRANT READ ON world TO rep"), "+OK\r\n");
    ExpectReply(server.Run(admin, "REVOKE READ ON world FROM rep"), "+OK\r\n");
    assert(rep.watch_right->Check() == chunkdb::ReadRightCheck::State::kHeld);
    auto promote_session = server.LoggedIn("rep", "pw");
    ExpectReply(server.Run(admin, "GRANT ADMIN ON copy TO rep"), "+OK\r\n");
    ExpectReply(server.Run(promote_session, follower), "+OK\r\n");
    ExpectReply(server.Run(admin, "REVOKE ADMIN ON copy FROM rep"), "+OK\r\n");
    const auto member = [](int x) {
        return ">10\r\n+replication\r\n+" + std::string(32U, 'b') + "\r\n:7\r\n:99\r\n_\r\n:1\r\n*1\r\n*5\r\n:" +
            std::to_string(x) + "\r\n:0\r\n:7\r\n+form\r\n_\r\n_\r\n_\r\n_\r\n";
    };
    const Parameters members{member(0), member(1)};
    ExpectReply(server.Run(reconnected, "APPLY GROUP $1 $2", members), "+applied\r\n");
    ExpectError(server.Run(promote_session, "PROMOTE TABLE copy"), "PERMISSION_DENIED ADMIN on copy");
    ExpectError(server.Run(promote_session, "SET BLOCK 0 0 IN copy bits = b'1000'"), "INVALID_ARGUMENT reason=follower ");
    assert(server.Run(admin, "PROMOTE TABLE copy").starts_with("%4\r\n"));
    assert(server.Run(promote_session, "SET BLOCK 0 0 IN copy bits = b'1000'").front() == ':');
    const auto users = server.Run(admin, "SHOW USERS");
    assert(Contains(users, "$13\r\nserver_rights\r\n*1\r\n$7\r\nMONITOR\r\n"));
    assert(Contains(users, "$13\r\nserver_rights\r\n*1\r\n$6\r\nBACKUP\r\n"));
    assert(Contains(users, "$13\r\nserver_rights\r\n*1\r\n$11\r\nREPLICATION\r\n"));
    assert(Contains(users, "$13\r\nserver_rights\r\n*0\r\n"));

    // The rights are in the file and change sessions already logged in.
    const auto saved = chunkdb::ReadUsersFile(server.dir.path());
    assert(saved && saved->users.at("mon").server_rights == static_cast<std::uint8_t>(chunkdb::ServerRight::kMonitor));
    assert(saved->users.at("rep").server_rights == static_cast<std::uint8_t>(chunkdb::ServerRight::kReplication));
    ExpectReply(server.Run(admin, "REVOKE MONITOR ON * FROM mon"), "+OK\r\n");
    ExpectError(server.Run(mon, "SHOW METRICS"), "PERMISSION_DENIED MONITOR or ADMIN on *");
    ExpectError(server.Run(mon, "SHOW TABLE STATS world"), "NO_TABLE");
    ExpectReply(server.Run(mon, "SHOW SLOTS"), "*0\r\n");
    assert(chunkdb::ReadUsersFile(server.dir.path())->users.at("mon").server_rights == 0U);
    // A right lost between parameter admission and execution stops replay.
    assert(server.engine->PlanPayload(reconnected, group).plan == CommandEngine::PayloadPlan::kParameters);
    ExpectReply(server.Run(admin, "REVOKE REPLICATION ON * FROM rep"), "+OK\r\n");
    ExpectError(server.Run(reconnected, "APPLY GROUP $1 $2", members), "PERMISSION_DENIED REPLICATION");
    ExpectError(server.Run(reconnected, "APPLY CATALOG $1", {catalog}), "PERMISSION_DENIED REPLICATION");
    assert(rep.watch_right->Check() == chunkdb::ReadRightCheck::State::kNoRight);
}

// GRANT ... ON prefix*: every table whose name starts with the prefix, also
// one not yet created, and CREATE TABLE with ADMIN on it.
void TestPrefixGrants() {
    Server server;
    auto admin = server.LoggedIn("admin", "secret");
    const auto table = [](const std::string& name) { return "CREATE TABLE " + name + " (bits bits(4)) CHUNK 4 x 4"; };
    const auto bulk = [](const std::string& text) { return "$" + std::to_string(text.size()) + "\r\n" + text + "\r\n"; };
    ExpectReply(server.Run(admin, "CREATE USER t1 VERIFIER $1", {VerifierText("pw")}), "+OK\r\n");
    ExpectReply(server.Run(admin, table("tenant2_world")), "+OK\r\n");
    auto t1 = server.LoggedIn("t1", "pw");
    ExpectError(server.Run(t1, table("tenant1_world")), "PERMISSION_DENIED ADMIN on tenant1_world");
    ExpectReply(server.Run(admin, "GRANT ADMIN ON tenant1_* TO t1"), "+OK\r\n");

    // A name longer than the prefix, the name equal to it, the longest name.
    const std::string longest = "tenant1_" + std::string(chunkdb::kMaxTableNameLength - 8U, 'z');
    for (const auto& name : {std::string("tenant1_world"), std::string("tenant1_"), longest})
        ExpectReply(server.Run(t1, table(name)), "+OK\r\n");
    // Shorter than the prefix, another prefix, the prefix inside a name; an
    // existing table without a right answers as an absent one would.
    for (const auto& name : {std::string("tenant1"), std::string("tenant2_world"), std::string("xtenant1_world")})
        ExpectError(server.Run(t1, table(name)), "PERMISSION_DENIED ADMIN on " + name);
    ExpectError(server.Run(t1, "GET BLOCK 0 0 FROM tenant2_world"), "NO_TABLE");
    assert(server.Run(t1, "SET BLOCK 0 0 IN tenant1_world bits = b'1010'").front() == ':');
    ExpectReply(server.Run(t1, "FLUSH WAL"), "+OK\r\n");
    ExpectReply(server.Run(t1, "SHOW TABLES"), "*3\r\n" + bulk("tenant1_") + bulk("tenant1_world") + bulk(longest));
    ExpectReply(server.Run(t1, "CREATE SLOT 's' ON tenant1_world"), "+OK\r\n");
    ExpectReply(server.Run(t1, "MIGRATE 'tenant_logs' " + table("tenant1_logs")), "+applied\r\n");
    ExpectError(server.Run(t1, "MIGRATE 'other_logs' " + table("tenant2_logs")), "PERMISSION_DENIED ADMIN on tenant2_logs");
    assert(Contains(server.Run(t1, "SHOW MIGRATIONS"), "tenant_logs"));

    // Dropping a table keeps the prefix grant, as it keeps a grant on *.
    ExpectReply(server.Run(t1, "DROP TABLE tenant1_world"), "+OK\r\n");
    ExpectReply(server.Run(t1, table("tenant1_world")), "+OK\r\n");

    // An exact grant and a prefix grant give the higher of the two.
    ExpectReply(server.Run(admin, "REVOKE WRITE ON tenant1_* FROM t1"), "+OK\r\n");
    ExpectError(server.Run(t1, "SET BLOCK 0 0 IN tenant1_world bits = b'1010'"), "PERMISSION_DENIED WRITE on tenant1_world");
    ExpectError(server.Run(t1, table("tenant1_more")), "PERMISSION_DENIED ADMIN on tenant1_more");
    ExpectReply(server.Run(admin, "GRANT WRITE ON tenant1_world TO t1"), "+OK\r\n");
    assert(server.Run(t1, "SET BLOCK 0 0 IN tenant1_world bits = b'1010'").front() == ':');

    ExpectError(server.Run(admin, "GRANT READ ON _t* TO t1"), "INVALID_ARGUMENT invalid table prefix '_t*'");
    ExpectError(server.Run(admin, "GRANT READ ON " + std::string(65, 'a') + "* TO t1"), "INVALID_ARGUMENT invalid table prefix");
    ExpectReply(server.Run(admin, "GRANT READ ON " + std::string(64, 'a') + "* TO t1"), "+OK\r\n");
    ExpectError(server.Run(admin, "GRANT READ ON tenant1_ * TO t1"), "SYNTAX");
    const auto users = server.Run(admin, "SHOW USERS");
    assert(Contains(users, bulk("tenant1_*") + bulk("READ")) && Contains(users, bulk("tenant1_world") + bulk("WRITE")));
    const auto saved = chunkdb::ReadUsersFile(server.dir.path());
    assert(saved && saved->users.at("t1").prefix_grants.at("tenant1_") == chunkdb::Right::kRead);
    assert(saved->users.at("t1").grants.at("tenant1_world") == chunkdb::Right::kWrite);

    // A watch the prefix allows ends once the prefix grant is gone.
    auto watcher = server.LoggedIn("t1", "pw");
    assert(server.Run(watcher, "WATCH tenant1_").starts_with("%2\r\n") && watcher.watch_right);
    assert(watcher.watch_right->Check() == chunkdb::ReadRightCheck::State::kHeld);
    ExpectReply(server.Run(admin, "REVOKE READ ON tenant1_* FROM t1"), "+OK\r\n");
    assert(watcher.watch_right->Check() == chunkdb::ReadRightCheck::State::kNoRight);
    ExpectError(server.Run(t1, "GET BLOCK 0 0 FROM tenant1_"), "NO_TABLE");
    assert(server.Run(t1, "GET BLOCK 1 1 FROM tenant1_world").rfind("-ERR", 0) != 0);
}

// ALTER TABLE ... RENAME TO needs ADMIN on both names and moves the grants
// with the table: each user keeps the higher right where both names had one,
// and the old name keeps none.
void TestRenameTableGrants() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE TABLE logs (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE TABLE other (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    for (const auto* user : {"bot", "carol", "dave"})
        ExpectReply(server.Run(admin, std::string("CREATE USER ") + user + " VERIFIER $1", Parameters{VerifierText("pw")}), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT WRITE ON logs TO bot"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT ADMIN ON logs TO carol"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON archive TO carol"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON archive TO dave"), "+OK\r\n");
    SessionState bot = server.LoggedIn("bot", "pw");
    SessionState carol = server.LoggedIn("carol", "pw");
    ExpectError(server.Run(bot, "ALTER TABLE logs RENAME TO archive"), "PERMISSION_DENIED ADMIN on logs");
    ExpectError(server.Run(carol, "ALTER TABLE logs RENAME TO archive"), "PERMISSION_DENIED ADMIN on archive");
    ExpectError(server.Run(admin, "ALTER TABLE logs RENAME TO other"), "TABLE_EXISTS");
    ExpectReply(server.Run(admin, "ALTER TABLE logs RENAME TO archive"), "+OK\r\n");
    const auto grants = [&](const std::string& user) { return server.users->Find(user)->grants; };
    assert(!grants("bot").contains("logs") && grants("bot").at("archive") == chunkdb::Right::kWrite);
    assert(!grants("carol").contains("logs") && grants("carol").at("archive") == chunkdb::Right::kAdmin);
    assert(grants("dave").at("archive") == chunkdb::Right::kRead);
    // A session already logged in follows the moved grants.
    assert(server.Run(bot, "SET BLOCK 0 0 IN archive bits = b'1010'").rfind(":", 0) == 0);
    ExpectError(server.Run(bot, "GET BLOCK 0 0 FROM logs"), "NO_TABLE");
    ExpectError(server.Run(carol, "ALTER TABLE archive RENAME TO logs"), "PERMISSION_DENIED ADMIN on logs");
}

void TestFailedDropFinishesGrantCleanup() {
    Server server;
    auto admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE USER reader VERIFIER $1", {VerifierText("pw")}), "+OK\r\n");
    auto reader = server.LoggedIn("reader", "pw");
    const auto create = "CREATE TABLE t (bits bits(4)) CHUNK 2 x 2";
    ExpectReply(server.Run(admin, create), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON t TO reader"), "+OK\r\n");
    ExpectReply(server.Run(reader, "GET BLOCK 0 0 FROM t"), "_\r\n");
    {
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TABLE_DROP_SYNC_FAIL_ONCE", "1");
        ExpectError(server.Run(admin, "DROP TABLE t"), "INTERNAL");
    }
    const auto pending = server.dir.path() / "chunkdb.migration.pending";
    assert(std::filesystem::exists(pending) && server.users->Find("reader")->grants.contains("t"));
    const auto restart = "INTERNAL " + std::string(chunkdb::kMigrationRecoveryRequiredMessage);
    ExpectError(server.Run(admin, "RECOVER TABLE t"), restart);
    ExpectError(server.Run(admin, create), restart);

    server.engine.reset();
    server.users.reset();
    server.catalog.reset();
    chunkdb::CatalogConfig config;
    config.data_dir = server.dir.path();
    server.catalog = std::make_shared<chunkdb::TableCatalog>(config);
    const auto saved = chunkdb::ReadUsersFile(server.dir.path());
    assert(!std::filesystem::exists(pending) && saved && !saved->users.at("reader").grants.contains("t"));
    server.users = std::make_shared<chunkdb::UserRegistry>(server.dir.path(), std::nullopt, std::array<std::uint8_t, 32>{7});
    server.engine = std::make_unique<CommandEngine>(chunkdb::EngineConfig{.require_auth = true, .users = server.users}, server.catalog);
    auto next_admin = server.LoggedIn("admin", "secret");
    auto next_reader = server.LoggedIn("reader", "pw");
    ExpectReply(server.Run(next_admin, create), "+OK\r\n");
    ExpectError(server.Run(next_reader, "GET BLOCK 0 0 FROM t"), "NO_TABLE");
}

void TestCatalogKeepsGrantsWithLocalNames() {
    Server server;
    auto admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "GRANT REPLICATION ON * TO admin"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE USER reader VERIFIER $1", {VerifierText("pw")}), "+OK\r\n");
    const std::string epoch(32U, 'a');
    ExpectReply(server.Run(admin, "CREATE TABLE t (bits bits(4)) CHUNK 2 x 2 WITH follower = '" + epoch + "'"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON t TO reader"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON moved TO reader"), "+OK\r\n");
    auto descriptor = server.Run(admin, "DESCRIBE t");
    const std::string_view source_name = "$5\r\ntable\r\n$1\r\nt\r\n";
    const auto name = descriptor.find(source_name);
    assert(descriptor.starts_with('%') && name != std::string::npos);
    descriptor.replace(name, source_name.size(), "$5\r\ntable\r\n$5\r\nmoved\r\n");
    const std::string header = ">9\r\n$7\r\ncatalog\r\n$32\r\n" + epoch + "\r\n";
    const auto snapshot = header + ":1\r\n:1\r\n_\r\n*1\r\n"
        "%5\r\n$4\r\nkind\r\n$5\r\ntable\r\n$6\r\naction\r\n$6\r\ncreate\r\n$4\r\nname\r\n$5\r\nmoved\r\n$5\r\ntable\r\n_\r\n"
        "$4\r\ndata\r\n" + descriptor + "_\r\n#t\r\n$8\r\nsnapshot\r\n";
    assert(server.Run(admin, "APPLY CATALOG $1", {snapshot}).starts_with("%2\r\n"));
    assert(!server.catalog->Find("t") && server.catalog->Require("moved")->follower());
    assert(server.users->Find("reader")->grants.contains("t"));
    const auto empty = header + ":2\r\n:1\r\n_\r\n*0\r\n_\r\n#t\r\n$8\r\nsnapshot\r\n";
    assert(server.Run(admin, "APPLY CATALOG $1", {empty}).starts_with("%2\r\n"));
    assert(!server.catalog->Find("moved") && server.users->Find("reader")->grants.contains("moved"));
}

// Runs `at_journal` once the grant journal of a rename or drop of `table` is
// written, while the statement holds catalog admission.
struct PauseAtGrantJournal final : chunkdb::MigrationTestHook {
    std::string table;
    std::function<void()> at_journal;
    void Run(Point point, std::string_view name) override {
        if (point == Point::kPrepared && name == table) at_journal();
    }
};

// RENAME TO whose grant journal cannot be written keeps the table and its
// grants; one renamed but not opened has its grants on the new name only; a
// REVOKE waits for the whole rename. DROP TABLE removes the grants with the
// table, and one whose journal cannot be written keeps both. Failed grant
// publication after a durable rename fences the catalog until restart.
void TestRenameGrantFailures() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    SessionState other_admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE TABLE logs (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("pw")}), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT WRITE ON logs TO bot"), "+OK\r\n");
    const auto grants = [&] { return server.users->Find("bot")->grants; };
    const auto pending = server.dir.path() / "chunkdb.migration.pending";
    {
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_MIGRATION_DECISION_SYNC_FAIL_ONCE", "1");
        ExpectError(server.Run(admin, "ALTER TABLE logs RENAME TO archive"), "INTERNAL");
    }
    assert(server.catalog->Find("logs") != nullptr && server.catalog->Find("archive") == nullptr);
    assert(grants().at("logs") == chunkdb::Right::kWrite && !grants().contains("archive"));
    assert(!std::filesystem::exists(pending));
    {
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_RENAME_TABLE_OPEN_FAIL_ONCE", "1");
        ExpectError(server.Run(admin, "ALTER TABLE logs RENAME TO archive"), "INTERNAL");
    }
    assert(!grants().contains("logs") && grants().at("archive") == chunkdb::Right::kWrite);
    assert(!std::filesystem::exists(pending));
    ExpectReply(server.Run(admin, "RECOVER TABLE archive"), "+OK\r\n");

    PauseAtGrantJournal hook;
    hook.table = "archive";
    std::future<std::string> revoke;
    hook.at_journal = [&] {
        revoke = chunkdb::test::RunUntilWaiting(chunkdb::test::WaitPoint::kStatementMutex, [&] {
            return server.Run(other_admin, "REVOKE WRITE ON archive FROM bot");
        });
    };
    server.catalog->SetMigrationTestHook(&hook);
    ExpectReply(server.Run(admin, "ALTER TABLE archive RENAME TO store"), "+OK\r\n");
    ExpectReply(revoke.get(), "+OK\r\n");
    server.catalog->SetMigrationTestHook(nullptr);
    // The REVOKE came after the rename, when the old name had no grants.
    assert(grants().size() == 1U && grants().at("store") == chunkdb::Right::kWrite);

    {
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_MIGRATION_DECISION_SYNC_FAIL_ONCE", "1");
        ExpectError(server.Run(admin, "DROP TABLE store"), "INTERNAL");
    }
    assert(server.catalog->Find("store") != nullptr && grants().at("store") == chunkdb::Right::kWrite);
    assert(!std::filesystem::exists(pending));
    ExpectReply(server.Run(admin, "DROP TABLE store"), "+OK\r\n");
    assert(server.catalog->Find("store") == nullptr && grants().empty() && !std::filesystem::exists(pending));
    // A table created again under the name inherits no grant.
    ExpectReply(server.Run(admin, "CREATE TABLE store (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    assert(grants().empty());

    // The move has committed when publishing the new grants fails.
    ExpectReply(server.Run(admin, "GRANT WRITE ON store TO bot"), "+OK\r\n");
    const auto epoch = server.catalog->Require("store")->store_id();
    {
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_CATALOG_GRANTS_WRITE_FAIL_ONCE", "1");
        ExpectError(server.Run(admin, "ALTER TABLE store RENAME TO final"), "INTERNAL");
    }
    assert(!std::filesystem::exists(server.dir.path() / "tables" / "store"));
    assert(std::filesystem::is_directory(server.dir.path() / "tables" / "final"));
    assert(std::filesystem::exists(pending));
    assert(!grants().contains("store") && grants().at("final") == chunkdb::Right::kWrite);
    ExpectError(server.Run(admin, "CREATE TABLE store (bits bits(4)) CHUNK 4 x 4"),
                "INTERNAL " + std::string(chunkdb::kMigrationRecoveryRequiredMessage));
    server.engine.reset();
    server.users.reset();
    server.catalog.reset();
    chunkdb::CatalogConfig config;
    config.data_dir = server.dir.path();
    chunkdb::TableCatalog recovered(config);
    assert(!std::filesystem::exists(pending) && recovered.Find("store") == nullptr);
    assert(recovered.Require("final")->store_id() == epoch);
    const auto users = chunkdb::ReadUsersFile(config.data_dir);
    assert(users.has_value());
    const auto& recovered_grants = users->users.at("bot").grants;
    assert(!recovered_grants.contains("store") && recovered_grants.at("final") == chunkdb::Right::kWrite);
}

// A rename moves only the grants on the table's own name: prefix grants
// neither follow it nor are lost, and the new name needs ADMIN through its
// name, a matching prefix or `*`.
void TestRenamePrefixGrants() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE USER t1 VERIFIER $1", Parameters{VerifierText("pw")}), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT ADMIN ON tenant1_* TO t1"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON other_* TO t1"), "+OK\r\n");
    SessionState t1 = server.LoggedIn("t1", "pw");
    ExpectReply(server.Run(t1, "CREATE TABLE tenant1_logs (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT WRITE ON tenant1_logs TO t1"), "+OK\r\n");
    ExpectError(server.Run(t1, "ALTER TABLE tenant1_logs RENAME TO other_logs"), "PERMISSION_DENIED ADMIN on other_logs");
    ExpectReply(server.Run(t1, "ALTER TABLE tenant1_logs RENAME TO tenant1_archive"), "+OK\r\n");
    const auto prefixes = [&] { return server.users->Find("t1")->prefix_grants; };
    const auto grants = [&] { return server.users->Find("t1")->grants; };
    const std::map<std::string, chunkdb::Right> kept{{"other_", chunkdb::Right::kRead}, {"tenant1_", chunkdb::Right::kAdmin}};
    assert(prefixes() == kept);
    assert(grants().size() == 1U && grants().at("tenant1_archive") == chunkdb::Right::kWrite);
    // Out of the prefix: the exact grant moves, the prefix grant stays behind.
    ExpectReply(server.Run(admin, "ALTER TABLE tenant1_archive RENAME TO other_archive"), "+OK\r\n");
    assert(prefixes() == kept);
    assert(grants().size() == 1U && grants().at("other_archive") == chunkdb::Right::kWrite);
    ExpectError(server.Run(t1, "ALTER TABLE other_archive RENAME TO tenant1_back"), "PERMISSION_DENIED ADMIN on other_archive");
    assert(server.Run(t1, "SET BLOCK 0 0 IN other_archive bits = b'1010'").rfind(":", 0) == 0);
    // The old name is free and covered by the prefix grant alone.
    ExpectReply(server.Run(t1, "CREATE TABLE tenant1_archive (bits bits(4)) CHUNK 4 x 4"), "+OK\r\n");
}

void TestRecreatedUser() {
    Server server;
    auto admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("old")}), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE USER other VERIFIER $1", Parameters{VerifierText("other")}), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON default TO bot"), "+OK\r\n");
    auto statement = server.LoggedIn("bot", "old");
    auto alter = server.LoggedIn("bot", "old");
    auto frames = server.LoggedIn("bot", "old");
    auto hello = server.LoggedIn("bot", "old");
    auto hello_frames = server.LoggedIn("bot", "old");
    auto bystander = server.LoggedIn("other", "other");
    ExpectReply(server.Run(statement, "GET BLOCK 0 0 FROM default"), "_\r\n");

    // Another user under the same name, with more rights: the old sessions
    // get none of them.
    ExpectReply(server.Run(admin, "DROP USER bot"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("new")}), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT ADMIN ON * TO bot"), "+OK\r\n");
    ExpectError(server.Run(statement, "GET BLOCK 0 0 FROM default"), "AUTH_REQUIRED reason=user_dropped");
    assert(statement.close_after_reply);
    const auto verifier = server.users->Find("bot")->verifier;
    ExpectError(server.Run(alter, "ALTER USER bot VERIFIER $1", Parameters{VerifierText("taken")}),
                "AUTH_REQUIRED reason=user_dropped");
    assert(alter.close_after_reply && server.users->Find("bot")->verifier == verifier);
    const auto plan = server.engine->PlanPayload(frames, "SET BLOCK 0 0 IN default bits = $1\r\n");
    assert(plan.plan == CommandEngine::PayloadPlan::kDiscard && frames.close_after_reply);
    ExpectError(plan.reject_response, "AUTH_REQUIRED reason=user_dropped");
    ExpectError(server.Run(hello, "HELLO 3"), "AUTH_REQUIRED reason=user_dropped");
    assert(hello.close_after_reply);
    const std::string hello_line = "HELLO 3 USER bot $1\r\n";
    const auto hello_plan = server.engine->PlanPayload(hello_frames, hello_line);
    assert(hello_plan.plan == CommandEngine::PayloadPlan::kDiscard);
    ExpectError(server.engine->RejectPayload(hello_frames, hello_line, hello_plan.reject_response),
                "AUTH_REQUIRED reason=user_dropped");
    assert(hello_frames.close_after_reply);

    // The new user logs in with its own password; others are unaffected by
    // changes to users they are not.
    auto current = server.LoggedIn("bot", "new");
    ExpectReply(server.Run(current, "GET BLOCK 0 0 FROM default"), "_\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON default TO other"), "+OK\r\n");
    ExpectReply(server.Run(admin, "REVOKE WRITE ON default FROM bot"), "+OK\r\n");
    ExpectReply(server.Run(bystander, "GET BLOCK 0 0 FROM default"), "_\r\n");
    ExpectReply(server.Run(current, "ALTER USER bot VERIFIER $1", Parameters{VerifierText("newer")}), "+OK\r\n");
    assert(!bystander.close_after_reply && !current.close_after_reply && !admin.close_after_reply);
    (void)server.LoggedIn("bot", "newer");
}

void TestAtomicRightsLists() {
    Server server;
    auto admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE TABLE world (v u8)"), "+OK\r\n");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", {VerifierText("secret")}), "+OK\r\n");
    auto bot = server.LoggedIn("bot", "secret");
    auto generation = server.users->Generation();
    ExpectReply(server.Run(admin, "GRANT READ, WRITE ON world TO bot"), "+OK\r\n");
    assert(server.users->Generation() == generation + 1);
    assert(server.users->Find("bot")->grants.at("world") == chunkdb::Right::kWrite);
    assert(server.Run(bot, "SET BLOCK 0 0 IN world v = 7").front() == ':');
    generation = server.users->Generation();
    ExpectError(server.Run(admin, "REVOKE ADMIN, INVALID ON world FROM bot"), "SYNTAX");
    assert(server.users->Generation() == generation && server.users->Find("bot")->grants.at("world") == chunkdb::Right::kWrite);
    {
        chunkdb::txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_WRITE_FAIL_ONCE", "1");
        ExpectError(server.Run(admin, "REVOKE READ, WRITE ON world FROM bot"), "INTERNAL");
    }
    assert(server.users->Generation() == generation && server.users->Find("bot")->grants.at("world") == chunkdb::Right::kWrite);
    ExpectError(server.Run(bot, "GRANT ADMIN, READ ON world TO bot"), "PERMISSION_DENIED");
    ExpectReply(server.Run(admin, "REVOKE ADMIN, WRITE ON world FROM bot"), "+OK\r\n");
    assert(server.users->Generation() == generation + 1);
    assert(server.users->Find("bot")->grants.at("world") == chunkdb::Right::kRead);
    ExpectError(server.Run(bot, "SET BLOCK 0 0 IN world v = 8"), "PERMISSION_DENIED");
    ExpectReply(server.Run(admin, "MIGRATE 'rights' GRANT WRITE, READ ON world TO bot"), "+applied\r\n");
    ExpectReply(server.Run(admin, "MIGRATE 'rights' GRANT WRITE, READ ON world TO bot"), "+skipped\r\n");
    assert(server.users->Find("bot")->grants.at("world") == chunkdb::Right::kWrite);
    ExpectReply(server.Run(admin, "MIGRATE 'remove_rights' REVOKE WRITE, READ ON world FROM bot"), "+applied\r\n");
    assert(!server.users->Find("bot")->grants.contains("world"));
}

void TestConditionalUsers() {
    Server server;
    auto admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE USER IF NOT EXISTS bot VERIFIER $1", Parameters{VerifierText("original")}), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT WRITE ON default TO bot"), "+OK\r\n");
    const auto before = server.users->Snapshot();
    const auto generation = server.users->Generation();
    const auto bytes = chunkdb::LoadFile(server.dir.path() / chunkdb::kUsersFileName);
    // A pre-existing user does not even convert the replacement verifier.
    ExpectReply(server.Run(admin, "CREATE USER IF NOT EXISTS bot VERIFIER 'invalid' MANAGES USERS"), "+OK\r\n");
    ExpectReply(server.Run(admin, "DROP USER IF EXISTS missing"), "+OK\r\n");
    assert(server.users->Snapshot() == before && server.users->Generation() == generation);
    assert(chunkdb::LoadFile(server.dir.path() / chunkdb::kUsersFileName) == bytes);
    auto bot = server.LoggedIn("bot", "original");
    for (const auto* name : {"bot", "missing"}) {
        ExpectError(server.Run(bot, std::string("CREATE USER IF NOT EXISTS ") + name + " VERIFIER 'invalid'"), "PERMISSION_DENIED");
        ExpectError(server.Run(bot, std::string("DROP USER IF EXISTS ") + name), "PERMISSION_DENIED");
    }
    ExpectError(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("new")}), "already exists");
    ExpectError(server.Run(admin, "DROP USER missing"), "does not exist");
    ExpectError(server.Run(admin, "DROP USER IF EXISTS admin"), "last user");
    ExpectReply(server.Run(admin, "DROP USER IF EXISTS bot"), "+OK\r\n");
    ExpectReply(server.Run(admin, "DROP USER IF EXISTS bot"), "+OK\r\n");
    assert(!server.users->Find("bot"));
}

void TestConcurrentConditionalUsers() {
    Server server;
    std::array sessions{server.LoggedIn("admin", "secret"), server.LoggedIn("admin", "secret")};
    const std::array verifiers{VerifierText("first"), VerifierText("second")};
    const auto generation = server.users->Generation();
    std::barrier start(3);
    std::array<std::string, 2> replies;
    std::array<std::exception_ptr, 2> errors;
    std::array<std::thread, 2> threads;
    for (std::size_t i = 0U; i < threads.size(); ++i) {
        threads[i] = std::thread([&, i] {
            start.arrive_and_wait();
            try { replies[i] = server.Run(sessions[i], "CREATE USER IF NOT EXISTS bot VERIFIER $1", Parameters{verifiers[i]}); }
            catch (const std::exception&) { errors[i] = std::current_exception(); }
        });
    }
    start.arrive_and_wait();
    for (auto& thread : threads) thread.join();
    for (const auto& error : errors) if (error) std::rethrow_exception(error);
    for (const auto& reply : replies) ExpectReply(reply, "+OK\r\n");
    assert(server.users->Generation() == generation + 1U && server.users->Snapshot().users.size() == 2U);
    const auto verifier = server.users->Find("bot")->verifier;
    assert(verifier == chunkdb::scram::ParseVerifier(verifiers[0]) || verifier == chunkdb::scram::ParseVerifier(verifiers[1]));
}

constexpr const char* kWrongLogin =
    "-ERR AUTH_FAILED reason=auth_failed invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password\r\n";

// A session as the server fills it after a TLS handshake; `exporter` empty
// stands for TLS 1.2.
SessionState TlsSession(std::vector<std::uint8_t> exporter, std::vector<std::uint8_t> end_point) {
    SessionState session;
    session.channel_bindings = chunkdb::ChannelBindings{
        .tls = true, .tls_exporter = std::move(exporter), .tls_server_end_point = std::move(end_point)};
    return session;
}

// A login checked under one channel binding requirement does not finish
// after the requirement changes, in either direction: an unbound login that
// now needs binding fails like a wrong password, and a bound login is stale.
void TestStaleLoginAfterBindingRequirementChange() {
    const std::vector<std::uint8_t> exporter(32, 0x31);
    const std::vector<std::uint8_t> end_point(32, 0x32);
    for (const bool required_before : {false, true}) {
        Server server;
        server.users->Create("bot", chunkdb::scram::MakeVerifier("hunter2", std::vector<std::uint8_t>(16U, 7U),
            chunkdb::scram::kMinIterations), false, false, required_before);
        SessionState session = TlsSession(exporter, end_point);
        // Bound while the user requires it, unbound while it does not: a
        // login that would succeed if the requirement stayed.
        const auto type = required_before ? chunkdb::scram::kTlsExporter : std::string_view{};
        const auto client = chunkdb::scram::StartClientLogin("bot", chunkdb::scram::NewNonce(), type);
        const auto first = server.Run(session, "HELLO 3 USER bot $1", Parameters{client.first});
        assert(first.starts_with("+SCRAM "));
        const auto final = chunkdb::scram::FinishClientLogin(client, "hunter2", first.substr(7, first.size() - 9),
            required_before ? std::span<const std::uint8_t>(exporter) : std::span<const std::uint8_t>{});
        server.users->SetRequiresChannelBinding("bot", !required_before);
        const auto reply = server.Run(session, "AUTH $1", Parameters{final.message});
        if (required_before) {
            ExpectError(reply, "AUTH_FAILED reason=stale_login");
            assert(session.failed_auth_attempts == 0U);
        } else {
            ExpectReply(reply, kWrongLogin);
            assert(session.failed_auth_attempts == 1U);
        }
        assert(!session.greeted && !session.authenticated && !session.user_ticket);
        assert(server.users->AuthenticationSnapshot("bot")->state->connections == 0U);
    }
}

// Logins bound to their TLS connection (docs/protocol/transport-and-greeting.md): both binding
// types, a login made on another connection, and what a connection cannot
// give.
void TestChannelBinding() {
    Server server;
    const std::vector<std::uint8_t> exporter(32, 0x31);
    const std::vector<std::uint8_t> end_point(32, 0x32);
    const std::vector<std::uint8_t> relay(32, 0x33);

    for (const auto& [type, data] :
         {std::pair{chunkdb::scram::kTlsExporter, exporter}, std::pair{chunkdb::scram::kTlsServerEndPoint, end_point}}) {
        SessionState bound = TlsSession(exporter, end_point);
        const std::string reply = server.Login(bound, "admin", "secret", type, data);
        assert(reply.rfind("%15\r\n", 0) == 0 && bound.greeted && bound.user == "admin");
        assert(Contains(reply, "$17\r\nstatement_timeout\r\n$15\r\nchannel_binding\r\n"));

        // The right password, bound to the connection of whoever relays it.
        SessionState relayed = TlsSession(exporter, end_point);
        ExpectError(
            server.Login(relayed, "admin", "secret", type, relay),
            "AUTH_FAILED reason=channel_binding the login is bound to another TLS connection");
        assert(!relayed.greeted && relayed.failed_auth_attempts == 1U);
        // An unknown user gets the same answer: it tells nothing about users.
        SessionState ghost = TlsSession(exporter, end_point);
        ExpectError(server.Login(ghost, "ghost", "secret", type, relay), "AUTH_FAILED reason=channel_binding");
        SessionState bound_ghost = TlsSession(exporter, end_point);
        ExpectReply(server.Login(bound_ghost, "ghost", "secret", type, data), kWrongLogin);
        SessionState wrong = TlsSession(exporter, end_point);
        ExpectReply(server.Login(wrong, "admin", "Secret", type, data), kWrongLogin);
    }

    // A login that is not bound stays possible unless something requires it.
    SessionState unbound = TlsSession(exporter, end_point);
    assert(server.Login(unbound, "admin", "secret").rfind("%15\r\n", 0) == 0);

    // A client that could bind but was told the server cannot: refused on
    // TLS, where this server can, and an ordinary login without TLS.
    SessionState downgraded = TlsSession(exporter, end_point);
    ExpectError(
        server.Run(downgraded, "HELLO 3 USER admin $1", Parameters{std::string("y,,n=admin,r=abc")}),
        "INVALID_ARGUMENT this server binds logins to TLS connections");
    SessionState plain_unused;
    assert(server.Run(plain_unused, "HELLO 3 USER admin $1", Parameters{std::string("y,,n=admin,r=abc")}).starts_with("+SCRAM "));

    // What a connection cannot give.
    SessionState plain;
    ExpectError(
        server.Login(plain, "admin", "secret", chunkdb::scram::kTlsExporter, exporter),
        "INVALID_ARGUMENT channel binding needs a TLS connection that ends at this server");
    SessionState tls12 = TlsSession({}, end_point);
    ExpectError(
        server.Login(tls12, "admin", "secret", chunkdb::scram::kTlsExporter, exporter),
        "INVALID_ARGUMENT tls-exporter channel binding needs TLS 1.3");
    assert(server.Login(tls12, "admin", "secret", chunkdb::scram::kTlsServerEndPoint, end_point).rfind("%15\r\n", 0) == 0);
    SessionState no_hash = TlsSession(exporter, {});
    ExpectError(
        server.Login(no_hash, "admin", "secret", chunkdb::scram::kTlsServerEndPoint, end_point),
        "INVALID_ARGUMENT tls-server-end-point channel binding is not defined");
    SessionState unknown = TlsSession(exporter, end_point);
    ExpectError(
        server.Login(unknown, "admin", "secret", "tls-unique", exporter),
        "INVALID_ARGUMENT unknown channel binding type");
    assert(unknown.failed_auth_attempts == 1U && !unknown.close_after_reply);
}

// A server, and a user, that take only bound logins.
void TestRequiredChannelBinding() {
    const std::vector<std::uint8_t> exporter(32, 0x31);
    const std::vector<std::uint8_t> end_point(32, 0x32);
    {
        Server strict(true, true);
        SessionState unbound = TlsSession(exporter, end_point);
        ExpectError(
            strict.Login(unbound, "admin", "secret"),
            "AUTH_REQUIRED reason=channel_binding this server takes only logins bound to their TLS connection");
        // Before the user is looked up: the same for a user that does not exist.
        SessionState ghost = TlsSession(exporter, end_point);
        ExpectError(strict.Login(ghost, "ghost", "secret"), "AUTH_REQUIRED reason=channel_binding");
        SessionState plain;
        ExpectError(strict.Login(plain, "admin", "secret"), "AUTH_REQUIRED reason=channel_binding");
        SessionState bound = TlsSession(exporter, end_point);
        assert(strict.Login(bound, "admin", "secret", chunkdb::scram::kTlsExporter, exporter).rfind("%15\r\n", 0) == 0);
    }

    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    ExpectReply(
        server.Run(admin, "CREATE USER bot VERIFIER $1 REQUIRE CHANNEL BINDING", Parameters{VerifierText("hunter2")}),
        "+OK\r\n");
    assert(server.users->Find("bot")->requires_channel_binding && !server.users->Find("admin")->requires_channel_binding);
    assert(Contains(
        server.Run(admin, "SHOW USERS"),
        "$3\r\nbot\r\n$13\r\nmanages_users\r\n#f\r\n$24\r\nrequires_channel_binding\r\n#t\r\n"));

    // An unbound login of that user fails like a wrong password, so the
    // reply does not tell that the user exists.
    SessionState unbound = TlsSession(exporter, end_point);
    ExpectReply(server.Login(unbound, "bot", "hunter2"), kWrongLogin);
    SessionState plain;
    ExpectReply(server.Login(plain, "bot", "hunter2"), kWrongLogin);
    assert(!unbound.greeted && !plain.greeted);
    SessionState bound = TlsSession(exporter, end_point);
    assert(server.Login(bound, "bot", "hunter2", chunkdb::scram::kTlsServerEndPoint, end_point).rfind("%15\r\n", 0) == 0);

    // At the user's connection limit, which `bound` reaches, an unbound login
    // with the right password still fails like a wrong one, and a login
    // bound to another connection still says so; only a valid login learns
    // of the limit.
    server.users->SetLimits("bot", 1U, std::nullopt);
    SessionState limited = TlsSession(exporter, end_point);
    ExpectReply(server.Login(limited, "bot", "hunter2"), kWrongLogin);
    SessionState relayed = TlsSession(exporter, end_point);
    ExpectError(server.Login(relayed, "bot", "hunter2", chunkdb::scram::kTlsExporter, std::vector<std::uint8_t>(32, 0x33)),
        "AUTH_FAILED reason=channel_binding");
    SessionState valid = TlsSession(exporter, end_point);
    ExpectError(server.Login(valid, "bot", "hunter2", chunkdb::scram::kTlsExporter, exporter), "RATE_LIMITED reason=max_connections");
    assert(!limited.greeted && !relayed.greeted && !valid.greeted && !limited.user_ticket && !relayed.user_ticket);
    server.users->SetLimits("bot", 0U, std::nullopt);

    ExpectError(server.Run(bound, "ALTER USER bot NO REQUIRE CHANNEL BINDING"), "PERMISSION_DENIED MANAGES USERS");
    ExpectReply(server.Run(admin, "ALTER USER bot NO REQUIRE CHANNEL BINDING"), "+OK\r\n");
    SessionState relaxed;
    assert(server.Login(relaxed, "bot", "hunter2").rfind("%15\r\n", 0) == 0);
    ExpectReply(server.Run(admin, "ALTER USER bot REQUIRE CHANNEL BINDING"), "+OK\r\n");
    SessionState again;
    ExpectReply(server.Login(again, "bot", "hunter2"), kWrongLogin);
    ExpectError(server.Run(admin, "ALTER USER ghost REQUIRE CHANNEL BINDING"), "INVALID_ARGUMENT");
}

// A login checks the user's credentials as they are when AUTH finishes it,
// not as HELLO found them.
void TestCredentialsChangedDuringLogin() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    const std::string bot_verifier = VerifierText("hunter2");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{bot_verifier}), "+OK\r\n");
    // HELLO, then `change` from another session, then AUTH with the password
    // that was right at HELLO.
    const auto login_around = [&server](const std::string& password, const auto& change) {
        SessionState session;
        const auto login = chunkdb::scram::StartClientLogin("bot", chunkdb::scram::NewNonce());
        const std::string first = server.Run(session, "HELLO 3 USER bot $1", Parameters{login.first});
        assert(first.rfind("+SCRAM ", 0) == 0);
        change();
        const auto final_message =
            chunkdb::scram::FinishClientLogin(login, password, first.substr(7, first.size() - 9));
        const std::string reply = server.Run(session, "AUTH $1", Parameters{final_message.message});
        assert(session.greeted == (reply.rfind("%15\r\n", 0) == 0));
        return reply;
    };

    // A change that leaves the credentials alone does not stop the login.
    assert(login_around("hunter2", [&] {
        ExpectReply(server.Run(admin, "GRANT READ ON default TO bot"), "+OK\r\n");
    }).rfind("%15\r\n", 0) == 0);

    // A new verifier: the old password no longer logs in.
    ExpectReply(login_around("hunter2", [&] {
        ExpectReply(server.Run(admin, "ALTER USER bot VERIFIER $1", Parameters{VerifierText("rotated")}), "+OK\r\n");
    }), kWrongLogin);
    (void)server.LoggedIn("bot", "rotated");

    // The user dropped and created again with the same verifier.
    ExpectReply(server.Run(admin, "ALTER USER bot VERIFIER $1", Parameters{bot_verifier}), "+OK\r\n");
    ExpectReply(login_around("hunter2", [&] {
        ExpectReply(server.Run(admin, "DROP USER bot"), "+OK\r\n");
        ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{bot_verifier}), "+OK\r\n");
    }), kWrongLogin);
    (void)server.LoggedIn("bot", "hunter2");

    // The user dropped.
    ExpectReply(login_around("hunter2", [&] {
        ExpectReply(server.Run(admin, "DROP USER bot"), "+OK\r\n");
    }), kWrongLogin);
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{bot_verifier}), "+OK\r\n");
    (void)server.LoggedIn("bot", "hunter2");

    // The user now takes only bound logins: this unbound one fails.
    ExpectReply(login_around("hunter2", [&] {
        ExpectReply(server.Run(admin, "ALTER USER bot REQUIRE CHANNEL BINDING"), "+OK\r\n");
    }), kWrongLogin);
    SessionState unbound;
    ExpectReply(server.Login(unbound, "bot", "hunter2"), kWrongLogin);
    ExpectReply(server.Run(admin, "ALTER USER bot NO REQUIRE CHANNEL BINDING"), "+OK\r\n");
    (void)server.LoggedIn("bot", "hunter2");
}

// The verifier text of `password` with `salt`.
std::string SaltedVerifier(const std::string& password, const std::vector<std::uint8_t>& salt,
    std::uint32_t iterations = chunkdb::scram::kMinIterations) {
    return chunkdb::scram::FormatVerifier(chunkdb::scram::MakeVerifier(password, salt, iterations));
}

// ALTER USER ... ADD VERIFIER and DROP OLD VERIFIER rotate a password with
// both passwords logging in between: at most two, with one salt and
// iteration count, kept across a restart; a new password replaces both.
void TestTwoVerifiers() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    const std::vector<std::uint8_t> salt(16U, 9U);
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{SaltedVerifier("old", salt)}), "+OK\r\n");
    ExpectReply(server.Run(admin, "ALTER USER bot ADD VERIFIER $1", Parameters{SaltedVerifier("new", salt)}), "+OK\r\n");
    SessionState bot_old = server.LoggedIn("bot", "old");
    (void)server.LoggedIn("bot", "new");
    SessionState wrong;
    ExpectReply(server.Login(wrong, "bot", "other"), kWrongLogin);

    // A verifier the user has changes nothing; a third one, or one with
    // another salt or iteration count, is refused.
    ExpectReply(server.Run(admin, "ALTER USER bot ADD VERIFIER $1", Parameters{SaltedVerifier("new", salt)}), "+OK\r\n");
    ExpectReply(server.Run(admin, "ALTER USER bot ADD VERIFIER $1", Parameters{SaltedVerifier("old", salt)}), "+OK\r\n");
    ExpectError(server.Run(admin, "ALTER USER bot ADD VERIFIER $1", Parameters{SaltedVerifier("third", salt)}),
        "INVALID_ARGUMENT user bot already has two verifiers; DROP OLD VERIFIER first");
    const auto both = server.users->Find("bot");
    assert(both && both->added_verifier.has_value());
    // SHOW USERS tells a user with two verifiers from one with one.
    const std::string users = server.Run(admin, "SHOW USERS");
    assert(Contains(users, "$5\r\nadmin\r\n$13\r\nmanages_users\r\n#t\r\n$24\r\nrequires_channel_binding\r\n#f\r\n"
                           "$9\r\nverifiers\r\n:1\r\n"));
    assert(Contains(users, "$3\r\nbot\r\n$13\r\nmanages_users\r\n#f\r\n$24\r\nrequires_channel_binding\r\n#f\r\n"
                           "$9\r\nverifiers\r\n:2\r\n"));
    {
        const chunkdb::UserRegistry restarted(server.dir.path(), std::nullopt, std::array<std::uint8_t, 32>{7}, true);
        assert(restarted.Find("bot") == both);
    }

    ExpectReply(server.Run(admin, "ALTER USER bot DROP OLD VERIFIER"), "+OK\r\n");
    assert(Contains(server.Run(admin, "SHOW USERS"), "$3\r\nbot\r\n$13\r\nmanages_users\r\n#f\r\n$24\r\nrequires_channel_binding\r\n#f\r\n"
                                                     "$9\r\nverifiers\r\n:1\r\n"));
    SessionState dropped;
    ExpectReply(server.Login(dropped, "bot", "old"), kWrongLogin);
    (void)server.LoggedIn("bot", "new");
    // A connection logged in with the dropped password stays open.
    ExpectReply(server.Run(bot_old, "PING"), "+PONG\r\n");
    ExpectReply(server.Run(admin, "ALTER USER bot DROP OLD VERIFIER"), "+OK\r\n");
    (void)server.LoggedIn("bot", "new");
    ExpectError(server.Run(admin, "ALTER USER bot ADD VERIFIER $1",
                    Parameters{SaltedVerifier("next", std::vector<std::uint8_t>(16U, 10U))}),
        "INVALID_ARGUMENT an added verifier must use the salt and iteration count of the user's verifier");
    ExpectError(server.Run(admin, "ALTER USER bot ADD VERIFIER $1", Parameters{SaltedVerifier("next", salt, 8192U)}),
        "INVALID_ARGUMENT an added verifier must use the salt and iteration count");
    ExpectError(server.Run(admin, "ALTER USER ghost ADD VERIFIER $1", Parameters{SaltedVerifier("next", salt)}),
        "INVALID_ARGUMENT user ghost does not exist");
    ExpectError(server.Run(admin, "ALTER USER ghost DROP OLD VERIFIER"), "INVALID_ARGUMENT user ghost does not exist");

    // A user rotates its own password without MANAGES USERS, but not another's.
    SessionState bot = server.LoggedIn("bot", "new");
    ExpectReply(server.Run(bot, "ALTER USER bot ADD VERIFIER $1", Parameters{SaltedVerifier("own", salt)}), "+OK\r\n");
    (void)server.LoggedIn("bot", "own");
    ExpectError(server.Run(bot, "ALTER USER admin ADD VERIFIER $1", Parameters{SaltedVerifier("own", salt)}),
        "PERMISSION_DENIED MANAGES USERS");
    ExpectError(server.Run(bot, "ALTER USER admin DROP OLD VERIFIER"), "PERMISSION_DENIED MANAGES USERS");
    ExpectReply(server.Run(bot, "ALTER USER bot DROP OLD VERIFIER"), "+OK\r\n");
    SessionState replaced;
    ExpectReply(server.Login(replaced, "bot", "new"), kWrongLogin);
    (void)server.LoggedIn("bot", "own");

    // A new password, also the user's own, leaves one verifier.
    ExpectReply(server.Run(admin, "ALTER USER bot ADD VERIFIER $1", Parameters{SaltedVerifier("second", salt)}), "+OK\r\n");
    ExpectReply(server.Run(bot, "ALTER USER bot VERIFIER $1", Parameters{VerifierText("reset")}), "+OK\r\n");
    assert(!server.users->Find("bot")->added_verifier.has_value());
    SessionState second;
    ExpectReply(server.Login(second, "bot", "second"), kWrongLogin);
    (void)server.LoggedIn("bot", "reset");
}

// A login between HELLO and AUTH while the verifiers change: one started
// before ADD VERIFIER finishes, one whose verifier DROP OLD VERIFIER removes
// fails like a wrong password, and one with the kept verifier is stale.
void TestTwoVerifiersDuringLogin() {
    Server server;
    const std::vector<std::uint8_t> salt(16U, 9U);
    const auto verifier = [&salt](const std::string& password) {
        return chunkdb::scram::MakeVerifier(password, salt, chunkdb::scram::kMinIterations);
    };
    server.users->Create("bot", verifier("old"), false);
    // HELLO, then `change`, then AUTH: the reply and the failures counted.
    const auto login_around = [&server](const std::string& password, const auto& change) {
        SessionState session;
        const auto login = chunkdb::scram::StartClientLogin("bot", chunkdb::scram::NewNonce());
        const std::string first = server.Run(session, "HELLO 3 USER bot $1", Parameters{login.first});
        assert(first.rfind("+SCRAM ", 0) == 0);
        change();
        const auto final_message = chunkdb::scram::FinishClientLogin(login, password, first.substr(7, first.size() - 9));
        const std::string reply = server.Run(session, "AUTH $1", Parameters{final_message.message});
        assert(session.greeted == (reply.rfind("%15\r\n", 0) == 0));
        return std::make_pair(reply, session.failed_auth_attempts);
    };
    const auto added = login_around("old", [&] { server.users->AddVerifier("bot", verifier("new")); });
    assert(added.first.rfind("%15\r\n", 0) == 0 && added.second == 0U);
    const auto removed = login_around("old", [&] { server.users->DropOldVerifier("bot"); });
    ExpectReply(removed.first, kWrongLogin);
    assert(removed.second == 1U);
    server.users->AddVerifier("bot", verifier("next"));
    const auto kept = login_around("next", [&] { server.users->DropOldVerifier("bot"); });
    ExpectError(kept.first, "AUTH_FAILED reason=stale_login");
    assert(kept.second == 0U);
    (void)server.LoggedIn("bot", "next");
}

// --auth none: no users, every right.
void TestWithoutUsers() {
    Server server(false);
    SessionState session;
    assert(server.Run(session, "HELLO 3").rfind("%15\r\n", 0) == 0);
    assert(Contains(server.Run(session, "SHOW TABLES"), "default"));
    ExpectReply(server.Run(session, "GET BLOCK 0 0 FROM default"), "_\r\n");
    ExpectError(server.Run(session, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("x")}), "runs without users");
    SessionState named;
    ExpectError(server.Run(named, "HELLO 3 USER bot $1", Parameters{std::string("n,,n=bot,r=abc")}), "runs without users");
}

void TestTableGrantsWithAuthenticationDisabled() {
    Server server(false);
    {
        chunkdb::UserRegistry users(server.dir.path(),
            std::make_pair(std::string("admin"), chunkdb::scram::ParseVerifier(VerifierText("secret"))),
            std::array<std::uint8_t, 32>{7});
        users.Grant("admin", "default", chunkdb::Right::kWrite);
    }
    SessionState session;
    assert(server.Run(session, "HELLO 3").starts_with("%"));
    ExpectError(server.Run(session, "SHOW USERS"), "runs without users");
    ExpectReply(server.Run(session, "ALTER TABLE default RENAME TO renamed"), "+OK\r\n");
    const auto renamed = chunkdb::ReadUsersFile(server.dir.path());
    assert(renamed && !renamed->users.at("admin").grants.contains("default"));
    assert(renamed->users.at("admin").grants.at("renamed") == chunkdb::Right::kWrite);
    ExpectReply(server.Run(session, "DROP TABLE renamed"), "+OK\r\n");
    const auto dropped = chunkdb::ReadUsersFile(server.dir.path());
    assert(dropped && !dropped->users.at("admin").grants.contains("renamed"));
}

// A data directory opened read-only: user and right statements are refused
// before any right is checked, SHOW USERS still answers, and chunkdb.users
// is not written.
void TestReadOnly() {
    Server server;
    {
        SessionState admin = server.LoggedIn("admin", "secret");
        ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("pw")}), "+OK\r\n");
    }
    server.engine.reset();
    server.catalog.reset();
    chunkdb::CatalogConfig config;
    config.data_dir = server.dir.path();
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    server.catalog = std::make_shared<chunkdb::TableCatalog>(config);
    const auto users_path = server.dir.path() / chunkdb::kUsersFileName;
#ifndef _WIN32
    // A users file this process cannot change: wider than owner-only and,
    // on macOS, immutable, so a chmod fails as it does on a read-only mount.
    constexpr auto kWide = std::filesystem::perms::owner_read | std::filesystem::perms::owner_write |
                           std::filesystem::perms::group_read | std::filesystem::perms::others_read;
    std::filesystem::permissions(users_path, kWide);
#ifdef __APPLE__
    assert(chflags(users_path.c_str(), UF_IMMUTABLE) == 0);
#endif
#endif
    server.users =
        std::make_shared<chunkdb::UserRegistry>(server.dir.path(), std::nullopt, std::array<std::uint8_t, 32>{7}, true);
    server.engine = std::make_unique<CommandEngine>(
        chunkdb::EngineConfig{.require_auth = true, .users = server.users, .max_auth_failures = 5}, server.catalog);
    const auto users_file = chunkdb::LoadFile(server.dir.path() / chunkdb::kUsersFileName);

    SessionState admin = server.LoggedIn("admin", "secret");
    SessionState bot = server.LoggedIn("bot", "pw");
    auto controls = std::make_shared<chunkdb::SessionControlCallbacks>();
    controls->enumerate = [](const auto&, const auto&) {};
    controls->cancel = [](const auto&, auto) { return false; };
    controls->kill = [](const auto&, auto) { return false; };
    admin.connection_controls = controls;
    ExpectReply(server.Run(admin, "SHOW CONNECTIONS"), "*0\r\n");
    ExpectReply(server.Run(admin, "CANCEL 0"), "%1\r\n$9\r\ncancelled\r\n#f\r\n");
    ExpectReply(server.Run(admin, "KILL CONNECTION 0"), "%1\r\n$6\r\nkilled\r\n#f\r\n");
    const auto refused = [&](SessionState& session, const std::string& line, const Parameters& parameters = {}) {
        ExpectError(server.Run(session, line, parameters),
                    "INVALID_ARGUMENT " + line.substr(0, line.find(' ', line.find(' ') + 1U)) +
                        " is not available: the server opened its data directory read-only");
    };
    refused(admin, "CREATE USER other VERIFIER $1", Parameters{VerifierText("x")});
    refused(admin, "ALTER USER bot VERIFIER $1", Parameters{VerifierText("y")});
    refused(bot, "ALTER USER bot VERIFIER $1", Parameters{VerifierText("y")});
    refused(admin, "ALTER USER bot MANAGES USERS");
    refused(admin, "DROP USER bot");
    refused(admin, "PROMOTE TABLE default");
    // A user without the right gets the same answer.
    refused(bot, "DROP USER admin");
    ExpectError(server.Run(admin, "GRANT READ ON default TO bot"),
                "INVALID_ARGUMENT GRANT is not available: the server opened its data directory read-only");
    ExpectError(server.Run(admin, "REVOKE READ ON default FROM bot"),
                "INVALID_ARGUMENT REVOKE is not available: the server opened its data directory read-only");
    ExpectError(server.Run(admin, "MIGRATE 'grant' GRANT READ ON default TO bot"),
                "INVALID_ARGUMENT MIGRATE is not available: the server opened its data directory read-only");
    assert(Contains(server.Run(admin, "SHOW USERS"), "bot"));
    ExpectReply(server.Run(admin, "GET BLOCK 0 0 FROM default"), "_\r\n");
    // Rights still decide what a user reads.
    // The registry itself refuses changes too.
    bool refused_change = false;
    try { server.users->Drop("bot"); } catch (const std::invalid_argument& error) {
        refused_change = Contains(error.what(), "read-only");
    }
    assert(refused_change);
    ExpectError(server.Run(bot, "GET BLOCK 0 0 FROM default"), "NO_TABLE");
    assert(chunkdb::LoadFile(server.dir.path() / chunkdb::kUsersFileName) == users_file);
#ifndef _WIN32
    assert((std::filesystem::status(users_path).permissions() & std::filesystem::perms::mask) == kWide);
#ifdef __APPLE__
    assert(chflags(users_path.c_str(), 0) == 0);
#endif
#endif
}

std::string VerifierWithSalt(const std::string& password, std::size_t salt_bytes) {
    return chunkdb::scram::FormatVerifier(chunkdb::scram::MakeVerifier(
        password, std::vector<std::uint8_t>(salt_bytes, 0x5a), chunkdb::scram::kMinIterations));
}

// A verifier salt must fit the users file field in both ALTER USER forms, and
// a grant names a table the file reads back: refused statements leave the
// file as it was, and the server reopens it.
void TestVerifierAndGrantBounds() {
    Server server;
    SessionState admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", Parameters{VerifierText("hunter2")}), "+OK\r\n");
    SessionState bot = server.LoggedIn("bot", "hunter2");
    const auto users_path = server.dir.path() / chunkdb::kUsersFileName;
    const auto before = chunkdb::LoadFile(users_path);

    const std::string long_salt = VerifierWithSalt("new", chunkdb::scram::kMaxSaltBytes + 1U);
    ExpectError(server.Run(bot, "ALTER USER bot VERIFIER $1", Parameters{long_salt}),
                "INVALID_ARGUMENT a verifier's salt must be 16 to 256 bytes");
    ExpectError(server.Run(bot, "ALTER USER bot VERIFIER '" + long_salt + "'"),
                "INVALID_ARGUMENT a verifier's salt must be 16 to 256 bytes");
    ExpectError(server.Run(admin, "CREATE USER eve VERIFIER '" + long_salt + "'"),
                "INVALID_ARGUMENT a verifier's salt must be 16 to 256 bytes");
    const std::string oversized = "SCRAM-SHA-256$4096:" + std::string(600, 'A') + "$x:y";
    ExpectError(server.Run(bot, "ALTER USER bot VERIFIER '" + oversized + "'"),
                "INVALID_ARGUMENT a verifier has at most 512 bytes");
    ExpectError(server.Run(admin, "GRANT READ ON con TO bot"), "INVALID_ARGUMENT invalid table name 'con'");
    ExpectError(server.Run(admin, "GRANT READ ON _hidden TO bot"), "INVALID_ARGUMENT invalid table name '_hidden'");
    ExpectError(server.Run(admin, "GRANT READ ON " + std::string(65, 'a') + " TO bot"), "INVALID_ARGUMENT invalid table name");
    assert(chunkdb::LoadFile(users_path) == before);

    // The longest salt is kept in both forms and survives a reopen.
    ExpectReply(server.Run(bot, "ALTER USER bot VERIFIER '" + VerifierWithSalt("literal", chunkdb::scram::kMaxSaltBytes) + "'"),
                "+OK\r\n");
    (void)server.LoggedIn("bot", "literal");
    ExpectReply(server.Run(bot, "ALTER USER bot VERIFIER $1",
                           Parameters{VerifierWithSalt("longest", chunkdb::scram::kMaxSaltBytes)}), "+OK\r\n");
    ExpectReply(server.Run(admin, "GRANT READ ON not_yet_created TO bot"), "+OK\r\n");
    const auto reopened = chunkdb::ReadUsersFile(server.dir.path());
    assert(reopened.has_value() && reopened->users.at("bot").verifier.salt.size() == chunkdb::scram::kMaxSaltBytes);
    assert(reopened->users.at("bot").grants.at("not_yet_created") == chunkdb::Right::kRead);
    (void)server.LoggedIn("bot", "longest");
}

}  // namespace

void TestSessionControls() {
    Server server;
    auto admin = server.LoggedIn("admin", "secret");
    ExpectReply(server.Run(admin, "CREATE USER bot VERIFIER $1", {VerifierText("secret")}), "+OK\r\n");
    auto bot = server.LoggedIn("bot", "secret");
    ExpectError(server.Run(admin, "SHOW CONNECTIONS"), "INVALID_ARGUMENT");
    auto callbacks = std::make_shared<chunkdb::SessionControlCallbacks>();
    chunkdb::SessionControlAccess seen;
    bool accept = true;
    unsigned calls = 0U;
    callbacks->cancel = [&](const auto& access, std::uint64_t id) { seen = access; assert(id == 71U); ++calls; return accept; };
    callbacks->kill = [&](const auto& access, std::uint64_t id) { seen = access; assert(id == 71U); ++calls; return accept; };
    admin.connection_controls = callbacks;
    bot.connection_controls = callbacks;
    const auto cancelled = "%1\r\n$9\r\ncancelled\r\n#t\r\n";
    const auto not_cancelled = "%1\r\n$9\r\ncancelled\r\n#f\r\n";
    ExpectReply(server.Run(admin, "CANCEL 71"), cancelled);
    assert(seen.admin_all && seen.requester_connection_id == admin.connection_id);
    ExpectReply(server.Run(bot, "CANCEL 71"), cancelled);
    assert(!seen.admin_all && seen.user_incarnation == bot.user_incarnation);
    server.users->Grant("bot", "default", chunkdb::Right::kAdmin);
    ExpectReply(server.Run(bot, "CANCEL 71"), cancelled);
    assert(!seen.admin_all);
    server.users->Grant("bot", "*", chunkdb::Right::kAdmin);
    ExpectReply(server.Run(bot, "CANCEL 71"), cancelled);
    assert(seen.admin_all);
    server.users->Revoke("bot", "*", chunkdb::Right::kAdmin);
    ExpectReply(server.Run(bot, "CANCEL 71"), cancelled);
    assert(!seen.admin_all);
    const auto previous = calls;
    ExpectReply(server.Run(bot, "CANCEL " + std::to_string(bot.connection_id)), not_cancelled);
    assert(calls == previous);
    accept = false;
    ExpectReply(server.Run(admin, "CANCEL 71"), not_cancelled);
    ExpectReply(server.Run(admin, "KILL CONNECTION 71"), "%1\r\n$6\r\nkilled\r\n#f\r\n");
    assert(!admin.close_after_reply);
    callbacks->kill = [&](const auto&, std::uint64_t id) { assert(id == bot.connection_id); return true; };
    ExpectReply(server.Run(bot, "KILL CONNECTION " + std::to_string(bot.connection_id)),
        "%2\r\n$6\r\nkilled\r\n#t\r\n$6\r\nreason\r\n$9\r\nself_kill\r\n");
    assert(bot.close_after_reply);
    bot.close_after_reply = false;
    callbacks->enumerate = [&](const auto& access, const auto& visitor) {
        seen = access;
        visitor(chunkdb::ConnectionInfo{.id = UINT64_MAX, .user = "bot", .peer = "127.0.0.1", .state = "idle", .statement = ""});
        visitor(chunkdb::ConnectionInfo{.id = 1U, .user = "", .peer = "local", .state = "running", .statement = "RESTORE",
            .progress = chunkdb::StatementProgress{.files_done = 1U, .files_total = 3U, .bytes_done = 10U, .bytes_total = UINT64_MAX}});
    };
    const std::string expected = "*2\r\n%6\r\n$2\r\nid\r\n(18446744073709551615\r\n$4\r\nuser\r\n$3\r\nbot\r\n$4\r\npeer\r\n$9\r\n127.0.0.1\r\n$5\r\nstate\r\n$4\r\nidle\r\n$9\r\nstatement\r\n_\r\n$8\r\nprogress\r\n_\r\n"
        "%6\r\n$2\r\nid\r\n:1\r\n$4\r\nuser\r\n_\r\n$4\r\npeer\r\n$5\r\nlocal\r\n$5\r\nstate\r\n$7\r\nrunning\r\n$9\r\nstatement\r\n$7\r\nRESTORE\r\n"
        "$8\r\nprogress\r\n%4\r\n$10\r\nfiles_done\r\n:1\r\n$11\r\nfiles_total\r\n:3\r\n$10\r\nbytes_done\r\n:10\r\n$11\r\nbytes_total\r\n(18446744073709551615\r\n";
    callbacks->max_response_bytes = expected.size();
    ExpectReply(server.Run(admin, "SHOW CONNECTIONS"), expected);
    --callbacks->max_response_bytes;
    ExpectError(server.Run(admin, "SHOW CONNECTIONS"), "OUT_OF_RANGE reason=response_limit");
    callbacks->max_response_bytes = expected.size();
    ExpectReply(server.Run(admin, "BEGIN"), "+OK\r\n");
    ExpectReply(server.Run(admin, "SHOW CONNECTIONS"), expected);
    admin.transaction->Abort("-ERR CONFLICT reason=test\r\n");
    ExpectReply(server.Run(admin, "SHOW CONNECTIONS"), expected);
    ExpectReply(server.Run(admin, "CANCEL 71"), not_cancelled);
    assert(admin.transaction && admin.transaction->aborted);
    ExpectReply(server.Run(admin, "ROLLBACK"), "+OK\r\n");
    callbacks->enumerate = [](const auto&, const auto&) {};
    callbacks->max_response_bytes = 4U;
    ExpectReply(server.Run(admin, "SHOW CONNECTIONS"), "*0\r\n");
    callbacks->max_response_bytes = 3U;
    ExpectError(server.Run(admin, "SHOW CONNECTIONS"), "OUT_OF_RANGE reason=response_limit");
    callbacks->enumerate = [](const auto&, const auto& visitor) {
        for (unsigned i = 0U; i < 10U; ++i)
            visitor(chunkdb::ConnectionInfo{.id = i, .user = "", .peer = "", .state = "idle", .statement = ""});
    };
    callbacks->max_response_bytes = 10000U;
    const auto ten = server.Run(admin, "SHOW CONNECTIONS");
    assert(ten.starts_with("*10\r\n"));
    callbacks->max_response_bytes = ten.size();
    ExpectReply(server.Run(admin, "SHOW CONNECTIONS"), ten);
    --callbacks->max_response_bytes;
    ExpectError(server.Run(admin, "SHOW CONNECTIONS"), "OUT_OF_RANGE reason=response_limit");
    // Control access must stop matching a retired user, even after name reuse:
    // the session of the dropped user controls nothing and closes.
    server.users->Drop("bot");
    server.users->Create("bot", chunkdb::scram::ParseVerifier(VerifierText("secret")), false);
    const auto before_retired = calls;
    ExpectError(server.Run(bot, "CANCEL 71"), "AUTH_REQUIRED reason=user_dropped");
    assert(bot.close_after_reply && calls == before_retired);
    Server plain(false);
    SessionState anonymous;
    ExpectReply(plain.Run(anonymous, "HELLO 3").substr(0U, 1U), "%");
    anonymous.connection_controls = callbacks;
    ExpectReply(plain.Run(anonymous, "CANCEL 71"), not_cancelled);
    assert(seen.admin_all);
}

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "controls") { TestSessionControls(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "read_only") { TestReadOnly(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "stale_auth") { TestStaleAuthenticationProofs(); TestStaleLoginAfterBindingRequirementChange(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "admission") { TestUserLimitStatementsAndAdmissionHook(); return 0; }
    if (argc != 1) return 2;
    TestAtomicRightsLists();
    TestSessionControls();
    TestVerifierAndGrantBounds();
    TestLogin();
    TestUnknownUserChallengeShape();
    TestStaleAuthenticationProofs();
    TestUserLimitStatementsAndAdmissionHook();
    TestRights();
    TestRightsFollowTheTableUsed();
    TestCatalogWatchRightsDuringAdmission();
    TestServerRights();
    TestPrefixGrants();
    TestRenameTableGrants();
    TestRenameGrantFailures();
    TestRenamePrefixGrants();
    TestRecreatedUser();
    TestConditionalUsers();
    TestConcurrentConditionalUsers();
    TestChannelBinding();
    TestRequiredChannelBinding();
    TestStaleLoginAfterBindingRequirementChange();
    TestCredentialsChangedDuringLogin();
    TestTwoVerifiers();
    TestTwoVerifiersDuringLogin();
    TestWithoutUsers();
    TestTableGrantsWithAuthenticationDisabled();
    TestReadOnly();
    TestFailedDropFinishesGrantCleanup();
    TestCatalogKeepsGrantsWithLocalNames();
    return 0;
}
