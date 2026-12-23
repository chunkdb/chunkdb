// Commits with an ID (docs/protocol/request-ids.md): repeats, reused IDs,
// waiting for the running commit, SHOW COMMIT, the window and byte bound,
// restarts, table lifecycle, backups, WAL archives and damage to the retained
// results.

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "archive_txn_cuts.hpp"
#include "backup.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "request_framing.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_requests.hpp"
#include "txn_test_utils.hpp"
#include "verify.hpp"
#include "wal_archive.hpp"
#include "wal_archive_test_utils.hpp"

namespace chunkdb {
struct WalArchiveTestAccess {
    static void Stop(TableCatalog& catalog) { catalog.archiver_->Stop(false); }
};
}  // namespace chunkdb

namespace {

using chunkdb::CommandEngine;
using chunkdb::TableCatalog;
using chunkdb::test::ScopedTempDir;
using namespace std::chrono_literals;
using Parameters = std::vector<std::optional<std::string>>;

std::atomic<std::uint64_t> clock_ms{1'700'000'000'000U};
std::uint64_t TestClock() { return clock_ms.load(); }

void Fail(std::string_view what, const std::string& reply) {
    std::fprintf(stderr, "expected %.*s, got '%s'\n", static_cast<int>(what.size()), what.data(), reply.c_str());
    assert(false);
}

void Expect(const std::string& reply, std::string_view want) {
    if (reply != want) Fail(want, reply);
}

void ExpectError(const std::string& reply, std::string_view start) {
    if (!reply.starts_with("-ERR " + std::string(start))) Fail(start, reply);
}

std::string ExpectRevision(std::string reply) {
    if (!reply.starts_with(':')) Fail("a revision", reply);
    return reply;
}

std::string Little(std::uint64_t value) {
    std::string bytes(8U, '\0');
    for (std::size_t i = 0U; i < bytes.size(); ++i) bytes[i] = static_cast<char>(static_cast<std::uint8_t>(value >> (8U * i)));
    return bytes;
}

template <class Call>
bool Throws(Call&& call) {
    try { call(); } catch (const std::exception&) { return true; }
    return false;
}

using Configure = std::function<void(chunkdb::CatalogConfig&)>;

struct Server {
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    chunkdb::SessionState session;

    explicit Server(const std::filesystem::path& dir, const Configure& configure = {}) {
        chunkdb::CatalogConfig config;
        config.data_dir = dir;
        if (configure) configure(config);
        catalog = std::make_shared<TableCatalog>(config);
        engine = std::make_unique<CommandEngine>(
            chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = 60s}, catalog);
        Greet(session);
    }
    void Greet(chunkdb::SessionState& other) { assert(engine->Execute(other, "HELLO 3\r\n").starts_with('%')); }
    std::string Run(const std::string& line, const Parameters& parameters = {}) {
        return engine->Execute(session, line + "\r\n", parameters);
    }
    void Tables() {
        Expect(Run("CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n");
        Expect(Run("CREATE TABLE other (n u16) CHUNK 4 x 4"), "+OK\r\n");
    }
    std::string Value(const std::string& table = "t") { return Run("GET BLOCK 0 0 FROM " + table); }
    std::string Revision() {
        const auto lease = catalog->Require("t")->Acquire();
        return ":" + std::to_string(lease->store().GetChunkVersion(0, 0)) + "\r\n";
    }
};

std::string Row(std::uint64_t n) { return "*1\r\n:" + std::to_string(n) + "\r\n"; }

void ExpectClean(const std::filesystem::path& dir) {
    std::ostringstream report;
    const auto checked = chunkdb::VerifyDataDirectory(dir, report);
    if (checked.errors != 0U) Fail("a clean directory", report.str());
}

void RepeatedWrites() {
    ScopedTempDir dir("chunkdb-id-writes");
    Server s(dir.path());
    s.Tables();
    const auto first = ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 5 ID $1", {"w1"}));
    Expect(first, s.Revision());
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 6"));
    const auto later = s.Revision();
    Expect(s.Run("SET BLOCK 0 0 IN t n = 5 ID $1", {"w1"}), first);
    Expect(s.Value(), Row(6U));
    Expect(s.Revision(), later);

    // The ID belongs to its statement, parameters and tag.
    ExpectError(s.Run("SET BLOCK 0 0 IN t n = 7 ID $1", {"w1"}), "INVALID_ARGUMENT reason=id_reused ");
    ExpectError(s.Run("SET BLOCK 0 0 IN t n = 5 TAG $1 ID $2", {"a", "w1"}), "INVALID_ARGUMENT reason=id_reused ");
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = $1 ID $2", {Little(8U), "w2"}));
    ExpectError(s.Run("SET BLOCK 0 0 IN t n = $1 ID $2", {Little(9U), "w2"}), "INVALID_ARGUMENT reason=id_reused ");
    Expect(s.Value(), Row(8U));

    // A computed value is applied once.
    const auto added = ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = n + 1 ID $1", {"add"}));
    Expect(s.Run("SET BLOCK 0 0 IN t n = n + 1 ID $1", {"add"}), added);
    Expect(s.Value(), Row(9U));

    // The condition held once, and it need not hold for the repeat.
    const auto current = s.Revision().substr(1U, s.Revision().size() - 3U);
    const auto conditional = "SET BLOCK 0 0 IN t n = 10 IF VERSION " + current + " ID $1";
    const auto applied = ExpectRevision(s.Run(conditional, {"if"}));
    Expect(s.Run(conditional, {"if"}), applied);
    // A refused write leaves its ID free for another statement.
    ExpectError(s.Run("SET BLOCK 0 0 IN t n = 11 IF VERSION 1 ID $1", {"free"}), "VERSION_MISMATCH ");
    ExpectError(s.Run("SET BLOCK 0 0 IN t n = 11 IF n = 1 ID $1", {"free"}), "CONDITION_FAILED ");
    Expect(s.Run("SHOW COMMIT $1", {"free"}), "_\r\n");
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 11 IF n = 10 ID $1", {"free"}));

    // The repeat of RETURNING keeps the revision, not the rows.
    const std::string returning = "SET BLOCK 0 0 IN t n = n + 1 RETURNING NEW n ID $1";
    const auto rows = s.Run(returning, {"rows"});
    const auto revision = s.Revision();
    Expect(rows, "%3\r\n$7\r\napplied\r\n#t\r\n$7\r\nversion\r\n" + revision + "$4\r\nrows\r\n*1\r\n*3\r\n:0\r\n:0\r\n:12\r\n");
    Expect(s.Run(returning, {"rows"}), "%3\r\n$7\r\napplied\r\n#t\r\n$7\r\nversion\r\n" + revision + "$4\r\nrows\r\n_\r\n");

    // An unchanged write still commits, so that its ID has a revision.
    const auto unchanged = ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 12 ID $1", {"same"}));
    assert(unchanged != revision);
    Expect(unchanged, s.Revision());

    const auto batch = ExpectRevision(s.Run("SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n = 20), (SET 1 0 n = 21) ID $1", {"batch"}));
    ExpectRevision(s.Run("DELETE BLOCK 1 0 FROM t"));
    Expect(s.Run("SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n = 20), (SET 1 0 n = 21) ID $1", {"batch"}), batch);
    Expect(s.Run("GET BLOCK 1 0 FROM t"), "_\r\n");
    const auto absent = "SET CHUNK 5 5 IN t BLOCKS (SET 20 20 n = 1) IF ABSENT ID $1";
    const auto created = ExpectRevision(s.Run(absent, {"absent"}));
    Expect(s.Run(absent, {"absent"}), created);
    ExpectError(s.Run(absent, {"absent 2"}), "VERSION_MISMATCH ");
    const auto deleted = ExpectRevision(s.Run("DELETE BLOCK 0 0 FROM t ID $1", {"del"}));
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1"));
    Expect(s.Run("DELETE BLOCK 0 0 FROM t ID $1", {"del"}), deleted);
    Expect(s.Value(), Row(1U));

    ExpectError(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {std::nullopt}), "INVALID_ARGUMENT ");
    ExpectError(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {""}), "INVALID_ARGUMENT ");
    ExpectError(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {std::string(65U, 'x')}), "OUT_OF_RANGE ");
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {std::string(64U, 'x')}));
}

std::string Transaction(Server& s, const Parameters& id, const std::vector<std::string>& lines) {
    Expect(s.Run("BEGIN ID $1", id), "+OK\r\n");
    for (const auto& line : lines) (void)s.Run(line);
    auto reply = s.Run("COMMIT");
    assert(s.session.transaction == nullptr);
    return reply;
}

void RepeatedTransactions() {
    ScopedTempDir dir("chunkdb-id-transactions");
    Server s(dir.path());
    s.Tables();
    const std::vector<std::string> both{"GET BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = 1", "SET BLOCK 0 0 IN other n = 2"};
    const auto first = Transaction(s, {"both"}, both);
    assert(first.starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n$8\r\nversions\r\n%2\r\n"));
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 3"));
    // The same statements read other values this time; nothing is written.
    Expect(Transaction(s, {"both"}, both), first);
    Expect(s.Value(), Row(3U));

    // Another body, a missing statement and another BEGIN are other requests.
    ExpectError(Transaction(s, {"both"}, {"SET BLOCK 0 0 IN t n = 9"}), "INVALID_ARGUMENT reason=id_reused ");
    ExpectError(Transaction(s, {"both"}, {both[1], both[2]}), "INVALID_ARGUMENT reason=id_reused ");
    Expect(s.Run("BEGIN TAG $1 ID $2", {"tag", "both"}), "+OK\r\n");
    for (const auto& line : both) (void)s.Run(line);
    ExpectError(s.Run("COMMIT"), "INVALID_ARGUMENT reason=id_reused ");
    // So is one whose extra statement failed.
    auto failed = both;
    failed.push_back("SET BLOCK 0 0 IN t nothing = 1");
    ExpectError(Transaction(s, {"both"}, failed), "INVALID_ARGUMENT reason=id_reused ");
    Expect(s.Value(), Row(3U));
    Expect(s.Value("other"), Row(2U));

    // One table answers the same shape, also when nothing changed.
    const auto one = Transaction(s, {"one"}, {"SET BLOCK 0 0 IN t n = 3"});
    Expect(one, "%2\r\n$3\r\ntxn\r\n:2\r\n$8\r\nversions\r\n%1\r\n$1\r\nt\r\n" + s.Revision());
    Expect(Transaction(s, {"one"}, {"SET BLOCK 0 0 IN t n = 3"}), one);

    // Statements that do not touch data are not compared.
    Expect(s.Run("BEGIN ID $1", {"one"}), "+OK\r\n");
    Expect(s.Run("PING"), "+PONG\r\n");
    (void)s.Run("SET BLOCK 0 0 IN t n = 3");
    Expect(s.Run("COMMIT"), one);

    Expect(Transaction(s, {"reads"}, {"GET BLOCK 0 0 FROM t"}), "_\r\n");
    Expect(s.Run("SHOW COMMIT $1", {"reads"}), "_\r\n");
    Expect(s.Run("BEGIN ID $1", {"rolled back"}), "+OK\r\n");
    (void)s.Run("SET BLOCK 0 0 IN t n = 4");
    ExpectError(s.Run("SET BLOCK 0 0 IN t n = 5 ID $1", {"inside"}), "INVALID_ARGUMENT ");
    ExpectError(s.Run("SHOW COMMIT $1", {"both"}), "INVALID_ARGUMENT ");
    Expect(s.Run("ROLLBACK"), "+OK\r\n");
    Expect(s.Run("SHOW COMMIT $1", {"rolled back"}), "_\r\n");
    Expect(s.Value(), Row(3U));
}

// COMMIT past the transaction's lifetime writes nothing and leaves the ID
// free. The result of an earlier commit is still answered.
void ExpiredTransactionFreesItsId() {
    ScopedTempDir dir("chunkdb-id-expired");
    Server s(dir.path());
    s.Tables();
    const auto expire = [&] { s.session.transaction->started -= 60s; };
    const std::vector<std::string> body{"SET BLOCK 0 0 IN t n = 1", "SET AREA 0 0 TO 0 0 IN other n = 2 WHERE NOT EXISTS"};
    // Before the first snapshot, then with writes in one table and in two.
    for (std::size_t writes = 0U; writes <= body.size(); ++writes) {
        Expect(s.Run("BEGIN ID $1", {"late"}), "+OK\r\n");
        for (std::size_t i = 0U; i < writes; ++i) assert(!s.Run(body[i]).starts_with('-'));
        expire();
        ExpectError(s.Run("COMMIT"), "CONFLICT reason=duration ");
        assert(s.session.transaction == nullptr);
        Expect(s.Run("SHOW COMMIT $1", {"late"}), "_\r\n");
    }
    Expect(s.Value(), "_\r\n");
    for (const std::string line : {"SET AREA 0 0 TO 0 0 IN t n = 3", "DELETE AREA 0 0 TO 0 0 FROM t"}) {
        Expect(s.Run("BEGIN"), "+OK\r\n");
        Expect(s.Run("SET BLOCK 0 0 IN t n = 2"), "_\r\n");
        expire();
        ExpectError(s.Run(line), "CONFLICT reason=duration ");
        Expect(s.Run("ROLLBACK"), "+OK\r\n");
    }
    const auto first = Transaction(s, {"late"}, body);
    assert(first.starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n$8\r\nversions\r\n%2\r\n"));
    Expect(s.Run("BEGIN ID $1", {"late"}), "+OK\r\n");
    for (const auto& line : body) (void)s.Run(line);
    expire();
    Expect(s.Run("COMMIT"), first);
    Expect(s.Value(), Row(1U));
    Expect(s.Value("other"), Row(2U));
}

void ShowCommitReports() {
    ScopedTempDir dir("chunkdb-id-show");
    Server s(dir.path());
    s.Tables();
    Expect(s.Run("SHOW COMMIT $1", {"none"}), "_\r\n");
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"w"}));
    Expect(s.Run("SHOW COMMIT $1", {"w"}), "%3\r\n$3\r\ntxn\r\n:1\r\n$8\r\nversions\r\n%1\r\n$1\r\nt\r\n" + s.Revision() +
        "$10\r\ndurability\r\n$6\r\nsynced\r\n");
}

void SurvivesLifecycleAndRestart() {
    ScopedTempDir dir("chunkdb-id-lifecycle");
    const std::vector<std::string> body{"SET BLOCK 1 1 IN t n = 7", "SET BLOCK 1 1 IN other n = 8"};
    std::string write;
    std::string group;
    {
        Server s(dir.path(), [](auto& config) { config.default_options.durability_mode = chunkdb::DurabilityMode::kRelaxed; });
        s.Tables();
        write = ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"write"}));
        group = Transaction(s, {"group"}, body);
        // Checkpoints and other owners of WAL bytes do not hold the results.
        s.catalog->Require("t")->Acquire()->store().CheckpointForTests(0, 0);
        Expect(s.Run("SWAP TABLES t, other"), "+OK\r\n");
        Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"write"}), write);
        Expect(s.Run("DROP TABLE other"), "+OK\r\n");
        Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"write"}), write);
        // The repeat conflicts with the dropped table before its COMMIT.
        Expect(Transaction(s, {"group"}, body), group);
        Expect(s.Run("DROP TABLE t"), "+OK\r\n");
        Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"write"}), write);
        ExpectError(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"new"}), "NO_TABLE ");
        // A server reads the frames of the repeat without the table's columns.
        const auto plan = s.engine->PlanPayload(s.session, "SET BLOCK 0 0 IN t n = 1 ID $1\r\n");
        assert(plan.plan == CommandEngine::PayloadPlan::kParameters && plan.parameter_limits.size() == 1U);
    }
    ExpectClean(dir.path());
    Server again(dir.path());
    again.Tables();
    Expect(again.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"write"}), write);
    Expect(Transaction(again, {"group"}, body), group);
    Expect(again.Value(), "_\r\n");
    assert(Transaction(again, {"next"}, body).starts_with("%2\r\n$3\r\ntxn\r\n:3\r\n"));
}

// A statement refused before its frames are read is part of the transcript.
void DrainedStatements() {
    ScopedTempDir dir("chunkdb-id-drained");
    Server s(dir.path());
    s.Tables();
    const std::string line = "SET BLOCK 0 0 IN other n = $1\r\n";
    const auto body = Little(5U);
    Expect(s.Run("BEGIN ID $1", {"gone"}), "+OK\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    Expect(s.engine->Execute(s.session, line, Parameters{body}), "_\r\n");
    const auto first = s.Run("COMMIT");
    assert(first.starts_with("%2\r\n"));
    Expect(s.Run("DROP TABLE other"), "+OK\r\n");
    const auto repeat = [&](const std::string& bytes, bool drained) {
        Expect(s.Run("BEGIN ID $1", {"gone"}), "+OK\r\n");
        const auto unread = s.engine->PlanPayload(s.session, line);
        assert(unread.plan == CommandEngine::PayloadPlan::kDiscard && unread.transcript != nullptr);
        if (drained) {
            chunkdb::server_detail::ParameterFrameDecoder decoder({.frame_count = unread.frame_count, .discard = true,
                .transcript = unread.transcript});
            chunkdb::server_detail::PendingLineBuffer pending;
            const auto frame = "$" + std::to_string(bytes.size()) + "\r\n" + bytes + "\r\n";
            bool complete = false;
            for (const char byte : frame) {
                pending.append(&byte, 1U);
                complete = decoder.Consume(pending, 1024U);
            }
            assert(complete);
        }
        ExpectError(s.engine->RejectPayload(s.session, line, unread.reject_response), "NO_TABLE ");
        return s.Run("COMMIT");
    };
    // The order of the statements differs from the first request.
    ExpectError(repeat(body, true), "INVALID_ARGUMENT reason=id_reused ");
    ExpectError(repeat(body, false), "INVALID_ARGUMENT reason=id_transcript ");
    Expect(s.Run("BEGIN ID $1", {"gone"}), "+OK\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN t n = 1"), "_\r\n");
    const auto unread = s.engine->PlanPayload(s.session, line);
    chunkdb::server_detail::ParameterFrameDecoder decoder({.frame_count = unread.frame_count, .discard = true,
        .transcript = unread.transcript});
    chunkdb::server_detail::PendingLineBuffer pending;
    const auto frame = "$8\r\n" + body + "\r\n";
    pending.append(frame.data(), frame.size());
    assert(decoder.Consume(pending, 1024U));
    // The snapshot has no such table, so the repeat ends in a conflict.
    ExpectError(s.engine->RejectPayload(s.session, line, unread.reject_response), "CONFLICT reason=table_changed ");
    Expect(s.Run("COMMIT"), first);
}

// A statement the connection announced and then refused before it ran leaves
// its transaction without a complete transcript.
void UnrunStatements() {
    ScopedTempDir dir("chunkdb-id-unrun");
    Server s(dir.path());
    s.Tables();
    const std::vector<std::string> lines{"SET BLOCK 0 0 IN t n = 1", "SET BLOCK 1 0 IN t n = 2"};
    const auto send = [&](const std::string& line, bool run) {
        const auto plan = s.engine->PlanPayload(s.session, line + "\r\n");
        assert(plan.plan == CommandEngine::PayloadPlan::kNone);
        return run ? s.Run(line) : std::string{};
    };
    const auto transaction = [&](bool second_runs) {
        Expect(s.Run("BEGIN ID $1", {"unrun"}), "+OK\r\n");
        Expect(send(lines[0], true), "_\r\n");
        (void)send(lines[1], second_runs);
        // A COMMIT that did not run can be sent again.
        (void)send("COMMIT", false);
        Expect(send("PING", true), "+PONG\r\n");
        return send("COMMIT", true);
    };
    ExpectError(transaction(false), "INVALID_ARGUMENT reason=id_transcript ");
    assert(s.session.transaction == nullptr);
    Expect(s.Value(), "_\r\n");
    Expect(s.Run("SHOW COMMIT $1", {"unrun"}), "_\r\n");
    const auto first = transaction(true);
    assert(first.starts_with("%2\r\n"));
    ExpectError(transaction(false), "INVALID_ARGUMENT reason=id_transcript ");
    Expect(transaction(true), first);
}

void WindowAndByteBound() {
    chunkdb::SetUnixMillisClockForTests(&TestClock);
    {
        ScopedTempDir dir("chunkdb-id-window");
        const Configure window = [](auto& config) { config.request_id_window = 1000ms; };
        std::string first;
        {
            Server s(dir.path(), window);
            s.Tables();
            first = ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"w"}));
            clock_ms += 999U;
            Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"w"}), first);
        }
        {
            Server s(dir.path(), window);
            Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"w"}), first);
            clock_ms += 1U;
            Expect(s.Run("SHOW COMMIT $1", {"w"}), "_\r\n");
            // Past the window the ID names a new request.
            ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 2 ID $1", {"w"}));
        }
        Server s(dir.path(), window);
        ExpectError(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"w"}), "INVALID_ARGUMENT reason=id_reused ");
    }
    {
        ScopedTempDir dir("chunkdb-id-bytes");
        // Two results of a one-letter table and one-byte IDs.
        const auto bytes = 2U * (68U + 88U + 1U + 32U + 1U + 1U + chunkdb::kTxnRequestOverheadBytes);
        const Configure bound = [bytes](auto& config) { config.request_id_max_bytes = bytes; };
        const auto known = [](Server& s, const char* id) { return s.Run("SHOW COMMIT $1", {id}) != "_\r\n"; };
        {
            Server s(dir.path(), bound);
            s.Tables();
            for (const auto* id : {"1", "2", "3"}) ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {id}));
            assert(!known(s, "1") && known(s, "2") && known(s, "3"));
        }
        {
            Server s(dir.path(), bound);
            assert(!known(s, "1") && known(s, "2") && known(s, "3"));
        }
        Server small(dir.path(), [](auto& config) { config.request_id_max_bytes = 64U; });
        const auto before = small.Revision();
        ExpectError(small.Run("SET BLOCK 0 0 IN t n = 9 ID $1", {"4"}), "INVALID_ARGUMENT reason=id_result_too_large ");
        Expect(small.Revision(), before);
        Expect(small.Value(), Row(1U));
        ExpectRevision(small.Run("SET BLOCK 0 0 IN t n = 9"));
    }
    chunkdb::SetUnixMillisClockForTests(nullptr);
}

chunkdb::CommitGroupDecision Decision(const chunkdb::CommitRequestBinding& request, std::uint64_t txn) {
    chunkdb::CommitGroupDecision decision;
    decision.directory_id.fill(1U);
    decision.id.fill(2U);
    decision.durability = chunkdb::CommitGroupDurability::kSynced;
    decision.txn = txn;
    decision.created_ms = chunkdb::UnixMillisNow();
    decision.request = request;
    chunkdb::CommitGroupId epoch{};
    epoch.fill(3U);
    decision.versions.push_back({epoch, txn, "t"});
    return decision;
}

void LedgerOrdersDuplicates() {
    ScopedTempDir dir("chunkdb-id-ledger");
    const auto file = dir.path() / chunkdb::kTxnRequestsFile;
    const auto later = [] { return std::chrono::steady_clock::now() + 60s; };
    chunkdb::CommitRequestBinding request{.user = "ann", .id = {'x'}, .fingerprint = {}};
    request.fingerprint.fill(9U);
    chunkdb::TxnRequestLedger ledger(file, 600s, 1U << 20U);
    {
        std::optional<chunkdb::TxnRequestHold> owner(ledger.Admit(request, later(), {}));
        assert(!owner->retained());
        // The repeat cannot run beside its owner, and gives up at its deadline.
        assert(Throws([&] { (void)ledger.Admit(request, std::chrono::steady_clock::now(), {}); }));
        // Another user's ID is another ID.
        auto other = request;
        other.user = "bob";
        assert(!ledger.Admit(other, later(), {}).retained());
        auto waiting = std::async(std::launch::async, [&] { return ledger.Admit(request, later(), {}).retained(); });
        ledger.Begin(Decision(request, 1U));
        ledger.Append();
        owner.reset();
        const auto retained = waiting.get();
        assert(retained && retained->txn == 1U && retained->members.empty());
        assert(!ledger.Find({"bob", "x"}, later(), {}));
    }
    {
        // An owner that did not commit leaves the ID to the waiting repeat.
        auto second = request;
        second.id = {'y'};
        std::optional<chunkdb::TxnRequestHold> owner(ledger.Admit(second, later(), {}));
        auto waiting = std::async(std::launch::async, [&] { return ledger.Admit(second, later(), {}).retained().has_value(); });
        ledger.Begin(Decision(second, 2U));
        owner.reset();
        assert(!waiting.get());
        // An unsettled commit answers neither way until a restart.
        ledger.Begin(Decision(second, 2U));
        ledger.Fail();
        assert(Throws([&] { (void)ledger.Admit(second, later(), {}); }));
        assert(Throws([&] { (void)ledger.Find({"ann", "y"}, later(), {}); }));
        assert(ledger.Find({"ann", "x"}, later(), {}));
    }

    // Dead records leave the file when they outgrow the live ones.
    const auto dead = dir.path() / "dead";
    constexpr std::size_t kBound = 100U * 1024U;
    constexpr std::uint64_t kCommits = 60U;
    chunkdb::TxnRequestLedger tight(dead, 600s, kBound);
    std::uint64_t appended = 0U;
    for (std::uint64_t txn = 1U; txn <= kCommits; ++txn) {
        const auto decision = chunkdb::archive_test::LargeResult(txn);
        appended += chunkdb::SerializeCommitGroupDecision(decision).size();
        tight.Begin(decision);
        tight.Append();
    }
    const auto left = std::filesystem::file_size(dead);
    assert(appended > 2U * left && left < 1024U * 1024U + 4U * kBound);
    chunkdb::CommitGroupId directory{};
    directory.fill(1U);
    chunkdb::TxnRequestLedger reopened(dead, 600s, kBound);
    reopened.Load(directory);
    const auto known = [&](std::uint64_t txn) {
        return reopened.Find({"ann", std::string(1U, static_cast<char>(txn))}, later(), {}).has_value();
    };
    assert(reopened.LastTxn() == kCommits && known(kCommits) && known(kCommits - 1U) && !known(1U));
}

std::vector<std::uint64_t> Range(std::uint64_t first, std::uint64_t last) {
    std::vector<std::uint64_t> txns(static_cast<std::size_t>(last - first + 1U));
    std::iota(txns.begin(), txns.end(), first);
    return txns;
}

// The transactions of a complete inventory file of the test directory.
std::vector<std::uint64_t> TxnsIn(const std::filesystem::path& file) {
    chunkdb::CommitGroupId directory{};
    directory.fill(1U);
    std::vector<std::uint64_t> txns;
    const auto extent = chunkdb::ReadTxnRequests(file, directory,
        [&](std::vector<std::uint8_t>&&, chunkdb::CommitGroupDecision&& result) { txns.push_back(result.txn); });
    assert(extent && extent->bytes == extent->file_bytes);
    return txns;
}

// The memory keeps two of these results. The file keeps all that the archive
// does not have.
void ArchivedLedgerKeepsUnshippedResults() {
    ScopedTempDir dir("chunkdb-id-archived-ledger");
    const auto file = dir.path() / "live";
    constexpr std::size_t kBound = 100U * 1024U;
    chunkdb::CommitGroupId directory{};
    directory.fill(1U);
    const auto commit = [](chunkdb::TxnRequestLedger& ledger, std::uint64_t first, std::uint64_t last) {
        for (auto txn = first; txn <= last; ++txn) {
            ledger.Begin(chunkdb::archive_test::LargeResult(txn));
            ledger.Append();
        }
    };
    const auto shipped = [&](const chunkdb::TxnRequestSuffix& suffix) {
        const auto path = dir.path() / "shipped";
        chunkdb::AtomicWriteStream(path, [&](const chunkdb::AtomicFileSink& sink) { suffix.Write(sink); }, false, false);
        return TxnsIn(path);
    };
    chunkdb::TxnRequestLedger ledger(file, 600s, kBound);
    ledger.SetArchiveFloor(0U);
    assert(!ledger.ArchiveSuffix() && ledger.UnarchivedBytes() == 0U);
    commit(ledger, 1U, 60U);
    assert(TxnsIn(file) == Range(1U, 60U));
    const auto suffix = ledger.ArchiveSuffix();
    assert(suffix && suffix->last_txn == 60U && suffix->bytes == ledger.UnarchivedBytes());
    assert(suffix->bytes == std::filesystem::file_size(file) - chunkdb::kTxnRequestsHeaderBytes);
    commit(ledger, 61U, 70U);
    assert(TxnsIn(file) == Range(1U, 70U));
    ledger.SetArchiveFloor(60U);
    const auto unarchived = ledger.UnarchivedBytes();
    assert(unarchived == std::filesystem::file_size(file) - chunkdb::kTxnRequestsHeaderBytes - suffix->bytes);
    for (const auto* copy : {"unreplaced", "replaced"}) std::filesystem::copy_file(file, dir.path() / copy);

    // The next append writes the file again, without the archived results.
    commit(ledger, 71U, 71U);
    assert(TxnsIn(file) == Range(61U, 71U));
    // The archiver can still read what it took before.
    assert(shipped(*suffix) == Range(1U, 60U));
    // The floor never falls.
    ledger.SetArchiveFloor(3U);
    assert(shipped(ledger.ArchiveSuffix().value()) == Range(61U, 71U));

    // A restart finds the same suffix, and a seal of the last run can raise it.
    chunkdb::TxnRequestLedger again(file, 600s, kBound);
    again.Load(directory);
    again.SetArchiveFloor(60U);
    assert(again.UnarchivedBytes() == ledger.UnarchivedBytes());
    again.SetArchiveFloor(65U);
    const auto rest = again.ArchiveSuffix();
    assert(rest && rest->last_txn == 71U && shipped(*rest) == Range(66U, 71U));
    again.SetArchiveFloor(71U);
    assert(!again.ArchiveSuffix() && again.UnarchivedBytes() == 0U);

    if (!chunkdb::kFailpointsCompiled) return;
    // A rewrite that failed before it replaced the file changes nothing. After
    // that, the known extent is of the old file.
    const auto failed = [&](const char* copy, const char* failpoint) {
        auto broken = std::make_unique<chunkdb::TxnRequestLedger>(dir.path() / copy, 600s, kBound);
        broken->Load(directory);
        broken->SetArchiveFloor(60U);
        assert(broken->UnarchivedBytes() == unarchived);
        const chunkdb::txn_test::ScopedEnv failure(failpoint, "1");
        assert(Throws([&] { commit(*broken, 71U, 71U); }));
        broken->Fail();
        return broken;
    };
    const auto unreplaced = failed("unreplaced", "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE");
    assert(shipped(unreplaced->ArchiveSuffix().value()) == Range(61U, 70U));
    const auto replaced = failed("replaced", "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
    assert(Throws([&] { (void)replaced->ArchiveSuffix(); }));
    assert(TxnsIn(dir.path() / "replaced") == Range(61U, 71U));
}

void SelectionKeepsWhatAServerWouldKnow() {
    chunkdb::CommitGroupId directory{};
    directory.fill(1U);
    const auto result = [](std::uint64_t txn, char id, std::uint64_t created_ms) {
        chunkdb::CommitRequestBinding request{.user = "ann", .id = {static_cast<std::uint8_t>(id)}, .fingerprint = {}};
        request.fingerprint.fill(9U);
        auto decision = Decision(request, txn);
        decision.created_ms = created_ms;
        return decision;
    };
    const auto add = [](chunkdb::TxnRequestSelection& selection, const chunkdb::CommitGroupDecision& decision) {
        selection.Add(chunkdb::SerializeCommitGroupDecision(decision), decision);
    };
    const auto kept = [&](chunkdb::TxnRequestSelection& selection) {
        std::vector<std::uint64_t> txns;
        for (const auto& record : selection.Take()) txns.push_back(chunkdb::ParseCommitGroupDecision(record, directory).txn);
        return txns;
    };
    const auto one = chunkdb::SerializeCommitGroupDecision(result(1U, 'a', 1U)).size() + 4U + chunkdb::kTxnRequestOverheadBytes;
    {
        // The window ends at the restore point. A clock can also run ahead.
        chunkdb::TxnRequestSelection selection(100U, 100U * one, 1000U);
        add(selection, result(1U, 'a', 900U));
        add(selection, result(2U, 'b', 901U));
        add(selection, result(3U, 'c', 1500U));
        assert(kept(selection) == Range(2U, 3U));
    }
    {
        // The last commit with an ID counts, in any order of the files.
        chunkdb::TxnRequestSelection selection(100U, 100U * one, 1000U);
        add(selection, result(1U, 'a', 1000U));
        add(selection, result(4U, 'a', 1000U));
        add(selection, result(3U, 'a', 1000U));
        add(selection, result(4U, 'a', 1000U));
        assert(Throws([&] { add(selection, result(4U, 'b', 1000U)); }));
        assert(kept(selection) == Range(4U, 4U));
    }
    // The oldest leave first, and a second copy does not bring them back.
    chunkdb::TxnRequestSelection selection(100U, 2U * one, 1000U);
    for (const auto txn : {3U, 1U, 2U, 1U}) add(selection, result(txn, static_cast<char>('a' + txn), 1000U));
    assert(kept(selection) == Range(2U, 3U));
}

void ConcurrentDuplicates() {
    ScopedTempDir dir("chunkdb-id-concurrent");
    Server s(dir.path());
    s.Tables();
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 0"));
    std::array<chunkdb::SessionState, 4> sessions;
    for (auto& session : sessions) s.Greet(session);
    for (const auto* id : {"a", "b", "c"}) {
        std::vector<std::future<std::string>> replies;
        for (auto& session : sessions)
            replies.push_back(std::async(std::launch::async, [&] {
                return s.engine->Execute(session, "SET BLOCK 0 0 IN t n = n + 1 ID $1\r\n", Parameters{id});
            }));
        const auto first = ExpectRevision(replies.front().get());
        for (std::size_t i = 1U; i < replies.size(); ++i) Expect(replies[i].get(), first);
    }
    Expect(s.Value(), Row(3U));
}

void DamagedResultsStopTheStart() {
    ScopedTempDir dir("chunkdb-id-damage");
    {
        Server s(dir.path());
        s.Tables();
        for (const auto* id : {"1", "2"}) ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {id}));
    }
    ExpectClean(dir.path());
    const auto file = dir.path() / chunkdb::kTxnRequestsFile;
    const auto saved = dir.path() / "saved";
    std::filesystem::copy_file(file, saved);
    const auto refused = [&] {
        std::ostringstream report;
        assert(chunkdb::VerifyDataDirectory(dir.path(), report).errors != 0U);
        assert(report.str().find("transaction_group_invalid") != std::string::npos);
        assert(Throws([&] { Server s(dir.path()); }));
    };
    const auto size = std::filesystem::file_size(file);
    std::filesystem::resize_file(file, size - 1U);
    refused();
    std::filesystem::resize_file(file, chunkdb::kTxnRequestsHeaderBytes);
    refused();
    std::filesystem::remove(file);
    refused();
    std::filesystem::copy_file(saved, file);
    std::filesystem::remove(dir.path() / "chunkdb.transactions");
    refused();
}

void BackupKeepsTheIdsOfItsCut() {
    ScopedTempDir temp("chunkdb-id-backup");
    const auto root = std::filesystem::canonical(temp.path());
    std::string first;
    std::string group;
    const std::vector<std::string> body{"SET BLOCK 1 1 IN t n = 7", "SET BLOCK 1 1 IN other n = 8"};
    {
        Server s(root / "source");
        s.Tables();
        first = ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"first"}));
        group = Transaction(s, {"group"}, body);
        struct AfterCut final : chunkdb::BackupTestHook {
            Server* server = nullptr;
            bool done = false;
            void Run(Point point, std::string_view, std::uint64_t) override {
                if (point != Point::kAfterCut || std::exchange(done, true)) return;
                chunkdb::SessionState session;
                server->Greet(session);
                auto write = std::async(std::launch::async, [&] {
                    return server->engine->Execute(session, "SET BLOCK 0 0 IN t n = 2 ID $1\r\n", Parameters{"late"});
                });
                ExpectRevision(write.get());
            }
        } hook;
        hook.server = &s;
        s.catalog->SetBackupHookForTests(&hook);
        (void)s.catalog->BackupTo(root / "backup", {});
        s.catalog->SetBackupHookForTests(nullptr);
        assert(hook.done);
        assert(s.Run("SHOW COMMIT $1", {"late"}) != "_\r\n");
    }
    ExpectClean(root / "backup");
    chunkdb::RestoreBackup(root / "backup", root / "restored");
    ExpectClean(root / "restored");
    Server s(root / "restored");
    Expect(s.Value(), Row(1U));
    Expect(s.Run("SHOW COMMIT $1", {"late"}), "_\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"first"}), first);
    Expect(Transaction(s, {"group"}, body), group);
    ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 2 ID $1", {"late"}));
    Expect(s.Value(), Row(2U));
    // The restored directory goes on after the transactions its IDs name.
    assert(s.Run("SHOW COMMIT $1", {"late"}).starts_with("%3\r\n$3\r\ntxn\r\n:3\r\n"));

    // One table of the backup alone splits the group, and not the one-table
    // commit whose ID also took a transaction.
    chunkdb::TableRestoreRequest request;
    request.backup = root / "backup";
    request.table = "t";
    request.name = "part";
    assert(Throws([&] { (void)s.catalog->RestoreTable(request); }));
    request.allow_split = true;
    assert(s.catalog->RestoreTable(request).split_transactions == std::vector<std::uint64_t>{2U});
    Expect(s.Value("part"), Row(1U));
    // It brings no IDs and leaves the ones of this directory.
    Expect(Transaction(s, {"group"}, body), group);
}

// Shared durability logs and archiving exclude each other.
void Unmarked(chunkdb::CatalogConfig& config) { config.shared_durability_log_for_new_tables = false; }

Configure Archived(const std::filesystem::path& archive, std::chrono::milliseconds window = 600s) {
    return [archive, window](chunkdb::CatalogConfig& config) {
        config.wal_archive.directory = archive;
        config.wal_archive.interval = 24h;
        config.request_id_window = window;
    };
}

// The tests choose each pass. The worker can have finished its first one.
void StopWorker(Server& s) {
    chunkdb::WalArchiveTestAccess::Stop(*s.catalog);
    s.catalog->RunArchivePass();
}

std::uint64_t Pass(Server& s) {
    s.catalog->RunArchivePass();
    const auto status = s.catalog->ArchiveStatus();
    assert(status && !status->error && status->staged_bytes == 0U);
    return status->last_seal_ms;
}

std::vector<std::filesystem::path> IdFiles(const std::filesystem::path& archive, const std::filesystem::path& data) {
    std::vector<std::filesystem::path> files;
    const auto directory = chunkdb::WalArchiveDirectoryDirName(chunkdb::ReadDataDirManifest(data)->data_dir_id);
    for (const auto& entry : std::filesystem::directory_iterator(archive / directory))
        if (entry.path().filename().string().starts_with("requests.")) files.push_back(entry.path());
    return files;
}

bool Known(Server& s, const std::string& id) { return s.Run("SHOW COMMIT $1", {id}) != "_\r\n"; }

std::string Set(Server& s, int value, const std::string& id) {
    return ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = " + std::to_string(value) + " ID $1", {id}));
}

const std::vector<std::string> kGroup{"SET BLOCK 1 1 IN t n = 7", "SET BLOCK 1 1 IN other n = 8"};

void ArchiveHoldsIds() {
    ScopedTempDir temp("chunkdb-id-archive");
    const auto root = std::filesystem::canonical(temp.path());
    const auto data = root / "data", backup = root / "backup", archive = root / "archive";
    std::string first, second, group, late;
    std::uint64_t seal = 0U;
    {
        Server s(data, Unmarked);
        s.Tables();
        first = Set(s, 1, "first");
    }
    {
        Server s(data, Archived(archive));
        StopWorker(s);
        assert(IdFiles(archive, data).size() == 1U);
        Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"first"}), first);
        second = Set(s, 2, "second");
        (void)Pass(s);
        (void)s.catalog->BackupTo(backup, {});
        group = Transaction(s, {"group"}, kGroup);
        late = Set(s, 3, "late");
        seal = Pass(s);
        assert(s.catalog->ArchiveStatus()->last_txn == 4U);
        (void)Set(s, 4, "after");
        (void)Pass(s);
        // A pass without a new result adds no file.
        (void)Pass(s);
        assert(IdFiles(archive, data).size() == 4U);
    }
    {
        // A restart goes on after the results that the archive has.
        Server s(data, Archived(archive));
        StopWorker(s);
        assert(IdFiles(archive, data).size() == 4U);
        Expect(Transaction(s, {"group"}, kGroup), group);
        (void)Set(s, 5, "again");
        (void)Pass(s);
    }
    const auto files = IdFiles(archive, data);
    assert(files.size() == 5U);
    std::ostringstream healthy;
    if (chunkdb::VerifyWalArchive(archive, healthy).errors != 0U) Fail("a healthy archive", healthy.str());

    chunkdb::ArchiveTxnReport report;
    assert(chunkdb::RestoreArchiveSeal(backup, root / "sealed", archive, seal, false, &report).empty());
    assert(report.request_ids == 4U && report.moved.empty());
    ExpectClean(root / "sealed");
    {
        Server s(root / "sealed");
        Expect(s.Value(), Row(3U));
        Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"first"}), first);
        Expect(s.Run("SET BLOCK 0 0 IN t n = 2 ID $1", {"second"}), second);
        Expect(s.Run("SET BLOCK 0 0 IN t n = 3 ID $1", {"late"}), late);
        Expect(Transaction(s, {"group"}, kGroup), group);
        Expect(s.Value(), Row(3U));
        // This commit is later than the seal, so its repeat is applied.
        assert(!Known(s, "after"));
        (void)Set(s, 4, "after");
        Expect(s.Value(), Row(4U));
        assert(s.Run("SHOW COMMIT $1", {"after"}).starts_with("%3\r\n$3\r\ntxn\r\n:5\r\n"));
    }

    // One table takes only the results of commits that changed nothing else.
    report = {};
    (void)chunkdb::RestoreArchiveRevision(backup, root / "one", archive, std::stoull(late.substr(1U)), "t", nullptr, true, &report);
    assert(report.request_ids == 3U && report.split == std::set<std::uint64_t>{3U});
    {
        Server s(root / "one");
        assert(Known(s, "first") && Known(s, "second") && Known(s, "late") && !Known(s, "group"));
    }

    for (const auto& file : files) {
        auto bytes = chunkdb::LoadFile(file);
        const auto intact = bytes;
        bytes.back() ^= 1U;
        chunkdb::AtomicWrite(file, bytes, true, true);
        std::ostringstream findings;
        assert(chunkdb::VerifyWalArchive(archive, findings).errors == 1U);
        assert(findings.str().find("wal_archive_file_invalid") != std::string::npos);
        chunkdb::AtomicWrite(file, intact, true, true);
    }
    // The archive must have every ID file of the range.
    for (const auto& file : files) std::filesystem::remove(file);
    assert(Throws([&] { (void)chunkdb::RestoreArchiveSeal(backup, root / "missing", archive, seal); }));
    assert(!std::filesystem::exists(root / "missing"));
}

// The name of an ID file changes with each new result, so a pass that fails
// before its seal must not ship one.
void FailedPassShipsNoIdFile() {
    ScopedTempDir temp("chunkdb-id-archive-retry");
    const auto root = std::filesystem::canonical(temp.path());
    const auto data = root / "data", archive = root / "archive";
    Server s(data, [&](auto& config) {
        Archived(archive)(config);
        config.wal_archive.retention = 1h;
    });
    StopWorker(s);
    s.Tables();
    (void)Set(s, 1, "one");
    const auto old = Pass(s);
    (void)Set(s, 2, "two");
    (void)Pass(s);
    const auto shipped = IdFiles(archive, data);
    assert(shipped.size() == 2U);

    // Retention reads every seal.
    const auto seal = archive / chunkdb::WalArchiveDirectoryDirName(chunkdb::ReadDataDirManifest(data)->data_dir_id) /
        chunkdb::WalArchiveRecordName(old);
    const auto intact = chunkdb::LoadFile(seal);
    auto damaged = intact;
    damaged.back() ^= 1U;
    chunkdb::AtomicWrite(seal, damaged, true, true);
    for (const int value : {3, 4}) {
        (void)Set(s, value, std::to_string(value));
        assert(Throws([&] { s.catalog->RunArchivePass(); }));
        assert(IdFiles(archive, data).size() == shipped.size());
        assert(IdFiles(data / chunkdb::kWalArchiveStagingName, data).size() == 1U);
    }
    chunkdb::AtomicWrite(seal, intact, true, true);
    // One file has the results of both failed passes.
    (void)Pass(s);
    assert(IdFiles(archive, data).size() == shipped.size() + 1U);
    assert(IdFiles(data / chunkdb::kWalArchiveStagingName, data).empty());
    std::ostringstream findings;
    if (chunkdb::VerifyWalArchive(archive, findings).errors != 0U) Fail("a healthy archive", findings.str());
}

// The restored tables have new epochs, and the results name them. Otherwise
// the next restore of one table takes them for commits of another table.
void RestoredIdsNameTheRestoredTables() {
    ScopedTempDir temp("chunkdb-id-restore-twice");
    const auto root = std::filesystem::canonical(temp.path());
    std::string first, group;
    std::uint64_t seal = 0U;
    {
        Server s(root / "data", Archived(root / "archive"));
        StopWorker(s);
        s.Tables();
        first = Set(s, 1, "first");
        group = Transaction(s, {"group"}, kGroup);
        (void)Pass(s);
        (void)s.catalog->BackupTo(root / "backup", {});
        seal = Pass(s);
    }
    for (const bool from_archive : {false, true}) {
        const auto round = root / (from_archive ? "archived" : "full");
        std::filesystem::create_directory(round);
        const auto data = round / "data", backup = round / "backup", archive = round / "archive", one = round / "one";
        if (from_archive) assert(chunkdb::RestoreArchiveSeal(root / "backup", data, root / "archive", seal).empty());
        else chunkdb::RestoreBackup(root / "backup", data);
        ExpectClean(data);
        std::string late;
        {
            Server s(data, Archived(archive));
            StopWorker(s);
            Expect(Transaction(s, {"group"}, kGroup), group);
            (void)Pass(s);
            (void)s.catalog->BackupTo(backup, {});
            late = Set(s, 2, "late");
            (void)Pass(s);
        }
        chunkdb::ArchiveTxnReport report;
        (void)chunkdb::RestoreArchiveRevision(backup, one, archive, std::stoull(late.substr(1U)), "t", nullptr, true, &report);
        assert(report.request_ids == 2U);
        ExpectClean(one);
        Server s(one);
        Expect(s.Run("SET BLOCK 0 0 IN t n = 1 ID $1", {"first"}), first);
        Expect(s.Run("SET BLOCK 0 0 IN t n = 2 ID $1", {"late"}), late);
        assert(!Known(s, "group"));
        Expect(s.Value(), Row(2U));
    }
}

// A restore without results still gives no transaction ID twice.
void RestoreKeepsTheTransactionCounter() {
    ScopedTempDir temp("chunkdb-id-counter");
    const auto root = std::filesystem::canonical(temp.path());
    std::uint64_t seal = 0U;
    chunkdb::archive_test::CommitAcrossTables(root / "data", 2U);
    {
        Server s(root / "data", Archived(root / "archive"));
        StopWorker(s);
        (void)s.catalog->BackupTo(root / "backup", {});
        seal = Pass(s);
    }
    chunkdb::ArchiveTxnReport report;
    assert(chunkdb::RestoreArchiveSeal(root / "backup", root / "restored", root / "archive", seal, false, &report).empty());
    assert(report.request_ids == 0U && !std::filesystem::exists(root / "restored" / chunkdb::kTxnRequestsFile));
    ExpectClean(root / "restored");
    for (const auto txn : {3U, 4U}) {
        Server s(root / "restored");
        Expect(s.Run("BEGIN ID $1", {std::to_string(txn)}), "+OK\r\n");
        (void)s.Run("SET BLOCK 0 0 IN a n = 9");
        assert(s.Run("COMMIT").starts_with("%2\r\n$3\r\ntxn\r\n:" + std::to_string(txn) + "\r\n"));
    }
}

void EnableArchiveTimes(const std::filesystem::path& data) {
    chunkdb::CatalogConfig config;
    config.data_dir = data;
    TableCatalog catalog(config);
    assert(catalog.EnableFeature("wal_archive_time"));
}

void TimeRestoreKeepsTheIdsOfItsCut() {
    chunkdb::SetUnixMillisClockForTests(&TestClock);
    {
        ScopedTempDir temp("chunkdb-id-archive-time");
        const auto root = std::filesystem::canonical(temp.path());
        const auto archive = root / "archive";
        EnableArchiveTimes(root / "data");
        std::string old, kept, group;
        std::uint64_t point = 0U;
        {
            Server s(root / "data", Archived(archive, 1000ms));
            StopWorker(s);
            s.Tables();
            (void)Set(s, 1, "expired");
            clock_ms += 900U;
            old = Set(s, 2, "old");
            clock_ms += 10U;
            (void)Pass(s);
            clock_ms += 10U;
            (void)s.catalog->BackupTo(root / "backup", {});
            clock_ms += 200U;
            kept = Set(s, 3, "kept");
            group = Transaction(s, {"group"}, kGroup);
            clock_ms += 10U;
            point = clock_ms;
            // The server forgets these results before the next pass.
            clock_ms += 5000U;
            (void)Set(s, 4, "cut");
            (void)Transaction(s, {"cut group"}, {"SET BLOCK 1 1 IN t n = 5", "SET BLOCK 1 1 IN other n = 5"});
            assert(!Known(s, "kept") && !Known(s, "group"));
            clock_ms += 10U;
            (void)Pass(s);
        }
        chunkdb::ArchiveTxnReport report;
        assert(chunkdb::RestoreArchiveTime(root / "backup", root / "restored", archive, point, {}, false, &report).size() == 2U);
        assert(report.request_ids == 3U && report.moved.empty());
        ExpectClean(root / "restored");
        Server s(root / "restored", [](auto& config) { config.request_id_window = 24h; });
        Expect(s.Run("SET BLOCK 0 0 IN t n = 2 ID $1", {"old"}), old);
        Expect(s.Run("SET BLOCK 0 0 IN t n = 3 ID $1", {"kept"}), kept);
        Expect(Transaction(s, {"group"}, kGroup), group);
        assert(!Known(s, "expired") && !Known(s, "cut") && !Known(s, "cut group"));
        Expect(s.Value(), Row(3U));
    }
    {
        // A backup without a commit owner has no place for the results.
        ScopedTempDir temp("chunkdb-id-archive-feature");
        const auto root = std::filesystem::canonical(temp.path());
        const auto data = root / "data", backup = root / "backup", archive = root / "archive";
        EnableArchiveTimes(data);
        auto legacy = *chunkdb::ReadDataDirManifest(data);
        legacy.features.incompat &= ~chunkdb::kFeatureCommitGroups;
        legacy.commit_owner.reset();
        chunkdb::AtomicWrite(chunkdb::DataDirManifestPath(data), chunkdb::SerializeDataDirManifest(legacy), true, true);
        assert(std::filesystem::remove(data / "chunkdb.groups.owner"));
        Server s(data, Archived(archive));
        StopWorker(s);
        s.Tables();
        ExpectRevision(s.Run("SET BLOCK 0 0 IN t n = 1"));
        clock_ms += 100U;
        (void)Pass(s);
        clock_ms += 100U;
        (void)s.catalog->BackupTo(backup, {});
        assert(s.catalog->EnableFeature("commit_groups"));
        clock_ms += 100U;
        const auto before = clock_ms.load();
        clock_ms += 100U;
        (void)Set(s, 2, "new");
        clock_ms += 100U;
        const auto after = clock_ms.load();
        clock_ms += 100U;
        (void)Pass(s);
        // Only a point that holds the commit needs its result.
        assert(chunkdb::RestoreArchiveTime(backup, root / "before", archive, before).size() == 2U);
        std::string message;
        try { (void)chunkdb::RestoreArchiveTime(backup, root / "after", archive, after); }
        catch (const std::runtime_error& error) { message = error.what(); }
        if (message.find("commit_groups") == std::string::npos) Fail("a request for a new backup", message);
    }
    chunkdb::SetUnixMillisClockForTests(nullptr);
}

#ifndef _WIN32
// A command cannot be asked whether it has the file, so an outstanding seal
// needs its staged ID file.
void CommandSealNeedsItsStagedIds() {
    ScopedTempDir temp("chunkdb-id-archive-command");
    const auto root = std::filesystem::canonical(temp.path());
    const auto data = root / "data", copies = root / "copies", stop = root / "stop";
    Server s(data, [&](auto& config) {
        config.wal_archive.interval = 24h;
        config.wal_archive.command = "case '%f' in */seal.*) if test -f '" + stop.string() + "'; then exit 1; fi;; esac; mkdir -p \"" +
            copies.string() + "/$(dirname '%f')\" && cp \"%p\" \"" + copies.string() + "/%f\"";
    });
    StopWorker(s);
    s.Tables();
    (void)Pass(s);
    (void)Set(s, 1, "one");
    chunkdb::AtomicWrite(stop, {1U}, true, true);
    assert(Throws([&] { s.catalog->RunArchivePass(); }));
    assert(s.catalog->ArchiveStatus()->staged_bytes >
        std::filesystem::file_size(data / chunkdb::kTxnRequestsFile) - chunkdb::kTxnRequestsHeaderBytes);
    const auto staged = IdFiles(data / chunkdb::kWalArchiveStagingName, data);
    assert(staged.size() == 1U);
    std::filesystem::rename(staged.front(), root / "withheld");
    std::filesystem::remove(stop);
    assert(Throws([&] { s.catalog->RunArchivePass(); }));
    const auto error = s.catalog->ArchiveStatus()->error.value();
    if (error.find("missing staged") == std::string::npos) Fail("a missing staged file", error);
    std::filesystem::rename(root / "withheld", staged.front());
    (void)Pass(s);
    assert(IdFiles(data / chunkdb::kWalArchiveStagingName, data).empty() && IdFiles(copies, data).size() == 1U);
    std::ostringstream findings;
    if (chunkdb::VerifyWalArchive(copies, findings).errors != 0U) Fail("a healthy archive", findings.str());
}
#endif

}  // namespace

int main() {
    RepeatedWrites();
    RepeatedTransactions();
    ExpiredTransactionFreesItsId();
    ShowCommitReports();
    SurvivesLifecycleAndRestart();
    DrainedStatements();
    UnrunStatements();
    WindowAndByteBound();
    LedgerOrdersDuplicates();
    ArchivedLedgerKeepsUnshippedResults();
    SelectionKeepsWhatAServerWouldKnow();
    ConcurrentDuplicates();
    DamagedResultsStopTheStart();
    BackupKeepsTheIdsOfItsCut();
    ArchiveHoldsIds();
    FailedPassShipsNoIdFile();
    RestoredIdsNameTheRestoredTables();
    RestoreKeepsTheTransactionCounter();
    TimeRestoreKeepsTheIdsOfItsCut();
#ifndef _WIN32
    CommandSealNeedsItsStagedIds();
#endif
    return 0;
}
