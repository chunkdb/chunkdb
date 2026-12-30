// A process that crashes inside a commit (docs/design/TRANSACTIONS_DESIGN.md): at
// every failpoint a child process ends abruptly, and after the next start
// every written chunk shows all of the transaction or none of it. A crash
// during that recovery is resolved by the start after it.

#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunkdb/chunk_columns.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "backup.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "feed_archive.hpp"
#include "migrations_records.hpp"
#include "txn_test_utils.hpp"
#include "verify.hpp"

namespace {

using chunkdb::ChunkCoord;
using chunkdb::ChunkStore;
using chunkdb::DurabilityMode;
using chunkdb::TxnChunkWrite;
using chunkdb::test::ScopedTempDir;
using chunkdb::txn_test::Config;
using chunkdb::txn_test::HasTxnIntent;
using chunkdb::txn_test::kTxnDuration;
using chunkdb::txn_test::ReadCounter;
using chunkdb::txn_test::SetCounter;
using chunkdb::txn_test::Throws;
using chunkdb::txn_test::Transfer;
using chunkdb::txn_test::WriteCounter;

constexpr ChunkCoord kA{0, 0};
constexpr ChunkCoord kB{1, 0};
// No WAL before the transaction.
constexpr ChunkCoord kC{0, 1};
constexpr int kCrashExit = 86;

chunkdb::StoreConfig CrashConfig(const std::filesystem::path& dir, DurabilityMode mode) {
    auto config = Config(dir, mode);
    // No checkpoint between the seed and the crash: the WALs stay.
    config.checkpoint_update_interval = 1000;
    config.checkpoint_wal_bytes = 1U << 20U;
    return config;
}

const char* ModeArg(DurabilityMode mode) {
    return chunkdb::DurabilityModeName(mode);
}

DurabilityMode ParseMode(const std::string& text) {
    return chunkdb::ParseDurabilityMode(text);
}

constexpr DurabilityMode kModes[] = {
    DurabilityMode::kRelaxed,
    DurabilityMode::kFsyncWal,
    DurabilityMode::kFsyncCheckpoint,
};
// A relaxed write the commit has to flush from its group-commit batch at its
// boundary: A holds it instead of the seeded 1.
constexpr std::uint32_t kStagedA = 5;

int ExitCodeOf(int status) {
#ifdef _WIN32
    return status;
#else
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
}

int RunChild(const std::string& executable, const std::vector<std::string>& args) {
    std::string command = "\"" + executable + "\"";
    for (const auto& arg : args) {
        command += " \"" + arg + "\"";
    }
#ifdef _WIN32
    // cmd strips the outermost quotes of the whole line.
    command = "\"" + command + "\"";
#endif
    return ExitCodeOf(std::system(command.c_str()));
}

std::shared_ptr<chunkdb::TableCatalog> OpenSparseCatalog(const std::filesystem::path& dir, DurabilityMode mode,
    chunkdb::AccessMode access = chunkdb::AccessMode::kReadWrite) {
    chunkdb::CatalogConfig config;
    config.data_dir = dir;
    config.access_mode = access;
    config.default_options.durability_mode = mode;
    config.default_options.checkpoint_update_interval = 1000U;
    return std::make_shared<chunkdb::TableCatalog>(config);
}

int RunStatementGroupChild(const std::filesystem::path& dir, DurabilityMode mode, std::string_view verb, const char* failpoint) {
    const auto catalog = OpenSparseCatalog(dir, mode);
    chunkdb::CommandEngine engine({.require_auth = false}, catalog);
    chunkdb::SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
    assert(engine.Execute(session, "CREATE TABLE t (v u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
    assert(engine.Execute(session, "SET BLOCK 0 0 IN t v=1\r\n").starts_with(':'));
    assert(engine.Execute(session, "SET BLOCK 2 0 IN t v=2\r\n").starts_with(':'));
    assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
    const auto form = [&](const char* line) {
        const auto reply = engine.Execute(session, line);
        assert(reply.starts_with('$'));
        const auto start = reply.find("\r\n") + 2U;
        return reply.substr(start, reply.size() - start - 2U);
    };
    const std::vector<std::optional<std::string>> parameters{
        form("GET CHUNK 1 0 FROM t\r\n"), form("GET CHUNK 0 0 FROM t\r\n")};
    chunkdb::txn_test::ScopedEnv armed(failpoint, "1");
    if (verb == "copy") (void)engine.Execute(session, "COPY BLOCKS 0 0 TO 2 0 FROM t INTO t AT 1 0\r\n");
    else if (verb == "set") (void)engine.Execute(session, "SET AREA 0 0 TO 1 0 IN t v=v+10 WHERE EXISTS RETURNING *\r\n");
    else if (verb == "delete") (void)engine.Execute(session, "DELETE BLOCKS 0 0 TO 2 0 FROM t WHERE v>0\r\n");
    else (void)engine.Execute(session, "SET CHUNKS IN t (1 0 $2), (0 0 $1)\r\n", parameters);
    return 3;
}

void TestStatementGroupCrash(const std::string& executable) {
    for (const auto mode : kModes) {
        for (const std::string verb : {"set", "delete", "batch", "copy"}) {
            for (const bool committed : {false, true}) {
                ScopedTempDir dir("chunkdb-statement-group-crash");
                const auto* failpoint = committed ? "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE"
                                                  : "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES";
                const auto code = RunChild(executable, {"--statement-group-child", dir.path().string(), ModeArg(mode), verb, failpoint});
                assert(code == kCrashExit);
                const auto catalog = OpenSparseCatalog(dir.path(), mode);
                const auto lease = catalog->Require("t")->Acquire();
                auto& store = lease->store();
                assert(!HasTxnIntent(store.data_dir()));
                const auto left = store.GetBlock(0, 0), right = store.GetBlock(2, 0);
                assert((store.GetChunkVersion(0, 0) == store.GetChunkVersion(1, 0)) == committed);
                // Block 0 goes to 1 and block 2 to 3, one in each chunk.
                if (verb == "copy") {
                    const auto next = store.GetBlock(1, 0), last = store.GetBlock(3, 0);
                    assert(next.has_value() == committed && last.has_value() == committed);
                    assert(std::get<std::uint64_t>(left->front()) == 1U && std::get<std::uint64_t>(right->front()) == 2U);
                    if (committed)
                        assert(std::get<std::uint64_t>(next->front()) == 1U && std::get<std::uint64_t>(last->front()) == 2U);
                } else if (committed && verb == "delete") {
                    assert(!left && !right);
                } else {
                    assert(left && right);
                    assert(std::get<std::uint64_t>(left->front()) == (!committed ? 1U : verb == "set" ? 11U : 2U));
                    assert(std::get<std::uint64_t>(right->front()) == (!committed ? 2U : verb == "set" ? 12U : 1U));
                }
            }
        }
    }
}

int RunSparseCommitChild(const std::filesystem::path& dir, DurabilityMode mode, const char* failpoint, const char* value) {
    const auto catalog = OpenSparseCatalog(dir, mode);
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = kTxnDuration}, catalog);
    chunkdb::SessionState txn;
    chunkdb::SessionState other;
    assert(engine.Execute(txn, "HELLO 3\r\n").starts_with("%"));
    assert(engine.Execute(other, "HELLO 3\r\n").starts_with("%"));
    assert(engine.Execute(other, "CREATE TABLE world (n u8, note text(16) NULL) CHUNK 4 x 4\r\n") == "+OK\r\n");
    assert(engine.Execute(other, "SET BLOCK 0 0 IN world n = 1, note = 'old'\r\n").starts_with(":"));
    assert(engine.Execute(txn, "BEGIN\r\n") == "+OK\r\n");
    assert(engine.Execute(txn, "SET BLOCK 0 0 IN world n = 10, note = 'new'\r\n") == "_\r\n");
    assert(engine.Execute(txn, "GET CHUNK 1 0 FROM world\r\n") == "_\r\n");
    assert(engine.Execute(txn, "SET BLOCK 4 0 IN world n = 20\r\n") == "_\r\n");
    assert(engine.Execute(other, "SET BLOCK 1 0 IN world n = 7, note = 'neighbor'\r\n").starts_with(":"));
    {
        const auto lease = catalog->Find("world")->Acquire();
        lease->store().WalBarrier();
    }
    chunkdb::txn_test::ScopedEnv armed(failpoint, value);
    (void)engine.Execute(txn, "COMMIT\r\n");
    return 3;
}

int RunGroupChild(const std::filesystem::path& dir, DurabilityMode mode, const char* failpoint, const char* value) {
    const auto catalog = OpenSparseCatalog(dir, mode);
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    chunkdb::SessionState session;
    const auto run = [&](std::string_view line) { return engine.Execute(session, std::string(line) + "\r\n"); };
    assert(run("HELLO 3").starts_with("%"));
    assert(run("CREATE TABLE a (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(run("CREATE TABLE b (n u8) CHUNK 2 x 2 x 2") == "+OK\r\n");
    assert(run("SET BLOCK 0 0 IN a n = 1").starts_with(':'));
    catalog->Find("a")->Acquire()->store().WalBarrier();
    assert(run("BEGIN") == "+OK\r\n");
    assert(run("SET BLOCK 0 0 -1 IN b n = 8") == "_\r\n");
    assert(run("SET BLOCK 0 0 IN a n = 7") == "_\r\n");
    chunkdb::txn_test::ScopedEnv armed(failpoint, value);
    const auto reply = run("COMMIT");
    std::fprintf(stderr, "group COMMIT unexpectedly returned %s\n", reply.c_str());
    return 3;
}

void TestGroupCrash(const std::string& executable) {
    struct Case {
        const char* failpoint;
        const char* value;
        bool committed;
    };
    const Case cases[] = {
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "2", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_AFTER_INSTALL_ONCE", "1", true},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1", true},
    };
    for (const auto mode : kModes) {
        for (const auto& item : cases) {
            ScopedTempDir dir("chunkdb-txn-group-crash");
            assert(RunChild(executable, {"--group-child", dir.path().string(), ModeArg(mode),
                item.failpoint, item.value}) == kCrashExit);
            // Without a live writer a reader refuses the unfinished group.
            assert(Throws([&] { (void)OpenSparseCatalog(dir.path(), mode, chunkdb::AccessMode::kReadOnly); }));
            // A second crash partway through either rollback or installation
            // leaves the same decision and can be recovered again.
            assert(RunChild(executable, {"--group-recovery-child", dir.path().string(), ModeArg(mode)}) == kCrashExit);
            const auto catalog = OpenSparseCatalog(dir.path(), mode);
            chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
            chunkdb::SessionState session;
            const auto run = [&](std::string_view line) { return engine.Execute(session, std::string(line) + "\r\n"); };
            assert(run("HELLO 3").starts_with("%"));
            assert(run("GET BLOCK 0 0 FROM a") == (item.committed ? "*1\r\n:7\r\n" : "*1\r\n:1\r\n"));
            assert(run("GET BLOCK 0 0 -1 FROM b") == (item.committed ? "*1\r\n:8\r\n" : "_\r\n"));
            assert((run("SHOW STATUS").find("$3\r\ntxn\r\n:1\r\n") != std::string::npos) == item.committed);
            assert(run("BEGIN") == "+OK\r\n");
            assert(run("SET BLOCK 0 0 IN a n = 9") == "_\r\n");
            assert(run("SET BLOCK 0 0 -1 IN b n = 9") == "_\r\n");
            assert(run("COMMIT").starts_with("%2\r\n$3\r\ntxn\r\n:2\r\n"));
        }
    }
}

std::shared_ptr<chunkdb::TableCatalog> OpenArchivedCatalog(const std::filesystem::path& root, DurabilityMode mode) {
    chunkdb::CatalogConfig config;
    config.data_dir = root / "data";
    config.default_options.durability_mode = mode;
    config.default_options.checkpoint_update_interval = 1000U;
    config.wal_archive.directory = root / "archive";
    config.wal_archive.interval = std::chrono::hours(24);
    return std::make_shared<chunkdb::TableCatalog>(config);
}

// The ID of the commit is its value.
std::string CommitBoth(chunkdb::CommandEngine& engine, chunkdb::SessionState& session, int value) {
    const auto run = [&](const std::string& line) { return engine.Execute(session, line + "\r\n"); };
    const std::vector<std::optional<std::string>> id{std::to_string(value)};
    chunkdb::txn_test::BeginWithWrites([&] { return engine.Execute(session, "BEGIN ID $1\r\n", id); }, run,
        {"SET BLOCK 0 0 IN a n = " + std::to_string(value), "SET BLOCK 0 0 -1 IN b n = " + std::to_string(value)});
    return run("COMMIT");
}

int RunArchivedGroupChild(const std::filesystem::path& root, DurabilityMode mode, const char* failpoint, const char* value) {
    const auto catalog = OpenArchivedCatalog(root, mode);
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    chunkdb::SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    chunkdb::txn_test::ScopedEnv armed(failpoint, value);
    const auto reply = CommitBoth(engine, session, 3);
    std::fprintf(stderr, "archived group COMMIT unexpectedly returned %s\n", reply.c_str());
    return 3;
}

// The archive gets a commit and its ID only after the decision: a restore from
// the next seal has what the restarted server has.
void TestArchivedGroupCrash(const std::string& executable) {
    struct Case {
        const char* failpoint;
        const char* value;
        bool committed;
    };
    const Case cases[] = {
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "2", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_AFTER_INSTALL_ONCE", "1", true},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1", true},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_REQUEST_AFTER_APPEND_ONCE", "1", true},
    };
    const auto child_binary = std::filesystem::absolute(executable).string();
    for (const auto mode : kModes) {
        for (const auto& item : cases) {
            ScopedTempDir dir("chunkdb-txn-archived-crash");
            const auto root = std::filesystem::canonical(dir.path());
            {
                const auto catalog = OpenArchivedCatalog(root, mode);
                chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
                chunkdb::SessionState session;
                assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
                assert(engine.Execute(session, "CREATE TABLE a (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
                assert(engine.Execute(session, "CREATE TABLE b (n u8) CHUNK 2 x 2 x 2\r\n") == "+OK\r\n");
                assert(CommitBoth(engine, session, 1).starts_with("%"));
                catalog->RunArchivePass();
                (void)catalog->BackupTo(root / "backup", {});
                assert(CommitBoth(engine, session, 2).starts_with("%"));
            }
            chunkdb::test::ChildProcess child(child_binary,
                {"--archived-group-child", root.string(), ModeArg(mode), item.failpoint, item.value});
            const auto code = child.Wait();
            chunkdb::test::RequireReply(code == kCrashExit, child.Output(), "a crash inside the commit");

            const auto expected = item.committed ? "*1\r\n:3\r\n" : "*1\r\n:2\r\n";
            const auto holds = [&](const std::shared_ptr<chunkdb::TableCatalog>& catalog) {
                chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
                chunkdb::SessionState session;
                assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
                assert(engine.Execute(session, "GET BLOCK 0 0 FROM a\r\n") == expected);
                assert(engine.Execute(session, "GET BLOCK 0 0 -1 FROM b\r\n") == expected);
                for (const int value : {1, 2, 3}) {
                    const std::vector<std::optional<std::string>> id{std::to_string(value)};
                    const auto known = engine.Execute(session, "SHOW COMMIT $1\r\n", id) != "_\r\n";
                    assert(known == (value < 3 || item.committed));
                }
            };
            std::uint64_t seal = 0U;
            {
                const auto catalog = OpenArchivedCatalog(root, mode);
                holds(catalog);
                catalog->RunArchivePass();
                assert(!catalog->ArchiveStatus()->error);
                seal = catalog->ArchiveStatus()->last_seal_ms;
            }
            std::ostringstream findings;
            assert(chunkdb::VerifyWalArchive(root / "archive", findings).errors == 0U);
            assert(chunkdb::RestoreArchiveSeal(root / "backup", root / "restored", root / "archive", seal).empty());
            holds(OpenSparseCatalog(root / "restored", mode));
        }
    }
}

constexpr std::string_view kOneWrite = "one";
constexpr const char* kIdWrite = "SET BLOCK 0 0 IN a n = n + 5 ID $1\r\n";

// The commit with ID "second": one computed write, or a group of two tables.
std::string CommitSecond(chunkdb::CommandEngine& engine, chunkdb::SessionState& session, std::string_view kind) {
    const std::vector<std::optional<std::string>> id{"second"};
    if (kind == kOneWrite) return engine.Execute(session, kIdWrite, id);
    assert(engine.Execute(session, "BEGIN ID $1\r\n", id) == "+OK\r\n");
    assert(engine.Execute(session, "SET BLOCK 0 0 IN a n = 6\r\n") == "_\r\n");
    assert(engine.Execute(session, "SET BLOCK 0 0 IN b n = 6\r\n") == "_\r\n");
    return engine.Execute(session, "COMMIT\r\n");
}

int RunIdChild(const std::filesystem::path& dir, DurabilityMode mode, const char* failpoint, const char* value,
    std::string_view kind) {
    const auto catalog = OpenSparseCatalog(dir, mode);
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    chunkdb::SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    assert(engine.Execute(session, "CREATE TABLE a (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
    assert(engine.Execute(session, "CREATE TABLE b (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
    const std::vector<std::optional<std::string>> first{"first"};
    assert(engine.Execute(session, "SET BLOCK 0 0 IN a n = 1 ID $1\r\n", first).starts_with(':'));
    chunkdb::txn_test::ScopedEnv armed(failpoint, value);
    const auto reply = CommitSecond(engine, session, kind);
    std::fprintf(stderr, "a commit with an ID unexpectedly returned %s\n", reply.c_str());
    return 3;
}

// After a crash an ID is known exactly when its write is there, and its repeat
// applies the write once.
void TestIdCrash(const std::string& executable) {
    enum class Tail { kKept, kTorn, kLost };
    struct Case {
        const char* failpoint;
        const char* value;
        bool committed;
        Tail tail;
    };
    const Case cases[] = {
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1", false, Tail::kKept},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1", false, Tail::kKept},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", "1", false, Tail::kKept},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true, Tail::kKept},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_AFTER_INSTALL_ONCE", "1", true, Tail::kKept},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1", true, Tail::kKept},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1", true, Tail::kTorn},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_REQUEST_AFTER_APPEND_ONCE", "1", true, Tail::kKept},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_REQUEST_AFTER_APPEND_ONCE", "1", true, Tail::kLost},
    };
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        for (const auto& item : cases) {
            for (const std::string_view kind : {kOneWrite, std::string_view("group")}) {
                ScopedTempDir dir("chunkdb-txn-id-crash");
                assert(RunChild(executable, {"--id-child", dir.path().string(), ModeArg(mode), item.failpoint,
                    item.value, std::string(kind)}) == kCrashExit);
                // An append the crash cut short, before or after its sync.
                const auto requests = dir.path() / "chunkdb.requests";
                if (item.tail == Tail::kTorn)
                    std::ofstream(requests, std::ios::binary | std::ios::app) << "CKGR and half a record";
                if (item.tail == Tail::kLost)
                    std::filesystem::resize_file(requests, std::filesystem::file_size(requests) - 5U);
                std::ostringstream report;
                const auto checked = chunkdb::VerifyDataDirectory(dir.path(), report);
                if (checked.errors != 0U) std::fprintf(stderr, "%s: %s\n", item.failpoint, report.str().c_str());
                assert(checked.errors == 0U && report.str().find("transaction_group_pending") != std::string::npos);

                (void)OpenSparseCatalog(dir.path(), mode);
                assert(chunkdb::VerifyDataDirectory(dir.path(), report).errors == 0U);
                const auto catalog = OpenSparseCatalog(dir.path(), mode);
                chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
                chunkdb::SessionState session;
                const auto run = [&](const std::string& line, const std::vector<std::optional<std::string>>& parameters = {}) {
                    return engine.Execute(session, line + "\r\n", parameters);
                };
                assert(run("HELLO 3").starts_with("%"));
                assert(run("SHOW COMMIT $1", {"first"}).starts_with("%3\r\n$3\r\ntxn\r\n:1\r\n"));
                assert(run("GET BLOCK 0 0 FROM a") == (item.committed ? "*1\r\n:6\r\n" : "*1\r\n:1\r\n"));
                const auto known = run("SHOW COMMIT $1", {"second"});
                assert(item.committed ? known.starts_with("%3\r\n$3\r\ntxn\r\n:2\r\n") : known == "_\r\n");
                const auto reply = CommitSecond(engine, session, kind);
                assert(reply.starts_with(kind == kOneWrite ? ":" : "%2\r\n$3\r\ntxn\r\n:"));
                assert(run("GET BLOCK 0 0 FROM a") == "*1\r\n:6\r\n");
                if (kind != kOneWrite) assert(run("GET BLOCK 0 0 FROM b") == "*1\r\n:6\r\n");
                if (item.committed) assert(run("SHOW COMMIT $1", {"second"}) == known);
                assert(CommitSecond(engine, session, kind) == reply);
            }
        }
    }
}

// A crashed relaxed session leaves an uncertain watch position in both tables
// of a recovered group, although the group itself is durable. The records of
// the tables, the group and its ID stand together in verify and backup.
void TestRecoveredGroupBackup(const std::string& executable) {
    ScopedTempDir temp("chunkdb-txn-group-recovery-cut");
    const auto root = std::filesystem::canonical(temp.path());
    const auto dir = root / "data";
    constexpr auto mode = DurabilityMode::kRelaxed;
    assert(RunChild(executable, {"--id-child", dir.string(), ModeArg(mode),
        "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", "group"}) == kCrashExit);
    const auto clean = [](const std::filesystem::path& path) {
        std::ostringstream report;
        const auto errors = chunkdb::VerifyDataDirectory(path, report).errors;
        if (errors != 0U) std::fprintf(stderr, "%s\n", report.str().c_str());
        assert(errors == 0U);
    };
    {
        const auto catalog = OpenSparseCatalog(dir, mode);
        for (const auto* name : {"a", "b"}) {
            const auto table = catalog->Require(name);
            const auto revision = table->Acquire()->store().GetChunkVersion(0, 0);
            const auto ceiling = chunkdb::ReadFeedRecoveryCeiling(dir / "tables" / name);
            assert(ceiling && revision != 0U && revision < *ceiling);
            const auto resumed = table->SubscribeFeed(
                chunkdb::FeedOptions{.after = chunkdb::FeedPosition{table->store_id(), revision}});
            const auto push = resumed->Next(std::chrono::seconds(10));
            assert(push && push->kind == chunkdb::FeedEntry::Kind::kResync);
        }
        (void)catalog->BackupTo(root / "backup", {});
    }
    assert(std::filesystem::exists(dir / "chunkdb.requests") && std::filesystem::exists(dir / "chunkdb.transactions"));
    clean(dir);
    clean(root / "backup");
    chunkdb::RestoreBackup(root / "backup", root / "restored");
    clean(root / "restored");
    for (const auto* name : {"a", "b"})
        assert(!chunkdb::ReadFeedRecoveryCeiling(root / "restored" / "tables" / name));
    const auto catalog = OpenSparseCatalog(root / "restored", mode);
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    chunkdb::SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    const std::vector<std::optional<std::string>> id{"second"};
    assert(engine.Execute(session, "SHOW COMMIT $1\r\n", id).starts_with("%3\r\n$3\r\ntxn\r\n:2\r\n"));
    for (const auto* name : {"a", "b"})
        assert(engine.Execute(session, "GET BLOCK 0 0 FROM " + std::string(name) + "\r\n") == "*1\r\n:6\r\n");
}

// The committed changes a table's WALs hold, oldest first.
std::vector<std::shared_ptr<const chunkdb::FeedEntry>> WalChanges(chunkdb::TableCatalog& catalog, const char* table) {
    const auto lease = catalog.Require(table)->Acquire();
    const auto& store = lease->store();
    auto reader = chunkdb::FeedArchiveAccess::Create(store.data_dir(), store.geometry(), store.store_id(),
        chunkdb::FeedPosition{store.store_id(), 0U}, store.CompletedRevision().value(), {}, store.features());
    std::vector<std::shared_ptr<const chunkdb::FeedEntry>> changes;
    while (auto change = reader.Next()) changes.push_back(std::move(change));
    return changes;
}

// After the recovery of a crashed two-table commit with the ID "second": its
// data, its result under the ID and the transaction its frames name agree, and
// a repeat adds only what the crash prevented.
void ExpectOneIdGroup(const std::filesystem::path& dir, DurabilityMode mode, bool committed) {
    const auto catalog = OpenSparseCatalog(dir, mode);
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    chunkdb::SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    const std::vector<std::optional<std::string>> id{"second"};
    const auto known = engine.Execute(session, "SHOW COMMIT $1\r\n", id);
    assert((known != "_\r\n") == committed);
    assert(WalChanges(*catalog, "a").size() == (committed ? 2U : 1U));
    assert(WalChanges(*catalog, "b").size() == (committed ? 1U : 0U));

    const auto reply = CommitSecond(engine, session, "group");
    const auto a = WalChanges(*catalog, "a");
    const auto b = WalChanges(*catalog, "b");
    assert(a.size() == 2U && b.size() == 1U);
    // The one-table commit with the ID "first" is no cross-table one.
    assert(!a[0]->txn && a[1]->txn && b[0]->txn);
    const chunkdb::CommitTxn expected{.id = a[1]->txn->id,
        .tables = {{"a", catalog->Require("a")->store_id()}, {"b", catalog->Require("b")->store_id()}}};
    assert(*a[1]->txn == expected && *b[0]->txn == expected);
    const auto named = "$3\r\ntxn\r\n:" + std::to_string(expected.id) + "\r\n";
    assert(reply.starts_with("%2\r\n" + named));
    const auto shown = engine.Execute(session, "SHOW COMMIT $1\r\n", id);
    assert(shown.starts_with("%3\r\n" + named) && (!committed || shown == known));
}

void TestIdGroupIdentityCrash(const std::string& executable) {
    struct Case {
        const char* failpoint;
        bool committed;
    };
    const Case cases[] = {
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_AFTER_INSTALL_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_REQUEST_AFTER_APPEND_ONCE", true},
    };
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        for (const auto& item : cases) {
            ScopedTempDir dir("chunkdb-txn-id-identity-crash");
            assert(RunChild(executable, {"--id-child", dir.path().string(), ModeArg(mode), item.failpoint, "1", "group"}) ==
                kCrashExit);
            // The first recovery stops too, with one member settled.
            assert(RunChild(executable, {"--group-recovery-child", dir.path().string(), ModeArg(mode)}) == kCrashExit);
            ExpectOneIdGroup(dir.path(), mode, item.committed);
            std::ostringstream report;
            const auto checked = chunkdb::VerifyDataDirectory(dir.path(), report);
            if (checked.errors != 0U) std::fprintf(stderr, "%s: %s\n", item.failpoint, report.str().c_str());
            assert(checked.errors == 0U);
        }
    }
}

bool OnlyRestartRecovers(const std::string& reply) {
    return reply.starts_with("-ERR OUTCOME_UNKNOWN stage=transaction_commit_sync ") &&
        reply.find("only a server restart") != std::string::npos && reply.find("RECOVER TABLE") == std::string::npos;
}

// An ID whose decision could not be confirmed answers after the restart only.
void TestUncertainId() {
    ScopedTempDir dir("chunkdb-txn-id-uncertain");
    constexpr auto mode = DurabilityMode::kFsyncWal;
    const std::vector<std::optional<std::string>> id{"w"};
    const std::string write = "SET BLOCK 0 0 IN a n = n + 1 ID $1\r\n";
    {
        const auto catalog = OpenSparseCatalog(dir.path(), mode);
        chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
        chunkdb::SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
        assert(engine.Execute(session, "CREATE TABLE a (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
        assert(engine.Execute(session, "CREATE TABLE b (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
        assert(engine.Execute(session, "SET BLOCK 0 0 IN a n = 1\r\n").starts_with(':'));
        {
            chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
            assert(OnlyRestartRecovers(engine.Execute(session, write, id)));
        }
        assert(OnlyRestartRecovers(engine.Execute(session, write, id)));
        // Another ID waits for the restart too, and says so.
        const std::vector<std::optional<std::string>> other{"v"};
        assert(engine.Execute(session, "SET BLOCK 0 0 IN b n = 1 ID $1\r\n", other)
            .starts_with("-ERR INTERNAL reason=transaction_recovery "));
        assert(engine.Execute(session, "SET BLOCK 0 0 IN b n = 1\r\n").starts_with(':'));
        assert(engine.Execute(session, "SHOW COMMIT $1\r\n", id).starts_with("-ERR OUTCOME_UNKNOWN "));
    }
    const auto catalog = OpenSparseCatalog(dir.path(), mode);
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
    chunkdb::SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    assert(engine.Execute(session, write, id).starts_with(':'));
    assert(engine.Execute(session, "GET BLOCK 0 0 FROM a\r\n") == "*1\r\n:2\r\n");
}

void TestUncertainGroup() {
    ScopedTempDir dir("chunkdb-txn-group-uncertain");
    constexpr auto mode = DurabilityMode::kFsyncWal;
    {
        const auto catalog = OpenSparseCatalog(dir.path(), mode);
        chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
        chunkdb::SessionState session;
        const auto run = [&](std::string_view line) { return engine.Execute(session, std::string(line) + "\r\n"); };
        assert(run("HELLO 3").starts_with("%"));
        assert(run("CREATE TABLE a (n u8) CHUNK 2 x 2") == "+OK\r\n");
        assert(run("CREATE TABLE b (n u8) CHUNK 2 x 2") == "+OK\r\n");
        assert(run("CREATE TABLE c (n u8) CHUNK 2 x 2") == "+OK\r\n");
        assert(run("CREATE TABLE d (n u8) CHUNK 2 x 2") == "+OK\r\n");
        assert(run("BEGIN") == "+OK\r\n");
        assert(run("SET BLOCK 0 0 IN a n = 1") == "_\r\n");
        assert(run("SET BLOCK 0 0 IN b n = 2") == "_\r\n");
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
        assert(OnlyRestartRecovers(run("COMMIT")));
        assert(run("BEGIN") == "+OK\r\n");
        assert(run("SET BLOCK 0 0 IN c n = 1") == "_\r\n");
        assert(run("SET BLOCK 0 0 IN d n = 2") == "_\r\n");
        assert(run("COMMIT").starts_with("-ERR INTERNAL reason=transaction_recovery "));
        assert(run("GET BLOCK 0 0 FROM c") == "_\r\n");
        assert(run("SET BLOCK 4 0 IN a n = 3").starts_with("-ERR "));
        assert(run("SET BLOCK 4 0 IN b n = 4").starts_with("-ERR "));
        assert(run("RECOVER TABLE a").starts_with("-ERR INVALID_ARGUMENT reason=transaction_recovery "));
        assert(run("DROP TABLE b").starts_with("-ERR INVALID_ARGUMENT reason=transaction_recovery "));
        // The pending decision names a and b by epoch and schema. A migration
        // that includes either is refused, and one of other tables is not.
        assert(run("MIGRATE 'both' ALTER TABLE c ADD COLUMN x u8 NULL; ALTER TABLE b ADD COLUMN x u8 NULL").starts_with("-ERR INTERNAL "));
        assert(run("MIGRATE 'gone' DROP TABLE a").starts_with("-ERR INTERNAL "));
        chunkdb::txn_test::ScopedEnv unfinished("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
        assert(run("MIGRATE 'others' ALTER TABLE c ADD COLUMN x u8 NULL; ALTER TABLE d ADD COLUMN x u8 NULL")
            .starts_with("-ERR OUTCOME_UNKNOWN "));
    }
    // One start settles the decided migration and the decided group.
    std::ostringstream report;
    assert(chunkdb::VerifyDataDirectory(dir.path(), report).errors == 0U);
    assert(report.str().find("migration_recovery_pending") != std::string::npos &&
        report.str().find("transaction_group_pending") != std::string::npos);
    const auto catalog = OpenSparseCatalog(dir.path(), mode);
    for (const auto* table : {"a", "b", "c", "d"})
        assert(catalog->Require(table)->Info().schema.columns.size() == (table[0] >= 'c' ? 2U : 1U));
    assert(catalog->Migrations().size() == 1U);
    const auto a = catalog->Require("a")->Acquire()->store().GetBlock(0, 0);
    const auto b = catalog->Require("b")->Acquire()->store().GetBlock(0, 0);
    assert(a && b && std::get<std::uint64_t>((*a)[0]) == 1U && std::get<std::uint64_t>((*b)[0]) == 2U);
}

void TestGroupDamage(const std::string& executable) {
    ScopedTempDir dir("chunkdb-txn-group-damage");
    constexpr auto mode = DurabilityMode::kFsyncWal;
    assert(RunChild(executable, {"--group-child", dir.path().string(), ModeArg(mode),
        "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1"}) == kCrashExit);
    std::vector<std::filesystem::path> members;
    for (const auto& file : std::filesystem::recursive_directory_iterator(dir.path() / "tables"))
        if (file.path().extension() == ".wal") members.push_back(file.path());
    assert(members.size() == 2U);
    const auto decision = dir.path() / "chunkdb.transactions";
    const auto saved = dir.path() / "saved-decision";
    std::ostringstream report;
    const auto checked = chunkdb::VerifyDataDirectory(dir.path(), report);
    if (checked.errors != 0U) std::fprintf(stderr, "what(): %s\n", report.str().c_str());
    assert(checked.errors == 0U && report.str().find("transaction_group_pending") != std::string::npos);
    std::filesystem::rename(decision, saved);
    assert(chunkdb::VerifyDataDirectory(dir.path(), report).errors != 0U);
    assert(Throws([&] { (void)OpenSparseCatalog(dir.path(), mode); }));
    std::filesystem::rename(saved, decision);
    for (const auto& path : members) {
        const auto size = std::filesystem::file_size(path);
        std::ifstream input(path, std::ios::binary);
        input.seekg(-1, std::ios::end);
        char last{};
        assert(input.get(last));
        input.close();
        std::filesystem::resize_file(path, size - 1U);
        const auto other = members[0] == path ? members[1] : members[0];
        const auto untouched = std::filesystem::file_size(other);
        assert(chunkdb::VerifyDataDirectory(dir.path(), report).errors != 0U);
        assert(Throws([&] { (void)OpenSparseCatalog(dir.path(), mode); }));
        assert(std::filesystem::file_size(other) == untouched);
        std::ofstream(path, std::ios::binary | std::ios::app).put(last);
    }
    assert(OpenSparseCatalog(dir.path(), mode)->Require("a")->Acquire()->store().GetBlock(0, 0));
    assert(chunkdb::VerifyDataDirectory(dir.path(), report).errors == 0U);
}

void TestSparseCommitCrash(const std::string& executable) {
    struct Case {
        const char* failpoint;
        const char* value;
        bool committed;
    };
    const Case cases[] = {
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true},
    };
    for (const auto mode : kModes) {
        for (const auto& item : cases) {
            ScopedTempDir dir("chunkdb-txn-sparse-crash");
            const auto code = RunChild(executable, {"--sparse-commit-crash-child", dir.path().string(),
                ModeArg(mode), item.failpoint, item.value});
            if (code != kCrashExit) {
                std::fprintf(stderr, "sparse COMMIT child for %s exited with %d\n", item.failpoint, code);
                assert(false);
            }
            const auto catalog = OpenSparseCatalog(dir.path(), mode);
            const auto lease = catalog->Find("world")->Acquire();
            auto& store = lease->store();
            assert(!HasTxnIntent(store.data_dir()));
            const auto row = store.GetBlock(0, 0);
            const auto other = store.GetBlock(1, 0);
            const auto whole = store.GetBlock(4, 0);
            assert(row && std::get<std::uint64_t>((*row)[0]) == (item.committed ? 10U : 1U));
            assert(std::get<std::string>((*row)[1]) == (item.committed ? "new" : "old"));
            assert(other && std::get<std::uint64_t>((*other)[0]) == 7U);
            assert(std::get<std::string>((*other)[1]) == "neighbor");
            if (item.committed) {
                assert(whole && std::get<std::uint64_t>((*whole)[0]) == 20U);
                assert(store.GetChunkVersion(0, 0) == store.GetChunkVersion(1, 0));
            } else {
                assert(!whole);
            }
        }
    }
}

void TestSparseCommitAppendFailure() {
    ScopedTempDir dir("chunkdb-txn-sparse-append-failure");
    const auto catalog = OpenSparseCatalog(dir.path(), DurabilityMode::kFsyncWal);
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = kTxnDuration}, catalog);
    chunkdb::SessionState writer;
    chunkdb::SessionState reader;
    chunkdb::SessionState observer;
    for (auto* session : {&writer, &reader, &observer})
        assert(engine.Execute(*session, "HELLO 3\r\n").starts_with("%"));
    const auto exec = [&](auto& session, std::string_view text) {
        return engine.Execute(session, std::string(text) + "\r\n");
    };
    assert(exec(observer, "CREATE TABLE world (n u8, note text(16) NULL) CHUNK 4 x 4") == "+OK\r\n");
    assert(exec(observer, "SET BLOCK 0 0 IN world n = 1, note = 'old'").starts_with(":"));
    assert(exec(observer, "SET BLOCK 4 0 IN world n = 2").starts_with(":"));
    assert(exec(reader, "BEGIN READ ONLY") == "+OK\r\n");
    constexpr std::string_view kOldRow = "*2\r\n:1\r\n$3\r\nold\r\n";
    constexpr std::string_view kOldWhole = "*2\r\n:2\r\n_\r\n";
    assert(exec(reader, "GET BLOCK 0 0 FROM world") == kOldRow);
    auto& charged = reader.transaction->budget->bytes;
    const auto baseline = charged.load();
    const auto wal = [&] {
        const auto lease = catalog->Find("world")->Acquire();
        auto& store = lease->store();
        return chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), ChunkCoord{});
    }();
    const auto boundary = std::filesystem::file_size(wal);
    const auto stage = [&] {
        assert(exec(writer, "BEGIN") == "+OK\r\n");
        assert(exec(writer, "SET BLOCK 0 0 IN world n = 10, note = 'replacement'") == "_\r\n");
        assert(exec(writer, "GET CHUNK 1 0 FROM world").starts_with("$"));
        assert(exec(writer, "SET BLOCK 4 0 IN world n = 20") == "_\r\n");
        assert(charged.load() > baseline);
    };
    stage();
    {
        chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT", "1");
        const auto refused = exec(writer, "COMMIT");
        assert(refused.starts_with("-ERR INTERNAL "));
        const auto* pending = std::getenv("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT");
        assert(pending == nullptr || *pending == '\0');
    }
    assert(!writer.transaction && charged.load() == baseline);
    assert(std::filesystem::file_size(wal) == boundary);
    for (auto* session : {&reader, &observer}) {
        assert(exec(*session, "GET BLOCK 0 0 FROM world") == kOldRow);
        assert(exec(*session, "GET BLOCK 4 0 FROM world") == kOldWhole);
    }
    stage();
    assert(exec(writer, "COMMIT").starts_with(":"));
    assert(charged.load() == baseline);
    assert(exec(reader, "GET BLOCK 0 0 FROM world") == kOldRow);
    assert(exec(reader, "GET BLOCK 4 0 FROM world") == kOldWhole);
    assert(exec(reader, "COMMIT") == "_\r\n");
    assert(exec(observer, "GET BLOCK 0 0 FROM world") == "*2\r\n:10\r\n$11\r\nreplacement\r\n");
    assert(exec(observer, "GET BLOCK 4 0 FROM world") == "*2\r\n:20\r\n_\r\n");
}

// Commits A=10, B=20, C=30 with the failpoint armed; the commit never
// returns. With `staged`, a relaxed write of A waits in its batch first.
int RunCommitChild(
    const std::filesystem::path& dir,
    DurabilityMode mode,
    const char* failpoint,
    const char* value,
    bool staged) {
    ChunkStore store(CrashConfig(dir, mode));
    if (staged) {
        WriteCounter(store, kA, kStagedA);
    }
    auto snapshot = store.BeginTxnSnapshot(kTxnDuration);
    std::vector<TxnChunkWrite> writes;
    for (const auto& [coord, counter] : std::vector<std::pair<ChunkCoord, std::uint32_t>>{{kA, 10}, {kB, 20}, {kC, 30}}) {
        auto state = store.ReadChunkStateAt(*snapshot, coord.x, coord.y);
        SetCounter(&state, counter);
        writes.push_back(TxnChunkWrite{.coord = coord, .state = std::move(state)});
    }
    chunkdb::txn_test::ScopedEnv armed(failpoint, value);
    (void)store.CommitTransaction(*snapshot, {kA, kB, kC}, std::move(writes));
    return 3;
}

// Opens the store with the recovery failpoint armed.
int RunRecoveryChild(const std::filesystem::path& dir, DurabilityMode mode) {
    chunkdb::txn_test::ScopedEnv armed("CHUNKDB_FAILPOINT_CRASH_TXN_RECOVERY_AFTER_TRUNCATE_ONCE", "1");
    ChunkStore store(CrashConfig(dir, mode));
    return 3;
}

void Seed(const std::filesystem::path& dir, DurabilityMode mode) {
    ChunkStore store(CrashConfig(dir, mode));
    WriteCounter(store, kA, 1);
    WriteCounter(store, kB, 2);
    store.WalBarrier();
}

// All of the transaction or none of it, then the store goes on.
void ExpectAllOrNone(const std::filesystem::path& dir, DurabilityMode mode, bool committed, std::uint32_t base_a = 1) {
    {
        ChunkStore store(CrashConfig(dir, mode));
        assert(!HasTxnIntent(dir));
        assert(store.CoordinateStats().present_blocks == (committed ? 3U : 2U));
        const auto a = ReadCounter(store, kA);
        const auto b = ReadCounter(store, kB);
        const auto c = ReadCounter(store, kC);
        if (committed) {
            assert(a == 10U && b == 20U && c == 30U);
            const auto version = store.GetChunkVersion(kA.x, kA.y);
            assert(store.GetChunkVersion(kB.x, kB.y) == version);
            assert(store.GetChunkVersion(kC.x, kC.y) == version);
        } else {
            assert(a == base_a && b == 2U && c == 0U);
        }
        (void)Transfer(store, kA, kC, 1);
        WriteCounter(store, kB, 77);
    }
    ChunkStore again(CrashConfig(dir, mode));
    assert(ReadCounter(again, kA) + ReadCounter(again, kC) == (committed ? 40U : base_a));
    assert(ReadCounter(again, kB) == 77U);
    assert(!HasTxnIntent(dir));
}

void ExpectReadOnlyFailsClosed(const std::filesystem::path& dir, DurabilityMode mode) {
    auto config = CrashConfig(dir, mode);
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    assert(Throws([&] {
        ChunkStore reader(config);
        (void)ReadCounter(reader, kA);
    }));
}

void TestCrashAtEveryFailpoint(const std::string& executable) {
    struct Case {
        const char* failpoint;
        const char* value;
        bool committed;
    };
    const std::vector<Case> cases = {
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "0", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "2", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "3", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1", true},
        {"CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_TORN_WRITE_ONCE", "1", false},
        {"CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_BEFORE_SYNC_ONCE", "1", false},
    };
    const auto run = [&](DurabilityMode mode, const Case& item, bool staged) {
        ScopedTempDir dir("chunkdb-txn-crash");
        Seed(dir.path(), mode);
        const int code = RunChild(
            executable,
            {"--commit-crash-child", dir.path().string(), ModeArg(mode), item.failpoint, item.value,
             staged ? "staged" : "seeded"});
        if (code != kCrashExit) {
            std::fprintf(stderr, "child for %s=%s exited with %d\n", item.failpoint, item.value, code);
            assert(false);
        }
        // The crash left the generation odd: readers fail closed until a
        // writer recovers.
        ExpectReadOnlyFailsClosed(dir.path(), mode);
        ExpectAllOrNone(dir.path(), mode, item.committed, staged ? kStagedA : 1U);
    };
    for (const auto mode : kModes) {
        for (const auto& item : cases) {
            run(mode, item, false);
        }
    }
    // The staged write reaches the WAL before the boundary, so it stays
    // whether the transaction does or not.
    for (const auto& item : cases) {
        if (std::string(item.failpoint) == "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES" ||
            std::string(item.failpoint) == "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE") {
            run(DurabilityMode::kRelaxed, item, true);
        }
    }
}

int RunEvictionWalChild(const std::filesystem::path& dir, const char* failpoint) {
    auto config = CrashConfig(dir, DurabilityMode::kRelaxed);
    config.max_loaded_chunks = 1U;
    config.wal_group_commit_updates = 8U;
    ChunkStore store(config);
    WriteCounter(store, kA, 11U);
    assert(store.OpenWalStreamCountForTests() == 0U);
    chunkdb::txn_test::ScopedEnv armed(failpoint, "1");
    // Loading C evicts A and appends A's pending batch using a temporary stream.
    WriteCounter(store, kC, 22U);
    return 3;
}

void TestEvictionWalCrash(const std::string& executable) {
    constexpr auto mode = DurabilityMode::kRelaxed;
    for (const auto& [failpoint, expected] : {
             std::pair{"CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_TORN_WRITE_ONCE", 1U},
             std::pair{"CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_BEFORE_SYNC_ONCE", 11U}}) {
        ScopedTempDir dir("chunkdb-eviction-wal-crash");
        Seed(dir.path(), mode);
        assert(RunChild(executable, {"--eviction-wal-child", dir.path().string(), failpoint}) == kCrashExit);
        ExpectReadOnlyFailsClosed(dir.path(), mode);
        ChunkStore recovered(CrashConfig(dir.path(), mode));
        assert(ReadCounter(recovered, kA) == expected);
        assert(ReadCounter(recovered, kB) == 2U);
        assert(ReadCounter(recovered, kC) == 0U);
        assert(!HasTxnIntent(dir.path()));
    }
}

// A crash while recovery truncates the WALs of an uncommitted transaction:
// the intent is still there, and the next start finishes the job.
void TestCrashDuringRecovery(const std::string& executable) {
    for (const auto mode : kModes) {
        ScopedTempDir dir("chunkdb-txn-crash-recovery");
        Seed(dir.path(), mode);
        assert(RunChild(
                   executable,
                   {"--commit-crash-child", dir.path().string(), ModeArg(mode),
                    "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "3", "seeded"}) == kCrashExit);
        assert(HasTxnIntent(dir.path()));
        assert(RunChild(executable, {"--recovery-crash-child", dir.path().string(), ModeArg(mode)}) == kCrashExit);
        assert(HasTxnIntent(dir.path()));
        ExpectAllOrNone(dir.path(), mode, false);
    }
}

// Keep the last synced name outside the table, then stop after the live
// rollback has repaired the WAL and unlinked its intent, before the sync.
int RunRollbackUnlinkChild(const std::filesystem::path& root) {
    ChunkStore store(CrashConfig(root / "table", DurabilityMode::kFsyncWal));
    const auto intents = chunkdb::ConditionalIntentDirectory(store.data_dir());
    chunkdb::SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == intents) std::filesystem::copy(intents, root / "durable");
    });
    chunkdb::SetBeforeDirectorySyncHookForTests([&](const auto& path) {
        if (path == intents && std::filesystem::is_empty(intents)) chunkdb::ExitAbruptly(kCrashExit);
    });
    chunkdb::txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT", "1");
    (void)Transfer(store, kA, kB, 1U);
    return 3;
}

constexpr int kUnsyncedUnlinkExit = 87;

void RunWriteAfterUnlinkChild(const std::filesystem::path& table) {
    const auto intents = chunkdb::ConditionalIntentDirectory(std::filesystem::canonical(table));
    bool synced = false;
    chunkdb::SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == intents) synced = true;
    });
    ChunkStore store(CrashConfig(table, DurabilityMode::kFsyncWal));
    chunkdb::SetDirectorySyncObserverForTests({});
    assert(ReadCounter(store, kA) == 1U);
    WriteCounter(store, kA, 77U);
    chunkdb::ExitAbruptly(synced ? kCrashExit : kUnsyncedUnlinkExit);
}

void TestCrashAfterRollbackUnlink(const std::string& executable) {
    ScopedTempDir dir("chunkdb-rollback-unlink");
    const auto table = dir.path() / "table";
    const auto intents = chunkdb::ConditionalIntentDirectory(table);
    const auto durable = dir.path() / "durable";
    Seed(table, DurabilityMode::kFsyncWal);
    assert(RunChild(executable, {"--rollback-unlink-child", dir.path().string()}) == kCrashExit);
    assert(std::filesystem::is_empty(intents) && !std::filesystem::is_empty(durable));

    const int code = RunChild(executable, {"--write-after-unlink-child", table.string()});
    assert(code == kCrashExit || code == kUnsyncedUnlinkExit);
    // Power loss can restore the old directory entry only if the first
    // reopen left the unlink unconfirmed.
    if (code == kUnsyncedUnlinkExit) std::filesystem::copy(durable, intents);
    ChunkStore recovered(CrashConfig(table, DurabilityMode::kFsyncWal));
    assert(ReadCounter(recovered, kA) == 77U);
    assert(ReadCounter(recovered, kB) == 2U);
    assert(code == kCrashExit);
}

void TestEmptyIntentSyncFailureRefusesWriter() {
    ScopedTempDir dir("chunkdb-empty-intents");
    Seed(dir.path(), DurabilityMode::kFsyncWal);
    const auto intents = chunkdb::ConditionalIntentDirectory(std::filesystem::canonical(dir.path()));
    std::filesystem::create_directories(intents);
    chunkdb::SetBeforeDirectorySyncHookForTests([&](const auto& path) {
        if (path == intents) throw std::runtime_error("injected intent directory sync failure");
    });
    auto config = CrashConfig(dir.path(), DurabilityMode::kFsyncWal);
    {
        config.access_mode = chunkdb::AccessMode::kReadOnly;
        ChunkStore reader(config);
        assert(ReadCounter(reader, kA) == 1U);
    }
    config.access_mode = chunkdb::AccessMode::kReadWrite;
    bool refused = false;
    try { ChunkStore writer(config); }
    catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()) == "injected intent directory sync failure";
    }
    chunkdb::SetBeforeDirectorySyncHookForTests({});
    assert(refused);
    ChunkStore recovered(config);
    assert(ReadCounter(recovered, kA) == 1U);
}

// A three-dimensional table with a chunk column: the transaction intent
// names three-axis chunks, and each commit frame carries metadata as well as
// blocks. A crash leaves both all-or-none.
constexpr ChunkCoord kA3{0, 0, 1};
constexpr ChunkCoord kB3{1, 0, -1};
// No WAL before the transaction.
constexpr ChunkCoord kC3{0, 1, 2};

chunkdb::StoreConfig Crash3DConfig(const std::filesystem::path& dir, DurabilityMode mode) {
    auto config = CrashConfig(dir, mode);
    config.geometry.dims = 3U;
    config.geometry.chunk_depth_blocks = 2U;
    config.geometry.large_chunk_depth_chunks = 2U;
    chunkdb::TableSchema metadata;
    metadata.next_column_id = 2;
    metadata.columns = {{.id = 1, .name = "tag", .type = {chunkdb::ColumnKind::kUnsigned, 8}, .nullable = true,
        .default_value = {}}};
    config.chunk_schema = metadata;
    return config;
}

std::uint32_t Counter3D(ChunkStore& store, const ChunkCoord& coord) {
    return chunkdb::txn_test::CounterOf(store.ReadChunkState(coord));
}

std::optional<std::uint64_t> Tag(ChunkStore& store, const ChunkCoord& coord) {
    const auto state = store.ReadChunkState(coord);
    if (!state.chunk_columns) return std::nullopt;
    const auto values = chunkdb::DecodeChunkColumns(store.geometry().chunk_schema(), state.chunk_columns->bytes);
    if (std::holds_alternative<std::monostate>(values[0])) return std::nullopt;
    return std::get<std::uint64_t>(values[0]);
}

void Seed3D(const std::filesystem::path& dir, DurabilityMode mode) {
    ChunkStore store(Crash3DConfig(dir, mode));
    store.SetBlockBits3D(kA3.x * 4, kA3.y * 4, kA3.z * 2, chunkdb::txn_test::CounterBits(1));
    store.SetBlockBits3D(kB3.x * 4, kB3.y * 4, kB3.z * 2, chunkdb::txn_test::CounterBits(2));
    store.WalBarrier();
}

// Commits A=10, B=20, C=30 with tags 11, 21 and 31 under the armed failpoint.
int RunCommit3DChild(const std::filesystem::path& dir, DurabilityMode mode, const char* failpoint, const char* value) {
    ChunkStore store(Crash3DConfig(dir, mode));
    auto snapshot = store.BeginTxnSnapshot(kTxnDuration);
    std::vector<TxnChunkWrite> writes;
    for (const auto& [coord, counter] : std::vector<std::pair<ChunkCoord, std::uint32_t>>{{kA3, 10}, {kB3, 20}, {kC3, 30}}) {
        auto state = store.ReadChunkStateAt(*snapshot, coord);
        SetCounter(&state, counter);
        state.chunk_columns = std::make_shared<const chunkdb::ChunkColumnState>(chunkdb::AssignChunkColumns(
            store.geometry().chunk_schema(), state.chunk_columns.get(),
            {{"tag", static_cast<std::uint64_t>(counter + 1U)}}, !state.written));
        writes.push_back(TxnChunkWrite{.coord = coord, .state = std::move(state)});
    }
    chunkdb::txn_test::ScopedEnv armed(failpoint, value);
    (void)store.CommitTransaction(*snapshot, {kA3, kB3, kC3}, std::move(writes));
    return 3;
}

void ExpectAllOrNone3D(const std::filesystem::path& dir, DurabilityMode mode, bool committed) {
    ChunkStore store(Crash3DConfig(dir, mode));
    assert(!HasTxnIntent(dir));
    assert(store.CoordinateStats().present_blocks == (committed ? 3U : 2U));
    if (committed) {
        assert(Counter3D(store, kA3) == 10U && Counter3D(store, kB3) == 20U && Counter3D(store, kC3) == 30U);
        assert(Tag(store, kA3) == 11U && Tag(store, kB3) == 21U && Tag(store, kC3) == 31U);
        const auto version = store.ReadChunkState(kA3).version;
        assert(store.ReadChunkState(kB3).version == version && store.ReadChunkState(kC3).version == version);
    } else {
        assert(Counter3D(store, kA3) == 1U && Counter3D(store, kB3) == 2U && Counter3D(store, kC3) == 0U);
        assert(!Tag(store, kA3) && !Tag(store, kB3) && !Tag(store, kC3));
        assert(!store.ReadChunkState(kC3).written);
    }
    store.SetBlockBits3D(kB3.x * 4, kB3.y * 4, kB3.z * 2, chunkdb::txn_test::CounterBits(77));
    assert(Counter3D(store, kB3) == 77U);
}

void TestDimensionalMetadataCrash(const std::string& executable) {
    const std::vector<std::pair<const char*, const char*>> before = {
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1"},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "0"},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1"},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "2"},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "3"},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", "1"},
    };
    const std::vector<std::pair<const char*, const char*>> after = {
        {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1"},
        {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1"},
    };
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        for (const bool committed : {false, true}) {
            for (const auto& [failpoint, value] : committed ? after : before) {
                ScopedTempDir dir("chunkdb-txn-crash-3d");
                Seed3D(dir.path(), mode);
                const int code = RunChild(executable,
                    {"--commit-crash-3d-child", dir.path().string(), ModeArg(mode), failpoint, value});
                if (code != kCrashExit) {
                    std::fprintf(stderr, "3D child for %s=%s exited with %d\n", failpoint, value, code);
                    assert(false);
                }
                ExpectAllOrNone3D(dir.path(), mode, committed);
            }
        }
    }
}

// One write outside a transaction changes blocks and metadata of a 3D chunk in one WAL frame.
int RunAutocommit3DChild(const std::filesystem::path& dir, DurabilityMode mode, const char* failpoint) {
    ChunkStore store(Crash3DConfig(dir, mode));
    chunkdb::txn_test::ScopedEnv armed(failpoint, "1");
    (void)store.TransformChunkState(kA3, std::nullopt, false, [&](chunkdb::ChunkState& state) {
        SetCounter(&state, 10);
        state.chunk_columns = std::make_shared<const chunkdb::ChunkColumnState>(chunkdb::AssignChunkColumns(
            store.geometry().chunk_schema(), state.chunk_columns.get(), {{"tag", std::uint64_t{11U}}}, !state.written));
    });
    return 3;
}

bool HasRollbackIntent(const std::filesystem::path& dir) {
    for (const auto& entry : std::filesystem::recursive_directory_iterator(dir))
        if (entry.is_regular_file() && entry.path().extension() == ".rollback") return true;
    return false;
}

void TestDimensionalAutocommitMetadataCrash(const std::string& executable) {
    const std::vector<std::pair<const char*, bool>> boundaries = {
        {"CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_BEFORE_WAL_APPEND_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_TORN_WRITE_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_WAL_APPEND_ONCE", true},
    };
    for (const auto& [failpoint, committed] : boundaries) {
        ScopedTempDir dir("chunkdb-autocommit-crash-3d");
        Seed3D(dir.path(), DurabilityMode::kFsyncWal);
        const int code = RunChild(executable,
            {"--autocommit-crash-3d-child", dir.path().string(), ModeArg(DurabilityMode::kFsyncWal), failpoint});
        if (code != kCrashExit) {
            std::fprintf(stderr, "3D autocommit child for %s exited with %d\n", failpoint, code);
            assert(false);
        }
        ChunkStore store(Crash3DConfig(dir.path(), DurabilityMode::kFsyncWal));
        assert(!HasRollbackIntent(dir.path()));
        assert(Counter3D(store, kA3) == (committed ? 10U : 1U));
        assert(Tag(store, kA3) == (committed ? std::optional<std::uint64_t>{11U} : std::nullopt));
        assert(Counter3D(store, kB3) == 2U);
        store.SetBlockBits3D(kA3.x * 4, kA3.y * 4, kA3.z * 2, chunkdb::txn_test::CounterBits(77));
        assert(Counter3D(store, kA3) == 77U && Tag(store, kA3) == (committed ? std::optional<std::uint64_t>{11U} : std::nullopt));
    }
}


// One unconditional whole-state write of blocks and metadata to a written
// chunk (A) or a never-written one (C). The process ends inside the WAL append or after the acknowledgement.
// Nothing else takes a version in this process, so the write reserves the
// version after an acknowledged anchor write, recorded first.
int RunWholeState3DChild(const std::filesystem::path& dir, DurabilityMode mode, const std::string& failpoint,
    const std::string& target, const std::filesystem::path& record) {
    ChunkStore store(Crash3DConfig(dir, mode));
    auto anchor = store.ReadChunkState(kB3);
    SetCounter(&anchor, 3);
    const auto anchored = store.WriteChunkState(kB3, anchor, std::nullopt);
    const auto reserved = anchored.version + 1U;
    { std::ofstream(record) << reserved << '\n'; }
    const auto coord = target == "a" ? kA3 : kC3;
    auto state = store.ReadChunkState(coord);
    SetCounter(&state, 10);
    state.chunk_columns = std::make_shared<const chunkdb::ChunkColumnState>(chunkdb::AssignChunkColumns(
        store.geometry().chunk_schema(), state.chunk_columns.get(), {{"tag", std::uint64_t{11U}}}, !state.written));
    if (failpoint != "none") {
        chunkdb::txn_test::ScopedEnv armed(failpoint.c_str(), "1");
        (void)store.WriteChunkState(coord, state, std::nullopt);
        return 3;
    }
    if (store.WriteChunkState(coord, state, std::nullopt).version != reserved) return 4;
    chunkdb::ExitAbruptly(kCrashExit);
}

// After the restart the chunk holds its old state or all of the new one with
// the reserved version, never a mix; an acknowledged write is always there.
// A write whose frame reached the WAL before the process ended survives even
// unacknowledged: no record beside the WAL rolls it back.
void TestUnconditionalWholeStateCrash(const std::string& executable) {
    const std::vector<std::pair<const char*, bool>> points = {
        {"CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_TORN_WRITE_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_BEFORE_SYNC_ONCE", true},
        {"none", true},
    };
    for (const auto mode : {DurabilityMode::kFsyncWal, DurabilityMode::kFsyncCheckpoint}) {
        for (const std::string target : {"a", "c"}) {
            for (const auto& [failpoint, applied] : points) {
                ScopedTempDir dir("chunkdb-whole-state-crash-3d");
                Seed3D(dir.path(), mode);
                const auto coord = target == "a" ? kA3 : kC3;
                std::uint64_t seeded = 0U;
                {
                    ChunkStore store(Crash3DConfig(dir.path(), mode));
                    seeded = store.ReadChunkState(coord).version;
                }
                const auto record = dir.path() / "reserved.txt";
                const int code = RunChild(executable, {"--whole-state-crash-3d-child", dir.path().string(),
                    ModeArg(mode), failpoint, target, record.string()});
                if (code != kCrashExit) {
                    std::fprintf(stderr, "whole-state child for %s on %s exited with %d\n", failpoint, target.c_str(), code);
                    assert(false);
                }
                std::uint64_t reserved = 0U;
                { std::ifstream(record) >> reserved; }
                assert(reserved != 0U);
                ChunkStore store(Crash3DConfig(dir.path(), mode));
                assert(!HasRollbackIntent(dir.path()));
                assert(store.CoordinateStats().present_blocks == (applied && target == "c" ? 3U : 2U));
                const auto state = store.ReadChunkState(coord);
                if (applied) {
                    assert(state.written && state.version == reserved);
                    assert(Counter3D(store, coord) == 10U && Tag(store, coord) == std::optional<std::uint64_t>{11U});
                } else if (target == "a") {
                    assert(state.written && state.version == seeded);
                    assert(Counter3D(store, coord) == 1U && Tag(store, coord) == std::nullopt);
                } else {
                    assert(!state.written && state.version == 0U && Counter3D(store, coord) == 0U);
                }
                assert(Counter3D(store, kB3) == 3U);
                // The store goes on, above every version the crashed process issued.
                auto next = store.ReadChunkState(coord);
                SetCounter(&next, 77);
                assert(store.WriteChunkState(coord, next, std::nullopt).version > reserved);
            }
        }
    }
}

void RunRelaxedInputChild(const std::filesystem::path& dir, bool flush) {
    const auto config = CrashConfig(dir, DurabilityMode::kRelaxed);
    auto catalog = std::make_shared<chunkdb::TableCatalog>(chunkdb::CatalogConfigFromStoreConfig(config));
    chunkdb::CommandEngine engine({.require_auth = false, .txn_max_duration = kTxnDuration}, catalog);
    chunkdb::SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%15\r\n"));
    assert(engine.Execute(session, "CREATE TABLE input (n u16 REQUIRED) CHUNK 4 x 4\r\n") == "+OK\r\n");
    assert(engine.Execute(session, "CREATE TABLE derived (n u16 REQUIRED) CHUNK 4 x 4\r\n") == "+OK\r\n");
    assert(engine.Execute(session, "SET BLOCK 0 0 IN input n = 7\r\n").starts_with(':'));
    if (flush) assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
    assert(engine.Execute(session, "BEGIN\r\n") == "+OK\r\n");
    assert(engine.Execute(session, "GET BLOCK 0 0 FROM input\r\n") == "*1\r\n:7\r\n");
    assert(engine.Execute(session, "SET BLOCK 0 0 IN derived n = 14\r\n") == "_\r\n");
    assert(engine.Execute(session, "COMMIT\r\n").starts_with(':'));
    chunkdb::ExitAbruptly(kCrashExit);
}

void TestRelaxedInputDurability(const std::string& executable) {
    for (const bool flush : {false, true}) {
        ScopedTempDir dir("chunkdb-txn-relaxed-input");
        assert(RunChild(executable, {"--relaxed-input-child", dir.path().string(), flush ? "flush" : "batch"}) == kCrashExit);
        const auto config = CrashConfig(dir.path(), DurabilityMode::kRelaxed);
        auto catalog = std::make_shared<chunkdb::TableCatalog>(chunkdb::CatalogConfigFromStoreConfig(config));
        chunkdb::CommandEngine engine({.require_auth = false}, catalog);
        chunkdb::SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%15\r\n"));
        assert(engine.Execute(session, "GET BLOCK 0 0 FROM derived\r\n") == "*1\r\n:14\r\n");
        assert(engine.Execute(session, "GET BLOCK 0 0 FROM input\r\n") == (flush ? "*1\r\n:7\r\n" : "_\r\n"));
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 6 && std::string_view(argv[1]) == "--group-child")
        return RunGroupChild(argv[2], ParseMode(argv[3]), argv[4], argv[5]);
    if (argc == 6 && std::string_view(argv[1]) == "--archived-group-child")
        return RunArchivedGroupChild(argv[2], ParseMode(argv[3]), argv[4], argv[5]);
    if (argc == 6 && std::string_view(argv[1]) == "--statement-group-child")
        return RunStatementGroupChild(argv[2], ParseMode(argv[3]), argv[4], argv[5]);
    if (argc == 4 && std::string_view(argv[1]) == "--group-recovery-child") {
        chunkdb::txn_test::ScopedEnv armed("CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_RECOVERY_AFTER_MEMBER_ONCE", "1");
        (void)OpenSparseCatalog(argv[2], ParseMode(argv[3]));
        return 3;
    }
    if (argc == 7 && std::string_view(argv[1]) == "--id-child")
        return RunIdChild(argv[2], ParseMode(argv[3]), argv[4], argv[5], argv[6]);
    if (argc == 6 && std::string(argv[1]) == "--sparse-commit-crash-child") {
        return RunSparseCommitChild(argv[2], ParseMode(argv[3]), argv[4], argv[5]);
    }
    if (argc == 7 && std::string(argv[1]) == "--commit-crash-child") {
        return RunCommitChild(argv[2], ParseMode(argv[3]), argv[4], argv[5], std::string(argv[6]) == "staged");
    }
    if (argc == 6 && std::string(argv[1]) == "--commit-crash-3d-child") {
        return RunCommit3DChild(argv[2], ParseMode(argv[3]), argv[4], argv[5]);
    }
    if (argc == 5 && std::string(argv[1]) == "--autocommit-crash-3d-child") {
        return RunAutocommit3DChild(argv[2], ParseMode(argv[3]), argv[4]);
    }
    if (argc == 7 && std::string(argv[1]) == "--whole-state-crash-3d-child") {
        return RunWholeState3DChild(argv[2], ParseMode(argv[3]), argv[4], argv[5], argv[6]);
    }
    if (argc == 4 && std::string(argv[1]) == "--recovery-crash-child") {
        return RunRecoveryChild(argv[2], ParseMode(argv[3]));
    }
    if (argc == 3 && std::string(argv[1]) == "--rollback-unlink-child") {
        return RunRollbackUnlinkChild(argv[2]);
    }
    if (argc == 3 && std::string(argv[1]) == "--write-after-unlink-child") {
        RunWriteAfterUnlinkChild(argv[2]);
    }
    if (argc == 4 && std::string(argv[1]) == "--relaxed-input-child") {
        RunRelaxedInputChild(argv[2], std::string(argv[3]) == "flush");
        return 3;
    }
    if (argc == 4 && std::string(argv[1]) == "--eviction-wal-child") {
        return RunEvictionWalChild(argv[2], argv[3]);
    }
    TestCrashAtEveryFailpoint(argv[0]);
    TestSparseCommitCrash(argv[0]);
    TestGroupCrash(argv[0]);
    TestArchivedGroupCrash(argv[0]);
    TestStatementGroupCrash(argv[0]);
    TestIdCrash(argv[0]);
    TestRecoveredGroupBackup(argv[0]);
    TestIdGroupIdentityCrash(argv[0]);
    TestUncertainId();
    TestUncertainGroup();
    TestGroupDamage(argv[0]);
    TestSparseCommitAppendFailure();
    TestCrashDuringRecovery(argv[0]);
    TestCrashAfterRollbackUnlink(argv[0]);
    TestEmptyIntentSyncFailureRefusesWriter();
    TestDimensionalMetadataCrash(argv[0]);
    TestDimensionalAutocommitMetadataCrash(argv[0]);
    TestUnconditionalWholeStateCrash(argv[0]);
    TestRelaxedInputDurability(argv[0]);
    TestEvictionWalCrash(argv[0]);
    return 0;
}
