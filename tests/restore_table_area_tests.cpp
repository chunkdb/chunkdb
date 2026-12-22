// chunkdb_restore --table [--as] [--area ... TO ...] [--allow-split]
// (docs/BACKUP.md): one table of a backup, or the chunks of an area, added
// offline to a data directory as a new table; an area that splits a commit
// needs --allow-split.

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "backup.hpp"
#include "catalog_revision.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "slot_watch.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;

bool Contains(const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; }

void Reply(const std::string& actual, std::string_view expected) {
    if (actual != expected) {
        std::cerr << "expected " << expected << ", received " << actual << std::endl;
        assert(false);
    }
}

// Names what failed on a line of its own, with what the step printed.
void Check(bool passed, std::string_view step, std::string_view output = {}) {
    if (passed) return;
    std::cerr << "\nfailed: " << step << "\n" << output << std::endl;
    assert(false);
}

int ExitCode(int status) {
#ifdef _WIN32
    return status;
#else
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
}

struct Fixture {
    std::string restore;
    test::ScopedTempDir directory{"chunkdb-restore-table-area"};
    std::filesystem::path root = std::filesystem::canonical(directory.path());
    std::filesystem::path source = root / "source", backups = root / "backups", backup = backups / "b";
    std::uint64_t split = 0U, deleting = 0U;

    // Table t: chunks (0,0) and (1,0), a transaction over (0,0) and (3,0),
    // chunk (5,5), and a tombstone at (4,4).
    explicit Fixture(std::string executable) : restore(std::move(executable)) {
        std::filesystem::create_directories(backups);
        std::filesystem::permissions(backups, std::filesystem::perms::owner_all);
        CatalogConfig config;
        config.data_dir = source;
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(
            EngineConfig{.require_auth = false, .backup_dir = backups, .txn_max_duration = txn_test::kTxnDuration},
            catalog);
        SessionState session;
        const auto run = [&](std::string_view statement) { return engine.Execute(session, std::string(statement) + "\r\n"); };
        assert(run("HELLO 3").starts_with("%"));
        Reply(run("CREATE TABLE t (a u8 DEFAULT 0) CHUNK 2 x 2"), "+OK\r\n");
        for (const auto* statement : {"SET BLOCK 0 0 IN t a = 1", "SET BLOCK 2 0 IN t a = 2", "SET BLOCK 10 10 IN t a = 3", "SET BLOCK 14 14 IN t a = 7",
                 "SET BLOCK 8 8 IN t a = 4", "DELETE BLOCK 8 8 FROM t"})
            assert(run(statement).starts_with(":"));
        {
            auto lease = catalog->Require("t")->Acquire();
            lease->store().CheckpointForTests(4, 4);
        }
        Reply(run("BEGIN"), "+OK\r\n");
        assert(!run("SET BLOCK 0 1 IN t a = 5").starts_with("-ERR"));
        assert(!run("SET BLOCK 6 0 IN t a = 6").starts_with("-ERR"));
        const auto commit = run("COMMIT");
        assert(!commit.starts_with("-ERR"));
        split = catalog->Require("t")->Acquire()->store().GetChunkVersion(3, 0);
        assert(split == catalog->Require("t")->Acquire()->store().GetChunkVersion(0, 0));
        // A transaction that writes (0,1) and empties (7,7), which collection
        // then turns into a tombstone.
        Reply(run("BEGIN"), "+OK\r\n");
        assert(!run("SET BLOCK 0 2 IN t a = 8").starts_with("-ERR"));
        assert(!run("DELETE BLOCK 14 14 FROM t").starts_with("-ERR"));
        assert(!run("COMMIT").starts_with("-ERR"));
        deleting = catalog->Require("t")->Acquire()->store().GetChunkVersion(0, 1);
        {
            auto lease = catalog->Require("t")->Acquire();
            lease->store().CheckpointForTests(7, 7);
        }
        assert(run("SHOW TABLE STATS t").find("$10\r\ntombstones\r\n:2\r\n") != std::string::npos);
        assert(run("BACKUP TO 'b'").starts_with("%4\r\n"));
    }
    int Run(const std::string& args, std::string* output) const {
        const auto log = root / "restore.log";
        std::string command = "\"" + restore + "\" " + args + " > \"" + log.string() + "\" 2>&1";
#ifdef _WIN32
        command = "\"" + command + "\"";
#endif
        const int status = std::system(command.c_str());
        // As text: Windows ends the program's lines with CR LF.
        std::ifstream input(log);
        output->assign(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
        return ExitCode(status);
    }
    [[nodiscard]] std::string Args(const std::string& options, const std::filesystem::path& target) const {
        return options + " \"" + backup.string() + "\" \"" + target.string() + "\"";
    }
};

// Statements against `data`, whose catalog opens for each call.
std::string Query(const std::filesystem::path& data, std::string_view statement) {
    CatalogConfig config;
    config.data_dir = data;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    return engine.Execute(session, std::string(statement) + "\r\n");
}

void WholeTable(const Fixture& f) {
    std::string output;
    const auto target = f.root / "whole";
    assert(f.Run(f.Args("--table t", target), &output) == 0);
    assert(Contains(output, "restored table t as t: epoch ") && !Contains(output, "split commits"));
    Reply(Query(target, "GET BLOCK 10 10 FROM t"), "*1\r\n:3\r\n");
    Reply(Query(target, "GET BLOCK 6 0 FROM t"), "*1\r\n:6\r\n");
    assert(Query(target, "SHOW TABLE STATS t").find("$10\r\ntombstones\r\n:2\r\n") != std::string::npos);
    std::ostringstream findings;
    assert(VerifyDataDirectory(target, findings).errors == 0U);
    // The name is taken now; another one is not.
    assert(f.Run(f.Args("--table t", target), &output) == 1 && Contains(output, "already exists"));
    assert(f.Run(f.Args("--table t --as copy", target), &output) == 0 && Contains(output, "as copy"));
    Reply(Query(target, "GET BLOCK 2 0 FROM copy"), "*1\r\n:2\r\n");
    // A running server holds the writer lock.
    {
        CatalogConfig config;
        config.data_dir = target;
        TableCatalog running(config);
        assert(f.Run(f.Args("--table t --as third", target), &output) == 1);
    }
    assert(f.Run(f.Args("--table missing --as fourth", target), &output) == 1 && Contains(output, "no table 'missing'"));
    // A failed restore leaves a directory it would have made absent.
    assert(f.Run(f.Args("--table missing", f.root / "never"), &output) == 1 && !std::filesystem::exists(f.root / "never"));
    std::filesystem::create_directory(f.root / "empty");
    assert(f.Run(f.Args("--table missing", f.root / "empty"), &output) == 1 && std::filesystem::is_empty(f.root / "empty"));
}

void Areas(const Fixture& f) {
    std::string output;
    const auto target = f.root / "areas";
    // The transaction changed (0,0) inside and (3,0) outside the area.
    assert(f.Run(f.Args("--table t --area 0 0 TO 1 0", target), &output) == 1);
    assert(Contains(output, "splits 1 commits") && Contains(output, std::to_string(f.split)) && Contains(output, "--allow-split"));
    assert(f.Run(f.Args("--table t --as split --area 0 0 TO 1 0 --allow-split", target), &output) == 0);
    assert(Contains(output, "2 chunks in the area") && Contains(output, "split commits: " + std::to_string(f.split)));
    Reply(Query(target, "GET BLOCK 0 1 FROM split"), "*1\r\n:5\r\n");
    Reply(Query(target, "GET BLOCK 2 0 FROM split"), "*1\r\n:2\r\n");
    Reply(Query(target, "GET BLOCK 6 0 FROM split"), "_\r\n");
    Reply(Query(target, "GET BLOCK 10 10 FROM split"), "_\r\n");
    assert(Query(target, "SHOW TABLE STATS split").find("$10\r\ntombstones\r\n:0\r\n") != std::string::npos);
    assert(Query(target, "SHOW TABLE STATS split").find("$6\r\nchunks\r\n:2\r\n") != std::string::npos);
    // The deleting transaction is found from the tombstone outside the area.
    assert(f.Run(f.Args("--table t --as lone --area 0 1 TO 0 1", target), &output) == 1);
    assert(Contains(output, "splits 1 commits") && Contains(output, "revisions " + std::to_string(f.deleting) + ")"));
    // An area holding every chunk of the transaction splits nothing.
    assert(f.Run(f.Args("--table t --as whole_row --area 0 0 TO 3 0", target), &output) == 0);
    assert(Contains(output, "3 chunks in the area") && !Contains(output, "split commits"));
    Reply(Query(target, "GET BLOCK 6 0 FROM whole_row"), "*1\r\n:6\r\n");
    // The tombstone at (4,4) stays with an area that holds it.
    assert(f.Run(f.Args("--table t --as corner --area 4 4 TO 5 5", target), &output) == 0);
    assert(Query(target, "SHOW TABLE STATS corner").find("$10\r\ntombstones\r\n:1\r\n") != std::string::npos);
    Reply(Query(target, "GET BLOCK 10 10 FROM corner"), "*1\r\n:3\r\n");
    std::ostringstream findings;
    assert(VerifyDataDirectory(target, findings).errors == 0U);
    assert(f.Run(f.Args("--table t --as cube --area 0 0 0 TO 1 1 1", target), &output) == 1 && Contains(output, "dimensions"));
}

void AreaResumeAtBackupCut(const Fixture& f) {
    const auto backup = ReadBackupRecord(f.backup);
    const auto cut = std::find_if(backup.tables.begin(), backup.tables.end(), [](const auto& table) { return table.name == "t"; });
    assert(cut != backup.tables.end());
    const auto check = [&](const std::filesystem::path& target, std::string_view bounds, bool discarded) {
        std::string output;
        assert(f.Run(f.Args("--table t --area " + std::string(bounds), target), &output) == 0);
        CatalogConfig config;
        config.data_dir = target;
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        Reply(engine.Execute(session, "GET BLOCK 0 0 FROM t\r\n"), "*1\r\n:1\r\n");
        Reply(engine.Execute(session, "GET BLOCK 10 10 FROM t\r\n"), discarded ? "_\r\n" : "*1\r\n:3\r\n");
        const auto epoch = catalog->Require("t")->store_id();
        assert(epoch != cut->epoch);
        const auto after = " AFTER " + StoreIdHex(cut->epoch) + " " + std::to_string(cut->revision) + "\r\n";
        const auto lineage = "$32\r\n" + StoreIdHex(cut->epoch) + "\r\n:" + std::to_string(cut->revision) + "\r\n";
        const auto reply = engine.Execute(session, "WATCH t" + after);
        assert(reply.starts_with('%') && session.watch);
        const auto push = session.watch->Next(std::chrono::milliseconds{0});
        if (discarded) {
            assert(push && push->kind == FeedEntry::Kind::kResync && push->position.epoch == epoch);
            assert(push->protocol_frame->ends_with(lineage));

            SessionState slot;
            assert(engine.Execute(slot, "HELLO 3\r\n").starts_with('%'));
            Reply(engine.Execute(slot, "CREATE SLOT 'resume' ON t\r\n"), "+OK\r\n");
            assert(engine.Execute(slot, "WATCH t SLOT 'resume'" + after).starts_with('%') && slot.slot_watch);
            slot.slot_watch->Activate();
            slot.slot_watch->WorkStep();
            const auto slot_resync = slot.slot_watch->Take(SIZE_MAX);
            assert(slot_resync && slot_resync->bytes->starts_with(">5\r\n$6\r\nresync\r\n") && slot_resync->bytes->ends_with(lineage));
        } else {
            assert(!push && session.watch->position() == (FeedPosition{epoch, cut->revision}));
        }
    };
    // Neither area splits a commit. Only the first drops a populated chunk.
    check(f.root / "resume-cropped", "0 0 TO 3 0", true);
    check(f.root / "resume-complete", "0 0 TO 7 7", false);
}

void MarksExistingCatalogAtPublication(const Fixture& f) {
    const auto target = f.root / "catalog-revision";
    std::string output;
    assert(f.Run(f.Args("--table t", target), &output) == 0);
    CatalogClock clock(target, CatalogClock::Mode::kDurable);
    const auto revision = clock.Snapshot();
    const auto before = ReadCatalogRevision(target);
    assert(before && before->revision == revision && !before->in_progress);
    assert(f.Run(f.Args("--table missing", target), &output) == 1);
    assert(ReadCatalogRevision(target) == before);
    assert(f.Run(f.Args("--table t --as copied", target), &output) == 0);
    const auto after = ReadCatalogRevision(target);
    assert(after && after->epoch == before->epoch && after->revision == revision && after->in_progress);
    CatalogClock restarted(target, CatalogClock::Mode::kDurable);
    assert(restarted.revision() == revision + 1U);
}

void Usage(const Fixture& f) {
    std::string output;
    const auto target = f.root / "usage";
    assert(f.Run(f.Args("--table t --area 0 0 1 1", target), &output) == 2 && Contains(output, "TO"));
    assert(f.Run(f.Args("--table t --area 1 0 TO 0 0", target), &output) == 2 && Contains(output, "reversed"));
    assert(f.Run(f.Args("--as u", target), &output) == 2 && Contains(output, "need --table"));
    assert(f.Run(f.Args("--allow-split", target), &output) == 2);
    assert(f.Run("--table t", &output) == 2 && Contains(output, "Usage"));
    assert(f.Run(f.Args("--table t", f.backup / "tables"), &output) == 1 && Contains(output, "contain each other"));
    assert(!std::filesystem::exists(target));
}

void CompetingDestination(const Fixture& f) {
    for (const bool empty : {false, true}) {
        const auto target = f.root / (empty ? "competing-empty" : "competing-absent");
        if (empty) assert(std::filesystem::create_directory(target));
        std::unique_ptr<TableCatalog> competing;
        TableRestoreRequest request{.backup = f.backup, .table = "t", .name = "restored"};
        request.progress = [&](std::uint64_t, std::uint64_t, std::uint64_t, std::uint64_t) {
            if (competing) return;
            CatalogConfig config;
            config.data_dir = target;
            competing = std::make_unique<TableCatalog>(config);
            GeometryConfig geometry;
            geometry.chunk_width_blocks = 2U;
            geometry.chunk_height_blocks = 2U;
            geometry.block_bits = 8U;
            auto table = competing->Create("existing", geometry, competing->default_options());
            table->Acquire()->store().SetBlockBits(0, 0, "00000111");
            table->Acquire()->store().WalBarrier();
        };
        bool refused = false;
        try {
            (void)RestoreTableOffline(target, request);
        } catch (const std::system_error&) {
            refused = true;
        }
        assert(refused && competing);
        competing.reset();
        CatalogConfig config;
        config.data_dir = target;
        TableCatalog catalog(config);
        assert(catalog.TableCount() == 1U && !catalog.Find("restored"));
        assert(catalog.Require("existing")->Acquire()->store().GetBlockBits(0, 0) == "00000111");
    }
    for (const auto& entry : std::filesystem::directory_iterator(f.root))
        assert(!entry.path().filename().string().starts_with(".chunkdb.restore-table."));
}

// An interruption before publication leaves the destination as it was. For
// an existing catalog a crash after the rename leaves the complete table.
void Crash(const Fixture& f) {
    std::string output;
    constexpr auto area = "--table t --area 0 0 TO 3 0";
    for (const bool empty : {false, true}) {
        const auto target = f.root / (empty ? "crash-empty" : "crash-absent");
        if (empty) assert(std::filesystem::create_directory(target));
        {
            txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_TABLE_AFTER_AREA_ONCE", "1");
            assert(f.Run(f.Args(area, target), &output) == 86);
        }
        if (empty) assert(std::filesystem::is_empty(target));
        else assert(!std::filesystem::exists(target));
        assert(f.Run(f.Args(area, target), &output) == 0);
        Reply(Query(target, "GET BLOCK 0 0 FROM t"), "*1\r\n:1\r\n");
    }
    const auto existing = f.root / "crash-absent";
    {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_RESTORE_TABLE_AFTER_PUBLISH_ONCE", "1");
        assert(f.Run(f.Args(std::string(area) + " --as published", existing), &output) == 86);
    }
    Reply(Query(existing, "GET BLOCK 0 0 FROM published"), "*1\r\n:1\r\n");
}

// A backup cut holds whole cross-table transactions: the whole backup restores
// both tables, and one table alone splits those its WAL still names.
void CrossTableTransactions(const Fixture& f) {
    const auto source = f.root / "group-source", backup = f.backups / "group";
    CatalogConfig config;
    config.data_dir = source;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false, .backup_dir = f.backups, .txn_max_duration = txn_test::kTxnDuration}, catalog);
    SessionState session;
    const auto run = [&](std::string_view statement) { return engine.Execute(session, std::string(statement) + "\r\n"); };
    assert(run("HELLO 3").starts_with("%"));
    for (const auto* name : {"a", "b", "c"})
        Reply(run("CREATE TABLE " + std::string(name) + " (n u8) CHUNK 2 x 2"), "+OK\r\n");
    const auto commit = [&](const std::string& other, int value) {
        Reply(run("BEGIN"), "+OK\r\n");
        Reply(run("SET BLOCK 0 0 IN a n = " + std::to_string(value)), "_\r\n");
        Reply(run("SET BLOCK 0 0 IN " + other + " n = " + std::to_string(value)), "_\r\n");
        const auto reply = run("COMMIT");
        Check(reply.starts_with("%2\r\n"), "commit tables a and " + other, reply);
    };
    commit("c", 1);
    commit("b", 2);
    Check(run("SET BLOCK 2 0 IN a n = 9").starts_with(":"), "write one table");
    // The other half of transaction 1 is in no backup of this directory.
    Reply(run("DROP TABLE c"), "+OK\r\n");
    auto reply = run("BACKUP TO 'group'");
    Check(reply.starts_with("%4\r\n"), "back up the source", reply);

    const auto args = [&](const std::string& options, const std::filesystem::path& target) {
        return options + " \"" + backup.string() + "\" \"" + target.string() + "\"";
    };
    std::string output;
    const auto whole = f.root / "group-whole", part = f.root / "group-part";
    Check(f.Run(args("", whole), &output) == 0, "restore the whole backup", output);
    Reply(Query(whole, "GET BLOCK 0 0 FROM a"), "*1\r\n:2\r\n");
    Reply(Query(whole, "GET BLOCK 0 0 FROM b"), "*1\r\n:2\r\n");
    std::ostringstream findings;
    Check(VerifyDataDirectory(whole, findings).errors == 0U, "verify the whole restore", findings.str());

    Check(f.Run(args("--table a", part), &output) == 1, "refuse to split a transaction", output);
    Check(!std::filesystem::exists(part), "a refused restore leaves no directory", output);
    Check(Contains(output, "splits 1 transactions") && Contains(output, "(txn 2)") && Contains(output, "--allow-split"),
        "name the split transaction", output);
    Check(f.Run(args("--table a --allow-split", part), &output) == 0, "restore one table with --allow-split", output);
    Check(Contains(output, "split transactions: 2\n"), "list the split transaction", output);
    Reply(Query(part, "GET BLOCK 0 0 FROM a"), "*1\r\n:2\r\n");
    Reply(Query(part, "GET BLOCK 2 0 FROM a"), "*1\r\n:9\r\n");
    Check(VerifyDataDirectory(part, findings).errors == 0U, "verify the split restore", findings.str());

    reply = run("RESTORE TABLE b FROM 'group' AS copy");
    Check(reply.starts_with("-ERR INVALID_ARGUMENT reason=split_transactions "), "RESTORE TABLE refuses a split", reply);
    reply = run("RESTORE TABLE b FROM 'group' AS copy ALLOW SPLIT");
    Check(reply.starts_with("%7\r\n") && reply.ends_with("$18\r\nsplit_transactions\r\n*1\r\n:2\r\n"),
        "RESTORE TABLE with ALLOW SPLIT", reply);
    Reply(run("GET BLOCK 0 0 FROM copy"), "*1\r\n:2\r\n");
    // The restored frames no longer name epochs of the backed-up directory.
    reply = run("BACKUP TO 'again'");
    Check(reply.starts_with("%4\r\n"), "back up the restored table", reply);
    reply = run("RESTORE TABLE copy FROM 'again' AS second");
    Check(reply.starts_with("%6\r\n"), "restore the restored table", reply);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: chunkdb_restore_table_area_test <chunkdb_restore>\n";
        return 2;
    }
    const Fixture f(std::filesystem::absolute(argv[1]).string());
    const auto run = [&](const char* name, void (*test)(const Fixture&)) {
        std::cerr << "test: " << name << std::endl;
        test(f);
    };
    run("whole table", WholeTable);
    run("areas", Areas);
    run("area resume at the backup cut", AreaResumeAtBackupCut);
    run("catalog revision at publication", MarksExistingCatalogAtPublication);
    run("usage", Usage);
    run("competing destination", CompetingDestination);
    run("crash", Crash);
    run("cross-table transactions", CrossTableTransactions);
    std::cout << "restore_table_area tests passed\n";
    return 0;
}
