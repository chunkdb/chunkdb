// A crash around a catalog statement (docs/design/CATALOG_REVISION.md): a
// start after a crash between the statement's mark and its revision takes a
// new revision, so a consumer at the old one rebuilds; a start after the
// revision was recorded keeps it, and a consumer there continues.
#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "migrations_test_utils.hpp"
#include "../src/catalog_feed.hpp"
#include "../src/catalog_revision.hpp"
#include "../src/checkpoint.hpp"
#include "../src/chunk_store_internal.hpp"
#include "../src/feed_slot_records.hpp"
#include "../src/store_manifest.hpp"
#include "../src/verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::migration_test;

constexpr const char* kStatement = "CREATE TABLE crash_t (n u8) CHUNK 4 x 4";
constexpr const char* kCrashAfterTablePublish = "CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE";

int RunChild(const std::string& executable, const std::vector<std::string>& arguments) {
    std::string command = "\"" + executable + "\"";
    for (const auto& argument : arguments) command += " \"" + argument + "\"";
#ifdef _WIN32
    command = "\"" + command + "\"";
    return std::system(command.c_str());
#else
    const auto result = std::system(command.c_str());
    return WIFEXITED(result) ? WEXITSTATUS(result) : -1;
#endif
}

int CrashChild(const std::filesystem::path& root, const std::string& point) {
    Engine e(root, true);
    txn_test::ScopedEnv armed(point.c_str(), "1");
    (void)e.Run(kStatement);
    return 3;  // Every named point must have ended the process.
}

struct Point {
    const char* name;
    // The statement's change is on disk after the crash.
    bool table;
    // Its revision was recorded before the crash.
    bool revision;
};
const Point kPoints[] = {
    {"CHUNKDB_FAILPOINT_CRASH_CATALOG_AFTER_MARK_ONCE", false, false},
    {kCrashAfterTablePublish, true, false},
    {"CHUNKDB_FAILPOINT_CRASH_CATALOG_AFTER_REVISION_ONCE", true, true},
};

void Case(const std::string& executable, const Point& point) {
    test::ScopedTempDir dir("chunkdb-catalog-crash");
    {
        Engine seed(dir.path(), true);
        Reply(seed.Run("CREATE TABLE seed (n u8) CHUNK 4 x 4"), "+OK\r\n");
    }
    const auto before = *ReadCatalogRevision(dir.path());
    assert(!before.in_progress);
    std::cout << point.name << '\n' << std::flush;
    assert(RunChild(executable, {"--crash", dir.path().string(), point.name}) == 86);
    const auto crashed = *ReadCatalogRevision(dir.path());
    assert(crashed.epoch == before.epoch && crashed.in_progress == !point.revision);
    assert(crashed.revision == before.revision + (point.revision ? 1U : 0U));

    Engine e(dir.path(), true);
    assert((e.catalog->Find("crash_t") != nullptr) == point.table);
    // A consumer at the last revision recorded before the crash.
    const auto position = StoreIdHex(before.epoch) + " " + std::to_string(crashed.revision);
    const auto reply = e.Run("WATCH CATALOG AFTER " + position);
    assert(reply.rfind("%2\r\n", 0) == 0);
    // The read recorded the revision it took. After a mark that was not
    // cleared, the start moved past it and the read took a new revision again.
    const auto started = *ReadCatalogRevision(dir.path());
    assert(started.epoch == before.epoch && !started.in_progress);
    assert(started.revision == before.revision + (point.revision ? 1U : 2U));
    const auto first = e.session.catalog_watch->Next();
    if (point.revision) {
        // Its revision names the catalog with the table: it continues.
        assert(!first);
    } else {
        // The catalog may differ from what that revision named: rebuild.
        assert(first && first->bytes->find("$6\r\nresync\r\n") != std::string::npos);
        const auto whole = e.session.catalog_watch->Next();
        assert(whole && (whole->bytes->find("$7\r\ncrash_t\r\n") != std::string::npos) == point.table);
    }
}

// A different user digest at startup leaves the old complete record on disk.
// The first statement must mark it before a crash can leave a changed catalog.
void CrashAfterAuthModeChange(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-catalog-crash-auth-change");
    {
        Engine seed(dir.path());
        Reply(seed.Run("CREATE TABLE seed (n u8) CHUNK 4 x 4"), "+OK\r\n");
        assert(seed.Run("WATCH CATALOG").starts_with("%2\r\n"));
        assert(seed.session.catalog_watch->Next());
    }
    const auto before = *ReadCatalogRevision(dir.path());
    assert(!before.in_progress);
    assert(RunChild(executable, {"--crash", dir.path().string(), kCrashAfterTablePublish}) == 86);
    const auto crashed = *ReadCatalogRevision(dir.path());
    assert(crashed.epoch == before.epoch && crashed.in_progress);

    Engine reopened(dir.path());
    assert(reopened.catalog->Find("crash_t"));
    const auto position = StoreIdHex(before.epoch) + " " + std::to_string(before.revision);
    assert(reopened.Run("WATCH CATALOG AFTER " + position).starts_with("%2\r\n"));
    const auto first = reopened.session.catalog_watch->Next();
    assert(first && first->bytes->find("$6\r\nresync\r\n") != std::string::npos);
    const auto whole = reopened.session.catalog_watch->Next();
    assert(whole && whole->bytes->find("$7\r\ncrash_t\r\n") != std::string::npos);
}

void GrantRecoveryInvalidatesDropRevision() {
    test::ScopedTempDir dir("chunkdb-catalog-grant-recovery");
#ifdef _WIN32
    const auto catalog_path = dir.path();
#else
    const auto data = dir.path() / "data";
    const auto catalog_path = dir.path() / "alias";
    std::filesystem::create_directory(data);
    std::filesystem::create_directory_symlink(data.filename(), catalog_path);
#endif
    // The catalog resolves the alias before passing the path to the observer.
    const auto root = std::filesystem::canonical(catalog_path);
    const auto original = root / "tables" / "doomed";
    {
        Engine seed(root, true);
        Reply(seed.Run("CREATE TABLE doomed (n u8) CHUNK 4 x 4"), "+OK\r\n");
        seed.users->Grant("admin", "doomed", Right::kWrite);
    }
    std::string position;
    {
        // Authentication is disabled, so the startup digest covers no users.
        // With no active watch, the failed DROP can leave a settled revision
        // on disk even though the table is fenced and the journal is pending.
        Engine e(catalog_path);
        {
            struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset_observer;
            SetDirectorySyncObserverForTests([&](const auto& path) {
                if (path == original.parent_path() && !std::filesystem::exists(original))
                    throw std::runtime_error("injected DROP interruption before syncing .chunkdb.dropped");
            });
            Error(e.Run("DROP TABLE doomed"), "INTERNAL");
        }
        assert(!e.catalog->Find("doomed") && e.catalog->Fence("doomed"));
        const auto revision = *ReadCatalogRevision(root);
        assert(!revision.in_progress);
        position = StoreIdHex(revision.epoch) + " " + std::to_string(revision.revision);
    }
    const auto journal = ReadMigrationJournal(root);
    assert(journal && journal->catalog_operation && journal->directory_action == MigrationDirectoryAction::kDrop);
    // Restore the source directory to model a restart that did not retain the move.
    std::filesystem::rename(root / ".chunkdb.dropped" / journal->operation_name, original);
    Engine reopened(root);
    assert(reopened.catalog->Find("doomed") && !ReadMigrationJournal(root));
    assert(reopened.Run("WATCH CATALOG AFTER " + position).starts_with("%2\r\n"));
    const auto first = reopened.session.catalog_watch->Next();
    assert(first && first->bytes->find("$6\r\nresync\r\n") != std::string::npos);
    const auto whole = reopened.session.catalog_watch->Next();
    assert(whole && whole->bytes->find("$6\r\ndoomed\r\n") != std::string::npos);
}

// chunkdb_verify reads the record, and reports a damaged one as a warning: the
// next writer start replaces it.
void VerifyRecord() {
    test::ScopedTempDir dir("chunkdb-catalog-verify");
    {
        Engine e(dir.path(), true);
        Reply(e.Run("CREATE TABLE seed (n u8) CHUNK 4 x 4"), "+OK\r\n");
    }
    std::ostringstream clean;
    const auto checked = VerifyDataDirectory(dir.path(), clean);
    const auto clean_text = clean.str();
    assert(checked.errors == 0U);
    // No finding names the record.
    assert(clean_text.find("chunkdb.catalog") == std::string::npos);
    {
        std::ofstream damage(dir.path() / std::string(kCatalogRevisionFileName), std::ios::binary | std::ios::app);
        damage << 'x';
    }
    std::ostringstream damaged;
    const auto found = VerifyDataDirectory(dir.path(), damaged);
    const auto damaged_text = damaged.str();
    assert(found.errors == 0U && found.warnings == checked.warnings + 1U);
    assert(damaged_text.find("catalog_revision_invalid") != std::string::npos);
    // The next catalog statement replaces it with a new epoch.
    Engine e(dir.path(), true);
    Reply(e.Run("CREATE TABLE later (n u8) CHUNK 4 x 4"), "+OK\r\n");
    assert(ReadCatalogRevision(dir.path()).has_value());
}

// A first authenticated attach takes one catalog revision to record the owner.
// A later attach to another partition of the same slot leaves the clock alone.
void SlotOwnerRevision() {
    test::ScopedTempDir dir("chunkdb-catalog-slot-owner");
    {
        // Without users a slot records no owner.
        Engine open(dir.path(), false);
        Reply(open.Run("CREATE TABLE realm (n u8) CHUNK 4 x 4"), "+OK\r\n");
        Reply(open.Run("CREATE SLOT 'a' ON realm PARTITIONS 2"), "+OK\r\n");
        Reply(open.Run("CREATE SLOT 'b' ON realm"), "+OK\r\n");
    }
    Engine e(dir.path(), true);
    const auto verifier = scram::FormatVerifier(scram::MakeVerifier("pw", crypto::RandomBytes(16), scram::kMinIterations));
    Reply(e.Run("CREATE USER reader VERIFIER '" + verifier + "'"), "+OK\r\n");
    Reply(e.Run("GRANT READ ON realm TO reader"), "+OK\r\n");
    // The setup statements have recorded the authenticated catalog before measuring WATCH.
    const auto revision = [&] {
        const auto record = ReadCatalogRevision(dir.path()).value();
        assert(!record.in_progress);
        return record.revision;
    };
    const auto epoch = e.catalog->Require("realm")->store_id();
    const auto slots_path = dir.path() / "tables" / "realm";
    const auto owner = [&](std::string_view name) {
        const auto records = ReadFeedSlotRecords(slots_path, epoch).value();
        const auto slot = std::find_if(records.slots.begin(), records.slots.end(),
            [&](const auto& entry) { return entry.name == name; });
        assert(slot != records.slots.end());
        return slot->owner;
    };
    const auto before = revision();
    assert(!owner("a") && !owner("b"));
    // ADMIN on * also binds an ownerless slot on first attach.
    assert(e.Run("WATCH realm SLOT 'b'").rfind("%2\r\n", 0) == 0);
    assert(e.session.slot_watch && owner("b") == "admin" && revision() == before + 1U);
    for (const auto partition : {0U, 1U}) {
        SessionState reader;
        assert(test::LoginOnEngine(*e.engine, reader, "reader", "pw").rfind("%", 0) == 0);
        assert(e.engine->Execute(reader, "WATCH realm SLOT 'a' PARTITION " + std::to_string(partition)).rfind("%2\r\n", 0) == 0);
        assert(reader.slot_watch && owner("a") == "reader" && revision() == before + 2U);
    }
}

// Users change at a start without a statement: a server started with users
// after one without them, or the reverse, takes a new revision, and the same
// users keep it.
void UsersAcrossStarts() {
    test::ScopedTempDir dir("chunkdb-catalog-users");
    const auto position = [&] {
        const auto record = *ReadCatalogRevision(dir.path());
        return StoreIdHex(record.epoch) + " " + std::to_string(record.revision);
    };
    const auto watch_after = [](Engine& e, const std::string& at) {
        assert(e.Run("WATCH CATALOG AFTER " + at).rfind("%2\r\n", 0) == 0);
        return e.session.catalog_watch->Next();
    };
    const auto resync = [](const std::optional<CatalogSubscription::Frame>& frame) {
        return frame && frame->bytes->find("$6\r\nresync\r\n") != std::string::npos;
    };
    std::string at;
    {
        Engine open(dir.path(), false);
        Reply(open.Run("CREATE TABLE realm (n u8) CHUNK 4 x 4"), "+OK\r\n");
        at = position();
    }
    {
        // With users the user records appear: a consumer at the old revision rebuilds.
        Engine users(dir.path(), true);
        assert(resync(watch_after(users, at)));
        at = position();
    }
    {
        // The same users: it continues.
        Engine users(dir.path(), true);
        assert(!watch_after(users, at));
    }
    {
        // Without users they disappear: it rebuilds again.
        Engine open(dir.path(), false);
        assert(resync(watch_after(open, at)));
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string(argv[1]) == "--crash") return CrashChild(argv[2], argv[3]);
    for (const auto& point : kPoints) Case(argv[0], point);
    CrashAfterAuthModeChange(argv[0]);
    VerifyRecord();
    SlotOwnerRevision();
    UsersAcrossStarts();
    GrantRecoveryInvalidatesDropRevision();
    std::cout << "catalog revision crash cases: " << std::size(kPoints) << '\n';
}
