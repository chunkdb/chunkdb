#include "migrations_records.hpp"

#include <cstdlib>
#include <stdexcept>

#include "catalog_revision.hpp"
#include "checkpoint.hpp"
#include "durability_io.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {


void ApplyFile(const std::filesystem::path& root, const MigrationFileChange& file, std::size_t index) {
    const auto prefix = "CHUNKDB_FAILPOINT_CRASH_MIGRATION_FILE_" + std::to_string(index);
    CrashAtFailpoint((prefix + "_BEFORE_PUBLISH_ONCE").c_str());
    // Each replacement is atomic and synced, after validation of every participant.
    const auto sync_failure = "CHUNKDB_FAILPOINT_MIGRATION_FILE_" + std::to_string(index) + "_SYNC_FAIL_ONCE";
    // A migration that changes grants republishes chunkdb.users, which keeps
    // the owner-only mode WriteUsersFile gives it.
    AtomicWrite(
        root / file.path, file.after, true, true, nullptr, sync_failure.c_str(), false);
    CrashAtFailpoint((prefix + "_AFTER_PUBLISH_ONCE").c_str());
}

}  // namespace

void DiscardMigrationJournal(const std::filesystem::path& root) {
    std::error_code ec;
    std::filesystem::remove(root / kMigrationPendingFileName, ec);
    if (ec) throw std::runtime_error("cannot remove " + (root / kMigrationPendingFileName).string() + ": " + ec.message());
    SyncDirectoryPath(root);
}

namespace {

void ApplyValidatedJournal(const std::filesystem::path& root, const MigrationJournal& journal) {
    if (journal.catalog_operation) {
        // The directory move decided the operation; only the users file is left.
        if (!CatalogOperationMoved(root, journal)) throw std::logic_error("catalog operation completed before its move");
        for (std::size_t i = 0; i < journal.files.size(); ++i) ApplyFile(root, journal.files[i], i);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_PENDING_REMOVE_ONCE");
        if (!std::filesystem::remove(root / kMigrationPendingFileName))
            throw std::runtime_error("catalog operation journal disappeared before completion");
        SyncDirectoryPath(root);
        return;
    }
    std::size_t first = 0;
    // DROP's version floor must be durable before removing the live name.
    if (journal.files.front().path == kDataDirManifestFileName) {
        ApplyFile(root, journal.files.front(), 0U);
        first = 1;
    }
    if (journal.directory_action != MigrationDirectoryAction::kNone) {
        const auto live = root / "tables" / journal.table;
        const auto operation_parent = root / (journal.directory_action == MigrationDirectoryAction::kCreate ?
                                               ".chunkdb.staging" : ".chunkdb.dropped");
        const auto operation = operation_parent / journal.operation_name;
        const bool create = journal.directory_action == MigrationDirectoryAction::kCreate;
        const auto& source = create ? operation : live;
        const auto& target = create ? live : operation;
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_DIRECTORY_BEFORE_PUBLISH_ONCE");
        if (std::filesystem::exists(source)) {
            const auto error = MoveDirectoryNoReplace(source, target);
            if (error) throw std::runtime_error("cannot publish migration directory: " + error.message());
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_DIRECTORY_AFTER_PUBLISH_ONCE");
        SyncDirectoryPath(root / "tables");
        SyncDirectoryPath(operation_parent);
    }
    // Version 3 already published the ledger as the decision. Redo only
    // member metadata, even on a second crash during recovery.
    const auto end = journal.files.size() - (journal.cross_table() ? 1U : 0U);
    for (std::size_t i = first; i < end; ++i) ApplyFile(root, journal.files[i], i);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_PENDING_REMOVE_ONCE");
    if (!std::filesystem::remove(root / kMigrationPendingFileName))
        throw std::runtime_error("migration decision disappeared before completion");
    SyncDirectoryPath(root);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_AFTER_PENDING_REMOVE_ONCE");
}

}  // namespace

void CompleteMigrationJournal(const std::filesystem::path& root, const MigrationJournal& journal) {
    if (ValidateMigrationJournal(root, journal) == MigrationJournalState::kPrepared)
        throw std::logic_error("cannot complete a migration without its ledger decision");
    ApplyValidatedJournal(root, journal);
}

// The commit boundary for a prepared unit. The current backend publishes
// exact per-table metadata images, all governed by the same decision.
void CommitMigrationUnit(const std::filesystem::path& root, const MigrationJournal& journal,
                         bool& recovery_required, const std::function<void()>& after_decision) {
    const auto state = ValidateMigrationJournal(root, journal);
    if (journal.cross_table()) {
        if (state != MigrationJournalState::kPrepared) throw std::logic_error("migration ledger already advanced");
        bool ledger_published = false;
        try {
            WriteMigrationJournal(root, journal, &recovery_required);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_DECISION_ONCE");
            AtomicWrite(root / kMigrationsFileName, journal.files.back().after, true, true, &ledger_published,
                "CHUNKDB_FAILPOINT_MIGRATION_DECISION_SYNC_FAIL_ONCE", false, EnterStatementDecision,
                "CHUNKDB_FAILPOINT_CRASH_MIGRATION_LEDGER_AFTER_RENAME_ONCE");
        } catch (const std::exception&) {
            if (recovery_required && !ledger_published) {
                // A failed discard must leave the catalog fenced and its
                // staging intact until the writer resolves the preparation.
                DiscardMigrationJournal(root);
                recovery_required = false;
            }
            throw;
        }
    } else {
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_DECISION_ONCE");
        WriteMigrationJournal(root, journal, &recovery_required);
    }
    after_decision();
    CompleteMigrationJournal(root, journal);
}

std::size_t RecoverMigrations(const std::filesystem::path& root, AccessMode access_mode) {
    const auto observed = ReadMigrationRecords(root).size();
    if (const auto journal = ReadMigrationJournal(root)) {
        const auto state = ValidateMigrationJournal(root, *journal);
        if (access_mode == AccessMode::kReadOnly)
            throw std::runtime_error(
                std::string("the data directory needs recovery: a ") +
                (journal->catalog_operation ? "DROP TABLE or RENAME TO" :
                    state == MigrationJournalState::kPrepared ? "prepared migration" : "decided migration") +
                " has not finished; a running writer may "
                "be finishing it, so try again, and with no writer running open it read-write once to recover it");
        if (journal->catalog_operation) {
            // A failed DROP or RENAME could publish a catalog revision before
            // recovery decides which name and grants survive. Invalidate that
            // revision before resolving or removing the journal.
            MarkCatalogRevision(root);
        } else {
            // A restart can see the journal rename, or the ledger rename that
            // decides a unit of several tables, before its directory sync.
            // Persist them before any participant can become durable.
            SyncFilePath(root / kMigrationPendingFileName);
            SyncDirectoryPath(root);
        }
        // A catalog operation whose directory move did not happen changed
        // nothing: its table keeps its name and grants.
        if (state == MigrationJournalState::kPrepared ||
            (journal->catalog_operation && !CatalogOperationMoved(root, *journal))) {
            DiscardMigrationJournal(root);
        } else {
            if (journal->catalog_operation) {
                // A process restart can see a move that was never synced.
                // Make it durable before writing the grants or removing the journal.
                SyncDirectoryPath(root / "tables");
                if (journal->directory_action == MigrationDirectoryAction::kDrop)
                    SyncDirectoryPath(root / ".chunkdb.dropped");
            }
            ApplyValidatedJournal(root, *journal);
        }
    }
    if (access_mode == AccessMode::kReadWrite) {
        CleanupAtomicTmpArtifacts(root / kMigrationPendingFileName);
        CleanupAtomicTmpArtifacts(root / kMigrationsFileName);
    }
    return observed;
}

}  // namespace chunkdb
