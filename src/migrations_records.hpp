#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "feed_slot_records.hpp"
#include "store_manifest.hpp"
#include "users.hpp"

namespace chunkdb {

inline constexpr std::string_view kMigrationsFileName = "chunkdb.migrations";
inline constexpr std::string_view kMigrationPendingFileName = "chunkdb.migration.pending";
inline constexpr std::size_t kMaxMigrationRecordsBytes = 16U * 1024U * 1024U;
[[nodiscard]] std::size_t MigrationParticipantLimit(std::string_view path) noexcept;

struct MigrationRecord {
    std::string name;
    std::uint64_t applied_ms = 0;
    std::string user;
    std::string statement;
    friend bool operator==(const MigrationRecord&, const MigrationRecord&) = default;
};
// Throws std::runtime_error or std::invalid_argument for a record that no ledger
// takes.
void CheckMigrationRecord(const MigrationRecord& record);

struct MigrationFileChange {
    std::string path;
    std::optional<std::vector<std::uint8_t>> before;
    std::vector<std::uint8_t> after;
};

// kRename moves `tables/<table>` to `tables/<operation_name>`; only a catalog
// operation uses it.
enum class MigrationDirectoryAction : std::uint8_t { kNone, kCreate, kDrop, kRename };

struct MigrationJournal {
    StoreId data_dir_id{};
    // A DROP TABLE or ALTER TABLE ... RENAME TO outside MIGRATE (format
    // version 2): no record and no ledger; its directory move is its commit
    // point, and recovery completes it only once the move happened.
    bool catalog_operation = false;
    MigrationRecord record;
    std::vector<MigrationFileChange> files;
    MigrationDirectoryAction directory_action = MigrationDirectoryAction::kNone;
    std::string table;
    StoreId table_id{};
    std::string operation_name;
    // Version 3 binds every other table, including conditional no-ops.
    // Only the first table can be a staged CREATE.
    std::map<std::string, StoreId, std::less<>> additional_tables;

    [[nodiscard]] bool cross_table() const noexcept { return !additional_tables.empty(); }
};

// What a migration of several steps leaves in the data directory, apart from
// what makes its decision durable. An unset part does not change.
struct MigrationImages {
    struct Table {
        StoreId epoch{};
        std::optional<StoreManifest> manifest;
        // Needs the manifest, which binds the slots to their table.
        std::optional<FeedSlotRecords> slots;
        // The empty chunk index of a table that the migration creates.
        std::optional<std::vector<std::uint8_t>> created_index;
    };
    // Every record of the ledger afterwards; this migration is the last one.
    std::vector<MigrationRecord> ledger;
    // The table of the first step that is not a grant; empty for grants alone.
    std::string first_table;
    // Every table the steps name, also one that they leave as it was.
    std::map<std::string, Table, std::less<>> tables;
    // `.chunkdb.staging/<staged>` becomes first_table; empty without a CREATE.
    std::string staged;
    std::optional<Users> users;
};

void RequireValidMigrationName(std::string_view name);
[[nodiscard]] std::vector<std::uint8_t> EncodeMigrationRecords(
    const StoreId& data_dir_id, const std::vector<MigrationRecord>& records);
[[nodiscard]] std::vector<MigrationRecord> DecodeMigrationRecords(
    const std::vector<std::uint8_t>& bytes, const StoreId& data_dir_id);
// Missing ledger is an empty list; malformed or foreign state is an error.
[[nodiscard]] std::vector<MigrationRecord> ReadMigrationRecords(const std::filesystem::path& root);
// Whether the ledger already has `record`, which a replication group gave its place
// after `count` others. A restart can find it there. Throws if the ledger is not
// that of the group.
[[nodiscard]] bool HasReplicatedMigration(
    const std::vector<MigrationRecord>& ledger, std::size_t count, const MigrationRecord& record);
// Appends that record durably, or confirms that it is durable.
void RecordReplicatedMigration(const std::filesystem::path& root, std::size_t count, const MigrationRecord& record);
// The journal that publishes `images` over the files `root` holds now. The
// caller keeps those files unchanged until it has committed the journal.
[[nodiscard]] MigrationJournal MakeMigrationJournal(
    const std::filesystem::path& root, const StoreId& data_dir_id, const MigrationImages& images);
[[nodiscard]] std::vector<std::uint8_t> EncodeMigrationJournal(const MigrationJournal& journal);
[[nodiscard]] MigrationJournal DecodeMigrationJournal(const std::vector<std::uint8_t>& bytes);
[[nodiscard]] std::optional<MigrationJournal> ReadMigrationJournal(const std::filesystem::path& root);
void WriteMigrationJournal(const std::filesystem::path& root, const MigrationJournal& journal, bool* published = nullptr);
// Checks all participants and identities before any recovery mutation.
// Only a version-3 preparation can be waiting for its ledger decision.
enum class MigrationJournalState { kPrepared, kDecided, kCatalogOperation };
MigrationJournalState ValidateMigrationJournal(const std::filesystem::path& root, const MigrationJournal& journal);
// The caller holds every existing member exclusively until publication
// completes and fences on failure if the pending record may have survived.
void CommitMigrationUnit(const std::filesystem::path& root, const MigrationJournal& journal,
                         bool& recovery_required, const std::function<void()>& after_decision);
void CompleteMigrationJournal(const std::filesystem::path& root, const MigrationJournal& journal);
// For a catalog operation: whether its directory move happened, that is,
// whether `tables/<table>` is gone.
[[nodiscard]] bool CatalogOperationMoved(const std::filesystem::path& root, const MigrationJournal& journal);
// Removes an undecided journal while holding exclusive writer admission.
void DiscardMigrationJournal(const std::filesystem::path& root);
// A read-only open uses the observed ledger count to recheck the inventory.
std::size_t RecoverMigrations(const std::filesystem::path& root, AccessMode access_mode);

}  // namespace chunkdb
