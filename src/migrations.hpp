#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <stop_token>
#include <string>
#include <vector>

#include "chunkdb/table_catalog.hpp"
#include "migrations_records.hpp"
#include "store_manifest.hpp"
#include "users.hpp"

namespace chunkdb {

struct MigrationRequest {
    // kCreateIndex and kDropIndex only outside a migration.
    enum class Kind { kCreate, kAlter, kDrop, kGrant, kCreateSlot, kDropSlot, kCreateIndex, kDropIndex };
    MigrationRecord record;
    // False for a statement on a sharded table, which changes all of its parts as
    // one unit and leaves no record in the ledger.
    bool recorded = true;
    std::stop_token cancelled{};
    Kind kind = Kind::kCreate;
    std::string table;
    GeometryConfig geometry;
    TableOptions options;
    TableSchema schema;
    std::function<void(StoreManifest&)> alter;
    std::optional<std::pair<std::string, ColumnType>> narrowing;
    // ALTER COLUMN ... DROP NULL of this column, checked as a narrowing is.
    std::optional<std::string> drop_null{};
    // ALTER TABLE ... ADD CHECK: the check made from the current schema,
    // whose stored blocks are evaluated as a narrowing checks values.
    std::function<CheckConstraint(const TableSchema&)> add_check{};
    std::string user;
    std::optional<Right> right;
    std::uint8_t server_rights = 0U;
    bool revoke = false;
    std::string slot;
    FeedSlotFilters slot_filters{};
    std::optional<std::vector<std::string>> slot_columns{};
    std::optional<std::string> slot_owner{};
    // OWNER was written: IF NOT EXISTS then also requires that owner.
    bool slot_owner_given = false;
    bool if_not_exists = false;
    bool if_exists = false;
    // More than 1 only outside a migration.
    std::uint32_t slot_partitions = 1U;
    std::string index{};
    // Of a kCreateIndex.
    std::string index_column{};
    std::uint32_t index_prefix = 0U;
    std::function<TableDefinition()> definition;
    // Of a sharded table (TableCatalog::ChangeSharded). The map of a kCreate.
    std::optional<std::string> map{};
    // ID '...': the table that a kCreate makes or a kDrop removes.
    std::optional<StoreId> table_id{};
    // AT DEFINITION '...': the key of the definition that the step changes. Only the
    // first step on a table can have it.
    std::optional<StoreId> at_definition{};
    // SHA-256 of the statement or of all steps, by which a repeat is known.
    crypto::Sha256Digest statement{};
    std::function<bool(const TableSchema&)> columns_if_needed;
    bool chunk_column = false;
    // Throws when the caller may not learn whether a recorded name is skipped
    // or conflicts; runs before a recorded name is compared.
    std::function<void(const MigrationRecord&)> require_recorded_access;
    // The steps after this one in a migration of several steps, which apply
    // with it as one unit; `record`, `cancelled` and `require_recorded_access`
    // are this request's.
    std::vector<MigrationRequest> then{};
};

// Whether the ledger in `root` has the name of this migration with the same
// statement. Throws MigrationConflictError if it has the name for another one.
[[nodiscard]] bool HasAppliedMigration(const MigrationRequest& request, const std::filesystem::path& root);

// The parts of a step that a change of a sharded table shares with one of any other
// table. The slot filters of `step` for a table of `dims` with block columns `schema`:
[[nodiscard]] FeedSlotFilters MigrationSlotFilters(const MigrationRequest& step, std::uint8_t dims, const TableSchema& schema);
// The columns with the check of stored values that the step needs first, or nothing
// for a step without one.
[[nodiscard]] std::optional<TableSchema> WithStoredValueCheck(const MigrationRequest& step, const TableSchema& schema);
// `misfit` is the first stored value that fails the check of `step`.
[[noreturn]] void RefuseStoredValue(const MigrationRequest& step, const PendingNarrowing& check, const std::string& misfit);
// Checks the shape of the steps before the wait for any table.
void RequireMigrationUnit(const std::vector<const MigrationRequest*>& steps);

}  // namespace chunkdb
