#pragma once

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
    // kDropIndex only outside a migration.
    enum class Kind { kCreate, kAlter, kDrop, kGrant, kCreateSlot, kDropSlot, kDropIndex };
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
    std::function<TableDefinition()> definition;
    // kCreate of a sharded table.
    std::optional<std::string> map{};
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

}  // namespace chunkdb
