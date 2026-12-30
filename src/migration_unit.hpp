#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <vector>

#include "chunk_store_internal.hpp"
#include "chunkdb/statement_mutex.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_owner_bootstrap.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "store_manifest.hpp"
#include "user_registry.hpp"

namespace chunkdb {

// One table that the steps of a migration name.
struct TableCatalog::MigrationMember {
    // Null for the table that the migration creates.
    std::shared_ptr<Table> table;
    std::unique_lock<StatementMutex> ddl;
    std::shared_ptr<ChunkStore> store;
    std::shared_ptr<ChunkStore::UnsyncedArtifacts> unsynced;
    TableOptions previous;
    TableOptions next_options;
    StoreManifest manifest;
    std::optional<FeedSlotRecords> slots;
    std::vector<std::string> dropped_slots;
    // The slots before the first step, and those that a step created.
    std::set<std::string> earlier_slots;
    std::set<std::string> created_slots;
    std::uint64_t completed = 0U;
    // The last revision that the entry of a replication group gives the table, or 0.
    std::uint64_t revision = 0U;
    bool requires_local_ddl = false;
    bool admitted = false;
    bool maintenance_stopped = false;
    bool manifest_changed = false;
    bool slots_changed = false;
    bool baseline_prepared = false;
};

// A migration whose tables are closed to statements and whose images are complete.
// In a replication group the entry of the log has the changes, and of the images
// only the ledger and a new table are used.
struct TableCatalog::PreparedUnit {
    // The registry lock is held until the files are in place.
    struct UserChange {
        UserRegistry& registry;
        UserRegistry::Wakes& wakes;
        std::unique_lock<StatementMutex>& lock;
        UserPublication publication;
    };
    // The caller keeps the members: after a failure it resumes or retires them.
    std::map<std::string, MigrationMember>& members;
    MigrationImages images;
    // Of the table that the unit creates, if it creates one. It pins the staged
    // directory, so a refused unit ends before its staging is removed.
    std::shared_ptr<const CommitOwnerContext> creation_admission;
    std::optional<UserChange> user_change;
    // The builds of a new index of a sharded table, whose parts are among the members.
    // The caller keeps them.
    std::span<const PreparedIndex> builds{};
};

}  // namespace chunkdb
