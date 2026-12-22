#pragma once

#include <cstddef>
#include <string_view>

#include "chunkdb/table_catalog.hpp"

namespace chunkdb {

// The feed user of expiry deletions; no user name starts with '@'.
inline constexpr std::string_view kExpiryWriteUser = "@expire";
// Populated chunks one expiry pass reads at most; a sweep of more chunks
// takes several pool turns.
inline constexpr std::size_t kExpiryPassChunks = 64U;

struct ExpiryTestAccess {
    // Queue a sweep without waiting for the pool, to control turn ordering.
    static void QueueSweep(Table& table, const std::shared_ptr<MaintenancePool>& pool);
    // Starts an expiry sweep of `table` on the pool the catalog's ticker
    // uses, and waits until its turns end.
    static void RunSweep(TableCatalog& catalog, std::string_view table);
    [[nodiscard]] static std::shared_ptr<MaintenancePool> SharedWorkers(TableCatalog& catalog);
};

}  // namespace chunkdb
