#pragma once

#include <filesystem>
#include <optional>

#include "chunkdb/change_feed.hpp"

namespace chunkdb {

class Table;

inline constexpr char kAppliedCatalogFileName[] = "chunkdb.follow";

// Missing is an uninitialized receiver. A damaged record is an error.
[[nodiscard]] std::optional<FeedPosition> ReadAppliedCatalog(const std::filesystem::path& data_dir);

// Check a catalog replay operation's target under the same DDL admission
// that protects the subsequent mutation.
void RequireCatalogFollower(const Table& table, const StoreId& epoch);

}  // namespace chunkdb
