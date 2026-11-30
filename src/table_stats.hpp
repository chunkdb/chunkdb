#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>

#include "chunkdb/chunk_store.hpp"

namespace chunkdb {

struct TableFileUsage {
    std::uint64_t files = 0U;
    std::uint64_t bytes = 0U;
    std::uint64_t image_bytes = 0U;
    std::uint64_t wal_bytes = 0U;
    std::uint64_t archive_bytes = 0U;
    std::uint64_t index_bytes = 0U;
};

class TableFileEpochUnreadable : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

void AddFileUsage(std::uint64_t& total, std::uintmax_t size);

// Run after releasing the table lease. The progress callback, if supplied,
// replaces the statement's cancellation check.
void RequireTableFileEpoch(const std::filesystem::path& root, const std::string& table, const StoreId& epoch);
[[nodiscard]] TableFileUsage ReadTableFileUsage(const std::filesystem::path& root, const std::string& table,
    const Geometry& geometry, const StoreId& epoch, bool include_totals, const std::function<void()>& progress = {});

}  // namespace chunkdb
