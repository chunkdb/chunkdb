#pragma once

#include <cstdint>
#include <filesystem>
#include <string>

#include "chunkdb/geometry.hpp"

namespace chunkdb {

struct TableFileUsage {
    std::uint64_t files = 0U;
    std::uint64_t bytes = 0U;
    std::uint64_t image_bytes = 0U;
    std::uint64_t wal_bytes = 0U;
    std::uint64_t index_bytes = 0U;
};

// Run after releasing the table lease. Only SHOW TABLE STATS needs the totals
// for files outside the engine's chunk and index directories.
[[nodiscard]] TableFileUsage ReadTableFileUsage(
    const std::filesystem::path& root, const std::string& table, const Geometry& geometry, bool include_totals);
[[nodiscard]] std::uint64_t ReadArchivedWalBytes(const std::filesystem::path& directory, std::uint8_t dims);

}  // namespace chunkdb
