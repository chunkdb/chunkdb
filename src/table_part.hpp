#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "range_map.hpp"

namespace chunkdb {

// What a table directory holds of a sharded table: the chunks of one range. The
// table manifest has it from the creation of the part, and it never changes
// (docs/storage-format/ranges.md).
struct TablePart {
    // Name of the map, and its axes.
    std::string map{};
    std::uint8_t dims = 2U;
    RangeId range = 0U;
    RangeBox box{};
    // Of the part that this one is a copy of, or zero.
    StoreId parent_epoch{};
    friend bool operator==(const TablePart&, const TablePart&) = default;
};

// Encoding throws std::invalid_argument for a value that a reader would refuse.
// Decoding throws std::runtime_error.
[[nodiscard]] std::vector<std::uint8_t> EncodeTablePart(const TablePart& part);
[[nodiscard]] TablePart DecodeTablePart(std::span<const std::uint8_t> bytes);

// The directory of a part: the name of its table, a dot and the range ID in 16
// lowercase digits. No table of a user can have such a name.
[[nodiscard]] std::string PartName(std::string_view table, RangeId range);
// The table and the range, or nothing for any other name.
[[nodiscard]] std::optional<std::pair<std::string, RangeId>> ParsePartName(std::string_view name);

}  // namespace chunkdb
