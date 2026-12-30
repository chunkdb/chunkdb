#include "table_part.hpp"

#include <algorithm>
#include <bit>
#include <stdexcept>
#include <string>

#include "chunk_store_internal.hpp"
#include "chunkdb/table_catalog.hpp"
#include "range_records.hpp"

namespace chunkdb {
namespace {

constexpr std::string_view kDigits = "0123456789abcdef";
constexpr std::size_t kRangeDigits = 16U;

void Check(const TablePart& part) {
    if (!IsValidTableName(part.map)) throw std::invalid_argument("a part of a table has an invalid map name");
    if (part.dims != 2U && part.dims != 3U) throw std::invalid_argument("a part of a table has invalid dimensions");
    if (part.range == 0U) throw std::invalid_argument("a part of a table has no range ID");
    const auto& box = part.box;
    if (box.first.x > box.last.x || box.first.y > box.last.y || box.first.z > box.last.z)
        throw std::invalid_argument("a part of a table has an empty box");
    if (part.dims == 2U && (box.first.z != RangeBox{}.first.z || box.last.z != RangeBox{}.last.z))
        throw std::invalid_argument("a part of a table limits an axis that its map does not have");
}

std::size_t EncodedBytes(std::size_t map, std::uint8_t dims) { return 2U + map + 8U + dims * 16U + StoreId{}.size(); }

}  // namespace

std::vector<std::uint8_t> EncodeTablePart(const TablePart& part) {
    Check(part);
    std::vector<std::uint8_t> bytes;
    bytes.reserve(EncodedBytes(part.map.size(), part.dims));
    bytes.push_back(static_cast<std::uint8_t>(part.map.size()));
    bytes.insert(bytes.end(), part.map.begin(), part.map.end());
    bytes.push_back(part.dims);
    WriteLe64(bytes, part.range);
    for (const auto& corner : {part.box.first, part.box.last}) {
        WriteLe64(bytes, std::bit_cast<std::uint64_t>(corner.x));
        WriteLe64(bytes, std::bit_cast<std::uint64_t>(corner.y));
        if (part.dims == 3U) WriteLe64(bytes, std::bit_cast<std::uint64_t>(corner.z));
    }
    bytes.insert(bytes.end(), part.parent_epoch.begin(), part.parent_epoch.end());
    return bytes;
}

TablePart DecodeTablePart(std::span<const std::uint8_t> bytes) {
    const auto damaged = [] { return std::runtime_error("invalid part of a sharded table"); };
    if (bytes.size() < 2U) throw damaged();
    const std::size_t name = bytes[0];
    if (bytes.size() < name + 2U) throw damaged();
    TablePart part;
    const auto map = bytes.subspan(1U, name);
    part.map.assign(map.begin(), map.end());
    part.dims = bytes[name + 1U];
    if ((part.dims != 2U && part.dims != 3U) || bytes.size() != EncodedBytes(name, part.dims)) throw damaged();
    auto rest = bytes.subspan(name + 2U);
    const auto next = [&rest] {
        std::uint64_t value = 0U;
        for (std::size_t i = 0U; i < 8U; ++i) value |= static_cast<std::uint64_t>(rest[i]) << (8U * i);
        rest = rest.subspan(8U);
        return value;
    };
    part.range = next();
    for (auto* const corner : {&part.box.first, &part.box.last}) {
        corner->x = std::bit_cast<std::int64_t>(next());
        corner->y = std::bit_cast<std::int64_t>(next());
        if (part.dims == 3U) corner->z = std::bit_cast<std::int64_t>(next());
    }
    std::ranges::copy(rest, part.parent_epoch.begin());
    try {
        Check(part);
    } catch (const std::invalid_argument& error) {
        throw std::runtime_error(error.what());
    }
    return part;
}

std::string PartName(std::string_view table, RangeId range) {
    if (table.size() > kMaxShardedTableName || !IsValidTableName(table) || range == 0U)
        throw std::invalid_argument("invalid table name or range ID of a part");
    std::string name(table);
    name.push_back('.');
    for (std::size_t i = 0U; i < kRangeDigits; ++i)
        name.push_back(kDigits[static_cast<std::size_t>((range >> (60U - 4U * i)) & 15U)]);
    return name;
}

std::optional<std::pair<std::string, RangeId>> ParsePartName(std::string_view name) {
    const auto dot = name.find('.');
    if (dot == std::string_view::npos || name.size() - dot != kRangeDigits + 1U) return std::nullopt;
    const auto table = name.substr(0U, dot);
    if (table.size() > kMaxShardedTableName || !IsValidTableName(table)) return std::nullopt;
    RangeId range = 0U;
    for (const char digit : name.substr(dot + 1U)) {
        const auto value = kDigits.find(digit);
        if (value == std::string_view::npos) return std::nullopt;
        range = (range << 4U) | value;
    }
    if (range == 0U) return std::nullopt;
    return std::pair(std::string(table), range);
}

bool IsTableDirectoryName(std::string_view name) { return IsValidTableName(name) || ParsePartName(name).has_value(); }

}  // namespace chunkdb
