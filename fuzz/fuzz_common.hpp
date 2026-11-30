#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "chunkdb/crc32.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/geometry.hpp"

namespace chunkdb::fuzz {
using Bytes = std::vector<std::uint8_t>;
inline constexpr StoreId kId{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
inline constexpr ChunkCoord kCoord{-3, 7};
inline constexpr std::size_t kMaxInput = 1024U * 1024U;

inline TableSchema TypedSchema() {
    TableSchema schema;
    schema.version = 1; schema.next_column_id = 4;
    schema.columns = {
        Column{.id = 1, .name = "n", .type = {ColumnKind::kUnsigned, 1}, .nullable = true, .default_value = {}},
        Column{.id = 2, .name = "label", .type = {ColumnKind::kText, 64}, .nullable = true, .default_value = {}},
        Column{.id = 3, .name = "data", .type = {ColumnKind::kBytes, 64}, .default_value = {}},
    };
    return schema;
}
inline constexpr unsigned kModelCount = 3;
inline const Geometry& Model(unsigned index) {
    // Padded fixed bits, a byte-aligned layout, and nullable variable columns.
    static const std::array<Geometry, kModelCount> models{
        Geometry({2, 2, 3, 3, 5}), Geometry({2, 2, 4, 4, 8}),
        Geometry({2, 2, 3, 3, 1}, TypedSchema())};
    return models[index % models.size()];
}
// Only documented malformed-input exceptions are expected. Allocation,
// out-of-range, assertion and sanitizer failures remain visible to libFuzzer.
template <typename Function> void Rejectable(Function&& function) {
    try { function(); }
    catch (const std::invalid_argument&) {}
    catch (const std::runtime_error&) {}
}
inline std::string_view Text(const std::uint8_t* data, std::size_t size) {
    return {reinterpret_cast<const char*>(data), size};
}
inline std::uint32_t Le32(const Bytes& bytes, std::size_t offset) {
    std::uint32_t value = 0;
    for (unsigned i = 0; i < 4; ++i) value |= std::uint32_t(bytes[offset + i]) << (8U * i);
    return value;
}
inline void Put32(Bytes& bytes, std::size_t offset, std::uint32_t value) {
    for (unsigned i = 0; i < 4; ++i) bytes[offset + i] = static_cast<std::uint8_t>(value >> (8U * i));
}
inline void RepairTrailingCrc(Bytes& bytes) {
    if (bytes.size() >= 4) Put32(bytes, bytes.size() - 4, Crc32(bytes.data(), bytes.size() - 4));
}
// A second identity, for formats that bind two.
inline constexpr StoreId kOtherId{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1};
// Some decoders refuse a declared size with std::length_error.
template <typename Function> void RejectableSized(Function&& function) {
    try { Rejectable(function); }
    catch (const std::length_error&) {}
}
inline void Put64(Bytes& bytes, std::size_t offset, std::uint64_t value) {
    for (unsigned i = 0; i < 8; ++i) bytes[offset + i] = static_cast<std::uint8_t>(value >> (8U * i));
}
// The CRC stored at `at` over the bytes before it.
inline void RepairCrcAt(Bytes& bytes, std::size_t at) {
    if (at <= bytes.size() && bytes.size() - at >= 4U) Put32(bytes, at, Crc32(bytes.data(), at));
}
inline bool HasMagic(const Bytes& bytes, std::string_view magic) {
    return bytes.size() >= magic.size() && std::equal(magic.begin(), magic.end(), bytes.begin());
}
// Coordinate index shapes: two and three axes.
inline constexpr unsigned kIndexModelCount = 2;
inline const Geometry& IndexModel(unsigned index) {
    static const std::array<Geometry, kIndexModelCount> models{
        Geometry({2, 2, 4, 4, 8}), Geometry({2, 2, 4, 4, 8, 3, 2, 2})};
    return models[index % models.size()];
}
inline ChunkCoord IndexCoord(unsigned index) {
    return index % kIndexModelCount == 0U ? ChunkCoord{-3, 7} : ChunkCoord{-3, 7, 5};
}
}  // namespace chunkdb::fuzz
