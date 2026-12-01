#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <optional>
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
inline bool HasMagicAt(const Bytes& bytes, std::size_t at, std::string_view magic) {
    return at <= bytes.size() && bytes.size() - at >= magic.size() &&
        std::equal(magic.begin(), magic.end(), bytes.begin() + static_cast<std::ptrdiff_t>(at));
}
inline bool HasMagic(const Bytes& bytes, std::string_view magic) { return HasMagicAt(bytes, 0U, magic); }
inline std::uint64_t Le64(const Bytes& bytes, std::size_t offset) {
    return Le32(bytes, offset) | std::uint64_t(Le32(bytes, offset + 4U)) << 32U;
}
// The CRC stored at `at` over the bytes from `from` up to it.
inline void RepairCrcOver(Bytes& bytes, std::size_t from, std::size_t at) {
    if (from <= at && at <= bytes.size() && bytes.size() - at >= 4U) Put32(bytes, at, Crc32(bytes.data() + from, at - from));
}
// The features a WAL header states: a table admitting only these opens the file.
inline std::optional<FeatureFlags> WalHeaderFeatures(const Bytes& bytes) {
    if (bytes.size() < 28U) return std::nullopt;
    return FeatureFlags{.incompat = Le32(bytes, 16U), .ro_compat = Le32(bytes, 20U), .compat = Le32(bytes, 24U)};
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
// A shard log: its header, then whole records.
inline std::size_t IndexLogHeaderBytes(const Geometry& geometry) { return 28U + 8U * geometry.dims(); }
inline std::size_t IndexLogRecordBytes(const Geometry& geometry) { return 36U + 8U * geometry.dims(); }
// The committed extent a coordinate index input selects with the bits above
// its model bit: a count of whole records, then one byte more when odd.
inline std::uint64_t IndexLogCut(const Geometry& geometry, unsigned selector) {
    const unsigned cut = selector / kIndexModelCount;
    return IndexLogHeaderBytes(geometry) + (cut / 2U) * IndexLogRecordBytes(geometry) + cut % 2U;
}
}  // namespace chunkdb::fuzz
