#pragma once

#include <cstddef>
#include <array>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <utility>

#include "chunkdb/chunk_layout.hpp"
#include "chunkdb/chunk_columns.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/types.hpp"

namespace chunkdb {

class BlockChecks;

struct GeometryConfig {
    std::uint32_t large_chunk_width_chunks = 8;
    std::uint32_t large_chunk_height_chunks = 8;
    std::uint32_t chunk_width_blocks = 16;
    std::uint32_t chunk_height_blocks = 16;
    // The fixed-width bits of a block: FixedBitsPerBlock of the table's
    // schema.
    std::uint32_t block_bits = 16;
    std::uint8_t dims = 2;
    std::uint32_t chunk_depth_blocks = 1;
    std::uint32_t large_chunk_depth_chunks = 1;
};

class Geometry {
  public:
    // A table with one column bits(config.block_bits).
    explicit Geometry(GeometryConfig config);
    // Throws std::invalid_argument unless config.block_bits is
    // FixedBitsPerBlock(schema).
    Geometry(GeometryConfig config, TableSchema schema);
    Geometry(GeometryConfig config, TableSchema schema, TableSchema chunk_schema);

    [[nodiscard]] const GeometryConfig& config() const noexcept { return config_; }
    [[nodiscard]] std::uint8_t dims() const noexcept { return config_.dims; }
    [[nodiscard]] std::size_t ChunkBlockCount() const noexcept;
    // block_count * block_bits: the length of a chunk's payload as a bit
    // string when layout().bit_string_blocks().
    [[nodiscard]] std::size_t ChunkPayloadBits() const noexcept;
    [[nodiscard]] std::size_t ChunkPayloadBytes() const noexcept { return layout_->payload_bytes(); }
    [[nodiscard]] const ChunkLayout& layout() const noexcept { return *layout_; }
    // The layout of schema version `version` (1 to the current one) of this
    // table; built once and kept. Throws std::invalid_argument for a version
    // the table does not have.
    [[nodiscard]] const ChunkLayout& LayoutAt(std::uint64_t version) const;
    [[nodiscard]] const TableSchema& chunk_schema() const noexcept { return chunk_schema_; }
    [[nodiscard]] const ChunkLayout* chunk_columns_layout() const noexcept { return chunk_columns_layout_.get(); }
    [[nodiscard]] const ChunkLayout& ChunkColumnsLayoutAt(std::uint64_t version) const;
    [[nodiscard]] bool has_chunk_column_history() const noexcept { return has_chunk_column_history_; }
    [[nodiscard]] const std::shared_ptr<const ChunkColumnState>& default_chunk_columns() const noexcept {
        return default_chunk_columns_;
    }
    [[nodiscard]] bool chunk_columns_require_initialization() const noexcept {
        return chunk_columns_require_initialization_;
    }
    // The CHECK constraints of the current version and an ADD CHECK in
    // progress, or null when there is none: a write evaluates checks only
    // when this is set. Planned at the first call, so a geometry only read
    // through plans nothing; throws as expr::PlanCondition.
    [[nodiscard]] const BlockChecks* checks() const { return checks_ ? PlannedChecks() : nullptr; }

    // Coordinate overloads must match the table's active dimension count.
    [[nodiscard]] ChunkCoord BlockToChunk(std::int64_t block_x, std::int64_t block_y) const;
    [[nodiscard]] ChunkCoord BlockToChunk(
        std::int64_t block_x, std::int64_t block_y, std::int64_t block_z) const;
    [[nodiscard]] std::pair<std::uint32_t, std::uint32_t> BlockToLocal(
        std::int64_t block_x,
        std::int64_t block_y) const;
    [[nodiscard]] std::array<std::uint32_t, 3> BlockToLocal(
        std::int64_t block_x, std::int64_t block_y, std::int64_t block_z) const;
    // Resolve both parts of a point address with one quotient/remainder per axis.
    [[nodiscard]] std::pair<ChunkCoord, std::size_t> BlockToChunkAndIndex(
        std::int64_t block_x, std::int64_t block_y) const;
    [[nodiscard]] std::pair<ChunkCoord, std::size_t> BlockToChunkAndIndex(
        std::int64_t block_x, std::int64_t block_y, std::int64_t block_z) const;
    [[nodiscard]] LargeChunkCoord ChunkToLarge(const ChunkCoord& chunk_coord) const;
    [[nodiscard]] std::size_t LocalBlockIndex(std::uint32_t local_x, std::uint32_t local_y) const;
    [[nodiscard]] std::size_t LocalBlockIndex(
        std::uint32_t local_x, std::uint32_t local_y, std::uint32_t local_z) const;

  private:
    friend struct SessionTxnBlocks;
    struct EarlierLayouts {
        std::mutex mutex;
        std::map<std::uint64_t, std::shared_ptr<const ChunkLayout>> by_version;
    };

    GeometryConfig config_;
    std::shared_ptr<const ChunkLayout> layout_;
    std::shared_ptr<EarlierLayouts> earlier_ = std::make_shared<EarlierLayouts>();
    TableSchema chunk_schema_;
    std::shared_ptr<const ChunkLayout> chunk_columns_layout_;
    std::shared_ptr<EarlierLayouts> earlier_chunk_columns_;
    bool has_chunk_column_history_ = false;
    std::shared_ptr<const ChunkColumnState> default_chunk_columns_;
    bool chunk_columns_require_initialization_ = false;
    struct LazyChecks {
        std::once_flag once;
        std::shared_ptr<const BlockChecks> planned;
    };
    // Set when the schema has checks; shared by copies.
    std::shared_ptr<LazyChecks> checks_;
    [[nodiscard]] const BlockChecks* PlannedChecks() const;

    static std::int64_t FloorDiv(std::int64_t value, std::int64_t divisor) noexcept;
    static std::int64_t FloorMod(std::int64_t value, std::int64_t divisor) noexcept;
};

}  // namespace chunkdb
