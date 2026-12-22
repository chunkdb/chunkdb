#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <unordered_set>
#include <vector>

#include "chunkdb/chunk_store.hpp"

namespace chunkdb {

struct ChunkFormScale;

// A validated form and its exact size. The geometry, state, projection and
// optional scale remain unchanged until encoding completes.
class SectionedChunkStateEncoding {
  public:
    SectionedChunkStateEncoding(const Geometry& geometry, const ChunkState& state,
        std::size_t max_variable_bytes, std::span<const std::size_t> projection,
        const ChunkFormScale* scale);
    [[nodiscard]] std::size_t size() const noexcept { return total_size_; }
    [[nodiscard]] std::vector<std::uint8_t> Encode(bool private_state, std::size_t max_form_bytes) const;

  private:
    const Geometry& geometry_;
    const ChunkState& state_;
    std::size_t max_variable_bytes_;
    std::span<const std::size_t> projection_;
    const ChunkFormScale* scale_;
    const ChunkColumnState* metadata_ = nullptr;
    std::unordered_set<std::uint32_t> selected_vars_;
    std::size_t columns_ = 0U;
    std::size_t fixed_count_ = 0U;
    std::size_t fixed_size_ = 0U;
    std::size_t validity_size_ = 0U;
    std::size_t variable_size_ = 0U;
    std::size_t total_size_ = 0U;

    [[nodiscard]] std::size_t ColumnAt(std::size_t slot) const noexcept {
        return projection_.empty() ? slot : projection_[slot];
    }
};

// A nonnull scale adds section 7; the geometry and state are then the downsampled ones.
// Validate the same section plan as the encoder without allocating bodies.
[[nodiscard]] std::size_t SectionedChunkStateBytes(
    const Geometry& geometry, const ChunkState& state, std::size_t max_variable_bytes,
    std::span<const std::size_t> projection = {}, const ChunkFormScale* scale = nullptr);

// An empty projection means the full block schema; a nonempty projection
// retains its requested order, even when it names every block column.
// Reads use the hard variable-byte bound so lowering a table's write quota
// cannot make an already stored chunk unreadable.
[[nodiscard]] std::vector<std::uint8_t> EncodeSectionedChunkState(
    const Geometry& geometry, const ChunkState& state, std::size_t max_variable_bytes,
    std::span<const std::size_t> projection = {}, bool private_state = false,
    std::size_t max_form_bytes = std::numeric_limits<std::uint32_t>::max(),
    const ChunkFormScale* scale = nullptr);

// Incoming mutations require the current shared schema revision.
// Their producing identity is discarded; a projected mutation can omit its
// metadata row and any included row is validated but never selects metadata.
[[nodiscard]] ChunkState DecodeSectionedChunkState(
    const Geometry& geometry, std::span<const std::uint8_t> bytes, std::size_t max_variable_bytes,
    std::span<const std::size_t> projection = {},
    std::size_t max_form_bytes = std::numeric_limits<std::uint32_t>::max());

// Presence is replaced; continuing blocks retain unnamed values, new blocks
// initialize them from defaults, and absent blocks lose all their values.
// Stored metadata is preserved, including its ownership and quota cost.
[[nodiscard]] ChunkState MergeProjectedChunkState(
    const Geometry& geometry, const ChunkState& before, const ChunkState& patch,
    std::span<const std::size_t> projection, std::size_t var_max_chunk_bytes);

}  // namespace chunkdb
