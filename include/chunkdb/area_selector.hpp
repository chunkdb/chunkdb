#pragma once

#include <cstdint>

#include "chunkdb/types.hpp"

namespace chunkdb {

// WITHIN: of a round area only the chunks from `first` to `last`, both
// included.
struct ChunkAreaClip {
    bool given = false;
    ChunkCoord first{};
    ChunkCoord last{};
};

// Chunk-coordinate corners, or a center and Euclidean radius when around.
struct ChunkAreaSelector {
    std::uint8_t dims = 2U;
    ChunkCoord first{};
    ChunkCoord last{};
    bool around = false;
    std::int64_t radius = 0;
    // Only when around. It can leave no chunk, which selects nothing.
    ChunkAreaClip within{};
};

}  // namespace chunkdb
