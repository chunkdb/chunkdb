#pragma once

#include <cstdint>
#include <filesystem>
#include <vector>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"

namespace chunkdb::test {

// The record of an earlier build, which published one intent file per
// conditional chunk write: CKRC when the write committed, CKRB otherwise.
inline std::vector<std::uint8_t> EarlierBuildIntentBytes(bool committed, std::uint64_t boundary) {
    std::vector<std::uint8_t> bytes{'C', 'K', 'R', static_cast<std::uint8_t>(committed ? 'C' : 'B')};
    WriteLe64(bytes, boundary);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

// Leaves that record beside a closed store, as a crash of that build would.
inline std::filesystem::path LeaveEarlierBuildIntent(const std::filesystem::path& data_dir, const Geometry& geometry,
    const ChunkCoord& coord, bool committed, std::uint64_t boundary) {
    const auto path = ConditionalIntentPath(data_dir, geometry, coord);
    std::filesystem::create_directories(path.parent_path());
    AtomicWrite(path, EarlierBuildIntentBytes(committed, boundary), true, true);
    return path;
}

}  // namespace chunkdb::test
