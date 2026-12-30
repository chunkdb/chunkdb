#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "chunkdb/area_selector.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/types.hpp"

namespace chunkdb {

// Divides chunk space into boxes, each with one range ID and one replication
// group. Nothing here reads or writes a file
// (docs/storage-format/ranges.md).
using RangeId = std::uint64_t;
inline constexpr std::size_t kMaxMapRanges = 4096U;

// Chunk coordinates from `first` to `last`, both included. A map over two axes
// leaves z unlimited, so that a table with three axes can use it too.
struct RangeBox {
    ChunkCoord first{std::numeric_limits<std::int64_t>::min(), std::numeric_limits<std::int64_t>::min(),
        std::numeric_limits<std::int64_t>::min()};
    ChunkCoord last{std::numeric_limits<std::int64_t>::max(), std::numeric_limits<std::int64_t>::max(),
        std::numeric_limits<std::int64_t>::max()};
    [[nodiscard]] bool Contains(const ChunkCoord& coord) const noexcept;
    [[nodiscard]] bool Contains(const RangeBox& other) const noexcept;
    [[nodiscard]] std::optional<RangeBox> Intersection(const RangeBox& other) const noexcept;
    friend bool operator==(const RangeBox&, const RangeBox&) = default;
};

// The parts below `at` and from `at` on. Throws std::invalid_argument unless
// both have a coordinate.
[[nodiscard]] std::pair<RangeBox, RangeBox> SplitBox(const RangeBox& box, std::uint8_t axis, std::int64_t at);

// The smallest box around the chunks of an area, or nothing for an area without
// one. There is a chunk on each of its sides, so a range holds the area exactly if
// it holds this box. Throws std::invalid_argument for an area that no statement can
// have.
[[nodiscard]] std::optional<RangeBox> AreaBounds(const ChunkAreaSelector& area);

struct RangePart {
    RangeId range = 0U;
    StoreId group{};
    RangeBox box{};
    friend bool operator==(const RangePart&, const RangePart&) = default;
};

// A leaf names a range and its group. An inner node divides its box: the child
// after it in preorder has the coordinates below `at`, the other one the rest.
struct RangeMapNode {
    static constexpr std::uint8_t kLeaf = 3U;
    std::uint8_t axis = kLeaf;
    std::int64_t at = 0;
    RangeId range = 0U;
    StoreId group{};
    friend bool operator==(const RangeMapNode&, const RangeMapNode&) = default;
};

// Checks that the parts can take the place of a range with this box: one part
// with the same box, or two parts that one split makes. Returns the axis of the
// split or RangeMapNode::kLeaf. Throws std::invalid_argument.
[[nodiscard]] std::uint8_t ReplacementAxis(std::uint8_t dims, const RangeBox& box, std::span<const RangePart> parts);

// A tree has neither a gap nor an overlap, whatever its nodes are. All
// functions that build one throw std::invalid_argument.
class RangeMap {
  public:
    // One range over all coordinates.
    RangeMap(std::uint8_t dims, RangeId range, const StoreId& group);
    // Nodes in preorder.
    RangeMap(std::uint8_t dims, std::vector<RangeMapNode> nodes);
    // A tree with these leaves, in any order. Every map that splits and moves
    // can make has one. Its inner nodes can differ from those of that map.
    [[nodiscard]] static RangeMap FromParts(std::uint8_t dims, std::vector<RangePart> parts);

    [[nodiscard]] std::uint8_t dims() const noexcept { return dims_; }
    [[nodiscard]] std::size_t size() const noexcept { return nodes_.size() / 2U + 1U; }
    [[nodiscard]] const std::vector<RangeMapNode>& nodes() const noexcept { return nodes_; }

    [[nodiscard]] RangePart Find(const ChunkCoord& coord) const noexcept;
    [[nodiscard]] std::optional<RangePart> Find(RangeId range) const;
    [[nodiscard]] std::vector<RangePart> Parts() const;
    // The ranges that have a chunk of the area, each with its part of the
    // area's bounds as the box. The boxes are disjoint and miss no chunk of the
    // area. The area needs every axis of the map.
    [[nodiscard]] std::vector<RangePart> Cover(const ChunkAreaSelector& area) const;
    // The map in which these parts have the place of the range.
    [[nodiscard]] RangeMap Replace(RangeId range, std::span<const RangePart> parts) const;
    friend bool operator==(const RangeMap&, const RangeMap&) = default;

  private:
    // Calls visit(node index, box) for each leaf that meets `wanted`.
    template <class Function>
    void Visit(const RangeBox& wanted, const Function& visit) const;

    std::uint8_t dims_ = 2U;
    std::vector<RangeMapNode> nodes_;
    // Of an inner node, the index of its upper child.
    std::vector<std::uint32_t> upper_;
};

}  // namespace chunkdb
