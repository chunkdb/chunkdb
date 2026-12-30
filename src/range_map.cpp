#include "range_map.hpp"

#include <algorithm>
#include <array>
#include <set>
#include <stdexcept>
#include <string>

#include "area_cursor.hpp"

namespace chunkdb {
namespace {

constexpr std::array<std::int64_t ChunkCoord::*, 3> kAxes{&ChunkCoord::x, &ChunkCoord::y, &ChunkCoord::z};

[[noreturn]] void Refuse(const char* detail) { throw std::invalid_argument(std::string("range map: ") + detail); }

void CheckDims(std::uint8_t dims) {
    if (dims != 2U && dims != 3U) Refuse("a map has two or three dimensions");
}

bool Splits(const RangeBox& box, std::uint8_t axis, std::int64_t at) noexcept {
    return box.first.*kAxes[axis] < at && at <= box.last.*kAxes[axis];
}

// The box has a coordinate, and a map over two axes does not limit z.
bool Fits(std::uint8_t dims, const RangeBox& box) noexcept {
    for (const auto axis : kAxes)
        if (box.first.*axis > box.last.*axis) return false;
    return dims == 3U || (box.first.z == RangeBox{}.first.z && box.last.z == RangeBox{}.last.z);
}

}  // namespace

bool RangeBox::Contains(const ChunkCoord& coord) const noexcept { return Contains(RangeBox{coord, coord}); }

bool RangeBox::Contains(const RangeBox& other) const noexcept {
    return std::ranges::all_of(kAxes, [&](auto axis) {
        return first.*axis <= other.first.*axis && other.last.*axis <= last.*axis;
    });
}

std::optional<RangeBox> RangeBox::Intersection(const RangeBox& other) const noexcept {
    RangeBox result;
    for (const auto axis : kAxes) {
        result.first.*axis = first.*axis < other.first.*axis ? other.first.*axis : first.*axis;
        result.last.*axis = last.*axis < other.last.*axis ? last.*axis : other.last.*axis;
        if (result.first.*axis > result.last.*axis) return std::nullopt;
    }
    return result;
}

std::pair<RangeBox, RangeBox> SplitBox(const RangeBox& box, std::uint8_t axis, std::int64_t at) {
    if (axis >= kAxes.size() || !Splits(box, axis, at)) Refuse("a split leaves one side without a coordinate");
    auto lower = box;
    auto upper = box;
    // `at` is above another coordinate, so this cannot overflow.
    lower.last.*kAxes[axis] = at - 1;
    upper.first.*kAxes[axis] = at;
    return {lower, upper};
}

RangeBox AreaBounds(const ChunkAreaSelector& area) {
    // It checks the area.
    (void)detail::AreaCursor(area);
    if (!area.around) return {area.first, area.last};
    RangeBox bounds{area.first, area.first};
    const auto radius = static_cast<std::uint64_t>(area.radius);
    for (std::size_t i = 0U; i < area.dims; ++i) {
        bounds.first.*kAxes[i] = detail::AreaSubtractClipped(area.first.*kAxes[i], radius);
        bounds.last.*kAxes[i] = detail::AreaAddClipped(area.first.*kAxes[i], radius);
    }
    return bounds;
}

std::uint8_t ReplacementAxis(std::uint8_t dims, const RangeBox& box, std::span<const RangePart> parts) {
    CheckDims(dims);
    if (parts.size() == 1U && parts[0].box == box) return RangeMapNode::kLeaf;
    if (parts.size() == 2U)
        for (std::uint8_t axis = 0U; axis < dims; ++axis) {
            const auto at = parts[1].box.first.*kAxes[axis];
            if (Splits(box, axis, at) && SplitBox(box, axis, at) == std::pair(parts[0].box, parts[1].box)) return axis;
        }
    Refuse("the new ranges do not fill the box of the old one");
}

RangeMap::RangeMap(std::uint8_t dims, RangeId range, const StoreId& group)
    : RangeMap(dims, std::vector<RangeMapNode>{RangeMapNode{RangeMapNode::kLeaf, 0, range, group}}) {}

RangeMap::RangeMap(std::uint8_t dims, std::vector<RangeMapNode> nodes)
    : dims_(dims), nodes_(std::move(nodes)), upper_(nodes_.size()) {
    CheckDims(dims);
    if (nodes_.size() > 2U * kMaxMapRanges - 1U) Refuse("a map has at most 4096 ranges");
    // A box for which the nodes are still to come. An upper child belongs to
    // the node at `parent`.
    struct Open {
        RangeBox box{};
        std::optional<std::size_t> parent{};
    };
    std::vector<Open> open(1U);
    std::set<RangeId> ranges;
    for (std::size_t i = 0U; i < nodes_.size(); ++i) {
        if (open.empty()) Refuse("a node follows the last leaf");
        const auto [box, parent] = open.back();
        open.pop_back();
        if (parent) upper_[*parent] = static_cast<std::uint32_t>(i);
        const auto& node = nodes_[i];
        if (node.axis == RangeMapNode::kLeaf) {
            if (node.range == 0U || node.group == StoreId{} || node.at != 0) Refuse("invalid leaf");
            if (!ranges.insert(node.range).second) Refuse("a range has two leaves");
            continue;
        }
        if (node.axis >= dims || node.range != 0U || node.group != StoreId{}) Refuse("invalid split");
        const auto [lower, upper] = SplitBox(box, node.axis, node.at);
        open.push_back({upper, i});
        open.push_back({lower, std::nullopt});
    }
    if (!open.empty()) Refuse("a leaf is missing");
}

RangeMap RangeMap::FromParts(std::uint8_t dims, std::vector<RangePart> parts) {
    CheckDims(dims);
    if (parts.empty() || parts.size() > kMaxMapRanges) Refuse("a map has 1 to 4096 ranges");
    for (const auto& part : parts)
        if (!Fits(dims, part.box)) Refuse("invalid box of a range");
    // The parts from `begin` to `end` have to fill the box.
    struct Region {
        RangeBox box{};
        std::size_t begin = 0U;
        std::size_t end = 0U;
    };
    std::vector<Region> open{{RangeBox{}, 0U, parts.size()}};
    std::vector<RangeMapNode> nodes;
    while (!open.empty()) {
        const auto region = open.back();
        open.pop_back();
        const std::span members(parts.data() + region.begin, region.end - region.begin);
        if (members.size() == 1U) {
            if (members[0].box != region.box) Refuse("the ranges do not fill the space exactly once");
            nodes.push_back({RangeMapNode::kLeaf, 0, members[0].range, members[0].group});
            continue;
        }
        const auto sort = [&](std::uint8_t axis) {
            std::ranges::sort(members, {}, [=](const RangePart& part) { return part.box.first.*kAxes[axis]; });
        };
        // The split between two members that leaves the most even halves.
        std::size_t lower_count = 0U;
        std::uint8_t split_axis = 0U;
        for (std::uint8_t axis = 0U; axis < dims; ++axis) {
            sort(axis);
            auto reached = members[0].box.last.*kAxes[axis];
            for (std::size_t i = 1U; i < members.size(); ++i) {
                const auto evenness = [&](std::size_t count) { return std::min(count, members.size() - count); };
                if (reached < members[i].box.first.*kAxes[axis] && evenness(i) > evenness(lower_count)) {
                    lower_count = i;
                    split_axis = axis;
                }
                reached = std::max(reached, members[i].box.last.*kAxes[axis]);
            }
        }
        if (lower_count == 0U) Refuse("the ranges do not fill the space exactly once");
        // Parts with the same first coordinate are on one side, so another
        // order among them changes nothing.
        sort(split_axis);
        const auto at = members[lower_count].box.first.*kAxes[split_axis];
        const auto [lower, upper] = SplitBox(region.box, split_axis, at);
        nodes.push_back({split_axis, at, 0U, {}});
        open.push_back({upper, region.begin + lower_count, region.end});
        open.push_back({lower, region.begin, region.begin + lower_count});
    }
    return RangeMap(dims, std::move(nodes));
}

template <class Function>
void RangeMap::Visit(const RangeBox& wanted, const Function& visit) const {
    std::vector<std::pair<std::size_t, RangeBox>> open{{0U, RangeBox{}}};
    while (!open.empty()) {
        const auto [index, box] = open.back();
        open.pop_back();
        const auto& node = nodes_[index];
        if (node.axis == RangeMapNode::kLeaf) {
            visit(index, box);
            continue;
        }
        const auto [lower, upper] = SplitBox(box, node.axis, node.at);
        if (upper.Intersection(wanted)) open.emplace_back(upper_[index], upper);
        if (lower.Intersection(wanted)) open.emplace_back(index + 1U, lower);
    }
}

RangePart RangeMap::Find(const ChunkCoord& coord) const noexcept {
    RangeBox box;
    std::size_t index = 0U;
    while (nodes_[index].axis != RangeMapNode::kLeaf) {
        const auto& node = nodes_[index];
        const auto axis = kAxes[node.axis];
        if (coord.*axis < node.at) {
            box.last.*axis = node.at - 1;
            ++index;
        } else {
            box.first.*axis = node.at;
            index = upper_[index];
        }
    }
    return {nodes_[index].range, nodes_[index].group, box};
}

std::optional<RangePart> RangeMap::Find(RangeId range) const {
    for (const auto& part : Parts())
        if (part.range == range) return part;
    return std::nullopt;
}

std::vector<RangePart> RangeMap::Parts() const {
    std::vector<RangePart> result;
    result.reserve(size());
    Visit(RangeBox{}, [&](std::size_t index, const RangeBox& box) {
        result.push_back({nodes_[index].range, nodes_[index].group, box});
    });
    return result;
}

std::vector<RangePart> RangeMap::Cover(const ChunkAreaSelector& area) const {
    const auto bounds = AreaBounds(area);
    if (area.dims < dims_) Refuse("the area has fewer axes than the map");
    const detail::AreaCursor cursor(area);
    std::vector<RangePart> result;
    Visit(bounds, [&](std::size_t index, const RangeBox& box) {
        const auto clip = box.Intersection(bounds);
        if (!clip) return;
        if (area.around) {
            // A round area can miss a corner of its bounds. It meets the clip
            // exactly if it has the coordinate there that is closest to its
            // center.
            auto closest = area.first;
            for (const auto axis : kAxes) closest.*axis = std::clamp(closest.*axis, clip->first.*axis, clip->last.*axis);
            if (!cursor.Contains(closest)) return;
        }
        result.push_back({nodes_[index].range, nodes_[index].group, *clip});
    });
    return result;
}

RangeMap RangeMap::Replace(RangeId range, std::span<const RangePart> parts) const {
    const auto old = Find(range);
    if (!old) Refuse("the map does not have the range");
    const auto axis = ReplacementAxis(dims_, old->box, parts);
    std::vector<RangeMapNode> nodes;
    nodes.reserve(nodes_.size() + 2U);
    for (const auto& node : nodes_) {
        if (node.axis != RangeMapNode::kLeaf || node.range != range) {
            nodes.push_back(node);
            continue;
        }
        if (axis != RangeMapNode::kLeaf) nodes.push_back({axis, parts[1].box.first.*kAxes[axis], 0U, {}});
        for (const auto& part : parts) nodes.push_back({RangeMapNode::kLeaf, 0, part.range, part.group});
    }
    return RangeMap(dims_, std::move(nodes));
}

}  // namespace chunkdb
