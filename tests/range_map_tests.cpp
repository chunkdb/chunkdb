#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <limits>
#include <random>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include "area_cursor.hpp"
#include "range_map.hpp"

namespace {
using namespace chunkdb;

constexpr auto kLowest = std::numeric_limits<std::int64_t>::min();
constexpr auto kHighest = std::numeric_limits<std::int64_t>::max();
constexpr std::uint8_t kLeaf = RangeMapNode::kLeaf;

// The reason is part of the check, so that a case cannot pass by an accident
// elsewhere in the map.
void Refused(std::string_view reason, const std::function<void()>& operation) {
    try {
        operation();
    } catch (const std::invalid_argument& error) {
        if (std::string_view(error.what()).find(reason) != std::string_view::npos) return;
        std::cerr << "expected '" << reason << "', got '" << error.what() << "'\n";
        std::abort();
    }
    std::cerr << "accepted, but expected '" << reason << "'\n";
    std::abort();
}

StoreId Group(std::uint8_t number) {
    StoreId group{};
    group.front() = number;
    return group;
}

RangeMapNode Split(std::uint8_t axis, std::int64_t at) { return {axis, at, 0U, {}}; }
RangeMapNode Leaf(RangeId range, std::uint8_t group = 1U) { return {kLeaf, 0, range, Group(group)}; }

ChunkAreaSelector Area(std::uint8_t dims, ChunkCoord first, ChunkCoord last) { return {dims, first, last, false, 0}; }
ChunkAreaSelector Ball(std::uint8_t dims, ChunkCoord center, std::int64_t radius) { return {dims, center, {}, true, radius}; }

std::vector<RangePart> Sorted(std::vector<RangePart> parts) {
    std::ranges::sort(parts, {}, &RangePart::range);
    return parts;
}

class Random {
  public:
    explicit Random(std::uint64_t seed) : engine_(seed) {}
    [[nodiscard]] std::size_t Below(std::size_t bound) { return static_cast<std::size_t>(engine_() % bound); }
    [[nodiscard]] std::int64_t Between(std::int64_t first, std::int64_t last) {
        return first + static_cast<std::int64_t>(Below(static_cast<std::size_t>(last - first + 1)));
    }

  private:
    std::mt19937_64 engine_;
};

// Every coordinate that the random cases look at.
constexpr std::int64_t kFirst = -5;
constexpr std::int64_t kLast = 4;
std::vector<ChunkCoord> Space(std::uint8_t dims) {
    std::vector<ChunkCoord> space;
    for (auto x = kFirst; x <= kLast; ++x)
        for (auto y = kFirst; y <= kLast; ++y) {
            if (dims == 2U) space.push_back({x, y, 0});
            else for (auto z = kFirst; z <= kLast; ++z) space.push_back({x, y, z});
        }
    return space;
}

RangeMap RandomMap(Random& random, std::uint8_t dims, std::size_t steps) {
    RangeMap map(dims, 1U, Group(1U));
    RangeId last = 1U;
    for (std::size_t i = 0U; i < steps; ++i) {
        const auto parts = map.Parts();
        const auto old = parts[random.Below(parts.size())];
        const auto group = Group(static_cast<std::uint8_t>(1U + random.Below(3U)));
        if (random.Below(4U) == 0U) {
            const std::vector<RangePart> moved{{++last, group, old.box}};
            map = map.Replace(old.range, moved);
            continue;
        }
        const auto axis = static_cast<std::uint8_t>(random.Below(dims));
        auto at = random.Between(kFirst, kLast);
        if (random.Below(20U) == 0U) at = random.Below(2U) == 0U ? kLowest + 1 : kHighest;
        const ChunkCoord& first = old.box.first;
        const ChunkCoord& end = old.box.last;
        const auto lowest = axis == 0U ? first.x : axis == 1U ? first.y : first.z;
        const auto highest = axis == 0U ? end.x : axis == 1U ? end.y : end.z;
        if (at <= lowest || at > highest) continue;
        const auto [lower, upper] = SplitBox(old.box, axis, at);
        const std::vector<RangePart> halves{{last + 1U, old.group, lower}, {last + 2U, group, upper}};
        last += 2U;
        map = map.Replace(old.range, halves);
    }
    return map;
}

void Boxes() {
    const RangeBox all;
    assert(all.Contains(ChunkCoord{kLowest, kHighest, 0}));
    assert(all.Contains(all));
    const RangeBox box{{-2, 0, 5}, {3, 0, 9}};
    assert(box.Contains(ChunkCoord{-2, 0, 9}) && !box.Contains(ChunkCoord{-3, 0, 9}) && !box.Contains(ChunkCoord{0, 1, 9}));
    assert(all.Contains(box) && !box.Contains(all));
    assert(all.Intersection(box) == box);
    const RangeBox beside{{4, 0, 5}, {8, 0, 9}};
    assert(!box.Intersection(beside));
    const RangeBox crossing{{3, -7, 6}, {8, 0, 20}};
    const RangeBox common{{3, 0, 6}, {3, 0, 9}};
    assert(box.Intersection(crossing) == common);

    const auto [lower, upper] = SplitBox(all, 0U, kLowest + 1);
    assert(lower.first.x == kLowest && lower.last.x == kLowest && upper.first.x == kLowest + 1 && upper.last.x == kHighest);
    const auto [rest, edge] = SplitBox(all, 2U, kHighest);
    assert(rest.last.z == kHighest - 1 && edge.first.z == kHighest && edge.last.z == kHighest);
    Refused("without a coordinate", [&] { (void)SplitBox(all, 0U, kLowest); });
    Refused("without a coordinate", [&] { (void)SplitBox(box, 0U, -2); });
    Refused("without a coordinate", [&] { (void)SplitBox(box, 0U, 4); });
    Refused("without a coordinate", [&] { (void)SplitBox(box, 1U, 0); });
    Refused("without a coordinate", [&] { (void)SplitBox(box, 3U, 0); });
}

void Trees() {
    // x < 0 is range 1. The rest is divided at y = 10.
    const std::vector<RangeMapNode> nodes{Split(0U, 0), Leaf(1U), Split(1U, 10), Leaf(2U, 2U), Leaf(3U)};
    const RangeMap map(2U, nodes);
    assert(map.size() == 3U && map.dims() == 2U && map.nodes() == nodes);
    assert(map.Find(ChunkCoord{-1, 50, 0}).range == 1U);
    assert(map.Find(ChunkCoord{0, 9, 0}).range == 2U && map.Find(ChunkCoord{0, 9, 0}).group == Group(2U));
    assert(map.Find(ChunkCoord{kHighest, 10, 0}).range == 3U);
    // A table with three axes in the same map.
    assert(map.Find(ChunkCoord{0, 9, kLowest}).range == 2U);
    const auto part = map.Find(RangeId{2U});
    assert(part && part->box.first.x == 0 && part->box.last.x == kHighest && part->box.last.y == 9 &&
        part->box.first.z == kLowest);
    assert(!map.Find(RangeId{4U}));

    const auto refused = [](std::string_view reason, std::uint8_t dims, std::vector<RangeMapNode> bad) {
        Refused(reason, [&] { (void)RangeMap(dims, bad); });
    };
    refused("a leaf is missing", 2U, {});
    refused("a leaf is missing", 2U, {Split(0U, 0), Leaf(1U)});
    refused("follows the last leaf", 2U, {Leaf(1U), Leaf(2U)});
    refused("two leaves", 2U, {Split(0U, 0), Leaf(1U), Leaf(1U)});
    refused("invalid leaf", 2U, {Leaf(0U)});
    refused("invalid leaf", 2U, {Leaf(1U, 0U)});
    refused("invalid leaf", 2U, {{kLeaf, 1, 1U, Group(1U)}});
    refused("invalid split", 2U, {Split(2U, 0), Leaf(1U), Leaf(2U)});
    refused("invalid split", 3U, {Split(4U, 0), Leaf(1U), Leaf(2U)});
    refused("invalid split", 2U, {{0U, 0, 7U, {}}, Leaf(1U), Leaf(2U)});
    refused("without a coordinate", 2U, {Split(0U, kLowest), Leaf(1U), Leaf(2U)});
    refused("without a coordinate", 2U, {Split(0U, 0), Split(0U, 0), Leaf(1U), Leaf(2U), Leaf(3U)});
    refused("two or three dimensions", 1U, {Leaf(1U)});
    refused("two or three dimensions", 4U, {Leaf(1U)});
}

// A map can be as deep as it is large, and nothing may recurse over it.
void LargestMap() {
    std::vector<RangeMapNode> nodes;
    for (std::size_t i = 1U; i < kMaxMapRanges; ++i) {
        nodes.push_back(Split(0U, static_cast<std::int64_t>(i)));
        nodes.push_back(Leaf(i));
    }
    nodes.push_back(Leaf(kMaxMapRanges));
    const RangeMap map(2U, nodes);
    assert(map.size() == kMaxMapRanges);
    assert(map.Find(ChunkCoord{0, 0, 0}).range == 1U);
    assert(map.Find(ChunkCoord{4000, 0, 0}).range == 4001U);
    assert(map.Find(ChunkCoord{kHighest, 0, 0}).range == kMaxMapRanges);
    const auto parts = map.Parts();
    const auto again = RangeMap::FromParts(2U, parts);
    assert(again.Parts() == parts);

    const auto old = *map.Find(RangeId{kMaxMapRanges});
    const auto [lower, upper] = SplitBox(old.box, 1U, 0);
    const std::vector<RangePart> halves{{5000U, Group(1U), lower}, {5001U, Group(1U), upper}};
    Refused("at most 4096", [&] { (void)map.Replace(old.range, halves); });
}

void Replacements() {
    const RangeMap map(2U, 7U, Group(1U));
    const RangeBox all;
    const auto [lower, upper] = SplitBox(all, 1U, -3);
    const std::vector<RangePart> halves{{8U, Group(1U), lower}, {9U, Group(2U), upper}};
    const auto divided = map.Replace(7U, halves);
    const std::vector<RangeMapNode> expected{Split(1U, -3), Leaf(8U), Leaf(9U, 2U)};
    assert(divided.nodes() == expected);
    const std::vector<RangePart> moved{{10U, Group(3U), upper}};
    const auto after = divided.Replace(9U, moved);
    assert(after.Find(ChunkCoord{0, -3, 0}).range == 10U && after.Find(ChunkCoord{0, -4, 0}).range == 8U);
    // The map itself does not change.
    assert(divided.Find(ChunkCoord{0, -3, 0}).range == 9U);

    const auto refused = [&](std::string_view reason, std::vector<RangePart> parts) {
        Refused(reason, [&] { (void)map.Replace(7U, parts); });
    };
    refused("do not fill the box", {});
    refused("do not fill the box", {{8U, Group(1U), lower}});
    refused("do not fill the box", {{8U, Group(1U), upper}, {9U, Group(1U), lower}});
    refused("do not fill the box", {{8U, Group(1U), lower}, {9U, Group(1U), all}});
    refused("do not fill the box", {{8U, Group(1U), lower}, {9U, Group(1U), upper}, {10U, Group(1U), upper}});
    refused("two leaves", {{8U, Group(1U), lower}, {8U, Group(1U), upper}});
    refused("invalid leaf", {{0U, Group(1U), all}});
    // A map over two axes cannot be divided by the third.
    const auto [below, above] = SplitBox(all, 2U, 0);
    refused("do not fill the box", {{8U, Group(1U), below}, {9U, Group(1U), above}});
    Refused("does not have the range", [&] { (void)map.Replace(8U, halves); });
    assert(ReplacementAxis(2U, all, halves) == 1U);
    assert(ReplacementAxis(2U, upper, moved) == kLeaf);
}

void FromParts() {
    const auto refused = [](std::string_view reason, std::uint8_t dims, std::vector<RangePart> parts) {
        Refused(reason, [&] { (void)RangeMap::FromParts(dims, parts); });
    };
    const RangeBox all;
    const auto [lower, upper] = SplitBox(all, 0U, 5);
    refused("1 to 4096", 2U, {});
    refused("exactly once", 2U, {{1U, Group(1U), lower}});
    refused("exactly once", 2U, {{1U, Group(1U), lower}, {2U, Group(1U), all}});
    refused("exactly once", 2U, {{1U, Group(1U), all}, {2U, Group(1U), all}});
    auto gap = upper;
    gap.first.x = 6;
    refused("exactly once", 2U, {{1U, Group(1U), lower}, {2U, Group(1U), gap}});
    auto overlap = upper;
    overlap.first.x = 4;
    refused("exactly once", 2U, {{1U, Group(1U), lower}, {2U, Group(1U), overlap}});
    refused("two leaves", 2U, {{1U, Group(1U), lower}, {1U, Group(1U), upper}});
    refused("invalid leaf", 2U, {{1U, {}, all}});
    auto empty = all;
    empty.last.y = kLowest;
    empty.first.y = 0;
    refused("invalid box", 2U, {{1U, Group(1U), empty}});
    auto limited = all;
    limited.last.z = 9;
    refused("invalid box", 2U, {{1U, Group(1U), limited}});

    // Five boxes that fill the space and that no sequence of splits makes.
    const auto box = [](std::int64_t x0, std::int64_t y0, std::int64_t x1, std::int64_t y1) {
        RangeBox result;
        result.first.x = x0;
        result.first.y = y0;
        result.last.x = x1;
        result.last.y = y1;
        return result;
    };
    refused("exactly once", 2U, {{1U, Group(1U), box(kLowest, kLowest, 9, -1)}, {2U, Group(1U), box(10, kLowest, kHighest, 9)},
        {3U, Group(1U), box(0, 10, kHighest, kHighest)}, {4U, Group(1U), box(kLowest, 0, -1, kHighest)},
        {5U, Group(1U), box(0, 0, 9, 9)}});
}

void CheckCover(const RangeMap& map, const ChunkAreaSelector& area, const std::vector<ChunkCoord>& space) {
    const auto cover = map.Cover(area);
    const auto bounds = AreaBounds(area);
    const detail::AreaCursor cursor(area);
    std::vector<bool> met(cover.size());
    for (const auto& coord : space) {
        const auto inside = cursor.Contains(coord);
        std::size_t clips = 0U;
        for (std::size_t i = 0U; i < cover.size(); ++i) {
            if (!cover[i].box.Contains(coord)) continue;
            ++clips;
            assert(map.Find(coord).range == cover[i].range && map.Find(coord).group == cover[i].group);
            if (inside) met[i] = true;
        }
        assert(clips <= 1U && (!inside || clips == 1U));
    }
    for (const auto& part : cover) assert(bounds->Contains(part.box) && map.Find(part.range)->box.Contains(part.box));
    // Every range in the answer has a chunk of the area, as long as the area
    // lies in the space that was looked at.
    if (!bounds) assert(cover.empty() && !cursor.First());
    const RangeBox seen{{kFirst, kFirst, area.dims == 2U ? 0 : kFirst}, {kLast, kLast, area.dims == 2U ? 0 : kLast}};
    if (bounds && seen.Contains(*bounds)) assert(std::ranges::all_of(met, [](bool value) { return value; }));
}

void RandomAreas() {
    Random random(490U);
    for (std::size_t round = 0U; round < 300U; ++round) {
        const auto dims = static_cast<std::uint8_t>(2U + random.Below(2U));
        const auto map = RandomMap(random, dims, random.Below(14U));
        // A table with three axes can use a map over two.
        const auto area_dims = static_cast<std::uint8_t>(dims == 2U && random.Below(3U) == 0U ? 3U : dims);
        const auto space = Space(area_dims);
        const auto leaves = map.Parts();
        for (const auto& coord : space) {
            const auto found = map.Find(coord);
            std::size_t owners = 0U;
            for (const auto& part : leaves)
                if (part.box.Contains(coord)) {
                    ++owners;
                    assert(part == found);
                }
            assert(owners == 1U);
        }
        const auto coordinate = [&] {
            ChunkCoord coord{random.Between(kFirst, kLast), random.Between(kFirst, kLast), 0};
            if (area_dims == 3U) coord.z = random.Between(kFirst, kLast);
            return coord;
        };
        for (std::size_t i = 0U; i < 6U; ++i) {
            auto first = coordinate();
            auto last = coordinate();
            if (first.x > last.x) std::swap(first.x, last.x);
            if (first.y > last.y) std::swap(first.y, last.y);
            if (first.z > last.z) std::swap(first.z, last.z);
            CheckCover(map, Area(area_dims, first, last), space);
            CheckCover(map, Ball(area_dims, coordinate(), random.Between(0, 6)), space);
            auto clipped = Ball(area_dims, coordinate(), random.Between(0, 6));
            clipped.within = {true, first, last};
            CheckCover(map, clipped, space);
        }

        auto parts = map.Parts();
        const auto expected = Sorted(parts);
        for (std::size_t i = parts.size(); i > 1U; --i) std::swap(parts[i - 1U], parts[random.Below(i)]);
        assert(Sorted(RangeMap::FromParts(dims, parts).Parts()) == expected);
        // Without one of several boxes there is a gap.
        if (parts.size() < 2U) continue;
        parts.pop_back();
        Refused("exactly once", [&] { (void)RangeMap::FromParts(dims, parts); });
    }
}

void AreaEdges() {
    const std::vector<RangeMapNode> nodes{Split(0U, kLowest + 1), Leaf(1U), Split(1U, kHighest), Leaf(2U), Leaf(3U)};
    const RangeMap map(2U, nodes);
    const auto ids = [&](const ChunkAreaSelector& area) {
        std::vector<RangeId> result;
        for (const auto& part : map.Cover(area)) result.push_back(part.range);
        return result;
    };
    const auto expect = [&](const ChunkAreaSelector& area, const std::vector<RangeId>& expected) { assert(ids(area) == expected); };
    const std::vector<RangeId> every{1U, 2U, 3U};
    expect(Area(2U, {kLowest, kLowest, 0}, {kHighest, kHighest, 0}), every);
    // The ball ends at x = lowest + 1.
    expect(Ball(2U, {0, 0, 0}, kHighest), {2U, 3U});
    expect(Ball(2U, {0, 0, 0}, kHighest - 1), {2U});
    expect(Ball(2U, {kLowest, kHighest, 0}, 0), {1U});
    // The closest chunk of one range has the distance sqrt(2).
    expect(Ball(2U, {kLowest, kHighest, 0}, 1), {1U, 3U});
    expect(Ball(2U, {kLowest, kHighest - 1, 0}, 1), {1U, 2U});
    expect(Ball(2U, {kLowest, kHighest - 1, 0}, 2), every);

    // WITHIN can leave a ball on one side of a border that the whole one crosses.
    const RangeMap halves(2U, std::vector<RangeMapNode>{Split(0U, 0), Leaf(1U), Leaf(2U)});
    auto ball = Ball(2U, {0, 0, 0}, 10);
    assert(halves.Cover(ball).size() == 2U);
    ball.within = {true, {5, 0, 0}, {9, 9, 0}};
    const auto one = halves.Cover(ball);
    const RangeBox kept{{5, 0, 0}, {9, 8, 0}};
    assert(one.size() == 1U && one[0].range == 2U && one[0].box == kept && AreaBounds(ball) == kept);
    // Or without a chunk.
    ball.within = {true, {9, 9, 0}, {20, 20, 0}};
    assert(halves.Cover(ball).empty() && !AreaBounds(ball));

    const auto bounds = AreaBounds(Ball(3U, {kHighest - 1, kLowest, 5}, 3));
    const RangeBox clipped{{kHighest - 4, kLowest, 2}, {kHighest, kLowest + 3, 8}};
    assert(bounds == clipped);
    const auto flat = AreaBounds(Ball(2U, {1, 2, 0}, 3));
    const RangeBox square{{-2, -1, 0}, {4, 5, 0}};
    assert(flat == square);
    Refused("must be >= 0", [] { (void)AreaBounds(Ball(2U, {0, 0, 0}, -1)); });
    Refused("reversed", [&] { (void)map.Cover(Area(2U, {1, 0, 0}, {0, 0, 0})); });
    const RangeMap solid(3U, 1U, Group(1U));
    Refused("fewer axes", [&] { (void)solid.Cover(Area(2U, {0, 0, 0}, {0, 0, 0})); });
}
}  // namespace

int main() {
    Boxes();
    Trees();
    LargestMap();
    Replacements();
    FromParts();
    RandomAreas();
    AreaEdges();
    std::cout << "range map tests passed\n";
    return 0;
}
