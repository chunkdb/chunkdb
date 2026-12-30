#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include "area_cursor.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::detail;
constexpr auto minimum = std::numeric_limits<std::int64_t>::min();
constexpr auto maximum = std::numeric_limits<std::int64_t>::max();
constexpr auto umaximum = std::numeric_limits<std::uint64_t>::max();

static_assert(AreaSquare(umaximum).high == umaximum - 1U && AreaSquare(umaximum).low == 1U);
static_assert(AreaSquare(UINT64_C(1) << 32U).high == 1U && AreaSquare(UINT64_C(1) << 32U).low == 0U);
static_assert(AreaSquareRoot(AreaSquare(umaximum), umaximum) == umaximum);
static_assert(AreaSquareRoot({umaximum, umaximum}, umaximum) == umaximum);

std::vector<ChunkCoord> Collect(const AreaCursor& cursor) {
    std::vector<ChunkCoord> values;
    for (auto next = cursor.First(); next; next = cursor.Next(*next)) {
        assert(cursor.Contains(*next));
        assert(values.empty() || values.back() < *next);
        assert(values.size() < 100000U);
        values.push_back(*next);
    }
    return values;
}

bool Add(std::int64_t center, std::int64_t offset, std::int64_t* result) {
    if ((offset < 0 && center < minimum - offset) || (offset > 0 && center > maximum - offset)) return false;
    *result = center + offset;
    return true;
}

std::vector<ChunkCoord> BallOracle(std::uint8_t dims, ChunkCoord center, std::int64_t radius) {
    std::vector<ChunkCoord> expected;
    for (auto dx = -radius; dx <= radius; ++dx) {
        for (auto dy = -radius; dy <= radius; ++dy) {
            for (auto dz = dims == 3U ? -radius : 0; dz <= (dims == 3U ? radius : 0); ++dz) {
                if (dx * dx + dy * dy + dz * dz > radius * radius) continue;
                ChunkCoord coord;
                if (Add(center.x, dx, &coord.x) && Add(center.y, dy, &coord.y) &&
                    (dims == 2U || Add(center.z, dz, &coord.z))) expected.push_back(coord);
            }
        }
    }
    return expected;
}

void ExactShapes() {
    for (const auto dims : {std::uint8_t{2}, std::uint8_t{3}}) {
        ChunkAreaSelector range{.dims = dims, .first = {-2, -1, dims == 3U ? -1 : 0}, .last = {1, 1, dims == 3U ? 2 : 0}};
        std::vector<ChunkCoord> expected;
        for (auto x = -2; x <= 1; ++x) for (auto y = -1; y <= 1; ++y)
            for (auto z = dims == 3U ? -1 : 0; z <= (dims == 3U ? 2 : 0); ++z) expected.push_back({x, y, z});
        assert(Collect(AreaCursor(range)) == expected);
        for (std::int64_t radius = 0; radius <= 9; ++radius) {
            ChunkAreaSelector ball{.dims = dims, .first = {-2, 3, dims == 3U ? -1 : 0}, .around = true, .radius = radius};
            assert(Collect(AreaCursor(ball)) == BallOracle(dims, ball.first, radius));
        }
        for (auto center : {ChunkCoord{minimum, minimum, minimum}, ChunkCoord{maximum, maximum, maximum},
                            ChunkCoord{minimum, maximum, minimum}}) {
            if (dims == 2U) center.z = 0;
            ChunkAreaSelector ball{.dims = dims, .first = center, .around = true, .radius = 2};
            assert(Collect(AreaCursor(ball)) == BallOracle(dims, center, 2));
        }
    }
}

void ExtremeProgress() {
    for (const auto dims : {std::uint8_t{2}, std::uint8_t{3}}) {
        const AreaCursor range({.dims = dims, .first = {minimum, minimum, dims == 3U ? minimum : 0},
            .last = {maximum, maximum, dims == 3U ? maximum : 0}});
        const auto next = range.Next({minimum, maximum, dims == 3U ? maximum : 0});
        assert(next && *next == (ChunkCoord{minimum + 1, minimum, dims == 3U ? minimum : 0}));
        assert(!range.Next({maximum, maximum, dims == 3U ? maximum : 0}));
        for (auto center : {ChunkCoord{}, ChunkCoord{minimum, minimum, minimum}, ChunkCoord{maximum, maximum, maximum}}) {
            if (dims == 2U) center.z = 0;
            const AreaCursor ball({.dims = dims, .first = center, .around = true, .radius = maximum});
            auto current = *ball.First();
            for (unsigned count = 0U; count < 128U; ++count) {
                assert(ball.Contains(current));
                const auto following = ball.Next(current);
                assert(following && current < *following);
                current = *following;
            }
            const ChunkCoord last = center.x == 0 ? ChunkCoord{maximum, 0, 0} : center.x == minimum
                ? ChunkCoord{-1, minimum, dims == 3U ? minimum : 0}
                : ChunkCoord{maximum, maximum, dims == 3U ? maximum : 0};
            assert(ball.Contains(last) && !ball.Next(last));
        }
    }
}

void InvalidSelectors() {
    const auto reject = [](ChunkAreaSelector selector) {
        bool refused = false;
        try { (void)AreaCursor(selector); }
        catch (const std::invalid_argument&) { refused = true; }
        assert(refused);
    };
    reject({.dims = 1U});
    reject({.dims = 2U, .first = {0, 0, 1}});
    reject({.dims = 3U, .first = {0, 0, 1}, .last = {0, 0, 0}});
    reject({.around = true, .radius = -1});
    reject({.around = true, .radius = 1, .within = {.given = true, .first = {1, 0}, .last = {0, 0}}});
    reject({.around = true, .radius = 1, .within = {.given = true, .first = {0, 1}, .last = {0, 0}}});
    reject({.around = true, .radius = 1, .within = {.given = true, .first = {0, 0, 0}, .last = {0, 0, 1}}});
    reject({.dims = 3U, .around = true, .radius = 1, .within = {.given = true, .first = {0, 0, 1}, .last = {0, 0, 0}}});
    reject({.first = {}, .last = {1, 1}, .within = {.given = true, .first = {}, .last = {1, 1}}});
    const AreaCursor ball({.around = true, .radius = 1});
    bool refused = false;
    try { (void)ball.Next({1, 1}); }
    catch (const std::invalid_argument&) { refused = true; }
    assert(refused);
    const AreaCursor ball3({.dims = 3U, .around = true, .radius = 1});
    assert(ball3.Contains({0, 0, 1}) && ball3.Contains({-1, 0, 0}));
    for (const auto coord : {ChunkCoord{1, 0, 1}, ChunkCoord{0, 1, 1}}) {
        assert(!ball3.Contains(coord));
        refused = false;
        try { (void)ball3.Next(coord); }
        catch (const std::invalid_argument&) { refused = true; }
        assert(refused);
    }
    const AreaCursor wide({.dims = 3U, .around = true, .radius = maximum});
    assert(wide.Contains({maximum, 0, 0}) && wide.Contains({0, 0, maximum}));
    assert(!wide.Contains({maximum, 1, 0}) && !wide.Contains({0, maximum, 1}) &&
        !wide.Contains({maximum, maximum, maximum}));
    const AreaCursor clipped({.dims = 3U, .first = {minimum, minimum, minimum}, .around = true, .radius = maximum});
    assert(clipped.Contains({-1, minimum, minimum}));
    assert(!clipped.Contains({-1, minimum + 1, minimum}));
}

void ExactCountAdmission() {
    for (const auto dims : {std::uint8_t{2}, std::uint8_t{3}}) {
        const ChunkAreaSelector range{.dims = dims, .first = {-2, -1, dims == 3U ? -1 : 0},
            .last = {1, 1, dims == 3U ? 2 : 0}};
        const auto count = dims == 3U ? 48U : 12U;
        assert(!AreaRequestedExceeds(range, count));
        assert(AreaRequestedExceeds(range, count - 1U));
        assert(AreaRequestedExceeds(range, 0U));
        for (std::int64_t radius = 0; radius <= 9; ++radius) {
            const ChunkAreaSelector ball{.dims = dims, .first = {}, .around = true, .radius = radius};
            const auto cells = BallOracle(dims, {}, radius).size();
            assert(!AreaRequestedExceeds(ball, cells));
            assert(AreaRequestedExceeds(ball, cells - 1U));
            auto clipped = ball;
            clipped.first = {minimum, maximum, dims == 3U ? minimum : 0};
            assert(!AreaRequestedExceeds(clipped, cells));
            assert(AreaRequestedExceeds(clipped, cells - 1U));
        }
        assert(AreaRequestedExceeds({.dims = dims, .first = {}, .around = true, .radius = maximum}, 4096U));
        assert(AreaRequestedExceeds({.dims = dims, .first = {minimum, minimum, dims == 3U ? minimum : 0},
            .last = {maximum, maximum, dims == 3U ? maximum : 0}}, umaximum));
    }
    assert(!AreaRequestedExceeds({.first = {minimum, 0}, .last = {maximum - 1, 0}}, umaximum));
    assert(AreaRequestedExceeds({.first = {minimum, 0}, .last = {maximum, 0}}, umaximum));
}

// FirstAfter is the first enumerated cell after any key, inside or outside
// the area, and SegmentEnd the last cell of the same y (2D) or z (3D) column.
void SeeksMatchEnumeration() {
    const std::vector<ChunkAreaSelector> areas{
        {.dims = 2U, .first = {-2, 1, 0}, .last = {1, 3, 0}},
        {.dims = 2U, .first = {0, 0, 0}, .around = true, .radius = 2},
        {.dims = 3U, .first = {-1, 0, -1}, .last = {1, 2, 0}},
        {.dims = 3U, .first = {1, -1, 0}, .around = true, .radius = 2},
        {.dims = 2U, .first = {maximum - 1, maximum - 1, 0}, .last = {maximum, maximum, 0}},
    };
    for (const auto& area : areas) {
        const AreaCursor cursor(area);
        const auto cells = Collect(cursor);
        std::vector<std::int64_t> axis, depth;
        if (area.first.x > maximum - 8) {
            for (std::int64_t value = maximum - 4;; ++value) {
                axis.push_back(value);
                if (value == maximum) break;
            }
        } else {
            for (std::int64_t value = -5; value <= 4; ++value) axis.push_back(value);
        }
        for (std::int64_t value = area.dims == 3U ? -4 : -1; value <= (area.dims == 3U ? 4 : 1); ++value)
            depth.push_back(value);
        const auto keys = [&](auto&& visit) {
            for (const auto x : axis)
                for (const auto y : axis)
                    for (const auto z : depth) visit(ChunkCoord{x, y, z});
        };
        ChunkCoord found;
        assert(cursor.FirstAfter(false, {}, &found) && found == cells.front());
        keys([&](const ChunkCoord& key) {
            const auto next = std::upper_bound(cells.begin(), cells.end(), key);
            const bool has = cursor.FirstAfter(true, key, &found);
            assert(has == (next != cells.end()));
            if (has) assert(found == *next);
        });
        for (auto at = cells.begin(); at != cells.end(); ++at) {
            auto last = at;
            while (std::next(last) != cells.end() && std::next(last)->x == at->x &&
                   (area.dims == 2U || std::next(last)->y == at->y))
                ++last;
            assert(cursor.SegmentEnd(*at) == *last);
        }
    }
}

// WITHIN keeps the cells of the ball inside its box, and the cursor knows the
// first, the next and the last of them without a search.
void CheckClip(const ChunkAreaSelector& area) {
    std::vector<ChunkCoord> cells;
    for (const auto& cell : BallOracle(area.dims, area.first, area.radius)) {
        const auto& [given, low, high] = area.within;
        if (given && cell.x >= low.x && cell.x <= high.x && cell.y >= low.y && cell.y <= high.y && cell.z >= low.z &&
            cell.z <= high.z) cells.push_back(cell);
    }
    const AreaCursor cursor(area);
    const auto collected = Collect(cursor);
    assert(collected == cells);
    assert(!AreaRequestedExceeds(area, cells.size()));
    if (cells.empty()) {
        assert(!cursor.First() && !cursor.Bounds() && !cursor.Contains(area.first) && !cursor.After(area.first));
        assert(!AreaRequestedExceeds(area, 0U));
        return;
    }
    assert(AreaRequestedExceeds(area, cells.size() - 1U));
    ChunkCoord low = cells.front(), high = cells.front();
    for (const auto& cell : cells) {
        low = {std::min(low.x, cell.x), std::min(low.y, cell.y), std::min(low.z, cell.z)};
        high = {std::max(high.x, cell.x), std::max(high.y, cell.y), std::max(high.z, cell.z)};
    }
    const auto bounds = cursor.Bounds();
    assert(bounds && bounds->first == low && bounds->second == high);
    // From every cell of the ball, also from those that WITHIN takes away.
    for (const auto& key : BallOracle(area.dims, area.first, area.radius)) {
        const auto next = std::upper_bound(cells.begin(), cells.end(), key);
        const auto found = cursor.After(key);
        assert(found.has_value() == (next != cells.end()) && (!found || *found == *next));
        assert(cursor.Contains(key) == std::binary_search(cells.begin(), cells.end(), key));
    }
    for (std::size_t at = 0U; at < cells.size(); ++at) {
        auto last = at;
        while (last + 1U < cells.size() && cells[last + 1U].x == cells[at].x &&
               (area.dims == 2U || cells[last + 1U].y == cells[at].y))
            ++last;
        assert(cursor.SegmentEnd(cells[at]) == cells[last]);
    }
}

void ClippedBalls() {
    const std::vector<std::pair<std::int64_t, std::int64_t>> sides{{minimum, maximum}, {minimum, -1}, {0, maximum}, {-2, 1}, {2, 2}, {3, 9}};
    for (std::int64_t radius = 0; radius <= 4; ++radius)
        for (const auto& x : sides)
            for (const auto& y : sides) {
                CheckClip({.dims = 2U, .first = {}, .around = true, .radius = radius,
                    .within = {.given = true, .first = {x.first, y.first}, .last = {x.second, y.second}}});
                for (const auto& z : sides)
                    CheckClip({.dims = 3U, .first = {}, .around = true, .radius = radius,
                        .within = {.given = true, .first = {x.first, y.first, z.first}, .last = {x.second, y.second, z.second}}});
            }
    // The same at both ends of the coordinates.
    const std::vector<std::pair<std::int64_t, std::int64_t>> low_sides{{minimum, maximum}, {minimum, minimum}, {minimum + 1, minimum + 2}, {maximum, maximum}};
    const std::vector<std::pair<std::int64_t, std::int64_t>> high_sides{{minimum, maximum}, {maximum, maximum}, {maximum - 2, maximum - 1}, {minimum, minimum}};
    for (std::int64_t radius = 0; radius <= 3; ++radius)
        for (const auto& x : low_sides)
            for (const auto& y : high_sides) {
                CheckClip({.dims = 2U, .first = {minimum + 1, maximum}, .around = true, .radius = radius,
                    .within = {.given = true, .first = {x.first, y.first}, .last = {x.second, y.second}}});
                for (const auto& z : low_sides)
                    CheckClip({.dims = 3U, .first = {minimum + 1, maximum, minimum}, .around = true, .radius = radius,
                        .within = {.given = true, .first = {x.first, y.first, z.first}, .last = {x.second, y.second, z.second}}});
            }
}

void ClipsOfTheLargestBall() {
    const auto cells = [](ChunkCoord center, ChunkCoord first, ChunkCoord last) {
        const ChunkAreaSelector area{.dims = 3U, .first = center, .around = true, .radius = maximum,
            .within = {.given = true, .first = first, .last = last}};
        auto found = Collect(AreaCursor(area));
        assert(!AreaRequestedExceeds(area, found.size()));
        return found;
    };
    // The surface touches this side of the space in one cell.
    auto found = cells({}, {maximum, -5, -5}, {maximum, 5, 5});
    assert(found.size() == 1U && found.front() == (ChunkCoord{maximum, 0, 0}));
    found = cells({}, {maximum, 1, -5}, {maximum, 5, 5});
    assert(found.empty());
    found = cells({minimum, minimum, minimum}, {-2, minimum, minimum}, {maximum, minimum, minimum});
    assert(found.size() == 2U && found.front() == (ChunkCoord{-2, minimum, minimum}) && found.back() == (ChunkCoord{-1, minimum, minimum}));
    found = cells({minimum, minimum, minimum}, {0, minimum, minimum}, {maximum, maximum, maximum});
    assert(found.empty());
    // No two cells are further apart.
    found = cells({minimum, minimum, minimum}, {maximum, maximum, maximum}, {maximum, maximum, maximum});
    assert(found.empty());
    // One corner deep inside, far below the limit of what a walk could visit.
    found = cells({}, {7, 7, 7}, {8, 8, 8});
    assert(found.size() == 8U);
}

}  // namespace

int main() {
    ExactShapes();
    ExtremeProgress();
    InvalidSelectors();
    ExactCountAdmission();
    SeeksMatchEnumeration();
    ClippedBalls();
    ClipsOfTheLargestBall();
}
