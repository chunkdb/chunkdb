#pragma once

#include <algorithm>
#include <bit>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>

#include "chunkdb/area_selector.hpp"

namespace chunkdb::detail {

struct AreaWide {
    std::uint64_t high = 0U;
    std::uint64_t low = 0U;
};

inline constexpr bool AreaLessEqual(AreaWide first, AreaWide second) noexcept {
    return first.high < second.high || (first.high == second.high && first.low <= second.low);
}

inline constexpr AreaWide AreaSquare(std::uint64_t value) noexcept {
    const auto low = value & UINT64_C(0xffffffff);
    const auto high = value >> 32U;
    const auto middle = low * high;
    AreaWide result{high * high, low * low};
    for (unsigned i = 0U; i < 2U; ++i) {
        const auto previous = result.low;
        result.low += middle << 32U;
        result.high += (middle >> 32U) + (result.low < previous ? 1U : 0U);
    }
    return result;
}

inline constexpr AreaWide AreaAdd(AreaWide first, AreaWide second) noexcept {
    const auto low = first.low + second.low;
    return {first.high + second.high + (low < first.low ? 1U : 0U), low};
}

inline constexpr AreaWide AreaSubtract(AreaWide first, AreaWide second) noexcept {
    return {first.high - second.high - (first.low < second.low ? 1U : 0U), first.low - second.low};
}

inline constexpr std::uint64_t AreaSquareRoot(AreaWide value, std::uint64_t upper) noexcept {
    std::uint64_t lower = 0U;
    while (lower < upper) {
        const auto difference = upper - lower;
        const auto middle = lower + difference / 2U + difference % 2U;
        if (AreaLessEqual(AreaSquare(middle), value)) lower = middle;
        else upper = middle - 1U;
    }
    return lower;
}

inline constexpr std::uint64_t AreaDistance(std::int64_t first, std::int64_t second) noexcept {
    return first < second ? static_cast<std::uint64_t>(second) - static_cast<std::uint64_t>(first)
                          : static_cast<std::uint64_t>(first) - static_cast<std::uint64_t>(second);
}

inline constexpr std::int64_t AreaAddClipped(std::int64_t center, std::uint64_t distance) noexcept {
    constexpr auto maximum = std::numeric_limits<std::int64_t>::max();
    if (distance > static_cast<std::uint64_t>(maximum) - static_cast<std::uint64_t>(center)) return maximum;
    return std::bit_cast<std::int64_t>(static_cast<std::uint64_t>(center) + distance);
}

inline constexpr std::int64_t AreaSubtractClipped(std::int64_t center, std::uint64_t distance) noexcept {
    constexpr auto minimum = std::numeric_limits<std::int64_t>::min();
    if (distance > static_cast<std::uint64_t>(center) - static_cast<std::uint64_t>(minimum)) return minimum;
    return std::bit_cast<std::int64_t>(static_cast<std::uint64_t>(center) - distance);
}

// How far `value` lies outside `first` to `last`.
inline constexpr std::uint64_t AreaGap(std::int64_t value, std::int64_t first, std::int64_t last) noexcept {
    return value < first ? AreaDistance(value, first) : value > last ? AreaDistance(last, value) : 0U;
}

// Every next cell is computed directly from row bounds, including at int64 edges.
class AreaCursor {
  public:
    explicit AreaCursor(ChunkAreaSelector selector) : selector_(selector) {
        const auto& within = selector_.within;
        if (selector_.dims != 2U && selector_.dims != 3U)
            throw std::invalid_argument("area dimensions must be two or three");
        if (selector_.dims == 2U && (selector_.first.z != 0 || (!selector_.around && selector_.last.z != 0) ||
                (within.given && (within.first.z != 0 || within.last.z != 0))))
            throw std::invalid_argument("two-dimensional area has an inactive coordinate");
        if (!selector_.around) {
            if (within.given) throw std::invalid_argument("WITHIN needs an area with a radius");
            if (selector_.first.x > selector_.last.x || selector_.first.y > selector_.last.y ||
                (selector_.dims == 3U && selector_.first.z > selector_.last.z))
                throw std::invalid_argument("chunk range corners are reversed");
            low_ = selector_.first;
            high_ = selector_.last;
            return;
        }
        if (selector_.radius < 0) throw std::invalid_argument("chunk radius must be >= 0");
        if (within.given && (within.first.x > within.last.x || within.first.y > within.last.y ||
                (selector_.dims == 3U && within.first.z > within.last.z)))
            throw std::invalid_argument("WITHIN corners are reversed");
        radius_ = static_cast<std::uint64_t>(selector_.radius);
        radius_squared_ = AreaSquare(radius_);
        const auto& center = selector_.first;
        if (within.given) {
            Clip(center, within);
            return;
        }
        low_ = {AreaSubtractClipped(center.x, radius_), AreaSubtractClipped(center.y, radius_),
            selector_.dims == 3U ? AreaSubtractClipped(center.z, radius_) : 0};
        high_ = {AreaAddClipped(center.x, radius_), AreaAddClipped(center.y, radius_),
            selector_.dims == 3U ? AreaAddClipped(center.z, radius_) : 0};
    }

    // The smallest box around the cells; nothing when WITHIN leaves none.
    [[nodiscard]] std::optional<std::pair<ChunkCoord, ChunkCoord>> Bounds() const noexcept {
        if (empty_) return std::nullopt;
        return std::pair{low_, high_};
    }

    [[nodiscard]] bool Contains(const ChunkCoord& coord) const noexcept {
        if (empty_ || coord.x < low_.x || coord.x > high_.x || coord.y < low_.y || coord.y > high_.y ||
            coord.z < low_.z || coord.z > high_.z) return false;
        if (!selector_.around) return true;
        // Within the bounds no distance is above the radius.
        const auto dx = AreaDistance(coord.x, selector_.first.x);
        const auto dy = AreaDistance(coord.y, selector_.first.y);
        const auto dz = AreaDistance(coord.z, selector_.first.z);
        return AreaLessEqual(AreaAdd(AreaAdd(AreaSquare(dx), AreaSquare(dy)), AreaSquare(dz)), radius_squared_);
    }

    [[nodiscard]] std::optional<ChunkCoord> First() const noexcept { return After(std::nullopt); }

    [[nodiscard]] std::optional<ChunkCoord> Next(ChunkCoord current) const {
        if (!Contains(current)) throw std::invalid_argument("area cursor is outside its selector");
        if (selector_.dims == 3U && current.z < ZBounds(current.x, current.y).second) {
            ++current.z;
            return current;
        }
        if (current.y < YBounds(current.x).second) {
            ++current.y;
            current.z = selector_.dims == 3U ? ZBounds(current.x, current.y).first : 0;
            return current;
        }
        if (current.x == high_.x) return std::nullopt;
        ++current.x;
        current.y = YBounds(current.x).first;
        current.z = selector_.dims == 3U ? ZBounds(current.x, current.y).first : 0;
        return current;
    }

    // The first cell after `key`, which can lie outside the area, or the first
    // cell without a key.
    [[nodiscard]] std::optional<ChunkCoord> After(const std::optional<ChunkCoord>& key) const noexcept {
        ChunkCoord cell{};
        if (!FirstAfter(key.has_value(), key.value_or(ChunkCoord{}), &cell)) return std::nullopt;
        return cell;
    }

    // The first cell after `key` in ascending x, y, z order, or the first
    // cell without `has_key`; false when the area has none.
    [[nodiscard]] bool FirstAfter(bool has_key, const ChunkCoord& key, ChunkCoord* cell) const noexcept {
        if (empty_) return false;
        if (!has_key || key.x < low_.x) return StartColumn(low_.x, YBounds(low_.x).first, cell);
        if (key.x > high_.x) return false;
        const auto [y_first, y_last] = YBounds(key.x);
        if (key.y < y_first) return StartColumn(key.x, y_first, cell);
        if (key.y <= y_last) {
            if (selector_.dims == 3U) {
                const auto [z_first, z_last] = ZBounds(key.x, key.y);
                if (key.z < z_first) {
                    *cell = {key.x, key.y, z_first};
                    return true;
                }
                if (key.z < z_last) {
                    *cell = {key.x, key.y, key.z + 1};
                    return true;
                }
            } else if (key.z < 0) {
                *cell = {key.x, key.y, 0};
                return true;
            }
            if (key.y < y_last) return StartColumn(key.x, key.y + 1, cell);
        }
        if (key.x == high_.x) return false;
        return StartColumn(key.x + 1, YBounds(key.x + 1).first, cell);
    }

    // The last cell of the run of consecutive cells `cell` starts or is in:
    // the end of its y column in two dimensions, of its z column in three.
    [[nodiscard]] ChunkCoord SegmentEnd(const ChunkCoord& cell) const noexcept {
        if (selector_.dims == 3U) return {cell.x, cell.y, ZBounds(cell.x, cell.y).second};
        return {cell.x, YBounds(cell.x).second, 0};
    }

  private:
    // Moves the bounds of the ball to the cells inside `within`. The gaps are
    // the way from the center to the nearest cell of that box. A plane of the
    // box holds a selected cell exactly if the nearest cell on it is one, so
    // every x between the bounds has a cell, and so has every y of such an x.
    void Clip(const ChunkCoord& center, const ChunkAreaClip& within) noexcept {
        const auto gap_x = AreaGap(center.x, within.first.x, within.last.x);
        const auto gap_y = AreaGap(center.y, within.first.y, within.last.y);
        const auto gap_z = AreaGap(center.z, within.first.z, within.last.z);
        const auto x = AreaSquare(gap_x);
        const auto y = AreaSquare(gap_y);
        const auto z = AreaSquare(gap_z);
        // A sum of three squares fits only while no gap is above the radius.
        empty_ = gap_x > radius_ || gap_y > radius_ || gap_z > radius_ ||
            !AreaLessEqual(AreaAdd(AreaAdd(x, y), z), radius_squared_);
        if (empty_) return;
        gap_z_squared_ = z;
        const auto reach_x = Reach(AreaAdd(y, z));
        const auto reach_y = Reach(AreaAdd(x, z));
        const auto reach_z = Reach(AreaAdd(x, y));
        low_ = {std::max(within.first.x, AreaSubtractClipped(center.x, reach_x)),
            std::max(within.first.y, AreaSubtractClipped(center.y, reach_y)),
            std::max(within.first.z, AreaSubtractClipped(center.z, reach_z))};
        high_ = {std::min(within.last.x, AreaAddClipped(center.x, reach_x)),
            std::min(within.last.y, AreaAddClipped(center.y, reach_y)),
            std::min(within.last.z, AreaAddClipped(center.z, reach_z))};
    }

    // The longest way on one axis that the squares of the others leave.
    [[nodiscard]] std::uint64_t Reach(AreaWide used) const noexcept {
        return AreaSquareRoot(AreaSubtract(radius_squared_, used), radius_);
    }

    [[nodiscard]] bool StartColumn(std::int64_t x, std::int64_t y, ChunkCoord* cell) const noexcept {
        *cell = {x, y, selector_.dims == 3U ? ZBounds(x, y).first : 0};
        return true;
    }

    [[nodiscard]] std::pair<std::int64_t, std::int64_t> YBounds(std::int64_t x) const noexcept {
        if (!selector_.around) return {low_.y, high_.y};
        const auto& center = selector_.first;
        const auto reach = Reach(AreaAdd(AreaSquare(AreaDistance(x, center.x)), gap_z_squared_));
        return {std::max(low_.y, AreaSubtractClipped(center.y, reach)), std::min(high_.y, AreaAddClipped(center.y, reach))};
    }

    [[nodiscard]] std::pair<std::int64_t, std::int64_t> ZBounds(std::int64_t x, std::int64_t y) const noexcept {
        if (!selector_.around) return {low_.z, high_.z};
        const auto& center = selector_.first;
        const auto reach = Reach(AreaAdd(AreaSquare(AreaDistance(x, center.x)), AreaSquare(AreaDistance(y, center.y))));
        return {std::max(low_.z, AreaSubtractClipped(center.z, reach)), std::min(high_.z, AreaAddClipped(center.z, reach))};
    }

    ChunkAreaSelector selector_;
    std::uint64_t radius_ = 0U;
    AreaWide radius_squared_{};
    // Of the way along z from the center to WITHIN.
    AreaWide gap_z_squared_{};
    // The smallest box around the cells.
    ChunkCoord low_{};
    ChunkCoord high_{};
    bool empty_ = false;
};

inline bool AreaRequestedExceeds(ChunkAreaSelector selector, std::uint64_t limit) {
    (void)AreaCursor(selector);
    if (!selector.around) {
        const std::uint64_t spans[]{AreaDistance(selector.first.x, selector.last.x),
            AreaDistance(selector.first.y, selector.last.y), AreaDistance(selector.first.z, selector.last.z)};
        std::uint64_t count = 1U;
        for (std::uint8_t axis = 0U; axis < selector.dims; ++axis) {
            if (spans[axis] >= limit || count > limit / (spans[axis] + 1U)) return true;
            count *= spans[axis] + 1U;
        }
        return false;
    }
    if (!selector.within.given) {
        // An inscribed cube rejects enormous balls before visiting any cell.
        const auto side = 2U * (static_cast<std::uint64_t>(selector.radius) / selector.dims) + 1U;
        std::uint64_t cube = 1U;
        for (std::uint8_t axis = 0U; axis < selector.dims; ++axis) {
            if (cube > limit / side) return true;
            cube *= side;
        }
        // Unpaged admission retains the full selector count before domain clipping.
        selector.first = {};
    }
    // WITHIN names the cells, so only they count. The walk ends at the limit.
    const AreaCursor entire(selector);
    std::uint64_t count = 0U;
    for (auto current = entire.First(); current; current = entire.Next(*current)) {
        if (count == limit) return true;
        ++count;
    }
    return false;
}

}  // namespace chunkdb::detail
