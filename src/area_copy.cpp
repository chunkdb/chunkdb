#include "area_copy.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "area_cursor.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "statement_control.hpp"

namespace chunkdb {

namespace {

constexpr std::size_t kBlocksPerCheck = 1024U;

// Blocks of one axis of a source chunk that one target chunk takes.
struct AxisPart {
    std::int64_t chunk = 0;
    std::uint32_t from = 0U;
    std::uint32_t to = 0U;
    std::uint32_t size = 0U;
};

struct AxisRange {
    std::int64_t first = 0;
    std::int64_t last = 0;
};

[[noreturn]] void OutsideCoordinates() {
    throw std::out_of_range("a block of the copy lies outside the 64-bit coordinate range");
}

[[nodiscard]] std::array<std::uint32_t, 3> Sides(const Geometry& geometry) {
    const auto& config = geometry.config();
    return {config.chunk_width_blocks, config.chunk_height_blocks, geometry.dims() == 3U ? config.chunk_depth_blocks : 1U};
}

[[nodiscard]] std::array<std::int64_t, 3> Axes(const ChunkCoord& coord) { return {coord.x, coord.y, coord.z}; }

// The place of `block` in chunk `chunk`, which holds it. The first block of the
// chunk can lie below int64, so the difference is taken modulo 2^64.
[[nodiscard]] std::uint32_t LocalOn(std::int64_t block, std::int64_t chunk, std::uint32_t width) {
    return static_cast<std::uint32_t>(
        static_cast<std::uint64_t>(block) - static_cast<std::uint64_t>(chunk) * static_cast<std::uint64_t>(width));
}

// AREA AROUND would lose the part of its box outside int64, and with it the
// corner that AT places. WITHIN changes neither, so that the parts of a divided
// copy land where the whole one does.
void RequireWholeBall(const ChunkAreaSelector& area) {
    if (!area.around) return;
    const auto radius = static_cast<std::uint64_t>(area.radius);
    constexpr auto lowest = std::numeric_limits<std::int64_t>::min();
    constexpr auto highest = std::numeric_limits<std::int64_t>::max();
    const std::array<std::int64_t, 3> center{area.first.x, area.first.y, area.first.z};
    for (std::size_t axis = 0U; axis < area.dims; ++axis)
        if (radius > detail::AreaDistance(lowest, center[axis]) || radius > detail::AreaDistance(center[axis], highest))
            OutsideCoordinates();
}

// The lowest corner of the selection's box in block coordinates, before WITHIN.
[[nodiscard]] ChunkCoord LowestBlock(const Geometry& geometry, const AreaSelection& selection) {
    if (selection.blocks) return selection.blocks->first;
    auto chunk = selection.chunks.first;
    if (selection.chunks.around) {
        const auto radius = static_cast<std::uint64_t>(selection.chunks.radius);
        chunk.x = detail::AreaSubtractClipped(chunk.x, radius);
        chunk.y = detail::AreaSubtractClipped(chunk.y, radius);
        if (geometry.dims() == 3U) chunk.z = detail::AreaSubtractClipped(chunk.z, radius);
    }
    const auto block = LookupBlockPoint(geometry, chunk, 0U);
    if (!block) OutsideCoordinates();
    return *block;
}

// Splits what the selection holds of source chunk `chunk` on one axis at the
// borders of the target chunks. Block `origin` goes to block `at`.
[[nodiscard]] std::vector<AxisPart> SplitAxis(std::int64_t chunk, std::uint32_t width, std::uint32_t target_width,
    const std::optional<AxisRange>& clip, std::int64_t origin, std::int64_t at) {
    const auto first = BlockCoordinate(chunk, width, 0U);
    const auto last = BlockCoordinate(chunk, width, width - 1U);
    if (!clip && (!first || !last)) OutsideCoordinates();
    // A box is within int64, also in a chunk that is not.
    const auto low = !clip ? *first : first ? std::max(*first, clip->first) : clip->first;
    const auto high = !clip ? *last : last ? std::min(*last, clip->last) : clip->last;
    constexpr auto highest = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    if (detail::AreaDistance(origin, high) > highest - static_cast<std::uint64_t>(at)) OutsideCoordinates();
    auto block = std::bit_cast<std::int64_t>(static_cast<std::uint64_t>(at) + detail::AreaDistance(origin, low));
    auto from = LocalOn(low, chunk, width);
    auto left = static_cast<std::uint32_t>(detail::AreaDistance(low, high)) + 1U;
    std::vector<AxisPart> parts;
    for (;;) {
        AxisPart part{.chunk = FloorDiv(block, target_width), .from = from};
        part.to = LocalOn(block, part.chunk, target_width);
        part.size = std::min(left, target_width - part.to);
        parts.push_back(part);
        left -= part.size;
        if (left == 0U) return parts;
        from += part.size;
        block += part.size;
    }
}

// Copies `count` bits between arrays that can start at different bits of a byte.
void CopyBits(const std::uint8_t* from, std::size_t from_bit, std::uint8_t* to, std::size_t to_bit, std::size_t count) {
    if (from_bit % 8U == 0U && to_bit % 8U == 0U) {
        const auto bytes = count / 8U;
        if (bytes != 0U) std::memcpy(to + to_bit / 8U, from + from_bit / 8U, bytes);
        from_bit += bytes * 8U;
        to_bit += bytes * 8U;
        count -= bytes * 8U;
    }
    while (count != 0U) {
        const auto shift = static_cast<unsigned>(from_bit % 8U);
        const auto offset = static_cast<unsigned>(to_bit % 8U);
        const auto size = static_cast<unsigned>(std::min<std::size_t>(count, 8U - std::max(shift, offset)));
        const auto mask = (1U << size) - 1U;
        const auto bits = (static_cast<unsigned>(from[from_bit / 8U]) >> shift) & mask;
        auto& byte = to[to_bit / 8U];
        byte = static_cast<std::uint8_t>((static_cast<unsigned>(byte) & ~(mask << offset)) | (bits << offset));
        from_bit += size;
        to_bit += size;
        count -= size;
    }
}

[[noreturn]] void RefuseNull(const std::string& column) {
    throw std::invalid_argument("a copied block holds NULL in column " + column + ", which cannot be NULL in the target table");
}

[[noreturn]] void Incompatible(const std::string& column, const std::string& problem) {
    throw TableArgumentError("incompatible_columns", "column " + column + " " + problem);
}

}  // namespace

AreaCopy::AreaCopy(const Geometry& source, const Geometry& target, const AreaSelection& selection,
    const AreaCopyOptions& options, BlockFilter* filter)
    : source_(source), target_(target), options_(options), filter_(filter), box_(selection.blocks) {
    PairColumns();
    const detail::AreaCursor cells(selection.chunks);
    RequireWholeBall(selection.chunks);
    const auto origin = Axes(LowestBlock(source, selection));
    const auto at = Axes(options.at);
    const auto widths = Sides(source);
    const auto target_widths = Sides(target);
    for (auto coord = cells.First(); coord; coord = cells.Next(*coord)) {
        CheckStatementCancellation();
        sources_.push_back(*coord);
        const auto chunk = Axes(*coord);
        std::array<std::vector<AxisPart>, 3> parts;
        for (std::size_t axis = 0U; axis < 3U; ++axis) {
            const auto clip = box_
                ? std::optional(AxisRange{.first = Axes(box_->first)[axis], .last = Axes(box_->last)[axis]}) : std::nullopt;
            parts[axis] = SplitAxis(chunk[axis], widths[axis], target_widths[axis], clip, origin[axis], at[axis]);
        }
        for (const auto& x : parts[0])
            for (const auto& y : parts[1])
                for (const auto& z : parts[2])
                    AddTarget({x.chunk, y.chunk, z.chunk}).pieces.push_back(Piece{.source = *coord,
                        .from = {x.from, y.from, z.from}, .to = {x.to, y.to, z.to}, .size = {x.size, y.size, z.size}});
        if (options_.move) AddTarget(*coord).source = true;
    }
}

void AreaCopy::PairColumns() {
    const auto& from = source_.layout();
    const auto& to = target_.layout();
    times_ = to.commit_time_columns().size();
    for (const auto& column : from.schema().columns) {
        const auto index = to.FindColumn(column.name);
        if (index == std::string_view::npos) Incompatible(column.name, "is missing in the target table");
        const auto& pair = to.schema().columns[index];
        if (pair.type != column.type)
            Incompatible(column.name, "is " + ColumnTypeName(column.type) + " in the source table and " +
                ColumnTypeName(pair.type) + " in the target table");
    }
    for (std::size_t index = 0U; index < to.schema().columns.size(); ++index) {
        const auto& column = to.schema().columns[index];
        const auto* fixed = to.FixedColumnAt(index);
        if (fixed == nullptr) target_vars_.push_back(column.id);
        const auto pair = from.FindColumn(column.name);
        // A DEFAULT COMMIT_TIME column says when its block changed in its own
        // table, so the commit stamps it as in any other write.
        if (pair == std::string_view::npos || column.default_commit_time) {
            if (pair == std::string_view::npos && column.required)
                Incompatible(column.name, "is REQUIRED in the target table and missing in the source table");
            // An empty value that cannot be NULL is stored as no entry.
            if (column.has_default && (fixed != nullptr || column.nullable || !column.default_value.empty()))
                defaults_.push_back({.fixed = fixed, .column_id = column.id, .value = column.default_value});
            continue;
        }
        const auto& given = from.schema().columns[pair];
        if (fixed != nullptr) fixed_.push_back({.from = from.FixedColumnAt(pair), .to = fixed, .name = column.name});
        else vars_.push_back({.from = given.id, .to = column.id, .from_nullable = given.nullable,
            .to_nullable = column.nullable, .name = column.name});
    }
}

AreaCopy::Target& AreaCopy::AddTarget(const ChunkCoord& coord) {
    const auto found = targets_.find(coord);
    if (found != targets_.end()) return found->second;
    if (targets_.size() == options_.max_targets)
        throw std::invalid_argument(std::string(options_.move ? "MOVE" : "COPY") + " writes at most " +
            std::to_string(options_.max_targets) + " chunks");
    return targets_[coord];
}

std::vector<ChunkCoord> AreaCopy::Targets() const {
    std::vector<ChunkCoord> coords;
    coords.reserve(targets_.size());
    for (const auto& [coord, target] : targets_) coords.push_back(coord);
    return coords;
}

// Pieces are within the box, but a move also empties the chunks it reads.
bool AreaCopy::OwnSelection() const noexcept { return filter_ != nullptr || (options_.move && box_.has_value()); }

std::size_t AreaCopy::LoadedBytes() const noexcept { return OwnSelection() ? ChunkPresenceBitmapBytes(source_) : 0U; }

void AreaCopy::Load(const ChunkCoord& coord, const CopiedChunk& chunk) {
    auto& source = loaded_[coord];
    source.chunk = chunk;
    source.selected = chunk.presence;
    if (!OwnSelection()) return;
    source.own.assign(chunk.presence.begin(), chunk.presence.end());
    // WHERE reads only blocks of the selection: another one can fail it.
    if (box_) (void)ClipToBox(source_, *box_, coord, source.own);
    if (filter_ != nullptr) (void)filter_->Apply(coord, chunk.payload, source.own, *chunk.vars, chunk.chunk_columns);
    source.selected = source.own;
}

void AreaCopy::Write(const ChunkCoord& coord, const CopiedChunk& current, const std::function<ChunkState&()>& edit,
    const std::function<void(VarChange)>& change) const {
    const auto& target = targets_.at(coord);
    const auto from_sides = Sides(source_);
    const auto to_sides = Sides(target_);
    const auto index = [](const std::array<std::uint32_t, 3>& sides, const std::array<std::uint32_t, 3>& corner,
                           std::uint32_t y, std::uint32_t z) {
        return corner[0] + static_cast<std::size_t>(sides[0]) *
            (corner[1] + y + static_cast<std::size_t>(sides[1]) * (static_cast<std::size_t>(corner[2]) + z));
    };
    // Blocks that got their new state. A move empties the rest of what it took,
    // so a block that leaves and one that arrives at its place never mix.
    std::vector<std::uint8_t> decided;
    if (target.source) decided.assign(current.presence.size(), 0U);
    const auto clear = [&](std::size_t block) {
        // PrepareTxnChunkState zeroes the fixed values of absent blocks.
        SetBlockPresent(&edit().presence_bitmap, block, false);
        for (const auto id : target_vars_) {
            const VarKey key{.column_id = id, .block_index = static_cast<std::uint32_t>(block)};
            if (current.vars->Find(key)) change(VarChange{.key = key, .value = std::nullopt});
        }
    };
    std::size_t visited = 0U;
    for (const auto& piece : target.pieces) {
        const auto& source = loaded_.at(piece.source);
        for (std::uint32_t z = 0U; z < piece.size[2]; ++z) {
            for (std::uint32_t y = 0U; y < piece.size[1]; ++y) {
                if (visited >= kBlocksPerCheck) {
                    CheckStatementCancellation();
                    visited = 0U;
                }
                visited += piece.size[0];
                const auto from = index(from_sides, piece.from, y, z);
                const auto to = index(to_sides, piece.to, y, z);
                for (std::size_t x = 0U; x < piece.size[0];) {
                    std::size_t run = 0U;
                    while (x + run < piece.size[0] && BlockPresent(source.selected, from + x + run)) ++run;
                    if (run != 0U) {
                        Place(source, current, from + x, to + x, run, edit(), change);
                        for (std::size_t i = 0U; i < run && !decided.empty(); ++i) SetBlockPresent(&decided, to + x + i, true);
                        x += run;
                        continue;
                    }
                    // A present block that WHERE refused leaves its target alone.
                    if (options_.clear_absent && !BlockPresent(source.chunk.presence, from + x) &&
                        BlockPresent(current.presence, to + x)) {
                        clear(to + x);
                        if (!decided.empty()) SetBlockPresent(&decided, to + x, true);
                    }
                    ++x;
                }
            }
        }
    }
    if (!target.source) return;
    const auto& own = loaded_.at(coord);
    for (std::size_t block = 0U; block < target_.layout().block_count(); ++block) {
        if (block % kBlocksPerCheck == 0U) CheckStatementCancellation();
        if (BlockPresent(own.selected, block) && !BlockPresent(decided, block)) clear(block);
    }
}

// Writes a run of blocks as SET BLOCK with the columns of the source would.
void AreaCopy::Place(const Source& source, const CopiedChunk& current, std::size_t from, std::size_t to, std::size_t count,
    ChunkState& next, const std::function<void(VarChange)>& change) const {
    const auto* payload = source.chunk.payload.data();
    auto* out = next.payload.data();
    for (const auto& pair : fixed_) {
        const std::size_t width = pair.from->width;
        CopyBits(payload, pair.from->values * 8U + from * width, out, pair.to->values * 8U + to * width, count * width);
        const bool from_nullable = pair.from->validity != ChunkLayout::kNoValidity;
        const bool to_nullable = pair.to->validity != ChunkLayout::kNoValidity;
        if (from_nullable && to_nullable) {
            CopyBits(payload, pair.from->validity * 8U + from, out, pair.to->validity * 8U + to, count);
        } else if (from_nullable) {
            for (std::size_t block = from; block < from + count; ++block)
                if (((payload[pair.from->validity + block / 8U] >> (block % 8U)) & 1U) == 0U) RefuseNull(pair.name);
        } else if (to_nullable) {
            for (std::size_t block = to; block < to + count; ++block)
                out[pair.to->validity + block / 8U] |= static_cast<std::uint8_t>(1U << (block % 8U));
        }
    }
    for (std::size_t i = 0U; i < count; ++i) {
        const auto block = static_cast<std::uint32_t>(to + i);
        for (const auto& pair : vars_) {
            // A column that cannot be NULL stores an empty value as no entry.
            auto value = source.chunk.vars->Find({.column_id = pair.from, .block_index = static_cast<std::uint32_t>(from + i)});
            if (!value && !pair.from_nullable) value.emplace();
            if (!value && !pair.to_nullable) RefuseNull(pair.name);
            if (value && value->empty() && !pair.to_nullable) value.reset();
            const VarKey key{.column_id = pair.to, .block_index = block};
            const auto old = current.vars->Find(key);
            if (value.has_value() == old.has_value() &&
                (!value || std::equal(value->begin(), value->end(), old->begin(), old->end()))) continue;
            VarChange next_value{.key = key, .value = std::nullopt};
            if (value) next_value.value.emplace(value->begin(), value->end());
            change(std::move(next_value));
        }
        if (BlockPresent(current.presence, block)) continue;
        for (const auto& column : defaults_) {
            if (column.fixed == nullptr) {
                change(VarChange{.key = {.column_id = column.column_id, .block_index = block}, .value = column.value});
                continue;
            }
            WriteValueBits(out, column.fixed->values * 8U + block * static_cast<std::size_t>(column.fixed->width),
                column.value.data(), column.fixed->width);
            if (column.fixed->validity != ChunkLayout::kNoValidity)
                out[column.fixed->validity + block / 8U] |= static_cast<std::uint8_t>(1U << (block % 8U));
        }
        for (std::size_t place = 0U; place < times_; ++place) SetTimeUnset(target_.layout(), &next, place, block, true);
        SetBlockPresent(&next.presence_bitmap, block, true);
    }
}

}  // namespace chunkdb
