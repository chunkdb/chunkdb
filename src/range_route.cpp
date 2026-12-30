#include "range_route.hpp"

#include <algorithm>
#include <array>
#include <concepts>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <variant>

#include "area_cursor.hpp"
#include "block_selection.hpp"
#include "chunk_store_internal.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

using Kind = TableUse::Kind;

template <class... Ts>
struct Overloaded : Ts... {
    using Ts::operator()...;
};
template <class... Ts>
Overloaded(Ts...) -> Overloaded<Ts...>;

template <class T, class... Ts>
concept OneOf = (std::same_as<T, Ts> || ...);

constexpr std::array<std::int64_t ChunkCoord::*, 3> kAxes{&ChunkCoord::x, &ChunkCoord::y, &ChunkCoord::z};

std::array<std::uint32_t, 3> Sides(const GeometryConfig& shape) {
    return {shape.chunk_width_blocks, shape.chunk_height_blocks, shape.dims == 3U ? shape.chunk_depth_blocks : 1U};
}

ChunkCoord ChunkOfBlock(const ChunkCoord& block, const GeometryConfig& shape) {
    const auto sides = Sides(shape);
    ChunkCoord chunk;
    for (std::size_t i = 0U; i < kAxes.size(); ++i) chunk.*kAxes[i] = FloorDiv(block.*kAxes[i], sides[i]);
    return chunk;
}

// The smallest box around some chunks.
class Around {
  public:
    void Add(const ChunkCoord& coord) { Add(RangeBox{coord, coord}); }
    void Add(const RangeBox& box) {
        if (!box_) {
            box_ = box;
            return;
        }
        for (const auto axis : kAxes) {
            box_->first.*axis = std::min(box_->first.*axis, box.first.*axis);
            box_->last.*axis = std::max(box_->last.*axis, box.last.*axis);
        }
    }
    [[nodiscard]] NamedChunks Named() const { return {true, box_}; }

  private:
    std::optional<RangeBox> box_{};
};

// Of the statements with a selection: AREA, AREA AROUND or BLOCKS.
template <class Statement>
std::optional<RangeBox> SelectedChunks(const Statement& statement, const GeometryConfig& shape) {
    ChunkAreaSelector area{.dims = statement.dims, .first = {statement.x0, statement.y0, statement.z0},
        .last = {statement.x1, statement.y1, statement.z1}, .around = statement.around, .radius = statement.radius,
        .within = statement.within};
    if (statement.blocks) {
        area.first = ChunkOfBlock(area.first, shape);
        area.last = ChunkOfBlock(area.last, shape);
    }
    return AreaBounds(area);
}

// The chunks that take the blocks of these source chunks. The statement itself
// refuses a copy that leaves int64.
std::optional<RangeBox> CopiedChunks(const cql::CopyArea& copy, const RangeBox& chunks, const GeometryConfig& source,
    const GeometryConfig& target) {
    using Wide = __int128;
    const auto widths = Sides(source);
    const auto target_widths = Sides(target);
    const ChunkCoord first{copy.x0, copy.y0, copy.z0};
    const ChunkCoord last{copy.x1, copy.y1, copy.z1};
    RangeBox box;
    for (std::size_t i = 0U; i < kAxes.size(); ++i) {
        const auto axis = kAxes[i];
        // AT takes the corner of the whole ball, also with WITHIN.
        const Wide width = widths[i];
        const Wide radius = copy.around && i < copy.dims ? copy.radius : 0;
        const Wide origin = copy.blocks ? Wide{first.*axis} : (first.*axis - radius) * width;
        const Wide low = copy.blocks ? Wide{first.*axis} : chunks.first.*axis * width;
        const Wide high = copy.blocks ? Wide{last.*axis} : chunks.last.*axis * width + width - 1;
        const Wide to_low = low - origin + copy.at.*axis;
        const Wide to_high = high - origin + copy.at.*axis;
        if (to_low < std::numeric_limits<std::int64_t>::min() || to_high > std::numeric_limits<std::int64_t>::max())
            return std::nullopt;
        box.first.*axis = FloorDiv(static_cast<std::int64_t>(to_low), target_widths[i]);
        box.last.*axis = FloorDiv(static_cast<std::int64_t>(to_high), target_widths[i]);
    }
    return box;
}

RangeRefusedError NotHere(const std::string& what) {
    return {"range_not_here", what + "; nothing was read or written. Load the map of the ranges and try again"};
}

RangeRefusedError Moved(const RangeRecords& records, RangeId id, const LocalRange& range) {
    std::string next;
    for (const auto& part : range.successors) {
        if (!next.empty()) next += ',';
        const auto group = records.groups.find(part.group);
        // An endpoint is missing if the client gets it from the group that it asked.
        next += std::to_string(part.range) + "@" + StoreIdHex(part.group) + "@" +
            (group == records.groups.end() || group->second.endpoints.empty() ? std::string() : group->second.endpoints.front());
    }
    RangeRefusedError::Fields fields{{"range", std::to_string(id)}, {"next", std::move(next)}};
    if (const auto axis = ReplacementAxis(range.dims, range.box, range.successors); axis != RangeMapNode::kLeaf) {
        fields.emplace_back("axis", std::to_string(axis));
        fields.emplace_back("at", std::to_string(range.successors[1].box.first.*kAxes[axis]));
    }
    return {"range_moved", "range " + std::to_string(id) + (range.successors.size() == 2U ? " was divided" : " moved") +
        "; nothing was read or written. Send the statement to the ranges in next", std::move(fields)};
}

RangeRefusedError Crosses(const std::string& table) {
    return {"cross_range", "the chunks of this statement lie in several ranges of table '" + table +
        "'; nothing was read or written. Send one statement for each range"};
}

bool Owns(const RangeRecords& records, const StoreId& group) {
    return records.cluster && records.cluster->group == group && records.cluster->stopped.empty();
}

}  // namespace

TableUse TableUseOf(const cql::Statement& statement) {
    const auto refused = [](const std::string& table) {
        return TableUse{.kind = Kind::kRefused, .table = &table, .right = Right::kAdmin};
    };
    const auto parts = [](const std::string& table) {
        return TableUse{.kind = Kind::kParts, .table = &table, .right = Right::kAdmin};
    };
    return std::visit(Overloaded{
        [](const OneOf<cql::GetBlock, cql::GetBlockPoints, cql::GetBlockValues, cql::GetChunk, cql::GetArea, cql::Aggregate,
            cql::ScanChunks> auto& read) {
            TableUse use{.kind = Kind::kRange, .table = &read.table};
            if constexpr (requires { read.range; }) use.range = read.range;
            return use;
        },
        [](const OneOf<cql::SetBlock, cql::DeleteBlock, cql::SetChunk, cql::SetChunks, cql::WriteArea> auto& write) {
            return TableUse{.kind = Kind::kRange, .writes = true, .table = &write.table, .right = Right::kWrite};
        },
        [](const cql::CopyArea& copy) {
            return TableUse{.kind = Kind::kRange, .writes = true, .table = &copy.target, .right = Right::kWrite,
                .other = copy.source == copy.target ? nullptr : &copy.source};
        },
        [](const cql::ShowTableStats& stats) {
            return TableUse{.kind = Kind::kRange, .table = &stats.table, .monitor = true, .range = stats.range};
        },
        [](const cql::CheckTable& check) {
            return TableUse{.kind = Kind::kRange, .table = &check.table, .right = Right::kAdmin, .monitor = true,
                .range = check.range};
        },
        [](const cql::Watch& watch) {
            // An open watch keeps its range, and the catalog has none.
            if (watch.catalog || watch.table.empty()) return TableUse{};
            // A push for a follower belongs to a whole table. A slot has its positions
            // in each range.
            const auto kind = watch.replication ? Kind::kRefused : Kind::kRange;
            return TableUse{.kind = kind, .table = &watch.table, .range = watch.range};
        },
        [](const cql::Describe& describe) {
            return TableUse{.kind = Kind::kTable, .table = &describe.table, .range = describe.range};
        },
        [](const cql::ShowSlots& show) {
            return TableUse{.kind = Kind::kTable, .table = show.table ? &*show.table : nullptr, .monitor = true};
        },
        // The revision is one of a single range. It is no write: it waits for the end of a
        // whole split or move, and not only of a freeze.
        [](const cql::CompactTombstones& compact) {
            return TableUse{.kind = Kind::kRange, .table = &compact.table, .right = Right::kAdmin,
                .range = compact.range};
        },
        [&](const cql::AlterTable& alter) {
            // The parts have the name in the names of their directories.
            return std::holds_alternative<cql::RenameTable>(alter.change) ? refused(alter.table) : parts(alter.table);
        },
        [&](const OneOf<cql::DropTable, cql::CreateSlot, cql::DropSlot, cql::CreateIndex, cql::DropIndex> auto& change) {
            return parts(change.table);
        },
        [&](const OneOf<cql::RecoverTable, cql::PromoteTable> auto& change) { return refused(change.table); },
        [&](const cql::RestoreTable& restore) { return refused(restore.name); },
        [&](const cql::SwapTables& swap) {
            auto use = refused(swap.first);
            use.other = &swap.second;
            return use;
        },
        [&](const cql::Migrate& migrate) {
            TableUse use;
            const auto add = [&](const cql::MigrationStatement& step) {
                std::visit(Overloaded{
                    // A new table has a name that no other one has, and rights have no range.
                    [](const OneOf<cql::CreateTable, cql::GrantRight> auto&) {},
                    [&](const OneOf<cql::AlterTable, cql::DropTable, cql::CreateSlot, cql::DropSlot> auto& change) {
                        if (use.table == nullptr) use = parts(change.table);
                        else use.more.push_back(&change.table);
                    },
                }, step);
            };
            add(migrate.statement);
            for (const auto& step : migrate.then) add(step);
            return use;
        },
        // The catalog refuses a new table with the name of a sharded one, and APPLY
        // finds its tables by epoch.
        [](const OneOf<cql::CreateTable, cql::ShowTables, cql::FlushWal, cql::Backup, cql::ShowMetrics, cql::ShowStatus,
            cql::ShowReplicationGroup, cql::CreateCluster, cql::CreateRangeMap, cql::ShowCluster, cql::ShowRangeMap, cql::ClusterProbe,
            cql::AlterReplicationGroup, cql::ReplicationRpc, cql::ReplicationHello,
            cql::ReplicationProbe, cql::ReplicationJoin, cql::ReplicationPrepare, cql::ReplicationFetch, cql::ShowConnections,
            cql::Cancel, cql::KillConnection, cql::EnableFeature, cql::ReloadTls, cql::Ping, cql::CreateUser, cql::AlterUser,
            cql::DropUser, cql::GrantRight, cql::ShowUsers, cql::Begin, cql::Commit, cql::Rollback, cql::Unwatch, cql::Ack,
            cql::ShowMigrations, cql::Apply, cql::ShowAppliedCatalog, cql::ShowCommit> auto&) { return TableUse{}; },
    }, statement);
}

NamedChunks ChunksOf(const cql::Statement& statement, const GeometryConfig& shape, const GeometryConfig& source) {
    const auto block = [&](std::uint8_t dims, const ChunkCoord& point) {
        RequireDimensions(shape.dims, dims);
        const auto chunk = ChunkOfBlock(point, shape);
        return NamedChunks{true, RangeBox{chunk, chunk}};
    };
    const auto chunk = [&](std::uint8_t dims, const ChunkCoord& coord) {
        RequireDimensions(shape.dims, dims);
        return NamedChunks{true, RangeBox{coord, coord}};
    };
    return std::visit(Overloaded{
        [&](const OneOf<cql::GetBlock, cql::SetBlock, cql::DeleteBlock> auto& one) { return block(one.dims, {one.x, one.y, one.z}); },
        [&](const OneOf<cql::GetChunk, cql::SetChunk> auto& one) { return chunk(one.dims, {one.chunk_x, one.chunk_y, one.chunk_z}); },
        [&](const cql::GetBlockPoints& get) {
            RequireDimensions(shape.dims, get.dims);
            Around all;
            for (const auto& point : get.points) all.Add(ChunkOfBlock(point, shape));
            return all.Named();
        },
        [&](const cql::SetChunks& set) {
            RequireDimensions(shape.dims, set.dims);
            Around all;
            for (const auto& input : set.chunks) all.Add(input.coord);
            return all.Named();
        },
        [&](const OneOf<cql::GetArea, cql::Aggregate, cql::WriteArea> auto& area) {
            RequireDimensions(shape.dims, area.dims);
            return NamedChunks{true, SelectedChunks(area, shape)};
        },
        [&](const cql::CopyArea& copy) {
            RequireDimensions(source.dims, copy.dims);
            RequireDimensions(shape.dims, copy.dims);
            Around all;
            if (const auto from = SelectedChunks(copy, source)) {
                all.Add(*from);
                if (const auto to = CopiedChunks(copy, *from, source, shape)) all.Add(*to);
            }
            return all.Named();
        },
        [&](const cql::ScanChunks& scan) {
            if (scan.has_area) {
                RequireDimensions(shape.dims, scan.area.dims);
                return NamedChunks{true, AreaBounds(scan.area)};
            }
            if (!scan.blocks) return NamedChunks{};
            RequireDimensions(shape.dims, scan.blocks->dims);
            return NamedChunks{true, AreaBounds({.dims = scan.blocks->dims, .first = ChunkOfBlock(scan.blocks->first, shape),
                .last = ChunkOfBlock(scan.blocks->last, shape)})};
        },
        [&](const cql::CheckTable& check) {
            if (!check.area) return NamedChunks{};
            RequireDimensions(shape.dims, check.area->dims);
            return NamedChunks{true, AreaBounds(*check.area)};
        },
        [&](const cql::Watch& watch) {
            if (watch.areas.empty()) return NamedChunks{};
            Around all;
            for (const auto& area : watch.areas) {
                RequireDimensions(shape.dims, area.dims);
                all.Add(AreaBounds({.dims = area.dims, .first = area.first, .last = area.last}).value());
            }
            return all.Named();
        },
        // Without coordinates a statement has to name its range.
        [](const auto&) { return NamedChunks{}; },
    }, statement);
}

RangeRoutes::RangeRoutes(std::shared_ptr<const RangeRecords> records) : records_(std::move(records)) {
    for (const auto& [id, range] : records_->ranges) {
        auto& map = maps_[range.map];
        (range.state == RangeState::kRetired ? map.ended : map.live).emplace_back(id, &range);
    }
}

const RangeRoutes::Map* RangeRoutes::MapOf(const std::string& table) const {
    const auto found = maps_.find(records_->tables.at(table).map);
    return found == maps_.end() ? nullptr : &found->second;
}

std::vector<RangeId> RangeRoutes::Held(const std::string& table) const {
    std::vector<RangeId> ranges;
    if (const auto* const map = MapOf(table))
        for (const auto& [id, _] : map->live) ranges.push_back(id);
    return ranges;
}

std::vector<RangeId> RangeRoutes::Readable(const std::string& table, const StoreId& group) const {
    std::vector<RangeId> ranges;
    if (const auto* const map = MapOf(table); map != nullptr && Owns(*records_, group))
        for (const auto& [id, range] : map->live)
            if (range->readable()) ranges.push_back(id);
    return ranges;
}

bool RangeRoutes::Reads(RangeId range, const StoreId& group) const {
    const auto found = records_->ranges.find(range);
    return Owns(*records_, group) && found != records_->ranges.end() && found->second.readable();
}

RangeRefusedError RangeRoutes::Refusal(const RangeRecords& records, const StoreId& group, RangeId range, bool writes) {
    const auto name = "range " + std::to_string(range);
    if (records.cluster && records.cluster->group == group && !records.cluster->stopped.empty())
        return NotHere("this group stopped, because its files or those of the map group are older than the cluster: " +
            records.cluster->stopped);
    if (!Owns(records, group)) return NotHere("this group is a copy that owns no ranges yet");
    const auto found = records.ranges.find(range);
    if (found == records.ranges.end()) return NotHere(name + " is not in this group");
    if (found->second.state == RangeState::kRetired) return Moved(records, range, found->second);
    if (found->second.state == RangeState::kFrozen && writes)
        return {"range_frozen", name + " is being handed over and takes no writes now; nothing was written, so try again",
            {{"range", std::to_string(range)}}, /*busy=*/true};
    if (found->second.state == RangeState::kImporting) return NotHere(name + " is still being copied to this group");
    // Its tables open or close with a change that is not finished here.
    return NotHere(name + " is not open in this member now");
}

RangeId RangeRoutes::Find(const std::string& table, const StoreId& group, const NamedChunks& chunks,
    std::optional<RangeId> range, bool writes) const {
    const auto* const map = MapOf(table);
    const auto crosses = [&](const LocalRange& held) { return chunks.box && !held.box.Contains(*chunks.box); };
    if (range) {
        const auto found = records_->ranges.find(*range);
        if (found == records_->ranges.end() || found->second.map != records_->tables.at(table).map)
            throw NotHere("table '" + table + "' has no range " + std::to_string(*range) + " in this group");
        if (!Reads(*range, group) || (writes && !found->second.writable())) throw Refusal(*records_, group, *range, writes);
        if (crosses(found->second)) throw Crosses(table);
        return *range;
    }
    if (!chunks.named)
        throw RangeRefusedError("range_required", "table '" + table +
            "' is divided into ranges; name one after the table, for example RANGE 7, or give an area");
    const auto nowhere = [&] { return NotHere("this group does not serve these chunks of table '" + table + "'"); };
    if (!Owns(*records_, group)) throw Refusal(*records_, group, 0U, writes);
    if (map == nullptr) throw nowhere();
    for (const auto& [id, held] : map->live) {
        if (!held->readable() || crosses(*held)) continue;
        // Nothing is written in an area without a chunk.
        if (writes && chunks.box && !held->writable()) throw Refusal(*records_, group, id, writes);
        return id;
    }
    if (!chunks.box) throw nowhere();
    // The last range that ended with these chunks knows where they went.
    const std::pair<RangeId, const LocalRange*>* last = nullptr;
    for (const auto& ended : map->ended)
        if (!crosses(*ended.second) && (last == nullptr || ended.second->change > last->second->change)) last = &ended;
    if (last != nullptr) {
        // They come back to this group with the same change or a later one, perhaps
        // over a third group that would send the client here again.
        for (const auto& [id, held] : map->live)
            if (!held->readable() && !crosses(*held) && held->change >= last->second->change)
                throw Refusal(*records_, group, id, writes);
        throw Moved(*records_, last->first, *last->second);
    }
    // A box is never merged with another one. A copy can still be cancelled, so
    // its border does not count.
    const auto meets = [&](const LocalRange& held) { return held.box.Intersection(*chunks.box).has_value(); };
    if (std::ranges::any_of(map->live, [&](const auto& item) { return item.second->readable() && meets(*item.second); }) ||
        std::ranges::any_of(map->ended, [&](const auto& item) { return meets(*item.second); }))
        throw Crosses(table);
    throw nowhere();
}

}  // namespace chunkdb
