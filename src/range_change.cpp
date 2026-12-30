#include "range_change.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "chunkdb/table_catalog.hpp"
#include "range_route.hpp"

namespace chunkdb {
namespace {

using Kind = RangeAnswer::Kind;

const ClusterRecord& Cluster(const RangeRecords& records) {
    if (!records.cluster) throw RangeStepRefusedError("unknown_range", "this group is in no cluster");
    return *records.cluster;
}

const LocalRange& Range(const RangeRecords& records, RangeId id) {
    const auto range = records.ranges.find(id);
    if (range == records.ranges.end())
        throw RangeStepRefusedError("unknown_range", "this group does not have range " + std::to_string(id));
    return range->second;
}

// For a step that is done or no longer wanted when the record is gone.
const LocalRange* Held(const RangeRecords& records, RangeId id) {
    const auto range = records.ranges.find(id);
    return range == records.ranges.end() ? nullptr : &range->second;
}

bool HasLeaf(const RangeRecords& records, RangeId id) {
    return std::ranges::any_of(records.maps, [&](const auto& entry) {
        return std::ranges::find(entry.second.map.nodes(), id, &RangeMapNode::range) != entry.second.map.nodes().end();
    });
}

[[noreturn]] void Differs(const std::string& message) { throw RangeStepRefusedError("range_differs", message); }

// Whether the change that the source answers for has this group's copy.
bool Names(const RangeAnswer& answer, const RangeRecords& records, RangeId id, const LocalRange& range) {
    const RangePart part{id, Cluster(records).group, range.box};
    return std::ranges::find(answer.successors, part) != answer.successors.end();
}

[[noreturn]] void Busy(RangeId id) {
    throw RangeStepRefusedError("range_busy", "range " + std::to_string(id) + " has another open change");
}

// Only a range that serves can begin a change or refuse one in advance.
void RequireIdle(const LocalRange& range, RangeId id) {
    if (range.detached) throw RangeStepRefusedError("range_detached", "range " + std::to_string(id) + " waits for the map group");
    if (range.state == RangeState::kRetired) Differs("range " + std::to_string(id) + " ended with an earlier change");
    if (range.state != RangeState::kServing || range.changing()) Busy(id);
}

std::vector<RangeTable> TablesOf(const RangeRecords& records, const std::string& map) {
    std::vector<RangeTable> tables;
    for (const auto& [name, table] : records.tables)
        if (table.map == map) tables.push_back({name, table.id, table.version, table.definition.digest()});
    return tables;
}

void RequireSameTables(const RangeRecords& records, const std::string& map, const std::vector<RangeTable>& source) {
    const auto held = TablesOf(records, map);
    if (held == source) return;
    for (const auto& table : source) {
        const auto own = std::ranges::find(held, table.name, &RangeTable::name);
        if (own == held.end()) Differs("this group does not know table '" + table.name + "' of the source");
        if (own->id != table.id) Differs("table '" + table.name + "' is another one in the source");
        if (own->version != table.version)
            Differs("table '" + table.name + "' has definition " + std::to_string(own->version) + " here and " +
                std::to_string(table.version) + " in the source");
        if (own->definition != table.definition)
            Differs("definition " + std::to_string(table.version) + " of table '" + table.name + "' is another one in the source");
    }
    Differs("the source does not know every table of map '" + map + "' that this group has");
}

bool Takes(const RangePlan& plan, const StoreId& group) {
    return plan.source.group == group ||
        std::ranges::any_of(plan.targets, [&](const RangePart& target) { return target.group == group; });
}

struct Place {
    std::string map{};
    std::uint8_t dims = 2U;
    RangePart part{};
};

Place Locate(const RangeRecords& records, RangeId id) {
    for (const auto& [name, record] : records.maps)
        if (const auto part = record.map.Find(id)) return {name, record.map.dims(), *part};
    throw RangeStepRefusedError("unknown_range", "no map has range " + std::to_string(id));
}

RangeRecords Plan(const RangeRecords& records, const Place& place, const std::vector<std::pair<StoreId, RangeBox>>& targets) {
    const auto id = place.part.range;
    for (const auto& [_, plan] : records.changes)
        if (plan.source.range == id) Busy(id);

    auto next = records;
    auto& cluster = *next.cluster;
    RangePlan plan;
    plan.map = place.map;
    plan.dims = place.dims;
    plan.source = place.part;
    plan.life = cluster.map_life;
    for (const auto& [group, box] : targets) {
        if (!records.groups.contains(group)) throw RangeStepRefusedError("unknown_group", "the cluster does not have the group");
        plan.targets.push_back({++cluster.last_range, group, box});
    }

    // Ranges that exist or will exist, the new ones in place of the old one.
    const auto& map = records.maps.at(place.map).map;
    std::size_t all = map.size() - 1U + targets.size();
    for (const auto& [_, open] : records.changes)
        if (open.map == place.map) all += open.targets.size() - 1U;
    if (all > kMaxMapRanges) throw RangeStepRefusedError("range_limit", "a map has at most 4096 ranges");
    for (const auto& requested : targets) {
        const auto& group = requested.first;
        std::size_t here = 0U;
        for (const auto& node : map.nodes())
            if (node.axis == RangeMapNode::kLeaf && node.range != id && node.group == group) ++here;
        const auto count = [&](const RangePlan& open) {
            here += static_cast<std::size_t>(
                std::ranges::count_if(open.targets, [&](const RangePart& target) { return target.group == group; }));
        };
        for (const auto& [_, open] : records.changes)
            if (open.map == place.map) count(open);
        count(plan);
        if (here > kMaxGroupMapRanges) throw RangeStepRefusedError("range_limit", "a group has at most 64 ranges of a map");
    }
    const auto busy = [&](const StoreId& group) {
        const auto open = std::ranges::count_if(records.changes, [&](const auto& change) { return Takes(change.second, group); });
        if (static_cast<std::size_t>(open) >= kMaxGroupChanges)
            throw RangeStepRefusedError("group_busy", "a group takes part in two other changes");
    };
    busy(plan.source.group);
    for (const auto& target : plan.targets) busy(target.group);

    next.changes.emplace(++cluster.last_change, std::move(plan));
    return next;
}

// The successors of a range that all serve, or that all have this freeze.
template <class Condition>
bool AllReport(const LocalRange& range, std::span<const RangeReport> reports, const Condition& condition) {
    return std::ranges::all_of(range.successors, [&](const RangePart& successor) {
        return std::ranges::any_of(reports, [&](const RangeReport& report) {
            return report.range == successor.range && condition(report);
        });
    });
}

RangeRecords With(const RangeRecords& records, RangeId id, LocalRange range) {
    auto next = records;
    next.ranges.insert_or_assign(id, std::move(range));
    return next;
}

RangeRecords Without(const RangeRecords& records, RangeId id) {
    auto next = records;
    next.ranges.erase(id);
    return next;
}

// Another group than the map group remembers the highest IDs that it took part in.
void NoteIds(RangeRecords& records, RangeChangeId change, RangeId range, std::uint64_t map_life) {
    auto& cluster = *records.cluster;
    cluster.last_change = std::max(cluster.last_change, change);
    cluster.last_range = std::max(cluster.last_range, range);
    cluster.map_life = std::max(cluster.map_life, map_life);
}

void Reopen(LocalRange& range) {
    range.state = RangeState::kServing;
    range.ends.clear();
}

}  // namespace

std::optional<RangeRecords> MakeCluster(const RangeRecords& records, const StoreId& cluster, const StoreId& group,
    const GroupRecord& own, bool if_not_exists) {
    if (records.cluster) {
        const auto& held = *records.cluster;
        const auto name = records.groups.find(group);
        if (if_not_exists && held.group == group && held.map_group == group && name != records.groups.end() &&
                name->second.name == own.name)
            return std::nullopt;
        throw TableArgumentError("cluster_exists", "this group already has records of the cluster '" + StoreIdHex(held.id) +
            "'; nothing was changed");
    }
    RangeRecords next;
    next.cluster = ClusterRecord{.id = cluster, .map_group = group, .group = group, .version = 1U};
    next.groups.emplace(group, own);
    CheckRangeRecords(next);
    return next;
}

void RequireMapGroup(const RangeRecords& records) {
    if (!records.cluster)
        throw TableArgumentError("no_cluster", "this group is in no cluster; CREATE CLUSTER makes one");
    const auto& cluster = *records.cluster;
    if (cluster.group == cluster.map_group) return;
    std::string endpoints;
    if (const auto group = records.groups.find(cluster.map_group); group != records.groups.end())
        for (const auto& endpoint : group->second.endpoints) endpoints += (endpoints.empty() ? "" : ",") + endpoint;
    throw RangeRefusedError("not_map_group", "another group of the cluster has the maps",
        {{"map_group", StoreIdHex(cluster.map_group)}, {"endpoints", std::move(endpoints)}});
}

std::optional<RangeRecords> AddRangeMap(const RangeRecords& records, const std::string& map, std::uint8_t dims,
    bool if_not_exists) {
    RequireMapGroup(records);
    if (const auto held = records.maps.find(map); held != records.maps.end()) {
        if (if_not_exists && held->second.map.dims() == dims) return std::nullopt;
        throw TableArgumentError("map_exists", "the cluster already has the map '" + map + "' with " +
            std::to_string(held->second.map.dims()) + " dimensions; nothing was changed");
    }
    if (records.maps.size() >= kMaxRangeMaps)
        throw TableArgumentError("range_limit", "a cluster has at most " + std::to_string(kMaxRangeMaps) + " maps");
    if (records.ranges.size() >= kMaxHeldRanges)
        throw TableArgumentError("range_limit", "this group has too many ranges to begin a new one");
    auto next = records;
    auto& cluster = *next.cluster;
    LocalRange range;
    range.map = map;
    range.dims = dims;
    next.maps.emplace(map, MapRecord{RangeMap(dims, ++cluster.last_range, cluster.group), {}});
    next.ranges.emplace(cluster.last_range, std::move(range));
    CheckRangeRecords(next);
    return next;
}

RangeRecords WithMapVersion(const RangeRecords& before, RangeRecords after) {
    // A new cluster and a map that is built again bring their own version.
    if (!before.cluster || !after.cluster || before.cluster->id != after.cluster->id || before.cluster->version == 0U ||
            after.cluster->version == 0U)
        return after;
    // No client reads the life of a group.
    const auto same = [](const auto& one, const auto& other) {
        return one.first == other.first && one.second.name == other.second.name && one.second.endpoints == other.second.endpoints &&
            one.second.extensions == other.second.extensions;
    };
    if (!std::ranges::equal(before.groups, after.groups, same) || before.maps != after.maps || before.tables != after.tables)
        after.cluster->version = std::max(after.cluster->version, before.cluster->version + 1U);
    return after;
}

RangeRecords PlanSplit(const RangeRecords& records, RangeId range, std::uint8_t axis, std::int64_t at,
    const StoreId& upper_group) {
    const auto place = Locate(records, range);
    if (axis >= place.dims) throw std::invalid_argument("the map does not have this axis");
    const auto [lower, upper] = SplitBox(place.part.box, axis, at);
    const std::vector<std::pair<StoreId, RangeBox>> targets{{place.part.group, lower}, {upper_group, upper}};
    return Plan(records, place, targets);
}

RangeRecords PlanMove(const RangeRecords& records, RangeId range, const StoreId& group) {
    const auto place = Locate(records, range);
    if (place.part.group == group) throw std::invalid_argument("the range is already on this group");
    const std::vector<std::pair<StoreId, RangeBox>> targets{{group, place.part.box}};
    return Plan(records, place, targets);
}

RangeAnswer AnswerAbout(const RangeRecords& records, RangeId range, RangeChangeId change) {
    RangeAnswer answer;
    if (records.cluster) answer.life = records.cluster->life;
    const auto found = records.ranges.find(range);
    // A missing record says nothing: this member may be behind the plan, or the
    // record of a range that ended long ago has made room.
    if (found == records.ranges.end() || found->second.change < change) return answer;
    const auto& local = found->second;
    // A range that ended takes no later change.
    if (local.change > change) {
        answer.kind = Kind::kCancelled;
        return answer;
    }
    if (local.state == RangeState::kImporting || local.detached) return answer;
    answer.successors = local.successors;
    switch (local.state) {
        case RangeState::kImporting:
        case RangeState::kServing:
            answer.kind = local.changing() ? Kind::kOpen : Kind::kCancelled;
            if (answer.kind == Kind::kOpen) answer.tables = TablesOf(records, local.map);
            return answer;
        case RangeState::kFrozen:
            answer.kind = Kind::kFrozen;
            answer.ends = local.ends;
            break;
        case RangeState::kRetired:
            answer.kind = Kind::kMoved;
            break;
    }
    answer.freeze = local.freeze;
    return answer;
}

std::optional<RangeRecords> CloseChange(const RangeRecords& records, RangeChangeId change, const RangeAnswer& answer) {
    const auto open = records.changes.find(change);
    if (open == records.changes.end() || (answer.kind != Kind::kMoved && answer.kind != Kind::kCancelled)) return std::nullopt;
    const auto& plan = open->second;
    // The group was put back since, and what it says now can differ.
    if (answer.life < records.groups.at(plan.source.group).life) return std::nullopt;
    if (answer.kind == Kind::kMoved && answer.successors != plan.targets)
        Differs("the range went to others than change " + std::to_string(change) + " says");
    auto next = records;
    next.changes.erase(change);
    if (answer.kind == Kind::kMoved) {
        auto& map = next.maps.at(plan.map).map;
        map = map.Replace(plan.source.range, plan.targets);
        ++next.cluster->version;
    }
    return next;
}

bool IsClosed(const RangeRecords& records, RangeChangeId change) noexcept {
    return records.cluster && records.cluster->last_change >= change && !records.changes.contains(change);
}

std::optional<RangeRecords> AcceptPlan(const RangeRecords& records, RangeChangeId change, const RangePlan& plan) {
    if (Cluster(records).group != plan.source.group)
        Differs("the plan names another group for the range");
    // The map group can have given its ID to another plan since.
    if (plan.life < Cluster(records).map_life) return std::nullopt;
    auto range = Range(records, plan.source.range);
    if (range.change == change && !range.successors.empty() && range.successors != plan.targets)
        Differs("another change of the range has this ID");
    // Accepted, decided or cancelled before.
    if (range.change >= change) return std::nullopt;
    RequireIdle(range, plan.source.range);
    if (range.map != plan.map || range.dims != plan.dims || range.box != plan.source.box)
        Differs("the plan does not match the range");
    range.change = change;
    range.successors = plan.targets;
    auto next = With(records, plan.source.range, std::move(range));
    for (const auto& target : plan.targets) NoteIds(next, change, target.range, plan.life);
    return next;
}

std::optional<RangeRecords> FreezeRange(const RangeRecords& records, RangeId range, RangeChangeId change,
    std::vector<RangeEnd> ends) {
    auto local = Range(records, range);
    if (local.change != change || !local.writable() || !local.changing()) return std::nullopt;
    for (const auto& end : ends) {
        const auto begin = std::ranges::find(local.begins, end.table, &RangeEnd::table);
        if (begin != local.begins.end() && end.revision < begin->revision)
            Differs("table " + end.table + " would end below the revision where the range began");
    }
    local.state = RangeState::kFrozen;
    // Never used before, so that a report for an earlier freeze counts for
    // nothing.
    ++local.freeze;
    local.ends = std::move(ends);
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> ThawRange(const RangeRecords& records, RangeId range, std::uint64_t freeze) {
    auto local = Range(records, range);
    if (local.state != RangeState::kFrozen || local.detached || local.freeze != freeze) return std::nullopt;
    Reopen(local);
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> CancelChange(const RangeRecords& records, RangeId range, RangeChangeId change) {
    auto local = Range(records, range);
    if (local.change > change) return std::nullopt;
    if (local.change < change) RequireIdle(local, range);
    else if (!local.changing()) return std::nullopt;
    Reopen(local);
    local.change = change;
    local.successors.clear();
    return With(records, range, std::move(local));
}

std::optional<RangeReport> ReportOf(const RangeRecords& records, RangeId range) {
    const auto found = records.ranges.find(range);
    if (found == records.ranges.end()) return std::nullopt;
    RangeReport report;
    report.range = range;
    report.active = found->second.state != RangeState::kImporting;
    if (!report.active) {
        report.freeze = found->second.freeze;
        report.ends = found->second.begins;
    }
    return report;
}

std::optional<RangeRecords> HandOver(const RangeRecords& records, RangeId range, std::span<const RangeReport> reports) {
    auto local = Range(records, range);
    if (local.state != RangeState::kFrozen || local.detached) return std::nullopt;
    // The ends follow from the number. Both are compared, because a wrong
    // decision cannot be taken back.
    if (!AllReport(local, reports, [&](const RangeReport& report) {
            return !report.active && report.freeze == local.freeze && report.ends == local.ends;
        }))
        return std::nullopt;
    local.state = RangeState::kRetired;
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> MarkPublished(const RangeRecords& records, RangeId range, const RangeRecords& map) {
    const auto* found = Held(records, range);
    if (found == nullptr || found->state != RangeState::kRetired || found->published || !IsClosed(map, found->change))
        return std::nullopt;
    // The number alone does not tell: a rebuilt map can have closed another
    // change with it.
    if (HasLeaf(map, range)) return std::nullopt;
    auto local = *found;
    local.published = true;
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> DropRange(const RangeRecords& records, RangeId range, std::span<const RangeReport> reports,
    std::size_t keep) {
    const auto* found = Held(records, range);
    if (found == nullptr || found->state != RangeState::kRetired || !found->published || found->dropped) return std::nullopt;
    auto local = *found;
    if (!AllReport(local, reports, [](const RangeReport& report) { return report.active; })) return std::nullopt;
    local.dropped = true;
    // Only its parts needed them.
    local.begins.clear();
    local.ends.clear();
    auto next = With(records, range, std::move(local));
    std::size_t dropped = 0U;
    auto oldest = next.ranges.end();
    for (auto it = next.ranges.begin(); it != next.ranges.end(); ++it) {
        if (!it->second.dropped) continue;
        ++dropped;
        if (oldest == next.ranges.end() || it->second.change < oldest->second.change) oldest = it;
    }
    if (dropped > keep) next.ranges.erase(oldest);
    return next;
}

std::optional<RangeRecords> BeginImport(const RangeRecords& records, RangeId range, RangeChangeId change, const RangePlan& plan,
    const RangeAnswer& answer) {
    if (Held(records, range) != nullptr) return std::nullopt;
    const auto target = std::ranges::find(plan.targets, range, &RangePart::range);
    if (target == plan.targets.end() || target->group != Cluster(records).group)
        Differs("the plan has no such range for this group");
    if (answer.kind != Kind::kOpen || plan.life < Cluster(records).map_life) return std::nullopt;
    if (answer.successors != plan.targets) Differs("another change of the range has this ID");
    RequireSameTables(records, plan.map, answer.tables);
    if (records.ranges.size() >= kMaxHeldRanges) throw RangeStepRefusedError("range_limit", "a group has at most 8192 ranges");
    LocalRange local;
    local.map = plan.map;
    local.dims = plan.dims;
    local.box = target->box;
    local.state = RangeState::kImporting;
    local.change = change;
    local.parent = plan.source.range;
    local.parent_group = plan.source.group;
    local.source_life = answer.life;
    auto next = With(records, range, std::move(local));
    NoteIds(next, change, range, plan.life);
    return next;
}

std::optional<RangeRecords> CompleteImport(const RangeRecords& records, RangeId range, const RangeAnswer& answer,
    const std::vector<RangeEnd>& applied) {
    const auto* found = Held(records, range);
    if (found == nullptr || found->state != RangeState::kImporting || answer.kind != Kind::kFrozen || answer.life < found->source_life ||
        answer.freeze <= found->freeze || applied != answer.ends || !Names(answer, records, range, *found))
        return std::nullopt;
    auto local = *found;
    local.freeze = answer.freeze;
    local.begins = answer.ends;
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> FinishImport(const RangeRecords& records, RangeId range, const RangeAnswer& answer) {
    const auto* found = Held(records, range);
    if (found == nullptr || found->state != RangeState::kImporting || found->detached || answer.life < found->source_life)
        return std::nullopt;
    if (answer.kind != Kind::kMoved && answer.kind != Kind::kCancelled) return std::nullopt;
    // A source that moved to others than this copy cannot have counted a report
    // of it.
    if (answer.kind == Kind::kCancelled || !Names(answer, records, range, *found)) return Without(records, range);
    // The source counted a report of this group for this very freeze, so
    // another number means that one of the two lost committed entries.
    if (answer.freeze != found->freeze) Differs("the range ended with a freeze that is not complete here");
    auto local = *found;
    local.state = RangeState::kServing;
    // A group that was put back can activate a copy that served before. No change that ended
    // since may begin again.
    if (records.cluster) local.change = std::max(local.change, records.cluster->settled);
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> AbandonImport(const RangeRecords& records, RangeId range, const RangeRecords& map) {
    const auto* found = Held(records, range);
    // A hand-over to this copy would have put it into the map in place of the
    // source, and it could leave the map only after it served.
    if (found == nullptr || found->state != RangeState::kImporting || !IsClosed(map, found->change) ||
        HasLeaf(map, found->parent) || HasLeaf(map, range))
        return std::nullopt;
    return Without(records, range);
}

RangeRecords StartLife(const RangeRecords& records, const StoreId& group, std::uint64_t held) {
    if (!records.groups.contains(group)) throw RangeStepRefusedError("unknown_group", "the cluster does not have the group");
    // Of the map group, whose lives rise even after both groups were put back.
    const auto map_life = Cluster(records).map_life;
    constexpr std::uint64_t kLives = std::uint64_t{1} << 32U;
    if (map_life >= kLives) throw std::length_error("the map group has too many lives");
    auto next = records;
    auto& life = next.groups.at(group).life;
    // Also above one that a map group gave which was put back since.
    life = std::max({life, held, map_life * kLives}) + 1U;
    return next;
}

ClusterView ViewFor(const RangeRecords& records, const StoreId& group) {
    const auto& cluster = Cluster(records);
    ClusterView view;
    view.life = records.groups.at(group).life;
    view.map_life = cluster.map_life;
    view.last_range = cluster.last_range;
    view.last_change = cluster.last_change;
    for (const auto& [_, record] : records.maps)
        for (const auto& node : record.map.nodes())
            if (node.axis == RangeMapNode::kLeaf && node.group == group) view.ranges.push_back(node.range);
    std::ranges::sort(view.ranges);
    for (const auto& [id, plan] : records.changes) {
        if (plan.source.group == group) view.changes.emplace(id, plan);
        for (const auto& target : plan.targets)
            if (target.group == group) view.copies.push_back(target.range);
    }
    std::ranges::sort(view.copies);
    return view;
}

RangeRecords StartMapLife(const RangeRecords& records, std::uint64_t held) {
    auto next = records;
    auto& life = next.cluster.value().map_life;
    life = std::max(life, held) + 1U;
    for (auto& [_, plan] : next.changes) plan.life = life;
    return next;
}

RangeRecords TakeMapLife(const RangeRecords& records, std::uint64_t life) {
    if (Cluster(records).map_life >= life) Differs("the map group had this life before");
    auto next = records;
    next.cluster->map_life = life;
    return next;
}

bool KnowsMore(const RangeRecords& group, const RangeRecords& map) {
    return group.cluster && map.cluster && (group.cluster->last_range > map.cluster->last_range ||
        group.cluster->last_change > map.cluster->last_change);
}

std::optional<RangeRecords> EndImport(const RangeRecords& records, RangeId range, RangeChangeId change, std::uint64_t life) {
    const auto* found = Held(records, range);
    if (found == nullptr || found->state != RangeState::kImporting || found->change != change || life < found->source_life)
        return std::nullopt;
    return Without(records, range);
}

bool TargetIsAhead(std::span<const RangeReport> reports, const RangePlan& plan, const std::vector<RangeEnd>& own) {
    return std::ranges::any_of(plan.targets, [&](const RangePart& target) {
        const auto report = std::ranges::find(reports, target.range, &RangeReport::range);
        return report != reports.end() && std::ranges::any_of(report->through, [&](const RangeEnd& reached) {
            const auto end = std::ranges::find(own, reached.table, &RangeEnd::table);
            return end == own.end() || end->revision < reached.revision;
        });
    });
}

namespace {

enum class Settled : std::uint8_t { kWaits, kServes, kMoved };

// What becomes of a range with an open change. `local` is detached and gets `ending`.
Settled SettleChange(LocalRange& local, RangeChangeId change, const RangePlan& plan, std::span<const RangeReport> reports,
    const std::vector<RangeEnd>& own) {
    std::vector<const RangeReport*> answers;
    for (const auto& target : plan.targets)
        if (const auto report = std::ranges::find(reports, target.range, &RangeReport::range); report != reports.end())
            answers.push_back(&*report);
    // Only the hand-over of this range can have made it serve.
    if (std::ranges::any_of(answers, &RangeReport::active)) return Settled::kMoved;
    if (answers.size() != plan.targets.size()) return Settled::kWaits;
    // Every target has all of the range through one freeze, and this group does not know
    // what followed that freeze. It can have handed the range over then, and it can do so
    // now. After it has asked the targets to give up it cannot, because one may have done so.
    const auto freeze = answers.front()->freeze;
    const bool complete = freeze != 0U && std::ranges::all_of(answers, [&](const RangeReport* report) {
        return !report->ended && report->freeze == freeze;
    });
    const bool copying = local.state == RangeState::kImporting;
    if (complete && local.ending != change &&
            (copying || local.freeze < freeze || (local.state == RangeState::kFrozen && local.freeze == freeze)))
        return Settled::kMoved;
    if (TargetIsAhead(reports, plan, own)) return Settled::kWaits;
    if (local.ending != change) {
        // First in this log. A deposed leader cannot write it, so it cannot make a target
        // give up a copy to which another leader hands the range over.
        local.ending = change;
        return Settled::kWaits;
    }
    return std::ranges::all_of(answers, &RangeReport::ended) ? Settled::kServes : Settled::kWaits;
}

// The range ended with the change, as after HandOver.
void EndWith(LocalRange& local, RangeChangeId change, const RangePlan& plan, std::span<const RangeReport> reports,
    std::vector<RangeEnd> ends) {
    std::uint64_t freeze = 0U;
    for (const auto& target : plan.targets) {
        const auto report = std::ranges::find(reports, target.range, &RangeReport::range);
        if (report == reports.end()) continue;
        // A copy that still waits compares this number.
        if (!report->active && report->freeze != 0U) freeze = report->freeze;
        for (const auto& known : report->ends) {
            const auto end = std::ranges::find(ends, known.table, &RangeEnd::table);
            if (end != ends.end()) end->revision = std::max(end->revision, known.revision);
        }
    }
    local.freeze = freeze != 0U ? freeze : std::max<std::uint64_t>(local.freeze, 1U);
    local.state = RangeState::kRetired;
    local.change = change;
    local.successors = plan.targets;
    local.ends = std::move(ends);
    local.detached = false;
    local.ending = 0U;
}

}  // namespace

RangeRecords Confirm(const RangeRecords& records, const ClusterView& view, std::span<const RangeReport> reports,
    const std::map<RangeId, std::vector<RangeEnd>>& own) {
    const auto& cluster = Cluster(records);
    if (view.life <= cluster.life || view.map_life < cluster.map_life || view.last_range < cluster.last_range || view.last_change < cluster.last_change)
        Differs("the map group knows less than this group, so it was put back to an older state");
    auto next = records;
    for (auto it = next.ranges.begin(); it != next.ranges.end();) {
        const auto id = it->first;
        auto& local = it->second;
        if (local.state == RangeState::kRetired) {
            ++it;
            continue;
        }
        const bool copying = local.state == RangeState::kImporting;
        const bool named = std::ranges::binary_search(view.ranges, id);
        if (copying && !named && !std::ranges::binary_search(view.copies, id)) {
            // It served and ended, or its change was cancelled.
            it = next.ranges.erase(it);
            continue;
        }
        ++it;
        const auto open = std::ranges::find_if(view.changes, [&](const auto& change) { return change.second.source.range == id; });
        auto settled = named || copying ? Settled::kServes : Settled::kWaits;
        local.detached = true;
        if (named && open != view.changes.end()) {
            const auto held = own.find(id);
            const auto ends = held == own.end() ? std::vector<RangeEnd>{} : held->second;
            settled = SettleChange(local, open->first, open->second, reports, ends);
            if (settled == Settled::kMoved) EndWith(local, open->first, open->second, reports, ends);
        }
        if (settled != Settled::kServes) continue;
        local.detached = false;
        local.ending = 0U;
        // It goes on with its source.
        if (copying) continue;
        // Every change that the map had by now is over, also one that this group forgot.
        Reopen(local);
        local.successors.clear();
        local.change = std::max(local.change, view.last_change);
    }
    next.cluster->life = view.life;
    next.cluster->settled = view.last_change;
    NoteIds(next, view.last_change, view.last_range, view.map_life);
    return next;
}

}  // namespace chunkdb
