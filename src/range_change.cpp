#include "range_change.hpp"

#include <algorithm>
#include <iterator>
#include <limits>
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
    for (const auto& [group, box] : targets) {
        if (const auto found = records.groups.find(group); found == records.groups.end() || found->second.removed)
            throw RangeStepRefusedError("unknown_group", "the cluster does not have the group");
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

// Every group remembers the highest IDs that it took part in.
void NoteIds(RangeRecords& records, RangeChangeId change, RangeId range) {
    auto& cluster = *records.cluster;
    cluster.last_change = std::max(cluster.last_change, change);
    cluster.last_range = std::max(cluster.last_range, range);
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
    if (!before.cluster || !after.cluster || before.cluster->id != after.cluster->id) return after;
    auto& cluster = *after.cluster;
    const bool tables = before.tables != after.tables;
    if (tables || before.dropped_tables != after.dropped_tables)
        cluster.definitions = std::max(cluster.definitions, before.cluster->definitions + 1U);
    if (cluster.group != cluster.map_group) return after;
    // No client reads what the map group keeps of the others.
    const auto same = [](const auto& one, const auto& other) {
        return one.first == other.first && one.second.name == other.second.name && one.second.endpoints == other.second.endpoints &&
            one.second.removed == other.second.removed && one.second.extensions == other.second.extensions;
    };
    if (tables || !std::ranges::equal(before.groups, after.groups, same) || before.maps != after.maps)
        cluster.version = std::max(cluster.version, before.cluster->version + 1U);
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
    if (local.state == RangeState::kImporting) return answer;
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
            answer.dropped = local.dropped;
            break;
    }
    answer.freeze = local.freeze;
    return answer;
}

std::optional<RangeRecords> CloseChange(const RangeRecords& records, RangeChangeId change, const RangeAnswer& answer) {
    const auto open = records.changes.find(change);
    if (open == records.changes.end() || (answer.kind != Kind::kMoved && answer.kind != Kind::kCancelled)) return std::nullopt;
    const auto& plan = open->second;
    if (answer.kind == Kind::kMoved && answer.successors != plan.targets)
        Differs("the range went to others than change " + std::to_string(change) + " says");
    auto next = records;
    // From now on these groups have a log that knows the change.
    const auto note = [&](const StoreId& group) {
        auto& closed = next.groups.at(group).closed;
        closed = std::max(closed, change);
    };
    note(plan.source.group);
    if (answer.kind == Kind::kMoved) {
        for (const auto& target : plan.targets) note(target.group);
        auto& map = next.maps.at(plan.map).map;
        map = map.Replace(plan.source.range, plan.targets);
        ++next.cluster->version;
    }
    next.changes.erase(change);
    return next;
}

bool IsClosed(const RangeRecords& records, RangeChangeId change) noexcept {
    return records.cluster && records.cluster->last_change >= change && !records.changes.contains(change);
}

std::optional<RangeRecords> AcceptPlan(const RangeRecords& records, RangeChangeId change, const RangePlan& plan) {
    if (Cluster(records).group != plan.source.group)
        Differs("the plan names another group for the range");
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
    for (const auto& target : plan.targets) NoteIds(next, change, target.range);
    return next;
}

std::optional<RangeRecords> FreezeRange(const RangeRecords& records, RangeId range, RangeChangeId change,
    std::vector<RangeEnd> ends) {
    auto local = Range(records, range);
    if (local.change != change || local.state != RangeState::kServing || !local.changing()) return std::nullopt;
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
    if (local.state != RangeState::kFrozen || local.freeze != freeze) return std::nullopt;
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
    auto next = With(records, range, std::move(local));
    // Also of a change whose plan never came here. The map group counts it as known.
    NoteIds(next, change, 0U);
    return next;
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
    if (local.state != RangeState::kFrozen) return std::nullopt;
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
    if (answer.kind != Kind::kOpen) return std::nullopt;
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
    auto next = With(records, range, std::move(local));
    NoteIds(next, change, range);
    return next;
}

std::optional<RangeRecords> CompleteImport(const RangeRecords& records, RangeId range, const RangeAnswer& answer,
    const std::vector<RangeEnd>& applied) {
    const auto* found = Held(records, range);
    if (found == nullptr || found->state != RangeState::kImporting || answer.kind != Kind::kFrozen ||
        answer.freeze <= found->freeze || applied != answer.ends || !Names(answer, records, range, *found))
        return std::nullopt;
    auto local = *found;
    local.freeze = answer.freeze;
    local.begins = answer.ends;
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> FinishImport(const RangeRecords& records, RangeId range, const RangeAnswer& answer) {
    const auto* found = Held(records, range);
    if (found == nullptr || found->state != RangeState::kImporting) return std::nullopt;
    if (answer.kind != Kind::kMoved && answer.kind != Kind::kCancelled) return std::nullopt;
    // A source that moved to others than this copy cannot have counted a report
    // of it.
    if (answer.kind == Kind::kCancelled || !Names(answer, records, range, *found)) return Without(records, range);
    // The source counted a report of this group for this very freeze, so
    // another number means that one of the two lost committed entries.
    if (answer.freeze != found->freeze) Differs("the range ended with a freeze that is not complete here");
    if (answer.dropped) Differs("the source has dropped its data, so this copy served before");
    auto local = *found;
    local.state = RangeState::kServing;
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

ClusterView ViewFor(const RangeRecords& records, const StoreId& group) {
    const auto& cluster = Cluster(records);
    const auto found = records.groups.find(group);
    if (found == records.groups.end()) throw RangeStepRefusedError("unknown_group", "the cluster does not have the group");
    if (found->second.removed) throw RangeStepRefusedError("group_removed", "an operator took this group out of the cluster");
    ClusterView view;
    view.version = cluster.version;
    view.last_range = cluster.last_range;
    view.last_change = cluster.last_change;
    view.closed = found->second.closed;
    view.definitions = found->second.definitions;
    for (const auto& [_, record] : records.maps)
        for (const auto& node : record.map.nodes())
            if (node.axis == RangeMapNode::kLeaf && node.group == group) view.ranges.push_back(node.range);
    std::ranges::sort(view.ranges);
    for (const auto& [id, plan] : records.changes)
        if (Takes(plan, group)) view.changes.emplace(id, plan);
    for (const auto& [id, record] : records.groups)
        if (record.removed) view.removed.push_back(id);
    for (const auto& [name, table] : records.tables) view.tables.emplace(name, table.id);
    view.dropped_tables = records.dropped_tables;
    return view;
}

std::vector<GroupQuestion> QuestionsFor(const RangeRecords& records, const ClusterView& view) {
    const auto& own = Cluster(records).group;
    std::vector<GroupQuestion> questions;
    const auto ask = [&](const StoreId& group, RangeId range, RangeChangeId change, bool target) {
        if (std::ranges::find(view.removed, group) != view.removed.end()) return;
        if (GroupQuestion question{group, range, change, target}; std::ranges::find(questions, question) == questions.end())
            questions.push_back(question);
    };
    for (const auto& [change, plan] : view.changes) {
        if (plan.source.group == own)
            for (const auto& target : plan.targets) ask(target.group, target.range, change, true);
        else
            ask(plan.source.group, plan.source.range, change, false);
    }
    // The map can have closed the change of a copy before the copy serves.
    for (const auto& [_, range] : records.ranges)
        if (range.state == RangeState::kImporting) ask(range.parent_group, range.parent, range.change, false);
    return questions;
}

namespace {

std::string Name(RangeId range) { return "range " + std::to_string(range); }

// Whether the copy has a revision that is not in `own`.
bool IsAhead(const std::vector<RangeEnd>& through, const std::vector<RangeEnd>& own) {
    return std::ranges::any_of(through, [&](const RangeEnd& reached) {
        const auto end = std::ranges::find(own, reached.table, &RangeEnd::table);
        return reached.revision != 0U && (end == own.end() || end->revision < reached.revision);
    });
}

// What the targets of one change of a range here show.
std::vector<PutBackSign> CopySigns(const RangeRecords& records, RangeChangeId change, const RangePlan& plan,
    std::span<const RangeReport> reports, const std::vector<RangeEnd>& own) {
    using Kind = PutBackSign::Kind;
    std::vector<PutBackSign> signs;
    const auto source = records.ranges.find(plan.source.range);
    if (source == records.ranges.end()) return signs;
    const auto& local = source->second;
    const auto from = Name(plan.source.range);
    for (const auto& target : plan.targets) {
        const auto report = std::ranges::find(reports, target.range, &RangeReport::range);
        if (report == reports.end()) continue;
        const auto copy = Name(target.range);
        if (local.change < change)
            signs.push_back({Kind::kUnknownCopy, copy + " is a copy of " + from + " for change " + std::to_string(change) +
                ", which this group does not know"});
        if (!local.readable()) continue;
        if (report->active)
            signs.push_back({Kind::kServingCopy, copy + " serves in place of " + from});
        else if (report->freeze > local.freeze)
            signs.push_back({Kind::kLaterFreeze, copy + " is complete for a later freeze of " + from});
        if (IsAhead(report->through, own)) signs.push_back({Kind::kLaterWrites, copy + " has later writes of " + from});
    }
    return signs;
}

std::vector<RangeEnd> Of(const std::map<RangeId, std::vector<RangeEnd>>& own, RangeId range) {
    const auto held = own.find(range);
    return held == own.end() ? std::vector<RangeEnd>{} : held->second;
}

// What the source of a copy shows. It counted a report of this group before it handed a
// range over to it, so the copy with this freeze was here. And it released only changes
// that this group had.
std::vector<PutBackSign> SourceSigns(const RangeRecords& records, const ClusterView& view,
    const std::map<RangeChangeId, RangeAnswer>& answers, const std::map<RangeId, std::vector<RangeEnd>>& own_ends) {
    std::vector<PutBackSign> signs;
    const auto look = [&](const RangeAnswer& answer, RangeId id) {
        const auto found = records.ranges.find(id);
        if (answer.kind != RangeAnswer::Kind::kMoved || (found != records.ranges.end() &&
                (found->second.state != RangeState::kImporting || (found->second.freeze == answer.freeze && !answer.dropped))))
            return;
        signs.push_back({PutBackSign::Kind::kMovedCopy, Name(id) + " was handed over to a copy that is not here"});
    };
    const auto& own = Cluster(records).group;
    for (const auto& [change, answer] : answers) {
        for (const auto& [id, range] : records.ranges)
            if (range.state == RangeState::kImporting && range.change == change && IsAhead(answer.released, Of(own_ends, id)))
                signs.push_back({PutBackSign::Kind::kReleasedWrites, Name(id) + " needs changes that " + Name(range.parent) +
                    " released, because this group had them"});
        if (const auto open = view.changes.find(change); open != view.changes.end()) {
            for (const auto& target : open->second.targets)
                if (target.group == own) look(answer, target.range);
            continue;
        }
        for (const auto& [id, range] : records.ranges)
            if (range.state == RangeState::kImporting && range.change == change && Names(answer, records, id, range)) look(answer, id);
    }
    return signs;
}

void Add(std::vector<PutBackSign>& signs, std::vector<PutBackSign> more) {
    std::ranges::move(more, std::back_inserter(signs));
}

}  // namespace

std::vector<PutBackSign> MissingRanges(const RangeRecords& records, const ClusterView& view) {
    std::vector<PutBackSign> signs;
    for (const auto range : view.ranges)
        if (!records.ranges.contains(range)) signs.push_back({PutBackSign::Kind::kMissingRange, Name(range) + " of this group is missing"});
    return signs;
}

std::vector<PutBackSign> PutBackSigns(const RangeRecords& records, const ClusterView& view, std::span<const RangeReport> reports,
    const std::map<RangeChangeId, RangeAnswer>& answers, const std::map<RangeId, std::vector<RangeEnd>>& own) {
    using Kind = PutBackSign::Kind;
    const auto& cluster = Cluster(records);
    std::vector<PutBackSign> signs;
    if (view.closed > cluster.last_change)
        signs.push_back({Kind::kClosedChange, "change " + std::to_string(view.closed) + " ended with this group, which does not know it"});
    if (view.definitions > cluster.definitions)
        signs.push_back({Kind::kDefinitions, "this group had later definitions of its tables"});
    Add(signs, MissingRanges(records, view));
    for (const auto& [id, range] : records.ranges) {
        if (!range.readable()) continue;
        // Between the activation of a range and the end of its change the map has the old one.
        const bool named = std::ranges::binary_search(view.ranges, id) || std::ranges::any_of(view.changes, [&, range = id](const auto& change) {
            return std::ranges::any_of(change.second.targets, [&](const RangePart& target) {
                return target.range == range && target.group == cluster.group;
            });
        });
        if (!named) signs.push_back({Kind::kOtherOwner, "the map does not give " + Name(id) + " to this group"});
        // The map group ends a change only after this group did.
        else if (range.changing() && !view.changes.contains(range.change))
            signs.push_back({Kind::kEndedChange, "change " + std::to_string(range.change) + " of " + Name(id) + " ended"});
    }
    for (const auto& [change, plan] : view.changes)
        if (plan.source.group == cluster.group) Add(signs, CopySigns(records, change, plan, reports, Of(own, plan.source.range)));
    Add(signs, SourceSigns(records, view, answers, own));
    return signs;
}

std::vector<PutBackSign> LaterSigns(const RangeRecords& records, const ClusterView& view, const std::set<RangeChangeId>& open,
    std::span<const RangeReport> reports, const std::map<RangeChangeId, RangeAnswer>& answers,
    const std::map<RangeId, std::vector<RangeEnd>>& own) {
    std::vector<PutBackSign> signs;
    for (const auto& [change, plan] : view.changes)
        if (open.contains(change)) Add(signs, CopySigns(records, change, plan, reports, Of(own, plan.source.range)));
    Add(signs, SourceSigns(records, view, answers, own));
    return signs;
}

std::set<std::string> DroppedElsewhere(const RangeRecords& records, const ClusterView& view) {
    std::set<std::string> gone;
    for (const auto& [name, table] : records.tables) {
        const auto found = view.tables.find(name);
        if ((found != view.tables.end() && found->second != table.id) ||
                std::ranges::find(view.dropped_tables, table.id) != view.dropped_tables.end())
            gone.insert(name);
    }
    return gone;
}

std::string OldMapSign(const RangeRecords& group, const RangeRecords& map) {
    const auto& own = Cluster(group);
    const auto& cluster = Cluster(map);
    const auto name = "group " + StoreIdHex(own.group);
    if (own.last_change > cluster.last_change) return name + " knows change " + std::to_string(own.last_change);
    if (own.last_range > cluster.last_range) return name + " knows " + Name(own.last_range);
    if (own.version > cluster.version) return name + " knows version " + std::to_string(own.version) + " of the maps";
    return {};
}

std::optional<RangeRecords> StopGroup(const RangeRecords& records, std::string reason) {
    if (reason.empty()) throw std::logic_error("a group stops for a reason");
    if (!Cluster(records).stopped.empty()) return std::nullopt;
    auto next = records;
    reason.resize(std::min(reason.size(), kMaxStoppedBytes));
    next.cluster->stopped = std::move(reason);
    return next;
}

std::optional<RangeRecords> HearVersion(const RangeRecords& records, std::uint64_t version) {
    if (Cluster(records).version >= version) return std::nullopt;
    if (Cluster(records).group == Cluster(records).map_group) Differs("another group knows a later version of the maps");
    auto next = records;
    next.cluster->version = version;
    return next;
}

RangeRecords CountUserChange(const RangeRecords& records) {
    auto next = records;
    if (next.cluster) ++next.cluster->definitions;
    return next;
}

std::optional<RangeRecords> HearDefinitions(const RangeRecords& records, const StoreId& group, std::uint64_t definitions) {
    const auto found = records.groups.find(group);
    if (found == records.groups.end() || found->second.removed || found->second.definitions >= definitions) return std::nullopt;
    auto next = records;
    next.groups.at(group).definitions = definitions;
    return next;
}

std::optional<RangeRecords> RemoveGroup(const RangeRecords& records, const StoreId& group) {
    // More than the group can have seen above these records if they are old ones.
    constexpr std::uint64_t kUnseen = std::uint64_t{1} << 32U;
    RequireMapGroup(records);
    const auto found = records.groups.find(group);
    if (found == records.groups.end()) throw RangeStepRefusedError("unknown_group", "the cluster does not have the group");
    if (group == Cluster(records).map_group) throw std::invalid_argument("the map group cannot be removed");
    if (found->second.removed) return std::nullopt;
    auto next = records;
    next.groups.at(group).removed = true;
    auto& cluster = *next.cluster;
    for (auto* const last : {&cluster.version, &cluster.last_range, &cluster.last_change}) {
        if (*last > std::numeric_limits<std::uint64_t>::max() - kUnseen) throw std::length_error("no more numbers for ranges");
        *last += kUnseen;
    }
    return next;
}

}  // namespace chunkdb
