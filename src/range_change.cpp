#include "range_change.hpp"

#include <algorithm>
#include <utility>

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

[[noreturn]] void Busy(RangeId id) {
    throw RangeStepRefusedError("range_busy", "range " + std::to_string(id) + " has another open change");
}

// Only a range that serves can begin a change or refuse one in advance.
void RequireIdle(const LocalRange& range, RangeId id) {
    if (range.state == RangeState::kRetired)
        throw RangeStepRefusedError("range_differs", "range " + std::to_string(id) + " ended with an earlier change");
    if (range.state != RangeState::kServing || range.changing()) Busy(id);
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

void Reopen(LocalRange& range) {
    range.state = RangeState::kServing;
    range.ends.clear();
}

}  // namespace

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
    switch (local.state) {
        case RangeState::kImporting:
            return answer;
        case RangeState::kServing:
            answer.kind = local.changing() ? Kind::kOpen : Kind::kCancelled;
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
    auto next = records;
    next.changes.erase(change);
    if (answer.kind == Kind::kMoved) {
        const auto& plan = open->second;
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
        throw RangeStepRefusedError("range_differs", "the plan names another group for the range");
    auto range = Range(records, plan.source.range);
    // Accepted, decided or cancelled before.
    if (range.change >= change) return std::nullopt;
    RequireIdle(range, plan.source.range);
    if (range.map != plan.map || range.dims != plan.dims || range.box != plan.source.box)
        throw RangeStepRefusedError("range_differs", "the plan does not match the range");
    range.change = change;
    range.successors = plan.targets;
    return With(records, plan.source.range, std::move(range));
}

std::optional<RangeRecords> FreezeRange(const RangeRecords& records, RangeId range, RangeChangeId change,
    std::vector<RangeEnd> ends) {
    auto local = Range(records, range);
    if (local.change != change || local.state != RangeState::kServing || !local.changing()) return std::nullopt;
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
    auto local = Range(records, range);
    if (local.state != RangeState::kRetired || local.published || !IsClosed(map, local.change)) return std::nullopt;
    local.published = true;
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> DropRange(const RangeRecords& records, RangeId range, std::span<const RangeReport> reports) {
    auto local = Range(records, range);
    if (local.state != RangeState::kRetired || !local.published || local.dropped) return std::nullopt;
    if (!AllReport(local, reports, [](const RangeReport& report) { return report.active; })) return std::nullopt;
    local.dropped = true;
    local.ends.clear();
    auto next = With(records, range, std::move(local));
    std::size_t dropped = 0U;
    auto oldest = next.ranges.end();
    for (auto it = next.ranges.begin(); it != next.ranges.end(); ++it) {
        if (!it->second.dropped) continue;
        ++dropped;
        if (oldest == next.ranges.end() || it->second.change < oldest->second.change) oldest = it;
    }
    if (dropped > kMaxDroppedRanges) next.ranges.erase(oldest);
    return next;
}

std::optional<RangeRecords> BeginImport(const RangeRecords& records, RangeId range, RangeChangeId change, const RangePlan& plan) {
    if (records.ranges.contains(range)) return std::nullopt;
    const auto target = std::ranges::find(plan.targets, range, &RangePart::range);
    if (target == plan.targets.end() || target->group != Cluster(records).group)
        throw RangeStepRefusedError("range_differs", "the plan has no such range for this group");
    LocalRange local;
    local.map = plan.map;
    local.dims = plan.dims;
    local.box = target->box;
    local.state = RangeState::kImporting;
    local.change = change;
    local.parent = plan.source.range;
    local.parent_group = plan.source.group;
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> CompleteImport(const RangeRecords& records, RangeId range, const RangeAnswer& answer,
    const std::vector<RangeEnd>& applied) {
    auto local = Range(records, range);
    if (local.state != RangeState::kImporting || answer.kind != Kind::kFrozen || answer.freeze <= local.freeze ||
        applied != answer.ends)
        return std::nullopt;
    local.freeze = answer.freeze;
    local.begins = answer.ends;
    return With(records, range, std::move(local));
}

std::optional<RangeRecords> FinishImport(const RangeRecords& records, RangeId range, const RangeAnswer& answer) {
    const auto& found = Range(records, range);
    if (found.state != RangeState::kImporting) return std::nullopt;
    if (answer.kind == Kind::kCancelled) {
        auto next = records;
        next.ranges.erase(range);
        return next;
    }
    if (answer.kind != Kind::kMoved) return std::nullopt;
    // The source counted a report of this group for this very freeze, so
    // another number means that one of the two lost committed entries.
    if (answer.freeze != found.freeze)
        throw RangeStepRefusedError("range_differs", "the range ended with a freeze that is not complete here");
    auto local = found;
    local.state = RangeState::kServing;
    return With(records, range, std::move(local));
}

}  // namespace chunkdb
