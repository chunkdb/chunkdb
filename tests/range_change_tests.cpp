#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <set>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkdb/table_catalog.hpp"
#include "range_change.hpp"

// Each rule by itself. The model test runs them together.
namespace {
using namespace chunkdb;
using Kind = RangeAnswer::Kind;

void Refused(std::string_view reason, const std::function<void()>& operation) {
    try {
        operation();
    } catch (const RangeStepRefusedError& error) {
        if (error.reason() == reason) return;
        std::cerr << "expected '" << reason << "', got '" << error.reason() << "': " << error.what() << "\n";
        std::abort();
    }
    std::cerr << "accepted, but expected '" << reason << "'\n";
    std::abort();
}

template <class Function>
bool IsInvalid(const Function& function) {
    try {
        function();
    } catch (const std::invalid_argument&) {
        return true;
    }
    return false;
}

StoreId Id(std::uint8_t number) {
    StoreId id{};
    id.front() = number;
    return id;
}

// One group of a cluster of three. Group 1 has the map.
RangeRecords Group(std::uint8_t number) {
    RangeRecords records;
    ClusterRecord cluster;
    cluster.id = Id(0xc1U);
    cluster.map_group = Id(1U);
    cluster.group = Id(number);
    if (number == 1U) {
        cluster.version = 1U;
        cluster.last_range = 1U;
        for (std::uint8_t i = 1U; i <= 3U; ++i) {
            GroupRecord group;
            group.name = std::string(1U, static_cast<char>('a' + i - 1U));
            group.endpoints.push_back("chunks://" + group.name + ":4242");
            records.groups.emplace(Id(i), group);
        }
        records.maps.emplace("terrain", MapRecord{RangeMap(2U, 1U, Id(2U)), {}});
    }
    if (number == 2U) {
        LocalRange range;
        range.map = "terrain";
        records.ranges.emplace(1U, range);
    }
    records.cluster = cluster;
    return records;
}

std::vector<RangeEnd> Ends(std::uint64_t revision) {
    RangeEnd end;
    end.table = "world";
    end.epoch = Id(0xe1U);
    end.revision = revision;
    std::vector<RangeEnd> ends;
    ends.push_back(end);
    return ends;
}

// The three groups while range 1 is divided at x = 0 between groups 2 and 3.
struct Cluster {
    RangeRecords map = Group(1U);
    RangeRecords source = Group(2U);
    RangeRecords target = Group(3U);
    RangePlan plan{};

    void Begin() {
        map = PlanSplit(map, 1U, 0U, 0, Id(3U));
        plan = map.changes.at(1U);
        source = AcceptPlan(source, 1U, plan).value();
        const auto open = AnswerAbout(source, 1U, 1U);
        source = BeginImport(source, 2U, 1U, plan, open).value();
        target = BeginImport(target, 3U, 1U, plan, open).value();
    }
    void Freeze(std::uint64_t revision) { source = FreezeRange(source, 1U, 1U, Ends(revision)).value(); }
    void Complete(std::uint64_t revision) {
        const auto answer = AnswerAbout(source, 1U, 1U);
        const auto applied = Ends(revision);
        source = CompleteImport(source, 2U, answer, applied).value();
        target = CompleteImport(target, 3U, answer, applied).value();
    }
    [[nodiscard]] std::vector<RangeReport> Reports() const {
        std::vector<RangeReport> reports;
        reports.push_back(ReportOf(source, 2U).value());
        reports.push_back(ReportOf(target, 3U).value());
        return reports;
    }
};

void Plans() {
    const auto map = Group(1U);
    const auto split = PlanSplit(map, 1U, 1U, 7, Id(3U));
    assert(split.cluster->last_range == 3U && split.cluster->last_change == 1U && split.cluster->version == 1U);
    const auto& plan = split.changes.at(1U);
    assert(plan.map == "terrain" && plan.source.range == 1U && plan.source.group == Id(2U) && plan.targets.size() == 2U);
    assert(plan.targets[0].range == 2U && plan.targets[0].group == Id(2U) && plan.targets[0].box.last.y == 6);
    assert(plan.targets[1].range == 3U && plan.targets[1].group == Id(3U) && plan.targets[1].box.first.y == 7);
    const auto move = PlanMove(map, 1U, Id(1U));
    assert(move.changes.at(1U).targets.size() == 1U && move.changes.at(1U).targets[0].box == RangeBox{});

    Refused("unknown_range", [&] { (void)PlanMove(map, 2U, Id(1U)); });
    Refused("unknown_group", [&] { (void)PlanMove(map, 1U, Id(4U)); });
    Refused("range_busy", [&] { (void)PlanMove(split, 1U, Id(1U)); });
    assert(IsInvalid([&] { (void)PlanMove(map, 1U, Id(2U)); }));
    assert(IsInvalid([&] { (void)PlanSplit(map, 1U, 2U, 0, Id(3U)); }));
    assert(IsInvalid([&] { (void)PlanSplit(map, 1U, 0U, std::numeric_limits<std::int64_t>::min(), Id(3U)); }));

    // Ranges 1 to 64 side by side on group 2, and range 65 on group 3.
    std::vector<RangeMapNode> nodes;
    for (std::uint64_t i = 1U; i <= 64U; ++i) {
        nodes.push_back({0U, static_cast<std::int64_t>(i), 0U, {}});
        nodes.push_back({RangeMapNode::kLeaf, 0, i, Id(2U)});
    }
    nodes.push_back({RangeMapNode::kLeaf, 0, 65U, Id(3U)});
    auto full = map;
    full.maps.at("terrain").map = RangeMap(2U, nodes);
    full.cluster->last_range = 65U;
    Refused("range_limit", [&] { (void)PlanMove(full, 65U, Id(2U)); });
    Refused("range_limit", [&] { (void)PlanSplit(full, 1U, 1U, 0, Id(2U)); });
    // The lower part takes the place of the old range.
    full = PlanSplit(full, 1U, 1U, 0, Id(3U));
    full = PlanMove(full, 2U, Id(3U));
    Refused("group_busy", [&] { (void)PlanMove(full, 3U, Id(1U)); });
    // Group 3 is a target of both.
    Refused("group_busy", [&] { (void)PlanMove(full, 65U, Id(1U)); });
}

void WholeSplit() {
    const auto at_49 = Ends(49U);
    const auto at_50 = Ends(50U);
    const auto at_60 = Ends(60U);
    Cluster cluster;
    cluster.Begin();
    // Repeats change nothing.
    assert(!AcceptPlan(cluster.source, 1U, cluster.plan));
    assert(!BeginImport(cluster.target, 3U, 1U, cluster.plan, AnswerAbout(cluster.source, 1U, 1U)));
    assert(cluster.source.ranges.at(1U).writable() && cluster.source.ranges.at(1U).changing());
    assert(!cluster.target.ranges.at(3U).readable());
    assert(AnswerAbout(cluster.source, 1U, 1U).kind == Kind::kOpen);
    assert(!CloseChange(cluster.map, 1U, AnswerAbout(cluster.source, 1U, 1U)));
    assert(!FinishImport(cluster.target, 3U, AnswerAbout(cluster.source, 1U, 1U)));

    // The first freeze is given up.
    cluster.Freeze(50U);
    assert(!FreezeRange(cluster.source, 1U, 1U, at_50));
    assert(!cluster.source.ranges.at(1U).writable() && cluster.source.ranges.at(1U).readable());
    const auto early = AnswerAbout(cluster.source, 1U, 1U);
    assert(early.kind == Kind::kFrozen && early.freeze == 1U && early.ends == at_50);
    assert(!CompleteImport(cluster.target, 3U, early, at_49));
    assert(!CompleteImport(cluster.target, 3U, early, {}));
    cluster.Complete(50U);
    const auto old_reports = cluster.Reports();
    assert(!CompleteImport(cluster.target, 3U, early, at_50));
    assert(!ThawRange(cluster.source, 1U, 2U));
    cluster.source = ThawRange(cluster.source, 1U, 1U).value();
    assert(!ThawRange(cluster.source, 1U, 1U) && cluster.source.ranges.at(1U).writable());
    assert(!HandOver(cluster.source, 1U, old_reports));

    // The reports for it do not count for the second one, even if nothing was
    // written in between.
    cluster.Freeze(50U);
    assert(!HandOver(cluster.source, 1U, old_reports));
    cluster.Complete(50U);
    auto reports = cluster.Reports();
    assert(!HandOver(cluster.source, 1U, std::span(reports).first(1U)));
    auto wrong = reports;
    wrong[1].ends = at_49;
    assert(!HandOver(cluster.source, 1U, wrong));
    const auto before = cluster.source;
    cluster.source = HandOver(cluster.source, 1U, reports).value();
    assert(!cluster.source.ranges.at(1U).readable() && !HandOver(cluster.source, 1U, reports));

    // Nothing takes the decision back.
    assert(!CancelChange(cluster.source, 1U, 1U) && !ThawRange(cluster.source, 1U, 2U));
    assert(!FreezeRange(cluster.source, 1U, 1U, at_60) && !AcceptPlan(cluster.source, 1U, cluster.plan));
    Refused("range_differs", [&] { (void)AcceptPlan(cluster.source, 2U, cluster.plan); });

    // A member that is behind proves nothing.
    assert(!FinishImport(cluster.target, 3U, AnswerAbout(before, 1U, 1U)));
    const auto proof = AnswerAbout(cluster.source, 1U, 1U);
    assert(proof.kind == Kind::kMoved && proof.freeze == 2U);
    auto lost = cluster.target;
    lost.ranges.at(3U).freeze = 1U;
    Refused("range_differs", [&] { (void)FinishImport(lost, 3U, proof); });
    cluster.target = FinishImport(cluster.target, 3U, proof).value();
    assert(cluster.target.ranges.at(3U).writable() && cluster.target.ranges.at(3U).begins == at_50);
    assert(!FinishImport(cluster.target, 3U, proof));

    // The data stays until the map is published and both ranges serve.
    assert(!MarkPublished(cluster.source, 1U, cluster.map) && !MarkPublished(cluster.source, 1U, Group(1U)));
    assert(!DropRange(cluster.source, 1U, cluster.Reports()));
    cluster.map = CloseChange(cluster.map, 1U, proof).value();
    assert(!CloseChange(cluster.map, 1U, proof));
    assert(cluster.map.cluster->version == 2U && cluster.map.changes.empty());
    const auto& map = cluster.map.maps.at("terrain").map;
    assert(map.Find(ChunkCoord{-1, 0, 0}).range == 2U && map.Find(ChunkCoord{0, 0, 0}).range == 3U);
    assert(map.Find(ChunkCoord{0, 0, 0}).group == Id(3U));
    cluster.source = MarkPublished(cluster.source, 1U, cluster.map).value();
    assert(!MarkPublished(cluster.source, 1U, cluster.map));
    assert(!DropRange(cluster.source, 1U, cluster.Reports()));
    cluster.source = FinishImport(cluster.source, 2U, proof).value();
    cluster.source = DropRange(cluster.source, 1U, cluster.Reports()).value();
    assert(cluster.source.ranges.at(1U).begins.empty() && cluster.source.ranges.at(1U).ends.empty());
    assert(cluster.source.ranges.at(1U).dropped && !DropRange(cluster.source, 1U, cluster.Reports()));
    // It still tells where the range went, and that it is gone.
    assert(cluster.source.ranges.at(1U).successors == cluster.plan.targets);
    assert(AnswerAbout(cluster.source, 1U, 1U).kind == Kind::kMoved);
    CheckRangeRecords(cluster.map);
    CheckRangeRecords(cluster.source);
    CheckRangeRecords(cluster.target);

    // The numbers of freezes go on in the new range.
    cluster.map = PlanMove(cluster.map, 3U, Id(2U));
    cluster.target = AcceptPlan(cluster.target, 2U, cluster.map.changes.at(2U)).value();
    cluster.target = FreezeRange(cluster.target, 3U, 2U, Ends(70U)).value();
    assert(cluster.target.ranges.at(3U).freeze == 3U && cluster.target.ranges.at(3U).begins == at_50);
}

void Cancels() {
    const auto at_50 = Ends(50U);
    Cluster cluster;
    cluster.Begin();
    cluster.Freeze(50U);
    cluster.Complete(50U);
    const auto reports = cluster.Reports();
    const auto frozen = AnswerAbout(cluster.source, 1U, 1U);
    cluster.source = CancelChange(cluster.source, 1U, 1U).value();
    assert(!CancelChange(cluster.source, 1U, 1U) && !HandOver(cluster.source, 1U, reports));
    const auto& range = cluster.source.ranges.at(1U);
    assert(range.writable() && !range.changing() && range.freeze == 1U);
    // The plan may come again, and stays closed.
    assert(!AcceptPlan(cluster.source, 1U, cluster.plan) && !FreezeRange(cluster.source, 1U, 1U, at_50));
    const auto answer = AnswerAbout(cluster.source, 1U, 1U);
    assert(answer.kind == Kind::kCancelled);
    // A cancel counts whatever else the answer says.
    auto named = answer;
    named.successors = cluster.plan.targets;
    assert(FinishImport(cluster.target, 3U, named).value().ranges.empty());
    cluster.target = FinishImport(cluster.target, 3U, answer).value();
    assert(cluster.target.ranges.empty());
    // The same answer once more, a late one, and a late plan.
    assert(!FinishImport(cluster.target, 3U, answer) && !CompleteImport(cluster.target, 3U, frozen, at_50));
    assert(!BeginImport(cluster.target, 3U, 1U, cluster.plan, answer));
    assert(!BeginImport(cluster.target, 3U, 1U, cluster.plan, AnswerAbout(Group(2U), 1U, 1U)));
    cluster.map = CloseChange(cluster.map, 1U, answer).value();
    assert(cluster.map.changes.empty() && cluster.map.cluster->version == 1U && IsClosed(cluster.map, 1U));
    assert(cluster.map.maps.at("terrain").map.size() == 1U);

    // A later change is another one, and answers for the first stay the same.
    cluster.map = PlanMove(cluster.map, 1U, Id(3U));
    assert(!IsClosed(cluster.map, 2U) && !IsClosed(cluster.map, 3U));
    const auto plan = cluster.map.changes.at(2U);
    assert(AnswerAbout(cluster.source, 1U, 2U).kind == Kind::kUnknown);
    cluster.source = AcceptPlan(cluster.source, 2U, plan).value();
    assert(AnswerAbout(cluster.source, 1U, 1U).kind == Kind::kCancelled);
    assert(AnswerAbout(cluster.source, 1U, 2U).kind == Kind::kOpen);
    assert(!CancelChange(cluster.source, 1U, 1U));
    Refused("range_busy", [&] { (void)CancelChange(cluster.source, 1U, 3U); });

    // A cancel that arrives before the plan.
    auto source = CancelChange(Group(2U), 1U, 1U).value();
    assert(!AcceptPlan(source, 1U, cluster.plan));
    assert(AnswerAbout(source, 1U, 1U).kind == Kind::kCancelled);
}

// A cluster, its maps and the version that clients see.
void NewMaps() {
    GroupRecord own;
    own.name = "west";
    own.endpoints.push_back("chunks://a.example:4242/");
    const auto cluster = MakeCluster({}, Id(0xc1U), Id(1U), own, false).value();
    assert(cluster.cluster->version == 1U && cluster.groups.at(Id(1U)) == own && cluster.maps.empty());
    assert(!MakeCluster(cluster, Id(0xc2U), Id(1U), own, true));
    const auto refused = [](const auto& change, const std::string& reason) {
        try {
            (void)change();
        } catch (const TableArgumentError& error) {
            assert(error.reason() == reason);
            return;
        }
        assert(false);
    };
    refused([&] { return MakeCluster(cluster, Id(0xc2U), Id(1U), own, false); }, "cluster_exists");
    // A group that is restored from this one has another ID.
    refused([&] { return MakeCluster(cluster, Id(0xc2U), Id(2U), own, true); }, "cluster_exists");
    refused([] { return AddRangeMap({}, "terrain", 2U, false); }, "no_cluster");

    auto records = AddRangeMap(cluster, "terrain", 2U, false).value();
    assert(records.maps.at("terrain").map.Find(ChunkCoord{}) == (RangePart{1U, Id(1U), RangeBox{}}));
    assert(records.ranges.at(1U).writable() && records.cluster->last_range == 1U && records.cluster->last_change == 0U);
    assert(!AddRangeMap(records, "terrain", 2U, true));
    refused([&] { return AddRangeMap(records, "terrain", 3U, true); }, "map_exists");
    for (std::size_t i = records.maps.size(); i < kMaxRangeMaps; ++i)
        records = AddRangeMap(records, "m" + std::to_string(i), 3U, false).value();
    refused([&] { return AddRangeMap(records, "more", 2U, false); }, "range_limit");
    auto other = cluster;
    other.cluster->group = Id(2U);
    other.cluster->version = 0U;
    refused([&] { return AddRangeMap(other, "terrain", 2U, false); }, "not_map_group");

    // Only what clients read raises the version, and by one for each entry.
    assert(WithMapVersion({}, cluster) == cluster && WithMapVersion(cluster, cluster) == cluster && WithMapVersion(other, other) == other);
    assert(WithMapVersion(cluster, records).cluster->version == 2U);
    const auto planned = PlanSplit(records, 1U, 0U, 0, Id(1U));
    assert(WithMapVersion(records, planned) == planned);
    auto published = planned;
    ++published.cluster->version;
    published.groups.at(Id(1U)).endpoints.push_back("chunks://b.example:4242/");
    assert(WithMapVersion(planned, published) == published);
}

void Mismatches() {
    Cluster cluster;
    cluster.Begin();
    assert(AnswerAbout(cluster.target, 1U, 1U).kind == Kind::kUnknown);
    assert(AnswerAbout(Group(2U), 1U, 1U).kind == Kind::kUnknown);
    assert(!ReportOf(cluster.target, 2U));
    Refused("range_differs", [&] { (void)AcceptPlan(cluster.target, 1U, cluster.plan); });
    const auto open = AnswerAbout(cluster.source, 1U, 1U);
    Refused("range_differs", [&] { (void)BeginImport(cluster.target, 2U, 1U, cluster.plan, open); });
    Refused("range_differs", [&] { (void)BeginImport(cluster.target, 9U, 1U, cluster.plan, open); });
    Refused("unknown_range", [&] { (void)AcceptPlan(RangeRecords{}, 1U, cluster.plan); });
    auto without = Group(2U);
    without.ranges.clear();
    Refused("unknown_range", [&] { (void)AcceptPlan(without, 1U, cluster.plan); });
    auto other = cluster.plan;
    other.map = "caves";
    Refused("range_differs", [&] { (void)AcceptPlan(Group(2U), 1U, other); });
    // A copy does not begin a change of its own.
    auto next = cluster.plan;
    next.source = cluster.plan.targets[1];
    Refused("range_busy", [&] { (void)AcceptPlan(cluster.target, 2U, next); });
    Refused("range_busy", [&] { (void)CancelChange(cluster.target, 3U, 2U); });
}

// A map that was built again gives an ID a second time: change 5 moved range 1
// from group 2 to group 3 as range 10, and now to group 1 as range 20.
void ReusedChange() {
    const auto planned = [](RangeId target, const StoreId& group) {
        auto map = Group(1U);
        map.cluster->last_change = 4U;
        map.cluster->last_range = target - 1U;
        return PlanMove(map, 1U, group);
    };
    const auto old_plan = planned(10U, Id(3U)).changes.at(5U);
    const auto new_map = planned(20U, Id(1U));
    const auto new_plan = new_map.changes.at(5U);
    auto source = AcceptPlan(Group(2U), 5U, old_plan).value();
    const auto open = AnswerAbout(source, 1U, 5U);
    auto old_target = BeginImport(Group(3U), 10U, 5U, old_plan, open).value();
    Refused("range_differs", [&] { (void)AcceptPlan(source, 5U, new_plan); });
    Refused("range_differs", [&] { (void)BeginImport(new_map, 20U, 5U, new_plan, open); });

    // A copy that began in spite of that never counts.
    auto new_target = new_map;
    LocalRange copy = old_target.ranges.at(10U);
    new_target.ranges.emplace(20U, copy);
    const auto ends = Ends(50U);
    source = FreezeRange(source, 1U, 5U, ends).value();
    const auto frozen = AnswerAbout(source, 1U, 5U);
    assert(!CompleteImport(new_target, 20U, frozen, ends));
    old_target = CompleteImport(old_target, 10U, frozen, ends).value();
    std::vector<RangeReport> reports;
    reports.push_back(ReportOf(old_target, 10U).value());
    source = HandOver(source, 1U, reports).value();
    const auto moved = AnswerAbout(source, 1U, 5U);
    old_target = FinishImport(old_target, 10U, moved).value();
    assert(old_target.ranges.at(10U).writable());
    new_target = FinishImport(new_target, 20U, moved).value();
    assert(new_target.ranges.empty());
    Refused("range_differs", [&] { (void)AcceptPlan(source, 5U, new_plan); });

    // The map does not publish the plan, and closed numbers alone do not count.
    Refused("range_differs", [&] { (void)CloseChange(new_map, 5U, moved); });
    auto other = new_map;
    other.changes.clear();
    assert(IsClosed(other, 5U) && !MarkPublished(source, 1U, other));
    const auto right = CloseChange(planned(10U, Id(3U)), 5U, moved).value();
    assert(MarkPublished(source, 1U, right).has_value());
}

void RevisionsNeverFall() {
    Cluster cluster;
    cluster.Begin();
    cluster.Freeze(50U);
    cluster.Complete(50U);
    cluster.source = HandOver(cluster.source, 1U, cluster.Reports()).value();
    const auto moved = AnswerAbout(cluster.source, 1U, 1U);
    auto next = FinishImport(cluster.target, 3U, moved).value();
    auto map = CloseChange(cluster.map, 1U, moved).value();
    map = PlanMove(map, 3U, Id(1U));
    next = AcceptPlan(next, 2U, map.changes.at(2U)).value();
    const auto at_49 = Ends(49U);
    const auto at_50 = Ends(50U);
    Refused("range_differs", [&] { (void)FreezeRange(next, 3U, 2U, at_49); });
    assert(FreezeRange(next, 3U, 2U, at_50).has_value());
}

void CopiesWithoutASource() {
    Cluster cluster;
    cluster.Begin();
    const auto cancelled = CloseChange(cluster.map, 1U, AnswerAbout(CancelChange(cluster.source, 1U, 1U).value(), 1U, 1U)).value();
    // While the source may still answer, only its answer counts.
    assert(!AbandonImport(cluster.target, 3U, cluster.map) && !AbandonImport(cluster.target, 3U, cancelled));
    // The source has ended with change 2, and the copy of change 1 is left over.
    const auto next = PlanMove(cancelled, 1U, Id(1U));
    RangeAnswer moved;
    moved.kind = Kind::kMoved;
    moved.successors = next.changes.at(2U).targets;
    const auto ended = CloseChange(next, 2U, moved).value();
    assert(AbandonImport(cluster.target, 3U, ended).value().ranges.empty());
    assert(!AbandonImport(Group(3U), 3U, ended) && !AbandonImport(Group(2U), 1U, ended));
    // A copy that took over is in the map and stays.
    moved.successors = cluster.plan.targets;
    const auto published = CloseChange(cluster.map, 1U, moved).value();
    assert(!AbandonImport(cluster.target, 3U, published));

    // A full group takes no new range and can still finish its changes.
    Cluster full;
    full.Begin();
    LocalRange old;
    old.map = "terrain";
    old.state = RangeState::kRetired;
    old.change = old.freeze = 1U;
    old.successors.push_back({100000U, Id(2U), old.box});
    auto target = Group(3U);
    for (RangeId id = 1000U; target.ranges.size() < kMaxHeldRanges; ++id) target.ranges.emplace(id, old);
    const auto open = AnswerAbout(full.source, 1U, 1U);
    Refused("range_limit", [&] { (void)BeginImport(target, 3U, 1U, full.plan, open); });
    target.ranges.erase(target.ranges.find(1000U));
    target = BeginImport(target, 3U, 1U, full.plan, open).value();
    CheckRangeRecords(target);
    assert(target.ranges.size() == kMaxHeldRanges && kMaxHeldRanges < kMaxLocalRanges);
}

void OldRecordsMakeRoom() {
    auto records = Group(3U);
    LocalRange range;
    range.map = "terrain";
    range.state = RangeState::kRetired;
    range.freeze = 1U;
    range.published = true;
    RangePart successor;
    successor.range = 100000U;
    successor.group = Id(2U);
    range.successors.push_back(successor);
    for (std::uint64_t i = 1U; i <= kMaxDroppedRanges + 1U; ++i) {
        // Range 2 has the oldest change, and range 1 is not dropped yet.
        range.change = i == 2U ? 1U : i + 1U;
        range.dropped = i != 1U;
        records.ranges.emplace(i, range);
    }
    RangeReport report;
    report.range = successor.range;
    report.active = true;
    const std::vector<RangeReport> reports{report};
    assert(DropRange(records, 1U, reports, kMaxDroppedRanges + 1U).value().ranges.size() == kMaxDroppedRanges + 1U);
    const auto next = DropRange(records, 1U, reports).value();
    // Requests for a record that made room are late.
    assert(!DropRange(next, 2U, reports) && !MarkPublished(next, 2U, Group(1U)));
    assert(next.ranges.size() == kMaxDroppedRanges && !next.ranges.contains(2U) && next.ranges.at(1U).dropped);
    CheckRangeRecords(next);
}
// What a restarted group finds in the answers of the others while the split is open.
void AfterARestart() {
    using Sign = PutBackSign::Kind;
    using Own = std::map<RangeId, std::vector<RangeEnd>>;
    using Answers = std::map<RangeChangeId, RangeAnswer>;
    const auto now = [](std::uint64_t revision) { return Own{{1U, Ends(revision)}}; };
    const auto kinds = [](const std::vector<PutBackSign>& signs) {
        std::vector<Sign> found;
        for (const auto& sign : signs) {
            assert(!sign.text.empty() && sign.text.size() < kMaxStoppedBytes);
            found.push_back(sign.kind);
        }
        return found;
    };
    using Found = std::vector<Sign>;
    const auto untouched = Group(2U);

    // Without a change, before the plan arrives, and while the targets copy, all is well.
    Cluster cluster;
    auto view = ViewFor(cluster.map, Id(2U));
    assert(view.ranges == std::vector<RangeId>{1U} && view.changes.empty() && view.closed == 0U && view.last_range == 1U);
    assert(QuestionsFor(untouched, view).empty() && PutBackSigns(untouched, view, {}, {}, now(5U)).empty());
    cluster.Begin();
    view = ViewFor(cluster.map, Id(2U));
    assert(PutBackSigns(untouched, view, {}, {}, now(5U)).empty());
    const auto questions = QuestionsFor(cluster.source, view);
    // Its own copy asks this group itself.
    assert(questions == (std::vector<GroupQuestion>{{Id(2U), 2U, 1U, true}, {Id(3U), 3U, 1U, true}, {Id(2U), 1U, 1U, false}}));
    auto reports = cluster.Reports();
    reports[1].through = Ends(5U);
    assert(PutBackSigns(cluster.source, view, reports, {}, now(5U)).empty());

    // A target has a copy of a change that is not known here, or later writes.
    assert(kinds(PutBackSigns(untouched, view, reports, {}, now(5U))) == (Found{Sign::kUnknownCopy, Sign::kUnknownCopy}));
    assert(kinds(PutBackSigns(cluster.source, view, reports, {}, now(4U))) == Found{Sign::kLaterWrites});
    const auto serving = cluster.source;
    cluster.Freeze(50U);
    const auto frozen = cluster.source;
    cluster.Complete(50U);
    reports = cluster.Reports();
    assert(PutBackSigns(frozen, view, reports, {}, now(50U)).empty());
    assert(kinds(PutBackSigns(serving, view, reports, {}, now(50U))) == (Found{Sign::kLaterFreeze, Sign::kLaterFreeze}));

    // A target serves, or the change ended in the map.
    const auto complete = cluster.source;
    const auto before = cluster.target;
    cluster.source = HandOver(cluster.source, 1U, reports).value();
    const auto moved = AnswerAbout(cluster.source, 1U, 1U);
    cluster.target = FinishImport(cluster.target, 3U, moved).value();
    reports = {ReportOf(cluster.target, 3U).value()};
    assert(kinds(PutBackSigns(complete, view, reports, {}, now(50U))) == Found{Sign::kServingCopy});
    assert(kinds(LaterSigns(complete, view, {1U}, reports, {}, now(50U))) == Found{Sign::kServingCopy});
    assert(LaterSigns(complete, view, {}, reports, {}, now(50U)).empty());
    cluster.map = CloseChange(cluster.map, 1U, moved).value();
    view = ViewFor(cluster.map, Id(2U));
    assert(view.closed == 1U && view.changes.empty() && view.ranges == std::vector<RangeId>{2U});
    assert(kinds(PutBackSigns(complete, view, {}, {}, now(50U))) == Found{Sign::kOtherOwner});
    assert(kinds(PutBackSigns(untouched, view, {}, {}, now(5U))) == (Found{Sign::kClosedChange, Sign::kMissingRange, Sign::kOtherOwner}));

    // The other side. Between the hand-over and the activation all is well.
    const auto target_view = ViewFor(cluster.map, Id(3U));
    assert(QuestionsFor(before, target_view) == (std::vector<GroupQuestion>{{Id(2U), 1U, 1U, false}}));
    assert(PutBackSigns(before, target_view, {}, Answers{{1U, moved}}, {}).empty());
    auto earlier = before;
    earlier.ranges.at(3U).freeze = 0U;
    earlier.ranges.at(3U).begins.clear();
    assert(kinds(PutBackSigns(earlier, target_view, {}, Answers{{1U, moved}}, {})) == Found{Sign::kMovedCopy});
    Refused("range_differs", [&] { (void)FinishImport(earlier, 3U, moved); });
    auto dropped = moved;
    dropped.dropped = true;
    // The source released changes after revision 40 that this copy has, or not.
    auto released = AnswerAbout(frozen, 1U, 1U);
    released.released = Ends(45U);
    const auto copy_has = [](std::uint64_t revision) { return Own{{3U, Ends(revision)}}; };
    assert(PutBackSigns(before, target_view, {}, Answers{{1U, released}}, copy_has(45U)).empty());
    assert(kinds(PutBackSigns(before, target_view, {}, Answers{{1U, released}}, copy_has(44U))) == Found{Sign::kReleasedWrites});
    assert(kinds(PutBackSigns(before, target_view, {}, Answers{{1U, dropped}}, {})) == Found{Sign::kMovedCopy});
    Refused("range_differs", [&] { (void)FinishImport(before, 3U, dropped); });

    // Only once, and with a reason.
    const auto stopped = StopGroup(untouched, "why").value();
    assert(stopped.cluster->stopped == "why" && !StopGroup(stopped, "again"));
    assert(StopGroup(untouched, std::string(1000U, 'x')).value().cluster->stopped.size() == kMaxStoppedBytes);
}

// A tool that stops between two groups leaves an old table, and that is no evidence.
void OldTables() {
    const auto table = [](std::uint8_t id) {
        TableRecord record;
        record.map = "terrain";
        record.id = Id(id);
        return record;
    };
    auto map = Group(1U);
    map.tables.emplace("world", table(8U));
    map.dropped_tables.push_back(Id(7U));
    map.dropped_tables.push_back(Id(6U));
    auto here = Group(2U);
    here.tables.emplace("world", table(7U));
    here.tables.emplace("caves", table(6U));
    here.tables.emplace("later", table(5U));
    const auto view = ViewFor(map, Id(2U));
    assert(DroppedElsewhere(here, view) == (std::set<std::string>{"caves", "world"}));
    assert(PutBackSigns(here, view, {}, {}, {{1U, Ends(5U)}}).empty());
    here.tables.at("world").id = Id(8U);
    here.tables.erase("caves");
    assert(DroppedElsewhere(here, view).empty());
    assert(CountUserChange(here).cluster->definitions == here.cluster->definitions + 1U && CountUserChange({}) == RangeRecords{});
}

// A cancelled change ended with its source alone, also if its plan never arrived there.
void ACancelIsKnown() {
    Cluster cluster;
    cluster.map = PlanSplit(cluster.map, 1U, 0U, 0, Id(3U));
    cluster.source = CancelChange(cluster.source, 1U, 1U).value();
    assert(cluster.source.cluster->last_change == 1U);
    cluster.map = CloseChange(cluster.map, 1U, AnswerAbout(cluster.source, 1U, 1U)).value();
    assert(cluster.map.groups.at(Id(2U)).closed == 1U && cluster.map.groups.at(Id(3U)).closed == 0U);
    const std::map<RangeId, std::vector<RangeEnd>> own{{1U, Ends(5U)}};
    assert(PutBackSigns(cluster.source, ViewFor(cluster.map, Id(2U)), {}, {}, own).empty());
    assert(!PutBackSigns(Group(2U), ViewFor(cluster.map, Id(2U)), {}, {}, own).empty());
}

// What the others know shows that the map group was put back.
void TheMapGroupRestarts() {
    Cluster cluster;
    const auto old = cluster.map;
    cluster.Begin();
    assert(OldMapSign(cluster.source, cluster.map).empty() && OldMapSign(cluster.target, cluster.map).empty());
    assert(!OldMapSign(cluster.source, old).empty() && !OldMapSign(cluster.target, old).empty() && OldMapSign(Group(3U), old).empty());
    const auto heard = HearVersion(Group(3U), 2U).value();
    assert(heard.cluster->version == 2U && !HearVersion(heard, 2U) && !OldMapSign(heard, old).empty());
    Refused("range_differs", [&] { (void)HearVersion(old, 2U); });

    const auto counted = HearDefinitions(old, Id(3U), 4U).value();
    assert(!HearDefinitions(counted, Id(3U), 4U) && !HearDefinitions(counted, Id(9U), 4U));
    assert(!PutBackSigns(Group(3U), ViewFor(counted, Id(3U)), {}, {}, {}).empty());
}

// Nothing that a removed group could know is given out again, and it does not return.
void ARemovedGroup() {
    constexpr std::uint64_t kFar = std::uint64_t{1} << 32U;
    Cluster cluster;
    cluster.Begin();
    const auto removed = RemoveGroup(cluster.map, Id(3U)).value();
    assert(removed.groups.at(Id(3U)).removed && !RemoveGroup(removed, Id(3U)));
    assert(removed.cluster->last_range == cluster.map.cluster->last_range + kFar && removed.cluster->last_change == 1U + kFar);
    Refused("group_removed", [&] { (void)ViewFor(removed, Id(3U)); });
    Refused("unknown_group", [&] { (void)ViewFor(removed, Id(9U)); });
    Refused("unknown_group", [&] { (void)RemoveGroup(removed, Id(9U)); });
    Refused("unknown_group", [&] { (void)PlanMove(RemoveGroup(Group(1U), Id(3U)).value(), 1U, Id(3U)); });
    assert(IsInvalid([&] { (void)RemoveGroup(removed, Id(1U)); }));
    // The source asks only itself.
    assert(QuestionsFor(cluster.source, ViewFor(removed, Id(2U))) == (std::vector<GroupQuestion>{{Id(2U), 2U, 1U, true}, {Id(2U), 1U, 1U, false}}));
}

}  // namespace

int main() {
    Plans();
    AfterARestart();
    OldTables();
    ACancelIsKnown();
    TheMapGroupRestarts();
    ARemovedGroup();
    WholeSplit();
    Cancels();
    NewMaps();
    Mismatches();
    ReusedChange();
    RevisionsNeverFall();
    CopiesWithoutASource();
    OldRecordsMakeRoom();
    std::cout << "range change tests passed\n";
    return 0;
}
