#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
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
// What a group does after all of its members restarted, when the split is open.
void AfterARestart() {
    using Own = std::map<RangeId, std::vector<RangeEnd>>;
    const auto now = [](std::uint64_t revision) { return Own{{1U, Ends(revision)}, {2U, Ends(revision)}}; };
    const auto view = [](RangeRecords& map, const RangeRecords& group) {
        map = StartLife(map, group.cluster->group, group.cluster->life);
        return ViewFor(map, group.cluster->group);
    };
    const auto idle = [](RangeId range) {
        RangeReport report;
        report.range = range;
        return report;
    };

    // Without a change the range goes on, and no plan of before can begin any more.
    Cluster cluster;
    auto first = view(cluster.map, cluster.source);
    assert(first.life == 1U && first.ranges == std::vector<RangeId>{1U} && first.changes.empty() && first.copies.empty());
    auto served = Confirm(cluster.source, first, {}, now(5U));
    assert(served.cluster->life == 1U && served.ranges.at(1U).writable());
    // The same view does not count twice.
    Refused("range_differs", [&] { (void)Confirm(served, first, {}, now(5U)); });
    auto stranger = first;
    stranger.life = 2U;
    stranger.ranges.clear();
    const auto gone = Confirm(served, stranger, {}, now(5U));
    assert(gone.ranges.at(1U).detached && !gone.ranges.at(1U).readable() && AnswerAbout(gone, 1U, 1U).kind == Kind::kUnknown);
    stranger.life = 3U;
    stranger.ranges = {1U};
    assert(Confirm(gone, stranger, {}, now(5U)).ranges.at(1U).writable());
    Refused("unknown_group", [&] { (void)StartLife(cluster.map, Id(9U), 0U); });

    // The source waits for both targets, writes that it ends the change, and serves once
    // both have given up.
    cluster.Begin();
    cluster.Freeze(50U);
    auto open = view(cluster.map, cluster.source);
    assert(open.changes.size() == 1U && open.copies == std::vector<RangeId>{2U});
    std::vector<RangeReport> reports{idle(2U)};
    auto waits = Confirm(cluster.source, open, reports, now(50U));
    assert(waits.ranges.at(1U).detached && waits.ranges.at(1U).ending == 0U && waits.ranges.at(2U).state == RangeState::kImporting);
    Refused("range_detached", [&] { (void)AcceptPlan(waits, 2U, cluster.plan); });
    assert(!HandOver(waits, 1U, reports) && !ThawRange(waits, 1U, 1U));
    reports.push_back(idle(3U));
    ++open.life;
    waits = Confirm(waits, open, reports, now(50U));
    assert(waits.ranges.at(1U).detached && waits.ranges.at(1U).ending == 1U);
    // A copy that began later than the request stays.
    assert(EndImport(cluster.target, 3U, 1U, 0U) && !EndImport(cluster.target, 3U, 2U, 0U));
    auto later = cluster.target;
    later.ranges.at(3U).source_life = 7U;
    assert(!EndImport(later, 3U, 1U, 6U) && EndImport(later, 3U, 1U, 7U));
    for (auto& report : reports) report.ended = true;
    ++open.life;
    const auto over = Confirm(waits, open, reports, now(50U));
    assert(over.ranges.at(1U).writable() && !over.ranges.at(1U).changing() && over.ranges.at(1U).ends.empty());
    const auto cancelled = AnswerAbout(over, 1U, 1U);
    assert(cancelled.kind == Kind::kCancelled && cancelled.life == open.life);
    // The map group takes only answers of the last life.
    for (std::uint64_t held = 1U; held < open.life; held = cluster.map.groups.at(Id(2U)).life) cluster.map = StartLife(cluster.map, Id(2U), held);
    auto earlier = cancelled;
    earlier.life = open.life - 1U;
    assert(!CloseChange(cluster.map, 1U, earlier) && CloseChange(cluster.map, 1U, cancelled));

    // A target has writes that the source lacks, so an operator has to decide.
    reports = {idle(2U), idle(3U)};
    reports[1].through = Ends(49U);
    assert(!TargetIsAhead(reports, cluster.plan, Ends(49U)) && TargetIsAhead(reports, cluster.plan, Ends(48U)));
    const auto behind = Confirm(cluster.source, open, reports, now(48U));
    assert(behind.ranges.at(1U).detached && behind.ranges.at(1U).ending == 0U);

    // Both targets have all of a freeze after which this group knows nothing. It hands over.
    cluster.Complete(50U);
    reports = {ReportOf(cluster.source, 2U).value(), ReportOf(cluster.target, 3U).value()};
    auto forgot = cluster.source;
    forgot.ranges.at(1U).state = RangeState::kServing;
    forgot.ranges.at(1U).freeze = 0U;
    forgot.ranges.at(1U).ends.clear();
    for (const auto* const records : {&cluster.source, &forgot}) {
        const auto moved = Confirm(*records, open, reports, now(40U));
        const auto answer = AnswerAbout(moved, 1U, 1U);
        assert(answer.kind == Kind::kMoved && answer.freeze == 1U && answer.successors == cluster.plan.targets);
        assert(moved.ranges.at(1U).ends == Ends(50U));
        assert(FinishImport(cluster.target, 3U, answer).value().ranges.at(3U).writable());
    }
    // After a later freeze it knows that it did not.
    auto thawed = cluster.source;
    thawed.ranges.at(1U).state = RangeState::kServing;
    thawed.ranges.at(1U).ends.clear();
    assert(Confirm(thawed, open, reports, now(60U)).ranges.at(1U).ending == 1U);
    // One target that serves decides.
    reports = {idle(2U), idle(3U)};
    reports[1].active = true;
    const auto ended = Confirm(waits, open, reports, now(40U));
    assert(ended.ranges.at(1U).state == RangeState::kRetired && !ended.ranges.at(1U).detached);

    // A copy that served before the group was put back gets no change of before.
    auto again = cluster.target;
    auto known = ViewFor(cluster.map, Id(3U));
    known.life = 1U;
    known.last_range = 9U;
    known.last_change = 9U;
    again = Confirm(again, known, {}, {});
    assert(again.ranges.at(3U).change == 1U);
    again = FinishImport(again, 3U, AnswerAbout(HandOver(cluster.source, 1U, cluster.Reports()).value(), 1U, 1U)).value();
    auto earlier_plan = cluster.plan;
    earlier_plan.source = {3U, Id(3U), again.ranges.at(3U).box};
    earlier_plan.targets = {{8U, Id(2U), again.ranges.at(3U).box}};
    assert(again.ranges.at(3U).writable() && !AcceptPlan(again, 9U, earlier_plan) && AcceptPlan(again, 10U, earlier_plan));
    assert(AnswerAbout(again, 3U, 9U).kind == Kind::kCancelled);

    // A target drops a copy that neither a map nor an open change has.
    auto nothing = ViewFor(StartLife(Group(1U), Id(3U), 0U), Id(3U));
    nothing.last_range = 3U;
    nothing.last_change = 1U;
    assert(Confirm(cluster.target, nothing, {}, {}).ranges.empty());
    // This map does not know the change that the group took part in.
    Refused("range_differs", [&] { (void)Confirm(cluster.target, ViewFor(StartLife(Group(1U), Id(3U), 0U), Id(3U)), {}, {}); });
}

// A map group that was put back asks every group before it goes on.
void TheMapGroupRestarts() {
    Cluster cluster;
    cluster.Begin();
    assert(!KnowsMore(cluster.source, cluster.map) && !KnowsMore(cluster.target, cluster.map));
    assert(KnowsMore(cluster.source, Group(1U)) && KnowsMore(cluster.target, Group(1U)) && !KnowsMore(Group(3U), Group(1U)));
    const auto map = StartMapLife(cluster.map, 4U);
    assert(map.cluster->map_life == 5U && map.changes.at(1U).life == 5U);
    // A life of now is above every one of before.
    assert(StartLife(map, Id(2U), 9U).groups.at(Id(2U)).life == (std::uint64_t{5} << 32U) + 1U);
    const auto took = TakeMapLife(Group(2U), 5U);
    Refused("range_differs", [&] { (void)TakeMapLife(took, 5U); });
    // A plan of before is still on its way.
    assert(!AcceptPlan(took, 1U, cluster.plan) && AcceptPlan(took, 1U, map.changes.at(1U)));
    const auto open = AnswerAbout(cluster.source, 1U, 1U);
    const auto target = TakeMapLife(Group(3U), 5U);
    assert(!BeginImport(target, 3U, 1U, cluster.plan, open) && BeginImport(target, 3U, 1U, map.changes.at(1U), open));
}

}  // namespace

int main() {
    Plans();
    AfterARestart();
    TheMapGroupRestarts();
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
