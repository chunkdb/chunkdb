#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "range_map.hpp"
#include "range_records.hpp"

namespace chunkdb {

// The rules for the steps of a split or a move. The map group plans it, each
// target group copies its part of the range, and the group that has the range
// decides alone when it ends (docs/storage-format/ranges.md).
//
// Each rule takes the records of one group and returns those after the step,
// which the leader of that group writes as one log entry. It returns nothing if
// the step is already done, is no longer wanted or cannot be done yet, so every
// request may come late, twice or not at all. It throws RangeStepRefusedError if
// the request does not fit these records.
//
// The caller's conditions:
// - The records are those after the last entry of the leader's log, committed
//   or not. The leader has every entry of the terms before it.
// - A plan, an answer or a report comes from records that another group has
//   committed. Any member can give one, also a member that is behind. Only the
//   answer for BeginImport and the reports for DropRange and Confirm have to come from
//   the leader in office. After the new range and its record are gone, an old answer
//   could begin it again.
// - A group whose members all restarted could have been put back to an older state. Its
//   leader changes no range, answers no BeginImport and serves nothing before Confirm.
inline constexpr std::size_t kMaxGroupChanges = 2U;
inline constexpr std::size_t kMaxGroupMapRanges = 64U;
inline constexpr std::size_t kMaxDroppedRanges = 4096U;
// Records of ranges in a group before it takes no new one. A reader accepts
// more, so a full group can still finish its changes.
inline constexpr std::size_t kMaxHeldRanges = 8192U;

class RangeStepRefusedError : public std::runtime_error {
  public:
    RangeStepRefusedError(const char* reason, const std::string& message) : std::runtime_error(message), reason_(reason) {}
    // For the client: range_busy, group_busy, unknown_range, unknown_group,
    // range_limit, range_differs or range_detached.
    [[nodiscard]] const char* reason() const noexcept { return reason_; }

  private:
    const char* reason_;
};

// The records with a new cluster whose maps are in this group. A repeat with the same
// name returns nothing if it may. These two throw TableArgumentError with cluster_exists,
// no_cluster, not_map_group, map_exists or range_limit.
[[nodiscard]] std::optional<RangeRecords> MakeCluster(const RangeRecords& records, const StoreId& cluster, const StoreId& group,
    const GroupRecord& own, bool if_not_exists);
// On the map group: a new map with one range over all coordinates, which this group has.
[[nodiscard]] std::optional<RangeRecords> AddRangeMap(const RangeRecords& records, const std::string& map, std::uint8_t dims,
    bool if_not_exists);
// Throws TableArgumentError with no_cluster or not_map_group unless this group has the maps.
void RequireMapGroup(const RangeRecords& records);
// The map version counts every change of what clients read from the map group: its groups,
// maps and tables. A client never goes back, so the leader passes each step of the
// records through this one before it stages the entry.
[[nodiscard]] RangeRecords WithMapVersion(const RangeRecords& before, RangeRecords after);

// On the map group. A split keeps the lower part on the group of the range.
// They always return new records, and throw std::invalid_argument for a split or
// a move that changes nothing.
[[nodiscard]] RangeRecords PlanSplit(const RangeRecords& records, RangeId range, std::uint8_t axis, std::int64_t at,
    const StoreId& upper_group);
[[nodiscard]] RangeRecords PlanMove(const RangeRecords& records, RangeId range, const StoreId& group);

// A table of a map as one group knows it.
struct RangeTable {
    std::string name{};
    StoreId id{};
    std::uint64_t version = 0U;
    crypto::Sha256Digest definition{};
    friend bool operator==(const RangeTable&, const RangeTable&) = default;
};

// What the group of a range says about one change of it.
struct RangeAnswer {
    enum class Kind : std::uint8_t {
        // This member has not heard of the change yet. Ask again.
        kUnknown = 1U,
        kOpen = 2U,
        kFrozen = 3U,
        // The range ended with this freeze. This never changes again.
        kMoved = 4U,
        // The change is over and the range stays. This never changes again.
        kCancelled = 5U,
    };
    Kind kind = Kind::kUnknown;
    // Of the group that answers. An answer of an earlier life counts for nothing.
    std::uint64_t life = 0U;
    // Of a frozen or moved range.
    std::uint64_t freeze = 0U;
    // Of a frozen range, for each table.
    std::vector<RangeEnd> ends{};
    // Who takes the range, unless the answer is unknown or cancelled. A change
    // of one range has the same successors for good. They tell this change from
    // another one to which a rebuilt map gave the same ID.
    std::vector<RangePart> successors{};
    // Of an open change: the tables of the map, in ascending name order. They stay as
    // they are until the change ends.
    std::vector<RangeTable> tables{};
    friend bool operator==(const RangeAnswer&, const RangeAnswer&) = default;
};
[[nodiscard]] RangeAnswer AnswerAbout(const RangeRecords& records, RangeId range, RangeChangeId change);

// On the map group: publishes the new ranges, or forgets a cancelled plan. It
// refuses with range_differs if the range went to others than the plan says.
[[nodiscard]] std::optional<RangeRecords> CloseChange(const RangeRecords& records, RangeChangeId change,
    const RangeAnswer& answer);
// Whether the map group gave out this ID and has no open change with it.
[[nodiscard]] bool IsClosed(const RangeRecords& records, RangeChangeId change) noexcept;

// On the group of the range.
[[nodiscard]] std::optional<RangeRecords> AcceptPlan(const RangeRecords& records, RangeChangeId change, const RangePlan& plan);
// `ends` has the last revision of every table in the range, after all writes
// before this entry in the log. An end below the beginning of the same table is
// refused, because revisions would fall.
[[nodiscard]] std::optional<RangeRecords> FreezeRange(const RangeRecords& records, RangeId range, RangeChangeId change,
    std::vector<RangeEnd> ends);
// Ends freeze number `freeze` because a target did not follow in time.
[[nodiscard]] std::optional<RangeRecords> ThawRange(const RangeRecords& records, RangeId range, std::uint64_t freeze);
// Does nothing after the hand-over. Before the plan arrived, it keeps the plan
// from being accepted later.
[[nodiscard]] std::optional<RangeRecords> CancelChange(const RangeRecords& records, RangeId range, RangeChangeId change);

// What the group of a new range says about it.
struct RangeReport {
    RangeId range = 0U;
    // The range serves here, or did.
    bool active = false;
    // There is no copy, and the change makes none any more. See EndImport.
    bool ended = false;
    // Everything through these ends is on a quorum. For a copy only.
    std::uint64_t freeze = 0U;
    std::vector<RangeEnd> ends{};
    // For Confirm: how far the copy has followed each table of the source.
    std::vector<RangeEnd> through{};
    friend bool operator==(const RangeReport&, const RangeReport&) = default;
};
// Nothing if this member does not know the range yet.
[[nodiscard]] std::optional<RangeReport> ReportOf(const RangeRecords& records, RangeId range);

// The decision: the range ends here for good. It needs a report of every target
// for the present freeze.
[[nodiscard]] std::optional<RangeRecords> HandOver(const RangeRecords& records, RangeId range,
    std::span<const RangeReport> reports);
// `map` are records of the map group that no longer have the change or the range.
[[nodiscard]] std::optional<RangeRecords> MarkPublished(const RangeRecords& records, RangeId range, const RangeRecords& map);
// Removes the data of a range after every successor serves. The record stays
// until `keep` others with later changes are dropped.
[[nodiscard]] std::optional<RangeRecords> DropRange(const RangeRecords& records, RangeId range,
    std::span<const RangeReport> reports, std::size_t keep = kMaxDroppedRanges);

// On the group of a new range. The import begins only while the source has the
// change open, so that a late plan leaves no copy behind. Both groups have to know the
// same tables of the map with the same definitions, or the copy would miss a change
// that its group answered already. It refuses with range_differs otherwise, and then
// only the end of the change lets the older group catch up.
[[nodiscard]] std::optional<RangeRecords> BeginImport(const RangeRecords& records, RangeId range, RangeChangeId change,
    const RangePlan& plan, const RangeAnswer& answer);
// `applied` has the revision through which each table of the source is here. It
// has to be exactly the end of a frozen range.
[[nodiscard]] std::optional<RangeRecords> CompleteImport(const RangeRecords& records, RangeId range, const RangeAnswer& answer,
    const std::vector<RangeEnd>& applied);
// Serves the range after the hand-over. Removes the copy after a cancel, or if
// the range went to others. New revisions of a table start above the revision in
// `begins`.
[[nodiscard]] std::optional<RangeRecords> FinishImport(const RangeRecords& records, RangeId range, const RangeAnswer& answer);
// Removes a copy whose source has no record any more. `map` are records of the
// map group: the change is closed there, and the map has neither the source nor
// this range. So the source ended with another change.
[[nodiscard]] std::optional<RangeRecords> AbandonImport(const RangeRecords& records, RangeId range, const RangeRecords& map);

// The steps after a restart of all members of a group. Its files can be older than what the
// other groups know, for example after a restore of its disks, and then it could serve a
// range that another group has. So its leader serves nothing until these steps are done:
// 1. It asks the leader of the map group, which writes StartLife and answers with ViewFor
//    once that entry is committed.
// 2. For each of its ranges with an open change it asks the leaders of all targets. If
//    Confirm has set `ending` by then, they write EndImport before they answer.
// 3. It proves that it still leads and writes Confirm.
// A range whose change is not settled stays detached, and the leader begins again.
// What the map group gives to one group.
struct ClusterView {
    std::uint64_t life = 0U;
    std::uint64_t map_life = 0U;
    RangeId last_range = 0U;
    RangeChangeId last_change = 0U;
    // Its ranges in the maps, and those that open changes make in it.
    std::vector<RangeId> ranges{};
    std::vector<RangeId> copies{};
    // The open changes of its ranges.
    std::map<RangeChangeId, RangePlan> changes{};
    friend bool operator==(const ClusterView&, const ClusterView&) = default;
};
// On the map group. `held` is the life that the group has. A life has the number of the
// map life in its upper half, so it is above every one of before a restart of the map
// group. Refuses with unknown_group.
[[nodiscard]] RangeRecords StartLife(const RangeRecords& records, const StoreId& group, std::uint64_t held);
[[nodiscard]] ClusterView ViewFor(const RangeRecords& records, const StoreId& group);
// The map group could have been put back too. After a restart of all of its members it
// gives out no ID and no view before these steps are done:
// 1. Its leader writes StartMapLife, which renews the open plans.
// 2. The leader of every group writes TakeMapLife and answers with its records once that
//    entry is committed. From then on the group takes no plan of an earlier life. If a group
//    has this life or a higher one, the leader begins again above it.
// 3. No group knows more than the map group. Otherwise the map has to be built again.
[[nodiscard]] RangeRecords StartMapLife(const RangeRecords& records, std::uint64_t held);
// Refuses with range_differs if the group has this life or a higher one.
[[nodiscard]] RangeRecords TakeMapLife(const RangeRecords& records, std::uint64_t life);
// Whether the group took part in something that these records of the map group do not know.
[[nodiscard]] bool KnowsMore(const RangeRecords& group, const RangeRecords& map);
// On a target: gives up the copy for good, unless it serves already. `life` is that of the
// source which asks. A request from before the import began does nothing.
[[nodiscard]] std::optional<RangeRecords> EndImport(const RangeRecords& records, RangeId range, RangeChangeId change,
    std::uint64_t life);
// On the restarted group. `own` has the last revision of each table in each of its ranges
// now, a copy as far as it has followed. The view of an older map is refused with
// range_differs. A detached range with an open change waits:
// - for the answer of every target, or
// - for an operator, if a target has a revision that is missing here. Then this group was
//   put back and would lose acknowledged writes.
[[nodiscard]] RangeRecords Confirm(const RangeRecords& records, const ClusterView& view, std::span<const RangeReport> reports,
    const std::map<RangeId, std::vector<RangeEnd>>& own);
// Whether a target has a revision that is not in `own`.
[[nodiscard]] bool TargetIsAhead(std::span<const RangeReport> reports, const RangePlan& plan, const std::vector<RangeEnd>& own);

}  // namespace chunkdb
