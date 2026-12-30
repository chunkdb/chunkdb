#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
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
// - The records are those after the last entry of the leader's log, committed or not. The
//   leader has every entry of the terms before it: the first entry of its own term is
//   committed and everything before that is applied.
// - A plan, an answer or a report has committed facts from the leader in office of the
//   other group, after it proved that it still leads. It counts only as the answer to a
//   question that this very leader asked, however late it comes.
// - A group whose members all restarted could have been put back to an older state. Its
//   leader begins no step, answers nothing but the questions below and serves nothing
//   before it has asked the other groups (see below). A group with `stopped` in its
//   record does so until an operator decides.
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
    // range_limit, range_differs or group_removed.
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
    // Of a frozen or moved range.
    std::uint64_t freeze = 0U;
    // Of a frozen range, for each table.
    std::vector<RangeEnd> ends{};
    // Who takes the range, unless the answer is unknown or cancelled. A change
    // of one range has the same successors for good. They tell this change from
    // another one to which a rebuilt map gave the same ID.
    std::vector<RangePart> successors{};
    // Of a moved range: its data is gone, so every successor served.
    bool dropped = false;
    // For a target that restarted: the revision of each table through which this group
    // keeps the changes of the range no longer, because every target had them.
    // AnswerAbout does not know it.
    std::vector<RangeEnd> released{};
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
    // Everything through these ends is on a quorum. For a copy only.
    std::uint64_t freeze = 0U;
    std::vector<RangeEnd> ends{};
    // For a source that restarted: the last revision of each table of the source that the
    // copy has. ReportOf does not know it.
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

// After a restart of all members of a group. Its files can be older than what the other
// groups know, for example after a restore of its disks. The group cannot see that, and it
// does not try to repair it: whatever shows it stops the group, and an operator decides.
// 1. The leader asks the leader of the map group, which answers with ViewFor.
// 2. It asks the other groups of QuestionsFor. A range whose targets have not all answered
//    waits and serves nothing. The other ranges do not wait for them. The members of the
//    group know these open changes, so the next leader asks only about them. While a
//    leader waits it reads the view again, because an operator can remove a group.
// 3. Without a PutBackSign the group goes on as after any crash. Otherwise its log gets
//    StopGroup, and none of its ranges serves, because they all share this one log.
// A leader that answers such a question first forgets all plans, answers and reports of the
// group that asks, received or still under way, and asks for them again later. Then it
// commits everything in its own log, and only then it answers. So nothing that the group
// said before the restart has an effect after the answer.
// A map group whose members all restarted first asks every group in its records that is not
// removed. An OldMapSign stops it. Before that it gives out no ID and no view.

// What the map group knows of one group.
struct ClusterView {
    std::uint64_t version = 0U;
    RangeId last_range = 0U;
    RangeChangeId last_change = 0U;
    // As in the record of the group.
    RangeChangeId closed = 0U;
    std::uint64_t definitions = 0U;
    // Its ranges in the maps, in ascending order.
    std::vector<RangeId> ranges{};
    // The open changes in which it is the source or a target.
    std::map<RangeChangeId, RangePlan> changes{};
    std::vector<StoreId> removed{};
    // The sharded tables, and those that were dropped.
    std::map<std::string, StoreId> tables{};
    std::vector<StoreId> dropped_tables{};
    friend bool operator==(const ClusterView&, const ClusterView&) = default;
};
// Refuses with unknown_group or group_removed.
[[nodiscard]] ClusterView ViewFor(const RangeRecords& records, const StoreId& group);

struct GroupQuestion {
    StoreId group{};
    RangeId range = 0U;
    RangeChangeId change = 0U;
    // The answer is ReportOf for a target, and AnswerAbout for a source.
    bool target = false;
    friend bool operator==(const GroupQuestion&, const GroupQuestion&) = default;
};
// Nobody answers for a removed group, so there is no question for it.
[[nodiscard]] std::vector<GroupQuestion> QuestionsFor(const RangeRecords& records, const ClusterView& view);

// Something that no crash and no late message can lead to.
struct PutBackSign {
    enum class Kind : std::uint8_t {
        kClosedChange = 1U,
        kDefinitions,
        kMissingRange,
        kOtherOwner,
        kEndedChange,
        // Of a copy in another group.
        kUnknownCopy,
        kServingCopy,
        kLaterFreeze,
        kLaterWrites,
        // Of a copy in this group.
        kMovedCopy,
        kReleasedWrites,
    };
    Kind kind = Kind::kClosedChange;
    // For SHOW CLUSTER and the log.
    std::string text{};
};
// `reports` and `answers` are those that have come. `own` has the last revision of each
// table in each range that serves here, and of the source in each copy. Empty if nothing
// speaks against these records.
[[nodiscard]] std::vector<PutBackSign> PutBackSigns(const RangeRecords& records, const ClusterView& view,
    std::span<const RangeReport> reports, const std::map<RangeChangeId, RangeAnswer>& answers,
    const std::map<RangeId, std::vector<RangeEnd>>& own);
// The part about ranges that are in the maps and not here. Also for a group that works
// already and still waits, as soon as it gets a new view.
[[nodiscard]] std::vector<PutBackSign> MissingRanges(const RangeRecords& records, const ClusterView& view);
// The part that such a group learns from later answers about these changes.
[[nodiscard]] std::vector<PutBackSign> LaterSigns(const RangeRecords& records, const ClusterView& view,
    const std::set<RangeChangeId>& open, std::span<const RangeReport> reports, const std::map<RangeChangeId, RangeAnswer>& answers,
    const std::map<RangeId, std::vector<RangeEnd>>& own);
// The sharded tables here that the cluster dropped, or whose name has another table by now.
// That is no evidence: a tool can stop between two groups. The group refuses statements on
// them until the DROP TABLE arrives, because their rows are old.
[[nodiscard]] std::set<std::string> DroppedElsewhere(const RangeRecords& records, const ClusterView& view);
// What `group` knows that the map group does not. Empty if there is nothing.
[[nodiscard]] std::string OldMapSign(const RangeRecords& group, const RangeRecords& map);
[[nodiscard]] std::optional<RangeRecords> StopGroup(const RangeRecords& records, std::string reason);

// On every other group, whenever the map group tells its version.
[[nodiscard]] std::optional<RangeRecords> HearVersion(const RangeRecords& records, std::uint64_t version);
// The users of a group have no record here, but a rollback can bring back a right that was
// taken away. So an entry that changes them counts like a new definition.
[[nodiscard]] RangeRecords CountUserChange(const RangeRecords& records);
// On the map group, whenever another one tells its count.
[[nodiscard]] std::optional<RangeRecords> HearDefinitions(const RangeRecords& records, const StoreId& group,
    std::uint64_t definitions);
// On the map group, by an operator who has stopped all members of the group for good. The
// map group can have been put back itself, so it goes on far above the numbers that the
// group could know. The ranges of the group stay in the maps, and nobody serves them.
[[nodiscard]] std::optional<RangeRecords> RemoveGroup(const RangeRecords& records, const StoreId& group);

}  // namespace chunkdb
