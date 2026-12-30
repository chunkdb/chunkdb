#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <exception>
#include <functional>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "range_change.hpp"

// Three replication groups that write, split and move ranges by the rules of
// range_change.hpp. A group is its log: a new leader has every committed entry
// and any beginning of the rest. What one group hears from another comes from
// any records that the other had committed, so an answer can be late, repeated,
// out of order or lost. Each state is checked:
// - every chunk has one owner, and at most one leader takes writes for it;
// - the owner has every committed write of its chunks once and in order;
// - a revision is above all earlier ones of the ranges that had the chunk.
// Maps are lost and built again, also with change IDs that were used before, and
// old records make room.
// Each mutation breaks one rule, and the check that is made for it must find it.
// A second model visits every order of the steps of one small change.
namespace {
using namespace chunkdb;
using Kind = RangeAnswer::Kind;

enum class Mutation {
    kNone,
    // A report counts for every freeze.
    kAnyFreeze,
    // A target serves without the hand-over.
    kNoProof,
    // The ends of a freeze come from the committed entries only.
    kEarlyEnds,
    // An answer has entries that are not committed yet.
    kUncommittedAnswer,
    // A cancel reopens a range that was handed over.
    kLateCancel,
    // A cancelled plan can be accepted again.
    kForgottenCancel,
    // A copy with several cuts is followed from the last one.
    kLastCut,
    // A copied write is applied whatever is there.
    kBlindWrites,
    // A new range does not start its revisions above the old one.
    kLowClock,
    // An answer counts for every plan with the same change ID.
    kAnyPlan,
};
constexpr const char* kOneOwner = "a chunk does not have exactly one owner";
constexpr const char* kTwoWriters = "two leaders take writes for a chunk";
constexpr const char* kLost = "the owner lost a committed write";
constexpr const char* kTwice = "the owner has a write twice";
constexpr const char* kFalling = "a revision is not above the earlier ones";
constexpr const char* kStaysOpen = "a change stays open in a group";
constexpr const char* kOtherMap = "the map differs from the owners";
struct Broken {
    Mutation mutation = Mutation::kNone;
    const char* name = "";
    // Another check can stop a history first. Then another history has to show
    // that this one works.
    std::array<std::string_view, 2> found{};
    // Whether a rebuilt map uses change IDs again.
    bool reuse = false;
    // Where the search begins, only to save time. After a change of the model
    // it goes on to a later seed.
    std::uint64_t first_seed = 1U;
};
constexpr std::array<Broken, 10> kBroken{{
    {Mutation::kAnyFreeze, "any freeze", {kLost, kLost}, false, 3U},
    {Mutation::kNoProof, "no proof", {kOneOwner, kOneOwner}, false, 4U},
    {Mutation::kEarlyEnds, "early ends", {kLost, kLost}, false, 39U},
    {Mutation::kUncommittedAnswer, "uncommitted answer", {kOneOwner, kOneOwner}, false, 1U},
    {Mutation::kLateCancel, "late cancel", {kOneOwner, kTwoWriters}, false, 15U},
    {Mutation::kForgottenCancel, "forgotten cancel", {kStaysOpen, kOtherMap}, false, 42U},
    {Mutation::kLastCut, "last cut", {kLost, kLost}, false, 25U},
    {Mutation::kBlindWrites, "blind writes", {kTwice, kTwice}, false, 1U},
    {Mutation::kLowClock, "low clock", {kFalling, kFalling}, false, 1U},
    {Mutation::kAnyPlan, "any plan", {kOneOwner, kTwoWriters}, true, 15U},
}};

class Violation : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};
void Require(bool condition, const char* detail) {
    if (!condition) throw Violation(detail);
}

constexpr std::size_t kGroups = 3U;
constexpr std::size_t kTables = 2U;
constexpr std::int64_t kFirstX = -2;
constexpr std::int64_t kLastX = 1;
constexpr std::int64_t kLastY = 1;
constexpr std::size_t kMap = 0U;
// So few that old records make room in most histories.
constexpr std::size_t kKeptRecords = 2U;

StoreId GroupId(std::size_t group) {
    StoreId id{};
    id.front() = static_cast<std::uint8_t>(group + 1U);
    return id;
}
std::size_t GroupOf(const StoreId& id) { return static_cast<std::size_t>(id.front()) - 1U; }
std::string TableName(std::size_t table) { return table == 0U ? "blocks" : "lights"; }
StoreId Epoch(RangeId range, std::size_t table) {
    StoreId epoch{};
    epoch.front() = static_cast<std::uint8_t>(table + 1U);
    for (std::size_t i = 0U; i < 8U; ++i) epoch[8U + i] = static_cast<std::uint8_t>(range >> (8U * i));
    return epoch;
}
std::vector<ChunkCoord> MakeSpace() {
    std::vector<ChunkCoord> space;
    for (auto x = kFirstX; x <= kLastX; ++x)
        for (std::int64_t y = 0; y <= kLastY; ++y) space.push_back({x, y, 0});
    return space;
}
const std::vector<ChunkCoord>& Space() {
    static const auto space = MakeSpace();
    return space;
}

// The content of a chunk is the list of the writes to it. A deletion is a write
// like any other here, because its tombstone is copied like a chunk.
struct Cell {
    std::uint64_t revision = 0U;
    std::vector<int> writes{};
    friend bool operator==(const Cell&, const Cell&) = default;
};
using Cells = std::map<ChunkCoord, Cell>;

struct Change {
    std::size_t table = 0U;
    ChunkCoord coord{};
    std::uint64_t before = 0U;
    std::uint64_t revision = 0U;
    int write = 0;
};

// The table store of one table in one range.
struct Part {
    Cells cells{};
    std::uint64_t clock = 0U;
    // Of a copy: whether all chunks are here, and the revision of the source
    // through which its writes are.
    bool copied = false;
    std::optional<std::uint64_t> position{};
};
// What the internal slot of a change keeps: the chunks when the source accepted
// it and the writes since then.
struct Slot {
    RangeChangeId change = 0U;
    std::array<Cells, kTables> base{};
    std::array<std::uint64_t, kTables> from{};
    std::array<std::vector<Change>, kTables> writes{};
};
struct RangeData {
    std::array<Part, kTables> parts{};
    Slot slot{};
};

struct Write {
    RangeId range = 0U;
    std::vector<Change> changes{};
};
struct Copy {
    RangeId range = 0U;
    std::size_t table = 0U;
    std::uint64_t cut = 0U;
    std::vector<std::pair<ChunkCoord, Cell>> cells{};
    bool last = false;
};
// The writes of one source revision that lie in the copied range.
struct Follow {
    RangeId range = 0U;
    std::size_t table = 0U;
    std::uint64_t revision = 0U;
    std::vector<Change> changes{};
};
using SharedRecords = std::shared_ptr<const RangeRecords>;
// A change of the records. Only some have the encoded entry, because its digests
// take most of the time.
struct Step {
    SharedRecords after{};
    std::optional<RangeEntry> entry{};
};
using Entry = std::variant<Step, Write, Copy, Follow>;

// What a member has after some entries of its log.
class State {
  public:
    SharedRecords records = std::make_shared<const RangeRecords>();
    std::map<RangeId, RangeData> data{};

    void Apply(const Entry& entry, Mutation mutation) {
        std::visit([&](const auto& value) { Do(value, mutation); }, entry);
    }

  private:
    void Do(const Step& step, Mutation mutation) {
        const auto& next = *step.after;
        if (step.entry) Require(ApplyRangeEntry(*records, *step.entry) == next, "an entry leads to other records");
        for (const auto& [id, range] : next.ranges) {
            const auto found = records->ranges.find(id);
            const bool known = found != records->ranges.end();
            if (range.dropped) {
                data.erase(id);
                continue;
            }
            auto& here = data[id];
            if (range.changing() && !(known && found->second.changing())) {
                here.slot = Slot{};
                here.slot.change = range.change;
                for (std::size_t i = 0U; i < kTables; ++i) {
                    here.slot.base[i] = here.parts[i].cells;
                    here.slot.from[i] = here.parts[i].clock;
                }
            }
            if (range.readable() && !range.changing()) here.slot = Slot{};
            if (known && found->second.state == RangeState::kImporting && range.readable() && mutation != Mutation::kLowClock)
                for (std::size_t i = 0U; i < kTables; ++i)
                    here.parts[i].clock = std::max(here.parts[i].clock, range.begins.at(i).revision);
        }
        std::erase_if(data, [&](const auto& part) { return !next.ranges.contains(part.first); });
        records = step.after;
    }

    void Do(const Write& write, Mutation) {
        auto& range = data.at(write.range);
        for (const auto& change : write.changes) {
            auto& part = range.parts[change.table];
            auto& cell = part.cells[change.coord];
            Require(cell.revision == change.before, "a write does not follow the revision before it");
            cell.revision = change.revision;
            cell.writes.push_back(change.write);
            part.clock = std::max(part.clock, change.revision);
            if (range.slot.change != 0U) range.slot.writes[change.table].push_back(change);
        }
    }

    void Do(const Copy& copy, Mutation mutation) {
        auto& part = data.at(copy.range).parts[copy.table];
        for (const auto& [coord, cell] : copy.cells) {
            Require(part.cells.emplace(coord, cell).second, "a chunk is copied twice");
            part.clock = std::max(part.clock, cell.revision);
        }
        if (!part.position || copy.cut < *part.position || mutation == Mutation::kLastCut) part.position = copy.cut;
        part.copied = copy.last;
    }

    void Do(const Follow& follow, Mutation mutation) {
        auto& part = data.at(follow.range).parts[follow.table];
        for (const auto& change : follow.changes) {
            auto& cell = part.cells[change.coord];
            if (mutation != Mutation::kBlindWrites) {
                // A repeated entry, or a chunk from a later cut.
                if (cell.revision >= change.revision) continue;
                Require(cell.revision == change.before, "a copied write is missing");
            }
            cell.revision = std::max(cell.revision, change.revision);
            cell.writes.push_back(change.write);
            part.clock = std::max(part.clock, change.revision);
        }
        part.position = std::max(part.position.value(), follow.revision);
    }
};

struct Group {
    std::vector<Entry> log{};
    std::size_t committed = 0U;
    // After the committed entries, and after all entries of the leader.
    State applied{};
    State tail{};
    // Every committed version of the records, oldest first.
    std::vector<SharedRecords> history{};
    std::optional<RangeEntry> last_change{};
    // In the memory of the leader, by range and table: how far it has read the
    // source without an entry, and the cut of the files it copies from.
    std::map<std::pair<RangeId, std::size_t>, std::uint64_t> read{};
    std::map<std::pair<RangeId, std::size_t>, std::uint64_t> cuts{};
    // Without a quorum nothing commits. A group that is down does nothing.
    bool quorum = true;
    bool up = true;
};

// A cluster whose only range is on group `home`.
RangeRecords FirstRecords(std::size_t g, std::size_t home) {
    RangeRecords records;
    ClusterRecord cluster;
    cluster.id = GroupId(100U);
    cluster.map_group = GroupId(kMap);
    cluster.group = GroupId(g);
    if (g == kMap) {
        cluster.version = 1U;
        cluster.last_range = 1U;
        for (std::size_t i = 0U; i < kGroups; ++i) {
            GroupRecord group;
            group.name = "group" + std::to_string(i);
            group.endpoints.push_back("chunks://" + group.name + ":4242");
            records.groups.emplace(GroupId(i), group);
        }
        records.maps.emplace("terrain", MapRecord{RangeMap(2U, 1U, GroupId(home)), {}});
    }
    records.cluster = cluster;
    if (g == home) {
        LocalRange range;
        range.map = "terrain";
        records.ranges.emplace(1U, range);
    }
    return records;
}

struct Client {
    RangeMap map;
    std::uint64_t version = 1U;
};

class World {
  public:
    World(Mutation mutation, std::uint64_t seed, std::size_t home, bool fair) : mutation_(mutation), random_(seed), fair_(fair) {
        for (std::size_t i = 0U; i < kGroups; ++i) {
            const auto records = FirstRecords(i, home);
            if (i == home) groups_[i].applied.data[1U];
            groups_[i].applied.records = std::make_shared<const RangeRecords>(records);
            groups_[i].tail = groups_[i].applied;
            groups_[i].history.push_back(groups_[i].applied.records);
        }
        const auto& first = PublishedMap(*groups_[kMap].applied.records);
        for (std::size_t i = 0U; i < 3U; ++i) clients_.push_back({first});
    }

    // Any order of steps and failures.
    void Run(std::size_t steps, bool reuse) {
        for (std::size_t i = 0U; i < steps; ++i) {
            const auto roll = Below(100U);
            // Most steps go on with the open changes. Otherwise few of them would
            // end before the last step.
            if (roll < 15U) (void)ClientWrite();
            else if (roll < 40U) CommitSome();
            else if (roll < 42U) ChangeLeader(Below(kGroups), true);
            else if (roll < 43U) Fail();
            else if (roll < 47U) (void)PlanSomething();
            else if (roll < 48U) (void)CancelSomething();
            else if (roll < 49U) (void)(reuse || Below(2U) == 0U ? Rebuild(reuse) : AnyStep());
            else (void)AnyStep();
            for (auto& group : groups_)
                if ((!group.up || !group.quorum) && Below(10U) == 0U) group.up = group.quorum = true;
            Check();
        }
    }

    // The next step of the procedure with fresh answers. False when nothing is
    // left to do.
    bool FairStep() {
        const bool stepped = NextStep();
        Check();
        return stepped;
    }

    // Every group works again, and every change must end.
    void Finish() {
        End();
        CheckEnd();
    }
    void End() {
        fair_ = true;
        for (auto& group : groups_) group.up = group.quorum = true;
        for (std::size_t i = 0U; FairStep(); ++i) Require(i < 5000U, "the steps do not end");
    }

    bool ClientWrite() {
        auto& client = clients_[Below(clients_.size() - 1U)];
        const auto& space = Space();
        const auto coord = space[Below(space.size())];
        const auto part = client.map.Find(coord);
        // Sometimes the statement goes to a group that never had the chunk.
        const auto g = Below(5U) == 0U ? Below(kGroups) : GroupOf(part.group);
        std::vector<std::pair<std::size_t, ChunkCoord>> cells{{Below(kTables), coord}};
        if (Below(3U) == 0U) {
            // One draw after the other, so that every compiler makes the same
            // histories.
            const auto table = Below(kTables);
            const std::pair second(table, space[Below(space.size())]);
            if (second != cells.front()) cells.push_back(second);
        }
        if (WriteAt(g, cells)) return true;
        if (g != GroupOf(part.group)) return false;
        const auto* refusal = Seen(g);
        const auto* map = Seen(kMap);
        Learn(client, part, refusal, map);
        return false;
    }

    bool Plan(RangeId range, std::optional<std::int64_t> split_x, std::size_t to) {
        return Try(kMap, [&](const RangeRecords& records) {
            return std::optional(split_x ? PlanSplit(records, range, 0U, *split_x, GroupId(to)) : PlanMove(records, range, GroupId(to)));
        });
    }

    // A crash of the leader or a new election. The new leader has any beginning
    // of the entries that are not committed.
    void ChangeLeader(std::size_t g, bool keep_some) {
        auto& group = groups_[g];
        const auto open = group.log.size() - group.committed;
        const auto kept = group.committed + (keep_some ? Below(open + 1U) : 0U);
        group.log.erase(group.log.begin() + static_cast<std::ptrdiff_t>(kept), group.log.end());
        // A restarted member reads the file, and the log repeats the last entry.
        RangeFile file;
        file.directory = GroupId(200U + g);
        file.applied = {1U, group.committed};
        file.records = *group.applied.records;
        const auto restarted = DecodeRangeFile(EncodeRangeFile(file));
        Require(restarted == file, "the file changes the records");
        if (group.last_change)
            Require(ApplyRangeEntry(restarted.records, *group.last_change) == *group.applied.records, "a repeated entry changes the records");
        changed_ = true;
        group.tail = group.applied;
        for (auto i = group.committed; i < kept; ++i) group.tail.Apply(group.log[i], mutation_);
        group.read.clear();
        group.cuts.clear();
    }

    // One of the failures of the systematic cases, and its end.
    static constexpr std::size_t kInterruptions = 8U;
    void Interrupt(std::size_t kind, std::size_t source, std::size_t target) {
        switch (kind) {
            case 0U: return ChangeLeader(source, false);
            case 1U: return ChangeLeader(target, false);
            case 2U:
                for (std::size_t g = 0U; g < kGroups; ++g) ChangeLeader(g, false);
                return;
            case 3U: (void)Cancel(1U); return;
            case 4U: (void)Thaw(source, 1U); return;
            case 5U: groups_[source].up = false; break;
            case 6U: groups_[target].quorum = false; break;
            default:
                // The first messages come again.
                for (const auto& [id, plan] : plans_) {
                    (void)Accept(id, plan);
                    for (const auto& part : plan.targets) (void)Import(id, plan, part);
                }
                return;
        }
        for (std::size_t i = 0U; i < 12U; ++i) (void)FairStep();
        (void)Thaw(source, 1U);
        for (std::size_t i = 0U; i < 6U; ++i) (void)FairStep();
        groups_[source].up = groups_[target].quorum = true;
    }

    [[nodiscard]] std::uint64_t version() const { return groups_[kMap].applied.records->cluster->version; }

  private:
    [[nodiscard]] std::size_t Below(std::size_t bound) { return static_cast<std::size_t>(random_() % bound); }

    static const RangeMap& PublishedMap(const RangeRecords& records) { return records.maps.at("terrain").map; }

    // Records of a member of the group. In a random history the member can be
    // any number of entries behind.
    [[nodiscard]] const RangeRecords* Seen(std::size_t g) {
        const auto& group = groups_[g];
        if (!group.up) return nullptr;
        if (mutation_ == Mutation::kUncommittedAnswer) return group.tail.records.get();
        if (fair_ || Below(2U) == 0U) return group.history.back().get();
        return group.history[Below(group.history.size())].get();
    }

    bool Stage(std::size_t g, Entry entry) {
        auto& group = groups_[g];
        if (!group.up) return false;
        changed_ = changed_ || std::holds_alternative<Step>(entry);
        group.tail.Apply(entry, mutation_);
        group.log.push_back(std::move(entry));
        return true;
    }

    bool StageRecords(std::size_t g, const std::optional<RangeRecords>& next) {
        if (!next || !groups_[g].up) return false;
        CheckRangeRecords(*next);
        Step step;
        step.after = std::make_shared<const RangeRecords>(*next);
        if (staged_++ % 16U == 0U) step.entry = DecodeRangeEntry(EncodeRangeEntry(MakeRangeEntry(*groups_[g].tail.records, *next)));
        return Stage(g, std::move(step));
    }

    // A rule that refuses the request does nothing.
    template <class Rule>
    bool Try(std::size_t g, const Rule& rule) {
        std::optional<RangeRecords> next;
        try {
            next = rule(*groups_[g].tail.records);
        } catch (const RangeStepRefusedError&) {
            return false;
        }
        return StageRecords(g, next);
    }

    bool Commit(std::size_t g) {
        auto& group = groups_[g];
        if (!group.up || !group.quorum || group.committed == group.log.size()) return false;
        const auto& entry = group.log[group.committed];
        if (const auto* write = std::get_if<Write>(&entry)) Record(group.applied.records->ranges.at(write->range).box, *write);
        group.applied.Apply(entry, mutation_);
        ++group.committed;
        changed_ = true;
        if (const auto* step = std::get_if<Step>(&entry)) {
            group.history.push_back(group.applied.records);
            group.last_change = step->entry;
            if (g == kMap)
                for (const auto& [id, plan] : group.applied.records->changes) plans_.insert_or_assign(id, plan);
        }
        return true;
    }

    void CommitSome() {
        const auto g = Below(kGroups);
        for (auto left = 1U + Below(8U); left != 0U; --left) (void)Commit(g);
    }

    // The write is acknowledged now.
    void Record(const RangeBox& box, const Write& write) {
        std::array<std::uint64_t, kTables> revisions{};
        for (const auto& change : write.changes) {
            auto& cell = truth_[change.table][change.coord];
            cell.revision = change.revision;
            cell.writes.push_back(change.write);
            revisions[change.table] = change.revision;
        }
        for (std::size_t i = 0U; i < kTables; ++i) {
            if (revisions[i] == 0U) continue;
            for (const auto& coord : Space()) {
                if (!box.Contains(coord)) continue;
                auto& given = given_[i][coord];
                Require(revisions[i] > given, "a revision is not above the earlier ones");
                given = revisions[i];
            }
        }
    }

    bool WriteAt(std::size_t g, const std::vector<std::pair<std::size_t, ChunkCoord>>& cells) {
        const auto& tail = groups_[g].tail;
        for (const auto& [id, range] : tail.records->ranges) {
            const auto& box = range.box;
            if (!range.writable() || !std::ranges::all_of(cells, [&](const auto& cell) { return box.Contains(cell.second); })) continue;
            Write write;
            write.range = id;
            const auto number = ++last_write_;
            for (const auto& [table, coord] : cells) {
                const auto& part = tail.data.at(id).parts[table];
                const auto cell = part.cells.find(coord);
                Change change;
                change.table = table;
                change.coord = coord;
                change.before = cell == part.cells.end() ? 0U : cell->second.revision;
                change.revision = part.clock + 1U;
                change.write = number;
                write.changes.push_back(change);
            }
            return Stage(g, std::move(write));
        }
        return false;
    }

    // What a client does after a refusal: it follows the successors, or loads
    // the map if the group does not know them.
    static void Learn(Client& client, const RangePart& part, const RangeRecords* refusal, const RangeRecords* map) {
        if (refusal != nullptr) {
            const auto range = refusal->ranges.find(part.range);
            if (range != refusal->ranges.end() && range->second.state == RangeState::kRetired) {
                client.map = client.map.Replace(part.range, range->second.successors);
                return;
            }
        }
        if (map == nullptr || map->cluster->version <= client.version) return;
        client.map = PublishedMap(*map);
        client.version = map->cluster->version;
    }

    void Fail() {
        auto& group = groups_[Below(kGroups)];
        (Below(2U) == 0U ? group.up : group.quorum) = false;
    }

    bool PlanSomething() {
        const auto parts = PublishedMap(*groups_[kMap].tail.records).Parts();
        const auto part = parts[Below(parts.size())];
        const auto to = GroupId(Below(kGroups));
        const bool move = Below(3U) == 0U;
        const auto axis = static_cast<std::uint8_t>(Below(2U));
        const auto at = axis == 0U ? kFirstX + 1 + static_cast<std::int64_t>(Below(3U)) : std::int64_t{1};
        const auto splits = axis == 0U ? part.box.first.x < at && at <= part.box.last.x : part.box.first.y < at && at <= part.box.last.y;
        if (move ? to == part.group : !splits) return false;
        return Try(kMap, [&](const RangeRecords& records) {
            return std::optional(move ? PlanMove(records, part.range, to) : PlanSplit(records, part.range, axis, at, to));
        });
    }

    bool CancelSomething() { return !plans_.empty() && Cancel(std::next(plans_.begin(), static_cast<std::ptrdiff_t>(Below(plans_.size())))->first); }

    // A request of the operator. It can arrive long after the change.
    bool Cancel(RangeChangeId change) {
        const auto found = plans_.find(change);
        if (found == plans_.end()) return false;
        const auto range = found->second.source.range;
        return Try(GroupOf(found->second.source.group), [&](const RangeRecords& records) {
            const auto local = records.ranges.find(range);
            if (mutation_ == Mutation::kLateCancel && local != records.ranges.end() && !local->second.dropped &&
                local->second.state == RangeState::kRetired) {
                auto next = records;
                auto& reopened = next.ranges.at(range);
                reopened.state = RangeState::kServing;
                reopened.published = false;
                reopened.ends.clear();
                reopened.successors.clear();
                return std::optional(next);
            }
            return CancelChange(records, range, change);
        });
    }

    bool Accept(RangeChangeId change, const RangePlan& plan) {
        return Try(GroupOf(plan.source.group), [&](const RangeRecords& records) {
            const auto local = records.ranges.find(plan.source.range);
            if (mutation_ == Mutation::kForgottenCancel && local != records.ranges.end() && local->second.change == change &&
                local->second.writable() && !local->second.changing()) {
                auto forgotten = records;
                forgotten.ranges.at(plan.source.range).change = change - 1U;
                return AcceptPlan(forgotten, change, plan);
            }
            return AcceptPlan(records, change, plan);
        });
    }

    bool Import(RangeChangeId change, const RangePlan& plan, const RangePart& target) {
        // Only this answer has to be fresh, so it is not from Seen.
        const auto& source = groups_[GroupOf(plan.source.group)];
        if (!source.up) return false;
        auto answer = AnswerAbout(*source.history.back(), plan.source.range, change);
        if (mutation_ == Mutation::kAnyPlan) answer.successors = plan.targets;
        return Try(GroupOf(target.group),
            [&](const RangeRecords& records) { return BeginImport(records, target.range, change, plan, answer); });
    }

    // The map is lost, and a new one comes from what the groups have committed.
    // Each group first gives up what is not committed, as it would for an entry
    // that ends the messages about the old map. A correct map keeps the changes
    // that a group has begun and goes on above every ID. With `reuse` it
    // forgets them and gives out the ID of an open change again.
    bool Rebuild(bool reuse) {
        if (!std::ranges::all_of(groups_, &Group::up)) return false;
        for (std::size_t g = 0U; g < kGroups; ++g) ChangeLeader(g, false);
        auto next = *groups_[kMap].applied.records;
        auto& cluster = *next.cluster;
        next.changes.clear();
        std::vector<RangePart> owners;
        std::optional<RangeChangeId> used;
        const auto know = [&](RangeId range, RangeChangeId change) {
            cluster.last_range = std::max(cluster.last_range, range);
            cluster.last_change = std::max(cluster.last_change, change);
        };
        for (const auto& [change, plan] : plans_)
            for (const auto& target : plan.targets) know(target.range, change);
        for (std::size_t g = 0U; g < kGroups; ++g)
            for (const auto& [id, range] : groups_[g].applied.records->ranges) {
                know(id, range.change);
                if (!Owns(g, id, range)) continue;
                RangePlan plan;
                plan.map = range.map;
                plan.dims = range.dims;
                plan.source = {id, GroupId(g), range.box};
                plan.targets = range.successors;
                owners.push_back(plan.source);
                if (!range.changing()) continue;
                if (!used || range.change < *used) used = range.change;
                if (!reuse) next.changes.emplace(range.change, std::move(plan));
            }
        if (reuse && used) cluster.last_change = *used - 1U;
        ++cluster.version;
        next.maps.at("terrain").map = RangeMap::FromParts(2U, owners);
        auto& group = groups_[kMap];
        group.quorum = true;
        Require(StageRecords(kMap, next) && Commit(kMap), "the new map does not commit");
        group.history.erase(group.history.begin(), std::prev(group.history.end()));
        return true;
    }

    // The slot at the source, if the source has accepted the change.
    [[nodiscard]] const RangeData* Source(const LocalRange& range) const {
        const auto& group = groups_[GroupOf(range.parent_group)];
        if (!group.up) return nullptr;
        const auto data = group.applied.data.find(range.parent);
        return data == group.applied.data.end() || data->second.slot.change != range.change ? nullptr : &data->second;
    }

    [[nodiscard]] const LocalRange* Importing(std::size_t g, RangeId id) const {
        const auto& ranges = groups_[g].tail.records->ranges;
        const auto range = ranges.find(id);
        return range == ranges.end() || range->second.state != RangeState::kImporting ? nullptr : &range->second;
    }

    bool CopyPiece(std::size_t g, RangeId id, std::size_t table) {
        const auto* range = Importing(g, id);
        const auto* source = range == nullptr ? nullptr : Source(*range);
        if (source == nullptr) return false;
        const auto& part = groups_[g].tail.data.at(id).parts[table];
        if (part.copied) return false;
        // A leader keeps its files. Another one asks for new files, perhaps from
        // a member that is further behind.
        const auto from = source->slot.from[table];
        const auto behind = source->parts[table].clock - from;
        const auto cut = groups_[g].cuts.try_emplace({id, table}, from + (fair_ ? behind : Below(behind + 1U))).first->second;
        auto cells = source->slot.base[table];
        for (const auto& change : source->slot.writes[table]) {
            if (change.revision > cut) break;
            auto& cell = cells[change.coord];
            cell.revision = change.revision;
            cell.writes.push_back(change.write);
        }
        Copy copy;
        copy.range = id;
        copy.table = table;
        copy.cut = cut;
        copy.last = true;
        const auto count = fair_ ? 2U : 1U + Below(3U);
        for (const auto& [coord, cell] : cells) {
            if (!range->box.Contains(coord) || (!part.cells.empty() && !(part.cells.rbegin()->first < coord))) continue;
            if (copy.cells.size() == count) {
                copy.last = false;
                break;
            }
            copy.cells.emplace_back(coord, cell);
        }
        return Stage(g, std::move(copy));
    }

    // The source revision through which this leader has everything.
    [[nodiscard]] std::uint64_t Position(std::size_t g, RangeId id, std::size_t table) const {
        const auto& group = groups_[g];
        const auto logged = group.tail.data.at(id).parts[table].position.value();
        const auto read = group.read.find({id, table});
        return read == group.read.end() ? logged : std::max(logged, read->second);
    }

    bool FollowNext(std::size_t g, RangeId id, std::size_t table, bool again) {
        const auto* range = Importing(g, id);
        const auto* source = range == nullptr ? nullptr : Source(*range);
        if (source == nullptr || !groups_[g].tail.data.at(id).parts[table].copied) return false;
        const auto position = Position(g, id, table);
        const auto& writes = source->slot.writes[table];
        auto next = std::ranges::find_if(writes, [&](const Change& change) { return change.revision > position; });
        if (again) {
            const auto applied = static_cast<std::size_t>(next - writes.begin());
            if (applied == 0U) return false;
            next = writes.begin() + static_cast<std::ptrdiff_t>(Below(applied));
        }
        if (next == writes.end()) return false;
        Follow follow;
        follow.range = id;
        follow.table = table;
        follow.revision = next->revision;
        for (const auto& change : writes)
            if (change.revision == follow.revision && range->box.Contains(change.coord)) follow.changes.push_back(change);
        if (!follow.changes.empty()) return Stage(g, std::move(follow));
        // Nothing for this range. No entry tells it, so only this leader knows.
        if (again || !groups_[g].up) return false;
        groups_[g].read[{id, table}] = follow.revision;
        return true;
    }

    [[nodiscard]] std::vector<RangeEnd> Ends(RangeId range, const std::array<std::uint64_t, kTables>& revisions) const {
        std::vector<RangeEnd> ends;
        for (std::size_t i = 0U; i < kTables; ++i) {
            RangeEnd end;
            end.table = TableName(i);
            end.epoch = Epoch(range, i);
            end.revision = revisions[i];
            ends.push_back(end);
        }
        return ends;
    }

    // Whether the leaders of all targets have a whole copy.
    [[nodiscard]] bool TargetsFollow(const LocalRange& range) const {
        return std::ranges::all_of(range.successors, [&](const RangePart& target) {
            const auto g = GroupOf(target.group);
            if (Importing(g, target.range) == nullptr) return false;
            const auto& parts = groups_[g].tail.data.at(target.range).parts;
            return std::ranges::all_of(parts, [](const Part& part) { return part.copied; });
        });
    }

    bool Freeze(std::size_t g, RangeId id) {
        const auto& range = groups_[g].tail.records->ranges.at(id);
        if (!range.writable() || !range.changing()) return false;
        if (!TargetsFollow(range) && (fair_ || Below(50U) != 0U)) return false;
        const auto& state = mutation_ == Mutation::kEarlyEnds ? groups_[g].applied : groups_[g].tail;
        const auto data = state.data.find(id);
        if (data == state.data.end()) return false;
        const auto ends = Ends(id, {data->second.parts[0].clock, data->second.parts[1].clock});
        const auto change = range.change;
        return Try(g, [&](const RangeRecords& records) { return FreezeRange(records, id, change, ends); });
    }

    // The limit of the freeze has passed.
    bool Thaw(std::size_t g, RangeId id) {
        const auto& ranges = groups_[g].tail.records->ranges;
        const auto range = ranges.find(id);
        if (range == ranges.end()) return false;
        const auto freeze = range->second.freeze;
        return Try(g, [&](const RangeRecords& records) { return ThawRange(records, id, freeze); });
    }

    [[nodiscard]] std::optional<RangeAnswer> Ask(std::size_t g, RangeId id, const LocalRange& range) {
        const auto* records = Seen(GroupOf(range.parent_group));
        if (records == nullptr) return std::nullopt;
        auto answer = AnswerAbout(*records, range.parent, range.change);
        if (mutation_ == Mutation::kAnyPlan) answer.successors.push_back({id, GroupId(g), range.box});
        return answer;
    }

    bool Complete(std::size_t g, RangeId id) {
        const auto* range = Importing(g, id);
        if (range == nullptr) return false;
        const auto& parts = groups_[g].tail.data.at(id).parts;
        if (!parts[0].copied || !parts[1].copied) return false;
        const auto answer = Ask(g, id, *range);
        if (!answer) return false;
        const auto applied = Ends(range->parent, {Position(g, id, 0U), Position(g, id, 1U)});
        return Try(g, [&](const RangeRecords& records) { return CompleteImport(records, id, *answer, applied); });
    }

    [[nodiscard]] std::vector<RangeReport> Reports(const LocalRange& range) {
        std::vector<RangeReport> reports;
        for (const auto& target : range.successors) {
            const auto* records = Seen(GroupOf(target.group));
            if (records == nullptr) continue;
            auto report = ReportOf(*records, target.range);
            if (!report) continue;
            if (mutation_ == Mutation::kAnyFreeze && report->freeze != 0U) {
                report->freeze = range.freeze;
                report->ends = range.ends;
            }
            reports.push_back(*report);
        }
        return reports;
    }

    bool Decide(std::size_t g, RangeId id) {
        const auto& range = groups_[g].tail.records->ranges.at(id);
        if (range.state != RangeState::kFrozen) return false;
        const auto reports = Reports(range);
        return Try(g, [&](const RangeRecords& records) { return HandOver(records, id, reports); });
    }

    // Not a request but the end of the import, so a refusal is an error.
    bool Settle(std::size_t g, RangeId id) {
        const auto* range = Importing(g, id);
        if (range == nullptr) return false;
        auto answer = Ask(g, id, *range);
        if (!answer) return false;
        if (answer->kind == Kind::kUnknown) {
            const auto* map = Seen(kMap);
            return map != nullptr && StageRecords(g, AbandonImport(*groups_[g].tail.records, id, *map));
        }
        if (mutation_ == Mutation::kNoProof && range->freeze != 0U) {
            answer->successors.push_back({id, GroupId(g), range->box});
            answer->kind = Kind::kMoved;
            answer->freeze = range->freeze;
        }
        return StageRecords(g, FinishImport(*groups_[g].tail.records, id, *answer));
    }

    bool Close(RangeChangeId change, const RangePlan& plan) {
        const auto* source = Seen(GroupOf(plan.source.group));
        if (source == nullptr) return false;
        const auto answer = AnswerAbout(*source, plan.source.range, change);
        return Try(kMap, [&](const RangeRecords& records) { return CloseChange(records, change, answer); });
    }

    bool CleanUp(std::size_t g, RangeId id) {
        const auto& range = groups_[g].tail.records->ranges.at(id);
        if (range.state != RangeState::kRetired) return false;
        const auto* map = Seen(kMap);
        if (map != nullptr && Try(g, [&](const RangeRecords& records) { return MarkPublished(records, id, *map); })) return true;
        const auto reports = Reports(groups_[g].tail.records->ranges.at(id));
        return Try(g, [&](const RangeRecords& records) { return DropRange(records, id, reports, kKeptRecords); });
    }

    // A random range of a random group in one of its states.
    [[nodiscard]] std::optional<std::pair<std::size_t, RangeId>> Pick(RangeState state) {
        std::vector<std::pair<std::size_t, RangeId>> found;
        for (std::size_t g = 0U; g < kGroups; ++g)
            for (const auto& [id, range] : groups_[g].tail.records->ranges)
                if (range.state == state && (state != RangeState::kServing || range.changing()) && !range.dropped)
                    found.emplace_back(g, id);
        if (found.empty()) return std::nullopt;
        return found[Below(found.size())];
    }

    // Tries the kinds of steps from a random one on until one has an effect.
    bool AnyStep() {
        constexpr std::size_t kKinds = 12U;
        const auto first = Below(kKinds);
        for (std::size_t i = 0U; i < kKinds; ++i)
            if (TryStep((first + i) % kKinds)) return true;
        return false;
    }

    bool TryStep(std::size_t kind) {
        if (kind < 3U) {
            const auto* map = Seen(kMap);
            if (map == nullptr || map->changes.empty()) return false;
            const auto& [change, plan] = *std::next(map->changes.begin(), static_cast<std::ptrdiff_t>(Below(map->changes.size())));
            if (kind == 0U) return Accept(change, plan);
            if (kind == 1U) return Import(change, plan, plan.targets[Below(plan.targets.size())]);
            return Close(change, plan);
        }
        const auto state = kind < 8U ? RangeState::kImporting
            : kind == 8U             ? RangeState::kServing
            : kind == 11U            ? RangeState::kRetired
                                     : RangeState::kFrozen;
        const auto picked = Pick(state);
        if (!picked) return false;
        const auto g = picked->first;
        const auto id = picked->second;
        switch (kind) {
            case 3U: return CopyPiece(g, id, Below(kTables));
            case 4U: return FollowNext(g, id, Below(kTables), false);
            case 5U: return Below(4U) == 0U && FollowNext(g, id, Below(kTables), true);
            case 6U: return Complete(g, id);
            case 7U: return Settle(g, id);
            case 8U: return Freeze(g, id);
            case 9U: return Decide(g, id);
            case 10U: return Below(20U) == 0U && Thaw(g, id);
            default: return CleanUp(g, id);
        }
    }

    bool NextStep() {
        for (std::size_t g = 0U; g < kGroups; ++g)
            if (Commit(g)) return true;
        const auto changes = groups_[kMap].applied.records->changes;
        for (const auto& [change, plan] : changes) {
            if (Close(change, plan) || Accept(change, plan)) return true;
            for (const auto& target : plan.targets)
                if (Import(change, plan, target)) return true;
        }
        for (std::size_t g = 0U; g < kGroups; ++g) {
            const auto ranges = groups_[g].tail.records->ranges;
            for (const auto& [id, range] : ranges)
                switch (range.state) {
                    case RangeState::kImporting:
                        if (Settle(g, id)) return true;
                        for (std::size_t i = 0U; i < kTables; ++i)
                            if (CopyPiece(g, id, i) || FollowNext(g, id, i, false)) return true;
                        if (Complete(g, id)) return true;
                        break;
                    case RangeState::kServing:
                        if (Freeze(g, id)) return true;
                        break;
                    case RangeState::kFrozen:
                        // An import begins only while the source serves.
                        if (Decide(g, id) || (!TargetsFollow(range) && Thaw(g, id))) return true;
                        break;
                    case RangeState::kRetired:
                        if (CleanUp(g, id)) return true;
                        break;
                }
        }
        return false;
    }

    [[nodiscard]] bool Owns(std::size_t g, RangeId id, const LocalRange& range) const {
        if (range.state != RangeState::kImporting) return range.readable();
        const auto& source = *groups_[GroupOf(range.parent_group)].applied.records;
        const auto answer = AnswerAbout(source, range.parent, range.change);
        const RangePart part{id, GroupId(g), range.box};
        return answer.kind == Kind::kMoved && std::ranges::find(answer.successors, part) != answer.successors.end();
    }

    void CheckCell(const Cell* cell, const Cell* expected) const {
        if (expected == nullptr) return Require(cell == nullptr, "a chunk has a write that nobody made");
        Require(cell != nullptr, kLost);
        // Numbers only rise, so a second copy of a write is not above the one
        // before it.
        const auto& writes = cell->writes;
        Require(std::ranges::adjacent_find(writes, std::ranges::greater_equal{}) == writes.end(), kTwice);
        Require(std::ranges::includes(writes, expected->writes), kLost);
        Require(*cell == *expected, "the owner has another write than the committed ones");
    }

    void Check() {
        // Reads and uncommitted writes change nothing that is checked here.
        if (!std::exchange(changed_, false)) return;
        std::vector<std::pair<const RangeBox*, const RangeData*>> owners;
        std::vector<const RangeBox*> writers;
        for (std::size_t g = 0U; g < kGroups; ++g) {
            const auto& group = groups_[g];
            for (const auto& [id, range] : group.applied.records->ranges)
                if (Owns(g, id, range)) owners.emplace_back(&range.box, &group.applied.data.at(id));
            for (const auto& [id, range] : group.tail.records->ranges)
                if (range.writable()) writers.push_back(&range.box);
        }
        for (const auto& coord : Space()) {
            const auto has = [&](const RangeBox* box) { return box->Contains(coord); };
            const auto owns = [&](const auto& owner) { return has(owner.first); };
            Require(std::ranges::count_if(owners, owns) == 1, kOneOwner);
            Require(std::ranges::count_if(writers, has) <= 1, kTwoWriters);
            const auto& parts = std::ranges::find_if(owners, owns)->second->parts;
            for (std::size_t i = 0U; i < kTables; ++i) {
                const auto cell = parts[i].cells.find(coord);
                const auto expected = truth_[i].find(coord);
                CheckCell(cell == parts[i].cells.end() ? nullptr : &cell->second, expected == truth_[i].end() ? nullptr : &expected->second);
            }
        }
    }

    // Nothing is open, the map names every owner, and the oldest map leads to
    // them.
    void CheckEnd() {
        const auto& records = *groups_[kMap].applied.records;
        Require(records.changes.empty(), "a change stays open in the map");
        std::vector<RangePart> serving;
        for (std::size_t g = 0U; g < kGroups; ++g)
            for (const auto& [id, range] : groups_[g].applied.records->ranges) {
                if (range.state == RangeState::kRetired) continue;
                Require(range.state == RangeState::kServing && !range.changing(), kStaysOpen);
                serving.push_back({id, GroupId(g), range.box});
            }
        const auto sorted = [](std::vector<RangePart> parts) {
            std::ranges::sort(parts, {}, &RangePart::range);
            return parts;
        };
        const auto& map = PublishedMap(records);
        Require(sorted(map.Parts()) == sorted(serving), kOtherMap);
        Require(sorted(RangeMap::FromParts(2U, serving).Parts()) == sorted(serving), "the map cannot be built again");
        for (auto client : clients_)
            for (const auto& coord : Space())
                for (std::size_t hops = 0U;; ++hops) {
                    // At most every change and one load of the map.
                    Require(hops <= 2U * plans_.size() + 1U, "a client does not find the owner");
                    const auto part = client.map.Find(coord);
                    const auto& asked = *groups_[GroupOf(part.group)].applied.records;
                    const auto range = asked.ranges.find(part.range);
                    if (range != asked.ranges.end() && range->second.writable()) break;
                    Learn(client, part, &asked, &records);
                }
    }

    Mutation mutation_;
    std::mt19937_64 random_;
    bool fair_;
    // Whether something changed since the last check.
    bool changed_ = true;
    std::size_t staged_ = 0U;
    std::array<Group, kGroups> groups_{};
    // The last one keeps the first map.
    std::vector<Client> clients_{};
    // Every plan that was ever committed.
    std::map<RangeChangeId, RangePlan> plans_{};
    int last_write_ = 0;
    // The committed writes of each chunk, and the highest revision that a range
    // with this chunk gave to any of its chunks.
    std::array<Cells, kTables> truth_{};
    std::array<std::map<ChunkCoord, std::uint64_t>, kTables> given_{};
};

// Every order of the steps of one split or move, with any earlier answer of the
// other groups at each step. An entry that is not committed is seen by nobody
// else and can only follow the entries before it, so a history in which each
// entry commits at once stands for all that commit the same entries. The table
// has one chunk in each new range, and every write changes all of them.
class EveryOrder {
  public:
    EveryOrder(bool split, int writes, std::uint64_t freezes, bool any_freeze)
        : writes_(writes), freezes_(freezes), any_freeze_(any_freeze) {
        std::array<RangeRecords, kGroups> first;
        for (std::size_t g = 0U; g < kGroups; ++g) first[g] = FirstRecords(g, kSource);
        first[kMap] = split ? PlanSplit(first[kMap], 1U, 0U, 0, GroupId(kTarget)) : PlanMove(first[kMap], 1U, GroupId(kTarget));
        plan_ = first[kMap].changes.at(1U);
        Node node;
        for (std::size_t g = 0U; g < kGroups; ++g) node.records[g] = Intern(first[g]);
        Visit(node);
    }

    // Returns the number of states.
    std::size_t Run() {
        while (!open_.empty()) {
            current_ = open_.back();
            open_.pop_back();
            moves_ = false;
            const auto node = current_;
            Expand(node);
            // With the broken rule a copy can also be left that never ends. The
            // search goes on until it finds the lost write.
            if (!moves_ && !any_freeze_) CheckEnd(node);
        }
        Require(moved_ && cancelled_, "the change does not end in both ways");
        return seen_.size();
    }

  private:
    static constexpr std::size_t kSource = 1U;
    static constexpr std::size_t kTarget = 2U;
    static constexpr int kNothing = -1;
    enum Rule : std::uint64_t { kAccept, kFreeze, kThaw, kCancel, kDecide, kPublished, kDrop, kClose, kBegin, kComplete, kFinish };

    struct Node {
        // The committed records of each group, as numbers.
        std::array<int, kGroups> records{};
        // One bit for each answer, report and map that was ever committed.
        std::uint64_t answers = 0U;
        std::uint64_t reports = 0U;
        std::uint64_t maps = 0U;
        // The last revision of the old range, and the one when it accepted.
        int clock = 0;
        int base = 0;
        // Of each copy, or -1 before it.
        std::array<int, 2> position{-1, -1};
        friend bool operator==(const Node&, const Node&) = default;
    };
    struct Hash {
        std::size_t operator()(const Node& node) const noexcept {
            std::uint64_t hash = 0U;
            const auto add = [&](std::uint64_t value) { hash = (hash ^ value) * UINT64_C(0x9e3779b97f4a7c15); hash ^= hash >> 29U; };
            for (const auto records : node.records) add(static_cast<std::uint64_t>(records));
            add(node.answers);
            add(node.reports);
            add(node.maps);
            add(static_cast<std::uint64_t>(node.clock * 64 + node.base));
            for (const auto position : node.position) add(static_cast<std::uint64_t>(position + 1));
            return static_cast<std::size_t>(hash);
        }
    };
    // What the other groups can learn from some records.
    struct Known {
        int answer = 0;
        std::array<int, 2> reports{kNothing, kNothing};
    };

    template <class Value>
    static int Number(std::vector<Value>& values, const Value& value) {
        const auto found = std::ranges::find(values, value);
        if (found != values.end()) return static_cast<int>(found - values.begin());
        Require(values.size() < 64U, "too many different answers");
        values.push_back(value);
        return static_cast<int>(values.size()) - 1;
    }
    static std::uint64_t Bit(int number) { return std::uint64_t{1} << static_cast<unsigned>(number); }
    template <class Function>
    static void Each(std::uint64_t numbers, const Function& function) {
        for (int i = 0; numbers != 0U; ++i, numbers >>= 1U)
            if ((numbers & 1U) != 0U) function(i);
    }

    int Intern(const RangeRecords& records) {
        RangeFile file;
        file.directory = GroupId(200U);
        file.records = records;
        const auto next = static_cast<int>(records_.size());
        const auto [found, added] = numbers_.try_emplace(EncodeRangeFile(file), next);
        if (!added) return found->second;
        records_.push_back(records);
        Known known;
        known.answer = Number(answers_, AnswerAbout(records, 1U, 1U));
        for (std::size_t i = 0U; i < plan_.targets.size(); ++i)
            if (const auto report = ReportOf(records, plan_.targets[i].range)) known.reports[i] = Number(reports_, *report);
        known_.push_back(known);
        return next;
    }

    // The records after a rule. The same question has the same answer, so each
    // is asked once.
    template <class Function>
    int After(Rule kind, int records, int first, int second, const Function& rule) {
        const auto key = static_cast<std::uint64_t>(kind) << 48U | static_cast<std::uint64_t>(records) << 32U |
            static_cast<std::uint64_t>(first) << 16U | static_cast<std::uint64_t>(second);
        if (const auto found = after_.find(key); found != after_.end()) return found->second;
        std::optional<RangeRecords> next;
        try {
            next = rule(records_[static_cast<std::size_t>(records)]);
        } catch (const RangeStepRefusedError& error) {
            Require(kind != kFinish || any_freeze_, error.what());
        }
        const auto result = next ? Intern(*next) : kNothing;
        after_.emplace(key, result);
        return result;
    }

    [[nodiscard]] const RangeRecords& Records(const Node& node, std::size_t g) const {
        return records_[static_cast<std::size_t>(node.records[g])];
    }

    void Visit(Node node) {
        node.answers |= Bit(known_[static_cast<std::size_t>(node.records[kSource])].answer);
        for (std::size_t i = 0U; i < plan_.targets.size(); ++i) {
            const auto report = known_[static_cast<std::size_t>(node.records[GroupOf(plan_.targets[i].group)])].reports[i];
            if (report != kNothing) node.reports |= Bit(report);
        }
        node.maps |= Bit(Number(maps_, node.records[kMap]));
        if (node != current_) moves_ = true;
        if (!seen_.insert(node).second) return;
        Check(node);
        open_.push_back(node);
    }
    void Go(Node node, std::size_t g, int records) {
        if (records == kNothing) return;
        node.records[g] = records;
        Visit(node);
    }

    static std::vector<RangeEnd> Ends(int revision) {
        RangeEnd end;
        end.table = TableName(0U);
        end.epoch = Epoch(1U, 0U);
        end.revision = static_cast<std::uint64_t>(revision);
        std::vector<RangeEnd> ends;
        ends.push_back(end);
        return ends;
    }

    void Expand(const Node& node) {
        const auto source = node.records[kSource];
        const auto& range = Records(node, kSource).ranges.at(1U);
        {
            auto next = node;
            next.base = node.clock;
            Go(next, kSource, After(kAccept, source, 0, 0, [&](const RangeRecords& records) { return AcceptPlan(records, 1U, plan_); }));
        }
        if (range.writable() && node.clock < writes_) {
            auto next = node;
            ++next.clock;
            Visit(next);
        }
        if (range.freeze < freezes_)
            Go(node, kSource, After(kFreeze, source, node.clock, 0,
                [&](const RangeRecords& records) { return FreezeRange(records, 1U, 1U, Ends(node.clock)); }));
        Go(node, kSource, After(kThaw, source, 0, 0,
            [](const RangeRecords& records) { return ThawRange(records, 1U, records.ranges.at(1U).freeze); }));
        Go(node, kSource, After(kCancel, source, 0, 0, [](const RangeRecords& records) { return CancelChange(records, 1U, 1U); }));
        Each(node.maps, [&](int map) {
            const auto& published = records_[static_cast<std::size_t>(maps_[static_cast<std::size_t>(map)])];
            Go(node, kSource, After(kPublished, source, map, 0,
                [&](const RangeRecords& records) { return MarkPublished(records, 1U, published); }));
        });
        // Any report of each target, however old.
        Each(node.reports, [&](int first) {
            Each(plan_.targets.size() == 1U ? Bit(first) : node.reports, [&](int second) {
                Go(node, kSource, After(kDecide, source, first, second, [&](const RangeRecords& records) {
                    auto reports = Reports(first, second);
                    if (any_freeze_)
                        for (auto& report : reports)
                            if (report.freeze != 0U) {
                                report.freeze = records.ranges.at(1U).freeze;
                                report.ends = records.ranges.at(1U).ends;
                            }
                    return HandOver(records, 1U, reports);
                }));
                Go(node, kSource, After(kDrop, source, first, second,
                    [&](const RangeRecords& records) { return DropRange(records, 1U, Reports(first, second)); }));
            });
        });
        Each(node.answers, [&](int answer) {
            Go(node, kMap, After(kClose, node.records[kMap], answer, 0,
                [&](const RangeRecords& records) { return CloseChange(records, 1U, Answer(answer)); }));
        });
        for (std::size_t i = 0U; i < plan_.targets.size(); ++i) Copy(node, i);
    }

    void Copy(const Node& node, std::size_t i) {
        const auto id = plan_.targets[i].range;
        const auto g = GroupOf(plan_.targets[i].group);
        const auto records = node.records[g];
        const auto target = static_cast<int>(i);
        const auto& ranges = Records(node, g).ranges;
        const auto held = ranges.find(id);
        if (held == ranges.end()) {
            auto next = node;
            next.position[i] = kNothing;
            Each(node.answers, [&](int answer) {
                Go(next, g, After(kBegin, records, answer, target,
                    [&](const RangeRecords& before) { return BeginImport(before, id, 1U, plan_, Answer(answer)); }));
            });
            return;
        }
        if (held->second.state != RangeState::kImporting) return;
        const auto position = node.position[i];
        const auto& range = Records(node, kSource).ranges.at(1U);
        // The slot of the change keeps the writes since the source accepted it.
        if (!range.successors.empty() && !range.dropped) {
            const auto first = position == kNothing ? node.base : position + 1;
            const auto last = position == kNothing ? node.clock : std::min(position + 1, node.clock);
            for (auto reached = first; reached <= last; ++reached) {
                auto next = node;
                next.position[i] = reached;
                Visit(next);
            }
        }
        Each(node.answers, [&](int answer) {
            if (position != kNothing)
                Go(node, g, After(kComplete, records, answer, 2 * position + target,
                    [&](const RangeRecords& before) { return CompleteImport(before, id, Answer(answer), Ends(position)); }));
            const auto after = After(kFinish, records, answer, target,
                [&](const RangeRecords& before) { return FinishImport(before, id, Answer(answer)); });
            if (after == kNothing) return;
            auto next = node;
            if (!records_[static_cast<std::size_t>(after)].ranges.contains(id)) next.position[i] = kNothing;
            Go(next, g, after);
        });
    }

    [[nodiscard]] const RangeAnswer& Answer(int number) const { return answers_[static_cast<std::size_t>(number)]; }
    [[nodiscard]] std::vector<RangeReport> Reports(int first, int second) const {
        std::vector<RangeReport> reports;
        reports.push_back(reports_[static_cast<std::size_t>(first)]);
        if (second != first) reports.push_back(reports_[static_cast<std::size_t>(second)]);
        return reports;
    }

    void Check(const Node& node) const {
        const auto& range = Records(node, kSource).ranges.at(1U);
        const bool moved = range.state == RangeState::kRetired;
        for (std::size_t i = 0U; i < plan_.targets.size(); ++i) {
            const auto& ranges = Records(node, GroupOf(plan_.targets[i].group)).ranges;
            const auto held = ranges.find(plan_.targets[i].range);
            const bool serves = held != ranges.end() && held->second.readable();
            const bool waits = held != ranges.end() && held->second.state == RangeState::kImporting && moved;
            const int owners = (range.readable() ? 1 : 0) + (serves ? 1 : 0) + (waits ? 1 : 0);
            Require(owners == 1, kOneOwner);
            Require(range.readable() || node.position[i] == node.clock, kLost);
        }
    }

    void CheckEnd(const Node& node) {
        const auto& range = Records(node, kSource).ranges.at(1U);
        Require(Records(node, kMap).changes.empty() && !range.changing(), "a change cannot end");
        for (const auto& target : plan_.targets) {
            const auto& ranges = Records(node, GroupOf(target.group)).ranges;
            const auto held = ranges.find(target.range);
            Require(held == ranges.end() || held->second.state != RangeState::kImporting, "a copy cannot end");
        }
        (range.readable() ? cancelled_ : moved_) = true;
    }

    int writes_;
    std::uint64_t freezes_;
    bool any_freeze_;
    RangePlan plan_{};
    // A deque, because rules look at records while new ones are added.
    std::deque<RangeRecords> records_{};
    std::deque<Known> known_{};
    std::map<std::vector<std::uint8_t>, int> numbers_{};
    std::vector<RangeAnswer> answers_{};
    std::vector<RangeReport> reports_{};
    std::vector<int> maps_{};
    std::unordered_map<std::uint64_t, int> after_{};
    std::unordered_set<Node, Hash> seen_{};
    std::vector<Node> open_{};
    Node current_{};
    bool moves_ = false;
    bool moved_ = false;
    bool cancelled_ = false;
};

void RandomHistory(Mutation mutation, std::uint64_t seed, bool reuse) {
    World world(mutation, seed, static_cast<std::size_t>(seed % kGroups), false);
    world.Run(1200U, reuse);
    // A change with a used ID may have to stay open. No state on the way may be
    // wrong.
    if (reuse) world.End();
    else world.Finish();
}

// Breaks one procedure before step `at`. Returns false if it has fewer steps.
bool InterruptedChange(std::size_t kind, std::size_t at, bool split) {
    constexpr std::size_t kSource = 1U;
    constexpr std::size_t kTarget = 2U;
    World world(Mutation::kNone, 490U + at, kSource, true);
    for (std::size_t i = 0U; i < 8U; ++i) (void)world.ClientWrite();
    Require(world.Plan(1U, split ? std::optional<std::int64_t>(0) : std::nullopt, kTarget), "the plan is refused");
    // The plan is committed first. Before that there is no change.
    Require(world.FairStep(), "the plan does not commit");
    std::size_t step = 0U;
    for (; step < at; ++step) {
        // Writes go on for a while, and then the steps can catch up.
        if (step % 4U == 1U && step < 48U) (void)world.ClientWrite();
        if (!world.FairStep()) return false;
    }
    world.Interrupt(kind, kSource, kTarget);
    world.Finish();
    Require(world.version() == 2U || kind == 3U, "the change did not take place");
    return true;
}

// The message of the first check that fails. A broken rule can also make the
// code under test refuse its input, which is no check of the model.
template <class Function>
std::optional<std::string> Violated(const Function& run) {
    try {
        run();
    } catch (const Violation& violation) {
        return violation.what();
    } catch (const std::exception& error) {
        return std::string("no check of the model: ") + error.what();
    }
    return std::nullopt;
}

template <class Function>
bool Fails(const std::string& name, const Function& run) {
    const auto message = Violated(run);
    if (message) std::cerr << name << ": " << *message << "\n";
    return message.has_value();
}
}  // namespace

// Usage: chunkdb_range_change_model_test [HISTORIES [FIRST_SEED]]
// With 1000 histories or more, the other cases are complete too.
int main(int argc, char** argv) {
    const std::uint64_t histories = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 40U;
    const std::uint64_t first_seed = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 1U;
    const bool complete = histories >= 1000U;
    for (std::uint64_t seed = first_seed; seed < first_seed + histories; ++seed) {
        if (Fails("seed " + std::to_string(seed), [&] { RandomHistory(Mutation::kNone, seed, false); })) return 1;
        if (seed % 2U == 0U && Fails("used change IDs, seed " + std::to_string(seed), [&] { RandomHistory(Mutation::kNone, seed, true); }))
            return 1;
    }

    std::size_t states = 0U;
    if (Fails("every order of a move", [&] { states += EveryOrder(false, 2, 2U, false).Run(); })) return 1;
    if (Fails("every order of a split", [&] { states += EveryOrder(true, 1, complete ? 2U : 1U, false).Run(); })) return 1;
    if (Violated([] { (void)EveryOrder(false, 2, 2U, true).Run(); }) != kLost) {
        std::cerr << "not every order of a move was tried\n";
        return 1;
    }

    // The kinds of interruptions begin at different steps, so that each step has
    // one of them.
    const std::size_t stride = complete ? 1U : 7U;
    std::size_t interrupted = 0U;
    for (const bool split : {true, false})
        for (std::size_t kind = 0U; kind < World::kInterruptions; ++kind)
            for (std::size_t at = kind % stride;; at += stride) {
                bool reached = false;
                const auto name = std::string(split ? "split" : "move") + ", interruption " + std::to_string(kind) + " before step " + std::to_string(at);
                if (Fails(name, [&] { reached = InterruptedChange(kind, at, split); })) return 1;
                if (!reached) break;
                ++interrupted;
            }

    // The model is worth something only if it notices a broken rule.
    for (const auto& broken : kBroken) {
        const auto last = broken.first_seed + 2000U;
        auto seed = broken.first_seed;
        const auto finds = [&] {
            const auto message = Violated([&] { RandomHistory(broken.mutation, seed, broken.reuse); });
            return message && std::ranges::find(broken.found, *message) != broken.found.end();
        };
        while (seed < last && !finds()) ++seed;
        if (seed == last) {
            std::cerr << "no history finds the broken rule '" << broken.name << "'\n";
            return 1;
        }
        std::cout << "broken rule '" << broken.name << "': found with seed " << seed << "\n";
    }
    std::cout << "range change model passed: " << histories << " random histories, " << states << " states, " << interrupted
              << " interrupted changes\n";
    return 0;
}
