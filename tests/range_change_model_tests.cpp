#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <iterator>
#include <map>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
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
// Each mutation breaks one rule, and the same histories must find it.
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
};
constexpr std::array kMutations{Mutation::kAnyFreeze, Mutation::kNoProof, Mutation::kEarlyEnds,
    Mutation::kUncommittedAnswer, Mutation::kLateCancel, Mutation::kForgottenCancel, Mutation::kLastCut,
    Mutation::kBlindWrites, Mutation::kLowClock};

const char* Name(Mutation mutation) {
    switch (mutation) {
        case Mutation::kNone: return "none";
        case Mutation::kAnyFreeze: return "any freeze";
        case Mutation::kNoProof: return "no proof";
        case Mutation::kEarlyEnds: return "early ends";
        case Mutation::kUncommittedAnswer: return "uncommitted answer";
        case Mutation::kLateCancel: return "late cancel";
        case Mutation::kForgottenCancel: return "forgotten cancel";
        case Mutation::kLastCut: return "last cut";
        case Mutation::kBlindWrites: return "blind writes";
        case Mutation::kLowClock: return "low clock";
    }
    return "unknown";
}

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
using Entry = std::variant<RangeEntry, Write, Copy, Follow>;

// What a member has after some entries of its log.
class State {
  public:
    RangeRecords records{};
    std::map<RangeId, RangeData> data{};

    void Apply(const Entry& entry, Mutation mutation) {
        std::visit([&](const auto& value) { Do(value, mutation); }, entry);
    }

  private:
    void Do(const RangeEntry& entry, Mutation mutation) {
        auto next = ApplyRangeEntry(records, entry);
        for (const auto& [id, range] : next.ranges) {
            const auto found = records.ranges.find(id);
            const bool known = found != records.ranges.end();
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
        records = std::move(next);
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
    std::vector<RangeRecords> history{};
    std::optional<RangeEntry> last_change{};
    // In the memory of the leader, by range and table: how far it has read the
    // source without an entry, and the cut of the files it copies from.
    std::map<std::pair<RangeId, std::size_t>, std::uint64_t> read{};
    std::map<std::pair<RangeId, std::size_t>, std::uint64_t> cuts{};
    // Without a quorum nothing commits. A group that is down does nothing.
    bool quorum = true;
    bool up = true;
};

struct Client {
    RangeMap map;
    std::uint64_t version = 1U;
};

class World {
  public:
    World(Mutation mutation, std::uint64_t seed, std::size_t home, bool fair) : mutation_(mutation), random_(seed), fair_(fair) {
        for (std::size_t i = 0U; i < kGroups; ++i) {
            RangeRecords records;
            ClusterRecord cluster;
            cluster.id = GroupId(100U);
            cluster.map_group = GroupId(kMap);
            cluster.group = GroupId(i);
            if (i == kMap) {
                cluster.version = 1U;
                cluster.last_range = 1U;
                for (std::size_t g = 0U; g < kGroups; ++g) {
                    GroupRecord group;
                    group.name = "group" + std::to_string(g);
                    group.endpoints.push_back("chunks://" + group.name + ":4242");
                    records.groups.emplace(GroupId(g), group);
                }
                records.maps.emplace("terrain", MapRecord{RangeMap(2U, 1U, GroupId(home)), {}});
            }
            records.cluster = cluster;
            if (i == home) {
                LocalRange range;
                range.map = "terrain";
                records.ranges.emplace(1U, range);
                groups_[i].applied.data[1U];
            }
            groups_[i].applied.records = records;
            groups_[i].tail = groups_[i].applied;
            groups_[i].history.push_back(records);
        }
        const auto& first = PublishedMap(groups_[kMap].applied.records);
        for (std::size_t i = 0U; i < 3U; ++i) clients_.push_back({first});
    }

    // Any order of steps and failures.
    void Run(std::size_t steps) {
        for (std::size_t i = 0U; i < steps; ++i) {
            const auto roll = Below(100U);
            if (roll < 30U) (void)ClientWrite();
            else if (roll < 52U) CommitSome();
            else if (roll < 55U) ChangeLeader(Below(kGroups), true);
            else if (roll < 57U) Fail();
            else if (roll < 61U) (void)PlanSomething();
            else if (roll < 63U) (void)CancelSomething();
            else (void)AnyStep();
            for (auto& group : groups_)
                if ((!group.up || !group.quorum) && Below(20U) == 0U) group.up = group.quorum = true;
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
        fair_ = true;
        for (auto& group : groups_) group.up = group.quorum = true;
        for (std::size_t i = 0U; FairStep(); ++i) Require(i < 5000U, "the steps do not end");
        CheckEnd();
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
        return Step(kMap, [&](const RangeRecords& records) {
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
        file.records = group.applied.records;
        const auto restarted = DecodeRangeFile(EncodeRangeFile(file));
        Require(restarted == file, "the file changes the records");
        if (group.last_change)
            Require(ApplyRangeEntry(restarted.records, *group.last_change) == group.applied.records, "a repeated entry changes the records");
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

    [[nodiscard]] std::uint64_t version() const { return groups_[kMap].applied.records.cluster->version; }

  private:
    [[nodiscard]] std::size_t Below(std::size_t bound) { return static_cast<std::size_t>(random_() % bound); }

    static const RangeMap& PublishedMap(const RangeRecords& records) { return records.maps.at("terrain").map; }

    // Records of a member of the group. In a random history the member can be
    // any number of entries behind.
    [[nodiscard]] const RangeRecords* Seen(std::size_t g) {
        const auto& group = groups_[g];
        if (!group.up) return nullptr;
        if (mutation_ == Mutation::kUncommittedAnswer) return &group.tail.records;
        if (fair_ || Below(2U) == 0U) return &group.history.back();
        return &group.history[Below(group.history.size())];
    }

    bool Stage(std::size_t g, Entry entry) {
        auto& group = groups_[g];
        if (!group.up) return false;
        group.tail.Apply(entry, mutation_);
        group.log.push_back(std::move(entry));
        return true;
    }

    bool StageRecords(std::size_t g, const std::optional<RangeRecords>& next) {
        if (!next || !groups_[g].up) return false;
        return Stage(g, DecodeRangeEntry(EncodeRangeEntry(MakeRangeEntry(groups_[g].tail.records, *next))));
    }

    // A rule that refuses the request does nothing.
    template <class Rule>
    bool Step(std::size_t g, const Rule& rule) {
        std::optional<RangeRecords> next;
        try {
            next = rule(groups_[g].tail.records);
        } catch (const RangeStepRefusedError&) {
            return false;
        }
        return StageRecords(g, next);
    }

    bool Commit(std::size_t g) {
        auto& group = groups_[g];
        if (!group.up || !group.quorum || group.committed == group.log.size()) return false;
        const auto& entry = group.log[group.committed];
        if (const auto* write = std::get_if<Write>(&entry)) Record(group.applied.records.ranges.at(write->range).box, *write);
        group.applied.Apply(entry, mutation_);
        ++group.committed;
        if (const auto* change = std::get_if<RangeEntry>(&entry)) {
            group.history.push_back(group.applied.records);
            group.last_change = *change;
            if (g == kMap)
                for (const auto& [id, plan] : group.applied.records.changes) plans_.emplace(id, plan);
        }
        return true;
    }

    void CommitSome() {
        const auto g = Below(kGroups);
        for (auto left = 1U + Below(4U); left != 0U; --left) (void)Commit(g);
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
        for (const auto& [id, range] : tail.records.ranges) {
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
        const auto parts = PublishedMap(groups_[kMap].tail.records).Parts();
        const auto part = parts[Below(parts.size())];
        const auto to = GroupId(Below(kGroups));
        const bool move = Below(3U) == 0U;
        const auto axis = static_cast<std::uint8_t>(Below(2U));
        const auto at = axis == 0U ? kFirstX + 1 + static_cast<std::int64_t>(Below(3U)) : std::int64_t{1};
        const auto splits = axis == 0U ? part.box.first.x < at && at <= part.box.last.x : part.box.first.y < at && at <= part.box.last.y;
        if (move ? to == part.group : !splits) return false;
        return Step(kMap, [&](const RangeRecords& records) {
            return std::optional(move ? PlanMove(records, part.range, to) : PlanSplit(records, part.range, axis, at, to));
        });
    }

    bool CancelSomething() { return !plans_.empty() && Cancel(std::next(plans_.begin(), static_cast<std::ptrdiff_t>(Below(plans_.size())))->first); }

    // A request of the operator. It can arrive long after the change.
    bool Cancel(RangeChangeId change) {
        const auto found = plans_.find(change);
        if (found == plans_.end()) return false;
        const auto range = found->second.source.range;
        return Step(GroupOf(found->second.source.group), [&](const RangeRecords& records) {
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
        return Step(GroupOf(plan.source.group), [&](const RangeRecords& records) {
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
        return Step(GroupOf(target.group),
            [&](const RangeRecords& records) { return BeginImport(records, target.range, change, plan); });
    }

    // The slot at the source, if the source has accepted the change.
    [[nodiscard]] const RangeData* Source(const LocalRange& range) const {
        const auto& group = groups_[GroupOf(range.parent_group)];
        if (!group.up) return nullptr;
        const auto data = group.applied.data.find(range.parent);
        return data == group.applied.data.end() || data->second.slot.change != range.change ? nullptr : &data->second;
    }

    [[nodiscard]] const LocalRange* Importing(std::size_t g, RangeId id) const {
        const auto& ranges = groups_[g].tail.records.ranges;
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
        const auto& range = groups_[g].tail.records.ranges.at(id);
        if (!range.writable() || !range.changing()) return false;
        if (!TargetsFollow(range) && (fair_ || Below(8U) != 0U)) return false;
        const auto& state = mutation_ == Mutation::kEarlyEnds ? groups_[g].applied : groups_[g].tail;
        const auto data = state.data.find(id);
        if (data == state.data.end()) return false;
        const auto ends = Ends(id, {data->second.parts[0].clock, data->second.parts[1].clock});
        const auto change = range.change;
        return Step(g, [&](const RangeRecords& records) { return FreezeRange(records, id, change, ends); });
    }

    // The limit of the freeze has passed.
    bool Thaw(std::size_t g, RangeId id) {
        const auto& ranges = groups_[g].tail.records.ranges;
        const auto range = ranges.find(id);
        if (range == ranges.end()) return false;
        const auto freeze = range->second.freeze;
        return Step(g, [&](const RangeRecords& records) { return ThawRange(records, id, freeze); });
    }

    [[nodiscard]] std::optional<RangeAnswer> Ask(const LocalRange& range) {
        const auto* records = Seen(GroupOf(range.parent_group));
        if (records == nullptr) return std::nullopt;
        return AnswerAbout(*records, range.parent, range.change);
    }

    bool Complete(std::size_t g, RangeId id) {
        const auto* range = Importing(g, id);
        if (range == nullptr) return false;
        const auto& parts = groups_[g].tail.data.at(id).parts;
        if (!parts[0].copied || !parts[1].copied) return false;
        const auto answer = Ask(*range);
        if (!answer) return false;
        const auto applied = Ends(range->parent, {Position(g, id, 0U), Position(g, id, 1U)});
        return Step(g, [&](const RangeRecords& records) { return CompleteImport(records, id, *answer, applied); });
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
        const auto& range = groups_[g].tail.records.ranges.at(id);
        if (range.state != RangeState::kFrozen) return false;
        const auto reports = Reports(range);
        return Step(g, [&](const RangeRecords& records) { return HandOver(records, id, reports); });
    }

    // Not a request but the end of the import, so a refusal is an error.
    bool Settle(std::size_t g, RangeId id) {
        const auto* range = Importing(g, id);
        if (range == nullptr) return false;
        auto answer = Ask(*range);
        if (!answer) return false;
        if (mutation_ == Mutation::kNoProof && range->freeze != 0U) {
            answer->kind = Kind::kMoved;
            answer->freeze = range->freeze;
        }
        return StageRecords(g, FinishImport(groups_[g].tail.records, id, *answer));
    }

    bool Close(RangeChangeId change, const RangePlan& plan) {
        const auto* source = Seen(GroupOf(plan.source.group));
        if (source == nullptr) return false;
        const auto answer = AnswerAbout(*source, plan.source.range, change);
        return Step(kMap, [&](const RangeRecords& records) { return CloseChange(records, change, answer); });
    }

    bool CleanUp(std::size_t g, RangeId id) {
        const auto& range = groups_[g].tail.records.ranges.at(id);
        if (range.state != RangeState::kRetired) return false;
        const auto* map = Seen(kMap);
        if (map != nullptr && Step(g, [&](const RangeRecords& records) { return MarkPublished(records, id, *map); })) return true;
        const auto reports = Reports(groups_[g].tail.records.ranges.at(id));
        return Step(g, [&](const RangeRecords& records) { return DropRange(records, id, reports); });
    }

    // A random range of a random group in one of its states.
    [[nodiscard]] std::optional<std::pair<std::size_t, RangeId>> Pick(RangeState state) {
        std::vector<std::pair<std::size_t, RangeId>> found;
        for (std::size_t g = 0U; g < kGroups; ++g)
            for (const auto& [id, range] : groups_[g].tail.records.ranges)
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
            case 10U: return Below(4U) == 0U && Thaw(g, id);
            default: return CleanUp(g, id);
        }
    }

    bool NextStep() {
        for (std::size_t g = 0U; g < kGroups; ++g)
            if (Commit(g)) return true;
        const auto changes = groups_[kMap].applied.records.changes;
        for (const auto& [change, plan] : changes) {
            if (Close(change, plan) || Accept(change, plan)) return true;
            for (const auto& target : plan.targets)
                if (Import(change, plan, target)) return true;
        }
        for (std::size_t g = 0U; g < kGroups; ++g) {
            const auto ranges = groups_[g].tail.records.ranges;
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
                        if (Decide(g, id)) return true;
                        break;
                    case RangeState::kRetired:
                        if (CleanUp(g, id)) return true;
                        break;
                }
        }
        return false;
    }

    [[nodiscard]] bool Owns(const LocalRange& range) const {
        if (range.state != RangeState::kImporting) return range.readable();
        const auto& source = groups_[GroupOf(range.parent_group)].applied.records;
        return AnswerAbout(source, range.parent, range.change).kind == Kind::kMoved;
    }

    void Check() const {
        for (const auto& coord : Space()) {
            std::size_t owners = 0U;
            std::size_t writers = 0U;
            const RangeData* data = nullptr;
            for (const auto& group : groups_) {
                for (const auto& [id, range] : group.applied.records.ranges) {
                    if (!range.box.Contains(coord) || !Owns(range)) continue;
                    ++owners;
                    data = &group.applied.data.at(id);
                }
                for (const auto& [id, range] : group.tail.records.ranges)
                    if (range.writable() && range.box.Contains(coord)) ++writers;
            }
            Require(owners == 1U, "a chunk does not have exactly one owner");
            Require(writers <= 1U, "two leaders take writes for a chunk");
            for (std::size_t i = 0U; i < kTables; ++i) {
                const auto& cells = data->parts[i].cells;
                const auto cell = cells.find(coord);
                const auto expected = truth_[i].find(coord);
                if (expected == truth_[i].end()) Require(cell == cells.end(), "a chunk has a write that nobody made");
                else Require(cell != cells.end() && cell->second == expected->second, "the owner does not have exactly the committed writes");
            }
        }
    }

    // Nothing is open, the map names every owner, and the oldest map leads to
    // them.
    void CheckEnd() {
        const auto& records = groups_[kMap].applied.records;
        Require(records.changes.empty(), "a change stays open in the map");
        std::vector<RangePart> serving;
        for (std::size_t g = 0U; g < kGroups; ++g)
            for (const auto& [id, range] : groups_[g].applied.records.ranges) {
                if (range.state == RangeState::kRetired) continue;
                Require(range.state == RangeState::kServing && !range.changing(), "a change stays open in a group");
                serving.push_back({id, GroupId(g), range.box});
            }
        const auto sorted = [](std::vector<RangePart> parts) {
            std::ranges::sort(parts, {}, &RangePart::range);
            return parts;
        };
        const auto& map = PublishedMap(records);
        Require(sorted(map.Parts()) == sorted(serving), "the map differs from the owners");
        Require(sorted(RangeMap::FromParts(2U, serving).Parts()) == sorted(serving), "the map cannot be built again");
        for (auto client : clients_)
            for (const auto& coord : Space())
                for (std::size_t hops = 0U;; ++hops) {
                    Require(hops <= plans_.size(), "a client does not find the owner");
                    const auto part = client.map.Find(coord);
                    const auto& asked = groups_[GroupOf(part.group)].applied.records;
                    if (asked.ranges.at(part.range).writable()) break;
                    Learn(client, part, &asked, nullptr);
                }
    }

    Mutation mutation_;
    std::mt19937_64 random_;
    bool fair_;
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

void RandomHistory(Mutation mutation, std::uint64_t seed) {
    World world(mutation, seed, static_cast<std::size_t>(seed % kGroups), false);
    world.Run(400U);
    world.Finish();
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

template <class Function>
bool Fails(const std::string& name, const Function& run) {
    try {
        run();
    } catch (const std::exception& error) {
        std::cout << name << ": " << error.what() << "\n";
        return true;
    }
    return false;
}
}  // namespace

// Usage: chunkdb_range_change_model_test [HISTORIES [FIRST_SEED]]
int main(int argc, char** argv) {
    const std::uint64_t histories = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 150U;
    const std::uint64_t first_seed = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 1U;
    for (std::uint64_t seed = first_seed; seed < first_seed + histories; ++seed)
        if (Fails("seed " + std::to_string(seed), [&] { RandomHistory(Mutation::kNone, seed); })) return 1;

    std::size_t interrupted = 0U;
    for (const bool split : {true, false})
        for (std::size_t kind = 0U; kind < World::kInterruptions; ++kind)
            for (std::size_t at = 0U;; ++at) {
                bool reached = false;
                const auto name = std::string(split ? "split" : "move") + ", interruption " + std::to_string(kind) + " before step " + std::to_string(at);
                if (Fails(name, [&] { reached = InterruptedChange(kind, at, split); })) return 1;
                if (!reached) break;
                ++interrupted;
            }

    // The model is worth something only if it notices a broken rule.
    for (const auto mutation : kMutations) {
        bool found = false;
        for (std::uint64_t seed = 1U; seed <= 300U && !found; ++seed)
            found = Fails(std::string("broken rule '") + Name(mutation) + "', seed " + std::to_string(seed),
                [&] { RandomHistory(mutation, seed); });
        if (!found) {
            std::cerr << "no history finds the broken rule '" << Name(mutation) << "'\n";
            return 1;
        }
    }
    std::cout << "range change model passed: " << histories << " random histories, " << interrupted << " interrupted changes\n";
    return 0;
}
