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
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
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
// All members of a group can restart, or restart with files of an earlier state. Then a
// chunk never has two owners, and no range drops data that its successor lacks. A small
// model of the members of one group shows when a new leader needs no confirmation.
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
    // The rest is about groups whose members all restarted, perhaps with older files.
    // Such a group serves at once.
    kNoConfirmation,
    // Whoever answers its question keeps what the group said before.
    kOldAnswers,
    // It answers before its own log is committed.
    kEarlyAnswer,
    // The map group asks nobody.
    kMapAlone,
    // A range serves although a target has not answered.
    kNoWaiting,
    // The group overlooks one kind of evidence.
    kNoOwner,
    kNoServingCopy,
    kNoLaterFreeze,
    kNoLaterWrites,
    kNoMovedCopy,
    kNoReleased,
    kNoDefinitions,
    // The source releases changes that a target has not committed.
    kEarlyRelease,
    // A leader that waits does not hear that a group was removed.
    kNoNewView,
    // The map group does not listen to groups that it does not know.
    kNoCaller,
};
constexpr const char* kOneOwner = "a chunk does not have exactly one owner";
constexpr const char* kTwoWriters = "two leaders take writes for a chunk";
constexpr const char* kLost = "the owner lost a committed write";
constexpr const char* kTwice = "the owner has a write twice";
constexpr const char* kFalling = "a revision is not above the earlier ones";
constexpr const char* kStaysOpen = "a change stays open in a group";
constexpr const char* kOtherMap = "the map differs from the owners";
constexpr const char* kTwoServe = "two groups serve a chunk";
constexpr const char* kNoCopy = "a range drops data that its successor does not have";
constexpr const char* kNobody = "nobody serves a chunk, and nothing says why";
constexpr const char* kMissing = "a copied write is missing";
constexpr const char* kUnnoticed = "nobody notices the rollback";
constexpr const char* kFalseAlarm = "a group stops without a rollback";
constexpr const char* kStaysInMap = "a change stays open in the map";
constexpr const char* kEndless = "the steps do not end";
struct Broken {
    Mutation mutation = Mutation::kNone;
    const char* name = "";
    // Another check can stop a history first. Then another history has to show
    // that this one works.
    std::array<std::string_view, 4> found{};
    // Whether a rebuilt map uses change IDs again.
    bool reuse = false;
    // Whether groups restart in this history.
    bool restarts = false;
    // Where the search begins, only to save time. After a change of the model
    // it goes on to a later seed.
    std::uint64_t first_seed = 1U;
};
constexpr std::array<Broken, 13> kBroken{{
    {Mutation::kAnyFreeze, "any freeze", {kLost, kLost}, false, false, 3U},
    {Mutation::kNoProof, "no proof", {kOneOwner, kTwoServe}, false, false, 4U},
    {Mutation::kEarlyEnds, "early ends", {kLost, kLost}, false, false, 39U},
    {Mutation::kUncommittedAnswer, "uncommitted answer", {kOneOwner, kOneOwner}, false, false, 1U},
    {Mutation::kLateCancel, "late cancel", {kOneOwner, kTwoWriters}, false, false, 15U},
    {Mutation::kForgottenCancel, "forgotten cancel", {kStaysOpen, kOtherMap}, false, false, 42U},
    {Mutation::kLastCut, "last cut", {kLost, kLost}, false, false, 25U},
    {Mutation::kBlindWrites, "blind writes", {kTwice, kTwice}, false, false, 1U},
    {Mutation::kLowClock, "low clock", {kFalling, kFalling}, false, false, 1U},
    {Mutation::kAnyPlan, "any plan", {kOneOwner, kTwoWriters}, true, false, 15U},
    {Mutation::kNoConfirmation, "no confirmation", {kTwoServe, kTwoWriters}, false, true, 1U},
    {Mutation::kEarlyRelease, "early release", {kLost, kMissing, kStaysInMap, kStaysOpen}, false, true, 1U},
    {Mutation::kMapAlone, "map alone", {kStaysInMap, kStaysOpen, kOtherMap, kTwoServe}, false, true, 1U},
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
    // Every target has the writes through here, and they are gone.
    std::array<std::uint64_t, kTables> released{};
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
struct Release {
    RangeId range = 0U;
    std::array<std::uint64_t, kTables> through{};
};
using SharedRecords = std::shared_ptr<const RangeRecords>;
// A change of the records. Only some have the encoded entry, because its digests
// take most of the time.
struct Step {
    SharedRecords after{};
    std::optional<RangeEntry> entry{};
};
using Entry = std::variant<Step, Write, Copy, Follow, Release>;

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

    void Do(const Release& release, Mutation) {
        auto& slot = data.at(release.range).slot;
        for (std::size_t i = 0U; i < kTables; ++i) {
            std::erase_if(slot.writes[i], [&](const Change& change) { return change.revision <= release.through[i]; });
            slot.released[i] = std::max(slot.released[i], release.through[i]);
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
                Require(cell.revision == change.before, kMissing);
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
    // The state before the log.
    State first{};
    // Since the last restart of all members: whether the leader may serve, and in the map
    // group whether every group has shown that its map is not an old one.
    bool confirmed = true;
    bool proven = true;
    // How many leaders it had, and how much of `history` it told before it had to ask again.
    std::size_t leaders = 0U;
    std::size_t told = 0U;
    // In the memory of the leader: from where on the answers of each group count.
    std::array<std::size_t, kGroups> since{};
    // The length of `history` when the group was put back.
    std::size_t put_back = 0U;
    // The questions of a restarted leader. A group that was asked has a number of entries
    // to commit before it answers, under the same leader.
    struct Asked {
        std::size_t leader = 0U;
        std::size_t entries = 0U;
        bool answered = false;
    };
    std::array<std::optional<Asked>, kGroups> asked{};
    std::optional<ClusterView> view{};
    std::vector<RangeReport> reports{};
    std::map<RangeChangeId, RangeAnswer> answers{};
    // The changes about which a group has not answered yet, and the range of this group that
    // waits for it, or 0. Every member knows them.
    std::map<RangeChangeId, RangeId> pending{};
    // How much of its copies each target has said that it has, by copy and table.
    std::array<std::map<std::pair<RangeId, std::size_t>, std::uint64_t>, kGroups> acks{};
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

// Fixed histories of a move, in which one group is put back. The rules lead to a group
// that stops and says why, and each of these mutations to a violation.
struct PutBackCase {
    const char* name = "";
    Mutation broken = Mutation::kNone;
    std::string_view found{};
};
constexpr std::array<PutBackCase, 9> kPutBackCases{{
    {"the target serves, and the source is frozen again", Mutation::kNoServingCopy, kTwoServe},
    {"the same, and the target cannot be reached", Mutation::kNoWaiting, kTwoServe},
    {"the target has lost the copy that it was given", Mutation::kNoMovedCopy, kOtherMap},
    {"the source has lost the whole move", Mutation::kNoOwner, kTwoServe},
    {"the source has lost its freeze", Mutation::kNoLaterFreeze, kStaysInMap},
    {"the source has lost a write that the copy has", Mutation::kNoLaterWrites, kLost},
    {"the copy has lost changes that the source released", Mutation::kNoReleased, kStaysInMap},
    {"the source has lost a change of its definitions", Mutation::kNoDefinitions, kUnnoticed},
    // Here nobody stops.
    {"an operator removes the target that the source waits for", Mutation::kNoNewView, kNobody},
}};

class World {
  public:
    // `restarts` allows restarts of whole groups, and `rollbacks` with older files too.
    World(Mutation mutation, std::uint64_t seed, std::size_t home, bool fair, bool restarts = false, bool rollbacks = false)
        : mutation_(mutation), random_(seed), fair_(fair), restarts_(restarts), rollbacks_(rollbacks) {
        for (std::size_t i = 0U; i < kGroups; ++i) {
            const auto records = FirstRecords(i, home);
            if (i == home) groups_[i].applied.data[1U];
            groups_[i].applied.records = std::make_shared<const RangeRecords>(records);
            groups_[i].tail = groups_[i].applied;
            groups_[i].history.push_back(groups_[i].applied.records);
            groups_[i].first = groups_[i].applied;
        }
        if (restarts_ && !fair_ && home != kLate && Below(3U) == 0U) Unjoin();
        if (restarts_) {
            constexpr std::array<std::size_t, 4> kRates{60U, 120U, 250U, 500U};
            rate_ = kRates[Below(kRates.size())];
            if (Below(3U) != 0U) victims_.erase(victims_.begin() + static_cast<std::ptrdiff_t>(Below(kGroups)));
        }
        const auto& first = PublishedMap(*groups_[kMap].applied.records);
        for (std::size_t i = 0U; i < 3U; ++i) clients_.push_back({first});
    }

    // The last steps and the state, for a person who looks for the cause of a violation.
    void Explain() const {
        for (const auto& note : notes_) std::cerr << "  " << note << "\n";
        Describe();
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
            else if (restarts_ && roll < 49U) (void)Hear();
            else if (roll < 49U) (void)((reuse || Below(2U) == 0U) ? Rebuild(reuse) : AnyStep());
            else (void)AnyStep();
            // Just after a decision a rollback does the most harm.
            if (const auto decided = std::exchange(decided_, std::nullopt); rollbacks_ && decided && Below(20U) == 0U) {
                while (Commit(*decided)) {}
                Restart(Below(3U) == 0U ? Below(kGroups) : *decided, true);
            }
            if (restarts_ && Below(rate_) == 0U) Restart(victims_[Below(victims_.size())], rollbacks_ && Below(2U) == 0U);
            if (rollbacks_ && Below(1500U) == 0U) (void)Remove(1U + Below(kGroups - 1U));
            if (rollbacks_ && Below(200U) == 0U) ReturnRemoved();
            for (std::size_t g = 0U; g < kGroups; ++g)
                if (Below(10U) == 0U) Repair(g);
            Check();
            if (excused_) return;
        }
    }

    // The next step of the procedure with fresh answers. False when nothing is
    // left to do.
    bool FairStep() {
        if (excused_) return false;
        const bool stepped = NextStep();
        Check();
        return stepped;
    }

    // Every group works again, and every change must end.
    void Finish() {
        End();
        if (excused_) return;
        // A group that stopped can leave a change that waits for an operator.
        if (AnyStopped() || std::ranges::find(gone_, true) != gone_.end()) CheckServed();
        else CheckEnd();
    }
    [[nodiscard]] bool AnyStopped() const {
        return std::ranges::any_of(groups_, [](const Group& group) { return !group.applied.records->cluster->stopped.empty(); });
    }
    // A server that is away comes back, unless it is stopped for good or not there yet.
    void Repair(std::size_t g) {
        if (!gone_[g] && (g != kLate || joined_)) groups_[g].up = true;
        groups_[g].quorum = true;
    }
    void End() {
        fair_ = true;
        for (std::size_t g = 0U; g < kGroups; ++g) Repair(g);
        // An end that is reached with something open is another violation, in CheckEnd.
        for (std::size_t i = 0U; FairStep(); ++i)
            if (i >= 5000U) {
                Require(false, kEndless);
            }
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
        if (rolled_) {
            // The successors that a client knows can be those of a change that is forgotten.
            client.map = PublishedMap(*groups_[kMap].applied.records);
            return false;
        }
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
        ++group.leaders;
        for (std::size_t other = 0U; other < kGroups; ++other) group.since[other] = Next(other);
        group.acks = {};
        ForgetQuestions(g);
    }

    // All members of a group restart, with `older` from an earlier state of their files.
    void Restart(std::size_t g, bool older) {
        if (gone_[g] || (g == kLate && !joined_)) return;
        (void)Note(true, older ? "restarts with older files" : "restarts", g);
        ChangeLeader(g, true);
        if (mutation_ != Mutation::kNoConfirmation) Forget(g);
        if (older) {
            constexpr std::array<std::size_t, 4> kDepths{2U, 6U, 20U, 60U};
            const auto committed = groups_[g].committed;
            PutBack(g, committed - std::min(committed, Below(kDepths[Below(kDepths.size())]) + 1U));
        }
    }

    // The group has to ask the others before it does anything.
    void Forget(std::size_t g) {
        auto& group = groups_[g];
        if (Answers(g)) group.told = group.history.size();
        group.confirmed = false;
        group.pending.clear();
        if (g == kMap) group.proven = false;
        ForgetQuestions(g);
    }
    void ForgetQuestions(std::size_t g) {
        auto& group = groups_[g];
        group.asked = {};
        group.view.reset();
        group.reports.clear();
        group.answers.clear();
    }

    // Only the first `kept` entries are left.
    void PutBack(std::size_t g, std::size_t kept) {
        auto& group = groups_[g];
        group.committed = kept;
        group.log.erase(group.log.begin() + static_cast<std::ptrdiff_t>(kept), group.log.end());
        group.applied = group.first;
        for (const auto& entry : group.log) group.applied.Apply(entry, mutation_);
        group.tail = group.applied;
        group.put_back = group.history.size();
        if (Answers(g)) group.history.push_back(group.applied.records);
        group.last_change.reset();
        ForgetWrites();
    }

    // The group that can join later has no record in the map group at first.
    void Unjoin() {
        joined_ = false;
        groups_[kLate].up = false;
        auto& map = groups_[kMap];
        auto records = *map.first.records;
        records.groups.erase(GroupId(kLate));
        map.first.records = std::make_shared<const RangeRecords>(std::move(records));
        map.applied = map.tail = map.first;
        map.history = {map.first.records};
    }
    bool Join() {
        const auto& map = groups_[kMap];
        if (joined_ || !map.up) return false;
        if (map.applied.records->groups.contains(GroupId(kLate))) {
            joined_ = groups_[kLate].up = true;
            return true;
        }
        if (!Answers(kMap) || map.tail.records->groups.contains(GroupId(kLate))) return false;
        return Try(kMap, [](const RangeRecords& records) {
            auto next = records;
            GroupRecord group;
            group.name = "late";
            group.endpoints.push_back("chunks://late:4242");
            next.groups.emplace(GroupId(kLate), group);
            return std::optional(WithMapVersion(records, next));
        });
    }

    // An operator stops all members of a group for good and removes it. He does it again if
    // the map group is put back and forgets it. What only this group has is lost.
    bool Remove(std::size_t g) {
        const auto& map = groups_[kMap];
        const auto known = map.tail.records->groups.find(GroupId(g));
        if (g == kMap || known == map.tail.records->groups.end() || known->second.removed || !map.up || !map.tail.records->cluster->stopped.empty()) return false;
        if (!gone_[g]) {
            // One is enough.
            if (std::ranges::find(gone_, true) != gone_.end()) return false;
            gone_[g] = true;
            (void)Note(true, "is removed", g);
            groups_[g].up = false;
            Forget(g);
            ForgetWrites();
        }
        return StageRecords(kMap, RemoveGroup(*map.tail.records, GroupId(g)));
    }
    // Somebody starts it again, when the map group knows that it was removed.
    void ReturnRemoved() {
        for (std::size_t g = 1U; g < kGroups; ++g) {
            const auto& map = groups_[kMap];
            if (!gone_[g] || groups_[g].up || !Answers(kMap) || !map.up || !map.quorum) continue;
            const auto known = map.applied.records->groups.find(GroupId(g));
            if (known == map.applied.records->groups.end() || !known->second.removed) continue;
            groups_[g].up = groups_[g].quorum = true;
            ChangeLeader(g, true);
            for (std::size_t i = 0U; i < 200U && groups_[g].applied.records->cluster->stopped.empty(); ++i) {
                (void)ConfirmNext(g);
                (void)Commit(g);
                (void)Commit(kMap);
            }
            Require(!groups_[g].confirmed && !groups_[g].applied.records->cluster->stopped.empty(), "a removed group returns");
        }
    }


    // Steps until nothing is left to do.
    template <class Function>
    void Settled(const Function& step) {
        for (std::size_t i = 0U; i < 200U; ++i) {
            bool worked = step();
            for (std::size_t g = 0U; g < kGroups; ++g)
                while (Commit(g)) worked = true;
            Check();
            if (!worked) return;
        }
        Require(false, kEndless);
    }
    void Begin(RangeId range, std::size_t to) {
        Require(Plan(range, std::nullopt, to), "the plan is refused");
        Settled([] { return false; });
    }
    void RestartWith(std::size_t g, std::size_t entries) {
        ChangeLeader(g, false);
        if (mutation_ != Mutation::kNoConfirmation) Forget(g);
        PutBack(g, entries);
    }

    // The map group is put back and gives the ID of a plan to another one, while the first
    // plan is still on its way. Random histories meet this too rarely.
    void OldPlan() {
        constexpr std::size_t kSource = 1U;
        constexpr std::size_t kTarget = 2U;
        Begin(1U, kTarget);
        const auto old = groups_[kMap].applied.records->changes.at(1U);
        RestartWith(kMap, 0U);
        Settled([&] { return Prove() || ConfirmNext(kMap); });
        Begin(1U, kMap);
        const auto before = groups_[kSource].committed;
        // The source looks at what it still has of the map group.
        const auto& source = groups_[kSource];
        const auto& maps = groups_[kMap].history;
        const auto held = [&](const SharedRecords& records) {
            const auto plan = records->changes.find(1U);
            return plan != records->changes.end() && plan->second == old;
        };
        if (std::none_of(maps.begin() + static_cast<std::ptrdiff_t>(source.since[kMap]), maps.end(), held)) return;
        Require(Accept(1U, old), "the old plan is refused");
        Settled([] { return false; });
        Require(Import(1U, old, old.targets.front()), "the old plan is refused");
        const auto id = old.targets.front().range;
        Settled([&] {
            return Settle(kTarget, id) || CopyPiece(kTarget, id, 0U) || CopyPiece(kTarget, id, 1U) || Complete(kTarget, id) ||
                Freeze(kSource, 1U) || Decide(kSource, 1U);
        });
        RestartWith(kSource, before);
        Settled([&] { return ConfirmNext(kSource); });
        Require(false, "an old plan begins");
    }

    void PutBackInMove(std::size_t number) {
        constexpr std::size_t kSource = 1U;
        constexpr std::size_t kTarget = 2U;
        const auto& source = groups_[kSource];
        const auto& target = groups_[kTarget];
        const auto from = [&]() -> const LocalRange& { return source.applied.records->ranges.at(1U); };
        const auto copy = [&]() -> const LocalRange* {
            const auto found = target.applied.records->ranges.find(2U);
            return found == target.applied.records->ranges.end() ? nullptr : &found->second;
        };
        const auto copied = [&] {
            return copy() != nullptr && target.applied.data.at(2U).parts[0].copied && target.applied.data.at(2U).parts[1].copied;
        };
        // The entries of the source while it still served, and once it was frozen.
        std::size_t open = 0U;
        std::size_t frozen = 0U;
        const auto until = [&](const auto& reached) {
            while (!reached()) {
                Require(FairStep(), "the move does not go on");
                if (from().state == RangeState::kServing && from().changing()) open = source.committed;
                if (from().state == RangeState::kFrozen) frozen = source.committed;
            }
        };
        const std::vector<std::pair<std::size_t, ChunkCoord>> cell{{0U, Space().front()}};
        Require(WriteAt(kSource, cell) && Commit(kSource), "a write is refused");
        Begin(1U, kTarget);
        switch (number) {
            case 0U:
            case 1U:
                until([&] { return copy() != nullptr && copy()->freeze != 0U; });
                // Its map stays behind.
                groups_[kMap].quorum = false;
                until([&] { return copy()->readable(); });
                ChangeLeader(kMap, false);
                groups_[kMap].quorum = true;
                RestartWith(kSource, frozen);
                if (number == 0U) break;
                groups_[kTarget].up = false;
                while (FairStep()) {}
                Require(source.confirmed && Waits(kSource, 1U), "the range does not wait");
                groups_[kTarget].up = true;
                break;
            case 2U:
                until([&] { return from().state == RangeState::kRetired; });
                RestartWith(kTarget, 0U);
                break;
            case 3U:
                while (FairStep()) {}
                RestartWith(kSource, 0U);
                break;
            case 4U:
                until([&] { return copy() != nullptr && copy()->freeze != 0U; });
                RestartWith(kSource, open);
                Settled([&] { return ConfirmNext(kSource); });
                (void)WriteAt(kSource, cell);
                break;
            case 6U: {
                until([&] { return copied(); });
                const auto kept = target.committed;
                Require(WriteAt(kSource, cell) && Commit(kSource) && FollowNext(kTarget, 2U, 0U, false) && Commit(kTarget), "the copy does not follow");
                Require(Acknowledge(kSource) && ReleaseWrites(kSource) && Commit(kSource), "the changes stay");
                RestartWith(kTarget, kept);
                break;
            }
            case 7U:
                while (FairStep()) {}
                Require(Define(kSource) && Commit(kSource) && Report() && Commit(kMap), "the definitions are not reported");
                RestartWith(kSource, source.committed - 1U);
                break;
            case 8U:
                until([&] { return from().state == RangeState::kFrozen; });
                groups_[kTarget].up = false;
                RestartWith(kSource, frozen);
                while (FairStep()) {}
                Require(source.confirmed && Waits(kSource, 1U), "the range does not wait");
                // The next leader knows what is open.
                ChangeLeader(kSource, false);
                while (FairStep()) {}
                Require(source.confirmed && Waits(kSource, 1U), "the range does not wait");
                Require(Remove(kTarget), "the group stays");
                Finish();
                return;
            default:
                until([&] { return copied(); });
                open = source.committed;
                Require(WriteAt(kSource, cell) && Commit(kSource) && FollowNext(kTarget, 2U, 0U, false) && Commit(kTarget), "the copy does not follow");
                RestartWith(kSource, open);
                break;
        }
        Finish();
        Require(AnyStopped(), kUnnoticed);
    }

    // The target has decided to serve, but its log has not. The question of the source waits.
    void EarlyAnswer() {
        constexpr std::size_t kSource = 1U;
        constexpr std::size_t kTarget = 2U;
        Begin(1U, kTarget);
        std::size_t frozen = 0U;
        for (;;) {
            Require(FairStep(), "the move does not go on");
            const auto state = groups_[kSource].applied.records->ranges.at(1U).state;
            if (state == RangeState::kFrozen) frozen = groups_[kSource].committed;
            if (state == RangeState::kRetired) break;
        }
        Require(Settle(kTarget, 2U), "the target does not take the range");
        RestartWith(kSource, frozen);
        while (ConfirmNext(kSource)) Check();
        Require(Commit(kTarget), "the target does not serve");
        Check();
        Finish();
    }

    // The source and the map group are put back to before a move, and the target cannot be
    // reached. Everyone waits until an operator removes it, and nothing it could know is
    // given out again. When it returns it stays out.
    void RemovedTarget() {
        constexpr std::size_t kSource = 1U;
        constexpr std::size_t kTarget = 2U;
        Begin(1U, kTarget);
        while (FairStep()) {}
        const auto known = *groups_[kTarget].applied.records->cluster;
        Require(groups_[kTarget].applied.records->ranges.at(known.last_range).writable(), "the range did not move");
        groups_[kTarget].up = false;
        RestartWith(kMap, 0U);
        RestartWith(kSource, 0U);
        while (FairStep()) {}
        Require(!groups_[kMap].proven && !groups_[kSource].confirmed, "a group does not wait for the one that is away");
        Require(Remove(kTarget), "the group stays");
        while (FairStep()) {}
        Require(groups_[kSource].confirmed && groups_[kSource].applied.records->ranges.at(1U).writable(), "the source still waits");
        Begin(1U, kMap);
        while (FairStep()) {}
        const auto& map = *groups_[kMap].applied.records;
        Require(map.cluster->last_range > known.last_range && map.cluster->last_change > known.last_change, "a number is given out again");
        ReturnRemoved();
        Check();
        Require(!groups_[kSource].applied.records->ranges.at(1U).readable(), "the later move did not end");
    }

    // The map group is put back to before a group joined and got a range. Another group
    // knows the version, or the forgotten one calls.
    void ForgottenJoin(bool witness) {
        constexpr std::size_t kSource = 1U;
        Unjoin();
        Settled([&] { return Join(); });
        Begin(1U, kLate);
        while (FairStep()) {}
        if (witness) {
            Require(Try(kSource, [&](const RangeRecords& records) { return HearVersion(records, version()); }), "the version is not news");
            Settled([] { return false; });
        } else {
            RestartWith(kSource, 0U);
        }
        RestartWith(kMap, 0U);
        while (FairStep()) {}
        Require(!groups_[kMap].applied.records->cluster->stopped.empty(), kUnnoticed);
        CheckServed();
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

    // Whether the leader of the group may tell others something: it leads, asked the other
    // groups after a restart, and nothing shows that its files are old.
    [[nodiscard]] bool Answers(std::size_t g) const {
        const auto& group = groups_[g];
        return group.confirmed && group.applied.records->cluster->stopped.empty() && (g != kMap || group.proven);
    }
    [[nodiscard]] bool Works(std::size_t g) const { return groups_[g].confirmed && groups_[g].tail.records->cluster->stopped.empty(); }
    // Whether a target of the range has not answered since the restart.
    [[nodiscard]] bool Waits(std::size_t g, RangeId range) const {
        return std::ranges::any_of(groups_[g].pending, [&](const auto& pending) { return pending.second == range; });
    }
    // The first of its later answers.
    [[nodiscard]] std::size_t Next(std::size_t g) const { return groups_[g].history.size() - (Answers(g) ? 1U : 0U); }

    // An answer that the leader of `by` has from the leader of `g`, given at any time since
    // it began to ask. In histories without restarts any member can answer.
    [[nodiscard]] std::optional<std::size_t> Answer(std::size_t by, std::size_t g) {
        const auto& group = groups_[g];
        if (!group.up) return std::nullopt;
        const auto first = groups_[by].since[g];
        const auto end = Answers(g) ? group.history.size() : group.told;
        if (first >= end) return std::nullopt;
        if (fair_ || by == g || Below(2U) == 0U) return end - 1U;
        return first + Below(end - first);
    }
    [[nodiscard]] const RangeRecords* Heard(std::size_t by, std::size_t g) {
        if (!restarts_) return Seen(g);
        const auto answer = Answer(by, g);
        return answer ? groups_[g].history[*answer].get() : nullptr;
    }

    // What every violation of the real rules needs to be understood.
    void Describe() const {
        for (std::size_t g = 0U; g < kGroups; ++g) {
            const auto& group = groups_[g];
            const auto& cluster = *group.applied.records->cluster;
            std::cerr << "group " << g << (group.confirmed ? "" : ", not confirmed") << (group.proven ? "" : ", map not proven") << ", change "
                      << cluster.last_change << ", version " << cluster.version << ", waits for " << group.pending.size() << ", "
                      << group.log.size() - group.committed << " open entries, stopped: '" << cluster.stopped << "'\n";
            for (const auto& [id, range] : group.applied.records->ranges)
                std::cerr << "  range " << id << " state " << static_cast<int>(range.state) << " change " << range.change << " freeze "
                          << range.freeze << " parent " << range.parent << " successors " << range.successors.size() << " x " << range.box.first.x
                          << " to " << range.box.last.x << (range.published ? " published" : "") << (range.dropped ? " dropped" : "") << "\n";
            for (const auto& [id, plan] : group.applied.records->changes)
                std::cerr << "  open change " << id << " of range " << plan.source.range << " on group " << GroupOf(plan.source.group) << "\n";
        }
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
            if (!Works(g) || Waits(g, id) || !range.writable() || !std::ranges::all_of(cells, [&](const auto& cell) { return box.Contains(cell.second); })) continue;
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
        if (!Answers(kMap)) return false;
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
        const auto g = GroupOf(found->second.source.group);
        if (!Works(g) || Waits(g, range)) return false;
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
        if (!Works(GroupOf(plan.source.group))) return false;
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
        const auto from = GroupOf(plan.source.group);
        const auto& source = groups_[from];
        if (!source.up || !Answers(from) || !Works(GroupOf(target.group))) return false;
        auto answer = AnswerAbout(*source.applied.records, plan.source.range, change);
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
        for (auto& [_, known] : next.groups) known.closed = std::min(known.closed, cluster.last_change);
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
        const auto from = GroupOf(range.parent_group);
        const auto& group = groups_[from];
        if (!group.up || !Answers(from)) return nullptr;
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
        if (source == nullptr || !Works(g)) return false;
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
        if (source == nullptr || !Works(g) || !groups_[g].tail.data.at(id).parts[table].copied) return false;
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
        if (!Works(g) || Waits(g, id) || !range.writable() || !range.changing()) return false;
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
        if (range == ranges.end() || !Works(g) || Waits(g, id)) return false;
        const auto freeze = range->second.freeze;
        return Try(g, [&](const RangeRecords& records) { return ThawRange(records, id, freeze); });
    }

    [[nodiscard]] std::optional<RangeAnswer> Ask(std::size_t g, RangeId id, const LocalRange& range) {
        const auto* records = Heard(g, GroupOf(range.parent_group));
        if (records == nullptr) return std::nullopt;
        auto answer = AnswerAbout(*records, range.parent, range.change);
        if (mutation_ == Mutation::kAnyPlan) answer.successors.push_back({id, GroupId(g), range.box});
        return answer;
    }

    bool Complete(std::size_t g, RangeId id) {
        const auto* range = Importing(g, id);
        if (range == nullptr || !Works(g)) return false;
        const auto& parts = groups_[g].tail.data.at(id).parts;
        if (!parts[0].copied || !parts[1].copied) return false;
        const auto answer = Ask(g, id, *range);
        if (!answer) return false;
        const auto applied = Ends(range->parent, {Position(g, id, 0U), Position(g, id, 1U)});
        return Try(g, [&](const RangeRecords& records) { return CompleteImport(records, id, *answer, applied); });
    }

    [[nodiscard]] std::vector<RangeReport> Reports(std::size_t g, const LocalRange& range) {
        std::vector<RangeReport> reports;
        for (const auto& target : range.successors) {
            const auto* records = Heard(g, GroupOf(target.group));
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
        if (range.state != RangeState::kFrozen || !Works(g) || Waits(g, id)) return false;
        const auto reports = Reports(g, range);
        if (!Try(g, [&](const RangeRecords& records) { return HandOver(records, id, reports); })) return false;
        decided_ = g;
        return true;
    }

    // Not a request but the end of the import, so a refusal is an error.
    bool Settle(std::size_t g, RangeId id) {
        const auto* range = Importing(g, id);
        if (range == nullptr || !Works(g)) return false;
        auto answer = Ask(g, id, *range);
        if (!answer) return false;
        if (answer->kind == Kind::kUnknown) {
            const auto* map = Heard(g, kMap);
            return map != nullptr && StageRecords(g, AbandonImport(*groups_[g].tail.records, id, *map));
        }
        if (mutation_ == Mutation::kNoProof && range->freeze != 0U) {
            answer->successors.push_back({id, GroupId(g), range->box});
            answer->kind = Kind::kMoved;
            answer->freeze = range->freeze;
        }
        try {
            if (!StageRecords(g, FinishImport(*groups_[g].tail.records, id, *answer))) return false;
            decided_ = g;
            return true;
        } catch (const RangeStepRefusedError& error) {
            // The end of the source is one that this copy lost.
            if (!restarts_) throw;
            return Stop(g, error.what());
        }
    }

    bool Close(RangeChangeId change, const RangePlan& plan) {
        if (!Answers(kMap)) return false;
        const auto* source = Heard(kMap, GroupOf(plan.source.group));
        if (source == nullptr) return false;
        const auto answer = AnswerAbout(*source, plan.source.range, change);
        return Try(kMap, [&](const RangeRecords& records) { return CloseChange(records, change, answer); });
    }

    bool CleanUp(std::size_t g, RangeId id) {
        const auto& range = groups_[g].tail.records->ranges.at(id);
        if (range.state != RangeState::kRetired || !Works(g)) return false;
        const auto* map = Heard(g, kMap);
        if (map != nullptr && Try(g, [&](const RangeRecords& records) { return MarkPublished(records, id, *map); })) return true;
        const auto retired = groups_[g].tail.records->ranges.at(id);
        if (!restarts_) {
            const auto reports = Reports(g, retired);
            return Try(g, [&](const RangeRecords& records) { return DropRange(records, id, reports, kKeptRecords); });
        }
        std::vector<RangeReport> reports;
        std::vector<std::size_t> since;
        for (const auto& target : retired.successors) {
            const auto from = GroupOf(target.group);
            const auto answer = Answer(g, from);
            const auto report = answer ? ReportOf(*groups_[from].history[*answer], target.range) : std::nullopt;
            if (!report) return false;
            reports.push_back(*report);
            since.push_back(*answer);
        }
        if (!Try(g, [&](const RangeRecords& records) { return DropRange(records, id, reports, kKeptRecords); })) return false;
        for (std::size_t i = 0U; i < reports.size(); ++i) {
            // A target that was put back after it answered has lost the data by itself.
            const auto& target = groups_[GroupOf(retired.successors[i].group)];
            const auto now = ReportOf(*target.applied.records, reports[i].range);
            Require(!now || now->active || target.put_back > since[i], kNoCopy);
        }
        return true;
    }

    // Nothing but a rollback may lead to this.
    bool Stop(std::size_t g, const std::string& reason) {
        (void)Note(true, ("stops: " + reason).c_str(), g);
        Require(rolled_, kFalseAlarm);
        return StageRecords(g, StopGroup(*groups_[g].tail.records, reason));
    }

    // The version of the maps arrives at another group.
    bool Hear() {
        const auto g = Below(kGroups);
        const auto* map = g == kMap || !Works(g) ? nullptr : Heard(g, kMap);
        return map != nullptr && Try(g, [&](const RangeRecords& records) { return HearVersion(records, map->cluster->version); });
    }

    enum class Reply { kNone, kUnderWay, kCame };
    // One step of a question that the leader of `by` asks the leader of `g`: the other one
    // gets it, and answers when its own log is committed.
    Reply Question(std::size_t by, std::size_t g) {
        auto& group = groups_[g];
        auto& asked = groups_[by].asked[g];
        if (by == g || (asked && asked->answered)) return Reply::kCame;
        if (!group.up || !group.quorum) return Reply::kNone;
        if (!asked || asked->leader != group.leaders) {
            if (mutation_ != Mutation::kOldAnswers) {
                group.since[by] = Next(by);
                group.acks[by].clear();
                for (const auto& [id, range] : group.tail.records->ranges) {
                    if (range.state != RangeState::kImporting || GroupOf(range.parent_group) != by) continue;
                    for (std::size_t table = 0U; table < kTables; ++table) {
                        group.read.erase({id, table});
                        group.cuts.erase({id, table});
                    }
                }
            }
            asked = Group::Asked{group.leaders, mutation_ == Mutation::kEarlyAnswer ? 0U : group.log.size()};
            return Reply::kUnderWay;
        }
        if (group.committed < asked->entries) return Reply::kNone;
        asked->answered = true;
        return Reply::kCame;
    }

    // The leader of the map group asks every group after a restart. One step.
    bool Prove() {
        auto& map = groups_[kMap];
        if (map.proven || !map.up || !map.quorum || map.committed != map.log.size() || !map.tail.records->cluster->stopped.empty()) return false;
        bool all = true;
        for (std::size_t g = 0U; g < kGroups && mutation_ != Mutation::kMapAlone; ++g) {
            const auto known = map.tail.records->groups.find(GroupId(g));
            if (g == kMap || known == map.tail.records->groups.end() || known->second.removed || (map.asked[g] && map.asked[g]->answered)) continue;
            const auto reply = Question(kMap, g);
            if (reply == Reply::kUnderWay) return true;
            if (reply == Reply::kNone) {
                all = false;
                continue;
            }
            if (const auto sign = OldMapSign(*groups_[g].applied.records, *map.applied.records); !sign.empty()) return Stop(kMap, sign);
            return true;
        }
        if (!all) return false;
        // Groups call the map group. It waits long enough to hear one that it does not know.
        if (!map.tail.records->groups.contains(GroupId(kLate)) && joined_ && !gone_[kLate] && mutation_ != Mutation::kNoCaller && mutation_ != Mutation::kMapAlone) {
            if (groups_[kLate].up && groups_[kLate].quorum) return Stop(kMap, "a group calls that these maps do not know");
            // One of the known limits: nobody remembers this group, and it cannot be reached.
            excused_ = true;
            return false;
        }
        map.proven = true;
        map.asked = {};
        if (Answers(kMap)) map.history.push_back(map.applied.records);
        return true;
    }

    // One step of a restarted leader, until all have answered.
    bool ConfirmNext(std::size_t g) {
        auto& group = groups_[g];
        if (!group.up || !group.quorum || !group.tail.records->cluster->stopped.empty()) return false;
        if (group.confirmed && group.pending.empty()) return false;
        if (!group.confirmed && group.committed != group.log.size()) return false;
        if (!group.view) {
            if (!groups_[kMap].proven || !groups_[kMap].applied.records->cluster->stopped.empty()) return false;
            const auto reply = Question(g, kMap);
            if (reply != Reply::kCame) return reply == Reply::kUnderWay;
            try {
                group.view = ViewFor(*groups_[kMap].applied.records, GroupId(g));
            } catch (const RangeStepRefusedError& error) {
                return Stop(g, error.what());
            }
            // The next question to this group is another one.
            group.asked[kMap].reset();
            if (group.confirmed && mutation_ != Mutation::kNoMovedCopy)
                if (const auto signs = MissingRanges(*group.tail.records, *group.view); !signs.empty()) return Stop(g, signs.front().text);
            return true;
        }
        std::set<std::size_t> silent;
        for (const auto& question : Questions(g)) {
            const auto other = GroupOf(question.group);
            const bool known = question.target ? std::ranges::find(group.reports, question.range, &RangeReport::range) != group.reports.end()
                : group.answers.contains(question.change);
            if (known || (group.asked[other] && group.asked[other]->answered)) continue;
            const auto reply = Question(g, other);
            if (reply == Reply::kUnderWay) return true;
            if (reply == Reply::kNone) silent.insert(other);
            else TakeAnswers(g, other);
            if (reply == Reply::kCame && other != g) return true;
        }
        // It reads the view again while it waits, because an operator can remove a group.
        const auto& groups = groups_[kMap].applied.records->groups;
        if (mutation_ != Mutation::kNoNewView && std::ranges::any_of(silent, [&](std::size_t other) {
                const auto known = groups.find(GroupId(other));
                return known != groups.end() && known->second.removed && std::ranges::find(group.view->removed, GroupId(other)) == group.view->removed.end();
            })) {
            ForgetQuestions(g);
            return true;
        }
        // Without the last ones it can go on too, and those ranges wait.
        if (!silent.empty() && (group.confirmed || (!fair_ && Below(3U) != 0U))) return false;
        return Decided(g, silent);
    }

    // Those that are open. A group that works already asks only about the changes that wait.
    [[nodiscard]] std::vector<GroupQuestion> Questions(std::size_t g) const {
        const auto& group = groups_[g];
        auto questions = QuestionsFor(*group.tail.records, *group.view);
        if (group.confirmed) std::erase_if(questions, [&](const GroupQuestion& question) { return !group.pending.contains(question.change); });
        return questions;
    }

    void TakeAnswers(std::size_t g, std::size_t other) {
        auto& group = groups_[g];
        const auto& records = *groups_[other].applied.records;
        for (const auto& question : Questions(g)) {
            if (GroupOf(question.group) != other) continue;
            if (!question.target) {
                auto answer = AnswerAbout(records, question.range, question.change);
                const auto data = groups_[other].applied.data.find(question.range);
                if (data != groups_[other].applied.data.end() && data->second.slot.change == question.change)
                    answer.released = Ends(question.range, data->second.slot.released);
                group.answers.insert_or_assign(question.change, std::move(answer));
            } else if (auto report = ReportOf(records, question.range)) {
                report->through = Through(other, question.range, group.view->changes.at(question.change).source.range);
                std::erase_if(group.reports, [&](const RangeReport& old) { return old.range == question.range; });
                group.reports.push_back(std::move(*report));
            }
        }
    }

    bool Decided(std::size_t g, const std::set<std::size_t>& silent) {
        using Sign = PutBackSign::Kind;
        auto& group = groups_[g];
        const auto& records = *group.tail.records;
        std::map<RangeId, std::vector<RangeEnd>> own;
        for (const auto& [id, range] : group.tail.data) own.emplace(id, Ends(id, {Reached(range.parts[0]), Reached(range.parts[1])}));
        std::set<RangeChangeId> open;
        for (const auto& [change, _] : group.pending) open.insert(change);
        std::vector<PutBackSign> signs;
        if (!group.confirmed) signs = PutBackSigns(records, *group.view, group.reports, group.answers, own);
        else signs = LaterSigns(records, *group.view, open, group.reports, group.answers, own);
        std::erase_if(signs, [&](const PutBackSign& sign) {
            switch (mutation_) {
                case Mutation::kNoOwner:
                    return sign.kind == Sign::kOtherOwner || sign.kind == Sign::kEndedChange || sign.kind == Sign::kClosedChange;
                case Mutation::kNoServingCopy: return sign.kind == Sign::kServingCopy;
                case Mutation::kNoLaterFreeze: return sign.kind == Sign::kLaterFreeze;
                case Mutation::kNoLaterWrites: return sign.kind == Sign::kLaterWrites;
                case Mutation::kNoMovedCopy: return sign.kind == Sign::kMovedCopy || sign.kind == Sign::kMissingRange;
                case Mutation::kNoReleased: return sign.kind == Sign::kReleasedWrites;
                case Mutation::kNoDefinitions: return sign.kind == Sign::kDefinitions;
                default: return false;
            }
        });
        if (!signs.empty()) return Stop(g, signs.front().text);
        decltype(group.pending) pending;
        for (const auto& question : Questions(g)) {
            if (!silent.contains(GroupOf(question.group)) || mutation_ == Mutation::kNoWaiting) continue;
            pending.insert_or_assign(question.change, question.target ? group.view->changes.at(question.change).source.range : RangeId{0U});
        }
        group.pending = std::move(pending);
        if (silent.empty()) ForgetQuestions(g);
        changed_ = true;
        (void)Note(true, silent.empty() ? "is confirmed" : "is confirmed and still waits", g);
        if (!std::exchange(group.confirmed, true) && Answers(g)) group.history.push_back(group.applied.records);
        return true;
    }

    // A target tells how much it has, and once all have a change the source needs it no more.
    bool Acknowledge(std::size_t g) {
        if (!Works(g)) return false;
        bool news = false;
        for (const auto& [id, range] : groups_[g].tail.records->ranges) {
            if (!range.changing()) continue;
            for (const auto& target : range.successors) {
                const auto t = GroupOf(target.group);
                if (!groups_[t].up || (t != g && !Answers(t))) continue;
                const auto& state = mutation_ == Mutation::kEarlyRelease ? groups_[t].tail : groups_[t].applied;
                const auto data = state.data.find(target.range);
                const auto copy = state.records->ranges.find(target.range);
                if (data == state.data.end() || copy == state.records->ranges.end() || copy->second.change != range.change) continue;
                for (std::size_t i = 0U; i < kTables; ++i) {
                    if (!data->second.parts[i].copied) continue;
                    auto& ack = groups_[g].acks[t][{target.range, i}];
                    news = news || ack < data->second.parts[i].position.value();
                    ack = std::max(ack, data->second.parts[i].position.value());
                }
            }
        }
        return news;
    }
    bool ReleaseWrites(std::size_t g) {
        if (!Works(g)) return false;
        const auto& group = groups_[g];
        for (const auto& [id, range] : group.tail.records->ranges) {
            if (!range.changing() || Waits(g, id)) continue;
            const auto data = group.tail.data.find(id);
            if (data == group.tail.data.end()) continue;
            Release release;
            release.range = id;
            bool more = false;
            for (std::size_t i = 0U; i < kTables; ++i) {
                auto through = data->second.parts[i].clock;
                for (const auto& target : range.successors) {
                    const auto& acks = group.acks[GroupOf(target.group)];
                    const auto ack = acks.find({target.range, i});
                    through = std::min(through, ack == acks.end() ? 0U : ack->second);
                }
                release.through[i] = through;
                more = more || through > data->second.slot.released[i];
            }
            if (more) return Stage(g, std::move(release));
        }
        return false;
    }

    // The group changes a definition or its users, and the map group hears how often.
    bool Define(std::size_t g) { return Works(g) && StageRecords(g, CountUserChange(*groups_[g].tail.records)); }
    bool Report() {
        const auto g = Below(kGroups);
        for (std::size_t i = 0U; i < kGroups; ++i) {
            const auto from = (g + i) % kGroups;
            const auto* records = from == kMap || !Answers(kMap) ? nullptr : Heard(kMap, from);
            if (records != nullptr && Try(kMap, [&](const RangeRecords& map) { return HearDefinitions(map, GroupId(from), records->cluster->definitions); }))
                return true;
        }
        return false;
    }

    // A chunk can come from a later cut than the position.
    static std::uint64_t Reached(const Part& part) { return std::max(part.clock, part.position.value_or(0U)); }

    // How far the copy of a target has followed the source.
    [[nodiscard]] std::vector<RangeEnd> Through(std::size_t t, RangeId id, RangeId source) const {
        const auto range = groups_[t].applied.records->ranges.find(id);
        if (range == groups_[t].applied.records->ranges.end() || range->second.state != RangeState::kImporting) return {};
        const auto& parts = groups_[t].applied.data.at(id).parts;
        return Ends(source, {Reached(parts[0]), Reached(parts[1])});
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
        const std::size_t kinds = restarts_ ? 19U : 12U;
        const auto first = Below(kinds);
        for (std::size_t i = 0U; i < kinds; ++i)
            if (TryStep((first + i) % kinds)) return true;
        return false;
    }

    bool TryStep(std::size_t kind) {
        if (kind < 3U) {
            const auto by = restarts_ ? Below(kGroups) : kMap;
            const auto* map = Heard(by, kMap);
            if (map == nullptr || map->changes.empty()) return false;
            const auto& [change, plan] = *std::next(map->changes.begin(), static_cast<std::ptrdiff_t>(Below(map->changes.size())));
            if (kind == 0U) return (!restarts_ || by == GroupOf(plan.source.group)) && Note(Accept(change, plan), "accepts change", by, change);
            const auto& target = plan.targets[Below(plan.targets.size())];
            if (kind == 1U) return (!restarts_ || by == GroupOf(target.group)) && Note(Import(change, plan, target), "begins copy", GroupOf(target.group), target.range);
            return (!restarts_ || by == kMap) && Note(Close(change, plan), "closes change", kMap, change);
        }
        if (kind == 12U) return Note(Prove(), "asks as the map group", kMap);
        if (kind == 13U) return ConfirmNext(Below(kGroups));
        if (kind == 14U) return Acknowledge(Below(kGroups));
        if (kind == 15U) return ReleaseWrites(Below(kGroups));
        if (kind == 16U) return Below(20U) == 0U && Define(Below(kGroups));
        if (kind == 17U) return Below(4U) == 0U && Report();
        if (kind == 18U) return Below(10U) == 0U && Join();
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
            case 6U: return Note(Complete(g, id), "completes copy", g, id);
            case 7U: return Note(Settle(g, id), "settles copy", g, id);
            case 8U: return Note(Freeze(g, id), "freezes range", g, id);
            case 9U: return Note(Decide(g, id), "hands over range", g, id);
            case 10U: return Below(20U) == 0U && Note(Thaw(g, id), "thaws range", g, id);
            default: return Note(CleanUp(g, id), "cleans up range", g, id);
        }
    }

    bool NextStep() {
        for (std::size_t g = 0U; g < kGroups; ++g)
            if (Commit(g)) return true;
        if (restarts_) {
            for (std::size_t g = 0U; g < kGroups; ++g)
                if (gone_[g] && Remove(g)) return true;
            if (Join() || Prove()) return true;
            for (std::size_t g = 0U; g < kGroups; ++g)
                if (ConfirmNext(g)) return true;
        }
        const auto changes = Answers(kMap) && groups_[kMap].up ? groups_[kMap].applied.records->changes : std::map<RangeChangeId, RangePlan>{};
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
        if (range.state != RangeState::kImporting) return range.state == RangeState::kServing || range.state == RangeState::kFrozen;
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
        if (!std::exchange(changed_, false) || excused_) return;
        std::vector<std::pair<const RangeBox*, const RangeData*>> owners;
        std::vector<const RangeBox*> writers;
        std::vector<std::pair<const RangeBox*, const RangeData*>> readers;
        for (std::size_t g = 0U; g < kGroups; ++g) {
            const auto& group = groups_[g];
            for (const auto& [id, range] : group.applied.records->ranges) {
                if (Owns(g, id, range)) owners.emplace_back(&range.box, &group.applied.data.at(id));
                if (Works(g) && !Waits(g, id) && range.readable()) readers.emplace_back(&range.box, &group.applied.data.at(id));
            }
            for (const auto& [id, range] : group.tail.records->ranges)
                if (Works(g) && !Waits(g, id) && range.writable()) writers.push_back(&range.box);
        }
        for (const auto& coord : Space()) {
            const auto has = [&](const RangeBox* box) { return box->Contains(coord); };
            const auto owns = [&](const auto& owner) { return has(owner.first); };
            if (!rolled_) Require(std::ranges::count_if(owners, owns) == 1, kOneOwner);
            Require(std::ranges::count_if(readers, owns) <= 1, kTwoServe);
            Require(std::ranges::count_if(writers, has) <= 1, kTwoWriters);
            // After a rollback a chunk can wait for an operator. Whoever serves it has every
            // write that is left.
            const auto& holders = rolled_ ? readers : owners;
            const auto holder = std::ranges::find_if(holders, owns);
            if (holder == holders.end()) continue;
            const auto& parts = holder->second->parts;
            for (std::size_t i = 0U; i < kTables; ++i) {
                const auto cell = parts[i].cells.find(coord);
                const auto expected = truth_[i].find(coord);
                CheckCell(cell == parts[i].cells.end() ? nullptr : &cell->second, expected == truth_[i].end() ? nullptr : &expected->second);
            }
        }
    }

    // A rollback or a removal loses acknowledged writes. Those that no group has any more are
    // forgiven at this moment, and no others.
    void ForgetWrites() {
        for (std::size_t i = 0U; i < kTables; ++i)
            for (auto it = truth_[i].begin(); it != truth_[i].end();) {
                const Cell* best = nullptr;
                for (std::size_t g = 0U; g < kGroups; ++g) {
                    if (gone_[g]) continue;
                    for (const auto& [_, range] : groups_[g].applied.data) {
                        const auto cell = range.parts[i].cells.find(it->first);
                        if (cell == range.parts[i].cells.end() || !std::ranges::includes(it->second.writes, cell->second.writes)) continue;
                        if (best == nullptr || best->writes.size() < cell->second.writes.size()) best = &cell->second;
                    }
                }
                if (best == nullptr) it = truth_[i].erase(it);
                else (it++)->second = *best;
            }
        given_ = {};
        rolled_ = changed_ = true;
    }

    // Each chunk is served, or a group that has or had it says why it does not.
    void CheckServed() const {
        const auto stopped = [&](std::size_t g) { return !groups_[g].applied.records->cluster->stopped.empty(); };
        // Whoever still asks waits for a map group that says why it stopped.
        const auto asks = [&](std::size_t g) { return !groups_[g].confirmed && !stopped(g) && !gone_[g]; };
        for (std::size_t g = 0U; g < kGroups; ++g) Require(!asks(g) || stopped(kMap), kNobody);
        const auto out = [&](std::size_t g) { return stopped(g) || asks(g) || gone_[g]; };
        const auto& map = PublishedMap(*groups_[kMap].applied.records);
        for (const auto& coord : Space()) {
            bool explained = !stopped(kMap) && out(GroupOf(map.Find(coord).group));
            for (std::size_t g = 0U; g < kGroups; ++g)
                for (const auto& [id, range] : groups_[g].applied.records->ranges) {
                    if (!range.box.Contains(coord)) continue;
                    explained = explained || (Works(g) && range.readable() && !Waits(g, id)) || (out(g) && (!gone_[g] || range.state != RangeState::kImporting)) ||
                        (range.state == RangeState::kRetired && std::ranges::any_of(range.successors, [&](const RangePart& next) {
                            return next.box.Contains(coord) && out(GroupOf(next.group));
                        }));
                }
            Require(explained, kNobody);
        }
    }

    // Nothing is open, the map names every owner, and the oldest map leads to
    // them.
    void CheckEnd() {
        const auto& records = *groups_[kMap].applied.records;
        Require(records.changes.empty(), kStaysInMap);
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
        // The first map can have ranges that were given out again.
        if (rolled_) return;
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

    bool Note(bool done, const char* what, std::size_t g, std::uint64_t number = 0U) {
        if (!done || mutation_ != Mutation::kNone) return done;
        if (notes_.size() == 80U) notes_.pop_front();
        notes_.push_back("group " + std::to_string(g) + ": " + what + (number == 0U ? "" : " " + std::to_string(number)));
        return true;
    }

    std::deque<std::string> notes_{};
    Mutation mutation_;
    std::mt19937_64 random_;
    bool fair_;
    bool restarts_;
    bool rollbacks_;
    // The group whose hand-over or activation was the last step.
    std::optional<std::size_t> decided_{};
    // Whether acknowledged writes can be lost, because a group was put back or removed.
    bool rolled_ = false;
    // Whether the last group is in the cluster.
    static constexpr std::size_t kLate = 2U;
    bool joined_ = true;
    // The groups that an operator stopped for good.
    std::array<bool, kGroups> gone_{};
    // The history went into one of the known limits. The rest proves nothing.
    bool excused_ = false;
    // How often groups restart, and which ones.
    std::size_t rate_ = 100U;
    std::vector<std::size_t> victims_{0U, 1U, 2U};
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

// The members of one group, in every order of a few steps. A leader is confirmed if every
// vote for it came from a confirmed member. A member takes that from its leader, once it
// has the leader's log, and loses it with a restart. So a confirmed leader has every change
// of the ranges that was committed since the last confirmation.
class EveryMember {
  public:
    enum class Rule {
        kAll,
        // One vote of a confirmed member is enough, or only that of the leader itself.
        kOneVote,
        kOwnVote,
        // A member takes it without the entries of the leader.
        kNoLog,
        // It survives a restart.
        kRestart,
        // A member keeps it when it follows a leader without it.
        kKept,
    };
    static constexpr std::array<Rule, 5> kRules{Rule::kOneVote, Rule::kOwnVote, Rule::kNoLog, Rule::kRestart, Rule::kKept};
    static constexpr const char* kForgot = "a confirmed leader lacks a committed change of the ranges";

    explicit EveryMember(Rule rule) : rule_(rule) { Visit(Node{}); }

    // Returns the number of states.
    std::size_t Run() {
        while (!open_.empty()) {
            const auto node = open_.back();
            open_.pop_back();
            Expand(node);
        }
        return seen_.size();
    }

  private:
    static constexpr std::size_t kMembers = 3U;
    static constexpr std::size_t kLongest = 5U;
    static constexpr std::uint8_t kNobody = 3U;
    // An entry is its term, and whether it changes the ranges. Its place in the log tells
    // the changes of one term apart.
    struct Member {
        std::array<std::uint8_t, kLongest> log{1U, 0U, 0U, 0U, 0U};
        std::uint8_t size = 1U;
        bool confirmed = true;
        friend bool operator==(const Member&, const Member&) = default;
    };
    struct Node {
        std::array<Member, kMembers> members{};
        std::uint8_t leader = kNobody;
        std::uint8_t term = 0U;
        std::uint8_t rollbacks = 0U;
        bool asked = false;
        // The committed changes that a confirmed leader has to have, by place.
        std::array<std::uint8_t, kLongest> needed{};
        friend bool operator==(const Node&, const Node&) = default;
    };
    struct Hash {
        std::size_t operator()(const Node& node) const noexcept {
            std::uint64_t hash = 0U;
            const auto add = [&](std::uint64_t value) { hash = (hash ^ value) * UINT64_C(0x9e3779b97f4a7c15); hash ^= hash >> 29U; };
            for (const auto& member : node.members) {
                std::uint64_t bytes = member.size;
                for (const auto entry : member.log) bytes = bytes << 8U | entry;
                add(bytes << 1U | (member.confirmed ? 1U : 0U));
            }
            std::uint64_t rest = node.leader;
            for (const auto value : {node.term, node.rollbacks, static_cast<std::uint8_t>(node.asked ? 1U : 0U)}) rest = rest << 8U | value;
            add(rest);
            std::uint64_t needed = 0U;
            for (const auto entry : node.needed) needed = needed << 8U | entry;
            add(needed);
            return static_cast<std::size_t>(hash);
        }
    };
    static constexpr std::uint8_t kChange = 0x80U;
    static std::uint8_t TermOf(std::uint8_t entry) { return entry & 0x7fU; }
    static bool Same(const Member& one, const Member& other) { return one.size == other.size && one.log == other.log; }
    static std::size_t Common(const Member& one, const Member& other) {
        std::size_t same = 0U;
        while (same < std::min(one.size, other.size) && one.log[same] == other.log[same]) ++same;
        return same;
    }
    static void Append(Member& member, std::uint8_t entry) { member.log[member.size++] = entry; }
    static void Cut(Member& member, std::size_t size) {
        std::fill(member.log.begin() + static_cast<std::ptrdiff_t>(size), member.log.end(), std::uint8_t{0U});
        member.size = static_cast<std::uint8_t>(size);
    }

    void Visit(const Node& node) {
        if (node.leader != kNobody && node.members[node.leader].confirmed) {
            const auto& log = node.members[node.leader].log;
            for (std::size_t i = 0U; i < kLongest; ++i) Require(node.needed[i] == 0U || node.needed[i] == log[i], kForgot);
        }
        if (seen_.insert(node).second) open_.push_back(node);
    }

    void Expand(const Node& node) {
        for (std::size_t m = 0U; m < kMembers; ++m) {
            // The other votes come from one member or from both.
            for (std::size_t voters = 1U; voters < 4U; ++voters) Elect(node, m, (m + 1U) % kMembers, (m + 2U) % kMembers, voters);
            if (node.rollbacks == 2U) continue;
            for (std::size_t size = 1U; size < node.members[m].size; ++size) {
                auto next = node;
                Cut(next.members[m], size);
                if (rule_ != Rule::kRestart) next.members[m].confirmed = false;
                if (next.leader == m) next.leader = kNobody;
                ++next.rollbacks;
                Visit(next);
            }
        }
        if (node.leader != kNobody) Lead(node);
    }

    void Elect(const Node& node, std::size_t m, std::size_t first, std::size_t second, std::size_t voters) {
        if (node.term == 3U || node.members[m].size == kLongest) return;
        const auto newer = [&](std::size_t voter) {
            const auto& own = node.members[m];
            const auto& other = node.members[voter];
            return std::pair(TermOf(other.log[other.size - 1U]), other.size) > std::pair(TermOf(own.log[own.size - 1U]), own.size);
        };
        const bool one = (voters & 1U) != 0U;
        const bool two = (voters & 2U) != 0U;
        if ((one && newer(first)) || (two && newer(second))) return;
        const bool own = node.members[m].confirmed;
        const bool all = own && (!one || node.members[first].confirmed) && (!two || node.members[second].confirmed);
        const bool any = own || (one && node.members[first].confirmed) || (two && node.members[second].confirmed);
        auto next = node;
        next.leader = static_cast<std::uint8_t>(m);
        ++next.term;
        next.members[m].confirmed = rule_ == Rule::kOneVote ? any : rule_ == Rule::kOwnVote ? own : all;
        Append(next.members[m], static_cast<std::uint8_t>(next.term + 1U));
        Visit(next);
    }

    void Lead(const Node& node) {
        const auto& leader = node.members[node.leader];
        const auto entry = static_cast<std::uint8_t>(node.term + 1U);
        if (leader.confirmed && leader.size < kLongest - 1U) {
            auto next = node;
            Append(next.members[node.leader], static_cast<std::uint8_t>(entry | kChange));
            Visit(next);
        }
        for (std::size_t m = 0U; m < kMembers; ++m) {
            if (m == node.leader) continue;
            // One contact: at most one more entry, and the state of the leader.
            auto next = node;
            auto& member = next.members[m];
            if (const auto same = Common(member, leader); !Same(member, leader)) {
                Cut(member, same);
                Append(member, leader.log[same]);
            }
            const bool takes = leader.confirmed && (Same(member, leader) || rule_ == Rule::kNoLog);
            // Without the last change of the ranges it keeps what a confirmed leader told it.
            member.confirmed = takes || ((leader.confirmed || rule_ == Rule::kKept) && member.confirmed);
            Visit(next);
        }
        std::size_t committed = 0U;
        for (std::size_t size = 1U; size <= leader.size; ++size)
            if (std::ranges::count_if(node.members, [&](const Member& member) { return Common(member, leader) >= size; }) >= 2) committed = size;
        if (committed == 0U || TermOf(leader.log[committed - 1U]) != entry) return;
        auto next = node;
        if (leader.confirmed) {
            for (std::size_t i = 0U; i < committed; ++i)
                if ((leader.log[i] & kChange) != 0U) next.needed[i] = leader.log[i];
        } else if (!node.asked) {
            // The map group confirms what this leader has. The rest is forgotten.
            next.asked = true;
            next.members[node.leader].confirmed = true;
            next.needed = {};
            for (std::size_t i = 0U; i < leader.size; ++i)
                if ((leader.log[i] & kChange) != 0U) next.needed[i] = leader.log[i];
        } else {
            return;
        }
        Visit(next);
    }

    Rule rule_;
    std::unordered_set<Node, Hash> seen_{};
    std::vector<Node> open_{};
};

// Every order of a join. The map group writes which group joins and a number, sends its
// definitions with this number, asks what the group has, and writes that it is a member.
// Any step can be the last one of a leader, and a package can arrive at any later time.
class EveryJoin {
  public:
    enum class Rule {
        kAll,
        // The last entry does not compare the definitions, or compares those of the moment
        // when the map group asked.
        kNoDigest,
        kOldDigest,
        // A group takes a package with a number that it has already, or a lower one.
        kAnyNumber,
        // Any group can take a package and answer.
        kNoPin,
        // A member takes a package, so a removed group can join again with its ranges.
        kMemberTakes,
    };
    static constexpr std::array<std::pair<Rule, const char*>, 5> kRules{{
        {Rule::kNoDigest, "a member has older definitions"},
        {Rule::kOldDigest, "a member has older definitions"},
        {Rule::kAnyNumber, "a member has older definitions"},
        // It can also have older definitions.
        {Rule::kNoPin, nullptr},
        {Rule::kMemberTakes, "a removed group returns with its ranges"},
    }};

    explicit EveryJoin(Rule rule) : rule_(rule) { Visit(Node{}); }

    // Returns the number of states.
    std::size_t Run() {
        while (!open_.empty()) {
            const auto node = open_.back();
            open_.pop_back();
            Expand(node);
        }
        return seen_.size();
    }

  private:
    static constexpr std::uint8_t kNumbers = 3U;
    static constexpr std::uint8_t kDefinitions = 2U;
    enum Phase : std::uint8_t { kNone, kJoining, kMember, kRemoved };
    enum State : std::uint8_t { kEmpty, kTaken, kInside };
    struct Joiner {
        std::uint8_t state = kEmpty;
        std::uint8_t number = 0U;
        std::uint8_t definitions = 0U;
        // It can have ranges from before it was removed.
        bool removed = false;
    };
    struct Answer {
        Joiner group{};
        // The definitions of the map group then.
        std::uint8_t definitions = 0U;
    };
    struct Node {
        std::uint8_t phase = kNone;
        std::uint8_t number = 0U;
        std::uint8_t pinned = 0U;
        std::uint8_t definitions = 0U;
        // When the group became a member.
        std::uint8_t joined = 0U;
        std::array<Joiner, 2> groups{};
        // One bit for each package that was ever sent.
        std::uint32_t packages = 0U;
        // Only in the memory of the leader.
        std::optional<Answer> answer{};
    };
    static std::uint64_t Key(const Node& node) {
        std::uint64_t key = node.packages;
        const auto add = [&](std::uint64_t value, unsigned int bits) { key = key << bits | value; };
        const auto add_group = [&](const Joiner& group) {
            for (const auto value : {group.state, group.number, group.definitions}) add(value, 2U);
            add(group.removed ? 1U : 0U, 1U);
        };
        for (const auto value : {node.phase, node.number, node.pinned, node.definitions, node.joined}) add(value, 2U);
        for (const auto& group : node.groups) add_group(group);
        add(node.answer ? 1U : 0U, 1U);
        const auto answer = node.answer.value_or(Answer{});
        add_group(answer.group);
        add(answer.definitions, 2U);
        return key;
    }
    static std::uint32_t Bit(std::size_t group, std::size_t number, std::size_t definitions) {
        return std::uint32_t{1U} << ((group * (kNumbers + 1U) + number) * (kDefinitions + 1U) + definitions);
    }

    void Visit(const Node& node) {
        if (node.phase == kMember) {
            const auto& group = node.groups[node.pinned];
            Require(group.state != kEmpty, "a member has nothing");
            Require(!group.removed, "a removed group returns with its ranges");
            Require(group.definitions >= node.joined, "a member has older definitions");
        }
        if (seen_.insert(Key(node)).second) open_.push_back(node);
    }

    void Expand(const Node& node) {
        if (node.definitions < kDefinitions) {
            auto next = node;
            ++next.definitions;
            Visit(next);
        }
        if (node.phase == kNone || node.phase == kRemoved) {
            for (std::uint8_t g = 0U; node.number < kNumbers && g < 2U; ++g) {
                auto next = node;
                next.phase = kJoining;
                next.pinned = g;
                ++next.number;
                Visit(next);
            }
        } else {
            auto next = node;
            next.phase = kRemoved;
            next.answer.reset();
            auto& group = next.groups[node.pinned];
            group.removed = group.removed || group.state == kInside;
            Visit(next);
        }
        if (node.phase == kJoining) Join(node);
        if (node.phase == kMember) {
            // The group learns it, and only then takes definitions of its own.
            auto next = node;
            auto& group = next.groups[node.pinned];
            if (group.state == kTaken) group.state = kInside;
            else if (group.definitions < node.definitions) ++group.definitions;
            Visit(next);
        }
        for (std::uint8_t to = 0U; to < 2U; ++to)
            for (std::uint8_t number = 1U; number <= kNumbers; ++number)
                for (std::uint8_t definitions = 0U; definitions <= kDefinitions; ++definitions)
                    if ((node.packages & Bit(to, number, definitions)) != 0U) Take(node, to, number, definitions);
    }

    void Join(const Node& node) {
        auto sent = node;
        sent.packages |= Bit(node.pinned, node.number, node.definitions);
        Visit(sent);
        if (!node.answer) {
            for (std::size_t g = 0U; g < 2U; ++g) {
                if (g != node.pinned && rule_ != Rule::kNoPin) continue;
                auto next = node;
                next.answer = Answer{node.groups[g], node.definitions};
                Visit(next);
            }
            // The group is put back to before its package.
            if (node.groups[node.pinned].state == kTaken) {
                auto next = node;
                const bool removed = node.groups[node.pinned].removed;
                next.groups[node.pinned] = {};
                next.groups[node.pinned].removed = removed;
                Visit(next);
            }
            return;
        }
        auto lost = node;
        lost.answer.reset();
        Visit(lost);
        const auto& [group, asked] = *node.answer;
        const bool same = rule_ == Rule::kNoDigest || group.definitions == (rule_ == Rule::kOldDigest ? asked : node.definitions);
        auto next = lost;
        if (group.state == kTaken && group.number == node.number && same) {
            next.phase = kMember;
            next.joined = node.definitions;
        } else if (node.number < kNumbers) {
            ++next.number;
        }
        Visit(next);
    }

    void Take(const Node& node, std::uint8_t to, std::uint8_t number, std::uint8_t definitions) {
        for (std::uint8_t g = 0U; g < 2U; ++g) {
            const auto& group = node.groups[g];
            if (g != to && rule_ != Rule::kNoPin) continue;
            if (group.state == kInside && rule_ != Rule::kMemberTakes) continue;
            if (number <= group.number && rule_ != Rule::kAnyNumber) continue;
            auto next = node;
            next.groups[g] = {kTaken, number, definitions, group.removed};
            Visit(next);
        }
    }

    Rule rule_;
    std::unordered_set<std::uint64_t> seen_{};
    std::vector<Node> open_{};
};

void RandomHistory(Mutation mutation, std::uint64_t seed, bool reuse, bool restarts = false) {
    // Without rollbacks every write has to stay, and every change has to end.
    World world(mutation, seed, static_cast<std::size_t>(seed % kGroups), false, restarts, restarts && seed % 3U != 0U);
    try {
        world.Run(1200U, reuse);
        // A change with a used ID may have to stay open. No state on the way may be
        // wrong.
        if (reuse) world.End();
        else world.Finish();
    } catch (const std::exception&) {
        // Two of them are enough to read.
        static std::size_t explained = 0U;
        if (mutation == Mutation::kNone && explained++ < 2U) world.Explain();
        throw;
    }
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

// Every part runs, and the end lists what failed.
class Failures {
  public:
    template <class Function>
    bool Holds(const std::string& name, const Function& run) {
        const auto message = Violated(run);
        if (message) Add(name + ": " + *message);
        return !message;
    }
    // With a broken rule the check that is made for it has to fail.
    template <class Function>
    void Finds(const std::string& name, std::string_view expected, const Function& run) {
        const auto message = Violated(run);
        if (message != expected) Add("broken rule '" + name + "' leads to: " + message.value_or("nothing"));
    }
    void Add(std::string failure) {
        std::cerr << failure << std::endl;
        all_.push_back(std::move(failure));
    }
    [[nodiscard]] int Report() const {
        if (all_.empty()) return 0;
        std::cerr << "\n" << all_.size() << " failures:\n";
        for (const auto& failure : all_) std::cerr << "  " << failure << "\n";
        return 1;
    }

  private:
    std::vector<std::string> all_{};
};
}  // namespace

// Usage: chunkdb_range_change_model_test [HISTORIES [FIRST_SEED]]
// With 1000 histories or more, the other cases are complete too.
int main(int argc, char** argv) {
    const std::uint64_t histories = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 40U;
    const std::uint64_t first_seed = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 1U;
    const bool complete = histories >= 1000U;
    Failures failures;
    const auto world = [](Mutation mutation) { return World(mutation, 1U, 1U, true, true, true); };

    // Each kind ends after a few failures, because more of them tell nothing new.
    const auto random = [&](const std::string& name, std::uint64_t step, bool reuse, bool restarts) {
        std::size_t failed = 0U;
        for (std::uint64_t seed = first_seed; seed < first_seed + histories && failed < 5U; ++seed)
            if (seed % step == 0U && !failures.Holds(name + "seed " + std::to_string(seed), [&] { RandomHistory(Mutation::kNone, seed, reuse, restarts); }))
                ++failed;
    };
    random("", 1U, false, false);
    random("restarts, ", 1U, false, true);
    random("used change IDs, ", 2U, true, false);

    std::size_t states = 0U;
    (void)failures.Holds("the members of a group", [&] { states += EveryMember(EveryMember::Rule::kAll).Run(); });
    for (const auto rule : EveryMember::kRules)
        failures.Finds("members " + std::to_string(static_cast<int>(rule)), EveryMember::kForgot, [&] { (void)EveryMember(rule).Run(); });
    (void)failures.Holds("every order of a join", [&] { states += EveryJoin(EveryJoin::Rule::kAll).Run(); });
    for (const auto& [rule, found] : EveryJoin::kRules) {
        const auto name = "join " + std::to_string(static_cast<int>(rule));
        const auto run = [&, broken = rule] { (void)EveryJoin(broken).Run(); };
        if (found != nullptr) failures.Finds(name, found, run);
        else if (const auto message = Violated(run); !message || message->starts_with("no check")) failures.Add("broken rule '" + name + "' leads to: nothing");
    }

    for (std::size_t i = 0U; i < kPutBackCases.size(); ++i) {
        const auto& one = kPutBackCases[i];
        (void)failures.Holds(one.name, [&] { world(Mutation::kNone).PutBackInMove(i); });
        failures.Finds(one.name, one.found, [&] { world(one.broken).PutBackInMove(i); });
    }
    (void)failures.Holds("an old plan", [&] { world(Mutation::kNone).OldPlan(); });
    failures.Finds("old answers", kTwoServe, [&] { world(Mutation::kOldAnswers).OldPlan(); });
    (void)failures.Holds("an early answer", [&] { world(Mutation::kNone).EarlyAnswer(); });
    failures.Finds("early answer", kTwoServe, [&] { world(Mutation::kEarlyAnswer).EarlyAnswer(); });
    (void)failures.Holds("a removed target", [&] { world(Mutation::kNone).RemovedTarget(); });
    for (const bool witness : {false, true})
        (void)failures.Holds("a forgotten join", [&] { world(Mutation::kNone).ForgottenJoin(witness); });
    failures.Finds("no caller", kTwoServe, [&] { world(Mutation::kNoCaller).ForgottenJoin(false); });

    (void)failures.Holds("every order of a move", [&] { states += EveryOrder(false, 2, 2U, false).Run(); });
    (void)failures.Holds("every order of a split", [&] { states += EveryOrder(true, 1, complete ? 2U : 1U, false).Run(); });
    failures.Finds("any freeze in every order of a move", kLost, [] { (void)EveryOrder(false, 2, 2U, true).Run(); });

    // The kinds of interruptions begin at different steps, so that each step has
    // one of them.
    const std::size_t stride = complete ? 1U : 7U;
    std::size_t interrupted = 0U;
    for (const bool split : {true, false})
        for (std::size_t kind = 0U; kind < World::kInterruptions; ++kind)
            for (std::size_t at = kind % stride;; at += stride) {
                bool reached = false;
                const auto name = std::string(split ? "split" : "move") + ", interruption " + std::to_string(kind) + " before step " + std::to_string(at);
                if (!failures.Holds(name, [&] { reached = InterruptedChange(kind, at, split); }) || !reached) break;
                ++interrupted;
            }

    // The model is worth something only if it notices a broken rule.
    for (const auto& broken : kBroken) {
        const auto last = broken.first_seed + 2000U;
        auto seed = broken.first_seed;
        std::map<std::string, std::size_t> others;
        const auto finds = [&] {
            const auto message = Violated([&] { RandomHistory(broken.mutation, seed, broken.reuse, broken.restarts); });
            if (message && std::ranges::find(broken.found, *message) != broken.found.end()) return true;
            if (message) ++others[*message];
            return false;
        };
        while (seed < last && !finds()) ++seed;
        if (seed != last) {
            std::cout << "broken rule '" << broken.name << "': found with seed " << seed << "\n";
            continue;
        }
        std::string text = std::string("no history finds the broken rule '") + broken.name + "'";
        for (const auto& [message, count] : others) text += "; " + std::to_string(count) + " times: " + message;
        failures.Add(std::move(text));
    }
    if (failures.Report() != 0) return 1;
    std::cout << "range change model passed: " << histories << " random histories, " << states << " states, " << interrupted
              << " interrupted changes\n";
    return 0;
}
