#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkdb/crc32.hpp"
#include "range_change.hpp"
#include "range_records.hpp"

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;

template <class Error>
void Refused(std::string_view reason, const std::function<void()>& operation) {
    try {
        operation();
    } catch (const Error& error) {
        if (std::string_view(error.what()).find(reason) != std::string_view::npos) return;
        std::cerr << "expected '" << reason << "', got '" << error.what() << "'\n";
        std::abort();
    }
    std::cerr << "accepted, but expected '" << reason << "'\n";
    std::abort();
}

StoreId Id(std::uint8_t number) {
    StoreId id{};
    id.front() = number;
    return id;
}

void Put(Bytes& out, std::uint64_t value, std::size_t width) {
    for (std::size_t i = 0U; i < width; ++i) out.push_back(static_cast<std::uint8_t>(value >> (8U * i)));
}
void Put(Bytes& out, std::string_view text) { out.insert(out.end(), text.begin(), text.end()); }
void Put(Bytes& out, const StoreId& id) { out.insert(out.end(), id.begin(), id.end()); }
void PutName(Bytes& out, std::string_view text) {
    out.push_back(static_cast<std::uint8_t>(text.size()));
    Put(out, text);
}
void Seal(Bytes& out) { Put(out, Crc32(out), 4U); }
void Reseal(Bytes& bytes) {
    bytes.resize(bytes.size() - 4U);
    Seal(bytes);
}

GroupRecord Group(std::string name) {
    GroupRecord group;
    group.endpoints.push_back("chunks://" + name + "-0.example:4242");
    group.name = std::move(name);
    return group;
}

// A table with one column, and one slot of two partitions.
TableRecord Table(const std::string& map, std::uint8_t id, std::uint8_t dims = 2U) {
    StoreManifest manifest;
    manifest.geometry.dims = dims;
    manifest.schema = SingleBitsColumnSchema(manifest.geometry.block_bits);
    FeedSlotRecords slots;
    slots.dims = dims;
    FeedSlotRecord slot;
    slot.name = "s";
    slot.owner = "alice";
    slot.partitions.assign(2U, FeedSlotPartition{0U, false});
    slots.slots.push_back(slot);
    TableRecord table;
    table.map = map;
    table.id = Id(id);
    table.version = 7U;
    table.previous = Id(6U);
    table.change.front() = 3U;
    table.created.front() = 4U;
    table.definition = SharedDefinition(table.id, manifest, slots);
    return table;
}

// A map group with one range over everything.
RangeRecords MapGroup() {
    RangeRecords records;
    ClusterRecord cluster;
    cluster.id = Id(0xc1U);
    cluster.map_group = Id(1U);
    cluster.group = Id(1U);
    cluster.version = 1U;
    cluster.last_range = 1U;
    records.cluster = cluster;
    records.groups.emplace(Id(1U), Group("a"));
    records.groups.emplace(Id(2U), Group("b"));
    records.maps.emplace("terrain", MapRecord{RangeMap(2U, 1U, Id(1U)), {}});
    records.tables.emplace("world", Table("terrain", 0xaaU));
    LocalRange range;
    range.map = "terrain";
    records.ranges.emplace(1U, range);
    return records;
}

RangeEnd End(std::uint64_t revision) {
    RangeEnd end;
    end.table = "world";
    end.epoch = Id(0xe1U);
    end.revision = revision;
    return end;
}

// The same group in the middle of a split at x = -5.
RangeRecords Splitting() {
    auto records = PlanSplit(MapGroup(), 1U, 0U, -5, Id(2U));
    const auto plan = records.changes.at(1U);
    records = *AcceptPlan(records, 1U, plan);
    records = *BeginImport(records, 2U, 1U, plan, AnswerAbout(records, 1U, 1U));
    const std::vector<RangeEnd> ends{End(77U)};
    records = *FreezeRange(records, 1U, 1U, ends);
    return *CompleteImport(records, 2U, AnswerAbout(records, 1U, 1U), ends);
}

// The bytes are the format, so this test builds them without the encoder.
void Record(Bytes& out, std::uint64_t type, const Bytes& key, const Bytes& body) {
    Put(out, type, 2U);
    Put(out, 1U, 2U);
    Put(out, key.size(), 2U);
    Put(out, body.size(), 4U);
    out.insert(out.end(), key.begin(), key.end());
    out.insert(out.end(), body.begin(), body.end());
}

Bytes NumberKey(std::uint8_t number) { return {0U, 0U, 0U, 0U, 0U, 0U, 0U, number}; }
Bytes TextKey(std::string_view text) { return {text.begin(), text.end()}; }
Bytes IdKey(const StoreId& id) { return {id.begin(), id.end()}; }

constexpr std::uint64_t kLowest = std::uint64_t{1} << 63U;
constexpr std::uint64_t kHighest = kLowest - 1U;
constexpr std::uint64_t kMinusFive = std::numeric_limits<std::uint64_t>::max() - 4U;

void PutBox(Bytes& out, std::uint64_t first_x, std::uint64_t last_x) {
    Put(out, first_x, 8U);
    Put(out, kLowest, 8U);
    Put(out, last_x, 8U);
    Put(out, kHighest, 8U);
}

// `complete` as the file has them, or as their digest covers them.
Bytes SplittingBytes(bool complete = true) {
    const auto parts = [](Bytes& out) {
        out.push_back(2U);
        Put(out, 2U, 8U);
        Put(out, Id(1U));
        PutBox(out, kLowest, kMinusFive - 1U);
        Put(out, 3U, 8U);
        Put(out, Id(2U));
        PutBox(out, kMinusFive, kHighest);
    };
    const auto ends = [](Bytes& out) {
        out.push_back(1U);
        PutName(out, "world");
        Put(out, Id(0xe1U));
        Put(out, 77U, 8U);
    };
    Bytes out;
    Put(out, "CKRM");
    Put(out, 1U, 2U);
    Put(out, 0U, 2U);
    Put(out, Id(0xd1U));
    Put(out, 3U, 8U);
    Put(out, 41U, 8U);
    Bytes cluster;
    Put(cluster, Id(0xc1U));
    Put(cluster, Id(1U));
    Put(cluster, Id(1U));
    Put(cluster, 1U, 8U);
    Put(cluster, 3U, 8U);
    Put(cluster, 1U, 8U);
    Put(cluster, 0U, 8U);
    cluster.push_back(0U);
    Record(out, 1U, {}, cluster);
    for (std::uint8_t i = 1U; i <= 2U; ++i) {
        Bytes group;
        const std::string name = i == 1U ? "a" : "b";
        PutName(group, name);
        group.push_back(1U);
        PutName(group, "chunks://" + name + "-0.example:4242");
        Put(group, 0U, 8U);
        Put(group, 0U, 8U);
        group.push_back(0U);
        Record(out, 2U, IdKey(Id(i)), group);
    }
    Bytes map;
    map.push_back(2U);
    Put(map, 1U, 2U);
    map.push_back(3U);
    Put(map, 1U, 8U);
    Put(map, Id(1U));
    Record(out, 3U, TextKey("terrain"), map);
    Bytes table;
    PutName(table, "terrain");
    Put(table, Id(0xaaU));
    Put(table, 7U, 8U);
    Put(table, Id(6U));
    for (const std::uint8_t first : {std::uint8_t{3U}, std::uint8_t{4U}}) {
        table.push_back(first);
        table.resize(table.size() + 31U);
    }
    const auto definition = Table("terrain", 0xaaU).definition;
    Bytes images;
    for (const auto* const image : {&definition.manifest_bytes(), &definition.slot_bytes()}) {
        Put(images, image->size(), 4U);
        images.insert(images.end(), image->begin(), image->end());
    }
    assert(crypto::Sha256Of(images) == definition.digest());
    if (complete) table.insert(table.end(), images.begin(), images.end());
    else table.insert(table.end(), definition.digest().begin(), definition.digest().end());
    Record(out, 4U, TextKey("world"), table);
    Bytes plan;
    PutName(plan, "terrain");
    plan.push_back(2U);
    Put(plan, 1U, 8U);
    Put(plan, Id(1U));
    PutBox(plan, kLowest, kHighest);
    parts(plan);
    Record(out, 5U, NumberKey(1U), plan);
    Bytes frozen;
    PutName(frozen, "terrain");
    frozen.push_back(2U);
    PutBox(frozen, kLowest, kHighest);
    frozen.push_back(3U);
    frozen.push_back(0U);
    Put(frozen, 1U, 8U);
    Put(frozen, 1U, 8U);
    Put(frozen, 0U, 8U);
    Put(frozen, StoreId{});
    frozen.push_back(0U);
    ends(frozen);
    parts(frozen);
    Record(out, 6U, NumberKey(1U), frozen);
    Bytes copy;
    PutName(copy, "terrain");
    copy.push_back(2U);
    PutBox(copy, kLowest, kMinusFive - 1U);
    copy.push_back(1U);
    copy.push_back(0U);
    Put(copy, 1U, 8U);
    Put(copy, 1U, 8U);
    Put(copy, 1U, 8U);
    Put(copy, Id(1U));
    ends(copy);
    copy.push_back(0U);
    copy.push_back(0U);
    Record(out, 6U, NumberKey(2U), copy);
    Seal(out);
    return out;
}

RangeFile File(RangeRecords records) {
    RangeFile file;
    file.directory = Id(0xd1U);
    file.applied = {3U, 41U};
    file.records = std::move(records);
    return file;
}

void FileBytes() {
    const auto file = File(Splitting());
    const auto bytes = SplittingBytes();
    const auto encoded = EncodeRangeFile(file);
    assert(encoded == bytes);
    const auto decoded = DecodeRangeFile(bytes);
    assert(decoded == file);
    const auto covered = SplittingBytes(/*complete=*/false);
    assert(RangeRecordsDigest(file.records) == crypto::Sha256Of(std::span(covered).subspan(40U, covered.size() - 44U)));
    for (std::size_t size = 0U; size < bytes.size(); ++size)
        Refused<std::runtime_error>("", [&] { (void)DecodeRangeFile(std::span(bytes).first(size)); });
    for (std::size_t at = 0U; at < bytes.size(); ++at) {
        auto changed = bytes;
        changed[at] ^= 1U;
        Refused<std::runtime_error>("", [&] { (void)DecodeRangeFile(changed); });
    }
    const auto resealed = [&](std::size_t at, std::uint8_t value) {
        auto changed = bytes;
        changed[at] = value;
        Reseal(changed);
        return changed;
    };
    Refused<std::runtime_error>("invalid header", [&] { (void)DecodeRangeFile(resealed(0U, 'X')); });
    Refused<std::runtime_error>("invalid header", [&] { (void)DecodeRangeFile(resealed(4U, 2U)); });
    Refused<std::runtime_error>("invalid header", [&] { (void)DecodeRangeFile(resealed(6U, 1U)); });
    Refused<std::runtime_error>("zero directory", [&] { (void)DecodeRangeFile(resealed(8U, 0U)); });
    // The first record starts after the header of 40 bytes.
    Refused<std::runtime_error>("marked as optional", [&] { (void)DecodeRangeFile(resealed(42U, 0U)); });
    Refused<std::runtime_error>("body", [&] { (void)DecodeRangeFile(resealed(42U, 3U)); });
    Refused<std::runtime_error>("unknown record flag", [&] { (void)DecodeRangeFile(resealed(42U, 5U)); });

    // A directory without a cluster.
    const auto empty = File({});
    assert(DecodeRangeFile(EncodeRangeFile(empty)) == empty);
}

// Every field that the case above leaves at its default.
void AllFields() {
    RangeRecords records;
    ClusterRecord cluster;
    cluster.id = Id(0xc1U);
    cluster.map_group = Id(1U);
    cluster.group = Id(2U);
    cluster.extensions.push_back({7U, {1U, 2U, 3U}});
    records.cluster = cluster;
    auto group = Group("b");
    group.endpoints.push_back("chunks://[::1]:4243");
    group.extensions.push_back({1U, {}});
    group.extensions.push_back({2U, {9U}});
    records.groups.emplace(Id(2U), group);
    auto table = Table("caves", 0xabU, 3U);
    table.extensions.push_back({5U, {5U}});
    records.tables.emplace("ores", table);
    LocalRange range;
    range.map = "caves";
    range.dims = 3U;
    range.box = {{-9, -8, -7}, {std::numeric_limits<std::int64_t>::max(), 8, 7}};
    range.state = RangeState::kRetired;
    range.change = std::numeric_limits<std::uint64_t>::max();
    range.freeze = 300U;
    range.parent = 256U;
    range.parent_group = Id(1U);
    range.begins.push_back(End(5U));
    range.ends.push_back(End(70000U));
    RangePart moved;
    moved.range = 999U;
    moved.group = Id(3U);
    moved.box = range.box;
    range.successors.push_back(moved);
    range.published = true;
    range.extensions.push_back({65535U, Bytes(70000U, 4U)});
    records.ranges.emplace(255U, range);
    // Numbers and keys keep their order in the file.
    records.ranges.emplace(256U, range).first->second.parent = 2U;
    records.ranges.at(256U).dropped = true;
    records.ranges.at(256U).ends.clear();
    records.dropped_tables = {Id(9U), Id(8U)};
    records.unknown_tables = {Id(7U)};
    records.unknown.emplace(std::pair(std::uint16_t{0U}, Bytes{}), Bytes{1U});
    records.unknown.emplace(std::pair(std::uint16_t{40U}, Bytes{3U, 2U}), Bytes{});
    const auto file = File(records);
    assert(DecodeRangeFile(EncodeRangeFile(file)) == file);

    // Three axes in a map and in a plan.
    auto solid = MapGroup();
    solid.maps.emplace("caves", MapRecord{RangeMap(3U, 2U, Id(2U)), {{4U, {1U}}}});
    solid.cluster->last_range = 2U;
    solid = PlanSplit(solid, 2U, 2U, 0, Id(1U));
    solid.changes.at(1U).extensions.push_back({3U, {1U, 1U}});
    assert(DecodeRangeFile(EncodeRangeFile(File(solid))) == File(solid));
    // The digest covers the records and not the header, which differs between
    // members.
    auto other = File(solid);
    other.directory = Id(0xd2U);
    other.applied.index = 9U;
    assert(RangeRecordsDigest(other.records) == RangeRecordsDigest(solid));
    assert(RangeRecordsDigest(solid) != RangeRecordsDigest(records));
}

void RecordRules() {
    const auto refused = [](std::string_view reason, const std::function<void(RangeRecords&)>& change) {
        auto records = Splitting();
        change(records);
        Refused<std::invalid_argument>(reason, [&] { CheckRangeRecords(records); });
    };
    CheckRangeRecords(Splitting());
    refused("records without a cluster", [](auto& records) { records.cluster.reset(); });
    refused("zero cluster", [](auto& records) { records.cluster->id = {}; });
    refused("map version", [](auto& records) { records.cluster->version = 0U; });
    refused("only the map group has maps", [](auto& records) { records.cluster->map_group = Id(2U); });
    refused("too long", [](auto& records) { records.cluster->stopped.assign(kMaxStoppedBytes + 1U, 'x'); });
    refused("state of a group", [](auto& records) { records.groups.at(Id(2U)).closed = 2U; });
    refused("state of a group", [](auto& records) { records.groups.at(Id(1U)).removed = true; });
    refused("group name", [](auto& records) { records.groups.at(Id(2U)).name = "a"; });
    refused("group name", [](auto& records) { records.groups.at(Id(2U)).name = "B"; });
    refused("1 to 64 endpoints", [](auto& records) { records.groups.at(Id(2U)).endpoints.clear(); });
    refused("omit credentials", [](auto& records) { records.groups.at(Id(2U)).endpoints[0] = "chunks://u:p@b:1"; });
    refused("chunks:// server", [](auto& records) { records.groups.at(Id(2U)).endpoints[0] = "chunk://b:1"; });
    refused("invalid endpoint", [](auto& records) { records.groups.at(Id(2U)).endpoints[0] = "chunks://b :1"; });
    refused("not given out", [](auto& records) { records.cluster->last_range = 2U; });
    refused("not given out", [](auto& records) { records.cluster->last_change = 0U; });
    refused("in two maps", [](auto& records) { records.maps.emplace("caves", MapRecord{RangeMap(2U, 1U, Id(1U)), {}}); });
    refused("exists already", [](auto& records) {
        records.maps.emplace("caves", MapRecord{RangeMap(2U, 3U, Id(1U)), {}});
    });
    refused("unknown group", [](auto& records) { records.groups.erase(Id(2U)); });
    refused("match its map", [](auto& records) { records.changes.at(1U).source.group = Id(2U); });
    refused("match its map", [](auto& records) { records.changes.at(1U).map = "caves"; });
    refused("two open changes", [](auto& records) {
        records.cluster->last_change = 2U;
        records.changes.emplace(2U, records.changes.at(1U));
    });
    refused("do not fill the box", [](auto& records) { records.changes.at(1U).targets.pop_back(); });
    refused("invalid new range", [](auto& records) { records.changes.at(1U).targets[0].range = 1U; });
    refused("two boxes", [](auto& records) { records.changes.at(1U).targets[0].range = 3U; });
    refused("unknown map", [](auto& records) { records.tables.at("world").map = "caves"; });
    refused("table ID", [](auto& records) { records.tables.at("world").id = {}; });
    refused("table ID", [](auto& records) { records.tables.emplace("zoo", records.tables.at("world")); });
    refused("follows no other", [](auto& records) { records.tables.at("world").version = 1U; });
    refused("follows no other", [](auto& records) { records.tables.at("world").previous = {}; });
    refused("dropped table", [](auto& records) { records.dropped_tables.push_back(records.tables.at("world").id); });
    refused("dropped table", [](auto& records) { records.dropped_tables = {Id(5U), Id(5U)}; });
    refused("dropped table", [](auto& records) { records.dropped_tables.push_back({}); });
    refused("dropped table", [](auto& records) { records.unknown_tables = records.dropped_tables = {Id(5U)}; });
    refused("the definition 0", [](auto& records) { records.tables.at("world").version = 0U; });
    refused("without its definition", [](auto& records) { records.tables.at("world").definition = {}; });
    refused("without its definition", [](auto& records) { records.tables.at("world").id = Id(9U); });
    refused("sharded table", [](auto& records) {
        const auto table = records.tables.at("world");
        records.tables.emplace(std::string(48U, 'a'), table);
    });
    refused("out of order", [](auto& records) {
        records.cluster->extensions.push_back({2U, {}});
        records.cluster->extensions.push_back({2U, {}});
    });
    refused("marked as unknown", [](auto& records) {
        records.unknown.emplace(std::pair(std::uint16_t{6U}, TextKey("eu")), Bytes{});
    });

    refused("more than 512 open changes", [](auto& records) {
        const auto plan = records.changes.at(1U);
        records.cluster->last_change = 513U;
        for (std::uint64_t id = 2U; id <= 513U; ++id) records.changes.emplace(id, plan);
    });
    refused("more than 65536 unknown records", [](auto& records) {
        for (std::uint32_t i = 0U; i <= kMaxUnknownRangeRecords; ++i)
            records.unknown.emplace(std::pair(std::uint16_t{40U}, Bytes{static_cast<std::uint8_t>(i >> 16U),
                static_cast<std::uint8_t>(i >> 8U), static_cast<std::uint8_t>(i)}), Bytes{});
    });
    refused("more than 16384 ranges", [](auto& records) {
        const auto copy = records.ranges.at(2U);
        for (std::uint64_t id = 3U; id <= kMaxLocalRanges + 1U; ++id) records.ranges.emplace(id, copy);
    });

    refused("empty box", [](auto& records) { std::swap(records.ranges.at(2U).box.first, records.ranges.at(2U).box.last); });
    refused("limits z", [](auto& records) { records.ranges.at(2U).box.last.z = 0; });
    refused("invalid parent", [](auto& records) { records.ranges.at(2U).parent = 0U; });
    refused("invalid parent", [](auto& records) { records.ranges.at(2U).parent = 2U; });
    refused("begins at another", [](auto& records) { records.ranges.at(1U).begins.push_back(End(1U)); });
    refused("without a change", [](auto& records) { records.ranges.at(1U).change = 0U; });
    refused("invalid imported range", [](auto& records) { records.ranges.at(2U).freeze = 0U; });
    refused("invalid imported range", [](auto& records) { records.ranges.at(2U).published = true; });
    refused("has an end", [](auto& records) { records.ranges.at(1U).state = RangeState::kServing; });
    refused("invalid frozen range", [](auto& records) { records.ranges.at(1U).successors.clear(); });
    refused("invalid dropped range", [](auto& records) {
        records.ranges.at(1U).state = RangeState::kRetired;
        records.ranges.at(1U).dropped = true;
    });
    refused("unknown state", [](auto& records) { records.ranges.at(1U).state = static_cast<RangeState>(9U); });
    refused("out of order", [](auto& records) { records.ranges.at(1U).ends.push_back(End(78U)); });
    // The copy may lie in the box of its source, but it cannot serve beside it.
    refused("two ranges own a chunk", [](auto& records) { records.ranges.at(2U).state = RangeState::kServing; });
    // Another map divides the space again.
    auto other_map = Splitting();
    other_map.ranges.at(2U).state = RangeState::kServing;
    other_map.ranges.at(2U).map = "caves";
    CheckRangeRecords(other_map);

    // 512 changes in the largest map, each of its own range.
    std::vector<RangeMapNode> nodes;
    for (std::uint64_t i = 1U; i < kMaxMapRanges; ++i) {
        nodes.push_back({0U, static_cast<std::int64_t>(i), 0U, {}});
        nodes.push_back({RangeMapNode::kLeaf, 0, i, Id(1U)});
    }
    nodes.push_back({RangeMapNode::kLeaf, 0, kMaxMapRanges, Id(1U)});
    auto busy = MapGroup();
    busy.maps.at("terrain").map = RangeMap(2U, nodes);
    busy.cluster->last_range = 2U * kMaxMapRanges;
    busy.cluster->last_change = kMaxRangeChanges;
    const auto leaves = busy.maps.at("terrain").map.Parts();
    for (std::uint64_t i = 0U; i < kMaxRangeChanges; ++i) {
        RangePlan plan;
        plan.map = "terrain";
        plan.source = leaves[8U * i];
        plan.targets.push_back({kMaxMapRanges + 1U + i, Id(2U), plan.source.box});
        busy.changes.emplace(i + 1U, plan);
    }
    CheckRangeRecords(busy);
}

void Entries() {
    const auto before = MapGroup();
    const auto after = Splitting();
    const auto entry = MakeRangeEntry(before, after);
    // The cluster, the change and both ranges. The rest is as it was.
    assert(entry.records.size() == 4U);
    const auto payload = EncodeRangeEntry(entry);
    const DirectoryLogEntry stored{{3U, 41U}, payload};
    assert(IsRangeEntry(stored) && !IsRangeImportEntry(stored));
    const auto decoded = DecodeRangeEntry(payload);
    assert(decoded == entry);
    const auto applied = ApplyRangeEntry(before, decoded);
    assert(applied == after);
    // After a stop between the file and the applied position.
    const auto repeated = ApplyRangeEntry(applied, decoded);
    assert(repeated == after);
    // And back, which removes the change and one range.
    const auto back = DecodeRangeEntry(EncodeRangeEntry(MakeRangeEntry(after, before)));
    assert(ApplyRangeEntry(after, back) == before);
    const auto first = MakeRangeEntry({}, before);
    assert(first.records.size() == 6U && ApplyRangeEntry({}, first) == before);

    auto other = before;
    other.cluster->version = 2U;
    Refused<std::runtime_error>("other records than these", [&] { (void)ApplyRangeEntry(other, entry); });
    auto wrong = entry;
    wrong.after.front() ^= 1U;
    Refused<std::runtime_error>("leads to other records", [&] { (void)ApplyRangeEntry(before, wrong); });
    wrong = entry;
    wrong.records.back().key = NumberKey(7U);
    wrong.records.back().body.reset();
    Refused<std::runtime_error>("does not exist", [&] { (void)ApplyRangeEntry(before, wrong); });
    Refused<std::invalid_argument>("changes nothing", [&] { (void)MakeRangeEntry(before, before); });

    // A removal has only its key, and a member checks it before it stores the entry.
    const auto removal = [&](std::uint16_t type, Bytes key, bool required) {
        auto removing = entry;
        removing.records.clear();
        removing.records.push_back({type, required, std::move(key), std::nullopt});
        return EncodeRangeEntry(removing);
    };
    const auto refused_removal = [&](std::string_view reason, std::uint16_t type, const Bytes& key, bool required = true) {
        const auto bytes = removal(type, key, required);
        Refused<std::runtime_error>(reason, [&] { (void)DecodeRangeEntry(bytes); });
    };
    (void)DecodeRangeEntry(removal(6U, NumberKey(7U), true));
    refused_removal("marked as optional", 6U, NumberKey(7U), false);
    refused_removal("invalid key", 1U, {1U});
    refused_removal("invalid key", 2U, {1U, 2U});
    refused_removal("invalid map name", 3U, TextKey("No"));
    refused_removal("sharded table", 4U, TextKey("a.b"));
    refused_removal("invalid key", 5U, {7U});
    refused_removal("invalid key", 6U, NumberKey(0U));

    for (std::size_t size = 0U; size < payload.size(); ++size)
        Refused<std::runtime_error>("", [&] { (void)DecodeRangeEntry(std::span(payload).first(size)); });
    wrong = entry;
    std::swap(wrong.records.front(), wrong.records.back());
    Refused<std::invalid_argument>("out of order", [&] { (void)EncodeRangeEntry(wrong); });
}

// A definition is what every part has in common, in one form.
void Definitions() {
    const auto table = Table("terrain", 0xaaU);
    auto part = table.definition.manifest();
    part.store_id = Id(4U);
    part.features.incompat |= kFeatureFeedSlots;
    assert(table.definition.Fits(part));
    assert(SharedDefinition(table.id, part, table.definition.slots()) == table.definition);
    auto other = part;
    auto options = DecodeTableOptions(other.options);
    options.checkpoint_update_interval = 77U;
    ReplaceTableOptions(&other, options);
    assert(!table.definition.Fits(other));
    assert(SharedDefinition(table.id, other, table.definition.slots()) != table.definition);
    assert(SharedDefinition(table.id, part, {}) != table.definition);
    // The bit of the indexes follows the definitions.
    other = part;
    other.features.incompat |= kFeatureSecondaryIndexes;
    assert(table.definition.Fits(other));

    const auto& manifest = table.definition.manifest_bytes();
    const auto& slots = table.definition.slot_bytes();
    assert(SharedDefinition::Decode(table.id, manifest, slots) == table.definition);
    Refused<std::runtime_error>("canonical", [&] { (void)SharedDefinition::Decode(Id(3U), manifest, {}); });
    auto moved = table.definition.slots();
    moved.durable_watermark = 5U;
    const auto positions = SerializeFeedSlotRecords(moved);
    Refused<std::runtime_error>("canonical", [&] { (void)SharedDefinition::Decode(table.id, manifest, positions); });

    // A part adds its own fields to the largest definition.
    const auto large = [&](std::size_t bytes) {
        const auto& narrow = table.definition.manifest();
        auto wide = narrow;
        wide.schema = AddColumn(wide.schema, Column{.id = wide.schema.next_column_id, .name = "wide",
            .type = {.kind = ColumnKind::kBytes, .size = kMaxVariableValueBytes}, .has_default = true,
            .default_value = Bytes(bytes, std::uint8_t{1U})});
        AlignManifestSchemaDomains(&wide, narrow.schema, narrow.chunk_schema.value());
        return SharedDefinition(table.id, wide, {});
    };
    const auto room = kStoreManifestMaxSize - SharedDefinition::kPartManifestBytes;
    // The columns have the default, and so does the step in their history that added it.
    const auto least = large(1U).manifest_bytes().size();
    const auto each = large(2U).manifest_bytes().size() - least;
    const auto most = 1U + (room - least) / each;
    auto full = large(most).manifest();
    assert(large(most).manifest_bytes().size() <= room && large(most).manifest_bytes().size() + each > room);
    Refused<std::invalid_argument>("take at most", [&] { (void)large(most + 1U); });
    full.store_id = Id(4U);
    full.features.incompat |= TableScopedFeatures(kKnownFeatures).incompat | kFeatureRangeParts;
    full.features.incompat &= ~(kFeatureCommitGroups | kFeatureSharedDurabilityLog);
    full.name_floor = std::numeric_limits<std::uint64_t>::max();
    // Three axes make the longest box.
    full.geometry.dims = 3U;
    TablePart place;
    place.map.assign(64U, 'm');
    place.dims = 3U;
    place.range = 1U;
    place.parent_epoch = Id(3U);
    full.part = place;
    // The scope of the commit owner takes 44 bytes more.
    assert(SerializeStoreManifest(full).size() + 44U <= kStoreManifestMaxSize);

    // The oldest of the dropped tables makes room.
    auto dropping = MapGroup();
    for (std::size_t i = 0U; i <= kMaxDroppedTables; ++i) {
        StoreId id{};
        id[0] = 1U;
        id[1] = static_cast<std::uint8_t>(i >> 8U);
        id[2] = static_cast<std::uint8_t>(i);
        id[3] = 1U;
        NoteDroppedTable(dropping, id);
        NoteDroppedTable(dropping, id);
    }
    // IDs that were never here have a list of their own.
    const auto unknown = [](std::size_t number) {
        auto id = Id(2U);
        id[1] = static_cast<std::uint8_t>(number);
        id[2] = 1U;
        return id;
    };
    for (std::size_t i = 0U; i <= kMaxUnknownTables; ++i) {
        NoteUnknownTable(dropping, unknown(i));
        NoteUnknownTable(dropping, dropping.dropped_tables.back());
    }
    assert(dropping.unknown_tables.size() == kMaxUnknownTables && dropping.unknown_tables.front() == unknown(1U));
    assert(WasDropped(dropping, unknown(1U)) && !WasDropped(dropping, unknown(0U)));
    CheckRangeRecords(dropping);
    assert(dropping.dropped_tables.size() == kMaxDroppedTables && dropping.dropped_tables.front()[2] == 1U);
    const auto without = MapGroup();
    const auto drops = DecodeRangeEntry(EncodeRangeEntry(MakeRangeEntry(without, dropping)));
    assert(drops.records.size() == 2U && ApplyRangeEntry(without, drops) == dropping);
    assert(ApplyRangeEntry(dropping, MakeRangeEntry(dropping, without)) == without);

    // An entry has the new definition once.
    const auto before = MapGroup();
    auto after = before;
    ++after.tables.at("world").version;
    after.tables.at("world").definition = SharedDefinition(table.id, part, {});
    const auto entry = DecodeRangeEntry(EncodeRangeEntry(MakeRangeEntry(before, after)));
    assert(entry.records.size() == 1U && ChangesTables(entry) && ChangedTables(entry) == std::vector<std::string>{"world"});
    assert(RemovedTables(entry).empty() && ApplyRangeEntry(before, entry) == after);
}

// What a later 2.x version may add, seen by this one.
void Growth() {
    const auto before = MapGroup();
    auto after = before;
    after.cluster->extensions.push_back({9U, {1U}});
    after.maps.at("terrain").extensions.push_back({1U, {2U, 3U}});
    after.unknown.emplace(std::pair(std::uint16_t{40U}, TextKey("eu")), Bytes{4U});
    const auto entry = DecodeRangeEntry(EncodeRangeEntry(MakeRangeEntry(before, after)));
    const auto applied = ApplyRangeEntry(before, entry);
    assert(applied == after);
    // This version writes the records again and keeps what it does not know.
    const auto planned = PlanMove(applied, 1U, Id(2U));
    assert(planned.cluster->extensions == after.cluster->extensions && planned.unknown == after.unknown);
    auto without = after;
    without.unknown.clear();
    const auto removal = DecodeRangeEntry(EncodeRangeEntry(MakeRangeEntry(after, without)));
    assert(ApplyRangeEntry(after, removal) == without);

    auto required = MakeRangeEntry(before, after);
    required.records.back().required = true;
    const auto unknown_record = EncodeRangeEntry(required);
    Refused<std::runtime_error>("unknown required record", [&] { (void)DecodeRangeEntry(unknown_record); });
    required.records.back().body.reset();
    const auto unknown_removal = EncodeRangeEntry(required);
    Refused<std::runtime_error>("unknown required record", [&] { (void)DecodeRangeEntry(unknown_removal); });

    // The group record of one endpoint with a required extension.
    auto extended = before;
    extended.groups.at(Id(2U)).extensions.push_back({9U, {1U}});
    auto changed = MakeRangeEntry(before, extended);
    auto& body = *changed.records.front().body;
    body[body.size() - 7U] = 1U;
    const auto required_extension = EncodeRangeEntry(changed);
    Refused<std::runtime_error>("unknown required extension", [&] { (void)DecodeRangeEntry(required_extension); });

    const auto section = [&](std::uint64_t flags) {
        auto payload = EncodeRangeEntry(entry);
        Put(payload, 9U, 2U);
        Put(payload, flags, 2U);
        Put(payload, 3U, 4U);
        Put(payload, "new");
        return payload;
    };
    const auto optional = DecodeRangeEntry(section(0U));
    assert(optional == entry);
    Refused<std::runtime_error>("unknown required section", [&] { (void)DecodeRangeEntry(section(1U)); });
    Refused<std::runtime_error>("unknown section flag", [&] { (void)DecodeRangeEntry(section(2U)); });
}

RangeImportEntry Import() {
    RangeImportEntry entry;
    entry.change = 31U;
    entry.epoch = Id(0xe2U);
    entry.cut = 90U;
    ImportChunk written;
    written.coord = {-3, 7, 0};
    written.revision = 90U;
    written.commit_time_ms = 1000U;
    written.frame = {'a', 'b'};
    ImportChunk deleted;
    deleted.coord = {-3, 8, 0};
    deleted.revision = 12U;
    deleted.commit_time_ms = 900U;
    entry.chunks.push_back(written);
    entry.chunks.push_back(deleted);
    entry.deletion_floor = 11U;
    return entry;
}

void Imports() {
    Bytes expected;
    Put(expected, "CKMI");
    Put(expected, 1U, 2U);
    Put(expected, 0U, 2U);
    const auto section = [&](std::uint64_t type, std::uint64_t length) {
        Put(expected, type, 2U);
        Put(expected, 1U, 2U);
        Put(expected, length, 4U);
    };
    section(1U, 32U);
    Put(expected, 31U, 8U);
    Put(expected, Id(0xe2U));
    Put(expected, 90U, 8U);
    section(2U, 90U);
    const auto minus_three = std::numeric_limits<std::uint64_t>::max() - 2U;
    for (const auto value : {minus_three, std::uint64_t{7U}, std::uint64_t{0U}, std::uint64_t{90U}, std::uint64_t{1000U}})
        Put(expected, value, 8U);
    Put(expected, 2U, 4U);
    Put(expected, "ab");
    for (const auto value : {minus_three, std::uint64_t{8U}, std::uint64_t{0U}, std::uint64_t{12U}, std::uint64_t{900U}})
        Put(expected, value, 8U);
    Put(expected, 0U, 4U);
    section(3U, 8U);
    Put(expected, 11U, 8U);

    const auto entry = Import();
    const auto payload = EncodeRangeImportEntry(entry);
    assert(payload == expected);
    assert(DecodeRangeImportEntry(payload) == entry);
    assert(IsRangeImportEntry({{1U, 1U}, payload}) && !IsRangeEntry({{1U, 1U}, payload}));
    Refused<std::runtime_error>("invalid header", [&] { (void)DecodeRangeEntry(payload); });

    // A piece in the middle, and the end of a table without a chunk.
    auto piece = entry;
    piece.deletion_floor.reset();
    assert(DecodeRangeImportEntry(EncodeRangeImportEntry(piece)) == piece);
    auto last = entry;
    last.chunks.clear();
    last.cut = last.deletion_floor.emplace(0U);
    assert(DecodeRangeImportEntry(EncodeRangeImportEntry(last)) == last);

    const auto refused = [](std::string_view reason, const std::function<void(RangeImportEntry&)>& change) {
        auto bad = Import();
        change(bad);
        Refused<std::invalid_argument>(reason, [&] { (void)EncodeRangeImportEntry(bad); });
    };
    refused("names no change", [](auto& bad) { bad.change = 0U; });
    refused("names no change", [](auto& bad) { bad.epoch = {}; });
    refused("above the cut", [](auto& bad) { bad.cut = 89U; });
    refused("above the cut", [](auto& bad) { bad.deletion_floor = 91U; });
    refused("above the cut", [](auto& bad) { bad.chunks[1].revision = 0U; });
    refused("out of order", [](auto& bad) { bad.chunks[1].coord = bad.chunks[0].coord; });
    refused("copies nothing", [](auto& bad) {
        bad.chunks.clear();
        bad.deletion_floor.reset();
    });
    // The largest state of one chunk that an entry can hold.
    refused("too large", [](auto& bad) { bad.chunks[0].frame.resize(20U * 1024U * 1024U); });
}
}  // namespace

int main() {
    FileBytes();
    AllFields();
    RecordRules();
    Entries();
    Definitions();
    Growth();
    Imports();
    std::cout << "range records tests passed\n";
    return 0;
}
