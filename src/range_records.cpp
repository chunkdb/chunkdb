#include "range_records.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <set>
#include <stdexcept>
#include <string_view>
#include <tuple>

#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/uri.hpp"
#include "replication_write_entry.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;

constexpr std::array<std::uint8_t, 4> kFileMagic{'C', 'K', 'R', 'M'};
constexpr std::array<std::uint8_t, 4> kEntryMagic{'C', 'K', 'M', 'R'};
constexpr std::array<std::uint8_t, 4> kImportMagic{'C', 'K', 'M', 'I'};
constexpr std::uint16_t kVersion = 1U;
constexpr std::uint16_t kRequired = 1U;
// Of a record in an entry.
constexpr std::uint16_t kRemoved = 2U;
constexpr std::uint8_t kPublished = 1U;
constexpr std::uint8_t kDropped = 2U;
constexpr std::uint8_t kDetached = 4U;
constexpr std::size_t kMaxTextBytes = 255U;
constexpr std::size_t kMaxEndpoints = 64U;
constexpr std::size_t kMaxLength16 = 65535U;

enum class Record : std::uint16_t { kCluster = 1U, kGroup = 2U, kMap = 3U, kTable = 4U, kChange = 5U, kRange = 6U, kDropped = 7U, kUnknown = 8U };
enum class EntrySection : std::uint16_t { kDigests = 1U, kRecords = 2U };
enum class ImportSection : std::uint16_t { kHeader = 1U, kChunks = 2U, kEnd = 3U };

[[noreturn]] void Refuse(const char* detail) { throw std::invalid_argument(std::string("ranges: ") + detail); }

[[noreturn]] void Damaged(const char* detail) { throw std::runtime_error(std::string("range records: ") + detail); }

// A check of decoded values reports damage, not a wrong argument.
template <class Function>
auto Decoding(const Function& decode) {
    try {
        return decode();
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
}

void CheckExtensions(const RangeExtensions& extensions) {
    for (std::size_t i = 0U; i < extensions.size(); ++i) {
        if (i != 0U && extensions[i - 1U].type >= extensions[i].type) Refuse("extensions are out of order");
        if (extensions[i].bytes.size() > kMaxWriteEntryBytes) Refuse("an extension is too large");
    }
}

void CheckEndpoint(const std::string& endpoint) {
    if (endpoint.size() > kMaxTextBytes || !std::ranges::all_of(endpoint, [](char c) { return c > ' ' && c <= '~'; }))
        Refuse("invalid endpoint");
    // Check before parsing so a rejected URI cannot expose credentials.
    if (endpoint.find('@') != std::string::npos) Refuse("endpoints must omit credentials");
    const auto uri = ParseConnectionUri(endpoint);
    if (!uri.secure || uri.path != "/") Refuse("endpoints must be chunks:// server URIs");
}

void CheckMapName(const std::string& name) {
    if (!IsValidTableName(name)) Refuse("invalid map name");
}

void CheckTableName(const std::string& name) {
    if (name.size() > kMaxShardedTableName || !IsValidTableName(name)) Refuse("invalid name of a sharded table");
}

void CheckEnds(const std::vector<RangeEnd>& ends) {
    if (ends.size() > kMaxMapTables) Refuse("a range has more than 64 tables");
    for (std::size_t i = 0U; i < ends.size(); ++i) {
        CheckTableName(ends[i].table);
        if (ends[i].epoch == StoreId{}) Refuse("zero table epoch");
        if (i != 0U && !(ends[i - 1U].table < ends[i].table)) Refuse("tables of a range are out of order");
    }
}

void CheckTargets(std::uint8_t dims, const RangeBox& box, RangeId source, const std::vector<RangePart>& targets) {
    (void)ReplacementAxis(dims, box, targets);
    for (const auto& target : targets)
        if (target.range == 0U || target.range == source || target.group == StoreId{}) Refuse("invalid new range");
    if (targets.size() == 2U && targets[0].range == targets[1].range) Refuse("a range has two boxes");
}

void CheckRange(RangeId id, const LocalRange& range) {
    CheckMapName(range.map);
    if (id == 0U) Refuse("zero range ID");
    if (range.dims != 2U && range.dims != 3U) Refuse("a range has two or three dimensions");
    const auto& box = range.box;
    if (box.first.x > box.last.x || box.first.y > box.last.y || box.first.z > box.last.z) Refuse("empty box of a range");
    if (range.dims == 2U && (box.first.z != RangeBox{}.first.z || box.last.z != RangeBox{}.last.z))
        Refuse("a range over two axes limits z");
    CheckEnds(range.begins);
    CheckEnds(range.ends);
    CheckExtensions(range.extensions);
    if ((range.parent == 0U) != (range.parent_group == StoreId{}) || range.parent == id) Refuse("invalid parent of a range");
    if (range.parent == 0U && !range.begins.empty()) Refuse("a first range begins at another one");
    if (!range.successors.empty()) {
        CheckTargets(range.dims, box, id, range.successors);
        if (range.change == 0U) Refuse("a range has successors without a change");
    }
    const bool published = range.published || range.dropped;
    if (range.ending != 0U && !range.detached) Refuse("only a detached range ends a change after a restart");
    if (range.source_life != 0U && range.parent == 0U) Refuse("a first range has no source");
    switch (range.state) {
        case RangeState::kImporting:
            if (range.parent == 0U || range.change == 0U || !range.successors.empty() || !range.ends.empty() || published ||
                (range.freeze == 0U && !range.begins.empty()))
                Refuse("invalid imported range");
            return;
        case RangeState::kServing:
            if (!range.ends.empty() || published) Refuse("a serving range has an end");
            return;
        case RangeState::kFrozen:
            if (range.successors.empty() || range.freeze == 0U || published) Refuse("invalid frozen range");
            return;
        case RangeState::kRetired:
            if (range.successors.empty() || range.freeze == 0U) Refuse("invalid retired range");
            if (range.dropped && (!range.published || !range.ends.empty())) Refuse("invalid dropped range");
            if (range.detached) Refuse("a retired range is detached");
            return;
    }
    Refuse("unknown state of a range");
}

void CheckMaps(const RangeRecords& records) {
    const auto& cluster = *records.cluster;
    if (records.maps.size() > kMaxRangeMaps) Refuse("a cluster has more than 64 maps");
    std::set<RangeId> ranges;
    for (const auto& [name, record] : records.maps) {
        CheckMapName(name);
        CheckExtensions(record.extensions);
        for (const auto& node : record.map.nodes()) {
            if (node.axis != RangeMapNode::kLeaf) continue;
            if (node.range > cluster.last_range) Refuse("a range has an ID that was not given out");
            if (!ranges.insert(node.range).second) Refuse("a range is in two maps");
            if (!records.groups.contains(node.group)) Refuse("a range is on an unknown group");
        }
    }
    if (records.changes.size() > kMaxRangeChanges) Refuse("a cluster has more than 512 open changes");
    std::map<RangeId, const RangePlan*> sources;
    std::set<std::string_view> changing;
    for (const auto& [id, plan] : records.changes) {
        if (id == 0U || id > cluster.last_change) Refuse("a change has an ID that was not given out");
        CheckExtensions(plan.extensions);
        if (!sources.emplace(plan.source.range, &plan).second) Refuse("a range has two open changes");
        changing.insert(plan.map);
    }
    // One pass over each map, however many changes it has.
    std::size_t matched = 0U;
    for (const auto& name : changing) {
        const auto map = records.maps.find(std::string(name));
        if (map == records.maps.end()) break;
        for (const auto& part : map->second.map.Parts()) {
            const auto source = sources.find(part.range);
            if (source != sources.end() && source->second->map == name && source->second->dims == map->second.map.dims() &&
                source->second->source == part)
                ++matched;
        }
    }
    if (matched != sources.size()) Refuse("a change does not match its map");
    for (const auto& [id, plan] : records.changes) {
        CheckTargets(plan.dims, plan.source.box, plan.source.range, plan.targets);
        for (const auto& target : plan.targets) {
            if (target.range > cluster.last_range) Refuse("a range has an ID that was not given out");
            if (!ranges.insert(target.range).second) Refuse("a new range exists already");
            if (!records.groups.contains(target.group)) Refuse("a range is on an unknown group");
        }
    }
}

void PutLength(Bytes& out, std::size_t at, std::size_t length) {
    for (std::size_t i = 0U; i < 4U; ++i) out[at + i] = static_cast<std::uint8_t>(length >> (8U * i));
}

template <class Type, class Fill>
void AddSection(Bytes& out, Type type, const Fill& fill) {
    WriteLe16(out, static_cast<std::uint16_t>(type));
    WriteLe16(out, kRequired);
    const auto at = out.size();
    WriteLe32(out, 0U);
    fill();
    const auto length = out.size() - at - 4U;
    if (length > kMaxWriteEntryBytes) Refuse("entry is too large");
    PutLength(out, at, length);
}

template <std::size_t Size>
void Put(Bytes& out, const std::array<std::uint8_t, Size>& value) {
    out.insert(out.end(), value.begin(), value.end());
}

void PutText(Bytes& out, std::string_view text) {
    out.push_back(static_cast<std::uint8_t>(text.size()));
    out.insert(out.end(), text.begin(), text.end());
}

void PutI64(Bytes& out, std::int64_t value) { WriteLe64(out, std::bit_cast<std::uint64_t>(value)); }

void PutBox(Bytes& out, std::uint8_t dims, const RangeBox& box) {
    for (const auto& corner : {box.first, box.last}) {
        PutI64(out, corner.x);
        PutI64(out, corner.y);
        if (dims == 3U) PutI64(out, corner.z);
    }
}

void PutPart(Bytes& out, std::uint8_t dims, const RangePart& part) {
    WriteLe64(out, part.range);
    Put(out, part.group);
    PutBox(out, dims, part.box);
}

void PutParts(Bytes& out, std::uint8_t dims, const std::vector<RangePart>& parts) {
    out.push_back(static_cast<std::uint8_t>(parts.size()));
    for (const auto& part : parts) PutPart(out, dims, part);
}

void PutEnds(Bytes& out, const std::vector<RangeEnd>& ends) {
    out.push_back(static_cast<std::uint8_t>(ends.size()));
    for (const auto& end : ends) {
        PutText(out, end.table);
        Put(out, end.epoch);
        WriteLe64(out, end.revision);
    }
}

void PutExtensions(Bytes& out, const RangeExtensions& extensions) {
    for (const auto& extension : extensions) {
        WriteLe16(out, extension.type);
        WriteLe16(out, 0U);
        WriteLe32(out, static_cast<std::uint32_t>(extension.bytes.size()));
        out.insert(out.end(), extension.bytes.begin(), extension.bytes.end());
    }
}

// The highest byte first, so that the order of the keys is that of the numbers.
Bytes NumberKey(std::uint64_t number) {
    Bytes key(8U);
    for (std::size_t i = 0U; i < key.size(); ++i) key[i] = static_cast<std::uint8_t>(number >> (56U - 8U * i));
    return key;
}

Bytes TextKey(const std::string& text) { return {text.begin(), text.end()}; }

class Reader {
  public:
    explicit Reader(std::span<const std::uint8_t> bytes) : bytes_(bytes) {}
    [[nodiscard]] std::size_t left() const noexcept { return bytes_.size(); }
    [[nodiscard]] std::span<const std::uint8_t> Take(std::size_t count) {
        if (count > bytes_.size()) Damaged("truncated");
        const auto result = bytes_.first(count);
        bytes_ = bytes_.subspan(count);
        return result;
    }
    [[nodiscard]] Bytes Copy(std::size_t count) {
        const auto raw = Take(count);
        return {raw.begin(), raw.end()};
    }
    [[nodiscard]] std::uint64_t Integer(std::size_t width) {
        const auto raw = Take(width);
        std::uint64_t value = 0U;
        for (std::size_t i = 0U; i < width; ++i) value |= static_cast<std::uint64_t>(raw[i]) << (8U * i);
        return value;
    }
    [[nodiscard]] std::uint8_t U8() { return Take(1U).front(); }
    [[nodiscard]] std::uint16_t U16() { return static_cast<std::uint16_t>(Integer(2U)); }
    [[nodiscard]] std::size_t U32() { return static_cast<std::size_t>(Integer(4U)); }
    [[nodiscard]] std::uint64_t U64() { return Integer(8U); }
    [[nodiscard]] std::int64_t I64() { return std::bit_cast<std::int64_t>(U64()); }
    [[nodiscard]] std::string Text() {
        const auto raw = Take(U8());
        return {raw.begin(), raw.end()};
    }
    template <std::size_t Size>
    void Read(std::array<std::uint8_t, Size>& value) {
        std::ranges::copy(Take(Size), value.begin());
    }
    [[nodiscard]] StoreId Id() {
        StoreId id{};
        Read(id);
        return id;
    }
    void End() const {
        if (!bytes_.empty()) Damaged("trailing bytes");
    }

  private:
    std::span<const std::uint8_t> bytes_;
};

RangeBox TakeBox(Reader& input, std::uint8_t dims) {
    if (dims != 2U && dims != 3U) Damaged("invalid dimensions");
    RangeBox box;
    for (auto* corner : {&box.first, &box.last}) {
        corner->x = input.I64();
        corner->y = input.I64();
        if (dims == 3U) corner->z = input.I64();
    }
    return box;
}

RangePart TakePart(Reader& input, std::uint8_t dims) {
    RangePart part;
    part.range = input.U64();
    part.group = input.Id();
    part.box = TakeBox(input, dims);
    return part;
}

std::vector<RangePart> TakeParts(Reader& input, std::uint8_t dims) {
    std::vector<RangePart> parts;
    for (std::size_t left = input.U8(); left != 0U; --left) parts.push_back(TakePart(input, dims));
    return parts;
}

std::vector<RangeEnd> TakeEnds(Reader& input) {
    std::vector<RangeEnd> ends;
    for (std::size_t left = input.U8(); left != 0U; --left) {
        RangeEnd end;
        end.table = input.Text();
        end.epoch = input.Id();
        end.revision = input.U64();
        ends.push_back(std::move(end));
    }
    return ends;
}

// The rest of a record.
RangeExtensions TakeExtensions(Reader& input) {
    RangeExtensions extensions;
    while (input.left() != 0U) {
        RangeExtension extension;
        extension.type = input.U16();
        const auto flags = input.U16();
        if (flags > kRequired) Damaged("unknown extension flag");
        if (flags == kRequired) Damaged("unknown required extension");
        extension.bytes = input.Copy(input.U32());
        extensions.push_back(std::move(extension));
    }
    return extensions;
}

Bytes ClusterBody(const ClusterRecord& cluster) {
    Bytes out;
    Put(out, cluster.id);
    Put(out, cluster.map_group);
    Put(out, cluster.group);
    WriteLe64(out, cluster.version);
    WriteLe64(out, cluster.last_range);
    WriteLe64(out, cluster.last_change);
    WriteLe64(out, cluster.life);
    WriteLe64(out, cluster.settled);
    WriteLe64(out, cluster.map_life);
    PutExtensions(out, cluster.extensions);
    return out;
}

ClusterRecord TakeCluster(Reader& input) {
    ClusterRecord cluster;
    cluster.id = input.Id();
    cluster.map_group = input.Id();
    cluster.group = input.Id();
    cluster.version = input.U64();
    cluster.last_range = input.U64();
    cluster.last_change = input.U64();
    cluster.life = input.U64();
    cluster.settled = input.U64();
    cluster.map_life = input.U64();
    cluster.extensions = TakeExtensions(input);
    return cluster;
}

Bytes GroupBody(const GroupRecord& group) {
    Bytes out;
    PutText(out, group.name);
    out.push_back(static_cast<std::uint8_t>(group.endpoints.size()));
    for (const auto& endpoint : group.endpoints) PutText(out, endpoint);
    WriteLe64(out, group.life);
    PutExtensions(out, group.extensions);
    return out;
}

GroupRecord TakeGroup(Reader& input) {
    GroupRecord group;
    group.name = input.Text();
    for (std::size_t left = input.U8(); left != 0U; --left) group.endpoints.push_back(input.Text());
    group.life = input.U64();
    group.extensions = TakeExtensions(input);
    return group;
}

Bytes MapBody(const MapRecord& record) {
    Bytes out;
    const auto& nodes = record.map.nodes();
    out.push_back(record.map.dims());
    WriteLe16(out, static_cast<std::uint16_t>(nodes.size()));
    for (const auto& node : nodes) {
        out.push_back(node.axis);
        if (node.axis != RangeMapNode::kLeaf) {
            PutI64(out, node.at);
            continue;
        }
        WriteLe64(out, node.range);
        Put(out, node.group);
    }
    PutExtensions(out, record.extensions);
    return out;
}

MapRecord TakeMap(Reader& input) {
    const auto dims = input.U8();
    const auto count = input.U16();
    std::vector<RangeMapNode> nodes;
    for (std::size_t i = 0U; i < count; ++i) {
        RangeMapNode node;
        node.axis = input.U8();
        if (node.axis != RangeMapNode::kLeaf) {
            node.at = input.I64();
        } else {
            node.range = input.U64();
            node.group = input.Id();
        }
        nodes.push_back(node);
    }
    return {RangeMap(dims, std::move(nodes)), TakeExtensions(input)};
}

Bytes PlanBody(const RangePlan& plan) {
    Bytes out;
    PutText(out, plan.map);
    out.push_back(plan.dims);
    PutPart(out, plan.dims, plan.source);
    PutParts(out, plan.dims, plan.targets);
    WriteLe64(out, plan.life);
    PutExtensions(out, plan.extensions);
    return out;
}

RangePlan TakePlan(Reader& input) {
    RangePlan plan;
    plan.map = input.Text();
    plan.dims = input.U8();
    plan.source = TakePart(input, plan.dims);
    plan.targets = TakeParts(input, plan.dims);
    plan.life = input.U64();
    plan.extensions = TakeExtensions(input);
    return plan;
}

Bytes RangeBody(const LocalRange& range) {
    Bytes out;
    PutText(out, range.map);
    out.push_back(range.dims);
    PutBox(out, range.dims, range.box);
    out.push_back(static_cast<std::uint8_t>(range.state));
    out.push_back(static_cast<std::uint8_t>((range.published ? kPublished : 0U) | (range.dropped ? kDropped : 0U) |
        (range.detached ? kDetached : 0U)));
    WriteLe64(out, range.change);
    WriteLe64(out, range.freeze);
    WriteLe64(out, range.ending);
    WriteLe64(out, range.source_life);
    WriteLe64(out, range.parent);
    Put(out, range.parent_group);
    PutEnds(out, range.begins);
    PutEnds(out, range.ends);
    PutParts(out, range.dims, range.successors);
    PutExtensions(out, range.extensions);
    return out;
}

LocalRange TakeRange(Reader& input) {
    LocalRange range;
    range.map = input.Text();
    range.dims = input.U8();
    range.box = TakeBox(input, range.dims);
    range.state = static_cast<RangeState>(input.U8());
    const auto flags = input.U8();
    if ((flags & ~(kPublished | kDropped | kDetached)) != 0) Damaged("unknown flag of a range");
    range.published = (flags & kPublished) != 0U;
    range.dropped = (flags & kDropped) != 0U;
    range.detached = (flags & kDetached) != 0U;
    range.change = input.U64();
    range.freeze = input.U64();
    range.ending = input.U64();
    range.source_life = input.U64();
    range.parent = input.U64();
    range.parent_group = input.Id();
    range.begins = TakeEnds(input);
    range.ends = TakeEnds(input);
    range.successors = TakeParts(input, range.dims);
    range.extensions = TakeExtensions(input);
    return range;
}

// The digest of the records has a definition by its own digest, or each step of a
// split would read every definition again.
Bytes TableBody(const TableRecord& table, bool complete) {
    Bytes out;
    PutText(out, table.map);
    Put(out, table.id);
    WriteLe64(out, table.version);
    Put(out, table.previous);
    Put(out, table.change);
    Put(out, table.created);
    if (!complete) {
        Put(out, table.definition.digest());
    } else {
        for (const auto* const image : {&table.definition.manifest_bytes(), &table.definition.slot_bytes()}) {
            WriteLe32(out, static_cast<std::uint32_t>(image->size()));
            out.insert(out.end(), image->begin(), image->end());
        }
    }
    PutExtensions(out, table.extensions);
    return out;
}

TableRecord TakeTable(Reader& input) {
    TableRecord table;
    table.map = input.Text();
    table.id = input.Id();
    table.version = input.U64();
    table.previous = input.Id();
    input.Read(table.change);
    input.Read(table.created);
    const auto manifest = input.Take(input.U32());
    const auto slots = input.Take(input.U32());
    table.definition = SharedDefinition::Decode(table.id, manifest, slots);
    table.extensions = TakeExtensions(input);
    return table;
}

bool IsKnown(std::uint16_t type) noexcept {
    return type >= static_cast<std::uint16_t>(Record::kCluster) && type <= static_cast<std::uint16_t>(Record::kUnknown);
}

// The oldest ID makes room.
void Push(std::vector<StoreId>& ids, const StoreId& id, std::size_t limit) {
    if (ids.size() >= limit) ids.erase(ids.begin());
    ids.push_back(id);
}

bool Precedes(const RangeRecordImage& first, const RangeRecordImage& second) {
    return std::tie(first.type, first.key) < std::tie(second.type, second.key);
}

// Every record in the order of the file. The file and an entry have complete tables.
std::vector<RangeRecordImage> Images(const RangeRecords& records, bool complete) {
    std::vector<RangeRecordImage> images;
    const auto add = [&](Record type, Bytes key, Bytes body) {
        images.push_back({static_cast<std::uint16_t>(type), true, std::move(key), std::move(body)});
    };
    if (records.cluster) add(Record::kCluster, {}, ClusterBody(*records.cluster));
    for (const auto& [id, group] : records.groups) add(Record::kGroup, {id.begin(), id.end()}, GroupBody(group));
    for (const auto& [name, map] : records.maps) add(Record::kMap, TextKey(name), MapBody(map));
    for (const auto& [name, table] : records.tables) add(Record::kTable, TextKey(name), TableBody(table, complete));
    for (const auto& [id, plan] : records.changes) add(Record::kChange, NumberKey(id), PlanBody(plan));
    for (const auto& [id, range] : records.ranges) add(Record::kRange, NumberKey(id), RangeBody(range));
    const auto add_ids = [&](Record type, const std::vector<StoreId>& ids) {
        if (ids.empty()) return;
        Bytes body;
        for (const auto& id : ids) Put(body, id);
        add(type, {}, std::move(body));
    };
    add_ids(Record::kDropped, records.dropped_tables);
    add_ids(Record::kUnknown, records.unknown_tables);
    for (const auto& [key, body] : records.unknown) images.push_back({key.first, false, key.second, body});
    std::ranges::sort(images, Precedes);
    return images;
}

template <class Key, class Value>
void Erase(std::map<Key, Value>& records, const Key& key) {
    if (records.erase(key) == 0U) Damaged("an entry removes a record that does not exist");
}

std::uint64_t TakeNumberKey(const Bytes& key) {
    if (key.size() != 8U) Damaged("invalid key");
    std::uint64_t number = 0U;
    for (const auto byte : key) number = (number << 8U) | byte;
    return number;
}

// What a reader can tell of a record without its body, so also of a removal.
void CheckImage(const RangeRecordImage& image) {
    if (!IsKnown(image.type)) {
        // A newer writer marks what an older member may ignore.
        if (image.required) Damaged("unknown required record");
        return;
    }
    if (!image.required) Damaged("a known record is marked as optional");
    const std::string name(image.key.begin(), image.key.end());
    switch (static_cast<Record>(image.type)) {
        case Record::kCluster:
        case Record::kDropped:
        case Record::kUnknown:
            if (!image.key.empty()) Damaged("invalid key");
            return;
        case Record::kGroup:
            if (image.key.size() != StoreId{}.size()) Damaged("invalid key");
            return;
        case Record::kMap:
            CheckMapName(name);
            return;
        case Record::kTable:
            CheckTableName(name);
            return;
        case Record::kChange:
        case Record::kRange:
            if (TakeNumberKey(image.key) == 0U) Damaged("invalid key");
            return;
    }
}

// Puts one record in its place or removes it.
void Store(RangeRecords& records, const RangeRecordImage& image) {
    CheckImage(image);
    if (!IsKnown(image.type)) {
        const std::pair key(image.type, image.key);
        if (image.body) records.unknown.insert_or_assign(key, *image.body);
        else Erase(records.unknown, key);
        return;
    }
    const std::string name(image.key.begin(), image.key.end());
    std::optional<Reader> body;
    if (image.body) body.emplace(*image.body);
    switch (static_cast<Record>(image.type)) {
        case Record::kCluster:
            if (body) records.cluster = TakeCluster(*body);
            else records.cluster.reset();
            return;
        case Record::kGroup: {
            Reader key(image.key);
            const auto id = key.Id();
            if (body) records.groups.insert_or_assign(id, TakeGroup(*body));
            else Erase(records.groups, id);
            return;
        }
        case Record::kMap:
            if (body) records.maps.insert_or_assign(name, TakeMap(*body));
            else Erase(records.maps, name);
            return;
        case Record::kTable:
            if (body) records.tables.insert_or_assign(name, TakeTable(*body));
            else Erase(records.tables, name);
            return;
        case Record::kChange: {
            const auto id = TakeNumberKey(image.key);
            if (body) records.changes.insert_or_assign(id, TakePlan(*body));
            else Erase(records.changes, id);
            return;
        }
        case Record::kRange: {
            const auto id = TakeNumberKey(image.key);
            if (body) records.ranges.insert_or_assign(id, TakeRange(*body));
            else Erase(records.ranges, id);
            return;
        }
        case Record::kDropped:
        case Record::kUnknown: {
            auto& ids = static_cast<Record>(image.type) == Record::kDropped ? records.dropped_tables : records.unknown_tables;
            ids.clear();
            if (!body) return;
            while (body->left() != 0U) ids.push_back(body->Id());
            if (ids.empty()) Damaged("an empty list of dropped tables");
            return;
        }
    }
}

void PutImage(Bytes& out, const RangeRecordImage& image) {
    if (image.key.size() > kMaxLength16) Refuse("a record key is too long");
    const std::size_t length = image.body ? image.body->size() : 0U;
    if (length > kMaxWriteEntryBytes) Refuse("a record is too large");
    WriteLe16(out, image.type);
    WriteLe16(out, static_cast<std::uint16_t>((image.required ? kRequired : 0U) | (image.body ? 0U : kRemoved)));
    WriteLe16(out, static_cast<std::uint16_t>(image.key.size()));
    WriteLe32(out, static_cast<std::uint32_t>(length));
    out.insert(out.end(), image.key.begin(), image.key.end());
    if (image.body) out.insert(out.end(), image.body->begin(), image.body->end());
}

std::vector<RangeRecordImage> TakeImages(Reader& input) {
    std::vector<RangeRecordImage> images;
    while (input.left() != 0U) {
        RangeRecordImage image;
        image.type = input.U16();
        const auto flags = input.U16();
        if (flags > (kRequired | kRemoved)) Damaged("unknown record flag");
        image.required = (flags & kRequired) != 0U;
        const auto key = input.U16();
        const auto length = input.U32();
        image.key = input.Copy(key);
        if ((flags & kRemoved) == 0U) image.body = input.Copy(length);
        else if (length != 0U) Damaged("a removed record has a body");
        if (!images.empty() && !Precedes(images.back(), image)) Damaged("records are out of order");
        images.push_back(std::move(image));
    }
    return images;
}

Bytes EncodeImages(const std::vector<RangeRecordImage>& images) {
    Bytes out;
    for (const auto& image : images) PutImage(out, image);
    if (out.size() > kMaxRangeRecordsBytes) Refuse("the records are too large");
    return out;
}

void CheckEntry(const RangeEntry& entry) {
    if (entry.records.empty() || entry.before == entry.after) Refuse("the entry changes nothing");
    for (std::size_t i = 1U; i < entry.records.size(); ++i)
        if (!Precedes(entry.records[i - 1U], entry.records[i])) Refuse("records are out of order");
}

void CheckImport(const RangeImportEntry& entry) {
    if (entry.change == 0U || entry.epoch == StoreId{}) Refuse("a copied piece names no change or part");
    if (entry.chunks.empty() && !entry.deletion_floor) Refuse("the entry copies nothing");
    if (entry.deletion_floor && *entry.deletion_floor > entry.cut) Refuse("the deletion floor is above the cut");
    for (std::size_t i = 0U; i < entry.chunks.size(); ++i) {
        const auto& chunk = entry.chunks[i];
        if (i != 0U && !(entry.chunks[i - 1U].coord < chunk.coord)) Refuse("chunks are out of order");
        if (chunk.revision == 0U || chunk.revision > entry.cut) Refuse("a copied chunk is above the cut");
    }
}

template <std::size_t Size>
bool HasMagic(const DirectoryLogEntry& entry, const std::array<std::uint8_t, Size>& magic) noexcept {
    return entry.payload.size() >= Size && std::equal(magic.begin(), magic.end(), entry.payload.begin());
}

// The sections of an entry. `take(type, body)` returns whether it knows the type.
template <class Function>
void TakeSections(std::span<const std::uint8_t> payload, const std::array<std::uint8_t, 4>& magic, const Function& take) {
    if (payload.size() > kMaxWriteEntryBytes) Damaged("entry is too large");
    Reader input(payload);
    if (!std::ranges::equal(input.Take(magic.size()), magic) || input.U16() != kVersion || input.U16() != 0U)
        Damaged("invalid header");
    while (input.left() != 0U) {
        const auto type = input.U16();
        const auto flags = input.U16();
        Reader body(input.Take(input.U32()));
        if (flags > kRequired) Damaged("unknown section flag");
        if (take(type, body)) body.End();
        // A newer writer marks what an older member may ignore.
        else if (flags == kRequired) Damaged("unknown required section");
    }
}

Bytes Header(const std::array<std::uint8_t, 4>& magic) {
    Bytes out(magic.begin(), magic.end());
    WriteLe16(out, kVersion);
    WriteLe16(out, 0U);
    return out;
}

}  // namespace

StoreId DefinitionKey(const TableRecord& table) {
    Bytes bytes;
    WriteLe64(bytes, table.version);
    Put(bytes, table.definition.digest());
    const auto digest = crypto::Sha256Of(bytes);
    StoreId key{};
    std::copy_n(digest.begin(), key.size(), key.begin());
    return key;
}

bool WasDropped(const RangeRecords& records, const StoreId& table) {
    const auto has = [&](const std::vector<StoreId>& ids) { return std::ranges::find(ids, table) != ids.end(); };
    return has(records.dropped_tables) || has(records.unknown_tables);
}

void NoteDroppedTable(RangeRecords& records, const StoreId& table) {
    if (!WasDropped(records, table)) Push(records.dropped_tables, table, kMaxDroppedTables);
}

void NoteUnknownTable(RangeRecords& records, const StoreId& table) {
    if (!WasDropped(records, table)) Push(records.unknown_tables, table, kMaxUnknownTables);
}

void CheckRangeRecords(const RangeRecords& records) {
    if (!records.cluster) {
        if (records != RangeRecords{}) Refuse("records without a cluster");
        return;
    }
    const auto& cluster = *records.cluster;
    if (cluster.id == StoreId{} || cluster.map_group == StoreId{} || cluster.group == StoreId{}) Refuse("zero cluster or group ID");
    CheckExtensions(cluster.extensions);
    const bool map_group = cluster.group == cluster.map_group;
    if (map_group != (cluster.version != 0U)) Refuse("only the map group has a map version");
    if (!map_group && (!records.maps.empty() || !records.changes.empty()))
        Refuse("only the map group has maps and changes");

    if (records.groups.size() > kMaxClusterGroups) Refuse("a cluster has more than 256 groups");
    std::set<std::string_view> names;
    for (const auto& [id, group] : records.groups) {
        if (id == StoreId{}) Refuse("zero group ID");
        if (!IsValidTableName(group.name) || !names.insert(group.name).second) Refuse("invalid or repeated group name");
        if (group.endpoints.empty() || group.endpoints.size() > kMaxEndpoints) Refuse("a group has 1 to 64 endpoints");
        for (const auto& endpoint : group.endpoints) CheckEndpoint(endpoint);
        if (!map_group && group.life != 0U) Refuse("only the map group gives lives");
        CheckExtensions(group.extensions);
    }
    CheckMaps(records);

    std::map<std::string_view, std::size_t> tables;
    std::set<StoreId> ids;
    for (const auto& [name, table] : records.tables) {
        CheckTableName(name);
        CheckMapName(table.map);
        if (table.id == StoreId{} || !ids.insert(table.id).second) Refuse("invalid or repeated table ID");
        if (table.version == 0U) Refuse("a table has the definition 0");
        if ((table.version == 1U) != (table.previous == StoreId{})) Refuse("only the first definition follows no other one");
        if (!table.definition || table.definition.manifest().store_id != table.id) Refuse("a table without its definition");
        CheckExtensions(table.extensions);
        if (map_group && !records.maps.contains(table.map)) Refuse("a table is in an unknown map");
        if (++tables[table.map] > kMaxMapTables) Refuse("a map has more than 64 tables");
    }

    if (records.dropped_tables.size() > kMaxDroppedTables) Refuse("more than 1024 dropped tables");
    if (records.unknown_tables.size() > kMaxUnknownTables) Refuse("more than 128 unknown tables");
    // A dropped ID never names a table again, so this set takes no ID twice.
    for (const auto* const list : {&records.dropped_tables, &records.unknown_tables})
        for (const auto& id : *list)
            if (id == StoreId{} || !ids.insert(id).second) Refuse("invalid or repeated ID of a dropped table");

    if (records.ranges.size() > kMaxLocalRanges) Refuse("a group has more than 16384 ranges");
    std::vector<const LocalRange*> owned;
    for (const auto& [id, range] : records.ranges) {
        CheckRange(id, range);
        if (range.readable()) owned.push_back(&range);
    }
    // In this order a range is compared only with those that reach its x.
    std::ranges::sort(owned, [](const LocalRange* first, const LocalRange* second) {
        return std::tie(first->map, first->box.first.x) < std::tie(second->map, second->box.first.x);
    });
    for (std::size_t i = 0U; i < owned.size(); ++i)
        for (std::size_t j = i + 1U; j < owned.size() && owned[j]->map == owned[i]->map &&
             owned[j]->box.first.x <= owned[i]->box.last.x; ++j)
            if (owned[i]->box.Intersection(owned[j]->box)) Refuse("two ranges own a chunk");
    if (records.unknown.size() > kMaxUnknownRangeRecords) Refuse("more than 65536 unknown records");
    for (const auto& [key, body] : records.unknown) {
        if (IsKnown(key.first)) Refuse("a known record is marked as unknown");
        if (key.second.size() > kMaxLength16 || body.size() > kMaxWriteEntryBytes) Refuse("an unknown record is too large");
    }
}

crypto::Sha256Digest RangeRecordsDigest(const RangeRecords& records) {
    CheckRangeRecords(records);
    const auto bytes = EncodeImages(Images(records, /*complete=*/false));
    // Records with a digest fit the file.
    auto complete = bytes.size();
    for (const auto& [_, table] : records.tables)
        complete += 8U + table.definition.manifest_bytes().size() + table.definition.slot_bytes().size();
    if (complete > kMaxRangeRecordsBytes) Refuse("the records are too large");
    return crypto::Sha256Of(bytes);
}

std::vector<std::uint8_t> EncodeRangeFile(const RangeFile& file) {
    if (file.directory == StoreId{}) Refuse("zero directory ID");
    CheckRangeRecords(file.records);
    auto out = Header(kFileMagic);
    Put(out, file.directory);
    WriteLe64(out, file.applied.term);
    WriteLe64(out, file.applied.index);
    const auto records = EncodeImages(Images(file.records, /*complete=*/true));
    out.insert(out.end(), records.begin(), records.end());
    WriteLe32(out, Crc32(out));
    return out;
}

RangeFile DecodeRangeFile(std::span<const std::uint8_t> bytes) {
    if (bytes.size() > kMaxRangeFileBytes) Damaged("the file is too large");
    if (bytes.size() < 4U) Damaged("truncated");
    const auto content = bytes.first(bytes.size() - 4U);
    Reader checksum(bytes.last(4U));
    if (checksum.U32() != Crc32(content.data(), content.size())) Damaged("checksum mismatch");
    Reader input(content);
    if (!std::ranges::equal(input.Take(kFileMagic.size()), kFileMagic) || input.U16() != kVersion || input.U16() != 0U)
        Damaged("invalid header");
    RangeFile file;
    file.directory = input.Id();
    if (file.directory == StoreId{}) Damaged("zero directory ID");
    file.applied.term = input.U64();
    file.applied.index = input.U64();
    return Decoding([&] {
        for (const auto& image : TakeImages(input)) {
            if (!image.body) Damaged("a file removes a record");
            Store(file.records, image);
        }
        CheckRangeRecords(file.records);
        return std::move(file);
    });
}

RangeEntry MakeRangeEntry(const RangeRecords& before, const RangeRecords& after, const crypto::Sha256Digest* known) {
    RangeEntry entry;
    entry.before = known != nullptr ? *known : RangeRecordsDigest(before);
    entry.after = RangeRecordsDigest(after);
    const auto old_images = Images(before, /*complete=*/false);
    auto new_images = Images(after, /*complete=*/false);
    auto old_image = old_images.begin();
    const auto remove = [&] {
        entry.records.push_back({old_image->type, old_image->required, old_image->key, std::nullopt});
        ++old_image;
    };
    for (auto& image : new_images) {
        while (old_image != old_images.end() && Precedes(*old_image, image)) remove();
        if (old_image != old_images.end() && !Precedes(image, *old_image)) {
            const bool same = *old_image == image;
            ++old_image;
            if (same) continue;
        }
        if (image.type == static_cast<std::uint16_t>(Record::kTable))
            image.body = TableBody(after.tables.at(std::string(image.key.begin(), image.key.end())), /*complete=*/true);
        entry.records.push_back(std::move(image));
    }
    while (old_image != old_images.end()) remove();
    CheckEntry(entry);
    return entry;
}

RangeRecords ApplyRangeEntry(const RangeRecords& records, const RangeEntry& entry, const crypto::Sha256Digest* known) {
    const auto digest = known != nullptr ? *known : RangeRecordsDigest(records);
    if (digest == entry.after) return records;
    if (digest != entry.before) Damaged("the entry changes other records than these");
    auto result = records;
    return Decoding([&] {
        for (const auto& image : entry.records) Store(result, image);
        if (RangeRecordsDigest(result) != entry.after) Damaged("the entry leads to other records");
        return std::move(result);
    });
}

std::vector<std::uint8_t> EncodeRangeEntry(const RangeEntry& entry) {
    CheckEntry(entry);
    auto out = Header(kEntryMagic);
    AddSection(out, EntrySection::kDigests, [&] {
        Put(out, entry.before);
        Put(out, entry.after);
    });
    AddSection(out, EntrySection::kRecords, [&] {
        for (const auto& image : entry.records) PutImage(out, image);
    });
    if (out.size() > kMaxWriteEntryBytes) Refuse("entry is too large");
    return out;
}

RangeEntry DecodeRangeEntry(std::span<const std::uint8_t> payload) {
    RangeEntry entry;
    bool digests = false;
    bool records = false;
    return Decoding([&] {
        TakeSections(payload, kEntryMagic, [&](std::uint16_t type, Reader& body) {
            switch (static_cast<EntrySection>(type)) {
                case EntrySection::kDigests:
                    if (std::exchange(digests, true)) Damaged("repeated digests");
                    body.Read(entry.before);
                    body.Read(entry.after);
                    return true;
                case EntrySection::kRecords:
                    if (std::exchange(records, true)) Damaged("repeated records");
                    entry.records = TakeImages(body);
                    return true;
            }
            return false;
        });
        if (!digests || !records) Damaged("missing section");
        CheckEntry(entry);
        // A member refuses the entry before it stores it, not when it applies it.
        RangeRecords scratch;
        for (const auto& image : entry.records) {
            if (image.body) Store(scratch, image);
            else CheckImage(image);
        }
        return std::move(entry);
    });
}

bool IsRangeEntry(const DirectoryLogEntry& entry) noexcept { return HasMagic(entry, kEntryMagic); }

bool ChangesTables(const RangeEntry& entry) noexcept {
    return std::ranges::any_of(entry.records,
        [](const RangeRecordImage& image) { return image.type == static_cast<std::uint16_t>(Record::kTable); });
}

std::vector<std::string> ChangedTables(const RangeEntry& entry) {
    std::vector<std::string> names;
    for (const auto& image : entry.records)
        if (image.type == static_cast<std::uint16_t>(Record::kTable)) names.emplace_back(image.key.begin(), image.key.end());
    return names;
}

std::vector<std::string> RemovedTables(const RangeEntry& entry) {
    std::vector<std::string> names;
    for (const auto& image : entry.records)
        if (image.type == static_cast<std::uint16_t>(Record::kTable) && !image.body)
            names.emplace_back(image.key.begin(), image.key.end());
    return names;
}

std::optional<TableRecord> TableAfter(const RangeEntry& entry, const std::string& table) {
    for (const auto& image : entry.records) {
        if (image.type != static_cast<std::uint16_t>(Record::kTable) || !image.body || !std::ranges::equal(image.key, table)) continue;
        Reader body(*image.body);
        return TakeTable(body);
    }
    return std::nullopt;
}

std::vector<std::uint8_t> EncodeRangeImportEntry(const RangeImportEntry& entry) {
    CheckImport(entry);
    auto out = Header(kImportMagic);
    AddSection(out, ImportSection::kHeader, [&] {
        WriteLe64(out, entry.change);
        Put(out, entry.epoch);
        WriteLe64(out, entry.cut);
    });
    if (!entry.chunks.empty())
        AddSection(out, ImportSection::kChunks, [&] {
            for (const auto& chunk : entry.chunks) {
                if (chunk.frame.size() > kMaxWriteEntryBytes - out.size()) Refuse("entry is too large");
                PutI64(out, chunk.coord.x);
                PutI64(out, chunk.coord.y);
                PutI64(out, chunk.coord.z);
                WriteLe64(out, chunk.revision);
                WriteLe64(out, chunk.commit_time_ms);
                WriteLe32(out, static_cast<std::uint32_t>(chunk.frame.size()));
                out.insert(out.end(), chunk.frame.begin(), chunk.frame.end());
                if (out.size() > kMaxWriteEntryBytes) Refuse("entry is too large");
            }
        });
    if (entry.deletion_floor) AddSection(out, ImportSection::kEnd, [&] { WriteLe64(out, *entry.deletion_floor); });
    if (out.size() > kMaxWriteEntryBytes) Refuse("entry is too large");
    return out;
}

RangeImportEntry DecodeRangeImportEntry(std::span<const std::uint8_t> payload) {
    RangeImportEntry entry;
    bool header = false;
    return Decoding([&] {
        TakeSections(payload, kImportMagic, [&](std::uint16_t type, Reader& body) {
            switch (static_cast<ImportSection>(type)) {
                case ImportSection::kHeader:
                    if (std::exchange(header, true)) Damaged("repeated header");
                    entry.change = body.U64();
                    entry.epoch = body.Id();
                    entry.cut = body.U64();
                    return true;
                case ImportSection::kChunks:
                    if (!entry.chunks.empty() || body.left() == 0U) Damaged("empty or repeated chunks");
                    while (body.left() != 0U) {
                        ImportChunk chunk;
                        chunk.coord.x = body.I64();
                        chunk.coord.y = body.I64();
                        chunk.coord.z = body.I64();
                        chunk.revision = body.U64();
                        chunk.commit_time_ms = body.U64();
                        chunk.frame = body.Copy(body.U32());
                        entry.chunks.push_back(std::move(chunk));
                    }
                    return true;
                case ImportSection::kEnd:
                    if (entry.deletion_floor) Damaged("repeated end");
                    entry.deletion_floor = body.U64();
                    return true;
            }
            return false;
        });
        if (!header) Damaged("missing section");
        CheckImport(entry);
        return std::move(entry);
    });
}

bool IsRangeImportEntry(const DirectoryLogEntry& entry) noexcept { return HasMagic(entry, kImportMagic); }

}  // namespace chunkdb
