#include "range_store.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "range_change.hpp"
#include "range_route.hpp"
#include "replication_directory_log.hpp"
#include "replication_write_entry.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

[[noreturn]] void Differs(const std::string& detail) { throw std::runtime_error("ranges and tables differ: " + detail); }

const RangeEnd* EndOf(const std::vector<RangeEnd>& ends, const std::string& table) {
    const auto end = std::ranges::find(ends, table, &RangeEnd::table);
    return end == ends.end() ? nullptr : &*end;
}

WantedPart PartOf(RangeId id, const LocalRange& range, const std::string& table) {
    WantedPart part;
    part.map = range.map;
    part.dims = range.dims;
    part.range = id;
    part.box = range.box;
    if (const auto* const end = EndOf(range.ends, table)) part.epoch = end->epoch;
    if (const auto* const begin = EndOf(range.begins, table)) part.parent_epoch = begin->epoch;
    part.importing = range.state == RangeState::kImporting;
    return part;
}

// A split or a move copies the tables that the map had when it began.
std::string DescribeBusy(RangeId range, const std::string& map) {
    return "range " + std::to_string(range) + " of map '" + map + "' is being split or moved; wait for the end of that change";
}

void RequireQuiet(const RangeRecords& records, const std::string& map) {
    if (const auto busy = ChangingRange(records, map)) throw RangeStepRefusedError("range_busy", DescribeBusy(*busy, map));
}

}  // namespace

std::optional<RangeId> ChangingRange(const RangeRecords& records, const std::string& map) {
    for (const auto& [_, plan] : records.changes)
        if (plan.map == map) return plan.source.range;
    for (const auto& [id, range] : records.ranges)
        // A detached range waits for the map group and takes definitions meanwhile.
        if (range.map == map && range.state != RangeState::kRetired && !range.detached && (!range.writable() || range.changing()))
            return id;
    return std::nullopt;
}

void RequireQuietMap(const RangeRecords& records, const std::string& map) {
    if (const auto busy = ChangingRange(records, map))
        throw TableArgumentError("range_busy", DescribeBusy(*busy, map) + "; nothing was changed");
}

bool WantedPart::Fits(const TablePart& held, const StoreId& own_epoch) const noexcept {
    if (held.map != map || held.dims != dims || held.range != range || held.box != box) return false;
    if (epoch && *epoch != own_epoch) return false;
    // A table that was made after the range began has no parent there, also if an
    // earlier table had its name.
    if (held.parent_epoch == StoreId{}) return !importing;
    return !parent_epoch || *parent_epoch == held.parent_epoch;
}

std::map<std::string, WantedPart> PartsOf(const RangeRecords& records) {
    std::map<std::string, WantedPart> parts;
    for (const auto& [id, range] : records.ranges) {
        if (range.state == RangeState::kRetired) {
            for (const auto& end : range.ends) parts.emplace(PartName(end.table, id), PartOf(id, range, end.table));
            continue;
        }
        std::size_t tables = 0U;
        for (const auto& [name, table] : records.tables) {
            if (table.map != range.map) continue;
            ++tables;
            if (range.state == RangeState::kFrozen && EndOf(range.ends, name) == nullptr)
                throw std::invalid_argument("frozen range " + std::to_string(id) + " does not name the end of table '" + name + "'");
            parts.emplace(PartName(name, id), PartOf(id, range, name));
        }
        if (range.state == RangeState::kFrozen && range.ends.size() != tables)
            throw std::invalid_argument("frozen range " + std::to_string(id) + " names a table that its map does not have");
    }
    return parts;
}

TablePart PartOfTable(const WantedPart& wanted, const StoreId& parent) {
    return {.map = wanted.map, .dims = wanted.dims, .range = wanted.range, .box = wanted.box, .parent_epoch = parent};
}

HeldTables ReadHeldTables(const std::filesystem::path& tables) {
    HeldTables held;
    if (std::filesystem::symlink_status(tables).type() == std::filesystem::file_type::not_found) return held;
    RequirePlainPath(tables, true);
    for (const auto& entry : std::filesystem::directory_iterator(tables)) {
        const auto name = entry.path().filename().string();
        // Anything else is not chunkdb's, as when the tables open.
        if (!IsTableDirectoryName(name) || entry.symlink_status().type() != std::filesystem::file_type::directory) continue;
        const auto manifest = ReadStoreManifest(entry.path());
        if (!manifest) throw std::runtime_error("table '" + name + "' has no manifest");
        if (manifest->part)
            held.parts.push_back({name, manifest->store_id, *manifest->part, std::make_shared<const StoreManifest>(*manifest)});
        else held.names.insert(name);
    }
    return held;
}

void CheckHeldTables(const RangeRecords& records, const HeldTables& held) {
    std::map<std::string, WantedPart> wanted;
    try {
        wanted = PartsOf(records);
    } catch (const std::invalid_argument& error) {
        Differs(error.what());
    }
    for (const auto& name : held.names) {
        if (ParsePartName(name)) Differs("'" + name + "' has the name of a part and is none");
        if (records.tables.contains(name)) Differs("another table has the name of the sharded table '" + name + "'");
    }
    for (const auto& part : held.parts) {
        const auto found = wanted.find(part.name);
        if (found == wanted.end()) Differs("no range asks for the part '" + part.name + "'");
        if (!found->second.Fits(part.part, part.epoch)) Differs("the part '" + part.name + "' is that of another range");
        if (part.manifest && records.ranges.at(found->second.range).state != RangeState::kRetired &&
                !records.tables.at(ParsePartName(part.name)->first).definition.Fits(*part.manifest))
            Differs("the part '" + part.name + "' has another definition than its table");
        wanted.erase(found);
    }
    if (!wanted.empty()) Differs("the part '" + wanted.begin()->first + "' is missing");
}

void RequireSameParts(const RangeRecords& before, const RangeRecords& after) {
    if (before.tables != after.tables)
        throw std::invalid_argument("a sharded table comes and goes only together with its parts");
    const auto old_parts = PartsOf(before);
    const auto new_parts = PartsOf(after);
    const bool same = std::ranges::equal(old_parts, new_parts, [](const auto& first, const auto& second) {
        return first.first == second.first && first.second.map == second.second.map &&
            first.second.dims == second.second.dims && first.second.box == second.second.box;
    });
    if (!same) throw std::invalid_argument("a part comes and goes only together with its table directory");
}

void RequireDecidedParts(const RangeRecords& before, const RangeRecords& after, std::span<const ChangeTable> tables) {
    using Action = ChangeTable::Action;
    auto old_parts = PartsOf(before);
    auto new_parts = PartsOf(after);
    for (auto it = old_parts.begin(); it != old_parts.end();) {
        const auto kept = new_parts.find(it->first);
        if (kept == new_parts.end()) {
            ++it;
            continue;
        }
        if (it->second.map != kept->second.map || it->second.dims != kept->second.dims || it->second.box != kept->second.box)
            throw std::invalid_argument("range " + std::to_string(kept->second.range) + " gets another box");
        new_parts.erase(kept);
        it = old_parts.erase(it);
    }
    // The parts that get a new definition, and the schema versions around it.
    std::map<std::string, std::pair<std::uint64_t, std::uint64_t>> altered;
    for (const auto& [name, table] : after.tables) {
        const auto earlier = before.tables.find(name);
        if (earlier == before.tables.end() || earlier->second == table) continue;
        const auto& old = earlier->second;
        if (table.id != old.id || table.map != old.map || table.version != old.version + 1U ||
                table.previous != DefinitionKey(old) || table.created != old.created || table.definition == old.definition)
            throw std::invalid_argument("table '" + name + "' gets a definition that does not follow the one it has");
        if (const auto busy = ChangingRange(after, table.map))
            throw std::invalid_argument("table '" + name + "' changes together with range " + std::to_string(*busy));
        if (table.definition.manifest_bytes() == old.definition.manifest_bytes()) continue;
        for (const auto& [id, range] : after.ranges)
            if (range.map == table.map && range.state != RangeState::kRetired)
                altered.emplace(PartName(name, id), std::pair(old.definition.manifest().schema.version,
                    table.definition.manifest().schema.version));
    }
    // What is left of both goes or comes.
    for (const auto& table : tables) {
        if (table.action == Action::kDrop && old_parts.erase(table.name) == 1U) continue;
        if (table.action == Action::kCreate) {
            const auto made = new_parts.find(table.name);
            if (made != new_parts.end() && made->second.Fits(PartOfTable(made->second, table.parent), table.epoch)) {
                new_parts.erase(made);
                continue;
            }
        }
        if (table.action == Action::kAlter) {
            const auto change = altered.find(table.name);
            if (change != altered.end() && change->second == std::pair(table.schema_before, table.schema_after)) {
                altered.erase(change);
                continue;
            }
        }
        throw std::invalid_argument("no range asks for the change of the part '" + table.name + "'");
    }
    if (!altered.empty()) throw std::invalid_argument("the part '" + altered.begin()->first + "' keeps its old definition");
    if (!old_parts.empty()) throw std::invalid_argument("the part '" + old_parts.begin()->first + "' would stay without its range");
    if (!new_parts.empty()) throw std::invalid_argument("the part '" + new_parts.begin()->first + "' is not made");
}

void RequireHeldParts(const RangeRecords& before, const RangeRecords& after, const HeldTables& held) {
    std::map<std::string_view, const HeldTables::Part*> parts;
    for (const auto& part : held.parts) parts.emplace(part.name, &part);
    const auto old_parts = PartsOf(before);
    for (const auto& [name, wanted] : PartsOf(after)) {
        // The entry itself has the manifest of a new part.
        if (!old_parts.contains(name) || before.ranges.at(wanted.range) == after.ranges.at(wanted.range)) continue;
        const auto part = parts.find(name);
        if (part == parts.end())
            throw RangeStepRefusedError("range_busy", "part '" + name + "' is not here yet; nothing was changed, so try again");
        if (!wanted.Fits(part->second->part, part->second->epoch))
            throw RangeStepRefusedError("range_differs", "range " + std::to_string(wanted.range) + " names another part than '" +
                name + "' of this member");
    }
}

FollowedRanges WithDigest(RangeRecords records) {
    const auto digest = RangeRecordsDigest(records);
    return {digest, std::make_shared<const RangeRecords>(std::move(records))};
}

void FollowRanges(const DirectoryLogEntry& entry, std::uint32_t features, FollowedRanges* ranges) {
    const auto refuse = [](const std::string& detail) {
        throw std::runtime_error("replicated write entry: a change of ranges " + detail);
    };
    std::optional<ChangeEntry> definition;
    RangeEntry change;
    if (IsRangeEntry(entry)) {
        change = DecodeRangeEntry(entry.payload);
    } else if (IsDefinitionEntry(entry)) {
        definition = DecodeChangeEntry(entry.payload);
        if (!definition->ranges) return;
        change = *definition->ranges;
    } else {
        return;
    }
    if ((features & kFeatureRangeParts) == 0U) refuse("comes before the feature range_parts");
    if (change.before != ranges->digest) refuse("does not follow the ranges before it");
    if (ranges->records) {
        auto next = std::make_shared<const RangeRecords>(ApplyRangeEntry(*ranges->records, change, &ranges->digest));
        try {
            if (definition) RequireDecidedParts(*ranges->records, *next, definition->tables);
            else RequireSameParts(*ranges->records, *next);
        } catch (const std::invalid_argument& error) {
            refuse(std::string("does not fit the parts: ") + error.what());
        }
        ranges->records = std::move(next);
    }
    ranges->digest = change.after;
}

RangeRecords AddShardedTable(const RangeRecords& records, const std::string& table, TableRecord record) {
    if (records.tables.contains(table)) throw std::invalid_argument("the cluster has the table '" + table + "' already");
    RequireQuiet(records, record.map);
    auto next = records;
    next.tables.emplace(table, std::move(record));
    CheckRangeRecords(next);
    return next;
}

RangeRecords RemoveShardedTable(const RangeRecords& records, const std::string& table) {
    const auto found = records.tables.find(table);
    if (found == records.tables.end()) throw std::invalid_argument("the cluster has no table '" + table + "'");
    RequireQuiet(records, found->second.map);
    auto next = records;
    NoteDroppedTable(next, found->second.id);
    next.tables.erase(table);
    // A later table of the name does not follow what this one left.
    for (auto& [_, range] : next.ranges) {
        if (range.map != found->second.map || range.state == RangeState::kRetired) continue;
        std::erase_if(range.begins, [&](const RangeEnd& begin) { return begin.table == table; });
    }
    CheckRangeRecords(next);
    return next;
}

std::optional<RangeFile> ReadRangeFile(const std::filesystem::path& root, const StoreId& directory) {
    const auto path = root / kRangesFileName;
    const auto bytes = ReadOptionalRegularFile(path, kMaxRangeFileBytes, "ranges of a cluster");
    if (!bytes) return std::nullopt;
    try {
        auto file = DecodeRangeFile(*bytes);
        if (file.directory != directory) throw std::runtime_error("it belongs to another data directory");
        return file;
    } catch (const std::runtime_error& error) {
        throw std::runtime_error(path.string() + " is damaged: " + error.what());
    }
}

FollowedRanges ReadFollowedRanges(const std::filesystem::path& root, const StoreId& directory) {
    auto file = ReadRangeFile(root, directory);
    return WithDigest(file ? std::move(file->records) : RangeRecords{});
}

void CheckRangeDirectory(const std::filesystem::path& root, const DataDirManifest& manifest) {
    const auto file = ReadRangeFile(root, manifest.data_dir_id);
    if ((manifest.features.incompat & kFeatureRangeParts) == 0U) {
        // An interrupted activation leaves a file without records.
        if (file && file->records.cluster) throw std::runtime_error("the directory has ranges without the feature range_parts");
    } else if (!file) {
        throw std::runtime_error("the directory has the feature range_parts and lacks " + std::string(kRangesFileName));
    }
    CheckHeldTables(file ? file->records : RangeRecords{}, ReadHeldTables(root / "tables"));
}

void CheckRangesOfLog(const std::optional<RangeFile>& file, const ReplicationDirectoryLog& log, std::uint64_t finished) {
    const auto stored = RangeRecordsDigest(file ? file->records : RangeRecords{});
    const auto at = file ? file->applied : DirectoryLogPosition{};
    bool named = at.index <= log.snapshot().entry.position.index;
    if (at.index > log.last().index) throw std::runtime_error("the ranges are ahead of the log");
    for (const auto& entry : log.entries()) {
        const auto digests = RangesDigestsOf(entry);
        if (!digests) continue;
        if (entry.position.index < at.index) continue;
        if (entry.position.index == at.index) {
            if (entry.position != at || digests->after != stored)
                throw std::runtime_error("the ranges differ from those that the log names");
            named = true;
            continue;
        }
        if (entry.position.index <= finished) throw std::runtime_error("the ranges lack an entry that the log has applied");
        if (digests->before != stored) throw std::runtime_error("the next change of the ranges does not follow the stored ones");
        break;
    }
    if (!named) throw std::runtime_error("the ranges name a log entry that does not change them");
}

RangeStore::RangeStore(std::filesystem::path root, const StoreId& directory, bool required)
    : root_(std::move(root)), directory_(directory) {
    CleanupAtomicTmpArtifacts(root_ / kRangesFileName, /*exclusively_owned=*/true);
    Reload(required);
}

bool RangeStore::exists() const {
    const std::lock_guard lock(mutex_);
    return exists_;
}

std::shared_ptr<const RangeRecords> RangeStore::Records() const {
    const std::lock_guard lock(mutex_);
    return published_.records;
}

FollowedRanges RangeStore::Followed() const {
    const std::lock_guard lock(mutex_);
    return published_;
}

DirectoryLogPosition RangeStore::applied() const {
    const std::lock_guard lock(mutex_);
    return applied_;
}

void RangeStore::Create() {
    const std::lock_guard writer(writer_);
    if (!exists()) {
        WriteFile(WithDigest({}), {});
        return;
    }
    SyncFilePath(root_ / kRangesFileName);
    SyncDirectoryPath(root_);
}

void RangeStore::Write(FollowedRanges ranges, DirectoryLogPosition position) {
    const std::lock_guard writer(writer_);
    WriteFile(std::move(ranges), position);
}

void RangeStore::WriteFile(FollowedRanges ranges, DirectoryLogPosition position) {
    RangeFile file;
    file.directory = directory_;
    file.applied = position;
    file.records = *ranges.records;
    const auto bytes = EncodeRangeFile(file);
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RANGES_WRITE_FAIL_ONCE"))
        throw std::runtime_error("injected failure writing the ranges");
    AtomicWrite(root_ / kRangesFileName, bytes, true, true, nullptr, nullptr, false,
        [] { CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RANGES_BEFORE_REPLACE_ONCE"); },
        "CHUNKDB_FAILPOINT_CRASH_RANGES_AFTER_REPLACE_ONCE");
    const std::lock_guard lock(mutex_);
    exists_ = true;
    applied_ = position;
    written_ = std::move(ranges);
}

void RangeStore::PublishLocked(std::shared_ptr<const RangeRoutes> routes) {
    published_ = written_;
    ++changes_;
    routes_version_.store(published_.records->tables.empty() ? 0U : changes_, std::memory_order_release);
    routes_ = std::move(routes);
}

void RangeStore::Publish() {
    const std::lock_guard writer(writer_);
    std::unique_lock lock(mutex_);
    const auto written = written_.records;
    lock.unlock();
    auto routes = std::make_shared<const RangeRoutes>(written);
    lock.lock();
    PublishLocked(std::move(routes));
}

std::shared_ptr<const RangeRoutes> RangeStore::Routes() const {
    const std::lock_guard lock(mutex_);
    return routes_;
}

void RangeStore::Reload(bool required) {
    const std::lock_guard writer(writer_);
    auto file = ReadRangeFile(root_, directory_);
    if (!file && required)
        throw std::runtime_error(std::string(kRangesFileName) + " is missing in " + root_.string() +
            "; replace this member's directory with a copy or a backup");
    if (file) {
        // A crash can have come between the replacement and its sync, and this
        // start does not write the file again.
        SyncFilePath(root_ / kRangesFileName);
        SyncDirectoryPath(root_);
    }
    auto ranges = WithDigest(file ? std::move(file->records) : RangeRecords{});
    auto routes = std::make_shared<const RangeRoutes>(ranges.records);
    const std::lock_guard lock(mutex_);
    exists_ = file.has_value();
    applied_ = file ? file->applied : DirectoryLogPosition{};
    written_ = std::move(ranges);
    PublishLocked(std::move(routes));
}

}  // namespace chunkdb
