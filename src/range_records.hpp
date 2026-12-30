#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/types.hpp"
#include "crypto.hpp"
#include "range_map.hpp"
#include "replication_log_entry.hpp"
#include "shared_definition.hpp"

namespace chunkdb {

// What a replication group knows about the ranges of a cluster, as the file
// `chunkdb.ranges` and as the log entries that change it. Nothing here reads or
// writes a file (docs/storage-format/ranges.md).
using RangeChangeId = std::uint64_t;
inline constexpr std::size_t kMaxClusterGroups = 256U;
inline constexpr std::size_t kMaxRangeMaps = 64U;
inline constexpr std::size_t kMaxMapTables = 64U;
inline constexpr std::size_t kMaxDroppedTables = 1024U;
inline constexpr std::size_t kMaxUnknownTables = 128U;
// A part has the name of its table, a dot and 16 digits, in at most 64 bytes.
inline constexpr std::size_t kMaxShardedTableName = 47U;
inline constexpr std::size_t kMaxLocalRanges = 16384U;
// Two for each group.
inline constexpr std::size_t kMaxRangeChanges = 512U;
inline constexpr std::size_t kMaxUnknownRangeRecords = 65536U;
inline constexpr std::size_t kMaxRangeFileBytes = 64U * 1024U * 1024U;
// Without the header and the checksum. Records that have a digest fit the file.
inline constexpr std::size_t kMaxRangeRecordsBytes = kMaxRangeFileBytes - 44U;

// An optional field of a later version. A member that does not know the type
// keeps the bytes, because it writes the whole record again.
struct RangeExtension {
    std::uint16_t type = 0U;
    std::vector<std::uint8_t> bytes{};
    friend bool operator==(const RangeExtension&, const RangeExtension&) = default;
};
// In ascending type order.
using RangeExtensions = std::vector<RangeExtension>;

struct ClusterRecord {
    StoreId id{};
    // The group whose log has the maps.
    StoreId map_group{};
    // The group that these records belong to. A restored directory gets another
    // group ID, so it owns nothing until this record changes.
    StoreId group{};
    // Counts published changes. Only on the map group, 0 on the others.
    std::uint64_t version = 0U;
    // On the map group the last IDs that were given out. On another one the highest
    // that it took part in, which shows a map group that was put back.
    RangeId last_range = 0U;
    RangeChangeId last_change = 0U;
    // The number of the last confirmation that this group got from the map group after
    // all of its members had restarted (range_change.hpp).
    std::uint64_t life = 0U;
    // The last change ID of the map group at that confirmation. Every change up to it that
    // a copy of this group could still begin is over.
    RangeChangeId settled = 0U;
    // Of the map group: rises when all of its own members restarted. Another group has the
    // highest one that it was told, and takes no plan of an earlier one.
    std::uint64_t map_life = 0U;
    RangeExtensions extensions{};
    friend bool operator==(const ClusterRecord&, const ClusterRecord&) = default;
};

// The map group has all groups. Another group has those that it moves ranges to
// or from, so that it can name their endpoints.
struct GroupRecord {
    std::string name{};
    std::vector<std::string> endpoints{};
    // On the map group: the last life that it gave to the group. What the group said in
    // an earlier one counts for nothing.
    std::uint64_t life = 0U;
    RangeExtensions extensions{};
    friend bool operator==(const GroupRecord&, const GroupRecord&) = default;
};

struct MapRecord {
    RangeMap map;
    RangeExtensions extensions{};
    friend bool operator==(const MapRecord&, const MapRecord&) = default;
};

// A sharded table. Every group of the cluster has the record, also without a range of
// its map, so a part that a group makes or gets later has the definition from here.
struct TableRecord {
    std::string map{};
    // Drawn once for the table and the same in every group. A later table of the name
    // has another one.
    StoreId id{};
    // Rises by one with each change of the definition.
    std::uint64_t version = 1U;
    // DefinitionKey of the version before, or zero for the first one, and SHA-256 of the
    // statement that made this version from it, so that its repeat is known.
    StoreId previous{};
    crypto::Sha256Digest change{};
    // The digest of the first definition, by which a repeat of CREATE TABLE is known.
    crypto::Sha256Digest created{};
    SharedDefinition definition{};
    RangeExtensions extensions{};
    friend bool operator==(const TableRecord&, const TableRecord&) = default;
};

// What a statement names after AT DEFINITION: 16 bytes of a digest over the number and
// the content of the definition. Two groups with the same key have the same table with
// the same columns, options, indexes and slots.
[[nodiscard]] StoreId DefinitionKey(const TableRecord& table);

// An open split or move. One target takes the whole box, two divide it.
struct RangePlan {
    std::string map{};
    std::uint8_t dims = 2U;
    RangePart source{};
    std::vector<RangePart> targets{};
    // The map_life of the map group.
    std::uint64_t life = 0U;
    RangeExtensions extensions{};
    friend bool operator==(const RangePlan&, const RangePlan&) = default;
};

// The last revision of a table in one range.
struct RangeEnd {
    std::string table{};
    // Of the part in the range that ends.
    StoreId epoch{};
    std::uint64_t revision = 0U;
    friend bool operator==(const RangeEnd&, const RangeEnd&) = default;
};

enum class RangeState : std::uint8_t {
    // A copy of another range. It answers nothing.
    kImporting = 1U,
    kServing = 2U,
    // Reads go on, writes wait.
    kFrozen = 3U,
    // Handed over for good. The record tells clients where to go.
    kRetired = 4U,
};

// A range that this group has or had. Its box never changes.
struct LocalRange {
    std::string map{};
    std::uint8_t dims = 2U;
    RangeBox box{};
    RangeState state = RangeState::kServing;
    // The last change that this range took part in, finished or not. It only
    // rises, so an old request cannot open a change again.
    RangeChangeId change = 0U;
    // The last freeze of this range. While it is imported, the freeze of its
    // source for which everything is here. It only rises.
    std::uint64_t freeze = 0U;
    // Where the range came from, or zero for the first range of a map.
    RangeId parent = 0U;
    StoreId parent_group{};
    // Where the parent ended, in ascending table order.
    std::vector<RangeEnd> begins{};
    // Where this range ends, while it is frozen or retired.
    std::vector<RangeEnd> ends{};
    // The targets of the open change, or of the one that retired the range.
    std::vector<RangePart> successors{};
    // Of a retired range: the map names the successors, and the data is gone.
    bool published = false;
    bool dropped = false;
    // The map group did not confirm the range, or not yet. It answers nothing, keeps its
    // data, and a later confirmation can bring it back.
    bool detached = false;
    // The change that this group decided to end after a restart. Its targets give up their
    // copies then, and only one that serves already can still take the range.
    RangeChangeId ending = 0U;
    // Of an imported range: the life of the source when the import began.
    std::uint64_t source_life = 0U;
    RangeExtensions extensions{};

    [[nodiscard]] bool writable() const noexcept { return state == RangeState::kServing && !detached; }
    [[nodiscard]] bool readable() const noexcept {
        return (state == RangeState::kServing || state == RangeState::kFrozen) && !detached;
    }
    // Whether a change of this range has begun and is not decided yet.
    [[nodiscard]] bool changing() const noexcept { return readable() && !successors.empty(); }
    friend bool operator==(const LocalRange&, const LocalRange&) = default;
};

struct RangeRecords {
    // Without a cluster there is no other record.
    std::optional<ClusterRecord> cluster{};
    std::map<StoreId, GroupRecord> groups{};
    std::map<std::string, MapRecord> maps{};
    std::map<std::string, TableRecord> tables{};
    std::map<RangeChangeId, RangePlan> changes{};
    std::map<RangeId, LocalRange> ranges{};
    // The IDs of tables that were dropped, the oldest first, so that a late CREATE does
    // not bring one back.
    std::vector<StoreId> dropped_tables{};
    // The same for IDs that a DROP named and this group never had. They have a list of
    // their own, or anyone could push out the ones above.
    std::vector<StoreId> unknown_tables{};
    // Records of a later version that a member may ignore, by type and key.
    std::map<std::pair<std::uint16_t, std::vector<std::uint8_t>>, std::vector<std::uint8_t>> unknown{};
    friend bool operator==(const RangeRecords&, const RangeRecords&) = default;
};

// Remember the ID, in place of the oldest one of a full list.
void NoteDroppedTable(RangeRecords& records, const StoreId& table);
void NoteUnknownTable(RangeRecords& records, const StoreId& table);
// Whether the ID is in one of the two lists, so that no table gets it.
[[nodiscard]] bool WasDropped(const RangeRecords& records, const StoreId& table);
// Throws std::invalid_argument unless a group can have these records together.
void CheckRangeRecords(const RangeRecords& records);
// SHA-256 of the encoded records, with each definition by its digest. It is the same
// on every member of a group.
[[nodiscard]] crypto::Sha256Digest RangeRecordsDigest(const RangeRecords& records);

struct RangeFile {
    // Of this member. An installed copy gets the ID of its new directory.
    StoreId directory{};
    // The last log entry that changed the records.
    DirectoryLogPosition applied{};
    RangeRecords records{};
    friend bool operator==(const RangeFile&, const RangeFile&) = default;
};

// Encoding throws std::invalid_argument for a value that a reader would refuse.
// Decoding throws std::runtime_error.
[[nodiscard]] std::vector<std::uint8_t> EncodeRangeFile(const RangeFile& file);
[[nodiscard]] RangeFile DecodeRangeFile(std::span<const std::uint8_t> bytes);

// One encoded record. Without a body the entry removes the record.
struct RangeRecordImage {
    std::uint16_t type = 0U;
    // A member that does not know the type must not go on.
    bool required = true;
    std::vector<std::uint8_t> key{};
    std::optional<std::vector<std::uint8_t>> body{};
    friend bool operator==(const RangeRecordImage&, const RangeRecordImage&) = default;
};

// The log entry `CKMR`: the changed records, complete.
struct RangeEntry {
    crypto::Sha256Digest before{};
    crypto::Sha256Digest after{};
    // In ascending order of type and key.
    std::vector<RangeRecordImage> records{};
    friend bool operator==(const RangeEntry&, const RangeEntry&) = default;
};

// Throws std::invalid_argument if nothing changes. `known` is the digest of the
// records before, for a caller that has it.
[[nodiscard]] RangeEntry MakeRangeEntry(const RangeRecords& before, const RangeRecords& after,
    const crypto::Sha256Digest* known = nullptr);
// The records after the entry, also if they have it already: a stop between the
// file and the applied position repeats the entry. Throws std::runtime_error
// for any other records. `known` is their digest, for a caller that has it.
[[nodiscard]] RangeRecords ApplyRangeEntry(const RangeRecords& records, const RangeEntry& entry,
    const crypto::Sha256Digest* known = nullptr);

[[nodiscard]] std::vector<std::uint8_t> EncodeRangeEntry(const RangeEntry& entry);
// Skips sections that their writer marked as optional. The bytes stay in the
// log.
[[nodiscard]] RangeEntry DecodeRangeEntry(std::span<const std::uint8_t> payload);
[[nodiscard]] bool IsRangeEntry(const DirectoryLogEntry& entry) noexcept;
// The sharded tables whose records the entry adds, changes or removes, whether it has
// one, and those that it removes.
[[nodiscard]] std::vector<std::string> ChangedTables(const RangeEntry& entry);
[[nodiscard]] bool ChangesTables(const RangeEntry& entry) noexcept;
[[nodiscard]] std::vector<std::string> RemovedTables(const RangeEntry& entry);
// The new record of a table that the entry adds or changes, or nothing.
[[nodiscard]] std::optional<TableRecord> TableAfter(const RangeEntry& entry, const std::string& table);

struct ImportChunk {
    ChunkCoord coord{};
    std::uint64_t revision = 0U;
    std::uint64_t commit_time_ms = 0U;
    // One complete native WAL frame. Empty for a deleted chunk.
    std::vector<std::uint8_t> frame{};
    friend bool operator==(const ImportChunk&, const ImportChunk&) = default;
};

// The log entry `CKMI`: a piece of the copy of one part.
struct RangeImportEntry {
    RangeChangeId change = 0U;
    // Of the new part.
    StoreId epoch{};
    // The revision where the copy of the source was cut. Pieces of one part can
    // have different cuts, and the target then follows from the lowest one.
    std::uint64_t cut = 0U;
    // In ascending coordinate order, above those of the preceding piece.
    std::vector<ImportChunk> chunks{};
    // Only in the last piece: deletions below this revision are forgotten.
    std::optional<std::uint64_t> deletion_floor{};
    friend bool operator==(const RangeImportEntry&, const RangeImportEntry&) = default;
};

[[nodiscard]] std::vector<std::uint8_t> EncodeRangeImportEntry(const RangeImportEntry& entry);
[[nodiscard]] RangeImportEntry DecodeRangeImportEntry(std::span<const std::uint8_t> payload);
[[nodiscard]] bool IsRangeImportEntry(const DirectoryLogEntry& entry) noexcept;

}  // namespace chunkdb
