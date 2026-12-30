#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"
#include "range_records.hpp"
#include "replication_log_entry.hpp"
#include "table_part.hpp"

namespace chunkdb {

struct ChangeTable;
struct DataDirManifest;
struct DirectoryLogEntry;
class RangeRoutes;
class ReplicationDirectoryLog;

// The ranges that a member keeps in chunkdb.ranges, and the table directories
// that belong to them (docs/storage-format/ranges.md).
//
// A part comes or goes only with the record that asks for it, in one log entry.
// So after every entry the directories are exactly those that the records name.
inline constexpr std::string_view kRangesFileName = "chunkdb.ranges";
// The leader adds no part beyond this. A directory that has more still opens.
inline constexpr std::size_t kMaxGroupParts = 1024U;

// A part that the records of a group ask for.
struct WantedPart {
    std::string map{};
    std::uint8_t dims = 2U;
    RangeId range = 0U;
    RangeBox box{};
    // The epoch of the directory, where its range names it.
    std::optional<StoreId> epoch{};
    // Where the parent of the range ended, if it names this table.
    std::optional<StoreId> parent_epoch{};
    bool importing = false;
    // Whether a directory with this epoch is that part.
    [[nodiscard]] bool Fits(const TablePart& part, const StoreId& own_epoch) const noexcept;
};
// By directory name: one for each table of the map in each range that this group
// has, except in a retired range, which keeps the tables that it ended with
// until its data is dropped. Throws std::invalid_argument if a frozen range does
// not name the end of each of its tables.
[[nodiscard]] std::map<std::string, WantedPart> PartsOf(const RangeRecords& records);

// The table directories of a data directory.
struct HeldTables {
    struct Part {
        std::string name{};
        StoreId epoch{};
        TablePart part{};
        // Read from the directory, to be compared with the definition of the table.
        std::shared_ptr<const StoreManifest> manifest{};
    };
    std::vector<Part> parts{};
    // The other tables.
    std::set<std::string> names{};
};
// What the manifest of a new part has for it. `parent` is the epoch of the part that it
// is a copy of, or zero.
[[nodiscard]] TablePart PartOfTable(const WantedPart& wanted, const StoreId& parent);
[[nodiscard]] HeldTables ReadHeldTables(const std::filesystem::path& tables);
// Throws std::runtime_error unless these are exactly the parts that the records
// ask for, no other table has the name of a sharded one, and each part with a
// manifest here has the definition of its table. The part of a range that ended keeps
// the one that it had then.
void CheckHeldTables(const RangeRecords& records, const HeldTables& held);

// Both throw std::invalid_argument. The first one is for an entry that changes
// records alone: every part stays, and so do the records of the tables. The
// second one compares the parts that come, go and change with the tables of an entry.
// A new definition is in every part of the table that can serve, and comes only while
// no range of its map changes.
void RequireSameParts(const RangeRecords& before, const RangeRecords& after);
void RequireDecidedParts(const RangeRecords& before, const RangeRecords& after, std::span<const ChangeTable> tables);

// Throws RangeStepRefusedError unless the parts that stay fit every range that
// changes: a range names its parts and their parents by epoch, and no member could
// start again with another one. `held` has the parts that this member serves.
void RequireHeldParts(const RangeRecords& before, const RangeRecords& after, const HeldTables& held);

// The range records after an entry of the log, applied here or not.
struct FollowedRanges {
    crypto::Sha256Digest digest{};
    // Null where only the digest is known.
    std::shared_ptr<const RangeRecords> records{};
};
[[nodiscard]] FollowedRanges WithDigest(RangeRecords records);
// Moves them behind an entry. A member calls this before it stores the entry, so it
// throws std::runtime_error for one that it could not apply: a change without the
// feature range_parts in `features`, the bits of the directory by then, one that
// does not follow the records, and one whose parts are not those that its records
// ask for.
void FollowRanges(const DirectoryLogEntry& entry, std::uint32_t features, FollowedRanges* ranges);

// A range of the map that is being split or moved, or nothing. A definition waits
// for the end of such a change, because this range, its copies or a range that takes
// its place could later serve without it.
[[nodiscard]] std::optional<RangeId> ChangingRange(const RangeRecords& records, const std::string& map);
// Throws TableArgumentError with range_busy for such a range.
void RequireQuietMap(const RangeRecords& records, const std::string& map);

// The records with a new table in a map, and those without a table. A table
// comes and goes only while no range of its map changes: this throws
// RangeStepRefusedError with range_busy, and std::invalid_argument for a table
// that exists or does not exist. A range that ended keeps its part of a table that
// goes until its own data goes, so one entry has room for the drop of any table.
[[nodiscard]] RangeRecords AddShardedTable(const RangeRecords& records, const std::string& table, TableRecord record);
[[nodiscard]] RangeRecords RemoveShardedTable(const RangeRecords& records, const std::string& table);

// Nothing without the file. Throws std::runtime_error for a damaged file and for
// one of another directory.
[[nodiscard]] std::optional<RangeFile> ReadRangeFile(const std::filesystem::path& root, const StoreId& directory);
// The records in the file, or no records without one.
[[nodiscard]] FollowedRanges ReadFollowedRanges(const std::filesystem::path& root, const StoreId& directory);
// Checks the file of a directory that no server uses against its manifest and
// its tables. Throws std::runtime_error.
void CheckRangeDirectory(const std::filesystem::path& root, const DataDirManifest& manifest);
// Checks the file against the entries that the log still has. Those through
// `finished` are applied, and later ones can be. Throws std::runtime_error.
void CheckRangesOfLog(const std::optional<RangeFile>& file, const ReplicationDirectoryLog& log, std::uint64_t finished);

// The file of a running member. The entries of the log write it in their order.
// Any thread reads the records.
class RangeStore {
  public:
    // `required` says that the directory has range_parts, and then the file must
    // exist. Throws std::runtime_error.
    RangeStore(std::filesystem::path root, const StoreId& directory, bool required);

    // Whether the directory has the file. It comes with range_parts.
    [[nodiscard]] bool exists() const;
    // Never null.
    [[nodiscard]] std::shared_ptr<const RangeRecords> Records() const;
    // The same with their digest.
    [[nodiscard]] FollowedRanges Followed() const;
    // The last log entry that changed the records.
    [[nodiscard]] DirectoryLogPosition applied() const;
    // The published records as statements use them, and a number that changes with
    // them. It is 0 while the records have no sharded table.
    [[nodiscard]] std::shared_ptr<const RangeRoutes> Routes() const;
    [[nodiscard]] std::uint64_t routes_version() const noexcept { return routes_version_.load(std::memory_order_acquire); }

    // Makes a file without records unless there is one, and never replaces one.
    // Durable afterwards.
    void Create();
    // Replaces the file, durably. Readers keep the earlier records until Publish.
    // After an exception the file can be either one, and only a restart may go on.
    void Write(FollowedRanges ranges, DirectoryLogPosition position);
    void Publish();
    // Reads the file again after an installed directory replaced it.
    void Reload(bool required);

  private:
    // Both under writer_, the second one also under mutex_.
    void WriteFile(FollowedRanges ranges, DirectoryLogPosition position);
    void PublishLocked(std::shared_ptr<const RangeRoutes> routes);

    const std::filesystem::path root_;
    const StoreId directory_;
    // Held from the look at the file to its replacement. Before mutex_.
    std::mutex writer_;
    mutable std::mutex mutex_;
    bool exists_ = false;
    DirectoryLogPosition applied_{};
    FollowedRanges written_;
    FollowedRanges published_;
    std::shared_ptr<const RangeRoutes> routes_;
    std::uint64_t changes_ = 0U;
    std::atomic<std::uint64_t> routes_version_{0U};
};

}  // namespace chunkdb
