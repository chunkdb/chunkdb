#pragma once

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
    };
    std::vector<Part> parts{};
    // The other tables.
    std::set<std::string> names{};
};
[[nodiscard]] HeldTables ReadHeldTables(const std::filesystem::path& tables);
// Throws std::runtime_error unless these are exactly the parts that the records
// ask for, and no other table has the name of a sharded one.
void CheckHeldTables(const RangeRecords& records, const HeldTables& held);

// Both throw std::invalid_argument. The first one is for an entry that changes
// records alone: every part stays, and so do the records of the tables. The
// second one compares the parts that come and go with the tables of an entry.
void RequireSameParts(const RangeRecords& before, const RangeRecords& after);
void RequireDecidedParts(const RangeRecords& before, const RangeRecords& after, std::span<const ChangeTable> tables);

// Throws RangeStepRefusedError unless every range that changes names the parts
// that it ends with by their epochs. `epochs` has those that this member serves,
// by directory name. No member can start again with another epoch.
void RequireNamedParts(const RangeRecords& before, const RangeRecords& after, const std::map<std::string, StoreId>& epochs);

// The records with a new table in a map, and those without a table. A table
// comes and goes only while no range of its map changes: this throws
// RangeStepRefusedError with range_busy, and std::invalid_argument for a table
// that exists or does not exist.
[[nodiscard]] RangeRecords AddShardedTable(const RangeRecords& records, const std::string& table, const std::string& map);
[[nodiscard]] RangeRecords RemoveShardedTable(const RangeRecords& records, const std::string& table);

// Nothing without the file. Throws std::runtime_error for a damaged file and for
// one of another directory.
[[nodiscard]] std::optional<RangeFile> ReadRangeFile(const std::filesystem::path& root, const StoreId& directory);
// Of the records in the file, or of no records without one.
[[nodiscard]] crypto::Sha256Digest StoredRangesDigest(const std::filesystem::path& root, const StoreId& directory);
// Checks the file of a directory that no server uses against its manifest and
// its tables. Throws std::runtime_error.
void CheckRangeDirectory(const std::filesystem::path& root, const DataDirManifest& manifest);
// Checks the file against the entries that the log still has. Those through
// `finished` are applied, and later ones can be. Throws std::runtime_error.
void CheckRangesOfLog(const std::optional<RangeFile>& file, const ReplicationDirectoryLog& log, std::uint64_t finished);

// The file of a running member. One thread at a time writes it, in the order of
// the log. Any thread reads the records.
class RangeStore {
  public:
    // `required` says that the directory has range_parts, and then the file must
    // exist. Throws std::runtime_error.
    RangeStore(std::filesystem::path root, const StoreId& directory, bool required);

    // Whether the directory has the file. It comes with range_parts.
    [[nodiscard]] bool exists() const;
    // Never null.
    [[nodiscard]] std::shared_ptr<const RangeRecords> Records() const;
    // The last log entry that changed the records.
    [[nodiscard]] DirectoryLogPosition applied() const;

    // Makes a file without records unless there is one. Durable afterwards.
    void Create();
    // Replaces the file, durably. Readers keep the earlier records until Publish.
    // After an exception the file can be either one, and only a restart may go on.
    void Write(const RangeRecords& records, DirectoryLogPosition position);
    void Publish();
    // Reads the file again after an installed directory replaced it.
    void Reload(bool required);

  private:
    const std::filesystem::path root_;
    const StoreId directory_;
    mutable std::mutex mutex_;
    bool exists_ = false;
    DirectoryLogPosition applied_{};
    std::shared_ptr<const RangeRecords> written_;
    std::shared_ptr<const RangeRecords> records_;
};

}  // namespace chunkdb
