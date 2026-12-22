#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "commit_group_format.hpp"

namespace chunkdb {

struct DirectoryLogEntry;

// The complete effect of one committed write in the replication directory
// log (docs/storage-format/replication-log.md). Every member, the leader
// included, applies the same bytes. A new kind of change adds a section or
// its own magic.
inline constexpr std::size_t kMaxWriteEntryBytes = 20U * 1024U * 1024U;
inline constexpr std::size_t kMaxWriteEntryTables = 512U;

struct WriteEntryChunk {
    ChunkCoord coord{};
    // The frame applies only onto exactly this revision. 0 stands for a
    // chunk without content, whatever deletion it remembers.
    std::uint64_t before_revision = 0U;
    // One complete native WAL frame, without a file header.
    std::vector<std::uint8_t> frame{};
    friend bool operator==(const WriteEntryChunk&, const WriteEntryChunk&) = default;
};

struct WriteEntryTable {
    StoreId epoch{};
    std::string name{};
    // 0 for a table the commit names in its reply but did not change.
    std::uint64_t revision = 0U;
    std::uint64_t commit_time_ms = 0U;
    std::vector<WriteEntryChunk> chunks{};
    friend bool operator==(const WriteEntryTable&, const WriteEntryTable&) = default;
};

struct WriteEntry {
    // 0 for a write to one table without an ID.
    std::uint64_t txn = 0U;
    std::uint64_t created_ms = 0U;
    std::string user{};
    std::optional<CommitRequestBinding> request{};
    // In ascending epoch order, chunks in ascending coordinate order.
    std::vector<WriteEntryTable> tables{};
    friend bool operator==(const WriteEntry&, const WriteEntry&) = default;
};

// Throws std::invalid_argument for an entry that a member would refuse.
[[nodiscard]] std::vector<std::uint8_t> EncodeWriteEntry(const WriteEntry& entry);
// Throws std::runtime_error for anything EncodeWriteEntry does not write,
// except for sections that their writer marked as optional.
[[nodiscard]] WriteEntry DecodeWriteEntry(std::span<const std::uint8_t> payload);
[[nodiscard]] bool IsWriteEntry(const DirectoryLogEntry& entry) noexcept;

// A change of what a table remembers about its deleted chunks. No write
// carries one, because it changes no content.
inline constexpr std::size_t kMaxCollectedChunks = 1024U;

struct CollectedChunk {
    ChunkCoord coord{};
    // The deletion that the tombstone keeps.
    std::uint64_t version = 0U;
    std::uint64_t commit_time_ms = 0U;
    friend bool operator==(const CollectedChunk&, const CollectedChunk&) = default;
};

struct MaintenanceEntry {
    StoreId epoch{};
    std::string name{};
    // Of the compaction, or of the first collected chunk. Every further chunk
    // takes the next revision.
    std::uint64_t revision = 0U;
    // COMPACT TOMBSTONES drops the tombstones below this revision. 0 for a
    // collection, which has chunks in ascending coordinate order.
    std::uint64_t before = 0U;
    std::vector<CollectedChunk> chunks{};
    [[nodiscard]] std::uint64_t last_revision() const noexcept {
        return revision + (chunks.empty() ? 0U : chunks.size() - 1U);
    }
    friend bool operator==(const MaintenanceEntry&, const MaintenanceEntry&) = default;
};

[[nodiscard]] std::vector<std::uint8_t> EncodeMaintenanceEntry(const MaintenanceEntry& entry);
[[nodiscard]] MaintenanceEntry DecodeMaintenanceEntry(std::span<const std::uint8_t> payload);
[[nodiscard]] bool IsMaintenanceEntry(const DirectoryLogEntry& entry) noexcept;

// The decided effect of CREATE TABLE, ALTER TABLE or DROP TABLE. Every member
// makes the change by itself, so no entry names a file.
struct DefinitionEntry {
    enum class Action : std::uint16_t { kCreate = 1U, kAlter = 2U, kDrop = 3U };
    Action action = Action::kCreate;
    StoreId epoch{};
    std::string name{};
    // Of an ALTER in the table's feed. A DROP has a version floor for the next
    // table of the name, above every version of this one. 0 for a CREATE.
    std::uint64_t revision = 0U;
    // The schema versions around an ALTER. They are equal when it changes only
    // options.
    std::uint64_t schema_before = 0U;
    std::uint64_t schema_after = 0U;
    // The resulting table manifest, empty for a DROP. An ALTER takes only its
    // columns and options.
    std::vector<std::uint8_t> manifest{};
    friend bool operator==(const DefinitionEntry&, const DefinitionEntry&) = default;
};

[[nodiscard]] std::vector<std::uint8_t> EncodeDefinitionEntry(const DefinitionEntry& entry);
[[nodiscard]] DefinitionEntry DecodeDefinitionEntry(std::span<const std::uint8_t> payload);
[[nodiscard]] bool IsDefinitionEntry(const DirectoryLogEntry& entry) noexcept;

// Any of the three kinds. Only members with synchronous writes have them.
[[nodiscard]] inline bool IsTableEntry(const DirectoryLogEntry& entry) noexcept {
    return IsWriteEntry(entry) || IsMaintenanceEntry(entry) || IsDefinitionEntry(entry);
}
// Throws for a table entry that this version cannot apply.
void CheckTableEntry(const DirectoryLogEntry& entry);

}  // namespace chunkdb
