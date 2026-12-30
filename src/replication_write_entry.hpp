#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/types.hpp"
#include "commit_group_format.hpp"
#include "crypto.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "range_records.hpp"

namespace chunkdb {

struct DirectoryLogEntry;
struct MigrationRecord;
struct UsersPatch;

// The complete effect of one committed write in the replication directory
// log (docs/storage-format/replication-log.md). Every member, the leader
// included, applies the same bytes. A new kind of change adds a section or
// its own magic.
//
// The set of kinds and sections that this version can store and apply. A new
// one raises the number, and a leader writes it only once every voter has
// reported that number (ReplicationElection::EveryVoterKnows).
inline constexpr std::uint64_t kReplicationEntryVersion = 1U;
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

// The decided effect of one change of definitions: tables, names, slots,
// users, a migration and features, all applied together. A statement has one
// entry, because a crash between two would leave half of it. Every member
// makes the change by itself, so no entry names a file.
inline constexpr std::size_t kMaxChangeTables = 64U;
inline constexpr std::size_t kMaxChangeSlots = 64U;
// What an ALTER takes from its manifest.
inline constexpr std::uint16_t kChangeColumns = 1U;  // Columns, checks and options.
inline constexpr std::uint16_t kChangeIndexes = 2U;

struct ChangeTable {
    enum class Action : std::uint16_t { kCreate = 1U, kAlter = 2U, kDrop = 3U };
    Action action = Action::kCreate;
    // Of an ALTER, 0 for the others.
    std::uint16_t aspects = 0U;
    StoreId epoch{};
    std::string name{};
    // Of an ALTER in the table's feed, 0 for the others. An ALTER takes one revision
    // for each schema version that it adds, and this is the last one.
    std::uint64_t revision = 0U;
    // The schema versions around an ALTER, 0 for the others. They are equal
    // when only options or indexes change.
    std::uint64_t schema_before = 0U;
    std::uint64_t schema_after = 0U;
    // The resulting table manifest. Empty for a DROP, and for a part of a sharded
    // table, whose definition is in the range records after the entry.
    std::vector<std::uint8_t> manifest{};
    // Of a new part: the epoch of the part that it is a copy of, or zero.
    StoreId parent{};
    friend bool operator==(const ChangeTable&, const ChangeTable&) = default;
};

// Two of them exchange their names.
struct ChangeName {
    StoreId epoch{};
    std::string old_name{};
    std::string new_name{};
    friend bool operator==(const ChangeName&, const ChangeName&) = default;
};

struct ChangeSlot {
    enum class Action : std::uint16_t { kCreate = 1U, kDrop = 2U, kOwner = 3U };
    Action action = Action::kCreate;
    StoreId epoch{};
    std::string name{};
    // The table revision that the change takes, or 0. A new slot starts there.
    std::uint64_t position = 0U;
    // A chunkdb.slots image with this slot alone, because its header says how
    // to read the record. Empty for a drop.
    std::vector<std::uint8_t> record{};
    friend bool operator==(const ChangeSlot&, const ChangeSlot&) = default;
};

struct ChangeUser {
    std::string name{};
    // The complete record as it follows the name in chunkdb.users. None
    // removes the user.
    std::optional<std::vector<std::uint8_t>> record{};
    friend bool operator==(const ChangeUser&, const ChangeUser&) = default;
};

struct ChangeUsers {
    // Of chunkdb.users around the change.
    crypto::Sha256Digest before{};
    crypto::Sha256Digest after{};
    std::vector<ChangeUser> users{};
    friend bool operator==(const ChangeUsers&, const ChangeUsers&) = default;
};

struct ChangeMigration {
    // Records in the ledger before this one. Another count is another ledger.
    std::uint32_t ledger_count = 0U;
    std::uint64_t applied_ms = 0U;
    std::string name{};
    std::string user{};
    std::string statement{};
    friend bool operator==(const ChangeMigration&, const ChangeMigration&) = default;
};

struct ChangeEntry {
    std::uint64_t created_ms = 0U;
    // For the next table of a name that a DROP or a move leaves, above every
    // version of the table that had it. 0 for none.
    std::uint64_t version_floor = 0U;
    std::string user{};
    // Tables and names in ascending epoch order, slots by epoch and name,
    // users by name.
    std::vector<ChangeTable> tables{};
    std::vector<ChangeName> names{};
    std::vector<ChangeSlot> slots{};
    std::optional<ChangeUsers> users{};
    std::optional<ChangeMigration> migration{};
    // Incompatible feature bits to set, 0 for none.
    std::uint32_t features = 0U;
    // The change of the range records. The tables of this entry are then all parts of
    // sharded tables: they come or go with their ranges or tables, or they get the new
    // definition that the records have.
    std::optional<RangeEntry> ranges{};
    friend bool operator==(const ChangeEntry&, const ChangeEntry&) = default;
};

// The features that an entry can set. A group has chunk_model, commit_groups,
// catalog_revision and quorum_failover from its start, because it could not
// work without them. It never gets the shared durability log and the archive.
inline constexpr std::uint32_t kReplicatedFeatures = kFeatureFeedSlots | kFeatureMigrations | kFeatureTableLineage |
    kFeatureSlotFilters | kFeatureActivation | kFeatureSlotPartitions | kFeatureMessages | kFeatureSecondaryIndexes |
    kFeatureWriteTags | kFeatureCatalogApply | kFeatureRangeParts;

// They throw as the functions of a write entry do.
[[nodiscard]] std::vector<std::uint8_t> EncodeChangeEntry(const ChangeEntry& entry);
[[nodiscard]] ChangeEntry DecodeChangeEntry(std::span<const std::uint8_t> payload);
// The part of an entry for a change of users (users.hpp), and back.
[[nodiscard]] ChangeUsers MakeChangeUsers(UsersPatch patch);
[[nodiscard]] UsersPatch UsersPatchOf(const ChangeUsers& change);
// The part for the record of a migration (migrations_records.hpp) that follows
// `ledger_count` others, and back.
[[nodiscard]] ChangeMigration MakeChangeMigration(std::size_t ledger_count, const MigrationRecord& record);
[[nodiscard]] MigrationRecord RecordOf(const ChangeMigration& change);

// The `record` of a ChangeSlot. Its positions are 0, because the slot starts at
// the position of the change. A change of the owner has only the name and that.
[[nodiscard]] std::vector<std::uint8_t> EncodeSlotRecord(const StoreId& epoch, std::uint8_t dims, FeedSlotRecord slot);
// Nothing for a drop. Throws std::runtime_error for a record that this version
// cannot apply.
[[nodiscard]] std::optional<FeedSlotRecord> DecodeSlotRecord(const ChangeSlot& slot);

// The digests of chunkdb.users around an entry that changes users. Nothing for
// every other entry.
struct UsersDigests {
    crypto::Sha256Digest before{};
    crypto::Sha256Digest after{};
};
[[nodiscard]] std::optional<UsersDigests> UsersDigestsOf(const DirectoryLogEntry& entry);
// Moves the digest that the log reached before an entry to the one after it.
// Throws std::runtime_error if the entry changes other users than those.
void FollowUsers(const DirectoryLogEntry& entry, crypto::Sha256Digest* users);
// The digests of the range records around an entry that changes them, alone or
// with their parts. Nothing for every other entry.
struct RangesDigests {
    crypto::Sha256Digest before{};
    crypto::Sha256Digest after{};
};
[[nodiscard]] std::optional<RangesDigests> RangesDigestsOf(const DirectoryLogEntry& entry);
// The feature bits that an entry sets, 0 for every other entry.
[[nodiscard]] std::uint32_t FeaturesOf(const DirectoryLogEntry& entry);
// The lowest kReplicationEntryVersion of a program that can store the entry, an
// election record included. A program below it cannot read a log with that entry.
[[nodiscard]] std::uint64_t EntryVersionOf(const DirectoryLogEntry& entry);

// Throws std::runtime_error for a part that this version cannot apply. A
// member that applied only the parts it knows would differ from the rest.
void RequireApplicable(const ChangeEntry& entry);
// Any change entry.
[[nodiscard]] bool IsDefinitionEntry(const DirectoryLogEntry& entry) noexcept;

// The tables that an entry changes as a whole. Such an entry runs alone, but
// entries of other tables go on beside it.
struct ChangeScope {
    // Every table of the directory, as for a feature that tables have too.
    // `tables` is empty then.
    bool all = false;
    // Empty also for a change that touches no table.
    std::set<StoreId> tables{};
    [[nodiscard]] bool Contains(const StoreId& epoch) const { return all || tables.contains(epoch); }
};
[[nodiscard]] ChangeScope ScopeOf(const ChangeEntry& entry);
// Of any change entry and of a compaction. Nothing for the other entries.
[[nodiscard]] std::optional<ChangeScope> ScopeOfChange(const DirectoryLogEntry& entry);

// Positions that slots reached. Members keep the higher one.
inline constexpr std::size_t kMaxSlotProgressBytes = 64U * 1024U;
inline constexpr std::uint16_t kWholeSlot = 0xffffU;

struct SlotProgress {
    std::string slot{};
    std::uint16_t partition = kWholeSlot;
    // The whole slot is lost by its size limit.
    bool lost = false;
    // 0 only for a lost slot.
    std::uint64_t position = 0U;
    friend bool operator==(const SlotProgress&, const SlotProgress&) = default;
};

struct SlotProgressTable {
    StoreId epoch{};
    std::string name{};
    // In ascending order of slot and partition.
    std::vector<SlotProgress> positions{};
    friend bool operator==(const SlotProgressTable&, const SlotProgressTable&) = default;
};

struct SlotProgressEntry {
    // In ascending epoch order.
    std::vector<SlotProgressTable> tables{};
    friend bool operator==(const SlotProgressEntry&, const SlotProgressEntry&) = default;
};

// What the parts of an entry take of kMaxSlotProgressBytes.
inline constexpr std::size_t kSlotProgressHeaderBytes = 12U;
[[nodiscard]] inline std::size_t SlotProgressTableBytes(std::string_view name) noexcept { return 22U + name.size(); }
[[nodiscard]] inline std::size_t SlotProgressBytes(const SlotProgress& progress) noexcept { return 14U + progress.slot.size(); }
[[nodiscard]] std::vector<std::uint8_t> EncodeSlotProgressEntry(const SlotProgressEntry& entry);
[[nodiscard]] SlotProgressEntry DecodeSlotProgressEntry(std::span<const std::uint8_t> payload);
[[nodiscard]] bool IsSlotProgressEntry(const DirectoryLogEntry& entry) noexcept;

// Any of these kinds, or a change of the ranges (range_records.hpp). The others
// are election records.
[[nodiscard]] inline bool IsTableEntry(const DirectoryLogEntry& entry) noexcept {
    return IsWriteEntry(entry) || IsMaintenanceEntry(entry) || IsDefinitionEntry(entry) ||
        IsSlotProgressEntry(entry) || IsRangeEntry(entry) || IsRangeImportEntry(entry);
}
// Throws for a table entry that this version cannot apply.
void CheckTableEntry(const DirectoryLogEntry& entry);

}  // namespace chunkdb
