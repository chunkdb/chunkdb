#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/feed_slots.hpp"

namespace chunkdb {

inline constexpr std::size_t kMaxFeedSlotRecordsBytes = 1024U * 1024U;
inline constexpr std::string_view kFeedSlotsFileName = "chunkdb.slots";
inline constexpr std::string_view kFeedArchiveDirName = ".chunkdb.feed";

struct WalArchiveSegmentName {
    ChunkCoord coord{};
    std::uint64_t first = 0U;
    std::uint64_t last = 0U;
};
// The lexical parser also serves sealed-archive callers that probe dimensions.
[[nodiscard]] std::optional<WalArchiveSegmentName> ParseWalArchiveSegmentName(
    std::string_view name, std::uint8_t dims);
// Foreign entries return no name. Malformed C_*.wal entries are damage.
[[nodiscard]] std::optional<WalArchiveSegmentName> ParseFeedArchiveWalName(
    std::string_view name, std::uint8_t dims);

struct FeedSlotRecord {
    std::string name;
    std::uint64_t written = 0;
    // A limit loss survives restart so the later streaming layer can distinguish
    // SLOT_LOST from an unknown name. Explicit drop removes the record.
    bool lost = false;
    FeedSlotFilters filters{};
    bool schema_filter_lost = false;
    // The user name the slot belongs to. A slot created without authentication
    // has none; such a slot takes the user of its first granted attach.
    std::optional<std::string> owner{};
    // A restore or SWAP TABLES moved the slot to other data or another name:
    // its next watch starts with resync, until an acknowledgement advances it.
    bool resync = false;
    // Empty without partitions; otherwise 2 to 256 entries, `written` is the
    // lowest of their positions and `resync` is set when any of them is.
    std::vector<FeedSlotPartition> partitions{};
};

struct FeedSlotRecords {
    StoreId epoch{};
    std::uint64_t durable_watermark = 0;
    std::vector<FeedSlotRecord> slots;
    bool filter_format = false;
    std::uint8_t dims = 2U;
    // Every slot record carries its partition count; requires slot_partitions.
    bool partition_format = false;
};

// A new position or the loss of one slot. A server on its own decides both
// for itself. In a replication group the leader does, and every member applies
// them from the log.
struct FeedSlotDecision {
    std::string name;
    // Without one: every partition, or a slot without partitions.
    std::optional<std::uint16_t> partition{};
    std::uint64_t position = 0U;
    // The slot kept more than its size limit; `position` has no meaning then.
    bool lost = false;
    friend bool operator==(const FeedSlotDecision&, const FeedSlotDecision&) = default;
};
// Applies the decisions in order and returns whether a record changed. One for
// a slot that is gone or lost changes nothing, and a position never goes back.
// Throws std::runtime_error, possibly after some of them, when a position is
// above the watermark or names a partition that the slot does not have.
bool ApplyFeedSlotDecisions(FeedSlotRecords& records, const std::vector<FeedSlotDecision>& decisions);

void RequireValidFeedSlotName(std::string_view name);
// The server names its own slots with this prefix.
inline constexpr std::string_view kReservedFeedSlotPrefix = "chunkdb_";
// For a slot that a user creates. A slot that has a reserved name already
// stays usable, so nothing else calls this.
void RequireUserFeedSlotName(std::string_view name);
// Throws std::out_of_range when adding `slot` would exceed 1024 slots or
// 1 MiB, including space reserved for each ownerless slot's first owner.
void RequireFeedSlotRoom(const FeedSlotRecords& records, const FeedSlotRecord& slot);
// Checks the actual bytes after binding an owner, including for older files
// written without reserving space for one.
void RequireFeedSlotOwnerRoom(const FeedSlotRecords& records);
// Owners are user names; the user need not exist.
void RequireValidFeedSlotOwner(std::string_view owner);
[[nodiscard]] std::vector<std::uint8_t> SerializeFeedSlotRecords(const FeedSlotRecords& records);
[[nodiscard]] FeedSlotRecords ParseFeedSlotRecords(const std::vector<std::uint8_t>& bytes, const StoreId& epoch);
[[nodiscard]] FeedSlotRecords ParseFeedSlotRecords(
    const std::vector<std::uint8_t>& bytes, const StoreId& epoch, std::uint8_t expected_dims);
[[nodiscard]] std::optional<FeedSlotRecords> ReadFeedSlotRecords(const std::filesystem::path& dir, const StoreId& epoch);
[[nodiscard]] std::optional<FeedSlotRecords> ReadFeedSlotRecords(
    const std::filesystem::path& dir, const StoreId& epoch, std::uint8_t expected_dims);
// The write starts after the complete record has been serialized and validated.
void WriteFeedSlotRecords(const std::filesystem::path& dir, const FeedSlotRecords& records,
    bool* published = nullptr, bool* write_started = nullptr);

}  // namespace chunkdb
