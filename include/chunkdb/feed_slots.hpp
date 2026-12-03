#pragma once

#include <atomic>
#include <memory>
#include <stdexcept>
#include <string>

#include "chunkdb/change_feed.hpp"

namespace chunkdb {

class Table;
class FeedSlots;

inline constexpr std::size_t kDefaultSlotMaxBytes = 1024ULL * 1024ULL * 1024ULL;
inline constexpr std::chrono::milliseconds kDefaultSlotSyncInterval{100};
// CREATE SLOT ... PARTITIONS takes 1 to this many.
inline constexpr std::uint32_t kMaxFeedSlotPartitions = 256U;

// Stable IDs survive column renames and determine projection identity.
struct FeedSlotFilters {
    // Empty for the whole table; a slot keeps a chunk inside any of them. A
    // slot records them in order, without repeats (SortFeedAreas), at most
    // kMaxFeedAreas.
    std::vector<FeedArea> areas{};
    std::optional<std::vector<std::uint32_t>> column_ids{};
    bool no_before = false;
    bool chunks = false;
    // Channel names in sorted order, without repeats; empty accepts every commit.
    std::vector<std::string> channels{};
    friend bool operator==(const FeedSlotFilters&, const FeedSlotFilters&) = default;
    [[nodiscard]] bool empty() const noexcept { return areas.empty() && !column_ids && !no_before && !chunks && channels.empty(); }
};

// One partition of a partitioned slot (docs/design/SLOT_PARTITIONS.md).
struct FeedSlotPartition {
    // The acknowledged revision of the partition's changes.
    std::uint64_t written = 0;
    // Its next watch starts with resync.
    bool resync = false;
    friend bool operator==(const FeedSlotPartition&, const FeedSlotPartition&) = default;
};

// A table listing's snapshot of a watch. One holder can cover several partitions.
struct FeedSlotHolder {
    std::string user{};
    std::string peer{};
    std::optional<std::chrono::steady_clock::time_point> last_ack{};
};

struct FeedSlot {
    std::string name;
    FeedPosition position;
    std::uint64_t durable_watermark = 0;
    std::uint64_t retained_bytes = 0;
    bool lost = false;
    FeedSlotFilters filters{};
    bool schema_filter_lost = false;
    // Absent for a slot recorded without one, until an attach by a user records it.
    std::optional<std::string> owner{};
    // Filled by a table listing under the same lease as its live schema.
    std::vector<std::optional<std::string>> column_names{};
    // The next watch starts with resync: a restore or SWAP TABLES moved the slot.
    bool resync = false;
    // Filled by a table listing: a watch holds the slot.
    bool attached = false;
    // A sole attached watch's user and client address, empty when unknown.
    std::string watch_user{};
    std::string peer{};
    // Most recent accepted ACK among the attached watches (if any).
    std::optional<std::chrono::steady_clock::time_point> last_ack{};
    // Empty for a slot without partitions; otherwise one per partition, and
    // `position` and `resync` are the lowest of them and any of them.
    std::vector<FeedSlotPartition> partitions{};
    // Filled by a table listing: the current holder of each partition, if any.
    std::vector<std::shared_ptr<const FeedSlotHolder>> partition_holders{};
};

class FeedSlotFiltersError : public std::invalid_argument {
  public:
    using std::invalid_argument::invalid_argument;
};

class FeedSlotBusyError : public std::runtime_error {
  public:
    explicit FeedSlotBusyError(const std::string& message, std::string reason = "slot_attached")
        : std::runtime_error(message), reason_(std::move(reason)) {}
    [[nodiscard]] const std::string& reason() const noexcept { return reason_; }
  private:
    std::string reason_;
};

class FeedSlotNotFoundError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

class FeedSlotLostError : public std::runtime_error {
  public:
    explicit FeedSlotLostError(const std::string& message, std::string reason = "retention_limit")
        : std::runtime_error(message), reason_(std::move(reason)) {}
    [[nodiscard]] const std::string& reason() const noexcept { return reason_; }
  private:
    std::string reason_;
};

class FeedArchiveExpiredError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// One reader, exact typed changes in revision order. Reading never repairs or
// trims storage. Revisions above the table's durable frontier are not returned.
// A read failure is terminal; open a fresh reader at the last returned position.
class FeedArchiveReader {
  public:
    ~FeedArchiveReader();
    FeedArchiveReader(FeedArchiveReader&&) noexcept;
    FeedArchiveReader& operator=(FeedArchiveReader&&) noexcept;
    FeedArchiveReader(const FeedArchiveReader&) = delete;
    FeedArchiveReader& operator=(const FeedArchiveReader&) = delete;
    [[nodiscard]] std::shared_ptr<const FeedEntry> Next();
    [[nodiscard]] FeedPosition position() const noexcept;
    [[nodiscard]] FeedPosition through() const noexcept;

  private:
    friend class Table;
    friend class FeedSlots;
    friend class SlotWatch;
    friend struct FeedArchiveAccess;
    friend struct FeedSlotTestAccess;
    struct Impl;
    struct Continuation;
    // Complete rows and complete chunk forms have independent limits. A
    // watch can project an incomplete representation during a reread.
    struct SharedChange {
        std::shared_ptr<const FeedEntry> entry{};
        bool rows_complete = true;
        bool message_on_first = true;
    };
    explicit FeedArchiveReader(std::unique_ptr<Impl> impl);
    void EnableChunkForms(std::size_t budget);
    // Keeps of each change only what a slot watch with these filters and partition floors sends,
    // before the budget counts it; Next then returns the frames it sends.
    void Filter(const FeedSlotFilters& filters, const std::vector<std::uint64_t>& partition_floors = {});
    // Applies to the changes read after it.
    void SetEntryBudget(std::size_t budget);
    // Only slot watches keep completed reconstruction state, using shared
    // table credit. A continuation carries no open files or retention pin.
    void ContinueFrom(std::shared_ptr<Continuation> saved,
        const std::shared_ptr<std::atomic<std::size_t>>& bytes, std::size_t limit);
    [[nodiscard]] std::shared_ptr<Continuation> FinishPass();
    // An empty result with an exhausted budget can be resumed. A revision
    // included in the stream is read atomically across all its WAL frames.
    // Shared capture reads unfiltered rows and optionally chunk forms.
    [[nodiscard]] std::shared_ptr<const FeedEntry> ScanNext(std::size_t* frame_budget,
        std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::time_point::max(),
        SharedChange* shared = nullptr, bool forms = false);
    std::unique_ptr<Impl> impl_;
};

}  // namespace chunkdb
