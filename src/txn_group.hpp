#pragma once

#include <chrono>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "commit_owner_value_format.hpp"

namespace chunkdb {

class TableCatalog;
class TxnRequestLedger;
struct ChunkIndexRecord;

// A standalone write with an ID, decided on its chunk's current state under
// the group's locks instead of at a snapshot.
struct TxnGroupEdit {
    ChunkCoord coord{};
    // Changes a copy of the chunk, which takes this commit time. False refuses
    // the write: nothing is logged and the ID stays free.
    std::function<bool(ChunkState& state, std::uint64_t commit_time_ms)> apply{};
    bool applied = false;
    // An earlier commit with the same ID was applied while this one waited,
    // so `apply` never ran.
    bool repeated = false;
    // The commit's revision, or the chunk's reported version when refused.
    std::uint64_t revision = 0U;
};

// Borrowed under a complete, epoch-ordered catalog lease cohort.
struct TxnGroupTable {
    ChunkStore* store;
    // Null only with `edit` or `statement`, or for a table that such a
    // statement only reads.
    TxnSnapshot* snapshot;
    std::string name;
    std::vector<ChunkCoord> reads;
    std::vector<TxnChunkWrite> writes{};
    const TxnBlockDeltas* deltas = nullptr;
    TxnBlockMemoryResource* memory = nullptr;
    bool writer = false;
    bool publishes_message = false;
    TxnGroupEdit* edit = nullptr;
    // A standalone statement over the chunks that `writes` names, whose states
    // it makes under the locks. Only a managed commit takes one.
    const ChunkStore::StatementGroup* statement = nullptr;
    // APPLY only: the source's revision and commit time of this table, and
    // the tag of its transaction, the same for every table.
    std::uint64_t source_revision = 0U;
    std::uint64_t source_time_ms = 0U;
    const std::string* source_tag = nullptr;
};

inline constexpr auto kTxnGroupFile = "chunkdb.transactions";
inline constexpr auto kTxnGroupOwner = "chunkdb.transactions.owner";

// What an opener may do with a decision that is still pending.
enum class TxnGroupOpen {
    // The exclusive writer settles it before any table opens.
    kRecover,
    // A reader may start beside a live writer. Each table's snapshot
    // generation stays odd from before the first member append until the
    // native WALs are installed, so chunk reads wait for the writer, and a
    // table whose writer stopped inside that window refuses to open.
    kObserve,
    // No live writer can own it, and this opener cannot settle it.
    kSettled,
};

// A single synced transaction slot. The directory serializes its use, and
// retires a decision only when all WALs are independently replayable and the
// retained-ID inventory holds the result of a commit with an ID.
class TxnGroupJournal {
  public:
    TxnGroupJournal(TableCatalog& catalog, const CommitRequestBinding* request);
    CommitGroupDecision decision;
    void Prepare(bool& visible);
    void Decide(bool& visible, std::chrono::steady_clock::time_point deadline);
    void Retire(bool committed);
    void Fence() noexcept;
    void Published() noexcept;

    // Verification receives the validated members without applying repairs.
    [[nodiscard]] static std::uint64_t Open(const std::filesystem::path& root,
        const std::optional<CommitOwnerScope>& scope, TxnGroupOpen mode,
        std::vector<CommitGroupMember>* verified = nullptr);

  private:
    TableCatalog& catalog_;
    // Set for a commit with an ID.
    TxnRequestLedger* requests_ = nullptr;
    std::filesystem::path path_;
    CommitCounterRecord counter_;
    std::uint64_t previous_;
    // The transaction of the newest retained result.
    std::uint64_t last_request_ = 0U;
    std::vector<std::uint8_t> committed_;
};

// The revision of each written table, null for an unchanged one.
void AppendTxnVersions(std::string& reply, const CommitGroupDecision& decision);
// The reply of a commit that names its transaction: {txn, versions}.
[[nodiscard]] std::string TxnGroupReply(const CommitGroupDecision& decision);

// The settled transaction files of a backup or a restore. Without retained IDs
// `requests` is empty, and there is no such file.
struct TxnGroupFiles {
    std::vector<std::uint8_t> slot{};
    std::vector<std::uint8_t> owner{};
    std::vector<std::uint8_t> requests{};
};
// `records` are retained-ID records of `scope` in transaction order, the last
// of them `last_request`, which is at most `last_txn` and zero without any.
[[nodiscard]] TxnGroupFiles BuildTxnGroupFiles(const CommitOwnerScope& scope, std::uint64_t last_txn,
    std::uint64_t last_request, const std::vector<std::vector<std::uint8_t>>& records);
// A replication group settles its transactions in the log, so these files are
// only a durable copy: the counter and the retained results. Several files
// change, and SettleManagedTxnFiles finishes an interrupted publication before
// anything else reads them. `records` can hold a result above `last_txn`.
void PublishManagedTxnFiles(const std::filesystem::path& root, const CommitOwnerScope& scope, std::uint64_t last_txn,
    const std::vector<std::vector<std::uint8_t>>& records);
void SettleManagedTxnFiles(const std::filesystem::path& root, const CommitOwnerScope& scope);
// For verification: false for the state that an interrupted publication leaves
// and SettleManagedTxnFiles finishes. Every file is complete and checked in it.
// Throws for damage.
[[nodiscard]] bool CheckManagedTxnFiles(const std::filesystem::path& root, const CommitOwnerScope& scope);
// Whether `name` is one of these files in a data directory.
[[nodiscard]] bool IsTxnGroupFile(std::string_view name) noexcept;
// Checks the settled files of a backup or restored copy; false when it has none.
[[nodiscard]] bool CheckTxnGroupFiles(const std::filesystem::path& root, const std::optional<CommitOwnerScope>& scope);
// Gives the files of a private copy its new directory identity, and its results
// the new epochs of the restored tables. `epochs` maps the old ones to them.
void RebindTxnGroupFiles(const std::filesystem::path& root, const CommitOwnerScope& source,
    const CommitOwnerScope& target, const std::map<CommitGroupId, CommitGroupId>& epochs);

void BindTxnGroupMember(CommitGroupMember& member, const std::filesystem::path& table,
    const Geometry& geometry, FeatureFlags features, const ChunkIndexRecord* retained,
    const WalGroupRef& group, std::vector<std::uint8_t>& batch);

void InstallTxnGroupMember(const std::filesystem::path& wal, const CommitGroupMember& member,
    const WalGroupRef& group);

}  // namespace chunkdb
