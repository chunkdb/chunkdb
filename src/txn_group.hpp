#pragma once

#include <chrono>
#include <filesystem>
#include <optional>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "commit_owner_value_format.hpp"

namespace chunkdb {

class TableCatalog;
struct ChunkIndexRecord;

// Borrowed under a complete, epoch-ordered catalog lease cohort.
struct TxnGroupTable {
    ChunkStore* store;
    TxnSnapshot* snapshot;
    std::string name;
    std::vector<ChunkCoord> reads;
    std::vector<TxnChunkWrite> writes{};
    const TxnBlockDeltas* deltas = nullptr;
    TxnBlockMemoryResource* memory = nullptr;
    bool writer = false;
    bool publishes_message = false;
    // APPLY only: the source's revision and commit time of this table.
    std::uint64_t source_revision = 0U;
    std::uint64_t source_time_ms = 0U;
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
// retires a decision only when all WALs are independently replayable.
class TxnGroupJournal {
  public:
    explicit TxnGroupJournal(TableCatalog& catalog);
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
    std::filesystem::path path_;
    CommitCounterRecord counter_;
    std::uint64_t previous_;
    std::vector<std::uint8_t> committed_;
};

void BindTxnGroupMember(CommitGroupMember& member, const std::filesystem::path& table,
    const Geometry& geometry, FeatureFlags features, const ChunkIndexRecord* retained,
    const WalGroupRef& group, std::vector<std::uint8_t>& batch);

void InstallTxnGroupMember(const std::filesystem::path& wal, const CommitGroupMember& member,
    const WalGroupRef& group);

}  // namespace chunkdb
