#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "change_feed.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/chunk_store.hpp"
#include "feed_prefix.hpp"
#include "table_indexes.hpp"
#include "txn_block_stage.hpp"
#include "txn_group.hpp"
#include "txn_history.hpp"
#include "wal_writer.hpp"

// The shared steps of commits over several chunks (txn_commit.cpp) and of
// commits through the replication log (managed_commit.cpp).
namespace chunkdb {

// SPAN records that turn `before` into `after`, at `base` in the chunk state.
void AppendDiffSpans(WalFrameBuilder* frame, std::size_t base, const std::vector<std::uint8_t>& before,
    const std::vector<std::uint8_t>& after);
// VAR_PUT and VAR_DEL records, ascending, that turn `before` into `after`.
void AppendVarDiff(WalFrameBuilder* frame, const ChunkVars& before, const ChunkVars& after);

struct ChunkStore::TxnStage {
    struct Target {
        ChunkCoord coord;
        // Index into `writes`, or kNoWrite.
        std::size_t write;
        std::shared_ptr<RegularChunk> chunk;
        ChunkStore* store = nullptr;
        bool whole = true;
        bool sparse_write = false;
    };
    static constexpr std::size_t kNoWrite = static_cast<std::size_t>(-1);
    struct HeldLocks {
        std::pmr::vector<std::pair<RegularChunk*, bool>> held;
        explicit HeldLocks(std::pmr::memory_resource* memory) : held(memory) {}
        HeldLocks(const HeldLocks&) = delete;
        HeldLocks& operator=(const HeldLocks&) = delete;
        void Release() noexcept {
            for (auto it = held.rbegin(); it != held.rend(); ++it) {
                if (it->second) {
                    it->first->mutex.unlock();
                } else {
                    it->first->mutex.unlock_shared();
                }
                NoteThreadReleasedChunkLock(it->first);
            }
            held.clear();
        }
        ~HeldLocks() { Release(); }
    };
    struct Change {
        const Target* target;
        TxnChunkWrite* write;
        std::uint64_t boundary = 0;
        bool new_wal = false;
        // The WAL header when new, then the frame.
        std::vector<std::uint8_t> bytes{};
        std::size_t native_bytes = 0U;
        std::optional<FeedWalPrefixIndex::Prepared> prefix{};
        bool prefix_published = false;
        bool append_started = false;
        TxnKeep keep{};
        const TxnBlockPlannedChunk* sparse = nullptr;
        std::size_t before_count = 0U;
    };
    explicit TxnStage(std::pmr::memory_resource* memory) : changes(memory), sparse_chunks(memory) {}
    std::span<const Target> targets{};
    std::pmr::vector<Change> changes;
    std::pmr::vector<TxnBlockMutableChunk> sparse_chunks;
    std::optional<TxnBlockRebasePlan> rebase;
    std::optional<PreparedTxnBlockStage> block_stage;
    std::optional<FeedWriteGuard> feed;
    std::uint64_t version = 0U;
    // Nonzero before the preparation when the write was decided at this time.
    std::uint64_t commit_time_ms = 0U;
    bool keep_states = false;

    // Without a deadline every target is a write.
    static void Lock(std::pmr::vector<Target>& targets, HeldLocks& locks,
        std::optional<std::chrono::steady_clock::time_point> deadline);
    void ValidateLocked(ChunkStore& store, std::vector<TxnChunkWrite>& writes) const;

    template <typename Visit>
    void VisitIndexes(const Visit& stage) {
        for (const auto& change : changes) {
            const auto coord = change.target->coord;
            if (change.write) {
                const auto& state = change.write->state;
                stage(coord, state.presence_bitmap, state.payload, state.vars);
            } else {
                const auto& chunk = *change.target->chunk;
                block_stage->WithIndexPostImage(coord, [&](const ChunkVars& vars) {
                    stage(coord, chunk.presence_bitmap, chunk.payload, vars);
                });
            }
        }
    }
};

// The locked, checked and decided part of a commit over several tables.
// Members end in reverse order: feed bounds and plans, chunk locks, chunks.
struct ChunkStore::TxnGroupPlan {
    struct Participant {
        explicit Participant(std::pmr::memory_resource* resource) : plan(resource) {}
        TxnStage plan;
        std::optional<PreparedTableIndexes> indexes;
        std::vector<ChunkCoord> coords;
        WriteMetadata metadata{};
        ReplicatedIdentity replicated{};
    };
    explicit TxnGroupPlan(std::span<const TxnGroupTable> tables);

    std::pmr::memory_resource* const memory;
    std::vector<std::unique_lock<StatementMutex>> admissions{};
    std::pmr::vector<TxnStage::Target> targets;
    TxnStage::HeldLocks locks;
    std::vector<std::unique_ptr<Participant>> parts{};
    std::size_t member_count = 0U;
};

}  // namespace chunkdb
