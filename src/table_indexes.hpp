#pragma once

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <exception>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <stop_token>

#include "chunk_store_internal.hpp"
#include "chunkdb/statement_mutex.hpp"
#include "secondary_index.hpp"
#include "statement_control.hpp"

namespace chunkdb {

inline constexpr std::size_t kTableIndexStageBytes = 64U * 1024U * 1024U;

struct StoreManifest;
struct TableIndexBuild;
class IndexRecoveryError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

[[nodiscard]] IndexIdentity TableIndexIdentity(const StoreManifest& manifest, const TableIndexDefinition& definition);
[[nodiscard]] std::filesystem::path TableIndexDirectory(
    const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
[[nodiscard]] bool OwnsTableIndexDirectory(const std::filesystem::path& path, const StoreId& epoch, std::uint32_t id);
[[nodiscard]] bool OwnsTableIndexDirectory(const std::filesystem::path& path, const StoreId& epoch);
[[nodiscard]] bool TableIndexSlotAvailable(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
void RemoveOwnedTableIndex(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
// Invalidates the revision binding before an offline clock replacement.
void InvalidateTableIndexes(const std::filesystem::path& root, const StoreManifest& manifest);

class IndexLookupBusyError : public std::runtime_error {
  public:
    IndexLookupBusyError(const char* message, const char* reason) : std::runtime_error(message), reason_(reason) {}
    [[nodiscard]] const char* reason() const noexcept { return reason_; }
  private:
    const char* reason_;
};

class TableSecondaryIndexes {
  public:
    struct Index {
        std::size_t column = 0U;
        std::uint32_t id = 0U;
        std::uint32_t prefix = 0U;
        std::unique_ptr<SecondaryIndex> layers{};
        std::optional<std::stop_source> build_stop{};
    };
    std::vector<Index> indexes{};
    std::size_t staging_budget = kTableIndexStageBytes;
    // Take this before the mutation's chunk locks. WAL stream admission may
    // need a chunk lock another indexed writer would otherwise be holding.
    StatementMutex staging;
    // Written under both staging and mutex. Readers hold either lock.
    // Advances on each published indexed mutation,
    // including one whose new key was absent from a reader's candidates.
    std::uint64_t published = 0U;
    // Protects the layers during flush, admission, disk preparation and
    // publication. Resident key encoding and WAL I/O happen outside it.
    std::mutex mutex;
    std::atomic<bool> recovery_required{false};
#ifdef CHUNKDB_FAILPOINTS
    std::atomic<const std::function<void()>*> before_admission_for_tests{nullptr};
#endif
    void NoteFailedLayersLocked() noexcept;
    void FlushLocked();
};

struct TableIndexBuild {
    TableIndexDefinition definition{};
    std::weak_ptr<ChunkStore> store_owner{};
    std::stop_source stop{};
    std::atomic<std::uint64_t> chunks_done{0U};
    std::atomic<std::uint64_t> chunks_total{0U};
    std::mutex mutex;
    std::condition_variable completed;
    bool finished = false;
    [[nodiscard]] SecondaryIndex::BuildBase Scan(ChunkStore& store, const std::optional<ChunkCoord>& last,
        const std::filesystem::path& directory, std::uint64_t generation);
};

[[nodiscard]] TableSecondaryIndexes::Index PrepareTableIndexBuild(
    const std::filesystem::path& root, const StoreManifest& manifest, const ChunkLayout& layout, const TableIndexBuild& build);
void RemoveTableIndexBuildWorkspace(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
#ifdef CHUNKDB_FAILPOINTS
void SetIndexBuildScanHookForTests(const std::function<void(std::stop_token)>* hook) noexcept;
#endif

// Select the write path before any chunk locks. The unindexed specialization
// reuses this decision through commit and inline checkpointing.
template <typename Mutation>
decltype(auto) ChunkStore::WithSecondaryIndexMutation(Mutation&& mutation, bool writes) {
    if (auto* indexes = secondary_indexes_.get(); indexes != nullptr && writes) {
        const auto admission = LockSecondaryIndexMutation(*indexes);
        return mutation.template operator()<true>();
    }
    return mutation.template operator()<false>();
}

template <bool Indexed, typename Visit, typename Commit>
ChunkStore::IndexCheckpoint ChunkStore::CommitWithSecondaryIndexes(std::uint64_t revision, Visit&& visit, Commit&& commit) {
    if constexpr (!Indexed) {
        commit([]() noexcept {});
        return &ChunkStore::SkipSecondaryIndexFlush;
    }

    auto* const owner = secondary_indexes_.get();
    std::size_t bytes = 0U;
    std::size_t chunks = 0U;
    const auto& layout = geometry_.layout();
    const auto budget = owner->staging_budget;
    visit([&](const ChunkCoord&, const std::vector<std::uint8_t>& presence,
              const std::vector<std::uint8_t>&, const ChunkVars& vars) {
        ++chunks;
        if (bytes >= budget) return;
        const auto present = PresentBlockCount(presence);
        for (const auto& index : owner->indexes) {
            const auto entries = index.layers->StagingEntries(present, vars);
            bytes += std::min(budget - bytes, SecondaryIndex::StageBytes(entries, index.layers->key_bytes()));
        }
    });
    RequireSecondaryIndexWrite(*owner, bytes);
    if (bytes == budget) {
        std::vector<SecondaryIndex::PreparedRun> runs;
        runs.reserve(owner->indexes.size());
        {
            std::lock_guard lock(owner->mutex);
            try {
                for (const auto& index : owner->indexes) {
                    runs.push_back(index.layers->PrepareRun(revision, chunks, [&](const auto& emit) {
                        visit([&](const ChunkCoord& coord, const std::vector<std::uint8_t>& presence,
                                  const std::vector<std::uint8_t>& payload, const ChunkVars& vars) {
                            emit(coord, presence, payload, vars);
                        });
                    }));
                }
            } catch (const std::exception&) {
                owner->NoteFailedLayersLocked();
                throw;
            }
        }
        commit([&]() noexcept {
            std::lock_guard lock(owner->mutex);
            for (auto& run : runs) run.Publish();
            ++owner->published;
        });
        return &ChunkStore::FlushKnownSecondaryIndexes;
    }
    std::vector<SecondaryIndex::PreparedChunk> prepared;
    prepared.reserve(chunks * owner->indexes.size());
    visit([&](const ChunkCoord& coord, const std::vector<std::uint8_t>& presence,
              const std::vector<std::uint8_t>& payload, const ChunkVars& vars) {
        CheckStatementCancellation();
        const auto present = PresentBlockCount(presence);
        for (const auto& index : owner->indexes) {
            auto entries = ChunkIndexEntries(layout, index.column, index.prefix, coord, presence, payload, vars,
                index.layers->StagingEntries(present, vars));
            prepared.push_back(index.layers->PrepareChunk(coord, revision, std::move(entries)));
        }
    });
    commit([&]() noexcept {
        std::lock_guard lock(owner->mutex);
        for (auto& update : prepared) update.Publish();
        ++owner->published;
    });
    return &ChunkStore::FlushKnownSecondaryIndexes;
}

}  // namespace chunkdb
