#pragma once

#include <mutex>

#include "secondary_index.hpp"

namespace chunkdb {

struct StoreManifest;
[[nodiscard]] IndexIdentity TableIndexIdentity(const StoreManifest& manifest, const TableIndexDefinition& definition);
[[nodiscard]] std::filesystem::path TableIndexDirectory(
    const std::filesystem::path& root, std::uint32_t id);
[[nodiscard]] bool OwnsTableIndexDirectory(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
[[nodiscard]] bool TableIndexSlotAvailable(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
void RemoveOwnedTableIndex(const std::filesystem::path& root, const StoreId& epoch, std::uint32_t id);
// Invalidates the revision binding before an offline clock replacement.
void InvalidateTableIndexes(const std::filesystem::path& root, const StoreManifest& manifest);

class TableSecondaryIndexes {
  public:
    struct Index {
        std::size_t column = 0U;
        std::unique_ptr<SecondaryIndex> layers{};
    };
    std::vector<Index> indexes{};
    // The list remains immutable until the store closes. The lock protects
    // flushes, admission checks and publication. Key encoding and WAL I/O
    // happen outside it.
    std::mutex mutex;
    void FlushLocked();
};

// The no-index specialization of the commit callback has no preparation or
// publication work. The caller keeps its chunk locks across both callbacks.
template <typename Visit, typename Commit>
ChunkStore::IndexCheckpoint ChunkStore::CommitWithSecondaryIndexes(std::uint64_t revision, Visit&& visit, Commit&& commit) {
    auto* const owner = secondary_indexes_.get();
    if (owner == nullptr) {
        commit([]() noexcept {});
        return &ChunkStore::SkipSecondaryIndexFlush;
    }

    RequireSecondaryIndexWrite(*owner);
    std::vector<SecondaryIndex::PreparedChunk> prepared;
    visit([&](const ChunkCoord& coord, const std::vector<std::uint8_t>& presence,
              const std::vector<std::uint8_t>& payload, const ChunkVars& vars) {
        for (const auto& index : owner->indexes) {
            auto entries = ChunkIndexEntries(geometry_.layout(), index.column, 0U, coord, presence, payload, vars);
            prepared.push_back(index.layers->PrepareChunk(coord, revision, std::move(entries)));
        }
    });
    commit([&]() noexcept {
        std::lock_guard lock(owner->mutex);
        for (auto& update : prepared) update.Publish();
    });
    return &ChunkStore::FlushKnownSecondaryIndexes;
}

}  // namespace chunkdb
