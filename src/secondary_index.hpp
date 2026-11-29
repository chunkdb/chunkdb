#pragma once

// Secondary indexes (docs/design/INDEXES.md): keys, the run and manifest
// files, and the layers of one index. An index is derived from chunk state
// and rebuilt from it whenever its files cannot be trusted.

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_layout.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/types.hpp"
#include "crypto.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {

inline constexpr std::string_view kIndexesDirectoryName = "indexes";
inline constexpr std::string_view kIndexOwnerFile = "owner";
// The most bytes of a value a key holds: a text or bytes column with a
// larger max needs a PREFIX, a wider bits(N) column cannot be indexed.
inline constexpr std::uint32_t kMaxIndexKeyBytes = 256U;
// Runs above this many are merged into one.
inline constexpr std::size_t kMaxIndexRuns = 8U;
// No open snapshot: entries removed at any revision can be dropped.
inline constexpr std::uint64_t kNoOpenSnapshot = static_cast<std::uint64_t>(-1);

// Throws std::invalid_argument unless `column` can be indexed with `prefix`
// (0 for none): a fixed-width column of at most kMaxIndexKeyBytes, or a text
// or bytes column whose max is at most kMaxIndexKeyBytes or which has a
// prefix of 1 to kMaxIndexKeyBytes bytes.
void RequireIndexableColumn(const Column& column, std::uint32_t prefix);

// One block of one chunk under its key. `removed` is zero for a current
// entry, else the revision that removed it while a snapshot may still read
// it.
struct IndexEntry {
    std::vector<std::uint8_t> key{};
    ChunkCoord coord{};
    std::uint32_t block = 0U;
    std::uint64_t removed = 0U;
};
// Key bytes, then coordinates ascending by x, y, z, then block index.
[[nodiscard]] bool IndexEntryLess(const IndexEntry& first, const IndexEntry& second) noexcept;

// Appends the order-preserving key of a fixed-width value, as
// EncodeColumnValue writes it; returns false, appending nothing, for NaN,
// which has no entry.
[[nodiscard]] bool AppendFixedIndexKey(const Column& column, const std::uint8_t* value, std::vector<std::uint8_t>* key);
// Appends the key of a text or bytes value, cut to `prefix` bytes when it is
// not zero: each 0x00 becomes 0x00 0xFF and 0x00 0x00 ends the value, so a
// shorter value sorts first.
void AppendVarIndexKey(std::span<const std::uint8_t> value, std::uint32_t prefix, std::vector<std::uint8_t>* key);
// The entries of one chunk state for the column at `column_index` of
// `layout`, ordered: one per present block with a value, none for NULL, NaN
// or an absent block. A text or bytes column that cannot be NULL holds the
// empty value where VARS has no entry.
[[nodiscard]] std::vector<IndexEntry> ChunkIndexEntries(const ChunkLayout& layout, std::size_t column_index,
    std::uint32_t prefix, const ChunkCoord& coord, std::span<const std::uint8_t> presence,
    std::span<const std::uint8_t> payload, const ChunkVars& vars);

// What the files of an index are bound to.
struct IndexIdentity {
    StoreId epoch{};
    std::uint8_t dims = 2U;
    std::uint32_t index_id = 0U;
    std::uint32_t column_id = 0U;
    std::uint32_t prefix = 0U;
    std::uint64_t schema_version = 1U;
    friend bool operator==(const IndexIdentity&, const IndexIdentity&) = default;
};
enum class IndexState : std::uint8_t { kBuilding = 1, kReady = 2 };
struct IndexRunRef {
    std::uint64_t generation = 0U;
    std::uint64_t bytes = 0U;
    crypto::Sha256Digest sha256{};
    friend bool operator==(const IndexRunRef&, const IndexRunRef&) = default;
};
// The manifest lists the runs, newest first; its replacement commits a
// flush, a merge or a state change.
struct IndexManifest {
    IndexIdentity identity{};
    IndexState state = IndexState::kBuilding;
    std::uint64_t generation = 0U;
    std::vector<IndexRunRef> runs{};
};
[[nodiscard]] std::vector<std::uint8_t> SerializeIndexManifest(const IndexManifest& manifest);
// Throws std::runtime_error for any damage.
[[nodiscard]] IndexManifest ParseIndexManifest(std::span<const std::uint8_t> bytes);

// A chunk a run covers: the revision whose state produced its entries, or
// zero for a chunk that has no populated state.
struct IndexRunChunk {
    ChunkCoord coord{};
    std::uint64_t revision = 0U;
    std::uint32_t entries = 0U;
};

// Where an index reads chunk state from: every coordinate the coordinate
// index lists, with its revision and whether it is populated, and the
// current state of a chunk.
struct IndexChunkSource {
    std::function<void(const std::function<void(const ChunkCoord&, std::uint64_t, bool)>&)> for_each{};
    std::function<ChunkState(const ChunkCoord&)> read{};
    // A table retains the raw revisions of empty chunks so an index run
    // ahead of a checkpoint can prove it covered that checkpoint.
    bool retain_empty_revisions = false;
    // Checkpoint revisions for offline verification, before WAL reconciliation.
    std::function<void(const std::function<void(const ChunkCoord&, std::uint64_t)>&)> checkpoints{};
};

// The layers of one index: an in-memory delta and up to kMaxIndexRuns runs
// on disk. A chunk's entries come from the newest layer that covers it.
// Not thread-safe; its owner serializes calls.
class SecondaryIndex {
    struct DeltaChunk {
        std::uint64_t revision = 0U;
        std::vector<IndexEntry> entries{};
        std::size_t bytes = 0U;
    };
    struct Cover {
        // Index in manifest_.runs, or kDelta.
        std::size_t layer = 0U;
        std::uint64_t revision = 0U;
    };
    using Delta = std::map<ChunkCoord, DeltaChunk>;
    using Covers = std::map<ChunkCoord, Cover>;

  public:
    // Allocates both map nodes ahead of the chunk's durability decision.
    class PreparedChunk {
      public:
        void Publish() noexcept;
      private:
        friend class SecondaryIndex;
        SecondaryIndex* index_ = nullptr;
        Delta::node_type delta_{};
        Covers::node_type cover_{};
    };
    // Preparation only owns private nodes and can run alongside other index
    // work. The owner serializes publication with every layer operation.
    [[nodiscard]] PreparedChunk PrepareChunk(const ChunkCoord& coord, std::uint64_t revision,
        std::vector<IndexEntry> entries);

    // `directory` is the index's own directory; `column_index` the place of
    // the indexed column in the layout. A read-only index never writes or
    // removes a file: what it cannot trust it recomputes in memory.
    SecondaryIndex(std::filesystem::path directory, const ChunkLayout& layout, std::size_t column_index,
        IndexIdentity identity, bool read_only = false, std::size_t rebuild_delta_bytes = 0U,
        std::function<void()> check_cancelled = {});

    struct OpenReport {
        // Why the index was rebuilt from chunk state; empty when it was not.
        std::string rebuilt;
        // Chunks recomputed because their covering layer was stale.
        std::size_t recomputed = 0U;
    };
    // Loads the manifest and the runs' chunk tables, checks each listed run's
    // digest, removes files the manifest does not list, and brings every
    // chunk of `source` up to date in the delta. A missing, damaged or foreign
    // manifest or run, or an index still building, is rebuilt from `source`
    // and flushed, or in memory when read-only.
    OpenReport Open(const IndexChunkSource& source);
    // Recomputes every chunk of `source` and replaces the persisted layers.
    void Rebuild(const IndexChunkSource& source);
    // Load and validate files without repairing them. WAL-only revisions may
    // be newer than the runs, so refresh those revisions before comparison.
    void OpenForVerification(const IndexChunkSource& source);

    // The delta covers `coord` at `revision` with `entries`, ordered.
    void Replace(const ChunkCoord& coord, std::uint64_t revision, std::vector<IndexEntry> entries);
    // The delta covers `coord` with no populated state.
    void Forget(const ChunkCoord& coord);
    // Writes the delta as the newest run and publishes a manifest that lists
    // it; merges instead when kMaxIndexRuns runs exist, and afterwards when
    // the delta reached a quarter of the oldest run's entries. Entries
    // removed at or before `oldest_snapshot`, the oldest open snapshot's
    // revision, are dropped.
    void Flush(std::uint64_t oldest_snapshot = kNoOpenSnapshot);
    // Writes every effective entry as one run and publishes it, dropping
    // entries removed at or before `oldest_snapshot`.
    void Merge(std::uint64_t oldest_snapshot = kNoOpenSnapshot);
    // Publishes `state` in a new manifest.
    void SetState(IndexState state);

    // The effective entries in key order: from each chunk's covering layer,
    // removal-marked ones included. Stops when `visit` returns false.
    void ForEach(const std::function<bool(const IndexEntry&)>& visit) const;
    // The revision that covers `coord`, and whether any layer does.
    [[nodiscard]] bool Covered(const ChunkCoord& coord, std::uint64_t* revision) const;

    // Checks every run's digest, block checksums, block index and order, and
    // that each chunk of `source` has exactly the current entries its state
    // gives; removal-marked entries are not compared. Returns one line per
    // problem.
    [[nodiscard]] std::vector<std::string> Verify(const IndexChunkSource& source) const;

    [[nodiscard]] IndexState state() const noexcept { return manifest_.state; }
    // The index must be reopened before its layers can be used again.
    [[nodiscard]] bool failed() const noexcept { return failed_; }
    [[nodiscard]] std::size_t runs() const noexcept { return manifest_.runs.size(); }
    [[nodiscard]] std::size_t delta_chunks() const noexcept { return delta_.size(); }
    [[nodiscard]] std::size_t delta_bytes() const noexcept { return delta_bytes_; }
    [[nodiscard]] std::uint64_t manifest_generation() const noexcept { return manifest_.generation; }
    [[nodiscard]] const std::filesystem::path& directory() const noexcept { return directory_; }
    [[nodiscard]] static std::filesystem::path ManifestPath(const std::filesystem::path& directory);
    [[nodiscard]] static std::filesystem::path RunPath(const std::filesystem::path& directory, std::uint64_t generation);

  private:
    static constexpr std::size_t kDelta = static_cast<std::size_t>(-1);

    OpenReport OpenLayers(const IndexChunkSource& source, bool rebuild);
    void LoadOrThrow(bool load_runs);
    void RebuildFromSource(const IndexChunkSource& source);
    void RebuildInMemory(const IndexChunkSource& source);
    void RequireWriter() const;
    void RequireUsable() const;
    [[nodiscard]] std::uint64_t NextGeneration();
    void RemoveUnlisted();
    void Clear() noexcept;
    void PublishManifest(IndexManifest next);
    [[nodiscard]] IndexRunRef WriteRun(std::uint64_t generation, const std::vector<IndexRunChunk>& chunks,
        const std::function<void(const std::function<void(const IndexEntry&)>&)>& entries) const;
    void RefreshCovers(const IndexChunkSource& source, OpenReport* report);
    [[nodiscard]] std::vector<IndexEntry> EntriesOf(const ChunkState& state, const ChunkCoord& coord) const;
    [[nodiscard]] static DeltaChunk MakeDeltaChunk(std::uint64_t revision, std::vector<IndexEntry> entries) noexcept;
    void ResetDelta() noexcept;
    void CheckCancelled() const { if (check_cancelled_) check_cancelled_(); }

    std::filesystem::path directory_;
    const ChunkLayout& layout_;
    std::size_t column_index_;
    IndexIdentity identity_;
    bool read_only_;
    std::size_t rebuild_delta_bytes_ = 0U;
    std::function<void()> check_cancelled_{};
    // Set until the in-memory layers follow a manifest replacement, or when
    // opening or rebuilding the layers fails.
    bool failed_ = false;
    // The highest generation this index may have put on disk.
    std::uint64_t issued_ = 0U;
    IndexManifest manifest_{};
    std::vector<std::uint64_t> run_entries_;
    // A read-only open pins the files it validated, in manifest order.
    std::vector<std::unique_ptr<SharedFileInput>> run_inputs_{};
    Delta delta_;
    std::size_t delta_bytes_ = 0U;
    Covers covers_;
};

}  // namespace chunkdb
