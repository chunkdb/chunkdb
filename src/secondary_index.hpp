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
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_layout.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/types.hpp"
#include "crypto.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {

inline constexpr std::string_view kIndexesDirectoryName = "indexes";
inline constexpr std::string_view kIndexOwnerFile = "owner";
inline constexpr std::size_t IndexPrefixKeyBytes(std::uint32_t prefix) noexcept { return 2U * prefix + 2U; }
inline constexpr std::size_t kMaxEncodedIndexKeyBytes = IndexPrefixKeyBytes(kMaxIndexKeyBytes);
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
// not zero. Each 0x00 becomes 0x00 0xFF and 0x00 0x00 ends the value. A
// prefix key is then zero-padded to IndexPrefixKeyBytes(prefix).
void AppendVarIndexKey(std::span<const std::uint8_t> value, std::uint32_t prefix, std::vector<std::uint8_t>* key);
[[nodiscard]] bool IsPrefixIndexKey(std::span<const std::uint8_t> key, std::uint32_t prefix) noexcept;
// The value a key of `column` stands for. A text or bytes value longer than
// the index's prefix comes back cut, so text may end inside a character.
[[nodiscard]] ColumnValue IndexKeyValue(const Column& column, std::span<const std::uint8_t> key);
// The entries of one chunk state for the column at `column_index` of
// `layout`, ordered: one per present block with a value, none for NULL, NaN
// or an absent block. A text or bytes column that cannot be NULL holds the
// empty value where VARS has no entry.
[[nodiscard]] std::vector<IndexEntry> ChunkIndexEntries(const ChunkLayout& layout, std::size_t column_index,
    std::uint32_t prefix, const ChunkCoord& coord, std::span<const std::uint8_t> presence,
    std::span<const std::uint8_t> payload, const ChunkVars& vars, std::size_t reserve_entries = 0U);

using IndexKey = std::vector<std::uint8_t>;
[[nodiscard]] bool IndexKeyLess(const IndexKey& first, const IndexKey& second) noexcept;

class IndexRunReadError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};
struct IndexChunkWindow {
    ChunkCoord first{};
    ChunkCoord last{};
};

struct IndexKeyRange {
    std::optional<IndexKey> low{};
    std::optional<IndexKey> high{};
    bool include_low = true;
    bool include_high = true;
};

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
    friend bool operator==(const IndexManifest&, const IndexManifest&) = default;
};
[[nodiscard]] IndexManifest ReadIndexManifest(const std::filesystem::path& directory);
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
    using ReadPrefixChunk = std::function<void(const ChunkCoord&, std::uint64_t,
        const std::function<void(std::span<const std::uint8_t>, const ChunkVars&)>&)>;
    std::function<void(const std::function<void(const ChunkCoord&, std::uint64_t, bool)>&)> for_each{};
    std::function<ChunkState(const ChunkCoord&)> read{};
    // A table retains the raw revisions of empty chunks so an index run
    // ahead of a checkpoint can prove it covered that checkpoint.
    bool retain_empty_revisions = false;
    // Checkpoint revisions for offline verification, before WAL reconciliation.
    std::function<void(const std::function<void(const ChunkCoord&, std::uint64_t)>&)> checkpoints{};
    // A private build can borrow the presence and VARS of a stable revision
    // for one callback. The borrow ends before any sorting or spill I/O.
    ReadPrefixChunk read_prefix{};
};

// The layers of one index: a resident delta or a committed unlisted run,
// plus up to kMaxIndexRuns manifest runs. A chunk's entries come from the
// newest layer that covers it. The owner serializes layer access.
class SecondaryIndex {
    friend struct SecondaryIndexTestAccess;
    struct DeltaChunk {
        std::uint64_t revision = 0U;
        std::vector<IndexEntry> entries{};
        std::size_t bytes = 0U;
    };
    struct Cover {
        // Stable run generation, or kDelta for the resident delta.
        std::uint64_t generation = 0U;
        std::uint64_t revision = 0U;
    };
    using Delta = std::map<ChunkCoord, DeltaChunk>;
    using Covers = std::map<ChunkCoord, Cover>;

  public:
    struct BuildBase {
        IndexRunRef run{};
        std::uint64_t entries = 0U;
        Covers covers{};
    };
    // Reserve the oldest run before any live replacements are staged.
    [[nodiscard]] std::uint64_t BeginOnlineBuild();
    // Export the private build's compacted base into the reserved run.
    [[nodiscard]] BuildBase ExportBuildBase(const std::filesystem::path& destination, std::uint64_t generation);
    void PublishBuildBase(BuildBase& base);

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
    // Upper bound for the resident storage requested by one chunk
    // replacement, including its preparation and coverage nodes.
    [[nodiscard]] static std::size_t StageBytes(std::size_t entries, std::size_t key_bytes) noexcept;
    // Nullable prefix columns have an entry only where VARS stores that column.
    [[nodiscard]] std::size_t StagingEntries(std::size_t present, const ChunkVars& vars) const noexcept;
    [[nodiscard]] std::size_t key_bytes() const noexcept { return key_bytes_; }

    using ChunkStates = std::function<void(const std::function<void(const ChunkCoord&,
        std::span<const std::uint8_t>, std::span<const std::uint8_t>, const ChunkVars&)>&)>;
    class PreparedRun {
      public:
        void Publish() noexcept;
      private:
        friend class SecondaryIndex;
        struct RemoveFile {
            void operator()(std::filesystem::path* path) const noexcept;
        };
        using File = std::unique_ptr<std::filesystem::path, RemoveFile>;
        SecondaryIndex* index_ = nullptr;
        File file_{};
        IndexRunRef ref_{};
    };
    // An oversized replacement is sorted in bounded batches,
    // then written as one unlisted run. The chunks must be in coordinate
    // order. The caller serializes preparation against other layer changes.
    // A serving index may need to publish a merge to make room for the run.
    [[nodiscard]] PreparedRun PrepareRun(std::uint64_t revision, std::size_t chunk_count, const ChunkStates& chunks,
        ChunkStore* serving_store = nullptr);
    // Visits at most limit distinct positions in a key range.
    // Returns true if the range was exhausted, false when the visitor or the
    // candidate bound stopped the read. The owner holds the layer lock.
    [[nodiscard]] bool VisitRange(const IndexKeyRange& range, const IndexEntry* after, std::size_t limit,
        const std::function<bool(const IndexEntry&, bool effective)>& visit, const IndexChunkWindow* window = nullptr) const;
    [[nodiscard]] static std::size_t VisitCaptureBytes(std::size_t limit, std::size_t key_bytes) noexcept;

    [[nodiscard]] bool has_pending_run() const noexcept { return pending_run_.has_value(); }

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
    // Load and validate files without repairing them. Verify compares
    // persisted entries at matching recovered revisions, after this checks
    // every authoritative replay base has durable coverage.
    void OpenForVerification(const IndexChunkSource& source);
    // Load only the manifest-listed runs, without repair or a resident delta.
    void OpenPersisted(IndexManifest manifest, const std::function<void()>& reserve_cover);
    [[nodiscard]] bool PersistedRunsStillNamed() const;

    // The delta covers `coord` at `revision` with `entries`, ordered.
    void Replace(const ChunkCoord& coord, std::uint64_t revision, std::vector<IndexEntry> entries);
    // The delta covers `coord` with no populated state.
    void Forget(const ChunkCoord& coord);
    // Publishes the committed unlisted run, or writes the delta as the
    // newest run. Merges instead when kMaxIndexRuns runs exist, and
    // afterwards when the newest run reaches a quarter of the oldest. Entries
    // removed at or before `oldest_snapshot`, the oldest open snapshot's
    // revision, are dropped.
    void Flush(std::uint64_t oldest_snapshot = kNoOpenSnapshot, ChunkStore* serving_store = nullptr);
    // Writes every effective entry as one run and publishes it, dropping
    // entries removed at or before `oldest_snapshot`.
    void Merge(std::uint64_t oldest_snapshot = kNoOpenSnapshot, ChunkStore* serving_store = nullptr);
    // Publishes `state` in a new manifest.
    void SetState(IndexState state);

    // The effective entries in key order: from each chunk's covering layer,
    // removal-marked ones included. Stops when `visit` returns false.
    void ForEach(const std::function<bool(const IndexEntry&)>& visit) const;
    // The revision that covers `coord`, and whether any layer does.
    [[nodiscard]] bool Covered(const ChunkCoord& coord, std::uint64_t* revision) const;
    // Visit the producing revisions for a bounded set under the layer lock.
    void VisitCovers(std::span<const ChunkCoord> coords,
        const std::function<void(const ChunkCoord&, std::uint64_t)>& visit) const;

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
    static constexpr std::uint64_t kDelta = 0U;

    OpenReport OpenLayers(const IndexChunkSource& source, bool rebuild);
    void LoadOrThrow(bool load_runs);
    void LoadRuns(IndexManifest manifest, void (*check_cancelled)() = nullptr,
        const std::function<void()>& reserve_cover = {});
    void RebuildFromSource(const IndexChunkSource& source);
    void RebuildInMemory(const IndexChunkSource& source);
    void RequireWriter() const;
    void RequireUsable() const;
    [[nodiscard]] std::uint64_t NextGeneration();
    void RemoveUnlisted();
    void Clear() noexcept;
    void PublishManifest(IndexManifest next, ChunkStore* serving_store = nullptr);
    using RunChunks = std::function<void(const std::function<void(const IndexRunChunk&)>&)>;
    using RunEntries = std::function<void(const std::function<void(const IndexEntry&)>&)>;
    using CollectedChunks = std::function<void(const std::function<void(const IndexRunChunk&)>&,
        const std::function<void(IndexEntry&&)>&)>;
    [[nodiscard]] PreparedRun PrepareCollectedRun(std::size_t chunk_count, const CollectedChunks& collect,
        ChunkStore* serving_store = nullptr);
    [[nodiscard]] IndexRunRef WriteRun(std::uint64_t generation, const std::vector<IndexRunChunk>& chunks,
        const RunEntries& entries) const;
    [[nodiscard]] IndexRunRef WriteRunFile(const std::filesystem::path& path, std::uint64_t generation,
        bool durable, std::size_t chunk_count, const RunChunks& chunks, const RunEntries& entries) const;
    void FlushPendingRun(ChunkStore* serving_store);
    void RefreshCovers(const IndexChunkSource& source, OpenReport* report);
    void ReplaceFromSource(const ChunkCoord& coord, const ChunkState& state);
    void ReplaceFromPrefixBuild(const ChunkCoord& coord, std::uint64_t revision,
        const IndexChunkSource::ReadPrefixChunk& read);
    [[nodiscard]] std::vector<IndexEntry> EntriesOf(const ChunkState& state, const ChunkCoord& coord) const;
    [[nodiscard]] const Cover* FindCover(const ChunkCoord& coord) const;
    [[nodiscard]] std::size_t RunLimit() const noexcept { return kMaxIndexRuns - (building_online_ ? 1U : 0U); }
    [[nodiscard]] static DeltaChunk MakeDeltaChunk(std::uint64_t revision, std::vector<IndexEntry> entries) noexcept;
    void ResetDelta() noexcept;
    void CheckCancelled() const { if (check_cancelled_) check_cancelled_(); }

    std::filesystem::path directory_;
    const ChunkLayout& layout_;
    std::size_t column_index_;
    IndexIdentity identity_;
    std::size_t key_bytes_ = 0U;
    bool read_only_;
    std::size_t rebuild_delta_bytes_ = 0U;
    std::function<void()> check_cancelled_{};
    // Set until the in-memory layers follow a manifest replacement, or when
    // opening or rebuilding the layers fails.
    bool failed_ = false;
    bool verification_open_ = false;
    bool building_online_ = false;
    // The highest generation this index may have put on disk.
    std::uint64_t issued_ = 0U;
    IndexManifest manifest_{};
    std::vector<std::uint64_t> run_entries_;
    // A read-only open pins the files it validated, in manifest order.
    std::vector<std::unique_ptr<SharedFileInput>> run_inputs_{};
    Delta delta_;
    std::size_t delta_bytes_ = 0U;
    std::optional<IndexRunRef> pending_run_{};
    Covers covers_;
    // The scanner hands this map over in constant time. Live replacements
    // take precedence. The next ordinary merge joins the two maps.
    Covers base_covers_;
};

}  // namespace chunkdb
