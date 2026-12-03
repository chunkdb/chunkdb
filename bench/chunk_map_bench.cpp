// Chunk-map lookup benchmark.
//
// A point read or write finds its chunk through two hash maps, each under
// its own mutex: the store's large chunks, then the chunks of that large
// chunk (ChunkStore::GetOrLoadRegularChunk). Inside the chunk the block is
// found by arithmetic. This benchmark prices those lookups on a warm cache
// (docs/design/COLUMNS_DESIGN.md, "Positions instead of keys").
//
// Each run opens a fresh store and loads `--chunks` chunks with every block
// present. With nothing loaded or evicted while timing, it measures
//
//   read    GetBlockBits
//   write   SetBlockBits, each write changing its block
//   lookup  the same two map lookups and mutexes on maps of the same types,
//           hash, keys, sizes and insertion order, outside the store, with
//           the point read's container-to-regular-owner handoff
//
// on two sides: `many`, where each operation's chunk is drawn uniformly from
// all loaded chunks, and `one`, where every operation is in one chunk. Both
// sides use the same sequence of block positions inside the chunk, so
// many - one is what spreading the operations over the chunks costs.
//
// Sequences come from mt19937_64 with a fixed seed. Every timed window
// follows an untimed pass of the same sequence and is timed in segments of
// kSegmentOps operations; its figure is the median segment's ns/op, which
// limits the effect of rare stalls such as running out of version tokens before the
// next range is durable. Writes keep their WAL frames in each chunk's
// in-memory batch: group commit and checkpoint thresholds are above anything
// a run writes, and the untimed pass, drained by WalBarrier, has already
// grown each batch's capacity, so a timed write does no WAL I/O or WAL
// allocation. Runs alternate which side goes first.

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <vector>

#if defined(__APPLE__)
#include <sys/sysctl.h>
#endif

#include "bench_data_dir.hpp"
#include "bench_statistics.hpp"
#include "chunk_map_bench_args.hpp"
#include "chunk_map_bench_query.hpp"
#include "chunkdb/bench_build.hpp"
#include "chunkdb/bit_codec.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/detail/flat_chunk_registry.hpp"
#include "chunkdb/logging.hpp"
#include "statement_chunk_read.hpp"

namespace chunkdb {
struct ChunkMapBenchAccess {
    static auto PinResident(const ChunkStore& store, const ChunkCoord& coord) {
        return store.TryGetLoadedChunk(coord);
    }
};
}  // namespace chunkdb

namespace {

using Clock = std::chrono::steady_clock;
using chunkdb::chunk_map_bench::Args;
using chunkdb::chunk_map_bench::HashQuery;
using chunkdb::chunk_map_bench::kSegmentOps;
using chunkdb::chunk_map_bench::QueryHasher;
using chunkdb::chunk_map_bench::QueryTimingSamples;
using chunkdb::bench::OwnedDataDir;

constexpr std::uint64_t kSeed = 135;
constexpr float kNodeRegistryLoadFactor = 0.5F;
constexpr float kReferenceRegistryLoadFactor = 1.0F;
// Chunks per world row: 16 large chunks of 8x8 chunks.
constexpr std::int64_t kGridWidthChunks = 128;
constexpr std::int64_t kChunkSide = 16;
constexpr std::size_t kBlocksPerChunk = static_cast<std::size_t>(kChunkSide * kChunkSide);
// Above any number of updates or WAL bytes one run gives a chunk.
constexpr std::size_t kNoThreshold = std::size_t{1} << 40;
// Test failure injection compiled into the engine (CHUNKDB_FAILPOINTS) reads
// the environment on every write; a published run is built without it.
#ifdef CHUNKDB_FAILPOINTS
constexpr const char* kFailpoints = "on";
#else
constexpr const char* kFailpoints = "off";
#endif

// 15 bits, so the std::string a read returns fits the small-string buffer of
// libstdc++ and libc++ and no timed read allocates.
constexpr std::uint32_t kBlockBits = 15;
// Value 0 and value 1 differ in every bit.
constexpr std::string_view kBits[2] = {"010101010101010", "101010101010101"};
static_assert(kBits[0].size() == kBlockBits && kBits[1].size() == kBlockBits);

constexpr chunkdb::GeometryConfig kBenchGeometry{
    .large_chunk_width_chunks = 8,
    .large_chunk_height_chunks = 8,
    .chunk_width_blocks = static_cast<std::uint32_t>(kChunkSide),
    .chunk_height_blocks = static_cast<std::uint32_t>(kChunkSide),
    .block_bits = kBlockBits,
};
// Keep one z plane and the same number of blocks per chunk as the 2D profile.
constexpr chunkdb::GeometryConfig kMixed3DGeometry{
    .large_chunk_width_chunks = 8,
    .large_chunk_height_chunks = 3,
    .chunk_width_blocks = static_cast<std::uint32_t>(kChunkSide),
    .chunk_height_blocks = static_cast<std::uint32_t>(kChunkSide),
    .block_bits = kBlockBits,
    .dims = 3,
    .chunk_depth_blocks = 1,
    .large_chunk_depth_chunks = 4,
};
constexpr chunkdb::ChunkCoord kMixed3DOrigin{9, -4, -5};

chunkdb::StoreConfig BuildStoreConfig(const std::filesystem::path& data_dir, std::size_t chunks,
    const chunkdb::GeometryConfig& geometry) {
    return chunkdb::StoreConfig{
        .geometry = geometry,
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = kNoThreshold,
        .checkpoint_wal_bytes = kNoThreshold,
        .wal_group_commit_updates = kNoThreshold,
        .max_loaded_chunks = chunks * 2,
        .allow_multiple_processes = false,
        .background_maintenance = false,
    };
}

chunkdb::ChunkCoord ChunkOf(std::uint32_t index, bool mixed_3d = false) {
    const auto x = static_cast<std::int64_t>(index) % kGridWidthChunks;
    const auto y = static_cast<std::int64_t>(index) / kGridWidthChunks;
    if (mixed_3d) return {x + kMixed3DOrigin.x, y + kMixed3DOrigin.y, kMixed3DOrigin.z};
    return {x, y};
}

// ---------------------------------------------------------------------------
// Host and build facts printed with the numbers.
// ---------------------------------------------------------------------------

std::string OsName() {
#if defined(__APPLE__)
    return "macos";
#elif defined(__linux__)
    return "linux";
#elif defined(_WIN32)
    return "windows";
#else
    return "unknown";
#endif
}

std::string ArchName() {
#if defined(__aarch64__) || defined(_M_ARM64)
    return "arm64";
#elif defined(__x86_64__) || defined(_M_X64)
    return "x86_64";
#else
    return "unknown";
#endif
}

std::string CpuName() {
#if defined(__APPLE__)
    char buffer[256] = {};
    std::size_t size = sizeof(buffer);
    if (::sysctlbyname("machdep.cpu.brand_string", buffer, &size, nullptr, 0) == 0 && size > 1) {
        return std::string(buffer);
    }
    return "unknown";
#elif defined(__linux__)
    std::ifstream cpuinfo("/proc/cpuinfo");
    std::string line;
    while (std::getline(cpuinfo, line)) {
        if (line.rfind("model name", 0) == 0) {
            const auto colon = line.find(':');
            if (colon != std::string::npos && colon + 2 <= line.size()) {
                return line.substr(colon + 2);
            }
        }
    }
    return "unknown";
#else
    return "unknown";
#endif
}

std::string CompilerName() {
#if defined(__clang__)
    return std::string("clang ") + __clang_version__;
#elif defined(__GNUC__)
    return std::string("gcc ") + __VERSION__;
#elif defined(_MSC_VER)
    return "msvc " + std::to_string(_MSC_FULL_VER);
#else
    return "unknown";
#endif
}

// ---------------------------------------------------------------------------
// Operation sequences and the expected block values.
// ---------------------------------------------------------------------------

struct Sequence {
    // Per operation: the chunk's index and the block's index inside it.
    std::vector<std::uint32_t> chunk;
    std::vector<std::uint16_t> local;
    std::vector<std::int64_t> block_x;
    std::vector<std::int64_t> block_y;
    std::vector<chunkdb::ChunkCoord> chunk_coord;
};

Sequence BuildSequence(const std::vector<std::uint32_t>& chunks, const std::vector<std::uint16_t>& locals,
    bool mixed_3d) {
    Sequence sequence;
    sequence.chunk = chunks;
    sequence.local = locals;
    sequence.block_x.reserve(chunks.size());
    sequence.block_y.reserve(chunks.size());
    sequence.chunk_coord.reserve(chunks.size());
    for (std::size_t i = 0; i < chunks.size(); ++i) {
        const auto coord = ChunkOf(chunks[i], mixed_3d);
        sequence.chunk_coord.push_back(coord);
        sequence.block_x.push_back(coord.x * kChunkSide + static_cast<std::int64_t>(locals[i] % kChunkSide));
        sequence.block_y.push_back(coord.y * kChunkSide + static_cast<std::int64_t>(locals[i] / kChunkSide));
    }
    return sequence;
}

// The value of every block, 0 or 1 (kBits).
class Shadow {
  public:
    explicit Shadow(std::size_t chunks) : values_(chunks * kBlocksPerChunk, 0U) {}

    // The values the writes of `sequence` give, each the other one than
    // its block has before it, applied to the shadow.
    std::vector<std::uint8_t> ApplyWrites(const Sequence& sequence) {
        std::vector<std::uint8_t> written(sequence.chunk.size());
        for (std::size_t i = 0; i < written.size(); ++i) {
            auto& value = values_[Index(sequence, i)];
            value = static_cast<std::uint8_t>(1U - value);
            written[i] = value;
        }
        return written;
    }

    // The value each read of `sequence` finds.
    [[nodiscard]] std::vector<std::uint8_t> Values(const Sequence& sequence) const {
        std::vector<std::uint8_t> values(sequence.chunk.size());
        for (std::size_t i = 0; i < values.size(); ++i) {
            values[i] = values_[Index(sequence, i)];
        }
        return values;
    }

  private:
    static std::size_t Index(const Sequence& sequence, std::size_t i) {
        return static_cast<std::size_t>(sequence.chunk[i]) * kBlocksPerChunk + sequence.local[i];
    }

    std::vector<std::uint8_t> values_;
};

// ---------------------------------------------------------------------------
// The store's two chunk-level lookups alone: the same map types, hash and
// mutexes, a large-chunk object made with make_shared and a chunk object
// with its own control block, as the store's cache holds them.
// ---------------------------------------------------------------------------

struct ReplicaChunk {
    std::uint64_t marker = 0;
};

template <bool Flat, typename Coord, typename Chunk, typename Hash, typename Equal = std::equal_to<Coord>>
using Registry = std::conditional_t<Flat, chunkdb::detail::FlatChunkRegistry<Coord, Chunk, Hash>,
    std::unordered_map<Coord, std::shared_ptr<Chunk>, Hash, Equal>>;

template <typename Map, typename Hash>
Map MakeRegistry(const Hash& hash, [[maybe_unused]] float load_factor) {
    if constexpr (requires { Map::kMaxLoadFactor; }) {
        return Map(hash);
    } else {
        Map map(0U, hash);
        map.max_load_factor(load_factor);
        return map;
    }
}

template <typename Hash, template <typename> class KeyEqual, bool Flat>
struct ReplicaLargeChunk {
    using Map = Registry<Flat, chunkdb::ChunkCoord, ReplicaChunk, Hash, KeyEqual<chunkdb::ChunkCoord>>;
    explicit ReplicaLargeChunk(const Hash& hash) : chunks(MakeRegistry<Map>(hash, 1.0F)) {}

    std::mutex mutex;
    Map chunks;
};

struct BucketPosition {
    std::size_t index = 0;
    std::size_t count = 0;
    std::size_t occupants = 0;
    std::vector<chunkdb::ChunkCoord> predecessors{};
};

template <typename Map>
BucketPosition InspectBucket(const Map& map, const typename Map::key_type& key) {
    BucketPosition result{.index = map.bucket(key), .count = map.bucket_count()};
    // libstdc++ keeps each bucket's chain in map iteration order. Count in
    // that order to avoid GCC's stateful-hasher warning from local iterators.
    bool found = false;
    for (const auto& entry : map) {
        const auto& coord = entry.first;
        if (map.bucket(coord) != result.index) continue;
        ++result.occupants;
        if (coord == key) {
            found = true;
        } else if (!found) {
            result.predecessors.push_back({coord.x, coord.y, coord.z});
        }
    }
    if (!found) throw std::logic_error("replica bucket does not contain the lookup key");
    return result;
}

template <typename Coord, bool Reduce>
struct BucketHeadQuery {
    const Coord& coord;
    const volatile std::size_t& value;
};

template <typename Map>
typename Map::mapped_type FindReplicaOwner(Map& map, const auto& query, const char* missing) {
    const auto it = map.find(query);
    if (it == map.end()) throw std::logic_error(missing);
    return it->second;
}

template <typename Map, typename Coord, bool Reduce>
typename Map::mapped_type FindReplicaOwner(Map& map, const BucketHeadQuery<Coord, Reduce>& query, const char* missing) {
    const auto value = query.value;
    const auto bucket = Reduce ? value % map.bucket_count() : value;
    const auto it = map.begin(bucket);
    // The diagnostic uses target-only maps. It reads the bucket head and never advances a local iterator.
    if (it == map.end(bucket) || !(it->first == query.coord)) throw std::logic_error(missing);
    return it->second;
}

template <typename RegularHash, typename LargeHash, template <typename> class KeyEqual = std::equal_to, bool Flat = false>
class ReplicaMaps {
    using LargeChunk = ReplicaLargeChunk<RegularHash, KeyEqual, Flat>;
    using Map = Registry<Flat, chunkdb::LargeChunkCoord, LargeChunk, LargeHash, KeyEqual<chunkdb::LargeChunkCoord>>;

  public:
    ReplicaMaps(const RegularHash& regular_hash, const LargeHash& large_hash,
        float registry_load_factor = kReferenceRegistryLoadFactor)
        : regular_hash_(regular_hash), large_chunks_(MakeRegistry<Map>(large_hash, registry_load_factor)) {}

    void Insert(const chunkdb::Geometry& geometry, const chunkdb::ChunkCoord& coord, std::uint64_t marker) {
        const auto large_key = geometry.ChunkToLarge(coord);
        auto large = large_chunks_.find(large_key);
        if (large == large_chunks_.end())
            large = large_chunks_.emplace(large_key, std::make_shared<LargeChunk>(regular_hash_)).first;
        large->second->chunks.emplace(coord, std::shared_ptr<ReplicaChunk>(new ReplicaChunk{marker}));
    }

    template <typename MakeLargeQuery = std::identity, typename MakeRegularQuery = std::identity>
    [[nodiscard]] std::uint64_t Find(const chunkdb::Geometry& geometry, const chunkdb::ChunkCoord& coord,
        const MakeLargeQuery& large_query = {}, const MakeRegularQuery& regular_query = {}) {
        if constexpr (Flat) {
            if (const auto chunk = TryPinRegular(large_query(geometry.ChunkToLarge(coord)), regular_query(coord)))
                return chunk->marker;
        }
        return FindPinned(geometry, coord, large_query, regular_query);
    }

    template <typename MakeLargeQuery = std::identity, typename MakeRegularQuery = std::identity>
    [[nodiscard]] std::uint64_t FindPinned(const chunkdb::Geometry& geometry, const chunkdb::ChunkCoord& coord,
        const MakeLargeQuery& large_query = {}, const MakeRegularQuery& regular_query = {}) {
        const auto large = FindLarge(large_query(geometry.ChunkToLarge(coord)));
        return FindRegular(*large, regular_query(coord))->marker;
    }

    [[nodiscard]] std::shared_ptr<LargeChunk> FindLarge(const auto& coord) {
        std::lock_guard lock(mutex_);
        return FindReplicaOwner(large_chunks_, coord, "replica has no large chunk for a loaded chunk");
    }

    [[nodiscard]] static std::shared_ptr<ReplicaChunk> FindRegular(LargeChunk& large, const auto& coord) {
        std::lock_guard lock(large.mutex);
        return FindReplicaOwner(large.chunks, coord, "replica has no entry for a loaded chunk");
    }

    [[nodiscard]] BucketPosition LargeBucket(const chunkdb::LargeChunkCoord& coord) const {
        return InspectBucket(large_chunks_, coord);
    }
    [[nodiscard]] const auto& LargeRegistry() const noexcept { return large_chunks_; }

    // Match the full fixture's bucket counts in the two target-only controls.
    void SetBucketCounts(const chunkdb::LargeChunkCoord& key, std::size_t large_count, std::size_t regular_count) {
        large_chunks_.rehash(large_count);
        large_chunks_.at(key)->chunks.rehash(regular_count);
    }

  private:
    std::shared_ptr<ReplicaChunk> TryPinRegular(const auto& large_coord, const auto& coord) {
        const std::lock_guard registry(mutex_);
        const auto found = large_chunks_.find(large_coord);
        if (found == large_chunks_.end()) throw std::logic_error("replica has no large chunk for a loaded chunk");
        auto& large = *found->second;
        const std::unique_lock container(large.mutex, std::try_to_lock);
        if (!container.owns_lock()) return {};
        return FindReplicaOwner(large.chunks, coord, "replica has no entry for a loaded chunk");
    }

    RegularHash regular_hash_;
    std::mutex mutex_;
    Map large_chunks_;
};

using SeededReplicaMaps = ReplicaMaps<chunkdb::ChunkCoordHash, chunkdb::LargeChunkCoordHash>;
using FlatReplicaMaps = ReplicaMaps<chunkdb::ChunkCoordHash, chunkdb::LargeChunkCoordHash, std::equal_to, true>;

// The hash used at ddf7673, for comparison in benchmark replicas.
struct LegacyCoordHash {
    template <typename Coord>
    [[nodiscard]] std::size_t operator()(const Coord& c) const noexcept {
        const std::size_t h1 = std::hash<std::int64_t>{}(c.x);
        const std::size_t h2 = std::hash<std::int64_t>{}(c.y);
        const std::size_t hash = h1 ^ (h2 << 1U);
        return c.z == 0 ? hash : hash ^ (std::hash<std::int64_t>{}(c.z) << 2U);
    }
};

using LegacyReplicaMaps = ReplicaMaps<LegacyCoordHash, LegacyCoordHash>;

// The seeded hash used for the a4417503 replay, kept as a timing control.
struct PreviousCoordHash {
    std::uint64_t seed = 0;

    [[nodiscard]] std::size_t operator()(const auto& c) const noexcept {
        using chunkdb::detail::MixCoordinateWord;
        auto mixed = MixCoordinateWord(static_cast<std::uint64_t>(c.x) + seed);
        mixed = MixCoordinateWord(mixed ^ (static_cast<std::uint64_t>(c.y) + UINT64_C(0x9e3779b97f4a7c15)));
        mixed = MixCoordinateWord(mixed ^ (static_cast<std::uint64_t>(c.z) + UINT64_C(0xd1b54a32d192ed03)));
        if constexpr (sizeof(std::size_t) < sizeof(mixed)) return static_cast<std::size_t>(mixed ^ (mixed >> 32U));
        return static_cast<std::size_t>(mixed);
    }
};

using PreviousReplicaMaps = ReplicaMaps<PreviousCoordHash, PreviousCoordHash>;

template <typename>
using QueryEqual = std::equal_to<>;

// ---------------------------------------------------------------------------
// Timing.
// ---------------------------------------------------------------------------

double Median(std::vector<double> values) {
    std::sort(values.begin(), values.end());
    const std::size_t mid = values.size() / 2;
    return values.size() % 2 == 1 ? values[mid] : (values[mid - 1] + values[mid]) / 2.0;
}

struct WindowTiming {
    double ns_per_op = 0.0;
    double mean_ns_per_op = 0.0;
};

template <typename Op>
WindowTiming TimeWindow(std::size_t ops, Op&& op) {
    std::vector<double> segment_ns_per_op;
    segment_ns_per_op.reserve(ops / kSegmentOps);
    const auto window_started = Clock::now();
    for (std::size_t begin = 0; begin < ops; begin += kSegmentOps) {
        const auto started = Clock::now();
        for (std::size_t i = begin; i < begin + kSegmentOps; ++i) {
            op(i);
        }
        const auto finished = Clock::now();
        segment_ns_per_op.push_back(
            std::chrono::duration<double, std::nano>(finished - started).count() / static_cast<double>(kSegmentOps));
    }
    const auto window_finished = Clock::now();
    return WindowTiming{
        .ns_per_op = Median(std::move(segment_ns_per_op)),
        .mean_ns_per_op = std::chrono::duration<double, std::nano>(window_finished - window_started).count() /
                          static_cast<double>(ops),
    };
}

enum Metric { kRead = 0, kWrite = 1, kLookup = 2, kMetricCount = 3 };
enum Side { kMany = 0, kOne = 1, kSideCount = 2 };
constexpr const char* kMetricNames[kMetricCount] = {"read", "write", "lookup"};
constexpr const char* kSideNames[kSideCount] = {"many", "one"};

using RunTimings = std::array<std::array<WindowTiming, kSideCount>, kMetricCount>;

enum LookupStage { kLargeLookup, kRegularLookup, kCombinedLookup, kLookupStageCount };
constexpr const char* kLookupStageNames[kLookupStageCount] = {"large_lookup", "regular_lookup", "combined_lookup"};
enum MapVariant { kSeededFull, kLegacyFull, kSeededHead, kLegacyHead, kMapVariantCount };
constexpr const char* kMapHashNames[kMapVariantCount] = {"seeded", "legacy", "seeded", "legacy"};
constexpr const char* kMapLayoutNames[kMapVariantCount] = {"full", "full", "head", "head"};
enum HashWindow { kSeededHash, kLegacyHash, kHashControl, kHashWindowCount };
enum QueryHash { kQuerySeeded, kQueryLegacy, kQueryPrevious };
constexpr int kQueryHashCount = 3;
enum QuerySeries { kSeededQueryGap = kQueryHashCount, kPreviousQueryGap, kQuerySeriesCount };
enum QueryMode { kLiveQuery, kPrecomputedQuery, kQueryModeCount };
enum QueryLayout { kQueryFull, kQueryHead, kQueryLayoutCount };
enum BucketProbeMode { kModuloFull, kModuloSmall, kBucketIndex, kBucketProbeModeCount };
enum BucketProbeSeries { kFullMinusSmall = kBucketProbeModeCount, kSmallMinusIndex, kBucketProbeSeriesCount };
constexpr const char* kBucketProbeNames[] = {
    "modulo-full", "modulo-small", "bucket-index", "full-minus-small", "small-minus-index"};
constexpr const char* kQueryHashNames[] = {
    "seeded", "legacy", "previous", "seeded-minus-legacy", "previous-minus-legacy"};
constexpr const char* kQueryLayoutNames[] = {"full", "head"};
using QueryHashOrder = std::array<QueryHash, kQueryHashCount>;
constexpr std::array kQueryHashOrders{
    QueryHashOrder{kQuerySeeded, kQueryLegacy, kQueryPrevious},
    QueryHashOrder{kQueryLegacy, kQueryPrevious, kQuerySeeded},
    QueryHashOrder{kQueryPrevious, kQuerySeeded, kQueryLegacy},
};

using LookupStageTimes = std::array<double, kLookupStageCount>;

enum ReadStage { kSplitAddress, kCombinedAddress, kPinnedLookup, kHandoffLookup,
    kStatementLockIdle, kPointLockIdle, kStatementLockActive, kPointLockActive, kExtractBits, kReadStageCount };
constexpr const char* kReadStageNames[] = {
    "point_address_split", "point_address_combined", "flat_lookup_pinned", "flat_lookup_handoff",
    "statement_lock_no_statement", "point_read_lock_no_statement",
    "statement_lock_active_statement", "point_read_lock_active_statement", "packed_bit_read"};

struct MapBreakdown {
    LookupStageTimes times{};
    BucketPosition large_bucket{};
    BucketPosition regular_bucket{};
};

struct QueryHashBreakdown {
    std::array<LookupStageTimes, kQueryModeCount> times{};
    BucketPosition large_bucket{};
    BucketPosition regular_bucket{};
};

struct QueryHashMeasurement {
    std::array<QueryHashBreakdown, kQueryLayoutCount> layouts{};
    std::array<LookupStageTimes, kBucketProbeModeCount> bucket_probes{};
};

struct LookupBreakdown {
    std::array<MapBreakdown, kMapVariantCount> maps{};
    std::array<double, kHashWindowCount> hashes{};
    std::array<QueryHashMeasurement, kQueryHashCount> query_hashes{};
    QueryHashOrder query_hash_order{};
    std::array<double, kReadStageCount> read_stages{};
};

struct RunResult {
    RunTimings timings{};
    LookupBreakdown lookup{};
};

struct World {
    std::unique_ptr<chunkdb::ChunkStore> store;
    Shadow shadow;
    FlatReplicaMaps replica;
};

template <bool Mixed3D>
void ReadWindow(World& world, const Sequence& sequence, bool timed, WindowTiming* timing) {
    const std::vector<std::uint8_t> expected = world.shadow.Values(sequence);
    std::uint64_t mismatches = 0;
    auto op = [&](std::size_t i) {
        const std::string bits = [&] {
            if constexpr (Mixed3D) {
                return world.store->GetBlockBits3D(sequence.block_x[i], sequence.block_y[i], kMixed3DOrigin.z);
            } else {
                return world.store->GetBlockBits(sequence.block_x[i], sequence.block_y[i]);
            }
        }();
        mismatches += bits == kBits[expected[i]] ? 0U : 1U;
    };
    if (timed) {
        *timing = TimeWindow(sequence.chunk.size(), op);
    } else {
        for (std::size_t i = 0; i < sequence.chunk.size(); ++i) {
            op(i);
        }
    }
    if (mismatches != 0) {
        throw std::runtime_error("point reads returned values other than the ones written");
    }
}

template <bool Mixed3D>
void WriteWindow(World& world, const Sequence& sequence, bool timed, WindowTiming* timing) {
    const std::vector<std::uint8_t> values = world.shadow.ApplyWrites(sequence);
    auto op = [&](std::size_t i) {
        if constexpr (Mixed3D) {
            world.store->SetBlockBits3D(sequence.block_x[i], sequence.block_y[i], kMixed3DOrigin.z, kBits[values[i]]);
        } else {
            world.store->SetBlockBits(sequence.block_x[i], sequence.block_y[i], kBits[values[i]]);
        }
    };
    if (timed) {
        *timing = TimeWindow(sequence.chunk.size(), op);
    } else {
        for (std::size_t i = 0; i < sequence.chunk.size(); ++i) {
            op(i);
        }
    }
}

enum class ReplicaLookup { kPinned, kHandoff };
constexpr auto kSeedSweepLookup = ReplicaLookup::kPinned;

template <ReplicaLookup mode = ReplicaLookup::kHandoff, typename Maps>
void LookupWindow(Maps& replica, const chunkdb::Geometry& geometry, const Sequence& sequence, WindowTiming* timing) {
    std::uint64_t expected = 0;
    for (const auto chunk : sequence.chunk) {
        expected += chunk;
    }
    std::uint64_t markers = 0;
    auto op = [&](std::size_t i) {
        if constexpr (mode == ReplicaLookup::kPinned) {
            markers += replica.FindPinned(geometry, sequence.chunk_coord[i]);
        } else {
            markers += replica.Find(geometry, sequence.chunk_coord[i]);
        }
    };
    if (timing != nullptr) {
        *timing = TimeWindow(sequence.chunk.size(), op);
    } else {
        for (std::size_t i = 0; i < sequence.chunk.size(); ++i) {
            op(i);
        }
    }
    if (markers != expected) {
        throw std::runtime_error("replica lookups found other chunks than the ones asked for");
    }
}

template <ReplicaLookup mode = ReplicaLookup::kHandoff, typename Maps>
void TimeLookupWindows(Maps& replica, const chunkdb::Geometry& geometry, const Sequence (&sequences)[kSideCount],
    std::size_t run, std::array<WindowTiming, kSideCount>& timings) {
    const bool many_first = run % 2 == 0;
    for (int order = 0; order < kSideCount; ++order) {
        const int side = (order == 0) == many_first ? kMany : kOne;
        LookupWindow<mode>(replica, geometry, sequences[side], &timings[side]);
    }
}

template <typename Op>
double TimeWarmWindow(std::size_t ops, const Op& op) {
    for (std::size_t i = 0; i < ops; ++i) op(i);
    return TimeWindow(ops, op).ns_per_op;
}

std::array<double, kReadStageCount> MeasureReadStages(World& world, const Sequence& one, std::size_t run) {
    const auto& geometry = world.store->geometry();
    const auto ops = one.chunk.size();
    std::array<double, kReadStageCount> times{};
    std::size_t mismatches = 0;
    const auto check_address = [&](std::size_t i, const chunkdb::ChunkCoord& coord, std::size_t index) {
        mismatches += (coord != one.chunk_coord[i] || index != one.local[i]) ? 1U : 0U;
    };
    const auto split = [&] {
        times[kSplitAddress] = TimeWarmWindow(ops, [&](std::size_t i) {
            const auto coord = geometry.BlockToChunk(one.block_x[i], one.block_y[i]);
            const auto [x, y] = geometry.BlockToLocal(one.block_x[i], one.block_y[i]);
            check_address(i, coord, geometry.LocalBlockIndex(x, y));
        });
    };
    const auto combined = [&] {
        times[kCombinedAddress] = TimeWarmWindow(ops, [&](std::size_t i) {
            const auto [coord, index] = geometry.BlockToChunkAndIndex(one.block_x[i], one.block_y[i]);
            check_address(i, coord, index);
        });
    };
    const auto pin = [&] {
        times[kPinnedLookup] = TimeWarmWindow(ops, [&](std::size_t i) {
            mismatches += world.replica.FindPinned(geometry, one.chunk_coord[i]) != one.chunk[i] ? 1U : 0U;
        });
    };
    const auto handoff = [&] {
        times[kHandoffLookup] = TimeWarmWindow(ops, [&](std::size_t i) {
            mismatches += world.replica.Find(geometry, one.chunk_coord[i]) != one.chunk[i] ? 1U : 0U;
        });
    };
    if (run % 2 == 0) {
        split();
        combined();
        pin();
        handoff();
    } else {
        combined();
        split();
        handoff();
        pin();
    }
    const auto resident = chunkdb::ChunkMapBenchAccess::PinResident(*world.store, one.chunk_coord.front());
    if (!resident) throw std::logic_error("point read breakdown requires a resident chunk");
    const auto time_lock = [&](const auto& acquire) {
        return TimeWarmWindow(ops, [&](std::size_t i) {
            const auto lock = acquire(resident->mutex);
            const auto index = one.local[i];
            mismatches += (resident->presence_bitmap[index / 8U] & (1U << (index % 8U))) == 0U ? 1U : 0U;
        });
    };
    const auto time_lock_pair = [&](ReadStage statement, ReadStage point) {
        const auto time_statement = [&] {
            times[statement] = time_lock([](auto& mutex) { return chunkdb::LockStatementChunkShared(mutex); });
        };
        const auto time_point = [&] {
            times[point] = time_lock([](auto& mutex) { return chunkdb::LockPointReadChunk(mutex); });
        };
        if (run % 2 == 0) {
            time_statement();
            time_point();
        } else {
            time_point();
            time_statement();
        }
    };
    time_lock_pair(kStatementLockIdle, kPointLockIdle);
    {
        chunkdb::StatementControl control(chunkdb::StatementControl::Clock::now(), 0U);
        if (!control.Start()) throw std::logic_error("point read breakdown failed to start a statement");
        const chunkdb::ScopedStatementControl scope(&control);
        time_lock_pair(kStatementLockActive, kPointLockActive);
    }
    const auto state = world.store->ReadChunkState(one.chunk_coord.front());
    const auto expected = world.shadow.Values(one);
    times[kExtractBits] = TimeWarmWindow(ops, [&](std::size_t i) {
        const auto bits = chunkdb::BitCodec::ExtractBits(state.payload, one.local[i] * kBlockBits, kBlockBits);
        mismatches += bits != kBits[expected[i]] ? 1U : 0U;
    });
    if (mismatches != 0U) throw std::logic_error("point read breakdown found an unexpected address or value");
    return times;
}

template <typename Maps, typename MakeLargeQuery = std::identity, typename MakeRegularQuery = std::identity>
LookupStageTimes MeasureMapHits(Maps& maps, const chunkdb::Geometry& geometry, const Sequence& one,
    const std::vector<chunkdb::LargeChunkCoord>& large_coords,
    const MakeLargeQuery& large_query = {}, const MakeRegularQuery& regular_query = {}) {
    const auto ops = one.chunk_coord.size();
    const auto large = maps.FindLarge(large_coords.front());
    const auto expected = static_cast<std::uint64_t>(one.chunk.front()) * ops * 2U;

    LookupStageTimes times{};
    std::size_t mismatches = 0;
    times[kLargeLookup] = TimeWarmWindow(ops, [&](std::size_t i) {
        mismatches += maps.FindLarge(large_query(large_coords[i])) != large ? 1U : 0U;
    });
    std::uint64_t markers = 0;
    times[kRegularLookup] = TimeWarmWindow(ops, [&](std::size_t i) {
        markers += Maps::FindRegular(*large, regular_query(one.chunk_coord[i]))->marker;
    });
    std::uint64_t combined = 0;
    times[kCombinedLookup] = TimeWarmWindow(ops, [&](std::size_t i) {
        combined += maps.Find(geometry, one.chunk_coord[i], large_query, regular_query);
    });
    if (mismatches != 0 || markers != expected || combined != expected) {
        throw std::logic_error("one-chunk lookup breakdown did not find the expected values");
    }
    return times;
}

template <typename Maps>
MapBreakdown MeasureMaps(Maps& maps, const chunkdb::Geometry& geometry, const Sequence& one,
    const std::vector<chunkdb::LargeChunkCoord>& large_coords) {
    const auto& large_key = large_coords.front();
    return {
        .times = MeasureMapHits(maps, geometry, one, large_coords),
        .large_bucket = maps.LargeBucket(large_key),
        .regular_bucket = InspectBucket(maps.FindLarge(large_key)->chunks, one.chunk_coord.front()),
    };
}

template <bool Reduce, typename Maps>
LookupStageTimes MeasureBucketProbe(Maps& maps, const chunkdb::Geometry& geometry, const Sequence& one,
    const std::vector<chunkdb::LargeChunkCoord>& large_coords,
    const volatile std::size_t& large_value, const volatile std::size_t& regular_value) {
    return MeasureMapHits(maps, geometry, one, large_coords,
        [&](const chunkdb::LargeChunkCoord& key) { return BucketHeadQuery<chunkdb::LargeChunkCoord, Reduce>{key, large_value}; },
        [&](const chunkdb::ChunkCoord& key) { return BucketHeadQuery<chunkdb::ChunkCoord, Reduce>{key, regular_value}; });
}

template <typename RegularHash, typename LargeHash>
QueryHashMeasurement MeasureQueryHashes(const chunkdb::Geometry& geometry, const Sequence& one, std::size_t chunks,
    const std::vector<chunkdb::LargeChunkCoord>& large_coords, const RegularHash& regular_hash,
    const LargeHash& large_hash, float registry_load_factor, const MapBreakdown& head_counts, std::size_t run) {
    using LargeKey = chunkdb::LargeChunkCoord;
    using RegularKey = chunkdb::ChunkCoord;
    using Maps = ReplicaMaps<QueryHasher<RegularHash>, QueryHasher<LargeHash>, QueryEqual>;
    const auto& large_key = large_coords.front();
    const auto& regular_key = one.chunk_coord.front();
    // The sequence repeats one key. Keep the hash values opaque to the
    // optimizer so both modes perform the bucket reduction on a runtime value.
    const volatile std::size_t large_code = large_hash(large_key);
    const volatile std::size_t regular_code = regular_hash(regular_key);
    const QueryHasher<RegularHash> query_regular_hash(regular_hash);
    const QueryHasher<LargeHash> query_large_hash(large_hash);
    Maps full(query_regular_hash, query_large_hash, registry_load_factor);
    Maps head(query_regular_hash, query_large_hash, registry_load_factor);
    for (std::uint32_t index = 0; index < chunks; ++index) full.Insert(geometry, ChunkOf(index), index);

    QueryHashMeasurement result;
    const auto measure = [&](Maps& maps, QueryHashBreakdown& layout) {
        layout.large_bucket = maps.LargeBucket(large_key);
        layout.regular_bucket = InspectBucket(maps.FindLarge(large_key)->chunks, regular_key);
        const auto live = [&] {
            layout.times[kLiveQuery] = MeasureMapHits(maps, geometry, one, large_coords,
                [](const LargeKey& key) { return HashQuery<LargeKey, false>{key}; },
                [](const RegularKey& key) { return HashQuery<RegularKey, false>{key}; });
        };
        const auto precomputed = [&] {
            layout.times[kPrecomputedQuery] = MeasureMapHits(maps, geometry, one, large_coords,
                [&](const LargeKey& key) { return HashQuery<LargeKey, true>{key, &large_code}; },
                [&](const RegularKey& key) { return HashQuery<RegularKey, true>{key, &regular_code}; });
        };
        if (run % 2 != 0) {
            precomputed();
            live();
        } else {
            live();
            precomputed();
        }
    };
    measure(full, result.layouts[kQueryFull]);
    head.Insert(geometry, regular_key, one.chunk.front());
    head.SetBucketCounts(large_key, head_counts.large_bucket.count, head_counts.regular_bucket.count);
    measure(head, result.layouts[kQueryHead]);

    const auto& head_layout = result.layouts[kQueryHead];
    const auto& large = head_layout.large_bucket;
    const auto& regular = head_layout.regular_bucket;
    if (large_code % large.count != large.index || regular_code % regular.count != regular.index) {
        throw std::logic_error("query-hash bucket probe requires modulo bucket indexing");
    }
    const volatile std::size_t large_index = large.index;
    const volatile std::size_t regular_index = regular.index;
    const auto modes = result.bucket_probes.size();
    // Shift the starting probe after each cycle so its order varies independently of the hasher's slot.
    const auto first_probe = (run + run / modes) % modes;
    for (std::size_t offset = 0; offset < modes; ++offset) {
        const auto mode = (first_probe + offset) % modes;
        switch (mode) {
            case kModuloFull:
                result.bucket_probes[mode] = MeasureBucketProbe<true>(head, geometry, one, large_coords,
                    large_code, regular_code);
                break;
            case kModuloSmall:
                result.bucket_probes[mode] = MeasureBucketProbe<true>(head, geometry, one, large_coords,
                    large_index, regular_index);
                break;
            case kBucketIndex:
                result.bucket_probes[mode] = MeasureBucketProbe<false>(head, geometry, one, large_coords,
                    large_index, regular_index);
                break;
        }
    }
    return result;
}

template <typename Operation>
double MeasureHash(const Sequence& one, const Operation& operation) {
    const auto& coords = one.chunk_coord;
    std::size_t hashes = 0;
    const auto time = TimeWarmWindow(coords.size(), [&](std::size_t i) {
        // Volatile reads and a volatile result keep the repeated origin from
        // becoming one loop-invariant hash. The control uses the same accesses.
        const volatile auto& input = coords[i];
        const chunkdb::ChunkCoord coord{input.x, input.y, input.z};
        const volatile std::size_t result = operation(coord);
        hashes += result;
    });
    if (hashes != operation(coords.front()) * coords.size() * 2U) {
        throw std::logic_error("one-chunk hash breakdown did not produce the expected checksum");
    }
    return time;
}

LookupBreakdown MeasureLookupBreakdown(World& world, const Sequence& one, const Args& args,
    std::uint64_t replica_hash_seed, std::size_t run) {
    const auto& geometry = world.store->geometry();
    std::vector<chunkdb::LargeChunkCoord> large_coords;
    large_coords.reserve(one.chunk_coord.size());
    for (const auto& coord : one.chunk_coord) large_coords.push_back(geometry.ChunkToLarge(coord));

    const chunkdb::ChunkCoordHash seeded_hash(replica_hash_seed);
    const chunkdb::LargeChunkCoordHash seeded_large_hash(replica_hash_seed);
    const LegacyCoordHash legacy_hash;
    SeededReplicaMaps seeded(seeded_hash, seeded_large_hash, kNodeRegistryLoadFactor);
    LegacyReplicaMaps legacy(legacy_hash, legacy_hash);
    for (std::uint32_t index = 0; index < args.chunks; ++index) {
        seeded.Insert(geometry, ChunkOf(index), index);
        legacy.Insert(geometry, ChunkOf(index), index);
    }

    LookupBreakdown result;
    result.read_stages = MeasureReadStages(world, one, run);
    result.maps[kSeededFull] = MeasureMaps(seeded, geometry, one, large_coords);
    result.maps[kLegacyFull] = MeasureMaps(legacy, geometry, one, large_coords);

    SeededReplicaMaps seeded_head(seeded_hash, seeded_large_hash, kNodeRegistryLoadFactor);
    LegacyReplicaMaps legacy_head(legacy_hash, legacy_hash);
    const auto& full = result.maps[kSeededFull];
    const auto prepare_head = [&](auto& maps) {
        maps.Insert(geometry, one.chunk_coord.front(), one.chunk.front());
        maps.SetBucketCounts(large_coords.front(), full.large_bucket.count, full.regular_bucket.count);
    };
    prepare_head(seeded_head);
    prepare_head(legacy_head);
    result.maps[kSeededHead] = MeasureMaps(seeded_head, geometry, one, large_coords);
    result.maps[kLegacyHead] = MeasureMaps(legacy_head, geometry, one, large_coords);
    result.hashes[kSeededHash] = MeasureHash(one, seeded_hash);
    result.hashes[kLegacyHash] = MeasureHash(one, legacy_hash);
    result.hashes[kHashControl] = MeasureHash(one, [](const chunkdb::ChunkCoord& coord) {
        return static_cast<std::size_t>(coord.x);
    });
    if (args.lookup_query_hash) {
        const PreviousCoordHash previous_hash{replica_hash_seed};
        result.query_hash_order = kQueryHashOrders[run % kQueryHashOrders.size()];
        const auto measure = [&](QueryHash hash, const auto& regular_hash, const auto& large_hash) {
            const auto load_factor = hash == kQuerySeeded ? kNodeRegistryLoadFactor : kReferenceRegistryLoadFactor;
            result.query_hashes[hash] = MeasureQueryHashes(geometry, one, args.chunks, large_coords,
                regular_hash, large_hash, load_factor, full, run);
        };
        for (const auto hash : result.query_hash_order) {
            switch (hash) {
                case kQuerySeeded: measure(hash, seeded_hash, seeded_large_hash); break;
                case kQueryLegacy: measure(hash, legacy_hash, legacy_hash); break;
                case kQueryPrevious: measure(hash, previous_hash, previous_hash); break;
            }
        }
    }
    return result;
}

void RequireUnchanged(const chunkdb::StoreRuntimeStats& before, const chunkdb::StoreRuntimeStats& after) {
    if (after.unique_loaded_chunks != before.unique_loaded_chunks || after.evictions != before.evictions ||
        after.checkpoints != before.checkpoints || after.wal_batch_flushes != before.wal_batch_flushes) {
        throw std::runtime_error(
            "the timed windows loaded, evicted, checkpointed or flushed chunks; the cache was not warm");
    }
}

template <bool Mixed3D>
RunResult RunOnce(const Args& args, const std::filesystem::path& workspace, std::size_t run,
    const Sequence (&sequences)[kSideCount], std::uint64_t replica_hash_seed) {
    // Declared before the store, so the store is closed before its
    // directory is deleted.
    const OwnedDataDir dir(workspace / ("run-" + std::to_string(run)), args.keep_data);

    World world{
        .store = std::make_unique<chunkdb::ChunkStore>(
            BuildStoreConfig(dir.path(), args.chunks, Mixed3D ? kMixed3DGeometry : kBenchGeometry)),
        .shadow = Shadow(args.chunks),
        .replica = {chunkdb::ChunkCoordHash(replica_hash_seed), chunkdb::LargeChunkCoordHash(replica_hash_seed)},
    };
    const chunkdb::Geometry& geometry = world.store->geometry();

    // Every block present with value 0, chunks loaded in index order.
    std::string chunk_bits;
    if constexpr (!Mixed3D) {
        for (std::size_t block = 0; block < kBlocksPerChunk; ++block) {
            chunk_bits += kBits[0];
        }
    }
    for (std::uint32_t index = 0; index < args.chunks; ++index) {
        const auto coord = ChunkOf(index, Mixed3D);
        if constexpr (Mixed3D) {
            for (std::int64_t y = 0; y < kChunkSide; ++y) {
                for (std::int64_t x = 0; x < kChunkSide; ++x) {
                    world.store->SetBlockBits3D(coord.x * kChunkSide + x, coord.y * kChunkSide + y, coord.z, kBits[0]);
                }
            }
        } else {
            world.store->SetChunkBits(coord.x, coord.y, chunk_bits);
        }
        world.replica.Insert(geometry, coord, index);
    }
    if constexpr (Mixed3D) {
        const auto state = world.store->ReadChunkState(kMixed3DOrigin);
        if (!state.written || state.presence_bitmap.size() != kBlocksPerChunk / 8U ||
            !std::all_of(state.presence_bitmap.begin(), state.presence_bitmap.end(),
                [](std::uint8_t byte) { return byte == 0xff; })) {
            throw std::runtime_error("mixed 3D point writes did not populate the expected chunk");
        }
        if (run == 0U) {
            std::cout << "mixed_3d_engine_chunk=" << kMixed3DOrigin.x << ',' << kMixed3DOrigin.y << ','
                      << kMixed3DOrigin.z << '\n';
        }
    }

    // Untimed passes of every window; the barrier empties the WAL batches
    // and keeps their capacity.
    for (int side = 0; side < kSideCount; ++side) {
        WriteWindow<Mixed3D>(world, sequences[side], false, nullptr);
    }
    world.store->WalBarrier();
    for (int side = 0; side < kSideCount; ++side) {
        ReadWindow<Mixed3D>(world, sequences[side], false, nullptr);
        LookupWindow(world.replica, geometry, sequences[side], nullptr);
    }

    const auto before = world.store->RuntimeStats();
    RunResult result;
    auto& timings = result.timings;
    const bool many_first = run % 2 == 0;
    for (int order = 0; order < kSideCount; ++order) {
        const int side = (order == 0) == many_first ? kMany : kOne;
        ReadWindow<Mixed3D>(world, sequences[side], true, &timings[kRead][side]);
    }
    for (int order = 0; order < kSideCount; ++order) {
        const int side = (order == 0) == many_first ? kMany : kOne;
        WriteWindow<Mixed3D>(world, sequences[side], true, &timings[kWrite][side]);
    }
    TimeLookupWindows(world.replica, geometry, sequences, run, timings[kLookup]);
    if constexpr (Mixed3D) {
        // Check the timed writes as well as the warm-up writes.
        for (const auto& sequence : sequences) ReadWindow<Mixed3D>(world, sequence, false, nullptr);
    }
    RequireUnchanged(before, world.store->RuntimeStats());

    if constexpr (!Mixed3D) {
        if (args.lookup_breakdown) {
            result.lookup = MeasureLookupBreakdown(world, sequences[kOne], args, replica_hash_seed, run);
        }
    }
    return result;
}

struct Spread {
    double median = 0.0;
    double min = 0.0;
    double max = 0.0;
};

Spread SpreadOf(const std::vector<double>& values) {
    return Spread{
        .median = Median(values),
        .min = *std::min_element(values.begin(), values.end()),
        .max = *std::max_element(values.begin(), values.end()),
    };
}

void PrintSpread(const char* metric, const char* side, std::size_t runs, const Spread& spread,
    const char* hash = nullptr, const char* layout = nullptr, const char* query_hash = nullptr) {
    std::cout << "summary metric=" << metric << " side=" << side << " runs=" << runs << std::fixed
              << std::setprecision(1) << " median_ns_per_op=" << spread.median << " min_ns_per_op=" << spread.min
              << " max_ns_per_op=" << spread.max;
    if (hash) std::cout << " hash=" << hash;
    if (layout) std::cout << " layout=" << layout;
    if (query_hash) std::cout << " query_hash=" << query_hash;
    std::cout << '\n';
}

void PrintBucket(const char* map, const BucketPosition& bucket, const char* hash, const char* layout,
    const char* prefix = "bucket", std::size_t run = 0) {
    std::cout << prefix << " map=" << map << " side=one index=" << bucket.index << " count=" << bucket.count
              << " occupants=" << bucket.occupants << " predecessors=" << bucket.predecessors.size()
              << " hash=" << hash << " layout=" << layout << " keys=";
    if (bucket.predecessors.empty()) std::cout << '-';
    for (const auto& coord : bucket.predecessors) {
        std::cout << '(' << coord.x << ',' << coord.y << ',' << coord.z << ')';
    }
    if (run != 0) std::cout << " run=" << run;
    std::cout << '\n';
}

struct QuerySamples {
    std::array<std::array<std::array<QueryTimingSamples, kLookupStageCount>,
        kQueryLayoutCount>, kQuerySeriesCount> hashes{};
    std::array<std::array<std::array<std::vector<double>, kLookupStageCount>,
        kBucketProbeSeriesCount>, kQuerySeriesCount> bucket_probes{};
};

void RecordBucketProbes(QuerySamples& samples, const LookupBreakdown& lookup) {
    for (int hash = 0; hash < kQueryHashCount; ++hash) {
        const auto& probes = lookup.query_hashes[hash].bucket_probes;
        auto& series = samples.bucket_probes[hash];
        for (int stage = 0; stage < kLookupStageCount; ++stage) {
            for (int mode = 0; mode < kBucketProbeModeCount; ++mode) {
                series[mode][stage].push_back(probes[mode][stage]);
            }
            series[kFullMinusSmall][stage].push_back(probes[kModuloFull][stage] - probes[kModuloSmall][stage]);
            series[kSmallMinusIndex][stage].push_back(probes[kModuloSmall][stage] - probes[kBucketIndex][stage]);
        }
    }
    const auto& legacy = lookup.query_hashes[kQueryLegacy].bucket_probes[kBucketIndex];
    for (int stage = 0; stage < kLookupStageCount; ++stage) {
        samples.bucket_probes[kSeededQueryGap][kBucketIndex][stage].push_back(
            lookup.query_hashes[kQuerySeeded].bucket_probes[kBucketIndex][stage] - legacy[stage]);
        samples.bucket_probes[kPreviousQueryGap][kBucketIndex][stage].push_back(
            lookup.query_hashes[kQueryPrevious].bucket_probes[kBucketIndex][stage] - legacy[stage]);
    }
}

void RecordQueryHashes(QuerySamples& samples, const LookupBreakdown& lookup, std::size_t run) {
    const auto& order = lookup.query_hash_order;
    std::cout << "query_hash_order run=" << run + 1 << " hashers=" << kQueryHashNames[order[0]] << ','
              << kQueryHashNames[order[1]] << ',' << kQueryHashNames[order[2]] << '\n';
    const auto& native = lookup.maps[kSeededFull];
    PrintBucket("large", native.large_bucket, "seeded", "full", "lookup_bucket", run + 1);
    PrintBucket("regular", native.regular_bucket, "seeded", "full", "lookup_bucket", run + 1);
    for (int layout = 0; layout < kQueryLayoutCount; ++layout) {
        for (int hash = 0; hash < kQueryHashCount; ++hash) {
            const auto& map = lookup.query_hashes[hash].layouts[layout];
            if (run == 0) {
                PrintBucket("large", map.large_bucket, kQueryHashNames[hash], kQueryLayoutNames[layout], "query_bucket");
                PrintBucket("regular", map.regular_bucket, kQueryHashNames[hash], kQueryLayoutNames[layout], "query_bucket");
            }
            for (int stage = 0; stage < kLookupStageCount; ++stage) {
                auto& stage_samples = samples.hashes[hash][layout][stage];
                stage_samples.live.push_back(map.times[kLiveQuery][stage]);
                stage_samples.precomputed.push_back(map.times[kPrecomputedQuery][stage]);
            }
        }
        const auto& legacy = lookup.query_hashes[kQueryLegacy].layouts[layout].times;
        const auto record_gap = [&](QueryHash hash, QuerySeries gap) {
            const auto& times = lookup.query_hashes[hash].layouts[layout].times;
            for (int stage = 0; stage < kLookupStageCount; ++stage) {
                samples.hashes[gap][layout][stage].RecordGap(times[kLiveQuery][stage] - legacy[kLiveQuery][stage],
                    times[kPrecomputedQuery][stage] - legacy[kPrecomputedQuery][stage]);
            }
        };
        record_gap(kQuerySeeded, kSeededQueryGap);
        record_gap(kQueryPrevious, kPreviousQueryGap);
    }
    RecordBucketProbes(samples, lookup);
}

void PrintQueryHashes(const QuerySamples& samples, std::size_t runs) {
    for (int hash = 0; hash < kQuerySeriesCount; ++hash) {
        for (int layout = 0; layout < kQueryLayoutCount; ++layout) {
            for (int stage = 0; stage < kLookupStageCount; ++stage) {
                const auto& stage_samples = samples.hashes[hash][layout][stage];
                const auto print = [&](const char* mode, const std::vector<double>& values) {
                    PrintSpread(kLookupStageNames[stage], "one", runs, SpreadOf(values),
                        kQueryHashNames[hash], kQueryLayoutNames[layout], mode);
                };
                print("live", stage_samples.live);
                print("precomputed", stage_samples.precomputed);
                if (hash >= kQueryHashCount) {
                    print("paired-saving", stage_samples.paired_savings);
                }
            }
        }
        for (int mode = 0; mode < kBucketProbeSeriesCount; ++mode) {
            if (hash >= kQueryHashCount && mode != kBucketIndex) continue;
            for (int stage = 0; stage < kLookupStageCount; ++stage) {
                PrintSpread(kLookupStageNames[stage], "one", runs, SpreadOf(samples.bucket_probes[hash][mode][stage]),
                    kQueryHashNames[hash], "head", kBucketProbeNames[mode]);
            }
        }
    }
}

enum SeedSweepVariant { kSweepCurrent, kSweepPreviousLoad, kSweepPreviousMixer, kSweepFlat, kSweepVariantCount };
constexpr const char* kSweepVariantNames[kSweepVariantCount] = {"current", "previous-load", "previous-mixer", "flat"};
constexpr float kSweepLoadFactors[kSweepVariantCount] = {kNodeRegistryLoadFactor, kReferenceRegistryLoadFactor,
    kReferenceRegistryLoadFactor, Registry<true, chunkdb::ChunkCoord, ReplicaChunk, chunkdb::ChunkCoordHash>::kMaxLoadFactor};

struct RegistryPosition {
    std::size_t index = 0;
    std::size_t count = 0;
    std::optional<std::size_t> depth{};
};

template <typename Map>
RegistryPosition InspectRegistry(const Map& map, const typename Map::key_type& key) {
    if constexpr (requires { map.probe_distance(key); }) {
        return {map.bucket(key), map.bucket_count(), map.probe_distance(key)};
    } else {
        const auto position = InspectBucket(map, key);
        return {position.index, position.count, position.predecessors.size()};
    }
}

struct SeedLookupSamples {
    std::array<std::vector<double>, kSideCount> windows{};
    RegistryPosition large{};
    RegistryPosition regular{};
};

template <typename Maps>
void SampleLookupSeed(Maps& replica, const chunkdb::Geometry& geometry, const Sequence (&sequences)[kSideCount],
    const Args& args, std::size_t run, SeedLookupSamples& samples) {
    for (std::uint32_t index = 0; index < args.chunks; ++index) replica.Insert(geometry, ChunkOf(index), index);
    for (const auto& sequence : sequences) LookupWindow<kSeedSweepLookup>(replica, geometry, sequence, nullptr);
    std::array<WindowTiming, kSideCount> timings{};
    TimeLookupWindows<kSeedSweepLookup>(replica, geometry, sequences, run, timings);
    for (int side = 0; side < kSideCount; ++side) samples.windows[side].push_back(timings[side].ns_per_op);
    if (run == 0) {
        const auto& key = sequences[kOne].chunk_coord.front();
        const auto large_key = geometry.ChunkToLarge(key);
        samples.large = InspectRegistry(replica.LargeRegistry(), large_key);
        samples.regular = InspectRegistry(replica.FindLarge(large_key)->chunks, key);
    }
}

void PrintSeedDistribution(const char* variant, const char* side, const char* depth, std::vector<double>& medians) {
    if (medians.empty()) return;
    std::sort(medians.begin(), medians.end());
    std::cout << "lookup_seed_distribution variant=" << variant << " side=" << side << " depth=" << depth
              << " seeds=" << medians.size() << std::fixed << std::setprecision(1)
              << " min_ns_per_op=" << medians.front()
              << " median_ns_per_op=" << chunkdb::bench::PercentileFromSorted(medians, 50.0)
              << " p90_ns_per_op=" << chunkdb::bench::PercentileFromSorted(medians, 90.0)
              << " max_ns_per_op=" << medians.back() << '\n';
}

constexpr std::size_t kMeasuredDepths = 3U;

template <typename Key>
using RegistryEntries = std::vector<std::pair<Key, std::shared_ptr<ReplicaChunk>>>;

class RegistryAllocationCounter final : public std::pmr::memory_resource {
  public:
    std::size_t bytes = 0U;

  private:
    void* do_allocate(std::size_t size, std::size_t alignment) override {
        auto* result = std::pmr::new_delete_resource()->allocate(size, alignment);
        bytes += size;
        return result;
    }
    void do_deallocate(void* address, std::size_t size, std::size_t alignment) override {
        bytes -= size;
        std::pmr::new_delete_resource()->deallocate(address, size, alignment);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

template <typename Key, typename Hash>
std::size_t NodeRegistryBytes(const RegistryEntries<Key>& entries, const Hash& hash, float load_factor) {
    RegistryAllocationCounter counter;
    using Map = std::pmr::unordered_map<Key, std::shared_ptr<ReplicaChunk>, Hash>;
    Map map(0U, hash, typename Map::allocator_type(&counter));
    map.max_load_factor(load_factor);
    for (const auto& [key, owner] : entries) map.emplace(key, owner);
    return counter.bytes;
}

template <typename Map>
auto RegistryDepths(const Map& map) {
    std::map<typename Map::key_type, std::size_t> depths;
    if constexpr (requires { Map::kMaxLoadFactor; }) {
        for (const auto& [key, owner] : map) {
            const auto depth = map.probe_distance(key);
            if (depth && *depth < kMeasuredDepths) depths.emplace(key, *depth);
        }
    } else {
        // Same chain ordering as InspectBucket, without rescanning for each key.
        std::vector<std::size_t> bucket_depth(map.bucket_count());
        for (const auto& [key, owner] : map) {
            const auto depth = bucket_depth[map.bucket(key)]++;
            if (depth < kMeasuredDepths) depths.emplace(key, depth);
        }
    }
    return depths;
}

template <typename Key>
struct DepthSamples {
    std::array<std::optional<Key>, kMeasuredDepths> keys{};
    std::array<std::vector<double>, kMeasuredDepths> lookups{};
};

template <typename Key>
struct RegistrySamples {
    DepthSamples<Key> natural{};
    DepthSamples<Key> controlled{};
    std::vector<double> insert{};
    std::vector<double> erase{};
    std::vector<double> scan{};
    std::vector<double> sparse_scan{};
    std::vector<double> empty_scan{};
    std::size_t bytes = 0U;
};

template <typename Map, typename Key>
double TimeRegistryInsert(Map& map, const RegistryEntries<Key>& entries) {
    const auto started = Clock::now();
    for (const auto& [key, owner] : entries) map.emplace(key, owner);
    const auto ns = std::chrono::duration<double, std::nano>(Clock::now() - started).count();
    if (map.size() != entries.size()) throw std::logic_error("registry insert lost an entry");
    return ns / static_cast<double>(entries.size());
}

template <typename Map, typename Key>
void SampleRegistryLookups(Map& map, std::size_t ops, DepthSamples<Key>& samples) {
    std::mutex mutex;
    for (std::size_t depth = 0; depth < kMeasuredDepths; ++depth) {
        if (!samples.keys[depth]) continue;
        const auto& key = *samples.keys[depth];
        const auto expected = FindReplicaOwner(map, key, "registry fixture has no probe key");
        std::vector<Key> queries(ops, key);
        std::size_t mismatches = 0U;
        samples.lookups[depth].push_back(TimeWarmWindow(ops, [&](std::size_t index) {
            std::lock_guard lock(mutex);
            mismatches += FindReplicaOwner(map, queries[index], "registry lookup missed") != expected;
        }));
        if (mismatches != 0U) throw std::logic_error("registry lookup found a different owner");
    }
}

template <typename Map>
double TimeRegistryScan(const Map& map, std::mutex& mutex, std::size_t ops, std::uint64_t expected) {
    const auto entries = map.size();
    const auto passes = std::max<std::size_t>(1U, ops / std::max<std::size_t>(1U, entries));
    std::uint64_t markers = 0U;
    std::size_t visited = 0U;
    const auto scan_started = Clock::now();
    for (std::size_t pass = 0; pass < passes; ++pass) {
        std::lock_guard lock(mutex);
        for (const auto& entry : map) {
            markers += entry.second->marker;
            ++visited;
        }
    }
    const auto ns = std::chrono::duration<double, std::nano>(Clock::now() - scan_started).count();
    if (markers != expected * passes || visited != entries * passes)
        throw std::logic_error("registry scan did not enumerate its entries");
    return ns / static_cast<double>(passes);
}

template <typename Map, typename Key>
void SampleRegistry(Map& map, const RegistryEntries<Key>& entries, std::size_t ops, RegistrySamples<Key>& samples) {
    SampleRegistryLookups(map, ops, samples.natural);
    std::mutex mutex;
    std::uint64_t expected = 0U;
    for (const auto& entry : entries) expected += entry.second->marker;
    samples.scan.push_back(TimeRegistryScan(map, mutex, ops, expected));

    const auto erase = [&](std::size_t first, std::size_t last) {
        if (first == last) return 0.0;
        const auto started = Clock::now();
        for (auto i = first; i < last; ++i) {
            std::lock_guard lock(mutex);
            const auto victim = map.find(entries[i].first);
            if (victim == map.end()) throw std::logic_error("registry erase missed its victim");
            if constexpr (requires { map.erase_at(victim); }) map.erase_at(victim);
            else map.erase(victim);
        }
        return std::chrono::duration<double, std::nano>(Clock::now() - started).count();
    };
    const auto last = entries.size() - 1U;
    const auto first_ns = erase(0U, last);
    if (map.size() != 1U) throw std::logic_error("registry drain did not leave exactly one entry");
    samples.sparse_scan.push_back(TimeRegistryScan(map, mutex, ops, entries.back().second->marker));
    const auto last_ns = erase(last, entries.size());
    if (!map.empty()) throw std::logic_error("registry erase left an entry behind");
    samples.empty_scan.push_back(TimeRegistryScan(map, mutex, ops, 0U));
    samples.erase.push_back((first_ns + last_ns) / static_cast<double>(entries.size()));
}

template <typename Node, typename Flat, typename Key>
void SelectDepthKeys(const Node& node, const Flat& flat, DepthSamples<Key>& node_sample, DepthSamples<Key>& flat_sample) {
    const auto node_depth = RegistryDepths(node);
    const auto flat_depth = RegistryDepths(flat);
    for (const auto& [key, depth] : node_depth) {
        if (!node_sample.keys[depth]) node_sample.keys[depth] = key;
        const auto matching = flat_depth.find(key);
        if (!flat_sample.keys[depth] && matching != flat_depth.end() && matching->second == depth) {
            node_sample.keys[depth] = key;
            flat_sample.keys[depth] = key;
        }
    }
    for (const auto& [key, depth] : flat_depth) {
        if (!flat_sample.keys[depth]) flat_sample.keys[depth] = key;
    }
}

template <typename Node, typename Flat, typename Key>
void FillDepthFixture(Node& node, Flat& flat, DepthSamples<Key>& node_sample, DepthSamples<Key>& flat_sample) {
    // Determine the production-hasher bucket counts at three entries, then
    // keep those counts while replacing the temporary keys with colliders.
    const auto owner = std::make_shared<ReplicaChunk>();
    for (std::size_t i = 0; i < kMeasuredDepths; ++i) {
        const Key key{static_cast<std::int64_t>(i), 0, 0};
        node.emplace(key, owner);
        flat.emplace(key, owner);
    }
    for (std::size_t i = 0; i < kMeasuredDepths; ++i) {
        const Key key{static_cast<std::int64_t>(i), 0, 0};
        node.erase(key);
        flat.erase(key);
    }
    std::map<std::pair<std::size_t, std::size_t>, std::vector<Key>> groups;
    // Two keys per bucket pair plus one guarantees some group of three.
    const auto limit = (kMeasuredDepths - 1U) * node.bucket_count() * flat.bucket_count() + 1U;
    for (std::size_t i = 0; i < limit; ++i) {
        const Key key{static_cast<std::int64_t>(i), 0, 0};
        auto& group = groups[{node.bucket(key), flat.bucket(key)}];
        group.push_back(key);
        if (group.size() != kMeasuredDepths) continue;
        for (const auto& collider : group) {
            const auto resident = std::make_shared<ReplicaChunk>(ReplicaChunk{static_cast<std::uint64_t>(collider.x)});
            node.emplace(collider, resident);
            flat.emplace(collider, resident);
        }
        SelectDepthKeys(node, flat, node_sample, flat_sample);
        for (std::size_t depth = 0; depth < kMeasuredDepths; ++depth) {
            if (!node_sample.keys[depth] || !flat_sample.keys[depth])
                throw std::logic_error("controlled registry fixture cannot measure every depth");
        }
        return;
    }
    throw std::logic_error("controlled registry fixture did not find three colliders");
}

template <typename Key, typename Hash>
void SampleRegistryComparison(const RegistryEntries<Key>& entries, const Hash& hash, float load_factor,
    std::size_t ops, bool flat_first, std::array<RegistrySamples<Key>, 2>& samples) {
    auto node = MakeRegistry<Registry<false, Key, ReplicaChunk, Hash>>(hash, load_factor);
    Registry<true, Key, ReplicaChunk, Hash> flat(hash);
    auto& [node_sample, flat_sample] = samples;
    const auto in_order = [&](const auto& operation) {
        if (flat_first) operation(flat, flat_sample);
        operation(node, node_sample);
        if (!flat_first) operation(flat, flat_sample);
    };
    in_order([&](auto& map, auto& sample) { sample.insert.push_back(TimeRegistryInsert(map, entries)); });

    if (node_sample.insert.size() == 1U) {
        SelectDepthKeys(node, flat, node_sample.natural, flat_sample.natural);
        node_sample.bytes = NodeRegistryBytes(entries, hash, load_factor);
        flat_sample.bytes = flat.allocation_bytes();
    }
    in_order([&](auto& map, auto& sample) { SampleRegistry(map, entries, ops, sample); });

    // Fresh maps isolate the three-entry control from the high-water capacity.
    auto node_control = MakeRegistry<Registry<false, Key, ReplicaChunk, Hash>>(hash, load_factor);
    Registry<true, Key, ReplicaChunk, Hash> flat_control(hash);
    node_sample.controlled.keys = {};
    flat_sample.controlled.keys = {};
    FillDepthFixture(node_control, flat_control, node_sample.controlled, flat_sample.controlled);
    if (flat_first) SampleRegistryLookups(flat_control, ops, flat_sample.controlled);
    SampleRegistryLookups(node_control, ops, node_sample.controlled);
    if (!flat_first) SampleRegistryLookups(flat_control, ops, flat_sample.controlled);
}

template <typename Key>
void PrintRegistryComparison(std::uint64_t seed, const char* registry, std::size_t size,
    const std::array<RegistrySamples<Key>, 2>& samples) {
    for (std::size_t i = 0; i < samples.size(); ++i) {
        const auto& sample = samples[i];
        const auto prefix = [&](std::size_t entries) {
            std::cout << "lookup_registry seed=" << seed << " map=" << registry << " variant="
                      << (i == 0U ? "current" : "flat") << " entries=" << entries;
        };
        const auto print_depths = [&](const DepthSamples<Key>& depths, bool controlled) {
            for (std::size_t depth = 0; depth < kMeasuredDepths; ++depth) {
                prefix(controlled ? kMeasuredDepths : size);
                if (controlled) std::cout << " fixture=controlled";
                std::cout << " metric=lookup depth=" << depth;
                if (depths.keys[depth]) {
                    const auto& key = *depths.keys[depth];
                    std::cout << " key=(" << key.x << ',' << key.y << ',' << key.z << ") median_ns_per_op="
                              << Median(depths.lookups[depth]);
                } else {
                    std::cout << " available=0";
                }
                std::cout << '\n';
            }
        };
        print_depths(sample.natural, false);
        print_depths(sample.controlled, true);
        const std::array metrics{std::pair{"insert", &sample.insert}, std::pair{"erase", &sample.erase},
                                 std::pair{"full_iteration", &sample.scan},
                                 std::pair{"sparse_iteration", &sample.sparse_scan},
                                 std::pair{"empty_iteration", &sample.empty_scan}};
        for (const auto& [name, values] : metrics) {
            prefix(size);
            std::cout << " metric=" << name << " median_ns_per_op=" << Median(*values) << '\n';
        }
        prefix(size);
        std::cout << " bytes_per_entry=" << static_cast<double>(sample.bytes) / static_cast<double>(size) << '\n';
    }
}

constexpr std::size_t kTailStressBuckets = 16384U;
constexpr std::size_t kTailStressEntries = kTailStressBuckets / 4U + 1U;
constexpr std::size_t kTailStressOverflow = 32U;

struct TailStressHash {
    chunkdb::LargeChunkCoordHash seeded;

    std::size_t operator()(const chunkdb::LargeChunkCoord& key) const noexcept {
        // Force the low bits only in this fixture. The production hash path
        // and all of the layout comparison fixtures use the unmodified hash.
        constexpr auto mask = kTailStressBuckets - 1U;
        return (seeded(key) & ~mask) | (static_cast<std::size_t>(key.y) & mask);
    }
};

struct TailGrowthSamples {
    std::vector<double> insert{};
    std::vector<double> growth{};
    std::size_t reallocations = 0U;
    std::size_t before_bytes = 0U;
    std::size_t after_bytes = 0U;
};

void SampleTailGrowth(std::uint64_t seed, TailGrowthSamples& samples) {
    using StressRegistry = Registry<true, chunkdb::LargeChunkCoord, ReplicaChunk, TailStressHash>;
    StressRegistry flat(TailStressHash{chunkdb::LargeChunkCoordHash{seed}});
    const auto owner = std::make_shared<ReplicaChunk>();
    for (std::size_t i = 0; i < kTailStressEntries; ++i) {
        const auto home = static_cast<std::int64_t>(i + StressRegistry::kMaxProbes);
        flat.emplace({home, home}, owner);
    }
    for (std::size_t i = 0; i < StressRegistry::kMaxProbes; ++i)
        flat.emplace({static_cast<std::int64_t>(i), 0}, owner);

    const auto before_bytes = flat.allocation_bytes();
    auto allocated = before_bytes;
    std::size_t reallocations = 0U;
    double total_ns = 0.0;
    double grow_ns = 0.0;
    std::mutex mutex;
    for (std::size_t i = 0; i < kTailStressOverflow; ++i) {
        const chunkdb::LargeChunkCoord key{static_cast<std::int64_t>(i + StressRegistry::kMaxProbes), 0};
        const auto started = Clock::now();
        const auto [position, inserted] = [&] {
            std::lock_guard lock(mutex);
            return flat.emplace(key, owner);
        }();
        const auto ns = std::chrono::duration<double, std::nano>(Clock::now() - started).count();
        if (!inserted || position->first != key || flat.probe_distance(key))
            throw std::logic_error("tail growth fixture did not insert into overflow");
        total_ns += ns;
        if (flat.allocation_bytes() != allocated) {
            allocated = flat.allocation_bytes();
            grow_ns += ns;
            ++reallocations;
        }
    }
    if (flat.bucket_count() != kTailStressBuckets || reallocations != 1U)
        throw std::logic_error("tail growth fixture did not amortize relocation of the primary array");
    samples.insert.push_back(total_ns / static_cast<double>(kTailStressOverflow));
    samples.growth.push_back(grow_ns);
    samples.reallocations = reallocations;
    samples.before_bytes = before_bytes;
    samples.after_bytes = allocated;
}

void RunLookupSeedSweep(const Args& args, const Sequence (&sequences)[kSideCount]) {
    const chunkdb::Geometry geometry(kBenchGeometry);
    const auto seed_count = args.lookup_seeds.size();
    std::vector<std::array<SeedLookupSamples, kSweepVariantCount>> samples(seed_count);
    RegistryEntries<chunkdb::LargeChunkCoord> large_entries;
    RegistryEntries<chunkdb::ChunkCoord> regular_entries;
    std::set<chunkdb::LargeChunkCoord> seen;
    const auto first_large = geometry.ChunkToLarge(ChunkOf(0U));
    for (std::uint32_t index = 0; index < args.chunks; ++index) {
        const auto coord = ChunkOf(index);
        const auto large = geometry.ChunkToLarge(coord);
        if (seen.insert(large).second) large_entries.emplace_back(large, std::make_shared<ReplicaChunk>(ReplicaChunk{index}));
        if (large == first_large) regular_entries.emplace_back(coord, std::make_shared<ReplicaChunk>(ReplicaChunk{index}));
    }
    std::vector<std::array<RegistrySamples<chunkdb::LargeChunkCoord>, 2>> large_samples(seed_count);
    std::vector<std::array<RegistrySamples<chunkdb::ChunkCoord>, 2>> regular_samples(seed_count);
    std::vector<TailGrowthSamples> tail_samples(seed_count);
    std::cout << "lookup_seed_sweep seeds=" << seed_count << " chunks=" << args.chunks << " ops=" << args.ops
              << " segment_ops=" << kSegmentOps << " runs_per_seed=" << args.runs << " profile_seed=" << kSeed
              << " lookup_owners=" << (kSeedSweepLookup == ReplicaLookup::kPinned ? "pinned" : "handoff") << '\n';
    for (std::size_t run = 0; run < args.runs; ++run) {
        for (std::size_t offset = 0; offset < seed_count; ++offset) {
            const auto i = (run % seed_count + offset) % seed_count;
            const auto seed = args.lookup_seeds[i];
            for (std::size_t order = 0; order < kSweepVariantCount; ++order) {
                const auto variant = (run % kSweepVariantCount + i % kSweepVariantCount + order) % kSweepVariantCount;
                const auto load_factor = kSweepLoadFactors[variant];
                auto& sample = samples[i][variant];
                if (variant == kSweepPreviousMixer) {
                    const PreviousCoordHash hash{seed};
                    PreviousReplicaMaps replica(hash, hash, load_factor);
                    SampleLookupSeed(replica, geometry, sequences, args, run, sample);
                } else if (variant == kSweepFlat) {
                    FlatReplicaMaps replica{chunkdb::ChunkCoordHash{seed}, chunkdb::LargeChunkCoordHash{seed}};
                    SampleLookupSeed(replica, geometry, sequences, args, run, sample);
                } else {
                    SeededReplicaMaps replica{chunkdb::ChunkCoordHash{seed}, chunkdb::LargeChunkCoordHash{seed}, load_factor};
                    SampleLookupSeed(replica, geometry, sequences, args, run, sample);
                }
            }
            const auto flat_first = (run + i) % 2U != 0U;
            SampleRegistryComparison(large_entries, chunkdb::LargeChunkCoordHash{seed}, kNodeRegistryLoadFactor,
                args.ops, flat_first, large_samples[i]);
            SampleRegistryComparison(regular_entries, chunkdb::ChunkCoordHash{seed}, kReferenceRegistryLoadFactor,
                args.ops, flat_first, regular_samples[i]);
            SampleTailGrowth(seed, tail_samples[i]);
        }
    }
    constexpr std::array kDepthNames{"0", "1", "2", "3+", "overflow"};
    const auto depth_name = [](std::optional<std::size_t> depth) {
        return depth ? std::to_string(*depth) : std::string("overflow");
    };
    for (int variant = 0; variant < kSweepVariantCount; ++variant) {
        const auto* name = kSweepVariantNames[variant];
        std::array<std::vector<double>, kSideCount> medians{};
        std::array<std::vector<double>, kDepthNames.size()> one_by_depth{};
        for (std::size_t i = 0; i < seed_count; ++i) {
            const auto& sample = samples[i][variant];
            const auto depth = sample.large.depth && sample.regular.depth
                ? std::min(*sample.large.depth + *sample.regular.depth, one_by_depth.size() - 2U)
                : one_by_depth.size() - 1U;
            for (int side = 0; side < kSideCount; ++side) {
                const auto spread = SpreadOf(sample.windows[side]);
                medians[side].push_back(spread.median);
                if (side == kOne) one_by_depth[depth].push_back(spread.median);
                std::cout << "lookup_seed seed=" << args.lookup_seeds[i] << " variant=" << name << " side=" << kSideNames[side]
                          << std::fixed << std::setprecision(1) << " registry_max_load_factor=" << kSweepLoadFactors[variant]
                          << " large_index=" << sample.large.index << " large_buckets=" << sample.large.count
                          << " large_predecessors=" << depth_name(sample.large.depth)
                          << " regular_index=" << sample.regular.index << " regular_buckets=" << sample.regular.count
                          << " regular_predecessors=" << depth_name(sample.regular.depth)
                          << " median_ns_per_op=" << spread.median << " min_ns_per_op=" << spread.min
                          << " max_ns_per_op=" << spread.max << '\n';
            }
        }
        for (int side = 0; side < kSideCount; ++side) PrintSeedDistribution(name, kSideNames[side], "all", medians[side]);
        for (std::size_t depth = 0; depth < one_by_depth.size(); ++depth) {
            PrintSeedDistribution(name, "one", kDepthNames[depth], one_by_depth[depth]);
        }
    }
    for (std::size_t i = 0; i < seed_count; ++i) {
        PrintRegistryComparison(args.lookup_seeds[i], "large", large_entries.size(), large_samples[i]);
        PrintRegistryComparison(args.lookup_seeds[i], "regular", regular_entries.size(), regular_samples[i]);
        const auto& tail = tail_samples[i];
        std::cout << "lookup_registry_tail seed=" << args.lookup_seeds[i] << " variant=flat buckets=" << kTailStressBuckets
                  << " overflow_inserts=" << kTailStressOverflow << " reallocations=" << tail.reallocations
                  << " before_bytes=" << tail.before_bytes << " after_bytes=" << tail.after_bytes
                  << " median_growth_ns=" << Median(tail.growth) << " median_ns_per_op=" << Median(tail.insert) << '\n';
    }
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const Args args = chunkdb::chunk_map_bench::ParseArgs(argc, argv);
        if (args.help) {
            std::cout << chunkdb::chunk_map_bench::kUsage;
            return 0;
        }
        chunkdb::SetLogLevel(chunkdb::LogLevel::kWarn);

        // One sequence of block positions for both sides; the many side
        // draws each operation's chunk from all chunks, the one side keeps
        // chunk 0.
        std::mt19937_64 rng(kSeed);
        std::vector<std::uint32_t> many_chunks(args.ops);
        std::vector<std::uint16_t> locals(args.ops);
        for (std::size_t i = 0; i < args.ops; ++i) {
            many_chunks[i] = static_cast<std::uint32_t>(rng() % args.chunks);
            locals[i] = static_cast<std::uint16_t>(rng() % kBlocksPerChunk);
        }
        const Sequence sequences[kSideCount] = {
            BuildSequence(many_chunks, locals, args.mixed_3d),
            BuildSequence(std::vector<std::uint32_t>(args.ops, 0U), locals, args.mixed_3d),
        };

        std::cout << "machine os=" << OsName() << " arch=" << ArchName() << " cpu=\"" << CpuName() << "\""
                  << " logical_cpus=" << std::thread::hardware_concurrency() << " compiler=\"" << CompilerName()
                  << "\" build_type=" << CHUNKDB_BENCH_BUILD_TYPE << '\n'
                  << "source commit=" << CHUNKDB_BENCH_SOURCE_COMMIT << " state=" << CHUNKDB_BENCH_SOURCE_STATE
                  << '\n'
                  << std::flush;

        if (!args.lookup_seeds.empty()) {
            RunLookupSeedSweep(args, sequences);
            return 0;
        }
        const auto process_hash_seed = chunkdb::detail::CoordinateHashSeed();
        const auto replica_hash_seed = args.replica_hash_seed.value_or(process_hash_seed);
        std::cout << "hash_seeds coordinate_hash_seed=" << process_hash_seed
                  << " replica_hash_seed=" << replica_hash_seed << '\n';

        std::array<std::array<std::vector<double>, kSideCount + 1>, kMetricCount> values;
        std::array<std::array<std::vector<double>, kLookupStageCount>, kMapVariantCount> lookup_values;
        std::array<std::vector<double>, kHashWindowCount> hash_values;
        std::array<std::vector<double>, kReadStageCount> read_stage_values;
        QuerySamples query_samples;
        const chunkdb::Geometry geometry(args.mixed_3d ? kMixed3DGeometry : kBenchGeometry);
        std::set<chunkdb::LargeChunkCoord> large_chunks;
        for (std::uint32_t index = 0; index < args.chunks; ++index) {
            large_chunks.insert(geometry.ChunkToLarge(ChunkOf(index, args.mixed_3d)));
        }
        const auto& shape = geometry.config();
        std::cout << "profile geometry=" << shape.large_chunk_width_chunks << 'x' << shape.large_chunk_height_chunks;
        if (args.mixed_3d) std::cout << 'x' << shape.large_chunk_depth_chunks;
        std::cout << 'x' << kChunkSide << 'x' << kChunkSide;
        if (args.mixed_3d) std::cout << 'x' << shape.chunk_depth_blocks;
        std::cout << 'x' << kBlockBits << " chunks=" << args.chunks
                  << " large_chunks=" << large_chunks.size() << " grid_width_chunks=" << kGridWidthChunks
                  << " ops=" << args.ops << " segment_ops=" << kSegmentOps << " runs=" << args.runs
                  << " seed=" << kSeed << " durability=relaxed max_loaded_chunks=" << args.chunks * 2
                  << " wal_group_commit_updates=" << kNoThreshold << " checkpoints=off"
                  << " chunk_lock_mode=" << chunkdb::ChunkLockModeName()
                  << " failpoints=" << kFailpoints;
        if (args.mixed_3d) {
            const auto& key = sequences[kOne].chunk_coord.front();
            const auto large = geometry.ChunkToLarge(key);
            std::cout << " one_chunk=" << key.x << ',' << key.y << ',' << key.z
                      << " one_large_chunk=" << large.x << ',' << large.y << ',' << large.z;
        }
        std::cout << '\n';
        const OwnedDataDir workspace(
            chunkdb::bench::WorkspacePath(args.data_dir, "chunkdb-chunk-map-bench"), args.keep_data,
            chunkdb::bench::DataDirCleanup::kEmpty);
        if (args.keep_data) std::cerr << "benchmark data kept in " << workspace.path() << '\n';
        for (std::size_t run = 0; run < args.runs; ++run) {
            const auto result = args.mixed_3d
                ? RunOnce<true>(args, workspace.path(), run, sequences, replica_hash_seed)
                : RunOnce<false>(args, workspace.path(), run, sequences, replica_hash_seed);
            const auto& timings = result.timings;
            for (int metric = 0; metric < kMetricCount; ++metric) {
                for (int side = 0; side < kSideCount; ++side) {
                    const auto& timing = timings[metric][side];
                    values[metric][side].push_back(timing.ns_per_op);
                    std::cout << "run=" << run + 1 << " order=" << (run % 2 == 0 ? "many-first" : "one-first")
                              << " metric=" << kMetricNames[metric] << " side=" << kSideNames[side] << std::fixed
                              << std::setprecision(1) << " ns_per_op=" << timing.ns_per_op
                              << " window_mean_ns_per_op=" << timing.mean_ns_per_op << '\n';
                }
                values[metric][kSideCount].push_back(timings[metric][kMany].ns_per_op - timings[metric][kOne].ns_per_op);
            }
            if (args.lookup_breakdown) {
                if (run == 0) {
                    std::cout << "lookup_breakdown coordinate_hash_seed=" << process_hash_seed
                              << " replica_hash_seed=" << replica_hash_seed << '\n';
                }
                for (int variant = 0; variant < kMapVariantCount; ++variant) {
                    const auto& maps = result.lookup.maps[variant];
                    if (run == 0) {
                        PrintBucket("large", maps.large_bucket, kMapHashNames[variant], kMapLayoutNames[variant]);
                        PrintBucket("regular", maps.regular_bucket, kMapHashNames[variant], kMapLayoutNames[variant]);
                    }
                    for (int stage = 0; stage < kLookupStageCount; ++stage) {
                        lookup_values[variant][stage].push_back(maps.times[stage]);
                    }
                }
                for (int i = 0; i < kHashWindowCount; ++i) {
                    hash_values[i].push_back(result.lookup.hashes[i]);
                }
                for (int i = 0; i < kReadStageCount; ++i) {
                    read_stage_values[i].push_back(result.lookup.read_stages[i]);
                }
                if (args.lookup_query_hash) RecordQueryHashes(query_samples, result.lookup, run);
            }
            std::cout << std::flush;
        }

        for (int metric = 0; metric < kMetricCount; ++metric) {
            for (int side = 0; side < kSideCount; ++side) {
                PrintSpread(kMetricNames[metric], kSideNames[side], args.runs, SpreadOf(values[metric][side]));
            }
            PrintSpread(kMetricNames[metric], "many-minus-one", args.runs, SpreadOf(values[metric][kSideCount]));
        }
        if (args.lookup_breakdown) {
            for (int variant = 0; variant < kMapVariantCount; ++variant) {
                for (int stage = 0; stage < kLookupStageCount; ++stage) {
                    PrintSpread(kLookupStageNames[stage], "one", args.runs, SpreadOf(lookup_values[variant][stage]),
                        kMapHashNames[variant], kMapLayoutNames[variant]);
                }
            }
            PrintSpread("coord_hash", "one", args.runs, SpreadOf(hash_values[kSeededHash]), "seeded");
            PrintSpread("coord_hash", "one", args.runs, SpreadOf(hash_values[kLegacyHash]), "legacy");
            PrintSpread("coord_control", "one", args.runs, SpreadOf(hash_values[kHashControl]));
            for (int i = 0; i < kReadStageCount; ++i) {
                PrintSpread(kReadStageNames[i], "one", args.runs, SpreadOf(read_stage_values[i]));
            }
            if (args.lookup_query_hash) PrintQueryHashes(query_samples, args.runs);
        }
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "benchmark failed: " << e.what() << std::endl;
        return 1;
    }
}
