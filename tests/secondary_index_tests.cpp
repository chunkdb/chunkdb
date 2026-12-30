#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <limits>
#include <latch>
#include <map>
#include <mutex>
#include <new>
#include <optional>
#include <random>
#include <stdexcept>
#include <sstream>
#include <shared_mutex>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <winioctl.h>
#else
#include <sys/wait.h>
#endif

#include "backup.hpp"
#include "checkpoint.hpp"
#include "catalog_feed.hpp"
#include "backup_metadata_test_access.hpp"
#include "catalog_revision.hpp"
#include "child_process.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunk_store_internal.hpp"
#include "decimal.hpp"
#include "replication_cluster.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "secondary_index.hpp"
#include "store_manifest.hpp"
#include "statement_control.hpp"
#include "table_indexes.hpp"
#include "verify.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

namespace chunkdb {
struct SecondaryIndexTestAccess {
    static std::uint64_t GenerationOf(const SecondaryIndex& index, const ChunkCoord& coord) {
        return index.covers_.at(coord).generation;
    }
    static std::size_t Covers(const SecondaryIndex& index) { return index.covers_.size(); }
};

struct TableIndexTestAccess {
    static void SetStagingBudget(ChunkStore& store, std::size_t bytes) {
        std::lock_guard lock(store.secondary_indexes_->staging);
        store.secondary_indexes_->staging_budget = bytes;
    }
    static void SetCaptureBudget(ChunkStore& store, std::size_t bytes) {
        std::lock_guard lock(store.secondary_indexes_->staging);
        store.secondary_indexes_->capture_budget = bytes;
    }
    static void FlushReady(ChunkStore& store) {
        std::lock_guard lock(store.secondary_indexes_->mutex);
        store.secondary_indexes_->FlushLocked(store, /*include_capture=*/false);
    }
    static void WithLargeCacheLock(ChunkStore& store, const ChunkCoord& chunk, const std::function<void()>& action) {
        const auto large = store.GetOrCreateLargeChunk(store.geometry_.ChunkToLarge(chunk), std::nullopt, {});
        std::lock_guard lock(large->mutex);
        action();
    }
    static void SetCacheLockHook(ChunkStore& store, const CacheLockTestHook* hook) {
        store.cache_lock_wait_.test_hook.store(hook, std::memory_order_release);
    }
    static void WithEvictionRegistry(ChunkStore& store, const std::function<void()>& action) {
        std::shared_lock registry(store.resources_->stores_mutex_);
        action();
    }
    static std::size_t DeltaBytes(ChunkStore& store) {
        std::lock_guard lock(store.secondary_indexes_->mutex);
        return store.secondary_indexes_->indexes.front().layers->delta_bytes();
    }
    static void BeforeAdmission(ChunkStore& store, const std::function<void()>* hook) {
        store.secondary_indexes_->before_admission_for_tests.store(hook, std::memory_order_release);
    }
    static bool CanLockChunk(ChunkStore& store, const ChunkCoord& coord) {
        const auto chunk = store.GetOrLoadRegularChunk(coord);
        std::unique_lock lock(chunk->mutex, std::try_to_lock);
        return lock.owns_lock();
    }
    static void CheckpointEvictedChunk(ChunkStore& store, const ChunkCoord& coord) {
        const std::shared_lock admission(store.backup_maintenance_mutex_);
        store.RunBackgroundCheckpoint(coord);
    }
    static std::weak_ptr<TableSecondaryIndexes> ReadOnlyIndexOwner(ChunkStore& store) {
        const std::lock_guard lock(store.read_only_secondary_indexes_->mutex);
        return store.read_only_secondary_indexes_->slots.front().owner;
    }
};
struct CatalogTxnTestAccess {
    static auto Pause(Table& table, bool application) { return table.PauseAdmission({}, application); }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;
constexpr std::size_t kBlocks = 16U;

Column Make(std::uint32_t id, std::string name, ColumnKind kind, std::uint32_t size, bool nullable = false) {
    Column column;
    column.id = id;
    column.name = std::move(name);
    column.type = ColumnType{.kind = kind, .size = size};
    column.nullable = nullable;
    return column;
}

TableSchema Schema() {
    TableSchema schema;
    schema.next_column_id = 7U;
    schema.columns = {Make(1U, "u", ColumnKind::kUnsigned, 16U), Make(2U, "i", ColumnKind::kSigned, 8U, true),
        Make(3U, "f", ColumnKind::kFloat32, 32U), Make(4U, "t", ColumnKind::kText, 8U, true),
        Make(5U, "b", ColumnKind::kBytes, 300U), Make(6U, "flag", ColumnKind::kBool, 1U)};
    return schema;
}

std::size_t ColumnIndex(const ChunkLayout& layout, std::string_view name) {
    const auto index = layout.FindColumn(name);
    assert(index != static_cast<std::size_t>(-1));
    return index;
}

// One block's values; a missing one is NULL (or absent text and bytes).
struct Block {
    std::uint64_t u = 0U;
    std::optional<std::int64_t> i{};
    float f = 0.0F;
    std::optional<std::string> t{};
    std::optional<std::string> b{};
    bool flag = false;
};

ChunkState State(const ChunkLayout& layout, std::uint64_t revision, const std::map<std::uint32_t, Block>& blocks) {
    ChunkState state;
    state.version = revision;
    state.written = true;
    state.payload.assign(layout.payload_bytes(), 0U);
    state.presence_bitmap.assign((kBlocks + 7U) / 8U, 0U);
    std::vector<VarChange> vars;
    const auto& columns = layout.schema().columns;
    const auto put = [&](std::size_t index, std::uint32_t block, const ColumnValue& value) {
        const auto* fixed = layout.FixedColumnAt(index);
        const auto bytes = EncodeColumnValue(columns[index], value);
        WriteValueBits(state.payload.data(), fixed->values * 8U + static_cast<std::size_t>(block) * fixed->width, bytes.data(),
            fixed->width);
        if (fixed->validity != ChunkLayout::kNoValidity)
            state.payload[fixed->validity + block / 8U] |= static_cast<std::uint8_t>(1U << (block % 8U));
    };
    for (const auto& [block, values] : blocks) {
        state.presence_bitmap[block / 8U] |= static_cast<std::uint8_t>(1U << (block % 8U));
        put(ColumnIndex(layout, "u"), block, values.u);
        if (values.i) put(ColumnIndex(layout, "i"), block, *values.i);
        put(ColumnIndex(layout, "f"), block, values.f);
        put(ColumnIndex(layout, "flag"), block, values.flag);
        if (values.t) vars.push_back({{4U, block}, Bytes(values.t->begin(), values.t->end())});
        if (values.b && !values.b->empty()) vars.push_back({{5U, block}, Bytes(values.b->begin(), values.b->end())});
    }
    std::sort(vars.begin(), vars.end(), [](const VarChange& a, const VarChange& b) { return a.key < b.key; });
    state.vars = ChunkVars::Merge(ChunkVars{}, vars);
    return state;
}

// The chunks a table holds, as its coordinate index and chunk files would
// report them.
struct Model {
    struct Chunk {
        std::uint64_t revision = 0U;
        bool populated = false;
        ChunkState state{};
    };
    std::map<ChunkCoord, Chunk> chunks;
    std::uint64_t clock = 0U;
    std::uint32_t seed = 7U;

    std::uint32_t Next(std::uint32_t bound) {
        seed = seed * 1664525U + 1013904223U;
        return (seed >> 8U) % bound;
    }
    void Write(const ChunkLayout& layout, const ChunkCoord& coord) {
        std::map<std::uint32_t, Block> blocks;
        for (std::uint32_t block = 0U; block < kBlocks; ++block) {
            if (Next(3U) == 0U) continue;
            Block values;
            values.u = Next(50U);
            if (Next(4U) != 0U) values.i = static_cast<std::int64_t>(Next(256U)) - 128;
            values.f = Next(5U) == 0U ? std::numeric_limits<float>::quiet_NaN() : static_cast<float>(Next(40U)) / 4.0F - 5.0F;
            if (Next(3U) != 0U) values.t = std::string(1U + Next(4U), static_cast<char>('a' + Next(3U)));
            if (Next(2U) != 0U) values.b = std::string(Next(20U), static_cast<char>(Next(3U)));
            values.flag = Next(2U) != 0U;
            blocks.emplace(block, values);
        }
        auto& chunk = chunks[coord];
        chunk.revision = ++clock;
        chunk.populated = !blocks.empty();
        chunk.state = chunk.populated ? State(layout, chunk.revision, blocks) : ChunkState{.version = chunk.revision};
    }
    void Empty(const ChunkCoord& coord) {
        auto& chunk = chunks[coord];
        chunk.revision = ++clock;
        chunk.populated = false;
        chunk.state = ChunkState{.version = chunk.revision};
    }
    IndexChunkSource Source() const {
        return IndexChunkSource{
            .for_each = [this](const std::function<void(const ChunkCoord&, std::uint64_t, bool)>& visit) {
                for (const auto& [coord, chunk] : chunks) visit(coord, chunk.revision, chunk.populated);
            },
            .read = [this](const ChunkCoord& coord) { return chunks.at(coord).state; },
        };
    }
};

std::vector<IndexEntry> Expected(const ChunkLayout& layout, std::size_t column, std::uint32_t prefix, const Model& model) {
    std::vector<IndexEntry> all;
    for (const auto& [coord, chunk] : model.chunks) {
        if (!chunk.populated) continue;
        auto entries = ChunkIndexEntries(layout, column, prefix, coord, chunk.state.presence_bitmap, chunk.state.payload,
            chunk.state.vars);
        all.insert(all.end(), entries.begin(), entries.end());
    }
    std::sort(all.begin(), all.end(), IndexEntryLess);
    return all;
}

std::vector<IndexEntry> Effective(const SecondaryIndex& index) {
    std::vector<IndexEntry> all;
    index.ForEach([&](const IndexEntry& entry) {
        all.push_back(entry);
        return true;
    });
    return all;
}

bool Same(const std::vector<IndexEntry>& a, const std::vector<IndexEntry>& b) {
    return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin(), [](const IndexEntry& x, const IndexEntry& y) {
        return x.key == y.key && x.coord == y.coord && x.block == y.block && x.removed == y.removed;
    });
}

IndexIdentity Identity(std::uint32_t column_id, std::uint32_t prefix = 0U, std::uint8_t epoch = 1U, std::uint8_t dims = 2U) {
    IndexIdentity identity;
    identity.epoch[0] = epoch;
    identity.dims = dims;
    identity.index_id = 1U;
    identity.column_id = column_id;
    identity.prefix = prefix;
    return identity;
}

void Reject(const std::function<void()>& action) {
    bool refused = false;
    try { action(); } catch (const std::invalid_argument&) { refused = true; }
    assert(refused);
}

Bytes FixedKey(const Column& column, const ColumnValue& value) {
    Bytes key;
    const auto bytes = EncodeColumnValue(column, value);
    assert(AppendFixedIndexKey(column, bytes.data(), &key));
    return key;
}

void KeysKeepValueOrder() {
    const auto u16 = Make(1U, "u", ColumnKind::kUnsigned, 16U);
    std::vector<Bytes> keys;
    for (const std::uint64_t value : {0ULL, 1ULL, 255ULL, 256ULL, 65535ULL}) keys.push_back(FixedKey(u16, value));
    assert(std::is_sorted(keys.begin(), keys.end()) && std::adjacent_find(keys.begin(), keys.end()) == keys.end());
    for (const std::uint32_t width : {3U, 8U, 13U, 64U}) {
        const auto column = Make(2U, "i", ColumnKind::kSigned, width);
        const auto low = width == 64U ? std::numeric_limits<std::int64_t>::min() : -(std::int64_t{1} << (width - 1U));
        const auto high = width == 64U ? std::numeric_limits<std::int64_t>::max() : (std::int64_t{1} << (width - 1U)) - 1;
        keys.clear();
        for (const std::int64_t value : {low, std::int64_t{-1}, std::int64_t{0}, std::int64_t{1}, high})
            keys.push_back(FixedKey(column, value));
        assert(std::is_sorted(keys.begin(), keys.end()) && std::adjacent_find(keys.begin(), keys.end()) == keys.end());
    }
    const auto f32 = Make(3U, "f", ColumnKind::kFloat32, 32U);
    const auto f64 = Make(3U, "g", ColumnKind::kFloat64, 64U);
    const float floats[]{-std::numeric_limits<float>::infinity(), -2.5F, -1e-30F, 0.0F, 1e-30F, 3.0F,
        std::numeric_limits<float>::infinity()};
    keys.clear();
    for (const float value : floats) keys.push_back(FixedKey(f32, value));
    assert(std::is_sorted(keys.begin(), keys.end()) && std::adjacent_find(keys.begin(), keys.end()) == keys.end());
    assert(FixedKey(f32, -0.0F) == FixedKey(f32, 0.0F));
    assert(FixedKey(f64, -0.0) == FixedKey(f64, 0.0));
    assert(FixedKey(f64, -1.0) < FixedKey(f64, -0.5) && FixedKey(f64, 0.5) < FixedKey(f64, 1.0));
    Bytes none;
    const auto nan = EncodeColumnValue(f32, std::numeric_limits<float>::quiet_NaN());
    assert(!AppendFixedIndexKey(f32, nan.data(), &none) && none.empty());
    const auto nan64 = EncodeColumnValue(f64, std::numeric_limits<double>::quiet_NaN());
    assert(!AppendFixedIndexKey(f64, nan64.data(), &none) && none.empty());
    const auto flag = Make(6U, "flag", ColumnKind::kBool, 1U);
    assert(FixedKey(flag, false) < FixedKey(flag, true));
    // A NaN with its sign bit set has no entry either.
    const std::uint8_t negative_nan32[]{0x01U, 0x00U, 0xC0U, 0xFFU};
    const std::uint8_t negative_nan64[]{0x01U, 0U, 0U, 0U, 0U, 0U, 0xF8U, 0xFFU};
    assert(!AppendFixedIndexKey(f32, negative_nan32, &none) && !AppendFixedIndexKey(f64, negative_nan64, &none) && none.empty());
    // bits(N) keys are their packed bytes, equal exactly for equal values.
    const auto bits = Make(7U, "bits", ColumnKind::kBits, 12U);
    const std::uint8_t first_bits[]{0xABU, 0x0CU}, second_bits[]{0xABU, 0x0DU};
    Bytes first_key, again_key, second_key;
    assert(AppendFixedIndexKey(bits, first_bits, &first_key) && AppendFixedIndexKey(bits, first_bits, &again_key));
    assert(AppendFixedIndexKey(bits, second_bits, &second_key));
    assert((first_key == Bytes{0xABU, 0x0CU}) && first_key == again_key && first_key != second_key);

    // Shorter values first, and a zero byte inside a value keeps its order.
    const std::vector<std::string> texts{"", std::string(1, '\0'), std::string(2, '\0'), "a", std::string("a\0", 2),
        "ab", "b"};
    keys.clear();
    for (const auto& text : texts) {
        Bytes key;
        AppendVarIndexKey(std::span(reinterpret_cast<const std::uint8_t*>(text.data()), text.size()), 0U, &key);
        keys.push_back(key);
    }
    assert(std::is_sorted(keys.begin(), keys.end()) && std::adjacent_find(keys.begin(), keys.end()) == keys.end());
    Bytes cut, whole;
    const std::string long_value = "abcdef", short_value = "abc";
    AppendVarIndexKey(std::span(reinterpret_cast<const std::uint8_t*>(long_value.data()), long_value.size()), 3U, &cut);
    AppendVarIndexKey(std::span(reinterpret_cast<const std::uint8_t*>(short_value.data()), short_value.size()), 0U, &whole);
    assert((cut == Bytes{'a', 'b', 'c', 0U, 0U, 0U, 0U, 0U}));
    assert(std::equal(whole.begin(), whole.end(), cut.begin()));
    assert(IsPrefixIndexKey(cut, 3U));
    cut.back() = 1U;
    assert(!IsPrefixIndexKey(cut, 3U));
    const Bytes zeros(kMaxIndexKeyBytes + 1U, 0U);
    Bytes escaped;
    AppendVarIndexKey(zeros, kMaxIndexKeyBytes, &escaped);
    assert(escaped.size() == kMaxEncodedIndexKeyBytes && IsPrefixIndexKey(escaped, kMaxIndexKeyBytes));
    assert(escaped[escaped.size() - 3U] == 0xFFU && escaped.back() == 0U);

    RequireIndexableColumn(Make(5U, "b", ColumnKind::kBytes, 300U), 16U);
    RequireIndexableColumn(Make(4U, "t", ColumnKind::kText, 256U), 0U);
    RequireIndexableColumn(Make(7U, "bits", ColumnKind::kBits, 2048U), 0U);
    Reject([] { RequireIndexableColumn(Make(5U, "b", ColumnKind::kBytes, 300U), 0U); });
    Reject([] { RequireIndexableColumn(Make(5U, "b", ColumnKind::kBytes, 300U), 257U); });
    Reject([] { RequireIndexableColumn(Make(1U, "u", ColumnKind::kUnsigned, 16U), 4U); });
    Reject([] { RequireIndexableColumn(Make(7U, "bits", ColumnKind::kBits, 2056U), 0U); });
}

void IndexEntriesSortByKeyCoordAndBlock() {
    const std::vector<IndexEntry> expected{
        {.key = {}, .coord = {9, 0}},
        {.key = {0x80U}, .coord = {9, 0}},
        {.key = {0x80U, 0U}, .coord = {0, 1}, .block = 4U},
        {.key = {0x80U, 0U}, .coord = {1, 0}, .block = 1U},
        {.key = {0x80U, 0U}, .coord = {1, 0}, .block = 2U},
        {.key = {0x80U, 0xFFU}, .coord = {0, 0}},
    };
    auto entries = expected;
    std::reverse(entries.begin(), entries.end());
    std::sort(entries.begin(), entries.end(), IndexEntryLess);
    assert(Same(entries, expected));
    assert(!IndexEntryLess(expected[2], expected[2]));
}

void EntriesSkipNullNanAndAbsentBlocks() {
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    std::map<std::uint32_t, Block> blocks;
    blocks[1] = Block{.u = 9U, .i = -3, .f = std::numeric_limits<float>::quiet_NaN(), .t = "x", .b = "zz"};
    blocks[4] = Block{.u = 2U, .f = 1.5F};
    const auto state = State(layout, 5U, blocks);
    const ChunkCoord coord{3, -2, 0};
    const auto entries = [&](std::string_view name, std::uint32_t prefix = 0U) {
        return ChunkIndexEntries(layout, ColumnIndex(layout, name), prefix, coord, state.presence_bitmap, state.payload,
            state.vars);
    };
    const auto u = entries("u");
    assert(u.size() == 2U && u[0].block == 4U && u[1].block == 1U && u[0].coord == coord);
    assert(entries("i").size() == 1U && entries("i")[0].block == 1U);
    assert(entries("f").size() == 1U && entries("f")[0].block == 4U);
    assert(entries("t").size() == 1U && entries("t")[0].block == 1U);
    // bytes cannot be NULL: block 4 has the empty value, which sorts first.
    const auto b = entries("b", 1U);
    assert(b.size() == 2U && b[0].block == 4U && b[1].block == 1U);
    assert((b[1].key == Bytes{'z', 0U, 0U, 0U}));
    assert(ChunkIndexEntries(layout, 0U, 0U, coord, {}, {}, ChunkVars{}).empty());
}

void ManifestRoundTripAndDamage() {
    IndexManifest manifest;
    manifest.identity = Identity(5U, 16U, 3U, 3U);
    manifest.identity.schema_version = 4U;
    manifest.state = IndexState::kReady;
    manifest.generation = 9U;
    manifest.runs = {{.generation = 9U, .bytes = 100U}, {.generation = 4U, .bytes = 50U}};
    manifest.runs[0].sha256[0] = 1U;
    const auto bytes = SerializeIndexManifest(manifest);
    const auto parsed = ParseIndexManifest(bytes);
    assert(parsed.identity == manifest.identity && parsed.state == manifest.state && parsed.generation == 9U);
    assert(parsed.runs == manifest.runs);
    for (std::size_t at = 0U; at < bytes.size(); at += 7U) {
        auto damaged = bytes;
        damaged[at] ^= 0x10U;
        bool refused = false;
        try { (void)ParseIndexManifest(damaged); } catch (const std::runtime_error&) { refused = true; }
        assert(refused);
    }
    bool refused = false;
    try { (void)ParseIndexManifest(std::span(bytes).first(bytes.size() - 1U)); } catch (const std::runtime_error&) { refused = true; }
    assert(refused);
    // No manifest lists more than kMaxIndexRuns runs.
    manifest.runs.clear();
    for (std::uint64_t generation = kMaxIndexRuns + 1U; generation > 0U; --generation)
        manifest.runs.push_back({.generation = generation, .bytes = 1U});
    refused = false;
    try { (void)ParseIndexManifest(SerializeIndexManifest(manifest)); } catch (const std::runtime_error&) { refused = true; }
    assert(refused);
    manifest.runs.pop_back();
    assert(ParseIndexManifest(SerializeIndexManifest(manifest)).runs.size() == kMaxIndexRuns);
}

std::vector<std::filesystem::path> Files(const std::filesystem::path& directory) {
    std::vector<std::filesystem::path> files;
    for (const auto& item : std::filesystem::directory_iterator(directory)) files.push_back(item.path().filename());
    std::sort(files.begin(), files.end());
    return files;
}

void FlipByte(const std::filesystem::path& path, std::uint64_t at) {
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    file.seekg(static_cast<std::streamoff>(at));
    char byte = 0;
    file.read(&byte, 1);
    byte = static_cast<char>(byte ^ 0x40);
    file.seekp(static_cast<std::streamoff>(at));
    file.write(&byte, 1);
}

void Populate(const ChunkLayout& layout, Model& model, std::uint8_t dims) {
    for (std::int64_t x = 0; x < 30; ++x)
        for (std::int64_t y = 0; y < 10; ++y) model.Write(layout, {x, y, dims == 3U ? (x + y) % 3 - 1 : 0});
}

void MalformedRunNamesDoNotReserveGenerations() {
    test::ScopedTempDir directory("chunkdb-secondary-index-run-names");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto column = ColumnIndex(layout, "u");
    Model model;
    model.Write(layout, {0, 0, 0});
    const auto identity = Identity(layout.schema().columns[column].id);
    std::uint64_t generation = 0;
    {
        SecondaryIndex index(directory.path(), layout, column, identity);
        (void)index.Open(model.Source());
        generation = index.manifest_generation();
        assert(generation != 0U);
    }
    const auto negative = directory.path() / "run--1";
    const auto plus = directory.path() / ("run-+" + std::to_string(generation));
    const auto padded = directory.path() / "run-018446744073709551615";
    std::ofstream(negative) << "not a run";
    std::ofstream(plus) << "not a run";
    std::ofstream(padded) << "not a run";

    SecondaryIndex reopened(directory.path(), layout, column, identity);
    (void)reopened.Open(model.Source());
    assert(reopened.manifest_generation() == generation);
    assert(!std::filesystem::exists(negative) && !std::filesystem::exists(plus) &&
           !std::filesystem::exists(padded));
    assert(Same(Effective(reopened), Expected(layout, column, 0U, model)));
}

// Open builds, reopening recomputes only what changed, flushes stay bounded
// and merge, damage or another epoch rebuilds, and verify checks it all.
void LayersFollowChunkState(std::uint8_t dims) {
    for (const auto& [name, prefix] : {std::pair<std::string, std::uint32_t>{"u", 0U}, {"f", 0U}, {"b", 4U}}) {
        test::ScopedTempDir directory("chunkdb-secondary-index");
        const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
        const auto column = ColumnIndex(layout, name);
        const auto identity = Identity(layout.schema().columns[column].id, prefix, 1U, dims);
        const auto path = directory.path() / std::string(kIndexesDirectoryName) / "1";
        Model model;
        Populate(layout, model, dims);
        const auto open = [&](const IndexIdentity& with) {
            auto index = std::make_unique<SecondaryIndex>(path, layout, column, with);
            const auto report = index->Open(model.Source());
            return std::make_pair(std::move(index), report);
        };
        {
            auto [index, report] = open(identity);
            assert(!report.rebuilt.empty() && index->state() == IndexState::kReady && index->runs() == 1U);
            assert(Same(Effective(*index), Expected(layout, column, prefix, model)));
            assert(index->Verify(model.Source()).empty());
        }
        {
            auto [index, report] = open(identity);
            assert(report.rebuilt.empty() && report.recomputed == 0U && index->delta_chunks() == 0U);
            assert(Same(Effective(*index), Expected(layout, column, prefix, model)));
        }
        // Chunks written, emptied or gone since the runs: only they are recomputed.
        std::size_t changed = 0U;
        for (auto at = model.chunks.begin(); at != model.chunks.end(); ++at, ++changed) {
            if (changed == 20U) break;
            model.Write(layout, at->first);
        }
        std::vector<ChunkCoord> coords;
        for (const auto& [coord, chunk] : model.chunks) coords.push_back(coord);
        for (std::size_t i = 0U; i < 5U; ++i) model.Empty(coords[100U + i]);
        for (std::size_t i = 0U; i < 3U; ++i) model.chunks.erase(coords[200U + i]);
        {
            auto [index, report] = open(identity);
            assert(report.rebuilt.empty() && report.recomputed == 28U);
            assert(Same(Effective(*index), Expected(layout, column, prefix, model)));
            assert(index->Verify(model.Source()).empty());
            // Each flush adds a run; merges keep them bounded.
            for (std::size_t round = 0U; round < 3U * kMaxIndexRuns; ++round) {
                const auto& coord = coords[round % 50U];
                model.Write(layout, coord);
                const auto& chunk = model.chunks.at(coord);
                if (chunk.populated)
                    index->Replace(coord, chunk.revision, ChunkIndexEntries(layout, column, prefix, coord,
                        chunk.state.presence_bitmap, chunk.state.payload, chunk.state.vars));
                else index->Forget(coord);
                index->Flush();
                assert(index->runs() <= kMaxIndexRuns && index->delta_chunks() == 0U);
                assert(Same(Effective(*index), Expected(layout, column, prefix, model)));
            }
            assert(index->Verify(model.Source()).empty());
        }
        {
            auto [index, report] = open(identity);
            assert(report.rebuilt.empty() && report.recomputed == 0U);
            assert(Same(Effective(*index), Expected(layout, column, prefix, model)));
        }
        // Files the manifest does not list are removed.
        { std::ofstream(path / "run-999999") << "x"; std::ofstream(path / "stray") << "x"; }
        {
            auto [index, report] = open(identity);
            assert(report.rebuilt.empty());
            for (const auto& file : Files(path)) assert(file != "run-999999" && file != "stray");
        }
        // A run whose chunk table is damaged, or that is truncated, is rebuilt.
        const auto run = [&] {
            for (const auto& file : Files(path))
                if (file.string().starts_with("run-")) return path / file;
            return path;
        };
        FlipByte(run(), 70U);
        {
            auto [index, report] = open(identity);
            assert(!report.rebuilt.empty());
            assert(Same(Effective(*index), Expected(layout, column, prefix, model)));
        }
        std::filesystem::resize_file(run(), std::filesystem::file_size(run()) - 1U);
        {
            auto [index, report] = open(identity);
            assert(!report.rebuilt.empty() && index->Verify(model.Source()).empty());
        }
        // A flipped entry byte fails the run's digest at open, which rebuilds;
        // flushes and merges then keep working.
        FlipByte(run(), std::filesystem::file_size(run()) / 2U);
        {
            auto [index, report] = open(identity);
            assert(!report.rebuilt.empty());
            for (std::size_t round = 0U; round < kMaxIndexRuns + 2U; ++round) {
                const auto& coord = coords[round];
                model.Write(layout, coord);
                const auto& chunk = model.chunks.at(coord);
                if (chunk.populated)
                    index->Replace(coord, chunk.revision, ChunkIndexEntries(layout, column, prefix, coord,
                        chunk.state.presence_bitmap, chunk.state.payload, chunk.state.vars));
                else index->Forget(coord);
                index->Flush();
            }
            assert(Same(Effective(*index), Expected(layout, column, prefix, model)));
            assert(index->Verify(model.Source()).empty());
        }
        // A read-only index writes and removes nothing, and recomputes in memory.
        { std::ofstream(path / "run-999998") << "x"; }
        {
            const auto before = Files(path);
            SecondaryIndex reader(path, layout, column, identity, true);
            const auto report = reader.Open(model.Source());
            assert(report.rebuilt.empty() && Files(path) == before);
            assert(Same(Effective(reader), Expected(layout, column, prefix, model)));
            bool refused = false;
            try { reader.Flush(); } catch (const std::logic_error&) { refused = true; }
            assert(refused);
            std::filesystem::rename(SecondaryIndex::ManifestPath(path), path / "kept");
            SecondaryIndex fresh(path, layout, column, identity, true);
            assert(!fresh.Open(model.Source()).rebuilt.empty());
            assert(!std::filesystem::exists(SecondaryIndex::ManifestPath(path)));
            assert(Same(Effective(fresh), Expected(layout, column, prefix, model)));
            std::filesystem::rename(path / "kept", SecondaryIndex::ManifestPath(path));
        }
        // A manifest larger than any manifest is refused before it is read.
        {
            std::ofstream(SecondaryIndex::ManifestPath(path), std::ios::binary | std::ios::trunc)
                << std::string(1000U, 'x');
            auto [index, report] = open(identity);
            assert(report.rebuilt == "index manifest is larger than any manifest");
            assert(index->Verify(model.Source()).empty());
        }
        // Another table epoch, or a missing manifest, rebuilds.
        {
            auto [index, report] = open(Identity(identity.column_id, prefix, 2U, dims));
            assert(!report.rebuilt.empty() && index->Verify(model.Source()).empty());
        }
        std::filesystem::remove(SecondaryIndex::ManifestPath(path));
        {
            auto [index, report] = open(Identity(identity.column_id, prefix, 2U, dims));
            assert(!report.rebuilt.empty() && index->runs() == 1U);
            assert(Same(Effective(*index), Expected(layout, column, prefix, model)));
        }
    }
}

// An entry removed at revision R stays while a snapshot older than R is open
// and goes with the first flush or merge after; verify compares only current
// entries.
void RemovedEntriesFollowSnapshots() {
    test::ScopedTempDir directory("chunkdb-secondary-index-removed");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto column = ColumnIndex(layout, "u");
    Model model;
    for (std::int64_t x = 0; x < 12; ++x) model.Write(layout, {x, 0, 0});
    SecondaryIndex index(directory.path(), layout, column, Identity(1U));
    (void)index.Open(model.Source());
    const auto removed_at = model.clock + 1U;
    const auto mark = [&](const ChunkCoord& coord) {
        const auto& chunk = model.chunks.at(coord);
        auto entries = ChunkIndexEntries(layout, column, 0U, coord, chunk.state.presence_bitmap, chunk.state.payload,
            chunk.state.vars);
        entries.push_back(IndexEntry{.key = {0xFFU, 0xFFU}, .coord = coord, .block = 0U, .removed = removed_at});
        std::sort(entries.begin(), entries.end(), IndexEntryLess);
        index.Replace(coord, chunk.revision, std::move(entries));
    };
    const auto marked = [&] {
        std::size_t count = 0U;
        for (const auto& entry : Effective(index)) count += entry.removed == removed_at ? 1U : 0U;
        return count;
    };
    mark({0, 0, 0});
    index.Flush(removed_at - 1U);
    assert(marked() == 1U && index.Verify(model.Source()).empty());
    mark({1, 0, 0});
    index.Merge(removed_at - 1U);
    assert(marked() == 2U && index.runs() == 1U && index.Verify(model.Source()).empty());
    mark({2, 0, 0});
    index.Merge(removed_at);
    assert(marked() == 0U && index.Verify(model.Source()).empty());
    mark({3, 0, 0});
    index.Flush();
    assert(marked() == 0U);
}

void ReinsertedEntriesVerifyAcrossSnapshots() {
    test::ScopedTempDir directory("chunkdb-secondary-index-reinserted");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto column = ColumnIndex(layout, "u");
    const ChunkCoord coord{0, 0, 0};
    Model model;
    const auto write = [&](std::uint64_t value) {
        const auto revision = ++model.clock;
        model.chunks[coord] = Model::Chunk{.revision = revision, .populated = true,
            .state = State(layout, revision, {{0U, Block{.u = value}}})};
    };
    write(7U);
    const auto snapshot = model.clock;
    SecondaryIndex index(directory.path(), layout, column, Identity(1U));
    (void)index.Open(model.Source());

    write(9U);
    const auto removed = model.clock;
    write(7U);
    const auto& chunk = model.chunks.at(coord);
    auto entries = ChunkIndexEntries(layout, column, 0U, coord, chunk.state.presence_bitmap, chunk.state.payload,
        chunk.state.vars);
    auto history = entries.front();
    history.removed = removed;
    entries.push_back(history);
    index.Replace(coord, chunk.revision, entries);
    index.Flush(snapshot);
    assert(Effective(index).size() == 2U && index.Verify(model.Source()).empty());

    entries.push_back(std::move(history));
    index.Replace(coord, chunk.revision, std::move(entries));
    index.Merge(snapshot);
    const auto problems = index.Verify(model.Source());
    assert(problems.size() == 1U && problems.front().ends_with("holds duplicate entries"));
}

void ReadOnlyRunsSurviveWriterMerge() {
    test::ScopedTempDir directory("chunkdb-secondary-index-pinned");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto column = ColumnIndex(layout, "u");
    const ChunkCoord coord{0, 0, 0};
    const auto identity = Identity(1U);
    Model before;
    before.Write(layout, coord);
    const auto expected = Expected(layout, column, 0U, before);
    assert(!expected.empty());

    SecondaryIndex writer(directory.path(), layout, column, identity);
    (void)writer.Open(before.Source());
    SecondaryIndex reader(directory.path(), layout, column, identity, true);
    assert(reader.Open(before.Source()).rebuilt.empty());

    Model after;
    after.clock = before.clock;
    after.Empty(coord);
    writer.Forget(coord);
    writer.Merge();
    assert(Effective(writer).empty());
    assert(Same(Effective(reader), expected));
    assert(reader.Verify(before.Source()).empty());
    assert(reader.Open(after.Source()).rebuilt.empty());
    assert(Effective(reader).empty());
}

void ReadOnlyRunReservesCoverageBeforeAllocation() {
    test::ScopedTempDir directory("chunkdb-secondary-index-cover-admission");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto column = ColumnIndex(layout, "u");
    const auto identity = Identity(1U);
    Model model;
    model.Write(layout, {0, 0, 0});
    model.Write(layout, {1, 0, 0});
    SecondaryIndex writer(directory.path(), layout, column, identity);
    (void)writer.Open(model.Source());
    const auto manifest = ReadIndexManifest(directory.path());
    SecondaryIndex reader(directory.path(), layout, column, identity, true);
    std::size_t reserved = 0U;
    bool refused = false;
    try {
        reader.OpenPersisted(manifest, [&] {
            if (reserved == 1U) throw IndexLookupBusyError("test exhausted cover budget", "index_resource");
            ++reserved;
        });
    } catch (const IndexLookupBusyError& error) {
        refused = std::string_view(error.reason()) == "index_resource";
    }
    assert(refused && reader.failed() && SecondaryIndexTestAccess::Covers(reader) == 1U);
    reserved = 0U;
    reader.OpenPersisted(manifest, [&] { ++reserved; });
    assert(reserved == 2U && !reader.failed() && Same(Effective(reader), Expected(layout, column, 0U, model)));
}

// A failure after the manifest was replaced, before memory follows it, fails
// the index closed: a retry with a changed delta cannot rewrite the run the
// new manifest lists. Reopening trusts that manifest and recomputes the rest.
void TransientManifestReplacement() {
    test::ScopedTempDir directory("chunkdb-secondary-index-transient-replace");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto column = ColumnIndex(layout, "u");
    Model model;
    SecondaryIndex index(directory.path(), layout, column, Identity(1U));
    (void)index.Open(model.Source());
    const auto generation = index.manifest_generation();
    constexpr auto failpoint = "CHUNKDB_FAILPOINT_ATOMIC_REPLACE_TRANSIENT_ONCE";
#ifdef _WIN32
    assert(_putenv_s(failpoint, "1") == 0);
#else
    assert(setenv(failpoint, "1", 1) == 0);
#endif
    index.SetState(IndexState::kReady);
    const auto* remaining = std::getenv(failpoint);
    assert(remaining == nullptr || remaining[0] == '\0');
    assert(!index.failed() && index.manifest_generation() > generation);
    assert(ParseIndexManifest(LoadFile(SecondaryIndex::ManifestPath(directory.path()))).generation ==
        index.manifest_generation());
}

void FailedPublicationFailsClosed() {
    if (!kFailpointsCompiled) return;
    test::ScopedTempDir directory("chunkdb-secondary-index-failed");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto column = ColumnIndex(layout, "u");
    Model model;
    for (std::int64_t x = 0; x < 20; ++x) model.Write(layout, {x, 0, 0});
    SecondaryIndex index(directory.path(), layout, column, Identity(1U));
    (void)index.Open(model.Source());
    const auto write = [&](SecondaryIndex& target, const ChunkCoord& coord) {
        model.Write(layout, coord);
        const auto& chunk = model.chunks.at(coord);
        if (!chunk.populated) {
            target.Forget(coord);
            return;
        }
        target.Replace(coord, chunk.revision, ChunkIndexEntries(layout, column, 0U, coord, chunk.state.presence_bitmap,
            chunk.state.payload, chunk.state.vars));
    };
    const auto refused = [](const std::function<void()>& action) {
        try { action(); } catch (const std::runtime_error&) { return true; }
        return false;
    };
    write(index, {0, 0, 0});
#ifdef _WIN32
    _putenv_s("CHUNKDB_FAILPOINT_INDEX_MANIFEST_AFTER_REPLACE_FAIL_ONCE", "1");
#else
    setenv("CHUNKDB_FAILPOINT_INDEX_MANIFEST_AFTER_REPLACE_FAIL_ONCE", "1", 1);
#endif
    assert(refused([&] { index.Flush(); }) && index.failed());
    assert(refused([&] { write(index, {1, 0, 0}); }));
    assert(refused([&] { index.Flush(); }) && refused([&] { index.Merge(); }));
    std::uint64_t revision = 0U;
    assert(refused([&] { (void)index.Covered({0, 0, 0}, &revision); }));
    assert(refused([&] { (void)Effective(index); }));
    assert(refused([&] { (void)index.Verify(model.Source()); }));

    auto unavailable = model.Source();
    unavailable.for_each = [](const auto&) { throw std::runtime_error("chunk source unavailable"); };
    assert(refused([&] { (void)index.Open(unavailable); }) && index.failed());
    assert(refused([&] { (void)Effective(index); }));

    const auto report = index.Open(model.Source());
    assert(report.rebuilt.empty() && report.recomputed == 1U && !index.failed());
    assert(Same(Effective(index), Expected(layout, column, 0U, model)));
    assert(index.Verify(model.Source()).empty());
    write(index, {2, 0, 0});
    index.Flush();
    assert(Same(Effective(index), Expected(layout, column, 0U, model)));
    assert(index.Verify(model.Source()).empty());
}

// The deterministic chunk state of the crash scenario at each step.
void CrashModel(const ChunkLayout& layout, Model& model, int steps) {
    Populate(layout, model, 2U);
    if (steps < 1) return;
    std::size_t at = 0U;
    for (auto& [coord, chunk] : model.chunks) {
        (void)chunk;
        if (at++ % 7U == 0U) model.Write(layout, coord);
    }
}

constexpr std::string_view kCrashBeforeRunRename = "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE";

int CrashChildBody(const std::filesystem::path& root, const char* point) {
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto column = ColumnIndex(layout, "u");
    Model model;
    CrashModel(layout, model, 0);
    SecondaryIndex index(root, layout, column, Identity(1U));
    const bool during_rebuild = std::string_view(point).find("REBUILD") != std::string_view::npos;
    if (during_rebuild) {
#ifdef _WIN32
        _putenv_s(point, "1");
#else
        setenv(point, "1", 1);
#endif
    }
    (void)index.Open(model.Source());
    if (during_rebuild) return 1;
    Model changed;
    CrashModel(layout, changed, 1);
    for (const auto& [coord, chunk] : changed.chunks) {
        if (chunk.revision == model.chunks.at(coord).revision) continue;
        if (chunk.populated)
            index.Replace(coord, chunk.revision, ChunkIndexEntries(layout, column, 0U, coord, chunk.state.presence_bitmap,
                chunk.state.payload, chunk.state.vars));
        else index.Forget(coord);
    }
#ifdef _WIN32
    _putenv_s(point, "1");
#else
    setenv(point, "1", 1);
#endif
    if (std::string_view(point) == kCrashBeforeRunRename) {
        try {
            index.Flush();
        } catch (const std::runtime_error& error) {
            if (std::string_view(error.what()).starts_with("injected atomic write failure after temp flush and close"))
                ExitAbruptly(86);
            throw;
        }
    } else if (std::string_view(point).find("MERGE") != std::string_view::npos) {
        index.Merge();
    } else {
        index.Flush();
    }
    return 1;
}

struct TableFixture {
    std::shared_ptr<TableCatalog> catalog;
    CommandEngine engine;
    SessionState session;

    static CatalogConfig Config(const std::filesystem::path& root, std::size_t wal_streams) {
        CatalogConfig config;
        config.data_dir = root;
        config.background_maintenance = false;
        config.max_open_wal_streams = wal_streams;
        return config;
    }

    explicit TableFixture(const CatalogConfig& config)
        : catalog(std::make_shared<TableCatalog>(config)),
          engine(EngineConfig{.require_auth = false, .txn_max_duration = txn_test::kTxnDuration}, catalog) {
        assert(engine.Execute(session, "HELLO 3 WITH block_value_lookup=true\r\n").starts_with("%"));
        if ((ReadDataDirManifest(config.data_dir)->features.incompat & kFeatureSecondaryIndexes) == 0U)
            assert(Run("ENABLE FEATURE 'secondary_indexes'") == "+OK\r\n");
    }
    explicit TableFixture(const std::filesystem::path& root, std::size_t wal_streams = 1024U)
        : TableFixture(Config(root, wal_streams)) {}

    std::string Run(const std::string& line) { return engine.Execute(session, line + "\r\n"); }
};

constexpr std::string_view kIndexTable =
    "CREATE TABLE t (n u16, expires u64) CHUNK 4 x 4 WITH durability_mode = 'fsync-wal'";
constexpr std::string_view kPrefixTable =
    "CREATE TABLE t (n u16, label text(300) NULL, data bytes(300)) CHUNK 4 x 4 WITH durability_mode = 'fsync-wal'";

IndexManifest CheckTableRun(const std::filesystem::path& root, ChunkStore& store,
    const std::vector<ChunkCoord>& coords, const std::vector<std::uint16_t>& keys) {
    const auto manifest = ReadStoreManifest(root);
    assert(manifest && manifest->indexes.size() == 1U);
    const auto& definition = manifest->indexes.front();
    const auto col = RequireIndexColumn(manifest->schema, definition);
    const auto path = TableIndexDirectory(root, manifest->store_id, definition.id);
    SecondaryIndex index(path, store.geometry().layout(), col, TableIndexIdentity(*manifest, definition), true);
    const IndexChunkSource source{
        .for_each = [&](const auto& visit) {
            for (const auto& coord : coords) {
                const auto state = store.ReadChunkState(coord);
                visit(coord, state.version, ChunkPopulated(store.geometry(), state.presence_bitmap, state.chunk_columns.get()));
            }
        },
        .read = [&](const auto& coord) { return store.ReadChunkState(coord); },
        .retain_empty_revisions = true,
    };
    const auto report = index.Open(source);
    assert(report.rebuilt.empty() && report.recomputed == 0U);
    std::vector<std::uint16_t> actual;
    index.ForEach([&](const auto& entry) {
        assert(entry.key.size() == 2U);
        actual.push_back(static_cast<std::uint16_t>((entry.key[0] << 8U) | entry.key[1]));
        return true;
    });
    assert(actual == keys && index.Verify(source).empty());
    return ParseIndexManifest(LoadFile(SecondaryIndex::ManifestPath(path)));
}

void UpgradePreservesForeignIndexDirectories() {
    test::ScopedTempDir directory("chunkdb-index-foreign");
    const auto root = directory.path() / "tables" / "t";
    {
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    }
    const auto foreign = root / "indexes" / "1";
    std::filesystem::create_directories(foreign);
    std::ofstream(foreign / "notes.txt") << "table owner's notes";
    TableFixture fixture(directory.path());
    assert(std::filesystem::exists(foreign / "notes.txt"));
    assert(fixture.Run("CREATE TABLE other (n u16) CHUNK 4 x 4") == "+OK\r\n");
    assert(fixture.Run("CREATE INDEX by_n ON other (n)") == "+OK\r\n");
    const auto other = directory.path() / "tables" / "other" / "indexes" / "1";
    std::filesystem::copy_file(other / kIndexOwnerFile, foreign / kIndexOwnerFile);
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    assert(ReadStoreManifest(root)->indexes.front().id == 2U);
    assert(fixture.Run("DROP INDEX by_n ON t") == "+OK\r\n");
    assert(!std::filesystem::exists(root / "indexes" / "2"));
    const auto notes = LoadFile(foreign / "notes.txt");
    assert(std::string(notes.begin(), notes.end()) == "table owner's notes");
}

void DamagedIndexOwnerRebuildsInAnotherLocation() {
    for (const bool block_rebuild : {false, true}) {
        test::ScopedTempDir directory("chunkdb-index-damaged-owner");
        const auto root = directory.path() / "tables" / "t";
        const auto suspect = root / "indexes" / "1";
        {
            TableFixture fixture(directory.path());
            assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
            assert(fixture.Run("CREATE TABLE other (n u16) CHUNK 4 x 4") == "+OK\r\n");
            assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
            assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
            assert(fixture.Run("SET BLOCK 0 0 IN t n = 9").starts_with(":"));
        }
        auto damaged_owner = LoadFile(suspect / kIndexOwnerFile);
        damaged_owner.back() ^= 1U;
        AtomicWrite(suspect / kIndexOwnerFile, damaged_owner, true, true);
        const auto original_files = Files(suspect);
        const auto epoch = ReadStoreManifest(root)->store_id;
        const auto mapping = root / "indexes" / (".chunkdb-index-" + StoreIdHex(epoch) + "-1-location");
        if (block_rebuild) std::filesystem::create_directory(mapping); // A record cannot replace a directory.
        std::filesystem::path rebuilt;
        {
            TableFixture fixture(directory.path());
            assert(fixture.Run("SET BLOCK 0 0 IN other n = 3").starts_with(":"));
            if (block_rebuild) {
                assert(!fixture.catalog->Find("t") && fixture.catalog->Fence("t"));
                assert(std::filesystem::remove(mapping));
                assert(fixture.Run("RECOVER TABLE t") == "+OK\r\n");
            }
            assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS n") == "*1\r\n:9\r\n");
            rebuilt = TableIndexDirectory(root, epoch, 1U);
            assert(rebuilt != suspect && OwnsTableIndexDirectory(rebuilt, epoch, 1U));
            const auto lease = fixture.catalog->Require("t")->Acquire();
            assert(lease);
            (void)CheckTableRun(root, lease->store(), {{0, 0}}, {9U});
        }
        {
            TableFixture fixture(directory.path());
            assert(TableIndexDirectory(root, epoch, 1U) == rebuilt);
            std::ostringstream findings;
            assert(VerifyDataDirectory(directory.path(), findings).errors == 0U);
            assert(fixture.Run("DROP INDEX by_n ON t") == "+OK\r\n");
            assert(!std::filesystem::exists(rebuilt));
            assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
            assert(ReadStoreManifest(root)->indexes.front().id == 1U);
            assert(OwnsTableIndexDirectory(rebuilt, epoch, 1U));
        }
        assert(Files(suspect) == original_files && LoadFile(suspect / kIndexOwnerFile) == damaged_owner);
    }
}

void VerifyRejectsMissingCheckpointCoverage() {
    test::ScopedTempDir directory("chunkdb-index-verify-checkpoint");
    const auto root = directory.path() / "tables" / "t";
    const auto path = SecondaryIndex::ManifestPath(root / "indexes" / "1");
    Bytes empty;
    {
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
        assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        empty = LoadFile(path);
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
        {
            std::ostringstream findings;
            assert(VerifyDataDirectory(directory.path(), findings).errors == 0U);
        }
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
    }
    AtomicWrite(path, empty, true, true);
    std::ostringstream findings;
    assert(VerifyDataDirectory(directory.path(), findings).errors != 0U);
    assert(findings.str().find("persisted index coverage is missing for checkpoint") != std::string::npos);
    {
        TableFixture fixture(directory.path());
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        (void)CheckTableRun(root, lease->store(), {{0, 0}}, {7U});
    }
    std::ostringstream repaired;
    assert(VerifyDataDirectory(directory.path(), repaired).errors == 0U);
}

void VerifyRejectsMissingTombstoneCoverage() {
    test::ScopedTempDir directory("chunkdb-index-verify-tombstone");
    const auto root = directory.path() / "tables" / "t";
    const auto path = root / "indexes" / "1";
    std::map<std::filesystem::path, Bytes> stale;
    {
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
        assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        for (const auto& file : Files(path)) stale.emplace(file, LoadFile(path / file));
        assert(fixture.Run("DELETE BLOCK 0 0 FROM t").starts_with(":"));
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        store.CheckpointForTests(0, 0);
        assert(!std::filesystem::exists(ChunkDataPath(root, store.geometry(), {0, 0})));
        assert(!std::filesystem::exists(ChunkWalPath(root, store.geometry(), {0, 0})));
        assert(store.RetainedTombstoneCount() == 1U);
    }
    std::ostringstream healthy;
    assert(VerifyDataDirectory(directory.path(), healthy).errors == 0U);
    for (const auto& [file, bytes] : stale) AtomicWrite(path / file, bytes, true, true);
    std::ostringstream findings;
    assert(VerifyDataDirectory(directory.path(), findings).errors != 0U);
    assert(findings.str().find("persisted index coverage is missing for checkpoint") != std::string::npos);
}

void VerificationSkipsWalOnlyReplacements() {
    test::ScopedTempDir directory("chunkdb-index-verify-wal-only");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto col = ColumnIndex(layout, "u");
    Model checkpoint;
    const ChunkCoord unchanged{0, 0};
    const ChunkCoord changed{1, 0};
    checkpoint.Write(layout, unchanged);
    checkpoint.Write(layout, changed);
    SecondaryIndex writer(directory.path(), layout, col, Identity(1U));
    writer.Rebuild(checkpoint.Source());
    Model recovered = checkpoint;
    recovered.Write(layout, changed);
    auto source = recovered.Source();
    const auto read = source.read;
    std::size_t reads = 0U;
    source.read = [&](const ChunkCoord& coord) {
        assert(coord == unchanged);
        ++reads;
        return read(coord);
    };
    SecondaryIndex reader(directory.path(), layout, col, Identity(1U), true);
    reader.OpenForVerification(source);
    assert(reads == 0U && reader.delta_chunks() == 0U);
    assert(reader.Verify(source).empty() && reads == 1U);
}

void FlushKeepsUntouchedCoverageGeneration() {
    test::ScopedTempDir directory("chunkdb-index-stable-coverage");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    const auto col = ColumnIndex(layout, "u");
    Model model;
    Populate(layout, model, 2U);
    SecondaryIndex index(directory.path(), layout, col, Identity(1U));
    index.Rebuild(model.Source());
    const ChunkCoord untouched{0, 0};
    const ChunkCoord updated{1, 0};
    const auto original = SecondaryIndexTestAccess::GenerationOf(index, untouched);
    model.Write(layout, updated);
    const auto& first = model.chunks.at(updated).state;
    index.Replace(updated, first.version,
        ChunkIndexEntries(layout, col, 0U, updated, first.presence_bitmap, first.payload, first.vars));
    index.Flush();
    assert(index.runs() == 2U && SecondaryIndexTestAccess::GenerationOf(index, untouched) == original);
    assert(SecondaryIndexTestAccess::GenerationOf(index, updated) != original);
    model.Write(layout, updated);
    const auto& second = model.chunks.at(updated).state;
    auto spill = index.PrepareRun(second.version, 1U, [&](const auto& visit) {
        visit(updated, second.presence_bitmap, second.payload, second.vars);
    });
    spill.Publish();
    index.Flush();
    assert(index.runs() == 3U && SecondaryIndexTestAccess::GenerationOf(index, untouched) == original);
    assert(SecondaryIndexTestAccess::GenerationOf(index, updated) == index.manifest_generation());
    assert(index.Verify(model.Source()).empty());
}

void PrivateBuildChecksCancellationDuringMerge() {
    test::ScopedTempDir directory("chunkdb-index-cancel-merge");
    const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
    Model model;
    Populate(layout, model, 2U);
    const auto base = model.Source();
    auto source = base;
    std::size_t merge_checks = 0U;
    bool scan_done = false;
    source.for_each = [&](const auto& visit) {
        base.for_each(visit);
        scan_done = true;
    };
    SecondaryIndex index(directory.path(), layout, ColumnIndex(layout, "u"), Identity(1U), false, 0U, [&] {
        if (scan_done && ++merge_checks == 8U) throw std::runtime_error("cancelled while merging");
    });
    bool cancelled = false;
    try { index.Rebuild(source); }
    catch (const std::runtime_error& error) { cancelled = std::string_view(error.what()) == "cancelled while merging"; }
    assert(cancelled && !std::filesystem::exists(SecondaryIndex::ManifestPath(directory.path())));
}

void PutTestField(Bytes& bytes, std::size_t at, std::uint64_t value, std::size_t width) {
    for (std::size_t i = 0U; i < width; ++i) bytes.at(at + i) = static_cast<std::uint8_t>(value >> (i * 8U));
}

void PrefixBuildBorrowsChunkInBatches() {
    test::ScopedTempDir directory("chunkdb-prefix-build-batches");
    constexpr std::size_t blocks = 8192U;
    constexpr std::size_t blob_bytes = 512U * 1024U;
    auto schema = Schema();
    schema.columns[3].nullable = false;
    schema.columns[4].type.size = blob_bytes;
    const ChunkLayout layout(schema, blocks, 1U << 20U);
    ChunkState state{.version = 7U, .payload = Bytes(layout.payload_bytes()), .presence_bitmap = Bytes(blocks / 8U, 0xFFU)};
    state.vars.Assign({4U, 0U}, Bytes{'a', 'b'});
    state.vars.Assign({4U, 4096U}, Bytes{'c', 'd'});
    state.vars.Assign({5U, 0U}, Bytes(blob_bytes, 0xAAU));
    const ChunkCoord coord{1, 2};
    std::size_t borrows = 0U;
    std::size_t copies = 0U;
    const IndexChunkSource source{
        .for_each = [&](const auto& visit) { visit(coord, state.version, true); },
        .read = [&](const auto&) { ++copies; return state; },
        .read_prefix = [&](const ChunkCoord& requested, std::uint64_t revision, const auto& visit) {
            assert(requested == coord && revision == state.version);
            ++borrows;
            const auto files = Files(directory.path());
            visit(state.presence_bitmap, state.vars);
            assert(files == Files(directory.path()));  // Spill files are produced after this borrow ends.
        },
    };
    SecondaryIndex index(directory.path(), layout, ColumnIndex(layout, "t"), Identity(4U, 1U), false, 1U);
    index.Rebuild(source);
    assert(copies == 0U && borrows == 3U);
    const auto entries = Effective(index);
    assert(entries.size() == blocks);
    assert((entries[blocks - 2U].key == Bytes{'a', 0U, 0U, 0U} && entries[blocks - 2U].block == 0U));
    assert((entries.back().key == Bytes{'c', 0U, 0U, 0U} && entries.back().block == 4096U));
    assert(index.Verify(source).empty());
}

void MarkSparse(const std::filesystem::path& path) {
#ifdef _WIN32
    const auto file = CreateFileW(path.c_str(), GENERIC_WRITE, 0U, nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
    assert(file != INVALID_HANDLE_VALUE);
    DWORD returned = 0U;
    assert(DeviceIoControl(file, FSCTL_SET_SPARSE, nullptr, 0U, nullptr, 0U, &returned, nullptr));
    assert(CloseHandle(file));
#else
    (void)path;
#endif
}

void RejectMalformedRunExtents() {
    for (const bool chunk_table : {true, false}) {
        test::ScopedTempDir directory("chunkdb-index-oversized");
        const auto root = directory.path() / "tables" / "t";
        const auto index_dir = root / "indexes" / "1";
        {
            TableFixture fixture(directory.path());
            assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
            assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
            assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        }
        const auto manifest_path = SecondaryIndex::ManifestPath(index_dir);
        auto manifest = ParseIndexManifest(LoadFile(manifest_path));
        auto& run = manifest.runs.front();
        const auto run_path = SecondaryIndex::RunPath(index_dir, run.generation);
        auto bytes = LoadFile(run_path);
        constexpr std::size_t footer_bytes = 44U;
        const auto old_footer = bytes.size() - footer_bytes;
        const auto blocks_at = ReadLe64(bytes, old_footer + 8U);
        const auto index_at = ReadLe64(bytes, old_footer + 16U);
        Bytes tail(bytes.begin() + static_cast<std::ptrdiff_t>(index_at), bytes.end());
        const auto footer = tail.size() - footer_bytes;
        constexpr std::uint64_t huge = std::uint64_t{1} << 32U;
        const auto target_index = chunk_table ? huge : blocks_at + 12U + huge - 4U;
        if (chunk_table) PutTestField(tail, footer + 8U, target_index, 8U);
        else PutTestField(bytes, static_cast<std::size_t>(blocks_at) + 4U, huge - 4U, 4U);
        PutTestField(tail, footer + 16U, target_index, 8U);
        PutTestField(tail, footer + 40U, Crc32(tail.data() + footer, 40U), 4U);

        MarkSparse(run_path);
        std::fstream file(run_path, std::ios::binary | std::ios::in | std::ios::out);
        file.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
        file.seekp(static_cast<std::streamoff>(target_index));
        file.write(reinterpret_cast<const char*>(tail.data()), static_cast<std::streamsize>(tail.size()));
        file.close();
        assert(file && std::filesystem::file_size(run_path) == target_index + tail.size());
        run.bytes = target_index + tail.size();
        AtomicWrite(manifest_path, SerializeIndexManifest(manifest), true, true);

        std::ostringstream findings;
        assert(VerifyDataDirectory(directory.path(), findings).errors != 0U);
        assert(findings.str().find(chunk_table ? "chunk table length disagrees with its row count" :
            "block size or entry count is invalid") != std::string::npos);
        TableFixture fixture(directory.path());
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        (void)CheckTableRun(root, lease->store(), {{0, 0}}, {7U});
    }
}

void TableWritesAndRecovery() {
    test::ScopedTempDir directory("chunkdb-secondary-index-table");
    const auto root = directory.path() / "tables" / "t";
    const std::vector<ChunkCoord> coords{{0, 0}, {1, 0}};
    std::filesystem::path run;
    {
        auto config = TableFixture::Config(directory.path(), 1024U);
        config.shared_durability_log_for_new_tables = false;
        TableFixture fixture(config);
        assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 7, expires = 1").starts_with(":"));
        assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        (void)CheckTableRun(root, store, coords, {7U});

        assert(fixture.Run("SET BLOCK 1 0 IN t n = 8").starts_with(":"));
        store.CheckpointForTests(0, 0);
        (void)CheckTableRun(root, store, coords, {7U, 8U});
        if (kFailpointsCompiled) {
            {
                txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE", "1");
                assert(fixture.Run("SET BLOCK 1 0 IN t n = 99").starts_with("-ERR "));
            }
            store.CheckpointForTests(0, 0);
            (void)CheckTableRun(root, store, coords, {7U, 8U});
        }

        auto state = store.ReadChunkState(0, 0);
        store.SetBlockInState(state, 1, 0, {{"n", std::uint64_t{9U}}});
        const auto changed = store.WriteChunkState(0, 0, state, state.version);
        assert(changed.ok);
        store.SetBlockInState(state, 1, 0, {{"n", std::uint64_t{99U}}});
        assert(!store.WriteChunkState(0, 0, state, state.version).ok);
        store.CheckpointForTests(0, 0);
        (void)CheckTableRun(root, store, coords, {7U, 9U});

        assert(fixture.Run("BEGIN") == "+OK\r\n");
        assert(fixture.Run("DELETE BLOCK 1 0 FROM t") == "_\r\n");
        assert(fixture.Run("SET BLOCK 4 0 IN t n = 10") == "_\r\n");
        assert(!fixture.Run("COMMIT").starts_with("-ERR"));
        store.CheckpointForTests(0, 0);
        store.CheckpointForTests(1, 0);
        (void)CheckTableRun(root, store, coords, {7U, 10U});

        const auto pass = store.ExpireBlocks(2U, false, {}, 10U, 1U);
        assert(pass.deleted == 1U);
        store.CheckpointForTests(0, 0);
        const auto persisted = CheckTableRun(root, store, coords, {10U});
        run = SecondaryIndex::RunPath(root / "indexes" / "1", persisted.runs.front().generation);
    }
    {
        std::ostringstream findings;
        assert(VerifyDataDirectory(directory.path(), findings).errors == 0U);
    }
    auto bytes = LoadFile(run);
    bytes.back() ^= 1U;
    std::ofstream output(run, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    output.close();
    assert(output);
    {
        std::ostringstream findings;
        assert(VerifyDataDirectory(directory.path(), findings).errors > 0U);
        assert(findings.str().find("secondary_index_invalid") != std::string::npos);
    }
    {
        TableFixture fixture(directory.path());
        auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        (void)CheckTableRun(root, lease->store(), coords, {10U});
    }
}

void PrefixIndexMaintenance() {
    test::ScopedTempDir directory("chunkdb-prefix-index-maintenance");
    const auto root = directory.path() / "tables" / "t";
    const auto options_have = [&](std::uint16_t type) {
        const auto bytes = LoadFile(StoreManifestPath(root));
        for (std::size_t at = 68U, end = at + ReadLe32(bytes, 64U); at < end; at += 4U + ReadLe16(bytes, at + 2U))
            if (ReadLe16(bytes, at) == type) return true;
        return false;
    };
    const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE ";
    constexpr std::string_view one = "%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:4\r\n:0\r\n:9\r\n";
    const auto check_lookup = [&](TableFixture& fixture) {
        assert(fixture.Run(lookup + "label = ''").starts_with(one));
        assert(fixture.Run(lookup + "data = x'0000ff'").starts_with(one));
        assert(fixture.Run(lookup + "label = 'abcdef'").starts_with("%3\r\n$4\r\nrows\r\n*0\r\n"));
    };
    {
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kPrefixTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 7, label = 'abcdef', data = x'000001'").starts_with(":"));
        assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        assert(options_have(kOptionSecondaryIndexes) && !options_have(kOptionPrefixIndexes));
        assert(fixture.Run("CREATE INDEX by_label ON t (label PREFIX 256)") == "+OK\r\n");
        assert(fixture.Run("CREATE INDEX by_data ON t (data PREFIX 2)") == "+OK\r\n");
        assert(!options_have(kOptionSecondaryIndexes) && options_have(kOptionPrefixIndexes));
        const auto definitions = ReadStoreManifest(root)->indexes;
        assert(definitions.size() == 3U && definitions[0].prefix == 0U && definitions[1].prefix == 256U &&
            definitions[2].prefix == 2U);
        assert(fixture.Run("DESCRIBE t").find("$6\r\nprefix\r\n:256\r\n") != std::string::npos);
        assert(fixture.Run(lookup + "label = 'abcdef'").find(":7\r\n") != std::string::npos);
        assert(fixture.Run("ALTER TABLE t RENAME COLUMN label TO renamed").find("drop index 'by_label'") != std::string::npos);

        auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        const auto layers = SecondaryIndex::ManifestPath(root / "indexes" / "3");
        const auto before = LoadFile(layers);
        TableIndexTestAccess::SetStagingBudget(store, 1U);
        assert(fixture.Run("BEGIN") == "+OK\r\n");
        assert(fixture.Run("SET BLOCK 4 0 IN t n = 9, label = '', data = x'0000ff'") == "_\r\n");
        assert(fixture.Run("DELETE BLOCK 0 0 FROM t") == "_\r\n");
        assert(!fixture.Run("COMMIT").starts_with("-ERR"));
        assert(LoadFile(layers) == before);
        check_lookup(fixture);  // The committed spill is readable before it is listed.
        store.CheckpointForTests(0, 0);
        store.CheckpointForTests(1, 0);
        assert(LoadFile(layers) != before);
    }
    {
        std::ostringstream findings;
        assert(VerifyDataDirectory(directory.path(), findings).errors == 0U);
    }
    // Missing derived layers rebuild from the recovered bytes and text.
    for (const auto* slot : {"2", "3"})
        assert(std::filesystem::remove(SecondaryIndex::ManifestPath(root / "indexes" / slot)));
    TableFixture reopened(directory.path());
    check_lookup(reopened);
    assert(reopened.Run("DROP INDEX by_label ON t") == "+OK\r\n");
    assert(reopened.Run("DROP INDEX by_data ON t") == "+OK\r\n");
    assert(options_have(kOptionSecondaryIndexes) && !options_have(kOptionPrefixIndexes));
    assert(reopened.Run(lookup + "n = 9").starts_with(one));
}

void NullablePrefixIndexStagesOnlyStoredValues() {
    test::ScopedTempDir directory("chunkdb-nullable-prefix-index-staging");
    TableFixture fixture(directory.path());
    assert(fixture.Run("CREATE TABLE t (n u16, label text(300) NULL, data bytes(300)) CHUNK 512 x 256 "
        "WITH durability_mode = 'fsync-wal', checkpoint_updates = 1000") == "+OK\r\n");
    {
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        auto state = store.ReadChunkState(0, 0);
        std::fill(state.presence_bitmap.begin(), state.presence_bitmap.end(), 0xFFU);
        store.SetBlockInState(state, 0, 0, {{"data", BytesValue{.bytes = {1U}}}});
        assert(store.WriteChunkState(0, 0, std::move(state), std::nullopt).ok);
    }
    assert(fixture.Run("CREATE INDEX by_label ON t (label PREFIX 256)") == "+OK\r\n");
    const auto lease = fixture.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    const auto slot = directory.path() / "tables" / "t" / "indexes" / "1";
    const auto files = Files(slot);
    const auto manifest = LoadFile(SecondaryIndex::ManifestPath(slot));
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 1").starts_with(":"));
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 2").starts_with(":"));
    const auto width = IndexPrefixKeyBytes(256U);
    assert(TableIndexTestAccess::DeltaBytes(store) <= SecondaryIndex::StageBytes(0U, width));
    assert(fixture.Run("SET BLOCK 0 0 IN t label = ''").starts_with(":"));
    assert(TableIndexTestAccess::DeltaBytes(store) <= SecondaryIndex::StageBytes(1U, width));
    assert(Files(slot) == files && LoadFile(SecondaryIndex::ManifestPath(slot)) == manifest);
    assert(fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE label = ''").starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
}

void RecoverNoncanonicalPrefixKey() {
    test::ScopedTempDir directory("chunkdb-prefix-index-key-recovery");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kPrefixTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t label = 'a'").starts_with(":"));
    assert(fixture.Run("SET BLOCK 1 0 IN t label = 'b'").starts_with(":"));
    assert(fixture.Run("CREATE INDEX by_label ON t (label PREFIX 3)") == "+OK\r\n");
    const auto slot = directory.path() / "tables" / "t" / "indexes" / "1";
    const auto manifest_path = SecondaryIndex::ManifestPath(slot);
    auto manifest = ParseIndexManifest(LoadFile(manifest_path));
    assert(manifest.runs.size() == 1U);
    const auto run = SecondaryIndex::RunPath(slot, manifest.runs.front().generation);
    auto bytes = LoadFile(run);
    const auto block = static_cast<std::size_t>(ReadLe64(bytes, bytes.size() - 44U + 8U));
    const auto width = IndexPrefixKeyBytes(3U);
    const auto entry_bytes = 2U + width + 2U * 8U + 12U;
    assert(ReadLe32(bytes, block) == 2U && ReadLe32(bytes, block + 4U) == 2U * entry_bytes);
    const auto second = block + 8U + entry_bytes;
    assert(bytes.at(second + 2U) == 'b' && bytes.at(second + 2U + width - 1U) == 0U);
    bytes.at(second + 2U + width - 1U) = 1U;  // Only the second key's padding changes.
    const auto block_crc = block + 8U + 2U * entry_bytes;
    PutTestField(bytes, block_crc, Crc32(bytes.data() + block, block_crc - block), 4U);
    manifest.runs.front().sha256 = crypto::Sha256Of(bytes);
    const std::string lookup = "GET BLOCKS FROM t COLUMNS label WHERE label = 'b'";
    const auto expected = fixture.Run(lookup);
    assert(expected.starts_with("%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:1\r\n:0\r\n$1\r\nb\r\n"));
    AtomicWrite(run, bytes, true, true);
    AtomicWrite(manifest_path, SerializeIndexManifest(manifest), true, true);
    assert(fixture.Run(lookup).find("reason=index_unavailable") != std::string::npos);
    assert(fixture.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(fixture.Run(lookup) == expected);
    assert(!std::filesystem::exists(run));
}

void IndexedLookupDamageAndRecovery() {
    test::ScopedTempDir directory("chunkdb-index-lookup-damage");
    const auto path = directory.path() / "tables" / "t" / "indexes" / "1";
    const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";
    std::string expected;
    {
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 7, expires = 1").starts_with(":"));
        assert(fixture.Run("SET BLOCK 1 0 IN t n = 7").starts_with(":"));
        assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        const auto manifest = ParseIndexManifest(LoadFile(SecondaryIndex::ManifestPath(path)));
        const auto run = SecondaryIndex::RunPath(path, manifest.runs.front().generation);
        expected = fixture.Run(lookup);
        assert(expected.starts_with("%3\r\n$4\r\nrows\r\n*2\r\n"));
        const auto first = fixture.Run(lookup + " LIMIT 1");
        const auto cursor_at = first.find("$5\r\nafter\r\n$");
        assert(cursor_at != std::string::npos);
        const auto cursor_start = first.find("\r\n", cursor_at + 12U) + 2U;
        const auto cursor = first.substr(cursor_start, first.size() - cursor_start - 2U);
        // Flip a key byte in the first data block while preserving file size.
        auto bytes = LoadFile(run);
        const auto at = static_cast<std::size_t>(ReadLe64(bytes, bytes.size() - 44U + 8U));
        bytes.at(at + 10U) ^= 1U;
        std::ofstream out(run, std::ios::binary | std::ios::trunc);
        out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
        out.close();
        assert(out);
        assert(fixture.Run(lookup).find("reason=index_unavailable") != std::string::npos);
        assert(fixture.Run(lookup + " ALLOW SCAN") == expected);
        assert(fixture.Run(lookup + " ALLOW SCAN AFTER '" + cursor + "'").find("reason=index_unavailable") != std::string::npos);
        assert(fixture.Run("GET BLOCKS 0 0 TO 64 0 FROM t WHERE n = 7").find("reason=index_unavailable") != std::string::npos);
        assert(fixture.Run("GET BLOCKS 0 0 TO 64 0 FROM t WHERE n = 7 ALLOW SCAN") ==
            fixture.Run("GET BLOCKS 0 0 TO 3 0 FROM t WHERE n = 7"));
        assert(fixture.Run("RECOVER TABLE t") == "+OK\r\n");
        assert(fixture.Run(lookup) == expected);
    }
    {
        auto config = TableFixture::Config(directory.path(), 1024U);
        config.access_mode = AccessMode::kReadOnly;
        TableFixture readonly(config);
        assert(readonly.Run(lookup) == expected);
        assert(readonly.Run(lookup + " ALLOW SCAN") == expected);
    }
    {
        const auto manifest_path = SecondaryIndex::ManifestPath(path);
        auto manifest = ParseIndexManifest(LoadFile(manifest_path));
        manifest.state = IndexState::kBuilding;
        const auto bytes = SerializeIndexManifest(manifest);
        std::ofstream out(manifest_path, std::ios::binary | std::ios::trunc);
        out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
        out.close();
        assert(out);
        TableFixture fixture(directory.path());
        assert(fixture.Run(lookup) == expected);
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease && lease->store().ExpireBlocks(2U, false, {}, 10U, 1U).deleted == 1U);
        const auto expired = fixture.Run(lookup);
        assert(expired.starts_with("%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:1\r\n:0\r\n:7\r\n"));
        assert(expired == fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE NOT (NOT (n = 7)) ALLOW SCAN"));
        assert(fixture.Run("DELETE BLOCK 1 0 FROM t").starts_with(":"));
        assert(fixture.Run(lookup).starts_with("%3\r\n$4\r\nrows\r\n*0\r\n"));
    }
}

void ReadOnlySecondaryIndexRefreshAndRefusal() {
    test::ScopedTempDir directory("chunkdb-read-only-secondary-index");
    auto config = TableFixture::Config(directory.path(), 1024U);
    TableFixture writer(config);
    assert(writer.Run("CREATE TABLE t (n u16) CHUNK 4 x 4 WITH durability_mode = 'fsync-wal', "
        "checkpoint_updates = 1000") == "+OK\r\n");
    assert(writer.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(writer.Run("SET BLOCK 4 0 IN t n = 7").starts_with(":"));
    assert(writer.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const auto lease = writer.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    const auto slot = TableIndexDirectory(directory.path() / "tables" / "t", store.store_id(), 1U);
    const auto manifest_path = SecondaryIndex::ManifestPath(slot);
    const auto first_manifest = LoadFile(manifest_path);

    config.access_mode = AccessMode::kReadOnly;
    TableFixture reader(config);
    const std::string lookup = "GET BLOCKS FROM t WHERE n = 7";
    const std::string scan = "GET BLOCKS FROM t WHERE NOT (NOT (n = 7)) ALLOW SCAN";
    const std::string rectangle = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE n = 7";
    const auto first = reader.Run(lookup + " LIMIT 1");
    const auto cursor_at = first.find("$5\r\nafter\r\n$");
    assert(cursor_at != std::string::npos);
    const auto cursor_start = first.find("\r\n", cursor_at + 12U) + 2U;
    const auto cursor = first.substr(cursor_start, first.size() - cursor_start - 2U);
    const auto initial = reader.Run(lookup);
    assert(initial.starts_with("%3\r\n$4\r\nrows\r\n*2\r\n") && initial == reader.Run(scan));
    assert(reader.Run(rectangle) == writer.Run(rectangle));
    assert(reader.Run("GET BLOCKS FROM t WHERE n IS NULL").find("reason=no_index") != std::string::npos);
    assert(reader.Run("SET BLOCK 0 0 IN t n = 8").starts_with("-ERR"));

    assert(writer.Run("DELETE BLOCK 0 0 FROM t").starts_with(":"));
    assert(reader.Run(lookup).find("reason=index_unavailable") != std::string::npos);
    assert(writer.Run("SET BLOCK 8 0 IN t n = 7").starts_with(":"));
    assert(LoadFile(manifest_path) == first_manifest);
    assert(reader.Run(lookup).find("reason=index_unavailable") != std::string::npos);
    assert(reader.Run(rectangle).find("reason=index_unavailable") != std::string::npos);
    const auto current = reader.Run(scan);
    assert(current != initial && current == reader.Run(lookup + " ALLOW SCAN"));
    assert(reader.Run(rectangle + " ALLOW SCAN") == writer.Run(rectangle));
    assert(reader.Run(lookup + " ALLOW SCAN AFTER '" + cursor + "'").find("reason=index_unavailable") != std::string::npos);

    store.CheckpointForTests(0, 0);
    const auto new_manifest = LoadFile(manifest_path);
    assert(new_manifest != first_manifest);
    assert(reader.Run(lookup) == current && reader.Run(rectangle) == writer.Run(rectangle));

    // Race another writer publication against candidate recheck on the open reader.
    struct Interleave final : CommandEngineTestHook {
        explicit Interleave(TableFixture& writer) : writer(writer) {}
        void Run(Point point, std::string_view) override {
            if (point == Point::kBeforeIndexedBlockRecheck)
                assert(writer.Run("SET BLOCK 12 0 IN t n = 7").starts_with(":"));
        }
        TableFixture& writer;
    } interleave(writer);
    reader.engine.SetHookForTests(&interleave);
    assert(reader.Run(lookup).starts_with("-ERR BUSY reason=index_changed "));
    reader.engine.SetHookForTests(nullptr);
    assert(reader.Run(lookup).find("reason=index_unavailable") != std::string::npos);
    store.CheckpointForTests(3, 0);
    const auto latest = reader.Run(lookup);
    assert(latest.starts_with("%3\r\n$4\r\nrows\r\n*3\r\n") && latest == reader.Run(scan));

    std::map<std::filesystem::path, std::vector<std::uint8_t>> original;
    for (const auto& file : Files(slot)) original.emplace(file, LoadFile(slot / file));
    const auto ready = ParseIndexManifest(original.at("manifest"));
    assert(!ready.runs.empty());
    const auto run = SecondaryIndex::RunPath(slot, ready.runs.front().generation);
    auto damaged = original.at(run.filename());
    damaged.front() ^= 1U;
    // Keep the warm reader's manifest unchanged while replacing a listed file.
    AtomicWrite(run, damaged, true, true);
    assert(reader.Run(lookup).find("reason=index_unavailable") != std::string::npos);
    assert(reader.Run(lookup + " ALLOW SCAN") == latest && LoadFile(run) == damaged);
    AtomicWrite(run, original.at(run.filename()), true, true);
    assert(reader.Run(lookup) == latest);

    if (kFailpointsCompiled) {
        {
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_LOOKUP_READ_EIO_ONCE", "1");
            assert(reader.Run(lookup).starts_with("-ERR INVALID_ARGUMENT reason=index_unavailable "));
        }
        assert(reader.Run(lookup) == latest);
        {
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_LOOKUP_READ_EIO_ONCE", "1");
            assert(reader.Run(lookup + " ALLOW SCAN") == latest);
        }
        {
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_LOOKUP_OPEN_EMFILE_ONCE", "1");
            assert(reader.Run(lookup + " ALLOW SCAN").starts_with("-ERR BUSY reason=index_resource "));
        }
    }

    auto building = ready;
    building.state = IndexState::kBuilding;
    AtomicWrite(manifest_path, SerializeIndexManifest(building), true, true);
    assert(reader.Run(lookup).find("reason=index_unavailable") != std::string::npos);
    assert(reader.Run(lookup + " ALLOW SCAN") == latest);
    assert(LoadFile(manifest_path) == SerializeIndexManifest(building));
    assert(std::filesystem::remove(manifest_path));
    assert(reader.Run(lookup).find("reason=index_unavailable") != std::string::npos);
    assert(!std::filesystem::exists(manifest_path));
    AtomicWrite(manifest_path, original.at("manifest"), true, true);
    assert(reader.Run(lookup) == latest);
    assert(Files(slot).size() == original.size());
    for (const auto& [file, bytes] : original) assert(LoadFile(slot / file) == bytes);
}

void ReadOnlyIndexWaitsForManifestRecovery() {
    if (!kFailpointsCompiled) return;
    test::ScopedTempDir directory("chunkdb-read-only-index-uncertain");
    auto config = TableFixture::Config(directory.path(), 1024U);
    TableFixture writer(config);
    assert(writer.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    assert(writer.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(writer.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    config.access_mode = AccessMode::kReadOnly;
    TableFixture reader(config);
    const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";
    assert(reader.Run(lookup).starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
    assert(writer.Run("SET BLOCK 4 0 IN t n = 7").starts_with(":"));
    assert(reader.Run("GET BLOCK 4 0 FROM t COLUMNS n") == "*1\r\n:7\r\n");
    {
        const auto lease = writer.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        const auto slot = TableIndexDirectory(store.data_dir(), store.store_id(), 1U);
        const auto path = SecondaryIndex::ManifestPath(slot);
        const auto before = LoadFile(path);
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_MANIFEST_AFTER_REPLACE_FAIL_ONCE", "1");
        bool failed = false;
        try { store.CheckpointForTests(1, 0); }
        catch (const std::runtime_error&) { failed = true; }
        assert(failed && LoadFile(path) != before);
    }
    assert(reader.Run(lookup).starts_with("-ERR BUSY reason=index_changed "));
    assert(reader.Run(lookup + " ALLOW SCAN").starts_with("-ERR BUSY reason=index_changed "));
    assert(writer.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(reader.Run(lookup).starts_with("%3\r\n$4\r\nrows\r\n*2\r\n"));
}

void ReadOnlyIndexWaitsForSpillMergeRecovery() {
    if (!kFailpointsCompiled) return;
    test::ScopedTempDir directory("chunkdb-index-spill-merge");
    auto config = TableFixture::Config(directory.path(), 1024U);
    TableFixture writer(config);
    assert(writer.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    // Each one-entry checkpoint stays below a quarter of the five-entry base.
    for (int x = 0; x < 5; ++x)
        assert(writer.Run("SET BLOCK " + std::to_string(x) + " 0 IN t n = 7").starts_with(":"));
    assert(writer.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const auto slot = directory.path() / "tables" / "t" / "indexes" / "1";
    {
        const auto lease = writer.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        for (std::size_t i = 1U; i < kMaxIndexRuns; ++i) {
            const auto chunk = static_cast<std::int64_t>(i + 1U);
            assert(writer.Run("SET BLOCK " + std::to_string(chunk * 4) + " 0 IN t n = 8").starts_with(":"));
            store.CheckpointForTests(chunk, 0);
        }
        assert(ReadIndexManifest(slot).runs.size() == kMaxIndexRuns);
        TableIndexTestAccess::SetStagingBudget(store, 1U);
    }
    config.access_mode = AccessMode::kReadOnly;
    TableFixture reader(config);
    const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";
    const auto before = reader.Run(lookup);
    assert(before.starts_with("%3\r\n$4\r\nrows\r\n*5\r\n"));
    {
        // Preparing the spill merges the existing runs before the WAL decision.
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_MANIFEST_AFTER_REPLACE_FAIL_ONCE", "1");
        assert(writer.Run("SET BLOCK 0 0 IN t n = 9").starts_with("-ERR "));
        assert(ReadIndexManifest(slot).runs.size() == 1U);
    }
    assert(reader.Run(lookup).starts_with("-ERR BUSY reason=index_changed "));
    assert(reader.Run(lookup + " ALLOW SCAN").starts_with("-ERR BUSY reason=index_changed "));
    assert(writer.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(reader.Run(lookup) == before && writer.Run(lookup) == before);
    assert(writer.Run("GET BLOCK 0 0 FROM t COLUMNS n") == "*1\r\n:7\r\n");
}

void ReadOnlyIndexRecheckWhileWriterIsPublishing() {
    test::ScopedTempDir directory("chunkdb-read-only-index-recheck-odd");
    auto config = TableFixture::Config(directory.path(), 1024U);
    TableFixture writer(config);
    assert(writer.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    assert(writer.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(writer.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const auto lease = writer.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    config.access_mode = AccessMode::kReadOnly;
    TableFixture reader(config);
    const std::string lookup = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE n = 7";
    const auto expected = reader.Run(lookup);
    assert(expected.starts_with("*1\r\n"));
    struct Recheck final : CommandEngineTestHook {
        explicit Recheck(ChunkStore& store) : store(store) {}
        void Run(Point point, std::string_view) override {
            if (point != Point::kBeforeIndexedBlockRecheck) return;
            start.count_down();
            assert(store.WaitForCheckpointBeforeWalRemovalForTests());
        }
        ChunkStore& store;
        std::latch start{1};
    } recheck(store);
    store.ArmCheckpointBeforeWalRemovalPauseForTests();
    auto checkpoint = std::async(std::launch::async, [&] {
        recheck.start.wait();
        store.CheckpointForTests(0, 0);
    });
    reader.engine.SetHookForTests(&recheck);
    const auto reply = reader.Run(lookup);
    assert((store.SnapshotGenerationForTests() & 1U) != 0U);
    store.ResumeCheckpointBeforeWalRemovalForTests();
    checkpoint.get();
    reader.engine.SetHookForTests(nullptr);
    assert(reply.starts_with("-ERR BUSY reason=index_changed "));
    const auto indexed = reader.Run(lookup);
    assert(indexed.starts_with("*1\r\n") &&
        indexed == reader.Run("GET BLOCKS 0 0 TO 64 0 FROM t WHERE NOT (NOT (n = 7)) ALLOW SCAN"));
}

void ReadOnlyIndexCacheAdmitsAndEvictsAcrossTables() {
    const auto handles = ReadOnlyIndexHandleLimit();
    if (handles < 2U) return;
    test::ScopedTempDir directory("chunkdb-read-only-index-cache");
    auto config = TableFixture::Config(directory.path(), 1024U);
    TableFixture writer(config);
    const auto name = [](std::size_t slot) { return "t" + std::to_string(slot); };
    for (std::size_t slot = 0U; slot < handles; ++slot) {
        const auto table = name(slot);
        // The online builder can see a resident WAL batch. The read-only
        // reader needs the producing chunk revision in the WAL on disk.
        assert(writer.Run("CREATE TABLE " + table + " (n u8) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'") == "+OK\r\n");
        assert(writer.Run("SET BLOCK 0 0 IN " + table + " n = 7").starts_with(":"));
        assert(writer.Run("CREATE INDEX by_n ON " + table + " (n)") == "+OK\r\n");
        const auto root = directory.path() / "tables" / table;
        const auto index = TableIndexDirectory(root, writer.catalog->Require(table)->store_id(), 1U);
        assert(ReadIndexManifest(index).runs.size() == 1U);
    }
    config.access_mode = AccessMode::kReadOnly;
    TableFixture reader(config);
    const auto query = [&](std::size_t slot) { return "GET BLOCKS FROM " + name(slot) + " WHERE n = 7"; };
    const auto require_row = [&](std::size_t slot) {
        const auto reply = reader.Run(query(slot));
        if (!reply.starts_with("%3\r\n$4\r\nrows\r\n*1\r\n")) {
            std::fprintf(stderr, "expected one indexed row for %s, got %s", name(slot).c_str(), reply.c_str());
            assert(false);
        }
    };
    const auto owner = [&](std::size_t slot) {
        const auto lease = reader.catalog->Require(name(slot))->Acquire();
        assert(lease);
        return TableIndexTestAccess::ReadOnlyIndexOwner(lease->store());
    };
    // Leave one descriptor for the metadata/identity probe, then pin all
    // the run descriptors so another table cannot reclaim an idle entry.
    const auto last = handles - 1U;
    std::vector<std::shared_ptr<TableSecondaryIndexes>> pinned;
    for (std::size_t slot = 0U; slot < last; ++slot) {
        require_row(slot);
        pinned.push_back(owner(slot).lock());
        assert(pinned.back());
    }
    assert(reader.Run(query(last)).starts_with("-ERR BUSY reason=index_resource "));
    const auto first = owner(0U);
    pinned.clear();
    require_row(last);
    assert(first.expired());
    if (last > 1U) assert(!owner(1U).expired());
    const auto retired = owner(last);
    assert(!retired.expired());
    // Observe the durable definition removal before the writer retires its
    // slot directory. This isolates cache retirement from filesystem rename
    // rules for directories with outstanding handles.
    const auto root = directory.path() / "tables" / name(last);
    const auto manifest_path = StoreManifestPath(root);
    const auto original = LoadFile(manifest_path);
    auto definition_removed = ReadStoreManifest(root);
    assert(definition_removed && definition_removed->indexes.size() == 1U);
    definition_removed->indexes.clear();
    definition_removed->features.incompat &= ~kFeatureSecondaryIndexes;
    AtomicWrite(manifest_path, SerializeStoreManifest(*definition_removed), true, true);
    assert(reader.Run(query(last)).starts_with("-ERR INVALID_ARGUMENT reason=index_unavailable "));
    assert(retired.expired());
    AtomicWrite(manifest_path, original, true, true);
    assert(writer.Run("DROP INDEX by_n ON " + name(last)) == "+OK\r\n");
}

void IndexedLookupTransientOpenFailure() {
    if (!kFailpointsCompiled) return;
    test::ScopedTempDir directory("chunkdb-index-lookup-open");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_LOOKUP_OPEN_EMFILE_ONCE", "1");
        const std::function<void(std::size_t)> refuse_candidates = [](std::size_t bytes) {
            if (bytes > 1024U * 1024U) throw ReplyAdmissionError("test candidate budget exceeded");
        };
        assert(fixture.engine.Execute(fixture.session, lookup, {}, nullptr, &refuse_candidates)
            .starts_with("-ERR BUSY reason=reply_budget "));
        // Admission refused before any attempt to open the index run.
        assert(fixture.Run(lookup).starts_with("-ERR BUSY reason=index_resource "));
    }
    assert(fixture.Run("SET BLOCK 4 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run(lookup).starts_with("%3\r\n$4\r\nrows\r\n*2\r\n"));
}

void IndexedLookupConcurrentPublication() {
    test::ScopedTempDir directory("chunkdb-index-lookup-publication");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    SessionState writer;
    assert(fixture.engine.Execute(writer, "HELLO 3\r\n").starts_with("%"));
    struct WriteDuringRecheck final : CommandEngineTestHook {
        WriteDuringRecheck(CommandEngine& engine, SessionState& writer) : engine(engine), writer(writer) {}
        void Run(Point point, std::string_view) override {
            if (point != Point::kBeforeIndexedBlockRecheck) return;
            const auto x = std::to_string(++writes * 4U);
            assert(engine.Execute(writer, "SET BLOCK " + x + " 0 IN t n = 7\r\n").starts_with(":"));
        }
        CommandEngine& engine;
        SessionState& writer;
        std::size_t writes = 0U;
    } hook{fixture.engine, writer};
    fixture.engine.SetHookForTests(&hook);
    const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";
    const std::string rectangle = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE n = 7";
    assert(fixture.Run(lookup).starts_with("-ERR BUSY reason=index_changed "));
    assert(fixture.Run(rectangle).starts_with("-ERR BUSY reason=index_changed "));
    for (const auto* hello : {"HELLO 3\r\n", "HELLO 3 WITH block_value_lookup=false\r\n"}) {
        SessionState reader;
        assert(fixture.engine.Execute(reader, hello).starts_with("%"));
        assert(fixture.engine.Execute(reader, rectangle + "\r\n").starts_with("*"));
        assert(fixture.engine.Execute(reader, rectangle + " ALLOW SCAN\r\n")
            .starts_with("-ERR BUSY reason=index_changed "));
    }
    fixture.engine.SetHookForTests(nullptr);
    assert(hook.writes == 4U);
    assert(fixture.Run(lookup).starts_with("%3\r\n$4\r\nrows\r\n*5\r\n"));
}

void IndexedLookupChunkReadBound() {
    test::ScopedTempDir directory("chunkdb-index-lookup-chunk-bound");
    TableFixture fixture(directory.path());
    assert(fixture.Run("CREATE TABLE t (v u8, marker u8) CHUNK 1 x 1") == "+OK\r\n");
    for (std::size_t x = 0U; x <= 64U; ++x)
        assert(fixture.Run("SET BLOCK " + std::to_string(x) + " 0 IN t v = 1, marker = " +
            (x == 64U ? "1" : "0")).starts_with(":"));
    assert(fixture.Run("CREATE INDEX by_v ON t (v)") == "+OK\r\n");
    const std::string lookup = "GET BLOCKS FROM t COLUMNS marker WHERE v = 1 AND marker = 1 LIMIT 1";
    constexpr std::string_view prefix = "%3\r\n$4\r\nrows\r\n*0\r\n$4\r\nmore\r\n#t\r\n$5\r\nafter\r\n$";
    const auto first = fixture.Run(lookup);
    assert(first.starts_with(prefix));
    const auto start = first.find("\r\n", prefix.size()) + 2U;
    const auto cursor = first.substr(start, first.size() - start - 2U);
    assert(fixture.Run(lookup + " AFTER '" + cursor + "'").starts_with("%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:64\r\n:0\r\n:1\r\n"));

    const std::string at_limit = "GET BLOCKS 0 0 TO 63 0 FROM t WHERE ";
    const std::string over_limit = "GET BLOCKS 0 0 TO 64 0 FROM t WHERE ";
    for (const auto* begin : {"BEGIN", "BEGIN READ ONLY"}) {
        assert(fixture.Run(begin) == "+OK\r\n");
        const auto indexed = fixture.Run(at_limit + "v = 1");
        assert(indexed.starts_with("*64\r\n") && indexed == fixture.Run(at_limit + "NOT (NOT (v = 1)) ALLOW SCAN"));
        assert(fixture.Run(over_limit + "v = 1").starts_with("-ERR INVALID_ARGUMENT reason=index_candidate_limit "));
        const auto scanned = fixture.Run(over_limit + "v = 1 ALLOW SCAN");
        assert(scanned.starts_with("*65\r\n") && scanned == fixture.Run(over_limit + "NOT (NOT (v = 1)) ALLOW SCAN"));
        assert(fixture.Run("ROLLBACK") == "+OK\r\n");
    }
}

void IndexedLookupCandidateBounds() {
    test::ScopedTempDir directory("chunkdb-index-lookup-bounds");
    TableFixture fixture(directory.path());
    assert(fixture.Run("CREATE TABLE t (v u16, marker u8) CHUNK 64 x 128") == "+OK\r\n");
    {
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        auto state = store.ReadChunkState(0, 0);
        for (std::int64_t y = 0; y <= 64; ++y)
            for (std::int64_t x = 0; x < 64; ++x)
                store.SetBlockInState(state, x, y, {{"v", std::uint64_t{1U}},
                    {"marker", std::uint64_t{x == 63 && y == 64 ? 1U : 0U}}});
        assert(store.WriteChunkState(0, 0, std::move(state), std::nullopt).ok);
    }
    assert(fixture.Run("CREATE INDEX by_v ON t (v)") == "+OK\r\n");
    const std::string indexed = "GET BLOCKS FROM t COLUMNS marker WHERE v = 1 AND marker = 1";
    const std::string scan = "GET BLOCKS FROM t COLUMNS marker WHERE marker = 1 ALLOW SCAN";
    for (const auto& query : {indexed, scan}) {
        const auto first = fixture.Run(query);
        constexpr std::string_view prefix = "%3\r\n$4\r\nrows\r\n*0\r\n$4\r\nmore\r\n#t\r\n$5\r\nafter\r\n$";
        assert(first.starts_with(prefix));
        const auto begin = first.find("\r\n", prefix.size()) + 2U;
        const auto cursor = first.substr(begin, first.size() - begin - 2U);
        const auto second = fixture.Run(query + " AFTER '" + cursor + "'");
        assert(second.starts_with("%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:63\r\n:64\r\n:1\r\n"));
        assert(second.find("#f\r\n") != std::string::npos);
    }
    for (const auto* begin : {"BEGIN", "BEGIN READ ONLY"}) {
        assert(fixture.Run(begin) == "+OK\r\n");
        assert(fixture.Run(indexed).starts_with("-ERR INVALID_ARGUMENT reason=index_candidate_limit "));
        const auto first = fixture.Run(indexed + " ALLOW SCAN");
        constexpr std::string_view prefix = "%3\r\n$4\r\nrows\r\n*0\r\n$4\r\nmore\r\n#t\r\n$5\r\nafter\r\n$";
        assert(first.starts_with(prefix) && first == fixture.Run(scan));
        const auto start = first.find("\r\n", prefix.size()) + 2U;
        const auto after = " AFTER '" + first.substr(start, first.size() - start - 2U) + "'";
        assert(fixture.Run(indexed + after).starts_with("-ERR INVALID_ARGUMENT reason=no_index "));
        const auto second = fixture.Run(indexed + " ALLOW SCAN" + after);
        assert(second.starts_with("%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:63\r\n:64\r\n:1\r\n") && second == fixture.Run(scan + after));
        assert(fixture.Run("ROLLBACK") == "+OK\r\n");
    }
    const std::string rect = "GET BLOCKS 0 0 TO 1024 64 FROM t WHERE v = 1 AND marker = 1";
    assert(fixture.Run(rect).find("reason=index_candidate_limit") != std::string::npos);
    assert(fixture.Run(rect + " ALLOW SCAN") ==
        fixture.Run("GET BLOCKS 0 0 TO 63 64 FROM t WHERE marker = 1"));

    // The other local rows of the same chunk count as seek work, not as
    // candidates for a one-row block selection.
    const std::string strip = "GET BLOCKS 0 0 TO 1024 0 FROM t WHERE ";
    const auto clipped = fixture.Run(strip + "v = 1");
    assert(clipped.starts_with("*1\r\n"));
    assert(clipped == fixture.Run(strip + "NOT (NOT (v = 1)) ALLOW SCAN"));

    assert(fixture.Run("SET BLOCK -64 0 IN t v = 1").starts_with(":"));
    assert(fixture.Run("SET BLOCK 1024 0 IN t v = 2").starts_with(":"));
    const std::string page = "GET BLOCKS -64 0 TO 1024 64 FROM t LIMIT 1";
    constexpr std::string_view one_chunk = "%3\r\n$6\r\nchunks\r\n*1\r\n";
    const auto first_page = fixture.Run(page + " WHERE v = 1");
    assert(first_page.starts_with(one_chunk));
    assert(first_page == fixture.Run(page + " WHERE NOT (NOT (v = 1)) ALLOW SCAN"));
    const std::string last = page + " AFTER 15 0";
    const auto last_page = fixture.Run(last + " WHERE v IN (1, 2)");
    assert(last_page.starts_with(one_chunk));
    assert(last_page == fixture.Run(last + " WHERE NOT (NOT (v IN (1, 2))) ALLOW SCAN"));
}

void IndexedWritesReserveBeforeEncoding() {
    test::ScopedTempDir directory("chunkdb-index-write-budget");
    auto config = TableFixture::Config(directory.path(), 1024U);
    config.shared_durability_log_for_new_tables = false;
    TableFixture fixture(config);
    assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const auto root = directory.path() / "tables" / "t";
    const auto path = root / "indexes" / "1";
    const auto manifest = SecondaryIndex::ManifestPath(path);
    auto lease = fixture.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    TableIndexTestAccess::SetStagingBudget(store, SecondaryIndex::StageBytes(1U, 2U) + 1U);
    const auto before = LoadFile(manifest);
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(LoadFile(manifest) == before);
    assert(fixture.Run("SET BLOCK 4 0 IN t n = 8").starts_with(":"));
    assert(LoadFile(manifest) != before);  // Room for one staged entry, but not both deltas.
    store.CheckpointForTests(0, 0);
    store.CheckpointForTests(1, 0);
    (void)CheckTableRun(root, store, {{0, 0}, {1, 0}}, {7U, 8U});
    const auto prior_files = Files(path);
    const auto synced = LoadFile(manifest);

    TableIndexTestAccess::SetStagingBudget(store, 1U);
    if (kFailpointsCompiled) {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE", "1");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 99").starts_with("-ERR "));
        assert(Files(path) == prior_files && LoadFile(manifest) == synced);
        assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS n") == "*1\r\n:7\r\n");
    }

    assert(fixture.Run("BEGIN") == "+OK\r\n");
    // The transaction visits coordinates in run-table order even when
    // the statements touch them in the opposite order.
    assert(fixture.Run("SET BLOCK 4 0 IN t n = 10") == "_\r\n");
    assert(fixture.Run("DELETE BLOCK 0 0 FROM t") == "_\r\n");
    assert(!fixture.Run("COMMIT").starts_with("-ERR"));
    assert(LoadFile(manifest) == synced);
    assert(Files(path).size() == prior_files.size() + 1U);
    // The pending run replaces an old key and shadows a deleted block.
    const auto lookup = fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE n >= 7");
    assert(lookup.starts_with("%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:4\r\n:0\r\n:10\r\n"));
    assert(lookup == fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE NOT (NOT (n >= 7)) ALLOW SCAN"));
    store.CheckpointForTests(0, 0);
    store.CheckpointForTests(1, 0);
    (void)CheckTableRun(root, store, {{0, 0}, {1, 0}}, {10U});
    lease.reset();

    assert(fixture.Run("CREATE INDEX by_expires ON t (expires)") == "+OK\r\n");
    const auto reopened = fixture.catalog->Require("t")->Acquire();
    assert(reopened);
    auto& both = reopened->store();
    TableIndexTestAccess::SetStagingBudget(both,
        SecondaryIndex::StageBytes(1U, 2U) + SecondaryIndex::StageBytes(1U, 8U) - 1U);
    const auto second_path = root / "indexes" / "2";
    const auto second_manifest = SecondaryIndex::ManifestPath(second_path);
    const auto first_index_before = LoadFile(manifest);
    const auto second_index_before = LoadFile(second_manifest);
    const auto first_index_files = Files(path).size();
    const auto second_index_files = Files(second_path).size();
    assert(fixture.Run("SET BLOCK 8 0 IN t n = 11, expires = 12").starts_with(":"));
    assert(LoadFile(manifest) == first_index_before && LoadFile(second_manifest) == second_index_before);
    assert(Files(path).size() == first_index_files + 1U && Files(second_path).size() == second_index_files + 1U);
    both.CheckpointForTests(2, 0);
    assert(LoadFile(manifest) != first_index_before && LoadFile(second_manifest) != second_index_before);
    std::ostringstream findings;
    assert(VerifyDataDirectory(directory.path(), findings).errors == 0U);
}

void SpillRunStreamsSortedEntries() {
    test::ScopedTempDir directory("chunkdb-index-streamed-spill");
    constexpr std::size_t blocks = 65536U;
    constexpr std::uint32_t width = 2048U;
    TableSchema schema;
    schema.next_column_id = 2U;
    schema.columns = {Make(1U, "wide", ColumnKind::kBits, width)};
    const ChunkLayout layout(std::move(schema), blocks, 64U * 1024U * 1024U);
    const auto* fixed = layout.FixedColumnAt(0U);
    assert(fixed != nullptr);
    const auto root = directory.path();
    const ChunkCoord coord{1, 0};
    const ChunkCoord erased{0, 0};
    ChunkState state{.version = 2U, .written = true};
    state.payload.assign(layout.payload_bytes(), 0U);
    state.presence_bitmap.assign(blocks / 8U, 0xFFU);
    for (std::size_t block = 0U; block < blocks; ++block) {
        const auto rank = blocks - 1U - block;
        const auto offset = fixed->values + block * (width / 8U);
        state.payload[offset] = static_cast<std::uint8_t>(rank >> 8U);
        state.payload[offset + 1U] = static_cast<std::uint8_t>(rank);
    }
    const IndexChunkSource empty{.for_each = [](const auto&) {}};
    SecondaryIndex index(root, layout, 0U, Identity(1U));
    index.Rebuild(empty);
    index.Replace(erased, 1U, {IndexEntry{.key = Bytes(width / 8U, 0U), .coord = erased}});
    index.Flush();
    const auto generation = index.manifest_generation();
    auto prepared = index.PrepareRun(state.version, 2U, [&](const auto& visit) {
        visit(erased, {}, {}, ChunkVars{});
        visit(coord, state.presence_bitmap, state.payload, state.vars);
    });
    std::uint64_t covered = 0U;
    assert(index.Covered(erased, &covered) && covered == 1U);
    prepared.Publish();
    assert(index.manifest_generation() == generation && index.delta_chunks() == 0U);
    assert(index.Covered(erased, &covered) && covered == state.version);
    const auto check = [&](const SecondaryIndex& layer) {
        std::size_t seen = 0U;
        layer.ForEach([&](const IndexEntry& entry) {
            assert(seen < blocks && entry.coord == coord && entry.block == blocks - 1U - seen);
            assert(entry.key.size() == width / 8U && entry.key[0] == static_cast<std::uint8_t>(seen >> 8U));
            assert(entry.key[1] == static_cast<std::uint8_t>(seen));
            ++seen;
            return true;
        });
        assert(seen == blocks);
    };
    check(index);
    index.Flush();
    assert(index.manifest_generation() > generation);
    const IndexChunkSource source{
        .for_each = [&](const auto& visit) {
            visit(erased, state.version, false);
            visit(coord, state.version, true);
        },
        .retain_empty_revisions = true,
    };
    SecondaryIndex reopened(root, layout, 0U, Identity(1U), true);
    const auto report = reopened.Open(source);
    assert(report.rebuilt.empty() && report.recomputed == 0U);
    check(reopened);  // Opening also validates the streamed block index.
}

void ChunkBlockBatchesMaintainIndexes() {
    test::ScopedTempDir directory("chunkdb-index-block-batch");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1") == "+OK\r\n");
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const auto root = directory.path() / "tables" / "t";
    const auto lease = fixture.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    const std::vector<ChunkCoord> coords{{0, 0}, {1, 0}};

    assert(fixture.Run("SET CHUNK 0 0 IN t BLOCKS (SET 0 0 n=7), (SET 1 0 n=8)").starts_with(":"));
    (void)CheckTableRun(root, store, coords, {7U, 8U});
    assert(fixture.Run("SET CHUNK 1 0 IN t BLOCKS (SET 4 0 n=10) IF ABSENT").starts_with(":"));
    (void)CheckTableRun(root, store, coords, {7U, 8U, 10U});
    assert(fixture.Run("BEGIN") == "+OK\r\n");
    assert(fixture.Run("SET CHUNK 0 0 IN t BLOCKS (DELETE 0 0), (SET 1 0 n=9)") == "_\r\n");
    assert(fixture.Run("COMMIT").starts_with(":"));
    (void)CheckTableRun(root, store, coords, {9U, 10U});
}

void InlineCheckpointUsesMutationIndexSelection() {
    test::ScopedTempDir directory("chunkdb-index-inline-checkpoint");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1") == "+OK\r\n");
    const std::string first = "SET BLOCK 0 0 IN t n = 7";
    const auto root = directory.path() / "tables" / "t";
    assert(fixture.Run(first).starts_with(":"));
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 9").starts_with(":"));
    {
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        (void)CheckTableRun(root, lease->store(), {{0, 0}}, {9U});
    }
    assert(fixture.Run("DROP INDEX by_n ON t") == "+OK\r\n");
    assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS n") == "*1\r\n:9\r\n");
    assert((ReadStoreManifest(root)->features.incompat & kFeatureSecondaryIndexes) == 0U);
}

void IndexedWritersAdmitBeforeTakingChunkLocks() {
    test::ScopedTempDir directory("chunkdb-index-wal-admission");
    TableFixture fixture(directory.path(), 1U);
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const auto lease = fixture.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    store.SetBlock(4, 0, {{"n", std::uint64_t{7U}}});
    assert(store.MaxOpenWalStreamsForTests() == 1U && store.OpenWalStreamCountForTests() == 1U);

    std::latch deciding{1}, allow_decision{1};
    std::thread a([&] {
        bool entered = false;
        const ScopedDecisionHook hook([&] {
            deciding.count_down();
            allow_decision.wait();
        }, entered);
        store.SetBlock(0, 0, {{"n", std::uint64_t{8U}}});
        assert(entered);
    });
    deciding.wait();

    std::latch admitting{1}, allow_admission{1};
    const std::function<void()> waiting = [&] {
        admitting.count_down();
        allow_admission.wait();
    };
    TableIndexTestAccess::BeforeAdmission(store, &waiting);
    std::thread b([&] { store.SetBlock(4, 0, {{"n", std::uint64_t{9U}}}); });
    admitting.wait();
    // B owns the only cached stream. A must be able to lock B's chunk
    // while B is at indexed admission.
    const bool can_evict = TableIndexTestAccess::CanLockChunk(store, {1, 0});
    allow_admission.count_down();
    allow_decision.count_down();
    a.join();
    b.join();
    TableIndexTestAccess::BeforeAdmission(store, nullptr);
    assert(can_evict);
    store.CheckpointForTests(0, 0);
    store.CheckpointForTests(1, 0);
    (void)CheckTableRun(directory.path() / "tables" / "t", store, {{0, 0}, {1, 0}}, {8U, 9U});
}

void RecoverFailedIndexCheckpoint() {
    if (!kFailpointsCompiled) return;
    test::ScopedTempDir directory("chunkdb-index-recover-layers");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1") == "+OK\r\n");
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_MANIFEST_AFTER_REPLACE_FAIL_ONCE", "1");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    }
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 9").find("index_recovery_required") != std::string::npos);
    assert(fixture.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS n") == "*1\r\n:7\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 8").starts_with(":"));
    const auto lease = fixture.catalog->Require("t")->Acquire();
    assert(lease);
    (void)CheckTableRun(directory.path() / "tables" / "t", lease->store(), {{0, 0}}, {8U});
}

void IndexDdlReportsCommittedWhenReopenFails() {
    if (!kFailpointsCompiled) return;
    {
        test::ScopedTempDir directory("chunkdb-index-reopen-failure");
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
        assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        const auto path = directory.path() / "tables" / "t";
        SessionState watcher;
        assert(fixture.engine.Execute(watcher, "HELLO 3\r\n").starts_with("%"));
        assert(fixture.engine.Execute(watcher, "WATCH CATALOG\r\n").starts_with("%"));
        assert(watcher.catalog_watch && watcher.catalog_watch->Next());
        {
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_TABLESET_REOPEN_FAIL_ONCE", "1");
            const auto reply = fixture.Run("DROP INDEX by_n ON t");
            assert(reply.find("index_ddl_committed") != std::string::npos);
            assert(reply.find("RECOVER TABLE") != std::string::npos);
        }
        const auto fence = fixture.catalog->Fence("t");
        assert(fence && fence->info && fence->info->indexes.empty());
        assert(ReadStoreManifest(path)->indexes.empty());
        const auto event = watcher.catalog_watch->Next();
        assert(event && event->bytes->find("$5\r\nalter\r\n") != std::string::npos);
        assert(event->bytes->find("$7\r\nindexes\r\n") == std::string::npos);
        assert(fixture.Run("RECOVER TABLE t") == "+OK\r\n");
        assert(fixture.catalog->Require("t")->Info().indexes.empty());
    }
}

void OnlineIndexBuildCapturesWrites() {
    for (const bool prefix : {false, true}) {
        test::ScopedTempDir directory("chunkdb-index-online");
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(prefix ? kPrefixTable : kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
        const std::string field = prefix ? "label" : "n";
        const std::string create = "CREATE INDEX idx ON t (" + field + (prefix ? " PREFIX 2)" : ")");
        const auto value = [&](unsigned n) { return prefix ? "'ab" + std::to_string(n) + "'" : std::to_string(n); };
        const auto set = [&](int x, unsigned n) {
            return "SET BLOCK " + std::to_string(x) + " 0 IN t " + field + " = " + value(n);
        };
        const std::string lookup = "GET BLOCKS FROM t COLUMNS " + field + " WHERE ";
        for (int x = 0; x < 32; x += 4) assert(fixture.Run(set(x, 0U)).starts_with(":"));
        const auto root = directory.path() / "tables" / "t";
        {
            const auto lease = fixture.catalog->Require("t")->Acquire();
            assert(lease);
            lease->store().CheckpointForTests(0, 0);
        }
        std::latch scanned(1);
        std::latch finish(1);
        bool first = true;
        const IndexBuildTestHook pause = [&](IndexBuildTestPoint point, std::stop_token) {
            if (point != IndexBuildTestPoint::kAfterChunk || !std::exchange(first, false)) return;
            scanned.count_down();
            finish.wait();
        };
        SetIndexBuildHookForTests(&pause);
        SessionState builder;
        assert(fixture.engine.Execute(builder, "HELLO 3\r\n").starts_with("%"));
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        std::string reply;
        std::thread worker([&] {
            const ScopedStatementControl statement(&control);
            reply = fixture.engine.Execute(builder, create + "\r\n");
        });
        scanned.wait();
        const auto describe = fixture.Run("DESCRIBE t");
        assert(describe.find("$8\r\nbuilding\r\n") != std::string::npos);
        assert(describe.find("$11\r\nchunks_done\r\n:1\r\n") != std::string::npos);
        const auto progress = control.progress();
        assert(progress && progress->chunks_done == 1U && progress->chunks_total == 8U);
        assert(ReadStoreManifest(root)->indexes.empty());
        assert(fixture.Run("CREATE INDEX IF NOT EXISTS idx ON t (" + field + (prefix ? " PREFIX 2)" : ")")) == "+OK\r\n");
        assert(fixture.Run("CREATE INDEX another ON t (n)").find("reason=index_build_in_progress") != std::string::npos);
        assert(fixture.Run(lookup + field + " = " + value(0U)).find("reason=no_index") != std::string::npos);
        std::mt19937 random(147U);
        for (std::size_t i = 0; i < 24U; ++i) {
            const auto x = 4 * (static_cast<int>(random() % 14U) - 2);
            assert(fixture.Run(set(x, static_cast<unsigned>(random() % 4U))).starts_with(":"));
        }
        assert(fixture.Run("DELETE BLOCK 0 0 FROM t").starts_with(":"));
        {
            const auto lease = fixture.catalog->Require("t")->Acquire();
            assert(lease);
            // Capture both a listed checkpoint run and resident replacements.
            lease->store().CheckpointForTests(0, 0);
        }
        assert(fixture.Run("BEGIN") == "+OK\r\n");
        assert(fixture.Run("DELETE BLOCK 4 0 FROM t") == "_\r\n");
        assert(fixture.Run(set(-12, 1U)) == "_\r\n");
        assert(fixture.Run(set(52, 3U)) == "_\r\n");
        assert(fixture.Run("COMMIT").starts_with(":"));
        finish.count_down();
        worker.join();
        (void)control.Complete();
        SetIndexBuildHookForTests(nullptr);
        assert(reply == "+OK\r\n");
        assert(fixture.Run("DESCRIBE t").find("$5\r\nready\r\n") != std::string::npos);
        const auto check = [&] {
            for (unsigned n = 0U; n < 4U; ++n) {
                const std::string conditions = field + " = " + value(n);
                const auto indexed = fixture.Run(lookup + conditions);
                const auto scanned_reply = fixture.Run(lookup + "NOT (NOT (" + conditions + ")) ALLOW SCAN");
                assert(indexed.starts_with("%3\r\n") && indexed == scanned_reply);
            }
        };
        check();
        {
            const auto lease = fixture.catalog->Require("t")->Acquire();
            assert(lease);
            lease->store().CheckpointForTests(0, 0);
            const auto slot = TableIndexDirectory(root, lease->store().store_id(), 1U);
            const auto layers = ParseIndexManifest(LoadFile(SecondaryIndex::ManifestPath(slot)));
            assert(layers.state == IndexState::kReady && layers.runs.size() == 1U);
        }
        check();
    }
}

void DropCancelsOnlineIndexBuild() {
    test::ScopedTempDir directory("chunkdb-index-online-cancel");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    std::latch scanned(1);
    std::mutex mutex;
    std::condition_variable_any stopped;
    const IndexBuildTestHook pause = [&](IndexBuildTestPoint point, std::stop_token stop) {
        if (point != IndexBuildTestPoint::kAfterScan) return;
        scanned.count_down();
        std::unique_lock lock(mutex);
        (void)stopped.wait(lock, stop, [] { return false; });
    };
    SetIndexBuildHookForTests(&pause);
    SessionState builder;
    assert(fixture.engine.Execute(builder, "HELLO 3\r\n").starts_with("%"));
    std::string reply;
    std::thread worker([&] { reply = fixture.engine.Execute(builder, "CREATE INDEX idx ON t (n)\r\n"); });
    scanned.wait();
    assert(fixture.Run("SET BLOCK 4 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("DROP INDEX idx ON t") == "+OK\r\n");
    worker.join();
    SetIndexBuildHookForTests(nullptr);
    assert(reply.find("reason=index_build_cancelled") != std::string::npos);
    assert(fixture.Run("DESCRIBE t").find("$7\r\nindexes\r\n") == std::string::npos);
    const auto root = directory.path() / "tables" / "t";
    assert(ReadStoreManifest(root)->indexes.empty());
    assert(Files(root / "indexes").empty());
    assert(fixture.Run("CREATE INDEX idx ON t (n)") == "+OK\r\n");
    assert(fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE n = 7").starts_with("%3\r\n$4\r\nrows\r\n*2\r\n"));
}

void DropCancelsColdIndexLoad() {
    test::ScopedTempDir directory("chunkdb-index-cold-cancel");
    {
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    }
    TableFixture fixture(directory.path());
    const auto table = fixture.catalog->Require("t");
    // The blocked cache owner models a cold loader but holds no table lease,
    // so cancellation can detach capture without waiting for request drain.
    auto* store = &table->Acquire()->store();
    std::latch locked(1), release(1);
    std::thread blocker([&] {
        TableIndexTestAccess::WithLargeCacheLock(*store, {0, 0}, [&] {
            locked.count_down();
            release.wait();
        });
    });
    locked.wait();
    std::promise<void> waiting;
    auto registered = waiting.get_future();
    const CacheLockTestHook hook = [&](CacheLockTestPoint point) {
        if (point == CacheLockTestPoint::kBeforeWait) waiting.set_value();
    };
    TableIndexTestAccess::SetCacheLockHook(*store, &hook);
    SessionState builder;
    assert(fixture.engine.Execute(builder, "HELLO 3\r\n").starts_with("%"));
    auto create = std::async(std::launch::async,
        [&] { return fixture.engine.Execute(builder, "CREATE INDEX idx ON t (n)\r\n"); });
    const bool contended = registered.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
    auto drop = std::async(std::launch::async, [&] { return fixture.Run("DROP INDEX idx ON t"); });
    const bool cancelled_while_locked = drop.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
    release.count_down();
    blocker.join();
    assert(drop.get() == "+OK\r\n");
    assert(create.get().find("reason=index_build_cancelled") != std::string::npos);
    TableIndexTestAccess::SetCacheLockHook(*store, nullptr);
    assert(contended && cancelled_while_locked);
    assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS n") == "*1\r\n:7\r\n");
}

void OnlineIndexBuildCaptureLimits() {
    for (bool run_limit : {false, true}) {
        test::ScopedTempDir directory("chunkdb-index-capture-limit");
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
        std::latch scanned(1), resume(1);
        const IndexBuildTestHook hook = [&](IndexBuildTestPoint point, std::stop_token) {
            if (point != IndexBuildTestPoint::kAfterScan) return;
            scanned.count_down();
            resume.wait();
        };
        SetIndexBuildHookForTests(&hook);
        SessionState builder;
        assert(fixture.engine.Execute(builder, "HELLO 3\r\n").starts_with("%"));
        auto create = std::async(std::launch::async,
            [&] { return fixture.engine.Execute(builder, "CREATE INDEX idx ON t (n)\r\n"); });
        scanned.wait();
        {
            const auto lease = fixture.catalog->Require("t")->Acquire();
            assert(lease);
            auto& store = lease->store();
            if (run_limit) {
                const auto root = directory.path() / "tables" / "t";
                const auto path = SecondaryIndex::ManifestPath(TableIndexDirectory(root, store.store_id(), 1U));
                for (std::size_t n = 1U; n <= kMaxIndexRuns; ++n) {
                    assert(fixture.Run("SET BLOCK 0 0 IN t n = " + std::to_string(20U + n)).starts_with(":"));
                    store.CheckpointForTests(0, 0);
                    // A full capture merges and keeps a place for the base.
                    assert(ParseIndexManifest(LoadFile(path)).runs.size() == (n < kMaxIndexRuns ? n : 1U));
                }
            } else {
                TableIndexTestAccess::SetCaptureBudget(store, SecondaryIndex::StageBytes(1U, 2U) + 1U);
                assert(fixture.Run("SET BLOCK 0 0 IN t n = 8").starts_with(":"));
                assert(fixture.Run("SET BLOCK 4 0 IN t n = 9").starts_with(":"));
            }
        }
        resume.count_down();
        const auto created = create.get();
        SetIndexBuildHookForTests(nullptr);
        if (run_limit) {
            assert(created == "+OK\r\n");
        } else {
            assert(created.find("reason=index_build_cancelled") != std::string::npos);
            assert(fixture.catalog->Require("t")->Info().indexes.empty());
            assert(fixture.Run("CREATE INDEX idx ON t (n)") == "+OK\r\n");
        }
        // The merged capture still hides the state that the scan read.
        assert(fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE n = 7").starts_with("%3\r\n$4\r\nrows\r\n*0\r\n"));
        const auto key = run_limit ? std::to_string(20U + kMaxIndexRuns) : "9";
        assert(fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE n = " + key).starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
    }
}

// The files of a private build are no part of the table. A merge that fails ends
// the build, and the checkpoint that wanted it goes on.
void OnlineIndexBuildSurvivesNoFailedMerge() {
    if (!kFailpointsCompiled) return;
    test::ScopedTempDir directory("chunkdb-index-capture-merge");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("CREATE INDEX ready ON t (n)") == "+OK\r\n");
    std::latch scanned(1), resume(1);
    const IndexBuildTestHook hook = [&](IndexBuildTestPoint point, std::stop_token) {
        if (point != IndexBuildTestPoint::kAfterScan) return;
        scanned.count_down();
        resume.wait();
    };
    SetIndexBuildHookForTests(&hook);
    SessionState builder;
    assert(fixture.engine.Execute(builder, "HELLO 3\r\n").starts_with("%"));
    auto create = std::async(std::launch::async,
        [&] { return fixture.engine.Execute(builder, "CREATE INDEX idx ON t (n)\r\n"); });
    scanned.wait();
    {
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        const auto change = [&](std::size_t n) {
            assert(fixture.Run("SET BLOCK 0 0 IN t n = " + std::to_string(20U + n)).starts_with(":"));
        };
        // The ready index merges on its way, so only the last checkpoint can fail.
        for (std::size_t n = 1U; n < kMaxIndexRuns; ++n) {
            change(n);
            store.CheckpointForTests(0, 0);
        }
        TableIndexTestAccess::FlushReady(store);
        change(kMaxIndexRuns);
        TableIndexTestAccess::FlushReady(store);
        const txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_MERGE_FAIL_ONCE", "1");
        store.CheckpointForTests(0, 0);
    }
    resume.count_down();
    assert(create.get().find("reason=index_build_cancelled") != std::string::npos);
    SetIndexBuildHookForTests(nullptr);
    assert(!fixture.catalog->Fence("t") && fixture.catalog->Require("t")->Info().indexes.size() == 1U);
    const auto rows = "GET BLOCKS FROM t COLUMNS n WHERE n = " + std::to_string(20U + kMaxIndexRuns);
    assert(fixture.Run(rows).starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
    assert(fixture.Run("CREATE INDEX idx ON t (n)") == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
}

void OnlineIndexBuildDrainsInFlightCheckpoint() {
    test::ScopedTempDir directory("chunkdb-index-eviction-cut");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    auto* store = &fixture.catalog->Require("t")->Acquire()->store();
    std::latch scanned(1), publish(1), contended(1);
    const IndexBuildTestHook hook = [&](IndexBuildTestPoint point, std::stop_token) {
        if (point == IndexBuildTestPoint::kAfterScan) {
            scanned.count_down();
            publish.wait();
        }
        if (point == IndexBuildTestPoint::kEvictionDrainContended) contended.count_down();
    };
    SetIndexBuildHookForTests(&hook);
    auto create = std::async(std::launch::async, [&] {
        bool decided = false;
        const ScopedDecisionHook decide([] {
            assert(false && "CREATE INDEX reached its publication decision while the checkpoint could still cancel it");
        }, decided);
        try {
            fixture.catalog->CreateIndex("t", "idx", "n", false);
            return std::string{};
        } catch (const TableArgumentError& error) {
            return std::string(error.reason());
        }
    });
    scanned.wait();
    assert(fixture.Run("SET BLOCK 4 0 IN t n = 7").starts_with(":"));
    TableIndexTestAccess::WithEvictionRegistry(*store, [&] {
        publish.count_down();
        // The builder tried the exclusive lock while this simulated
        // eviction pass held it shared. Its checkpoint ends the build.
        contended.wait();
        const txn_test::ScopedEnv fault("CHUNKDB_FAILPOINT_INDEX_MANIFEST_AFTER_REPLACE_FAIL_ONCE", "1");
        store->CheckpointForTests(1, 0);
    });
    assert(create.get() == "index_build_cancelled");
    SetIndexBuildHookForTests(nullptr);
    assert(!fixture.catalog->Fence("t"));
    assert(fixture.Run("CREATE INDEX idx ON t (n)") == "+OK\r\n");
    assert(fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE n = 7").starts_with("%3\r\n$4\r\nrows\r\n*2\r\n"));
}

void CatalogHealthDuringIndexBuild() {
    test::ScopedTempDir directory("chunkdb-index-catalog-health");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    std::latch reading(1);
    std::jthread reader([&](std::stop_token stop) {
        const auto check = [&] {
            const auto tables = fixture.catalog->CatalogTables({}, true);
            assert(std::none_of(tables.begin(), tables.end(), [](const auto& table) { return table.fenced; }));
        };
        check();
        reading.count_down();
        while (!stop.stop_requested()) check();
    });
    reading.wait();
    for (int i = 0; i < 4; ++i) {
        assert(fixture.Run("CREATE INDEX idx ON t (n)") == "+OK\r\n");
        assert(fixture.Run("DROP INDEX idx ON t") == "+OK\r\n");
    }
}

void OnlineIndexBuildFencesFailedMaintenanceRestart() {
    test::ScopedTempDir directory("chunkdb-index-maintenance-restart");
    auto config = TableFixture::Config(directory.path(), 1024U);
    config.background_maintenance = true;
    TableFixture fixture(config);
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    const IndexBuildTestHook fail = [](IndexBuildTestPoint point, std::stop_token) {
        if (point == IndexBuildTestPoint::kBeforeMaintenanceRestart) throw std::bad_alloc();
    };
    SetIndexBuildHookForTests(&fail);
    const auto reply = fixture.Run("CREATE INDEX idx ON t (n)");
    SetIndexBuildHookForTests(nullptr);
    assert(reply.starts_with("-ERR INTERNAL reason=index_ddl_committed "));
    const auto fence = fixture.catalog->Fence("t");
    assert(fence && fence->info && fence->info->indexes.size() == 1U);
    assert(fixture.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE n = 7").starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
}

void IndexBuildPreservesForeignWorkspace() {
    test::ScopedTempDir directory("chunkdb-index-foreign-workspace");
    const auto root = directory.path() / "tables" / "t";
    std::filesystem::path workspace;
    std::filesystem::path retired;
    {
        TableFixture fixture(directory.path());
        assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
        assert(fixture.Run("CREATE TABLE other (n u16) CHUNK 4 x 4") == "+OK\r\n");
        const auto epoch = fixture.catalog->Require("t")->Info().store_id;
        const auto base = ".chunkdb-index-" + StoreIdHex(epoch);
        workspace = root / "indexes" / (base + "-1-building");
        retired = root / "indexes" / (base + "-1-building-retired");
        assert(fixture.Run("CREATE INDEX idx ON t (n)") == "+OK\r\n");
        const auto owner = LoadFile(TableIndexDirectory(root, epoch, 1U) / kIndexOwnerFile);
        assert(fixture.Run("DROP INDEX idx ON t") == "+OK\r\n");
        // Leave an owned retirement that cannot remove a nonempty child.
        // Startup still serves both tables and refuses to reuse this slot.
        std::filesystem::create_directories(retired / "contents");
        AtomicWrite(retired / kIndexOwnerFile, owner, true, true);
        std::ofstream(retired / "contents" / "keep") << "unremoved";
        std::ofstream(workspace) << "foreign";
    }
    TableFixture fixture(directory.path());
    assert(fixture.Run("SET BLOCK 0 0 IN other n = 3").starts_with(":"));
    assert(fixture.Run("CREATE INDEX idx ON t (n)") == "+OK\r\n");
    assert(ReadStoreManifest(root)->indexes.front().id == 2U);
    assert(LoadFile(workspace) == Bytes({'f', 'o', 'r', 'e', 'i', 'g', 'n'}));
    assert(std::filesystem::is_regular_file(retired / "contents" / "keep"));
}

void OnlineIndexBuildKeepsTransactionSnapshot() {
    test::ScopedTempDir directory("chunkdb-index-online-transaction");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("BEGIN") == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 4 0 IN t n = 7") == "_\r\n");
    SessionState writer;
    assert(fixture.engine.Execute(writer, "HELLO 3\r\n").starts_with("%"));
    assert(fixture.engine.Execute(writer, "SET BLOCK 0 0 IN t n = 9\r\n").starts_with(":"));
    assert(fixture.engine.Execute(writer, "SET BLOCK 8 0 IN t n = 7\r\n").starts_with(":"));
    const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";
    assert(fixture.Run(lookup).starts_with("-ERR INVALID_ARGUMENT reason=no_index "));
    assert(fixture.engine.Execute(writer, "CREATE INDEX idx ON t (n)\r\n") == "+OK\r\n");

    const std::string terminal = "$4\r\nmore\r\n#f\r\n$5\r\nafter\r\n_\r\n";
    const auto snapshot = "%3\r\n$4\r\nrows\r\n*2\r\n*3\r\n:0\r\n:0\r\n:7\r\n*3\r\n:4\r\n:0\r\n:7\r\n" + terminal;
    assert(fixture.Run(lookup) == snapshot);
    assert(fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE NOT (NOT (n = 7)) ALLOW SCAN") == snapshot);
    assert(fixture.engine.Execute(writer, lookup + "\r\n") == "%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:8\r\n:0\r\n:7\r\n" + terminal);
    assert(fixture.Run("ROLLBACK") == "+OK\r\n");
}

void RecoverUncertainOnlineIndexDefinition() {
    test::ScopedTempDir directory("chunkdb-index-online-uncertain");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    {
        const txn_test::ScopedEnv sync("CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_SYNC_FAIL_ONCE", "1");
        const txn_test::ScopedEnv confirm("CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_COMPLETION_SYNC_FAIL_ONCE", "1");
        const auto reply = fixture.Run("CREATE INDEX idx ON t (n)");
        assert(reply.starts_with("-ERR OUTCOME_UNKNOWN ") && reply.find("stage=index_manifest") != std::string::npos);
    }
    const auto fence = fixture.catalog->Fence("t");
    assert(fence && fence->catalog_uncertain);
    assert(ReadCatalogRevision(directory.path())->in_progress);
    assert(fixture.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(!ReadCatalogRevision(directory.path())->in_progress);
    const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";
    assert(fixture.Run(lookup).starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
}

// The reason of a refused definition change.
std::string Refusal(const std::function<void()>& action) {
    try {
        action();
    } catch (const TableArgumentError& error) {
        return error.reason();
    }
    return {};
}

using BuildState = TableIndexBuild::State;
constexpr const char* kLookupSeven = "GET BLOCKS FROM t COLUMNS n WHERE n = 7";

void APreparedIndexWaitsForItsPublication() {
    test::ScopedTempDir directory("chunkdb-index-prepared");
    TableFixture fixture(directory.path());
    auto& catalog = *fixture.catalog;
    assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    const auto table = catalog.Require("t");
    const auto root = directory.path() / "tables" / "t";
    int refreshed = 0;
    const auto refresh = [&](bool uncertain) {
        assert(!uncertain);
        ++refreshed;
    };
    const auto index = catalog.PrepareIndex("t", "idx", "n", false, refresh);
    assert(index && index.build->state() == BuildState::kReady && refreshed == 0);
    assert(TableCatalog::CurrentIndexBuild(table).build == index.build);
    const auto building = table->Info(/*include_build=*/true);
    assert(building.indexes.empty() && building.building_index == index.build->definition);
    assert(ReadStoreManifest(root)->indexes.empty());
    assert(fixture.Run(kLookupSeven).find("reason=no_index") != std::string::npos);
    assert(!catalog.PrepareIndex("t", "idx", "n", true, refresh) && refreshed == 1);
    assert(Refusal([&] { (void)catalog.PrepareIndex("t", "other", "n", false); }) == "index_build_in_progress");
    assert(Refusal([&] { (void)catalog.PrepareIndex(table, index.build->definition); }) == "index_build_in_progress");

    // The table serves and captures until the publication.
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 8").starts_with(":"));
    table->Acquire()->store().CheckpointForTests(0, 0);
    assert(fixture.Run("SET BLOCK 4 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("SET BLOCK 8 0 IN t n = 7").starts_with(":"));
    catalog.PublishIndex(index, refresh);
    assert(refreshed == 2 && !TableCatalog::CurrentIndexBuild(table));
    assert(table->Info().indexes == std::vector{index.build->definition});
    const auto rows = fixture.Run(kLookupSeven);
    assert(rows.starts_with("%3\r\n$4\r\nrows\r\n*2\r\n"));
    assert(rows == fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE NOT (NOT (n = 7)) ALLOW SCAN"));

    // The build is over, so nothing takes the index away.
    assert(Refusal([&] { catalog.PublishIndex(index); }) == "index_build_cancelled");
    catalog.DiscardIndex(index);
    assert(fixture.Run(kLookupSeven) == rows);
    assert(Refusal([&] { (void)catalog.PrepareIndex(table, index.build->definition); }) == "index_exists");
}

// Two tables take what they capture from one budget, and give it back at the end.
void BuildsShareOneCaptureBudget() {
    test::ScopedTempDir directory("chunkdb-index-budget");
    TableFixture fixture(directory.path());
    auto& catalog = *fixture.catalog;
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("CREATE TABLE other (n u16) CHUNK 4 x 4") == "+OK\r\n");
    const auto bytes = SecondaryIndex::StageBytes(1U, 2U);
    const auto budget = std::make_shared<ServerByteBudget>(2U * bytes);
    const auto prepare = [&](const std::string& name) {
        const auto table = catalog.Require(name);
        return catalog.PrepareIndex(table, {.name = "idx", .id = 1U, .column_id = table->Info().schema.columns.front().id}, {}, budget);
    };
    const auto first = prepare("t");
    const auto second = prepare("other");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("SET BLOCK 0 0 IN other n = 7").starts_with(":"));
    assert(budget->used() == 2U * bytes);
    assert(first.build->state() == BuildState::kReady && second.build->state() == BuildState::kReady);
    // The write succeeds, and only the build of its table ends.
    assert(fixture.Run("SET BLOCK 4 0 IN other n = 7").starts_with(":"));
    assert(first.build->state() == BuildState::kReady && second.build->state() == BuildState::kFailed);
    assert(second.build->Outgrown() && !first.build->Outgrown());
    catalog.DiscardIndex(second);
    assert(budget->used() == bytes);
    const auto again = prepare("other");
    catalog.PublishIndex(first);
    catalog.PublishIndex(again);
    assert(fixture.Run(kLookupSeven).starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
    assert(fixture.Run("GET BLOCKS FROM other COLUMNS n WHERE n = 7").starts_with("%3\r\n$4\r\nrows\r\n*2\r\n"));
}

void ADiscardedIndexLeavesNothing() {
    test::ScopedTempDir directory("chunkdb-index-discarded");
    TableFixture fixture(directory.path());
    auto& catalog = *fixture.catalog;
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    const auto table = catalog.Require("t");
    const auto root = directory.path() / "tables" / "t";
    const auto check = [&](const PreparedIndex& index) {
        assert(index.build->state() == BuildState::kFailed && !TableCatalog::CurrentIndexBuild(table));
        assert(Refusal([&] { catalog.PublishIndex(index); }) == "index_build_cancelled");
        assert(Files(root / "indexes").empty() && ReadStoreManifest(root)->indexes.empty());
        assert(fixture.Run("SET BLOCK 4 0 IN t n = 7").starts_with(":"));
    };
    const auto ready = catalog.PrepareIndex("t", "idx", "n", false);
    const auto definition = ready.build->definition;
    catalog.DiscardIndex(ready);
    check(ready);

    // Another thread ends a scan that still runs.
    std::latch scanning(1);
    std::mutex mutex;
    std::condition_variable_any stopped;
    const IndexBuildTestHook pause = [&](IndexBuildTestPoint point, std::stop_token stop) {
        if (point != IndexBuildTestPoint::kAfterScan) return;
        scanning.count_down();
        std::unique_lock lock(mutex);
        (void)stopped.wait(lock, stop, [] { return false; });
    };
    SetIndexBuildHookForTests(&pause);
    auto prepared = std::async(std::launch::async, [&] { return catalog.PrepareIndex(table, definition); });
    scanning.wait();
    const auto running = TableCatalog::CurrentIndexBuild(table);
    assert(running.build->state() == BuildState::kScanning);
    catalog.DiscardIndex(running);
    const auto ended = prepared.get();
    SetIndexBuildHookForTests(nullptr);
    assert(ended.build == running.build);
    check(ended);

    // A reopened table has lost the capture.
    const auto stale = catalog.PrepareIndex(table, definition);
    assert(stale.build->state() == BuildState::kReady);
    assert(fixture.Run("ALTER TABLE t SET checkpoint_updates = 7") == "+OK\r\n");
    assert(stale.build->state() == BuildState::kFailed);
    assert(Refusal([&] { catalog.PublishIndex(stale); }) == "index_build_cancelled");
    check(stale);
    assert(fixture.Run("CREATE INDEX idx ON t (n)") == "+OK\r\n");
    assert(fixture.Run(kLookupSeven).starts_with("%3\r\n$4\r\nrows\r\n*2\r\n"));
}

// The applying thread of a replication group may write to a table that a copy
// pauses, because the copy stops that thread itself. A capture does not.
void APauseForACaptureHoldsBackTheLog() {
    test::ScopedTempDir directory("chunkdb-index-pause");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    const auto table = fixture.catalog->Require("t");
    for (const bool application : {false, true}) {
        std::future<bool> applied;
        {
            const auto pause = CatalogTxnTestAccess::Pause(*table, application);
            applied = std::async(std::launch::async, [&] { return table->AcquireForApply().has_value(); });
            const auto wait = application ? std::chrono::milliseconds(50) : std::chrono::milliseconds(60'000);
            assert((applied.wait_for(wait) == std::future_status::ready) != application);
        }
        assert(applied.get());
    }
}

using replication_test::Cluster;
using replication_test::Session;
const std::vector<std::string> kIndexedSeed{"ENABLE FEATURE 'secondary_indexes'"};

// Runs a change of indexes on A, which leads, through the log.
void ChangeIndexes(const Cluster& group, const std::function<void(TableCatalog&)>& change) {
    group.Pump(0U, 1U, [&] {
        auto& writes = group.Writes(0U);
        writes.ChangeDefinition(writes.ServingTerm(), [&] { change(*group.catalogs[0]); });
    });
}

void CreateMemberIndex(TableCatalog& catalog) { catalog.CreateIndex("t", "idx", "n", false); }
void DropMemberIndex(TableCatalog& catalog) { catalog.DropIndex("t", "idx", false); }

// The lookup of a member, which must agree with a scan.
std::string LookupSeven(const std::shared_ptr<TableCatalog>& catalog) {
    Session member(catalog);
    const auto rows = member.Run(kLookupSeven);
    if (!rows.starts_with('%')) replication_test::Expect(rows, "the rows of an index");
    replication_test::Expect(rows, member.Run("GET BLOCKS FROM t COLUMNS n WHERE NOT (NOT (n = 7)) ALLOW SCAN"));
    return rows;
}

// B prepares the index as the leader does, and C has nothing. Both make the cut
// at the same entry, and only C scans for it.
void MembersPublishAnIndexFromTheLog() {
    Cluster group(3U, 0U, kIndexedSeed);
    std::atomic<int> scans{0};
    const IndexBuildTestHook count = [&](IndexBuildTestPoint point, std::stop_token) {
        if (point == IndexBuildTestPoint::kAfterScan) ++scans;
    };
    SetIndexBuildHookForTests(&count);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto write = [&](const std::string& line) {
        (void)replication_test::Revision(group.Write(0U, 1U, s, line));
        group.CatchUp(0U, 1U);
    };
    write("SET BLOCK 0 0 IN t n = 7");
    write("SET BLOCK 4 0 IN t n = 7");
    const auto index = group.catalogs[0]->PrepareIndex("t", "idx", "n", false);
    const auto definition = index.build->definition;
    const auto offered = group.catalogs[1]->PrepareIndex(group.catalogs[1]->Require("t"), definition);
    assert(scans == 2 && offered.build->state() == BuildState::kReady);
    write("SET BLOCK 4 0 IN t n = 8");
    write("SET BLOCK 8 0 IN t n = 7");
    write("SET BLOCK 12 0 IN t n = 7");
    const auto before = group.Position(0U, "t");
    ChangeIndexes(group, [&](TableCatalog& catalog) { catalog.PublishIndex(index); });
    group.CatchUp(0U, 1U);
    assert(scans == 2);
    group.CatchUp(0U, 2U);
    assert(scans == 3);
    const auto entry = DecodeChangeEntry(group[1].ReadyEntry(group[1].Status().committed.index).payload);
    const auto& change = entry.tables.at(0U);
    assert(change.action == ChangeTable::Action::kAlter && change.aspects == kChangeIndexes);
    assert(change.schema_before == change.schema_after && change.revision > before);
    const auto expect = [&](const std::vector<TableIndexDefinition>& definitions) {
        for (std::size_t i = 0U; i < 3U; ++i) {
            assert(group.catalogs[i]->Require("t")->Info().indexes == definitions);
            assert(ReadStoreManifest(group.Path(i) / "tables" / "t")->indexes == definitions);
            assert(group.Position(i, "t") == group.Position(0U, "t"));
        }
    };
    expect({definition});
    assert(group.Position(0U, "t") == change.revision);
    // The log has published it, so its owner cannot take it back.
    group.catalogs[1]->DiscardIndex(offered);
    write("SET BLOCK 0 0 IN t n = 9");
    write("SET BLOCK 16 0 IN t n = 7");
    group.CatchUp(0U, 2U);
    const auto rows = LookupSeven(group.catalogs[0]);
    assert(rows.starts_with("%3\r\n$4\r\nrows\r\n*3\r\n"));
    for (std::size_t i = 1U; i < 3U; ++i) assert(LookupSeven(group.catalogs[i]) == rows);

    // The definitions look the same after a drop and a second creation. The
    // redo of a restart still ends at the right one.
    ChangeIndexes(group, DropMemberIndex);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    expect({});
    assert(DecodeChangeEntry(group[1].ReadyEntry(group[1].Status().committed.index).payload).tables.at(0U).aspects ==
        kChangeIndexes);
    for (std::size_t i = 0U; i < 3U; ++i) assert(Files(group.Path(i) / "tables" / "t" / "indexes").empty());
    ChangeIndexes(group, CreateMemberIndex);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    group.Crash(1U);
    expect({definition});
    assert(LookupSeven(group.catalogs[1]) == rows);
    ChangeIndexes(group, DropMemberIndex);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    group.Crash(1U);
    expect({});
    SetIndexBuildHookForTests(nullptr);
    group.ExpectClean(1U);
    group.ExpectClean(2U);
}

// A member cannot refuse what the group decided. It scans again if it prepared
// something else or lost its capture, and builds at a reopen if a foreign
// directory has the place of the index.
void AMemberReplacesAnUnusablePreparation() {
    Cluster group(3U, 0U, kIndexedSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    group.CatchUp(0U, 1U);
    const auto root = group.Path(1U) / "tables" / "t";
    const auto column = group.catalogs[1]->Require("t")->Info().schema.columns.front().id;
    int x = 0;
    const auto write = [&] {
        x += 4;
        (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK " + std::to_string(x) + " 0 IN t n = 7"));
        group.CatchUp(0U, 1U);
    };
    for (const std::string_view before : {"another", "failed", "foreign"}) {
        write();
        std::optional<PreparedIndex> prepared;
        if (before == "foreign") {
            std::filesystem::create_directories(root / "indexes" / "1");
            std::ofstream(root / "indexes" / "1" / "keep") << "foreign";
        } else {
            const auto table = group.catalogs[1]->Require("t");
            prepared = group.catalogs[1]->PrepareIndex(table,
                {.name = before == "another" ? "other" : "idx", .id = 1U, .column_id = column});
            assert(prepared->build->state() == BuildState::kReady);
            if (before == "failed") {
                TableIndexTestAccess::SetCaptureBudget(table->Acquire()->store(), SecondaryIndex::StageBytes(1U, 2U) + 1U);
                write();
                write();
                assert(prepared->build->state() == BuildState::kFailed);
            }
        }
        ChangeIndexes(group, CreateMemberIndex);
        std::atomic<int> scans{0};
        const IndexBuildTestHook count = [&](IndexBuildTestPoint point, std::stop_token) {
            if (point == IndexBuildTestPoint::kAfterScan) ++scans;
        };
        SetIndexBuildHookForTests(&count);
        group.CatchUp(0U, 1U);
        SetIndexBuildHookForTests(nullptr);
        assert(scans == (before == "foreign" ? 0 : 1));
        if (prepared) {
            assert(prepared->build->state() == BuildState::kFailed);
            group.catalogs[1]->DiscardIndex(*prepared);
        }
        write();
        assert(group.catalogs[1]->Require("t")->Info().indexes == group.catalogs[0]->Require("t")->Info().indexes);
        assert(LookupSeven(group.catalogs[1]) == LookupSeven(group.catalogs[0]));
        ChangeIndexes(group, DropMemberIndex);
        group.CatchUp(0U, 1U);
        assert(group.catalogs[1]->Require("t")->Info().indexes.empty());
    }
    assert(std::filesystem::is_regular_file(root / "indexes" / "1" / "keep"));
}

// Holds the first scan for an index until it is stopped or released.
class HeldScan {
  public:
    HeldScan() { SetIndexBuildHookForTests(&hook_); }
    ~HeldScan() { SetIndexBuildHookForTests(nullptr); }
    HeldScan(const HeldScan&) = delete;
    HeldScan& operator=(const HeldScan&) = delete;
    void Await() { reached_.wait(); }
    void Release() {
        {
            const std::lock_guard lock(mutex_);
            released_ = true;
        }
        changed_.notify_all();
    }
    [[nodiscard]] int scans() const { return scans_.load(); }

  private:
    void Run(IndexBuildTestPoint point, std::stop_token stop) {
        if (point != IndexBuildTestPoint::kAfterScan || scans_.fetch_add(1) != 0) return;
        reached_.count_down();
        std::unique_lock lock(mutex_);
        (void)changed_.wait(lock, std::move(stop), [this] { return released_; });
    }

    std::atomic<int> scans_{0};
    std::latch reached_{1};
    std::mutex mutex_;
    std::condition_variable_any changed_;
    bool released_ = false;
    const IndexBuildTestHook hook_ = [this](IndexBuildTestPoint point, std::stop_token stop) { Run(point, std::move(stop)); };
};

// Runs `change` while a member scans for an index. The scan only ends once it
// is stopped, and until then its pin keeps the table open.
void ExpectStoppedScan(const Cluster& group, std::size_t member, const std::function<void()>& change) {
    HeldScan held;
    auto& catalog = *group.catalogs[member];
    const auto table = catalog.Require("t");
    const TableIndexDefinition definition{.name = "idx", .id = 1U, .column_id = table->Info().schema.columns.front().id};
    auto prepared = std::async(std::launch::async, [&] { return catalog.PrepareIndex(table, definition); });
    held.Await();
    change();
    const auto index = prepared.get();
    assert(index.build->state() == BuildState::kFailed);
    catalog.DiscardIndex(index);
    assert(!TableCatalog::CurrentIndexBuild(table));
}

void AChangeStopsAPreparationOfItsTable() {
    Cluster group(3U, 0U, kIndexedSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 7"));
    (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 7"));
    group.CatchUp(0U, 1U);
    for (const std::string statement : {"ALTER TABLE t ADD COLUMN m u16 DEFAULT 4",
             "COMPACT TOMBSTONES t BEFORE 18446744073709551615", "SWAP TABLES t, other", "ALTER TABLE t RENAME TO moved",
             "DROP TABLE t"}) {
        if (statement.starts_with("DROP")) {
            replication_test::Expect(group.Write(0U, 1U, s, "ALTER TABLE moved RENAME TO t"), "+OK\r\n");
            group.CatchUp(0U, 1U);
        }
        assert(!group.Write(0U, 1U, s, statement).starts_with('-'));
        ExpectStoppedScan(group, 1U, [&] { group.CatchUp(0U, 1U); });
    }
    assert(!group.catalogs[1]->Find("t"));
}

// An index moves with its table. A restart finds it under the new name.
void AnIndexKeepsItsTableUnderANewName() {
    Cluster group(3U, 0U, kIndexedSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto run = [&](const std::string& line) {
        const auto reply = group.Write(0U, 1U, s, line);
        if (reply.starts_with('-')) replication_test::Expect(reply, "a success");
    };
    run("SET BLOCK 0 0 IN t n = 7");
    ChangeIndexes(group, CreateMemberIndex);
    group.CatchUp(0U, 1U);
    const auto definitions = group.catalogs[0]->Require("t")->Info().indexes;
    assert(definitions.size() == 1U);
    run("ALTER TABLE t RENAME TO moved");
    run("SET BLOCK 4 0 IN moved n = 7");
    group.CatchUp(0U, 1U);
    run("SWAP TABLES moved, other");
    run("SET BLOCK 8 0 IN other n = 7");
    run("ALTER TABLE other RENAME TO t");
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    const auto rows = LookupSeven(group.catalogs[0]);
    assert(rows.starts_with("%3\r\n$4\r\nrows\r\n*3\r\n"));
    group.Crash(1U);
    for (std::size_t i = 1U; i < 3U; ++i) {
        assert(group.catalogs[i]->Require("t")->Info().indexes == definitions);
        assert(LookupSeven(group.catalogs[i]) == rows);
        assert(group.catalogs[i]->Require("moved")->Info().indexes.empty());
    }
    group.ExpectClean(1U);
    group.ExpectClean(2U);
}

void AnInstallationStopsAPreparation() {
    Cluster group(3U, 0U, kIndexedSeed);
    // The log keeps nothing for C, so it needs a copy of the directory.
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 7"));
    group.CatchUp(0U, 1U);
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    ExpectStoppedScan(group, 2U, [&] { replication_test::TakeDirectory(group, 0U); });
    Session member(group.catalogs[2]);
    replication_test::Expect(member.Run("GET BLOCK 0 0 FROM t"), replication_test::Row(7U));
}

// The committed entries reach the log of a member, which applies nothing yet.
void DeliverCommitted(const Cluster& group, std::size_t member) {
    while (group[member].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, member);
}

// The member has the index of the leader and finds the same rows with it.
void ExpectIndexOfTheLeader(const Cluster& group, std::size_t member) {
    const auto indexes = group.catalogs[0]->Require("t")->Info().indexes;
    assert(indexes.size() == 1U && group.catalogs[member]->Require("t")->Info().indexes == indexes);
    assert(!group.Writes(member).Failed() && group.Writes(member).Applied() == group[0].Status().committed.index);
    assert(LookupSeven(group.catalogs[member]) == LookupSeven(group.catalogs[0]));
}

// C scans for an index from the log, and its applying thread waits behind that
// with a later write. The installation ends both waits, and the index comes
// with the directory.
void AnInstallationStopsAnIndexFromTheLog() {
    Cluster group(3U, 0U, kIndexedSeed);
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto write = [&](int x) {
        (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK " + std::to_string(x) + " 0 IN t n = 7"));
        group.CatchUp(0U, 1U);
    };
    write(0);
    group.CatchUp(0U, 2U);
    ChangeIndexes(group, CreateMemberIndex);
    write(4);
    DeliverCommitted(group, 2U);

    HeldScan held;
    std::latch behind(1);
    group.Writes(2U).SetEntryHookForTests([&, last = group[2].Status().committed, seen = false](DirectoryLogPosition position) mutable {
        if (position == last && !std::exchange(seen, true)) behind.count_down();
    });
    auto applying = std::async(std::launch::async, [&] { while (group.Writes(2U).Step()) {} });
    held.Await();
    behind.wait();
    write(8);
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    replication_test::TakeDirectory(group, 0U);
    applying.get();
    group.Writes(2U).SetEntryHookForTests({});
    // Nothing made the change again on the tables that went away.
    assert(held.scans() == 1);
    write(12);
    group.CatchUp(0U, 2U);
    ExpectIndexOfTheLeader(group, 2U);
    group.ExpectClean(2U);
}

// An installation can be given up after it stopped the change. The member then
// makes the change after all, before the later write. A scan that somebody
// prepared goes on meanwhile.
void AChangeStoppedInVainIsMadeAgain() {
    for (const bool prepared : {false, true}) {
        Cluster group(3U, 0U, kIndexedSeed);
        group.Elect(0U, 1U);
        Session s(group.catalogs[0]);
        (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 7"));
        group.CatchUp(0U, 1U);
        ChangeIndexes(group, CreateMemberIndex);
        (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK 4 0 IN t n = 7"));
        DeliverCommitted(group, 1U);

        const auto table = group.catalogs[1]->Require("t");
        const auto definition = group.catalogs[0]->Require("t")->Info().indexes.front();
        HeldScan held;
        std::future<PreparedIndex> offered;
        if (prepared) {
            offered = std::async(std::launch::async, [&] { return group.catalogs[1]->PrepareIndex(table, definition); });
            held.Await();
        }
        auto applying = std::async(std::launch::async, [&] { while (group.Writes(1U).Step()) {} });
        held.Await();
        while (prepared && !TableCatalog::CurrentIndexBuild(table).build->taken.load()) std::this_thread::yield();
        {
            const auto pause = group.Writes(1U).PauseApplication();
            assert(table->Info().indexes.empty() && !group.Writes(1U).Failed());
            const auto running = TableCatalog::CurrentIndexBuild(table);
            assert(static_cast<bool>(running) == prepared);
            assert(!prepared || running.build->state() == BuildState::kScanning);
        }
        held.Release();
        applying.get();
        group.Drain(1U);
        if (prepared) (void)offered.get();
        assert(held.scans() == (prepared ? 1 : 2));
        ExpectIndexOfTheLeader(group, 1U);
    }
}

// The end of a member does not wait for the scan either. Its applied position
// stays before the change, so the restart makes it.
void AStoppedMemberLeavesTheChangeToItsRestart() {
    Cluster group(3U, 0U, kIndexedSeed);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 7"));
    group.CatchUp(0U, 1U);
    ChangeIndexes(group, CreateMemberIndex);
    DeliverCommitted(group, 1U);
    HeldScan held;
    while (group.Writes(1U).Step()) {}
    held.Await();
    group.Open(1U);
    group.CatchUp(0U, 1U);
    assert(held.scans() == 2);
    ExpectIndexOfTheLeader(group, 1U);
    group.ExpectClean(1U);
}

void TableStatsCountOwnedIndexFiles() {
    test::ScopedTempDir directory("chunkdb-index-stats");
    TableFixture fixture(directory.path());
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    {
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
    }
    const auto index_bytes = [&] {
        const auto reply = fixture.Run("SHOW TABLE STATS t");
        constexpr std::string_view key = "$11\r\nindex_bytes\r\n:";
        const auto at = reply.find(key);
        assert(at != std::string::npos);
        return std::stoull(reply.substr(at + key.size()));
    };
    const auto root = directory.path() / "tables" / "t";
    const auto foreign = root / "indexes" / "16";
    const auto coordinate_bytes = index_bytes();
    std::filesystem::create_directories(foreign);
    std::ofstream(foreign / "notes.txt") << "foreign path";
    const auto before = index_bytes();
    assert(before == coordinate_bytes);
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    std::uint64_t expected = 0U;
    const auto owned = root / "indexes" / "1";
    for (const auto& file : Files(owned)) expected += std::filesystem::file_size(owned / file);
    assert(expected != 0U && index_bytes() == before + expected);
}

void InlineEvictionKeepsIndexedWalForMaintenance() {
    if (!kFailpointsCompiled) return;
    for (const bool fail_index : {false, true}) {
        test::ScopedTempDir directory("chunkdb-index-eviction");
        const auto root = directory.path() / "tables" / "t";
        {
            TableFixture fixture(directory.path());
            assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_wal_bytes = 1") == "+OK\r\n");
            assert(fixture.Run("CREATE TABLE plain (n u16) CHUNK 4 x 4") == "+OK\r\n");
            assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_CHECKPOINT_IMAGE_ENOSPC_ONCE", "1");
            assert(fixture.Run("SET BLOCK 0 0 IN t n = 9").starts_with(":"));
        }
        auto config = TableFixture::Config(directory.path(), 1024U);
        config.max_loaded_chunks = 1U;
        TableFixture fixture(config);
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        auto& store = lease->store();
        const auto wal = ChunkWalPath(root, store.geometry(), {0, 0});
        const auto image = ChunkDataPath(root, store.geometry(), {0, 0});
        assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS n") == "*1\r\n:9\r\n");
        assert(store.IsChunkLoadedForTests(0, 0));
        if (fail_index) {
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_INDEX_MANIFEST_AFTER_REPLACE_FAIL_ONCE", "1");
            assert(fixture.Run("SET BLOCK 0 0 IN t n = 10").starts_with(":"));
            assert(fixture.catalog->Fence("t"));
        }
        const auto before = LoadFile(wal);
        assert(!std::filesystem::exists(image));
        assert(fixture.Run(fail_index ? "GET BLOCK 4 0 FROM t" : "GET BLOCK 0 0 FROM plain") == "_\r\n");
        assert(!store.IsChunkLoadedForTests(0, 0));
        assert(LoadFile(wal) == before && !std::filesystem::exists(image));
        if (!fail_index) {
            TableIndexTestAccess::CheckpointEvictedChunk(store, {0, 0});
            assert(!std::filesystem::exists(wal) && std::filesystem::exists(image));
            (void)CheckTableRun(root, store, {{0, 0}}, {9U});
        }
    }
}

void ForegroundRelaxedPolicyStillCompactsEvictedIndexedWal() {
    if (!kFailpointsCompiled) return;
    test::ScopedTempDir directory("chunkdb-index-foreground-eviction");
    {
        TableFixture fixture(directory.path());
        assert(fixture.Run("CREATE TABLE t (n u16) CHUNK 4 x 4 WITH durability_mode = 'relaxed', checkpoint_wal_bytes = 1") ==
            "+OK\r\n");
        assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_CHECKPOINT_IMAGE_ENOSPC_ONCE", "1");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 9").starts_with(":"));
    }
    auto config = TableFixture::Config(directory.path(), 1024U);
    config.background_maintenance = true;
    config.background_relaxed_checkpoints = false;
    TableFixture fixture(config);
    const auto lease = fixture.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    const auto image = ChunkDataPath(store.data_dir(), store.geometry(), {0, 0});
    const auto wal = ChunkWalPath(store.data_dir(), store.geometry(), {0, 0});
    assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS n") == "*1\r\n:9\r\n");
    assert(!std::filesystem::exists(image) && std::filesystem::exists(wal));
    BackupTestAccess::Evict(store, {0, 0});
    BackupTestAccess::WaitForMaintenance(store);
    assert(store.RuntimeStats().background_checkpoints == 1U);
    assert(std::filesystem::exists(image) && !std::filesystem::exists(wal));
    (void)CheckTableRun(store.data_dir(), store, {{0, 0}}, {9U});
}

void BackupKeepsDefinitionsAndRestoreRebuildsRuns() {
    test::ScopedTempDir directory("chunkdb-secondary-index-backup");
    // Backup opens each path component without following symlinks.
    const auto parent_dir = std::filesystem::canonical(directory.path());
    const auto data_dir = parent_dir / "data";
    const auto backup = parent_dir / "backup";
    TableFixture fixture(data_dir);
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const auto parent = fixture.catalog->Require("t")->store_id();
    (void)fixture.catalog->BackupTo(backup, {});
    const auto backed_up = backup / "tables" / "t";
    assert(ReadStoreManifest(backed_up)->indexes.size() == 1U);
    assert(!std::filesystem::exists(backed_up / "indexes"));
    {
        TableCatalog disabled(TableFixture::Config(parent_dir / "disabled", 1024U));
        bool refused = false;
        try {
            (void)disabled.RestoreTable({.backup = backup, .table = "t", .name = "fork"});
        } catch (const FeatureAdmissionError& error) {
            refused = error.reason() == "feature_disabled" && error.feature() == "secondary_indexes";
        }
        assert(refused && !disabled.Find("fork"));
    }

    const auto restored = fixture.catalog->RestoreTable({.backup = backup, .table = "t", .name = "fork"});
    assert(restored.parent_epoch == parent && restored.epoch != parent);
    auto lease = fixture.catalog->Require("fork")->Acquire();
    assert(lease);
    auto& store = lease->store();
    // A restored table may report a higher name floor. Its index binds to the
    // stored producing revision and the restored epoch.
    const auto root = data_dir / "tables" / "fork";
    const auto manifest = ReadStoreManifest(root);
    assert(manifest && manifest->indexes.size() == 1U);
    const auto path = TableIndexDirectory(root, manifest->store_id, manifest->indexes.front().id);
    const auto layers = ParseIndexManifest(LoadFile(SecondaryIndex::ManifestPath(path)));
    assert(layers.identity.epoch == restored.epoch && !layers.runs.empty());
    assert(store.ReadChunkState(0, 0).written);

    const auto shared_root = parent_dir / "shared";
    { TableFixture enabled(shared_root); }
    auto config = TableFixture::Config(shared_root, 1024U);
    config.allow_multiple_processes = true;
    TableCatalog shared(config);
    bool decided = false;
    const ScopedDecisionHook hook([] {}, decided);
    bool refused = false;
    try {
        (void)shared.RestoreTable({.backup = backup, .table = "t", .name = "fork"});
    } catch (const std::invalid_argument& error) {
        refused = std::string_view(error.what()).find("secondary indexes require a single writer") != std::string_view::npos;
    }
    assert(refused && !decided && !shared.Find("fork") && !shared.Fence("fork"));
    assert(!std::filesystem::exists(shared_root / "tables" / "fork"));
}

int TableCrashChildBody(const std::filesystem::path& root, bool build) {
    TableFixture fixture(root);
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    if (!build) {
        assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        assert(fixture.Run("SET BLOCK 0 0 IN t n = 9").starts_with(":"));
    }
    const auto* point = build ? "CHUNKDB_FAILPOINT_CRASH_INDEX_REBUILD_BEFORE_READY_ONCE" :
        "CHUNKDB_FAILPOINT_CRASH_INDEX_MANIFEST_BEFORE_RENAME_ONCE";
#ifdef _WIN32
    _putenv_s(point, "1");
#else
    setenv(point, "1", 1);
#endif
    if (build) (void)fixture.Run("CREATE INDEX by_n ON t (n)");
    else {
        auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
    }
    return 1;
}

int TableManifestCrashChild(const std::filesystem::path& root, std::string_view point) {
    TableFixture fixture(root);
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    const bool drop = point.ends_with("drop");
    if (drop) assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    txn_test::ScopedEnv crash(point.starts_with("before") ?
        "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_BEFORE_SYNC_ONCE" :
        "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_AFTER_SYNC_ONCE", "1");
    (void)fixture.Run(drop ? "DROP INDEX by_n ON t" : "CREATE INDEX by_n ON t (n)");
    return 1;
}

int PrefixBuildCrashChild(const std::filesystem::path& root, bool published) {
    TableFixture fixture(root);
    assert(fixture.Run(std::string(kPrefixTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7, label = 'abc'").starts_with(":"));
    assert(fixture.Run("SET BLOCK 1 0 IN t n = 8, label = 'abd'").starts_with(":"));
    txn_test::ScopedEnv crash(published ? "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_AFTER_SYNC_ONCE" :
        "CHUNKDB_FAILPOINT_CRASH_INDEX_REBUILD_BEFORE_READY_ONCE", "1");
    (void)fixture.Run("CREATE INDEX by_label ON t (label PREFIX 2)");
    return 1;
}

int OnlineBuildCrashChild(const std::filesystem::path& root, std::string_view point) {
    TableFixture fixture(root);
    assert(fixture.Run(std::string(kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    SessionState writer;
    assert(fixture.engine.Execute(writer, "HELLO 3\r\n").starts_with("%"));
    const IndexBuildTestHook change = [&](IndexBuildTestPoint phase, std::stop_token) {
        if (phase != IndexBuildTestPoint::kAfterChunk) return;
        assert(fixture.engine.Execute(writer, "SET BLOCK 0 0 IN t n = 9\r\n").starts_with(":"));
        assert(fixture.engine.Execute(writer, "SET BLOCK -4 0 IN t n = 7\r\n").starts_with(":"));
    };
    SetIndexBuildHookForTests(&change);
    const auto* failpoint =
        point == "online-build-capture" ? "CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_AFTER_CAPTURE_ONCE" :
        point == "online-build-base" ? "CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_AFTER_BASE_ONCE" :
        point == "online-build-layers" ? "CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_BEFORE_DEFINITION_ONCE" :
        point == "online-build-before-sync" ? "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_BEFORE_SYNC_ONCE" :
        "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_AFTER_SYNC_ONCE";
    const txn_test::ScopedEnv crash(failpoint, "1");
    (void)fixture.Run("CREATE INDEX by_n ON t (n)");
    SetIndexBuildHookForTests(nullptr);
    return 1;
}

int TableSpillCrashChild(const std::filesystem::path& root, std::string_view point) {
    const bool prefix = point.starts_with("prefix-");
    TableFixture fixture(root);
    assert(fixture.Run(std::string(prefix ? kPrefixTable : kIndexTable) + ", checkpoint_updates = 1000") == "+OK\r\n");
    assert(fixture.Run(prefix ? "SET BLOCK 0 0 IN t label = 'abc-old'" : "SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run(prefix ? "CREATE INDEX by_label ON t (label PREFIX 3)" : "CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    const auto lease = fixture.catalog->Require("t")->Acquire();
    assert(lease);
    TableIndexTestAccess::SetStagingBudget(lease->store(), 1U);
    const auto* update = prefix ? "SET BLOCK 0 0 IN t label = 'abd-new'" : "SET BLOCK 0 0 IN t n = 9";
    if (!point.ends_with("after-wal")) {
        const auto* failpoint = point.ends_with("before-wal") ? "CHUNKDB_FAILPOINT_CRASH_INDEX_RUN_AFTER_RENAME_ONCE" :
            point.ends_with("torn") ? "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_TORN_RECORD_ONCE" :
            "CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_AFTER_SYNC_ONCE";
        txn_test::ScopedEnv crash(failpoint, "1");
        (void)fixture.Run(update);
        return 1;
    }
    assert(fixture.Run(update).starts_with(":"));
    ExitAbruptly(86);  // The WAL is synced, while the staged run is still unlisted.
}

void SeedIndexedCommit(TableFixture& fixture, const std::string& table = "t", const std::string& durability = "fsync-wal") {
    assert(fixture.Run("CREATE TABLE " + table + " (n u16, label text(300) NULL, data bytes(300)) CHUNK 4 x 4 "
        "WITH durability_mode = '" + durability + "', checkpoint_updates = 1000") == "+OK\r\n");
    const auto in = " IN " + table;
    assert(fixture.Run("SET BLOCK 0 0" + in + " n = 7, label = 'apple', data = x'000001'").starts_with(":"));
    assert(fixture.Run("SET BLOCK 4 0" + in + " n = 7, label = 'apple', data = x'000001'").starts_with(":"));
    // The unchanged neighbor shares both new prefixes.
    assert(fixture.Run("SET BLOCK 1 0" + in + " n = 8, label = 'bean', data = x'12ff02'").starts_with(":"));
    assert(fixture.Run("CREATE INDEX by_n ON " + table + " (n)") == "+OK\r\n");
    assert(fixture.Run("CREATE INDEX by_label ON " + table + " (label PREFIX 2)") == "+OK\r\n");
    assert(fixture.Run("CREATE INDEX by_data ON " + table + " (data PREFIX 2)") == "+OK\r\n");
    const auto lease = fixture.catalog->Require(table)->Acquire();
    assert(lease);
    lease->store().CheckpointForTests(0, 0);
    lease->store().CheckpointForTests(1, 0);
}

// Mixes a whole-chunk write with rebased block changes and a deletion.
void StageIndexedCommit(TableFixture& fixture, const std::string& table = "t") {
    assert(fixture.Run("GET CHUNK 2 0 FROM " + table) == "_\r\n");
    assert(fixture.Run("SET BLOCK 8 0 IN " + table + " n = 9, label = 'beet', data = x'12ff01'") == "_\r\n");
    assert(fixture.Run("DELETE BLOCK 4 0 FROM " + table) == "_\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN " + table + " n = 9, label = 'beet', data = x'12ff01'") == "_\r\n");
}

void CheckIndexedCommit(TableFixture& fixture, bool committed, const std::string& table = "t") {
    const std::string lookup = "GET BLOCKS FROM " + table + " COLUMNS n WHERE ";
    const auto check = [&](const std::string& condition, const char* rows) {
        const auto indexed = fixture.Run(lookup + condition);
        assert(indexed == std::string("%3\r\n$4\r\nrows\r\n") + rows + "$4\r\nmore\r\n#f\r\n$5\r\nafter\r\n_\r\n");
        assert(indexed == fixture.Run(lookup + "NOT (NOT (" + condition + ")) ALLOW SCAN"));
    };
    for (const auto* condition : {"n = 7", "label = 'apple'", "data = x'000001'"})
        check(condition, committed ? "*0\r\n" : "*2\r\n*3\r\n:0\r\n:0\r\n:7\r\n*3\r\n:4\r\n:0\r\n:7\r\n");
    for (const auto* condition : {"n = 9", "label = 'beet'", "data = x'12ff01'"})
        check(condition, committed ? "*2\r\n*3\r\n:0\r\n:0\r\n:9\r\n*3\r\n:8\r\n:0\r\n:9\r\n" : "*0\r\n");
    check("label = 'bean'", "*1\r\n*3\r\n:1\r\n:0\r\n:8\r\n");
}

int IndexedCommitCrashChild(const std::filesystem::path& root, std::string_view point) {
    if (point == "indexed-rebuild") {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_INDEX_REBUILD_BEFORE_READY_ONCE", "1");
        TableFixture fixture(root);
        return 1;
    }
    TableFixture fixture(root);
    SeedIndexedCommit(fixture);
    const auto lease = fixture.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    if (point.starts_with("indexed-spill-")) TableIndexTestAccess::SetStagingBudget(store, 1U);
    assert(fixture.Run("BEGIN") == "+OK\r\n");
    StageIndexedCommit(fixture);
    if (point == "indexed-partial" || point == "indexed-published") {
        txn_test::ScopedEnv crash(point == "indexed-partial" ? "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES" :
            "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1");
        (void)fixture.Run("COMMIT");
        return 1;
    }
    if (point.starts_with("indexed-spill-")) {
        // At the decision all three runs have synced, but none is listed.
        // The intent directory sync precedes in-memory index publication.
        bool entered = false;
        const ScopedDecisionHook hook([&] {
            if (point == "indexed-spill-before") ExitAbruptly(86);
            SetDirectorySyncObserverForTests([intents = ConditionalIntentDirectory(store.data_dir())](const auto& path) {
                if (path == intents) ExitAbruptly(86);
            });
        }, entered);
        (void)fixture.Run("COMMIT");
        SetDirectorySyncObserverForTests({});
        return 1;
    }
    assert(fixture.Run("COMMIT").starts_with(":"));
    CheckIndexedCommit(fixture, true);
    if (point == "indexed-checkpoint") {
        // Interrupt the first index merge before the other two are flushed.
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_INDEX_MERGE_AFTER_MANIFEST_ONCE", "1");
        store.CheckpointForTests(0, 0);
        return 1;
    }
    assert(point == "indexed-images");
    for (int x = 0; x < 3; ++x) {
        store.CheckpointForTests(x, 0);
        assert(!std::filesystem::exists(ChunkWalPath(store.data_dir(), store.geometry(), {x, 0})));
        assert(std::filesystem::exists(ChunkDataPath(store.data_dir(), store.geometry(), {x, 0})) == (x != 1));
    }
    assert(store.RetainedTombstoneCount() == 1U);
    ExitAbruptly(86);
}

// One COMMIT over a relaxed table and one with a shared durability log.
constexpr std::array kGroupTables{"a", "b"};

struct IndexedGroupCase {
    std::string_view name;
    const char* failpoint;
    const char* value;
    bool committed;
};
// Three member frames per table, in table epoch order.
constexpr IndexedGroupCase kIndexedGroupCases[] = {
    {"prepared", "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1", false},
    {"frames", "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "4", false},
    {"undecided", "CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", "1", false},
    {"decided", "CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true},
    {"installing", "CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_AFTER_INSTALL_ONCE", "1", true},
    {"installed", "CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1", true},
};

int IndexedTablesCrashChild(const std::filesystem::path& root, std::string_view point) {
    if (point == "group-recovery") {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_RECOVERY_AFTER_MEMBER_ONCE", "1");
        TableFixture fixture(root);
        return 1;
    }
    TableFixture fixture(root);
    SeedIndexedCommit(fixture, kGroupTables[0], "relaxed");
    SeedIndexedCommit(fixture, kGroupTables[1]);
    if (point.starts_with("group-spill-")) {
        for (const auto* table : kGroupTables) {
            const auto lease = fixture.catalog->Require(table)->Acquire();
            assert(lease);
            TableIndexTestAccess::SetStagingBudget(lease->store(), 1U);
        }
    }
    assert(fixture.Run("BEGIN") == "+OK\r\n");
    for (const auto* table : kGroupTables) StageIndexedCommit(fixture, table);
    for (const auto& item : kIndexedGroupCases) {
        if (!point.ends_with("-" + std::string(item.name))) continue;
        txn_test::ScopedEnv crash(item.failpoint, item.value);
        (void)fixture.Run("COMMIT");
    }
    return 1;
}

int TableIndexDirectoryCrashChild(const std::filesystem::path& root, std::string_view point) {
    TableFixture fixture(root);
    assert(fixture.Run(std::string(kIndexTable)) == "+OK\r\n");
    assert(fixture.Run("SET BLOCK 0 0 IN t n = 7").starts_with(":"));
    assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
    if (point == "index-directory-create") {
        const auto backup = root.parent_path() / "snapshot";
        (void)fixture.catalog->BackupTo(backup, {});
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_INDEX_DIRECTORY_BEFORE_OWNER_ONCE", "1");
        (void)fixture.catalog->RestoreTable({.backup = backup, .table = "t", .name = "fork"});
    } else {
        txn_test::ScopedEnv crash(point == "index-directory-retire-unsynced" ?
            "CHUNKDB_FAILPOINT_CRASH_INDEX_DIRECTORY_BEFORE_RETIRE_SYNC_ONCE" :
            "CHUNKDB_FAILPOINT_CRASH_INDEX_DIRECTORY_AFTER_OWNER_REMOVED_ONCE", "1");
        (void)fixture.Run("DROP INDEX by_n ON t");
    }
    return 1;
}

std::string Quote(const std::string& text) {
#ifdef _WIN32
    return '"' + text + '"';
#else
    std::string result = "'";
    for (const char c : text) result += c == '\'' ? "'\\''" : std::string(1, c);
    return result + "'";
#endif
}

int CrashChild(const char* executable, const std::filesystem::path& root, const char* point) {
    const auto command = Quote(std::filesystem::absolute(executable).string()) + " --crash " + Quote(root.string()) +
        " " + Quote(point);
#ifdef _WIN32
    return std::system(('"' + command + '"').c_str());
#else
    const auto result = std::system(command.c_str());
    assert(result != -1 && WIFEXITED(result));
    return WEXITSTATUS(result);
#endif
}

// Crashes during run or manifest publication leave a recoverable index of the
// current chunk state. Only the writer cleans up unlisted files.
void CrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    for (const auto* point : {kCrashBeforeRunRename.data(), "CHUNKDB_FAILPOINT_CRASH_INDEX_RUN_AFTER_RENAME_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_INDEX_MANIFEST_BEFORE_RENAME_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_INDEX_MERGE_AFTER_MANIFEST_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_INDEX_REBUILD_BEFORE_READY_ONCE"}) {
        test::ScopedTempDir directory("chunkdb-secondary-index-crash");
        const auto root = directory.path() / "index";
        assert(CrashChild(executable, root, point) == 86);
        const auto manifest = SecondaryIndex::ManifestPath(root);
        const auto before = Files(root);
        const auto manifest_temp = std::find_if(before.begin(), before.end(), [](const auto& file) {
            return file.string().starts_with("manifest.tmp.");
        });
        const auto run_temp = std::find_if(before.begin(), before.end(), [](const auto& file) {
            const auto name = file.string();
            return name.starts_with("run-") && name.find(".tmp.") != std::string::npos;
        });
        const bool before_manifest_rename =
            std::string_view(point) == "CHUNKDB_FAILPOINT_CRASH_INDEX_MANIFEST_BEFORE_RENAME_ONCE";
        assert((manifest_temp != before.end()) == before_manifest_rename);
        assert((run_temp != before.end()) == (std::string_view(point) == kCrashBeforeRunRename));
        const bool orphaned_run = std::string_view(point) == "CHUNKDB_FAILPOINT_CRASH_INDEX_RUN_AFTER_RENAME_ONCE" ||
            before_manifest_rename;
        std::uint64_t orphan_generation = 0U;
        const auto manifest_bytes = LoadFile(manifest);
        const auto previous = ParseIndexManifest(manifest_bytes);
        if (orphaned_run) {
            for (const auto& file : before) {
                const auto name = file.string();
                if (!name.starts_with("run-")) continue;
                const auto generation = ParseDecimal<std::uint64_t>(std::string_view(name).substr(4U));
                assert(generation);
                orphan_generation = std::max(orphan_generation, *generation);
            }
            assert(orphan_generation > previous.generation);
        }
        const ChunkLayout layout(Schema(), kBlocks, 1U << 20U);
        const auto column = ColumnIndex(layout, "u");
        Model model;
        CrashModel(layout, model, 1);
        const auto expected = Expected(layout, column, 0U, model);
        if (before_manifest_rename || run_temp != before.end()) {
            const auto temporary = root / (before_manifest_rename ? *manifest_temp : *run_temp);
            const auto temporary_bytes = LoadFile(temporary);
            SecondaryIndex reader(root, layout, column, Identity(1U), true);
            assert(reader.Open(model.Source()).rebuilt.empty());
            assert(Same(Effective(reader), expected));
            assert(reader.Verify(model.Source()).empty());
            assert(Files(root) == before);
            assert(LoadFile(manifest) == manifest_bytes);
            assert(LoadFile(temporary) == temporary_bytes);
        }

        bool floor_synced = false;
        const auto orphan_path = SecondaryIndex::RunPath(root, orphan_generation);
        if (orphaned_run) {
            SetDirectorySyncObserverForTests([&](const auto& synced) {
                if (synced != root) return;
                const auto published = ParseIndexManifest(LoadFile(manifest));
                assert(published.generation == orphan_generation && published.runs == previous.runs);
                if (before_manifest_rename) assert(!std::filesystem::exists(root / *manifest_temp));
                assert(std::filesystem::exists(orphan_path));
                floor_synced = true;
            });
        }
        SecondaryIndex index(root, layout, column, Identity(1U));
        const auto report = index.Open(model.Source());
        if (orphaned_run) {
            SetDirectorySyncObserverForTests({});
            assert(floor_synced);
        }
        // An index that crashed before it was ready builds again.
        assert(report.rebuilt.empty() == (std::string_view(point).find("REBUILD") == std::string_view::npos));
        assert(Same(Effective(index), expected));
        assert(index.Verify(model.Source()).empty());
        std::size_t runs = 0U;
        for (const auto& file : Files(root)) {
            if (file == "manifest") continue;
            const auto name = file.string();
            assert(name.starts_with("run-") &&
                   ParseDecimal<std::uint64_t>(std::string_view(name).substr(4U)).value_or(0U) > 0U);
            ++runs;
        }
        assert(runs == index.runs());
        if (orphaned_run) {
            assert(!std::filesystem::exists(orphan_path));
            SecondaryIndex reopened(root, layout, column, Identity(1U));
            if (!before_manifest_rename) {
                assert(reopened.Open(model.Source()).rebuilt.empty());
                assert(reopened.manifest_generation() >= orphan_generation);
                reopened.Flush();
            } else {
                // Explicit rebuild can also be the first writer to see a stale temporary.
                const auto legacy_temp = root / "manifest.tmp";
                const auto current_temp = root / *manifest_temp;
                std::ofstream(legacy_temp) << "abandoned";
                std::ofstream(current_temp) << "abandoned";
                reopened.Rebuild(model.Source());
                assert(!std::filesystem::exists(legacy_temp) && !std::filesystem::exists(current_temp));
            }
            assert(reopened.manifest_generation() > orphan_generation);
            assert(!std::filesystem::exists(orphan_path));
            assert(Same(Effective(reopened), expected));
        }
    }
}

void TableCrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    for (const bool build : {true, false}) {
        test::ScopedTempDir directory("chunkdb-secondary-index-table-crash");
        assert(CrashChild(executable, directory.path(), build ? "table-build" : "table-checkpoint") == 86);
        const auto root = directory.path() / "tables" / "t";
        TableFixture fixture(directory.path());
        if (build) {
            assert(fixture.catalog->Require("t")->Info().indexes.empty());
            assert(!std::filesystem::exists(root / "indexes" / "1"));
            assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        }
        auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
        (void)CheckTableRun(root, lease->store(), {{0, 0}}, {build ? std::uint16_t{7U} : std::uint16_t{9U}});
    }
}

void PrefixBuildCrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    for (const bool published : {false, true}) {
        test::ScopedTempDir directory("chunkdb-prefix-build-crash");
        assert(CrashChild(executable, directory.path(), published ? "prefix-published" : "prefix-building") == 86);
        const auto root = directory.path() / "tables" / "t";
        const auto slot = root / "indexes" / "1";
        const auto layers = ParseIndexManifest(LoadFile(SecondaryIndex::ManifestPath(slot)));
        assert(layers.identity.prefix == 2U && layers.runs.empty() == !published);
        assert(layers.state == (published ? IndexState::kReady : IndexState::kBuilding));
        assert(ReadStoreManifest(root)->indexes.size() == (published ? 1U : 0U));
        TableFixture fixture(directory.path());
        if (!published) {
            assert(fixture.catalog->Require("t")->Info().indexes.empty());
            assert(!std::filesystem::exists(slot));
            assert(fixture.Run("CREATE INDEX by_label ON t (label PREFIX 2)") == "+OK\r\n");
        }
        const auto reply = fixture.Run("GET BLOCKS FROM t COLUMNS n WHERE label = 'abd'");
        assert(reply.starts_with("%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:1\r\n:0\r\n:8\r\n"));
    }
}

void OnlineBuildCrashBoundaries(const char* executable) {
    for (const std::string_view point : {"online-build-capture", "online-build-base", "online-build-layers",
             "online-build-before-sync", "online-build-after-sync"}) {
        test::ScopedTempDir directory("chunkdb-index-online-crash");
        assert(CrashChild(executable, directory.path(), point.data()) == 86);
        const auto root = directory.path() / "tables" / "t";
        const bool published = point.ends_with("-sync");
        TableFixture fixture(directory.path());
        assert(fixture.catalog->Require("t")->Info().indexes.empty() == !published);
        if (!published) {
            assert(Files(root / "indexes").empty());
            assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        }
        assert(Files(root / "indexes") == std::vector<std::filesystem::path>{"1"});
        const bool wrote_during_scan = point != "online-build-capture";
        assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS n") ==
            (wrote_during_scan ? "*1\r\n:9\r\n" : "*1\r\n:7\r\n"));
        assert(fixture.Run("GET BLOCK -4 0 FROM t COLUMNS n") ==
            (wrote_during_scan ? "*1\r\n:7\r\n" : "_\r\n"));
        for (const auto key : {7U, 9U}) {
            const auto condition = "n = " + std::to_string(key);
            const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE ";
            const auto indexed = fixture.Run(lookup + condition);
            const char* rows = key == 9U
                ? (wrote_during_scan ? "*1\r\n*3\r\n:0\r\n:0\r\n:9\r\n" : "*0\r\n")
                : (wrote_during_scan ? "*1\r\n*3\r\n:-4\r\n:0\r\n:7\r\n" : "*1\r\n*3\r\n:0\r\n:0\r\n:7\r\n");
            assert(indexed == std::string("%3\r\n$4\r\nrows\r\n") + rows + "$4\r\nmore\r\n#f\r\n$5\r\nafter\r\n_\r\n");
            assert(indexed == fixture.Run(lookup + "NOT (NOT (" + condition + ")) ALLOW SCAN"));
        }
    }
}

void TableSpillCrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    for (const std::string_view point : {"spill-before-wal", "spill-group-torn", "spill-group-synced", "spill-after-wal",
             "prefix-spill-before-wal", "prefix-spill-group-torn", "prefix-spill-group-synced", "prefix-spill-after-wal"}) {
        const bool committed = point.ends_with("group-synced") || point.ends_with("after-wal");
        const bool prefix = point.starts_with("prefix-");
        test::ScopedTempDir directory("chunkdb-index-spill-crash");
        assert(CrashChild(executable, directory.path(), point.data()) == 86);
        const auto root = directory.path() / "tables" / "t";
        const auto path = root / "indexes" / "1";
        const auto manifest_path = SecondaryIndex::ManifestPath(path);
        const auto before = ParseIndexManifest(LoadFile(manifest_path));
        assert(before.runs.size() == 1U && before.identity.prefix == (prefix ? 3U : 0U));
        const auto unlisted = Files(path);
        const auto is_spill = [](const auto& file) { return file.string().starts_with("spill-"); };
        assert(std::any_of(unlisted.begin(), unlisted.end(), is_spill) == point.ends_with("before-wal"));
        // The orphan has a higher generation and is absent even if recovery
        // incorporates the WAL write into a different run.
        const auto orphan = SecondaryIndex::RunPath(path, before.generation + 1U);
        assert(std::filesystem::exists(orphan));
        std::ostringstream findings;
        assert(VerifyDataDirectory(directory.path(), findings).errors == 0U);
        assert((findings.str().find("shared_durability_group_torn") != std::string::npos) == point.ends_with("torn"));
        TableFixture fixture(directory.path());
        if (prefix) {
            const std::string retained = committed ? "abd-new" : "abc-old";
            const std::string discarded = committed ? "abc-old" : "abd-new";
            const std::string lookup = "GET BLOCKS FROM t COLUMNS label WHERE label = '";
            assert(fixture.Run("GET BLOCK 0 0 FROM t COLUMNS label") == "*1\r\n$7\r\n" + retained + "\r\n");
            assert(fixture.Run(lookup + retained + "'").starts_with("%3\r\n$4\r\nrows\r\n*1\r\n*3\r\n:0\r\n:0\r\n$7\r\n" + retained + "\r\n"));
            assert(fixture.Run(lookup + discarded + "'").starts_with("%3\r\n$4\r\nrows\r\n*0\r\n"));
        } else {
            const std::string lookup = "GET BLOCKS FROM t COLUMNS n WHERE n = ";
            assert(fixture.Run(lookup + (committed ? "9" : "7")).starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
            assert(fixture.Run(lookup + (committed ? "7" : "9")).starts_with("%3\r\n$4\r\nrows\r\n*0\r\n"));
        }
        assert(!std::filesystem::exists(orphan));
        const auto recovered = Files(path);
        assert(std::none_of(recovered.begin(), recovered.end(), is_spill));
        const auto lease = fixture.catalog->Require("t")->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
        if (!prefix)
            (void)CheckTableRun(root, lease->store(), {{0, 0}}, {committed ? std::uint16_t{9U} : std::uint16_t{7U}});
    }
}

// After recovery a table holds all or none of the commit, its indexes answer
// as a scan does, and their persisted runs cover every chunk.
void CheckRecoveredCommit(TableFixture& fixture, const std::filesystem::path& data_dir, const std::string& table,
    bool committed) {
    const auto root = data_dir / "tables" / table;
    assert(!txn_test::HasTxnIntent(root));
    CheckIndexedCommit(fixture, committed, table);
    const auto lease = fixture.catalog->Require(table)->Acquire();
    assert(lease);
    auto& store = lease->store();
    const auto version = store.GetChunkVersion(0, 0);
    assert(version != 0U);
    assert((store.GetChunkVersion(1, 0) == version) == committed);
    assert(store.GetChunkVersion(2, 0) == (committed ? version : 0U));
    const auto manifest = ReadStoreManifest(root);
    assert(manifest && manifest->indexes.size() == 3U);
    for (const auto& definition : manifest->indexes) {
        const auto slot = TableIndexDirectory(root, manifest->store_id, definition.id);
        SecondaryIndex index(slot, store.geometry().layout(), RequireIndexColumn(manifest->schema, definition),
            TableIndexIdentity(*manifest, definition), true);
        // Open only listed runs, without synthesizing missing coverage.
        index.OpenPersisted(ReadIndexManifest(slot), {});
        for (int x = 0; x < (committed ? 3 : 2); ++x) {
            std::uint64_t revision = 0U;
            assert(index.Covered({x, 0}, &revision) && revision == store.GetChunkVersion(x, 0));
        }
    }
}

// A COMMIT over two indexed tables stops before its directory decision, after
// it and while its members are installed, and once more in the first recovery.
void IndexedTablesCrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    for (const std::string staging : {"group-delta-", "group-spill-"}) {
        for (const auto& item : kIndexedGroupCases) {
            test::ScopedTempDir directory("chunkdb-indexed-group-crash");
            const auto point = staging + std::string(item.name);
            assert(CrashChild(executable, directory.path(), point.c_str()) == 86);
            for (const bool recovery_crashed : {false, true}) {
                if (recovery_crashed) assert(CrashChild(executable, directory.path(), "group-recovery") == 86);
                std::ostringstream findings;
                assert(VerifyDataDirectory(directory.path(), findings).errors == 0U);
                assert(findings.str().find("transaction_group_pending") != std::string::npos);
            }
            {
                TableFixture fixture(directory.path());
                for (const auto* table : kGroupTables)
                    CheckRecoveredCommit(fixture, directory.path(), table, item.committed);
                assert((fixture.Run("SHOW STATUS").find("$3\r\ntxn\r\n:1\r\n") != std::string::npos) == item.committed);
            }
            std::ostringstream repaired;
            assert(VerifyDataDirectory(directory.path(), repaired).errors == 0U);
            assert(repaired.str().find("transaction_group_pending") == std::string::npos);
        }
    }
}

void IndexedCommitCrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    for (const std::string_view point : {"indexed-partial", "indexed-spill-before", "indexed-spill-synced",
             "indexed-published", "indexed-checkpoint", "indexed-images"}) {
        test::ScopedTempDir directory("chunkdb-indexed-commit-crash");
        const auto root = directory.path() / "tables" / "t";
        assert(CrashChild(executable, directory.path(), point.data()) == 86);
        const bool committed = point != "indexed-partial" && point != "indexed-spill-before";
        const bool checkpoint = point == "indexed-checkpoint" || point == "indexed-images";
        // Inspect the actual crash cut before any writer can repair it.
        std::ostringstream findings;
        assert(VerifyDataDirectory(directory.path(), findings).errors == 0U);
        if (!checkpoint) {
            const auto* pending = committed ? "txn_commit_cleanup_pending" : "txn_rollback_pending";
            assert(findings.str().find(pending) != std::string::npos);
        }
        std::vector<std::filesystem::path> unlisted;
        if (point.starts_with("indexed-spill-")) {
            for (const auto* id : {"1", "2", "3"}) {
                const auto slot = root / "indexes" / id;
                const auto manifest = ReadIndexManifest(slot);
                assert(manifest.runs.size() == 1U);
                unlisted.push_back(SecondaryIndex::RunPath(slot, manifest.generation + 1U));
                assert(std::filesystem::exists(unlisted.back()));
            }
        }
        if (point == "indexed-images") {
            // Both images and the retained deletion have replaced their WALs.
            // Lose one run, corrupt another and damage the third manifest.
            const auto indexes = root / "indexes";
            const auto run = [&](const auto& slot) {
                const auto manifest = ReadIndexManifest(slot);
                assert(!manifest.runs.empty());
                return SecondaryIndex::RunPath(slot, manifest.runs.front().generation);
            };
            assert(std::filesystem::remove(run(indexes / "1")));
            FlipByte(run(indexes / "2"), 0U);
            FlipByte(SecondaryIndex::ManifestPath(indexes / "3"), 0U);
            std::ostringstream damaged;
            assert(VerifyDataDirectory(directory.path(), damaged).errors == 3U);
            assert(damaged.str().find("secondary_index_invalid") != std::string::npos);
            assert(CrashChild(executable, directory.path(), "indexed-rebuild") == 86);
            assert(ReadIndexManifest(indexes / "1").state == IndexState::kBuilding);
        }
        {
            TableFixture fixture(directory.path());
            for (const auto& file : unlisted) assert(!std::filesystem::exists(file));
            CheckRecoveredCommit(fixture, directory.path(), "t", committed);
        }
        std::ostringstream repaired;
        assert(VerifyDataDirectory(directory.path(), repaired).errors == 0U);
    }
}

void TableIndexDirectoryCrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    for (const std::string_view point : {"index-directory-create", "index-directory-drop", "index-directory-retire-unsynced"}) {
        const bool creating = point == "index-directory-create";
        const bool unsynced = point == "index-directory-retire-unsynced";
        test::ScopedTempDir directory("chunkdb-index-directory-crash");
        // The child writes a backup beside the catalog before arming the restore failpoint.
        const auto data = std::filesystem::canonical(directory.path()) / "data";
        assert(CrashChild(executable, data, point.data()) == 86);
        const auto root = data / "tables" / (creating ? "fork" : "t");
        assert(!std::filesystem::exists(root / "indexes" / "1"));
        const auto private_paths = Files(root / "indexes");
        assert(private_paths.size() == 1U);
        assert(private_paths.front().string().ends_with(creating ? "-creating" : "-removing"));
        bool synced_before_removal = false;
        if (unsynced) {
            const auto indexes = std::filesystem::weakly_canonical(root / "indexes");
            const auto owner = indexes / private_paths.front() / kIndexOwnerFile;
            assert(std::filesystem::exists(owner));
            SetDirectorySyncObserverForTests([&, indexes, owner](const auto& synced) {
                if (synced == indexes && std::filesystem::exists(owner)) synced_before_removal = true;
            });
        }
        TableFixture fixture(data);
        SetDirectorySyncObserverForTests({});
        if (unsynced) assert(synced_before_removal);
        if (!creating) {
            assert(fixture.catalog->Require("t")->Info().indexes.empty());
            assert(fixture.Run("CREATE INDEX by_n ON t (n)") == "+OK\r\n");
        }
        const auto lease = fixture.catalog->Require(creating ? "fork" : "t")->Acquire();
        assert(lease && ReadStoreManifest(root)->indexes.front().id == 1U);
        assert(Files(root / "indexes") == std::vector<std::filesystem::path>{"1"});
        (void)CheckTableRun(root, lease->store(), {{0, 0}}, {7U});
    }
}

constexpr std::string_view kBeforeIndexDecision = "CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_BEFORE_DEFINITION_ONCE";
constexpr std::string_view kBeforeChangeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE";
constexpr std::string_view kAfterChangeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE";
constexpr std::string_view kBeforeIndexSync = "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_BEFORE_SYNC_ONCE";
constexpr std::string_view kAfterIndexSync = "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_AFTER_SYNC_ONCE";

CatalogConfig MemberConfig(const std::filesystem::path& root) {
    CatalogConfig config;
    config.data_dir = root;
    config.replication = std::make_shared<const ReplicationOptions>();
    return config;
}

// The only voter of a group decides alone.
void ServeAlone(const std::shared_ptr<TableCatalog>& catalog) {
    const auto& group = *catalog->replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
}

// The change on the leader, after a write that nothing made durable.
int IndexLeaderCrashChild(const std::filesystem::path& root, bool drop, const char* point) {
    const auto catalog = std::make_shared<TableCatalog>(MemberConfig(root));
    ServeAlone(catalog);
    Session s(catalog);
    auto& writes = *catalog->replication_group()->writes;
    const auto change = [&](const std::function<void(TableCatalog&)>& run) {
        writes.ChangeDefinition(writes.ServingTerm(), [&] { run(*catalog); });
    };
    if (drop) change(CreateMemberIndex);
    (void)replication_test::Revision(s.Run("SET BLOCK 0 0 IN t n = 7"));
    const txn_test::ScopedEnv crash(point, "1");
    change(drop ? DropMemberIndex : CreateMemberIndex);
    return 3;
}

// The same on B, where the change follows the log.
int IndexFollowerCrashChild(const std::filesystem::path& out, bool drop, const char* point) {
    Cluster group(3U, 0U, kIndexedSeed);
    group.Elect(0U, 1U);
    if (drop) ChangeIndexes(group, CreateMemberIndex);
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    Session s(group.catalogs[0]);
    (void)replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 7"));
    ChangeIndexes(group, drop ? DropMemberIndex : CreateMemberIndex);
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    std::ofstream(out) << group.Path(1U).string();
    const txn_test::ScopedEnv crash(point, "1");
    group.Drain(1U);
    return 3;
}

// The index is complete or absent, and the write before the change is there.
void ExpectMemberIndex(const std::shared_ptr<TableCatalog>& catalog, const std::filesystem::path& root, bool present) {
    assert(catalog->Require("t")->Info().indexes.size() == (present ? 1U : 0U));
    if (present) {
        assert(LookupSeven(catalog).starts_with("%3\r\n$4\r\nrows\r\n*1\r\n"));
    } else {
        assert(Files(root / "tables" / "t" / "indexes").empty());
        Session s(catalog);
        replication_test::Expect(s.Run("GET BLOCK 0 0 FROM t"), replication_test::Row(7U));
    }
}

void ExpectCleanMember(const std::filesystem::path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) replication_test::Expect(report.str(), "a clean directory");
}

void ReplicatedIndexCrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    const auto crash = [&](const char* role, const std::filesystem::path& path, bool drop, std::string_view point) {
        test::ChildProcess child(std::filesystem::absolute(executable).string(),
            {"--replicated-crash", role, path.string(), drop ? "drop" : "create", std::string(point)});
        if (const auto code = child.Wait(); code != 86)
            replication_test::Expect(std::string(point) + " exited " + std::to_string(code) + '\n' + child.Output(), "86");
    };
    Cluster alone(1U, 0U, kIndexedSeed);
    alone.catalogs[0].reset();
    const test::ScopedTempDir temp("chunkdb-index-replicated-crash");
    for (const bool drop : {false, true}) {
        for (const auto point : {kBeforeIndexDecision, kBeforeChangeMarker, kAfterChangeMarker, kBeforeIndexSync, kAfterIndexSync}) {
            // A drop has no cut of an index build.
            if (drop && point == kBeforeIndexDecision) continue;
            const bool began = point != kBeforeIndexDecision && point != kBeforeChangeMarker;
            const auto leader = temp.path() / "leader";
            std::filesystem::remove_all(leader);
            replication_test::CopyDirectory(alone.Path(0U), leader);
            crash("leader", leader, drop, point);
            {
                const auto catalog = std::make_shared<TableCatalog>(MemberConfig(leader));
                if (began) ExpectMemberIndex(catalog, leader, !drop);
                // Its next term keeps the entry, if there is one.
                ServeAlone(catalog);
                ExpectMemberIndex(catalog, leader, point != kBeforeIndexDecision && !drop);
            }
            ExpectCleanMember(leader);

            const auto out = temp.path() / "directory";
            crash("follower", out, drop, point);
            std::string line;
            {
                std::ifstream input(out);
                std::getline(input, line);
            }
            const std::filesystem::path follower(line);
            for (unsigned int i = 0U; i < 2U; ++i) {
                {
                    const auto catalog = std::make_shared<TableCatalog>(MemberConfig(follower));
                    ExpectMemberIndex(catalog, follower, began != drop);
                }
                ExpectCleanMember(follower);
            }
            std::filesystem::remove_all(follower.parent_path());
        }
    }
}

void TableManifestCrashBoundaries(const char* executable) {
    if (!kFailpointsCompiled) return;
    for (const auto* point : {"before-sync-create", "after-sync-create", "before-sync-drop", "after-sync-drop"}) {
        test::ScopedTempDir directory("chunkdb-index-ddl-crash");
        assert(CrashChild(executable, directory.path(), point) == 86);
        const auto marked = ReadCatalogRevision(directory.path());
        assert(marked && marked->in_progress);
        const auto root = directory.path() / "tables" / "t";
        const auto index_dir = root / "indexes" / "1";
        // Even the post-sync failpoint runs before DROP can remove runs.
        assert(std::filesystem::exists(SecondaryIndex::ManifestPath(index_dir)));
        const bool dropping = std::string_view(point).ends_with("drop");
        bool synced_before_cleanup = false;
        if (dropping) SetDirectorySyncObserverForTests([&](const auto& synced) {
            if (synced == std::filesystem::weakly_canonical(root) &&
                std::filesystem::exists(SecondaryIndex::ManifestPath(index_dir)))
                synced_before_cleanup = true;
        });
        TableFixture fixture(directory.path());
        SetDirectorySyncObserverForTests({});
        const auto table = fixture.catalog->Require("t");
        if (dropping) {
            assert(synced_before_cleanup);
            assert(table->Info().indexes.empty());
            assert(!std::filesystem::exists(index_dir));
        } else {
            const auto lease = table->Acquire();
            assert(lease);
            (void)CheckTableRun(root, lease->store(), {{0, 0}}, {7U});
        }
        const auto after = StoreIdHex(marked->epoch) + " " + std::to_string(marked->revision);
        assert(fixture.Run("WATCH CATALOG AFTER " + after).starts_with("%2\r\n"));
        const auto resync = fixture.session.catalog_watch->Next();
        assert(resync && resync->bytes->starts_with(">5\r\n$6\r\nresync\r\n"));
        const auto snapshot = fixture.session.catalog_watch->Next();
        assert(snapshot && (snapshot->bytes->find("$7\r\nindexes\r\n") != std::string::npos) == !dropping);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--crash") {
        const std::string_view point(argv[3]);
        if (point == "table-build" || point == "table-checkpoint") return TableCrashChildBody(argv[2], point == "table-build");
        if (point == "prefix-building" || point == "prefix-published")
            return PrefixBuildCrashChild(argv[2], point == "prefix-published");
        if (point.starts_with("spill-") || point.starts_with("prefix-spill-"))
            return TableSpillCrashChild(argv[2], point);
        if (point.starts_with("indexed-")) return IndexedCommitCrashChild(argv[2], point);
        if (point.starts_with("group-")) return IndexedTablesCrashChild(argv[2], point);
        if (point.starts_with("index-directory-"))
            return TableIndexDirectoryCrashChild(argv[2], point);
        if (point.starts_with("online-build-"))
            return OnlineBuildCrashChild(argv[2], point);
        if (point.starts_with("before-sync-") || point.starts_with("after-sync-"))
            return TableManifestCrashChild(argv[2], point);
        return CrashChildBody(argv[2], argv[3]);
    }
    if (argc == 6 && std::string_view(argv[1]) == "--replicated-crash") {
        const auto child = std::string_view(argv[2]) == "leader" ? IndexLeaderCrashChild : IndexFollowerCrashChild;
        return child(argv[3], std::string_view(argv[4]) == "drop", argv[5]);
    }
    if (argc == 2 && std::string_view(argv[1]) == "--replicated-crash-boundaries") {
        ReplicatedIndexCrashBoundaries(argv[0]);
        return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--crash-boundaries") {
        CrashBoundaries(argv[0]);
        TableCrashBoundaries(argv[0]);
        PrefixBuildCrashBoundaries(argv[0]);
        TableSpillCrashBoundaries(argv[0]);
        IndexedCommitCrashBoundaries(argv[0]);
        IndexedTablesCrashBoundaries(argv[0]);
        TableIndexDirectoryCrashBoundaries(argv[0]);
        TableManifestCrashBoundaries(argv[0]);
        OnlineBuildCrashBoundaries(argv[0]);
        return 0;
    }

    if (argc != 1 && (argc != 3 || std::string_view(argv[1]) != "--group")) {
        std::fputs("expected --group <name>\n", stderr);
        return 2;
    }
    const bool all = argc == 1;
    const std::string_view group = all ? "" : argv[2];
    bool ran = false;
    const auto run = [&](const char* name, auto test) {
        ran = true;
        std::fprintf(stderr, "RUN %s\n", name);
        std::fflush(stderr);
        const auto started = std::chrono::steady_clock::now();
        test();
        const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - started);
        std::fprintf(stderr, "PASS %s (%.3f s)\n", name, elapsed.count());
        std::fflush(stderr);
    };
    if (all || group == "component") {
        run("KeysKeepValueOrder", KeysKeepValueOrder);
        run("IndexEntriesSortByKeyCoordAndBlock", IndexEntriesSortByKeyCoordAndBlock);
        run("EntriesSkipNullNanAndAbsentBlocks", EntriesSkipNullNanAndAbsentBlocks);
        run("ManifestRoundTripAndDamage", ManifestRoundTripAndDamage);
        run("MalformedRunNamesDoNotReserveGenerations", MalformedRunNamesDoNotReserveGenerations);
        run("PrivateBuildChecksCancellationDuringMerge", PrivateBuildChecksCancellationDuringMerge);
        run("PrefixBuildBorrowsChunkInBatches", PrefixBuildBorrowsChunkInBatches);
        run("RemovedEntriesFollowSnapshots", RemovedEntriesFollowSnapshots);
        run("ReinsertedEntriesVerifyAcrossSnapshots", ReinsertedEntriesVerifyAcrossSnapshots);
        run("ReadOnlyRunsSurviveWriterMerge", ReadOnlyRunsSurviveWriterMerge);
        run("ReadOnlyRunReservesCoverageBeforeAllocation", ReadOnlyRunReservesCoverageBeforeAllocation);
        run("FailedPublicationFailsClosed", FailedPublicationFailsClosed);
        run("TransientManifestReplacement", TransientManifestReplacement);
    }
    if (all || group == "layers_2d") {
        run("LayersFollowChunkState (2D)", [] { LayersFollowChunkState(2U); });
    }
    if (all || group == "layers_3d") {
        run("LayersFollowChunkState (3D)", [] { LayersFollowChunkState(3U); });
    }
    if (all || group == "lookup") {
        run("IndexedLookupDamageAndRecovery", IndexedLookupDamageAndRecovery);
        run("IndexedLookupCandidateBounds", IndexedLookupCandidateBounds);
        run("IndexedLookupTransientOpenFailure", IndexedLookupTransientOpenFailure);
        run("IndexedLookupConcurrentPublication", IndexedLookupConcurrentPublication);
        run("IndexedLookupChunkReadBound", IndexedLookupChunkReadBound);
    }
    if (all || group == "read_only") {
        run("ReadOnlySecondaryIndexRefreshAndRefusal", ReadOnlySecondaryIndexRefreshAndRefusal);
        run("ReadOnlyIndexWaitsForManifestRecovery", ReadOnlyIndexWaitsForManifestRecovery);
        run("ReadOnlyIndexWaitsForSpillMergeRecovery", ReadOnlyIndexWaitsForSpillMergeRecovery);
        run("ReadOnlyIndexRecheckWhileWriterIsPublishing", ReadOnlyIndexRecheckWhileWriterIsPublishing);
    }
    if (all || group == "read_only_cache") {
        run("ReadOnlyIndexCacheAdmitsAndEvictsAcrossTables", ReadOnlyIndexCacheAdmitsAndEvictsAcrossTables);
    }
    if (all || group == "writes") {
        run("UpgradePreservesForeignIndexDirectories", UpgradePreservesForeignIndexDirectories);
        run("DamagedIndexOwnerRebuildsInAnotherLocation", DamagedIndexOwnerRebuildsInAnotherLocation);
        run("VerifyRejectsMissingCheckpointCoverage", VerifyRejectsMissingCheckpointCoverage);
        run("VerifyRejectsMissingTombstoneCoverage", VerifyRejectsMissingTombstoneCoverage);
        run("VerificationSkipsWalOnlyReplacements", VerificationSkipsWalOnlyReplacements);
        run("FlushKeepsUntouchedCoverageGeneration", FlushKeepsUntouchedCoverageGeneration);
        run("RejectMalformedRunExtents", RejectMalformedRunExtents);
        run("TableWritesAndRecovery", TableWritesAndRecovery);
        run("PrefixIndexMaintenance", PrefixIndexMaintenance);
        run("NullablePrefixIndexStagesOnlyStoredValues", NullablePrefixIndexStagesOnlyStoredValues);
        run("RecoverNoncanonicalPrefixKey", RecoverNoncanonicalPrefixKey);
        run("IndexedWritesReserveBeforeEncoding", IndexedWritesReserveBeforeEncoding);
        run("ChunkBlockBatchesMaintainIndexes", ChunkBlockBatchesMaintainIndexes);
        run("InlineCheckpointUsesMutationIndexSelection", InlineCheckpointUsesMutationIndexSelection);
        run("IndexedWritersAdmitBeforeTakingChunkLocks", IndexedWritersAdmitBeforeTakingChunkLocks);
        run("RecoverFailedIndexCheckpoint", RecoverFailedIndexCheckpoint);
        run("IndexDdlReportsCommittedWhenReopenFails", IndexDdlReportsCommittedWhenReopenFails);
        run("TableStatsCountOwnedIndexFiles", TableStatsCountOwnedIndexFiles);
        run("InlineEvictionKeepsIndexedWalForMaintenance", InlineEvictionKeepsIndexedWalForMaintenance);
        run("ForegroundRelaxedPolicyStillCompactsEvictedIndexedWal", ForegroundRelaxedPolicyStillCompactsEvictedIndexedWal);
        run("BackupKeepsDefinitionsAndRestoreRebuildsRuns", BackupKeepsDefinitionsAndRestoreRebuildsRuns);
    }
    if (all || group == "spill") {
        run("SpillRunStreamsSortedEntries", SpillRunStreamsSortedEntries);
    }
    if (all || group == "online") {
        run("OnlineIndexBuildCapturesWrites", OnlineIndexBuildCapturesWrites);
        run("DropCancelsOnlineIndexBuild", DropCancelsOnlineIndexBuild);
        run("DropCancelsColdIndexLoad", DropCancelsColdIndexLoad);
        run("OnlineIndexBuildCaptureLimits", OnlineIndexBuildCaptureLimits);
        run("OnlineIndexBuildSurvivesNoFailedMerge", OnlineIndexBuildSurvivesNoFailedMerge);
        run("OnlineIndexBuildDrainsInFlightCheckpoint", OnlineIndexBuildDrainsInFlightCheckpoint);
        run("CatalogHealthDuringIndexBuild", CatalogHealthDuringIndexBuild);
        run("OnlineIndexBuildFencesFailedMaintenanceRestart", OnlineIndexBuildFencesFailedMaintenanceRestart);
        run("IndexBuildPreservesForeignWorkspace", IndexBuildPreservesForeignWorkspace);
        run("OnlineIndexBuildKeepsTransactionSnapshot", OnlineIndexBuildKeepsTransactionSnapshot);
        run("RecoverUncertainOnlineIndexDefinition", RecoverUncertainOnlineIndexDefinition);
    }
    if (all || group == "prepared") {
        run("APreparedIndexWaitsForItsPublication", APreparedIndexWaitsForItsPublication);
        run("BuildsShareOneCaptureBudget", BuildsShareOneCaptureBudget);
        run("ADiscardedIndexLeavesNothing", ADiscardedIndexLeavesNothing);
        run("APauseForACaptureHoldsBackTheLog", APauseForACaptureHoldsBackTheLog);
    }
    if (all || group == "replicated") {
        run("MembersPublishAnIndexFromTheLog", MembersPublishAnIndexFromTheLog);
        run("AMemberReplacesAnUnusablePreparation", AMemberReplacesAnUnusablePreparation);
        run("AChangeStopsAPreparationOfItsTable", AChangeStopsAPreparationOfItsTable);
        run("AnIndexKeepsItsTableUnderANewName", AnIndexKeepsItsTableUnderANewName);
        run("AnInstallationStopsAPreparation", AnInstallationStopsAPreparation);
        run("AnInstallationStopsAnIndexFromTheLog", AnInstallationStopsAnIndexFromTheLog);
        run("AChangeStoppedInVainIsMadeAgain", AChangeStoppedInVainIsMadeAgain);
        run("AStoppedMemberLeavesTheChangeToItsRestart", AStoppedMemberLeavesTheChangeToItsRestart);
    }
    if (!ran) {
        std::fprintf(stderr, "unknown test group: %s\n", argv[2]);
        return 2;
    }
}
