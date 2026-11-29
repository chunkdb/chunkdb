#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include "chunkdb/chunk_columns.hpp"
#include "chunkdb/engine.hpp"
#include "test_utils.hpp"
#include "typed_chunk_form.hpp"

namespace allocation {
std::atomic<bool> deny_large{false};
thread_local chunkdb::RegularChunkMutex* observe_wide_decode = nullptr;
thread_local bool saw_wide_decode = false;
thread_local bool decoded_under_lock = false;
}

// Keep replacement allocation and deallocation as one opaque matched family.
#if defined(__GNUC__)
__attribute__((noinline))
#endif
void* operator new(std::size_t size) {
    if (size >= 65536U) {
        if (allocation::deny_large.load(std::memory_order_relaxed)) throw std::bad_alloc();
        if (auto* mutex = allocation::observe_wide_decode) {
            allocation::saw_wide_decode = true;
            if (mutex->try_lock()) mutex->unlock();
            else allocation::decoded_under_lock = true;
        }
    }
    auto* memory = std::malloc(size == 0U ? 1U : size);
    if (memory == nullptr) throw std::bad_alloc();
    return memory;
}
#if defined(__GNUC__)
__attribute__((noinline))
#endif
void operator delete(void* pointer) noexcept { std::free(pointer); }
void* operator new[](std::size_t size) { return ::operator new(size); }
void operator delete[](void* pointer) noexcept { ::operator delete(pointer); }
void operator delete(void* pointer, std::size_t) noexcept { ::operator delete(pointer); }
void operator delete[](void* pointer, std::size_t) noexcept { ::operator delete(pointer); }

#include "aligned_allocation_replacement.hpp"

namespace chunkdb {
struct FeatureActivationTestAccess {
    static auto Resident(ChunkStore& store) { return store.GetOrLoadRegularChunk({0, 0}); }
};
}

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;

Column Col(std::uint32_t id, std::string name, ColumnKind kind, std::uint32_t width, bool nullable = false) {
    Column column;
    column.id = id; column.name = std::move(name); column.type = {kind, width}; column.nullable = nullable;
    return column;
}
TableSchema Schema(std::vector<Column> columns) {
    TableSchema schema;
    schema.columns = std::move(columns);
    for (const auto& column : schema.columns) schema.next_column_id = column.id + 1U;
    return schema;
}
ChunkState Empty(const Geometry& geometry) {
    ChunkState state;
    state.payload.resize(geometry.ChunkPayloadBytes(), 0U);
    state.presence_bitmap.resize((geometry.ChunkBlockCount() + 7U) / 8U, 0U);
    state.chunk_columns = geometry.default_chunk_columns();
    return state;
}

template <typename Call> void Invalid(Call call) {
    bool refused = false;
    try { call(); } catch (const std::invalid_argument&) { refused = true; }
    assert(refused);
}

void ExactSharedPlans() {
    GeometryConfig config;
    config.chunk_width_blocks = 9U; config.chunk_height_blocks = 1U;
    const auto blocks = Schema({Col(1U, "small", ColumnKind::kUnsigned, 3U, true),
        Col(2U, "wide", ColumnKind::kUnsigned, 9U), Col(3U, "text", ColumnKind::kText, 64U, true)});
    config.block_bits = FixedBitsPerBlock(blocks);
    const Geometry geometry(config, blocks,
        Schema({Col(4U, "owner", ColumnKind::kUnsigned, 16U), Col(5U, "tag", ColumnKind::kText, 128U, true)}));
    auto state = Empty(geometry);
    state.written = true; state.version = 31U; state.commit_time_ms = 47U;
    state.presence_bitmap = {1U, 1U};
    state.vars.Assign({3U, 0U}, Bytes{'a', 0U, 'b'});
    state.vars.Assign({3U, 8U}, Bytes{});
    state.chunk_columns = std::make_shared<const ChunkColumnState>(EncodeChunkColumns(geometry.chunk_schema(),
        {std::uint64_t{17U}, std::string("metadata")}));
    for (const auto& projection : {std::vector<std::size_t>{}, {0U}, {2U}, {2U, 1U, 0U}}) {
        const auto size = SectionedChunkStateBytes(geometry, state, kVarMaxChunkBytesLimit, projection);
        for (const bool private_state : {false, true}) {
            const auto encoded = EncodeSectionedChunkState(geometry, state, kVarMaxChunkBytesLimit, projection, private_state, size);
            assert(encoded.size() == size);
            Invalid([&] { (void)EncodeSectionedChunkState(geometry, state, kVarMaxChunkBytesLimit, projection, private_state, size - 1U); });
        }
    }
    auto broken = state;
    broken.payload.pop_back();
    Invalid([&] { (void)SectionedChunkStateBytes(geometry, broken, kVarMaxChunkBytesLimit); });
    Invalid([&] { (void)EncodeSectionedChunkState(geometry, broken, kVarMaxChunkBytesLimit); });
    Invalid([&] { (void)SectionedChunkStateBytes(geometry, state, 1U); });
}

void RefusalPrecedesBodyAllocation() {
    GeometryConfig config;
    config.chunk_width_blocks = 1024U; config.chunk_height_blocks = 1024U; config.block_bits = 8U;
    const Geometry geometry(config);
    const auto state = Empty(geometry);
    allocation::deny_large.store(true, std::memory_order_relaxed);
    const auto size = SectionedChunkStateBytes(geometry, state, kVarMaxChunkBytesLimit);
    assert(size > 1024U * 1024U);
    Invalid([&] { (void)EncodeSectionedChunkState(geometry, state, kVarMaxChunkBytesLimit, {}, false, 1024U); });
    allocation::deny_large.store(false, std::memory_order_relaxed);
}

void FullAreaPageSkipsTheRejectedFormAllocation() {
    test::ScopedTempDir dir("chunkdb-area-refused-form-allocation");
    CatalogConfig config;
    config.data_dir = dir.path();
    config.query_limits.max_area_response_bytes = 72000U;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3").starts_with("%"));
    assert(engine.Execute(session, "CREATE TABLE t (v u8, blob bytes(60000) NULL) CHUNK 256 x 32") == "+OK\r\n");
    assert(engine.Execute(session, "SET BLOCK 0 0 IN t v=1").starts_with(":"));
    const std::array<std::optional<std::string>, 1> parameters{std::string(60000U, 'x')};
    assert(engine.Execute(session, "SET BLOCK 256 0 IN t v=2, blob=$1", parameters).starts_with(":"));
    const auto first_page = engine.Execute(session, "GET AREA 0 0 TO 1 0 FROM t LIMIT 1");
    assert(first_page.size() < 65536U && first_page.ends_with("$4\r\nmore\r\n#t\r\n$5\r\nafter\r\n*2\r\n:0\r\n:0\r\n"));
    const auto second_page = engine.Execute(session, "GET AREA 0 0 TO 1 0 FROM t LIMIT 2 AFTER 0 0");
    assert(second_page.starts_with("%") && second_page.size() >= 65536U);
    assert(engine.Execute(session, "GET AREA 0 0 TO 1 0 FROM t").starts_with("-ERR OUT_OF_RANGE "));

    // Each captured section is below 64 KiB. Only assembling the second form
    // requires a contiguous allocation at or above that threshold.
    allocation::deny_large.store(true, std::memory_order_relaxed);
    const auto denied = engine.Execute(session, "GET CHUNK 1 0 FROM t");
    const auto page = engine.Execute(session, "GET AREA 0 0 TO 1 0 FROM t LIMIT 2");
    allocation::deny_large.store(false, std::memory_order_relaxed);
    assert(denied.starts_with("-ERR INTERNAL "));
    assert(page == first_page);
}

void WideBlockDecodesAfterReleasingTheChunkLock() {
    test::ScopedTempDir dir("chunkdb-wide-block-decode-lock");
    StoreConfig config;
    config.data_dir = dir.path();
    config.geometry.chunk_width_blocks = 2U;
    config.geometry.chunk_height_blocks = 1U;
    config.geometry.block_bits = kMaxFixedBitsPerBlock;
    config.background_maintenance = false;
    ChunkStore store(config);
    const auto digits = std::string("1") + std::string(kMaxFixedBitsPerBlock - 2U, '0') + "1";
    store.SetBlockBits(1, 0, digits);
    const auto resident = FeatureActivationTestAccess::Resident(store);
    const auto check = [&](const auto& read) {
        allocation::saw_wide_decode = false;
        allocation::decoded_under_lock = false;
        allocation::observe_wide_decode = &resident->mutex;
        const auto values = read();
        allocation::observe_wide_decode = nullptr;
        assert(allocation::saw_wide_decode && !allocation::decoded_under_lock);
        assert(values && values->size() == 1U && std::get<BitsValue>(values->front()).digits == digits);
    };
    check([&] { return store.GetBlock(1, 0); });
    const auto version = store.GetChunkVersion(0, 0);
    check([&] {
        auto result = store.GetBlockWithVersion(1, 0);
        assert(result.version == version);
        return std::move(result.values);
    });
    const auto snapshot = store.BeginTxnSnapshot(std::chrono::seconds(10));
    store.SetBlockBits(1, 0, std::string(kMaxFixedBitsPerBlock, '0'));
    check([&] {
        auto result = store.GetBlockWithVersionAt(*snapshot, 1, 0);
        assert(result.version == version);
        return std::move(result.values);
    });
}
}  // namespace

int main() {
    allocation::deny_large.store(true);
    assert(aligned_allocation_test::Refused(65536U));
    allocation::deny_large.store(false);
    aligned_allocation_test::Succeeds(65536U);
    ExactSharedPlans();
    RefusalPrecedesBodyAllocation();
    FullAreaPageSkipsTheRejectedFormAllocation();
    WideBlockDecodesAfterReleasingTheChunkLock();
}
