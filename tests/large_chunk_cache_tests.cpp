#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <utility>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "test_utils.hpp"

namespace chunkdb {
struct LargeChunkCacheTestAccess {
    struct Resident {
        std::shared_ptr<const void> large{};
        std::shared_ptr<const void> regular{};
        std::size_t large_buckets = 0U;
        std::size_t regular_buckets = 0U;
    };

    static Resident Pin(const ChunkStore& store, const ChunkCoord& key) {
        std::lock_guard lock(store.large_chunks_mutex_);
        const auto& registry = store.large_chunks_;
        const auto large = registry.find(store.geometry_.ChunkToLarge(key));
        assert(large != registry.end() && registry.bucket_count() >= 2U * registry.size());
        std::lock_guard container(large->second->mutex);
        const auto& regular = large->second->chunks;
        const auto chunk = regular.find(key);
        assert(chunk != regular.end() && regular.bucket_count() >= 2U * regular.size());
        return {large->second, chunk->second, registry.bucket_count(), regular.bucket_count()};
    }

    static void CheckOuterLocked(const ChunkStore& store) {
        const std::unique_lock lock(store.large_chunks_mutex_, std::try_to_lock);
        assert(!lock.owns_lock());
    }

    static void CheckInnerLocked(const ChunkStore& store, const LargeChunkCoord& key) {
        const std::unique_lock lock(store.large_chunks_mutex_, std::try_to_lock);
        assert(lock.owns_lock());
        const auto large = store.large_chunks_.find(key);
        assert(large != store.large_chunks_.end());
        const std::unique_lock container(large->second->mutex, std::try_to_lock);
        assert(!container.owns_lock());
    }

    static auto PinContainer(const ChunkStore& store, const LargeChunkCoord& key) {
        std::lock_guard lock(store.large_chunks_mutex_);
        const auto found = store.large_chunks_.find(key);
        assert(found != store.large_chunks_.end());
        return found->second;
    }

    static auto HoldWakeMutex(ChunkStore& store) { return std::unique_lock(store.cache_lock_wait_.mutex); }

    static void SetCacheLockHook(ChunkStore& store, const CacheLockTestHook* hook) {
        store.cache_lock_wait_.test_hook.store(hook, std::memory_order_release);
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;

class PausedRead {
  public:
    PausedRead(ChunkStore& store, CachePausePoint point, ChunkCoord input = {}, ChunkCoord pause_key = {})
        : store_(store), point_(point) {
        store_.ArmCachePauseForTests(point_, pause_key);
        result_ = std::async(std::launch::async, [&store, input] { return store.ReadChunkState(input); });
    }
    ~PausedRead() { Release(); if (result_.valid()) result_.wait(); }
    void Wait() { assert(store_.WaitForCachePauseForTests(point_)); }
    void Release() { store_.ResumeCachePauseForTests(point_); }
    ChunkState Get() { Release(); return result_.get(); }
  private:
    ChunkStore& store_;
    CachePausePoint point_;
    std::future<ChunkState> result_;
};

struct ReleaseReads {
    std::array<PausedRead*, 3> reads;
    ~ReleaseReads() { for (auto* read : reads) read->Release(); }
};

StoreConfig Config(const std::filesystem::path& root, const std::shared_ptr<StoreResources>& resources) {
    StoreConfig config;
    config.data_dir = root;
    config.geometry = {.large_chunk_width_chunks = 1U, .large_chunk_height_chunks = 1U,
        .chunk_width_blocks = 1U, .chunk_height_blocks = 1U, .block_bits = 8U};
    config.resources = resources;
    config.max_loaded_chunks = 1U;
    config.background_maintenance = false;
    config.durability_mode = DurabilityMode::kRelaxed;
    return config;
}

void PointReadNotificationLeavesRegistryAvailable() {
    using namespace std::chrono_literals;
    test::ScopedTempDir temporary("point-read-cache-notification");
    auto config = Config(temporary.path(), nullptr);
    config.max_loaded_chunks = 2U;
    ChunkStore store(std::move(config));
    store.SetBlockBits(0, 0, "10000000");
    store.SetBlockBits(1, 0, "01000000");
    const auto container = LargeChunkCacheTestAccess::PinContainer(store, {0, 0});

    std::promise<void> owner_locked, release_owner, waiter_registered, owner_waking, reader_waking;
    const auto await = [](std::promise<void>& signal) {
        assert(signal.get_future().wait_for(5s) == std::future_status::ready);
    };
    std::atomic<unsigned> wake_calls{0U};
    const CacheLockTestHook hook = [&](CacheLockTestPoint point) {
        if (point == CacheLockTestPoint::kBeforeWait) waiter_registered.set_value();
        if (point == CacheLockTestPoint::kBeforeWake) {
            const auto call = wake_calls.fetch_add(1U);
            if (call == 0U) owner_waking.set_value();
            if (call == 1U) reader_waking.set_value();
        }
    };
    LargeChunkCacheTestAccess::SetCacheLockHook(store, &hook);
    auto registration = LargeChunkCacheTestAccess::HoldWakeMutex(store);

    auto owner = std::async(std::launch::async, [&] {
        std::lock_guard lock(container->mutex);
        owner_locked.set_value();
        release_owner.get_future().wait();
    });
    await(owner_locked);
    auto waiter = std::async(std::launch::async, [&] {
        const auto deadline = std::chrono::steady_clock::now() + 30s;
        const bool acquired = container->mutex.lock_wait(deadline, std::stop_token{});
        if (acquired) container->mutex.unlock();
        return acquired;
    });
    await(waiter_registered);
    release_owner.set_value();
    await(owner_waking);

    // A's native mutex is free, while the registered timed waiter cannot
    // recheck it. Keep the wake mutex held until B has had a chance to read.
    auto reader = std::async(std::launch::async, [&] { return store.GetBlockBits(0, 0); });
    await(reader_waking);
    auto neighbor = std::async(std::launch::async, [&] { return store.GetBlockBits(1, 0); });
    const bool neighbor_ready = neighbor.wait_for(5s) == std::future_status::ready;
    registration.unlock();

    owner.get();
    assert(waiter.get());
    assert(reader.get() == "10000000");
    assert(neighbor.get() == "01000000");
    LargeChunkCacheTestAccess::SetCacheLockHook(store, nullptr);
    assert(neighbor_ready);
}

void WarmPointReadFallsBackOnBusyContainer() {
    using namespace std::chrono_literals;
    test::ScopedTempDir temporary("point-read-container-busy");
    auto config = Config(temporary.path(), nullptr);
    config.max_loaded_chunks = 2U;
    ChunkStore store(std::move(config));
    store.SetBlockBits(0, 0, "10000000");
    store.SetBlockBits(1, 0, "01000000");
    const auto initial = LargeChunkCacheTestAccess::Pin(store, {0, 0});
    const auto before = store.RuntimeStats();
    const auto probes = store.ChunkFileProbeCountForTests();
    const auto container = LargeChunkCacheTestAccess::PinContainer(store, {0, 0});
    std::promise<void> failed_try_lock;
    auto fallback = failed_try_lock.get_future();
    const CacheLockTestHook hook = [&](CacheLockTestPoint point) {
        if (point == CacheLockTestPoint::kPointReadContainerBusy) failed_try_lock.set_value();
    };
    LargeChunkCacheTestAccess::SetCacheLockHook(store, &hook);

    std::unique_lock hold(container->mutex);
    auto reader = std::async(std::launch::async, [&] { return store.GetBlockBits(0, 0); });
    assert(fallback.wait_for(5s) == std::future_status::ready);
    auto neighbor = std::async(std::launch::async, [&] { return store.GetBlockBits(1, 0); });
    const bool neighbor_ready = neighbor.wait_for(5s) == std::future_status::ready;
    assert(reader.wait_for(0s) != std::future_status::ready);
    hold.unlock();

    assert(reader.get() == "10000000");
    assert(neighbor.get() == "01000000");
    LargeChunkCacheTestAccess::SetCacheLockHook(store, nullptr);
    assert(neighbor_ready);
    const auto after = LargeChunkCacheTestAccess::Pin(store, {0, 0});
    assert(after.regular == initial.regular && after.large == initial.large);
    assert(store.RuntimeStats().unique_loaded_chunks == before.unique_loaded_chunks);
    assert(store.ChunkFileProbeCountForTests() == probes);
}

void RegistriesGrowUnderCacheLocks() {
    test::ScopedTempDir temporary("large-container-registry-growth");
    auto config = Config(temporary.path(), nullptr);
    config.geometry.large_chunk_width_chunks = 8U;
    config.max_loaded_chunks = 64U;
    ChunkStore store(std::move(config));
    store.SetBlockBits(0, 0, "10100101");
    const auto initial = LargeChunkCacheTestAccess::Pin(store, {});

    PausedRead sibling(store, CachePausePoint::kColdChunkBeforeLoad, {1, 0}, {1, 0});
    sibling.Wait();
    LargeChunkCacheTestAccess::CheckInnerLocked(store, {});
    assert(!sibling.Get().written);
    const auto inner_grown = LargeChunkCacheTestAccess::Pin(store, {});
    assert(inner_grown.regular_buckets > initial.regular_buckets);
    assert(inner_grown.large_buckets == initial.large_buckets);
    assert(inner_grown.large == initial.large && inner_grown.regular == initial.regular);

    PausedRead another(store, CachePausePoint::kLargeChunkAfterReservation, {8, 0}, {1, 0});
    another.Wait();
    LargeChunkCacheTestAccess::CheckOuterLocked(store);
    assert(!another.Get().written);
    const auto outer_grown = LargeChunkCacheTestAccess::Pin(store, {});
    assert(outer_grown.large_buckets > initial.large_buckets);
    assert(outer_grown.large == initial.large && outer_grown.regular == initial.regular);
    assert(store.GetBlockBits(0, 0) == "10100101");
}

void SharedConstructionAndReply() {
    test::ScopedTempDir temporary("large-container-shared");
    std::shared_ptr<StoreResources> resources;
    {
        CatalogConfig config;
        config.data_dir = temporary.path();
        config.max_loaded_chunks = 1U;
        config.background_maintenance = false;
        auto catalog = std::make_shared<TableCatalog>(config);
        resources = catalog->resources();
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3").starts_with("%"));
        for (const auto name : {"a", "b", "c", "d"})
            assert(engine.Execute(session, "CREATE TABLE " + std::string(name) +
                " (n u8) CHUNK 1 x 1 LARGE 1 x 1") == "+OK\r\n");
        auto a = catalog->Require("a")->Acquire(), b = catalog->Require("b")->Acquire();
        auto c = catalog->Require("c")->Acquire(), d = catalog->Require("d")->Acquire();
        PausedRead first(a->store(), CachePausePoint::kLargeChunkAfterReservation); first.Wait();
        PausedRead second(b->store(), CachePausePoint::kLargeChunkAfterReservation); second.Wait();
        PausedRead third(c->store(), CachePausePoint::kLargeChunkAfterReservation); third.Wait();
        ReleaseReads release{{&first, &second, &third}};
        assert(resources->max_large_chunks() == 3U && resources->LargeChunkCount() == 3U);
        const auto before = d->store().CompletedRevision();
        assert(engine.Execute(session, "SET BLOCK 0 0 IN d n=7").starts_with(
            "-ERR BUSY reason=large_chunk_cache_full "));
        assert(d->store().CompletedRevision() == before && d->store().ApproxLoadedChunkCount() == 0U);
        assert(resources->LargeChunkRefusals() == 1U);
        const auto metrics = engine.Execute(session, "SHOW METRICS");
        assert(metrics.find("chunkdb_large_chunk_containers 3\n") != std::string::npos);
        assert(metrics.find("chunkdb_large_chunk_container_limit 3\n") != std::string::npos);
        assert(metrics.find("chunkdb_large_chunk_refusals_total 1\n") != std::string::npos);
        auto snapshot = d->store().BeginTxnSnapshot(std::chrono::minutes{1});
        ChunkState pending;
        pending.payload = {7U};
        pending.presence_bitmap = {1U};
        bool refused = false;
        try { (void)d->store().CommitTransaction(*snapshot, {}, {{{}, std::move(pending)}}); }
        catch (const ChunkCacheFullError&) { refused = true; }
        assert(refused && d->store().TxnRegisteredCountForTests() == 0U);
        assert(d->store().CompletedRevision() == before && d->store().ApproxLoadedChunkCount() == 0U);
        assert(d->store().ScanChunkIdentities(false, {}, 1U).entries.empty());
        assert(resources->LargeChunkRefusals() == 2U);
        // An unconditional whole-state SET CHUNK, here a first write, is an
        // ordinary write: it is refused before its version, coordinate and WAL.
        const auto whole = [] {
            ChunkState state;
            state.payload = {7U};
            state.presence_bitmap = {1U};
            return state;
        };
        refused = false;
        try { (void)d->store().WriteChunkState(ChunkCoord{}, whole(), std::nullopt); }
        catch (const ChunkCacheFullError&) { refused = true; }
        assert(refused && d->store().CompletedRevision() == before && d->store().ApproxLoadedChunkCount() == 0U);
        assert(!std::filesystem::exists(ChunkWalPath(d->store().data_dir(), d->store().geometry(), {})));
        assert(d->store().ScanChunkIdentities(false, {}, 1U).entries.empty());
        assert(resources->LargeChunkRefusals() == 3U);
        assert(!first.Get().written);
        // Existing container hits remain usable with every credit held.
        assert(engine.Execute(session, "GET CHUNK 0 0 FROM a") == "_\r\n");
        second.Release(); third.Release();
        assert(!second.Get().written && !third.Get().written);
        assert(!d->store().ReadChunkState(ChunkCoord{}).written);
        const auto retried = d->store().WriteChunkState(ChunkCoord{}, whole(), std::nullopt);
        assert(retried.ok && retried.version != 0U && d->store().ReadChunkState(ChunkCoord{}).written);
        assert(resources->LargeChunkCount() <= resources->max_large_chunks());
    }
    assert(resources->LargeChunkCount() == 0U);
}

void RetiredOwnerKeepsCredit() {
    test::ScopedTempDir temporary("large-container-retired");
    auto resources = std::make_shared<StoreResources>(1U, 16U);
    ChunkStore first(Config(temporary.path() / "a", resources));
    ChunkStore second(Config(temporary.path() / "b", resources));
    ChunkStore damaged(Config(temporary.path() / "bad", resources));
    ChunkStore last(Config(temporary.path() / "last", resources));
    PausedRead a(first, CachePausePoint::kLargeChunkAfterReservation); a.Wait();
    PausedRead b(second, CachePausePoint::kLargeChunkAfterReservation); b.Wait();
    const auto path = ChunkDataPath(damaged.data_dir(), damaged.geometry(), {});
    std::filesystem::create_directories(path.parent_path());
    { std::ofstream file(path, std::ios::binary); file << "damaged"; assert(file.good()); }
    PausedRead failed(damaged, CachePausePoint::kLargeChunkAfterRetirement); failed.Wait();
    ReleaseReads release{{&a, &b, &failed}};
    assert(resources->LargeChunkCount() == 3U && damaged.EvictionLargeChunkRingSizeForTests() == 0U);
    bool full = false;
    try { (void)last.ReadChunkState(ChunkCoord{}); }
    catch (const ChunkCacheFullError&) { full = true; }
    assert(full);
    bool rejected = false;
    try { (void)failed.Get(); }
    catch (const std::runtime_error&) { rejected = true; }
    assert(rejected && resources->LargeChunkCount() == 2U);
    assert(!last.ReadChunkState(ChunkCoord{}).written);
    a.Release(); b.Release();
    (void)a.Get(); (void)b.Get();
}

void AllocationRollback() {
    test::ScopedTempDir temporary("large-container-allocation");
    auto resources = std::make_shared<StoreResources>(1U, 16U);
    ChunkStore store(Config(temporary.path(), resources));
    const auto reject_read = [&](const char* name, const ChunkCoord& key) {
#ifdef _WIN32
        assert(_putenv_s(name, "1") == 0);
#else
        assert(setenv(name, "1", 1) == 0);
#endif
        bool rejected = false;
        try { (void)store.ReadChunkState(key); }
        catch (const std::bad_alloc&) { rejected = true; }
        assert(rejected);
    };
    for (const auto name : {"CHUNKDB_FAILPOINT_LARGE_CHUNK_AFTER_RESERVATION_ONCE",
                           "CHUNKDB_FAILPOINT_LARGE_CHUNK_BEFORE_RING_ONCE"}) {
        reject_read(name, {});
        assert(resources->LargeChunkCount() == 0U && store.ApproxLoadedChunkCount() == 0U);
        assert(store.EvictionLargeChunkRingSizeForTests() == 0U);
    }
    assert(!store.ReadChunkState(ChunkCoord{}).written && resources->LargeChunkCount() == 1U);
    const auto before = LargeChunkCacheTestAccess::Pin(store, {});
    reject_read("CHUNKDB_FAILPOINT_LARGE_CHUNK_BEFORE_RING_ONCE", {1, 0});
    const auto after = LargeChunkCacheTestAccess::Pin(store, {});
    assert(after.large_buckets > before.large_buckets && after.large == before.large && after.regular == before.regular);
    assert(resources->LargeChunkCount() == 1U && store.ApproxLoadedChunkCount() == 1U);
    assert(store.EvictionLargeChunkRingSizeForTests() == 1U && !store.IsChunkLoadedForTests(1, 0));
    bool overflow = false;
    try { StoreResources invalid(std::numeric_limits<std::size_t>::max(), 16U); }
    catch (const std::invalid_argument&) { overflow = true; }
    assert(overflow);
}

void CompactionAtCapacity() {
    test::ScopedTempDir temporary("large-container-compaction");
    CatalogConfig config;
    config.data_dir = temporary.path();
    config.max_loaded_chunks = 1U;
    config.background_maintenance = false;
    config.default_options.durability_mode = DurabilityMode::kRelaxed;
    ChunkState expected;
    std::uint64_t deleted = 0U, completed = 0U;
    {
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3").starts_with("%"));
        assert(engine.Execute(session,
            "CREATE TABLE t (n u8) CHUNK 1 x 1 LARGE 1 x 1 CHUNK COLUMNS (owner u8 REQUIRED)") == "+OK\r\n");
        assert(engine.Execute(session, "SET CHUNK 1 0 IN t META owner=7").starts_with(":"));
        assert(engine.Execute(session, "SET BLOCK 1 0 IN t n=9").starts_with(":"));
        const auto empty = engine.Execute(session, "SET CHUNK 0 0 IN t META owner=0");
        assert(empty.starts_with(":"));
        deleted = std::stoull(empty.substr(1U));
        auto lease = catalog->Require("t")->Acquire();
        lease->store().CheckpointForTests(0, 0);
        expected = lease->store().ReadChunkState(ChunkCoord{1, 0});
    }
    auto catalog = std::make_shared<TableCatalog>(config);
    auto resources = catalog->resources();
    {
        auto lease = catalog->Require("t")->Acquire();
        completed = *lease->store().CompletedRevision();
    }
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    // Names the step that fails and the container counts at that moment.
    const auto step = [&](const char* name, const auto& run) {
        try { run(); }
        catch (const std::exception& error) {
            std::cerr << "CompactionAtCapacity: " << name << " failed: " << error.what()
                      << " containers=" << resources->LargeChunkCount() << '/' << resources->max_large_chunks()
                      << " refusals=" << resources->LargeChunkRefusals()
                      << " loaded=" << resources->LoadedChunkCount() << std::endl;
            throw;
        }
    };
    assert(engine.Execute(session, "HELLO 3").starts_with("%"));
    for (const auto name : {"a", "b", "c"})
        assert(engine.Execute(session, "CREATE TABLE " + std::string(name) +
            " (n u8) CHUNK 1 x 1 LARGE 1 x 1") == "+OK\r\n");
    auto a = catalog->Require("a")->Acquire(), b = catalog->Require("b")->Acquire();
    auto c = catalog->Require("c")->Acquire();
    PausedRead first(a->store(), CachePausePoint::kLargeChunkAfterReservation); first.Wait();
    PausedRead second(b->store(), CachePausePoint::kLargeChunkAfterReservation); second.Wait();
    PausedRead third(c->store(), CachePausePoint::kLargeChunkAfterReservation); third.Wait();
    ReleaseReads release{{&first, &second, &third}};
    assert(resources->LargeChunkCount() == resources->max_large_chunks());
    step("COMPACT TOMBSTONES", [&] { assert(catalog->CompactTombstones("t", deleted + 1U) == deleted); });
    assert(resources->LargeChunkCount() == resources->max_large_chunks() && resources->LargeChunkRefusals() == 0U);
    first.Release(); second.Release(); third.Release();
    step("first read", [&] { (void)first.Get(); });
    step("second read", [&] { (void)second.Get(); });
    step("third read", [&] { (void)third.Get(); });
    auto lease = catalog->Require("t")->Acquire();
    ChunkState actual;
    step("read of t", [&] { actual = lease->store().ReadChunkState(ChunkCoord{1, 0}); });
    assert(actual.written && actual.version == expected.version && actual.commit_time_ms == expected.commit_time_ms);
    assert(actual.payload == expected.payload && actual.presence_bitmap == expected.presence_bitmap);
    assert(actual.chunk_columns && expected.chunk_columns && actual.chunk_columns->bytes == expected.chunk_columns->bytes);
    ChunkState forgotten;
    step("read of the forgotten chunk", [&] { forgotten = lease->store().ReadChunkState(ChunkCoord{0, 0}); });
    assert(!forgotten.written);
    assert(forgotten.version == 0U);
    assert(lease->store().CompletedRevision() == completed);
}

// A background checkpoint in its unlocked window holds its chunk, so that
// chunk and its container stay cached. With every container credit held,
// writes to that chunk are hits and go on, a new miss is refused at once
// without waiting for the files, and tombstone compaction prepares cold
// chunks off-cache and waits for the window before it checkpoints the
// cached chunk.
void CheckpointWindowAtCapacity() {
#ifndef _WIN32
    // On Windows the barrier holds the publish lock through its syncs, so no
    // checkpoint publishes inside them.
    test::ScopedTempDir temporary("large-container-checkpoint-window");
    CatalogConfig config;
    config.data_dir = temporary.path();
    config.max_loaded_chunks = 1U;
    config.background_maintenance = false;
    config.default_options.durability_mode = DurabilityMode::kRelaxed;
    config.default_options.checkpoint_update_interval = 1U;
    GeometryConfig geometry;
    geometry.large_chunk_width_chunks = 1U;
    geometry.large_chunk_height_chunks = 1U;
    geometry.chunk_width_blocks = 1U;
    geometry.chunk_height_blocks = 1U;
    geometry.block_bits = 8U;
    std::uint64_t deleted = 0U;
    {
        TableCatalog catalog(config);
        for (const auto name : {"t", "a", "b"}) (void)catalog.Create(name, geometry, catalog.default_options());
        auto lease = catalog.Require("t")->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, "10000000");
        store.UnsetBlock(0, 0);
        deleted = store.GetChunkVersion(0, 0);
        store.CheckpointForTests(0, 0);
        assert(store.RetainedTombstoneCount() == 1U);
        store.SetBlockBits(1, 0, "00000010");
        store.SetBlockBits(2, 0, "00000001");
    }
    config.background_maintenance = true;
    {
        TableCatalog catalog(config);
        const auto resources = catalog.resources();
        ChunkStore* store = nullptr;
        {
            auto lease = catalog.Require("t")->Acquire();
            store = &lease->store();
            (void)store->GetChunkVersion(1, 0);
        }
        assert(resources->LargeChunkCount() == 1U);
        auto a = catalog.Require("a")->Acquire(), b = catalog.Require("b")->Acquire();
        PausedRead first(a->store(), CachePausePoint::kLargeChunkAfterReservation); first.Wait();
        PausedRead second(b->store(), CachePausePoint::kLargeChunkAfterReservation); second.Wait();
        ReleaseReads release{{&first, &second, &second}};
        assert(resources->LargeChunkCount() == resources->max_large_chunks());

        store->ArmCheckpointBeforeWalRemovalPauseForTests();
        store->SetBlockBits(1, 0, "00000100");
        assert(store->WaitForCheckpointBeforeWalRemovalForTests());
        auto hit = std::async(std::launch::async, [&] { store->SetBlockBits(1, 0, "00001000"); });
        const bool hit_returned = hit.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
        const auto before = store->CompletedRevision();
        auto miss = std::async(std::launch::async, [&] {
            try { store->SetBlockBits(3, 0, "00000001"); }
            catch (const ChunkCacheFullError&) { return true; }
            return false;
        });
        const bool miss_returned = miss.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
        store->ResumeCheckpointBeforeWalRemovalForTests();
        hit.get();
        assert(hit_returned && miss_returned && miss.get());
        assert(store->CompletedRevision() == before && resources->LargeChunkRefusals() == 1U);
        assert(!std::filesystem::exists(ChunkWalPath(store->data_dir(), store->geometry(), {3, 0})));
        // Absorb the hit's pending update, so the write below only makes a
        // checkpoint due for a worker.
        store->CheckpointForTests(1, 0);

        store->ArmBarrierBeforeSyncPauseForTests();
        auto compaction = std::async(std::launch::async, [&] { return catalog.CompactTombstones("t", deleted + 1U); });
        assert(store->WaitForBarrierBeforeSyncForTests());
        // Compaction flushed every chunk and holds the table exclusively. It
        // reaches the cached chunk before the cold one, whose checkpoint
        // would wait for the publish lock the window holds.
        store->ArmCheckpointBeforeWalRemovalPauseForTests();
        store->SetBlockBits(1, 0, "00010000");
        assert(store->WaitForCheckpointBeforeWalRemovalForTests());
        store->ResumeBarrierBeforeSyncForTests();
        const bool waited = compaction.wait_for(std::chrono::milliseconds(200)) != std::future_status::ready;
        store->ResumeCheckpointBeforeWalRemovalForTests();
        assert(compaction.get() == deleted);
        assert(waited && resources->LargeChunkRefusals() == 1U);
        assert(resources->LargeChunkCount() <= resources->max_large_chunks());
        first.Release(); second.Release();
        assert(!first.Get().written && !second.Get().written);
        auto lease = catalog.Require("t")->Acquire();
        assert(lease->store().GetBlockBits(1, 0) == "00010000");
        lease->store().WalBarrier();
    }
    config.background_maintenance = false;
    TableCatalog reopened(config);
    auto lease = reopened.Require("t")->Acquire();
    auto& store = lease->store();
    assert(store.GetBlockBits(1, 0) == "00010000" && store.GetBlockBits(2, 0) == "00000001");
    assert(!store.ReadChunkState(0, 0).written && !store.ReadChunkState(3, 0).written);
    assert(store.RetainedTombstoneCount() == 0U && store.RetainedDeletionFloor() == deleted);
#endif
}

void DropReleasesOwnership() {
    test::ScopedTempDir temporary("large-container-drop");
    CatalogConfig config;
    config.data_dir = temporary.path(); config.max_loaded_chunks = 1U; config.background_maintenance = false;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3").starts_with("%"));
    assert(engine.Execute(session, "CREATE TABLE t (n u8) CHUNK 1 x 1") == "+OK\r\n");
    assert(engine.Execute(session, "SET BLOCK 0 0 IN t n=7").starts_with(":"));
    assert(catalog->resources()->LargeChunkCount() == 1U);
    assert(engine.Execute(session, "DROP TABLE t") == "+OK\r\n");
    assert(catalog->resources()->LargeChunkCount() == 0U);
}
}

int main() {
    PointReadNotificationLeavesRegistryAvailable();
    WarmPointReadFallsBackOnBusyContainer();
    RegistriesGrowUnderCacheLocks();
    SharedConstructionAndReply();
    RetiredOwnerKeepsCredit();
    AllocationRollback();
    CompactionAtCapacity();
    CheckpointWindowAtCapacity();
    DropReleasesOwnership();
}
