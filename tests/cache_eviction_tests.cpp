#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "catalog_test_utils.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace {

constexpr std::uint64_t kEvictionRefillLargeChunkBudget = 16;

std::uint64_t CurrentPid() {
#ifdef _WIN32
    return static_cast<std::uint64_t>(::GetCurrentProcessId());
#else
    return static_cast<std::uint64_t>(::getpid());
#endif
}

std::filesystem::path TempDataDir() {
    const auto base = std::filesystem::temp_directory_path();
    const auto tick = static_cast<long long>(
        std::filesystem::file_time_type::clock::now().time_since_epoch().count());
    static std::atomic<std::uint64_t> counter{0};
    const std::uint64_t seq = counter.fetch_add(1, std::memory_order_relaxed);
    return base / ("chunkdb-cache-test-" + std::to_string(tick) + "-" + std::to_string(CurrentPid()) +
                   "-" + std::to_string(seq));
}

bool RemoveAllWithRetry(const std::filesystem::path& path) {
    constexpr int kAttempts = 20;
    constexpr auto kSleep = std::chrono::milliseconds(25);

    std::error_code exists_ec;
    if (!std::filesystem::exists(path, exists_ec) || exists_ec) {
        return true;
    }

    for (int attempt = 0; attempt < kAttempts; ++attempt) {
        std::error_code remove_ec;
        std::filesystem::remove_all(path, remove_ec);
        if (!remove_ec) {
            return true;
        }
        std::this_thread::sleep_for(kSleep);
    }

    std::error_code final_ec;
    return !std::filesystem::exists(path, final_ec) && !final_ec;
}

std::size_t EvictionLowerWatermark(std::size_t max_loaded_chunks) {
    const std::size_t hysteresis = std::max<std::size_t>(256, max_loaded_chunks / 16);
    if (hysteresis >= max_loaded_chunks) {
        return 1;
    }
    return max_loaded_chunks - hysteresis;
}

void TestWarmPointReadTouchesEvictionCandidate() {
    const auto data_dir = TempDataDir();
    chunkdb::StoreConfig config;
    config.data_dir = data_dir;
    config.geometry = {.large_chunk_width_chunks = 1, .large_chunk_height_chunks = 1,
        .chunk_width_blocks = 1, .chunk_height_blocks = 1, .block_bits = 4};
    config.max_loaded_chunks = 2;
    config.checkpoint_update_interval = 10'000;
    config.checkpoint_wal_bytes = 10'000'000;
    config.wal_group_commit_updates = 10'000;

    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "1010");
        store.SetBlockBits(1, 0, "0101");
        const auto before = store.RuntimeStats();
        constexpr auto pause = chunkdb::CachePausePoint::kEvictionBeforeRemoval;
        store.ArmCachePauseForTests(pause, {0, 0});
        auto evictor = std::async(std::launch::async, [&] { store.SetBlockBits(2, 0, "1110"); });
        assert(store.WaitForCachePauseForTests(pause));
        assert(store.GetBlockBits(0, 0) == "1010");
        assert(store.RuntimeStats().unique_loaded_chunks == before.unique_loaded_chunks + 1U);
        store.ResumeCachePauseForTests(pause);
        evictor.get();

        // The warm read invalidated the victim's recorded tick. A refill
        // may offer it again with its new tick before the pass ends.
        assert(store.RuntimeStats().eviction_recency_skips > before.eviction_recency_skips);
        assert(!store.IsChunkLoadedForTests(1, 0));
        assert(store.GetBlockBits(1, 0) == "0101");
        assert(store.DuplicateChunkInstancesForTests() == 0U);
    }
    assert(RemoveAllWithRetry(data_dir));
}

// A transient failure in an eviction-driven WAL flush must remain a survivable
// per-operation error: the store must keep serving reads and writes afterward,
// not permanently fail-close (the audit found an eviction flush error could
// abandon the snapshot epoch and brick all writes until restart). This runs on
// the synchronous request path (background_maintenance off) so the exception is
// observable directly.
void TestEvictionFlushFailureKeepsStoreServing() {
    const auto data_dir = TempDataDir();
    chunkdb::StoreConfig config{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 10'000,
        .checkpoint_wal_bytes = 10'000'000,
        .wal_group_commit_updates = 10'000,
        .max_loaded_chunks = 2,
        .allow_multiple_processes = false,
    };

    {
        chunkdb::ChunkStore store(config);
        // Fill past the cache cap so the next writes drive eviction flushes.
        store.SetBlockBits(0, 0, "1010");
        store.SetBlockBits(4, 0, "0101");

        // Inject a one-shot eviction WAL-open failure; the write that triggers
        // eviction should throw, but the store must not be bricked.
#ifdef _WIN32
        _putenv_s("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "1");
#else
        setenv("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "1", 1);
#endif
        bool observed_failure = false;
        try {
            for (int i = 2; i < 8; ++i) {
                store.SetBlockBits(i * 4, 0, "1010");
            }
        } catch (const std::runtime_error& error) {
            assert(std::string_view(error.what()).starts_with("injected WAL open failure: "));
            observed_failure = true;
        }
        const char* left = std::getenv("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE");
        assert(left == nullptr || left[0] == '\0');
        assert(observed_failure);
        store.SetBlockBits(100, 0, "1010");
        assert(store.GetBlockBits(100, 0) == "1010");
        store.SetBlockBits(0, 0, "0101");
        assert(store.GetBlockBits(0, 0) == "0101");
    }

    // And the data survives a reopen (recovery is not poisoned).
    {
        chunkdb::ChunkStore reopened(config);
        assert(reopened.GetBlockBits(100, 0) == "1010");
    }

    if (!RemoveAllWithRetry(data_dir)) {
        throw std::runtime_error(
            "failed to remove eviction-flush-failure temp dir: " + data_dir.string());
    }
}

// Tables share one cache budget, so loading a chunk of one table can evict a
// chunk of another. When flushing that other table's chunk fails, the other
// table keeps the chunk (and reports its own failures on its own commands);
// the load that needed the space must not fail because of it.
void TestEvictionFailureInAnotherTableDoesNotFailLoads() {
    const auto data_dir = TempDataDir();
    chunkdb::CatalogConfig config;
    config.data_dir = data_dir;
    const chunkdb::GeometryConfig geometry{
        .large_chunk_width_chunks = 2,
        .large_chunk_height_chunks = 2,
        .chunk_width_blocks = 4,
        .chunk_height_blocks = 4,
        .block_bits = 4,
    };
    // Writes stay in the in-memory WAL batch, so only eviction opens a WAL.
    config.default_options.checkpoint_update_interval = 10'000;
    config.default_options.checkpoint_wal_bytes = 10'000'000;
    config.default_options.wal_group_commit_updates = 1000;
    config.max_loaded_chunks = 2;

    std::vector<std::string> lines;
    chunkdb::SetLogSinkForTests([&](const std::string& line) { lines.push_back(line); });
    {
        chunkdb::TableCatalog catalog(config);
        (void)chunkdb::test::CreateBitsTable(catalog, geometry);
        const auto other = catalog.Create("other", geometry, config.default_options);
        {
            auto lease = catalog.Find("default")->Acquire();
            lease->store().SetBlockBits(0, 0, "1010");
        }
#ifdef _WIN32
        _putenv_s("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "1");
#else
        setenv("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE", "1", 1);
#endif
        {
            // The default table's chunk is the coldest; evicting it fails.
            auto lease = other->Acquire();
            for (int i = 0; i < 4; ++i) {
                lease->store().SetBlockBits(i * 4, 0, "0110");
            }
        }
        const char* left = std::getenv("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE");
        assert(left == nullptr || left[0] == '\0');  // the failure was injected
        {
            // For a while the failed table is not a victim again, although
            // its chunk is the coldest: loads elsewhere do not retry it.
            auto lease = other->Acquire();
            for (int i = 4; i < 8; ++i) {
                lease->store().SetBlockBits(i * 4, 0, "0110");
            }
        }
        {
            auto lease = catalog.Find("default")->Acquire();
            assert(lease->store().ApproxLoadedChunkCount() == 1U);
            assert(lease->store().GetBlockBits(0, 0) == "1010");
        }
    }
    chunkdb::ResetLogSinkForTests();
    std::size_t logged = 0;
    for (const auto& line : lines) {
        if (line.find("eviction of another store's chunk failed") != std::string::npos) {
            ++logged;
        }
    }
    assert(logged == 1U);
    {
        chunkdb::TableCatalog reopened(config);
        auto lease = reopened.Find("default")->Acquire();
        assert(lease->store().GetBlockBits(0, 0) == "1010");
        auto other = reopened.Find("other")->Acquire();
        assert(other->store().GetBlockBits(12, 0) == "0110");
    }
    if (!RemoveAllWithRetry(data_dir)) {
        throw std::runtime_error("failed to remove temp dir: " + data_dir.string());
    }
}

std::string BlockPattern(int index) {
    const int value = index % 15 + 1;
    std::string bits;
    for (int bit = 3; bit >= 0; --bit) {
        bits.push_back(((value >> bit) & 1) != 0 ? '1' : '0');
    }
    return bits;
}

// Eviction flushes and checkpoints its victim without the large-chunk lock
// (#143). With the eviction held inside the victim's checkpoint, the other
// chunks of the same large chunk load and take writes, while a write to the
// victim waits for the eviction and lands in the same cached object. Every
// write is intact afterwards, after the victim is reloaded from its files,
// and after a reopen.
void TestSiblingLoadsWhileEvictionCheckpoints(chunkdb::DurabilityMode mode) {
    const auto data_dir = TempDataDir();
    // One large chunk holds chunks (0,0), (1,0), (0,1) and (1,1).
    chunkdb::StoreConfig config{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = data_dir,
        .durability_mode = mode,
        .checkpoint_update_interval = 10'000,
        .checkpoint_wal_bytes = 10'000'000,
        .wal_group_commit_updates = 1000,
        .max_loaded_chunks = 16,
        .allow_multiple_processes = false,
    };

    // The victim (0,0) keeps a WAL of 16 frames. Its siblings (1,0) and
    // (0,1), and the chunks (2,0) and (4,0) of other large chunks, have
    // images only.
    {
        chunkdb::ChunkStore store(config);
        for (int i = 0; i < 16; ++i) {
            store.SetBlockBits(i % 4, i / 4, BlockPattern(i));
        }
        store.SetBlockBits(4, 0, "0011");
        store.SetBlockBits(0, 4, "1100");
        store.SetBlockBits(8, 0, "0111");
        store.SetBlockBits(16, 0, "1110");
        store.CheckpointForTests(1, 0);
        store.CheckpointForTests(0, 1);
        store.CheckpointForTests(2, 0);
        store.CheckpointForTests(4, 0);
    }

    // The victim's loaded WAL is past this threshold, so evicting it
    // checkpoints it; the few frames written below stay under it.
    config.checkpoint_wal_bytes = 256;
    config.max_loaded_chunks = 2;
    const auto check_victim = [](chunkdb::ChunkStore& store) {
        for (int i = 0; i < 16; ++i) {
            const std::string expected = i == 2 ? std::string("1001") : BlockPattern(i);
            assert(store.GetBlockBits(i % 4, i / 4) == expected);
        }
    };
    {
        chunkdb::ChunkStore store(config);
        (void)store.GetChunkVersion(0, 0);
        (void)store.GetChunkVersion(2, 0);
        const auto checkpoints_before = store.RuntimeStats().checkpoints;
        store.ArmCheckpointBeforeWalRemovalPauseForTests();

        // A third chunk passes the cache bound; this thread evicts the
        // coldest chunk, the victim, and stops inside its checkpoint.
        auto evictor = std::async(std::launch::async, [&] { (void)store.GetChunkVersion(4, 0); });
        assert(store.WaitForCheckpointBeforeWalRemovalForTests());

        // The victim is still cached: this write gets the same object and
        // waits for the eviction's chunk lock.
        std::promise<void> victim_writer_started;
        auto victim_writer = std::async(std::launch::async, [&] {
            victim_writer_started.set_value();
            store.SetBlockBits(2, 0, "1001");
        });
        victim_writer_started.get_future().wait();
        auto siblings = std::async(std::launch::async, [&] {
            assert(store.GetBlockBits(4, 0) == "0011");
            assert(store.GetBlockBits(0, 4) == "1100");
            store.SetBlockBits(5, 0, "0101");
            assert(store.GetBlockBits(5, 0) == "0101");
        });
        const bool siblings_done =
            siblings.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
        const bool victim_write_waited =
            victim_writer.wait_for(std::chrono::seconds(0)) != std::future_status::ready;
        // Past the checkpoint the eviction stops again, holding no lock,
        // before it decides whether to remove the victim: the write lands
        // in that window, and the victim must stay cached with it.
        store.ArmCachePauseForTests(chunkdb::CachePausePoint::kEvictionBeforeRemoval, chunkdb::ChunkCoord{0, 0});
        store.ResumeCheckpointBeforeWalRemovalForTests();
        assert(store.WaitForCachePauseForTests(chunkdb::CachePausePoint::kEvictionBeforeRemoval));
        victim_writer.get();
        assert(store.IsChunkLoadedForTests(0, 0));
        store.ResumeCachePauseForTests(chunkdb::CachePausePoint::kEvictionBeforeRemoval);
        evictor.get();
        siblings.get();
        assert(siblings_done);
        assert(victim_write_waited);
        assert(store.RuntimeStats().checkpoints > checkpoints_before);
        assert(std::filesystem::exists(data_dir / "L_0_0" / "C_0_0.chk"));

        check_victim(store);
        // Loading chunks of other large chunks evicts the victim again; it
        // is then read back from its image and WAL.
        for (int i = 0; i < 8; ++i) {
            (void)store.GetChunkVersion(10 + 2 * i, 0);
        }
        assert(!store.IsChunkLoadedForTests(0, 0));
        check_victim(store);
        assert(store.GetBlockBits(5, 0) == "0101");
        assert(store.DuplicateChunkInstancesForTests() == 0U);
    }
    {
        chunkdb::ChunkStore reopened(config);
        check_victim(reopened);
        assert(reopened.GetBlockBits(4, 0) == "0011");
        assert(reopened.GetBlockBits(5, 0) == "0101");
        assert(reopened.GetBlockBits(0, 4) == "1100");
    }
    if (!RemoveAllWithRetry(data_dir)) {
        throw std::runtime_error("failed to remove temp dir: " + data_dir.string());
    }
}

// A no-cache read trusts the files only if no eviction removed the chunk
// while it read them. Here a read starts while the chunk is not cached; the
// chunk is then loaded and an eviction flushes it and stops before removing
// it. The read takes the image, then a writer checkpoints the chunk inline
// and starts a new WAL, and the eviction removes the chunk. The read must
// not pair the old image with the new WAL, which would drop the
// checkpointed writes (#143).
void TestNoCacheReadAfterEvictionWithConcurrentCheckpoint() {
    const auto data_dir = TempDataDir();
    // Every second write checkpoints inline, and every write reaches the WAL.
    const chunkdb::StoreConfig config{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 1,
        .checkpoint_wal_bytes = 10'000'000,
        .wal_group_commit_updates = 1,
        .max_loaded_chunks = 1,
        .allow_multiple_processes = false,
    };
    const chunkdb::ChunkCoord chunk{0, 0};
    using chunkdb::CachePausePoint;
    {
        chunkdb::ChunkStore store(config);
        // The image holds the first two blocks; loading (2,0) evicts (0,0).
        store.SetBlockBits(0, 0, "1010");
        store.SetBlockBits(1, 0, "1100");
        (void)store.GetChunkVersion(2, 0);
        assert(!store.IsChunkLoadedForTests(0, 0));

        store.ArmCachePauseForTests(CachePausePoint::kNoCacheReadBeforeDisk, chunk);
        store.ArmCachePauseForTests(CachePausePoint::kNoCacheReadBeforeWal, chunk);
        auto reader = std::async(std::launch::async, [&] { return store.ReadChunkRange(0, 0, 0, 0); });
        assert(store.WaitForCachePauseForTests(CachePausePoint::kNoCacheReadBeforeDisk));

        // Loaded again (which evicts (2,0)), then evicted by the load of
        // (4,0) up to the point before its removal.
        (void)store.GetChunkVersion(0, 0);
        store.ArmCachePauseForTests(CachePausePoint::kEvictionBeforeRemoval, chunk);
        auto evictor = std::async(std::launch::async, [&] { (void)store.GetChunkVersion(4, 0); });
        assert(store.WaitForCachePauseForTests(CachePausePoint::kEvictionBeforeRemoval));

        store.ResumeCachePauseForTests(CachePausePoint::kNoCacheReadBeforeDisk);
        assert(store.WaitForCachePauseForTests(CachePausePoint::kNoCacheReadBeforeWal));
        // The read has the old image. The second write checkpoints, the
        // third starts a WAL that holds only itself.
        store.SetBlockBits(0, 0, "0001");
        store.SetBlockBits(1, 0, "0010");
        store.SetBlockBits(2, 0, "0100");
        store.ResumeCachePauseForTests(CachePausePoint::kEvictionBeforeRemoval);
        evictor.get();
        assert(!store.IsChunkLoadedForTests(0, 0));
        store.ResumeCachePauseForTests(CachePausePoint::kNoCacheReadBeforeWal);
        const auto entries = reader.get();

        assert(store.GetBlockBits(0, 0) == "0001");
        assert(store.GetBlockBits(1, 0) == "0010");
        assert(store.GetBlockBits(2, 0) == "0100");
        assert(entries.size() == 1U);
        assert(entries[0].payload == store.GetChunkPayloadBytes(0, 0));
    }
    if (!RemoveAllWithRetry(data_dir)) {
        throw std::runtime_error("failed to remove temp dir: " + data_dir.string());
    }
}

// The duplicate-instance registry holds one entry per live chunk instance.
// Reads of never-written chunks load and evict a new instance each, and the
// registry stays at the cache's size instead of growing with every
// coordinate ever read. An instance an eviction still holds keeps its entry
// until the eviction drops it, and the next load of that chunk is not a
// duplicate.
void TestChunkInstanceRegistryHoldsOnlyLiveInstances() {
    const auto data_dir = TempDataDir();
    const chunkdb::StoreConfig config{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 10'000,
        .checkpoint_wal_bytes = 10'000'000,
        .max_loaded_chunks = 4,
        .allow_multiple_processes = false,
    };
    using chunkdb::CachePausePoint;
    {
        chunkdb::ChunkStore store(config);
        for (int i = 0; i < 2000; ++i) {
            (void)store.GetBlockBits(4 * (i % 50), 4 * (i / 50) + 4);
            assert(store.LiveChunkInstanceEntriesForTests() <= config.max_loaded_chunks + 2);
        }
        assert(store.RuntimeStats().evictions >= 1900U);

        // An eviction of (0,0) stops before removing it, still holding the
        // instance; the entry stays while the instance is alive.
        store.SetBlockBits(0, 0, "1010");
        store.ArmCachePauseForTests(CachePausePoint::kEvictionBeforeRemoval, chunkdb::ChunkCoord{0, 0});
        auto evictor = std::async(std::launch::async, [&] {
            for (int i = 0; i < 8; ++i) {
                (void)store.GetChunkVersion(1000 + 4 * i, 0);
            }
        });
        assert(store.WaitForCachePauseForTests(CachePausePoint::kEvictionBeforeRemoval));
        assert(store.IsChunkLoadedForTests(0, 0));
        const auto entries_while_held = store.LiveChunkInstanceEntriesForTests();
        assert(entries_while_held == store.ApproxLoadedChunkCount());
        store.ResumeCachePauseForTests(CachePausePoint::kEvictionBeforeRemoval);
        evictor.get();
        assert(!store.IsChunkLoadedForTests(0, 0));
        assert(store.LiveChunkInstanceEntriesForTests() <= config.max_loaded_chunks + 2);

        assert(store.GetBlockBits(0, 0) == "1010");
        assert(store.DuplicateChunkInstancesForTests() == 0U);
        assert(store.LiveChunkInstanceEntriesForTests() <= config.max_loaded_chunks + 2);

        // An instance held past its removal from the cache keeps its entry,
        // through evictions of other chunks, so a load of that chunk while
        // it is held is counted as a duplicate. The entry then belongs to
        // the new instance, and releasing the old one leaves it in place.
        (void)store.GetChunkVersion(0, 100);
        auto held = store.TakeChunkFromCacheForTests(0, 100);
        assert(held != nullptr);
        assert(!store.IsChunkLoadedForTests(0, 100));
        for (int i = 0; i < 8; ++i) {
            (void)store.GetChunkVersion(2000 + 4 * i, 0);
        }
        assert(store.LiveChunkInstanceEntriesForTests() == store.ApproxLoadedChunkCount() + 1);
        (void)store.GetChunkVersion(0, 100);
        assert(store.DuplicateChunkInstancesForTests() == 1U);
        assert(store.LiveChunkInstanceEntriesForTests() == store.ApproxLoadedChunkCount());
        held.reset();
        assert(store.IsChunkLoadedForTests(0, 100));
        assert(store.LiveChunkInstanceEntriesForTests() == store.ApproxLoadedChunkCount());
        // Once the old instance is gone, reloading is not a duplicate.
        held = store.TakeChunkFromCacheForTests(0, 100);
        held.reset();
        assert(store.LiveChunkInstanceEntriesForTests() == store.ApproxLoadedChunkCount());
        (void)store.GetChunkVersion(0, 100);
        assert(store.DuplicateChunkInstancesForTests() == 1U);
        assert(store.LiveChunkInstanceEntriesForTests() == store.ApproxLoadedChunkCount());
    }
    if (!RemoveAllWithRetry(data_dir)) {
        throw std::runtime_error("failed to remove temp dir: " + data_dir.string());
    }
}

// Chunks whose blocks were all deleted keep their retained identity through
// eviction and reload, while the instance registry stays at the cache's size
// and no reload counts as a duplicate.
void TestRetainedIdentitiesWithInstanceRegistry() {
    const auto data_dir = TempDataDir();
    const chunkdb::StoreConfig config{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 10'000,
        .checkpoint_wal_bytes = 10'000'000,
        .max_loaded_chunks = 4,
        .allow_multiple_processes = false,
    };
    {
        chunkdb::ChunkStore store(config);
        std::vector<std::uint64_t> deleted;
        for (int i = 0; i < 16; ++i) {
            store.SetBlockBits(4 * i, 0, "1010");
            store.UnsetBlock(4 * i, 0);
            deleted.push_back(store.GetChunkVersion(i, 0));
            assert(deleted.back() != 0U && store.LiveChunkInstanceEntriesForTests() <= config.max_loaded_chunks + 2);
        }
        for (int i = 0; i < 400; ++i) {
            (void)store.GetBlockBits(4 * (i % 40), 4 * (i / 40) + 4);
            assert(store.LiveChunkInstanceEntriesForTests() <= config.max_loaded_chunks + 2);
        }
        for (int round = 0; round < 2; ++round) {
            for (int i = 0; i < 16; ++i) {
                assert(store.GetChunkVersion(i, 0) == deleted[static_cast<std::size_t>(i)]);
                assert(store.LiveChunkInstanceEntriesForTests() <= config.max_loaded_chunks + 2);
            }
        }
        assert(store.DuplicateChunkInstancesForTests() == 0U);
        assert(store.LiveChunkInstanceEntriesForTests() == store.ApproxLoadedChunkCount());
    }
    if (!RemoveAllWithRetry(data_dir)) {
        throw std::runtime_error("failed to remove temp dir: " + data_dir.string());
    }
}

}  // namespace

// A chunk load looks up the directory its image and WAL share, and the two
// files only when that directory exists: the first load of a chunk in a
// large chunk nothing was written to costs one lookup.
void TestChunkLoadLooksUpFilesOnlyInAnExistingDirectory() {
    const auto data_dir = TempDataDir();
    const chunkdb::StoreConfig config{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 10'000,
        .checkpoint_wal_bytes = 10'000'000,
        .wal_group_commit_updates = 1,
        .allow_multiple_processes = false,
    };
    {
        chunkdb::ChunkStore store(config);
        auto probes = store.ChunkFileProbeCountForTests();
        // Chunk (0,0) of large chunk (0,0), which has no directory yet.
        assert(store.GetBlockBits(0, 0) == "0000");
        assert(store.ChunkFileProbeCountForTests() == probes + 1U);
        // Its WAL creates the directory; a sibling's load then looks up the
        // directory, its image and its WAL.
        store.SetBlockBits(0, 0, "1010");
        probes = store.ChunkFileProbeCountForTests();
        assert(store.GetBlockBits(4, 0) == "0000");
        assert(store.ChunkFileProbeCountForTests() == probes + 3U);
    }
    {
        chunkdb::ChunkStore reopened(config);
        assert(reopened.GetBlockBits(0, 0) == "1010");
    }
    assert(RemoveAllWithRetry(data_dir));
}

int main() {
    TestWarmPointReadTouchesEvictionCandidate();
    TestChunkLoadLooksUpFilesOnlyInAnExistingDirectory();
    TestChunkInstanceRegistryHoldsOnlyLiveInstances();
    TestRetainedIdentitiesWithInstanceRegistry();
    TestNoCacheReadAfterEvictionWithConcurrentCheckpoint();
    TestSiblingLoadsWhileEvictionCheckpoints(chunkdb::DurabilityMode::kRelaxed);
    TestSiblingLoadsWhileEvictionCheckpoints(chunkdb::DurabilityMode::kFsyncWal);
    TestEvictionFailureInAnotherTableDoesNotFailLoads();
    TestEvictionFlushFailureKeepsStoreServing();

    const auto data_dir = TempDataDir();

    chunkdb::StoreConfig config{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = data_dir,
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 2,
        .checkpoint_wal_bytes = 128,
        .max_loaded_chunks = 3,
        .allow_multiple_processes = false,
    };

    std::vector<std::pair<int, int>> written_coords;
    written_coords.reserve(24);

    {
        chunkdb::ChunkStore store(config);

        for (int i = 0; i < 24; ++i) {
            const int bx = i * 4;
            const int by = 0;
            store.SetBlockBits(bx, by, (i % 2 == 0) ? "1010" : "0101");
            written_coords.emplace_back(bx, by);
        }

        assert(store.ApproxLoadedChunkCount() <= config.max_loaded_chunks);
    }

    {
        auto aggressive = config;
        const auto aggressive_data_dir = TempDataDir();
        aggressive.data_dir = aggressive_data_dir;
        aggressive.max_loaded_chunks = 8;
        aggressive.checkpoint_update_interval = 10'000;
        aggressive.checkpoint_wal_bytes = 10'000'000;
        aggressive.wal_group_commit_updates = 64;

        {
            chunkdb::ChunkStore store(aggressive);
            for (int i = 0; i < 9; ++i) {
                store.SetBlockBits(i * 8, 0, (i % 2 == 0) ? "1111" : "0001");
            }

            const std::size_t lower_watermark = EvictionLowerWatermark(aggressive.max_loaded_chunks);
            assert(store.ApproxLoadedChunkCount() <= lower_watermark + 2);

            for (int i = 9; i < 200; ++i) {
                store.SetBlockBits(i * 8, 0, (i % 2 == 0) ? "1111" : "0001");
                assert(store.ApproxLoadedChunkCount() <= aggressive.max_loaded_chunks + 2);
            }

            assert(store.EvictionSnapshotBuildCountForTests() < 30);
            const auto stats = store.RuntimeStats();
            assert(stats.evictions > 0);
            assert(stats.eviction_probes > 0);
            assert(stats.eviction_probes >= stats.evictions);
            assert(stats.eviction_forced_wal_flushes > 0);
            assert(
                stats.eviction_forced_wal_flushes ==
                stats.eviction_forced_wal_flushes_with_data +
                    stats.eviction_forced_wal_flushes_empty_batch);
        }

        if (!RemoveAllWithRetry(aggressive_data_dir)) {
            throw std::runtime_error(
                "failed to remove aggressive cache-eviction temp dir: " + aggressive_data_dir.string());
        }
    }

    {
        auto bounded = config;
        const auto bounded_data_dir = TempDataDir();
        bounded.data_dir = bounded_data_dir;
        bounded.geometry.large_chunk_width_chunks = 1;
        bounded.geometry.large_chunk_height_chunks = 1;
        bounded.max_loaded_chunks = 4;
        bounded.checkpoint_update_interval = 10'000;
        bounded.checkpoint_wal_bytes = 10'000'000;
        bounded.wal_group_commit_updates = 64;

        {
            chunkdb::ChunkStore store(bounded);
            const auto blocks_per_chunk =
                static_cast<std::int64_t>(store.geometry().config().chunk_width_blocks);
            constexpr std::uint64_t kDistinctLargeChunksTouched = 20;

            for (int i = 0; i < 4; ++i) {
                store.SetBlockBits(i * blocks_per_chunk, 0, "1010");
            }

            store.ClearEvictionCandidatesForTests();
            const auto refill_passes_before = store.EvictionSnapshotBuildCountForTests();
            const auto refill_scans_before = store.EvictionRefillLargeChunkScanCountForTests();
            const auto post_pass_checks_before =
                store.EvictionPostPassLargeChunkCheckCountForTests();

            for (int i = 4; i < 20; ++i) {
                store.SetBlockBits(i * blocks_per_chunk, 0, "0101");
            }

            const auto refill_passes =
                store.EvictionSnapshotBuildCountForTests() - refill_passes_before;
            const auto refill_scans =
                store.EvictionRefillLargeChunkScanCountForTests() - refill_scans_before;
            const auto ring_size = store.EvictionLargeChunkRingSizeForTests();
            const auto post_pass_checks =
                store.EvictionPostPassLargeChunkCheckCountForTests() - post_pass_checks_before;

            assert(refill_passes > 0);
            assert(refill_scans <= refill_passes * kEvictionRefillLargeChunkBudget);
            assert(store.ApproxLoadedChunkCount() <= bounded.max_loaded_chunks + 2);
            assert(ring_size <= bounded.max_loaded_chunks + 2);
            assert(post_pass_checks < kDistinctLargeChunksTouched);
        }

        if (!RemoveAllWithRetry(bounded_data_dir)) {
            throw std::runtime_error(
                "failed to remove bounded cache-eviction temp dir: " + bounded_data_dir.string());
        }
    }

    {
        chunkdb::ChunkStore reopened(config);
        for (int i = 0; i < static_cast<int>(written_coords.size()); ++i) {
            const auto [bx, by] = written_coords[i];
            const std::string expected = (i % 2 == 0) ? "1010" : "0101";
            assert(reopened.GetBlockBits(bx, by) == expected);
        }
    }

    if (!RemoveAllWithRetry(data_dir)) {
        throw std::runtime_error("failed to remove cache-eviction temp dir: " + data_dir.string());
    }
    return 0;
}
