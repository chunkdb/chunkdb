#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <latch>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "chunkdb/checked_shared_mutex.hpp"
#include "chunkdb/chunk_store.hpp"
#include "test_utils.hpp"

namespace {

constexpr int kWorkerCount = 12;

void RunWorkers(const auto& run) {
    std::array<std::thread, kWorkerCount> workers;
    for (std::size_t i = 0; i < workers.size(); ++i) {
        workers[i] = std::thread(run, i);
    }
    for (auto& worker : workers) worker.join();
}

void TestSharedMutexFirstUse() {
    constexpr std::size_t kMutexRounds = 4096;
    struct Round {
        chunkdb::detail::CheckedSharedMutex mutex =
            chunkdb::detail::MakeCheckedSharedMutex("shared_mutex_first_use");
        std::latch start{kWorkerCount};
        std::latch locked{kWorkerCount};
    };
    // Give each round a fresh mutex while reusing the same threads.
    std::vector<Round> rounds(kMutexRounds);
    RunWorkers([&](std::size_t) {
        for (auto& round : rounds) {
            round.start.arrive_and_wait();
            std::shared_lock lock(round.mutex);
            // Every reader must acquire the same mutex while the others hold it.
            round.locked.arrive_and_wait();
        }
    });
}

void TestStoreEvictionFirstUse() {
    chunkdb::test::ScopedTempDir root("chunkdb-store-eviction-first-use");
    constexpr int kStoreRounds = 16;
    for (int round = 0; round < kStoreRounds; ++round) {
        chunkdb::StoreConfig config{.geometry = {}, .data_dir = root.path() / std::to_string(round)};
        config.max_loaded_chunks = kWorkerCount + 1;
        config.maintenance_workers = 1;
        // A single newly loaded chunk exceeds this budget and stays pinned
        // during its own inline eviction, so every cold read enters the pass.
        config.byte_limits.cache_max_bytes = 1;
        const std::int64_t stride =
            static_cast<std::int64_t>(config.geometry.large_chunk_width_chunks) * config.geometry.chunk_width_blocks;
        chunkdb::ChunkStore store(config);
        std::latch start{kWorkerCount};
        RunWorkers([&](std::size_t worker) {
            const auto block_x = static_cast<std::int64_t>(worker) * stride;
            start.arrive_and_wait();
            assert(!store.BlockExists(block_x, 0));
        });

        // The chunk whose pin was released last survived the concurrent passes.
        // A new cold read must be able to evict it with all pins released.
        const auto evictions = store.RuntimeStats().evictions;
        assert(!store.BlockExists(kWorkerCount * stride, 0));
        assert(store.RuntimeStats().evictions > evictions);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) return 2;
    const std::string_view test = argv[1];
    if (test == "--mutex") {
        TestSharedMutexFirstUse();
    } else if (test == "--eviction") {
        TestStoreEvictionFirstUse();
    } else {
        return 2;
    }
}
