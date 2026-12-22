#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <future>
#include <latch>
#include <new>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "chunkdb/checked_shared_mutex.hpp"
#include "chunkdb/chunk_store.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

namespace chunkdb::detail {

struct SharedMutexTestAccess {
    template <class Mutex>
    static bool NativeLockStartsUnlocked(const Mutex& mutex) {
        if constexpr (requires { mutex.lock_storage_; }) {
            // Compare the state without acquiring the lock. The Windows
            // unlocked SRWLOCK is one zero-initialized pointer-sized word.
            const std::byte unlocked[sizeof(mutex.lock_storage_)]{};
            return std::is_nothrow_default_constructible_v<Mutex> &&
                std::memcmp(mutex.lock_storage_, unlocked, sizeof(unlocked)) == 0;
        } else if constexpr (requires { mutex.mutex_; }) {
            return NativeLockStartsUnlocked(mutex.mutex_);
        } else {
            return false;
        }
    }
};

}  // namespace chunkdb::detail

namespace {

constexpr int kWorkerCount = 12;

void RunWorkers(const auto& run) {
    std::array<std::thread, kWorkerCount> workers;
    for (std::size_t i = 0; i < workers.size(); ++i) {
        workers[i] = std::thread(run, i);
    }
    for (auto& worker : workers) worker.join();
}

int TestNativeSharedMutexInitialization() {
#if defined(__MINGW32__) && defined(__GLIBCXX__) && _GLIBCXX_USE_PTHREAD_RWLOCK_T && \
    defined(PTHREAD_RWLOCK_INITIALIZER)
    using Mutex = chunkdb::detail::CheckedSharedMutex;
    // Starting with nonzero storage checks initialization before any lock
    // operation or worker start. Unused teardown must require no native call.
    alignas(Mutex) std::byte storage[sizeof(Mutex)];
    std::memset(storage, 0xff, sizeof(storage));
    auto* mutex = ::new (storage) Mutex(chunkdb::detail::MakeCheckedSharedMutex("native_shared_mutex"));
    assert(std::is_trivially_destructible_v<Mutex>);
    assert(chunkdb::detail::SharedMutexTestAccess::NativeLockStartsUnlocked(*mutex));
    mutex->~Mutex();
    return 0;
#else
    return 77;
#endif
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

void TestWalBoundaryFirstUse() {
    using namespace chunkdb::txn_test;
    chunkdb::test::ScopedTempDir root("chunkdb-wal-boundary-first-use");
    constexpr int kStoreRounds = 8;
    for (int round = 0; round < kStoreRounds; ++round) {
        const auto config = Config(root.path() / std::to_string(round), chunkdb::DurabilityMode::kRelaxed);
        chunkdb::ChunkStore store(config);
        const auto coord = [&](std::size_t worker) {
            return chunkdb::ChunkCoord{
                static_cast<std::int64_t>(worker) * config.geometry.large_chunk_width_chunks, 0};
        };
        std::array<std::future<std::uint64_t>, kWorkerCount> commits;
        // Release paused workers before the futures join them if a launch fails.
        const struct ResumeOnExit {
            chunkdb::ChunkStore& store;
            ~ResumeOnExit() { store.ResumeWalBoundarySyncForTests(); }
        } resume{store};
        store.ArmWalBoundarySyncPauseForTests(/*after_failure=*/false, commits.size());
        for (std::size_t worker = 0; worker < commits.size(); ++worker) {
            commits[worker] = std::async(std::launch::async, [&, worker] {
                const auto chunk = coord(worker);
                auto snapshot = store.BeginTxnSnapshot(kTxnDuration);
                auto state = store.ReadChunkStateAt(*snapshot, chunk);
                SetCounter(&state, static_cast<std::uint32_t>(worker) + 1U);
                return store.CommitTransaction(*snapshot, {chunk},
                    {chunkdb::TxnChunkWrite{.coord = chunk, .state = std::move(state)}});
            });
        }
        const bool all_paused = store.WaitForWalBoundarySyncPauseForTests();
        store.ResumeWalBoundarySyncForTests();
        for (auto& commit : commits) assert(commit.get() > 0U);
        assert(all_paused);
        for (std::size_t worker = 0; worker < commits.size(); ++worker) {
            assert(ReadCounter(store, coord(worker)) == static_cast<std::uint32_t>(worker) + 1U);
        }
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) return 2;
    const std::string_view test = argv[1];
    if (test == "--native") {
        return TestNativeSharedMutexInitialization();
    } else if (test == "--mutex") {
        TestSharedMutexFirstUse();
    } else if (test == "--eviction") {
        TestStoreEvictionFirstUse();
    } else if (test == "--wal-boundary") {
        TestWalBoundaryFirstUse();
    } else {
        return 2;
    }
}
