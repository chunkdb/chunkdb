// Transactions from many threads (docs/design/TRANSACTIONS_DESIGN.md), meant to run
// under TSan too: increments with retry on conflict end at exactly the
// number of acknowledged commits, transfers keep their total for every
// snapshot reader, and plain writes to the same chunks are never lost to a
// transaction that read the chunk before them.

#include <atomic>
#include <cassert>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <future>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/file_layout.hpp"
#include "txn_test_utils.hpp"

namespace {

using chunkdb::ChunkCoord;
using chunkdb::ChunkState;
using chunkdb::ChunkStore;
using chunkdb::TxnChunkWrite;
using chunkdb::test::ScopedTempDir;
using chunkdb::txn_test::Config;
using chunkdb::txn_test::CounterBits;
using chunkdb::txn_test::CounterOf;
using chunkdb::txn_test::HasTxnIntent;
using chunkdb::txn_test::Increment;
using chunkdb::txn_test::kTxnDuration;
using chunkdb::txn_test::ReadCounter;
using chunkdb::txn_test::ScopedEnv;
using chunkdb::txn_test::SetCounter;
using chunkdb::txn_test::Transfer;
using chunkdb::txn_test::WriteCounter;

constexpr int kIncrementThreads = 8;
constexpr int kIncrementsPerThread = 40;
constexpr std::size_t kCounterChunks = 3;
constexpr ChunkCoord kTransferA{5, 5};
constexpr ChunkCoord kTransferB{6, 5};
constexpr std::uint32_t kTransferTotal = 10'000;

void RunBarrierAndFailedTransactionBoundary(bool fail_commit_launch = false) {
    ScopedTempDir dir("chunkdb-txn-boundary-barrier");
    const auto config = Config(dir.path(), chunkdb::DurabilityMode::kRelaxed);
    const ChunkCoord coord{0, 0};
    {
        ChunkStore store(config);
        WriteCounter(store, coord, 1U);
        auto snapshot = store.BeginTxnSnapshot(kTxnDuration);
        auto state = store.ReadChunkStateAt(*snapshot, coord);
        SetCounter(&state, 2U);

        const ScopedEnv fail("CHUNKDB_FAILPOINT_WAL_BOUNDARY_FSYNC_EIO_ONCE", "1");
        std::future<bool> barrier;
        std::future<bool> commit;
        // An async future can join its worker on destruction. Release each
        // pause first, including when launching the second worker throws.
        const struct ResumePauses {
            ChunkStore& store;
            ~ResumePauses() {
                store.ResumeBarrierBeforeDrainForTests();
                store.ResumeWalBoundarySyncForTests();
                store.ResumeWalBoundaryFailureAfterUnlockForTests();
            }
        } resume{store};

        // The barrier has flushed pending WALs and released their chunk
        // locks before the transaction takes its rollback boundary.
        store.ArmBarrierBeforeDrainPauseForTests();
        barrier = std::async(std::launch::async, [&] {
            try {
                store.WalBarrier();
            } catch (const std::runtime_error& error) {
                return std::string_view(error.what()).starts_with("store is fail-closed");
            }
            return false;
        });
        if (!store.WaitForBarrierBeforeDrainForTests())
            throw std::runtime_error("barrier did not pause before draining");

        store.ArmWalBoundarySyncPauseForTests(/*after_failure=*/true);
        store.ArmWalBoundaryFailureAfterUnlockForTests();
        if (fail_commit_launch)
            throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again),
                "injected commit launch failure");
        commit = std::async(std::launch::async, [&] {
            try {
                (void)store.CommitTransaction(*snapshot, {coord}, {TxnChunkWrite{.coord = coord, .state = std::move(state)}});
            } catch (const std::runtime_error& error) {
                return std::string_view(error.what()).starts_with("the write was not applied: a WAL boundary sync failed:");
            }
            return false;
        });
        if (!store.WaitForWalBoundarySyncPauseForTests())
            throw std::runtime_error("failed WAL boundary did not pause with the shared lock");
        store.ResumeBarrierBeforeDrainForTests();
        if (!store.WaitForWalBoundarySyncWaiterForTests())
            throw std::runtime_error("barrier did not wait for the shared WAL boundary lock");
        store.ResumeWalBoundarySyncForTests();

        if (!store.WaitForWalBoundaryFailureAfterUnlockForTests())
            throw std::runtime_error("failed WAL boundary did not pause after releasing the shared lock");
        // A fence set only by the outer handler is still invisible. Check
        // the barrier's result while that handler is paused.
        if (barrier.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
            throw std::runtime_error("barrier did not finish after the shared lock was released");
        if (!barrier.get())
            throw std::runtime_error("barrier succeeded before the failed WAL boundary handler resumed");
        store.ResumeWalBoundaryFailureAfterUnlockForTests();

        assert(commit.get());
        assert(!HasTxnIntent(dir.path()));
    }
    ChunkStore reopened(config);
    assert(ReadCounter(reopened, coord) == 1U);
}

void TestBarrierResumedOnCommitLaunchFailure() {
    try {
        RunBarrierAndFailedTransactionBoundary(/*fail_commit_launch=*/true);
        assert(false);
    } catch (const std::system_error& error) {
        assert(error.code() == std::errc::resource_unavailable_try_again);
        assert(std::string_view(error.what()).starts_with("injected commit launch failure"));
    }
}

int ReenterSharedMutex() {
#ifdef CHUNKDB_CHECK_SHARED_MUTEX_OWNERS
    // Give the parent a portable way to distinguish SIGABRT from a failed
    // launch, an exception, or an ordinary return.
    if (std::signal(SIGABRT, [](int) { std::_Exit(86); }) == SIG_ERR) return 2;
    auto mutex = chunkdb::detail::MakeCheckedSharedMutex("txn_concurrency_test_mutex");
    mutex.lock();
    mutex.lock_shared();
#endif
    return 2;
}

[[noreturn]] void AbortWithoutOwnerCheck() {
    // The default terminate handler aborts from the C++ runtime.
    std::terminate();
}

void TestConcurrentFirstIntent(bool conditional_creator) {
    ScopedTempDir dir("chunkdb-concurrent-first-intent");
    const auto config = Config(dir.path());
    const ChunkCoord other{0, 0};
    {
        ChunkStore store(config);
        const auto intents = chunkdb::ConditionalIntentDirectory(store.data_dir());
        for (const auto coord : {other, kTransferA, kTransferB}) {
            WriteCounter(store, coord, 10U);
            assert(std::filesystem::exists(chunkdb::ChunkWalPath(store.data_dir(), store.geometry(), coord)));
            // Leave a durable boundary in memory so the racing writer won't
            // incidentally sync the table again while preparing its WALs.
            ScopedEnv stop("CHUNKDB_FAILPOINT_TXN_BOUNDARY_FAIL_ONCE", "1");
            assert(chunkdb::txn_test::Throws([&] { (void)Increment(store, coord); }));
        }
        assert(!std::filesystem::exists(intents));
        const auto conditional = [&] {
            auto state = store.ReadChunkState(other);
            SetCounter(&state, 11U);
            assert(store.WriteChunkState(other, state, state.version).ok);
        };
        const auto transaction = [&] { assert(Transfer(store, kTransferA, kTransferB, 1U) > 0U); };
        bool paused = false;
        bool linked = false;
        bool published = false;
        struct ResetHooks {
            ~ResetHooks() {
                chunkdb::SetBeforeDirectorySyncHookForTests({});
                chunkdb::SetDirectorySyncObserverForTests({});
            }
        } reset;
        chunkdb::SetDirectorySyncObserverForTests([&](const auto& path) {
            if (path == store.data_dir() && std::filesystem::exists(intents)) linked = true;
            if (path == intents && !std::filesystem::is_empty(intents)) {
                assert(linked);
                published = true;
            }
        });
        chunkdb::SetBeforeDirectorySyncHookForTests([&](const auto& path) {
            if (paused || path != store.data_dir() || !std::filesystem::exists(intents)) return;
            // The creator stops between mkdir and the parent sync. A second
            // writer on disjoint chunks sees the name and must sync it itself.
            paused = true;
            assert(!linked && std::filesystem::is_empty(intents));
            std::async(std::launch::async, [&] {
                if (conditional_creator) transaction();
                else conditional();
            }).get();
            assert(published);
        });
        if (conditional_creator) conditional();
        else transaction();
        assert(paused && std::filesystem::is_empty(intents));
    }
    ChunkStore reopened(config);
    assert(ReadCounter(reopened, other) == 11U);
    assert(ReadCounter(reopened, kTransferA) == 9U && ReadCounter(reopened, kTransferB) == 11U);
}

void TestConcurrentTransactions(chunkdb::DurabilityMode mode) {
    ScopedTempDir dir("chunkdb-txn-concurrency");
    auto config = Config(dir.path(), mode);
    config.max_loaded_chunks = 8;  // evictions while transactions run
    std::vector<std::atomic<std::uint32_t>> acknowledged(kCounterChunks);
    std::atomic<std::uint32_t> last_plain{0};
    {
        ChunkStore store(config);
        WriteCounter(store, kTransferA, kTransferTotal);
        WriteCounter(store, kTransferB, 0);

        std::atomic<bool> stop{false};
        std::vector<std::thread> threads;
        for (int t = 0; t < kIncrementThreads; ++t) {
            threads.emplace_back([&, t] {
                std::mt19937 random(static_cast<unsigned>(t));
                for (int i = 0; i < kIncrementsPerThread; ++i) {
                    const std::size_t counter = random() % kCounterChunks;
                    if (Increment(store, ChunkCoord{static_cast<std::int64_t>(counter), 0}) > 0U) {
                        acknowledged[counter].fetch_add(1);
                    }
                }
            });
        }
        // Transfers between two other chunks, and snapshot readers that
        // must always see their total.
        std::vector<std::thread> background;
        for (int t = 0; t < 2; ++t) {
            background.emplace_back([&, t] {
                std::mt19937 random(static_cast<unsigned>(100 + t));
                while (!stop.load()) {
                    if (random() % 2 == 0) {
                        (void)Transfer(store, kTransferA, kTransferB, 1 + random() % 20);
                    } else {
                        (void)Transfer(store, kTransferB, kTransferA, 1 + random() % 20);
                    }
                }
            });
        }
        background.emplace_back([&] {
            while (!stop.load()) {
                auto snapshot = store.BeginTxnSnapshot(kTxnDuration);
                const auto area = store.ReadChunkRangeAt(*snapshot, kTransferA.x, kTransferA.y, kTransferB.x, kTransferB.y);
                std::uint32_t sum = 0;
                for (const auto& entry : area) {
                    sum += CounterOf(ChunkState{
                        .version = entry.version,
                        .payload = entry.payload,
                        .presence_bitmap = entry.presence_bitmap,
                        .vars = {},
                    });
                }
                assert(sum == kTransferTotal);
            }
        });
        // Plain writes to another block of the counter chunks: a
        // transaction that read a chunk before such a write conflicts
        // instead of writing its old copy back.
        background.emplace_back([&] {
            std::uint32_t value = 0;
            while (!stop.load()) {
                ++value;
                for (std::size_t counter = 0; counter < kCounterChunks; ++counter) {
                    store.SetBlockBits(static_cast<std::int64_t>(counter) * 4 + 1, 0, CounterBits(value));
                }
                last_plain.store(value);
            }
        });
        // The plain-written block only ever grows: a transaction writing back
        // a copy older than a plain write would take it back.
        background.emplace_back([&] {
            std::vector<std::string> highest(kCounterChunks, CounterBits(0));
            const auto value_of = [](const std::string& bits) {
                std::uint32_t value = 0;
                for (std::size_t i = 0; i < bits.size(); ++i) {
                    value |= static_cast<std::uint32_t>(bits[i] == '1') << i;
                }
                return value;
            };
            while (!stop.load()) {
                for (std::size_t counter = 0; counter < kCounterChunks; ++counter) {
                    const auto bits = store.GetBlockBits(static_cast<std::int64_t>(counter) * 4 + 1, 0);
                    assert(value_of(bits) >= value_of(highest[counter]));
                    highest[counter] = bits;
                }
            }
        });
        // Unrelated chunks loaded and written, pushing others out of the
        // cache.
        background.emplace_back([&] {
            std::uint32_t value = 0;
            while (!stop.load()) {
                WriteCounter(store, ChunkCoord{20 + static_cast<std::int64_t>(value % 12), 3}, value);
                ++value;
            }
        });
        for (auto& thread : threads) {
            thread.join();
        }
        stop.store(true);
        for (auto& thread : background) {
            thread.join();
        }

        for (std::size_t counter = 0; counter < kCounterChunks; ++counter) {
            const ChunkCoord coord{static_cast<std::int64_t>(counter), 0};
            const auto value = ReadCounter(store, coord);
            if (value != acknowledged[counter].load()) {
                std::fprintf(stderr, "counter %zu is %u after %u acknowledged increments\n", counter, value,
                             acknowledged[counter].load());
                assert(false);
            }
            assert(store.GetBlockBits(coord.x * 4 + 1, 0) == CounterBits(last_plain.load()));
        }
        std::uint32_t total = 0;
        for (const auto& coord : {kTransferA, kTransferB}) {
            total += ReadCounter(store, coord);
        }
        assert(total == kTransferTotal);
        assert(store.TxnRegisteredCountForTests() == 0U);
        assert(store.TxnKeptStateCountForTests() == 0U);
    }
    ChunkStore reopened(config);
    std::uint32_t sum = 0;
    for (std::size_t counter = 0; counter < kCounterChunks; ++counter) {
        sum += ReadCounter(reopened, ChunkCoord{static_cast<std::int64_t>(counter), 0});
    }
    assert(sum == static_cast<std::uint32_t>(kIncrementThreads * kIncrementsPerThread));
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--shared-mutex-reentry-child") return ReenterSharedMutex();
    if (argc == 2 && std::string_view(argv[1]) == "--native-abort-child") AbortWithoutOwnerCheck();

    RunBarrierAndFailedTransactionBoundary();
    TestBarrierResumedOnCommitLaunchFailure();
    TestConcurrentFirstIntent(true);
    TestConcurrentFirstIntent(false);
    TestConcurrentTransactions(chunkdb::DurabilityMode::kRelaxed);
    TestConcurrentTransactions(chunkdb::DurabilityMode::kFsyncWal);
    TestConcurrentTransactions(chunkdb::DurabilityMode::kFsyncCheckpoint);
    return 0;
}
