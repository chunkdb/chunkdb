// Server-wide byte budgets (--cache-max-bytes, --feed-total-bytes,
// --txn-history-total-bytes), the free-disk floor, the max_disk_bytes table
// option, and the outcome of ENOSPC in each durability mode.

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <latch>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <unistd.h>
#endif

#include "chunkdb/engine.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "backup_metadata_test_access.hpp"
#include "change_feed.hpp"
#include "chunk_store_internal.hpp"
#include "feed_protocol.hpp"
#include "maintenance_pool.hpp"
#include "shared_durability_log.hpp"
#include "store_manifest.hpp"
#include "table_stats.hpp"
#include "txn_test_utils.hpp"

namespace {
using namespace chunkdb;
using namespace std::chrono_literals;
using Parameters = std::vector<std::optional<std::string>>;

struct Fixture {
    test::ScopedTempDir directory{"chunkdb-byte-budgets"};
    CatalogConfig config;
    std::filesystem::path backup_dir{};
    std::optional<std::uint64_t> available;
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    SessionState session;

    explicit Fixture(DurabilityMode mode = DurabilityMode::kRelaxed) {
        config.data_dir = directory.path();
        config.background_maintenance = false;
        config.feed_linger = 0ms;
        config.disk_check_interval = 1h;
        config.default_options.durability_mode = mode;
        config.shared_durability_log_for_new_tables = false;
        config.default_options.checkpoint_update_interval = 1000000U;
        config.default_options.checkpoint_wal_bytes = 1000000U;
        config.default_options.wal_group_commit_updates = 1U;
    }
    void Open() {
        catalog = std::make_shared<TableCatalog>(config);
        catalog->SetDiskSpaceProbeForTests([this](const std::filesystem::path&) { return available; });
        engine = std::make_unique<CommandEngine>(
            EngineConfig{.require_auth = false, .backup_dir = backup_dir, .txn_max_duration = txn_test::kTxnDuration},
            catalog);
        session = {};
        assert(Run("HELLO 3").starts_with("%"));
    }
    void Reopen() {
        engine.reset();
        catalog.reset();
        Open();
    }
    std::string Run(std::string_view statement, const Parameters& parameters = {}) {
        return engine->Execute(session, std::string(statement) + "\r\n", parameters);
    }
    std::string Run(SessionState& other, std::string_view statement) {
        return engine->Execute(other, std::string(statement) + "\r\n", {});
    }
    SessionState NewSession() {
        SessionState other;
        assert(Run(other, "HELLO 3").starts_with("%"));
        return other;
    }
};

void Expect(const std::string& actual, std::string_view prefix) {
    if (!actual.starts_with(prefix)) {
        std::cerr << "expected a reply starting with " << prefix << ", received " << actual;
        assert(false);
    }
}

// The cache byte limit evicts across tables, coldest first, as the chunk
// count limit does, and evicted chunks read back from their files.
void CacheBytesBoundAllTables() {
    Fixture f;
    f.Open();
    assert(f.Run("CREATE TABLE a (n u32) CHUNK 4 x 4 LARGE 2 x 2") == "+OK\r\n");
    assert(f.Run("CREATE TABLE b (n u32) CHUNK 4 x 4 LARGE 2 x 2") == "+OK\r\n");
    // One chunk's charge, measured, sets a limit of about eight chunks.
    Expect(f.Run("SET BLOCK 0 0 IN a n=1"), ":");
    const auto one = f.catalog->resources()->CacheBytes();
    assert(one > 0U);
    f.config.byte_limits.cache_max_bytes = one * 8U;
    f.Reopen();
    const auto& resources = *f.catalog->resources();
    assert(resources.max_cache_bytes() == one * 8U);
    for (int i = 0; i < 40; ++i) {
        Expect(f.Run("SET BLOCK " + std::to_string(i * 4) + " 0 IN a n=" + std::to_string(i + 1)), ":");
        assert(resources.CacheBytes() <= resources.max_cache_bytes() + one);
    }
    const auto loaded_a = [&] { return f.catalog->Require("a")->Acquire()->store().ApproxLoadedChunkCount(); };
    const auto a_before = loaded_a();
    assert(a_before <= 9U);
    for (int i = 0; i < 40; ++i) {
        Expect(f.Run("SET BLOCK " + std::to_string(i * 4) + " 4 IN b n=" + std::to_string(i + 1)), ":");
        assert(resources.CacheBytes() <= resources.max_cache_bytes() + one);
    }
    // Table b's loads took the memory of table a's colder chunks.
    assert(loaded_a() < a_before);
    for (int i = 0; i < 40; ++i)
        assert(f.Run("GET BLOCK " + std::to_string(i * 4) + " 0 FROM a") == "*1\r\n:" + std::to_string(i + 1) + "\r\n");
    // Without the byte limit the same chunks stay cached.
    f.config.byte_limits.cache_max_bytes = 0U;
    f.Reopen();
    for (int i = 0; i < 40; ++i) Expect(f.Run("GET BLOCK " + std::to_string(i * 4) + " 0 FROM a"), "*1");
    assert(loaded_a() == 40U);
}

// COMPACT TOMBSTONES checkpoints chunks that are not cached through temporary
// copies outside the cache; they never count toward the cache bytes.
void OffCacheCheckpointsLeaveCacheBytes() {
    Fixture f;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    for (int i = 0; i < 30; ++i) Expect(f.Run("SET BLOCK " + std::to_string(i * 4) + " 0 IN t n=1"), ":");
    for (int i = 0; i < 10; ++i) Expect(f.Run("DELETE BLOCK " + std::to_string(i * 4) + " 0 FROM t"), ":");
    f.Reopen();
    const auto before = f.catalog->resources()->CacheBytes();
    Expect(f.Run("COMPACT TOMBSTONES t BEFORE 30"), ":");
    assert(f.catalog->resources()->CacheBytes() == before);
    assert(f.Run("GET BLOCK 40 0 FROM t") == "*1\r\n:1\r\n");
}

struct CheckpointEvictionTurns {
    std::latch parked{1};
    std::latch release{1};
    std::latch completed{1};
    unsigned turns = 0U;
};

CheckpointEvictionTurns* checkpoint_eviction_turns = nullptr;

void ObserveCheckpointEvictionTurn() {
    auto& turns = *checkpoint_eviction_turns;
    if (++turns.turns == 1U) {
        turns.parked.count_down();
        turns.release.wait();
    } else if (turns.turns == 2U) {
        turns.completed.count_down();
    }
}

void CheckpointGrowthQueuesEviction(bool fence_before_eviction) {
    CheckpointEvictionTurns turns;
    Fixture f;
    f.config.maintenance_workers = 1U;
    f.config.byte_limits.cache_max_bytes = 8192U;
    f.config.default_options.checkpoint_update_interval = 2U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u8, note text(32768)) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1, note='small'"), ":");
    // An update interval of two triggers at three mutations with hysteresis.
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), ":");
    const auto table = f.catalog->Require("t");
    assert(table->Acquire()->store().RuntimeStats().checkpoints == 0U);
    const auto& resources = *f.catalog->resources();
    assert(resources.CacheBytes() < resources.max_cache_bytes());

    // Park the only worker after FLUSH WAL, so the inline checkpoint can
    // finish and release the chunk before the queued pass picks its victims.
    struct ResetTurnHook {
        std::latch* release = nullptr;
        ~ResetTurnHook() {
            MaintenancePool::SetTurnEndHookForTests(nullptr);
            if (release) release->count_down();
        }
    } reset{&turns.release};
    checkpoint_eviction_turns = &turns;
    MaintenancePool::SetTurnEndHookForTests(&ObserveCheckpointEvictionTurn);
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
    turns.parked.wait();
    Expect(f.Run("SET BLOCK 0 0 IN t note='" + std::string(16384U, 'x') + "'"), ":");
    {
        const auto lease = table->Acquire();
        assert(lease->store().RuntimeStats().checkpoints == 1U);
        assert(resources.CacheBytes() > resources.max_cache_bytes());
        assert(lease->store().LoadedChunkBytes() == resources.CacheBytes());
    }
    if (fence_before_eviction) {
        // Run this barrier directly while the pool worker is still parked.
        txn_test::ScopedEnv failed("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE", "1");
        bool unknown = false;
        try { table->Acquire()->store().WalBarrier(); }
        catch (const WriteOutcomeUnknownError&) { unknown = true; }
        assert(unknown && f.catalog->Fence("t"));
    }
    reset.release = nullptr;
    turns.release.count_down();
    turns.completed.wait();
    const auto lease = table->Acquire();
    const auto stats = lease->store().RuntimeStats();
    if (fence_before_eviction) {
        assert(resources.CacheBytes() > resources.max_cache_bytes() && stats.evictions == 0U);
    } else {
        assert(resources.CacheBytes() <= resources.max_cache_bytes() && stats.evictions == 1U);
        assert(lease->store().LoadedChunkBytes() == 0U);
    }
}

// A failed sync in FLUSH WAL leaves the table fail-closed: a retried sync
// could succeed after the system dropped the data it was to write.
void BarrierSyncFailureFailsClosed() {
    Fixture f;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    {
        txn_test::ScopedEnv failed("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE", "1");
        Expect(f.Run("FLUSH WAL"), "-ERR OUTCOME_UNKNOWN stage=barrier_sync ");
    }
    Expect(f.Run("FLUSH WAL"), "-ERR ");
    Expect(f.Run("SET BLOCK 4 0 IN t n=2"), "-ERR ");
    assert(f.Run("RECOVER TABLE t") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 4 0 IN t n=2"), ":");
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
    assert(f.Run("GET BLOCK 4 0 FROM t") == "*1\r\n:2\r\n");
}

class BarrierArrival {
    enum class State { kPending, kArrived, kFinished };

  public:
    void Arrive() noexcept { Signal(State::kArrived); }

    std::future<void> Launch(ChunkStore& store) {
        return std::async(std::launch::async, [this, &store] {
            const struct Completion {
                BarrierArrival& arrival;
                ~Completion() { arrival.Signal(State::kFinished); }
            } completion{*this};
            store.WalBarrier();
        });
    }

    void Wait(std::future<void>& worker, const char* missing_event) {
        state_.wait(State::kPending, std::memory_order_acquire);
        if (state_.load(std::memory_order_relaxed) == State::kArrived) return;
        // Surface the worker's exception even if it never reached the hook.
        worker.get();
        throw std::runtime_error(missing_event);
    }

  private:
    void Signal(State state) noexcept {
        auto pending = State::kPending;
        if (state_.compare_exchange_strong(pending, state, std::memory_order_release, std::memory_order_relaxed))
            state_.notify_one();
    }

    std::atomic<State> state_{State::kPending};
};

void RunQueuedBarriers(ChunkStore& store) {
    BarrierArrival before_sync;
    BarrierArrival contended;
    const std::function<void(BarrierTestPoint)> pause_hook = [&](BarrierTestPoint point) {
        if (point == BarrierTestPoint::kBeforeSyncPause) before_sync.Arrive();
    };
    const std::function<void(BarrierTestPoint)> contention_hook = [&](BarrierTestPoint point) {
        if (point == BarrierTestPoint::kLockContended) contended.Arrive();
    };
    std::future<void> first;
    std::future<void> second;
    const struct ResetBarrierHooks {
        ChunkStore& store;
        ~ResetBarrierHooks() {
            SetBarrierHookForTests(nullptr);
            store.ResumeBarrierBeforeSyncForTests();
        }
    } reset{store};
    SetBarrierHookForTests(&pause_hook);
    store.ArmBarrierBeforeSyncPauseForTests();
    first = before_sync.Launch(store);
    before_sync.Wait(first, "first WAL barrier finished before its sync pause");
    SetBarrierHookForTests(&contention_hook);
    second = contended.Launch(store);
    contended.Wait(second, "second WAL barrier finished without contending for the serialization lock");
    store.ResumeBarrierBeforeSyncForTests();
    try {
        first.get();
        assert(false);
    } catch (const WriteOutcomeUnknownError& error) {
        assert(error.stage() == "barrier_sync");
    }
    try {
        second.get();
        assert(false);
    } catch (const std::runtime_error& error) {
        assert(std::string_view(error.what()).starts_with("store is fail-closed"));
    }
}

void QueuedBarrierObservesSyncFailure() {
    Fixture f;
    f.config.default_options.wal_group_commit_updates = 8U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    auto lease = f.catalog->Require("t")->Acquire();
    txn_test::ScopedEnv failed("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE", "1");
    RunQueuedBarriers(lease->store());
}

void BarrierFailureBeforePauseKeepsAcknowledgedWrite() {
    Fixture f;
    f.config.default_options.wal_group_commit_updates = 8U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    {
        auto lease = f.catalog->Require("t")->Acquire();
        txn_test::ScopedEnv full("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE", "1");
        try {
            RunQueuedBarriers(lease->store());
            assert(false);
        } catch (const std::system_error& error) {
            assert(error.code() == std::errc::no_space_on_device);
            assert(std::string_view(error.what()).starts_with("injected ENOSPC while appending to WAL"));
        }
        assert(lease->store().RuntimeStats().wal_batch_flushes == 0U);
    }
    assert(!f.catalog->Fence("t"));
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    Expect(f.Run("SET BLOCK 1 0 IN t n=2"), ":");
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
    assert(f.catalog->Require("t")->Acquire()->store().RuntimeStats().wal_batch_flushes == 1U);
    f.Reopen();
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("GET BLOCK 1 0 FROM t") == "*1\r\n:2\r\n");
}

void BarrierBatchSyncFailureFailsClosed() {
    Fixture f;
    f.config.default_options.wal_group_commit_updates = 8U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    assert(f.Run("BEGIN") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), "_");
    Expect(f.Run("COMMIT"), ":");
    // COMMIT left a durable boundary. The next relaxed write stays in a
    // batch, which this barrier syncs in its first phase.
    Expect(f.Run("SET BLOCK 1 0 IN t n=2"), ":");
    {
        txn_test::ScopedEnv failed("CHUNKDB_FAILPOINT_WAL_BATCH_FSYNC_EIO_ONCE", "1");
        Expect(f.Run("FLUSH WAL"), "-ERR OUTCOME_UNKNOWN stage=barrier_sync ");
    }
    Expect(f.Run("FLUSH WAL"), "-ERR INTERNAL ");
    Expect(f.Run("SET BLOCK 2 0 IN t n=3"), "-ERR INTERNAL ");
}

void MultiTableBarrierFailures(std::string_view statement, bool sync_first) {
    Fixture f;
    f.config.maintenance_workers = 1U;
    f.Open();
    const std::string definite = sync_first ? "beta" : "alpha";
    const std::string unknown = sync_first ? "alpha" : "beta";
    assert(f.Run("CREATE TABLE " + definite + " (n u32) CHUNK 4 x 4 WITH wal_group_commit_updates = 2") == "+OK\r\n");
    assert(f.Run("CREATE TABLE " + unknown + " (n u32) CHUNK 4 x 4 WITH wal_group_commit_updates = 1") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN " + definite + " n=1"), ":");
    Expect(f.Run("SET BLOCK 0 0 IN " + unknown + " n=1"), ":");
    const bool runs_all = statement == "FLUSH WAL";
    const bool expect_unknown = runs_all || sync_first;
    {
        // The definite table still has a batch. Its append fails before it
        // can consume the sync failpoint, which the other table reaches.
        txn_test::ScopedEnv full("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE", "1");
        txn_test::ScopedEnv sync("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE", "1");
        if (expect_unknown) {
            Expect(f.Run(statement), "-ERR OUTCOME_UNKNOWN stage=barrier_sync table=" + unknown + " ");
        } else {
            Expect(f.Run(statement), "-ERR DISK_FULL reason=disk_full ");
        }
        const auto* append_left = std::getenv("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE");
        const bool append_consumed = append_left == nullptr || append_left[0] == '\0';
        assert(append_consumed == (runs_all || !sync_first));
    }
    assert(f.catalog->Fence(unknown).has_value() == expect_unknown && !f.catalog->Fence(definite));
    if (expect_unknown) {
        Expect(f.Run("SET BLOCK 1 0 IN " + unknown + " n=2"), "-ERR INTERNAL ");
        assert(f.Run("RECOVER TABLE " + unknown) == "+OK\r\n");
    }
    Expect(f.Run("SET BLOCK 1 0 IN " + definite + " n=2"), ":");
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
}

void EvictionOpenStreamRepairFailureIsInternal() {
    Fixture f;
    f.config.max_loaded_chunks = 1U;
    f.config.default_options.wal_group_commit_updates = 2U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    Expect(f.Run("SET BLOCK 1 0 IN t n=2"), ":");
    assert(f.catalog->resources()->OpenWalStreamCount() == 1U);
    Expect(f.Run("SET BLOCK 2 0 IN t n=3"), ":");
    {
        txn_test::ScopedEnv full("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE", "1");
        txn_test::ScopedEnv repair("CHUNKDB_FAILPOINT_WAL_RESIZE_FAIL_ONCE", "1");
        Expect(f.Run("SET BLOCK 4 0 IN t n=4"), "-ERR INTERNAL ");
    }
    assert(f.Run("GET BLOCK 4 0 FROM t") == "_\r\n");
    Expect(f.Run("SET BLOCK 4 0 IN t n=4"), "-ERR INTERNAL ");
}

void EvictionTemporaryStreamAppendFailure(const char* failpoint, std::string_view reply, bool repair_fails = false) {
    Fixture f;
    f.config.max_loaded_chunks = 1U;
    f.config.default_options.wal_group_commit_updates = 8U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    assert(f.catalog->resources()->OpenWalStreamCount() == 0U);
    {
        txn_test::ScopedEnv append(failpoint, "1");
        std::optional<txn_test::ScopedEnv> repair;
        if (repair_fails) repair.emplace("CHUNKDB_FAILPOINT_WAL_REMOVE_FAIL_ONCE", "1");
        Expect(f.Run("SET BLOCK 4 0 IN t n=2"), reply);
    }
    assert(f.catalog->resources()->OpenWalStreamCount() == 0U);
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.catalog->Fence("t").has_value() == repair_fails);
    if (repair_fails) {
        Expect(f.Run("SET BLOCK 0 0 IN t n=3"), "-ERR INTERNAL ");
        return;
    }
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
    f.Reopen();
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("GET BLOCK 4 0 FROM t") == "_\r\n");
}

enum class BoundaryFault { kAppendRepair, kSync };

void WriteWithFailedBoundaryIsUnapplied(bool transaction, BoundaryFault fault) {
    Fixture f;
    f.config.default_options.wal_group_commit_updates = 8U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4 CHUNK COLUMNS (owner u8 DEFAULT 0)") == "+OK\r\n");
    const auto original_write = f.Run("SET BLOCK 0 0 IN t n=1");
    Expect(original_write, ":");
    const auto version = original_write.substr(1U, original_write.size() - 3U);
    const auto original_chunk = f.Run("GET CHUNK 0 0 FROM t");
    Expect(original_chunk, "$");
    const auto write = "SET CHUNK 0 0 IN t META owner = 7";
    if (transaction) {
        assert(f.Run("BEGIN") == "+OK\r\n");
        assert(f.Run(write) == "_\r\n");
    }
    assert(f.catalog->resources()->OpenWalStreamCount() == 0U);
    {
        // The first on-disk WAL contains only the earlier acknowledgement.
        const char* failpoint = fault == BoundaryFault::kSync
            ? "CHUNKDB_FAILPOINT_WAL_BOUNDARY_FSYNC_EIO_ONCE"
            : "CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE";
        txn_test::ScopedEnv failure(failpoint, "1");
        std::optional<txn_test::ScopedEnv> repair;
        if (fault == BoundaryFault::kAppendRepair) repair.emplace("CHUNKDB_FAILPOINT_WAL_REMOVE_FAIL_ONCE", "1");
        Expect(f.Run(transaction ? "COMMIT" : std::string(write) + " IF VERSION " + version), "-ERR INTERNAL ");
        const char* remaining = std::getenv(failpoint);
        assert(remaining == nullptr || remaining[0] == '\0');
    }
    const auto wal_opens = f.catalog->Require("t")->Acquire()->store().WalOpenCountForTests();
    assert(wal_opens == (transaction ? 0U : 1U));
    assert(f.Run("GET CHUNK 0 0 FROM t") == original_chunk);
    Expect(f.Run("SET BLOCK 4 0 IN t n=2"), "-ERR INTERNAL ");
    Expect(f.Run("FLUSH WAL"), "-ERR INTERNAL ");
    assert(f.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("GET CHUNK 0 0 FROM t") == original_chunk);
    assert(f.Run("GET BLOCK 4 0 FROM t") == "_\r\n");
}

void ConditionalWalRepairFailureIsUnknown() {
    Fixture f(DurabilityMode::kFsyncWal);
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4 CHUNK COLUMNS (owner u8 DEFAULT 0)") == "+OK\r\n");
    const auto original_write = f.Run("SET BLOCK 0 0 IN t n=1");
    Expect(original_write, ":");
    const auto version = original_write.substr(1U, original_write.size() - 3U);
    const auto original_chunk = f.Run("GET CHUNK 0 0 FROM t");
    Expect(original_chunk, "$");
    const auto intents = ConditionalIntentDirectory(f.catalog->Require("t")->Acquire()->store().data_dir());
    {
        constexpr const char* repair_failpoint = "CHUNKDB_FAILPOINT_WAL_RESIZE_FAIL_ONCE";
        txn_test::ScopedEnv append("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE", "1");
        txn_test::ScopedEnv repair(repair_failpoint, "1");
        Expect(f.Run("SET CHUNK 0 0 IN t META owner = 7 IF VERSION " + version), "-ERR OUTCOME_UNKNOWN stage=wal_append_repair ");
        const char* remaining = std::getenv(repair_failpoint);
        assert(remaining == nullptr || remaining[0] == '\0');
    }
    assert(!std::filesystem::exists(intents));
    assert(f.Run("GET CHUNK 0 0 FROM t") == original_chunk);
    assert(f.catalog->Fence("t").has_value());
    assert(f.Run("RECOVER TABLE t") == "+OK\r\n");
    // The whole frame stayed in the WAL, so recovery applied it.
    const auto recovered_chunk = f.Run("GET CHUNK 0 0 FROM t");
    Expect(recovered_chunk, "$");
    assert(recovered_chunk != original_chunk);
}

void FencedReadAndRecoveryKeepUnrelatedBatch() {
    Fixture f;
    f.config.max_loaded_chunks = 3U;
    f.config.default_options.wal_group_commit_updates = 8U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4 CHUNK COLUMNS (owner u8 DEFAULT 0)") == "+OK\r\n");
    // This dirty chunk is colder than the clean eviction candidate.
    Expect(f.Run("SET BLOCK 4 0 IN t n=2"), ":");
    assert(f.Run("GET CHUNK 12 0 FROM t") == "_\r\n");
    const auto write = f.Run("SET BLOCK 0 0 IN t n=1");
    Expect(write, ":");
    const auto version = write.substr(1U, write.size() - 3U);
    {
        txn_test::ScopedEnv sync("CHUNKDB_FAILPOINT_WAL_BOUNDARY_FSYNC_EIO_ONCE", "1");
        Expect(f.Run("SET CHUNK 0 0 IN t META owner = 7 IF VERSION " + version), "-ERR INTERNAL ");
    }
    const auto table = f.catalog->Require("t");
    const auto before = table->Acquire()->store().RuntimeStats().evictions;
    assert(f.Run("GET CHUNK 8 0 FROM t") == "_\r\n");
    assert(table->Acquire()->store().RuntimeStats().evictions > before);
    assert(f.Run("GET BLOCK 4 0 FROM t") == "*1\r\n:2\r\n");
    assert(f.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(f.Run("GET BLOCK 4 0 FROM t") == "*1\r\n:2\r\n");
}

// Past the server-wide history total, a write that must keep a state ends
// the oldest transactions of its own table; another table's transactions
// keep their snapshots.
void TxnHistoryTotal() {
    Fixture f;
    f.config.byte_limits.txn_history_total_bytes = 1U;
    f.Open();
    assert(f.Run("CREATE TABLE a (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN a n=1"), ":");
    assert(f.catalog->resources()->txn_history_budget()->limit() == 1U);
    {
        // Nothing fits: the reader's snapshot ends, the write succeeds.
        auto r = f.NewSession();
        assert(f.Run(r, "BEGIN") == "+OK\r\n");
        Expect(f.Run(r, "GET BLOCK 0 0 FROM a"), "*1\r\n:1");
        Expect(f.Run("SET BLOCK 0 0 IN a n=2"), ":");
        Expect(f.Run(r, "GET BLOCK 0 0 FROM a"), "-ERR CONFLICT reason=history_limit");
        assert(f.Run(r, "ROLLBACK") == "+OK\r\n");
        assert(f.catalog->resources()->txn_history_budget()->used() == 0U);
    }
    // Room for a few states: table a holds them, table b's write must keep
    // one more and ends b's reader, while a's reader keeps its snapshot.
    f.config.byte_limits.txn_history_total_bytes = 4096U;
    f.Reopen();
    assert(f.Run("CREATE TABLE b (n u32) CHUNK 4 x 4") == "+OK\r\n");
    const auto& budget = *f.catalog->resources()->txn_history_budget();
    auto a_reader = f.NewSession();
    assert(f.Run(a_reader, "BEGIN") == "+OK\r\n");
    Expect(f.Run(a_reader, "GET BLOCK 0 0 FROM a"), "*1\r\n:2");
    std::size_t per_state = 0U;
    int chunk = 0;
    for (;; ++chunk) {
        const auto before = budget.used();
        if (per_state != 0U && before + per_state > budget.limit()) break;
        Expect(f.Run("SET BLOCK " + std::to_string(chunk * 4) + " 0 IN a n=9"), ":");
        if (per_state == 0U) per_state = budget.used() - before;
        assert(per_state > 0U && budget.used() == before + per_state);
    }
    assert(chunk >= 2);
    auto b_reader = f.NewSession();
    assert(f.Run(b_reader, "BEGIN") == "+OK\r\n");
    assert(f.Run(b_reader, "GET BLOCK 0 0 FROM b") == "_\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN b n=5"), ":");
    assert(budget.used() <= budget.limit());
    Expect(f.Run(b_reader, "GET BLOCK 0 0 FROM b"), "-ERR CONFLICT reason=history_limit");
    // a's reader still reads its snapshot.
    Expect(f.Run(a_reader, "GET BLOCK 0 0 FROM a"), "*1\r\n:2");
    assert(f.Run(a_reader, "GET BLOCK 4 0 FROM a") == "_\r\n");
    assert(f.Run(a_reader, "ROLLBACK") == "+OK\r\n");
    assert(f.Run(b_reader, "ROLLBACK") == "+OK\r\n");
    assert(budget.used() == 0U);
}

class ParkFeedSender final : public FeedTestHook {
  public:
    ParkFeedSender(std::latch& parked, std::latch& release) : parked_(parked), release_(release) {}

    void Run(Point point, std::uint64_t) override {
        if (point != Point::kBeforeMergeDrain || std::exchange(entered_, true)) return;
        parked_.count_down();
        release_.wait();
    }

  private:
    std::latch& parked_;
    std::latch& release_;
    bool entered_ = false;
};

FeedOptions NotifyFeedPublication(std::latch& published) {
    FeedOptions options;
    options.notify = [&published, notified = false]() mutable {
        if (!std::exchange(notified, true)) published.count_down();
    };
    return options;
}

void TinyFeedBudgetForcesResync() {
    std::latch published{1};
    Fixture f;
    f.config.byte_limits.feed_total_bytes = 1U;
    f.Open();
    assert(f.Run("CREATE TABLE a (n u32) CHUNK 4 x 4") == "+OK\r\n");
    const auto table = f.catalog->Require("a");
    auto watch = table->SubscribeFeed(NotifyFeedPublication(published));
    Expect(f.Run("SET BLOCK 0 0 IN a n=1"), ":");
    published.wait();
    const auto entry = watch->Next();
    assert(entry && entry->kind == FeedEntry::Kind::kResync);
    watch.reset();
    table->StopFeed();
    assert(f.catalog->resources()->feed_budget()->used() == 0U);
}

void FeedsShareBudget(bool saturate) {
    std::latch parked{2};
    std::latch release{1};
    std::latch a_published{1};
    std::latch b_published{1};
    ParkFeedSender a_sender(parked, release);
    ParkFeedSender b_sender(parked, release);
    Fixture f;
    f.config.byte_limits.feed_total_bytes = 64U * 1024U;
    f.Open();
    assert(f.Run("CREATE TABLE a (n u32, note text(256)) CHUNK 4 x 4") == "+OK\r\n");
    assert(f.Run("CREATE TABLE b (n u32, note text(256)) CHUNK 4 x 4") == "+OK\r\n");
    const auto& budget = *f.catalog->resources()->feed_budget();
    const auto a = f.catalog->Require("a");
    const auto b = f.catalog->Require("b");
    auto a_watch = a->SubscribeFeed(NotifyFeedPublication(a_published));
    auto b_watch = b->SubscribeFeed(NotifyFeedPublication(b_published));
    std::size_t raw_bytes = 0U;
    {
        const struct ReleaseSenders {
            std::latch& release;
            ~ReleaseSenders() { release.count_down(); }
        } resume{release};
        FeedTestAccess::SetHook(*a, &a_sender);
        FeedTestAccess::SetHook(*b, &b_sender);
        parked.wait();
        // Measure the raw captures before either sender can decode them.
        const std::string note(200, 'x');
        const int writes = saturate ? 400 : 2;
        for (int i = 0; i < writes; ++i) {
            Expect(f.Run("SET BLOCK " + std::to_string(i % 64) + " 0 IN " + (i % 2 == 0 ? "a" : "b") +
                " n=" + std::to_string(i) + ", note='" + note + "'"), ":");
            assert(budget.used() <= budget.limit());
        }
        const auto a_bytes = FeedTestAccess::BufferedBytes(*a);
        const auto b_bytes = FeedTestAccess::BufferedBytes(*b);
        raw_bytes = budget.used();
        assert(a_bytes > 0U && b_bytes > 0U && a_bytes + b_bytes == raw_bytes);
        if (saturate) assert(raw_bytes > budget.limit() / 2U);
    }
    if (!saturate) {
        // One change per table leaves headroom to keep both the recycled
        // captures and the decoded entries. Reading the entries leaves them in the rings.
        a_published.wait();
        b_published.wait();
        const auto a_entry = a_watch->Next();
        const auto b_entry = b_watch->Next();
        assert(a_entry && a_entry->kind == FeedEntry::Kind::kChange);
        assert(b_entry && b_entry->kind == FeedEntry::Kind::kChange);
        assert(budget.used() == raw_bytes + FeedTestAccess::LiveEntryBytes(*a_entry) + FeedTestAccess::LiveEntryBytes(*b_entry));
        assert(budget.used() <= budget.limit());
    }
    a_watch.reset();
    b_watch.reset();
    a->StopFeed();
    b->StopFeed();
    assert(budget.used() == 0U);
}

// --min-free-disk-bytes: data writes, COMMIT with writes, CREATE TABLE,
// RESTORE TABLE and MIGRATE are refused; reads, DDL that frees or limits
// space, and FLUSH WAL run.
void DiskFloor() {
    test::ScopedTempDir backups{"chunkdb-byte-budgets-backups"};
    Fixture f;
    f.backup_dir = backups.path();
    f.config.min_free_disk_bytes = 1000U;
    f.available = 5000U;
    f.Open();
    f.catalog->SampleDisk();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4 CHUNK COLUMNS (owner u8 DEFAULT 0)") == "+OK\r\n");
    assert(f.Run("CREATE TABLE spare (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    Expect(f.Run("BACKUP TO 'snapshot'"), "%");
    auto txn = f.NewSession();
    assert(f.Run(txn, "BEGIN") == "+OK\r\n");
    Expect(f.Run(txn, "SET BLOCK 4 4 IN t n=7"), "_");

    f.available = 999U;
    f.catalog->SampleDisk();
    const std::string refused = "-ERR DISK_FULL reason=min_free_disk available=999 limit=1000 ";
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), refused);
    Expect(f.Run("DELETE BLOCK 0 0 FROM t"), refused);
    Expect(f.Run("SET CHUNK 0 0 IN t META owner=7"), refused);
    Expect(f.Run("SET BLOCK 0 0 IN t n = n + 1 IF n = 1"), refused);
    Expect(f.Run("CREATE TABLE other (n u8)"), refused);
    Expect(f.Run("MIGRATE 'm1' CREATE TABLE other (n u8)"), refused);
    Expect(f.Run("RESTORE TABLE t FROM 'snapshot' AS restored"), refused);
    assert(!f.catalog->Find("restored"));
    // A transaction stages privately; its COMMIT is refused and ends it.
    Expect(f.Run(txn, "SET BLOCK 8 8 IN t n=8"), "_");
    Expect(f.Run(txn, "COMMIT"), refused);
    Expect(f.Run(txn, "GET BLOCK 4 4 FROM t"), "_");
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
    assert(f.Run("ALTER TABLE t SET checkpoint_updates = 64") == "+OK\r\n");
    assert(f.Run("DROP TABLE spare") == "+OK\r\n");
    // A failed query keeps the last result.
    f.available.reset();
    f.catalog->SampleDisk();
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), refused);

    f.available = 1000U;
    f.catalog->SampleDisk();
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), ":");
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:2\r\n");
    Expect(f.Run("RESTORE TABLE t FROM 'snapshot' AS restored"), "%");
    assert(f.Run("GET BLOCK 0 0 FROM restored") == "*1\r\n:1\r\n");

    // A server that starts below the floor refuses from its first write.
    f.available = 10U;
    f.engine.reset();
    f.catalog.reset();
    {
        // Probe before the catalog's first sample: through the real query,
        // a floor above any file system's free space.
        f.config.min_free_disk_bytes = std::uint64_t{1} << 60U;
        f.catalog = std::make_shared<TableCatalog>(f.config);
        f.engine = std::make_unique<CommandEngine>(EngineConfig{.require_auth = false}, f.catalog);
        f.session = {};
        assert(f.Run("HELLO 3").starts_with("%"));
        Expect(f.Run("SET BLOCK 0 0 IN t n=3"), "-ERR DISK_FULL reason=min_free_disk ");
    }
}

// max_disk_bytes: persisted, shown by DESCRIBE when set, refuses that
// table's data writes only, and zero removes it.
void TableMaxDiskBytes() {
    Fixture f;
    f.config.min_free_disk_bytes = 1U;
    f.available = 5000U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4 CHUNK COLUMNS (owner u8 DEFAULT 0) WITH max_disk_bytes = 1") == "+OK\r\n");
    assert(f.Run("CREATE TABLE u (n u32) CHUNK 4 x 4") == "+OK\r\n");
    assert(f.Run("DESCRIBE t").find("$14\r\nmax_disk_bytes\r\n:1\r\n") != std::string::npos);
    assert(f.Run("DESCRIBE u").find("max_disk_bytes") == std::string::npos);
    Expect(f.Run("CREATE TABLE bad (n u8) WITH max_disk_bytes = -1"), "-ERR");
    // Writes are accepted until a sample finds the table at its limit.
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    f.catalog->SampleDisk();
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), "-ERR DISK_FULL reason=max_disk_bytes table=t used=");
    Expect(f.Run("SET BLOCK 0 0 IN u n=2"), ":");
    Expect(f.Run("DELETE BLOCK 0 0 FROM t"), "-ERR DISK_FULL reason=max_disk_bytes table=t ");
    Expect(f.Run("SET CHUNK 0 0 IN t META owner=7"), "-ERR DISK_FULL reason=max_disk_bytes table=t ");
    assert(f.Run("BEGIN") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=3"), "_");
    Expect(f.Run("COMMIT"), "-ERR DISK_FULL reason=max_disk_bytes table=t ");
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    // The option survives a restart.
    f.Reopen();
    assert(f.Run("DESCRIBE t").find("$14\r\nmax_disk_bytes\r\n:1\r\n") != std::string::npos);
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), "-ERR DISK_FULL reason=max_disk_bytes table=t ");
    // The ALTER itself wakes the sampler, whose periodic interval is one hour.
    const auto alter_and_wait = [&](const char* value) {
        const auto sample = std::make_shared<std::latch>(1);
        f.catalog->SetDiskSpaceProbeForTests([sample, notified = false](const std::filesystem::path&) mutable
            -> std::optional<std::uint64_t> {
            if (!std::exchange(notified, true)) sample->count_down();
            return 5000U;
        });
        assert(f.Run(std::string("ALTER TABLE t SET max_disk_bytes = ") + value) == "+OK\r\n");
        sample->wait();
        // Replacing the probe takes the sample mutex after the table scan.
        f.catalog->SetDiskSpaceProbeForTests({});
    };
    alter_and_wait("1073741824");
    Expect(f.Run("SET BLOCK 0 0 IN t n=3"), ":");
    assert(f.Run("DESCRIBE t").find("max_disk_bytes\r\n:1073741824\r\n") != std::string::npos);
    alter_and_wait("1");
    Expect(f.Run("SET BLOCK 0 0 IN t n=4"), "-ERR DISK_FULL reason=max_disk_bytes ");
    alter_and_wait("0");
    assert(f.Run("DESCRIBE t").find("max_disk_bytes") == std::string::npos);
    Expect(f.Run("SET BLOCK 0 0 IN t n=4"), ":");

    TableOptions options;
    options.max_disk_bytes = 4096U;
    assert(DecodeTableOptions(EncodeTableOptions(options)).max_disk_bytes == 4096U);
    assert(!DecodeTableOptions(EncodeTableOptions(TableOptions{})).max_disk_bytes);
}

void IncompleteDiskScanKeepsRefusal() {
#ifndef _WIN32
    if (::geteuid() == 0) return;  // Root can list mode-000 directories.
    namespace fs = std::filesystem;
    Fixture f;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4 WITH max_disk_bytes = 1048576") == "+OK\r\n");
    const auto table_dir = f.catalog->Require("t")->Acquire()->store().data_dir();
    const auto sentinel = table_dir / "sample-size";
    const auto nested = table_dir / "unreadable";
    std::ofstream(sentinel).close();
    fs::resize_file(sentinel, 1048576U);
    assert(fs::create_directory(nested));
    f.catalog->SampleDisk();
    const auto write = "SET BLOCK 0 0 IN t n=1";
    const auto refused = "-ERR DISK_FULL reason=max_disk_bytes table=t ";
    Expect(f.Run(write), refused);
    assert(fs::remove(sentinel));
    fs::permissions(nested, fs::perms::none);
    f.catalog->SampleDisk();
    fs::permissions(nested, fs::perms::owner_all);
    Expect(f.Run(write), refused);
    f.catalog->SampleDisk();
    Expect(f.Run(write), ":");
#endif
}

void SharedLogBytesCountAgainstTableLimit() {
    Fixture f;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4 WITH max_disk_bytes = 1048576") == "+OK\r\n");
    const auto table = f.catalog->Require("t");
    const auto table_dir = table->Acquire()->store().data_dir();
    f.catalog->SampleDisk();
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    const auto usage = [&] {
        const auto lease = table->Acquire();
        const auto& store = lease->store();
        return ReadTableFileUsage(table_dir, "t", store.geometry(), store.store_id(), /*include_totals=*/true);
    };
    const auto before = usage();
    // Change the measured bytes without modifying a live log segment.
    const auto log_dir = table_dir / kSharedDurabilityDirectory;
    assert(std::filesystem::create_directory(log_dir));
    const auto segment = log_dir / kSharedDurabilitySegment;
    std::ofstream(segment, std::ios::binary).close();
    std::filesystem::resize_file(segment, 1048576U);
    const auto after = usage();
    assert(after.files == before.files + 1U && after.bytes == before.bytes + 1048576U);
    f.catalog->SampleDisk();
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), "-ERR DISK_FULL reason=max_disk_bytes table=t used=");
    assert(std::filesystem::remove(segment));
    f.catalog->SampleDisk();
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), ":");
}

// ENOSPC appending a WAL batch: the write that hit it answers DISK_FULL and
// is not applied, the WAL keeps no part of it, and earlier acknowledged
// writes stay (in relaxed mode in the batch, which a later flush retries).
void WalAppendNoSpace(DurabilityMode mode) {
    Fixture f(mode);
    f.config.default_options.wal_group_commit_updates = 2U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    {
        txn_test::ScopedEnv full("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE", "1");
        // Relaxed: the second write fills the batch and flushes both.
        Expect(f.Run("SET BLOCK 1 0 IN t n=2"), "-ERR DISK_FULL reason=disk_full ");
    }
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("GET BLOCK 1 0 FROM t") == "_\r\n");
    Expect(f.Run("SET BLOCK 2 0 IN t n=3"), ":");
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
    f.Reopen();
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("GET BLOCK 1 0 FROM t") == "_\r\n");
    assert(f.Run("GET BLOCK 2 0 FROM t") == "*1\r\n:3\r\n");
    if (mode != DurabilityMode::kRelaxed) return;
    // A barrier that meets ENOSPC answers DISK_FULL and keeps the batch for
    // the next one.
    Expect(f.Run("SET BLOCK 3 0 IN t n=4"), ":");
    {
        txn_test::ScopedEnv full("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE", "1");
        Expect(f.Run("FLUSH WAL"), "-ERR DISK_FULL reason=disk_full ");
    }
    assert(f.Run("GET BLOCK 3 0 FROM t") == "*1\r\n:4\r\n");
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
    f.Reopen();
    assert(f.Run("GET BLOCK 3 0 FROM t") == "*1\r\n:4\r\n");
}

// ENOSPC writing a checkpoint image: the write that triggered it stays
// acknowledged, the WAL keeps its records, and a later checkpoint retries.
void CheckpointNoSpace(DurabilityMode mode) {
    Fixture f(mode);
    f.config.default_options.checkpoint_update_interval = 1U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    {
        txn_test::ScopedEnv full("CHUNKDB_FAILPOINT_CHECKPOINT_IMAGE_ENOSPC_ONCE", "1");
        Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
        const char* left = std::getenv("CHUNKDB_FAILPOINT_CHECKPOINT_IMAGE_ENOSPC_ONCE");
        assert(left == nullptr || left[0] == '\0');
    }
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    Expect(f.Run("SET BLOCK 1 0 IN t n=2"), ":");
    assert(f.Run("FLUSH WAL") == "+OK\r\n");
    f.Reopen();
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("GET BLOCK 1 0 FROM t") == "*1\r\n:2\r\n");
}

// One WAL frame reaches the hard bound. Losing the failure log line and the
// saved diagnostic to failed allocations must leave the next write's
// disk-full reply and the acknowledged revision intact.
void CheckpointNoSpaceWithoutDiagnostic() {
    Fixture f;
    f.config.background_relaxed_checkpoints = true;
    f.config.default_options.checkpoint_wal_bytes = 1U;
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    const auto lease = f.catalog->Require("t")->Acquire();
    assert(lease);
    auto& store = lease->store();
    {
        constexpr const char* allocation = "CHUNKDB_FAILPOINT_CHECKPOINT_ERROR_ALLOC_FAIL_ONCE";
        txn_test::ScopedEnv full("CHUNKDB_FAILPOINT_CHECKPOINT_IMAGE_ENOSPC_ONCE", "1");
        txn_test::ScopedEnv fail_capture(allocation, "1");
        bool log_failed = false;
        SetLogSinkForTests([&](const std::string& line) {
            if (line.find(" image_committed=") == std::string::npos) return;
            log_failed = true;
            throw std::bad_alloc();
        });
        Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
        BackupTestAccess::WaitForMaintenance(store);
        ResetLogSinkForTests();
        assert(log_failed);
        const char* left = std::getenv(allocation);
        assert(left == nullptr || left[0] == '\0');
    }
    const auto version = store.GetChunkVersion(0, 0);
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), "-ERR DISK_FULL reason=disk_full ");
    BackupTestAccess::WaitForMaintenance(store);
    assert(store.GetChunkVersion(0, 0) == version);
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
}

// An append failure before COMMIT's decision leaves both chunks unchanged
// and permits another write after the rollback completes.
void TxnCommitAppendFailure(DurabilityMode mode, const char* failpoint, std::string_view reply) {
    Fixture f(mode);
    f.Open();
    assert(f.Run("CREATE TABLE t (n u32) CHUNK 4 x 4") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=1"), ":");
    assert(f.Run("BEGIN") == "+OK\r\n");
    Expect(f.Run("SET BLOCK 0 0 IN t n=2"), "_");
    Expect(f.Run("SET BLOCK 4 0 IN t n=3"), "_");
    {
        txn_test::ScopedEnv failure(failpoint, "1");
        Expect(f.Run("COMMIT"), reply);
    }
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("GET BLOCK 4 0 FROM t") == "_\r\n");
    Expect(f.Run("SET BLOCK 4 0 IN t n=4"), ":");
    f.Reopen();
    assert(f.Run("GET BLOCK 0 0 FROM t") == "*1\r\n:1\r\n");
    assert(f.Run("GET BLOCK 4 0 FROM t") == "*1\r\n:4\r\n");
}

}  // namespace

int main() {
    CacheBytesBoundAllTables();
    OffCacheCheckpointsLeaveCacheBytes();
    CheckpointGrowthQueuesEviction(false);
    CheckpointGrowthQueuesEviction(true);
    BarrierSyncFailureFailsClosed();
    QueuedBarrierObservesSyncFailure();
    BarrierBatchSyncFailureFailsClosed();
    MultiTableBarrierFailures("FLUSH WAL", false);
    MultiTableBarrierFailures("FLUSH WAL", true);
    MultiTableBarrierFailures("SWAP TABLES alpha, beta", false);
    MultiTableBarrierFailures("SWAP TABLES alpha, beta", true);
    EvictionOpenStreamRepairFailureIsInternal();
    EvictionTemporaryStreamAppendFailure("CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE", "-ERR INTERNAL ");
    EvictionTemporaryStreamAppendFailure("CHUNKDB_FAILPOINT_WAL_HEADER_WRITE_FAIL_ONCE", "-ERR INTERNAL ");
    EvictionTemporaryStreamAppendFailure("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE", "-ERR DISK_FULL reason=disk_full ");
    EvictionTemporaryStreamAppendFailure("CHUNKDB_FAILPOINT_WAL_APPEND_CLOSE_ENOSPC_ONCE", "-ERR DISK_FULL reason=disk_full ");
    EvictionTemporaryStreamAppendFailure("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE", "-ERR INTERNAL ", true);
    for (const bool transaction : {false, true}) {
        WriteWithFailedBoundaryIsUnapplied(transaction, BoundaryFault::kAppendRepair);
        WriteWithFailedBoundaryIsUnapplied(transaction, BoundaryFault::kSync);
    }
    ConditionalWalRepairFailureIsUnknown();
    FencedReadAndRecoveryKeepUnrelatedBatch();
    TxnHistoryTotal();
    TinyFeedBudgetForcesResync();
    FeedsShareBudget(/*saturate=*/true);
    FeedsShareBudget(/*saturate=*/false);
    DiskFloor();
    TableMaxDiskBytes();
    IncompleteDiskScanKeepsRefusal();
    SharedLogBytesCountAgainstTableLimit();
    BarrierFailureBeforePauseKeepsAcknowledgedWrite();
    CheckpointNoSpaceWithoutDiagnostic();
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal, DurabilityMode::kFsyncCheckpoint}) {
        WalAppendNoSpace(mode);
        CheckpointNoSpace(mode);
        TxnCommitAppendFailure(mode, "CHUNKDB_FAILPOINT_TXN_APPEND_ENOSPC_ONCE", "-ERR DISK_FULL reason=disk_full ");
        TxnCommitAppendFailure(mode, "CHUNKDB_FAILPOINT_TXN_APPEND_CLOSE_ENOSPC_ONCE", "-ERR DISK_FULL reason=disk_full ");
    }
    TxnCommitAppendFailure(DurabilityMode::kFsyncWal, "CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE", "-ERR INTERNAL ");
    TxnCommitAppendFailure(DurabilityMode::kFsyncWal, "CHUNKDB_FAILPOINT_WAL_HEADER_WRITE_FAIL_ONCE", "-ERR INTERNAL ");
    TxnCommitAppendFailure(DurabilityMode::kFsyncWal,
        "CHUNKDB_FAILPOINT_WAL_AFTER_FILE_SYNC_BEFORE_DIR_SYNC_ONCE", "-ERR INTERNAL ");
    std::cout << "byte budget tests passed\n";
}
