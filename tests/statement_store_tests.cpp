#include "statement_control.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunk_store_internal.hpp"
#include "user_registry.hpp"
#include "test_utils.hpp"
#include "catalog_test_utils.hpp"
#include "backup.hpp"
#include "chunk_vars_storage.hpp"
#include "feature_flags.hpp"
#include "txn_test_utils.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <exception>
#include <fstream>
#include <future>
#include <string_view>
#include <thread>

namespace chunkdb {
struct FeatureActivationTestAccess {
    static auto Metadata(TableCatalog& catalog) { return std::unique_lock(catalog.feature_metadata_gate_); }
    static auto Operations(TableCatalog& catalog) { return std::unique_lock(catalog.operations_mutex_); }
    static auto Resident(ChunkStore& store) { return store.GetOrLoadRegularChunk({0, 0}); }
};
struct StatementChunkLockTestAccess {
    static auto HoldWaitMutex(RegularChunkMutex& mutex) { return std::unique_lock(mutex.mutex_); }
    static void WaitWriter(RegularChunkMutex& mutex) {
        std::unique_lock lock(mutex.mutex_);
        const RegularChunkMutex::Waiter waiter(mutex);
        const bool arrived = mutex.changed_.wait_for(lock, std::chrono::seconds(5), [&] { return mutex.writers_ != 0U; });
        assert(arrived);
    }
    // Until a thread blocks inside one of the lock's waits.
    static void WaitBlocked(RegularChunkMutex& mutex, std::size_t count) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        std::unique_lock lock(mutex.mutex_);
        while (mutex.waiters_ < count) {
            assert(std::chrono::steady_clock::now() < deadline);
            lock.unlock();
            std::this_thread::yield();
            lock.lock();
        }
    }
};
struct UserRegistryTestAccess {
    static auto Admission(UserRegistry& users) { return std::unique_lock(users.mutex_); }
};
}

namespace {
using namespace chunkdb;
using namespace std::chrono_literals;
StoreConfig Config(const std::filesystem::path& dir, DurabilityMode mode) {
    StoreConfig config;
    config.data_dir = dir;
    config.geometry = {.large_chunk_width_chunks = 2U, .large_chunk_height_chunks = 2U,
        .chunk_width_blocks = 4U, .chunk_height_blocks = 4U, .block_bits = 4U};
    config.durability_mode = mode;
    config.wal_group_commit_updates = 1U;
    return config;
}
void OrdinaryCancellationRollsBack() {
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal, DurabilityMode::kFsyncCheckpoint}) {
        test::ScopedTempDir dir("chunkdb-cancel-ordinary");
        auto config = Config(dir.path(), mode);
        {
            ChunkStore store(config);
            store.SetBlockBits(0, 0, "1000");
            const auto version = store.GetChunkVersion(0, 0);
            StatementControl control(StatementControl::Clock::now(), 0U);
            assert(control.Start() && control.RequestStop(StatementStopReason::kCancelled));
            bool cancelled = false;
            {
                ScopedStatementControl scope(&control);
                try { store.SetBlockBits(0, 0, "0100"); }
                catch (const StatementStoppedError&) { cancelled = true; }
            }
            assert(cancelled && store.GetBlockBits(0, 0) == "1000" && store.GetChunkVersion(0, 0) == version);
        }
        ChunkStore reopened(config);
        assert(reopened.GetBlockBits(0, 0) == "1000");
    }
}
void ConditionalDecisionArbitrates() {
    for (const auto phase : {ConditionalMutationPausePoint::kAfterWalAppend,
                             ConditionalMutationPausePoint::kAfterCommitIntentPublish}) {
        test::ScopedTempDir dir("chunkdb-cancel-conditional");
        const auto config = Config(dir.path(), DurabilityMode::kFsyncWal);
        const bool before = phase == ConditionalMutationPausePoint::kAfterWalAppend;
        {
            ChunkStore store(config);
            store.SetBlockBits(0, 0, "1000");
            auto next = store.ReadChunkState(0, 0);
            const auto version = next.version;
            next.payload[0] = 2U;
            StatementControl control(StatementControl::Clock::now(), 0U);
            assert(control.Start());
            store.ArmConditionalMutationPauseForTests(phase);
            bool cancelled = false;
            std::exception_ptr failure;
            std::thread writer([&] {
                ScopedStatementControl scope(&control);
                try { (void)store.WriteChunkState(0, 0, std::move(next), version); }
                catch (const StatementStoppedError&) { cancelled = true; }
                catch (const std::exception&) { failure = std::current_exception(); }
            });
            assert(store.WaitForConditionalMutationPauseForTests());
            assert(control.RequestStop(StatementStopReason::kCancelled) == before);
            store.ResumeConditionalMutationForTests();
            writer.join();
            if (failure) std::rethrow_exception(failure);
            assert(cancelled == before);
            assert(store.GetBlockBits(0, 0) == (before ? "1000" : "0100"));
            assert(control.Complete().has_value() == before);
        }
        ChunkStore reopened(config);
        assert(reopened.GetBlockBits(0, 0) == (before ? "1000" : "0100"));
    }
}
void TransactionCancellationRollsBack() {
    test::ScopedTempDir dir("chunkdb-cancel-transaction");
    const auto config = Config(dir.path(), DurabilityMode::kFsyncWal);
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, "1000");
        auto snapshot = store.BeginTxnSnapshot(10s);
        auto next = store.ReadChunkStateAt(*snapshot, 0, 0);
        next.payload[0] = 2U;
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start() && control.RequestStop(StatementStopReason::kCancelled));
        bool cancelled = false;
        {
            ScopedStatementControl scope(&control);
            try { (void)store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(next)}}); }
            catch (const StatementStoppedError&) { cancelled = true; }
        }
        assert(cancelled && store.GetBlockBits(0, 0) == "1000");
    }
    ChunkStore reopened(config);
    assert(reopened.GetBlockBits(0, 0) == "1000");
}
void TransactionSyncFailureRejectsWaitingWriter() {
    test::ScopedTempDir dir("chunkdb-fenced-transaction-writer");
    auto config = Config(dir.path(), DurabilityMode::kRelaxed);
    // The waiting write would normally be acknowledged from the in-memory batch.
    config.wal_group_commit_updates = 8U;
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, "1000");
        auto snapshot = store.BeginTxnSnapshot(30s);
        auto next = store.ReadChunkStateAt(*snapshot, 0, 0);
        next.payload[0] = 2U;
        const auto resident = FeatureActivationTestAccess::Resident(store);
        constexpr auto point = TxnPausePoint::kBeforePostCommitOutcome;
        store.ArmTxnPauseForTests(point);
        txn_test::ScopedEnv publish_fault("CHUNKDB_FAILPOINT_TXN_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
        std::promise<void> before_replace;
        std::promise<void> allow_replace;
        auto may_replace = allow_replace.get_future();
        auto commit = std::async(std::launch::async, [&] {
            bool entered = false;
            ScopedDecisionHook hold([&] {
                before_replace.set_value();
                may_replace.get();
            }, entered);
            try {
                (void)store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(next)}});
            } catch (const WriteOutcomeUnknownError& error) {
                return error.stage() == "transaction_commit_sync";
            }
            return false;
        });
        assert(before_replace.get_future().wait_for(5s) == std::future_status::ready);
        auto writer = std::async(std::launch::async, [&] {
            try {
                store.SetBlockBits(1, 0, "0010");
            } catch (const WriteOutcomeUnknownError&) {
                return false;
            } catch (const std::runtime_error& error) {
                return std::string_view(error.what()).find("fail-closed") != std::string_view::npos;
            }
            return false;
        });
        StatementChunkLockTestAccess::WaitWriter(resident->mutex);
        allow_replace.set_value();
        assert(store.WaitForTxnPauseForTests(point));
        const bool writer_finished = writer.wait_for(5s) == std::future_status::ready;
        store.ResumeTxnForTests(point);
        assert(commit.get());
        assert(writer_finished && writer.get());
        assert(txn_test::HasTxnIntent(dir.path()));
        assert(store.GetBlockBits(0, 0) == "0100");
        assert(!store.BlockExists(1, 0));
    }
    ChunkStore recovered(config);
    assert(recovered.GetBlockBits(0, 0) == "0100");
    assert(!recovered.BlockExists(1, 0));
    assert(!txn_test::HasTxnIntent(dir.path()));
}

void RollbackIntentCleanupFailureRejectsWaitingWriter() {
    test::ScopedTempDir dir("chunkdb-fenced-conditional-writer");
    const auto config = Config(dir.path(), DurabilityMode::kFsyncWal);
    const Geometry geometry(config.geometry);
    const auto wal = ChunkWalPath(dir.path(), geometry, {0, 0});
    const auto intent = ConditionalIntentPath(dir.path(), geometry, {0, 0});
    {
        ChunkStore store(config);
        store.SetBlockBits(0, 0, "1000");
        const auto boundary = std::filesystem::file_size(wal);
        assert(boundary > ChunkWalHeaderBytes(geometry.dims()));
        auto next = store.ReadChunkState(0, 0);
        const auto version = next.version;
        next.payload[0] = 2U;
        const auto resident = FeatureActivationTestAccess::Resident(store);
        store.ArmConditionalMutationPauseForTests(ConditionalMutationPausePoint::kBeforeRollbackIntentPublish);
        txn_test::ScopedEnv publish_fault("CHUNKDB_FAILPOINT_ROLLBACK_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
        txn_test::ScopedEnv cleanup_fault("CHUNKDB_FAILPOINT_ROLLBACK_INTENT_CLEANUP_UNLINK_FAIL_ONCE", "1");
        auto conditional = std::async(std::launch::async, [&] {
            try {
                (void)store.WriteChunkState(0, 0, std::move(next), version);
            } catch (const WriteOutcomeUnknownError&) {
                return false;
            } catch (const std::runtime_error& error) {
                return std::string_view(error.what()).find("after replace before directory sync") != std::string_view::npos;
            }
            return false;
        });
        assert(store.WaitForConditionalMutationPauseForTests());
        auto writer = std::async(std::launch::async, [&] {
            try {
                store.SetBlockBits(1, 0, "0010");
            } catch (const std::runtime_error& error) {
                return std::string_view(error.what()).find("its WAL could not be repaired") != std::string_view::npos;
            }
            return false;
        });
        StatementChunkLockTestAccess::WaitWriter(resident->mutex);
        store.ResumeConditionalMutationForTests();
        assert(conditional.get());
        assert(writer.get());
        assert(std::filesystem::exists(intent));
        assert(std::filesystem::file_size(wal) == boundary);
        assert(store.GetBlockBits(0, 0) == "1000");
        assert(!store.BlockExists(1, 0));
    }
    ChunkStore recovered(config);
    assert(!std::filesystem::exists(intent));
    assert(recovered.GetBlockBits(0, 0) == "1000");
    assert(!recovered.BlockExists(1, 0));
}

void BarrierFailureRejectsWaitingRelaxedWriter() {
    test::ScopedTempDir dir("chunkdb-fenced-barrier-writer");
    auto config = Config(dir.path(), DurabilityMode::kRelaxed);
    config.wal_group_commit_updates = 8U;
    ChunkStore store(config);
    store.SetBlockBits(0, 0, "1000");
    auto snapshot = store.BeginTxnSnapshot(30s);
    auto next = store.ReadChunkStateAt(*snapshot, 0, 0);
    next.payload[0] = 2U;
    assert(store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(next)}}) != 0U);
    store.SetBlockBits(1, 0, "0010");
    assert(store.OpenWalStreamCountForTests() == 0U);
    const auto resident = FeatureActivationTestAccess::Resident(store);
    store.ArmWalOpenPauseForTests({0, 0});
    txn_test::ScopedEnv fault("CHUNKDB_FAILPOINT_WAL_BATCH_FSYNC_EIO_ONCE", "1");
    auto barrier = std::async(std::launch::async, [&] {
        try { store.WalBarrier(); }
        catch (const WriteOutcomeUnknownError& error) { return error.stage() == "barrier_sync"; }
        return false;
    });
    assert(store.WaitForWalOpenPauseForTests());
    auto writer = std::async(std::launch::async, [&] {
        try { store.SetBlockBits(2, 0, "0001"); }
        catch (const std::runtime_error& error) {
            return std::string_view(error.what()).starts_with("store is fail-closed");
        }
        return false;
    });
    StatementChunkLockTestAccess::WaitWriter(resident->mutex);
    store.ResumeWalOpenForTests();
    assert(barrier.get());
    assert(writer.get());
    assert(store.GetBlockBits(1, 0) == "0010");
    assert(!store.BlockExists(2, 0));
}

void InvalidLiveIntentFencesItsChunk() {
    for (const bool oversized : {false, true}) {
        test::ScopedTempDir dir("chunkdb-invalid-live-intent");
        ChunkStore store(Config(dir.path(), DurabilityMode::kFsyncWal));
        store.SetBlockBits(0, 0, "1000");
        auto next = store.ReadChunkState(0, 0);
        const auto version = next.version;
        next.payload[0] = 2U;
        const auto intent = ConditionalIntentPath(store.data_dir(), store.geometry(), {0, 0});
        std::filesystem::create_directories(intent.parent_path());
        if (oversized) {
            std::ofstream(intent, std::ios::binary).close();
            std::filesystem::resize_file(intent, 1U << 20U);
        } else {
            assert(std::filesystem::create_directory(intent));
        }
        bool rejected = false;
        try { (void)store.WriteChunkState(0, 0, std::move(next), version); }
        catch (const std::runtime_error& error) {
            rejected = std::string_view(error.what()).starts_with(oversized
                ? "invalid conditional rollback intent length:" : "conditional rollback intent is not a regular file:");
        }
        assert(rejected);
        assert(FeatureActivationTestAccess::Resident(store)->wal_repair_failed);
        assert(txn_test::Throws([&] { store.WalBarrier(); }));
        assert(store.GetBlockBits(0, 0) == "1000");
    }
}

void UserReplacementCancellationIsNotPublished() {
    test::ScopedTempDir dir("chunkdb-cancel-user-replacement");
    const auto verifier = scram::MakeVerifier("secret", std::vector<std::uint8_t>(16U, 7U), scram::kMinIterations);
    UserRegistry users(dir.path(), std::make_pair(std::string("admin"), verifier), {});
    const auto before = users.Snapshot();
    StatementControl control(StatementControl::Clock::now(), 0U);
    assert(control.Start() && control.RequestStop(StatementStopReason::kCancelled));
    bool cancelled = false;
    {
        ScopedStatementControl scope(&control);
        try { users.SetLimits("admin", 1U, 3U); }
        catch (const StatementStoppedError&) { cancelled = true; }
    }
    assert(cancelled && users.Snapshot() == before && ReadUsersFile(dir.path()) == before);
}
class DdlAdmissionGate final : public MigrationTestHook {
  public:
    void Run(Point point, std::string_view) override {
        if (point != Point::kBeforeTableExclusive) return;
        std::unique_lock lock(mutex_);
        entered_ = true;
        changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, 5s, [&] { return entered_; }));
    }
    void Release() { { std::lock_guard lock(mutex_); released_ = true; } changed_.notify_all(); }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_ = false, released_ = false;
};
void CancellationInterruptsDdlAdmission() {
    test::ScopedTempDir dir("chunkdb-cancel-ddl-admission");
    const auto config = Config(dir.path(), DurabilityMode::kFsyncWal);
    TableCatalog catalog(CatalogConfigFromStoreConfig(config));
    auto table = test::CreateBitsTable(catalog, config.geometry);
    auto lease = table->Acquire();
    DdlAdmissionGate gate;
    catalog.SetMigrationTestHook(&gate);
    auto first = std::async(std::launch::async, [&] { catalog.SetOptions("default", catalog.default_options()); });
    gate.Wait();
    StatementControl control(StatementControl::Clock::now(), 0U);
    assert(control.Start());
    std::promise<void> entering;
    auto second = std::async(std::launch::async, [&] {
        ScopedStatementControl scope(&control);
        entering.set_value();
        try { catalog.SetOptions("default", catalog.default_options()); }
        catch (const StatementStoppedError&) { return true; }
        return false;
    });
    entering.get_future().get();
    assert(control.RequestStop(StatementStopReason::kCancelled));
    const bool interrupted = second.wait_for(2s) == std::future_status::ready;
    gate.Release();
    lease.reset();
    first.get();
    assert(interrupted && second.get());
    catalog.SetMigrationTestHook(nullptr);
    assert(table->Acquire().has_value());
}
void CancellationInterruptsCatalogAdmission() {
    for (const bool feature : {false, true}) {
        test::ScopedTempDir dir("chunkdb-cancel-catalog-admission");
        const auto config = Config(dir.path(), DurabilityMode::kFsyncWal);
        TableCatalog catalog(CatalogConfigFromStoreConfig(config));
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        std::promise<void> entering;
        const auto exercise = [&](auto& admission) {
            auto command = std::async(std::launch::async, [&] {
                ScopedStatementControl scope(&control);
                entering.set_value();
                try { (void)test::CreateBitsTable(catalog, config.geometry); }
                catch (const StatementStoppedError&) { return true; }
                return false;
            });
            entering.get_future().get();
            assert(control.RequestStop(StatementStopReason::kCancelled));
            const bool interrupted = command.wait_for(2s) == std::future_status::ready;
            admission.unlock();
            assert(interrupted && command.get());
        };
        if (feature) { auto admission = FeatureActivationTestAccess::Metadata(catalog); exercise(admission); }
        else { auto admission = FeatureActivationTestAccess::Operations(catalog); exercise(admission); }
        assert(!catalog.Find("default"));
    }
}
void UncontendedChunkLockSkipsWaitMutex() {
    RegularChunkMutex mutex;
    auto wait_lock = StatementChunkLockTestAccess::HoldWaitMutex(mutex);
    std::promise<void> entering;
    auto locks = std::async(std::launch::async, [&] {
        entering.set_value();
        if (!mutex.try_lock_shared()) return false;
        mutex.unlock_shared();
        if (!mutex.try_lock()) return false;
        mutex.unlock();
        return true;
    });
    entering.get_future().get();
    const bool bypassed = locks.wait_for(5s) == std::future_status::ready;
    wait_lock.unlock();
    assert(bypassed && locks.get());
}

void AlreadyStoppedChunkLockSkipsWaitMutex() {
    RegularChunkMutex mutex;
    std::stop_source cancelled;
    cancelled.request_stop();
    const auto expired = std::chrono::steady_clock::time_point::min();
    auto wait_lock = StatementChunkLockTestAccess::HoldWaitMutex(mutex);
    std::promise<void> entering;
    auto rejected = std::async(std::launch::async, [&] {
        entering.set_value();
        return !mutex.lock(cancelled.get_token()) && !mutex.lock_shared(cancelled.get_token()) &&
            !mutex.lock_until(expired, {}) && !mutex.lock_shared_until(expired, {});
    });
    entering.get_future().get();
    const bool bypassed = rejected.wait_for(5s) == std::future_status::ready;
    wait_lock.unlock();
    assert(bypassed && rejected.get());
    assert(mutex.try_lock());
    mutex.unlock();
}

// Each release wakes the waiters its change admits, with no stop requested:
// the last reader admits a writer, a writer admits a reader, and a reader
// queued behind a waiting writer follows that writer.
void ReleaseAdmitsBlockedLockers() {
    RegularChunkMutex mutex;
    const auto admitted = [](std::future<bool>& locker) {
        return locker.wait_for(std::chrono::seconds(5)) == std::future_status::ready && locker.get();
    };
    mutex.lock_shared();
    auto writer = std::async(std::launch::async, [&] { return mutex.lock(std::stop_token{}); });
    StatementChunkLockTestAccess::WaitBlocked(mutex, 1U);
    mutex.unlock_shared();
    assert(admitted(writer));
    auto reader = std::async(std::launch::async, [&] { return mutex.lock_shared(std::stop_token{}); });
    StatementChunkLockTestAccess::WaitBlocked(mutex, 1U);
    mutex.unlock();
    assert(admitted(reader));
    auto queued_writer = std::async(std::launch::async, [&] { return mutex.lock(std::stop_token{}); });
    StatementChunkLockTestAccess::WaitBlocked(mutex, 1U);
    auto queued_reader = std::async(std::launch::async, [&] { return mutex.lock_shared(std::stop_token{}); });
    StatementChunkLockTestAccess::WaitBlocked(mutex, 2U);
    mutex.unlock_shared();
    assert(admitted(queued_writer));
    mutex.unlock();
    assert(admitted(queued_reader));
    mutex.unlock_shared();
    assert(mutex.try_lock()); mutex.unlock();
}
void CancelledWriterReopensReadAdmission() {
    RegularChunkMutex mutex;
    mutex.lock_shared();
    std::stop_source cancelled;
    auto writer = std::async(std::launch::async, [&] { return mutex.lock(cancelled.get_token()); });
    StatementChunkLockTestAccess::WaitWriter(mutex);
    assert(!mutex.try_lock_shared());
    cancelled.request_stop();
    assert(!writer.get());
    const bool shared = mutex.try_lock_shared();
    assert(shared == !kSerialChunkReaders);
    if (shared) mutex.unlock_shared();
    mutex.unlock_shared();
    assert(mutex.try_lock_shared()); mutex.unlock_shared();
    assert(mutex.try_lock()); mutex.unlock();
}
void CancellationInterruptsUserReplacementAdmission() {
    test::ScopedTempDir dir("chunkdb-cancel-user-admission");
    const auto verifier = scram::MakeVerifier("secret", std::vector<std::uint8_t>(16U, 7U), scram::kMinIterations);
    UserRegistry users(dir.path(), std::make_pair(std::string("admin"), verifier), {});
    const auto before = users.Snapshot();
    auto holder = UserRegistryTestAccess::Admission(users);
    StatementControl control(StatementControl::Clock::now(), 0U);
    assert(control.Start());
    std::promise<void> entering;
    auto command = std::async(std::launch::async, [&] {
        ScopedStatementControl context(&control);
        entering.set_value();
        try { users.SetLimits("admin", 1U, 1U); }
        catch (const StatementStoppedError&) { return true; }
        return false;
    });
    entering.get_future().get();
    assert(control.RequestStop(StatementStopReason::kCancelled));
    const bool interrupted = command.wait_for(2s) == std::future_status::ready;
    holder.unlock();
    assert(interrupted && command.get());
    assert(users.Snapshot() == before && ReadUsersFile(dir.path()) == before);
}
void CancellationInterruptsContendedChunkAdmission() {
    for (const bool writing : {false, true}) {
        test::ScopedTempDir dir("chunkdb-cancel-chunk-admission");
        ChunkStore store(Config(dir.path(), DurabilityMode::kFsyncWal));
        store.SetBlockBits(0, 0, "1000");
        auto next = store.ReadChunkState(0, 0);
        const auto version = next.version;
        next.payload[0] = 2U;
        store.ArmConditionalMutationPauseForTests(ConditionalMutationPausePoint::kAfterWalAppend);
        auto holder = std::async(std::launch::async, [&] {
            return store.WriteChunkState(0, 0, std::move(next), version);
        });
        assert(store.WaitForConditionalMutationPauseForTests());
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        std::promise<void> entering;
        auto command = std::async(std::launch::async, [&] {
            ScopedStatementControl context(&control);
            entering.set_value();
            try {
                if (writing) store.SetBlockBits(0, 0, "0010");
                else (void)store.GetBlockBits(0, 0);
            } catch (const StatementStoppedError&) { return true; }
            return false;
        });
        entering.get_future().get();
        assert(control.RequestStop(StatementStopReason::kCancelled));
        const bool interrupted = command.wait_for(2s) == std::future_status::ready;
        store.ResumeConditionalMutationForTests();
        assert(holder.get().ok);
        assert(interrupted && command.get());
        assert(store.GetBlockBits(0, 0) == "0100");
    }
}
void CancellationRacesChunkAdmissionRelease() {
    for (std::size_t i = 0U; i < 32U; ++i) {
        RegularChunkMutex mutex;
        mutex.lock();
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        std::promise<void> entering;
        auto waiter = std::async(std::launch::async, [&] {
            ScopedStatementControl context(&control);
            entering.set_value();
            try { auto lock = LockStatementChunkShared(mutex); }
            catch (const StatementStoppedError&) { return true; }
            return false;
        });
        entering.get_future().get();
        assert(control.RequestStop(StatementStopReason::kCancelled));
        mutex.unlock();
        assert(waiter.get());
        assert(mutex.try_lock()); mutex.unlock();
    }
}
class BackupAdmissionGate final : public BackupTestHook {
  public:
    explicit BackupAdmissionGate(Point point) : point_(point) {}
    void Run(Point point, std::string_view, std::uint64_t) override {
        if (point != point_) return;
        std::unique_lock lock(mutex_);
        if (entered_) return;
        entered_ = true; changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void Wait(std::future<bool>& command) {
        std::unique_lock lock(mutex_);
        const bool entered = changed_.wait_for(lock, 5s, [&] { return entered_; });
        if (!entered && command.wait_for(0s) == std::future_status::ready) (void)command.get();
        assert(entered);
    }
    void Release() { { std::lock_guard lock(mutex_); released_ = true; } changed_.notify_all(); }
  private:
    const Point point_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_ = false, released_ = false;
};
void CancellationInterruptsBackupAdmission() {
    for (const bool resident_wait : {false, true}) {
        test::ScopedTempDir dir("chunkdb-cancel-backup-admission");
        const auto root = std::filesystem::canonical(dir.path());
        const auto config = Config(root / "source", DurabilityMode::kFsyncWal);
        auto catalog_config = CatalogConfigFromStoreConfig(config);
        catalog_config.shared_durability_log_for_new_tables = true;
        TableCatalog catalog(catalog_config);
        auto table = test::CreateBitsTable(catalog, config.geometry);
        auto lease = table->Acquire();
        auto& store = lease->store();
        assert((store.features().incompat & kFeatureSharedDurabilityLog) != 0U);
        store.SetBlockBits(0, 0, "1000");
        const auto resident = FeatureActivationTestAccess::Resident(store);
        auto next = store.ReadChunkState(0, 0);
        const auto version = next.version;
        next.payload[0] = 2U;
        BackupAdmissionGate gate(resident_wait ? BackupTestHook::Point::kAfterCut : BackupTestHook::Point::kWaitingForCompletion);
        catalog.SetBackupHookForTests(&gate);
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        const auto backup = [&] {
            return std::async(std::launch::async, [&] {
                ScopedStatementControl context(&control);
                BackupOptions options{.cancelled = StatementStopToken()};
                try { (void)catalog.BackupTo(root / "backup", options); }
                catch (const std::exception&) {
                    if (control.Complete() == StatementStopReason::kCancelled) return true;
                    throw;
                }
                return false;
            });
        };
        std::future<bool> command;
        if (resident_wait) { command = backup(); gate.Wait(command); }
        store.ArmConditionalMutationPauseForTests(ConditionalMutationPausePoint::kAfterWalAppend);
        auto writer = std::async(std::launch::async, [&] { return store.WriteChunkState(0, 0, std::move(next), version); });
        struct ResumeWriter {
            ChunkStore& store;
            bool armed = true;
            ~ResumeWriter() { if (armed) store.ResumeConditionalMutationForTests(); }
        } resume{store};
        assert(store.WaitForConditionalMutationPauseForTests());
        if (resident_wait) {
            gate.Release();
            StatementChunkLockTestAccess::WaitWriter(resident->mutex);
        } else { command = backup(); gate.Wait(command); }
        assert(control.RequestStop(StatementStopReason::kCancelled));
        gate.Release();
        const bool interrupted = command.wait_for(2s) == std::future_status::ready;
        store.ResumeConditionalMutationForTests();
        resume.armed = false;
        assert(writer.get().ok);
        assert(interrupted && command.get());
        assert(!std::filesystem::exists(root / "backup" / kBackupMarkerName));
        assert(store.GetBlockBits(0, 0) == "0100");
        catalog.SetBackupHookForTests(nullptr);
    }
}
std::atomic<std::int64_t> fake_clock_ms{0};
StatementControl::Clock::time_point FakeNow() noexcept {
    return StatementControl::Clock::time_point(std::chrono::milliseconds(fake_clock_ms.load()));
}

void WarmPointReadChecksCancellationAndDeadline() {
    test::ScopedTempDir dir("chunkdb-stop-warm-point");
    ChunkStore store(Config(dir.path(), DurabilityMode::kRelaxed));
    store.SetBlockBits(0, 0, "1000");
    for (const auto reason : {StatementStopReason::kCancelled, StatementStopReason::kTimeout}) {
        fake_clock_ms.store(0);
        StatementControl control(FakeNow(), reason == StatementStopReason::kTimeout ? 1U : 0U, &FakeNow);
        assert(control.Start());
        if (reason == StatementStopReason::kCancelled) assert(control.RequestStop(reason));
        else fake_clock_ms.store(1);
        bool stopped = false;
        {
            ScopedStatementControl context(&control);
            try { (void)store.GetBlockBits(0, 0); }
            catch (const StatementStoppedError& error) { stopped = error.reason() == reason; }
        }
        assert(stopped);
        // Unwinding the check must release the shared lock on every platform.
        const auto chunk = FeatureActivationTestAccess::Resident(store);
        assert(chunk->mutex.try_lock());
        chunk->mutex.unlock();
        assert(store.GetBlockBits(0, 0) == "1000");
    }
}

void WarmPointReadQueuesBehindWriter() {
    test::ScopedTempDir dir("chunkdb-warm-point-writer-priority");
    ChunkStore store(Config(dir.path(), DurabilityMode::kRelaxed));
    store.SetBlockBits(0, 0, "1000");
    const auto chunk = FeatureActivationTestAccess::Resident(store);
    std::shared_lock initial_reader(chunk->mutex);
    std::promise<void> entered;
    std::promise<void> release;
    auto writer = std::async(std::launch::async, [&] {
        std::unique_lock lock(chunk->mutex);
        entered.set_value();
        release.get_future().wait();
    });
    StatementChunkLockTestAccess::WaitWriter(chunk->mutex);

    StatementControl cancelled(StatementControl::Clock::now(), 0U);
    assert(cancelled.Start());
    auto stopped = std::async(std::launch::async, [&] {
        ScopedStatementControl context(&cancelled);
        try { (void)store.GetBlockBits(0, 0); }
        catch (const StatementStoppedError& error) { return error.reason() == StatementStopReason::kCancelled; }
        return false;
    });
    StatementChunkLockTestAccess::WaitBlocked(chunk->mutex, 2U);
    assert(cancelled.RequestStop(StatementStopReason::kCancelled));
    assert(stopped.wait_for(5s) == std::future_status::ready && stopped.get());

    auto reader = std::async(std::launch::async, [&] { return store.GetBlockBits(0, 0); });
    StatementChunkLockTestAccess::WaitBlocked(chunk->mutex, 2U);
    initial_reader.unlock();
    assert(entered.get_future().wait_for(5s) == std::future_status::ready);
    assert(reader.wait_for(0s) != std::future_status::ready);
    release.set_value();
    writer.get();
    assert(reader.get() == "1000");
}

// Leaves chunk (0, 0) of a relaxed store with background maintenance in a
// checkpoint that writes and syncs its files without the chunk lock, so
// its mark stays set until ResumeCheckpointBeforeWalRemovalForTests.
StoreConfig MarkedCheckpointConfig(const std::filesystem::path& dir) {
    auto config = Config(dir, DurabilityMode::kRelaxed);
    config.checkpoint_update_interval = 1U;
    config.background_maintenance = true;
    return config;
}
void HoldCheckpointMark(ChunkStore& store) {
    // The barrier's floor makes the next checkpoint sync its files.
    store.WalBarrier();
    store.ArmCheckpointBeforeWalRemovalPauseForTests();
    store.SetBlockBits(0, 0, "1000");
    assert(store.WaitForCheckpointBeforeWalRemovalForTests());
}
// A statement that waits for a background checkpoint's files stops with its
// cancellation or deadline while the checkpoint still owns them, and its
// write is not applied.
void CheckpointFilesWaitStops() {
    enum class Operation { kConditional, kTransform, kCommit };
    for (const auto operation : {Operation::kConditional, Operation::kTransform, Operation::kCommit}) {
        for (const auto reason : {StatementStopReason::kCancelled, StatementStopReason::kTimeout}) {
            test::ScopedTempDir dir("chunkdb-cancel-checkpoint-files");
            const auto config = MarkedCheckpointConfig(dir.path());
            {
                ChunkStore store(config);
                HoldCheckpointMark(store);
                auto snapshot = store.BeginTxnSnapshot(10s);
                struct Resume {
                    ChunkStore& store;
                    ~Resume() { store.ResumeCheckpointBeforeWalRemovalForTests(); }
                } resume{store};
                auto next = store.ReadChunkStateAt(*snapshot, 0, 0);
                const auto version = next.version;
                next.payload[0] = 2U;
                StatementControl control(FakeNow(), reason == StatementStopReason::kTimeout ? 1000U : 0U, &FakeNow);
                assert(control.Start());
                auto write = std::async(std::launch::async, [&] {
                    ScopedStatementControl scope(&control);
                    try {
                        if (operation == Operation::kConditional) (void)store.WriteChunkState(0, 0, std::move(next), version);
                        else if (operation == Operation::kTransform)
                            (void)store.TransformChunkState({0, 0}, std::nullopt, false, [](ChunkState& state) { state.payload[0] = 2U; });
                        else (void)store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(next)}});
                    } catch (const StatementStoppedError& stopped) { return stopped.reason(); }
                    return StatementStopReason::kNone;
                });
                assert(write.wait_for(200ms) == std::future_status::timeout);
                if (reason == StatementStopReason::kTimeout) fake_clock_ms += 1000;
                assert(control.RequestStop(reason));
                assert(write.wait_for(5s) == std::future_status::ready && write.get() == reason);
                assert(store.GetBlockBits(0, 0) == "1000");
            }
            ChunkStore reopened(config);
            assert(reopened.GetBlockBits(0, 0) == "1000");
        }
    }
}

void CheckpointFilesWaitHonorsTxnDuration() {
    test::ScopedTempDir dir("chunkdb-txn-duration-checkpoint-files");
    ChunkStore store(MarkedCheckpointConfig(dir.path()));
    HoldCheckpointMark(store);
    auto snapshot = store.BeginTxnSnapshot(1s);
    auto next = store.ReadChunkStateAt(*snapshot, 0, 0);
    next.payload[0] = 2U;
    auto commit = std::async(std::launch::async, [&] {
        try { (void)store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(next)}}); }
        catch (const TransactionConflictError& error) {
            return error.reason() == TxnConflictReason::kDuration &&
                std::string_view(error.what()).find("checkpoint I/O") != std::string_view::npos;
        }
        return false;
    });
    const bool ended = commit.wait_for(5s) == std::future_status::ready;
    store.ResumeCheckpointBeforeWalRemovalForTests();
    assert(ended && commit.get());
    assert(store.GetBlockBits(0, 0) == "1000");
}

struct CrossTableCommits {
    test::ScopedTempDir dir{"chunkdb-cross-table-locks"};
    std::shared_ptr<TableCatalog> catalog = std::make_shared<TableCatalog>(
        CatalogConfigFromStoreConfig(Config(dir.path(), DurabilityMode::kFsyncWal)));
    CommandEngine engine;
    SessionState first, second;
    std::shared_ptr<Table> earlier{}, later{};

    explicit CrossTableCommits(std::chrono::milliseconds duration)
        : engine(EngineConfig{.require_auth = false, .txn_max_duration = duration}, catalog) {
        assert(Run(first, "HELLO 3").starts_with("%") && Run(second, "HELLO 3").starts_with("%"));
        assert(Run(first, "CREATE TABLE a (n u8) CHUNK 2 x 2 LARGE 2 x 2") == "+OK\r\n");
        assert(Run(first, "CREATE TABLE b (n u8) CHUNK 2 x 2 LARGE 2 x 2") == "+OK\r\n");
        earlier = catalog->Require("a");
        later = catalog->Require("b");
        if (later->store_id() < earlier->store_id()) std::swap(earlier, later);
    }
    std::string Run(SessionState& session, std::string line) { return engine.Execute(session, line + "\r\n"); }
    void Stage(SessionState& session, const Table& read, const Table& write) {
        assert(Run(session, "BEGIN") == "+OK\r\n");
        assert(Run(session, "GET BLOCK 0 0 FROM " + read.name()) == "_\r\n");
        assert(Run(session, "SET BLOCK 0 0 IN " + write.name() + " n = 1") == "_\r\n");
    }
};

void CrossTableCommitHoldsReadLockThroughDecision() {
    CrossTableCommits f(60s);
    f.Stage(f.first, *f.earlier, *f.later);
    f.Stage(f.second, *f.later, *f.earlier);
    const auto dependency = FeatureActivationTestAccess::Resident(f.earlier->Acquire()->store());
    std::promise<void> reached, resume;
    auto resumed = resume.get_future();
    auto first = std::async(std::launch::async, [&] {
        bool decided = false;
        ScopedDecisionHook pause([&] { reached.set_value(); resumed.wait(); }, decided);
        return f.Run(f.first, "COMMIT");
    });
    assert(reached.get_future().wait_for(10s) == std::future_status::ready);
    auto second = std::async(std::launch::async, [&] { return f.Run(f.second, "COMMIT"); });
    // The second commit's first chunk is the first commit's read dependency.
    StatementChunkLockTestAccess::WaitWriter(dependency->mutex);
    resume.set_value();
    assert(first.get().starts_with(":"));
    assert(second.get().starts_with("-ERR CONFLICT reason=chunk_changed"));
    assert(f.Run(f.first, "GET BLOCK 0 0 FROM " + f.earlier->name()) == "_\r\n");
}

void CrossTableCommitDeadlineReleasesEarlierLock() {
    CrossTableCommits f(5s);
    f.Stage(f.first, *f.later, *f.earlier);
    const auto writer = FeatureActivationTestAccess::Resident(f.earlier->Acquire()->store());
    const auto dependency = FeatureActivationTestAccess::Resident(f.later->Acquire()->store());
    std::unique_lock blocked(dependency->mutex);
    auto commit = std::async(std::launch::async, [&] { return f.Run(f.first, "COMMIT"); });
    StatementChunkLockTestAccess::WaitBlocked(dependency->mutex, 1U);
    assert(!std::unique_lock(writer->mutex, std::try_to_lock).owns_lock());
    const bool expired = commit.wait_for(10s) == std::future_status::ready;
    assert(expired && commit.get().starts_with("-ERR CONFLICT reason=duration"));
    assert(std::unique_lock(writer->mutex, std::try_to_lock).owns_lock());
    blocked.unlock();
    assert(f.first.transaction == nullptr && f.Run(f.first, "GET BLOCK 0 0 FROM " + f.earlier->name()) == "_\r\n");
}

void CrossTableCommitDeadlineReleasesLeasesDuringColdLoad() {
    CrossTableCommits f(5s);
    f.Stage(f.first, *f.later, *f.earlier);
    auto held = f.later->Acquire();
    auto& dependency = held->store();
    const ChunkCoord cold{1, 0};
    assert(dependency.geometry().ChunkToLarge(cold) == dependency.geometry().ChunkToLarge({0, 0}));
    assert(!dependency.IsChunkLoadedForTests(cold.x, cold.y));
    constexpr auto point = CachePausePoint::kColdChunkBeforeLoad;
    dependency.ArmCachePauseForTests(point, cold);
    auto load = std::async(std::launch::async, [&] { return dependency.ReadChunkState(cold); });
    assert(dependency.WaitForCachePauseForTests(point));
    auto commit = std::async(std::launch::async, [&] { return f.Run(f.first, "COMMIT"); });
    const bool expired = commit.wait_for(10s) == std::future_status::ready;
    if (expired) {
        const auto reply = commit.get();
        assert(reply.starts_with("-ERR CONFLICT reason=duration") && reply.find("cache admission") != std::string::npos);
        assert(f.first.transaction == nullptr);
        assert(f.Run(f.second, "GET BLOCK 0 0 FROM " + f.earlier->name()) == "_\r\n");
    }
    auto ddl = std::async(std::launch::async, [&] { return f.Run(f.second, "DROP TABLE " + f.earlier->name()); });
    const bool dropped = ddl.wait_for(5s) == std::future_status::ready;
    dependency.ResumeCachePauseForTests(point);
    (void)load.get();
    assert(expired && dropped && ddl.get() == "+OK\r\n");
}
// Ordinary writes past the deferred-checkpoint hard bound wait for the mark:
// a statement's stop ends its wait without the write, and the checkpoint's
// end wakes every other waiter, with or without a statement.
void CheckpointBacklogWaitStopsOrResumes() {
    for (const bool stop : {true, false}) {
        test::ScopedTempDir dir("chunkdb-cancel-checkpoint-backlog");
        const auto config = MarkedCheckpointConfig(dir.path());
        {
            ChunkStore store(config);
            HoldCheckpointMark(store);
            struct Resume {
                ChunkStore& store;
                ~Resume() { store.ResumeCheckpointBeforeWalRemovalForTests(); }
            } resume{store};
            // The hard bound is four checkpoint intervals since the image.
            for (const auto x : {1, 2, 3, 0}) store.SetBlockBits(x, 1, "0001");
            StatementControl control(StatementControl::Clock::now(), 0U);
            assert(control.Start());
            auto bounded = std::async(std::launch::async, [&] {
                ScopedStatementControl scope(&control);
                try { store.SetBlockBits(0, 2, "0011"); }
                catch (const StatementStoppedError&) { return false; }
                return true;
            });
            auto plain = std::async(std::launch::async, [&] { store.SetBlockBits(1, 2, "0110"); });
            assert(bounded.wait_for(200ms) == std::future_status::timeout);
            assert(plain.wait_for(0ms) == std::future_status::timeout);
            if (stop) {
                assert(control.RequestStop(StatementStopReason::kCancelled));
                assert(bounded.wait_for(5s) == std::future_status::ready && !bounded.get());
                assert(plain.wait_for(0ms) == std::future_status::timeout);
            }
            store.ResumeCheckpointBeforeWalRemovalForTests();
            assert(plain.wait_for(5s) == std::future_status::ready);
            plain.get();
            if (!stop) assert(bounded.wait_for(5s) == std::future_status::ready && bounded.get());
            assert(store.BlockExists(0, 2) == !stop && store.GetBlockBits(1, 2) == "0110");
            store.WalBarrier();
        }
        auto reopened_config = config;
        reopened_config.background_maintenance = false;
        ChunkStore reopened(reopened_config);
        assert(reopened.BlockExists(0, 2) == !stop && reopened.GetBlockBits(1, 2) == "0110");
        assert(reopened.GetBlockBits(0, 1) == "0001" && reopened.GetBlockBits(0, 0) == "1000");
    }
}
StoreConfig ThreeAxisConfig(const std::filesystem::path& dir) {
    auto config = Config(dir, DurabilityMode::kFsyncWal);
    config.geometry.dims = 3U;
    config.geometry.chunk_depth_blocks = 2U;
    config.geometry.large_chunk_depth_chunks = 2U;
    return config;
}
void StartStopped(StatementControl& control) {
    assert(control.Start() && control.RequestStop(StatementStopReason::kCancelled));
}
template <typename Operation> bool Stops(Operation operation) {
    try { operation(); }
    catch (const StatementStoppedError&) { return true; }
    return false;
}
void LoadedChunkBytesCountsRetainedBuffers() {
    test::ScopedTempDir dir("chunkdb-loaded-chunk-bytes");
    ChunkStore store(Config(dir.path(), DurabilityMode::kFsyncWal));
    store.SetBlockBits(0, 0, "1000");
    const auto resident = FeatureActivationTestAccess::Resident(store);
    const auto fixed = sizeof(*resident) + resident->payload.capacity() + resident->presence_bitmap.capacity() +
        resident->wal_batch.capacity();
    const auto scratch = resident->scratch_before.capacity();
    assert(scratch != 0U);
    const auto charged_on_load = store.LoadedChunkBytes();
    assert(charged_on_load > 0U && charged_on_load < fixed + scratch);
    {
        std::unique_lock lock(resident->mutex);
        resident->vars.reserve(2U, 128U);
    }
    // An empty variable section can still retain both backing allocations.
    assert(resident->vars.encoded_size() == 0U);
    const auto vars = detail::ChunkVarsStorageAccess::BufferAllocationBytes(resident->vars);
    assert(vars >= 128U + 2U * sizeof(std::uint32_t));
    assert(store.LoadedChunkBytes() == charged_on_load);
    store.CheckpointForTests(0, 0);
    assert(store.LoadedChunkBytes() == fixed + scratch + vars);
}
// Chunk model statements wait for a contended chunk lock with their stop, and
// stop at each chunk of a three-axis area, an identity scan and a read-only
// coordinate index rebuild, even where no chunk lock is taken.
void ChunkModelStatementsStop() {
    test::ScopedTempDir dir("chunkdb-cancel-chunk-model");
    auto config = ThreeAxisConfig(dir.path());
    {
        ChunkStore store(config);
        store.SetBlockBits3D(0, 0, 0, "1000");
        auto snapshot = store.BeginTxnSnapshot(10s);
        const auto resident = FeatureActivationTestAccess::Resident(store);
        resident->mutex.lock();
        const auto stops = [&](auto operation) {
            StatementControl control(StatementControl::Clock::now(), 0U);
            assert(control.Start());
            auto command = std::async(std::launch::async, [&] {
                ScopedStatementControl scope(&control);
                return Stops(operation);
            });
            StatementChunkLockTestAccess::WaitBlocked(resident->mutex, 1U);
            assert(control.RequestStop(StatementStopReason::kCancelled));
            const bool interrupted = command.wait_for(5s) == std::future_status::ready;
            if (!interrupted) resident->mutex.unlock();
            assert(interrupted && command.get());
        };
        stops([&] { (void)store.TransformChunkState({0, 0, 0}, std::nullopt, false, [](ChunkState& state) { state.payload[0] = 2U; }); });
        stops([&] { (void)store.GetBlockWithVersion3DAt(*snapshot, 0, 0, 0); });
        resident->mutex.unlock();
        assert(store.GetBlockBits3D(0, 0, 0) == "1000");
        // A later delete removed this cached coordinate from the population
        // index. The snapshot reader must wait for the writer before looking up history.
        store.UnsetBlock3D(0, 0, 0);
        const auto completed = store.CompletedRevision();
        assert(completed && *completed >= snapshot->version());
        assert(store.PopulatedChunkCount() == 0U);
        resident->mutex.lock();
        stops([&] {
            (void)store.VisitChunkArea({.dims = 3U}, {}, 1U,
                [](const ChunkCoord&, std::optional<ChunkRangeEntry>&&, bool) { return true; }, true, snapshot.get());
        });
        resident->mutex.unlock();
        assert(store.ReadChunkRange3DAt(*snapshot, 0, 0, 0, 0, 0, 0).size() == 1U);
        store.SetBlockBits3D(0, 0, 0, "1000");
        StatementControl control(StatementControl::Clock::now(), 0U);
        StartStopped(control);
        ScopedStatementControl scope(&control);
        assert(Stops([&] { (void)store.ReadChunkRange3D(10, 10, 10, 11, 11, 11, true); }));
        assert(Stops([&] { (void)store.ReadChunkRadius3D(10, 10, 10, 1, true); }));
    }
    {
        // Nothing is loaded, so the scan reads the chunk from its files.
        ChunkStore store(config);
        StatementControl control(StatementControl::Clock::now(), 0U);
        StartStopped(control);
        ScopedStatementControl scope(&control);
        assert(Stops([&] { (void)store.ScanChunkIdentities(false, {}, 8U, std::nullopt, false); }));
    }
    config.access_mode = AccessMode::kReadOnly;
    ChunkStore read_only(config);
    {
        StatementControl control(StatementControl::Clock::now(), 0U);
        StartStopped(control);
        ScopedStatementControl scope(&control);
        assert(Stops([&] { (void)read_only.RetainedTombstoneCount(); }));
    }
    assert(read_only.RetainedTombstoneCount() == 0U);
}
// ALTER TABLE on chunk columns and COMPACT TOMBSTONES wait for the catalog's
// feature metadata admission with their stop.
void ChunkModelCatalogAdmissionStops() {
    test::ScopedTempDir dir("chunkdb-cancel-chunk-columns");
    const auto config = Config(dir.path(), DurabilityMode::kFsyncWal);
    TableCatalog catalog(CatalogConfigFromStoreConfig(config));
    (void)test::CreateBitsTable(catalog, config.geometry);
    const auto add = [](const TableSchema& current) {
        return AddChunkColumn(current, Column{.id = current.next_column_id, .name = "owner",
            .type = {ColumnKind::kUnsigned, 8U}, .nullable = true, .default_value = {}});
    };
    for (const bool compact : {false, true}) {
        StatementControl control(StatementControl::Clock::now(), 0U);
        assert(control.Start());
        auto admission = FeatureActivationTestAccess::Metadata(catalog);
        std::promise<void> entering;
        auto command = std::async(std::launch::async, [&] {
            ScopedStatementControl scope(&control);
            entering.set_value();
            return Stops([&] {
                if (compact) (void)catalog.CompactTombstones("default", 1U);
                else catalog.ChangeChunkColumns("default", add);
            });
        });
        entering.get_future().get();
        assert(control.RequestStop(StatementStopReason::kCancelled));
        const bool interrupted = command.wait_for(2s) == std::future_status::ready;
        admission.unlock();
        assert(interrupted && command.get());
    }
    assert(catalog.Require("default")->Info().chunk_schema.columns.empty());
}
// COMPACT TOMBSTONES enters its decision before the step after which a
// failure fences the table, so a stop requested once it runs is refused and
// the statement's reply is the compaction's result.
void TombstoneCompactionEntersItsDecision() {
    test::ScopedTempDir dir("chunkdb-cancel-compaction");
    const auto config = Config(dir.path(), DurabilityMode::kFsyncWal);
    TableCatalog catalog(CatalogConfigFromStoreConfig(config));
    const auto table = test::CreateBitsTable(catalog, config.geometry);
    std::uint64_t last = 0U;
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, "1000");
        (void)store.UnsetBlock(0, 0);
        store.CheckpointForTests(0, 0);
        store.SetBlockBits(4, 0, "0100");
        last = store.GetChunkVersion(1, 0);
        assert(store.RetainedTombstoneCount() == 1U);
    }
    StatementControl control(StatementControl::Clock::now(), 0U);
    assert(control.Start());
    {
        ScopedStatementControl scope(&control);
        assert(catalog.CompactTombstones("default", last + 1U) == last);
    }
    assert(control.decision_entered() && !control.RequestStop(StatementStopReason::kCancelled));
    assert(!control.Complete().has_value());
    auto lease = catalog.Require("default")->Acquire();
    assert(lease && lease->store().RetainedTombstoneCount() == 0U && lease->store().GetBlockBits(4, 0) == "0100");
}
}
int main(int argc, char** argv) {
    UncontendedChunkLockSkipsWaitMutex();
    AlreadyStoppedChunkLockSkipsWaitMutex();
    CancelledWriterReopensReadAdmission();
    ReleaseAdmitsBlockedLockers();
    if (argc == 2 && std::string_view(argv[1]) == "--chunk-mutex-only") return 0;
    OrdinaryCancellationRollsBack();
    ConditionalDecisionArbitrates();
    TransactionCancellationRollsBack();
    TransactionSyncFailureRejectsWaitingWriter();
    RollbackIntentCleanupFailureRejectsWaitingWriter();
    BarrierFailureRejectsWaitingRelaxedWriter();
    InvalidLiveIntentFencesItsChunk();
    UserReplacementCancellationIsNotPublished();
    CancellationInterruptsDdlAdmission();
    CancellationInterruptsCatalogAdmission();
    CancellationInterruptsUserReplacementAdmission();
    CancellationInterruptsContendedChunkAdmission();
    CancellationRacesChunkAdmissionRelease();
    WarmPointReadChecksCancellationAndDeadline();
    WarmPointReadQueuesBehindWriter();
    CancellationInterruptsBackupAdmission();
    CheckpointFilesWaitStops();
    CheckpointFilesWaitHonorsTxnDuration();
    CrossTableCommitHoldsReadLockThroughDecision();
    CrossTableCommitDeadlineReleasesEarlierLock();
    CrossTableCommitDeadlineReleasesLeasesDuringColdLoad();
    CheckpointBacklogWaitStopsOrResumes();
    LoadedChunkBytesCountsRetainedBuffers();
    ChunkModelStatementsStop();
    ChunkModelCatalogAdmissionStops();
    TombstoneCompactionEntersItsDecision();
}
