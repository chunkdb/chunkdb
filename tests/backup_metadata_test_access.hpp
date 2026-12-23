#pragma once

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <utility>
#include <vector>

#include "chunkdb/table_catalog.hpp"
#include "maintenance_pool.hpp"

namespace chunkdb {
struct BackupTestAccess {
    static auto Operations(TableCatalog& catalog) { return std::unique_lock(catalog.operations_mutex_); }
    static auto Maintenance(ChunkStore& store) { return std::unique_lock(store.backup_maintenance_mutex_); }
    static auto SharedMaintenance(ChunkStore& store) { return std::shared_lock(store.backup_maintenance_mutex_); }
    static bool TrySharedMaintenance(ChunkStore& store) {
        std::shared_lock lock(store.backup_maintenance_mutex_, std::try_to_lock);
        return lock.owns_lock();
    }
    static std::size_t LargeRegistrySize(ChunkStore& store) {
        std::lock_guard lock(store.large_chunks_mutex_);
        return store.large_chunks_.size();
    }
    static void Evict(ChunkStore& store, ChunkCoord coord) {
        std::size_t removed = 0;
        std::vector<LargeChunkCoord> empty;
        assert(store.TryEvictCandidate({.large_coord = store.geometry_.ChunkToLarge(coord), .chunk_coord = coord, .recorded_tick = 0U},
            /*respect_recency=*/false, /*background=*/false, &removed, &empty));
        store.FinishEvictedChunks(removed, std::move(empty));
    }
    static auto FeedOwner(Table& table) { return table.feed_; }
    // As a table of a directory that never enabled the feature.
    static void ClearFeature(ChunkStore& store, std::uint32_t incompat) { store.features_.incompat &= ~incompat; }
    static void WaitForPinWaiter(Table& table) {
        std::unique_lock lock(table.mutex_);
        assert(table.cv_.wait_for(lock, std::chrono::seconds(10), [&] { return table.backup_pin_waiters_ != 0U; }));
    }
    static void WaitForAdmissionPause(Table& table) {
        std::unique_lock lock(table.mutex_);
        assert(table.cv_.wait_for(lock, std::chrono::seconds(10), [&] {
            return table.state_.load(std::memory_order_seq_cst) == Table::State::kBusy;
        }));
    }
    static void WaitForGateWaiter(ChunkStore& store) {
        WaitGate(store.backup_maintenance_mutex_, false, nullptr);
    }
    static void WaitForDeferredCheckpoint(ChunkStore& store) {
        auto& gate = store.backup_maintenance_mutex_;
        std::unique_lock lock(gate.mutex_);
        assert(gate.cv_.wait_for(lock, std::chrono::seconds(10), [&] { return gate.shared_notify_ != nullptr; }));
    }
    static void WaitForQueuedWriters(ChunkStore& store, std::size_t count) {
        auto& gate = store.backup_maintenance_mutex_;
        std::unique_lock lock(gate.mutex_);
        assert(gate.cv_.wait_for(lock, std::chrono::seconds(10), [&] { return gate.shared_waiters_ >= count; }));
    }
    static std::shared_ptr<MaintenancePool> MaintenanceWorkers(ChunkStore& store) {
        std::lock_guard lock(store.maintenance_mutex_);
        return store.maintenance_pool_;
    }
    static void StopMaintenance(ChunkStore& store) { store.StopMaintenanceThread(); }
    static void StartMaintenance(ChunkStore& store) { store.StartMaintenanceThread(); }
    static void WaitForMaintenance(ChunkStore& store) {
        std::shared_ptr<MaintenancePool> pool;
        std::shared_ptr<MaintenanceTask> task;
        {
            std::lock_guard lock(store.maintenance_mutex_);
            pool = store.maintenance_pool_;
            task = store.maintenance_task_;
        }
        assert(pool && task && !pool->Wait(task));
    }
    static void CheckEvictionRunsWhileCheckpointDeferred(ChunkStore& store) {
        assert(store.EnqueueBackgroundEviction());
        WaitForMaintenance(store);
        std::lock_guard lock(store.maintenance_mutex_);
        assert(!store.maintenance_eviction_requested_);
        assert(!store.maintenance_checkpoint_queue_.empty());
    }
    static void WaitMetadata(TableCatalog& catalog, bool shared, const std::exception_ptr* failure = nullptr) {
        WaitGate(catalog.backup_metadata_gate_, shared, failure);
    }
    // Until a capture on a member waits for another one, at any gate.
    static void WaitQueuedCapture(TableCatalog& catalog) {
        const auto waits = [](BackupMaintenanceGate& gate) {
            std::lock_guard lock(gate.mutex_);
            return gate.exclusive_waiters_ != 0U;
        };
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (!waits(catalog.member_capture_gate_) && !waits(catalog.backup_metadata_gate_)) {
            assert(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }
    }
    static void WaitFeatureMetadataReader(TableCatalog& catalog) {
        WaitGate(catalog.feature_metadata_gate_, true, nullptr);
    }
    static void NoteMetadataFailure(TableCatalog& catalog, std::exception_ptr& failure) {
        auto& gate = catalog.backup_metadata_gate_;
        std::lock_guard lock(gate.mutex_);
        failure = std::current_exception();
        gate.cv_.notify_all();
    }
    static auto Pin(Table& table) { return table.PinForBackup({}); }
    // Runs `while_held` while `table` is pinned for a backup, or while its
    // admission is paused, and releases it afterwards.
    static void WhilePinned(Table& table, const std::function<void()>& while_held) {
        const auto pin = Pin(table);
        while_held();
    }
    static void WhilePaused(Table& table, const std::function<void()>& while_held) {
        const auto pause = table.PauseAdmission({});
        while_held();
    }
    static std::shared_ptr<ChunkStore> BeginExclusive(Table& table) { return table.BeginExclusive(); }
    static void EndExclusive(Table& table, std::shared_ptr<ChunkStore> store, const TableOptions& options) {
        table.EndExclusive(std::move(store), options);
    }
    static void EndExclusive(Table& table, std::shared_ptr<ChunkStore> store) {
        EndExclusive(table, std::move(store), table.options_);
    }

  private:
    static void WaitGate(BackupMaintenanceGate& gate, bool shared, const std::exception_ptr* failure) {
        std::unique_lock lock(gate.mutex_);
        assert(gate.cv_.wait_for(lock, std::chrono::seconds(10), [&] {
            return (failure && *failure) || (shared ? gate.shared_waiters_ != 0U : gate.exclusive_waiters_ != 0U);
        }));
        if (failure && *failure) std::rethrow_exception(*failure);
    }
};
}
