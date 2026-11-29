#pragma once

#include <cassert>
#include <chrono>
#include <exception>
#include <functional>
#include <mutex>
#include <utility>

#include "chunkdb/table_catalog.hpp"

namespace chunkdb {
struct BackupTestAccess {
    static void WaitMetadata(TableCatalog& catalog, bool shared, const std::exception_ptr* failure = nullptr) {
        auto& gate = catalog.backup_metadata_gate_;
        std::unique_lock lock(gate.mutex_);
        assert(gate.cv_.wait_for(lock, std::chrono::seconds(10), [&] {
            return (failure && *failure) || (shared ? gate.shared_waiters_ != 0U : gate.exclusive_waiters_ != 0U);
        }));
        if (failure && *failure) std::rethrow_exception(*failure);
    }
    static void NoteMetadataFailure(TableCatalog& catalog, std::exception_ptr& failure) {
        auto& gate = catalog.backup_metadata_gate_;
        std::lock_guard lock(gate.mutex_);
        failure = std::current_exception();
        gate.cv_.notify_all();
    }
    // Runs `while_held` while `table` is pinned for a backup, or while its
    // admission is paused, and releases it afterwards.
    static void WhilePinned(Table& table, const std::function<void()>& while_held) {
        const auto pin = table.PinForBackup({});
        while_held();
    }
    static void WhilePaused(Table& table, const std::function<void()>& while_held) {
        const auto pause = table.PauseAdmission(std::chrono::steady_clock::now() + std::chrono::seconds(10), {});
        while_held();
    }
    static std::shared_ptr<ChunkStore> BeginExclusive(Table& table) { return table.BeginExclusive(); }
    static void EndExclusive(Table& table, std::shared_ptr<ChunkStore> store, const TableOptions& options) {
        table.EndExclusive(std::move(store), options);
    }
};
}
