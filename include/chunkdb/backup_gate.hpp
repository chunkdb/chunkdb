#pragma once

#include <condition_variable>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <stop_token>
#include <utility>

namespace chunkdb {
// Maintenance never waits while holding a chunk lock. Backup can wait for
// existing maintenance, with shutdown notifying the same condition directly.
class BackupMaintenanceGate {
  public:
    void lock() {
        std::unique_lock lock(mutex_);
        ExclusiveWaiter waiter(*this);
        cv_.wait(lock, [&] { return !exclusive_ && readers_ == 0U; });
        exclusive_ = true;
    }
    [[nodiscard]] bool lock(std::stop_token cancelled) {
        std::unique_lock lock(mutex_);
        ExclusiveWaiter waiter(*this);
        const bool ready = cv_.wait(lock, cancelled, [&] { return !exclusive_ && readers_ == 0U; });
        if (!ready || cancelled.stop_requested()) return false;
        exclusive_ = true;
        return true;
    }
    [[nodiscard]] bool lock_until(std::chrono::steady_clock::time_point deadline, std::stop_token cancelled) {
        std::unique_lock lock(mutex_);
        ExclusiveWaiter waiter(*this);
        const bool ready = cv_.wait_until(lock, cancelled, deadline, [&] { return !exclusive_ && readers_ == 0U; });
        if (!ready || cancelled.stop_requested()) return false;
        exclusive_ = true;
        return true;
    }
    bool try_lock() {
        std::lock_guard lock(mutex_);
        if (exclusive_ || readers_ != 0U) return false;
        exclusive_ = true;
        cv_.notify_all();
        return true;
    }
    void unlock() {
        std::lock_guard lock(mutex_);
        exclusive_ = false;
        cv_.notify_all();
        NotifyShared();
    }
    void lock_shared() {
        std::unique_lock lock(mutex_);
        cv_.wait(lock, [&] { return !exclusive_ && exclusive_waiters_ == 0U; });
        ++readers_;
    }
    [[nodiscard]] bool lock_shared(std::stop_token cancelled) {
        std::unique_lock lock(mutex_);
        SharedWaiter waiter(*this);
        const bool ready = cv_.wait(lock, cancelled, [&] { return !exclusive_ && exclusive_waiters_ == 0U; });
        if (!ready || cancelled.stop_requested()) return false;
        ++readers_;
        return true;
    }
    bool try_lock_shared() {
        std::lock_guard lock(mutex_);
        if (exclusive_ || exclusive_waiters_ != 0U) return false;
        ++readers_;
        return true;
    }
    bool SharedAdmissionOpen() {
        std::lock_guard lock(mutex_);
        return !exclusive_ && exclusive_waiters_ == 0U;
    }
    // The caller releases its chunk lock before waiting. An exclusive
    // waiter also wakes it so it can write through the backup to the WAL.
    bool WaitForSharedWork(const std::uint64_t& generation, std::uint64_t observed, std::stop_token stop,
        std::optional<std::chrono::steady_clock::time_point> deadline) {
        std::unique_lock lock(mutex_);
        SharedWaiter waiter(*this);
        const auto ready = [&] {
            return generation != observed || exclusive_ || exclusive_waiters_ != 0U;
        };
        return deadline ? cv_.wait_until(lock, stop, *deadline, ready) : cv_.wait(lock, stop, ready);
    }
    // Serialize the queue-to-running transition with WaitForSharedWork's
    // predicate and sleep. The worker still holds the chunk lock.
    void StartSharedWork(std::uint64_t& generation) {
        std::lock_guard lock(mutex_);
        ++generation;
        if (shared_waiters_ != 0U) cv_.notify_all();
    }
    // A reusable maintenance job can suspend without occupying a worker.
    // Its one-shot notification runs under the gate mutex when shared
    // admission reopens, including when the last exclusive waiter cancels.
    bool TryLockSharedOrNotify(void (*notify)(void*), void* context) {
        std::lock_guard lock(mutex_);
        if (exclusive_ || exclusive_waiters_ != 0U) {
            shared_notify_ = notify;
            shared_context_ = context;
            cv_.notify_all();
            return false;
        }
        ++readers_;
        return true;
    }
    void unlock_shared() {
        std::lock_guard lock(mutex_);
        --readers_;
        if (readers_ == 0U) cv_.notify_all();
    }
  private:
    friend struct BackupTestAccess;
    void NotifyShared() {
        if (exclusive_ || exclusive_waiters_ != 0U) return;
        if (auto notify = std::exchange(shared_notify_, nullptr)) notify(shared_context_);
    }
    // Constructed and destroyed under mutex_, including cancellation and
    // exceptional waits. A queued backup closes admission to new maintenance.
    struct ExclusiveWaiter {
        explicit ExclusiveWaiter(BackupMaintenanceGate& gate) : gate_(gate) {
            ++gate_.exclusive_waiters_;
            gate_.cv_.notify_all();
        }
        ~ExclusiveWaiter() {
            --gate_.exclusive_waiters_;
            gate_.cv_.notify_all();
            gate_.NotifyShared();
        }
        BackupMaintenanceGate& gate_;
    };
    struct SharedWaiter {
        explicit SharedWaiter(BackupMaintenanceGate& gate) : gate_(gate) {
            ++gate_.shared_waiters_;
            gate_.cv_.notify_all();
        }
        ~SharedWaiter() { --gate_.shared_waiters_; gate_.cv_.notify_all(); }
        BackupMaintenanceGate& gate_;
    };
    std::size_t shared_waiters_ = 0;
    std::size_t exclusive_waiters_ = 0;
    std::mutex mutex_;
    std::condition_variable_any cv_;
    std::size_t readers_ = 0;
    bool exclusive_ = false;
    void (*shared_notify_)(void*) = nullptr;
    void* shared_context_ = nullptr;
};
} // namespace chunkdb
