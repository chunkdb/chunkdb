#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

namespace chunkdb {
class MaintenancePool;
inline constexpr char kMaintenanceThreadName[] = "chunkdb-maint";

class MaintenanceTask {
  private:
    friend class MaintenancePool;
    explicit MaintenanceTask(std::function<bool()> step) : step_(std::move(step)) {}
    std::function<bool()> step_;
    std::shared_ptr<MaintenanceTask> next_;
    std::shared_ptr<MaintenanceTask> delayed_next_;
    std::chrono::steady_clock::time_point due_ = std::chrono::steady_clock::time_point::max();
    std::exception_ptr failure_;
    bool queued_ = false;
    bool running_ = false;
    bool again_ = false;
    bool cancelled_ = false;
};

// A callback completes one bounded turn and returns whether work remains.
// Callers close their own admission before cancelling and retain callback owners.
// A worker drops its task reference before waiters can see the turn end.
class MaintenancePool {
  public:
    explicit MaintenancePool(std::size_t workers);
    ~MaintenancePool();
    MaintenancePool(const MaintenancePool&) = delete;
    MaintenancePool& operator=(const MaintenancePool&) = delete;

    [[nodiscard]] std::shared_ptr<MaintenanceTask> MakeTask(std::function<bool()> step);
    [[nodiscard]] bool Notify(const std::shared_ptr<MaintenanceTask>& task);
    // One timer per task, independent of immediate notifications. The owner
    // cancels it after closing admission and before waiting for queued work.
    [[nodiscard]] bool NotifyAt(const std::shared_ptr<MaintenanceTask>& task, std::chrono::steady_clock::time_point due);
    void CancelDelayed(const std::shared_ptr<MaintenanceTask>& task);
    [[nodiscard]] std::exception_ptr Wait(const std::shared_ptr<MaintenanceTask>& task);
    // Unlink a pending turn and wait only for a turn that has started.
    [[nodiscard]] std::exception_ptr CancelAndWait(const std::shared_ptr<MaintenanceTask>& task);
#ifdef CHUNKDB_FAILPOINTS
    // Runs on a worker after waiters can see the end of a turn.
    static void SetTurnEndHookForTests(void (*hook)()) noexcept;
#endif

  private:
    void Enqueue(const std::shared_ptr<MaintenanceTask>& task);
    void RemoveDelayed(MaintenanceTask& task);
    void MarkReady(const std::shared_ptr<MaintenanceTask>& task);
    void Run();
    std::mutex mutex_;
    std::condition_variable cv_;
    std::shared_ptr<MaintenanceTask> ready_;
    std::shared_ptr<MaintenanceTask> delayed_;
    MaintenanceTask* tail_ = nullptr;
    bool stopping_ = false;
    std::vector<std::thread> workers_;
};
}  // namespace chunkdb
