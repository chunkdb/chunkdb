#include "maintenance_pool.hpp"
#include "wait_test_hook.hpp"
#include "chunk_store_internal.hpp"

#include <atomic>
#include <stdexcept>
#include <system_error>

#ifdef __linux__
#include <sys/prctl.h>
#endif

namespace chunkdb {
#ifdef CHUNKDB_FAILPOINTS
namespace {
std::atomic<void (*)()> turn_end_hook_for_tests{nullptr};
}  // namespace

void MaintenancePool::SetTurnEndHookForTests(void (*hook)()) noexcept {
    turn_end_hook_for_tests.store(hook, std::memory_order_release);
}
#endif

MaintenancePool::MaintenancePool(std::size_t workers) {
    if (workers == 0U) throw std::invalid_argument("maintenance_workers must be positive");
    workers_.reserve(workers);
#ifdef CHUNKDB_FAILPOINTS
    const bool fail_allocation = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_MAINTENANCE_START_ALLOC_FAIL_ONCE");
#endif
    try {
        for (std::size_t i = 0U; i < workers; ++i) {
#ifdef CHUNKDB_FAILPOINTS
            if (i == 1U && fail_allocation) throw std::bad_alloc();
#endif
            workers_.emplace_back([this] { Run(); });
        }
    } catch (const std::exception&) {
        { std::lock_guard lock(mutex_); stopping_ = true; }
        cv_.notify_all();
        for (auto& worker : workers_) worker.join();
        throw;
    }
}

MaintenancePool::~MaintenancePool() {
    { std::lock_guard lock(mutex_); stopping_ = true; }
    cv_.notify_all();
    for (auto& worker : workers_) worker.join();
}

std::shared_ptr<MaintenanceTask> MaintenancePool::MakeTask(std::function<bool()> step) {
    return std::shared_ptr<MaintenanceTask>(new MaintenanceTask(std::move(step)));
}

void MaintenancePool::Enqueue(const std::shared_ptr<MaintenanceTask>& task) {
    task->queued_ = true;
    if (tail_) tail_->next_ = task;
    else ready_ = task;
    tail_ = task.get();
}

bool MaintenancePool::Notify(const std::shared_ptr<MaintenanceTask>& task) {
    {
        std::lock_guard lock(mutex_);
        if (stopping_ || task->failure_ || task->cancelled_) return false;
        MarkReady(task);
    }
    cv_.notify_all();
    return true;
}

void MaintenancePool::MarkReady(const std::shared_ptr<MaintenanceTask>& task) {
    if (task->running_) task->again_ = true;
    else if (!task->queued_) Enqueue(task);
}

void MaintenancePool::RemoveDelayed(MaintenanceTask& task) {
    if (task.due_ == std::chrono::steady_clock::time_point::max()) return;
    auto* link = &delayed_;
    while (link->get() != &task) link = &(*link)->delayed_next_;
    *link = std::move(task.delayed_next_);
    task.due_ = std::chrono::steady_clock::time_point::max();
}

bool MaintenancePool::NotifyAt(const std::shared_ptr<MaintenanceTask>& task, std::chrono::steady_clock::time_point due) {
    {
        std::lock_guard lock(mutex_);
        if (stopping_ || task->failure_ || task->cancelled_) return false;
        if (task->due_ == due) return true;
        RemoveDelayed(*task);
        auto* link = &delayed_;
        while (*link && (*link)->due_ <= due) link = &(*link)->delayed_next_;
        task->due_ = due;
        task->delayed_next_ = std::move(*link);
        *link = task;
    }
    cv_.notify_all();
    return true;
}

void MaintenancePool::CancelDelayed(const std::shared_ptr<MaintenanceTask>& task) {
    {
        std::lock_guard lock(mutex_);
        RemoveDelayed(*task);
    }
    cv_.notify_all();
}

std::exception_ptr MaintenancePool::Wait(const std::shared_ptr<MaintenanceTask>& task) {
    std::unique_lock lock(mutex_);
    cv_.wait(lock, [&] { return !task->queued_ && !task->running_; });
    return task->failure_;
}

std::exception_ptr MaintenancePool::CancelAndWait(const std::shared_ptr<MaintenanceTask>& task) {
    std::unique_lock lock(mutex_);
    task->cancelled_ = true;
    RemoveDelayed(*task);
    if (task->queued_) {
        auto* link = &ready_;
        MaintenanceTask* previous = nullptr;
        while (link->get() != task.get()) {
            previous = link->get();
            link = &previous->next_;
        }
        *link = std::move(task->next_);
        if (tail_ == task.get()) tail_ = previous;
        task->queued_ = false;
    }
    cv_.notify_all();
#ifdef CHUNKDB_FAILPOINTS
    if (task->running_) WaitTestHook::Notify(WaitTestHook::Point::kMaintenance);
#endif
    cv_.wait(lock, [&] { return !task->running_; });
    return task->failure_;
}

void MaintenancePool::Run() {
#ifdef __linux__
    (void)prctl(PR_SET_NAME, kMaintenanceThreadName, 0UL, 0UL, 0UL);
#endif
    for (;;) {
        std::shared_ptr<MaintenanceTask> task;
        {
            std::unique_lock lock(mutex_);
            while (true) {
                if (!stopping_ && delayed_ && delayed_->due_ <= std::chrono::steady_clock::now()) {
                    const auto due = delayed_;
                    RemoveDelayed(*due);
                    if (!due->failure_) MarkReady(due);
                }
                if (stopping_ || ready_) break;
                if (delayed_) {
                    const auto due = delayed_->due_;
                    cv_.wait_until(lock, due);
                } else {
                    cv_.wait(lock);
                }
            }
            if (!ready_) return;
            task = std::move(ready_);
            ready_ = std::move(task->next_);
            if (!ready_) tail_ = nullptr;
            task->queued_ = false;
            task->running_ = true;
            task->again_ = false;
        }
        bool more = false;
        std::exception_ptr failure;
        try { more = task->step_(); }
        catch (const std::exception&) { failure = std::current_exception(); }
        {
            std::lock_guard lock(mutex_);
            task->running_ = false;
            if (!failure && !task->cancelled_ && (more || task->again_)) Enqueue(task);
            // The task owns the failure: a waiter may release its last
            // reference once it sees the turn end, so the worker never
            // destroys the exception the waiter rethrows.
            task->failure_ = std::move(failure);
            // Likewise the worker never destroys the callback state.
            task.reset();
        }
        cv_.notify_all();
#ifdef CHUNKDB_FAILPOINTS
        if (auto* hook = turn_end_hook_for_tests.load(std::memory_order_acquire)) hook();
#endif
    }
}
}  // namespace chunkdb
