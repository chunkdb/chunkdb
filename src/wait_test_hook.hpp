#pragma once

#ifdef CHUNKDB_FAILPOINTS
#include <cstddef>
#include <future>
#include <utility>

namespace chunkdb {

// Observe contention only on the calling thread, without changing admission
// or the predicate that releases the waiter.
class WaitTestHook {
  public:
    enum class Point { kStatementMutex, kTableBusy, kTablePins, kLeases, kWriterProbe, kCheckpointIo, kWalCapacity, kReplicationLog, kWritePause };

    explicit WaitTestHook(Point point, std::promise<void>* reached = nullptr)
        : point_(point), reached_(reached), previous_(std::exchange(current_, this)) {}
    ~WaitTestHook() { current_ = previous_; }
    WaitTestHook(const WaitTestHook&) = delete;
    WaitTestHook& operator=(const WaitTestHook&) = delete;

    static void Notify(Point point) {
        auto* hook = current_;
        if (hook && hook->point_ == point && ++hook->count_ == 1U && hook->reached_)
            hook->reached_->set_value();
    }
    [[nodiscard]] std::size_t count() const { return count_; }

  private:
    static inline thread_local WaitTestHook* current_ = nullptr;
    Point point_;
    std::promise<void>* reached_;
    WaitTestHook* previous_;
    std::size_t count_ = 0U;
};

}  // namespace chunkdb
#endif
