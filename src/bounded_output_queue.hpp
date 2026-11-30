#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <exception>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

namespace chunkdb {

// Admissions only touch the queue. A single consumer performs output
// without holding the queue mutex. When full, keep the older entries.
template <typename Entry, std::size_t Capacity>
class BoundedOutputQueue {
  public:
    BoundedOutputQueue(std::function<void(const Entry&)> write, std::function<void(std::size_t)> report_drops)
        : write_(std::move(write)), report_drops_(std::move(report_drops)), worker_([this] { Run(); }) {}

    ~BoundedOutputQueue() {
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        changed_.notify_all();
        worker_.join();
    }

    void Submit(Entry entry) {
        {
            std::lock_guard lock(mutex_);
            if (entries_.size() == Capacity) ++drops_;
            else entries_.push_back(std::move(entry));
        }
        changed_.notify_all();
    }

    void RecordDrop() {
        {
            std::lock_guard lock(mutex_);
            ++drops_;
        }
        changed_.notify_all();
    }

    // Call only after the producers whose entries are needed have finished.
    void Drain() {
        std::unique_lock lock(mutex_);
        changed_.wait(lock, [this] { return entries_.empty() && drops_ == 0U && !writing_; });
    }

  private:
    void Run() {
        std::unique_lock lock(mutex_);
        for (;;) {
            changed_.wait(lock, [this] { return stopping_ || !entries_.empty() || drops_ != 0U; });
            if (entries_.empty() && drops_ == 0U) return;
            // Drain the preceding entries first, then report a batch of drops.
            writing_ = true;
            if (!entries_.empty()) {
                auto entry = std::move(entries_.front());
                entries_.pop_front();
                lock.unlock();
                try {
                    write_(entry);
                } catch (const std::exception&) {
                    RecordDrop();
                }
            } else {
                const auto drops = std::exchange(drops_, 0U);
                lock.unlock();
                try {
                    report_drops_(drops);
                } catch (const std::exception&) {
                    // The diagnostic output is itself unavailable.
                }
            }
            lock.lock();
            writing_ = false;
            changed_.notify_all();
        }
    }

    const std::function<void(const Entry&)> write_;
    const std::function<void(std::size_t)> report_drops_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::deque<Entry> entries_;
    std::size_t drops_ = 0U;
    bool stopping_ = false;
    bool writing_ = false;
    std::thread worker_;
};

}  // namespace chunkdb
