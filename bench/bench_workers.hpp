#pragma once

#include <cstddef>
#include <exception>
#include <mutex>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

namespace chunkdb::bench {

class WorkerPool {
    struct LaunchThread {
        std::jthread operator()(auto work) const { return std::jthread(std::move(work)); }
    };

  public:
    explicit WorkerPool(std::size_t workers, std::stop_source stop = {}) : stop_(std::move(stop)) {
        workers_.reserve(workers);
    }
    ~WorkerPool() {
        (void)stop_.request_stop();
        Join();
    }
    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    template <typename Work, typename Launch = LaunchThread>
    void Start(Work work, Launch launch = {}) {
        workers_.reserve(workers_.size() + 1U);
        workers_.push_back(launch([this, work = std::move(work)]() mutable {
            try {
                work(stop_.get_token());
            } catch (const std::exception&) {
                {
                    std::lock_guard lock(error_mutex_);
                    if (!error_) error_ = std::current_exception();
                }
                (void)stop_.request_stop();
            }
        }));
    }

    void Wait() {
        Join();
        if (error_) std::rethrow_exception(error_);
    }

  private:
    void Join() {
        for (auto& worker : workers_) {
            if (worker.joinable()) worker.join();
        }
    }

    std::stop_source stop_;
    std::mutex error_mutex_;
    std::exception_ptr error_;
    std::vector<std::jthread> workers_;
};

}  // namespace chunkdb::bench
