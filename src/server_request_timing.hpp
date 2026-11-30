#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <unordered_map>
#include <utility>
#include <vector>

namespace chunkdb {

using RequestTimingClock = std::chrono::steady_clock;

struct ServerRequestSample {
    RequestTimingClock::time_point input{}, parsed{}, executing{}, built{}, written{};
    bool polled = false;
};

// The benchmark registers after HELLO and before sending the first timed
// request. Only the current socket owner touches the in-progress timestamps.
class RequestTimingConnection {
  public:
    RequestTimingConnection(std::size_t client, std::size_t requests, std::size_t every)
        : client_(client), every_(every), count_(requests / every) { finished_.reserve(count_); }

    [[nodiscard]] std::size_t count() const noexcept { return count_; }
    [[nodiscard]] bool Samples(std::size_t index) const noexcept {
        const auto group = index / every_;
        if (group >= count_) return false;
        // Pick one offset per full group without aliasing a repeating request mix.
        auto offset = (std::uint64_t{group} + std::uint64_t{client_} * 0x9e3779b97f4a7c15ULL);
        offset = (offset ^ (offset >> 30)) * 0xbf58476d1ce4e5b9ULL;
        offset = (offset ^ (offset >> 27)) * 0x94d049bb133111ebULL;
        return index % every_ == (offset ^ (offset >> 31)) % every_;
    }

    void ObserveInput(RequestTimingClock::time_point at, bool polled) noexcept {
        if (!input_) {
            input_ = at;
            polled_ = polled;
        }
    }

    void Parsed() {
        if (Samples(next_++) && input_)
            active = ServerRequestSample{.input = *input_, .parsed = RequestTimingClock::now(), .polled = polled_};
        input_.reset();
    }

    void Written(RequestTimingClock::time_point at) {
        active->written = at;
        {
            std::lock_guard lock(mutex_);
            finished_.push_back(*active);
        }
        active.reset();
        ready_.notify_one();
    }

    std::vector<ServerRequestSample> Take(std::chrono::milliseconds timeout) {
        std::unique_lock lock(mutex_);
        // The peer can receive the last reply before send returns here.
        if (!ready_.wait_for(lock, timeout, [&] { return finished_.size() == count_; }))
            throw std::runtime_error("missing server request timing samples");
        return std::move(finished_);
    }

    std::optional<ServerRequestSample> active{};

  private:
    const std::size_t client_, every_, count_;
    std::size_t next_ = 0U;
    std::optional<RequestTimingClock::time_point> input_{};
    bool polled_ = false;
    std::mutex mutex_;
    std::condition_variable ready_;
    std::vector<ServerRequestSample> finished_;
};

class ServerRequestTiming {
  public:
    void Register(std::uint64_t id, const std::shared_ptr<RequestTimingConnection>& connection) {
        std::lock_guard lock(mutex_);
        registrations_.emplace(id, connection);
    }

    std::shared_ptr<RequestTimingConnection> Claim(std::uint64_t id) {
        std::lock_guard lock(mutex_);
        auto node = registrations_.extract(id);
        return node.empty() ? nullptr : std::move(node.mapped());
    }

  private:
    std::mutex mutex_;
    std::unordered_map<std::uint64_t, std::shared_ptr<RequestTimingConnection>> registrations_;
};

}  // namespace chunkdb
