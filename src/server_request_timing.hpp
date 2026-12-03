#pragma once

#include "request_storage_timing.hpp"

#include <atomic>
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
    std::optional<RequestTimingClock::time_point> input{}, parsed{}, executing{}, built{};
    std::optional<RequestTimingClock::time_point> send_started{}, write_attempt{}, written{};
    bool polled = false;
    RequestStorageTiming storage{};
};

// The benchmark registers after HELLO and before sending the first timed
// request. Only the current socket owner touches the in-progress timestamps.
class RequestTimingConnection {
  public:
    RequestTimingConnection(std::size_t client, std::size_t requests, std::size_t every)
        : client_(client), every_(every), samples_(requests / every) {}

    [[nodiscard]] std::size_t count() const noexcept { return samples_.size(); }
    [[nodiscard]] bool Samples(std::size_t index) const noexcept {
        const auto group = index / every_;
        if (group >= count()) return false;
        // Pick one offset per full group without aliasing a repeating request mix.
        auto offset = (std::uint64_t{group} + std::uint64_t{client_} * 0x9e3779b97f4a7c15ULL);
        offset = (offset ^ (offset >> 30)) * 0xbf58476d1ce4e5b9ULL;
        offset = (offset ^ (offset >> 27)) * 0x94d049bb133111ebULL;
        return index % every_ == (offset ^ (offset >> 31)) % every_;
    }

    [[nodiscard]] std::size_t SampleSlot(std::size_t index) const noexcept { return index / every_; }

    void ObserveInput(RequestTimingClock::time_point at, bool polled) noexcept {
        if (!Samples(next_)) return;
        auto& slot = samples_[SampleSlot(next_)];
        if (slot.value.input) return;
        slot.value.input = at;
        slot.value.polled = polled;
        slot.Publish(Stage::kInput);
    }

    void Parsed() noexcept {
        const auto index = next_++;
        active_ = Samples(index) ? &samples_[SampleSlot(index)] : nullptr;
        if (!active_) return;
        active_->value.parsed = RequestTimingClock::now();
        active_->Publish(Stage::kParsed);
    }

    void ExecutionStarted() noexcept {
        if (!active_) return;
        active_->value.executing = RequestTimingClock::now();
        active_->Publish(Stage::kExecuting);
    }

    void ReplyBuilt() noexcept {
        if (!active_) return;
        active_->value.built = RequestTimingClock::now();
        active_->Publish(Stage::kBuilt);
    }

    [[nodiscard]] RequestStorageTiming* ActiveStorageTiming() noexcept {
        return active_ ? &active_->value.storage : nullptr;
    }

    [[nodiscard]] RequestTimingClock::time_point BeforeSend() noexcept {
        if (!active_ || !active_->value.built) return {};
        const auto at = RequestTimingClock::now();
        if (!active_->value.send_started) {
            active_->value.send_started = at;
            active_->Publish(Stage::kSending);
        }
        return at;
    }

    void Written(RequestTimingClock::time_point attempt) {
        if (!active_ || !active_->value.built) return;
        active_->value.written = RequestTimingClock::now();
        active_->value.write_attempt = attempt;
        active_->Publish(Stage::kWritten);
        const bool last = active_ == &samples_.back();
        active_ = nullptr;
        if (last) {
            {
                std::lock_guard lock(mutex_);
                last_written_ = true;
            }
            ready_.notify_one();
        }
    }

    std::vector<ServerRequestSample> Take(std::chrono::milliseconds timeout) {
        {
            std::unique_lock lock(mutex_);
            // The peer can receive the last reply before send returns here.
            if (!ready_.wait_for(lock, timeout, [&] { return samples_.empty() || last_written_; }))
                throw std::runtime_error("missing server request timing samples");
        }
        auto result = Snapshot();
        for (const auto& sample : result)
            if (!sample.written) throw std::runtime_error("missing server request timing samples");
        return result;
    }

    // A failed client can leave a server owner still parsing or executing.
    // Copy only timestamps that owner has published, and never wait for them.
    [[nodiscard]] std::vector<ServerRequestSample> Snapshot() const {
        std::vector<ServerRequestSample> result;
        result.reserve(count());
        for (const auto& slot : samples_) result.push_back(slot.Read());
        return result;
    }

  private:
    enum class Stage { kNone, kInput, kParsed, kExecuting, kBuilt, kSending, kWritten };
    struct Slot {
        ServerRequestSample value{};
        std::atomic<Stage> through{Stage::kNone};

        void Publish(Stage stage) noexcept { through.store(stage, std::memory_order_release); }
        [[nodiscard]] ServerRequestSample Read() const {
            const auto stage = through.load(std::memory_order_acquire);
            ServerRequestSample sample;
            // Each field has one writer and becomes immutable when published.
            if (stage >= Stage::kInput) {
                sample.input = value.input;
                sample.polled = value.polled;
            }
            if (stage >= Stage::kParsed) sample.parsed = value.parsed;
            if (stage >= Stage::kExecuting) sample.executing = value.executing;
            if (stage >= Stage::kBuilt) {
                sample.built = value.built;
                sample.storage = value.storage;
            }
            if (stage >= Stage::kSending) sample.send_started = value.send_started;
            if (stage >= Stage::kWritten) {
                sample.write_attempt = value.write_attempt;
                sample.written = value.written;
            }
            return sample;
        }
    };

    const std::size_t client_, every_;
    std::vector<Slot> samples_;
    std::size_t next_ = 0U;
    Slot* active_ = nullptr;
    std::mutex mutex_;
    std::condition_variable ready_;
    bool last_written_ = false;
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
