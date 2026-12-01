#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <windows.h>
#include <process.h>
#else
#include <unistd.h>
#endif

namespace chunkdb::test {
// The test thread publishes its phase, and worker hooks can report their own.
// The observer owns no server pointers.
class FeedPhaseWatchdog {
  public:
    explicit FeedPhaseWatchdog(std::string name,
                              std::chrono::milliseconds limit = std::chrono::seconds(60))
        : FeedPhaseWatchdog(std::move(name), limit, {}, {}) {}

    // A watchdog test can capture the report and continue its fixture after expiry.
    FeedPhaseWatchdog(std::string name, std::chrono::milliseconds limit, std::function<std::string()> detail,
        std::function<void(std::string)> capture_timeout)
        : name_(std::move(name)), limit_(limit), previous_(active_) {
        state_->timeout_detail = std::move(detail);
        std::fprintf(stderr, "BEGIN %s pid=%ld at=%s\n", name_.c_str(), Pid(), HostClocks::Now().utc.data());
        std::fflush(stderr);
        observer_ = std::thread([state = state_, name = name_, limit = limit_, capture_timeout = std::move(capture_timeout)] {
            std::unique_lock lock(state->mutex);
            auto wait = limit;
            while (!state->done) {
                const auto generation = state->generation;
                if (state->changed.wait_for(lock, wait, [&] { return state->done || state->generation != generation; })) {
                    wait = limit;
                    continue;
                }
                const auto now = HostClocks::Now();
                // The limit is time the host ran. On macOS steady_clock also
                // counts time the host slept, so a wait can end early in run
                // time; it then waits for the rest instead of ending the run.
                if (const auto ran = now.RanSince(state->changed_at)) {
                    const auto counted = *ran - state->simulated_suspension_ms;
                    if (counted < limit.count()) {
                        wait = limit - std::chrono::milliseconds(std::max<std::int64_t>(counted, 0));
                        continue;
                    }
                }
                std::fprintf(stderr, "TIMEOUT pid=%ld case=%s phase=%s limit_ms=%lld last_change=%s now=%s "
                             "waited_ms=%lld suspended_ms=%s\n", Pid(), name.c_str(), state->phase.data(),
                             static_cast<long long>(limit.count()),
                             state->changed_at.utc.data(), now.utc.data(),
                             static_cast<long long>(now.total_ms - state->changed_at.total_ms),
                             now.Suspended(state->changed_at).c_str());
                for (const auto& [thread, phase] : state->worker_phases) {
                    std::ostringstream id;
                    id << thread;
                    std::fprintf(stderr, "WORKER pid=%ld case=%s thread=%s last_phase=%s\n",
                                 Pid(), name.c_str(), id.str().c_str(), phase.data());
                }
                auto detail = std::move(state->timeout_detail);
                lock.unlock();
                std::string report;
                if (detail) {
                    try {
                        report = detail();
                        std::fprintf(stderr, "DETAIL pid=%ld case=%s %s\n", Pid(), name.c_str(), report.c_str());
                    } catch (const std::bad_alloc&) {
                        std::fprintf(stderr, "DETAIL pid=%ld case=%s unavailable: allocation failed\n", Pid(), name.c_str());
                    }
                }
                std::fflush(stderr);
                if (capture_timeout) {
                    capture_timeout(std::move(report));
                    return;
                }
                std::_Exit(124);
            }
        });
        active_ = this;
    }
    FeedPhaseWatchdog(const FeedPhaseWatchdog&) = delete;
    FeedPhaseWatchdog& operator=(const FeedPhaseWatchdog&) = delete;
    ~FeedPhaseWatchdog() {
        active_ = previous_;
        { std::lock_guard lock(state_->mutex); state_->done = true; }
        state_->changed.notify_all();
        observer_.join();
        std::fprintf(stderr, "END %s pid=%ld at=%s\n", name_.c_str(), Pid(), HostClocks::Now().utc.data());
        std::fflush(stderr);
    }
    static void Phase(std::string_view phase) {
        if (active_) Publish(active_->state_, active_->name_, phase);
    }
    // Must use an owned snapshot source that can be read without waiting for
    // the stalled test or server threads.
    static void SetTimeoutDetail(std::function<std::string()> detail) {
        if (!active_) return;
        std::lock_guard lock(active_->state_->mutex);
        active_->state_->timeout_detail = std::move(detail);
    }
    // Worker observers retain only a weak phase state, never a watchdog or
    // server pointer. A callback after group teardown is a harmless no-op.
    static std::function<void(std::string_view)> Reporter() {
        if (!active_) return [](std::string_view) {};
        return [state = std::weak_ptr<State>(active_->state_), name = active_->name_](std::string_view phase) {
            if (auto locked = state.lock()) Publish(locked, name, phase, true);
        };
    }
    static std::string_view Verb(std::string_view request) {
        const auto token = request.substr(0, request.find_first_of(" \t\r\n"));
        constexpr std::string_view verbs[]{"HELLO", "AUTH", "PING", "WATCH", "UNWATCH", "ACK",
            "CREATE", "DROP", "ALTER", "GRANT", "REVOKE", "MIGRATE", "BACKUP", "SHOW", "DESCRIBE",
            "SET", "GET", "UNSET", "SCAN", "FLUSH", "TXN", "BEGIN", "COMMIT", "ROLLBACK", "DISCARD"};
        for (const auto verb : verbs) if (token == verb) return verb;
        return "<bytes>"; // Raw parameters and binary fragments must never reach diagnostics.
    }
    static void Command(std::string_view action, std::string_view request) {
        Phase(std::string(action) + " " + std::string(Verb(request)));
    }
    // Counts `duration` since the last phase as time the host was suspended.
    static void SimulateSuspension(std::chrono::milliseconds duration) {
        if (!active_) return;
        std::lock_guard lock(active_->state_->mutex);
        active_->state_->simulated_suspension_ms += duration.count();
    }
    static void StalledControl() {
        FeedPhaseWatchdog watchdog("PhaseWatchdogStall", std::chrono::milliseconds(100));
        Phase("control: waiting for unreleased CV");
        std::mutex mutex;
        std::condition_variable never;
        std::unique_lock lock(mutex);
        never.wait(lock, [] { return false; });
    }
    static void SuppressWindowsDialogs() {
#ifdef _WIN32
        SetErrorMode(SEM_FAILCRITICALERRORS | SEM_NOGPFAULTERRORBOX);
        _set_error_mode(_OUT_TO_STDERR);
#endif
    }
  private:
    static long Pid() {
#ifdef _WIN32
        return static_cast<long>(_getpid());
#else
        return static_cast<long>(getpid());
#endif
    }
    // When a phase began, on two clocks: `running_ms` stops while the host is
    // suspended (asleep), `total_ms` does not, so their difference over a wait
    // is the time the host slept, which the limit does not count. A host that
    // freezes without suspending, or a paused VM, advances both clocks; only
    // other processes' timestamps tell that apart from a hang of this one.
    struct HostClocks {
        std::int64_t running_ms = 0;
        std::int64_t total_ms = 0;
        std::array<char, 32> utc{};
        static HostClocks Now() {
            HostClocks clocks;
#if defined(__APPLE__)
            clocks.running_ms = Milliseconds(CLOCK_UPTIME_RAW);
            clocks.total_ms = Milliseconds(CLOCK_MONOTONIC_RAW);
#elif defined(__linux__)
            clocks.running_ms = Milliseconds(CLOCK_MONOTONIC);
            clocks.total_ms = Milliseconds(CLOCK_BOOTTIME);
#else
            clocks.total_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count();
            clocks.running_ms = -1;
#endif
            const auto wall = std::chrono::system_clock::now();
            const std::time_t seconds = std::chrono::system_clock::to_time_t(wall);
            std::tm utc{};
#ifdef _WIN32
            gmtime_s(&utc, &seconds);
#else
            gmtime_r(&seconds, &utc);
#endif
            const auto millis = static_cast<unsigned>(std::chrono::duration_cast<std::chrono::milliseconds>(
                wall.time_since_epoch()).count() % 1000);
            // strftime bounds the date part by the buffer, so the compiler
            // need not prove the field widths; ".mmmZ" fills the rest.
            const std::size_t length = std::strftime(clocks.utc.data(), clocks.utc.size(), "%Y-%m-%dT%H:%M:%S", &utc);
            const char fraction[] = {'.', static_cast<char>('0' + millis / 100), static_cast<char>('0' + millis / 10 % 10),
                                     static_cast<char>('0' + millis % 10), 'Z', '\0'};
            if (length != 0 && length + sizeof(fraction) <= clocks.utc.size()) {
                std::copy(std::begin(fraction), std::end(fraction), clocks.utc.begin() + static_cast<std::ptrdiff_t>(length));
            }
            return clocks;
        }
        // Milliseconds the host ran since `since`, where that is known.
        [[nodiscard]] std::optional<std::int64_t> RanSince(const HostClocks& since) const {
            if (running_ms < 0 || since.running_ms < 0) return std::nullopt;
            return running_ms - since.running_ms;
        }
        [[nodiscard]] std::string Suspended(const HostClocks& since) const {
            if (running_ms < 0 || since.running_ms < 0) return "unknown";
            return std::to_string((total_ms - since.total_ms) - (running_ms - since.running_ms));
        }
#if defined(__APPLE__) || defined(__linux__)
        static std::int64_t Milliseconds(clockid_t clock) {
            timespec value{};
            if (clock_gettime(clock, &value) != 0) return -1;
            return static_cast<std::int64_t>(value.tv_sec) * 1000 + value.tv_nsec / 1000000;
        }
#endif
    };
    inline static thread_local FeedPhaseWatchdog* active_ = nullptr;
    std::string name_;
    std::chrono::milliseconds limit_;
    FeedPhaseWatchdog* previous_;
    struct State {
        std::mutex mutex;
        std::condition_variable changed;
        std::array<char, 256> phase{"group entry"};
        std::map<std::thread::id, std::array<char, 256>> worker_phases;
        std::function<std::string()> timeout_detail{};
        HostClocks changed_at = HostClocks::Now();
        std::size_t generation = 0U;
        std::int64_t simulated_suspension_ms = 0;
        bool done = false;
    };
    static void Publish(const std::shared_ptr<State>& state, const std::string& name, std::string_view phase,
                        bool worker = false) {
        {
            std::lock_guard lock(state->mutex);
            if (state->done) return;
            auto& destination = worker ? state->worker_phases[std::this_thread::get_id()] : state->phase;
            std::snprintf(destination.data(), destination.size(), "%.*s",
                          static_cast<int>(std::min(phase.size(), destination.size() - 1U)), phase.data());
            ++state->generation;
            state->changed_at = HostClocks::Now();
            state->simulated_suspension_ms = 0;
            std::fprintf(stderr, "PHASE pid=%ld case=%s phase=%s\n", Pid(), name.c_str(), destination.data());
            std::fflush(stderr);
        }
        state->changed.notify_all();
    }
    std::shared_ptr<State> state_ = std::make_shared<State>();
    std::thread observer_;
};
} // namespace chunkdb::test
