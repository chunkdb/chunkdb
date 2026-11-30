#pragma once

#include <chrono>
#include <cstddef>
#include <functional>
#include <stop_token>
#include <thread>

#include "chunkdb/server_bench.hpp"

namespace chunkdb { struct FeedDeliveryTestHook; }

namespace chunkdb::server_bench::detail {

// Only the watch measurement uses this clock. Socket and drain deadlines
// always run on the real steady clock.
using WatchClock = std::function<std::chrono::steady_clock::time_point(std::size_t)>;
enum class WorkerGroup { kMeasured, kFailedLogin };
using WorkerLauncher = std::function<std::jthread(WorkerGroup, std::stop_token, std::function<void()>)>;
[[nodiscard]] BenchmarkReport RunWithWatchClock(const Args& args, const WatchClock& watch_now,
    const WorkerLauncher& worker_launcher = {}, FeedDeliveryTestHook* spawn_hook = nullptr);

}  // namespace chunkdb::server_bench::detail
