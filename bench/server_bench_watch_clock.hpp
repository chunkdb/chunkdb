#pragma once

#include <chrono>
#include <cstddef>
#include <functional>

#include "chunkdb/server_bench.hpp"

namespace chunkdb::server_bench::detail {

// Only the watch measurement uses this clock. Socket and drain deadlines
// always run on the real steady clock.
using WatchClock = std::function<std::chrono::steady_clock::time_point(std::size_t)>;
[[nodiscard]] BenchmarkReport RunWithWatchClock(const Args& args, const WatchClock& watch_now);

}  // namespace chunkdb::server_bench::detail
