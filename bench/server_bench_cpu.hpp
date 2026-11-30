#pragma once

#include <optional>

#ifndef _WIN32
#include <time.h>
#endif

namespace chunkdb::server_bench::detail {

#ifndef _WIN32
inline std::optional<double> PosixThreadCpuSeconds() {
    timespec now{};
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &now) != 0) return std::nullopt;
    return static_cast<double>(now.tv_sec) + static_cast<double>(now.tv_nsec) / 1e9;
}
#endif

// A missing or regressed counter cannot describe CPU use during an interval.
template <typename Counter>
Counter CpuCounterDelta(std::optional<Counter> start, std::optional<Counter> end) {
    if (!start || !end || *end < *start) return Counter{};
    return *end - *start;
}

}  // namespace chunkdb::server_bench::detail
