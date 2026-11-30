#pragma once

#include <span>

namespace chunkdb::bench {

// Linear interpolation between samples at rank p/100 * (n - 1).
inline double PercentileFromSorted(std::span<const double> sorted, double p) {
    if (sorted.empty()) {
        return 0.0;
    }
    if (p <= 0.0) {
        return sorted.front();
    }
    if (p >= 100.0) {
        return sorted.back();
    }
    const double rank = (p / 100.0) * static_cast<double>(sorted.size() - 1);
    const auto lower = static_cast<std::size_t>(rank);
    if (lower == sorted.size() - 1) {
        return sorted.back();
    }
    return sorted[lower] + (sorted[lower + 1] - sorted[lower]) * (rank - static_cast<double>(lower));
}

}  // namespace chunkdb::bench
