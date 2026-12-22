#pragma once

#include <chrono>
#include <cstddef>

namespace chunkdb {

inline constexpr std::size_t kDefaultWalGroupCommitUpdates = 8;
inline constexpr std::size_t kDefaultMaxLoadedChunks = 65536;
// Keep transaction deadlines within the range of the steady clock.
inline constexpr auto kMaxTxnDuration =
    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::hours(24 * 365));

}  // namespace chunkdb
