#pragma once

#include <atomic>
#include <cassert>
#include <mutex>

#include "change_feed.hpp"
#include "chunkdb/chunk_store.hpp"

namespace chunkdb {
inline void FeedTestAccess::SynchronizeCompletionWait(ChunkStore& store) {
    // The hook signalled under this mutex. With the writer still paused,
    // acquiring it here orders the test after the scanner or backup began waiting.
    auto& producers = *store.write_producers_;
    std::lock_guard lock(producers.completion_mutex_);
    assert(producers.completion_waiters_.load(std::memory_order_seq_cst) != 0U);
}
}  // namespace chunkdb
