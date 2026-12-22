#pragma once

#include "chunkdb/chunk_store.hpp"
#include "statement_control.hpp"

namespace chunkdb {

[[nodiscard]] inline std::shared_lock<RegularChunkMutex> LockPointReadChunk(RegularChunkMutex& mutex) {
    if (!mutex.try_lock_shared()) return WaitStatementChunkShared(mutex);
    std::shared_lock lock(mutex, std::adopt_lock);
    if (auto* const statement = detail::current_statement) statement->Check();
    return lock;
}

}  // namespace chunkdb
