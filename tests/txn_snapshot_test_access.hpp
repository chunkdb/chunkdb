#pragma once

#include <chrono>
#include <memory>

#include "chunkdb/chunk_store.hpp"

namespace chunkdb {
struct TxnSnapshotTestAccess {
    static std::unique_ptr<TxnSnapshot> RegisterExpired(ChunkStore& store) {
        return store.RegisterTxnSnapshot(std::chrono::steady_clock::now() - std::chrono::seconds(1));
    }
};
}  // namespace chunkdb
