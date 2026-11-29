#pragma once

#include <chrono>
#include <memory>

#include "chunkdb/chunk_store.hpp"
#include "txn_history.hpp"

namespace chunkdb {
struct TxnSnapshotTestAccess {
    static std::unique_ptr<TxnSnapshot> RegisterExpired(ChunkStore& store) {
        return store.txn_history_->Register(store.txn_history_, store.version_clock_,
            std::chrono::steady_clock::now() - std::chrono::seconds(1));
    }
};
}  // namespace chunkdb
