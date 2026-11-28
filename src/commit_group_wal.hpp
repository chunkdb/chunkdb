#pragma once

#include <cstdint>
#include <functional>
#include <istream>

#include "chunkdb/chunk_store.hpp"
#include "commit_group_format.hpp"

namespace chunkdb {

class Geometry;

struct CommitGroupWalFrame {
    StoreId table_epoch{};
    ChunkCoord coord{};
    std::uint8_t dims = 0U;
    WalGroupRef group{};
    std::uint64_t revision = 0U;
    std::uint64_t commit_time_ms = 0U;
    std::uint64_t schema_version = 0U;
    std::uint64_t offset = 0U;
    std::uint64_t bytes = 0U;
    crypto::Sha256Digest sha256{};
};

enum class CommitGroupWalEnd { kComplete, kCrashTail, kInterruptedCreation };

struct CommitGroupWalScan {
    CommitGroupWalEnd end = CommitGroupWalEnd::kComplete;
    std::uint64_t complete_bytes = 0U;
};

struct CommitGroupLiveWal {
    StoreId table_epoch{};
    ChunkCoord coord{};
    std::uint8_t dims = 0U;
    std::uint64_t measured_bytes = 0U;
    CommitGroupWalScan scan{};
};

using CommitGroupWalFrameVisitor = std::function<void(const CommitGroupWalFrame&)>;
using CommitGroupLiveWalVisitor = std::function<void(const CommitGroupLiveWal&)>;

// Scans a pinned, measured live WAL from byte zero. The caller binds its
// namespace and table context and retains ownership of the input generation.
// Each complete GROUP frame is visited in WAL order, retaining one bounded
// frame and no collection of members. The visitor must keep its results
// private and discard them if the scan or the enclosing observation fails.
// The returned cut describes structural framing only; it cannot authorize
// replay or trimming before base, prefix and whole-group admission.
[[nodiscard]] CommitGroupWalScan ScanCommitGroupWal(std::istream& input, std::uint64_t measured_bytes,
    const Geometry& geometry, const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    const CommitGroupWalFrameVisitor& visit);

// Binds a discovered frame to its exact changed member in an already parsed
// directory decision. A match alone is neither a replay nor a durability proof.
void ValidateCommitGroupWalMember(const CommitGroupDecision& decision, const CommitGroupWalFrame& frame);

}  // namespace chunkdb
