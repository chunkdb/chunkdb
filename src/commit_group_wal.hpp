#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <istream>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/schema.hpp"
#include "commit_group_format.hpp"

namespace chunkdb {

class Geometry;

// Shared by all WALs of one scanned table. One compact block shape per
// version and one historical chunk-column schema, never replay layouts.
class CommitGroupWalSchema {
  public:
    struct BlockShape {
        std::uint64_t payload_bytes = 0U;
        std::size_t variable_columns = 0U;
    };
    explicit CommitGroupWalSchema(const Geometry& geometry);
    [[nodiscard]] const Geometry& geometry() const noexcept { return geometry_; }
    [[nodiscard]] const BlockShape& BlockAt(std::uint64_t version) const;
    [[nodiscard]] const TableSchema& ChunkColumnsAt(std::uint64_t version);

  private:
    const Geometry& geometry_;
    std::vector<BlockShape> blocks_;
    TableSchema chunk_columns_{};
    std::uint64_t chunk_columns_version_ = 0U;
};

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
    crypto::Sha256Digest complete_sha256{};  // raw bytes through complete_bytes
};

struct CommitGroupLiveWal {
    StoreId table_epoch{};
    ChunkCoord coord{};
    std::uint8_t dims = 0U;
    std::uint64_t measured_bytes = 0U;
    CommitGroupWalScan scan{};
    bool history_only = false;
};

using CommitGroupWalFrameVisitor = std::function<void(const CommitGroupWalFrame&)>;
using CommitGroupLiveWalVisitor = std::function<void(const CommitGroupLiveWal&)>;
using CommitGroupLiveTableVisitor = std::function<void(const StoreId&, std::string_view)>;
// Called at the complete header and each complete frame boundary, with the
// running hash of the checked bytes.
using CommitGroupWalBoundaryVisitor = std::function<void(std::uint64_t, const crypto::Sha256&)>;
using CheckedWalFrameVisitor = std::function<void(std::uint64_t offset, std::uint64_t revision,
    std::uint16_t flags, std::uint64_t schema_version)>;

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
[[nodiscard]] CommitGroupWalScan ScanCommitGroupWal(std::istream& input, std::uint64_t measured_bytes,
    CommitGroupWalSchema& schema, const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    const CommitGroupWalFrameVisitor& visit, const CheckedWalFrameVisitor& visit_checked = {},
    const CommitGroupWalBoundaryVisitor& visit_boundary = {});

// Binds a discovered frame to its exact changed member in an already parsed
// directory decision. A match alone is neither a replay nor a durability proof.
void ValidateCommitGroupWalMember(const CommitGroupDecision& decision, const CommitGroupWalFrame& frame);
// The caller has already selected the decision's ordinal by group ID and count.
void ValidateCommitGroupWalMember(const CommitGroupMember& member, const CommitGroupWalFrame& frame);
// Null for an exact match, otherwise the same reason used by validation.
[[nodiscard]] const char* CommitGroupWalMemberMismatch(const CommitGroupMember& member, const CommitGroupWalFrame& frame) noexcept;

}  // namespace chunkdb
