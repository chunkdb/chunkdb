#pragma once

#include <functional>
#include <optional>
#include <utility>

#include "commit_group_wal.hpp"
#include "wal_replay.hpp"

namespace chunkdb::wal_detail {

struct FrameWindow {
    const std::vector<std::uint8_t>& bytes;
    std::size_t offset;
};

// Each window remains valid until the next Frame call.
// Header is stable for the entire replay and includes the admitted header prefix.
class ReplaySource {
  public:
    virtual ~ReplaySource() = default;
    virtual std::size_t Size() const = 0;
    virtual const std::vector<std::uint8_t>& Header() const = 0;
    virtual FrameWindow Frame(std::size_t position) = 0;
    virtual bool AllZeroAfterHeader() = 0;
    virtual bool HasLaterFrameHeader(std::size_t position) = 0;
};

class GroupReplaySource : public ReplaySource {
  public:
    // Group tail searches refuse when candidate checks exhaust their byte budget.
    virtual bool HasLaterGroupFrameHeader(std::size_t position) = 0;
    // A complete extent with independently checked header and body CRCs.
    // A candidate wholly enclosed by a known payload is part of that payload.
    using PayloadContains = std::function<bool(std::size_t position, std::size_t bytes)>;
    virtual bool HasLaterCompleteFrame(std::size_t position, const PayloadContains& contains = {}) = 0;
};

WalReplayResult ReplayFromSource(ReplaySource& source, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, const FeatureFlags& features,
    std::uint64_t base_revision, std::uint64_t base_schema_version,
    std::vector<std::uint8_t>* payload, std::vector<std::uint8_t>* presence,
    ChunkVars* vars, std::vector<WalFrameBoundary>* boundaries,
    std::shared_ptr<const ChunkColumnState>* chunk_columns,
    std::optional<std::uint64_t> base_commit_time_ms = {}, std::optional<WalKnownIdentity> retained_identity = {});

// Parse once, then let the exact-prefix reader admit the frame and prepare the
// private state in its schema. A false result from prepare skips application.
void ReplayPrefixFrame(const std::vector<std::uint8_t>& bytes, const Geometry& geometry, FeatureFlags features,
    ChunkState& state, const std::function<bool(std::uint64_t, std::uint64_t, std::uint64_t,
        const std::optional<WalGroupRef>&)>& prepare);

CommitGroupWalScan ScanCommitGroupWalFromSource(GroupReplaySource& source, CommitGroupWalSchema& schema,
    const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    const std::function<void(const CommitGroupWalFrame&)>& visit);

}  // namespace chunkdb::wal_detail
