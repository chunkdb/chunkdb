#pragma once

#include <cstddef>
#include <istream>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "chunk_store_internal.hpp"
#include "chunkdb/change_feed.hpp"
#include "commit_group_wal.hpp"
#include "crypto.hpp"

namespace chunkdb {

struct WalReplayResult {
    std::size_t applied_records = 0;
    std::size_t applied_frames = 0;
    // Valid frames at or below the base revision: the image already holds
    // them.
    std::size_t skipped_frames = 0;
    // Revision and commit time of the last applied frame; zero when none.
    std::uint64_t revision = 0;
    std::uint64_t commit_time_ms = 0;
    // The header is valid for this store and chunk; frames were replayed.
    bool replayable = false;
    // A crash while the file was being created, before any frame: shorter
    // than a WAL header and a prefix of the header this chunk's WAL starts
    // with (feature flags aside), or empty, or nothing but zero bytes (a
    // filesystem that exposes unwritten blocks after a crash). It holds no
    // mutation.
    bool torn_creation = false;
    // Replay stopped before the end of the file (torn or invalid frame).
    bool tail_truncated_or_corrupt = false;
    // The stop has a shape a crash can leave: the failing frame reaches the
    // end of the file (cut short, or failing a checksum as the last bytes),
    // or no frame header with a valid checksum follows the stop. A frame that
    // is complete with both checksums valid was written whole, so its failure
    // is damage even as the last frame, like bytes after a failing frame.
    bool stopped_at_crash_tail = false;
    // Bytes from the start of the file through the last applied frame (the
    // header alone when none applied); what a writer keeps before appending.
    std::size_t valid_end = 0;
    std::string stop_reason;
    // Set when the values after the last applied frame break an invariant
    // (ChunkLayout::RequireValidVars, more than kVarMaxChunkBytesLimit): the
    // files are damaged, the state must not be used.
    std::string vars_problem;
};

struct WalFrameBoundary {
    std::uint64_t revision;
    std::size_t end;
};

struct FeedFrameInfo {
    std::uint64_t revision;
    std::uint64_t commit_time_ms;
    std::uint64_t schema_version;
    std::optional<std::string> user{};
    bool gc = false;
    // The frame's MESSAGE TLV.
    std::optional<FeedMessage> message{};
    std::optional<std::string> tag{};
};
// Validates the whole frame's framing and records without applying state.
// A GROUP frame is refused: no caller admits group members yet.
[[nodiscard]] FeedFrameInfo InspectFeedFrame(
    const std::vector<std::uint8_t>& frame, const Geometry& geometry, FeatureFlags features = {});
// One captured, headerless frame; validated with the same parser as recovery.
[[nodiscard]] FeedFrameInfo ReplayFeedFrame(
    const std::vector<std::uint8_t>& frame, const Geometry& geometry, ChunkState* state,
    FeatureFlags features = {});

// Validates a WAL file header for this store and chunk; throws
// std::runtime_error naming the defect.
void ValidateWalHeader(
    const std::vector<std::uint8_t>& bytes,
    const ChunkCoord& expected_chunk_coord,
    const StoreId& store_id,
    const FeatureFlags& store_features,
    std::uint8_t dims = 2U);

[[nodiscard]] bool IsInterruptedWalCreation(const std::vector<std::uint8_t>& bytes,
    const ChunkCoord& coord, const StoreId& table_id, std::uint8_t dims = 2U);

// Validates an acknowledged exact prefix without retaining the whole WAL.
// The borrowed stream starts at byte zero and may contain an ignored suffix.
// State is private scratch initialized from the owning image when present.
void ValidateWalPrefix(std::istream& input, std::uint64_t prefix_bytes, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    ChunkState state = {}, std::uint64_t schema_version = 0U);
void ValidateWalPrefix(std::istream& input, std::uint64_t prefix_bytes, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    ChunkState state, std::uint64_t schema_version, const ChunkIndexRecord* retained);

struct WalPrefixEvidence {
    std::uint64_t revision = 0U, commit_time_ms = 0U, schema_version = 0U;
    crypto::Sha256Digest sha256{};
};

// Replay an exact prefix over a checked base in private scratch.
// Reports its producing identity before any upgrade to the current schema and
// hashes exactly the bytes consumed. The callback checks each GROUP frame
// before it is applied or skipped. In a multi-coordinate proof all replay
// stays private until the whole dependency closure is verified. An absent
// callback refuses GROUP frames. A certificate must match at a complete cut.
[[nodiscard]] WalPrefixEvidence ReplayWalPrefixForEvidence(std::istream& input, std::uint64_t prefix_bytes,
    const Geometry& geometry, const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    ChunkState state, std::uint64_t schema_version, const CommitGroupWalFrameVisitor& require_group = {},
    const CommitWalPrefixCertificate& certified = {}, const CommitGroupWalBoundaryVisitor& visit_boundary = {});

// Replays the frames of a WAL onto `payload`, `presence_bitmap` and `vars`
// (the chunk's state from its image, whose revision is `base_revision`; 0
// without an image). Every frame is validated completely before it is
// applied, and frame revisions must increase; the first frame that fails
// stops replay with nothing of it applied. Frames at or below
// `base_revision` are validated and skipped: the image already holds them,
// and a WAL that outlived its checkpoint (a crash between publishing the
// image and removing the WAL) may lack frames the image holds, so applying
// them would mix old values into the newer state. Null `vars` stands for an
// image without values; the result is then discarded. The state given is
// laid out by schema version `base_schema_version` (0: the empty state of no
// image); each frame applies in its own version, the state moving forward to
// it, and the result is laid out by the current version.
[[nodiscard]] WalReplayResult ReplayWal(
    const std::vector<std::uint8_t>& wal_bytes,
    const Geometry& geometry,
    const ChunkCoord& chunk_coord,
    const StoreId& store_id,
    const FeatureFlags& store_features,
    std::uint64_t base_revision,
    std::uint64_t base_schema_version,
    std::vector<std::uint8_t>* payload,
    std::vector<std::uint8_t>* presence_bitmap,
    ChunkVars* vars,
    // Optional accepted frame ends, including frames already held by the image.
    // A rejected frame is never added; the caller must still check the result.
    std::vector<WalFrameBoundary>* boundaries = nullptr,
    std::shared_ptr<const ChunkColumnState>* chunk_columns = nullptr);

// The seekable binary stream starts at byte zero; measured_bytes fixes the
// admitted file extent. Retains one bounded frame, with the same replay and
// corruption classification as ReplayWal. Short reads and seek errors throw.
[[nodiscard]] WalReplayResult ReplayWalStream(std::istream& input, std::uint64_t measured_bytes,
    const Geometry& geometry, const ChunkCoord& coord, const StoreId& table_id,
    FeatureFlags features, std::uint64_t base_revision, std::uint64_t base_schema_version,
    std::vector<std::uint8_t>* payload, std::vector<std::uint8_t>* presence,
    ChunkVars* vars, std::vector<WalFrameBoundary>* boundaries = nullptr,
    std::shared_ptr<const ChunkColumnState>* chunk_columns = nullptr,
    const std::function<void()>& read_checkpoint = {});

// A known producing identity also binds any checksum-valid equal-revision
// frame that would otherwise be skipped below the replay base.
struct WalKnownIdentity { std::uint64_t revision, commit_time_ms; };
[[nodiscard]] WalReplayResult ReplayWal(
    const std::vector<std::uint8_t>& bytes, const Geometry& geometry, const ChunkCoord& coord,
    const StoreId& table_id, const FeatureFlags& features, std::uint64_t base_revision,
    std::uint64_t base_schema_version, std::vector<std::uint8_t>* payload,
    std::vector<std::uint8_t>* presence, ChunkVars* vars, std::vector<WalFrameBoundary>* boundaries,
    std::shared_ptr<const ChunkColumnState>* chunk_columns, std::optional<std::uint64_t> base_commit_time_ms,
    std::optional<WalKnownIdentity> retained_identity = {});
[[nodiscard]] WalReplayResult ReplayWalStream(std::istream& input, std::uint64_t measured_bytes,
    const Geometry& geometry, const ChunkCoord& coord, const StoreId& table_id,
    FeatureFlags features, std::uint64_t base_revision, std::uint64_t base_schema_version,
    std::vector<std::uint8_t>* payload, std::vector<std::uint8_t>* presence, ChunkVars* vars,
    std::vector<WalFrameBoundary>* boundaries, std::shared_ptr<const ChunkColumnState>* chunk_columns,
    const std::function<void()>& read_checkpoint, std::optional<std::uint64_t> base_commit_time_ms,
    std::optional<WalKnownIdentity> retained_identity = {});

struct WalStreamInfo {
    std::uint64_t first = 0U, last = 0U, first_schema = 0U;
};

// Inspect only a complete checksum-valid first frame. A cut or corrupt first
// append remains subject to ordinary recovery's tail policy; a complete frame
// with invalid records is refused. Retains at most one bounded frame.
[[nodiscard]] std::optional<FeedFrameInfo> InspectFirstWalFrameStream(std::istream& input,
    std::uint64_t measured_bytes, const Geometry& geometry, const ChunkCoord& coord,
    const StoreId& table_id, FeatureFlags features);

// Validate every whole frame in a measured WAL without retaining the file
// or constructing chunk state. Empty WALs have zero first/last revisions.
// checked_bytes receives the validated header and whole frames in file order.
[[nodiscard]] WalStreamInfo InspectWalStream(std::istream& input, std::uint64_t measured_bytes,
    const Geometry& geometry, const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    const std::function<void()>& read_checkpoint = {},
    const std::function<void(std::span<const std::uint8_t>)>& checked_bytes = {});
// Same validation, with a borrowed frame for each validated revision.
[[nodiscard]] WalStreamInfo VisitWalStream(std::istream& input, std::uint64_t measured_bytes,
    const Geometry& geometry, const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    const std::function<void(const FeedFrameInfo&, std::span<const std::uint8_t>)>& visit);

}  // namespace chunkdb
