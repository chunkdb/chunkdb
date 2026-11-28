#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/crc32.hpp"
#include "commit_group_wal.hpp"
#include "feature_flags.hpp"
#include "wal_replay.hpp"
#include "wal_writer.hpp"

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;
const StoreId kTable{1U};
const StoreId kOtherTable{2U};
const CommitGroupId kDirectory{3U};
const CommitGroupId kGroup{4U};
constexpr FeatureFlags kPlain{.incompat = kFeatureChunkModel};
constexpr FeatureFlags kGrouped{.incompat = kFeatureChunkModel | kFeatureCommitGroups};
constexpr ChunkCoord kCoord{-2, 5};
constexpr ChunkCoord kOtherCoord{8, -1, -4};

Geometry MakeGeometry(std::uint8_t dims = 2U) {
    GeometryConfig config;
    config.dims = dims;
    config.chunk_width_blocks = 2U;
    config.chunk_height_blocks = 1U;
    config.block_bits = 8U;
    return Geometry(config);
}

Bytes Frame(std::uint64_t revision, std::optional<WalGroupRef> group = {}, std::uint8_t value = 7U,
    std::uint64_t schema = 1U) {
    Bytes bytes;
    const auto finish = [&](WalFrameBuilder& frame) {
        frame.AppendSpan(0U, &value, 1U);
        (void)frame.Finish(revision, revision * 10U);
    };
    if (group) {
        WalFrameBuilder frame(&bytes, schema, {}, {}, false, *group);
        finish(frame);
    } else {
        WalFrameBuilder frame(&bytes, schema);
        finish(frame);
    }
    return bytes;
}

void Append(Bytes& wal, const Bytes& frame) { wal.insert(wal.end(), frame.begin(), frame.end()); }

template <typename F>
void RejectWith(std::string_view reason, F&& action) {
    bool refused = false;
    try { action(); }
    catch (const std::runtime_error& error) { refused = std::string_view(error.what()).find(reason) != std::string_view::npos; }
    assert(refused);
}

struct Discovery {
    CommitGroupWalScan scan{};
    std::vector<CommitGroupWalFrame> frames;
};

Discovery Scan(const Bytes& wal, const Geometry& geometry, FeatureFlags features = kGrouped,
    const ChunkCoord& coord = kCoord, const StoreId& table = kTable) {
    std::istringstream input(std::string(wal.begin(), wal.end()), std::ios::binary);
    Discovery result;
    result.scan = ScanCommitGroupWal(input, wal.size(), geometry, coord, table, features,
        [&](const auto& frame) { result.frames.push_back(frame); });
    return result;
}

CommitGroupMember Member(const StoreId& table, const ChunkCoord& coord, std::uint8_t dims,
    std::uint64_t revision, std::uint64_t offset, const Bytes& frame) {
    return {.table_epoch = table, .dims = dims, .kind = CommitGroupMemberKind::kChanged, .coord = coord,
        .revision = revision, .commit_time_ms = revision * 10U, .schema_version = 1U,
        .wal_before_bytes = offset, .frame_offset = offset, .frame_bytes = frame.size(),
        .frame_sha256 = crypto::Sha256Of(frame), .rollback_base = {}, .certified_prefix = {}};
}

void ExactMemberBinding() {
    const auto geometry = MakeGeometry();
    const auto other_geometry = MakeGeometry(3U);
    const WalGroupRef first{kGroup, 2U, 0U}, second{kGroup, 2U, 1U};
    const auto first_frame = Frame(3U, first);
    const auto second_frame = Frame(9U, second);
    // This WAL header predates the table claim, which admits the later GROUP frame.
    auto wal = BuildWalHeader(kCoord, kTable, kPlain);
    Append(wal, Frame(2U));
    const auto first_offset = wal.size();
    Append(wal, first_frame);
    Append(wal, Frame(4U));
    auto other_wal = BuildWalHeader(kOtherCoord, kOtherTable, kGrouped, 3U);
    const auto second_offset = other_wal.size();
    Append(other_wal, second_frame);
    const auto one = Scan(wal, geometry);
    const auto two = Scan(other_wal, other_geometry, kGrouped, kOtherCoord, kOtherTable);
    assert(one.scan.end == CommitGroupWalEnd::kComplete && one.scan.complete_bytes == wal.size());
    assert(two.scan.end == CommitGroupWalEnd::kComplete && two.scan.complete_bytes == other_wal.size());
    assert(one.frames.size() == 1U && two.frames.size() == 1U);
    assert(one.frames.front().group == first && two.frames.front().group == second);

    CommitGroupDecision decision;
    decision.directory_id = kDirectory;
    decision.id = kGroup;
    decision.txn = 1U;
    decision.created_ms = 90U;
    decision.members = {Member(kTable, kCoord, 2U, 3U, first_offset, first_frame),
        Member(kOtherTable, kOtherCoord, 3U, 9U, second_offset, second_frame)};
    decision.members.back().wal_before_bytes = 0U; // First frame of a new WAL.
    decision.versions = {{kTable, 3U, "first"}, {kOtherTable, 9U, "second"}};
    const auto checked = ParseCommitGroupDecision(SerializeCommitGroupDecision(decision), kDirectory);
    ValidateCommitGroupWalMember(checked, one.frames.front());
    ValidateCommitGroupWalMember(checked, two.frames.front());

    const auto rejects = [&](std::string_view reason, auto change) {
        auto facts = two.frames.front();
        change(facts);
        RejectWith(reason, [&] { ValidateCommitGroupWalMember(checked, facts); });
    };
    rejects("reference differs", [](auto& frame) { frame.group.id[0] ^= 1U; });
    rejects("reference differs", [](auto& frame) { ++frame.group.member_count; });
    rejects("reference differs", [](auto& frame) { ++frame.group.member_ordinal; });
    rejects("member context differs", [](auto& frame) { --frame.group.member_ordinal; });
    rejects("member context differs", [](auto& frame) { frame.table_epoch = kTable; });
    rejects("member context differs", [](auto& frame) { --frame.dims; });
    rejects("member context differs", [](auto& frame) { ++frame.coord.z; });
    rejects("identity or exact frame differs", [](auto& frame) { ++frame.revision; });
    rejects("identity or exact frame differs", [](auto& frame) { ++frame.commit_time_ms; });
    rejects("identity or exact frame differs", [](auto& frame) { ++frame.schema_version; });
    rejects("identity or exact frame differs", [](auto& frame) { ++frame.offset; });
    rejects("identity or exact frame differs", [](auto& frame) { ++frame.bytes; });

    CommitGroupMember observed;
    observed.table_epoch = kOtherTable;
    observed.coord = kOtherCoord;
    observed.dims = 3U;
    observed.kind = CommitGroupMemberKind::kObserved;
    decision.members.back() = observed;
    const auto with_observed = ParseCommitGroupDecision(SerializeCommitGroupDecision(decision), kDirectory);
    RejectWith("member context differs", [&] { ValidateCommitGroupWalMember(with_observed, two.frames.front()); });

    other_wal.resize(second_offset);
    Append(other_wal, Frame(9U, second, 8U));
    const auto substituted = Scan(other_wal, other_geometry, kGrouped, kOtherCoord, kOtherTable);
    assert(substituted.frames.size() == 1U && substituted.frames.front().bytes == second_frame.size());
    RejectWith("identity or exact frame differs", [&] { ValidateCommitGroupWalMember(checked, substituted.frames.front()); });
}

void CutsAndDamage() {
    const auto geometry = MakeGeometry();
    const auto header = BuildWalHeader(kCoord, kTable, kGrouped);
    auto prefix = header;
    // Member counts are claims, never scan allocation sizes.
    const WalGroupRef first{kGroup, std::numeric_limits<std::uint64_t>::max(), 0U};
    Append(prefix, Frame(2U, first));
    const auto second = Frame(3U, WalGroupRef{{5U}, 1U, 0U});
    const auto complete = Scan(prefix, geometry);
    assert(complete.frames.size() == 1U && complete.frames.front().group == first);
    for (std::size_t keep = 1U; keep < second.size(); ++keep) {
        auto torn = prefix;
        torn.insert(torn.end(), second.begin(), second.begin() + static_cast<std::ptrdiff_t>(keep));
        const auto result = Scan(torn, geometry);
        assert(result.scan.end == CommitGroupWalEnd::kCrashTail && result.scan.complete_bytes == prefix.size());
        assert(result.frames.size() == 1U && result.frames.front().group == first);
    }

    auto corrupt = second;
    corrupt.back() ^= 1U;
    auto wal = prefix;
    Append(wal, corrupt);
    const auto tail = Scan(wal, geometry);
    assert(tail.scan.end == CommitGroupWalEnd::kCrashTail && tail.scan.complete_bytes == prefix.size());
    Append(wal, Frame(4U));
    RejectWith("frame_crc_mismatch", [&] { (void)Scan(wal, geometry); });

    wal = prefix;
    Append(wal, Frame(2U));
    RejectWith("frame_revision_order", [&] { (void)Scan(wal, geometry); });
    wal = prefix;
    Append(wal, Frame(3U, WalGroupRef{{5U}, 1U, 0U}, 7U, 2U));
    RejectWith("frame_schema_version", [&] { (void)Scan(wal, geometry); });
    // The only TLV is GROUP. Zero its one-byte count and fix the header CRC.
    auto invalid_group = second;
    const auto group_at = kWalFrameFixedHeaderSize + kWalTlvHeaderSize;
    const auto crc_at = group_at + kWalGroupRefBytes;
    invalid_group[group_at + kGroup.size()] = 0U;
    const auto crc = Crc32(invalid_group.data() + kWalFrameMagicSize, crc_at - kWalFrameMagicSize);
    for (unsigned i = 0U; i < kWalFrameHeaderCrcSize; ++i)
        invalid_group[crc_at + i] = static_cast<std::uint8_t>(crc >> (i * 8U));
    wal = prefix;
    Append(wal, invalid_group);
    RejectWith("tlv_group_invalid", [&] { (void)Scan(wal, geometry); });

    const auto interrupted = Scan(Bytes(header.begin(), header.begin() + 20), geometry);
    assert(interrupted.scan.end == CommitGroupWalEnd::kInterruptedCreation && interrupted.scan.complete_bytes == 0U);
    assert(interrupted.frames.empty());
    const auto empty = Scan(header, geometry);
    assert(empty.scan.end == CommitGroupWalEnd::kComplete && empty.scan.complete_bytes == header.size());
    assert(empty.frames.empty());

    // A checksum-valid header with an unclaimed feature refuses even at EOF.
    RejectWith("feature", [&] { (void)Scan(header, geometry, kPlain); });
    RejectWith("epoch", [&] { (void)Scan(header, geometry, kGrouped, kCoord, kOtherTable); });
    RejectWith("another chunk", [&] { (void)Scan(header, geometry, kGrouped, {1, 0}); });
    wal = BuildWalHeader(kCoord, kTable, kPlain);
    Append(wal, second);
    RejectWith("tlv_group_without_feature", [&] { (void)Scan(wal, geometry, kPlain); });

    std::istringstream short_input(std::string(prefix.begin(), prefix.end()), std::ios::binary);
    RejectWith("failed to read measured WAL extent", [&] {
        (void)ScanCommitGroupWal(short_input, prefix.size() + 1U, geometry, kCoord, kTable, kGrouped, [](const auto&) {});
    });
}

void ReplayStillRefusesGroupFrames() {
    const auto geometry = MakeGeometry();
    auto wal = BuildWalHeader(kCoord, kTable, kGrouped);
    const auto group_offset = wal.size();
    Append(wal, Frame(2U, WalGroupRef{kGroup, 1U, 0U}));
    std::istringstream input(std::string(wal.begin(), wal.end()), std::ios::binary);
    ChunkState state;
    state.presence_bitmap.assign(ChunkPresenceBitmapBytes(geometry), 0U);
    const auto replay = ReplayWalStream(input, wal.size(), geometry, kCoord, kTable, kGrouped,
        0U, 0U, &state.payload, &state.presence_bitmap, &state.vars);
    assert(replay.replayable && replay.valid_end == group_offset && replay.applied_frames == 0U);
    assert(replay.tail_truncated_or_corrupt && !replay.stopped_at_crash_tail && replay.stop_reason == "frame_group_unresolved");
    assert(state.presence_bitmap.front() == 0U);
}
}  // namespace

int main() {
    ExactMemberBinding();
    CutsAndDamage();
    ReplayStillRefusesGroupFrames();
}
