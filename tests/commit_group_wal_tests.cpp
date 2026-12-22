#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/crc32.hpp"
#include "commit_group_wal.hpp"
#include "feature_flags.hpp"
#include "owner_artifact_allocation_guard.hpp"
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

std::size_t FrameBodyOffset(const Bytes& frame) {
    return kWalFrameFixedHeaderSize + ReadLe16(frame, 22U) + kWalFrameHeaderCrcSize;
}

void RefreshFrameBodyCrc(Bytes& frame) {
    const auto at = FrameBodyOffset(frame);
    frame.resize(frame.size() - kWalFrameTrailerSize);
    WriteLe32(frame, Crc32(frame.data() + at, frame.size() - at));
}

void PutFrameU32(Bytes& frame, std::size_t at, std::uint32_t value) {
    for (unsigned i = 0U; i < 4U; ++i) frame[at + i] = static_cast<std::uint8_t>(value >> (i * 8U));
}

void SetFrameBodyBytes(Bytes& frame, std::uint32_t size) {
    PutFrameU32(frame, 28U, size);
    const auto crc_at = FrameBodyOffset(frame) - kWalFrameHeaderCrcSize;
    PutFrameU32(frame, crc_at, Crc32(frame.data() + kWalFrameMagicSize, crc_at - kWalFrameMagicSize));
}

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

    // An unchecked TLV length cannot hide a later checksum-valid member.
    auto oversized_tlv = Frame(3U);
    oversized_tlv[22U] = 0xffU;
    oversized_tlv[23U] = 0xffU;
    wal = prefix;
    Append(wal, oversized_tlv);
    const auto unverified_tail = Scan(wal, geometry);
    assert(unverified_tail.scan.end == CommitGroupWalEnd::kCrashTail &&
        unverified_tail.scan.complete_bytes == prefix.size());
    const auto following_group = Frame(4U, WalGroupRef{{5U}, 1U, 0U});
    Append(wal, following_group);
    RejectWith("partial_frame_header", [&] { (void)Scan(wal, geometry); });
    wal[prefix.size() + oversized_tlv.size() - 1U] ^= 1U;
    RejectWith("partial_frame_header", [&] { (void)Scan(wal, geometry); });

    // The checked body length points into the following GROUP header or past
    // EOF. Neither declaration can hide the complete following frame.
    const auto reject_overlap = [&](std::uint32_t extension, std::string_view reason) {
        auto overlap = Frame(3U);
        SetFrameBodyBytes(overlap, ReadLe32(overlap, 28U) + extension);
        wal = prefix;
        Append(wal, overlap);
        Append(wal, following_group);
        RejectWith(reason, [&] { (void)Scan(wal, geometry); });
        wal[prefix.size() + overlap.size() - 1U] ^= 1U;
        RejectWith(reason, [&] { (void)Scan(wal, geometry); });
    };
    reject_overlap(12U, "frame_crc_mismatch");
    reject_overlap(static_cast<std::uint32_t>(following_group.size()) + 1U, "partial_frame_body");

    auto swallowed = Frame(3U);
    const auto body = FrameBodyOffset(swallowed);
    const auto available = static_cast<std::uint32_t>(swallowed.size() + following_group.size() - body);
    SetFrameBodyBytes(swallowed, available + 1U);
    PutFrameU32(swallowed, body + 1U, available - static_cast<std::uint32_t>(kWalRecordHeaderSize));
    wal = prefix;
    Append(wal, swallowed);
    Append(wal, following_group);
    RejectWith("partial_frame_body", [&] { (void)Scan(wal, geometry); });

    // Neither length can establish the earlier extent. The complete later
    // GROUP frame still makes the suffix ambiguous and prevents a crash cut.
    wal = prefix;
    for (std::size_t i = 28U; i < 32U; ++i) oversized_tlv[i] = 0xffU;
    Append(wal, oversized_tlv);
    Append(wal, following_group);
    RejectWith("partial_frame_header", [&] { (void)Scan(wal, geometry); });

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

void DamagedBodyContainingFrame() {
    const auto base = MakeGeometry();
    const auto blocks = AddColumn(base.layout().schema(), {.id = 0U, .name = "data",
        .type = {ColumnKind::kBytes, 1024U}, .nullable = true, .default_value = {}});
    auto config = base.config();
    config.block_bits = FixedBitsPerBlock(blocks);
    const Geometry geometry(config, blocks);
    const auto following = Frame(3U, WalGroupRef{kGroup, 1U, 0U}, 7U, 2U);

    const auto var_frame = [](const Bytes& value) {
        Bytes frame;
        WalFrameBuilder writer(&frame, 2U);
        writer.AppendVarPut({2U, 0U}, value);
        (void)writer.Finish(2U, 20U);
        return frame;
    };
    auto value = following;
    value.push_back(0xA5U);
    const auto outer = var_frame(value);
    const auto header = BuildWalHeader(kCoord, kTable, kGrouped);
    const auto cut = header.size();
    auto wal = header;
    Append(wal, outer);
    const auto next = wal.size();
    assert(Scan(wal, geometry).scan.complete_bytes == next);
    wal.pop_back();
    const auto checked = Scan(wal, geometry);
    assert(checked.frames.empty() && checked.scan.end == CommitGroupWalEnd::kCrashTail && checked.scan.complete_bytes == cut);
    wal = header;
    Append(wal, outer);
    wal.back() ^= 1U;
    RejectWith("frame_crc_mismatch", [&] { (void)Scan(wal, geometry); });
    wal.resize(next - kWalFrameTrailerSize - 1U);  // Cut inside VAR_PUT after the embedded frame.
    RejectWith("partial_frame_body", [&] { (void)Scan(wal, geometry); });

    // A separate append can be swallowed by two agreeing, unchecked value
    // lengths. The checked frame header ends the header, not the VAR_PUT.
    auto swallowed = var_frame({0xA5U});
    const auto body = FrameBodyOffset(swallowed);
    const auto body_bytes = static_cast<std::uint32_t>(swallowed.size() - body + following.size());
    const auto record_bytes = body_bytes - static_cast<std::uint32_t>(kWalRecordHeaderSize);
    PutFrameU32(swallowed, body + 1U, record_bytes);
    PutFrameU32(swallowed, body + kWalRecordHeaderSize + 8U,
        record_bytes - static_cast<std::uint32_t>(kVarEntryHeaderBytes));
    SetFrameBodyBytes(swallowed, body_bytes);
    wal = header;
    Append(wal, swallowed);
    Append(wal, following);
    WriteLe32(wal, Crc32(wal.data() + cut + body, body_bytes) ^ 1U);
    RejectWith("frame_crc_mismatch", [&] { (void)Scan(wal, geometry); });
}

void TornSpanTrailer() {
    auto config = MakeGeometry().config();
    config.chunk_width_blocks = 256U;
    const Geometry geometry(config);
    const auto later = Frame(3U, WalGroupRef{kGroup, 1U, 0U});
    Bytes payload(geometry.ChunkPayloadBytes());
    assert(later.size() <= payload.size());
    std::copy(later.begin(), later.end(), payload.begin());
    Bytes outer;
    WalFrameBuilder frame(&outer, 1U);
    frame.AppendSpan(0U, payload.data(), payload.size());
    (void)frame.Finish(2U, 20U);
    auto prefix = BuildWalHeader(kCoord, kTable, kGrouped);
    Append(prefix, Frame(1U));
    const auto with_frame = [&](const Bytes& bytes) {
        auto wal = prefix;
        Append(wal, bytes);
        return wal;
    };
    for (const auto missing : {1U, 2U, 3U}) {
        auto wal = with_frame(outer);
        wal.resize(wal.size() - missing);
        const auto found = Scan(wal, geometry);
        assert(found.frames.empty() && found.scan.end == CommitGroupWalEnd::kCrashTail);
        assert(found.scan.complete_bytes == prefix.size());
        wal.back() ^= 1U;
        RejectWith("partial_frame_body", [&] { (void)Scan(wal, geometry); });
    }

    auto invalid_span = outer;
    PutFrameU32(invalid_span, FrameBodyOffset(invalid_span) + kWalRecordHeaderSize,
        static_cast<std::uint32_t>(geometry.ChunkPayloadBytes()));
    RefreshFrameBodyCrc(invalid_span);
    invalid_span.pop_back();
    RejectWith("record_out_of_range", [&] { (void)Scan(with_frame(invalid_span), geometry); });

    auto damaged = outer;
    const auto span_data = FrameBodyOffset(damaged) + kWalRecordHeaderSize + kWalSpanOffsetSize;
    std::fill_n(damaged.data() + span_data, later.size(), 0U);
    RefreshFrameBodyCrc(damaged);
    damaged.back() ^= 1U;
    auto separate = with_frame(damaged);
    assert(Scan(separate, geometry).scan.end == CommitGroupWalEnd::kCrashTail);
    Append(separate, later);
    RejectWith("frame_crc_mismatch", [&] { (void)Scan(separate, geometry); });
}

class CountingWalBuffer final : public std::stringbuf {
  public:
    explicit CountingWalBuffer(const Bytes& bytes) : std::stringbuf(std::string(bytes.begin(), bytes.end()), std::ios::in) {}

    std::size_t bytes_read = 0U;

  protected:
    std::streamsize xsgetn(char* target, std::streamsize count) override {
        const auto read = std::stringbuf::xsgetn(target, count);
        bytes_read += static_cast<std::size_t>(read);
        return read;
    }
};

void DamagedTailReadBudget() {
    constexpr std::size_t candidate_count = 8U;
    constexpr std::uint32_t body_bytes = 16U * 1024U;
    auto damaged = Frame(1U);
    damaged.back() ^= 1U;
    auto wal = BuildWalHeader(kCoord, kTable, kGrouped);
    const auto cut = wal.size();
    Append(wal, damaged);

    const auto first = wal.size();
    auto header = Frame(2U);
    header.resize(FrameBodyOffset(header));
    SetFrameBodyBytes(header, body_bytes);
    for (std::size_t i = 0U; i < candidate_count; ++i) Append(wal, header);
    wal.resize(first + candidate_count * header.size() + body_bytes + kWalFrameTrailerSize);
    for (std::size_t i = 0U; i < candidate_count; ++i) {
        const auto body = first + (i + 1U) * header.size();
        const auto checksum = Crc32(wal.data() + body, body_bytes);
        PutFrameU32(wal, body + body_bytes, checksum ^ 1U);
    }
    SetFrameBodyBytes(damaged, static_cast<std::uint32_t>(wal.size() - cut - FrameBodyOffset(damaged) + 1U));
    std::copy(damaged.begin(), damaged.end(), wal.begin() + static_cast<std::ptrdiff_t>(cut));

    CountingWalBuffer buffer(wal);
    std::istream input(&buffer);
    RejectWith("candidate checks exceed byte budget", [&] {
        (void)ScanCommitGroupWal(input, wal.size(), MakeGeometry(), kCoord, kTable, kGrouped, [](const auto&) {});
    });
    assert(buffer.bytes_read >= 2U * body_bytes && buffer.bytes_read <= 3U * wal.size());
}

void SchemaOrder() {
    const auto base = MakeGeometry();
    const auto blocks = AddColumn(base.layout().schema(), {.id = 0U, .name = "extra",
        .type = {ColumnKind::kUnsigned, 8U}, .has_default = true, .default_value = {9U}});
    auto config = base.config();
    config.block_bits = FixedBitsPerBlock(blocks);
    const Geometry geometry(config, blocks);
    assert(geometry.LayoutAt(1U).schema().version == 1U && geometry.LayoutAt(2U).schema().version == 2U);
    const WalGroupRef group{kGroup, 1U, 0U};
    auto forward = BuildWalHeader(kCoord, kTable, kGrouped);
    Append(forward, Frame(2U));
    Append(forward, Frame(3U, group, 7U, 2U));
    const auto admitted = Scan(forward, geometry);
    assert(admitted.frames.size() == 1U && admitted.frames.front().schema_version == 2U);

    auto backward = BuildWalHeader(kCoord, kTable, kGrouped);
    Append(backward, Frame(2U, {}, 7U, 2U));
    Append(backward, Frame(3U, group));
    std::istringstream input(std::string(backward.begin(), backward.end()), std::ios::binary);
    bool visited = false;
    RejectWith("frame_schema_version_order", [&] {
        (void)ScanCommitGroupWal(input, backward.size(), geometry, kCoord, kTable, kGrouped,
            [&](const auto&) { visited = true; });
    });
    assert(!visited);
}

void TornPublishContainingFrame() {
    const auto geometry = MakeGeometry();
    constexpr FeatureFlags features{.incompat = kGrouped.incompat | kFeatureMessages};
    const auto embedded = Frame(3U, WalGroupRef{kGroup, 1U, 0U});
    auto prefix = BuildWalHeader(kCoord, kTable, features);
    Append(prefix, Frame(1U));
    const auto cut = prefix.size();
    const auto message_frame = [&](std::span<const std::uint8_t> payload) {
        const FeedMessage message{.channel = "updates", .payload = std::string(payload.begin(), payload.end())};
        Bytes outer;
        WalFrameBuilder writer(&outer, 1U, {}, {}, false, &message);
        const std::uint8_t value = 8U;
        writer.AppendSpan(0U, &value, 1U);
        (void)writer.Finish(2U, 20U);
        return outer;
    };
    const auto interrupted = [&](std::span<const std::uint8_t> payload, std::size_t crc_bytes = 0U) {
        auto outer = message_frame(payload);
        outer.resize(FrameBodyOffset(outer) - kWalFrameHeaderCrcSize + crc_bytes);
        auto wal = prefix;
        Append(wal, outer);
        return wal;
    };

    const auto replay = [&](const Bytes& bytes, bool crash_tail) {
        for (const bool stream : {false, true}) {
            ChunkState state;
            state.presence_bitmap.assign(ChunkPresenceBitmapBytes(geometry), 0U);
            std::istringstream input(std::string(bytes.begin(), bytes.end()), std::ios::binary);
            const auto result = stream
                ? ReplayWalStream(input, bytes.size(), geometry, kCoord, kTable, features, 0U, 0U,
                    &state.payload, &state.presence_bitmap, &state.vars)
                : ReplayWal(bytes, geometry, kCoord, kTable, features, 0U, 0U,
                    &state.payload, &state.presence_bitmap, &state.vars);
            assert(result.stopped_at_crash_tail == crash_tail && result.valid_end == cut && result.revision == 1U);
            assert(result.applied_frames == 1U && state.payload.front() == 7U);
        }
    };
    const auto accepts_tail = [&](const Bytes& bytes) {
        replay(bytes, true);
        const auto found = Scan(bytes, geometry, features);
        assert(found.frames.empty() && found.scan.end == CommitGroupWalEnd::kCrashTail && found.scan.complete_bytes == cut);
    };
    accepts_tail(interrupted(std::span(embedded).first(FrameBodyOffset(embedded))));
    auto damaged = embedded;
    damaged.back() ^= 1U;
    accepts_tail(interrupted(damaged));
    const auto wal = interrupted(embedded);
    // Both halves of the revision can spell FRM2. This short cut cannot
    // contain another complete frame, even with an empty body.
    auto short_cut = wal;
    short_cut.resize(cut + kWalFrameFixedHeaderSize + kWalFrameHeaderCrcSize + kWalFrameTrailerSize);
    for (const auto at : {4U, 8U}) std::copy_n(kWalFrameMagic, kWalFrameMagicSize, short_cut.data() + cut + at);
    accepts_tail(short_cut);
    // A real cut inside the message leaves the embedded frame incomplete.
    accepts_tail(Bytes(wal.begin(), wal.end() - 1));
    RejectWith("partial_frame_header", [&] { (void)Scan(wal, geometry, features); });
    replay(wal, false);
    for (const auto surviving : {1U, 2U, 3U}) {
        auto tail = interrupted(embedded, surviving);
        accepts_tail(tail);
        tail.back() ^= 1U;
        replay(tail, false);
    }
    auto separate = wal;
    Append(separate, embedded);
    RejectWith("frame_header_crc_mismatch", [&] { (void)Scan(separate, geometry, features); });

    // The two lengths claim an adjacent intact GROUP as part of MESSAGE.
    auto swallowed = message_frame(std::array<std::uint8_t, 1U>{0xA5U});
    Append(swallowed, embedded);
    const auto tlv_size = static_cast<std::uint16_t>(swallowed.size() - kWalFrameFixedHeaderSize);
    const auto value_size = static_cast<std::uint16_t>(tlv_size - kWalTlvHeaderSize);
    swallowed[22U] = static_cast<std::uint8_t>(tlv_size);
    swallowed[23U] = static_cast<std::uint8_t>(tlv_size >> 8U);
    swallowed[kWalFrameFixedHeaderSize + 2U] = static_cast<std::uint8_t>(value_size);
    swallowed[kWalFrameFixedHeaderSize + 3U] = static_cast<std::uint8_t>(value_size >> 8U);
    WriteLe32(swallowed, Crc32(swallowed.data() + kWalFrameMagicSize, swallowed.size() - kWalFrameMagicSize) ^ 1U);
    auto claimed = prefix;
    Append(claimed, swallowed);
    RejectWith("frame_header_crc_mismatch", [&] { (void)Scan(claimed, geometry, features); });
}

void LongSchemaHistoryUsesCompactShapes() {
    const auto base = MakeGeometry();
    auto blocks = base.layout().schema();
    constexpr std::uint64_t versions = 65U;
    for (std::uint64_t version = 2U; version <= versions; ++version)
        blocks = RenameColumn(blocks, blocks.columns.front().name, version % 2U == 0U ? "renamed" : "bits");
    const Geometry geometry(base.config(), blocks);
    const WalGroupRef group{kGroup, 1U, 0U};
    auto wal = BuildWalHeader(kCoord, kTable, kGrouped);
    for (std::uint64_t version = 1U; version < versions; ++version)
        Append(wal, Frame(version, {}, 7U, version));
    Append(wal, Frame(versions, group, 7U, versions));
    const auto before = owner_artifact_allocation::calls.load();
    const auto found = Scan(wal, geometry);
    const auto allocations = owner_artifact_allocation::calls.load() - before;
    assert(found.scan.end == CommitGroupWalEnd::kComplete && found.frames.size() == 1U);
    // Caching a replay layout for every old version copies many more than
    // this many history steps, each with its own allocated change list.
    assert(allocations < versions);
}

void HistoricalChunkColumnRecords() {
    const auto base = MakeGeometry();
    auto blocks = AdvanceOtherDomain(base.layout().schema(), ColumnDomain::kBlock);
    const auto old_chunks = AddChunkColumn(TableSchema{}, {.id = 0U, .name = "owner",
        .type = {ColumnKind::kUnsigned, 8U}, .has_default = true, .default_value = {1U}});
    blocks = AdvanceOtherDomain(blocks, ColumnDomain::kBlock);
    const auto chunks = DropChunkColumn(old_chunks, "owner");
    const Geometry geometry(base.config(), blocks, chunks);
    const auto metadata = EncodeChunkColumns(old_chunks, {std::uint64_t{11U}});
    const auto member = [&](std::uint64_t version) {
        Bytes bytes;
        WalFrameBuilder frame(&bytes, version, {}, {}, false, WalGroupRef{kGroup, 1U, 0U});
        frame.AppendChunkColumns(metadata);
        (void)frame.Finish(2U, 20U);
        return bytes;
    };
    auto wal = BuildWalHeader(kCoord, kTable, kGrouped);
    Append(wal, member(2U));
    const auto found = Scan(wal, geometry);
    assert(found.frames.size() == 1U && found.frames.front().schema_version == 2U);
    wal = BuildWalHeader(kCoord, kTable, kGrouped);
    Append(wal, member(3U));
    RejectWith("record_chunk_columns_invalid", [&] { (void)Scan(wal, geometry); });
}

void DiscoveryDoesNotMaterializeSpans() {
    const auto geometry = MakeGeometry();
    const WalGroupRef group{kGroup, 1U, 0U};
    auto wal = BuildWalHeader(kCoord, kTable, kGrouped);
    WalFrameBuilder frame(&wal, 1U, {}, {}, false, group);
    constexpr std::size_t spans = 8192U;
    frame.Reserve(spans * WalFrameBuilder::SpanRecordBytes(1U));
    const std::uint8_t value = 7U;
    for (std::size_t i = 0U; i < spans; ++i) frame.AppendSpan(0U, &value, 1U);
    (void)frame.Finish(2U, 20U);
    std::istringstream input(std::string(wal.begin(), wal.end()), std::ios::binary);
    // One raw frame fits. The former vector of three size_t fields per span does not.
    const owner_artifact_allocation::Guard bounded(wal.size() + 1024U);
    std::size_t visited = 0U;
    const auto result = ScanCommitGroupWal(input, wal.size(), geometry, kCoord, kTable, kGrouped,
        [&](const auto& discovered) { assert(discovered.group == group); ++visited; });
    assert(result.end == CommitGroupWalEnd::kComplete && result.complete_bytes == wal.size() && visited == 1U);
}

void ValidationOnlyRecordChecks() {
    const auto base = MakeGeometry();
    const auto blocks = AddColumn(base.layout().schema(), {.id = 0U, .name = "data",
        .type = {ColumnKind::kBytes, 8U}, .nullable = true, .default_value = {}});
    auto config = base.config();
    config.block_bits = FixedBitsPerBlock(blocks);
    const Geometry geometry(config, blocks);
    constexpr FeatureFlags features{.incompat = kGrouped.incompat | kFeatureFeedSlots};
    const auto header = BuildWalHeader(kCoord, kTable, features);
    const WalGroupRef group{kGroup, 1U, 0U};
    const auto check = [&](const Bytes& records) {
        auto wal = header;
        Append(wal, records);
        return Scan(wal, geometry, features);
    };
    const Bytes value{7U};
    Bytes updates;
    WalFrameBuilder update(&updates, 2U, {}, {}, false, group);
    update.AppendVarPut({2U, 0U}, value);
    update.AppendVarDel({2U, 1U});
    (void)update.Finish(2U, 20U);
    assert(check(updates).frames.size() == 1U);
    const auto deletion = FrameBodyOffset(updates) + kWalRecordHeaderSize + kVarEntryHeaderBytes + value.size();
    updates[deletion + kWalRecordHeaderSize + 4U] = 0U;
    RefreshFrameBodyCrc(updates);
    RejectWith("record_vars_order", [&] { (void)check(updates); });

    Bytes encoded;
    ChunkVars replacement;
    replacement.Assign({2U, 0U}, value);
    WalFrameBuilder replace(&encoded, 2U, {}, {}, false, group);
    replace.AppendVarReplace(replacement);
    (void)replace.Finish(2U, 20U);
    assert(check(encoded).frames.size() == 1U);
    encoded[FrameBodyOffset(encoded) + kWalRecordHeaderSize + 8U] = 2U;
    RefreshFrameBodyCrc(encoded);
    RejectWith("record_vars_invalid", [&] { (void)check(encoded); });

    const auto gc = [&](std::uint8_t payload_byte) {
        Bytes records;
        WalFrameBuilder collect(&records, 2U, {}, {}, true);
        const Bytes payload(geometry.ChunkPayloadBytes(), payload_byte);
        const Bytes presence(ChunkPresenceBitmapBytes(geometry), 0U);
        collect.AppendSpan(0U, payload.data(), payload.size());
        collect.AppendSpan(static_cast<std::uint32_t>(payload.size()), presence.data(), presence.size());
        collect.AppendVarReplace(ChunkVars{});
        (void)collect.Finish(2U, 20U);
        return records;
    };
    assert(check(gc(0U)).scan.end == CommitGroupWalEnd::kComplete);
    RejectWith("frame_gc_invalid", [&] { (void)check(gc(1U)); });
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

void DiscoveryAcceptsTaggedUngroupedFrames() {
    const auto geometry = MakeGeometry();
    const std::string tag("a\0b", 3U);
    Bytes tagged;
    WalFrameBuilder writer(&tagged, 1U, {}, {}, false, nullptr, &tag);
    const std::uint8_t value = 8U;
    writer.AppendSpan(0U, &value, 1U);
    (void)writer.Finish(1U, 10U);
    auto wal = BuildWalHeader(kCoord, kTable, kGrouped);
    Append(wal, tagged);
    const auto group_offset = wal.size();
    Append(wal, Frame(2U, WalGroupRef{kGroup, 1U, 0U}));
    constexpr FeatureFlags features{.incompat = kGrouped.incompat | kFeatureWriteTags};
    const auto found = Scan(wal, geometry, features);
    assert(found.scan.end == CommitGroupWalEnd::kComplete && found.scan.complete_bytes == wal.size());
    assert(found.frames.size() == 1U && found.frames.front().offset == group_offset);
    RejectWith("tlv_write_tag_without_feature", [&] { (void)Scan(wal, geometry); });

    const auto embedded = Frame(2U, WalGroupRef{kGroup, 1U, 0U});
    const std::string binary_tag(embedded.begin(), embedded.end());
    Bytes outer;
    WalFrameBuilder tagged_writer(&outer, 1U, {}, {}, false, nullptr, &binary_tag);
    tagged_writer.AppendSpan(0U, &value, 1U);
    (void)tagged_writer.Finish(1U, 10U);
    const auto header = BuildWalHeader(kCoord, kTable, kGrouped);
    const auto crc_at = FrameBodyOffset(outer) - kWalFrameHeaderCrcSize;
    for (const auto surviving : {1U, 2U, 3U}) {
        auto torn = header;
        torn.insert(torn.end(), outer.begin(), outer.begin() + static_cast<std::ptrdiff_t>(crc_at + surviving));
        const auto tail = Scan(torn, geometry, features);
        assert(tail.frames.empty() && tail.scan.end == CommitGroupWalEnd::kCrashTail && tail.scan.complete_bytes == header.size());
        torn.back() ^= 1U;
        RejectWith("partial_frame_header", [&] { (void)Scan(torn, geometry, features); });
    }
    auto unchecked = header;
    unchecked.insert(unchecked.end(), outer.begin(), outer.begin() + static_cast<std::ptrdiff_t>(crc_at));
    RejectWith("partial_frame_header", [&] { (void)Scan(unchecked, geometry, features); });
}
}  // namespace

int main() {
    owner_artifact_allocation::CalibrateAligned();
    ExactMemberBinding();
    CutsAndDamage();
    DamagedBodyContainingFrame();
    TornSpanTrailer();
    DamagedTailReadBudget();
    SchemaOrder();
    TornPublishContainingFrame();
    LongSchemaHistoryUsesCompactShapes();
    HistoricalChunkColumnRecords();
    DiscoveryDoesNotMaterializeSpans();
    ValidationOnlyRecordChecks();
    ReplayStillRefusesGroupFrames();
    DiscoveryAcceptsTaggedUngroupedFrames();
}
