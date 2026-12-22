// The 2.0 WAL (docs/storage-format/delta-logs.md): a checksummed file header
// and frames with a commit time, optional TLV fields (TAG) and typed records.
// Covers the frame guards byte by byte, and the loader rules that keep a
// writer from appending where replay never reaches.

#include <cassert>
#include <cerrno>
#include <system_error>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunk_store_internal.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "commit_txn.hpp"
#include "feature_flags.hpp"
#include "test_utils.hpp"
#include "catalog_test_utils.hpp"
#include "wal_replay.hpp"
#include "wal_writer.hpp"

namespace {

using Bytes = std::vector<std::uint8_t>;
using chunkdb::test::ScopedTempDir;

// 4x4 blocks of 8 bits: 16 payload bytes, 2 presence bytes.
const chunkdb::GeometryConfig kGeometryConfig{
    .large_chunk_width_chunks = 2,
    .large_chunk_height_chunks = 2,
    .chunk_width_blocks = 4,
    .chunk_height_blocks = 4,
    .block_bits = 8,
};
const chunkdb::Geometry kGeometry(kGeometryConfig);
constexpr std::size_t kPayloadBytes = 16;
constexpr std::size_t kPresenceBytes = 2;
const chunkdb::StoreId kStoreId = {9, 8, 7, 6, 5, 4, 3, 2, 1, 1, 2, 3, 4, 5, 6, 7};
const chunkdb::FeatureFlags kBaseFeatures{.incompat = chunkdb::kFeatureChunkModel, .ro_compat = 0, .compat = 0};
const chunkdb::ChunkCoord kCoord{0, 0};
constexpr std::size_t kFrameHeader = chunkdb::kWalFrameFixedHeaderSize + chunkdb::kWalFrameHeaderCrcSize;

void Le16(Bytes* out, std::uint16_t v) {
    for (int i = 0; i < 2; ++i) out->push_back(static_cast<std::uint8_t>(v >> (8 * i)));
}
void Le32(Bytes* out, std::uint32_t v) {
    for (int i = 0; i < 4; ++i) out->push_back(static_cast<std::uint8_t>(v >> (8 * i)));
}
void Le64(Bytes* out, std::uint64_t v) {
    for (int i = 0; i < 8; ++i) out->push_back(static_cast<std::uint8_t>(v >> (8 * i)));
}
void Append(Bytes* out, const Bytes& more) { out->insert(out->end(), more.begin(), more.end()); }
void PutLe32(Bytes* bytes, std::size_t at, std::uint32_t v) {
    for (std::size_t i = 0; i < 4; ++i) (*bytes)[at + i] = static_cast<std::uint8_t>(v >> (8 * i));
}

struct Record {
    std::uint8_t type;
    Bytes body;
};

Record Span(std::uint32_t offset, const Bytes& data) {
    Bytes body;
    Le32(&body, offset);
    Append(&body, data);
    return {chunkdb::kWalRecordSpan, body};
}

// A frame built by hand, so every field can be set to anything.
Bytes BuildFrame(
    std::uint64_t revision,
    std::uint64_t commit_time_ms,
    const Bytes& tlv,
    const std::vector<Record>& records,
    std::uint16_t frame_flags = 0) {
    Bytes body;
    for (const auto& record : records) {
        body.push_back(record.type);
        Le32(&body, static_cast<std::uint32_t>(record.body.size()));
        Append(&body, record.body);
    }
    Bytes frame = {'F', 'R', 'M', '2'};
    Le64(&frame, revision);
    Le64(&frame, commit_time_ms);
    Le16(&frame, frame_flags);
    Le16(&frame, static_cast<std::uint16_t>(tlv.size()));
    Le32(&frame, static_cast<std::uint32_t>(records.size()));
    Le32(&frame, static_cast<std::uint32_t>(body.size()));
    Append(&frame, tlv);
    Le32(&frame, chunkdb::Crc32(frame.data() + 4, frame.size() - 4));
    Append(&frame, body);
    Le32(&frame, chunkdb::Crc32(body));
    return frame;
}

Bytes Tlv(std::uint16_t type, const Bytes& value) {
    Bytes tlv;
    Le16(&tlv, type);
    Le16(&tlv, static_cast<std::uint16_t>(value.size()));
    Append(&tlv, value);
    return tlv;
}

Bytes Header(const chunkdb::FeatureFlags& features = kBaseFeatures) {
    return chunkdb::BuildWalHeader(kCoord, kStoreId, features);
}

chunkdb::WalReplayResult Replay(
    const Bytes& wal,
    Bytes* payload,
    Bytes* presence,
    const chunkdb::FeatureFlags& store_features = kBaseFeatures) {
    payload->assign(kPayloadBytes, 0U);
    presence->assign(kPresenceBytes, 0U);
    return chunkdb::ReplayWal(
        wal, kGeometry, kCoord, kStoreId, store_features, 0, 1, payload, presence, nullptr);
}

// Re-signs the header CRC of the frame at `at` (with `tlv_size` TLV bytes) so
// a header-field corruption reaches the field check instead.
void ResignHeader(Bytes* wal, std::size_t at, std::size_t tlv_size) {
    const std::size_t crc_at = at + chunkdb::kWalFrameFixedHeaderSize + tlv_size;
    PutLe32(wal, crc_at, chunkdb::Crc32(wal->data() + at + 4, crc_at - at - 4));
}

// Re-signs the frame CRC of the frame at `at` over its records.
void ResignBody(Bytes* wal, std::size_t at, std::size_t frame_size, std::size_t tlv_size) {
    const std::size_t begin = at + kFrameHeader + tlv_size;
    const std::size_t end = at + frame_size - 4;
    PutLe32(wal, end, chunkdb::Crc32(wal->data() + begin, end - begin));
}

// Frame revisions only grow, and frames at or below the image's revision are
// already in the image: replay checks the first and skips the second.
void TestRevisionOrderAndBaseSkip() {
    const auto span = [](std::uint8_t value) { return std::vector<Record>{Span(0, Bytes{value})}; };
    Bytes payload;
    Bytes presence;
    for (const auto& [first, second] : {std::pair<std::uint64_t, std::uint64_t>{5, 5}, {5, 3}}) {
        auto wal = Header();
        Append(&wal, BuildFrame(first, 1, {}, span(0x11)));
        Append(&wal, BuildFrame(second, 2, {}, span(0x22)));
        const auto r = Replay(wal, &payload, &presence);
        assert(r.tail_truncated_or_corrupt && r.stop_reason == "frame_revision_order");
        assert(r.applied_frames == 1U && payload[0] == 0x11U && r.revision == first);
    }
    {
        auto wal = Header();
        Append(&wal, BuildFrame(0, 1, {}, span(0x11)));
        const auto r = Replay(wal, &payload, &presence);
        assert(r.stop_reason == "frame_revision_order" && r.applied_frames == 0U);
    }
    auto wal = Header();
    Append(&wal, BuildFrame(2, 1, {}, span(0x11)));
    Append(&wal, BuildFrame(4, 2, {}, span(0x22)));
    Append(&wal, BuildFrame(6, 3, {}, {Span(1, Bytes{0x33})}));
    payload.assign(kPayloadBytes, 0x99U);
    presence.assign(kPresenceBytes, 0U);
    auto r = chunkdb::ReplayWal(wal, kGeometry, kCoord, kStoreId, kBaseFeatures, 4, 1, &payload, &presence, nullptr);
    assert(!r.tail_truncated_or_corrupt && r.skipped_frames == 2U && r.applied_frames == 1U);
    assert(r.revision == 6U && payload[0] == 0x99U && payload[1] == 0x33U);
    payload.assign(kPayloadBytes, 0x99U);
    r = chunkdb::ReplayWal(wal, kGeometry, kCoord, kStoreId, kBaseFeatures, 6, 1, &payload, &presence, nullptr);
    assert(r.skipped_frames == 3U && r.applied_frames == 0U && r.revision == 0U && r.valid_end == wal.size());
    assert(payload == Bytes(kPayloadBytes, 0x99U));
}

void TestFrameRoundTripAndTornCuts() {
    const Bytes tag = {'j', 'o', 'b', '-', '7'};
    // Frame A: one record. Frame B: a tag and three records, one of them in
    // the presence region.
    const auto frame_a = BuildFrame(7, 1727786400000ULL, {}, {Span(0, {0xAA})});
    const auto frame_b = BuildFrame(
        9, 1727786400500ULL, Tlv(chunkdb::kWalTlvTag, tag),
        {Span(1, {0xBB, 0xBB}), Span(3, {0xCC}), Span(kPayloadBytes, {0x0F})});

    // The writer produces exactly this layout.
    {
        Bytes batch;
        chunkdb::WalFrameBuilder builder(&batch, 1, tag);
        const Bytes b1 = {0xBB, 0xBB};
        const Bytes b2 = {0xCC};
        const Bytes b3 = {0x0F};
        builder.AppendSpan(1, b1.data(), b1.size());
        builder.AppendSpan(3, b2.data(), b2.size());
        builder.AppendSpan(kPayloadBytes, b3.data(), b3.size());
        assert(builder.Finish(9, 1727786400500ULL) == frame_b.size());
        assert(batch == frame_b);
        Bytes untagged;
        chunkdb::WalFrameBuilder plain(&untagged, 1);
        const Bytes a = {0xAA};
        plain.AppendSpan(0, a.data(), a.size());
        (void)plain.Finish(7, 1727786400000ULL);
        assert(untagged == frame_a);
    }

    Bytes wal = Header();
    Append(&wal, frame_a);
    const std::size_t frame_b_at = wal.size();
    Append(&wal, frame_b);

    Bytes payload;
    Bytes presence;
    {
        const auto result = Replay(wal, &payload, &presence);
        assert(result.replayable && !result.tail_truncated_or_corrupt);
        assert(result.applied_frames == 2U && result.applied_records == 4U);
        assert(result.revision == 9U && result.commit_time_ms == 1727786400500ULL);
        assert(result.valid_end == wal.size());
        assert(payload[0] == 0xAA && payload[1] == 0xBB && payload[2] == 0xBB);
        assert(payload[3] == 0xCC && presence[0] == 0x0F);
    }

    Bytes after_a_payload;
    Bytes after_a_presence;
    {
        Bytes only_a(wal.begin(), wal.begin() + static_cast<std::ptrdiff_t>(frame_b_at));
        const auto result = Replay(only_a, &after_a_payload, &after_a_presence);
        assert(result.applied_frames == 1U && result.revision == 7U);
    }
    // Torn anywhere inside frame B (TLV, records, trailer): nothing of B.
    for (std::size_t cut = frame_b_at + 1; cut < wal.size(); ++cut) {
        const Bytes torn(wal.begin(), wal.begin() + static_cast<std::ptrdiff_t>(cut));
        const auto result = Replay(torn, &payload, &presence);
        assert(result.replayable && result.tail_truncated_or_corrupt);
        assert(result.stopped_at_crash_tail);
        assert(result.applied_frames == 1U && result.revision == 7U);
        assert(result.commit_time_ms == 1727786400000ULL);
        assert(result.valid_end == frame_b_at);
        assert(payload == after_a_payload && presence == after_a_presence);
    }
}

void TestFrameFieldGuards() {
    const Bytes tag = {'t'};
    const std::size_t tlv_size = chunkdb::kWalTlvHeaderSize + tag.size();
    const auto frame_a = BuildFrame(7, 100, {}, {Span(0, {0xAA})});
    const auto frame_b = BuildFrame(
        9, 200, Tlv(chunkdb::kWalTlvTag, tag), {Span(1, {0xBB}), Span(kPayloadBytes, {0x01})});
    Bytes wal = Header();
    Append(&wal, frame_a);
    const std::size_t at = wal.size();
    Append(&wal, frame_b);

    Bytes payload;
    Bytes presence;
    const auto expect_b_rejected = [&](const Bytes& bytes, const std::string& reason) {
        const auto result = Replay(bytes, &payload, &presence);
        if (result.stop_reason != reason) {
            std::fprintf(stderr, "expected %s, got %s\n", reason.c_str(), result.stop_reason.c_str());
        }
        assert(result.replayable && result.tail_truncated_or_corrupt);
        assert(result.stop_reason == reason);
        assert(result.applied_frames == 1U && result.revision == 7U);
        assert(result.valid_end == at);
    };

    // Frame header: magic 0..4, revision 4..12, commit time 12..20, flags
    // 20..22, tlv_size 22..24, record_count 24..28, body_size 28..32, TLV,
    // header CRC. Everything but the magic is covered by the header CRC.
    for (const auto& [offset, reason] : std::vector<std::pair<std::size_t, const char*>>{
             {0, "frame_magic_mismatch"},
             {5, "frame_header_crc_mismatch"},
             {13, "frame_header_crc_mismatch"},
             {20, "frame_header_crc_mismatch"},
             {24, "frame_header_crc_mismatch"},
             {28, "frame_header_crc_mismatch"},
             {chunkdb::kWalFrameFixedHeaderSize + 4, "frame_header_crc_mismatch"},  // the tag
             {chunkdb::kWalFrameFixedHeaderSize + tlv_size, "frame_header_crc_mismatch"},
         }) {
        auto corrupt = wal;
        corrupt[at + offset] ^= 0x01U;
        expect_b_rejected(corrupt, reason);
    }
    // Every record byte and the trailer are covered by the frame CRC.
    for (std::size_t offset = kFrameHeader + tlv_size; offset < frame_b.size(); ++offset) {
        auto corrupt = wal;
        corrupt[at + offset] ^= 0x01U;
        expect_b_rejected(corrupt, "frame_crc_mismatch");
    }

    // With the CRCs re-signed, the structural checks still hold.
    const std::size_t records_at = at + kFrameHeader + tlv_size;
    {
        auto corrupt = wal;
        corrupt[at + 20] = 1;  // frame flags
        ResignHeader(&corrupt, at, tlv_size);
        expect_b_rejected(corrupt, "frame_flags_unknown");
    }
    {
        auto corrupt = wal;
        corrupt[records_at] = 0x7F;  // record type
        ResignBody(&corrupt, at, frame_b.size(), tlv_size);
        expect_b_rejected(corrupt, "record_unknown_type");
    }
    {
        auto corrupt = wal;
        PutLe32(&corrupt, records_at + 1, 4);  // a span with no bytes
        ResignBody(&corrupt, at, frame_b.size(), tlv_size);
        expect_b_rejected(corrupt, "record_span_empty");
    }
    {
        auto corrupt = wal;
        PutLe32(&corrupt, records_at + 1, 1000);  // past the frame
        ResignBody(&corrupt, at, frame_b.size(), tlv_size);
        expect_b_rejected(corrupt, "record_out_of_frame");
    }
    {
        auto corrupt = wal;
        PutLe32(&corrupt, records_at + 5, kPayloadBytes + kPresenceBytes);  // offset out of state
        ResignBody(&corrupt, at, frame_b.size(), tlv_size);
        expect_b_rejected(corrupt, "record_out_of_range");
    }
    {
        // Re-pointed across the payload/presence boundary.
        auto corrupt = BuildFrame(9, 200, {}, {Span(kPayloadBytes - 1, {0xBB, 0x01})});
        Bytes stream = Header();
        Append(&stream, frame_a);
        Append(&stream, corrupt);
        expect_b_rejected(stream, "record_region_straddle");
    }
    for (const auto& [tlv, reason] : std::vector<std::pair<Bytes, const char*>>{
             {Tlv(77, {1}), "tlv_unknown_type"},
             {Tlv(chunkdb::kWalTlvTag, {}), "tlv_empty_tag"},
             {[] {
                  Bytes two = Tlv(chunkdb::kWalTlvTag, {1});
                  Append(&two, Tlv(chunkdb::kWalTlvTag, {2}));
                  return two;
              }(),
              "tlv_duplicate_tag"},
             {Bytes{1, 0, 9, 0, 1}, "tlv_out_of_frame"},
         }) {
        Bytes stream = Header();
        Append(&stream, frame_a);
        Append(&stream, BuildFrame(9, 200, tlv, {Span(1, {0xBB})}));
        expect_b_rejected(stream, reason);
    }
    {
        Bytes stream = Header();
        Append(&stream, frame_a);
        Append(&stream, BuildFrame(9, 200, {}, {}));
        expect_b_rejected(stream, "frame_empty");
    }
}

void TestUnknownTypesOwnedByUnknownFeatures() {
    const chunkdb::FeatureFlags compat{.incompat = chunkdb::kFeatureChunkModel, .ro_compat = 0, .compat = 1U << 6U};
    Bytes wal = Header(compat);
    Append(&wal, BuildFrame(
                     5, 50, Tlv(42, {1, 2}),
                     {Span(0, {0x5A}), Record{0x40, {1, 2, 3}}, Span(kPayloadBytes, {0x01})}));
    Bytes payload;
    Bytes presence;
    // The store must record the feature the file uses.
    {
        const auto result = Replay(wal, &payload, &presence);
        assert(!result.replayable);
        assert(result.stop_reason.find("features exceed table envelope") != std::string::npos);
    }
    // With it, the TLV field and the record it owns are skipped.
    const auto result = Replay(wal, &payload, &presence, compat);
    assert(result.replayable && !result.tail_truncated_or_corrupt);
    assert(result.applied_frames == 1U && result.applied_records == 3U);
    assert(payload[0] == 0x5A && presence[0] == 0x01);
}

void TestHeaderChecks() {
    Bytes payload;
    Bytes presence;
    const auto frame = BuildFrame(3, 30, {}, {Span(0, {0x11})});
    const auto expect_invalid = [&](Bytes wal, const std::string& reason) {
        Append(&wal, frame);
        const auto result = Replay(wal, &payload, &presence);
        assert(!result.replayable && !result.torn_creation);
        if (result.stop_reason.find(reason) == std::string::npos) {
            std::fprintf(stderr, "expected %s, got %s\n", reason.c_str(), result.stop_reason.c_str());
            assert(false);
        }
        assert(result.applied_frames == 0U);
    };
    {
        // A 2.0 development WAL (version 4) starts with another magic.
        Bytes old = {'C', 'H', 'K', 'W', 'A', 'L', '0', '2'};
        old.resize(chunkdb::kWalHeaderSize, 0);
        expect_invalid(old, "header magic mismatch");
    }
    for (const auto& [offset, reason] : std::vector<std::pair<std::size_t, const char*>>{
             {8, "unsupported chunk file header version"}, // version
             {28, "checksum mismatch"},   // epoch
             {44, "checksum mismatch"},   // chunk_x
             {60, "checksum mismatch"}}) { // the CRC itself
        auto header = Header();
        header[offset] ^= 0x01U;
        expect_invalid(header, reason);
    }
    {
        auto other = kStoreId;
        other[3] ^= 0xFFU;
        expect_invalid(chunkdb::BuildWalHeader(kCoord, other, kBaseFeatures), "belongs to another epoch");
        expect_invalid(chunkdb::BuildWalHeader({1, 0}, kStoreId, kBaseFeatures), "belongs to another chunk");
    }
    // Frames without a header are not replayed.
    {
        const auto result = Replay(frame, &payload, &presence);
        assert(!result.replayable && !result.torn_creation);
    }
    // A prefix of this chunk's header (including empty) is an interrupted
    // creation; anything else that short is damage.
    for (const std::size_t length : {std::size_t{0}, std::size_t{1}, std::size_t{30},
                                     chunkdb::kWalHeaderSize - 1}) {
        const auto header = Header();
        const Bytes prefix(header.begin(), header.begin() + static_cast<std::ptrdiff_t>(length));
        const auto result = Replay(prefix, &payload, &presence);
        assert(result.torn_creation && !result.replayable);
    }
    {
        Bytes short_garbage = {'X', 'Y'};
        const auto result = Replay(short_garbage, &payload, &presence);
        assert(!result.torn_creation && !result.replayable);
    }
}

Bytes ReadFile(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    assert(in);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

void WriteFile(const std::filesystem::path& path, const Bytes& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    assert(out);
    out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
}

chunkdb::StoreConfig StoreConfig(const std::filesystem::path& dir, chunkdb::DurabilityMode mode) {
    chunkdb::StoreConfig config;
    config.geometry = kGeometryConfig;
    config.data_dir = dir;
    config.durability_mode = mode;
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1'000'000'000;
    config.wal_group_commit_updates = 1;
    return config;
}

// Regression: a WAL whose tail a crash tore used to keep the torn bytes, the
// next writes were appended after them, and replay (which stops at the torn
// bytes) lost those acknowledged writes on the following restart.
void TestWritesAfterATornTailSurviveRestart() {
    for (const auto mode : {chunkdb::DurabilityMode::kFsyncWal, chunkdb::DurabilityMode::kRelaxed}) {
        ScopedTempDir dir("chunkdb-wal-torn-tail");
        const auto config = StoreConfig(dir.path(), mode);
        const auto wal_path = chunkdb::ChunkWalPath(dir.path(), kGeometry, {0, 0});
        {
            chunkdb::ChunkStore store(config);
            store.SetBlockBits(0, 0, "11110000");
            store.WalBarrier();
        }
        const auto committed = ReadFile(wal_path);
        // The start of a frame a crash cut short.
        auto torn = committed;
        Append(&torn, BuildFrame(99, 1, {}, {Span(1, {0x77})}));
        torn.resize(committed.size() + 11);
        WriteFile(wal_path, torn);
        {
            chunkdb::ChunkStore store(config);
            assert(store.GetBlockBits(0, 0) == "11110000");
            // The torn bytes are gone before anything is appended.
            assert(ReadFile(wal_path) == committed);
            store.SetBlockBits(1, 0, "00001111");
            store.WalBarrier();
        }
        chunkdb::ChunkStore store(config);
        assert(store.GetBlockBits(0, 0) == "11110000");
        assert(store.GetBlockBits(1, 0) == "00001111");
    }
}

// Which stops a crash can leave (trimmed before appending) and which mean
// damage to acknowledged frames (the load fails).
void TestCrashTailClassification() {
    const auto frame_a = BuildFrame(7, 100, {}, {Span(0, {0xAA})});
    const auto frame_b = BuildFrame(9, 200, {}, {Span(1, {0xBB})});
    Bytes wal = Header();
    Append(&wal, frame_a);
    const std::size_t b_at = wal.size();
    Append(&wal, frame_b);
    Bytes payload;
    Bytes presence;
    const auto stop = [&](const Bytes& bytes, bool crash_shaped) {
        const auto result = Replay(bytes, &payload, &presence);
        assert(result.replayable && result.tail_truncated_or_corrupt);
        assert(result.stopped_at_crash_tail == crash_shaped);
    };
    {
        auto last_trailer = wal;  // the last frame complete but failing its CRC
        last_trailer.back() ^= 0x01U;
        stop(last_trailer, true);
    }
    {
        // The last frame whole and checksum-valid but invalid: written whole,
        // so a writer bug or a foreign file, not a crash. It is not trimmed.
        for (const auto& bad : {BuildFrame(11, 300, {}, {Span(kPayloadBytes + 99, {0x01})}),
                                BuildFrame(11, 300, {}, {}),
                                BuildFrame(11, 300, {}, {Span(0, {0x01})}, 1),
                                BuildFrame(9, 300, {}, {Span(0, {0x01})})}) {
            auto tail = wal;
            Append(&tail, bad);
            stop(tail, false);
        }
    }
    {
        auto zero_tail = wal;  // unwritten blocks after the last frame
        zero_tail.resize(wal.size() + 50, 0);
        stop(zero_tail, true);
        auto short_garbage = wal;  // too short to be a frame header
        Append(&short_garbage, {0x13, 0x37, 0x42});
        stop(short_garbage, true);
    }
    {
        auto first_body = wal;  // frame A damaged, frame B after it
        first_body[b_at - 5] ^= 0x01U;
        stop(first_body, false);
        auto first_header = wal;
        first_header[chunkdb::kWalHeaderSize + 6] ^= 0x01U;
        stop(first_header, false);
        // Garbage with an acknowledged frame after it.
        auto garbage_then_frame = wal;
        Append(&garbage_then_frame, Bytes(64, 0x5A));
        Append(&garbage_then_frame, BuildFrame(11, 300, {}, {Span(2, {0xDD})}));
        stop(garbage_then_frame, false);
    }
    {
        // No CRC-valid frame header after the stop: what a crash leaves on a
        // filesystem that exposes unwritten or stale blocks.
        auto garbage_tail = wal;
        Append(&garbage_tail, Bytes(64, 0x5A));
        stop(garbage_tail, true);
        const auto frame_c = BuildFrame(11, 300, {}, {Span(2, {0xDD, 0xEE, 0xFF})});
        auto partial_header = wal;  // frame C's header only partly written
        Append(&partial_header, Bytes(frame_c.begin(), frame_c.begin() + 20));
        partial_header.resize(partial_header.size() + 40, 0);
        stop(partial_header, true);
        auto unwritten_start = wal;  // frame C's first bytes never written
        Append(&unwritten_start, frame_c);
        std::fill(unwritten_start.begin() + static_cast<std::ptrdiff_t>(wal.size()),
                  unwritten_start.begin() + static_cast<std::ptrdiff_t>(wal.size() + 8), 0);
        stop(unwritten_start, true);
    }
    {
        const auto result = Replay(Bytes(100, 0), &payload, &presence);
        assert(result.torn_creation && !result.replayable);
    }
    {
        // Part of the header (up to and into its CRC), then unwritten blocks.
        const auto header = Header();
        for (const std::size_t written : {std::size_t{30}, std::size_t{58}}) {
            Bytes torn(header.begin(), header.begin() + static_cast<std::ptrdiff_t>(written));
            torn.resize(100, 0);
            const auto result = Replay(torn, &payload, &presence);
            assert(result.torn_creation);
        }
        // A complete header with a damaged CRC followed by frames is damage.
        auto damaged = header;
        damaged[57] ^= 0x01U;
        Append(&damaged, BuildFrame(3, 30, {}, {Span(0, {0x11})}));
        const auto result = Replay(damaged, &payload, &presence);
        assert(!result.torn_creation && !result.replayable);
    }
}

int ExitCode(int status) {
#ifdef _WIN32
    return status;
#else
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
}

int RunVerify(const std::string& verify, const std::filesystem::path& data_dir, std::string* output) {
    const auto log = data_dir.string() + "-verify.log";
    std::string command = "\"" + verify + "\" --data-dir \"" + data_dir.string() + "\" > \"" + log + "\" 2>&1";
#ifdef _WIN32
    command = "\"" + command + "\"";
#endif
    const int status = std::system(command.c_str());
    const auto bytes = [&] {
        std::ifstream in(log, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    }();
    *output = bytes;
    std::filesystem::remove(log);
    return ExitCode(status);
}

// A damaged frame with an acknowledged frame after it: every read path
// refuses the chunk and the file is left exactly as it was.
void TestDamageBeforeTheEndFailsClosed(const std::string& verify, bool damaged_tlv_length) {
    // A data directory, so chunkdb_verify can check it; the store is its
    // default table.
    ScopedTempDir dir("chunkdb-wal-damage-before-end");
    const auto table_dir = dir.path() / "tables" / "default";
    const auto config = StoreConfig(table_dir, chunkdb::DurabilityMode::kFsyncWal);
    auto catalog_config = chunkdb::CatalogConfigFromStoreConfig(config);
    catalog_config.data_dir = dir.path();
    // Exercise damage in a native WAL with no surviving shared redo.
    catalog_config.shared_durability_log_for_new_tables = false;
    {
        chunkdb::TableCatalog catalog(catalog_config);
        (void)chunkdb::test::CreateBitsTable(catalog, kGeometryConfig);
    }
    const auto wal_path = chunkdb::ChunkWalPath(table_dir, kGeometry, {0, 0});
    std::size_t second = 0U;
    chunkdb::StoreId epoch{};
    chunkdb::FeatureFlags features{};
    {
        chunkdb::test::OwnedTableStore owner(catalog_config, "default");
        epoch = owner.store().store_id();
        features = owner.store().features();
        owner.store().SetBlockBits(0, 0, "11110000");
        second = static_cast<std::size_t>(std::filesystem::file_size(wal_path));
        owner.store().SetBlockBits(1, 0, "00001111");
        if (damaged_tlv_length) owner.store().SetBlockBits(2, 0, "10101010");
    }
    auto wal = ReadFile(wal_path);
    if (damaged_tlv_length) {
        wal[second + 23U] ^= 0x80U;  // B's unchecked TLV length now spans C and goes past EOF.
        for (const bool stream : {false, true}) {
            Bytes payload, presence(kPresenceBytes, 0U);
            std::istringstream input(std::string(wal.begin(), wal.end()), std::ios::binary);
            const auto result = stream
                ? chunkdb::ReplayWalStream(input, wal.size(), kGeometry, kCoord, epoch, features,
                    0U, 0U, &payload, &presence, nullptr)
                : chunkdb::ReplayWal(wal, kGeometry, kCoord, epoch, features,
                    0U, 0U, &payload, &presence, nullptr);
            assert(result.applied_frames == 1U && result.valid_end == second);
            assert(result.stop_reason == "partial_frame_header" && !result.stopped_at_crash_tail);
        }
    } else {
        wal[chunkdb::kWalHeaderSize + kFrameHeader + 9] ^= 0x01U;  // first frame's payload byte
    }
    WriteFile(wal_path, wal);

    const auto expect_refused = [&](const std::function<void()>& read, const char* text) {
        bool refused = false;
        try {
            read();
        } catch (const std::exception& e) {
            refused = std::string(e.what()).find(text) != std::string::npos;
            if (!refused) std::fprintf(stderr, "damaged WAL refusal: expected %s, got %s\n", text, e.what());
        }
        assert(refused);
        assert(ReadFile(wal_path) == wal);
    };
    // Exercise read-only replay before a failed writer admission leaves the
    // snapshot generation fenced for recovery.
    expect_refused([&] {
        auto read_only = catalog_config;
        read_only.access_mode = chunkdb::AccessMode::kReadOnly;
        chunkdb::test::OwnedTableStore owner(read_only, "default");
        (void)owner.store().GetBlockBits(1, 0);
    }, "rejected WAL");
    expect_refused([&] {
        chunkdb::test::OwnedTableStore owner(catalog_config, "default");
        (void)owner.store().GetBlockBits(1, 0);
    }, "damaged before its end");
    expect_refused([&] {
        chunkdb::test::OwnedTableStore owner(catalog_config, "default");
        (void)owner.store().ScanPopulatedChunks(false, {}, 10);
    }, "damaged before its end");

    std::string output;
    assert(RunVerify(verify, dir.path(), &output) == 1);
    assert(output.find("VERIFY error wal_damaged") != std::string::npos);
}

// Stops a crash can leave are trimmed, and writes after them survive.
void TestCrashShapedTailsAreTrimmed() {
    for (const int variant : {0, 1}) {
        ScopedTempDir dir("chunkdb-wal-crash-tail");
        const auto config = StoreConfig(dir.path(), chunkdb::DurabilityMode::kFsyncWal);
        const auto wal_path = chunkdb::ChunkWalPath(dir.path(), kGeometry, {0, 0});
        {
            chunkdb::ChunkStore store(config);
            store.SetBlockBits(0, 0, "11110000");
        }
        const auto committed = ReadFile(wal_path);
        auto damaged = committed;
        if (variant == 0) {
            // A complete last frame whose bytes did not all reach the disk.
            auto frame = BuildFrame(99, 1, {}, {Span(1, {0x77})});
            frame.back() ^= 0xFFU;
            Append(&damaged, frame);
        } else {
            damaged.resize(committed.size() + 50, 0);  // unwritten blocks
        }
        WriteFile(wal_path, damaged);
        {
            chunkdb::ChunkStore store(config);
            assert(store.GetBlockBits(0, 0) == "11110000");
            assert(ReadFile(wal_path) == committed);
            store.SetBlockBits(1, 0, "00001111");
        }
        chunkdb::ChunkStore store(config);
        assert(store.GetBlockBits(1, 0) == "00001111");
    }
}

// A WAL left by an interrupted creation (empty, or part of its header) holds
// no mutation: it is replaced, never appended to.
void TestInterruptedWalCreationIsReplaced() {
    for (const std::size_t kept : {std::size_t{0}, std::size_t{20}, std::size_t{100}}) {
        ScopedTempDir dir("chunkdb-wal-torn-creation");
        const auto config = StoreConfig(dir.path(), chunkdb::DurabilityMode::kFsyncWal);
        const auto wal_path = chunkdb::ChunkWalPath(dir.path(), kGeometry, {0, 0});
        {
            chunkdb::ChunkStore store(config);
            store.SetBlockBits(0, 0, "11110000");
        }
        auto header = ReadFile(wal_path);
        if (kept == 100) {
            header.assign(100, 0);  // unwritten blocks, longer than a header
        } else {
            header.resize(kept);
        }
        WriteFile(wal_path, header);
        {
            // Read-only: treated as holding nothing, and left alone.
            auto read_only = config;
            read_only.access_mode = chunkdb::AccessMode::kReadOnly;
            chunkdb::ChunkStore reader(read_only);
            assert(!reader.BlockExists(0, 0));
            assert(ReadFile(wal_path) == header);
        }
        {
            chunkdb::ChunkStore store(config);
            assert(!store.BlockExists(0, 0));
            store.SetBlockBits(1, 0, "00001111");
        }
        const auto rewritten = ReadFile(wal_path);
        assert(rewritten.size() > chunkdb::kWalHeaderSize);
        chunkdb::ChunkStore store(config);
        assert(store.GetBlockBits(1, 0) == "00001111");
    }
}

void TestHeaderWithoutCommitHasNoReadVersion() {
    ScopedTempDir dir("chunkdb-wal-header-no-commit");
    const auto config = StoreConfig(dir.path(), chunkdb::DurabilityMode::kFsyncWal);
    const auto wal_path = chunkdb::ChunkWalPath(dir.path(), kGeometry, {0, 0});
    Bytes header;
    {
        chunkdb::ChunkStore store(config);
        header = chunkdb::BuildWalHeader({0, 0}, store.store_id(), store.features());
    }
    std::filesystem::create_directories(wal_path.parent_path());
    WriteFile(wal_path, header);
    {
        chunkdb::ChunkStore store(config);
        const auto empty = store.GetBlockWithVersion(0, 0);
        assert(!empty.version && !empty.values);
        assert(!store.ReadChunkState(0, 0).written);
        store.SetBlockBits(0, 0, "11110000");
        const auto written = store.GetBlockWithVersion(0, 0);
        assert(written.version && written.values);
        assert(*written.version == store.GetChunkVersion(0, 0));
    }
    chunkdb::ChunkStore reopened(config);
    const auto recovered = reopened.GetBlockWithVersion(0, 0);
    assert(recovered.version && recovered.values);
    assert(*recovered.version == reopened.GetChunkVersion(0, 0));
}

// A WAL that is not a crash artifact (damaged header, frames without a
// header) fails startup admission and is left as it is.
void TestDamagedWalFailsTheLoad() {
    for (const bool strip_header : {false, true}) {
        ScopedTempDir dir("chunkdb-wal-damaged-header");
        const auto config = StoreConfig(dir.path(), chunkdb::DurabilityMode::kFsyncWal);
        const auto wal_path = chunkdb::ChunkWalPath(dir.path(), kGeometry, {0, 0});
        {
            chunkdb::ChunkStore store(config);
            store.SetBlockBits(0, 0, "11110000");
        }
        auto wal = ReadFile(wal_path);
        if (strip_header) {
            wal.erase(wal.begin(), wal.begin() + static_cast<std::ptrdiff_t>(chunkdb::kWalHeaderSize));
        } else {
            wal[30] ^= 0x01U;  // inside the store id
        }
        WriteFile(wal_path, wal);
        bool opened = false;
        std::string refusal;
        try {
            chunkdb::ChunkStore store(config);
            opened = true;
            (void)store.GetBlockBits(0, 0);
        } catch (const std::exception& e) {
            refusal = e.what();
        }
        const auto expected = strip_header ? "WAL file too small" : "chunk file header checksum mismatch";
        if (refusal != expected) std::fprintf(stderr, "damaged WAL startup refusal: %s (bytes=%zu)\n", refusal.c_str(), wal.size());
        assert(!opened && refusal == expected);
        assert(ReadFile(wal_path) == wal);
    }
}

std::uint64_t NowMs() {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

// Each frame carries its commit time, and a reload takes it from the WAL.
void TestSlotFrameMetadata() {
    const chunkdb::FeatureFlags slots{.incompat = chunkdb::kFeatureChunkModel | chunkdb::kFeatureFeedSlots};
    const Bytes tag{'t'};
    const Bytes user{'a', 'l', 'i', 'c', 'e'};
    auto metadata = Tlv(chunkdb::kWalTlvTag, tag);
    Append(&metadata, Tlv(chunkdb::kWalTlvUser, user));
    const auto expected = BuildFrame(7U, 99U, metadata, {Span(0, {0xAA})});
    Bytes frame;
    chunkdb::WalFrameBuilder builder(&frame, 1U, tag, std::string_view{"alice"});
    const std::uint8_t value = 0xAA;
    builder.AppendSpan(0U, &value, 1U);
    (void)builder.Finish(7U, 99U);
    assert(frame == expected);
    const auto info = chunkdb::InspectFeedFrame(frame, kGeometry, slots);
    assert(info.revision == 7U && info.commit_time_ms == 99U && info.schema_version == 1U);
    assert(info.user == "alice" && !info.gc);
    auto wal = Header();  // A WAL from before slot activation keeps its header.
    Append(&wal, frame);
    Bytes payload;
    Bytes presence;
    const auto result = Replay(wal, &payload, &presence, slots);
    assert(result.replayable && result.applied_frames == 1U && !result.tail_truncated_or_corrupt);
    assert(payload[0] == 0xAA && result.revision == 7U);

    const auto gc = BuildFrame(8U, 100U, {},
        {Span(0U, Bytes(kPayloadBytes, 0U)), Span(kPayloadBytes, Bytes(kPresenceBytes, 0U))},
        chunkdb::kWalFrameGc);
    const auto gc_info = chunkdb::InspectFeedFrame(gc, kGeometry, slots);
    assert(gc_info.gc && !gc_info.user.has_value());
    Append(&wal, gc);
    const auto collected = Replay(wal, &payload, &presence, slots);
    assert(collected.applied_frames == 2U && collected.revision == 8U);
    assert(payload == Bytes(kPayloadBytes, 0U) && presence == Bytes(kPresenceBytes, 0U));
}

void TestSlotCollectionCannotDeletePresentState() {
    const chunkdb::FeatureFlags slots{.incompat = chunkdb::kFeatureChunkModel | chunkdb::kFeatureFeedSlots};
    const auto first = BuildFrame(7U, 99U, {}, {Span(0U, {0xAA}), Span(kPayloadBytes, {1U})});
    const auto gc = BuildFrame(8U, 100U, {},
        {Span(0U, Bytes(kPayloadBytes, 0U)), Span(kPayloadBytes, Bytes(kPresenceBytes, 0U))},
        chunkdb::kWalFrameGc);
    auto wal = Header();
    Append(&wal, first);
    Append(&wal, gc);
    Bytes payload, presence;
    const auto result = Replay(wal, &payload, &presence, slots);
    assert(result.applied_frames == 1U && result.revision == 7U);
    assert(result.stop_reason == "frame_gc_present_state" && !result.stopped_at_crash_tail);
    assert(result.valid_end == chunkdb::kWalHeaderSize + first.size());
    assert(payload[0] == 0xAA && presence[0] == 1U);
    chunkdb::ChunkState state{7U, payload, presence, {}};
    bool rejected = false;
    try { (void)chunkdb::ReplayFeedFrame(gc, kGeometry, &state, slots); }
    catch (const std::runtime_error&) { rejected = true; }
    assert(rejected && state.version == 7U && state.payload == payload && state.presence_bitmap == presence);
}

void TestSpanReplayOrderAcrossFrames() {
    const auto several = BuildFrame(7U, 99U, {},
        {Span(0U, {1U, 2U}), Span(1U, {3U}), Span(0U, {4U}), Span(kPayloadBytes, {3U})});
    const auto single = BuildFrame(8U, 100U, {}, {Span(1U, {5U})});

    chunkdb::ChunkState state;
    state.payload.assign(kPayloadBytes, 0U);
    state.presence_bitmap.assign(kPresenceBytes, 0U);
    assert(chunkdb::ReplayFeedFrame(several, kGeometry, &state, kBaseFeatures).revision == 7U);
    assert(state.payload[0] == 4U && state.payload[1] == 3U && state.presence_bitmap[0] == 3U);
    assert(chunkdb::ReplayFeedFrame(single, kGeometry, &state, kBaseFeatures).revision == 8U);
    assert(state.payload[0] == 4U && state.payload[1] == 5U);

    auto wal = Header();
    Append(&wal, several);
    Append(&wal, single);
    Bytes payload, presence;
    const auto replay = Replay(wal, &payload, &presence);
    assert(replay.applied_frames == 2U && replay.applied_records == 5U && replay.revision == 8U);
    assert(payload == state.payload && presence == state.presence_bitmap);
}

void TestSlotFrameGuards() {
    const chunkdb::FeatureFlags slots{.incompat = chunkdb::kFeatureChunkModel | chunkdb::kFeatureFeedSlots};
    const auto first = BuildFrame(7U, 99U, {}, {Span(0U, {0xAA})});
    auto duplicate = Tlv(chunkdb::kWalTlvUser, {'a'});
    Append(&duplicate, Tlv(chunkdb::kWalTlvUser, {'b'}));
    const std::vector<std::pair<Bytes, std::string>> invalid = {
        {BuildFrame(8U, 100U, duplicate, {Span(0U, {0xBB})}), "tlv_duplicate_user"},
        {BuildFrame(8U, 100U, Tlv(chunkdb::kWalTlvUser, {}), {Span(0U, {0xBB})}), "tlv_empty_user"},
        {BuildFrame(8U, 100U, {}, {Span(0U, {0xBB})}, chunkdb::kWalFrameGc), "frame_gc_invalid"},
        {BuildFrame(8U, 100U, {},
             {Span(0U, Bytes(kPayloadBytes, 1U)), Span(kPayloadBytes, Bytes(kPresenceBytes, 0U))},
             chunkdb::kWalFrameGc), "frame_gc_invalid"},
        {BuildFrame(8U, 100U, {}, {Span(0U, {0xBB})}, 2U), "frame_flags_unknown"},
    };
    for (const auto& [frame, reason] : invalid) {
        auto wal = Header();
        Append(&wal, first);
        Append(&wal, frame);
        Bytes payload;
        Bytes presence;
        const auto result = Replay(wal, &payload, &presence, slots);
        assert(result.applied_frames == 1U && payload[0] == 0xAA);
        assert(result.stop_reason == reason && !result.stopped_at_crash_tail);
        assert(result.valid_end == chunkdb::kWalHeaderSize + first.size());
        bool rejected = false;
        try { (void)chunkdb::InspectFeedFrame(frame, kGeometry, slots); }
        catch (const std::runtime_error&) { rejected = true; }
        assert(rejected);
    }
    auto wal = Header();
    Append(&wal, BuildFrame(7U, 99U, Tlv(chunkdb::kWalTlvUser, {'a'}), {Span(0U, {0xAA})}));
    Bytes payload;
    Bytes presence;
    const auto without_feature = Replay(wal, &payload, &presence);
    assert(without_feature.stop_reason == "tlv_user_without_slots" && without_feature.applied_frames == 0U);

    Bytes batch{1U, 2U};
    const Bytes before = batch;
    bool rejected = false;
    const std::string large_user(65535U, 'a');
    try { chunkdb::WalFrameBuilder too_long(&batch, 1U, {}, large_user); }
    catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected && batch == before);
    rejected = false;
    const Bytes large_tag(65519U, 1U);
    try { chunkdb::WalFrameBuilder combined(&batch, 2U, large_tag, std::string_view{"a"}); }
    catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected && batch == before);
    Bytes largest;
    const std::string valid_user(65531U, 'a');
    chunkdb::WalFrameBuilder boundary(&largest, 1U, {}, valid_user);
    const std::uint8_t value = 0xAA;
    boundary.AppendSpan(0U, &value, 1U);
    (void)boundary.Finish(7U, 99U);
    const auto largest_info = chunkdb::InspectFeedFrame(largest, kGeometry, slots);
    assert(largest_info.user == valid_user);
}

void TestGroupFrameAdmission() {
    const chunkdb::FeatureFlags groups{.incompat = chunkdb::kFeatureChunkModel | chunkdb::kFeatureCommitGroups};
    const chunkdb::WalGroupRef reference{kStoreId, UINT64_MAX, UINT64_MAX - 1U};
    const auto encoded = chunkdb::SerializeWalGroupRef(reference);
    const auto group_tlv = Tlv(chunkdb::kWalTlvGroup, Bytes(encoded.begin(), encoded.end()));
    const auto frame = BuildFrame(7U, 99U, group_tlv, {Span(0U, {0xAA})});
    assert(chunkdb::ParseWalGroupRef(encoded) == reference);
    // Inspection refuses the frame: no caller admits group members yet.
    std::string inspected;
    try { (void)chunkdb::InspectFeedFrame(frame, kGeometry, groups); }
    catch (const std::runtime_error& error) { inspected = error.what(); }
    assert(inspected == "WAL group frame requires directory admission");
    Bytes built;
    chunkdb::WalFrameBuilder builder(&built, 1U, {}, {}, false, reference);
    const std::uint8_t value = 0xAA;
    builder.AppendSpan(0U, &value, 1U);
    (void)builder.Finish(7U, 99U);
    assert(built == frame);

    const auto refuse_replay = [&](const Bytes& candidate, chunkdb::FeatureFlags features, std::string_view reason) {
        // A group appended to an older WAL is admitted by its owning table's
        // current feature mask rather than silently skipped as an extension.
        auto wal = Header();
        Append(&wal, candidate);
        Bytes payload;
        Bytes presence;
        const auto result = Replay(wal, &payload, &presence, features);
        assert(result.applied_frames == 0U && result.skipped_frames == 0U && result.stop_reason == reason);
        assert(result.valid_end == chunkdb::kWalHeaderSize && !result.stopped_at_crash_tail);
        assert(payload == Bytes(kPayloadBytes, 0U) && presence == Bytes(kPresenceBytes, 0U));
    };
    refuse_replay(frame, groups, "frame_group_unresolved");
    refuse_replay(frame, kBaseFeatures, "tlv_group_without_feature");
    auto unknown_owner = kBaseFeatures;
    unknown_owner.compat = 1U << 31U;
    refuse_replay(frame, unknown_owner, "tlv_group_without_feature");

    auto duplicate = group_tlv;
    Append(&duplicate, group_tlv);
    refuse_replay(BuildFrame(7U, 99U, duplicate, {Span(0U, {0xAA})}), groups, "tlv_duplicate_group");
    for (const auto length : {0U, 31U, 33U}) {
        refuse_replay(BuildFrame(7U, 99U, Tlv(chunkdb::kWalTlvGroup, Bytes(length, 1U)),
            {Span(0U, {0xAA})}), groups, "tlv_group_invalid");
    }
    for (const auto& invalid : {chunkdb::WalGroupRef{}, chunkdb::WalGroupRef{kStoreId, 0U, 0U},
            chunkdb::WalGroupRef{kStoreId, 2U, 2U}}) {
        Bytes batch{1U, 2U};
        const auto before = batch;
        bool rejected = false;
        try { chunkdb::WalFrameBuilder bad(&batch, 1U, {}, {}, false, invalid); }
        catch (const std::invalid_argument&) { rejected = true; }
        assert(rejected && batch == before);
    }
    Bytes batch{1U, 2U};
    const auto before = batch;
    bool rejected = false;
    try {
        // The user alone fits, but adding the group must fail before changing
        // the caller's already staged bytes.
        const std::string user(65531U, 'a');
        chunkdb::WalFrameBuilder too_long(&batch, 1U, {}, user, false, reference);
    } catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected && batch == before);

    chunkdb::ChunkState state;
    state.payload.assign(kPayloadBytes, 0U);
    state.presence_bitmap.assign(kPresenceBytes, 0U);
    const auto state_before = state.payload;
    rejected = false;
    try { (void)chunkdb::ReplayFeedFrame(frame, kGeometry, &state, groups); }
    catch (const std::runtime_error&) { rejected = true; }
    assert(rejected && state.payload == state_before && !state.written && state.version == 0U);
}

void TestWriteTagFrames() {
    const chunkdb::FeatureFlags enabled{.incompat = kBaseFeatures.incompat |
        chunkdb::kFeatureWriteTags | chunkdb::kFeatureFeedSlots};
    const std::uint8_t value = 0xAAU;
    const std::vector<Record> records{Span(0U, {value})};
    {
        Bytes frame;
        chunkdb::WalFrameBuilder builder(&frame, 1U);
        builder.AppendSpan(0U, &value, 1U);
        (void)builder.Finish(7U, 99U);
        assert(frame == BuildFrame(7U, 99U, {}, records));
        assert(!chunkdb::InspectFeedFrame(frame, kGeometry, enabled).tag);
    }
    for (const auto& tag : {std::string{}, std::string("\0\xff", 2U), std::string(chunkdb::kMaxWriteTagBytes, 't')}) {
        Bytes frame;
        chunkdb::WalFrameBuilder builder(&frame, 1U, {}, {}, false, nullptr, &tag);
        builder.AppendSpan(0U, &value, 1U);
        (void)builder.Finish(7U, 99U);
        assert(frame == BuildFrame(7U, 99U, Tlv(chunkdb::kWalTlvWriteTag, Bytes(tag.begin(), tag.end())), records));
        assert(chunkdb::InspectFeedFrame(frame, kGeometry, enabled).tag == tag);
        auto wal = Header();  // A WAL that predates activation keeps its header.
        Append(&wal, frame);
        Bytes payload, presence;
        assert(Replay(wal, &payload, &presence, enabled).applied_frames == 1U && payload[0] == value);
        const auto disabled = Replay(wal, &payload, &presence);
        assert(disabled.stop_reason == "tlv_write_tag_without_feature" && disabled.applied_frames == 0U);
        assert(!disabled.stopped_at_crash_tail && payload[0] == 0U);
    }
    const auto reject = [&](const Bytes& metadata, std::uint16_t flags, std::string_view reason) {
        auto wal = Header();
        Append(&wal, BuildFrame(7U, 99U, metadata, records, flags));
        Bytes payload, presence;
        const auto result = Replay(wal, &payload, &presence, enabled);
        assert(result.stop_reason == reason && result.applied_frames == 0U && !result.stopped_at_crash_tail);
        assert(payload[0] == 0U);
    };
    auto duplicate = Tlv(chunkdb::kWalTlvWriteTag, {});
    Append(&duplicate, Tlv(chunkdb::kWalTlvWriteTag, {'t'}));
    reject(duplicate, 0U, "tlv_duplicate_write_tag");
    reject(Tlv(chunkdb::kWalTlvWriteTag, Bytes(chunkdb::kMaxWriteTagBytes + 1U, 0U)), 0U, "tlv_write_tag_invalid");
    reject(Tlv(chunkdb::kWalTlvWriteTag, {}), chunkdb::kWalFrameGc, "tlv_write_tag_invalid");
    const std::string oversized(chunkdb::kMaxWriteTagBytes + 1U, 't');
    Bytes batch{1U, 2U};
    const auto before = batch;
    bool refused = false;
    try { chunkdb::WalFrameBuilder builder(&batch, 1U, {}, {}, false, nullptr, &oversized); }
    catch (const std::invalid_argument&) { refused = true; }
    assert(refused && batch == before);
}

// The TXN TLV of a cross-table commit: exact encoding, its feature, the
// shapes replay refuses, and a frame without it.
void TestTxnFrames() {
    const chunkdb::FeatureFlags enabled{.incompat = kBaseFeatures.incompat | chunkdb::kFeatureCommitGroups};
    const std::uint8_t value = 0xAAU;
    const std::vector<Record> records{Span(0U, {value})};
    chunkdb::StoreId first{}, second{};
    first.fill(1U);
    second.fill(2U);
    const chunkdb::CommitTxn txn{.id = 0x0102U, .tables = {{"a", second}, {"b", first}}};
    Bytes encoded{2U, 1U, 0U, 0U, 0U, 0U, 0U, 0U, 2U, 0U};
    encoded.insert(encoded.end(), second.begin(), second.end());
    encoded.insert(encoded.end(), {1U, 'a'});
    encoded.insert(encoded.end(), first.begin(), first.end());
    encoded.insert(encoded.end(), {1U, 'b'});
    assert(chunkdb::EncodeCommitTxn(txn) == encoded && chunkdb::ParseCommitTxn(encoded) == txn);

    Bytes frame;
    chunkdb::WalFrameBuilder builder(&frame, 1U, {}, {}, false, nullptr, nullptr, encoded);
    builder.AppendSpan(0U, &value, 1U);
    (void)builder.Finish(7U, 99U);
    assert(frame == BuildFrame(7U, 99U, Tlv(chunkdb::kWalTlvTxn, encoded), records));
    const auto info = chunkdb::InspectFeedFrame(frame, kGeometry, enabled);
    assert(info.txn && *info.txn == txn);
    const auto plain = BuildFrame(7U, 99U, {}, records);
    assert(chunkdb::FrameWithoutCommitTxn(frame) == plain && chunkdb::FrameWithoutCommitTxn(plain) == plain);
    assert(!chunkdb::InspectFeedFrame(plain, kGeometry, enabled).txn);

    const auto reject = [&](const Bytes& metadata, std::uint16_t flags, const chunkdb::FeatureFlags& features, std::string_view reason) {
        auto wal = Header();
        Append(&wal, BuildFrame(7U, 99U, metadata, records, flags));
        Bytes payload, presence;
        const auto result = Replay(wal, &payload, &presence, features);
        assert(result.stop_reason == reason && result.applied_frames == 0U && !result.stopped_at_crash_tail);
        assert(payload[0] == 0U);
    };
    reject(Tlv(chunkdb::kWalTlvTxn, encoded), 0U, kBaseFeatures, "tlv_txn_without_feature");
    auto duplicate = Tlv(chunkdb::kWalTlvTxn, encoded);
    Append(&duplicate, Tlv(chunkdb::kWalTlvTxn, encoded));
    reject(duplicate, 0U, enabled, "tlv_duplicate_txn");
    const auto change = [&](std::size_t at, std::uint8_t byte) {
        auto bytes = encoded;
        bytes.at(at) = byte;
        return bytes;
    };
    auto zero_id = change(0U, 0U);
    zero_id[1] = 0U;
    auto longer = encoded;
    longer.push_back(0U);
    for (const auto& bad : {Bytes{}, zero_id, change(8U, 1U), change(8U, 3U), change(27U, 'c'), change(27U, 'A'), longer,
             Bytes(encoded.begin(), encoded.end() - 1)})
        reject(Tlv(chunkdb::kWalTlvTxn, bad), 0U, enabled, "tlv_txn_invalid");
    auto twice = txn;
    twice.tables[1].epoch = second;
    bool refused = false;
    try { (void)chunkdb::EncodeCommitTxn(twice); }
    catch (const std::invalid_argument&) { refused = true; }
    assert(refused);
}

void TestCommitTimeSurvivesReload() {
    ScopedTempDir dir("chunkdb-wal-commit-time");
    const auto config = StoreConfig(dir.path(), chunkdb::DurabilityMode::kFsyncWal);
    const auto before = NowMs();
    std::uint64_t committed = 0;
    {
        chunkdb::ChunkStore store(config);
        store.SetBlockBits(0, 0, "11110000");
        committed = store.ChunkCommitTimeForTests(0, 0);
        assert(committed >= before && committed <= NowMs());
        store.SetBlockBits(1, 0, "00001111");
        assert(store.ChunkCommitTimeForTests(0, 0) >= committed);
        committed = store.ChunkCommitTimeForTests(0, 0);
    }
    chunkdb::ChunkStore store(config);
    assert(store.ChunkCommitTimeForTests(0, 0) == committed);
}

}  // namespace

void TestWalIoErrorCauses() {
    // The error cause fits where the good flag was; the stream also keeps its
    // file size and its unflushed bytes so relaxed flushes need no stat.
    struct ExpectedStreamLayout { void* handle; int error; std::optional<std::uint64_t> size; std::uint64_t unflushed; };
    static_assert(sizeof(chunkdb::WalAppendStream) == sizeof(ExpectedStreamLayout));
    chunkdb::test::ScopedTempDir temp("chunkdb-wal-io-cause");
    chunkdb::WalAppendStream missing(temp.path() / "missing" / "wal", std::ios::binary | std::ios::app);
    assert(!missing.is_open() && missing.error() == ENOENT);
    errno = EIO;
    missing.write("x", 1).flush();
    missing.close();
    assert(missing.error() == ENOENT);
    chunkdb::WalAppendStream reopened;
    reopened.open(temp.path() / "another-missing" / "wal", std::ios::binary | std::ios::app);
    assert(!reopened.is_open() && reopened.error() == ENOENT);
    reopened.write("x", 1).flush(); reopened.close();
    assert(reopened.error() == ENOENT);
    chunkdb::WalAppendStream closed;
    closed.write("x", 1).flush();
    assert(closed.error() == EIO);
    const auto full = chunkdb::BuildWalOpenError(temp.path() / "wal", ENOSPC);
    assert(full.code() == std::errc::no_space_on_device);
    const auto generic = chunkdb::BuildWalOpenError(temp.path() / "wal", EIO);
    assert(generic.code() != std::errc::no_space_on_device);
#ifdef __linux__
    // /dev/full supplies a real kernel ENOSPC, including buffered flush.
    chunkdb::WalAppendStream disk_full("/dev/full", std::ios::binary | std::ios::app);
    assert(disk_full.is_open());
    disk_full.write("x", 1).flush();
    assert(disk_full.error() == ENOSPC);
    errno = EIO;
    disk_full.write("x", 1).flush();
    disk_full.close();
    assert(disk_full.error() == ENOSPC);
#endif
}

int main(int argc, char** argv) {
    if (argc != 2) {
        throw std::invalid_argument("usage: chunkdb_wal_format_test <chunkdb_verify>");
    }
    TestWalIoErrorCauses();
    TestFrameRoundTripAndTornCuts();
    TestSpanReplayOrderAcrossFrames();
    TestRevisionOrderAndBaseSkip();
    TestCrashTailClassification();
    TestFrameFieldGuards();
    TestUnknownTypesOwnedByUnknownFeatures();
    TestHeaderChecks();
    TestWritesAfterATornTailSurviveRestart();
    TestInterruptedWalCreationIsReplaced();
    TestHeaderWithoutCommitHasNoReadVersion();
    TestDamagedWalFailsTheLoad();
    TestDamageBeforeTheEndFailsClosed(argv[1], false);
    TestDamageBeforeTheEndFailsClosed(argv[1], true);
    TestCrashShapedTailsAreTrimmed();
    TestCommitTimeSurvivesReload();
    TestSlotFrameMetadata();
    TestSlotCollectionCannotDeletePresentState();
    TestSlotFrameGuards();
    TestGroupFrameAdmission();
    TestWriteTagFrames();
    TestTxnFrames();
    return 0;
}
