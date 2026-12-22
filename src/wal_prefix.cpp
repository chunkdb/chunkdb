#include "wal_replay.hpp"
#include "wal_replay_source.hpp"

#include <cstring>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <utility>

#include "chunkdb/crc32.hpp"
#include "populated_index_format.hpp"

namespace chunkdb {
namespace {

template <bool CaptureEvidence>
WalPrefixEvidence ReplayExactPrefix(std::istream& input, std::uint64_t prefix_bytes, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    ChunkState& state, std::uint64_t schema_version, const ChunkIndexRecord* retained,
    const CommitGroupWalFrameVisitor& require_group = {}, const CommitWalPrefixCertificate& certified = {},
    const CommitGroupWalBoundaryVisitor& visit_boundary = {}) {
    [[maybe_unused]] std::optional<crypto::Sha256> digest;
    [[maybe_unused]] bool certified_checked = certified.bytes == 0U;
    if constexpr (CaptureEvidence) {
        if (prefix_bytes > std::numeric_limits<std::uint64_t>::max() / 8U)
            throw std::runtime_error("WAL prefix exceeds SHA-256 message limit");
        if (certified.bytes > prefix_bytes) throw std::runtime_error("WAL proof ends before its certified prefix");
        digest.emplace();
    }
    const auto check_boundary = [&]([[maybe_unused]] std::uint64_t current) {
        if constexpr (CaptureEvidence) {
            if (!certified_checked && current >= certified.bytes) {
                if (current != certified.bytes) throw std::runtime_error("certified WAL prefix ends inside a frame or header");
                auto prefix = *digest;
                if (prefix.Finish() != certified.sha256) throw std::runtime_error("certified WAL prefix digest differs during replay");
                certified_checked = true;
            }
            if (visit_boundary) visit_boundary(current, *digest);
        }
    };
    const auto read_exact = [&](std::uint8_t* at, std::size_t count) {
        input.read(reinterpret_cast<char*>(at), static_cast<std::streamsize>(count));
        if (input.gcount() != static_cast<std::streamsize>(count))
            throw std::runtime_error("failed to read complete rollback WAL prefix");
        if constexpr (CaptureEvidence) digest->Update(std::span<const std::uint8_t>(at, count));
    };
    const auto header_size = ChunkWalHeaderBytes(geometry.dims());
    if (prefix_bytes < header_size)
        throw std::runtime_error("rollback WAL boundary ends inside its header");
    std::vector<std::uint8_t> header(header_size);
    read_exact(header.data(), header.size());
    ValidateWalHeader(header, coord, table_id, features, geometry.dims());
    check_boundary(header_size);
    if (state.presence_bitmap.empty())
        state.presence_bitmap.assign(ChunkPresenceBitmapBytes(geometry), 0U);
    const auto base = state.version;
    std::uint64_t position = header_size, previous = 0U;
    [[maybe_unused]] std::uint64_t previous_schema = 0U;
    while (position != prefix_bytes) {
        const auto remaining = prefix_bytes - position;
        if (remaining < kWalFrameFixedHeaderSize)
            throw std::runtime_error("rollback WAL boundary ends inside a frame header");
        std::vector<std::uint8_t> frame(kWalFrameFixedHeaderSize);
        read_exact(frame.data(), frame.size());
        if (std::memcmp(frame.data(), kWalFrameMagic, kWalFrameMagicSize) != 0)
            throw std::runtime_error("rollback WAL has invalid frame magic");
        const auto frame_header = kWalFrameFixedHeaderSize + ReadLe16(frame, 22U) + kWalFrameHeaderCrcSize;
        if (frame_header > remaining)
            throw std::runtime_error("rollback WAL boundary ends inside frame metadata");
        frame.resize(frame_header);
        read_exact(frame.data() + kWalFrameFixedHeaderSize, frame_header - kWalFrameFixedHeaderSize);
        if (ReadLe32(frame, frame_header - 4U) != Crc32(frame.data() + kWalFrameMagicSize,
            frame_header - kWalFrameMagicSize - kWalFrameHeaderCrcSize))
            throw std::runtime_error("rollback WAL frame header checksum mismatch");
        const auto frame_bytes = static_cast<std::uint64_t>(frame_header) + ReadLe32(frame, 28U) + kWalFrameTrailerSize;
        if (frame_bytes > kMaxWalFrameBytes || frame_bytes > remaining)
            throw std::runtime_error("rollback WAL boundary has an invalid frame extent");
        frame.resize(static_cast<std::size_t>(frame_bytes));
        read_exact(frame.data() + frame_header, frame.size() - frame_header);
        const auto prepare = [&](std::uint64_t revision, std::uint64_t time, std::uint64_t schema,
                                 [[maybe_unused]] const std::optional<WalGroupRef>& group) {
            if (revision <= previous) throw std::runtime_error("rollback WAL frame revisions do not increase");
            if constexpr (CaptureEvidence) {
                if (schema < previous_schema) throw std::runtime_error("WAL proof frame schemas move backwards");
                previous_schema = schema;
                if (group) {
                    if (!require_group) throw std::runtime_error("WAL group frame requires directory admission");
                    require_group({.table_epoch = table_id, .coord = coord, .dims = geometry.dims(), .group = *group,
                        .revision = revision, .commit_time_ms = time, .schema_version = schema, .offset = position,
                        .bytes = frame_bytes, .sha256 = crypto::Sha256Of(frame)});
                }
            }
            previous = revision;
            if (retained && revision == retained->revision && time != retained->commit_time_ms)
                throw std::runtime_error("rollback WAL producing time conflicts with its retained boundary");
            if (revision == base && state.written && time != state.commit_time_ms)
                throw std::runtime_error("rollback WAL producing time conflicts with its replay base");
            if (revision <= base) return false;
            if (schema < schema_version) throw std::runtime_error("rollback WAL frame schemas move backwards");
            if (schema_version == 0U) {
                state.payload.assign(geometry.LayoutAt(schema).payload_bytes(), 0U);
                schema_version = schema;
            }
            while (schema_version < schema) {
                BringChunkColumnsToSchema(geometry, state.written ? schema_version : 0U,
                    schema_version + 1U, &state.chunk_columns);
                TranslateChunk(geometry.LayoutAt(schema_version), geometry.LayoutAt(schema_version + 1U),
                    state.presence_bitmap, &state.payload, &state.vars);
                ++schema_version;
            }
            return true;
        };
        if constexpr (CaptureEvidence) {
            wal_detail::ReplayPrefixFrame(frame, geometry, features, state, prepare);
        } else {
            const auto info = InspectFeedFrame(frame, geometry, features);
            if (prepare(info.revision, info.commit_time_ms, info.schema_version, {}))
                (void)ReplayFeedFrame(frame, geometry, &state, features);
        }
        position += frame_bytes;
        check_boundary(position);
    }
    if constexpr (CaptureEvidence) return {state.version, state.commit_time_ms, schema_version, digest->Finish()};
    else return {};
}

}  // namespace

void ValidateWalPrefix(std::istream& input, std::uint64_t prefix_bytes, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    ChunkState state, std::uint64_t schema_version) {
    ValidateWalPrefix(input, prefix_bytes, geometry, coord, table_id, features, std::move(state), schema_version, nullptr);
}

void ValidateWalPrefix(std::istream& input, std::uint64_t prefix_bytes, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    ChunkState state, std::uint64_t schema_version, const ChunkIndexRecord* retained) {
    (void)ReplayExactPrefix<false>(input, prefix_bytes, geometry, coord, table_id, features,
        state, schema_version, retained);
}

WalPrefixEvidence ReplayWalPrefixForEvidence(std::istream& input, std::uint64_t prefix_bytes, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features, ChunkState state, std::uint64_t schema_version,
    const CommitGroupWalFrameVisitor& require_group, const CommitWalPrefixCertificate& certified,
    const CommitGroupWalBoundaryVisitor& visit_boundary) {
    return ReplayExactPrefix<true>(input, prefix_bytes, geometry, coord, table_id, features,
        state, schema_version, nullptr, require_group, certified, visit_boundary);
}

}  // namespace chunkdb
