#include "wal_replay.hpp"
#include "wal_replay_source.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/change_feed.hpp"
#include "chunkdb/crc32.hpp"
#include "commit_group_identity.hpp"
#include "commit_txn.hpp"
#include "feature_flags.hpp"
#include "store_manifest.hpp"

namespace chunkdb {

void ValidateWalHeader(
    const std::vector<std::uint8_t>& bytes,
    const ChunkCoord& expected_chunk_coord,
    const StoreId& store_id,
    const FeatureFlags& store_features,
    std::uint8_t dims) {
    if (bytes.size() >= 10U && ReadLe16(bytes, 8U) == 1U) {
        throw EarlierDevelopmentFormatError();
    }
    const auto header_size = ChunkWalHeaderBytes(dims);
    if (bytes.size() < header_size) {
        throw std::runtime_error("WAL file too small");
    }
    try {
        (void)ParseChunkWalHeader(
            std::span(bytes).first(header_size),
            ChunkFileContext{.dims = dims, .epoch = store_id, .coord = expected_chunk_coord,
                .admitted_features = store_features});
    } catch (const std::invalid_argument& error) {
        throw std::runtime_error(error.what());
    }
}

namespace {

// A span is legitimate only when it lies wholly in the payload region,
// wholly in the presence region, or covers the full state (conditional
// full-state writes). Anything else straddles the boundary.
[[nodiscard]] bool SpanShapeValid(
    std::size_t byte_offset,
    std::size_t end,
    std::size_t payload_boundary,
    std::size_t state_size) noexcept {
    const bool wholly_in_payload = end <= payload_boundary;
    const bool wholly_in_presence = byte_offset >= payload_boundary;
    const bool full_state_span = byte_offset == 0U && end == state_size;
    return wholly_in_payload || wholly_in_presence || full_state_span;
}

struct PendingSpan {
    std::size_t offset;
    std::size_t source;
    std::size_t size;
};

// A VAR_PUT (with its value at `source`) or VAR_DEL record.
struct PendingVar {
    bool put = false;
    VarKey key{};
    std::uint32_t length = 0;
    std::size_t source = 0;
};

struct ParsedFrame {
    std::uint64_t revision = 0;
    // The schema version its records are laid out by (TLV SCHEMA; 1 without).
    std::uint64_t schema_version = 1;
    std::uint64_t commit_time_ms = 0;
    std::optional<std::string> user;
    std::optional<WalGroupRef> group;
    // The MESSAGE TLV's value: its offset and size in the parsed bytes.
    std::optional<std::pair<std::size_t, std::size_t>> message;
    std::optional<std::pair<std::size_t, std::size_t>> write_tag{};
    std::optional<std::pair<std::size_t, std::size_t>> txn{};
    bool gc = false;
    std::size_t size = 0;
    // Ascending key order; empty when var_replace is set.
    std::vector<PendingVar> var_ops;
    std::optional<ChunkVars> var_replace;
    std::size_t record_count = 0;
    std::shared_ptr<const ChunkColumnState> chunk_columns{};

    void ClearSpans() noexcept {
        inline_count = 0U;
        heap_spans.clear();
    }
    void AddSpan(PendingSpan span) {
        if (inline_count < inline_spans.size()) {
            inline_spans[inline_count++] = span;
            return;
        }
        if (heap_spans.empty()) {
            heap_spans.reserve(2U * inline_spans.size());
            heap_spans.assign(inline_spans.begin(), inline_spans.end());
        }
        heap_spans.push_back(span);
    }
    [[nodiscard]] std::span<const PendingSpan> Spans() const noexcept {
        if (!heap_spans.empty()) return heap_spans;
        return std::span{inline_spans}.first(inline_count);
    }

  private:
    // The usual point write has a payload span and a presence span.
    std::array<PendingSpan, 2U> inline_spans{};
    std::size_t inline_count = 0U;
    std::vector<PendingSpan> heap_spans;
};

struct FrameShape {
    // Bytes [0, payload_boundary) of the state are payload, the rest presence.
    std::size_t payload_boundary = 0;
    std::size_t state_size = 0;
    std::size_t block_count = 0;
    // The table has text or bytes columns.
    bool vars_enabled = false;
};

struct VarRecordOrder {
    std::optional<VarKey> last_key{};
    std::optional<std::uint32_t> replacement_bytes{};
};

[[nodiscard]] bool ValidMessageValue(const std::vector<std::uint8_t>& wal, std::size_t at, std::size_t size) {
    if (size == 0U || at == wal.size()) return false;
    const std::size_t channel = wal[at];
    return channel != 0U && channel <= size - 1U && channel < wal.size() - at && size - 1U - channel <= kMaxFeedMessageBytes &&
        IsValidFeedChannel(std::string_view(reinterpret_cast<const char*>(wal.data() + at + 1U), channel));
}

// Checks a value record and its order. Replay also retains the operation.
template <bool KeepReplay>
[[nodiscard]] std::string ParseVarRecord(
    const std::vector<std::uint8_t>& wal,
    std::uint8_t type,
    std::size_t body_at,
    std::uint32_t size,
    const FrameShape& shape,
    VarRecordOrder* order,
    [[maybe_unused]] ParsedFrame* frame) {
    if (!shape.vars_enabled) {
        return "record_vars_without_columns";
    }
    if (order->replacement_bytes) {
        return "record_vars_order";
    }
    if (type == kWalRecordVarReplace) {
        if (order->last_key) {
            return "record_vars_order";
        }
        try {
            if constexpr (KeepReplay)
                frame->var_replace = ChunkVars::Decode(wal.data() + body_at, size, shape.block_count);
            else
                ChunkVars::ValidateEncoding(std::span(wal).subspan(body_at, size), shape.block_count);
        } catch (const std::invalid_argument&) {
            return "record_vars_invalid";
        }
        order->replacement_bytes = size;
        return {};
    }
    const bool put = type == kWalRecordVarPut;
    if (put ? size < kVarEntryHeaderBytes : size != 8U) {
        return "record_vars_invalid";
    }
    PendingVar op{
        .put = put,
        .key = VarKey{.column_id = ReadLe32(wal, body_at), .block_index = ReadLe32(wal, body_at + 4U)},
    };
    if (op.key.block_index >= shape.block_count) {
        return "record_out_of_range";
    }
    if (order->last_key && op.key <= *order->last_key) {
        return "record_vars_order";
    }
    if (put) {
        op.length = ReadLe32(wal, body_at + 8U);
        op.source = body_at + kVarEntryHeaderBytes;
        if (size - kVarEntryHeaderBytes != op.length) {
            return "record_vars_invalid";
        }
    }
    order->last_key = op.key;
    if constexpr (KeepReplay) frame->var_ops.push_back(op);
    return {};
}

// Parses and validates one whole frame at `cursor` without applying it.
// Returns false with `stop_reason` set when the frame is torn or invalid.
template <bool KeepReplay = true>
[[nodiscard]] bool ParseFrame(
    const std::vector<std::uint8_t>& wal,
    std::size_t cursor,
    const Geometry& geometry,
    bool may_skip_unknown,
    bool slots_enabled,
    bool groups_enabled,
    bool messages_enabled,
    bool write_tags_enabled,
    bool shared_durability_enabled,
    ParsedFrame* frame,
    std::string* stop_reason,
    bool* reaches_end,
    bool* intact,
    std::optional<std::uint64_t> file_remaining = std::nullopt,
    [[maybe_unused]] CommitGroupWalSchema* discovery_schema = nullptr) {
    // Only a checked header establishes the declared extent. An incomplete
    // header needs a separate check for later frames.
    *reaches_end = false;
    // A failure after the frame's checksums corroborate its layout is damage.
    *intact = false;
    const std::size_t remaining = wal.size() - cursor;
    if (remaining < kWalFrameFixedHeaderSize) {
        *stop_reason = "partial_frame_header";
        return false;
    }
    if (std::memcmp(wal.data() + cursor, kWalFrameMagic, kWalFrameMagicSize) != 0) {
        *stop_reason = "frame_magic_mismatch";
        return false;
    }
    const std::uint64_t revision = ReadLe64(wal, cursor + 4U);
    const std::uint64_t commit_time_ms = ReadLe64(wal, cursor + 12U);
    const std::uint16_t frame_flags = ReadLe16(wal, cursor + 20U);
    const std::uint16_t tlv_size = ReadLe16(wal, cursor + 22U);
    const std::uint32_t record_count = ReadLe32(wal, cursor + 24U);
    const std::uint32_t body_size = ReadLe32(wal, cursor + 28U);
    const std::size_t header_size = kWalFrameFixedHeaderSize + tlv_size + kWalFrameHeaderCrcSize;
    if (remaining < header_size) {
        *stop_reason = "partial_frame_header";
        return false;
    }
    const std::size_t crc_at = cursor + kWalFrameFixedHeaderSize + tlv_size;
    if (Crc32(wal.data() + cursor + kWalFrameMagicSize, crc_at - cursor - kWalFrameMagicSize) !=
        ReadLe32(wal, crc_at)) {
        *stop_reason = "frame_header_crc_mismatch";
        return false;
    }
    // In 64 bits, so no platform can wrap the declared frame size.
    const std::uint64_t total64 =
        static_cast<std::uint64_t>(header_size) + body_size + kWalFrameTrailerSize;
    if (total64 > kMaxWalFrameBytes)
        throw std::runtime_error("WAL frame exceeds its byte limit");
    // Ordinary replay uses the checked header's declared extent for its tail
    // rule. Group discovery checks that extent separately if the body fails.
    *reaches_end = total64 >= file_remaining.value_or(remaining);
    bool torn_trailer = false;
    if constexpr (!KeepReplay) {
        if (total64 > remaining && total64 - remaining < kWalFrameTrailerSize &&
            remaining == file_remaining.value_or(remaining)) {
            const auto trailer = cursor + header_size + body_size;
            auto checksum = Crc32(wal.data() + cursor + header_size, body_size);
            auto at = trailer;
            for (; at < wal.size() && wal[at] == static_cast<std::uint8_t>(checksum); ++at) checksum >>= 8U;
            torn_trailer = at == wal.size();
        }
    }
    if (total64 > remaining && !torn_trailer) {
        // A crash inside one mutation's append: the frame is torn and is
        // ignored as a whole, which is what makes mutations all-or-nothing.
        *stop_reason = "partial_frame_body";
        return false;
    }
    const auto total = static_cast<std::size_t>(total64);
    const std::size_t records_begin = cursor + header_size;
    const std::size_t records_end = records_begin + body_size;
    if (!torn_trailer && Crc32(wal.data() + records_begin, body_size) != ReadLe32(wal, records_end)) {
        *stop_reason = "frame_crc_mismatch";
        return false;
    }
    *intact = true;
    if (frame_flags != 0U &&
        !((frame_flags == kWalFrameGc && slots_enabled) ||
          (frame_flags == kWalFrameSharedDurability && shared_durability_enabled))) {
        *stop_reason = "frame_flags_unknown";
        return false;
    }
    if (record_count == 0U) {
        *stop_reason = "frame_empty";
        return false;
    }

    // TLV fields, covered by the header CRC.
    bool have_tag = false;
    bool have_schema = false;
    bool have_user = false;
    frame->user.reset();
    frame->group.reset();
    frame->message.reset();
    frame->write_tag.reset();
    frame->txn.reset();
    frame->gc = (frame_flags & kWalFrameGc) != 0U;
    frame->schema_version = 1;
    for (std::size_t at = cursor + kWalFrameFixedHeaderSize; at < crc_at;) {
        if (crc_at - at < kWalTlvHeaderSize) {
            *stop_reason = "tlv_out_of_frame";
            return false;
        }
        const std::uint16_t type = ReadLe16(wal, at);
        const std::uint16_t length = ReadLe16(wal, at + 2U);
        if (crc_at - at - kWalTlvHeaderSize < length) {
            *stop_reason = "tlv_out_of_frame";
            return false;
        }
        if (type == kWalTlvTag) {
            if (have_tag || length == 0U) {
                *stop_reason = have_tag ? "tlv_duplicate_tag" : "tlv_empty_tag";
                return false;
            }
            have_tag = true;
        } else if (type == kWalTlvSchema) {
            if (have_schema || length != 8U) {
                *stop_reason = "tlv_schema_invalid";
                return false;
            }
            have_schema = true;
            frame->schema_version = ReadLe64(wal, at + kWalTlvHeaderSize);
        } else if (type == kWalTlvUser) {
            if (!slots_enabled || have_user || length == 0U) {
                *stop_reason = !slots_enabled ? "tlv_user_without_slots" :
                    (have_user ? "tlv_duplicate_user" : "tlv_empty_user");
                return false;
            }
            have_user = true;
            if constexpr (KeepReplay)
                frame->user.emplace(reinterpret_cast<const char*>(wal.data() + at + kWalTlvHeaderSize), length);
        } else if (type == kWalTlvGroup) {
            if (!groups_enabled || frame->group) {
                *stop_reason = !groups_enabled ? "tlv_group_without_feature" : "tlv_duplicate_group";
                return false;
            }
            try {
                frame->group = ParseWalGroupRef(std::span(wal).subspan(at + kWalTlvHeaderSize, length));
            } catch (const std::invalid_argument&) {
                *stop_reason = "tlv_group_invalid";
                return false;
            }
        } else if (type == kWalTlvMessage) {
            // Channel length u8, the channel, then the payload.
            const std::size_t body = at + kWalTlvHeaderSize;
            if (!messages_enabled || frame->message || frame->gc || !ValidMessageValue(wal, body, length)) {
                *stop_reason = !messages_enabled ? "tlv_message_without_feature" :
                    (frame->message ? "tlv_duplicate_message" : "tlv_message_invalid");
                return false;
            }
            frame->message.emplace(body, length);
        } else if (type == kWalTlvWriteTag) {
            if (!write_tags_enabled || frame->write_tag || frame->gc || length > kMaxWriteTagBytes) {
                *stop_reason = !write_tags_enabled ? "tlv_write_tag_without_feature" :
                    (frame->write_tag ? "tlv_duplicate_write_tag" : "tlv_write_tag_invalid");
                return false;
            }
            frame->write_tag.emplace(at + kWalTlvHeaderSize, length);
        } else if (type == kWalTlvTxn) {
            if (!groups_enabled || frame->txn || frame->gc) {
                *stop_reason = !groups_enabled ? "tlv_txn_without_feature" :
                    (frame->txn ? "tlv_duplicate_txn" : "tlv_txn_invalid");
                return false;
            }
            try {
                (void)ParseCommitTxn(std::span(wal).subspan(at + kWalTlvHeaderSize, length));
            } catch (const std::invalid_argument&) {
                *stop_reason = "tlv_txn_invalid";
                return false;
            }
            frame->txn.emplace(at + kWalTlvHeaderSize, length);
        } else if (!may_skip_unknown) {
            *stop_reason = "tlv_unknown_type";
            return false;
        }
        at += kWalTlvHeaderSize + length;
    }
    if (frame_flags == kWalFrameSharedDurability && frame->group) {
        *stop_reason = "shared_durability_group_frame";
        return false;
    }

    // Records are laid out by the frame's schema version, which the table must
    // have reached.
    if (frame->schema_version == 0U || frame->schema_version > geometry.layout().schema().version) {
        *stop_reason = "frame_schema_version";
        return false;
    }
    FrameShape shape;
    if constexpr (KeepReplay) {
        const ChunkLayout& layout = geometry.LayoutAt(frame->schema_version);
        shape.payload_boundary = layout.payload_bytes();
        shape.block_count = layout.block_count();
        shape.vars_enabled = layout.has_var_columns();
    } else {
        const auto& block = discovery_schema->BlockAt(frame->schema_version);
        shape.payload_boundary = static_cast<std::size_t>(block.payload_bytes);
        shape.block_count = geometry.ChunkBlockCount();
        shape.vars_enabled = block.variable_columns != 0U;
    }
    shape.state_size = shape.payload_boundary + ChunkPresenceBitmapBytes(geometry);
    const std::size_t payload_boundary = shape.payload_boundary;
    const std::size_t state_size = shape.state_size;

    if constexpr (KeepReplay) {
        frame->ClearSpans();
        frame->var_ops.clear();
        frame->var_replace.reset();
        frame->chunk_columns.reset();
    }
    VarRecordOrder var_order;
    bool have_chunk_columns = false;
    // Checking a collection reset needs at most the two expected spans.
    [[maybe_unused]] std::array<PendingSpan, 2U> gc_spans{};
    [[maybe_unused]] std::size_t gc_span_count = 0U;
    std::size_t at = records_begin;
    for (std::uint32_t i = 0; i < record_count; ++i) {
        if (records_end - at < kWalRecordHeaderSize) {
            *stop_reason = "record_out_of_frame";
            return false;
        }
        const std::uint8_t type = wal[at];
        const std::uint32_t size = ReadLe32(wal, at + 1U);
        const std::size_t body_at = at + kWalRecordHeaderSize;
        if (records_end - body_at < size) {
            *stop_reason = "record_out_of_frame";
            return false;
        }
        if (type == kWalRecordSpan) {
            if (size <= kWalSpanOffsetSize) {
                *stop_reason = "record_span_empty";
                return false;
            }
            const std::size_t offset = ReadLe32(wal, body_at);
            const std::size_t data_size = size - kWalSpanOffsetSize;
            if (offset > state_size || data_size > state_size - offset) {
                *stop_reason = "record_out_of_range";
                return false;
            }
            if (!SpanShapeValid(offset, offset + data_size, payload_boundary, state_size)) {
                *stop_reason = "record_region_straddle";
                return false;
            }
            const PendingSpan span{offset, body_at + kWalSpanOffsetSize, data_size};
            if constexpr (KeepReplay) {
                frame->AddSpan(span);
            } else if (frame->gc) {
                if (gc_span_count < gc_spans.size()) gc_spans[gc_span_count] = span;
                ++gc_span_count;
            }
        } else if (
            type == kWalRecordVarPut || type == kWalRecordVarDel || type == kWalRecordVarReplace) {
            auto reason = ParseVarRecord<KeepReplay>(wal, type, body_at, size, shape, &var_order, frame);
            if (!reason.empty()) {
                *stop_reason = std::move(reason);
                return false;
            }
        } else if (type == kWalRecordChunkColumns) {
            if (have_chunk_columns || size > kMaxChunkColumnsSectionBytes || !geometry.has_chunk_column_history()) {
                *stop_reason = "record_chunk_columns_invalid";
                return false;
            }
            try {
                const auto& schema = [&]() -> const TableSchema& {
                    if constexpr (KeepReplay) return geometry.ChunkColumnsLayoutAt(frame->schema_version).schema();
                    else return discovery_schema->ChunkColumnsAt(frame->schema_version);
                }();
                if (schema.columns.empty()) throw std::invalid_argument("metadata schema is empty");
                const auto bytes = std::span(wal).subspan(body_at, size);
                [[maybe_unused]] const auto variable_bytes = ValidateChunkColumns(schema, bytes);
                if constexpr (KeepReplay)
                    frame->chunk_columns = std::make_shared<const ChunkColumnState>(ChunkColumnState{
                        .bytes = std::vector<std::uint8_t>(bytes.begin(), bytes.end()), .variable_bytes = variable_bytes});
            } catch (const std::invalid_argument&) {
                *stop_reason = "record_chunk_columns_invalid";
                return false;
            }
            have_chunk_columns = true;
        } else if (!may_skip_unknown) {
            *stop_reason = "record_unknown_type";
            return false;
        }
        at = body_at + size;
    }
    if (at != records_end) {
        *stop_reason = "frame_body_size_mismatch";
        return false;
    }
    if (frame->gc) {
        // A collection marker may only reset the complete state to empty.
        // Otherwise suppressing it in catch-up would hide a user mutation.
        const auto spans = [&]() -> std::span<const PendingSpan> {
            if constexpr (KeepReplay)
                return frame->Spans();
            else
                return gc_span_count == gc_spans.size() ? std::span<const PendingSpan>(gc_spans) : std::span<const PendingSpan>{};
        }();
        bool empty_reset = !have_tag && !have_chunk_columns && spans.size() == 2U && !var_order.last_key &&
            record_count == (shape.vars_enabled ? 3U : 2U) &&
            (shape.vars_enabled ? var_order.replacement_bytes == 0U : !var_order.replacement_bytes);
        if (empty_reset) {
            const auto& payload = spans[0];
            const auto& presence = spans[1];
            empty_reset = payload.offset == 0U && payload.size == payload_boundary &&
                presence.offset == payload_boundary && presence.size == state_size - payload_boundary;
            for (const auto& span : spans) {
                empty_reset = empty_reset && std::all_of(wal.data() + span.source,
                    wal.data() + span.source + span.size, [](std::uint8_t byte) { return byte == 0U; });
            }
        }
        if (!empty_reset) {
            *stop_reason = "frame_gc_invalid";
            return false;
        }
    }
    if constexpr (!KeepReplay) {
        if (torn_trailer) {
            *stop_reason = "partial_frame_trailer";
            return false;
        }
    }
    frame->revision = revision;
    frame->commit_time_ms = commit_time_ms;
    frame->size = total;
    frame->record_count = record_count;
    return true;
}

// A partial TLV area can contain arbitrary FRM2 bytes. Look for a
// preceding frame boundary independently of the later header:
// a complete TLV prefix and the original header CRC with the corrected length
// must lead to that exact later header. The body may itself be damaged.
[[nodiscard]] bool HasFrameAfterDamagedTlvLength(const std::vector<std::uint8_t>& wal, std::size_t at) {
    constexpr auto fixed = kWalFrameFixedHeaderSize;
    constexpr std::size_t length_at = 22U;
    const auto remaining = wal.size() - at;
    if (remaining < fixed + kWalFrameHeaderCrcSize + kWalFrameTrailerSize) return false;
    const auto body_size = ReadLe32(wal, at + 28U);
    if (body_size > remaining - fixed - kWalFrameHeaderCrcSize - kWalFrameTrailerSize) return false;
    const auto last = wal.size() - kWalFrameHeaderCrcSize - body_size - kWalFrameTrailerSize;
    const auto prefix_crc = Crc32(wal.data() + at + kWalFrameMagicSize, length_at - kWalFrameMagicSize);
    auto budget = remaining;
    const auto charge = [&](std::size_t bytes) {
        if (bytes > budget) throw std::runtime_error("WAL: damaged TLV candidate checks exceed byte budget");
        budget -= bytes;
    };
    for (auto end = at + fixed; end <= last;) {
        const auto body = end + kWalFrameHeaderCrcSize;
        const auto next = body + body_size + kWalFrameTrailerSize;
        if (wal.size() - next >= fixed + kWalFrameHeaderCrcSize &&
            std::memcmp(wal.data() + next, kWalFrameMagic, kWalFrameMagicSize) == 0) {
            const auto later_crc = next + fixed + ReadLe16(wal, next + length_at);
            if (later_crc <= wal.size() - kWalFrameHeaderCrcSize) {
                const auto length = end - at - fixed;
                if (length > std::numeric_limits<std::uint16_t>::max() || next - at > kMaxWalFrameBytes) return false;
                const auto later_bytes = later_crc - next - kWalFrameMagicSize;
                charge(later_bytes);
                if (Crc32(wal.data() + next + kWalFrameMagicSize, later_bytes) == ReadLe32(wal, later_crc)) {
                    const std::array corrected{static_cast<std::uint8_t>(length), static_cast<std::uint8_t>(length >> 8U)};
                    charge(end - at - length_at);
                    auto crc = Crc32Extend(prefix_crc, corrected.data(), corrected.size());
                    crc = Crc32Extend(crc, wal.data() + at + length_at + corrected.size(),
                        end - at - length_at - corrected.size());
                    if (crc == ReadLe32(wal, end)) return true;
                }
            }
        }
        if (last - end < kWalTlvHeaderSize) break;
        end += kWalTlvHeaderSize + ReadLe16(wal, end + 2U);
    }
    return false;
}

// Only surviving checksum bytes can corroborate a final partial header's
// extent. Binary TLV lengths alone can just as easily cover a later append.
[[nodiscard]] bool HasMatchingPartialHeaderChecksum(const wal_detail::FrameWindow& window) {
    const auto& wal = window.bytes;
    const auto start = window.offset;
    if (wal.size() - start < kWalFrameFixedHeaderSize) return false;
    const auto crc_at = start + kWalFrameFixedHeaderSize + ReadLe16(wal, start + 22U);
    if (crc_at >= wal.size() || wal.size() - crc_at >= kWalFrameHeaderCrcSize) return false;
    auto crc = Crc32(wal.data() + start + kWalFrameMagicSize, crc_at - start - kWalFrameMagicSize);
    for (auto at = crc_at; at < wal.size(); ++at) {
        if (wal[at] != static_cast<std::uint8_t>(crc)) return false;
        crc >>= 8U;
    }
    return true;
}

[[nodiscard]] bool HasFramingAfterDamagedBody(wal_detail::GroupReplaySource& source,
    const wal_detail::FrameWindow& window, std::size_t offset) {
    const auto& wal = window.bytes;
    const auto start = window.offset;
    const auto body = start + kWalFrameFixedHeaderSize + ReadLe16(wal, start + 22U) + kWalFrameHeaderCrcSize;
    const auto declared_bytes = body - start + ReadLe32(wal, start + 28U) + kWalFrameTrailerSize;
    const auto count = ReadLe32(wal, start + 24U);
    auto end = body;
    std::uint32_t records = 0U;
    for (; records < count && wal.size() - end >= kWalRecordHeaderSize; ++records) {
        const auto value = end + kWalRecordHeaderSize;
        const auto size = ReadLe32(wal, end + 1U);
        if (size > wal.size() - value) break;
        end = value + size;
    }
    if (count != 0U && records == count && wal.size() - end >= kWalFrameTrailerSize &&
        Crc32(wal.data() + body, end - body) == ReadLe32(wal, end)) {
        // The original body CRC establishes this boundary independently of
        // the declared body length, which can point inside the later frame.
        return source.HasLaterGroupFrameHeader(offset + (end - start) + kWalFrameTrailerSize - 1U);
    }
    // Record and inline value lengths both belong to the unchecked body.
    return (declared_bytes < source.Size() - offset && source.HasLaterGroupFrameHeader(offset + declared_bytes - 1U)) ||
        source.HasLaterCompleteFrame(offset + (body - start) - 1U);
}

// Applies a frame's value records the way spans apply: blindly, so a WAL
// replayed over a newer image (a crash between a checkpoint's image publish
// and its WAL removal) or over no image (empty-chunk collection) converges
// to the same state. VAR_PUT sets the value, VAR_DEL removes it if present,
// VAR_REPLACE replaces all of them. The invariants hold for the state after
// the last frame, which ReplayWal checks.
void ApplyFrameVars(
    const std::vector<std::uint8_t>& wal,
    ParsedFrame* frame,
    ChunkVars* vars) {
    if (frame->var_replace.has_value()) {
        *vars = std::move(*frame->var_replace);
        frame->var_replace.reset();
        return;
    }
    const auto value_of = [&wal](const PendingVar& op) {
        return std::span<const std::uint8_t>(wal.data() + op.source, op.length);
    };
    if (frame->var_ops.size() == 1U) {
        const auto& op = frame->var_ops.front();
        if (op.put) {
            vars->Assign(op.key, value_of(op));
        } else {
            (void)vars->Remove(op.key);
        }
        return;
    }
    // Many records: one pass over the chunk's values.
    std::vector<VarChange> changes;
    changes.reserve(frame->var_ops.size());
    for (const auto& op : frame->var_ops) {
        const auto value = value_of(op);
        changes.push_back(VarChange{
            .key = op.key,
            .value = op.put ? std::optional<std::vector<std::uint8_t>>(std::vector<std::uint8_t>(value.begin(), value.end()))
                            : std::nullopt,
        });
    }
    *vars = ChunkVars::Merge(*vars, changes);
}

// A crash while the file was created (its header is written in the first
// append) leaves a prefix of the header and, on filesystems that expose
// unwritten blocks, zeros after it. The prefix is compared outside the
// feature flags, which depend on the writer's build; the header CRC may be
// partly written; everything after must be zero.
[[nodiscard]] bool IsInterruptedCreation(
    const std::vector<std::uint8_t>& wal,
    const ChunkCoord& chunk_coord,
    const StoreId& store_id,
    std::uint8_t dims) {
    const auto expected = BuildWalHeader(chunk_coord, store_id,
        FeatureFlags{.incompat = kFeatureChunkModel}, dims);
    const auto header_size = expected.size();
    const auto compared_end = header_size - 4U;
    std::size_t matched = 0;
    while (matched < wal.size() && matched < compared_end &&
           ((matched >= 16U && matched < 28U) || wal[matched] == expected[matched])) {
        ++matched;
    }
    if (matched == compared_end) {
        // Everything but the CRC matched: whatever part of the CRC was
        // written, no frame can follow a header whose CRC never completed.
        matched = std::min(wal.size(), header_size);
    }
    return std::all_of(
        wal.begin() + static_cast<std::ptrdiff_t>(matched), wal.end(),
        [](std::uint8_t byte) { return byte == 0U; });
}

// Within a binary TLV a checked header alone is inconclusive. When checking
// complete frames, bound the work on overlapping candidates by the suffix.
[[nodiscard]] bool HasValidFrameAfter(
    const std::vector<std::uint8_t>& wal,
    std::size_t cursor, bool require_body) {
    auto budget = wal.size() - cursor - 1U;
    const auto charge = [&](std::size_t bytes) {
        if (!require_body) return;
        if (bytes > budget) throw std::runtime_error("WAL: damaged tail candidate checks exceed byte budget");
        budget -= bytes;
    };
    const auto required = kWalFrameFixedHeaderSize + kWalFrameHeaderCrcSize + (require_body ? kWalFrameTrailerSize : 0U);
    for (std::size_t at = cursor + 1U; wal.size() - at >= required; ++at) {
        if (std::memcmp(wal.data() + at, kWalFrameMagic, kWalFrameMagicSize) != 0) {
            continue;
        }
        charge(kWalFrameFixedHeaderSize);
        const auto header_size = kWalFrameFixedHeaderSize + ReadLe16(wal, at + 22U) + kWalFrameHeaderCrcSize;
        if (header_size > wal.size() - at) continue;
        charge(header_size - kWalFrameFixedHeaderSize);
        const auto crc_at = at + header_size - kWalFrameHeaderCrcSize;
        if (Crc32(wal.data() + at + kWalFrameMagicSize, crc_at - at - kWalFrameMagicSize) !=
            ReadLe32(wal, crc_at)) continue;
        if (!require_body) return true;
        const auto body_size = ReadLe32(wal, at + 28U);
        const auto total = static_cast<std::uint64_t>(header_size) + body_size + kWalFrameTrailerSize;
        if (total > wal.size() - at || total > kMaxWalFrameBytes) continue;
        charge(body_size + kWalFrameTrailerSize);
        const auto body = at + header_size;
        if (Crc32(wal.data() + body, body_size) == ReadLe32(wal, body + body_size)) return true;
    }
    return false;
}

// The message of a parsed frame, decoded from its TLV.
[[nodiscard]] std::optional<FeedMessage> FrameMessage(const std::vector<std::uint8_t>& bytes, const ParsedFrame& frame) {
    if (!frame.message) return std::nullopt;
    const auto [body, length] = *frame.message;
    const std::size_t channel = bytes[body];
    const auto* text = reinterpret_cast<const char*>(bytes.data() + body + 1U);
    return FeedMessage{.channel = std::string(text, channel), .payload = std::string(text + channel, length - 1U - channel)};
}

std::optional<std::string> FrameWriteTag(const std::vector<std::uint8_t>& bytes, const ParsedFrame& frame) {
    if (!frame.write_tag) return std::nullopt;
    const auto [offset, length] = *frame.write_tag;
    return std::string(reinterpret_cast<const char*>(bytes.data() + offset), length);
}

std::shared_ptr<const CommitTxn> FrameTxn(const std::vector<std::uint8_t>& bytes, const ParsedFrame& frame) {
    if (!frame.txn) return nullptr;
    const auto [offset, length] = *frame.txn;
    return std::make_shared<const CommitTxn>(ParseCommitTxn(std::span(bytes).subspan(offset, length)));
}

}  // namespace

bool wal_detail::HasFramingAfterPartialHeader(const FrameWindow& window) {
    return HasFrameAfterDamagedTlvLength(window.bytes, window.offset) ||
        (!HasMatchingPartialHeaderChecksum(window) && HasValidFrameAfter(window.bytes, window.offset, /*require_body=*/true));
}

CommitGroupWalSchema::CommitGroupWalSchema(const Geometry& geometry) : geometry_(geometry) {
    const auto& schema = geometry.layout().schema();
    const auto block_count = static_cast<std::uint64_t>(geometry.ChunkBlockCount());
    // Match ChunkLayout's separately rounded value and validity planes.
    const auto column_bytes = [&](const Column& column, std::uint32_t width) {
        return (block_count * width + 7U) / 8U + (column.nullable ? (block_count + 7U) / 8U : 0U);
    };
    BlockShape shape{geometry.ChunkPayloadBytes(), static_cast<std::size_t>(
        std::count_if(schema.columns.begin(), schema.columns.end(), [](const auto& column) {
            return !IsFixedWidth(column.type.kind);
        }))};
    const auto remove = [&](const Column& column) {
        const auto width = FixedWidthBits(column.type);
        if (width == 0U) --shape.variable_columns;
        else shape.payload_bytes -= column_bytes(column, width);
    };
    const auto add = [&](const Column& column) {
        const auto width = FixedWidthBits(column.type);
        if (width == 0U) ++shape.variable_columns;
        else shape.payload_bytes += column_bytes(column, width);
    };
    blocks_.resize(schema.history.size() + 1U);
    blocks_.back() = shape;
    for (auto step = schema.history.rbegin(); step != schema.history.rend(); ++step) {
        for (auto change = step->changes.rbegin(); change != step->changes.rend(); ++change) {
            switch (change->kind) {
                case SchemaChange::Kind::kAddColumn: remove(change->column); break;
                case SchemaChange::Kind::kDropColumn: add(change->column); break;
                case SchemaChange::Kind::kChangeType:
                case SchemaChange::Kind::kChangeAttributes:
                    remove(change->column);
                    add(change->previous);
                    break;
                default: break;  // Name, CHECK and other-domain changes keep the shape.
            }
        }
        blocks_[static_cast<std::size_t>(step->version - 2U)] = shape;
    }
}

const CommitGroupWalSchema::BlockShape& CommitGroupWalSchema::BlockAt(std::uint64_t version) const {
    const auto& shape = blocks_.at(static_cast<std::size_t>(version - 1U));
    if (shape.payload_bytes > geometry_.layout().payload_bytes_limit())
        throw std::invalid_argument("historical WAL chunk payload exceeds its byte limit");
    return shape;
}

const TableSchema& CommitGroupWalSchema::ChunkColumnsAt(std::uint64_t version) {
    if (chunk_columns_version_ != version) {
        const auto& current = geometry_.chunk_schema();
        // Row validation needs only the admitted columns and their IDs.
        if (version == current.version) {
            chunk_columns_ = TableSchema{.next_column_id = current.next_column_id, .columns = current.columns};
        } else {
            auto earlier = SchemaAtVersion(current, version);
            chunk_columns_ = TableSchema{.next_column_id = earlier.next_column_id, .columns = std::move(earlier.columns)};
        }
        chunk_columns_version_ = version;
    }
    return chunk_columns_;
}

bool IsInterruptedWalCreation(const std::vector<std::uint8_t>& bytes,
    const ChunkCoord& coord, const StoreId& table_id, std::uint8_t dims) {
    return IsInterruptedCreation(bytes, coord, table_id, dims);
}

namespace {

ParsedFrame ParseCapturedFrame(const std::vector<std::uint8_t>& bytes, const Geometry& geometry,
    FeatureFlags features, std::string_view error_prefix) {
    ParsedFrame frame;
    std::string reason;
    bool reaches_end = false;
    bool intact = false;
    if (!ParseFrame(bytes, 0U, geometry, MaySkipUnknownTypes(features),
                    (features.incompat & kFeatureFeedSlots) != 0U,
                    (features.incompat & kFeatureCommitGroups) != 0U,
                    (features.incompat & kFeatureMessages) != 0U,
                    (features.incompat & kFeatureWriteTags) != 0U,
                    (features.incompat & kFeatureSharedDurabilityLog) != 0U,
                    &frame, &reason, &reaches_end, &intact) ||
        frame.size != bytes.size()) {
        throw std::runtime_error(std::string(error_prefix) + reason);
    }
    return frame;
}

void ApplyCapturedFrame(const std::vector<std::uint8_t>& bytes, const Geometry& geometry, ParsedFrame& frame, ChunkState* state) {
    const auto& layout = geometry.LayoutAt(frame.schema_version);
    if (state->payload.size() != layout.payload_bytes() || state->presence_bitmap.size() != ChunkPresenceBitmapBytes(geometry)) {
        throw std::logic_error("captured feed state has another layout");
    }
    if (frame.gc && (ChunkPresent(state->presence_bitmap) ||
        ChunkColumnsPopulatedAt(geometry, frame.schema_version, state->chunk_columns.get()))) {
        throw std::runtime_error("invalid captured feed frame: frame_gc_present_state");
    }
    for (const auto& span : frame.Spans()) {
        const auto payload_end = state->payload.size();
        const auto first = std::min(span.offset, payload_end);
        const auto last = std::min(span.offset + span.size, payload_end);
        std::copy_n(bytes.data() + span.source, last - first, state->payload.data() + first);
        if (span.offset + span.size > payload_end) {
            const auto presence_first = std::max(span.offset, payload_end);
            std::copy_n(bytes.data() + span.source + presence_first - span.offset,
                        span.offset + span.size - presence_first,
                        state->presence_bitmap.data() + presence_first - payload_end);
        }
    }
    ApplyFrameVars(bytes, &frame, &state->vars);
    if (frame.chunk_columns) state->chunk_columns = std::move(frame.chunk_columns);
    else if (!state->written) {
        if (geometry.has_chunk_column_history()) {
            const auto& chunks = geometry.ChunkColumnsLayoutAt(frame.schema_version).schema();
            if (std::any_of(chunks.columns.begin(), chunks.columns.end(), [](const Column& column) {
                    return column.required && !column.has_default;
                })) throw std::runtime_error("captured feed frame omits REQUIRED chunk columns");
        }
        state->chunk_columns = DefaultChunkColumnsAt(geometry, frame.schema_version);
    }
    layout.RequireValidVars(state->vars, state->presence_bitmap);
    if (state->vars.encoded_size() > kVarMaxChunkBytesLimit ||
        (state->chunk_columns && state->chunk_columns->variable_bytes > kVarMaxChunkBytesLimit - state->vars.encoded_size()))
        throw std::runtime_error("captured feed frame exceeds the combined variable-byte limit");
    state->version = frame.revision;
    state->commit_time_ms = frame.commit_time_ms;
    state->written = true;
}

}  // namespace

FeedFrameInfo ReplayFeedFrame(
    const std::vector<std::uint8_t>& bytes, const Geometry& geometry, ChunkState* state, FeatureFlags features) {
    auto frame = ParseCapturedFrame(bytes, geometry, features, "invalid captured feed frame: ");
    if (frame.group) throw std::runtime_error("captured feed group requires directory admission");
    ApplyCapturedFrame(bytes, geometry, frame, state);
    return {frame.revision, frame.commit_time_ms, frame.schema_version, std::move(frame.user), frame.gc,
        FrameMessage(bytes, frame), FrameWriteTag(bytes, frame), FrameTxn(bytes, frame)};
}

FeedFrameInfo InspectFeedFrame(
    const std::vector<std::uint8_t>& bytes, const Geometry& geometry, FeatureFlags features) {
    auto frame = ParseCapturedFrame(bytes, geometry, features, "invalid feed archive frame: ");
    if (frame.group) throw std::runtime_error("WAL group frame requires directory admission");
    return {frame.revision, frame.commit_time_ms, frame.schema_version, std::move(frame.user), frame.gc,
        FrameMessage(bytes, frame), FrameWriteTag(bytes, frame), FrameTxn(bytes, frame)};
}

void wal_detail::ReplayPrefixFrame(const std::vector<std::uint8_t>& bytes, const Geometry& geometry,
    FeatureFlags features, ChunkState& state, const std::function<bool(std::uint64_t, std::uint64_t, std::uint64_t,
        const std::optional<WalGroupRef>&)>& prepare) {
    auto frame = ParseCapturedFrame(bytes, geometry, features, "invalid WAL prefix frame: ");
    if (prepare(frame.revision, frame.commit_time_ms, frame.schema_version, frame.group))
        ApplyCapturedFrame(bytes, geometry, frame, &state);
}

CommitGroupWalScan wal_detail::ScanCommitGroupWalFromSource(GroupReplaySource& source, CommitGroupWalSchema& schema,
    const ChunkCoord& coord, const StoreId& table_id, FeatureFlags features,
    const CommitGroupWalFrameVisitor& visit, const CheckedWalFrameVisitor& visit_checked,
    const CommitGroupWalBoundaryVisitor& visit_boundary) {
    const auto& geometry = schema.geometry();
    const auto& header = source.Header();
    const auto header_bytes = ChunkWalHeaderBytes(geometry.dims());
    crypto::Sha256 prefix;
    if (header.size() >= 10U && ReadLe16(header, 8U) == 1U)
        throw EarlierDevelopmentFormatError();
    try {
        ValidateWalHeader(header, coord, table_id, features, geometry.dims());
    } catch (const std::runtime_error&) {
        // A complete checked header with invalid context is damage, even if
        // its remaining bytes look like an interrupted first append.
        const auto crc_at = header_bytes - 4U;
        if ((header.size() == header_bytes && Crc32(header.data(), crc_at) == ReadLe32(header, crc_at)) ||
            !IsInterruptedCreation(header, coord, table_id, geometry.dims()) || !source.AllZeroAfterHeader()) throw;
        return {CommitGroupWalEnd::kInterruptedCreation, 0U, prefix.Finish()};
    }
    prefix.Update(std::span(header).first(header_bytes));
    if (visit_boundary) visit_boundary(header_bytes, prefix);

    const FeatureFlags file_features{
        .incompat = ReadLe32(header, 16U),
        .ro_compat = ReadLe32(header, 20U),
        .compat = ReadLe32(header, 24U),
    };
    const bool may_skip_unknown = MaySkipUnknownTypes(UnionFeatures(file_features, features));
    auto offset = header_bytes;
    std::uint64_t previous_revision = 0U;
    std::uint64_t previous_schema = 0U;
    ParsedFrame frame;
    while (offset < source.Size()) {
        const auto window = source.Frame(offset);
        std::string reason;
        bool reaches_end = false;
        bool intact = false;
        if (!ParseFrame<false>(window.bytes, window.offset, geometry, may_skip_unknown,
                (features.incompat & kFeatureFeedSlots) != 0U, (features.incompat & kFeatureCommitGroups) != 0U,
                (features.incompat & kFeatureMessages) != 0U, (features.incompat & kFeatureWriteTags) != 0U,
                (features.incompat & kFeatureSharedDurabilityLog) != 0U,
                &frame, &reason, &reaches_end, &intact,
                source.Size() - offset, &schema)) {
            if (reason == "partial_frame_trailer")
                return {CommitGroupWalEnd::kCrashTail, offset, prefix.Finish()};
            if (!intact) {
                if (reason == "frame_crc_mismatch" || reason == "partial_frame_body") {
                    if (!HasFramingAfterDamagedBody(source, window, offset))
                        return {CommitGroupWalEnd::kCrashTail, offset, prefix.Finish()};
                } else if (reason == "partial_frame_header" || reason == "frame_header_crc_mismatch") {
                    const bool later = reason == "frame_header_crc_mismatch"
                        ? source.HasLaterGroupFrameHeader(offset)
                        : HasFramingAfterPartialHeader(window);
                    if (!later)
                        return {CommitGroupWalEnd::kCrashTail, offset, prefix.Finish()};
                } else if (reaches_end || !source.HasLaterGroupFrameHeader(offset)) {
                    return {CommitGroupWalEnd::kCrashTail, offset, prefix.Finish()};
                }
            }
            throw std::runtime_error("commit group WAL frame at offset " + std::to_string(offset) + ": " + reason);
        }
        if (frame.revision <= previous_revision)
            throw std::runtime_error("commit group WAL frame at offset " + std::to_string(offset) + ": frame_revision_order");
        if (frame.schema_version < previous_schema)
            throw std::runtime_error("commit group WAL frame at offset " + std::to_string(offset) + ": frame_schema_version_order");
        previous_revision = frame.revision;
        previous_schema = frame.schema_version;
        const auto raw = std::span(window.bytes).subspan(window.offset, frame.size);
        prefix.Update(raw);
        if (visit_checked)
            visit_checked(offset, frame.revision, ReadLe16(window.bytes, window.offset + 20U), frame.schema_version);
        if (frame.group) {
            visit({.table_epoch = table_id, .coord = coord, .dims = geometry.dims(), .group = *frame.group,
                .revision = frame.revision, .commit_time_ms = frame.commit_time_ms, .schema_version = frame.schema_version,
                .offset = offset, .bytes = frame.size, .sha256 = crypto::Sha256Of(raw)});
        }
        offset += frame.size;
        if (visit_boundary) visit_boundary(offset, prefix);
    }
    return {CommitGroupWalEnd::kComplete, offset, prefix.Finish()};
}

void ValidateCommitGroupWalMember(const CommitGroupDecision& decision, const CommitGroupWalFrame& frame) {
    if (frame.group.id != decision.id || frame.group.member_count != decision.members.size() ||
        frame.group.member_ordinal >= decision.members.size())
        throw std::runtime_error("commit group WAL reference differs from decision");
    ValidateCommitGroupWalMember(decision.members[static_cast<std::size_t>(frame.group.member_ordinal)], frame);
}

void ValidateCommitGroupWalMember(const CommitGroupMember& member, const CommitGroupWalFrame& frame) {
    if (const auto* reason = CommitGroupWalMemberMismatch(member, frame)) throw std::runtime_error(reason);
}

const char* CommitGroupWalMemberMismatch(const CommitGroupMember& member, const CommitGroupWalFrame& frame) noexcept {
    if (member.kind != CommitGroupMemberKind::kChanged || frame.table_epoch != member.table_epoch ||
        frame.dims != member.dims || frame.coord != member.coord)
        return "commit group WAL member context differs from decision";
    if (frame.revision != member.revision || frame.commit_time_ms != member.commit_time_ms ||
        frame.schema_version != member.schema_version || frame.offset != member.frame_offset ||
        frame.bytes != member.frame_bytes || frame.sha256 != member.frame_sha256)
        return "commit group WAL member identity or exact frame differs from decision";
    return nullptr;
}

WalReplayResult wal_detail::ReplayFromSource(
    ReplaySource& source,
    const Geometry& geometry,
    const ChunkCoord& chunk_coord,
    const StoreId& store_id,
    const FeatureFlags& store_features,
    std::uint64_t base_revision,
    std::uint64_t base_schema_version,
    std::vector<std::uint8_t>* payload,
    std::vector<std::uint8_t>* presence_bitmap,
    ChunkVars* vars,
    std::vector<WalFrameBoundary>* boundaries,
    std::shared_ptr<const ChunkColumnState>* chunk_columns,
    std::optional<std::uint64_t> base_commit_time_ms, std::optional<WalKnownIdentity> retained_identity) {
    const auto& wal_bytes = source.Header();
    WalReplayResult result;
    if (boundaries != nullptr) boundaries->clear();
    if (payload == nullptr || presence_bitmap == nullptr) {
        throw std::invalid_argument("chunk state outputs must not be null");
    }
    ChunkVars discarded_vars;
    if (vars == nullptr) {
        vars = &discarded_vars;
    }
    std::shared_ptr<const ChunkColumnState> discarded_chunk_columns;
    if (chunk_columns == nullptr) chunk_columns = &discarded_chunk_columns;

    if (wal_bytes.size() >= 10U && ReadLe16(wal_bytes, 8U) == 1U) {
        throw EarlierDevelopmentFormatError();
    }
    const auto header_size = ChunkWalHeaderBytes(geometry.dims());
    std::string header_error;
    if (wal_bytes.size() < header_size) {
        header_error = "WAL file too small";
    } else {
        try {
            ValidateWalHeader(wal_bytes, chunk_coord, store_id, store_features, geometry.dims());
        } catch (const std::exception& e) {
            header_error = e.what();
        }
    }
    if (!header_error.empty()) {
        // Nothing applies; the state still ends at the current version.
        BringToCurrentSchema(geometry, base_schema_version, *presence_bitmap, payload, vars);
        BringChunkColumnsToSchema(geometry, base_schema_version, geometry.chunk_schema().version, chunk_columns);
        if (IsInterruptedCreation(wal_bytes, chunk_coord, store_id, geometry.dims()) && source.AllZeroAfterHeader()) {
            result.torn_creation = true;
            result.stop_reason = "torn_creation";
        } else {
            result.stop_reason = "invalid_header: " + header_error;
        }
        return result;
    }
    result.replayable = true;
    const FeatureFlags file_features{
        .incompat = ReadLe32(wal_bytes, 16U),
        .ro_compat = ReadLe32(wal_bytes, 20U),
        .compat = ReadLe32(wal_bytes, 24U),
    };
    const bool may_skip_unknown = MaySkipUnknownTypes(UnionFeatures(file_features, store_features));
    const std::uint64_t current_version = geometry.layout().schema().version;
    if (base_schema_version > current_version) {
        throw std::invalid_argument("chunk state is of a schema version the table does not have");
    }
    // The state and the schema version it is laid out by; 0 is the empty
    // state of no image, which takes the version of the first frame applied.
    std::uint64_t state_version = base_schema_version;
    std::vector<std::uint8_t> state;
    const auto set_state = [&](const std::vector<std::uint8_t>& state_payload, const std::vector<std::uint8_t>& presence) {
        state = state_payload;
        state.insert(state.end(), presence.begin(), presence.end());
    };
    // Moves the state to a later version (or gives the empty state one).
    const auto move_state_to = [&](std::uint64_t version) {
        const ChunkLayout& to = geometry.LayoutAt(version);
        if (state_version == 0U) {
            set_state(std::vector<std::uint8_t>(to.payload_bytes(), 0U), *presence_bitmap);
        } else {
            const ChunkLayout& from = geometry.LayoutAt(state_version);
            std::vector<std::uint8_t> state_payload(state.begin(), state.begin() + static_cast<std::ptrdiff_t>(from.payload_bytes()));
            const std::vector<std::uint8_t> presence(state.begin() + static_cast<std::ptrdiff_t>(from.payload_bytes()), state.end());
            // One version at a time: each step converts as it recorded.
            for (std::uint64_t step = state_version + 1U; step <= version; ++step) {
                TranslateChunk(geometry.LayoutAt(step - 1U), geometry.LayoutAt(step), presence, &state_payload, vars);
            }
            set_state(state_payload, presence);
        }
        BringChunkColumnsToSchema(geometry, state_version, version, chunk_columns);
        state_version = version;
    };
    if (state_version != 0U) {
        if (payload->size() != geometry.LayoutAt(state_version).payload_bytes() ||
            presence_bitmap->size() != ChunkPresenceBitmapBytes(geometry)) {
            throw std::invalid_argument("chunk state size does not match its schema version");
        }
        set_state(*payload, *presence_bitmap);
    }

    // Every committed state keeps the value invariants; the first state that
    // does not is damage, even when a later frame would hide it.
    const auto byte_problem = [&]() -> std::string {
        if (vars->encoded_size() > kVarMaxChunkBytesLimit)
            return "values take " + std::to_string(vars->encoded_size()) + " bytes, more than " +
                   std::to_string(kVarMaxChunkBytesLimit);
        if (*chunk_columns && (*chunk_columns)->variable_bytes > kVarMaxChunkBytesLimit - vars->encoded_size())
            return "block and chunk values exceed the combined variable-byte limit";
        return {};
    };
    // Every value of the state.
    const auto vars_problem_of = [&](const ChunkLayout& layout, std::span<const std::uint8_t> presence) -> std::string {
        if (auto problem = byte_problem(); !problem.empty()) return problem;
        try {
            layout.RequireValidVarsView(*vars, presence);
        } catch (const std::invalid_argument& e) {
            return e.what();
        }
        return {};
    };
    // What one frame changed: the byte totals, the values it wrote and the
    // blocks its spans left absent, so a frame costs what it wrote rather
    // than the whole chunk's values.
    const auto frame_vars_problem = [&](const ChunkLayout& layout, std::span<const std::uint8_t> presence,
                                        const ParsedFrame& changed, const std::vector<std::uint8_t>& changed_bytes) -> std::string {
        if (auto problem = byte_problem(); !problem.empty()) return problem;
        if (vars->empty()) return {};
        ChunkVars written;
        for (const auto& op : changed.var_ops) {
            if (op.put) written.Assign(op.key, std::span<const std::uint8_t>(changed_bytes.data() + op.source, op.length));
        }
        try {
            layout.RequireValidVarsView(written, presence);
        } catch (const std::invalid_argument& e) {
            return e.what();
        }
        const auto payload_bytes = layout.payload_bytes();
        for (const auto& span : changed.Spans()) {
            for (auto at = std::max(span.offset, payload_bytes); at < span.offset + span.size; ++at) {
                const auto byte = presence[at - payload_bytes];
                for (std::uint32_t bit = 0; bit < 8U; ++bit) {
                    const auto block = static_cast<std::uint32_t>((at - payload_bytes) * 8U + bit);
                    if (((byte >> bit) & 1U) != 0U || block >= layout.block_count()) continue;
                    for (const auto& column : layout.schema().columns) {
                        if (layout.VarColumn(column.id) != nullptr && vars->Find({column.id, block}))
                            return "column " + std::to_string(column.id) + " block " + std::to_string(block) +
                                   ": a value of an absent block";
                    }
                }
            }
        }
        return {};
    };

    std::size_t cursor = header_size;
    ParsedFrame frame;
    std::uint64_t previous_revision = 0;
    while (cursor < source.Size()) {
        const auto window = source.Frame(cursor);
        const auto& frame_bytes = window.bytes;
        std::string stop_reason;
        bool reaches_end = false;
        bool intact = false;
        bool parsed =
            ParseFrame(frame_bytes, window.offset, geometry, may_skip_unknown,
                       (store_features.incompat & kFeatureFeedSlots) != 0U,
                       (store_features.incompat & kFeatureCommitGroups) != 0U,
                       (store_features.incompat & kFeatureMessages) != 0U,
                       (store_features.incompat & kFeatureWriteTags) != 0U,
                       (store_features.incompat & kFeatureSharedDurabilityLog) != 0U,
                       &frame, &stop_reason, &reaches_end, &intact, source.Size() - cursor);
        if (parsed && frame.group) {
            parsed = false;
            stop_reason = "frame_group_unresolved";
        }
        // Every mutation reserves a higher revision than the one before it
        // (under the chunk lock), so a frame that does not is damage.
        if (parsed && frame.revision <= previous_revision) {
            parsed = false;
            stop_reason = "frame_revision_order";
            reaches_end = frame.size >= source.Size() - cursor;
        }
        if (!parsed) {
            result.tail_truncated_or_corrupt = true;
            result.stop_reason = stop_reason;
            // A whole, checksum-valid frame was written completely, so its
            // failure is damage (a writer bug, or a file from elsewhere) even
            // as the last frame; trimming it would drop a mutation silently.
            result.stopped_at_crash_tail = !intact && (stop_reason == "partial_frame_header"
                ? !HasFramingAfterPartialHeader(window)
                : reaches_end || !source.HasLaterFrameHeader(cursor));
            break;
        }
        previous_revision = frame.revision;
        if (frame.revision == base_revision && base_commit_time_ms &&
            frame.commit_time_ms != *base_commit_time_ms) {
            result.tail_truncated_or_corrupt = true;
            result.stop_reason = "frame_base_commit_time_mismatch";
            result.stopped_at_crash_tail = false;
            break;
        }
        if (retained_identity && frame.revision == retained_identity->revision &&
            frame.commit_time_ms != retained_identity->commit_time_ms) {
            result.tail_truncated_or_corrupt = true;
            result.stop_reason = "frame_retained_commit_time_mismatch";
            result.stopped_at_crash_tail = false;
            break;
        }
        if (frame.revision <= base_revision) {
            result.skipped_frames += 1;
            cursor += frame.size;
            if (boundaries != nullptr) boundaries->push_back({frame.revision, cursor});
            continue;
        }
        // Schema versions only grow: a frame written after the state it
        // follows is of that state's version or a later one.
        if (frame.schema_version < state_version) {
            result.tail_truncated_or_corrupt = true;
            result.stop_reason = "frame_schema_version_order";
            result.stopped_at_crash_tail = false;
            break;
        }
        // A schema step converts the values, which are then checked whole.
        const bool moved = frame.schema_version != state_version;
        if (moved) {
            move_state_to(frame.schema_version);
        }
        if (frame.gc && (std::any_of(
                state.begin() + static_cast<std::ptrdiff_t>(geometry.LayoutAt(state_version).payload_bytes()),
                state.end(), [](std::uint8_t byte) { return byte != 0U; }) ||
                ChunkColumnsPopulatedAt(geometry, state_version, chunk_columns->get()))) {
            result.tail_truncated_or_corrupt = true;
            result.stop_reason = "frame_gc_present_state";
            result.stopped_at_crash_tail = false;
            break;
        }
        if (frame.chunk_columns) *chunk_columns = std::move(frame.chunk_columns);
        else if (base_revision == 0U && result.applied_frames == 0U) {
            if (geometry.has_chunk_column_history()) {
                const auto& chunks = geometry.ChunkColumnsLayoutAt(frame.schema_version).schema();
                if (std::any_of(chunks.columns.begin(), chunks.columns.end(), [](const Column& column) {
                        return column.required && !column.has_default;
                    })) {
                    result.tail_truncated_or_corrupt = true;
                    result.stop_reason = "record_chunk_columns_required";
                    break;
                }
            }
            *chunk_columns = DefaultChunkColumnsAt(geometry, frame.schema_version);
        }
        const bool replaced = frame.var_replace.has_value();
        if (!frame.var_ops.empty() || frame.var_replace.has_value()) {
            ApplyFrameVars(frame_bytes, &frame, vars);
        }
        for (const auto& span : frame.Spans()) {
            std::copy(
                frame_bytes.data() + span.source,
                frame_bytes.data() + span.source + span.size,
                state.begin() + static_cast<std::ptrdiff_t>(span.offset));
        }
        // Checked after every frame, as feed replay does: what the frame
        // changed, or the whole state after a new set of values or a schema
        // step.
        if (result.vars_problem.empty()) {
            const auto& layout = geometry.LayoutAt(state_version);
            const auto presence = std::span<const std::uint8_t>(state).subspan(layout.payload_bytes());
            result.vars_problem = replaced || moved ? vars_problem_of(layout, presence)
                                                    : frame_vars_problem(layout, presence, frame, frame_bytes);
        }
        result.applied_records += frame.record_count;
        result.applied_frames += 1;
        result.revision = frame.revision;
        result.commit_time_ms = frame.commit_time_ms;
        cursor += frame.size;
        if (boundaries != nullptr) boundaries->push_back({frame.revision, cursor});
    }
    result.valid_end = cursor;

    if (state_version != current_version) {
        move_state_to(current_version);
    }
    SplitChunkStateBytes(geometry, state, payload, presence_bitmap);
    // Replay ends in a committed state, which keeps the invariants too.
    if (result.vars_problem.empty()) result.vars_problem = vars_problem_of(geometry.layout(), *presence_bitmap);
    return result;
}

WalReplayResult ReplayWal(const std::vector<std::uint8_t>& bytes, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, const FeatureFlags& features,
    std::uint64_t base_revision, std::uint64_t base_schema_version,
    std::vector<std::uint8_t>* payload, std::vector<std::uint8_t>* presence, ChunkVars* vars,
    std::vector<WalFrameBoundary>* boundaries, std::shared_ptr<const ChunkColumnState>* chunk_columns) {
    return ReplayWal(bytes, geometry, coord, table_id, features, base_revision, base_schema_version,
        payload, presence, vars, boundaries, chunk_columns, {});
}

WalReplayResult ReplayWal(const std::vector<std::uint8_t>& bytes, const Geometry& geometry,
    const ChunkCoord& coord, const StoreId& table_id, const FeatureFlags& features,
    std::uint64_t base_revision, std::uint64_t base_schema_version,
    std::vector<std::uint8_t>* payload, std::vector<std::uint8_t>* presence, ChunkVars* vars,
    std::vector<WalFrameBoundary>* boundaries, std::shared_ptr<const ChunkColumnState>* chunk_columns,
    std::optional<std::uint64_t> base_commit_time_ms, std::optional<WalKnownIdentity> retained_identity) {
    class MemorySource final : public wal_detail::ReplaySource {
      public:
        explicit MemorySource(const std::vector<std::uint8_t>& value) : bytes_(value) {}
        std::size_t Size() const override { return bytes_.size(); }
        const std::vector<std::uint8_t>& Header() const override { return bytes_; }
        wal_detail::FrameWindow Frame(std::size_t position) override { return {bytes_, position}; }
        bool AllZeroAfterHeader() override { return true; }
        bool HasLaterFrameHeader(std::size_t position) override {
            return HasValidFrameAfter(bytes_, position, /*require_body=*/false);
        }
      private:
        const std::vector<std::uint8_t>& bytes_;
    } source(bytes);
    return wal_detail::ReplayFromSource(source, geometry, coord, table_id, features,
        base_revision, base_schema_version, payload, presence, vars, boundaries, chunk_columns, base_commit_time_ms, retained_identity);
}

}  // namespace chunkdb
