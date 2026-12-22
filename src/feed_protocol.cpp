#include "feed_protocol.hpp"
#include "chunkdb/migration_health.hpp"
#include "chunkdb/protocol.hpp"
#include "store_manifest.hpp"
#include "commit_txn.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunk_store_internal.hpp"
#include "typed_chunk_form.hpp"
#include "sectioned_chunk_form.hpp"
#include <algorithm>
#include <charconv>
#include <stdexcept>
#include <tuple>
#include <limits>
#include <type_traits>
namespace chunkdb {
namespace {
void ValidateDims(std::uint8_t dims) {
    if (dims != 2U && dims != 3U) throw std::logic_error("feed entry has invalid dimensions");
}
void ValidateArea(std::uint8_t dims, std::span<const FeedArea> areas) {
    ValidateDims(dims);
    for (const auto& area : areas) {
        if (area.dims != dims || (dims == 2U && (area.first.z != 0 || area.last.z != 0)))
            throw std::invalid_argument("feed area dimensions differ from entry");
        if (area.first.x > area.last.x || area.first.y > area.last.y ||
            (dims == 3U && area.first.z > area.last.z)) throw std::invalid_argument("feed area is reversed");
    }
}
bool InArea(ChunkCoord coord, std::uint8_t dims, std::span<const FeedArea> areas) {
    return areas.empty() || std::any_of(areas.begin(), areas.end(), [&](const FeedArea& area) {
        return coord.x >= area.first.x && coord.x <= area.last.x &&
            coord.y >= area.first.y && coord.y <= area.last.y &&
            (dims != 3U || (coord.z >= area.first.z && coord.z <= area.last.z));
    });
}
void ValidateCoord(ChunkCoord coord, std::uint8_t dims) {
    if (dims == 2U && coord.z != 0) throw std::logic_error("feed entry has an inactive chunk coordinate");
}

template <class Integer>
void Number(std::string& out, char prefix, Integer value) {
    static_assert(sizeof(Integer) <= sizeof(std::uint64_t));
    // A prefix, every decimal digit of int64/uint64, and the terminator.
    char bytes[32];
    if constexpr (std::is_unsigned_v<Integer>) {
        if (prefix == ':' && value > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) prefix = '(';
    }
    bytes[0] = prefix;
    const auto result = std::to_chars(bytes + 1, bytes + sizeof(bytes) - 2U, value);
    *result.ptr = '\r';
    *(result.ptr + 1) = '\n';
    out.append(bytes, static_cast<std::size_t>(result.ptr - bytes) + 2U);
}
void Value(std::string& out, const ColumnValue& value) {
    const auto* bits = std::get_if<BitsValue>(&value);
    if (bits == nullptr) { Protocol::AppendValue(out, value); return; }
    const auto& digits = bits->digits;
    if (digits.empty() || digits.size() > 65535U || digits.find_first_not_of("01") != std::string::npos)
        throw std::invalid_argument("invalid bits value");
    const auto size = (digits.size() + 7U) / 8U;
    Number(out, '$', size);
    const auto offset = out.size();
    out.resize(offset + size + 2U);
    for (std::size_t byte = 0U; byte < size; ++byte) {
        unsigned packed = 0U;
        const auto at = byte * 8U;
        if (digits.size() - at >= 8U) {
            // A full byte has no tail check per bit and can be unrolled.
            for (std::size_t bit = 0U; bit < 8U; ++bit)
                packed |= static_cast<unsigned>(digits[at + bit] == '1') << bit;
        } else {
            for (std::size_t bit = 0U; bit < digits.size() - at; ++bit)
                packed |= static_cast<unsigned>(digits[at + bit] == '1') << bit;
        }
        out[offset + byte] = static_cast<char>(packed);
    }
    out[offset + size] = '\r';
    out[offset + size + 1U] = '\n';
}
struct EncodedRange {
    std::size_t offset = 0U;
    std::size_t size = 0U;
    void Begin(const std::string& out) { offset = out.size(); }
    void End(const std::string& out) { size = out.size() - offset; }
    void Append(std::string& out) const {
        // Offsets survive growth. basic_string self-append also handles aliasing
        // when this append reallocates; the earlier range remains unchanged.
        out.append(out, offset, size);
    }
};
struct RowEncoding {
    const std::vector<ColumnValue>* previous = nullptr;
    EncodedRange range;
    void Append(std::string& out, const std::optional<std::vector<ColumnValue>>& row) {
        if (!row) { Protocol::AppendNull(out); return; }
        if (previous != nullptr && SameFeedValues(*previous, *row)) { range.Append(out); return; }
        range.Begin(out);
        Number(out, '*', row->size());
        for (const auto& value : *row) Value(out, value);
        range.End(out);
        previous = &*row;
    }
};
struct CoordinateEncoding {
    bool present = false;
    std::optional<std::int64_t> absolute;
    std::int64_t chunk = 0;
    std::uint32_t local = 0;
    EncodedRange range;
    void Append(std::string& out, std::optional<std::int64_t> next_absolute,
                std::int64_t next_chunk, std::uint32_t next_local) {
        if (present && absolute == next_absolute &&
            (absolute || (chunk == next_chunk && local == next_local))) { range.Append(out); return; }
        range.Begin(out);
        if (next_absolute) Number(out, ':', *next_absolute);
        else {
            out += "*2\r\n";
            Number(out, ':', next_chunk);
            Number(out, ':', next_local);
        }
        range.End(out);
        present = true; absolute = next_absolute; chunk = next_chunk; local = next_local;
    }
};
}
namespace {
// The trailing elements of a change or chunks push. The messages,
// [[channel, payload], ...], are present when the commit published one or
// changed several tables; the tables follow only in the second case.
void AppendTrailer(std::string& out, const FeedEntry& entry) {
    if (entry.messages.empty() && !entry.txn) return;
    Protocol::AppendArrayHeader(out, entry.messages.size());
    for (const auto& message : entry.messages) {
        Protocol::AppendArrayHeader(out, 2U);
        Protocol::AppendBulk(out, message.channel);
        Protocol::AppendBulk(out, message.payload);
    }
    if (entry.txn) AppendCommitTxnTables(out, *entry.txn);
}
// Elements a push has beyond the fixed ones.
std::size_t TrailerElements(const FeedEntry& entry) noexcept {
    return entry.txn ? 2U : entry.messages.empty() ? 0U : 1U;
}
void AppendTxnId(std::string& out, const std::shared_ptr<const CommitTxn>& txn) {
    if (txn) Number(out, ':', txn->id); else Protocol::AppendNull(out);
}
[[nodiscard]] std::pair<std::size_t, std::size_t> SectionOf(
    const ChunkLayout& layout,
    const ChunkLayout::FixedColumn& fixed) {
    const auto& all = layout.fixed_columns();
    const auto next = std::find_if(all.begin(), all.end(), [&fixed](const ChunkLayout::FixedColumn& other) {
        return other.values > fixed.values;
    });
    const std::size_t end = next == all.end() ? layout.payload_bytes() : next->values;
    return {fixed.values, end - fixed.values};
}

}
std::string EncodeChunkForm(
    const ChunkLayout& layout,
    std::uint64_t version,
    const std::vector<std::uint8_t>& payload,
    const std::vector<std::uint8_t>& presence,
    const ChunkVars& vars,
    const std::vector<std::size_t>& columns) {
    const auto little = [](std::string& out, std::uint64_t value, std::size_t bytes) {
        for (std::size_t i = 0U; i < bytes; ++i) out.push_back(static_cast<char>((value >> (8U * i)) & 0xffU));
    };
    const auto bytes_of = [](std::span<const std::uint8_t> data, std::size_t offset, std::size_t size) {
        return std::string_view(reinterpret_cast<const char*>(data.data()) + offset, size);
    };
    std::string form;
    little(form, version, 8);
    little(form, layout.schema().version, 8);
    form += bytes_of(presence, 0, presence.size());
    if (columns.empty()) {
        form += bytes_of(payload, 0, payload.size());
        form += bytes_of(vars.Encode(), 0, vars.Encode().size());
        return form;
    }
    std::vector<std::uint32_t> var_ids;
    for (const std::size_t index : columns) {
        if (const auto* fixed = layout.FixedColumnAt(index); fixed != nullptr) {
            const auto [offset, size] = SectionOf(layout, *fixed);
            form += bytes_of(payload, offset, size);
        } else {
            var_ids.push_back(layout.schema().columns[index].id);
        }
    }
    for (const auto entry : vars) {
        if (std::find(var_ids.begin(), var_ids.end(), entry.key.column_id) == var_ids.end()) {
            continue;
        }
        little(form, entry.key.column_id, 4);
        little(form, entry.key.block_index, 4);
        little(form, entry.value.size(), 4);
        form.append(reinterpret_cast<const char*>(entry.value.data()), entry.value.size());
    }
    return form;
}

std::shared_ptr<const FeedEntry> ChunkFeedEntry(const std::shared_ptr<const FeedEntry>& entry,
    const Geometry& geometry, std::span<const FeedArea> areas,
    const std::optional<std::vector<std::uint32_t>>& ids, bool keep_message_only) {
    if (entry->kind != FeedEntry::Kind::kChange && entry->kind != FeedEntry::Kind::kChunks) return entry;
    ValidateArea(entry->dims, areas);
    if (entry->dims != geometry.dims()) throw std::logic_error("feed entry dimensions differ from table");
    if (ids && ids->empty()) throw std::invalid_argument("feed projection must not be empty");
    if (!entry->chunk_forms_complete) throw std::logic_error("chunk feed requires a complete preimage");
    auto result = std::make_shared<FeedEntry>();
    result->chunk_forms_complete = true;
    result->kind = FeedEntry::Kind::kChunks; result->position = entry->position;
    result->schema_version = entry->schema_version; result->commit_time_ms = entry->commit_time_ms; result->user = entry->user;
    result->dims = entry->dims;
    result->chunk_columns = entry->chunk_columns;
    result->messages = entry->messages;
    result->message_chunk = entry->message_chunk;
    result->tag = entry->tag;
    result->txn = entry->txn;
    const auto& layout = geometry.LayoutAt(entry->schema_version);
    std::vector<std::size_t> selected;
    if (ids) selected = FeedProjectionIndexes(layout.schema().columns, *ids);
    std::optional<Geometry> historical;
    for (auto chunk : entry->chunk_forms) {
        ValidateCoord(chunk.chunk, entry->dims);
        if (!InArea(chunk.chunk, entry->dims, areas)) continue;
        if (ids && chunk.form) {
            const auto& form = *chunk.form;
            if (!historical) {
                auto config = geometry.config();
                config.block_bits = FixedBitsPerBlock(layout.schema());
                historical.emplace(config, layout.schema(), SchemaAtVersion(geometry.chunk_schema(), entry->schema_version));
            }
            const std::span<const std::uint8_t> bytes(reinterpret_cast<const std::uint8_t*>(form.data()), form.size());
            const auto header = ParseChunkFormSections(bytes, bytes.size(), ChunkFormReadMode::kMutation).header;
            if (header.chunk_version != chunk.version || header.schema_version != entry->schema_version ||
                (header.flags & kChunkFormPrivate) != 0U) throw std::logic_error("captured chunk form identity mismatch");
            auto state = DecodeSectionedChunkState(*historical, bytes, kVarMaxChunkBytesLimit);
            state.version = header.chunk_version;
            state.commit_time_ms = header.commit_time_ms;
            state.written = true;
            const auto projected = EncodeSectionedChunkState(*historical, state, kVarMaxChunkBytesLimit, selected);
            chunk.form = std::make_shared<const std::string>(reinterpret_cast<const char*>(projected.data()), projected.size());
        }
        result->chunk_forms.push_back(std::move(chunk));
    }
    if (result->chunk_forms.empty() && !keep_message_only) return nullptr;
    result->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*result));
    return result;
}

std::shared_ptr<const FeedEntry> FilterFeedEntry(const std::shared_ptr<const FeedEntry>& entry,
    std::span<const FeedArea> areas, const std::optional<std::vector<std::uint32_t>>& ids,
    bool no_before, const std::vector<Column>& columns) {
    if (entry->kind != FeedEntry::Kind::kChange && entry->kind != FeedEntry::Kind::kSchema) return entry;
    ValidateArea(entry->dims, areas);
    if (ids && ids->empty()) throw std::invalid_argument("feed projection must not be empty");
    if (areas.empty() && !ids && !no_before) return entry;
    if (entry->kind == FeedEntry::Kind::kSchema && !ids) return entry;
    if (entry->kind == FeedEntry::Kind::kChange && !areas.empty() && !ids && !no_before &&
        std::all_of(entry->blocks.begin(), entry->blocks.end(), [&](const auto& block) {
            return InArea(block.chunk, entry->dims, areas);
        }) && std::all_of(entry->chunk_changes.begin(), entry->chunk_changes.end(), [&](const auto& change) {
            return InArea(change.chunk, entry->dims, areas);
        })) return entry->blocks.empty() && entry->chunk_changes.empty() ? nullptr : entry;
    std::vector<std::size_t> selected;
    if (ids) selected = FeedProjectionIndexes(columns, *ids);
    auto filtered = std::make_shared<FeedEntry>(*entry);
    filtered->protocol_frame.reset();
    if (entry->kind == FeedEntry::Kind::kSchema) {
        if (ids) {
            filtered->columns.clear();
            for (const auto index : selected) filtered->columns.push_back(columns[index]);
        }
        filtered->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*filtered));
        return filtered;
    }
    if (!areas.empty()) std::erase_if(filtered->blocks, [&](const auto& block) {
        return !InArea(block.chunk, entry->dims, areas);
    });
    if (!areas.empty()) std::erase_if(filtered->chunk_changes, [&](const auto& change) {
        return !InArea(change.chunk, entry->dims, areas);
    });
    // AREA drops a change that keeps no data, with its messages; otherwise a
    // change that carries a message is sent even without data.
    if (filtered->blocks.empty() && filtered->chunk_changes.empty() && (!areas.empty() || entry->messages.empty()))
        return nullptr;
    const auto project = [&](auto& row) {
        if (!row || !ids) return;
        if (row->size() != columns.size()) throw std::logic_error("feed row does not match its historical schema");
        std::vector<ColumnValue> values; values.reserve(selected.size());
        for (const auto index : selected) values.push_back((*row)[index]);
        row = std::move(values);
    };
    for (auto& block : filtered->blocks) {
        if (no_before) block.before.reset(); else project(block.before);
        project(block.after);
    }
    if (no_before) for (auto& change : filtered->chunk_changes) change.before.reset();
    filtered->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*filtered));
    return filtered;
}

namespace {
void AppendSchema(std::string& out, const FeedEntry& entry, std::size_t extra_fields) {
    out = ">2\r\n";
    Protocol::AppendBulk(out, "schema");
    Protocol::AppendMapHeader(out, 6U + extra_fields);
    Protocol::AppendBulk(out, "epoch");
    Protocol::AppendBulk(out, StoreIdHex(entry.position.epoch));
    Protocol::AppendBulk(out, "revision");
    Number(out, ':', entry.position.revision);
    Protocol::AppendBulk(out, "schema_version");
    Number(out, ':', entry.schema_version);
    Protocol::AppendBulk(out, "dims");
    Number(out, ':', entry.dims);
    Protocol::AppendBulk(out, "columns");
    Protocol::AppendColumns(out, entry.columns);
    Protocol::AppendBulk(out, "chunk_columns");
    Protocol::AppendColumns(out, entry.chunk_columns);
}

void AppendPosition(std::string& out, FeedPosition position) {
    Protocol::AppendBulk(out, StoreIdHex(position.epoch));
    Number(out, ':', position.revision);
}

void AppendCoordinates(std::string& out, ChunkCoord coord, std::uint8_t dims) {
    Number(out, ':', coord.x);
    Number(out, ':', coord.y);
    if (dims == 3U) Number(out, ':', coord.z);
}

void AppendParameter(std::string& out, const ColumnValue& value) {
    std::visit([&](const auto& v) {
        using T = std::decay_t<decltype(v)>;
        const auto little = [&](std::uint64_t bits, std::size_t length) {
            char bytes[8];
            for (std::size_t i = 0; i < length; ++i) bytes[i] = static_cast<char>((bits >> (i * 8U)) & 0xffU);
            Protocol::AppendBulk(out, std::string_view(bytes, length));
        };
        if constexpr (std::is_same_v<T, std::uint64_t> || std::is_same_v<T, std::int64_t>)
            little(static_cast<std::uint64_t>(v), 8U);
        else if constexpr (std::is_same_v<T, bool>) little(v ? 1U : 0U, 1U);
        else if constexpr (std::is_same_v<T, float>) little(std::bit_cast<std::uint32_t>(v), 4U);
        else if constexpr (std::is_same_v<T, double>) little(std::bit_cast<std::uint64_t>(v), 8U);
        else Value(out, value); // The remaining feed value encodings are bulk strings or NULL.
    }, value);
}

void AppendParameterRow(std::string& out, const std::optional<std::vector<ColumnValue>>& row) {
    if (!row) { Protocol::AppendNull(out); return; }
    Protocol::AppendArrayHeader(out, row->size());
    for (const auto& value : *row) AppendParameter(out, value);
}

void AppendReplicationChunk(std::string& out, const FeedEntry& entry, ChunkCoord coord, std::string_view kind) {
    ValidateCoord(coord, entry.dims);
    Protocol::AppendArrayHeader(out, static_cast<std::size_t>(entry.dims) + 3U);
    AppendCoordinates(out, coord, entry.dims);
    Number(out, ':', entry.position.revision);
    Protocol::AppendBulk(out, kind);
}

std::string_view StepName(SchemaChange::Kind kind) {
    switch (kind) {
        case SchemaChange::Kind::kAddColumn: return "add";
        case SchemaChange::Kind::kDropColumn: return "drop";
        case SchemaChange::Kind::kRenameColumn: return "rename";
        case SchemaChange::Kind::kChangeType: return "retype";
        case SchemaChange::Kind::kChangeAttributes: return "attributes";
        case SchemaChange::Kind::kAddCheck: return "add_check";
        case SchemaChange::Kind::kDropCheck: return "drop_check";
        case SchemaChange::Kind::kOtherDomain: break;
    }
    throw std::logic_error("unknown replication schema operation");
}

void AppendCheck(std::string& out, const CheckConstraint& check) {
    Protocol::AppendMapHeader(out, 2U);
    Protocol::AppendBulk(out, "name"); Protocol::AppendBulk(out, check.name);
    Protocol::AppendBulk(out, "expression"); Protocol::AppendBulk(out, check.expression);
}
}  // namespace

std::string BeginReplicationCommit(const FeedEntry& entry, std::size_t chunks) {
    ValidateDims(entry.dims);
    std::string out = ">10\r\n";
    Protocol::AppendBulk(out, "replication");
    AppendPosition(out, entry.position);
    Number(out, ':', entry.commit_time_ms);
    if (entry.user) Protocol::AppendBulk(out, *entry.user); else Protocol::AppendNull(out);
    Number(out, ':', entry.schema_version);
    Protocol::AppendArrayHeader(out, chunks);
    return out;
}

void AppendReplicationForm(std::string& out, const FeedEntry& entry, ChunkCoord coord,
    std::optional<std::string_view> form) {
    AppendReplicationChunk(out, entry, coord, "form");
    if (form) Protocol::AppendBulk(out, *form); else Protocol::AppendNull(out);
}

void AppendReplicationBlock(std::string& out, const FeedEntry& entry, ChunkCoord coord,
    std::int64_t x, std::int64_t y, std::int64_t z,
    const std::optional<std::vector<ColumnValue>>& after,
    const std::optional<std::vector<ColumnValue>>& chunk_row) {
    AppendReplicationChunk(out, entry, coord, "rows");
    out += "*2\r\n*1\r\n";
    Protocol::AppendArrayHeader(out, static_cast<std::size_t>(entry.dims) + 1U);
    Number(out, ':', x); Number(out, ':', y);
    if (entry.dims == 3U) Number(out, ':', z);
    AppendParameterRow(out, after);
    AppendParameterRow(out, chunk_row);
}

void EndReplicationCommit(std::string& out, const std::string* tag, const CommitTxn* txn) {
    if (tag != nullptr) Protocol::AppendBulk(out, *tag); else Protocol::AppendNull(out);
    if (txn == nullptr) {
        out += "_\r\n_\r\n";
        return;
    }
    Number(out, ':', txn->id);
    AppendCommitTxnTables(out, *txn);
}

std::string EncodeReplicationSchema(const FeedEntry& entry, const TableSchema& blocks, const TableSchema& chunks) {
    std::string out;
    AppendSchema(out, entry, 4U);
    Protocol::AppendBulk(out, "checks");
    Protocol::AppendArrayHeader(out, blocks.checks.size());
    for (const auto& check : blocks.checks) AppendCheck(out, check);
    Protocol::AppendBulk(out, "step");
    const auto& block_changes = blocks.history.back().changes;
    const auto& chunk_changes = chunks.history.back().changes;
    const auto count = [](const auto& changes) {
        return static_cast<std::size_t>(std::count_if(changes.begin(), changes.end(), [](const SchemaChange& change) {
            return change.kind != SchemaChange::Kind::kOtherDomain;
        }));
    };
    Protocol::AppendArrayHeader(out, count(block_changes) + count(chunk_changes));
    const auto append = [&](const auto& changes, bool chunk) {
        for (const auto& change : changes) {
            using Kind = SchemaChange::Kind;
            if (change.kind == Kind::kOtherDomain) continue;
            const bool check = change.kind == Kind::kAddCheck || change.kind == Kind::kDropCheck;
            Protocol::AppendMapHeader(out, check ? 2U : 3U + (change.kind == Kind::kChangeType ? 1U : 0U));
            Protocol::AppendBulk(out, "kind");
            const auto kind = StepName(change.kind);
            Protocol::AppendBulk(out, chunk ? "chunk_" + std::string(kind) : std::string(kind));
            if (check) {
                Protocol::AppendBulk(out, "check"); AppendCheck(out, change.check);
                continue;
            }
            Protocol::AppendBulk(out, "column_id"); Number(out, ':', change.column.id);
            Protocol::AppendBulk(out, "default");
            const auto& column = change.column;
            if (!column.has_default) Protocol::AppendNull(out);
            else AppendParameter(out, IsFixedWidth(column.type.kind)
                ? DecodeColumnValue(column, column.default_value.data()) : DecodeVarValue(column, column.default_value));
            if (change.kind == Kind::kChangeType) {
                Protocol::AppendBulk(out, "conversion");
                constexpr std::string_view conversions[]{"exact", "clamp", "default", "truncate"};
                Protocol::AppendBulk(out, conversions[static_cast<std::size_t>(change.conversion)]);
            }
        }
    };
    append(block_changes, false);
    append(chunk_changes, true);
    // The complete histories APPLY continues its own with, as WATCH CATALOG
    // sends them. A pending narrowing or CHECK is no schema version.
    const auto binary = [&](std::string_view field, const std::vector<std::uint8_t>& bytes) {
        Protocol::AppendBulk(out, field);
        Protocol::AppendBulk(out, std::string_view(reinterpret_cast<const char*>(bytes.data()), bytes.size()));
    };
    binary("block_schema", EncodeTableSchema(blocks.pending ? WithoutPendingNarrowing(blocks) : blocks));
    binary("chunk_schema", EncodeChunkSchema(chunks));
    return out;
}

std::string EncodeReplicationCollect(const FeedEntry& entry, ChunkCoord coord, std::uint64_t version,
    std::uint64_t commit_time_ms) {
    ValidateDims(entry.dims);
    ValidateCoord(coord, entry.dims);
    std::string out = ">4\r\n";
    Protocol::AppendBulk(out, "collect");
    AppendPosition(out, entry.position);
    Protocol::AppendArrayHeader(out, 1U);
    Protocol::AppendArrayHeader(out, static_cast<std::size_t>(entry.dims) + 2U);
    AppendCoordinates(out, coord, entry.dims);
    Number(out, ':', version);
    Number(out, ':', commit_time_ms);
    return out;
}

std::string EncodeReplicationCompact(FeedPosition position, std::uint64_t before) {
    std::string out = ">4\r\n";
    Protocol::AppendBulk(out, "compact");
    AppendPosition(out, position);
    Number(out, ':', before);
    return out;
}

std::string_view FeedEndMessage(FeedEndCause cause) {
    switch (cause) {
        case FeedEndCause::kStopped: return "watched feed was stopped; watch it again";
        case FeedEndCause::kDropped: return "watched table was dropped";
        case FeedEndCause::kFenced: return "watched table is fenced; watch it again after RECOVER TABLE";
        case FeedEndCause::kRecovered: return "watched table was recovered; watch it again to resume";
        case FeedEndCause::kSwapped: return "watched table was swapped; watch it again";
        case FeedEndCause::kRenamed: return "watched table was renamed; watch it again";
        case FeedEndCause::kMigrationRecovery: return kMigrationRecoveryRequiredMessage;
        case FeedEndCause::kPromoted: return "watched table was promoted; watch it again";
    }
    throw std::logic_error("unknown watch end cause");
}

std::string EncodeFeedEnd(FeedEndCause cause) {
    if (cause == FeedEndCause::kDropped)
        return Protocol::Error("NO_TABLE", FeedEndMessage(cause), {{"reason", "watch_table_dropped"}});
    return Protocol::Error("INTERNAL", FeedEndMessage(cause), {{"reason", "watch_feed_failed"}});
}

FeedBlockChange FeedBlockAt(const GeometryConfig& geometry, ChunkCoord chunk, std::size_t index) {
    const auto width = geometry.chunk_width_blocks, height = geometry.chunk_height_blocks;
    const auto local_x = static_cast<std::uint32_t>(index % width);
    const auto local_y = static_cast<std::uint32_t>((index / width) % height);
    const auto local_z = static_cast<std::uint32_t>(index / (static_cast<std::size_t>(width) * height));
    return {chunk, BlockCoordinate(chunk.x, width, local_x), BlockCoordinate(chunk.y, height, local_y),
        {}, {}, local_x, local_y, geometry.dims == 3U ? BlockCoordinate(chunk.z, geometry.chunk_depth_blocks, local_z)
                                                     : std::nullopt, local_z};
}

std::string EncodeFeedEntry(const FeedEntry& entry, const PackedFeedRows* packed) {
    if (entry.kind == FeedEntry::Kind::kEnd)
        return entry.protocol_frame ? *entry.protocol_frame : EncodeFeedEnd(FeedEndCause::kStopped);
    if (entry.kind == FeedEntry::Kind::kResync) return EncodeFeedResync(entry.position, std::nullopt);
    if (entry.kind != FeedEntry::Kind::kProgress) ValidateDims(entry.dims);
    std::string out;
    if (entry.kind == FeedEntry::Kind::kSchema) {
        AppendSchema(out, entry, 0U);
        return out;
    }
    if (entry.kind == FeedEntry::Kind::kProgress) {
        out = ">3\r\n";
        Protocol::AppendBulk(out, "progress");
        Protocol::AppendBulk(out, StoreIdHex(entry.position.epoch));
        Number(out, ':', entry.position.revision);
        return out;
    }
    if (entry.kind == FeedEntry::Kind::kChunks) {
        Number(out, '>', 9U + TrailerElements(entry)); Protocol::AppendBulk(out, "chunks");
        Protocol::AppendBulk(out, StoreIdHex(entry.position.epoch)); Number(out, ':', entry.position.revision);
        Number(out, ':', entry.commit_time_ms);
        if (entry.user) Protocol::AppendBulk(out, *entry.user); else Protocol::AppendNull(out);
        Number(out, ':', entry.schema_version); Protocol::AppendArrayHeader(out, entry.chunk_forms.size());
        for (const auto& chunk : entry.chunk_forms) {
            ValidateCoord(chunk.chunk, entry.dims);
            Protocol::AppendArrayHeader(out, static_cast<std::size_t>(entry.dims) + 2U);
            Number(out, ':', chunk.chunk.x); Number(out, ':', chunk.chunk.y);
            if (entry.dims == 3U) Number(out, ':', chunk.chunk.z);
            Number(out, ':', chunk.version);
            if (chunk.form) Protocol::AppendBulk(out, *chunk.form); else Protocol::AppendNull(out);
        }
        if (entry.tag) Protocol::AppendBulk(out, *entry.tag); else Protocol::AppendNull(out);
        AppendTxnId(out, entry.txn);
        AppendTrailer(out, entry);
        return out;
    }
    if (entry.kind != FeedEntry::Kind::kChange) throw std::logic_error("unknown feed entry kind");
    // Reserve space for typical point events and scale the hint for larger
    // changes without walking their rows.
    const auto count = packed ? packed->Changes().size() : entry.blocks.size();
    out.reserve(128U + (packed ? 48U : 16U) * count + 16U * entry.chunk_changes.size() +
        (entry.txn ? 64U * entry.txn->tables.size() : 0U));
    Number(out, '>', 10U + TrailerElements(entry));
    out += "$6\r\nchange\r\n";
    Number(out, '$', entry.position.epoch.size() * 2U);
    AppendStoreIdHex(out, entry.position.epoch);
    out += "\r\n";
    Number(out, ':', entry.position.revision);
    Number(out, ':', entry.commit_time_ms);
    if (entry.user) Protocol::AppendBulk(out, *entry.user); else Protocol::AppendNull(out);
    Number(out, ':', entry.schema_version);
    Number(out, '*', count);
    RowEncoding before, after;
    CoordinateEncoding x, y, z;
    const auto coordinates = [&](const FeedBlockChange& block) {
        ValidateCoord(block.chunk, entry.dims);
        if (entry.dims == 2U && (block.z.value_or(0) != 0 || block.local_z != 0U))
            throw std::logic_error("feed entry has an inactive block coordinate");
        Number(out, '*', static_cast<std::size_t>(entry.dims) + 2U);
        x.Append(out, block.x, block.chunk.x, block.local_x);
        y.Append(out, block.y, block.chunk.y, block.local_y);
        if (entry.dims == 3U) z.Append(out, block.z, block.chunk.z, block.local_z);
    };
    if (packed) {
        Column column;
        column.type = packed->type;
        const auto size = column.type.size / 8U;
        if (!entry.blocks.empty() || size == 0U || size > 8U || column.type.size % 8U != 0U)
            throw std::logic_error("invalid packed feed layout");
        const auto row = [&](const PackedFeedRows::Value& value) {
            if (!value) { Protocol::AppendNull(out); return; }
            out += "*1\r\n";
            if (column.type.kind == ColumnKind::kBits) {
                // The captured little-endian bytes already are the RESP bulk body.
                Protocol::AppendBulk(out, {reinterpret_cast<const char*>(value->data()), size});
            } else Value(out, DecodeColumnValue(column, value->data()));
        };
        for (const auto& block : packed->Changes()) {
            coordinates(FeedBlockAt(packed->geometry, packed->chunk, block.index));
            row(block.before);
            row(block.after);
        }
    } else {
        for (const auto& block : entry.blocks) {
            coordinates(block);
            before.Append(out, block.before);
            after.Append(out, block.after);
        }
    }
    if (entry.tag) Protocol::AppendBulk(out, *entry.tag); else Protocol::AppendNull(out);
    AppendTxnId(out, entry.txn);
    Number(out, '*', entry.chunk_changes.size());
    for (const auto& change : entry.chunk_changes) {
        ValidateCoord(change.chunk, entry.dims);
        Number(out, '*', static_cast<std::size_t>(entry.dims) + 2U);
        Number(out, ':', change.chunk.x); Number(out, ':', change.chunk.y);
        if (entry.dims == 3U) Number(out, ':', change.chunk.z);
        before.Append(out, change.before);
        after.Append(out, change.after);
    }
    AppendTrailer(out, entry);
    return out;
}

namespace {
struct RetainedBytes {
    std::size_t total = 0U;
    void Add(std::size_t part) {
        if (part > std::numeric_limits<std::size_t>::max() - total)
            throw std::length_error("feed retained byte count overflows");
        total += part;
    }
    void Storage(std::size_t count, std::size_t width) {
        if (count > std::numeric_limits<std::size_t>::max() / width)
            throw std::length_error("feed retained storage size overflows");
        Add(count * width);
    }
};
}

std::size_t FeedRowRetainedBytes(const std::optional<std::vector<ColumnValue>>& row) {
    RetainedBytes bytes;
    if (row) {
        bytes.Storage(row->capacity(), sizeof(ColumnValue));
        for (const auto& value : *row) bytes.Add(std::visit([](const auto& v) -> std::size_t {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, std::string>) return v.capacity();
            else if constexpr (std::is_same_v<T, BitsValue>) return v.digits.capacity();
            else if constexpr (std::is_same_v<T, BytesValue>) return v.bytes.capacity();
            else return 0U;
        }, value));
    }
    return bytes.total;
}

std::size_t FeedRowMinimumEncodedBytes(const std::optional<std::vector<ColumnValue>>& row) {
    // Each RESP element takes at least three bytes; bulk values add their bytes and framing.
    if (!row) return 3U;
    std::size_t bytes = 4U;
    for (const auto& value : *row) bytes += std::visit([](const auto& v) -> std::size_t {
        using T = std::decay_t<decltype(v)>;
        if constexpr (std::is_same_v<T, std::string>) return v.size() + 5U;
        else if constexpr (std::is_same_v<T, BitsValue>) return (v.digits.size() + 7U) / 8U + 5U;
        else if constexpr (std::is_same_v<T, BytesValue>) return v.bytes.size() + 5U;
        else return 3U;
    }, value);
    return bytes;
}
std::size_t FeedChangeItemMinimumEncodedBytes(std::uint8_t dims,
    const std::optional<std::vector<ColumnValue>>& before, const std::optional<std::vector<ColumnValue>>& after) {
    return 4U + 4U * static_cast<std::size_t>(dims) + FeedRowMinimumEncodedBytes(before) + FeedRowMinimumEncodedBytes(after);
}
std::size_t FeedChunkFormMinimumEncodedBytes(std::uint8_t dims, std::optional<std::size_t> form_bytes) {
    // The array header, the coordinates and version, then the form as a bulk string or a null.
    return 4U + 3U * (static_cast<std::size_t>(dims) + 1U) + (form_bytes ? *form_bytes + 5U : 3U);
}
void SortFeedAreas(std::vector<FeedArea>& areas) {
    std::sort(areas.begin(), areas.end(), [](const FeedArea& a, const FeedArea& b) {
        return std::tie(a.first.x, a.first.y, a.first.z, a.last.x, a.last.y, a.last.z) <
            std::tie(b.first.x, b.first.y, b.first.z, b.last.x, b.last.y, b.last.z);
    });
    areas.erase(std::unique(areas.begin(), areas.end()), areas.end());
}
bool FeedAreaHolds(std::span<const FeedArea> areas, std::uint8_t dims, ChunkCoord coord) {
    return InArea(coord, dims, areas);
}
void NormalizeFeedChannels(std::vector<std::string>& channels) {
    if (channels.size() > kMaxFeedChannels) throw std::invalid_argument("a watch or slot takes at most 64 channels");
    if (std::any_of(channels.begin(), channels.end(), [](const auto& channel) { return !IsValidFeedChannel(channel); }))
        throw std::invalid_argument("channel names must match [a-z_][a-z0-9_.]* and have 1 to 63 bytes");
    std::sort(channels.begin(), channels.end());
    channels.erase(std::unique(channels.begin(), channels.end()), channels.end());
}
bool FeedChannelHolds(std::span<const std::string> channels, const std::string& channel) {
    return std::binary_search(channels.begin(), channels.end(), channel);
}
bool FeedEntryMatchesChannels(const FeedEntry& entry, std::span<const std::string> channels) {
    if (channels.empty() || (entry.kind != FeedEntry::Kind::kChange && entry.kind != FeedEntry::Kind::kChunks)) return true;
    return std::any_of(entry.messages.begin(), entry.messages.end(), [&](const auto& message) {
        return FeedChannelHolds(channels, message.channel);
    });
}
std::vector<std::size_t> FeedProjectionIndexes(const std::vector<Column>& columns, const std::vector<std::uint32_t>& ids) {
    if (ids.empty()) throw std::invalid_argument("feed projection must not be empty");
    std::vector<std::size_t> selected;
    selected.reserve(ids.size());
    for (const auto id : ids) {
        const auto at = std::find_if(columns.begin(), columns.end(), [&](const auto& column) { return column.id == id; });
        if (at == columns.end()) throw FeedSlotLostError("feed projected column was dropped", "schema_filter");
        const auto index = static_cast<std::size_t>(at - columns.begin());
        if (std::find(selected.begin(), selected.end(), index) != selected.end())
            throw std::invalid_argument("duplicate feed projection column");
        selected.push_back(index);
    }
    return selected;
}

std::size_t FeedEntryRetainedBytes(const FeedEntry& entry) {
    RetainedBytes bytes;
    const auto columns = [&](const std::vector<Column>& list) {
        bytes.Storage(list.capacity(), sizeof(Column));
        for (const auto& column : list) { bytes.Add(column.name.capacity()); bytes.Add(column.default_value.capacity()); }
    };
    bytes.Add(sizeof(FeedEntry)); bytes.Add(2U * sizeof(void*));
    if (entry.protocol_frame) { bytes.Add(entry.protocol_frame->capacity()); bytes.Add(sizeof(std::string)); bytes.Add(2U * sizeof(void*)); }
    if (entry.user) bytes.Add(entry.user->capacity());
    if (entry.tag) { bytes.Add(entry.tag->capacity()); bytes.Add(sizeof(std::string)); bytes.Add(2U * sizeof(void*)); }
    if (entry.txn) bytes.Add(CommitTxnRetainedBytes(*entry.txn));
    bytes.Storage(entry.blocks.capacity(), sizeof(FeedBlockChange));
    for (const auto& block : entry.blocks) { bytes.Add(FeedRowRetainedBytes(block.before)); bytes.Add(FeedRowRetainedBytes(block.after)); }
    bytes.Storage(entry.chunk_changes.capacity(), sizeof(FeedChunkChange));
    for (const auto& change : entry.chunk_changes) { bytes.Add(FeedRowRetainedBytes(change.before)); bytes.Add(FeedRowRetainedBytes(change.after)); }
    bytes.Storage(entry.messages.capacity(), sizeof(FeedMessage));
    for (const auto& message : entry.messages) { bytes.Add(message.channel.capacity()); bytes.Add(message.payload.capacity()); }
    bytes.Storage(entry.chunk_forms.capacity(), sizeof(FeedChunkForm));
    for (const auto& chunk : entry.chunk_forms) if (chunk.form) {
        bytes.Add(chunk.form->capacity()); bytes.Add(sizeof(std::string)); bytes.Add(2U * sizeof(void*));
    }
    columns(entry.columns); columns(entry.chunk_columns);
    return bytes.total;
}
namespace {
// RESP sizes as EncodeFeedEntry writes them: a number takes a prefix, its
// digits and CRLF; a bulk string adds its length line.
std::size_t Digits(std::uint64_t value) noexcept {
    std::size_t digits = 1U;
    for (; value >= 10U; value /= 10U) ++digits;
    return digits;
}
std::size_t NumberBytes(std::uint64_t value) noexcept { return Digits(value) + 3U; }
std::size_t SignedBytes(std::int64_t value) noexcept {
    return value < 0 ? Digits(0U - static_cast<std::uint64_t>(value)) + 4U : NumberBytes(static_cast<std::uint64_t>(value));
}
std::size_t BulkBytes(std::size_t size) noexcept { return Digits(size) + size + 5U; }
std::size_t ChunkItemBytes(std::uint8_t dims, const FeedChunkForm& chunk) noexcept {
    return 4U + SignedBytes(chunk.chunk.x) + SignedBytes(chunk.chunk.y) + (dims == 3U ? SignedBytes(chunk.chunk.z) : 0U) +
        NumberBytes(chunk.version) + (chunk.form ? BulkBytes(chunk.form->size()) : 3U);
}
// The transaction id and the trailing elements, as AppendTrailer writes them.
std::size_t TxnAndTrailerBytes(const FeedEntry& entry) noexcept {
    if (entry.messages.empty() && !entry.txn) return 3U;
    std::size_t bytes = NumberBytes(entry.messages.size());
    for (const auto& message : entry.messages)
        bytes += 4U + BulkBytes(message.channel.size()) + BulkBytes(message.payload.size());
    if (!entry.txn) return bytes + 3U;
    bytes += NumberBytes(entry.txn->id) + NumberBytes(entry.txn->tables.size());
    for (const auto& table : entry.txn->tables)
        bytes += 4U + BulkBytes(table.name.size()) + BulkBytes(2U * table.epoch.size());
    return bytes;
}
// Everything but the chunk items, for a push with `count` chunks.
std::size_t ChunksHeaderBytes(const FeedEntry& entry, std::size_t count) {
    return NumberBytes(9U + TrailerElements(entry)) + BulkBytes(6U) + BulkBytes(StoreIdHex(entry.position.epoch).size()) +
        NumberBytes(entry.position.revision) +
        NumberBytes(entry.commit_time_ms) + (entry.user ? BulkBytes(entry.user->size()) : 3U) +
        NumberBytes(entry.schema_version) + NumberBytes(count) + (entry.tag ? BulkBytes(entry.tag->size()) : 3U) +
        TxnAndTrailerBytes(entry);
}
}
std::size_t FeedChunksEncodedBytes(const FeedEntry& entry) {
    if (entry.kind != FeedEntry::Kind::kChunks) throw std::logic_error("feed entry is not a chunks push");
    std::size_t bytes = ChunksHeaderBytes(entry, entry.chunk_forms.size());
    for (const auto& chunk : entry.chunk_forms) bytes += ChunkItemBytes(entry.dims, chunk);
    return bytes;
}
bool FeedChunksMerge::Add(const std::shared_ptr<const FeedEntry>& entry, std::size_t limit) {
    if (entry->kind != FeedEntry::Kind::kChunks) throw std::logic_error("only chunks pushes merge");
    if (!newest_) {
        const auto bytes = entry->protocol_frame ? entry->protocol_frame->size() : FeedChunksEncodedBytes(*entry);
        if (bytes > limit) return false;
        items_.clear();
        item_bytes_ = 0U;
        for (std::size_t i = 0U; i < entry->chunk_forms.size(); ++i) {
            const auto item = ChunkItemBytes(entry->dims, entry->chunk_forms[i]);
            items_[entry->chunk_forms[i].chunk] = {i, item};
            item_bytes_ += item;
        }
        newest_ = entry;
        return true;
    }
    if (entry->position.epoch != newest_->position.epoch || entry->position.revision <= newest_->position.revision ||
        entry->dims != newest_->dims) throw std::logic_error("merged chunks pushes are out of order");
    if (entry->schema_version != newest_->schema_version) return false;
    // Messages, tags and transactions belong to their own commits.
    if (!entry->messages.empty() || !newest_->messages.empty() || entry->tag || newest_->tag || entry->txn || newest_->txn)
        return false;
    // A push names each chunk once, so each replaced chunk is counted once.
    auto bytes = item_bytes_;
    auto count = items_.size();
    for (const auto& chunk : entry->chunk_forms) {
        bytes += ChunkItemBytes(entry->dims, chunk);
        if (const auto found = items_.find(chunk.chunk); found != items_.end()) bytes -= found->second.bytes;
        else ++count;
    }
    if (ChunksHeaderBytes(*entry, count) + bytes > limit) return false;
    if (!merged_) {
        merged_ = std::make_shared<FeedEntry>(*newest_);
        merged_->protocol_frame.reset();
    }
    for (const auto& chunk : entry->chunk_forms) {
        const auto item = ChunkItemBytes(entry->dims, chunk);
        if (const auto found = items_.find(chunk.chunk); found != items_.end()) {
            merged_->chunk_forms[found->second.index] = chunk;
            found->second.bytes = item;
        } else {
            items_[chunk.chunk] = {merged_->chunk_forms.size(), item};
            merged_->chunk_forms.push_back(chunk);
        }
    }
    item_bytes_ = bytes;
    merged_->position = entry->position;
    merged_->commit_time_ms = entry->commit_time_ms;
    merged_->user = entry->user;
    newest_ = entry;
    return true;
}
std::shared_ptr<const FeedEntry> FeedChunksMerge::Take() {
    std::shared_ptr<const FeedEntry> result = newest_;
    if (merged_) {
        merged_->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*merged_));
        result = std::move(merged_);
    }
    Clear();
    return result;
}
void FeedChunksMerge::Clear() noexcept {
    newest_.reset();
    merged_.reset();
    items_.clear();
    item_bytes_ = 0U;
}
std::string EncodeFeedResync(FeedPosition position, const std::optional<TableLineage>& lineage) {
    std::string out = ">5\r\n";
    Protocol::AppendBulk(out, "resync"); Protocol::AppendBulk(out, StoreIdHex(position.epoch));
    Number(out, ':', position.revision);
    if (lineage) {
        Protocol::AppendBulk(out, StoreIdHex(lineage->parent_epoch)); Number(out, ':', lineage->fork_revision);
    } else out += "_\r\n_\r\n";
    return out;
}
}
