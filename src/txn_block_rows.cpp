#include "txn_block_rows.hpp"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>

#include "chunk_store_internal.hpp"

namespace chunkdb {
namespace {
std::pmr::memory_resource* Resource(std::pmr::memory_resource* resource) {
    if (!resource) throw std::invalid_argument("a transaction row needs a memory resource");
    return resource;
}
bool Bit(std::span<const std::uint8_t> bytes, std::size_t index) noexcept {
    return ((bytes[index / 8U] >> (index % 8U)) & 1U) != 0U;
}
void Shape(const ChunkLayout& layout, std::span<const std::uint8_t> payload,
    std::span<const std::uint8_t> presence, std::size_t index) {
    if (index >= layout.block_count() || payload.size() != layout.payload_bytes() ||
        presence.size() != (layout.block_count() + 7U) / 8U)
        throw std::invalid_argument("transaction block source has an invalid shape or index");
}
void CellValue(const Column& column, const TxnBlockCell& cell) {
    if (cell.column_id != column.id) throw std::invalid_argument("transaction row column identity differs");
    if (cell.null) {
        if (!column.nullable || !cell.bytes.empty()) throw std::invalid_argument("invalid transaction row NULL");
        return;
    }
    if (IsFixedWidth(column.type.kind)) {
        const auto width = FixedWidthBits(column.type);
        if (cell.bytes.size() != (width + 7U) / 8U ||
            (width % 8U != 0U && (cell.bytes.back() >> (width % 8U)) != 0U))
            throw std::invalid_argument("invalid transaction row fixed value");
    } else if (cell.bytes.size() > column.type.size ||
               (column.type.kind == ColumnKind::kText && !IsUtf8(cell.bytes))) {
        throw std::invalid_argument("invalid transaction row variable value");
    }
}
void SetCell(const Column& column, const ColumnValue& value, TxnBlockCell& cell) {
    cell.unset = false;
    cell.null = std::holds_alternative<std::monostate>(value);
    if (cell.null) {
        if (!column.nullable) throw std::invalid_argument("column " + column.name + " cannot be NULL");
        cell.bytes.clear();
        return;
    }
    if (IsFixedWidth(column.type.kind)) {
        cell.bytes.resize((FixedWidthBits(column.type) + 7U) / 8U);
        EncodeColumnValue(column, value, cell.bytes.data());
        return;
    }
    if (!ValueFits(column.type, value)) throw std::invalid_argument("invalid value for column " + column.name);
    if (const auto* text = std::get_if<std::string>(&value)) {
        const auto* begin = reinterpret_cast<const std::uint8_t*>(text->data());
        cell.bytes.assign(begin, begin + text->size());
    } else if (const auto* bytes = std::get_if<BytesValue>(&value)) {
        cell.bytes.assign(bytes->bytes.begin(), bytes->bytes.end());
    } else {
        throw std::invalid_argument("invalid variable value for column " + column.name);
    }
}
}  // namespace

TxnBlockCell::TxnBlockCell(std::pmr::memory_resource* resource) : bytes(Resource(resource)) {}
TxnBlockRow::TxnBlockRow(std::pmr::memory_resource* resource) : cells(Resource(resource)) {}
TxnBlockCell& TxnBlockCell::operator=(TxnBlockCell&& other) {
    if (this == &other) return *this;
    if (bytes.get_allocator().resource() != other.bytes.get_allocator().resource())
        throw std::invalid_argument("transaction cells cannot move between memory resources");
    bytes = std::move(other.bytes);
    column_id = other.column_id; null = other.null; unset = other.unset;
    return *this;
}
TxnBlockRow& TxnBlockRow::operator=(TxnBlockRow&& other) {
    if (this == &other) return *this;
    if (resource() != other.resource())
        throw std::invalid_argument("transaction rows cannot move between memory resources");
    cells = std::move(other.cells);
    schema_version = other.schema_version; present = other.present;
    return *this;
}
TxnBlockSnapshot& TxnBlockSnapshot::operator=(TxnBlockSnapshot&& other) {
    if (this == &other) return *this;
    row = std::move(other.row);
    version = other.version; commit_time_ms = other.commit_time_ms; written = other.written;
    block_variable_bytes = other.block_variable_bytes;
    chunk_variable_bytes = other.chunk_variable_bytes;
    chunk_metadata_bytes = other.chunk_metadata_bytes;
    return *this;
}

TxnBlockRow CaptureTxnBlockRow(const ChunkLayout& layout, std::span<const std::uint8_t> payload,
    std::span<const std::uint8_t> presence, const ChunkVars& vars, std::size_t block_index,
    std::pmr::memory_resource* resource) {
    Shape(layout, payload, presence, block_index);
    TxnBlockRow row(resource);
    row.schema_version = layout.schema().version;
    row.present = Bit(presence, block_index);
    if (!row.present) return row;
    row.cells.reserve(layout.schema().columns.size());
    for (std::size_t i = 0U; i < layout.schema().columns.size(); ++i) {
        const auto& column = layout.schema().columns[i];
        row.cells.emplace_back(resource);
        auto& cell = row.cells.back(); cell.column_id = column.id;
        if (const auto* fixed = layout.FixedColumnAt(i)) {
            cell.null = fixed->validity != ChunkLayout::kNoValidity && !Bit(payload, fixed->validity * 8U + block_index);
            if (!cell.null) {
                cell.bytes.resize((fixed->width + 7U) / 8U);
                ReadValueBits(payload.data(), fixed->values * 8U + block_index * fixed->width, cell.bytes.data(), fixed->width);
            }
        } else {
            const auto value = vars.Find({column.id, static_cast<std::uint32_t>(block_index)});
            cell.null = column.nullable && !value.has_value();
            if (value) cell.bytes.assign(value->begin(), value->end());
        }
    }
    ValidateTxnBlockRow(layout, row);
    return row;
}

TxnBlockRow CloneTxnBlockRow(const TxnBlockRow& row, std::pmr::memory_resource* resource) {
    TxnBlockRow result(resource); result.schema_version = row.schema_version; result.present = row.present;
    result.cells.reserve(row.cells.size());
    for (const auto& cell : row.cells) {
        result.cells.emplace_back(resource);
        auto& copy = result.cells.back(); copy.column_id = cell.column_id; copy.null = cell.null; copy.unset = cell.unset;
        copy.bytes.assign(cell.bytes.begin(), cell.bytes.end());
    }
    return result;
}

void ValidateTxnBlockRow(const ChunkLayout& layout, const TxnBlockRow& row) {
    if (row.schema_version != layout.schema().version ||
        row.cells.size() != (row.present ? layout.schema().columns.size() : 0U))
        throw std::invalid_argument("transaction row schema or shape differs");
    for (std::size_t i = 0U; i < row.cells.size(); ++i) {
        if (row.cells[i].bytes.get_allocator().resource() != row.resource())
            throw std::invalid_argument("transaction row values use another memory resource");
        CellValue(layout.schema().columns[i], row.cells[i]);
    }
}

TxnBlockRow AssignTxnBlockRow(const ChunkLayout& layout, const TxnBlockRow& current,
    std::span<const ColumnAssignment> assignments, std::pmr::memory_resource* resource) {
    ValidateTxnBlockRow(layout, current);
    auto next = CloneTxnBlockRow(current, resource);
    if (!next.present) {
        next.present = true; next.cells.reserve(layout.schema().columns.size());
        for (const auto& column : layout.schema().columns) {
            next.cells.emplace_back(resource);
            auto& cell = next.cells.back(); cell.column_id = column.id;
            cell.null = column.nullable && !column.has_default;
            cell.unset = column.default_commit_time;
            if (column.has_default) cell.bytes.assign(column.default_value.begin(), column.default_value.end());
            else if (!cell.null && IsFixedWidth(column.type.kind)) cell.bytes.resize((FixedWidthBits(column.type) + 7U) / 8U);
        }
    }
    std::pmr::vector<std::uint8_t> given(layout.schema().columns.size(), 0U, resource);
    for (const auto& assignment : assignments) {
        const auto index = layout.FindColumn(assignment.column);
        if (index == std::string_view::npos || given[index] != 0U)
            throw std::invalid_argument("unknown or duplicate transaction row column");
        const auto& column = layout.schema().columns[index];
        SetCell(column, assignment.value, next.cells[index]); given[index] = 1U;
    }
    if (!current.present) {
        for (std::size_t i = 0U; i < given.size(); ++i)
            if (given[i] == 0U && layout.schema().columns[i].required)
                throw std::invalid_argument("a new transaction row must supply its REQUIRED columns");
    }
    ValidateTxnBlockRow(layout, next);
    RequireTxnBlockPendingFits(layout, next);
    return next;
}

ColumnValue DecodeTxnBlockCell(const Column& column, const TxnBlockCell& cell) {
    if (cell.null) return std::monostate{};
    return IsFixedWidth(column.type.kind) ? DecodeColumnValue(column, cell.bytes.data())
                                         : DecodeVarValue(column, cell.bytes);
}

std::optional<std::vector<ColumnValue>> DecodeTxnBlockRow(const ChunkLayout& layout, const TxnBlockRow& row) {
    if (!row.present) return std::nullopt;
    std::vector<ColumnValue> values;
    values.reserve(row.cells.size());
    for (std::size_t i = 0U; i < row.cells.size(); ++i)
        values.push_back(DecodeTxnBlockCell(layout.schema().columns[i], row.cells[i]));
    return values;
}

std::size_t TxnBlockVariableBytes(const ChunkLayout& layout, const TxnBlockRow& row) noexcept {
    std::size_t bytes = 0U;
    for (std::size_t i = 0U; i < row.cells.size(); ++i) {
        const auto& column = layout.schema().columns[i];
        const auto& cell = row.cells[i];
        if (!IsFixedWidth(column.type.kind) && !cell.null && (column.nullable || !cell.bytes.empty()))
            bytes += kVarEntryHeaderBytes + cell.bytes.size();
    }
    return bytes;
}

void RequireTxnBlockPendingFits(const ChunkLayout& layout, const TxnBlockRow& row) {
    const auto& pending = layout.schema().pending;
    if (!row.present || !pending || pending->check) return;
    const auto index = layout.IndexOfId(pending->column_id);
    const auto& column = layout.schema().columns[index];
    const auto& cell = row.cells[index];
    if (cell.null ? pending->not_null : !ValueFits(pending->type, DecodeTxnBlockCell(column, cell)))
        throw std::invalid_argument(pending->not_null
            ? "column " + column.name + " cannot be NULL while DROP NULL checks its values"
            : "column " + column.name + " is being narrowed to " + ColumnTypeName(pending->type) +
                ", which does not hold this value");
}

void OverlayTxnBlockRow(const ChunkLayout& layout, ChunkState& state, std::size_t index, const TxnBlockRow& row) {
    static constexpr std::array<std::uint8_t, (kMaxFixedBitsPerBlock + 7U) / 8U> zero{};
    SetBlockPresent(&state.presence_bitmap, index, row.present);
    state.written = state.written || row.present;
    std::size_t times = 0U;
    for (std::size_t i = 0U; i < layout.schema().columns.size(); ++i) {
        const auto& column = layout.schema().columns[i];
        const auto* cell = row.present ? &row.cells[i] : nullptr;
        const bool valid = cell != nullptr && !cell->null;
        if (column.default_commit_time) SetTimeUnset(layout, &state, times++, index, cell != nullptr && cell->unset);
        if (const auto* fixed = layout.FixedColumnAt(i)) {
            WriteValueBits(state.payload.data(), fixed->values * 8U + index * fixed->width,
                valid ? cell->bytes.data() : zero.data(), fixed->width);
            if (fixed->validity != ChunkLayout::kNoValidity) {
                auto& byte = state.payload[fixed->validity + index / 8U];
                const auto mask = static_cast<std::uint8_t>(1U << (index % 8U));
                byte = static_cast<std::uint8_t>(valid ? byte | mask : byte & ~mask);
            }
        } else {
            const VarKey key{column.id, static_cast<std::uint32_t>(index)};
            if (valid && (column.nullable || !cell->bytes.empty())) state.vars.Assign(key, cell->bytes);
            else state.vars.Remove(key);
        }
    }
}

bool MatchesTxnBlockRow(const ChunkLayout& layout, std::span<const std::uint8_t> payload,
    std::span<const std::uint8_t> presence, const ChunkVars& vars, std::size_t block_index,
    const TxnBlockRow& expected) {
    Shape(layout, payload, presence, block_index); ValidateTxnBlockRow(layout, expected);
    if (Bit(presence, block_index) != expected.present) return false;
    if (!expected.present) return true;
    for (std::size_t i = 0U; i < expected.cells.size(); ++i) {
        const auto& cell = expected.cells[i]; const auto& column = layout.schema().columns[i];
        if (cell.unset) continue;
        if (const auto* fixed = layout.FixedColumnAt(i)) {
            const bool null = fixed->validity != ChunkLayout::kNoValidity && !Bit(payload, fixed->validity * 8U + block_index);
            if (null != cell.null) return false;
            if (!null) {
                for (std::size_t bit = 0U; bit < fixed->width; ++bit)
                    if (Bit(payload, fixed->values * 8U + block_index * fixed->width + bit) != Bit(cell.bytes, bit)) return false;
            }
        } else {
            const auto value = vars.Find({column.id, static_cast<std::uint32_t>(block_index)});
            if ((column.nullable && !value.has_value()) != cell.null) return false;
            if (!cell.null && (value ? !std::equal(value->begin(), value->end(), cell.bytes.begin(), cell.bytes.end()) : !cell.bytes.empty())) return false;
        }
    }
    return true;
}

}  // namespace chunkdb
