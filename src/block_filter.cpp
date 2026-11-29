#include "block_filter.hpp"

#include <algorithm>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "chunk_store_internal.hpp"
#include "expr_program.hpp"
#include "statement_control.hpp"

namespace chunkdb {

namespace {

// Blocks evaluated between statement cancellation checks.
constexpr std::size_t kBlocksPerCheck = 1024U;

// The table's columns by name; records which ones the condition names.
class RecordingSchema final : public expr::Schema {
  public:
    RecordingSchema(const TableSchema& block, const TableSchema& chunk) : block_(block), chunk_(chunk) {}

    [[nodiscard]] std::optional<expr::ColumnBinding> BlockColumn(std::string_view name) const override {
        return Find(block_, name, &block_used_);
    }
    [[nodiscard]] std::optional<expr::ColumnBinding> ChunkColumn(std::string_view name) const override {
        return Find(chunk_, name, &chunk_used_);
    }

    [[nodiscard]] const std::vector<std::size_t>& block_used() const noexcept { return block_used_; }
    [[nodiscard]] bool chunk_used() const noexcept { return !chunk_used_.empty(); }

  private:
    static std::optional<expr::ColumnBinding> Find(
        const TableSchema& schema, std::string_view name, std::vector<std::size_t>* used) {
        for (std::size_t index = 0U; index < schema.columns.size(); ++index) {
            const auto& column = schema.columns[index];
            if (column.name != name) continue;
            if (std::find(used->begin(), used->end(), index) == used->end()) used->push_back(index);
            return expr::ColumnBinding{.id = column.id, .slot = index, .type = column.type, .nullable = column.nullable};
        }
        return std::nullopt;
    }

    const TableSchema& block_;
    const TableSchema& chunk_;
    mutable std::vector<std::size_t> block_used_;
    mutable std::vector<std::size_t> chunk_used_;
};

using expr::Op;
using expr::detail::Program;

std::uint32_t Operand(const Program& program, const expr::detail::Step& step, std::uint32_t slot) {
    return program.operands[step.first + slot];
}

bool Constant(const Program& program, std::uint32_t node) {
    const auto* step = &program.steps[node];
    while (step->op == Op::kNegate) step = &program.steps[Operand(program, *step, 0U)];
    return step->op == Op::kLiteral || step->op == Op::kParameter;
}

bool CanSkipRows(const Program& program) {
    for (const auto& step : program.steps) {
        switch (step.op) {
            case Op::kAdd:
            case Op::kSubtract:
            case Op::kMultiply:
            case Op::kDivide:
            case Op::kModulo:
                if (step.category == expr::detail::Category::kInt) return false;
                break;
            case Op::kNegate:
                if (step.category == expr::detail::Category::kInt && !Constant(program, Operand(program, step, 0U)))
                    return false;
                break;
            default: break;
        }
    }
    return true;
}

Op ReverseComparison(Op op) {
    switch (op) {
        case Op::kLess: return Op::kGreater;
        case Op::kLessEqual: return Op::kGreaterEqual;
        case Op::kGreater: return Op::kLess;
        case Op::kGreaterEqual: return Op::kLessEqual;
        default: return op;
    }
}

std::optional<IndexKeyRange> RangeForBound(const Program& program, std::uint32_t operand, const Column& column,
    std::span<const ColumnValue> parameters, Op op) {
    const auto bound = expr::detail::FixedIndexBound(program, operand, parameters, column.type);
    if (!bound || (op == Op::kEqual && bound->order != 0)) return std::nullopt;
    IndexKey key;
    const auto bytes = EncodeColumnValue(column, bound->value);
    if (!AppendFixedIndexKey(column, bytes.data(), &key)) throw std::logic_error("a NaN cannot bound an index range");
    if (op == Op::kEqual) return IndexKeyRange{.low = key, .high = std::move(key)};
    if (op == Op::kGreater || op == Op::kGreaterEqual)
        return IndexKeyRange{.low = std::move(key), .include_low = bound->order > 0 ||
            (bound->order == 0 && op == Op::kGreaterEqual)};
    return IndexKeyRange{.high = std::move(key), .include_high = bound->order < 0 ||
        (bound->order == 0 && op == Op::kLessEqual)};
}

std::optional<BlockIndexPlan> PlanConjunct(const Program& program, std::uint32_t node, const ChunkLayout& layout,
    std::span<const TableIndexDefinition> definitions, std::span<const ColumnValue> parameters) {
    const auto& step = program.steps[node];
    auto op = step.op;
    if (op == Op::kAnd) {
        for (std::uint32_t slot = 0U; slot < step.count; ++slot)
            if (auto plan = PlanConjunct(program, Operand(program, step, slot), layout, definitions, parameters))
                return plan;
        return std::nullopt;
    }

    const bool comparison = op == Op::kEqual || op == Op::kLess || op == Op::kLessEqual ||
        op == Op::kGreater || op == Op::kGreaterEqual;
    if (!comparison && op != Op::kIn && op != Op::kBetween && op != Op::kIsNotNull) return std::nullopt;
    auto column_slot = Operand(program, step, 0U);
    std::uint32_t bound_slot = 1U;
    if (comparison && program.steps[column_slot].op != Op::kColumn) {
        column_slot = Operand(program, step, 1U);
        bound_slot = 0U;
        op = ReverseComparison(op);
    }
    const auto& input = program.steps[column_slot];
    if (input.op != Op::kColumn) return std::nullopt;
    const auto& column = layout.schema().columns[input.slot];
    if (layout.FixedColumnAt(input.slot) == nullptr) return std::nullopt;
    const auto index = std::find_if(definitions.begin(), definitions.end(),
        [&](const auto& definition) { return definition.column_id == column.id; });
    if (index == definitions.end()) return std::nullopt;
    if (column.type.kind == ColumnKind::kBits && op != Op::kEqual && op != Op::kIn && op != Op::kIsNotNull)
        return std::nullopt;
    if (op == Op::kIsNotNull && (column.type.kind == ColumnKind::kFloat32 || column.type.kind == ColumnKind::kFloat64))
        return std::nullopt;
    for (std::uint32_t slot = bound_slot; slot < (comparison ? bound_slot + 1U : step.count); ++slot)
        if (!Constant(program, Operand(program, step, slot))) return std::nullopt;

    BlockIndexPlan plan{.index_id = index->id, .column = input.slot};
    if (comparison) {
        if (auto range = RangeForBound(program, Operand(program, step, bound_slot), column, parameters, op))
            plan.ranges.push_back(std::move(*range));
    } else if (op == Op::kBetween) {
        auto low = RangeForBound(program, Operand(program, step, 1U), column, parameters, Op::kGreaterEqual);
        auto high = RangeForBound(program, Operand(program, step, 2U), column, parameters, Op::kLessEqual);
        if (low && high && !IndexKeyLess(*high->high, *low->low)) {
            low->high = std::move(high->high);
            low->include_high = high->include_high;
            plan.ranges.push_back(std::move(*low));
        }
    } else if (op == Op::kIn) {
        for (std::uint32_t slot = 1U; slot < step.count; ++slot) {
            auto range = RangeForBound(program, Operand(program, step, slot), column, parameters, Op::kEqual);
            if (range) plan.ranges.push_back(std::move(*range));
        }
        std::sort(plan.ranges.begin(), plan.ranges.end(), [](const auto& a, const auto& b) { return IndexKeyLess(*a.low, *b.low); });
        const auto duplicates = std::unique(plan.ranges.begin(), plan.ranges.end(),
            [](const auto& a, const auto& b) { return a.low == b.low; });
        plan.ranges.erase(duplicates, plan.ranges.end());
    } else {
        plan.ranges.emplace_back();
    }
    return plan;
}

}  // namespace

BlockFilter::BlockFilter(const Geometry& geometry, const expr::Expression& where) : geometry_(geometry) {
    const auto& layout = geometry.layout();
    const RecordingSchema schema(layout.schema(), geometry.chunk_schema());
    plan_ = expr::PlanCondition(where, schema);
    block_columns_ = schema.block_used();
    reads_chunk_columns_ = schema.chunk_used();
    reads_positions_ = std::any_of(where.nodes.begin(), where.nodes.end(), [](const expr::Node& node) {
        return node.op == expr::Op::kPosX || node.op == expr::Op::kPosY || node.op == expr::Op::kPosZ;
    });
    needs_vars_ = std::any_of(block_columns_.begin(), block_columns_.end(),
        [&layout](std::size_t index) { return layout.FixedColumnAt(index) == nullptr; });
    block_.resize(layout.schema().columns.size());
}

void BlockFilter::Bind(std::vector<ColumnValue> parameters, std::uint64_t now_ms) {
    parameters_ = std::move(parameters);
    now_ms_ = now_ms;
}

std::optional<BlockIndexPlan> BlockFilter::IndexPlan(std::span<const TableIndexDefinition> definitions) const {
    if (definitions.empty() || !CanSkipRows(plan_.program())) return std::nullopt;
    return PlanConjunct(plan_.program(), plan_.program().root, geometry_.layout(), definitions, parameters_);
}

std::optional<ChunkCoord> LookupBlockPoint(const Geometry& geometry, const ChunkCoord& coord, std::size_t block) {
    const auto& config = geometry.config();
    const std::size_t width = config.chunk_width_blocks;
    const std::size_t height = config.chunk_height_blocks;
    const auto x = BlockCoordinate(coord.x, config.chunk_width_blocks, block % width);
    const auto y = BlockCoordinate(coord.y, config.chunk_height_blocks, (block / width) % height);
    const auto z = geometry.dims() == 3U ? BlockCoordinate(coord.z, config.chunk_depth_blocks, block / (width * height))
                                         : std::optional<std::int64_t>(0);
    if (!x || !y || !z) return std::nullopt;
    return ChunkCoord{*x, *y, *z};
}

void BlockFilter::PrepareChunk(const ChunkColumnState* chunk_columns) {
    if (!reads_chunk_columns_) return;
    const auto* stored = chunk_columns != nullptr ? chunk_columns : geometry_.default_chunk_columns().get();
    if (stored != nullptr) chunk_ = DecodeChunkColumns(geometry_.chunk_schema(), stored->bytes);
    else chunk_.clear();
}

bool BlockFilter::Matches(const ChunkCoord& coord, std::size_t block, std::span<const std::uint8_t> payload,
    const ChunkVars& vars) {
    const auto& layout = geometry_.layout();
    for (const auto index : block_columns_) {
        const auto& column = layout.schema().columns[index];
        const auto* fixed = layout.FixedColumnAt(index);
        auto& value = block_[index];
        if (fixed == nullptr) {
            const auto bytes = vars.Find(VarKey{.column_id = column.id, .block_index = static_cast<std::uint32_t>(block)});
            if (bytes.has_value()) value = DecodeVarValue(column, *bytes);
            else if (column.nullable) value = std::monostate{};
            else value = DecodeVarValue(column, {});
        } else if (fixed->validity != ChunkLayout::kNoValidity &&
                   ((payload[fixed->validity + block / 8U] >> (block % 8U)) & 1U) == 0U) {
            value = std::monostate{};
        } else {
            scratch_.assign((fixed->width + 7U) / 8U, 0U);
            ReadValueBits(payload.data(), fixed->values * 8U + block * fixed->width, scratch_.data(), fixed->width);
            value = DecodeColumnValue(column, scratch_.data());
        }
    }
    expr::Inputs inputs{.exists = true, .block = block_, .chunk = chunk_, .now = now_ms_, .parameters = parameters_};
    if (reads_positions_) {
        const auto point = LookupBlockPoint(geometry_, coord, block);
        if (!point) throw std::out_of_range("WHERE reads the position of a block outside the 64-bit coordinate range");
        inputs.x = point->x;
        inputs.y = point->y;
        inputs.z = point->z;
    }
    return expr::EvaluateCondition(plan_, inputs);
}

bool BlockFilter::MatchesIndexKey(std::size_t column, const IndexKey& key) const {
    const auto& value = block_[column];
    if (std::holds_alternative<std::monostate>(value)) return false;
    const auto& definition = geometry_.layout().schema().columns[column];
    const auto bytes = EncodeColumnValue(definition, value);
    IndexKey current;
    return AppendFixedIndexKey(definition, bytes.data(), &current) && current == key;
}

std::size_t BlockFilter::Apply(const ChunkCoord& coord, std::span<const std::uint8_t> payload,
    std::span<std::uint8_t> presence, const ChunkVars& vars, const ChunkColumnState* chunk_columns) {
    const auto& layout = geometry_.layout();
    const auto block_count = layout.block_count();
    if (presence.empty()) return 0U;
    if (payload.size() < layout.payload_bytes() || presence.size() < (block_count + 7U) / 8U)
        throw std::logic_error("a chunk state does not match the table's layout");
    PrepareChunk(chunk_columns);
    std::size_t kept = 0U;
    std::size_t evaluated = 0U;
    for (std::size_t block = 0U; block < block_count; ++block) {
        if (((presence[block / 8U] >> (block % 8U)) & 1U) == 0U) continue;
        if (evaluated++ % kBlocksPerCheck == 0U) CheckStatementCancellation();
        if (Matches(coord, block, payload, vars)) ++kept;
        else presence[block / 8U] = static_cast<std::uint8_t>(presence[block / 8U] & ~(1U << (block % 8U)));
    }
    return kept;
}

}  // namespace chunkdb
