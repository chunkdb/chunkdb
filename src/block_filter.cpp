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

std::span<const std::uint8_t> KeyBytes(std::string_view value) {
    return {reinterpret_cast<const std::uint8_t*>(value.data()), value.size()};
}

std::optional<IndexKeyRange> RangeForBound(const Program& program, std::uint32_t operand, const Column& column,
    std::span<const ColumnValue> parameters, Op op, std::uint32_t prefix) {
    if (prefix != 0U) {
        const auto bound = expr::detail::VarIndexBound(program, operand, parameters);
        if (!bound) return std::nullopt;
        IndexKey key;
        AppendVarIndexKey(KeyBytes(*bound), prefix, &key);
        // A full prefix can represent values on either side of the bound.
        // Only the full-value residual can apply a strict comparison there.
        const bool shared = bound->size() >= prefix;
        if (op == Op::kEqual) return IndexKeyRange{.low = key, .high = std::move(key)};
        if (op == Op::kGreater || op == Op::kGreaterEqual)
            return IndexKeyRange{.low = std::move(key), .include_low = shared || op == Op::kGreaterEqual};
        return IndexKeyRange{.high = std::move(key), .include_high = shared || op == Op::kLessEqual};
    }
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

void IntersectRanges(std::vector<IndexKeyRange>& ranges, const IndexKeyRange& other) {
    for (auto& range : ranges) {
        if (other.low) {
            if (!range.low || IndexKeyLess(*range.low, *other.low)) {
                range.low = other.low;
                range.include_low = other.include_low;
            } else if (*range.low == *other.low) range.include_low &= other.include_low;
        }
        if (other.high) {
            if (!range.high || IndexKeyLess(*other.high, *range.high)) {
                range.high = other.high;
                range.include_high = other.include_high;
            } else if (*range.high == *other.high) range.include_high &= other.include_high;
        }
    }
    std::erase_if(ranges, [](const auto& range) {
        return range.low && range.high && (IndexKeyLess(*range.high, *range.low) ||
            (*range.high == *range.low && (!range.include_low || !range.include_high)));
    });
}

std::optional<BlockIndexPlan> PlanConjunct(const Program& program, std::uint32_t node, const ChunkLayout& layout,
    std::span<const TableIndexDefinition> definitions, std::span<const ColumnValue> parameters,
    const std::function<void(std::size_t)>& reserve_ranges, bool& reserved_prefix) {
    const auto& step = program.steps[node];
    auto op = step.op;
    if (op == Op::kAnd) {
        std::optional<BlockIndexPlan> selected;
        for (std::uint32_t slot = 0U; slot < step.count; ++slot) {
            auto plan = PlanConjunct(program, Operand(program, step, slot), layout, definitions, parameters,
                reserve_ranges, reserved_prefix);
            if (!plan) continue;
            if (!selected) selected = std::move(plan);
            else if (plan->index_id == selected->index_id) {
                if (plan->ranges.empty()) selected->ranges.clear();
                else if (plan->ranges.size() == 1U) IntersectRanges(selected->ranges, plan->ranges.front());
            }
            if (selected->prefix == 0U || selected->ranges.empty()) break;
        }
        return selected;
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
    const auto index = std::find_if(definitions.begin(), definitions.end(),
        [&](const auto& definition) { return definition.column_id == column.id; });
    if (index == definitions.end()) return std::nullopt;
    if (column.type.kind == ColumnKind::kBits && op != Op::kEqual && op != Op::kIn && op != Op::kIsNotNull)
        return std::nullopt;
    if (op == Op::kIsNotNull && (column.type.kind == ColumnKind::kFloat32 || column.type.kind == ColumnKind::kFloat64))
        return std::nullopt;
    for (std::uint32_t slot = bound_slot; slot < (comparison ? bound_slot + 1U : step.count); ++slot)
        if (!Constant(program, Operand(program, step, slot))) return std::nullopt;

    const auto prefix = index->prefix;
    if (prefix != 0U && reserve_ranges && !reserved_prefix) {
        const auto widest = std::max_element(definitions.begin(), definitions.end(),
            [](const auto& a, const auto& b) { return a.prefix < b.prefix; })->prefix;
        // IN can retain two keys per item before deduplication. Allow for
        // the range vectors growing while AND keeps earlier ranges alive.
        const auto range_bytes = 4U * sizeof(IndexKeyRange) + 2U * (IndexPrefixKeyBytes(widest) + 2U * sizeof(void*));
        reserve_ranges(program.steps.size() * range_bytes);
        reserved_prefix = true;
    }
    const auto* fixed = layout.FixedColumnAt(input.slot);
    BlockIndexPlan plan{.index_id = index->id, .column = input.slot, .prefix = prefix,
        .key_bytes = fixed ? (fixed->width + 7U) / 8U : IndexPrefixKeyBytes(prefix)};
    const auto range_for = [&](std::uint32_t slot, Op comparison_op) {
        return RangeForBound(program, Operand(program, step, slot), column, parameters, comparison_op, prefix);
    };
    if (comparison) {
        if (auto range = range_for(bound_slot, op))
            plan.ranges.push_back(std::move(*range));
    } else if (op == Op::kBetween) {
        auto low = range_for(1U, Op::kGreaterEqual);
        auto high = range_for(2U, Op::kLessEqual);
        if (low && high && !IndexKeyLess(*high->high, *low->low)) {
            low->high = std::move(high->high);
            low->include_high = high->include_high;
            plan.ranges.push_back(std::move(*low));
        }
    } else if (op == Op::kIn) {
        for (std::uint32_t slot = 1U; slot < step.count; ++slot) {
            auto range = range_for(slot, Op::kEqual);
            if (range) plan.ranges.push_back(std::move(*range));
        }
        std::sort(plan.ranges.begin(), plan.ranges.end(), [](const auto& a, const auto& b) { return IndexKeyLess(*a.low, *b.low); });
        const auto duplicates = std::unique(plan.ranges.begin(), plan.ranges.end(),
            [](const auto& a, const auto& b) { return a.low == b.low; });
        plan.ranges.erase(duplicates, plan.ranges.end());
    } else {
        plan.ranges.emplace_back();
    }
    if (prefix == 0U) plan.decided = node;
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

std::optional<BlockIndexPlan> BlockFilter::IndexPlan(std::span<const TableIndexDefinition> definitions,
    const std::function<void(std::size_t)>& reserve_ranges, std::string_view* no_plan) const {
    const auto none = [no_plan](std::string_view why) -> std::optional<BlockIndexPlan> {
        if (no_plan != nullptr) *no_plan = why;
        return std::nullopt;
    };
    if (definitions.empty()) return none("the table has no ready index");
    if (!CanSkipRows(plan_.program()))
        return none("integer arithmetic in WHERE can fail, so the read evaluates every block");
    bool reserved_prefix = false;
    auto plan = PlanConjunct(plan_.program(), plan_.program().root, geometry_.layout(), definitions, parameters_,
        reserve_ranges, reserved_prefix);
    if (!plan) return none("no comparison joined by AND in WHERE can use an index of the table");
    return plan;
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

bool BlockFilter::MatchesIndexKey(const BlockIndexPlan& plan, const IndexKey& key) const {
    const auto& value = block_[plan.column];
    if (std::holds_alternative<std::monostate>(value)) return false;
    IndexKey current;
    if (plan.prefix != 0U) {
        const auto* text = std::get_if<std::string>(&value);
        const auto bytes = text ? KeyBytes(*text) : std::span<const std::uint8_t>(std::get<BytesValue>(value).bytes);
        AppendVarIndexKey(bytes, plan.prefix, &current);
        return current == key;
    }
    const auto& definition = geometry_.layout().schema().columns[plan.column];
    const auto bytes = EncodeColumnValue(definition, value);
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
