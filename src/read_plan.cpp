#include "read_plan.hpp"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <stdexcept>

#include "chunkdb/protocol.hpp"
#include "chunkdb/schema.hpp"
#include "area_cursor.hpp"
#include "secondary_index.hpp"

namespace chunkdb {

namespace {

// A rectangle of at most this many chunks is read by coordinate.
constexpr std::size_t kSmallBlockSelectionChunks = 16U;

std::string_view ReasonInWords(std::string_view reason) {
    if (reason == "statement_scans") return "this statement always reads by coordinate";
    if (reason == "no_condition") return "without WHERE the read returns every block of the rectangle";
    if (reason == "small_selection") return "a rectangle of at most 16 chunks is read by coordinate";
    if (reason == "end_of_area") return "AFTER names the last chunk of the selection";
    if (reason == "index_unavailable") return "the index cannot be read now";
    if (reason == "index_candidate_limit") return "the page covers more than 16384 chunks";
    throw std::logic_error("a scan without a known reason");
}

void AppendRange(std::string& reply, const Column& column, const IndexKeyRange& range) {
    const auto bound = [&](std::string_view name, const std::optional<IndexKey>& key) {
        Protocol::AppendBulk(reply, name);
        if (key) Protocol::AppendValue(reply, IndexKeyValue(column, *key));
        else Protocol::AppendNull(reply);
    };
    Protocol::AppendMapHeader(reply, 4U);
    bound("low", range.low);
    Protocol::AppendBulk(reply, "include_low");
    Protocol::AppendBoolean(reply, range.include_low);
    bound("high", range.high);
    Protocol::AppendBulk(reply, "include_high");
    Protocol::AppendBoolean(reply, range.include_high);
}

}  // namespace

std::string_view CoordinateReadReason(const cql::GetArea& get, const ChunkAreaSelector& chunks, bool value_lookup) {
    if (!get.blocks) return "statement_scans";
    if (!get.where) return "no_condition";
    if (!detail::AreaRequestedExceeds(chunks, kSmallBlockSelectionChunks)) return "small_selection";
    if (!value_lookup && !get.allow_scan) return kOptionOff;
    return {};
}

ScanChoice ChooseScan(const IndexOutlook& index) {
    if (index.over_limit)
        return {.reason = "index_candidate_limit", .needs_permission = true, .refused = !index.allow_scan};
    if (index.serves) return {};
    // A scan has another order, so it cannot continue an indexed page.
    return {.reason = index.planned || index.indexed_cursor ? "index_unavailable" : "no_index",
        .needs_permission = true, .refused = !index.allow_scan || index.indexed_cursor};
}

std::string_view OptionOffDetail(const ScanChoice& with_option) {
    if (with_option.reason.empty())
        return "an index fits, and the HELLO option block_value_lookup or ALLOW SCAN lets the read use it";
    if (with_option.reason == "no_index")
        return "no index fits, so with the HELLO option block_value_lookup the read would need ALLOW SCAN";
    return "an index fits but cannot serve this page, so with the HELLO option block_value_lookup the read would need ALLOW SCAN";
}

std::string ExplainReply(std::string_view line, const ChunkLayout& layout,
    std::span<const TableIndexDefinition> definitions, const ReadExplanation& read) {
    const auto& reason = read.scan.reason;
    const bool indexed = reason.empty();
    if (indexed && read.index == nullptr) throw std::logic_error("an indexed read without an index");

    std::string reply;
    const auto text = [&reply](std::string_view name, std::string_view value) {
        Protocol::AppendBulk(reply, name);
        if (value.empty()) Protocol::AppendNull(reply);
        else Protocol::AppendBulk(reply, value);
    };
    Protocol::AppendMapHeader(reply, 9U);
    text("statement", read.statement);
    text("table", read.table);
    text("access", indexed ? "index" : "scan");
    Protocol::AppendBulk(reply, "index");
    if (read.index != nullptr) {
        const auto& plan = *read.index;
        const auto definition = std::find_if(definitions.begin(), definitions.end(),
            [&](const auto& candidate) { return candidate.id == plan.index_id; });
        if (definition == definitions.end()) throw std::logic_error("a planned index has no definition");
        const auto& column = layout.schema().columns[plan.column];
        Protocol::AppendMapHeader(reply, 4U);
        text("name", definition->name);
        text("column", column.name);
        Protocol::AppendBulk(reply, "prefix");
        if (plan.prefix != 0U) Protocol::AppendInteger(reply, static_cast<std::uint64_t>(plan.prefix));
        else Protocol::AppendNull(reply);
        Protocol::AppendBulk(reply, "ranges");
        Protocol::AppendArrayHeader(reply, plan.ranges.size());
        for (const auto& range : plan.ranges) AppendRange(reply, column, range);
    } else {
        Protocol::AppendNull(reply);
    }
    std::optional<std::string> residual;
    if (read.where != nullptr)
        residual = expr::ConditionText(line, *read.where, indexed ? read.index->decided : std::nullopt);
    text("residual", residual ? std::string_view(*residual) : std::string_view{});
    text("reason", reason);
    text("detail", indexed ? std::string_view{} : read.detail.empty() ? ReasonInWords(reason) : read.detail);
    text("allow_scan", read.scan.needs_permission ? "needed"
        : indexed && read.may_exceed_limit ? "on_index_limit" : "not_needed");
    Protocol::AppendBulk(reply, "refused");
    Protocol::AppendBoolean(reply, read.scan.refused);
    return reply;
}

}  // namespace chunkdb
