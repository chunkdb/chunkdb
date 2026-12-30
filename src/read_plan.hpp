#pragma once

#include <cstddef>
#include <span>
#include <string>
#include <string_view>

#include "chunkdb/area_selector.hpp"
#include "chunkdb/chunk_layout.hpp"
#include "chunkdb/chunk_store.hpp"
#include "block_filter.hpp"
#include "cql.hpp"
#include "expr.hpp"

// How a read with WHERE finds its blocks: through an index, or by walking
// chunk coordinates. The reads decide with these functions, and EXPLAIN runs
// the same reads up to that decision and reports it.
namespace chunkdb {

// The most positions an indexed page of an area may cover or examine.
inline constexpr std::size_t kBlockLookupSeekPositions = 16384U;

// Why a read walks coordinates. No reason: it uses an index.
struct ScanChoice {
    std::string_view reason{};
    // The walk is permitted only by ALLOW SCAN.
    bool needs_permission = false;
    // The read fails with `reason` instead.
    bool refused = false;
};

// Why GET AREA or GET BLOCKS with TO walks coordinates without looking for an
// index. Empty when it looks for one; ChooseScan then decides. `value_lookup`
// is the session's HELLO option block_value_lookup.
[[nodiscard]] std::string_view CoordinateReadReason(const cql::GetArea& get, const ChunkAreaSelector& chunks,
    bool value_lookup);

// What a read that looks for an index knows about it.
struct IndexOutlook {
    // WHERE gives bounds of an index that this page may use.
    bool planned = false;
    // AFTER continues an indexed page, which only its own index can do.
    bool indexed_cursor = false;
    // The index can be read.
    bool serves = false;
    // The page exceeds what one indexed page may examine.
    bool over_limit = false;
    bool allow_scan = false;
};
[[nodiscard]] ScanChoice ChooseScan(const IndexOutlook& index);

inline constexpr std::string_view kOptionOff = "option_off";
// The detail of kOptionOff. `with_option` is what the same read would choose
// with the option on and without ALLOW SCAN.
[[nodiscard]] std::string_view OptionOffDetail(const ScanChoice& with_option);

// What EXPLAIN reports of a read. The pointers may be null: without WHERE and
// without an index that fits it.
struct ReadExplanation {
    std::string_view statement{};
    std::string_view table{};
    const expr::Expression* where = nullptr;
    const BlockIndexPlan* index = nullptr;
    ScanChoice scan{};
    // `reason` in words, where the read knows more than the reason says.
    std::string_view detail{};
    // Only visiting the index tells whether the page stays within its limit.
    bool may_exceed_limit = false;
};
// The reply. `line` is the statement as sent, which holds the text of WHERE.
[[nodiscard]] std::string ExplainReply(std::string_view line, const ChunkLayout& layout,
    std::span<const TableIndexDefinition> definitions, const ReadExplanation& read);

}  // namespace chunkdb
