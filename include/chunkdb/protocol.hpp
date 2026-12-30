#pragma once

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include "chunkdb/schema.hpp"

namespace chunkdb {

class Protocol {
  public:
    static void AppendValue(std::string& out, const ColumnValue& value);
    static void AppendColumns(std::string& out, const std::vector<Column>& columns);
    [[nodiscard]] static bool CommandEquals(std::string_view actual, std::string_view expected_upper) noexcept;

    [[nodiscard]] static std::string SimpleString(std::string_view text);
    [[nodiscard]] static std::string Error(std::string_view code, std::string_view message);
    // Metadata precedes diagnostic text. Values percent-escape whitespace,
    // '%' and '=' so external names cannot introduce fields or RESP lines.
    [[nodiscard]] static std::string Error(
        std::string_view code, std::string_view message,
        std::initializer_list<std::pair<std::string_view, std::string_view>> fields);
    // The same with fields that are counted only when it runs.
    [[nodiscard]] static std::string ErrorWithFields(std::string_view code, std::string_view message,
        std::span<const std::pair<std::string_view, std::string_view>> fields);
    [[nodiscard]] static std::string Bulk(std::string_view payload);

    // RESP3 value types (docs/protocol/reply-encoding.md), appended to `out`.
    static void AppendBulk(std::string& out, std::string_view bytes);
    // `:<n>` in the int64 range, RESP3 `(<n>` above it.
    static void AppendInteger(std::string& out, std::int64_t value);
    static void AppendInteger(std::string& out, std::uint64_t value);
    // `,<n>`, the shortest form that reads back as the same double, or
    // `inf`, `-inf`, `nan`.
    static void AppendDouble(std::string& out, double value);
    static void AppendFloat(std::string& out, float value);
    // `#t` or `#f`.
    static void AppendBoolean(std::string& out, bool value);
    // `_`: NULL, or an absent block.
    static void AppendNull(std::string& out);
    // `*<n>` and `%<n>`: the header of an array of n items, of a map of n
    // pairs.
    static void AppendArrayHeader(std::string& out, std::size_t items);
    static void AppendMapHeader(std::string& out, std::size_t pairs);
    // A parameter frame header after a statement: the length of the
    // value, or std::nullopt for `$-1` (NULL). Throws std::invalid_argument
    // for anything else.
    [[nodiscard]] static std::optional<std::size_t> ParseFrameHeader(std::string_view line);
};

}  // namespace chunkdb
