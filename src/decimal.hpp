#pragma once

#include <charconv>
#include <cctype>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>

namespace chunkdb {

// One whole decimal value, with a leading minus only for signed types.
template <typename Integer>
[[nodiscard]] std::optional<Integer> ParseDecimal(std::string_view text) noexcept {
    if (text.empty()) return std::nullopt;
    Integer value = 0;
    const auto end = text.data() + text.size();
    const auto result = std::from_chars(text.data(), end, value, 10);
    if (result.ec != std::errc() || result.ptr != end) return std::nullopt;
    return value;
}

// Preserve the signed spelling accepted when classifying existing storage
// paths and writer PIDs. Command-line values and unsigned names use ParseDecimal.
[[nodiscard]] inline std::optional<std::int64_t> ParseStoredInt64(std::string_view text) noexcept {
    while (!text.empty() && std::isspace(static_cast<unsigned char>(text.front()))) text.remove_prefix(1U);
    if (text.starts_with('+')) {
        text.remove_prefix(1U);
        if (text.starts_with('-')) return std::nullopt;
    }
    return ParseDecimal<std::int64_t>(text);
}

template <typename Integer>
[[nodiscard]] Integer ParseBounded(std::string_view text, std::string_view name, Integer min, Integer max) {
    if (const auto value = ParseDecimal<Integer>(text); value && *value >= min && *value <= max)
        return *value;
    const auto expected = max == std::numeric_limits<Integer>::max()
        ? std::to_string(min) + " or more"
        : std::to_string(min) + " to " + std::to_string(max);
    throw std::invalid_argument("invalid " + std::string(name) + ": " + std::string(text) +
                                " (expected " + expected + ")");
}

}  // namespace chunkdb
