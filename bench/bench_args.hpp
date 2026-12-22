#pragma once

#include <charconv>
#include <cstddef>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>

namespace chunkdb::bench {

// A decimal flag with no sign, whitespace or trailing characters.
template <typename UInt = std::size_t>
UInt ParseSize(std::string_view text, const char* flag, UInt min = 1, UInt max = std::numeric_limits<UInt>::max()) {
    if (!text.empty()) {
        UInt value = 0;
        const auto end = text.data() + text.size();
        const auto result = std::from_chars(text.data(), end, value);
        if (result.ec == std::errc{} && result.ptr == end && value >= min && value <= max) {
            return value;
        }
    }
    throw std::invalid_argument(std::string("invalid ") + flag + " value: " + std::string(text) +
                                " (expected " + std::to_string(min) + " to " + std::to_string(max) + ")");
}

}  // namespace chunkdb::bench
