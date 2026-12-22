#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace chunkdb::BitCodec {

[[nodiscard]] bool IsBitString(std::string_view bits) noexcept;
[[nodiscard]] std::string ExtractBits(
    const std::vector<std::uint8_t>& data,
    std::size_t bit_offset,
    std::size_t bit_count);
void WriteBits(std::vector<std::uint8_t>& data, std::size_t bit_offset, std::string_view bits);

namespace detail {
// For callers that have already checked or generated the binary digits.
// The destination range is still checked before modifying data.
void WriteValidatedBits(std::vector<std::uint8_t>& data, std::size_t bit_offset, std::string_view bits);
}  // namespace detail

}  // namespace chunkdb::BitCodec
