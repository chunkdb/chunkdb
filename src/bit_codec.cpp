#include "chunkdb/bit_codec.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <stdexcept>

namespace chunkdb::BitCodec {

namespace {

const std::array<std::array<char, 8>, 256>& ByteToBitCharsLsb() {
    static const std::array<std::array<char, 8>, 256> table = [] {
        std::array<std::array<char, 8>, 256> built{};
        for (std::size_t value = 0; value < built.size(); ++value) {
            for (std::size_t bit = 0; bit < 8; ++bit) {
                built[value][bit] = ((value >> bit) & 1U) != 0U ? '1' : '0';
            }
        }
        return built;
    }();
    return table;
}

unsigned ParseBitsLsb(const char* bits, std::size_t count) noexcept {
    unsigned value = 0U;
    for (std::size_t bit = 0; bit < count; ++bit) {
        value |= static_cast<unsigned>(bits[bit] == '1') << bit;
    }
    return value;
}

void WritePartialByte(std::uint8_t& byte, std::size_t shift, const char* bits, std::size_t count) noexcept {
    const auto mask = ((1U << count) - 1U) << shift;
    byte = static_cast<std::uint8_t>((byte & ~mask) | (ParseBitsLsb(bits, count) << shift));
}

}  // namespace

bool IsBitString(std::string_view bits) noexcept {
    for (const char c : bits) {
        if (c != '0' && c != '1') {
            return false;
        }
    }
    return true;
}

std::string ExtractBits(
    const std::vector<std::uint8_t>& data,
    std::size_t bit_offset,
    std::size_t bit_count) {
    if (bit_count == 0) {
        return {};
    }
    const std::size_t total_bits = data.size() * 8U;
    if (bit_offset > total_bits || bit_count > total_bits - bit_offset) {
        throw std::out_of_range("bit range out of bounds");
    }

    std::string result(bit_count, '0');
    const auto& lut = ByteToBitCharsLsb();

    const auto* in = data.data() + bit_offset / 8U;
    auto* out = result.data();
    const auto shift = bit_offset % 8U;
    const auto whole = bit_count / 8U;
    if (shift == 0U) {
        for (std::size_t i = 0; i < whole; ++i)
            std::memcpy(out + 8U * i, lut[in[i]].data(), 8U);
    } else {
        for (std::size_t i = 0; i < whole; ++i) {
            const auto window = static_cast<unsigned>(in[i]) | (static_cast<unsigned>(in[i + 1U]) << 8U);
            const auto byte = static_cast<std::uint8_t>(window >> shift);
            std::memcpy(out + 8U * i, lut[byte].data(), 8U);
        }
    }

    const auto tail = bit_count % 8U;
    if (tail != 0U) {
        // At the end of the payload there may be no next byte.
        auto window = static_cast<unsigned>(in[whole]);
        if (shift + tail > 8U) window |= static_cast<unsigned>(in[whole + 1U]) << 8U;
        const auto byte = static_cast<std::uint8_t>(window >> shift);
        std::memcpy(out + 8U * whole, lut[byte].data(), tail);
    }
    return result;
}

void WriteBits(std::vector<std::uint8_t>& data, std::size_t bit_offset, std::string_view bits) {
    if (!IsBitString(bits)) {
        throw std::invalid_argument("bits must contain only 0 or 1");
    }
    detail::WriteValidatedBits(data, bit_offset, bits);
}

void detail::WriteValidatedBits(std::vector<std::uint8_t>& data, std::size_t bit_offset, std::string_view bits) {
    const std::size_t total_bits = data.size() * 8U;
    if (bit_offset > total_bits || bits.size() > total_bits - bit_offset) {
        throw std::out_of_range("bit range out of bounds");
    }

    if (bits.empty()) {
        return;
    }

    auto* out = data.data() + bit_offset / 8U;
    const auto shift = bit_offset % 8U;
    if (shift != 0U) {
        const auto count = std::min(8U - shift, bits.size());
        WritePartialByte(*out++, shift, bits.data(), count);
        bits.remove_prefix(count);
    }

    while (bits.size() >= 8U) {
        *out++ = static_cast<std::uint8_t>(ParseBitsLsb(bits.data(), 8U));
        bits.remove_prefix(8U);
    }
    if (!bits.empty()) WritePartialByte(*out, 0U, bits.data(), bits.size());
}

}  // namespace chunkdb::BitCodec
