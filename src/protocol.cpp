#include "chunkdb/protocol.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <limits>
#include <stdexcept>

namespace chunkdb {

namespace {

std::string_view TrimTrailingCrLf(std::string_view line) {
    while (!line.empty() && (line.back() == '\n' || line.back() == '\r')) {
        line.remove_suffix(1);
    }
    return line;
}

}  // namespace

bool Protocol::CommandEquals(std::string_view actual, std::string_view expected_upper) noexcept {
    if (actual.size() != expected_upper.size()) {
        return false;
    }

    for (std::size_t i = 0; i < actual.size(); ++i) {
        const char upper = static_cast<char>(
            std::toupper(static_cast<unsigned char>(actual[i])));
        if (upper != expected_upper[i]) {
            return false;
        }
    }

    return true;
}

std::string Protocol::SimpleString(std::string_view text) {
    return "+" + std::string(text) + "\r\n";
}

std::string Protocol::Error(std::string_view code, std::string_view message) {
    return Error(code, message, {});
}

std::string Protocol::Error(
    std::string_view code, std::string_view message,
    std::initializer_list<std::pair<std::string_view, std::string_view>> fields) {
    return ErrorWithFields(code, message, {fields.begin(), fields.size()});
}

std::string Protocol::ErrorWithFields(std::string_view code, std::string_view message,
    std::span<const std::pair<std::string_view, std::string_view>> fields) {
    std::string result = "-ERR " + std::string(code);
    constexpr char hex[] = "0123456789ABCDEF";
    for (const auto& [key, value] : fields) {
        if (key.empty() || !std::all_of(key.begin(), key.end(), [](unsigned char c) {
                return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_';
            })) throw std::invalid_argument("invalid protocol error key");
        result += ' ';
        result += key;
        result += '=';
        for (const unsigned char byte : value) {
            if (byte <= 0x20U || byte == '%' || byte == '=' || byte >= 0x7FU) {
                result += '%';
                result += hex[byte >> 4U];
                result += hex[byte & 15U];
            } else result += static_cast<char>(byte);
        }
    }
    if (std::none_of(fields.begin(), fields.end(), [](const auto& field) { return field.first == "reason"; })) {
        result += " reason=";
        for (const unsigned char byte : code) result += static_cast<char>(std::tolower(byte));
    }
    if (!message.empty()) {
        result += ' ';
        for (const unsigned char byte : message)
            result += byte < 0x20U || byte == 0x7FU ? ' ' : static_cast<char>(byte);
    }
    result += "\r\n";
    return result;
}

std::string Protocol::Bulk(std::string_view payload) {
    return "$" + std::to_string(payload.size()) + "\r\n" + std::string(payload) + "\r\n";
}

void Protocol::AppendBulk(std::string& out, std::string_view bytes) {
    out += '$';
    out += std::to_string(bytes.size());
    out += "\r\n";
    out += bytes;
    out += "\r\n";
}

void Protocol::AppendInteger(std::string& out, std::int64_t value) {
    out += ':';
    out += std::to_string(value);
    out += "\r\n";
}

void Protocol::AppendInteger(std::string& out, std::uint64_t value) {
    std::array<char, 1U + std::numeric_limits<std::uint64_t>::digits10 + 1U + 2U> bytes;
    bytes.front() = value > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) ? '(' : ':';
    auto end = std::to_chars(bytes.data() + 1U, bytes.data() + bytes.size() - 2U, value).ptr;
    *end++ = '\r';
    *end++ = '\n';
    out.append(bytes.data(), static_cast<std::size_t>(end - bytes.data()));
}

namespace {

template <typename Float>
void AppendFloating(std::string& out, Float value) {
    out += ',';
    if (std::isnan(value)) {
        out += "nan";
    } else if (std::isinf(value)) {
        out += value < 0 ? "-inf" : "inf";
    } else {
        std::array<char, 64> text{};
        const auto result = std::to_chars(text.data(), text.data() + text.size(), value);
        out.append(text.data(), result.ptr);
    }
    out += "\r\n";
}

}  // namespace

void Protocol::AppendDouble(std::string& out, double value) {
    AppendFloating(out, value);
}

void Protocol::AppendFloat(std::string& out, float value) {
    AppendFloating(out, value);
}

void Protocol::AppendBoolean(std::string& out, bool value) {
    out += value ? "#t\r\n" : "#f\r\n";
}

void Protocol::AppendNull(std::string& out) {
    out += "_\r\n";
}

void Protocol::AppendArrayHeader(std::string& out, std::size_t items) {
    out += '*';
    out += std::to_string(items);
    out += "\r\n";
}

void Protocol::AppendMapHeader(std::string& out, std::size_t pairs) {
    out += '%';
    out += std::to_string(pairs);
    out += "\r\n";
}

void Protocol::AppendValue(std::string& out, const ColumnValue& value) {
    std::visit([&](const auto& v) {
        using T = std::decay_t<decltype(v)>;
        if constexpr (std::is_same_v<T, std::monostate>) AppendNull(out);
        else if constexpr (std::is_same_v<T, bool>) AppendBoolean(out, v);
        else if constexpr (std::is_same_v<T, float>) AppendFloat(out, v);
        else if constexpr (std::is_same_v<T, double>) AppendDouble(out, v);
        else if constexpr (std::is_integral_v<T>) AppendInteger(out, v);
        else if constexpr (std::is_same_v<T, std::string>) AppendBulk(out, v);
        else if constexpr (std::is_same_v<T, BytesValue>)
            AppendBulk(out, {reinterpret_cast<const char*>(v.bytes.data()), v.bytes.size()});
        else if constexpr (std::is_same_v<T, BitsValue>) {
            if (v.digits.empty() || v.digits.size() > 65535U || v.digits.find_first_not_of("01") != std::string::npos)
                throw std::invalid_argument("invalid bits value");
            const auto size = (v.digits.size() + 7U) / 8U;
            out += '$'; out += std::to_string(size); out += "\r\n";
            for (std::size_t byte = 0; byte < size; ++byte) {
                unsigned value_byte = 0U;
                for (std::size_t bit = 0; bit < 8U && byte * 8U + bit < v.digits.size(); ++bit)
                    if (v.digits[byte * 8U + bit] == '1') value_byte |= 1U << bit;
                out += static_cast<char>(value_byte);
            }
            out += "\r\n";
        }
    }, value);
}
void Protocol::AppendColumns(std::string& out, const std::vector<Column>& columns) {
    AppendArrayHeader(out, columns.size());
    for (const auto& column : columns) {
        AppendMapHeader(out, 6);
        AppendBulk(out, "id"); AppendInteger(out, static_cast<std::uint64_t>(column.id));
        AppendBulk(out, "name"); AppendBulk(out, column.name);
        AppendBulk(out, "type"); AppendBulk(out, ColumnTypeName(column.type));
        AppendBulk(out, "null"); AppendBoolean(out, column.nullable);
        AppendBulk(out, "required"); AppendBoolean(out, column.required);
        AppendBulk(out, "default");
        if (!column.has_default) AppendNull(out);
        else if (column.default_commit_time) AppendBulk(out, "COMMIT_TIME");
        else AppendValue(out, IsFixedWidth(column.type.kind)
            ? DecodeColumnValue(column, column.default_value.data()) : DecodeVarValue(column, column.default_value));
    }
}

std::optional<std::size_t> Protocol::ParseFrameHeader(std::string_view line) {
    line = TrimTrailingCrLf(line);
    if (line == "$-1") {
        return std::nullopt;
    }
    std::uint64_t length = 0;
    const auto* begin = line.data() + 1;
    const auto* end = line.data() + line.size();
    if (line.size() < 2 || line.front() != '$' || line[1] == '+' || line[1] == '-') {
        throw std::invalid_argument("expected a parameter frame $<length> or $-1");
    }
    const auto result = std::from_chars(begin, end, length, 10);
    if (result.ec != std::errc() || result.ptr != end) {
        throw std::invalid_argument("expected a parameter frame $<length> or $-1");
    }
    return static_cast<std::size_t>(length);
}

}  // namespace chunkdb
