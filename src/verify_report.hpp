#pragma once

#include <filesystem>
#include <ostream>
#include <string>

namespace chunkdb {

// Emits `text` as a double-quoted token with C-style escapes, so a path or
// detail containing spaces, quotes, or control characters cannot break the
// one-finding-per-line, space-separated field format.
[[nodiscard]] inline std::string QuoteToken(const std::string& text) {
    std::string out;
    out.reserve(text.size() + 2);
    out.push_back('"');
    for (const unsigned char ch : text) {
        switch (ch) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (ch < 0x20 || ch == 0x7F) {
                    static const char* kHex = "0123456789abcdef";
                    out += "\\x";
                    out.push_back(kHex[ch >> 4]);
                    out.push_back(kHex[ch & 0x0F]);
                } else {
                    out.push_back(static_cast<char>(ch));
                }
        }
    }
    out.push_back('"');
    return out;
}

// Writes one finding in the format of verify.hpp.
inline void WriteVerifyFinding(std::ostream& out, const char* level, const std::string& code,
    const std::filesystem::path& path, const std::string& detail) {
    out << "VERIFY " << level << " " << code << " " << QuoteToken(path.string());
    if (!detail.empty()) out << " " << QuoteToken(detail);
    out << "\n";
}

}  // namespace chunkdb
