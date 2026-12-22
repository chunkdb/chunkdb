#pragma once

#include <filesystem>
#include <string>
#include <string_view>

namespace chunkdb {

// A borrowed, NUL-terminated OS path. Converting to an owning filesystem
// path is reserved for callers that need component operations or diagnostics.
class NativeFilePath {
public:
    using Char = std::filesystem::path::value_type;
    using View = std::basic_string_view<Char>;

    NativeFilePath(const std::filesystem::path& path) noexcept : name_(path.c_str()), path_(&path) {}
    explicit NativeFilePath(const Char* name) noexcept : name_(name) {}
#ifdef _WIN32
    NativeFilePath(const Char* name, std::string_view narrow_root, const Char* suffix) noexcept
        : name_(name), narrow_root_(narrow_root), suffix_(suffix) {}
#endif

    [[nodiscard]] const Char* c_str() const noexcept { return name_; }
    [[nodiscard]] View native() const noexcept { return path_ ? View(path_->native()) : View(name_); }
    [[nodiscard]] std::filesystem::path path() const { return path_ ? *path_ : std::filesystem::path(name_); }
    [[nodiscard]] std::filesystem::path parent_path() const {
        if (path_) return path_->parent_path();
#ifdef _WIN32
        const auto end = native().find_last_of(L"/\\");
#else
        const auto end = native().rfind('/');
#endif
        // Generated WAL names always have a large-chunk directory component.
        return std::filesystem::path(native().substr(0, end));
    }
    [[nodiscard]] std::string string() const {
        if (path_) return path_->string();
#ifdef _WIN32
        if (suffix_) {
            // Generated coordinates and separators are ASCII. The store
            // converts the table root with path::string at admission.
            std::string result;
            const View suffix(suffix_);
            result.reserve(narrow_root_.size() + suffix.size());
            result.append(narrow_root_);
            for (const auto c : suffix) result.push_back(static_cast<char>(c));
            return result;
        }
        return std::filesystem::path(name_).string();
#else
        return name_;
#endif
    }

private:
    const Char* name_;
    const std::filesystem::path* path_ = nullptr;
#ifdef _WIN32
    std::string_view narrow_root_{};
    const Char* suffix_ = nullptr;
#endif
};

}  // namespace chunkdb
