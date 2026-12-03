#pragma once

#include <array>
#include <string>

#include "chunkdb/chunk_store.hpp"
#include "native_file_path.hpp"

namespace chunkdb {

// Each flush owns its inline name. A thread reuses the overflow capacity
// for long table roots, with nested flushes borrowing separate storage.
class WalPathBuffer {
public:
    WalPathBuffer(const std::filesystem::path& data_dir, const Geometry& geometry, const ChunkCoord& coord);
    ~WalPathBuffer();
    WalPathBuffer(const WalPathBuffer&) = delete;
    WalPathBuffer& operator=(const WalPathBuffer&) = delete;

    [[nodiscard]] NativeFilePath name() const noexcept {
        return NativeFilePath(overflow_.empty() ? inline_.data() : overflow_.c_str());
    }
#ifdef _WIN32
    [[nodiscard]] NativeFilePath name(std::string_view narrow_root, std::size_t root_length) const noexcept {
        const auto* path = name().c_str();
        return NativeFilePath(path, narrow_root, path + root_length);
    }
#endif

private:
    std::array<NativeFilePath::Char, 512U> inline_;
    std::filesystem::path::string_type overflow_{};
};

inline NativeFilePath ChunkStore::WalPathName(const WalPathBuffer& buffer) const noexcept {
#ifdef _WIN32
    return buffer.name(data_dir_narrow_, data_dir_.native().size());
#else
    return buffer.name();
#endif
}

}  // namespace chunkdb
