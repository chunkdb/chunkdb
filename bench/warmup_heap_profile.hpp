#pragma once

#include <cstddef>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <string_view>

namespace chunkdb::bench {

inline std::string WarmupHeapProfilePath(std::string_view prefix, std::size_t run, std::string_view phase) {
    return std::string(prefix) + ".run-" + std::to_string(run) + "." + std::string(phase) + ".heap";
}

inline void WriteWarmupHeapProfile(const std::string& path, std::string_view profile) {
    if (!profile.starts_with("heap profile: ")) {
        throw std::runtime_error("missing heap profile for " + path);
    }
    std::FILE* file = std::fopen(path.c_str(), "w+bx");
    if (file == nullptr) {
        throw std::runtime_error("cannot create heap profile " + path);
    }
    const auto written = std::fwrite(profile.data(), 1, profile.size(), file);
    const int closed = std::fclose(file);
    if (written != profile.size() || closed != 0) {
        throw std::runtime_error("cannot write heap profile " + path);
    }
}

}  // namespace chunkdb::bench
