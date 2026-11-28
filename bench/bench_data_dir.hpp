#pragma once

#include <chrono>
#include <filesystem>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace chunkdb::bench {

// A unique candidate under the requested parent. Creating the candidate
// atomically is what establishes ownership, even if two names collide.
inline std::filesystem::path WorkspacePath(std::filesystem::path parent, std::string_view prefix) {
    if (parent.empty()) {
        parent = std::filesystem::temp_directory_path();
    } else {
        std::filesystem::create_directories(parent);
    }
    const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    return parent / (std::string(prefix) + "-" + std::to_string(now) + "-" + std::to_string(std::random_device{}()));
}

class OwnedDataDir {
  public:
    explicit OwnedDataDir(std::filesystem::path path, bool keep = false)
        : path_(std::move(path)), keep_(keep) {
        if (!std::filesystem::create_directory(path_)) {
            throw std::runtime_error(path_.string() + " already exists");
        }
    }
    ~OwnedDataDir() {
        if (keep_) {
            return;
        }
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
        if (ec) {
            std::cerr << "warning: could not remove " << path_ << ": " << ec.message() << '\n';
        }
    }
    OwnedDataDir(const OwnedDataDir&) = delete;
    OwnedDataDir& operator=(const OwnedDataDir&) = delete;

    [[nodiscard]] const std::filesystem::path& path() const { return path_; }

  private:
    std::filesystem::path path_;
    bool keep_ = false;
};

}  // namespace chunkdb::bench
