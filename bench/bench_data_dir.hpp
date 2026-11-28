#pragma once

#include <filesystem>
#include <memory>
#include <string_view>

namespace chunkdb::bench {

// A unique candidate under the requested parent. Creating the candidate
// atomically is what establishes ownership, even if two names collide.
std::filesystem::path WorkspacePath(std::filesystem::path parent, std::string_view prefix);

class OwnedDataDir {
  public:
    explicit OwnedDataDir(std::filesystem::path path, bool keep = false);
    ~OwnedDataDir();
    OwnedDataDir(const OwnedDataDir&) = delete;
    OwnedDataDir& operator=(const OwnedDataDir&) = delete;

    [[nodiscard]] const std::filesystem::path& path() const { return path_; }
    // Refuses a replaced path. An explicit call reports cleanup failure to
    // callers that need to fail the benchmark.
    void Remove();

  private:
    struct State;
    std::filesystem::path path_;
    std::unique_ptr<State> state_;
    bool keep_ = false;
};

}  // namespace chunkdb::bench
