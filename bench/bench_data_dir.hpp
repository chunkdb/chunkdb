#pragma once

#include <filesystem>
#include <memory>
#include <string_view>

namespace chunkdb::bench {

// A unique candidate under the requested parent.
std::filesystem::path WorkspacePath(std::filesystem::path parent, std::string_view prefix);

enum class DataDirCleanup { kTree, kEmpty };

class OwnedDataDir {
  public:
    explicit OwnedDataDir(std::filesystem::path path, bool keep = false, DataDirCleanup cleanup = DataDirCleanup::kTree);
    ~OwnedDataDir();
    OwnedDataDir(const OwnedDataDir&) = delete;
    OwnedDataDir& operator=(const OwnedDataDir&) = delete;

    [[nodiscard]] const std::filesystem::path& path() const { return path_; }
    // Refuses a replaced path. An explicit call reports cleanup failure to
    // callers that need to fail the benchmark.
    void Remove();

  private:
#ifndef _WIN32
    // The POSIX create/open boundary is independently injectable; the same
    // identity validation runs for either opener.
    friend struct DataDirTestAccess;
    using OpenCreatedDirectory = int (*)(int, const char*);
    OwnedDataDir(std::filesystem::path path, bool keep, DataDirCleanup cleanup, OpenCreatedDirectory open_created);
#endif
    struct State;
    std::filesystem::path path_;
    std::unique_ptr<State> state_;
    bool keep_ = false;
    DataDirCleanup cleanup_ = DataDirCleanup::kTree;
};

}  // namespace chunkdb::bench
