#include "bench_data_dir.hpp"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace chunkdb::bench {
namespace {

using Path = std::filesystem::path;

[[noreturn]] void Replaced(const Path& path) {
    throw std::runtime_error("benchmark directory changed ownership: " + path.string());
}

#ifdef _WIN32

[[noreturn]] void FileError(const char* action, const Path& path) {
    const auto number = GetLastError();
    throw std::filesystem::filesystem_error(action, path,
        std::error_code(static_cast<int>(number), std::system_category()));
}

struct CloseHandleOwner {
    void operator()(void* handle) const noexcept { (void)CloseHandle(handle); }
};
using Directory = std::unique_ptr<void, CloseHandleOwner>;

Directory OpenDirectory(const Path& path, DWORD access, DWORD sharing) {
    Directory dir(CreateFileW(path.c_str(), access | FILE_READ_ATTRIBUTES, sharing, nullptr, OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr));
    if (dir.get() == INVALID_HANDLE_VALUE) {
        (void)dir.release();
        FileError("open benchmark directory", path);
    }
    return dir;
}

void CheckPlainDirectory(const Directory& dir, const Path& path) {
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandle(dir.get(), &info)) FileError("inspect benchmark directory", path);
    if ((info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0U ||
        (info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U) Replaced(path);
}

FILE_ID_INFO Identity(const Directory& dir, const Path& path) {
    CheckPlainDirectory(dir, path);
    FILE_ID_INFO info{};
    if (!GetFileInformationByHandleEx(dir.get(), FileIdInfo, &info, static_cast<DWORD>(sizeof(info))))
        FileError("identify benchmark directory", path);
    return info;
}

bool Same(const FILE_ID_INFO& a, const FILE_ID_INFO& b) {
    return a.VolumeSerialNumber == b.VolumeSerialNumber &&
        std::memcmp(a.FileId.Identifier, b.FileId.Identifier, sizeof(a.FileId.Identifier)) == 0;
}

constexpr DWORD kPinSharing = FILE_SHARE_READ | FILE_SHARE_WRITE;

// Keep the resolved parent path stable while addressing its descendants.
std::vector<Directory> PinParents(const Path& parent) {
    std::vector<Directory> pins;
    Path current = parent.root_path();
    for (const auto& component : parent.relative_path()) {
        current /= component;
        pins.push_back(OpenDirectory(current, 0, kPinSharing));
        CheckPlainDirectory(pins.back(), current);
    }
    return pins;
}

void RemoveDirectoryContents(const Directory& dir, const Path& path) {
    for (const auto& entry : std::filesystem::directory_iterator(path)) {
        const Path& child = entry.path();
        const DWORD attributes = GetFileAttributesW(child.c_str());
        if (attributes == INVALID_FILE_ATTRIBUTES) FileError("inspect benchmark entry", child);
        if ((attributes & FILE_ATTRIBUTE_DIRECTORY) == 0U) {
            if (!DeleteFileW(child.c_str())) FileError("remove benchmark file", child);
        } else if ((attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U) {
            if (!RemoveDirectoryW(child.c_str())) FileError("remove benchmark directory link", child);
        } else {
            const Directory pinned = OpenDirectory(child, DELETE, kPinSharing);
            CheckPlainDirectory(pinned, child);
            RemoveDirectoryContents(pinned, child);
        }
    }
    FILE_DISPOSITION_INFO disposition{};
    disposition.DeleteFile = TRUE;
    if (!SetFileInformationByHandle(dir.get(), FileDispositionInfo, &disposition, static_cast<DWORD>(sizeof(disposition)))) {
        FileError("remove benchmark directory", path);
    }
}

#else

[[noreturn]] void FileError(const char* action, const Path& path) {
    const int number = errno;
    throw std::filesystem::filesystem_error(action, path, std::error_code(number, std::generic_category()));
}

class Directory {
  public:
    explicit Directory(int fd) noexcept : fd_(fd) {}
    ~Directory() { if (fd_ >= 0) (void)::close(fd_); }
    Directory(const Directory&) = delete;
    Directory& operator=(const Directory&) = delete;
    [[nodiscard]] int get() const { return fd_; }
  private:
    int fd_ = -1;
};

struct stat Identity(int fd, const Path& path) {
    struct stat info {};
    if (::fstat(fd, &info) != 0) FileError("inspect benchmark directory", path);
    return info;
}

void CheckName(int parent, const char* name, const struct stat& owned, const Path& path) {
    struct stat named {};
    if (::fstatat(parent, name, &named, AT_SYMLINK_NOFOLLOW) != 0) FileError("inspect named benchmark directory", path);
    if (!S_ISDIR(named.st_mode) || named.st_dev != owned.st_dev || named.st_ino != owned.st_ino) Replaced(path);
}

void RemoveDirectoryContents(int dir, const struct stat& owned, const Path& path) {
    const int copy = ::openat(dir, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (copy < 0) FileError("open benchmark directory listing", path);
    DIR* stream = ::fdopendir(copy);
    if (!stream) {
        const int number = errno;
        (void)::close(copy);
        errno = number;
        FileError("list benchmark directory", path);
    }
    const std::unique_ptr<DIR, int (*)(DIR*)> entries(stream, ::closedir);
    for (;;) {
        errno = 0;
        const auto* entry = ::readdir(stream);
        if (!entry) {
            if (errno != 0) FileError("read benchmark directory listing", path);
            return;
        }
        const std::string_view name(entry->d_name);
        if (name == "." || name == "..") continue;
        const Path child = path / entry->d_name;
        struct stat info {};
        if (::fstatat(dir, entry->d_name, &info, AT_SYMLINK_NOFOLLOW) != 0)
            FileError("inspect benchmark entry", child);
        if (!S_ISDIR(info.st_mode)) {
            if (::unlinkat(dir, entry->d_name, 0) != 0) FileError("remove benchmark file", child);
            continue;
        }
        if (info.st_dev != owned.st_dev) Replaced(child);
        {
            const Directory pinned(::openat(dir, entry->d_name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
            if (pinned.get() < 0) FileError("open benchmark subdirectory", child);
            const auto actual = Identity(pinned.get(), child);
            if (actual.st_dev != info.st_dev || actual.st_ino != info.st_ino) Replaced(child);
            RemoveDirectoryContents(pinned.get(), actual, child);
        }
        CheckName(dir, entry->d_name, info, child);
        if (::unlinkat(dir, entry->d_name, AT_REMOVEDIR) != 0) FileError("remove benchmark subdirectory", child);
    }
}

#endif

}  // namespace

struct OwnedDataDir::State {
#ifdef _WIN32
    explicit State(const Path& path) {
        const auto parents = PinParents(path.parent_path());
        if (!std::filesystem::create_directory(path)) throw std::runtime_error(path.string() + " already exists");
        directory = OpenDirectory(path, 0, kPinSharing | FILE_SHARE_DELETE);
        (void)Identity(directory, path);
    }
    void Remove(const Path& path) const {
        const auto parents = PinParents(path.parent_path());
        const Directory pinned = OpenDirectory(path, DELETE, kPinSharing);
        if (!Same(Identity(directory, path), Identity(pinned, path))) Replaced(path);
        RemoveDirectoryContents(pinned, path);
    }
    Directory directory;
#else
    explicit State(const Path& path)
        : parent(::open(path.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)),
          directory(Create(parent.get(), path)) {}

    static int Create(int parent, const Path& path) {
        if (parent < 0) FileError("open benchmark parent directory", path.parent_path());
        const auto leaf = path.filename();
        if (::mkdirat(parent, leaf.c_str(), 0700) != 0) FileError("create benchmark directory", path);
        const int fd = ::openat(parent, leaf.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (fd < 0) FileError("pin benchmark directory", path);
        return fd;
    }
    void Remove(const Path& path) const {
        const auto leaf = path.filename();
        const auto owned = Identity(directory.get(), path);
        CheckName(AT_FDCWD, path.c_str(), owned, path);
        CheckName(parent.get(), leaf.c_str(), owned, path);
        RemoveDirectoryContents(directory.get(), owned, path);
        CheckName(parent.get(), leaf.c_str(), owned, path);
        // Only the empty directory is removed by name. Contents were reached
        // through the pinned descriptor even if the pathname moved.
        if (::unlinkat(parent.get(), leaf.c_str(), AT_REMOVEDIR) != 0) FileError("remove benchmark directory", path);
    }
    Directory parent;
    Directory directory;
#endif
};

std::filesystem::path WorkspacePath(std::filesystem::path parent, std::string_view prefix) {
    if (parent.empty()) {
        parent = std::filesystem::temp_directory_path();
    } else {
        std::filesystem::create_directories(parent);
    }
    const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    return parent / (std::string(prefix) + "-" + std::to_string(now) + "-" + std::to_string(std::random_device{}()));
}

OwnedDataDir::OwnedDataDir(Path path, bool keep)
    : path_(std::filesystem::canonical(std::filesystem::absolute(path).parent_path()) / path.filename()),
      state_(std::make_unique<State>(path_)), keep_(keep) {}

OwnedDataDir::~OwnedDataDir() {
    if (keep_) return;
    try {
        Remove();
    } catch (const std::exception& error) {
        std::cerr << "warning: " << error.what() << '\n';
    }
}

void OwnedDataDir::Remove() {
    if (!state_) return;
    state_->Remove(path_);
    state_.reset();
}

}  // namespace chunkdb::bench
