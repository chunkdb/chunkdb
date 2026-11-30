#include "bench_data_dir.hpp"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <iostream>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "file_permissions.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <winternl.h>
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

// Create and open the same object in one native operation. Win32
// CreateDirectoryW does not return a handle to the directory it created.
Directory CreateDirectoryPinned(const Directory& parent, const Path& path) {
    using Create = NTSTATUS (NTAPI*)(PHANDLE, ACCESS_MASK, POBJECT_ATTRIBUTES, PIO_STATUS_BLOCK,
        PLARGE_INTEGER, ULONG, ULONG, ULONG, ULONG, PVOID, ULONG);
    using ToError = ULONG (WINAPI*)(NTSTATUS);
    const auto module = GetModuleHandleW(L"ntdll.dll");
    const auto create_address = module ? GetProcAddress(module, "NtCreateFile") : nullptr;
    const auto error_address = module ? GetProcAddress(module, "RtlNtStatusToDosError") : nullptr;
    if (!create_address || !error_address)
        throw std::runtime_error("native benchmark directory creation is unavailable");
    Create create{};
    ToError to_error{};
    static_assert(sizeof(create) == sizeof(create_address));
    static_assert(sizeof(to_error) == sizeof(error_address));
    std::memcpy(&create, &create_address, sizeof(create));
    std::memcpy(&to_error, &error_address, sizeof(to_error));

    auto leaf = path.filename().native();
    if (leaf.size() > std::numeric_limits<USHORT>::max() / sizeof(wchar_t))
        throw std::invalid_argument("benchmark directory name is too long");
    UNICODE_STRING name{};
    name.Length = static_cast<USHORT>(leaf.size() * sizeof(wchar_t));
    name.MaximumLength = name.Length;
    name.Buffer = leaf.data();
    OwnerOnlySecurity security(path, true);
    OBJECT_ATTRIBUTES attributes{};
    attributes.Length = sizeof(attributes);
    attributes.RootDirectory = parent.get();
    attributes.ObjectName = &name;
    attributes.Attributes = 0x40U;  // OBJ_CASE_INSENSITIVE
    attributes.SecurityDescriptor = security.attributes()->lpSecurityDescriptor;
    IO_STATUS_BLOCK status{};
    HANDLE handle = INVALID_HANDLE_VALUE;
    constexpr ULONG kCreate = 2U;  // FILE_CREATE
    constexpr ULONG kDirectory = 1U;  // FILE_DIRECTORY_FILE
    constexpr ULONG kSynchronous = 0x20U;  // FILE_SYNCHRONOUS_IO_NONALERT
    constexpr ULONG kOpenReparsePoint = 0x00200000U;
    const auto result = create(&handle, SYNCHRONIZE | FILE_READ_ATTRIBUTES, &attributes, &status, nullptr,
        FILE_ATTRIBUTE_NORMAL, kPinSharing | FILE_SHARE_DELETE, kCreate,
        kDirectory | kSynchronous | kOpenReparsePoint, nullptr, 0U);
    if (result < 0) {
        SetLastError(to_error(result));
        FileError("create private benchmark directory", path);
    }
    return Directory(handle);
}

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

void RemovePinnedDirectory(const Directory& dir, const Path& path) {
    FILE_DISPOSITION_INFO disposition{};
    disposition.DeleteFile = TRUE;
    if (!SetFileInformationByHandle(dir.get(), FileDispositionInfo, &disposition, static_cast<DWORD>(sizeof(disposition)))) {
        FileError("remove benchmark directory", path);
    }
}

void RemoveDirectoryContents(const Path& path) {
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
            RemoveDirectoryContents(child);
            RemovePinnedDirectory(pinned, child);
        }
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
    Directory(Directory&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    [[nodiscard]] int get() const { return fd_; }
  private:
    int fd_ = -1;
};

struct stat Identity(int fd, const Path& path) {
    struct stat info {};
    if (::fstat(fd, &info) != 0) FileError("inspect benchmark directory", path);
    return info;
}

int OpenCreatedLeaf(int parent, const char* leaf) {
    return ::openat(parent, leaf, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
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
        const auto parent = OpenDirectory(path.parent_path(), FILE_TRAVERSE | FILE_ADD_SUBDIRECTORY, kPinSharing);
        CheckPlainDirectory(parent, path.parent_path());
        directory = CreateDirectoryPinned(parent, path);
        (void)Identity(directory, path);
    }
    void Remove(const Path& path, DataDirCleanup cleanup) const {
        const auto parents = PinParents(path.parent_path());
        const Directory pinned = OpenDirectory(path, DELETE, kPinSharing);
        if (!Same(Identity(directory, path), Identity(pinned, path))) Replaced(path);
        if (cleanup == DataDirCleanup::kTree) RemoveDirectoryContents(path);
        RemovePinnedDirectory(pinned, path);
    }
    Directory directory;
#else
    explicit State(const Path& path, OwnedDataDir::OpenCreatedDirectory open_created)
        : parent(::open(path.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)),
          directory(Create(parent.get(), path, open_created)) {
        CheckName(AT_FDCWD, path.c_str(), Identity(directory.get(), path), path);
    }

    static Directory Create(int parent, const Path& path, OwnedDataDir::OpenCreatedDirectory open_created) {
        if (parent < 0) FileError("open benchmark parent directory", path.parent_path());
        const auto info = Identity(parent, path.parent_path());
        const auto user = ::geteuid();
        const bool foreign_writers = (info.st_mode & (S_IWGRP | S_IWOTH)) != 0;
        // mkdirat does not return a handle. Other users must be unable to
        // replace the new entry before its first identity check.
        if ((info.st_uid != user && info.st_uid != 0) || (foreign_writers && (info.st_mode & S_ISVTX) == 0)) {
            throw std::runtime_error("benchmark parent cannot protect directory creation: " + path.parent_path().string());
        }
        const auto leaf = path.filename();
        if (::mkdirat(parent, leaf.c_str(), 0700) != 0) FileError("create benchmark directory", path);
        struct stat created {};
        if (::fstatat(parent, leaf.c_str(), &created, AT_SYMLINK_NOFOLLOW) != 0)
            FileError("inspect new benchmark directory", path);
        const int fd = open_created(parent, leaf.c_str());
        if (fd < 0) FileError("pin benchmark directory", path);
        Directory pinned(fd);
        const auto actual = Identity(fd, path);
        if (created.st_dev != actual.st_dev || created.st_ino != actual.st_ino || actual.st_uid != user) Replaced(path);
        RequireOwnerOnlyDescriptor(fd, path, true);
        return pinned;
    }
    void Remove(const Path& path, DataDirCleanup cleanup) const {
        const auto leaf = path.filename();
        const auto owned = Identity(directory.get(), path);
        CheckName(AT_FDCWD, path.c_str(), owned, path);
        CheckName(parent.get(), leaf.c_str(), owned, path);
        if (cleanup == DataDirCleanup::kTree) RemoveDirectoryContents(directory.get(), owned, path);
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

OwnedDataDir::OwnedDataDir(Path path, bool keep, DataDirCleanup cleanup)
#ifdef _WIN32
    : path_(std::filesystem::canonical(std::filesystem::absolute(path).parent_path()) / path.filename()),
      state_(std::make_unique<State>(path_)), keep_(keep), cleanup_(cleanup) {}
#else
    : OwnedDataDir(std::move(path), keep, cleanup, &OpenCreatedLeaf) {}

OwnedDataDir::OwnedDataDir(Path path, bool keep, DataDirCleanup cleanup, OpenCreatedDirectory open_created)
    : path_(std::filesystem::canonical(std::filesystem::absolute(path).parent_path()) / path.filename()),
      state_(std::make_unique<State>(path_, open_created)), keep_(keep), cleanup_(cleanup) {}
#endif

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
    state_->Remove(path_, cleanup_);
    state_.reset();
}

}  // namespace chunkdb::bench
