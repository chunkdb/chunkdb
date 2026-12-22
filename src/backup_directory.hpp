#pragma once

#include <filesystem>
#include <memory>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace chunkdb::backup_detail {

#ifdef _WIN32
// The CRT directory API uses a MAX_PATH scratch buffer even for namespace
// paths; enumerate native names without changing the caller's pinned root.
class DirectoryEntry {
  public:
    DirectoryEntry() = default;
    DirectoryEntry(std::filesystem::path path, DWORD attributes)
        : path_(std::move(path)), attributes_(attributes) {}
    const std::filesystem::path& path() const noexcept { return path_; }
    std::filesystem::file_status symlink_status() const noexcept {
        using Type = std::filesystem::file_type;
        const auto type = (attributes_ & FILE_ATTRIBUTE_REPARSE_POINT) != 0U ? Type::symlink :
            (attributes_ & FILE_ATTRIBUTE_DIRECTORY) != 0U ? Type::directory :
            (attributes_ & FILE_ATTRIBUTE_DEVICE) != 0U ? Type::unknown : Type::regular;
        return std::filesystem::file_status(type);
    }
    bool is_directory() const noexcept { return std::filesystem::is_directory(symlink_status()); }
    bool is_regular_file() const noexcept { return std::filesystem::is_regular_file(symlink_status()); }
  private:
    std::filesystem::path path_;
    DWORD attributes_ = 0U;
};

class DirectoryEntries {
    struct State {
        struct CloseDirectory { void operator()(void* handle) const noexcept { CloseHandle(handle); } };
        explicit State(std::filesystem::path directory, bool no_follow) : root(std::move(directory)) {
            pinned.reset(CreateFileW(root.c_str(), FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY,
                FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | (no_follow ? FILE_FLAG_OPEN_REPARSE_POINT : 0U), nullptr));
            if (pinned.get() == INVALID_HANDLE_VALUE) {
                pinned.release();
                throw std::filesystem::filesystem_error("cannot open backup directory", root,
                    std::error_code(static_cast<int>(GetLastError()), std::system_category()));
            }
            BY_HANDLE_FILE_INFORMATION information{};
            if (!GetFileInformationByHandle(pinned.get(), &information))
                throw std::filesystem::filesystem_error("cannot inspect backup directory", root,
                    std::error_code(static_cast<int>(GetLastError()), std::system_category()));
            if ((information.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0U ||
                (no_follow && (information.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U))
                throw std::filesystem::filesystem_error("backup entry is not a safe directory", root,
                    std::make_error_code(std::errc::not_a_directory));
            auto pattern = root.native();
            if (pattern.empty() || (pattern.back() != L'\\' && pattern.back() != L'/')) pattern += L'\\';
            pattern += L'*';
            search = FindFirstFileW(pattern.c_str(), &data);
            if (search == INVALID_HANDLE_VALUE) {
                const auto error = GetLastError();
                if (error == ERROR_FILE_NOT_FOUND) return;
                throw std::filesystem::filesystem_error("cannot list backup directory", root,
                    std::error_code(static_cast<int>(error), std::system_category()));
            }
        }
        ~State() { if (search != INVALID_HANDLE_VALUE) FindClose(search); }
        bool Next() {
            if (FindNextFileW(search, &data) != 0) return true;
            const auto error = GetLastError();
            if (error == ERROR_NO_MORE_FILES) return false;
            throw std::filesystem::filesystem_error("cannot continue backup directory listing", root,
                std::error_code(static_cast<int>(error), std::system_category()));
        }
        bool Select() {
            if (search == INVALID_HANDLE_VALUE) return false;
            while (std::wstring_view(data.cFileName) == L"." || std::wstring_view(data.cFileName) == L"..")
                if (!Next()) return false;
            current = DirectoryEntry(root / data.cFileName, data.dwFileAttributes);
            return true;
        }
        std::filesystem::path root;
        std::unique_ptr<void, CloseDirectory> pinned;
        HANDLE search = INVALID_HANDLE_VALUE;
        WIN32_FIND_DATAW data{};
        DirectoryEntry current;
    };
  public:
    DirectoryEntries() = default;
    explicit DirectoryEntries(const std::filesystem::path& root, bool no_follow = false)
        : state_(std::make_shared<State>(root, no_follow)) {
        if (!state_->Select()) state_.reset();
    }
    const DirectoryEntry& operator*() const noexcept { return state_->current; }
    const DirectoryEntry* operator->() const noexcept { return &state_->current; }
    DirectoryEntries& operator++() {
        if (!state_->Next() || !state_->Select()) state_.reset();
        return *this;
    }
    bool operator==(const DirectoryEntries& other) const noexcept { return state_ == other.state_; }
    DirectoryEntries begin() const { return *this; }
    DirectoryEntries end() const { return {}; }
  private:
    std::shared_ptr<State> state_;
};
using OpenedDirectory = DirectoryEntries;
#else
using DirectoryEntries = std::filesystem::directory_iterator;

struct DirectoryIdentity {
    dev_t device;
    ino_t inode;
    bool operator==(const DirectoryIdentity&) const = default;
};

inline DirectoryIdentity IdentifyDirectory(int parent, const std::filesystem::path& name,
    const std::filesystem::path& path) {
    struct stat info{};
    if (::fstatat(parent, name.c_str(), &info, AT_SYMLINK_NOFOLLOW) != 0)
        throw std::filesystem::filesystem_error("cannot inspect backup directory", path,
            std::error_code(errno, std::generic_category()));
    if (!S_ISDIR(info.st_mode))
        throw std::filesystem::filesystem_error("unsafe backup chunk directory", path,
            std::make_error_code(std::errc::not_a_directory));
    return {info.st_dev, info.st_ino};
}

// The range keeps the descriptor even when the directory is empty or its
// iterator reaches the end. Links use this same descriptor after enumeration.
class OpenedDirectory {
    struct CloseDirectory { void operator()(DIR* dir) const noexcept { (void)::closedir(dir); } };
    struct Entry {
        std::filesystem::path name;
        int parent = -1;
        const std::filesystem::path& path() const noexcept { return name; }
        std::filesystem::file_status symlink_status() const {
            struct stat info{};
            if (::fstatat(parent, name.filename().c_str(), &info, AT_SYMLINK_NOFOLLOW) != 0)
                throw std::filesystem::filesystem_error("cannot inspect backup entry", name,
                    std::error_code(errno, std::generic_category()));
            using Type = std::filesystem::file_type;
            return std::filesystem::file_status(S_ISREG(info.st_mode) ? Type::regular :
                S_ISDIR(info.st_mode) ? Type::directory : S_ISLNK(info.st_mode) ? Type::symlink : Type::unknown);
        }
        bool is_directory() const { return std::filesystem::is_directory(symlink_status()); }
        bool is_regular_file() const { return std::filesystem::is_regular_file(symlink_status()); }
    };
  public:
    OpenedDirectory() = default;
    OpenedDirectory(const std::filesystem::path& root, bool no_follow, int parent = AT_FDCWD)
        : root_(root) {
        const int fd = ::openat(parent, parent == AT_FDCWD ? root.c_str() : root.filename().c_str(),
            O_RDONLY | O_DIRECTORY | O_CLOEXEC | (no_follow ? O_NOFOLLOW : 0));
        if (fd < 0) throw std::filesystem::filesystem_error("cannot open backup directory", root,
            std::error_code(errno, std::generic_category()));
        auto* dir = ::fdopendir(fd);
        if (!dir) {
            const auto error = errno;
            ::close(fd);
            throw std::filesystem::filesystem_error("cannot list backup directory", root,
                std::error_code(error, std::generic_category()));
        }
        directory_.reset(dir, CloseDirectory{});
        ++*this;
    }
    int fd() const { return dirfd(directory_.get()); }
    bool HasChild(const std::filesystem::path& path) const {
        struct stat info{};
        if (::fstatat(fd(), path.filename().c_str(), &info, AT_SYMLINK_NOFOLLOW) == 0) return true;
        if (errno == ENOENT) return false;
        throw std::filesystem::filesystem_error("cannot inspect backup directory", path,
            std::error_code(errno, std::generic_category()));
    }
    DirectoryIdentity identity() const { return IdentifyDirectory(fd(), ".", root_); }
    void RequireBinding(int parent, const DirectoryIdentity& expected) const {
        const auto& name = parent == AT_FDCWD ? root_ : root_.filename();
        if (identity() != expected || IdentifyDirectory(parent, name, root_) != expected)
            throw std::filesystem::filesystem_error("backup directory changed", root_,
                std::make_error_code(std::errc::state_not_recoverable));
    }
    const Entry& operator*() const { return current_; }
    OpenedDirectory& operator++() {
        for (;;) {
            errno = 0;
            const auto* entry = ::readdir(directory_.get());
            if (!entry) {
                if (errno) throw std::filesystem::filesystem_error("cannot continue backup directory listing", root_,
                    std::error_code(errno, std::generic_category()));
                current_ = {};
                return *this;
            }
            const std::string_view name(entry->d_name);
            if (name != "." && name != "..") {
                current_ = {root_ / name, fd()};
                return *this;
            }
        }
    }
    bool operator==(const OpenedDirectory& other) const { return current_.name == other.current_.name; }
    OpenedDirectory begin() const { return *this; }
    OpenedDirectory end() const { return {}; }
  private:
    std::filesystem::path root_;
    std::shared_ptr<DIR> directory_;
    Entry current_;
};
#endif

inline OpenedDirectory OpenDirectory(const std::filesystem::path& root, bool no_follow) {
    return OpenedDirectory(root, no_follow);
}

// Callers inspect each entry before recursion, and links are never followed.
template <typename Visitor>
void WalkDirectory(const std::filesystem::path& root, const Visitor& visit) {
    struct Frame {
        explicit Frame(OpenedDirectory entries) : owner(entries), current(std::move(entries)) {}
        OpenedDirectory owner, current;
    };
    std::vector<Frame> stack;
    stack.emplace_back(OpenDirectory(root, false));
    while (!stack.empty()) {
        if (stack.back().current == OpenedDirectory{}) { stack.pop_back(); continue; }
        const auto entry = *stack.back().current;
        visit(entry);
        ++stack.back().current;
        if (std::filesystem::is_directory(entry.symlink_status())) {
#ifdef _WIN32
            stack.emplace_back(OpenDirectory(entry.path(), true));
#else
            stack.emplace_back(OpenedDirectory(entry.path(), true, stack.back().owner.fd()));
#endif
        }
    }
}

}  // namespace chunkdb::backup_detail
