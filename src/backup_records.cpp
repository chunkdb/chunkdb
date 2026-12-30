#include "backup.hpp"
#include "backup_windows_path.hpp"
#include "backup_directory.hpp"
#include "migrations_records.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <cwchar>
#ifdef _WIN32
#include <windows.h>
#include "windows_relative_io.hpp"
#else
#include <dirent.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#endif
#include <limits>
#include <map>
#include <set>
#include <tuple>
#include <system_error>
#include <utility>

#include "checkpoint.hpp"
#include "durability_io.hpp"
#include "statement_control.hpp"
#include "file_permissions.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "store_manifest.hpp"
#include "shared_durability_log.hpp"
#include "snapshot_generation.hpp"
#include "commit_owner_bootstrap.hpp"
#include "txn_group.hpp"
#include "txn_requests.hpp"
#include "wal_replay.hpp"
#include "chunk_coordinate_index.hpp"
#include "range_store.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {
#ifdef _WIN32
std::filesystem::path AbsoluteWindowsBackupPath(const std::filesystem::path& path) {
    const auto required = GetFullPathNameW(path.c_str(), 0U, nullptr, nullptr);
    if (required == 0U)
        throw std::filesystem::filesystem_error("cannot make backup path absolute", path,
            std::error_code(static_cast<int>(GetLastError()), std::system_category()));
    if (required == std::numeric_limits<DWORD>::max()) throw std::length_error("backup path is too long");
    std::wstring native(static_cast<std::size_t>(required) + 1U, L'\0');
    const auto length = GetFullPathNameW(path.c_str(), static_cast<DWORD>(native.size()), native.data(), nullptr);
    if (length == 0U)
        throw std::filesystem::filesystem_error("cannot make backup path absolute", path,
            std::error_code(static_cast<int>(GetLastError()), std::system_category()));
    if (length >= native.size()) throw std::invalid_argument("backup path changed while making it absolute");
    native.resize(length);
    return std::filesystem::path(BackupWindowsApiName(SplitBackupWindowsPath(native).Name(),
        path.native().starts_with(L"\\\\?\\")));
}
#endif

namespace {
constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'B', 'P'};
constexpr std::array<std::uint8_t, 4> kStreamMagic{'C', 'K', 'S', 'T'};
constexpr std::array<std::uint8_t, 4> kStreamEnd{'C', 'K', 'B', 'E'};
constexpr std::size_t kStreamPathBytes = 4096U;
void Cancelled(const BackupCancel& cancelled) {
    if (cancelled.stop_requested()) throw std::runtime_error("backup cancelled");
}
bool Present(const std::filesystem::path& path) {
    const auto status = std::filesystem::symlink_status(path);
    return status.type() != std::filesystem::file_type::not_found;
}
void RequirePath(const std::filesystem::path& path) {
    if (path.native().find(typename std::filesystem::path::value_type{}) != std::filesystem::path::string_type::npos)
        throw std::invalid_argument("backup path contains a NUL byte");
}
#ifdef _WIN32
bool WindowsBackupDirectoryEmpty(const std::filesystem::path& path) {
    auto pattern = path.native();
    if (pattern.empty() || (pattern.back() != L'\\' && pattern.back() != L'/')) pattern += L'\\';
    pattern += L'*';
    WIN32_FIND_DATAW entry{};
    const auto search = FindFirstFileW(pattern.c_str(), &entry);
    if (search == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND) return true;
        throw std::filesystem::filesystem_error("cannot list backup directory", path,
            std::error_code(static_cast<int>(error), std::system_category()));
    }
    struct FindCloseGuard {
        HANDLE handle;
        ~FindCloseGuard() { FindClose(handle); }
    } guard{search};
    for (;;) {
        if (std::wcscmp(entry.cFileName, L".") != 0 && std::wcscmp(entry.cFileName, L"..") != 0) return false;
        if (FindNextFileW(search, &entry) != 0) continue;
        const auto error = GetLastError();
        if (error == ERROR_NO_MORE_FILES) return true;
        throw std::filesystem::filesystem_error("cannot continue backup directory listing", path,
            std::error_code(static_cast<int>(error), std::system_category()));
    }
}
#endif
bool Within(const std::filesystem::path& path, const std::filesystem::path& root) {
#ifdef _WIN32
    const auto compared_path = SplitBackupWindowsPath(path.native());
    const auto compared_root = SplitBackupWindowsPath(root.native());
    return compared_path.root == compared_root.root &&
        compared_root.components.size() <= compared_path.components.size() &&
        std::equal(compared_root.components.begin(), compared_root.components.end(), compared_path.components.begin());
#else
    const auto& compared_path = path;
    const auto& compared_root = root;
    auto p = compared_path.begin();
    for (auto r = compared_root.begin(); r != compared_root.end(); ++r, ++p)
        if (p == compared_path.end() || *p != *r) return false;
    return true;
#endif
}
void RequireRelative(const std::filesystem::path& path) {
    if (path.empty() || path.is_absolute() || path.has_root_path() || path != path.lexically_normal())
        throw std::runtime_error("invalid backup inventory path");
    for (const auto& part : path)
        if (part == "." || part == ".." || part.empty()) throw std::runtime_error("invalid backup inventory path");
    const auto spelling = path.generic_string();
    if (spelling.find('\\') != std::string::npos || spelling.find('\0') != std::string::npos ||
        spelling != path.lexically_normal().generic_string() ||
        (spelling.size() >= 2U && spelling[1] == ':' &&
            ((spelling[0] >= 'A' && spelling[0] <= 'Z') || (spelling[0] >= 'a' && spelling[0] <= 'z'))))
        throw std::runtime_error("invalid backup inventory path");
}
std::filesystem::path ParseInventoryPath(const std::string& spelling) {
    // Check the marker's spelling before Windows converts native separators.
    if (spelling.find('\\') != std::string::npos || spelling.find('\0') != std::string::npos)
        throw std::runtime_error("invalid backup inventory path spelling");
    std::filesystem::path path(spelling);
    RequireRelative(path);
    if (path.generic_string() != spelling)
        throw std::runtime_error("invalid backup inventory path spelling");
    path.make_preferred();
    return path;
}
void ValidateRecord(const BackupRecord& record) {
    if (record.archive_anchor && (record.archive_anchor->chain == StoreId{} || record.archive_anchor->seal == 0U))
        throw std::runtime_error("invalid backup archive anchor");
    if (record.archive_anchor && record.archive_anchor->captured_through_ms != 0U &&
        record.archive_anchor->captured_through_ms < std::max(record.created_at_ms, record.archive_anchor->seal))
        throw std::runtime_error("invalid backup archive capture time");
    std::set<std::string> names;
    for (const auto& table : record.tables) {
        if (!IsTableDirectoryName(table.name) || !names.insert(table.name).second ||
            std::all_of(table.epoch.begin(), table.epoch.end(), [](auto b) { return b == 0U; }))
            throw std::runtime_error("invalid or repeated backup table cut");
    }
    std::set<std::string> paths;
    for (const auto& file : record.files) {
        RequireRelative(file.relative_path);
        if (!paths.insert(file.relative_path.generic_string()).second || file.relative_path == kBackupMarkerName ||
            file.relative_path == kBackupIncompleteName || file.relative_path == kRestoreIncompleteName)
            throw std::runtime_error("invalid or repeated backup inventory file");
    }
    std::set<std::tuple<std::string, std::int64_t, std::int64_t, std::int64_t>> chunks;
    for (const auto& chunk : record.skipped) {
        if (!names.contains(chunk.table) || (chunk.dims != 2U && chunk.dims != 3U) || (chunk.dims == 2U && chunk.coord.z != 0) ||
            chunk.code.empty() || !chunks.emplace(chunk.table, chunk.coord.x, chunk.coord.y, chunk.coord.z).second)
            throw std::runtime_error("invalid or repeated skipped backup chunk");
    }
}
void PutString(std::vector<std::uint8_t>& out, const std::string& value) {
    if (value.size() > std::numeric_limits<std::uint32_t>::max()) throw std::length_error("backup record string too long");
    WriteLe32(out, static_cast<std::uint32_t>(value.size()));
    out.insert(out.end(), value.begin(), value.end());
}
class Reader {
  public:
    Reader(const std::vector<std::uint8_t>& bytes, std::size_t end) : bytes_(bytes), end_(end) {}
    std::uint8_t U8() { Need(1U); auto v = bytes_[at_]; at_ += 1U; return v; }
    std::uint16_t U16() { Need(2U); auto v = ReadLe16(bytes_, at_); at_ += 2U; return v; }
    std::uint32_t U32() { Need(4U); auto v = ReadLe32(bytes_, at_); at_ += 4U; return v; }
    std::uint64_t U64() { Need(8U); auto v = ReadLe64(bytes_, at_); at_ += 8U; return v; }
    StoreId Id() { Need(16U); StoreId id{}; std::copy_n(bytes_.begin() + static_cast<std::ptrdiff_t>(at_), id.size(), id.begin()); at_ += id.size(); return id; }
    std::string String() { const auto n = U32(); Need(n); std::string s(bytes_.begin() + static_cast<std::ptrdiff_t>(at_), bytes_.begin() + static_cast<std::ptrdiff_t>(at_ + n)); at_ += n; return s; }
    std::size_t left() const { return end_ - at_; }
  private:
    void Need(std::size_t n) { if (n > left()) throw std::runtime_error("truncated backup record"); }
    const std::vector<std::uint8_t>& bytes_; std::size_t end_, at_ = 4U;
};
void RequireRegular(const std::filesystem::path& path) {
    if (std::filesystem::symlink_status(path).type() != std::filesystem::file_type::regular)
        throw std::runtime_error("backup inventory requires a regular file: " + path.string());
}
#ifndef _WIN32
// A backup directory must belong to the server user or to root and must not
// be writable by group or others, who could otherwise replace what it holds.
void RequireUnsharedBackupDirectory(int fd, const std::filesystem::path& path) {
    struct stat status {};
    if (::fstat(fd, &status) != 0) throw std::runtime_error("cannot inspect backup directory: " + path.string());
    if (!S_ISDIR(status.st_mode) || (status.st_uid != ::geteuid() && status.st_uid != 0) || (status.st_mode & (S_IWGRP | S_IWOTH)) != 0)
        throw std::invalid_argument(
            "backup directory must be owned by the server user or root and not writable by group or others: " + path.string());
}
#endif
// Every component is opened without following links. POSIX writes use the
// held directory descriptor; Windows keeps all parents open without delete
// sharing so a checked component cannot be replaced before a child is opened.
class SafeDirectory {
  public:
    SafeDirectory() = default;
    SafeDirectory(const SafeDirectory&) = delete;
    SafeDirectory& operator=(const SafeDirectory&) = delete;
    ~SafeDirectory() {
#ifdef _WIN32
        for (const auto handle : handles_) CloseHandle(handle);
#else
        if (fd_ >= 0) ::close(fd_);
#endif
    }
    // With `missing_ok`, a missing component ends the walk and Open returns
    // false. With `unshared_from`, the target must lie under that directory,
    // compared in the same native spelling as the target; on Linux and macOS
    // it and every directory below it on the path are checked through the
    // descriptor that is walked, so no checked component can be replaced
    // before its child is opened. Windows keeps its existing owner-only ACL
    // handling. Callers pass `unshared_from` through CanonicalBackupPath.
    bool Open(const std::filesystem::path& path, bool create, bool missing_ok = false,
        const std::filesystem::path& unshared_from = {}) {
#ifdef _WIN32
        path_ = AbsoluteWindowsBackupPath(path);
        const auto unshared = unshared_from.empty() ? unshared_from : AbsoluteWindowsBackupPath(unshared_from);
#else
        path_ = std::filesystem::absolute(path).lexically_normal();
        const auto unshared = unshared_from.empty() ? unshared_from : std::filesystem::absolute(unshared_from).lexically_normal();
#endif
        if (!unshared.empty() && !Within(path_, unshared)) throw std::invalid_argument("backup destination escapes --backup-dir");
#ifdef _WIN32
        const auto components = SplitBackupWindowsPath(path_.native());
        auto at = components.root;
        const auto api_name = [&](const auto& component) {
            return std::filesystem::path(BackupWindowsApiName(component, path_.native().starts_with(L"\\\\?\\")));
        };
        OpenComponent(api_name(at));
        for (const auto& part : components.components) {
            if (at.back() != L'\\') at += L'\\';
            at += part;
            const auto api = api_name(at);
            if (create) (void)CreateOwnerOnlyDirectory(api);
            if (!OpenComponent(api, missing_ok)) return false;
        }
#else
        (void)missing_ok;
        fd_ = ::open("/", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (fd_ < 0) throw std::runtime_error("cannot open backup path root");
        auto at = path_.root_path();
        if (!unshared.empty() && Within(at, unshared)) RequireUnsharedBackupDirectory(fd_, at);
        for (const auto& part : path_.relative_path()) {
            const auto name = part.string();
            bool created = false;
            if (create) {
                const int result = ::mkdirat(fd_, name.c_str(), 0700);
                const int error = result == 0 ? 0 : errno;
                if (error != 0 && error != EEXIST)
                    throw BuildErrnoError("cannot create safe backup directory", at / part, error);
                created = result == 0;
                if (created) SyncOwnerDirectoryDescriptor(fd_, at, /*notify_observer=*/false);
            }
            at /= part;
            const int next = ::openat(fd_, name.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
            if (next < 0) {
                if (created) (void)::unlinkat(fd_, name.c_str(), AT_REMOVEDIR);
                throw std::invalid_argument("backup path component is not a safe directory: " + name);
            }
            if (created) {
                try {
                    RequireOwnerOnlyDescriptor(next, path_, true);
                } catch (...) {
                    ::close(next);
                    (void)::unlinkat(fd_, name.c_str(), AT_REMOVEDIR);
                    throw;
                }
            }
            if (!unshared.empty() && Within(at, unshared)) {
                try {
                    RequireUnsharedBackupDirectory(next, at);
                } catch (...) {
                    ::close(next);
                    throw;
                }
            }
            ::close(fd_); fd_ = next;
        }
#endif
        return true;
    }
    // Descend from the admitted parent without reopening its name.
    void OpenDescendant(const SafeDirectory& parent, const std::filesystem::path& relative) {
        path_ = parent.path_;
#ifdef _WIN32
        for (const auto& part : relative) {
            path_ /= part;
            const auto opened = OpenWindowsRelative(handles_.empty() ? parent.handles_.back() : handles_.back(),
                part.native(), FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | SYNCHRONIZE,
                FILE_SHARE_READ | FILE_SHARE_WRITE, 1U,
                kRelativeOpenReparsePoint | kRelativeSynchronousIo | kRelativeDirectoryFile);
            if (opened.handle == INVALID_HANDLE_VALUE)
                throw std::invalid_argument("backup path component is not a safe directory: " + path_.string());
            KeepComponent(opened.handle, path_);
        }
#else
        for (const auto& part : relative) {
            path_ /= part;
            const int next = ::openat(fd_ >= 0 ? fd_ : parent.fd_, part.c_str(),
                O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
            if (next < 0)
                throw std::invalid_argument("backup path component is not a safe directory: " + path_.string());
            if (fd_ >= 0) ::close(fd_);
            fd_ = next;
        }
#endif
    }
    SharedFileHandle OpenFile(const std::filesystem::path& leaf) const {
#ifdef _WIN32
        return SharedFileHandle(path_ / leaf, handles_.back(), leaf);
#else
        return SharedFileHandle(path_ / leaf, fd_, leaf);
#endif
    }
    // Windows directories keep their existing owner-only ACL handling.
    void RequireUnshared() const {
#ifndef _WIN32
        RequireUnsharedBackupDirectory(fd_, path_);
#endif
    }
    bool Empty() const {
#ifdef _WIN32
        return WindowsBackupDirectoryEmpty(path_);
#else
        const int copy = ::dup(fd_);
        if (copy < 0) throw std::runtime_error("cannot inspect backup directory");
        DIR* entries = ::fdopendir(copy);
        if (!entries) { ::close(copy); throw std::runtime_error("cannot inspect backup directory"); }
        bool empty = true;
        errno = 0;
        while (const auto* entry = ::readdir(entries)) {
            if (std::strcmp(entry->d_name, ".") != 0 && std::strcmp(entry->d_name, "..") != 0) { empty = false; break; }
        }
        const int error = errno;
        ::closedir(entries);
        if (error != 0) throw std::runtime_error("cannot read backup directory entries");
        return empty;
#endif
    }
    void Sync() const {
#ifdef _WIN32
        SyncDirectoryPath(path_);
#else
        SyncOwnerDirectoryDescriptor(fd_, path_, /*notify_observer=*/false);
#endif
    }
    void Replace(std::string_view from, std::string_view to) const {
#ifdef _WIN32
        if (!MoveFileExW((path_ / from).wstring().c_str(), (path_ / to).wstring().c_str(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH))
            throw BuildWin32Error("cannot publish safe backup file", path_, GetLastError());
#else
        if (::renameat(fd_, std::string(from).c_str(), fd_, std::string(to).c_str()) != 0)
            throw BuildErrnoError("cannot publish safe backup file", path_, errno);
#endif
    }
    void Remove(std::string_view name, bool missing_ok = false) const {
#ifdef _WIN32
        if (DeleteFileW((path_ / name).wstring().c_str())) return;
        if (missing_ok && GetLastError() == ERROR_FILE_NOT_FOUND) return;
#else
        if (::unlinkat(fd_, std::string(name).c_str(), 0) == 0) return;
        if (missing_ok && errno == ENOENT) return;
#endif
        throw std::runtime_error(missing_ok ? "cannot remove archived file" : "cannot remove publication guard");
    }
    const std::filesystem::path& path() const { return path_; }
#ifdef _WIN32
#else
    int fd() const { return fd_; }
#endif
  private:
    std::filesystem::path path_;
#ifdef _WIN32
    bool OpenComponent(const std::filesystem::path& path, bool missing_ok = false) {
        const auto handle = CreateFileW(path.wstring().c_str(), FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY,
            FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        if (handle == INVALID_HANDLE_VALUE) {
            const auto error = GetLastError();
            if (missing_ok && (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND)) return false;
            throw std::invalid_argument("cannot open safe backup directory: " + path.string());
        }
        KeepComponent(handle, path);
        return true;
    }
    void KeepComponent(HANDLE handle, const std::filesystem::path& path) {
        std::unique_ptr<void, decltype(&CloseHandle)> pending(handle, &CloseHandle);
        BY_HANDLE_FILE_INFORMATION information{};
        if (!GetFileInformationByHandle(handle, &information) ||
            (information.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0U ||
            (information.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U) {
            throw std::invalid_argument("backup path component is not a safe directory: " + path.string());
        }
        handles_.push_back(handle);
        (void)pending.release();
    }
    std::vector<HANDLE> handles_;
#else
    int fd_ = -1;
#endif
};
#ifdef _WIN32
// Deletion uses the opened link, never a path that can start following a
// replacement junction. Directory handles deny renames while children are open.
std::error_code RemoveWindowsStagingNode(const std::filesystem::path& path) {
    const auto attributes = GetFileAttributesW(path.c_str());
    if (attributes == INVALID_FILE_ATTRIBUTES) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) return {};
        return {static_cast<int>(error), std::system_category()};
    }
    const bool pin_directory = (attributes & FILE_ATTRIBUTE_DIRECTORY) != 0U &&
        (attributes & FILE_ATTRIBUTE_REPARSE_POINT) == 0U;
    const auto handle = CreateFileW(path.c_str(), DELETE | FILE_READ_ATTRIBUTES |
        (pin_directory ? FILE_LIST_DIRECTORY : 0U),
        FILE_SHARE_READ | FILE_SHARE_WRITE | (pin_directory ? 0U : FILE_SHARE_DELETE),
        nullptr, OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (handle == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) return {};
        return {static_cast<int>(error), std::system_category()};
    }
    struct Close {
        HANDLE handle;
        ~Close() { CloseHandle(handle); }
    } close{handle};
    BY_HANDLE_FILE_INFORMATION information{};
    if (!GetFileInformationByHandle(handle, &information))
        return {static_cast<int>(GetLastError()), std::system_category()};
    if ((information.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0U &&
        (information.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) == 0U) {
        // A file changed into a directory before open; it has not been pinned.
        if (!pin_directory) return std::make_error_code(std::errc::operation_not_permitted);
        WIN32_FIND_DATAW entry{};
        const auto search = FindFirstFileW((path / L"*").c_str(), &entry);
        if (search == INVALID_HANDLE_VALUE) {
            const auto error = GetLastError();
            if (error != ERROR_FILE_NOT_FOUND) return {static_cast<int>(error), std::system_category()};
        } else {
            struct FindCloseGuard {
                HANDLE handle;
                ~FindCloseGuard() { FindClose(handle); }
            } search_guard{search};
            for (;;) {
                const std::wstring_view name(entry.cFileName);
                if (name != L"." && name != L"..")
                    if (const auto error = RemoveWindowsStagingNode(path / name); error) return error;
                if (!FindNextFileW(search, &entry)) {
                    const auto error = GetLastError();
                    if (error != ERROR_NO_MORE_FILES) return {static_cast<int>(error), std::system_category()};
                    break;
                }
            }
        }
    }
    FILE_DISPOSITION_INFO disposition{};
    disposition.DeleteFile = TRUE;
    if (!SetFileInformationByHandle(handle, FileDispositionInfo, &disposition, sizeof(disposition)))
        return {static_cast<int>(GetLastError()), std::system_category()};
    return {};
}

std::error_code RemoveWindowsStaging(const std::filesystem::path& staging) {
    const auto absolute = AbsoluteWindowsBackupPath(staging);
    auto parts = SplitBackupWindowsPath(absolute.native());
    if (parts.components.empty()) return std::make_error_code(std::errc::operation_not_permitted);
    const auto leaf = parts.components.back();
    parts.components.pop_back();
    SafeDirectory parent;
    // Prove absence only beneath pinned non-reparse ancestors; a replacement
    // junction can otherwise hide the private tree and its incomplete guard.
    if (!parent.Open(std::filesystem::path(BackupWindowsApiName(parts.Name(), absolute.native().starts_with(L"\\\\?\\"))),
            false, true)) return {};
    return RemoveWindowsStagingNode(parent.path() / leaf);
}
#endif
class ExclusiveOutput {
  public:
    ExclusiveOutput(const SafeDirectory& directory, const std::filesystem::path& name)
        : path_(directory.path() / name) {
#ifdef _WIN32
        OwnerOnlySecurity security(path_);
        handle_ = CreateFileW(path_.c_str(), GENERIC_WRITE, 0, security.attributes(), CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        if (handle_ == INVALID_HANDLE_VALUE)
            throw BuildWin32Error("cannot exclusively create backup file", path_, GetLastError());
#else
        fd_ = ::openat(directory.fd(), name.string().c_str(), O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
        if (fd_ < 0) throw BuildErrnoError("cannot exclusively create safe backup file", path_, errno);
        try {
            RequireOwnerOnlyDescriptor(fd_, path_);
        } catch (...) {
            ::close(fd_); fd_ = -1;
            (void)::unlinkat(directory.fd(), name.string().c_str(), 0);
            throw;
        }
#endif
    }
    ~ExclusiveOutput() {
#ifdef _WIN32
        if (handle_ != INVALID_HANDLE_VALUE) CloseHandle(handle_);
#else
        if (fd_ >= 0) ::close(fd_);
#endif
    }
    void Write(const std::uint8_t* bytes, std::size_t count) {
        while (count != 0U) {
#ifdef _WIN32
            DWORD written = 0U;
            DWORD error = ERROR_SUCCESS;
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_BACKUP_WRITE_DISK_FULL_ONCE")) {
                error = ERROR_DISK_FULL;
            } else if (!WriteFile(handle_, bytes, static_cast<DWORD>(std::min<std::size_t>(count, MAXDWORD)),
                           &written, nullptr)) {
                error = GetLastError();
            } else if (written == 0U) {
                error = ERROR_WRITE_FAULT;
            }
            if (error != ERROR_SUCCESS) throw BuildWin32Error("backup copy write failed", path_, error);
#else
            ssize_t written;
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_BACKUP_WRITE_DISK_FULL_ONCE")) {
                errno = ENOSPC;
                written = -1;
            } else {
                written = ::write(fd_, bytes, count);
            }
            if (written < 0 && errno == EINTR) continue;
            if (written <= 0) throw BuildErrnoError("backup copy write failed", path_, written < 0 ? errno : EIO);
#endif
            bytes += written; count -= static_cast<std::size_t>(written);
        }
    }
    void Finish() {
        // A copied owner file has the same path as the later owner rewrite's
        // sync. Keep the observer at the rewrite boundary.
#ifdef _WIN32
        SyncOwnerFileHandle(handle_, path_, /*notify_observer=*/false);
        const auto handle = handle_; handle_ = INVALID_HANDLE_VALUE;
        if (!CloseHandle(handle)) throw BuildWin32Error("backup copy close failed", path_, GetLastError());
#else
        SyncOwnerFileDescriptor(fd_, path_, /*sync_metadata=*/true, /*notify_observer=*/false);
        const auto fd = fd_; fd_ = -1;
        if (::close(fd) != 0) throw BuildErrnoError("backup copy close failed", path_, errno);
#endif
    }
  private:
    std::filesystem::path path_;
#ifdef _WIN32
    HANDLE handle_ = INVALID_HANDLE_VALUE;
#else
    int fd_ = -1;
#endif
};
void PublishSafeFile(SafeDirectory& directory, const std::filesystem::path& name, const std::vector<std::uint8_t>& bytes) {
    ExclusiveOutput output(directory, name);
    output.Write(bytes.data(), bytes.size());
    output.Finish();
    directory.Sync();
}
void ReplaceSafeFile(SafeDirectory& directory, std::string_view name, const std::vector<std::uint8_t>& bytes) {
    const auto temporary = std::string(name) + ".tmp." + StoreIdHex(NewStoreId());
    PublishSafeFile(directory, temporary, bytes);
    directory.Replace(temporary, name);
    directory.Sync();
}
StoreManifest ReadBackupTableManifest(const std::filesystem::path& dir, const BackupTableCut& cut,
    const std::optional<CommitOwnerScope>& owner) {
    auto manifest = ReadStoreManifest(dir);
    if (!manifest || manifest->store_id != cut.epoch) throw std::runtime_error("backup table epoch mismatch: " + cut.name);
    if (manifest->commit_owner != owner) throw std::runtime_error("backup table owner scope mismatch: " + cut.name);
    RequireOpenableFeatures(manifest->features, AccessMode::kReadOnly, kKnownFeatures);
    if ((manifest->features.incompat & kFeatureSharedDurabilityLog) != 0U &&
        (manifest->follower || DecodeTableOptions(manifest->options).durability_mode == DurabilityMode::kRelaxed))
        throw std::runtime_error("backup shared_durability_log requires a synced primary table");
    return std::move(*manifest);
}

// Checks one table directory of a backup, or a copy of one, against its cut.
// `files` are the table's inventory files, relative to `dir`.
void ValidateTableCut(const std::filesystem::path& dir, const BackupTableCut& cut,
    const std::vector<std::filesystem::path>& files, const BackupCancel& cancelled,
    const std::optional<CommitOwnerScope>& owner, std::uint64_t* max_wal_time_ms = nullptr) {
    const auto manifest = ReadBackupTableManifest(dir, cut, owner);
    Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    std::uint64_t ceiling = 0U, generation = 0U;
    if (!TryParseVersionClockRecord(LoadFile(dir / "chunkdb.version", kVersionClockRecordSize), &ceiling) || ceiling <= cut.revision)
        throw std::runtime_error("backup clock is not above its cut");
    if (!TryParseSnapshotGenerationRecord(LoadFile(dir / "chunkdb.snapshot", kSnapshotGenerationRecordSize), &generation) || (generation & 1U) != 0U)
        throw std::runtime_error("backup snapshot generation is not stable");
    if (!IsValidInitializedStoreMarker(LoadFile(dir / ".chunkdb.initialized", kInitializedMarkerRecordSize))) throw std::runtime_error("invalid backup initialized marker");
    if (auto slots = ReadFeedSlotRecords(dir, cut.epoch, geometry.dims())) {
        if ((manifest.features.incompat & kFeatureFeedSlots) == 0U || slots->durable_watermark > cut.revision)
            throw std::runtime_error("backup slot frontier exceeds cut or has no feature");
        if (slots->filter_format && (manifest.features.incompat & kFeatureSlotFilters) == 0U)
            throw std::runtime_error("backup slot filters have no storage feature");
        if (slots->partition_format && (manifest.features.incompat & kFeatureSlotPartitions) == 0U)
            throw std::runtime_error("backup slot partitions have no storage feature");
        // A partition position is at or below its record's watermark, which is at or below the cut.
        for (const auto& slot : slots->slots) if (slot.written > cut.revision) throw std::runtime_error("backup slot exceeds cut");
    }
    const auto prefix = "tables/" + cut.name + "/";
    std::set<std::string> allowed{"table.manifest", "chunkdb.version", "chunkdb.snapshot", ".chunkdb.initialized", "chunkdb.slots", "chunkdb.index"};
    if ((manifest.features.incompat & kFeatureSharedDurabilityLog) != 0U) {
        const auto log = BuildMaterializedDurabilityCut(cut.epoch, geometry.dims(), cut.revision, generation);
        const auto segment = std::filesystem::path(kSharedDurabilityDirectory) / log.segment_name;
        const auto settled = std::filesystem::path(kSharedDurabilityDirectory) / kSharedDurabilitySettled;
        if (generation == 0U || std::find(files.begin(), files.end(), segment) == files.end() ||
            std::find(files.begin(), files.end(), settled) == files.end() ||
            LoadFile(dir / segment, log.segment.size()) != log.segment ||
            LoadFile(dir / settled, log.settled.size()) != log.settled)
            throw std::runtime_error("backup shared durability log does not certify its materialized cut");
        allowed.insert(segment.generic_string());
        allowed.insert(settled.generic_string());
    }
    ChunkCoordinateIndex retained(dir, geometry, cut.epoch, true);
    if (retained.maximum_recovered_revision() > cut.revision || retained.retained_deletion_floor() > cut.revision)
        throw std::runtime_error("backup retained identity exceeds cut");
    const auto observe_time = [&](std::uint64_t time) {
        if (max_wal_time_ms) *max_wal_time_ms = std::max(*max_wal_time_ms, time);
    };
    SharedFileInput inventory(dir / kChunkIndexFileName);
    if (!inventory) throw std::runtime_error("backup coordinate inventory is missing");
    const auto index_header = ReadIndexInventory(inventory, std::filesystem::file_size(dir / kChunkIndexFileName),
        geometry, cut.epoch, [&](const IndexInventoryEntry& entry) {
            const auto local = LargeChunkDirectory({}, entry.coord, geometry.dims()) / kChunkIndexFileName;
            if (std::filesystem::file_size(dir / local) != entry.committed_bytes)
                throw std::runtime_error("backup retained log contains an unpublished suffix");
            if (max_wal_time_ms) {
                SharedFileInput log(dir / local);
                const auto state = ReadChunkIndexLog(log, entry.committed_bytes, geometry, cut.epoch,
                    entry.coord, entry.committed_bytes);
                for (const auto& [_, identity] : state.latest) observe_time(identity.commit_time_ms);
                for (const auto& [_, identity] : state.empty_boundaries) observe_time(identity.commit_time_ms);
            }
            allowed.insert(local.generic_string());
        });
    if (index_header.compaction_pending) throw std::runtime_error("backup contains pending coordinate compaction");
    for (const auto& local : files) {
        Cancelled(cancelled);
        if (allowed.contains(local.generic_string())) continue;
        const auto relative = prefix + local.generic_string();
        if (std::distance(local.begin(), local.end()) != 2) throw std::runtime_error("unknown backup table artifact: " + relative);
        const auto stem = local.stem().string();
        ChunkCoord coord;
        if (!ParseChunkFilePath(local, geometry, &coord)) throw std::runtime_error("noncanonical backup chunk path");
        const auto full = dir / local;
        if (local.extension() == ".chk") {
            auto image = ParseChunkImage(LoadChunkImageFile(full, geometry, coord, cut.epoch, manifest.features),
                geometry, coord, cut.epoch, manifest.features);
            if (image.revision > cut.revision) throw std::runtime_error("backup image exceeds cut");
            observe_time(image.commit_time_ms);
            const auto boundary = retained.EmptyBoundary(coord);
            if (boundary)
                (void)ApplyRetainedEmptyBase(geometry, *boundary, image.revision, image.commit_time_ms,
                    image.schema_version, image.payload, image.presence_bitmap, image.vars, image.chunk_columns);
        } else if (local.extension() == ".wal") {
            std::vector<std::uint8_t> payload(geometry.ChunkPayloadBytes(), 0U), presence(ChunkPresenceBitmapBytes(geometry), 0U);
            ChunkVars vars; std::uint64_t base = 0U, schema = 0U, time = 0U;
            std::shared_ptr<const ChunkColumnState> chunk_columns;
            const auto image_path = full.parent_path() / (stem + ".chk");
            if (Present(image_path)) {
                auto image = ParseChunkImage(LoadChunkImageFile(image_path, geometry, coord, cut.epoch, manifest.features),
                    geometry, coord, cut.epoch, manifest.features);
                base = image.revision; schema = image.schema_version; time = image.commit_time_ms;
                payload = std::move(image.payload); presence = std::move(image.presence_bitmap); vars = std::move(image.vars);
                chunk_columns = std::move(image.chunk_columns);
            }
            const auto boundary = retained.EmptyBoundary(coord);
            if (boundary)
                (void)ApplyRetainedEmptyBase(geometry, *boundary, base, time, schema,
                    payload, presence, vars, chunk_columns);
            SharedFileInput input(full);
            if (!input) throw std::runtime_error("cannot read backup WAL");
            const auto size = std::filesystem::file_size(full);
            const auto replay = ReplayWalStream(input, size,
                geometry, coord, cut.epoch, manifest.features, base, schema,
                &payload, &presence, &vars, nullptr, &chunk_columns, [&] { Cancelled(cancelled); }, time,
                boundary ? std::optional{WalKnownIdentity{boundary->revision, boundary->commit_time_ms}} : std::nullopt);
            if ((!replay.replayable && !replay.torn_creation) ||
                (replay.tail_truncated_or_corrupt && !replay.stopped_at_crash_tail) || !replay.vars_problem.empty() ||
                replay.revision > cut.revision) throw std::runtime_error("backup WAL is damaged or exceeds cut");
            if (max_wal_time_ms && replay.replayable) {
                const auto length = replay.tail_truncated_or_corrupt ? replay.valid_end : size;
                (void)VisitWalStream(input, length, geometry, coord, cut.epoch, manifest.features,
                    [&](const FeedFrameInfo& frame, std::span<const std::uint8_t>) {
                        if (frame.revision <= cut.revision) observe_time(frame.commit_time_ms);
                    });
            }
        } else throw std::runtime_error("unknown backup chunk artifact: " + relative);
    }
}
void ValidateInventory(const std::filesystem::path& root, const BackupRecord& record, bool completing,
    const BackupCancel& cancelled = {}, std::uint64_t* max_wal_time_ms = nullptr) {
    ValidateRecord(record);
    RequirePath(root);
    if (!std::filesystem::is_directory(root)) throw std::runtime_error("backup directory is missing");
    if (!completing && (Present(root / kRestoreIncompleteName) || Present(root / kBackupIncompleteName)))
        throw std::runtime_error("backup publication is incomplete");
    std::set<std::string> expected_files, expected_dirs{"tables"};
    std::set<std::string> allowed{"chunkdb.manifest", "chunkdb.users", std::string(kMigrationsFileName),
        std::string(kRangesFileName)};
    for (const auto& table : record.tables) expected_dirs.insert("tables/" + table.name);
    for (const auto& file : record.files) {
        const auto relative = file.relative_path.generic_string();
        // Reject unrecognized root artifacts before opening any of them.
        // The root owner, if present, is checked against the manifest below.
        if (!file.relative_path.has_parent_path() && !allowed.contains(relative) && relative != "chunkdb.groups.owner" &&
            !IsTxnGroupFile(relative))
            throw std::runtime_error("unknown backup inventory artifact: " + relative);
        expected_files.insert(relative);
        auto parent = file.relative_path.parent_path();
        while (!parent.empty()) { expected_dirs.insert(parent.generic_string()); parent = parent.parent_path(); }
    }
    backup_detail::WalkDirectory(root, [&](const auto& entry) {
#ifdef _WIN32
        const auto relative_path = root.native().starts_with(L"\\\\?\\")
            ? std::filesystem::path(BackupWindowsRelativeName(entry.path().native(), root.native()))
            : entry.path().lexically_relative(root);
#else
        const auto relative_path = entry.path().lexically_relative(root);
#endif
        const auto relative = relative_path.generic_string();
        const auto type = entry.symlink_status().type();
        if (type == std::filesystem::file_type::directory) {
            if (!expected_dirs.erase(relative)) throw std::runtime_error("unexpected backup directory: " + relative);
        } else if (type == std::filesystem::file_type::regular) {
            if (relative == kBackupMarkerName || (completing && (relative == kBackupIncompleteName || relative == kRestoreIncompleteName))) return;
            if (!expected_files.erase(relative)) throw std::runtime_error("unexpected backup file: " + relative);
        } else throw std::runtime_error("unsafe backup entry: " + relative);
    });
    if (!expected_files.empty() || !expected_dirs.empty()) throw std::runtime_error("backup inventory entry is missing");
    const auto directory_manifest = ReadDataDirManifest(root);
    if (!directory_manifest) throw std::runtime_error("backup data-directory manifest is missing");
    RequireOpenableFeatures(directory_manifest->features, AccessMode::kReadOnly);
    // A copy never joins its group again: only the origin names it.
    if ((directory_manifest->features.incompat & kFeatureQuorumFailover) != 0U)
        throw std::runtime_error("backup data-directory manifest names a replication group membership");
    if (directory_manifest->commit_owner) {
        (void)CommitOwnerBootstrap::ReadInactiveRoot(root, *directory_manifest->commit_owner);
        allowed.insert("chunkdb.groups.owner");
    } else if (Present(root / "chunkdb.groups.owner")) throw std::runtime_error("unclaimed canonical commit owner exists");
    if (CheckTxnGroupFiles(root, directory_manifest->commit_owner))
        for (const auto* name : {kTxnGroupFile, kTxnGroupOwner, kTxnRequestsFile}) allowed.insert(name);
    std::set<StoreId> epochs;
    // Admit all table scopes before reading any chunk, including for checksums.
    for (const auto& cut : record.tables) {
        Cancelled(cancelled);
        const auto manifest = ReadBackupTableManifest(root / "tables" / cut.name, cut, directory_manifest->commit_owner);
        if (!epochs.insert(manifest.store_id).second) throw std::runtime_error("backup contains duplicate table epochs");
    }
    for (const auto& file : record.files) {
        const auto actual = InspectBackupFile(root, file.relative_path, cancelled);
        if (actual.size != file.size || actual.crc32 != file.crc32)
            throw std::runtime_error("backup inventory checksum or length mismatch: " + file.relative_path.generic_string());
    }
    if (const auto users = ReadUsersFileImage(root)) ValidateUsersImage(*users);
    (void)ReadMigrationRecords(root);
    CheckRangeDirectory(root, *directory_manifest);
    for (const auto& cut : record.tables) {
        Cancelled(cancelled);
        const auto prefix = std::filesystem::path("tables") / cut.name;
        const auto spelling = "tables/" + cut.name + "/";
        std::vector<std::filesystem::path> files;
        for (const auto& file : record.files) {
            const auto relative = file.relative_path.generic_string();
            if (relative.rfind(spelling, 0U) != 0U) continue;
            files.push_back(file.relative_path.lexically_relative(prefix));
            allowed.insert(relative);
        }
        ValidateTableCut(root / prefix, cut, files, cancelled, directory_manifest->commit_owner, max_wal_time_ms);
        // A skipped chunk has the table's dimensions and no file in the inventory.
        if (record.HasSkippedChunks(cut.name)) {
            const auto manifest = *ReadStoreManifest(root / prefix);
            const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
            for (const auto& chunk : record.skipped) {
                if (chunk.table != cut.name) continue;
                if (chunk.dims != geometry.dims())
                    throw std::runtime_error("skipped backup chunk has other dimensions than its table: " + cut.name);
                for (const auto& path : {ChunkDataPath(prefix, geometry, chunk.coord), ChunkWalPath(prefix, geometry, chunk.coord)})
                    if (allowed.contains(path.generic_string()))
                        throw std::runtime_error("skipped backup chunk is in the inventory: " + path.generic_string());
            }
        }
    }
    for (const auto& file : record.files)
        if (!allowed.contains(file.relative_path.generic_string())) throw std::runtime_error("unknown backup inventory artifact");
}
void SyncTreeImpl(const std::filesystem::path& root, const BackupCancel& cancelled) {
#ifdef _WIN32
    const auto absolute = AbsoluteWindowsBackupPath(root);
#else
    const auto absolute = std::filesystem::absolute(root).lexically_normal();
#endif
    std::vector<std::filesystem::path> dirs{absolute};
    backup_detail::WalkDirectory(absolute, [&](const auto& entry) {
        Cancelled(cancelled);
        if (entry.is_directory()) dirs.push_back(entry.path());
        else { RequireRegular(entry.path()); SyncFilePath(entry.path()); }
    });
    for (auto it = dirs.rbegin(); it != dirs.rend(); ++it) { Cancelled(cancelled); SyncDirectoryPath(*it); }
    SyncDirectoryPath(absolute.parent_path());
}
} // namespace

namespace {
bool HexNonce(std::string_view value) {
    return value.size() == 32U && std::all_of(value.begin(), value.end(), [](char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
    });
}
std::string_view StagingNonce(const std::string& name, const StoreId& data_dir_id) {
    if (name.size() == 65U && name[32] == '.' && name.substr(0U, 32U) == StoreIdHex(data_dir_id) &&
        HexNonce(std::string_view(name).substr(33U))) return std::string_view(name).substr(33U);
    return {};
}
}
void WriteBackupStagingOwner(const std::filesystem::path& staging, const StoreId& data_dir_id) {
    const auto name = staging.filename().string();
    const auto nonce = StagingNonce(name, data_dir_id);
    if (nonce.empty() || std::all_of(data_dir_id.begin(), data_dir_id.end(), [](auto b) { return b == 0U; }))
        throw std::invalid_argument("invalid backup staging identity");
    std::vector<std::uint8_t> bytes{'C', 'K', 'B', 'S'};
    bytes.insert(bytes.end(), data_dir_id.begin(), data_dir_id.end());
    bytes.insert(bytes.end(), nonce.begin(), nonce.end());
    WriteLe32(bytes, Crc32(bytes));
    SafeDirectory directory;
    directory.Open(staging, false);
    PublishSafeFile(directory, kBackupStagingOwnerName, bytes);
}

bool IsOwnedBackupStaging(const std::filesystem::path& staging, const StoreId& data_dir_id) {
    const auto name = staging.filename().string();
    const auto nonce = StagingNonce(name, data_dir_id);
    if (nonce.empty() || std::all_of(data_dir_id.begin(), data_dir_id.end(), [](auto b) { return b == 0U; })) return false;
#ifdef _WIN32
    const auto attributes = GetFileAttributesW(staging.c_str());
    if (attributes == INVALID_FILE_ATTRIBUTES) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) return false;
        throw std::filesystem::filesystem_error("cannot inspect backup staging", staging,
            std::error_code(static_cast<int>(error), std::system_category()));
    }
    if ((attributes & FILE_ATTRIBUTE_DIRECTORY) == 0U || (attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U) return false;
#else
    std::error_code error;
    const auto directory = std::filesystem::symlink_status(staging, error);
    if (error && error != std::errc::no_such_file_or_directory)
        throw std::filesystem::filesystem_error("cannot inspect backup staging", staging, error);
    if (directory.type() != std::filesystem::file_type::directory) return false;
#endif
    // Creation itself records ownership, including a crash before the guard.
    return true;
}

std::error_code RemoveBackupTemporaryTree(const std::filesystem::path& root) {
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_BACKUP_TEMPORARY_CLEANUP_INVALID_PATH_ONCE"))
            throw std::invalid_argument("injected backup temporary cleanup path refusal");
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_BACKUP_TEMPORARY_CLEANUP_OPEN_FAIL_ONCE"))
            throw std::filesystem::filesystem_error("injected backup temporary cleanup open failure", root,
                std::make_error_code(std::errc::permission_denied));
#ifdef _WIN32
        return RemoveWindowsStaging(root);
#else
        std::error_code error;
        std::filesystem::remove_all(root, error);
        return error;
#endif
    } catch (const std::filesystem::filesystem_error& failure) {
        return failure.code();
    } catch (const std::invalid_argument&) {
        return std::make_error_code(std::errc::operation_not_permitted);
    }
}

void RemoveBackupStaging(const std::filesystem::path& staging) noexcept {
    std::error_code error;
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_BACKUP_STAGING_CLEANUP_FAIL_ONCE"))
        error = std::make_error_code(std::errc::permission_denied);
    else {
#ifdef _WIN32
        try { error = RemoveWindowsStaging(staging); }
        catch (const std::filesystem::filesystem_error& failure) { error = failure.code(); }
        catch (const std::invalid_argument&) { error = std::make_error_code(std::errc::operation_not_permitted); }
#else
        std::filesystem::remove_all(staging, error);
#endif
    }
    if (!error) return;
    // Logging is best effort: this also runs from a destructor, where an
    // escaping exception (e.g. bad_alloc while formatting) would terminate.
    try {
        LogMessage(LogLevel::kWarn, LogComponent::kStore, "backup staging cleanup failed",
            {{"path", staging.string()}, {"error", error.message()}});
    } catch (...) {
    }
}

void RemoveOrphanedBackupStaging(const std::filesystem::path& data_dir, const StoreId& data_dir_id,
    const std::function<bool(const std::string& name)>& live) {
    auto root = data_dir / kBackupStagingName;
    const auto warn = [](std::string_view message, const std::filesystem::path& path, const std::error_code& error) {
        LogMessage(LogLevel::kWarn, LogComponent::kRecovery, message, {{"path", path.string()}, {"error", error.message()}});
    };
#ifdef _WIN32
    // Resolve the configured alias before admission, then keep every parent
    // pinned through listing, ownership checks and removal of its children.
    try { root = CanonicalBackupPath(root); }
    catch (const std::filesystem::filesystem_error& failure) { warn("cannot resolve backup staging", root, failure.code()); return; }
    catch (const std::runtime_error& failure) { warn(failure.what(), root, std::make_error_code(std::errc::io_error)); return; }
#endif
    std::error_code error;
    // Follow a configured root alias; the root itself is never removed.
    const auto status = std::filesystem::status(root, error);
    if (status.type() == std::filesystem::file_type::not_found || (!error && !std::filesystem::is_directory(status))) return;
    if (error) { warn("cannot inspect backup staging", root, error); return; }
#ifdef _WIN32
    SafeDirectory pinned;
    try { pinned.Open(root, false); }
    catch (const std::filesystem::filesystem_error& failure) { warn("cannot pin backup staging", root, failure.code()); return; }
    catch (const std::invalid_argument&) { warn("cannot pin backup staging", root, std::make_error_code(std::errc::operation_not_permitted)); return; }
#endif
    std::vector<std::filesystem::path> entries;
#ifdef _WIN32
    try {
        for (const auto& entry : backup_detail::DirectoryEntries(root)) entries.push_back(entry.path());
    } catch (const std::filesystem::filesystem_error& failure) {
        warn("cannot list backup staging", root, failure.code()); return;
    }
#else
    std::filesystem::directory_iterator it(root, error);
    for (const std::filesystem::directory_iterator end; !error && it != end; it.increment(error)) entries.push_back(it->path());
    if (error) { warn("cannot list backup staging", root, error); return; }
#endif
    for (const auto& entry : entries) {
        if (live) {
            if (live(entry.filename().string())) continue;
            // Its copy can have ended since the listing.
            std::error_code gone;
            if (std::filesystem::symlink_status(entry, gone).type() == std::filesystem::file_type::not_found) continue;
        }
        bool owned = false;
        try { owned = IsOwnedBackupStaging(entry, data_dir_id); }
        catch (const std::filesystem::filesystem_error& failure) { warn("cannot inspect backup staging", entry, failure.code()); continue; }
        if (!owned) {
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "unowned backup staging entry retained", {{"path", entry.string()}});
            continue;
        }
        // Staging never holds a backup marker or guard, so such an entry is a
        // published or unfinished destination. One that cannot be inspected is kept too.
        const auto holds = [&](std::string_view name) {
            std::error_code inspect;
            return std::filesystem::symlink_status(entry / name, inspect).type() != std::filesystem::file_type::not_found;
        };
        if (holds(kBackupMarkerName) || holds(kBackupIncompleteName) || holds(kRestoreIncompleteName)) {
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "backup destination in backup staging retained", {{"path", entry.string()}});
            continue;
        }
        LogMessage(LogLevel::kInfo, LogComponent::kRecovery, "removing interrupted backup staging", {{"path", entry.string()}});
        RemoveBackupStaging(entry);
    }
}

std::filesystem::path CanonicalBackupPath(const std::filesystem::path& path) {
    RequirePath(path);
#ifdef _WIN32
    auto ancestor = AbsoluteWindowsBackupPath(path);
    const bool explicit_namespace = path.native().starts_with(L"\\\\?\\");
    std::vector<std::wstring> suffix;
    for (;;) {
        const auto handle = CreateFileW(ancestor.c_str(), FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS, nullptr);
        if (handle == INVALID_HANDLE_VALUE) {
            const auto error = GetLastError();
            auto parts = SplitBackupWindowsPath(ancestor.native());
            if ((error != ERROR_FILE_NOT_FOUND && error != ERROR_PATH_NOT_FOUND) || parts.components.empty())
                throw std::filesystem::filesystem_error("cannot resolve backup path", ancestor,
                    std::error_code(static_cast<int>(error), std::system_category()));
            suffix.push_back(parts.components.back());
            parts.components.pop_back();
            ancestor = std::filesystem::path(BackupWindowsApiName(parts.Name(), explicit_namespace));
            continue;
        }
        struct Close {
            HANDLE handle;
            ~Close() { CloseHandle(handle); }
        } close{handle};
        const auto required = GetFinalPathNameByHandleW(handle, nullptr, 0U, FILE_NAME_NORMALIZED | VOLUME_NAME_DOS);
        if (required == 0U)
            throw std::filesystem::filesystem_error("cannot resolve backup path", ancestor,
                std::error_code(static_cast<int>(GetLastError()), std::system_category()));
        if (required == std::numeric_limits<DWORD>::max()) throw std::length_error("resolved backup path is too long");
        std::wstring native(static_cast<std::size_t>(required) + 1U, L'\0');
        const auto length = GetFinalPathNameByHandleW(handle, native.data(), static_cast<DWORD>(native.size()),
            FILE_NAME_NORMALIZED | VOLUME_NAME_DOS);
        if (length == 0U)
            throw std::filesystem::filesystem_error("cannot resolve backup path", ancestor,
                std::error_code(static_cast<int>(GetLastError()), std::system_category()));
        if (length >= native.size()) throw std::runtime_error("backup path changed while resolving its name");
        native.resize(length);
        auto resolved = SplitBackupWindowsPath(native);
        for (auto part = suffix.rbegin(); part != suffix.rend(); ++part) resolved.components.push_back(*part);
        return std::filesystem::path(BackupWindowsApiName(resolved.Name(), explicit_namespace));
    }
#else
    // A relative path whose first name does not exist would stay relative.
    return std::filesystem::weakly_canonical(std::filesystem::absolute(path));
#endif
}

namespace {
// `statement` names the clause in errors; `destination` selects BACKUP TO.
std::filesystem::path ResolveBackupPath(const std::filesystem::path& directory, const std::filesystem::path& requested,
    bool destination, BackupTestHook* hook) {
    const std::string statement = destination ? "BACKUP TO" : "RESTORE TABLE ... FROM";
    if (directory.empty())
        throw std::invalid_argument(std::string(destination ? "BACKUP" : "RESTORE TABLE") +
            " requires --backup-dir; set --backup-dir to a backup directory");
    RequirePath(directory); RequirePath(requested);
    if (requested.empty() || requested.is_absolute() || requested.has_root_path() ||
        requested.native().find(static_cast<std::filesystem::path::value_type>('\\')) != std::filesystem::path::string_type::npos)
        throw std::invalid_argument(statement + " requires a relative name under --backup-dir");
    for (const auto& part : requested)
        if (part == "..") throw std::invalid_argument(statement + " must not contain '..' components");
    const auto relative = requested.lexically_normal();
    if (relative == ".") throw std::invalid_argument(statement + " requires a backup name");
    const auto root = CanonicalBackupPath(directory);
    RequireNoPathLinks(CanonicalBackupPath(root), relative);
    if (hook) hook->Run(BackupTestHook::Point::kAfterTargetValidation, {}, 0U);
    // Keep descendant names for the later no-follow pin; resolving again
    // could erase a junction inserted after the path check inspected it.
#ifdef _WIN32
    const auto target = AbsoluteWindowsBackupPath(root / relative);
#else
    const auto target = (root / relative).lexically_normal();
#endif
    if (!Within(target, root) || target == root)
        throw std::invalid_argument(std::string(destination ? "backup destination" : "backup") + " escapes --backup-dir");
    return target;
}
} // namespace
std::filesystem::path ResolveBackupTarget(const std::filesystem::path& directory, const std::filesystem::path& requested,
    BackupTestHook* hook) {
    return ResolveBackupPath(directory, requested, true, hook);
}
std::filesystem::path ResolveBackupSource(const std::filesystem::path& directory, const std::filesystem::path& requested) {
    const auto target = ResolveBackupPath(directory, requested, false, nullptr);
    if (!Present(target)) throw std::invalid_argument("backup '" + requested.string() + "' does not exist under --backup-dir");
    return target;
}
void RequireDisjointBackupPaths(const std::filesystem::path& source, const std::filesystem::path& target) {
    if (target.empty()) throw std::invalid_argument("backup target is empty");
    const auto source_path = CanonicalBackupPath(source), target_path = CanonicalBackupPath(target);
    if (Within(source_path, target_path) || Within(target_path, source_path)) throw std::invalid_argument("backup and source directories overlap");
}
bool RequireBackupTarget(const std::filesystem::path& source, const std::filesystem::path& target) {
    RequireDisjointBackupPaths(source, target);
    if (!Present(target)) return false;
    if (!std::filesystem::is_directory(target) ||
#ifdef _WIN32
            !WindowsBackupDirectoryEmpty(AbsoluteWindowsBackupPath(target)))
#else
            !std::filesystem::is_empty(target))
#endif
        throw std::invalid_argument("backup destination must be absent or empty");
    return true;
}

std::unique_ptr<SharedFileInput> OpenBackupSourceFile(const std::filesystem::path& path) {
    RequirePath(path);
    SafeDirectory parent;
    parent.Open(path.parent_path(), false);
    try {
#ifdef _WIN32
        return std::make_unique<SharedFileInput>(parent.path() / path.filename());
#else
        return std::make_unique<SharedFileInput>(path, parent.fd());
#endif
    } catch (const std::runtime_error& error) {
        throw std::runtime_error("invalid backup source file " + path.string() + ": " + error.what());
    }
}

std::vector<std::filesystem::path> ListBackupSourceDirectory(const std::filesystem::path& path) {
    RequirePath(path);
    SafeDirectory directory;
    directory.Open(path, false);
    std::vector<std::filesystem::path> names;
#ifdef _WIN32
    for (const auto& entry : backup_detail::OpenDirectory(directory.path(), true))
        names.push_back(entry.path().filename());
#else
    const int fd = ::dup(directory.fd());
    if (fd < 0) throw std::runtime_error("cannot enumerate backup source directory: " + path.string());
    DIR* entries = ::fdopendir(fd);
    if (!entries) {
        ::close(fd);
        throw std::runtime_error("cannot enumerate backup source directory: " + path.string());
    }
    const auto close = [](DIR* stream) { (void)::closedir(stream); };
    const std::unique_ptr<DIR, decltype(close)> owned(entries, close);
    for (;;) {
        errno = 0;
        const auto* entry = ::readdir(owned.get());
        if (entry == nullptr) {
            if (errno != 0) throw std::runtime_error("cannot enumerate backup source directory: " + path.string());
            break;
        }
        const std::string_view name(entry->d_name);
        if (name != "." && name != "..") names.emplace_back(name);
    }
#endif
    return names;
}

void RemoveBackupSourceFiles(const std::filesystem::path& path, const std::vector<std::filesystem::path>& names) {
    for (const auto& name : names) {
        RequireRelative(name);
        if (name.has_parent_path()) throw std::invalid_argument("archive removal requires a file name");
    }
    RequirePath(path);
    SafeDirectory directory;
    directory.Open(path, false);
    for (const auto& name : names) directory.Remove(name.string(), true);
    directory.Sync();
}
void PrepareBackupTarget(const std::filesystem::path& source, const std::filesystem::path& target, BackupTestHook* hook,
    const std::filesystem::path& backup_directory) {
    RequireBackupTarget(source, target);
    if (hook) hook->Run(BackupTestHook::Point::kBeforeTargetCreate, {}, 0U);
    SafeDirectory directory;
    directory.Open(target, true, false,
        backup_directory.empty() ? backup_directory : CanonicalBackupPath(backup_directory));
    directory.RequireUnshared();
    if (!directory.Empty()) throw std::invalid_argument("backup destination must be absent or empty");
    PublishSafeFile(directory, kBackupIncompleteName, BackupGuardBytes(kBackupIncompleteName));
}
void EnsureBackupDirectory(const std::filesystem::path& path) {
    RequirePath(path); SafeDirectory directory; directory.Open(path, true); directory.Sync();
}
void RequireNotBackupDirectory(const std::filesystem::path& path, AccessMode access_mode) {
    auto check = [access_mode](const auto& dir) {
        if (Present(dir / kBackupIncompleteName) || Present(dir / kRestoreIncompleteName))
            throw std::runtime_error("backup or incomplete restore directory cannot be opened; use chunkdb_restore");
        if (!Present(dir / kBackupMarkerName)) return;
        // Read-only opening writes nothing, so a completed backup stays one.
        if (access_mode == AccessMode::kReadOnly &&
            std::filesystem::symlink_status(dir / kBackupMarkerName).type() == std::filesystem::file_type::regular)
            return;
        throw std::runtime_error(
            "backup or incomplete restore directory cannot be opened; use chunkdb_restore, or open a completed "
            "backup read-only");
    };
#ifdef _WIN32
    const auto absolute = AbsoluteWindowsBackupPath(path);
#else
    const auto absolute = std::filesystem::absolute(path).lexically_normal();
#endif
    check(absolute);
    if (absolute.parent_path().filename() == "tables") check(absolute.parent_path().parent_path());
}
BackupFileRecord InspectBackupFile(const std::filesystem::path& root, const std::filesystem::path& relative, const BackupCancel& cancelled) {
    RequirePath(root); RequireRelative(relative); RequireNoPathLinks(CanonicalBackupPath(root), relative); RequireRegular(root / relative);
    SharedFileInput input(root / relative);
    std::array<std::uint8_t, 65536U> buffer{}; std::uint64_t size = 0; std::uint32_t crc = 0;
    for (;;) {
        Cancelled(cancelled);
        const auto count = input.ReadSome({buffer.data(), buffer.size()});
        if (count == 0U) break;
        if (count > std::numeric_limits<std::uint64_t>::max() - size) throw std::length_error("backup file too large");
        size += count; crc = Crc32Extend(crc, buffer.data(), count);
    }
    return {relative, size, crc};
}
namespace {
BackupFileRecord CopyOpenedBackupFile(SharedFileHandle& input, const std::filesystem::path& root,
    const std::filesystem::path& relative, std::uint64_t size, const BackupCancel& cancelled,
    bool exact_size = false, const BackupFileProducer& produce = {}) {
    const auto changed = [&] {
        return std::runtime_error("backup inventory checksum or length mismatch: " + relative.generic_string());
    };
    if (exact_size && input.Size() != size) throw changed();
#ifdef _WIN32
    const auto target = AbsoluteWindowsBackupPath(root) / relative;
#else
    const auto target = std::filesystem::absolute(root).lexically_normal() / relative;
#endif
    SafeDirectory directory;
    directory.Open(target.parent_path(), true);
    ExclusiveOutput output(directory, target.filename());
    std::array<std::uint8_t, 65536U> buffer{}; auto remaining = size; std::uint32_t crc = 0;
    const auto write = [&](std::span<const std::uint8_t> bytes) {
        Cancelled(cancelled);
        if (bytes.size() > remaining) throw changed();
        output.Write(bytes.data(), bytes.size());
        remaining -= bytes.size();
        crc = Crc32Extend(crc, bytes.data(), bytes.size());
    };
    if (produce) produce(input, write);
    while (!produce && remaining != 0U) {
        Cancelled(cancelled); const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(remaining, buffer.size()));
        std::size_t read = 0U;
        while (read < count) {
            const auto n = input.Read({buffer.data() + read, count - read});
            if (n == 0U) throw std::runtime_error("backup required prefix was shortened");
            read += n;
        }
        write(std::span(buffer).first(count));
    }
    if (remaining != 0U) throw changed();
    if (exact_size && input.Read({buffer.data(), 1U}) != 0U) throw changed();
    // A staging link can still name a live table file. Release the reader
    // as soon as the last byte is checked, before syncing the destination.
    input.Close();
    output.Finish();
    directory.Sync();
    return {relative, size, crc};
}
}  // namespace

BackupFileRecord CopyBackupFile(const std::filesystem::path& source, const std::filesystem::path& root,
    const std::filesystem::path& relative, std::uint64_t size, const BackupCancel& cancelled, BackupTestHook* hook,
    const BackupFileProducer& produce) {
    RequirePath(source); RequirePath(root); RequireRelative(relative); RequireRegular(source); RequireNoPathLinks(CanonicalBackupPath(root), relative);
    if (hook) hook->Run(BackupTestHook::Point::kBeforeCopyCreate, {}, 0U);
    SharedFileHandle input(source, /*sequential=*/true);
    if (hook) hook->Run(BackupTestHook::Point::kAfterCopySourceOpen, relative.generic_string(), 0U);
    return CopyOpenedBackupFile(input, root, relative, size, cancelled, false, produce);
}
std::vector<std::uint8_t> ReadBackupFile(const std::filesystem::path& source, std::uint64_t size, const BackupCancel& cancelled) {
    RequirePath(source); RequireRegular(source);
    if (size > std::numeric_limits<std::size_t>::max()) throw std::length_error("backup file too large");
    SharedFileInput input(source);
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(size));
    std::size_t at = 0U;
    while (at != bytes.size()) {
        Cancelled(cancelled);
        const auto count = std::min<std::size_t>(bytes.size() - at, 65536U);
        const auto read = input.ReadSome({bytes.data() + at, count});
        if (read == 0U) throw std::runtime_error("backup required prefix was shortened");
        at += read;
    }
    return bytes;
}
std::vector<std::uint8_t> SerializeBackupRecord(const BackupRecord& record) {
    ValidateRecord(record);
    if (record.tables.size() > std::numeric_limits<std::uint32_t>::max() || record.files.size() > std::numeric_limits<std::uint32_t>::max())
        throw std::length_error("too many backup inventory records");
    // Preserve older readers when neither extension is needed.
    const auto version = record.archive_anchor ? (record.archive_anchor->captured_through_ms != 0U ? 4U : 3U) :
        (record.skipped.empty() ? 1U : 2U);
    std::vector<std::uint8_t> bytes(kMagic.begin(), kMagic.end());
    WriteLe16(bytes, static_cast<std::uint16_t>(version));
    WriteLe16(bytes, 0U);
    WriteLe64(bytes, record.created_at_ms); WriteLe32(bytes, static_cast<std::uint32_t>(record.tables.size()));
    for (const auto& table : record.tables) { PutString(bytes, table.name); bytes.insert(bytes.end(), table.epoch.begin(), table.epoch.end()); WriteLe64(bytes, table.revision); }
    WriteLe32(bytes, static_cast<std::uint32_t>(record.files.size()));
    for (const auto& file : record.files) { PutString(bytes, file.relative_path.generic_string()); WriteLe64(bytes, file.size); WriteLe32(bytes, file.crc32); }
    if (version >= 2U) {
        if (record.skipped.size() > std::numeric_limits<std::uint32_t>::max()) throw std::length_error("too many skipped backup chunks");
        WriteLe32(bytes, static_cast<std::uint32_t>(record.skipped.size()));
        for (const auto& chunk : record.skipped) {
            PutString(bytes, chunk.table);
            bytes.push_back(chunk.dims);
            WriteLe64(bytes, static_cast<std::uint64_t>(chunk.coord.x));
            WriteLe64(bytes, static_cast<std::uint64_t>(chunk.coord.y));
            if (chunk.dims == 3U) WriteLe64(bytes, static_cast<std::uint64_t>(chunk.coord.z));
            PutString(bytes, chunk.code);
        }
    }
    if (record.archive_anchor) {
        bytes.insert(bytes.end(), record.archive_anchor->chain.begin(), record.archive_anchor->chain.end());
        WriteLe64(bytes, record.archive_anchor->seal);
        if (version == 4U) WriteLe64(bytes, record.archive_anchor->captured_through_ms);
    }
    WriteLe32(bytes, Crc32(bytes));
    if (bytes.size() > kMaxBackupRecordBytes)
        throw std::length_error("the backup record would take " + std::to_string(bytes.size()) + " bytes, more than " +
            std::to_string(kMaxBackupRecordBytes));
    return bytes;
}
BackupRecord ParseBackupRecord(const std::vector<std::uint8_t>& bytes) {
    if (bytes.size() > kMaxBackupRecordBytes)
        throw std::runtime_error("backup marker is larger than " + std::to_string(kMaxBackupRecordBytes) + " bytes");
    if (bytes.size() < 28U || !std::equal(kMagic.begin(), kMagic.end(), bytes.begin()) ||
        ReadLe32(bytes, bytes.size() - 4U) != Crc32(bytes.data(), bytes.size() - 4U)) throw std::runtime_error("invalid backup marker or checksum");
    Reader reader(bytes, bytes.size() - 4U);
    const auto version = reader.U16();
    if ((version < 1U || version > 4U) || reader.U16() != 0U) throw std::runtime_error("unsupported backup marker version");
    BackupRecord record; record.created_at_ms = reader.U64(); auto tables = reader.U32();
    if (tables > reader.left() / 28U) throw std::runtime_error("truncated backup tables");
    for (std::uint32_t i = 0; i < tables; ++i) { BackupTableCut cut; cut.name = reader.String(); cut.epoch = reader.Id(); cut.revision = reader.U64(); record.tables.push_back(std::move(cut)); }
    auto files = reader.U32(); if (files > reader.left() / 16U) throw std::runtime_error("truncated backup inventory");
    for (std::uint32_t i = 0; i < files; ++i) { BackupFileRecord file; file.relative_path = ParseInventoryPath(reader.String()); file.size = reader.U64(); file.crc32 = reader.U32(); record.files.push_back(std::move(file)); }
    if (version >= 2U) {
        const auto skipped = reader.U32();
        const std::size_t anchor_bytes = version < 3U ? 0U : StoreId{}.size() + (version == 4U ? 2U : 1U) * sizeof(std::uint64_t);
        if (reader.left() < anchor_bytes || (version == 2U && skipped == 0U) ||
            skipped > (reader.left() - anchor_bytes) / 25U)
            throw std::runtime_error("truncated skipped backup chunks or archive anchor");
        for (std::uint32_t i = 0; i < skipped; ++i) {
            BackupSkippedChunk chunk;
            chunk.table = reader.String();
            chunk.dims = reader.U8();
            if (chunk.dims != 2U && chunk.dims != 3U) throw std::runtime_error("invalid skipped backup chunk dimensions");
            chunk.coord.x = static_cast<std::int64_t>(reader.U64());
            chunk.coord.y = static_cast<std::int64_t>(reader.U64());
            if (chunk.dims == 3U) chunk.coord.z = static_cast<std::int64_t>(reader.U64());
            chunk.code = reader.String();
            record.skipped.push_back(std::move(chunk));
        }
    }
    if (version >= 3U) {
        record.archive_anchor = BackupRecord::ArchiveAnchor{reader.Id(), reader.U64()};
        if (version == 4U) {
            record.archive_anchor->captured_through_ms = reader.U64();
            if (record.archive_anchor->captured_through_ms == 0U) throw std::runtime_error("missing backup archive capture time");
        }
    }
    if (reader.left() != 0U) throw std::runtime_error("backup marker has trailing bytes");
    ValidateRecord(record);
    return record;
}
BackupRecord ReadBackupRecord(const std::filesystem::path& root) {
    const auto bytes = ReadOptionalRegularFile(root / kBackupMarkerName, kMaxBackupRecordBytes, "backup marker");
    if (!bytes) throw std::runtime_error("backup marker is missing: " + root.string());
    return ParseBackupRecord(*bytes);
}
bool BackupRecord::HasSkippedChunks(std::string_view table) const {
    return std::any_of(skipped.begin(), skipped.end(), [&](const auto& chunk) { return chunk.table == table; });
}
BackupTableCopy CopyBackupTable(const std::filesystem::path& backup, std::string_view table,
    const std::filesystem::path& directory, const BackupCancel& cancelled, const BackupCopyProgress& progress) {
    RequirePath(backup); RequirePath(directory);
    if (Present(backup / kRestoreIncompleteName) || Present(backup / kBackupIncompleteName))
        throw std::runtime_error("backup publication is incomplete");
    const auto record = ReadBackupRecord(backup);
    const auto found = std::find_if(record.tables.begin(), record.tables.end(),
        [&](const BackupTableCut& cut) { return cut.name == table; });
    if (found == record.tables.end()) throw std::invalid_argument("the backup has no table '" + std::string(table) + "'");
    const auto inventory_file = [&](std::string_view name) {
        return std::find_if(record.files.begin(), record.files.end(),
            [&](const BackupFileRecord& file) { return file.relative_path == name; });
    };
    const auto manifest_file = inventory_file(kDataDirManifestFileName);
    if (manifest_file == record.files.end()) throw std::runtime_error("backup inventory is missing the data-directory manifest");
    SafeDirectory backup_source;
    backup_source.Open(backup, false);
    const auto manifest_path = backup_source.path() / kDataDirManifestFileName;
    auto manifest_input = backup_source.OpenFile(std::filesystem::path(kDataDirManifestFileName));
    if (manifest_file->size > kDataDirManifestMaxSize || manifest_input.Size() != manifest_file->size)
        throw std::runtime_error("backup inventory length mismatch: chunkdb.manifest");
    Cancelled(cancelled);
    const auto manifest_bytes = ReadMeasuredFile(manifest_input, manifest_file->size, manifest_path);
    manifest_input.Close();
    if (Crc32(manifest_bytes) != manifest_file->crc32)
        throw std::runtime_error("backup inventory checksum mismatch: chunkdb.manifest");
    const auto source = ParseDataDirManifest(manifest_bytes);
    RequireOpenableFeatures(source.features, AccessMode::kReadOnly);
    const auto owner_file = inventory_file("chunkdb.groups.owner");
    if (source.commit_owner) {
        if (owner_file == record.files.end()) throw std::runtime_error("backup inventory is missing the canonical commit owner");
        const auto owner = CommitOwnerBootstrap::ReadInactiveRoot(backup, *source.commit_owner);
        if (owner.size() != owner_file->size || Crc32(owner) != owner_file->crc32)
            throw std::runtime_error("backup inventory checksum or length mismatch: chunkdb.groups.owner");
    } else if (owner_file != record.files.end() || Present(backup / "chunkdb.groups.owner")) {
        throw std::runtime_error("unclaimed canonical commit owner exists");
    }
    BackupTableCopy copy;
    copy.cut = *found;
    for (const auto& other : record.tables)
        if (other.epoch != copy.cut.epoch) copy.other_epochs.push_back(other.epoch);
    copy.skipped_chunks = record.HasSkippedChunks(table);
    const auto prefix = std::filesystem::path("tables") / copy.cut.name;
    const auto spelling = "tables/" + copy.cut.name + "/";
    // Inventory files of the table by their spelling relative to it, and the
    // directories that hold them.
    std::map<std::string, const BackupFileRecord*> expected;
    std::set<std::string> directories;
    std::uint64_t total = 0U;
    for (const auto& file : record.files) {
        if (file.relative_path.generic_string().rfind(spelling, 0U) != 0U) continue;
        const auto local = file.relative_path.lexically_relative(prefix);
        expected.emplace(local.generic_string(), &file);
        for (auto parent = local.parent_path(); !parent.empty(); parent = parent.parent_path())
            directories.insert(parent.generic_string());
        if (file.size > std::numeric_limits<std::uint64_t>::max() - total) throw std::length_error("backup table too large");
        total += file.size;
    }
    RequireNoPathLinks(backup_source.path(), prefix);
    const auto root = backup / prefix;
    if (std::filesystem::symlink_status(root).type() != std::filesystem::file_type::directory)
        throw std::runtime_error("backup table directory is missing: " + spelling);
    SafeDirectory table_source;
    table_source.OpenDescendant(backup_source, prefix);
    std::size_t seen = 0U;
    backup_detail::WalkDirectory(root, [&](const auto& entry) {
        Cancelled(cancelled);
#ifdef _WIN32
        const auto relative_path = root.native().starts_with(L"\\\\?\\")
            ? std::filesystem::path(BackupWindowsRelativeName(entry.path().native(), root.native()))
            : entry.path().lexically_relative(root);
#else
        const auto relative_path = entry.path().lexically_relative(root);
#endif
        const auto relative = relative_path.generic_string();
        const auto type = entry.symlink_status().type();
        if (type == std::filesystem::file_type::directory) {
            if (!directories.erase(relative)) throw std::runtime_error("unexpected backup directory: " + spelling + relative);
        } else if (type == std::filesystem::file_type::regular) {
            if (!expected.contains(relative)) throw std::runtime_error("unexpected backup file: " + spelling + relative);
            ++seen;
        } else throw std::runtime_error("unsafe backup entry: " + spelling + relative);
    });
    if (seen != expected.size() || !directories.empty()) throw std::runtime_error("backup inventory entry is missing");
    std::uint64_t copied_files = 0U;
    if (progress) progress(0U, 0U, expected.size(), total);
    for (const auto& [name, file] : expected) {
        const auto local = file->relative_path.lexically_relative(prefix);
        const auto copied = [&] {
            SafeDirectory descendant;
            const auto parent = local.parent_path();
            if (!parent.empty()) descendant.OpenDescendant(table_source, parent);
            const auto& source_directory = parent.empty() ? table_source : descendant;
            auto input = source_directory.OpenFile(local.filename());
            return CopyOpenedBackupFile(input, directory, local, file->size, cancelled, /*exact_size=*/true);
        }();
        if (copied.crc32 != file->crc32)
            throw std::runtime_error("backup inventory checksum mismatch: " + file->relative_path.generic_string());
        copy.files.push_back(local);
        copy.bytes += file->size;
        ++copied_files;
        if (progress) progress(copied_files, copy.bytes, expected.size(), total);
    }
    // The copied manifest still names the backed-up directory's owner scope.
    ValidateTableCut(directory, copy.cut, copy.files, cancelled, source.commit_owner);
    return copy;
}
void ValidateBackupContents(const std::filesystem::path& root, const BackupRecord& record, const BackupCancel& cancelled) {
    ValidateInventory(root, record, true, cancelled);
}
void ValidateBackupInventory(const std::filesystem::path& root, const BackupRecord& record, std::uint64_t* max_wal_time_ms) {
    ValidateInventory(root, record, false, {}, max_wal_time_ms);
}
void SyncBackupTree(const std::filesystem::path& root, const BackupCancel& cancelled) { SyncTreeImpl(root, cancelled); }
void CompleteBackupGuard(const std::filesystem::path& root, std::string_view guard, std::string_view phase,
    BackupGuardSyncFailure failure_policy, BackupTestHook* hook) {
    SafeDirectory directory;
    directory.Open(root, false);
    const auto failpoint = [&](std::string_view suffix) {
        return "CHUNKDB_FAILPOINT_" + std::string(phase) + "_" + std::string(suffix) + "_ONCE";
    };
    const auto remove_fail = failpoint("GUARD_REMOVE_FAIL");
    const auto sync_fail = failpoint("COMPLETE_SYNC_FAIL");
    const auto reinstate_fail = failpoint("GUARD_REINSTATE_FAIL");
    const auto crash_remove = "CHUNKDB_FAILPOINT_CRASH_" + std::string(phase) + "_AFTER_GUARD_REMOVE_ONCE";
    const auto crash_complete = "CHUNKDB_FAILPOINT_CRASH_" + std::string(phase) + "_AFTER_COMPLETE_ONCE";
    if (ConsumeFailpointEnv(remove_fail.c_str())) throw std::runtime_error("injected publication guard removal failure");
    directory.Remove(guard);
    CrashAtFailpoint(crash_remove.c_str());
    try {
        if (hook) hook->Run(BackupTestHook::Point::kAfterRestoreGuardRemoval, {}, 0U);
        if (ConsumeFailpointEnv(sync_fail.c_str())) throw std::runtime_error("injected publication completion sync failure");
        directory.Sync();
    } catch (const std::exception& completion) {
        if (failure_policy == BackupGuardSyncFailure::kPreserve)
            throw BackupPublicationUnknownError(std::string("publication outcome is unknown; installed restore was preserved: ") + completion.what());
        try {
            if (ConsumeFailpointEnv(reinstate_fail.c_str())) throw std::runtime_error("injected guard reinstatement failure");
            PublishSafeFile(directory, guard, BackupGuardBytes(guard));
        } catch (const std::exception& reinstatement) {
            throw BackupPublicationUnknownError(std::string("publication outcome is unknown: ") + completion.what() + "; guard reinstatement failed: " + reinstatement.what());
        }
        throw;
    }
    CrashAtFailpoint(crash_complete.c_str());
}
void CompleteBackup(const std::filesystem::path& root, const BackupRecord& record, const BackupCancel& cancelled) {
    if (!Present(root / kBackupIncompleteName)) throw std::runtime_error("backup incomplete guard is missing");
    ValidateInventory(root, record, true, cancelled); Cancelled(cancelled); SyncBackupTree(root, cancelled);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_BEFORE_MARKER_ONCE");
    SafeDirectory directory;
    directory.Open(root, false);
    ReplaceSafeFile(directory, kBackupMarkerName, SerializeBackupRecord(record));
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_MARKER_ONCE");
    Cancelled(cancelled);
    EnterStatementDecision();
    CompleteBackupGuard(root, kBackupIncompleteName, "BACKUP");
}

namespace {
void ReadStreamBytes(SharedFileInput& input, std::span<std::uint8_t> bytes) {
    while (!bytes.empty()) {
        const auto count = input.ReadSome(bytes);
        if (count == 0U) throw std::runtime_error("truncated backup stream");
        bytes = bytes.subspan(count);
    }
}

void CountStreamMetadata(std::uint64_t& total, std::size_t bytes) {
    if (bytes > kMaxBackupRecordBytes - total) throw std::runtime_error("backup stream inventory is too large");
    total += bytes;
}

std::vector<std::uint8_t> ReadStreamDescriptor(SharedFileInput& input, std::size_t max_name,
    std::size_t suffix, std::uint64_t& metadata_bytes, std::uint32_t& digest) {
    std::vector<std::uint8_t> bytes(4U);
    ReadStreamBytes(input, bytes);
    const auto length = ReadLe32(bytes, 0U);
    if (length == 0U || length > max_name) throw std::runtime_error("invalid backup stream name length");
    const auto size = bytes.size() + length + suffix;
    CountStreamMetadata(metadata_bytes, size);
    bytes.resize(size);
    ReadStreamBytes(input, std::span(bytes).subspan(4U));
    digest = Crc32Extend(digest, bytes.data(), bytes.size());
    return bytes;
}

// Only names the backup writer can produce may reach the filesystem. This
// also rules out Windows device names, streams and case aliases.
std::filesystem::path StreamInventoryPath(const std::string& spelling, const std::set<std::string>& tables) {
    const auto path = ParseInventoryPath(spelling);
    if (spelling == "chunkdb.manifest" || spelling == kUsersFileName ||
        spelling == kMigrationsFileName || spelling == kRangesFileName || spelling == "chunkdb.groups.owner" ||
        IsTxnGroupFile(spelling)) return path;
    auto it = path.begin();
    if (*it++ == "tables" && it != path.end() && tables.contains((it++)->string()) && it != path.end()) {
        const auto part = *it++;
        if (it == path.end()) {
            if (part == "table.manifest" || part == "chunkdb.version" || part == "chunkdb.snapshot" ||
                part == ".chunkdb.initialized" || part == kFeedSlotsFileName || part == kChunkIndexFileName) return path;
        } else if (std::next(it) == path.end()) {
            const auto& name = *it;
            if (part == kSharedDurabilityDirectory &&
                (name == kSharedDurabilitySettled || name == kSharedDurabilitySegment ||
                 name == "segment-0000000000000002")) return path;
            for (const std::uint8_t dims : {std::uint8_t{2}, std::uint8_t{3}}) {
                LargeChunkCoord large;
                if (!ParseLargeChunkName(part.string(), dims, &large) || LargeChunkDirectory({}, large, dims) != part)
                    continue;
                ChunkCoord chunk;
                if (name == kChunkIndexFileName ||
                    ((name.extension() == ".chk" || name.extension() == ".wal") &&
                     ParseChunkFileStem(name.stem().string(), dims, &chunk) &&
                     ChunkFileStem(chunk, dims) == name.stem().string())) return path;
            }
        }
    }
    throw std::runtime_error("invalid backup stream inventory path");
}

void UnpackBackupStream(SharedFileInput& input, const std::filesystem::path& root) {
    std::vector<std::uint8_t> header(24U);
    ReadStreamBytes(input, header);
    if (!std::equal(kStreamMagic.begin(), kStreamMagic.end(), header.begin()) ||
        ReadLe16(header, 4U) != 1U || ReadLe16(header, 6U) != 0U)
        throw std::runtime_error("unsupported backup stream header");
    auto digest = Crc32(header);
    std::uint64_t metadata_bytes = 28U; // fixed bytes of the equivalent backup marker
    BackupRecord record;
    record.created_at_ms = ReadLe64(header, 8U);
    const auto table_count = ReadLe32(header, 16U), file_count = ReadLe32(header, 20U);
    std::set<std::string> tables;
    for (std::uint32_t i = 0U; i < table_count; ++i) {
        const auto descriptor = ReadStreamDescriptor(input, kMaxTableNameLength, 24U, metadata_bytes, digest);
        const auto length = ReadLe32(descriptor, 0U);
        BackupTableCut cut;
        cut.name.assign(reinterpret_cast<const char*>(descriptor.data() + 4U), length);
        if (!IsTableDirectoryName(cut.name) || !tables.insert(cut.name).second)
            throw std::runtime_error("invalid or repeated backup stream table");
        std::copy_n(descriptor.data() + 4U + length, cut.epoch.size(), cut.epoch.begin());
        cut.revision = ReadLe64(descriptor, descriptor.size() - 8U);
        record.tables.push_back(std::move(cut));
    }
    EnsureBackupDirectory(root / "tables");
    std::set<std::string> paths;
    std::array<std::uint8_t, kBackupStreamBlockBytes> buffer{};
    for (std::uint32_t i = 0U; i < file_count; ++i) {
        const auto descriptor = ReadStreamDescriptor(input, kStreamPathBytes, 12U, metadata_bytes, digest);
        const auto length = ReadLe32(descriptor, 0U);
        const std::string spelling(reinterpret_cast<const char*>(descriptor.data() + 4U), length);
        const auto path = StreamInventoryPath(spelling, tables);
        if (!paths.insert(spelling).second) throw std::runtime_error("repeated backup stream inventory path");
        const auto size = ReadLe64(descriptor, descriptor.size() - 12U);
        const auto expected = ReadLe32(descriptor, descriptor.size() - 4U);
        SafeDirectory directory;
        directory.Open((root / path).parent_path(), true);
        ExclusiveOutput output(directory, path.filename());
        std::uint32_t crc = 0U;
        for (auto remaining = size; remaining != 0U;) {
            const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(remaining, buffer.size()));
            ReadStreamBytes(input, std::span(buffer).first(count));
            crc = Crc32Extend(crc, buffer.data(), count);
            output.Write(buffer.data(), count);
            remaining -= count;
        }
        if (crc != expected) throw std::runtime_error("backup stream file checksum mismatch: " + spelling);
        output.Finish();
        directory.Sync();
        record.files.push_back({path, size, crc});
    }
    std::vector<std::uint8_t> trailer(8U);
    ReadStreamBytes(input, trailer);
    if (!std::equal(kStreamEnd.begin(), kStreamEnd.end(), trailer.begin()) || ReadLe32(trailer, 4U) != digest)
        throw std::runtime_error("backup stream inventory digest mismatch");
    if (input.ReadSome({buffer.data(), 1U}) != 0U) throw std::runtime_error("trailing bytes after backup stream");
    CompleteBackup(root, record);
}
} // namespace

namespace {
class BackupStreamEncoder final : public BackupStreamSource {
  public:
    BackupStreamEncoder(std::filesystem::path root, BackupRecord record, BackupCancel cancelled,
        BackupCopyProgress progress)
        : root_(std::move(root)), record_(std::move(record)), cancelled_(cancelled), progress_(std::move(progress)) {
        if (record_.tables.size() > std::numeric_limits<std::uint32_t>::max() ||
            record_.files.size() > std::numeric_limits<std::uint32_t>::max())
            throw std::length_error("too many backup stream inventory records");
        std::uint64_t metadata_bytes = 28U;
        for (const auto& table : record_.tables) CountStreamMetadata(metadata_bytes, 28U + table.name.size());
        for (const auto& file : record_.files) {
            Cancelled(cancelled_);
            const auto size = file.relative_path.generic_string().size();
            if (size > kStreamPathBytes) throw std::length_error("backup stream path too long");
            CountStreamMetadata(metadata_bytes, 16U + size);
            if (file.size > std::numeric_limits<std::uint64_t>::max() - total_bytes_)
                throw std::length_error("backup stream byte count overflows");
            total_bytes_ += file.size;
        }
    }

    BackupStreamFragment Next() override {
        CheckCancelled();
        bytes_.clear();
        if (!header_sent_) {
            header_sent_ = true;
            Report();
            bytes_.assign(kStreamMagic.begin(), kStreamMagic.end());
            WriteLe16(bytes_, 1U);
            WriteLe16(bytes_, 0U);
            WriteLe64(bytes_, record_.created_at_ms);
            WriteLe32(bytes_, static_cast<std::uint32_t>(record_.tables.size()));
            WriteLe32(bytes_, static_cast<std::uint32_t>(record_.files.size()));
            return Descriptor();
        }
        if (table_ < record_.tables.size()) {
            const auto& table = record_.tables[table_++];
            PutString(bytes_, table.name);
            bytes_.insert(bytes_.end(), table.epoch.begin(), table.epoch.end());
            WriteLe64(bytes_, table.revision);
            return Descriptor();
        }
        while (file_ < record_.files.size()) {
            const auto& file = record_.files[file_];
            if (!file_descriptor_sent_) {
                file_descriptor_sent_ = true;
                PutString(bytes_, file.relative_path.generic_string());
                WriteLe64(bytes_, file.size);
                WriteLe32(bytes_, file.crc32);
                return Descriptor();
            }
            if (!input_) {
                input_.emplace(root_ / file.relative_path);
                remaining_ = file.size;
                crc_ = 0U;
            }
            // The caller drained the previous fragment before asking for this one.
            if (const auto count = std::exchange(pending_bytes_, 0U); count != 0U) {
                bytes_done_ += count;
                Report();
                CheckCancelled();
            }
            if (remaining_ != 0U) {
                const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(remaining_, buffer_.size()));
                const auto block = std::span(buffer_).first(count);
                ReadStreamBytes(*input_, block);
                crc_ = Crc32Extend(crc_, block.data(), block.size());
                remaining_ -= count;
                pending_bytes_ = count;
                return {block, false};
            }
            if (crc_ != file.crc32 || input_->ReadSome({buffer_.data(), 1U}) != 0U)
                throw std::runtime_error("private backup copy changed during streaming");
            input_.reset();
            file_descriptor_sent_ = false;
            ++file_;
            Report();
            CheckCancelled();
        }
        bytes_.assign(kStreamEnd.begin(), kStreamEnd.end());
        WriteLe32(bytes_, digest_);
        return {bytes_, true};
    }

  private:
    void CheckCancelled() const {
        CheckStatementCancellation();
        Cancelled(cancelled_);
    }
    BackupStreamFragment Descriptor() {
        CheckCancelled();
        digest_ = Crc32Extend(digest_, bytes_.data(), bytes_.size());
        return {bytes_, false};
    }
    void Report() const {
        if (progress_) progress_(file_, bytes_done_, record_.files.size(), total_bytes_);
    }

    std::filesystem::path root_;
    BackupRecord record_;
    BackupCancel cancelled_;
    BackupCopyProgress progress_;
    std::vector<std::uint8_t> bytes_;
    std::array<std::uint8_t, kBackupStreamBlockBytes> buffer_{};
    std::optional<SharedFileInput> input_;
    std::size_t table_ = 0U, file_ = 0U, pending_bytes_ = 0U;
    std::uint64_t remaining_ = 0U, bytes_done_ = 0U, total_bytes_ = 0U;
    std::uint32_t crc_ = 0U, digest_ = 0U;
    bool header_sent_ = false, file_descriptor_sent_ = false;
};
} // namespace

std::unique_ptr<BackupStreamSource> OpenBackupStream(std::filesystem::path root, BackupRecord record,
    BackupCancel cancelled, BackupCopyProgress progress) {
    return std::make_unique<BackupStreamEncoder>(std::move(root), std::move(record), cancelled, std::move(progress));
}

void ExtractBackupStream(const std::filesystem::path& stream, const std::filesystem::path& unpacked) {
    RequireRegular(stream);
    PrepareBackupTarget(stream, unpacked);
    SharedFileInput input(stream);
    UnpackBackupStream(input, unpacked);
}
} // namespace chunkdb
