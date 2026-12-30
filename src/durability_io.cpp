#include "checkpoint.hpp"
#include "request_storage_timing.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <mutex>
#include <new>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/zrle.hpp"
#include "commit_owner_artifact_identity.hpp"
#include "durability_io.hpp"
#include "file_permissions.hpp"
#include "wal_stream_pool.hpp"

#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/syscall.h>
#endif
#endif

namespace chunkdb {

bool IsDiskSpaceExhausted(const std::error_code& error) {
    if (error == std::errc::no_space_on_device) return true;
#ifdef _WIN32
    return error == std::error_code(ERROR_DISK_QUOTA_EXCEEDED, std::system_category());
#else
    return error == std::error_code(EDQUOT, std::generic_category()) ||
        error == std::error_code(EDQUOT, std::system_category());
#endif
}

namespace {
thread_local DurabilitySyncState* current_sync_state = nullptr;
}  // namespace

ScopedDurabilitySync::ScopedDurabilitySync(DurabilitySyncState* state) noexcept
    : previous_(std::exchange(current_sync_state, state)) {}

ScopedDurabilitySync::~ScopedDurabilitySync() {
    current_sync_state = previous_;
}

DurabilitySyncState* ScopedDurabilitySync::Current() noexcept {
    return current_sync_state;
}

void ScopedDurabilitySync::Check() {
    if (current_sync_state && current_sync_state->fence_.load(std::memory_order_acquire))
        throw std::runtime_error("store is fail-closed after a durability failure; run RECOVER TABLE or restart");
}

void ScopedDurabilitySync::Fail() noexcept {
    if (current_sync_state) current_sync_state->fence_.store(true, std::memory_order_release);
}

void WriteAtomicTempFile(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes,
    bool durable_sync, bool enable_generic_failpoints, const char* temp_sync_failpoint) {
    const AtomicFileProducer produce = [&](const AtomicFileSink& sink) { sink(bytes); };
    WriteAtomicTempFile(path, produce, durable_sync, enable_generic_failpoints, temp_sync_failpoint);
}

namespace {
#ifdef CHUNKDB_FAILPOINTS
thread_local std::function<void(const std::filesystem::path&)> before_directory_sync;
thread_local std::function<bool(const std::filesystem::path&)> sync_failure;
bool SyncFailsForTests(NativeFilePath path) { return sync_failure && sync_failure(path.path()); }
#endif
std::atomic<bool> g_directory_sync_observed{false};
std::mutex g_directory_sync_observer_mutex;
std::function<void(const std::filesystem::path&)> g_directory_sync_observer;

void NoteDirectorySynced(const std::filesystem::path& path) {
    if (!g_directory_sync_observed.load(std::memory_order_acquire)) {
        return;
    }
    std::lock_guard lock(g_directory_sync_observer_mutex);
    if (g_directory_sync_observer) {
        g_directory_sync_observer(path);
    }
}

std::atomic<bool> g_descriptor_close_observed{false};
std::mutex g_descriptor_close_observer_mutex;
std::function<void(int)> g_descriptor_close_observer;

std::atomic<bool> g_file_sync_observed{false};
std::mutex g_file_sync_observer_mutex;
std::function<void(const std::filesystem::path&)> g_file_sync_observer;

void NoteFileSynced(NativeFilePath path) {
    if (!g_file_sync_observed.load(std::memory_order_acquire)) {
        return;
    }
    std::lock_guard lock(g_file_sync_observer_mutex);
    if (g_file_sync_observer) {
        g_file_sync_observer(path.path());
    }
}
}  // namespace

#ifdef CHUNKDB_FAILPOINTS
void SetBeforeDirectorySyncHookForTests(std::function<void(const std::filesystem::path&)> hook) {
    before_directory_sync = std::move(hook);
}
void SetSyncFailureHookForTests(std::function<bool(const std::filesystem::path&)> hook) {
    sync_failure = std::move(hook);
}
#endif

void SetDirectorySyncObserverForTests(std::function<void(const std::filesystem::path&)> observer) {
    std::lock_guard lock(g_directory_sync_observer_mutex);
    g_directory_sync_observed.store(static_cast<bool>(observer), std::memory_order_release);
    g_directory_sync_observer = std::move(observer);
}

void SetDescriptorCloseObserverForTests(std::function<void(int)> observer) {
    std::lock_guard lock(g_descriptor_close_observer_mutex);
    g_descriptor_close_observed.store(static_cast<bool>(observer), std::memory_order_release);
    g_descriptor_close_observer = std::move(observer);
}

void SetFileSyncObserverForTests(std::function<void(const std::filesystem::path&)> observer) {
    std::lock_guard lock(g_file_sync_observer_mutex);
    g_file_sync_observed.store(static_cast<bool>(observer), std::memory_order_release);
    g_file_sync_observer = std::move(observer);
}

#ifdef _WIN32
std::mutex g_windows_durability_warning_mutex;
std::unordered_set<std::string> g_windows_directory_sync_warning_paths;

void LogWindowsDirectorySyncUnavailableOnce(
    const std::filesystem::path& path,
    DWORD error_code,
    const std::string& error_message) {
    const std::string path_key = CanonicalPathKey(path);
    {
        std::lock_guard lock(g_windows_durability_warning_mutex);
        if (!g_windows_directory_sync_warning_paths.insert(path_key).second) {
            return;
        }
    }

    LogMessage(
        LogLevel::kError,
        LogComponent::kStore,
        "strict durability unavailable on Windows; directory sync capability missing",
        {
            {"path", path_key},
            {"step", "directory_sync"},
            {"error_code", std::to_string(static_cast<unsigned long>(error_code))},
            {"error_message", error_message},
            {"impact", "strict durability mode cannot be honored on this filesystem/runtime"},
        });
}
#endif
[[nodiscard]] static std::system_error BuildErrnoError(
    std::string_view action,
    NativeFilePath path,
    int err) {
    return std::system_error(err, std::generic_category(),
        std::string(action) + ": " + path.string() +
        " (errno=" + std::to_string(err) +
        ", msg='" + std::strerror(err) + "')");
}

std::system_error BuildErrnoError(std::string_view action, const std::filesystem::path& path, int err) {
    return BuildErrnoError(action, NativeFilePath(path), err);
}

#ifdef _WIN32
[[nodiscard]] static std::system_error BuildWin32Error(
    std::string_view action,
    NativeFilePath path,
    DWORD code) {
    const auto cause = code == ERROR_DISK_FULL || code == ERROR_HANDLE_DISK_FULL
        ? std::error_code(ENOSPC, std::generic_category())
        : std::error_code(static_cast<int>(code), std::system_category());
    return std::system_error(cause,
        std::string(action) + ": " + path.string() +
        " (win32=" + std::to_string(static_cast<unsigned long>(code)) +
        ", msg='" + std::system_category().message(static_cast<int>(code)) + "')");
}

std::system_error BuildWin32Error(std::string_view action, const std::filesystem::path& path, unsigned long code) {
    return BuildWin32Error(action, NativeFilePath(path), code);
}
#endif
// Entries live on the sync caller's stack. The store mutex protects only
// registration, so a different inode never waits for this one's I/O.
// Compare the open handles' identities to cover archive links and to avoid
// serializing distinct generations published under the same path.
class DurabilitySyncState::Active {
  public:
#ifdef _WIN32
    Active(HANDLE handle, NativeFilePath)
        : state_(ScopedDurabilitySync::Current()) {
        if (!state_) return;
        identity_ = ReadCommitOwnerNativeIdentity(handle);
        Enter();
    }
#else
    Active(int fd, NativeFilePath path)
        : state_(ScopedDurabilitySync::Current()) {
        if (!state_) return;
        struct stat info {};
        if (::fstat(fd, &info) != 0)
            throw BuildErrnoError("failed to identify artifact for durability sync", path, errno);
        identity_ = {info.st_dev, info.st_ino};
        Enter();
    }
#endif

    Active(const Active&) = delete;
    Active& operator=(const Active&) = delete;

    ~Active() {
        if (!state_) return;
        bool notify;
        {
            std::lock_guard lock(state_->mutex_);
            Active** entry = &state_->active_;
            while (*entry != this) entry = &(*entry)->next_;
            *entry = next_;
            notify = state_->waiters_ != 0U;
        }
        if (notify) state_->completed_.notify_all();
    }

  private:
    void Enter() {
        std::unique_lock lock(state_->mutex_);
        const auto idle = [this] {
            for (auto* entry = state_->active_; entry != nullptr; entry = entry->next_)
                if (entry->identity_ == identity_) return false;
            return true;
        };
        if (!idle()) {
            struct Waiter {
                std::size_t& count;
                explicit Waiter(std::size_t& waiters) : count(waiters) { ++count; }
                ~Waiter() { --count; }
            } waiter(state_->waiters_);
            state_->completed_.wait(lock, idle);
        }
        ScopedDurabilitySync::Check();
        next_ = std::exchange(state_->active_, this);
    }

    DurabilitySyncState* state_;
    Active* next_ = nullptr;
#ifdef _WIN32
    CommitOwnerNativeIdentity identity_;
#else
    struct Identity {
        dev_t device = 0;
        ino_t inode = 0;
        bool operator==(const Identity&) const = default;
    } identity_;
#endif
};

#ifdef _WIN32
// Closes `handle` once and marks it closed, also when CloseHandle fails, so
// no caller closes it again.
void CloseHandleChecked(HANDLE& handle, NativeFilePath path, const char* action) {
    const HANDLE closing = std::exchange(handle, INVALID_HANDLE_VALUE);
    if (CloseHandle(closing) == 0) {
        throw BuildWin32Error(action, path, GetLastError());
    }
}

void FlushHandleChecked(HANDLE handle, NativeFilePath path, const char* action,
    bool live = false, bool inject_failure = false) {
    const RequestStorageTimer sync(RequestStoragePhase::kSync);
#ifdef CHUNKDB_FAILPOINTS
    inject_failure = inject_failure || SyncFailsForTests(path);
#endif
    if (!inject_failure && FlushFileBuffers(handle) != 0) return;
    const DWORD error = inject_failure ? ERROR_IO_DEVICE : GetLastError();
    if (live) ScopedDurabilitySync::Fail();
    throw SyncFailedError(BuildWin32Error(action, path, error), live && ScopedDurabilitySync::Current());
}

void WriteAtomicTempFile(
    const std::filesystem::path& tmp_path,
    const AtomicFileProducer& produce,
    bool durable_sync,
    bool enable_generic_failpoints,
    const char* temp_sync_failpoint) {
    OwnerOnlySecurity security(tmp_path);
    const std::wstring tmp_w = tmp_path.wstring();
    // CREATE_NEW (not CREATE_ALWAYS) so an existing name is an error rather than a
    // silent truncate, and OPEN_REPARSE_POINT so we never write through a symlink
    // or junction. Mirrors the O_EXCL | O_NOFOLLOW stance on POSIX.
    HANDLE handle = CreateFileW(
        tmp_w.c_str(),
        GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        security.attributes(),
        CREATE_NEW,
        FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT,
        nullptr);
    if (handle == INVALID_HANDLE_VALUE) {
        throw BuildWin32Error("failed to open temporary file", tmp_path, GetLastError());
    }

    try {
        if (enable_generic_failpoints &&
            ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_WRITE_FAIL_ONCE")) {
            throw std::runtime_error(
                "injected temporary file write failure: " + tmp_path.string());
        }
        produce([&](std::span<const std::uint8_t> bytes) {
            const RequestStorageTimer write(RequestStoragePhase::kFileWrite);
            std::size_t offset = 0;
            while (offset < bytes.size()) {
                const std::size_t remaining = bytes.size() - offset;
                const DWORD chunk = static_cast<DWORD>(std::min<std::size_t>(remaining, 1U << 20U));
                DWORD written = 0;
                const BOOL ok = WriteFile(
                    handle,
                    bytes.data() + offset,
                    chunk,
                    &written,
                    nullptr);
                if (ok == 0 || written != chunk) {
                    throw BuildWin32Error("failed to write temporary file", tmp_path, GetLastError());
                }
                offset += written;
            }
        });

        if (durable_sync) {
            FlushHandleChecked(handle, tmp_path, "failed to flush temporary file", false,
                (enable_generic_failpoints && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_SYNC_FAIL_ONCE")) ||
                    (temp_sync_failpoint != nullptr && ConsumeFailpointEnv(temp_sync_failpoint)));
        }

        if (enable_generic_failpoints &&
            ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_CLOSE_FAIL_ONCE")) {
            throw std::runtime_error(
                "injected temporary file close failure: " + tmp_path.string());
        }

        CloseHandleChecked(handle, tmp_path, "failed to close temporary file");
    } catch (...) {
        if (handle != INVALID_HANDLE_VALUE) {
            (void)CloseHandle(handle);
        }
        std::error_code cleanup_ec;
        std::filesystem::remove(tmp_path, cleanup_ec);
        throw;
    }
}

namespace {

std::error_code RenameByHandle(
    const std::filesystem::path& tmp_path,
    const std::filesystem::path& target_path,
    bool replace_if_exists) {
    // Preserve native absolute names: CRT absolute-path normalization can
    // damage UNC roots and extended namespace prefixes before rename.
    const std::wstring target_w = target_path.native().starts_with(L"\\\\") ?
        target_path.native() : std::filesystem::absolute(target_path).wstring();
    if (kFailpointsCompiled && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RENAME_BUFFER_ALLOC_ONCE"))
        throw std::bad_alloc();
    std::vector<std::uint8_t> rename_bytes(
        sizeof(FILE_RENAME_INFO) + target_w.size() * sizeof(wchar_t));
    auto* rename_info = reinterpret_cast<FILE_RENAME_INFO*>(rename_bytes.data());
    rename_info->ReplaceIfExists = replace_if_exists ? TRUE : FALSE;
    rename_info->RootDirectory = nullptr;
    rename_info->FileNameLength = static_cast<DWORD>(target_w.size() * sizeof(wchar_t));
    std::memcpy(rename_info->FileName, target_w.data(), rename_info->FileNameLength);

    // The extended information class uses a DWORD in the same first four
    // bytes and can replace a target whose readers share delete access.
    // Keep the ABI values usable with headers predating their symbolic names.
    constexpr auto rename_info_ex = static_cast<FILE_INFO_BY_HANDLE_CLASS>(22);
    constexpr DWORD replace_with_posix_semantics = 0x00000001U | 0x00000002U;
    if (replace_if_exists)
        std::memcpy(rename_bytes.data(), &replace_with_posix_semantics, sizeof(DWORD));
    const bool unsupported = replace_if_exists && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RENAME_INFO_EX_UNSUPPORTED_ONCE");
    // Finish all fallible preparation before acquiring the handle. Keep
    // the checked close below for both rename outcomes.
    const HANDLE tmp_handle = CreateFileW(tmp_path.c_str(), DELETE | SYNCHRONIZE,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (tmp_handle == INVALID_HANDLE_VALUE)
        return std::error_code(static_cast<int>(GetLastError()), std::system_category());
    BOOL rename_ok = FALSE;
    DWORD rename_error = ERROR_SUCCESS;
    if (unsupported) {
        rename_error = ERROR_INVALID_PARAMETER;
    } else {
        rename_ok = SetFileInformationByHandle(
            tmp_handle,
            replace_if_exists ? rename_info_ex : FileRenameInfo,
            rename_info,
            static_cast<DWORD>(rename_bytes.size()));
        rename_error = rename_ok != 0 ? ERROR_SUCCESS : GetLastError();
    }
    // Older kernels retain their original atomic rename path. An ordinary
    // access/sharing error must not trigger a different publication strategy.
    if (!rename_ok && replace_if_exists &&
        (rename_error == ERROR_INVALID_PARAMETER || rename_error == ERROR_NOT_SUPPORTED ||
         rename_error == ERROR_INVALID_FUNCTION)) {
        rename_info->ReplaceIfExists = TRUE;
        rename_ok = SetFileInformationByHandle(
            tmp_handle,
            FileRenameInfo,
            rename_info,
            static_cast<DWORD>(rename_bytes.size()));
        rename_error = rename_ok != 0 ? ERROR_SUCCESS : GetLastError();
    }

    const BOOL close_ok = CloseHandle(tmp_handle);
    const DWORD close_error = close_ok != 0 ? ERROR_SUCCESS : GetLastError();

    if (rename_ok == 0) {
        return std::error_code(static_cast<int>(rename_error), std::system_category());
    }
    if (close_ok == 0) {
        return std::error_code(static_cast<int>(close_error), std::system_category());
    }
    return {};
}

}  // namespace

std::error_code ReplacePathAtomically(
    const std::filesystem::path& tmp_path,
    const std::filesystem::path& target_path) {
    return RenameByHandle(tmp_path, target_path, /*replace_if_exists=*/true);
}

std::error_code MovePathNoReplace(
    const std::filesystem::path& tmp_path,
    const std::filesystem::path& target_path) {
    const auto ec = RenameByHandle(tmp_path, target_path, /*replace_if_exists=*/false);
    if (ec.value() == ERROR_ALREADY_EXISTS || ec.value() == ERROR_FILE_EXISTS) {
        return std::make_error_code(std::errc::file_exists);
    }
    return ec;
}

namespace {
// A directory cannot move while any process has a file below it open, and an
// indexer or a scanner opens new files for a moment. Name those processes, so
// a move that stays refused can be explained.
void LogDirectoryUsers(const std::filesystem::path& directory) {
    struct Users {
        ULONG count;
        ULONG_PTR ids[64];
    };
    using Query = LONG(NTAPI*)(HANDLE, ULONG_PTR*, void*, ULONG, int);
    constexpr int kProcessIdsUsingFile = 47;
    const auto module = GetModuleHandleW(L"ntdll.dll");
    const auto address = module ? GetProcAddress(module, "NtQueryInformationFile") : nullptr;
    if (!address) return;
    Query query = nullptr;
    static_assert(sizeof(query) == sizeof(address));
    std::memcpy(&query, &address, sizeof(query));

    std::vector<std::filesystem::path> paths{directory};
    std::error_code error;
    std::filesystem::recursive_directory_iterator it(directory, error);
    for (const std::filesystem::recursive_directory_iterator end; !error && it != end && paths.size() < 256U; it.increment(error))
        paths.push_back(it->path());
    for (const auto& path : paths) {
        const HANDLE handle = CreateFileW(path.wstring().c_str(), FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        if (handle == INVALID_HANDLE_VALUE) continue;
        ULONG_PTR status[2]{};
        Users users{};
        const bool known = query(handle, status, &users, sizeof(users), kProcessIdsUsingFile) >= 0;
        (void)CloseHandle(handle);
        if (!known) continue;
        for (ULONG i = 0; i < users.count && i < 64U; ++i) {
            const auto id = static_cast<DWORD>(users.ids[i]);
            std::wstring image(1024U, L'\0');
            auto length = static_cast<DWORD>(image.size());
            const HANDLE process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE, id);
            if (process == nullptr || QueryFullProcessImageNameW(process, 0, image.data(), &length) == 0) length = 0;
            if (process != nullptr) (void)CloseHandle(process);
            image.resize(length);
            LogMessage(LogLevel::kWarn, LogComponent::kStore, "a process holds a file of a directory that cannot move",
                {{"path", path.string()}, {"process", std::to_string(id)}, {"image", std::filesystem::path(image).string()}});
        }
    }
}
}  // namespace

std::error_code MoveDirectoryNoReplace(
    const std::filesystem::path& from,
    const std::filesystem::path& to) {
    constexpr int kAttempts = 10;
    for (int attempt = 1;; ++attempt) {
        // Without MOVEFILE_REPLACE_EXISTING the move fails when `to` exists.
        if (MoveFileExW(from.wstring().c_str(), to.wstring().c_str(), MOVEFILE_WRITE_THROUGH) != 0) {
            return {};
        }
        const DWORD error = GetLastError();
        if (error == ERROR_ALREADY_EXISTS || error == ERROR_FILE_EXISTS) {
            return std::make_error_code(std::errc::file_exists);
        }
        const bool held = error == ERROR_ACCESS_DENIED || error == ERROR_SHARING_VIOLATION || error == ERROR_LOCK_VIOLATION;
        if (!held || attempt == kAttempts) {
            if (held) {
                try {
                    LogDirectoryUsers(from);
                } catch (const std::exception&) {
                    // The report is best effort; the move error is returned.
                }
            }
            return std::error_code(static_cast<int>(error), std::system_category());
        }
        // The same wait as for a file replacement: the holder is another
        // process, which gives no signal when it closes the file.
        std::this_thread::sleep_for(std::chrono::milliseconds(5 * attempt));
    }
}

std::error_code ExchangeDirectories(const std::filesystem::path&, const std::filesystem::path&) {
    return std::make_error_code(std::errc::function_not_supported);
}

namespace {
void SyncDirectoryHandle(HANDLE handle, const std::filesystem::path& path, bool live, bool inject_failure = false) {
    const RequestStorageTimer sync(RequestStoragePhase::kSync);
#ifdef CHUNKDB_FAILPOINTS
    inject_failure = inject_failure || SyncFailsForTests(path);
#endif
    DWORD error;
    if (inject_failure) {
        error = ERROR_IO_DEVICE;
    } else if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WINDOWS_DIRECTORY_SYNC_CAPABILITY_ERROR_ONCE")) {
        error = ERROR_INVALID_FUNCTION;
    } else if (FlushFileBuffers(handle) == 0) {
        error = GetLastError();
    } else {
        return;
    }
    if (live) ScopedDurabilitySync::Fail();
    const bool fenced = live && ScopedDurabilitySync::Current();
    if (error == ERROR_ACCESS_DENIED || error == ERROR_INVALID_HANDLE || error == ERROR_INVALID_FUNCTION) {
        LogWindowsDirectorySyncUnavailableOnce(path, error, std::system_category().message(static_cast<int>(error)));
        throw SyncFailedError(BuildWin32Error("strict durability requires Windows directory sync capability", path, error), fenced);
    }
    throw SyncFailedError(BuildWin32Error(live ? "failed to sync directory" : "failed to sync owner directory", path, error), fenced);
}

// Returns false, without syncing, when `missing_ok` and `path` does not exist.
bool SyncFileAt(NativeFilePath path, bool missing_ok, bool inject_failure,
    const std::function<void()>* rewrite = nullptr) {
    HANDLE handle = CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr,
        OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (handle == INVALID_HANDLE_VALUE) {
        const DWORD open_error = GetLastError();
        if (missing_ok && (open_error == ERROR_FILE_NOT_FOUND || open_error == ERROR_PATH_NOT_FOUND)) {
            return false;
        }
        throw BuildWin32Error("failed to open file for durability sync", path, open_error);
    }
    try {
        {
            const DurabilitySyncState::Active sync(handle, path);
            if (rewrite) (*rewrite)();
#ifdef CHUNKDB_FAILPOINTS
            inject_failure = inject_failure || ConsumeFailpointEnv("CHUNKDB_FAILPOINT_FULL_SYNC_FILE_FAIL_ONCE");
#endif
            FlushHandleChecked(handle, path, "failed to sync file", true, inject_failure);
        }
        CloseHandleChecked(handle, path, "failed to close synced file");
    } catch (const std::exception&) {
        if (handle != INVALID_HANDLE_VALUE) (void)CloseHandle(handle);
        throw;
    }
    return true;
}

bool SyncDirectoryAt(const std::filesystem::path& path, bool missing_ok, bool inject_failure) {
#ifdef CHUNKDB_FAILPOINTS
    if (before_directory_sync) before_directory_sync(path);
#endif
    const std::wstring path_w = path.wstring();
    HANDLE handle = CreateFileW(
        path_w.c_str(),
        GENERIC_READ | GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        nullptr,
        OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS,
        nullptr);
    if (handle == INVALID_HANDLE_VALUE) {
        const DWORD open_error = GetLastError();
        if (missing_ok && (open_error == ERROR_FILE_NOT_FOUND || open_error == ERROR_PATH_NOT_FOUND)) {
            return false;
        }
        throw BuildWin32Error("failed to open directory for durability sync", path, open_error);
    }
    try {
        {
            const DurabilitySyncState::Active sync(handle, path);
#ifdef CHUNKDB_FAILPOINTS
            inject_failure = inject_failure || ConsumeFailpointEnv("CHUNKDB_FAILPOINT_FULL_SYNC_DIRECTORY_FAIL_ONCE");
#endif
            SyncDirectoryHandle(handle, path, true, inject_failure);
        }
        CloseHandleChecked(handle, path, "failed to close synced directory");
    } catch (...) {
        if (handle != INVALID_HANDLE_VALUE) {
            (void)CloseHandle(handle);
        }
        throw;
    }
    return true;
}
}  // namespace

#else
// Closes `fd` once and marks it closed (-1), also when close fails. A
// failed close may still have released the descriptor (EINTR on Linux does),
// and another thread may already own its number, so it is never closed
// again; an interrupted close is reported like any other failure.
void CloseFdChecked(int& fd, NativeFilePath path, const char* action) {
    const int closing = std::exchange(fd, -1);
    int close_error = ::close(closing) == 0 ? 0 : errno;
    if (g_descriptor_close_observed.load(std::memory_order_acquire)) {
        std::lock_guard lock(g_descriptor_close_observer_mutex);
        if (g_descriptor_close_observer) {
            g_descriptor_close_observer(closing);
        }
    }
    if (close_error == 0 && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CLOSE_INTERRUPTED_ONCE")) {
        close_error = EINTR;
    }
    if (close_error != 0) {
        throw BuildErrnoError(action, path, close_error);
    }
}

[[noreturn]] void ThrowFdSyncError(const char* action, NativeFilePath path, int error, bool live) {
    if (live) ScopedDurabilitySync::Fail();
    throw SyncFailedError(BuildErrnoError(action, path, error), live && ScopedDurabilitySync::Current());
}

void SyncFdDurably(int fd, NativeFilePath path, bool directory,
    bool live = false, bool inject_failure = false, bool sync_metadata = false) {
    const RequestStorageTimer sync(RequestStoragePhase::kSync);
#ifdef CHUNKDB_FAILPOINTS
    const auto failpoint = directory ? "CHUNKDB_FAILPOINT_FULL_SYNC_DIRECTORY_FAIL_ONCE"
                                     : "CHUNKDB_FAILPOINT_FULL_SYNC_FILE_FAIL_ONCE";
#ifdef __APPLE__
    // macOS also uses these hooks for temporary files and owner handles.
    inject_failure = inject_failure || ConsumeFailpointEnv(failpoint);
#else
    inject_failure = inject_failure || (live && ConsumeFailpointEnv(failpoint));
#endif
    inject_failure = inject_failure || SyncFailsForTests(path);
#endif
#if defined(__APPLE__)
    (void)sync_metadata;
    const int fullsync_error = inject_failure ? EIO : (::fcntl(fd, F_FULLFSYNC, 0) == 0 ? 0 : errno);
    if (fullsync_error == 0) return;
    if (fullsync_error != EINVAL && fullsync_error != ENOTSUP && fullsync_error != ENOTTY)
        ThrowFdSyncError(directory ? "failed to F_FULLFSYNC directory" : "failed to F_FULLFSYNC file",
            path, fullsync_error, live);
#else
    if (!directory && !sync_metadata) {
        const int data_sync_error = inject_failure ? EIO : (::fdatasync(fd) == 0 ? 0 : errno);
        if (data_sync_error == 0) return;
        if (data_sync_error != EINVAL) ThrowFdSyncError("failed to fdatasync file", path, data_sync_error, live);
    }
#endif
#if defined(__APPLE__)
    const int error = ::fsync(fd) == 0 ? 0 : errno;
#else
    const int error = inject_failure ? EIO : (::fsync(fd) == 0 ? 0 : errno);
#endif
    if (error != 0) ThrowFdSyncError(directory ? "failed to sync directory" : "failed to fsync file", path, error, live);
}

void WriteAtomicTempFile(
    const std::filesystem::path& tmp_path,
    const AtomicFileProducer& produce,
    bool durable_sync,
    bool enable_generic_failpoints,
    const char* temp_sync_failpoint) {
    // O_EXCL: BuildAtomicTmpPath already makes the name unique per attempt, so an
    // existing name means either a stale artifact or a planted file — either way,
    // fail rather than silently truncate it. O_NOFOLLOW: never write through a
    // symlink left in the target directory. EnsureDirectoryPathExists applies the
    // same stance on the directory axis.
    int fd =
        ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0) {
        throw BuildErrnoError("failed to open temporary file", tmp_path, errno);
    }

    try {
        RequireOwnerOnlyDescriptor(fd, tmp_path);
        if (enable_generic_failpoints &&
            ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_WRITE_FAIL_ONCE")) {
            throw std::runtime_error(
                "injected temporary file write failure: " + tmp_path.string());
        }
        produce([&](std::span<const std::uint8_t> bytes) {
            const RequestStorageTimer write(RequestStoragePhase::kFileWrite);
            std::size_t offset = 0;
            while (offset < bytes.size()) {
                const std::size_t remaining = bytes.size() - offset;
                const ssize_t written = ::write(fd, bytes.data() + offset, remaining);
                if (written < 0) {
                    if (errno == EINTR) {
                        continue;
                    }
                    throw BuildErrnoError("failed to write temporary file", tmp_path, errno);
                }
                if (written == 0) {
                    throw std::runtime_error(
                        "short write while writing temporary file: " + tmp_path.string());
                }
                offset += static_cast<std::size_t>(written);
            }
        });

        if (durable_sync) {
            SyncFdDurably(fd, tmp_path, false, false,
                (enable_generic_failpoints && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_SYNC_FAIL_ONCE")) ||
                    (temp_sync_failpoint != nullptr && ConsumeFailpointEnv(temp_sync_failpoint)));
        }

        if (enable_generic_failpoints &&
            ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_CLOSE_FAIL_ONCE")) {
            throw std::runtime_error(
                "injected temporary file close failure: " + tmp_path.string());
        }

        CloseFdChecked(fd, tmp_path, "failed to close temporary file");
    } catch (...) {
        if (fd >= 0) {
            (void)::close(fd);
        }
        std::error_code cleanup_ec;
        std::filesystem::remove(tmp_path, cleanup_ec);
        throw;
    }
}

std::error_code ReplacePathAtomically(
    const std::filesystem::path& tmp_path,
    const std::filesystem::path& target_path) {
    std::error_code ec;
    std::filesystem::rename(tmp_path, target_path, ec);
    return ec;
}

namespace {

// errno values with which an exclusive rename reports that the kernel or the
// filesystem does not implement it, as opposed to a real failure.
[[nodiscard]] bool ExclusiveRenameUnsupported(int error) {
    if (error == EINVAL || error == ENOSYS || error == ENOTSUP) {
        return true;
    }
#if defined(EOPNOTSUPP) && EOPNOTSUPP != ENOTSUP
    if (error == EOPNOTSUPP) {
        return true;
    }
#endif
    return false;
}

}  // namespace

std::error_code MovePathNoReplace(
    const std::filesystem::path& tmp_path,
    const std::filesystem::path& target_path) {
    // rename() always replaces. Use the exclusive rename where the platform
    // has one; it fails with EEXIST instead of replacing.
#if defined(__linux__) && defined(SYS_renameat2)
    constexpr unsigned int kRenameNoReplace = 1U;  // RENAME_NOREPLACE
    if (::syscall(SYS_renameat2, AT_FDCWD, tmp_path.c_str(), AT_FDCWD, target_path.c_str(),
                  kRenameNoReplace) == 0) {
        return {};
    }
    if (!ExclusiveRenameUnsupported(errno)) {
        return std::error_code(errno, std::generic_category());
    }
#elif defined(__APPLE__)
    if (::renamex_np(tmp_path.c_str(), target_path.c_str(), RENAME_EXCL) == 0) {
        return {};
    }
    if (!ExclusiveRenameUnsupported(errno)) {
        return std::error_code(errno, std::generic_category());
    }
#endif
    // No exclusive rename here: a hard link never replaces either, so the
    // publication is still the existence check. The temporary name is
    // dropped afterwards. A filesystem without hard links fails here.
    if (::link(tmp_path.c_str(), target_path.c_str()) != 0) {
        return std::error_code(errno, std::generic_category());
    }
    if (::unlink(tmp_path.c_str()) != 0) {
        return std::error_code(errno, std::generic_category());
    }
    return {};
}

std::error_code MoveDirectoryNoReplace(
    const std::filesystem::path& from,
    const std::filesystem::path& to) {
#if defined(__linux__) && defined(SYS_renameat2)
    constexpr unsigned int kRenameNoReplace = 1U;  // RENAME_NOREPLACE
    if (::syscall(SYS_renameat2, AT_FDCWD, from.c_str(), AT_FDCWD, to.c_str(),
                  kRenameNoReplace) == 0) {
        return {};
    }
    if (!ExclusiveRenameUnsupported(errno)) {
        return std::error_code(errno, std::generic_category());
    }
#elif defined(__APPLE__)
    if (::renamex_np(from.c_str(), to.c_str(), RENAME_EXCL) == 0) {
        return {};
    }
    if (!ExclusiveRenameUnsupported(errno)) {
        return std::error_code(errno, std::generic_category());
    }
#endif
    // rename() of a directory replaces an existing empty directory, so check
    // first; the caller's writer lock keeps the name free until the rename.
    struct stat existing {};
    if (::lstat(to.c_str(), &existing) == 0) {
        return std::make_error_code(std::errc::file_exists);
    }
    if (errno != ENOENT) {
        return std::error_code(errno, std::generic_category());
    }
    if (::rename(from.c_str(), to.c_str()) != 0) {
        return std::error_code(errno, std::generic_category());
    }
    return {};
}

std::error_code ExchangeDirectories(
    const std::filesystem::path& first,
    const std::filesystem::path& second) {
#if defined(__linux__) && defined(SYS_renameat2)
    constexpr unsigned int kRenameExchange = 2U;  // RENAME_EXCHANGE
    if (::syscall(SYS_renameat2, AT_FDCWD, first.c_str(), AT_FDCWD, second.c_str(), kRenameExchange) == 0) {
        return {};
    }
    return ExclusiveRenameUnsupported(errno) ? std::make_error_code(std::errc::function_not_supported)
                                             : std::error_code(errno, std::generic_category());
#elif defined(__APPLE__)
    if (::renamex_np(first.c_str(), second.c_str(), RENAME_SWAP) == 0) {
        return {};
    }
    return ExclusiveRenameUnsupported(errno) ? std::make_error_code(std::errc::function_not_supported)
                                             : std::error_code(errno, std::generic_category());
#else
    (void)first;
    (void)second;
    return std::make_error_code(std::errc::function_not_supported);
#endif
}

// Every caller makes a promise of durability (a WAL acknowledgement in a
// synced mode, WALFLUSH, a rollback boundary), so on macOS this asks the
// drive to flush its cache as well (F_FULLFSYNC); plain fsync does not.
namespace {
// Returns false, without syncing, when `missing_ok` and `path` does not exist.
bool SyncFileAt(NativeFilePath path, bool missing_ok, bool inject_failure,
    const std::function<void()>* rewrite = nullptr) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        const int open_error = errno;
        if (missing_ok && open_error == ENOENT) {
            return false;
        }
        throw BuildErrnoError("failed to open file for durability sync", path, open_error);
    }
    try {
        {
            const DurabilitySyncState::Active sync(fd, path);
            if (rewrite) (*rewrite)();
            SyncFdDurably(fd, path, false, true, inject_failure);
        }
        CloseFdChecked(fd, path, "failed to close synced file");
    } catch (...) {
        if (fd >= 0) {
            (void)::close(fd);
        }
        throw;
    }
    return true;
}

bool SyncDirectoryAt(const std::filesystem::path& path, bool missing_ok, bool inject_failure) {
#ifdef CHUNKDB_FAILPOINTS
    if (before_directory_sync) before_directory_sync(path);
#endif
    int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY);
    if (fd < 0) {
        const int open_error = errno;
        if (missing_ok && open_error == ENOENT) {
            return false;
        }
        throw BuildErrnoError("failed to open directory for durability sync", path, open_error);
    }
    try {
        {
            const DurabilitySyncState::Active sync(fd, path);
            SyncFdDurably(fd, path, true, true, inject_failure);
        }
        CloseFdChecked(fd, path, "failed to close synced directory");
    } catch (...) {
        if (fd >= 0) {
            (void)::close(fd);
        }
        throw;
    }
    return true;
}
}  // namespace
#endif

void RequireSameRenameFilesystem(
    const std::filesystem::path& directory, const std::filesystem::path& target_parent) {
#ifdef _WIN32
    const auto filesystem = [](const std::filesystem::path& path) {
        HANDLE handle = CreateFileW(path.c_str(), FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS, nullptr);
        if (handle == INVALID_HANDLE_VALUE)
            throw BuildWin32Error("failed to identify directory volume", path, GetLastError());
        try {
            const auto volume = ReadCommitOwnerNativeIdentity(handle).volume;
            CloseHandleChecked(handle, path, "failed to close directory");
            return volume;
        } catch (const std::exception&) {
            if (handle != INVALID_HANDLE_VALUE) (void)CloseHandle(handle);
            throw;
        }
    };
#else
    const auto filesystem = [](const std::filesystem::path& path) {
        struct stat info {};
        if (::stat(path.c_str(), &info) != 0)
            throw BuildErrnoError("failed to identify directory filesystem", path, errno);
        return info.st_dev;
    };
#endif
    if (filesystem(directory) != filesystem(target_parent))
        throw std::filesystem::filesystem_error("promotion directories must allow same-filesystem renames",
            directory, target_parent, std::make_error_code(std::errc::cross_device_link));
}

#ifdef _WIN32
void SyncOwnerFileHandle(void* handle, const std::filesystem::path& label, bool notify_observer) {
    if (kFailpointsCompiled && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_OWNER_FILE_SYNC_DISK_FULL_ONCE"))
        throw BuildWin32Error("failed to sync owner object", label, ERROR_DISK_FULL);
    FlushHandleChecked(static_cast<HANDLE>(handle), label, "failed to sync owner object");
    if (notify_observer) NoteFileSynced(label);
}
void SyncOwnerDirectoryHandle(void* handle, const std::filesystem::path& label) {
    SyncDirectoryHandle(static_cast<HANDLE>(handle), label, false);
    NoteDirectorySynced(label);
}
#else
void SyncOwnerFileDescriptor(int fd, const std::filesystem::path& label, bool sync_metadata, bool notify_observer) {
    if (kFailpointsCompiled && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_OWNER_FILE_SYNC_DISK_FULL_ONCE"))
        throw SyncFailedError(BuildErrnoError("failed to sync owner object", label, ENOSPC));
    SyncFdDurably(fd, label, false, false, false, sync_metadata);
    if (notify_observer) NoteFileSynced(label);
}
void SyncOwnerDirectoryDescriptor(int fd, const std::filesystem::path& label, bool notify_observer) {
    SyncFdDurably(fd, label, true);
    if (notify_observer) NoteDirectorySynced(label);
}
#endif

void SyncNativeFilePath(NativeFilePath path, bool inject_failure) {
    if (SyncFileAt(path, false, inject_failure)) NoteFileSynced(path);
}

void SyncFilePath(const std::filesystem::path& path) {
    SyncNativeFilePath(path);
}

void RewriteAndSyncFile(const std::filesystem::path& path, const std::function<void()>& rewrite) {
    if (SyncFileAt(path, false, false, &rewrite)) NoteFileSynced(path);
}

bool SyncFilePathIfPresent(const std::filesystem::path& path) {
    if (!SyncFileAt(path, true, false)) return false;
    NoteFileSynced(path);
    return true;
}

void SyncDirectoryPath(const std::filesystem::path& path) {
    if (SyncDirectoryAt(path, false, false)) NoteDirectorySynced(path);
}

bool SyncDirectoryPathIfPresent(const std::filesystem::path& path) {
    if (!SyncDirectoryAt(path, true, false)) return false;
    NoteDirectorySynced(path);
    return true;
}

#ifdef CHUNKDB_FAILPOINTS
void SyncFilePath(const std::filesystem::path& path, bool inject_failure) {
    SyncNativeFilePath(path, inject_failure);
}

bool SyncFilePathIfPresent(const std::filesystem::path& path, bool inject_failure) {
    if (!SyncFileAt(path, true, inject_failure)) return false;
    NoteFileSynced(path);
    return true;
}

void SyncDirectoryPath(const std::filesystem::path& path, bool inject_failure) {
    if (SyncDirectoryAt(path, false, inject_failure)) NoteDirectorySynced(path);
}

bool SyncDirectoryPathIfPresent(const std::filesystem::path& path, bool inject_failure) {
    if (!SyncDirectoryAt(path, true, inject_failure)) return false;
    NoteDirectorySynced(path);
    return true;
}
#endif

void SyncParentDirectory(const std::filesystem::path& path) {
    std::filesystem::path parent = path.parent_path();
    if (parent.empty()) {
        std::error_code current_ec;
        parent = std::filesystem::current_path(current_ec);
        if (current_ec) {
            throw std::runtime_error(
                "failed to resolve current directory for durability sync of: " + path.string() +
                " (error " + std::to_string(current_ec.value()) + ": " + current_ec.message() + ")");
        }
    }
    SyncDirectoryPath(parent);
}

namespace {
enum class DirectorySync { kNone, kCreated, kBootstrap };

// Whoever prepared this directory may have no way to let the writer sync its
// parent. Report the unconfirmed link instead of refusing the directory. A
// sync that starts and fails still refuses it.
void ConfirmExistingDirectory(const std::filesystem::path& path) {
    try {
        SyncParentDirectory(path);
    } catch (const SyncFailedError&) {
        throw;
    } catch (const std::system_error& error) {
        if (error.code() != std::errc::permission_denied && error.code() != std::errc::operation_not_permitted) throw;
        LogMessage(
            LogLevel::kWarn,
            LogComponent::kStore,
            "no permission to sync the parent of the data directory; its entry may be lost on power loss if it was just created",
            {{"path", path.string()}, {"error", error.what()}});
    }
}

bool EnsureDirectory(const std::filesystem::path& path, DirectorySync sync) {
    if (path.empty()) {
        return false;
    }

    std::error_code status_ec;
    const auto status = std::filesystem::symlink_status(path, status_ec);
    if (!status_ec) {
        if (std::filesystem::is_directory(status)) {
            // Each mkdir is synced before creating its child, so only the
            // deepest existing link can still need confirmation on retry.
            if (sync == DirectorySync::kBootstrap && path != path.root_path()) ConfirmExistingDirectory(path);
            return false;
        }
        throw std::runtime_error(
            "expected directory path but found non-directory: " + path.string());
    }
    if (status_ec != std::errc::no_such_file_or_directory) {
        throw std::runtime_error(
            "failed to inspect directory path: " + path.string() +
            " (error " + std::to_string(status_ec.value()) + ": " + status_ec.message() + ")");
    }

    const auto parent = path.parent_path();
    if (!parent.empty() && parent != path) {
        (void)EnsureDirectory(parent, sync);
    }

    const bool created = CreateOwnerOnlyDirectory(path);

    if (sync == DirectorySync::kNone || (!created && sync != DirectorySync::kBootstrap)) {
        return created;
    }

    if (created && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_DIR_CREATE_BEFORE_PARENT_SYNC_ONCE")) {
        throw std::runtime_error(
            "injected directory durability failure before parent sync: " + path.string());
    }

    SyncParentDirectory(path);
    return created;
}
}  // namespace

bool EnsureDirectoryPathExists(const std::filesystem::path& path, bool durable_sync) {
    return EnsureDirectory(path, durable_sync ? DirectorySync::kCreated : DirectorySync::kNone);
}

void EnsureWriterDataDirectory(const std::filesystem::path& manifest) {
    const auto mode = std::filesystem::exists(manifest) ? DirectorySync::kCreated : DirectorySync::kBootstrap;
    (void)EnsureDirectory(manifest.parent_path(), mode);
}

}  // namespace chunkdb
