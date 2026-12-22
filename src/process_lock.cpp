#include "process_lock.hpp"

#include <array>
#include <atomic>
#include <optional>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <vector>

#include "checkpoint.hpp"
#include "decimal.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "file_permissions.hpp"
#include "chunkdb/logging.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "replication_group.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace chunkdb {

std::unordered_map<std::string, std::string> ParseKv(const std::string& text) {
    std::unordered_map<std::string, std::string> out;
    std::istringstream input(text);
    std::string line;
    while (std::getline(input, line)) {
        if (line.empty()) {
            continue;
        }
        const std::size_t eq = line.find('=');
        if (eq == std::string::npos || eq == 0 || eq + 1 >= line.size()) {
            continue;
        }
        out.emplace(line.substr(0, eq), line.substr(eq + 1));
    }
    return out;
}

bool IsProcessAlive(std::int64_t pid) {
#ifdef _WIN32
    if (pid <= 0 || pid > static_cast<std::int64_t>(std::numeric_limits<DWORD>::max())) return false;
    HANDLE process = OpenProcess(SYNCHRONIZE, FALSE, static_cast<DWORD>(pid));
    if (process == nullptr) {
        return GetLastError() == ERROR_ACCESS_DENIED;
    }
    // The process object is signaled only on exit. Waiting matches the
    // SYNCHRONIZE access requested above and needs no process-query rights.
    const bool alive = WaitForSingleObject(process, 0) != WAIT_OBJECT_0;
    CloseHandle(process);
    return alive;
#else
    if (pid <= 0) {
        return false;
    }
    if (::kill(static_cast<pid_t>(pid), 0) == 0) {
        return true;
    }
    return errno == EPERM;
#endif
}

namespace {

constexpr std::size_t kMaxWriterMetadataBytes = 4096U;

std::optional<std::string> ReadWriterMetadata(const std::filesystem::path& path) {
    std::optional<SharedFileInput> input;
    try {
        input.emplace(path);
    } catch (const std::system_error& error) {
#ifdef _WIN32
        if (error.code() == std::error_code(ERROR_FILE_NOT_FOUND, std::system_category())) return std::nullopt;
#else
        if (error.code() == std::errc::no_such_file_or_directory) return std::nullopt;
#endif
        throw;
    }
    input->exceptions(std::ios::badbit);
    std::array<char, kMaxWriterMetadataBytes + 1U> bytes{};
    input->read(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    const auto count = static_cast<std::size_t>(input->gcount());
    if (count > kMaxWriterMetadataBytes)
        throw std::runtime_error("writer metadata exceeds 4096 bytes: " + path.string());
    return std::string(bytes.data(), count);
}

#if defined(CHUNKDB_FAILPOINTS)
std::atomic<const std::function<void()>*> writer_heartbeat_before_replace_hook{nullptr};

void RunWriterHeartbeatBeforeReplaceHook() {
    if (const auto* hook = writer_heartbeat_before_replace_hook.load(std::memory_order_acquire)) (*hook)();
}
#endif

constexpr auto kHeartbeatInterval = std::chrono::milliseconds(kWriterHeartbeatIntervalMs);
constexpr auto kHeartbeatStale = std::chrono::milliseconds(kWriterStaleThresholdMs);
constexpr auto kHeartbeatReminder = std::chrono::seconds(30);

}  // namespace

#if defined(CHUNKDB_FAILPOINTS)
static thread_local WriterPidProbe writer_pid_probe = nullptr;
void SetWriterPidProbeForTests(WriterPidProbe probe) noexcept { writer_pid_probe = probe; }

void SetWriterHeartbeatBeforeReplaceHookForTests(const std::function<void()>* hook) noexcept {
    writer_heartbeat_before_replace_hook.store(hook, std::memory_order_release);
}
#endif

// Whether `meta` names a writer on a host other than `local_host`.
// Metadata without a host, written before hosts were recorded, counts as
// this host's.
bool MetadataNamesOtherHost(
    const std::unordered_map<std::string, std::string>& meta,
    const std::string& local_host) {
    const auto host_it = meta.find("host");
    return host_it != meta.end() && host_it->second != local_host;
}

// Only used to archive a previous local session after taking the OS lock.
bool MetadataNamesDeadLocalProcess(const std::unordered_map<std::string, std::string>& meta) {
    const auto pid_it = meta.find("pid");
    if (pid_it == meta.end()) return true;
    const auto pid = ParseStoredInt64(pid_it->second);
#ifdef CHUNKDB_FAILPOINTS
    if (pid && writer_pid_probe) return !writer_pid_probe(*pid);
#endif
    return !pid || !IsProcessAlive(*pid);
}

// The host identity recorded in `writer.meta`: the host name.
// It survives restarts of the host, needs no privileges on any platform,
// and tells an operator where the other writer runs.
std::string CurrentHostName() {
    std::string name;
#ifdef _WIN32
    char buffer[256] = {};
    DWORD size = sizeof(buffer);
    if (GetComputerNameExA(ComputerNameDnsHostname, buffer, &size) == 0) {
        throw std::runtime_error(
            "failed to read the host name for writer lock metadata (Windows error " +
            std::to_string(GetLastError()) + ")");
    }
    name.assign(buffer, size);
#else
    char buffer[256] = {};
    if (::gethostname(buffer, sizeof(buffer) - 1) != 0) {
        const std::error_code ec(errno, std::generic_category());
        throw std::runtime_error(
            "failed to read the host name for writer lock metadata: " + ec.message());
    }
    name = buffer;
#endif
    // It is one line of the key-value metadata.
    bool valid = !name.empty();
    for (const char c : name) {
        const auto byte = static_cast<unsigned char>(c);
        valid = valid && byte >= 0x20 && byte != 0x7f;
    }
    if (!valid) {
        throw std::runtime_error(
            "host name is empty or holds control characters; writer lock metadata needs it to name this host");
    }
    return name;
}

std::string GenerateSessionId() {
    std::random_device rd;
    std::mt19937_64 gen(rd());
    std::uniform_int_distribution<std::uint64_t> dist;
    std::ostringstream out;
    out << std::hex << UnixMillisNow() << "-" << dist(gen);
    return out.str();
}

void EnsureProcessLockDirectory(
    const std::filesystem::path& lock_path) {
    std::error_code status_ec;
    auto st = std::filesystem::symlink_status(lock_path, status_ec);
    if (status_ec == std::errc::no_such_file_or_directory) {
        status_ec.clear();
        st = std::filesystem::file_status(std::filesystem::file_type::not_found);
    } else if (status_ec) {
        throw std::runtime_error(
            "failed to inspect process lock path: " + lock_path.string() +
            " (error " + std::to_string(status_ec.value()) + ": " + status_ec.message() + ")");
    }

    if (!std::filesystem::exists(st)) {
        EnsureDirectoryPathExists(lock_path, false);
        return;
    }

    if (std::filesystem::is_directory(st)) {
        return;
    }

    throw std::runtime_error(
        "unsupported process lock path type at " + lock_path.string() +
        "; expected directory. Remove or rename this path and restart.");
}
namespace {

// " session=<id> pid=<pid> host=<host>" from the lock metadata, empty when
// unknown.
std::string WriterDetail(const std::filesystem::path& meta_path) {
    std::optional<std::string> text;
    try {
        text = ReadWriterMetadata(meta_path);
    } catch (const std::runtime_error&) {
        // The lock check already refused this writer. Metadata only adds detail.
        return {};
    }
    if (!text) return {};
    const auto parsed = ParseKv(*text);
    std::string detail;
    const auto sid = parsed.find("session_id");
    const auto pid = parsed.find("pid");
    const auto host = parsed.find("host");
    if (sid != parsed.end()) {
        detail += " session=" + sid->second;
    }
    if (pid != parsed.end()) {
        detail += " pid=" + pid->second;
    }
    if (host != parsed.end()) {
        detail += " host=" + host->second;
    }
    return detail;
}

// The same refusal on every platform when another writer holds the lock;
// `where` qualifies the writer, as " on another host".
[[noreturn]] void ThrowActiveWriter(
    const std::filesystem::path& data_dir,
    const std::filesystem::path& lock_file,
    const std::filesystem::path& meta_path,
    const std::string& where = {}) {
    const std::string detail = WriterDetail(meta_path);
    LogMessage(
        LogLevel::kError,
        LogComponent::kLock,
        "active writer already holds lock",
        {
            {"data_dir", data_dir.string()},
            {"lock_file", lock_file.string()},
            {"metadata", meta_path.string()},
            {"details", detail.empty() ? "none" : detail},
        });
    throw std::runtime_error(
        "data directory already has an active writer" + where + ":" + detail +
        " (dir=" + data_dir.string() +
        ", lock_file=" + lock_file.string() +
        ", metadata=" + meta_path.string() +
        "; stop the other writer or remove stale lock metadata only after verifying no writer is running)");
}

}  // namespace

std::string ProcessLock::BuildWriterMetadata(std::uint64_t heartbeat_ms) const {
#ifdef _WIN32
    const std::uint64_t pid = static_cast<std::uint64_t>(GetCurrentProcessId());
#else
    const std::uint64_t pid = static_cast<std::uint64_t>(::getpid());
#endif

    std::ostringstream out;
    out << "version=1\n";
    out << "mode=writer\n";
    out << "session_id=" << session_id_ << "\n";
    out << "pid=" << pid << "\n";
    out << "host=" << host_ << "\n";
    out << "heartbeat_ms=" << heartbeat_ms << "\n";
    out << "stale_after_ms=" << kWriterStaleThresholdMs << "\n";
    return out.str();
}

ProcessLock::HeartbeatClock::time_point ProcessLock::WriteWriterMetadata(void (*before_replace)()) {
    const auto sampled_at = HeartbeatClock::now();
    const std::string text = BuildWriterMetadata(UnixMillisNow());
    const std::vector<std::uint8_t> bytes(text.begin(), text.end());

    // Leave data-path atomic write and replacement failpoints armed for the
    // operation a test is exercising.
    AtomicWrite(
        meta_path_,
        bytes,
        /*fsync_file=*/false,
        /*fsync_directory=*/false,
        /*out_replaced=*/nullptr,
        /*after_rename_failpoint=*/nullptr,
        /*enable_generic_failpoints=*/false,
        before_replace,
        /*after_replace_crash_failpoint=*/nullptr,
        /*enable_replace_failpoints=*/false);
    return sampled_at;
}

void ProcessLock::StartWriterHeartbeat() {
    heartbeat_watchdog_ = std::thread(&ProcessLock::WatchWriterHeartbeat, this);
    heartbeat_thread_ = std::thread(&ProcessLock::RefreshWriterHeartbeat, this);
}

void ProcessLock::RefreshWriterHeartbeat() {
    std::unique_lock lock(heartbeat_mutex_);
    while (!heartbeat_changed_.wait_for(lock, kHeartbeatInterval, [this] { return heartbeat_stop_; })) {
        lock.unlock();
        HeartbeatClock::time_point published_at;
        try {
#if defined(CHUNKDB_FAILPOINTS)
            published_at = WriteWriterMetadata(RunWriterHeartbeatBeforeReplaceHook);
#else
            published_at = WriteWriterMetadata();
#endif
        } catch (const std::exception& error) {
            lock.lock();
            if (!heartbeat_stop_ && !heartbeat_failed_) {
                heartbeat_failed_ = true;
                DeferLogMessage(LogLevel::kWarn, LogComponent::kLock, "failed to update writer heartbeat",
                    {{"path", meta_path_.string()}, {"error", error.what()}});
            }
            continue;
        }
        lock.lock();
        heartbeat_published_at_ = published_at;
        // A late replacement may itself carry a timestamp that is already stale.
        if (!heartbeat_stop_ && (heartbeat_failed_ || heartbeat_degraded_) &&
            HeartbeatClock::now() < published_at + kHeartbeatStale) {
            DeferLogMessage(LogLevel::kWarn, LogComponent::kLock, "writer heartbeat recovered",
                {{"path", meta_path_.string()}});
            heartbeat_failed_ = false;
            heartbeat_degraded_ = false;
        }
        heartbeat_changed_.notify_all();
    }
}

void ProcessLock::WatchWriterHeartbeat() {
    std::unique_lock lock(heartbeat_mutex_);
    while (!heartbeat_stop_) {
        const auto published_at = heartbeat_published_at_;
        if (heartbeat_changed_.wait_until(lock, published_at + kHeartbeatStale, [this, published_at] {
                return heartbeat_stop_ || heartbeat_published_at_ != published_at;
            })) continue;

        heartbeat_degraded_ = true;
        do {
            const auto age = std::chrono::duration_cast<std::chrono::milliseconds>(
                HeartbeatClock::now() - heartbeat_published_at_);
            DeferLogMessage(LogLevel::kError, LogComponent::kLock,
                "writer heartbeat degraded. Another host may consider the writer stale",
                {{"path", meta_path_.string()}, {"age_ms", std::to_string(age.count())}});
        } while (!heartbeat_changed_.wait_for(lock, kHeartbeatReminder,
            [this] { return heartbeat_stop_ || !heartbeat_degraded_; }));
    }
}

void ProcessLock::StopWriterHeartbeat() noexcept {
    {
        std::lock_guard lock(heartbeat_mutex_);
        heartbeat_stop_ = true;
    }
    heartbeat_changed_.notify_all();
    if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
    if (heartbeat_watchdog_.joinable()) heartbeat_watchdog_.join();
}

std::unique_ptr<ProcessLock> AcquireWriterLock(
    const std::filesystem::path& data_dir,
    AccessMode access_mode,
    bool allow_multiple_processes) {
    if (allow_multiple_processes || access_mode == AccessMode::kReadOnly) {
        if (allow_multiple_processes) {
            LogMessage(
                LogLevel::kWarn,
                LogComponent::kLock,
                "single-writer guard disabled by configuration",
                {{"allow_multi_process", "on"}});
        }
        if (access_mode == AccessMode::kReadOnly) {
            LogMessage(
                LogLevel::kInfo,
                LogComponent::kLock,
                "read-only mode; writer lock not acquired",
                {{"access_mode", AccessModeName(access_mode)}});
        }
        return nullptr;
    }
    return std::make_unique<ProcessLock>(data_dir);
}

struct ProcessLock::RootDirectoryOwner {
    explicit RootDirectoryOwner(const std::filesystem::path& path) {
#ifdef _WIN32
        const auto handle = CreateFileW(path.c_str(), FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS, nullptr);
        if (handle == INVALID_HANDLE_VALUE)
            throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "pin writer root directory");
        native = reinterpret_cast<std::intptr_t>(handle);
        BY_HANDLE_FILE_INFORMATION information{};
        const auto inspected = GetFileInformationByHandle(handle, &information);
        const auto error = inspected ? ERROR_SUCCESS : GetLastError();
        if (!inspected || (information.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U ||
            (information.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0U) {
            (void)CloseHandle(handle); native = -1;
            if (!inspected) throw std::system_error(static_cast<int>(error), std::system_category(), "inspect writer root directory");
            throw std::runtime_error("writer root is not a plain directory");
        }
#else
        const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (fd < 0) throw std::system_error(errno, std::generic_category(), "pin writer root directory");
        native = fd;
#endif
    }
    ~RootDirectoryOwner() {
        if (native == -1) return;
#ifdef _WIN32
        (void)CloseHandle(reinterpret_cast<HANDLE>(native));
#else
        (void)::close(static_cast<int>(native));
#endif
    }
    std::intptr_t native = -1;
};

std::intptr_t ProcessLock::NativeRootForArtifacts() const noexcept {
    return root_directory_ ? root_directory_->native : -1;
}

ProcessLock::ProcessLock(const std::filesystem::path& data_dir) : ProcessLock(data_dir, Mode::kExclusive) {}

ProcessLock::ProcessLock(const std::filesystem::path& data_dir, PinRootForArtifacts) : ProcessLock(data_dir) {}

ProcessLock::ProcessLock(const std::filesystem::path& data_dir, Mode mode)
    : data_dir_(std::filesystem::weakly_canonical(data_dir)) {
    const bool serving = mode == Mode::kServingReader || mode == Mode::kServingManaged;
    const bool exclusive = mode == Mode::kExclusive || mode == Mode::kServingManaged;
    lock_dir_ = data_dir_ / std::string(kProcessLockDirName);
    lock_file_path_ = lock_dir_ / (serving ? "serving.lock" : "writer.lock");
    meta_path_ = lock_dir_ / "writer.meta";
    if (!serving) host_ = CurrentHostName();

    // A link at the root itself is followed once: the pin is the directory
    // it reaches, and owner artifacts are reached only relative to the pin.
    root_directory_ = std::make_unique<RootDirectoryOwner>(data_dir);
    EnsureProcessLockDirectory(lock_dir_);
    if (serving) RequirePlainPath(lock_dir_, true);
    const auto serving_held = [&] {
        throw std::runtime_error("replication serving lease is held by another process: " + lock_file_path_.string());
    };
#ifdef _WIN32
    OwnerOnlySecurity security(lock_file_path_);
    HANDLE handle = INVALID_HANDLE_VALUE;
    if (serving && !exclusive) {
        handle = CreateFileW(lock_file_path_.c_str(), GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE,
            nullptr, OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    }
    if (!serving || exclusive || (handle == INVALID_HANDLE_VALUE && GetLastError() == ERROR_FILE_NOT_FOUND)) {
        handle = CreateFileW(lock_file_path_.c_str(), GENERIC_READ | GENERIC_WRITE,
            exclusive ? 0U : FILE_SHARE_READ | FILE_SHARE_WRITE, security.attributes(), OPEN_ALWAYS,
            serving ? FILE_FLAG_OPEN_REPARSE_POINT : FILE_ATTRIBUTE_NORMAL, nullptr);
    }
    if (handle == INVALID_HANDLE_VALUE) {
        const DWORD error = GetLastError();
        // An exclusive open conflicts with every writer's open, while
        // shared writers permit each other's read/write handles.
        if (error == ERROR_SHARING_VIOLATION || error == ERROR_LOCK_VIOLATION) {
            if (serving) serving_held();
            ThrowActiveWriter(data_dir_, lock_file_path_, meta_path_);
        }
        if (serving)
            throw std::system_error(static_cast<int>(error), std::system_category(),
                "open replication serving lease: " + lock_file_path_.string());
        LogMessage(
            LogLevel::kError,
            LogComponent::kLock,
            "failed to open writer lock file",
            {{"path", lock_file_path_.string()}, {"error", std::to_string(error)}});
        throw std::runtime_error(
            "failed to open writer lock file: " + lock_file_path_.string() +
            " (Windows error " + std::to_string(error) + ")");
    }
    if (serving) {
        BY_HANDLE_FILE_INFORMATION info{};
        if (!GetFileInformationByHandle(handle, &info) ||
            (info.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0U ||
            GetFileType(handle) != FILE_TYPE_DISK) {
            CloseHandle(handle);
            throw std::runtime_error("expected a plain replication serving lease: " + lock_file_path_.string());
        }
    }
    lock_handle_ = handle;
#else
    int fd = -1;
    if (serving && !exclusive)
        fd = ::open(lock_file_path_.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
    if (!serving || exclusive || (fd < 0 && errno == ENOENT))
        fd = OpenOwnerOnlyFile(lock_file_path_, O_RDWR | O_NOFOLLOW | O_CLOEXEC | (serving ? O_NONBLOCK : 0));
    if (fd < 0) {
        if (serving)
            throw std::system_error(errno, std::generic_category(),
                "open replication serving lease: " + lock_file_path_.string());
        LogMessage(
            LogLevel::kError,
            LogComponent::kLock,
            "failed to open writer lock file",
            {{"path", lock_file_path_.string()}});
        throw std::runtime_error(
            "failed to open writer lock file: " + lock_file_path_.string());
    }

    if (serving) {
        struct stat info{};
        if (::fstat(fd, &info) != 0 || !S_ISREG(info.st_mode)) {
            ::close(fd);
            throw std::runtime_error("expected a plain replication serving lease: " + lock_file_path_.string());
        }
    }
    int lock_error = 0;
    if (!serving && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_PROCESS_LOCK_FLOCK_FAIL_ONCE")) {
        lock_error = ENOLCK;
    } else if (::flock(fd, (exclusive ? LOCK_EX : LOCK_SH) | LOCK_NB) != 0) {
        lock_error = errno;
    }
    if (lock_error != 0) {
        ::close(fd);
        // Only a held lock means another writer; any other error is a
        // failure to take the lock and is reported as it is.
        if (lock_error == EWOULDBLOCK || lock_error == EAGAIN) {
            if (serving) serving_held();
            ThrowActiveWriter(data_dir_, lock_file_path_, meta_path_);
        }
        const std::error_code ec(lock_error, std::generic_category());
        if (serving) throw std::system_error(ec, "lock replication serving lease: " + lock_file_path_.string());
        LogMessage(
            LogLevel::kError,
            LogComponent::kLock,
            "failed to lock writer lock file",
            {{"path", lock_file_path_.string()}, {"error", ec.message()}});
        throw std::runtime_error(
            "failed to lock writer lock file: " + lock_file_path_.string() + ": " + ec.message());
    }

    lock_fd_ = fd;
#endif

    if (serving) return;

    // The OS lock is held from here on; a failure below must not leave it
    // (or the heartbeat thread) behind, since no destructor runs.
    try {
        const auto existing_meta = ReadWriterMetadata(meta_path_);
        const auto parsed = existing_meta ? ParseKv(*existing_meta) : std::unordered_map<std::string, std::string>{};
        // A heartbeat is diagnostic. Its age cannot prove another host has
        // stopped writing, even after this process obtained its OS lock.
        if (MetadataNamesOtherHost(parsed, host_)) {
            ThrowActiveWriter(
                data_dir_,
                lock_file_path_,
                meta_path_,
                " on another host (writer metadata must be cleared after verifying the other writer has stopped)");
        }
        if (!exclusive) return;

        // Temp files of heartbeats a crashed writer was replacing.
        CleanupAtomicTmpArtifacts(meta_path_);
        if (existing_meta && !existing_meta->empty()) {
            if (MetadataNamesDeadLocalProcess(parsed)) {
                std::string stale_session = "unknown";
                std::string stale_pid = "unknown";
                std::string stale_host = "unknown";
                const auto sid = parsed.find("session_id");
                const auto pid = parsed.find("pid");
                const auto host = parsed.find("host");
                if (sid != parsed.end() && !sid->second.empty()) {
                    stale_session = sid->second;
                }
                if (pid != parsed.end() && !pid->second.empty()) {
                    stale_pid = pid->second;
                }
                if (host != parsed.end() && !host->second.empty()) {
                    stale_host = host->second;
                }
                const auto stale_path = lock_dir_ /
                                        ("writer.meta.stale." + std::to_string(UnixMillisNow()));
                std::error_code ec;
                std::filesystem::rename(meta_path_, stale_path, ec);
                if (!ec) {
                    LogMessage(
                        LogLevel::kWarn,
                        LogComponent::kLock,
                        "stale writer metadata moved for takeover recovery",
                        {
                            {"from", meta_path_.string()},
                            {"to", stale_path.string()},
                            {"stale_session", stale_session},
                            {"stale_pid", stale_pid},
                            {"stale_host", stale_host},
                        });
                } else {
                    LogMessage(
                        LogLevel::kWarn,
                        LogComponent::kLock,
                        "stale writer metadata detected but could not be moved",
                        {
                            {"path", meta_path_.string()},
                            {"error", ec.message()},
                        });
                }
            }
        }

        session_id_ = GenerateSessionId();
        heartbeat_published_at_ = WriteWriterMetadata();
        StartWriterHeartbeat();
        LogMessage(
            LogLevel::kInfo,
            LogComponent::kLock,
            "lock acquired",
            {
                {"data_dir", data_dir_.string()},
                {"session_id", session_id_},
            });
    } catch (...) {
        Release();
        throw;
    }
}

ProcessLock::~ProcessLock() {
    Release();
}

void ProcessLock::Release() noexcept {
    StopWriterHeartbeat();

    // Retain the last writer record. There is no atomic read-and-unlink
    // operation for this path on a filesystem with host-local locking.

#ifdef _WIN32
    if (lock_handle_ != nullptr) {
        const HANDLE handle = static_cast<HANDLE>(lock_handle_);
        if (CloseHandle(handle) == 0) {
            const DWORD code = GetLastError();
            try {
                DeferLogMessage(
                    LogLevel::kWarn,
                    LogComponent::kLock,
                    "failed to release writer lock handle",
                    {{"error", std::system_category().message(static_cast<int>(code))}});
            } catch (const std::exception&) {
            }
        }
        lock_handle_ = nullptr;
    }
#else
    if (lock_fd_ >= 0) {
        (void)::flock(lock_fd_, LOCK_UN);
        (void)::close(lock_fd_);
        lock_fd_ = -1;
    }
#endif

    session_id_.clear();
    meta_path_.clear();
    lock_file_path_.clear();
    lock_dir_.clear();
}

void ChunkStore::AcquireProcessLock(bool allow_multiple_processes) {
    if (!acquire_process_lock_) {
        // The data directory this store belongs to is locked by its owner.
        return;
    }
    // A table of a data directory is locked with the data directory, whose
    // lock a running server holds: a store opened directly on one of its
    // tables must not write beside it.
    // The path is resolved first, and the parent compared with `tables` by
    // identity: a relative path, a symlink or another letter case on a
    // case-insensitive file system must not hide the data directory.
    const auto data_dir_of = [](std::filesystem::path dir) -> std::optional<std::filesystem::path> {
        if (dir.filename().empty()) {
            dir = dir.parent_path();
        }
        const auto parent = dir.parent_path();
        const auto root = parent.parent_path();
        std::error_code ec;
        if (parent.empty() || !std::filesystem::equivalent(parent, root / "tables", ec) || ec) {
            return std::nullopt;
        }
        if (!std::filesystem::exists(DataDirManifestPath(root), ec) || ec) {
            return std::nullopt;
        }
        return root;
    };
    std::error_code ec;
    const auto resolved = std::filesystem::weakly_canonical(data_dir_, ec);
    if (ec) {
        throw std::runtime_error(
            "failed to resolve data directory " + data_dir_.string() + ": " + ec.message());
    }
    std::filesystem::path lock_dir = resolved;
    const auto root = data_dir_of(resolved);
    if (root) lock_dir = *root;
    process_lock_ = AcquireWriterLock(lock_dir, access_mode_, allow_multiple_processes);
    if (root && access_mode_ == AccessMode::kReadWrite) {
        RequireStandaloneMutation(*root);
        const auto decision = ReadFeatureActivationJournal(*root);
        if (decision && decision->feature == kFeatureSharedDurabilityLog)
            throw std::runtime_error("shared durability feature activation recovery requires a catalog writer open");
    }
}

void ChunkStore::ReleaseProcessLock() noexcept {
    process_lock_.reset();
}

}  // namespace chunkdb
