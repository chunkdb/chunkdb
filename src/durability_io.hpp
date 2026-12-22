#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace chunkdb {

[[nodiscard]] bool IsDiskSpaceExhausted(const std::error_code& error);
[[nodiscard]] std::system_error BuildErrnoError(
    std::string_view action, const std::filesystem::path& path, int error);
#ifdef _WIN32
[[nodiscard]] std::system_error BuildWin32Error(
    std::string_view action, const std::filesystem::path& path, unsigned long error);
#endif

// A file or directory sync (fsync, fdatasync, F_FULLFSYNC, FlushFileBuffers)
// that failed. The kernel may already have dropped the dirty pages, so a
// later sync of the same file can succeed without making them durable.
class SyncFailedError : public std::system_error {
  public:
    explicit SyncFailedError(const std::system_error& error, bool fenced_table = false)
        : std::system_error(error), fenced_table_(fenced_table) {}
    [[nodiscard]] bool fenced_table() const noexcept { return fenced_table_; }

  private:
    bool fenced_table_;
};

// Owned by one writable store (or one closed SWAP participant). Only
// concurrent attempts on the same native object wait for the device sync.
class DurabilitySyncState {
  public:
    explicit DurabilitySyncState(std::atomic<bool>& fence) : fence_(fence) {}

    class Active;

  private:
    friend class ScopedDurabilitySync;
    std::atomic<bool>& fence_;
    std::mutex mutex_;
    std::condition_variable completed_;
    Active* active_ = nullptr;
    std::size_t waiters_ = 0U;
};

// Binds path syncs to their open store. Barrier workers inherit the scope.
class ScopedDurabilitySync {
  public:
    explicit ScopedDurabilitySync(DurabilitySyncState* state) noexcept;
    ~ScopedDurabilitySync();
    ScopedDurabilitySync(const ScopedDurabilitySync&) = delete;
    ScopedDurabilitySync& operator=(const ScopedDurabilitySync&) = delete;

    static DurabilitySyncState* Current() noexcept;
    static void Check();
    static void Fail() noexcept;

  private:
    DurabilitySyncState* previous_;
};

// Sync the already admitted native generation without reopening its path.
// Labels are diagnostic and observer values, never I/O instructions.
// Copy callers can suppress test observer notifications for staging syncs.
#ifdef _WIN32
void SyncOwnerFileHandle(void* handle, const std::filesystem::path& label, bool notify_observer = true);
void SyncOwnerDirectoryHandle(void* handle, const std::filesystem::path& label);
#else
// Use fsync on POSIX filesystems where the caller also needs file metadata.
void SyncOwnerFileDescriptor(int fd, const std::filesystem::path& label,
    bool sync_metadata = false, bool notify_observer = true);
void SyncOwnerDirectoryDescriptor(int fd, const std::filesystem::path& label, bool notify_observer = true);
#endif

using AtomicFileSink = std::function<void(std::span<const std::uint8_t>)>;
using AtomicFileProducer = std::function<void(const AtomicFileSink&)>;

// Creates files readable and writable by their owner alone; publication keeps
// the mode or protected Windows ACL.
void WriteAtomicTempFile(
    const std::filesystem::path& tmp_path,
    const std::vector<std::uint8_t>& bytes,
    bool durable_sync,
    bool enable_generic_failpoints,
    const char* temp_sync_failpoint = nullptr);
// The producer streams bounded pieces through the same exclusive owner-only
// temporary-file handle; a producer or I/O failure removes the unpublished file.
// The producer calls its borrowed sink synchronously and does not retain it.
void WriteAtomicTempFile(
    const std::filesystem::path& tmp_path,
    const AtomicFileProducer& produce,
    bool durable_sync,
    bool enable_generic_failpoints,
    const char* temp_sync_failpoint = nullptr);
std::error_code ReplacePathAtomically(
    const std::filesystem::path& tmp_path,
    const std::filesystem::path& target_path);
// Moves `tmp_path` to `target_path` only when `target_path` does not exist.
// Returns std::errc::file_exists, leaving both files untouched, when it does.
// On POSIX a failure to drop the temporary name after the target was created
// is returned as an error even though the target is already published.
std::error_code MovePathNoReplace(
    const std::filesystem::path& tmp_path,
    const std::filesystem::path& target_path);
// Renames directory `from` to `to` unless `to` exists, returning
// std::errc::file_exists then. Where the platform has no exclusive rename,
// the existence check and the rename are two steps: callers hold the data
// directory's writer lock, so no other creator can take the name between.
std::error_code MoveDirectoryNoReplace(
    const std::filesystem::path& from,
    const std::filesystem::path& to);
// Detects different devices or volumes before a directory move. The move
// can still be refused, for example at a bind mount of the same device.
void RequireSameRenameFilesystem(
    const std::filesystem::path& directory, const std::filesystem::path& target_parent);

// Exchanges two existing directory entries in one atomic step: after a crash
// both names hold their old entries or both hold the other's. Returns
// std::errc::function_not_supported, changing nothing, where the platform
// or file system has no atomic exchange (Windows has none).
std::error_code ExchangeDirectories(
    const std::filesystem::path& first,
    const std::filesystem::path& second);

}  // namespace chunkdb
