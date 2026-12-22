#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "chunk_store_internal.hpp"

namespace chunkdb {

// The OS writer lock on `.chunkdb.lock/writer.lock` is held for the lifetime
// of the object. The exclusive owner also publishes its heartbeat in writer.meta.
class ProcessLock {
  public:
    // Throws when another process holds the lock or it cannot be created.
    explicit ProcessLock(const std::filesystem::path& data_dir);
    // Readers share the serving lease with other readers and ordinary writers.
    // Managed startup owns it exclusively before it changes the directory cut.
    enum class Mode { kExclusive, kShared, kServingReader, kServingManaged };
    ProcessLock(const std::filesystem::path& data_dir, Mode mode);
    // The writer lock pins the directory `data_dir` reaches, following a link at
    // `data_dir` itself once, so a writer can stage commit owner artifacts
    // relative to it. The pin is taken before the lock directory is created,
    // so a refused root leaves no lock directory. This overload is the same.
    struct PinRootForArtifacts {};
    ProcessLock(const std::filesystem::path& data_dir, PinRootForArtifacts);
    ~ProcessLock();

    ProcessLock(const ProcessLock&) = delete;
    ProcessLock& operator=(const ProcessLock&) = delete;

  private:
    friend class CommitOwnerArtifactIo;
    struct RootDirectoryOwner;
    [[nodiscard]] std::intptr_t NativeRootForArtifacts() const noexcept;
    using HeartbeatClock = std::chrono::steady_clock;
    [[nodiscard]] std::string BuildWriterMetadata(std::uint64_t heartbeat_ms) const;
    [[nodiscard]] HeartbeatClock::time_point WriteWriterMetadata(void (*before_replace)() = nullptr);
    void StartWriterHeartbeat();
    void StopWriterHeartbeat() noexcept;
    void RefreshWriterHeartbeat();
    void WatchWriterHeartbeat();
    void Release() noexcept;

    std::filesystem::path data_dir_;
    std::unique_ptr<RootDirectoryOwner> root_directory_;
#ifdef _WIN32
    void* lock_handle_ = nullptr;
#else
    int lock_fd_ = -1;
#endif
    std::filesystem::path lock_dir_;
    std::filesystem::path lock_file_path_;
    std::filesystem::path meta_path_;
    std::string session_id_;
    // This host's identity, recorded as `host` in `writer.meta`.
    std::string host_;
    // Holds heartbeat state only. Metadata I/O always runs without it.
    std::mutex heartbeat_mutex_;
    std::condition_variable heartbeat_changed_;
    // Sample time of the last published record, including time spent writing it.
    HeartbeatClock::time_point heartbeat_published_at_{};
    bool heartbeat_stop_ = false;
    bool heartbeat_failed_ = false;
    bool heartbeat_degraded_ = false;
    std::thread heartbeat_thread_;
    std::thread heartbeat_watchdog_;
};

#if defined(CHUNKDB_FAILPOINTS)
// Only the diagnostic archival decision after obtaining the OS lock.
using WriterPidProbe = bool (*)(std::int64_t);
void SetWriterPidProbeForTests(WriterPidProbe probe) noexcept;
// Runs before an asynchronous heartbeat replaces writer.meta.
void SetWriterHeartbeatBeforeReplaceHookForTests(const std::function<void()>* hook) noexcept;
#endif

// The writer lock for a read-write open of `data_dir`, or nullptr when the
// open does not take one (read-only, or the single-writer guard disabled).
[[nodiscard]] std::unique_ptr<ProcessLock> AcquireWriterLock(
    const std::filesystem::path& data_dir,
    AccessMode access_mode,
    bool allow_multiple_processes);

}  // namespace chunkdb
