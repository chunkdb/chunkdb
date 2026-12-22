#include "checkpoint.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <vector>

#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/zrle.hpp"
#include "durability_io.hpp"
#include "decimal.hpp"
#include "wal_stream_pool.hpp"

#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#include <windows.h>
#include "backup_windows_path.hpp"
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace chunkdb {

#ifdef _WIN32
namespace {
bool NeedsExtendedTemporaryPath(const std::filesystem::path& temporary) {
    return temporary.native().size() >= static_cast<std::size_t>(MAX_PATH) &&
        !temporary.native().starts_with(L"\\\\?\\");
}

std::filesystem::path ExtendedTemporaryPath(const std::filesystem::path& temporary) {
    const auto parent = temporary.parent_path();
    const auto absolute = AbsoluteWindowsBackupPath(parent.empty() ? std::filesystem::path(".") : parent);
    return std::filesystem::path(BackupWindowsApiName((absolute / temporary.filename()).native(), true));
}
}  // namespace
#endif

bool IsAtomicWriteTransientError(const std::error_code& ec) {
    if (!ec) {
        return false;
    }
#ifdef _WIN32
    const int code = ec.value();
    return code == ERROR_ACCESS_DENIED ||
           code == ERROR_SHARING_VIOLATION ||
           code == ERROR_LOCK_VIOLATION ||
           code == ERROR_FILE_EXISTS ||
           code == ERROR_ALREADY_EXISTS ||
           code == ERROR_BUSY;
#else
    const auto c = static_cast<std::errc>(ec.value());
    return c == std::errc::permission_denied ||
           c == std::errc::device_or_resource_busy ||
           c == std::errc::resource_unavailable_try_again ||
           c == std::errc::operation_not_permitted ||
           c == std::errc::text_file_busy ||
           c == std::errc::file_exists;
#endif
}

std::filesystem::path BuildAtomicTmpPath(const std::filesystem::path& path) {
    static std::atomic<std::uint64_t> seq{0};
    const auto now = static_cast<std::uint64_t>(
        std::chrono::steady_clock::now().time_since_epoch().count());
    const auto tid = static_cast<std::uint64_t>(
        std::hash<std::thread::id>{}(std::this_thread::get_id()));
    const auto id = seq.fetch_add(1, std::memory_order_relaxed) + 1;
    std::filesystem::path temporary = path.string() + ".tmp." + std::to_string(CurrentProcessIdValue()) +
        "." + std::to_string(tid) + "." + std::to_string(now) + "." + std::to_string(id);
#ifdef _WIN32
    // The target can be below MAX_PATH while its temporary name exceeds it.
    if (NeedsExtendedTemporaryPath(temporary)) return ExtendedTemporaryPath(temporary);
#endif
    return temporary;
}
std::uint64_t TmpArtifactAgeMs(const std::filesystem::path& tmp_path) {
    std::error_code ts_ec;
    const auto ts = std::filesystem::last_write_time(tmp_path, ts_ec);
    if (ts_ec) {
        return std::numeric_limits<std::uint64_t>::max();
    }
    const auto now = std::filesystem::file_time_type::clock::now();
    if (now <= ts) {
        return 0;
    }
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(now - ts).count());
}

bool ShouldCleanupTmpArtifactForCurrentProcess(
    const std::filesystem::path& target_path,
    const std::filesystem::path& tmp_path) {
    const std::string prefix = target_path.filename().string() + ".tmp.";
    const std::string name = tmp_path.filename().string();
    if (name.rfind(prefix, 0) != 0) {
        return false;
    }

    const std::string suffix = name.substr(prefix.size());
    const std::size_t dot = suffix.find('.');
    if (dot == std::string::npos || dot == 0) {
        return true;
    }

    const auto pid = ParseStoredInt64(std::string_view(suffix).substr(0, dot));
    if (!pid || *pid <= 0) {
        return true;
    }

    const auto current_pid = static_cast<std::int64_t>(CurrentProcessIdValue());
    if (*pid != current_pid) {
        return !IsProcessAlive(*pid);
    }
    return TmpArtifactAgeMs(tmp_path) >= kAtomicTmpCurrentPidCleanupMinAgeMs;
}

bool CleanupAtomicTmpArtifacts(const std::filesystem::path& target_path, bool exclusively_owned) {
    const auto parent = target_path.parent_path();
    std::error_code exists_ec;
    if (!std::filesystem::exists(parent, exists_ec)) {
        if (exists_ec) {
            throw std::runtime_error(
                "failed to inspect chunk directory for temporary artifacts: " + parent.string() +
                " (ec=" + std::to_string(exists_ec.value()) +
                ", msg='" + exists_ec.message() + "')");
        }
        return false;
    }

    const auto exclusive_prefix = exclusively_owned ? target_path.filename().string() + ".tmp." : std::string{};
    for (const auto& entry : std::filesystem::directory_iterator(parent)) {
#ifdef _WIN32
        std::filesystem::path extended;
        if (NeedsExtendedTemporaryPath(entry.path())) extended = ExtendedTemporaryPath(entry.path());
        const auto& tmp_path = extended.empty() ? entry.path() : extended;
        const bool regular = extended.empty() ? entry.is_regular_file() : std::filesystem::is_regular_file(extended);
#else
        const auto& tmp_path = entry.path();
        const bool regular = entry.is_regular_file();
#endif
        if (!regular) {
            continue;
        }
        const bool abandoned = exclusively_owned ? tmp_path.filename().string().starts_with(exclusive_prefix)
            : ShouldCleanupTmpArtifactForCurrentProcess(target_path, tmp_path);
        if (!abandoned) {
            continue;
        }
        std::error_code remove_ec;
        std::filesystem::remove(tmp_path, remove_ec);
        if (remove_ec) {
            throw std::runtime_error(
                "failed to remove stale temporary chunk artifact: " + tmp_path.string() +
                " (ec=" + std::to_string(remove_ec.value()) +
                ", msg='" + remove_ec.message() + "')");
        }
    }
    return true;
}

std::error_code ReplaceAtomicFile(
    const std::filesystem::path& prepared, const std::filesystem::path& target,
    bool enable_replace_failpoints) {
    std::error_code rename_ec;
    for (int attempt = 0; attempt < kAtomicWriteRetryCount; ++attempt) {
        if (kFailpointsCompiled && enable_replace_failpoints &&
            ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMIC_REPLACE_TRANSIENT_ONCE")) {
#ifdef _WIN32
            rename_ec = {ERROR_SHARING_VIOLATION, std::system_category()};
#else
            rename_ec = std::make_error_code(std::errc::device_or_resource_busy);
#endif
        } else if (kFailpointsCompiled && enable_replace_failpoints &&
            ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMIC_REPLACE_DISK_FULL_ONCE")) {
#ifdef _WIN32
            rename_ec = {ERROR_DISK_FULL, std::system_category()};
#else
            rename_ec = std::make_error_code(std::errc::no_space_on_device);
#endif
        } else {
            rename_ec = ReplacePathAtomically(prepared, target);
        }
        if (!rename_ec) {
            break;
        }

        if (attempt + 1 < kAtomicWriteRetryCount && IsAtomicWriteTransientError(rename_ec)) {
            std::this_thread::sleep_for(kAtomicWriteRetryBaseDelay * (attempt + 1));
            continue;
        }

        break;
    }

    return rename_ec;
}

namespace {
template <typename Data>
void AtomicWriteImpl(
    const std::filesystem::path& path,
    const Data& bytes,
    bool fsync_file,
    bool fsync_directory,
    bool* out_replaced,
    const char* after_rename_failpoint,
    bool enable_generic_failpoints,
    const std::function<void()>& before_replace,
    const char* after_replace_crash_failpoint,
    bool enable_replace_failpoints,
    std::string_view temporary_stem,
    const char* directory_sync_failpoint,
    const char* temp_sync_failpoint = nullptr) {
    if (out_replaced != nullptr) {
        *out_replaced = false;
    }
    const auto parent = path.parent_path();
    if (fsync_directory) ScopedDurabilitySync::Check();
    EnsureDirectoryPathExists(parent, fsync_directory);

    const auto tmp_path = BuildAtomicTmpPath(temporary_stem.empty() ? path : parent / temporary_stem);

    WriteAtomicTempFile(
        tmp_path, bytes, fsync_file, enable_generic_failpoints, temp_sync_failpoint);

    if (enable_generic_failpoints &&
        ConsumeFailpointEnv("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE")) {
        // Simulates a crash after the temp file is durable but before the
        // rename: the temp artifact is intentionally left behind for a later
        // load to clean up, exactly as a real crash would.
        throw std::runtime_error(
            "injected atomic write failure after temp flush and close before replace: " + tmp_path.string());
    }

    std::error_code rename_ec;
    try {
        if (fsync_directory) ScopedDurabilitySync::Check();
        if (before_replace) before_replace();
        rename_ec = ReplaceAtomicFile(tmp_path, path, enable_replace_failpoints);
    } catch (const std::exception&) {
        std::error_code cleanup_ec;
        std::filesystem::remove(tmp_path, cleanup_ec);
        throw;
    }
    if (rename_ec) {
        std::error_code cleanup_ec;
        std::filesystem::remove(tmp_path, cleanup_ec);
#ifdef _WIN32
        if (rename_ec.category() == std::system_category())
            throw BuildWin32Error("failed to move temporary file " + tmp_path.string() + " into place",
                path, static_cast<unsigned long>(rename_ec.value()));
#endif
        throw std::filesystem::filesystem_error("failed to move temporary file into place", tmp_path, path, rename_ec);
    }

    // The target now holds the new bytes. Any later failure is a durability
    // (not a visibility) problem for this write.
    if (out_replaced != nullptr) {
        *out_replaced = true;
    }
    CrashAtFailpoint(after_replace_crash_failpoint);

    if (fsync_directory) {
#ifdef CHUNKDB_FAILPOINTS
        const bool generic_failure =
            enable_generic_failpoints &&
            ConsumeFailpointEnv(
                "CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
        const bool sync_failure = directory_sync_failpoint != nullptr && ConsumeFailpointEnv(directory_sync_failpoint);
        const bool targeted_failure =
            after_rename_failpoint != nullptr &&
            ConsumeFailpointEnv(after_rename_failpoint);
        // Targeted hooks can interrupt publication before the first sync.
        // The sync hooks inject a native failure at the sync itself.
        if (targeted_failure && !generic_failure && !sync_failure) {
            throw std::runtime_error(
                "injected atomic write failure after replace before directory sync: " + path.string());
        }
        SyncDirectoryPath(parent, generic_failure || sync_failure);
#else
        (void)after_rename_failpoint;
        (void)directory_sync_failpoint;
        SyncDirectoryPath(parent);
#endif
    }
}

}  // namespace

void AtomicWrite(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes,
    bool fsync_file, bool fsync_directory, bool* out_replaced, const char* after_rename_failpoint,
    bool enable_generic_failpoints, const std::function<void()>& before_replace,
    const char* after_replace_crash_failpoint, bool enable_replace_failpoints,
    std::string_view temporary_stem, const char* directory_sync_failpoint) {
    AtomicWriteImpl(path, bytes, fsync_file, fsync_directory, out_replaced,
        after_rename_failpoint, enable_generic_failpoints, before_replace, after_replace_crash_failpoint,
        enable_replace_failpoints, temporary_stem, directory_sync_failpoint);
}

void AtomicWriteStream(const std::filesystem::path& path, const AtomicFileProducer& produce,
    bool fsync_file, bool fsync_directory, bool* out_replaced, const char* after_rename_failpoint,
    bool enable_generic_failpoints, const std::function<void()>& before_replace,
    const char* after_replace_crash_failpoint, bool enable_replace_failpoints, const char* directory_sync_failpoint,
    const char* temp_sync_failpoint) {
    AtomicWriteImpl(path, produce, fsync_file, fsync_directory, out_replaced,
        after_rename_failpoint, enable_generic_failpoints, before_replace, after_replace_crash_failpoint,
        enable_replace_failpoints, {}, directory_sync_failpoint, temp_sync_failpoint);
}

bool PublishNewFile(
    const std::filesystem::path& path,
    const std::vector<std::uint8_t>& bytes,
    const char* before_publish_crash_failpoint,
    const char* after_publish_crash_failpoint) {
    return PublishNewFileStream(path, [&](const AtomicFileSink& sink) { sink(bytes); },
        before_publish_crash_failpoint, after_publish_crash_failpoint);
}

bool PublishNewFileStream(
    const std::filesystem::path& path,
    const AtomicFileProducer& produce,
    const char* before_publish_crash_failpoint,
    const char* after_publish_crash_failpoint) {
    const auto parent = path.parent_path();
    EnsureDirectoryPathExists(parent, /*durable_sync=*/true);

    const std::filesystem::path tmp_path = BuildAtomicTmpPath(path);
    WriteAtomicTempFile(
        tmp_path, produce, /*durable_sync=*/true, /*enable_generic_failpoints=*/false);

    CrashAtFailpoint(before_publish_crash_failpoint);

    std::error_code publish_ec;
    for (int attempt = 0; attempt < kAtomicWriteRetryCount; ++attempt) {
        try {
            publish_ec = MovePathNoReplace(tmp_path, path);
        } catch (const std::exception&) {
            std::error_code cleanup_ec;
            std::filesystem::remove(tmp_path, cleanup_ec);
            throw;
        }
        if (!publish_ec || publish_ec == std::errc::file_exists) {
            break;
        }
#ifdef _WIN32
        // Windows can briefly hold a just-written file open (antivirus,
        // indexing); retry those sharing errors like AtomicWrite's rename.
        // POSIX errors here are final: a retry after a hard link that was
        // created but not unlinked would misreport the target as foreign.
        if (attempt + 1 < kAtomicWriteRetryCount && IsAtomicWriteTransientError(publish_ec)) {
            std::this_thread::sleep_for(kAtomicWriteRetryBaseDelay * (attempt + 1));
            continue;
        }
#endif
        break;
    }

    if (publish_ec == std::errc::file_exists) {
        std::error_code cleanup_ec;
        std::filesystem::remove(tmp_path, cleanup_ec);
        if (cleanup_ec) {
            throw std::runtime_error(
                "failed to remove unpublished temporary file: " + tmp_path.string() +
                " (ec=" + std::to_string(cleanup_ec.value()) +
                ", msg='" + cleanup_ec.message() + "')");
        }
        return false;
    }
    if (publish_ec) {
        std::error_code target_ec;
        const bool target_published = std::filesystem::exists(path, target_ec) && !target_ec;
        if (!target_published) {
            std::error_code cleanup_ec;
            std::filesystem::remove(tmp_path, cleanup_ec);
        }
        throw std::runtime_error(
            std::string(target_published
                            ? "published file but failed to remove its temporary name: "
                            : "failed to publish new file: ") +
            path.string() + " (tmp=" + tmp_path.string() +
            ", ec=" + std::to_string(publish_ec.value()) +
            ", msg='" + publish_ec.message() + "')");
    }

    CrashAtFailpoint(after_publish_crash_failpoint);
    SyncDirectoryPath(parent);
    return true;
}

}  // namespace chunkdb
