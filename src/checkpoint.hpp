#pragma once

#include <filesystem>
#include <functional>
#include <string_view>
#include <vector>

#include "chunk_store_internal.hpp"
#include "durability_io.hpp"
#include "native_file_path.hpp"

namespace chunkdb {

// Creates `path` and missing parents; with `durable_sync`, syncs the parent
// of each directory it creates. Returns whether it created `path` itself.
bool EnsureDirectoryPathExists(
    const std::filesystem::path& path,
    bool durable_sync);
// Create the directory containing the manifest. Before first publication,
// also confirm a visible link left by a failed or concurrent bootstrap.
void EnsureWriterDataDirectory(const std::filesystem::path& manifest);
void SyncFilePath(const std::filesystem::path& path);
// Open the sync descriptor before the first in-place write so writeback
// errors during the rewrite cannot predate the descriptor's error cursor.
void RewriteAndSyncFile(const std::filesystem::path& path, const std::function<void()>& rewrite);
void SyncNativeFilePath(NativeFilePath path, bool inject_failure = false);
void SyncDirectoryPath(const std::filesystem::path& path);
// As above, but return false instead of failing when `path` does not exist.
[[nodiscard]] bool SyncFilePathIfPresent(const std::filesystem::path& path);
[[nodiscard]] bool SyncDirectoryPathIfPresent(const std::filesystem::path& path);
#ifdef CHUNKDB_FAILPOINTS
// Runs on the calling thread before opening a directory for sync.
void SetBeforeDirectorySyncHookForTests(std::function<void(const std::filesystem::path&)> hook);
// Asked on the calling thread at each sync of a file or a directory. The sync fails
// as if the device had refused it if the hook returns true.
void SetSyncFailureHookForTests(std::function<bool(const std::filesystem::path&)> hook);
void SyncFilePath(const std::filesystem::path& path, bool inject_failure);
void SyncDirectoryPath(const std::filesystem::path& path, bool inject_failure);
[[nodiscard]] bool SyncFilePathIfPresent(const std::filesystem::path& path, bool inject_failure);
[[nodiscard]] bool SyncDirectoryPathIfPresent(const std::filesystem::path& path, bool inject_failure);
#endif
// Syncs the directory holding `path`'s entry.
void SyncParentDirectory(const std::filesystem::path& path);
// Called with each directory once it is synced; an empty function stops it.
void SetDirectorySyncObserverForTests(std::function<void(const std::filesystem::path&)> observer);
// Called with each descriptor number right after it is closed for a sync or
// an atomic write, outside Windows; an empty function stops it.
void SetDescriptorCloseObserverForTests(std::function<void(int)> observer);
// Called with each file SyncFilePath or SyncFilePathIfPresent synced; an
// empty function stops it.
void SetFileSyncObserverForTests(std::function<void(const std::filesystem::path&)> observer);
// Removes stale temporary files of `target_path` left by atomic writes.
// Pass exclusively_owned only when the current owner excludes all other
// publishers of the target. Then every matching temporary is abandoned.
// Returns false, having looked at nothing else, when the directory holding
// `target_path` does not exist.
bool CleanupAtomicTmpArtifacts(const std::filesystem::path& target_path, bool exclusively_owned = false);
// Atomically replaces `path` with `bytes` via a temp file and rename.
// When `out_replaced` is non-null it is set to true as soon as the rename
// completes, so a caller can tell whether a post-rename failure (directory
// sync) left the target already updated. Throws on any failure; if
// `out_replaced` is false after a throw, the target file is unchanged.
// Published files are readable and writable by their owner alone.
// The optional crash failpoint ends the process before the directory sync.
// The directory sync failpoint injects an I/O error into that sync.
// Background writers can opt out of consuming the replacement test failures.
// A nonempty temporary_stem reserves a distinct temp basename in the same parent.
void AtomicWrite(
    const std::filesystem::path& path,
    const std::vector<std::uint8_t>& bytes,
    bool fsync_file,
    bool fsync_directory,
    bool* out_replaced = nullptr,
    const char* after_rename_failpoint = nullptr,
    bool enable_generic_failpoints = true,
    const std::function<void()>& before_replace = {},
    const char* after_replace_crash_failpoint = nullptr,
    bool enable_replace_failpoints = true,
    std::string_view temporary_stem = {},
    const char* directory_sync_failpoint = nullptr);
// Installs an already prepared file with AtomicWrite's replacement policy.
[[nodiscard]] std::error_code ReplaceAtomicFile(
    const std::filesystem::path& prepared, const std::filesystem::path& target,
    bool enable_replace_failpoints = true);
void AtomicWriteStream(
    const std::filesystem::path& path, const AtomicFileProducer& produce,
    bool fsync_file, bool fsync_directory, bool* out_replaced = nullptr,
    const char* after_rename_failpoint = nullptr, bool enable_generic_failpoints = true,
    const std::function<void()>& before_replace = {},
    const char* after_replace_crash_failpoint = nullptr,
    bool enable_replace_failpoints = true,
    const char* directory_sync_failpoint = nullptr,
    const char* temp_sync_failpoint = nullptr);
// Durably creates `path` with `bytes` unless it already exists: the bytes are
// written and synced under a temporary name, published only if `path` is
// still free, and the directory entry is synced. Returns false, leaving the
// existing file untouched, when another writer published `path` first. A
// crash leaves either no `path` or the complete one, plus at most a stale
// temporary file that CleanupAtomicTmpArtifacts(path) removes. The two
// optional failpoints end the process (exit code 86) just before and just
// after publication, for crash tests.
[[nodiscard]] bool PublishNewFile(
    const std::filesystem::path& path,
    const std::vector<std::uint8_t>& bytes,
    const char* before_publish_crash_failpoint = nullptr,
    const char* after_publish_crash_failpoint = nullptr);
[[nodiscard]] bool PublishNewFileStream(const std::filesystem::path& path, const AtomicFileProducer& produce,
    const char* before_publish_crash_failpoint = nullptr, const char* after_publish_crash_failpoint = nullptr);

}  // namespace chunkdb
