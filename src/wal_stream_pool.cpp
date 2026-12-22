#include "wal_stream_pool.hpp"
#include "request_storage_timing.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <string>
#include <system_error>

#include "checkpoint.hpp"
#include "file_permissions.hpp"
#include "chunkdb/file_layout.hpp"
#include "txn_history.hpp"
#include "wal_writer.hpp"

#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
#include "heap_accounting.hpp"
#endif

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cstdio>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace chunkdb {

#ifdef _WIN32
namespace {
bool ReadWalFileAttributes(NativeFilePath path, WIN32_FILE_ATTRIBUTE_DATA& data, std::error_code& error) {
    if (GetFileAttributesExW(path.c_str(), GetFileExInfoStandard, &data) == 0) {
        const DWORD code = GetLastError();
        if (code == ERROR_FILE_NOT_FOUND || code == ERROR_PATH_NOT_FOUND) {
            error = std::make_error_code(std::errc::no_such_file_or_directory);
        } else {
            error = std::error_code(static_cast<int>(code), std::system_category());
        }
        return false;
    }
    error.clear();
    return true;
}
}  // namespace
#endif

std::uintmax_t WalFileSize(NativeFilePath path, std::error_code& error) {
#ifdef _WIN32
    WIN32_FILE_ATTRIBUTE_DATA data{};
    if (!ReadWalFileAttributes(path, data, error)) return static_cast<std::uintmax_t>(-1);
    if ((data.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U) {
        // Match filesystem::file_size when it needs to resolve a link.
        return std::filesystem::file_size(path.path(), error);
    }
    if ((data.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0U) {
        error = std::make_error_code(std::errc::is_a_directory);
        return static_cast<std::uintmax_t>(-1);
    }
    return (static_cast<std::uintmax_t>(data.nFileSizeHigh) << 32U) | data.nFileSizeLow;
#else
    struct stat info {};
    if (::stat(path.c_str(), &info) != 0) {
        error = std::error_code(errno, std::generic_category());
        return static_cast<std::uintmax_t>(-1);
    }
    if (!S_ISREG(info.st_mode)) {
        error = std::make_error_code(S_ISDIR(info.st_mode) ? std::errc::is_a_directory : std::errc::not_supported);
        return static_cast<std::uintmax_t>(-1);
    }
    error.clear();
    return static_cast<std::uintmax_t>(info.st_size);
#endif
}

bool WalFileExists(NativeFilePath path, std::error_code& error) {
#ifdef _WIN32
    WIN32_FILE_ATTRIBUTE_DATA data{};
    if (ReadWalFileAttributes(path, data, error)) {
        // The attribute read itself does not follow a reparse point.
        if ((data.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U)
            return std::filesystem::exists(path.path(), error);
        return true;
    }
#else
    struct stat info {};
    if (::stat(path.c_str(), &info) == 0) {
        error.clear();
        return true;
    }
    error = std::error_code(errno, std::generic_category());
#endif
    if (error == std::errc::no_such_file_or_directory || error == std::errc::not_a_directory) error.clear();
    return false;
}

namespace {
std::atomic<std::size_t> g_open_wal_append_streams{0};
std::atomic<std::size_t> g_peak_open_wal_append_streams{0};
}  // namespace

void WalAppendStream::open(const std::filesystem::path& path, std::ios_base::openmode mode, bool existing) {
    open(NativeFilePath(path), mode, existing, nullptr);
}

void WalAppendStream::open(NativeFilePath path, std::ios_base::openmode mode, bool existing,
    const std::filesystem::path* known_parent) {
    Open(path, mode, existing, known_parent, false);
}

void WalAppendStream::NoteOpened() noexcept {
    const std::size_t open = g_open_wal_append_streams.fetch_add(1, std::memory_order_acq_rel) + 1U;
    std::size_t peak = g_peak_open_wal_append_streams.load(std::memory_order_relaxed);
    while (open > peak &&
           !g_peak_open_wal_append_streams.compare_exchange_weak(peak, open, std::memory_order_relaxed)) {
    }
}

void WalAppendStream::NoteClosed() noexcept {
    g_open_wal_append_streams.fetch_sub(1, std::memory_order_acq_rel);
}

std::size_t WalAppendStream::OpenCountForTests() noexcept {
    return g_open_wal_append_streams.load(std::memory_order_acquire);
}

std::size_t WalAppendStream::PeakOpenCountForTests() noexcept {
    return g_peak_open_wal_append_streams.load(std::memory_order_relaxed);
}

void WalAppendStream::ResetPeakOpenCountForTests() noexcept {
    g_peak_open_wal_append_streams.store(
        g_open_wal_append_streams.load(std::memory_order_acquire), std::memory_order_relaxed);
}

#ifdef _WIN32
namespace {
void WalStreamErrno(DWORD code) noexcept {
    switch (code) {
        case ERROR_FILE_NOT_FOUND:
        case ERROR_PATH_NOT_FOUND: errno = ENOENT; break;
        case ERROR_ACCESS_DENIED:
        case ERROR_SHARING_VIOLATION: errno = EACCES; break;
        case ERROR_DISK_FULL:
        case ERROR_HANDLE_DISK_FULL: errno = ENOSPC; break;
        case ERROR_TOO_MANY_OPEN_FILES: errno = EMFILE; break;
        default: errno = EIO; break;
    }
}
}

WalAppendStream::WalAppendStream(const std::filesystem::path& path, std::ios_base::openmode mode) {
    open(path, mode);
}
WalAppendStream::~WalAppendStream() { close(); }

void WalAppendStream::Open(NativeFilePath path, std::ios_base::openmode mode, bool existing,
    const std::filesystem::path* known_parent, bool positioned) {
    // The append stream can create the file even when it expects it to exist.
    (void)existing;
    if (is_open() || mode != (std::ios::binary | std::ios::app)) {
        if (error_ == 0) error_ = EINVAL;
        errno = error_;
        return;
    }
    try {
        OwnerOnlySecurity security(path, known_parent);
        const DWORD access = positioned ? GENERIC_WRITE | FILE_READ_ATTRIBUTES : FILE_APPEND_DATA;
        const auto handle = CreateFileW(path.c_str(), access,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, security.attributes(),
            positioned ? OPEN_EXISTING : OPEN_ALWAYS,
            positioned ? FILE_FLAG_OPEN_REPARSE_POINT : FILE_ATTRIBUTE_NORMAL, nullptr);
        if (handle == INVALID_HANDLE_VALUE) {
            WalStreamErrno(GetLastError());
            if (error_ == 0) error_ = errno == 0 ? EIO : errno;
            return;
        }
        handle_ = handle;
        error_ = 0;
        size_.reset();
        unflushed_ = 0;
        NoteOpened();
    } catch (const std::system_error& error) {
        // Parent inspection precedes CreateFile. A missing parent is the same
        // failed open on both platforms; other security failures still throw.
        if (error.code().category() != std::system_category() ||
            (error.code().value() != ERROR_FILE_NOT_FOUND && error.code().value() != ERROR_PATH_NOT_FOUND)) throw;
        WalStreamErrno(static_cast<DWORD>(error.code().value()));
        if (error_ == 0) error_ = errno;
    }
}

void WalAppendStream::close() noexcept {
    if (handle_ != nullptr) {
        if (CloseHandle(handle_) == 0) {
            WalStreamErrno(GetLastError());
            if (error_ == 0) error_ = errno == 0 ? EIO : errno;
        }
        handle_ = nullptr;
        NoteClosed();
    }
    size_.reset();
    unflushed_ = 0;
}

WalAppendStream& WalAppendStream::write(const char* bytes, std::streamsize size) {
    const RequestStorageTimer write(RequestStoragePhase::kFileWrite);
    if (!is_open() || error_ != 0 || size < 0) {
        if (error_ == 0) error_ = EIO;
        errno = error_;
        return *this;
    }
    auto remaining = static_cast<std::size_t>(size);
    while (remaining > 0U) {
        const auto length = static_cast<DWORD>(std::min(remaining,
            static_cast<std::size_t>(std::numeric_limits<DWORD>::max())));
        DWORD written = 0;
        if (WriteFile(handle_, bytes, length, &written, nullptr) == 0) {
            WalStreamErrno(GetLastError());
            if (error_ == 0) error_ = errno == 0 ? EIO : errno;
            break;
        }
        if (written == 0U) {
            error_ = EIO;
            errno = error_;
            break;
        }
        if (size_) *size_ += written;
        bytes += written;
        remaining -= written;
    }
    if (error_ != 0) size_.reset();
    return *this;
}

WalAppendStream& WalAppendStream::flush() noexcept { return *this; }

std::optional<std::uint64_t> WalAppendStream::size() noexcept {
    if (!is_open() || error_ != 0) return std::nullopt;
    if (!size_) {
        LARGE_INTEGER bytes{};
        if (GetFileSizeEx(handle_, &bytes) == 0 || bytes.QuadPart < 0) return std::nullopt;
        size_ = static_cast<std::uint64_t>(bytes.QuadPart);
    }
    return size_;
}

WalDurabilityPin WalAppendStream::FlushAndPin() {
    if (!is_open() || error_ != 0)
        throw std::system_error(error_ != 0 ? error_ : EBADF, std::generic_category(), "cannot pin a closed or failed WAL stream");
    const auto native = ReOpenFile(handle_, GENERIC_WRITE | FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, FILE_FLAG_OPEN_REPARSE_POINT);
    if (native == INVALID_HANDLE_VALUE)
        throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "failed to pin writable WAL generation");
    WalDurabilityPin pin(reinterpret_cast<std::intptr_t>(native));
    FILE_ATTRIBUTE_TAG_INFO attributes{};
    if (GetFileInformationByHandleEx(native, FileAttributeTagInfo, &attributes, sizeof(attributes)) == 0)
        throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "failed to inspect pinned WAL generation");
    if (GetFileType(native) != FILE_TYPE_DISK ||
        (attributes.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0U)
        throw std::system_error(EINVAL, std::generic_category(), "a WAL generation pin requires a regular file");
    if (SetHandleInformation(native, HANDLE_FLAG_INHERIT, 0U) == 0)
        throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "failed to prevent WAL pin inheritance");
    return pin;
}
#else
WalAppendStream::WalAppendStream(const std::filesystem::path& path, std::ios_base::openmode mode) {
    open(path, mode);
}
WalAppendStream::~WalAppendStream() { close(); }

void WalAppendStream::Open(
    NativeFilePath path, std::ios_base::openmode mode, bool existing,
    [[maybe_unused]] const std::filesystem::path* known_parent, bool positioned) {
    if (is_open() || mode != (std::ios::binary | std::ios::app)) {
        if (error_ == 0) error_ = EINVAL;
        errno = error_;
        return;
    }
    const int flags = O_WRONLY | O_NOFOLLOW | O_CLOEXEC | (positioned ? 0 : O_APPEND);
    // A file expected to exist is opened as it is; only when it is missing
    // does the owner-only create run.
    int fd = existing ? ::open(path.c_str(), flags) : -1;
    if (fd < 0 && !positioned && (!existing || errno == ENOENT)) {
        fd = OpenOwnerOnlyFile(path, flags);
    }
    if (fd < 0) {
        if (error_ == 0) error_ = errno == 0 ? EIO : errno;
        return;
    }
    // fdopen does not truncate a descriptor when the mode is "wb".
    handle_ = ::fdopen(fd, positioned ? "wb" : "ab");
    if (handle_ == nullptr) {
        const int error = errno;
        (void)::close(fd);
        errno = error;
        if (error_ == 0) error_ = errno == 0 ? EIO : errno;
        return;
    }
    error_ = 0;
    size_.reset();
    unflushed_ = 0;
    NoteOpened();
}

void WalAppendStream::close() noexcept {
    if (handle_ != nullptr) {
        if (::fclose(static_cast<FILE*>(handle_)) != 0 && error_ == 0)
            error_ = errno == 0 ? EIO : errno;
        handle_ = nullptr;
        NoteClosed();
    }
    size_.reset();
    unflushed_ = 0;
}

WalAppendStream& WalAppendStream::write(const char* bytes, std::streamsize size) {
    const RequestStorageTimer write(RequestStoragePhase::kFileWrite);
    if (!is_open() || error_ != 0 || size < 0) {
        if (error_ == 0) error_ = EIO;
        errno = error_;
        return *this;
    }
    const auto count = static_cast<std::size_t>(size);
    // Counted as unflushed even when short: some of it may be buffered.
    unflushed_ += count;
    if (::fwrite(bytes, 1, count, static_cast<FILE*>(handle_)) != count) {
        error_ = errno == 0 ? EIO : errno;
        size_.reset();
    }
    return *this;
}

WalAppendStream& WalAppendStream::flush() noexcept {
    const RequestStorageTimer write(RequestStoragePhase::kFileWrite);
    if (!is_open()) {
        if (error_ == 0) error_ = EIO;
    } else if (::fflush(static_cast<FILE*>(handle_)) != 0) {
        if (error_ == 0) error_ = errno == 0 ? EIO : errno;
        size_.reset();
    } else if (error_ == 0) {
        if (size_) *size_ += unflushed_;
        unflushed_ = 0;
    }
    return *this;
}

std::optional<std::uint64_t> WalAppendStream::size() noexcept {
    if (!is_open() || error_ != 0 || unflushed_ != 0) return std::nullopt;
    if (!size_) {
        struct stat status {};
        if (::fstat(::fileno(static_cast<FILE*>(handle_)), &status) != 0 || status.st_size < 0) return std::nullopt;
        size_ = static_cast<std::uint64_t>(status.st_size);
    }
    return size_;
}

WalDurabilityPin WalAppendStream::FlushAndPin() {
    if (!is_open() || error_ != 0)
        throw std::system_error(error_ != 0 ? error_ : EBADF, std::generic_category(), "cannot pin a closed or failed WAL stream");
    flush();
    if (error_ != 0)
        throw std::system_error(error_, std::generic_category(), "failed to flush WAL stream before pinning");
    const auto fd = ::fileno(static_cast<FILE*>(handle_));
    struct stat info{};
    if (::fstat(fd, &info) != 0)
        throw std::system_error(errno, std::generic_category(), "failed to inspect WAL generation");
    if (!S_ISREG(info.st_mode))
        throw std::system_error(EINVAL, std::generic_category(), "a WAL generation pin requires a regular file");
    const auto duplicate = ::fcntl(fd, F_DUPFD_CLOEXEC, 0);
    if (duplicate < 0)
        throw std::system_error(errno, std::generic_category(), "failed to pin writable WAL generation");
    return WalDurabilityPin(duplicate);
}
#endif

std::optional<std::uint64_t> WalAppendStream::OpenAt(const std::filesystem::path& path, std::uint64_t offset) {
    Open(NativeFilePath(path), std::ios::binary | std::ios::app, true, nullptr, true);
    if (!is_open() || !good()) return std::nullopt;
    const auto physical_size = size();
    if (!physical_size || offset > *physical_size) {
        error_ = EIO;
    } else {
#ifdef _WIN32
        FILE_ATTRIBUTE_TAG_INFO attributes{};
        LARGE_INTEGER position{};
        position.QuadPart = static_cast<LONGLONG>(offset);
        if (GetFileInformationByHandleEx(handle_, FileAttributeTagInfo, &attributes, sizeof(attributes)) == 0 ||
            SetFilePointerEx(handle_, position, nullptr, FILE_BEGIN) == 0) {
            WalStreamErrno(GetLastError());
            error_ = errno;
        } else if (GetFileType(handle_) != FILE_TYPE_DISK ||
            (attributes.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0U) {
            error_ = EINVAL;
        }
#else
        if (::fseeko(static_cast<FILE*>(handle_), static_cast<off_t>(offset), SEEK_SET) != 0)
            error_ = errno == 0 ? EIO : errno;
#endif
    }
    if (error_ != 0) {
        close();
        return std::nullopt;
    }
    // The append size cache assumes that every write extends the file.
    size_.reset();
    return physical_size;
}

void ChunkStore::EnsureWalParentDirectoryCached(
    const std::filesystem::path& wal_parent_path,
    bool force_refresh,
    bool durable_sync) {
    const std::string key = CanonicalPathKey(wal_parent_path);
    {
        std::unique_lock lock(wal_parent_cache_mutex_);
        if (!force_refresh && wal_parent_dir_cache_.contains(key)) {
            return;
        }
        // A directory another thread is preparing may exist before its entry
        // is durable: wait for that thread rather than take it as prepared.
        if (wal_parent_dir_preparing_.contains(key)) {
            const RequestStorageTimer wait(RequestStoragePhase::kWalStreamWait);
            ++wal_parent_dir_waiters_;
            wal_parent_cache_cv_.wait(lock, [&] { return !wal_parent_dir_preparing_.contains(key); });
            --wal_parent_dir_waiters_;
        }
        if (!force_refresh && wal_parent_dir_cache_.contains(key)) {
            return;
        }
#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
        const bench::HeapTagScope tag(bench::HeapTag::kWalParentCache);
#endif
        wal_parent_dir_preparing_.insert(key);
    }
    const auto finish = [&](bool prepared) noexcept {
        {
            std::lock_guard lock(wal_parent_cache_mutex_);
            wal_parent_dir_preparing_.erase(key);
            if (prepared) {
#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
                const bench::HeapTagScope tag(bench::HeapTag::kWalParentCache);
#endif
                wal_parent_dir_cache_.insert(key);
            }
        }
        wal_parent_cache_cv_.notify_all();
    };

    try {
        // A directory this store has not prepared may have been made by a
        // preparation that failed before its parent was synced, here or in an
        // earlier process: its entry is durable only once that sync is done.
        if (!EnsureDirectoryPathExists(wal_parent_path, durable_sync) && durable_sync) {
            // An interrupted checkpoint can leave a WAL unlink visible
            // only in cache. Settle it before shared redo reuses the name.
            // Empty-chunk collection can remove the directory meanwhile; the
            // open then fails and prepares a new one.
            if (shared_durability_log_) (void)SyncDirectoryPathIfPresent(wal_parent_path);
            SyncParentDirectory(wal_parent_path);
        }
        PauseWalDirPrepareForTests();
    } catch (...) {
        finish(false);
        throw;
    }

    stats_wal_parent_prepare_calls_.fetch_add(1, std::memory_order_relaxed);
    finish(true);
}

void ChunkStore::InvalidateWalParentDirectoryCache(const std::filesystem::path& wal_parent_path) {
    const std::string key = CanonicalPathKey(wal_parent_path);
    std::lock_guard lock(wal_parent_cache_mutex_);
    wal_parent_dir_cache_.erase(key);
}

void ChunkStore::OpenWalAppendFile(
    const ChunkCoord& chunk_coord,
    WalAppendStream& stream,
    NativeFilePath path,
    bool first_create,
    WalAppendKind kind,
    bool& artifact_touched,
    std::span<const std::uint8_t> inline_header,
    const std::filesystem::path* known_parent) {
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE")) {
        throw std::runtime_error("injected WAL open failure: " + path.string());
    }

    stream.clear();
    PauseWalOpenForTests(chunk_coord);
    // The open itself may create the WAL before returning an error.
    artifact_touched = true;
    stream.open(path, std::ios::binary | std::ios::app, !first_create, known_parent);
    const bool transaction = kind == WalAppendKind::kTransaction;
    if (!stream.is_open() && (!transaction || first_create)) {
        const auto parent = path.parent_path();
        InvalidateWalParentDirectoryCache(parent);
        EnsureWalParentDirectoryCached(parent, true, transaction || durability_mode_ != DurabilityMode::kRelaxed);
        stream.clear();
        stream.open(path, std::ios::binary | std::ios::app, false, &parent);
    }
    if (!stream.is_open()) throw BuildWalOpenError(path, stream.error());

    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE")) {
        throw std::runtime_error("injected WAL failure after open: " + path.string());
    }
    if (!first_create) return;

    // A transaction has already encoded its header and frame together before
    // publishing the intent. On success they still leave in one write.
    const bool torn = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_HEADER_WRITE_FAIL_ONCE");
    if (!torn && !inline_header.empty()) return;
    const auto generated = inline_header.empty()
        ? BuildWalHeader(chunk_coord, store_id_, features_, geometry_.dims())
        : std::vector<std::uint8_t>{};
    const auto header = inline_header.empty() ? std::span<const std::uint8_t>(generated) : inline_header;
    stream.write(reinterpret_cast<const char*>(header.data()),
        static_cast<std::streamsize>(torn ? header.size() / 2U : header.size()));
    stream.flush();
    if (!stream.good() || torn) {
        const int append_error = stream.error() != 0 ? stream.error() : EIO;
        throw std::system_error(append_error, std::generic_category(), "failed to append WAL header: " + path.string());
    }
}

void ChunkStore::EnsureWalAppendStream(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    NativeFilePath path,
    bool& first_create,
    std::filesystem::path& wal_parent,
    bool& artifact_touched) {
    if (chunk->wal_stream_initialized.load(std::memory_order_acquire) && WalAppendStreamOpen(*chunk)) {
        TouchWalStreamState(chunk);
        return;
    }

    // The caller holds the chunk's mutex, so no other thread opens or closes
    // this chunk's stream. Every filesystem call below runs without a lock
    // shared by other chunks: the pool's mutex is held only to reserve a
    // place, and a stream closed to make room is closed after it is released.
    chunk->wal_size_needs_probe = true;
    wal_parent = path.parent_path();
    EnsureWalParentDirectoryCached(
        wal_parent,
        false,
        durability_mode_ != DurabilityMode::kRelaxed);

    ReserveWalStreamSlot(chunk);
    // Until the stream is registered, a failure closes whatever was opened
    // and only then gives the reserved place back, so the pool neither leaks
    // the place nor lets another chunk open a file while this one is open.
    bool registered = false;
    struct ReleaseOnFailure {
        ChunkStore* store;
        const std::shared_ptr<RegularChunk>& chunk;
        const bool& registered;
        ~ReleaseOnFailure() {
            if (!registered) {
                store->CloseWalAppendStream(chunk);
            }
        }
    } release{this, chunk, registered};

    {
#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
        const bench::HeapTagScope tag(bench::HeapTag::kWalStreamPool);
#endif
        chunk->wal_append_stream = std::make_unique<WalAppendStream>();
    }
    first_create = !chunk->wal_header_written;
    OpenWalAppendFile(chunk_coord, *chunk->wal_append_stream, path, first_create,
        WalAppendKind::kPooledBatch, artifact_touched, {}, &wal_parent);
    if (first_create) chunk->wal_header_written = true;

    chunk->wal_stream_initialized.store(true, std::memory_order_release);
    stats_wal_open_count_.fetch_add(1, std::memory_order_relaxed);
    bool wake = false;
    {
        std::lock_guard lock(resources_->wal_stream_mutex_);
        auto& lru = resources_->wal_stream_lru_;
        const auto existing = resources_->open_wal_streams_.find(chunk.get());
        ++resources_->wal_stream_progress_;
        wake = resources_->wal_stream_waiters_ > 0U;
        if (existing != resources_->open_wal_streams_.end()) {
            lru.splice(lru.end(), lru, existing->second.lru_position);
            existing->second.chunk = chunk;
            existing->second.owner = this;
            if (existing->second.opening) {
                existing->second.opening = false;
                --resources_->wal_stream_opening_;
            }
        } else {
#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
            const bench::HeapTagScope tag(bench::HeapTag::kWalStreamPool);
#endif
            lru.push_back(chunk.get());
            resources_->open_wal_streams_.emplace(
                chunk.get(),
                StoreResources::WalStreamState{
                    .chunk = chunk,
                    .owner = this,
                    .lru_position = std::prev(lru.end()),
                });
        }
    }
    registered = true;
    if (wake) {
        resources_->wal_stream_cv_.notify_all();
    }
}

void ChunkStore::CloseWalAppendStream(const std::shared_ptr<RegularChunk>& chunk) noexcept {
    if (chunk == nullptr) {
        return;
    }
    if (chunk->wal_append_stream != nullptr) {
        auto& stream = *chunk->wal_append_stream;
        if (stream.is_open()) {
            stream.flush();
            stream.close();
        }
        chunk->wal_append_stream.reset();
    }
    chunk->wal_stream_initialized.store(false, std::memory_order_release);
    {
        std::lock_guard lock(resources_->wal_stream_mutex_);
        const auto entry = resources_->open_wal_streams_.find(chunk.get());
        if (entry != resources_->open_wal_streams_.end()) {
            resources_->EraseWalStreamLocked(entry);
        }
    }
    resources_->wal_stream_cv_.notify_all();
}

void ChunkStore::CloseAllWalStreams() noexcept {
    std::vector<std::shared_ptr<LargeChunk>> large_chunks;
    {
        std::lock_guard lock(large_chunks_mutex_);
        large_chunks.reserve(large_chunks_.size());
        for (const auto& [_, large_chunk] : large_chunks_) {
            large_chunks.push_back(large_chunk);
        }
    }
    for (const auto& large_chunk : large_chunks) {
        std::vector<std::shared_ptr<RegularChunk>> chunks;
        {
            std::lock_guard lock(large_chunk->mutex);
            chunks.reserve(large_chunk->chunks.size());
            for (const auto& [_, chunk] : large_chunk->chunks) {
                chunks.push_back(chunk);
            }
        }
        for (const auto& chunk : chunks) {
            std::unique_lock chunk_lock(chunk->mutex);
            AwaitChunkFilesLocked(chunk_lock, *chunk);
            CloseWalAppendStream(chunk);
        }
    }
}

std::shared_ptr<ChunkStore::RegularChunk> ChunkStore::TakeIdleWalStreamLocked(
    const std::shared_ptr<RegularChunk>& opening_chunk) {
    // Any store's idle stream will do: the pool is shared. The search starts
    // at the least recently used entry, or where the last search stopped,
    // and visits a bounded number of entries, so it never holds the pool's
    // mutex long enough to delay appends. Entries whose chunk is gone are
    // dropped on the way, and places still being opened are skipped.
    auto& open_wal_streams = resources_->open_wal_streams_;
    auto& lru = resources_->wal_stream_lru_;
    auto position = lru.begin();
    if (resources_->wal_stream_scan_resume_ != nullptr) {
        const auto resume = open_wal_streams.find(resources_->wal_stream_scan_resume_);
        if (resume != open_wal_streams.end()) {
            position = resume->second.lru_position;
        }
        resources_->wal_stream_scan_resume_ = nullptr;
    }
    for (std::size_t budget = std::min(kWalStreamScanBudget, lru.size()); budget > 0 && !lru.empty(); --budget) {
        if (position == lru.end()) {
            position = lru.begin();
        }
        const auto entry = open_wal_streams.find(*position);
        ++position;
        if (entry->second.opening) {
            continue;
        }
        auto current = entry->second.chunk.lock();
        if (!current || !current->wal_stream_initialized.load(std::memory_order_acquire)) {
            resources_->EraseWalStreamLocked(entry);
            continue;
        }
        // try_lock on a mutex this thread already owns is undefined: skip
        // the opening chunk and every chunk a commit of this thread holds.
        // try_lock never waits, so trying under the pool's mutex is safe.
        if (current == opening_chunk || ThreadHoldsChunkLock(current.get()) || !current->mutex.try_lock()) {
            continue;
        }
        resources_->EraseWalStreamLocked(entry);
        return current;
    }
    if (position != lru.end()) {
        resources_->wal_stream_scan_resume_ = *position;
    }
    return nullptr;
}

void ChunkStore::ReserveWalStreamSlot(const std::shared_ptr<RegularChunk>& opening_chunk) {
    StoreResources& pool = *resources_;
    const std::size_t max_open_wal_streams = pool.max_open_wal_streams_;
    auto& open_wal_streams = pool.open_wal_streams_;
    auto& lru = pool.wal_stream_lru_;
    // Under the pool's mutex: records the place as being opened. Entries
    // whose chunk is gone still count until a search drops them, so the cap
    // is never exceeded, only reached early.
    const auto reserve_locked = [&]() {
        const auto existing = open_wal_streams.find(opening_chunk.get());
        if (existing != open_wal_streams.end()) {
            if (!existing->second.opening) {
                existing->second.opening = true;
                ++pool.wal_stream_opening_;
            }
            return;
        }
#ifdef CHUNKDB_BENCH_HEAP_ACCOUNTING
        const bench::HeapTagScope tag(bench::HeapTag::kWalStreamPool);
#endif
        lru.push_back(opening_chunk.get());
        open_wal_streams.emplace(
            opening_chunk.get(),
            StoreResources::WalStreamState{
                .chunk = opening_chunk,
                .owner = this,
                .lru_position = std::prev(lru.end()),
                .opening = true,
            });
        ++pool.wal_stream_opening_;
    };

    std::unique_lock lock(pool.wal_stream_mutex_, std::defer_lock);
    {
        const RequestStorageTimer wait(RequestStoragePhase::kWalStreamWait);
        lock.lock();
    }
    // A chunk that still has an entry already holds its place.
    if (open_wal_streams.contains(opening_chunk.get())) {
        reserve_locked();
        return;
    }
    const std::uint64_t ticket = pool.wal_stream_next_ticket_++;
    // Passes the turn to the next opener still waiting.
    const auto end_turn_locked = [&]() {
        ++pool.wal_stream_serving_ticket_;
        while (pool.wal_stream_abandoned_tickets_.erase(pool.wal_stream_serving_ticket_) != 0U) {
            ++pool.wal_stream_serving_ticket_;
        }
    };

    std::uint64_t progress = pool.wal_stream_progress_;
    auto deadline = std::chrono::steady_clock::now() + kWalStreamCapacityWaitTimeout;
    while (true) {
        const bool served = ticket == pool.wal_stream_serving_ticket_;
        if (served) {
            std::shared_ptr<RegularChunk> victim;
            if (open_wal_streams.size() >= max_open_wal_streams) {
                victim = TakeIdleWalStreamLocked(opening_chunk);
            }
            // The search may also have dropped entries of chunks that are gone.
            if (victim != nullptr || open_wal_streams.size() < max_open_wal_streams) {
                // A victim's place becomes this chunk's. Its stream is still
                // open until closed below, but this thread opens nothing
                // before that, so the open files never exceed the cap.
                reserve_locked();
                end_turn_locked();
                const bool wake = pool.wal_stream_waiters_ > 0U;
                lock.unlock();
                if (wake) {
                    pool.wal_stream_cv_.notify_all();
                }
                if (victim != nullptr) {
                    std::unique_lock<RegularChunkMutex> victim_lock(victim->mutex, std::adopt_lock);
                    CloseWalAppendStream(victim);
                }
                return;
            }
        }

        // Give up only after a whole timeout in which no place was freed, no
        // stream registered and no stream was being opened: a slow open or a
        // long queue that keeps moving is not a failure.
        const auto now = std::chrono::steady_clock::now();
        if (pool.wal_stream_progress_ != progress || pool.wal_stream_opening_ > 0U) {
            progress = pool.wal_stream_progress_;
            deadline = now + kWalStreamCapacityWaitTimeout;
        } else if (now >= deadline) {
            break;
        }
        // Freed places, registrations and turns are signalled; a stream that
        // merely stops being busy is not, so the opener being served also
        // looks again on a short interval.
        auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now) + std::chrono::milliseconds(1);
        if (served) {
            wait = std::min(wait, std::chrono::duration_cast<std::chrono::milliseconds>(kWalStreamCapacityRetryInterval));
        }
        ++pool.wal_stream_waiters_;
        {
            const RequestStorageTimer capacity(RequestStoragePhase::kWalStreamWait);
            pool.wal_stream_cv_.wait_for(lock, wait);
        }
        --pool.wal_stream_waiters_;
    }

    if (ticket == pool.wal_stream_serving_ticket_) {
        end_turn_locked();
    } else {
        pool.wal_stream_abandoned_tickets_.insert(ticket);
    }
    const std::size_t open_count = open_wal_streams.size();
    lock.unlock();
    pool.wal_stream_cv_.notify_all();
    throw std::runtime_error(
        "timed out waiting for WAL stream capacity"
        " (cap=" + std::to_string(max_open_wal_streams) +
        ", open=" + std::to_string(open_count) + ")");
}

void ChunkStore::TouchWalStreamState(const std::shared_ptr<RegularChunk>& chunk) noexcept {
    if (chunk == nullptr) {
        return;
    }
    std::unique_lock lock(resources_->wal_stream_mutex_, std::defer_lock);
    {
        const RequestStorageTimer wait(RequestStoragePhase::kWalStreamWait);
        lock.lock();
    }
    auto it = resources_->open_wal_streams_.find(chunk.get());
    if (it == resources_->open_wal_streams_.end()) {
        return;
    }
    auto& lru = resources_->wal_stream_lru_;
    lru.splice(lru.end(), lru, it->second.lru_position);
}

}  // namespace chunkdb
