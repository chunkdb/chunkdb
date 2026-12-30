#include "commit_owner_artifact_io.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <limits>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <streambuf>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include "archive_base_format.hpp"
#include "backup.hpp"
#include "durability_io.hpp"
#include "commit_owner_artifact_identity.hpp"
#include "commit_group_recovery.hpp"
#include "commit_group_scratch.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_store_internal.hpp"
#include "feed_slot_records.hpp"
#include "file_permissions.hpp"
#include "process_lock.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "store_manifest.hpp"
#include "commit_owner_bootstrap.hpp"
#include "populated_index_format.hpp"
#include "table_swap_guard.hpp"
#include "txn_history.hpp"
#include "wal_replay.hpp"

#ifdef _WIN32
#include "windows_relative_io.hpp"
#else
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/syscall.h>
#endif
#endif

namespace chunkdb {
namespace {
constexpr const char* kObjects = "chunkdb.groups.objects";
constexpr const char* kHistory = "chunkdb.groups.history";
constexpr const char* kRoot = "chunkdb.groups.owner";
constexpr const char* kMarker = ".scope";
constexpr const char* kTemporary = ".owner-stage-";
constexpr const char* kRootTemporary = ".owner-root-";
constexpr const char* kJournalTemporary = ".journal-stage-";
constexpr const char* kJournals = "chunkdb.groups.journal";
static_assert(std::string_view(kJournals) == kCommitJournalDirectoryName);

#ifdef CHUNKDB_FAILPOINTS
thread_local std::function<void()> id_inventory_recheck_observer;
thread_local std::function<void(const CommitGroupMember&)> rollback_anchor_observer;
#endif

[[noreturn]] void Damage(std::string_view reason) {
    std::string message("commit owner artifact: ");
    message.append(reason);
    throw std::runtime_error(message);
}
std::string Hex(std::span<const std::uint8_t> bytes) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result; result.reserve(bytes.size() * 2U);
    for (const auto byte : bytes) { result.push_back(digits[byte >> 4U]); result.push_back(digits[byte & 15U]); }
    return result;
}
CommitOwnerObjectRef Reference(CommitOwnerObjectKind kind, std::span<const std::uint8_t> bytes) {
    return {kind, bytes.size(), crypto::Sha256Of(bytes)};
}
void CheckReference(const CommitOwnerObjectRef& reference, CommitOwnerObjectKind kind) {
    const auto bytes = reference.bytes;
    bool bounded = false;
    switch (kind) {
        case CommitOwnerObjectKind::kRoot: bounded = bytes == kCommitOwnerRootBytes; break;
        case CommitOwnerObjectKind::kPage: bounded = bytes >= kCommitOwnerEmptyPageBytes && bytes <= kMaxCommitOwnerPageBytes; break;
        case CommitOwnerObjectKind::kCoverageValue: case CommitOwnerObjectKind::kGroupValue:
        case CommitOwnerObjectKind::kObservation: case CommitOwnerObjectKind::kOwnerEdge:
        case CommitOwnerObjectKind::kReplacementPlan: case CommitOwnerObjectKind::kRestoreProvenance:
        case CommitOwnerObjectKind::kRecoveryInventory: case CommitOwnerObjectKind::kRestoreWitnessPage:
            bounded = bytes >= kCommitOwnerHeaderBytes + 4U && bytes <= kMaxCommitOwnerPageBytes; break;
        case CommitOwnerObjectKind::kMemberValue: bounded = bytes == kCommitOwnerMemberBytes; break;
        case CommitOwnerObjectKind::kJournalInventory: bounded = bytes == kCommitJournalInventoryBytes; break;
        case CommitOwnerObjectKind::kIdInventory:
            bounded = bytes >= kCommitIdInventoryHeaderBytes + 4U && bytes <= kMaxCommitIdInventoryBytes; break;
        default: break;
    }
    if (reference.kind != kind || !bounded ||
        std::all_of(reference.sha256.begin(), reference.sha256.end(), [](auto b) { return b == 0U; })) {
        Damage("invalid object reference");
    }
}

#ifdef _WIN32
[[noreturn]] void NativeError(const char* operation, DWORD code = GetLastError()) {
    throw std::system_error(static_cast<int>(code), std::system_category(), operation);
}
using NativeHandle = HANDLE;
const NativeHandle kInvalid = INVALID_HANDLE_VALUE;
struct NativeApi {
    using Set = NTSTATUS (NTAPI*)(HANDLE, PIO_STATUS_BLOCK, PVOID, ULONG, FILE_INFORMATION_CLASS);
    Set set = nullptr;
    NativeApi() {
        const auto module = GetModuleHandleW(L"ntdll.dll");
        if (module == nullptr) NativeError("find native owner I/O module");
        (void)GetWindowsRelativeOpenApi();
        const auto set_address = GetProcAddress(module, "NtSetInformationFile");
        if (!set_address) Damage("native relative I/O capability unavailable");
        static_assert(sizeof(set) == sizeof(set_address));
        std::memcpy(&set, &set_address, sizeof(set));
    }
};
const NativeApi& Api() { static const NativeApi api; return api; }
#else
[[noreturn]] void NativeError(const char* operation, int code = errno) {
    throw std::system_error(code, std::generic_category(), operation);
}
using NativeHandle = int;
constexpr NativeHandle kInvalid = -1;
#endif

class Native {
  public:
    Native() = default;
    explicit Native(NativeHandle handle) noexcept : handle_(handle) {}
    ~Native() { Close(); }
    Native(const Native&) = delete;
    Native& operator=(const Native&) = delete;
    Native(Native&& other) noexcept : handle_(std::exchange(other.handle_, kInvalid)) {}
    Native& operator=(Native&& other) noexcept {
        if (this != &other) { Close(); handle_ = std::exchange(other.handle_, kInvalid); }
        return *this;
    }
    explicit operator bool() const noexcept { return handle_ != kInvalid; }
    NativeHandle get() const noexcept { return handle_; }
    void CloseChecked() {
        const auto old = std::exchange(handle_, kInvalid);
        if (old == kInvalid) return;
#ifdef _WIN32
        if (!CloseHandle(old)) NativeError("close owner object");
#else
        if (::close(old) != 0) NativeError("close owner object");
#endif
    }
  private:
    void Close() noexcept {
        if (handle_ == kInvalid) return;
#ifdef _WIN32
        (void)CloseHandle(handle_);
#else
        (void)::close(handle_);
#endif
        handle_ = kInvalid;
    }
    NativeHandle handle_ = kInvalid;
};

void CheckType(NativeHandle handle, bool directory) {
#ifdef _WIN32
    BY_HANDLE_FILE_INFORMATION information{};
    if (!GetFileInformationByHandle(handle, &information)) NativeError("inspect owner native object");
    if ((information.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U ||
        ((information.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0U) != directory ||
        GetFileType(handle) != FILE_TYPE_DISK) Damage("nonregular or redirected native object");
#else
    struct stat information{};
    if (::fstat(handle, &information) != 0) NativeError("inspect owner native object");
    if (!(directory ? S_ISDIR(information.st_mode) : S_ISREG(information.st_mode)))
        Damage("nonregular native object");
#endif
}
bool SameObject(NativeHandle left, NativeHandle right) {
#ifdef _WIN32
    return ReadCommitOwnerNativeIdentity(left) == ReadCommitOwnerNativeIdentity(right);
#else
    struct stat a{}, b{};
    if (::fstat(left, &a) != 0 || ::fstat(right, &b) != 0) NativeError("compare owner native objects");
    return a.st_dev == b.st_dev && a.st_ino == b.st_ino;
#endif
}
// A link at the root itself is followed once, as the writer lock does; every
// child is opened relative to the directory it reaches without following.
Native OpenRoot(const std::filesystem::path& path, bool writable) {
#ifdef _WIN32
    (void)Api();
    Native result(CreateFileW(path.c_str(), GENERIC_READ | (writable ? GENERIC_WRITE : 0U),
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS, nullptr));
#else
    (void)writable;
    Native result(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
#endif
    if (!result) NativeError("open owner root directory");
    CheckType(result.get(), true); return result;
}
// Every name supplied here is fixed or locally derived, never persisted text.
Native OpenChild(const Native& parent, const std::string& name, bool directory, bool writable,
    bool create, bool missing_ok, const std::filesystem::path& label, bool metadata_only = false,
    bool directory_rename = false) {
    if (name.empty() || name.find_first_of("/\\") != std::string::npos || name == "." || name == "..")
        Damage("invalid internal leaf name");
#ifdef _WIN32
    const std::wstring wide(name.begin(), name.end());
    std::optional<OwnerOnlySecurity> security;
    if (create) security.emplace(label, directory);
    ACCESS_MASK access = SYNCHRONIZE | FILE_READ_ATTRIBUTES;
    if (!metadata_only) access |= GENERIC_READ;
    if (writable) access |= GENERIC_WRITE;
    if (create && !directory) access |= DELETE;
    const ULONG share = FILE_SHARE_READ | FILE_SHARE_WRITE | (directory && !directory_rename ? 0U : FILE_SHARE_DELETE);
    const auto opened = OpenWindowsRelative(parent.get(), wide, access, share, create ? 2U : 1U,
        kRelativeOpenReparsePoint | kRelativeSynchronousIo |
            (directory ? kRelativeDirectoryFile : kRelativeNonDirectoryFile),
        security ? security->attributes()->lpSecurityDescriptor : nullptr);
    if (opened.handle == INVALID_HANDLE_VALUE) {
        if (missing_ok && opened.error == ERROR_FILE_NOT_FOUND) return {};
        NativeError("open relative owner object", opened.error);
    }
    Native file(opened.handle);
#else
    (void)metadata_only;
    (void)directory_rename;
    int flags = (writable && !directory ? O_RDWR : O_RDONLY) | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK;
    if (directory) flags |= O_DIRECTORY;
    if (create && directory) {
        if (::mkdirat(parent.get(), name.c_str(), 0700) != 0) NativeError("create relative owner directory");
    } else if (create) flags |= O_CREAT | O_EXCL;
    Native file(::openat(parent.get(), name.c_str(), flags, 0600));
    if (!file) {
        if (missing_ok && errno == ENOENT) return {};
        NativeError("open relative owner object");
    }
    if (create) RequireOwnerOnlyDescriptor(file.get(), label, directory);
#endif
    CheckType(file.get(), directory); return file;
}
void CheckCreationCapability(const Native& directory) {
#ifdef _WIN32
    DWORD flags = 0U;
    if (!GetVolumeInformationByHandleW(directory.get(), nullptr, 0U, nullptr, nullptr, &flags, nullptr, 0U))
        NativeError("inspect owner directory volume");
    if ((flags & FILE_PERSISTENT_ACLS) == 0U) Damage("owner-only native ACLs unavailable");
    (void)Api();
#else
    (void)directory;
#endif
}
std::uint64_t Extent(const Native& file) {
#ifdef _WIN32
    LARGE_INTEGER size{};
    if (!GetFileSizeEx(file.get(), &size)) NativeError("measure owner object");
    if (size.QuadPart < 0) Damage("negative object extent");
    return static_cast<std::uint64_t>(size.QuadPart);
#else
    struct stat status{};
    if (::fstat(file.get(), &status) != 0) NativeError("measure owner object");
    if (status.st_size < 0) Damage("negative object extent");
    return static_cast<std::uint64_t>(status.st_size);
#endif
}
void ReadAt(const Native& file, std::uint64_t offset, std::span<std::uint8_t> bytes) {
    while (!bytes.empty()) {
#ifdef _WIN32
        LARGE_INTEGER at{}; at.QuadPart = static_cast<LONGLONG>(offset);
        if (!SetFilePointerEx(file.get(), at, nullptr, FILE_BEGIN)) NativeError("seek owner object");
        DWORD read = 0U;
        if (!ReadFile(file.get(), bytes.data(), static_cast<DWORD>(bytes.size()), &read, nullptr))
            NativeError("read owner object");
        const auto amount = static_cast<std::size_t>(read);
#else
        const auto read = ::pread(file.get(), bytes.data(), bytes.size(), static_cast<off_t>(offset));
        if (read < 0) { if (errno == EINTR) continue; NativeError("read owner object"); }
        const auto amount = static_cast<std::size_t>(read);
#endif
        if (amount == 0U) Damage("short object read");
        offset += amount; bytes = bytes.subspan(amount);
    }
}
void WriteAll(const Native& file, std::span<const std::uint8_t> bytes) {
    while (!bytes.empty()) {
#ifdef _WIN32
        DWORD written = 0U;
        if (!WriteFile(file.get(), bytes.data(), static_cast<DWORD>(bytes.size()), &written, nullptr))
            NativeError("write owner object");
        const auto amount = static_cast<std::size_t>(written);
#else
        const auto written = ::write(file.get(), bytes.data(), bytes.size());
        if (written < 0) { if (errno == EINTR) continue; NativeError("write owner object"); }
        const auto amount = static_cast<std::size_t>(written);
#endif
        if (amount == 0U) Damage("zero object write");
        bytes = bytes.subspan(amount);
    }
}
void WriteAt(const Native& file, std::uint64_t offset, std::span<const std::uint8_t> bytes) {
    while (!bytes.empty()) {
#ifdef _WIN32
        LARGE_INTEGER at{}; at.QuadPart = static_cast<LONGLONG>(offset);
        if (!SetFilePointerEx(file.get(), at, nullptr, FILE_BEGIN)) NativeError("seek owner journal");
        DWORD written = 0U;
        if (!WriteFile(file.get(), bytes.data(), static_cast<DWORD>(bytes.size()), &written, nullptr))
            NativeError("write owner journal");
        const auto amount = static_cast<std::size_t>(written);
#else
        const auto written = ::pwrite(file.get(), bytes.data(), bytes.size(), static_cast<off_t>(offset));
        if (written < 0) { if (errno == EINTR) continue; NativeError("write owner journal"); }
        const auto amount = static_cast<std::size_t>(written);
#endif
        if (amount == 0U) Damage("zero journal write");
        offset += amount; bytes = bytes.subspan(amount);
    }
}
Native OpenRecoveryScratch() {
    const auto directory = std::filesystem::temp_directory_path();
    const auto name = ".chunkdb-group-scan-" + Hex(crypto::RandomBytes(16U));
    const auto path = directory / name;
#ifdef _WIN32
    OwnerOnlySecurity security(path);
    Native file(CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE | DELETE, 0U, security.attributes(), CREATE_NEW,
        FILE_ATTRIBUTE_TEMPORARY | FILE_FLAG_DELETE_ON_CLOSE, nullptr));
    if (!file) NativeError("create commit group recovery scratch");
    CheckType(file.get(), false);
#else
    const auto parent = OpenRoot(directory, false);
    Native file(::openat(parent.get(), name.c_str(), O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600));
    if (!file) NativeError("create commit group recovery scratch");
    if (::unlinkat(parent.get(), name.c_str(), 0) != 0) NativeError("unlink commit group recovery scratch");
    RequireOwnerOnlyDescriptor(file.get(), path);
#endif
    return file;
}
CommitGroupScratchIo MakeRecoveryScratch() {
    // The file is opened on the first write. The callbacks share its lifetime.
    const auto file = std::make_shared<Native>();
    return {
        [file](std::uint64_t offset, std::span<std::uint8_t> bytes) { ReadAt(*file, offset, bytes); },
        [file](std::uint64_t offset, std::span<const std::uint8_t> bytes) {
            if (!*file) *file = OpenRecoveryScratch();
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_GROUP_RECOVERY_SCRATCH_ENOSPC_ONCE")) {
                WriteAt(*file, offset, bytes.first(bytes.size() / 2U));
                throw std::system_error(ENOSPC, std::generic_category(), "write commit group recovery scratch");
            }
            WriteAt(*file, offset, bytes);
        },
    };
}
void SyncFile(const Native& file, const std::filesystem::path& label) {
#ifdef _WIN32
    SyncOwnerFileHandle(file.get(), label);
#else
    SyncOwnerFileDescriptor(file.get(), label);
#endif
}
void SyncDirectory(const Native& directory, const std::filesystem::path& label) {
#ifdef _WIN32
    SyncOwnerDirectoryHandle(directory.get(), label);
#else
    SyncOwnerDirectoryDescriptor(directory.get(), label);
#endif
}
bool Publish(const Native& directory, const Native& source, const std::string& temporary, const std::string& leaf,
    const std::filesystem::path& label, bool replace = false, bool sync_source = true) {
#ifdef _WIN32
    (void)temporary;
    if (sync_source) SyncFile(source, label);
    struct Rename { BOOLEAN replace; HANDLE root; ULONG bytes; WCHAR name[1]; };
    const std::wstring wide(leaf.begin(), leaf.end());
    std::vector<std::uint8_t> storage(offsetof(Rename, name) + wide.size() * sizeof(WCHAR));
    auto* rename = reinterpret_cast<Rename*>(storage.data());
    rename->replace = replace ? TRUE : FALSE; rename->root = directory.get();
    rename->bytes = static_cast<ULONG>(wide.size() * sizeof(WCHAR));
    std::memcpy(rename->name, wide.data(), rename->bytes);
    IO_STATUS_BLOCK status{};
    const auto result = Api().set(source.get(), &status, rename, static_cast<ULONG>(storage.size()),
        static_cast<FILE_INFORMATION_CLASS>(10));
    if (result >= 0) return true;
    const auto error = GetWindowsRelativeOpenApi().error(result);
    if (error == ERROR_FILE_EXISTS || error == ERROR_ALREADY_EXISTS) return false;
    NativeError("publish relative owner object", error);
#else
    const auto named = OpenChild(directory, temporary, false, false, false, false, label);
    if (!SameObject(named.get(), source.get())) Damage("temporary native generation changed");
    if (sync_source) SyncFile(source, label);
    if (replace) {
        if (::renameat(directory.get(), temporary.c_str(), directory.get(), leaf.c_str()) == 0) return true;
        NativeError("replace private restored owner");
    }
#if defined(__APPLE__)
    if (::renameatx_np(directory.get(), temporary.c_str(), directory.get(), leaf.c_str(), RENAME_EXCL) == 0) return true;
    if (errno == EEXIST) return false;
    if (errno != ENOTSUP && errno != EINVAL && errno != ENOSYS) NativeError("publish relative owner object");
#elif defined(__linux__) && defined(SYS_renameat2)
    if (::syscall(SYS_renameat2, directory.get(), temporary.c_str(), directory.get(), leaf.c_str(), 1U) == 0) return true;
    if (errno == EEXIST) return false;
    if (errno != ENOTSUP && errno != EINVAL && errno != ENOSYS) NativeError("publish relative owner object");
#endif
    // Retain the private source link; unlink-after-identity-check is not atomic.
    if (::linkat(directory.get(), temporary.c_str(), directory.get(), leaf.c_str(), 0) == 0) return true;
    if (errno == EEXIST) return false;
    NativeError("link relative owner object");
#endif
}

// A markerless namespace may contain only unpublished private marker names.
void CheckUninitializedDirectory(const Native& directory) {
    const auto allowed = [](std::string_view name) {
        return name == "." || name == ".." || name.starts_with(".owner-marker-");
    };
#ifdef _WIN32
    alignas(8) std::array<std::uint8_t, 64U * 1024U> bytes{};
    bool first = true;
    for (;;) {
        if (!GetFileInformationByHandleEx(directory.get(), first ? FileIdBothDirectoryRestartInfo : FileIdBothDirectoryInfo,
                bytes.data(), static_cast<DWORD>(bytes.size()))) {
            const auto error = GetLastError();
            if (error == ERROR_NO_MORE_FILES) return;
            NativeError("enumerate pinned owner namespace", error);
        }
        first = false;
        std::size_t at = 0U;
        for (;;) {
            constexpr auto fixed = offsetof(FILE_ID_BOTH_DIR_INFO, FileName);
            if (at > bytes.size() - fixed) Damage("invalid native directory entry");
            const auto* entry = reinterpret_cast<const FILE_ID_BOTH_DIR_INFO*>(bytes.data() + at);
            const auto length = static_cast<std::size_t>(entry->FileNameLength);
            if (length % sizeof(WCHAR) != 0U || length > bytes.size() - at - fixed)
                Damage("invalid native directory name extent");
            std::string name;
            for (std::size_t i = 0U; i < length / sizeof(WCHAR); ++i) {
                if (entry->FileName[i] > 127U) Damage("foreign entry in markerless namespace");
                name.push_back(static_cast<char>(entry->FileName[i]));
            }
            if (!allowed(name)) Damage("foreign entry in markerless namespace");
            if (entry->NextEntryOffset == 0U) break;
            const auto next = static_cast<std::size_t>(entry->NextEntryOffset);
            if (next % 8U != 0U || next < fixed + length || next > bytes.size() - at - fixed)
                Damage("invalid native directory continuation");
            at += next;
        }
    }
#else
    const auto duplicate = ::fcntl(directory.get(), F_DUPFD_CLOEXEC, 0);
    if (duplicate < 0) NativeError("duplicate owner directory for enumeration");
    DIR* stream = ::fdopendir(duplicate);
    if (!stream) { const auto error = errno; (void)::close(duplicate); NativeError("enumerate owner directory", error); }
    struct CloseDirectory { void operator()(DIR* value) const noexcept { (void)::closedir(value); } };
    const std::unique_ptr<DIR, CloseDirectory> owned(stream);
    for (;;) {
        errno = 0;
        const auto* entry = ::readdir(stream);
        if (!entry) { if (errno != 0) NativeError("read owner directory"); return; }
        if (!allowed(entry->d_name)) Damage("foreign entry in markerless namespace");
    }
#endif
}

std::vector<std::uint8_t> ReadChecked(const Native& file, const CommitOwnerScope& scope,
    CommitOwnerObjectKind kind, const std::optional<CommitOwnerObjectRef>& reference = {},
    std::optional<std::uint64_t> maximum_generation = {}) {
    const auto extent = Extent(file);
    if ((kind == CommitOwnerObjectKind::kRoot && extent != kCommitOwnerRootBytes) ||
        (kind == CommitOwnerObjectKind::kPage &&
            (extent < kCommitOwnerEmptyPageBytes || extent > kMaxCommitOwnerPageBytes)) ||
        (reference && extent != reference->bytes)) Damage("object measured extent mismatch");
    std::array<std::uint8_t, kCommitOwnerHeaderBytes> header{}; ReadAt(file, 0U, header);
    const auto admitted = InspectCommitOwnerHeader(header, scope, kind, maximum_generation);
    if (admitted.bytes != extent) Damage("object declared extent mismatch");
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(extent));
    std::copy(header.begin(), header.end(), bytes.begin());
    ReadAt(file, header.size(), std::span(bytes).subspan(header.size()));
    if (Extent(file) != extent) Damage("object extent changed during read");
    if (reference && crypto::Sha256Of(bytes) != reference->sha256) Damage("object raw digest mismatch");
    return bytes;
}
// Journal and ID inventories keep their native encodings without an owner envelope.
std::vector<std::uint8_t> ReadAdmitted(const Native& file, const CommitOwnerScope& scope, const CommitOwnerObjectRef& reference,
    const std::optional<CommitJournalContext>& context = {}, std::optional<std::uint64_t> maximum_generation = {}) {
    if (reference.kind == CommitOwnerObjectKind::kRoot || reference.kind == CommitOwnerObjectKind::kPage)
        return ReadChecked(file, scope, reference.kind, reference, maximum_generation);
    const auto extent = Extent(file);
    if (extent != reference.bytes) Damage("object measured extent mismatch");
    std::vector<std::uint8_t> bytes;
    if (reference.kind == CommitOwnerObjectKind::kJournalInventory) {
        bytes.resize(kCommitJournalInventoryBytes);
        ReadAt(file, 0U, bytes);
    } else if (reference.kind == CommitOwnerObjectKind::kIdInventory && context) {
        std::array<std::uint8_t, kCommitIdInventoryHeaderBytes> header{}; ReadAt(file, 0U, header);
        const auto admitted = InspectCommitIdInventoryHeader(header, *context);
        if (admitted.record_bytes != extent) Damage("object declared extent mismatch");
        bytes.resize(static_cast<std::size_t>(extent));
        std::copy(header.begin(), header.end(), bytes.begin());
        ReadAt(file, header.size(), std::span(bytes).subspan(header.size()));
    } else {
        Damage("unsupported owner object kind or missing journal context");
    }
    if (Extent(file) != extent) Damage("object extent changed during read");
    if (crypto::Sha256Of(bytes) != reference.sha256) Damage("object raw digest mismatch");
    return bytes;
}
// Only the fixed generation-one INACTIVE bytes are admitted as a canonical root here.
void RequireExactRoot(const Native& file, std::span<const std::uint8_t> expected) {
    std::array<std::uint8_t, kCommitOwnerRootBytes> actual{};
    if (Extent(file) == actual.size()) ReadAt(file, 0U, actual);
    if (Extent(file) != actual.size() || !std::equal(actual.begin(), actual.end(), expected.begin(), expected.end()))
        Damage("canonical owner root is not the generation-one INACTIVE root");
}

template <typename Match, typename Visit>
void VisitNativeChildren(const Native& directory, const Match& match, const Visit& visit) {
#ifdef _WIN32
    alignas(8) std::array<std::uint8_t, 64U * 1024U> buffer{};
    bool first = true;
    for (;;) {
        if (!GetFileInformationByHandleEx(directory.get(), first ? FileIdBothDirectoryRestartInfo : FileIdBothDirectoryInfo,
                buffer.data(), static_cast<DWORD>(buffer.size()))) {
            const auto error = GetLastError();
            if (error == ERROR_NO_MORE_FILES) return;
            NativeError("enumerate pinned directory", error);
        }
        first = false;
        std::size_t at = 0U;
        for (;;) {
            constexpr auto fixed = offsetof(FILE_ID_BOTH_DIR_INFO, FileName);
            if (at > buffer.size() - fixed) Damage("invalid native directory entry");
            const auto* entry = reinterpret_cast<const FILE_ID_BOTH_DIR_INFO*>(buffer.data() + at);
            const auto length = static_cast<std::size_t>(entry->FileNameLength);
            if (length % sizeof(WCHAR) != 0U || length > buffer.size() - at - fixed)
                Damage("invalid native directory name extent");
            std::string name;
            for (std::size_t i = 0U; i < length / sizeof(WCHAR); ++i) {
                // Keep reserved ASCII prefixes and suffixes detectable even
                // when a non-ASCII interior makes the name noncanonical.
                const auto unit = entry->FileName[i];
                name.push_back(unit > 127U ? static_cast<char>(0x80U) : static_cast<char>(unit));
            }
            if (match(name))
                visit(name, (entry->FileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0U,
                    (entry->FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U);
            if (entry->NextEntryOffset == 0U) break;
            const auto next = static_cast<std::size_t>(entry->NextEntryOffset);
            if (next % 8U != 0U || next < fixed + length || next > buffer.size() - at - fixed)
                Damage("invalid native directory continuation");
            at += next;
        }
    }
#else
    const auto fd = ::openat(directory.get(), ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) NativeError("open pinned directory for enumeration");
    auto* stream = ::fdopendir(fd);
    if (!stream) { const auto error = errno; (void)::close(fd); NativeError("enumerate pinned directory", error); }
    struct CloseDirectory { void operator()(DIR* value) const noexcept { (void)::closedir(value); } };
    const std::unique_ptr<DIR, CloseDirectory> owned(stream);
    for (;;) {
        errno = 0;
        const auto* entry = ::readdir(stream);
        if (!entry) { if (errno != 0) NativeError("read pinned directory"); return; }
        const std::string name(entry->d_name);
        if (!match(name)) continue;
        struct stat status{};
        if (::fstatat(directory.get(), name.c_str(), &status, AT_SYMLINK_NOFOLLOW) != 0)
            NativeError("inspect pinned directory entry");
        visit(name, S_ISDIR(status.st_mode), S_ISLNK(status.st_mode));
    }
#endif
}

std::vector<std::string> ManagedTableNames(const Native& tables, bool discovering_groups = false) {
    constexpr std::string_view parked_prefix = ".chunkdb.swap.";
    std::vector<std::string> names;
    VisitNativeChildren(tables, [&](std::string_view name) {
        return IsTableDirectoryName(name) || (discovering_groups && name.starts_with(parked_prefix));
    }, [&](const std::string& name, bool directory, bool redirected) {
        if (name.starts_with(parked_prefix)) Damage("parked table needs metadata recovery before live WAL discovery");
        if (redirected) Damage("redirected managed table directory");
        if (directory) names.push_back(name);
    });
    std::sort(names.begin(), names.end());
    if (std::adjacent_find(names.begin(), names.end()) != names.end()) Damage("catalog inventory changed during enumeration");
    return names;
}

void RequireNoPendingMetadataAt(const Native& directory, const std::filesystem::path& label) {
    for (const auto* name : {"chunkdb.bootstrap.pending", "chunkdb.feature.pending", "chunkdb.migration.pending",
            ".chunkdb.restore.incomplete", ".chunkdb.backup.incomplete", kNativeWalConversionFileName.data()}) {
        const auto pending = OpenChild(directory, name, false, false, false, true, label / name);
        if (pending) Damage("pending metadata requires completed writer recovery");
    }
}

std::optional<std::vector<std::uint8_t>> ReadManifestAt(const Native& directory, const std::filesystem::path& label,
    bool catalog) {
    const auto name = std::string(catalog ? kDataDirManifestFileName : kStoreManifestFileName);
    const auto file = OpenChild(directory, name, false, false, false, true, label / name);
    if (!file) return {};
    const auto extent = Extent(file);
    const auto maximum = catalog ? kDataDirManifestMaxSize : kStoreManifestMaxSize;
    if (extent > maximum) Damage("manifest extent exceeds its format ceiling");
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(extent));
    ReadAt(file, 0U, bytes);
    if (Extent(file) != extent) Damage("manifest extent changed during admission");
    return bytes;
}

// Expose the measured file or a bounded prefix through its pinned native open.
class NativeFileInput final : public std::streambuf {
  public:
    NativeFileInput(const Native& file, std::uint64_t extent) : file_(file), extent_(extent) {}

  protected:
    std::streamsize xsgetn(char* output, std::streamsize count) override {
        if (count < 0 || static_cast<std::uint64_t>(count) > extent_ - offset_) return 0;
        auto bytes = std::span(reinterpret_cast<std::uint8_t*>(output), static_cast<std::size_t>(count));
        ReadAt(file_, offset_, bytes);
        offset_ += bytes.size();
        return count;
    }

    pos_type seekoff(off_type offset, std::ios_base::seekdir direction, std::ios_base::openmode mode) override {
        if (direction == std::ios_base::cur && offset == 0 && mode == std::ios_base::in &&
            offset_ <= static_cast<std::uint64_t>(std::numeric_limits<off_type>::max()))
            return pos_type(static_cast<off_type>(offset_));
        if (direction != std::ios_base::beg || mode != std::ios_base::in ||
            offset < 0 || static_cast<std::uint64_t>(offset) > extent_) return pos_type(off_type(-1));
        offset_ = static_cast<std::uint64_t>(offset);
        return pos_type(offset);
    }

    pos_type seekpos(pos_type offset, std::ios_base::openmode mode) override {
        return seekoff(static_cast<off_type>(offset), std::ios_base::beg, mode);
    }

  private:
    const Native& file_;
    std::uint64_t extent_ = 0U;
    std::uint64_t offset_ = 0U;
};

void RequireChildBinding(const Native& parent, const Native& opened, const std::string& name, bool directory,
    const std::filesystem::path& label) {
    const auto current = OpenChild(parent, name, directory, false, false, false, label, true, true);
    if (!SameObject(opened.get(), current.get())) Damage("path generation changed during recovery admission");
}

void HashNativeThrough(const Native& file, std::uint64_t& at, std::uint64_t end, crypto::Sha256& hash) {
    if (end > std::numeric_limits<std::uint64_t>::max() / 8U) Damage("owner artifact exceeds SHA-256 message limit");
    std::array<std::uint8_t, 64U * 1024U> block;
    while (at < end) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(block.size(), end - at));
        const auto bytes = std::span(block).first(count);
        ReadAt(file, at, bytes);
        hash.Update(bytes);
        at += count;
    }
}

[[nodiscard]] crypto::Sha256Digest HashNativePrefix(const Native& file, std::uint64_t bytes) {
    crypto::Sha256 hash;
    std::uint64_t at = 0U;
    HashNativeThrough(file, at, bytes, hash);
    return hash.Finish();
}

[[nodiscard]] crypto::Sha256Digest HashNativeBytes(const Native& file, std::uint64_t extent) {
    const auto digest = HashNativePrefix(file, extent);
    if (Extent(file) != extent) Damage("owner artifact extent changed during binding");
    return digest;
}

void RequireProofBytes(const Native& file, std::uint64_t measured, std::uint64_t bytes, const crypto::Sha256Digest& expected) {
    if (Extent(file) != measured) Damage("native proof extent changed during admission");
    if (HashNativePrefix(file, bytes) != expected) Damage("native proof bytes changed during admission");
    if (Extent(file) != measured) Damage("native proof extent changed during admission");
}

bool HasWalSuffix(std::string_view name) {
    if (name.size() < 4U) return false;
    const auto suffix = name.substr(name.size() - 4U);
    return suffix[0] == '.' && (suffix[1] == 'w' || suffix[1] == 'W') &&
        (suffix[2] == 'a' || suffix[2] == 'A') && (suffix[3] == 'l' || suffix[3] == 'L');
}

// Stream native bindings into one in-memory witness. Revalidation follows
// the same native enumeration and needs no per-WAL memory or retained handles.
class NativeArtifactBindings {
  public:
    void Directory(std::string_view name, const Native& directory) {
        hash_.Update("directory");
        Number(name.size());
        hash_.Update(name);
#ifdef _WIN32
        const auto id = ReadCommitOwnerNativeIdentity(directory.get());
        Number(id.volume);
        hash_.Update(id.file);
#else
        const auto info = Stat(directory);
        Number(static_cast<std::uint64_t>(info.st_dev));
        Number(static_cast<std::uint64_t>(info.st_ino));
#endif
    }

    void Manifest(std::span<const std::uint8_t> bytes) {
        hash_.Update("manifest");
        Number(bytes.size());
        hash_.Update(bytes);
    }

    std::uint64_t File(std::string_view kind, std::string_view name, const Native& file) {
        hash_.Update(kind);
        Number(name.size());
        hash_.Update(name);
#ifdef _WIN32
        const auto id = ReadCommitOwnerNativeIdentity(file.get());
        FILE_BASIC_INFO info{};
        if (!GetFileInformationByHandleEx(file.get(), FileBasicInfo, &info, sizeof(info)))
            NativeError("read owner artifact native timestamps");
        Number(id.volume);
        hash_.Update(id.file);
        Number(static_cast<std::uint64_t>(info.CreationTime.QuadPart));
        Number(static_cast<std::uint64_t>(info.LastWriteTime.QuadPart));
        const auto extent = Extent(file);
#else
        const auto info = Stat(file);
        if (info.st_size < 0) Damage("negative owner artifact extent");
        Number(static_cast<std::uint64_t>(info.st_dev));
        Number(static_cast<std::uint64_t>(info.st_ino));
#if defined(__APPLE__)
        const auto changed = info.st_ctimespec;
#else
        const auto changed = info.st_ctim;
#endif
        Number(static_cast<std::uint64_t>(changed.tv_sec));
        Number(static_cast<std::uint64_t>(changed.tv_nsec));
        const auto extent = static_cast<std::uint64_t>(info.st_size);
#endif
        Number(extent);
        return extent;
    }

    void FileBytes(const Native& file, std::uint64_t extent, std::uint64_t complete = 0U,
        const crypto::Sha256Digest* scanned = nullptr, const crypto::Sha256Digest* before_scan = nullptr) {
        crypto::Sha256 content;
        std::uint64_t at = 0U;
        if (scanned) {
            if (complete > extent) Damage("scanned prefix exceeds owner artifact extent");
            HashNativeThrough(file, at, complete, content);
            auto prefix = content;
            if (prefix.Finish() != *scanned) Damage("owner artifact bytes changed during scan");
        }
        HashNativeThrough(file, at, extent, content);
        if (Extent(file) != extent) Damage("owner artifact extent changed during binding");
        const auto digest = content.Finish();
        if (before_scan && digest != *before_scan) Damage("owner artifact bytes changed during scan");
        hash_.Update(digest);
    }

    [[nodiscard]] crypto::Sha256Digest Finish() { return hash_.Finish(); }

  private:
#ifndef _WIN32
    static struct stat Stat(const Native& file) {
        struct stat info{};
        if (::fstat(file.get(), &info) != 0) NativeError("read native owner artifact binding");
        return info;
    }
#endif
    void Number(std::uint64_t value) {
        std::array<std::uint8_t, 8U> bytes{};
        for (std::size_t i = 0U; i < bytes.size(); ++i) bytes[i] = static_cast<std::uint8_t>(value >> (8U * i));
        hash_.Update(bytes);
    }
    crypto::Sha256 hash_;
};

void RequireNoRecoveryTxnIntents(const Native& intents) {
    if (!intents) return;
    VisitNativeChildren(intents, [](std::string_view name) {
        return IsTxnIntentArtifactName(name) && name.find(".tmp.") == std::string_view::npos;
    }, [](const std::string&, bool, bool) { Damage("transaction intent needs recovery before group WAL admission"); });
}

template <typename Visit>
crypto::Sha256Digest VisitFeedWalNames(const Native& archive, const Visit& visit) {
    NativeArtifactBindings bindings;
    bindings.Directory("feed archive", archive);
    VisitNativeChildren(archive, HasWalSuffix, [&](const std::string& name, bool directory, bool redirected) {
        const std::array flags{static_cast<std::uint8_t>(directory), static_cast<std::uint8_t>(redirected)};
        bindings.Manifest(std::span(reinterpret_cast<const std::uint8_t*>(name.data()), name.size()));
        bindings.Manifest(flags);
        visit(name, directory, redirected);
    });
    return bindings.Finish();
}

}  // namespace

// Only named artifacts used by the joined proofs enter this private index.
// Relative names come from the native layout and checked table names.
class CommitOwnerProofBindings {
  public:
    explicit CommitOwnerProofBindings(const std::filesystem::path& root)
        : root_(root), scratch_(MakeRecoveryScratch()), records_(scratch_), files_(records_) {}

    void Add(const std::filesystem::path& path, const Native& file, std::uint64_t extent,
        std::uint64_t bytes, const crypto::Sha256Digest& digest) {
        Index::Value value{};
        if (file) {
            value[0] = kFile;
            group_scratch::Store(value, kExtent, extent);
            group_scratch::Store(value, kPrefixBytes, bytes);
            const auto identity = Identity(file, extent);
            std::copy(identity.begin(), identity.end(), value.begin() + kIdentity);
            std::copy(digest.begin(), digest.end(), value.begin() + kDigest);
        }
        Put(path, value);
    }

    void RequireNoTxnIntents(const std::filesystem::path& path) {
        Index::Value value{};
        value[0] = kNoTxnIntents;
        Put(path, value);
    }

    void AddFeedWalNames(const std::filesystem::path& path, const crypto::Sha256Digest& digest) {
        Index::Value value{};
        value[0] = kFeedWalNames;
        std::copy(digest.begin(), digest.end(), value.begin() + kDigest);
        Put(path, value);
    }

    void RequireNoFeedArchive(const std::filesystem::path& path) {
        Index::Value value{};
        value[0] = kNoFeedArchive;
        Put(path, value);
    }

    void Validate(const Native& root) const {
        files_.VisitLeaves([&](const Index::Key&, const Index::Value& expected) {
            const auto start = expected.begin() + kName;
            const std::string name(start, std::find(start, expected.end(), 0U));
            const std::filesystem::path relative(name);
            if (expected[0] == kNoTxnIntents) {
                RequireNoRecoveryTxnIntents(OpenRelative(root, relative, true));
                return;
            }
            if (expected[0] == kNoFeedArchive) {
                if (OpenRelative(root, relative, true)) Damage("native recovery feed archive appeared");
                return;
            }
            if (expected[0] == kFeedWalNames) {
                const auto archive = OpenRelative(root, relative, true);
                if (!archive) Damage("native recovery feed archive binding changed");
                const auto digest = VisitFeedWalNames(archive, [](const auto&, bool, bool) {});
                if (!std::equal(digest.begin(), digest.end(), expected.begin() + kDigest))
                    Damage("native recovery feed archive binding changed");
                return;
            }
            const auto file = OpenRelative(root, relative);
            if (static_cast<bool>(file) != (expected[0] == kFile))
                Damage("native recovery proof binding changed");
            if (!file) return;
            const auto extent = group_scratch::Load<std::uint64_t>(expected, kExtent);
            const auto bytes = group_scratch::Load<std::uint64_t>(expected, kPrefixBytes);
            const auto current = Identity(file, extent);
            if (!std::equal(current.begin(), current.end(), expected.begin() + kIdentity))
                Damage("native recovery proof binding changed");
            const auto digest = HashNativePrefix(file, bytes);
            if (!std::equal(digest.begin(), digest.end(), expected.begin() + kDigest) || Identity(file, extent) != current)
                Damage("native recovery proof binding changed");
        });
    }

  private:
    static constexpr std::uint8_t kFile = 1U;
    static constexpr std::uint8_t kNoTxnIntents = 2U;
    static constexpr std::uint8_t kFeedWalNames = 3U;
    static constexpr std::uint8_t kNoFeedArchive = 4U;
    static constexpr std::size_t kExtent = 1U;
    static constexpr std::size_t kPrefixBytes = kExtent + sizeof(std::uint64_t);
    static constexpr std::size_t kIdentity = kPrefixBytes + sizeof(std::uint64_t);
    static constexpr std::size_t kDigest = kIdentity + crypto::Sha256Digest{}.size();
    static constexpr std::size_t kName = kDigest + crypto::Sha256Digest{}.size();
    // Managed table labels, signed coordinate stems and digest names all
    // have bounded native encodings. The user-selected root is excluded.
    static constexpr std::size_t kNameBytes = 384U;
    using Index = group_scratch::Index<crypto::Sha256Digest{}.size(), kName + kNameBytes>;

    void Put(const std::filesystem::path& path, Index::Value& value) {
        const auto name = path.lexically_relative(root_).generic_string();
        if (name.empty() || name.size() >= kNameBytes) Damage("invalid native recovery proof path");
        const auto key = crypto::Sha256Of(std::span(reinterpret_cast<const std::uint8_t*>(name.data()), name.size()));
        std::copy(name.begin(), name.end(), value.begin() + kName);
        if (const auto previous = files_.Find(key)) {
            if (*previous != value) Damage("native recovery proof binding changed");
        } else {
            files_.Put(key, value);
        }
    }

    static crypto::Sha256Digest Identity(const Native& file, std::uint64_t extent) {
        NativeArtifactBindings identity;
        if (identity.File("proof", "", file) != extent) Damage("native recovery proof binding changed");
        return identity.Finish();
    }

    Native OpenRelative(const Native& root, const std::filesystem::path& relative, bool directory_leaf = false) const {
        Native current;
        const Native* parent = &root;
        auto label = root_;
        for (auto part = relative.begin(); part != relative.end(); ++part) {
            const auto name = part->string();
            if (name.empty() || name == "." || name == "..") Damage("invalid native recovery proof component");
            label /= *part;
            const bool directory = directory_leaf || std::next(part) != relative.end();
            auto child = OpenChild(*parent, name, directory, false, false, true, label);
            if (!child) return {};
            RequireChildBinding(*parent, child, name, directory, label);
            current = std::move(child);
            parent = &current;
        }
        return current;
    }

    std::filesystem::path root_;
    CommitGroupScratchIo scratch_;
    group_scratch::Records records_;
    Index files_;
};

namespace {
void BindProof(CommitOwnerProofBindings* bindings, const std::filesystem::path& path,
    const Native& file, std::uint64_t extent = 0U, std::uint64_t bytes = 0U,
    const crypto::Sha256Digest& digest = {}) {
    if (bindings) bindings->Add(path, file, extent, bytes, digest);
}

void ScanTableWals(const Native& table, const std::filesystem::path& table_label, const StoreManifest& manifest,
    NativeArtifactBindings& bindings,
    const CommitGroupWalFrameVisitor& visit_frame, const CommitGroupLiveWalVisitor& visit_wal,
    const CommitGroupLiveBoundaryVisitor& visit_boundary) {
    const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    std::optional<CommitGroupWalSchema> schema;
    if (visit_frame) schema.emplace(geometry);
    VisitNativeChildren(table, [](std::string_view name) {
        return name.starts_with("L_") || name.starts_with("l_") ||
            ((name.starts_with("C_") || name.starts_with("c_")) && HasWalSuffix(name));
    }, [&](const std::string& name, bool directory, bool redirected) {
        if (HasWalSuffix(name) && (name.starts_with("C_") || name.starts_with("c_")))
            Damage("live WAL is outside its large-chunk directory");
        LargeChunkCoord large{};
        if (!ParseLargeChunkName(name, geometry.dims(), &large)) Damage("noncanonical large-chunk directory name");
        if (!directory || redirected) Damage("large-chunk entry is not a plain directory");
        const auto label = table_label / name;
        const auto chunk_dir = OpenChild(table, name, true, false, false, false, label);
        bindings.Directory(name, chunk_dir);
        VisitNativeChildren(chunk_dir, HasWalSuffix, [&](const std::string& wal, bool wal_directory, bool wal_redirected) {
            ChunkCoord coord{};
            if (!wal.ends_with(".wal") || !ParseChunkFileStem(std::string_view(wal).substr(0U, wal.size() - 4U),
                    geometry.dims(), &coord)) Damage("noncanonical live WAL name");
            if (geometry.ChunkToLarge(coord) != large) Damage("live WAL is in the wrong large-chunk directory");
            if (wal_directory || wal_redirected) Damage("live WAL is not a plain file");
            const auto wal_label = label / wal;
            const auto file = OpenChild(chunk_dir, wal, false, false, false, false, wal_label);
            const auto extent = bindings.File("wal", wal, file);
            CommitGroupWalScan scan;
            std::optional<crypto::Sha256Digest> before_scan;
            if (schema) {
                // The scanner's complete-prefix digest omits the bytes used to classify a tail.
                before_scan = HashNativeBytes(file, extent);
                NativeFileInput buffer(file, extent);
                std::istream input(&buffer);
                input.exceptions(std::ios_base::badbit);
                const CommitOwnerCoverageKey key{manifest.store_id, geometry.dims(), coord};
                CommitGroupWalBoundaryVisitor boundary;
                if (visit_boundary) boundary = [&](auto offset, const auto& hash) { visit_boundary(key, offset, hash); };
                scan = ScanCommitGroupWal(input, extent, *schema, coord, manifest.store_id, manifest.features, visit_frame, {}, boundary);
            }
            RequireChildBinding(chunk_dir, file, wal, false, wal_label);
            if (Extent(file) != extent) Damage("live WAL extent changed during discovery");
            if (schema) visit_wal({manifest.store_id, coord, geometry.dims(), extent, scan});
            bindings.FileBytes(file, extent, scan.complete_bytes, schema ? &scan.complete_sha256 : nullptr,
                before_scan ? &*before_scan : nullptr);
        });
        RequireChildBinding(table, chunk_dir, name, true, label);
    });
}

struct CommittedCoordinateEvidence {
    IndexInventoryHeader inventory{};
    std::uint64_t bytes = 0U;
    crypto::Sha256Digest sha256{};
    std::optional<ChunkIndexRecord> boundary{};
};

CommittedCoordinateEvidence ReadCommittedCoordinateEvidence(const Native& table, const std::filesystem::path& label,
    const Native& large, const std::filesystem::path& large_path, const Geometry& geometry, const CommitOwnerCoverageKey& key,
    CommitOwnerProofBindings* bindings = nullptr) {
    const auto name = std::string(kChunkIndexFileName);
    const auto inventory_path = label / name;
    const auto inventory = OpenChild(table, name, false, false, false, true, inventory_path);
    if (!inventory) Damage("missing rollback coordinate inventory");
    const auto inventory_bytes = Extent(inventory);
    const auto inventory_digest = HashNativeBytes(inventory, inventory_bytes);
    const auto large_coord = geometry.ChunkToLarge(key.coord);
    std::optional<IndexInventoryEntry> shard;
    NativeFileInput inventory_buffer(inventory, inventory_bytes);
    std::istream inventory_input(&inventory_buffer);
    inventory_input.exceptions(std::ios_base::badbit);
    const auto header = ReadIndexInventory(inventory_input, inventory_bytes, geometry, key.table_epoch,
        [&](const IndexInventoryEntry& entry) { if (entry.coord == large_coord) shard = entry; });
    if (header.compaction_pending) Damage("pending coordinate compaction needs recovery before rollback proof admission");

    std::optional<ChunkIndexRecord> boundary;
    if (shard) {
        if (!large) Damage("missing rollback coordinate log directory");
        const auto log_path = large_path / name;
        const auto log = OpenChild(large, name, false, false, false, true, log_path);
        if (!log) Damage("missing rollback coordinate log");
        const auto log_bytes = Extent(log);
        const auto cut = shard->committed_bytes;
        if (log_bytes < cut) Damage("rollback coordinate log is shorter than its committed boundary");
        const auto log_digest = HashNativePrefix(log, cut);
        NativeFileInput buffer(log, cut);
        std::istream input(&buffer);
        input.exceptions(std::ios_base::badbit);
        boundary = ReadChunkIndexEmptyBoundary(input, cut, geometry, key.table_epoch, key.coord);
        if (boundary && boundary->kind == ChunkIndexKind::kForget && boundary->revision > header.retained_deletion_floor)
            Damage("rollback coordinate forget record exceeds the retained deletion floor");
        RequireChildBinding(large, log, name, false, log_path);
        RequireProofBytes(log, log_bytes, cut, log_digest);
        BindProof(bindings, log_path, log, log_bytes, cut, log_digest);
    }
    RequireChildBinding(table, inventory, name, false, inventory_path);
    RequireProofBytes(inventory, inventory_bytes, inventory_bytes, inventory_digest);
    BindProof(bindings, inventory_path, inventory, inventory_bytes, inventory_bytes, inventory_digest);
    return {header, inventory_bytes, inventory_digest, boundary};
}

std::optional<ChunkIndexRecord> ReadCommittedEmptyBoundary(const Native& table, const std::filesystem::path& label,
    const Native& large, const std::filesystem::path& large_path, const Geometry& geometry, const CommitOwnerCoverageKey& key,
    CommitOwnerProofBindings* bindings = nullptr) {
    return ReadCommittedCoordinateEvidence(table, label, large, large_path, geometry, key, bindings).boundary;
}

[[nodiscard]] ChunkStateImage ReadImageProof(const Native& image, const std::filesystem::path& path, const Geometry& geometry,
    const CommitOwnerCoverageKey& key, FeatureFlags features, const CommitOwnerImageBase& expected, std::string_view purpose,
    const std::function<void(std::span<const std::uint8_t>)>& inspect = {}) {
    if (!image) Damage("missing " + std::string(purpose));
    const auto bytes = Extent(image);
    if (bytes != expected.image.bytes) Damage(std::string(purpose) + " extent differs");
    NativeFileInput buffer(image, bytes);
    std::istream input(&buffer);
    input.exceptions(std::ios_base::badbit);
    const auto raw = ReadChunkImageStream(input, bytes, path, geometry, key.coord, key.table_epoch, features);
    if (crypto::Sha256Of(raw) != expected.image.sha256) Damage(std::string(purpose) + " digest differs");
    if (inspect) inspect(raw);
    auto checked = ParseChunkImage(raw, geometry, key.coord, key.table_epoch, features);
    if (CommitOwnerIdentity{checked.revision, checked.commit_time_ms, checked.schema_version} != expected.identity)
        Damage(std::string(purpose) + " producing identity differs");
    return checked;
}

ChunkState TakeImageState(ChunkStateImage& image) {
    return {.version = image.revision, .payload = std::move(image.payload), .presence_bitmap = std::move(image.presence_bitmap),
        .vars = std::move(image.vars), .written = true, .commit_time_ms = image.commit_time_ms,
        .chunk_columns = std::move(image.chunk_columns)};
}

ChunkState EmptyWalBase(const Geometry& geometry, const ChunkIndexRecord& record) {
    ChunkState state;
    std::uint64_t schema = 0U;
    (void)ApplyRetainedEmptyBase(geometry, record, state.version, state.commit_time_ms, schema,
        state.payload, state.presence_bitmap, state.vars, state.chunk_columns);
    state.written = true;
    return state;
}

CommitGroupRecoveryNativeProofs CheckRollbackProofs(const Native& table, const std::filesystem::path& label,
    const StoreManifest& manifest, const Geometry& geometry, const CommitGroupMember& member,
    const CommitGroupWalFrameVisitor& require_group = {}, const CommitGroupWalBoundaryVisitor& visit_boundary = {},
    CommitOwnerProofBindings* bindings = nullptr) {
    const auto image_path = ChunkDataPath(label, geometry, member.coord);
    const auto large_path = image_path.parent_path();
    const auto large_name = large_path.filename().string();
    const auto large = OpenChild(table, large_name, true, false, false, true, large_path);
    const auto image_name = image_path.filename().string();
    const auto wal_path = ChunkWalPath(label, geometry, member.coord);
    const auto wal_name = wal_path.filename().string();
    const auto& base = member.rollback_base;
    const auto& certificate = member.certified_prefix;
    CommitGroupRecoveryNativeProofs proofs{.rollback_anchor = base};
    const CommitOwnerCoverageKey key{member.table_epoch, member.dims, member.coord};
    ChunkState state;
    std::optional<ChunkIndexRecord> boundary;

    Native image;
    if (large) image = OpenChild(large, image_name, false, false, false, true, image_path);
    if (base.kind == CommitRollbackBaseKind::kImage) {
        auto checked = ReadImageProof(image, image_path, geometry, key, manifest.features,
            {{base.revision, base.commit_time_ms, base.schema_version},
                {CommitOwnerNativeKind::kImage, base.image_bytes, base.image_sha256}}, "rollback image anchor");
        boundary = ReadCommittedEmptyBoundary(table, label, large, large_path, geometry, key, bindings);
        if (boundary && ApplyRetainedEmptyBase(geometry, *boundary, checked.revision, checked.commit_time_ms,
                checked.schema_version, checked.payload, checked.presence_bitmap, checked.vars, checked.chunk_columns))
            Damage("rollback image anchor is superseded by the committed empty boundary");
        if (require_group) state = TakeImageState(checked);
    } else {
        if (image) Damage("empty rollback anchor conflicts with a canonical image");
        boundary = ReadCommittedEmptyBoundary(table, label, large, large_path, geometry, key, bindings);
        if (base.kind == CommitRollbackBaseKind::kNeverWritten) {
            if (boundary) Damage("never-written rollback anchor conflicts with a committed empty boundary");
        } else {
            if (!boundary || boundary->kind != ChunkIndexKind::kDeleted)
                Damage("missing committed retained-empty rollback anchor");
            if (boundary->revision != base.revision || boundary->commit_time_ms != base.commit_time_ms ||
                boundary->schema_version != base.schema_version)
                Damage("retained-empty rollback anchor producing identity differs");
            if (require_group) state = EmptyWalBase(geometry, *boundary);
        }
    }

    Native wal;
    std::uint64_t wal_bytes = 0U;
    if (certificate.bytes != 0U || require_group) {
        const char* missing = require_group ? "missing recovery member WAL" : "missing certified pre-group WAL";
        if (!large) Damage(missing);
        wal = OpenChild(large, wal_name, false, false, false, true, wal_path);
        if (!wal) Damage(missing);
        wal_bytes = Extent(wal);
        if (wal_bytes < certificate.bytes) Damage("WAL is shorter than its certified pre-group prefix");
    }

    std::uint64_t checked_wal_bytes = certificate.bytes;
    auto checked_wal_sha256 = certificate.sha256;
    if (require_group) {
        checked_wal_bytes = member.frame_offset + member.frame_bytes;
        if (wal_bytes < checked_wal_bytes) Damage("recovery member WAL is shorter than its exact frame end");
        NativeFileInput buffer(wal, checked_wal_bytes);
        std::istream input(&buffer);
        input.exceptions(std::ios_base::badbit);
        const auto replay = ReplayWalPrefixForEvidence(input, checked_wal_bytes, geometry, member.coord, member.table_epoch,
            manifest.features, std::move(state), base.schema_version, require_group, certificate, visit_boundary);
        if (CommitOwnerIdentity{replay.revision, replay.commit_time_ms, replay.schema_version} !=
            CommitOwnerIdentity{member.revision, member.commit_time_ms, member.schema_version})
            Damage("replayed recovery member producing identity differs");
        checked_wal_sha256 = replay.sha256;
    } else if (certificate.bytes != 0U) {
        NativeFileInput buffer(wal, certificate.bytes);
        std::istream input(&buffer);
        input.exceptions(std::ios_base::badbit);
        const auto scan = ScanCommitGroupWal(input, certificate.bytes, geometry, member.coord, member.table_epoch,
            manifest.features, [](const CommitGroupWalFrame&) {});
        if (scan.end != CommitGroupWalEnd::kComplete || scan.complete_bytes != certificate.bytes)
            Damage("certified pre-group WAL prefix ends outside a complete boundary");
        if (scan.complete_sha256 != certificate.sha256) Damage("certified pre-group WAL prefix digest differs");
    }
    if (certificate.bytes != 0U) proofs.wal_prefix = certificate;

    if (image) {
        RequireChildBinding(large, image, image_name, false, image_path);
        RequireProofBytes(image, base.image_bytes, base.image_bytes, base.image_sha256);
    } else if (large && OpenChild(large, image_name, false, false, false, true, image_path)) {
        Damage("canonical image appeared during empty rollback proof admission");
    }
    BindProof(bindings, image_path, image, base.image_bytes, base.image_bytes, base.image_sha256);
    if (wal) {
        RequireChildBinding(large, wal, wal_name, false, wal_path);
        RequireProofBytes(wal, wal_bytes, checked_wal_bytes, checked_wal_sha256);
    }
    if (require_group) {
        const auto current = ReadCommittedEmptyBoundary(table, label, large, large_path, geometry, key);
        if (current.has_value() != boundary.has_value() || (current && boundary &&
                (current->kind != boundary->kind || current->revision != boundary->revision ||
                 current->commit_time_ms != boundary->commit_time_ms || current->schema_version != boundary->schema_version)))
            Damage("rollback empty boundary changed during recovery member replay");
    }
    if (large) RequireChildBinding(table, large, large_name, true, large_path);
    else if (OpenChild(table, large_name, true, false, false, true, large_path))
        Damage("large-chunk path appeared during empty rollback proof admission");
    return proofs;
}

[[nodiscard]] ChunkIndexRecord ReadOwnedRetainedDeletion(const Geometry& geometry, const CommitOwnerCoverageKey& key,
    const CommitOwnerRetainedProof& source) {
    // The capsule owns its historical copy independently of the live index.
    const auto large = geometry.ChunkToLarge(key.coord);
    const auto coord_bytes = 8U * geometry.dims();
    (void)ParseChunkIndexHeader(std::span(source.log_header).first(28U + coord_bytes), geometry, key.table_epoch, large);
    const auto record = ParseChunkIndexRecord(std::span(source.record).first(36U + coord_bytes), geometry, large);
    if (record.kind != ChunkIndexKind::kDeleted || record.coord != key.coord)
        Damage("owned retained record differs from the producing identity");
    if (record.schema_version > geometry.layout().schema().version)
        Damage("owned retained record schema is newer than the table");
    (void)geometry.LayoutAt(record.schema_version);
    if (geometry.has_chunk_column_history()) (void)geometry.ChunkColumnsLayoutAt(record.schema_version);
    return record;
}

void RequireNoRecoveryWalIntents(const Native& table, const std::filesystem::path& label,
    const Geometry& geometry, const ChunkCoord& coord, CommitOwnerProofBindings* bindings = nullptr) {
    const auto intent_path = ConditionalIntentPath(label, geometry, coord);
    const auto directory = intent_path.parent_path();
    const auto leaf = directory.filename().string();
    const auto intents = OpenChild(table, leaf, true, false, false, true, directory);
    if (bindings) bindings->RequireNoTxnIntents(directory);
    BindProof(bindings, intent_path, Native{});
    if (!intents) return;
    if (OpenChild(intents, intent_path.filename().string(), false, false, false, true, intent_path, true))
        Damage("conditional intent needs recovery before group WAL admission");
    // A selected transaction intent may own a cut for this coordinate.
    RequireNoRecoveryTxnIntents(intents);
    RequireChildBinding(table, intents, leaf, true, directory);
}

bool CheckObservationWal(const Native& table, const std::filesystem::path& label, const StoreManifest& manifest,
    const Geometry& geometry, const CommitOwnerCoverageKey& key, const CommitOwnerIdentity& expected,
    const CommitOwnerObservationWal& source, const CommitGroupWalFrameVisitor& require_group, CommitOwnerProofBindings* bindings,
    bool admit_short_wal) {
    RequireNoRecoveryWalIntents(table, label, geometry, key.coord, bindings);
    const auto wal_path = ChunkWalPath(label, geometry, key.coord);
    const auto directory = wal_path.parent_path();
    const auto large_name = directory.filename().string();
    const auto large = OpenChild(table, large_name, true, false, false, true, directory);
    const auto wal_name = wal_path.filename().string();
    const auto wal = large ? OpenChild(large, wal_name, false, false, false, true, wal_path) : Native{};
    const auto measured = wal ? Extent(wal) : 0U;
    const bool complete = measured >= source.prefix.bytes;
    if (!admit_short_wal && !complete) {
        if (!wal) Damage("missing observation WAL");
        Damage("observation WAL is shorter than its prefix");
    }

    const auto image_path = ChunkDataPath(label, geometry, key.coord);
    const auto image_name = image_path.filename().string();
    const auto image = large ? OpenChild(large, image_name, false, false, false, true, image_path) : Native{};
    const auto* image_base = std::get_if<CommitOwnerImageBase>(&source.base);
    ChunkState state;
    std::uint64_t schema = 0U;
    if (image_base) {
        auto base = ReadImageProof(image, image_path, geometry, key, manifest.features, *image_base, "observation WAL base image");
        schema = base.schema_version;
        state = TakeImageState(base);
    } else {
        if (image) Damage("empty observation WAL base conflicts with a canonical image");
        if (const auto* retained = std::get_if<CommitOwnerRetainedProof>(&source.base)) {
            const auto record = ReadOwnedRetainedDeletion(geometry, key, *retained);
            schema = record.schema_version;
            state = EmptyWalBase(geometry, record);
        }
    }

    if (complete) {
        NativeFileInput buffer(wal, source.prefix.bytes);
        std::istream input(&buffer);
        input.exceptions(std::ios_base::badbit);
        const auto replay = ReplayWalPrefixForEvidence(input, source.prefix.bytes, geometry, key.coord,
            key.table_epoch, manifest.features, std::move(state), schema, require_group);
        if (replay.sha256 != source.prefix.sha256) Damage("observation WAL prefix digest differs");
        if (CommitOwnerIdentity{replay.revision, replay.commit_time_ms, replay.schema_version} != expected)
            Damage("observation WAL producing identity differs");
        RequireProofBytes(wal, measured, source.prefix.bytes, source.prefix.sha256);
    } else if (wal) {
        // Validate the surviving bytes, including framing around any torn
        // record, before classifying the unavailable suffix as loss.
        const auto digest = HashNativeBytes(wal, measured);
        NativeFileInput buffer(wal, measured);
        std::istream input(&buffer);
        input.exceptions(std::ios_base::badbit);
        const auto scan = ScanCommitGroupWal(input, measured, geometry, key.coord, key.table_epoch, manifest.features, [](const auto&) {});
        RequireProofBytes(wal, measured, measured, digest);
        if (scan.complete_bytes != 0U) {
            NativeFileInput prefix_buffer(wal, scan.complete_bytes);
            std::istream prefix_input(&prefix_buffer);
            prefix_input.exceptions(std::ios_base::badbit);
            const auto replay = ReplayWalPrefixForEvidence(prefix_input, scan.complete_bytes, geometry, key.coord,
                key.table_epoch, manifest.features, std::move(state), schema, require_group);
            if (replay.sha256 != scan.complete_sha256 || replay.revision > expected.revision ||
                (replay.revision == expected.revision &&
                    CommitOwnerIdentity{replay.revision, replay.commit_time_ms, replay.schema_version} != expected))
                Damage("short observation WAL conflicts with its producing identity");
        }
    }

    if (image_base) {
        RequireChildBinding(large, image, image_name, false, image_path);
        RequireProofBytes(image, image_base->image.bytes, image_base->image.bytes, image_base->image.sha256);
        BindProof(bindings, image_path, image, image_base->image.bytes, image_base->image.bytes, image_base->image.sha256);
    } else if (large && OpenChild(large, image_name, false, false, false, true, image_path)) {
        Damage("canonical image appeared during empty observation WAL admission");
    } else {
        BindProof(bindings, image_path, image);
    }
    if (std::holds_alternative<CommitOwnerNeverWrittenBase>(source.base) &&
        ReadCommittedEmptyBoundary(table, label, large, directory, geometry, key, bindings))
        Damage("never-written observation WAL base conflicts with a committed empty boundary");
    if (wal) RequireChildBinding(large, wal, wal_name, false, wal_path);
    else BindProof(bindings, wal_path, wal);
    if (large) RequireChildBinding(table, large, large_name, true, directory);
    RequireNoRecoveryWalIntents(table, label, geometry, key.coord, bindings);
    return complete;
}

bool CheckObservationSource(const Native& table, const std::filesystem::path& label, const StoreManifest& manifest,
    const Geometry& geometry, const CommitOwnerObservation& capsule, const CommitGroupWalFrameVisitor& require_group,
    CommitOwnerProofBindings* bindings, bool admit_short_wal) {
    const auto& member = capsule.member;
    const auto& key = member.coverage;
    const CommitOwnerIdentity expected{member.revision, member.commit_time_ms, member.schema_version};
    if (const auto* source = std::get_if<CommitOwnerNativeRef>(&capsule.source)) {
        const auto path = ChunkDataPath(label, geometry, key.coord);
        const auto directory = path.parent_path();
        const auto large_name = directory.filename().string();
        const auto name = path.filename().string();
        const auto large = OpenChild(table, large_name, true, false, false, true, directory);
        if (!large) Damage("missing observation image");
        const auto image = OpenChild(large, name, false, false, false, true, path);
        (void)ReadImageProof(image, path, geometry, key, manifest.features, {expected, *source}, "observation image");
        RequireChildBinding(large, image, name, false, path);
        RequireProofBytes(image, source->bytes, source->bytes, source->sha256);
        BindProof(bindings, path, image, source->bytes, source->bytes, source->sha256);
        RequireChildBinding(table, large, large_name, true, directory);
        return true;
    }
    if (const auto* source = std::get_if<CommitOwnerRetainedProof>(&capsule.source)) {
        const auto record = ReadOwnedRetainedDeletion(geometry, key, *source);
        if (CommitOwnerIdentity{record.revision, record.commit_time_ms, record.schema_version} != expected)
            Damage("observation retained record differs from the producing identity");
        return true;
    }
    return CheckObservationWal(table, label, manifest, geometry, key, expected,
        std::get<CommitOwnerObservationWal>(capsule.source), require_group, bindings, admit_short_wal);
}

void CheckFeedOwnerBase(const Native& archive, const std::filesystem::path& path, const StoreManifest& manifest,
    const Geometry& geometry, const CommitGroupMember& member, std::uint64_t first, std::uint64_t first_schema,
    CommitOwnerProofBindings* bindings) {
    const auto name = ArchiveBaseFileName(member.coord, member.dims, first);
    const auto file = OpenChild(archive, name, false, false, false, true, path / name);
    if (!file) Damage("feed owner archive base descriptor is missing");
    std::array<std::uint8_t, ArchiveBaseDescriptorBytes(3U)> storage{};
    const auto bytes = std::span(storage).first(ArchiveBaseDescriptorBytes(member.dims));
    if (Extent(file) != bytes.size()) Damage("feed owner archive base descriptor extent differs");
    ReadAt(file, 0U, bytes);
    const auto descriptor = ParseArchiveBaseDescriptor(bytes, member.dims, member.table_epoch, member.coord,
        first, kMaxChunkImageFileBytes);
    const auto& anchor = member.rollback_base;
    const auto kind = descriptor.kind == ArchiveBaseKind::kImage ? CommitRollbackBaseKind::kImage :
        descriptor.kind == ArchiveBaseKind::kRetainedEmpty ? CommitRollbackBaseKind::kRetainedEmpty :
        CommitRollbackBaseKind::kNeverWritten;
    if (kind != anchor.kind || descriptor.base_revision != anchor.revision || descriptor.base_time_ms != anchor.commit_time_ms ||
        descriptor.image_length != anchor.image_bytes || descriptor.image_sha256 != anchor.image_sha256 ||
        (kind != CommitRollbackBaseKind::kNeverWritten && descriptor.base_schema != anchor.schema_version))
        Damage("feed owner archive base differs from the decision anchor");
    if (descriptor.base_schema > first_schema)
        Damage("feed owner archive base schema exceeds the first frame");
    (void)geometry.LayoutAt(descriptor.base_schema);
    if (geometry.has_chunk_column_history()) (void)geometry.ChunkColumnsLayoutAt(descriptor.base_schema);

    const auto image_name = ChunkFileStem(member.coord, member.dims) + "." + std::to_string(first) + ".chk";
    const auto image = OpenChild(archive, image_name, false, false, false, true, path / image_name);
    if (kind == CommitRollbackBaseKind::kImage) {
        (void)ReadImageProof(image, path / image_name, geometry, {member.table_epoch, member.dims, member.coord},
            manifest.features, {{anchor.revision, anchor.commit_time_ms, anchor.schema_version},
                {CommitOwnerNativeKind::kImage, anchor.image_bytes, anchor.image_sha256}}, "feed owner archive base image");
        RequireChildBinding(archive, image, image_name, false, path / image_name);
        RequireProofBytes(image, anchor.image_bytes, anchor.image_bytes, anchor.image_sha256);
    } else if (image) {
        Damage("feed owner empty archive base has a pinned image");
    }
    BindProof(bindings, path / image_name, image, anchor.image_bytes, anchor.image_bytes, anchor.image_sha256);
    RequireChildBinding(archive, file, name, false, path / name);
    const auto digest = crypto::Sha256Of(bytes);
    RequireProofBytes(file, bytes.size(), bytes.size(), digest);
    BindProof(bindings, path / name, file, bytes.size(), bytes.size(), digest);
}

void CheckFeedOwnerSlotFormat(const FeedSlotRecords& records, FeatureFlags features) {
    const bool filtered = records.filter_format || std::any_of(records.slots.begin(), records.slots.end(),
        [](const FeedSlotRecord& slot) { return !slot.filters.empty() || slot.schema_filter_lost; });
    if ((filtered && (features.incompat & kFeatureSlotFilters) == 0U) ||
        (records.partition_format && (features.incompat & kFeatureSlotPartitions) == 0U))
        Damage("feed owner slot format differs from the table features");
}

void CheckFeedOwner(const Native& table, const std::filesystem::path& label, const StoreManifest& manifest,
    const Geometry& geometry, const CommitOwnerFeedEdge& source, const CommitGroupMember& member,
    const CommitGroupWalFrameVisitor& verify_member, CommitOwnerProofBindings* bindings) {
    if ((manifest.features.incompat & kFeatureFeedSlots) == 0U) Damage("feed owner table has no feed slots feature");
    const auto& key = source.coverage;
    const auto slots_name = std::string(kFeedSlotsFileName);
    const auto slots_path = label / slots_name;
    const auto slots = OpenChild(table, slots_name, false, false, false, false, slots_path);
    const auto slots_bytes = Extent(slots);
    if (slots_bytes != source.slots.bytes || slots_bytes > kMaxFeedSlotRecordsBytes)
        Damage("feed owner slot file extent differs");
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(slots_bytes));
    ReadAt(slots, 0U, bytes);
    if (crypto::Sha256Of(bytes) != source.slots.sha256) Damage("feed owner slot file digest differs");
    const auto records = ParseFeedSlotRecords(bytes, key.table_epoch, key.dims);
    CheckFeedOwnerSlotFormat(records, manifest.features);
    const std::string_view slot_name(source.slot_name.data(), source.slot_name_bytes);
    if (source.source_ordinal >= records.slots.size())
        Damage("feed owner slot ordinal is outside the native slot file");
    const auto& slot = records.slots[static_cast<std::size_t>(source.source_ordinal)];
    if (slot.name != slot_name) Damage("feed owner slot name differs at the selected ordinal");
    if (slot.lost || member.revision <= slot.written || member.revision > records.durable_watermark)
        Damage("feed owner slot does not retain the member revision");

    RequireNoRecoveryWalIntents(table, label, geometry, key.coord, bindings);
    const auto archive_name = std::string(kFeedArchiveDirName);
    const auto archive_path = label / archive_name;
    const auto archive = OpenChild(table, archive_name, true, false, false, false, archive_path);
    std::string leaf;
    WalArchiveSegmentName range;
    const auto names = VisitFeedWalNames(archive,
        [&](const std::string& name, bool directory, bool redirected) {
            const auto parsed = ParseFeedArchiveWalName(name, key.dims);
            if (!parsed || parsed->coord != key.coord || parsed->first > member.revision || parsed->last < member.revision)
                return;
            if (directory || redirected || !leaf.empty()) Damage("ambiguous or redirected feed owner archive");
            leaf = name;
            range = *parsed;
        });
    if (bindings) bindings->AddFeedWalNames(archive_path, names);
    if (leaf.empty()) Damage("missing feed owner archive");
    const auto path = archive_path / leaf;
    const auto wal = OpenChild(archive, leaf, false, false, false, false, path);
    const auto extent = Extent(wal);
    if (extent != source.archive.bytes) Damage("feed owner archive extent differs");
    NativeFileInput buffer(wal, extent);
    std::istream input(&buffer);
    input.exceptions(std::ios_base::badbit);
    std::uint64_t first = 0U, first_schema = 0U, last = 0U;
    bool matched = false;
    const auto& prefix = member.certified_prefix;
    bool at_certified_boundary = prefix.bytes == 0U || prefix.bytes == ChunkWalHeaderBytes(key.dims);
    CommitGroupWalSchema schema(geometry);
    const auto scan = ScanCommitGroupWal(input, extent, schema, key.coord, key.table_epoch, manifest.features,
        [&](const CommitGroupWalFrame& frame) {
            if (frame.offset == source.frame_offset) {
                if (frame.offset != member.frame_offset || frame.bytes != source.frame_bytes || frame.sha256 != source.frame_sha256)
                    Damage("feed owner archive frame differs from the selected edge");
                matched = true;
            }
            // The checked decision gives each ordinal one exact byte offset.
            // A repeated ordinal therefore fails even outside the edge's span.
            verify_member(frame);
        }, [&](std::uint64_t offset, std::uint64_t revision, std::uint16_t, std::uint64_t version) {
            if (first == 0U) {
                first = revision;
                first_schema = version;
            }
            last = revision;
            if (offset == prefix.bytes) at_certified_boundary = true;
        });
    if (scan.end != CommitGroupWalEnd::kComplete || scan.complete_bytes != extent ||
        scan.complete_sha256 != source.archive.sha256 || first != range.first || last != range.last)
        Damage("feed owner archive bytes or revision range differ");
    if (!matched) Damage("feed owner archive lacks the exact group frame");
    if (!at_certified_boundary) Damage("feed owner certified prefix ends outside a complete boundary");
    if (prefix.bytes != 0U) RequireProofBytes(wal, extent, prefix.bytes, prefix.sha256);
    CheckFeedOwnerBase(archive, archive_path, manifest, geometry, member, first, first_schema, bindings);
    RequireChildBinding(archive, wal, leaf, false, path);
    RequireProofBytes(wal, extent, extent, source.archive.sha256);
    BindProof(bindings, path, wal, extent, extent, source.archive.sha256);
    RequireChildBinding(table, archive, archive_name, true, archive_path);
    RequireChildBinding(table, slots, slots_name, false, slots_path);
    RequireProofBytes(slots, slots_bytes, slots_bytes, source.slots.sha256);
    BindProof(bindings, slots_path, slots, slots_bytes, slots_bytes, source.slots.sha256);
    RequireNoRecoveryWalIntents(table, label, geometry, key.coord, bindings);
}

void CheckCoverageEmpty(const Geometry& geometry, FeatureFlags features, const CommitOwnerCoverageValue& coverage,
    const CommittedCoordinateEvidence& index, const Native& image, const std::filesystem::path& path,
    CommitOwnerProofBindings* bindings) {
    const auto& boundary = index.boundary;
    if (coverage.state == CommitOwnerCoverageState::kNeverWritten) {
        if (image || boundary) Damage("never-written coverage conflicts with a canonical image or committed empty boundary");
        return;
    }
    const auto retained = ReadOwnedRetainedDeletion(geometry, coverage.key, *coverage.retained);
    const bool forgotten = coverage.state == CommitOwnerCoverageState::kForgottenEmpty;
    if (forgotten) ValidateCommitOwnerFloorBinding(coverage, index.inventory.generation,
        index.inventory.retained_deletion_floor, index.bytes, index.sha256);
    const auto expected_kind = forgotten ? ChunkIndexKind::kForget : ChunkIndexKind::kDeleted;
    if ((!forgotten && !boundary) || (boundary && (boundary->kind != expected_kind ||
            boundary->revision != retained.revision || boundary->commit_time_ms != retained.commit_time_ms ||
            boundary->schema_version != retained.schema_version)))
        Damage("coverage empty boundary differs from its owned deletion");
    if (!image) return;
    if (!boundary) Damage("forgotten coverage has an image without a committed forget boundary");
    const auto bytes = Extent(image);
    NativeFileInput buffer(image, bytes);
    std::istream input(&buffer);
    input.exceptions(std::ios_base::badbit);
    const auto& key = coverage.key;
    const auto raw = ReadChunkImageStream(input, bytes, path, geometry, key.coord, key.table_epoch, features);
    auto state = ParseChunkImage(raw, geometry, key.coord, key.table_epoch, features);
    if (!ApplyRetainedEmptyBase(geometry, *boundary, state.revision, state.commit_time_ms, state.schema_version,
            state.payload, state.presence_bitmap, state.vars, state.chunk_columns))
        Damage("coverage empty boundary is superseded by a newer canonical image");
    const auto digest = crypto::Sha256Of(raw);
    RequireProofBytes(image, bytes, bytes, digest);
    BindProof(bindings, path, image, bytes, bytes, digest);
}

void CheckCoverageSource(const Native& table, const std::filesystem::path& label, const StoreManifest& manifest,
    const Geometry& geometry, const CommitOwnerCoverageValue& coverage, CommitOwnerProofBindings* bindings = nullptr) {
    const auto& key = coverage.key;
    RequireNoRecoveryWalIntents(table, label, geometry, key.coord, bindings);
    const auto path = ChunkDataPath(label, geometry, key.coord);
    const auto large_path = path.parent_path();
    const auto large_name = large_path.filename().string();
    const auto name = path.filename().string();
    const auto large = OpenChild(table, large_name, true, false, false, true, large_path);
    const auto image = large ? OpenChild(large, name, false, false, false, true, path) : Native{};
    const auto index = ReadCommittedCoordinateEvidence(table, label, large, large_path, geometry, key, bindings);
    if (coverage.state == CommitOwnerCoverageState::kImage) {
        if (index.boundary && index.boundary->revision >= coverage.identity.revision)
            Damage("coverage image is superseded by the committed empty boundary");
        (void)ReadImageProof(image, path, geometry, key, manifest.features,
            {coverage.identity, *coverage.image}, "coverage image");
        RequireProofBytes(image, coverage.image->bytes, coverage.image->bytes, coverage.image->sha256);
        BindProof(bindings, path, image, coverage.image->bytes, coverage.image->bytes, coverage.image->sha256);
    } else {
        CheckCoverageEmpty(geometry, manifest.features, coverage, index, image, path, bindings);
    }
    if (image) RequireChildBinding(large, image, name, false, path);
    else if (large && OpenChild(large, name, false, false, false, true, path))
        Damage("canonical image appeared during coverage admission");
    else BindProof(bindings, path, image);
    if (large) RequireChildBinding(table, large, large_name, true, large_path);
    else if (OpenChild(table, large_name, true, false, false, true, large_path))
        Damage("large-chunk path appeared during coverage admission");
    RequireNoRecoveryWalIntents(table, label, geometry, key.coord, bindings);
}

// Match the two directions without retaining the selected trees in memory.
class CoverageOwnerLinks {
  public:
    explicit CoverageOwnerLinks(const CommitGroupScratchIo& scratch) : records_(scratch), links_(records_) {}

    void Add(const CommitOwnerCoverageValue& coverage, const CommitOwnerObjectRef& ref,
        const CommitOwnerMemberValue& member, CommitOwnerEdgeClass kind) {
        if (kind == CommitOwnerEdgeClass::kCovered) ValidateCommitOwnerCoveredMember(coverage, member);
        const auto key = Key({member.group_id, member.ordinal}, kind);
        if (links_.Find(key)) Damage("multiple coverage sources for one group member and edge class");
        Index::Value value{};
        group_scratch::Store(value, kExtent, ref.bytes);
        group_scratch::Store(value, kGeneration, coverage.generation);
        const auto coordinate = EncodeCommitOwnerCoverageKey(coverage.key);
        const auto member_digest = MemberDigest(member);
        std::copy(coordinate.begin(), coordinate.end(), value.begin() + kCoverageKey);
        std::copy(ref.sha256.begin(), ref.sha256.end(), value.begin() + kCoverageDigest);
        std::copy(member_digest.begin(), member_digest.end(), value.begin() + kMemberDigest);
        links_.Put(key, value);
    }

    void MatchMember(const CommitOwnerMemberKey& member_key, const CommitOwnerMemberValue& member) {
        const auto digest = MemberDigest(member);
        for (const auto kind : {CommitOwnerEdgeClass::kProducer, CommitOwnerEdgeClass::kCovered}) {
            const auto key = Key(member_key, kind);
            auto link = links_.Find(key);
            if (!link) continue;
            if (!std::equal(digest.begin(), digest.end(), link->begin() + kMemberDigest))
                Damage("coverage source differs from the selected group member");
            (*link)[kState] = kMemberMatched;
            links_.Put(key, *link);
        }
    }

    template <typename Source>
    void MatchEdge(const CommitOwnerEdge& edge, const Source& source, CommitOwnerEdgeClass kind) {
        const auto key = Key({edge.group_id, source.target_ordinal}, kind);
        auto link = links_.Find(key);
        if (!link) Damage("selected coverage owner edge has no source membership");
        if ((*link)[kState] != kMemberMatched) Damage("selected coverage owner edge has no unmatched target member");
        const auto coordinate = EncodeCommitOwnerCoverageKey(source.coverage);
        if (source.value.bytes != group_scratch::Load<std::uint64_t>(*link, kExtent) ||
                edge.generation < group_scratch::Load<std::uint64_t>(*link, kGeneration) ||
                !std::equal(coordinate.begin(), coordinate.end(), link->begin() + kCoverageKey) ||
                !std::equal(source.value.sha256.begin(), source.value.sha256.end(), link->begin() + kCoverageDigest))
            Damage("selected coverage owner edge names a different coverage source");
        (*link)[kState] = kEdgeMatched;
        links_.Put(key, *link);
    }

    void RequireComplete() const {
        links_.VisitLeaves([](const Index::Key&, const Index::Value& value) {
            if (value[kState] != kEdgeMatched) Damage("coverage source has no selected owner edge");
        });
    }

    [[nodiscard]] bool HasCheckpoint(const CommitOwnerMemberKey& member) const {
        for (const auto kind : {CommitOwnerEdgeClass::kCovered, CommitOwnerEdgeClass::kProducer}) {
            if (const auto link = links_.Find(Key(member, kind)); link && (*link)[kState] == kEdgeMatched) return true;
        }
        return false;
    }

  private:
    static constexpr std::size_t kExtent = 0U;
    static constexpr std::size_t kGeneration = kExtent + sizeof(std::uint64_t);
    static constexpr std::size_t kCoverageKey = kGeneration + sizeof(std::uint64_t);
    static constexpr std::size_t kCoverageDigest = kCoverageKey + 41U;
    static constexpr std::size_t kMemberDigest = kCoverageDigest + crypto::Sha256Digest{}.size();
    static constexpr std::size_t kState = kMemberDigest + crypto::Sha256Digest{}.size();
    static constexpr std::uint8_t kMemberMatched = 1U;
    static constexpr std::uint8_t kEdgeMatched = 2U;
    using Index = group_scratch::Index<25U, kState + 1U>;

    static Index::Key Key(const CommitOwnerMemberKey& member, CommitOwnerEdgeClass kind) {
        const auto encoded = EncodeCommitOwnerMemberKey(member);
        Index::Key key{};
        std::copy(encoded.begin(), encoded.end(), key.begin());
        key.back() = static_cast<std::uint8_t>(kind);
        return key;
    }

    static crypto::Sha256Digest MemberDigest(CommitOwnerMemberValue member) {
        // Compare the original membership independently of when it was copied.
        member.generation = 1U;
        return crypto::Sha256Of(SerializeCommitOwnerMember(member));
    }

    group_scratch::Records records_;
    Index links_;
};

class RecoveryOwnerTrees {
  public:
    RecoveryOwnerTrees(const Native& objects, const std::filesystem::path& label, const CommitOwnerScope& scope,
        CommitOwnerProofBindings* bindings = nullptr,
        std::function<void(const std::filesystem::path&, std::span<const std::uint8_t>)> check_backup_file = {})
        : objects_(objects), label_(label), scope_(scope), bindings_(bindings), check_backup_file_(std::move(check_backup_file)) {}

    std::optional<CommitOwnerCoverageValue> SelectCoverage(const CommitOwnerRoot& root, const CommitOwnerCoverageKey& key) const {
        auto page = ReadPage(root.coverage_tree, CommitOwnerTreeKind::kCoverage, root.generation);
        ValidateCommitOwnerRootPage(root, CommitOwnerTreeKind::kCoverage, page, root.coverage_tree);
        const auto ref = FindLeaf(std::move(page), root.generation, EncodeCommitOwnerCoverageKey(key));
        if (!ref) return {};
        return ParseCommitOwnerCoverage(Read(*ref, CommitOwnerObjectKind::kCoverageValue, root.generation), scope_, root.generation, key);
    }

    CommitOwnerRecoveryInventory ReadRecoveryInventory(const CommitOwnerRoot& root) const {
        if (root.recovery_inventory.kind == CommitOwnerObjectKind::kNone) return {};
        return ParseCommitOwnerRecoveryInventory(Read(root.recovery_inventory,
            CommitOwnerObjectKind::kRecoveryInventory, root.generation), scope_, root.generation);
    }

    CommitOwnerReplacementPlan ReadReplacement(const CommitOwnerObjectRef& ref, std::uint64_t generation) const {
        return ParseCommitOwnerReplacementPlan(Read(ref, CommitOwnerObjectKind::kReplacementPlan, generation), scope_, generation);
    }

    CommitOwnerRestoreProvenance ReadProvenance(const CommitOwnerObjectRef& ref, std::uint64_t generation) const {
        return ParseCommitOwnerRestoreProvenance(Read(ref, CommitOwnerObjectKind::kRestoreProvenance, generation), scope_, generation);
    }

    CommitOwnerRestoreWitnessPage ReadRestoreWitnessPage(const CommitOwnerObjectRef& ref, std::uint64_t generation) const {
        return ParseCommitOwnerRestoreWitnessPage(Read(ref, CommitOwnerObjectKind::kRestoreWitnessPage, generation), scope_, generation);
    }

    CommitOwnerCoverageValue ReadSourceCoverage(const CommitOwnerObjectRef& ref, const CommitOwnerCoverageKey& key) const {
        constexpr auto generation = std::numeric_limits<std::uint64_t>::max();
        return ParseCommitOwnerCoverage(Read(ref, CommitOwnerObjectKind::kCoverageValue, generation), scope_, generation, key);
    }

    CommitOwnerRoot ReadRoot(const CommitOwnerObjectRef& ref, std::uint64_t generation) const {
        return ParseCommitOwnerRoot(Read(ref, CommitOwnerObjectKind::kRoot, generation), scope_, generation);
    }

    void VerifyReplacementCoverage(const CommitOwnerRoot& before, const CommitOwnerRoot& after,
        const CommitOwnerReplacementPlan& plan) const {
        using CoverageChanges = group_scratch::Index<41U, 48U>;
        const auto scratch = MakeRecoveryScratch();
        group_scratch::Records records(scratch);
        CoverageChanges changes(records);
        const auto encode = [](const CommitOwnerObjectRef& ref) {
            CoverageChanges::Value value{};
            group_scratch::Store(value, 0U, ref.bytes);
            std::copy(ref.sha256.begin(), ref.sha256.end(), value.begin() + 8U);
            return value;
        };
        std::set<CoverageChanges::Key> participants;
        for (const auto& participant : plan.participants)
            participants.insert(EncodeCommitOwnerCoverageKey(participant.coverage));
        VisitRootTree(before, CommitOwnerTreeKind::kCoverage,
            [&](std::span<const std::uint8_t> raw, const CommitOwnerObjectRef& ref) {
                changes.Put(EncodeCommitOwnerCoverageKey(DecodeCommitOwnerCoverageKey(raw)), encode(ref));
            });
        VisitRootTree(after, CommitOwnerTreeKind::kCoverage,
            [&](std::span<const std::uint8_t> raw, const CommitOwnerObjectRef& ref) {
                const auto key = EncodeCommitOwnerCoverageKey(DecodeCommitOwnerCoverageKey(raw));
                const auto old = changes.Find(key);
                if (old != encode(ref) && !participants.contains(key))
                    Damage("replacement plan omits a changed coverage leaf");
                changes.Put(key, {});
            });
        changes.VisitLeaves([&](const CoverageChanges::Key& key, const CoverageChanges::Value& old) {
            if (group_scratch::Load<std::uint64_t>(old, 0U) != 0U && !participants.contains(key))
                Damage("replacement plan omits a removed coverage leaf");
        });
    }

    bool Covers(const CommitOwnerCoverageValue& leaf, const CommitGroupId& group, const crypto::Sha256Digest& digest,
        const CommitGroupDecision& decision, std::uint64_t ordinal) const {
        const CommitOwnerMemberKey key{group, ordinal};
        if (leaf.producer && leaf.producer->group_id == group && leaf.producer->ordinal == ordinal) {
            ValidateCommitOwnerMemberBinding(*leaf.producer, key, leaf.key, decision, digest);
            return true;
        }
        const auto ref = FindSetLeaf(leaf.covered, CommitOwnerTreeKind::kMembers, leaf.generation, EncodeCommitOwnerMemberKey(key));
        if (!ref) return false;
        const auto member = ReadMember(*ref, leaf.generation);
        ValidateCommitOwnerMemberBinding(member, key, leaf.key, decision, digest);
        ValidateCommitOwnerCoveredMember(leaf, member);
        return true;
    }

    void CheckTransitionLink(const CommitOwnerGroupValue& group, const CommitOwnerTransitionEdge& source) const {
        const auto edge = RequireCoverageEdge(group, source);
        if (edge.source != CommitOwnerEdgeSource{source}) Damage("transition reverse owner edge differs");
    }

    template <typename Verify>
    void WithBlob(std::uint64_t extent, const crypto::Sha256Digest& digest, std::uint64_t limit, const Verify& verify) const {
        if (extent == 0U || extent > limit) Damage("transition witness extent exceeds its format ceiling");
        const auto name = Hex(digest);
        const auto path = label_ / name;
        const auto file = OpenChild(objects_, name, false, false, false, false, path);
        if (Extent(file) != extent) Damage("transition witness measured extent differs");
        verify(file, path);
        RequireChildBinding(objects_, file, name, false, path);
        RequireProofBytes(file, extent, extent, digest);
        BindProof(bindings_, path, file, extent, extent, digest);
    }

    template <typename Verify>
    void VerifyCoverageReferences(const CommitOwnerRoot& root, const CommitOwnerCoverageValue& coverage, const Verify& verify) const {
        const auto ref = Reference(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
        VisitCoveredMembers(coverage, [&](const CommitOwnerMemberValue& member) {
            const CommitOwnerCoveredEdge source{coverage.key, ref, member.ordinal};
            const auto group = RequireCoverageTarget(root, member);
            const auto edge = RequireCoverageEdge(group, source);
            ValidateCommitOwnerCoveredSource(edge, coverage, member);
            verify(group, member);
        });
        if (coverage.producer) {
            const auto& member = *coverage.producer;
            const CommitOwnerProducerEdge source{coverage.key, ref, member.ordinal};
            const auto group = RequireCoverageTarget(root, member);
            const auto edge = RequireCoverageEdge(group, source);
            ValidateCommitOwnerProducerSource(edge, coverage);
            verify(group, member);
        }
    }

    void VerifyCoverageOwnership(const CommitOwnerRoot& root, const CommitGroupScratchIo& scratch,
        const std::function<void(const CommitOwnerCoverageValue&)>& verify_native = {},
        const CommitOwnerDecisionProof& with_decision = {},
        const std::function<void(const CommitOwnerGroupValue&, const CommitOwnerEdge&)>& verify_other_edge = {},
        const CommitOwnerCheckpointVisitors& visits = {}, bool require_retired_checkpoint = false) const {
        CoverageOwnerLinks links(scratch);
        VisitRootTree(root, CommitOwnerTreeKind::kCoverage,
            [&](std::span<const std::uint8_t> key, const CommitOwnerObjectRef& ref) {
                const auto coverage = ParseCommitOwnerCoverage(Read(ref, CommitOwnerObjectKind::kCoverageValue, root.generation),
                    scope_, root.generation, DecodeCommitOwnerCoverageKey(key));
                if (verify_native) verify_native(coverage);
                VisitCoveredMembers(coverage, [&](const CommitOwnerMemberValue& member) {
                    links.Add(coverage, ref, member, CommitOwnerEdgeClass::kCovered);
                });
                if (coverage.producer) links.Add(coverage, ref, *coverage.producer, CommitOwnerEdgeClass::kProducer);
            });
        VisitRootTree(root, CommitOwnerTreeKind::kGroups,
            [&](std::span<const std::uint8_t> key, const CommitOwnerObjectRef& ref) {
                const auto group = ParseCommitOwnerGroup(Read(ref, CommitOwnerObjectKind::kGroupValue, root.generation),
                    scope_, root.generation, DecodeCommitOwnerGroupKey(key));
                const bool retained_by_id = VerifyGroupCoverageLinks(group, links, verify_other_edge);
                if (with_decision) with_decision(group, nullptr, [&](const CommitGroupDecision& decision, bool retired, std::uint64_t) {
                    VerifyCheckpointMembers(group, decision, links, retired && (retained_by_id || require_retired_checkpoint), visits);
                    if (visits.group) visits.group(group, decision);
                });
            });
        links.RequireComplete();
    }

    void VerifyRetainedId(const CommitOwnerRoot& root, const CommitIdInventoryHeader& ids, std::uint64_t offset,
        std::span<const std::uint8_t> bytes, const CommitIdEntry& entry, const CommitOwnerDecisionProof& with_decision) const {
        const auto group = SelectGroup(root, entry.group_id);
        if (!group) Damage("retained ID has no selected group");
        CommitOwnerIdEdge key_source{};
        key_source.key_sha256 = CommitOwnerIdKey(entry.user, entry.id);
        const auto key = EncodeCommitOwnerEdgeKey(key_source);
        // The directory walk checks the complete owner set commitment. Read
        // only this path when matching the native entry.
        auto page = ReadPage(group->owners.root, CommitOwnerTreeKind::kOwnerEdges, group->generation);
        ValidateCommitOwnerSetRoot(group->owners, CommitOwnerTreeKind::kOwnerEdges, scope_, page, group->owners.root,
            group->generation);
        const auto ref = FindLeaf(std::move(page), group->generation, key);
        if (!ref) Damage("retained ID has no selected owner edge");
        const auto edge = ParseCommitOwnerEdge(Read(*ref, CommitOwnerObjectKind::kOwnerEdge, group->generation),
            scope_, group->generation, key);
        ValidateCommitOwnerEdgeBinding(edge, *group);
        const auto& source = std::get<CommitOwnerIdEdge>(edge.source);
        if (source.entry_offset != offset || source.entry_bytes != bytes.size())
            Damage("retained ID edge names a different entry boundary");
        ValidateCommitOwnerIdSource(edge, entry, root.id_inventory, ids.generation, crypto::Sha256Of(bytes));
        with_decision(*group, &entry, [&](const CommitGroupDecision& decision, bool, std::uint64_t) {
            ValidateCommitIdEntry(entry, scope_.directory_id, decision, group->decision_sha256);
        });
    }

    std::optional<CommitOwnerSelectedObservation> SelectObservation(const CommitOwnerRoot& root, const CommitOwnerMemberKey& key) const {
        auto selected_group = SelectGroup(root, key.group_id);
        if (!selected_group) return {};
        auto& group = *selected_group;
        if (key.ordinal >= group.members.count) Damage("observation ordinal is outside the selected member set");
        const auto encoded = EncodeCommitOwnerMemberKey(key);
        const auto member_ref = FindSetLeaf(group.members, CommitOwnerTreeKind::kMembers, group.generation, encoded);
        if (!member_ref) Damage("selected observation member is missing");
        auto member = ReadMember(*member_ref, group.generation);
        if (member.group_id != key.group_id || member.ordinal != key.ordinal || member.member_count != group.members.count ||
            member.decision_sha256 != group.decision_sha256) Damage("selected observation member binding differs");
        const auto ref = FindSetLeaf(group.observations, CommitOwnerTreeKind::kObservations, group.generation, encoded);
        std::optional<CommitOwnerObservation> capsule;
        if (ref) {
            capsule = ParseCommitOwnerObservation(Read(*ref, CommitOwnerObjectKind::kObservation, group.generation),
                scope_, group.generation, key);
            ValidateCommitOwnerObservationBinding(*capsule, member);
        } else if (member.kind == CommitGroupMemberKind::kObserved && member.revision != 0U) {
            Damage("selected observation capsule is missing");
        }
        return CommitOwnerSelectedObservation{std::move(group), std::move(member), std::move(capsule)};
    }

    std::optional<CommitOwnerGroupValue> SelectGroup(const CommitOwnerRoot& root, const CommitGroupId& key,
        const CommitOwnerObjectRef* expected = nullptr) const {
        auto page = ReadPage(root.group_tree, CommitOwnerTreeKind::kGroups, root.generation);
        ValidateCommitOwnerRootPage(root, CommitOwnerTreeKind::kGroups, page, root.group_tree);
        const auto ref = FindLeaf(std::move(page), root.generation, EncodeCommitOwnerGroupKey(key));
        if (expected && ref != *expected) Damage("rollback owner names a different selected source group value");
        if (!ref) return {};
        return ParseCommitOwnerGroup(Read(*ref, CommitOwnerObjectKind::kGroupValue, root.generation),
            scope_, root.generation, key);
    }

    void VerifyDependencyMembers(const CommitOwnerGroupValue& group, const CommitGroupDecision& decision,
        const crypto::Sha256Digest& digest) const {
        ValidateCommitOwnerGroupBinding(group, {decision.directory_id, decision.id, digest,
            decision.durability, decision.members.size(), 0U});
        VisitSet(group.members, CommitOwnerTreeKind::kMembers, group.generation,
            [&](std::span<const std::uint8_t> encoded, const CommitOwnerObjectRef& ref) {
                const auto member = ReadMember(ref, group.generation);
                ValidateCommitOwnerMemberBinding(member, DecodeCommitOwnerMemberKey(encoded), member.coverage, decision, digest);
            });
    }

  private:
    template <typename Visit>
    void VisitCoveredMembers(const CommitOwnerCoverageValue& coverage, const Visit& visit) const {
        VisitSet(coverage.covered, CommitOwnerTreeKind::kMembers, coverage.generation,
            [&](std::span<const std::uint8_t> encoded, const CommitOwnerObjectRef& ref) {
                const auto key = DecodeCommitOwnerMemberKey(encoded);
                const auto member = ReadMember(ref, coverage.generation);
                if (member.group_id != key.group_id || member.ordinal != key.ordinal)
                    Damage("covered member differs from its selected key");
                visit(member);
            });
    }

    bool VerifyGroupCoverageLinks(const CommitOwnerGroupValue& group, CoverageOwnerLinks& links,
        const std::function<void(const CommitOwnerGroupValue&, const CommitOwnerEdge&)>& verify_other_edge) const {
        VisitSet(group.members, CommitOwnerTreeKind::kMembers, group.generation,
            [&](std::span<const std::uint8_t> encoded, const CommitOwnerObjectRef& ref) {
                const auto key = DecodeCommitOwnerMemberKey(encoded);
                const auto member = ReadMember(ref, group.generation);
                if (key.group_id != group.group_id || member.group_id != key.group_id || member.ordinal != key.ordinal ||
                        member.decision_sha256 != group.decision_sha256 || member.member_count != group.members.count)
                    Damage("selected group membership differs from its group or key");
                links.MatchMember(key, member);
            });
        bool retained_by_id = false;
        VisitSet(group.owners, CommitOwnerTreeKind::kOwnerEdges, group.generation,
            [&](std::span<const std::uint8_t> key, const CommitOwnerObjectRef& ref) {
                // VisitSet checks the exact key width before delivering each leaf.
                const auto edge = ParseCommitOwnerEdge(Read(ref, CommitOwnerObjectKind::kOwnerEdge, group.generation),
                    scope_, group.generation, key.first<kCommitOwnerEdgeKeyBytes>());
                ValidateCommitOwnerEdgeBinding(edge, group);
                if (const auto* producer = std::get_if<CommitOwnerProducerEdge>(&edge.source))
                    links.MatchEdge(edge, *producer, CommitOwnerEdgeClass::kProducer);
                else if (const auto* covered = std::get_if<CommitOwnerCoveredEdge>(&edge.source))
                    links.MatchEdge(edge, *covered, CommitOwnerEdgeClass::kCovered);
                else if (verify_other_edge) {
                    verify_other_edge(group, edge);
                    if (std::holds_alternative<CommitOwnerIdEdge>(edge.source)) retained_by_id = true;
                }
            });
        return retained_by_id;
    }

    void VerifyCheckpointMembers(const CommitOwnerGroupValue& group, const CommitGroupDecision& decision,
        const CoverageOwnerLinks& links, bool retired_id, const CommitOwnerCheckpointVisitors& visits) const {
        const auto observed = std::count_if(decision.members.begin(), decision.members.end(), [](const auto& member) {
            return member.kind == CommitGroupMemberKind::kObserved && member.revision != 0U;
        });
        ValidateCommitOwnerGroupBinding(group, {decision.directory_id, decision.id, group.decision_sha256,
            decision.durability, decision.members.size(), static_cast<std::uint64_t>(observed)});
        // A retired ID also needs proof when the group value names a different
        // durability mode. An observation capsule alone is not admitted here.
        const bool require_checkpoint = retired_id || group.durability == CommitOwnerDurabilityProof::kCompleteCoverage;
        VisitSet(group.members, CommitOwnerTreeKind::kMembers, group.generation,
            [&](std::span<const std::uint8_t> encoded, const CommitOwnerObjectRef& ref) {
                const auto key = DecodeCommitOwnerMemberKey(encoded);
                const auto member = ReadMember(ref, group.generation);
                ValidateCommitOwnerMemberBinding(member, key, member.coverage, decision, group.decision_sha256);
                const bool covered = links.HasCheckpoint(key);
                if (require_checkpoint && member.revision != 0U && !covered)
                    Damage("complete checkpoint coverage is missing a member proof");
                if (covered && visits.checkpoint) visits.checkpoint(key);
            });
        VisitSet(group.observations, CommitOwnerTreeKind::kObservations, group.generation,
            [&](std::span<const std::uint8_t> encoded, const CommitOwnerObjectRef& ref) {
                const auto key = DecodeCommitOwnerMemberKey(encoded);
                const auto capsule = ParseCommitOwnerObservation(Read(ref, CommitOwnerObjectKind::kObservation, group.generation),
                    scope_, group.generation, key);
                ValidateCommitOwnerMemberBinding(capsule.member, key, capsule.member.coverage, decision, group.decision_sha256);
                if (visits.observation && !links.HasCheckpoint(key)) visits.observation(key, ref);
            });
    }

    CommitOwnerMemberValue ReadMember(const CommitOwnerObjectRef& ref, std::uint64_t generation) const {
        return ParseCommitOwnerMember(Read(ref, CommitOwnerObjectKind::kMemberValue, generation), scope_, generation);
    }

    CommitOwnerGroupValue RequireCoverageTarget(const CommitOwnerRoot& root, const CommitOwnerMemberValue& member) const {
        const auto group = SelectGroup(root, member.group_id);
        if (!group || group->decision_sha256 != member.decision_sha256 || group->members.count != member.member_count)
            Damage("coverage member has no matching selected group");
        const auto ref = FindSetLeaf(group->members, CommitOwnerTreeKind::kMembers, group->generation,
            EncodeCommitOwnerMemberKey({member.group_id, member.ordinal}));
        if (!ref) Damage("coverage member is absent from the selected group member set");
        auto target = ReadMember(*ref, group->generation);
        // The two trees can copy the same original member at different generations.
        target.generation = member.generation;
        if (target != member) Damage("coverage member differs from the selected group member");
        return *group;
    }

    CommitOwnerEdge RequireCoverageEdge(const CommitOwnerGroupValue& group, const CommitOwnerEdgeSource& source) const {
        const auto key = EncodeCommitOwnerEdgeKey(source);
        const auto ref = FindSetLeaf(group.owners, CommitOwnerTreeKind::kOwnerEdges, group.generation, key);
        if (!ref) Damage("coverage member is missing its selected owner edge");
        auto edge = ParseCommitOwnerEdge(Read(*ref, CommitOwnerObjectKind::kOwnerEdge, group.generation),
            scope_, group.generation, key);
        ValidateCommitOwnerEdgeBinding(edge, group);
        return edge;
    }

    std::vector<std::uint8_t> Read(const CommitOwnerObjectRef& ref, CommitOwnerObjectKind kind, std::uint64_t generation) const {
        CheckReference(ref, kind);
        const auto name = Hex(ref.sha256);
        const auto path = label_ / name;
        const auto file = OpenChild(objects_, name, false, false, false, false, path);
        auto bytes = ReadChecked(file, scope_, kind, ref, generation);
        if (check_backup_file_) check_backup_file_(std::filesystem::path(kObjects) / name, bytes);
        RequireChildBinding(objects_, file, name, false, path);
        BindProof(bindings_, path, file, ref.bytes, ref.bytes, ref.sha256);
        return bytes;
    }

    CommitOwnerPage ReadPage(const CommitOwnerObjectRef& ref, CommitOwnerTreeKind tree, std::uint64_t generation) const {
        return ParseCommitOwnerPage(Read(ref, CommitOwnerObjectKind::kPage, generation), scope_, tree, generation);
    }

    CommitOwnerPage ReadChild(const CommitOwnerPage& parent, std::size_t index, std::uint64_t generation) const {
        const auto& ref = parent.children[index].page;
        auto child = ReadPage(ref, parent.tree, generation);
        ValidateCommitOwnerChild(parent, index, child, ref, generation);
        return child;
    }

    std::optional<CommitOwnerObjectRef> FindLeaf(CommitOwnerPage page, std::uint64_t generation,
        std::span<const std::uint8_t> key) const {
        while (page.prefix.size() <= key.size() && std::equal(page.prefix.begin(), page.prefix.end(), key.begin())) {
            if (page.node != CommitOwnerNodeKind::kBranch) return page.value;
            const auto edge = key[page.prefix.size()];
            const auto child = std::lower_bound(page.children.begin(), page.children.end(), edge,
                [](const auto& entry, auto byte) { return entry.edge < byte; });
            if (child == page.children.end() || child->edge != edge) break;
            page = ReadChild(page, static_cast<std::size_t>(child - page.children.begin()), generation);
        }
        return {};
    }

    template <typename Visit>
    void WalkTree(const CommitOwnerPage& page, std::uint64_t generation, const Visit& visit) const {
        if (page.value) visit(page.prefix, *page.value);
        // Each checked child has a longer prefix, bounding recursion by key width.
        for (std::size_t i = 0U; i < page.children.size(); ++i) WalkTree(ReadChild(page, i, generation), generation, visit);
    }

    template <typename Visit>
    void VisitRootTree(const CommitOwnerRoot& root, CommitOwnerTreeKind tree, const Visit& visit) const {
        const auto& ref = tree == CommitOwnerTreeKind::kCoverage ? root.coverage_tree : root.group_tree;
        const auto page = ReadPage(ref, tree, root.generation);
        ValidateCommitOwnerRootPage(root, tree, page, ref);
        WalkTree(page, root.generation, visit);
    }

    template <typename Visit>
    void VisitSet(const CommitOwnerSet& set, CommitOwnerTreeKind tree, std::uint64_t generation, const Visit& visit) const {
        const auto page = ReadPage(set.root, tree, generation);
        ValidateCommitOwnerSetRoot(set, tree, scope_, page, set.root, generation);
        CommitOwnerSetHasher hash(tree);
        WalkTree(page, generation, [&](std::span<const std::uint8_t> key, const CommitOwnerObjectRef& ref) {
            hash.Add(key, ref);
            visit(key, ref);
        });
        if (hash.count() != set.count || hash.Finish() != set.sha256) Damage("selected set digest or count differs");
    }

    std::optional<CommitOwnerObjectRef> FindSetLeaf(const CommitOwnerSet& set, CommitOwnerTreeKind tree,
        std::uint64_t generation, std::span<const std::uint8_t> key) const {
        std::optional<CommitOwnerObjectRef> found;
        VisitSet(set, tree, generation, [&](std::span<const std::uint8_t> encoded, const CommitOwnerObjectRef& ref) {
            if (std::equal(encoded.begin(), encoded.end(), key.begin(), key.end())) found = ref;
        });
        return found;
    }

    const Native& objects_;
    const std::filesystem::path& label_;
    const CommitOwnerScope& scope_;
    CommitOwnerProofBindings* bindings_ = nullptr;
    std::function<void(const std::filesystem::path&, std::span<const std::uint8_t>)> check_backup_file_{};
};
}  // namespace

#ifdef CHUNKDB_FAILPOINTS
void SetRecoveryIdInventoryRecheckObserverForTests(std::function<void()> observer) {
    id_inventory_recheck_observer = std::move(observer);
}
void SetRecoveryRollbackAnchorObserverForTests(std::function<void(const CommitGroupMember&)> observer) {
    rollback_anchor_observer = std::move(observer);
}
#endif

struct CommitGroupJournalFile::Impl {
    CommitJournalContext context;
    std::filesystem::path label;
    Native directory;
    Native file;
    bool writable = false;
    bool fenced = false;
    bool tail = false;
    std::optional<std::uint64_t> end;
    CommitJournalGroups groups;
};

CommitGroupJournalFile::CommitGroupJournalFile(std::unique_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}
CommitGroupJournalFile::~CommitGroupJournalFile() = default;
CommitGroupJournalFile::CommitGroupJournalFile(CommitGroupJournalFile&&) noexcept = default;
CommitGroupJournalFile& CommitGroupJournalFile::operator=(CommitGroupJournalFile&&) noexcept = default;
const CommitJournalContext& CommitGroupJournalFile::context() const noexcept { return impl_->context; }
bool CommitGroupJournalFile::writable() const noexcept { return impl_->writable; }
std::uint64_t CommitGroupJournalFile::MeasuredBytes() const { return Extent(impl_->file); }
crypto::Sha256Digest CommitGroupJournalFile::ReadBinding(const CommitJournalScan* scan) const {
    NativeArtifactBindings bindings;
    bindings.Directory(kJournals, impl_->directory);
    const auto extent = bindings.File("journal", CommitJournalLeafName(impl_->context), impl_->file);
    if (scan && scan->measured_bytes != extent) Damage("journal changed during admission");
    bindings.FileBytes(impl_->file, extent, scan ? scan->complete_bytes : 0U, scan ? &scan->complete_sha256 : nullptr);
    return bindings.Finish();
}
CommitJournalScan CommitGroupJournalFile::Scan(const CommitJournalInventory& certified,
    std::span<const std::uint64_t> cursors) {
    // A refused scan withdraws any end admitted before it; only a complete scan admits a new one.
    impl_->end.reset();
    impl_->tail = false;
    impl_->groups = {};
    if (certified.context != impl_->context) Damage("inventory names another journal generation");
    const auto& file = impl_->file;
    const auto measured = Extent(file);
    auto scan = ScanCommitJournal(certified, measured,
        [&](std::uint64_t offset, std::span<std::uint8_t> bytes) { ReadAt(file, offset, bytes); }, cursors);
    if (Extent(file) != measured) Damage("journal changed during admission");
    if (impl_->writable) impl_->groups = scan.groups;
    impl_->tail = scan.complete_bytes != measured;
    impl_->end = impl_->tail ? std::nullopt : std::optional<std::uint64_t>(measured);
    return scan;
}
CommitJournalScan CommitGroupJournalFile::ScanForRecovery(const CommitJournalInventory& certified,
    std::span<const std::uint64_t> cursors, const CommitJournalVisitor& visit, bool use_scratch, bool certified_only) const {
    if (impl_->writable) Damage("recovery scan requires a read-only journal view");
    if (certified.context != impl_->context) Damage("inventory names another journal generation");
    const auto& file = impl_->file;
    const auto measured = Extent(file);
    std::optional<CommitGroupScratchIo> scratch;
    if (use_scratch) scratch.emplace(MakeRecoveryScratch());
    const auto read = [&](std::uint64_t offset, std::span<std::uint8_t> bytes) { ReadAt(file, offset, bytes); };
    const auto scan_bytes = certified_only ? std::min(measured, certified.certified.bytes) : measured;
    auto scan = ScanCommitJournal(certified, scan_bytes, read, cursors, visit, scratch ? &*scratch : nullptr);
    if (Extent(file) != measured) Damage("journal changed during admission");
    return scan;
}
CommitGroupDecision CommitGroupJournalFile::ReadRecoveryDecision(const CommitJournalRecord& admitted) const {
    const auto& file = impl_->file;
    const auto extent = Extent(file);
    if (impl_->writable || admitted.kind != CommitRecordKind::kDecision ||
            admitted.offset < kCommitJournalHeaderBytes || admitted.offset > extent ||
            admitted.bytes < kCommitRecordHeaderBytes || admitted.bytes > extent - admitted.offset)
        Damage("invalid recovery decision extent");
    std::array<std::uint8_t, kCommitRecordHeaderBytes> header{};
    ReadAt(file, admitted.offset, header);
    const auto checked = InspectCommitGroupRecordHeader(header, impl_->context.directory_id);
    if (checked.kind != admitted.kind || checked.id != admitted.group || checked.record_bytes != admitted.bytes)
        Damage("recovery decision header differs from the admitted record");
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(admitted.bytes));
    std::copy(header.begin(), header.end(), bytes.begin());
    ReadAt(file, admitted.offset + header.size(), std::span(bytes).subspan(header.size()));
    if (Extent(file) != extent || crypto::Sha256Of(bytes) != admitted.sha256)
        Damage("recovery decision bytes differ from the admitted record");
    return ParseCommitGroupDecision(bytes, impl_->context.directory_id);
}
std::uint64_t CommitGroupJournalFile::Append(std::span<const std::uint8_t> record) {
    auto& state = *impl_;
    if (!state.writable) Damage("read-only journal view cannot append");
    if (state.fenced) Damage("journal is fenced after a failed write or sync");
    if (state.tail) Damage("journal has an uncertified tail");
    if (!state.end) Damage("journal end is not admitted");
    if (Extent(state.file) != *state.end) Damage("journal end changed");
    // Admit changes the group state only after every check passed; a failed
    // write fences this object, so its state is never used again.
    (void)state.groups.Admit(record, state.context.directory_id, *state.end, false);
    state.fenced = true;
    WriteAt(state.file, *state.end, record);
    state.fenced = false;
    *state.end += record.size();
    return *state.end;
}
void CommitGroupJournalFile::Sync() {
    auto& state = *impl_;
    if (!state.writable) Damage("read-only journal view cannot sync");
    if (state.fenced) Damage("journal is fenced after a failed write or sync");
    state.fenced = true;
    SyncFile(state.file, state.label);
    state.fenced = false;
}

struct CommitOwnerArtifactIo::Impl {
    std::filesystem::path directory;
    CommitOwnerScope scope;
    Native root;
    bool writable = false;
    Native objects;

    Impl(const std::filesystem::path& path, const CommitOwnerScope& expected, bool write)
        : directory(path), scope(expected), root(OpenRoot(path, write)), writable(write) {
        (void)SerializeCommitOwnerScope(scope);
    }
    Impl(const std::filesystem::path& path, const CommitOwnerScope& expected, Native pin)
        : directory(path), scope(expected), root(std::move(pin)) {}
    explicit Impl(const std::filesystem::path& path) : directory(path), root(OpenRoot(path, false)) {}

    template <typename Visit>
    crypto::Sha256Digest ReadRecoveryTableBindings(const Visit& visit) const {
        NativeArtifactBindings bindings;
        bindings.Directory("", root);
        std::set<StoreId> epochs;
        const auto scan = [&](const Native& table, const std::filesystem::path& label, std::string_view name) {
            RequireNoPendingMetadataAt(table, label);
            const auto bytes = ReadManifestAt(table, label, false);
            if (!bytes) Damage("missing table manifest during group recovery table discovery");
            const auto manifest = ParseStoreManifest(*bytes);
            if (manifest.schema.pending) Damage("pending table schema needs metadata recovery before group recovery table discovery");
            RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
            if (manifest.commit_owner != scope) Damage("table manifest claims another commit owner scope");
            if (!epochs.insert(manifest.store_id).second) Damage("duplicate table epoch during group recovery table discovery");
            bindings.Manifest(*bytes);
            visit(table, label, name, manifest, bindings);
            if (ReadManifestAt(table, label, false) != bytes) Damage("table manifest changed during group recovery table discovery");
            RequireNoPendingMetadataAt(table, label);
        };

        if (scope.role == CommitOwnerRole::kStandalone) {
            scan(root, directory, {});
            return bindings.Finish();
        }

        RequireNoPendingMetadataAt(root, directory);
        const auto manifest_bytes = ReadManifestAt(root, directory, true);
        if (!manifest_bytes) Damage("missing catalog manifest during group recovery table discovery");
        const auto manifest = ParseDataDirManifest(*manifest_bytes);
        RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
        if (manifest.commit_owner != scope) Damage("catalog manifest claims another commit owner scope");
        bindings.Manifest(*manifest_bytes);
        const auto require_no_swap = [&] {
            const auto name = std::string(kTableSwapPendingFileName);
            if (OpenChild(root, name, false, false, false, true, directory / name))
                Damage("pending swap needs metadata recovery before group recovery table discovery");
        };
        require_no_swap();

        const auto label = directory / "tables";
        const auto tables = OpenChild(root, "tables", true, false, false, true, label);
        if (tables) {
            bindings.Directory("tables", tables);
            for (const auto& name : ManagedTableNames(tables, true)) {
                const auto table = OpenChild(tables, name, true, false, false, false, label / name);
                bindings.Directory(name, table);
                scan(table, label / name, name);
                RequireChildBinding(tables, table, name, true, label / name);
            }
            RequireChildBinding(root, tables, "tables", true, label);
        }
        require_no_swap();
        RequireNoPendingMetadataAt(root, directory);
        if (ReadManifestAt(root, directory, true) != manifest_bytes) Damage("catalog manifest changed during group recovery table discovery");
        return bindings.Finish();
    }

    template <typename Verify>
    void WithRecoveryProofTable(std::string_view table, const CommitOwnerCoverageKey& key, const Verify& verify) const {
        RequireNoPendingMetadataAt(root, directory);
        const auto verify_table = [&](const Native& native_table, const std::filesystem::path& label) {
            RequireNoPendingMetadataAt(native_table, label);
            const auto bytes = ReadManifestAt(native_table, label, false);
            if (!bytes) Damage("missing recovery proof table manifest");
            const auto manifest = ParseStoreManifest(*bytes);
            RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
            if (manifest.commit_owner != scope || manifest.store_id != key.table_epoch || manifest.geometry.dims != key.dims)
                Damage("recovery proof table scope, epoch or dimensions differ");
            if (manifest.schema.pending) Damage("pending table schema needs metadata recovery before proof admission");
            const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
            verify(native_table, label, manifest, geometry);
            if (ReadManifestAt(native_table, label, false) != bytes) Damage("table manifest changed during proof admission");
            RequireNoPendingMetadataAt(native_table, label);
        };
        if (scope.role == CommitOwnerRole::kStandalone) {
            if (!table.empty()) Damage("standalone recovery proof takes no managed table name");
            verify_table(root, directory);
            return;
        }

        if (!IsTableDirectoryName(table)) Damage("invalid managed table name for recovery proof");
        const auto catalog_bytes = ReadManifestAt(root, directory, true);
        if (!catalog_bytes) Damage("missing catalog manifest during proof admission");
        const auto catalog = ParseDataDirManifest(*catalog_bytes);
        RequireOpenableFeatures(catalog.features, AccessMode::kReadWrite);
        if (catalog.commit_owner != scope) Damage("catalog claims another commit owner scope");
        const auto require_no_swap = [&] {
            const auto name = std::string(kTableSwapPendingFileName);
            if (OpenChild(root, name, false, false, false, true, directory / name))
                Damage("pending swap needs metadata recovery before proof admission");
        };
        require_no_swap();

        const auto label = directory / "tables";
        const auto tables = OpenChild(root, "tables", true, false, false, false, label);
        const auto name = std::string(table);
        const auto native_table = OpenChild(tables, name, true, false, false, false, label / name);
        verify_table(native_table, label / name);
        RequireChildBinding(tables, native_table, name, true, label / name);
        RequireChildBinding(root, tables, "tables", true, label);
        require_no_swap();
        RequireNoPendingMetadataAt(root, directory);
        if (ReadManifestAt(root, directory, true) != catalog_bytes) Damage("catalog manifest changed during proof admission");
    }

    template <typename Visit>
    crypto::Sha256Digest ReadHistoryBindings(const CommitOwnerRecoveryInventory& inventory, const Visit& visit,
        CommitOwnerProofBindings* proofs = nullptr) const {
        NativeArtifactBindings bindings;
        const auto label = directory / kHistory;
        const auto history = OpenChild(root, kHistory, true, false, false, true, label);
        if (!history) {
            if (!inventory.history.empty()) Damage("missing selected history epoch namespace");
            return bindings.Finish();
        }
        bindings.Directory(kHistory, history);
        std::map<std::string, const CommitOwnerHistoryEpoch*> expected;
        for (const auto& epoch : inventory.history) expected.emplace(Hex(epoch.epoch), &epoch);
        std::set<std::string> seen;
        VisitNativeChildren(history, [](std::string_view name) { return name != "." && name != ".."; },
            [&](const std::string& name, bool is_directory, bool redirected) {
                if (!expected.contains(name) || !is_directory || redirected || !seen.insert(name).second)
                    Damage("unclaimed history epoch entry");
            });
        if (seen.size() != expected.size()) Damage("missing selected history epoch");
        for (const auto& [name, entry] : expected) {
            const auto path = label / name;
            const auto epoch = OpenChild(history, name, true, false, false, false, path);
            bindings.Directory(name, epoch);
            WithHistoryManifest(epoch, path, *entry, [&](const StoreManifest& manifest, const Geometry&) {
                visit(epoch, path, name, manifest, bindings);
            }, proofs, &bindings);
            RequireChildBinding(history, epoch, name, true, path);
        }
        RequireChildBinding(root, history, kHistory, true, label);
        return bindings.Finish();
    }

    template <typename Verify>
    void WithHistoryManifest(const Native& epoch, const std::filesystem::path& path, const CommitOwnerHistoryEpoch& entry,
        const Verify& verify, CommitOwnerProofBindings* proofs, NativeArtifactBindings* scan = nullptr) const {
        RequireNoPendingMetadataAt(epoch, path);
        const auto manifest_name = std::string(kStoreManifestFileName);
        const auto manifest_path = path / manifest_name;
        const auto file = OpenChild(epoch, manifest_name, false, false, false, false, manifest_path);
        if (entry.manifest_bytes > kStoreManifestMaxSize || Extent(file) != entry.manifest_bytes)
            Damage("history manifest measured extent differs");
        std::vector<std::uint8_t> bytes(static_cast<std::size_t>(entry.manifest_bytes));
        ReadAt(file, 0U, bytes);
        if (crypto::Sha256Of(bytes) != entry.manifest_sha256) Damage("history manifest raw digest differs");
        const auto manifest = ParseStoreManifest(bytes);
        RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite);
        if (manifest.commit_owner != scope || manifest.store_id != entry.epoch || manifest.schema.pending)
            Damage("history manifest owner, epoch or schema differs");
        if (scan) {
            (void)scan->File("history manifest", kStoreManifestFileName, file);
            scan->Manifest(bytes);
        }
        BindProof(proofs, manifest_path, file, entry.manifest_bytes, entry.manifest_bytes, entry.manifest_sha256);
        verify(manifest, Geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema));
        RequireChildBinding(epoch, file, manifest_name, false, manifest_path);
        RequireProofBytes(file, entry.manifest_bytes, entry.manifest_bytes, entry.manifest_sha256);
        RequireNoPendingMetadataAt(epoch, path);
    }

    template <typename Verify>
    void WithHistoryTable(const CommitOwnerHistoryEpoch& entry, const CommitOwnerCoverageKey& key,
        const Verify& verify, CommitOwnerProofBindings* proofs) const {
        const auto label = directory / kHistory;
        const auto history = OpenChild(root, kHistory, true, false, false, false, label);
        const auto name = Hex(entry.epoch);
        const auto path = label / name;
        const auto epoch = OpenChild(history, name, true, false, false, false, path);
        WithHistoryManifest(epoch, path, entry, [&](const StoreManifest& manifest, const Geometry& geometry) {
            if (manifest.geometry.dims != key.dims) Damage("history proof dimensions differ");
            verify(epoch, path, manifest, geometry);
        }, proofs);
        RequireChildBinding(history, epoch, name, true, path);
        RequireChildBinding(root, history, kHistory, true, label);
    }

    Native ObjectDirectory() const {
        auto opened = OpenChild(root, kObjects, true, writable, false, false, directory / kObjects);
        auto marker = OpenChild(opened, kMarker, false, false, false, false, directory / kObjects / kMarker);
        const auto bytes = ReadChecked(marker, scope, CommitOwnerObjectKind::kRoot);
        CommitOwnerRoot inactive; inactive.scope = scope;
        const auto expected = SerializeCommitOwnerRoot(inactive);
        if (!std::equal(bytes.begin(), bytes.end(), expected.begin(), expected.end())) Damage("namespace scope marker mismatch");
        return opened;
    }
    void EnsureNamespace() {
        if (objects) return;
        CheckCreationCapability(root);
        auto opened = OpenChild(root, kObjects, true, true, false, true, directory / kObjects);
        if (!opened) opened = OpenChild(root, kObjects, true, true, true, false, directory / kObjects);
        SyncDirectory(root, directory);
        CheckCreationCapability(opened);
        auto marker = OpenChild(opened, kMarker, false, true, false, true, directory / kObjects / kMarker);
        CommitOwnerRoot inactive; inactive.scope = scope;
        const auto bytes = SerializeCommitOwnerRoot(inactive);
        if (!marker) {
            CheckUninitializedDirectory(opened);
            const auto temporary = std::string(".owner-marker-") + Hex(crypto::RandomBytes(16U));
            auto source = OpenChild(opened, temporary, false, true, true, false, directory / kObjects / temporary);
            WriteAll(source, bytes);
            const auto installed = Publish(opened, source, temporary, kMarker, directory / kObjects / temporary);
            marker = OpenChild(opened, kMarker, false, true, false, false, directory / kObjects / kMarker);
            if (installed && !SameObject(source.get(), marker.get())) Damage("namespace marker generation substituted");
        }
        const auto actual = ReadChecked(marker, scope, CommitOwnerObjectKind::kRoot);
        if (!std::equal(actual.begin(), actual.end(), bytes.begin(), bytes.end())) Damage("namespace scope marker mismatch");
        SyncFile(marker, directory / kObjects / kMarker);
        SyncDirectory(opened, directory / kObjects);
        objects = std::move(opened);
    }
    CommitOwnerStagedArtifact Stage(CommitOwnerObjectKind kind, std::span<const std::uint8_t> bytes,
        const std::optional<CommitJournalContext>& context = {}) {
        if (!writable) Damage("read-only artifact view cannot stage objects");
        const auto reference = Reference(kind, bytes);
        EnsureNamespace();
        const auto leaf = Hex(reference.sha256);
        auto existing = OpenChild(objects, leaf, false, true, false, true, directory / kObjects / leaf);
        bool installed = false;
        if (!existing) {
            const auto temporary = std::string(kTemporary) + Hex(crypto::RandomBytes(16U));
            auto source = OpenChild(objects, temporary, false, true, true, false, directory / kObjects / temporary);
            WriteAll(source, bytes);
            installed = Publish(objects, source, temporary, leaf, directory / kObjects / temporary);
            existing = OpenChild(objects, leaf, false, true, false, false, directory / kObjects / leaf);
            if (installed && !SameObject(source.get(), existing.get())) Damage("published native generation substituted");
            const auto actual = ReadAdmitted(existing, scope, reference, context);
            if (!std::equal(actual.begin(), actual.end(), bytes.begin(), bytes.end())) Damage("published bytes mismatch");
            source.CloseChecked();
        } else {
            const auto actual = ReadAdmitted(existing, scope, reference, context);
            if (!std::equal(actual.begin(), actual.end(), bytes.begin(), bytes.end())) Damage("existing object mismatch");
        }
        SyncFile(existing, directory / kObjects / leaf);
        existing.CloseChecked();
        SyncDirectory(objects, directory / kObjects);
        return {reference, installed};
    }
    void CheckJournalContext(const CommitJournalContext& context) const {
        (void)CommitJournalLeafName(context);
        if (context.directory_id != scope.directory_id) Damage("journal context directory mismatch");
    }
    CommitGroupJournalFile CreateJournal(const CommitJournalContext& context) {
        if (!writable) Damage("read-only artifact view cannot create a journal");
        CheckJournalContext(context);
        const auto leaf = CommitJournalLeafName(context);
        const auto journals = directory / kJournals;
        const auto header = SerializeCommitJournalHeader(context);
        CheckCreationCapability(root);
        // Every handle that is synced here is opened with write rights for Windows.
        auto opened = OpenChild(root, kJournals, true, true, false, true, journals);
        if (!opened) opened = OpenChild(root, kJournals, true, true, true, false, journals);
        SyncDirectory(root, directory);
        CheckCreationCapability(opened);
        if (OpenChild(opened, leaf, false, false, false, true, journals / leaf)) Damage("journal generation already exists");
        const auto temporary = std::string(kJournalTemporary) + Hex(crypto::RandomBytes(16U));
        auto source = OpenChild(opened, temporary, false, true, true, false, journals / temporary);
        WriteAll(source, header);
        if (!Publish(opened, source, temporary, leaf, journals / temporary)) Damage("journal generation already exists");
        auto file = OpenChild(opened, leaf, false, true, false, false, journals / leaf);
        std::array<std::uint8_t, kCommitJournalHeaderBytes> actual{};
        if (SameObject(source.get(), file.get()) && Extent(file) == actual.size()) ReadAt(file, 0U, actual);
        if (actual != header || Extent(file) != actual.size()) Damage("journal generation substituted");
        SyncFile(file, journals / leaf);
        source.CloseChecked();
        SyncDirectory(opened, journals);
        auto state = std::make_unique<CommitGroupJournalFile::Impl>();
        state->context = context; state->label = journals / leaf;
        state->directory = std::move(opened); state->file = std::move(file);
        state->writable = true; state->end = kCommitJournalHeaderBytes;
        return CommitGroupJournalFile(std::move(state));
    }
    CommitGroupJournalFile OpenJournal(const CommitJournalContext& context, bool write) const {
        CheckJournalContext(context);
        const auto leaf = CommitJournalLeafName(context);
        const auto journals = directory / kJournals;
        auto opened = OpenChild(root, kJournals, true, write, false, false, journals);
        auto file = OpenChild(opened, leaf, false, write, false, false, journals / leaf);
        const auto expected = SerializeCommitJournalHeader(context);
        std::array<std::uint8_t, kCommitJournalHeaderBytes> actual{};
        if (Extent(file) < actual.size()) Damage("journal is shorter than its header");
        ReadAt(file, 0U, actual);
        if (actual != expected) Damage("journal header does not match its generation");
        auto state = std::make_unique<CommitGroupJournalFile::Impl>();
        state->context = context; state->label = journals / leaf;
        state->directory = std::move(opened); state->file = std::move(file); state->writable = write;
        return CommitGroupJournalFile(std::move(state));
    }
    CommitOwnerStagedArtifact AdmitCanonicalInactive(bool create) {
        if (!writable) Damage("read-only artifact view cannot install the canonical root");
        CommitOwnerRoot inactive; inactive.scope = scope;
        const auto bytes = SerializeCommitOwnerRoot(inactive);
        auto existing = OpenChild(root, kRoot, false, true, false, true, directory / kRoot);
        bool installed = false;
        Native source;
        if (!existing) {
            if (!create) Damage("canonical owner root is missing");
            CheckCreationCapability(root);
            const auto temporary = std::string(kRootTemporary) + Hex(crypto::RandomBytes(16U));
            source = OpenChild(root, temporary, false, true, true, false, directory / temporary);
            WriteAll(source, bytes);
            installed = Publish(root, source, temporary, kRoot, directory / temporary);
            existing = OpenChild(root, kRoot, false, true, false, false, directory / kRoot);
            if (installed && !SameObject(source.get(), existing.get())) Damage("canonical root generation substituted");
        }
        RequireExactRoot(existing, bytes);
        // Matching visible bytes do not prove that an earlier installer finished its syncs.
        SyncFile(existing, directory / kRoot);
        source.CloseChecked();
        SyncDirectory(root, directory);
        return {Reference(CommitOwnerObjectKind::kRoot, bytes), installed};
    }
};

CommitOwnerArtifactIo::CommitOwnerArtifactIo(const std::filesystem::path& directory, const CommitOwnerScope& scope)
    : impl_(std::make_unique<Impl>(directory, scope, false)) {}

CommitOwnerArtifactIo::CommitOwnerArtifactIo(const std::filesystem::path& directory, const CommitOwnerScope& scope,
    const ProcessLock& lock, bool allow_multiple_processes) {
    if (allow_multiple_processes || std::filesystem::weakly_canonical(directory) != lock.data_dir_)
        Damage("incompatible exclusive writer scope");
    auto owned = std::make_unique<Impl>(directory, scope, true);
#ifdef _WIN32
    const auto original_root = reinterpret_cast<HANDLE>(lock.NativeRootForArtifacts());
#else
    const auto original_root = static_cast<int>(lock.NativeRootForArtifacts());
#endif
    if (original_root == kInvalid || !SameObject(owned->root.get(), original_root))
        Damage("exclusive writer root generation mismatch");
    auto lock_directory = OpenChild(owned->root, ".chunkdb.lock", true, false, false, false,
        directory / ".chunkdb.lock");
    auto lock_file = OpenChild(lock_directory, "writer.lock", false, false, false, false,
        directory / ".chunkdb.lock/writer.lock", true);
#ifdef _WIN32
    const auto native_lock = static_cast<HANDLE>(lock.lock_handle_);
#else
    const auto native_lock = lock.lock_fd_;
#endif
    if (native_lock == kInvalid || !SameObject(lock_file.get(), native_lock)) Damage("exclusive writer identity mismatch");
    CheckCreationCapability(owned->root);
    // Refuse an unsupported native directory durability contract before mkdir.
    SyncDirectory(owned->root, directory);
    impl_ = std::move(owned);
}
CommitOwnerArtifactIo::~CommitOwnerArtifactIo() = default;
CommitOwnerArtifactIo::CommitOwnerArtifactIo(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

std::shared_ptr<CommitOwnerArtifactIo> CommitOwnerArtifactIo::OpenBootstrapDirectory(const std::filesystem::path& directory) {
    return std::shared_ptr<CommitOwnerArtifactIo>(new CommitOwnerArtifactIo(std::make_unique<Impl>(directory)));
}

std::optional<std::vector<std::uint8_t>> CommitOwnerArtifactIo::ReadBootstrapBytes() const {
    const auto name = std::string(kCommitOwnerBootstrapName);
    auto file = OpenChild(impl_->root, name, false, false, false, true, impl_->directory / name);
    if (!file) return {};
    const auto extent = Extent(file);
    if (extent < 68U || extent > kMaxCommitOwnerBootstrapBytes) Damage("bootstrap measured extent");
    std::array<std::uint8_t, kCommitOwnerBootstrapHeaderBytes> header{}; ReadAt(file, 0U, header);
    const auto admitted = InspectCommitOwnerBootstrapHeader(header);
    if (extent != admitted.bytes) Damage("bootstrap declared extent mismatch");
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(extent));
    std::copy(header.begin(), header.end(), bytes.begin());
    ReadAt(file, header.size(), std::span(bytes).subspan(header.size()));
    if (Extent(file) != extent) Damage("bootstrap extent changed during read");
    return bytes;
}

void CommitOwnerArtifactIo::ValidateBootstrapTemporaries(const CommitOwnerBootstrapDecision& decision) const {
    std::string target;
    std::vector<std::uint8_t> empty_index;
    if (decision.kind == CommitOwnerBootstrapKind::kDirectory) {
        const auto manifest = ParseDataDirManifest(decision.manifest);
        if (manifest.commit_owner != std::optional(impl_->scope)) Damage("temporary directory owner scope");
        target = kDataDirManifestFileName;
    } else if (decision.kind == CommitOwnerBootstrapKind::kStandalone) {
        const auto manifest = ParseStoreManifest(decision.manifest);
        if (manifest.commit_owner != std::optional(impl_->scope)) Damage("temporary store owner scope");
        target = kStoreManifestFileName;
        std::ostringstream output;
        WriteIndexInventory(output, {.table_id = manifest.store_id, .dims = manifest.geometry.dims}, {});
        const auto text = output.str(); empty_index.assign(text.begin(), text.end());
    } else Damage("temporary creation kind");
    const auto admit = [&](const std::string& name) {
        bool candidate = false;
        for (const auto* family : {"chunkdb.manifest.tmp.", "table.manifest.tmp.", "chunkdb.index.tmp."})
            candidate = candidate || name.starts_with(family);
        if (!candidate) return;
        std::span<const std::uint8_t> expected;
        const auto manifest_prefix = target + ".tmp.";
        std::size_t at = 0U;
        if (name.starts_with(manifest_prefix)) { at = manifest_prefix.size(); expected = decision.manifest; }
        else if (!empty_index.empty() && name.starts_with("chunkdb.index.tmp.")) {
            at = std::string_view("chunkdb.index.tmp.").size(); expected = empty_index;
        } else Damage("temporary belongs to another creation target");
        for (unsigned part = 0U; part < 4U; ++part) {
            const auto end = name.find('.', at);
            const auto length = (end == std::string::npos ? name.size() : end) - at;
            if (length == 0U || length > 20U || (length > 1U && name[at] == '0') ||
                ((part == 3U) != (end == std::string::npos))) Damage("invalid creation temporary spelling");
            std::uint64_t value = 0U;
            for (std::size_t i = at; i < at + length; ++i) {
                if (name[i] < '0' || name[i] > '9') Damage("invalid creation temporary component");
                const auto digit = static_cast<unsigned>(name[i] - '0');
                if (value > (std::numeric_limits<std::uint64_t>::max() - digit) / 10U)
                    Damage("creation temporary component overflow");
                value = value * 10U + digit;
            }
            if ((part == 0U && (value == 0U || value > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()))) ||
                (part == 3U && value == 0U)) Damage("invalid creation temporary identity");
            if (end != std::string::npos) at = end + 1U;
        }
        const auto file = OpenChild(impl_->root, name, false, false, false, false, impl_->directory / name);
        const auto extent = Extent(file);
        if (extent > expected.size()) Damage("creation temporary exceeds its target");
        std::array<std::uint8_t, 64U * 1024U> buffer{};
        for (std::uint64_t offset = 0U; offset < extent;) {
            const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(), extent - offset));
            ReadAt(file, offset, std::span(buffer).first(count));
            if (!std::equal(buffer.begin(), buffer.begin() + static_cast<std::ptrdiff_t>(count),
                    expected.begin() + static_cast<std::ptrdiff_t>(offset))) Damage("creation temporary is not its exact target prefix");
            offset += count;
        }
        if (Extent(file) != extent) Damage("creation temporary extent changed");
    };
#ifdef _WIN32
    alignas(8) std::array<std::uint8_t, 64U * 1024U> buffer{};
    bool first = true;
    for (;;) {
        if (!GetFileInformationByHandleEx(impl_->root.get(), first ? FileIdBothDirectoryRestartInfo : FileIdBothDirectoryInfo,
                buffer.data(), static_cast<DWORD>(buffer.size()))) {
            const auto error = GetLastError();
            if (error == ERROR_NO_MORE_FILES) break;
            NativeError("enumerate pinned bootstrap temporaries", error);
        }
        first = false;
        std::size_t at = 0U;
        for (;;) {
            constexpr auto fixed = offsetof(FILE_ID_BOTH_DIR_INFO, FileName);
            if (at > buffer.size() - fixed) Damage("invalid bootstrap directory entry");
            const auto* entry = reinterpret_cast<const FILE_ID_BOTH_DIR_INFO*>(buffer.data() + at);
            const auto length = static_cast<std::size_t>(entry->FileNameLength);
            if (length % sizeof(WCHAR) != 0U || length > buffer.size() - at - fixed)
                Damage("invalid bootstrap directory name extent");
            std::string name;
            for (std::size_t i = 0U; i < length / sizeof(WCHAR); ++i)
                name.push_back(entry->FileName[i] > 127U ? static_cast<char>(0x80U) : static_cast<char>(entry->FileName[i]));
            admit(name);
            if (entry->NextEntryOffset == 0U) break;
            const auto next = static_cast<std::size_t>(entry->NextEntryOffset);
            if (next % 8U != 0U || next < fixed + length || next > buffer.size() - at - fixed)
                Damage("invalid bootstrap directory continuation");
            at += next;
        }
    }
#else
    const auto fd = ::openat(impl_->root.get(), ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) NativeError("open pinned bootstrap enumeration");
    auto* stream = ::fdopendir(fd);
    if (!stream) { const auto error = errno; (void)::close(fd); NativeError("enumerate pinned bootstrap directory", error); }
    struct CloseDirectory { void operator()(DIR* value) const noexcept { (void)::closedir(value); } };
    const std::unique_ptr<DIR, CloseDirectory> owned(stream);
    for (;;) {
        errno = 0;
        const auto* entry = ::readdir(stream);
        if (!entry) { if (errno != 0) NativeError("read pinned bootstrap directory"); break; }
        admit(entry->d_name);
    }
#endif
}

std::optional<std::vector<std::uint8_t>> CommitOwnerArtifactIo::ReadEmptyInventoryBytes() const {
    const auto name = std::string("chunkdb.index");
    auto file = OpenChild(impl_->root, name, false, false, false, true, impl_->directory / name);
    if (!file) return {};
    const auto extent = Extent(file);
    const auto expected = IndexInventoryFileBytes(IndexInventoryHeader{});
    if (extent != expected) Damage("creation inventory is not the exact empty extent");
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(extent)); ReadAt(file, 0U, bytes);
    if (Extent(file) != extent) Damage("creation inventory extent changed during read");
    return bytes;
}

void CommitOwnerArtifactIo::PublishBootstrapBytes(std::span<const std::uint8_t> bytes) {
    if (!impl_->writable) Damage("bootstrap publication requires an exclusive writer");
    const auto decision = ParseCommitOwnerBootstrapDecision(bytes);
    const auto scope = decision.kind == CommitOwnerBootstrapKind::kDirectory ?
        ParseDataDirManifest(decision.manifest).commit_owner : ParseStoreManifest(decision.manifest).commit_owner;
    if (!scope || *scope != impl_->scope) Damage("bootstrap publication scope mismatch");
    const auto leaf = std::string(kCommitOwnerBootstrapName);
    auto existing = OpenChild(impl_->root, leaf, false, true, false, true, impl_->directory / leaf);
    if (!existing) {
        const auto temporary = std::string(".owner-bootstrap-") + Hex(crypto::RandomBytes(16U));
        auto source = OpenChild(impl_->root, temporary, false, true, true, false, impl_->directory / temporary);
        WriteAll(source, bytes);
        const auto installed = Publish(impl_->root, source, temporary, leaf, impl_->directory / temporary);
        existing = OpenChild(impl_->root, leaf, false, true, false, false, impl_->directory / leaf);
        if (installed && !SameObject(source.get(), existing.get())) Damage("bootstrap native generation substituted");
    }
    if (Extent(existing) != bytes.size()) Damage("bootstrap decision already differs");
    std::vector<std::uint8_t> actual(bytes.size()); ReadAt(existing, 0U, actual);
    if (Extent(existing) != bytes.size() || !std::equal(actual.begin(), actual.end(), bytes.begin(), bytes.end()))
        Damage("bootstrap decision already differs");
    SyncFile(existing, impl_->directory / leaf);
    SyncDirectory(impl_->root, impl_->directory);
}

void CommitOwnerArtifactIo::SyncFeatureDecision(std::span<const std::uint8_t> bytes) {
    if (!impl_->writable) Damage("feature decision durability requires its exclusive writer");
    auto file = OpenChild(impl_->root, "chunkdb.feature.pending", false, true, false, false,
        impl_->directory / "chunkdb.feature.pending");
    if (Extent(file) != bytes.size()) Damage("feature decision extent changed");
    std::vector<std::uint8_t> actual(bytes.size()); ReadAt(file, 0U, actual);
    if (Extent(file) != bytes.size() || !std::equal(actual.begin(), actual.end(), bytes.begin(), bytes.end()))
        Damage("feature decision changed before owner publication");
    SyncFile(file, impl_->directory / "chunkdb.feature.pending");
    SyncDirectory(impl_->root, impl_->directory);
}

// Only bootstrap admission can call this; no caller supplies a root body.
void CommitOwnerArtifactIo::RequireRestoreGuard() const {
    constexpr std::array<std::uint8_t, 4U> expected{'C', 'K', 'R', 'I'};
    const auto label = impl_->directory / ".chunkdb.restore.incomplete";
    auto guard = OpenChild(impl_->root, ".chunkdb.restore.incomplete", false, false, false, false, label);
    if (Extent(guard) != expected.size()) Damage("restore guard extent");
    std::array<std::uint8_t, 4U> bytes{}; ReadAt(guard, 0U, bytes);
    if (bytes != expected || Extent(guard) != expected.size()) Damage("restore guard changed");
}

void CommitOwnerArtifactIo::RequireRestoreDirectory() const {
    bool matches = false;
    try { matches = MatchesDirectory(impl_->directory); }
    catch (const std::exception& error) { throw CommitOwnerRestoreOwnershipError(error.what()); }
    if (!matches) throw CommitOwnerRestoreOwnershipError("native directory generation changed");
}

void CommitOwnerArtifactIo::RewriteRestoredInactive(const CommitOwnerScope& source_scope,
    const CommitOwnerScope& destination_scope) {
    RequireRestoreDirectory();
    RequireRestoreGuard();
    auto previous = OpenChild(impl_->root, kRoot, false, true, false, false, impl_->directory / kRoot);
    CommitOwnerRoot source; source.scope = source_scope;
    const auto old_bytes = SerializeCommitOwnerRoot(source);
    if (ReadChecked(previous, source_scope, CommitOwnerObjectKind::kRoot) !=
        std::vector<std::uint8_t>(old_bytes.begin(), old_bytes.end())) Damage("copied source owner is not initial INACTIVE");
    SyncFile(previous, impl_->directory / kRoot);
    Native writable_root;
    bool matches = false;
    try {
        writable_root = OpenRoot(impl_->directory, true);
        matches = SameObject(writable_root.get(), impl_->root.get());
    } catch (const std::exception& error) { throw CommitOwnerRestoreOwnershipError(error.what()); }
    if (!matches) throw CommitOwnerRestoreOwnershipError("writable native directory generation changed");
    CheckCreationCapability(writable_root); SyncDirectory(writable_root, impl_->directory);
    CommitOwnerRoot destination; destination.scope = destination_scope;
    const auto bytes = SerializeCommitOwnerRoot(destination);
    const auto temporary = std::string(".owner-restore-") + Hex(crypto::RandomBytes(16U));
    auto staged = OpenChild(writable_root, temporary, false, true, true, false, impl_->directory / temporary);
    WriteAll(staged, bytes); SyncFile(staged, impl_->directory / temporary);
    RequireRestoreGuard();
    RequireRestoreDirectory();
    auto current = OpenChild(writable_root, kRoot, false, false, false, false, impl_->directory / kRoot);
    if (!SameObject(current.get(), previous.get()) || ReadChecked(current, source_scope, CommitOwnerObjectKind::kRoot) !=
        std::vector<std::uint8_t>(old_bytes.begin(), old_bytes.end())) Damage("copied source owner changed before publication");
    // The guarded copy has no serving reader; release our consumed source
    // handles before classic native replacement while retaining its directory.
    current.CloseChecked(); previous.CloseChecked();
    if (!Publish(writable_root, staged, temporary, kRoot, impl_->directory / temporary, true, false))
        Damage("private restored owner was not replaced");
    const auto installed = OpenChild(writable_root, kRoot, false, true, false, false, impl_->directory / kRoot);
    if (!SameObject(installed.get(), staged.get())) Damage("private restored owner generation substituted");
    const auto actual = ReadChecked(installed, destination_scope, CommitOwnerObjectKind::kRoot);
    if (!std::equal(actual.begin(), actual.end(), bytes.begin(), bytes.end())) Damage("private restored owner differs");
    SyncFile(installed, impl_->directory / kRoot);
    SyncDirectory(writable_root, impl_->directory);
}

std::shared_ptr<CommitOwnerArtifactIo> CommitOwnerArtifactIo::PinDirectories(std::span<const std::string> names) const {
    if (names.empty()) Damage("empty directory pin chain");
    const Native* parent = &impl_->root;
    Native current;
    auto label = impl_->directory;
    for (const auto& name : names) {
        label /= name;
        auto next = OpenChild(*parent, name, true, false, false, false, label, false, true);
        current = std::move(next); parent = &current;
    }
    return std::shared_ptr<CommitOwnerArtifactIo>(new CommitOwnerArtifactIo(
        std::make_unique<Impl>(label, impl_->scope, std::move(current))));
}

bool CommitOwnerArtifactIo::MatchesDirectory(const std::filesystem::path& directory) const {
    const auto current = OpenRoot(directory, false);
    return SameObject(impl_->root.get(), current.get());
}

void CommitOwnerArtifactIo::RequireNoPendingMetadata() const {
    RequireNoPendingMetadataAt(impl_->root, impl_->directory);
}

std::optional<std::vector<std::uint8_t>> CommitOwnerArtifactIo::ReadManifestBytes(bool directory) const {
    return ReadManifestAt(impl_->root, impl_->directory, directory);
}

std::vector<std::string> CommitOwnerArtifactIo::CatalogTableNames() const {
    const auto tables = OpenChild(impl_->root, "tables", true, false, false, true, impl_->directory / "tables", false, true);
    if (!tables) return {};
    return ManagedTableNames(tables);
}

CommitGroupScratchIo CommitOwnerArtifactIo::NewRecoveryScratch() { return MakeRecoveryScratch(); }

std::shared_ptr<CommitOwnerProofBindings> CommitOwnerArtifactIo::NewRecoveryProofBindings() const {
    return std::make_shared<CommitOwnerProofBindings>(impl_->directory);
}

void CommitOwnerArtifactIo::ValidateRecoveryProofBindings(const CommitOwnerProofBindings& bindings) const {
    bindings.Validate(impl_->root);
}

CommitGroupRecoveryNativeProofs CommitOwnerArtifactIo::ReadRecoveryNativeProofs(
    std::string_view table, const CommitGroupMember& member, CommitOwnerProofBindings* bindings) const {
    if (member.kind != CommitGroupMemberKind::kChanged ||
        (member.dims != 2U && member.dims != 3U) || (member.dims == 2U && member.coord.z != 0))
        Damage("native rollback proof requires a changed member with valid dimensions");
    if (member.certified_prefix.bytes > member.wal_before_bytes)
        Damage("certified pre-group WAL prefix exceeds the pre-group boundary");
    if (member.certified_prefix.bytes > std::numeric_limits<std::uint64_t>::max() / 8U)
        Damage("certified pre-group WAL prefix exceeds SHA-256 message limit");
    ValidateCommitGroupMember(member);
#ifdef CHUNKDB_FAILPOINTS
    if (rollback_anchor_observer) rollback_anchor_observer(member);
#endif
    CommitGroupRecoveryNativeProofs proofs;
    impl_->WithRecoveryProofTable(table, {member.table_epoch, member.dims, member.coord},
        [&](const Native& native_table, const std::filesystem::path& label, const StoreManifest& manifest, const Geometry& geometry) {
            RequireNoRecoveryWalIntents(native_table, label, geometry, member.coord, bindings);
            proofs = CheckRollbackProofs(native_table, label, manifest, geometry, member, {}, {}, bindings);
            RequireNoRecoveryWalIntents(native_table, label, geometry, member.coord, bindings);
        });
    return proofs;
}

void CommitOwnerArtifactIo::VerifyRecoveryCoordinateReplay(std::string_view table, const CommitGroupMember& member,
    const CommitGroupWalFrameVisitor& require_group, const CommitGroupWalBoundaryVisitor& visit_boundary,
    CommitOwnerProofBindings* bindings) const {
    if (!require_group || !visit_boundary)
        throw std::invalid_argument("recovery coordinate replay requires frame and boundary visitors");
    impl_->WithRecoveryProofTable(table, {member.table_epoch, member.dims, member.coord},
        [&](const Native& native_table, const std::filesystem::path& label, const StoreManifest& manifest, const Geometry& geometry) {
            RequireNoRecoveryWalIntents(native_table, label, geometry, member.coord, bindings);
            (void)CheckRollbackProofs(native_table, label, manifest, geometry, member, require_group, visit_boundary, bindings);
            RequireNoRecoveryWalIntents(native_table, label, geometry, member.coord, bindings);
        });
}

void CommitOwnerArtifactIo::ScanObservationWalGroups(std::string_view table, const CommitOwnerObservation& capsule,
    const CommitGroupWalFrameVisitor& visit) const {
    const auto& key = capsule.member.coverage;
    const auto& prefix = std::get<CommitOwnerObservationWal>(capsule.source).prefix;
    impl_->WithRecoveryProofTable(table, key,
        [&](const Native& native_table, const std::filesystem::path& label, const StoreManifest& manifest, const Geometry& geometry) {
            const auto path = ChunkWalPath(label, geometry, key.coord);
            const auto directory = path.parent_path();
            const auto large_name = directory.filename().string();
            const auto large = OpenChild(native_table, large_name, true, false, false, false, directory);
            const auto leaf = path.filename().string();
            const auto wal = OpenChild(large, leaf, false, false, false, false, path);
            const auto measured = Extent(wal);
            if (measured < prefix.bytes) Damage("observation WAL is shorter than its prefix");
            NativeFileInput buffer(wal, prefix.bytes);
            std::istream input(&buffer);
            input.exceptions(std::ios_base::badbit);
            const auto scan = ScanCommitGroupWal(input, prefix.bytes, geometry, key.coord, key.table_epoch, manifest.features, visit);
            if (scan.end != CommitGroupWalEnd::kComplete || scan.complete_bytes != prefix.bytes)
                Damage("observation WAL does not end at a complete boundary");
            if (scan.complete_sha256 != prefix.sha256) Damage("observation WAL prefix digest differs");
            RequireChildBinding(large, wal, leaf, false, path);
            RequireProofBytes(wal, measured, prefix.bytes, prefix.sha256);
            RequireChildBinding(native_table, large, large_name, true, directory);
        });
}

void CommitOwnerArtifactIo::VerifyRecoveryCut(std::string_view table, const CommitGroupRecoveryCut& cut,
    const CommitGroupWalFrameVisitor& require_group, CommitOwnerProofBindings* bindings) const {
    const auto& key = cut.coordinate;
    impl_->WithRecoveryProofTable(table, key,
        [&](const Native& native_table, const std::filesystem::path& label, const StoreManifest& manifest, const Geometry& geometry) {
            RequireNoRecoveryWalIntents(native_table, label, geometry, key.coord, bindings);
            const auto wal_path = ChunkWalPath(label, geometry, key.coord);
            const auto directory = wal_path.parent_path();
            const auto name = directory.filename().string();
            const auto large = OpenChild(native_table, name, true, false, false, false, directory);
            const auto wal_name = wal_path.filename().string();
            const auto wal = OpenChild(large, wal_name, false, false, false, false, wal_path);
            if (Extent(wal) != cut.measured_bytes ||
                (cut.remove ? cut.keep_bytes != 0U : cut.keep_bytes >= cut.measured_bytes))
                Damage("recovery cut extent differs");

            const auto index = ReadCommittedCoordinateEvidence(native_table, label, large, directory, geometry, key, bindings);
            const auto image_path = ChunkDataPath(label, geometry, key.coord);
            const auto image_name = image_path.filename().string();
            const auto image = OpenChild(large, image_name, false, false, false, true, image_path);
            ChunkState state;
            std::uint64_t schema = 0U;
            if (image) {
                const auto extent = Extent(image);
                NativeFileInput buffer(image, extent);
                std::istream input(&buffer);
                input.exceptions(std::ios_base::badbit);
                const auto raw = ReadChunkImageStream(input, extent, image_path, geometry, key.coord, key.table_epoch, manifest.features);
                auto checked = ParseChunkImage(raw, geometry, key.coord, key.table_epoch, manifest.features);
                schema = checked.schema_version;
                state = TakeImageState(checked);
                const auto digest = crypto::Sha256Of(raw);
                RequireProofBytes(image, extent, extent, digest);
                RequireChildBinding(large, image, image_name, false, image_path);
                BindProof(bindings, image_path, image, extent, extent, digest);
            } else BindProof(bindings, image_path, image);
            if (index.boundary && ApplyRetainedEmptyBase(geometry, *index.boundary, state.version, state.commit_time_ms,
                    schema, state.payload, state.presence_bitmap, state.vars, state.chunk_columns)) state.written = true;
            // Replay skips frames at or below the durable base. Removing a
            // frame from the WAL cannot undo effects already in that base.
            if (cut.first_removed_revision != 0U && state.version >= cut.first_removed_revision)
                Damage("recovery cut would leave a durable base at or beyond the first removed WAL revision");
            if (cut.keep_bytes != 0U) {
                NativeFileInput buffer(wal, cut.keep_bytes);
                std::istream input(&buffer);
                input.exceptions(std::ios_base::badbit);
                const auto proof = ReplayWalPrefixForEvidence(input, cut.keep_bytes, geometry, key.coord, key.table_epoch,
                    manifest.features, std::move(state), schema, require_group);
                RequireProofBytes(wal, cut.measured_bytes, cut.keep_bytes, proof.sha256);
            }
            RequireChildBinding(large, wal, wal_name, false, wal_path);
            RequireChildBinding(native_table, large, name, true, directory);
            RequireNoRecoveryWalIntents(native_table, label, geometry, key.coord, bindings);
        });
}

void CommitOwnerArtifactIo::VerifyImplicitRecoveryOwners(const CommitOwnerRoot& root, std::string_view table,
    const CommitGroupMember& member, bool live, const CommitGroupWalFrameVisitor& require_group,
    const std::function<void(const CommitGroupId&)>& rollback_owner, const std::function<void()>& feed_owner,
    CommitOwnerProofBindings* bindings) const {
    const auto objects = impl_->ObjectDirectory();
    const auto object_path = impl_->directory / kObjects;
    const CommitOwnerCoverageKey key{member.table_epoch, member.dims, member.coord};
    const RecoveryOwnerTrees trees(objects, object_path, impl_->scope, bindings);
    const auto leaf = trees.SelectCoverage(root, key);
    const auto& anchor = member.rollback_base;
    if (leaf && leaf->producer &&
        leaf->identity == CommitOwnerIdentity{anchor.revision, anchor.commit_time_ms, anchor.schema_version}) {
        if ((anchor.kind == CommitRollbackBaseKind::kImage && leaf->image ==
                CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, anchor.image_bytes, anchor.image_sha256}) ||
            (anchor.kind == CommitRollbackBaseKind::kRetainedEmpty && leaf->state == CommitOwnerCoverageState::kRetainedEmpty))
            rollback_owner(leaf->producer->group_id);
    }
    impl_->WithRecoveryProofTable(table, key,
        [&](const Native& native_table, const std::filesystem::path& label, const StoreManifest& manifest, const Geometry& geometry) {
            if ((manifest.features.incompat & kFeatureFeedSlots) == 0U) return;
            const auto name = std::string(kFeedSlotsFileName);
            const auto slots_path = label / name;
            const auto slots = OpenChild(native_table, name, false, false, false, true, slots_path);
            if (!slots) {
                BindProof(bindings, slots_path, slots);
                return;
            }
            const auto slots_bytes = Extent(slots);
            if (slots_bytes > kMaxFeedSlotRecordsBytes) Damage("implicit feed slot file extent exceeds its format ceiling");
            std::vector<std::uint8_t> bytes(static_cast<std::size_t>(slots_bytes));
            ReadAt(slots, 0U, bytes);
            const auto digest = crypto::Sha256Of(bytes);
            const auto records = ParseFeedSlotRecords(bytes, key.table_epoch, key.dims);
            CheckFeedOwnerSlotFormat(records, manifest.features);
            RequireProofBytes(slots, slots_bytes, slots_bytes, digest);
            RequireChildBinding(native_table, slots, name, false, slots_path);
            BindProof(bindings, slots_path, slots, slots_bytes, slots_bytes, digest);
            if (member.revision > records.durable_watermark) return;
            const auto slot = std::find_if(records.slots.begin(), records.slots.end(), [&](const FeedSlotRecord& value) {
                return !value.lost && value.written < member.revision;
            });
            if (slot == records.slots.end()) return;
            const auto archive_name = std::string(kFeedArchiveDirName);
            const auto archive_path = label / archive_name;
            const auto archive = OpenChild(native_table, archive_name, true, false, false, true, archive_path);
            std::string leaf_name;
            if (archive) {
                const auto names = VisitFeedWalNames(archive, [&](const std::string& candidate, bool is_directory, bool redirected) {
                    const auto range = ParseFeedArchiveWalName(candidate, key.dims);
                    if (range && range->coord == key.coord && range->first <= member.revision && member.revision <= range->last) {
                        if (is_directory || redirected || !leaf_name.empty()) Damage("ambiguous or redirected implicit feed archive");
                        leaf_name = candidate;
                    }
                });
                bindings->AddFeedWalNames(archive_path, names);
                RequireChildBinding(native_table, archive, archive_name, true, archive_path);
            } else bindings->RequireNoFeedArchive(archive_path);
            if (leaf_name.empty()) {
                if (!live) Damage("implicit feed owner lacks its live or archived GROUP frame");
            } else {
                const auto path = archive_path / leaf_name;
                const auto wal = OpenChild(archive, leaf_name, false, false, false, false, path);
                const auto extent = Extent(wal);
                CommitOwnerFeedEdge source;
                source.coverage = key;
                source.slots = {CommitOwnerNativeKind::kFeedSlots, slots_bytes, digest};
                std::copy(slot->name.begin(), slot->name.end(), source.slot_name.begin());
                source.slot_name_bytes = static_cast<std::uint8_t>(slot->name.size());
                source.source_ordinal = static_cast<std::uint64_t>(slot - records.slots.begin());
                source.frame_offset = member.frame_offset;
                source.frame_bytes = member.frame_bytes;
                source.frame_sha256 = member.frame_sha256;
                source.archive = {CommitOwnerNativeKind::kWalPrefix, extent, HashNativeBytes(wal, extent)};
                CheckFeedOwner(native_table, label, manifest, geometry, source, member, require_group, bindings);
                RequireChildBinding(archive, wal, leaf_name, false, path);
            }
            feed_owner();
        });
    RequireChildBinding(impl_->root, objects, kObjects, true, object_path);
}

bool CommitOwnerArtifactIo::VerifyObservationSource(std::string_view table, const CommitOwnerObservation& capsule,
    const CommitGroupWalFrameVisitor& require_group, CommitOwnerProofBindings* bindings, bool admit_short_wal) const {
    bool complete = false;
    impl_->WithRecoveryProofTable(table, capsule.member.coverage,
        [&](const Native& native_table, const std::filesystem::path& label, const StoreManifest& manifest, const Geometry& geometry) {
            complete = CheckObservationSource(native_table, label, manifest, geometry, capsule, require_group, bindings, admit_short_wal);
        });
    return complete;
}

std::optional<CommitOwnerSelectedObservation> CommitOwnerArtifactIo::ReadSelectedObservation(
    const CommitOwnerRoot& root, const CommitOwnerMemberKey& key) const {
    RequireNoPendingMetadata();
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    auto selected = RecoveryOwnerTrees(objects, label, impl_->scope).SelectObservation(root, key);
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    RequireNoPendingMetadata();
    return selected;
}

CommitOwnerObservation CommitOwnerArtifactIo::ReadRecoveryObservation(const CommitOwnerRoot& root,
    const CommitOwnerMemberKey& key, const CommitOwnerObjectRef& admitted_ref, CommitOwnerProofBindings* bindings) const {
    CheckReference(admitted_ref, CommitOwnerObjectKind::kObservation);
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    const auto leaf = Hex(admitted_ref.sha256);
    const auto path = label / leaf;
    const auto file = OpenChild(objects, leaf, false, false, false, false, path);
    auto capsule = ParseCommitOwnerObservation(
        ReadChecked(file, impl_->scope, CommitOwnerObjectKind::kObservation, admitted_ref, root.generation),
        impl_->scope, root.generation, key);
    RequireChildBinding(objects, file, leaf, false, path);
    BindProof(bindings, path, file, admitted_ref.bytes, admitted_ref.bytes, admitted_ref.sha256);
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    return capsule;
}

std::optional<CommitOwnerObservation> CommitOwnerArtifactIo::ReadSuffixRecoveryObservation(const CommitOwnerRoot& root,
    const CommitOwnerMemberValue& member, CommitOwnerProofBindings* bindings) const {
    const auto objects = impl_->ObjectDirectory();
    const auto directory = impl_->directory / kObjects;
    const auto leaf = Hex(member.decision_sha256) + "-" + std::to_string(member.ordinal) + ".observation";
    const auto path = directory / leaf;
    const auto file = OpenChild(objects, leaf, false, false, false, true, path);
    if (!file) {
        BindProof(bindings, path, file);
        return {};
    }
    const auto bytes = ReadChecked(file, root.scope, CommitOwnerObjectKind::kObservation, {}, root.generation);
    auto capsule = ParseCommitOwnerObservation(bytes, root.scope, root.generation, {member.group_id, member.ordinal});
    auto expected = member;
    expected.generation = capsule.member.generation;
    ValidateCommitOwnerObservationBinding(capsule, expected);
    const auto digest = crypto::Sha256Of(bytes);
    RequireProofBytes(file, bytes.size(), bytes.size(), digest);
    RequireChildBinding(objects, file, leaf, false, path);
    BindProof(bindings, path, file, bytes.size(), bytes.size(), digest);
    RequireChildBinding(impl_->root, objects, kObjects, true, directory);
    return capsule;
}

void CommitOwnerArtifactIo::VerifySelectedRecoveryDependency(const CommitOwnerRoot& root, const CommitGroupJournalFile& journal,
    const CommitJournalRecord& decision, const std::optional<CommitOwnerJournalRecord>& certified_receipt) const {
    RequireNoPendingMetadata();
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    const RecoveryOwnerTrees trees(objects, label, impl_->scope);
    if (const auto selected = trees.SelectGroup(root, decision.group)) {
        if (selected->decision_sha256 != decision.sha256)
            Damage("selected dependency conflicts with the certified journal decision");
        const auto* source = std::get_if<CommitOwnerJournalRecord>(&selected->source);
        if (!source || source->kind != CommitRecordKind::kDecision)
            Damage("selected dependency source needs journal decision admission");
        const CommitOwnerJournalRecord expected{journal.context(), decision.kind, decision.offset, decision.bytes, decision.sha256};
        if (*source != expected) Damage("selected dependency source differs from the certified journal decision");
        const auto cut = root.reference_replay.bytes;
        if (source->offset > cut || source->bytes > cut - source->offset)
            Damage("selected dependency source is past the reference replay cut");
        if (selected->durability == CommitOwnerDurabilityProof::kCompleteCoverage)
            Damage("selected dependency needs checkpoint durability admission");
        if (selected->receipt && selected->receipt != certified_receipt)
            Damage("selected dependency receipt differs from the certified journal");
        trees.VerifyDependencyMembers(*selected, journal.ReadRecoveryDecision(decision), decision.sha256);
    }
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    RequireNoPendingMetadata();
}

std::optional<CommitOwnerCoverageValue> CommitOwnerArtifactIo::VerifySelectedCoverage(
    const CommitOwnerRoot& root, std::string_view table, const CommitOwnerCoverageKey& key,
    const std::function<void(const CommitOwnerGroupValue&, const CommitOwnerMemberValue&)>& verify_decision) const {
    RequireNoPendingMetadata();
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    const RecoveryOwnerTrees trees(objects, label, impl_->scope);
    auto selected = trees.SelectCoverage(root, key);
    if (selected) {
        impl_->WithRecoveryProofTable(table, key, [&](const Native& native_table, const std::filesystem::path& table_path,
            const StoreManifest& manifest, const Geometry& geometry) {
            CheckCoverageSource(native_table, table_path, manifest, geometry, *selected);
            trees.VerifyCoverageReferences(root, *selected, verify_decision);
        });
    }
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    RequireNoPendingMetadata();
    return selected;
}

void CommitOwnerArtifactIo::VerifyCoverageOwnership(const CommitOwnerRoot& root) const {
    RequireNoPendingMetadata();
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    const auto scratch = MakeRecoveryScratch();
    RecoveryOwnerTrees(objects, label, impl_->scope).VerifyCoverageOwnership(root, scratch);
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    RequireNoPendingMetadata();
}

void CommitOwnerArtifactIo::WithRecoveryIdInventory(const CommitOwnerRoot& root,
    const std::function<void(const CommitIdInventoryHeader&, std::span<const std::uint8_t>)>& verify,
    CommitOwnerProofBindings* bindings) const {
    RequireNoPendingMetadata();
    CheckReference(root.id_inventory, CommitOwnerObjectKind::kIdInventory);
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    const auto leaf = Hex(root.id_inventory.sha256);
    const auto file = OpenChild(objects, leaf, false, false, false, false, label / leaf);
    const auto bytes = ReadAdmitted(file, impl_->scope, root.id_inventory, root.reference_context);
    const auto ids = InspectCommitIdInventoryHeader(std::span(bytes).first(kCommitIdInventoryHeaderBytes), root.reference_context);
    BindProof(bindings, label / leaf, file, ids.record_bytes, ids.record_bytes, root.id_inventory.sha256);
    verify(ids, bytes);
#ifdef CHUNKDB_FAILPOINTS
    if (id_inventory_recheck_observer) id_inventory_recheck_observer();
#endif
    RequireChildBinding(objects, file, leaf, false, label / leaf);
    RequireProofBytes(file, ids.record_bytes, ids.record_bytes, root.id_inventory.sha256);
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    RequireNoPendingMetadata();
}

void CommitOwnerArtifactIo::VerifyCheckpointCoverage(const CommitOwnerRoot& root,
    const CommitOwnerDecisionProof& with_decision, const CommitIdInventoryHeader& ids,
    std::span<const std::uint8_t> id_bytes, const CommitOwnerCheckpointVisitors& visits,
    crypto::Sha256Digest* admitted_tables, CommitOwnerProofBindings* bindings,
    const CommitOwnerHistoricalRootVisitor& historical_root, bool historical) const {
    if (!with_decision) throw std::invalid_argument("checkpoint coverage requires a checked decision reader");
    RequireNoPendingMetadata();
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    const auto scratch = MakeRecoveryScratch();
    std::map<StoreId, std::string> tables;
    const auto table_binding = impl_->ReadRecoveryTableBindings([&](const Native&, const std::filesystem::path&,
        std::string_view name, const StoreManifest& manifest, NativeArtifactBindings&) {
        tables.emplace(manifest.store_id, name);
    });
    const RecoveryOwnerTrees trees(objects, label, impl_->scope, bindings);
    const auto recovery = trees.ReadRecoveryInventory(root);
    std::map<StoreId, const CommitOwnerHistoryEpoch*> history;
    for (const auto& epoch : recovery.history) {
        if (tables.contains(epoch.epoch)) Damage("history epoch is also a managed table");
        history.emplace(epoch.epoch, &epoch);
    }
    crypto::Sha256Digest history_binding{};
    if (!historical) {
        history_binding = impl_->ReadHistoryBindings(recovery,
            [](const auto&, const auto&, const auto&, const auto&, const auto&) {}, bindings);
    }
    std::set<StoreId> witnessed_history;
    VisitCommitIdEntries(id_bytes, ids.context, [&](std::uint64_t offset, std::span<const std::uint8_t> bytes,
        const CommitIdEntry& entry) {
        trees.VerifyRetainedId(root, ids, offset, bytes, entry, with_decision);
    });
    std::uint64_t remaining_ids = ids.entry_count;
    const auto with_table = [&](const CommitOwnerCoverageKey& key, const auto& verify) {
        const auto table = tables.find(key.table_epoch);
        if (table != tables.end()) {
            impl_->WithRecoveryProofTable(table->second, key, verify);
        } else {
            const auto epoch = history.find(key.table_epoch);
            if (epoch == history.end()) Damage("checkpoint coverage epoch has no admitted managed table or history witness");
            impl_->WithHistoryTable(*epoch->second, key, verify, bindings);
            witnessed_history.insert(key.table_epoch);
        }
    };
    using TransitionLinks = group_scratch::Index<40U, 65U>;
    const auto transition_scratch = MakeRecoveryScratch();
    group_scratch::Records transition_records(transition_scratch);
    TransitionLinks transition_links(transition_records);
    const auto link_key = [](const CommitOwnerTransitionEdge& edge) {
        TransitionLinks::Key key{};
        std::copy(edge.source.sha256.begin(), edge.source.sha256.end(), key.begin());
        group_scratch::Store(key, 32U, edge.participant_ordinal);
        return key;
    };
    const auto link_value = [](const CommitOwnerTransitionEdge& edge, const CommitOwnerGroupValue& group) {
        TransitionLinks::Value value{};
        std::copy(group.group_id.begin(), group.group_id.end(), value.begin());
        std::copy(group.decision_sha256.begin(), group.decision_sha256.end(), value.begin() + 16U);
        group_scratch::Store(value, 48U, edge.source_generation);
        group_scratch::Store(value, 56U, edge.source.bytes);
        value[64] = static_cast<std::uint8_t>(edge.source.kind);
        return value;
    };
    const auto add_link = [&](const CommitOwnerObjectRef& ref, std::uint64_t generation, std::uint64_t ordinal,
        const CommitOwnerGroupValue& group) {
        const CommitOwnerTransitionEdge edge{ref, generation, ordinal};
        trees.CheckTransitionLink(group, edge);
        transition_links.Put(link_key(edge), link_value(edge, group));
    };
    if (historical) {
        const auto inventory = ReadJournalInventory(root.journal_inventory);
        const auto inventory_name = Hex(inventory.reference.sha256);
        const auto inventory_path = label / inventory_name;
        const auto inventory_file = OpenChild(objects, inventory_name, false, false, false, false, inventory_path);
        RequireProofBytes(inventory_file, inventory.reference.bytes, inventory.reference.bytes, inventory.reference.sha256);
        BindProof(bindings, inventory_path, inventory_file, inventory.reference.bytes, inventory.reference.bytes, inventory.reference.sha256);
        auto journal = OpenJournalReadOnly(inventory.value.context);
        const auto& native = journal.impl_->file;
        const auto extent = journal.MeasuredBytes();
        const auto journal_digest = HashNativeBytes(native, extent);
        RequireProofBytes(native, extent, inventory.value.certified.bytes, inventory.value.certified.sha256);
        RequireProofBytes(native, extent, extent, journal_digest);
        RequireChildBinding(journal.impl_->directory, native, CommitJournalLeafName(journal.context()), false, journal.impl_->label);
        BindProof(bindings, journal.impl_->label, native, extent, extent, journal_digest);
    }
    for (const auto& ref : recovery.transitions) {
        if (ref.kind == CommitOwnerObjectKind::kReplacementPlan) {
            const auto plan = trees.ReadReplacement(ref, root.generation);
            const auto before = trees.ReadRoot(plan.previous, plan.generation - 1U);
            const auto after = trees.ReadRoot(plan.final, plan.generation + 1U);
            if (after.generation >= root.generation)
                Damage("selected replacement plan must precede the selecting root");
            auto pending = before;
            pending.state = CommitOwnerState::kPending;
            pending.generation = plan.generation;
            pending.previous_root = plan.previous;
            pending.replacement_plan = ref;
            const CommitOwnerPlanProof proof{root.scope, ref, plan.previous, plan.final, before, after};
            ValidateCommitOwnerRootSuccessor(before, pending, proof);
            ValidateCommitOwnerRootSuccessor(pending, after, proof);
            if (plan.participants.empty() &&
                (before.coverage_tree != after.coverage_tree ||
                    (before.journal_inventory == after.journal_inventory && before.id_inventory == after.id_inventory &&
                        before.reference_context == after.reference_context && before.reference_replay == after.reference_replay)))
                Damage("metadata-only replacement must change a journal, ID or reference selection with unchanged coverage");
            trees.VerifyReplacementCoverage(before, after, plan);
            if (!historical_root) Damage("replacement depends on unadmitted historical owner roots");
            historical_root(plan.previous);
            historical_root(plan.final);
            for (std::size_t i = 0U; i < plan.participants.size(); ++i) {
                const auto& participant = plan.participants[i];
                const auto group = trees.SelectGroup(root, participant.group);
                if (!group || group->decision_sha256 != participant.decision_sha256)
                    Damage("replacement participant has no matching selected decision");
                const auto old_leaf = trees.SelectCoverage(before, participant.coverage);
                const auto new_leaf = trees.SelectCoverage(after, participant.coverage);
                const auto leaf_ref = [](const std::optional<CommitOwnerCoverageValue>& leaf) {
                    return leaf ? Reference(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(*leaf)) : CommitOwnerObjectRef{};
                };
                if (leaf_ref(old_leaf) != participant.before || leaf_ref(new_leaf) != participant.after)
                    Damage("replacement participant leaf differs from the selected roots");
                with_decision(*group, nullptr, [&](const CommitGroupDecision& decision, bool, std::uint64_t) {
                    if ((!old_leaf || !trees.Covers(*old_leaf, group->group_id, group->decision_sha256, decision, participant.ordinal)) &&
                        (!new_leaf || !trees.Covers(*new_leaf, group->group_id, group->decision_sha256, decision, participant.ordinal)))
                        Damage("replacement participant lacks its original member link");
                });
                with_table(participant.coverage, [&](const Native&, const std::filesystem::path&,
                    const StoreManifest& manifest, const Geometry& geometry) {
                    for (const auto* value : {&old_leaf, &new_leaf}) {
                        if (!*value) continue;
                        const auto* leaf = &**value;
                        if (leaf->image) {
                            trees.WithBlob(leaf->image->bytes, leaf->image->sha256, kMaxChunkImageFileBytes,
                                [&](const Native& file, const std::filesystem::path& path) {
                                    (void)ReadImageProof(file, path, geometry, leaf->key, manifest.features,
                                        {leaf->identity, *leaf->image}, "replacement participant image");
                                });
                        }
                        if (leaf->retained) (void)ReadOwnedRetainedDeletion(geometry, leaf->key, *leaf->retained);
                    }
                });
                add_link(ref, plan.generation, i, *group);
            }
        } else {
            const auto provenance = trees.ReadProvenance(ref, root.generation);
            const auto group = trees.SelectGroup(root, provenance.destination_group);
            if (!group || group->decision_sha256 != provenance.destination_decision_sha256)
                Damage("restore provenance destination decision differs");
            BackupRecord backup;
            trees.WithBlob(provenance.backup_bytes, provenance.backup_sha256, kMaxBackupRecordBytes,
                [&](const Native& file, const std::filesystem::path&) {
                    if (HashNativeBytes(file, provenance.backup_bytes) != provenance.backup_sha256)
                        Damage("restore backup inventory raw digest differs");
                    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(provenance.backup_bytes));
                    ReadAt(file, 0U, bytes);
                    if (crypto::Sha256Of(bytes) != provenance.backup_sha256) Damage("restore backup inventory raw digest differs");
                    backup = ParseBackupRecord(bytes);
                });
            std::map<std::string, const BackupFileRecord*> backup_files;
            for (const auto& entry : backup.files) backup_files.emplace(entry.relative_path.generic_string(), &entry);
            const auto require_backup_file = [&](const std::filesystem::path& name, std::span<const std::uint8_t> raw) {
                const auto entry = backup_files.find(name.generic_string());
                if (entry == backup_files.end() || entry->second->size != raw.size() ||
                    entry->second->crc32 != Crc32(raw.data(), raw.size()))
                    Damage("restore witness is absent from or differs from the backup inventory");
            };
            trees.WithBlob(provenance.source_seal.bytes, provenance.source_seal.sha256, kMaxCommitSealBytes,
                [&](const Native& file, const std::filesystem::path&) {
                    std::array<std::uint8_t, kCommitRecordHeaderBytes> header{};
                    ReadAt(file, 0U, header);
                    const auto checked = InspectCommitGroupRecordHeader(header, provenance.source_directory);
                    if (checked.kind != CommitRecordKind::kSeal || checked.id != provenance.source_group ||
                        checked.record_bytes != provenance.source_seal.bytes) Damage("restore source seal header differs");
                    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(checked.record_bytes));
                    ReadAt(file, 0U, bytes);
                    if (crypto::Sha256Of(bytes) != provenance.source_seal.sha256) Damage("restore source seal raw digest differs");
                    require_backup_file(std::filesystem::path(kObjects) / Hex(provenance.source_seal.sha256), bytes);
                    const auto sealed = ParseCommitGroupSeal(bytes, provenance.source_directory);
                    const auto& source = sealed.decision;
                    with_decision(*group, nullptr, [&](const CommitGroupDecision& destination, bool, std::uint64_t) {
                        if (source.txn != provenance.source_txn || destination.txn != provenance.destination_txn ||
                            source.tag != destination.tag || source.created_ms != destination.created_ms ||
                            (destination.members.size() != source.members.size() && destination.request) ||
                            (destination.request && destination.request != source.request))
                            Damage("restore provenance outcome mapping differs");
                        std::map<StoreId, StoreId> forward, reverse;
                        std::vector<bool> destinations(destination.members.size());
                        std::size_t ordinal = 0U;
                        auto next = provenance.witnesses;
                        std::optional<CommitOwnerScope> source_scope;
                        std::optional<StoreManifest> source_manifest;
                        std::optional<Geometry> geometry;
                        const BackupTableCut* cut = nullptr;
                        std::uint64_t manifest_bytes = 0U;
                        crypto::Sha256Digest manifest_digest{};
                        while (next.kind != CommitOwnerObjectKind::kNone) {
                            const auto page = trees.ReadRestoreWitnessPage(next, provenance.generation);
                            if (page.generation != provenance.generation || page.first_source_ordinal != ordinal ||
                                page.witnesses.size() > source.members.size() - ordinal)
                                Damage("restore witness pages differ from the source member run");
                            next = page.next;
                            for (const auto& witness : page.witnesses) {
                                const auto source_ordinal = ordinal++;
                                const auto& from = source.members[source_ordinal];
                                if (!source_manifest || source_manifest->store_id != from.table_epoch) {
                                    const auto at = std::find_if(backup.tables.begin(), backup.tables.end(),
                                        [&](const BackupTableCut& value) { return value.epoch == from.table_epoch; });
                                    cut = at == backup.tables.end() ? nullptr : &*at;
                                    const auto manifest_path = cut ? std::filesystem::path("tables") / cut->name / kStoreManifestFileName :
                                        std::filesystem::path(kHistory) / Hex(from.table_epoch) / kStoreManifestFileName;
                                    trees.WithBlob(witness.manifest_bytes, witness.manifest_sha256, kStoreManifestMaxSize,
                                        [&](const Native& file, const std::filesystem::path&) {
                                            std::vector<std::uint8_t> raw(static_cast<std::size_t>(witness.manifest_bytes));
                                            ReadAt(file, 0U, raw);
                                            if (crypto::Sha256Of(raw) != witness.manifest_sha256)
                                                Damage("restore source manifest digest differs");
                                            require_backup_file(manifest_path, raw);
                                            source_manifest = ParseStoreManifest(raw);
                                        });
                                    if (!source_manifest || source_manifest->store_id != from.table_epoch || !source_manifest->commit_owner ||
                                        source_manifest->commit_owner->directory_id != provenance.source_directory ||
                                        source_manifest->schema.pending ||
                                        (source_scope && source_manifest->commit_owner != source_scope))
                                        Damage("restore source manifest context differs");
                                    source_scope = source_manifest->commit_owner;
                                    ValidateCommitOwnerStoreScope(*source_scope, from.table_epoch,
                                        source_scope->role == CommitOwnerRole::kCatalog ? source_scope : std::nullopt);
                                    RequireOpenableFeatures(source_manifest->features, AccessMode::kReadWrite);
                                    geometry.emplace(source_manifest->geometry, source_manifest->schema, *source_manifest->chunk_schema);
                                    manifest_bytes = witness.manifest_bytes;
                                    manifest_digest = witness.manifest_sha256;
                                }
                                if (!geometry || witness.manifest_bytes != manifest_bytes || witness.manifest_sha256 != manifest_digest ||
                                    from.dims != geometry->dims())
                                    Damage("restore members disagree on their source manifest");
                                if (cut && (cut->revision < from.revision ||
                                    std::any_of(backup.skipped.begin(), backup.skipped.end(), [&](const BackupSkippedChunk& chunk) {
                                        return chunk.table == cut->name && chunk.dims == from.dims && chunk.coord == from.coord;
                                    }))) Damage("restore source member is absent from the backup cut");
                                if (from.revision == 0U) {
                                    if (witness.coverage.kind != CommitOwnerObjectKind::kNone)
                                        Damage("zero restore observation has an artifact witness");
                                } else {
                                    if (witness.coverage.kind == CommitOwnerObjectKind::kNone)
                                        Damage("restore source member lacks a coverage witness");
                                    const RecoveryOwnerTrees source_trees(objects, label, *source_scope, bindings, require_backup_file);
                                    const CommitOwnerCoverageKey source_key{from.table_epoch, from.dims, from.coord};
                                    const auto leaf = source_trees.ReadSourceCoverage(witness.coverage, source_key);
                                    if (!source_trees.Covers(leaf, source.id, sealed.decision_sha256, source, source_ordinal))
                                        Damage("restore source coverage does not certify its original member");
                                    if (cut && leaf.identity.revision > cut->revision)
                                        Damage("restore source image is newer than the backup cut");
                                    if (leaf.image) {
                                        source_trees.WithBlob(leaf.image->bytes, leaf.image->sha256, kMaxChunkImageFileBytes,
                                            [&](const Native& image, const std::filesystem::path& path) {
                                                (void)ReadImageProof(image, path, *geometry, source_key, source_manifest->features,
                                                    {leaf.identity, *leaf.image}, "restore source image",
                                                    [&](std::span<const std::uint8_t> raw) {
                                                        require_backup_file(std::filesystem::path(kObjects) / path.filename(), raw);
                                                    });
                                            });
                                    } else if (leaf.retained) {
                                        const auto deletion = ReadOwnedRetainedDeletion(*geometry, source_key, *leaf.retained);
                                        if (cut && deletion.revision > cut->revision)
                                            Damage("restore source deletion is newer than the backup cut");
                                    }
                                }
                                if (witness.destination_ordinal == kOmittedRestoreOrdinal) continue;
                                if (!cut || witness.destination_ordinal >= destination.members.size() ||
                                    destinations[static_cast<std::size_t>(witness.destination_ordinal)])
                                    Damage("restore witness destination ordinal differs");
                                const auto i = static_cast<std::size_t>(witness.destination_ordinal);
                                destinations[i] = true;
                                const auto& to = destination.members[i];
                                if (from.kind != to.kind || from.coord != to.coord || from.dims != to.dims ||
                                    from.revision != to.revision || from.commit_time_ms != to.commit_time_ms ||
                                    from.schema_version != to.schema_version || from.frame_bytes != to.frame_bytes ||
                                    from.frame_offset != to.frame_offset || from.wal_before_bytes != to.wal_before_bytes ||
                                    from.certified_prefix.bytes != to.certified_prefix.bytes ||
                                    from.rollback_base.kind != to.rollback_base.kind ||
                                    from.rollback_base.revision != to.rollback_base.revision ||
                                    from.rollback_base.commit_time_ms != to.rollback_base.commit_time_ms ||
                                    from.rollback_base.schema_version != to.rollback_base.schema_version ||
                                    forward.emplace(from.table_epoch, to.table_epoch).first->second != to.table_epoch ||
                                    reverse.emplace(to.table_epoch, from.table_epoch).first->second != from.table_epoch)
                                    Damage("restore provenance member or epoch mapping differs");
                                const auto from_result = std::find_if(source.versions.begin(), source.versions.end(),
                                    [&](const CommitTableResult& result) { return result.table_epoch == from.table_epoch; });
                                const auto to_result = std::find_if(destination.versions.begin(), destination.versions.end(),
                                    [&](const CommitTableResult& result) { return result.table_epoch == to.table_epoch; });
                                if (from_result == source.versions.end() || to_result == destination.versions.end() ||
                                    from_result->table_name != to_result->table_name)
                                    Damage("restore provenance historical table label differs");
                                if (to.revision != 0U) {
                                    const auto leaf = trees.SelectCoverage(root, {to.table_epoch, to.dims, to.coord});
                                    if (!leaf || !trees.Covers(*leaf, group->group_id, group->decision_sha256, destination, i))
                                        Damage("restore provenance destination member lacks checkpoint coverage");
                                }
                                add_link(ref, provenance.generation, i, *group);
                            }
                        }
                        if (ordinal != source.members.size() || std::find(destinations.begin(), destinations.end(), false) != destinations.end())
                            Damage("restore witnesses omit a source or destination member");
                    });
                });
        }
    }
    trees.VerifyCoverageOwnership(root, scratch,
        [&](const CommitOwnerCoverageValue& coverage) {
            with_table(coverage.key, [&](const Native& native_table,
                const std::filesystem::path& table_path, const StoreManifest& manifest, const Geometry& geometry) {
                if (!historical) {
                    CheckCoverageSource(native_table, table_path, manifest, geometry, coverage, bindings);
                } else if (coverage.image) {
                    const auto name = Hex(coverage.image->sha256);
                    const auto path = label / name;
                    if (OpenChild(objects, name, false, false, false, true, path)) {
                        trees.WithBlob(coverage.image->bytes, coverage.image->sha256, kMaxChunkImageFileBytes,
                            [&](const Native& file, const std::filesystem::path& image_path) {
                                (void)ReadImageProof(file, image_path, geometry, coverage.key, manifest.features,
                                    {coverage.identity, *coverage.image}, "historical coverage image");
                            });
                    } else {
                        CheckCoverageSource(native_table, table_path, manifest, geometry, coverage, bindings);
                    }
                } else if (coverage.retained) {
                    (void)ReadOwnedRetainedDeletion(geometry, coverage.key, *coverage.retained);
                }
            });
        }, with_decision, [&](const CommitOwnerGroupValue& group, const CommitOwnerEdge& edge) {
            if (const auto* transition = std::get_if<CommitOwnerTransitionEdge>(&edge.source)) {
                if (transition_links.Find(link_key(*transition)) != link_value(*transition, group))
                    Damage("selected transition owner has no matching native participant");
                if (visits.retained) visits.retained(group.group_id);
                return;
            }
            if (const auto* feed = std::get_if<CommitOwnerFeedEdge>(&edge.source)) {
                with_decision(group, nullptr, [&](const CommitGroupDecision& decision, bool, std::uint64_t) {
                    const auto member = std::lower_bound(decision.members.begin(), decision.members.end(), feed->coverage,
                        [](const CommitGroupMember& candidate, const CommitOwnerCoverageKey& key) {
                            return candidate.table_epoch < key.table_epoch ||
                                (candidate.table_epoch == key.table_epoch && candidate.coord < key.coord);
                        });
                    if (member == decision.members.end() || member->kind != CommitGroupMemberKind::kChanged ||
                        feed->coverage != CommitOwnerCoverageKey{member->table_epoch, member->dims, member->coord})
                        Damage("feed owner coordinate or member kind differs");
                    with_table(feed->coverage, [&](const Native& table, const std::filesystem::path& path,
                        const StoreManifest& manifest, const Geometry& geometry) {
                        CheckFeedOwner(table, path, manifest, geometry, *feed, *member, [&](const CommitGroupWalFrame& frame) {
                            if (frame.group.id == group.group_id) {
                                ValidateCommitGroupWalMember(decision, frame);
                                return;
                            }
                            if (frame.offset == feed->frame_offset)
                                Damage("feed owner archive frame differs from the selected edge");
                            const auto other = trees.SelectGroup(root, frame.group.id);
                            if (!other) {
                                if (!visits.suffix_feed_frame) Damage("feed owner archive GROUP frame has no selected decision");
                                visits.suffix_feed_frame(frame);
                                return;
                            }
                            with_decision(*other, nullptr, [&](const CommitGroupDecision& original, bool, std::uint64_t) {
                                ValidateCommitGroupWalMember(original, frame);
                            });
                        }, bindings);
                    });
                });
                if (visits.retained) visits.retained(group.group_id);
                return;
            }
            if (const auto* rollback = std::get_if<CommitOwnerRollbackEdge>(&edge.source)) {
                const auto source = trees.SelectGroup(root, rollback->source_group, &rollback->source_value);
                if (!source || source->generation > edge.generation ||
                    source->decision_sha256 != rollback->source_decision_sha256)
                    Damage("rollback owner source incarnation differs");
                const auto coverage = trees.SelectCoverage(root, rollback->coverage);
                if (!coverage || !coverage->producer || coverage->producer->group_id != group.group_id ||
                    coverage->producer->decision_sha256 != group.decision_sha256 ||
                    coverage->producer->ordinal != rollback->target_ordinal)
                    Damage("rollback owner target lacks a matching checkpoint producer");
                std::uint64_t target_offset = 0U;
                with_decision(group, nullptr, [&](const CommitGroupDecision& decision, bool, std::uint64_t offset) {
                    target_offset = offset;
                    if (rollback->target_ordinal >= decision.members.size()) Damage("rollback owner target ordinal differs");
                    const auto& member = decision.members[static_cast<std::size_t>(rollback->target_ordinal)];
                    if (member.kind != CommitGroupMemberKind::kChanged ||
                        rollback->coverage != CommitOwnerCoverageKey{member.table_epoch, member.dims, member.coord} ||
                        rollback->anchor != CommitOwnerIdentity{member.revision, member.commit_time_ms, member.schema_version})
                        Damage("rollback owner target identity differs");
                });
                with_decision(*source, nullptr, [&](const CommitGroupDecision& decision, bool, std::uint64_t offset) {
                    if (target_offset != 0U && offset != 0U && target_offset >= offset)
                        Damage("rollback owner target is not earlier than its source");
                    if (rollback->source_ordinal >= decision.members.size()) Damage("rollback owner source ordinal differs");
                    const auto& member = decision.members[static_cast<std::size_t>(rollback->source_ordinal)];
                    const auto& anchor = member.rollback_base;
                    if (member.kind != CommitGroupMemberKind::kChanged ||
                        rollback->coverage != CommitOwnerCoverageKey{member.table_epoch, member.dims, member.coord} ||
                        rollback->anchor != CommitOwnerIdentity{anchor.revision, anchor.commit_time_ms, anchor.schema_version})
                        Damage("rollback owner source anchor differs");
                    if (visits.rollback && !history.contains(member.table_epoch)) {
                        visits.rollback({source->group_id, rollback->source_ordinal});
                        return;
                    }
                    with_table(rollback->coverage, [&](const Native& table, const std::filesystem::path& path,
                        const StoreManifest& manifest, const Geometry& geometry) {
                        RequireNoRecoveryWalIntents(table, path, geometry, member.coord, bindings);
                        (void)CheckRollbackProofs(table, path, manifest, geometry, member, {}, {}, bindings);
                        RequireNoRecoveryWalIntents(table, path, geometry, member.coord, bindings);
                    });
                });
                return;
            }
            if (!std::holds_alternative<CommitOwnerIdEdge>(edge.source))
                Damage("selected checkpoint group has an owner edge requiring separate native admission");
            // Every native entry already matched a distinct selected edge:
            // two different entry boundaries cannot match the same edge.
            // A complete walk must encounter exactly those edges.
            if (remaining_ids == 0U) Damage("selected retained ID owner edge has no inventory entry");
            --remaining_ids;
        }, visits, historical);
    if (remaining_ids != 0U) Damage("selected retained ID owner edges differ from the inventory");
    if (witnessed_history.size() != history.size()) Damage("selected history epoch has no owned artifact witness");
    if (ReadRecoveryTableBinding() != table_binding)
        Damage("managed table bindings changed during checkpoint coverage");
    if (!historical &&
        impl_->ReadHistoryBindings(recovery, [](const auto&, const auto&, const auto&, const auto&, const auto&) {}) != history_binding)
        Damage("history epoch bindings changed during checkpoint coverage");
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    RequireNoPendingMetadata();
    if (admitted_tables) *admitted_tables = table_binding;
}

crypto::Sha256Digest CommitOwnerArtifactIo::ReadRecoveryTableBinding() const {
    return impl_->ReadRecoveryTableBindings([](const auto&, const auto&, const auto&, const auto&, const auto&) {});
}

void CommitOwnerArtifactIo::WithRecoverySeal(const CommitOwnerSealSource& source, const CommitGroupId& group,
    const std::function<void(const CommitGroupSeal&)>& verify, CommitOwnerProofBindings* bindings) const {
    RequireNoPendingMetadata();
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    const auto leaf = Hex(source.sha256);
    const auto path = label / leaf;
    const auto file = OpenChild(objects, leaf, false, false, false, true, path);
    if (!file) Damage("missing selected commit group seal");
    const auto extent = Extent(file);
    std::array<std::uint8_t, kCommitRecordHeaderBytes> header{};
    if (extent != source.bytes || extent < header.size() || extent > kMaxCommitSealBytes)
        Damage("commit group seal measured extent mismatch");
    ReadAt(file, 0U, header);
    const auto checked = InspectCommitGroupRecordHeader(header, impl_->scope.directory_id);
    if (checked.kind != CommitRecordKind::kSeal || checked.id != group || checked.record_bytes != extent)
        Damage("commit group seal header differs from selection");
    const auto seal = [&] {
        std::vector<std::uint8_t> bytes(static_cast<std::size_t>(extent));
        std::copy(header.begin(), header.end(), bytes.begin());
        ReadAt(file, header.size(), std::span(bytes).subspan(header.size()));
        if (Extent(file) != extent) Damage("commit group seal extent changed during read");
        if (crypto::Sha256Of(bytes) != source.sha256) Damage("commit group seal raw digest mismatch");
        return ParseCommitGroupSeal(bytes, impl_->scope.directory_id);
    }();
    verify(seal);
    RequireChildBinding(objects, file, leaf, false, path);
    RequireProofBytes(file, extent, extent, source.sha256);
    BindProof(bindings, path, file, extent, extent, source.sha256);
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    RequireNoPendingMetadata();
}

crypto::Sha256Digest CommitOwnerArtifactIo::ReadLiveWalBindings(const CommitGroupWalFrameVisitor& visit_frame,
    const CommitGroupLiveWalVisitor& visit_wal, const CommitGroupLiveTableVisitor& visit_table,
    const CommitGroupLiveBoundaryVisitor& visit_boundary, const CommitOwnerRoot* recovery_root,
    const CommitGroupLiveTableVisitor& visit_history) const {
    const auto managed = impl_->ReadRecoveryTableBindings([&](const Native& table, const std::filesystem::path& label,
        std::string_view name, const StoreManifest& manifest, NativeArtifactBindings& bindings) {
        if (visit_table) visit_table(manifest.store_id, name);
        ScanTableWals(table, label, manifest, bindings, visit_frame, visit_wal, visit_boundary);
    });
    if (!recovery_root) return managed;
    const auto objects = impl_->ObjectDirectory();
    const auto label = impl_->directory / kObjects;
    const auto inventory = RecoveryOwnerTrees(objects, label, impl_->scope).ReadRecoveryInventory(*recovery_root);
    const auto history = impl_->ReadHistoryBindings(inventory, [&](const Native& table, const std::filesystem::path& path,
        std::string_view name, const StoreManifest& manifest, NativeArtifactBindings& bindings) {
        if (visit_history) visit_history(manifest.store_id, name);
        ScanTableWals(table, path, manifest, bindings, visit_frame, [&](const CommitGroupLiveWal& wal) {
            if (wal.scan.end != CommitGroupWalEnd::kComplete) Damage("history-only WAL has an incomplete extent");
            if (visit_wal) {
                auto historical = wal;
                historical.history_only = true;
                visit_wal(historical);
            }
        }, visit_boundary);
    });
    RequireChildBinding(impl_->root, objects, kObjects, true, label);
    crypto::Sha256 combined;
    combined.Update(managed);
    combined.Update(history);
    return combined.Finish();
}

std::optional<CommitOwnerRootArtifact> CommitOwnerArtifactIo::ReadCanonicalRoot() const {
    auto file = OpenChild(impl_->root, kRoot, false, false, false, true, impl_->directory / kRoot);
    if (!file) return {};
    const auto bytes = ReadChecked(file, impl_->scope, CommitOwnerObjectKind::kRoot);
    return CommitOwnerRootArtifact{Reference(CommitOwnerObjectKind::kRoot, bytes), ParseCommitOwnerRoot(bytes, impl_->scope)};
}
CommitOwnerCounterProof CommitOwnerArtifactIo::ReadCounter(const CommitOwnerRoot& root) const {
    if (root.counter_owner == CommitGroupId{}) {
        ValidateCommitOwnerCounter(root, {}, 0U);
        return {};
    }
    const auto path = impl_->directory / kCommitCounterName;
    const auto file = OpenChild(impl_->root, kCommitCounterName, false, false, false, true, path);
    if (!file) Damage("missing selected commit group counter");
    NativeArtifactBindings bindings;
    bindings.Directory("", impl_->root);
    const auto extent = bindings.File("counter", kCommitCounterName, file);
    std::array<std::uint8_t, kCommitCounterBytes> bytes{};
    if (extent != bytes.size()) Damage("commit group counter measured extent mismatch");
    ReadAt(file, 0U, bytes);
    const auto counter = ParseCommitCounter(bytes, impl_->scope);
    ValidateCommitCounterBinding(root, counter);
    const auto digest = crypto::Sha256Of(bytes);
    RequireChildBinding(impl_->root, file, kCommitCounterName, false, path);
    bindings.FileBytes(file, extent, 0U, nullptr, &digest);
    return {counter.exclusive_ceiling, bindings.Finish()};
}
CommitOwnerRootArtifact CommitOwnerArtifactIo::ReadRoot(const CommitOwnerObjectRef& reference,
    std::optional<std::uint64_t> expected_generation) const {
    CheckReference(reference, CommitOwnerObjectKind::kRoot);
    const auto objects = impl_->ObjectDirectory();
    const auto file = OpenChild(objects, Hex(reference.sha256), false, false, false, false,
        impl_->directory / kObjects / Hex(reference.sha256));
    const auto bytes = ReadChecked(file, impl_->scope, reference.kind, reference, expected_generation);
    return {reference, ParseCommitOwnerRoot(bytes, impl_->scope, expected_generation)};
}
CommitOwnerPageArtifact CommitOwnerArtifactIo::ReadPage(const CommitOwnerObjectRef& reference,
    CommitOwnerTreeKind tree, std::uint64_t selecting_generation) const {
    CheckReference(reference, CommitOwnerObjectKind::kPage);
    const auto objects = impl_->ObjectDirectory();
    const auto file = OpenChild(objects, Hex(reference.sha256), false, false, false, false,
        impl_->directory / kObjects / Hex(reference.sha256));
    const auto bytes = ReadChecked(file, impl_->scope, reference.kind, reference, selecting_generation);
    return {reference, ParseCommitOwnerPage(bytes, impl_->scope, tree, selecting_generation)};
}
CommitOwnerStagedArtifact CommitOwnerArtifactIo::StageInactive() {
    CommitOwnerRoot inactive; inactive.scope = impl_->scope; return StageRoot(inactive);
}
CommitOwnerStagedArtifact CommitOwnerArtifactIo::StageRoot(const CommitOwnerRoot& value) {
    if (value.scope != impl_->scope) Damage("staged root scope mismatch");
    const auto bytes = SerializeCommitOwnerRoot(value);
    return impl_->Stage(CommitOwnerObjectKind::kRoot, bytes);
}
CommitOwnerStagedArtifact CommitOwnerArtifactIo::StagePage(const CommitOwnerPage& value) {
    if (value.scope != impl_->scope) Damage("staged page scope mismatch");
    const auto bytes = SerializeCommitOwnerPage(value);
    return impl_->Stage(CommitOwnerObjectKind::kPage, bytes);
}
CommitJournalInventoryArtifact CommitOwnerArtifactIo::ReadJournalInventory(const CommitOwnerObjectRef& reference) const {
    CheckReference(reference, CommitOwnerObjectKind::kJournalInventory);
    const auto objects = impl_->ObjectDirectory();
    const auto file = OpenChild(objects, Hex(reference.sha256), false, false, false, false,
        impl_->directory / kObjects / Hex(reference.sha256));
    const auto bytes = ReadAdmitted(file, impl_->scope, reference);
    return {reference, ParseCommitJournalInventory(bytes, impl_->scope.directory_id)};
}
CommitIdInventoryArtifact CommitOwnerArtifactIo::ReadIdInventory(const CommitOwnerObjectRef& reference,
    const CommitJournalContext& expected) const {
    CheckReference(reference, CommitOwnerObjectKind::kIdInventory);
    impl_->CheckJournalContext(expected);
    const auto objects = impl_->ObjectDirectory();
    const auto file = OpenChild(objects, Hex(reference.sha256), false, false, false, false,
        impl_->directory / kObjects / Hex(reference.sha256));
    const auto bytes = ReadAdmitted(file, impl_->scope, reference, expected);
    const auto header = InspectCommitIdInventoryHeader(std::span(bytes).first(kCommitIdInventoryHeaderBytes), expected);
    return {reference, header, ParseCommitIdInventory(bytes, expected)};
}
CommitOwnerStagedArtifact CommitOwnerArtifactIo::StageJournalInventory(const CommitJournalInventory& value) {
    if (value.context.directory_id != impl_->scope.directory_id) Damage("staged inventory directory mismatch");
    const auto bytes = SerializeCommitJournalInventory(value);
    return impl_->Stage(CommitOwnerObjectKind::kJournalInventory, bytes);
}
CommitOwnerStagedArtifact CommitOwnerArtifactIo::StageIdInventory(const CommitIdInventory& value) {
    if (value.context.directory_id != impl_->scope.directory_id) Damage("staged ID inventory directory mismatch");
    const auto bytes = SerializeCommitIdInventory(value);
    return impl_->Stage(CommitOwnerObjectKind::kIdInventory, bytes, value.context);
}
CommitGroupJournalFile CommitOwnerArtifactIo::CreateJournal(const CommitJournalContext& context) {
    return impl_->CreateJournal(context);
}
CommitGroupJournalFile CommitOwnerArtifactIo::OpenJournal(const CommitJournalContext& context) const {
    return impl_->OpenJournal(context, impl_->writable);
}
CommitGroupJournalFile CommitOwnerArtifactIo::OpenJournalReadOnly(const CommitJournalContext& context) const {
    return impl_->OpenJournal(context, false);
}
CommitOwnerStagedArtifact CommitOwnerArtifactIo::InstallCanonicalInactive() { return impl_->AdmitCanonicalInactive(true); }
CommitOwnerStagedArtifact CommitOwnerArtifactIo::SettleCanonicalInactive() { return impl_->AdmitCanonicalInactive(false); }
}  // namespace chunkdb
