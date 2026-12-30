#include "wal_archive.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <system_error>
#include <tuple>

#include "archive_base_format.hpp"
#include "backup.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "durability_io.hpp"
#include "migrations_records.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "users.hpp"
#include "wal_replay.hpp"

#ifdef _WIN32
#include "backup_windows_path.hpp"
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <csignal>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

extern char** environ;
#endif

namespace chunkdb {
namespace {

constexpr std::array<std::uint8_t, 4> kRecordMagic{'C', 'K', 'A', 'S'};
constexpr std::uint16_t kRecordFormat = 6U;
constexpr std::uint16_t kRecordTimeCertified = 0x1U;
// A reader refuses an unknown section that carries this flag and skips another.
constexpr std::uint16_t kSectionRequired = 0x1U;
constexpr std::uint16_t kCommitsSection = 1U;
constexpr std::size_t kSectionHeaderBytes = 8U;
constexpr std::size_t kDigestBytes = std::tuple_size_v<crypto::Sha256Digest>;
constexpr std::uint8_t kEntryHasPosition = 0x1U;
constexpr std::string_view kLastRecordName = "last";
constexpr std::string_view kSessionName = "session";
constexpr std::array<std::uint8_t, 4> kSessionTag{'C', 'K', 'A', '6'};
// Sessions of older seal formats end with this tag or with none.
constexpr std::array<std::uint8_t, 4> kOldSessionTag{'C', 'K', 'A', '4'};
constexpr std::string_view kRequestsPrefix = "requests";
constexpr std::string_view kDestinationPrefix = "destination";
constexpr std::size_t kSessionFingerprintBytes = kDestinationPrefix.size() + 1U + 2U * kDigestBytes;
constexpr std::size_t kUntaggedSessionBytes = StoreId{}.size() + kSessionFingerprintBytes + 8U;
constexpr std::size_t kSessionBytes = kUntaggedSessionBytes + kSessionTag.size();
constexpr std::string_view kRetentionName = "retention";
// A table without a time bound for this many passes is paused for its next
// one. All tables of a pass share the limit, also for a commit over several.
constexpr std::uint32_t kPassesBeforePause = 3U;
constexpr std::chrono::milliseconds kTimePauseLimit{50};
constexpr std::uint64_t kTimeFloorRecordBytes = 16U;
constexpr std::uint64_t kMaxSealBytes = std::uint64_t{1} << 30U;
// A record names at most this many tables and files per table.
constexpr std::uint32_t kMaxRecordTables = 1U << 20U;
constexpr std::uint32_t kMaxRecordFiles = 1U << 24U;
// A table entry can omit its strings; a file entry needs at least one name byte.
constexpr std::size_t kMinTableEntryBytes = 57U;
constexpr std::size_t kMinFileEntryBytes = 15U + kDigestBytes;
constexpr std::size_t kMaxFileNameBytes = 255U;
constexpr std::size_t kMaxFenceReasonBytes = 255U;
constexpr auto kMaxInventoryFileBytes = static_cast<std::uint64_t>(std::numeric_limits<std::streamoff>::max());

class RecordReader {
  public:
    explicit RecordReader(std::span<const std::uint8_t> bytes) : bytes_(bytes) {}
    void Need(std::size_t count) const {
        if (count > bytes_.size() - at_) throw std::runtime_error("WAL archive seal record is truncated");
    }
    std::uint64_t Le(std::size_t width) {
        Need(width);
        std::uint64_t value = 0U;
        for (std::size_t i = 0U; i < width; ++i) value |= static_cast<std::uint64_t>(bytes_[at_ + i]) << (8U * i);
        at_ += width;
        return value;
    }
    std::span<const std::uint8_t> Take(std::size_t count) {
        Need(count);
        const auto taken = bytes_.subspan(at_, count);
        at_ += count;
        return taken;
    }
    std::string Text(std::size_t count) {
        const auto text = Take(count);
        return {text.begin(), text.end()};
    }
    std::string Field(std::size_t width, std::size_t maximum, std::string_view field) {
        const auto count = static_cast<std::size_t>(Le(width));
        if (count > maximum) throw std::runtime_error("WAL archive " + std::string(field) + " length exceeds its limit");
        return Text(count);
    }
    StoreId Id() {
        StoreId id{};
        std::ranges::copy(Take(id.size()), id.begin());
        return id;
    }
    [[nodiscard]] std::size_t remaining() const noexcept { return bytes_.size() - at_; }

  private:
    std::span<const std::uint8_t> bytes_;
    std::size_t at_ = 0U;
};

void AppendId(std::vector<std::uint8_t>& bytes, const StoreId& id) { bytes.insert(bytes.end(), id.begin(), id.end()); }

bool Digits(std::string_view text, std::uint64_t* value) {
    if (text.empty()) return false;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), *value);
    return error == std::errc{} && end == text.data() + text.size();
}

std::optional<StoreId> ParseHexId(std::string_view text) {
    if (text.size() != 32U) return std::nullopt;
    StoreId id{};
    for (std::size_t i = 0U; i < id.size(); ++i) {
        unsigned value = 0U;
        const auto [end, error] = std::from_chars(text.data() + 2U * i, text.data() + 2U * i + 2U, value, 16);
        if (error != std::errc{} || end != text.data() + 2U * i + 2U) return std::nullopt;
        id[i] = static_cast<std::uint8_t>(value);
    }
    // Only the lowercase form a writer produces names an archive directory.
    if (StoreIdHex(id) != text) return std::nullopt;
    return id;
}

// A name the archive and its staging use for a file; never a path.
void RequireFileName(const std::string& name) {
    if (name.empty() || name.size() > kMaxFileNameBytes || name.front() == '.' ||
        name.find_first_of("/\\:") != std::string::npos || name.find('\0') != std::string::npos)
        throw std::runtime_error("invalid WAL archive file name: " + name);
}

bool IsMetadataName(std::string_view name, std::string_view prefix, std::string_view suffix) {
    if (name.size() != prefix.size() + 1U + 64U + suffix.size() || !name.starts_with(prefix) ||
        name[prefix.size()] != '.' || !name.ends_with(suffix)) return false;
    const auto digest = name.substr(prefix.size() + 1U, 64U);
    return std::all_of(digest.begin(), digest.end(), [](const char digit) {
        return (digit >= '0' && digit <= '9') || (digit >= 'a' && digit <= 'f');
    });
}

void RequireMetadataName(const std::string& name, std::string_view prefix, std::string_view suffix) {
    RequireFileName(name);
    if (!IsMetadataName(name, prefix, suffix))
        throw std::runtime_error("invalid WAL archive metadata name: " + name);
}

std::optional<std::uint64_t> ArchiveManifestVersion(std::string_view name) {
    constexpr std::string_view prefix = "table.";
    if (!name.starts_with(prefix)) return std::nullopt;
    const auto end = name.find('.', prefix.size());
    std::uint64_t version = 0U;
    if (end == std::string_view::npos || !Digits(name.substr(prefix.size(), end - prefix.size()), &version) ||
        version == 0U || name[prefix.size()] == '0' || !IsMetadataName(name, name.substr(0U, end), ".manifest"))
        return std::nullopt;
    return version;
}

void RequireInventoryName(const std::string& name) {
    RequireFileName(name);
    if (ArchiveManifestVersion(name)) return;
    for (const std::uint8_t dims : {std::uint8_t{2U}, std::uint8_t{3U}}) {
        if (ParseWalArchiveSegmentName(name, dims)) return;
        ChunkCoord coord{};
        std::uint64_t first = 0U;
        const auto descriptor = name.ends_with(".chk") ? name.substr(0U, name.size() - 4U) + ".base" : name;
        if (ParseArchiveBaseFileName(descriptor, dims, &coord, &first) && ArchiveBaseFileName(coord, dims, first) == descriptor) return;
    }
    throw std::runtime_error("unknown or noncanonical WAL archive inventory name: " + name);
}

std::string ContentName(std::string_view prefix, const crypto::Sha256Digest& digest) {
    constexpr char digits[] = "0123456789abcdef";
    std::string name(prefix);
    name.reserve(prefix.size() + 1U + 2U * digest.size());
    name.push_back('.');
    for (const auto byte : digest) {
        name.push_back(digits[byte >> 4U]);
        name.push_back(digits[byte & 15U]);
    }
    return name;
}

class ArchiveConflictError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// Size, CRC32 and SHA-256 of a whole file, optionally checking an existing copy.
WalArchiveFile Inspect(const std::filesystem::path& path, const std::filesystem::path* copy = nullptr) {
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("cannot open WAL archive file: " + path.string());
    std::optional<SharedFileInput> existing;
    if (copy != nullptr && !existing.emplace(*copy))
        throw std::runtime_error("cannot open WAL archive file: " + copy->string());
    std::array<char, 65536> buffer{};
    std::array<char, 65536> compared{};
    WalArchiveFile file{path.filename().string()};
    crypto::Sha256 digest;
    for (;;) {
        input.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
        const auto count = input.gcount();
        if (input.bad()) throw std::runtime_error("cannot read WAL archive file: " + path.string());
        if (existing) {
            existing->read(compared.data(), static_cast<std::streamsize>(compared.size()));
            if (existing->bad()) throw std::runtime_error("cannot read WAL archive file: " + copy->string());
            if (existing->gcount() != count || !std::equal(buffer.data(), buffer.data() + count, compared.data()))
                throw ArchiveConflictError("the archive already holds a different " + copy->string());
        }
        if (count <= 0) break;
        digest.Update(std::string_view(buffer.data(), static_cast<std::size_t>(count)));
        file.crc32 = Crc32Extend(file.crc32, reinterpret_cast<const std::uint8_t*>(buffer.data()), static_cast<std::size_t>(count));
        file.size += static_cast<std::uint64_t>(count);
        if (!input) break;
    }
    file.digest = digest.Finish();
    return file;
}

// Copies `source` to `target`, which must not exist, and syncs it.
WalArchiveFile CopySynced(const std::filesystem::path& source, const std::filesystem::path& target) {
    SharedFileInput input(source);
    if (!input) throw std::runtime_error("cannot open WAL archive file: " + source.string());
    WalArchiveFile file{source.filename().string()};
    crypto::Sha256 digest;
    WriteAtomicTempFile(target, [&](const AtomicFileSink& sink) {
        std::array<char, 65536> buffer{};
        for (;;) {
            input.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
            const auto count = input.gcount();
            if (count <= 0) break;
            sink({reinterpret_cast<const std::uint8_t*>(buffer.data()), static_cast<std::size_t>(count)});
            digest.Update(std::string_view(buffer.data(), static_cast<std::size_t>(count)));
            file.crc32 = Crc32Extend(file.crc32, reinterpret_cast<const std::uint8_t*>(buffer.data()), static_cast<std::size_t>(count));
            file.size += static_cast<std::uint64_t>(count);
            if (!input) break;
        }
        if (input.bad()) throw std::runtime_error("cannot read WAL archive file: " + source.string());
    }, /*durable_sync=*/true, /*enable_generic_failpoints=*/false);
    file.digest = digest.Finish();
    return file;
}

// Runs `line` through the system shell and returns its wait status. Outside
// Windows the shell is spawned and waited for directly: std::system would
// ignore SIGINT and SIGQUIT for the whole server while the command runs.
int RunShellCommand(const std::string& line, std::stop_token stop,
    std::chrono::steady_clock::time_point pass_deadline) {
    using Clock = std::chrono::steady_clock;
    const auto deadline = std::min(pass_deadline, Clock::now() + std::chrono::seconds(30));
    const auto expired = [&] { return stop.stop_requested() || Clock::now() >= deadline; };
    if (expired()) throw std::runtime_error("archive command stopped or timed out");
#ifdef _WIN32
    struct Handle {
        HANDLE value = nullptr;
        ~Handle() { if (value) CloseHandle(value); }
    } job{CreateJobObjectW(nullptr, nullptr)};
    if (!job.value) throw std::runtime_error("cannot create archive command job");
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits{};
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    if (!SetInformationJobObject(job.value, JobObjectExtendedLimitInformation, &limits, sizeof(limits)))
        throw std::runtime_error("cannot configure archive command job");
    const auto* shell = _wgetenv(L"COMSPEC");
    const std::wstring executable = shell ? shell : L"cmd.exe";
    const auto width = MultiByteToWideChar(CP_ACP, 0, line.c_str(), -1, nullptr, 0);
    if (width <= 0) throw std::runtime_error("cannot encode archive command");
    std::wstring command(static_cast<std::size_t>(width), L'\0');
    if (!MultiByteToWideChar(CP_ACP, 0, line.c_str(), -1, command.data(), width))
        throw std::runtime_error("cannot encode archive command");
    command = L"\"" + executable + L"\" /D /S /C \"" + std::wstring(command.c_str()) + L"\"";
    STARTUPINFOW startup{};
    startup.cb = sizeof(startup);
    PROCESS_INFORMATION child{};
    if (!CreateProcessW(shell, command.data(), nullptr, nullptr, FALSE, CREATE_SUSPENDED, nullptr, nullptr, &startup, &child))
        throw std::runtime_error("cannot start --archive-command");
    Handle process{child.hProcess}, thread{child.hThread};
    if (!AssignProcessToJobObject(job.value, process.value) || ResumeThread(thread.value) == static_cast<DWORD>(-1)) {
        (void)TerminateProcess(process.value, 1U);
        (void)WaitForSingleObject(process.value, INFINITE);
        throw std::runtime_error("cannot supervise --archive-command");
    }
    while (!expired()) {
        const auto waited = WaitForSingleObject(process.value, 10U);
        if (waited == WAIT_TIMEOUT) continue;
        DWORD status = 0U;
        if (waited == WAIT_OBJECT_0 && GetExitCodeProcess(process.value, &status)) return status == 0U ? 0 : 1;
        break;
    }
    (void)TerminateJobObject(job.value, 1U);
    (void)WaitForSingleObject(process.value, INFINITE);
#else
    std::string shell = "sh", option = "-c", text = line;
    char* argv[] = {shell.data(), option.data(), text.data(), nullptr};
    pid_t pid = 0;
    posix_spawnattr_t attrs;
    const auto initialized = ::posix_spawnattr_init(&attrs);
    if (initialized != 0) throw std::system_error(initialized, std::generic_category(), "cannot initialize archive command");
    int started = ::posix_spawnattr_setflags(&attrs, POSIX_SPAWN_SETPGROUP);
    if (started == 0) started = ::posix_spawnattr_setpgroup(&attrs, 0);
    if (started == 0) started = ::posix_spawn(&pid, "/bin/sh", nullptr, &attrs, argv, environ);
    (void)::posix_spawnattr_destroy(&attrs);
    if (started != 0) throw std::system_error(started, std::generic_category(), "cannot start --archive-command");
    int status = 0;
    while (!expired()) {
        const auto waited = ::waitpid(pid, &status, WNOHANG);
        if (waited == pid) return status;
        if (waited < 0 && errno != EINTR)
            throw std::system_error(errno, std::generic_category(), "cannot wait for --archive-command");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    (void)::kill(-pid, SIGKILL);
    while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
#endif
    throw std::runtime_error("archive command stopped or timed out");
}

bool CommandSucceeded(int status) {
#ifdef _WIN32
    return status == 0;
#else
    return WIFEXITED(status) && WEXITSTATUS(status) == 0;
#endif
}

bool Within(const std::filesystem::path& path, const std::filesystem::path& root) {
    const auto relative = path.lexically_relative(root);
    // Inside `root` when the first component neither leaves it nor is it.
    return !relative.empty() && *relative.begin() != ".." && relative != ".";
}

std::vector<std::filesystem::path> SortedEntries(const std::filesystem::path& directory) {
    std::vector<std::filesystem::path> entries;
    std::error_code ec;
    if (!std::filesystem::exists(directory, ec)) {
        if (ec) throw std::filesystem::filesystem_error("cannot inspect WAL archive directory", directory, ec);
        return entries;
    }
    for (const auto& entry : std::filesystem::directory_iterator(directory)) entries.push_back(entry.path());
    std::sort(entries.begin(), entries.end());
    return entries;
}

}  // namespace

void RequireValidWalArchiveConfig(const WalArchiveConfig& config) {
    if (!config.directory.empty() && !config.command.empty())
        throw std::invalid_argument("--archive-dir and --archive-command exclude each other");
    if (!config.enabled()) return;
    if (config.interval < std::chrono::milliseconds(100) || config.interval > std::chrono::milliseconds(86400000))
        throw std::invalid_argument("--archive-interval-ms must be 100..86400000");
    if (config.retention.count() < 0) throw std::invalid_argument("--archive-retention-ms must not be negative");
    if (!config.command.empty()) {
        if (config.retention.count() != 0)
            throw std::invalid_argument("--archive-retention-ms applies to --archive-dir; the command's destination keeps its own retention");
        bool file = false;
        for (std::size_t i = 0U; i < config.command.size(); ++i) {
            if (config.command[i] != '%') continue;
            if (i + 1U == config.command.size() || (config.command[i + 1U] != 'p' && config.command[i + 1U] != 'f' &&
                                                     config.command[i + 1U] != '%'))
                throw std::invalid_argument("--archive-command allows only %p, %f and %%");
            file = file || config.command[i + 1U] == 'p';
            ++i;
        }
        if (!file) throw std::invalid_argument("--archive-command must name the file with %p");
    }
}

void RequireWalArchiveOutside(const WalArchiveConfig& config, const std::filesystem::path& data_dir) {
    RequireValidWalArchiveConfig(config);
    if (config.directory.empty()) return;
    const auto archive = std::filesystem::weakly_canonical(config.directory);
    const auto data = std::filesystem::weakly_canonical(data_dir);
    if (archive == data || Within(archive, data) || Within(data, archive))
        throw std::invalid_argument("--archive-dir and --data-dir must not contain each other");
}

std::string ExpandWalArchiveCommand(std::string_view command, std::string_view local, std::string_view relative) {
    std::string line;
    for (std::size_t i = 0U; i < command.size(); ++i) {
        if (command[i] != '%' || i + 1U == command.size()) { line.push_back(command[i]); continue; }
        const char next = command[++i];
        if (next == 'p') line.append(local);
        else if (next == 'f') line.append(relative);
        else line.push_back(next);
    }
    return line;
}

namespace {

constexpr std::array<std::uint8_t, 4> kChainMagic{'C', 'K', 'A', 'C'};
constexpr std::uint16_t kChainFormat = 1U;
constexpr std::uint16_t kTimedChainFormat = 2U;
constexpr std::size_t kChainBytes = 36U;
constexpr std::size_t kTimedChainBytes = kChainBytes + sizeof(std::uint64_t);

// `name` with a u8 length; empty allowed when `optional`.
void AppendShortName(std::vector<std::uint8_t>& bytes, const std::string& name, bool optional) {
    if (name.empty() && optional) { bytes.push_back(0U); return; }
    RequireFileName(name);
    bytes.push_back(static_cast<std::uint8_t>(name.size()));
    bytes.insert(bytes.end(), name.begin(), name.end());
}

std::string ReadShortName(RecordReader& reader, bool optional) {
    auto name = reader.Field(1U, kMaxFileNameBytes, "file name");
    if (!(name.empty() && optional)) RequireFileName(name);
    return name;
}

void RequireTableState(const WalArchiveTableEntry& table) {
    using State = WalArchiveTableState;
    if (!table.name.empty() && !IsValidTableName(table.name))
        throw std::runtime_error("invalid WAL archive table name: " + table.name);
    if (table.state > State::kDetached || (table.state == State::kDetached) != table.name.empty() ||
        (table.state == State::kFenced) != !table.reason.empty() || table.reason.size() > kMaxFenceReasonBytes ||
        table.reason.find_first_of(std::string_view("\0\r\n", 3U)) != std::string::npos)
        throw std::runtime_error("invalid WAL archive table state");
    if ((table.epoch == StoreId{} && (table.state != State::kFenced || !table.manifest.empty() || !table.files.empty())) ||
        (table.state == State::kDetached && (!table.manifest.empty() || table.revision)) ||
        (table.state == State::kSealed && !table.revision) || (table.revision && table.manifest.empty()) ||
        (!table.revision && table.time_bound_ms != 0U) || (table.manifest.empty() != (table.schema_version == 0U)))
        throw std::runtime_error("invalid WAL archive table position or manifest");
    if (!table.manifest.empty()) RequireMetadataName(table.manifest, "table." + std::to_string(table.schema_version), ".manifest");
}

void RequireUniqueTable(const WalArchiveTableEntry& table, std::set<std::string>& names, std::set<StoreId>& epochs) {
    if (!table.name.empty() && !names.insert(table.name).second)
        throw std::runtime_error("WAL archive seal record repeats a table name: " + table.name);
    if (table.epoch != StoreId{} && !epochs.insert(table.epoch).second)
        throw std::runtime_error("WAL archive seal record repeats a table epoch");
}

void AppendFileEntry(std::vector<std::uint8_t>& bytes, const WalArchiveFile& file) {
    if (file.size > kMaxInventoryFileBytes) throw std::length_error("WAL archive inventory file size exceeds the stream limit");
    WriteLe16(bytes, static_cast<std::uint16_t>(file.name.size()));
    bytes.insert(bytes.end(), file.name.begin(), file.name.end());
    WriteLe64(bytes, file.size);
    WriteLe32(bytes, file.crc32);
    bytes.insert(bytes.end(), file.digest.begin(), file.digest.end());
}

// The caller checks the name, whose form depends on the list.
WalArchiveFile ReadFileEntry(RecordReader& reader) {
    WalArchiveFile file{reader.Field(2U, kMaxFileNameBytes, "inventory name")};
    file.size = reader.Le(8U);
    if (file.size > kMaxInventoryFileBytes) throw std::length_error("WAL archive inventory file size exceeds the stream limit");
    file.crc32 = static_cast<std::uint32_t>(reader.Le(4U));
    std::ranges::copy(reader.Take(file.digest.size()), file.digest.begin());
    return file;
}

void RequireCommits(const WalArchiveCommits& commits) {
    if (commits.request_files.size() > kMaxRecordFiles)
        throw std::length_error("too many ID files in a WAL archive seal record");
    if (!commits.request_files.empty() && commits.request_txn == 0U)
        throw std::runtime_error("WAL archive seal record lists ID files without their transaction");
    std::set<std::string_view> names;
    for (const auto& file : commits.request_files) {
        if (file.name != ContentName(kRequestsPrefix, file.digest))
            throw std::runtime_error("invalid WAL archive ID file name: " + file.name);
        if (!names.insert(file.name).second) throw std::runtime_error("WAL archive seal record repeats a file");
    }
}

void AppendCommitsSection(std::vector<std::uint8_t>& bytes, const WalArchiveCommits& commits) {
    RequireCommits(commits);
    std::vector<std::uint8_t> section;
    WriteLe64(section, commits.last_txn);
    WriteLe64(section, commits.request_txn);
    WriteLe64(section, commits.request_window_ms);
    WriteLe64(section, commits.request_max_bytes);
    WriteLe32(section, static_cast<std::uint32_t>(commits.request_files.size()));
    for (const auto& file : commits.request_files) AppendFileEntry(section, file);
    if (section.size() > kMaxSealBytes) throw std::length_error("WAL archive seal record is too large");
    WriteLe16(bytes, kCommitsSection);
    WriteLe16(bytes, kSectionRequired);
    WriteLe32(bytes, static_cast<std::uint32_t>(section.size()));
    bytes.insert(bytes.end(), section.begin(), section.end());
}

WalArchiveCommits ReadCommitsSection(RecordReader section) {
    WalArchiveCommits commits;
    commits.last_txn = section.Le(8U);
    commits.request_txn = section.Le(8U);
    commits.request_window_ms = section.Le(8U);
    commits.request_max_bytes = section.Le(8U);
    const auto files = section.Le(4U);
    if (files > section.remaining() / kMinFileEntryBytes)
        throw std::runtime_error("WAL archive ID file count exceeds remaining section bytes");
    for (std::uint64_t i = 0U; i < files; ++i) commits.request_files.push_back(ReadFileEntry(section));
    if (section.remaining() != 0U) throw std::runtime_error("WAL archive commits section has trailing bytes");
    RequireCommits(commits);
    return commits;
}

WalArchiveCommits ReadSections(RecordReader& reader) {
    std::optional<WalArchiveCommits> commits;
    const auto sections = reader.Le(4U);
    if (sections > reader.remaining() / kSectionHeaderBytes)
        throw std::runtime_error("WAL archive section count exceeds remaining record bytes");
    for (std::uint64_t i = 0U; i < sections; ++i) {
        const auto type = reader.Le(2U);
        const auto flags = reader.Le(2U);
        const RecordReader section(reader.Take(static_cast<std::size_t>(reader.Le(4U))));
        if (flags > kSectionRequired) throw std::runtime_error("unknown WAL archive section flags");
        if (type == kCommitsSection) {
            if (commits || flags != kSectionRequired)
                throw std::runtime_error("WAL archive seal record repeats or weakens its commits section");
            commits = ReadCommitsSection(section);
        } else if (flags == kSectionRequired) {
            throw std::runtime_error("unknown required WAL archive section " + std::to_string(type));
        }
    }
    if (!commits) throw std::runtime_error("WAL archive seal record has no commits section");
    return std::move(*commits);
}

std::uint64_t ArchiveInputSize(SharedFileInput& input, const std::filesystem::path& path) {
    input.seekg(0, std::ios::end);
    const auto end = input.tellg();
    if (end < 0) throw std::runtime_error("cannot measure WAL archive file: " + path.string());
    input.seekg(0, std::ios::beg);
    if (!input) throw std::runtime_error("cannot rewind WAL archive file: " + path.string());
    return static_cast<std::uint64_t>(end);
}

std::vector<std::uint8_t> ReadArchiveBytes(SharedFileInput& input, const std::filesystem::path& path, std::uint64_t limit) {
    const auto size = ArchiveInputSize(input, path);
    if (size > limit || size > std::numeric_limits<std::size_t>::max() ||
        size > static_cast<std::uint64_t>(std::numeric_limits<std::streamsize>::max()))
        throw std::length_error("oversized WAL archive file: " + path.string());
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(size));
    input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (!input || input.peek() != std::char_traits<char>::eof() || input.bad())
        throw std::runtime_error("WAL archive file changed while reading: " + path.string());
    return bytes;
}

}  // namespace

std::string_view WalArchiveStateName(WalArchiveTableState state) noexcept {
    switch (state) {
        case WalArchiveTableState::kUnsealed: return "unsealed";
        case WalArchiveTableState::kSealed: return "sealed";
        case WalArchiveTableState::kBusy: return "busy";
        case WalArchiveTableState::kFenced: return "fenced";
        case WalArchiveTableState::kDetached: return "detached";
    }
    return "unknown";
}

namespace {
std::vector<std::uint8_t> EncodeWalArchiveBody(const WalArchiveRecord& record) {
    if (record.tables.size() > kMaxRecordTables) throw std::length_error("too many tables in a WAL archive seal record");
    if (record.chain == StoreId{}) throw std::invalid_argument("WAL archive seal record has no chain identity");
    if (record.predecessor_ms >= record.captured_ms)
        throw std::invalid_argument("a WAL archive seal record follows its predecessor");
    std::vector<std::uint8_t> bytes(kRecordMagic.begin(), kRecordMagic.end());
    WriteLe16(bytes, kRecordFormat);
    WriteLe16(bytes, record.certified_time_bounds ? kRecordTimeCertified : std::uint16_t{0U});
    AppendId(bytes, record.directory);
    WriteLe64(bytes, record.captured_ms);
    WriteLe64(bytes, record.predecessor_ms);
    AppendId(bytes, record.chain);
    if (!record.users.empty()) RequireMetadataName(record.users, "users", "");
    if (!record.ledger.empty()) RequireMetadataName(record.ledger, "migrations", "");
    AppendShortName(bytes, record.users, true);
    AppendShortName(bytes, record.ledger, true);
    WriteLe32(bytes, static_cast<std::uint32_t>(record.tables.size()));
    std::set<std::string> names;
    std::set<StoreId> epochs;
    for (const auto& table : record.tables) {
        RequireTableState(table);
        RequireUniqueTable(table, names, epochs);
        if (table.files.size() > kMaxRecordFiles) throw std::length_error("too many files in a WAL archive seal record");
        bytes.push_back(static_cast<std::uint8_t>(table.state));
        bytes.push_back(table.revision ? kEntryHasPosition : std::uint8_t{0U});
        bytes.push_back(static_cast<std::uint8_t>(table.name.size()));
        bytes.insert(bytes.end(), table.name.begin(), table.name.end());
        AppendId(bytes, table.epoch);
        WriteLe64(bytes, table.revision.value_or(0U));
        WriteLe64(bytes, table.revision ? table.time_bound_ms : 0U);
        WriteLe64(bytes, table.schema_version);
        AppendShortName(bytes, table.manifest, true);
        bytes.push_back(static_cast<std::uint8_t>(table.reason.size()));
        bytes.insert(bytes.end(), table.reason.begin(), table.reason.end());
        WriteLe32(bytes, static_cast<std::uint32_t>(table.files.size()));
        std::set<std::string> file_names;
        for (const auto& file : table.files) {
            RequireInventoryName(file.name);
            if (!file_names.insert(file.name).second) throw std::runtime_error("WAL archive seal record repeats a file");
            AppendFileEntry(bytes, file);
        }
        WriteLe64(bytes, table.deletion_floor);
    }
    WriteLe32(bytes, 1U);
    AppendCommitsSection(bytes, record.commits);
    return bytes;
}
} // namespace

void SetWalArchiveCoverage(WalArchiveRecord& record) {
    record.coverage = crypto::Sha256Of(EncodeWalArchiveBody(record));
}

std::vector<std::uint8_t> SerializeWalArchiveRecord(const WalArchiveRecord& record) {
    if (!record.coverage) throw std::invalid_argument("WAL archive seal record has no coverage digest");
    auto bytes = EncodeWalArchiveBody(record);
    bytes.insert(bytes.end(), record.coverage->begin(), record.coverage->end());
    if (bytes.size() > kMaxSealBytes - 4U) throw std::length_error("WAL archive seal record is too large");
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

WalArchiveRecord ParseWalArchiveRecord(const std::vector<std::uint8_t>& bytes) {
    if (bytes.size() > kMaxSealBytes) throw std::length_error("WAL archive seal record is too large");
    if (bytes.size() < kRecordMagic.size() + 4U + kDigestBytes + 4U ||
        !std::equal(kRecordMagic.begin(), kRecordMagic.end(), bytes.begin()))
        throw std::runtime_error("not a WAL archive seal record");
    const auto body = std::span(bytes).first(bytes.size() - 4U);
    if (ReadLe32(bytes, body.size()) != Crc32(body.data(), body.size()))
        throw std::runtime_error("WAL archive seal record checksum mismatch");
    const auto covered = body.first(body.size() - kDigestBytes);
    RecordReader reader(covered);
    (void)reader.Take(kRecordMagic.size());
    if (const auto format = reader.Le(2U); format != kRecordFormat)
        throw std::runtime_error("unknown WAL archive seal record format " + std::to_string(format));
    const auto record_flags = reader.Le(2U);
    if (record_flags > kRecordTimeCertified) throw std::runtime_error("unknown WAL archive seal record flags");
    WalArchiveRecord record;
    record.certified_time_bounds = record_flags == kRecordTimeCertified;
    record.directory = reader.Id();
    record.captured_ms = reader.Le(8U);
    record.predecessor_ms = reader.Le(8U);
    record.chain = reader.Id();
    if (record.chain == StoreId{}) throw std::runtime_error("WAL archive seal record has no chain identity");
    if (record.predecessor_ms >= record.captured_ms)
        throw std::runtime_error("WAL archive seal record does not follow its predecessor");
    record.users = ReadShortName(reader, true);
    record.ledger = ReadShortName(reader, true);
    if (!record.users.empty()) RequireMetadataName(record.users, "users", "");
    if (!record.ledger.empty()) RequireMetadataName(record.ledger, "migrations", "");
    const auto tables = reader.Le(4U);
    if (tables > kMaxRecordTables) throw std::runtime_error("too many tables in a WAL archive seal record");
    if (tables > reader.remaining() / kMinTableEntryBytes)
        throw std::runtime_error("WAL archive table count exceeds remaining record bytes");
    std::set<std::string> names;
    std::set<StoreId> epochs;
    for (std::uint64_t t = 0U; t < tables; ++t) {
        WalArchiveTableEntry table;
        const auto state = reader.Le(1U);
        if (state > static_cast<std::uint8_t>(WalArchiveTableState::kDetached))
            throw std::runtime_error("unknown WAL archive table state");
        table.state = static_cast<WalArchiveTableState>(state);
        const auto flags = reader.Le(1U);
        if ((flags & ~static_cast<std::uint64_t>(kEntryHasPosition)) != 0U)
            throw std::runtime_error("unknown WAL archive seal record flags");
        table.name = reader.Field(1U, kMaxTableNameLength, "table name");
        table.epoch = reader.Id();
        const auto revision = reader.Le(8U);
        const auto time_bound = reader.Le(8U);
        if ((flags & kEntryHasPosition) != 0U) {
            table.revision = revision;
            table.time_bound_ms = time_bound;
        } else if (revision != 0U || time_bound != 0U) {
            throw std::runtime_error("WAL archive seal record has an unmarked table position");
        }
        table.schema_version = reader.Le(8U);
        table.manifest = ReadShortName(reader, true);
        table.reason = reader.Field(1U, kMaxFenceReasonBytes, "fence reason");
        const auto files = reader.Le(4U);
        if (files > kMaxRecordFiles) throw std::runtime_error("too many files in a WAL archive seal record");
        const auto remaining_tables = static_cast<std::size_t>(tables - t - 1U) * kMinTableEntryBytes;
        if (remaining_tables > reader.remaining() || files > (reader.remaining() - remaining_tables) / kMinFileEntryBytes)
            throw std::runtime_error("WAL archive file count exceeds remaining record bytes");
        RequireTableState(table);
        RequireUniqueTable(table, names, epochs);
        if (files != 0U && table.epoch == StoreId{}) throw std::runtime_error("WAL archive file list has no table epoch");
        std::set<std::string> file_names;
        for (std::uint64_t f = 0U; f < files; ++f) {
            auto file = ReadFileEntry(reader);
            RequireInventoryName(file.name);
            if (!file_names.insert(file.name).second) throw std::runtime_error("WAL archive seal record repeats a file");
            table.files.push_back(std::move(file));
        }
        table.deletion_floor = reader.Le(8U);
        if (table.deletion_floor != 0U && (!table.revision || table.deletion_floor > *table.revision))
            throw std::runtime_error("WAL archive deletion floor exceeds its sealed position");
        record.tables.push_back(std::move(table));
    }
    record.commits = ReadSections(reader);
    if (reader.remaining() != 0U) throw std::runtime_error("WAL archive seal record has trailing bytes");
    record.coverage = crypto::Sha256Of(covered);
    if (!std::ranges::equal(*record.coverage, body.last(kDigestBytes)))
        throw std::runtime_error("WAL archive seal coverage digest mismatch");
    return record;
}

WalArchiveRecord ReadWalArchiveRecord(const std::filesystem::path& path) {
    const auto input = OpenBackupSourceFile(path);
    return ParseWalArchiveRecord(ReadArchiveBytes(*input, path, kMaxSealBytes));
}

namespace {
std::unique_ptr<SharedFileInput> OpenListedFile(const std::filesystem::path& directory, const WalArchiveFile& expected) {
    const auto path = directory / expected.name;
    auto input = OpenBackupSourceFile(path);
    auto remaining = ArchiveInputSize(*input, path);
    if (remaining != expected.size) throw std::runtime_error("WAL archive file length does not match its inventory: " + path.string());
    std::uint32_t crc = 0U;
    crypto::Sha256 digest;
    if (const auto version = ArchiveManifestVersion(expected.name)) {
        const auto bytes = ReadArchiveBytes(*input, path, kStoreManifestMaxSize);
        if (WalArchiveContentName("table." + std::to_string(*version), bytes) + ".manifest" != expected.name)
            throw std::runtime_error("WAL archive metadata digest does not match " + path.string());
        crc = Crc32(bytes);
        digest.Update(bytes);
    } else {
        std::array<std::uint8_t, 65536> buffer{};
        while (remaining != 0U) {
            const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(), remaining));
            input->read(reinterpret_cast<char*>(buffer.data()), static_cast<std::streamsize>(count));
            if (!*input) throw std::runtime_error("WAL archive file changed while reading: " + path.string());
            crc = Crc32Extend(crc, buffer.data(), count);
            digest.Update(std::span(buffer).first(count));
            remaining -= count;
        }
        if (input->peek() != std::char_traits<char>::eof() || input->bad())
            throw std::runtime_error("WAL archive file changed while reading: " + path.string());
    }
    if (crc != expected.crc32) throw std::runtime_error("WAL archive file checksum does not match its inventory: " + path.string());
    if (digest.Finish() != expected.digest)
        throw std::runtime_error("WAL archive file digest does not match its inventory: " + path.string());
    input->clear();
    input->seekg(0, std::ios::beg);
    if (!*input) throw std::runtime_error("cannot rewind WAL archive file: " + path.string());
    return input;
}
}  // namespace

std::unique_ptr<SharedFileInput> OpenWalArchiveInventoryFile(const std::filesystem::path& directory,
    const WalArchiveFile& expected) {
    RequireInventoryName(expected.name);
    return OpenListedFile(directory, expected);
}

std::uint64_t ReadWalArchiveRequests(const std::filesystem::path& directory, const WalArchiveFile& expected,
    const StoreId& data_dir, const TxnRequestVisitor& visit) {
    RequireMetadataName(expected.name, kRequestsPrefix, "");
    const auto input = OpenListedFile(directory, expected);
    const auto extent = ReadTxnRequests(*input, data_dir, visit);
    // Unlike the live inventory, a published file has no interrupted append.
    if (extent.bytes != extent.file_bytes || extent.last_txn == 0U)
        throw std::runtime_error("WAL archive ID file is damaged: " + (directory / expected.name).string());
    return extent.last_txn;
}

std::vector<std::uint8_t> ReadWalArchiveMetadata(const std::filesystem::path& directory,
    const std::string& name, std::string_view prefix, std::string_view suffix, std::uint64_t limit) {
    RequireMetadataName(name, prefix, suffix);
    const auto path = directory / name;
    const auto input = OpenBackupSourceFile(path);
    auto bytes = ReadArchiveBytes(*input, path, limit);
    if (WalArchiveContentName(prefix, bytes) + std::string(suffix) != name)
        throw std::runtime_error("WAL archive metadata digest does not match " + path.string());
    return bytes;
}

std::vector<std::uint8_t> SerializeWalArchiveChain(const StoreId& directory, std::uint64_t captured_ms,
    std::uint64_t certified_floor_ms) {
    std::vector<std::uint8_t> bytes(kChainMagic.begin(), kChainMagic.end());
    WriteLe16(bytes, certified_floor_ms ? kTimedChainFormat : kChainFormat);
    WriteLe16(bytes, 0U);
    AppendId(bytes, directory);
    WriteLe64(bytes, captured_ms);
    if (certified_floor_ms) WriteLe64(bytes, certified_floor_ms);
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

std::uint64_t ParseWalArchiveChain(const std::vector<std::uint8_t>& bytes, const StoreId& directory,
    std::uint64_t* certified_floor_ms) {
    if ((bytes.size() != kChainBytes && bytes.size() != kTimedChainBytes) ||
        !std::equal(kChainMagic.begin(), kChainMagic.end(), bytes.begin()))
        throw std::runtime_error("not a WAL archive chain file");
    const std::vector<std::uint8_t> body(bytes.begin(), bytes.end() - 4);
    RecordReader reader(bytes);
    (void)reader.Text(body.size());
    if (static_cast<std::uint32_t>(reader.Le(4U)) != Crc32(body)) throw std::runtime_error("WAL archive chain file checksum mismatch");
    RecordReader fields(body);
    (void)fields.Text(kChainMagic.size());
    const auto format = fields.Le(2U);
    if (format != (bytes.size() == kChainBytes ? kChainFormat : kTimedChainFormat) || fields.Le(2U) != 0U)
        throw std::runtime_error("unknown WAL archive chain file format");
    if (fields.Id() != directory) throw std::runtime_error("WAL archive chain file belongs to another data directory");
    const auto captured = fields.Le(8U);
    if (captured == 0U) throw std::runtime_error("WAL archive chain file names no record");
    const auto floor = format == kTimedChainFormat ? fields.Le(8U) : 0U;
    if (format == kTimedChainFormat && floor == 0U) throw std::runtime_error("WAL archive chain has a zero certified time floor");
    if (certified_floor_ms) *certified_floor_ms = floor;
    return captured;
}

std::string WalArchiveTableDirName(const StoreId& epoch) { return "table." + StoreIdHex(epoch); }

std::string WalArchiveDirectoryDirName(const StoreId& directory) { return "directory." + StoreIdHex(directory); }

std::string WalArchiveRecordName(std::uint64_t captured_ms) {
    std::array<char, 32> digits{};
    std::snprintf(digits.data(), digits.size(), "%020llu", static_cast<unsigned long long>(captured_ms));
    return "seal." + std::string(digits.data());
}

std::optional<std::uint64_t> ParseWalArchiveRecordName(std::string_view name) {
    constexpr std::string_view prefix = "seal.";
    std::uint64_t captured = 0U;
    if (!name.starts_with(prefix) || name.size() != prefix.size() + 20U || !Digits(name.substr(prefix.size()), &captured))
        return std::nullopt;
    return captured;
}

std::optional<StoreId> ParseWalArchiveTableDirName(std::string_view name) {
    constexpr std::string_view prefix = "table.";
    if (!name.starts_with(prefix)) return std::nullopt;
    return ParseHexId(name.substr(prefix.size()));
}

std::optional<std::uint64_t> WalArchiveSegmentLast(std::string_view name) {
    if (const auto segment = ParseWalArchiveSegmentName(name, 2U)) return segment->last;
    if (const auto segment = ParseWalArchiveSegmentName(name, 3U)) return segment->last;
    return std::nullopt;
}

std::string WalArchiveContentName(std::string_view prefix, const std::vector<std::uint8_t>& bytes) {
    return ContentName(prefix, crypto::Sha256Of(bytes));
}

void RemoveWalArchiveStaging(const std::filesystem::path& data_dir, bool sync_if_missing) {
    const auto staging = data_dir / std::string(kWalArchiveStagingName);
    std::error_code ec;
    const auto status = std::filesystem::symlink_status(staging, ec);
    if (ec == std::errc::no_such_file_or_directory || status.type() == std::filesystem::file_type::not_found) {
        if (sync_if_missing) SyncDirectoryPath(data_dir);
        return;
    }
    if (ec) throw std::filesystem::filesystem_error("cannot inspect WAL archive staging", staging, ec);
    std::filesystem::remove_all(staging);
    SyncDirectoryPath(data_dir);
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "WAL archive chain ended",
        {{"data_dir", data_dir.string()}});
}

namespace {
// The bytes of the local session, if the chain continues. Seals of the
// formats before 6 are not read, so a chain that wrote them ends here.
std::optional<std::vector<std::uint8_t>> OpenSession(const std::filesystem::path& staging) {
    const auto session = staging / kSessionName;
    if (!std::filesystem::exists(session)) return std::nullopt;
    auto bytes = LoadFile(session, kSessionBytes);
    const auto tagged = [&](const auto& tag) {
        return bytes.size() == kSessionBytes && std::equal(tag.begin(), tag.end(), bytes.end() - 8);
    };
    const bool current = tagged(kSessionTag);
    if ((!current && !tagged(kOldSessionTag) && bytes.size() != kUntaggedSessionBytes) ||
        ReadLe32(bytes, bytes.size() - 4U) != Crc32(bytes.data(), bytes.size() - 4U))
        throw std::runtime_error("invalid WAL archive session");
    if (current) return bytes;
    // The session goes last, so the next start repeats an interrupted removal.
    for (const auto& entry : SortedEntries(staging))
        if (entry.filename() != kSessionName) std::filesystem::remove_all(entry);
    SyncDirectoryPath(staging);
    RemoveWalArchiveStaging(staging.parent_path());
    LogMessage(LogLevel::kWarn, LogComponent::kStore,
        "WAL archive chain used an older seal format; a new chain starts and needs a new backup",
        {{"data_dir", staging.parent_path().string()}});
    return std::nullopt;
}

// Restore reads every seal of a directory to find its chain. A new chain
// next to seals of another format could never be restored.
void RequireCurrentSeals(const std::filesystem::path& directory) {
    if (std::filesystem::symlink_status(directory).type() == std::filesystem::file_type::not_found) return;
    for (const auto& name : ListBackupSourceDirectory(directory)) {
        if (!ParseWalArchiveRecordName(name.string())) continue;
        const auto input = OpenBackupSourceFile(directory / name);
        std::array<std::uint8_t, 6> header{};
        input->read(reinterpret_cast<char*>(header.data()), static_cast<std::streamsize>(header.size()));
        const auto format = static_cast<std::uint32_t>(header[4]) | (static_cast<std::uint32_t>(header[5]) << 8U);
        if (*input && std::equal(kRecordMagic.begin(), kRecordMagic.end(), header.begin()) && format != kRecordFormat)
            throw std::runtime_error("the WAL archive holds a seal of format " + std::to_string(format) +
                "; start once without archiving, then archive into a new directory: " + (directory / name).string());
    }
}
}  // namespace

std::uint64_t PrepareWalArchiveTimeFloor(const std::filesystem::path& data_dir, const StoreId& directory,
    bool continuing_time_archive) {
    const auto staging = CanonicalBackupPath(data_dir) / kWalArchiveStagingName;
    const auto floor = staging / kWalArchiveTimeFloorName;
    // Before the floor and the staged seals of that chain are read.
    (void)OpenSession(staging);
    if (std::filesystem::symlink_status(floor).type() != std::filesystem::file_type::not_found) {
        auto input = OpenBackupSourceFile(floor);
        std::uint64_t value = 0U;
        if (!TryParseVersionClockRecord(ReadArchiveBytes(*input, floor, kTimeFloorRecordBytes), &value))
            throw std::runtime_error("invalid WAL archive time floor: " + floor.string());
        input.reset();
        const auto chain = staging / kWalArchiveChainName;
        std::uint64_t certified = 0U;
        if (std::filesystem::exists(chain))
            (void)ParseWalArchiveChain(LoadFile(chain, kTimedChainBytes), directory, &certified);
        if (value < certified) throw std::runtime_error("WAL archive time floor is below the published certificate");
        for (const auto& path : SortedEntries(staging / WalArchiveDirectoryDirName(directory))) {
            if (!ParseWalArchiveRecordName(path.filename().string())) continue;
            const auto record = ReadWalArchiveRecord(path);
            if (record.certified_time_bounds && std::any_of(record.tables.begin(), record.tables.end(), [&](const auto& table) {
                    return table.state == WalArchiveTableState::kSealed && table.time_bound_ms > value;
                })) throw std::runtime_error("WAL archive time floor is below a staged certificate: " + path.string());
        }
        // A previous pass may have replaced its name and failed its directory sync.
        SyncFilePath(floor);
        SyncDirectoryPath(staging);
        SyncParentDirectory(staging);
        return value;
    }
    if (continuing_time_archive && (std::filesystem::exists(staging / kSessionName) ||
            std::filesystem::exists(staging / kWalArchiveChainName)))
        throw std::runtime_error("WAL archive time floor is missing: " + floor.string());
    if (!EnsureDirectoryPathExists(staging, true)) SyncParentDirectory(staging);
    AtomicWrite(floor, SerializeVersionClockRecord(1U), true, true);
    return 1U;
}

WalArchiver::WalArchiver(TableCatalog& catalog, WalArchiveConfig config)
    : catalog_(catalog), config_(std::move(config)),
      directory_id_(ReadDataDirManifest(catalog.config_.data_dir).value().data_dir_id),
      staging_(CanonicalBackupPath(catalog.config_.data_dir) / kWalArchiveStagingName),
      persisted_time_floor_ms_(catalog.archive_time_floor_ms_.load(std::memory_order_acquire)),
      time_enabled_(persisted_time_floor_ms_ != 0U),
      time_pause_limit_(kTimePauseLimit) {
    RequireWalArchiveOutside(config_, catalog.config_.data_dir);
    std::lock_guard lock(status_mutex_);
    status_.mode = config_.directory.empty() ? "command" : "dir";
}

WalArchiver::~WalArchiver() { Stop(/*final_pass=*/false); }

void WalArchiver::Start() {
    const auto continued = OpenSession(staging_);
    if (!EnsureDirectoryPathExists(staging_, true)) SyncParentDirectory(staging_);
    if (!config_.directory.empty()) destination_ = CanonicalBackupPath(config_.directory);
    const auto endpoint = destination_.empty() ? "command:" + config_.command : "dir:" + destination_.generic_string();
    const auto fingerprint = WalArchiveContentName(kDestinationPrefix, {endpoint.begin(), endpoint.end()});
    const auto session = staging_ / kSessionName;
    if (continued) {
        const auto& bytes = *continued;
        if (!std::equal(fingerprint.begin(), fingerprint.end(), bytes.begin() + static_cast<std::ptrdiff_t>(chain_id_.size())))
            throw std::runtime_error("WAL archive destination changed; restore the original destination or explicitly end the chain");
        std::copy_n(bytes.begin(), chain_id_.size(), chain_id_.begin());
        destination_parent_syncs_ = ReadLe32(bytes, chain_id_.size() + fingerprint.size());
        if (chain_id_ == StoreId{} || (destination_parent_syncs_ == 0U) != destination_.empty())
            throw std::runtime_error("invalid WAL archive session identity or destination");
        SyncFilePath(session);
        SyncDirectoryPath(staging_);
    } else {
        chain_id_ = NewStoreId();
        if (!destination_.empty()) {
            auto ancestor = destination_.parent_path();
            destination_parent_syncs_ = 1U;
            while (!std::filesystem::exists(ancestor) && ancestor != ancestor.parent_path()) {
                ++destination_parent_syncs_;
                ancestor = ancestor.parent_path();
            }
        }
        // A writer of older seals rejects this tag before starting its worker,
        // including when its destination is a command it cannot read back.
        std::vector<std::uint8_t> bytes(chain_id_.begin(), chain_id_.end());
        bytes.insert(bytes.end(), fingerprint.begin(), fingerprint.end());
        WriteLe32(bytes, destination_parent_syncs_);
        bytes.insert(bytes.end(), kSessionTag.begin(), kSessionTag.end());
        WriteLe32(bytes, Crc32(bytes));
        AtomicWrite(session, bytes, true, true);
    }
    const auto own = WalArchiveDirectoryDirName(directory_id_);
    // An interrupted pass leaves temporary files. Staged table, users and
    // ledger files and a staged seal record stay: the next pass ships them.
    for (const auto& entry : SortedEntries(staging_)) {
        const auto name = entry.filename().string();
        const bool directory = std::filesystem::is_directory(std::filesystem::symlink_status(entry));
        if ((name == kWalArchiveChainName || name == kWalArchiveTimeFloorName || name == kLastRecordName ||
                name == kSessionName || name == kRetentionName) &&
            std::filesystem::is_regular_file(std::filesystem::symlink_status(entry))) continue;
        if (!directory || (name != own && !ParseWalArchiveTableDirName(name))) {
            std::filesystem::remove_all(entry);
            continue;
        }
        for (const auto& file : SortedEntries(entry)) {
            const auto file_name = file.filename().string();
            if (file_name.front() != '.' && file_name.find(".tmp.") == std::string::npos) continue;
#ifdef _WIN32
            std::filesystem::remove_all(std::filesystem::path(BackupWindowsApiName(file.native(),
                file.native().starts_with(L"\\\\?\\"))));
#else
            std::filesystem::remove_all(file);
#endif
        }
    }
    const auto chain = staging_ / std::string(kWalArchiveChainName);
    if (std::filesystem::exists(chain)) {
        predecessor_ms_ = ParseWalArchiveChain(LoadFile(chain, kTimedChainBytes), directory_id_);
    }
    const auto last = staging_ / kLastRecordName;
    if (predecessor_ms_ != 0U && std::filesystem::exists(last)) {
        const auto record = ReadWalArchiveRecord(last);
        if (record.directory != directory_id_ || record.chain != chain_id_ || record.captured_ms > predecessor_ms_)
            throw std::runtime_error("WAL archive catalog snapshot does not belong to this chain");
        for (const auto& table : record.tables)
            if (!table.manifest.empty()) last_captured_.try_emplace(table.epoch, table);
        request_txn_ = record.commits.request_txn;
    }
    // The server does not serve yet, so no result can leave its file before.
    catalog_.Requests().SetArchiveFloor(request_txn_);
    SyncDirectoryPath(staging_);
    worker_ = std::jthread([this](std::stop_token stop) { Run(std::move(stop)); });
}

void WalArchiver::Stop(bool final_pass) noexcept {
    if (worker_.joinable()) {
        worker_.request_stop();
        wait_cv_.notify_all();
        worker_.join();
    }
    if (final_pass) {
        usage_scans_.clear();
        command_deadline_ = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        RunPassLogged({}, /*sample_usage=*/false);
    }
}

void WalArchiver::Run(std::stop_token stop) {
    auto next_pass = std::chrono::steady_clock::now();
    while (!stop.stop_requested()) {
        if (std::chrono::steady_clock::now() >= next_pass) {
            RunPassLogged(stop);
            next_pass = std::chrono::steady_clock::now() + config_.interval;
        } else {
            std::lock_guard lock(pass_mutex_);
            SampleUsage(stop);
        }
        std::unique_lock lock(wait_mutex_);
        (void)wait_cv_.wait_until(lock, stop,
            std::min(next_pass, std::chrono::steady_clock::now() + std::chrono::seconds(1)), [] { return false; });
    }
}

void WalArchiver::RunPassLogged(std::stop_token cancel, bool sample_usage) noexcept {
    try {
        RunPass(std::move(cancel), sample_usage);
    } catch (const std::exception& error) {
        try {
            LogMessage(LogLevel::kWarn, LogComponent::kStore, "WAL archive pass failed; the next pass retries",
                {{"error", error.what()}});
        } catch (...) {
            std::fprintf(stderr, "WAL archive pass failed: %s\n", error.what());
        }
    }
}

void WalArchiver::RunPass(std::stop_token cancel, bool sample_usage) {
    std::lock_guard lock(pass_mutex_);
    try {
        Pass(cancel);
    } catch (const std::exception& error) {
        std::optional<std::uint64_t> staged;
        try { staged = StagedBytes(); } catch (const std::exception&) {}
        {
            std::lock_guard status_lock(status_mutex_);
            status_.error = error.what();
            if (staged) status_.staged_bytes = *staged;
        }
        if (sample_usage) SampleUsage(cancel);
        throw;
    }
    if (sample_usage) SampleUsage(cancel);
}

WalArchiveStatus WalArchiver::Status() const {
    std::lock_guard lock(status_mutex_);
    return status_;
}

std::uint64_t WalArchiver::BackupSeal(bool* time_certified) const {
    const auto chain = staging_ / kWalArchiveChainName;
    if (!std::filesystem::exists(chain)) return 0U;
    std::uint64_t floor = 0U;
    const auto capture = ParseWalArchiveChain(LoadFile(chain, kTimedChainBytes), directory_id_, &floor);
    *time_certified = floor != 0U;
    return capture;
}

void WalArchiver::Pass(std::stop_token cancel) {
    command_stop_ = cancel;
    destination_parents_synced_ = false;
    auto capture = CaptureCatalog(cancel);
    // Recover the preceding publication before reusing any of its positions.
    // A destination failure still lets this pass seal and stage its WALs.
    std::exception_ptr pending_failure;
    try {
        if (predecessor_ms_ == 0U && !destination_.empty())
            RequireCurrentSeals(destination_ / WalArchiveDirectoryDirName(directory_id_));
        if (predecessor_ms_ != 0U && !destination_.empty()) {
            const auto previous = ReadWalArchiveRecord(destination_ / WalArchiveDirectoryDirName(directory_id_) /
                WalArchiveRecordName(predecessor_ms_));
            if (previous.directory != directory_id_ || previous.chain != chain_id_ || previous.captured_ms != predecessor_ms_)
                throw std::runtime_error("WAL archive destination does not hold its chain predecessor");
        }
        FinishStagedRecords();
        ResumeRetention();
    }
    catch (const std::exception&) { pending_failure = std::current_exception(); }
    if (cancel.stop_requested()) throw std::runtime_error("WAL archive pass stopped");
    // The tables of a pass share one pause limit, so the table that waits
    // longest for a time bound goes first. All others keep their order.
    std::map<StoreId, std::uint32_t> waiting;
    std::vector<std::pair<std::uint32_t, CatalogCapture::TableCapture*>> order;
    for (auto& table : capture.tables) {
        const auto found = passes_without_time_.find(table.entry.epoch);
        const auto passes = found == passes_without_time_.end() ? 0U : found->second;
        if (passes != 0U) waiting.emplace(table.entry.epoch, passes);
        order.emplace_back(passes < kPassesBeforePause ? 0U : passes, &table);
    }
    passes_without_time_ = std::move(waiting);
    std::stable_sort(order.begin(), order.end(), [](const auto& left, const auto& right) { return left.first > right.first; });
    time_pause_left_ = time_pause_limit_;
    std::optional<std::string> failure;
    for (const auto& item : order) {
        auto& table = *item.second;
        if (!table.manifest_error) {
            try { StageTable(table); }
            catch (const std::exception& error) { table.manifest_error = error.what(); }
        }
        if (!failure && table.manifest_error) failure = "table " + table.entry.name + ": " + *table.manifest_error;
        if (table.entry.state != WalArchiveTableState::kSealed) UseLastCapture(table.entry);
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_ARCHIVE_AFTER_STAGE_ONCE");
    if (pending_failure) std::rethrow_exception(pending_failure);
    StageRequests(capture.commits);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_ARCHIVE_AFTER_REQUESTS_STAGE_ONCE");
    catalog_.migration_health_->Check();
    const auto captured = std::max({capture.captured_ms, predecessor_ms_ + 1U, last_attempt_ms_ + 1U});
    last_attempt_ms_ = captured;
    // Everything staged, of these tables and of tables gone since.
    std::map<StoreId, WalArchiveTableEntry> entries;
    try {
        ShipStaged(entries, capture);
    } catch (const ArchiveConflictError& error) {
        // A conversion to native WAL writes the segments that a slot retains
        // again under their old names. The archive of the ended chain keeps
        // the old bytes, so a new chain can never use the same archive.
        throw std::runtime_error(std::string(error.what()) +
            "; start once without archiving, then archive into a new directory");
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_ARCHIVE_AFTER_SHIP_ONCE");
    WalArchiveRecord record{directory_id_, captured, predecessor_ms_, capture.users, capture.ledger, {}};
    record.chain = chain_id_;
    record.certified_time_bounds = time_enabled_;
    record.commits = capture.commits;
    for (auto& item : capture.tables) {
        if (auto shipped = entries.extract(item.entry.epoch); !shipped.empty())
            item.entry.files = std::move(shipped.mapped().files);
        record.tables.push_back(std::move(item.entry));
    }
    for (auto& [_, entry] : entries)
        if (!entry.files.empty()) record.tables.push_back(std::move(entry));
    const auto retention = PlanRetention(record);
    SetWalArchiveCoverage(record);
    catalog_.migration_health_->Check();
    const auto floor = catalog_.archive_time_floor_ms_.load(std::memory_order_acquire);
    if (floor > persisted_time_floor_ms_) {
        AtomicWrite(staging_ / kWalArchiveTimeFloorName, SerializeVersionClockRecord(floor), true, true);
        persisted_time_floor_ms_ = floor;
    }
    PublishRecord(record);
    RememberRecord(record);
    RemoveShipped(record);
    ApplyRetention(retention);
    const auto staged_bytes = StagedBytes();
    {
        std::lock_guard lock(status_mutex_);
        status_.last_seal_ms = captured;
        status_.last_txn = record.commits.last_txn;
        status_.tables.clear();
        for (const auto& table : record.tables)
            if (table.state == WalArchiveTableState::kSealed)
                status_.tables.push_back({table.name, *table.revision, table.time_bound_ms});
        status_.error = failure;
        status_.staged_bytes = staged_bytes;
    }
    if (failure) throw std::runtime_error(*failure);
}

void WalArchiver::FinishStagedRecords() {
    const auto directory_name = WalArchiveDirectoryDirName(directory_id_);
    for (const auto& path : SortedEntries(staging_ / directory_name)) {
        const auto name = path.filename().string();
        if (!ParseWalArchiveRecordName(name)) continue;
        const auto record = ReadWalArchiveRecord(path);
        if (record.directory != directory_id_ || record.chain != chain_id_ || WalArchiveRecordName(record.captured_ms) != name ||
            (record.captured_ms != predecessor_ms_ && record.predecessor_ms != predecessor_ms_))
            throw std::runtime_error("staged WAL archive seal record has the wrong identity");
        if (record.certified_time_bounds && std::any_of(record.tables.begin(), record.tables.end(), [&](const auto& table) {
                return table.state == WalArchiveTableState::kSealed && table.time_bound_ms > persisted_time_floor_ms_;
            })) throw std::runtime_error("staged WAL archive seal exceeds the durable time floor");
        // An earlier attempt may have published the intent's name before
        // its directory sync failed. Make it durable before shipping it.
        SyncDirectoryPath(path.parent_path());
        const auto dependency = [&](const std::string& relative, const std::string& filename,
                                    const WalArchiveFile* expected = nullptr) {
            const auto local = staging_ / relative / filename;
            if (std::filesystem::exists(local)) (void)Ship(local, relative, filename, expected);
            else if (!destination_.empty()) (void)OpenBackupSourceFile(destination_ / relative / filename);
            // Only cleanup of an already published seal can retire a staged
            // segment or ID file when the command destination cannot be read back.
            else if (expected && (filename.ends_with(".wal") || IsMetadataName(filename, kRequestsPrefix, "")) &&
                record.captured_ms != predecessor_ms_)
                throw std::runtime_error("missing staged WAL archive file: " + local.string());
        };
        if (!record.users.empty()) {
            dependency(directory_name, record.users);
            if (!destination_.empty())
                (void)ReadWalArchiveMetadata(destination_ / directory_name, record.users, "users", "", kMaxUsersFileBytes);
        }
        if (!record.ledger.empty()) {
            dependency(directory_name, record.ledger);
            if (!destination_.empty())
                (void)ReadWalArchiveMetadata(destination_ / directory_name, record.ledger, "migrations", "", kMaxMigrationRecordsBytes);
        }
        for (const auto& file : record.commits.request_files) {
            dependency(directory_name, file.name, &file);
            if (!destination_.empty()) (void)ReadWalArchiveRequests(destination_ / directory_name, file, directory_id_);
        }
        for (const auto& table : record.tables) {
            if (table.manifest.empty() && table.files.empty()) continue;
            const auto relative = WalArchiveTableDirName(table.epoch);
            if (!table.manifest.empty()) {
                dependency(relative, table.manifest);
                if (!destination_.empty())
                    (void)ReadWalArchiveMetadata(destination_ / relative, table.manifest,
                        "table." + std::to_string(table.schema_version), ".manifest", kStoreManifestMaxSize);
            }
            for (const auto& file : table.files) {
                dependency(relative, file.name, &file);
                if (!destination_.empty()) (void)OpenWalArchiveInventoryFile(destination_ / relative, file);
            }
        }
        // Equal bytes count as shipped, so a record shipped before a crash
        // ships again unchanged. A different record under its name, of an
        // older chain, means this one was never published: it is dropped,
        // and the next record lists its files.
        try {
            (void)Ship(path, directory_name, name);
        } catch (const ArchiveConflictError&) {
            std::filesystem::remove(path);
            SyncDirectoryPath(path.parent_path());
            throw;
        }
        AtomicWrite(staging_ / std::string(kWalArchiveChainName), SerializeWalArchiveChain(directory_id_, record.captured_ms,
            record.certified_time_bounds ? persisted_time_floor_ms_ : 0U),
            true, true);
        predecessor_ms_ = record.captured_ms;
        RememberRecord(record);
        RemoveShipped(record);
    }
}

WalArchiver::CatalogCapture WalArchiver::CaptureCatalog(std::stop_token cancel) {
    // Names, epochs, manifests, grants and the ledger as backup captures
    // them: under the metadata gate, which named migrations hold through
    // their decision and completion.
    auto& gate = catalog_.backup_metadata_gate_;
    if (!gate.lock(cancel)) throw std::runtime_error("WAL archive pass stopped");
    std::unique_lock metadata(gate, std::adopt_lock);
    std::unique_lock operations(catalog_.operations_mutex_);
    catalog_.migration_health_->Check();
    if (ReadMigrationJournal(catalog_.config_.data_dir))
        throw MigrationRecoveryRequiredError("WAL archive requires completed migrations");
    CatalogCapture capture;
    {
        std::shared_lock lock(catalog_.tables_mutex_);
        std::set<StoreId> epochs;
        for (const auto& [name, table] : catalog_.tables_) {
            if (catalog_.fenced_.contains(name)) continue;
            auto& item = capture.tables.emplace_back();
            item.table = table;
            item.entry.name = name;
            item.entry.epoch = table->store_id();
            epochs.insert(item.entry.epoch);
        }
        for (const auto& [name, fence] : catalog_.fenced_) {
            auto& entry = capture.tables.emplace_back().entry;
            entry.name = name;
            // The catalog reserves the epoch under its fenced name, which
            // can differ from the old Table object after a swap or rename.
            if (fence.epoch && epochs.insert(*fence.epoch).second) entry.epoch = *fence.epoch;
            entry.state = WalArchiveTableState::kFenced;
            entry.reason = fence.reason;
        }
    }
    // A commit holds its tables until it has stored its transaction, and a
    // table joins or leaves the catalog under operations_mutex_. So a table
    // that a commit through last_txn names and this list lacks was dropped.
    capture.commits.last_txn = catalog_.last_txn_.load();
    capture.commits.request_window_ms = static_cast<std::uint64_t>(catalog_.config_.request_id_window.count());
    capture.commits.request_max_bytes = catalog_.config_.request_id_max_bytes;
    if (auto* hook = catalog_.backup_hook_.load(std::memory_order_acquire))
        hook->Run(BackupTestHook::Point::kAfterArchiveTableList, {}, 0U);
    std::vector<std::tuple<std::filesystem::path, std::string, std::vector<std::uint8_t>>> staged;
    for (auto& item : capture.tables) {
        auto& entry = item.entry;
        if (!item.table) continue;
        const char* reason = nullptr;
        const auto lease = item.table->TryAcquireForArchive(&reason);
        if (!lease) {
            entry.state = reason ? WalArchiveTableState::kFenced : WalArchiveTableState::kBusy;
            if (reason) entry.reason = reason;
            continue;
        }
        std::vector<std::uint8_t> bytes;
        try {
            bytes = LoadFile(StoreManifestPath(lease->store().data_dir()), kStoreManifestMaxSize);
            entry.schema_version = ParseStoreManifest(bytes).schema.version;
        } catch (const std::runtime_error& error) {
            item.manifest_error = error.what();
            continue;
        } catch (const std::invalid_argument& error) {
            item.manifest_error = error.what();
            continue;
        }
        entry.manifest = WalArchiveContentName("table." + std::to_string(entry.schema_version), bytes) + ".manifest";
        if (shipped_manifests_[entry.epoch] != entry.manifest)
            staged.emplace_back(staging_ / WalArchiveTableDirName(entry.epoch), entry.manifest, std::move(bytes));
    }
    const auto root = staging_ / WalArchiveDirectoryDirName(directory_id_);
    if (const auto users = ReadUsersFile(catalog_.config_.data_dir)) {
        auto bytes = EncodeUsers(*users);
        capture.users = WalArchiveContentName("users", bytes);
        if (capture.users != shipped_users_) staged.emplace_back(root, capture.users, std::move(bytes));
    }
    const auto ledger_path = catalog_.config_.data_dir / std::string(kMigrationsFileName);
    if (std::filesystem::exists(ledger_path)) {
        auto bytes = LoadFile(ledger_path, kMaxMigrationRecordsBytes);
        capture.ledger = WalArchiveContentName("migrations", bytes);
        if (capture.ledger != shipped_ledger_) staged.emplace_back(root, capture.ledger, std::move(bytes));
    }
    capture.captured_ms = UnixMillisNow();
    operations.unlock();
    metadata.unlock();
    for (const auto& [path, name, bytes] : staged) StageBytes(path, name, bytes);
    return capture;
}

void WalArchiver::StageBytes(const std::filesystem::path& directory, const std::string& name,
    const std::vector<std::uint8_t>& bytes) {
    RequireFileName(name);
    if (!EnsureDirectoryPathExists(directory, true)) SyncParentDirectory(directory);
    const auto path = directory / name;
    if (std::filesystem::exists(path)) {
        if (LoadFile(path, bytes.size()) != bytes)
            throw std::runtime_error("staged WAL archive file has different bytes: " + path.string());
        SyncDirectoryPath(directory);
        return;
    }
    AtomicWrite(path, bytes, true, true);
}

void WalArchiver::UseLastCapture(WalArchiveTableEntry& entry) const {
    const auto previous = last_captured_.find(entry.epoch);
    if (previous == last_captured_.end() || (!previous->second.revision && !entry.manifest.empty())) return;
    entry.manifest = previous->second.manifest;
    entry.schema_version = previous->second.schema_version;
    entry.revision = previous->second.revision;
    entry.time_bound_ms = previous->second.time_bound_ms;
}

std::optional<ChunkStore::ArchiveSeal> WalArchiver::TrySampleTimeCut(Table& table, ChunkStore& store) {
#ifdef CHUNKDB_BENCH_CONSTANT_COMMIT_TIME
    (void)table;
    (void)store;
    return std::nullopt;
#else
    // APPLY retains the primary's clock. It cannot promise a local bound.
    if (!time_enabled_ || store.follower()) return std::nullopt;
    const auto epoch = table.store_id();
    if (auto seal = SampleTimeCut(table, store, /*paused=*/false)) {
        passes_without_time_.erase(epoch);
        return seal;
    }
    auto& passes = passes_without_time_[epoch];
    if (passes < kPassesBeforePause || time_pause_left_ <= std::chrono::steady_clock::duration::zero()) {
        ++passes;
        return std::nullopt;
    }
    const auto started = std::chrono::steady_clock::now();
    std::optional<ChunkStore::ArchiveSeal> seal;
    if (const auto pause = table.TryPauseAdmission(started + time_pause_left_, command_stop_))
        seal = SampleTimeCut(table, store, /*paused=*/true);
    const auto spent = std::chrono::steady_clock::now() - started;
    time_pause_left_ -= std::min(time_pause_left_, spent);
    if (seal) {
        passes_without_time_.erase(epoch);
    } else if (spent >= time_pause_limit_) {
        // The whole limit was not enough. Another table gets the next one,
        // and writers get some passes without a pause.
        passes = 0U;
    } else {
        ++passes;
    }
    return seal;
#endif
}

std::optional<ChunkStore::ArchiveSeal> WalArchiver::SampleTimeCut(Table& table, ChunkStore& store, bool paused) {
    // During a pause this lease is the only one. The count can still rise for
    // a moment, because a new caller counts itself before it sees the pause.
    if (!paused && table.active_leases_.load(std::memory_order_seq_cst) != 1U) return std::nullopt;
    const auto floor = std::max(UnixMillisNow(), catalog_.archive_time_floor_ms_.load(std::memory_order_relaxed));
    auto last = store.last_commit_time_ms_.load(std::memory_order_relaxed);
    while (!store.last_commit_time_ms_.compare_exchange_weak(last, std::max(last, floor), std::memory_order_relaxed)) {}
    const auto bound = std::max(last, floor);
    // Publish the clock advance into the lease counter's modification order.
    // Later Acquire and TryAcquire calls see it through the release
    // sequence. An earlier write has either released its lease (and taken
    // its revision before the sample below), or prevents certification.
    // The end of a pause publishes the advance in the same way.
    if (table.active_leases_.fetch_add(0U, std::memory_order_seq_cst) != 1U && !paused) return std::nullopt;
    catalog_.archive_time_floor_ms_.store(bound, std::memory_order_release);
    return ChunkStore::ArchiveSeal{store.version_clock_.load(std::memory_order_seq_cst) - 1U, bound};
}

void WalArchiver::StageTable(CatalogCapture::TableCapture& capture) {
    auto& entry = capture.entry;
    if (entry.state != WalArchiveTableState::kUnsealed) return;
    const char* reason = nullptr;
    const auto lease = capture.table->TryAcquireForArchive(&reason);
    if (!lease) {
        entry.state = reason ? WalArchiveTableState::kFenced : WalArchiveTableState::kBusy;
        if (reason) entry.reason = reason;
        return;
    }
    auto& store = lease->store();
    // The table may have reopened after the metadata gate was released.
    // Seal it only against the manifest this record names.
    const auto bytes = LoadFile(StoreManifestPath(store.data_dir()), kStoreManifestMaxSize);
    if (WalArchiveContentName("table." + std::to_string(entry.schema_version), bytes) + ".manifest" != entry.manifest)
        return;
    try {
        store.PassFeedRecoveryCut();
        const auto seal = store.SealForArchive(TrySampleTimeCut(*capture.table, store));
        const auto directory = staging_ / WalArchiveTableDirName(entry.epoch);
        // A retry may outlive the table and a command destination cannot be
        // read back. A pending segment never exists without its schema.
        const auto keep_manifest = [&] {
            if (!std::filesystem::exists(directory / entry.manifest))
                AtomicWrite(directory / entry.manifest, bytes, true, true);
        };
        if (store.StageForArchive(directory, keep_manifest) != 0U && destination_.empty()) InvalidateUsage(entry.epoch);
        if (std::filesystem::exists(directory)) keep_manifest();
        if (seal) {
            entry.state = WalArchiveTableState::kSealed;
            entry.revision = seal->revision;
            entry.time_bound_ms = seal->time_bound_ms;
            entry.deletion_floor = store.RetainedDeletionFloor();
        }
    } catch (const std::exception&) {
        const auto* fence = Table::StoreFenceReason(store);
        if (!fence) throw;
        entry.state = WalArchiveTableState::kFenced;
        entry.reason = fence;
    }
}

void WalArchiver::StageRequests(WalArchiveCommits& commits) {
    commits.request_txn = request_txn_;
    const auto suffix = catalog_.Requests().ArchiveSuffix();
    if (!suffix) return;
    WalArchiveFile file;
    crypto::Sha256 digest;
    suffix->Write([&](std::span<const std::uint8_t> bytes) {
        file.size += bytes.size();
        file.crc32 = Crc32Extend(file.crc32, bytes.data(), bytes.size());
        digest.Update(bytes);
    });
    file.digest = digest.Finish();
    file.name = ContentName(kRequestsPrefix, file.digest);
    const auto directory = staging_ / WalArchiveDirectoryDirName(directory_id_);
    if (!EnsureDirectoryPathExists(directory, true)) SyncParentDirectory(directory);
    AtomicWriteStream(directory / file.name, [&](const AtomicFileSink& sink) { suffix->Write(sink); }, true, true);
    // The bytes are a raw copy. Damage has to stop the pass here, while the
    // results are still in the data directory.
    if (ReadWalArchiveRequests(directory, file, directory_id_) != suffix->last_txn)
        throw std::runtime_error("staged request ID results end at another transaction: " + (directory / file.name).string());
    commits.request_txn = suffix->last_txn;
    commits.request_files.push_back(std::move(file));
}

namespace {
StoreManifest StagedWalManifest(const std::filesystem::path& directory, const StoreId& epoch,
    const std::vector<std::filesystem::path>& files, const std::string& sealed_name) {
    const auto read = [&](const std::string& name) {
        const auto version = ArchiveManifestVersion(name);
        if (!version) throw std::runtime_error("invalid staged WAL manifest: " + name);
        auto manifest = ParseStoreManifest(ReadWalArchiveMetadata(directory, name,
            "table." + std::to_string(*version), ".manifest", kStoreManifestMaxSize));
        if (manifest.store_id != epoch || manifest.schema.version != *version)
            throw std::runtime_error("staged WAL manifest has the wrong identity: " + name);
        return manifest;
    };
    if (!sealed_name.empty()) return read(sealed_name);
    // A detached or busy table may have several staged manifests. The newest
    // schema contains the earlier layouts. Activating a feature keeps the
    // schema version, so admit the features of every staged manifest.
    StoreManifest latest;
    std::uint64_t latest_version = 0U;
    FeatureFlags features{};
    for (const auto& path : files) {
        const auto name = path.filename().string();
        if (!ArchiveManifestVersion(name)) continue;
        auto manifest = read(name);
        features = UnionFeatures(features, manifest.features);
        if (manifest.schema.version <= latest_version) continue;
        latest_version = manifest.schema.version;
        latest = std::move(manifest);
    }
    if (latest_version == 0U) throw std::runtime_error("staged WAL has no table manifest: " + directory.string());
    latest.features = features;
    return latest;
}

WalArchiveFile CheckStagedWal(const std::filesystem::path& path, const Geometry& geometry, const StoreId& epoch,
    FeatureFlags features) {
    WalArchiveFile file{path.filename().string()};
    const auto segment = ParseWalArchiveSegmentName(file.name, geometry.dims());
    if (!segment) throw std::runtime_error("invalid staged WAL segment: " + file.name);
    const auto input = OpenBackupSourceFile(path);
    const auto size = ArchiveInputSize(*input, path);
    crypto::Sha256 digest;
    try {
        const auto range = InspectWalStream(*input, size, geometry, segment->coord, epoch, features, {},
            [&](std::span<const std::uint8_t> bytes) {
                file.size += bytes.size();
                file.crc32 = Crc32Extend(file.crc32, bytes.data(), bytes.size());
                digest.Update(bytes);
            });
        if (file.size != size || input->peek() != std::char_traits<char>::eof() || input->bad())
            throw std::runtime_error("WAL length changed during validation");
        if (range.first != segment->first || range.last != segment->last)
            throw std::runtime_error("WAL range differs from its name");
    } catch (const std::runtime_error& error) {
        throw std::runtime_error("invalid staged WAL segment " + file.name + ": " + error.what());
    }
    file.digest = digest.Finish();
    return file;
}
}  // namespace

void WalArchiver::ShipStaged(std::map<StoreId, WalArchiveTableEntry>& entries, const CatalogCapture& capture) {
    std::map<StoreId, std::string> sealed_manifests;
    for (const auto& item : capture.tables)
        if (item.entry.state == WalArchiveTableState::kSealed)
            sealed_manifests.emplace(item.entry.epoch, item.entry.manifest);
    for (const auto& directory : SortedEntries(staging_)) {
        const auto name = directory.filename().string();
        const auto epoch = ParseWalArchiveTableDirName(name);
        if (!epoch || !std::filesystem::is_directory(directory)) continue;
        auto& entry = entries[*epoch];
        entry.epoch = *epoch;
        entry.state = WalArchiveTableState::kDetached;
        const auto files = SortedEntries(directory);
        std::optional<Geometry> geometry;
        FeatureFlags features{};
        for (const auto& file : files) {
            const auto file_name = file.filename().string();
            if (file_name.front() == '.' || file_name.find(".tmp.") != std::string::npos) continue;
            if (file_name.ends_with(".wal")) {
                if (!geometry) {
                    const auto manifest = StagedWalManifest(directory, *epoch, files, sealed_manifests[*epoch]);
                    geometry.emplace(manifest.geometry, manifest.schema, *manifest.chunk_schema);
                    features = manifest.features;
                }
                const auto checked = CheckStagedWal(file, *geometry, *epoch, features);
                entry.files.push_back(Ship(file, name, file_name, &checked));
            } else if (const auto previous = shipped_manifests_.find(*epoch);
                       previous != shipped_manifests_.end() && previous->second == file_name) {
                entry.files.push_back(Inspect(file));
            } else entry.files.push_back(Ship(file, name, file_name));
        }
        std::map<std::string_view, const WalArchiveFile*> inventory;
        for (const auto& file : entry.files) inventory.emplace(file.name, &file);
        for (const auto& file : entry.files) {
            if (!file.name.ends_with(".wal")) continue;
            const auto dims = geometry->dims();
            const auto segment = ParseWalArchiveSegmentName(file.name, dims);
            if (!segment) throw std::runtime_error("invalid staged WAL segment: " + file.name);
            const auto descriptor = ArchiveBaseFileName(segment->coord, dims, segment->first);
            const auto listed = inventory.find(descriptor);
            if (listed == inventory.end()) throw std::runtime_error("staged WAL has no replay descriptor: " + file.name);
            const auto input = OpenWalArchiveInventoryFile(directory, *listed->second);
            const auto bytes = ReadArchiveBytes(*input, directory / descriptor, ArchiveBaseDescriptorBytes(dims));
            const auto base = ParseArchiveBaseDescriptor(bytes, dims, *epoch, segment->coord, segment->first, kMaxChunkImageFileBytes);
            if (base.kind != ArchiveBaseKind::kImage) continue;
            auto image = std::filesystem::path(descriptor);
            image.replace_extension(".chk");
            const auto pinned = inventory.find(image.string());
            if (pinned == inventory.end() || pinned->second->size != base.image_length ||
                pinned->second->digest != base.image_sha256)
                throw std::runtime_error("staged WAL has no matching pinned base image: " + file.name);
        }
    }
    const auto root_name = WalArchiveDirectoryDirName(directory_id_);
    for (const auto& file : SortedEntries(staging_ / root_name)) {
        const auto file_name = file.filename().string();
        if (ParseWalArchiveRecordName(file_name) || file_name.front() == '.' || file_name.find(".tmp.") != std::string::npos)
            continue;
        const auto& requests = capture.commits.request_files;
        const auto listed = std::find_if(requests.begin(), requests.end(),
            [&](const WalArchiveFile& entry) { return entry.name == file_name; });
        // PublishRecord ships it. The name depends on its results, so a pass that
        // failed before its record would leave a file that no seal ever lists.
        if (listed != requests.end()) continue;
        if (file_name == capture.users || file_name == capture.ledger) (void)Ship(file, root_name, file_name);
        else std::filesystem::remove(file);  // superseded before it shipped
    }
}

WalArchiveFile WalArchiver::Ship(const std::filesystem::path& source, const std::string& relative_dir,
    const std::string& name, const WalArchiveFile* expected) {
    RequireFileName(name);
    const auto check = [&](const WalArchiveFile& shipped) {
        if (expected && *expected != shipped)
            throw std::runtime_error("WAL archive file changed after validation: " + source.string());
    };
    if (!config_.command.empty()) {
        auto file = Inspect(source);
        file.name = name;
        check(file);
        const auto line = ExpandWalArchiveCommand(config_.command, source.string(), relative_dir + "/" + name);
        const int status = RunShellCommand(line, command_stop_, command_deadline_);
        if (!CommandSucceeded(status))
            throw std::runtime_error("--archive-command failed for " + relative_dir + "/" + name + " (status " +
                std::to_string(status) + ")");
        // A command consumes the path itself. Refuse a change during shipment.
        if (expected && Inspect(source) != file)
            throw std::runtime_error("WAL archive file changed during --archive-command: " + source.string());
        return file;
    }
    const auto parent = destination_ / relative_dir;
    const auto target = parent / name;
    (void)EnsureDirectoryPathExists(parent, true);
    // A failed creation sync can leave any ancestor visible on retry.
    if (!destination_parents_synced_) {
        auto directory_to_sync = destination_;
        for (std::uint32_t level = 0; level <= destination_parent_syncs_; ++level) {
            SyncDirectoryPath(directory_to_sync);
            if (directory_to_sync == directory_to_sync.parent_path()) break;
            directory_to_sync = directory_to_sync.parent_path();
        }
        destination_parents_synced_ = true;
    }
    const auto finish_existing = [&] {
        auto shipped = Inspect(source, &target);
        check(shipped);
        // A previous publication may have made the name visible before its
        // directory sync succeeded. Repay that sync before recording the file.
        SyncFilePath(target);
        SyncDirectoryPath(parent);
        shipped.name = name;
        return shipped;
    };
    if (std::filesystem::exists(target)) return finish_existing();
    // A copy a crash interrupted is replaced by this one.
    const auto temporary = parent / ("." + name + ".copy");
    std::filesystem::remove(temporary);
    auto copied = CopySynced(source, temporary);
    check(copied);
    const auto ec = MovePathNoReplace(temporary, target);
    if (ec == std::errc::file_exists) {
        std::filesystem::remove(temporary);
        return finish_existing();
    }
    if (ec) throw std::system_error(ec, "cannot publish archive file " + target.string());
    if (WalArchiveSegmentLast(name)) {
        if (const auto epoch = ParseWalArchiveTableDirName(relative_dir)) InvalidateUsage(*epoch);
    }
    SyncDirectoryPath(parent);
    copied.name = name;
    return copied;
}

void WalArchiver::PublishRecord(const WalArchiveRecord& record) {
    const auto directory_name = WalArchiveDirectoryDirName(directory_id_);
    const auto name = WalArchiveRecordName(record.captured_ms);
    const auto local = staging_ / directory_name / name;
    if (!EnsureDirectoryPathExists(local.parent_path(), true)) SyncParentDirectory(local.parent_path());
    // The staged record is the intent: a start that finds it ships it again
    // and makes it the chain's last before any newer record.
    AtomicWrite(local, SerializeWalArchiveRecord(record), true, true);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_ARCHIVE_AFTER_RECORD_STAGE_ONCE");
    try {
        // Only now, when each retry ships the same ID files again.
        for (const auto& file : record.commits.request_files)
            (void)Ship(local.parent_path() / file.name, directory_name, file.name, &file);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_ARCHIVE_AFTER_REQUESTS_SHIP_ONCE");
        (void)Ship(local, directory_name, name);
    } catch (const ArchiveConflictError&) {
        std::filesystem::remove(local);
        SyncDirectoryPath(local.parent_path());
        throw;
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_ARCHIVE_AFTER_RECORD_SHIP_ONCE");
    AtomicWrite(staging_ / std::string(kWalArchiveChainName), SerializeWalArchiveChain(directory_id_, record.captured_ms,
        record.certified_time_bounds ? persisted_time_floor_ms_ : 0U),
        true, true);
    predecessor_ms_ = record.captured_ms;
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_ARCHIVE_AFTER_CHAIN_ONCE");
}

void WalArchiver::RememberRecord(const WalArchiveRecord& record) {
    WalArchiveRecord snapshot{record.directory, record.captured_ms, record.predecessor_ms, record.users, record.ledger, {}};
    snapshot.chain = record.chain;
    snapshot.certified_time_bounds = record.certified_time_bounds;
    snapshot.commits = record.commits;
    snapshot.commits.request_files.clear();
    for (const auto& table : record.tables) {
        if (table.state == WalArchiveTableState::kDetached) continue;
        snapshot.tables.push_back({table.name, table.epoch, table.revision, table.time_bound_ms, table.schema_version,
            table.manifest, {}, table.state, table.reason});
    }
    SetWalArchiveCoverage(snapshot);
    AtomicWrite(staging_ / kLastRecordName, SerializeWalArchiveRecord(snapshot), true, true);
    last_captured_.clear();
    shipped_manifests_.clear();
    for (const auto& table : snapshot.tables) {
        if (table.manifest.empty()) continue;
        last_captured_.try_emplace(table.epoch, table);
        shipped_manifests_.try_emplace(table.epoch, table.manifest);
    }
    shipped_users_ = snapshot.users;
    shipped_ledger_ = snapshot.ledger;
    request_txn_ = snapshot.commits.request_txn;
    catalog_.Requests().SetArchiveFloor(request_txn_);
}

void WalArchiver::RemoveShipped(const WalArchiveRecord& record) {
    for (const auto& table : record.tables) {
        const auto directory = staging_ / WalArchiveTableDirName(table.epoch);
        for (const auto& file : table.files)
            if (!ArchiveManifestVersion(file.name)) std::filesystem::remove(directory / file.name);
        // Segments staged after this record still need their schema. The
        // record that ships them lists the manifest again.
        const auto pending = SortedEntries(directory);
        if (std::none_of(pending.begin(), pending.end(), [](const auto& path) { return path.extension() == ".wal"; }))
            for (const auto& file : table.files) std::filesystem::remove(directory / file.name);
        if (destination_.empty() && !table.files.empty()) InvalidateUsage(table.epoch);
        if (!std::filesystem::exists(directory)) continue;
        if (std::filesystem::is_empty(directory)) std::filesystem::remove(directory);
        else SyncDirectoryPath(directory);
    }
    const auto root = staging_ / WalArchiveDirectoryDirName(directory_id_);
    if (!record.users.empty()) std::filesystem::remove(root / record.users);
    if (!record.ledger.empty()) std::filesystem::remove(root / record.ledger);
    for (const auto& file : record.commits.request_files) std::filesystem::remove(root / file.name);
    // Keep the retry record until both the dependency unlinks and removal
    // of any empty epoch directories are durable, including on retry.
    SyncDirectoryPath(root);
    SyncDirectoryPath(staging_);
    std::filesystem::remove(root / WalArchiveRecordName(record.captured_ms));
    SyncDirectoryPath(root);
}

std::uint64_t WalArchiver::StagedBytes() const {
    // The results of request IDs wait in chunkdb.requests until a seal has
    // them. A staged ID file is a second copy.
    std::uint64_t bytes = catalog_.Requests().UnarchivedBytes();
    std::error_code ec;
    for (std::filesystem::recursive_directory_iterator it(staging_, ec), end; !ec && it != end; it.increment(ec)) {
        // The chain and last catalog snapshot live at the root and never ship.
        if (it.depth() == 0) continue;
        const auto name = it->path().filename().string();
        if (name.starts_with('.') || name.find(".tmp.") != std::string::npos ||
            IsMetadataName(name, kRequestsPrefix, "")) continue;
        std::error_code entry_ec;
        if (!it->is_regular_file(entry_ec) || entry_ec) continue;
        const auto size = it->file_size(entry_ec);
        if (!entry_ec) bytes += size;
    }
    return bytes;
}

WalArchiver::RetentionPlan WalArchiver::PlanRetention(WalArchiveRecord& record) const {
    RetentionPlan plan;
    if (config_.directory.empty() || config_.retention.count() == 0) return plan;
    const auto retention = static_cast<std::uint64_t>(config_.retention.count());
    if (record.captured_ms <= retention) return plan;
    const auto bound = record.captured_ms - retention;
    const auto& archive = destination_;
    const auto records_dir = archive / WalArchiveDirectoryDirName(directory_id_);
    if (std::filesystem::symlink_status(records_dir).type() == std::filesystem::file_type::not_found) return plan;
    std::vector<std::pair<std::uint64_t, std::filesystem::path>> records;
    std::vector<std::filesystem::path> other_chains;
    for (const auto& name : ListBackupSourceDirectory(records_dir)) {
        const auto captured = ParseWalArchiveRecordName(name.string());
        if (!captured) continue;
        const auto seal = ReadWalArchiveRecord(records_dir / name);
        if (seal.chain == chain_id_) records.emplace_back(*captured, records_dir / name);
        else other_chains.push_back(records_dir / name);
    }
    std::sort(records.begin(), records.end());
    std::size_t boundary = 0U;
    while (boundary + 1U < records.size() && records[boundary + 1U].first < bound) ++boundary;
    if (boundary == 0U) return plan;

    const auto kept = ReadWalArchiveRecord(records[boundary].second);
    const auto catalog_positions = [](const WalArchiveRecord& seal) {
        std::map<StoreId, const WalArchiveTableEntry*> positions;
        for (const auto& table : seal.tables) {
            if (table.state != WalArchiveTableState::kDetached && table.epoch != StoreId{}) positions.emplace(table.epoch, &table);
        }
        return positions;
    };
    const auto boundary_positions = catalog_positions(kept);
    const auto newest_positions = catalog_positions(record);
    const auto must_carry = [&](const StoreId& epoch) {
        const auto at_boundary = boundary_positions.find(epoch);
        const auto now = newest_positions.find(epoch);
        return (at_boundary != boundary_positions.end() && at_boundary->second->state != WalArchiveTableState::kSealed) ||
            (now != newest_positions.end() && (now->second->state != WalArchiveTableState::kSealed ||
                at_boundary == boundary_positions.end()));
    };
    std::map<StoreId, std::map<std::string, WalArchiveFile>> carried;
    std::size_t first_kept = 0U;
    for (; first_kept < boundary; ++first_kept) {
        const auto old = ReadWalArchiveRecord(records[first_kept].second);
        bool removable = true;
        for (const auto& table : old.tables) {
            const auto at_boundary = boundary_positions.find(table.epoch);
            const auto now = newest_positions.find(table.epoch);
            const auto covers = at_boundary != boundary_positions.end() && at_boundary->second->state == WalArchiveTableState::kSealed;
            const auto unavailable = now != newest_positions.end() && now->second->state != WalArchiveTableState::kSealed;
            if (covers && !unavailable) {
                for (const auto& file : table.files) {
                    const auto last = WalArchiveSegmentLast(file.name);
                    if (last && *last > *at_boundary->second->revision) removable = false;
                }
            }
        }
        if (!removable) break;
        plan.records.push_back(records[first_kept].second);
        // A usable backup has the live results at its own cut, and its anchor is
        // a kept seal. So no kept seal has to list an older ID file again.
        for (const auto& file : old.commits.request_files) plan.files.insert(records_dir / file.name);
        for (const auto& table : old.tables) {
            const bool preserve = must_carry(table.epoch);
            const auto directory = archive / WalArchiveTableDirName(table.epoch);
            for (const auto& file : table.files) {
                if (file.name.ends_with(".manifest")) continue;
                if (preserve) {
                    const auto [it, inserted] = carried[table.epoch].try_emplace(file.name, file);
                    if (!inserted && it->second != file)
                        throw std::runtime_error("conflicting WAL archive inventory for " + file.name);
                } else {
                    plan.files.insert(directory / file.name);
                }
            }
        }
    }

    const auto keep_files = [&](const WalArchiveRecord& seal) {
        for (const auto& file : seal.commits.request_files) plan.files.erase(records_dir / file.name);
        for (const auto& table : seal.tables) {
            const auto directory = archive / WalArchiveTableDirName(table.epoch);
            for (const auto& file : table.files) {
                plan.files.erase(directory / file.name);
                if (const auto by_epoch = carried.find(table.epoch); by_epoch != carried.end()) {
                    const auto previous = by_epoch->second.find(file.name);
                    if (previous == by_epoch->second.end()) continue;
                    if (previous->second != file)
                        throw std::runtime_error("conflicting WAL archive inventory for " + file.name);
                    by_epoch->second.erase(previous);
                    if (by_epoch->second.empty()) carried.erase(by_epoch);
                }
            }
        }
    };
    for (std::size_t j = first_kept; j < records.size() && (!plan.files.empty() || !carried.empty()); ++j)
        keep_files(ReadWalArchiveRecord(records[j].second));
    for (const auto& other : other_chains) {
        // Other chains keep their own references, but cannot replace a
        // reference this chain needs to carry into its next seal.
        if (plan.files.empty()) break;
        const auto seal = ReadWalArchiveRecord(other);
        for (const auto& file : seal.commits.request_files) plan.files.erase(records_dir / file.name);
        for (const auto& table : seal.tables)
            for (const auto& file : table.files)
                plan.files.erase(archive / WalArchiveTableDirName(table.epoch) / file.name);
    }
    keep_files(record);

    // Transfer coverage before deleting the old records, so a fenced table
    // can keep its history without holding the entire directory's chain.
    for (auto& [epoch, files] : carried) {
        if (files.empty()) continue;
        auto target = std::find_if(record.tables.begin(), record.tables.end(), [&](const auto& entry) {
            return entry.epoch == epoch && !entry.files.empty();
        });
        if (target == record.tables.end())
            target = std::find_if(record.tables.begin(), record.tables.end(), [&](const auto& entry) { return entry.epoch == epoch; });
        if (target == record.tables.end()) {
            auto& detached = record.tables.emplace_back();
            detached.epoch = epoch;
            detached.state = WalArchiveTableState::kDetached;
            target = std::prev(record.tables.end());
        }
        for (const auto& [_, file] : files) target->files.push_back(file);
    }
    return plan;
}

void WalArchiver::ApplyRetention(const RetentionPlan& plan) {
    if (plan.records.empty()) return;
    BackupRecord intent;
    for (const auto& path : plan.records) intent.files.push_back({path.lexically_relative(destination_), 0U, 0U});
    for (const auto& path : plan.files) intent.files.push_back({path.lexically_relative(destination_), 0U, 0U});
    AtomicWrite(staging_ / kRetentionName, SerializeBackupRecord(intent), true, true);
    ResumeRetention();
}

void WalArchiver::ResumeRetention() {
    const auto path = staging_ / kRetentionName;
    if (!std::filesystem::exists(path)) return;
    if (destination_.empty()) throw std::runtime_error("archive retention requires its directory destination");
    if (std::filesystem::file_size(path) > kMaxBackupRecordBytes)
        throw std::runtime_error("WAL archive retention intent is oversized");
    const auto intent = ParseBackupRecord(LoadFile(path, kMaxBackupRecordBytes));
    std::vector<std::filesystem::path> records;
    std::map<std::filesystem::path, std::vector<std::filesystem::path>> files;
    for (const auto& file : intent.files) {
        const auto& relative = file.relative_path;
        const auto parent = relative.parent_path().string();
        const auto name = relative.filename().string();
        if (parent == WalArchiveDirectoryDirName(directory_id_) && ParseWalArchiveRecordName(name))
            records.push_back(destination_ / relative);
        else if (parent == WalArchiveDirectoryDirName(directory_id_) && IsMetadataName(name, kRequestsPrefix, ""))
            files[destination_ / relative.parent_path()].push_back(relative.filename());
        else if (ParseWalArchiveTableDirName(parent) && !name.ends_with(".manifest")) {
            // The planner expires every table inventory artifact except manifests.
            RequireInventoryName(name);
            files[destination_ / relative.parent_path()].push_back(relative.filename());
        } else throw std::runtime_error("invalid WAL archive retention intent");
    }
    for (const auto& record : records) {
        RemoveBackupSourceFiles(record.parent_path(), {record.filename()});
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_ARCHIVE_RETENTION_AFTER_RECORD_ONCE");
    }
    for (const auto& [directory, names] : files) {
        if (const auto epoch = ParseWalArchiveTableDirName(directory.filename().string())) InvalidateUsage(*epoch);
        RemoveBackupSourceFiles(directory, names);
    }
    std::filesystem::remove(path);
    SyncDirectoryPath(staging_);
}

}  // namespace chunkdb
