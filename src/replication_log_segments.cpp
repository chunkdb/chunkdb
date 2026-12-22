#include "replication_log_segments.hpp"

#include <algorithm>
#include <array>
#include <cstdio>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/wal_append_stream.hpp"
#include "replication_directory_log.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;

constexpr std::array<std::uint8_t, 4> kSegmentMagic{'C', 'K', 'R', 'S'};
constexpr std::array<std::uint8_t, 4> kBatchMagic{'C', 'K', 'R', 'B'};
constexpr std::size_t kSegmentHeaderBytes = 76U;
constexpr std::size_t kBatchHeaderBytes = 32U;
constexpr std::size_t kEntryHeaderBytes = 20U;
constexpr std::size_t kCrcBytes = 4U;
// A segment takes batches until it has kReplicationSegmentBytes, and the
// last of them can hold the largest group of entries.
constexpr std::uint64_t kMaxSegmentBytes = 1024U * 1024U * 1024U;
constexpr std::string_view kSegmentPrefix = "segment-";

[[noreturn]] void Damaged(const std::filesystem::path& path, const char* detail) {
    throw std::runtime_error("replication log segment " + path.string() + ": " + detail);
}

struct Batch {
    std::uint64_t previous = 0U;
    std::uint64_t commit = 0U;
    std::vector<DirectoryLogEntry> entries{};
    std::size_t bytes = 0U;
};

// Nothing for a batch that is cut short or fails its checksum.
std::optional<Batch> ParseBatch(const Bytes& bytes, std::size_t at) {
    if (bytes.size() - at < kBatchHeaderBytes + kCrcBytes ||
        !std::ranges::equal(kBatchMagic, std::span(bytes).subspan(at, kBatchMagic.size())))
        return {};
    const auto size = ReadLe32(bytes, at + 8U);
    const auto count = ReadLe32(bytes, at + 12U);
    if (size < kBatchHeaderBytes + kCrcBytes || size > bytes.size() - at ||
        ReadLe32(bytes, at + size - kCrcBytes) != Crc32(bytes.data() + at, size - kCrcBytes))
        return {};
    Batch batch{.previous = ReadLe64(bytes, at + 16U), .commit = ReadLe64(bytes, at + 24U), .entries = {}, .bytes = size};
    if (ReadLe16(bytes, at + 4U) != 1U || ReadLe16(bytes, at + 6U) != 0U || count == 0U ||
        count > std::numeric_limits<std::uint64_t>::max() - batch.previous)
        throw std::runtime_error("unknown batch version");
    const auto end = at + size - kCrcBytes;
    auto offset = at + kBatchHeaderBytes;
    batch.entries.reserve(std::min<std::size_t>(count, (end - offset) / kEntryHeaderBytes));
    for (std::uint32_t i = 0U; i < count; ++i) {
        if (end - offset < kEntryHeaderBytes) throw std::runtime_error("truncated batch entry");
        const DirectoryLogPosition position{ReadLe64(bytes, offset), ReadLe64(bytes, offset + 8U)};
        const auto length = ReadLe32(bytes, offset + 16U);
        offset += kEntryHeaderBytes;
        if (position.term == 0U || position.index != batch.previous + i + 1U || length > end - offset)
            throw std::runtime_error("invalid batch entry");
        const auto payload = std::span(bytes).subspan(offset, length);
        batch.entries.push_back({position, {payload.begin(), payload.end()}});
        offset += length;
    }
    if (offset != end) throw std::runtime_error("trailing batch bytes");
    return batch;
}

// Whether a complete batch follows a damaged one, so that the damage is not
// the end of an interrupted append.
bool HasLaterBatch(const Bytes& bytes, std::size_t at) {
    for (auto next = bytes.begin() + static_cast<std::ptrdiff_t>(at + 1U);; ++next) {
        next = std::search(next, bytes.end(), kBatchMagic.begin(), kBatchMagic.end());
        if (next == bytes.end()) return false;
        if (ParseBatch(bytes, static_cast<std::size_t>(next - bytes.begin()))) return true;
    }
}

// Whether the damaged batch is the interrupted append that ends the file. Its
// payload can contain the bytes of a complete batch, so its own length and the
// lengths of its entries decide when both reach the end.
bool InterruptedAppend(const Bytes& bytes, std::size_t at) {
    const std::uint64_t left = bytes.size() - at;
    if (left < kBatchHeaderBytes) return true;
    if (std::ranges::equal(kBatchMagic, std::span(bytes).subspan(at, kBatchMagic.size()))) {
        const auto count = ReadLe32(bytes, at + 12U);
        std::uint64_t end = kBatchHeaderBytes;
        for (std::uint32_t i = 0U; i < count && end < left; ++i)
            end += left - end < kEntryHeaderBytes ? left
                : kEntryHeaderBytes + std::uint64_t{ReadLe32(bytes, at + static_cast<std::size_t>(end) + 16U)};
        if (ReadLe32(bytes, at + 8U) >= left && end + kCrcBytes >= left) return true;
    }
    return !HasLaterBatch(bytes, at);
}

std::optional<std::uint64_t> SegmentNumber(const std::string& name) {
    if (name.size() != kSegmentPrefix.size() + 16U || !name.starts_with(kSegmentPrefix)) return {};
    std::uint64_t number = 0U;
    for (const char digit : std::string_view(name).substr(kSegmentPrefix.size())) {
        const auto value = std::string_view("0123456789abcdef").find(digit);
        if (value == std::string_view::npos) return {};
        number = number << 4U | value;
    }
    return number == 0U ? std::nullopt : std::optional(number);
}

std::vector<std::uint64_t> SegmentNumbers(const std::filesystem::path& directory) {
    RequirePlainPath(directory, true);
    std::vector<std::uint64_t> numbers;
    for (const auto& file : std::filesystem::directory_iterator(directory)) {
        const auto name = file.path().filename().string();
        const auto number = SegmentNumber(name);
        // The temporary of an interrupted segment creation.
        if (!number && name.find(".tmp") != std::string::npos) continue;
        if (!number) Damaged(file.path(), "unexpected file");
        RequirePlainPath(file.path());
        numbers.push_back(*number);
    }
    std::ranges::sort(numbers);
    return numbers;
}

}  // namespace

ReplicationLogSegments::ReplicationLogSegments(std::filesystem::path root, const StoreId& directory,
    const crypto::Sha256Digest& membership)
    : directory_path_(std::move(root) / kReplicationSegmentsName), directory_(directory), membership_(membership),
      output_(std::make_unique<WalAppendStream>()) {}

ReplicationLogSegments::~ReplicationLogSegments() = default;

std::filesystem::path ReplicationLogSegments::Path(std::uint64_t number) const {
    std::array<char, 17> digits{};
    (void)std::snprintf(digits.data(), digits.size(), "%016llx", static_cast<unsigned long long>(number));
    return directory_path_ / (std::string(kSegmentPrefix) + digits.data());
}

std::vector<std::uint8_t> ReplicationLogSegments::Header(std::uint64_t number, std::uint64_t previous) const {
    Bytes bytes(kSegmentMagic.begin(), kSegmentMagic.end());
    bytes.reserve(kSegmentHeaderBytes);
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory_.begin(), directory_.end());
    bytes.insert(bytes.end(), membership_.begin(), membership_.end());
    WriteLe64(bytes, number);
    WriteLe64(bytes, previous);
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

void ReplicationLogSegments::Start(std::uint64_t number, std::uint64_t previous) {
    output_->close();
    const auto path = Path(number);
    if (std::filesystem::exists(std::filesystem::symlink_status(path))) Damaged(path, "unexpected file");
    const auto header = Header(number, previous);
    AtomicWrite(path, header, true, true, nullptr, nullptr, false);
    files_.push_back({number, previous});
    output_->open(path, std::ios::binary | std::ios::app, true);
    if (!output_->is_open())
        throw std::system_error(output_->error(), std::generic_category(), "failed to open " + path.string());
    output_bytes_ = header.size();
}

void ReplicationLogSegments::Create(std::uint64_t base, std::span<const DirectoryLogEntry> entries,
    std::uint64_t number) {
    // Without a header that names them, segments are the remains of an
    // interrupted conversion.
    std::filesystem::remove_all(directory_path_);
    SyncParentDirectory(directory_path_);
    (void)EnsureDirectoryPathExists(directory_path_, /*durable_sync=*/true);
    files_.clear();
    Start(number, base);
    if (!entries.empty()) Append(base, EncodeBatch(base, base, entries));
}

ReplicationLogSegments::Contents ReplicationLogSegments::Load(std::uint64_t first, std::uint64_t base) {
    output_->close();
    files_.clear();
    Contents contents;
    contents.commit = base;
    auto numbers = SegmentNumbers(directory_path_);
    // A crash after the header moved on leaves earlier segments behind.
    std::erase_if(numbers, [&](std::uint64_t number) { return number < first; });
    if (numbers.empty() || numbers.front() != first) Damaged(Path(first), "required segment is missing");
    std::uint64_t end = 0U;
    for (std::size_t file = 0U; file < numbers.size(); ++file) {
        const auto number = numbers[file];
        const auto path = Path(number);
        const bool last = file + 1U == numbers.size();
        if (number != first + file) Damaged(path, "segments are not consecutive");
        auto bytes = ReadOptionalRegularFile(path, kMaxSegmentBytes, "replication log segment");
        if (!bytes || bytes->size() < kSegmentHeaderBytes) Damaged(path, "truncated header");
        const auto previous = ReadLe64(*bytes, kSegmentHeaderBytes - 12U);
        const auto header = Header(number, previous);
        if (!std::ranges::equal(header, std::span(*bytes).first(kSegmentHeaderBytes)))
            Damaged(path, "invalid header, or a file of another directory or membership");
        if (file == 0U) {
            if (previous > base) Damaged(path, "entries after the base are missing");
            end = previous;
        }
        files_.push_back({number, previous});
        std::size_t offset = kSegmentHeaderBytes;
        while (offset < bytes->size()) {
            std::optional<Batch> batch;
            try {
                batch = ParseBatch(*bytes, offset);
                if (!batch && (!last || !InterruptedAppend(*bytes, offset))) Damaged(path, "invalid batch before a later one");
            } catch (const std::runtime_error& error) {
                Damaged(path, error.what());
            }
            if (!batch) break;
            if (batch->previous > end) Damaged(path, "entries are missing");
            if (batch->previous >= base && batch->previous < contents.commit)
                Damaged(path, "a batch replaces committed entries");
            // The batch owns everything after its predecessor.
            const auto keep = batch->previous > base ? static_cast<std::size_t>(batch->previous - base) : 0U;
            contents.entries.resize(std::min(contents.entries.size(), keep));
            for (auto& entry : batch->entries) {
                if (entry.position.index <= base) continue;
                if (!contents.entries.empty() && entry.position.term < contents.entries.back().position.term)
                    Damaged(path, "entry terms go backwards");
                contents.entries.push_back(std::move(entry));
            }
            end = batch->previous + batch->entries.size();
            contents.commit = std::max(contents.commit, std::min(batch->commit, end));
            offset += batch->bytes;
        }
        contents.torn_bytes = bytes->size() - offset;
        output_bytes_ = offset;
        if (!last) continue;
        bytes->resize(offset);
        loaded_ = std::move(*bytes);
    }
    if (end < base) Damaged(Path(numbers.back()), "the log ends below its base");
    return contents;
}

void ReplicationLogSegments::Repair() {
    if (files_.empty() || loaded_.size() != output_bytes_) throw std::logic_error("the replication log is not loaded");
    const auto path = Path(files_.back().number);
    (void)CleanupAtomicTmpArtifacts(path, /*exclusively_owned=*/true);
    (void)CleanupAtomicTmpArtifacts(Path(files_.back().number + 1U), /*exclusively_owned=*/true);
    if (std::filesystem::file_size(path) != output_bytes_)
        LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "dropped an interrupted replication log append",
            {{"path", path.string()}, {"kept_bytes", std::to_string(output_bytes_)}});
    // An earlier segment got its successor only after its last sync succeeded.
    AtomicWrite(path, loaded_, true, true, nullptr, nullptr, false);
    std::vector<std::uint8_t>{}.swap(loaded_);
    for (const auto number : SegmentNumbers(directory_path_))
        if (number < files_.front().number) std::filesystem::remove(Path(number));
    for (const auto& file : files_) SyncFilePath(Path(file.number));
    SyncDirectoryPath(directory_path_);
    SyncParentDirectory(directory_path_);
    output_->open(path, std::ios::binary | std::ios::app, true);
    if (!output_->is_open())
        throw std::system_error(output_->error(), std::generic_category(), "failed to open " + path.string());
}

std::vector<std::uint8_t> ReplicationLogSegments::EncodeBatch(std::uint64_t previous, std::uint64_t commit,
    std::span<const DirectoryLogEntry> entries) {
    std::size_t size = kBatchHeaderBytes + kCrcBytes;
    for (const auto& entry : entries) size += kEntryHeaderBytes + entry.payload.size();
    if (entries.empty() || size > std::numeric_limits<std::uint32_t>::max())
        throw std::logic_error("a replication log batch has no entries or is too large");
    Bytes bytes(kBatchMagic.begin(), kBatchMagic.end());
    bytes.reserve(size);
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    WriteLe32(bytes, static_cast<std::uint32_t>(size));
    WriteLe32(bytes, static_cast<std::uint32_t>(entries.size()));
    WriteLe64(bytes, previous);
    WriteLe64(bytes, commit);
    for (const auto& entry : entries) {
        WriteLe64(bytes, entry.position.term);
        WriteLe64(bytes, entry.position.index);
        WriteLe32(bytes, static_cast<std::uint32_t>(entry.payload.size()));
        bytes.insert(bytes.end(), entry.payload.begin(), entry.payload.end());
    }
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

std::vector<DirectoryLogEntry> ReplicationLogSegments::DecodeBatch(const std::vector<std::uint8_t>& bytes,
    std::uint64_t previous) {
    auto batch = ParseBatch(bytes, 0U);
    if (!batch || batch->bytes != bytes.size() || batch->previous != previous)
        throw std::invalid_argument("invalid replication entry batch");
    return std::move(batch->entries);
}

void ReplicationLogSegments::Append(std::uint64_t previous, std::span<const std::uint8_t> batch) {
    if (files_.empty() || !output_->is_open()) throw std::logic_error("the replication log is not open for appends");
    if (output_bytes_ > kSegmentHeaderBytes && output_bytes_ + batch.size() > kReplicationSegmentBytes)
        Start(files_.back().number + 1U, previous);
    const auto path = Path(files_.back().number);
    const auto* data = reinterpret_cast<const char*>(batch.data());
    if (kFailpointsCompiled && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_TORN_BATCH_ONCE")) {
        output_->write(data, static_cast<std::streamsize>(batch.size() / 2U)).flush();
        ExitAbruptly(86);
    }
    output_->write(data, static_cast<std::streamsize>(batch.size())).flush();
    if (!output_->good())
        throw std::system_error(output_->error(), std::generic_category(), "failed to append " + path.string());
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_BEFORE_SYNC_ONCE");
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_REPLICATION_LOG_SYNC_FAIL_ONCE"))
        throw std::runtime_error("injected replication log sync failure: " + path.string());
    SyncFilePath(path);
    output_bytes_ += batch.size();
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_AFTER_SYNC_ONCE");
}

std::uint64_t ReplicationLogSegments::FirstFor(std::uint64_t base) const {
    auto first = files_.front().number;
    for (const auto& file : files_)
        if (file.previous <= base) first = file.number;
    return first;
}

void ReplicationLogSegments::Retire(std::uint64_t first) {
    while (files_.size() > 1U && files_.front().number < first) {
        std::filesystem::remove(Path(files_.front().number));
        files_.erase(files_.begin());
    }
    SyncDirectoryPath(directory_path_);
}

}  // namespace chunkdb
