#include "shared_durability_log.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <limits>
#include <map>
#include <stdexcept>
#include <vector>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "shared_file_input.hpp"
#include "wal_replay.hpp"
#include "wal_writer.hpp"

namespace chunkdb {
namespace {

constexpr std::size_t kSegmentHeaderBytes = 40U;
constexpr std::size_t kRecordHeaderBytes = 44U;
constexpr std::size_t kChecksumBytes = 4U;
constexpr std::array<std::uint8_t, 4> kSegmentMagic{'C', 'K', 'D', 'L'};
constexpr std::array<std::uint8_t, 4> kRecordMagic{'C', 'K', 'D', 'R'};
constexpr auto kMaxSegmentBytes = static_cast<std::uint64_t>(std::numeric_limits<std::streamoff>::max());

#ifdef CHUNKDB_FAILPOINTS
std::atomic<SharedDurabilityLogTestHook*> log_test_hook{nullptr};
#endif

[[noreturn]] void BadLog(const std::filesystem::path& path, const char* reason) {
    throw std::runtime_error("shared durability log " + path.string() + ": " + reason);
}

void PutLe(std::span<std::uint8_t> bytes, std::uint64_t value) {
    for (auto& byte : bytes) {
        byte = static_cast<std::uint8_t>(value);
        value >>= 8U;
    }
}

std::vector<std::uint8_t> SegmentHeader(const StoreId& epoch, std::uint8_t dims) {
    std::vector<std::uint8_t> bytes(kSegmentMagic.begin(), kSegmentMagic.end());
    WriteLe16(bytes, 1U);
    bytes.push_back(dims);
    bytes.push_back(0U);
    bytes.insert(bytes.end(), epoch.begin(), epoch.end());
    WriteLe64(bytes, 1U);
    WriteLe32(bytes, 0U);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

std::array<std::uint8_t, kRecordHeaderBytes> RecordHeader(
    const ChunkCoord& coord, std::uint64_t boundary, std::size_t length) {
    std::array<std::uint8_t, kRecordHeaderBytes> bytes;
    std::copy(kRecordMagic.begin(), kRecordMagic.end(), bytes.begin());
    const auto fields = std::span(bytes);
    PutLe(fields.subspan(4U, 8U), std::bit_cast<std::uint64_t>(coord.x));
    PutLe(fields.subspan(12U, 8U), std::bit_cast<std::uint64_t>(coord.y));
    PutLe(fields.subspan(20U, 8U), std::bit_cast<std::uint64_t>(coord.z));
    PutLe(fields.subspan(28U, 8U), boundary);
    PutLe(fields.subspan(36U, 4U), length);
    PutLe(fields.last(kChecksumBytes), Crc32(bytes.data(), bytes.size() - kChecksumBytes));
    return bytes;
}

void ReadExact(SharedFileHandle& input, std::uint64_t at, std::span<std::uint8_t> bytes,
    const std::filesystem::path& path) {
    if (input.ReadAt(at, bytes) != bytes.size()) BadLog(path, "short read of measured file");
}

void RequireRecordExtent(const std::filesystem::path& path, std::uint8_t dims, const ChunkCoord& coord,
    std::uint64_t boundary, std::size_t length) {
    const auto wal_header = ChunkWalHeaderBytes(dims);
    if ((dims == 2U && coord.z != 0) || (length == 0U && boundary != 0U) ||
        (boundary != 0U && boundary < wal_header) || length > kMaxWalFrameBytes ||
        std::max<std::uint64_t>(boundary, wal_header) > kMaxSegmentBytes - length)
        BadLog(path, "invalid record extent or coordinate");
}

template <typename Visit>
std::uint64_t ScanRecords(SharedFileHandle& input, std::uint64_t size, const std::filesystem::path& path,
    std::uint8_t dims, const Visit& visit) {
    std::vector<std::uint8_t> header(kRecordHeaderBytes), frame, trailer(kChecksumBytes);
    auto at = static_cast<std::uint64_t>(kSegmentHeaderBytes);
    while (at < size) {
        const auto left = size - at;
        if (left < header.size()) return at;
        ReadExact(input, at, header, path);
        if (!std::equal(kRecordMagic.begin(), kRecordMagic.end(), header.begin()) ||
            ReadLe32(header, 40U) != Crc32(header.data(), 40U)) BadLog(path, "invalid record header");
        const ChunkCoord coord{std::bit_cast<std::int64_t>(ReadLe64(header, 4U)),
            std::bit_cast<std::int64_t>(ReadLe64(header, 12U)), std::bit_cast<std::int64_t>(ReadLe64(header, 20U))};
        const auto boundary = ReadLe64(header, 28U);
        const auto length = ReadLe32(header, 36U);
        RequireRecordExtent(path, dims, coord, boundary, length);
        const auto extent = kRecordHeaderBytes + (length == 0U ? 0U : length + kChecksumBytes);
        if (extent > left) return at;
        frame.resize(length);
        if (length != 0U) {
            ReadExact(input, at + kRecordHeaderBytes, frame, path);
            ReadExact(input, at + kRecordHeaderBytes + length, trailer, path);
            if (ReadLe32(trailer, 0U) != Crc32(frame.data(), frame.size())) {
                if (extent == left) return at;
                BadLog(path, "invalid record checksum before end of segment");
            }
        }
        visit(at, coord, boundary, frame);
        at += extent;
    }
    return at;
}

void AppendBytes(WalAppendStream& stream, const std::filesystem::path& path, std::span<const std::uint8_t> bytes) {
    stream.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (!stream.good()) throw BuildErrnoError("append shared durability bytes to", path, stream.error());
}

void FlushBytes(WalAppendStream& stream, const std::filesystem::path& path) {
    stream.flush();
    if (!stream.good()) throw BuildErrnoError("flush shared durability bytes to", path, stream.error());
}

bool FrameMatches(SharedFileHandle& input, std::uint64_t at, std::span<const std::uint8_t> frame,
    const std::filesystem::path& path) {
    std::array<std::uint8_t, 4096U> buffer;
    while (!frame.empty()) {
        const auto bytes = std::span(buffer).first(std::min(buffer.size(), frame.size()));
        ReadExact(input, at, bytes, path);
        if (!std::equal(bytes.begin(), bytes.end(), frame.begin())) return false;
        frame = frame.subspan(bytes.size());
        at += bytes.size();
    }
    return true;
}

bool HasIntactFrame(SharedFileHandle& input, std::uint64_t at, std::uint64_t size,
    const std::filesystem::path& path) {
    if (size - at < kWalFrameFixedHeaderSize) return false;
    auto header = input.ReadAt(at, kWalFrameFixedHeaderSize);
    if (header.size() != kWalFrameFixedHeaderSize) BadLog(path, "short read of WAL frame header");
    if (!std::equal(header.begin(), header.begin() + kWalFrameMagicSize, kWalFrameMagic)) return false;
    const auto header_bytes = kWalFrameFixedHeaderSize + ReadLe16(header, 22U) + kWalFrameHeaderCrcSize;
    const auto body_bytes = ReadLe32(header, 28U);
    const auto extent = header_bytes + static_cast<std::uint64_t>(body_bytes) + kWalFrameTrailerSize;
    if (extent > size - at || extent > kMaxWalFrameBytes) return false;
    header.resize(header_bytes);
    ReadExact(input, at + kWalFrameFixedHeaderSize, std::span(header).subspan(kWalFrameFixedHeaderSize), path);
    const auto checksum_at = header_bytes - kWalFrameHeaderCrcSize;
    if (ReadLe32(header, checksum_at) !=
        Crc32(header.data() + kWalFrameMagicSize, checksum_at - kWalFrameMagicSize)) return false;

    std::array<std::uint8_t, 64U * 1024U> buffer;
    std::uint32_t checksum = 0U;
    auto next = at + header_bytes;
    for (auto left = static_cast<std::size_t>(body_bytes); left != 0U;) {
        const auto bytes = std::span(buffer).first(std::min(left, buffer.size()));
        ReadExact(input, next, bytes, path);
        checksum = Crc32Extend(checksum, bytes.data(), bytes.size());
        left -= bytes.size();
        next += bytes.size();
    }
    std::vector<std::uint8_t> trailer(kWalFrameTrailerSize);
    ReadExact(input, next, trailer, path);
    return ReadLe32(trailer, 0U) == checksum;
}

void CopyRange(SharedFileHandle& input, std::uint64_t at, std::uint64_t end,
    const std::filesystem::path& path, const AtomicFileSink& sink) {
    std::array<std::uint8_t, 64U * 1024U> buffer;
    while (at < end) {
        const auto bytes = std::span(buffer).first(static_cast<std::size_t>(std::min<std::uint64_t>(end - at, buffer.size())));
        ReadExact(input, at, bytes, path);
        sink(bytes);
        at += bytes.size();
    }
}

// Returns true for a repair and false for a byte-identical native frame.
bool RestoreFrame(const std::filesystem::path& table, const std::filesystem::path& path, const Geometry& geometry,
    const StoreId& epoch, FeatureFlags features, const ChunkCoord& coord, std::uint64_t boundary,
    const std::vector<std::uint8_t>& frame) {
    RequireNoPathLinks(table, path.lexically_relative(table));
    const auto header_bytes = ChunkWalHeaderBytes(geometry.dims());
    const auto offset = std::max<std::uint64_t>(boundary, header_bytes);
    const auto frame_end = offset + frame.size();
    const bool present = std::filesystem::exists(path);
    auto keep = std::uint64_t{0};
    if (present) {
        SharedFileHandle input(path);
        const auto size = input.Size();
        if (size >= frame_end) {
            std::vector<std::uint8_t> header(header_bytes);
            ReadExact(input, 0U, header, path);
            if (ReadLe32(header, header_bytes - kChecksumBytes) == Crc32(header.data(), header_bytes - kChecksumBytes)) {
                ValidateWalHeader(header, coord, epoch, features, geometry.dims());
                if (FrameMatches(input, offset, frame, path)) return false;
            }
        }
        {
            SharedFileInput wal(path);
            const auto scan = ScanCommitGroupWal(wal, std::min(size, offset), geometry, coord, epoch, features,
                [](const CommitGroupWalFrame&) { throw std::runtime_error("shared durability log requires an inactive group owner"); });
            keep = scan.complete_bytes;
            if (keep != offset && !(boundary == 0U && scan.end == CommitGroupWalEnd::kInterruptedCreation))
                BadLog(path, "no checked native WAL prefix at the required redo boundary");
        }
        if (size > offset && HasIntactFrame(input, offset, size, path) &&
            (size < frame_end || !FrameMatches(input, offset, frame, path)))
            BadLog(path, "different intact native WAL frame at the required redo boundary");
        if (size > frame_end) {
            // Unsynced native pages can survive out of order. Preserve later
            // bytes at their offsets while repairing precisely the logged range.
            (void)CleanupAtomicTmpArtifacts(path);
            AtomicWriteStream(path, [&](const AtomicFileSink& sink) {
                if (keep == 0U) sink(BuildWalHeader(coord, epoch, features, geometry.dims()));
                else CopyRange(input, 0U, keep, path, sink);
                sink(frame);
                CopyRange(input, frame_end, size, path, sink);
            }, true, true, nullptr, nullptr, false);
            SyncDirectoryPath(table);
            return true;
        }
    } else if (boundary != 0U) {
        BadLog(path, "missing native WAL prefix for redo");
    }

    const auto parent = path.parent_path();
    EnsureDirectoryPathExists(parent, true);
    if (present) (void)ResizeWalPreservingLinks(path, keep, true);
    WalAppendStream output(path, std::ios::binary | std::ios::app);
    if (!output.is_open()) throw BuildWalOpenError(path, output.error());
    if (keep == 0U) AppendBytes(output, path, BuildWalHeader(coord, epoch, features, geometry.dims()));
    AppendBytes(output, path, frame);
    FlushBytes(output, path);
    output.close();
    if (!output.good()) throw BuildErrnoError("close recovered WAL", path, output.error());
    SyncFilePath(path);
    SyncDirectoryPath(parent);
    SyncDirectoryPath(table);
    return true;
}

std::uint64_t RecoverLog(const std::filesystem::path& path, const std::filesystem::path& table,
    const Geometry& geometry, const StoreId& epoch, FeatureFlags features,
    const std::function<void(const std::filesystem::path&)>& note_unsynced) {
    SharedFileHandle input(path);
    const auto size = input.Size();
    if (size < kSegmentHeaderBytes || size > kMaxSegmentBytes ||
        input.ReadAt(0U, kSegmentHeaderBytes) != SegmentHeader(epoch, geometry.dims()))
        BadLog(path, "invalid segment header or size");

    std::map<ChunkCoord, std::uint64_t> covered;
    const auto end = ScanRecords(input, size, path, geometry.dims(),
        [&](auto at, const auto& coord, auto, const auto& frame) {
            if (frame.empty()) covered[coord] = at;
            else if (InspectFeedFrame(frame, geometry, features).gc) BadLog(path, "unexpected collection frame");
        });
    const auto checked = ScanRecords(input, end, path, geometry.dims(),
        [&](auto at, const auto& coord, auto boundary, const auto& frame) {
            const auto coverage = covered.find(coord);
            if (frame.empty() || (coverage != covered.end() && at < coverage->second)) return;
            const auto wal = ChunkWalPath(table, geometry, coord);
            if (!RestoreFrame(table, wal, geometry, epoch, features, coord, boundary, frame))
                note_unsynced(wal);
        });
    if (checked != end) BadLog(path, "segment changed during recovery");
    input.Close();
    if (end != size) {
        std::filesystem::resize_file(path, end);
        SyncFilePath(path);
    }
    return end;
}

}  // namespace

void InitializeSharedDurabilityLog(const std::filesystem::path& table, const StoreId& epoch, std::uint8_t dims) {
    const auto directory = table / kSharedDurabilityDirectory;
    RequireNoPathLinks(table, kSharedDurabilityDirectory);
    EnsureDirectoryPathExists(directory, true);
    // Also sync an empty directory left by interrupted preparation.
    SyncDirectoryPath(table);
    const auto path = directory / kSharedDurabilitySegment;
    (void)CleanupAtomicTmpArtifacts(path);
    const auto header = SegmentHeader(epoch, dims);
    if (PublishNewFile(path, header)) return;

    SharedFileHandle input(path);
    if (std::filesystem::hard_link_count(path) != 1U ||
        input.Size() != header.size() || input.ReadAt(0U, header.size()) != header)
        BadLog(path, "preparation found a different or nonempty segment");
    SyncFilePath(path);
    SyncDirectoryPath(directory);
}

SharedDurabilityLog::SharedDurabilityLog(const std::filesystem::path& table, const Geometry& geometry,
    const StoreId& epoch, FeatureFlags features, std::atomic<bool>& fenced,
    std::atomic<std::uint64_t>& syncs, std::atomic<std::uint64_t>& synced_writes,
    const std::function<void(const std::filesystem::path&)>& note_unsynced)
    : path_(table / kSharedDurabilityDirectory / kSharedDurabilitySegment), dims_(geometry.dims()),
      fenced_(fenced), syncs_(syncs), synced_writes_(synced_writes) {
    const auto directory = path_.parent_path();
    RequirePlainPath(directory, true);
    RequirePlainPath(path_);
    if (std::filesystem::hard_link_count(path_) != 1U) BadLog(path_, "segment has another link");
    for (const auto& entry : std::filesystem::directory_iterator(directory))
        if (entry.path().filename() != path_.filename()) BadLog(entry.path(), "unexpected segment entry");
    end_ = RecoverLog(path_, table, geometry, epoch, features, note_unsynced);
    stream_.open(path_, std::ios::binary | std::ios::app, true);
    if (!stream_.is_open()) throw BuildWalOpenError(path_, stream_.error());
    if (stream_.size() != end_) BadLog(path_, "segment length changed during open");
}

void SharedDurabilityLog::Append(
    const ChunkCoord& coord, std::uint64_t boundary, std::span<const std::uint8_t> frame) {
    if (frame.empty()) BadLog(path_, "missing ordinary WAL frame");
    RequireRecordExtent(path_, dims_, coord, boundary, frame.size());
    Request request{.coord = coord, .boundary = boundary, .frame = frame};
    Submit(request);
}

void SharedDurabilityLog::Cover(const ChunkCoord& coord) {
    RequireRecordExtent(path_, dims_, coord, 0U, 0U);
    Request request{.coord = coord, .boundary = 0U, .frame = {}};
    Submit(request);
}

void SharedDurabilityLog::WriteGroup(const Request* first) {
    auto next_end = end_;
    std::uint64_t writes = 0U;
    for (auto* request = first; request != nullptr; request = request->next) {
        const auto frame = request->frame;
        const auto header = RecordHeader(request->coord, request->boundary, frame.size());
        const auto extent = header.size() + (frame.empty() ? 0U : frame.size() + kChecksumBytes);
        if (extent > kMaxSegmentBytes - next_end) BadLog(path_, "segment size limit exceeded");
        AppendBytes(stream_, path_, header);
        if (!frame.empty()) {
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_TORN_RECORD_ONCE")) {
                AppendBytes(stream_, path_, frame.first(frame.size() / 2U));
                FlushBytes(stream_, path_);
                ExitAbruptly(86);
            }
            AppendBytes(stream_, path_, frame);
            std::array<std::uint8_t, kChecksumBytes> trailer;
            PutLe(trailer, Crc32(frame.data(), frame.size()));
            AppendBytes(stream_, path_, trailer);
            ++writes;
        }
        next_end += extent;
    }
    FlushBytes(stream_, path_);
#ifdef CHUNKDB_FAILPOINTS
    if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->BeforeSync();
    SyncFilePath(path_, ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_LOG_SYNC_FAIL_ONCE"));
#else
    SyncFilePath(path_);
#endif
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_AFTER_SYNC_ONCE");
    end_ = next_end;
    if (writes != 0U) {
        synced_writes_.fetch_add(writes, std::memory_order_relaxed);
        syncs_.fetch_add(1U, std::memory_order_relaxed);
    }
}

void SharedDurabilityLog::Submit(Request& request) {
    std::unique_lock lock(mutex_);
    if (!failure_) {
        *pending_end_ = &request;
        pending_end_ = &request.next;
#ifdef CHUNKDB_FAILPOINTS
        if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->Queued();
#endif
    }
    while (!request.committed && !failure_) {
        if (leader_active_) {
            completed_.wait(lock, [&] { return request.committed || failure_ || !leader_active_; });
            continue;
        }

        leader_active_ = true;
        auto* first = pending_;
        pending_ = nullptr;
        pending_end_ = &pending_;
        lock.unlock();
        std::exception_ptr failure;
        bool rollback_failed = false;
        try {
            WriteGroup(first);
        } catch (const std::exception&) {
            failure = std::current_exception();
            fenced_.store(true, std::memory_order_release);
            stream_.close();
            try {
                const ScopedDurabilitySync cleanup(nullptr);
                std::filesystem::resize_file(path_, end_);
                SyncFilePath(path_);
            } catch (const std::exception&) {
                failure = std::current_exception();
                rollback_failed = true;
            }
        }
        lock.lock();
        if (failure) {
            failure_ = failure;
            rollback_failed_ = rollback_failed;
            pending_ = nullptr;
            pending_end_ = &pending_;
        } else {
            for (auto* done = first; done != nullptr; done = done->next) done->committed = true;
        }
        leader_active_ = false;
        completed_.notify_all();
    }
    if (request.committed) return;
    const auto failure = failure_;
    const bool rollback_failed = rollback_failed_;
    lock.unlock();
    if (rollback_failed)
        throw WriteOutcomeUnknownError("shared durability log rollback failed; reopen the fenced table",
            WriteOutcomeUnknownError::Stage::kWalAppendRepair);
    std::rethrow_exception(failure);
}

#ifdef CHUNKDB_FAILPOINTS
void SetSharedDurabilityLogTestHook(SharedDurabilityLogTestHook* hook) noexcept {
    log_test_hook.store(hook, std::memory_order_release);
}
#endif

}  // namespace chunkdb
