#include "shared_durability_log.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <fstream>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <streambuf>
#include <string>
#include <system_error>
#include <vector>

#if defined(_WIN32) && defined(CHUNKDB_FAILPOINTS)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

#include "checkpoint.hpp"
#include "chunk_check.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "shared_file_input.hpp"
#include "wal_replay.hpp"
#include "wal_writer.hpp"

namespace chunkdb {
namespace {

constexpr std::size_t kSegmentHeaderBytes = 40U;
constexpr std::size_t kGroupHeaderBytes = 24U;
constexpr std::size_t kGroupFooterBytes = 20U;
constexpr std::size_t kRecordHeaderBytes = 44U;
constexpr std::size_t kSettledV1Bytes = 60U;
constexpr std::size_t kSettledV2Bytes = 76U;
constexpr std::size_t kChecksumBytes = 4U;
constexpr std::array<std::uint8_t, 4> kSegmentMagic{'C', 'K', 'D', 'L'};
constexpr std::array<std::uint8_t, 4> kGroupMagic{'C', 'K', 'D', 'G'};
constexpr std::array<std::uint8_t, 4> kGroupEndMagic{'C', 'K', 'D', 'E'};
constexpr std::array<std::uint8_t, 4> kRecordMagic{'C', 'K', 'D', 'R'};
constexpr std::array<std::uint8_t, 4> kSettledMagic{'C', 'K', 'D', 'S'};
constexpr auto kMaxSegmentBytes = static_cast<std::uint64_t>(std::numeric_limits<std::streamoff>::max());
constexpr std::array<std::uint8_t, 64U * 1024U> kSegmentZeros{};
constexpr std::string_view kSegmentPrefix = "segment-";
constexpr std::size_t kSegmentDigits = 16U;

enum class SegmentFormat : std::uint16_t { kGrowing = 2U, kPadded = 3U };

#ifdef CHUNKDB_FAILPOINTS
std::atomic<SharedDurabilityLogTestHook*> log_test_hook{nullptr};
#endif

std::uint64_t SegmentTargetBytes(std::uint64_t configured) {
    RequireValidSharedDurabilitySegmentBytes(configured);
#ifdef CHUNKDB_FAILPOINTS
    if (auto* hook = log_test_hook.load(std::memory_order_acquire))
        return std::clamp(hook->SegmentTargetBytes(configured),
            static_cast<std::uint64_t>(kSegmentHeaderBytes + 1U), kMaxSharedDurabilitySegmentBytes);
#endif
    return configured;
}

[[noreturn]] void BadLog(const std::filesystem::path& path, const char* reason) {
    throw std::runtime_error("shared durability log " + path.string() + ": " + reason);
}

void PutLe(std::span<std::uint8_t> bytes, std::uint64_t value) {
    for (auto& byte : bytes) {
        byte = static_cast<std::uint8_t>(value);
        value >>= 8U;
    }
}

std::filesystem::path SegmentPath(const std::filesystem::path& directory, std::uint64_t number) {
    std::string name(kSegmentPrefix);
    name.resize(kSegmentPrefix.size() + kSegmentDigits, '0');
    constexpr std::string_view digits = "0123456789abcdef";
    for (auto i = name.size(); i > kSegmentPrefix.size(); --i) {
        name[i - 1U] = digits[number & 0xfU];
        number >>= 4U;
    }
    return directory / name;
}

std::optional<std::uint64_t> SegmentNumber(std::string_view name) {
    if (name.size() != kSegmentPrefix.size() + kSegmentDigits || !name.starts_with(kSegmentPrefix)) return {};
    name.remove_prefix(kSegmentPrefix.size());
    if (name.find_first_not_of("0123456789abcdef") != std::string_view::npos) return {};
    std::uint64_t number = 0U;
    if (std::from_chars(name.data(), name.data() + name.size(), number, 16).ec != std::errc{} || number == 0U) return {};
    return number;
}

std::vector<std::uint8_t> SegmentHeader(const StoreId& epoch, std::uint8_t dims, std::uint64_t number, SegmentFormat format) {
    std::vector<std::uint8_t> bytes(kSegmentMagic.begin(), kSegmentMagic.end());
    WriteLe16(bytes, static_cast<std::uint16_t>(format));
    bytes.push_back(dims);
    bytes.push_back(0U);
    bytes.insert(bytes.end(), epoch.begin(), epoch.end());
    WriteLe64(bytes, number);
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

void WriteSegmentPadding(const AtomicFileSink& sink, std::uint64_t size) {
    for (std::uint64_t at = kSegmentHeaderBytes; at < size;) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(size - at, kSegmentZeros.size()));
        sink(std::span(kSegmentZeros).first(count));
        at += count;
    }
}

void CrashDuringSegmentPadding(const AtomicFileSink& sink, std::uint64_t size, const char* failpoint) {
    if (!ConsumeFailpointEnv(failpoint)) return;
    WriteSegmentPadding(sink, kSegmentHeaderBytes + (size - kSegmentHeaderBytes) / 2U);
    ExitAbruptly(86);
}

bool IsZeroTail(SharedFileHandle& input, const std::filesystem::path& path, std::uint64_t at, std::uint64_t size) {
    std::array<std::uint8_t, kSegmentZeros.size()> buffer;
    while (at < size) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(size - at, buffer.size()));
        ReadExact(input, at, std::span(buffer).first(count), path);
        if (std::memcmp(buffer.data(), kSegmentZeros.data(), count) != 0) return false;
        at += count;
    }
    return true;
}

void RequireRecordExtent(const std::filesystem::path& path, std::uint8_t dims, const ChunkCoord& coord,
    std::uint64_t boundary, std::size_t length) {
    const auto wal_header = ChunkWalHeaderBytes(dims);
    if ((dims == 2U && coord.z != 0) || (length == 0U && boundary != 0U) ||
        (boundary != 0U && boundary < wal_header) || length > kMaxWalFrameBytes ||
        std::max<std::uint64_t>(boundary, wal_header) > kMaxSegmentBytes - length)
        BadLog(path, "invalid record extent or coordinate");
}

struct GroupExtent {
    std::uint64_t records_end = 0U;
    std::uint64_t end = 0U;
    std::uint32_t checksum = 0U;
};

std::optional<GroupExtent> ReadGroupExtent(SharedFileHandle& input, const std::filesystem::path& path,
    std::uint64_t start, std::uint64_t size) {
    constexpr auto envelope_bytes = kGroupHeaderBytes + kGroupFooterBytes;
    if (size - start < envelope_bytes + kRecordHeaderBytes) return {};
    std::vector<std::uint8_t> head(kGroupHeaderBytes), tail(kGroupFooterBytes);
    ReadExact(input, start, head, path);
    if (!std::equal(kGroupMagic.begin(), kGroupMagic.end(), head.begin()) ||
        ReadLe64(head, 4U) != start || ReadLe32(head, 20U) != Crc32(head.data(), 20U)) return {};
    const auto body_bytes = ReadLe64(head, 12U);
    if (body_bytes < kRecordHeaderBytes || body_bytes > size - start - envelope_bytes) return {};
    const auto records_end = start + kGroupHeaderBytes + body_bytes;
    ReadExact(input, records_end, tail, path);
    if (!std::equal(kGroupEndMagic.begin(), kGroupEndMagic.end(), tail.begin()) ||
        ReadLe64(tail, 4U) != start || ReadLe32(tail, 16U) != Crc32(tail.data(), 16U)) return {};
    return GroupExtent{records_end, records_end + kGroupFooterBytes, ReadLe32(tail, 12U)};
}

struct SettledPrefix {
    std::uint64_t segment = 1U;
    std::uint64_t end = kSegmentHeaderBytes;
    std::uint64_t revision = 0U;
    std::uint64_t snapshot = 0U;
    std::uint64_t active = 1U;
    std::uint64_t sealed_end = 0U;
};

SettledPrefix ReadSettledPrefix(const std::filesystem::path& path, const StoreId& epoch) {
    const auto bytes = ReadOptionalRegularFile(path, kSettledV2Bytes, "settled shared durability prefix");
    if (!bytes) return {};
    const bool v1 = bytes->size() == kSettledV1Bytes && ReadLe16(*bytes, 4U) == 1U;
    const bool v2 = bytes->size() == kSettledV2Bytes && ReadLe16(*bytes, 4U) == 2U;
    const auto checksum_at = v2 ? 72U : 56U;
    if ((!v1 && !v2) ||
        !std::equal(kSettledMagic.begin(), kSettledMagic.end(), bytes->begin()) ||
        ReadLe16(*bytes, 6U) != 0U || !std::equal(epoch.begin(), epoch.end(), bytes->begin() + 8U) ||
        ReadLe32(*bytes, checksum_at) != Crc32(bytes->data(), checksum_at) || std::filesystem::hard_link_count(path) != 1U)
        BadLog(path, "invalid settled prefix record");
    const SettledPrefix prefix{ReadLe64(*bytes, 24U), ReadLe64(*bytes, 32U), ReadLe64(*bytes, 40U),
        ReadLe64(*bytes, 48U), v2 ? ReadLe64(*bytes, 56U) : 1U, v2 ? ReadLe64(*bytes, 64U) : 0U};
    if (prefix.segment == 0U || prefix.active < prefix.segment || prefix.active - prefix.segment > 1U ||
        (prefix.segment > 1U && prefix.revision == 0U) || prefix.end < kSegmentHeaderBytes || (prefix.snapshot & 1U) != 0U)
        BadLog(path, "invalid settled prefix extent or snapshot");
    const bool sealed = prefix.segment != prefix.active;
    if ((!sealed && prefix.sealed_end != 0U) ||
        (sealed && (prefix.sealed_end <= kSegmentHeaderBytes || prefix.sealed_end > kMaxSegmentBytes)))
        BadLog(path, "invalid sealed segment extent");
    return prefix;
}

std::vector<std::uint8_t> EncodeSettledPrefix(const StoreId& epoch, const SettledPrefix& prefix) {
    std::vector<std::uint8_t> bytes(kSettledMagic.begin(), kSettledMagic.end());
    WriteLe16(bytes, prefix.active == 1U ? 1U : 2U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), epoch.begin(), epoch.end());
    WriteLe64(bytes, prefix.segment);
    WriteLe64(bytes, prefix.end);
    WriteLe64(bytes, prefix.revision);
    WriteLe64(bytes, prefix.snapshot);
    if (prefix.active != 1U) {
        WriteLe64(bytes, prefix.active);
        WriteLe64(bytes, prefix.sealed_end);
    }
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

void WriteSettledPrefix(const std::filesystem::path& directory, const StoreId& epoch, const SettledPrefix& prefix,
    const char* before_replace_crash = nullptr, const char* after_replace_crash = nullptr,
    const char* before_dir_sync_failure = nullptr, const char* directory_sync_failure = nullptr) {
    const auto path = directory / kSharedDurabilitySettled;
    (void)CleanupAtomicTmpArtifacts(path);
    AtomicWrite(path, EncodeSettledPrefix(epoch, prefix), true, true, nullptr, before_dir_sync_failure, false,
        [before_replace_crash] { CrashAtFailpoint(before_replace_crash); }, after_replace_crash, false,
        {}, directory_sync_failure);
}

void CheckSettledBoundary(const std::filesystem::path& path, SharedFileHandle& segment, std::uint64_t size,
    const SettledPrefix& prefix) {
    if (prefix.end > size) BadLog(path, "invalid settled prefix extent or snapshot");
    if (prefix.end != kSegmentHeaderBytes) {
        if (prefix.end < kSegmentHeaderBytes + kGroupHeaderBytes + kRecordHeaderBytes + kGroupFooterBytes)
            BadLog(path, "settled prefix does not name a group boundary");
        std::vector<std::uint8_t> footer(kGroupFooterBytes);
        ReadExact(segment, prefix.end - kGroupFooterBytes, footer, path);
        const auto start = ReadLe64(footer, 4U);
        if (start < kSegmentHeaderBytes || start >= prefix.end)
            BadLog(path, "settled prefix does not name a group boundary");
        const auto group = ReadGroupExtent(segment, path, start, prefix.end);
        if (!group || group->end != prefix.end)
            BadLog(path, "settled prefix does not end at a checked group boundary");
    }
}

std::uint32_t GroupChecksum(SharedFileHandle& input, const std::filesystem::path& path,
    std::uint64_t start, std::uint64_t end) {
    std::array<std::uint8_t, 64U * 1024U> buffer;
    std::uint32_t crc = 0U;
    while (start < end) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(end - start, buffer.size()));
        ReadExact(input, start, std::span(buffer).first(count), path);
        crc = Crc32Extend(crc, buffer.data(), count);
        start += count;
    }
    return crc;
}

bool HasLaterGroup(SharedFileHandle& input, const std::filesystem::path& path, std::uint64_t at, std::uint64_t size) {
    constexpr std::size_t kBlock = 64U * 1024U;
    std::array<std::uint8_t, kBlock + kGroupHeaderBytes - 1U> buffer;
    auto budget = size - at;
    while (at < size) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(size - at, buffer.size()));
        ReadExact(input, at, std::span(buffer).first(count), path);
        const auto step = std::min(count, kBlock);
        const auto candidates = count < kGroupHeaderBytes ? 0U : std::min(step, count - kGroupHeaderBytes + 1U);
        for (std::size_t i = 0U; i < candidates;) {
            const auto* candidate = static_cast<const std::uint8_t*>(
                std::memchr(buffer.data() + i, kGroupMagic.front(), candidates - i));
            if (candidate == nullptr) break;
            const auto offset = at + static_cast<std::size_t>(candidate - buffer.data());
            i = static_cast<std::size_t>(candidate - buffer.data()) + 1U;
            if (!std::equal(kGroupMagic.begin(), kGroupMagic.end(), candidate)) continue;
            std::array<std::uint8_t, 8> position;
            PutLe(position, offset);
            if (!std::equal(position.begin(), position.end(), candidate + kGroupMagic.size())) continue;
            if (budget < kGroupHeaderBytes + kGroupFooterBytes)
                BadLog(path, "later group candidate checks exceed the remaining byte budget");
            budget -= kGroupHeaderBytes + kGroupFooterBytes;
            if (ReadGroupExtent(input, path, offset, size)) return true;
        }
        at += step;
    }
    return false;
}

struct RedoFrame {
    std::uint64_t wal_at = 0U;
    std::uint64_t log_at = 0U;
    std::uint64_t end = 0U;
    std::uint64_t revision = 0U;
    const std::unique_ptr<SharedFileHandle>* segment = nullptr;
};

struct ChunkRedo {
    std::uint64_t last_revision = 0U;
    std::uint64_t covered_revision = 0U;
    std::vector<RedoFrame> frames;
};

struct GroupScan {
    std::uint64_t end = 0U;
    bool torn = false;
};

GroupScan ScanGroups(const std::unique_ptr<SharedFileHandle>& segment, const std::filesystem::path& path, std::uint64_t size,
    SegmentFormat format, std::uint64_t start, std::uint64_t min_revision, const Geometry& geometry, FeatureFlags features,
    std::map<ChunkCoord, ChunkRedo>& redo) {
    std::vector<std::uint8_t> header(kRecordHeaderBytes), frame;
    auto& input = *segment;
    auto at = start;
    while (at < size) {
        const auto group = ReadGroupExtent(input, path, at, size);
        if (!group || GroupChecksum(input, path, at, group->records_end) != group->checksum) {
            if (!group && format == SegmentFormat::kPadded && size <= kMaxSharedDurabilitySegmentBytes &&
                IsZeroTail(input, path, at, size))
                return {at, false};
            if (HasLaterGroup(input, path, group ? group->end : at + 1U, size))
                BadLog(path, "damaged group precedes a later checked group boundary");
            return {at, true};
        }
        auto record = at + kGroupHeaderBytes;
        while (record < group->records_end) {
            if (group->records_end - record < header.size()) BadLog(path, "short record header in checked group");
            ReadExact(input, record, header, path);
            if (!std::equal(kRecordMagic.begin(), kRecordMagic.end(), header.begin()) ||
                ReadLe32(header, 40U) != Crc32(header.data(), 40U)) BadLog(path, "invalid record header in checked group");
            const ChunkCoord coord{std::bit_cast<std::int64_t>(ReadLe64(header, 4U)),
                std::bit_cast<std::int64_t>(ReadLe64(header, 12U)), std::bit_cast<std::int64_t>(ReadLe64(header, 20U))};
            const auto boundary = ReadLe64(header, 28U);
            const auto length = ReadLe32(header, 36U);
            RequireRecordExtent(path, geometry.dims(), coord, boundary, length);
            record += header.size();
            if (length > group->records_end - record) BadLog(path, "record extends past its checked group");
            auto& chunk = redo[coord];
            if (length == 0U) {
                chunk.covered_revision = chunk.last_revision;
                std::vector<RedoFrame>{}.swap(chunk.frames);
                continue;
            }
            frame.resize(length);
            ReadExact(input, record, frame, path);
            const auto info = InspectFeedFrame(frame, geometry, features);
            if (ReadLe16(frame, 20U) != kWalFrameSharedDurability ||
                info.revision <= std::max(min_revision, chunk.last_revision))
                BadLog(path, "invalid shared WAL frame flag or revision");
            const auto wal_at = std::max<std::uint64_t>(boundary, ChunkWalHeaderBytes(geometry.dims()));
            if (!chunk.frames.empty() && wal_at < chunk.frames.back().end) BadLog(path, "overlapping redo ranges");
            chunk.frames.push_back({wal_at, record, wal_at + length, info.revision, &segment});
            chunk.last_revision = info.revision;
            record += length;
        }
        at = group->end;
    }
    return {at, false};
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

// A checked view of one WAL, backed by its native bytes and the log.
// Verification patches differences. Writer recovery reapplies all redo.
class RecoveryWal final : public std::istream {
  public:
    struct Patch {
        std::uint64_t at = 0U;
        std::uint64_t end = 0U;
        std::uint64_t log_at = 0U;
        const std::unique_ptr<SharedFileHandle>* segment = nullptr;
    };

    class Buffer final : public std::streambuf {
      public:
        explicit Buffer(const std::filesystem::path& path) : path(path) {
            if (std::filesystem::exists(path)) {
                native.emplace(path);
                native_bytes = native->Size();
                extent = native_bytes;
            }
        }

        void Read(std::uint64_t at, std::span<std::uint8_t> output) {
            auto patch = std::upper_bound(patches.begin(), patches.end(), at,
                [](auto offset, const Patch& range) { return offset < range.end; });
            while (!output.empty()) {
                const auto range_end = at + static_cast<std::uint64_t>(output.size());
                if (patch != patches.end() && patch->at <= at) {
                    const auto count = static_cast<std::size_t>(std::min(range_end, patch->end) - at);
                    if (patch->at == 0U)
                        std::copy_n(header.data() + static_cast<std::size_t>(at), count, output.data());
                    else
                        ReadExact(**patch->segment, patch->log_at + at - patch->at, output.first(count), path);
                    if (count == patch->end - at) ++patch;
                    at += count;
                    output = output.subspan(count);
                    continue;
                }
                const auto end = patch == patches.end() ? range_end : std::min(range_end, patch->at);
                if (!native || end > native_bytes) BadLog(path, "missing native WAL prefix for redo");
                const auto count = static_cast<std::size_t>(end - at);
                ReadExact(*native, at, output.first(count), path);
                at = end;
                output = output.subspan(count);
            }
        }

        const std::filesystem::path path;
        std::optional<SharedFileHandle> native;
        std::vector<std::uint8_t> header;
        std::vector<Patch> patches;
        std::uint64_t native_bytes = 0U;
        std::uint64_t extent = 0U;

      protected:
        std::streamsize xsgetn(char* data, std::streamsize requested) override {
            if (requested <= 0) return 0;
            const auto count = std::min<std::uint64_t>(static_cast<std::uint64_t>(requested), extent - position_);
            Read(position_, {reinterpret_cast<std::uint8_t*>(data), static_cast<std::size_t>(count)});
            position_ += count;
            return static_cast<std::streamsize>(count);
        }

        pos_type seekoff(off_type offset, std::ios::seekdir dir, std::ios::openmode mode) override {
            if ((mode & std::ios::in) == 0) return pos_type(off_type(-1));
            const auto base = dir == std::ios::beg ? 0U : (dir == std::ios::cur ? position_ : extent);
            if (offset < -static_cast<off_type>(base) || offset > static_cast<off_type>(extent - base))
                return pos_type(off_type(-1));
            position_ = static_cast<std::uint64_t>(static_cast<off_type>(base) + offset);
            return pos_type(static_cast<off_type>(position_));
        }

        pos_type seekpos(pos_type position, std::ios::openmode mode) override {
            return seekoff(static_cast<off_type>(position), std::ios::beg, mode);
        }

      private:
        std::uint64_t position_ = 0U;
    };

    explicit RecoveryWal(const std::filesystem::path& path)
        : std::istream(nullptr), buffer(path) {
        rdbuf(&buffer);
        exceptions(std::ios::badbit);
    }

    Buffer buffer;
    bool sync_native_prefix = false;
    bool pending_rollback = false;
    // The scan stopped at an incomplete or damaged last frame.
    bool crash_tail = false;

    [[nodiscard]] bool needs_repair() const {
        return !buffer.patches.empty() || (!pending_rollback && buffer.extent != buffer.native_bytes);
    }
};

std::unique_ptr<RecoveryWal> PlanWal(const std::filesystem::path& table,
    const Geometry& geometry, const StoreId& epoch, FeatureFlags features, const ChunkCoord& coord,
    const ChunkRedo& redo, std::uint64_t settled_revision, std::optional<std::uint64_t> rollback_cut,
    bool rewrite_redo) {
    const auto path = ChunkWalPath(table, geometry, coord);
    RequireNoPathLinks(table, path.lexically_relative(table));
    auto wal = std::make_unique<RecoveryWal>(path);
    auto& bytes = wal->buffer;
    const auto header_size = ChunkWalHeaderBytes(geometry.dims());
    if (bytes.native_bytes > kMaxSegmentBytes) BadLog(path, "native WAL size exceeds stream limit");
    if (!bytes.native && redo.frames.empty()) return nullptr;

    if (rollback_cut) {
        if (!redo.frames.empty() && redo.frames.back().end > *rollback_cut)
            BadLog(path, "rollback boundary would discard a complete shared redo group member");
        wal->pending_rollback = true;
        bytes.extent = std::min(bytes.extent, *rollback_cut);
        if (*rollback_cut == 0U) return wal;
    }

    if (!redo.frames.empty() && redo.frames.front().wal_at == header_size) {
        auto native_header = bytes.native
            ? bytes.native->ReadAt(0U, static_cast<std::size_t>(std::min<std::uint64_t>(header_size, bytes.native_bytes)))
            : std::vector<std::uint8_t>{};
        if (native_header.size() == header_size &&
            ReadLe32(native_header, header_size - kChecksumBytes) == Crc32(native_header.data(), header_size - kChecksumBytes)) {
            ValidateWalHeader(native_header, coord, epoch, features, geometry.dims());
            if (rewrite_redo) bytes.header = std::move(native_header);
        } else {
            if (!IsInterruptedWalCreation(native_header, coord, epoch, geometry.dims()))
                BadLog(path, "damaged native WAL header");
            bytes.header = BuildWalHeader(coord, epoch, features, geometry.dims());
        }
        if (!bytes.header.empty()) {
            bytes.patches.push_back({0U, header_size, 0U});
            bytes.extent = std::max<std::uint64_t>(bytes.extent, header_size);
        }
    }

    std::vector<std::uint8_t> frame;
    for (const auto& entry : redo.frames) {
        if (entry.wal_at > bytes.extent) BadLog(path, "missing native WAL prefix for redo");
        frame.resize(static_cast<std::size_t>(entry.end - entry.wal_at));
        ReadExact(**entry.segment, entry.log_at, frame, path);
        // A failed writeback can leave matching bytes in clean cache pages.
        // Dirty them again from the checked log before retiring its prefix.
        if (bytes.native && entry.end <= bytes.native_bytes && FrameMatches(*bytes.native, entry.wal_at, frame, path)) {
            if (!rewrite_redo) continue;
        } else if (bytes.native && entry.wal_at < bytes.native_bytes &&
            HasIntactFrame(*bytes.native, entry.wal_at, bytes.native_bytes, path)) {
            BadLog(path, "different intact native WAL frame at the required redo boundary");
        }
        bytes.patches.push_back({entry.wal_at, entry.end, entry.log_at, entry.segment});
        bytes.extent = std::max(bytes.extent, entry.end);
    }

    std::optional<std::uint64_t> tentative_tail;
    std::size_t matched_redo = 0U;
    CommitGroupWalSchema schema(geometry);
    const auto scan = ScanCommitGroupWal(*wal, bytes.extent, schema, coord, epoch, features,
        [&](const CommitGroupWalFrame&) { BadLog(path, "shared durability requires an inactive group owner"); },
        [&](auto at, auto revision, auto flags, std::uint64_t) {
            if (tentative_tail) BadLog(path, "unlogged shared frame precedes a later native frame");
            if (matched_redo < redo.frames.size() && at == redo.frames[matched_redo].wal_at) {
                if (flags != kWalFrameSharedDurability || revision != redo.frames[matched_redo].revision)
                    BadLog(path, "checked WAL frame differs from its redo identity");
                ++matched_redo;
            } else if (flags == kWalFrameSharedDurability &&
                revision > std::max(settled_revision, redo.covered_revision)) {
                tentative_tail = at;
            } else if (flags != kWalFrameSharedDurability && revision > settled_revision) {
                wal->sync_native_prefix = true;
            }
        });
    if (matched_redo != redo.frames.size()) BadLog(path, "redo does not start on checked native WAL boundaries");
    wal->crash_tail = !tentative_tail && scan.complete_bytes != bytes.extent;
    bytes.extent = tentative_tail.value_or(scan.complete_bytes);
    if (rollback_cut && bytes.extent != *rollback_cut)
        BadLog(path, "pending rollback cut is not a checked native WAL boundary");
    wal->clear();
    wal->seekg(0);
    return wal;
}

// Whether the native WAL alone fails its frame checks beyond a crash tail.
bool NativeWalDamaged(const std::filesystem::path& table, const Geometry& geometry, const StoreId& epoch,
    FeatureFlags features, const ChunkCoord& coord) {
    try {
        SharedFileInput input(ChunkWalPath(table, geometry, coord));
        const auto size = input.Size();
        (void)ScanCommitGroupWal(input, size, geometry, coord, epoch, features, [](const CommitGroupWalFrame&) {});
        return false;
    } catch (const std::exception&) {
        return true;
    }
}

void WriteRanges(RecoveryWal::Buffer& bytes, std::uint64_t at, std::uint64_t end, const AtomicFileSink& sink) {
    std::array<std::uint8_t, 64U * 1024U> buffer;
    while (at < end) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(end - at, buffer.size()));
        const auto range = std::span(buffer).first(count);
        bytes.Read(at, range);
        sink(range);
        at += count;
    }
}

void RepairWal(const std::filesystem::path& table, RecoveryWal& wal) {
    auto& bytes = wal.buffer;
    const auto& path = bytes.path;
    const auto parent = path.parent_path();
    EnsureDirectoryPathExists(parent, true);
    if (!bytes.native || std::filesystem::hard_link_count(path) > 1U) {
        (void)CleanupAtomicTmpArtifacts(path);
        AtomicWriteStream(path, [&](const AtomicFileSink& sink) {
            const auto extent = wal.pending_rollback ? std::max(bytes.extent, bytes.native_bytes) : bytes.extent;
            WriteRanges(bytes, 0U, extent, sink);
            bytes.native.reset();
#ifdef CHUNKDB_FAILPOINTS
            if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->BeforeWalReplace(path);
#endif
        }, true, true, nullptr, nullptr, false);
    } else {
        bytes.native.reset();
        RewriteAndSyncFile(path, [&] {
            std::fstream output(path, std::ios::in | std::ios::out | std::ios::binary);
            if (!output) BadLog(path, "cannot open native WAL for range repair");
            for (const auto& patch : bytes.patches) {
                output.seekp(static_cast<std::streamoff>(patch.at));
                WriteRanges(bytes, patch.at, patch.end, [&](auto range) {
                    output.write(reinterpret_cast<const char*>(range.data()), static_cast<std::streamsize>(range.size()));
                    if (!output) BadLog(path, "cannot write native WAL repair range");
                });
                if (patch.at != 0U && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_SHARED_REDO_RANGE_ONCE")) {
                    output.flush();
                    ExitAbruptly(86);
                }
            }
            output.close();
            if (!output) BadLog(path, "cannot close repaired native WAL");
            // Extending writes already grew the file; a tail trim changes its extent.
            if (!wal.pending_rollback && bytes.extent < bytes.native_bytes)
                std::filesystem::resize_file(path, bytes.extent);
        });
        SyncDirectoryPath(parent);
    }
    SyncDirectoryPath(table);
}

SegmentFormat CheckSegment(const std::filesystem::path& path, SharedFileHandle& input,
    const StoreId& epoch, std::uint8_t dims, std::uint64_t number, std::uint64_t size) {
    if (std::filesystem::hard_link_count(path) != 1U) BadLog(path, "segment has another link");
    if (size < kSegmentHeaderBytes || size > kMaxSegmentBytes) BadLog(path, "invalid segment header or size");
    const auto header = input.ReadAt(0U, kSegmentHeaderBytes);
    if (header.size() != kSegmentHeaderBytes) BadLog(path, "invalid segment header or size");
    const auto format = static_cast<SegmentFormat>(ReadLe16(header, 4U));
    if (format != SegmentFormat::kGrowing && format != SegmentFormat::kPadded)
        BadLog(path, "unsupported segment version");
    if (header != SegmentHeader(epoch, dims, number, format)) BadLog(path, "invalid segment header or size");
    return format;
}

bool EmptySegment(SharedFileHandle& input, const std::filesystem::path& path, std::uint64_t size, SegmentFormat format) {
    return size == kSegmentHeaderBytes || (format == SegmentFormat::kPadded && size <= kMaxSharedDurabilitySegmentBytes &&
        IsZeroTail(input, path, kSegmentHeaderBytes, size));
}

void CheckLogDirectory(const std::filesystem::path& directory, const SettledPrefix& prefix,
    std::set<std::uint64_t>& temporary_segments) {
    const auto temporary_prefix = std::string(kSharedDurabilitySettled) + ".tmp.";
    constexpr auto name_bytes = kSegmentPrefix.size() + kSegmentDigits;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        const auto name = entry.path().filename().string();
        if (name == kSharedDurabilitySettled) continue;
        RequirePlainPath(entry.path());
        if (const auto number = SegmentNumber(name)) {
            if (*number <= prefix.active) {
                if (std::filesystem::hard_link_count(entry.path()) != 1U) BadLog(entry.path(), "segment has another link");
                continue;
            }
            if (*number - prefix.active == 1U && prefix.segment == prefix.active) continue;
            BadLog(entry.path(), "unexpected segment number");
        }
        if (name.starts_with(temporary_prefix)) continue;
        if (name.size() > name_bytes && std::string_view(name).substr(name_bytes).starts_with(".tmp.")) {
            if (const auto number = SegmentNumber(std::string_view(name).substr(0U, name_bytes))) {
                temporary_segments.insert(*number);
                continue;
            }
        }
        BadLog(entry.path(), "unexpected segment entry");
    }
}

}  // namespace

struct SharedDurabilityRecovery::State {
    State(const std::filesystem::path& root, const Geometry& configured_geometry, const StoreId& table_epoch,
        FeatureFlags admitted_features, std::optional<std::uint64_t> previous_snapshot)
        : table(root), geometry(configured_geometry), epoch(table_epoch), features(admitted_features),
          directory(table / kSharedDurabilityDirectory) {
        RequirePlainPath(directory, true);
        settled = ReadSettledPrefix(directory / kSharedDurabilitySettled, epoch);
        if (previous_snapshot || settled.segment > 1U) use_settled_revision = settled.revision;
        path = SegmentPath(directory, settled.active);
        CheckLogDirectory(directory, settled, temporary_segments);

        if (settled.segment == settled.active && settled.active != std::numeric_limits<std::uint64_t>::max()) {
            const auto next = SegmentPath(directory, settled.active + 1U);
            if (std::filesystem::exists(next)) {
                SharedFileHandle candidate(next);
                const auto bytes = candidate.Size();
                const auto format = CheckSegment(next, candidate, epoch, geometry.dims(), settled.active + 1U, bytes);
                if (!EmptySegment(candidate, next, bytes, format))
                    BadLog(next, "unpublished successor is not empty");
                prepared = next;
            }
        }

        // Offline verification also checks the settled groups that still
        // exist. Only the writer skips their payloads.
        for (auto number = settled.segment;; ++number) {
            const auto file = SegmentPath(directory, number);
            RequirePlainPath(file);
            auto& segment = segments[number];
            segment = std::make_unique<SharedFileHandle>(file);
            const auto bytes = segment->Size();
            const auto format = CheckSegment(file, *segment, epoch, geometry.dims(), number, bytes);
            if (number != settled.active && bytes != settled.sealed_end) BadLog(file, "sealed segment length mismatch");
            if (number == settled.segment) CheckSettledBoundary(file, *segment, bytes, settled);
            const auto start = previous_snapshot && number == settled.segment ? settled.end : kSegmentHeaderBytes;
            // A live retirement can certify older concurrent writes in the
            // successor. They still have checked redo at their real offsets.
            const bool overlap = settled.segment > 1U && settled.end == kSegmentHeaderBytes;
            const auto min_revision = previous_snapshot && !overlap ? settled.revision : 0U;
#ifdef CHUNKDB_FAILPOINTS
            if (previous_snapshot && number == settled.segment) {
                if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->RecoveryScan(start);
            }
#endif
            const auto checked = ScanGroups(segment, file, bytes, format, start, min_revision, geometry, features, redo);
            if (number == settled.active) {
                size = bytes;
                end = checked.end;
                torn = checked.torn;
                break;
            }
            if (checked.end != bytes) BadLog(file, "damaged group in a sealed segment");
        }
        clean = previous_snapshot && settled.snapshot != 0U && settled.snapshot == *previous_snapshot &&
            settled.segment == settled.active && settled.end == end && !torn;
    }

    std::unique_ptr<RecoveryWal> Plan(const ChunkCoord& coord, std::optional<std::uint64_t> rollback_cut,
        bool rewrite_redo) {
        const auto it = redo.find(coord);
        const ChunkRedo no_redo;
        return PlanWal(table, geometry, epoch, features, coord, it == redo.end() ? no_redo : it->second,
            use_settled_revision, rollback_cut, rewrite_redo);
    }

    const std::filesystem::path table;
    const Geometry& geometry;
    const StoreId epoch;
    const FeatureFlags features;
    const std::filesystem::path directory;
    std::filesystem::path path{};
    std::filesystem::path prepared{};
    std::set<std::uint64_t> temporary_segments{};
    std::map<std::uint64_t, std::unique_ptr<SharedFileHandle>> segments{};
    std::uint64_t size = 0U;
    std::uint64_t end = 0U;
    SettledPrefix settled{};
    std::uint64_t use_settled_revision = 0U;
    bool torn = false;
    bool clean = false;
    std::map<ChunkCoord, ChunkRedo> redo;
};

SharedDurabilityRecovery::SharedDurabilityRecovery(const std::filesystem::path& table, const Geometry& geometry,
    const StoreId& epoch, FeatureFlags features, std::optional<std::uint64_t> previous_snapshot)
    : state_(std::make_unique<State>(table, geometry, epoch, features, previous_snapshot)) {}

SharedDurabilityRecovery::~SharedDurabilityRecovery() = default;

std::vector<ChunkCoord> SharedDurabilityRecovery::RedoCoordinates() const {
    std::vector<ChunkCoord> coords;
    for (const auto& [coord, chunk] : state_->redo)
        if (!chunk.frames.empty()) coords.push_back(coord);
    return coords;
}

SharedDurabilityWal SharedDurabilityRecovery::OpenWal(const ChunkCoord& coord, std::optional<std::uint64_t> rollback_cut) const {
    auto view = state_->Plan(coord, rollback_cut, /*rewrite_redo=*/false);
    if (!view) return {};
    const auto bytes = view->buffer.extent;
    const auto pending = view->needs_repair();
    return {.input = std::move(view), .bytes = bytes, .needs_repair = pending};
}

bool SharedDurabilityRecovery::has_torn_group() const noexcept {
    return state_->torn;
}

const std::filesystem::path& SharedDurabilityRecovery::active_path() const noexcept {
    return state_->path;
}

bool SharedDurabilityRecovery::has_clean_close() const noexcept {
    return state_->clean;
}

std::uint64_t SharedDurabilityRecovery::Recover(bool keep_padding, const ChunkCoord* removed) {
    auto& state = *state_;
    for (const auto number : state.temporary_segments)
        (void)CleanupAtomicTmpArtifacts(SegmentPath(state.directory, number), /*exclusively_owned=*/true);
    if (!state.prepared.empty()) std::filesystem::remove(state.prepared);
    if (!state.temporary_segments.empty() || !state.prepared.empty()) SyncDirectoryPath(state.directory);
    const bool trim = has_torn_group() || (!keep_padding && state.size != state.end);
    const auto trim_tail = [&] {
        auto& segment = state.segments.at(state.settled.active);
        segment.reset();
        std::filesystem::resize_file(state.path, state.end);
        SyncFilePath(state.path);
        segment = std::make_unique<SharedFileHandle>(state.path);
        state.size = state.end;
    };
    if (state.clean) {
        if (trim) trim_tail();
        return state.end;
    }
    const auto cuts = ReadWalRollbackCuts(state.table, state.geometry, state.epoch);
    // A complete group can survive a process crash solely in the kernel
    // cache. Establish its durability before accepting dependent appends.
    if (trim) trim_tail();
    else if (state.settled.segment != state.settled.active || state.end != state.settled.end)
        SyncFilePath(state.path);

    const auto redo = RedoCoordinates();
    const auto native = ChunkFileCoordinates(state.table, state.geometry, [] {});
    std::vector<ChunkCoord> coords;
    std::set_union(redo.begin(), redo.end(), native.begin(), native.end(), std::back_inserter(coords));
    for (const auto& coord : coords) {
        const auto cut = cuts.find(coord);
#ifdef CHUNKDB_FAILPOINTS
        if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->RecoveryWal(coord);
#endif
        std::unique_ptr<RecoveryWal> wal;
        try {
            wal = state.Plan(coord, cut == cuts.end() ? std::nullopt : std::optional{cut->second},
                /*rewrite_redo=*/true);
        } catch (const std::exception& error) {
            if (removed == nullptr) throw;
            const bool needed = std::binary_search(redo.begin(), redo.end(), coord);
            if (needed && coord == *removed)
                throw std::runtime_error("the shared durability log holds writes of this chunk that its damaged WAL "
                    "cannot take (" + std::string(error.what()) + "); restore the table from a backup instead");
            // Another damaged WAL keeps the table closed until its own chunk
            // is taken out. Any other mismatch with the log stays an error.
            if (needed || (coord != *removed && !NativeWalDamaged(state.table, state.geometry, state.epoch, state.features, coord)))
                throw;
            continue;
        }
        if (!wal) continue;
        if (removed != nullptr && wal->crash_tail && wal->buffer.patches.empty()) {
            // Leave the tail for the writer start: a damaged frame there can
            // be an acknowledged one, and this tool trims no other chunk.
            const auto& path = wal->buffer.path;
            SyncFilePath(path);
            SyncDirectoryPath(path.parent_path());
            SyncDirectoryPath(state.table);
        } else if (wal->needs_repair()) {
            RepairWal(state.table, *wal);
        } else if (wal->sync_native_prefix && !wal->pending_rollback) {
            const auto& path = wal->buffer.path;
            SyncFilePath(path);
            SyncDirectoryPath(path.parent_path());
            SyncDirectoryPath(state.table);
        }
    }
    return state.end;
}

SharedDurabilitySettlement::SharedDurabilitySettlement(const std::filesystem::path& table, const Geometry& geometry,
    const StoreId& epoch, FeatureFlags features, std::uint64_t snapshot, const ChunkCoord& removed)
    : epoch_(epoch), dims_(geometry.dims()), recovery_(std::in_place, table, geometry, epoch, features, snapshot),
      end_(recovery_->Recover(/*keep_padding=*/false, &removed)) {}

void SharedDurabilitySettlement::Publish(std::uint64_t issued_revision) {
    const auto directory = recovery_->state_->directory;
    const auto settled = recovery_->state_->settled;
    const bool clean = recovery_->has_clean_close();
    if (!clean && issued_revision < settled.revision)
        BadLog(recovery_->active_path(), "version clock is behind the settled revision frontier");
    // Closes the segments, which are removed below.
    recovery_.reset();
    const auto revision = clean ? settled.revision : issued_revision;
    // A clean close stays certified, since no native WAL changed.
    const auto snapshot = clean ? settled.snapshot : 0U;
    auto active = settled.active;
    // As at a writer start. A successor may only follow a cut in its
    // immediate predecessor.
    if (!clean) WriteSettledPrefix(directory, epoch_, {active, end_, revision, snapshot, active});
    if (end_ != kSegmentHeaderBytes) {
        // Offline verification reads every group of a required segment, so
        // the settled ones leave with theirs.
        if (active == std::numeric_limits<std::uint64_t>::max())
            BadLog(SegmentPath(directory, active), "segment numbers exhausted");
        ++active;
        AtomicWrite(SegmentPath(directory, active), SegmentHeader(epoch_, dims_, active, SegmentFormat::kGrowing),
            true, true, nullptr, nullptr, false);
        WriteSettledPrefix(directory, epoch_, {active, kSegmentHeaderBytes, revision, snapshot, active});
    }
    std::vector<std::filesystem::path> retired;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        const auto number = SegmentNumber(entry.path().filename().string());
        if (number && *number < active) retired.push_back(entry.path());
    }
    for (const auto& path : retired) std::filesystem::remove(path);
    if (!retired.empty()) SyncDirectoryPath(directory);
}

void RequireValidSharedDurabilitySegmentBytes(std::uint64_t segment_bytes) {
    if (segment_bytes < kMinSharedDurabilitySegmentBytes || segment_bytes > kMaxSharedDurabilitySegmentBytes)
        throw std::invalid_argument("shared durability segment size must be 1048576..67108864 bytes");
}

void RetireConvertedSharedDurabilityLog(const std::filesystem::path& table) {
    const auto directory = table / kSharedDurabilityDirectory;
    if (std::filesystem::symlink_status(directory).type() == std::filesystem::file_type::not_found) return;
    RequirePlainPath(directory, true);
    const auto settled_temporary = std::string(kSharedDurabilitySettled) + ".tmp.";
    constexpr auto segment_name_bytes = kSegmentPrefix.size() + kSegmentDigits;
    std::vector<std::filesystem::path> files;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        RequirePlainPath(entry.path());
        const auto name = entry.path().filename().string();
        const std::string_view leaf(name);
        if (leaf != kSharedDurabilitySettled && !leaf.starts_with(settled_temporary) && !SegmentNumber(leaf) &&
            !(leaf.size() > segment_name_bytes && leaf.substr(segment_name_bytes).starts_with(".tmp.") &&
                SegmentNumber(leaf.substr(0U, segment_name_bytes))))
            BadLog(entry.path(), "unexpected retired segment entry");
        files.push_back(entry.path());
    }
    for (const auto& path : files) {
        std::filesystem::remove(path);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_DURING_RETIRE_ONCE");
    }
    SyncDirectoryPath(directory);
    std::filesystem::remove(directory);
    SyncDirectoryPath(table);
}

void RemoveSharedDurabilityPreparation(const std::filesystem::path& table, const StoreId& epoch, std::uint8_t dims) {
    const auto directory = table / kSharedDurabilityDirectory;
    if (std::filesystem::symlink_status(directory).type() != std::filesystem::file_type::directory) return;
    RequirePlainPath(directory, true);
    const auto path = directory / kSharedDurabilitySegment;
    const auto temporary_prefix = std::string(kSharedDurabilitySegment) + ".tmp.";
    bool prepared = false;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        RequirePlainPath(entry.path());
        const auto name = entry.path().filename().string();
        if (name == kSharedDurabilitySegment) prepared = true;
        else if (!name.starts_with(temporary_prefix)) BadLog(entry.path(), "unexpected shared durability preparation entry");
    }
    if (prepared) {
        SharedFileHandle input(path);
        const auto size = input.Size();
        if (!EmptySegment(input, path, size, CheckSegment(path, input, epoch, dims, 1U, size)))
            BadLog(path, "preparation found a nonempty segment");
    }
    (void)CleanupAtomicTmpArtifacts(path, /*exclusively_owned=*/true);
    if (prepared) std::filesystem::remove(path);
    SyncDirectoryPath(directory);
    std::filesystem::remove(directory);
    SyncDirectoryPath(table);
}

void InitializeSharedDurabilityLog(const std::filesystem::path& table, const StoreId& epoch, std::uint8_t dims,
    bool preallocate, std::uint64_t segment_bytes) {
    const auto target = SegmentTargetBytes(segment_bytes);
    const auto directory = table / kSharedDurabilityDirectory;
    RequireNoPathLinks(table, kSharedDurabilityDirectory);
    EnsureDirectoryPathExists(directory, true);
    // Also sync an empty directory left by interrupted preparation.
    SyncDirectoryPath(table);
    const auto path = directory / kSharedDurabilitySegment;
    (void)CleanupAtomicTmpArtifacts(path, /*exclusively_owned=*/true);
    // An unmarked table can only have preparation artifacts.
    bool prepared = false;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        if (entry.path().filename() != path.filename())
            BadLog(entry.path(), "unexpected shared durability preparation entry");
        prepared = true;
    }
    if (!prepared && PublishNewFileStream(path, [&](const AtomicFileSink& sink) {
        const auto header = SegmentHeader(epoch, dims, 1U, preallocate ? SegmentFormat::kPadded : SegmentFormat::kGrowing);
        sink(header);
        if (preallocate) {
            CrashDuringSegmentPadding(sink, target, "CHUNKDB_FAILPOINT_CRASH_SHARED_INITIAL_PADDING_ONCE");
            WriteSegmentPadding(sink, target);
        }
    })) return;

    RequirePlainPath(path);
    SharedFileHandle input(path);
    const auto size = input.Size();
    const auto format = CheckSegment(path, input, epoch, dims, 1U, size);
    if (!EmptySegment(input, path, size, format)) BadLog(path, "preparation found a nonempty segment");
    input.Close();
    // A failed activation can leave an empty reservation while the table is
    // still unmarked and can acquire a quota. Trim it before the decision.
    if (!preallocate && size > kSegmentHeaderBytes) std::filesystem::resize_file(path, kSegmentHeaderBytes);
    WalAppendStream append;
    append.open(path, std::ios::binary | std::ios::app, true);
    if (!append.is_open()) throw BuildWalOpenError(path, append.error());
    append.close();
    if (!append.good()) throw BuildErrnoError("close prepared shared durability segment", path, append.error());
    SyncFilePath(path);
    SyncDirectoryPath(directory);
}

MaterializedDurabilityCut BuildMaterializedDurabilityCut(const StoreId& epoch, std::uint8_t dims,
    std::uint64_t revision, std::uint64_t snapshot) {
    // A nonzero cut may already contain marked WAL frames. Use the retired
    // prefix representation so later clean closes still admit those frames
    // during offline verification, even after new groups have been appended.
    const std::uint64_t segment = revision == 0U ? 1U : 2U;
    return {SegmentPath({}, segment).filename().string(), SegmentHeader(epoch, dims, segment, SegmentFormat::kGrowing),
        EncodeSettledPrefix(epoch, {.segment = segment, .revision = revision, .snapshot = snapshot, .active = segment})};
}

SharedDurabilityLog::SharedDurabilityLog(const std::filesystem::path& table, const Geometry& geometry,
    const StoreId& epoch, FeatureFlags features, std::atomic<bool>& fenced,
    std::atomic<std::uint64_t>& syncs, std::atomic<std::uint64_t>& synced_writes,
    std::optional<std::uint64_t> previous_snapshot, std::function<void()> request_reclamation,
    WalDurabilityTiming* timing, bool preallocate, std::uint64_t segment_bytes)
    : directory_(table / kSharedDurabilityDirectory), epoch_(epoch), dims_(geometry.dims()),
      fenced_(fenced), syncs_(syncs), synced_writes_(synced_writes), request_reclamation_(std::move(request_reclamation)),
      timing_(timing), segment_target_(SegmentTargetBytes(segment_bytes)), preallocate_(preallocate), next_notice_(segment_target_) {
    std::uint64_t size = 0U;
    if (previous_snapshot) {
        SharedDurabilityRecovery recovery(table, geometry, epoch, features, previous_snapshot);
        end_ = recovery.Recover(preallocate_);
        size = recovery.state_->size;
        path_ = recovery.active_path();
        const auto& settled = recovery.state_->settled;
        segment_ = settled.active;
        first_required_ = settled.segment;
        settled_end_ = settled.end;
        settled_revision_ = settled.revision;
        settled_snapshot_ = settled.snapshot;
        recovery_needs_publication_ = !recovery.has_clean_close();
    } else {
        // No marked frame could have been written before activation. Do not
        // reconcile native WALs behind an already-open store's streams.
        const SharedDurabilityRecovery recovery(table, geometry, epoch, features);
        path_ = recovery.active_path();
        const auto& state = *recovery.state_;
        if (state.settled.active != 1U || state.end != kSegmentHeaderBytes || state.torn ||
            state.settled.revision != 0U || state.settled.snapshot != 0U || !state.prepared.empty())
            BadLog(path_, "activation requires an empty segment");
        size = state.size;
        end_ = settled_end_ = kSegmentHeaderBytes;
        recovery_needs_publication_ = false;
    }
    const auto opened_size = stream_.OpenAt(path_, end_);
    if (!opened_size) throw BuildWalOpenError(path_, stream_.error());
    if (*opened_size != size) BadLog(path_, "segment length changed during open");
    opened_size_ = *opened_size;
}

void SharedDurabilityLog::RemoveRetiredSegments(bool sync_cut) {
    std::vector<std::filesystem::path> retired;
    for (const auto& entry : std::filesystem::directory_iterator(directory_)) {
        const auto number = SegmentNumber(entry.path().filename().string());
        if (number && *number < segment_) retired.push_back(entry.path());
    }
    if (sync_cut && !retired.empty()) SyncDirectoryPath(directory_);
    for (const auto& path : retired) {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_RETIREMENT_UNLINK_FAIL_ONCE"))
            throw std::runtime_error("injected shared durability segment unlink failure");
        if (std::filesystem::remove(path)) retired_unlinks_need_sync_ = true;
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_AFTER_UNLINK_ONCE");
    }
    // An interruption can leave no names to unlink on the next turn, while
    // their removal still needs to be synced.
    if (!retired_unlinks_need_sync_) return;
#ifdef CHUNKDB_FAILPOINTS
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_RETIREMENT_BEFORE_UNLINK_DIR_SYNC_FAIL_ONCE"))
        throw std::runtime_error("injected interruption before syncing retired shared durability segment removals");
    SyncDirectoryPath(directory_, ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_RETIREMENT_UNLINK_SYNC_FAIL_ONCE"));
#else
    SyncDirectoryPath(directory_);
#endif
    retired_unlinks_need_sync_ = false;
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_UNLINK_SYNCED_ONCE");
}

void SharedDurabilityLog::PublishSettled(std::uint64_t end, std::uint64_t revision, std::uint64_t snapshot) {
    const SettledPrefix prefix{segment_, end, revision, snapshot, segment_};
    if (first_required_ != segment_) {
        WriteSettledPrefix(directory_, epoch_, prefix,
            "CHUNKDB_FAILPOINT_CRASH_SHARED_BEFORE_RETIREMENT_CUT_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_CUT_BEFORE_SYNC_ONCE",
            "CHUNKDB_FAILPOINT_SHARED_RETIREMENT_CUT_BEFORE_DIR_SYNC_FAIL_ONCE",
            "CHUNKDB_FAILPOINT_SHARED_RETIREMENT_CUT_DIR_SYNC_EIO_ONCE");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_CUT_SYNCED_ONCE");
    } else {
        WriteSettledPrefix(directory_, epoch_, prefix);
    }
    first_required_ = segment_;
    settled_end_ = end;
    settled_revision_ = revision;
    settled_snapshot_ = snapshot;
    retired_unlinks_pending_ = segment_ > 1U;
    FinishRetiredUnlinks();
}

void SharedDurabilityLog::FinishRetiredUnlinks() {
    if (!retired_unlinks_pending_) return;
    RemoveRetiredSegments(false);
    retired_unlinks_pending_ = false;
}

void SharedDurabilityLog::PublishRecovered(std::uint64_t revision) {
    if (revision < settled_revision_) BadLog(path_, "version clock is behind the settled revision frontier");
    if (recovery_needs_publication_) PublishSettled(end_, revision, 0U);
    else if (segment_ > 1U) RemoveRetiredSegments(true);
}

void SharedDurabilityLog::PublishCleanClose(std::uint64_t revision, std::uint64_t snapshot) {
    PublishSettled(end_, revision, snapshot);
}

bool SharedDurabilityLog::BeginReclamation(bool under_pressure, std::unique_lock<std::mutex>& barrier_lock) {
    if (first_required_ != segment_) return true;

    std::unique_lock lock(mutex_);
    rotation_waiting_ = true;
    std::filesystem::path successor;
    bool rename_attempted = false;
    bool successor_published = false;
    bool rotated = false;
    std::exception_ptr rotation_failure;
    try {
        rotation_.wait(lock, [this] { return !leader_active_; });
        if (failure_) std::rethrow_exception(failure_);
        // The table quota stops user writes. A small successor and cut can
        // still be published to retire existing redo.
        if (end_ >= segment_target_ || (under_pressure && end_ > kSegmentHeaderBytes)) {
            if (segment_ == std::numeric_limits<std::uint64_t>::max()) BadLog(path_, "segment numbers exhausted");
            const auto active = segment_;
            const auto next = active + 1U;
            successor = SegmentPath(directory_, next);
            auto successor_size = preallocate_ && !under_pressure ? segment_target_ : kSegmentHeaderBytes;
            // The maintenance task or exclusive close owns rotation while
            // writers, explicit barriers and slot passes use the old segment.
            rotation_waiting_ = false;
            WakePending();
            lock.unlock();
            barrier_lock.unlock();
            bool preparing_padding = false;
            const auto publish_successor = [&] {
                (void)CleanupAtomicTmpArtifacts(successor, /*exclusively_owned=*/true);
                const auto format = successor_size > kSegmentHeaderBytes ? SegmentFormat::kPadded : SegmentFormat::kGrowing;
                const auto header = SegmentHeader(epoch_, dims_, next, format);
                AtomicWriteStream(successor, [&](const AtomicFileSink& sink) {
                    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_HEADER_ENOSPC_ONCE")) {
                        sink(std::span(header).first(header.size() / 2U));
                        throw BuildErrnoError("write shared durability successor header to", successor, ENOSPC);
                    }
                    sink(header);
                    if (format == SegmentFormat::kPadded) {
                        preparing_padding = true;
#ifdef CHUNKDB_FAILPOINTS
                        if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->BeforeSuccessorPadding();
                        const bool no_space = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_PADDING_ENOSPC_ONCE");
                        const bool quota = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_PADDING_EDQUOT_ONCE");
                        if (no_space || quota) {
                            WriteSegmentPadding(sink, kSegmentHeaderBytes + (successor_size - kSegmentHeaderBytes) / 2U);
                            if (no_space) throw BuildErrnoError("write shared durability successor padding to", successor, ENOSPC);
#ifdef _WIN32
                            throw BuildWin32Error("write shared durability successor padding to", successor, ERROR_DISK_QUOTA_EXCEEDED);
#else
                            throw BuildErrnoError("write shared durability successor padding to", successor, EDQUOT);
#endif
                        }
#endif
                        CrashDuringSegmentPadding(sink, successor_size, "CHUNKDB_FAILPOINT_CRASH_SHARED_SUCCESSOR_PADDING_ONCE");
                        WriteSegmentPadding(sink, successor_size);
                    }
                }, true, true, &successor_published,
                    "CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_BEFORE_DIR_SYNC_FAIL_ONCE", false, [&] {
                        preparing_padding = false;
                        barrier_lock.lock();
                        lock.lock();
                        rotation_waiting_ = true;
#ifdef CHUNKDB_FAILPOINTS
                        if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->RotationWaiting();
#endif
                        rotation_.wait(lock, [this] { return !leader_active_; });
                        if (failure_) std::rethrow_exception(failure_);
                        if (fenced_.load(std::memory_order_acquire)) BadLog(path_, "table is fail-closed during rotation");
                        if (segment_ != active || first_required_ != active)
                            BadLog(path_, "active segment changed during successor preparation");
                        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_BEFORE_SUCCESSOR_ONCE");
                        rename_attempted = true;
                    }, "CHUNKDB_FAILPOINT_CRASH_SHARED_SUCCESSOR_BEFORE_SYNC_ONCE", false,
                    "CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_DIR_SYNC_EIO_ONCE",
                    "CHUNKDB_FAILPOINT_SHARED_SUCCESSOR_TEMP_SYNC_FAIL_ONCE");
            };
            try {
                publish_successor();
            } catch (const std::system_error& error) {
                if (!preparing_padding || !IsDiskSpaceExhausted(error.code())) throw;
                // The private padded file was never published. A small
                // successor can still make retirement possible at low space.
                preparing_padding = false;
                successor_size = kSegmentHeaderBytes;
                publish_successor();
            }
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_SUCCESSOR_SYNCED_ONCE");
            stream_.close();
            if (!stream_.good()) throw BuildErrnoError("close sealed shared durability segment", path_, stream_.error());
            if (opened_size_ > end_) {
                // A sealed segment's physical length remains an exact bound.
                std::filesystem::resize_file(path_, end_);
                SyncFilePath(path_);
            }
            WriteSettledPrefix(directory_, epoch_, {first_required_, settled_end_, settled_revision_, settled_snapshot_, next, end_},
                "CHUNKDB_FAILPOINT_CRASH_SHARED_BEFORE_ROTATION_CUT_ONCE",
                "CHUNKDB_FAILPOINT_CRASH_SHARED_ROTATION_CUT_BEFORE_SYNC_ONCE",
                "CHUNKDB_FAILPOINT_SHARED_ROTATION_CUT_BEFORE_DIR_SYNC_FAIL_ONCE",
                "CHUNKDB_FAILPOINT_SHARED_ROTATION_CUT_DIR_SYNC_EIO_ONCE");
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_ROTATION_CUT_SYNCED_ONCE");
            const auto opened_size = stream_.OpenAt(successor, kSegmentHeaderBytes);
            if (!opened_size) throw BuildWalOpenError(successor, stream_.error());
            if (*opened_size != successor_size) BadLog(successor, "successor length changed during open");
            path_ = std::move(successor);
            segment_ = next;
            end_ = kSegmentHeaderBytes;
            opened_size_ = *opened_size;
            next_notice_ = segment_target_;
            if (timing_) timing_->shared_rotations.fetch_add(1U, std::memory_order_relaxed);
            rotated = true;
        }
    } catch (const std::exception&) {
        rotation_failure = std::current_exception();
        if (!barrier_lock.owns_lock()) barrier_lock.lock();
        if (!lock.owns_lock()) lock.lock();
        if (rename_attempted && !successor_published) {
            // In particular, Windows can report a close error after renaming.
            // Only a confirmed absent name permits further appends to the old segment.
            std::error_code error;
            const auto status = std::filesystem::symlink_status(successor, error);
            successor_published = error ? error != std::errc::no_such_file_or_directory
                                        : status.type() != std::filesystem::file_type::not_found;
        }
        if (successor_published) {
            fenced_.store(true, std::memory_order_release);
            failure_ = rotation_failure;
            pending_ = nullptr;
            pending_end_ = &pending_;
        }
    }
    rotation_waiting_ = false;
    WakePending();
    if (rotation_failure) std::rethrow_exception(rotation_failure);
    return rotated;
}

void SharedDurabilityLog::RetirePrefix(std::uint64_t revision) {
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_RETIREMENT_AFTER_NATIVE_SYNC_ONCE");
    // The active stream can grow during the barrier. Only the prefix ending
    // at its header is covered by the cut regardless of how far it grew.
    PublishSettled(kSegmentHeaderBytes, revision, 0U);
}

void SharedDurabilityLog::Append(
    const ChunkCoord& coord, std::uint64_t boundary, std::span<const std::uint8_t> frame) {
    if (frame.empty()) BadLog(directory_, "missing ordinary WAL frame");
    RequireRecordExtent(directory_, dims_, coord, boundary, frame.size());
    Request request{.coord = coord, .boundary = boundary, .frame = frame};
    Submit(request);
}

void SharedDurabilityLog::Cover(const ChunkCoord& coord) {
    RequireRecordExtent(directory_, dims_, coord, 0U, 0U);
    Request request{.coord = coord, .boundary = 0U, .frame = {}};
    Submit(request);
}

bool SharedDurabilityLog::WriteGroup(Request* first, std::chrono::steady_clock::time_point detached_at) {
    if (kGroupHeaderBytes + kGroupFooterBytes > kMaxSegmentBytes - end_)
        BadLog(path_, "segment size limit exceeded");
    const auto remaining = kMaxSegmentBytes - end_ - kGroupHeaderBytes - kGroupFooterBytes;
    std::uint64_t body_bytes = 0U, writes = 0U, frame_bytes = 0U, queue_wait_ns = 0U;
    for (auto* request = first; request != nullptr; request = request->next) {
        const auto extent = kRecordHeaderBytes + request->frame.size();
        if (extent > remaining - body_bytes) BadLog(path_, "segment size limit exceeded");
        body_bytes += extent;
        if (!request->frame.empty()) {
            ++writes;
            if (timing_) {
                frame_bytes += request->frame.size();
                queue_wait_ns += WalDurabilityTiming::Nanoseconds(request->enqueued_at, detached_at);
            }
        }
    }
    std::array<std::uint8_t, kGroupHeaderBytes> header;
    std::copy(kGroupMagic.begin(), kGroupMagic.end(), header.begin());
    PutLe(std::span(header).subspan(4U, 8U), end_);
    PutLe(std::span(header).subspan(12U, 8U), body_bytes);
    PutLe(std::span(header).last(kChecksumBytes), Crc32(header.data(), 20U));

    auto checksum = std::uint32_t{0};
    const auto append = [&](std::span<const std::uint8_t> bytes) {
        AppendBytes(stream_, path_, bytes);
        checksum = Crc32Extend(checksum, bytes.data(), bytes.size());
    };
    append(header);
    for (auto* request = first; request != nullptr; request = request->next) {
        const auto frame = request->frame;
        const auto record = RecordHeader(request->coord, request->boundary, frame.size());
        request->record_attempted = true;
        append(record);
        if (frame.empty()) continue;
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_TORN_RECORD_ONCE")) {
            append(frame.first(frame.size() / 2U));
            FlushBytes(stream_, path_);
            ExitAbruptly(86);
        }
        append(frame);
    }
    std::array<std::uint8_t, kGroupFooterBytes> footer;
    std::copy(kGroupEndMagic.begin(), kGroupEndMagic.end(), footer.begin());
    PutLe(std::span(footer).subspan(4U, 8U), end_);
    PutLe(std::span(footer).subspan(12U, 4U), checksum);
    PutLe(std::span(footer).last(kChecksumBytes), Crc32(footer.data(), 16U));
    AppendBytes(stream_, path_, footer);
    FlushBytes(stream_, path_);
    const bool measure = timing_ && writes != 0U;
    const auto append_finished = measure ? WalDurabilityTiming::Clock::now() : WalDurabilityTiming::Clock::time_point{};
#ifdef CHUNKDB_FAILPOINTS
    if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->BeforeSync();
    const bool inject_sync_failure = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_LOG_SYNC_FAIL_ONCE");
#endif
    const auto sync_started = measure ? WalDurabilityTiming::Clock::now() : WalDurabilityTiming::Clock::time_point{};
#ifdef CHUNKDB_FAILPOINTS
    SyncFilePath(path_, inject_sync_failure);
#else
    SyncFilePath(path_);
#endif
    if (measure) {
        timing_->RecordSync(sync_started, WalDurabilityTiming::Clock::now());
        timing_->shared_groups.fetch_add(1U, std::memory_order_relaxed);
        timing_->shared_writes.fetch_add(writes, std::memory_order_relaxed);
        timing_->shared_append_ns.fetch_add(WalDurabilityTiming::Nanoseconds(detached_at, append_finished), std::memory_order_relaxed);
        timing_->shared_queue_wait_ns.fetch_add(queue_wait_ns, std::memory_order_relaxed);
        timing_->shared_log_bytes.fetch_add(kGroupHeaderBytes + body_bytes + kGroupFooterBytes, std::memory_order_relaxed);
        timing_->shared_native_frame_bytes.fetch_add(frame_bytes, std::memory_order_relaxed);
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_AFTER_SYNC_ONCE");
    end_ += kGroupHeaderBytes + body_bytes + kGroupFooterBytes;
    if (writes != 0U) {
        synced_writes_.fetch_add(writes, std::memory_order_relaxed);
        syncs_.fetch_add(1U, std::memory_order_relaxed);
    }
    if (end_ < next_notice_) return false;
    next_notice_ = end_ + std::min(segment_target_, kMaxSegmentBytes - end_);
    return true;
}

void SharedDurabilityLog::WakePending() noexcept {
    // Under mutex_. Only one waiter can detach the next list. A failure
    // clears that list and every writer on it must observe the failure.
    if (failure_) groups_[pending_group_].notify_all();
    else if (pending_ && !leader_active_ && !rotation_waiting_) groups_[pending_group_].notify_one();
}

void SharedDurabilityLog::Submit(Request& request) {
    std::unique_lock lock(mutex_);
    auto& group = groups_[pending_group_];
    bool notify_reclamation = false;
    if (!failure_) {
        if (timing_ && !request.frame.empty()) request.enqueued_at = WalDurabilityTiming::Clock::now();
        *pending_end_ = &request;
        pending_end_ = &request.next;
#ifdef CHUNKDB_FAILPOINTS
        if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->Queued();
#endif
    }
    while (!request.committed && !failure_) {
        if (leader_active_ || rotation_waiting_) {
            group.wait(lock, [&] { return request.committed || failure_ || (!leader_active_ && !rotation_waiting_); });
            continue;
        }

        leader_active_ = true;
        auto* first = pending_;
        pending_ = nullptr;
        pending_end_ = &pending_;
        pending_group_ ^= 1U;
        const auto detached_at = timing_ ? WalDurabilityTiming::Clock::now() : WalDurabilityTiming::Clock::time_point{};
        lock.unlock();
        std::exception_ptr failure;
        bool rollback_failed = false;
        try {
            notify_reclamation = WriteGroup(first, detached_at);
        } catch (const std::exception&) {
            failure = std::current_exception();
            fenced_.store(true, std::memory_order_release);
            stream_.close();
            try {
                const ScopedDurabilitySync cleanup(nullptr);
                std::filesystem::resize_file(path_, end_);
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SHARED_LOG_ROLLBACK_BEFORE_SYNC_ONCE");
#ifdef CHUNKDB_FAILPOINTS
                SyncFilePath(path_, ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SHARED_LOG_ROLLBACK_SYNC_FAIL_ONCE"));
#else
                SyncFilePath(path_);
#endif
            } catch (const std::exception&) {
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
        if (rotation_waiting_) rotation_.notify_one();
        WakePending();
        if (first->next) group.notify_all();
    }
    if (request.committed) {
        lock.unlock();
        if (notify_reclamation) request_reclamation_();
        return;
    }
    const auto failure = failure_;
    const bool uncertain = rollback_failed_ && request.record_attempted;
    lock.unlock();
    if (uncertain)
        throw WriteOutcomeUnknownError("shared durability log rollback failed; reopen the fenced table",
            WriteOutcomeUnknownError::Stage::kWalAppendRepair);
    std::rethrow_exception(failure);
}

#ifdef CHUNKDB_FAILPOINTS
void SetSharedDurabilityLogTestHook(SharedDurabilityLogTestHook* hook) noexcept {
    log_test_hook.store(hook, std::memory_order_release);
}
void RunSharedDurabilityReadOnlyCertificateHook() {
    if (auto* hook = log_test_hook.load(std::memory_order_acquire)) hook->BeforeReadOnlyCertificate();
}
#endif

}  // namespace chunkdb
