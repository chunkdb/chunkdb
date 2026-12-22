#include "populated_index_format.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <stdexcept>

#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {
namespace {

// The 2.0 geometry limit is 1,048,576 blocks. The record's former three
// reserved bytes can carry a 21-bit count and a 3-bit version tag.
constexpr unsigned kCountBits = 21U;
constexpr std::uint64_t kCountMask = (1ULL << kCountBits) - 1U;
constexpr std::uint64_t kCountRecordVersion = 2U;

std::uint64_t ReadLe(const std::uint8_t* at, unsigned width) noexcept {
    std::uint64_t value = 0;
    for (unsigned i = 0; i < width; ++i) value |= static_cast<std::uint64_t>(at[i]) << (8U * i);
    return value;
}

void WriteLe(std::vector<std::uint8_t>* out, std::uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i) out->push_back(static_cast<std::uint8_t>(value >> (8U * i)));
}

void RequireDimensions(std::uint8_t dims) {
    if (dims != 2 && dims != 3) throw std::invalid_argument("index dimensions must be 2 or 3");
}

void RequireLargeCoord(const LargeChunkCoord& coord, std::uint8_t dims) {
    RequireDimensions(dims);
    if (dims == 2 && coord.z != 0) throw std::invalid_argument("inactive index z coordinate must be 0");
}

void WriteCoord(std::vector<std::uint8_t>* bytes, const LargeChunkCoord& coord, std::uint8_t dims) {
    WriteLe(bytes, std::bit_cast<std::uint64_t>(coord.x), 8);
    WriteLe(bytes, std::bit_cast<std::uint64_t>(coord.y), 8);
    if (dims == 3) WriteLe(bytes, std::bit_cast<std::uint64_t>(coord.z), 8);
}

LargeChunkCoord ReadCoord(const std::uint8_t* bytes, std::uint8_t dims) noexcept {
    return {std::bit_cast<std::int64_t>(ReadLe(bytes, 8)),
            std::bit_cast<std::int64_t>(ReadLe(bytes + 8, 8)),
            dims == 3 ? std::bit_cast<std::int64_t>(ReadLe(bytes + 16, 8)) : 0};
}

void RequireChecksum(std::span<const std::uint8_t> bytes) {
    if (ReadLe(bytes.data() + bytes.size() - 4U, 4) != Crc32(bytes.data(), bytes.size() - 4U))
        throw std::invalid_argument("index checksum mismatch");
}

void AddChecksum(std::vector<std::uint8_t>* bytes) {
    WriteLe(bytes, Crc32(bytes->data(), bytes->size()), 4);
}

void RequireRecord(const ChunkIndexRecord& record, const Geometry& geometry, const LargeChunkCoord& large_coord) {
    RequireLargeCoord(large_coord, geometry.dims());
    if (record.kind != ChunkIndexKind::kLive && record.kind != ChunkIndexKind::kDeleted &&
        record.kind != ChunkIndexKind::kForget)
        throw std::invalid_argument("unknown index record kind");
    if (geometry.ChunkToLarge(record.coord) != large_coord)
        throw std::invalid_argument("index record belongs to another large chunk");
    if (record.revision == 0 || record.schema_version == 0)
        throw std::invalid_argument("index record revision and schema version must be nonzero");
    if (record.present_blocks && (record.kind != ChunkIndexKind::kLive ||
        *record.present_blocks > kCountMask || *record.present_blocks > geometry.ChunkBlockCount()))
        throw std::invalid_argument("invalid index present-block count");
}

void RequireInventory(const IndexInventoryHeader& header) {
    RequireDimensions(header.dims);
    if (header.generation == 0U || (header.compaction_pending &&
        header.generation == std::numeric_limits<std::uint64_t>::max()))
        throw std::invalid_argument("index inventory generation cannot advance");
    if ((!header.compaction_pending && header.compaction_through != 0) ||
        header.compaction_through > header.retained_deletion_floor)
        throw std::invalid_argument("index inventory compaction bounds are invalid");
}

void RequireInventoryEntry(const IndexInventoryHeader& header, const IndexInventoryEntry& entry) {
    RequireLargeCoord(entry.coord, header.dims);
    const auto header_bytes = 28U + 8U * header.dims;
    const auto record_bytes = 36U + 8U * header.dims;
    const auto whole_log = [&](std::uint64_t bytes) {
        return bytes >= header_bytes && (bytes - header_bytes) % record_bytes == 0U;
    };
    if (!whole_log(entry.committed_bytes))
        throw std::invalid_argument("index inventory committed boundary is not a whole log");
    if (header.compaction_pending) {
        if (!whole_log(entry.replacement_bytes))
            throw std::invalid_argument("index inventory replacement boundary is not a whole log");
        if (std::all_of(entry.replacement_sha256.begin(), entry.replacement_sha256.end(), [](auto byte) { return byte == 0U; }))
            throw std::invalid_argument("index inventory replacement digest is missing");
    } else if (entry.replacement_bytes != 0U ||
        std::any_of(entry.replacement_sha256.begin(), entry.replacement_sha256.end(), [](auto byte) { return byte != 0U; })) {
        throw std::invalid_argument("index inventory has an undecided replacement");
    }
}

void ReadExact(std::istream& input, std::span<std::uint8_t> bytes) {
    input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (!input) throw std::invalid_argument("index inventory is truncated or unreadable");
}

void WriteExact(std::ostream& output, std::span<const std::uint8_t> bytes) {
    output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (!output) throw std::runtime_error("failed to write index inventory");
}

void RequireEnd(std::istream& input) {
    try {
        if (input.get() != std::char_traits<char>::eof())
            throw std::invalid_argument("bytes after index file");
    } catch (const std::ios_base::failure&) {
        if (input.bad() || !input.eof()) throw;
    }
    if (input.bad() || !input.eof()) throw std::invalid_argument("index stream is unreadable");
}

bool HasRecordChecksum(std::span<const std::uint8_t> bytes) noexcept {
    return ReadLe(bytes.data() + bytes.size() - 4U, 4) == Crc32(bytes.data(), bytes.size() - 4U);
}

void AddRecord(CheckedChunkIndexLog* log, const ChunkIndexRecord& record) {
    const auto previous = log->latest.find(record.coord);
    ValidateChunkIndexTransition(record, previous == log->latest.end() ? nullptr : &previous->second);
    if (previous == log->latest.end()) log->latest.emplace(record.coord, record);
    else previous->second = record;
    if (record.kind != ChunkIndexKind::kLive) log->empty_boundaries[record.coord] = record;
}

}  // namespace

void ValidateChunkIndexTransition(const ChunkIndexRecord& record, const ChunkIndexRecord* previous) {
    if (!previous) {
        if (record.kind == ChunkIndexKind::kForget)
            throw std::invalid_argument("index forget record has no deleted predecessor");
        return;
    }
    const auto& old = *previous;
    if (record.revision < old.revision || record.schema_version < old.schema_version)
        throw std::invalid_argument("index record producing identity moves backwards");
    if (record.revision == old.revision) {
        const bool same = record.kind == old.kind;
        const bool collection = old.kind == ChunkIndexKind::kLive && record.kind == ChunkIndexKind::kDeleted;
        const bool forget = old.kind == ChunkIndexKind::kDeleted && record.kind == ChunkIndexKind::kForget;
        // Metadata can become default after a schema change without a write.
        // Legacy live hints did not distinguish metadata-only chunks.
        const bool migrated_empty = collection && old.present_blocks.value_or(0U) == 0U;
        if (record.commit_time_ms != old.commit_time_ms ||
            (record.schema_version != old.schema_version && !migrated_empty) ||
            (same && old.present_blocks && old.present_blocks != record.present_blocks) ||
            (collection && old.present_blocks.value_or(0U) != 0U))
            throw std::invalid_argument("index record conflicts with producing identity");
        if (!same && !collection && !forget)
            throw std::invalid_argument("index record has an invalid equal-version transition");
    } else if (record.kind == ChunkIndexKind::kForget) {
        throw std::invalid_argument("index forget record changes the deleted version");
    }
}

bool IsChunkCountFileName(const std::filesystem::path& path) {
    if (path.extension() != kChunkCountExtension) return false;
    const auto name = path.filename().native();
    return name.size() >= 2U && name[0] == 'C' && name[1] == '_';
}

std::filesystem::path ChunkCountPath(const std::filesystem::path& root, const Geometry& geometry, const ChunkCoord& coord) {
    auto path = ChunkDataPath(root, geometry, coord);
    path.replace_extension(kChunkCountExtension);
    return path;
}

bool ParseChunkCountPath(const std::filesystem::path& relative, const Geometry& geometry, ChunkCoord* out) {
    ChunkCoord coord;
    if (!out || !ParseChunkFileStem(relative.stem().string(), geometry.dims(), &coord) ||
        relative != ChunkCountPath({}, geometry, coord)) return false;
    *out = coord;
    return true;
}

ChunkIndexRecord ReadChunkCountRecord(const std::filesystem::path& path,
    const Geometry& geometry, const StoreId& table_id, const ChunkCoord& coord) {
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("missing or unreadable coordinate count " + path.string());
    return ReadChunkCountRecord(input, geometry, table_id, coord);
}

ChunkIndexRecord ReadChunkCountRecord(std::istream& input,
    const Geometry& geometry, const StoreId& table_id, const ChunkCoord& coord) {
    std::array<std::uint8_t, 60U> buffer{};
    const auto large = geometry.ChunkToLarge(coord);
    const auto header = std::span(buffer).first(28U + 8U * geometry.dims());
    ReadExact(input, header);
    (void)ParseChunkIndexHeader(header, geometry, table_id, large);
    const auto bytes = std::span(buffer).first(36U + 8U * geometry.dims());
    ReadExact(input, bytes);
    const auto record = ParseChunkIndexRecord(bytes, geometry, large);
    RequireEnd(input);
    if (record.coord != coord || !record.present_blocks || record.schema_version > geometry.layout().schema().version)
        throw std::invalid_argument("coordinate count record does not match its chunk");
    return record;
}

std::vector<std::uint8_t> SerializeChunkIndexHeader(const ChunkIndexHeader& header) {
    RequireLargeCoord(header.large_coord, header.dims);
    std::vector<std::uint8_t> bytes;
    bytes.reserve(28U + 8U * header.dims);
    bytes.insert(bytes.end(), {'C', 'K', 'I', 'X'});
    WriteLe(&bytes, 1, 2);
    bytes.push_back(header.dims);
    bytes.push_back(0);
    bytes.insert(bytes.end(), header.table_id.begin(), header.table_id.end());
    WriteCoord(&bytes, header.large_coord, header.dims);
    AddChecksum(&bytes);
    return bytes;
}

ChunkIndexHeader ParseChunkIndexHeader(
    std::span<const std::uint8_t> bytes, const Geometry& geometry,
    const StoreId& table_id, const LargeChunkCoord& large_coord) {
    RequireLargeCoord(large_coord, geometry.dims());
    if (bytes.size() != 28U + 8U * geometry.dims()) throw std::invalid_argument("index header has wrong length");
    if (bytes[0] != 'C' || bytes[1] != 'K' || bytes[2] != 'I' || bytes[3] != 'X')
        throw std::invalid_argument("not a CKIX index");
    if (ReadLe(bytes.data() + 4, 2) != 1) throw std::invalid_argument("unsupported index version");
    if (bytes[6] != geometry.dims() || bytes[7] != 0)
        throw std::invalid_argument("index header dimensions or reserved field are invalid");
    RequireChecksum(bytes);
    if (!std::equal(table_id.begin(), table_id.end(), bytes.begin() + 8))
        throw std::invalid_argument("index belongs to another table");
    const auto stored_large = ReadCoord(bytes.data() + 24, geometry.dims());
    if (stored_large != large_coord) throw std::invalid_argument("index belongs to another large chunk");
    return {table_id, geometry.dims(), stored_large};
}

std::vector<std::uint8_t> SerializeChunkIndexRecord(
    const ChunkIndexRecord& record, const Geometry& geometry, const LargeChunkCoord& large_coord) {
    RequireRecord(record, geometry, large_coord);
    std::vector<std::uint8_t> bytes;
    bytes.reserve(36U + 8U * geometry.dims());
    WriteLe(&bytes, 36U + 8U * geometry.dims(), 4);
    bytes.push_back(static_cast<std::uint8_t>(record.kind));
    WriteLe(&bytes, record.present_blocks ? (kCountRecordVersion << kCountBits) | *record.present_blocks : 0U, 3);
    WriteCoord(&bytes, {record.coord.x, record.coord.y, record.coord.z}, geometry.dims());
    WriteLe(&bytes, record.revision, 8);
    WriteLe(&bytes, record.commit_time_ms, 8);
    WriteLe(&bytes, record.schema_version, 8);
    AddChecksum(&bytes);
    return bytes;
}

ChunkIndexRecord ParseChunkIndexRecord(
    std::span<const std::uint8_t> bytes, const Geometry& geometry, const LargeChunkCoord& large_coord) {
    if (bytes.size() != 36U + 8U * geometry.dims() || ReadLe(bytes.data(), 4) != bytes.size())
        throw std::invalid_argument("index record has wrong length");
    const auto count_field = ReadLe(bytes.data() + 5, 3);
    if (count_field != 0U && (count_field >> kCountBits) != kCountRecordVersion)
        throw std::invalid_argument("index record reserved count field or version is invalid");
    RequireChecksum(bytes);
    const auto coord = ReadCoord(bytes.data() + 8, geometry.dims());
    const auto fields = 8U + 8U * geometry.dims();
    ChunkIndexRecord record{
        .kind = static_cast<ChunkIndexKind>(bytes[4]), .coord = {coord.x, coord.y, coord.z},
        .revision = ReadLe(bytes.data() + fields, 8),
        .commit_time_ms = ReadLe(bytes.data() + fields + 8U, 8),
        .schema_version = ReadLe(bytes.data() + fields + 16U, 8),
    };
    if (count_field != 0U) record.present_blocks = static_cast<std::uint32_t>(count_field & kCountMask);
    RequireRecord(record, geometry, large_coord);
    return record;
}

namespace {
template <bool PointProof>
CheckedChunkIndexLog ReadIndexLog([[maybe_unused]] const ChunkCoord* selected,
    std::istream& input, std::uint64_t file_bytes, const Geometry& geometry,
    const StoreId& table_id, const LargeChunkCoord& large_coord,
    std::optional<std::uint64_t> committed_bytes,
    const std::function<void(const ChunkIndexRecord&)>& counted) {
    const auto header_bytes = static_cast<std::size_t>(28U + 8U * geometry.dims());
    const auto record_bytes = static_cast<std::size_t>(36U + 8U * geometry.dims());
    if (file_bytes < header_bytes) throw std::invalid_argument("index log header is truncated");
    if (committed_bytes && (*committed_bytes < header_bytes ||
        (*committed_bytes - header_bytes) % record_bytes != 0U))
        throw std::invalid_argument("index log committed boundary is not whole");
    if (committed_bytes && file_bytes < *committed_bytes)
        throw std::invalid_argument("index log is shorter than its committed boundary");
    std::array<std::uint8_t, 60> storage{};
    auto header = std::span(storage).first(header_bytes);
    ReadExact(input, header);
    (void)ParseChunkIndexHeader(header, geometry, table_id, large_coord);
    CheckedChunkIndexLog log{.latest = {}, .empty_boundaries = {},
        .valid_bytes = header_bytes, .interrupted_tail = false};
    auto unread = committed_bytes.value_or(file_bytes) - header_bytes;
    const auto record = std::span(storage).first(record_bytes);
    while (unread != 0) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(unread, record_bytes));
        ReadExact(input, record.first(count));
        unread -= count;
        if (count == record_bytes) {
            if (!HasRecordChecksum(record))
                throw std::invalid_argument("index log complete record checksum mismatch");
            const auto parsed = ParseChunkIndexRecord(record, geometry, large_coord);
            if (parsed.schema_version > geometry.layout().schema().version)
                throw std::invalid_argument("index record schema is newer than table schema");
            if constexpr (PointProof) {
                if (parsed.coord != *selected) {
                    log.valid_bytes += record_bytes;
                    continue;
                }
            }
            AddRecord(&log, parsed);
            if (counted && parsed.present_blocks) counted(parsed);
            log.valid_bytes += record_bytes;
            continue;
        }
        // A complete invalid final record may be a previously synced deletion
        // boundary whose artifacts are gone. Never silently discard it.
        // Only a shorter final append prefix can reach this repair decision.
        log.interrupted_tail = true;
    }
    if (committed_bytes) {
        auto suffix = file_bytes - *committed_bytes;
        log.interrupted_tail = suffix != 0U;
        while (suffix != 0U) {
            const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(suffix, storage.size()));
            ReadExact(input, std::span(storage).first(count));
            suffix -= count;
        }
    }
    RequireEnd(input);
    return log;
}
}  // namespace

CheckedChunkIndexLog ReadChunkIndexLog(
    std::istream& input, std::uint64_t file_bytes, const Geometry& geometry,
    const StoreId& table_id, const LargeChunkCoord& large_coord, std::optional<std::uint64_t> committed_bytes,
    const std::function<void(const ChunkIndexRecord&)>& counted) {
    return ReadIndexLog<false>(nullptr, input, file_bytes, geometry, table_id, large_coord, committed_bytes, counted);
}

std::optional<ChunkIndexRecord> ReadChunkIndexEmptyBoundary(std::istream& input, std::uint64_t committed_bytes,
    const Geometry& geometry, const StoreId& table_id, const ChunkCoord& coord, std::optional<std::uint64_t> file_bytes) {
    const auto log = ReadIndexLog<true>(&coord, input, file_bytes.value_or(committed_bytes), geometry, table_id, geometry.ChunkToLarge(coord),
        committed_bytes, {});
    const auto found = log.empty_boundaries.find(coord);
    return found == log.empty_boundaries.end() ? std::nullopt : std::optional(found->second);
}

crypto::Sha256Digest IndexFileDigest(std::istream& input, std::uint64_t file_bytes) {
    if (file_bytes > std::numeric_limits<std::uint64_t>::max() / 8U)
        throw std::invalid_argument("index file exceeds the SHA-256 message length");
    crypto::Sha256 digest;
    std::array<std::uint8_t, 65536> bytes{};
    while (file_bytes != 0U) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(file_bytes, bytes.size()));
        ReadExact(input, std::span(bytes).first(count));
        digest.Update(std::span(bytes).first(count));
        file_bytes -= count;
    }
    RequireEnd(input);
    return digest.Finish();
}

std::uint64_t IndexInventoryFileBytes(const IndexInventoryHeader& header) {
    RequireInventory(header);
    const auto entry_bytes = static_cast<std::uint64_t>(8U * header.dims + 48U);
    if (header.count > (std::numeric_limits<std::uint64_t>::max() - kEmptyIndexInventoryBytes) / entry_bytes)
        throw std::invalid_argument("index inventory length overflows");
    return kEmptyIndexInventoryBytes + header.count * entry_bytes;
}

namespace {
IndexInventoryHeader ParseInventoryHeader(std::span<const std::uint8_t> fixed,
    std::uint64_t file_bytes, const Geometry& geometry, const StoreId& table_id) {
    if (file_bytes < 64U) throw std::invalid_argument("index inventory is truncated");
    if (fixed[0] != 'C' || fixed[1] != 'K' || fixed[2] != 'I' || fixed[3] != 'I')
        throw std::invalid_argument("not a CKII index inventory");
    if (ReadLe(fixed.data() + 4, 2) != 4) throw std::invalid_argument("unsupported index inventory version");
    if (fixed[6] != geometry.dims() || fixed[7] > 1)
        throw std::invalid_argument("index inventory dimensions or flags are invalid");
    if (!std::equal(table_id.begin(), table_id.end(), fixed.begin() + 8))
        throw std::invalid_argument("index inventory belongs to another table");
    RequireChecksum(fixed);
    IndexInventoryHeader header{
        .table_id = table_id, .dims = fixed[6], .compaction_pending = fixed[7] != 0,
        .retained_deletion_floor = ReadLe(fixed.data() + 24, 8),
        .compaction_through = ReadLe(fixed.data() + 32, 8), .count = ReadLe(fixed.data() + 40, 8),
        .generation = ReadLe(fixed.data() + 48, 8),
    };
    if (file_bytes != IndexInventoryFileBytes(header))
        throw std::invalid_argument("index inventory has wrong length");
    return header;
}
}  // namespace

IndexInventoryHeader ReadIndexInventoryHeader(std::istream& input, std::uint64_t file_bytes,
    const Geometry& geometry, const StoreId& table_id) {
    std::array<std::uint8_t, 60> fixed{};
    ReadExact(input, fixed);
    return ParseInventoryHeader(fixed, file_bytes, geometry, table_id);
}

namespace {
// One pass from the start of the inventory: checks the header, every entry,
// the checksum and the end of the file, and hands each entry to `deliver`
// when it is set.
IndexInventoryHeader ReadInventoryPass(
    std::istream& input, std::uint64_t file_bytes, const Geometry& geometry, const StoreId& table_id,
    const std::function<void(const IndexInventoryEntry&)>* deliver) {
    std::array<std::uint8_t, 60> fixed{};
    ReadExact(input, fixed);
    const auto header = ParseInventoryHeader(fixed, file_bytes, geometry, table_id);
    auto crc = Crc32(fixed.data(), fixed.size());
    LargeChunkCoord previous;
    std::array<std::uint8_t, 72> entry{};
    const auto fields = 8U * header.dims;
    const auto active_entry = std::span(entry).first(fields + 48U);
    for (std::uint64_t i = 0; i < header.count; ++i) {
        ReadExact(input, active_entry);
        crc = Crc32Extend(crc, active_entry.data(), active_entry.size());
        const auto coord = ReadCoord(entry.data(), header.dims);
        if (i != 0 && !(previous < coord))
            throw std::invalid_argument("index inventory coordinates must be unique and increasing");
        IndexInventoryEntry parsed{coord, ReadLe(entry.data() + fields, 8), ReadLe(entry.data() + fields + 8U, 8)};
        std::copy_n(entry.begin() + static_cast<std::ptrdiff_t>(fields + 16U), parsed.replacement_sha256.size(),
            parsed.replacement_sha256.begin());
        RequireInventoryEntry(header, parsed);
        if (deliver != nullptr) (*deliver)(parsed);
        previous = coord;
    }
    std::array<std::uint8_t, 4> checksum{};
    ReadExact(input, checksum);
    if (ReadLe(checksum.data(), 4) != crc) throw std::invalid_argument("index inventory checksum mismatch");
    try {
        if (input.get() != std::char_traits<char>::eof())
            throw std::invalid_argument("bytes after index inventory");
    } catch (const std::ios_base::failure&) {
        // A caller may enable failbit exceptions. The deliberate end probe is
        // successful only at clean EOF; every actual stream error propagates.
        if (input.bad() || !input.eof()) throw;
    }
    if (input.bad() || !input.eof()) throw std::invalid_argument("index inventory stream is unreadable");
    return header;
}
}  // namespace

IndexInventoryHeader ReadIndexInventory(
    std::istream& input, std::uint64_t file_bytes, const Geometry& geometry, const StoreId& table_id,
    const std::function<void(const IndexInventoryEntry&)>& candidate) {
    if (!candidate) return ReadInventoryPass(input, file_bytes, geometry, table_id, nullptr);
    // Entries reach `candidate` only once the checksum and the end of the
    // file are checked: a caller acts on them (backup staging links files),
    // and a damaged inventory must not have been acted on in part. Reading
    // the stream twice keeps memory constant for any number of entries.
    const auto start = input.tellg();
    if (start == std::istream::pos_type(std::istream::off_type(-1)))
        throw std::invalid_argument("index inventory stream cannot be read twice");
    const auto checked = ReadInventoryPass(input, file_bytes, geometry, table_id, nullptr);
    input.clear();
    input.seekg(start);
    if (!input) throw std::invalid_argument("index inventory stream cannot be read twice");
    const auto header = ReadInventoryPass(input, file_bytes, geometry, table_id, &candidate);
    if (header.count != checked.count || header.generation != checked.generation)
        throw std::invalid_argument("index inventory changed while it was read");
    return header;
}

void WriteIndexInventory(
    std::ostream& output, const IndexInventoryHeader& header, std::span<const IndexInventoryEntry> entries) {
    (void)IndexInventoryFileBytes(header);
    if (header.count != entries.size()) throw std::invalid_argument("index inventory count differs from entries");
    for (std::size_t i = 0; i < entries.size(); ++i) {
        RequireInventoryEntry(header, entries[i]);
        if (i != 0 && !(entries[i - 1].coord < entries[i].coord))
            throw std::invalid_argument("index inventory coordinates must be unique and increasing");
    }
    std::vector<std::uint8_t> fixed;
    fixed.reserve(60);
    fixed.insert(fixed.end(), {'C', 'K', 'I', 'I'});
    WriteLe(&fixed, 4, 2);
    fixed.push_back(header.dims);
    fixed.push_back(header.compaction_pending ? 1 : 0);
    fixed.insert(fixed.end(), header.table_id.begin(), header.table_id.end());
    WriteLe(&fixed, header.retained_deletion_floor, 8);
    WriteLe(&fixed, header.compaction_through, 8);
    WriteLe(&fixed, header.count, 8);
    WriteLe(&fixed, header.generation, 8);
    AddChecksum(&fixed);
    auto crc = Crc32(fixed);
    WriteExact(output, fixed);
    std::vector<std::uint8_t> entry;
    entry.reserve(72);
    for (const auto& shard : entries) {
        entry.clear();
        WriteCoord(&entry, shard.coord, header.dims);
        WriteLe(&entry, shard.committed_bytes, 8);
        WriteLe(&entry, shard.replacement_bytes, 8);
        entry.insert(entry.end(), shard.replacement_sha256.begin(), shard.replacement_sha256.end());
        crc = Crc32Extend(crc, entry.data(), entry.size());
        WriteExact(output, entry);
    }
    entry.clear();
    WriteLe(&entry, crc, 4);
    WriteExact(output, entry);
}

std::optional<TombstoneCompactionBounds> ComputeTombstoneCompactionBounds(
    std::uint64_t before, std::uint64_t completed_frontier, std::uint64_t old_floor) noexcept {
    if (before == 0) return std::nullopt;
    const auto through = std::min(before - 1U, completed_frontier);
    return TombstoneCompactionBounds{through, std::max(old_floor, through)};
}

bool TombstoneVersionDiscarded(std::uint64_t revision, std::uint64_t through) noexcept {
    return revision != 0 && revision <= through;
}

}  // namespace chunkdb
