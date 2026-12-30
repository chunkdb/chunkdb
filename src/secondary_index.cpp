#include "secondary_index.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <queue>
#include <set>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <utility>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "decimal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/chunk_layout.hpp"
#include "durability_io.hpp"
#include "statement_control.hpp"

namespace chunkdb {
namespace {

constexpr std::array<std::uint8_t, 4> kManifestMagic{'C', 'K', 'X', 'M'};
constexpr std::array<std::uint8_t, 4> kRunMagic{'C', 'K', 'X', 'R'};
constexpr std::array<std::uint8_t, 4> kRunEndMagic{'C', 'K', 'X', 'E'};
constexpr std::uint16_t kFormatVersion = 1U;
constexpr std::size_t kRunHeaderBytes = 68U;
constexpr std::size_t kRunFooterBytes = 44U;
// An entry block holds at most this many entries or about this many bytes.
constexpr std::size_t kBlockEntries = 512U;
constexpr std::size_t kBlockBytes = 64U * 1024U;
constexpr std::uint32_t kSpillBatchEntries = 4096U;
constexpr std::size_t kMaxEntryBytes = 2U + kMaxEncodedIndexKeyBytes + 3U * 8U + 12U;
constexpr std::size_t kMaxBlockBody = kBlockBytes - 1U + kMaxEntryBytes;
constexpr std::string_view kManifestName = "manifest";
constexpr std::string_view kLegacyManifestTemporaryName = "manifest.tmp";
constexpr std::string_view kRunPrefix = "run-";


bool BlockFull(std::size_t entries, std::size_t bytes) noexcept {
    return entries == kBlockEntries || bytes >= kBlockBytes;
}

template <typename Read>
decltype(auto) ReadIndexRun(Read&& read) {
    try {
        return read();
    } catch (const std::system_error&) {
        throw;
    } catch (const std::runtime_error& error) {
        throw IndexRunReadError(error.what());
    }
}

std::uint64_t FixedEntriesPerBlock(std::uint64_t entry_bytes) noexcept {
    return std::min<std::uint64_t>(kBlockEntries, (kBlockBytes + entry_bytes - 1U) / entry_bytes);
}

struct FenceOnFailure {
    bool& failed;
    bool complete = false;
    ~FenceOnFailure() { if (!complete) failed = true; }
};

void PutU8(std::vector<std::uint8_t>& out, std::uint8_t value) { out.push_back(value); }
void PutU16(std::vector<std::uint8_t>& out, std::uint16_t value) {
    for (unsigned i = 0U; i < 2U; ++i) out.push_back(static_cast<std::uint8_t>(value >> (8U * i)));
}
void PutU32(std::vector<std::uint8_t>& out, std::uint32_t value) {
    for (unsigned i = 0U; i < 4U; ++i) out.push_back(static_cast<std::uint8_t>(value >> (8U * i)));
}
void PutU64(std::vector<std::uint8_t>& out, std::uint64_t value) {
    for (unsigned i = 0U; i < 8U; ++i) out.push_back(static_cast<std::uint8_t>(value >> (8U * i)));
}
void PutCoord(std::vector<std::uint8_t>& out, const ChunkCoord& coord, std::uint8_t dims) {
    PutU64(out, static_cast<std::uint64_t>(coord.x));
    PutU64(out, static_cast<std::uint64_t>(coord.y));
    if (dims == 3U) PutU64(out, static_cast<std::uint64_t>(coord.z));
}

// Reads little-endian fields from bytes it does not own, refusing to read
// past them.
class Reader {
  public:
    Reader(std::span<const std::uint8_t> bytes, const char* what) : bytes_(bytes), what_(what) {}
    [[nodiscard]] std::uint64_t Unsigned(std::size_t width) {
        Need(width);
        std::uint64_t value = 0U;
        for (std::size_t i = 0U; i < width; ++i) value |= static_cast<std::uint64_t>(bytes_[at_ + i]) << (8U * i);
        at_ += width;
        return value;
    }
    [[nodiscard]] std::uint8_t U8() { return static_cast<std::uint8_t>(Unsigned(1U)); }
    [[nodiscard]] std::uint16_t U16() { return static_cast<std::uint16_t>(Unsigned(2U)); }
    [[nodiscard]] std::uint32_t U32() { return static_cast<std::uint32_t>(Unsigned(4U)); }
    [[nodiscard]] std::uint64_t U64() { return Unsigned(8U); }
    [[nodiscard]] std::span<const std::uint8_t> Bytes(std::size_t count) {
        Need(count);
        const auto span = bytes_.subspan(at_, count);
        at_ += count;
        return span;
    }
    [[nodiscard]] ChunkCoord Coord(std::uint8_t dims) {
        ChunkCoord coord;
        coord.x = static_cast<std::int64_t>(U64());
        coord.y = static_cast<std::int64_t>(U64());
        if (dims == 3U) coord.z = static_cast<std::int64_t>(U64());
        return coord;
    }
    [[nodiscard]] std::size_t offset() const noexcept { return at_; }
    [[nodiscard]] bool done() const noexcept { return at_ == bytes_.size(); }

  private:
    void Need(std::size_t count) const {
        if (count > bytes_.size() - at_) throw std::runtime_error(std::string(what_) + " is truncated");
    }
    std::span<const std::uint8_t> bytes_;
    std::size_t at_ = 0U;
    const char* what_;
};

void RequireCrc(std::span<const std::uint8_t> covered, std::uint32_t expected, const char* what) {
    if (Crc32(covered.data(), covered.size()) != expected) throw std::runtime_error(std::string(what) + " checksum mismatch");
}

std::vector<std::uint8_t> ReadRange(SharedFileInput& input, std::uint64_t offset, std::uint64_t count, const char* what) {
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(count));
    input.Reposition(offset);
    if (input.ReadSome(bytes) != bytes.size())
        throw std::runtime_error(std::string(what) + " is truncated");
    return bytes;
}

void PutEntry(std::vector<std::uint8_t>& out, const IndexEntry& entry, std::uint8_t dims) {
    PutU16(out, static_cast<std::uint16_t>(entry.key.size()));
    out.insert(out.end(), entry.key.begin(), entry.key.end());
    PutCoord(out, entry.coord, dims);
    PutU32(out, entry.block);
    PutU64(out, entry.removed);
}

IndexEntry ReadEntry(Reader& reader, std::uint8_t dims) {
    IndexEntry entry;
    const auto length = reader.U16();
    if (length > kMaxEncodedIndexKeyBytes) throw std::runtime_error("index run entry key is too long");
    const auto key = reader.Bytes(length);
    entry.key.assign(key.begin(), key.end());
    entry.coord = reader.Coord(dims);
    entry.block = reader.U32();
    entry.removed = reader.U64();
    return entry;
}

// Digest the same open file that supplies the header and entries.
crypto::Sha256Digest FileDigest(std::istream& input, std::uint64_t* bytes, void (*check_cancelled)()) {
    input.clear();
    input.seekg(0, std::ios::beg);
    if (!input) throw std::runtime_error("index run cannot be read for its digest");
    crypto::Sha256 digest;
    std::array<char, 64U * 1024U> buffer{};
    *bytes = 0U;
    while (input.read(buffer.data(), static_cast<std::streamsize>(buffer.size())) || input.gcount() > 0) {
        if (check_cancelled) check_cancelled();
        const auto count = static_cast<std::size_t>(input.gcount());
        digest.Update(std::span(reinterpret_cast<const std::uint8_t*>(buffer.data()), count));
        *bytes += count;
    }
    if (input.bad() || !input.eof()) throw std::runtime_error("index run cannot be read for its digest");
    return digest.Finish();
}

// The header, chunk table and footer of one run, checked against what the
// manifest says of it; entries are read block by block.
class RunReader {
  public:
    RunReader(const std::filesystem::path& path, const IndexIdentity& identity, std::uint64_t generation,
        std::uint64_t expected_bytes, SharedFileInput* pinned = nullptr)
        : input_(pinned == nullptr ? owned_input_.emplace(path) : *pinned), dims_(identity.dims), prefix_(identity.prefix) {
        if (!input_.is_open()) throw std::runtime_error("index run is missing: " + path.filename().string());
        const auto size = input_.Size();
        if (size != expected_bytes) throw std::runtime_error("index run has another size than its manifest lists");
        if (size < kRunHeaderBytes + kRunFooterBytes) throw std::runtime_error("index run is truncated");
        const auto header = ReadRange(input_, 0U, kRunHeaderBytes, "index run header");
        Reader head(header, "index run header");
        const auto magic = head.Bytes(4U);
        if (!std::equal(magic.begin(), magic.end(), kRunMagic.begin()) || head.U16() != kFormatVersion || head.U16() != 0U)
            throw std::runtime_error("index run has an unknown header");
        StoreId epoch{};
        const auto epoch_bytes = head.Bytes(epoch.size());
        std::copy(epoch_bytes.begin(), epoch_bytes.end(), epoch.begin());
        const auto dims = head.U8();
        if (head.U8() != 0U || head.U16() != 0U) throw std::runtime_error("index run has reserved bits set");
        const auto index_id = head.U32();
        const auto column_id = head.U32();
        const auto prefix = head.U32();
        (void)head.U64();
        const auto run_generation = head.U64();
        chunk_count_ = head.U64();
        const auto header_crc_at = head.offset();
        RequireCrc(std::span(header).first(header_crc_at), head.U32(), "index run header");
        if (epoch != identity.epoch || dims != identity.dims || index_id != identity.index_id ||
            column_id != identity.column_id || prefix != identity.prefix || run_generation != generation)
            throw std::runtime_error("index run belongs to another index or generation");

        const auto footer = ReadRange(input_, size - kRunFooterBytes, kRunFooterBytes, "index run footer");
        Reader foot(footer, "index run footer");
        chunks_at_ = foot.U64();
        blocks_at_ = foot.U64();
        block_index_at_ = foot.U64();
        entry_count_ = foot.U64();
        block_count_ = foot.U32();
        const auto end = foot.Bytes(4U);
        const auto footer_crc_at = foot.offset();
        RequireCrc(std::span(footer).first(footer_crc_at), foot.U32(), "index run footer");
        if (!std::equal(end.begin(), end.end(), kRunEndMagic.begin()) || chunks_at_ != kRunHeaderBytes ||
            chunks_at_ > blocks_at_ || blocks_at_ > block_index_at_ || block_index_at_ > size - kRunFooterBytes)
            throw std::runtime_error("index run has inconsistent section offsets");

        const auto span = blocks_at_ - chunks_at_;
        if (span < 4U || (span - 4U) % row_bytes() != 0U || (span - 4U) / row_bytes() != chunk_count_)
            throw std::runtime_error("index run chunk table length disagrees with its row count");
        block_index_end_ = size - kRunFooterBytes;
    }

    void ForEachChunk(const std::function<void(const IndexRunChunk&)>& visit, void (*check_cancelled)() = nullptr) {
        std::optional<ChunkCoord> previous;
        std::uint32_t checksum = 0U;
        std::uint64_t at = chunks_at_;
        while (at < blocks_at_ - 4U) {
            if (check_cancelled) check_cancelled();
            const auto count = std::min(blocks_at_ - 4U - at, kBlockBytes / row_bytes() * row_bytes());
            const auto table = ReadRange(input_, at, count, "index run chunk table");
            checksum = Crc32Extend(checksum, table.data(), table.size());
            Reader rows(table, "index run chunk table");
            while (!rows.done()) {
                const IndexRunChunk chunk{.coord = rows.Coord(dims_), .revision = rows.U64(), .entries = rows.U32()};
                if (previous && !(*previous < chunk.coord))
                    throw std::runtime_error("index run chunk table is out of order");
                previous = chunk.coord;
                visit(chunk);
            }
            at += count;
        }
        const auto bytes = ReadRange(input_, at, 4U, "index run chunk table checksum");
        Reader crc(bytes, "index run chunk table checksum");
        if (checksum != crc.U32()) throw std::runtime_error("index run chunk table checksum mismatch");
    }

    [[nodiscard]] std::uint64_t entry_count() const noexcept { return entry_count_; }
    // Rows in a run produced by this process can also be searched without
    // loading its whole chunk table before the WAL decision.
    [[nodiscard]] bool Covers(const ChunkCoord& coord, std::uint64_t* revision) {
        std::uint64_t first = 0U;
        auto last = chunk_count_;
        while (first < last) {
            const auto middle = first + (last - first) / 2U;
            const auto bytes = ReadRange(input_, chunks_at_ + middle * row_bytes(), row_bytes(), "index run chunk row");
            Reader row(bytes, "index run chunk row");
            const auto found = row.Coord(dims_);
            if (found == coord) {
                *revision = row.U64();
                return true;
            }
            if (found < coord) first = middle + 1U;
            else last = middle;
        }
        return false;
    }
    [[nodiscard]] bool MatchesDigest(const IndexRunRef& ref, void (*check_cancelled)() = nullptr) {
        if (prefix_ != 0U) return MatchesPrefixDigest(ref, check_cancelled);
        std::uint64_t bytes = 0U;
        return FileDigest(input_, &bytes, check_cancelled) == ref.sha256 && bytes == ref.bytes;
    }

    // Full blocks of fixed-width keys have one stride. Seek on the first
    // key in the data block itself so every separator used has a checksum.
    template <typename Before>
    void SeekFixed(std::size_t key_bytes, const Before& before) {
        fixed_entry_bytes_ = 2U + key_bytes + row_bytes();
        fixed_entries_per_block_ = FixedEntriesPerBlock(fixed_entry_bytes_);
        const auto blocks = entry_count_ == 0U ? 0U : 1U + (entry_count_ - 1U) / fixed_entries_per_block_;
        const auto data_bytes = block_index_at_ - blocks_at_;
        if (blocks != block_count_ || blocks * 12U > data_bytes ||
            entry_count_ > (data_bytes - blocks * 12U) / fixed_entry_bytes_ ||
            entry_count_ * fixed_entry_bytes_ + blocks * 12U != data_bytes)
            throw std::runtime_error("fixed-width index run has inconsistent block extents");

        const auto stride = 12U + fixed_entry_bytes_ * fixed_entries_per_block_;
        std::uint32_t first = 0U;
        auto end = block_count_;
        while (first < end) {
            const auto middle = first + (end - first) / 2U;
            offset_ = blocks_at_ + middle * stride;
            blocks_read_ = middle;
            const auto [block, count] = ReadDataBlock();
            (void)count;
            Reader body(std::span<const std::uint8_t>(block).subspan(8U, block.size() - 12U), "index run block");
            const auto entry = ReadEntry(body, dims_);
            RequireKey(entry);
            if (before(entry)) first = middle + 1U;
            else end = middle;
        }
        blocks_read_ = first == 0U ? 0U : first - 1U;
        seen_ = blocks_read_ * fixed_entries_per_block_;
        offset_ = blocks_at_ + blocks_read_ * stride;
        pending_.clear();
        next_ = 0U;
    }

    // The next entry, or false after the last; checks each block's checksum
    // and the entry count.
    [[nodiscard]] bool Next(IndexEntry* entry) {
        if (next_ == pending_.size()) {
            if (offset_ == 0U) offset_ = blocks_at_;
            if (offset_ == block_index_at_) {
                if (seen_ != entry_count_ || blocks_read_ != block_count_)
                    throw std::runtime_error("index run holds another number of entries than its footer says");
                return false;
            }
            LoadBlock();
        }
        *entry = std::move(pending_[next_++]);
        ++seen_;
        return true;
    }

    // Each block of the block index names an entry block and its first entry.
    void CheckBlockIndex(void (*check_cancelled)() = nullptr) {
        std::uint64_t at = block_index_at_;
        std::uint32_t checksum = 0U;
        const auto take = [&](std::uint64_t size) {
            if (size > block_index_end_ - at)
                throw std::runtime_error("index run block index is truncated");
            auto bytes = ReadRange(input_, at, size, "index run block index");
            at += size;
            checksum = Crc32Extend(checksum, bytes.data(), bytes.size());
            return bytes;
        };
        const auto header = take(4U);
        Reader index_header(header, "index run block index");
        if (index_header.U32() != block_count_) throw std::runtime_error("index run block index has another number of blocks");
        std::uint64_t block_at = blocks_at_;
        for (std::uint32_t i = 0U; i < block_count_; ++i) {
            if (check_cancelled) check_cancelled();
            const auto head = take(14U);
            Reader index(head, "index run block index");
            if (index.U64() != block_at || index.U32() != 0U)
                throw std::runtime_error("index run block index does not match its blocks");
            const auto key = index.U16();
            if (key > kMaxEncodedIndexKeyBytes) throw std::runtime_error("index run block index key is too long");
            const auto [entries, body] = BlockSize(block_at);
            (void)entries;
            const auto first = take(key + row_bytes());
            const std::size_t first_bytes = 2U + first.size();
            if (first_bytes > body) throw std::runtime_error("index run first entry is truncated");
            const auto actual = ReadRange(input_, block_at + 8U, first_bytes, "index run first entry");
            if (!std::equal(actual.begin(), actual.begin() + 2, head.end() - 2) ||
                !std::equal(first.begin(), first.end(), actual.begin() + 2))
                throw std::runtime_error("index run block index names another first entry");
            block_at += 8U + body + 4U;
        }
        if (block_at != block_index_at_) throw std::runtime_error("index run block index does not cover its blocks");
        if (block_index_end_ - at != 4U) throw std::runtime_error("index run block index has another size");
        const auto bytes = ReadRange(input_, at, 4U, "index run block index checksum");
        Reader crc(bytes, "index run block index checksum");
        if (checksum != crc.U32()) throw std::runtime_error("index run block index checksum mismatch");
    }

  private:
    [[nodiscard]] std::uint64_t row_bytes() const noexcept { return dims_ * 8U + 12U; }

    [[nodiscard]] bool MatchesPrefixDigest(const IndexRunRef& ref, void (*check_cancelled)()) {
        crypto::Sha256 digest;
        const auto hash_range = [&](std::uint64_t at, std::uint64_t end) {
            for (; at < end;) {
                if (check_cancelled) check_cancelled();
                const auto bytes = std::min<std::uint64_t>(kBlockBytes, end - at);
                digest.Update(ReadRange(input_, at, bytes, "index run digest"));
                at += bytes;
            }
        };
        hash_range(0U, blocks_at_);
        const auto entry_bytes = 2U + IndexPrefixKeyBytes(prefix_) + row_bytes();
        const auto per_block = FixedEntriesPerBlock(entry_bytes);
        std::uint64_t remaining = entry_count_;
        std::uint64_t at = blocks_at_;
        for (std::uint32_t i = 0U; i < block_count_; ++i) {
            if (check_cancelled) check_cancelled();
            const auto [count, body] = BlockSize(at);
            if (count != std::min(per_block, remaining) || body != count * entry_bytes)
                throw std::runtime_error("prefix index data block has another size");
            const auto bytes = ReadCheckedDataBlock(at, body);
            Reader entries(std::span<const std::uint8_t>(bytes).subspan(8U, body), "prefix index data block");
            for (std::uint32_t entry = 0U; entry < count; ++entry) {
                const auto key = entries.Bytes(entries.U16());
                if (!IsPrefixIndexKey(key, prefix_)) throw std::runtime_error("index run entry has an invalid prefix key");
                (void)entries.Bytes(row_bytes());
            }
            digest.Update(bytes);
            at += bytes.size();
            remaining -= count;
        }
        if (at != block_index_at_ || remaining != 0U)
            throw std::runtime_error("prefix index run has inconsistent block extents");
        hash_range(at, ref.bytes);
        return digest.Finish() == ref.sha256 && input_.Size() == ref.bytes;
    }

    [[nodiscard]] std::vector<std::uint8_t> ReadCheckedDataBlock(std::uint64_t at, std::size_t body) {
        const std::size_t payload_end = 8U + body;
        auto block = ReadRange(input_, at, payload_end + 4U, "index run block");
        Reader crc{std::span<const std::uint8_t>(block).subspan(payload_end), "index run block"};
        RequireCrc(std::span(block).first(payload_end), crc.U32(), "index run block");
        return block;
    }

    [[nodiscard]] std::pair<std::vector<std::uint8_t>, std::uint32_t> ReadDataBlock() {
        const auto [count, body] = BlockSize(offset_);
        if (fixed_entry_bytes_ != 0U) {
            if (blocks_read_ >= block_count_) throw std::runtime_error("fixed-width index has an unexpected data block");
            const auto expected = std::min(fixed_entries_per_block_, entry_count_ - blocks_read_ * fixed_entries_per_block_);
            if (count != expected || body != count * fixed_entry_bytes_)
                throw std::runtime_error("fixed-width index data block has another size");
        }
        return {ReadCheckedDataBlock(offset_, body), count};
    }

    void RequireKey(const IndexEntry& entry) const {
        if (fixed_entry_bytes_ != 0U && 2U + entry.key.size() + row_bytes() != fixed_entry_bytes_)
            throw std::runtime_error("fixed-width index entry has another width");
        if (prefix_ != 0U && !IsPrefixIndexKey(entry.key, prefix_))
            throw std::runtime_error("index run entry has an invalid prefix key");
    }

    void LoadBlock() {
        const auto [block, count] = ReadDataBlock();
        Reader reader{std::span<const std::uint8_t>(block).subspan(8U, block.size() - 12U), "index run block"};
        pending_.clear();
        for (std::uint32_t i = 0U; i < count; ++i) {
            auto entry = ReadEntry(reader, dims_);
            RequireKey(entry);
            pending_.push_back(std::move(entry));
        }
        if (!reader.done()) throw std::runtime_error("index run block has trailing bytes");
        next_ = 0U;
        offset_ += block.size();
        ++blocks_read_;
    }

    [[nodiscard]] std::pair<std::uint32_t, std::size_t> BlockSize(std::uint64_t at) {
        if (at > block_index_at_ || block_index_at_ - at < 12U)
            throw std::runtime_error("index run block is truncated");
        const auto head = ReadRange(input_, at, 8U, "index run block");
        Reader sizes(head, "index run block");
        const auto entries = sizes.U32();
        const auto body = sizes.U32();
        if (entries == 0U || entries > kBlockEntries || body > kMaxBlockBody ||
            body > block_index_at_ - at - 12U || body < entries * (2U + row_bytes()))
            throw std::runtime_error("index run block size or entry count is invalid");
        return {entries, body};
    }

    std::optional<SharedFileInput> owned_input_{};
    SharedFileInput& input_;
    std::uint8_t dims_;
    std::uint32_t prefix_ = 0U;
    std::uint64_t chunk_count_ = 0U;
    std::uint64_t chunks_at_ = 0U;
    std::uint64_t blocks_at_ = 0U;
    std::uint64_t block_index_at_ = 0U;
    std::uint64_t entry_count_ = 0U;
    std::uint32_t block_count_ = 0U;
    std::uint64_t block_index_end_ = 0U;
    std::uint64_t offset_ = 0U;
    std::vector<IndexEntry> pending_;
    std::size_t next_ = 0U;
    std::uint64_t seen_ = 0U;
    std::uint32_t blocks_read_ = 0U;
    std::uint64_t fixed_entry_bytes_ = 0U;
    std::uint64_t fixed_entries_per_block_ = 0U;
};

// The largest manifest: its fixed fields, kMaxIndexRuns runs and the CRC.
constexpr std::uint64_t kMaxManifestBytes = 60U + kMaxIndexRuns * 48U + 4U;

bool RunGeneration(const std::string& name, std::uint64_t* generation) {
    if (!name.starts_with(kRunPrefix)) return false;
    const auto suffix = std::string_view(name).substr(kRunPrefix.size());
    // RunPath emits positive decimal generations without leading zeroes.
    if (suffix.starts_with('0')) return false;
    const auto value = ParseDecimal<std::uint64_t>(suffix);
    if (!value) return false;
    *generation = *value;
    return true;
}

bool RemovePublicationTemporary(const std::filesystem::path& path, const std::string& name) {
    // The sole index writer owns current and legacy manifest temps and run temps.
    if (name != kLegacyManifestTemporaryName && !name.starts_with("manifest.tmp.")) {
        const auto suffix = name.find(".tmp.", kRunPrefix.size());
        std::uint64_t generation = 0U;
        if (suffix == std::string::npos || !RunGeneration(name.substr(0U, suffix), &generation)) return false;
    }
    std::filesystem::remove(path);
    return true;
}

}  // namespace

void RequireIndexableColumn(const Column& column, std::uint32_t prefix) {
    switch (column.type.kind) {
        case ColumnKind::kText:
        case ColumnKind::kBytes:
            if (prefix > kMaxIndexKeyBytes)
                throw std::invalid_argument("PREFIX must be between 1 and " + std::to_string(kMaxIndexKeyBytes));
            if (prefix == 0U && column.type.size > kMaxIndexKeyBytes)
                throw std::invalid_argument("column " + column.name + " holds values of up to " +
                    std::to_string(column.type.size) + " bytes; index it with PREFIX n, n at most " +
                    std::to_string(kMaxIndexKeyBytes));
            return;
        case ColumnKind::kBits:
            if ((column.type.size + 7U) / 8U > kMaxIndexKeyBytes)
                throw std::invalid_argument("column " + column.name + " is wider than " +
                    std::to_string(kMaxIndexKeyBytes * 8U) + " bits and cannot be indexed");
            [[fallthrough]];
        default:
            if (prefix != 0U) throw std::invalid_argument("PREFIX applies only to text and bytes columns");
            return;
    }
}

namespace {
int CompareIndexKeys(const IndexKey& first, const IndexKey& second) noexcept {
    const auto common = std::min(first.size(), second.size());
    // Keep the byte count bounded for GCC's optimized sort.
    for (std::size_t offset = 0U; offset < common;) {
        const auto count = std::min(common - offset, kMaxEncodedIndexKeyBytes);
        const auto order = std::memcmp(first.data() + offset, second.data() + offset, count);
        if (order != 0) return order;
        offset += count;
    }
    return first.size() < second.size() ? -1 : first.size() == second.size() ? 0 : 1;
}
}  // namespace

bool IndexKeyLess(const IndexKey& first, const IndexKey& second) noexcept {
    return CompareIndexKeys(first, second) < 0;
}

bool IndexEntryLess(const IndexEntry& first, const IndexEntry& second) noexcept {
    const auto order = CompareIndexKeys(first.key, second.key);
    if (order != 0) return order < 0;
    if (!(first.coord == second.coord)) return first.coord < second.coord;
    return first.block < second.block;
}

bool AppendFixedIndexKey(const Column& column, const std::uint8_t* value, std::vector<std::uint8_t>* key) {
    const auto width = column.type.size;
    const auto bytes = (width + 7U) / 8U;
    const auto raw = [&] {
        std::uint64_t bits = 0U;
        for (std::uint32_t i = 0U; i < bytes && i < 8U; ++i) bits |= static_cast<std::uint64_t>(value[i]) << (8U * i);
        return bits;
    };
    const auto big_endian = [&](std::uint64_t bits, std::uint32_t count) {
        for (std::uint32_t i = count; i-- > 0U;) key->push_back(static_cast<std::uint8_t>(bits >> (8U * i)));
    };
    switch (column.type.kind) {
        case ColumnKind::kUnsigned:
            big_endian(raw(), bytes);
            return true;
        case ColumnKind::kSigned:
            // Flipping the sign bit of the field orders two's complement values.
            big_endian(raw() ^ (std::uint64_t{1} << (width - 1U)), bytes);
            return true;
        case ColumnKind::kBool:
            key->push_back(static_cast<std::uint8_t>(value[0] & 1U));
            return true;
        case ColumnKind::kFloat32: {
            auto bits = static_cast<std::uint32_t>(raw());
            if ((bits & 0x7F800000U) == 0x7F800000U && (bits & 0x007FFFFFU) != 0U) return false;
            if (bits == 0x80000000U) bits = 0U;
            bits = (bits & 0x80000000U) != 0U ? ~bits : (bits | 0x80000000U);
            big_endian(bits, 4U);
            return true;
        }
        case ColumnKind::kFloat64: {
            auto bits = raw();
            constexpr std::uint64_t sign = std::uint64_t{1} << 63U;
            constexpr std::uint64_t exponent = UINT64_C(0x7FF0000000000000);
            if ((bits & exponent) == exponent && (bits & ~(sign | exponent)) != 0U) return false;
            if (bits == sign) bits = 0U;
            bits = (bits & sign) != 0U ? ~bits : (bits | sign);
            big_endian(bits, 8U);
            return true;
        }
        case ColumnKind::kBits:
            key->insert(key->end(), value, value + bytes);
            return true;
        case ColumnKind::kText:
        case ColumnKind::kBytes:
            break;
    }
    throw std::logic_error("a text or bytes value has no fixed-width key");
}

void AppendVarIndexKey(std::span<const std::uint8_t> value, std::uint32_t prefix, std::vector<std::uint8_t>* key) {
    const auto count = prefix != 0U ? std::min<std::size_t>(prefix, value.size()) : value.size();
    const auto end = prefix != 0U ? key->size() + IndexPrefixKeyBytes(prefix) : 0U;
    if (end != 0U) key->reserve(end);
    for (std::size_t i = 0U; i < count; ++i) {
        key->push_back(value[i]);
        if (value[i] == 0U) key->push_back(0xFFU);
    }
    key->push_back(0U);
    key->push_back(0U);
    if (end != 0U) key->resize(end, 0U);
}

bool IsPrefixIndexKey(std::span<const std::uint8_t> key, std::uint32_t prefix) noexcept {
    if (key.size() != IndexPrefixKeyBytes(prefix)) return false;
    std::size_t at = 0U;
    for (std::uint32_t count = 0U; count <= prefix && at + 1U < key.size(); ++count) {
        if (key[at++] != 0U) continue;
        if (key[at] == 0U) return std::all_of(key.begin() + static_cast<std::ptrdiff_t>(at), key.end(),
            [](std::uint8_t byte) { return byte == 0U; });
        if (key[at++] != 0xFFU) return false;
    }
    return false;
}

ColumnValue IndexKeyValue(const Column& column, std::span<const std::uint8_t> key) {
    if (!IsFixedWidth(column.type.kind)) {
        std::vector<std::uint8_t> value;
        for (std::size_t at = 0U; at < key.size(); ++at) {
            value.push_back(key[at]);
            // 0x00 0xFF is a zero byte. Any other 0x00 ends the value.
            if (key[at] != 0U || (at + 1U < key.size() && key[++at] == 0xFFU)) continue;
            value.pop_back();
            break;
        }
        if (column.type.kind == ColumnKind::kBytes) return BytesValue{.bytes = std::move(value)};
        return std::string(value.begin(), value.end());
    }
    // The inverse of AppendFixedIndexKey, which stores numbers high byte first.
    if (column.type.kind == ColumnKind::kBits) return DecodeColumnValue(column, key.data());
    std::uint64_t bits = 0U;
    for (const auto byte : key) bits = (bits << 8U) | byte;
    if (column.type.kind == ColumnKind::kSigned) {
        bits ^= std::uint64_t{1} << (column.type.size - 1U);
    } else if (column.type.kind == ColumnKind::kFloat32 || column.type.kind == ColumnKind::kFloat64) {
        const auto sign = std::uint64_t{1} << (8U * key.size() - 1U);
        bits = (bits & sign) != 0U ? bits & ~sign : ~bits;
    }
    std::array<std::uint8_t, 8> raw{};
    for (std::size_t i = 0U; i < raw.size(); ++i) raw[i] = static_cast<std::uint8_t>(bits >> (8U * i));
    return DecodeColumnValue(column, raw.data());
}

namespace {

void VisitFixedIndexEntries(const ChunkLayout& layout, std::size_t column_index, const ChunkCoord& coord,
    std::span<const std::uint8_t> presence, std::span<const std::uint8_t> payload,
    const std::function<void(IndexEntry&&)>& visit) {
    if (presence.empty()) return;
    const auto& column = layout.schema().columns.at(column_index);
    const auto* fixed = layout.FixedColumnAt(column_index);
    if (fixed == nullptr) throw std::logic_error("fixed index entries require a fixed-width column");
    const auto width = (fixed->width + 7U) / 8U;
    std::array<std::uint8_t, kMaxIndexKeyBytes> value{};
    if (width > value.size()) throw std::invalid_argument("fixed index key is too wide");
    for (std::size_t block = 0U; block < layout.block_count(); ++block) {
        if (!BlockPresent(presence, block)) continue;
        if (fixed->validity != ChunkLayout::kNoValidity &&
            ((payload[fixed->validity + block / 8U] >> (block % 8U)) & 1U) == 0U)
            continue;
        std::fill_n(value.begin(), width, std::uint8_t{0});
        ReadValueBits(payload.data(), fixed->values * 8U + block * fixed->width, value.data(), fixed->width);
        IndexEntry entry{.coord = coord, .block = static_cast<std::uint32_t>(block)};
        entry.key.reserve(width);
        if (AppendFixedIndexKey(column, value.data(), &entry.key)) visit(std::move(entry));
    }
}

template <typename Visit>
void VisitVarIndexValues(const ChunkLayout& layout, const Column& column, std::span<const std::uint8_t> presence,
    const ChunkVars& vars, const Visit& visit, std::uint32_t first = 0U,
    std::uint32_t last = std::numeric_limits<std::uint32_t>::max()) {
    if (presence.empty()) return;
    last = std::min(last, static_cast<std::uint32_t>(layout.block_count()));
    auto at = vars.lower_bound({.column_id = column.id, .block_index = first});
    // Stop at the next column. Pull values in block order without copying the VARS entries.
    const auto next = [&]() -> std::optional<ChunkVars::Entry> {
        if (at == vars.end()) return std::nullopt;
        const auto value = *at;
        if (value.key.column_id != column.id || value.key.block_index >= last) return std::nullopt;
        ++at;
        return value;
    };
    auto value = next();
    if (column.nullable) {
        for (; value; value = next()) {
            const auto block = value->key.block_index;
            if (BlockPresent(presence, block)) visit(block, value->value);
        }
        return;
    }
    for (std::uint32_t block = first; block < last; ++block) {
        std::span<const std::uint8_t> bytes;
        if (value && value->key.block_index == block) {
            bytes = value->value;
            value = next();
        }
        if (BlockPresent(presence, block)) visit(block, bytes);
    }
}

template <typename Visit>
void VisitVarIndexEntries(const ChunkLayout& layout, const Column& column, std::uint32_t prefix,
    const ChunkCoord& coord, std::span<const std::uint8_t> presence, const ChunkVars& vars, const Visit& visit,
    std::uint32_t first = 0U, std::uint32_t last = std::numeric_limits<std::uint32_t>::max()) {
    VisitVarIndexValues(layout, column, presence, vars,
        [&](std::uint32_t block, std::span<const std::uint8_t> bytes) {
            IndexEntry entry{.coord = coord, .block = block};
            AppendVarIndexKey(bytes, prefix, &entry.key);
            visit(std::move(entry));
        }, first, last);
}

void VisitIndexEntries(const ChunkLayout& layout, std::size_t column_index, std::uint32_t prefix,
    const ChunkCoord& coord, std::span<const std::uint8_t> presence, std::span<const std::uint8_t> payload,
    const ChunkVars& vars, const std::function<void(IndexEntry&&)>& visit) {
    if (layout.FixedColumnAt(column_index) != nullptr) {
        VisitFixedIndexEntries(layout, column_index, coord, presence, payload, visit);
        return;
    }
    VisitVarIndexEntries(layout, layout.schema().columns.at(column_index), prefix, coord, presence, vars, visit);
}

}  // namespace

std::vector<IndexEntry> ChunkIndexEntries(const ChunkLayout& layout, std::size_t column_index, std::uint32_t prefix,
    const ChunkCoord& coord, std::span<const std::uint8_t> presence, std::span<const std::uint8_t> payload,
    const ChunkVars& vars, std::size_t reserve_entries) {
    std::vector<IndexEntry> entries;
    if (presence.empty()) return entries;
    entries.reserve(reserve_entries);
    VisitIndexEntries(layout, column_index, prefix, coord, presence, payload, vars,
        [&](IndexEntry&& entry) { entries.push_back(std::move(entry)); });
    std::sort(entries.begin(), entries.end(), IndexEntryLess);
    return entries;
}

std::vector<std::uint8_t> SerializeIndexManifest(const IndexManifest& manifest) {
    std::vector<std::uint8_t> out(kManifestMagic.begin(), kManifestMagic.end());
    PutU16(out, kFormatVersion);
    PutU16(out, 0U);
    out.insert(out.end(), manifest.identity.epoch.begin(), manifest.identity.epoch.end());
    PutU8(out, manifest.identity.dims);
    PutU8(out, static_cast<std::uint8_t>(manifest.state));
    PutU16(out, 0U);
    PutU32(out, manifest.identity.index_id);
    PutU32(out, manifest.identity.column_id);
    PutU32(out, manifest.identity.prefix);
    PutU64(out, manifest.identity.schema_version);
    PutU64(out, manifest.generation);
    PutU32(out, static_cast<std::uint32_t>(manifest.runs.size()));
    for (const auto& run : manifest.runs) {
        PutU64(out, run.generation);
        PutU64(out, run.bytes);
        out.insert(out.end(), run.sha256.begin(), run.sha256.end());
    }
    PutU32(out, Crc32(out));
    return out;
}

IndexManifest ParseIndexManifest(std::span<const std::uint8_t> bytes) {
    if (bytes.size() < 4U) throw std::runtime_error("index manifest is truncated");
    Reader crc(bytes.subspan(bytes.size() - 4U), "index manifest");
    RequireCrc(bytes.first(bytes.size() - 4U), crc.U32(), "index manifest");
    Reader reader(bytes.first(bytes.size() - 4U), "index manifest");
    const auto magic = reader.Bytes(4U);
    if (!std::equal(magic.begin(), magic.end(), kManifestMagic.begin()) || reader.U16() != kFormatVersion ||
        reader.U16() != 0U)
        throw std::runtime_error("index manifest has an unknown header");
    IndexManifest manifest;
    const auto epoch = reader.Bytes(manifest.identity.epoch.size());
    std::copy(epoch.begin(), epoch.end(), manifest.identity.epoch.begin());
    manifest.identity.dims = reader.U8();
    const auto state = reader.U8();
    if (reader.U16() != 0U) throw std::runtime_error("index manifest has reserved bits set");
    if ((manifest.identity.dims != 2U && manifest.identity.dims != 3U) ||
        (state != static_cast<std::uint8_t>(IndexState::kBuilding) && state != static_cast<std::uint8_t>(IndexState::kReady)))
        throw std::runtime_error("index manifest has an unknown dimension count or state");
    manifest.state = static_cast<IndexState>(state);
    manifest.identity.index_id = reader.U32();
    manifest.identity.column_id = reader.U32();
    manifest.identity.prefix = reader.U32();
    manifest.identity.schema_version = reader.U64();
    manifest.generation = reader.U64();
    const auto runs = reader.U32();
    if (runs > kMaxIndexRuns) throw std::runtime_error("index manifest lists too many runs");
    for (std::uint32_t i = 0U; i < runs; ++i) {
        IndexRunRef run;
        run.generation = reader.U64();
        run.bytes = reader.U64();
        const auto digest = reader.Bytes(run.sha256.size());
        std::copy(digest.begin(), digest.end(), run.sha256.begin());
        if (run.generation == 0U || run.generation > manifest.generation ||
            (!manifest.runs.empty() && run.generation >= manifest.runs.back().generation))
            throw std::runtime_error("index manifest lists runs out of order");
        manifest.runs.push_back(run);
    }
    if (!reader.done()) throw std::runtime_error("index manifest has trailing bytes");
    return manifest;
}

SecondaryIndex::SecondaryIndex(std::filesystem::path directory, const ChunkLayout& layout, std::size_t column_index,
    IndexIdentity identity, bool read_only, std::size_t rebuild_delta_bytes, std::function<void()> check_cancelled)
    : directory_(std::move(directory)), layout_(layout), column_index_(column_index), identity_(identity),
      read_only_(read_only), rebuild_delta_bytes_(rebuild_delta_bytes), check_cancelled_(std::move(check_cancelled)) {
    RequireIndexableColumn(layout_.schema().columns.at(column_index_), identity_.prefix);
    if (layout_.schema().columns.at(column_index_).id != identity_.column_id)
        throw std::invalid_argument("index column id does not match its layout");
    if (const auto* fixed = layout_.FixedColumnAt(column_index_)) key_bytes_ = (fixed->width + 7U) / 8U;
    else if (identity_.prefix != 0U) key_bytes_ = IndexPrefixKeyBytes(identity_.prefix);
    manifest_.identity = identity_;
}

std::filesystem::path SecondaryIndex::ManifestPath(const std::filesystem::path& directory) {
    return directory / kManifestName;
}

std::filesystem::path SecondaryIndex::RunPath(const std::filesystem::path& directory, std::uint64_t generation) {
    return directory / (std::string(kRunPrefix) + std::to_string(generation));
}

void SecondaryIndex::RequireUsable() const {
    if (failed_) throw std::runtime_error("the index must be reopened before its layers can be used");
}

void SecondaryIndex::RequireWriter() const {
    if (read_only_) throw std::logic_error("a read-only index writes no file");
    RequireUsable();
}

std::uint64_t SecondaryIndex::NextGeneration() {
    issued_ = std::max(issued_, manifest_.generation);
    if (issued_ == std::numeric_limits<std::uint64_t>::max())
        throw std::overflow_error("index generations exhausted");
    return ++issued_;
}

void SecondaryIndex::ResetDelta() noexcept {
    delta_.clear();
    delta_bytes_ = 0U;
}

void SecondaryIndex::Clear() noexcept {
    ResetDelta();
    pending_run_.reset();
    verification_open_ = false;
    covers_.clear();
    base_covers_.clear();
    building_online_ = false;
    run_entries_.clear();
    run_inputs_.clear();
}

IndexManifest ReadIndexManifest(const std::filesystem::path& directory) {
    std::optional<std::vector<std::uint8_t>> image;
    try {
        image = ReadOptionalRegularFile(SecondaryIndex::ManifestPath(directory), kMaxManifestBytes, "index manifest");
    } catch (const FileSizeLimitError&) {
        throw FileSizeLimitError("index manifest is larger than any manifest");
    }
    if (!image) throw std::runtime_error("the index has no manifest");
    return ParseIndexManifest(*image);
}

void SecondaryIndex::LoadOrThrow(bool load_runs) {
    Clear();
    auto manifest = ReadIndexManifest(directory_);
    issued_ = std::max(issued_, manifest.generation);
    if (load_runs) LoadRuns(std::move(manifest));
}

void SecondaryIndex::LoadRuns(IndexManifest manifest, void (*check_cancelled)(), const std::function<void()>& reserve_cover) {
    const auto& identity = manifest.identity;
    if (identity.epoch != identity_.epoch || identity.dims != identity_.dims || identity.index_id != identity_.index_id ||
        identity.column_id != identity_.column_id || identity.prefix != identity_.prefix)
        throw std::runtime_error("the index belongs to another table epoch, column or prefix");
    for (std::size_t layer = 0U; layer < manifest.runs.size(); ++layer) {
        const auto& run = manifest.runs[layer];
        const auto path = RunPath(directory_, run.generation);
        auto pinned = read_only_ ? std::make_unique<SharedFileInput>(path) : nullptr;
        RunReader reader(path, identity_, run.generation, run.bytes, pinned.get());
        // Reject impossible block extents before hashing a potentially huge file.
        reader.CheckBlockIndex(check_cancelled);
        // A flipped byte anywhere in a run is found here, not by a later read.
        if (!reader.MatchesDigest(run, check_cancelled))
            throw std::runtime_error("index run does not match the digest its manifest lists");
        if (read_only_) run_inputs_.push_back(std::move(pinned));
        // Runs are newest first, so the first layer to cover a chunk wins.
        reader.ForEachChunk([&](const IndexRunChunk& chunk) {
            auto at = covers_.lower_bound(chunk.coord);
            if (at == covers_.end() || at->first != chunk.coord) {
                if (reserve_cover) reserve_cover();
                covers_.emplace_hint(at, chunk.coord, Cover{run.generation, chunk.revision});
            }
        }, check_cancelled);
        run_entries_.push_back(reader.entry_count());
    }
    manifest.identity.schema_version = identity_.schema_version;
    manifest_ = std::move(manifest);
}

void SecondaryIndex::RemoveUnlisted() {
    const ScopedDurabilitySync derived(nullptr);
    std::set<std::uint64_t> listed;
    for (const auto& run : manifest_.runs) listed.insert(run.generation);
    auto generation_floor = manifest_.generation;
    bool has_unlisted_run = false;
    std::vector<std::filesystem::path> unlisted;
    // Remove stale temporaries first, then publish and sync the generation
    // floor, then remove the orphaned runs that supplied it.
    for (const auto& item : std::filesystem::directory_iterator(directory_)) {
        const auto name = item.path().filename().string();
        std::uint64_t generation = 0U;
        if (name == kManifestName || name == kIndexOwnerFile || RemovePublicationTemporary(item.path(), name)) continue;
        if (RunGeneration(name, &generation)) {
            if (listed.contains(generation)) continue;
            generation_floor = std::max(generation_floor, generation);
            has_unlisted_run = true;
        }
        unlisted.push_back(item.path());
    }
    // An interrupted publication can leave a run newer than the manifest.
    // Record its generation durably before deleting the last record of it.
    if (generation_floor > manifest_.generation) {
        auto next = manifest_;
        next.generation = generation_floor;
        PublishManifest(std::move(next));
        failed_ = false;
    } else if (has_unlisted_run) {
        // A prior replacement could be visible after a failed directory sync.
        SyncDirectoryPath(directory_);
    }
    std::error_code ec;
    for (const auto& path : unlisted) std::filesystem::remove(path, ec);
}

SecondaryIndex::OpenReport SecondaryIndex::Open(const IndexChunkSource& source) {
    return OpenLayers(source, false);
}

SecondaryIndex::OpenReport SecondaryIndex::OpenLayers(const IndexChunkSource& source, bool rebuild) {
    OpenReport report;
    FenceOnFailure fence{.failed = failed_};
    failed_ = false;
    // A manifest or run this index cannot trust is replaced from chunk state,
    // which is the only source of truth; the reason is returned.
    try {
        LoadOrThrow(!rebuild);
        if (!rebuild && manifest_.state == IndexState::kBuilding) report.rebuilt = "the index was still building";
    } catch (const std::runtime_error& error) {
        report.rebuilt = error.what();
    }
    if (rebuild || !report.rebuilt.empty()) {
        if (read_only_) RebuildInMemory(source);
        else RebuildFromSource(source);
    } else {
        if (!read_only_) RemoveUnlisted();
        RefreshCovers(source, &report);
    }
    fence.complete = true;
    return report;
}

std::vector<IndexEntry> SecondaryIndex::EntriesOf(const ChunkState& state, const ChunkCoord& coord) const {
    return ChunkIndexEntries(layout_, column_index_, identity_.prefix, coord, state.presence_bitmap, state.payload,
        state.vars);
}

void SecondaryIndex::ReplaceFromSource(const ChunkCoord& coord, const ChunkState& state) {
    if (!read_only_ && rebuild_delta_bytes_ != 0U && key_bytes_ != 0U) {
        const auto entries = StagingEntries(PresentBlockCount(state.presence_bitmap), state.vars);
        const auto bytes = StageBytes(entries, key_bytes_);
        if (bytes >= rebuild_delta_bytes_ || delta_bytes_ >= rebuild_delta_bytes_ - bytes) Flush();
        if (bytes >= rebuild_delta_bytes_) {
            auto prepared = PrepareRun(state.version, 1U, [&](const auto& visit) {
                visit(coord, state.presence_bitmap, state.payload, state.vars);
            });
            prepared.Publish();
            Flush();
            return;
        }
        Replace(coord, state.version, ChunkIndexEntries(layout_, column_index_, identity_.prefix, coord,
            state.presence_bitmap, state.payload, state.vars, entries));
        return;
    }
    Replace(coord, state.version, EntriesOf(state, coord));
}

void SecondaryIndex::ReplaceFromPrefixBuild(const ChunkCoord& coord, std::uint64_t revision,
    const IndexChunkSource::ReadPrefixChunk& read) {
    std::size_t entries = 0U;
    read(coord, revision, [&](std::span<const std::uint8_t> presence, const ChunkVars& vars) {
        entries = StagingEntries(PresentBlockCount(presence), vars);
    });
    const auto bytes = StageBytes(entries, key_bytes_);
    const auto budget = rebuild_delta_bytes_;
    const bool spill = budget != 0U && bytes >= budget;
    if (budget != 0U && (spill || delta_bytes_ >= budget - bytes)) Flush();
    const auto& column = layout_.schema().columns[column_index_];
    const auto collect = [&](std::vector<IndexEntry>& batch, std::uint32_t first, std::uint32_t last) {
        CheckCancelled();
        read(coord, revision, [&](std::span<const std::uint8_t> presence, const ChunkVars& vars) {
            VisitVarIndexEntries(layout_, column, identity_.prefix, coord, presence, vars,
                [&](IndexEntry&& entry) { batch.push_back(std::move(entry)); }, first, last);
        });
    };
    const auto blocks = static_cast<std::uint32_t>(layout_.block_count());
    if (spill) {
        auto prepared = PrepareCollectedRun(1U, [&](const auto& emit, const auto& append) {
            std::vector<IndexEntry> batch;
            batch.reserve(kSpillBatchEntries);
            std::uint32_t count = 0U;
            for (std::uint32_t first = 0U; first < blocks; first += kSpillBatchEntries) {
                collect(batch, first, std::min(blocks, first + kSpillBatchEntries));
                count += static_cast<std::uint32_t>(batch.size());
                for (auto& entry : batch) append(std::move(entry));
                batch.clear();
            }
            emit({coord, revision, count});
        });
        prepared.Publish();
        Flush();
        return;
    }
    std::vector<IndexEntry> resident;
    resident.reserve(entries);
    if (entries > kSpillBatchEntries) {
        for (std::uint32_t first = 0U; first < blocks; first += kSpillBatchEntries)
            collect(resident, first, std::min(blocks, first + kSpillBatchEntries));
    } else if (entries != 0U) {
        collect(resident, 0U, blocks);
    }
    std::sort(resident.begin(), resident.end(), IndexEntryLess);
    Replace(coord, revision, std::move(resident));
}

void SecondaryIndex::RefreshCovers(const IndexChunkSource& source, OpenReport* report) {
    std::set<ChunkCoord> seen;
    source.for_each([&](const ChunkCoord& coord, std::uint64_t revision, bool populated) {
        seen.insert(coord);
        std::uint64_t covered = 0U;
        const bool has = Covered(coord, &covered);
        if (populated) {
            if (has && covered == revision) return;
            const auto state = source.read(coord);
            if (state.presence_bitmap.empty()) Forget(coord);
            else ReplaceFromSource(coord, state);
            ++report->recomputed;
        } else {
            if (!read_only_ && rebuild_delta_bytes_ != 0U && delta_bytes_ >= rebuild_delta_bytes_) Flush();
            const auto empty_revision = source.retain_empty_revisions ? revision : 0U;
            if (covered == empty_revision) return;
            if (empty_revision == 0U) Forget(coord);
            else Replace(coord, empty_revision, {});
            ++report->recomputed;
        }
    });
    std::vector<ChunkCoord> gone;
    for (const auto& [coord, cover] : covers_)
        if (cover.revision != 0U && !seen.contains(coord)) gone.push_back(coord);
    for (const auto& coord : gone) {
        Forget(coord);
        ++report->recomputed;
        if (!read_only_ && rebuild_delta_bytes_ != 0U && delta_bytes_ >= rebuild_delta_bytes_) Flush();
    }
}

void SecondaryIndex::RebuildInMemory(const IndexChunkSource& source) {
    Clear();
    manifest_ = IndexManifest{.identity = identity_, .state = IndexState::kReady};
    source.for_each([&](const ChunkCoord& coord, std::uint64_t, bool populated) {
        if (!populated) return;
        const auto state = source.read(coord);
        if (!state.presence_bitmap.empty()) Replace(coord, state.version, EntriesOf(state, coord));
    });
}

void SecondaryIndex::Rebuild(const IndexChunkSource& source) {
    RequireWriter();
    (void)OpenLayers(source, true);
}

std::uint64_t SecondaryIndex::BeginOnlineBuild() {
    const auto base = NextGeneration();
    SetState(IndexState::kBuilding);
    building_online_ = true;
    return base;
}

SecondaryIndex::BuildBase SecondaryIndex::ExportBuildBase(
    const std::filesystem::path& destination, std::uint64_t generation) {
    if (manifest_.runs.empty()) return {};
    if (manifest_.runs.size() != 1U || !delta_.empty() || pending_run_)
        throw std::logic_error("online index base was not compacted");
    const auto& source = manifest_.runs.front();
    RunReader reader(RunPath(directory_, source.generation), identity_, source.generation, source.bytes);
    const auto run = WriteRunFile(RunPath(destination, generation), generation, true, covers_.size(),
        [&](const auto& emit) { reader.ForEachChunk(emit); },
        [&](const auto& emit) {
            RunReader entries(RunPath(directory_, source.generation), identity_, source.generation, source.bytes);
            for (IndexEntry entry; entries.Next(&entry);) emit(entry);
        });
    for (auto& [coord, cover] : covers_) {
        (void)coord;
        CheckCancelled();
        cover.generation = generation;
    }
    return {.run = run, .entries = reader.entry_count(), .covers = std::move(covers_)};
}

void SecondaryIndex::PublishBuildBase(BuildBase& base) {
    if (!building_online_) throw std::logic_error("index has no online build");
    auto next = manifest_;
    // A pending run precedes the base and can be flushed later. Leave its
    // generation unlisted until that flush, and keep generation monotonic.
    next.generation = NextGeneration();
    next.state = IndexState::kReady;
    if (base.run.generation != 0U) {
        next.runs.push_back(base.run);
        run_entries_.reserve(kMaxIndexRuns);
    }
    PublishManifest(std::move(next));
    if (base.run.generation != 0U) run_entries_.push_back(base.entries);
    base_covers_.swap(base.covers);
    building_online_ = false;
    failed_ = false;
}

void SecondaryIndex::RebuildFromSource(const IndexChunkSource& source) {
    std::uint64_t generation = manifest_.generation;
    {
        const ScopedDurabilitySync derived(nullptr);
        EnsureDirectoryPathExists(directory_, true);
    }
    for (const auto& item : std::filesystem::directory_iterator(directory_)) {
        const auto name = item.path().filename().string();
        if (RemovePublicationTemporary(item.path(), name)) continue;
        std::uint64_t found = 0U;
        if (RunGeneration(name, &found)) generation = std::max(generation, found);
    }
    Clear();
    issued_ = std::max(issued_, generation);
    manifest_ = IndexManifest{.identity = identity_, .state = IndexState::kBuilding, .generation = issued_};
    source.for_each([&](const ChunkCoord& coord, std::uint64_t revision, bool populated) {
        CheckCancelled();
        if (populated && source.read_prefix) {
            ReplaceFromPrefixBuild(coord, revision, source.read_prefix);
        } else if (populated) {
            const auto state = source.read(coord);
            if (!state.presence_bitmap.empty()) ReplaceFromSource(coord, state);
        } else if (source.retain_empty_revisions && revision != 0U) {
            Replace(coord, revision, {});
        }
        if (rebuild_delta_bytes_ != 0U && delta_bytes_ >= rebuild_delta_bytes_) Flush();
    });
    Merge();
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_REBUILD_BEFORE_READY_ONCE");
    CheckCancelled();
    SetState(IndexState::kReady);
    RemoveUnlisted();
}

void SecondaryIndex::OpenForVerification(const IndexChunkSource& source) {
    LoadOrThrow(true);
    if (manifest_.state != IndexState::kReady) throw std::runtime_error("the index was still building");
    if (source.checkpoints) source.checkpoints([&](const ChunkCoord& coord, std::uint64_t revision) {
        std::uint64_t covered = 0U;
        if (!Covered(coord, &covered) || covered < revision)
            throw std::runtime_error("persisted index coverage is missing for checkpoint at (" +
                std::to_string(coord.x) + "," + std::to_string(coord.y) + "," + std::to_string(coord.z) +
                ") revision " + std::to_string(revision));
    });
    verification_open_ = true;
}

void SecondaryIndex::OpenPersisted(IndexManifest manifest, const std::function<void()>& reserve_cover) {
    FenceOnFailure fence{.failed = failed_};
    Clear();
    if (manifest.state != IndexState::kReady) throw std::runtime_error("the index was still building");
    LoadRuns(std::move(manifest), CheckStatementCancellation, reserve_cover);
    failed_ = false;
    fence.complete = true;
}

bool SecondaryIndex::PersistedRunsStillNamed() const {
    for (std::size_t i = 0; i < manifest_.runs.size(); ++i) {
        if (!run_inputs_[i]->NamesFile(RunPath(directory_, manifest_.runs[i].generation))) return false;
    }
    return true;
}

SecondaryIndex::DeltaChunk SecondaryIndex::MakeDeltaChunk(
    std::uint64_t revision, std::vector<IndexEntry> entries) noexcept {
    std::size_t bytes = sizeof(ChunkCoord) + sizeof(DeltaChunk) + 3U * sizeof(void*) +
        entries.capacity() * sizeof(IndexEntry);
    for (const auto& entry : entries) bytes += entry.key.capacity() + 2U * sizeof(void*);
    return {.revision = revision, .entries = std::move(entries), .bytes = bytes};
}

std::size_t SecondaryIndex::StageBytes(std::size_t entries, std::size_t key_bytes) noexcept {
    // Account for the batch slot, both tree nodes and allocator overhead.
    constexpr std::size_t nodes = 2U * sizeof(ChunkCoord) + sizeof(DeltaChunk) + sizeof(Cover) + 12U * sizeof(void*);
    return sizeof(PreparedChunk) + nodes + entries * (sizeof(IndexEntry) + key_bytes + 2U * sizeof(void*));
}

std::size_t SecondaryIndex::StagingEntries(std::size_t present, const ChunkVars& vars) const noexcept {
    if (identity_.prefix == 0U || !layout_.schema().columns[column_index_].nullable) return present;
    return std::min(present, vars.ColumnEntryCount(identity_.column_id));
}

SecondaryIndex::PreparedChunk SecondaryIndex::PrepareChunk(
    const ChunkCoord& coord, std::uint64_t revision, std::vector<IndexEntry> entries) {
    Delta delta;
    delta.emplace(coord, MakeDeltaChunk(revision, std::move(entries)));
    Covers covers;
    covers.emplace(coord, Cover{kDelta, revision});
    PreparedChunk prepared;
    prepared.index_ = this;
    prepared.delta_ = delta.extract(delta.begin());
    prepared.cover_ = covers.extract(covers.begin());
    return prepared;
}

void SecondaryIndex::PreparedChunk::Publish() noexcept {
    auto cover = index_->covers_.insert(std::move(cover_));
    if (!cover.inserted) cover.position->second = cover.node.mapped();
    index_->delta_bytes_ += delta_.mapped().bytes;
    auto delta = index_->delta_.insert(std::move(delta_));
    if (!delta.inserted) {
        index_->delta_bytes_ -= delta.position->second.bytes;
        delta.position->second = std::move(delta.node.mapped());
    }
}

void SecondaryIndex::Replace(const ChunkCoord& coord, std::uint64_t revision, std::vector<IndexEntry> entries) {
    RequireUsable();
    if (revision == 0U) throw std::invalid_argument("an index chunk needs its producing revision");
    PrepareChunk(coord, revision, std::move(entries)).Publish();
}

void SecondaryIndex::Forget(const ChunkCoord& coord) {
    RequireUsable();
    PrepareChunk(coord, 0U, {}).Publish();
}

const SecondaryIndex::Cover* SecondaryIndex::FindCover(const ChunkCoord& coord) const {
    const auto live = covers_.find(coord);
    if (live != covers_.end()) return &live->second;
    if (base_covers_.empty()) return nullptr;
    const auto base = base_covers_.find(coord);
    return base == base_covers_.end() ? nullptr : &base->second;
}

bool SecondaryIndex::Covered(const ChunkCoord& coord, std::uint64_t* revision) const {
    RequireUsable();
    if (pending_run_) {
        const auto& run = *pending_run_;
        RunReader reader(RunPath(directory_, run.generation), identity_, run.generation, run.bytes);
        if (reader.Covers(coord, revision)) return true;
    }
    const auto* cover = FindCover(coord);
    if (!cover) return false;
    *revision = cover->revision;
    return true;
}

void SecondaryIndex::VisitCovers(std::span<const ChunkCoord> coords,
    const std::function<void(const ChunkCoord&, std::uint64_t)>& visit) const {
    RequireUsable();
    std::optional<RunReader> pending;
    if (pending_run_) {
        const auto& run = *pending_run_;
        ReadIndexRun([&] {
            pending.emplace(RunPath(directory_, run.generation), identity_, run.generation, run.bytes);
        });
    }
    for (const auto& coord : coords) {
        CheckStatementCancellation();
        std::uint64_t revision = 0U;
        if (pending && ReadIndexRun([&] { return pending->Covers(coord, &revision); })) visit(coord, revision);
        else if (const auto* cover = FindCover(coord)) visit(coord, cover->revision);
    }
}

IndexRunRef SecondaryIndex::WriteRun(std::uint64_t generation, const std::vector<IndexRunChunk>& chunks,
    const RunEntries& entries) const {
    return WriteRunFile(RunPath(directory_, generation), generation, true, chunks.size(),
        [&](const auto& visit) { for (const auto& chunk : chunks) visit(chunk); }, entries);
}

IndexRunRef SecondaryIndex::WriteRunFile(const std::filesystem::path& path, std::uint64_t generation,
    bool durable, std::size_t chunk_count, const RunChunks& chunks, const RunEntries& entries) const {
    // Index sync errors are handled by the index publication boundary.
    // The caller can also be inside a live WAL or table manifest scope.
    const ScopedDurabilitySync derived(nullptr);
    const auto dims = identity_.dims;
    IndexRunRef ref{.generation = generation};
    crypto::Sha256 digest;
    const auto produce = [&](const AtomicFileSink& sink) {
        std::uint64_t offset = 0U;
        const auto emit = [&](const std::vector<std::uint8_t>& bytes) {
            CheckCancelled();
            sink(bytes);
            if (durable) digest.Update(std::span<const std::uint8_t>(bytes));
            offset += bytes.size();
        };
        std::vector<std::uint8_t> header(kRunMagic.begin(), kRunMagic.end());
        PutU16(header, kFormatVersion);
        PutU16(header, 0U);
        header.insert(header.end(), identity_.epoch.begin(), identity_.epoch.end());
        PutU8(header, dims);
        PutU8(header, 0U);
        PutU16(header, 0U);
        PutU32(header, identity_.index_id);
        PutU32(header, identity_.column_id);
        PutU32(header, identity_.prefix);
        PutU64(header, identity_.schema_version);
        PutU64(header, generation);
        PutU64(header, chunk_count);
        PutU32(header, Crc32(header));
        emit(header);

        const auto chunks_at = offset;
        std::vector<std::uint8_t> table;
        std::uint32_t table_crc = 0U;
        const auto emit_rows = [&] {
            table_crc = Crc32Extend(table_crc, table.data(), table.size());
            emit(table);
            table.clear();
        };
        std::size_t chunk_rows = 0U;
        chunks([&](const IndexRunChunk& chunk) {
            ++chunk_rows;
            PutCoord(table, chunk.coord, dims);
            PutU64(table, chunk.revision);
            PutU32(table, chunk.entries);
            if (table.size() >= kBlockBytes) emit_rows();
        });
        if (chunk_rows != chunk_count) throw std::logic_error("index run chunk count changed while writing");
        if (!table.empty()) emit_rows();
        PutU32(table, table_crc);
        emit(table);

        const auto blocks_at = offset;
        std::vector<std::uint8_t> block_index;
        bool replay_index = false;
        const auto put_block_index = [&](std::vector<std::uint8_t>& bytes, std::uint64_t block_at,
                                         const IndexEntry& first) {
            PutU64(bytes, block_at);
            PutU32(bytes, 0U);  // Reserved for a block's entry count.
            PutEntry(bytes, first, dims);
        };
        std::vector<std::uint8_t> body;
        std::uint32_t in_block = 0U;
        std::uint32_t blocks = 0U;
        std::uint64_t count = 0U;
        const auto close_block = [&] {
            if (in_block == 0U) return;
            std::vector<std::uint8_t> block;
            PutU32(block, in_block);
            PutU32(block, static_cast<std::uint32_t>(body.size()));
            block.insert(block.end(), body.begin(), body.end());
            PutU32(block, Crc32(block));
            emit(block);
            body.clear();
            in_block = 0U;
        };
        entries([&](const IndexEntry& entry) {
            if (BlockFull(in_block, body.size())) close_block();
            if (in_block == 0U) {
                if (!replay_index) {
                    put_block_index(block_index, offset, entry);
                    replay_index = block_index.size() >= kBlockBytes;
                }
                if (blocks == std::numeric_limits<std::uint32_t>::max())
                    throw std::overflow_error("index run has too many blocks");
                ++blocks;
            }
            PutEntry(body, entry, dims);
            ++in_block;
            ++count;
        });
        close_block();
        const auto block_index_at = offset;
        std::vector<std::uint8_t> index_bytes;
        std::uint32_t index_crc = 0U;
        const auto emit_index = [&](std::vector<std::uint8_t>& bytes) {
            index_crc = Crc32Extend(index_crc, bytes.data(), bytes.size());
            emit(bytes);
            bytes.clear();
        };
        PutU32(index_bytes, blocks);
        emit_index(index_bytes);
        if (replay_index) {
            block_index.clear();
            std::uint64_t block_at = blocks_at;
            std::size_t block_body = 0U;
            entries([&](const IndexEntry& entry) {
                // Use the same block boundaries as the data stream above.
                if (BlockFull(in_block, block_body)) {
                    block_at += 12U + block_body;
                    in_block = 0U;
                    block_body = 0U;
                }
                if (in_block++ == 0U) {
                    put_block_index(block_index, block_at, entry);
                    if (block_index.size() >= kBlockBytes) emit_index(block_index);
                }
                block_body += 2U + entry.key.size() + dims * 8U + 12U;
            });
            if (block_at + 12U + block_body != block_index_at)
                throw std::logic_error("index entries changed while replaying block boundaries");
        }
        if (!block_index.empty()) emit_index(block_index);
        PutU32(index_bytes, index_crc);
        emit(index_bytes);

        std::vector<std::uint8_t> footer;
        PutU64(footer, chunks_at);
        PutU64(footer, blocks_at);
        PutU64(footer, block_index_at);
        PutU64(footer, count);
        PutU32(footer, blocks);
        footer.insert(footer.end(), kRunEndMagic.begin(), kRunEndMagic.end());
        PutU32(footer, Crc32(footer));
        emit(footer);
        ref.bytes = offset;
    };
    if (durable) {
        AtomicWriteStream(path, produce, true, true);
        ref.sha256 = digest.Finish();
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_RUN_AFTER_RENAME_ONCE");
    } else {
        WriteAtomicTempFile(path, produce, false, false);
    }
    return ref;
}

void SecondaryIndex::PreparedRun::RemoveFile::operator()(std::filesystem::path* path) const noexcept {
    std::error_code error;
    std::filesystem::remove(*path, error);
    delete path;
}

SecondaryIndex::PreparedRun SecondaryIndex::PrepareRun(
    std::uint64_t revision, std::size_t chunk_count, const ChunkStates& chunks, ChunkStore* serving_store) {
    return PrepareCollectedRun(chunk_count, [&](const auto& emit, const auto& append) {
        std::optional<ChunkCoord> previous;
        chunks([&](const ChunkCoord& coord, std::span<const std::uint8_t> presence,
                   std::span<const std::uint8_t> payload, const ChunkVars& vars) {
            CheckStatementCancellation();
            if (previous && !(*previous < coord))
                throw std::logic_error("index staging chunks must be in coordinate order");
            previous = coord;
            std::uint32_t count = 0U;
            VisitIndexEntries(layout_, column_index_, identity_.prefix, coord, presence, payload, vars, [&](IndexEntry&& entry) {
                ++count;
                append(std::move(entry));
            });
            emit({coord, revision, count});
        });
    }, serving_store);
}

SecondaryIndex::PreparedRun SecondaryIndex::PrepareCollectedRun(
    std::size_t chunk_count, const CollectedChunks& collect, ChunkStore* serving_store) {
    RequireWriter();
    if (building_online_) throw std::logic_error("online capture stages only resident replacements");
    if (!delta_.empty() || pending_run_)
        throw std::logic_error("flush the previous index replacements before staging a run");
    if (manifest_.runs.size() == RunLimit()) Merge(kNoOpenSnapshot, serving_store);
    const auto generation = NextGeneration();
    PreparedRun prepared;
    prepared.index_ = this;
    prepared.file_.reset(new std::filesystem::path(RunPath(directory_, generation)));

    // Binary merging gives a bounded number of spill files and keeps each
    // merge to two streamed inputs. None of the spill files are published.
    struct Spill {
        PreparedRun::File file{};
        std::uint64_t bytes = 0U;
    };
    std::array<Spill, std::numeric_limits<std::uint64_t>::digits> levels{};
    std::uint64_t spill_number = 0U;
    const auto spill_run = [&](const RunEntries& entries) {
        const auto name = "spill-" + std::to_string(generation) + "-" + std::to_string(++spill_number);
        auto path = std::make_unique<std::filesystem::path>(directory_ / name);
        const auto ref = WriteRunFile(*path, generation, false, 0U, [](const auto&) {}, entries);
        return Spill{.file = PreparedRun::File(path.release()), .bytes = ref.bytes};
    };
    const auto merge = [&](const Spill& a, const Spill& b) {
        return spill_run([&](const auto& emit) {
            RunReader left(*a.file, identity_, generation, a.bytes);
            RunReader right(*b.file, identity_, generation, b.bytes);
            IndexEntry first;
            IndexEntry second;
            bool has_first = left.Next(&first);
            bool has_second = right.Next(&second);
            std::size_t emitted = 0U;
            while (has_first || has_second) {
                if (emitted++ % kBlockEntries == 0U) {
                    CheckStatementCancellation();
                    CheckCancelled();
                }
                if (has_first && (!has_second || IndexEntryLess(first, second))) {
                    emit(first);
                    has_first = left.Next(&first);
                } else {
                    emit(second);
                    has_second = right.Next(&second);
                }
            }
        });
    };
    std::vector<IndexEntry> batch;
    batch.reserve(kSpillBatchEntries);
    const auto spill_batch = [&] {
        std::sort(batch.begin(), batch.end(), IndexEntryLess);
        auto next = spill_run([&](const auto& emit) {
            for (const auto& entry : batch) emit(entry);
        });
        batch.clear();
        for (auto& level : levels) {
            if (!level.file) {
                level = std::move(next);
                return;
            }
            next = merge(level, next);
            level.file.reset();
        }
        throw std::overflow_error("index staging run is too large");
    };

    Spill sorted;
    prepared.ref_ = WriteRunFile(*prepared.file_, generation, true, chunk_count, [&](const auto& emit) {
        collect(emit, [&](IndexEntry&& entry) {
            batch.push_back(std::move(entry));
            if (batch.size() == kSpillBatchEntries) {
                CheckStatementCancellation();
                CheckCancelled();
                spill_batch();
            }
        });
        if (!batch.empty()) spill_batch();
        for (auto& level : levels) {
            if (!level.file) continue;
            sorted = sorted.file ? merge(level, sorted) : std::move(level);
            level.file.reset();
        }
    }, [&](const auto& emit) {
        if (!sorted.file) return;
        RunReader stream(*sorted.file, identity_, generation, sorted.bytes);
        std::size_t emitted = 0U;
        for (IndexEntry entry; stream.Next(&entry);) {
            if (emitted++ % kBlockEntries == 0U) {
                CheckStatementCancellation();
                CheckCancelled();
            }
            emit(entry);
        }
    });
    return prepared;
}

void SecondaryIndex::PreparedRun::Publish() noexcept {
    index_->pending_run_ = ref_;
    delete file_.release();
}

void SecondaryIndex::PublishManifest(IndexManifest next, ChunkStore* serving_store) {
    const ScopedDurabilitySync derived(nullptr);
    CheckCancelled();
    RequireWriter();
    next.identity = identity_;
    using Publication = ChunkStore::SnapshotGenerationWriteGuard;
    std::optional<Publication> publication;
    AtomicWrite(ManifestPath(directory_), SerializeIndexManifest(next), true, true, nullptr,
        "CHUNKDB_FAILPOINT_INDEX_MANIFEST_AFTER_REPLACE_FAIL_ONCE", true, [&] {
            if (serving_store) publication.emplace(serving_store, std::span<const ChunkCoord>{},
                Publication::Scope::kIndexManifest);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_MANIFEST_BEFORE_RENAME_ONCE");
            // An uncertain replacement fences both the index and the live
            // snapshot generation until the writer recovers.
            failed_ = true;
        });
    if (publication) publication->Finish();
    manifest_ = std::move(next);
}

void SecondaryIndex::SetState(IndexState state) {
    RequireWriter();
    auto next = manifest_;
    next.state = state;
    next.generation = NextGeneration();
    PublishManifest(std::move(next));
    failed_ = false;
}

namespace {
// An entry a snapshot may still read: current, or removed after the oldest
// open snapshot.
bool Kept(const IndexEntry& entry, std::uint64_t oldest_snapshot) noexcept {
    return entry.removed == 0U || entry.removed > oldest_snapshot;
}
}  // namespace

void SecondaryIndex::FlushPendingRun(ChunkStore* serving_store) {
    const auto ref = *pending_run_;
    RunReader reader(RunPath(directory_, ref.generation), identity_, ref.generation, ref.bytes);
    Covers updates;
    reader.ForEachChunk([&](const IndexRunChunk& chunk) {
        updates.emplace(chunk.coord, Cover{ref.generation, chunk.revision});
    });
    auto next = manifest_;
    next.generation = std::max(next.generation, ref.generation);
    next.runs.insert(next.runs.begin(), ref);
    run_entries_.reserve(run_entries_.size() + 1U);
    PublishManifest(std::move(next), serving_store);
    run_entries_.insert(run_entries_.begin(), reader.entry_count());
    while (!updates.empty()) {
        auto update = covers_.insert(updates.extract(updates.begin()));
        if (!update.inserted) update.position->second = update.node.mapped();
    }
    pending_run_.reset();
    failed_ = false;
}

void SecondaryIndex::Flush(std::uint64_t oldest_snapshot, ChunkStore* serving_store) {
    RequireWriter();
    if (pending_run_) {
        FlushPendingRun(serving_store);
        if (run_entries_.size() > 1U && run_entries_.front() * 4U >= run_entries_.back()) Merge(oldest_snapshot, serving_store);
        return;
    }
    if (delta_.empty()) return;
    // One more run would exceed what a manifest lists: merge instead.
    if (manifest_.runs.size() >= RunLimit()) {
        Merge(oldest_snapshot, serving_store);
        return;
    }
    const auto generation = NextGeneration();
    std::vector<IndexRunChunk> chunks;
    chunks.reserve(delta_.size());
    std::vector<const IndexEntry*> ordered;
    for (const auto& [coord, chunk] : delta_) {
        CheckCancelled();
        std::uint32_t kept = 0U;
        for (const auto& entry : chunk.entries) {
            if (!Kept(entry, oldest_snapshot)) continue;
            ordered.push_back(&entry);
            ++kept;
        }
        chunks.push_back({coord, chunk.revision, kept});
    }
    std::sort(ordered.begin(), ordered.end(), [this](const IndexEntry* a, const IndexEntry* b) {
        CheckCancelled();
        return IndexEntryLess(*a, *b);
    });
    const auto ref = WriteRun(generation, chunks, [&](const std::function<void(const IndexEntry&)>& emit) {
        for (const auto* entry : ordered) emit(*entry);
    });
    auto next = manifest_;
    next.generation = generation;
    next.runs.insert(next.runs.begin(), ref);
    run_entries_.reserve(run_entries_.size() + 1U);
    PublishManifest(std::move(next), serving_store);
    run_entries_.insert(run_entries_.begin(), ordered.size());
    for (const auto& chunk : chunks) covers_.find(chunk.coord)->second.generation = generation;
    ResetDelta();
    failed_ = false;
    const bool large = run_entries_.size() > 1U && run_entries_.front() * 4U >= run_entries_.back();
    if (large && !building_online_) Merge(oldest_snapshot, serving_store);
}

void SecondaryIndex::Merge(std::uint64_t oldest_snapshot, ChunkStore* serving_store) {
    RequireWriter();
    // A capture has only its own layers here. The base comes later as the oldest
    // run, so a chunk without entries stays covered.
    if (pending_run_) FlushPendingRun(serving_store);
    if (manifest_.runs.size() <= 1U && delta_.empty()) return;
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_INDEX_MERGE_FAIL_ONCE")) throw std::runtime_error("injected index merge failure");
    const auto previous = manifest_.runs;
    const auto generation = NextGeneration();
    std::map<ChunkCoord, std::uint32_t> counts;
    for (const auto& [coord, cover] : covers_) {
        CheckCancelled();
        if (cover.revision != 0U) counts.emplace(coord, 0U);
    }
    for (const auto& [coord, cover] : base_covers_) {
        CheckCancelled();
        if (cover.revision != 0U && !covers_.contains(coord)) counts.emplace(coord, 0U);
    }
    ForEach([&](const IndexEntry& entry) {
        if (Kept(entry, oldest_snapshot)) ++counts[entry.coord];
        return true;
    });
    std::vector<IndexRunChunk> chunks;
    chunks.reserve(counts.size());
    std::uint64_t total = 0U;
    for (const auto& [coord, count] : counts) {
        CheckCancelled();
        chunks.push_back({coord, FindCover(coord)->revision, count});
        total += count;
    }
    const auto ref = WriteRun(generation, chunks, [&](const std::function<void(const IndexEntry&)>& emit) {
        ForEach([&](const IndexEntry& entry) {
            if (Kept(entry, oldest_snapshot)) emit(entry);
            return true;
        });
    });
    auto next = manifest_;
    next.generation = generation;
    next.runs = {ref};
    run_entries_.reserve(1U);
    PublishManifest(std::move(next), serving_store);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_MERGE_AFTER_MANIFEST_ONCE");
    ResetDelta();
    covers_.merge(base_covers_);
    base_covers_.clear();
    for (auto at = covers_.begin(); at != covers_.end();) {
        if (at->second.revision == 0U) at = covers_.erase(at);
        else (at++)->second.generation = generation;
    }
    run_entries_.clear();
    run_entries_.push_back(total);
    failed_ = false;
    std::error_code ec;
    for (const auto& run : previous) std::filesystem::remove(RunPath(directory_, run.generation), ec);
}

std::size_t SecondaryIndex::VisitCaptureBytes(std::size_t limit, std::size_t key_bytes) noexcept {
    // Active/merged run readers, one entry block per run, and a bounded
    // heap of pointers into the resident delta. Allow for vector growth,
    // separately allocated keys, the file buffers and one encoded block.
    constexpr auto runs = kMaxIndexRuns + 1U;
    const auto per_run = sizeof(RunReader) + 16U * 1024U +
        2U * kBlockEntries * (sizeof(IndexEntry) + key_bytes + 32U);
    return runs * per_run + 2U * kMaxBlockBody + (limit + 1U) * sizeof(const IndexEntry*);
}

bool SecondaryIndex::VisitRange(const IndexKeyRange& range, const IndexEntry* after, std::size_t limit,
    const std::function<bool(const IndexEntry&, bool effective)>& visit, const IndexChunkWindow* window) const {
    RequireUsable();
    if (key_bytes_ == 0U) throw std::logic_error("index range reads require a fixed key size");
    const auto before = [&](const IndexEntry& entry) {
        return (range.low && (IndexKeyLess(entry.key, *range.low) ||
                    (entry.key == *range.low && (!range.include_low || (window && entry.coord < window->first))))) ||
            (after != nullptr && !IndexEntryLess(*after, entry));
    };
    const auto past = [&](const IndexEntry& entry) {
        return range.high && (IndexKeyLess(*range.high, entry.key) ||
            (entry.key == *range.high && (!range.include_high || (window && window->last < entry.coord))));
    };
    if (after != nullptr && past(*after)) return true;

    // Each chunk's delta is already sorted. Retain just the earliest
    // limit + 1 positions across the resident chunks.
    const auto earlier = [](const IndexEntry* a, const IndexEntry* b) { return IndexEntryLess(*a, *b); };
    std::vector<const IndexEntry*> delta;
    delta.reserve(limit + 1U);
    const auto delta_end = window ? delta_.upper_bound(window->last) : delta_.end();
    for (auto at = window ? delta_.lower_bound(window->first) : delta_.begin(); at != delta_end; ++at) {
        const auto& chunk = at->second;
        CheckStatementCancellation();
        auto it = std::partition_point(chunk.entries.begin(), chunk.entries.end(), before);
        for (; it != chunk.entries.end() && !past(*it); ++it) {
            if (delta.size() > limit) {
                if (!earlier(&*it, delta.front())) break;
                std::pop_heap(delta.begin(), delta.end(), earlier);
                delta.pop_back();
            }
            delta.push_back(&*it);
            std::push_heap(delta.begin(), delta.end(), earlier);
        }
    }
    std::sort_heap(delta.begin(), delta.end(), earlier);

    struct Stream {
        std::uint64_t generation = 0U;
        std::unique_ptr<RunReader> run{};
        IndexEntry head{};
        bool effective = false;
    };
    std::vector<Stream> streams;
    streams.reserve(manifest_.runs.size() + 2U);
    streams.push_back({.generation = kDelta});
    const auto add = [&](const IndexRunRef& run, SharedFileInput* pinned) {
        CheckStatementCancellation();
        auto reader = ReadIndexRun([&] {
            if (kFailpointsCompiled && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_INDEX_LOOKUP_OPEN_EMFILE_ONCE"))
                throw std::system_error(std::make_error_code(std::errc::too_many_files_open), "open index run");
            if (pinned && kFailpointsCompiled && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_INDEX_LOOKUP_READ_EIO_ONCE"))
                throw std::system_error(std::make_error_code(std::errc::io_error), "read index run");
            auto result = std::make_unique<RunReader>(RunPath(directory_, run.generation), identity_, run.generation,
                run.bytes, pinned);
            result->SeekFixed(key_bytes_, before);
            return result;
        });
        streams.push_back({.generation = run.generation, .run = std::move(reader)});
    };
    for (std::size_t i = 0U; i < manifest_.runs.size(); ++i)
        add(manifest_.runs[i], read_only_ ? run_inputs_[i].get() : nullptr);
    if (pending_run_) add(*pending_run_, nullptr);

    std::size_t delta_next = 0U;
    const auto advance = [&](Stream& stream) {
        if (stream.run) {
            do {
                if (!ReadIndexRun([&] { return stream.run->Next(&stream.head); })) return false;
            } while (before(stream.head));
            if (past(stream.head)) return false;
        } else {
            if (delta_next == delta.size()) return false;
            stream.head = *delta[delta_next++];
        }
        const auto* cover = FindCover(stream.head.coord);
        stream.effective = stream.head.removed == 0U &&
            ((pending_run_ && stream.generation == pending_run_->generation) ||
                (cover && stream.generation == cover->generation));
        return true;
    };
    const auto later = [&](std::size_t a, std::size_t b) { return IndexEntryLess(streams[b].head, streams[a].head); };
    std::priority_queue<std::size_t, std::vector<std::size_t>, decltype(later)> heads(later);
    for (std::size_t i = 0U; i < streams.size(); ++i)
        if (advance(streams[i])) heads.push(i);
    while (!heads.empty()) {
        CheckStatementCancellation();
        if (limit == 0U) return false;
        --limit;
        const auto position = streams[heads.top()].head;
        bool effective = false;
        do {
            const auto i = heads.top();
            heads.pop();
            effective = effective || streams[i].effective;
            if (advance(streams[i])) heads.push(i);
        } while (!heads.empty() && !IndexEntryLess(position, streams[heads.top()].head));
        if (!visit(position, effective)) return false;
    }
    return true;
}

void SecondaryIndex::ForEach(const std::function<bool(const IndexEntry&)>& visit) const {
    RequireUsable();
    // One stream per layer: the delta's entries in order, then each run's.
    struct Stream {
        std::uint64_t generation = 0U;
        std::unique_ptr<RunReader> run{};
        std::vector<const IndexEntry*> delta{};
        std::size_t next = 0U;
        IndexEntry head{};
    };
    std::vector<Stream> streams;
    {
        Stream delta{.generation = kDelta};
        for (const auto& [coord, chunk] : delta_) {
            (void)coord;
            CheckCancelled();
            for (const auto& entry : chunk.entries) delta.delta.push_back(&entry);
        }
        std::sort(delta.delta.begin(), delta.delta.end(),
            [this](const IndexEntry* a, const IndexEntry* b) {
                CheckCancelled();
                return IndexEntryLess(*a, *b);
            });
        streams.push_back(std::move(delta));
    }
    for (std::size_t layer = 0U; layer < manifest_.runs.size(); ++layer) {
        const auto& run = manifest_.runs[layer];
        Stream stream{.generation = run.generation};
        auto* pinned = read_only_ ? run_inputs_[layer].get() : nullptr;
        stream.run = std::make_unique<RunReader>(RunPath(directory_, run.generation), identity_, run.generation, run.bytes,
            pinned);
        streams.push_back(std::move(stream));
    }
    if (pending_run_) {
        const auto& run = *pending_run_;
        Stream stream{.generation = run.generation};
        stream.run = std::make_unique<RunReader>(RunPath(directory_, run.generation), identity_, run.generation, run.bytes);
        streams.push_back(std::move(stream));
    }
    // Advances a stream to its next entry from the layer that covers it.
    const auto advance = [&](Stream& stream) {
        for (;;) {
            CheckCancelled();
            if (stream.run) {
                if (!stream.run->Next(&stream.head)) return false;
            } else {
                if (stream.next == stream.delta.size()) return false;
                stream.head = *stream.delta[stream.next++];
            }
            if (pending_run_) {
                if (stream.generation == pending_run_->generation) return true;
                std::uint64_t ignored = 0U;
                if (streams.back().run->Covers(stream.head.coord, &ignored)) continue;
            }
            const auto* cover = FindCover(stream.head.coord);
            if (cover && cover->generation == stream.generation) return true;
        }
    };
    const auto later = [&](std::size_t a, std::size_t b) { return IndexEntryLess(streams[b].head, streams[a].head); };
    std::priority_queue<std::size_t, std::vector<std::size_t>, decltype(later)> heads(later);
    for (std::size_t i = 0U; i < streams.size(); ++i)
        if (advance(streams[i])) heads.push(i);
    while (!heads.empty()) {
        const auto i = heads.top();
        heads.pop();
        if (!visit(streams[i].head)) return;
        if (advance(streams[i])) heads.push(i);
    }
}

std::vector<std::string> SecondaryIndex::Verify(const IndexChunkSource& source) const {
    RequireUsable();
    std::vector<std::string> problems;
    for (std::size_t layer = 0U; layer < manifest_.runs.size(); ++layer) {
        const auto& run = manifest_.runs[layer];
        const auto path = RunPath(directory_, run.generation);
        const auto name = path.filename().string();
        try {
            auto* pinned = read_only_ ? run_inputs_[layer].get() : nullptr;
            RunReader reader(path, identity_, run.generation, run.bytes, pinned);
            if (!reader.MatchesDigest(run))
                throw std::runtime_error("does not match the digest its manifest lists");
            reader.CheckBlockIndex();
            std::map<ChunkCoord, std::uint32_t> counts;
            std::set<std::uint64_t> removal_revisions;
            IndexEntry previous;
            bool first = true;
            for (IndexEntry entry; reader.Next(&entry);) {
                if (!first && !IndexEntryLess(previous, entry)) {
                    if (IndexEntryLess(entry, previous)) throw std::runtime_error("holds entries out of order");
                    // A value may have been removed and reinserted at this block.
                    if (removal_revisions.empty()) removal_revisions.insert(previous.removed);
                    if (!removal_revisions.insert(entry.removed).second)
                        throw std::runtime_error("holds duplicate entries");
                } else {
                    removal_revisions.clear();
                }
                ++counts[entry.coord];
                previous = entry;
                first = false;
            }
            reader.ForEachChunk([&](const IndexRunChunk& chunk) {
                const auto found = counts.find(chunk.coord);
                if ((found == counts.end() ? 0U : found->second) != chunk.entries)
                    throw std::runtime_error("lists another entry count for a chunk than it holds");
                if (found != counts.end()) counts.erase(found);
            });
            if (!counts.empty()) throw std::runtime_error("holds entries of a chunk its chunk table does not list");
        } catch (const std::runtime_error& error) {
            problems.push_back("index run " + name + " " + error.what());
        }
    }
    if (!problems.empty()) return problems;
    // Each chunk is a partition of the sorted stream. Keep its count and
    // ordered digest, then encode the expected entries one chunk at a time.
    // Include key lengths and block offsets in the digest input.
    struct EntryDigest {
        crypto::Sha256 hash{};
        std::uint64_t count = 0U;
        void Add(const IndexEntry& entry) {
            std::array<std::uint8_t, 6> header{
                static_cast<std::uint8_t>(entry.key.size()),
                static_cast<std::uint8_t>(entry.key.size() >> 8U),
                static_cast<std::uint8_t>(entry.block),
                static_cast<std::uint8_t>(entry.block >> 8U),
                static_cast<std::uint8_t>(entry.block >> 16U),
                static_cast<std::uint8_t>(entry.block >> 24U),
            };
            hash.Update(header);
            hash.Update(entry.key);
            ++count;
        }
    };
    std::map<ChunkCoord, EntryDigest> actual;
    ForEach([&](const IndexEntry& entry) {
        if (entry.removed == 0U) actual[entry.coord].Add(entry);
        return true;
    });
    const auto label = [](const ChunkCoord& coord) {
        return std::to_string(coord.x) + "," + std::to_string(coord.y) + "," + std::to_string(coord.z);
    };
    source.for_each([&](const ChunkCoord& coord, std::uint64_t revision, bool populated) {
        const auto found = actual.find(coord);
        std::uint64_t covered = 0U;
        const bool matches = Covered(coord, &covered) && covered == revision;
        // Offline open already checked the replay bases. WAL-only changes
        // can lead the runs, or the runs can lead recovered relaxed writes.
        // Ignore the stale partition without materializing a replacement.
        if (verification_open_ && !matches) {
            if (found != actual.end()) actual.erase(found);
            return;
        }
        if (!populated) {
            if (found != actual.end()) {
                problems.push_back("index lists entries of unpopulated chunk " + label(coord));
                actual.erase(found);
            }
            return;
        }
        const auto state = source.read(coord);
        if (!matches || revision != state.version)
            problems.push_back("index does not cover chunk " + label(coord) + " at its revision");
        EntryDigest expected;
        if (identity_.prefix == 0U) {
            for (const auto& entry : EntriesOf(state, coord)) expected.Add(entry);
        } else {
            // Sort borrowed prefixes to keep at most one encoded key in memory.
            struct ValuePosition {
                std::span<const std::uint8_t> bytes{};
                std::uint32_t block = 0U;
            };
            std::vector<ValuePosition> values;
            values.reserve(StagingEntries(PresentBlockCount(state.presence_bitmap), state.vars));
            VisitVarIndexValues(layout_, layout_.schema().columns[column_index_], state.presence_bitmap, state.vars,
                [&](std::uint32_t block, std::span<const std::uint8_t> bytes) {
                    values.push_back({.bytes = bytes.first(std::min<std::size_t>(bytes.size(), identity_.prefix)), .block = block});
                });
            std::sort(values.begin(), values.end(), [](const auto& a, const auto& b) {
                const auto common = std::min({a.bytes.size(), b.bytes.size(), std::size_t{kMaxIndexKeyBytes}});
                const auto order = common == 0U ? 0 : std::memcmp(a.bytes.data(), b.bytes.data(), common);
                if (order != 0) return order < 0;
                if (a.bytes.size() != b.bytes.size()) return a.bytes.size() < b.bytes.size();
                return a.block < b.block;
            });
            IndexEntry entry;
            for (const auto& value : values) {
                entry.block = value.block;
                entry.key.clear();
                AppendVarIndexKey(value.bytes, identity_.prefix, &entry.key);
                expected.Add(entry);
            }
        }
        const bool same = found == actual.end() ? expected.count == 0U :
            expected.count == found->second.count && expected.hash.Finish() == found->second.hash.Finish();
        if (!same)
            problems.push_back("index entries of chunk " + label(coord) + " differ from its state");
        if (found != actual.end()) actual.erase(found);
    });
    if (!verification_open_) for (const auto& [coord, entries] : actual) {
        (void)entries;
        problems.push_back("index lists entries of chunk " + label(coord) + " that the table does not list");
    }
    return problems;
}

}  // namespace chunkdb
