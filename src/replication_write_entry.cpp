#include "replication_write_entry.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "chunk_store_internal.hpp"
#include "replication_directory_log.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'M', 'W'};
constexpr std::array<std::uint8_t, 4> kMaintenanceMagic{'C', 'K', 'M', 'X'};
constexpr std::array<std::uint8_t, 4> kDefinitionMagic{'C', 'K', 'M', 'D'};
constexpr std::uint16_t kVersion = 1U;
constexpr std::uint16_t kRequired = 1U;
constexpr std::size_t kChunkHeaderBytes = 32U;
constexpr std::size_t kMaxTextBytes = 255U;

enum class Section : std::uint16_t { kCommit = 1U, kTable = 2U, kChunk = 3U };

[[noreturn]] void Refuse(const char* detail) {
    throw std::invalid_argument(std::string("replicated write: ") + detail);
}

[[noreturn]] void Damaged(const char* detail) {
    throw std::runtime_error(std::string("replicated write entry: ") + detail);
}

void Check(const WriteEntry& entry) {
    constexpr auto kLast = std::numeric_limits<std::uint64_t>::max();
    if (entry.tables.empty() || entry.tables.size() > kMaxWriteEntryTables) Refuse("table count is out of range");
    if (entry.user.size() > kMaxTextBytes) Refuse("user is too long");
    if (entry.request && (entry.request->id.empty() || entry.request->id.size() > kMaxTextBytes ||
            entry.request->user.size() > kMaxTextBytes))
        Refuse("request ID is out of range");
    if ((entry.request || entry.tables.size() > 1U) && entry.txn == 0U) Refuse("the commit has no transaction ID");
    if (entry.txn == kLast) Refuse("transaction ID is out of range");
    bool changed = false;
    for (std::size_t i = 0U; i < entry.tables.size(); ++i) {
        const auto& table = entry.tables[i];
        if (i != 0U && !(entry.tables[i - 1U].epoch < table.epoch)) Refuse("tables are out of order");
        if (table.name.empty() || table.name.size() > kMaxTextBytes) Refuse("table name is out of range");
        if ((table.revision == 0U) != table.chunks.empty() || table.revision == kLast)
            Refuse("table revision is out of range");
        for (std::size_t c = 0U; c < table.chunks.size(); ++c) {
            const auto& chunk = table.chunks[c];
            if (c != 0U && !(table.chunks[c - 1U].coord < chunk.coord)) Refuse("chunks are out of order");
            if (chunk.before_revision >= table.revision) Refuse("a chunk already has the revision");
            if (chunk.frame.empty()) Refuse("a chunk has no frame");
            changed = true;
        }
    }
    if (!changed) Refuse("the commit changes nothing");
}

template <class Fill>
void AddSection(Bytes& out, Section type, const Fill& fill) {
    WriteLe16(out, static_cast<std::uint16_t>(type));
    WriteLe16(out, kRequired);
    const auto at = out.size();
    WriteLe32(out, 0U);
    fill();
    const auto length = out.size() - at - 4U;
    if (length > kMaxWriteEntryBytes) Refuse("entry is too large");
    for (std::size_t i = 0U; i < 4U; ++i) out[at + i] = static_cast<std::uint8_t>(length >> (8U * i));
}

void PutText(Bytes& out, std::string_view text) {
    WriteLe16(out, static_cast<std::uint16_t>(text.size()));
    const auto bytes = crypto::Bytes(text);
    out.insert(out.end(), bytes.begin(), bytes.end());
}

class Reader {
  public:
    explicit Reader(std::span<const std::uint8_t> bytes) : bytes_(bytes) {}
    [[nodiscard]] std::size_t left() const noexcept { return bytes_.size(); }
    [[nodiscard]] std::span<const std::uint8_t> Take(std::size_t count) {
        if (count > bytes_.size()) Damaged("truncated");
        const auto result = bytes_.first(count);
        bytes_ = bytes_.subspan(count);
        return result;
    }
    [[nodiscard]] std::uint64_t Integer(std::size_t width) {
        const auto raw = Take(width);
        std::uint64_t value = 0U;
        for (std::size_t i = 0U; i < width; ++i) value |= static_cast<std::uint64_t>(raw[i]) << (8U * i);
        return value;
    }
    [[nodiscard]] std::uint64_t U64() { return Integer(8U); }
    [[nodiscard]] std::size_t U32() { return static_cast<std::size_t>(Integer(4U)); }
    [[nodiscard]] std::uint16_t U16() { return static_cast<std::uint16_t>(Integer(2U)); }
    [[nodiscard]] std::string Text() {
        const auto raw = Take(U16());
        return {reinterpret_cast<const char*>(raw.data()), raw.size()};
    }
    void End() const {
        if (!bytes_.empty()) Damaged("trailing bytes");
    }

  private:
    std::span<const std::uint8_t> bytes_;
};

}  // namespace

std::vector<std::uint8_t> EncodeWriteEntry(const WriteEntry& entry) {
    Check(entry);
    std::size_t reserve = 512U + entry.user.size();
    for (const auto& table : entry.tables) {
        reserve += 64U + table.name.size();
        for (const auto& chunk : table.chunks) {
            if (chunk.frame.size() > kMaxWriteEntryBytes) Refuse("entry is too large");
            reserve += 64U + chunk.frame.size();
        }
    }
    if (reserve > kMaxWriteEntryBytes) Refuse("entry is too large");
    Bytes out;
    out.reserve(reserve + 1024U);
    out.insert(out.end(), kMagic.begin(), kMagic.end());
    WriteLe16(out, kVersion);
    WriteLe16(out, 0U);
    AddSection(out, Section::kCommit, [&] {
        WriteLe64(out, entry.txn);
        WriteLe64(out, entry.created_ms);
        WriteLe32(out, static_cast<std::uint32_t>(entry.tables.size()));
        PutText(out, entry.user);
        WriteLe16(out, entry.request ? 1U : 0U);
        if (!entry.request) return;
        PutText(out, entry.request->user);
        WriteLe16(out, static_cast<std::uint16_t>(entry.request->id.size()));
        out.insert(out.end(), entry.request->id.begin(), entry.request->id.end());
        out.insert(out.end(), entry.request->fingerprint.begin(), entry.request->fingerprint.end());
    });
    for (const auto& table : entry.tables) {
        AddSection(out, Section::kTable, [&] {
            out.insert(out.end(), table.epoch.begin(), table.epoch.end());
            WriteLe64(out, table.revision);
            WriteLe64(out, table.commit_time_ms);
            WriteLe32(out, static_cast<std::uint32_t>(table.chunks.size()));
            PutText(out, table.name);
        });
        for (const auto& chunk : table.chunks)
            AddSection(out, Section::kChunk, [&] {
                WriteLe64(out, static_cast<std::uint64_t>(chunk.coord.x));
                WriteLe64(out, static_cast<std::uint64_t>(chunk.coord.y));
                WriteLe64(out, static_cast<std::uint64_t>(chunk.coord.z));
                WriteLe64(out, chunk.before_revision);
                out.insert(out.end(), chunk.frame.begin(), chunk.frame.end());
            });
    }
    if (out.size() > kMaxWriteEntryBytes) Refuse("entry is too large");
    return out;
}

WriteEntry DecodeWriteEntry(std::span<const std::uint8_t> payload) {
    if (payload.size() > kMaxWriteEntryBytes) Damaged("entry is too large");
    Reader input(payload);
    if (!std::ranges::equal(input.Take(kMagic.size()), kMagic) || input.U16() != kVersion || input.U16() != 0U)
        Damaged("invalid header");
    WriteEntry entry;
    bool commit = false;
    std::size_t tables = 0U;
    std::size_t chunks = 0U;
    while (input.left() != 0U) {
        const auto type = input.U16();
        const auto flags = input.U16();
        const auto length = input.U32();
        Reader body(input.Take(length));
        if (flags > kRequired) Damaged("unknown section flag");
        switch (static_cast<Section>(type)) {
            case Section::kCommit: {
                if (commit) Damaged("repeated commit");
                commit = true;
                entry.txn = body.U64();
                entry.created_ms = body.U64();
                tables = body.U32();
                entry.user = body.Text();
                const auto present = body.U16();
                if (present > 1U) Damaged("invalid request flag");
                if (present == 1U) {
                    auto& request = entry.request.emplace();
                    request.user = body.Text();
                    const auto id = body.Take(body.U16());
                    request.id.assign(id.begin(), id.end());
                    std::ranges::copy(body.Take(request.fingerprint.size()), request.fingerprint.begin());
                }
                body.End();
                break;
            }
            case Section::kTable: {
                if (chunks != 0U || entry.tables.size() == tables || tables > kMaxWriteEntryTables)
                    Damaged("unexpected table");
                auto& table = entry.tables.emplace_back();
                std::ranges::copy(body.Take(table.epoch.size()), table.epoch.begin());
                table.revision = body.U64();
                table.commit_time_ms = body.U64();
                chunks = body.U32();
                table.name = body.Text();
                body.End();
                break;
            }
            case Section::kChunk: {
                if (chunks == 0U || length <= kChunkHeaderBytes) Damaged("unexpected chunk");
                --chunks;
                auto& chunk = entry.tables.back().chunks.emplace_back();
                chunk.coord.x = static_cast<std::int64_t>(body.U64());
                chunk.coord.y = static_cast<std::int64_t>(body.U64());
                chunk.coord.z = static_cast<std::int64_t>(body.U64());
                chunk.before_revision = body.U64();
                const auto frame = body.Take(length - kChunkHeaderBytes);
                chunk.frame.assign(frame.begin(), frame.end());
                break;
            }
            default:
                // A newer writer marks what an older member may ignore.
                if (flags == kRequired) Damaged("unknown required section");
                break;
        }
    }
    if (!commit || chunks != 0U || entry.tables.size() != tables) Damaged("missing section");
    try {
        Check(entry);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
    return entry;
}

bool IsWriteEntry(const DirectoryLogEntry& entry) noexcept {
    return entry.payload.size() >= kMagic.size() &&
        std::ranges::equal(kMagic, std::span(entry.payload).first(kMagic.size()));
}

namespace {
void Check(const MaintenanceEntry& entry) {
    constexpr auto kLast = std::numeric_limits<std::uint64_t>::max();
    if (entry.name.empty() || entry.name.size() > kMaxTextBytes) Refuse("table name is out of range");
    if (entry.chunks.size() > kMaxCollectedChunks || entry.chunks.empty() != (entry.before != 0U))
        Refuse("maintenance is either one compaction or a collection");
    if (entry.revision == 0U || entry.revision >= kLast - entry.chunks.size() || entry.before > entry.revision ||
            entry.before == 1U)
        Refuse("maintenance revision is out of range");
    for (std::size_t i = 0U; i < entry.chunks.size(); ++i) {
        const auto& chunk = entry.chunks[i];
        if (i != 0U && !(entry.chunks[i - 1U].coord < chunk.coord)) Refuse("chunks are out of order");
        if (chunk.version == 0U || chunk.version >= entry.revision) Refuse("a collected chunk has a later version");
    }
}
}  // namespace

std::vector<std::uint8_t> EncodeMaintenanceEntry(const MaintenanceEntry& entry) {
    Check(entry);
    Bytes out(kMaintenanceMagic.begin(), kMaintenanceMagic.end());
    WriteLe16(out, kVersion);
    WriteLe16(out, 0U);
    out.insert(out.end(), entry.epoch.begin(), entry.epoch.end());
    WriteLe64(out, entry.revision);
    WriteLe64(out, entry.before);
    WriteLe32(out, static_cast<std::uint32_t>(entry.chunks.size()));
    PutText(out, entry.name);
    for (const auto& chunk : entry.chunks) {
        WriteLe64(out, static_cast<std::uint64_t>(chunk.coord.x));
        WriteLe64(out, static_cast<std::uint64_t>(chunk.coord.y));
        WriteLe64(out, static_cast<std::uint64_t>(chunk.coord.z));
        WriteLe64(out, chunk.version);
        WriteLe64(out, chunk.commit_time_ms);
    }
    return out;
}

MaintenanceEntry DecodeMaintenanceEntry(std::span<const std::uint8_t> payload) {
    Reader input(payload);
    if (!std::ranges::equal(input.Take(kMaintenanceMagic.size()), kMaintenanceMagic) || input.U16() != kVersion ||
            input.U16() != 0U)
        Damaged("invalid maintenance header");
    MaintenanceEntry entry;
    std::ranges::copy(input.Take(entry.epoch.size()), entry.epoch.begin());
    entry.revision = input.U64();
    entry.before = input.U64();
    const auto count = input.U32();
    if (count > kMaxCollectedChunks) Damaged("too many collected chunks");
    entry.name = input.Text();
    entry.chunks.reserve(count);
    for (std::size_t i = 0U; i < count; ++i) {
        auto& chunk = entry.chunks.emplace_back();
        chunk.coord.x = static_cast<std::int64_t>(input.U64());
        chunk.coord.y = static_cast<std::int64_t>(input.U64());
        chunk.coord.z = static_cast<std::int64_t>(input.U64());
        chunk.version = input.U64();
        chunk.commit_time_ms = input.U64();
    }
    input.End();
    try {
        Check(entry);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
    return entry;
}

bool IsMaintenanceEntry(const DirectoryLogEntry& entry) noexcept {
    return entry.payload.size() >= kMaintenanceMagic.size() &&
        std::ranges::equal(kMaintenanceMagic, std::span(entry.payload).first(kMaintenanceMagic.size()));
}

namespace {
void Check(const DefinitionEntry& entry) {
    using Action = DefinitionEntry::Action;
    if (entry.name.empty() || entry.name.size() > kMaxTextBytes) Refuse("table name is out of range");
    if (entry.action != Action::kCreate && entry.action != Action::kAlter && entry.action != Action::kDrop)
        Refuse("unknown definition change");
    if ((entry.revision == 0U) != (entry.action == Action::kCreate) ||
            entry.revision == std::numeric_limits<std::uint64_t>::max())
        Refuse("definition revision is out of range");
    if (entry.manifest.empty() != (entry.action == Action::kDrop) || entry.manifest.size() > kMaxWriteEntryBytes / 2U)
        Refuse("table manifest is out of range");
    const bool versions = entry.schema_before != 0U &&
        (entry.schema_after == entry.schema_before || entry.schema_after == entry.schema_before + 1U);
    if (entry.action == Action::kAlter ? !versions : entry.schema_before != 0U || entry.schema_after != 0U)
        Refuse("schema versions are out of range");
}
}  // namespace

std::vector<std::uint8_t> EncodeDefinitionEntry(const DefinitionEntry& entry) {
    Check(entry);
    Bytes out(kDefinitionMagic.begin(), kDefinitionMagic.end());
    WriteLe16(out, kVersion);
    WriteLe16(out, static_cast<std::uint16_t>(entry.action));
    out.insert(out.end(), entry.epoch.begin(), entry.epoch.end());
    WriteLe64(out, entry.revision);
    WriteLe64(out, entry.schema_before);
    WriteLe64(out, entry.schema_after);
    PutText(out, entry.name);
    WriteLe32(out, static_cast<std::uint32_t>(entry.manifest.size()));
    out.insert(out.end(), entry.manifest.begin(), entry.manifest.end());
    return out;
}

DefinitionEntry DecodeDefinitionEntry(std::span<const std::uint8_t> payload) {
    Reader input(payload);
    if (!std::ranges::equal(input.Take(kDefinitionMagic.size()), kDefinitionMagic) || input.U16() != kVersion)
        Damaged("invalid definition header");
    DefinitionEntry entry;
    entry.action = static_cast<DefinitionEntry::Action>(input.U16());
    std::ranges::copy(input.Take(entry.epoch.size()), entry.epoch.begin());
    entry.revision = input.U64();
    entry.schema_before = input.U64();
    entry.schema_after = input.U64();
    entry.name = input.Text();
    const auto manifest = input.Take(input.U32());
    entry.manifest.assign(manifest.begin(), manifest.end());
    input.End();
    try {
        Check(entry);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
    return entry;
}

bool IsDefinitionEntry(const DirectoryLogEntry& entry) noexcept {
    return entry.payload.size() >= kDefinitionMagic.size() &&
        std::ranges::equal(kDefinitionMagic, std::span(entry.payload).first(kDefinitionMagic.size()));
}

void CheckTableEntry(const DirectoryLogEntry& entry) {
    if (IsMaintenanceEntry(entry)) (void)DecodeMaintenanceEntry(entry.payload);
    else if (IsDefinitionEntry(entry)) (void)DecodeDefinitionEntry(entry.payload);
    else (void)DecodeWriteEntry(entry.payload);
}

}  // namespace chunkdb
