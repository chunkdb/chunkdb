#include "replication_write_entry.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>

#include "chunk_store_internal.hpp"
#include "chunkdb/feed_slots.hpp"
#include "feed_slot_partitions.hpp"
#include "migrations_records.hpp"
#include "replication_directory_log.hpp"
#include "store_manifest.hpp"
#include "table_part.hpp"
#include "users.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'M', 'W'};
constexpr std::array<std::uint8_t, 4> kMaintenanceMagic{'C', 'K', 'M', 'X'};
constexpr std::array<std::uint8_t, 4> kDefinitionMagic{'C', 'K', 'M', 'D'};
constexpr std::array<std::uint8_t, 4> kSlotProgressMagic{'C', 'K', 'M', 'S'};
constexpr std::uint16_t kVersion = 1U;
// Version 1 held one table and was never released.
constexpr std::uint16_t kDefinitionVersion = 2U;
constexpr std::uint16_t kRequired = 1U;
constexpr std::size_t kChunkHeaderBytes = 32U;
constexpr std::size_t kMaxTextBytes = 255U;

enum class Section : std::uint16_t { kCommit = 1U, kTable = 2U, kChunk = 3U };
enum class ChangeSection : std::uint16_t {
    kHeader = 1U,
    kTable = 2U,
    kName = 3U,
    kSlot = 4U,
    kUsers = 5U,
    kMigration = 6U,
    kFeatures = 7U,
    kRanges = 8U,
};

[[noreturn]] void Refuse(const char* detail) {
    throw std::invalid_argument(std::string("replicated write: ") + detail);
}

[[noreturn]] void Damaged(const std::string& detail) {
    throw std::runtime_error("replicated write entry: " + detail);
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

template <class Type, class Fill>
void AddSection(Bytes& out, Type type, const Fill& fill) {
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
constexpr auto kLastRevision = std::numeric_limits<std::uint64_t>::max();

void CheckName(std::string_view name, const char* detail) {
    if (name.empty() || name.size() > kMaxTextBytes) Refuse(detail);
}

void PutEpoch(Bytes& out, const StoreId& epoch) { out.insert(out.end(), epoch.begin(), epoch.end()); }

void PutBlock(Bytes& out, std::span<const std::uint8_t> bytes) {
    WriteLe32(out, static_cast<std::uint32_t>(bytes.size()));
    out.insert(out.end(), bytes.begin(), bytes.end());
}

StoreId TakeEpoch(Reader& input) {
    StoreId epoch{};
    std::ranges::copy(input.Take(epoch.size()), epoch.begin());
    return epoch;
}

Bytes TakeBlock(Reader& input) {
    const auto raw = input.Take(input.U32());
    return {raw.begin(), raw.end()};
}

void Check(const ChangeTable& table) {
    using Action = ChangeTable::Action;
    CheckName(table.name, "table name is out of range");
    if (table.action != Action::kCreate && table.action != Action::kAlter && table.action != Action::kDrop)
        Refuse("unknown definition change");
    if (table.manifest.empty() != (table.action == Action::kDrop)) Refuse("table manifest is out of range");
    if (table.action != Action::kAlter) {
        if (table.aspects != 0U || table.revision != 0U || table.schema_before != 0U || table.schema_after != 0U)
            Refuse("only an ALTER has aspects, a revision and schema versions");
        return;
    }
    if (table.aspects == 0U || (table.aspects & ~(kChangeColumns | kChangeIndexes)) != 0)
        Refuse("unknown aspect of an ALTER");
    if (table.revision == 0U || table.revision == kLastRevision) Refuse("definition revision is out of range");
    if (table.schema_before == 0U || table.schema_after < table.schema_before ||
            (table.schema_after != table.schema_before && (table.aspects & kChangeColumns) == 0) ||
            table.schema_after - table.schema_before > table.revision)
        Refuse("schema versions are out of range");
}

void Check(const ChangeSlot& slot) {
    using Action = ChangeSlot::Action;
    CheckName(slot.name, "slot name is out of range");
    if (slot.action != Action::kCreate && slot.action != Action::kDrop && slot.action != Action::kOwner)
        Refuse("unknown slot change");
    if (slot.record.empty() != (slot.action == Action::kDrop)) Refuse("slot record is out of range");
    if ((slot.position == 0U && slot.action == Action::kCreate) || slot.position == kLastRevision)
        Refuse("slot position is out of range");
}

void Check(const ChangeEntry& entry) {
    if (entry.user.size() > kMaxTextBytes) Refuse("user is too long");
    if (entry.tables.empty() && entry.names.empty() && entry.slots.empty() && !entry.users && !entry.migration &&
            entry.features == 0U && !entry.ranges)
        Refuse("the entry changes nothing");
    if (entry.tables.size() > kMaxChangeTables) Refuse("too many tables");
    if (entry.slots.size() > kMaxChangeSlots) Refuse("too many slots");
    if (entry.names.size() > 2U) Refuse("too many names");
    bool frees_name = !entry.names.empty();
    for (std::size_t i = 0U; i < entry.tables.size(); ++i) {
        const auto& table = entry.tables[i];
        if (i != 0U && !(entry.tables[i - 1U].epoch < table.epoch)) Refuse("tables are out of order");
        Check(table);
        if (table.action == ChangeTable::Action::kDrop) frees_name = true;
    }
    for (const auto& name : entry.names) {
        CheckName(name.old_name, "table name is out of range");
        CheckName(name.new_name, "table name is out of range");
        if (name.old_name == name.new_name) Refuse("a table keeps its name");
    }
    if (entry.names.size() == 2U) {
        const auto& first = entry.names[0];
        const auto& second = entry.names[1];
        if (!(first.epoch < second.epoch)) Refuse("names are out of order");
        if (first.old_name != second.new_name || first.new_name != second.old_name)
            Refuse("two tables do not exchange their names");
    }
    if ((frees_name && entry.version_floor == 0U) || entry.version_floor == kLastRevision)
        Refuse("version floor is out of range");
    for (std::size_t i = 0U; i < entry.slots.size(); ++i) {
        const auto& slot = entry.slots[i];
        if (i != 0U && !(std::tie(entry.slots[i - 1U].epoch, entry.slots[i - 1U].name) < std::tie(slot.epoch, slot.name)))
            Refuse("slots are out of order");
        Check(slot);
    }
    if (entry.users) {
        const auto& users = entry.users->users;
        if (users.empty()) Refuse("no user changes");
        for (std::size_t i = 0U; i < users.size(); ++i) {
            CheckName(users[i].name, "user name is out of range");
            if (i != 0U && !(users[i - 1U].name < users[i].name)) Refuse("users are out of order");
            if (users[i].record && users[i].record->empty()) Refuse("a user has no record");
        }
    }
    if (entry.migration) {
        CheckName(entry.migration->name, "migration name is out of range");
        if (entry.migration->user.size() > kMaxTextBytes) Refuse("user is too long");
        if (entry.migration->applied_ms == 0U || entry.migration->statement.empty())
            Refuse("the migration has no time or statement");
    }
}

// Without the fixed fields. It keeps every length below 32 bits and refuses a
// large entry before it is copied.
std::size_t VariableBytes(const ChangeEntry& entry) {
    std::size_t bytes = 0U;
    for (const auto& table : entry.tables) bytes += table.manifest.size();
    for (const auto& slot : entry.slots) bytes += slot.record.size();
    if (entry.users)
        for (const auto& user : entry.users->users) bytes += user.name.size() + (user.record ? user.record->size() : 0U);
    if (entry.migration) bytes += entry.migration->statement.size();
    if (entry.ranges)
        for (const auto& record : entry.ranges->records) bytes += record.key.size() + (record.body ? record.body->size() : 0U);
    return bytes;
}
}  // namespace

std::vector<std::uint8_t> EncodeChangeEntry(const ChangeEntry& entry) {
    Check(entry);
    const auto variable = VariableBytes(entry);
    if (variable > kMaxWriteEntryBytes) Refuse("entry is too large");
    Bytes out;
    out.reserve(variable + 1024U);
    out.insert(out.end(), kDefinitionMagic.begin(), kDefinitionMagic.end());
    WriteLe16(out, kDefinitionVersion);
    WriteLe16(out, 0U);
    AddSection(out, ChangeSection::kHeader, [&] {
        WriteLe64(out, entry.created_ms);
        WriteLe64(out, entry.version_floor);
        PutText(out, entry.user);
    });
    for (const auto& table : entry.tables)
        AddSection(out, ChangeSection::kTable, [&] {
            WriteLe16(out, static_cast<std::uint16_t>(table.action));
            WriteLe16(out, table.aspects);
            PutEpoch(out, table.epoch);
            WriteLe64(out, table.revision);
            WriteLe64(out, table.schema_before);
            WriteLe64(out, table.schema_after);
            PutText(out, table.name);
            PutBlock(out, table.manifest);
        });
    for (const auto& name : entry.names)
        AddSection(out, ChangeSection::kName, [&] {
            PutEpoch(out, name.epoch);
            PutText(out, name.old_name);
            PutText(out, name.new_name);
        });
    for (const auto& slot : entry.slots)
        AddSection(out, ChangeSection::kSlot, [&] {
            PutEpoch(out, slot.epoch);
            WriteLe16(out, static_cast<std::uint16_t>(slot.action));
            WriteLe64(out, slot.position);
            PutText(out, slot.name);
            PutBlock(out, slot.record);
        });
    if (entry.users)
        AddSection(out, ChangeSection::kUsers, [&] {
            out.insert(out.end(), entry.users->before.begin(), entry.users->before.end());
            out.insert(out.end(), entry.users->after.begin(), entry.users->after.end());
            WriteLe32(out, static_cast<std::uint32_t>(entry.users->users.size()));
            for (const auto& user : entry.users->users) {
                PutText(out, user.name);
                out.push_back(user.record ? 1U : 0U);
                PutBlock(out, user.record ? std::span<const std::uint8_t>(*user.record) : std::span<const std::uint8_t>());
            }
        });
    if (entry.migration)
        AddSection(out, ChangeSection::kMigration, [&] {
            WriteLe32(out, entry.migration->ledger_count);
            WriteLe64(out, entry.migration->applied_ms);
            PutText(out, entry.migration->name);
            PutText(out, entry.migration->user);
            PutBlock(out, crypto::Bytes(entry.migration->statement));
        });
    if (entry.features != 0U) AddSection(out, ChangeSection::kFeatures, [&] { WriteLe32(out, entry.features); });
    if (entry.ranges)
        AddSection(out, ChangeSection::kRanges, [&] {
            const auto ranges = EncodeRangeEntry(*entry.ranges);
            out.insert(out.end(), ranges.begin(), ranges.end());
        });
    if (out.size() > kMaxWriteEntryBytes) Refuse("entry is too large");
    return out;
}

ChangeEntry DecodeChangeEntry(std::span<const std::uint8_t> payload) {
    if (payload.size() > kMaxWriteEntryBytes) Damaged("entry is too large");
    Reader input(payload);
    if (!std::ranges::equal(input.Take(kDefinitionMagic.size()), kDefinitionMagic) ||
            input.U16() != kDefinitionVersion || input.U16() != 0U)
        Damaged("invalid definition header");
    ChangeEntry entry;
    std::uint16_t previous = 0U;
    while (input.left() != 0U) {
        const auto type = input.U16();
        const auto flags = input.U16();
        Reader body(input.Take(input.U32()));
        if (flags > kRequired) Damaged("unknown section flag");
        const auto section = static_cast<ChangeSection>(type);
        if ((previous == 0U) != (section == ChangeSection::kHeader) || type < previous)
            Damaged("sections are out of order");
        const bool repeated = type == std::exchange(previous, type);
        if (type > static_cast<std::uint16_t>(ChangeSection::kRanges)) {
            // A newer writer marks what an older member may ignore.
            if (flags == kRequired) Damaged("unknown required section");
            continue;
        }
        if (flags != kRequired) Damaged("a known section is not required");
        if (repeated && section != ChangeSection::kTable && section != ChangeSection::kName &&
                section != ChangeSection::kSlot)
            Damaged("repeated section");
        switch (section) {
            case ChangeSection::kHeader:
                entry.created_ms = body.U64();
                entry.version_floor = body.U64();
                entry.user = body.Text();
                break;
            case ChangeSection::kTable: {
                if (entry.tables.size() == kMaxChangeTables) Damaged("too many tables");
                auto& table = entry.tables.emplace_back();
                table.action = static_cast<ChangeTable::Action>(body.U16());
                table.aspects = body.U16();
                table.epoch = TakeEpoch(body);
                table.revision = body.U64();
                table.schema_before = body.U64();
                table.schema_after = body.U64();
                table.name = body.Text();
                table.manifest = TakeBlock(body);
                break;
            }
            case ChangeSection::kName: {
                if (entry.names.size() == 2U) Damaged("too many names");
                auto& name = entry.names.emplace_back();
                name.epoch = TakeEpoch(body);
                name.old_name = body.Text();
                name.new_name = body.Text();
                break;
            }
            case ChangeSection::kSlot: {
                if (entry.slots.size() == kMaxChangeSlots) Damaged("too many slots");
                auto& slot = entry.slots.emplace_back();
                slot.epoch = TakeEpoch(body);
                slot.action = static_cast<ChangeSlot::Action>(body.U16());
                slot.position = body.U64();
                slot.name = body.Text();
                slot.record = TakeBlock(body);
                break;
            }
            case ChangeSection::kUsers: {
                auto& users = entry.users.emplace();
                std::ranges::copy(body.Take(users.before.size()), users.before.begin());
                std::ranges::copy(body.Take(users.after.size()), users.after.begin());
                const auto count = body.U32();
                for (std::size_t i = 0U; i < count; ++i) {
                    auto& user = users.users.emplace_back();
                    user.name = body.Text();
                    const auto present = body.Integer(1U);
                    auto record = TakeBlock(body);
                    if (present > 1U || (present == 0U && !record.empty())) Damaged("invalid user flag");
                    if (present == 1U) user.record = std::move(record);
                }
                break;
            }
            case ChangeSection::kMigration: {
                auto& migration = entry.migration.emplace();
                migration.ledger_count = static_cast<std::uint32_t>(body.U32());
                migration.applied_ms = body.U64();
                migration.name = body.Text();
                migration.user = body.Text();
                const auto statement = body.Take(body.U32());
                migration.statement.assign(statement.begin(), statement.end());
                break;
            }
            case ChangeSection::kFeatures:
                entry.features = static_cast<std::uint32_t>(body.U32());
                if (entry.features == 0U) Damaged("no feature bits");
                break;
            case ChangeSection::kRanges:
                entry.ranges = DecodeRangeEntry(body.Take(body.left()));
                break;
        }
        body.End();
    }
    try {
        Check(entry);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
    return entry;
}

ChangeUsers MakeChangeUsers(UsersPatch patch) {
    ChangeUsers change;
    change.before = patch.before;
    change.after = patch.after;
    change.users.reserve(patch.users.size());
    for (auto& user : patch.users) {
        auto& changed = change.users.emplace_back();
        changed.name = std::move(user.name);
        if (!user.record.empty()) changed.record = std::move(user.record);
    }
    return change;
}

UsersPatch UsersPatchOf(const ChangeUsers& change) {
    UsersPatch patch;
    patch.before = change.before;
    patch.after = change.after;
    patch.users.reserve(change.users.size());
    for (const auto& user : change.users) {
        auto& changed = patch.users.emplace_back();
        changed.name = user.name;
        if (user.record) changed.record = *user.record;
    }
    return patch;
}

ChangeMigration MakeChangeMigration(std::size_t ledger_count, const MigrationRecord& record) {
    ChangeMigration change;
    change.ledger_count = static_cast<std::uint32_t>(ledger_count);
    change.applied_ms = record.applied_ms;
    change.name = record.name;
    change.user = record.user;
    change.statement = record.statement;
    return change;
}

MigrationRecord RecordOf(const ChangeMigration& change) {
    MigrationRecord record;
    record.name = change.name;
    record.applied_ms = change.applied_ms;
    record.user = change.user;
    record.statement = change.statement;
    return record;
}

std::optional<UsersDigests> UsersDigestsOf(const DirectoryLogEntry& entry) {
    if (!IsDefinitionEntry(entry)) return std::nullopt;
    const auto change = DecodeChangeEntry(entry.payload);
    if (!change.users) return std::nullopt;
    return UsersDigests{.before = change.users->before, .after = change.users->after};
}

void FollowUsers(const DirectoryLogEntry& entry, crypto::Sha256Digest* users) {
    const auto digests = UsersDigestsOf(entry);
    if (!digests) return;
    if (digests->before != *users) Damaged("a change of users does not follow the users before it");
    *users = digests->after;
}

std::optional<RangesDigests> RangesDigestsOf(const DirectoryLogEntry& entry) {
    if (IsRangeEntry(entry)) {
        const auto change = DecodeRangeEntry(entry.payload);
        return RangesDigests{.before = change.before, .after = change.after};
    }
    if (!IsDefinitionEntry(entry)) return std::nullopt;
    const auto change = DecodeChangeEntry(entry.payload);
    if (!change.ranges) return std::nullopt;
    return RangesDigests{.before = change.ranges->before, .after = change.ranges->after};
}

std::uint32_t FeaturesOf(const DirectoryLogEntry& entry) {
    return IsDefinitionEntry(entry) ? DecodeChangeEntry(entry.payload).features : 0U;
}

std::uint64_t EntryVersionOf(const DirectoryLogEntry& /*entry*/) {
    static_assert(kReplicationEntryVersion == 1U, "tell here which kinds and sections need the new version");
    return 1U;
}

std::vector<std::uint8_t> EncodeSlotRecord(const StoreId& epoch, std::uint8_t dims, FeedSlotRecord slot) {
    SetFeedSlotRecordPosition(slot, 0U);
    FeedSlotRecords image;
    image.epoch = epoch;
    image.dims = dims;
    image.slots.push_back(std::move(slot));
    return SerializeFeedSlotRecords(image);
}

std::optional<FeedSlotRecord> DecodeSlotRecord(const ChangeSlot& slot) {
    if (slot.action == ChangeSlot::Action::kDrop) return std::nullopt;
    try {
        auto image = ParseFeedSlotRecords(slot.record, slot.epoch);
        if (image.slots.size() != 1U || image.slots.front().name != slot.name)
            Damaged("the record of a slot names another one");
        auto& record = image.slots.front();
        if (image.durable_watermark != 0U || record.lost || record.resync)
            Damaged("the record of a slot has a state of its own");
        if (slot.action == ChangeSlot::Action::kOwner && !record.owner) Damaged("a change of an owner names none");
        return std::move(record);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
}

namespace {
// The ledger takes less than an entry can hold.
void RequireLedgerRecord(const ChangeEntry& entry) {
    try {
        CheckMigrationRecord(RecordOf(entry.migration.value()));
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
}

// The parts that a migration can have together: a new table, columns, checks and
// options of others, slots of tables that it does not create, and grants. Its
// DROP stands alone, apart from the grants on that table.
void RequireApplicableMigration(const ChangeEntry& entry) {
    using Action = ChangeTable::Action;
    if (!entry.names.empty() || entry.features != 0U)
        Damaged("this version applies no names and no features with a migration");
    std::size_t created = 0U;
    for (const auto& table : entry.tables) {
        if (table.action == Action::kDrop && (entry.tables.size() != 1U || !entry.slots.empty()))
            Damaged("this version applies the DROP of a migration only alone");
        if (table.aspects != 0U && table.aspects != kChangeColumns)
            Damaged("this version applies no change of indexes with a migration");
        if (table.action == Action::kCreate) ++created;
    }
    if (created > 1U) Damaged("this version applies one new table with a migration");
    for (const auto& slot : entry.slots) {
        if (slot.action == ChangeSlot::Action::kOwner) Damaged("this version applies no owner of a slot with a migration");
        if (std::ranges::any_of(entry.tables, [&](const ChangeTable& table) {
                return table.epoch == slot.epoch && table.action != Action::kAlter;
            }))
            Damaged("this version applies no slot of a table that the same migration creates");
    }
    RequireLedgerRecord(entry);
}

// Parts that come or go with their ranges, the rights on a table that goes, and
// the record of a migration that makes or drops a table.
void RequireApplicableParts(const ChangeEntry& entry) {
    using Action = ChangeTable::Action;
    if (!entry.names.empty() || !entry.slots.empty() || entry.features != 0U)
        Damaged("this version changes ranges only with their parts, with users and with a migration");
    if (entry.migration) RequireLedgerRecord(entry);
    if (entry.users && RemovedTables(*entry.ranges).empty())
        Damaged("this version changes users with ranges only for a table that goes");
    for (const auto& table : entry.tables) {
        const auto name = ParsePartName(table.name);
        if (table.action == Action::kAlter || !name) Damaged("this version changes ranges only with new and dropped parts");
        if (table.action == Action::kDrop) continue;
        const auto image = ParseStoreManifest(table.manifest);
        if (image.store_id != table.epoch || !image.part || image.part->range != name->second)
            Damaged("the manifest of a new part belongs to another one");
    }
}

// Without a range record no part comes or goes, or the directories would differ
// from the records.
void RequireNoParts(const ChangeEntry& entry) {
    using Action = ChangeTable::Action;
    for (const auto& table : entry.tables)
        if (table.action != Action::kAlter && ParsePartName(table.name))
            Damaged("a part of a sharded table comes and goes only with its range");
    for (const auto& name : entry.names)
        if (ParsePartName(name.old_name) || ParsePartName(name.new_name))
            Damaged("a part of a sharded table keeps its name");
}

// A statement on a sharded table makes one change to all of its parts. A slot names
// its part by epoch only.
bool ChangesOneShardedTable(const ChangeEntry& entry) {
    if (!entry.names.empty() || entry.users || entry.features != 0U || entry.tables.empty() == entry.slots.empty()) return false;
    if (!entry.slots.empty()) {
        const auto& first = entry.slots.front();
        return first.action != ChangeSlot::Action::kOwner && std::ranges::all_of(entry.slots, [&](const ChangeSlot& slot) {
            return slot.action == first.action && slot.name == first.name;
        });
    }
    const auto& first = entry.tables.front();
    const auto part = ParsePartName(first.name);
    return part && std::ranges::all_of(entry.tables, [&](const ChangeTable& table) {
        const auto other = ParsePartName(table.name);
        return table.action == ChangeTable::Action::kAlter && other && other->first == part->first &&
            table.aspects == first.aspects && table.schema_before == first.schema_before && table.schema_after == first.schema_after;
    });
}

// Without a migration one statement changes one of these.
void RequireApplicableStatement(const ChangeEntry& entry) {
    if (entry.tables.size() + (entry.names.empty() ? 0U : 1U) + entry.slots.size() > 1U && !ChangesOneShardedTable(entry))
        Damaged("this version changes several tables and slots only with a migration or as the parts of one sharded table");
    if (!entry.slots.empty() && entry.users) Damaged("this version changes a slot only alone");
    if (entry.features != 0U) {
        if (!entry.tables.empty() || !entry.names.empty() || !entry.slots.empty() || entry.users)
            Damaged("this version enables features only alone");
        // A member without the feature would refuse later entries that need it.
        if (const auto unknown = entry.features & ~kReplicatedFeatures; unknown != 0U)
            Damaged("this version cannot enable the features " + DescribeFeatures({.incompat = unknown}) +
                " in a group; upgrade this member");
    }
    // A DROP takes the grants on its table away, and a rename moves them. A swap
    // leaves them with the names.
    if (entry.users && ((!entry.tables.empty() && entry.tables.front().action != ChangeTable::Action::kDrop) ||
            entry.names.size() > 1U))
        Damaged("this version changes users only alone, with a DROP, with a rename or with a migration");
    if (entry.tables.empty()) return;
    const auto& table = entry.tables.front();
    if (table.aspects == (kChangeColumns | kChangeIndexes))
        Damaged("this version applies no change of columns and indexes at once");
    if (table.schema_after > table.schema_before && table.schema_after - table.schema_before > 1U)
        Damaged("this version applies several schema versions only with a migration");
}
}  // namespace

void RequireApplicable(const ChangeEntry& entry) {
    if (entry.ranges) {
        RequireApplicableParts(entry);
    } else {
        RequireNoParts(entry);
        if (entry.migration) RequireApplicableMigration(entry);
        else RequireApplicableStatement(entry);
    }
    for (const auto& slot : entry.slots) (void)DecodeSlotRecord(slot);
    if (!entry.users) return;
    // A later version can give a user more than this one knows. A member that
    // stored such a record could not apply it.
    try {
        for (const auto& user : entry.users->users)
            if (user.record) (void)DecodeUserRecord(user.name, *user.record);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
}

bool IsDefinitionEntry(const DirectoryLogEntry& entry) noexcept {
    return entry.payload.size() >= kDefinitionMagic.size() &&
        std::ranges::equal(kDefinitionMagic, std::span(entry.payload).first(kDefinitionMagic.size()));
}

ChangeScope ScopeOf(const ChangeEntry& entry) {
    ChangeScope scope;
    // The bits of the other features are in the directory alone.
    if ((entry.features & kTableScopedFeatures.incompat) != 0U) {
        scope.all = true;
        return scope;
    }
    for (const auto& table : entry.tables) scope.tables.insert(table.epoch);
    for (const auto& name : entry.names) scope.tables.insert(name.epoch);
    for (const auto& slot : entry.slots) scope.tables.insert(slot.epoch);
    return scope;
}

std::optional<ChangeScope> ScopeOfChange(const DirectoryLogEntry& entry) {
    if (IsDefinitionEntry(entry)) return ScopeOf(DecodeChangeEntry(entry.payload));
    if (!IsMaintenanceEntry(entry)) return std::nullopt;
    const auto maintenance = DecodeMaintenanceEntry(entry.payload);
    if (!maintenance.chunks.empty()) return std::nullopt;
    ChangeScope scope;
    scope.tables.insert(maintenance.epoch);
    return scope;
}

namespace {
constexpr std::uint16_t kSlotLost = 1U;

void Check(const SlotProgressEntry& entry) {
    if (entry.tables.empty()) Refuse("no slot moves");
    for (std::size_t i = 0U; i < entry.tables.size(); ++i) {
        const auto& table = entry.tables[i];
        if (i != 0U && !(entry.tables[i - 1U].epoch < table.epoch)) Refuse("tables are out of order");
        CheckName(table.name, "table name is out of range");
        if (table.positions.empty()) Refuse("no slot of a table moves");
        for (std::size_t p = 0U; p < table.positions.size(); ++p) {
            const auto& at = table.positions[p];
            CheckName(at.slot, "slot name is out of range");
            if (p != 0U && !(std::tie(table.positions[p - 1U].slot, table.positions[p - 1U].partition) <
                    std::tie(at.slot, at.partition)))
                Refuse("slot positions are out of order");
            if (at.partition != kWholeSlot && (at.partition >= kMaxFeedSlotPartitions || at.lost))
                Refuse("slot partition is out of range");
            if ((at.position == 0U && !at.lost) || at.position == kLastRevision) Refuse("slot position is out of range");
        }
    }
}
}  // namespace

std::vector<std::uint8_t> EncodeSlotProgressEntry(const SlotProgressEntry& entry) {
    Check(entry);
    Bytes out(kSlotProgressMagic.begin(), kSlotProgressMagic.end());
    WriteLe16(out, kVersion);
    WriteLe16(out, 0U);
    WriteLe32(out, static_cast<std::uint32_t>(entry.tables.size()));
    for (const auto& table : entry.tables) {
        PutEpoch(out, table.epoch);
        PutText(out, table.name);
        WriteLe32(out, static_cast<std::uint32_t>(table.positions.size()));
        for (const auto& at : table.positions) {
            PutText(out, at.slot);
            WriteLe16(out, at.partition);
            WriteLe16(out, at.lost ? kSlotLost : std::uint16_t{0U});
            WriteLe64(out, at.position);
        }
        if (out.size() > kMaxSlotProgressBytes) Refuse("slot progress is too large");
    }
    return out;
}

SlotProgressEntry DecodeSlotProgressEntry(std::span<const std::uint8_t> payload) {
    if (payload.size() > kMaxSlotProgressBytes) Damaged("slot progress is too large");
    Reader input(payload);
    if (!std::ranges::equal(input.Take(kSlotProgressMagic.size()), kSlotProgressMagic) || input.U16() != kVersion ||
            input.U16() != 0U)
        Damaged("invalid slot progress header");
    SlotProgressEntry entry;
    const auto tables = input.U32();
    for (std::size_t i = 0U; i < tables; ++i) {
        auto& table = entry.tables.emplace_back();
        table.epoch = TakeEpoch(input);
        table.name = input.Text();
        const auto positions = input.U32();
        for (std::size_t p = 0U; p < positions; ++p) {
            auto& at = table.positions.emplace_back();
            at.slot = input.Text();
            at.partition = input.U16();
            const auto flags = input.U16();
            if (flags > kSlotLost) Damaged("unknown slot flag");
            at.lost = flags == kSlotLost;
            at.position = input.U64();
        }
    }
    input.End();
    try {
        Check(entry);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
    return entry;
}

bool IsSlotProgressEntry(const DirectoryLogEntry& entry) noexcept {
    return entry.payload.size() >= kSlotProgressMagic.size() &&
        std::ranges::equal(kSlotProgressMagic, std::span(entry.payload).first(kSlotProgressMagic.size()));
}

void CheckTableEntry(const DirectoryLogEntry& entry) {
    if (IsSlotProgressEntry(entry)) (void)DecodeSlotProgressEntry(entry.payload);
    else if (IsMaintenanceEntry(entry)) (void)DecodeMaintenanceEntry(entry.payload);
    else if (IsDefinitionEntry(entry)) RequireApplicable(DecodeChangeEntry(entry.payload));
    else if (IsRangeEntry(entry)) {
        if (ChangesTables(DecodeRangeEntry(entry.payload)))
            Damaged("a sharded table comes and goes only together with its parts");
    }
    else if (IsRangeImportEntry(entry)) Damaged("this version cannot apply a copied piece of a range; upgrade this member");
    else (void)DecodeWriteEntry(entry.payload);
}

}  // namespace chunkdb
