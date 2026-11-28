#include "feed_slot_records.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <set>
#include <stdexcept>

#include "chunk_store_internal.hpp"
#include "checkpoint.hpp"
#include "statement_control.hpp"
#include "chunkdb/crc32.hpp"
#include "store_manifest.hpp"
#include "user_registry.hpp"

namespace chunkdb {
namespace {
constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'S', 'L'};
constexpr std::size_t kFixedBytes = 4U + 2U + 2U + 16U + 8U + 4U + 4U;
constexpr std::size_t kMaxRecordsBytes = 1024U * 1024U;
constexpr std::size_t kMaxSlots = 1024U;
// Versions 1 to 3 are earlier development layouts. Version 4 carries the table
// dimensionality, the filter format and an optional owner for each slot.
constexpr std::uint16_t kVersion = 4U;
constexpr std::uint8_t kFilterHeaderFlag = 1U;
// Each slot with the area flag gives its count of areas before them; without
// this flag the area flag means one area. Written only when a slot has several.
constexpr std::uint8_t kAreaCountHeaderFlag = 2U;
// Every slot has a channel count when any slot has a channel filter.
constexpr std::uint8_t kChannelsHeaderFlag = 0x8U;
constexpr std::uint8_t kOwnerFlag = 64U;
constexpr std::uint8_t kResyncFlag = 128U;
constexpr unsigned kSlotFlags = 1U | 2U | 4U | 8U | 16U | 32U | kOwnerFlag | kResyncFlag;

[[noreturn]] void BadRecords(const std::string& why) {
    throw std::runtime_error("invalid chunkdb.slots: " + why);
}
// Whether the records give each slot's count of areas: only when one has several.
bool CountsAreas(const FeedSlotRecords& records) {
    return std::any_of(records.slots.begin(), records.slots.end(), [](const auto& slot) { return slot.filters.areas.size() > 1U; });
}
bool HasChannels(const FeedSlotRecords& records) {
    return std::any_of(records.slots.begin(), records.slots.end(), [](const auto& slot) { return !slot.filters.channels.empty(); });
}
void ValidateRecords(const FeedSlotRecords& records) {
    if (records.dims != 2U && records.dims != 3U) BadRecords("dimensionality");
    if (std::all_of(records.epoch.begin(), records.epoch.end(), [](auto b) { return b == 0U; }))
        BadRecords("zero epoch");
    if (records.slots.size() > kMaxSlots) BadRecords("too many slot records");
    std::set<std::string> names;
    std::size_t encoded_size = kFixedBytes;
    const std::size_t count_bytes = CountsAreas(records) ? 1U : 0U;
    const std::size_t channel_count_bytes = HasChannels(records) ? 1U : 0U;
    for (const auto& slot : records.slots) {
        RequireValidFeedSlotName(slot.name);
        if (!names.insert(slot.name).second) BadRecords("duplicate name");
        if (slot.written > records.durable_watermark) BadRecords("position above durable watermark");
        if (slot.schema_filter_lost && !slot.lost) BadRecords("schema loss without lost state");
        if (slot.resync && slot.lost) BadRecords("resync on a lost slot");
        if (slot.filters.areas.size() > kMaxFeedAreas) BadRecords("too many filter areas");
        for (const auto& area : slot.filters.areas) {
            if (area.dims != records.dims) BadRecords("filter dimensionality differs from table");
            if (area.dims == 2U && (area.first.z != 0 || area.last.z != 0)) BadRecords("inactive filter coordinate");
            if (area.first.x > area.last.x || area.first.y > area.last.y ||
                (area.dims == 3U && area.first.z > area.last.z)) BadRecords("reversed filter area");
        }
        // One set of areas has one record, so equal filters compare equal.
        auto sorted = slot.filters.areas;
        SortFeedAreas(sorted);
        if (sorted != slot.filters.areas) BadRecords("filter areas are not ordered and distinct");
        if (slot.filters.column_ids) {
            if (slot.filters.column_ids->empty() || slot.filters.column_ids->size() > kMaxColumnsPerTable)
                BadRecords("projection size");
            std::set<std::uint32_t> ids;
            for (const auto id : *slot.filters.column_ids)
                if (id == 0U || !ids.insert(id).second) BadRecords("zero or duplicate projection id");
        }
        if (slot.owner && !IsValidUserName(*slot.owner)) BadRecords("owner is not a user name");
        const auto& channels = slot.filters.channels;
        if (channels.size() > kMaxFeedChannels) BadRecords("too many filter channels");
        if (!std::is_sorted(channels.begin(), channels.end()) || std::adjacent_find(channels.begin(), channels.end()) != channels.end())
            BadRecords("filter channels are not ordered and distinct");
        for (const auto& channel : channels) {
            if (!IsValidFeedChannel(channel)) BadRecords("invalid filter channel");
            encoded_size += 1U + channel.size();
        }
        encoded_size += 12U + slot.name.size() + (slot.filters.areas.empty() ? 0U : count_bytes + 16U * records.dims * slot.filters.areas.size()) +
            (slot.filters.column_ids ? slot.filters.column_ids->size() * 4U : 0U) + channel_count_bytes +
            (slot.owner ? 1U + slot.owner->size() : 0U);
        if (encoded_size > kMaxRecordsBytes) BadRecords("size");
    }
}
}  // namespace

void RequireValidFeedSlotName(std::string_view name) {
    if (name.empty() || name.size() > 63U) throw std::invalid_argument("slot names are 1 to 63 bytes: [a-z_][a-z0-9_]*");
    for (std::size_t i = 0; i < name.size(); ++i) {
        const char c = name[i];
        if (c == '_' || (c >= 'a' && c <= 'z') || (i > 0U && c >= '0' && c <= '9')) continue;
        throw std::invalid_argument("slot names are 1 to 63 bytes: [a-z_][a-z0-9_]*");
    }
}

void RequireValidFeedSlotOwner(std::string_view owner) {
    if (!IsValidUserName(owner)) throw std::invalid_argument("slot owners are user names, 1 to 63 bytes: [a-z_][a-z0-9_]*");
}

std::vector<std::uint8_t> SerializeFeedSlotRecords(const FeedSlotRecords& records) {
    ValidateRecords(records);
    std::vector<std::uint8_t> bytes(kMagic.begin(), kMagic.end());
    const bool extended = records.filter_format || std::any_of(records.slots.begin(), records.slots.end(),
        [](const auto& slot) { return !slot.filters.empty() || slot.schema_filter_lost; });
    const bool counted = CountsAreas(records);
    const bool has_channels = HasChannels(records);
    WriteLe16(bytes, kVersion);
    bytes.push_back(records.dims);
    bytes.push_back(static_cast<std::uint8_t>((extended ? kFilterHeaderFlag : 0U) | (counted ? kAreaCountHeaderFlag : 0U) |
        (has_channels ? kChannelsHeaderFlag : 0U)));
    bytes.insert(bytes.end(), records.epoch.begin(), records.epoch.end());
    WriteLe64(bytes, records.durable_watermark);
    WriteLe32(bytes, static_cast<std::uint32_t>(records.slots.size()));
    for (const auto& slot : records.slots) {
        bytes.push_back(static_cast<std::uint8_t>(slot.name.size()));
        const auto flags = (slot.lost ? 1U : 0U) | (!slot.filters.areas.empty() ? 2U : 0U) |
            (slot.filters.column_ids ? 4U : 0U) | (slot.filters.no_before ? 8U : 0U) |
            (slot.filters.chunks ? 16U : 0U) | (slot.schema_filter_lost ? 32U : 0U) | (slot.owner ? kOwnerFlag : 0U) | (slot.resync ? kResyncFlag : 0U);
        bytes.push_back(static_cast<std::uint8_t>(flags));
        WriteLe16(bytes, static_cast<std::uint16_t>(slot.filters.column_ids ? slot.filters.column_ids->size() : 0U));
        WriteLe64(bytes, slot.written);
        bytes.insert(bytes.end(), slot.name.begin(), slot.name.end());
        if (counted && !slot.filters.areas.empty()) bytes.push_back(static_cast<std::uint8_t>(slot.filters.areas.size()));
        for (const auto& area : slot.filters.areas) {
            WriteLe64(bytes, std::bit_cast<std::uint64_t>(area.first.x));
            WriteLe64(bytes, std::bit_cast<std::uint64_t>(area.first.y));
            if (records.dims == 3U) WriteLe64(bytes, std::bit_cast<std::uint64_t>(area.first.z));
            WriteLe64(bytes, std::bit_cast<std::uint64_t>(area.last.x));
            WriteLe64(bytes, std::bit_cast<std::uint64_t>(area.last.y));
            if (records.dims == 3U) WriteLe64(bytes, std::bit_cast<std::uint64_t>(area.last.z));
        }
        if (slot.filters.column_ids)
            for (const auto id : *slot.filters.column_ids) WriteLe32(bytes, id);
        if (has_channels) {
            bytes.push_back(static_cast<std::uint8_t>(slot.filters.channels.size()));
            for (const auto& channel : slot.filters.channels) {
                bytes.push_back(static_cast<std::uint8_t>(channel.size()));
                bytes.insert(bytes.end(), channel.begin(), channel.end());
            }
        }
        if (slot.owner) {
            bytes.push_back(static_cast<std::uint8_t>(slot.owner->size()));
            bytes.insert(bytes.end(), slot.owner->begin(), slot.owner->end());
        }
    }
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

namespace {
FeedSlotRecords ParseRecords(const std::vector<std::uint8_t>& bytes, const StoreId& epoch,
    std::optional<std::uint8_t> expected_dims) {
    if (bytes.size() < kFixedBytes || bytes.size() > kMaxRecordsBytes) BadRecords("size");
    const auto version = ReadLe16(bytes, 4U);
    if (!std::equal(kMagic.begin(), kMagic.end(), bytes.begin())) BadRecords("magic");
    if (version >= 1U && version < kVersion) throw EarlierDevelopmentFormatError();
    if (version != kVersion || (bytes[6U] != 2U && bytes[6U] != 3U) ||
        (bytes[7U] & ~(kFilterHeaderFlag | kAreaCountHeaderFlag | kChannelsHeaderFlag)) != 0U)
        BadRecords("magic, version or reserved field");
    // Area counts belong to the filter format.
    const bool counted = (bytes[7U] & kAreaCountHeaderFlag) != 0U;
    if (counted && (bytes[7U] & kFilterHeaderFlag) == 0U) BadRecords("area counts without the filter format");
    const bool has_channels = (bytes[7U] & kChannelsHeaderFlag) != 0U;
    if (has_channels && (bytes[7U] & kFilterHeaderFlag) == 0U) BadRecords("channel counts without the filter format");
    if (expected_dims && *expected_dims != bytes[6U]) BadRecords("dimensionality differs from table");
    const auto crc_at = bytes.size() - 4U;
    if (ReadLe32(bytes, crc_at) != Crc32(bytes.data(), crc_at)) BadRecords("checksum");
    FeedSlotRecords records;
    std::copy_n(bytes.begin() + 8, records.epoch.size(), records.epoch.begin());
    if (records.epoch != epoch) BadRecords("epoch differs from table");
    records.durable_watermark = ReadLe64(bytes, 24U);
    records.filter_format = (bytes[7U] & kFilterHeaderFlag) != 0U;
    records.dims = bytes[6U];
    const auto count = ReadLe32(bytes, 32U);
    if (count > kMaxSlots) BadRecords("too many slot records");
    std::size_t at = 36U;
    for (std::uint32_t i = 0; i < count; ++i) {
        if (crc_at - at < 12U) BadRecords("truncated slot record");
        const auto length = bytes[at];
        const auto flags = bytes[at + 1U];
        const auto columns = ReadLe16(bytes, at + 2U);
        if ((flags & ~kSlotFlags) != 0U ||
            ((flags & 4U) == 0U && columns != 0U) || ((flags & 4U) != 0U && columns == 0U) ||
            columns > kMaxColumnsPerTable) BadRecords("slot flags or projection count");
        if (crc_at - at - 12U < length) BadRecords("truncated slot name");
        records.slots.push_back(FeedSlotRecord{
            .name = std::string(bytes.begin() + static_cast<std::ptrdiff_t>(at + 12U),
                                bytes.begin() + static_cast<std::ptrdiff_t>(at + 12U + length)),
            .written = ReadLe64(bytes, at + 4U),
            .lost = (flags & 1U) != 0U,
            .filters = {.no_before = (flags & 8U) != 0U, .chunks = (flags & 16U) != 0U},
            .schema_filter_lost = (flags & 32U) != 0U,
            .resync = (flags & kResyncFlag) != 0U,
        });
        at += 12U + length;
        auto& slot = records.slots.back();
        if ((flags & 2U) != 0U) {
            std::size_t areas = 1U;
            if (counted) {
                if (crc_at - at < 1U) BadRecords("truncated filter area count");
                areas = bytes[at++];
                if (areas == 0U || areas > kMaxFeedAreas) BadRecords("filter area count");
            }
            if ((crc_at - at) / (16U * records.dims) < areas) BadRecords("truncated filter area");
            const auto coordinate = [&] {
                const auto value = std::bit_cast<std::int64_t>(ReadLe64(bytes, at)); at += 8U; return value;
            };
            slot.filters.areas.reserve(areas);
            for (std::size_t j = 0U; j < areas; ++j) {
                FeedArea area;
                area.dims = records.dims;
                area.first.x = coordinate(); area.first.y = coordinate();
                if (records.dims == 3U) area.first.z = coordinate();
                area.last.x = coordinate(); area.last.y = coordinate();
                if (records.dims == 3U) area.last.z = coordinate();
                slot.filters.areas.push_back(area);
            }
        }
        if ((flags & 4U) != 0U) {
            if (crc_at - at < static_cast<std::size_t>(columns) * 4U) BadRecords("truncated projection ids");
            slot.filters.column_ids.emplace(); slot.filters.column_ids->reserve(columns);
            for (std::uint16_t j = 0U; j < columns; ++j, at += 4U) slot.filters.column_ids->push_back(ReadLe32(bytes, at));
        }
        if (has_channels) {
            if (crc_at - at < 1U) BadRecords("truncated filter channel count");
            const std::size_t channels = bytes[at++];
            if (channels > kMaxFeedChannels) BadRecords("filter channel count");
            slot.filters.channels.reserve(channels);
            for (std::size_t j = 0U; j < channels; ++j) {
                if (crc_at - at < 1U) BadRecords("truncated filter channel length");
                const std::size_t size = bytes[at++];
                if (size == 0U || size > kMaxFeedChannelBytes) BadRecords("filter channel length");
                if (crc_at - at < size) BadRecords("truncated filter channel");
                slot.filters.channels.emplace_back(bytes.begin() + static_cast<std::ptrdiff_t>(at),
                                                    bytes.begin() + static_cast<std::ptrdiff_t>(at + size));
                at += size;
            }
        }
        if ((flags & kOwnerFlag) != 0U) {
            if (crc_at - at < 1U || crc_at - at - 1U < bytes[at]) BadRecords("truncated slot owner");
            slot.owner.emplace(bytes.begin() + static_cast<std::ptrdiff_t>(at + 1U),
                               bytes.begin() + static_cast<std::ptrdiff_t>(at + 1U + bytes[at]));
            at += 1U + bytes[at];
        }
    }
    if (at != crc_at) BadRecords("trailing bytes");
    if (!records.filter_format && std::any_of(records.slots.begin(), records.slots.end(),
        [](const auto& slot) { return !slot.filters.empty() || slot.schema_filter_lost; }))
        BadRecords("filter capability flag is absent");
    ValidateRecords(records);
    return records;
}
}  // namespace

FeedSlotRecords ParseFeedSlotRecords(const std::vector<std::uint8_t>& bytes, const StoreId& epoch) {
    return ParseRecords(bytes, epoch, {});
}
FeedSlotRecords ParseFeedSlotRecords(const std::vector<std::uint8_t>& bytes, const StoreId& epoch,
    std::uint8_t expected_dims) {
    return ParseRecords(bytes, epoch, expected_dims);
}

std::optional<FeedSlotRecords> ReadFeedSlotRecords(const std::filesystem::path& dir, const StoreId& epoch) {
    const auto path = dir / kFeedSlotsFileName;
    std::error_code ec;
    if (!std::filesystem::exists(path, ec)) {
        if (ec) throw std::runtime_error("cannot inspect " + path.string() + ": " + ec.message());
        return std::nullopt;
    }
    const auto size = std::filesystem::file_size(path, ec);
    if (ec) throw std::runtime_error("cannot size " + path.string() + ": " + ec.message());
    if (size > kMaxRecordsBytes) BadRecords("size");
    return ParseFeedSlotRecords(LoadFile(path), epoch);
}

std::optional<FeedSlotRecords> ReadFeedSlotRecords(const std::filesystem::path& dir, const StoreId& epoch,
    std::uint8_t expected_dims) {
    auto records = ReadFeedSlotRecords(dir, epoch);
    if (records && records->dims != expected_dims) BadRecords("dimensionality differs from table");
    return records;
}

void WriteFeedSlotRecords(const std::filesystem::path& dir, const FeedSlotRecords& records, bool* published) {
    AtomicWrite(dir / kFeedSlotsFileName, SerializeFeedSlotRecords(records), true, true, published, nullptr, true,
        EnterStatementDecision);
}

}  // namespace chunkdb
