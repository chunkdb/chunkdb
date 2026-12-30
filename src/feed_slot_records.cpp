#include "feed_slot_records.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <limits>
#include <set>
#include <stdexcept>

#include "chunk_store_internal.hpp"
#include "checkpoint.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "chunkdb/crc32.hpp"
#include "feed_slot_partitions.hpp"
#include "chunkdb/file_layout.hpp"
#include "store_manifest.hpp"
#include "user_registry.hpp"

namespace chunkdb {

std::optional<WalArchiveSegmentName> ParseWalArchiveSegmentName(std::string_view name, std::uint8_t dims) {
    if (!name.starts_with("C_") || !name.ends_with(".wal")) return std::nullopt;
    const auto stem = name.substr(0U, name.size() - 4U);
    const auto dot = stem.find('.');
    const auto dash = dot == std::string_view::npos ? dot : stem.find('-', dot + 1U);
    const auto revision = [](std::string_view digits, std::uint64_t& value) {
        if (digits.empty() || digits.front() == '0') return false;
        const auto end = digits.data() + digits.size();
        const auto parsed = std::from_chars(digits.data(), end, value);
        return parsed.ec == std::errc{} && parsed.ptr == end;
    };
    WalArchiveSegmentName result;
    if (dash == std::string_view::npos || !ParseChunkFileStem(stem.substr(0U, dot), dims, &result.coord) ||
        !revision(stem.substr(dot + 1U, dash - dot - 1U), result.first) ||
        !revision(stem.substr(dash + 1U), result.last) || result.last < result.first)
        return std::nullopt;
    return result;
}

std::optional<WalArchiveSegmentName> ParseFeedArchiveWalName(std::string_view name, std::uint8_t dims) {
    if (const auto segment = ParseWalArchiveSegmentName(name, dims)) return segment;
    if (name.starts_with("C_") && name.ends_with(".wal"))
        throw std::runtime_error("invalid feed archive WAL name: " + std::string(name));
    return std::nullopt;
}

namespace {
constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'S', 'L'};
constexpr std::size_t kFixedBytes = 4U + 2U + 2U + 16U + 8U + 4U + 4U;
constexpr std::size_t kMaxSlots = 1024U;
constexpr std::size_t kMaxOwnerBytes = 63U;
// Versions 1 to 3 are earlier development layouts. Version 4 carries the table
// dimensionality, the filter format and an optional owner for each slot.
constexpr std::uint16_t kVersion = 4U;
constexpr std::uint8_t kFilterHeaderFlag = 1U;
// Each slot with the area flag gives its count of areas before them; without
// this flag the area flag means one area. Written only when a slot has several.
constexpr std::uint8_t kAreaCountHeaderFlag = 2U;
// Every slot record ends with its partition count (docs/design/SLOT_PARTITIONS.md).
constexpr std::uint8_t kPartitionHeaderFlag = 4U;
constexpr std::uint8_t kPartitionResyncFlag = 1U;
// Every slot has a channel count when any slot has a channel filter.
constexpr std::uint8_t kChannelsHeaderFlag = 0x8U;
constexpr std::uint8_t kOwnerFlag = 64U;
constexpr std::uint8_t kResyncFlag = 128U;
constexpr unsigned kSlotFlags = 1U | 2U | 4U | 8U | 16U | 32U | kOwnerFlag | kResyncFlag;

// The bytes one slot record takes in chunkdb.slots.
// `counts_areas`: the records give each slot's count of areas (header flag 0x2).
std::size_t SlotRecordBytes(const FeedSlotRecord& slot, std::uint8_t dims, bool counts_areas, bool partition_format, bool has_channels,
    bool reserve_owner = false) {
    const auto owner_bytes = slot.owner ? 1U + slot.owner->size() : (reserve_owner ? 1U + kMaxOwnerBytes : 0U);
    std::size_t channel_bytes = has_channels ? 1U : 0U;
    for (const auto& channel : slot.filters.channels) channel_bytes += 1U + channel.size();
    return 12U + slot.name.size() +
        (slot.filters.areas.empty() ? 0U : (counts_areas ? 1U : 0U) + 16U * dims * slot.filters.areas.size()) +
        (slot.filters.column_ids ? slot.filters.column_ids->size() * 4U : 0U) + channel_bytes + owner_bytes +
        (partition_format ? 2U + 9U * slot.partitions.size() : 0U);
}
bool PartitionFormat(const FeedSlotRecords& records) {
    return records.partition_format || std::any_of(records.slots.begin(), records.slots.end(),
        [](const auto& slot) { return !slot.partitions.empty(); });
}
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
    const bool partition_format = PartitionFormat(records);
    std::set<std::string> names;
    std::size_t encoded_size = kFixedBytes;
    const bool counts_areas = CountsAreas(records);
    const bool has_channels = HasChannels(records);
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
        for (const auto& channel : channels)
            if (!IsValidFeedChannel(channel)) BadRecords("invalid filter channel");
        if (!slot.partitions.empty()) {
            if (slot.partitions.size() < 2U || slot.partitions.size() > kMaxFeedSlotPartitions) BadRecords("partition count");
            auto lowest = std::numeric_limits<std::uint64_t>::max();
            bool resync = false;
            for (const auto& partition : slot.partitions) {
                if (partition.written > records.durable_watermark) BadRecords("partition position above durable watermark");
                lowest = std::min(lowest, partition.written);
                resync = resync || partition.resync;
            }
            if (lowest != slot.written) BadRecords("slot position is not its lowest partition position");
            if (resync != slot.resync) BadRecords("slot resync differs from its partitions");
        }
        encoded_size += SlotRecordBytes(slot, records.dims, counts_areas, partition_format, has_channels);
        if (encoded_size > kMaxFeedSlotRecordsBytes) BadRecords("size");
    }
}
}  // namespace

bool ApplyFeedSlotDecisions(FeedSlotRecords& records, const std::vector<FeedSlotDecision>& decisions) {
    bool changed = false;
    auto& slots = records.slots;
    // Decisions mostly come in record order, so each search starts at the slot
    // of the one before it.
    auto from = slots.begin();
    for (const auto& decision : decisions) {
        const auto named = [&](const FeedSlotRecord& slot) { return slot.name == decision.name; };
        auto slot = std::find_if(from, slots.end(), named);
        if (slot == slots.end()) {
            slot = std::find_if(slots.begin(), from, named);
            if (slot == from) continue;
        }
        from = slot;
        if (slot->lost) continue;
        if (decision.partition && (decision.lost || *decision.partition >= slot->partitions.size()))
            throw std::runtime_error("a decision for feed slot " + slot->name + " names partition " +
                                     std::to_string(*decision.partition) + ", which it cannot apply to");
        if (decision.lost) {
            MarkFeedSlotRecordLost(*slot);
            changed = true;
            continue;
        }
        if (decision.position > records.durable_watermark)
            throw std::runtime_error("a decision moves feed slot " + slot->name + " to " +
                                     std::to_string(decision.position) + ", above the frontier " +
                                     std::to_string(records.durable_watermark));
        std::vector<std::uint16_t> held;
        if (decision.partition) held.push_back(*decision.partition);
        // An acknowledgement past the position follows the resync a watch sent first.
        changed = AdvanceFeedSlotRecord(*slot, held, decision.position) || changed;
    }
    return changed;
}

void RequireValidFeedSlotName(std::string_view name) {
    if (name.empty() || name.size() > 63U) throw std::invalid_argument("slot names are 1 to 63 bytes: [a-z_][a-z0-9_]*");
    for (std::size_t i = 0; i < name.size(); ++i) {
        const char c = name[i];
        if (c == '_' || (c >= 'a' && c <= 'z') || (i > 0U && c >= '0' && c <= '9')) continue;
        throw std::invalid_argument("slot names are 1 to 63 bytes: [a-z_][a-z0-9_]*");
    }
}

void RequireUserFeedSlotName(std::string_view name) {
    RequireValidFeedSlotName(name);
    if (name.starts_with(kReservedFeedSlotPrefix))
        throw std::invalid_argument("slot names that begin with chunkdb_ are reserved for the server");
}

void RequireFeedSlotRoom(const FeedSlotRecords& records, const FeedSlotRecord& slot) {
    if (records.slots.size() >= kMaxSlots) throw std::out_of_range("a table has at most 1024 slots");
    const bool partition_format = PartitionFormat(records) || !slot.partitions.empty();
    const bool counts_areas = CountsAreas(records) || slot.filters.areas.size() > 1U;
    const bool has_channels = HasChannels(records) || !slot.filters.channels.empty();
    std::size_t bytes = kFixedBytes + SlotRecordBytes(slot, records.dims, counts_areas, partition_format, has_channels, true);
    for (const auto& existing : records.slots)
        bytes += SlotRecordBytes(existing, records.dims, counts_areas, partition_format, has_channels, true);
    if (bytes > kMaxFeedSlotRecordsBytes)
        throw std::out_of_range("a table's slot records take at most 1048576 bytes, and this slot would bring them to " +
                                std::to_string(bytes) + " bytes including owner reservations");
}

void RequireFeedSlotOwnerRoom(const FeedSlotRecords& records) {
    const bool counted = CountsAreas(records), partitioned = PartitionFormat(records), has_channels = HasChannels(records);
    std::size_t bytes = kFixedBytes;
    for (const auto& slot : records.slots) bytes += SlotRecordBytes(slot, records.dims, counted, partitioned, has_channels);
    if (bytes > kMaxFeedSlotRecordsBytes)
        throw std::out_of_range("cannot record the slot owner: the table's slot records would exceed 1048576 bytes");
}

void RequireValidFeedSlotOwner(std::string_view owner) {
    if (!IsValidUserName(owner)) throw std::invalid_argument("slot owners are user names, 1 to 63 bytes: [a-z_][a-z0-9_]*");
}

std::vector<std::uint8_t> SerializeFeedSlotRecords(const FeedSlotRecords& records) {
    ValidateRecords(records);
    std::vector<std::uint8_t> bytes(kMagic.begin(), kMagic.end());
    const bool extended = records.filter_format || std::any_of(records.slots.begin(), records.slots.end(),
        [](const auto& slot) { return !slot.filters.empty() || slot.schema_filter_lost; });
    const bool partitioned = PartitionFormat(records);
    const bool counted = CountsAreas(records);
    const bool has_channels = HasChannels(records);
    WriteLe16(bytes, kVersion);
    bytes.push_back(records.dims);
    bytes.push_back(static_cast<std::uint8_t>((extended ? kFilterHeaderFlag : 0U) | (counted ? kAreaCountHeaderFlag : 0U) |
        (partitioned ? kPartitionHeaderFlag : 0U) | (has_channels ? kChannelsHeaderFlag : 0U)));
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
        if (partitioned) {
            WriteLe16(bytes, static_cast<std::uint16_t>(FeedSlotPartitionCount(slot.partitions)));
            for (const auto& partition : slot.partitions) {
                WriteLe64(bytes, partition.written);
                bytes.push_back(partition.resync ? kPartitionResyncFlag : 0U);
            }
        }
    }
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

namespace {
FeedSlotRecords ParseRecords(const std::vector<std::uint8_t>& bytes, const StoreId& epoch,
    std::optional<std::uint8_t> expected_dims) {
    if (bytes.size() < kFixedBytes || bytes.size() > kMaxFeedSlotRecordsBytes) BadRecords("size");
    const auto version = ReadLe16(bytes, 4U);
    if (!std::equal(kMagic.begin(), kMagic.end(), bytes.begin())) BadRecords("magic");
    if (version >= 1U && version < kVersion) throw EarlierDevelopmentFormatError();
    if (version != kVersion || (bytes[6U] != 2U && bytes[6U] != 3U) ||
        (bytes[7U] & ~(kFilterHeaderFlag | kAreaCountHeaderFlag | kPartitionHeaderFlag | kChannelsHeaderFlag)) != 0U)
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
    records.partition_format = (bytes[7U] & kPartitionHeaderFlag) != 0U;
    records.dims = bytes[6U];
    const auto count = ReadLe32(bytes, 32U);
    if (count > kMaxSlots) BadRecords("too many slot records");
    std::size_t at = 36U;
    for (std::uint32_t i = 0; i < count; ++i) {
        if (crc_at - at < 12U) BadRecords("truncated slot record");
        const auto length = bytes[at];
        if (length == 0U || length > 63U) BadRecords("slot name length");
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
            if (crc_at - at < 1U) BadRecords("truncated slot owner length");
            const auto owner_length = bytes[at];
            if (owner_length == 0U || owner_length > kMaxOwnerBytes) BadRecords("slot owner length");
            if (crc_at - at - 1U < owner_length) BadRecords("truncated slot owner");
            slot.owner.emplace(bytes.begin() + static_cast<std::ptrdiff_t>(at + 1U),
                               bytes.begin() + static_cast<std::ptrdiff_t>(at + 1U + owner_length));
            at += 1U + owner_length;
        }
        if (records.partition_format) {
            if (crc_at - at < 2U) BadRecords("truncated partition count");
            const auto partitions = ReadLe16(bytes, at);
            at += 2U;
            if (partitions == 0U || partitions > kMaxFeedSlotPartitions) BadRecords("partition count");
            if (partitions > 1U) {
                if ((crc_at - at) / 9U < partitions) BadRecords("truncated partitions");
                slot.partitions.reserve(partitions);
                for (std::uint16_t j = 0U; j < partitions; ++j, at += 9U) {
                    const auto partition_flags = bytes[at + 8U];
                    if ((partition_flags & ~kPartitionResyncFlag) != 0U) BadRecords("partition flags");
                    slot.partitions.push_back({ReadLe64(bytes, at), (partition_flags & kPartitionResyncFlag) != 0U});
                }
            }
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
    try {
        const auto bytes = ReadOptionalRegularFile(dir / kFeedSlotsFileName, kMaxFeedSlotRecordsBytes, "slot records");
        if (!bytes) return std::nullopt;
        return ParseFeedSlotRecords(*bytes, epoch);
    } catch (const FileSizeLimitError&) {
        BadRecords("size");
    }
}

std::optional<FeedSlotRecords> ReadFeedSlotRecords(const std::filesystem::path& dir, const StoreId& epoch,
    std::uint8_t expected_dims) {
    auto records = ReadFeedSlotRecords(dir, epoch);
    if (records && records->dims != expected_dims) BadRecords("dimensionality differs from table");
    return records;
}

void WriteFeedSlotRecords(const std::filesystem::path& dir, const FeedSlotRecords& records, bool* published, bool* write_started) {
    if (write_started) *write_started = false;
    const auto bytes = SerializeFeedSlotRecords(records);
    // Crash tests stop a slot record change before and after its replace.
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SLOT_RECORDS_BEFORE_REPLACE_ONCE");
    if (write_started) *write_started = true;
    AtomicWrite(dir / kFeedSlotsFileName, bytes, true, true, published, nullptr, true, EnterStatementDecision,
        "CHUNKDB_FAILPOINT_CRASH_SLOT_RECORDS_AFTER_REPLACE_ONCE");
}

}  // namespace chunkdb
