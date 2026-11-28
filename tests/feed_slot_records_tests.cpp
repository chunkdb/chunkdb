#include <cassert>
#include <functional>

#include "feed_slot_records.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "test_utils.hpp"
#include "store_manifest.hpp"

namespace {
using namespace chunkdb;

void Reject(const std::function<void()>& operation) {
    bool threw = false;
    try { operation(); } catch (const std::exception&) { threw = true; }
    assert(threw);
}

void Records() {
    StoreId epoch{};
    epoch[0] = 1U;
    FeedSlotRecords records{epoch, 987U, {{"consumer_1", 123U, false}, {"lost", 456U, true}}};
    const auto bytes = SerializeFeedSlotRecords(records);
    const auto decoded = ParseFeedSlotRecords(bytes, epoch);
    assert(ReadLe16(bytes, 4U) == 4U && bytes[6U] == 2U && bytes[7U] == 0U && !decoded.filter_format);
    assert(decoded.epoch == epoch && decoded.durable_watermark == 987U);
    assert(decoded.slots.size() == 2U && decoded.slots[0].name == "consumer_1");
    assert(decoded.slots[0].written == 123U && !decoded.slots[0].lost);
    assert(decoded.slots[1].written == 456U && decoded.slots[1].lost);
    for (std::size_t size = 0; size < bytes.size(); ++size) {
        auto partial = bytes;
        partial.resize(size);
        Reject([&] { (void)ParseFeedSlotRecords(partial, epoch); });
    }
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        auto corrupt = bytes;
        corrupt[i] ^= 1U;
        Reject([&] { (void)ParseFeedSlotRecords(corrupt, epoch); });
    }
    auto foreign = epoch;
    foreign[0] = 2U;
    Reject([&] { (void)ParseFeedSlotRecords(bytes, foreign); });
    records.slots.push_back(records.slots[0]);
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    records.slots.pop_back();
    records.slots[0].written = 988U;
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    for (const auto name : {"", "1name", "Upper", "a-b", "a.b"})
        Reject([&] { RequireValidFeedSlotName(name); });
    RequireValidFeedSlotName("_valid_123");
    Reject([&] { RequireValidFeedSlotName(std::string(64U, 'a')); });

    chunkdb::test::ScopedTempDir dir("chunkdb-feed-slot-records");
    assert(!ReadFeedSlotRecords(dir.path(), epoch));
    records.slots[0].written = 123U;
    WriteFeedSlotRecords(dir.path(), records);
    assert(ReadFeedSlotRecords(dir.path(), epoch)->slots[0].written == 123U);
    records.slots[0].written = 789U;
    WriteFeedSlotRecords(dir.path(), records);
    assert(ReadFeedSlotRecords(dir.path(), epoch)->slots[0].written == 789U);
}
void Filters() {
    StoreId epoch{}; epoch[0] = 9U;
    FeedSlotRecords records{epoch, UINT64_MAX, {{"filtered", UINT64_MAX, false}}};
    auto& slot = records.slots.front();
    slot.filters = {.areas = {FeedArea{{INT64_MIN, -3}, {INT64_MAX, 7}}},
        .column_ids = std::vector<std::uint32_t>{UINT32_MAX, 2U, 1U}, .no_before = true, .chunks = true};
    const auto bytes = SerializeFeedSlotRecords(records);
    assert(ReadLe16(bytes, 4U) == 4U && bytes[6U] == 2U && bytes[7U] == 1U);
    const auto parsed = ParseFeedSlotRecords(bytes, epoch);
    assert(parsed.filter_format && parsed.slots.front().filters == slot.filters);
    assert(parsed.slots.front().written == UINT64_MAX);
    for (std::size_t at = 0; at < bytes.size(); ++at) {
        auto partial = bytes; partial.resize(at);
        Reject([&] { (void)ParseFeedSlotRecords(partial, epoch); });
        auto corrupt = bytes; corrupt[at] ^= 1U;
        Reject([&] { (void)ParseFeedSlotRecords(corrupt, epoch); });
    }
    const auto reject_checked = [&](std::vector<std::uint8_t> changed) {
        const auto crc = changed.size() - 4U;
        changed.resize(crc); WriteLe32(changed, Crc32(changed.data(), changed.size()));
        Reject([&] { (void)ParseFeedSlotRecords(changed, epoch); });
    };
    auto malformed = bytes; malformed[37U] |= 128U | 1U; reject_checked(malformed); // resync on a lost slot
    malformed = bytes; malformed[38U] = 0U; malformed[39U] = 0U; reject_checked(malformed);
    malformed = bytes; malformed[37U] |= 32U; reject_checked(malformed); // loss reason requires lost
    const auto area_at = 36U + 12U + slot.name.size();
    const auto ids_at = area_at + 32U;
    malformed = bytes;
    std::fill_n(malformed.begin() + static_cast<std::ptrdiff_t>(ids_at), 4U, 0U); reject_checked(malformed);
    malformed = bytes;
    std::copy_n(malformed.begin() + static_cast<std::ptrdiff_t>(ids_at), 4U,
        malformed.begin() + static_cast<std::ptrdiff_t>(ids_at + 4U)); reject_checked(malformed);
    malformed = bytes;
    std::swap_ranges(malformed.begin() + static_cast<std::ptrdiff_t>(area_at),
        malformed.begin() + static_cast<std::ptrdiff_t>(area_at + 8U),
        malformed.begin() + static_cast<std::ptrdiff_t>(area_at + 16U)); reject_checked(malformed);
    auto defaults = parsed; defaults.slots.clear();
    assert(SerializeFeedSlotRecords(defaults)[7U] == 1U); // Preserve the filtered-record capability.
    slot.lost = true; slot.schema_filter_lost = true;
    assert(ParseFeedSlotRecords(SerializeFeedSlotRecords(records), epoch).slots.front().schema_filter_lost);
    slot.lost = false; Reject([&] { (void)SerializeFeedSlotRecords(records); }); slot.lost = true;
    slot.filters.column_ids = std::vector<std::uint32_t>{0U}; Reject([&] { (void)SerializeFeedSlotRecords(records); });
    slot.filters.column_ids = std::vector<std::uint32_t>{1U, 1U}; Reject([&] { (void)SerializeFeedSlotRecords(records); });
    slot.filters.column_ids = std::vector<std::uint32_t>{}; Reject([&] { (void)SerializeFeedSlotRecords(records); });
    slot.filters.column_ids.reset(); slot.filters.areas = {FeedArea{{1, 0}, {0, 0}}};
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
}

void Checksum(std::vector<std::uint8_t>& bytes) {
    assert(bytes.size() >= 4U);
    bytes.resize(bytes.size() - 4U);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
}

// A slot with several areas sets header flag 0x2, and each slot with areas
// then gives their count; with at most one area per slot the layout is the
// one without counts. Areas are ordered and distinct, at most 64.
void SeveralAreas() {
    StoreId epoch{}; epoch[0] = 5U;
    FeedSlotRecords records{epoch, 9U, {{"one", 9U, false}, {"several", 9U, false}, {"whole", 9U, false}}, true};
    records.slots[0].filters.areas = {FeedArea{{5, 5}, {6, 6}}};
    records.slots[1].filters.areas = {FeedArea{{-4, -4}, {-3, -3}}, FeedArea{{0, 0}, {1, 1}}, FeedArea{{0, 0}, {2, 2}}};
    const auto bytes = SerializeFeedSlotRecords(records);
    assert(bytes[7U] == 3U);
    assert(bytes.size() == 40U + (12U + 3U + 1U + 32U) + (12U + 7U + 1U + 3U * 32U) + (12U + 5U));
    const auto parsed = ParseFeedSlotRecords(bytes, epoch, 2U);
    for (std::size_t i = 0U; i < records.slots.size(); ++i) assert(parsed.slots[i].filters == records.slots[i].filters);
    for (std::size_t at = 0; at < bytes.size(); ++at) {
        auto partial = bytes; partial.resize(at);
        Reject([&] { (void)ParseFeedSlotRecords(partial, epoch); });
    }
    const auto count_at = 36U + 12U + 3U;
    assert(bytes[count_at] == 1U && bytes[count_at + 1U + 32U + 12U + 7U] == 3U);
    for (const auto count : {0U, 2U, 65U}) {
        auto bad = bytes; bad[count_at] = static_cast<std::uint8_t>(count); Checksum(bad);
        Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); });
    }
    auto bad = bytes; bad[7U] = 2U; Checksum(bad);
    Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); }); // Counts belong to the filter format.
    // Swapped areas are out of order.
    bad = bytes;
    const auto several_at = count_at + 1U + 32U + 12U + 7U + 1U;
    std::swap_ranges(bad.begin() + static_cast<std::ptrdiff_t>(several_at), bad.begin() + static_cast<std::ptrdiff_t>(several_at + 32U),
        bad.begin() + static_cast<std::ptrdiff_t>(several_at + 32U));
    Checksum(bad);
    Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); });
    auto& several = records.slots[1].filters.areas;
    std::swap(several[0], several[1]);
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    several[0] = several[1];
    Reject([&] { (void)SerializeFeedSlotRecords(records); }); // Repeated.
    several.clear();
    for (std::int64_t i = 0; i < 65; ++i) several.push_back(FeedArea{{i, i}, {i, i}});
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    several.pop_back();
    assert(ParseFeedSlotRecords(SerializeFeedSlotRecords(records), epoch).slots[1].filters.areas.size() == 64U);
    several.resize(1U);
    const auto single = SerializeFeedSlotRecords(records);
    assert(single[7U] == 1U && single.size() == 40U + (12U + 3U + 32U) + (12U + 7U + 32U) + (12U + 5U));
    assert(ParseFeedSlotRecords(single, epoch).slots[1].filters == records.slots[1].filters);
}

void Dimensions() {
    StoreId epoch{}; epoch[0] = 4U;
    FeedSlotRecords records{epoch, UINT64_MAX, {{"space", UINT64_MAX, true}}, true, 3U};
    auto& slot = records.slots.front();
    slot.filters = {.areas = {FeedArea{{INT64_MIN, -9, INT64_MIN}, {INT64_MAX, 9, INT64_MAX}, 3U}},
        .column_ids = std::vector<std::uint32_t>{7U, 1U}, .no_before = true, .chunks = true};
    slot.schema_filter_lost = true;
    const auto bytes = SerializeFeedSlotRecords(records);
    assert(bytes.size() == 40U + 12U + slot.name.size() + 48U + 8U);
    assert(bytes[6U] == 3U && bytes[7U] == 1U);
    const auto parsed = ParseFeedSlotRecords(bytes, epoch, 3U);
    assert(parsed.dims == 3U && parsed.filter_format);
    assert(parsed.slots.front().filters == slot.filters && parsed.slots.front().schema_filter_lost);
    assert(ParseFeedSlotRecords(bytes, epoch).slots.front().filters == slot.filters);
    Reject([&] { (void)ParseFeedSlotRecords(bytes, epoch, 2U); });
    Reject([&] { (void)ParseFeedSlotRecords(bytes, epoch, 4U); });
    for (std::size_t size = 0U; size < bytes.size(); ++size) {
        auto truncated = bytes; truncated.resize(size);
        Reject([&] { (void)ParseFeedSlotRecords(truncated, epoch, 3U); });
    }
    const auto reject_checked = [&](std::vector<std::uint8_t> bad) {
        Checksum(bad); Reject([&] { (void)ParseFeedSlotRecords(bad, epoch, 3U); });
    };
    for (const auto dims : {0U, 1U, 4U, 255U}) {
        auto bad = bytes; bad[6U] = static_cast<std::uint8_t>(dims); reject_checked(bad);
    }
    auto bad = bytes; bad[6U] = 2U; Checksum(bad);
    Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); }); // Extra active-axis bytes cannot become a 2D filter.
    bad = bytes; bad[7U] = 0U; reject_checked(bad);
    bad = bytes; bad[7U] |= 4U; reject_checked(bad);
    const auto area = 36U + 12U + slot.name.size();
    bad = bytes;
    std::swap_ranges(bad.begin() + static_cast<std::ptrdiff_t>(area + 16U),
        bad.begin() + static_cast<std::ptrdiff_t>(area + 24U),
        bad.begin() + static_cast<std::ptrdiff_t>(area + 40U));
    reject_checked(bad); // Z must be ordered independently of X and Y.
    for (const auto tag : {1U, 2U, 3U}) {
        bad = bytes; bad[4U] = static_cast<std::uint8_t>(tag); Checksum(bad);
        bool earlier = false;
        try { (void)ParseFeedSlotRecords(bad, epoch); }
        catch (const EarlierDevelopmentFormatError&) { earlier = true; }
        assert(earlier);
    }
    slot.filters.areas[0].first.z = 0; slot.filters.areas[0].last.z = 0;
    assert(ParseFeedSlotRecords(SerializeFeedSlotRecords(records), epoch, 3U).slots.front().filters == slot.filters);
    slot.filters.areas[0].dims = 2U;
    Reject([&] { (void)SerializeFeedSlotRecords(records); }); // Zero Z still has explicit arity.
    records.dims = 2U;
    slot.filters.areas[0].first.z = 1;
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    slot.filters.areas[0].first.z = 0; slot.filters.areas[0].last.z = 1;
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    slot.filters.areas[0].dims = 3U;
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    records.dims = 3U;
    slot.filters.areas[0].first.z = 2;
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    slot.filters.areas.clear();
    const auto no_area = SerializeFeedSlotRecords(records);
    assert(ParseFeedSlotRecords(no_area, epoch, 3U).dims == 3U);
    Reject([&] { (void)ParseFeedSlotRecords(no_area, epoch, 2U); });
    test::ScopedTempDir directory("chunkdb-dimensional-slot-records");
    WriteFeedSlotRecords(directory.path(), records);
    assert(ReadFeedSlotRecords(directory.path(), epoch, 3U)->dims == 3U);
    Reject([&] { (void)ReadFeedSlotRecords(directory.path(), epoch, 2U); });
    const auto original = LoadFile(directory.path() / kFeedSlotsFileName);
    records.dims = 1U;
    Reject([&] { WriteFeedSlotRecords(directory.path(), records); });
    assert(LoadFile(directory.path() / kFeedSlotsFileName) == original);
}

void AdmissionBounds() {
    StoreId epoch{}; epoch[0] = 5U;
    FeedSlotRecords records{epoch, 0U, {}};
    auto bytes = SerializeFeedSlotRecords(records);
    for (std::size_t at = 32U; at < 36U; ++at) bytes[at] = 0xffU;
    Checksum(bytes);
    Reject([&] { (void)ParseFeedSlotRecords(bytes, epoch); });
    bytes.resize(1024U * 1024U + 1U, 0U);
    Reject([&] { (void)ParseFeedSlotRecords(bytes, epoch); });
    for (std::size_t i = 0U; i < 1024U; ++i) {
        FeedSlotRecord slot{"slot_" + std::to_string(i), 0U, false};
        slot.filters.column_ids.emplace();
        for (std::uint32_t id = 1U; id <= 1024U; ++id) slot.filters.column_ids->push_back(id);
        records.slots.push_back(std::move(slot));
    }
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    records.slots.assign(1025U, {"a", 0U, false});
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
}

// Version 4 records an optional owner for each slot next to the dimensionality
// and the filter format; a slot without an owner reads back without one.
void Owners() {
    StoreId epoch{}; epoch[0] = 6U;
    FeedSlotRecords records{epoch, 10U, {{"owned", 4U, false}, {"unowned", 5U, false}}};
    records.slots[0].owner = "alice";
    const auto bytes = SerializeFeedSlotRecords(records);
    assert(ReadLe16(bytes, 4U) == 4U && bytes[6U] == 2U && bytes[7U] == 0U);
    const auto parsed = ParseFeedSlotRecords(bytes, epoch, 2U);
    assert(!parsed.filter_format && parsed.slots[0].owner == "alice" && !parsed.slots[1].owner);
    assert(parsed.slots[0].written == 4U && parsed.slots[1].written == 5U);
    for (std::size_t at = 0; at < bytes.size(); ++at) {
        auto partial = bytes; partial.resize(at);
        Reject([&] { (void)ParseFeedSlotRecords(partial, epoch); });
        auto corrupt = bytes; corrupt[at] ^= 1U;
        Reject([&] { (void)ParseFeedSlotRecords(corrupt, epoch); });
    }
    const auto reject_checked = [&](std::vector<std::uint8_t> changed) {
        Checksum(changed); Reject([&] { (void)ParseFeedSlotRecords(changed, epoch); });
    };
    const auto owner_at = 36U + 12U + records.slots[0].name.size();
    auto malformed = bytes; malformed[7U] = 2U; reject_checked(malformed); // unknown header flag
    malformed = bytes; malformed[37U] |= 8U; reject_checked(malformed); // filter without the filter format
    malformed = bytes; malformed[37U] |= 128U | 1U; reject_checked(malformed); // resync on a lost slot
    malformed = bytes; malformed[owner_at] = 0U; reject_checked(malformed); // empty owner
    malformed = bytes; malformed[owner_at + 1U] = 'A'; reject_checked(malformed); // not a user name
    malformed = bytes; malformed[owner_at] = 64U; reject_checked(malformed); // owner past the record
    malformed = bytes; malformed[4U] = 5U; reject_checked(malformed);
    for (const auto tag : {1U, 2U, 3U}) {
        malformed = bytes; malformed[4U] = static_cast<std::uint8_t>(tag); Checksum(malformed);
        bool earlier = false;
        try { (void)ParseFeedSlotRecords(malformed, epoch); }
        catch (const EarlierDevelopmentFormatError&) { earlier = true; }
        assert(earlier);
    }

    records.slots[1].filters.no_before = true;
    const auto filtered = SerializeFeedSlotRecords(records);
    assert(ReadLe16(filtered, 4U) == 4U && filtered[7U] == 1U);
    const auto both = ParseFeedSlotRecords(filtered, epoch);
    assert(both.filter_format && both.slots[0].owner == "alice" && both.slots[1].filters.no_before);
    // A slot a restore or swap moved reads back as needing resync.
    records.slots[0].resync = true;
    const auto moved = SerializeFeedSlotRecords(records);
    assert((moved[37U] & 128U) != 0U);
    const auto resyncing = ParseFeedSlotRecords(moved, epoch);
    assert(resyncing.slots[0].resync && !resyncing.slots[1].resync && resyncing.slots[0].owner == "alice");
    records.slots[0].lost = true;
    Reject([&] { (void)SerializeFeedSlotRecords(records); });
    records.slots[0].lost = false; records.slots[0].resync = false;
    auto unowned = parsed; unowned.slots.erase(unowned.slots.begin());
    const auto plain = SerializeFeedSlotRecords(unowned);
    assert(ReadLe16(plain, 4U) == 4U && !ParseFeedSlotRecords(plain, epoch).slots[0].owner);

    FeedSlotRecords space{epoch, 3U, {{"space", 3U, false}}, true, 3U};
    space.slots[0].owner = "bob";
    space.slots[0].filters.areas = {FeedArea{{-1, -2, -3}, {1, 2, 3}, 3U}};
    space.slots[0].filters.column_ids = std::vector<std::uint32_t>{2U};
    const auto spatial = SerializeFeedSlotRecords(space);
    assert(spatial.size() == 40U + 12U + 5U + 48U + 4U + 1U + 3U);
    const auto spatial_parsed = ParseFeedSlotRecords(spatial, epoch, 3U);
    assert(spatial_parsed.slots[0].owner == "bob" && spatial_parsed.slots[0].filters == space.slots[0].filters);
    for (std::size_t size = 0U; size < spatial.size(); ++size) {
        auto truncated = spatial; truncated.resize(size);
        Reject([&] { (void)ParseFeedSlotRecords(truncated, epoch, 3U); });
    }

    for (const auto owner : {"", "Alice", "1user", "a-b"}) {
        records.slots[0].owner = owner;
        Reject([&] { (void)SerializeFeedSlotRecords(records); });
        Reject([&] { RequireValidFeedSlotOwner(owner); });
    }
    records.slots[0].owner = std::string(64U, 'a'); Reject([&] { (void)SerializeFeedSlotRecords(records); });
    records.slots[0].owner = std::string(63U, 'a');
    assert(ParseFeedSlotRecords(SerializeFeedSlotRecords(records), epoch).slots[0].owner->size() == 63U);

    // Owner bytes count toward the record size limit.
    FeedSlotRecords large{epoch, 0U, {}};
    for (std::size_t i = 0U; i < 1024U; ++i) {
        FeedSlotRecord slot{"slot_" + std::to_string(i), 0U, false};
        slot.filters.column_ids.emplace();
        for (std::uint32_t id = 1U; id <= 239U; ++id) slot.filters.column_ids->push_back(id);
        large.slots.push_back(std::move(slot));
    }
    const auto fits = SerializeFeedSlotRecords(large);
    assert(fits.size() <= 1024U * 1024U);
    const auto room = 1024U * 1024U - fits.size();
    std::size_t owned = 0U;
    for (auto& slot : large.slots) {
        if (owned > room) break;
        slot.owner = std::string(63U, 'o');
        owned += 64U;
    }
    Reject([&] { (void)SerializeFeedSlotRecords(large); });
}

void Channels() {
    StoreId epoch{}; epoch[0] = 6U;
    FeedSlotRecords records{epoch, 9U, {{"all", 0U, false}, {"filtered", 9U, false}}, true};
    const auto legacy = SerializeFeedSlotRecords(records);
    auto& slot = records.slots[1];
    slot.filters.channels = {"a", "b"};
    const auto bytes = SerializeFeedSlotRecords(records);
    assert(bytes[7U] == 0x9U && bytes.size() == legacy.size() + 6U);
    const auto parsed = ParseFeedSlotRecords(bytes, epoch);
    assert(parsed.slots[0].filters.empty() && parsed.slots[1].filters == slot.filters);
    assert(SerializeFeedSlotRecords(parsed) == bytes);

    // The first record has a zero count; the second carries two one-byte names.
    const auto at = 36U + 12U + 3U + 1U + 12U + 8U;
    assert(bytes[at] == 2U && bytes[at + 1U] == 1U && bytes[at + 3U] == 1U);
    auto bad = bytes; bad[7U] = 0x8U; Checksum(bad);
    Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); });
    bad = bytes; bad[at] = 65U; Checksum(bad);
    Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); });
    for (const auto size : {0U, 2U, 64U}) {
        bad = bytes; bad[at + 3U] = static_cast<std::uint8_t>(size); Checksum(bad);
        Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); });
    }
    for (const auto channel : {'A', 'a'}) {
        bad = bytes; bad[at + 4U] = static_cast<std::uint8_t>(channel); Checksum(bad);
        Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); });
    }
    bad = bytes; std::swap(bad[at + 2U], bad[at + 4U]); Checksum(bad);
    Reject([&] { (void)ParseFeedSlotRecords(bad, epoch); });
    slot.filters.channels.clear();
    assert(SerializeFeedSlotRecords(records) == legacy);

    slot.filters.channels = {std::string(63U, 'a'), "events.1"};
    slot.filters.areas = {FeedArea{{0, 0}, {1, 1}}, FeedArea{{2, 2}, {3, 3}}};
    slot.filters.column_ids = std::vector<std::uint32_t>{1U};
    slot.owner = "bot";
    const auto combined = SerializeFeedSlotRecords(records);
    assert(combined[7U] == 0xBU);
    const auto copy = ParseFeedSlotRecords(combined, epoch);
    assert(copy.slots[1].filters == slot.filters && copy.slots[1].owner == slot.owner);
}

}  // namespace

int main() { Records(); Filters(); SeveralAreas(); Dimensions(); AdmissionBounds(); Owners(); Channels(); }
