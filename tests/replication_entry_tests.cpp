// The entries of definitions and of slot progress in the replication log
// (docs/storage-format/replication-log.md). They are pure codecs, so no test
// needs a directory or a member.

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "crypto.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "replication_directory_log.hpp"
#include "replication_log_entry.hpp"
#include "replication_write_entry.hpp"
#include "scram.hpp"
#include "users.hpp"

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;

StoreId Epoch(std::uint8_t last) {
    StoreId epoch{};
    epoch[15] = last;
    return epoch;
}

// A codec refuses with one type, so another exception is a defect.
template <class Error, class Call>
bool Refuses(Call&& call) {
    try {
        call();
    } catch (const Error&) {
        return true;
    }
    return false;
}

bool Damaged(std::span<const std::uint8_t> bytes) {
    return Refuses<std::runtime_error>([&] { (void)DecodeChangeEntry(bytes); });
}

bool DamagedProgress(std::span<const std::uint8_t> bytes) {
    return Refuses<std::runtime_error>([&] { (void)DecodeSlotProgressEntry(bytes); });
}

void Add(Bytes& out, std::uint64_t value, std::size_t width) {
    for (std::size_t i = 0U; i < width; ++i) out.push_back(static_cast<std::uint8_t>(value >> (8U * i)));
}

void AddText(Bytes& out, std::string_view text) {
    Add(out, text.size(), 2U);
    out.insert(out.end(), text.begin(), text.end());
}

void AddId(Bytes& out, const StoreId& epoch) { out.insert(out.end(), epoch.begin(), epoch.end()); }

void AddSection(Bytes& out, std::uint16_t type, const Bytes& body, std::uint16_t flags = 1U) {
    Add(out, type, 2U);
    Add(out, flags, 2U);
    Add(out, body.size(), 4U);
    out.insert(out.end(), body.begin(), body.end());
}

// An entry with every part.
ChangeEntry Sample() {
    ChangeEntry entry{.created_ms = 1234U, .version_floor = 99U, .user = "alice"};
    entry.tables = {
        {.action = ChangeTable::Action::kCreate, .epoch = Epoch(1U), .name = "one", .manifest = {1U, 2U, 3U}},
        {.action = ChangeTable::Action::kAlter, .aspects = kChangeColumns | kChangeIndexes, .epoch = Epoch(2U),
            .name = "two", .revision = 9U, .schema_before = 2U, .schema_after = 4U, .manifest = {4U}},
        {.action = ChangeTable::Action::kDrop, .epoch = Epoch(3U), .name = "three"},
    };
    entry.names = {{.epoch = Epoch(4U), .old_name = "a", .new_name = "b"},
        {.epoch = Epoch(5U), .old_name = "b", .new_name = "a"}};
    entry.slots = {
        {.action = ChangeSlot::Action::kCreate, .epoch = Epoch(2U), .name = "s", .position = 9U, .record = {7U}},
        {.action = ChangeSlot::Action::kDrop, .epoch = Epoch(2U), .name = "t"},
        {.action = ChangeSlot::Action::kOwner, .epoch = Epoch(6U), .name = "s", .record = {8U, 8U}},
    };
    entry.users = ChangeUsers{.before = {1U}, .after = {2U},
        .users = {{.name = "alice", .record = Bytes{5U, 6U}}, {.name = "bob", .record = std::nullopt}}};
    entry.migration = ChangeMigration{.ledger_count = 3U, .applied_ms = 77U, .name = "m1", .user = "alice",
        .statement = "MIGRATE m1 ( ... )"};
    entry.features = 0x1000U;
    return entry;
}

// The entries that hold one part of the sample each.
std::vector<ChangeEntry> Parts() {
    const auto all = Sample();
    std::vector<ChangeEntry> parts;
    const auto add = [&]() -> ChangeEntry& { return parts.emplace_back(ChangeEntry{.version_floor = all.version_floor}); };
    for (const auto& table : all.tables) add().tables = {table};
    add().names = all.names;
    add().names = {all.names.front()};
    for (const auto& slot : all.slots) add().slots = {slot};
    add().users = all.users;
    add().migration = all.migration;
    add().features = all.features;
    return parts;
}

void ChangesRoundTrip() {
    auto entries = Parts();
    entries.push_back(Sample());
    for (const auto& entry : entries) {
        const auto bytes = EncodeChangeEntry(entry);
        assert(DecodeChangeEntry(bytes) == entry);
        const DirectoryLogEntry logged{{1U, 1U}, bytes};
        assert(IsDefinitionEntry(logged) && IsTableEntry(logged) && !IsWriteEntry(logged) &&
            !IsMaintenanceEntry(logged) && !IsSlotProgressEntry(logged));
    }
    // A log that ends between two sections cannot be seen here: the length of
    // the entry and the CRC of its batch cover that.
    const auto one = EncodeChangeEntry(entries.front());
    for (std::size_t size = 0U; size < one.size(); ++size) assert(Damaged(std::span(one).first(size)));
}

// The layout in docs/storage-format/replication-log.md, byte by byte.
void ChangeLayout() {
    const auto entry = Sample();
    Bytes want{'C', 'K', 'M', 'D'};
    Add(want, 2U, 2U);
    Add(want, 0U, 2U);
    Bytes body;
    Add(body, 1234U, 8U);
    Add(body, 99U, 8U);
    AddText(body, "alice");
    AddSection(want, 1U, body);
    for (const auto& table : entry.tables) {
        body.clear();
        Add(body, static_cast<std::uint16_t>(table.action), 2U);
        Add(body, table.aspects, 2U);
        AddId(body, table.epoch);
        Add(body, table.revision, 8U);
        Add(body, table.schema_before, 8U);
        Add(body, table.schema_after, 8U);
        AddText(body, table.name);
        Add(body, table.manifest.size(), 4U);
        body.insert(body.end(), table.manifest.begin(), table.manifest.end());
        AddSection(want, 2U, body);
    }
    for (const auto& name : entry.names) {
        body.clear();
        AddId(body, name.epoch);
        AddText(body, name.old_name);
        AddText(body, name.new_name);
        AddSection(want, 3U, body);
    }
    for (const auto& slot : entry.slots) {
        body.clear();
        AddId(body, slot.epoch);
        Add(body, static_cast<std::uint16_t>(slot.action), 2U);
        Add(body, slot.position, 8U);
        AddText(body, slot.name);
        Add(body, slot.record.size(), 4U);
        body.insert(body.end(), slot.record.begin(), slot.record.end());
        AddSection(want, 4U, body);
    }
    body.assign(64U, 0U);
    body[0] = 1U;
    body[32] = 2U;
    Add(body, 2U, 4U);
    AddText(body, "alice");
    Add(body, 1U, 1U);
    Add(body, 2U, 4U);
    Add(body, 0x0605U, 2U);
    AddText(body, "bob");
    Add(body, 0U, 1U);
    Add(body, 0U, 4U);
    AddSection(want, 5U, body);
    body.clear();
    Add(body, 3U, 4U);
    Add(body, 77U, 8U);
    AddText(body, "m1");
    AddText(body, "alice");
    const std::string_view statement = "MIGRATE m1 ( ... )";
    Add(body, statement.size(), 4U);
    body.insert(body.end(), statement.begin(), statement.end());
    AddSection(want, 6U, body);
    body.clear();
    Add(body, 0x1000U, 4U);
    AddSection(want, 7U, body);
    assert(EncodeChangeEntry(entry) == want);
}

void ChangeSections() {
    Bytes header;
    Add(header, 0U, 8U);
    Add(header, 0U, 8U);
    AddText(header, "");
    Bytes features;
    Add(features, 4U, 4U);
    const auto entry = [](auto&& fill) {
        Bytes out{'C', 'K', 'M', 'D', 2U, 0U, 0U, 0U};
        fill(out);
        return out;
    };
    const auto good = entry([&](Bytes& out) {
        AddSection(out, 1U, header);
        AddSection(out, 7U, features);
    });
    const auto decoded = DecodeChangeEntry(good);
    assert(decoded.features == 4U && EncodeChangeEntry(decoded) == good);

    // Version 1 and a later version, and a reserved field.
    for (const auto& [at, value] : {std::pair{4U, 1U}, std::pair{4U, 3U}, std::pair{6U, 1U}}) {
        auto other = good;
        other[at] = static_cast<std::uint8_t>(value);
        assert(Damaged(other));
    }
    // The header comes first, once and with another section.
    assert(Damaged(entry([&](Bytes& out) { AddSection(out, 7U, features); })));
    assert(Damaged(entry([&](Bytes& out) { AddSection(out, 1U, header); })));
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 7U, features);
        AddSection(out, 1U, header);
    })));
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 1U, header);
        AddSection(out, 1U, header);
        AddSection(out, 7U, features);
    })));
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 1U, header);
        AddSection(out, 7U, features);
        AddSection(out, 7U, features);
    })));
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 1U, header);
        AddSection(out, 7U, Bytes(4U, 0U));
    })));
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 0U, header);
        AddSection(out, 7U, features);
    })));
    // A known section is always required and has no bytes behind its fields.
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 1U, header);
        AddSection(out, 7U, features, 0U);
    })));
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 1U, header);
        AddSection(out, 7U, Bytes(5U, 1U));
    })));
    // A newer writer decides whether an older member may ignore a section.
    const auto newer = [&](std::uint16_t flags) {
        auto extended = good;
        AddSection(extended, 9U, {1U, 2U}, flags);
        return extended;
    };
    assert(DecodeChangeEntry(newer(0U)) == decoded);
    assert(Damaged(newer(1U)));
    assert(Damaged(newer(2U)));
    // An entry of optional sections alone would seem to change nothing.
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 1U, header);
        AddSection(out, 9U, {1U}, 0U);
    })));
    // The ranges are a known section since the feature range_parts.
    assert(Damaged(entry([&](Bytes& out) {
        AddSection(out, 1U, header);
        AddSection(out, 7U, features);
        AddSection(out, 8U, {1U, 2U}, 0U);
    })));

    // Sections of two parts in the wrong order.
    auto parts = Parts();
    const auto body_of = [](const ChangeEntry& part) {
        const auto bytes = EncodeChangeEntry(part);
        // The magic, version and header section of an entry without a user.
        return Bytes(bytes.begin() + 34, bytes.end());
    };
    auto disordered = EncodeChangeEntry(parts[3]);
    const auto table = body_of(parts[0]);
    disordered.insert(disordered.end(), table.begin(), table.end());
    assert(Damaged(disordered));
    auto ordered = EncodeChangeEntry(parts[0]);
    const auto names = body_of(parts[3]);
    ordered.insert(ordered.end(), names.begin(), names.end());
    assert(DecodeChangeEntry(ordered).names == parts[3].names);
    // The same table twice.
    auto twice = EncodeChangeEntry(parts[0]);
    twice.insert(twice.end(), table.begin(), table.end());
    assert(Damaged(twice));

    // The flag of a user is 0 or 1, and a removed user has no record.
    auto user = Parts()[8];
    assert(user.users);
    user.users->users = {{.name = "x", .record = Bytes{5U}}};
    const auto bytes = EncodeChangeEntry(user);
    auto flag = bytes;
    assert(flag[flag.size() - 6U] == 1U);
    flag[flag.size() - 6U] = 2U;
    assert(Damaged(flag));
    flag[flag.size() - 6U] = 0U;
    assert(Damaged(flag));
}

void ChangesRefuseInvalidEntries() {
    const auto refused = [](auto&& change) {
        auto entry = Sample();
        change(entry);
        return Refuses<std::invalid_argument>([&] { (void)EncodeChangeEntry(entry); });
    };
    const std::string long_name(256U, 'n');
    constexpr auto kLast = ~std::uint64_t{0U};
    assert(!refused([](ChangeEntry&) {}));
    assert(refused([](ChangeEntry& e) { e = ChangeEntry{.created_ms = 1U, .user = "alice"}; }));
    assert(refused([&](ChangeEntry& e) { e.user = long_name; }));
    // A freed name needs a floor. A change that frees none can go without.
    assert(refused([](ChangeEntry& e) { e.version_floor = 0U; }));
    assert(refused([](ChangeEntry& e) { e.version_floor = 0U; e.names.clear(); }));
    assert(refused([](ChangeEntry& e) { e.version_floor = 0U; e.tables.pop_back(); }));
    assert(!refused([](ChangeEntry& e) { e.version_floor = 0U; e.names.clear(); e.tables.pop_back(); }));
    assert(refused([&](ChangeEntry& e) { e.version_floor = kLast; }));

    assert(refused([](ChangeEntry& e) { std::swap(e.tables[0], e.tables[1]); }));
    assert(refused([](ChangeEntry& e) { e.tables[1].epoch = e.tables[0].epoch; }));
    assert(refused([](ChangeEntry& e) { e.tables[0].name.clear(); }));
    assert(refused([&](ChangeEntry& e) { e.tables[0].name = long_name; }));
    assert(refused([](ChangeEntry& e) { e.tables[0].action = static_cast<ChangeTable::Action>(4U); }));
    assert(refused([](ChangeEntry& e) { e.tables[0].manifest.clear(); }));
    assert(refused([](ChangeEntry& e) { e.tables[0].revision = 1U; }));
    assert(refused([](ChangeEntry& e) { e.tables[0].aspects = kChangeColumns; }));
    assert(refused([](ChangeEntry& e) { e.tables[0].schema_after = 1U; }));
    assert(refused([](ChangeEntry& e) { e.tables[1].aspects = 0U; }));
    assert(refused([](ChangeEntry& e) { e.tables[1].aspects = 4U | kChangeColumns; }));
    assert(refused([](ChangeEntry& e) { e.tables[1].revision = 0U; }));
    assert(refused([&](ChangeEntry& e) { e.tables[1].revision = kLast; }));
    assert(refused([](ChangeEntry& e) { e.tables[1].schema_before = 0U; }));
    assert(refused([](ChangeEntry& e) { e.tables[1].schema_after = 1U; }));
    // Each schema version takes a revision.
    assert(refused([](ChangeEntry& e) { e.tables[1].revision = 1U; }));
    assert(!refused([](ChangeEntry& e) { e.tables[1].revision = 2U; }));
    // An index alone changes no schema version.
    assert(refused([](ChangeEntry& e) { e.tables[1].aspects = kChangeIndexes; }));
    assert(!refused([](ChangeEntry& e) { e.tables[1].aspects = kChangeIndexes; e.tables[1].schema_after = 2U; }));
    assert(refused([](ChangeEntry& e) { e.tables[2].manifest = {1U}; }));
    assert(refused([](ChangeEntry& e) { e.tables[2].revision = 5U; }));

    assert(refused([](ChangeEntry& e) { std::swap(e.names[0], e.names[1]); }));
    assert(refused([](ChangeEntry& e) { e.names[1].epoch = e.names[0].epoch; }));
    assert(refused([](ChangeEntry& e) { e.names[1].new_name = "c"; }));
    assert(refused([](ChangeEntry& e) { e.names[1].old_name = "c"; }));
    assert(refused([](ChangeEntry& e) { e.names.pop_back(); e.names[0].new_name = "a"; }));
    assert(refused([](ChangeEntry& e) { e.names.pop_back(); e.names[0].new_name.clear(); }));
    assert(refused([](ChangeEntry& e) {
        e.names.push_back({.epoch = Epoch(6U), .old_name = "c", .new_name = "d"});
    }));

    assert(refused([](ChangeEntry& e) { std::swap(e.slots[0], e.slots[1]); }));
    assert(refused([](ChangeEntry& e) { e.slots[1].name = e.slots[0].name; }));
    assert(refused([](ChangeEntry& e) { e.slots[0].name.clear(); }));
    assert(refused([](ChangeEntry& e) { e.slots[0].action = static_cast<ChangeSlot::Action>(0U); }));
    assert(refused([](ChangeEntry& e) { e.slots[0].position = 0U; }));
    assert(refused([&](ChangeEntry& e) { e.slots[2].position = kLast; }));
    assert(refused([](ChangeEntry& e) { e.slots[0].record.clear(); }));
    assert(refused([](ChangeEntry& e) { e.slots[1].record = {1U}; }));
    assert(refused([](ChangeEntry& e) { e.slots[2].record.clear(); }));

    assert(refused([](ChangeEntry& e) { e.users->users.clear(); }));
    assert(refused([](ChangeEntry& e) { std::swap(e.users->users[0], e.users->users[1]); }));
    assert(refused([](ChangeEntry& e) { e.users->users[1].name = e.users->users[0].name; }));
    assert(refused([](ChangeEntry& e) { e.users->users[0].name.clear(); }));
    assert(refused([](ChangeEntry& e) { e.users->users[0].record = Bytes{}; }));

    assert(refused([](ChangeEntry& e) { e.migration->name.clear(); }));
    assert(refused([&](ChangeEntry& e) { e.migration->user = long_name; }));
    assert(refused([](ChangeEntry& e) { e.migration->applied_ms = 0U; }));
    assert(refused([](ChangeEntry& e) { e.migration->statement.clear(); }));
}

void ChangeLimits() {
    ChangeEntry entry{.version_floor = 1U};
    for (std::size_t i = 0U; i < kMaxChangeTables; ++i) {
        entry.tables.push_back({.action = ChangeTable::Action::kDrop, .epoch = Epoch(static_cast<std::uint8_t>(i + 1U)),
            .name = "t"});
        entry.slots.push_back({.action = ChangeSlot::Action::kDrop, .epoch = Epoch(static_cast<std::uint8_t>(i + 1U)),
            .name = "s"});
    }
    const auto full = EncodeChangeEntry(entry);
    assert(DecodeChangeEntry(full) == entry);
    auto tables = entry;
    tables.tables.push_back({.action = ChangeTable::Action::kDrop, .epoch = Epoch(200U), .name = "t"});
    assert(Refuses<std::invalid_argument>([&] { (void)EncodeChangeEntry(tables); }));
    auto slots = entry;
    slots.slots.push_back({.action = ChangeSlot::Action::kDrop, .epoch = Epoch(200U), .name = "s"});
    assert(Refuses<std::invalid_argument>([&] { (void)EncodeChangeEntry(slots); }));

    // An entry has at most 20 MiB with everything around its manifest.
    ChangeEntry large;
    large.tables.push_back({.action = ChangeTable::Action::kCreate, .epoch = Epoch(1U), .name = "t", .manifest = {1U}});
    const auto around = EncodeChangeEntry(large).size() - 1U;
    large.tables[0].manifest.assign(kMaxWriteEntryBytes - around, 7U);
    auto bytes = EncodeChangeEntry(large);
    assert(bytes.size() == kMaxWriteEntryBytes && DecodeChangeEntry(bytes) == large);
    AddSection(bytes, 9U, {}, 0U);
    assert(Damaged(bytes));
    large.tables[0].manifest.push_back(7U);
    assert(Refuses<std::invalid_argument>([&] { (void)EncodeChangeEntry(large); }));
    large.tables[0].manifest.resize(kMaxWriteEntryBytes + 1U);
    assert(Refuses<std::invalid_argument>([&] { (void)EncodeChangeEntry(large); }));
}

Bytes UserRecord(const std::string& name) {
    User user;
    user.verifier = scram::MakeVerifier("secret", Bytes(16U, 7U), scram::kMinIterations);
    user.grants["t"] = Right::kRead;
    return EncodeUserRecord(name, user);
}

// A member stores only what it can apply. Without a migration that is the change
// of one table, of names, of one slot, of users or of features, or a DROP or a
// rename with users.
void MembersStoreOnlyWhatTheyApply() {
    const auto stores = [](const ChangeEntry& entry) {
        const DirectoryLogEntry logged{{1U, 1U}, EncodeChangeEntry(entry)};
        return !Refuses<std::runtime_error>([&] { CheckTableEntry(logged); });
    };
    using Action = ChangeTable::Action;
    const ChangeTable create{.action = Action::kCreate, .epoch = Epoch(1U), .name = "t", .manifest = {1U}};
    const ChangeTable alter{.action = Action::kAlter, .aspects = kChangeColumns, .epoch = Epoch(1U), .name = "t",
        .revision = 9U, .schema_before = 2U, .schema_after = 3U, .manifest = {1U}};
    const ChangeTable drop{.action = Action::kDrop, .epoch = Epoch(1U), .name = "t"};
    assert(stores({.tables = {create}}));
    assert(stores({.tables = {alter}}));
    assert(stores({.version_floor = 50U, .tables = {drop}}));

    assert(!stores(Sample()));
    // Its records are no users and no slots, and only the drop of a slot has none.
    for (const auto& part : Parts()) {
        const bool drops_slot = !part.slots.empty() && part.slots.front().action == ChangeSlot::Action::kDrop;
        if (part.tables.empty())
            assert(stores(part) == (!part.names.empty() || part.features != 0U || drops_slot || part.migration.has_value()));
    }
    ChangeEntry users;
    auto& changed = users.users.emplace();
    changed.before = {1U};
    changed.after = {2U};
    changed.users.resize(2U);
    changed.users[0].name = "alice";
    changed.users[0].record = UserRecord("alice");
    changed.users[1].name = "bob";
    assert(stores(users));
    // A right of a later version in the flags of the user.
    auto unknown = users;
    unknown.users->users[0].record->front() |= 0x80U;
    assert(!stores(unknown));
    auto with_drop = users;
    with_drop.version_floor = 50U;
    with_drop.tables = {drop};
    assert(stores(with_drop));
    with_drop.tables = {create};
    assert(!stores(with_drop));
    // A rename moves grants. A swap leaves them with the names.
    auto with_names = users;
    with_names.version_floor = 50U;
    with_names.names.resize(1U);
    with_names.names[0].epoch = Epoch(1U);
    with_names.names[0].old_name = "a";
    with_names.names[0].new_name = "b";
    assert(stores(with_names));
    with_names.names.push_back({.epoch = Epoch(2U), .old_name = "b", .new_name = "a"});
    assert(!stores(with_names));
    // Another part beside the table.
    for (const auto& part : Parts()) {
        if (!part.tables.empty()) continue;
        auto both = part;
        both.tables = {drop};
        // Its record is the only part here that goes with a DROP.
        assert(stores(both) == part.migration.has_value());
    }
    auto second = create;
    second.epoch = Epoch(2U);
    assert(!stores({.tables = {create, second}}));
    auto indexes = alter;
    indexes.aspects = kChangeColumns | kChangeIndexes;
    assert(!stores({.tables = {indexes}}));
    indexes.aspects = kChangeIndexes;
    indexes.schema_after = indexes.schema_before;
    assert(stores({.tables = {indexes}}));
    auto steps = alter;
    steps.schema_after = 4U;
    assert(!stores({.tables = {steps}}));
    assert(stores({.version_floor = 50U, .tables = {create}}));

    // Every feature that a running group can get, and none of a later version.
    ChangeEntry features;
    for (const auto& feature : kFeatureRegistry) {
        features.features = feature.incompat;
        assert(stores(features) == ((kReplicatedFeatures & feature.incompat) != 0U));
    }
    features.features = 0x80000000U | kFeatureWriteTags;
    assert(!stores(features));
    features.features = kReplicatedFeatures;
    assert(stores(features));
    const DirectoryLogEntry enabling{{1U, 1U}, EncodeChangeEntry(features)};
    assert(FeaturesOf(enabling) == kReplicatedFeatures);
    // A move always has a floor. Without one the entry has no encoding at all.
    features.version_floor = 50U;
    features.names = Sample().names;
    assert(!stores(features));
    features.names.clear();
    features.version_floor = 0U;
    features.features = 0U;
    features.users = users.users;
    const DirectoryLogEntry changing{{1U, 1U}, EncodeChangeEntry(features)};
    assert(stores(features) && FeaturesOf(changing) == 0U);
    features.features = kFeatureWriteTags;
    assert(!stores(features));
}

// A migration changes several tables, slots and users at once, but only what its
// steps can.
void MembersStoreMigrations() {
    const auto stores = [](const ChangeEntry& entry) {
        const DirectoryLogEntry logged{{1U, 1U}, EncodeChangeEntry(entry)};
        return !Refuses<std::runtime_error>([&] { CheckTableEntry(logged); });
    };
    using Action = ChangeTable::Action;
    FeedSlotRecord record;
    record.name = "s";
    ChangeEntry entry;
    entry.migration = MakeChangeMigration(3U, {"m1", 77U, "alice", "ALTER TABLE a ADD COLUMN x u8 NULL"});
    assert(entry.migration->ledger_count == 3U && RecordOf(*entry.migration).statement == "ALTER TABLE a ADD COLUMN x u8 NULL");
    // Every condition of its steps held already.
    assert(stores(entry));
    entry.tables = {
        {.action = Action::kCreate, .epoch = Epoch(1U), .name = "a", .manifest = {1U}},
        {.action = Action::kAlter, .aspects = kChangeColumns, .epoch = Epoch(2U), .name = "b", .revision = 9U,
            .schema_before = 2U, .schema_after = 5U, .manifest = {1U}},
        {.action = Action::kAlter, .aspects = kChangeColumns, .epoch = Epoch(3U), .name = "c", .revision = 9U,
            .schema_before = 2U, .schema_after = 2U, .manifest = {1U}},
    };
    for (const std::uint8_t table : {std::uint8_t{2U}, std::uint8_t{4U}}) {
        auto& slot = entry.slots.emplace_back();
        slot.epoch = Epoch(table);
        slot.name = "s";
        slot.position = 6U;
        slot.record = EncodeSlotRecord(slot.epoch, 2U, record);
    }
    ChangeUsers users;
    users.before = {1U};
    users.after = {2U};
    users.users.resize(1U);
    users.users[0].name = "alice";
    users.users[0].record = UserRecord("alice");
    entry.users = users;
    assert(stores(entry));

    const auto refuses = [&](const auto& change) {
        auto other = entry;
        change(other);
        return !stores(other);
    };
    assert(refuses([](ChangeEntry& e) { e.migration.reset(); }));
    assert(refuses([](ChangeEntry& e) { e.tables[1].aspects |= kChangeIndexes; }));
    assert(refuses([](ChangeEntry& e) { e.features = kFeatureMessages; }));
    assert(refuses([](ChangeEntry& e) {
        e.version_floor = 5U;
        e.names.push_back({.epoch = Epoch(4U), .old_name = "x", .new_name = "y"});
    }));
    // One step creates a table, and DROP TABLE is a migration of its own.
    assert(refuses([](ChangeEntry& e) {
        e.tables[2] = e.tables[0];
        e.tables[2].epoch = Epoch(3U);
    }));
    const ChangeTable drop{.action = Action::kDrop, .epoch = Epoch(5U), .name = "d"};
    assert(refuses([&](ChangeEntry& e) {
        e.version_floor = 5U;
        e.tables.push_back(drop);
    }));
    auto dropped = entry;
    dropped.version_floor = 5U;
    dropped.tables = {drop};
    assert(!stores(dropped));
    dropped.slots.clear();
    assert(stores(dropped));
    // A slot of the new table, an owner alone, and records that nothing here reads.
    assert(refuses([&](ChangeEntry& e) {
        e.slots[0].epoch = Epoch(1U);
        e.slots[0].record = EncodeSlotRecord(Epoch(1U), 2U, record);
    }));
    assert(refuses([](ChangeEntry& e) { e.slots[0].action = ChangeSlot::Action::kOwner; }));
    assert(refuses([](ChangeEntry& e) { e.slots[1].record.back() ^= 1U; }));
    assert(refuses([](ChangeEntry& e) { e.users->users[0].record->front() |= 0x80U; }));
    // The ledger takes less than a text of an entry can be.
    assert(refuses([](ChangeEntry& e) { e.migration->name = "Not a name"; }));
    assert(refuses([](ChangeEntry& e) { e.migration->statement = "two\nlines"; }));
    assert(refuses([](ChangeEntry& e) { e.migration->statement.assign(65537U, 'x'); }));
}

// The record of a slot is a whole slot file without positions, and a member
// reads it before it stores the entry.
void MembersStoreOnlySlotsTheyRead() {
    const auto stores = [](const ChangeEntry& entry) {
        const DirectoryLogEntry logged{{1U, 1U}, EncodeChangeEntry(entry)};
        return !Refuses<std::runtime_error>([&] { CheckTableEntry(logged); });
    };
    FeedSlotRecord record;
    record.name = "s";
    record.written = 40U;
    record.filters.no_before = true;
    record.owner = "alice";
    record.partitions.assign(3U, FeedSlotPartition{40U, false});
    ChangeEntry create;
    auto& slot = create.slots.emplace_back();
    slot.epoch = Epoch(4U);
    slot.name = "s";
    slot.position = 41U;
    slot.record = EncodeSlotRecord(slot.epoch, 2U, record);
    assert(stores(create));
    const auto read = DecodeSlotRecord(slot).value();
    assert(read.name == "s" && read.owner == "alice" && read.filters == record.filters && read.written == 0U);
    assert(read.partitions.size() == 3U && read.partitions[2].written == 0U);

    const auto refuses = [&](const auto& change) {
        auto damaged = create;
        change(damaged);
        return !stores(damaged);
    };
    assert(refuses([](ChangeEntry& e) { e.slots[0].name = "other"; }));
    assert(refuses([](ChangeEntry& e) { e.slots[0].epoch = Epoch(5U); }));
    assert(refuses([](ChangeEntry& e) { e.slots[0].record.back() ^= 1U; }));
    assert(refuses([](ChangeEntry& e) { e.features = kFeatureMessages; }));
    // Only a statement on a sharded table changes the slots of several tables, and its
    // entry has the range records too.
    const auto with_second = [&](const std::string& name, ChangeSlot::Action action) {
        auto entry = create;
        auto second = record;
        second.name = name;
        entry.slots.push_back({.action = action, .epoch = Epoch(5U), .name = name, .position = 50U,
            .record = EncodeSlotRecord(Epoch(5U), 2U, second)});
        if (action == ChangeSlot::Action::kDrop) {
            entry.slots.back().position = 0U;
            entry.slots.back().record.clear();
        }
        return stores(entry);
    };
    assert(!with_second("s", ChangeSlot::Action::kCreate));
    assert(!with_second("other", ChangeSlot::Action::kCreate));
    assert(!with_second("s", ChangeSlot::Action::kDrop));
    FeedSlotRecords records;
    records.epoch = slot.epoch;
    records.durable_watermark = 40U;
    records.slots.push_back(record);
    assert(refuses([&](ChangeEntry& e) { e.slots[0].record = SerializeFeedSlotRecords(records); }));

    // A new owner is a record with the name and the owner.
    auto owner = create;
    owner.slots[0].action = ChangeSlot::Action::kOwner;
    owner.slots[0].position = 0U;
    assert(stores(owner));
    record.owner.reset();
    owner.slots[0].record = EncodeSlotRecord(slot.epoch, 2U, record);
    assert(!stores(owner));
}

// The digest of the users moves only at an entry that changes them, and that
// entry has to start from it.
void EntriesCarryTheUsersOn() {
    UsersPatch patch;
    patch.before = {1U};
    patch.after = {2U};
    patch.users.resize(2U);
    patch.users[0].name = "alice";
    patch.users[0].record = UserRecord("alice");
    patch.users[1].name = "bob";
    ChangeEntry change;
    change.users = MakeChangeUsers(patch);
    assert(change.users->users[0].record && !change.users->users[1].record);
    const auto back = UsersPatchOf(*change.users);
    assert(back == patch);
    const DirectoryLogEntry logged{{1U, 2U}, EncodeChangeEntry(change)};
    const auto digests = UsersDigestsOf(logged).value();
    assert(digests.before == patch.before && digests.after == patch.after);
    auto users = patch.before;
    FollowUsers(logged, &users);
    assert(users == patch.after);
    assert(Refuses<std::runtime_error>([&] { FollowUsers(logged, &users); }) && users == patch.after);

    ChangeEntry other;
    other.version_floor = 5U;
    other.tables.push_back({.action = ChangeTable::Action::kDrop, .epoch = Epoch(1U), .name = "t"});
    const DirectoryLogEntry drop{{1U, 3U}, EncodeChangeEntry(other)};
    const DirectoryLogEntry progress{{1U, 4U}, {'C', 'K', 'M', 'S'}};
    for (const auto* const entry : {&drop, &progress}) {
        assert(!UsersDigestsOf(*entry));
        FollowUsers(*entry, &users);
        assert(users == patch.after);
    }
}

// The entries of other tables go on beside a change.
void ChangesNameTheirTables() {
    const auto scope = [](const ChangeEntry& entry) {
        const DirectoryLogEntry logged{{1U, 1U}, EncodeChangeEntry(entry)};
        return ScopeOfChange(logged).value();
    };
    auto entry = Sample();
    entry.features = kFeatureWriteTags;
    const auto all = scope(entry);
    assert(all.all && all.tables.empty() && all.Contains(Epoch(99U)));
    // A feature of the directory alone leaves the tables alone.
    ChangeEntry directory;
    directory.features = kFeatureSecondaryIndexes | kFeatureMigrations;
    const auto beside = scope(directory);
    assert(!beside.all && beside.tables.empty());
    entry.features = 0U;
    const auto some = scope(entry);
    std::set<StoreId> epochs;
    for (std::uint8_t last = 1U; last <= 6U; ++last) epochs.insert(Epoch(last));
    assert(!some.all && some.tables == epochs && some.Contains(Epoch(6U)) && !some.Contains(Epoch(7U)));
    ChangeEntry users;
    users.users = entry.users;
    const auto none = scope(users);
    assert(!none.all && none.tables.empty() && !none.Contains(Epoch(1U)));

    MaintenanceEntry maintenance{.epoch = Epoch(3U), .name = "one", .revision = 12U, .before = 12U};
    DirectoryLogEntry logged{{1U, 1U}, EncodeMaintenanceEntry(maintenance)};
    const auto compaction = ScopeOfChange(logged);
    assert(compaction && !compaction->all && compaction->tables == std::set<StoreId>{Epoch(3U)});
    maintenance.before = 0U;
    maintenance.chunks.push_back({.coord = {1, 2, 0}, .version = 8U, .commit_time_ms = 5U});
    logged.payload = EncodeMaintenanceEntry(maintenance);
    assert(!ScopeOfChange(logged));
}

SlotProgressEntry Progress() {
    return {.tables = {
        {.epoch = Epoch(1U), .name = "one", .positions = {{.slot = "a", .position = 7U},
            {.slot = "b", .partition = 0U, .position = 8U}, {.slot = "b", .partition = 255U, .position = 9U},
            {.slot = "c", .lost = true}}},
        {.epoch = Epoch(2U), .name = "two", .positions = {{.slot = "a", .lost = true, .position = 3U}}},
    }};
}

void SlotProgressCodec() {
    const auto entry = Progress();
    const auto bytes = EncodeSlotProgressEntry(entry);
    assert(DecodeSlotProgressEntry(bytes) == entry);
    Bytes want{'C', 'K', 'M', 'S', 1U, 0U, 0U, 0U};
    Add(want, 2U, 4U);
    for (const auto& table : entry.tables) {
        AddId(want, table.epoch);
        AddText(want, table.name);
        Add(want, table.positions.size(), 4U);
        for (const auto& at : table.positions) {
            AddText(want, at.slot);
            Add(want, at.partition, 2U);
            Add(want, at.lost ? 1U : 0U, 2U);
            Add(want, at.position, 8U);
        }
    }
    assert(bytes == want);
    for (std::size_t size = 0U; size < bytes.size(); ++size) assert(DamagedProgress(std::span(bytes).first(size)));
    auto longer = bytes;
    longer.push_back(0U);
    assert(DamagedProgress(longer));
    auto version = bytes;
    version[4] = 2U;
    assert(DamagedProgress(version));
    // The flags of the last position.
    auto flag = bytes;
    assert(flag[flag.size() - 10U] == 1U);
    flag[flag.size() - 10U] = 3U;
    assert(DamagedProgress(flag));

    const auto refused = [](auto&& change) {
        auto damaged = Progress();
        change(damaged);
        return Refuses<std::invalid_argument>([&] { (void)EncodeSlotProgressEntry(damaged); });
    };
    assert(refused([](SlotProgressEntry& e) { e.tables.clear(); }));
    assert(refused([](SlotProgressEntry& e) { std::swap(e.tables[0], e.tables[1]); }));
    assert(refused([](SlotProgressEntry& e) { e.tables[1].epoch = e.tables[0].epoch; }));
    assert(refused([](SlotProgressEntry& e) { e.tables[0].name.clear(); }));
    assert(refused([](SlotProgressEntry& e) { e.tables[1].positions.clear(); }));
    assert(refused([](SlotProgressEntry& e) { std::swap(e.tables[0].positions[1], e.tables[0].positions[2]); }));
    assert(refused([](SlotProgressEntry& e) { e.tables[0].positions[2].partition = 0U; }));
    assert(refused([](SlotProgressEntry& e) { e.tables[0].positions[2].partition = 256U; }));
    // Only a whole slot is lost.
    assert(refused([](SlotProgressEntry& e) { e.tables[0].positions[1].lost = true; }));
    assert(refused([](SlotProgressEntry& e) { e.tables[0].positions[0].position = 0U; }));
    assert(refused([](SlotProgressEntry& e) { e.tables[0].positions[0].position = ~std::uint64_t{0U}; }));
    assert(refused([](SlotProgressEntry& e) { e.tables[0].positions[0].slot.clear(); }));

    // 64 KiB hold 256 partitions of a slot many times, but not every slot.
    SlotProgressEntry large{.tables = {{.epoch = Epoch(1U), .name = "t", .positions = {}}}};
    const auto add = [&](std::size_t slots) {
        auto& positions = large.tables[0].positions;
        positions.clear();
        for (std::size_t slot = 0U; slot < slots; ++slot)
            for (std::uint16_t partition = 0U; partition < 256U; ++partition)
                positions.push_back({.slot = std::string(1U, static_cast<char>('a' + slot)), .partition = partition,
                    .position = 1U});
    };
    add(17U);
    const auto most = EncodeSlotProgressEntry(large);
    assert(most.size() <= kMaxSlotProgressBytes && DecodeSlotProgressEntry(most) == large);
    add(18U);
    assert(Refuses<std::invalid_argument>([&] { (void)EncodeSlotProgressEntry(large); }));
}

// Slot progress belongs to the entries of tables.
void SlotProgressInTheLog() {
    const DirectoryLogEntry logged{{3U, 5U}, EncodeSlotProgressEntry(Progress())};
    assert(IsSlotProgressEntry(logged) && IsTableEntry(logged) && !IsDefinitionEntry(logged) && !IsWriteEntry(logged) &&
        !IsMaintenanceEntry(logged));
    CheckTableEntry(logged);
    auto damaged = logged;
    damaged.payload.push_back(0U);
    assert(Refuses<std::runtime_error>([&] { CheckTableEntry(damaged); }));
    // The parts of an entry as its writer counts them.
    auto bytes = kSlotProgressHeaderBytes;
    for (const auto& table : Progress().tables) {
        bytes += SlotProgressTableBytes(table.name);
        for (const auto& at : table.positions) bytes += SlotProgressBytes(at);
    }
    assert(bytes == logged.payload.size());
    const crypto::Sha256Digest prefix{9U};
    assert(ExtendDirectoryLogPrefix(prefix, logged) == ExtendDirectoryLogPrefix(prefix, logged.position,
        logged.payload.size(), crypto::Sha256Of(logged.payload)));
}
}  // namespace

int main() {
    try {
        ChangesRoundTrip();
        ChangeLayout();
        ChangeSections();
        ChangesRefuseInvalidEntries();
        ChangeLimits();
        MembersStoreOnlyWhatTheyApply();
        MembersStoreMigrations();
        MembersStoreOnlySlotsTheyRead();
        EntriesCarryTheUsersOn();
        ChangesNameTheirTables();
        SlotProgressCodec();
        SlotProgressInTheLog();
    } catch (const std::exception& error) {
        std::fprintf(stderr, "%s\n", error.what());
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
