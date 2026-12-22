// CatalogFeed (WATCH CATALOG): whole-catalog pushes, changes by scope,
// visibility without MANAGES USERS, history overflow and failure.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <thread>
#include <latch>
#include <cassert>
#include <cstdlib>
#include <functional>
#include <cstddef>
#include <map>
#include <new>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog_feed.hpp"
#include "change_feed.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

// Fails one allocation on the calling thread, as in the poller tests.
namespace allocation { thread_local long fail_after = -1; }
#if defined(__GNUC__)
__attribute__((noinline))
#endif
void* operator new(std::size_t bytes) {
    if (allocation::fail_after == 0) { allocation::fail_after = -1; throw std::bad_alloc(); }
    if (allocation::fail_after > 0) --allocation::fail_after;
    if (auto* memory = std::malloc(bytes == 0U ? 1U : bytes)) return memory;
    throw std::bad_alloc();
}
#if defined(__GNUC__)
__attribute__((noinline))
#endif
void operator delete(void* memory) noexcept { std::free(memory); }
void operator delete(void* memory, std::size_t) noexcept { ::operator delete(memory); }

namespace chunkdb {
struct CatalogFeedTestAccess {
    static void BeforeRegistration(CatalogFeed& feed, std::function<void()> run) { feed.before_registration_ = std::move(run); }
    // Whether another thread could take the feed's lock now.
    static bool Unlocked(CatalogFeed& feed) {
        bool taken = false;
        std::thread([&] {
            taken = feed.mutex_.try_lock();
            if (taken) feed.mutex_.unlock();
        }).join();
        return taken;
    }
    static bool HoldsDdl(Table& table) {
        std::lock_guard lock(table.ddl_mutex_.mutex_);
        return table.ddl_mutex_.locked_;
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;

struct Resp {
    char type = 0;
    std::string value;
    std::vector<Resp> items;
};

Resp Parse(const std::string& bytes, std::size_t& at) {
    const auto end = bytes.find("\r\n", at);
    assert(end != std::string::npos);
    Resp reply{bytes[at], bytes.substr(at + 1U, end - at - 1U), {}};
    at = end + 2U;
    if (reply.type == '$') {
        const auto size = std::stoull(reply.value);
        reply.value = bytes.substr(at, size);
        at += size + 2U;
    } else if (reply.type == '*' || reply.type == '>' || reply.type == '%') {
        const auto count = std::stoull(reply.value) * (reply.type == '%' ? 2U : 1U);
        for (std::size_t i = 0; i < count; ++i) reply.items.push_back(Parse(bytes, at));
    }
    return reply;
}

Resp Parse(const std::string& bytes) {
    std::size_t at = 0U;
    auto reply = Parse(bytes, at);
    assert(at == bytes.size());
    return reply;
}

bool Has(const Resp& map, std::string_view key) {
    for (std::size_t i = 0; i < map.items.size(); i += 2U)
        if (map.items[i].value == key) return true;
    return false;
}

const Resp& Field(const Resp& map, std::string_view key) {
    assert(map.type == '%');
    for (std::size_t i = 0; i < map.items.size(); i += 2U)
        if (map.items[i].value == key) return map.items[i + 1U];
    throw std::logic_error("missing map key");
}

struct Event {
    std::string kind, action, name;
    std::string table;  // "" for null
    std::string data;   // "" for null
    bool operator==(const Event&) const = default;
};

struct Push {
    std::string epoch;
    std::uint64_t revision = 0U;
    bool user_null = true;
    std::string user;
    std::vector<Event> events;
    std::optional<bool> whole{};
};

Push CatalogPush(const std::string& bytes) {
    const auto reply = Parse(bytes);
    assert(reply.type == '>' && reply.items.size() == 9U && reply.items[0].value == "catalog");
    assert(reply.items[1].type == '$' && reply.items[1].value.size() == 32U);
    assert(reply.items[3].type == ':');
    assert(reply.items[6].type == '_');
    Push push{reply.items[1].value, std::stoull(reply.items[2].value), reply.items[4].type == '_', reply.items[4].value, {}};
    assert(reply.items[7].type == '#');
    assert(reply.items[8].type == '$');
    const auto& marker = reply.items[8].value;
    assert(reply.items[7].value == (marker == "snapshot" ? "t" : "f"));
    assert(marker == "snapshot" || marker == "delta" || marker == "incomplete");
    if (marker != "incomplete") push.whole = marker == "snapshot";
    for (const auto& item : reply.items[5].items) {
        const auto& table = Field(item, "table");
        const auto& data = Field(item, "data");
        push.events.push_back(Event{Field(item, "kind").value, Field(item, "action").value, Field(item, "name").value,
            table.type == '_' ? std::string{} : table.value,
            // A server record is shown as "*"; a test record by its text.
            data.type == '_' ? std::string{} : Has(data, "v") ? Field(data, "v").value : std::string("*")});
    }
    return push;
}

// Events as "kind action name table data|...", "." for an empty field: a
// string to compare, without temporaries GCC 15 and 16 misreport as dangling.
std::string Render(const std::vector<Event>& events) {
    std::string out;
    const auto field = [&out](const std::string& value) { out += value.empty() ? std::string(".") : value; };
    for (const auto& event : events) {
        if (!out.empty()) out += "|";
        field(event.kind); out += " "; field(event.action); out += " "; field(event.name);
        out += " "; field(event.table); out += " "; field(event.data);
    }
    return out;
}

std::string Value(const std::string& text) {
    return "%1\r\n$1\r\nv\r\n$" + std::to_string(text.size()) + "\r\n" + text + "\r\n";
}

CatalogKey TableKey(const std::string& name) { return CatalogKey{.kind = CatalogKind::kTable, .table = name, .name = {}}; }
CatalogKey UserKey(const std::string& name) { return CatalogKey{.kind = CatalogKind::kUser, .table = {}, .name = name}; }
CatalogKey SlotKey(const std::string& table, const std::string& name) {
    return CatalogKey{.kind = CatalogKind::kSlot, .table = table, .name = name};
}

// The catalog a feed reads, as a test changes it.
struct FakeCatalog {
    std::map<CatalogKey, CatalogValue> records;
    std::set<std::string, std::less<>> unknown;
    std::set<std::string, std::less<>> unreadable_slots;
    std::size_t reads = 0U;
    bool fail = false;
    // Runs inside a whole-catalog read, as a statement running meanwhile would.
    std::function<void()> during_whole_read;

    CatalogState Read(const CatalogScope& scope) {
        ++reads;
        if (fail) throw std::runtime_error("catalog read failed");
        if (scope.all_tables && during_whole_read) during_whole_read();
        CatalogState state;
        state.unknown_tables = unknown;
        state.unknown_slots = unknown;
        state.unknown_slots.insert(unreadable_slots.begin(), unreadable_slots.end());
        for (const auto& [key, value] : records) {
            if (key.kind != CatalogKind::kUser && !scope.all_tables &&
                std::find(scope.tables.begin(), scope.tables.end(), key.table) == scope.tables.end()) continue;
            if (key.kind != CatalogKind::kUser && unknown.contains(key.table)) continue;
            if (key.kind == CatalogKind::kSlot && unreadable_slots.contains(key.table)) continue;
            state.records.emplace(key, value);
        }
        return state;
    }
    void SetTable(const std::string& name, const std::string& text) {
        records.insert_or_assign(TableKey(name), CatalogValue{.full = Value(text), .limited = Value(text)});
    }
    void SetUser(const std::string& name, const std::string& text) {
        records.insert_or_assign(UserKey(name), CatalogValue{.full = Value(text), .limited = std::nullopt});
    }
    void SetSlot(const std::string& table, const std::string& name, const std::string& owner) {
        records.insert_or_assign(SlotKey(table, name), CatalogValue{.full = Value("owner " + owner), .limited = Value("owner")});
    }
};

std::shared_ptr<CatalogFeed> MakeFeed(FakeCatalog& catalog, std::size_t buffer_bytes = 1U << 20U) {
    return std::make_shared<CatalogFeed>([&catalog](const CatalogScope& scope) { return catalog.Read(scope); }, buffer_bytes,
        std::make_unique<CatalogClock>(std::filesystem::path{}, CatalogClock::Mode::kMemory));
}

std::string NextBytes(CatalogSubscription& subscription) {
    auto frame = subscription.Next();
    assert(frame && frame->bytes && !frame->close);
    return *frame->bytes;
}

// A statement that can change the catalog: marked, then refreshed.
void Change(CatalogFeed& feed, const CatalogScope& scope, std::string_view user) {
    feed.Begin();
    feed.Refresh(scope, user);
}

// The revision of a progress push.
std::uint64_t ProgressRevision(const std::string& bytes) {
    const auto reply = Parse(bytes);
    assert(reply.type == '>' && reply.items.size() == 3U && reply.items[0].value == "progress");
    return std::stoull(reply.items[2].value);
}

// The next catalog push, after any progress.
std::string NextPushBytes(CatalogSubscription& subscription) {
    for (;;) {
        auto bytes = NextBytes(subscription);
        if (Parse(bytes).items.at(0).value != "progress") return bytes;
    }
}

void TestNoSubscriberReadsNothing() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    auto feed = MakeFeed(catalog);
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    assert(catalog.reads == 0U);
    {
        auto watch = feed->Subscribe(true, {});
        assert(catalog.reads == 1U);
    }
    // The last watch left: nothing is read again until the next one.
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    assert(catalog.reads == 1U);
    auto watch = feed->Subscribe(true, {});
    assert(catalog.reads == 2U);
    // Every statement took a revision, watched or not.
    assert(watch->revision() == 2U);
    const auto whole = CatalogPush(NextBytes(*watch));
    assert(whole.revision == 2U);
}

void TestWholeCatalogThenChanges() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    catalog.SetTable("x", "x1");
    catalog.SetUser("u", "user");
    catalog.SetSlot("t", "s", "u");
    auto feed = MakeFeed(catalog);
    std::size_t notified = 0U;
    auto watch = feed->Subscribe(true, [&] { ++notified; });
    assert(watch->revision() == 0U);
    const auto whole = CatalogPush(NextBytes(*watch));
    assert(whole.revision == 0U && whole.user_null && whole.whole == true);
    assert(Render(whole.events) == "table create t . one|table create x . x1|user create u . user|slot create s t owner u");
    assert(!watch->Next());

    catalog.SetTable("t", "two");
    catalog.SetSlot("t", "s2", "u");
    catalog.records.erase(UserKey("u"));
    // Outside the scope: published only by a statement on x.
    catalog.SetTable("x", "x2");
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    assert(notified == 1U);
    const auto change = CatalogPush(NextBytes(*watch));
    assert(whole.whole == true && change.whole == false);
    assert(change.epoch == whole.epoch && change.revision == 1U && !change.user_null && change.user == "admin");
    assert(Render(change.events) == "user drop u . .|table alter t . two|slot create s2 t owner u");
    assert(!watch->Next());

    // Nothing changed: the revision reaches the watch as progress.
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    assert(notified == 2U);
    assert(ProgressRevision(NextBytes(*watch)) == 2U);
    assert(!watch->Next());

    catalog.records.erase(TableKey("t"));
    catalog.records.erase(SlotKey("t", "s"));
    catalog.records.erase(SlotKey("t", "s2"));
    Change(*feed, CatalogScope{.tables = {}, .all_tables = true}, {});
    const auto dropped = CatalogPush(NextBytes(*watch));
    assert(dropped.revision == 3U && dropped.user_null);
    assert(Render(dropped.events) == "table drop t . .|slot drop s t .|slot drop s2 t .|table alter x . x2");

    // A new watch starts from the whole catalog at the current revision.
    auto late = feed->Subscribe(true, {});
    assert(late->revision() == 3U);
    const auto now = CatalogPush(NextBytes(*late));
    assert(now.revision == 3U);
    assert(Render(now.events) == "table create x . x2");
}

void TestUsersHiddenWithoutManagesUsers() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    catalog.SetUser("u", "user");
    catalog.SetSlot("t", "s", "u");
    auto feed = MakeFeed(catalog);
    auto full = feed->Subscribe(true, {});
    auto limited = feed->Subscribe(false, {});
    (void)NextBytes(*full);
    const auto whole = CatalogPush(NextBytes(*limited));
    assert(Render(whole.events) == "table create t . one|slot create s t owner");

    // A user change and a new slot owner: only the full watch sees them.
    catalog.SetUser("u", "user2");
    catalog.SetSlot("t", "s", "v");
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    const auto seen = CatalogPush(NextBytes(*full));
    assert(!seen.user_null && seen.user == "admin");
    assert(Render(seen.events) == "user alter u . user2|slot alter s t owner v");
    // The limited watch only learns that its catalog stays as it was.
    assert(ProgressRevision(NextBytes(*limited)) == seen.revision);
    assert(!limited->Next());

    catalog.SetTable("t", "two");
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    const auto table = CatalogPush(NextBytes(*limited));
    // Who ran the statement is user information too.
    assert(table.revision == 2U && table.user_null);
    assert(Render(table.events) == "table alter t . two");
    assert(CatalogPush(NextBytes(*full)).revision == 2U);
}

void TestUnknownTableKeepsRecords() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    catalog.SetSlot("t", "s", "u");
    auto feed = MakeFeed(catalog);
    auto watch = feed->Subscribe(true, {});
    (void)NextBytes(*watch);
    // A fenced table that never served cannot be read: it is not dropped.
    catalog.unknown.insert("t");
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    assert(ProgressRevision(NextBytes(*watch)) == 1U);
    assert(!watch->Next());
    // The next refresh reads it again, whatever it is for.
    catalog.unknown.clear();
    catalog.SetTable("t", "two");
    catalog.SetUser("v", "user");
    Change(*feed, CatalogScope{.tables = {}, .all_tables = false}, "admin");
    const auto retried = CatalogPush(NextBytes(*watch));
    assert(Render(retried.events) == "table alter t . two|user create v . user");
    catalog.records.erase(TableKey("t"));
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    const auto dropped = CatalogPush(NextBytes(*watch));
    assert(Render(dropped.events) == "table drop t . .");
}

void TestInitialCatalogDefersUnreadableSlots() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    catalog.SetSlot("t", "s", "u");
    catalog.unreadable_slots.insert("t");
    auto feed = MakeFeed(catalog);
    auto watch = feed->Subscribe(true, {});
    const auto initial = CatalogPush(NextBytes(*watch));
    assert(initial.whole == true && Render(initial.events) == "table create t . one");

    catalog.unreadable_slots.clear();
    // Even a refresh for a different table reads previously deferred records.
    Change(*feed, CatalogScope{.tables = {"other"}, .all_tables = false}, "admin");
    const auto change = CatalogPush(NextBytes(*watch));
    assert(change.whole == false && Render(change.events) == "slot create s t owner u");
}

void TestUnsettledCatalogSnapshot() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    catalog.unknown.insert("t");
    auto feed = MakeFeed(catalog);
    auto first = feed->Subscribe(true, {});
    assert(!CatalogPush(NextBytes(*first)).whole.has_value());
    catalog.unknown.clear();
    feed->Begin();
    feed->Refresh(CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    auto second = feed->Subscribe(true, {});
    assert(CatalogPush(NextBytes(*second)).whole == true);

    first.reset();
    second.reset();
    feed->Begin();
    auto during = feed->Subscribe(true, {});
    assert(!CatalogPush(NextBytes(*during)).whole.has_value());
    feed->Refresh(CatalogScope{.tables = {"t"}, .all_tables = false}, "admin", false);
    auto settled = feed->Subscribe(true, {});
    assert(CatalogPush(NextBytes(*settled)).whole == true);
}

void TestOverflowSendsResyncAndWholeCatalog() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    // Every push is larger than this history.
    auto feed = MakeFeed(catalog, 1U);
    auto watch = feed->Subscribe(true, {});
    const auto whole = CatalogPush(NextBytes(*watch));
    catalog.SetTable("t", "two");
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    catalog.SetTable("u", "three");
    Change(*feed, CatalogScope{.tables = {"u"}, .all_tables = false}, "admin");
    const auto resync = Parse(NextBytes(*watch));
    assert(resync.type == '>' && resync.items.size() == 5U && resync.items[0].value == "resync");
    assert(resync.items[1].value == whole.epoch && resync.items[2].value == "2");
    assert(resync.items[3].type == '_' && resync.items[4].type == '_');
    const auto again = CatalogPush(NextBytes(*watch));
    assert(again.revision == 2U && again.user_null);
    assert(Render(again.events) == "table create t . two|table create u . three");
    assert(!watch->Next());
}

void TestFailureEndsWatches() {
    struct Notify {
        std::size_t& calls;
        const bool& refuse_copy;
        Notify(std::size_t& count, const bool& armed) : calls(count), refuse_copy(armed) {}
        Notify(const Notify& other) : Notify(other.calls, other.refuse_copy) {
            if (refuse_copy) throw std::bad_alloc();
        }
        void operator()() const { ++calls; }
    };
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    auto feed = MakeFeed(catalog);
    std::size_t notified = 0U;
    bool refuse_copy = false;
    auto watch = feed->Subscribe(true, Notify(notified, refuse_copy));
    (void)NextBytes(*watch);
    refuse_copy = true;
    catalog.fail = true;
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    assert(notified == 1U);
    const auto end = watch->Next();
    assert(end && end->close && end->bytes->starts_with("-ERR INTERNAL "));
    assert(!watch->Next());
    // A new watch reads the whole catalog again, while the failed one stays ended.
    catalog.fail = false;
    catalog.SetTable("t", "two");
    const auto reads = catalog.reads;
    auto fresh = feed->Subscribe(true, {});
    assert(catalog.reads == reads + 1U);
    const auto whole = CatalogPush(NextBytes(*fresh));
    assert(Render(whole.events) == "table create t . two");
    catalog.SetTable("t", "three");
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    assert(CatalogPush(NextBytes(*fresh)).events.size() == 1U);
    assert(!watch->Next());
}

// WATCH CATALOG through the engine, without users.
struct EngineFixture {
    test::ScopedTempDir dir;
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    explicit EngineFixture(std::size_t feed_buffer_bytes = kDefaultFeedBufferBytes) : dir("chunkdb-catalog-watch") {
        CatalogConfig config;
        config.data_dir = dir.path();
        config.feed_buffer_bytes = feed_buffer_bytes;
        catalog = std::make_shared<TableCatalog>(config);
        engine = std::make_unique<CommandEngine>(EngineConfig{.require_auth = false}, catalog);
        // A catalog opened this way starts without tables.
        auto session = Session();
        assert(Run(*session, "CREATE TABLE default (n u8) CHUNK 4 x 4") == "+OK\r\n");
    }
    std::unique_ptr<SessionState> Session() {
        auto session = std::make_unique<SessionState>();
        assert(engine->Execute(*session, "HELLO 3\r\n").front() == '%');
        return session;
    }
    std::string Run(SessionState& session, const std::string& line) { return engine->Execute(session, line + "\r\n"); }
    std::unique_ptr<SessionState> Watcher() {
        auto session = Session();
        assert(Run(*session, "WATCH CATALOG").starts_with("%2\r\n$5\r\nepoch\r\n"));
        return session;
    }
};

bool HasEvent(const Push& push, std::string_view kind, std::string_view action, std::string_view name) {
    return std::any_of(push.events.begin(), push.events.end(), [&](const Event& event) {
        return event.kind == kind && event.action == action && event.name == name;
    });
}

void TestRenameDuringFirstCatalogRead() {
    using namespace std::chrono_literals;
    EngineFixture fixture;
    const auto epoch = fixture.catalog->Require("default")->store_id();
    struct InterleaveRename final : CommandEngineTestHook {
        void Run(Point point, std::string_view) override {
            if (point == Point::kAfterCatalogTablesCaptured) {
                captured.set_value();
                assert(renamed.get_future().wait_for(10s) == std::future_status::ready);
            } else if (point == Point::kBeforeCatalogRefresh) {
                renamed.set_value();
                assert(snapshot_read.get_future().wait_for(10s) == std::future_status::ready);
            }
        }
        std::promise<void> captured, renamed, snapshot_read;
    } hook;
    auto writer = fixture.Session();
    auto captured = hook.captured.get_future();
    fixture.engine->SetHookForTests(&hook);
    auto reading = std::async(std::launch::async, [&] {
        auto watcher = fixture.Watcher();
        auto frame = Parse(NextBytes(*watcher->catalog_watch));
        hook.snapshot_read.set_value();
        return std::pair{std::move(watcher), std::move(frame)};
    });
    assert(captured.wait_for(10s) == std::future_status::ready);
    assert(fixture.Run(*writer, "ALTER TABLE default RENAME TO renamed") == "+OK\r\n");
    auto [watcher, frame] = reading.get();
    fixture.engine->SetHookForTests(nullptr);
    assert(!fixture.catalog->Find("default"));
    assert(fixture.catalog->Require("renamed")->store_id() == epoch);
    assert(frame.items.at(7).value == "f" && frame.items.at(8).value == "incomplete");
    const auto& events = frame.items.at(5).items;
    assert(events.size() == 1U && Field(events.front(), "name").value == "default");
    assert(Field(Field(events.front(), "data"), "epoch").value == StoreIdHex(epoch));
    const auto change = CatalogPush(NextBytes(*watcher->catalog_watch));
    assert(change.whole == false && HasEvent(change, "table", "drop", "default"));
    assert(HasEvent(change, "table", "create", "renamed"));
}

void TestUnreadIdentityIsNotWhole() {
    FakeCatalog catalog;
    catalog.SetTable("readable", "one");
    catalog.SetTable("unreadable", "two");
    catalog.unknown.insert("unreadable");
    auto feed = MakeFeed(catalog);
    auto first = feed->Subscribe(true, {});
    const auto incomplete = CatalogPush(NextBytes(*first));
    assert(!incomplete.whole.has_value() && HasEvent(incomplete, "table", "create", "readable"));
    catalog.unknown.clear();
    Change(*feed, CatalogScope{.tables = {}, .all_tables = false}, "admin");
    auto second = feed->Subscribe(true, {});
    const auto complete = CatalogPush(NextBytes(*second));
    assert(complete.whole == true && HasEvent(complete, "table", "create", "unreadable"));
}

void TestRefusedStatementTakesNoRevision() {
    EngineFixture fixture;
    auto watcher = fixture.Watcher();
    const auto whole = CatalogPush(NextBytes(*watcher->catalog_watch));
    assert(HasEvent(whole, "table", "create", "default"));
    const auto recorded = *ReadCatalogRevision(fixture.dir.path());
    auto ddl = fixture.Session();
    // Refused before its decision: no mark, no revision, nothing to watch.
    assert(fixture.Run(*ddl, "ALTER TABLE default DROP COLUMN nosuch").starts_with("-ERR "));
    assert(!watcher->catalog_watch->Next());
    assert(*ReadCatalogRevision(fixture.dir.path()) == recorded);
    assert(fixture.Run(*ddl, "CREATE TABLE after_refusal (n u8) CHUNK 4 x 4") == "+OK\r\n");
    const auto created = CatalogPush(NextBytes(*watcher->catalog_watch));
    assert(created.revision == whole.revision + 1U);
    assert(HasEvent(created, "table", "create", "after_refusal"));
}

void TestIndexChangesAreTableEvents() {
    EngineFixture fixture;
    auto ddl = fixture.Session();
    assert(fixture.Run(*ddl, "ENABLE FEATURE 'secondary_indexes'") == "+OK\r\n");
    assert(fixture.Run(*ddl, "CREATE TABLE indexed (n u8, label text(80)) CHUNK 4 x 4") == "+OK\r\n");
    auto watcher = fixture.Watcher();
    (void)NextBytes(*watcher->catalog_watch);
    assert(fixture.Run(*ddl, "CREATE INDEX by_n ON indexed (n)") == "+OK\r\n");
    const auto create_bytes = NextBytes(*watcher->catalog_watch);
    const auto created = CatalogPush(create_bytes);
    assert(created.events.size() == 1U && HasEvent(created, "table", "alter", "indexed"));
    assert(create_bytes.find("$7\r\nindexes\r\n") != std::string::npos);
    assert(create_bytes.find("$6\r\nprefix\r\n_\r\n") != std::string::npos);
    assert(fixture.Run(*ddl, "CREATE INDEX IF NOT EXISTS by_n ON indexed (n)") == "+OK\r\n");
    assert(!watcher->catalog_watch->Next());
    assert(fixture.Run(*ddl, "DROP INDEX by_n ON indexed") == "+OK\r\n");
    const auto drop_bytes = NextBytes(*watcher->catalog_watch);
    const auto dropped = CatalogPush(drop_bytes);
    assert(dropped.events.size() == 1U && HasEvent(dropped, "table", "alter", "indexed"));
    assert(drop_bytes.find("$7\r\nindexes\r\n") == std::string::npos);
    assert(fixture.Run(*ddl, "CREATE INDEX by_label ON indexed (label PREFIX 7)") == "+OK\r\n");
    const auto prefix_bytes = NextBytes(*watcher->catalog_watch);
    assert(HasEvent(CatalogPush(prefix_bytes), "table", "alter", "indexed"));
    assert(prefix_bytes.find("$6\r\nprefix\r\n:7\r\n") != std::string::npos);
}

void TestIndexEventsStayInDecisionOrder() {
    EngineFixture fixture;
    auto creator = fixture.Session();
    auto dropper = fixture.Session();
    assert(fixture.Run(*creator, "ENABLE FEATURE 'secondary_indexes'") == "+OK\r\n");
    assert(fixture.Run(*creator, "CREATE TABLE indexed (n u8) CHUNK 4 x 4") == "+OK\r\n");
    auto watcher = fixture.Watcher();
    (void)NextBytes(*watcher->catalog_watch);

    struct PauseFirstRefresh final : CommandEngineTestHook {
        std::atomic<bool> first{true};
        std::latch ready{1};
        std::latch resume{1};
        void Run(Point point, std::string_view) override {
            if (point != Point::kBeforeCatalogRefresh || !first.exchange(false)) return;
            ready.count_down();
            resume.wait();
        }
    } hook;
    fixture.engine->SetHookForTests(&hook);
    std::string created, dropped;
    std::thread create([&] { created = fixture.Run(*creator, "CREATE INDEX by_n ON indexed (n)"); });
    hook.ready.wait();
    assert(CatalogFeedTestAccess::HoldsDdl(*fixture.catalog->Require("indexed")));
    std::latch dropping{1};
    std::thread drop([&] {
        dropping.count_down();
        dropped = fixture.Run(*dropper, "DROP INDEX by_n ON indexed");
    });
    dropping.wait();
    hook.resume.count_down();
    create.join();
    drop.join();
    fixture.engine->SetHookForTests(nullptr);
    assert(created == "+OK\r\n" && dropped == "+OK\r\n");
    const auto a = NextBytes(*watcher->catalog_watch);
    const auto b = NextBytes(*watcher->catalog_watch);
    assert(a.find("$7\r\nindexes\r\n") != std::string::npos);
    assert(b.find("$7\r\nindexes\r\n") == std::string::npos);
    assert(HasEvent(CatalogPush(a), "table", "alter", "indexed"));
    assert(HasEvent(CatalogPush(b), "table", "alter", "indexed"));
}

void TestUncertainIndexDropKeepsCatalogMarked() {
    EngineFixture fixture;
    auto ddl = fixture.Session();
    assert(fixture.Run(*ddl, "ENABLE FEATURE 'secondary_indexes'") == "+OK\r\n");
    assert(fixture.Run(*ddl, "CREATE TABLE indexed (n u8) CHUNK 4 x 4") == "+OK\r\n");
    assert(fixture.Run(*ddl, "CREATE INDEX by_n ON indexed (n)") == "+OK\r\n");
    auto watcher = fixture.Watcher();
    (void)NextBytes(*watcher->catalog_watch);
    const auto before = *ReadCatalogRevision(fixture.dir.path());
    {
        txn_test::ScopedEnv first("CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_SYNC_FAIL_ONCE", "1");
        txn_test::ScopedEnv completion("CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_COMPLETION_SYNC_FAIL_ONCE", "1");
        const auto reply = fixture.Run(*ddl, "DROP INDEX by_n ON indexed");
        assert(reply.starts_with("-ERR OUTCOME_UNKNOWN ") && reply.find("stage=index_manifest") != std::string::npos);
    }
    assert(fixture.catalog->Fence("indexed")->catalog_uncertain);
    const auto dir = fixture.dir.path() / "tables" / "indexed" / "indexes" / "1";
    assert(std::filesystem::exists(dir / "manifest"));
    const auto marked = *ReadCatalogRevision(fixture.dir.path());
    assert(marked.in_progress && marked.revision == before.revision);
    assert(!watcher->catalog_watch->Next());
    {
        auto joining = fixture.Watcher();
        assert(!CatalogPush(NextBytes(*joining->catalog_watch)).whole.has_value());
    }

    assert(fixture.Run(*ddl, "CREATE TABLE other_index_test (n u8)") == "+OK\r\n");
    assert(HasEvent(CatalogPush(NextBytes(*watcher->catalog_watch)), "table", "create", "other_index_test"));
    assert(ReadCatalogRevision(fixture.dir.path())->in_progress);
    assert(fixture.Run(*ddl, "RECOVER TABLE indexed") == "+OK\r\n");
    const auto settled = NextBytes(*watcher->catalog_watch);
    assert(HasEvent(CatalogPush(settled), "table", "alter", "indexed"));
    assert(settled.find("$7\r\nindexes\r\n") == std::string::npos);
    assert(!ReadCatalogRevision(fixture.dir.path())->in_progress);
    assert(!std::filesystem::exists(dir));
}

void TestUncertainIndexRecoverySettlesWithoutWatchers() {
    EngineFixture fixture;
    auto ddl = fixture.Session();
    assert(fixture.Run(*ddl, "ENABLE FEATURE 'secondary_indexes'") == "+OK\r\n");
    for (const std::string_view table : {"first_indexed", "second_indexed"}) {
        assert(fixture.Run(*ddl, "CREATE TABLE " + std::string(table) + " (n u8)") == "+OK\r\n");
        assert(fixture.Run(*ddl, "CREATE INDEX by_n ON " + std::string(table) + " (n)") == "+OK\r\n");
        txn_test::ScopedEnv first("CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_SYNC_FAIL_ONCE", "1");
        txn_test::ScopedEnv completion("CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_COMPLETION_SYNC_FAIL_ONCE", "1");
        const auto reply = fixture.Run(*ddl, "DROP INDEX by_n ON " + std::string(table));
        assert(reply.starts_with("-ERR OUTCOME_UNKNOWN ") && reply.find("stage=index_manifest") != std::string::npos);
        assert(ReadCatalogRevision(fixture.dir.path())->in_progress);
    }

    assert(fixture.Run(*ddl, "RECOVER TABLE first_indexed") == "+OK\r\n");
    assert(ReadCatalogRevision(fixture.dir.path())->in_progress);
    assert(fixture.Run(*ddl, "RECOVER TABLE second_indexed") == "+OK\r\n");
    const auto settled = *ReadCatalogRevision(fixture.dir.path());
    assert(!settled.in_progress);
    ddl.reset();
    fixture.engine = std::make_unique<CommandEngine>(EngineConfig{.require_auth = false}, fixture.catalog);
    auto watcher = fixture.Watcher();
    assert(CatalogPush(NextBytes(*watcher->catalog_watch)).revision == settled.revision);
    assert(*ReadCatalogRevision(fixture.dir.path()) == settled);
}

void TestCancelAfterCatalogMark() {
    EngineFixture fixture;
    auto watcher = fixture.Watcher();
    const auto whole = CatalogPush(NextBytes(*watcher->catalog_watch));
    const auto recorded = *ReadCatalogRevision(fixture.dir.path());
    auto ddl = fixture.Session();
    StatementControl control(StatementControl::Clock::time_point{}, 0U);
    assert(control.Start());
    struct CancelAtMark final : CommandEngineTestHook {
        explicit CancelAtMark(StatementControl& control) : control(control) {}
        void Run(Point point, std::string_view) override {
            if (point == Point::kAfterCatalogMark) assert(control.RequestStop(StatementStopReason::kCancelled));
        }
        StatementControl& control;
    } hook(control);
    fixture.engine->SetHookForTests(&hook);
    {
        const ScopedStatementControl statement(&control);
        assert(fixture.Run(*ddl, "CREATE TABLE cancelled_t (n u8) CHUNK 4 x 4").starts_with("-ERR CANCELLED "));
    }
    fixture.engine->SetHookForTests(nullptr);
    assert(!fixture.catalog->Find("cancelled_t"));
    assert(!watcher->catalog_watch->Next());
    assert(*ReadCatalogRevision(fixture.dir.path()) == recorded);
    assert(fixture.Run(*ddl, "CREATE TABLE next_t (n u8) CHUNK 4 x 4") == "+OK\r\n");
    const auto created = CatalogPush(NextBytes(*watcher->catalog_watch));
    assert(created.revision == whole.revision + 1U && HasEvent(created, "table", "create", "next_t"));
}

struct FeedCleanupFailure final : FeedTestHook {
    std::atomic<bool> armed{false};
    void Run(Point point, std::uint64_t) override {
        if (point == Point::kBeforeLingerPause && armed.exchange(false, std::memory_order_acq_rel))
            throw std::runtime_error("injected feed cleanup failure");
    }
};
// Tables keep a pointer to it after they are closed.
FeedCleanupFailure feed_failure;

void TestTableNeedingRecoveryKeepsWatch() {
    EngineFixture fixture;
    auto session = fixture.Session();
    assert(fixture.Run(*session, "CREATE TABLE realm (n u8) CHUNK 2 x 2") == "+OK\r\n");
    auto watcher = fixture.Watcher();
    (void)NextBytes(*watcher->catalog_watch);
    const auto table = fixture.catalog->Find("realm");
    {
        auto subscription = table->SubscribeFeed();
        FeedTestAccess::SetHook(*table, &feed_failure);
    }
    feed_failure.armed.store(true, std::memory_order_release);
    FeedTestAccess::ExpireLinger(*table);
    assert(FeedTestAccess::WaitLingerExpired(*table, std::chrono::seconds(10)));
    assert(fixture.catalog->Fence("realm"));
    // Statements on it fail; the watch keeps its record and goes on.
    assert(fixture.Run(*session, "ALTER TABLE realm ADD COLUMN extra u8 NULL").starts_with("-ERR "));
    assert(!watcher->catalog_watch->Next());
    // A new watch reads the whole catalog, the table included.
    auto late = fixture.Watcher();
    const auto whole = CatalogPush(NextPushBytes(*late->catalog_watch));
    assert(HasEvent(whole, "table", "create", "realm") && HasEvent(whole, "table", "create", "default"));
    assert(fixture.Run(*session, "CREATE TABLE later (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(HasEvent(CatalogPush(NextPushBytes(*watcher->catalog_watch)), "table", "create", "later"));
    assert(HasEvent(CatalogPush(NextPushBytes(*late->catalog_watch)), "table", "create", "later"));
}

void TestConcurrentStatements() {
    EngineFixture fixture;
    auto watcher = fixture.Watcher();
    auto first = CatalogPush(NextBytes(*watcher->catalog_watch));
    std::map<std::string, std::string> tables;
    std::uint64_t revision = first.revision;
    const auto apply = [&](const Push& push) {
        // Every event moves from the state of the previous one, in revision order.
        assert(push.revision > revision);
        revision = push.revision;
        for (const auto& event : push.events) {
            assert(event.kind == "table");
            const bool present = tables.contains(event.name);
            if (event.action == "create") { assert(!present); tables[event.name] = event.data; }
            else if (event.action == "alter") assert(present);
            else { assert(event.action == "drop" && present); tables.erase(event.name); }
        }
    };
    for (const auto& event : first.events) tables[event.name] = event.data;
    constexpr std::size_t kThreads = 4U, kRounds = 6U;
    std::vector<std::thread> threads;
    for (std::size_t t = 0; t < kThreads; ++t) {
        threads.emplace_back([&fixture, t] {
            auto session = fixture.Session();
            for (std::size_t round = 0; round < kRounds; ++round) {
                const auto name = "c" + std::to_string(t) + "_" + std::to_string(round);
                assert(fixture.Run(*session, "CREATE TABLE " + name + " (n u8) CHUNK 2 x 2") == "+OK\r\n");
                assert(fixture.Run(*session, "ALTER TABLE " + name + " ADD COLUMN m u8 NULL") == "+OK\r\n");
                if (round % 2U == 0U) assert(fixture.Run(*session, "DROP TABLE " + name) == "+OK\r\n");
            }
        });
    }
    for (auto& thread : threads) thread.join();
    while (auto frame = watcher->catalog_watch->Next()) {
        assert(!frame->close);
        // A statement whose change an earlier event carried sends progress.
        if (Parse(*frame->bytes).items.at(0).value == "progress") continue;
        apply(CatalogPush(*frame->bytes));
    }
    std::set<std::string> listed;
    for (const auto& info : fixture.catalog->List()) listed.insert(info.name);
    std::set<std::string> seen;
    for (const auto& [name, _] : tables) seen.insert(name);
    assert(seen == listed && listed.size() == 1U + kThreads * kRounds / 2U);
}

void TestRenameAndSwap() {
    EngineFixture fixture;
    auto session = fixture.Session();
    assert(fixture.Run(*session, "CREATE TABLE a (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(fixture.Run(*session, "CREATE TABLE b (n u8) CHUNK 2 x 2") == "+OK\r\n");
    auto watcher = fixture.Watcher();
    (void)NextBytes(*watcher->catalog_watch);
    assert(fixture.Run(*session, "ALTER TABLE a RENAME TO c") == "+OK\r\n");
    const auto renamed = CatalogPush(NextPushBytes(*watcher->catalog_watch));
    assert(renamed.events.size() == 2U && HasEvent(renamed, "table", "drop", "a") && HasEvent(renamed, "table", "create", "c"));
    assert(fixture.Run(*session, "SWAP TABLES b, c") == "+OK\r\n");
    const auto swapped = CatalogPush(NextPushBytes(*watcher->catalog_watch));
    assert(swapped.events.size() == 2U && HasEvent(swapped, "table", "alter", "b") && HasEvent(swapped, "table", "alter", "c"));
}

void TestPromotion() {
    EngineFixture fixture;
    auto session = fixture.Session();
    const std::string parent(32U, 'a');
    assert(fixture.Run(*session, "CREATE TABLE f (n u8) CHUNK 2 x 2 WITH follower = '" + parent + "'") == "+OK\r\n");
    auto watcher = fixture.Watcher();
    const auto before = CatalogPush(NextBytes(*watcher->catalog_watch));
    const auto promotion = fixture.Run(*session, "PROMOTE TABLE f");
    assert(promotion.starts_with("%4\r\n"));
    const auto key = promotion.find("$5\r\nepoch\r\n$32\r\n");
    assert(key != std::string::npos);
    const auto epoch = promotion.substr(key + std::string_view("$5\r\nepoch\r\n$32\r\n").size(), 32U);
    assert(epoch != parent);
    const auto frame = NextPushBytes(*watcher->catalog_watch);
    const auto after = CatalogPush(frame);
    assert(after.revision > before.revision && after.epoch == before.epoch);
    assert(after.events.size() == 1U && HasEvent(after, "table", "alter", "f"));
    assert(frame.find("$5\r\nepoch\r\n$32\r\n" + epoch + "\r\n") != std::string::npos);
}

void TestResyncWithSmallBudget() {
    EngineFixture fixture(2048U);
    auto session = fixture.Session();
    auto watcher = fixture.Watcher();
    const auto whole = CatalogPush(NextBytes(*watcher->catalog_watch));
    for (std::size_t i = 0; i < 8U; ++i)
        assert(fixture.Run(*session, "CREATE TABLE r" + std::to_string(i) + " (n u8) CHUNK 2 x 2") == "+OK\r\n");
    const auto resync = Parse(NextBytes(*watcher->catalog_watch));
    assert(resync.type == '>' && resync.items[0].value == "resync" && resync.items[1].value == whole.epoch);
    const auto again = CatalogPush(NextBytes(*watcher->catalog_watch));
    assert(again.revision == whole.revision + 8U && again.events.size() == 9U && HasEvent(again, "table", "create", "r7"));
    assert(!watcher->catalog_watch->Next());
}

void TestSecondWatchRefused() {
    EngineFixture fixture;
    auto watcher = fixture.Watcher();
    const auto* open = watcher->catalog_watch.get();
    assert(fixture.Run(*watcher, "WATCH default").starts_with("-ERR INVALID_ARGUMENT"));
    assert(fixture.Run(*watcher, "WATCH CATALOG").starts_with("-ERR INVALID_ARGUMENT"));
    assert(watcher->catalog_watch.get() == open && !watcher->watch);
    auto table = fixture.Session();
    assert(fixture.Run(*table, "WATCH default").starts_with("%2\r\n"));
    assert(fixture.Run(*table, "WATCH CATALOG").starts_with("-ERR INVALID_ARGUMENT") && !table->catalog_watch);
}

FeedPosition At(const StoreId& epoch, std::uint64_t revision) { return FeedPosition{.epoch = epoch, .revision = revision}; }

bool IsResync(const std::string& bytes) { return Parse(bytes).items.at(0).value == "resync"; }

void TestResumeAfter() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    auto feed = MakeFeed(catalog);
    // Keeps the history: it reads nothing after the whole catalog.
    auto keeper = feed->Subscribe(true, {});
    (void)NextBytes(*keeper);
    catalog.SetTable("t", "two");
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    const auto epoch = feed->epoch();
    // At a revision the history covers: only the later changes.
    auto behind = feed->Subscribe(true, {}, At(epoch, 0U));
    assert(behind->revision() == 0U);
    const auto change = CatalogPush(NextBytes(*behind));
    assert(change.revision == 1U);
    assert(Render(change.events) == "table alter t . two");
    assert(!behind->Next());
    // At the current revision: nothing until the next change.
    auto current = feed->Subscribe(true, {}, At(epoch, 1U));
    assert(current->revision() == 1U);
    assert(!current->Next());
    // Another epoch, or a revision ahead: resync, then the whole catalog.
    auto other = feed->Subscribe(true, {}, At(StoreId{1}, 1U));
    assert(IsResync(NextBytes(*other)));
    assert(CatalogPush(NextBytes(*other)).revision == 1U);
    auto ahead = feed->Subscribe(true, {}, At(epoch, 9U));
    assert(IsResync(NextBytes(*ahead)));
    assert(Render(CatalogPush(NextBytes(*ahead)).events) == "table create t . two");
}

// The last watch leaves while another resumes: the resumed watch keeps the
// records it found and receives the next change.
void TestLastUnwatchDuringResume() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    auto feed = MakeFeed(catalog);
    auto first = feed->Subscribe(true, {});
    (void)NextBytes(*first);
    const auto position = At(feed->epoch(), first->revision());
    std::thread leaving;
    CatalogFeedTestAccess::BeforeRegistration(*feed, [&] {
        // An UNWATCH started here waits until the resumed watch is registered.
        assert(!CatalogFeedTestAccess::Unlocked(*feed));
        leaving = std::thread([&] { first.reset(); });
    });
    auto resumed = feed->Subscribe(true, {}, position);
    leaving.join();
    CatalogFeedTestAccess::BeforeRegistration(*feed, {});
    assert(catalog.reads == 1U && resumed->revision() == position.revision);
    catalog.SetTable("t", "two");
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    assert(Render(CatalogPush(NextPushBytes(*resumed)).events) == "table alter t . two");
}

// Any allocation of a new watch may fail: the feed keeps serving statements
// and later watches, and keeps no records without a watch.
void TestFailedSubscribeAllocation() {
    for (const bool watched : {false, true}) {
        FakeCatalog catalog;
        catalog.SetTable("t", "one");
        auto feed = MakeFeed(catalog);
        const auto keeper = watched ? feed->Subscribe(true, {}) : nullptr;
        for (long allowed = 0; ; ++allowed) {
            assert(allowed < 1000);
            std::shared_ptr<CatalogSubscription> watch;
            allocation::fail_after = allowed;
            try { watch = feed->Subscribe(true, {}); } catch (const std::bad_alloc&) { assert(allocation::fail_after == -1); }
            allocation::fail_after = -1;
            const auto text = std::to_string(allowed);
            catalog.SetTable("t", text);
            const auto reads = catalog.reads;
            Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
            assert(catalog.reads == (watched || watch ? reads + 1U : reads));
            const auto next = feed->Subscribe(true, {});
            assert(Render(CatalogPush(NextBytes(*next)).events) == "table create t . " + text);
            if (watch) break;
        }
    }
}

void TestProgressCoalesces() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    auto feed = MakeFeed(catalog);
    auto watch = feed->Subscribe(true, {});
    (void)NextBytes(*watch);
    const CatalogScope scope{.tables = {"t"}, .all_tables = false};
    Change(*feed, scope, "admin");
    Change(*feed, scope, "admin");
    assert(ProgressRevision(NextBytes(*watch)) == 2U);
    assert(!watch->Next());

    Change(*feed, scope, "admin");
    catalog.SetTable("t", "two");
    Change(*feed, scope, "admin");
    const auto changed = CatalogPush(NextBytes(*watch));
    assert(changed.revision == 4U && Render(changed.events) == "table alter t . two");
    assert(!watch->Next());
}

void TestDurableClock() {
    test::ScopedTempDir dir("chunkdb-catalog-clock");
    StoreId epoch{};
    {
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        epoch = clock.epoch();
        assert(clock.revision() == 0U);
        // A start writes nothing: the first mark creates the record.
        assert(!ReadCatalogRevision(dir.path()).has_value());
        clock.Begin();
        assert(ReadCatalogRevision(dir.path())->in_progress);
        assert(clock.End() == 1U);
        assert((*ReadCatalogRevision(dir.path()) == CatalogRevisionRecord{.epoch = epoch, .revision = 1U}));
        // A read while a statement runs takes a new revision, still marked.
        clock.Begin();
        assert(clock.Snapshot() == 2U);
        assert(ReadCatalogRevision(dir.path())->revision == 2U);
        clock.Begin();
        assert(clock.End() == 3U);
        assert(ReadCatalogRevision(dir.path())->in_progress);
        // Stopped while a statement runs, as a crash stops it.
    }
    {
        // The catalog may have changed after revision 3: the start takes 4.
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        assert(clock.epoch() == epoch && clock.revision() == 4U);
        // The record is still marked: a read takes a new revision and records it.
        assert(clock.Snapshot() == 5U);
        assert((*ReadCatalogRevision(dir.path()) == CatalogRevisionRecord{.epoch = epoch, .revision = 5U}));
        // Unmarked now: a read keeps it.
        assert(clock.Snapshot() == 5U);
    }
    {
        // Unchanged after a clean stop.
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        assert(clock.epoch() == epoch && clock.revision() == 5U);
    }
    {
        // Several writers: the record stays marked, and the next start moves on.
        CatalogClock shared(dir.path(), CatalogClock::Mode::kShared);
        shared.Begin();
        (void)shared.End();
        assert((*ReadCatalogRevision(dir.path()) == CatalogRevisionRecord{.epoch = epoch, .revision = 5U, .in_progress = true}));
    }
    {
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        assert(clock.epoch() == epoch && clock.revision() == 6U);
    }
    // A damaged record starts a new epoch.
    auto bytes = EncodeCatalogRevision(CatalogRevisionRecord{.epoch = epoch, .revision = 5U});
    bytes[30] ^= 1U;
    {
        std::ofstream out(dir.path() / std::string(kCatalogRevisionFileName), std::ios::binary | std::ios::trunc);
        out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    }
    bool refused = false;
    try { (void)DecodeCatalogRevision(bytes); } catch (const std::runtime_error&) { refused = true; }
    assert(refused);
    {
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        assert(clock.epoch() != epoch && clock.revision() == 0U);
    }
    // A missing record starts a new epoch as well.
    std::filesystem::remove(dir.path() / std::string(kCatalogRevisionFileName));
    {
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        assert(clock.epoch() != epoch);
        (void)clock.Snapshot();
        assert(ReadCatalogRevision(dir.path())->epoch == clock.epoch());
    }
}

void TestCancelKeepsNeededMark() {
    test::ScopedTempDir dir("chunkdb-catalog-cancel-mark");
    CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
    clock.Begin();
    clock.Begin();
    assert(clock.End() == 1U);
    assert(ReadCatalogRevision(dir.path())->in_progress);
    // The remaining statement was stopped before applying, so the committed
    // revision stands and its mark clears.
    assert(clock.End(false) == 1U);
    const auto settled = *ReadCatalogRevision(dir.path());
    assert(settled.revision == 1U && !settled.in_progress);

    clock.Begin();
    clock.Begin();
    assert(clock.End(false) == 1U);
    assert(ReadCatalogRevision(dir.path())->in_progress);
    clock.Hold(true);
    assert(clock.End(false) == 1U);
    assert(ReadCatalogRevision(dir.path())->in_progress);
}

void TestDurableResume() {
    test::ScopedTempDir dir("chunkdb-catalog-resume");
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    const auto feed_at = [&] {
        return std::make_shared<CatalogFeed>([&catalog](const CatalogScope& scope) { return catalog.Read(scope); }, 1U << 20U,
            std::make_unique<CatalogClock>(dir.path(), CatalogClock::Mode::kDurable));
    };
    FeedPosition seen;
    {
        auto feed = feed_at();
        auto watch = feed->Subscribe(true, {});
        (void)NextBytes(*watch);
        catalog.SetTable("t", "two");
        Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
        seen = At(feed->epoch(), CatalogPush(NextBytes(*watch)).revision);
        // A statement that changes nothing moves the watch on with progress.
        Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
        seen.revision = ProgressRevision(NextBytes(*watch));
    }
    {
        // After a restart, a consumer at the last revision continues without
        // the whole catalog.
        auto feed = feed_at();
        auto watch = feed->Subscribe(true, {}, seen);
        assert(feed->epoch() == seen.epoch && watch->revision() == seen.revision);
        assert(!watch->Next());
        catalog.SetTable("t", "three");
        Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
        assert(Render(CatalogPush(NextBytes(*watch)).events) == "table alter t . three");
        // One step behind: the history after the restart does not hold it.
        auto behind = feed->Subscribe(true, {}, At(seen.epoch, seen.revision - 1U));
        assert(IsResync(NextBytes(*behind)));
    }
}

void TestCatalogDefaultsAcrossStarts() {
    test::ScopedTempDir dir("chunkdb-catalog-defaults");
    CatalogConfig config;
    config.data_dir = dir.path();
    const auto watch = [&](const std::string& after, bool resync) {
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3").starts_with("%"));
        if (after.empty()) assert(engine.Execute(session, "CREATE TABLE inherited (n u8) CHUNK 4 x 4") == "+OK\r\n");
        const auto reply = engine.Execute(session, after.empty() ? "WATCH CATALOG" : "WATCH CATALOG AFTER " + after);
        const auto start = Parse(reply);
        const auto position = Field(start, "epoch").value + " " + Field(start, "revision").value;
        if (resync) {
            assert(position != after);
            assert(IsResync(NextBytes(*session.catalog_watch)));
        } else if (!after.empty()) {
            assert(position == after);
            assert(!session.catalog_watch->Next());
            return position;
        }
        const auto whole = Parse(NextBytes(*session.catalog_watch));
        assert(whole.items.at(0).value == "catalog");
        const auto& events = whole.items.at(5).items;
        const auto table = std::find_if(events.begin(), events.end(), [](const Resp& event) {
            return Field(event, "kind").value == "table" && Field(event, "name").value == "inherited";
        });
        assert(table != events.end());
        const auto& options = Field(Field(*table, "data"), "options");
        assert(Field(options, "feed_buffer_bytes").value == std::to_string(config.feed_buffer_bytes));
        assert(Field(options, "slot_max_bytes").value == std::to_string(config.slot_max_bytes));
        return position;
    };
    auto position = watch({}, false);
    config.feed_buffer_bytes /= 2U;
    position = watch(position, true);
    config.slot_max_bytes /= 2U;
    position = watch(position, true);
    (void)watch(position, false);
}

void TestCatalogRecordUpgrade(std::string_view old_format) {
    test::ScopedTempDir dir("chunkdb-catalog-slot-upgrade");
    CatalogConfig config;
    config.data_dir = dir.path();
    {
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3").starts_with("%"));
        assert(engine.Execute(session, "CREATE TABLE realm (n u8) CHUNK 4 x 4") == "+OK\r\n");
        assert(engine.Execute(session, "CREATE SLOT 'old_slot' ON realm AREA 0 0 TO 1 1") == "+OK\r\n");
    }
    auto record = ReadCatalogRevision(dir.path()).value();
    assert(!record.in_progress);
    const std::string_view format = "slot_areaswatch_channelcatalog_complete_snapshot";
    std::vector<std::uint8_t> inputs(format.begin(), format.end());
    WriteLe64(inputs, config.feed_buffer_bytes);
    WriteLe64(inputs, config.slot_max_bytes);
    const auto digest = crypto::Sha256Of(inputs);
    assert(std::equal(record.digest.begin(), record.digest.end(), digest.begin()));
    // Install a saved position from an earlier catalog format.
    std::vector<std::uint8_t> old_inputs(old_format.begin(), old_format.end());
    WriteLe64(old_inputs, config.feed_buffer_bytes);
    WriteLe64(old_inputs, config.slot_max_bytes);
    const auto old_digest = crypto::Sha256Of(old_inputs);
    std::copy_n(old_digest.begin(), record.digest.size(), record.digest.begin());
    const auto bytes = EncodeCatalogRevision(record);
    {
        std::ofstream out(dir.path() / std::string(kCatalogRevisionFileName), std::ios::binary | std::ios::trunc);
        out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
        out.close();
        assert(out);
    }

    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3").starts_with("%"));
    const auto position = StoreIdHex(record.epoch) + " " + std::to_string(record.revision);
    const auto start = Parse(engine.Execute(session, "WATCH CATALOG AFTER " + position));
    assert(Field(start, "epoch").value == StoreIdHex(record.epoch));
    assert(std::stoull(Field(start, "revision").value) > record.revision);
    assert(IsResync(NextBytes(*session.catalog_watch)));
    const auto whole = Parse(NextBytes(*session.catalog_watch));
    assert(whole.items.at(0).value == "catalog");
    assert(whole.items.at(7).type == '#' && whole.items.at(7).value == "t");
    assert(whole.items.at(8).type == '$' && whole.items.at(8).value == "snapshot");
    const auto& events = whole.items.at(5).items;
    const auto slot = std::find_if(events.begin(), events.end(), [](const Resp& event) {
        return Field(event, "kind").value == "slot" && Field(event, "name").value == "old_slot";
    });
    assert(slot != events.end());
    const auto& filters = Field(Field(*slot, "data"), "filters");
    const auto& areas = Field(filters, "areas");
    assert(areas.type == '*' && areas.items.size() == 1U);
    assert(Field(filters, "channels").type == '_');

    SessionState writer;
    assert(engine.Execute(writer, "HELLO 3").starts_with("%"));
    assert(engine.Execute(writer, "CREATE SLOT 'new_slot' ON realm CHANNEL 'orders', 'audit', 'orders'") == "+OK\r\n");
    const auto update = Parse(NextBytes(*session.catalog_watch));
    assert(update.items.at(0).value == "catalog" && update.items.at(5).items.size() == 1U);
    const auto& created = update.items.at(5).items.front();
    assert(Field(created, "kind").value == "slot" && Field(created, "name").value == "new_slot");
    const auto& channels = Field(Field(Field(created, "data"), "filters"), "channels");
    assert(channels.type == '*' && channels.items.size() == 2U);
    assert(channels.items[0].value == "audit" && channels.items[1].value == "orders");
}

void ArmFailpoint(const char* name) {
#ifdef _WIN32
    (void)_putenv_s(name, "1");
#else
    (void)setenv(name, "1", 1);
#endif
}

void TestSnapshotCertifiesTableTopologyOnly() {
    EngineFixture fixture;
    auto session = fixture.Session();
    assert(fixture.Run(*session, "CREATE SLOT 'saved' ON default") == "+OK\r\n");
    ArmFailpoint("CHUNKDB_FAILPOINT_TABLESET_REOPEN_FAIL_ONCE");
    assert(fixture.Run(*session, "ALTER TABLE default SET checkpoint_updates = 32").starts_with("-ERR INTERNAL "));
    const auto fence = fixture.catalog->Fence("default");
    assert(fence && fence->info);
    auto watcher = fixture.Watcher();
    const auto whole = CatalogPush(NextBytes(*watcher->catalog_watch));
    assert(whole.whole == true && HasEvent(whole, "table", "create", "default"));
    assert(!HasEvent(whole, "slot", "create", "saved"));
}

template <typename Fn> bool Throws(Fn&& fn) {
    try {
        fn();
    } catch (const std::runtime_error&) {
        return true;
    }
    return false;
}

void TestStatementDuringSubscribeRead() {
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    auto feed = MakeFeed(catalog);
    Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
    const auto epoch = feed->epoch();
    // A CREATE TABLE begins while the first watch reads the catalog, and its
    // table is already there when the read reaches it.
    bool begun = false;
    catalog.during_whole_read = [&] {
        if (begun) return;
        begun = true;
        feed->Begin();
        catalog.SetTable("t2", "new");
    };
    auto watch = feed->Subscribe(true, {}, At(epoch, 1U));
    // The read is not the catalog of revision 1: the consumer rebuilds.
    assert(watch->revision() == 2U);
    assert(IsResync(NextBytes(*watch)));
    const auto whole = CatalogPush(NextBytes(*watch));
    assert(whole.revision == 2U);
    assert(Render(whole.events) == "table create t . one|table create t2 . new");
    // The statement ends: the read already showed its change.
    feed->Refresh(CatalogScope{.tables = {"t2"}, .all_tables = false}, "admin");
    assert(ProgressRevision(NextBytes(*watch)) == 3U);
    assert(!watch->Next());
}

void TestFailedRecordWrites() {
    test::ScopedTempDir dir("chunkdb-catalog-write-fail");
    StoreId epoch{};
    {
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        epoch = clock.epoch();
        // A mark that cannot be written refuses the statement.
        ArmFailpoint("CHUNKDB_FAILPOINT_CATALOG_REVISION_WRITE_FAIL_ONCE");
        assert(Throws([&] { clock.Begin(); }));
        assert(!ReadCatalogRevision(dir.path()).has_value());
        clock.Begin();
        clock.Begin();
        ArmFailpoint("CHUNKDB_FAILPOINT_CATALOG_REVISION_WRITE_FAIL_ONCE");
        assert(Throws([&] { (void)clock.End(); }));
        // The record is unknown after the failure: the next mark is written again.
        clock.Begin();
        const auto marked = *ReadCatalogRevision(dir.path());
        assert(marked.in_progress && marked.revision == 1U);
        // Stopped with statements running, as a crash stops them.
    }
    {
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        assert(clock.epoch() == epoch && clock.revision() == 2U);
        clock.Begin();
        ArmFailpoint("CHUNKDB_FAILPOINT_CATALOG_REVISION_WRITE_FAIL_ONCE");
        assert(Throws([&] { (void)clock.End(); }));
        // Revision 3 was never handed out; a read records it first.
        assert(clock.Snapshot() == 3U);
        assert((*ReadCatalogRevision(dir.path()) == CatalogRevisionRecord{.epoch = epoch, .revision = 3U}));
        // Held: marked even with nothing running, and a read takes a new revision.
        clock.Hold(true);
        assert(ReadCatalogRevision(dir.path())->in_progress);
        assert(clock.Snapshot() == 4U);
        assert(ReadCatalogRevision(dir.path())->in_progress);
        // Released, a settled refresh at the current revision clears the mark.
        clock.Hold(false);
        clock.Settle(3U);
        assert(ReadCatalogRevision(dir.path())->in_progress);
        clock.Settle(4U);
        assert((*ReadCatalogRevision(dir.path()) == CatalogRevisionRecord{.epoch = epoch, .revision = 4U}));
    }
    {
        CatalogClock clock(dir.path(), CatalogClock::Mode::kDurable);
        assert(clock.revision() == 4U);
    }
}

void TestUnreadTableKeepsMark() {
    test::ScopedTempDir dir("chunkdb-catalog-unread");
    FakeCatalog catalog;
    catalog.SetTable("t", "one");
    const auto feed_at = [&] {
        return std::make_shared<CatalogFeed>([&catalog](const CatalogScope& scope) { return catalog.Read(scope); }, 1U << 20U,
            std::make_unique<CatalogClock>(dir.path(), CatalogClock::Mode::kDurable));
    };
    FeedPosition seen;
    {
        auto feed = feed_at();
        auto watch = feed->Subscribe(true, {});
        (void)NextBytes(*watch);
        catalog.unknown.insert("t");
        Change(*feed, CatalogScope{.tables = {"t"}, .all_tables = false}, "admin");
        seen = At(feed->epoch(), ProgressRevision(NextBytes(*watch)));
        // Its slots may differ from the published records: the record stays marked.
        assert(ReadCatalogRevision(dir.path())->in_progress);
    }
    catalog.unknown.clear();
    {
        auto feed = feed_at();
        auto watch = feed->Subscribe(true, {}, seen);
        assert(IsResync(NextBytes(*watch)));
    }
}

}  // namespace

int main() {
    TestNoSubscriberReadsNothing();
    TestWholeCatalogThenChanges();
    TestUsersHiddenWithoutManagesUsers();
    TestUnknownTableKeepsRecords();
    TestInitialCatalogDefersUnreadableSlots();
    TestOverflowSendsResyncAndWholeCatalog();
    TestFailureEndsWatches();
    TestRefusedStatementTakesNoRevision();
    TestIndexChangesAreTableEvents();
    TestIndexEventsStayInDecisionOrder();
    TestUncertainIndexDropKeepsCatalogMarked();
    TestUncertainIndexRecoverySettlesWithoutWatchers();
    TestCancelAfterCatalogMark();
    TestRenameDuringFirstCatalogRead();
    TestUnreadIdentityIsNotWhole();
    TestTableNeedingRecoveryKeepsWatch();
    TestConcurrentStatements();
    TestRenameAndSwap();
    TestPromotion();
    TestResyncWithSmallBudget();
    TestSecondWatchRefused();
    TestResumeAfter();
    TestLastUnwatchDuringResume();
    TestFailedSubscribeAllocation();
    TestProgressCoalesces();
    TestDurableClock();
    TestCancelKeepsNeededMark();
    TestDurableResume();
    TestCatalogDefaultsAcrossStarts();
    TestCatalogRecordUpgrade("slot_areas");  // Before slot filter maps included channels.
    TestCatalogRecordUpgrade("slot_areaswatch_channel");  // Before the explicit snapshot marker.
    TestStatementDuringSubscribeRead();
    TestFailedRecordWrites();
    TestUnreadTableKeepsMark();
    TestUnsettledCatalogSnapshot();
    TestSnapshotCertifiesTableTopologyOnly();
}
