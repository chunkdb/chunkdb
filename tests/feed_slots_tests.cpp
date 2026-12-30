#include <cassert>
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <condition_variable>
#include <fstream>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <future>
#include <thread>

#include "chunkdb/engine.hpp"
#include "feed_slots.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "feed_slot_records.hpp"
#include "feed_test_utils.hpp"
#include "slot_watch.hpp"
#include "chunkdb/file_layout.hpp"
#include "wal_writer.hpp"
#include "store_manifest.hpp"
#include "feature_flags.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::feed_test;
using chunkdb::test::ScopedTempDir;

CatalogConfig SlotsConfig(const std::filesystem::path& path) {
    auto config = Config(path);
    config.slot_sync_interval = std::chrono::hours(1);
    config.default_options.wal_group_commit_updates = 1000U;
    return config;
}
std::size_t TableArchives(const std::filesystem::path& table) {
    const auto dir = table / kFeedArchiveDirName;
    if (!std::filesystem::exists(dir)) return 0U;
    std::size_t count = 0U;
    for (const auto& entry : std::filesystem::directory_iterator(dir))
        if (entry.path().extension() == ".wal") ++count;
    return count;
}
std::size_t Archives(const std::filesystem::path& root) { return TableArchives(root / "tables" / "default"); }
void EqualEntry(const FeedEntry& expected, const FeedEntry& actual) {
    assert(expected.kind == actual.kind && expected.position == actual.position);
    assert(expected.commit_time_ms == actual.commit_time_ms && expected.schema_version == actual.schema_version);
    assert(expected.user == actual.user);
    assert(expected.messages == actual.messages);
    assert(expected.tag ? actual.tag && *expected.tag == *actual.tag : !actual.tag);
    EqualBlocks(expected.blocks, actual.blocks);
}
void ConditionalSlotChanges() {
    ScopedTempDir dir("chunkdb-feed-slots-conditional");
    auto config = SlotsConfig(dir.path());
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto created = table->CreateFeedSlot("consumer", true);
    auto feed = table->SubscribeFeed();
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, Bits(123U));
    }
    (void)Next(*feed);
    const auto root = dir.path() / "tables" / "default";
    const auto wal = ChunkWalPath(root, table->geometry(), {0, 0});
    const bool wal_before = std::filesystem::exists(wal);
    const auto bytes = LoadFile(root / kFeedSlotsFileName);
    const auto slots = table->ListFeedSlots(true);
    assert(slots.size() == 1U);
    const auto repeated = table->CreateFeedSlot("consumer", true);
    assert(repeated.position == created.position && repeated.durable_watermark == slots[0].durable_watermark);
    assert(!repeated.lost);
    table->DropFeedSlot("absent", true);
    assert(LoadFile(root / kFeedSlotsFileName) == bytes);
    // Even a staged write remains staged: a conditional no-op must not pause
    // the table/feed or run the exclusive operation's WAL flush.
    assert(std::filesystem::exists(wal) == wal_before);
    assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("consumer"); }));
    assert(txn_test::Throws([&] { table->DropFeedSlot("absent"); }));
    assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("bad name", true); }));
    assert(txn_test::Throws([&] { table->DropFeedSlot("bad name", true); }));
    { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, Bits(124U)); }
    assert(MatchesBitsRow(Next(*feed)->blocks[0].after, 124U));
    table->DropFeedSlot("consumer", true);
    table->DropFeedSlot("consumer", true);
    assert(table->ListFeedSlots(true).empty());
}

// A user cannot create a slot with a name of the server. One that exists from
// before the rule stays usable.
void ReservedSlotNames() {
    ScopedTempDir dir("chunkdb-feed-slots-reserved");
    const auto config = SlotsConfig(dir.path());
    const auto root = dir.path() / "tables" / "default";
    StoreId epoch{};
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        const auto table = catalog.Find("default");
        for (const bool if_not_exists : {false, true}) {
            try {
                (void)table->CreateFeedSlot("chunkdb_mine", if_not_exists);
                assert(false);
            } catch (const std::invalid_argument& error) {
                assert(std::string_view(error.what()).find("reserved for the server") != std::string_view::npos);
            }
        }
        assert(table->ListFeedSlots(true).empty());
        epoch = table->CreateFeedSlot("chunkdb").position.epoch;
        (void)table->CreateFeedSlot("my_chunkdb_slot");
    }
    auto records = *ReadFeedSlotRecords(root, epoch);
    assert(records.slots.front().name == "chunkdb");
    records.slots.front().name = "chunkdb_old";
    WriteFeedSlotRecords(root, records);

    TableCatalog catalog(config);
    const auto table = catalog.Find("default");
    const auto slot = table->CreateFeedSlot("chunkdb_old", true);
    assert(slot.name == "chunkdb_old" && slot.position.epoch == epoch && !slot.lost);
    table->DropFeedSlot("chunkdb_old");
    assert(table->ListFeedSlots(true).size() == 1U);
    assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("chunkdb_old", true); }));
}

void IndexedSlotStatus() {
    struct LookupCount : FeedSlotTestHook {
        std::atomic<std::size_t> lookups{0U};
        void Run(Point point, std::uint64_t probes) override {
            if (point != Point::kSlotLookup) return;
            assert(probes > 0U && probes <= 7U);
            ++lookups;
        }
    } count;
    ScopedTempDir dir("chunkdb-indexed-slot-status");
    const auto config = SlotsConfig(dir.path());
    StoreId epoch{};
    {
        TableCatalog catalog(config);
        epoch = CreateDefault(catalog)->store_id();
    }
    FeedSlotRecords records{epoch, 0U, {}};
    // Keep the persisted record vector in descending name order. The index
    // must be built on open without changing listing order.
    for (unsigned i = 164U; i > 100U; --i) records.slots.push_back({"s" + std::to_string(i), 0U});
    MarkFeedSlotRecordLost(records.slots.back());
    WriteFeedSlotRecords(dir.path() / "tables" / "default", records);
    TableCatalog catalog(config);
    const auto table = catalog.Find("default");
    FeedSlotTestAccess::SetHook(*table, &count);
    const auto status = [&](std::string_view name) { return FeedSlotTestAccess::GetStatus(*table, name); };
    assert(status("s102").position.epoch == epoch && count.lookups == 1U);
    try { (void)status("s101"); assert(false); }
    catch (const FeedSlotLostError& error) { assert(error.reason() == "retention_limit"); }
    assert(table->ListFeedSlots(true).front().name == "s164");
    // Removing the first vector record shifts every other offset. Reusing
    // its name appends a new record and requires another index publication.
    table->DropFeedSlot("s164");
    assert(status("s102").position.epoch == epoch);
    try { (void)status("s164"); assert(false); }
    catch (const FeedSlotNotFoundError&) {}
    const auto recreated = table->CreateFeedSlot("s164");
    assert(status("s164").position == recreated.position);
    assert(table->ListFeedSlots(true).back().name == "s164");
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void ConcurrentConditionalSlots() {
    ScopedTempDir dir("chunkdb-feed-slots-conditional-concurrent");
    TableCatalog catalog(SlotsConfig(dir.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    std::barrier start(3);
    std::array<FeedSlot, 2> replies;
    std::array<std::exception_ptr, 2> errors;
    std::array<std::thread, 2> threads;
    for (std::size_t i = 0U; i < threads.size(); ++i) {
        threads[i] = std::thread([&, i] {
            start.arrive_and_wait();
            try { replies[i] = table->CreateFeedSlot("consumer", true); }
            catch (const std::exception&) { errors[i] = std::current_exception(); }
        });
    }
    start.arrive_and_wait();
    for (auto& thread : threads) thread.join();
    for (const auto& error : errors) if (error) std::rethrow_exception(error);
    const auto slots = table->ListFeedSlots(true);
    assert(slots.size() == 1U && replies[0].position == replies[1].position && slots[0].position == replies[0].position);
}

void ConditionalLostSlot() {
    ScopedTempDir dir("chunkdb-feed-slots-conditional-lost");
    auto config = SlotsConfig(dir.path());
    const auto root = dir.path() / "tables" / "default";
    StoreId epoch{};
    FeedPosition position;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        position = table->CreateFeedSlot("consumer").position;
        epoch = table->Info().store_id;
    }
    auto records = *ReadFeedSlotRecords(root, epoch);
    records.slots[0].lost = true;
    WriteFeedSlotRecords(root, records);
    const auto before = LoadFile(root / kFeedSlotsFileName);
    TableCatalog reopened(config);
    auto table = reopened.Find("default");
    const auto unchanged = table->CreateFeedSlot("consumer", true);
    assert(unchanged.lost && unchanged.position == position && unchanged.durable_watermark == records.durable_watermark);
    assert(table->ListFeedSlots().empty() && table->ListFeedSlots(true).size() == 1U);
    assert(LoadFile(root / kFeedSlotsFileName) == before);
}

void AllMutationsAndRelease() {
    ScopedTempDir dir("chunkdb-feed-slots-mutations");
    TableCatalog catalog(SlotsConfig(dir.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto slot = table->CreateFeedSlot("slow");
    const auto fast = table->CreateFeedSlot("fast");
    auto feed = table->SubscribeFeed();
    std::vector<std::shared_ptr<const FeedEntry>> expected;
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        for (std::uint32_t i = 0U; i < 16U; ++i) {
            ScopedWriteUser user("alice");
            const auto before = store.ReadChunkState(0, 0);
            const auto value = i + 1U;
            if (i % 8U == 0U) store.SetBlockBits(0, 0, Bits(value));
            else if (i % 8U == 1U) {
                auto state = before;
                txn_test::SetCounter(&state, value);
                (void)store.SetChunkStateBytes(0, 0, state.payload, state.presence_bitmap);
            } else if (i % 8U == 2U) {
                auto state = before;
                txn_test::SetCounter(&state, value);
                assert(store.WriteChunkState(0, 0, std::move(state), before.version).ok);
            } else if (i % 8U == 3U) {
                auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
                auto a = store.ReadChunkStateAt(*snapshot, 0, 0);
                auto b = store.ReadChunkStateAt(*snapshot, 1, 0);
                txn_test::SetCounter(&a, value);
                txn_test::SetCounter(&b, value + 100U);
                (void)store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(a)}, {{1, 0}, std::move(b)}});
            } else if (i % 8U == 4U) {
                assert(store.ApplyChunkBatch(0, 0, true, before.version,
                    {{true, 0, 0, Bits(value)}, {true, 1, 0, Bits(value + 100U)}}).ok);
            } else if (i % 8U == 5U) {
                auto state = before;
                txn_test::SetCounter(&state, value);
                assert(store.CasChunkStateBytes(0, 0, before.version, state.payload, state.presence_bitmap).ok);
            } else if (i % 8U == 6U) store.SetBlock(0, 0, {{"bits", BitsValue{Bits(value)}}});
            else assert(store.UnsetBlock(0, 0, before.version).ok);
            expected.push_back(Next(*feed));
            assert(!store.CasChunkStateBytes(0, 0, before.version, before.payload, before.presence_bitmap).ok);
            if (i % 2U == 1U) {
                store.CheckpointForTests(0, 0);
                store.CheckpointForTests(1, 0);
            }
        }
        auto empty = store.ReadChunkState(0, 0);
        std::fill(empty.payload.begin(), empty.payload.end(), 0U);
        std::fill(empty.presence_bitmap.begin(), empty.presence_bitmap.end(), 0U);
        (void)store.SetChunkStateBytes(0, 0, empty.payload, empty.presence_bitmap);
        expected.push_back(Next(*feed));
        store.CheckpointForTests(0, 0);
    }
    assert(Archives(dir.path()) != 0U);
    FeedSlotTestAccess::Sync(*table);
    {
        auto reader = table->ReadFeedArchive(slot.position);
        for (const auto& change : expected) {
            auto entry = reader.Next();
            assert(entry);
            EqualEntry(*change, *entry);
        }
        assert(!reader.Next());
    }
    const auto frontier = table->ListFeedSlots().front().durable_watermark;
    const auto count = Archives(dir.path());
    table->AdvanceFeedSlot("fast", {fast.position.epoch, frontier});
    assert(Archives(dir.path()) == count);
    assert(txn_test::Throws([&] { table->AdvanceFeedSlot("slow", {slot.position.epoch, frontier + 1U}); }));
    auto foreign = slot.position;
    foreign.epoch[0] ^= 1U;
    assert(txn_test::Throws([&] { table->AdvanceFeedSlot("slow", foreign); }));
    table->AdvanceFeedSlot("slow", {slot.position.epoch, frontier});
    assert(Archives(dir.path()) == 0U);
    assert(txn_test::Throws([&] { (void)table->ReadFeedArchive(slot.position); }));
    assert(txn_test::Throws([&] { table->AdvanceFeedSlot("slow", slot.position); }));
    feed.reset();
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, Bits(999U));
    }
    FeedSlotTestAccess::Sync(*table);
    {
        auto reader = table->ReadFeedArchive({slot.position.epoch, frontier});
        const auto entry = reader.Next();
        assert(entry && !entry->user && entry->blocks.size() == 1U);
        assert(!reader.Next());
    }
    table->DropFeedSlot("slow");
    table->DropFeedSlot("fast");
    assert(table->ListFeedSlots().empty());
}

bool OnlyMessage(const FeedEntry& entry, const FeedMessage& message) {
    return entry.messages.size() == 1U && entry.messages[0] == message;
}
// A slot replays each message from the WAL frame its commit wrote, also after
// a checkpoint archived that WAL and the server restarted.
void MessagesInSlotHistory() {
    ScopedTempDir dir("chunkdb-feed-slots-messages");
    const auto config = SlotsConfig(dir.path());
    const FeedMessage paid{"orders", "paid"}, cas{"orders", "cas"};
    const FeedMessage both{"orders.moved", std::string("\0\1", 2U)}, same{"audit", ""};
    FeedPosition start;
    std::vector<std::shared_ptr<const FeedEntry>> live;
    {
        TableCatalog catalog(config);
        auto table = feed_test::CreateDefault(catalog);
        start = table->CreateFeedSlot("consumer").position;
        auto feed = table->SubscribeFeed();
        {
            auto lease = table->Acquire();
            auto& store = lease->store();
            {
                ScopedWriteMessage publishing(&paid);
                store.SetBlockBits(0, 0, Bits(1U));
            }
            live.push_back(Next(*feed));
            store.CheckpointForTests(0, 0);
            {
                ScopedWriteMessage publishing(&cas);
                auto state = store.ReadChunkState(0, 0);
                txn_test::SetCounter(&state, 2U);
                assert(store.WriteChunkState(0, 0, std::move(state), store.GetChunkVersion(0, 0)).ok);
            }
            live.push_back(Next(*feed));
            {
                ScopedWriteMessage publishing(&both);
                auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
                auto a = store.ReadChunkStateAt(*snapshot, 0, 0);
                auto b = store.ReadChunkStateAt(*snapshot, 1, 0);
                txn_test::SetCounter(&a, 3U);
                txn_test::SetCounter(&b, 4U);
                assert(store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(a)}, {{1, 0}, std::move(b)}}) != 0U);
            }
            live.push_back(Next(*feed));
            {
                // An unchanged state commits only because it publishes.
                ScopedWriteMessage publishing(&same);
                const auto state = store.ReadChunkState(1, 0);
                (void)store.SetChunkStateBytes(1, 0, state.payload, state.presence_bitmap);
            }
            live.push_back(Next(*feed));
            store.CheckpointForTests(0, 0);
            store.CheckpointForTests(1, 0);
        }
        assert(OnlyMessage(*live[0], paid) && OnlyMessage(*live[1], cas));
        assert(OnlyMessage(*live[2], both) && live[2]->blocks.size() == 2U);
        assert(OnlyMessage(*live[3], same) && live[3]->blocks.empty());
        FeedSlotTestAccess::Sync(*table);
    }
    TableCatalog catalog(config);
    auto table = catalog.Find("default");
    auto reader = table->ReadFeedArchive(start);
    for (const auto& change : live) {
        const auto entry = reader.Next();
        assert(entry);
        EqualEntry(*change, *entry);
    }
    assert(!reader.Next());
}

void AreaReplayBudgetsOnlyDeliveredMessages() {
    ScopedTempDir dir("chunkdb-feed-area-message-budget");
    TableCatalog catalog(SlotsConfig(dir.path()));
    const auto table = CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    constexpr std::size_t budget = 512U;
    const FeedMessage large{"audit", std::string(budget, 'm')};
    const FeedMessage kept{"audit", "two chunks"};
    std::uint64_t outside_revision = 0U, mixed_revision = 0U;
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        {
            ScopedWriteMessage publishing(&large);
            store.SetBlockBits(0, 0, Bits(1U));
            outside_revision = store.GetChunkVersion(0, 0);
        }
        {
            ScopedWriteMessage publishing(&kept);
            auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
            auto outside = store.ReadChunkStateAt(*snapshot, 0, 0);
            auto inside = store.ReadChunkStateAt(*snapshot, 1, 0);
            txn_test::SetCounter(&outside, 2U);
            txn_test::SetCounter(&inside, 3U);
            mixed_revision = store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(outside)}, {{1, 0}, std::move(inside)}});
        }
        store.CheckpointForTests(0, 0);
        store.CheckpointForTests(1, 0);
    }
    FeedSlotTestAccess::Sync(*table);

    auto reader = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
    FeedSlotTestAccess::Filter(reader, {.areas = {
        FeedArea{.first = {1, 0}, .last = {1, 0}, .dims = 2U},
        FeedArea{.first = {2, 0}, .last = {2, 0}, .dims = 2U},
    }});
    FeedSlotTestAccess::SetEntryBudget(reader, budget);
    const auto skipped = reader.Next();
    assert(skipped && skipped->position.revision == outside_revision && skipped->blocks.empty());
    assert(skipped->messages.empty() && !skipped->protocol_frame);
    const auto delivered = reader.Next();
    assert(delivered && delivered->position.revision == mixed_revision && delivered->blocks.size() == 1U);
    assert((delivered->blocks.front().chunk == ChunkCoord{1, 0}));
    assert(OnlyMessage(*delivered, kept) && delivered->protocol_frame && !reader.Next());

    auto unfiltered = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
    FeedSlotTestAccess::SetEntryBudget(unfiltered, budget);
    bool refused = false;
    try { (void)unfiltered.Next(); } catch (const std::length_error&) { refused = true; }
    assert(refused);
}

// A slot whose archive pass ends before its live join point opens the next
// reader at that pass's end. Reusing the saved state must give the same
// changes without replaying each chunk's earlier frames again.
void ContinuedArchiveReaderResumesChunks() {
    ScopedTempDir dir("chunkdb-feed-reader-continuation");
    TableCatalog catalog(SlotsConfig(dir.path()));
    const auto table = CreateDefault(catalog);
    const auto start = table->CreateFeedSlot("consumer").position;
    std::uint32_t value = 0U;
    const auto write = [&](ChunkCoord coord, std::size_t count) {
        auto lease = table->Acquire();
        for (std::size_t i = 0U; i < count; ++i) txn_test::WriteCounter(lease->store(), coord, ++value);
    };
    write({0, 0}, 100U);
    write({1, 0}, 20U);
    write({2, 0}, 3U);
    FeedSlotTestAccess::Sync(*table);
    const auto credit = std::make_shared<std::atomic<std::size_t>>(0U);
    const auto limit = table->FeedBufferBytes();
    auto finished = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
    FeedSlotTestAccess::Continue(finished, {}, credit, limit);
    std::size_t first_pass = 0U;
    while (finished.Next()) ++first_pass;
    assert(first_pass == 123U);
    const auto through = finished.through();
    auto saved = FeedSlotTestAccess::FinishPass(finished);
    // (0, 0) continues its WAL generation; (1, 0) is archived and starts a
    // new one; (2, 0) has nothing newer; (3, 0) is first written now.
    write({0, 0}, 5U);
    { auto lease = table->Acquire(); lease->store().CheckpointForTests(1, 0); }
    write({1, 0}, 4U);
    write({3, 0}, 2U);
    FeedSlotTestAccess::Sync(*table);
    auto fresh = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", through);
    auto continued = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", through);
    FeedSlotTestAccess::Continue(continued, std::move(saved), credit, limit);
    // A fresh reader replays the 100 earlier frames of (0, 0) first. The
    // continued reader returns its first change within a one-frame budget.
    std::size_t budget = 1U;
    assert(!FeedSlotTestAccess::Next(fresh, budget) && budget == 0U);
    budget = 1U;
    auto entry = FeedSlotTestAccess::Next(continued, budget);
    assert(entry);
    std::size_t second_pass = 0U;
    for (; entry; entry = continued.Next(), ++second_pass) {
        const auto expected = fresh.Next();
        assert(expected && expected->position == entry->position);
        assert(expected->protocol_frame && entry->protocol_frame && *expected->protocol_frame == *entry->protocol_frame);
    }
    assert(second_pass == 11U && !fresh.Next());
}

void WriteTagsInSlotHistory() {
    ScopedTempDir dir("chunkdb-feed-slots-write-tags");
    const auto config = SlotsConfig(dir.path());
    const std::string binary("\0\xff", 2U);
    const std::string empty;
    FeedPosition start;
    std::vector<std::shared_ptr<const FeedEntry>> live;
    const auto replay = [&](Table& table) {
        auto reader = table.ReadFeedArchive(start);
        for (const auto& expected : live) {
            const auto actual = reader.Next();
            assert(actual);
            EqualEntry(*expected, *actual);
            assert(*expected->protocol_frame == *actual->protocol_frame);
        }
        assert(!reader.Next());
    };
    {
        TableCatalog catalog(config);
        auto table = CreateDefault(catalog);
        start = table->CreateFeedSlot("consumer").position;
        auto feed = table->SubscribeFeed();
        {
            auto lease = table->Acquire();
            auto& store = lease->store();
            {
                ScopedWriteMetadata write(WriteMetadata{.tag = &binary});
                store.SetBlockBits(0, 0, Bits(1U));
            }
            live.push_back(Next(*feed));
            {
                ScopedWriteMetadata write(WriteMetadata{.tag = &empty});
                auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
                auto left = store.ReadChunkStateAt(*snapshot, 0, 0);
                auto right = store.ReadChunkStateAt(*snapshot, 1, 0);
                txn_test::SetCounter(&left, 2U);
                txn_test::SetCounter(&right, 3U);
                (void)store.CommitTransaction(*snapshot, {}, {{{0, 0}, std::move(left)}, {{1, 0}, std::move(right)}});
            }
            live.push_back(Next(*feed));
            store.CheckpointForTests(0, 0);  // Archive the tag carrier; chunk 1 stays in the live WAL.
            {
                ScopedWriteMetadata write(WriteMetadata{.tag = &binary});
                store.SetBlockBits(4, 0, Bits(4U));
            }
            live.push_back(Next(*feed));
            store.SetBlockBits(4, 0, Bits(5U));
            live.push_back(Next(*feed));
        }
        assert(Archives(dir.path()) != 0U);
        assert(live[0]->tag && *live[0]->tag == binary);
        assert(live[1]->tag && live[1]->tag->empty());
        assert(live[2]->tag && *live[2]->tag == binary && !live[3]->tag);
        assert(live[1]->blocks.size() == 2U);
        FeedSlotTestAccess::Sync(*table);
        replay(*table);
    }
    TableCatalog reopened(config);
    auto table = reopened.Find("default");
    replay(*table);
    auto area = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", live[0]->position);
    FeedSlotTestAccess::Filter(area, {.areas = {{.first = {1, 0}, .last = {1, 0}, .dims = 2U}}});
    // The area excludes the frame with the tag, but keeps the transaction.
    const auto transaction = area.Next();
    assert(transaction && transaction->position == live[1]->position);
    assert(transaction->tag && transaction->tag->empty() && transaction->blocks.size() == 1U);
    assert((transaction->blocks.front().chunk == ChunkCoord{1, 0}));
}

void RestartAndPins() {
    ScopedTempDir dir("chunkdb-feed-slots-restart");
    auto config = SlotsConfig(dir.path());
    FeedPosition start;
    std::uint64_t final = 0U;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        start = table->CreateFeedSlot("consumer").position;
        {
            auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 0, Bits(123U));
        }
        FeedSlotTestAccess::Sync(*table);
        auto reader = table->ReadFeedArchive(start);
        table->DropFeedSlot("consumer");
        {
            auto lease = table->Acquire();
            lease->store().CheckpointForTests(0, 0);
        }
        const auto entry = reader.Next();
        assert(entry && MatchesBitsRow(entry->blocks[0].after, 123U));
        assert(!reader.Next());
        const auto recreated = table->CreateFeedSlot("consumer");
        start = recreated.position;
        {
            auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 0, Bits(456U));
            lease->store().CheckpointForTests(0, 0);
        }
        FeedSlotTestAccess::Sync(*table);
        final = table->ListFeedSlots()[0].durable_watermark;
    }
    {
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        const auto slots = table->ListFeedSlots();
        assert(slots.size() == 1U && slots[0].position == start && slots[0].durable_watermark == final);
        auto reader = table->ReadFeedArchive(start);
        const auto entry = reader.Next();
        assert(entry && MatchesBitsRow(entry->blocks[0].before, 123U));
        assert(MatchesBitsRow(entry->blocks[0].after, 456U));
        assert(!reader.Next());
    }
    config.access_mode = AccessMode::kReadOnly;
    {
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        assert(table->ListFeedSlots()[0].position == start);
        assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("other"); }));
        assert(txn_test::Throws([&] { table->DropFeedSlot("consumer"); }));
        assert(txn_test::Throws([&] { table->AdvanceFeedSlot("consumer", start); }));
        auto reader = table->ReadFeedArchive(start);
        assert(reader.Next() && !reader.Next());
    }
}

void ActivationBaseline() {
    ScopedTempDir dir("chunkdb-feed-slots-baseline");
    TableCatalog catalog(SlotsConfig(dir.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, Bits(1U));
        store.SetBlockBits(1, 0, Bits(2U));
        store.CheckpointForTests(0, 0);
        store.SetBlockBits(0, 0, Bits(3U));
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_CHECKPOINT_AFTER_IMAGE_REPLACE_ONCE", "1");
        assert(txn_test::Throws([&] { store.CheckpointForTests(0, 0); }));
    }
    const auto slot = table->CreateFeedSlot("consumer");
    auto feed = table->SubscribeFeed();
    {
        auto lease = table->Acquire();
        auto state = lease->store().ReadChunkState(0, 0);
        txn_test::SetCounter(&state, 4U);
        state.payload[4] = 5U;
        (void)lease->store().SetChunkStateBytes(0, 0, state.payload, state.presence_bitmap);
        lease->store().CheckpointForTests(0, 0);
    }
    const auto expected = Next(*feed);
    FeedSlotTestAccess::Sync(*table);
    auto reader = table->ReadFeedArchive(slot.position);
    const auto entry = reader.Next();
    assert(entry);
    EqualEntry(*expected, *entry);
    assert(!reader.Next());
}

void UnloadedActivation() {
    ScopedTempDir dir("chunkdb-feed-slots-unloaded");
    auto config = SlotsConfig(dir.path());
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto lease = catalog.Find("default")->Acquire();
        for (std::int64_t i = 0; i < 8; ++i) lease->store().SetBlockBits(i * 4, 0, Bits(static_cast<std::uint32_t>(i + 1)));
    }
    config.max_loaded_chunks = 1U;
    config.background_maintenance = false;
    TableCatalog catalog(config);
    auto table = catalog.Find("default");
    const auto slot = table->CreateFeedSlot("consumer");
    {
        auto lease = table->Acquire();
        for (std::int64_t i = 0; i < 8; ++i)
            assert(MatchesBitsRow(lease->store().GetBlock(4 * i, 0), static_cast<std::uint32_t>(i + 1)));
    }
    assert(slot.position.revision != 0U && catalog.resources()->LoadedChunkCount() <= 1U);
}

void AliasRecovery() {
    ScopedTempDir dir("chunkdb-feed-slots-alias");
    const auto config = SlotsConfig(dir.path());
    FeedPosition start;
    std::filesystem::path archive;
    std::vector<std::uint8_t> original;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        start = table->CreateFeedSlot("consumer").position;
        {
            auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 0, Bits(1U));
            lease->store().CheckpointForTests(0, 0);
        }
        FeedSlotTestAccess::Sync(*table);
        const auto root = dir.path() / "tables" / "default";
        for (const auto& file : std::filesystem::directory_iterator(root / kFeedArchiveDirName))
            if (file.path().extension() == ".wal") archive = file.path();
        original = LoadFile(archive);
        auto lease = table->Acquire();
        std::filesystem::create_hard_link(archive, ChunkWalPath(root, lease->store().geometry(), {0, 0}));
    }
    {
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        {
            auto lease = table->Acquire();
            const auto live = ChunkWalPath(dir.path() / "tables" / "default", lease->store().geometry(), {0, 0});
            assert(!std::filesystem::exists(live));
            lease->store().SetBlockBits(0, 0, Bits(2U));
            lease->store().CheckpointForTests(0, 0);
        }
        assert(LoadFile(archive) == original);
        FeedSlotTestAccess::Sync(*table);
        auto reader = table->ReadFeedArchive(start);
        assert(MatchesBitsRow(reader.Next()->blocks[0].after, 1U));
        assert(MatchesBitsRow(reader.Next()->blocks[0].after, 2U));
        assert(!reader.Next());
    }
}

void PinnedAcrossReopen() {
    ScopedTempDir dir("chunkdb-feed-slots-reopen-pin");
    TableCatalog catalog(SlotsConfig(dir.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, Bits(1U)); }
    FeedSlotTestAccess::Sync(*table);
    auto old_reader = table->ReadFeedArchive(start);
    catalog.ChangeColumns("default", [](const auto& schema) { return RenameColumn(schema, "bits", "renamed"); });
    TableOptionsUpdate update;
    update.wal_group_commit_updates = 2000U;
    catalog.SetOptions("default", update);
    {
        auto lease = table->Acquire();
        lease->store().SetBlock(0, 0, {{"renamed", BitsValue{Bits(2U)}}});
        lease->store().CheckpointForTests(0, 0);
    }
    const auto old = old_reader.Next();
    assert(old && old->schema_version == 1U && MatchesBitsRow(old->blocks[0].after, 1U));
    assert(!old_reader.Next());
    FeedSlotTestAccess::Sync(*table);
    auto new_reader = table->ReadFeedArchive(start);
    assert(new_reader.Next()->schema_version == 1U);
    const auto newer = new_reader.Next();
    assert(newer && newer->schema_version == 2U);
    assert(MatchesBitsRow(newer->blocks[0].before, 1U));
    assert(MatchesBitsRow(newer->blocks[0].after, 2U));
    assert(!new_reader.Next());
}

void FinalPinReleasesHistory() {
    ScopedTempDir dir("chunkdb-feed-slots-final-pin");
    auto config = SlotsConfig(dir.path());
    config.slot_sync_interval = std::chrono::milliseconds(10);
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    { auto lease = table->Acquire();
      lease->store().SetBlockBits(0, 0, Bits(1U));
      lease->store().CheckpointForTests(0, 0); }
    FeedSlotTestAccess::Sync(*table);
    struct Retained : FeedSlotTestHook {
        std::mutex mutex;
        std::condition_variable cv;
        bool done = false;
        void Run(Point point, std::uint64_t) override {
            if (point != Point::kAfterRetention) return;
            std::lock_guard lock(mutex);
            done = true;
            cv.notify_all();
        }
    } hook;
    {
        auto reader = table->ReadFeedArchive(start);
        table->DropFeedSlot("consumer");
        FeedSlotTestAccess::SetHook(*table, &hook);
        assert(Archives(dir.path()) != 0U);
    }
    {
        std::unique_lock lock(hook.mutex);
        assert(hook.cv.wait_for(lock, 10s, [&] { return hook.done; }));
    }
    FeedSlotTestAccess::SetHook(*table, nullptr);
    assert(Archives(dir.path()) == 0U);
}

void ReaderEndingDuringRetentionReleasesHistory() {
    ScopedTempDir dir("chunkdb-feed-slots-pin-during-retention");
    auto config = SlotsConfig(dir.path());
    config.slot_sync_interval = std::chrono::milliseconds(10);
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    const auto start = table->CreateFeedSlot("consumer").position;
    { auto lease = table->Acquire();
      lease->store().SetBlockBits(0, 0, Bits(1U));
      lease->store().CheckpointForTests(0, 0); }
    FeedSlotTestAccess::Sync(*table);
    // The reader ends right after a pass that had to keep its history.
    struct EndReader : FeedSlotTestHook {
        std::optional<FeedArchiveReader> reader;
        std::mutex mutex;
        std::condition_variable cv;
        bool done = false;
        // The worker calls this after its retention step.
        std::chrono::steady_clock::duration AckRetentionElapsed(std::chrono::steady_clock::duration elapsed) noexcept override {
            reader.reset();
            return elapsed;
        }
        void Run(Point point, std::uint64_t) override {
            if (point != Point::kAfterRetention) return;
            std::lock_guard lock(mutex);
            done = true;
            cv.notify_all();
        }
    } hook;
    hook.reader.emplace(table->ReadFeedArchive(start));
    table->DropFeedSlot("consumer");
    FeedSlotTestAccess::SetHook(*table, &hook);
    {
        std::unique_lock lock(hook.mutex);
        assert(hook.cv.wait_for(lock, 10s, [&] { return hook.done; }));
    }
    FeedSlotTestAccess::SetHook(*table, nullptr);
    assert(Archives(dir.path()) == 0U);
}

void LostLastSlotRequiresFreshWatch() {
    ScopedTempDir dir("chunkdb-feed-slots-lost-watch");
    auto config = SlotsConfig(dir.path());
    // This test exercises immediate native-feed release after slot loss.
    config.feed_linger = 0ms;
    config.slot_sync_interval = std::chrono::milliseconds(10);
    config.slot_max_bytes = 1U;
    TableCatalog catalog(config);
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    (void)table->CreateFeedSlot("consumer");
    auto feed = table->SubscribeFeed();
    { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, Bits(1U)); }
    const auto captured = Next(*feed)->position;
    feed.reset();
    struct Disabled : FeedSlotTestHook {
        std::mutex mutex;
        std::condition_variable cv;
        bool done = false;
        void Run(Point point, std::uint64_t) override {
            if (point != Point::kFeedDisabled) return;
            std::lock_guard lock(mutex);
            done = true;
            cv.notify_all();
        }
    } hook;
    FeedSlotTestAccess::SetHook(*table, &hook);
    { auto lease = table->Acquire(); lease->store().CheckpointForTests(0, 0); }
    {
        std::unique_lock lock(hook.mutex);
        assert(hook.cv.wait_for(lock, 10s, [&] { return hook.done; }));
    }
    assert(table->ListFeedSlots().empty());
    { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, Bits(2U)); }
    FeedOptions options;
    options.after = captured;
    auto resumed = table->SubscribeFeed(options);
    assert(Next(*resumed)->kind == FeedEntry::Kind::kResync);
    FeedSlotTestAccess::SetHook(*table, nullptr);
}

void InterruptedReleaseResumesAtOpen() {
    ScopedTempDir dir("chunkdb-feed-slots-release-restart");
    const auto config = SlotsConfig(dir.path());
    std::filesystem::path base;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        { auto lease = table->Acquire();
          lease->store().SetBlockBits(0, 0, Bits(1U));
          lease->store().CheckpointForTests(0, 0); }
        (void)table->CreateFeedSlot("consumer");
        { auto lease = table->Acquire();
          lease->store().SetBlockBits(0, 0, Bits(2U));
          lease->store().CheckpointForTests(0, 0); }
        FeedSlotTestAccess::Sync(*table);
        const auto root = dir.path() / "tables" / "default";
        auto records = *ReadFeedSlotRecords(root, table->Info().store_id);
        records.slots[0].written = records.durable_watermark;
        WriteFeedSlotRecords(root, records);
        // A crash between WAL deletion and base deletion: its release decision
        // is already durable, but only the first namespace change survived.
        for (const auto& entry : std::filesystem::directory_iterator(root / kFeedArchiveDirName)) {
            if (entry.path().extension() == ".wal") std::filesystem::remove(entry.path());
            else if (entry.path().extension() == ".chk") base = entry.path();
        }
        assert(!base.empty() && std::filesystem::exists(base));
    }
    {
        TableCatalog catalog(config);
        assert(!std::filesystem::exists(base));
    }
    {
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        { auto lease = table->Acquire();
          lease->store().SetBlockBits(0, 0, Bits(3U));
          lease->store().CheckpointForTests(0, 0); }
        FeedSlotTestAccess::Sync(*table);
        assert(Archives(dir.path()) != 0U);
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
        try { table->DropFeedSlot("consumer"); assert(false); }
        catch (const WriteOutcomeUnknownError& error) { assert(error.stage() == "slot_records"); }
        assert(Archives(dir.path()) != 0U);
    }
    {
        TableCatalog catalog(config);
        assert(catalog.Find("default")->ListFeedSlots().empty());
        assert(Archives(dir.path()) == 0U);
    }
}

void StartupCollisionAndTornFirstFrame() {
    for (unsigned shape = 0U; shape < 4U; ++shape) {
        ScopedTempDir dir("chunkdb-feed-slots-startup-collision");
        const auto config = SlotsConfig(dir.path());
        const auto root = dir.path() / "tables" / "default";
        FeedPosition start;
        std::filesystem::path archive, live;
        FeatureFlags features;
        {
            TableCatalog catalog(config);
            (void)feed_test::CreateDefault(catalog);
            auto table = catalog.Find("default");
            start = table->CreateFeedSlot("consumer").position;
            auto lease = table->Acquire();
            auto& store = lease->store();
            store.SetBlockBits(0, 0, Bits(1U));
            store.CheckpointForTests(0, 0);
            live = ChunkWalPath(root, store.geometry(), {0, 0});
            features = store.features();
            for (const auto& entry : std::filesystem::directory_iterator(root / kFeedArchiveDirName))
                if (entry.path().extension() == ".wal") archive = entry.path();
        }
        assert(!archive.empty());
        const auto original = LoadFile(archive);
        if (shape == 0U) {
            std::filesystem::copy_file(archive, live);
            assert(!std::filesystem::equivalent(archive, live));
            assert(txn_test::Throws([&] { TableCatalog refused(config); }));
            assert(LoadFile(live) == original && LoadFile(archive) == original);
            continue;
        }
        auto bytes = BuildWalHeader({0, 0}, start.epoch, features);
        if (shape == 1U) bytes.resize(bytes.size() + kWalFrameFixedHeaderSize, 0U);
        else {
            std::vector<std::uint8_t> frame;
            WalFrameBuilder builder(&frame, 1U);
            const std::vector<std::uint8_t> payload{2U, 0U, 0U, 0U};
            builder.AppendSpan(0U, payload.data(), payload.size());
            (void)builder.Finish(999U, 1000U);
            frame.resize(shape == 2U ? kWalFrameFixedHeaderSize - 1U : kWalFrameFixedHeaderSize + kWalFrameHeaderCrcSize);
            bytes.insert(bytes.end(), frame.begin(), frame.end());
        }
        {
            std::ofstream file(live, std::ios::binary);
            file.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
            assert(file.good());
        }
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        {
            auto lease = table->Acquire();
            assert(MatchesBitsRow(lease->store().GetBlock(0, 0), 1U));
            lease->store().SetBlockBits(0, 0, Bits(2U));
            lease->store().CheckpointForTests(0, 0);
        }
        assert(LoadFile(archive) == original);
        FeedSlotTestAccess::Sync(*table);
        auto reader = table->ReadFeedArchive(start);
        assert(MatchesBitsRow(reader.Next()->blocks[0].after, 1U));
        assert(MatchesBitsRow(reader.Next()->blocks[0].after, 2U));
        assert(!reader.Next());
    }
}
void PersistentFilters() {
    ScopedTempDir dir("chunkdb-feed-slot-filters");
    auto config = SlotsConfig(dir.path());
    FeedSlotFilters filters;
    const auto root = dir.path() / "tables" / "default";
    {
        TableCatalog catalog(config); auto table = CreateDefault(catalog);
        catalog.ChangeColumns("default", [](const auto& schema) {
            return AddColumn(schema, Column{.name = "extra", .type = {ColumnKind::kUnsigned, 8}, .default_value = {}});
        });
        filters = {.areas = {FeedArea{{-5, -4}, {8, 9}}}, .column_ids = std::vector<std::uint32_t>{1U}, .no_before = true};
        const auto slot = table->CreateFeedSlot("filtered", false, filters);
        assert(slot.filters == filters && !slot.lost);
        assert((ReadStoreManifest(root)->features.incompat & kFeatureSlotFilters) != 0U);
        const auto before = LoadFile(root / kFeedSlotsFileName);
        assert(table->CreateFeedSlot("filtered", true, filters).filters == filters);
        auto mismatch = filters; mismatch.no_before = false;
        assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("filtered", true, mismatch); }));
        assert(LoadFile(root / kFeedSlotsFileName) == before);
        auto invalid = filters; invalid.column_ids = std::vector<std::uint32_t>{UINT32_MAX};
        assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("invalid", false, invalid); }));
        assert(LoadFile(root / kFeedSlotsFileName) == before);
        catalog.ChangeColumns("default", [](const auto& schema) { return RenameColumn(schema, "bits", "renamed"); });
        assert(table->ListFeedSlots().front().filters == filters); // IDs do not change with names.
    }
    {
        const auto before = LoadFile(root / kFeedSlotsFileName);
        const auto manifest_bytes = LoadFile(StoreManifestPath(root));
        const auto clock_bytes = LoadFile(root / "chunkdb.version");
        const auto snapshot_bytes = LoadFile(root / "chunkdb.snapshot");
        auto manifest = *ReadStoreManifest(root); manifest.features.incompat &= ~kFeatureSlotFilters;
        AtomicWrite(StoreManifestPath(root), SerializeStoreManifest(manifest), true, true);
        assert(txn_test::Throws([&] { TableCatalog refused(config); }));
        assert(LoadFile(root / kFeedSlotsFileName) == before); // feature validation precedes metadata repair
        assert(LoadFile(root / "chunkdb.version") == clock_bytes && LoadFile(root / "chunkdb.snapshot") == snapshot_bytes);
        AtomicWrite(StoreManifestPath(root), manifest_bytes, true, true);
    }
    {
        TableCatalog catalog(config); auto table = catalog.Find("default");
        assert(table->ListFeedSlots().front().filters == filters);
        catalog.ChangeColumns("default", [](const auto& schema) { return DropColumn(schema, "renamed"); });
        const auto slots = table->ListFeedSlots(true);
        assert(slots.size() == 1U && slots.front().lost && slots.front().schema_filter_lost && slots.front().filters == filters);
        assert(table->ListFeedSlots().empty());
        assert(ReadFeedSlotRecords(root, table->Info().store_id)->slots.front().schema_filter_lost);
    }
    {
        TableCatalog catalog(config); auto table = catalog.Find("default");
        const auto slot = table->ListFeedSlots(true).front();
        assert(slot.lost && slot.schema_filter_lost && slot.filters == filters);
        table->DropFeedSlot("filtered");
        const auto records = ReadFeedSlotRecords(root, table->Info().store_id);
        assert(records && records->filter_format && records->slots.empty());
        assert((ReadStoreManifest(root)->features.incompat & kFeatureSlotFilters) != 0U);
    }
}

// A partitioned slot keeps one position per partition across restarts; its
// position is the lowest of them, and its records need slot_partitions.
void PersistentPartitions() {
    ScopedTempDir dir("chunkdb-feed-slot-partitions");
    const auto config = SlotsConfig(dir.path());
    const auto root = dir.path() / "tables" / "default";
    const auto named = [](const std::vector<FeedSlot>& slots, std::string_view name) {
        const auto found = std::find_if(slots.begin(), slots.end(), [&](const auto& slot) { return slot.name == name; });
        assert(found != slots.end());
        return *found;
    };
    std::uint64_t start = 0U, acked = 0U;
    {
        TableCatalog catalog(config); auto table = CreateDefault(catalog);
        const auto slot = table->CreateFeedSlot("parts", false, {}, std::nullopt, false, 4U);
        start = slot.position.revision;
        assert(slot.partitions.size() == 4U);
        for (const auto& partition : slot.partitions) assert(partition.written == start && !partition.resync);
        assert(table->CreateFeedSlot("parts", true, {}, std::nullopt, false, 4U).partitions.size() == 4U);
        assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("parts", true); }));
        assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("none", false, {}, std::nullopt, false, 0U); }));
        assert(txn_test::Throws([&] { (void)table->CreateFeedSlot("many", false, {}, std::nullopt, false, 257U); }));
        (void)table->CreateFeedSlot("single");
        {
            auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 0, Bits(1U));
        }
        FeedSlotTestAccess::Sync(*table);
        acked = table->ListFeedSlots().front().durable_watermark;
        assert(acked > start);
        assert(FeedSlotTestAccess::StageAndFlushAck(*table, "parts", {slot.position.epoch, acked}, {1U, 3U}));
        const auto slots = table->ListFeedSlots();
        const auto parts = named(slots, "parts");
        assert(parts.position.revision == start && parts.partitions[0].written == start && parts.partitions[2].written == start);
        assert(parts.partitions[1].written == acked && parts.partitions[3].written == acked);
        assert(!parts.attached && parts.partition_holders.size() == 4U);
        for (const auto& holder : parts.partition_holders) assert(!holder);
        const auto single = named(slots, "single");
        assert(single.partitions.empty() && single.partition_holders.size() == 1U && !single.partition_holders[0]);
        const auto records = ReadFeedSlotRecords(root, table->Info().store_id);
        assert(records && records->partition_format);
    }
    {
        TableCatalog catalog(config); auto table = catalog.Find("default");
        auto parts = named(table->ListFeedSlots(), "parts");
        assert(parts.position.revision == start && parts.partitions[1].written == acked && parts.partitions[2].written == start);
        table->AdvanceFeedSlot("parts", {parts.position.epoch, acked});
        parts = named(table->ListFeedSlots(), "parts");
        assert(parts.position.revision == acked);
        for (const auto& partition : parts.partitions) assert(partition.written == acked);
        table->DropFeedSlot("parts");
        const auto records = ReadFeedSlotRecords(root, table->Info().store_id);
        assert(records && records->partition_format && records->slots.size() == 1U);
    }
    {
        // The partition format stays recorded, so the table needs the feature.
        const auto manifest_bytes = LoadFile(StoreManifestPath(root));
        auto manifest = *ReadStoreManifest(root); manifest.features.incompat &= ~kFeatureSlotPartitions;
        AtomicWrite(StoreManifestPath(root), SerializeStoreManifest(manifest), true, true);
        assert(txn_test::Throws([&] { TableCatalog refused(config); }));
        AtomicWrite(StoreManifestPath(root), manifest_bytes, true, true);
        TableCatalog catalog(config);
        assert(named(catalog.Find("default")->ListFeedSlots(), "single").partitions.empty());
    }
}

// History is kept from the lowest partition: one partition that nobody
// acknowledges makes the whole slot lost past its retained byte limit.
void LaggingPartitionLosesSlot() {
    ScopedTempDir dir("chunkdb-feed-slot-lagging-partition");
    auto config = SlotsConfig(dir.path());
    config.slot_max_bytes = 1U;
    TableCatalog catalog(config); auto table = CreateDefault(catalog);
    const auto epoch = table->CreateFeedSlot("parts", false, {}, std::nullopt, false, 2U).position.epoch;
    const auto archive = [&](unsigned value) {
        {
            auto lease = table->Acquire();
            lease->store().SetBlockBits(0, 0, Bits(value));
            lease->store().CheckpointForTests(0, 0);
        }
        FeedSlotTestAccess::Sync(*table);
        return table->ListFeedSlots(true).front().durable_watermark;
    };
    const auto first = archive(1U);
    assert(Archives(dir.path()) != 0U);
    FeedSlotTestAccess::StageAck(*table, "parts", {epoch, first}, {0U, 1U});
    (void)FeedSlotTestAccess::FlushAcks(*table, true, std::chrono::steady_clock::now());
    FeedSlotTestAccess::Retain(*table);
    auto slot = table->ListFeedSlots(true).front();
    assert(!slot.lost && slot.position.revision == first && Archives(dir.path()) == 0U);
    const auto second = archive(2U);
    FeedSlotTestAccess::StageAck(*table, "parts", {epoch, second}, {0U});
    (void)FeedSlotTestAccess::FlushAcks(*table, true, std::chrono::steady_clock::now());
    FeedSlotTestAccess::Retain(*table);
    slot = table->ListFeedSlots(true).front();
    assert(slot.lost && slot.partitions[0].written == second && slot.partitions[1].written == first);
    assert(!slot.resync && table->ListFeedSlots().empty());
}

// A slot record without an owner, as CREATE SLOT writes without
// authentication, still opens. Claiming it records nothing; BindOwner, run
// once an attach is granted, records its user, and the owner survives a restart.
// A failed owner write changes neither the file nor memory and frees the slot.
void UnownedSlotBindsAtFirstAttach() {
    ScopedTempDir dir("chunkdb-feed-slots-unowned");
    const auto config = SlotsConfig(dir.path());
    const auto root = dir.path() / "tables" / "default";
    StoreId epoch{};
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        auto table = catalog.Find("default");
        epoch = table->store_id();
        (void)table->CreateFeedSlot("legacy");
        (void)table->CreateFeedSlot("anonymous");
        assert(ReadLe16(LoadFile(root / kFeedSlotsFileName), 4U) == 4U);
    }
    const auto only = [](std::string user) {
        return [user = std::move(user)](std::string_view owner) {
            if (owner != user) throw std::invalid_argument("slot belongs to " + std::string(owner));
        };
    };
    const auto close = [](const std::shared_ptr<SlotWatch>& watch) { watch->Cancel(); watch->WorkStep(); };
    {
        TableCatalog catalog(config); auto table = catalog.Find("default");
        const auto listed = table->ListFeedSlots();
        assert(listed.size() == 2U && !listed[0].owner && !listed[1].owner);
        close(SlotWatch::Create(table, "anonymous", {})); // No user: nothing to record.
        const auto unowned_bytes = LoadFile(root / kFeedSlotsFileName);
        {
            auto watch = SlotWatch::Create(table, "legacy", {}, false, "alice", only("alice"));
            assert(LoadFile(root / kFeedSlotsFileName) == unowned_bytes); // Claiming records nothing.
            {
                txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE", "1");
                assert(txn_test::Throws([&] { (void)watch->BindOwner(only("alice")); }));
            }
            assert(LoadFile(root / kFeedSlotsFileName) == unowned_bytes);
            assert(!table->ListFeedSlots().front().owner);
            auto again = SlotWatch::Create(table, "legacy", {}, false, "alice", only("alice")); // The slot is free.
            assert(again->BindOwner(only("alice")) == "alice");
            close(again); close(watch);
        }
        const auto records = ReadFeedSlotRecords(root, epoch);
        assert(ReadLe16(LoadFile(root / kFeedSlotsFileName), 4U) == 4U && records->slots.size() == 2U);
        assert(records->slots[0].owner == "alice" && !records->slots[1].owner);
        assert(table->ListFeedSlots().front().owner == "alice");
        assert(txn_test::Throws([&] { (void)SlotWatch::Create(table, "legacy", {}, false, "bob", only("bob")); }));
    }
    TableCatalog catalog(config); auto table = catalog.Find("default");
    assert(table->ListFeedSlots().front().owner == "alice");
    assert(txn_test::Throws([&] { (void)SlotWatch::Create(table, "legacy", {}, false, "bob", only("bob")); }));
    auto owner = SlotWatch::Create(table, "legacy", {}, false, "alice", only("alice"));
    assert(owner->BindOwner(only("alice")) == "alice"); close(owner);
    const auto allow = [](std::string_view) {};
    auto admin = SlotWatch::Create(table, "legacy", {}, false, "admin", allow);
    assert(admin->BindOwner(allow) == "alice"); close(admin); // An allowed other user gets the persisted owner.
    assert(ReadFeedSlotRecords(root, epoch)->slots[0].owner == "alice");
}

void PartitionedOwnerBinding() {
    struct PauseBinding final : FeedSlotTestHook {
        std::mutex mutex;
        std::condition_variable changed;
        bool reached = false, released = false;
        void Run(Point point, std::uint64_t) override {
            if (point != Point::kBeforeOwnerPersist) return;
            std::unique_lock lock(mutex);
            reached = true;
            changed.notify_all();
            changed.wait(lock, [&] { return released; });
        }
    } pause;
    ScopedTempDir dir("chunkdb-partition-owners");
    TableCatalog catalog(SlotsConfig(dir.path()));
    auto table = CreateDefault(catalog);
    (void)table->CreateFeedSlot("parts", false, {}, std::nullopt, false, 3U);
    const auto only = [](std::string_view user) {
        return [user](std::string_view owner) {
            if (owner != user) throw PermissionDeniedError("ADMIN on *");
        };
    };
    // Pass claim-time authorization for all three while the slot is unowned.
    const auto alice = SlotWatch::Create(table, "parts", {.partitions = {0U}}, false, "alice", only("alice"));
    const auto bob = SlotWatch::Create(table, "parts", {.partitions = {1U}}, false, "bob", only("bob"));
    const auto same = SlotWatch::Create(table, "parts", {.partitions = {2U}}, false, "alice", only("alice"));
    FeedSlotTestAccess::SetHook(*table, &pause);
    auto first = std::async(std::launch::async, [&] { return alice->BindOwner(only("alice")); });
    {
        std::unique_lock lock(pause.mutex);
        assert(pause.changed.wait_for(lock, std::chrono::seconds(10), [&] { return pause.reached; }));
    }
    const auto root = dir.path() / "tables" / "default";
    assert(!ReadFeedSlotRecords(root, table->store_id())->slots.front().owner);
    std::barrier attempting(3);
    auto different = std::async(std::launch::async, [&] {
        attempting.arrive_and_wait();
        return bob->BindOwner(only("bob"));
    });
    auto same_user = std::async(std::launch::async, [&] {
        attempting.arrive_and_wait();
        return same->BindOwner(only("alice"));
    });
    attempting.arrive_and_wait();
    {
        std::lock_guard lock(pause.mutex);
        pause.released = true;
        pause.changed.notify_all();
    }
    assert(first.get() == "alice" && same_user.get() == "alice");
    try { (void)different.get(); assert(false); }
    catch (const PermissionDeniedError&) {}
    FeedSlotTestAccess::SetHook(*table, nullptr);
    const auto listed = table->ListFeedSlots().front();
    assert(listed.owner == "alice" && listed.partition_holders[0] && !listed.partition_holders[1] && listed.partition_holders[2]);
    assert(ReadFeedSlotRecords(root, table->store_id())->slots.front().owner == "alice");
}

void OwnerSpaceAtFileLimit() {
    constexpr std::size_t limit = 1024U * 1024U;
    ScopedTempDir dir("chunkdb-slot-owner-room");
    const auto config = SlotsConfig(dir.path());
    const auto root = dir.path() / "tables" / "default";
    StoreId epoch{};
    {
        TableCatalog catalog(config);
        epoch = CreateDefault(catalog)->store_id();
    }
    // Leave exactly 102 bytes: a six-byte name, two partitions and a
    // reserved 64-byte owner field. Every padding record has a real owner.
    FeedSlotRecords records{epoch, 0U, {}};
    const auto add = [&](std::string name, std::size_t partitions) {
        FeedSlotRecord slot{std::move(name), 0U, false, {}, false, "a"};
        slot.partitions.resize(partitions);
        records.slots.push_back(std::move(slot));
    };
    for (unsigned i = 0U; i < 449U; ++i) add("wide_" + std::to_string(10000U + i), 256U);
    add("padding", 249U);
    const auto file = root / kFeedSlotsFileName;
    WriteFeedSlotRecords(root, records);
    assert(LoadFile(file).size() == limit - 102U);
    const std::string user(63U, 'a');
    const auto authorize = [&](std::string_view owner) { assert(owner == user); };
    {
        TableCatalog catalog(config);
        const auto table = catalog.Find("default");
        const auto refuse = [&](std::string_view name) {
            const auto before = LoadFile(file);
            try { (void)table->CreateFeedSlot(name, false, {}, std::nullopt, false, 2U); assert(false); }
            catch (const std::out_of_range&) {}
            assert(LoadFile(file) == before);
        };
        refuse("targets"); // Would exceed the limit by one after binding.
        // The first CHANNEL makes every existing record carry a count byte.
        const auto before = LoadFile(file);
        try { (void)table->CreateFeedSlot("first", false, {.channels = {"a"}}, "a"); assert(false); }
        catch (const std::out_of_range&) {}
        assert(LoadFile(file) == before);
        (void)table->CreateFeedSlot("target", false, {}, std::nullopt, false, 2U);
        assert(LoadFile(file).size() == limit - 64U);
        refuse("extra"); // Existing owner reservations still count.
        auto watch = SlotWatch::Create(table, "target", {}, false, user, authorize);
        assert(watch->BindOwner(authorize) == user && LoadFile(file).size() == limit);
        assert(ReadFeedSlotRecords(root, epoch)->slots.back().owner == user);
    }
    // A legacy record file can still open with insufficient owner space.
    auto legacy = *ReadFeedSlotRecords(root, epoch);
    legacy.slots.back().owner.reset();
    legacy.slots.push_back({"extra", 0U, false, {}, false, "a"});
    WriteFeedSlotRecords(root, legacy);
    TableCatalog catalog(config);
    const auto table = catalog.Find("default");
    const auto before = LoadFile(file);
    auto watch = SlotWatch::Create(table, "target", {}, false, user, authorize);
    try { (void)watch->BindOwner(authorize); assert(false); }
    catch (const std::out_of_range& error) { assert(std::string_view(error.what()).starts_with("cannot record the slot owner")); }
    assert(LoadFile(file) == before);
    (void)SlotWatch::Create(table, "target", {}); // The refused bind released its claim.
    table->DropFeedSlot("extra");
    assert(SlotWatch::Create(table, "target", {}, false, user, authorize)->BindOwner(authorize) == user);
}

void ChannelOwnerSpaceBeforeBaseline() {
    struct SyncCount final : FeedSlotTestHook {
        std::atomic<unsigned> calls{0U};
        void Run(Point point, std::uint64_t) override { if (point == Point::kBeforeSync) ++calls; }
    } count;
    ScopedTempDir dir("chunkdb-channel-owner-room");
    const auto config = SlotsConfig(dir.path());
    const auto root = dir.path() / "tables" / "default";
    StoreId epoch{};
    {
        TableCatalog catalog(config);
        epoch = CreateDefault(catalog)->store_id();
    }
    FeedSlotFilters wide;
    for (std::size_t i = 100U; i < 100U + kMaxFeedChannels; ++i)
        wide.channels.push_back(std::string(60U, 'a') + std::to_string(i));
    FeedSlotRecords records{epoch, 0U, {}};
    // 251 four-byte names with full channel lists leave 109 bytes when
    // counting each of their owner reservations. The next slot needs 145.
    for (unsigned i = 100U; i < 351U; ++i) records.slots.push_back({"s" + std::to_string(i), 0U, false, wide});
    const auto file = root / kFeedSlotsFileName;
    WriteFeedSlotRecords(root, records);
    const auto before = LoadFile(file);
    auto catalog = std::make_shared<TableCatalog>(config);
    auto table = catalog->Find("default");
    CommandEngine engine({.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    const std::string create = "CREATE SLOT 'next' ON default CHANNEL '" + wide.channels.front() + "'";
    for (const auto& command : {create, "MIGRATE 'large_slot' " + create,
             "MIGRATE 'large_unit' " + create + "; DROP SLOT IF EXISTS 'absent' ON default"}) {
        FeedSlotTestAccess::SetHook(*table, &count);
        const auto reply = engine.Execute(session, command + "\r\n");
        FeedSlotTestAccess::SetHook(*table, nullptr);
        assert(reply.starts_with("-ERR OUT_OF_RANGE") && reply.find("including owner reservations") != std::string::npos);
        assert(count.calls.load() == 0U && LoadFile(file) == before);
    }
    // An unfiltered slot fits and can still bind the longest valid owner.
    assert(engine.Execute(session, "CREATE SLOT 'next' ON default\r\n") == "+OK\r\n");
    const std::string user(63U, 'b');
    const auto authorize = [&](std::string_view owner) { assert(owner == user); };
    auto watch = SlotWatch::Create(table, "next", {}, false, user, authorize);
    assert(watch->BindOwner(authorize) == user);
}

using Decisions = std::vector<FeedSlotDecision>;

// Positions and losses that were decided elsewhere, on plain records.
void DecisionsOnRecords() {
    FeedSlotRecords records;
    records.epoch[0] = 1U;
    records.durable_watermark = 50U;
    records.slots = {{"first", 10U}, {"parts", 10U}, {"gone", 10U}, {"last", 10U}};
    records.slots[0].resync = true;
    records.slots[1].partitions = {{10U, false}, {20U, false}};
    MarkFeedSlotRecordLost(records.slots[2]);
    // Any order, unknown and lost slots, and positions that would go back.
    const Decisions decided{{"last", std::nullopt, 30U}, {"parts", std::uint16_t{0U}, 40U}, {"unknown", std::nullopt, 40U},
        {"gone", std::nullopt, 40U}, {"first", std::nullopt, 20U}, {"first", std::nullopt, 15U}};
    assert(ApplyFeedSlotDecisions(records, decided));
    assert(records.slots[0].written == 20U && !records.slots[0].resync);
    assert(records.slots[1].written == 20U && records.slots[1].partitions[0].written == 40U);
    assert(records.slots[2].written == 10U && records.slots[2].lost && records.slots[3].written == 30U);
    assert(!ApplyFeedSlotDecisions(records, decided));
    // One without a partition moves every partition.
    const Decisions whole{{"parts", std::nullopt, 45U}};
    assert(ApplyFeedSlotDecisions(records, whole));
    assert(records.slots[1].written == 45U && records.slots[1].partitions[1].written == 45U);
    const Decisions lost{{"first", std::nullopt, 0U, true}};
    assert(ApplyFeedSlotDecisions(records, lost) && records.slots[0].lost);
    assert(!ApplyFeedSlotDecisions(records, lost));
    const std::vector<Decisions> refused{{{"last", std::nullopt, 51U}}, {{"last", std::uint16_t{0U}, 40U}},
        {{"parts", std::uint16_t{2U}, 50U}}, {{"parts", std::uint16_t{0U}, 0U, true}}};
    for (const auto& decisions : refused) {
        try { (void)ApplyFeedSlotDecisions(records, decisions); assert(false); }
        catch (const std::runtime_error&) {}
    }
    (void)SerializeFeedSlotRecords(records);
}

StoreConfig MemberConfig(const std::filesystem::path& root) {
    auto config = txn_test::Config(root / "table", DurabilityMode::kRelaxed);
    config.checkpoint_update_interval = 1'000'000;
    config.checkpoint_wal_bytes = 1ULL << 30U;
    return config;
}
// A table with the slots `single` and `parts`, two partitions, at the first
// revision of the result, and one archived segment for each later one. Its
// slot file still has the first frontier. The caller opens it as a member of a
// replication group does.
std::vector<std::uint64_t> SeedMember(const StoreConfig& config) {
    ChunkStore store(config);
    auto& slots = FeedSlotTestAccess::Slots(store);
    std::vector<std::uint64_t> revisions{store.CompletedRevision().value()};
    (void)slots.Create("single", revisions.front());
    (void)slots.Create("parts", revisions.front(), false, {}, std::nullopt, 2U);
    for (unsigned value = 1U; value <= 3U; ++value) {
        store.SetBlockBits(0, 0, Bits(value));
        store.CheckpointForTests(0, 0);
        revisions.push_back(store.CompletedRevision().value());
        assert(revisions.back() > revisions[value - 1U]);
    }
    assert(TableArchives(config.data_dir) == 3U);
    return revisions;
}
struct StorageSteps final : FeedSlotTestHook {
    std::mutex mutex;
    std::condition_variable changed;
    unsigned storage = 0U, retentions = 0U;
    void Run(Point point, std::uint64_t) override {
        std::lock_guard lock(mutex);
        if (point == Point::kBeforeFlush || point == Point::kBeforeSync || point == Point::kBeforePersist ||
            point == Point::kAfterAckPersist) ++storage;
        if (point == Point::kAfterRetention) ++retentions;
        changed.notify_all();
    }
};

// The log keeps what a member applied, so its frontier follows without a sync
// and without a write of the slot file.
void MemberFrontierIsItsAppliedRevision() {
    ScopedTempDir dir("chunkdb-member-slot-frontier");
    auto config = MemberConfig(dir.path());
    const auto revisions = SeedMember(config);
    config.managed = true;
    ChunkStore store(config);
    auto& slots = FeedSlotTestAccess::Slots(store);
    const auto file = store.data_dir() / kFeedSlotsFileName;
    const auto before = LoadFile(file);
    assert(slots.GetStatus("single").durable_watermark == revisions[0]);
    StorageSteps steps;
    FeedSlotTestAccess::SetHook(store, &steps);
    assert(store.CompletedRevision() == revisions[3]);
    slots.Sync(revisions[3]);
    slots.Sync(revisions[1]);
    FeedSlotTestAccess::SetHook(store, nullptr);
    assert(slots.GetStatus("single").durable_watermark == revisions[3]);
    assert(steps.storage == 0U && LoadFile(file) == before);
    auto reader = slots.Reader({store.store_id(), revisions[0]});
    for (std::size_t i = 1U; i < revisions.size(); ++i) {
        const auto entry = reader.Next();
        assert(entry && entry->position.revision == revisions[i]);
    }
    assert(!reader.Next());
}

// A decided position counts at once, but the archive behind it stays until the
// slot file has the position: a restart continues from the file.
void MemberTakesPositionsFromDecisions() {
    ScopedTempDir dir("chunkdb-member-slot-positions");
    auto config = MemberConfig(dir.path());
    const auto revisions = SeedMember(config);
    config.managed = true;
    const auto file = config.data_dir / kFeedSlotsFileName;
    const auto before = LoadFile(file);
    const Decisions acknowledged{{"single", std::nullopt, revisions[2]}, {"parts", std::uint16_t{1U}, revisions[3]}};
    {
        ChunkStore store(config);
        const auto epoch = store.store_id();
        auto& slots = FeedSlotTestAccess::Slots(store);
        slots.StageAck("single", {epoch, revisions[2]});
        slots.StageAck("parts", {epoch, revisions[3]}, {1U});
        assert(slots.DecideProgress().empty()); // Above the frontier.
        slots.Sync(revisions[3]);
        assert(slots.DecideProgress() == acknowledged && slots.DecideProgress() == acknowledged);
        // Nothing moves a position on this member alone.
        const auto refused = [&](const auto& call) {
            try { call(); assert(false); }
            catch (const std::logic_error& error) {
                assert(std::string_view(error.what()).find("replication log") != std::string_view::npos);
            }
        };
        refused([&] { (void)slots.FlushAcks(true); });
        refused([&] { slots.Advance("single", {epoch, revisions[2]}); });
        refused([&] { (void)slots.PersistMemberAck("parts", {epoch, revisions[3]}, {1U}); });
        assert(slots.Get("single").position.revision == revisions[0]);
        // A bad decision leaves all of its entry out.
        try {
            slots.ApplyProgress(revisions[3], {{"single", std::nullopt, revisions[1]}, {"parts", std::uint16_t{2U}, revisions[1]}});
            assert(false);
        } catch (const std::runtime_error&) {}
        assert(slots.Get("single").position.revision == revisions[0]);

        slots.ApplyProgress(revisions[3], acknowledged);
        assert(slots.DecideProgress().empty());
        slots.ApplyProgress(revisions[3], {{"single", std::nullopt, revisions[1]}, {"parts", std::nullopt, revisions[2]}});
        assert(slots.Get("single").position.revision == revisions[2]);
        const auto parts = slots.Get("parts");
        assert(parts.partitions[0].written == revisions[2] && parts.partitions[1].written == revisions[3]);
        slots.Retain();
        assert(LoadFile(file) == before && TableArchives(config.data_dir) == 3U);
    }
    {
        // As after a crash before the durability pass. The history is there.
        ChunkStore store(config);
        auto& slots = FeedSlotTestAccess::Slots(store);
        assert(slots.Get("single").position.revision == revisions[0] && TableArchives(config.data_dir) == 3U);
        slots.ApplyProgress(revisions[3], acknowledged);
        // The first segment stays for partition 0, which has no position yet.
        slots.MakeProgressDurable();
        assert(TableArchives(config.data_dir) == 3U);
        slots.ApplyProgress(revisions[3], {{"parts", std::uint16_t{0U}, revisions[2]}});
        const auto saved = LoadFile(file);
        {
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_ATOMICWRITE_AFTER_TEMP_FLUSH_ONCE", "1");
            assert(txn_test::Throws([&] { slots.MakeProgressDurable(); }));
        }
        slots.Retain();
        assert(LoadFile(file) == saved && TableArchives(config.data_dir) == 3U);
        slots.MakeProgressDurable();
        assert(LoadFile(file) != saved && TableArchives(config.data_dir) == 1U);
        slots.MakeProgressDurable(); // Nothing new.
    }
    ChunkStore store(config);
    const auto& slots = FeedSlotTestAccess::Slots(store);
    assert(slots.Get("single").position.revision == revisions[2]);
    const auto parts = slots.Get("parts");
    assert(parts.partitions[0].written == revisions[2] && parts.partitions[1].written == revisions[3]);
}

// A member keeps a slot over its size limit until the loss is decided. The
// decision counts the acknowledgements that go with it.
void MemberLosesSlotByDecision() {
    ScopedTempDir dir("chunkdb-member-slot-loss");
    auto config = MemberConfig(dir.path());
    const auto revisions = SeedMember(config);
    config.managed = true;
    config.slot_max_bytes = 1U;
    ChunkStore store(config);
    auto& slots = FeedSlotTestAccess::Slots(store);
    const auto file = store.data_dir() / kFeedSlotsFileName;
    const auto before = LoadFile(file);
    slots.Sync(revisions[3]);
    slots.Retain();
    assert(!slots.Get("single").lost && !slots.Get("parts").lost);
    slots.StageAck("single", {store.store_id(), revisions[3]});
    slots.StageAck("parts", {store.store_id(), revisions[3]}, {0U});
    const Decisions expected{{"single", std::nullopt, revisions[3]}, {"parts", std::uint16_t{0U}, revisions[3]},
        {"parts", std::nullopt, 0U, true}};
    assert(slots.DecideProgress() == expected);
    slots.ApplyProgress(revisions[3], expected);
    try { (void)slots.GetStatus("parts"); assert(false); }
    catch (const FeedSlotLostError& error) { assert(error.reason() == "retention_limit"); }
    // The file still has the slot, so its archive stays for a restart.
    slots.Retain();
    assert(slots.active() && LoadFile(file) == before && TableArchives(store.data_dir()) == 3U);
    slots.MakeProgressDurable();
    assert(slots.active() && TableArchives(store.data_dir()) == 0U);
    slots.ApplyProgress(revisions[3], {{"parts", std::nullopt, revisions[3]}, {"single", std::nullopt, 0U, true}});
    assert(slots.active());
    slots.MakeProgressDurable();
    assert(!slots.active() && slots.List().empty() && slots.size() == 2U);
}

// The worker of a member moves the frontier and retains. It does not sync,
// flush acknowledgements or give up a slot.
void MemberWorkerDecidesNothing() {
    ScopedTempDir dir("chunkdb-member-slot-worker");
    auto config = MemberConfig(dir.path());
    const auto revisions = SeedMember(config);
    config.managed = true;
    config.slot_max_bytes = 1U;
    std::shared_ptr<ChangeFeed> feed;
    StorageSteps steps;
    ChunkStore store(config);
    auto& slots = FeedSlotTestAccess::Slots(store);
    const auto before = LoadFile(store.data_dir() / kFeedSlotsFileName);
    FeedSlotTestAccess::SetHook(store, &steps);
    slots.StageAck("single", {store.store_id(), revisions[3]});
    feed = std::make_shared<ChangeFeed>(store.store_id(), 1U << 20U);
    feed->Resume(store);
    slots.Start(feed);
    {
        // A frontier pass is due before the second check of acknowledgements.
        std::unique_lock lock(steps.mutex);
        assert(steps.changed.wait_for(lock, 10s, [&] { return steps.retentions >= 2U; }));
    }
    slots.Stop();
    feed->Pause();
    FeedSlotTestAccess::SetHook(store, nullptr);
    assert(steps.storage == 0U && LoadFile(store.data_dir() / kFeedSlotsFileName) == before);
    assert(slots.GetStatus("single").durable_watermark == revisions[3]);
    assert(slots.Get("single").position.revision == revisions[0] && !slots.Get("parts").lost);
    const auto decided = slots.DecideProgress();
    assert(decided.size() == 2U && decided[0].name == "single" && decided[1].name == "parts" && decided[1].lost);
}

}  // namespace

int main() {
    DecisionsOnRecords();
    MemberFrontierIsItsAppliedRevision();
    MemberTakesPositionsFromDecisions();
    MemberLosesSlotByDecision();
    MemberWorkerDecidesNothing();
    UnownedSlotBindsAtFirstAttach();
    PersistentFilters();
    ConditionalSlotChanges();
    ReservedSlotNames();
    IndexedSlotStatus();
    ConcurrentConditionalSlots();
    ConditionalLostSlot();
    AllMutationsAndRelease();
    RestartAndPins();
    MessagesInSlotHistory();
    WriteTagsInSlotHistory();
    AreaReplayBudgetsOnlyDeliveredMessages();
    ContinuedArchiveReaderResumesChunks();
    ActivationBaseline();
    UnloadedActivation();
    AliasRecovery();
    PinnedAcrossReopen();
    FinalPinReleasesHistory(); ReaderEndingDuringRetentionReleasesHistory();
    LostLastSlotRequiresFreshWatch();
    InterruptedReleaseResumesAtOpen();
    StartupCollisionAndTornFirstFrame();
    PartitionedOwnerBinding();
    OwnerSpaceAtFileLimit();
    ChannelOwnerSpaceBeforeBaseline();
    PersistentPartitions();
    LaggingPartitionLosesSlot();
}
