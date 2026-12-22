#include <array>
#include <atomic>
#include <barrier>
#include <cassert>
#include <future>
#include <map>
#include <thread>

#include "feed_test_utils.hpp"
#include "feed_protocol.hpp"
#include "typed_chunk_form.hpp"

namespace chunkdb {
struct FeedFrameBatchTestAccess {
    static std::shared_ptr<const std::string> TakeOne(FeedSubscription& feed, std::uint64_t revision) {
        std::array<FeedSubscription::WireFrame, 1U> frames;
        const auto batch = feed.TakeFrames(frames, feed.buffer_bytes(), feed.buffer_bytes());
        assert(batch && batch->changed && !batch->overflow && batch->count == 1U);
        assert(frames.front().revision == revision && feed.position().revision == revision);
        return frames.front().bytes;
    }
    static void ExpectByteTarget(FeedSubscription& feed, const FeedEntry& first, const FeedEntry& second) {
        assert(first.protocol_frame && second.protocol_frame);
        // Even a one-byte target can offer a complete frame using the hard
        // output share. The next frame stays available in revision order.
        std::array<FeedSubscription::WireFrame, 2U> frames;
        const auto prefix = feed.TakeFrames(frames, first.protocol_frame->size(), 1U);
        assert(prefix && prefix->count == 1U && prefix->more && !prefix->overflow);
        assert(frames[0].bytes == first.protocol_frame && frames[0].revision == first.position.revision);
        const auto tail = feed.TakeFrames(frames, second.protocol_frame->size(), 1U);
        assert(tail && tail->count == 1U && !tail->more && !tail->overflow);
        assert(frames[0].bytes == second.protocol_frame && frames[0].revision == second.position.revision);
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace chunkdb::feed_test;
using chunkdb::test::ScopedTempDir;

void ConcurrentModel() {
    ScopedTempDir dir("chunkdb-feed-order");
    TableCatalog catalog(Config(dir.path()));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    auto feed = table->SubscribeFeed();
    auto area = table->SubscribeFeed({.areas = {FeedArea{{0, 0}, {0, 3}}}});
    constexpr std::size_t writers = 6;
    constexpr std::size_t rounds = 48;
    struct Expected { std::uint64_t version; std::vector<FeedBlockChange> blocks; std::string user; };
    std::array<std::vector<Expected>, writers> expected;
    std::barrier start(static_cast<std::ptrdiff_t>(writers));
    std::vector<std::thread> threads;
    for (std::size_t t = 0; t < writers; ++t) {
        threads.emplace_back([&, t] {
            const auto user = "writer-" + std::to_string(t);
            ScopedWriteUser identity(user);
            auto lease = table->Acquire();
            auto& store = lease->store();
            const ChunkCoord a{static_cast<std::int64_t>(t) * 2, static_cast<std::int64_t>(t % 4)};
            const ChunkCoord b{a.x + 1, a.y};
            (void)store.ReadChunkState(a.x, a.y);
            (void)store.ReadChunkState(b.x, b.y);
            start.arrive_and_wait();
            for (std::size_t i = 0; i < rounds; ++i) {
                const auto old_a = store.ReadChunkState(a.x, a.y);
                const auto old_b = store.ReadChunkState(b.x, b.y);
                const auto value = static_cast<std::uint32_t>(i + 1);
                if (i % 8 == 0) store.SetBlockBits(a.x * 4, a.y * 4, Bits(value));
                else if (i % 8 == 1) {
                    auto state = old_a;
                    txn_test::SetCounter(&state, value);
                    (void)store.SetChunkStateBytes(a.x, a.y, state.payload, state.presence_bitmap);
                } else if (i % 8 == 2) {
                    auto state = old_a;
                    txn_test::SetCounter(&state, value);
                    assert(store.WriteChunkState(a.x, a.y, std::move(state), old_a.version).ok);
                } else if (i % 8 == 3) {
                    auto snapshot = store.BeginTxnSnapshot(txn_test::kTxnDuration);
                    auto sa = store.ReadChunkStateAt(*snapshot, a.x, a.y);
                    auto sb = store.ReadChunkStateAt(*snapshot, b.x, b.y);
                    txn_test::SetCounter(&sa, value);
                    txn_test::SetCounter(&sb, value + 1000U);
                    (void)store.CommitTransaction(*snapshot, {}, {{a, std::move(sa)}, {b, std::move(sb)}});
                } else if (i % 8 == 4) {
                    assert(store.ApplyChunkBatch(a.x, a.y, true, old_a.version,
                        {{true, a.x * 4, a.y * 4, Bits(value)}, {true, a.x * 4 + 1, a.y * 4, Bits(value + 100)}}).ok);
                } else if (i % 8 == 5) {
                    auto state = old_a;
                    txn_test::SetCounter(&state, value);
                    assert(store.CasChunkStateBytes(a.x, a.y, old_a.version, state.payload, state.presence_bitmap).ok);
                } else if (i % 8 == 6) store.SetBlock(a.x * 4, a.y * 4, {{"bits", BitsValue{Bits(value)}}});
                else {
                    assert(store.UnsetBlock(a.x * 4, a.y * 4, old_a.version).ok);
                }
                auto after_a = store.ReadChunkState(a.x, a.y);
                auto after_b = store.ReadChunkState(b.x, b.y);
                auto blocks = Diff(a, old_a, after_a);
                const auto blocks_b = Diff(b, old_b, after_b);
                blocks.insert(blocks.end(), blocks_b.begin(), blocks_b.end());
                expected[t].push_back({after_a.version, std::move(blocks), user});
                // Rejected CAS and a no-op must take no visible revision.
                assert(!store.CasChunkStateBytes(a.x, a.y, old_a.version, old_a.payload, old_a.presence_bitmap).ok);
                assert(store.SetChunkStateBytes(a.x, a.y, after_a.payload, after_a.presence_bitmap) == after_a.version);
            }
        });
    }
    for (auto& thread : threads) thread.join();
    std::map<std::uint64_t, Expected> model;
    std::size_t inside_count = 0;
    for (const auto& list : expected) for (const auto& change : list) {
        assert(model.emplace(change.version, change).second);
        if (std::any_of(change.blocks.begin(), change.blocks.end(), [](const auto& b) { return b.chunk.x == 0; })) ++inside_count;
    }
    auto previous = feed->position().revision;
    for (const auto& [revision, expected_change] : model) {
        const auto event = Next(*feed);
        assert(event->kind == FeedEntry::Kind::kChange && event->position.epoch == table->store_id());
        assert(event->position.revision == revision && revision > previous);
        assert(event->commit_time_ms != 0U && event->schema_version == 1U);
        assert(event->user == expected_change.user);
        EqualBlocks(expected_change.blocks, event->blocks);
        assert(event->protocol_frame && *event->protocol_frame == EncodeFeedEntry(*event));
        previous = revision;
    }
    for (std::size_t i = 0; i < inside_count; ++i) {
        const auto event = Next(*area);
        const auto& all = model.at(event->position.revision).blocks;
        std::vector<FeedBlockChange> inside;
        for (const auto& b : all) if (b.chunk.x == 0) inside.push_back(b);
        EqualBlocks(inside, event->blocks);
    }
    assert(!feed->Next() && !area->Next());
}

void ChunkCaptureLifetime() {
    ScopedTempDir dir("chunkdb-chunk-feed-capture");
    TableCatalog catalog(Config(dir.path())); (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    auto ordinary = table->SubscribeFeed(); const auto start = ordinary->position();
    { auto lease = table->Acquire(); lease->store().SetBlockBits(1, 0, Bits(5)); }
    const auto earlier = Next(*ordinary);
    assert(!earlier->chunk_forms_complete && earlier->chunk_forms.capacity() == 0U);
    FeedOptions options; options.chunks = true; options.after = start;
    auto chunks = table->SubscribeFeed(options);
    assert(Next(*chunks)->kind == FeedEntry::Kind::kResync); // A row-only capture cannot become a whole form.
    std::string expected;
    { auto lease = table->Acquire(); auto& store = lease->store();
      store.SetBlockBits(0, 0, Bits(7)); const auto state = store.ReadChunkState(0, 0);
      const auto form = EncodeSectionedChunkState(store.geometry(), state, kVarMaxChunkBytesLimit);
      expected.assign(reinterpret_cast<const char*>(form.data()), form.size());
      store.SetBlockBits(0, 0, Bits(8)); }
    const auto first = Next(*chunks);
    assert(first->kind == FeedEntry::Kind::kChunks && first->chunk_forms.size() == 1U);
    assert(first->chunk_forms.front().form && *first->chunk_forms.front().form == expected);
    assert(first->chunk_forms.front().version == first->position.revision);
    assert(Next(*ordinary)->chunk_forms_complete);
    (void)Next(*chunks); (void)Next(*ordinary);
    chunks.reset();
    { auto lease = table->Acquire(); lease->store().SetBlockBits(0, 0, Bits(9)); }
    const auto unused = Next(*ordinary);
    assert(!unused->chunk_forms_complete && unused->chunk_forms.capacity() == 0U);
}

void CoalesceWholeChunkNotification() {
    struct Observer final : FeedTestHook {
        Pause first_scan{Point::kBeforeMergeDrain};
        std::atomic<std::uint64_t> whole_revision{0U};
        std::atomic<bool> notified{false}, prefix_notified{true};
        void Run(Point point, std::uint64_t revision) override {
            first_scan.Run(point, revision);
            if (point == Point::kBeforeDecode && revision == whole_revision.load())
                prefix_notified.store(notified.load());
        }
    } observer;
    ScopedTempDir dir("chunkdb-watch-prefix-notify");
    TableCatalog catalog(Config(dir.path()));
    auto table = feed_test::CreateDefault(catalog);
    auto feed = table->SubscribeFeed({.notify = [&] { observer.notified.store(true); }});
    struct Release { Pause& scan; ~Release() { scan.Release(); } } release{observer.first_scan};
    FeedTestAccess::SetHook(*table, &observer);
    (void)observer.first_scan.Wait();
    std::uint64_t point_revision = 0U;
    std::uint64_t whole_revision = 0U;
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, Bits(1U));
        auto state = store.ReadChunkState(0, 0);
        point_revision = state.version;
        txn_test::SetCounter(&state, 2U);
        whole_revision = store.SetChunkStateBytes(0, 0, state.payload, state.presence_bitmap);
    }
    assert(point_revision < whole_revision);
    observer.whole_revision.store(whole_revision);
    observer.first_scan.Release();
    assert(Next(*feed)->position.revision == point_revision);
    assert(Next(*feed)->position.revision == whole_revision);
    assert(!observer.prefix_notified.load());
    assert(!feed->Next());
}

void PublishPointChangesInOrder() {
    struct Observer final : FeedTestHook {
        Pause initial_scan{Point::kBeforeMergeDrain};
        Pause second_decode{Point::kBeforeDecode};
        std::atomic<std::uint64_t> second_revision{0U};
        void Run(Point point, std::uint64_t revision) override {
            initial_scan.Run(point, revision);
            if (point == Point::kBeforeDecode && revision == second_revision.load()) second_decode.Run(point, revision);
        }
    } observer;
    ScopedTempDir dir("chunkdb-watch-point-batch");
    TableCatalog catalog(Config(dir.path()));
    auto table = feed_test::CreateDefault(catalog);
    auto feed = table->SubscribeFeed();
    auto wire_feed = table->SubscribeFeed();
    struct Release {
        Observer& observer;
        ~Release() { observer.initial_scan.Release(); observer.second_decode.Release(); }
    } release{observer};
    FeedTestAccess::SetHook(*table, &observer);
    (void)observer.initial_scan.Wait();
    std::uint64_t first_revision = 0U, second_revision = 0U;
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, Bits(1U));
        first_revision = store.GetChunkVersion(0, 0);
        store.SetBlockBits(0, 0, Bits(2U));
        second_revision = store.GetChunkVersion(0, 0);
    }
    assert(first_revision < second_revision);
    observer.second_revision.store(second_revision);
    observer.initial_scan.Release();
    assert(observer.second_decode.Wait() == second_revision);
    assert(!feed->Next());
    const auto progress = feed->Progress();
    assert(progress && progress->revision < first_revision);
    observer.second_decode.Release();
    const auto first = Next(*feed);
    const auto second = Next(*feed);
    assert(first->position.revision == first_revision && second->position.revision == second_revision);
    assert(!feed->Next());

    FeedFrameBatchTestAccess::ExpectByteTarget(*wire_feed, *first, *second);
}

void NotifyAcrossReadyCuts() {
    Pause decoding(FeedTestHook::Point::kBeforeDecode);
    std::promise<void> notified;
    std::atomic<unsigned> wakes{0U};
    ScopedTempDir dir("chunkdb-watch-ready-cuts");
    TableCatalog catalog(Config(dir.path()));
    auto table = feed_test::CreateDefault(catalog);
    auto watch = table->SubscribeFeed({.notify = [&] {
        if (wakes.fetch_add(1U) == 0U) notified.set_value();
    }});
    FeedTestAccess::SetHook(*table, &decoding);
    std::uint64_t last = 0U;
    {
        auto lease = table->Acquire();
        auto& store = lease->store();
        store.SetBlockBits(0, 0, Bits(1U));
        (void)decoding.Wait(); // The first cut cannot include the second write.
        store.SetBlockBits(0, 0, Bits(2U));
        last = store.GetChunkVersion(0, 0);
    }
    decoding.Release();
    assert(notified.get_future().wait_for(10s) == std::future_status::ready);
    assert(Next(*watch)->position.revision < last);
    assert(Next(*watch)->position.revision == last);
    table->StopFeed();
    assert(wakes.load() == 2U); // One delivery wake, then the terminal wake.
}

void PackedRowsAfterWireDelivery() {
    Pause appended(FeedTestHook::Point::kAfterRingAppend);
    ScopedTempDir dir("chunkdb-watch-packed");
    TableCatalog catalog(Config(dir.path()));
    auto config = txn_test::Config({}).geometry;
    config.chunk_width_blocks = config.chunk_height_blocks = 16U;
    config.block_bits = 16U;
    auto table = test::CreateBitsTable(catalog, config);
    const std::string tag("a\0b", 3U);
    auto wire = table->SubscribeFeed();
    const auto start = wire->position();
    FeedTestAccess::SetHook(*table, &appended);
    {
        auto lease = table->Acquire();
        ScopedWriteMetadata metadata(WriteMetadata{.tag = &tag});
        lease->store().SetChunkBits(-1, 2, std::string(256U * 16U, '1'));
    }
    const auto revision = appended.Wait();
    appended.Release();
    const auto frame = FeedFrameBatchTestAccess::TakeOne(*wire, revision);
    FeedTestAccess::SetHook(*table, nullptr);
    // Late typed readers race to expand the same retained entry after the
    // unfiltered wire reader has already consumed its immutable frame.
    auto a = table->SubscribeFeed({.after = start});
    auto b = table->SubscribeFeed({.after = start});
    const auto charge = FeedTestAccess::BufferedBytes(*table);
    std::barrier ready(2);
    std::shared_ptr<const FeedEntry> first;
    std::thread reader([&] { ready.arrive_and_wait(); first = Next(*a); });
    ready.arrive_and_wait();
    const auto second = Next(*b);
    reader.join();
    assert(first == second && first->protocol_frame == frame && *frame == EncodeFeedEntry(*first));
    assert(first->tag && *first->tag == tag && first->blocks.size() == 256U);
    assert(FeedTestAccess::BufferedBytes(*table) == charge && charge >= FeedEntryRetainedBytes(*first));
    for (const auto& block : first->blocks) {
        assert(!block.before && block.after && std::get<BitsValue>(block.after->front()).digits == std::string(16U, '1'));
        assert(block.x == -16 + static_cast<std::int64_t>(block.local_x) && block.y == 32 + block.local_y);
    }
}

void FailedRollback() {
    ScopedTempDir dir("chunkdb-feed-vars");
    TableCatalog catalog(Config(dir.path()));
    auto table = catalog.Create("rollback", {1, 1, 2, 2, 32}, catalog.default_options());
    auto feed = table->SubscribeFeed();
    auto lease = table->Acquire();
    auto& store = lease->store();
    const auto before = store.ReadChunkState(0, 0);
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_CONDITIONAL_AFTER_INTENT_PUBLISH_ONCE", "1");
        auto state = before;
        txn_test::SetCounter(&state, 55);
        assert(txn_test::Throws([&] { (void)store.WriteChunkState(0, 0, state, before.version); }));
    }
    const auto same = store.ReadChunkState(0, 0);
    assert(same.payload == before.payload && same.version == before.version);
    store.SetBlockBits(0, 0, Bits(9));
    auto event = Next(*feed);
    assert(event->kind == FeedEntry::Kind::kChange && event->blocks.size() == 1U && !event->user);
    assert(event->position.revision == store.GetChunkVersion(0, 0));
    assert(!event->blocks[0].before && event->blocks[0].after == std::vector<ColumnValue>{BitsValue{Bits(9)}});
    assert(!feed->Next());
}
}  // namespace
int main() {
    ConcurrentModel();
    ChunkCaptureLifetime();
    CoalesceWholeChunkNotification();
    PublishPointChangesInOrder();
    NotifyAcrossReadyCuts();
    PackedRowsAfterWireDelivery();
    FailedRollback();
}
