#include <array>
#include <algorithm>
#include <atomic>
#include <future>
#include <cassert>
#include <cstdlib>
#include <functional>
#include <fstream>
#include <iostream>

#include "chunkdb/file_layout.hpp"
#include "chunkdb/crc32.hpp"
#include "archive_base_format.hpp"
#include "feature_flags.hpp"
#include "feed_archive.hpp"
#include "feed_prefix.hpp"
#include "feed_protocol.hpp"
#include "feed_slots.hpp"
#include "chunk_store_internal.hpp"
#include "feed_test_utils.hpp"
#include "slot_watch.hpp"
#include "wal_replay.hpp"

#ifndef _WIN32
#include <sys/wait.h>
#endif
#include "test_utils.hpp"
#include "wal_writer.hpp"

namespace {
using namespace chunkdb;
void Save(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream file(path, std::ios::binary | std::ios::trunc);
    file.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    assert(file.good());
}
void Reject(const std::function<void()>& action) {
    bool rejected = false;
    try { action(); } catch (const std::runtime_error&) { rejected = true; }
    assert(rejected);
}
struct Fixture {
    test::ScopedTempDir directory{"chunkdb-completed-feed-prefix"};
    Geometry geometry{{2U, 2U, 2U, 1U, 8U}};
    StoreId epoch{};
    Fixture() { epoch[0] = 9U; }
    std::vector<std::uint8_t> Frame(std::uint64_t revision, std::uint8_t value) {
        std::vector<std::uint8_t> bytes;
        const std::array<std::uint8_t, 3> state{value, 0U, 1U};
        WalFrameBuilder frame(&bytes, 1U);
        frame.AppendSpan(0U, state.data(), state.size());
        (void)frame.Finish(revision, revision * 10U);
        return bytes;
    }
    std::vector<std::uint8_t> Wal(ChunkCoord coord, const std::vector<std::vector<std::uint8_t>>& frames) {
        auto wal = BuildWalHeader(coord, epoch, {.incompat = kFeatureChunkModel});
        for (const auto& frame : frames) wal.insert(wal.end(), frame.begin(), frame.end());
        return wal;
    }
    std::filesystem::path Live(ChunkCoord coord = {}) { return ChunkWalPath(directory.path(), geometry, coord); }
    std::filesystem::path Archive(ChunkCoord coord, std::uint64_t first, std::uint64_t last) {
        return directory.path() / ".chunkdb.feed" / ("C_" + std::to_string(coord.x) + "_" + std::to_string(coord.y) + "." +
            std::to_string(first) + "-" + std::to_string(last) + ".wal");
    }
    void NeverWritten(ChunkCoord coord = {}, std::uint64_t first = 2U) {
        Save(directory.path() / ".chunkdb.feed" / ArchiveBaseFileName(coord, geometry.dims(), first),
            SerializeArchiveBaseDescriptor({.dims = geometry.dims(), .kind = ArchiveBaseKind::kNeverWritten,
                .epoch = epoch, .coord = coord, .first = first, .base_schema = 1U}, kVarMaxChunkBytesLimit));
    }
    void ImageBase(ChunkCoord coord, std::uint64_t first, const std::vector<std::uint8_t>& bytes,
        std::uint64_t revision, std::uint64_t time) {
        const auto stem = "C_" + std::to_string(coord.x) + "_" + std::to_string(coord.y) + "." + std::to_string(first);
        const auto linked = directory.path() / ".chunkdb.feed" / (stem + ".chk");
        std::filesystem::create_directories(linked.parent_path());
        std::filesystem::create_hard_link(ChunkDataPath(directory.path(), geometry, coord), linked);
        assert(LoadFile(linked) == bytes);
        Save(directory.path() / ".chunkdb.feed" / ArchiveBaseFileName(coord, geometry.dims(), first),
            SerializeArchiveBaseDescriptor({.dims = geometry.dims(), .kind = ArchiveBaseKind::kImage,
                .epoch = epoch, .coord = coord, .first = first, .base_revision = revision,
                .base_time_ms = time, .base_schema = 1U, .image_length = bytes.size(),
                .image_sha256 = crypto::Sha256Of(bytes)}, kVarMaxChunkBytesLimit));
    }
    FeedArchiveReader Reader(const std::vector<FeedWalPrefix>& prefixes, std::uint64_t through, std::uint64_t from = 0U,
        std::shared_ptr<void> pin = {}) {
        return FeedArchiveAccess::CreateCompletedPrefix(directory.path(), geometry, epoch, {epoch, from}, through, std::move(pin), prefixes,
            {.incompat = kFeatureChunkModel});
    }
};
void Value(const std::optional<std::vector<ColumnValue>>& row, std::uint8_t value) {
    assert(row && row->size() == 1U);
    const Geometry geometry{{2U, 2U, 2U, 1U, 8U}};
    const auto expected = DecodeBlockColumns(geometry.layout(), std::vector<std::uint8_t>{value, 0U}, {}, 0U);
    assert(SameFeedValues(*row, expected));
}
void MutableTailIsNeverRead() {
    Fixture fixture;
    fixture.NeverWritten();
    const auto first = fixture.Frame(2U, 8U);
    auto future = fixture.Frame(3U, 9U);
    future[4U] ^= 1U; // A future header's checksum is intentionally invalid.
    Save(fixture.Live(), fixture.Wal({}, {first, future}));
    const auto limit = kWalHeaderSize + first.size();
    auto reader = fixture.Reader({{{0, 0}, 2U, 2U, limit}}, 2U);
    // A concurrent rollback may truncate the future tail after capture.
    std::filesystem::resize_file(fixture.Live(), limit + 1U);
    auto entry = reader.Next();
    assert(entry && entry->position.revision == 2U && entry->blocks.size() == 1U);
    assert(!entry->blocks[0].before); Value(entry->blocks[0].after, 8U);
    assert(!reader.Next() && reader.through().revision == 2U);
    assert(std::filesystem::file_size(fixture.Live()) == limit + 1U);
}
void RenameAndReusedPartialLive(bool had_base) {
    Fixture fixture;
    const auto first = fixture.Frame(2U, 8U), second = fixture.Frame(3U, 9U);
    const auto wal = fixture.Wal({}, {first, second});
    Save(fixture.Live(), wal);
    const auto current = ChunkDataPath(fixture.directory.path(), fixture.geometry, {});
    const auto linked = fixture.directory.path() / ".chunkdb.feed" / "C_0_0.2.chk";
    if (had_base) {
        const auto image = SerializeChunkImage(fixture.geometry, {}, {7U, 0U}, {1U},
            CheckpointCompression::kNone, 1U, 10U, fixture.epoch);
        Save(current, image);
        fixture.ImageBase({}, 2U, image, 1U, 10U);
    } else fixture.NeverWritten();
    auto pin = std::make_shared<int>(1);
    std::weak_ptr<int> weak = pin;
    {
        auto reader = fixture.Reader({{{0, 0}, 2U, 3U, wal.size()}}, 3U, 0U, pin); pin.reset();
        assert(!weak.expired());
        std::filesystem::create_directories(linked.parent_path());
        if (had_base) {
            assert(LoadFile(current) == LoadFile(linked));
            std::filesystem::remove(current); // Replacing the image preserves its immutable linked inode.
        }
        Save(current, SerializeChunkImage(fixture.geometry, {}, {99U, 0U}, {1U},
            CheckpointCompression::kNone, 3U, 30U, fixture.epoch));
        std::filesystem::rename(fixture.Live(), fixture.Archive({}, 2U, 3U));
        Save(fixture.Live(), {0xffU, 0x01U}); // A new writer's partial header must be ignored entirely.
        auto entry = reader.Next(); assert(entry && entry->position.revision == 2U);
        if (had_base) Value(entry->blocks[0].before, 7U); else assert(!entry->blocks[0].before);
        Value(entry->blocks[0].after, 8U);
        entry = reader.Next(); assert(entry && entry->position.revision == 3U);
        Value(entry->blocks[0].before, 8U); Value(entry->blocks[0].after, 9U);
        assert(!reader.Next());
        assert(LoadFile(fixture.Live()) == std::vector<std::uint8_t>({0xffU, 0x01U}));
    }
    assert(weak.expired());
}
void RolloverBetweenDescriptorCheckAndOpen() {
    Fixture fixture;
    const auto wal = fixture.Wal({}, {fixture.Frame(2U, 8U), fixture.Frame(3U, 9U)});
    Save(fixture.Live(), wal);
    auto reader = fixture.Reader({{{0, 0}, 2U, 3U, wal.size()}}, 3U);
    struct Rollover : FeedWalPrefixTestHook {
        explicit Rollover(Fixture& fixture) : fixture(fixture) {}
        Fixture& fixture;
        bool moved = false;
        void Run(Point point, ChunkCoord coord) override {
            if (point != Point::kBeforeArchiveLiveOpen) return;
            assert((coord == ChunkCoord{0, 0}) && !moved);
            fixture.NeverWritten();
            std::filesystem::rename(fixture.Live(), fixture.Archive({}, 2U, 3U));
            Save(fixture.Live(), {0xffU, 0x01U});
            moved = true;
        }
    } rollover(fixture);
    FeedWalPrefixTestAccess::SetHook(&rollover);
    const auto first = reader.Next();
    assert(rollover.moved && first && first->position.revision == 2U);
    assert(!first->blocks[0].before);
    Value(first->blocks[0].after, 8U);
    const auto second = reader.Next();
    assert(second && second->position.revision == 3U);
    Value(second->blocks[0].before, 8U);
    Value(second->blocks[0].after, 9U);
    assert(!reader.Next() && LoadFile(fixture.Live()) == std::vector<std::uint8_t>({0xffU, 0x01U}));
    FeedWalPrefixTestAccess::SetHook(nullptr);
}
void CurrentOriginalBase() {
    Fixture fixture;
    const auto current = ChunkDataPath(fixture.directory.path(), fixture.geometry, {});
    Save(current, SerializeChunkImage(fixture.geometry, {}, {7U, 0U}, {1U},
        CheckpointCompression::kNone, 1U, 10U, fixture.epoch));
    fixture.ImageBase({}, 2U, LoadFile(current), 1U, 10U);
    const auto wal = fixture.Wal({}, {fixture.Frame(2U, 8U)}); Save(fixture.Live(), wal);
    auto reader = fixture.Reader({{{0, 0}, 2U, 2U, wal.size()}}, 2U);
    const auto entry = reader.Next(); assert(entry && entry->position.revision == 2U);
    Value(entry->blocks[0].before, 7U); Value(entry->blocks[0].after, 8U); assert(!reader.Next());
}
void TransactionAcrossPrefixes() {
    Fixture fixture;
    fixture.NeverWritten(); fixture.NeverWritten({1, 0});
    const auto a = fixture.Wal({}, {fixture.Frame(2U, 8U)});
    const auto b = fixture.Wal({1, 0}, {fixture.Frame(2U, 9U)});
    Save(fixture.Live(), a); Save(fixture.Archive({1, 0}, 2U, 2U), b);
    auto reader = fixture.Reader({{{0, 0}, 2U, 2U, a.size()}, {{1, 0}, 2U, 2U, b.size()}}, 2U);
    std::size_t budget = 1U;
    const auto entry = FeedSlotTestAccess::Next(reader, budget);
    assert(budget == 0U && entry && entry->position.revision == 2U && entry->blocks.size() == 2U);
    for (const auto& block : entry->blocks) { assert(!block.before); Value(block.after, block.chunk.x == 0 ? 8U : 9U); }
    assert(!reader.Next());
}
void EarlierFramesYieldAndResume() {
    Fixture fixture;
    const auto wal = fixture.Wal({}, {fixture.Frame(2U, 8U), fixture.Frame(3U, 9U), fixture.Frame(4U, 10U)});
    Save(fixture.Live(), wal);
    auto reader = fixture.Reader({{{0, 0}, 2U, 4U, wal.size()}}, 4U, 3U);
    for (unsigned frame = 0U; frame < 2U; ++frame) {
        // The first call yields on the clock with spare frame credit. The
        // second still has one pre-start frame to reconstruct.
        std::size_t budget = frame == 0U ? 64U : 1U;
        const auto deadline = frame == 0U ? std::chrono::steady_clock::time_point::min()
            : std::chrono::steady_clock::time_point::max();
        assert(!FeedSlotTestAccess::Next(reader, budget, deadline) && budget == 0U && reader.position().revision == 3U);
    }
    std::size_t budget = 1U;
    const auto entry = FeedSlotTestAccess::Next(reader, budget);
    assert(budget == 0U && entry && entry->position.revision == 4U && entry->blocks.size() == 1U);
    Value(entry->blocks[0].before, 9U);
    Value(entry->blocks[0].after, 10U);
    budget = 1U;
    assert(!FeedSlotTestAccess::Next(reader, budget) && budget == 1U);
}
void ContinuationSharesCreditAndReleasesPin() {
    Fixture fixture;
    fixture.NeverWritten();
    const auto wal = fixture.Wal({}, {fixture.Frame(2U, 8U)});
    Save(fixture.Live(), wal);
    const std::vector<FeedWalPrefix> prefixes{{{}, 2U, 2U, wal.size()}};
    const auto credit = std::make_shared<std::atomic<std::size_t>>(0U);
    auto pin = std::make_shared<int>(0);
    const std::weak_ptr<int> witness = pin;
    auto first = fixture.Reader(prefixes, 2U, 0U, std::move(pin));
    FeedSlotTestAccess::Continue(first, {}, credit, 1U << 20U);
    assert(!witness.expired());
    assert(first.Next()->position.revision == 2U);
    assert(witness.expired()); // Still retaining state, with no source files left to read.
    auto saved = FeedSlotTestAccess::FinishPass(first);
    const auto one = credit->load();
    assert(one != 0U);
    auto another = fixture.Reader(prefixes, 2U);
    FeedSlotTestAccess::Continue(another, {}, credit, one);
    assert(another.Next()->position.revision == 2U);
    const auto denied = FeedSlotTestAccess::FinishPass(another);
    assert(denied);
    assert(credit->load() == one);
    saved.reset();
    assert(credit->load() == 0U); // Second reader did not keep an uncharged state.
    auto retry = fixture.Reader(prefixes, 2U);
    FeedSlotTestAccess::Continue(retry, {}, credit, one);
    assert(retry.Next()->position.revision == 2U);
    assert(credit->load() == one);
}

void ContinuationSurvivesQuietPass() {
    Fixture fixture;
    const ChunkCoord other{1, 0};
    fixture.NeverWritten();
    fixture.NeverWritten(other, 4U);
    const auto first = fixture.Frame(2U, 8U), second = fixture.Frame(3U, 9U);
    const auto a = fixture.Wal({}, {first, second, fixture.Frame(5U, 10U)});
    const auto b = fixture.Wal(other, {fixture.Frame(4U, 11U)});
    Save(fixture.Live(), a); Save(fixture.Live(other), b);
    const auto credit = std::make_shared<std::atomic<std::size_t>>(0U);
    constexpr std::size_t limit = 1U << 20U;
    auto read_a = fixture.Reader({{{}, 2U, 3U, kWalHeaderSize + first.size() + second.size()}}, 3U);
    FeedSlotTestAccess::Continue(read_a, {}, credit, limit);
    assert(read_a.Next()->position.revision == 2U && read_a.Next()->position.revision == 3U);
    auto saved = FeedSlotTestAccess::FinishPass(read_a);
    auto read_b = fixture.Reader({{other, 4U, 4U, b.size()}}, 4U, 3U);
    FeedSlotTestAccess::Continue(read_b, std::move(saved), credit, limit);
    assert(read_b.Next()->position.revision == 4U);
    saved = FeedSlotTestAccess::FinishPass(read_b);
    auto read_a_again = fixture.Reader({{{}, 2U, 5U, a.size()}}, 5U, 4U);
    const auto before_open = credit->load();
    FeedSlotTestAccess::Continue(read_a_again, std::move(saved), credit, limit);
    assert(credit->load() == before_open); // The ready reader has yet to start replay.
    std::size_t budget = 1U;
    const auto next = FeedSlotTestAccess::Next(read_a_again, budget);
    assert(next && next->position.revision == 5U && next->blocks.size() == 1U && budget == 0U);
    Value(next->blocks[0].before, 9U);
    Value(next->blocks[0].after, 10U);
}

void ContinuationResumesSealedGeneration() {
    Fixture fixture;
    const auto first = fixture.Frame(2U, 8U), second = fixture.Frame(3U, 9U);
    const auto wal = fixture.Wal({}, {first, second, fixture.Frame(4U, 10U), fixture.Frame(5U, 11U)});
    Save(fixture.Live(), wal);
    const auto credit = std::make_shared<std::atomic<std::size_t>>(0U);
    constexpr std::size_t limit = 1U << 20U;
    auto live = fixture.Reader({{{}, 2U, 3U, kWalHeaderSize + first.size() + second.size()}}, 3U);
    FeedSlotTestAccess::Continue(live, {}, credit, limit);
    assert(live.Next()->position.revision == 2U && live.Next()->position.revision == 3U);
    assert(!live.Next() && credit->load() != 0U);
    auto saved = FeedSlotTestAccess::FinishPass(live);

    // Seal the same WAL with two frames beyond the first pass's durable cut.
    fixture.NeverWritten();
    std::filesystem::rename(fixture.Live(), fixture.Archive({}, 2U, 5U));
    auto fresh = fixture.Reader({}, 5U, 3U);
    std::size_t budget = 1U;
    assert(!FeedSlotTestAccess::Next(fresh, budget) && budget == 0U);

    auto sealed = fixture.Reader({}, 5U, 3U);
    FeedSlotTestAccess::Continue(sealed, std::move(saved), credit, limit);
    budget = 1U;
    const auto next = FeedSlotTestAccess::Next(sealed, budget);
    assert(next && next->position.revision == 4U && next->blocks.size() == 1U && budget == 0U);
    Value(next->blocks[0].before, 9U);
    Value(next->blocks[0].after, 10U);
    const auto last = sealed.Next();
    assert(last && last->position.revision == 5U && last->blocks.size() == 1U && !sealed.Next());
    Value(last->blocks[0].before, 10U);
    Value(last->blocks[0].after, 11U);
}

void LivePrefixesReplayWithoutArchiveLookups() {
    struct CountLookups : FeedWalPrefixTestHook {
        std::size_t lookups = 0U;
        void Run(Point point, ChunkCoord) override {
            if (point == Point::kBeforeArchiveLookup) ++lookups;
        }
    } count;
    Fixture fixture;
    const ChunkCoord other{1, 0};
    const auto a = fixture.Wal({}, {fixture.Frame(2U, 8U), fixture.Frame(4U, 10U), fixture.Frame(7U, 12U)});
    const auto b = fixture.Wal(other, {fixture.Frame(3U, 9U), fixture.Frame(4U, 11U), fixture.Frame(6U, 13U)});
    Save(fixture.Live(), a);
    Save(fixture.Live(other), b);
    fixture.NeverWritten({2, 0});
    Save(fixture.Archive({2, 0}, 2U, 2U), fixture.Wal({2, 0}, {fixture.Frame(2U, 14U)}));
    auto reader = fixture.Reader({{{0, 0}, 2U, 7U, a.size()}, {other, 3U, 6U, b.size()}}, 7U, 2U);
    FeedWalPrefixTestAccess::SetHook(&count);
    const auto first = reader.Next();
    assert(first && first->position.revision == 3U && first->blocks.size() == 1U);
    const auto transaction = reader.Next();
    assert(transaction && transaction->position.revision == 4U && transaction->blocks.size() == 2U);
    assert(transaction->blocks[0].chunk == (ChunkCoord{0, 0}) && transaction->blocks[1].chunk == other);
    Value(transaction->blocks[0].before, 8U);
    Value(transaction->blocks[1].before, 9U);
    for (const auto revision : {6U, 7U}) {
        const auto entry = reader.Next();
        assert(entry && entry->position.revision == revision && entry->blocks.size() == 1U);
    }
    assert(!reader.Next() && count.lookups == 0U);
    FeedWalPrefixTestAccess::SetHook(nullptr);
}
void CompareVarsOnlyForRetainedRows() {
    struct CountComparisons : FeedWalPrefixTestHook {
        std::size_t comparisons = 0U;
        void Run(Point point, ChunkCoord) override {
            if (point == Point::kBeforeArchiveVarComparison) ++comparisons;
        }
    } count;
    Fixture fixture;
    const auto wal = fixture.Wal({}, {fixture.Frame(2U, 8U)});
    Save(fixture.Live(), wal);
    const auto reader = [&] { return fixture.Reader({{{0, 0}, 2U, 2U, wal.size()}}, 2U); };
    FeedWalPrefixTestAccess::SetHook(&count);
    auto excluded = reader();
    FeedSlotTestAccess::Filter(excluded, {.areas = {{{1, 0}, {1, 0}}}});
    const auto skipped = excluded.Next();
    assert(skipped && skipped->blocks.empty() && !skipped->protocol_frame && count.comparisons == 0U);
    auto chunks = reader();
    FeedSlotTestAccess::Filter(chunks, {.chunks = true});
    const auto form = chunks.Next();
    assert(form && form->kind == FeedEntry::Kind::kChunks && form->chunk_forms.size() == 1U && count.comparisons == 0U);
    auto rows = reader();
    const auto row = rows.Next();
    assert(row && row->blocks.size() == 1U && count.comparisons == 1U);
    FeedWalPrefixTestAccess::SetHook(nullptr);
}
void CompletedPrefixDamageIsTerminal() {
    for (const bool archived : {false, true}) {
        for (const unsigned torn : {0U, 1U, 2U, 3U}) {
            Fixture fixture;
            fixture.NeverWritten();
            const auto wal = fixture.Wal({}, {fixture.Frame(2U, 8U)});
            const auto path = archived ? fixture.Archive({}, 2U, 2U) : fixture.Live();
            Save(path, wal);
            const auto limit = torn == 0U ? 0U : torn == 1U ? kWalHeaderSize / 2U :
                torn == 2U ? kWalHeaderSize + 3U : wal.size() - 1U;
            // Archive size is observed during construction. A completed live
            // prefix instead retains its previously captured exact byte end.
            if (archived) std::filesystem::resize_file(path, limit);
            auto reader = fixture.Reader(archived ? std::vector<FeedWalPrefix>{} :
                std::vector<FeedWalPrefix>{{{0, 0}, 2U, 2U, wal.size()}}, 2U);
            if (!archived) std::filesystem::resize_file(path, limit);
            Reject([&] { (void)reader.Next(); }); Reject([&] { (void)reader.Next(); });
        }
    }
}

void IndexPublicationAndWatermark() {
    Fixture fixture; FeedWalPrefixIndex index;
    const auto first = fixture.Frame(2U, 8U), second = fixture.Frame(4U, 9U), third = fixture.Frame(5U, 10U);
    const auto wal = fixture.Wal({}, {first, second});
    auto prepared = index.Prepare({}, 0U, wal);
    assert(index.Capture(UINT64_MAX).empty()); // Reservation is not publication.
    index.Commit(std::move(prepared));
    assert(index.Capture(1U).empty());
    auto captured = index.Capture(3U); assert(captured.size() == 1U);
    assert(captured[0].first == 2U && captured[0].last == 2U && captured[0].limit == kWalHeaderSize + first.size());
    captured = index.Capture(4U); assert(captured[0].last == 4U && captured[0].limit == wal.size());
    index.Commit(index.Prepare({}, wal.size(), third));
    captured = index.Capture(5U); assert(captured[0].first == 2U && captured[0].last == 5U);
    assert(captured[0].limit == wal.size() + third.size());
}
void IndexTransactionRollback() {
    Fixture fixture; FeedWalPrefixIndex index;
    const auto old = fixture.Wal({}, {fixture.Frame(2U, 7U)});
    index.Commit(index.Prepare({}, 0U, old));
    const auto transaction_a = fixture.Frame(6U, 8U);
    const auto transaction_b = fixture.Wal({1, 0}, {fixture.Frame(6U, 9U)});
    auto a = index.Prepare({}, old.size(), transaction_a);
    auto b = index.Prepare({1, 0}, 0U, transaction_b);
    index.Commit(std::move(a)); index.Commit(std::move(b));
    auto captured = index.Capture(5U); assert(captured.size() == 1U && captured[0].last == 2U);
    captured = index.Capture(6U); assert(captured.size() == 2U && captured[0].last == 6U && captured[1].last == 6U);
    index.Truncate({}, old.size()); index.Truncate({1, 0}, 0U);
    captured = index.Capture(6U); assert(captured.size() == 1U && captured[0].last == 2U && captured[0].limit == old.size());
}
void IndexRetireAndNewSegment() {
    Fixture fixture; FeedWalPrefixIndex index;
    const auto old = fixture.Wal({}, {fixture.Frame(2U, 7U)});
    index.Commit(index.Prepare({}, 0U, old)); index.Truncate({}, 0U);
    assert(index.Capture(UINT64_MAX).empty());
    const auto next = fixture.Wal({}, {fixture.Frame(10U, 8U)});
    index.Commit(index.Prepare({}, 0U, next));
    auto captured = index.Capture(10U); assert(captured.size() == 1U);
    assert(captured[0].first == 10U && captured[0].last == 10U && captured[0].limit == next.size());
    // An already-created new WAL header is an equally valid reset boundary.
    const auto later = fixture.Frame(12U, 9U);
    index.Commit(index.Prepare({}, kWalHeaderSize, later));
    captured = index.Capture(12U); assert(captured[0].first == 12U && captured[0].last == 12U);
    assert(captured[0].limit == kWalHeaderSize + later.size());
}
void ColdSeedStreamsMeasuredWal() {
    Fixture fixture;
    const auto wal = fixture.Wal({}, {fixture.Frame(2U, 7U)});
    Save(fixture.Live(), wal);
    struct AppendOnRead final : FeedWalPrefixTestHook {
        std::filesystem::path path;
        std::vector<std::uint8_t> appended_frame;
        std::size_t reads = 0U;
        void Run(Point point, ChunkCoord) override {
            if (point != Point::kWalRead || reads++ != 0U) return;
            std::ofstream out(path, std::ios::binary | std::ios::app);
            out.write(reinterpret_cast<const char*>(appended_frame.data()),
                static_cast<std::streamsize>(appended_frame.size()));
            out.close();
            assert(out.good());
        }
    } append;
    append.path = fixture.Live();
    append.appended_frame = fixture.Frame(3U, 8U);
    FeedWalPrefixTestAccess::SetHook(&append);
    FeedWalPrefixIndex index;
    index.SeedFile(fixture.directory.path(), fixture.geometry, {}, fixture.epoch, {.incompat = kFeatureChunkModel});
    FeedWalPrefixTestAccess::SetHook(nullptr);
    assert(append.reads > 1U && std::filesystem::file_size(fixture.Live()) == wal.size() + append.appended_frame.size());
    const auto captured = index.Capture(UINT64_MAX);
    assert(captured.size() == 1U && captured[0].first == 2U && captured[0].last == 2U && captured[0].limit == wal.size());
}

void IndexSeedAndVariableHeaders() {
    Fixture fixture;
    const auto first = fixture.Frame(2U, 7U), second = fixture.Frame(4U, 8U);
    auto partial = fixture.Frame(5U, 9U); partial.pop_back();
    Save(fixture.Live(), fixture.Wal({}, {first, second, partial}));
    FeedWalPrefixIndex index; index.SeedFile(fixture.directory.path(), fixture.geometry, {}, fixture.epoch, {.incompat = kFeatureChunkModel});
    const auto captured = index.Capture(UINT64_MAX); assert(captured.size() == 1U);
    assert(captured[0].first == 2U && captured[0].last == 4U);
    assert(captured[0].limit == kWalHeaderSize + first.size() + second.size());
    std::vector<std::uint8_t> frame;
    WalFrameBuilder builder(&frame, 1U, {0x01U, 0x02U}, "writer");
    const std::array<std::uint8_t, 3> state{10U, 0U, 1U};
    builder.AppendSpan(0U, state.data(), state.size()); (void)builder.Finish(7U, 70U);
    auto extended = BuildWalHeader({}, fixture.epoch, {.incompat = kFeatureFeedSlots | kFeatureChunkModel});
    extended.insert(extended.end(), frame.begin(), frame.end());
    index.Truncate({}, 0U); index.Commit(index.Prepare({}, 0U, extended));
    const auto with_tlv = index.Capture(7U); assert(with_tlv.size() == 1U && with_tlv[0].first == 7U);
    assert(with_tlv[0].last == 7U && with_tlv[0].limit == extended.size());
    Save(fixture.Live(), extended); index.Clear(); index.SeedFile(fixture.directory.path(), fixture.geometry, {}, fixture.epoch, {.incompat = kFeatureFeedSlots | kFeatureChunkModel});
    const auto reopened = index.Capture(7U); assert(reopened.size() == 1U && reopened[0].limit == extended.size());
}
void IndexSeedCrashTails() {
    for (const unsigned defect : {0U, 1U, 2U, 3U}) {
        Fixture fixture;
        fixture.NeverWritten();
        const auto first = fixture.Frame(2U, 7U);
        auto tail = fixture.Frame(4U, 8U);
        if (defect == 0U) tail[tail.size() - 5U] ^= 1U; // Intact header, torn payload with full extent.
        if (defect == 1U) tail[4U] ^= 1U; // Torn header checksum.
        if (defect == 2U) tail.resize(10U); // Cut inside the fixed header.
        if (defect == 3U) tail.pop_back(); // Cut inside the frame body/trailer.
        Save(fixture.Live(), fixture.Wal({}, {first, tail}));
        FeedWalPrefixIndex index; index.SeedFile(fixture.directory.path(), fixture.geometry, {}, fixture.epoch, {.incompat = kFeatureChunkModel});
        const auto captured = index.Capture(UINT64_MAX);
        assert(captured.size() == 1U && captured[0].first == 2U && captured[0].last == 2U);
        assert(captured[0].limit == kWalHeaderSize + first.size());
        auto reader = fixture.Reader(captured, 4U);
        const auto change = reader.Next(); assert(change && change->position.revision == 2U);
        Value(change->blocks[0].after, 7U); assert(!reader.Next());
    }
}
void IndexSeedDamageFailsClosed() {
    for (const unsigned defect : {0U, 1U, 2U}) {
        Fixture fixture;
        auto damaged = fixture.Frame(2U, 8U);
        if (defect == 0U) damaged[4U] ^= 1U; // Header damage before a later valid frame.
        if (defect == 1U) damaged[damaged.size() - 5U] ^= 1U; // Payload damage before a later valid frame.
        if (defect == 2U) {
            // Whole CRC-valid frame with an invalid record is damage even at EOF.
            const auto header = kWalFrameFixedHeaderSize + ReadLe16(damaged, 22U) + kWalFrameHeaderCrcSize;
            damaged[header] = 0xffU;
            const auto crc = Crc32(damaged.data() + header, ReadLe32(damaged, 28U));
            for (unsigned i = 0; i < 4U; ++i) damaged[damaged.size() - 4U + i] = static_cast<std::uint8_t>(crc >> (8U * i));
        }
        Save(fixture.Live(), fixture.Wal({}, defect == 2U ? std::vector<std::vector<std::uint8_t>>{damaged} :
            std::vector<std::vector<std::uint8_t>>{damaged, fixture.Frame(4U, 9U)}));
        FeedWalPrefixIndex index; index.SeedFile(fixture.directory.path(), fixture.geometry, {}, fixture.epoch, {.incompat = kFeatureChunkModel});
        Reject([&] { (void)index.Capture(UINT64_MAX); });
    }
}
void IndexSeedUsesImageState() {
    Fixture fixture;
    const FeatureFlags features{.incompat = kFeatureFeedSlots | kFeatureChunkModel};
    std::vector<std::uint8_t> gc;
    WalFrameBuilder builder(&gc, 1U, {}, std::nullopt, true);
    const std::array<std::uint8_t, 2U> payload{};
    const std::uint8_t presence = 0U;
    builder.AppendSpan(0U, payload.data(), payload.size());
    builder.AppendSpan(2U, &presence, 1U); (void)builder.Finish(4U, 40U);
    auto wal = BuildWalHeader({}, fixture.epoch, features);
    const auto first = fixture.Frame(2U, 7U);
    wal.insert(wal.end(), first.begin(), first.end()); wal.insert(wal.end(), gc.begin(), gc.end());
    Save(fixture.Live(), wal);
    const auto image = ChunkDataPath(fixture.directory.path(), fixture.geometry, {});
    Save(image, SerializeChunkImage(fixture.geometry, {}, {9U, 0U}, {1U},
        CheckpointCompression::kNone, 3U, 30U, fixture.epoch));
    FeedWalPrefixIndex index; index.SeedFile(fixture.directory.path(), fixture.geometry, {}, fixture.epoch, features);
    // Framing alone is valid, but GC cannot discard a present base state.
    Reject([&] { (void)index.Capture(UINT64_MAX); });
    Save(image, SerializeChunkImage(fixture.geometry, {}, {0U, 0U}, {0U},
        CheckpointCompression::kNone, 4U, 40U, fixture.epoch));
    index.Clear(); index.SeedFile(fixture.directory.path(), fixture.geometry, {}, fixture.epoch, features);
    // Frames already represented by a newer image still belong in catch-up.
    const auto captured = index.Capture(UINT64_MAX);
    assert(captured.size() == 1U && captured[0].first == 2U && captured[0].last == 4U && captured[0].limit == wal.size());
}
constexpr int kCrashExit = 86;
CatalogConfig CrashConfig(const std::filesystem::path& path, DurabilityMode mode) {
    auto config = feed_test::Config(path);
    config.default_options.durability_mode = mode;
    config.default_options.wal_group_commit_updates = 1000U;
    config.slot_sync_interval = std::chrono::hours(1);
    return config;
}
int CrashTail(const std::filesystem::path& path, DurabilityMode mode, bool header) {
    TableCatalog catalog(CrashConfig(path, mode));
    auto table = catalog.Find("default");
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, feed_test::Bits(11U));
    }
    FeedSlotTestAccess::Sync(*table);
    const auto wal_path = ChunkWalPath(path / "tables" / "default", Geometry{{2U, 2U, 4U, 4U, 32U}}, {});
    const auto valid_size = std::filesystem::file_size(wal_path);
    {
        auto lease = table->Acquire();
        lease->store().SetBlockBits(0, 0, feed_test::Bits(22U));
    }
    FeedSlotTestAccess::Sync(*table);
    auto wal = LoadFile(wal_path);
    assert(wal.size() > valid_size + kWalFrameFixedHeaderSize);
    wal[header ? valid_size + 4U : wal.size() - 5U] ^= 1U;
    Save(wal_path, wal);
    ExitAbruptly(kCrashExit); // Preserve the WAL and durable watermark without destructor recovery/checkpoint.
}
constexpr std::int64_t kColdChunks = 24;
int CrashCold(const std::filesystem::path& path) {
    TableCatalog catalog(CrashConfig(path, DurabilityMode::kRelaxed));
    (void)feed_test::CreateDefault(catalog);
    auto table = catalog.Find("default");
    {
        auto lease = table->Acquire();
        for (std::int64_t x = 0; x < kColdChunks; ++x) {
            txn_test::WriteCounter(lease->store(), {x, 0}, static_cast<std::uint32_t>(10 + x));
            lease->store().CheckpointForTests(x, 0);
        }
    }
    (void)table->CreateFeedSlot("consumer");
    {
        auto lease = table->Acquire();
        for (std::int64_t x = 0; x < kColdChunks; ++x)
            txn_test::WriteCounter(lease->store(), {x, 0}, static_cast<std::uint32_t>(20 + x));
    }
    FeedSlotTestAccess::Sync(*table);
    ExitAbruptly(kCrashExit);
}
void MakeCold(const std::string& executable, const std::filesystem::path& path) {
    std::string command = "\"" + executable + "\" --crash-cold \"" + path.string() + "\"";
#ifdef _WIN32
    command = "\"" + command + "\"";
    assert(std::system(command.c_str()) == kCrashExit);
#else
    const auto status = std::system(command.c_str());
    assert(WIFEXITED(status) && WEXITSTATUS(status) == kCrashExit);
#endif
}
struct PrefixHook : FeedWalPrefixTestHook {
    std::atomic<unsigned> images{0};
    std::array<std::atomic<unsigned>, kColdChunks> coordinate_images{};
    std::mutex mutex;
    std::condition_variable cv;
    bool pause = false, entered = false, released = false;
    void Run(Point point, ChunkCoord coord) override {
        if (point == Point::kImageRead) {
            assert(coord.x >= 0 && coord.x < kColdChunks && coord.y == 0 && coord.z == 0);
            ++images;
            ++coordinate_images[static_cast<std::size_t>(coord.x)];
        }
        if (point != Point::kBeforeCatchUpSeed || coord != ChunkCoord{} || !pause) return;
        std::unique_lock lock(mutex);
        if (entered) return;
        entered = true; cv.notify_all();
        cv.wait(lock, [&] { return released; });
    }
    void Wait() {
        std::unique_lock lock(mutex);
        assert(cv.wait_for(lock, std::chrono::seconds(10), [&] { return entered; }));
    }
    void Release() {
        std::lock_guard lock(mutex);
        released = true; cv.notify_all();
    }
};
void CheckColdChanges(FeedArchiveReader& reader, bool later = false) {
    std::int64_t seen = 0;
    std::array<bool, kColdChunks> coordinates{};
    while (auto entry = reader.Next()) {
        assert(entry->blocks.size() == 1U);
        const auto& block = entry->blocks[0];
        assert(block.after && block.before);
        if (seen < kColdChunks) {
            assert(block.chunk.x >= 0 && block.chunk.x < kColdChunks && block.chunk.y == 0);
            assert(!coordinates[static_cast<std::size_t>(block.chunk.x)]);
            coordinates[static_cast<std::size_t>(block.chunk.x)] = true;
        } else {
            assert(block.chunk == ChunkCoord{});
        }
        const auto before = seen < kColdChunks ? 10 + block.chunk.x : seen == kColdChunks ? 20 : 70;
        assert(block.before->at(0) == ColumnValue{BitsValue{feed_test::Bits(static_cast<std::uint32_t>(before))}});
        const auto value = block.after->at(0);
        const auto expected = seen < kColdChunks ? 20 + block.chunk.x : seen == kColdChunks ? 70 : 80;
        const auto expected_bits = feed_test::Bits(static_cast<std::uint32_t>(expected));
        assert(value == ColumnValue{BitsValue{expected_bits}});
        ++seen;
    }
    assert(seen == kColdChunks + (later ? 2 : 0));
}
void OpenAndColdCatchUp(const std::string& executable, bool load_first) {
    test::ScopedTempDir directory("chunkdb-lazy-prefix-cold");
    MakeCold(executable, directory.path());
    PrefixHook hook;
    FeedWalPrefixTestAccess::SetHook(&hook);
    {
        TableCatalog catalog(CrashConfig(directory.path(), DurabilityMode::kRelaxed));
        auto table = catalog.Find("default");
        const auto start = table->ListFeedSlots()[0].position;
        // Coordinate recovery validates each image before the feed prefix
        // manager exists, without retaining regular chunk cache entries.
        assert(hook.images == kColdChunks);
        for (const auto& reads : hook.coordinate_images) assert(reads == 1U);
        const auto lease = table->Acquire();
        auto& store = lease->store();
        assert(store.ApproxLoadedChunkCount() == 0U && store.RuntimeStats().unique_loaded_chunks == 0U);
        if (load_first) {
            assert(txn_test::ReadCounter(store, {}) == 20U);
            assert(hook.images == kColdChunks + 1U);
            assert(hook.coordinate_images[0] == 2U);
            for (std::size_t i = 1U; i < hook.coordinate_images.size(); ++i)
                assert(hook.coordinate_images[i] == 1U);
        }
        const auto resident = load_first ? 1U : 0U;
        assert(store.ApproxLoadedChunkCount() == resident && store.RuntimeStats().unique_loaded_chunks == resident);
        const auto before_capture = hook.images.load();
        auto reader = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
        assert(hook.images - before_capture == kColdChunks - resident);
        assert(hook.images == 2U * kColdChunks);
        for (const auto& reads : hook.coordinate_images) assert(reads == 2U);
        assert(store.ApproxLoadedChunkCount() == resident && store.RuntimeStats().unique_loaded_chunks == resident);
        std::cout << "cold index: open image reads=" << kColdChunks << ", capture image reads="
                  << hook.images - before_capture
                  << ", load first=" << load_first << "\n";
        CheckColdChanges(reader);
        assert(hook.images == 2U * kColdChunks);
        assert(store.ApproxLoadedChunkCount() == resident && store.RuntimeStats().unique_loaded_chunks == resident);
        FeedWalPrefixTestAccess::SetHook(nullptr);
    }
}
void LoadWinsCatchUp(const std::string& executable, bool replace_segment) {
    test::ScopedTempDir directory("chunkdb-lazy-prefix-race");
    MakeCold(executable, directory.path());
    PrefixHook hook; hook.pause = true;
    FeedWalPrefixTestAccess::SetHook(&hook);
    {
        TableCatalog catalog(CrashConfig(directory.path(), DurabilityMode::kRelaxed));
        auto table = catalog.Find("default");
        const auto start = table->ListFeedSlots()[0].position;
        auto future = std::async(std::launch::async, [&] {
            return FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
        });
        hook.Wait(); // The cold replay is complete; only its optimistic publication is paused.
        {
            auto lease = table->Acquire();
            assert(txn_test::ReadCounter(lease->store(), {}) == 20U);
            txn_test::WriteCounter(lease->store(), {}, 70U);
            if (replace_segment) lease->store().CheckpointForTests(0, 0);
            txn_test::WriteCounter(lease->store(), {}, 80U);
        }
        FeedSlotTestAccess::Sync(*table);
        hook.Release();
        auto reader = future.get();
        CheckColdChanges(reader); // The original durable frontier excludes both concurrent mutations.
        auto newer = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
        CheckColdChanges(newer, true); // Stale seed cannot erase appended/new-segment boundaries.
        FeedWalPrefixTestAccess::SetHook(nullptr);
    }
}
void SeedRetirementAndDirectoryRace() {
    Fixture fixture;
    FeedWalPrefixIndex index;
    const auto token = index.BeginSeed({});
    index.Truncate({}, 0U);
    index.SeedReplay({}, {{2U, 100U}}, &token);
    assert(index.Capture(UINT64_MAX).empty());
    const auto reused = index.BeginSeed({});
    index.SeedReplay({}, {{4U, 200U}}, &reused);
    index.SeedReplay({}, {{2U, 100U}}, &token);
    assert(index.Capture(UINT64_MAX)[0].last == 4U);
    index.Clear();
    const auto reset = index.BeginSeed({1, 0});
    index.Clear();
    index.SeedReplay({1, 0}, {{2U, 100U}}, &reset);
    assert(index.Capture(UINT64_MAX).empty());
    Save(fixture.Live(), fixture.Wal({}, {fixture.Frame(2U, 7U)}));
    struct Removed : FeedWalPrefixTestHook {
        std::filesystem::path directory;
        void Run(Point point, ChunkCoord) override {
            if (point == Point::kBeforeDirectoryRead) std::filesystem::remove_all(directory);
        }
    } hook;
    hook.directory = fixture.Live().parent_path();
    FeedWalPrefixTestAccess::SetHook(&hook);
    std::mutex publication;
    index.SeedMissing(fixture.directory.path(), fixture.geometry, fixture.epoch, {.incompat = kFeatureChunkModel}, publication);
    FeedWalPrefixTestAccess::SetHook(nullptr);
    assert(index.Capture(UINT64_MAX).empty());
    const auto misplaced = fixture.directory.path() / "L_99_99" / fixture.Live().filename();
    Save(misplaced, fixture.Wal({}, {fixture.Frame(2U, 7U)}));
    Reject([&] { index.SeedMissing(fixture.directory.path(), fixture.geometry, fixture.epoch, {.incompat = kFeatureChunkModel}, publication); });
}
void RecoveryTrimKeepsCapturedPrefix(const std::string& executable) {
    test::ScopedTempDir directory("chunkdb-lazy-prefix-trim");
    const auto config = CrashConfig(directory.path(), DurabilityMode::kRelaxed);
    FeedPosition start;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        start = catalog.Find("default")->CreateFeedSlot("consumer").position;
    }
    std::string command = "\"" + executable + "\" --crash-tail \"" + directory.path().string() + "\" relaxed payload";
#ifdef _WIN32
    command = "\"" + command + "\"";
    assert(std::system(command.c_str()) == kCrashExit);
#else
    const auto status = std::system(command.c_str());
    assert(WIFEXITED(status) && WEXITSTATUS(status) == kCrashExit);
#endif
    const auto wal_path = ChunkWalPath(directory.path() / "tables" / "default", Geometry{{2U, 2U, 4U, 4U, 32U}}, {});
    const auto torn = LoadFile(wal_path);
    struct TrimPause : FeedWalPrefixTestHook {
        std::mutex mutex;
        std::condition_variable cv;
        bool cold_entered = false, cold_released = false, trim_entered = false, trim_released = false;
        void Run(Point point, ChunkCoord coord) override {
            if (coord != ChunkCoord{} || (point != Point::kAfterRecoveryTrim && point != Point::kBeforeCatchUpSeed)) return;
            std::unique_lock lock(mutex);
            bool& entered = point == Point::kAfterRecoveryTrim ? trim_entered : cold_entered;
            bool& released = point == Point::kAfterRecoveryTrim ? trim_released : cold_released;
            if (entered) return;
            entered = true; cv.notify_all();
            cv.wait(lock, [&] { return released; });
        }
        void Wait(bool trim) {
            std::unique_lock lock(mutex);
            assert(cv.wait_for(lock, std::chrono::seconds(10), [&] { return trim ? trim_entered : cold_entered; }));
        }
        void Release(bool trim) {
            std::lock_guard lock(mutex);
            (trim ? trim_released : cold_released) = true; cv.notify_all();
        }
    } hook;
    {
        TableCatalog catalog(config);
        auto table = catalog.Find("default");
        const auto repaired = LoadFile(wal_path);
        assert(repaired.size() < torn.size() && std::equal(repaired.begin(), repaired.end(), torn.begin()));
        {
            const auto lease = table->Acquire();
            assert(lease->store().ApproxLoadedChunkCount() == 0U);
        }
        // Startup already repaired this crash tail. Reinstall its exact
        // bytes so the first post-restart write must repair the tail before
        // it appends, while a cold reader still holds its seed token.
        Save(wal_path, torn);
        FeedWalPrefixTestAccess::SetHook(&hook);
        auto capture = std::async(std::launch::async, [&] {
            return FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
        });
        hook.Wait(false); // Keep the cold replay's original unknown-entry token.
        auto write = std::async(std::launch::async, [&] {
            auto lease = table->Acquire();
            auto& store = lease->store();
            txn_test::WriteCounter(store, {}, 33U);
            return store.GetChunkVersion(0, 0);
        });
        hook.Wait(true); // Trim has completed; the regular chunk is not admitted yet.
        assert(LoadFile(wal_path) == repaired);
        hook.Release(false);
        auto reader = capture.get();
        const auto change = reader.Next();
        assert(change && change->blocks.size() == 1U);
        assert(change->blocks[0].after->at(0) == ColumnValue{BitsValue{feed_test::Bits(11U)}});
        assert(!reader.Next());
        hook.Release(true);
        const auto written = write.get();
        assert(written > change->position.revision);
        FeedWalPrefixTestAccess::SetHook(nullptr);
        FeedSlotTestAccess::Sync(*table);
        auto after_write = FeedSlotTestAccess::CompletedPrefix(*table, "consumer", start);
        const auto original = after_write.Next();
        assert(original && original->position == change->position);
        const auto appended = after_write.Next();
        assert(appended && appended->position.revision == written && appended->blocks.size() == 1U);
        assert(appended->blocks[0].after->at(0) == ColumnValue{BitsValue{feed_test::Bits(33U)}});
        assert(!after_write.Next());
    }
}
void RestartWriteAndCatchUp(const std::string& executable, DurabilityMode mode, bool header, bool shared_log = false) {
    test::ScopedTempDir directory("chunkdb-completed-feed-crash-tail");
    auto config = CrashConfig(directory.path(), mode);
    config.shared_durability_log_for_new_tables = shared_log;
    FeedPosition start;
    {
        TableCatalog catalog(config);
        (void)feed_test::CreateDefault(catalog);
        start = catalog.Find("default")->CreateFeedSlot("consumer").position;
    }
    std::string command = "\"" + executable + "\" --crash-tail \"" + directory.path().string() + "\" " +
        DurabilityModeName(mode) + (header ? " header" : " payload");
#ifdef _WIN32
    command = "\"" + command + "\"";
    assert(std::system(command.c_str()) == kCrashExit);
#else
    const auto status = std::system(command.c_str());
    assert(WIFEXITED(status) && WEXITSTATUS(status) == kCrashExit);
#endif
    const Geometry geometry{{2U, 2U, 4U, 4U, 32U}};
    const auto wal_path = ChunkWalPath(directory.path() / "tables" / "default", geometry, {});
    const auto damaged = LoadFile(wal_path);
    TableCatalog catalog(config);
    auto table = catalog.Find("default");
    assert(table->ListFeedSlots().size() == 1U && table->ListFeedSlots()[0].position == start);
    const auto reopened_wal = LoadFile(wal_path);
    const auto catch_up = [&](const std::vector<std::pair<std::uint64_t, std::uint8_t>>& revisions) {
        FeedOptions options;
        options.progress_interval = std::chrono::hours(1);
        auto watch = SlotWatch::Create(table, "consumer", options); watch->Activate();
        for (const auto& [revision, value] : revisions) {
            watch->WorkStep();
            auto output = watch->Take(SIZE_MAX);
            assert(output && !output->close);
            if (!output->revision) { // Initial schema precedes the first change.
                watch->Consumed(output->bytes->size());
                output = watch->Take(SIZE_MAX);
            }
            assert(output && !output->close && output->revision == revision);
            assert(output->bytes->starts_with(">10\r\n$6\r\nchange\r\n"));
            std::string after = "*1\r\n$4\r\n";
            after.push_back(static_cast<char>(value)); after.append(3U, '\0'); after += "\r\n";
            after += "_\r\n_\r\n*0\r\n"; // Reserved tag, transaction id and chunk-column changes.
            assert(output->bytes->ends_with(after));
            watch->Sent(revision); watch->Consumed(output->bytes->size());
        }
        watch->WorkStep();
        assert(!watch->Take(SIZE_MAX)); // Every recoverable change was delivered exactly once.
        watch->Cancel(); watch->WorkStep();
    };
    std::vector<std::pair<std::uint64_t, std::uint8_t>> revisions{{ReadLe64(reopened_wal, kWalHeaderSize + 4U), 11U}};
    {
        auto lease = table->Acquire();
        const auto features = lease->store().features();
        assert(((features.incompat & kFeatureSharedDurabilityLog) != 0U) == shared_log);
        if (shared_log) {
            // The child damaged the native WAL after acknowledging both writes.
            // Shared redo restores the second frame before cold catch-up opens it.
            assert(reopened_wal.size() == damaged.size() && reopened_wal != damaged);
            std::ifstream wal(wal_path, std::ios::binary);
            const auto info = InspectWalStream(wal, reopened_wal.size(), geometry, {}, start.epoch, features);
            assert(info.first == revisions.front().first && info.last > info.first);
            revisions.emplace_back(info.last, 22U);
        }
    }
    // Native recovery has no second copy of the damaged tail. Catch-up
    // checks the recoverable prefix even before the first chunk load/write.
    catch_up(revisions);
    assert(LoadFile(wal_path) == reopened_wal);
    std::uint64_t next;
    {
        auto lease = table->Acquire();
        assert(txn_test::CounterOf(lease->store().ReadChunkState(0, 0)) == revisions.back().second);
        lease->store().SetBlockBits(0, 0, feed_test::Bits(33U));
        next = lease->store().GetChunkVersion(0, 0);
    }
    FeedSlotTestAccess::Sync(*table);
    revisions.emplace_back(next, 33U);
    catch_up(revisions);
    assert(table->ListFeedSlots().size() == 1U && !table->ListFeedSlots()[0].lost);
}
} // namespace
int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--trim-race") {
        RecoveryTrimKeepsCapturedPrefix(std::filesystem::absolute(argv[0]).string()); return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--crash-cold") return CrashCold(argv[2]);
    if (argc == 2 && std::string_view(argv[1]) == "--lazy-prefix") {
        const auto executable = std::filesystem::absolute(argv[0]).string();
        OpenAndColdCatchUp(executable, false); OpenAndColdCatchUp(executable, true);
        LoadWinsCatchUp(executable, false); LoadWinsCatchUp(executable, true);
        SeedRetirementAndDirectoryRace(); RecoveryTrimKeepsCapturedPrefix(executable); return 0;
    }
    if (argc == 5 && std::string_view(argv[1]) == "--crash-tail")
        return CrashTail(argv[2], ParseDurabilityMode(argv[3]), std::string_view(argv[4]) == "header");
    if (argc == 2 && std::string_view(argv[1]) == "--seed-crash-tails") { IndexSeedCrashTails(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--seed-damage") { IndexSeedDamageFailsClosed(); return 0; }
    if (argc == 2 && std::string_view(argv[1]) == "--restart-payload") {
        RestartWriteAndCatchUp(std::filesystem::absolute(argv[0]).string(), DurabilityMode::kRelaxed, false); return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--restart-header") {
        RestartWriteAndCatchUp(std::filesystem::absolute(argv[0]).string(), DurabilityMode::kRelaxed, true); return 0;
    }
    assert(argc == 1);
    MutableTailIsNeverRead(); RenameAndReusedPartialLive(false); RenameAndReusedPartialLive(true);
    RolloverBetweenDescriptorCheckAndOpen(); CurrentOriginalBase(); TransactionAcrossPrefixes(); EarlierFramesYieldAndResume();
    ContinuationSharesCreditAndReleasesPin(); ContinuationSurvivesQuietPass(); ContinuationResumesSealedGeneration();
    LivePrefixesReplayWithoutArchiveLookups(); CompareVarsOnlyForRetainedRows(); CompletedPrefixDamageIsTerminal();
    IndexPublicationAndWatermark(); IndexTransactionRollback(); IndexRetireAndNewSegment();
    ColdSeedStreamsMeasuredWal(); IndexSeedAndVariableHeaders();
    IndexSeedCrashTails(); IndexSeedDamageFailsClosed(); IndexSeedUsesImageState();
    const auto executable = std::filesystem::absolute(argv[0]).string();
    for (const bool header : {false, true}) {
        RestartWriteAndCatchUp(executable, DurabilityMode::kRelaxed, header);
        RestartWriteAndCatchUp(executable, DurabilityMode::kFsyncWal, header);
        RestartWriteAndCatchUp(executable, DurabilityMode::kFsyncWal, header, /*shared_log=*/true);
    }
    OpenAndColdCatchUp(executable, false); OpenAndColdCatchUp(executable, true);
    LoadWinsCatchUp(executable, false); LoadWinsCatchUp(executable, true);
    SeedRetirementAndDirectoryRace(); RecoveryTrimKeepsCapturedPrefix(executable);
    std::cout << "13 completed-prefix reader + 8 index groups + 6 crash recovery scenarios + 6 lazy index groups passed\n";
}
