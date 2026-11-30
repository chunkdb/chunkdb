#include <cassert>
#include <bit>
#include <functional>
#include <fstream>
#include <limits>
#include <sstream>
#include <string_view>

#include "chunkdb/file_layout.hpp"
#include "chunkdb/crc32.hpp"
#include "archive_base_format.hpp"
#include "chunk_file_header.hpp"
#include "populated_index_format.hpp"
#include "feed_archive.hpp"
#include "feed_protocol.hpp"
#include "feature_flags.hpp"
#include "test_utils.hpp"
#include "shared_file_input.hpp"

#ifndef _WIN32
#include <sys/stat.h>
#endif
#include "txn_history.hpp"
#include "wal_writer.hpp"

namespace {
using namespace chunkdb;

void Save(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream file(path, std::ios::binary);
    file.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    assert(file.good());
}

void Reject(const std::function<void()>& action, std::string_view reason = {}) {
    bool rejected = false;
    try { action(); }
    catch (const std::exception& error) {
        rejected = reason.empty() || std::string_view(error.what()).find(reason) != std::string_view::npos;
    }
    assert(rejected);
}

struct Fixture {
    test::ScopedTempDir directory{"chunkdb-feed-archive-reader"};
    Geometry geometry{{2U, 2U, 2U, 1U, 8U}};
    StoreId epoch{};
    Fixture() {
        epoch[0] = 7U;
        std::ofstream output(directory.path() / "chunkdb.index", std::ios::binary);
        WriteIndexInventory(output, {.table_id = epoch, .dims = geometry.dims()}, {});
        assert(output.good());
    }
    std::filesystem::path Archive(ChunkCoord coord, std::uint64_t first, std::uint64_t last) const {
        return directory.path() / ".chunkdb.feed" / ("C_" + std::to_string(coord.x) + "_" + std::to_string(coord.y) +
            "." + std::to_string(first) + "-" + std::to_string(last) + ".wal");
    }
    std::filesystem::path Base(ChunkCoord coord, std::uint64_t first) const {
        return directory.path() / ".chunkdb.feed" / ("C_" + std::to_string(coord.x) + "_" + std::to_string(coord.y) +
            "." + std::to_string(first) + ".chk");
    }
    void NeverWritten(ChunkCoord coord = {}, std::uint64_t first = 2U) const {
        Save(directory.path() / ".chunkdb.feed" / ArchiveBaseFileName(coord, geometry.dims(), first),
            SerializeArchiveBaseDescriptor({.dims = geometry.dims(), .kind = ArchiveBaseKind::kNeverWritten,
                .epoch = epoch, .coord = coord, .first = first, .base_schema = 1U}, kVarMaxChunkBytesLimit));
    }
    void ImageBase(ChunkCoord coord, std::uint64_t first, std::uint64_t revision) const {
        const auto current = ChunkDataPath(directory.path(), geometry, coord);
        std::filesystem::create_directories(Base(coord, first).parent_path());
        std::filesystem::create_hard_link(current, Base(coord, first));
        const auto bytes = LoadFile(current);
        Save(directory.path() / ".chunkdb.feed" / ArchiveBaseFileName(coord, geometry.dims(), first),
            SerializeArchiveBaseDescriptor({.dims = geometry.dims(), .kind = ArchiveBaseKind::kImage,
                .epoch = epoch, .coord = coord, .first = first, .base_revision = revision,
                .base_time_ms = revision * 10U, .base_schema = 1U, .image_length = bytes.size(),
                .image_sha256 = crypto::Sha256Of(bytes)}, kVarMaxChunkBytesLimit));
    }
    FeedArchiveReader Reader(std::uint64_t from, std::uint64_t through, std::shared_ptr<void> pin = {}) {
        return FeedArchiveAccess::Create(directory.path(), geometry, epoch, {epoch, from}, through,
            std::move(pin), {.incompat = kFeatureChunkModel});
    }
    std::vector<std::uint8_t> Frame(std::uint64_t revision, std::uint8_t value, bool present = true) const {
        std::vector<std::uint8_t> bytes;
        std::vector<std::uint8_t> state{value, 0U, static_cast<std::uint8_t>(present ? 1U : 0U)};
        WalFrameBuilder frame(&bytes, 1U);
        frame.AppendSpan(0U, state.data(), state.size());
        (void)frame.Finish(revision, revision * 10U);
        return bytes;
    }
    std::vector<std::uint8_t> Wal(ChunkCoord coord, const std::vector<std::vector<std::uint8_t>>& frames) const {
        auto result = BuildWalHeader(coord, epoch, {.incompat = kFeatureChunkModel});
        for (const auto& frame : frames) result.insert(result.end(), frame.begin(), frame.end());
        return result;
    }
    void Image(const std::filesystem::path& path, ChunkCoord coord, std::uint64_t revision, std::uint8_t value) const {
        Save(path, SerializeChunkImage(geometry, coord, {value, 0U}, {1U}, CheckpointCompression::kNone,
            revision, revision * 10U, epoch));
    }
};

void Equal(const std::optional<std::vector<ColumnValue>>& values, std::optional<std::uint8_t> value) {
    assert(values.has_value() == value.has_value());
    if (!value) return;
    const Geometry shape({2U, 2U, 2U, 1U, 8U});
    const auto expected = DecodeBlockColumns(shape.layout(), std::vector<std::uint8_t>{*value, 0U}, {}, 0U);
    assert(SameFeedValues(*values, expected));
}

void MergeAndDurability() {
    Fixture fixture;
    fixture.NeverWritten(); fixture.NeverWritten({1, 0}, 3U);
    Save(fixture.Archive({0, 0}, 2U, 4U), fixture.Wal({0, 0}, {fixture.Frame(2U, 8U), fixture.Frame(4U, 9U)}));
    Save(ChunkWalPath(fixture.directory.path(), fixture.geometry, {1, 0}),
        fixture.Wal({1, 0}, {fixture.Frame(3U, 10U), fixture.Frame(4U, 11U), fixture.Frame(5U, 12U)}));
    auto reader = fixture.Reader(0U, 4U);
    auto entry = reader.Next();
    assert(entry && entry->position.revision == 2U && entry->blocks.size() == 1U);
    Equal(entry->blocks[0].before, std::nullopt);
    Equal(entry->blocks[0].after, 8U);
    entry = reader.Next();
    assert(entry && entry->position.revision == 3U && entry->blocks.size() == 1U);
    entry = reader.Next();
    assert(entry && entry->position.revision == 4U && entry->blocks.size() == 2U);
    for (const auto& block : entry->blocks) {
        Equal(block.before, block.chunk.x == 0 ? 8U : 10U);
        Equal(block.after, block.chunk.x == 0 ? 9U : 11U);
    }
    assert(!reader.Next() && reader.position().revision == 4U);
    auto resumed = fixture.Reader(3U, 4U);
    entry = resumed.Next();
    assert(entry && entry->position.revision == 4U && entry->blocks.size() == 2U && !resumed.Next());
}

void LinkedBaseAndRollover() {
    Fixture fixture;
    const ChunkCoord coord{0, 0};
    const auto live = ChunkWalPath(fixture.directory.path(), fixture.geometry, coord);
    const auto current = ChunkDataPath(fixture.directory.path(), fixture.geometry, coord);
    fixture.Image(current, coord, 1U, 7U);
    fixture.ImageBase(coord, 2U, 1U);
    Save(live, fixture.Wal(coord, {fixture.Frame(2U, 8U), fixture.Frame(3U, 9U, false)}));
    auto pin = std::make_shared<int>(42);
    std::weak_ptr<int> weak = pin;
    {
        auto reader = fixture.Reader(1U, 3U, pin);
        pin.reset();
        assert(!weak.expired());
        // The original base is already pinned before capture; a checkpoint
        // publishes a new current image before renaming the WAL.
        std::filesystem::create_directories(fixture.Base(coord, 2U).parent_path());
        assert(std::filesystem::equivalent(current, fixture.Base(coord, 2U)));
        std::filesystem::remove(current);
        fixture.Image(current, coord, 3U, 99U);
        auto entry = reader.Next();
        Equal(entry->blocks[0].before, 7U);
        Equal(entry->blocks[0].after, 8U);
        std::filesystem::rename(live, fixture.Archive(coord, 2U, 3U));
        // The live name may immediately be reused by a later WAL.
        Save(live, fixture.Wal(coord, {fixture.Frame(4U, 100U)}));
        entry = reader.Next();
        assert(entry && entry->position.revision == 3U);
        Equal(entry->blocks[0].before, 8U);
        Equal(entry->blocks[0].after, std::nullopt);
        assert(!reader.Next());
    }
    assert(weak.expired());

    Fixture absent;
    absent.NeverWritten();
    Save(ChunkWalPath(absent.directory.path(), absent.geometry, coord), absent.Wal(coord, {absent.Frame(2U, 8U)}));
    absent.Image(ChunkDataPath(absent.directory.path(), absent.geometry, coord), coord, 2U, 8U);
    auto reader = absent.Reader(0U, 2U);
    auto entry = reader.Next();
    Equal(entry->blocks[0].before, std::nullopt);
    Equal(entry->blocks[0].after, 8U);
}

void PartialAndBoundaries() {
    Fixture fixture;
    fixture.NeverWritten();
    const ChunkCoord coord{0, 0};
    const auto live = ChunkWalPath(fixture.directory.path(), fixture.geometry, coord);
    const auto first = fixture.Frame(2U, 8U);
    const auto second = fixture.Frame(3U, 9U);
    auto partial = second;
    partial.pop_back();
    Save(live, fixture.Wal(coord, {first, partial}));
    const auto before = LoadFile(live);
    auto reader = fixture.Reader(0U, 3U);
    assert(reader.Next()->position.revision == 2U && !reader.Next());
    assert(LoadFile(live) == before);
    Save(live, fixture.Wal(coord, {first, second}));
    const auto boundary = kWalHeaderSize + first.size();
    Save(TxnIntentPath(fixture.directory.path(), 3U), SerializeTxnIntent(
        {TxnIntentState::kRollback, 3U, {{coord, boundary}}}, fixture.geometry.dims(), fixture.epoch));
    auto rollback = fixture.Reader(0U, 3U);
    assert(rollback.Next()->position.revision == 2U && !rollback.Next());
    assert(LoadFile(live) == fixture.Wal(coord, {first, second}));
    Save(TxnIntentPath(fixture.directory.path(), 3U), SerializeTxnIntent(
        {TxnIntentState::kRollback, 3U, {{coord, boundary + 1U}}}, fixture.geometry.dims(), fixture.epoch));
    Reject([&] { (void)fixture.Reader(0U, 2U); }, "rollback WAL boundary ends inside a frame header");
    Save(TxnIntentPath(fixture.directory.path(), 3U), SerializeTxnIntent(
        {TxnIntentState::kCommitted, 3U, {{coord, boundary}}}, fixture.geometry.dims(), fixture.epoch));
    auto committed = fixture.Reader(0U, 3U);
    assert(committed.Next()->position.revision == 2U && committed.Next()->position.revision == 3U && !committed.Next());
    Save(TxnIntentPath(fixture.directory.path(), 3U), SerializeTxnIntent(
        {TxnIntentState::kRollback, 3U, {{coord, 0U}}}, fixture.geometry.dims(), fixture.epoch));
    auto zero = fixture.Reader(0U, 3U);
    assert(!zero.Next());
    Save(TxnIntentPath(fixture.directory.path(), 3U), SerializeTxnIntent(
        {TxnIntentState::kRollback, 3U, {{coord, 999999U}}}, fixture.geometry.dims(), fixture.epoch));
    Reject([&] { (void)fixture.Reader(0U, 3U); });
}

void ConditionalBoundaries() {
    Fixture fixture;
    fixture.NeverWritten();
    const ChunkCoord coord{0, 0};
    const auto live = ChunkWalPath(fixture.directory.path(), fixture.geometry, coord);
    const auto a = fixture.Frame(2U, 8U), b = fixture.Frame(3U, 9U);
    Save(live, fixture.Wal(coord, {a, b}));
    const auto intent = ConditionalIntentPath(fixture.directory.path(), fixture.geometry, coord);
    const auto save_intent = [&](bool committed, std::uint64_t boundary) {
        std::vector<std::uint8_t> bytes{'C', 'K', 'R', static_cast<std::uint8_t>(committed ? 'C' : 'B')};
        WriteLe64(bytes, boundary);
        WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
        Save(intent, bytes);
    };
    save_intent(false, kWalHeaderSize + a.size());
    auto rollback = fixture.Reader(0U, 3U);
    assert(rollback.Next()->position.revision == 2U && !rollback.Next());
    Save(TxnIntentPath(fixture.directory.path(), 4U), SerializeTxnIntent(
        {TxnIntentState::kRollback, 4U, {{coord, 0U}}}, fixture.geometry.dims(), fixture.epoch));
    Reject([&] { (void)fixture.Reader(0U, 3U); }, "conflicting pending rollback boundaries");
    Save(TxnIntentPath(fixture.directory.path(), 4U), SerializeTxnIntent(
        {TxnIntentState::kRollback, 4U, {{coord, kWalHeaderSize + a.size()}}}, fixture.geometry.dims(), fixture.epoch));
    auto agrees = fixture.Reader(0U, 3U);
    assert(agrees.Next()->position.revision == 2U && !agrees.Next());
    std::filesystem::remove(TxnIntentPath(fixture.directory.path(), 4U));
    save_intent(false, kWalHeaderSize + a.size() + 1U);
    Reject([&] { (void)fixture.Reader(0U, 2U); }, "rollback WAL boundary ends inside a frame header");
    assert(LoadFile(live) == fixture.Wal(coord, {a, b}));
    save_intent(true, kWalHeaderSize + a.size());
    auto committed = fixture.Reader(0U, 3U);
    assert(committed.Next()->position.revision == 2U && committed.Next()->position.revision == 3U && !committed.Next());
    save_intent(false, 1U);
    std::filesystem::remove(live);
    Reject([&] { (void)fixture.Reader(0U, 3U); });
    save_intent(false, 0U);
    auto missing_zero = fixture.Reader(0U, 3U);
    assert(!missing_zero.Next());
}

void OversizedConditionalIntentRefusesCatchUp() {
    Fixture fixture;
    const auto path = ConditionalIntentPath(fixture.directory.path(), fixture.geometry, {});
    std::vector<std::uint8_t> bytes{'C', 'K', 'R', 'C'};
    WriteLe64(bytes, 0U);
    WriteLe32(bytes, Crc32(bytes));
    bytes.push_back(0U);
    Save(path, bytes);
    std::string failure;
    try { (void)fixture.Reader(0U, 0U); }
    catch (const std::runtime_error& error) { failure = error.what(); }
    assert(failure.starts_with("invalid conditional rollback intent length"));
    assert(LoadFile(path) == bytes);
}

void NoncanonicalConditionalIntentRefusesCatchUp() {
    Fixture fixture;
    const ChunkCoord coord{0, 0};
    const auto live = ChunkWalPath(fixture.directory.path(), fixture.geometry, coord);
    const auto wal = fixture.Wal(coord, {fixture.Frame(2U, 8U)});
    Save(live, wal);
    fixture.NeverWritten();

    const auto canonical = ConditionalIntentPath(fixture.directory.path(), fixture.geometry, coord);
    const auto invalid = canonical.parent_path() / "L_0_0__C_00_0.wal.rollback";
    for (const char state : {'B', 'C'}) {
        std::vector<std::uint8_t> bytes{'C', 'K', 'R', static_cast<std::uint8_t>(state)};
        WriteLe64(bytes, 0U);
        WriteLe32(bytes, Crc32(bytes));
        Save(invalid, bytes);
        std::string failure;
        try { (void)fixture.Reader(0U, 2U); }
        catch (const std::runtime_error& error) { failure = error.what(); }
        assert(failure.starts_with("invalid conditional intent name"));
        assert(LoadFile(invalid) == bytes && LoadFile(live) == wal);
    }
}

void UserCollectionAndCoordinates() {
    Fixture fixture;
    const FeatureFlags features{.incompat = kFeatureFeedSlots | kFeatureChunkModel};
    const ChunkCoord coord{std::numeric_limits<std::int64_t>::max(), std::numeric_limits<std::int64_t>::min()};
    fixture.NeverWritten(coord);
    auto make = [&](std::uint64_t revision, bool present, bool gc, std::optional<std::string_view> user) {
        std::vector<std::uint8_t> bytes;
        WalFrameBuilder frame(&bytes, 1U, {}, user, gc);
        const std::vector<std::uint8_t> payload{static_cast<std::uint8_t>(present ? 8U : 0U), 0U};
        const std::uint8_t presence = present ? 1U : 0U;
        frame.AppendSpan(0U, payload.data(), payload.size());
        frame.AppendSpan(2U, &presence, 1U);
        (void)frame.Finish(revision, revision * 10U);
        return bytes;
    };
    auto wal = BuildWalHeader(coord, fixture.epoch, features);
    for (const auto& frame : {make(2U, true, false, "alice"), make(3U, false, false, "bob"),
                            make(4U, false, true, std::nullopt), make(5U, true, false, std::nullopt)})
        wal.insert(wal.end(), frame.begin(), frame.end());
    Save(fixture.Archive(coord, 2U, 5U), wal);
    auto reader = FeedArchiveAccess::Create(fixture.directory.path(), fixture.geometry, fixture.epoch,
        {fixture.epoch, 0U}, 5U, {}, features);
    const auto a = reader.Next();
    assert(a->user == "alice" && a->position.revision == 2U && !a->blocks[0].x &&
        a->blocks[0].y == std::numeric_limits<std::int64_t>::min());
    const auto b = reader.Next();
    assert(b->user == "bob" && b->position.revision == 3U);
    const auto c = reader.Next();
    assert(!c->user && c->position.revision == 5U && !c->blocks[0].before);
    assert(!reader.Next());

    Fixture invalid;
    invalid.NeverWritten(coord);
    auto damaged = BuildWalHeader(coord, invalid.epoch, features);
    for (const auto& frame : {make(2U, true, false, "alice"), make(3U, false, true, std::nullopt)})
        damaged.insert(damaged.end(), frame.begin(), frame.end());
    Save(invalid.Archive(coord, 2U, 3U), damaged);
    auto damaged_reader = FeedArchiveAccess::Create(invalid.directory.path(), invalid.geometry, invalid.epoch,
        {invalid.epoch, 0U}, 3U, {}, features);
    assert(damaged_reader.Next()->position.revision == 2U);
    Reject([&] { (void)damaged_reader.Next(); });
}

void HistoricLayout() {
    Fixture fixture;
    fixture.NeverWritten();
    const auto old = SingleBitsColumnSchema(8U);
    const auto changed = ChangeColumnType(old, "bits", {ColumnKind::kBits, 16U}, Conversion::kExact);
    fixture.geometry = Geometry({2U, 2U, 2U, 1U, 16U}, changed);
    auto frames = std::vector<std::vector<std::uint8_t>>{fixture.Frame(2U, 8U)};
    std::vector<std::uint8_t> next;
    WalFrameBuilder frame(&next, 2U);
    const std::vector<std::uint8_t> state{9U, 0U, 0U, 0U, 1U};
    frame.AppendSpan(0U, state.data(), state.size());
    (void)frame.Finish(3U, 30U);
    frames.push_back(next);
    Save(fixture.Archive({0, 0}, 2U, 3U), fixture.Wal({0, 0}, frames));
    auto reader = fixture.Reader(0U, 3U);
    const auto a = reader.Next();
    assert(a->schema_version == 1U);
    Equal(a->blocks[0].after, 8U);
    const auto b = reader.Next();
    assert(b->schema_version == 2U && b->blocks.size() == 1U);
    assert(std::get<BitsValue>(b->blocks[0].before->at(0)).digits.size() == 16U);
    assert(std::get<BitsValue>(b->blocks[0].after->at(0)).digits.size() == 16U);
    assert(!reader.Next());
}

void TypedValuesAndBitEquality() {
    Fixture fixture;
    fixture.NeverWritten();
    TableSchema schema{.version = 1U, .next_column_id = 5U,
        .columns = {{.id = 1U, .name = "small", .type = {ColumnKind::kUnsigned, 3U}, .nullable = true, .default_value = {}},
                    {.id = 2U, .name = "float", .type = {ColumnKind::kFloat32, 32U}, .default_value = {}},
                    {.id = 3U, .name = "text", .type = {ColumnKind::kText, 16U}, .nullable = true, .default_value = {}},
                    {.id = 4U, .name = "bytes", .type = {ColumnKind::kBytes, 16U}, .default_value = {}}}};
    fixture.geometry = Geometry({2U, 2U, 2U, 1U, 35U}, schema);
    const auto& layout = fixture.geometry.layout();
    const auto nan = std::bit_cast<float>(std::uint32_t{0x7fc00001U});
    const auto state = [&](std::uint64_t small, float value, std::string_view text) {
        ChunkState result;
        result.payload.assign(layout.payload_bytes(), 0U);
        result.presence_bitmap = {3U};
        for (const auto& fixed : layout.fixed_columns()) {
            const auto& column = schema.columns[fixed.column];
            for (std::size_t b = 0U; b < 2U; ++b) {
                const ColumnValue v = fixed.column == 0U ? ColumnValue{b == 0U ? small : 7U} : ColumnValue{b == 0U ? value : nan};
                const auto encoded = EncodeColumnValue(column, v);
                WriteValueBits(result.payload.data(), fixed.values * 8U + b * fixed.width, encoded.data(), fixed.width);
                if (fixed.validity != ChunkLayout::kNoValidity) result.payload[fixed.validity] |= static_cast<std::uint8_t>(1U << b);
            }
        }
        const std::vector<std::uint8_t> text_bytes(text.begin(), text.end()), bytes{0U, 0xffU, 0x80U};
        result.vars.Assign({3U, 0U}, text_bytes);
        result.vars.Assign({4U, 0U}, bytes);
        return result;
    };
    const auto a = state(1U, 0.0F, "hello"), b = state(2U, -0.0F, "world");
    const auto frame = [&](std::uint64_t revision, const ChunkState& value) {
        std::vector<std::uint8_t> bytes;
        auto packed = value.payload;
        packed.insert(packed.end(), value.presence_bitmap.begin(), value.presence_bitmap.end());
        WalFrameBuilder builder(&bytes, 1U);
        builder.AppendSpan(0U, packed.data(), packed.size());
        builder.AppendVarReplace(value.vars);
        (void)builder.Finish(revision, revision * 10U);
        return bytes;
    };
    Save(fixture.Archive({0, 0}, 2U, 3U), fixture.Wal({0, 0}, {frame(2U, a), frame(3U, b)}));
    auto reader = fixture.Reader(0U, 3U);
    const auto inserted = reader.Next();
    assert(inserted->blocks.size() == 2U);
    const auto changed = reader.Next();
    // Bit-packed neighbouring rows and unchanged NaN bits do not cause an
    // extra row; +0 to -0 must remain an observable change.
    assert(changed->blocks.size() == 1U && changed->blocks[0].local_x == 0U);
    assert(SameFeedValues(*changed->blocks[0].before, DecodeBlockColumns(layout, a.payload, a.vars, 0U)));
    assert(SameFeedValues(*changed->blocks[0].after, DecodeBlockColumns(layout, b.payload, b.vars, 0U)));
    assert(std::bit_cast<std::uint32_t>(std::get<float>(changed->blocks[0].after->at(1U))) == 0x80000000U);
    assert(!reader.Next());
}

void DamageAndEpoch() {
    Fixture fixture;
    fixture.NeverWritten();
    auto wrong = fixture.epoch;
    wrong[0] ^= 1U;
    Reject([&] { (void)FeedArchiveAccess::Create(fixture.directory.path(), fixture.geometry, fixture.epoch, {wrong, 0U}, 1U, {}); });
    Reject([&] { (void)fixture.Reader(2U, 1U); });
    auto bad = fixture.Frame(2U, 8U);
    bad.back() ^= 1U;
    Save(fixture.Archive({0, 0}, 2U, 2U), fixture.Wal({0, 0}, {bad}));
    auto reader = fixture.Reader(0U, 2U);
    Reject([&] { (void)reader.Next(); });
}

void FailedTransactionCannotResumePartially() {
    Fixture fixture;
    fixture.NeverWritten(); fixture.NeverWritten({1, 0});
    auto a = fixture.Frame(2U, 8U), b = fixture.Frame(2U, 9U);
    b[12U] ^= 1U;  // A second chunk claiming the same transaction with another time.
    const auto checksum = Crc32(b.data() + kWalFrameMagicSize, kWalFrameFixedHeaderSize - kWalFrameMagicSize);
    for (std::size_t i = 0U; i < 4U; ++i)
        b[kWalFrameFixedHeaderSize + i] = static_cast<std::uint8_t>(checksum >> (i * 8U));
    Save(fixture.Archive({0, 0}, 2U, 2U), fixture.Wal({0, 0}, {a}));
    Save(fixture.Archive({1, 0}, 2U, 2U), fixture.Wal({1, 0}, {b}));
    auto reader = fixture.Reader(0U, 2U);
    Reject([&] { (void)reader.Next(); });
    assert(reader.position().revision == 0U);
    Reject([&] { (void)reader.Next(); });
    assert(reader.position().revision == 0U);
}

void DuplicateSegments() {
    Fixture fixture;
    fixture.NeverWritten();
    const ChunkCoord coord{0, 0};
    const auto archive = fixture.Archive(coord, 2U, 2U);
    const auto live = ChunkWalPath(fixture.directory.path(), fixture.geometry, coord);
    Save(archive, fixture.Wal(coord, {fixture.Frame(2U, 8U)}));
    std::filesystem::create_directories(live.parent_path());
    std::filesystem::create_hard_link(archive, live);
    auto alias = fixture.Reader(0U, 2U);
    assert(alias.Next()->blocks.size() == 1U && !alias.Next());
    std::filesystem::remove(live);
    Save(live, fixture.Wal(coord, {fixture.Frame(2U, 9U)}));
    Reject([&] { (void)fixture.Reader(0U, 2U); });
    std::filesystem::remove(live);
    Save(fixture.Archive(coord, 2U, 3U), fixture.Wal(coord, {fixture.Frame(2U, 8U), fixture.Frame(3U, 9U)}));
    Reject([&] { (void)fixture.Reader(0U, 3U); });
}

void ArchivedAliasCannotCrossRollbackCut() {
    Fixture fixture;
    fixture.NeverWritten();
    const ChunkCoord coord{0, 0};
    const auto archive = fixture.Archive(coord, 2U, 3U);
    const auto live = ChunkWalPath(fixture.directory.path(), fixture.geometry, coord);
    const auto first = fixture.Frame(2U, 8U), second = fixture.Frame(3U, 9U);
    const auto wal = fixture.Wal(coord, {first, second});
    Save(archive, wal);
    std::filesystem::create_directories(live.parent_path());
    std::filesystem::create_hard_link(archive, live);
    const auto intent = ConditionalIntentPath(fixture.directory.path(), fixture.geometry, coord);
    const auto cut = [&](std::uint64_t boundary) {
        std::vector<std::uint8_t> bytes{'C', 'K', 'R', 'B'};
        WriteLe64(bytes, boundary);
        WriteLe32(bytes, Crc32(bytes));
        Save(intent, bytes);
    };
    for (const auto boundary : {std::uint64_t{0U}, static_cast<std::uint64_t>(kWalHeaderSize + first.size())}) {
        cut(boundary);
        Reject([&] { (void)fixture.Reader(0U, 3U); }, "aliased archived WAL extends past its rollback cut");
        // Admission also checks aliases outside the requested replay interval.
        Reject([&] { (void)fixture.Reader(0U, 1U); }, "aliased archived WAL extends past its rollback cut");
        assert(LoadFile(live) == wal && LoadFile(archive) == wal);
    }
    cut(wal.size());
    auto reader = fixture.Reader(0U, 3U);
    assert(reader.Next()->position.revision == 2U && reader.Next()->position.revision == 3U && !reader.Next());
}

void ArchiveNamesRequireCanonicalRevisions() {
    Fixture fixture;
    fixture.NeverWritten();
    const ChunkCoord coord{0, 0};
    const auto archive = fixture.Archive(coord, 2U, 2U);
    const auto padded = archive.parent_path() / "C_0_0.02-02.wal";
    const auto wal = fixture.Wal(coord, {fixture.Frame(2U, 8U)});
    Save(padded, wal);
    Reject([&] { (void)fixture.Reader(0U, 2U); }, "invalid feed archive WAL name");
    std::filesystem::rename(padded, archive);
    Save(archive.parent_path() / "notes.1-2.wal", {});
    auto reader = fixture.Reader(0U, 2U);
    assert(reader.Next()->position.revision == 2U && !reader.Next());
}

void ArchivesOpenOnlyWhenReached() {
    Fixture fixture;
    fixture.NeverWritten(); fixture.NeverWritten({1, 0}, 3U);
    Save(fixture.Archive({0, 0}, 2U, 2U), fixture.Wal({0, 0}, {fixture.Frame(2U, 8U)}));
    auto later = fixture.Wal({1, 0}, {fixture.Frame(3U, 9U)});
    later[0U] ^= 1U;
    Save(fixture.Archive({1, 0}, 3U, 3U), later);
    auto reader = fixture.Reader(0U, 3U);
    assert(reader.Next()->position.revision == 2U);
    Reject([&] { (void)reader.Next(); });
    assert(reader.position().revision == 2U);
}

void ArchiveReplayKeepsAdmittedGeneration() {
    Fixture fixture;
    fixture.NeverWritten();
    const auto archive = fixture.Archive({}, 2U, 3U);
    Save(archive, fixture.Wal({}, {fixture.Frame(2U, 8U), fixture.Frame(3U, 9U)}));
    auto reader = fixture.Reader(0U, 3U);
    assert(reader.Next()->position.revision == 2U);
    std::filesystem::rename(archive, fixture.directory.path() / "previous.wal");
    Save(archive, fixture.Wal({}, {fixture.Frame(2U, 8U), fixture.Frame(3U, 99U)}));
    const auto next = reader.Next();
    assert(next && next->position.revision == 3U);
    Equal(next->blocks[0].after, 9U);
    assert(!reader.Next());
}

void CapturedLiveCursorIgnoresFutureSchemaImage() {
    for (const bool already_published : {false, true}) for (const bool archived : {false, true}) {
        Fixture fixture;
        fixture.NeverWritten();
        const ChunkCoord coord{0, 0};
        const auto live = ChunkWalPath(fixture.directory.path(), fixture.geometry, coord);
        Save(live, fixture.Wal(coord, {fixture.Frame(2U, 8U)}));
        if (already_published)
            fixture.Image(ChunkDataPath(fixture.directory.path(), fixture.geometry, coord), coord, 2U, 8U);
        auto reader = fixture.Reader(0U, 2U);  // No original image existed.
        auto schema = RenameColumn(SingleBitsColumnSchema(8U), "bits", "renamed");
        const Geometry later({2U, 2U, 2U, 1U, 8U}, schema);
        // ALTER/checkpoint can publish a current image newer than the reader's
        // captured geometry, both before and after moving this WAL to an archive.
        Save(ChunkDataPath(fixture.directory.path(), fixture.geometry, coord),
            SerializeChunkImage(later, coord, {8U, 0U}, {1U}, CheckpointCompression::kNone, 2U, 20U, fixture.epoch));
        if (archived) {
            std::filesystem::create_directories(fixture.Archive(coord, 2U, 2U).parent_path());
            std::filesystem::rename(live, fixture.Archive(coord, 2U, 2U));
        }
        const auto entry = reader.Next();
        assert(entry && entry->schema_version == 1U && entry->position.revision == 2U);
        Equal(entry->blocks[0].before, std::nullopt);
        Equal(entry->blocks[0].after, 8U);
        assert(!reader.Next());
    }
}

void LiveBaseClassificationValidatesHeader() {
    Fixture fixture;
    const ChunkCoord coord{0, 0};
    Save(ChunkWalPath(fixture.directory.path(), fixture.geometry, coord), fixture.Wal(coord, {fixture.Frame(2U, 8U)}));
    const auto image = ChunkDataPath(fixture.directory.path(), fixture.geometry, coord);
    fixture.Image(image, coord, 1U, 7U);
    auto bytes = LoadFile(image);
    bytes[ChunkImageHeaderBytes(fixture.geometry.dims(), ReadLe16(bytes, 10U)) - 1U] ^= 1U;
    Save(image, bytes);
    fixture.ImageBase(coord, 2U, 1U); // Valid outer SHA leaves the bad header CRC as the admission guard.
    Reject([&] { (void)fixture.Reader(0U, 2U); });
}
void WholeFileAdmission() {
    test::ScopedTempDir directory("chunkdb-whole-file");
    const auto path = directory.path() / "file";
    assert(!ReadOptionalRegularFile(path, 4U, "test file"));
    const std::vector<std::uint8_t> expected{1U, 2U, 3U, 4U};
    Save(path, expected);
    assert(ReadOptionalRegularFile(path, 4U, "test file") == expected);
    Reject([&] { (void)ReadOptionalRegularFile(path, 3U, "test file"); });
    SharedFileHandle input(path);
    const auto size = input.Size();
    Reject([&] { (void)ReadMeasuredFile(input, size + 1U, path); });
    Reject([&] { (void)ReadMeasuredFile(input, size - 1U, path); });
    assert(ReadMeasuredFile(input, size, path) == expected);

#ifndef _WIN32
    assert(input.ReadAt(2U, 2U) == (std::vector<std::uint8_t>{3U, 4U}));
    std::uint8_t first{};
    assert(input.Read({&first, 1U}) == 1U && first == 1U); // pread leaves the offset alone.
#endif
    {
        std::ofstream append(path, std::ios::binary | std::ios::app);
        append.put('\0');
        append.close();
        assert(append.good());
    }
    Reject([&] { (void)ReadMeasuredFile(input, size, path); });
#ifndef _WIN32
    const auto link = directory.path() / "link";
    std::filesystem::create_symlink(path, link);
    Reject([&] { SharedFileInput linked(link); });
    Reject([&] { (void)LoadFile(link); });
    std::filesystem::remove(path);
    Reject([&] { (void)ReadOptionalRegularFile(link, 4U, "dangling link"); });
    assert(::mkfifo(path.c_str(), 0600) == 0);
    Reject([&] { SharedFileInput fifo(path); });
#endif
}
}  // namespace

// A checksum-valid GROUP frame, admitted by explicit test flags, is refused
// when the archive reader inspects it, before its base is loaded or applied.
void GroupFrameRefusedAtArchiveAdmission() {
    Fixture fixture;
    const FeatureFlags groups{.incompat = kFeatureChunkModel | kFeatureCommitGroups};
    fixture.NeverWritten();
    std::vector<std::uint8_t> grouped;
    WalFrameBuilder frame(&grouped, 1U, {}, {}, false, WalGroupRef{.id = {1U}, .member_count = 2U, .member_ordinal = 0U});
    const std::vector<std::uint8_t> state{8U, 0U, 1U};
    frame.AppendSpan(0U, state.data(), state.size());
    (void)frame.Finish(2U, 20U);
    auto wal = BuildWalHeader({0, 0}, fixture.epoch, groups);
    wal.insert(wal.end(), grouped.begin(), grouped.end());
    Save(fixture.Archive({0, 0}, 2U, 2U), wal);
    auto reader = FeedArchiveAccess::Create(fixture.directory.path(), fixture.geometry, fixture.epoch,
        {fixture.epoch, 0U}, 2U, {}, groups);
    std::string error;
    try { (void)reader.Next(); } catch (const std::runtime_error& refused) { error = refused.what(); }
    assert(error == "WAL group frame requires directory admission");
}

int main() {
    MergeAndDurability();
    LinkedBaseAndRollover();
    PartialAndBoundaries();
    ConditionalBoundaries();
    OversizedConditionalIntentRefusesCatchUp();
    NoncanonicalConditionalIntentRefusesCatchUp();
    UserCollectionAndCoordinates();
    HistoricLayout();
    TypedValuesAndBitEquality();
    DamageAndEpoch();
    FailedTransactionCannotResumePartially();
    DuplicateSegments();
    ArchivedAliasCannotCrossRollbackCut();
    ArchiveNamesRequireCanonicalRevisions();
    ArchivesOpenOnlyWhenReached();
    CapturedLiveCursorIgnoresFutureSchemaImage();
    LiveBaseClassificationValidatesHeader();
    GroupFrameRefusedAtArchiveAdmission();
    ArchiveReplayKeepsAdmittedGeneration();
    WholeFileAdmission();
}
