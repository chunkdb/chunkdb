#include "feed_archive.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <queue>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <utility>

#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunk_vars_storage.hpp"
#include "feed_protocol.hpp"
#include "feed_prefix.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slot_records.hpp"
#include "feature_flags.hpp"
#include "shared_file_input.hpp"
#include "snapshot_generation.hpp"
#include "txn_history.hpp"
#include "txn_intent_format.hpp"
#include "wal_replay.hpp"
#include "typed_chunk_form.hpp"
#include "chunk_coordinate_index.hpp"

namespace chunkdb {
namespace {

std::vector<std::uint8_t> ReadFeedBaseImage(SharedFileHandle& file, const std::filesystem::path& path,
    const Geometry& geometry, ChunkCoord coord,
    const StoreId& epoch, FeatureFlags features) {
    const auto size = file.Size();
    const auto prefix = file.ReadAt(0U, 12U);
    if (prefix.size() != 12U || ReadLe16(prefix, 10U) > kImageMaxSections)
        throw std::runtime_error("feed image directory is truncated or oversized");
    const auto header_size = ChunkImageHeaderBytes(geometry.dims(), ReadLe16(prefix, 10U));
    const auto header = file.ReadAt(0U, header_size);
    try {
        (void)ParseChunkImageHeader(header, size,
            {.dims = geometry.dims(), .epoch = epoch, .coord = coord, .admitted_features = features},
            {.max_file_bytes = kMaxChunkImageFileBytes, .max_section_stored_bytes = kMaxChunkImageFileBytes,
                .max_section_raw_bytes = kMaxChunkImageRawBytes, .max_total_raw_bytes = kMaxChunkImageRawBytes});
    } catch (const std::invalid_argument& error) {
        throw std::runtime_error(error.what());
    }
    return ReadMeasuredFile(file, size, path);
}

std::optional<std::int64_t> Absolute(std::int64_t chunk, std::uint32_t width, std::size_t local) {
    const auto factor = static_cast<std::uint64_t>(width);
    const auto offset = static_cast<std::uint64_t>(local);
    if (chunk >= 0) {
        const auto limit = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) - offset;
        if (static_cast<std::uint64_t>(chunk) > limit / factor) return std::nullopt;
        return static_cast<std::int64_t>(static_cast<std::uint64_t>(chunk) * factor + offset);
    }
    const auto magnitude = 0ULL - static_cast<std::uint64_t>(chunk);
    if (magnitude > ((1ULL << 63U) + offset) / factor) return std::nullopt;
    return std::bit_cast<std::int64_t>(std::uint64_t{0} - (magnitude * factor - offset));
}

struct Cursor {
    ChunkCoord coord;
    std::filesystem::path path;
    std::filesystem::path descriptor{};
    std::uint64_t first = 0;
    std::uint64_t last = 0;  // Zero for the captured prefix of a live WAL.
    std::uint64_t limit = 0;
    std::uint64_t offset = 0U;
    std::uint64_t previous = 0;
    std::uint64_t next = 0;
    std::size_t frame_size = 0;
    bool done = false;
    bool initialized = false;
    bool had_current_base = false;
    bool movable = false;
    bool completed_prefix = false;
    bool loaded = false;
    bool resuming = false;
    std::optional<ChunkIndexRecord> retained_empty{};
    std::uint64_t schema_version = 0;
    ChunkState state;
};

// Only classify whether a captured live image predates this WAL. The header
// and its directory protect the revision; body/state validation remains lazy
// in ParseChunkImage when the image is actually used as a base.
bool HasOriginalBase(const std::filesystem::path& path, ChunkCoord coord, const StoreId& epoch,
                     FeatureFlags features, std::uint64_t first, std::uint8_t dims) {
    if (!std::filesystem::exists(path)) return false;
    SharedFileHandle file(path);
    const auto fixed_size = ChunkImageFixedHeaderBytes(dims);
    const auto fixed = file.ReadAt(0U, fixed_size);
    if (fixed.size() != fixed_size || std::memcmp(fixed.data(), kImageMagic, kImageMagicSize) != 0 ||
        ReadLe16(fixed, 8U) != kImageFormatVersion || ReadLe16(fixed, 10U) > kImageMaxSections)
        throw std::runtime_error("feed archive current image header is invalid");
    const auto directory_end = fixed_size + static_cast<std::size_t>(ReadLe16(fixed, 10U)) * kImageSectionEntrySize;
    const auto header = file.ReadAt(0U, directory_end + 4U);
    try {
        const auto checked = ParseChunkImageHeader(header, file.Size(),
            ChunkFileContext{.dims = dims, .epoch = epoch, .coord = coord, .admitted_features = features},
            ChunkImageHeaderLimits{.max_file_bytes = kMaxChunkImageFileBytes,
                .max_section_stored_bytes = kMaxChunkImageFileBytes,
                .max_section_raw_bytes = kMaxChunkImageRawBytes,
                .max_total_raw_bytes = kMaxChunkImageRawBytes});
        return checked.info.revision < first;
    } catch (const std::invalid_argument& error) {
        throw std::runtime_error("feed archive current image metadata is invalid: " + std::string(error.what()));
    }
}

}  // namespace

std::optional<ArchiveBaseDescriptor> ReadFeedArchiveBaseDescriptor(
    const std::filesystem::path& path, const Geometry& geometry, const StoreId& epoch,
    ChunkCoord coord, std::uint64_t first) {
    try {
        SharedFileHandle file(path);
        const auto length = ArchiveBaseDescriptorBytes(geometry.dims());
        if (file.Size() != length) throw std::runtime_error("feed archive base descriptor has wrong length");
        try {
            auto descriptor = ParseArchiveBaseDescriptor(ReadMeasuredFile(file, length, path), geometry.dims(), epoch,
                coord, first, kMaxChunkImageFileBytes);
            (void)geometry.LayoutAt(descriptor.base_schema);
            return descriptor;
        } catch (const std::invalid_argument& error) {
            throw std::runtime_error("invalid feed archive base descriptor: " + std::string(error.what()));
        }
    } catch (const std::system_error& error) {
        if (error.code() == std::errc::no_such_file_or_directory) return std::nullopt;
        throw;
    }
}

ChunkStateImage ReadPinnedFeedArchiveBase(const std::filesystem::path& path,
    const Geometry& geometry, const StoreId& epoch, ChunkCoord coord, FeatureFlags features,
    const ArchiveBaseDescriptor& descriptor) {
    SharedFileHandle file(path);
    const auto bytes = ReadFeedBaseImage(file, path, geometry, coord, epoch, features);
    auto image = ParseChunkImage(bytes, geometry, coord, epoch, features);
    ValidatePinnedArchiveBaseImage(descriptor,
        {.dims = geometry.dims(), .epoch = epoch, .coord = coord, .revision = image.revision,
            .commit_time_ms = image.commit_time_ms, .schema_version = image.schema_version},
        bytes, kMaxChunkImageFileBytes);
    return image;
}

struct FeedArchiveReader::Continuation {
    struct Saved {
        std::uint64_t first = 0U, offset = 0U, previous = 0U, schema_version = 0U;
        std::size_t bytes = 0U;
        ChunkState state{};
        bool resuming = false;
    };

    FeedPosition through{};
    std::shared_ptr<std::atomic<std::size_t>> table_bytes;
    std::map<ChunkCoord, Saved> states;
    std::size_t charged = 0U;

    explicit Continuation(const std::shared_ptr<std::atomic<std::size_t>>& bytes) : table_bytes(bytes) {}
    ~Continuation() {
        states.clear();
        table_bytes->fetch_sub(charged, std::memory_order_acq_rel);
    }

    void Erase(std::map<ChunkCoord, Saved>::iterator found) noexcept {
        const auto bytes = found->second.bytes;
        states.erase(found);
        charged -= bytes;
        table_bytes->fetch_sub(bytes, std::memory_order_acq_rel);
    }

    void Save(Cursor& cursor, std::size_t limit) {
        const auto& state = cursor.state;
        const auto bytes = sizeof(decltype(states)::value_type) + state.payload.capacity() + state.presence_bitmap.capacity() +
            detail::ChunkVarsStorageAccess::BufferAllocationBytes(state.vars) +
            (state.chunk_columns ? state.chunk_columns->bytes.capacity() : 0U);
        if (bytes > limit) return;
        auto [at, inserted] = states.try_emplace(cursor.coord);
        if (!inserted) return;
        auto used = table_bytes->load(std::memory_order_acquire);
        do {
            if (used > limit - bytes) {
                // Keep previously saved chunks, including quiet ones, and
                // discard this state once the table has run out of credit.
                states.erase(at);
                return;
            }
        } while (!table_bytes->compare_exchange_weak(used, used + bytes, std::memory_order_acq_rel));
        at->second = {cursor.first, cursor.offset, cursor.previous, cursor.schema_version, bytes, std::move(cursor.state), false};
        charged += bytes;
    }
};

struct FeedArchiveReader::Impl {
    struct OpenWal {
        std::unique_ptr<SharedFileHandle> live{};
        SharedFileHandle* file = nullptr;
        bool still_live = false;
    };
    struct CachedWal {
        const Cursor* cursor = nullptr;
        std::unique_ptr<SharedFileHandle> file{};
    };

    std::filesystem::path root;
    Geometry geometry;
    StoreId epoch;
    FeatureFlags features;
    FeedPosition position;
    std::uint64_t through;
    std::shared_ptr<void> pin;
    std::vector<Cursor> cursors;
    // Index tie-breaks preserve coordinate order for a multi-chunk revision.
    using Ready = std::pair<std::uint64_t, std::size_t>;
    std::priority_queue<Ready, std::vector<Ready>, std::greater<>> ready;
    // Only immutable generations are retained, up to four per reader.
    std::array<CachedWal, 4U> archived_wals{};
    std::size_t next_archive_eviction = 0U;
    bool usable = true;
    bool started = false;
    bool chunk_forms = false;
    // A slot watch's filters: each change keeps only what the watch sends
    // (FilterFeedEntry, ChunkFeedEntry), and frames carry what it sends.
    std::optional<FeedSlotFilters> filter;
    std::vector<std::uint64_t> partition_floors{};
    // A slot watch refuses a change whose frame would exceed its table
    // budget; other readers keep every change.
    std::size_t entry_budget = std::numeric_limits<std::size_t>::max();
    std::shared_ptr<Continuation> continuation{};
    std::size_t continuation_limit = 0U;

    Impl(const std::filesystem::path& directory, const Geometry& shape, const StoreId& store_id,
         FeedPosition from, std::uint64_t durable, std::shared_ptr<void> retention, FeatureFlags flags,
         const std::vector<FeedWalPrefix>* prefixes = nullptr)
        : root(directory), geometry(shape), epoch(store_id), features(flags), position(from),
          through(durable), pin(std::move(retention)) {
        if (from.epoch != epoch) throw std::invalid_argument("feed archive position belongs to another table epoch");
        if (from.revision > through) throw std::invalid_argument("feed archive position exceeds the durable frontier");
        if (prefixes) {
            CaptureCompletedPrefixes(*prefixes);
            QueueCursors();
            return;
        }
        const auto generation_path = root / "chunkdb.snapshot";
        const bool generation_required = std::filesystem::exists(generation_path);
        const auto generation = ReadSnapshotGenerationForScan(generation_path, generation_required);
        if ((generation.second & 1U) != 0U) throw std::runtime_error("feed archive snapshot is being modified");
        ChunkCoordinateIndex retained_index(root, geometry, epoch, true);

        const auto intent_dir = ConditionalIntentDirectory(root);
        std::map<ChunkCoord, std::uint64_t> rollback_cuts;
        const auto admit_cut = [&](const ChunkCoord& coord, std::uint64_t boundary) {
            const auto [at, inserted] = rollback_cuts.emplace(coord, boundary);
            if (!inserted && at->second != boundary)
                throw std::runtime_error("conflicting pending rollback boundaries for one chunk");
        };
        if (std::filesystem::exists(intent_dir)) for (const auto& item : std::filesystem::directory_iterator(intent_dir)) {
            const auto name = item.path().filename().string();
            if (IsTxnIntentArtifactName(name)) {
                if (name.find(".tmp.") != std::string::npos) continue;
                TxnIntent intent;
                if (!IsTxnIntentFileName(name) ||
                    !TryParseTxnIntent(LoadRecoveryTxnIntent(item.path(), geometry.dims(), epoch), &intent, geometry.dims(), epoch) ||
                    TxnIntentPath(root, intent.version).filename() != item.path().filename())
                    throw std::runtime_error("invalid feed transaction intent: " + item.path().string());
                if (intent.state != TxnIntentState::kRollback) continue;
                through = std::min(through, intent.version - 1U);
                for (const auto& member : intent.entries) admit_cut(member.coord, member.wal_boundary);
            } else if (name.ends_with(".rollback")) {
                ChunkCoord coord;
                if (!ParseConditionalIntentFileName(name, geometry, &coord))
                    throw std::runtime_error("invalid conditional intent name: " + item.path().string());
                const auto [state, boundary] = ReadConditionalIntent(item.path());
                if (state == ConditionalIntentState::kRollback) admit_cut(coord, boundary);
            }
        }
        // Every committed prefix is checked before any revision can be sent,
        // including cuts beyond the requested frontier or without a live cursor.
        for (const auto& [coord, boundary] : rollback_cuts) {
            const auto retained = retained_index.EmptyBoundary(coord);
            ValidateRollbackWalBoundary(root, geometry, epoch, features, coord, boundary,
                retained ? &*retained : nullptr);
        }

        ValidateRollbackArchiveAliases(root, geometry, rollback_cuts);
        const auto archives = root / kFeedArchiveDirName;
        if (std::filesystem::exists(archives)) for (const auto& item : std::filesystem::directory_iterator(archives)) {
            if (!item.is_regular_file()) continue;
            const auto name = ParseFeedArchiveWalName(item.path().filename().string(), geometry.dims());
            if (!name || name->last <= from.revision || name->first > through) continue;
            Cursor cursor;
            cursor.coord = name->coord;
            cursor.path = item.path();
            cursor.first = name->first;
            cursor.last = name->last;
            cursor.limit = std::filesystem::file_size(cursor.path);
            // Archive names already give their next revision. Opening and
            // validating the file waits until the merge reaches this cursor.
            cursor.next = cursor.first;
            cursors.push_back(std::move(cursor));
        }
        SortCursors();
        for (std::size_t i = 1U; i < cursors.size(); ++i) if (cursors[i - 1U].coord == cursors[i].coord &&
            cursors[i].first <= cursors[i - 1U].last)
            throw std::runtime_error("feed archive revision ranges overlap for a chunk");
        for (const auto& large : std::filesystem::directory_iterator(root)) {
            const auto large_name = large.path().filename().string();
            if (!large_name.starts_with("L_") || !large.is_directory()) continue;
            for (const auto& item : std::filesystem::directory_iterator(large.path())) {
                const auto filename = item.path().filename().string();
                if (!filename.ends_with(".wal")) continue;
                Cursor cursor;
                if (!ParseChunkFileStem(std::string_view(filename).substr(0U, filename.size() - 4U), geometry.dims(), &cursor.coord)) continue;
                cursor.path = item.path();
                cursor.limit = std::filesystem::file_size(cursor.path);
                if (const auto cut = rollback_cuts.find(cursor.coord); cut != rollback_cuts.end()) {
                    LargeChunkCoord large_coord;
                    if (!ParseLargeChunkName(large_name, geometry.dims(), &large_coord) ||
                        large_coord != geometry.ChunkToLarge(cursor.coord))
                        throw std::runtime_error("feed archive rollback WAL is in the wrong directory");
                    if (cursor.limit < cut->second) throw std::runtime_error("feed archive WAL is shorter than its intent boundary");
                    cursor.limit = cut->second;
                }
                auto opened = Open(cursor);
                Initialize(cursor, *opened.file);
                if (cursor.done || cursor.next > through) continue;
                cursor.had_current_base = HasOriginalBase(ChunkDataPath(root, geometry, cursor.coord), cursor.coord,
                    epoch, features, cursor.first, geometry.dims());
                cursor.retained_empty = retained_index.EmptyBoundary(cursor.coord);
                const auto duplicate = std::find_if(cursors.begin(), cursors.end(), [&](const auto& archived) {
                    return archived.coord == cursor.coord && archived.first == cursor.first;
                });
                if (duplicate != cursors.end()) {
                    if (!std::filesystem::equivalent(cursor.path, duplicate->path))
                        throw std::runtime_error("feed archive and live WAL disagree on segment identity");
                } else {
                    cursors.push_back(std::move(cursor));
                }
            }
        }
        if (ReadSnapshotGenerationForScan(generation_path, generation_required) != generation)
            throw std::runtime_error("feed archive snapshot changed while it was captured");
        // The live WALs came in directory order.
        SortCursors();
        QueueCursors();
    }

    // Frames of one revision are merged in cursor order. This is the order in
    // which a commit writes its chunks and the live feed sends them.
    void SortCursors() {
        std::sort(cursors.begin(), cursors.end(), [](const auto& a, const auto& b) {
            if (a.coord != b.coord) return a.coord < b.coord;
            return a.first < b.first;
        });
    }

    void QueueCursors() {
        std::vector<Ready> initial;
        initial.reserve(cursors.size());
        for (std::size_t i = 0U; i < cursors.size(); ++i)
            if (!cursors[i].done) initial.emplace_back(cursors[i].next, i);
        ready = decltype(ready)(std::greater<>{}, std::move(initial));
    }

    void ReleaseFinishedFiles() noexcept {
        // Close every generation handle before letting retention remove files.
        archived_wals = {};
        pin.reset();
    }

    void CaptureCompletedPrefixes(const std::vector<FeedWalPrefix>& prefixes) {
        const auto directory = root / kFeedArchiveDirName;
        std::map<std::pair<ChunkCoord, std::uint64_t>, std::size_t> by_generation;
        if (std::filesystem::exists(directory)) for (const auto& item : std::filesystem::directory_iterator(directory)) {
            if (!item.is_regular_file()) continue;
            const auto name = ParseFeedArchiveWalName(item.path().filename().string(), geometry.dims());
            if (!name || name->last <= position.revision || name->first > through) continue;
            Cursor cursor;
            cursor.coord = name->coord;
            cursor.path = item.path();
            cursor.first = name->first;
            cursor.last = name->last;
            cursor.limit = std::filesystem::file_size(cursor.path);
            cursor.next = cursor.first;
            if (!by_generation.emplace(std::make_pair(cursor.coord, cursor.first), cursors.size()).second)
                throw std::runtime_error("feed archive revision ranges overlap for a chunk");
            cursors.push_back(std::move(cursor));
        }
        for (const auto& prefix : prefixes) {
            if (prefix.first == 0U || prefix.last < prefix.first || prefix.last > through ||
                prefix.limit <= ChunkWalHeaderBytes(geometry.dims()))
                throw std::invalid_argument("invalid completed feed WAL prefix");
            if (prefix.last <= position.revision) continue;
            const auto found = by_generation.find({prefix.coord, prefix.first});
            if (found != by_generation.end()) {
                auto& archived = cursors[found->second];
                if (archived.last < prefix.last || archived.limit < prefix.limit)
                    throw std::runtime_error("archive is shorter than its completed feed WAL prefix");
                archived.last = prefix.last;
                archived.limit = prefix.limit;
                archived.completed_prefix = true;
                archived.retained_empty = prefix.retained_empty;
                continue;
            }
            Cursor cursor;
            cursor.coord = prefix.coord;
            cursor.path = ChunkWalPath(root, geometry, prefix.coord);
            cursor.descriptor = directory / ArchiveBaseFileName(prefix.coord, geometry.dims(), prefix.first);
            cursor.first = prefix.first;
            cursor.last = prefix.last;
            cursor.limit = prefix.limit;
            cursor.next = prefix.first;
            cursor.movable = true;
            cursor.completed_prefix = true;
            cursor.retained_empty = prefix.retained_empty;
            by_generation.emplace(std::make_pair(cursor.coord, cursor.first), cursors.size());
            cursors.push_back(std::move(cursor));
        }
        SortCursors();
        for (std::size_t i = 1U; i < cursors.size(); ++i) if (cursors[i - 1U].coord == cursors[i].coord &&
            cursors[i].first <= cursors[i - 1U].last)
            throw std::runtime_error("feed archive revision ranges overlap for a chunk");
    }

    std::filesystem::path Resolve(const Cursor& cursor) const {
        if (cursor.last != 0U && !cursor.movable) return cursor.path;
        FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kBeforeArchiveLookup, cursor.coord);
        const auto directory = root / kFeedArchiveDirName;
        if (std::filesystem::exists(directory)) for (const auto& item : std::filesystem::directory_iterator(directory)) {
            const auto name = ParseFeedArchiveWalName(item.path().filename().string(), geometry.dims());
            if (name && name->coord == cursor.coord && name->first == cursor.first) return item.path();
        }
        return cursor.path;
    }

    std::pair<std::filesystem::path, std::unique_ptr<SharedFileHandle>> OpenByName(const Cursor& cursor) const {
        // Checkpoint publishes the generation's descriptor before it moves
        // the WAL. If it is still absent after opening the live name, the
        // handle cannot belong to a newer generation. The reader's pin
        // prevents removal of the old descriptor while we resolve it.
        if (cursor.movable && !std::filesystem::exists(cursor.descriptor)) {
            FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kBeforeArchiveLiveOpen, cursor.coord);
            std::unique_ptr<SharedFileHandle> live;
            try { live = std::make_unique<SharedFileHandle>(cursor.path); }
            catch (const std::system_error& error) {
                if (error.code() != std::errc::no_such_file_or_directory) throw;
            }
            if (live && !std::filesystem::exists(cursor.descriptor)) return {cursor.path, std::move(live)};
        }
        auto path = Resolve(cursor);
        std::unique_ptr<SharedFileHandle> file;
        try { file = std::make_unique<SharedFileHandle>(path); }
        catch (const std::system_error& error) {
            if (error.code() != std::errc::no_such_file_or_directory || (cursor.last != 0U && !cursor.movable)) throw;
            const auto archived = Resolve(cursor);
            if (archived == path) throw;
            path = archived;
            file = std::make_unique<SharedFileHandle>(path);
        }
        if (cursor.movable && path == cursor.path) {
            // Opening a reused live name implies the old segment was already
            // archived. Re-resolve before reading even a header; otherwise a
            // future writer's partial header could be mistaken for corruption.
            // If rename happens after this check, our handle still owns the old
            // segment. The retention pin keeps its archive name available.
            const auto archived = Resolve(cursor);
            if (archived != path) {
                path = archived;
                file = std::make_unique<SharedFileHandle>(path);
            }
        }
        return {std::move(path), std::move(file)};
    }

    OpenWal Open(const Cursor& cursor) {
        for (const auto& cached : archived_wals)
            if (cached.cursor == &cursor) return {.file = cached.file.get()};
        auto [path, file] = OpenByName(cursor);
        auto* handle = file.get();
        if (path == cursor.path && (cursor.last == 0U || cursor.movable))
            return {.live = std::move(file), .file = handle, .still_live = true};

        // The only opens during capture are of live cursors with first == 0.
        // Immutable cursors are opened after the cursor vector is complete.
        auto empty = std::find_if(archived_wals.begin(), archived_wals.end(),
            [](const auto& cached) { return cached.cursor == nullptr; });
        if (empty == archived_wals.end()) {
            empty = archived_wals.begin() + static_cast<std::ptrdiff_t>(next_archive_eviction);
            next_archive_eviction = (next_archive_eviction + 1U) % archived_wals.size();
        }
        *empty = {&cursor, std::move(file)};
        return {.file = handle};
    }

    void ReleaseArchive(const Cursor& cursor) noexcept {
        for (auto& cached : archived_wals)
            if (cached.cursor == &cursor) { cached = {}; return; }
    }

    void Initialize(Cursor& cursor, SharedFileHandle& file) {
        cursor.initialized = true;
        const auto header_size = ChunkWalHeaderBytes(geometry.dims());
        cursor.offset = header_size;
        const auto header = file.ReadAt(0U, static_cast<std::size_t>(std::min<std::uint64_t>(cursor.limit, header_size)));
        if (header.size() < header_size) {
            if (cursor.completed_prefix || cursor.last != 0U) throw std::runtime_error("completed feed WAL prefix has a partial header");
            const auto expected = BuildWalHeader(cursor.coord, epoch, features, geometry.dims());
            const bool zero = std::all_of(header.begin(), header.end(), [](auto byte) { return byte == 0U; });
            if (!zero && !std::equal(header.begin(), header.end(), expected.begin()))
                throw std::runtime_error("feed archive has a damaged partial WAL header");
            cursor.done = true;
            ReleaseArchive(cursor);
            return;
        }
        ValidateWalHeader(header, cursor.coord, epoch, features, geometry.dims());
        Peek(cursor, file);
        if (!cursor.done) {
            if (cursor.first != 0U && cursor.first != cursor.next)
                throw std::runtime_error("feed archive first revision disagrees with its name");
            cursor.first = cursor.next;
        } else {
            ReleaseArchive(cursor);
        }
    }

    void Peek(Cursor& cursor, SharedFileHandle& file) {
        cursor.next = 0U;
        if (cursor.offset >= cursor.limit) {
            if (cursor.last != 0U && cursor.previous != cursor.last)
                throw std::runtime_error("feed archive last revision disagrees with its name");
            cursor.done = true;
            return;
        }
        const auto remaining = cursor.limit - cursor.offset;
        // The common header and its checksum fit in the initial window.
        // Never look past the captured byte cut of a live WAL.
        constexpr std::uint64_t kHeaderWindow = 128U;
        const auto fixed = file.ReadAt(cursor.offset, static_cast<std::size_t>(std::min(remaining, kHeaderWindow)));
        if (fixed.size() < kWalFrameFixedHeaderSize) {
            if (cursor.completed_prefix || cursor.last != 0U) throw std::runtime_error("completed feed WAL prefix has a partial frame header");
            cursor.done = true; return;
        }
        if (std::memcmp(fixed.data(), kWalFrameMagic, kWalFrameMagicSize) != 0)
            throw std::runtime_error("feed archive frame magic is damaged");
        const auto header_size = kWalFrameFixedHeaderSize + ReadLe16(fixed, 22U) + kWalFrameHeaderCrcSize;
        if (header_size > remaining) {
            if (cursor.completed_prefix || cursor.last != 0U) throw std::runtime_error("completed feed WAL prefix ends inside a frame header");
            cursor.done = true; return;
        }
        const auto extended = header_size > fixed.size() ? file.ReadAt(cursor.offset, header_size) : std::vector<std::uint8_t>{};
        const auto& header = header_size <= fixed.size() ? fixed : extended;
        if (header.size() < header_size) throw std::runtime_error("feed archive WAL shortened while reading");
        if (ReadLe32(header, header_size - 4U) != Crc32(header.data() + kWalFrameMagicSize, header_size - 8U))
            throw std::runtime_error("feed archive frame header checksum mismatch");
        const auto frame_size = static_cast<std::uint64_t>(header_size) + ReadLe32(fixed, 28U) + kWalFrameTrailerSize;
        if (frame_size > kMaxWalFrameBytes)
            throw std::runtime_error("feed archive frame exceeds its byte limit");
        if (frame_size > remaining) {
            if (cursor.completed_prefix || cursor.last != 0U) throw std::runtime_error("completed feed WAL prefix ends inside a frame");
            cursor.done = true; return;
        }
        cursor.next = ReadLe64(fixed, 4U);
        if (cursor.next == 0U || cursor.next <= cursor.previous)
            throw std::runtime_error("feed archive frame revisions do not increase");
        if (cursor.completed_prefix && cursor.next > cursor.last)
            throw std::runtime_error("completed feed WAL prefix exceeds its declared last revision");
        if (cursor.next > through) { cursor.done = true; return; }
        cursor.frame_size = static_cast<std::size_t>(frame_size);
    }

    void LoadBase(Cursor& cursor, std::uint64_t first_schema, bool still_live) {
        if (cursor.loaded) return;
        if (cursor.resuming) {
            const auto found = continuation->states.find(cursor.coord);
            cursor.state = std::move(found->second.state);
            continuation->Erase(found);
            cursor.loaded = true;
            return;
        }
        const auto linked = root / kFeedArchiveDirName / (ChunkFileStem(cursor.coord, geometry.dims()) + "." + std::to_string(cursor.first) + ".chk");
        const auto descriptor_path = root / kFeedArchiveDirName / ArchiveBaseFileName(cursor.coord, geometry.dims(), cursor.first);
        const auto current = ChunkDataPath(root, geometry, cursor.coord);
        const auto read_descriptor = [&] {
            return ReadFeedArchiveBaseDescriptor(descriptor_path, geometry, epoch, cursor.coord, cursor.first);
        };
        const auto use_image = [&](ChunkStateImage image) {
            if (image.revision >= cursor.first || image.schema_version > first_schema)
                throw std::runtime_error("feed archive base overlaps its WAL");
            cursor.state = {.version = image.revision, .payload = std::move(image.payload),
                .presence_bitmap = std::move(image.presence_bitmap), .vars = std::move(image.vars),
                .written = true, .commit_time_ms = image.commit_time_ms, .chunk_columns = std::move(image.chunk_columns)};
            cursor.schema_version = image.schema_version;
            cursor.loaded = true;
        };
        const auto use_empty = [&](std::uint64_t schema, std::uint64_t revision, std::uint64_t time) {
            if (schema > first_schema || revision >= cursor.first)
                throw std::runtime_error("feed archive empty base overlaps its WAL");
            cursor.schema_version = schema;
            cursor.state.payload.assign(geometry.LayoutAt(schema).payload_bytes(), 0U);
            cursor.state.presence_bitmap.assign(ChunkPresenceBitmapBytes(geometry), 0U);
            cursor.state.version = revision;
            cursor.state.commit_time_ms = time;
            cursor.state.written = revision != 0U;
            if (cursor.state.written) cursor.state.chunk_columns = DefaultChunkColumnsAt(geometry, schema);
            cursor.loaded = true;
        };
        const auto use_descriptor = [&](const ArchiveBaseDescriptor& descriptor) {
            if (descriptor.kind == ArchiveBaseKind::kImage) {
                use_image(ReadPinnedFeedArchiveBase(linked, geometry, epoch, cursor.coord, features, descriptor));
            } else {
                if (std::filesystem::exists(linked)) throw std::runtime_error("non-image archive base has an unexpected pinned image");
                use_empty(descriptor.base_schema, descriptor.base_revision, descriptor.base_time_ms);
            }
        };
        if (const auto descriptor = read_descriptor()) { use_descriptor(*descriptor); return; }
        if (!still_live) throw std::runtime_error("feed archive base descriptor is missing");
        std::optional<ChunkStateImage> image;
        try {
            SharedFileHandle file(current);
            // A descriptor is durable before replacing this filename. Check
            // after opening, before parsing a possibly newer schema's image.
            if (const auto descriptor = read_descriptor()) { use_descriptor(*descriptor); return; }
            const auto bytes = ReadFeedBaseImage(file, current, geometry, cursor.coord, epoch, features);
            image = ParseChunkImage(bytes, geometry, cursor.coord, epoch, features);
        } catch (const std::system_error& error) {
            if (error.code() != std::errc::no_such_file_or_directory) throw;
        }
        if (const auto descriptor = read_descriptor()) { use_descriptor(*descriptor); return; }
        auto retained = cursor.retained_empty;
        if (retained && retained->kind != ChunkIndexKind::kDeleted) retained.reset();
        if (retained && (retained->coord != cursor.coord || retained->revision == 0U || retained->schema_version == 0U))
            throw std::runtime_error("invalid retained feed archive base");
        if (retained && retained->revision < cursor.first &&
            (!image || image->revision >= cursor.first || retained->revision >= image->revision)) {
            use_empty(retained->schema_version, retained->revision, retained->commit_time_ms);
            return;
        }
        if (image && image->revision < cursor.first) { use_image(std::move(*image)); return; }
        if (image || (retained && retained->revision >= cursor.first))
            throw std::runtime_error("original live feed base is missing after its WAL was covered");
        use_empty(first_schema, 0U, 0U);
    }

    bool MatchesChannel(const std::optional<FeedMessage>& message) const {
        return !filter || filter->channels.empty() || (message && FeedChannelHolds(filter->channels, message->channel));
    }

    struct SharedCapture {
        bool rows = true, forms = false, message_on_first = true;
        std::size_t form_bytes = 0U;
    };
    bool Apply(Cursor& cursor, const OpenWal& opened, FeedEntry* entry, std::size_t* frame_bytes,
        std::optional<FeedMessage>& message, SharedCapture* shared = nullptr) {
        if (!cursor.initialized) {
            Initialize(cursor, *opened.file);
            if (cursor.done) return false;
        }
        const auto bytes = opened.file->ReadAt(cursor.offset, cursor.frame_size);
        if (bytes.size() != cursor.frame_size) throw std::runtime_error("feed archive WAL shortened while reading");
        auto info = InspectFeedFrame(bytes, geometry, features);
        if (info.revision != cursor.next) throw std::runtime_error("feed archive WAL changed identity");
        LoadBase(cursor, info.schema_version, opened.still_live);
        if (info.schema_version < cursor.schema_version) throw std::runtime_error("feed archive schema versions do not increase");
        while (cursor.schema_version < info.schema_version) {
            BringChunkColumnsToSchema(geometry, cursor.state.written ? cursor.schema_version : 0U,
                cursor.schema_version + 1U, &cursor.state.chunk_columns);
            TranslateChunk(geometry.LayoutAt(cursor.schema_version), geometry.LayoutAt(cursor.schema_version + 1U),
                cursor.state.presence_bitmap, &cursor.state.payload, &cursor.state.vars);
            ++cursor.schema_version;
        }
        if (info.gc && ChunkPresent(cursor.state.presence_bitmap))
            throw std::runtime_error("feed archive collection frame would delete present blocks");
        const auto before = entry && !info.gc ? cursor.state : ChunkState{};
        (void)ReplayFeedFrame(bytes, geometry, &cursor.state, features);
        FeedWalPrefixTestAccess::Run(cursor.previous == 0U ? FeedWalPrefixTestHook::Point::kArchiveSegmentStart
            : FeedWalPrefixTestHook::Point::kArchiveFrameDecoded, cursor.coord);
        if (entry && !info.gc) {
            const bool first = entry->schema_version == 0U;
            if (!first && (entry->schema_version != info.schema_version ||
                entry->commit_time_ms != info.commit_time_ms || entry->user != info.user))
                throw std::runtime_error("frames of an archived feed change disagree");
            entry->schema_version = info.schema_version;
            entry->commit_time_ms = info.commit_time_ms;
            entry->user = info.user;
            entry->dims = geometry.dims();
            if (info.tag) {
                if (entry->tag) throw std::runtime_error("an archived feed change carries more than one write tag");
                entry->tag = std::make_shared<const std::string>(std::move(*info.tag));
            }
            if (info.txn) {
                if (entry->txn) throw std::runtime_error("an archived feed change carries more than one transaction");
                entry->txn = std::move(info.txn);
            }
            if (info.message) {
                // One frame of a commit carries its message.
                if (message) throw std::runtime_error("an archived feed change carries more than one message");
                if (filter && !filter->channels.empty() && !first)
                    throw std::runtime_error("an archived feed message is not on the first frame");
                if (shared) shared->message_on_first = first;
                message = std::move(info.message);
                entry->message_chunk = cursor.coord;
            }
        }
        // Slot cursors are in coordinate order and the first frame carries
        // the message. Decide before collecting or budgeting any output.
        if (entry && !info.gc && MatchesChannel(message)) {
            const auto& layout = geometry.LayoutAt(info.schema_version);
            std::optional<Geometry> historical_geometry;
            if (info.schema_version != geometry.layout().schema().version) {
                auto config = geometry.config();
                config.block_bits = FixedBitsPerBlock(layout.schema());
                historical_geometry.emplace(config, layout.schema(), SchemaAtVersion(geometry.chunk_schema(), info.schema_version));
            }
            const auto& frame_geometry = historical_geometry ? *historical_geometry : geometry;
            const auto& chunk_schema = frame_geometry.chunk_schema();
            const auto dims = geometry.dims();
            // Only items this watch can send count toward its frame budget.
            const bool kept = (!filter || FeedAreaHolds(filter->areas, dims, cursor.coord)) &&
                FeedSlotPartitionIncludes(partition_floors, cursor.coord, info.revision);
            const bool no_before = filter && filter->no_before;
            std::vector<std::size_t> selected;
            if (filter && filter->column_ids) selected = FeedProjectionIndexes(layout.schema().columns, *filter->column_ids);
            // Each item adds a lower bound of its wire bytes. Shared replay
            // keeps going after a capture fills so another shape can fit.
            const auto count = [&](std::size_t item, std::size_t& held, bool* complete) {
                if (item > entry_budget - held) {
                    if (!complete) throw std::length_error("archived change exceeds the table feed buffer");
                    *complete = false;
                    return false;
                }
                held += item;
                return true;
            };
            const auto count_row = [&](std::size_t item) {
                if (count(item, *frame_bytes, shared ? &shared->rows : nullptr)) return true;
                decltype(entry->blocks){}.swap(entry->blocks);
                decltype(entry->chunk_changes){}.swap(entry->chunk_changes);
                return false;
            };
            if (kept && !chunk_forms && (!shared || shared->rows) && !chunk_schema.columns.empty()) {
                FeedChunkChange change{.chunk = cursor.coord, .before = {}, .after = {}};
                if (before.written) change.before = DecodeChunkColumns(chunk_schema, before.chunk_columns->bytes);
                if (cursor.state.written) change.after = DecodeChunkColumns(chunk_schema, cursor.state.chunk_columns->bytes);
                if (change.before.has_value() != change.after.has_value() ||
                    (change.before && !SameFeedValues(*change.before, *change.after))) {
                    if (no_before) change.before.reset();
                    if (count_row(FeedChangeItemMinimumEncodedBytes(dims, change.before, change.after)))
                        entry->chunk_changes.push_back(std::move(change));
                }
            }
            if (!shared && chunk_forms) entry->chunk_forms_complete = true;
            if (kept && (chunk_forms || (shared && shared->forms))) {
                FeedChunkForm chunk{cursor.coord, info.revision, {}};
                std::optional<SectionedChunkStateEncoding> encoding;
                if (ChunkPopulated(frame_geometry, cursor.state.presence_bitmap, cursor.state.chunk_columns.get())) {
                    encoding.emplace(frame_geometry, cursor.state, kVarMaxChunkBytesLimit, selected, nullptr);
                }
                const auto size = encoding ? std::optional{encoding->size()} : std::nullopt;
                if (count(FeedChunkFormMinimumEncodedBytes(dims, size),
                        shared ? shared->form_bytes : *frame_bytes, shared ? &shared->forms : nullptr)) {
                    if (encoding) {
                        FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kBeforeArchiveChunkFormEncode, cursor.coord);
                        const auto form = encoding->Encode(false, std::numeric_limits<std::uint32_t>::max());
                        chunk.form = std::make_shared<const std::string>(form.begin(), form.end());
                    }
                    entry->chunk_forms.push_back(std::move(chunk));
                } else decltype(entry->chunk_forms){}.swap(entry->chunk_forms);
            }
            const auto project = [&](std::optional<std::vector<ColumnValue>>& row) {
                if (!row || selected.empty()) return;
                std::vector<ColumnValue> values;
                values.reserve(selected.size());
                for (const auto index : selected) values.push_back(std::move((*row)[index]));
                row = std::move(values);
            };
            const auto width = geometry.config().chunk_width_blocks;
            const auto height = geometry.config().chunk_height_blocks;
            const bool compare_rows = kept && !chunk_forms && (!shared || shared->rows);
            const auto same_variable_storage = [&] {
                FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kBeforeArchiveVarComparison, cursor.coord);
                return before.vars == cursor.state.vars;
            };
            const bool same_vars = compare_rows && same_variable_storage();
            for (std::size_t b = 0U; compare_rows && b < geometry.ChunkBlockCount(); ++b) {
                const bool was = BlockPresent(before.presence_bitmap, b);
                const bool now = BlockPresent(cursor.state.presence_bitmap, b);
                if (!was && !now) continue;
                // Equal storage proves an identical row. Adjacent bit-packed
                // values may share the compared bytes; decode on any doubt.
                bool same = was == now && same_vars;
                if (same) for (const auto& fixed : layout.fixed_columns()) {
                    const auto bit = b * fixed.width;
                    const auto offset = fixed.values + bit / 8U;
                    const auto bytes = (bit % 8U + fixed.width + 7U) / 8U;
                    const auto mask = 1U << (b % 8U);
                    if (std::memcmp(before.payload.data() + offset, cursor.state.payload.data() + offset, bytes) != 0 ||
                        (fixed.validity != ChunkLayout::kNoValidity &&
                         ((before.payload[fixed.validity + b / 8U] ^ cursor.state.payload[fixed.validity + b / 8U]) & mask) != 0U)) {
                        same = false;
                        break;
                    }
                }
                if (same) continue;
                std::optional<std::vector<ColumnValue>> old_values, new_values;
                if (was) old_values = DecodeBlockColumns(layout, before.payload, before.vars, b);
                if (now) new_values = DecodeBlockColumns(layout, cursor.state.payload, cursor.state.vars, b);
                if (old_values.has_value() == new_values.has_value() &&
                    (!old_values || SameFeedValues(*old_values, *new_values))) continue;
                if (no_before) old_values.reset();
                project(old_values);
                project(new_values);
                if (!count_row(FeedChangeItemMinimumEncodedBytes(dims, old_values, new_values))) break;
                const auto local_y = (b / width) % height;
                const auto local_z = b / (static_cast<std::size_t>(width) * height);
                entry->blocks.push_back({cursor.coord,
                    Absolute(cursor.coord.x, width, b % width),
                    Absolute(cursor.coord.y, height, local_y),
                    std::move(old_values), std::move(new_values),
                    static_cast<std::uint32_t>(b % width), static_cast<std::uint32_t>(local_y),
                    dims == 3U ? Absolute(cursor.coord.z, geometry.config().chunk_depth_blocks, local_z) : std::nullopt,
                    static_cast<std::uint32_t>(local_z)});
            }
        }
        cursor.previous = info.revision;
        cursor.offset += cursor.frame_size;
        Peek(cursor, *opened.file);
        if (cursor.done) {
            if (continuation && (cursor.movable || cursor.next != 0U)) continuation->Save(cursor, continuation_limit);
            cursor.state = {};
            ReleaseArchive(cursor);
        }
        return true;
    }

    void Continue() {
        bool resumed = false;
        for (auto& cursor : cursors) {
            if (cursor.initialized) continue;
            const auto found = continuation->states.find(cursor.coord);
            if (found == continuation->states.end()) continue;
            auto& source = found->second;
            if (source.resuming || source.first > cursor.first) continue;
            // Once a newer generation is seen, the old state cannot be used
            // again. Also reject a captured cut shorter than the saved state.
            if (source.first < cursor.first || source.offset > cursor.limit ||
                (cursor.last != 0U && source.previous > cursor.last)) {
                continuation->Erase(found);
                continue;
            }
            cursor.initialized = true;
            cursor.offset = source.offset;
            cursor.previous = source.previous;
            cursor.schema_version = source.schema_version;
            const auto opened = Open(cursor);
            Peek(cursor, *opened.file);
            if (cursor.done) {
                if (!cursor.movable && cursor.next == 0U) continuation->Erase(found);
                ReleaseArchive(cursor);
            } else {
                // Keep the state charged while the ready reader waits for a
                // delivery turn or output credit. LoadBase takes it on read.
                source.resuming = true;
                cursor.resuming = true;
            }
            resumed = true;
        }
        if (resumed) QueueCursors();
    }

    std::shared_ptr<const FeedEntry> Next(std::size_t* frame_budget, std::chrono::steady_clock::time_point deadline,
        SharedChange* shared, bool forms) {
        const auto has_budget = [&] { return frame_budget == nullptr || *frame_budget != 0U; };
        const auto charge = [&] { if (frame_budget && *frame_budget != 0U) --*frame_budget; };
        while (!ready.empty() && has_budget()) {
            const auto revision = ready.top().first;
            if (revision <= position.revision) {
                // Before the start position each chunk reconstructs only its
                // own state. Reuse its handle for consecutive earlier frames.
                const auto index = ready.top().second;
                ready.pop();
                auto& cursor = cursors[index];
                const auto opened = Open(cursor);
                std::optional<FeedMessage> message;
                do {
                    (void)Apply(cursor, opened, nullptr, nullptr, message);
                    charge();
                    if (frame_budget && std::chrono::steady_clock::now() >= deadline) *frame_budget = 0U;
                } while (!cursor.done && cursor.next <= position.revision && has_budget());
                if (!cursor.done) ready.emplace(cursor.next, index);
                continue;
            }
            auto entry = std::make_shared<FeedEntry>();
            entry->position = {epoch, revision};
            bool consumed = false;
            std::size_t frame_bytes = 0U;
            std::optional<FeedMessage> message;
            SharedCapture capture{.forms = forms};
            do {
                const auto index = ready.top().second;
                ready.pop();
                auto& cursor = cursors[index];
                const auto opened = Open(cursor);
                consumed = Apply(cursor, opened, entry.get(), &frame_bytes, message, shared ? &capture : nullptr) || consumed;
                charge();
                if (!cursor.done) ready.emplace(cursor.next, index);
            } while (!ready.empty() && ready.top().first == revision);
            if (entry->schema_version == 0U) {
                if (consumed) position.revision = revision;
                continue;  // Only the GC maintenance frame.
            }
            if (shared) {
                entry->chunk_forms_complete = capture.forms;
                if (message) entry->messages.push_back(std::move(*message));
                if (capture.rows)
                    entry->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*entry));
                position.revision = revision;
                *shared = {entry, capture.rows, capture.message_on_first};
                return entry;
            }
            if (filter && chunk_forms) entry->kind = FeedEntry::Kind::kChunks;
            // A filtered watch sends nothing of a change that keeps nothing.
            const bool owns_message = entry->message_chunk &&
                FeedSlotPartitionIncludes(partition_floors, *entry->message_chunk, revision);
            const bool sent = MatchesChannel(message) &&
                (!filter || FeedEntryKept(*entry, !filter->areas.empty(), owns_message));
            if (sent && message) {
                // AREA applies to the whole revision: a different chunk can
                // keep a change whose MESSAGE was on an excluded chunk.
                const auto message_bytes = 7U + message->channel.size() + 5U + message->payload.size() + 5U;
                if (message_bytes > entry_budget - frame_bytes)
                    throw std::length_error("archived change exceeds the table feed buffer");
                entry->messages.push_back(std::move(*message));
            }
            if ((!chunk_forms || filter) && sent) {
                entry->protocol_frame = std::make_shared<const std::string>(EncodeFeedEntry(*entry));
                if (entry->protocol_frame->size() > entry_budget) throw std::length_error("archived change exceeds the table feed buffer");
            }
            position.revision = revision;
            return entry;
        }
        return nullptr;
    }
};

FeedArchiveReader::FeedArchiveReader(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
FeedArchiveReader::~FeedArchiveReader() = default;
FeedArchiveReader::FeedArchiveReader(FeedArchiveReader&&) noexcept = default;
FeedArchiveReader& FeedArchiveReader::operator=(FeedArchiveReader&&) noexcept = default;
std::shared_ptr<const FeedEntry> FeedArchiveReader::Next() {
    return ScanNext(nullptr);
}
std::shared_ptr<const FeedEntry> FeedArchiveReader::ScanNext(std::size_t* frame_budget,
    std::chrono::steady_clock::time_point deadline, SharedChange* shared, bool forms) {
    if (!impl_) return nullptr;
    if (!impl_->usable) throw std::runtime_error("feed archive reader is unusable after a read failure");
    // Several file cursors can advance while merging one transaction. An
    // exception must not permit a later call to emit only the remaining part.
    impl_->started = true;
    impl_->usable = false;
    auto entry = impl_->Next(frame_budget, deadline, shared, forms);
    impl_->usable = true;
    if (impl_->continuation && impl_->ready.empty()) impl_->ReleaseFinishedFiles();
    return entry;
}
void FeedArchiveReader::EnableChunkForms(std::size_t budget) {
    if (!impl_ || impl_->started || budget == 0U) throw std::logic_error("chunk forms must be enabled before archive reading");
    impl_->chunk_forms = true;
    impl_->entry_budget = budget;
}
void FeedArchiveReader::Filter(const FeedSlotFilters& filters, const std::vector<std::uint64_t>& partition_floors) {
    if (!impl_ || impl_->started) throw std::logic_error("feed filters must be set before archive reading");
    impl_->filter = filters;
    impl_->partition_floors = partition_floors;
    if (filters.chunks) impl_->chunk_forms = true;
}
void FeedArchiveReader::SetEntryBudget(std::size_t budget) {
    if (!impl_ || budget == 0U) throw std::logic_error("archive entry budget must be positive");
    impl_->entry_budget = budget;
}
void FeedArchiveReader::ContinueFrom(std::shared_ptr<Continuation> saved,
    const std::shared_ptr<std::atomic<std::size_t>>& bytes, std::size_t limit) {
    if (!impl_ || impl_->started) throw std::logic_error("an archive reader continues another only before reading");
    impl_->continuation_limit = limit;
    const bool resumes = saved && saved->through == impl_->position && saved->table_bytes == bytes;
    impl_->continuation = resumes ? std::move(saved) : std::make_shared<Continuation>(bytes);
    if (!resumes) return;
    // A failure can leave some cursors resumed; the reader is then unusable.
    impl_->usable = false;
    impl_->Continue();
    impl_->usable = true;
}
std::shared_ptr<FeedArchiveReader::Continuation> FeedArchiveReader::FinishPass() {
    if (!impl_ || !impl_->usable || !impl_->ready.empty())
        throw std::logic_error("an archive pass can only finish after reading its captured frontier");
    impl_->ReleaseFinishedFiles();
    auto saved = std::move(impl_->continuation);
    if (saved) saved->through = through();
    return saved;
}
FeedPosition FeedArchiveReader::position() const noexcept { return impl_ ? impl_->position : FeedPosition{}; }
FeedPosition FeedArchiveReader::through() const noexcept { return impl_ ? FeedPosition{impl_->position.epoch, impl_->through} : FeedPosition{}; }

FeedArchiveReader FeedArchiveAccess::Create(const std::filesystem::path& root, const Geometry& geometry,
    const StoreId& epoch, FeedPosition from, std::uint64_t through_durable,
    std::shared_ptr<void> retention_pin, FeatureFlags features) {
    return FeedArchiveReader(std::make_unique<FeedArchiveReader::Impl>(root, geometry, epoch, from,
        through_durable, std::move(retention_pin), features));
}

FeedArchiveReader FeedArchiveAccess::CreateCompletedPrefix(const std::filesystem::path& root, const Geometry& geometry,
    const StoreId& epoch, FeedPosition from, std::uint64_t through_durable,
    std::shared_ptr<void> retention_pin, const std::vector<FeedWalPrefix>& prefixes, FeatureFlags features) {
    return FeedArchiveReader(std::make_unique<FeedArchiveReader::Impl>(root, geometry, epoch, from,
        through_durable, std::move(retention_pin), features, &prefixes));
}

}  // namespace chunkdb
