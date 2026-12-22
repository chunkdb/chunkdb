#include "feed_prefix.hpp"

#include <algorithm>
#include <cstring>
#include <functional>
#include <limits>
#include <stdexcept>

#include "chunk_store_internal.hpp"
#include "chunkdb/file_layout.hpp"
#include "shared_file_input.hpp"
#include "wal_replay.hpp"

namespace chunkdb {
namespace {
template <typename T>
T Load(std::span<const std::uint8_t> bytes, std::size_t at) {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < sizeof(T); ++i) value |= static_cast<std::uint64_t>(bytes[at + i]) << (8U * i);
    return static_cast<T>(value);
}
std::uint64_t FrameSize(std::span<const std::uint8_t> bytes) {
    if (bytes.size() < kWalFrameFixedHeaderSize ||
        std::memcmp(bytes.data(), kWalFrameMagic, kWalFrameMagicSize) != 0)
        throw std::runtime_error("feed WAL frame header is invalid");
    const auto header = kWalFrameFixedHeaderSize + Load<std::uint16_t>(bytes, 22U) + kWalFrameHeaderCrcSize;
    return static_cast<std::uint64_t>(header) + Load<std::uint32_t>(bytes, 28U) + kWalFrameTrailerSize;
}
}

namespace {
std::atomic<FeedWalPrefixTestHook*> prefix_hook{nullptr};
}
void FeedWalPrefixTestAccess::SetHook(FeedWalPrefixTestHook* hook) noexcept {
    prefix_hook.store(hook, std::memory_order_release);
}
void FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point point, ChunkCoord coord) {
    if (auto* hook = prefix_hook.load(std::memory_order_acquire)) hook->Run(point, coord);
}
FeedWalPrefixIndex::SeedToken FeedWalPrefixIndex::BeginSeed(ChunkCoord coord) {
    std::lock_guard lock(mutex_);
    const auto key = coord;
    auto found = entries_.find(key);
    if (found == entries_.end()) found = entries_.emplace(key, std::make_shared<Entry>()).first;
    auto& entry = found->second;
    return entry->seeded ? SeedToken{} : SeedToken{entry, entry->generation};
}
void FeedWalPrefixIndex::SeedReplay(ChunkCoord coord, const std::vector<WalFrameBoundary>& boundaries,
    const SeedToken* token, std::string error, std::mutex* publication_mutex) {
    std::map<std::uint64_t, std::uint64_t> ends;
    for (const auto& boundary : boundaries) ends.emplace(boundary.revision, boundary.end);
    if (token) FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kBeforeCatchUpSeed, coord);
    // Construct boundaries before taking the writer's publication lock. Swap
    // leaves any retired map here, to be destroyed after both locks release.
    std::unique_lock<std::mutex> publish_lock;
    if (publication_mutex) publish_lock = std::unique_lock<std::mutex>(*publication_mutex);
    std::lock_guard lock(mutex_);
    if (token) {
        const auto found = entries_.find(coord);
        if (!token->entry || found == entries_.end() || found->second != token->entry ||
            found->second->generation != token->generation) return;
        // An empty seed can be dropped when the map and the seed are its
        // only owners. A prepared append also holds the entry until commit.
        if (ends.empty() && error.empty() && found->second.use_count() == 2) {
            entries_.erase(found);
            return;
        }
    }
    const auto key = coord;
    auto found = entries_.find(key);
    if (found == entries_.end()) found = entries_.emplace(key, std::make_shared<Entry>()).first;
    auto& entry = found->second;
    entry->ends.swap(ends);
    entry->error.swap(error);
    entry->seeded = true;
    ++entry->generation;
}
void FeedWalPrefixIndex::SeedFile(const std::filesystem::path& root, const Geometry& geometry,
    ChunkCoord coord, const StoreId& epoch, FeatureFlags features, std::mutex* publication_mutex) {
    const auto token = BeginSeed(coord);
    if (!token.entry) return;
    const auto wal_path = ChunkWalPath(root, geometry, coord);
    std::vector<WalFrameBoundary> boundaries;
    std::string error;
    try {
        auto payload = std::vector<std::uint8_t>(geometry.layout().payload_bytes(), 0U);
        auto presence = std::vector<std::uint8_t>(ChunkPresenceBitmapBytes(geometry), 0U);
        ChunkVars vars;
        std::shared_ptr<const ChunkColumnState> chunk_columns;
        std::uint64_t revision = 0, schema_version = 0;
        const auto image_path = ChunkDataPath(root, geometry, coord);
        if (std::filesystem::exists(image_path)) {
            FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kImageRead, coord);
            auto image = ParseChunkImage(LoadChunkImageFile(image_path, geometry, coord, epoch, features),
                geometry, coord, epoch, features);
            payload = std::move(image.payload);
            presence = std::move(image.presence_bitmap);
            vars = std::move(image.vars);
            chunk_columns = std::move(image.chunk_columns);
            revision = image.revision;
            schema_version = image.schema_version;
        }
        if (std::filesystem::exists(wal_path)) {
            SharedFileInput wal(wal_path);
            const auto measured_bytes = wal.Size();
            std::function<void()> read_checkpoint;
            if constexpr (kFailpointsCompiled)
                read_checkpoint = [&] { FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kWalRead, coord); };
            const auto replay = ReplayWalStream(wal, measured_bytes, geometry, coord, epoch, features,
                revision, schema_version, &payload, &presence, &vars, &boundaries, &chunk_columns, read_checkpoint);
            if (!replay.torn_creation) {
                if (!replay.replayable || (replay.tail_truncated_or_corrupt && !replay.stopped_at_crash_tail))
                    throw std::runtime_error("feed WAL cannot be replayed: " + replay.stop_reason);
                if (!replay.vars_problem.empty())
                    throw std::runtime_error("feed WAL leaves inconsistent values: " + replay.vars_problem);
            }
        }
    } catch (const std::runtime_error& failure) {
        error = wal_path.string() + ": " + failure.what();
    } catch (const std::invalid_argument& failure) {
        error = wal_path.string() + ": " + failure.what();
    }
    // A checkpoint can replace image/WAL names during the reads. Its index
    // retirement and the authoritative load preceding it invalidate the token.
    SeedReplay(coord, boundaries, &token, std::move(error), publication_mutex);
}
void FeedWalPrefixIndex::SeedMissing(const std::filesystem::path& root, const Geometry& geometry,
    const StoreId& epoch, FeatureFlags features, std::mutex& publication_mutex) {
    for (const auto& large : std::filesystem::directory_iterator(root)) {
        if (!large.path().filename().string().starts_with("L_")) continue;
        std::error_code ec;
        const bool directory = large.is_directory(ec);
        if (ec == std::errc::no_such_file_or_directory) continue;
        if (ec) throw std::filesystem::filesystem_error("cannot inspect live WAL directory", large.path(), ec);
        if (!directory) continue;
        FeedWalPrefixTestAccess::Run(FeedWalPrefixTestHook::Point::kBeforeDirectoryRead, {});
        std::filesystem::directory_iterator items(large.path(), ec);
        if (ec == std::errc::no_such_file_or_directory) continue;
        if (ec) throw std::filesystem::filesystem_error("cannot list live WAL directory", large.path(), ec);
        for (const auto& item : items) {
            const auto filename = item.path().filename().string();
            if (!filename.ends_with(".wal")) continue;
            ChunkCoord coord;
            if (!ParseChunkFileStem(std::string_view(filename).substr(0U, filename.size() - 4U), geometry.dims(), &coord))
                continue;
            if (item.path() != ChunkWalPath(root, geometry, coord))
                throw std::runtime_error("feed WAL is outside its chunk directory: " + item.path().string());
            SeedFile(root, geometry, coord, epoch, features, &publication_mutex);
        }
    }
}

FeedWalPrefixIndex::Prepared FeedWalPrefixIndex::Prepare(ChunkCoord coord, std::uint64_t before,
    std::span<const std::uint8_t> bytes, std::uint8_t dims) {
    Prepared prepared;
    const auto header_size = ChunkWalHeaderBytes(dims);
    prepared.reset = before <= header_size;
    std::size_t at = 0;
    if (bytes.size() >= kWalMagicSize && std::memcmp(bytes.data(), kWalMagic, kWalMagicSize) == 0) {
        if (before != 0U || bytes.size() < header_size)
            throw std::logic_error("unexpected feed WAL header in append batch");
        at = header_size;
    }
    std::uint64_t offset = std::max<std::uint64_t>(before, header_size), previous = 0;
    while (at < bytes.size()) {
        const auto tail = bytes.subspan(at);
        const auto size = FrameSize(tail);
        if (size > tail.size() || size > std::numeric_limits<std::uint64_t>::max() - offset)
            throw std::logic_error("feed WAL append batch is truncated or oversized");
        const auto revision = Load<std::uint64_t>(tail, 4U);
        if (revision == 0U || revision <= previous)
            throw std::logic_error("feed WAL append batch revisions do not increase");
        offset += size;
        prepared.added.emplace(revision, offset);
        previous = revision;
        at += static_cast<std::size_t>(size);
    }
    auto candidate = std::make_shared<Entry>();
    std::lock_guard lock(mutex_);
    const auto [it, inserted] = entries_.try_emplace(coord, std::move(candidate));
    (void)inserted;
    prepared.entry = it->second;
    if (!prepared.reset && !prepared.entry->seeded)
        throw std::logic_error("feed WAL append requires a replayed prefix");
    if (!prepared.reset && !prepared.entry->ends.empty()) {
        if (prepared.entry->ends.rbegin()->second > before)
            throw std::logic_error("feed WAL append overlaps the recorded prefix");
        if (!prepared.added.empty() && prepared.added.begin()->first <= prepared.entry->ends.rbegin()->first)
            throw std::logic_error("feed WAL append revision overlaps the recorded prefix");
    }
    return prepared;
}

void FeedWalPrefixIndex::Commit(Prepared&& prepared) noexcept {
    if (!prepared.entry) return;
    std::lock_guard lock(mutex_);
    if (prepared.reset) prepared.entry->ends.clear();
    prepared.entry->error.clear();
    prepared.entry->seeded = true;
    ++prepared.entry->generation;
    prepared.entry->ends.merge(prepared.added);
}
void FeedWalPrefixIndex::Truncate(ChunkCoord coord, std::uint64_t boundary) noexcept {
    std::lock_guard lock(mutex_);
    const auto it = entries_.find(coord);
    if (it == entries_.end()) return;
    auto& entry = *it->second;
    ++entry.generation;
    if (boundary == 0U) {
        entries_.erase(it);
        return;
    }
    while (!entry.ends.empty() && entry.ends.rbegin()->second > boundary)
        entry.ends.erase(std::prev(entry.ends.end()));
    entry.error.clear();
}
void FeedWalPrefixIndex::Clear() noexcept { std::lock_guard lock(mutex_); entries_.clear(); }
std::vector<FeedWalPrefix> FeedWalPrefixIndex::Capture(std::uint64_t through) const {
    std::lock_guard lock(mutex_);
    std::vector<FeedWalPrefix> result;
    result.reserve(entries_.size());
    for (const auto& [coord, entry] : entries_) {
        if (!entry->error.empty()) throw std::runtime_error(entry->error);
        auto last = entry->ends.upper_bound(through);
        if (last == entry->ends.begin()) continue;
        --last;
        result.push_back({coord, entry->ends.begin()->first, last->first, last->second});
    }
    return result;
}
} // namespace chunkdb
