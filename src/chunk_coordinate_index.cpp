#include "chunk_coordinate_index.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <limits>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <streambuf>
#include <system_error>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "store_manifest.hpp"
#include "wal_writer.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {
namespace {

std::atomic<CoordinatePublicationTestHook*> publication_hook{nullptr};

class SinkBuffer final : public std::streambuf {
  public:
    explicit SinkBuffer(const AtomicFileSink& sink) : sink_(sink) {}
  private:
    std::streamsize xsputn(const char* at, std::streamsize size) override {
        sink_(std::span(reinterpret_cast<const std::uint8_t*>(at), static_cast<std::size_t>(size)));
        return size;
    }
    int_type overflow(int_type value) override {
        if (traits_type::eq_int_type(value, traits_type::eof())) return traits_type::not_eof(value);
        const auto byte = static_cast<std::uint8_t>(traits_type::to_char_type(value));
        sink_(std::span(&byte, 1U));
        return value;
    }
    const AtomicFileSink& sink_;
};

std::uint64_t StreamBytes(std::istream& input, const std::filesystem::path& path) {
    input.seekg(0, std::ios::end);
    const auto size = input.tellg();
    if (size < 0) throw std::runtime_error("failed to measure index file " + path.string());
    input.seekg(0);
    if (!input) throw std::runtime_error("failed to rewind index file " + path.string());
    return static_cast<std::uint64_t>(size);
}

struct FileChecksum { std::uint64_t bytes; crypto::Sha256Digest digest; };
FileChecksum ChecksumFile(const std::filesystem::path& path) {
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("failed to open index file " + path.string());
    const auto bytes = StreamBytes(input, path);
    return {bytes, IndexFileDigest(input, bytes)};
}

bool MatchesReplacement(const std::filesystem::path& path, const IndexInventoryEntry& entry) {
    std::error_code ec;
    const auto status = std::filesystem::symlink_status(path, ec);
    if (ec == std::errc::no_such_file_or_directory || (!ec && !std::filesystem::exists(status))) return false;
    if (ec || !std::filesystem::is_regular_file(status))
        throw std::runtime_error("invalid compaction index file " + path.string());
    const auto file = ChecksumFile(path);
    return file.bytes == entry.replacement_bytes && file.digest == entry.replacement_sha256;
}

void CopyPrefix(std::istream& input, std::uint64_t size, const AtomicFileSink& sink) {
    std::array<std::uint8_t, 4096U> buffer{};
    while (size != 0U) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(size, buffer.size()));
        input.read(reinterpret_cast<char*>(buffer.data()), static_cast<std::streamsize>(count));
        if (input.gcount() != static_cast<std::streamsize>(count))
            throw std::runtime_error("index prefix shortened during replacement");
        sink(std::span(buffer).first(count));
        size -= count;
    }
}

void RewritePrefix(const std::filesystem::path& path, std::uint64_t size) {
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("failed to open index prefix " + path.string());
    AtomicWriteStream(path, [&](const AtomicFileSink& sink) {
        CopyPrefix(input, size, sink);
        input.close();
    },
        true, true, nullptr, nullptr, false);
}

void WriteInventoryFile(const std::filesystem::path& path, const IndexInventoryHeader& header,
    std::span<const IndexInventoryEntry> entries, bool* replaced = nullptr) {
    AtomicWriteStream(path, [&](const AtomicFileSink& sink) {
        SinkBuffer buffer(sink);
        std::ostream output(&buffer);
        output.exceptions(std::ios::badbit | std::ios::failbit);
        WriteIndexInventory(output, header, entries);
    }, true, true, replaced, nullptr, false);
}


// A split leaves two runs of at least half this many coordinates. Smaller
// runs make a page visit fewer coordinates inside a changed run; larger ones
// make it examine fewer unchanged runs.
constexpr std::size_t kRunNodes = 64U;
constexpr ChunkCoord kLowestCoord{std::numeric_limits<std::int64_t>::min(),
    std::numeric_limits<std::int64_t>::min(), std::numeric_limits<std::int64_t>::min()};

void RaiseRun(CoordinateRun& run, std::uint64_t revision) noexcept {
    auto current = run.maximum_revision.load(std::memory_order_relaxed);
    while (current < revision && !run.maximum_revision.compare_exchange_weak(current, revision,
        std::memory_order_release, std::memory_order_relaxed)) {}
}

}  // namespace

CoordinateReservation::CoordinateReservation(CoordinateReservation&& other) noexcept { *this = std::move(other); }
CoordinateReservation& CoordinateReservation::operator=(CoordinateReservation&& other) noexcept {
    if (this != &other) {
        Reset();
        owner_ = std::exchange(other.owner_, nullptr);
        node_ = other.node_;
        cache_slot_ = other.cache_slot_;
        coord_ = other.coord_;
        inserted_ = other.inserted_;
        live_node_ = std::move(other.live_node_);
    }
    return *this;
}
CoordinateReservation::~CoordinateReservation() { Reset(); }
void CoordinateReservation::Reset() noexcept { if (owner_) owner_->ReleaseReservation(*this); owner_ = nullptr; }
void CoordinateReservation::Publish(bool populated, std::uint64_t revision, std::size_t before, std::size_t after,
    CoordinateStatsDelta* transaction_delta) noexcept {
    if (owner_) owner_->PublishReservation(*this, populated, revision, before, after, transaction_delta);
    owner_ = nullptr;
}

std::filesystem::path ChunkCoordinateIndex::LogPath(const LargeChunkCoord& coord) const {
    return LargeChunkDirectory(root_, coord, geometry_.dims()) / kChunkIndexFileName;
}
std::filesystem::path ChunkCoordinateIndex::StagePath(const LargeChunkCoord& coord) const {
    return LogPath(coord).string() + ".compact";
}
void ChunkCoordinateIndex::Check() const {
    if (failed()) throw std::runtime_error("coordinate index requires recovery before serving");
}

ChunkCoordinateIndex::ChunkCoordinateIndex(std::filesystem::path root, const Geometry& geometry,
    StoreId table_id, bool read_only)
    : root_(std::move(root)), geometry_(geometry), table_id_(table_id), read_only_(read_only) {
    ReserveRunSplits(1U);
    auto entry = std::move(spare_run_entries_.back());
    spare_run_entries_.pop_back();
    auto* first = free_runs_.back();
    free_runs_.pop_back();
    first->first = kLowestCoord;
    entry.key() = kLowestCoord;
    entry.mapped() = first;
    runs_.insert(std::move(entry));
    const auto path = root_ / kChunkIndexFileName;
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("missing or unreadable coordinate inventory " + path.string());
    inventory_ = ReadIndexInventory(input, StreamBytes(input, path), geometry_, table_id_, [&](const auto& entry) {
        shards_.emplace(entry.coord, Shard{.inventory = entry});
    });
    inventory_generation_.store(inventory_.generation, std::memory_order_relaxed);
    if (inventory_.compaction_pending && read_only_)
        throw std::runtime_error("coordinate compaction requires writer recovery");
    deletion_floor_.store(inventory_.retained_deletion_floor, std::memory_order_relaxed);
    maximum_recovered_revision_ = inventory_.retained_deletion_floor;
    for (auto& [coord, shard] : shards_) {
        const auto log = LogPath(coord);
        auto selected = log;
        auto cut = shard.inventory.committed_bytes;
        if (inventory_.compaction_pending) {
            shard.installed_replacement = MatchesReplacement(log, shard.inventory);
            if (!shard.installed_replacement) {
                selected = StagePath(coord);
                if (!MatchesReplacement(selected, shard.inventory))
                    throw std::runtime_error("missing checked compaction replacement " + selected.string());
            }
            cut = shard.inventory.replacement_bytes;
        }
        SharedFileInput file(selected);
        if (!file) throw std::runtime_error("missing listed coordinate log " + selected.string());
        shard.observed_bytes = StreamBytes(file, selected);
        AdmitLog(shard, selected, cut);
    }
}

void ChunkCoordinateIndex::AdmitLog(const Shard& shard, const std::filesystem::path& path, std::uint64_t cut) {
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("failed to read coordinate log " + path.string());
    const auto log = ReadChunkIndexLog(input, StreamBytes(input, path), geometry_, table_id_, shard.inventory.coord, cut);
    for (const auto& [coord, record] : log.latest) {
        if (!read_only_ && record.kind == ChunkIndexKind::kLive) retained_live_hints_.emplace(coord, record);
        maximum_recovered_revision_ = std::max(maximum_recovered_revision_, record.revision);
    }
    for (const auto& [coord, boundary] : log.empty_boundaries) {
        if (boundary.kind == ChunkIndexKind::kForget && boundary.revision > inventory_.retained_deletion_floor)
            throw std::runtime_error("coordinate forget record exceeds the retained deletion floor");
        ReserveRunSplits(1U);
        const auto [at, inserted] = coordinates_.try_emplace(coord);
        if (inserted) AttachRun(at);
        auto& node = at->second;
        node.retained_empty = boundary;
        node.revision.store(boundary.kind == ChunkIndexKind::kForget ? 0U : boundary.revision, std::memory_order_relaxed);
        if (boundary.kind == ChunkIndexKind::kDeleted) tombstones_.fetch_add(1U, std::memory_order_relaxed);
        RaiseRun(*node.run.load(std::memory_order_relaxed), node.revision.load(std::memory_order_relaxed));
        if (boundary.kind != ChunkIndexKind::kForget) any_written_.store(true, std::memory_order_relaxed);
    }
}

bool ChunkCoordinateIndex::InitializeEmpty(const std::filesystem::path& root, const Geometry& geometry,
    const StoreId& table_id) {
    const auto path = root / kChunkIndexFileName;
    if (std::filesystem::exists(path)) return false;
    std::vector<std::uint8_t> bytes;
    std::ostringstream output;
    WriteIndexInventory(output, IndexInventoryHeader{.table_id = table_id, .dims = geometry.dims()}, {});
    const auto text = output.str();
    bytes.assign(text.begin(), text.end());
    return PublishNewFile(path, bytes, "CHUNKDB_FAILPOINT_CRASH_INDEX_INVENTORY_BEFORE_PUBLISH_ONCE");
}

std::optional<StoreId> ChunkCoordinateIndex::UnpublishedEmptyIdentity(const std::filesystem::path& root,
    std::uint8_t dims) {
    const auto path = root / kChunkIndexFileName;
    if (!std::filesystem::exists(path)) return {};
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("failed to read unpublished coordinate inventory");
    std::array<std::uint8_t, 24U> prefix{};
    input.read(reinterpret_cast<char*>(prefix.data()), prefix.size());
    if (input.gcount() != static_cast<std::streamsize>(prefix.size()))
        throw std::runtime_error("unpublished coordinate inventory is truncated");
    StoreId id;
    std::copy_n(prefix.begin() + 8U, id.size(), id.begin());
    if (std::all_of(id.begin(), id.end(), [](auto byte) { return byte == 0U; }))
        throw std::runtime_error("unpublished coordinate inventory has a zero table identity");
    GeometryConfig config{1U, 1U, 1U, 1U, 1U}; config.dims = dims;
    const Geometry shape(config);
    const auto header = ReadIndexInventory(input, StreamBytes(input, path), shape, id);
    if (header.count != 0U || header.retained_deletion_floor != 0U || header.compaction_pending)
        throw std::runtime_error("unpublished coordinate inventory retains storage decisions");
    for (const auto& item : std::filesystem::directory_iterator(root)) {
        const auto name = item.path().filename().string();
        if (name == kChunkIndexFileName || name.starts_with(std::string(kChunkIndexFileName) + ".tmp.")) continue;
        if (IsStoreEntryName(name)) throw std::runtime_error("unpublished inventory has other owned storage: " + name);
    }
    return id;
}

void ChunkCoordinateIndex::PublishInventory(const IndexInventoryHeader& header, std::span<const IndexInventoryEntry> entries) {
    WriteInventoryFile(root_ / kChunkIndexFileName, header, entries);
    inventory_generation_.store(header.generation, std::memory_order_release);
}

void ChunkCoordinateIndex::CompleteRecovery() {
    if (read_only_) return;
    std::lock_guard publication(publication_mutex_);
    std::vector<IndexInventoryEntry> entries;
    entries.reserve(shards_.size());
    auto checked_unlisted = unlisted_;
    std::vector<std::pair<ChunkCoordinateNode*, ChunkIndexRecord>> boundaries;
    try {
        const auto publications = (inventory_.compaction_pending ? 1U : 0U) + (!unlisted_.empty() ? 1U : 0U);
        if (inventory_.generation > std::numeric_limits<std::uint64_t>::max() - publications)
            throw std::overflow_error("coordinate inventory generation cannot advance during recovery");
        // Reconcile every orphan before repairing even an unrelated suffix.
        for (auto& [coord, shard] : checked_unlisted) {
            const auto path = LogPath(coord);
            SharedFileInput input(path);
            if (!input) throw std::runtime_error("missing unpublished coordinate log " + path.string());
            const auto log = ReadChunkIndexLog(input, StreamBytes(input, path), geometry_, table_id_, coord);
            shard.inventory.committed_bytes = log.valid_bytes;
            for (const auto& [chunk, boundary] : log.empty_boundaries) {
                if (boundary.kind == ChunkIndexKind::kForget)
                    throw std::runtime_error("unpublished forget record has no inventory decision");
                std::lock_guard lock(mutex_);
                const auto at = coordinates_.find(chunk);
                if (at == coordinates_.end() || at->second.revision.load(std::memory_order_acquire) < boundary.revision ||
                    (at->second.revision.load(std::memory_order_relaxed) == boundary.revision &&
                        at->second.populated.load(std::memory_order_relaxed)))
                    throw std::runtime_error("unpublished empty boundary lacks its committed artifact");
                boundaries.emplace_back(&at->second, boundary);
            }
        }
        for (auto& [coord, shard] : shards_) {
            auto entry = shard.inventory;
            if (inventory_.compaction_pending) {
                if (!shard.installed_replacement) {
                    if (const auto error = ReplaceAtomicFile(StagePath(coord), LogPath(coord)); error)
                        throw std::system_error(error, "failed to install decided coordinate compaction");
                }
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_REPLACE_ONCE");
                SyncDirectoryPath(LogPath(coord).parent_path());
                entry.committed_bytes = entry.replacement_bytes;
                entry.replacement_bytes = 0U;
                entry.replacement_sha256 = {};
            } else if (shard.observed_bytes > entry.committed_bytes) {
                RewritePrefix(LogPath(coord), entry.committed_bytes);
                shard.observed_bytes = entry.committed_bytes;
            }
            entries.push_back(entry);
        }
        if (inventory_.compaction_pending) {
            auto finished = inventory_;
            finished.compaction_pending = false;
            finished.compaction_through = 0U;
            ++finished.generation;
            PublishInventory(finished, entries);
            inventory_ = finished;
            std::size_t at = 0U;
            for (auto& [coord, shard] : shards_) { (void)coord; shard.inventory = entries[at++]; }
        }
        if (!unlisted_.empty()) {
            auto adopted = shards_;
            for (const auto& [coord, shard] : checked_unlisted) adopted.emplace(coord, shard);
            // All orphan decisions are checked before any of them is repaired.
            for (const auto& [coord, shard] : checked_unlisted) {
                if (shard.observed_bytes > shard.inventory.committed_bytes)
                    RewritePrefix(LogPath(coord), shard.inventory.committed_bytes);
                SyncFilePath(LogPath(coord));
                SyncDirectoryPath(LogPath(coord).parent_path());
            }
            entries.clear(); entries.reserve(adopted.size());
            for (const auto& [coord, shard] : adopted) { (void)coord; entries.push_back(shard.inventory); }
            auto decision = inventory_; decision.count = adopted.size(); ++decision.generation;
            PublishInventory(decision, entries);
            shards_.swap(adopted);
            inventory_ = decision;
            {
                std::lock_guard lock(mutex_);
                for (const auto& [node, boundary] : boundaries) {
                    const auto revision = node->revision.load(std::memory_order_relaxed);
                    const bool was_tombstone = node->IsRetainedTombstone(revision);
                    node->retained_empty = boundary;
                    const bool is_tombstone = node->IsRetainedTombstone(revision);
                    if (is_tombstone && !was_tombstone) tombstones_.fetch_add(1U, std::memory_order_relaxed);
                    if (was_tombstone && !is_tombstone) tombstones_.fetch_sub(1U, std::memory_order_relaxed);
                }
            }
            unlisted_.clear();
        }
        // A final inventory no longer depends on these owned staging names.
        for (const auto& [coord, shard] : shards_) {
            (void)shard;
            const auto stage = StagePath(coord);
            if (std::filesystem::remove(stage)) SyncDirectoryPath(stage.parent_path());
        }
        for (const auto& path : count_temporaries_) {
            if (std::filesystem::remove(path)) SyncDirectoryPath(path.parent_path());
        }
        count_temporaries_.clear();
        recovered_count_records_.clear();
    } catch (const std::exception&) { failed_.store(true, std::memory_order_release); throw; }
}

void ChunkCoordinateIndex::AdmitUnlistedLog(const LargeChunkCoord& coord) {
    if (shards_.contains(coord) || unlisted_.contains(coord)) return;
    const auto path = LogPath(coord);
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("failed to read unpublished coordinate log " + path.string());
    const auto size = StreamBytes(input, path);
    const auto checked = ReadChunkIndexLog(input, size, geometry_, table_id_, coord);
    unlisted_.emplace(coord, Shard{.inventory = {.coord = coord, .committed_bytes = checked.valid_bytes},
        .observed_bytes = size});
    for (const auto& [chunk, record] : checked.latest) {
        if (!read_only_ && record.kind == ChunkIndexKind::kLive) retained_live_hints_.emplace(chunk, record);
        maximum_recovered_revision_ = std::max(maximum_recovered_revision_, record.revision);
    }
}

void ChunkCoordinateIndex::AdmitCount(const std::filesystem::path& path, const ChunkCoord& coord) {
    recovered_count_records_.emplace(coord, ReadChunkCountRecord(path, geometry_, table_id_, coord));
}

void ChunkCoordinateIndex::AdmitCountTemporary(std::filesystem::path path) {
    count_temporaries_.push_back(std::move(path));
}

void ChunkCoordinateIndex::ObserveRecovered(const ChunkCoord& coord, const ChunkState& state) {
    if (state.written != (state.version != 0U))
        throw std::invalid_argument("recovered coordinate has an inconsistent producing identity");
    const auto count = static_cast<std::uint32_t>(PresentBlockCount(state.presence_bitmap));
    for (const auto* records : {&retained_live_hints_, &recovered_count_records_}) {
        const auto hint = records->find(coord);
        if (hint != records->end() && hint->second.present_blocks && hint->second.revision == state.version &&
            (*hint->second.present_blocks != count || hint->second.commit_time_ms != state.commit_time_ms))
            throw std::runtime_error("coordinate index present-block count or producing time disagrees with the chunk");
    }
    ObserveRecoveredIdentity({coord, state.version,
        count != 0U || ChunkColumnsPopulated(geometry_, state.chunk_columns.get()), count});
}

void ChunkCoordinateIndex::ObserveRecoveredIdentity(const RecoveredCoordinateIdentity& state) {
    const auto& [coord, revision, populated, count] = state;
    if ((revision == 0U && populated) || (!populated && count != 0U))
        throw std::invalid_argument("recovered coordinate has inconsistent population");
    std::lock_guard lock(mutex_);
    ReserveRunSplits(1U);
    const auto [at, inserted] = coordinates_.try_emplace(coord);
    if (inserted) AttachRun(at);
    auto& node = at->second;
    const auto legacy = retained_live_hints_.find(coord);
    const auto saved = recovered_count_records_.find(coord);
    node.has_count_file = saved != recovered_count_records_.end();
    node.rewrite_count_file = node.has_count_file && saved->second.revision > revision;
    if (node.retained_empty && revision <= node.retained_empty->revision) {
        if (revision == node.retained_empty->revision && populated)
            throw std::runtime_error("committed empty boundary conflicts with a populated chunk");
        return;
    }
    if (revision == 0U) {
        if (!node.retained_empty) {
            present_blocks_.fetch_sub(node.present_blocks.load(std::memory_order_relaxed), std::memory_order_relaxed);
            populated_.erase(coord);
            populated_stats_count_ = populated_.size();
            DetachRun(node);
            coordinates_.erase(at);
        }
        return;
    }
    if (node.IsRetainedTombstone(node.revision.load(std::memory_order_relaxed)))
        tombstones_.fetch_sub(1U, std::memory_order_relaxed);
    node.populated.store(populated, std::memory_order_relaxed);
    const auto before = node.present_blocks.exchange(count, std::memory_order_relaxed);
    PublishPresentBlockDelta(static_cast<std::int64_t>(count) - before);
    const auto remember = [&](const ChunkIndexRecord& record) {
        if (record.present_blocks && record.revision <= revision && record.revision >= node.checkpoint_count_revision) {
            node.checkpoint_count_revision = record.revision;
            node.checkpoint_blocks = *record.present_blocks;
        }
    };
    if (legacy != retained_live_hints_.end()) remember(legacy->second);
    if (node.has_count_file) remember(saved->second);
    node.revision.store(revision, std::memory_order_release);
    RaiseRun(*node.run.load(std::memory_order_relaxed), revision);
    any_written_.store(true, std::memory_order_release);
    if (populated) populated_.insert(coord);
    else populated_.erase(coord);
    populated_stats_count_ = populated_.size();
    maximum_recovered_revision_ = std::max(maximum_recovered_revision_, revision);
}

void ChunkCoordinateIndex::RefreshReadOnly(std::span<const RecoveredCoordinateIdentity> updates,
    const ChunkCoordinateIndex& retained, const std::function<void()>& validate) {
    if (!read_only_ || !retained.read_only_) throw std::logic_error("incremental refresh requires a read-only index");
    std::map<ChunkCoord, ChunkCoordinateNode> nodes;
    std::set<ChunkCoord> populated;
    auto highest = maximum_recovered_revision_;
    for (const auto& update : updates) {
        if ((update.revision == 0U && update.populated) || (!update.populated && update.present_blocks != 0U))
            throw std::invalid_argument("recovered coordinate has inconsistent population");
        auto& node = nodes.try_emplace(update.coord).first->second;
        node.retained_empty = retained.EmptyBoundary(update.coord);
        auto revision = update.revision;
        auto live = update.populated;
        if (node.retained_empty && revision <= node.retained_empty->revision) {
            if (revision == node.retained_empty->revision && live)
                throw std::runtime_error("committed empty boundary conflicts with a populated chunk");
            revision = node.retained_empty->kind == ChunkIndexKind::kForget ? 0U : node.retained_empty->revision;
            live = false;
        }
        node.revision.store(revision, std::memory_order_relaxed);
        node.populated.store(live, std::memory_order_relaxed);
        node.present_blocks.store(live ? update.present_blocks : 0U, std::memory_order_relaxed);
        if (live) populated.insert(update.coord);
        else populated.erase(update.coord);
        highest = std::max(highest, revision);
    }
    validate();
    // Node handles and reserved run splits make this publication
    // allocation-free. Page readers take the same lock and cannot observe
    // half of a multi-coordinate refresh.
    std::lock_guard lock(mutex_);
    // A split takes a run above kRunNodes down to two of about half, so each
    // run splits once and then once per kRunNodes / 2 further insertions.
    ReserveRunSplits(std::min(nodes.size(), runs_.size() + nodes.size() / (kRunNodes / 2U) + 1U));
    std::int64_t delta = 0;
    std::int64_t tombstone_delta = 0;
    for (auto at = nodes.begin(); at != nodes.end();) {
        const auto coord = at->first;
        populated_.erase(coord);
        if (const auto old = coordinates_.find(coord); old != coordinates_.end()) {
            delta -= old->second.present_blocks.load(std::memory_order_relaxed);
            tombstone_delta -= old->second.IsRetainedTombstone(old->second.revision.load(std::memory_order_relaxed));
            DetachRun(old->second);
            coordinates_.erase(old);
        }
        auto node = nodes.extract(at++);
        if (node.mapped().revision.load(std::memory_order_relaxed) != 0U || node.mapped().retained_empty) {
            delta += node.mapped().present_blocks.load(std::memory_order_relaxed);
            tombstone_delta += node.mapped().IsRetainedTombstone(node.mapped().revision.load(std::memory_order_relaxed));
            const auto inserted = coordinates_.insert(std::move(node)).position;
            AttachRun(inserted);
        }
    }
    populated_.merge(populated);
    populated_stats_count_ = populated_.size();
    PublishPresentBlockDelta(delta);
    if (tombstone_delta != 0) tombstones_.fetch_add(static_cast<std::uint64_t>(tombstone_delta), std::memory_order_relaxed);
    maximum_recovered_revision_ = highest;
    if (highest != 0U) any_written_.store(true, std::memory_order_release);
    deletion_floor_.store(retained.retained_deletion_floor(), std::memory_order_release);
    inventory_generation_.store(retained.inventory_generation(), std::memory_order_release);
}

ChunkCoordinateNode* ChunkCoordinateIndex::Find(const ChunkCoord& coord) {
    Check();
    std::lock_guard lock(mutex_);
    const auto at = coordinates_.find(coord);
    return at == coordinates_.end() ? nullptr : &at->second;
}

bool ChunkCoordinateIndex::IsPopulationCandidate(const ChunkCoord& coord) const {
    Check();
    std::lock_guard lock(mutex_);
    return populated_.contains(coord);
}

CoordinateReservation ChunkCoordinateIndex::Prepare(const ChunkCoord& coord, ChunkCoordinateNode** cache_slot) {
    Check();
    CoordinateReservation reservation;
    reservation.owner_ = this;
    reservation.coord_ = coord;
    reservation.cache_slot_ = cache_slot;
    if (*cache_slot == nullptr) {
        std::lock_guard lock(mutex_);
        ReserveRunSplits(1U);
        const auto [at, inserted] = coordinates_.try_emplace(coord);
        if (inserted) AttachRun(at);
        reservation.inserted_ = inserted;
        *cache_slot = &at->second;
    }
    reservation.node_ = *cache_slot;
    if (!reservation.node_->populated.load(std::memory_order_acquire)) {
        std::set<ChunkCoord> staging;
        staging.insert(coord);
        reservation.live_node_ = staging.extract(staging.begin());
    }
    return reservation;
}

void ChunkCoordinateIndex::ReleaseReservation(CoordinateReservation& reservation) noexcept {
    if (!reservation.inserted_) return;
    std::lock_guard lock(mutex_);
    if (reservation.node_->revision.load(std::memory_order_relaxed) != 0U) std::terminate();
    *reservation.cache_slot_ = nullptr;
    DetachRun(*reservation.node_);
    coordinates_.erase(reservation.coord_);
}

void ChunkCoordinateIndex::PublishReservation(CoordinateReservation& reservation, bool populated,
    std::uint64_t revision, std::size_t before, std::size_t after, CoordinateStatsDelta* transaction_delta) noexcept {
    if (revision == 0U) std::terminate();
    const auto previous_revision = reservation.node_->revision.load(std::memory_order_relaxed);
    if (revision <= previous_revision) std::terminate();
    const bool previous = reservation.node_->populated.load(std::memory_order_relaxed);
    // The revision and its run go first: a snapshot page that finds a
    // coordinate no longer populated under the index lock also finds the
    // revision that emptied it (SnapshotPage). The store and the run load
    // pair with SplitRun's run store and revision load: either the split
    // reads this revision or this write raises the run the split moved the
    // coordinate to.
    reservation.node_->revision.store(revision, std::memory_order_seq_cst);
    RaiseRun(*reservation.node_->run.load(std::memory_order_seq_cst), revision);
    const auto publish_count = [&] {
        if (!previous && previous_revision != 0U && reservation.node_->IsRetainedTombstone(previous_revision)) {
            if (transaction_delta) --transaction_delta->tombstones;
            else tombstones_.fetch_sub(1U, std::memory_order_relaxed);
        }
        if (before == after) return;
        reservation.node_->present_blocks.store(static_cast<std::uint32_t>(after), std::memory_order_relaxed);
        const auto delta = static_cast<std::int64_t>(after) - static_cast<std::int64_t>(before);
        if (transaction_delta) transaction_delta->present_blocks += delta;
        else PublishPresentBlockDelta(delta);
    };
    if (previous != populated) {
        {
            std::lock_guard lock(mutex_);
            if (populated) {
                if (reservation.live_node_.empty() || !populated_.insert(std::move(reservation.live_node_)).inserted)
                    std::terminate();
            } else populated_.erase(reservation.coord_);
            reservation.node_->populated.store(populated, std::memory_order_relaxed);
            const auto delta = populated ? 1 : -1;
            if (transaction_delta) transaction_delta->chunks += delta;
            else populated_stats_count_ += static_cast<std::uint64_t>(delta);
            publish_count();
        }
        if (auto* hook = publication_hook.load(std::memory_order_acquire)) hook->AfterPopulationChange(reservation.coord_);
    } else publish_count();
    if (previous_revision == 0U) any_written_.store(true, std::memory_order_release);
}

void ChunkCoordinateIndex::ReserveRunSplits(std::size_t splits) {
    if (spare_run_entries_.size() < splits) spare_run_entries_.reserve(splits);
    while (spare_run_entries_.size() < splits) {
        Runs staging;
        staging.emplace(ChunkCoord{}, nullptr);
        spare_run_entries_.push_back(staging.extract(staging.begin()));
    }
    while (free_runs_.size() < splits) {
        // Every run can return to the free list without allocating.
        free_runs_.reserve(run_storage_.size() + 1U);
        free_runs_.push_back(&run_storage_.emplace_back());
    }
}

void ChunkCoordinateIndex::AttachRun(Coordinates::iterator at) noexcept {
    const auto run = std::prev(runs_.upper_bound(at->first));
    at->second.run.store(run->second, std::memory_order_seq_cst);
    RaiseRun(*run->second, at->second.revision.load(std::memory_order_seq_cst));
    if (++run->second->nodes > kRunNodes) SplitRun(run);
}

void ChunkCoordinateIndex::DetachRun(ChunkCoordinateNode& node) noexcept {
    auto* run = node.run.load(std::memory_order_relaxed);
    if (--run->nodes != 0U || run == runs_.begin()->second) return;
    // The previous run's range absorbs this empty one.
    runs_.erase(run->first);
    free_runs_.push_back(run);
}

void ChunkCoordinateIndex::SplitRun(Runs::iterator run) noexcept {
    const auto next = std::next(run);
    auto at = coordinates_.lower_bound(run->first);
    std::advance(at, static_cast<std::ptrdiff_t>(run->second->nodes / 2U));
    auto* upper = free_runs_.back();
    free_runs_.pop_back();
    upper->maximum_revision.store(0U, std::memory_order_relaxed);
    upper->first = at->first;
    upper->nodes = 0U;
    std::uint64_t maximum = 0U;
    for (; at != coordinates_.end() && (next == runs_.end() || at->first < next->first); ++at) {
        at->second.run.store(upper, std::memory_order_seq_cst);
        maximum = std::max(maximum, at->second.revision.load(std::memory_order_seq_cst));
        ++upper->nodes;
    }
    RaiseRun(*upper, maximum);
    // The lower run keeps its maximum: an upper bound stays one.
    run->second->nodes -= upper->nodes;
    auto entry = std::move(spare_run_entries_.back());
    spare_run_entries_.pop_back();
    entry.key() = upper->first;
    entry.mapped() = upper;
    runs_.insert(std::move(entry));
}

template <class Visit>
bool ChunkCoordinateIndex::WalkChanged(bool has_from, const ChunkCoord& from, bool inclusive, std::uint64_t since,
    std::size_t budget, ChunkCoord& resume, const ChunkCoord* until, Visit&& visit) const {
    const auto stop = [&](const ChunkCoord& coord) { resume = coord; return true; };
    auto run = has_from ? std::prev(runs_.upper_bound(from)) : runs_.begin();
    std::size_t examined = 0U;
    for (bool first = true; run != runs_.end(); ++run, first = false) {
        const auto next = std::next(run);
        // A run that starts past `until` ends the walk; one that crosses it
        // is walked up to it.
        if (!first && until != nullptr && *until < run->first) return false;
        if (!first && examined++ >= budget) return stop(run->first);
        if (run->second->maximum_revision.load(std::memory_order_acquire) <= since) continue;
        auto at = !first || !has_from ? coordinates_.lower_bound(run->first)
            : inclusive ? coordinates_.lower_bound(from) : coordinates_.upper_bound(from);
        for (; at != coordinates_.end() && (next == runs_.end() || at->first < next->first); ++at) {
            if (until != nullptr && *until < at->first) return false;
            if (examined++ >= budget) return stop(at->first);
            if (at->second.revision.load(std::memory_order_acquire) <= since) continue;
            if (!visit(at->first)) return stop(at->first);
        }
    }
    return false;
}

CoordinatePage ChunkCoordinateIndex::Page(bool has_cursor, const ChunkCoord& cursor, std::size_t limit,
    std::optional<std::uint64_t> since, const ChunkCoord* until) const {
    Check();
    if (limit == 0U || limit > kMaxChunkScanLimit + 1U) throw std::invalid_argument("invalid coordinate scan limit");
    if (since && *since < retained_deletion_floor())
        throw std::invalid_argument("tombstone_history_lost: requested revision is below retained deletion floor");
    CoordinatePage page;
    if (until != nullptr && has_cursor && !(cursor < *until)) return page;
    page.coords.reserve(limit);
    std::lock_guard lock(mutex_);
    if (since) {
        ChunkCoord resume{};
        (void)WalkChanged(has_cursor, cursor, false, *since, std::numeric_limits<std::size_t>::max(), resume, until,
            [&](const ChunkCoord& coord) {
                if (page.coords.size() == limit) { page.more = true; return false; }
                page.coords.push_back(coord);
                return true;
            });
    } else {
        auto at = has_cursor ? populated_.upper_bound(cursor) : populated_.begin();
        const auto stop = until != nullptr ? populated_.upper_bound(*until) : populated_.end();
        for (; at != stop; ++at) {
            if (page.coords.size() == limit) { page.more = true; break; }
            page.coords.push_back(*at);
        }
    }
    return page;
}

void SetCoordinatePublicationTestHook(CoordinatePublicationTestHook* hook) noexcept {
    publication_hook.store(hook, std::memory_order_release);
}

CoordinatePage ChunkCoordinateIndex::SnapshotPage(bool has_cursor, const ChunkCoord& cursor, std::size_t limit,
    std::uint64_t snapshot, const ChunkCoord* until) const {
    Check();
    if (limit == 0U || limit > kMaxChunkScanLimit + 1U) throw std::invalid_argument("invalid coordinate scan limit");
    CoordinatePage page;
    if (until != nullptr && has_cursor && !(cursor < *until)) return page;
    page.coords.reserve(limit);
    // Populated at the snapshot: populated now, or changed after it. Once
    // true for a fixed snapshot this stays true (revisions only grow), so
    // the walk can release the lock between batches, letting writers publish,
    // and resume where it stopped. Within one batch both sets are read under
    // the lock that a write emptying a coordinate takes after it published
    // the revision and raised its run.
    constexpr std::size_t kBatchNodes = 256U;
    bool has_from = has_cursor;
    ChunkCoord from = cursor;
    bool inclusive = false;
    std::vector<ChunkCoord> changed;
    changed.reserve(limit + 1U);
    for (;;) {
        std::lock_guard lock(mutex_);
        changed.clear();
        const auto wanted = limit + 1U - page.coords.size();
        ChunkCoord stop{};
        const bool stopped = WalkChanged(has_from, from, inclusive, snapshot, kBatchNodes, stop, until,
            [&](const ChunkCoord& coord) {
                if (changed.size() == wanted) return false;
                changed.push_back(coord);
                return true;
            });
        // Every coordinate before `stop` is decided: merge the populated ones.
        auto live = !has_from ? populated_.begin()
            : inclusive ? populated_.lower_bound(from) : populated_.upper_bound(from);
        auto change = changed.begin();
        for (;;) {
            const bool has_live = live != populated_.end() && (!stopped || *live < stop) &&
                (until == nullptr || !(*until < *live));
            const bool has_change = change != changed.end();
            if (!has_live && !has_change) break;
            ChunkCoord next;
            if (has_live && (!has_change || !(*change < *live))) {
                next = *live;
                if (has_change && *change == *live) ++change;
                ++live;
            } else next = *change++;
            if (page.coords.size() == limit) { page.more = true; return page; }
            page.coords.push_back(next);
        }
        if (!stopped) return page;
        has_from = true;
        from = stop;
        inclusive = true;
    }
}

bool ChunkCoordinateIndex::FirstCoordinateFrom(const ChunkCoord& from, ChunkCoord* found) const {
    Check();
    std::lock_guard lock(mutex_);
    const auto at = coordinates_.lower_bound(from);
    if (at == coordinates_.end()) return false;
    *found = at->first;
    return true;
}

std::optional<ChunkIndexRecord> ChunkCoordinateIndex::EmptyBoundary(const ChunkCoord& coord) const {
    Check();
    std::lock_guard lock(mutex_);
    const auto at = coordinates_.find(coord);
    return at == coordinates_.end() ? std::nullopt : at->second.retained_empty;
}

std::vector<RecoveredCoordinateIdentity> ChunkCoordinateIndex::CurrentIdentities(
    bool has_cursor, const ChunkCoord& cursor) const {
    Check();
    std::vector<RecoveredCoordinateIdentity> page;
    page.reserve(kMaxChunkScanLimit);
    std::lock_guard lock(mutex_);
    auto at = has_cursor ? coordinates_.upper_bound(cursor) : coordinates_.begin();
    for (; at != coordinates_.end() && page.size() < kMaxChunkScanLimit; ++at) {
        const auto revision = at->second.revision.load(std::memory_order_acquire);
        if (revision != 0U)
            page.push_back({at->first, revision, at->second.populated.load(std::memory_order_acquire)});
    }
    return page;
}

std::uint64_t ChunkCoordinateIndex::CurrentRevision(const ChunkCoord& coord) const {
    Check();
    std::lock_guard lock(mutex_);
    const auto at = coordinates_.find(coord);
    return at == coordinates_.end() ? 0U : at->second.revision.load(std::memory_order_acquire);
}

std::optional<ChunkCoord> ChunkCoordinateIndex::LastIdentity() const {
    Check();
    std::lock_guard lock(mutex_);
    if (coordinates_.empty()) return std::nullopt;
    return coordinates_.rbegin()->first;
}

std::vector<RecoveredCoordinateIdentity> ChunkCoordinateIndex::IndexBuildPage(
    const std::optional<ChunkCoord>& cursor, const ChunkCoord& last) const {
    Check();
    constexpr std::size_t kPage = 256U;
    std::vector<RecoveredCoordinateIdentity> page;
    page.reserve(kPage);
    std::lock_guard lock(mutex_);
    auto at = cursor ? coordinates_.upper_bound(*cursor) : coordinates_.begin();
    for (; at != coordinates_.end() && !(last < at->first) && page.size() < kPage; ++at) {
        page.push_back({at->first, at->second.revision.load(std::memory_order_acquire),
            at->second.populated.load(std::memory_order_acquire)});
    }
    return page;
}

CoordinatePage ChunkCoordinateIndex::CurrentPage(bool has_cursor, const ChunkCoord& cursor, std::size_t limit) const {
    Check();
    if (limit == 0U || limit > kMaxChunkScanLimit) throw std::invalid_argument("invalid current coordinate page limit");
    CoordinatePage page;
    page.coords.reserve(limit);
    std::lock_guard lock(mutex_);
    auto at = has_cursor ? coordinates_.upper_bound(cursor) : coordinates_.begin();
    for (; at != coordinates_.end(); ++at) {
        if (at->second.revision.load(std::memory_order_acquire) == 0U) continue;
        if (page.coords.size() == limit) { page.more = true; break; }
        page.coords.push_back(at->first);
    }
    return page;
}

bool ChunkCoordinateIndex::PublishTombstone(const ChunkIndexRecord& record) {
    return PublishTombstones(std::span(&record, 1U)) != 0U;
}

std::size_t ChunkCoordinateIndex::PublishTombstones(std::span<const ChunkIndexRecord> records) {
    Check();
    std::lock_guard publication(publication_mutex_);
    std::vector<const ChunkIndexRecord*> added;
    std::vector<ChunkCoordinateNode*> nodes;
    added.reserve(records.size());
    nodes.reserve(records.size());
    for (const auto& record : records) {
        if (auto* const node = PrepareTombstone(record)) {
            added.push_back(&record);
            nodes.push_back(node);
        }
    }
    if (added.empty()) return 0U;
    AppendRecords(added);
    {
        std::lock_guard lock(mutex_);
        for (std::size_t i = 0U; i < added.size(); ++i) {
            if (!nodes[i]->IsRetainedTombstone(added[i]->revision)) tombstones_.fetch_add(1U, std::memory_order_relaxed);
            nodes[i]->retained_empty = *added[i];
        }
    }
    for (std::size_t i = 0U; i < added.size(); ++i) {
        retained_live_hints_.erase(added[i]->coord);
        nodes[i]->checkpoint_count_revision = added[i]->revision;
        nodes[i]->checkpoint_blocks = 0U;
    }
    return added.size();
}

ChunkCoordinateNode* ChunkCoordinateIndex::PrepareTombstone(const ChunkIndexRecord& record) {
    if (read_only_ || record.kind != ChunkIndexKind::kDeleted || record.present_blocks)
        throw std::invalid_argument("only a writer may retain an empty chunk boundary");
    if (record.schema_version > geometry_.layout().schema().version)
        throw std::invalid_argument("collection boundary schema is newer than the table");
    ChunkCoordinateNode* node;
    std::optional<ChunkIndexRecord> previous;
    bool already_retained = false;
    {
        std::lock_guard lock(mutex_);
        const auto at = coordinates_.find(record.coord);
        if (at == coordinates_.end() || at->second.revision.load(std::memory_order_acquire) != record.revision ||
            at->second.populated.load(std::memory_order_relaxed))
            throw std::logic_error("collection boundary is not the committed empty coordinate");
        node = &at->second;
        previous = node->retained_empty;
        if (node->retained_empty) {
            const auto& old = *node->retained_empty;
            if (old.revision > record.revision || (old.revision == record.revision &&
                old.commit_time_ms != record.commit_time_ms))
                throw std::runtime_error("collection boundary conflicts with its retained identity");
            already_retained = old.kind == ChunkIndexKind::kDeleted && old.revision == record.revision;
        }
    }
    const auto live = retained_live_hints_.find(record.coord);
    if (live != retained_live_hints_.end() && (!previous || live->second.revision > previous->revision)) {
        previous = live->second;
        already_retained = false;
    }
    if (already_retained) return nullptr;
    ValidateChunkIndexTransition(record, previous ? &*previous : nullptr);
    return node;
}

void ChunkCoordinateIndex::RemoveCheckpointCounts(std::span<const ChunkIndexRecord> records) {
    const ScopedDurabilitySync count_sync(nullptr);
    std::set<std::filesystem::path> directories;
    std::vector<ChunkCoordinateNode*> removed;
    for (const auto& record : records) {
        auto* const node = Find(record.coord);
        if (!node || !node->has_count_file) continue;
        const auto path = ChunkCountPath(root_, geometry_, record.coord);
        std::filesystem::remove(path);
        directories.insert(path.parent_path());
        removed.push_back(node);
    }
    for (const auto& directory : directories) SyncDirectoryPath(directory);
    for (auto* const node : removed) {
        node->has_count_file = false;
        node->rewrite_count_file = false;
    }
}

void ChunkCoordinateIndex::RemoveCheckpointCount(const ChunkCoord& coord, ChunkCoordinateNode* node) {
    if (!node) node = Find(coord);
    if (!node || !node->has_count_file) return;
    const auto path = ChunkCountPath(root_, geometry_, coord);
    const ScopedDurabilitySync count_sync(nullptr);
    std::filesystem::remove(path);
    SyncDirectoryPath(path.parent_path());
    node->has_count_file = false;
    node->rewrite_count_file = false;
}

void ChunkCoordinateIndex::PublishCheckpointCount(ChunkCoordinateNode& node, const ChunkIndexRecord& record) {
    Check();
    if (read_only_ || record.kind != ChunkIndexKind::kLive || !record.present_blocks ||
        !node.NeedsCheckpointCount(record.revision, *record.present_blocks))
        throw std::logic_error("invalid checkpoint count publication");
    const auto large = geometry_.ChunkToLarge(record.coord);
    auto bytes = SerializeChunkIndexHeader({table_id_, geometry_.dims(), large});
    const auto encoded = SerializeChunkIndexRecord(record, geometry_, large);
    bytes.insert(bytes.end(), encoded.begin(), encoded.end());
    bool replaced = false;
    try {
        // Only this derived file is being published. The image is already
        // durable and its WAL stays in place if this checkpoint fails.
        const ScopedDurabilitySync count_sync(nullptr);
        AtomicWrite(ChunkCountPath(root_, geometry_, record.coord), bytes, true, true, &replaced,
            nullptr, false, [] {
                if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_COUNT_BEFORE_REPLACE_ENOSPC_ONCE"))
                    throw std::system_error(ENOSPC, std::generic_category(), "coordinate count publication");
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_COUNT_BEFORE_REPLACE_ONCE");
            }, nullptr, true, {}, "CHUNKDB_FAILPOINT_COUNT_DIR_SYNC_EIO_ONCE");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_COUNT_AFTER_PUBLISH_ONCE");
    } catch (const std::exception&) {
        if (replaced) {
            node.has_count_file = true;
            node.rewrite_count_file = true;
        }
        throw;
    }
    node.checkpoint_count_revision = record.revision;
    node.checkpoint_blocks = *record.present_blocks;
    node.has_count_file = true;
    node.rewrite_count_file = false;
}

void ChunkCoordinateIndex::AppendRecords(std::span<const ChunkIndexRecord* const> records) {
    std::map<LargeChunkCoord, std::vector<std::uint8_t>> appends;
    for (const auto* record : records) {
        const auto large = geometry_.ChunkToLarge(record->coord);
        const auto encoded = SerializeChunkIndexRecord(*record, geometry_, large);
        auto& bytes = appends[large];
        bytes.insert(bytes.end(), encoded.begin(), encoded.end());
    }
    auto next = shards_;
    std::set<LargeChunkCoord> created;
    for (const auto& [large, bytes] : appends) {
        auto [at, inserted] = next.try_emplace(large);
        auto& shard = at->second;
        const auto log_path = LogPath(large);
        if (inserted) {
            if (std::filesystem::exists(log_path))
                throw std::runtime_error("unlisted coordinate log requires recovery before publication");
            created.insert(large);
            shard.inventory = {.coord = large,
                .committed_bytes = SerializeChunkIndexHeader({table_id_, geometry_.dims(), large}).size()};
        } else if (std::filesystem::file_size(log_path) != shard.inventory.committed_bytes) {
            throw std::runtime_error("coordinate log has an unpublished append requiring recovery");
        }
        if (shard.inventory.committed_bytes > std::numeric_limits<std::uint64_t>::max() - bytes.size())
            throw std::overflow_error("coordinate log byte count overflows");
        shard.inventory.committed_bytes += bytes.size();
        shard.observed_bytes = shard.inventory.committed_bytes;
    }
    auto decision = inventory_;
    decision.count = next.size();
    if (decision.generation == std::numeric_limits<std::uint64_t>::max())
        throw std::overflow_error("coordinate inventory generation cannot advance");
    ++decision.generation;
    std::vector<IndexInventoryEntry> entries;
    entries.reserve(next.size());
    for (const auto& [coord, item] : next) { (void)coord; entries.push_back(item.inventory); }
    bool log_changed = false;
    try {
        for (const auto& append : appends) {
            const auto& large = append.first;
            const auto& bytes = append.second;
            const auto log_path = LogPath(large);
            EnsureDirectoryPathExists(log_path.parent_path(), true);
            if (created.contains(large)) {
                const auto header = SerializeChunkIndexHeader({table_id_, geometry_.dims(), large});
                bool replaced = false;
                try {
                    AtomicWriteStream(log_path, [&](const AtomicFileSink& sink) { sink(header); sink(bytes); },
                        true, true, &replaced, nullptr, false);
                } catch (const std::exception&) {
                    log_changed = log_changed || replaced;
                    throw;
                }
                log_changed = true;
            } else {
                WalAppendStream output(log_path, std::ios::binary | std::ios::app);
                if (!output.is_open()) throw BuildWalOpenError(log_path, output.error());
                log_changed = true;
                output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size())).flush();
                if (!output.good()) throw std::runtime_error("failed to append coordinate record " + log_path.string());
                output.close();
                if (!output.good()) throw std::runtime_error("failed to close coordinate log " + log_path.string());
                SyncFilePath(log_path);
            }
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_AFTER_LOG_SYNC_ONCE");
        PublishInventory(decision, entries);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_AFTER_INVENTORY_PUBLISH_ONCE");
        shards_.swap(next);
        inventory_ = decision;
    } catch (const std::exception&) {
        if (log_changed) failed_.store(true, std::memory_order_release);
        throw;
    }
}

void ChunkCoordinateIndex::Compact(std::uint64_t before, std::uint64_t completed_frontier) {
    Check();
    if (read_only_) throw std::invalid_argument("tombstone compaction requires a writer");
    const auto bounds = ComputeTombstoneCompactionBounds(before, completed_frontier, retained_deletion_floor());
    if (!bounds || bounds->through == 0U) return;
    std::lock_guard publication(publication_mutex_);
    auto pending = inventory_;
    if (pending.generation > std::numeric_limits<std::uint64_t>::max() - 2U)
        throw std::overflow_error("coordinate inventory generation cannot complete compaction");
    ++pending.generation;
    pending.compaction_pending = true;
    pending.compaction_through = bounds->through;
    pending.retained_deletion_floor = bounds->retained_deletion_floor;
    auto replacements = shards_;
    try {
        for (auto& [coord, shard] : replacements) {
            const auto path = LogPath(coord);
            SharedFileInput input(path);
            if (!input) throw std::runtime_error("missing coordinate log before compaction " + path.string());
            const auto size = StreamBytes(input, path);
            if (size != shard.inventory.committed_bytes)
                throw std::runtime_error("unpublished coordinate suffix prevents compaction");
            const auto checked = ReadChunkIndexLog(input, size, geometry_, table_id_, coord, shard.inventory.committed_bytes);
            const auto header = SerializeChunkIndexHeader({table_id_, geometry_.dims(), coord});
            AtomicWriteStream(StagePath(coord), [&](const AtomicFileSink& sink) {
                sink(header);
                const auto emit = [&](const ChunkIndexRecord& record) {
                    const auto bytes = SerializeChunkIndexRecord(record, geometry_, coord); sink(bytes);
                };
                const auto emit_empty = [&](const ChunkIndexRecord& boundary) {
                    if (TombstoneVersionDiscarded(boundary.revision, bounds->through)) return;
                    if (boundary.kind == ChunkIndexKind::kForget) {
                        auto deleted = boundary; deleted.kind = ChunkIndexKind::kDeleted; emit(deleted);
                    }
                    emit(boundary);
                };
                for (const auto& [chunk, record] : checked.latest) {
                    if (record.kind != ChunkIndexKind::kLive) emit_empty(record);
                    else {
                        if (const auto old = checked.empty_boundaries.find(chunk); old != checked.empty_boundaries.end())
                            emit_empty(old->second);
                        emit(record);
                    }
                }
            }, true, false, nullptr, nullptr, false);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_STAGE_RENAME_ONCE");
            SyncDirectoryPath(StagePath(coord).parent_path());
            const auto checksum = ChecksumFile(StagePath(coord));
            shard.inventory.replacement_bytes = checksum.bytes;
            shard.inventory.replacement_sha256 = checksum.digest;
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_STAGE_DIRECTORY_SYNC_ONCE");
        std::vector<IndexInventoryEntry> entries;
        entries.reserve(replacements.size());
        for (const auto& [coord, shard] : replacements) { (void)coord; entries.push_back(shard.inventory); }
        PublishInventory(pending, entries);
        inventory_ = pending;
        deletion_floor_.store(pending.retained_deletion_floor, std::memory_order_release);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_DECISION_ONCE");
        for (auto& [coord, shard] : replacements) {
            if (const auto error = ReplaceAtomicFile(StagePath(coord), LogPath(coord)); error)
                throw std::system_error(error, "failed to replace compacted coordinate log");
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_REPLACE_ONCE");
            SyncDirectoryPath(LogPath(coord).parent_path());
            shard.inventory.committed_bytes = shard.inventory.replacement_bytes;
            shard.inventory.replacement_bytes = 0U;
            shard.inventory.replacement_sha256 = {};
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_DIRECTORY_SYNC_ONCE");
        entries.clear();
        for (const auto& [coord, shard] : replacements) { (void)coord; entries.push_back(shard.inventory); }
        auto finished = pending;
        finished.compaction_pending = false;
        finished.compaction_through = 0U;
        ++finished.generation;
        PublishInventory(finished, entries);
        inventory_ = finished;
        shards_.swap(replacements);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_FINAL_INVENTORY_ONCE");
        // Exclusive table admission must reopen the store before serving again;
        // cached node pointers remain valid throughout destruction of this owner.
        failed_.store(true, std::memory_order_release);
    } catch (const std::exception&) { failed_.store(true, std::memory_order_release); throw; }
}

std::uint64_t ChunkCoordinateIndex::populated_count() const {
    Check();
    std::lock_guard lock(mutex_);
    return populated_stats_count_;
}

StoreCoordinateStats ChunkCoordinateIndex::stats() const {
    Check();
    std::lock_guard lock(mutex_);
    return StoreCoordinateStats{.chunks = populated_stats_count_, .present_blocks = present_blocks_.load(std::memory_order_relaxed),
        .tombstones = tombstones_.load(std::memory_order_relaxed), .retained_deletion_floor = retained_deletion_floor()};
}

void ChunkCoordinateIndex::PublishPresentBlockDelta(std::int64_t delta) noexcept {
    // Unsigned addition applies negative deltas modulo the counter width.
    if (delta != 0) present_blocks_.fetch_add(static_cast<std::uint64_t>(delta), std::memory_order_relaxed);
}

void ChunkCoordinateIndex::PublishStatsDelta(const CoordinateStatsDelta& delta) noexcept {
    const auto publish_counts = [&] {
        PublishPresentBlockDelta(delta.present_blocks);
        if (delta.tombstones != 0) tombstones_.fetch_add(static_cast<std::uint64_t>(delta.tombstones), std::memory_order_relaxed);
    };
    if (delta.chunks == 0) {
        publish_counts();
        return;
    }
    std::lock_guard lock(mutex_);
    populated_stats_count_ += static_cast<std::uint64_t>(delta.chunks);
    publish_counts();
}

std::uint64_t ChunkCoordinateIndex::tombstone_count() const {
    return stats().tombstones;
}

}  // namespace chunkdb
