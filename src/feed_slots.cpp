#include "feed_slots.hpp"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <limits>
#include <map>
#include <numeric>
#include <span>
#include <thread>
#include <unordered_set>
#include <utility>

#include "change_feed.hpp"
#include "checkpoint.hpp"
#include "durability_io.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "feed_archive.hpp"
#include "feed_slot_logging.hpp"
#include "feed_slot_partitions.hpp"
#include "wal_replay.hpp"
#include "chunk_coordinate_index.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace chunkdb {
namespace {
constexpr auto kAckPersistenceRetryWindow = std::chrono::seconds(1);
constexpr auto kFsyncWalSlotSyncInterval = std::chrono::milliseconds(5);
// Segments that retention removes before it lets a checkpoint go on.
constexpr std::size_t kRetentionBatch = 32U;

void RequireLiveSlot(const FeedSlotRecord& slot) {
    if (slot.lost) throw FeedSlotLostError(slot.schema_filter_lost ? "feed slot projected column was dropped" : "feed slot exceeded its retention limit",
        slot.schema_filter_lost ? "schema_filter" : "retention_limit");
}
std::vector<std::size_t> BuildSlotIndex(const FeedSlotRecords& records) {
    std::vector<std::size_t> index(records.slots.size());
    std::iota(index.begin(), index.end(), std::size_t{0U});
    std::sort(index.begin(), index.end(), [&](auto a, auto b) {
        return records.slots[a].name < records.slots[b].name;
    });
    return index;
}
std::uint64_t LowestLivePosition(const FeedSlotRecords& records) noexcept {
    auto lowest = std::numeric_limits<std::uint64_t>::max();
    for (const auto& slot : records.slots) if (!slot.lost) lowest = std::min(lowest, slot.written);
    return lowest;
}

struct Segment {
    std::filesystem::path wal;
    std::filesystem::path base;
    std::uint64_t last;
    std::uint64_t bytes;
    ChunkCoord coord;
    std::uint64_t first;
    std::filesystem::path descriptor;
};
bool Number(std::string_view text, std::uint64_t* value) {
    if (text.empty()) return false;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), *value);
    return error == std::errc{} && end == text.data() + text.size();
}
std::optional<std::pair<ChunkCoord, std::uint64_t>> BaseName(std::string_view name, std::uint8_t dims) {
    if (name.ends_with(".base")) {
        ChunkCoord coord;
        std::uint64_t first = 0U;
        if (!ParseArchiveBaseFileName(name, dims, &coord, &first)) return std::nullopt;
        return std::make_pair(coord, first);
    }
    if (!name.ends_with(".chk")) return std::nullopt;
    name.remove_suffix(4U);
    const auto dot = name.find('.');
    ChunkCoord coord;
    std::uint64_t first = 0U;
    if (dot == std::string_view::npos || !ParseChunkFileStem(name.substr(0U, dot), dims, &coord) ||
        !Number(name.substr(dot + 1U), &first) || first == 0U) return std::nullopt;
    return std::make_pair(coord, first);
}
std::vector<Segment> Segments(const std::filesystem::path& root, std::uint8_t dims) {
    const auto directory = root / kFeedArchiveDirName;
    if (!std::filesystem::exists(directory)) return {};
    std::vector<Segment> result;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        const auto name = ParseFeedArchiveWalName(entry.path().filename().string(), dims);
        if (!name) continue;
        const auto [coord, first, last] = *name;
        const auto base = directory / (ChunkFileStem(coord, dims) + "." + std::to_string(first) + ".chk");
        const auto descriptor = directory / ArchiveBaseFileName(coord, dims, first);
        auto bytes = std::filesystem::file_size(entry.path());
        for (const auto& artifact : {base, descriptor}) if (std::filesystem::exists(artifact)) {
            const auto base_bytes = std::filesystem::file_size(artifact);
            if (base_bytes > std::numeric_limits<std::uint64_t>::max() - bytes)
                throw std::runtime_error("feed archive size overflow");
            bytes += base_bytes;
        }
        result.push_back({entry.path(), base, last, bytes, coord, first, descriptor});
    }
    return result;
}
std::shared_ptr<std::atomic<std::size_t>> ReaderPins(const StoreId& epoch) {
    // Reopened stores of this epoch must respect cursors of the previous store.
    static std::mutex mutex;
    static std::map<StoreId, std::weak_ptr<std::atomic<std::size_t>>> counters;
    std::lock_guard lock(mutex);
    for (auto it = counters.begin(); it != counters.end();)
        if (it->second.expired()) it = counters.erase(it); else ++it;
    auto& weak = counters[epoch];
    auto counter = weak.lock();
    if (!counter) weak = counter = std::make_shared<std::atomic<std::size_t>>(0U);
    return counter;
}
void LogLostSlots(const std::vector<std::string>& lost) {
    for (const auto& name : lost)
        LogMessage(LogLevel::kWarn, LogComponent::kStore, "feed slot lost: retention limit exceeded", {{"slot", name}});
}
struct ReaderPin {
    explicit ReaderPin(std::shared_ptr<std::atomic<std::size_t>> value) : counter(std::move(value)) {
        counter->fetch_add(1U, std::memory_order_acq_rel);
    }
    ~ReaderPin() { counter->fetch_sub(1U, std::memory_order_acq_rel); }
    std::shared_ptr<std::atomic<std::size_t>> counter;
};
// A second name of `source` at `target`; an existing `target` must already be one.
void LinkStaged(const std::filesystem::path& source, const std::filesystem::path& target) {
    std::error_code ec;
    if (std::filesystem::exists(target, ec)) {
        if (!std::filesystem::equivalent(source, target))
            throw std::runtime_error("staged archive file is another file: " + target.string());
        return;
    }
    if (ec) throw std::filesystem::filesystem_error("cannot inspect staged archive file", target, ec);
#ifdef _WIN32
    if (!CreateHardLinkW(target.c_str(), source.c_str(), nullptr))
        throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "archive staging hard link");
#else
    if (::link(source.c_str(), target.c_str()) != 0)
        throw std::system_error(errno, std::generic_category(), "archive staging hard link");
#endif
}
}  // namespace

std::optional<ChunkStore::ArchiveSeal> ChunkStore::SealForArchive(std::optional<ArchiveSeal> sampled) {
    if (access_mode_ != AccessMode::kReadWrite || !feed_slots_) throw std::logic_error("only a writer archives its WAL");
    ThrowIfDurabilityPoisoned();
    const auto cut = sampled ? sampled->revision : version_clock_.load(std::memory_order_seq_cst) - 1U;
    while (!write_producers_->Completed(version_clock_, cut)) std::this_thread::yield();
    // Staged batches reach their WALs, and the WALs reach the disk.
    feed_slots_->Sync(cut);
    feed_slots_->prefix_index().SeedMissing(data_dir_, geometry_, store_id_, features_, checkpoint_publish_mutex_);
    std::vector<FeedWalPrefix> prefixes;
    {
        std::lock_guard publish_lock(checkpoint_publish_mutex_);
        prefixes = feed_slots_->prefix_index().Capture(cut);
    }
    for (const auto& prefix : prefixes) {
        const auto chunk = GetOrLoadRegularChunk(prefix.coord);
        std::unique_lock lock(chunk->mutex);
        AwaitChunkFilesLocked(lock, *chunk);
        // A checkpoint since the capture may have sealed it already.
        if (!std::filesystem::exists(ChunkWalPath(data_dir_, geometry_, prefix.coord))) continue;
        // A backup linking this table's files defers the checkpoint.
        if (!CheckpointChunk(prefix.coord, chunk)) return std::nullopt;
    }
    return ArchiveSeal{cut, sampled ? sampled->time_bound_ms : 0U};
}

std::size_t ChunkStore::StageForArchive(const std::filesystem::path& directory, const std::function<void()>& before_links) {
    if (access_mode_ != AccessMode::kReadWrite || !feed_slots_) throw std::logic_error("only a writer archives its WAL");
    const auto staged = feed_slots_->StageForArchive(directory, before_links);
    feed_slots_->Retain();
    return staged;
}

std::optional<std::string_view> ChunkStore::SlotWriteUser() const noexcept {
    if (!feed_slots_active_.load(std::memory_order_acquire)) return std::nullopt;
    return CurrentWriteUser();
}
const WriteMetadata* ChunkStore::WriteMetadataForWal() const {
    const auto* metadata = CurrentWriteMetadata();
    if (metadata != nullptr) {
        if (metadata->message != nullptr) RequireFeature(features_, *FindFeature("messages"));
        if (metadata->tag != nullptr) RequireFeature(features_, *FindFeature("write_tags"));
    }
    return metadata;
}

FeedArchiveReader FeedSlotTestAccess::CompletedPrefix(Table& table, std::string_view name, FeedPosition after) {
    auto lease = table.Acquire();
    if (!lease) throw TableNotFoundError("table was dropped");
    return lease->store().feed_slots_->ReaderCompletedPrefix(name, after);
}
void FeedSlotTestAccess::Sync(Table& table) {
    auto lease = table.Acquire();
    if (!lease) throw TableNotFoundError("table was dropped");
    auto& store = lease->store();
    store.feed_slots_->Sync(store.feed_.load(std::memory_order_seq_cst)->CompletedWatermark());
}
FeedSlotStatus FeedSlotTestAccess::GetStatus(Table& table, std::string_view name) {
    const auto lease = table.Acquire();
    if (!lease) throw TableNotFoundError("table was dropped");
    return lease->store().feed_slots_->GetStatus(name);
}
std::size_t FeedSlotTestAccess::PrefixEntries(Table& table) {
    const auto lease = table.Acquire();
    if (!lease) throw TableNotFoundError("table was dropped");
    const auto& index = lease->store().feed_slots_->prefix_index();
    std::lock_guard lock(index.mutex_);
    return index.entries_.size();
}
void FeedSlotTestAccess::Retain(Table& table) {
    auto lease = table.Acquire();
    if (!lease) throw TableNotFoundError("table was dropped");
    lease->store().feed_slots_->Retain();
}
void FeedSlotTestAccess::StageAck(Table& table, std::string_view name, FeedPosition position,
    const std::vector<std::uint16_t>& partitions) {
    auto lease = table.Acquire();
    if (!lease) throw TableNotFoundError("table was dropped");
    lease->store().feed_slots_->StageAck(name, position, partitions);
}
bool FeedSlotTestAccess::StageAndFlushAck(Table& table, std::string_view name, FeedPosition position,
    const std::vector<std::uint16_t>& partitions) {
    // Exclusive table admission joins the slot worker and drains other leases.
    auto store = table.BeginExclusive();
    if (!store) throw TableNotFoundError("table was dropped");
    bool flushed;
    try {
        store->feed_slots_->StageAck(name, position, partitions);
        flushed = store->feed_slots_->FlushAcks(true) == FeedSlots::AckFlush::kPublished;
    } catch (...) {
        table.EndExclusive(std::move(store), table.options_);
        throw;
    }
    table.EndExclusive(std::move(store), table.options_);
    return flushed;
}
bool FeedSlotTestAccess::FlushAcks(Table& table, bool force, std::chrono::steady_clock::time_point now) {
    auto lease = table.Acquire();
    if (!lease) throw TableNotFoundError("table was dropped");
    return lease->store().feed_slots_->FlushAcks(force, now) == FeedSlots::AckFlush::kPublished;
}
void FeedSlotTestAccess::SetHook(Table& table, FeedSlotTestHook* hook) {
    if (hook == nullptr) {
        // Drain manual passes and join the worker before the caller destroys
        // a hook that a callback may already have loaded.
        auto store = table.BeginExclusive();
        if (!store) throw TableNotFoundError("table was dropped");
        store->feed_slots_->hook_.store(nullptr, std::memory_order_release);
        table.EndExclusive(std::move(store), table.options_);
        return;
    }
    auto lease = table.Acquire();
    if (!lease) throw TableNotFoundError("table was dropped");
    lease->store().feed_slots_->hook_.store(hook, std::memory_order_release);
}

FeedSlots& FeedSlotTestAccess::Slots(ChunkStore& store) { return *store.feed_slots_; }
void FeedSlotTestAccess::SetHook(ChunkStore& store, FeedSlotTestHook* hook) {
    store.feed_slots_->hook_.store(hook, std::memory_order_release);
}

FeedSlots::FeedSlots(ChunkStore& store, std::size_t max_bytes, std::chrono::milliseconds interval,
    bool interval_explicit, bool wal_archive)
    : store_(store), max_bytes_(max_bytes), managed_(store.managed_),
      skip_periodic_flush_(!interval_explicit && interval == kDefaultSlotSyncInterval &&
          (managed_ || store.durability_mode_ == DurabilityMode::kFsyncWal) && !store.follower()),
      // A frontier pass of a managed table costs no sync in any mode.
      fast_frontier_(skip_periodic_flush_ && (managed_ || !store.shared_durability_log_)),
      interval_(fast_frontier_ ? kFsyncWalSlotSyncInterval : interval),
      records_(ReadFeedSlotRecords(store.data_dir_, store.store_id_, store.geometry_.dims()).value_or(
          FeedSlotRecords{store.store_id_, 0U, {}, false, store.geometry_.dims()})),
      slot_index_(BuildSlotIndex(records_)),
      readers_(ReaderPins(store.store_id_)), wal_archive_(wal_archive) {
    if (wal_archive_ && (store.features_.incompat & kFeatureFeedSlots) == 0U)
        throw std::runtime_error("WAL archiving requires the feed_slots table feature; run ENABLE FEATURE 'feed_slots'");
    if (wal_archive_ && store.allow_multiple_processes_)
        throw std::invalid_argument("WAL archiving requires a single-process table");
    if (max_bytes_ == 0U || interval_.count() <= 0)
        throw std::invalid_argument("slot limits and sync interval must be positive");
    const bool filtered = records_.filter_format || std::any_of(records_.slots.begin(), records_.slots.end(),
        [](const auto& slot) { return !slot.filters.empty() || slot.schema_filter_lost; });
    if (filtered && (store.features_.incompat & kFeatureSlotFilters) == 0U)
        throw std::runtime_error("chunkdb.slots filters require the slot filters storage feature");
    if (!records_.slots.empty() && (store.features_.incompat & kFeatureFeedSlots) == 0U)
        throw std::runtime_error("chunkdb.slots requires the feed slots storage feature");
    if (records_.partition_format && (store.features_.incompat & kFeatureSlotPartitions) == 0U)
        throw std::runtime_error("chunkdb.slots partitions require the slot partitions storage feature");
    const bool originally_enabled = std::any_of(records_.slots.begin(), records_.slots.end(), [](const auto& slot) { return !slot.lost; });
    if (originally_enabled && store.allow_multiple_processes_)
        throw std::invalid_argument("feed slots require a single-process table");
    bool changed = false;
    for (auto& slot : records_.slots) {
        if (slot.lost || !slot.filters.column_ids) continue;
        const auto& columns = store.geometry_.layout().schema().columns;
        if (std::any_of(slot.filters.column_ids->begin(), slot.filters.column_ids->end(), [&](const auto id) {
            return std::none_of(columns.begin(), columns.end(), [&](const auto& column) { return column.id == id; });
        })) { MarkFeedSlotRecordLost(slot); slot.schema_filter_lost = true; changed = true; }
    }
    if (changed && store.access_mode_ == AccessMode::kReadWrite) WriteFeedSlotRecords(store.data_dir_, records_);
    durable_floor_ = LowestLivePosition(records_);
    const bool enabled = std::any_of(records_.slots.begin(), records_.slots.end(), [](const auto& slot) { return !slot.lost; });
    if (store.access_mode_ == AccessMode::kReadWrite)
        CleanupAtomicTmpArtifacts(store.data_dir_ / kFeedSlotsFileName);
    store.feed_slots_active_.store(enabled, std::memory_order_release);
    if (store.access_mode_ == AccessMode::kReadWrite) {
        RecoverAliases();
        Retain();
    }
}

void FeedSlotTestAccess::EnableChunkForms(FeedArchiveReader& reader, std::size_t budget) {
    reader.EnableChunkForms(budget);
}
void FeedSlotTestAccess::SetEntryBudget(FeedArchiveReader& reader, std::size_t budget) {
    reader.SetEntryBudget(budget);
}
void FeedSlotTestAccess::Continue(FeedArchiveReader& reader, Continuation saved,
    const std::shared_ptr<std::atomic<std::size_t>>& bytes, std::size_t limit) {
    reader.ContinueFrom(std::move(saved), bytes, limit);
}
FeedSlotTestAccess::Continuation FeedSlotTestAccess::FinishPass(FeedArchiveReader& reader) {
    return reader.FinishPass();
}
std::shared_ptr<const FeedEntry> FeedSlotTestAccess::Next(FeedArchiveReader& reader, std::size_t& frame_budget,
    std::chrono::steady_clock::time_point deadline) {
    return reader.ScanNext(&frame_budget, deadline);
}
void FeedSlotTestAccess::Filter(FeedArchiveReader& reader, const FeedSlotFilters& filters) {
    reader.Filter(filters);
}
FeedSlots::~FeedSlots() { Stop(); }
bool FeedSlots::active() const noexcept { return store_.feed_slots_active_.load(std::memory_order_acquire); }
bool FeedSlots::WorkerRequired() const noexcept {
    return active() || readers_->load(std::memory_order_acquire) != 0U;
}
bool FeedSlots::ArchiveRequired() const noexcept {
    return wal_archive_ || WorkerRequired();
}
void FeedSlots::ValidateRecoveryAliases(const ChunkStore& store) {
    auto segments = Segments(store.data_dir(), store.geometry().dims());
    std::sort(segments.begin(), segments.end(), [](const auto& first, const auto& second) {
        return first.coord < second.coord || (first.coord == second.coord && first.first < second.first);
    });
    for (std::size_t i = 0U; i < segments.size(); ++i) {
        const auto& segment = segments[i];
        SharedFileInput file(segment.wal);
        file.seekg(0, std::ios::end);
        const auto measured = file.tellg();
        if (!file || measured < 0) throw std::runtime_error("cannot measure aliased archive WAL");
        const auto info = InspectWalStream(file, static_cast<std::uint64_t>(measured), store.geometry(), segment.coord,
            store.store_id(), store.features());
        if (info.first != segment.first || info.last != segment.last)
            throw std::runtime_error("aliased archive WAL range disagrees with its name");
        if (i != 0U && segments[i - 1U].coord == segment.coord && segments[i - 1U].last >= segment.first)
            throw std::runtime_error("archived WAL ranges overlap");
    }
    for (std::size_t begin = 0U; begin < segments.size();) {
        auto end = begin + 1U;
        while (end < segments.size() && segments[end].coord == segments[begin].coord) ++end;
        const auto live = ChunkWalPath(store.data_dir(), store.geometry(), segments[begin].coord);
        if (std::filesystem::exists(live)) {
            bool alias = false;
            for (auto at = begin; at < end; ++at)
                if (std::filesystem::equivalent(live, segments[at].wal)) { alias = true; break; }
            if (!alias) {
                SharedFileInput file(live);
                file.seekg(0, std::ios::end);
                const auto measured = file.tellg();
                if (!file || measured < 0) throw std::runtime_error("cannot inspect live archive segment " + live.string());
                const auto first = InspectFirstWalFrameStream(file, static_cast<std::uint64_t>(measured), store.geometry(),
                    segments[begin].coord, store.store_id(), store.features());
                if (first && first->revision <= segments[end - 1U].last)
                    throw std::runtime_error("independent live WAL overlaps an archived segment");
            }
        }
        begin = end;
    }
}

void FeedSlots::RecoverAliases() {
    ValidateRecoveryAliases(store_);
    for (const auto& segment : Segments(store_.data_dir_, store_.geometry_.dims())) {
        const auto live = ChunkWalPath(store_.data_dir_, store_.geometry_, segment.coord);
        if (!std::filesystem::exists(live) || !std::filesystem::equivalent(live, segment.wal)) continue;
        // Complete admission precedes every removal, including when one live
        // name aliases an earlier member of a multi-segment archive.
        ChunkStore::SnapshotGenerationWriteGuard generation(&store_, segment.coord);
        std::filesystem::remove(live);
        SyncDirectoryPath(live.parent_path());
        SyncDirectoryPath(segment.wal.parent_path());
        generation.Finish();
    }
}
void FeedSlots::Start(std::shared_ptr<ChangeFeed> feed) {
    // The WAL archiver retains for a table that only archives.
    if (!WorkerRequired() || store_.access_mode_ == AccessMode::kReadOnly) return;
    Stop();
    feed_ = std::move(feed);
    // The file can have an older frontier than the reader of a watch that goes on
    // over this reopen.
    // That of a failed store stays where it is. Its table opens again for the reads
    // that are left, and whoever opens it cannot take an error.
    if (managed_ && !store_.durability_poisoned_.load(std::memory_order_acquire))
        RaiseFrontier(store_.version_clock_.load(std::memory_order_seq_cst) - 1U);
    {
        std::lock_guard lock(worker_mutex_);
        stop_ = false;
    }
    try { worker_ = std::thread([this] { Run(); }); }
    catch (const std::exception& error) {
        store_.PoisonDurability("cannot start feed slot worker: " + std::string(error.what()));
    }
}
void FeedSlots::Stop() {
    {
        std::lock_guard lock(worker_mutex_);
        stop_ = true;
    }
    worker_cv_.notify_all();
    if (worker_.joinable()) worker_.join();
    feed_.reset();
}
void FeedSlots::UseSharedDurability() noexcept {
    if (!fast_frontier_) return;
    fast_frontier_ = false;
    interval_ = kDefaultSlotSyncInterval;
    next_sync_.reset();
}
void FeedSlots::Run() {
    using Clock = std::chrono::steady_clock;
    const auto ack_time = [&](std::chrono::steady_clock::time_point now) {
        if (const auto* hook = hook_.load(std::memory_order_acquire)) return hook->AckWorkerTime(now);
        return now;
    };
    const auto sync_time = [&](Clock::time_point now) {
        if (const auto* hook = hook_.load(std::memory_order_acquire)) return hook->SyncWorkerTime(now);
        return now;
    };
    std::unique_lock lock(worker_mutex_);
    if (!next_sync_) next_sync_ = sync_time(Clock::now()) + interval_;
    const auto ack_tick = fast_frontier_ ? kDefaultSlotSyncInterval : std::min(interval_, kDefaultSlotSyncInterval);
    while (!stop_) {
        const auto wall_now = Clock::now();
        const auto now = ack_time(wall_now);
        const auto sync_now = sync_time(wall_now);
        const bool ack_due = now >= acknowledgements_->next_check;
        const bool slots_active = active();
        const bool sync_due = slots_active && sync_now >= *next_sync_;
        if (!ack_due && !sync_due) {
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedSlotTestHook::Point::kBeforeAckWorkerWait, 0U);
            auto wake_at = wall_now + (acknowledgements_->next_check - now);
            if (slots_active) wake_at = std::min(wake_at, wall_now + (*next_sync_ - sync_now));
            worker_cv_.wait_until(lock, wake_at, [this] { return stop_; });
            continue;
        }
        lock.unlock();
        try {
            if (sync_due) {
                Sync(feed_->CompletedWatermark(), /*periodic=*/true);
                next_sync_ = sync_time(Clock::now()) + interval_;
            }
            if (!ack_due && fast_frontier_) {
                lock.lock();
                continue;
            }
            const auto acks = Clock::now();
            // The log brings the positions of a managed table.
            const auto acknowledgements = ack_due && !managed_ ? FlushAcks(false, ack_time(acks), true) : AckFlush::kIdle;
            // A reader that ends during this pass still needs one more: it can
            // release history that Retain just had to keep.
            const bool last_pass = !WorkerRequired();
            if (fast_frontier_ || sync_due || acknowledgements == AckFlush::kPublished || !active()) Retain();
            // The next pass waits for these steps on this thread.
            auto elapsed = Clock::now() - acks;
            if (auto* hook = hook_.load(std::memory_order_acquire)) elapsed = hook->AckRetentionElapsed(elapsed);
            if (elapsed >= kSlowFeedSlotOperation) {
                const auto slots = size();
                LogFeedSlotDiagnostic([&] {
                    LogMessage(LogLevel::kWarn, LogComponent::kStore, "feed slot acknowledgement and retention step was slow",
                        {{"total_ms", std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count())},
                         {"slots", std::to_string(slots)}});
                });
            }
            if (!active() && !store_.feed_watchers_active_.load(std::memory_order_acquire)) {
                store_.feed_.store(nullptr, std::memory_order_seq_cst);
                if (auto* hook = hook_.load(std::memory_order_acquire))
                    hook->Run(FeedSlotTestHook::Point::kFeedDisabled, 0U);
            }
            if (last_pass) return;
            if (ack_due) acknowledgements_->next_check = ack_time(Clock::now()) + ack_tick;
        } catch (const std::exception& error) {
            store_.PoisonDurability("feed slot sync failed: " + std::string(error.what()));
            LogMessage(LogLevel::kError, LogComponent::kStore, "feed slot durability frozen", {{"error", error.what()}});
            return;
        }
        lock.lock();
    }
}
bool FeedSlots::Persist(FeedSlotRecords next, bool rebuild_index, bool defer_unpublished) {
    store_.ThrowIfDurabilityPoisoned();
    // Reserve all index storage before the same durable publication that
    // changes the records. A failed publication keeps the current index.
    auto next_index = rebuild_index ? BuildSlotIndex(next) : std::vector<std::size_t>{};
    next.filter_format = next.filter_format || std::any_of(next.slots.begin(), next.slots.end(),
        [](const auto& slot) { return !slot.filters.empty() || slot.schema_filter_lost; });
    next.partition_format = next.partition_format || std::any_of(next.slots.begin(), next.slots.end(),
        [](const auto& slot) { return !slot.partitions.empty(); });
    if (!WriteRecords(next, defer_unpublished)) return false;
    {
        std::lock_guard lock(status_mutex_);
        std::swap(records_, next);
        if (rebuild_index) slot_index_.swap(next_index);
    }
    RecordsWritten(records_, progress_applied_);
    return true;
}
bool FeedSlots::WriteRecords(const FeedSlotRecords& next, bool defer_unpublished) {
    const ScopedDurabilitySync sync_scope(store_.durability_sync_state_.get());
    bool published = false, write_started = false;
    try { WriteFeedSlotRecords(store_.data_dir_, next, &published, &write_started); }
    catch (const std::exception& error) {
        if (published) {
            // The replacement exists, but its durability is ambiguous. Preserve
            // all history and refuse further writes until recovery.
            store_.feed_slots_active_.store(true, std::memory_order_release);
            store_.PoisonDurability("feed slot record publication failed: " + std::string(error.what()));
            throw WriteOutcomeUnknownError("feed slot record publication failed: " + std::string(error.what()),
                WriteOutcomeUnknownError::Stage::kSlotRecords);
        }
        if (defer_unpublished && write_started && dynamic_cast<const std::runtime_error*>(&error) &&
            !store_.durability_poisoned_.load(std::memory_order_acquire)) {
            LogFeedSlotDiagnostic([&] {
                LogMessage(LogLevel::kWarn, LogComponent::kStore, "feed slot acknowledgement persistence deferred",
                    {{"error", error.what()}});
            });
            return false;
        }
        throw;
    }
    return true;
}
void FeedSlots::RecordsWritten(const FeedSlotRecords& written, std::uint64_t progress) noexcept {
    progress_written_ = progress;
    durable_floor_ = LowestLivePosition(written);
    store_.feed_slots_active_.store(
        std::any_of(written.slots.begin(), written.slots.end(), [](const auto& slot) { return !slot.lost; }),
        std::memory_order_release);
}
void FeedSlots::RequireLocalPositions() const {
    if (managed_) throw std::logic_error("a managed table takes its slot positions from the replication log");
}
FeedSlot FeedSlots::Create(std::string_view name, std::uint64_t completed, bool if_not_exists, const FeedSlotFilters& filters,
    std::optional<std::string> owner, std::uint32_t partitions) {
    RequireLocalPositions();
    RequireValidFeedSlotName(name);
    if (partitions == 0U || partitions > kMaxFeedSlotPartitions) throw std::invalid_argument("PARTITIONS must be between 1 and 256");
    store_.ThrowIfDurabilityPoisoned();
    const auto existing = [&](const FeedSlotRecord& found) {
        if (found.filters != filters) throw FeedSlotFiltersError("feed slot filters differ from existing slot");
        if (FeedSlotPartitionCount(found.partitions) != partitions) throw FeedSlotFiltersError("feed slot partitions differ from existing slot");
        FeedSlot slot{found.name, {records_.epoch, found.written}, records_.durable_watermark, 0U, found.lost, found.filters, found.schema_filter_lost, found.owner};
        slot.resync = found.resync;
        slot.partitions = found.partitions;
        return slot;
    };
    if (if_not_exists) {
        std::lock_guard lock(mutex_);
        const auto found = std::find_if(records_.slots.begin(), records_.slots.end(),
            [&](const auto& slot) { return slot.name == name; });
        if (found != records_.slots.end()) return existing(*found);
    }
    Sync(completed);
    std::lock_guard lock(mutex_);
    auto next = records_;
    const auto found = std::find_if(next.slots.begin(), next.slots.end(), [&](const auto& slot) { return slot.name == name; });
    if (found != next.slots.end()) {
        if (if_not_exists) return existing(*found);
        throw std::invalid_argument("feed slot already exists: " + std::string(name));
    }
    FeedSlotRecord created{std::string(name), completed, false, filters, false, owner};
    if (partitions > 1U) created.partitions.assign(partitions, FeedSlotPartition{completed, false});
    RequireFeedSlotRoom(next, created);
    next.slots.push_back(std::move(created));
    Persist(std::move(next), true);
    FeedSlot slot{std::string(name), {store_.store_id_, completed}, records_.durable_watermark, 0U, false, filters, false, std::move(owner)};
    slot.partitions = records_.slots.back().partitions;
    return slot;
}
void FeedSlots::RequireRoom(const FeedSlotRecord& slot) const {
    std::lock_guard lock(mutex_);
    RequireFeedSlotRoom(records_, slot);
}
void FeedSlots::CreateDecided(FeedSlotRecord slot, std::uint64_t position) {
    if (!managed_) throw std::logic_error("only a managed table takes a slot from the replication log");
    std::lock_guard lock(mutex_);
    if (LookupSlot(slot.name)) return;
    SetFeedSlotRecordPosition(slot, position);
    auto next = records_;
    next.durable_watermark = std::max(next.durable_watermark, position);
    next.slots.push_back(std::move(slot));
    Persist(std::move(next), true);
}
void FeedSlots::SetDecidedOwner(std::string_view name, const std::string& owner) {
    if (!managed_) throw std::logic_error("only a managed table takes a slot owner from the replication log");
    std::lock_guard lock(mutex_);
    const auto& slot = FindSlot(name);
    if (slot.owner == owner) return;
    auto next = records_;
    next.slots[static_cast<std::size_t>(&slot - records_.slots.data())].owner = owner;
    Persist(std::move(next));
}
void FeedSlots::RequireOwnerRoom(std::string_view name, const std::string& owner) const {
    RequireValidFeedSlotOwner(owner);
    std::lock_guard lock(mutex_);
    const auto& slot = FindSlot(name);
    auto next = records_;
    next.slots[static_cast<std::size_t>(&slot - records_.slots.data())].owner = owner;
    RequireFeedSlotOwnerRoom(next);
}
void FeedSlots::Drop(std::string_view name, bool if_exists) {
    RequireValidFeedSlotName(name);
    std::lock_guard lock(mutex_);
    auto next = records_;
    const auto it = std::find_if(next.slots.begin(), next.slots.end(), [&](const auto& slot) { return slot.name == name; });
    if (it == next.slots.end()) {
        if (if_exists) return;
        throw FeedSlotNotFoundError("unknown feed slot: " + std::string(name));
    }
    next.slots.erase(it);
    Persist(std::move(next), true);
    acknowledgements_->Erase(name);
}
std::string FeedSlots::BindOwner(std::string_view name, std::string user,
    const std::function<void(std::string_view)>& authorize_owner) {
    RequireLocalPositions();
    RequireValidFeedSlotOwner(user);
    std::lock_guard lock(mutex_);
    store_.ThrowIfDurabilityPoisoned();
    const auto current = std::find_if(records_.slots.begin(), records_.slots.end(), [&](const auto& slot) { return slot.name == name; });
    if (current == records_.slots.end()) throw FeedSlotNotFoundError("unknown feed slot: " + std::string(name));
    if (current->owner) authorize_owner(*current->owner);
    if (current->lost) throw FeedSlotLostError(current->schema_filter_lost ? "feed slot projected column was dropped" : "feed slot exceeded its retention limit",
        current->schema_filter_lost ? "schema_filter" : "retention_limit");
    if (current->owner) return *current->owner;
    const auto index = static_cast<std::size_t>(current - records_.slots.begin());
    auto next = records_;
    next.slots[index].owner = user;
    RequireFeedSlotOwnerRoom(next);
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(FeedSlotTestHook::Point::kBeforeOwnerPersist, 0U);
    EnterStatementDecision();
    Persist(std::move(next));
    return user;
}
void FeedSlots::Advance(std::string_view name, FeedPosition position) {
    RequireLocalPositions();
    RequireValidFeedSlotName(name);
    store_.ThrowIfDurabilityPoisoned();
    std::lock_guard lock(mutex_);
    auto next = records_;
    auto it = std::find_if(next.slots.begin(), next.slots.end(), [&](const auto& slot) { return slot.name == name; });
    if (it == next.slots.end()) throw FeedSlotNotFoundError("unknown feed slot: " + std::string(name));
    if (it->lost) throw FeedSlotLostError(it->schema_filter_lost ? "feed slot projected column was dropped" : "feed slot exceeded its retention limit",
        it->schema_filter_lost ? "schema_filter" : "retention_limit");
    if (position.epoch != next.epoch || position.revision < it->written || position.revision > next.durable_watermark)
        throw std::invalid_argument("feed slot position has wrong epoch, decreases or exceeds durable watermark");
    // Every partition moves to at least the position; resync stays.
    if (!AdvanceFeedSlotRecord(*it, {}, position.revision, false)) return;
    Persist(std::move(next));
}
const FeedSlotRecord& FeedSlots::SlotForAck(std::string_view name, FeedPosition position) const {
    const auto& slot = FindSlot(name);
    RequireLiveSlot(slot);
    if (position.epoch != records_.epoch) throw std::invalid_argument("ACK belongs to another epoch");
    return slot;
}
void FeedSlots::StageAck(std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions,
    std::uint64_t term) {
    store_.ThrowIfDurabilityPoisoned();
    std::lock_guard lock(mutex_);
    StageAckLocked(name, position, partitions, term);
}
bool FeedSlots::TryStageAck(std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions,
    std::uint64_t term) {
    store_.ThrowIfDurabilityPoisoned();
    std::unique_lock lock(mutex_, std::try_to_lock);
    if (!lock) return false;
    StageAckLocked(name, position, partitions, term);
    return true;
}
void FeedSlots::StageAckLocked(std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions,
    std::uint64_t term) {
    const auto& slot = SlotForAck(name, position);
    if (acknowledgements_->term != term) {
        // Another leader delivered the slot since the earlier term.
        if (term < acknowledgements_->term) return;
        acknowledgements_->pending.clear();
        acknowledgements_->partition_pending.clear();
        acknowledgements_->term = term;
    }
    if (position.revision <= slot.written) return;
    // Wakes the thread that puts the acknowledgements of all tables into one entry.
    if (managed_)
        if (const auto& hooks = store_.resources_->managed_hooks_; hooks && hooks->acknowledged) hooks->acknowledged();
    if (slot.partitions.empty()) {
        auto& pending = acknowledgements_->pending[std::string(name)];
        pending = std::max(pending, position.revision);
        return;
    }
    for (std::size_t i = 0U; i < slot.partitions.size(); ++i) {
        const auto partition = static_cast<std::uint16_t>(i);
        if (!partitions.empty() && !std::binary_search(partitions.begin(), partitions.end(), partition)) continue;
        if (position.revision <= slot.partitions[i].written) continue;
        auto& pending = acknowledgements_->partition_pending[{std::string(name), partition}];
        pending = std::max(pending, position.revision);
    }
}
bool FeedSlots::PersistMemberAck(std::string_view name, FeedPosition position, const std::vector<std::uint16_t>& partitions) {
    RequireLocalPositions();
    store_.ThrowIfDurabilityPoisoned();
    std::lock_guard lock(mutex_);
    const auto& slot = SlotForAck(name, position);
    if (position.revision > records_.durable_watermark || position.revision <= slot.written) return false;
    const auto index = static_cast<std::size_t>(&slot - records_.slots.data());
    auto next = records_;
    if (!AdvanceFeedSlotRecord(next.slots[index], partitions, position.revision)) return false;
    Persist(std::move(next));
    if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(FeedSlotTestHook::Point::kAfterAckPersist, records_.durable_watermark);
    return true;
}
std::vector<FeedSlotDecision> FeedSlots::DecideAcks() const {
    std::vector<FeedSlotDecision> decisions;
    const auto advances = [&](std::uint64_t pending, std::uint64_t written) {
        return pending > written && pending <= records_.durable_watermark;
    };
    for (const auto& slot : records_.slots) {
        if (slot.lost) continue;
        if (slot.partitions.empty()) {
            const auto pending = acknowledgements_->pending.find(slot.name);
            if (pending != acknowledgements_->pending.end() && advances(pending->second, slot.written))
                decisions.push_back({.name = slot.name, .position = pending->second});
            continue;
        }
        const auto first = decisions.size();
        for (std::size_t i = 0U; i < slot.partitions.size(); ++i) {
            const auto partition = static_cast<std::uint16_t>(i);
            const auto pending = acknowledgements_->partition_pending.find({slot.name, partition});
            if (pending != acknowledgements_->partition_pending.end() && advances(pending->second, slot.partitions[i].written))
                decisions.push_back({.name = slot.name, .partition = partition, .position = pending->second});
        }
        // One watch of all partitions moves them together, and the log should
        // not pay for each of them.
        const auto moves = std::span(decisions).subspan(first);
        if (moves.size() == slot.partitions.size() && std::all_of(moves.begin(), moves.end(),
                [&](const auto& move) { return move.position == moves.front().position; })) {
            decisions.resize(first + 1U);
            decisions.back().partition.reset();
        }
    }
    return decisions;
}
void FeedSlots::SettleAcks() {
    std::erase_if(acknowledgements_->pending, [&](const auto& pending) {
        const auto* slot = LookupSlot(pending.first);
        return !slot || slot->lost || pending.second <= slot->written;
    });
    std::erase_if(acknowledgements_->partition_pending, [&](const auto& pending) {
        const auto* slot = LookupSlot(pending.first.first);
        return !slot || slot->lost || pending.first.second >= slot->partitions.size() ||
            pending.second <= slot->partitions[pending.first.second].written;
    });
}
FeedSlots::AckFlush FeedSlots::FlushAcks(bool force, std::chrono::steady_clock::time_point now, bool defer_unpublished) {
    RequireLocalPositions();
    store_.ThrowIfDurabilityPoisoned();
    std::lock_guard lock(mutex_);
    if (acknowledgements_->empty()) return AckFlush::kIdle;
    const bool retry_expired = defer_unpublished && acknowledgements_->retry_until && now >= *acknowledgements_->retry_until;
    if (!force && !retry_expired && now - acknowledgements_->flushed < std::chrono::milliseconds(100)) return AckFlush::kIdle;
    const auto decisions = DecideAcks();
    const bool changed = !decisions.empty();
    if (changed) {
        auto next = records_;
        (void)ApplyFeedSlotDecisions(next, decisions);
        std::set<std::string, std::less<>> affected;
        if (defer_unpublished && !retry_expired)
            for (const auto& decision : decisions) affected.insert(decision.name);
        if (!Persist(std::move(next), false, defer_unpublished && !retry_expired)) {
            if (!acknowledgements_->retry_until)
                acknowledgements_->retry_until = now + kAckPersistenceRetryWindow;
            acknowledgements_->deferred.merge(affected);
            return AckFlush::kDeferred;
        }
        acknowledgements_->flushed = std::max(now, std::chrono::steady_clock::now());
        if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(FeedSlotTestHook::Point::kAfterAckPersist, records_.durable_watermark);
    }
    SettleAcks();
    std::erase_if(acknowledgements_->deferred, [&](const auto& name) {
        if (acknowledgements_->pending.contains(name)) return false;
        const auto next_pending = acknowledgements_->partition_pending.lower_bound({name, 0U});
        return next_pending == acknowledgements_->partition_pending.end() || next_pending->first.first != name;
    });
    if (acknowledgements_->deferred.empty()) acknowledgements_->retry_until.reset();
    else if (retry_expired) throw std::runtime_error("deferred feed slot acknowledgement retry window expired");
    return changed ? AckFlush::kPublished : AckFlush::kIdle;
}
std::vector<FeedSlotDecision> FeedSlots::DecideProgress(std::uint64_t term, bool check_limits) const {
    store_.ThrowIfDurabilityPoisoned();
    std::vector<FeedSlotDecision> decisions;
    FeedSlotRecords next;
    {
        std::lock_guard lock(mutex_);
        if (acknowledgements_->term == term) decisions = DecideAcks();
        if (!check_limits) return decisions;
        next = records_;
    }
    (void)ApplyFeedSlotDecisions(next, decisions);
    // Retention needs this lock too, so the listing stays current without the
    // records lock.
    std::lock_guard publish_lock(store_.checkpoint_publish_mutex_);
    for (auto& name : SlotsOverLimit(next)) decisions.push_back({.name = std::move(name), .lost = true});
    return decisions;
}
void FeedSlots::ApplyProgress(std::uint64_t applied, const std::vector<FeedSlotDecision>& decisions) {
    if (!managed_) throw std::logic_error("only a managed table takes slot positions from the replication log");
    store_.ThrowIfDurabilityPoisoned();
    std::vector<std::string> lost;
    {
        std::lock_guard lock(mutex_);
        for (const auto& decision : decisions)
            if (const auto* slot = decision.lost ? LookupSlot(decision.name) : nullptr; slot && !slot->lost)
                lost.push_back(slot->name);
        auto next = records_;
        next.durable_watermark = std::max(next.durable_watermark, applied);
        if (ApplyFeedSlotDecisions(next, decisions)) ++progress_applied_;
        {
            std::lock_guard status_lock(status_mutex_);
            std::swap(records_, next);
        }
        // feed_slots_active_ stays as it is until the file has a loss: a
        // restart before that still needs the archive.
        SettleAcks();
    }
    if (feed_) feed_->NotifyDurableWatermark();
    LogLostSlots(lost);
}
void FeedSlots::MakeProgressDurable() {
    std::optional<FeedSlotRecords> captured;
    std::uint64_t progress = 0U;
    {
        std::lock_guard lock(mutex_);
        progress = progress_applied_;
        if (progress_written_ != progress) captured = records_;
    }
    // Before the file: after a power loss it must not name a position above
    // the frames that the table still has.
    store_.WalBarrier();
    if (!captured) return;
    {
        const std::lock_guard files_lock(files_mutex_);
        store_.ThrowIfDurabilityPoisoned();
        std::unique_lock lock(mutex_);
        // Persist needs a closed table, so nothing else replaces the file while
        // this has only files_mutex_.
        if (progress_written_ < progress) {
            lock.unlock();
            (void)WriteRecords(*captured, /*defer_unpublished=*/false);
            lock.lock();
            RecordsWritten(*captured, progress);
        }
    }
    Retain();
}
void FeedSlots::AdvanceFrontier(std::uint64_t applied) {
    store_.ThrowIfDurabilityPoisoned();
    RaiseFrontier(applied);
}
void FeedSlots::RaiseFrontier(std::uint64_t applied) {
    {
        std::lock_guard lock(mutex_);
        if (applied <= records_.durable_watermark) return;
        std::lock_guard status_lock(status_mutex_);
        records_.durable_watermark = applied;
    }
    if (feed_) feed_->NotifyDurableWatermark();
}
std::vector<std::string> FeedSlots::SlotsOverLimit(const FeedSlotRecords& records) const {
    std::vector<std::uint64_t> positions;
    for (const auto& slot : records.slots) if (!slot.lost) positions.push_back(slot.written);
    std::vector<std::string> result;
    if (positions.empty()) return result;
    const auto retained = RetainedBytes(positions);
    std::size_t live = 0U;
    for (const auto& slot : records.slots)
        if (!slot.lost && retained[live++] > max_bytes_) result.push_back(slot.name);
    return result;
}
std::vector<std::uint64_t> FeedSlots::RetainedBytes(const std::vector<std::uint64_t>& positions) const {
    constexpr auto kMax = std::numeric_limits<std::uint64_t>::max();
    const auto add = [](std::uint64_t bytes, std::uint64_t more) { return more > kMax - bytes ? kMax : bytes + more; };
    // One listing serves every slot; the publish lock keeps it current.
    const auto segments = Segments(store_.data_dir_, store_.geometry_.dims());
    // A base linked for a live WAL that is not archived yet counts for every position.
    std::uint64_t bases = 0U;
    const auto directory = store_.data_dir_ / kFeedArchiveDirName;
    if (std::filesystem::exists(directory)) {
        for (const auto& entry : std::filesystem::directory_iterator(directory)) {
            const auto base = BaseName(entry.path().filename().string(), store_.geometry_.dims());
            if (!base ||
                std::any_of(segments.begin(), segments.end(), [&](const auto& segment) {
                    return segment.base == entry.path() || segment.descriptor == entry.path(); })) continue;
            const auto coord = base->first;
            if (!std::filesystem::exists(ChunkWalPath(store_.data_dir_, store_.geometry_, coord))) continue;
            bases = add(bases, std::filesystem::file_size(entry.path()));
        }
    }
    std::vector<std::uint64_t> result;
    result.reserve(positions.size());
    for (const auto written : positions) {
        auto bytes = bases;
        for (const auto& segment : segments) if (segment.last > written) bytes = add(bytes, segment.bytes);
        result.push_back(bytes);
    }
    return result;
}
std::vector<FeedSlot> FeedSlots::List(bool include_lost, std::string_view prefix,
    const std::function<void(std::size_t)>& reserve) const {
    std::lock_guard publish_lock(store_.checkpoint_publish_mutex_);
    std::unique_lock lock(mutex_);
    const auto matches = [&](const auto& slot) { return (!slot.lost || include_lost) && slot.name.starts_with(prefix); };
    if (reserve) {
        // Cover the listing snapshot, holders, and RESP output including
        // buffer growth. The record codec bounds counts, so one table fits
        // these sums even on a 32-bit size_t.
        std::size_t bytes = 0U;
        for (const auto& slot : records_.slots) {
            if (!matches(slot)) continue;
            const auto columns = slot.filters.column_ids ? slot.filters.column_ids->size() : 0U;
            bytes += 4096U + 512U * FeedSlotPartitionCount(slot.partitions) +
                512U * slot.filters.areas.size() + 384U * columns;
        }
        reserve(bytes);
    }
    std::vector<std::uint64_t> positions;
    for (const auto& slot : records_.slots) if (matches(slot)) positions.push_back(slot.written);
    std::vector<FeedSlot> result;
    for (const auto& slot : records_.slots) {
        if (!matches(slot)) continue;
        result.push_back({slot.name, {records_.epoch, slot.written}, records_.durable_watermark, 0U, slot.lost, slot.filters, slot.schema_filter_lost, slot.owner});
        result.back().resync = slot.resync;
        result.back().partitions = slot.partitions;
    }
    lock.unlock();
    if (positions.empty()) return result;
    const auto retained = RetainedBytes(positions);
    for (std::size_t i = 0U; i < result.size(); ++i) result[i].retained_bytes = retained[i];
    return result;
}
std::size_t FeedSlots::size() const {
    std::lock_guard lock(mutex_);
    return records_.slots.size();
}
FeedSlots::Capture FeedSlots::CaptureRecords(bool keep_archive) const {
    // Retain holds this mutex for its whole pass, so none is under way when
    // the pin appears.
    const std::lock_guard files_lock(files_mutex_);
    std::lock_guard lock(mutex_);
    Capture result{.records = records_, .archive = {}};
    if (keep_archive && LowestLivePosition(records_) != std::numeric_limits<std::uint64_t>::max())
        result.archive = std::make_shared<ReaderPin>(readers_);
    return result;
}
const FeedSlotRecord* FeedSlots::LookupSlot(std::string_view name) const {
    std::size_t probes = 0U;
    const auto it = std::lower_bound(slot_index_.begin(), slot_index_.end(), name,
        [&](std::size_t index, std::string_view value) {
            ++probes;
            return records_.slots[index].name < value;
        });
    if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(FeedSlotTestHook::Point::kSlotLookup, probes);
    if (it == slot_index_.end()) return nullptr;
    const auto& slot = records_.slots[*it];
    return slot.name == name ? &slot : nullptr;
}
const FeedSlotRecord& FeedSlots::FindSlot(std::string_view name) const {
    if (const auto* slot = LookupSlot(name)) return *slot;
    throw FeedSlotNotFoundError("unknown feed slot: " + std::string(name));
}
FeedSlot FeedSlots::Get(std::string_view name) const {
    store_.ThrowIfDurabilityPoisoned();
    std::lock_guard lock(mutex_);
    const auto& record = FindSlot(name);
    FeedSlot slot{record.name, {records_.epoch, record.written}, records_.durable_watermark, 0U, record.lost,
        record.filters, record.schema_filter_lost, record.owner};
    slot.resync = record.resync;
    slot.partitions = record.partitions;
    return slot;
}
FeedSlotStatus FeedSlots::GetStatus(std::string_view name, const std::vector<std::uint16_t>& held) const {
    store_.ThrowIfDurabilityPoisoned();
    std::lock_guard lock(status_mutex_);
    const auto& record = FindSlot(name);
    RequireLiveSlot(record);
    auto written = record.written;
    if (!record.partitions.empty() && !held.empty()) {
        written = std::numeric_limits<std::uint64_t>::max();
        for (const auto partition : held) {
            if (partition >= record.partitions.size()) throw std::logic_error("held partition is outside the slot");
            written = std::min(written, record.partitions[partition].written);
        }
    }
    return {{records_.epoch, written}, records_.durable_watermark};
}
FeedArchiveReader FeedSlots::Reader(FeedPosition after) {
    std::lock_guard publish_lock(store_.checkpoint_publish_mutex_);
    std::lock_guard lock(mutex_);
    if ((store_.features_.incompat & kFeatureFeedSlots) == 0U)
        throw std::invalid_argument("archive reader requires an initialized feed slot table");
    if (after.epoch != records_.epoch || after.revision > records_.durable_watermark)
        throw std::invalid_argument("archive position has wrong epoch or exceeds durable watermark");
    auto earliest = records_.durable_watermark;
    for (const auto& slot : records_.slots) if (!slot.lost) earliest = std::min(earliest, slot.written);
    if (after.revision < earliest)
        throw FeedArchiveExpiredError("archive position precedes every retained slot position");
    auto pin = std::make_shared<ReaderPin>(readers_);
    return FeedArchiveAccess::Create(store_.data_dir_, store_.geometry_, records_.epoch, after,
                                    records_.durable_watermark, std::move(pin), store_.features_);
}
FeedArchiveReader FeedSlots::ReaderCompletedPrefix(std::string_view slot_name, FeedPosition after) {
    store_.ThrowIfDurabilityPoisoned();
    StoreId epoch;
    std::uint64_t through;
    std::vector<FeedWalPrefix> prefixes;
    std::shared_ptr<void> pin;
    {
        std::lock_guard publish_lock(store_.checkpoint_publish_mutex_);
        std::lock_guard lock(mutex_);
        // Shared discovery belongs to the table. Every watch checks its own
        // claim and slot status before consuming the captured range.
        if (!slot_name.empty()) RequireLiveSlot(FindSlot(slot_name));
        if (after.epoch != records_.epoch || after.revision > records_.durable_watermark)
            throw std::invalid_argument("archive position has wrong epoch or exceeds durable watermark");
        auto earliest = records_.durable_watermark;
        for (const auto& slot : records_.slots) if (!slot.lost) earliest = std::min(earliest, slot.written);
        if (after.revision < earliest)
            throw FeedArchiveExpiredError("archive position precedes every retained slot position");
        epoch = records_.epoch;
        through = records_.durable_watermark;
        pin = std::make_shared<ReaderPin>(readers_);
    }
    prefix_index_.SeedMissing(store_.data_dir_, store_.geometry_, epoch, store_.features_,
        store_.checkpoint_publish_mutex_);
    {
        std::lock_guard publish_lock(store_.checkpoint_publish_mutex_);
        prefixes = prefix_index_.Capture(through);
        for (auto& prefix : prefixes)
            prefix.retained_empty = store_.RetainedEmptyBoundaryForArchive(prefix.coord);
    }
    std::erase_if(prefixes, [&](const auto& prefix) { return prefix.last <= after.revision; });
    // The caller holds a shared table lease, so geometry/store identity remain
    // stable while ordinary writers continue. Publication locks cover only the
    // in-memory snapshot and pin: listing/opening files never blocks producers.
    return FeedArchiveAccess::CreateCompletedPrefix(store_.data_dir_, store_.geometry_, epoch,
        after, through, std::move(pin), prefixes, store_.features_);
}
struct FeedSlots::SyncTiming {
    std::chrono::steady_clock::duration flush{}, sync{}, persist{};
    std::size_t chunks = 0U, files = 0U, swept_dirs = 0U;
    bool first_pass = false, whole_directory = false;
};

void FeedSlots::Sync(std::uint64_t completed) {
    Sync(completed, /*periodic=*/false);
}
void FeedSlots::Sync(std::uint64_t completed, bool periodic) {
    if (managed_) {
        AdvanceFrontier(completed);
        return;
    }
    SyncTiming timing;
    bool advanced;
    try { advanced = SyncImpl(completed, timing, periodic); }
    catch (const std::exception& error) {
        store_.PoisonDurability("feed slot synchronization failed: " + std::string(error.what()));
        throw;
    }
    // Notify readers after releasing the locks and before writing diagnostics.
    if (advanced && feed_) feed_->NotifyDurableWatermark();
    const auto total = timing.flush + timing.sync + timing.persist;
    if (total < kSlowFeedSlotOperation) return;
    LogFeedSlotDiagnostic([&] {
        const auto ms = [](auto elapsed) {
            return std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count());
        };
        LogMessage(LogLevel::kWarn, LogComponent::kStore, "feed slot pass was slow",
            {{"total_ms", ms(total)}, {"flush_ms", ms(timing.flush)}, {"sync_ms", ms(timing.sync)},
             {"persist_ms", ms(timing.persist)}, {"chunks", std::to_string(timing.chunks)}, {"files", std::to_string(timing.files)},
             {"first_pass", timing.first_pass ? "true" : "false"}, {"swept_dirs", std::to_string(timing.swept_dirs)},
             {"whole_directory", timing.whole_directory ? "true" : "false"}});
    });
}
bool FeedSlots::SyncImpl(std::uint64_t completed, SyncTiming& timing, bool periodic) {
    store_.ThrowIfDurabilityPoisoned();
    const auto now = [hook = hook_.load(std::memory_order_acquire)] {
        const auto time = std::chrono::steady_clock::now();
        return hook ? hook->SyncTime(time) : time;
    };
    const auto began = now();
    std::unique_lock barrier_lock(store_.wal_barrier_mutex_);
    store_.ThrowIfDurabilityPoisoned();
    const bool fast_pass = periodic && fast_frontier_;
    if (fast_pass && synced_) {
        std::lock_guard lock(mutex_);
        if (completed <= records_.durable_watermark) return false;
    }
    const ScopedDurabilitySync sync_scope(store_.durability_sync_state_.get());
    // Both fsync-wal paths flush the native batch before clearing the
    // producer bound. Shared-log writes still need the native file and
    // directory syncs from the artifact drain below.
    if (!periodic || !skip_periodic_flush_ || !synced_) {
        if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(FeedSlotTestHook::Point::kBeforeFlush, completed);
        std::vector<std::shared_ptr<ChunkStore::LargeChunk>> large_chunks;
        {
            std::lock_guard lock(store_.large_chunks_mutex_);
            for (const auto& [_, large] : store_.large_chunks_) large_chunks.push_back(large);
        }
        for (const auto& large : large_chunks) {
            std::vector<std::pair<ChunkCoord, std::shared_ptr<ChunkStore::RegularChunk>>> chunks;
            {
                std::lock_guard lock(large->mutex);
                for (const auto& item : large->chunks) chunks.push_back(item);
            }
            for (const auto& [coord, chunk] : chunks) {
                std::unique_lock lock(chunk->mutex);
                store_.AwaitChunkFilesLocked(lock, *chunk);
                store_.FlushWalBatch(coord, chunk, false);
            }
            timing.chunks += chunks.size();
        }
    }
    const auto flushed = now();
    timing.flush = flushed - began;
    // Fsync is outside chunk locks. The drain follows WalBarrier: it runs
    // under the publish lock and sets the durability floor, so a step that
    // replaces an image or WAL either finished before the drain, which hands
    // its unsynced artifacts to this pass, or runs after it and is strict.
    // The syncs then run without the publish lock (outside Windows, as for
    // WalBarrier), so checkpoints and the writers waiting on their chunks do
    // not wait for this pass's syncs.
    std::unique_lock publish_lock(store_.checkpoint_publish_mutex_);
    if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(FeedSlotTestHook::Point::kBeforeSync, completed);
    // The store tracks what it wrote without a sync, as for WALFLUSH, so a
    // pass syncs only that, with the WAL barrier's take: it includes what a
    // rollback boundary took out of the set and may still be syncing, so the
    // frontier never relies on a sync this pass does not wait for. A store's
    // first pass also syncs every WAL and image, which an earlier process may
    // have left unsynced; it lists the directories, so it keeps the lock.
    store_.barrier_durability_floor_.store(true, std::memory_order_release);
    auto drained = store_.TakeUnsynced();
    timing.first_pass = !synced_;
    timing.whole_directory = drained.overflow;
    timing.swept_dirs = drained.swept_dirs.size();
    struct SyncPhase {
        std::atomic<bool>& syncing;
        ~SyncPhase() { syncing.store(false, std::memory_order_release); }
    };
    store_.barrier_syncing_.store(true, std::memory_order_release);
    const SyncPhase sync_phase{store_.barrier_syncing_};
    std::unique_lock<detail::CheckedSharedMutex> boundary_syncs;
    try {
        if (timing.first_pass) {
            std::vector<std::filesystem::path> dirs{store_.data_dir_};
            for (const auto& directory : std::filesystem::directory_iterator(store_.data_dir_)) {
                const auto name = directory.path().filename().string();
                if (!directory.is_directory() || (name.rfind("L_", 0U) != 0U && name != kFeedArchiveDirName)) continue;
                dirs.push_back(directory.path());
                for (const auto& entry : std::filesystem::directory_iterator(directory.path())) {
                    if (entry.is_regular_file() && (entry.path().extension() == ".wal" || entry.path().extension() == ".chk")) {
                        SyncFilePath(entry.path());
                        ++timing.files;
                    }
                }
            }
            for (auto it = dirs.rbegin(); it != dirs.rend(); ++it) SyncDirectoryPath(*it);
        }
#ifndef _WIN32
        publish_lock.unlock();
#endif
        if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(FeedSlotTestHook::Point::kAfterDrain, completed);
        timing.files += store_.SyncUnsynced(drained);
        boundary_syncs = store_.LockWalBoundarySyncCompletion();
    } catch (const std::exception&) {
        if (!store_.durability_poisoned_.load(std::memory_order_acquire))
            store_.RestoreUnsynced(std::move(drained));
        throw;
    }
    if (fast_pass) {
        // The captured prefix is durable and all overlapping boundary syncs
        // have cleared the fence. Strict checkpoints and later rollback
        // boundaries preserve that prefix while the slot file is published.
        boundary_syncs.unlock();
#ifdef _WIN32
        publish_lock.unlock();
#endif
    }
    synced_ = true;
    // The first pass covers the native files left by the previous writer.
    store_.recovery_sweep_pending_ = false;
    const auto synced = now();
    timing.sync = synced - flushed;
    if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(FeedSlotTestHook::Point::kBeforePersist, completed);
    std::lock_guard lock(mutex_);
    const bool advanced = completed > records_.durable_watermark;
    if (advanced) {
        if (records_.slots.empty()) {
            std::lock_guard status_lock(status_mutex_);
            records_.durable_watermark = completed;
        } else {
            auto next = records_;
            next.durable_watermark = completed;
            Persist(std::move(next));
        }
    }
    timing.persist = now() - synced;
    return advanced;
}
void FeedSlots::Retain() {
    store_.ThrowIfDurabilityPoisoned();
    const ScopedDurabilitySync sync_scope(store_.durability_sync_state_.get());
    std::unique_lock publish_lock(store_.checkpoint_publish_mutex_);
    std::unique_lock files_lock(files_mutex_);
    std::unique_lock lock(mutex_);
    if (!managed_) {
        auto lost = SlotsOverLimit(records_);
        std::erase_if(lost, [&](const auto& name) { return acknowledgements_->deferred.contains(name); });
        if (!lost.empty()) {
            std::vector<FeedSlotDecision> decisions;
            for (const auto& name : lost) decisions.push_back({.name = name, .lost = true});
            auto next = records_;
            (void)ApplyFeedSlotDecisions(next, decisions);
            Persist(std::move(next));
            for (const auto& name : lost) acknowledgements_->Erase(name);
        }
        LogLostSlots(lost);
    }
    if (readers_->load(std::memory_order_acquire) != 0U) return;
    const auto minimum = durable_floor_;
    // The log goes on while this removes files. No position in the file moves
    // back, and a group has no WAL archive, so nothing below needs the records.
    if (managed_) lock.unlock();
    // Whoever comes later needs none of these files: a new slot starts above them,
    // and no WAL gets the first revision of an earlier one again.
    struct Released {
        std::string name{};
        std::vector<std::filesystem::path> files{};
    };
    std::vector<Released> released;
    // The bases that go or stay with their segment.
    std::set<std::filesystem::path> bases;
    for (const auto& segment : Segments(store_.data_dir_, store_.geometry_.dims())) {
        bases.insert(segment.base);
        bases.insert(segment.descriptor);
        if (segment.last > minimum) continue;
        // An archived segment stays until the WAL archiver staged a link to it.
        auto name = segment.wal.filename().string();
        if (wal_archive_ && !staged_.contains(name)) continue;
        auto& added = released.emplace_back();
        added.name = std::move(name);
        added.files = {segment.wal, segment.base, segment.descriptor};
    }
    const auto directory = store_.data_dir_ / kFeedArchiveDirName;
    if (std::filesystem::exists(directory)) {
        for (const auto& entry : std::filesystem::directory_iterator(directory)) {
            const auto base = BaseName(entry.path().filename().string(), store_.geometry_.dims());
            if (!base || base->second > minimum || bases.contains(entry.path())) continue;
            // A linked base can precede its WAL archive after a crash. Keep it
            // while any live WAL for this chunk might still require it.
            if (std::filesystem::exists(ChunkWalPath(store_.data_dir_, store_.geometry_, base->first))) continue;
            released.emplace_back().files.push_back(entry.path());
        }
    }
    bool removed = false;
    for (std::size_t at = 0U; at < released.size();) {
        if (at != 0U) {
            if (lock.owns_lock()) lock.unlock();
            files_lock.unlock();
            publish_lock.unlock();
            if (auto* hook = hook_.load(std::memory_order_acquire))
                hook->Run(FeedSlotTestHook::Point::kBetweenRetentionBatches, minimum);
            // The mutex is not fair, and a checkpoint that waits for it has to get it.
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            publish_lock.lock();
            files_lock.lock();
            if (!managed_) lock.lock();
            // A reader or a copy that came meanwhile can have listed the files.
            // The next pass removes them.
            if (readers_->load(std::memory_order_acquire) != 0U) break;
        }
        for (const auto end = std::min(released.size(), at + kRetentionBatch); at < end; ++at) {
            for (const auto& file : released[at].files) std::filesystem::remove(file);
            if (!managed_) staged_.erase(released[at].name);
            removed = true;
        }
    }
    if (lock.owns_lock()) lock.unlock();
    files_lock.unlock();
    publish_lock.unlock();
    if (removed) SyncDirectoryPath(store_.data_dir_ / kFeedArchiveDirName);
    if (auto* hook = hook_.load(std::memory_order_acquire)) hook->Run(FeedSlotTestHook::Point::kAfterRetention, minimum);
}
std::size_t FeedSlots::StageForArchive(const std::filesystem::path& directory, const std::function<void()>& before_links) {
    store_.ThrowIfDurabilityPoisoned();
    std::vector<Segment> pending;
    {
        std::lock_guard publish_lock(store_.checkpoint_publish_mutex_);
        std::lock_guard lock(mutex_);
        pending = Segments(store_.data_dir_, store_.geometry_.dims());
        std::erase_if(pending, [&](const auto& segment) { return staged_.contains(segment.wal.filename().string()); });
    }
    if (pending.empty()) return 0U;
    // The archiver serializes passes and holds a table lease. Retention
    // cannot remove these immutable files until their names enter staged_.
    std::vector<std::string> names;
    for (const auto& segment : pending) {
        auto name = segment.wal.filename().string();
        const auto descriptor = ReadFeedArchiveBaseDescriptor(segment.descriptor, store_.geometry_, store_.store_id_,
            segment.coord, segment.first);
        if (!descriptor) throw std::runtime_error("sealed WAL has no replay descriptor: " + name);
        const bool image_backed = descriptor->kind == ArchiveBaseKind::kImage;
        if (image_backed)
            (void)ReadPinnedFeedArchiveBase(segment.base, store_.geometry_, store_.store_id_, segment.coord,
                store_.features_, *descriptor);
        if (names.empty()) {
            (void)EnsureDirectoryPathExists(directory, false);
            before_links();
        }
        if (image_backed)
            LinkStaged(segment.base, directory / segment.base.filename());
        LinkStaged(segment.descriptor, directory / segment.descriptor.filename());
        LinkStaged(segment.wal, directory / name);
        names.push_back(std::move(name));
    }
    // Retention removes only names in staged_, so a staged segment keeps its
    // archive name until its staged name is durable. The sync runs without
    // the publish lock, so checkpoints do not wait for it.
    SyncDirectoryPath(directory);
    // The name may have survived an earlier failed parent sync. Retention
    // can unlink the feed's only durable copy only after both syncs succeed.
    SyncParentDirectory(directory);
    std::lock_guard lock(mutex_);
    staged_.insert(names.begin(), names.end());
    return names.size();
}
void FeedSlots::SyncArchive(ArchiveSyncs& shared) {
#ifdef _WIN32
    // A checkpoint cannot replace a file while a sync has it open there.
    const std::lock_guard publish_lock(store_.checkpoint_publish_mutex_);
#endif
    if (std::exchange(shared.archive_directory, false)) SyncDirectoryPath(store_.data_dir_ / kFeedArchiveDirName);
    if (shared.files.empty() && shared.directories.empty()) return;
    ChunkStore::UnsyncedArtifacts artifacts;
    artifacts.files = std::exchange(shared.files, {});
    artifacts.dirs = std::exchange(shared.directories, {});
    (void)store_.SyncUnsynced(artifacts);
}
std::filesystem::path FeedSlots::PrepareArchive(ChunkCoord coord, ArchiveSyncs* shared) {
    const bool ready = shared && shared->step == ArchiveSyncs::Step::kReady;
    const auto sync_file = [&](const std::filesystem::path& path) {
        if (!shared) SyncFilePath(path);
        else if (!ready) shared->files.insert(path.string());
    };
    const auto sync_archive = [&](const std::filesystem::path& path) {
        if (!shared) SyncDirectoryPath(path);
        else if (!ready) shared->archive_directory = true;
    };
    const auto wal_path = ChunkWalPath(store_.data_dir_, store_.geometry_, coord);
    if (!std::filesystem::exists(wal_path)) return {};
    SharedFileInput wal(wal_path);
    wal.seekg(0, std::ios::end);
    const auto measured = wal.tellg();
    if (!wal || measured < 0) throw std::runtime_error("cannot measure archive WAL");
    const auto info = InspectWalStream(wal, static_cast<std::uint64_t>(measured), store_.geometry_, coord,
        store_.store_id_, store_.features_);
    const auto [first, last, first_schema] = info;
    if (first == 0U) return {};
    const auto directory = store_.data_dir_ / kFeedArchiveDirName;
    if (!archive_dir_prepared_.load(std::memory_order_acquire)) {
        // An archive directory this store has not prepared itself may have
        // been made by a preparation that failed before its parent was
        // synced, here or in an earlier process: its entry is durable only
        // once that sync is done. A failed preparation is not recorded.
        if (!EnsureDirectoryPathExists(directory, true)) {
            SyncParentDirectory(directory);
        }
        archive_dir_prepared_.store(true, std::memory_order_release);
    }
    const auto stem = ChunkFileStem(coord, store_.geometry_.dims()) + "." + std::to_string(first);
    const auto base = directory / (stem + ".chk");
    const auto descriptor_path = directory / ArchiveBaseFileName(coord, store_.geometry_.dims(), first);
    const auto image = ChunkDataPath(store_.data_dir_, store_.geometry_, coord);
    if (const auto existing = ReadFeedArchiveBaseDescriptor(descriptor_path, store_.geometry_, store_.store_id_, coord, first)) {
        if (existing->base_schema > first_schema) throw std::runtime_error("archive base schema exceeds its first frame");
        if (existing->kind == ArchiveBaseKind::kImage) {
            (void)ReadPinnedFeedArchiveBase(base, store_.geometry_, store_.store_id_, coord, store_.features_, *existing);
            sync_file(base);
        }
        else if (std::filesystem::exists(base)) throw std::runtime_error("non-image archive base has an unexpected pinned image");
        // A failed atomic rename can leave a visible descriptor whose
        // directory sync is still owed. Repay it before replacing its base.
        sync_file(descriptor_path);
        sync_archive(directory);
    } else {
        if (ready) throw std::logic_error("a chunk of a collection has no archive base");
        ArchiveBaseDescriptor descriptor{.dims = store_.geometry_.dims(), .epoch = store_.store_id_,
            .coord = coord, .first = first, .base_schema = first_schema};
        std::optional<ChunkStateImage> original;
        std::vector<std::uint8_t> original_bytes;
        bool covered = false;
        const bool pinned = std::filesystem::exists(base);
        const auto source = pinned ? base : image;
        if (std::filesystem::exists(source)) {
            auto bytes = LoadChunkImageFile(source, store_.geometry_, coord, store_.store_id_, store_.features_);
            auto state = ParseChunkImage(bytes, store_.geometry_, coord, store_.store_id_, store_.features_);
            if (state.revision < first) { original = std::move(state); original_bytes = std::move(bytes); }
            else covered = true;
        }
        if (pinned) {
            if (!original || !std::filesystem::exists(image))
                throw std::runtime_error("staged archive image has no original live image");
            const auto current = LoadChunkImageFile(image, store_.geometry_, coord, store_.store_id_, store_.features_);
            if (current != original_bytes)
                throw std::runtime_error("staged archive image differs from the original live image");
        }
        const auto retained = store_.RetainedEmptyBoundaryForArchive(coord);
        if (retained && retained->revision >= first) covered = true;
        if (retained && retained->revision < first && (!original || retained->revision >= original->revision)) {
            if (pinned) throw std::runtime_error("staged archive image precedes its retained empty base");
            descriptor.kind = ArchiveBaseKind::kRetainedEmpty;
            descriptor.base_revision = retained->revision;
            descriptor.base_time_ms = retained->commit_time_ms;
            descriptor.base_schema = retained->schema_version;
        } else if (original) {
            descriptor.kind = ArchiveBaseKind::kImage;
            descriptor.base_revision = original->revision;
            descriptor.base_time_ms = original->commit_time_ms;
            descriptor.base_schema = original->schema_version;
            descriptor.image_length = original_bytes.size();
            descriptor.image_sha256 = crypto::Sha256Of(original_bytes);
            if (!pinned) {
#ifdef _WIN32
                if (!CreateHardLinkW(base.c_str(), image.c_str(), nullptr))
                    throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "archive base hard link");
#else
                if (::link(image.c_str(), base.c_str()) != 0)
                    throw std::system_error(errno, std::generic_category(), "archive base hard link");
#endif
            }
            (void)ReadPinnedFeedArchiveBase(base, store_.geometry_, store_.store_id_, coord, store_.features_, descriptor);
            if (!shared || shared->step == ArchiveSyncs::Step::kLink) {
                sync_file(base);
                sync_archive(directory);
            }
            if (shared && shared->step == ArchiveSyncs::Step::kLink) {
                shared->linked.push_back(coord);
                return {};
            }
        } else if (covered || pinned) {
            throw std::runtime_error("original archive base is missing after its WAL was covered");
        }
        if (descriptor.base_schema > first_schema) throw std::runtime_error("archive base schema exceeds its first frame");
        AtomicWrite(descriptor_path, SerializeArchiveBaseDescriptor(descriptor, kMaxChunkImageFileBytes), true,
            /*fsync_directory=*/!shared, nullptr, "CHUNKDB_FAILPOINT_FEED_BASE_AFTER_RENAME_ONCE");
        if (shared) shared->archive_directory = true;
    }
    sync_file(wal_path);
    if (!shared) SyncDirectoryPath(wal_path.parent_path());
    else if (!ready) shared->directories.insert(wal_path.parent_path().string());
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEED_AFTER_BASE_LINK_ONCE");
    return directory / (stem + "-" + std::to_string(last) + ".wal");
}

}  // namespace chunkdb
