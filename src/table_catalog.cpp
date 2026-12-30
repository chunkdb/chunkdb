#include "chunkdb/table_catalog.hpp"
#include "txn_group.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdlib>
#include <cstdio>
#include <limits>
#include <regex>
#include <set>
#include <string>
#include <system_error>
#include <utility>

#include "checkpoint.hpp"
#include "statement_control.hpp"
#include "wait_test_hook.hpp"
#include "chunk_coordinate_index.hpp"
#include "file_permissions.hpp"
#include "change_feed.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/file_layout.hpp"
#include "durability_io.hpp"
#include "feature_flags.hpp"
#include "feature_activation_records.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slots.hpp"
#include "feed_protocol.hpp"
#include "backup.hpp"
#include "slot_watch.hpp"
#include "shared_durability_log.hpp"
#include "snapshot_generation.hpp"
#include "process_lock.hpp"
#include "range_store.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "replication_group.hpp"
#include "replication_election.hpp"
#include "replication_indexes.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "catalog_revision.hpp"
#include "catalog_apply.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"
#include "commit_owner_bootstrap.hpp"
#include "table_swap_guard.hpp"
#include "txn_requests.hpp"
#include "migrations_records.hpp"
#include "user_registry.hpp"
#include "maintenance_pool.hpp"
#include "wal_archive.hpp"

namespace chunkdb {

namespace {

constexpr std::string_view kTablesDirName = "tables";
constexpr std::string_view kStagingDirName = ".chunkdb.staging";
constexpr std::string_view kDroppedDirName = ".chunkdb.dropped";

constexpr std::array<std::string_view, 4> kWindowsDeviceNames = {"con", "prn", "aux", "nul"};

// Why a table is fenced, as DESCRIBE reports it. The failure itself goes to
// the server log.
constexpr const char* kFenceReopen = "a change could not reopen it";
constexpr const char* kFenceIndexManifest = "index definition publication could not be made durable";
constexpr const char* kFenceIndexLayers = "secondary index layers need recovery";
constexpr const char* kFenceTableOptions = "its stored options conflict with its enabled features";
constexpr const char* kFenceDropReopen = "a failed drop could not reopen it";
constexpr const char* kFenceDropUnknown = "a failed drop could not confirm its directory state";
constexpr const char* kFenceCreate = "a failed create could not remove it";
constexpr const char* kFenceDurability = "its store is fail-closed after a durability failure";
constexpr const char* kFenceFeed = "its feed cleanup failed";
constexpr const char* kFenceSnapshot = "its snapshot generation failed";
constexpr const char* kFenceRecovery = "a recovery could not reopen it";
constexpr const char* kFenceNarrowing = "a column narrowing could not be ended";

// How watches of a table that left service end.

[[nodiscard]] std::string OptionMismatchMessage(const std::string& mismatches) {
    return "server option flags differ from the options tables store:" + mismatches +
           ". A table keeps the options it was created with: omit the flag, pass the "
           "stored value, or change the table with ALTER TABLE ... SET";
}

// A name nobody else uses for a directory being created or dropped.
[[nodiscard]] std::string UniqueOperationName(const std::string& table_name) {
    return table_name + "." + StoreIdHex(NewStoreId()).substr(0, 16);
}

[[nodiscard]] bool IsDirectory(const std::filesystem::path& path) {
    std::error_code ec;
    const auto status = std::filesystem::symlink_status(path, ec);
    if (ec == std::errc::no_such_file_or_directory) {
        return false;
    }
    if (ec) {
        throw std::runtime_error("cannot inspect " + path.string() + ": " + ec.message());
    }
    return status.type() == std::filesystem::file_type::directory;
}

// Runs `fn` when the scope ends, unless dismissed. `fn` must not throw.
template <typename Fn>
class ScopeExit {
  public:
    explicit ScopeExit(Fn fn) : fn_(std::move(fn)) {}
    ScopeExit(const ScopeExit&) = delete;
    ScopeExit& operator=(const ScopeExit&) = delete;
    ~ScopeExit() {
        if (active_) {
            fn_();
        }
    }
    void Dismiss() noexcept { active_ = false; }

  private:
    Fn fn_;
    bool active_ = true;
};


}  // namespace

bool IsValidTableName(std::string_view name) noexcept {
    if (name.empty() || name.size() > kMaxTableNameLength) {
        return false;
    }
    const auto lower_alnum = [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
    };
    if (!lower_alnum(name.front())) {
        return false;
    }
    for (const char c : name) {
        if (!lower_alnum(c) && c != '_' && c != '-') {
            return false;
        }
    }
    if (std::find(kWindowsDeviceNames.begin(), kWindowsDeviceNames.end(), name) !=
        kWindowsDeviceNames.end()) {
        return false;
    }
    if (name.size() == 4 && (name.substr(0, 3) == "com" || name.substr(0, 3) == "lpt") &&
        name[3] >= '0' && name[3] <= '9') {
        return false;
    }
    return true;
}

void RequireValidTableName(std::string_view name) {
    if (!IsValidTableName(name)) {
        throw std::invalid_argument(
            "invalid table name '" + std::string(name) +
            "': use 1-64 characters from a-z, 0-9, '_' and '-', starting with a letter "
            "or digit, and not a Windows device name (con, prn, aux, nul, com0-9, lpt0-9)");
    }
}

void RequireNewTableName(std::string_view name) {
    RequireValidTableName(name);
    if (name == kReservedTableName) {
        throw std::invalid_argument(
            "the table name '" + std::string(kReservedTableName) + "' is reserved: WATCH CATALOG watches the catalog; choose another name");
    }
}

void RequireValidTableOptions(const TableOptions& options) {
    if (options.checkpoint_update_interval == 0) {
        throw std::invalid_argument("checkpoint_updates must be > 0");
    }
    if (options.checkpoint_wal_bytes == 0) {
        throw std::invalid_argument("checkpoint_wal_bytes must be > 0");
    }
    if (options.wal_group_commit_updates == 0) {
        throw std::invalid_argument("wal_group_commit_updates must be > 0");
    }
    RequireValidVarLimit(options.var_max_chunk_bytes);
    if (options.feed_buffer_bytes == 0U) throw std::invalid_argument("feed_buffer_bytes must be > 0");
    if (options.slot_max_bytes == 0U) throw std::invalid_argument("slot_max_bytes must be > 0");
    if (options.max_disk_bytes == 0U) throw std::invalid_argument("max_disk_bytes must be > 0");
}

CatalogConfig CatalogConfigFromStoreConfig(
    const StoreConfig& config,
    std::uint32_t option_fields) {
    CatalogConfig catalog;
    catalog.data_dir = config.data_dir;
    catalog.access_mode = config.access_mode;
    catalog.allow_multiple_processes = config.allow_multiple_processes;
    catalog.default_options = TableOptions{
        .durability_mode = config.durability_mode,
        .checkpoint_update_interval = config.checkpoint_update_interval,
        .checkpoint_wal_bytes = config.checkpoint_wal_bytes,
        .wal_group_commit_updates = config.wal_group_commit_updates,
        .checkpoint_compression = config.checkpoint_compression,
        .var_max_chunk_bytes = config.var_max_chunk_bytes,
    };
    catalog.default_option_fields = option_fields;
    catalog.max_loaded_chunks = config.max_loaded_chunks;
    catalog.max_open_wal_streams = config.max_open_wal_streams;
    catalog.background_maintenance = config.background_maintenance;
    catalog.background_checkpoint_queue_limit = config.background_checkpoint_queue_limit;
    catalog.maintenance_workers = config.maintenance_workers;
    catalog.prime_relaxed_clock = config.prime_relaxed_clock;
    catalog.measure_io_phases = config.measure_io_phases;
    catalog.background_relaxed_checkpoints = config.background_relaxed_checkpoints;
    catalog.txn_history_bytes = config.txn_history_bytes;
    catalog.slot_max_bytes = config.slot_max_bytes;
    catalog.slot_sync_interval = config.slot_sync_interval;
    catalog.slot_sync_interval_explicit = config.slot_sync_interval_explicit;
    catalog.byte_limits = config.byte_limits;
    catalog.query_limits = config.query_limits;
    catalog.measure_wal_durability = config.measure_wal_durability;
    catalog.shared_durability_segment_bytes = config.shared_durability_segment_bytes;
    return catalog;
}

Table::Lease::Lease(Table* table, ChunkStore* store) noexcept
    : table_(table),
      store_(store) {}

Table::Lease::Lease(Lease&& other) noexcept
    : table_(std::exchange(other.table_, nullptr)),
      store_(std::exchange(other.store_, nullptr)) {}

Table::Lease::~Lease() {
    if (table_ != nullptr) {
        table_->ReleaseLease();
    }
}

Table::Table(
    std::string name,
    std::filesystem::path dir,
    StoreId store_id,
    Geometry geometry,
    TableOptions options,
    std::shared_ptr<ChunkStore> store,
    std::size_t feed_buffer_bytes,
    std::shared_ptr<MigrationHealth> migration_health,
    std::chrono::milliseconds feed_linger)
    : name_(std::move(name)),
      dir_(std::move(dir)),
      store_id_(store_id),
      lineage_(store->lineage()),
      part_(store->part_),
      table_name_(part_ ? ParsePartName(name_).value().first : name_),
      shape_(geometry.config()),
      follower_(store->follower()),
      feed_buffer_bytes_(feed_buffer_bytes),
      effective_feed_buffer_bytes_(options.feed_buffer_bytes.value_or(feed_buffer_bytes)),
      feed_linger_(feed_linger),
      migration_health_(std::move(migration_health)),
      geometry_(std::move(geometry)),
      store_(std::move(store)),
      options_(options),
      indexes_(store_->index_definitions_),
      expiry_frontier_ms_(!follower_ && options.expire_column != 0U &&
          store_->access_mode_ == AccessMode::kReadWrite ? UnixMillisNow() : 0U) {
    slot_excess_ = std::make_shared<FeedExcessPool>();
    slot_max_bytes_ = store_->feed_slots_->max_bytes();
    slot_ack_state_ = std::make_shared<FeedSlotAckState>();
    store_->feed_slots_->UseAckState(slot_ack_state_);
    if (store_->feed_slots_->active() && store_->access_mode_ == AccessMode::kReadWrite) {
        feed_ = std::make_shared<ChangeFeed>(store_id_, FeedBufferBytes(), store_->resources_->feed_budget());
        feed_->Resume(*store_);
        store_->feed_slots_->Start(feed_);
    }
    else if (store_->feed_slots_->ArchiveRequired()) store_->feed_slots_->Start(nullptr);
}

Table::~Table() {
    StopExpiry();
    StopFeedLingerTimer();
    if (store_) store_->feed_slots_->Stop();
    if (feed_) {
        if (store_) store_->feed_.store(nullptr, std::memory_order_seq_cst);
        feed_->End();
    }
}

bool Table::RetainIdleFeed() const {
    std::lock_guard lock(feed_timer_mutex_);
    return feed_linger_deadline_ && std::chrono::steady_clock::now() < *feed_linger_deadline_;
}

bool FeedTestAccess::WaitLingerExpired(Table& table, std::chrono::milliseconds timeout) {
    std::unique_lock lock(table.feed_timer_mutex_);
    return table.feed_timer_cv_.wait_for(lock, timeout, [&] {
        return !table.feed_linger_deadline_ && table.feed_timer_finished_.load(std::memory_order_acquire);
    });
}

bool FeedTestAccess::Capturing(Table& table) {
    auto lease = table.Acquire();
    if (!lease) return false;
    return lease->store().feed_.load(std::memory_order_seq_cst) != nullptr;
}

void FeedTestAccess::ExpireLinger(Table& table) {
    std::lock_guard lock(table.feed_timer_mutex_);
    if (!table.feed_linger_deadline_) throw std::logic_error("table is not lingering");
    table.feed_linger_deadline_ = std::chrono::steady_clock::now();
    table.feed_timer_cv_.notify_all();
}

bool FeedTestAccess::WaitLingerDraining(Table& table, std::chrono::milliseconds timeout) {
    std::unique_lock lock(table.mutex_);
    return table.cv_.wait_for(lock, timeout, [&] {
        return table.state_.load(std::memory_order_seq_cst) == Table::State::kBusy;
    });
}

void FeedTestAccess::CancelLingerTimer(Table& table) {
    std::lock_guard control(table.feed_timer_control_mutex_);
    table.StopFeedLingerTimer();
}

void Table::StopFeedLingerTimer() {
    if (!feed_linger_timer_.joinable()) return;
    feed_linger_timer_.request_stop();
    feed_timer_cv_.notify_all();
    feed_linger_timer_.join();
    feed_linger_timer_ = std::jthread{};
    feed_timer_finished_.store(true, std::memory_order_release);
}

void Table::StartFeedLingerTimer() {
    assert(!feed_linger_timer_.joinable());
    feed_linger_timer_ = std::jthread([this](std::stop_token cancelled) {
        std::unique_lock lock(feed_timer_mutex_);
        try {
            while (!cancelled.stop_requested()) {
                if (!feed_timer_cv_.wait(lock, cancelled, [this] { return feed_linger_deadline_.has_value(); })) break;
                const auto deadline = *feed_linger_deadline_;
                if (feed_timer_cv_.wait_until(lock, cancelled, deadline, [this, deadline] {
                    return !feed_linger_deadline_ || *feed_linger_deadline_ != deadline;
                })) continue;
                if (cancelled.stop_requested()) break;
                lock.unlock();
                const bool expired = ExpireFeedLinger(cancelled);
                lock.lock();
                if (expired) break;
            }
        } catch (const std::exception& error) {
            if (lock.owns_lock()) lock.unlock();
            QuarantineFeedLinger(error, nullptr, false);
            lock.lock();
        }
        feed_timer_finished_.store(true, std::memory_order_release);
        feed_timer_cv_.notify_all();
    });
    feed_timer_finished_.store(false, std::memory_order_release);
}

bool Table::ExpireFeedLinger(std::stop_token cancelled) {
    std::shared_ptr<ChunkStore> store;
    bool admitted = false;
    try {
        store = BeginExclusive(/*closing=*/true, cancelled, &admitted);
        if (!store) return true;
        const bool expires = feed_subscriptions_ == 0U && !RetainIdleFeed();
        if (expires) {
            { std::lock_guard lock(feed_timer_mutex_); feed_linger_deadline_.reset(); }
            if (!store->feed_slots_->active() && feed_) {
                feed_->End();
                feed_.reset();
            }
        }
        // Keep the store alive if Resume or geometry publication throws.
        if (migration_health_->failed.load(std::memory_order_acquire)) {
            watch_end_cause_.store(FeedEndCause::kMigrationRecovery, std::memory_order_release);
            EndExclusive(nullptr, options_);
        }
        else EndExclusive(store, options_, /*check_feed_error=*/true);
        return expires;
    } catch (const std::exception& error) {
        QuarantineFeedLinger(error, std::move(store), admitted);
        return true;
    }
}

void Table::QuarantineFeedLinger(const std::exception& error, std::shared_ptr<ChunkStore> store, bool admitted) noexcept {
    auto report = [&](const std::exception& failure) noexcept {
        try {
            LogMessage(LogLevel::kError, LogComponent::kStore, "feed cleanup failed; the table is fenced until RECOVER TABLE or a restart",
                {{"table", name_}, {"error", failure.what()}});
        } catch (const std::exception& log_error) {
            std::fprintf(stderr, "feed cleanup failed for table %s: %s (logging failed: %s)\n",
                name_.c_str(), failure.what(), log_error.what());
        }
    };
    if (store) store->maintenance_stop_.store(true, std::memory_order_release);
    {
        std::lock_guard lock(mutex_);
        if (store_) store_->maintenance_stop_.store(true, std::memory_order_release);
        feed_cleanup_failed_.store(true, std::memory_order_release);
    }
    watch_end_cause_.store(FeedEndCause::kFenced, std::memory_order_release);
    cv_.notify_all();
    if (admitted) {
        if (!store) { std::lock_guard lock(mutex_); store = store_; }
        if (store) {
            store->feed_.store(nullptr, std::memory_order_seq_cst);
            store->feed_watchers_active_.store(false, std::memory_order_release);
            try { store->feed_slots_->Stop(); }
            catch (const std::exception& cleanup_error) { report(cleanup_error); }
        }
        if (feed_) {
            try { feed_->End(FeedEndCause::kFenced); }
            catch (const std::exception& cleanup_error) { report(cleanup_error); }
        }
    }
    {
        std::lock_guard lock(mutex_);
        if (admitted) store_ = std::move(store);
        // An unowned Busy state belongs to another exclusive operation. Its
        // EndExclusive observes the fence and detaches before publishing.
        if (admitted || state_.load(std::memory_order_seq_cst) == State::kOpen)
            state_.store(State::kFailed, std::memory_order_seq_cst);
    }
    { std::lock_guard lock(feed_timer_mutex_); feed_linger_deadline_.reset(); }
    cv_.notify_all();
    report(error);
}

std::unique_ptr<FeedSubscription> Table::SubscribeFeed(const FeedOptions& options) { return SubscribeFeed(options, false); }
std::unique_ptr<FeedSubscription> Table::SubscribeFeed(const FeedOptions& options, bool slot) {
    if (options.ack_timeout_ms) throw std::invalid_argument("ACK TIMEOUT requires a slot watch");
    if (options.replication && (slot || !options.areas.empty() || options.column_ids || options.no_before ||
            options.chunks || !options.partitions.empty() || !options.channels.empty()))
        throw std::invalid_argument("WATCH REPLICATION takes only AFTER");
    if (options.member) throw std::invalid_argument("MEMBER requires a slot watch");
    if (options.areas.size() > kMaxFeedAreas) throw std::invalid_argument("a watch takes at most 64 areas");
    for (const auto& area : options.areas)
        if (area.first.x > area.last.x || area.first.y > area.last.y) throw std::invalid_argument("feed area bounds are reversed");
    auto channels = options.channels;
    NormalizeFeedChannels(channels);
    std::lock_guard timer_control(feed_timer_control_mutex_);
    if (feed_timer_finished_.load(std::memory_order_acquire)) StopFeedLingerTimer();
    auto store = BeginExclusive();
    if (!store) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
    for (const auto& area : options.areas) {
        if (area.dims != store->geometry_.dims())
            throw std::invalid_argument("feed area dimensionality differs from table");
        (void)store->geometry_.ChunkToLarge(area.first);
        (void)store->geometry_.ChunkToLarge(area.last);
        if (area.dims == 3U && area.first.z > area.last.z)
            throw std::invalid_argument("feed area bounds are reversed");
    }
    if (store->access_mode_ == AccessMode::kReadOnly || store->allow_multiple_processes_)
        throw std::invalid_argument("feed requires a single-process read-write table");
    if (options.column_ids) {
        std::vector<std::uint32_t> seen;
        if (options.column_ids->empty()) throw std::invalid_argument("feed projection must name at least one column");
        const auto& columns = store->geometry().layout().schema().columns;
        for (const auto id : *options.column_ids) {
            if (std::none_of(columns.begin(), columns.end(), [&](const auto& column) { return column.id == id; }))
                throw std::invalid_argument("unknown feed projection id");
            if (std::find(seen.begin(), seen.end(), id) != seen.end()) throw std::invalid_argument("duplicate feed projection id");
            seen.push_back(id);
        }
    }
    if (feed_ && options.buffer_bytes && *options.buffer_bytes != feed_->budget()) {
        if (feed_subscriptions_ != 0U || !store->feed_slots_->active())
            throw std::invalid_argument("feed buffer bytes differ from the active feed");
        // Slot-only history is recoverable from its WAL archives. Establish
        // the server's configured ring budget before the first socket reader.
        feed_->End();
        feed_.reset();
    }
    if (!feed_) feed_ = std::make_shared<ChangeFeed>(store_id_, options.buffer_bytes.value_or(FeedBufferBytes()),
        store->resources_->feed_budget());
    ScopeExit unused_feed([&] {
        if (feed_subscriptions_ == 0U && !store->feed_slots_->active()) {
            { std::lock_guard timer_lock(feed_timer_mutex_); feed_linger_deadline_.reset(); }
            StopFeedLingerTimer();
            store->feed_.store(nullptr, std::memory_order_seq_cst);
            feed_->End();
            feed_.reset();
        }
    });
    { std::lock_guard timer_lock(feed_timer_mutex_); feed_linger_deadline_.reset(); }
    feed_timer_cv_.notify_all();
    if (feed_linger_.count() > 0 && !feed_linger_timer_.joinable()) StartFeedLingerTimer();
    SetReplicationCapture(*store, options.replication || feed_->has_replication_watchers());
    feed_->Resume(*store, !options.replication || feed_->has_ordinary_watchers());
    auto subscription = feed_->Subscribe(weak_from_this(), options, std::move(channels), slot);
    ++feed_subscriptions_;
    store->feed_watchers_active_.store(true, std::memory_order_release);
    unused_feed.Dismiss();
    return subscription;
}

void Table::SetReplicationCapture(ChunkStore& store, bool enabled) {
    // Ordinary table controls and watches do not take the checkpoint lock here.
    if (!enabled && !store.replication_checkpoint_feed_ && !(feed_ && feed_->capturing_replication())) return;
    if (enabled && store.replication_checkpoint_feed_ == feed_) return;
    std::lock_guard publication(store.checkpoint_publish_mutex_);
    if (enabled) {
        feed_->EnableReplication(store);
        store.replication_checkpoint_feed_ = feed_;
    } else {
        if (feed_) feed_->DisableReplication();
        store.replication_checkpoint_feed_.reset();
    }
}

void Table::ReleaseFeed(const std::shared_ptr<ChangeFeed>& feed) {
    // Subscription destruction must finish even after migration admission
    // closes. This admission is restricted to subscription cleanup.
    std::lock_guard timer_control(feed_timer_control_mutex_);
    auto store = BeginExclusive(/*closing=*/true);
    if (!store) return;
    ScopeExit serving([&] {
        if (migration_health_->failed.load(std::memory_order_acquire)) {
            store.reset();
            watch_end_cause_.store(FeedEndCause::kMigrationRecovery, std::memory_order_release);
            EndExclusive(nullptr, options_);
        } else EndExclusive(std::move(store), options_);
    });
    if (feed_ != feed) return;
    if (--feed_subscriptions_ == 0U) {
        if (!store->feed_slots_->active() && feed_->HasError()) {
            // A failed ring has no resumable history. Let a fresh reader
            // establish its floor immediately instead of inheriting the error.
            { std::lock_guard timer_lock(feed_timer_mutex_); feed_linger_deadline_.reset(); }
            StopFeedLingerTimer();
            feed_->End();
            feed_.reset();
        } else if (feed_linger_.count() > 0 &&
            !migration_health_->failed.load(std::memory_order_acquire)) {
            { std::lock_guard timer_lock(feed_timer_mutex_);
              feed_linger_deadline_ = std::chrono::steady_clock::now() + feed_linger_; }
            feed_timer_cv_.notify_all();
        } else if (!store->feed_slots_->active()) {
            feed_->End();
            feed_.reset();
        } else StopFeedLingerTimer();
    }
}

std::shared_lock<BackupMaintenanceGate> TableCatalog::LockFeatureMetadataShared() {
    if (!feature_metadata_gate_.lock_shared(StatementStopToken())) CheckStatementCancellation();
    std::shared_lock lock(feature_metadata_gate_, std::adopt_lock);
    CheckStatementCancellation();
    return lock;
}

std::unique_lock<BackupMaintenanceGate> TableCatalog::LockFeatureMetadata() {
    if (!feature_metadata_gate_.lock(StatementStopToken())) CheckStatementCancellation();
    std::unique_lock lock(feature_metadata_gate_, std::adopt_lock);
    CheckStatementCancellation();
    return lock;
}

void Table::StopFeed() {
    std::lock_guard timer_control(feed_timer_control_mutex_);
    StopFeedLingerTimer();
    { std::lock_guard timer_lock(feed_timer_mutex_); feed_linger_deadline_.reset(); }
    auto store = BeginExclusive();
    if (!store) return;
    ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
    if (feed_) feed_->End();
    feed_.reset();
    feed_subscriptions_ = 0U;
    store->feed_watchers_active_.store(false, std::memory_order_release);
    if (store->feed_slots_->active())
        feed_ = std::make_shared<ChangeFeed>(store_id_, FeedBufferBytes(), store->resources_->feed_budget());
}

FeedSlotRecord Table::NewFeedSlot(std::string_view name, const FeedSlotFilters& given, std::optional<std::string> owner,
    std::uint32_t partitions) {
    RequireValidFeedSlotName(name);
    // A slot records each area and channel set in one order.
    auto filters = given;
    SortFeedAreas(filters.areas);
    NormalizeFeedChannels(filters.channels);
    if (filters.areas.size() > kMaxFeedAreas) throw std::invalid_argument("a slot takes at most 64 areas");
    if (owner) RequireValidFeedSlotOwner(*owner);
    if (partitions == 0U || partitions > kMaxFeedSlotPartitions) throw std::invalid_argument("PARTITIONS must be between 1 and 256");
    FeedSlotRecord wanted;
    wanted.name = std::string(name);
    wanted.filters = std::move(filters);
    wanted.owner = std::move(owner);
    if (partitions > 1U) wanted.partitions.assign(partitions, FeedSlotPartition{0U, false});
    return wanted;
}

std::optional<FeedSlot> Table::KeepsFeedSlot(const FeedSlotRecord& wanted, bool owner_given) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    auto& store = lease->store();
    if (store.access_mode_ != AccessMode::kReadWrite || store.allow_multiple_processes_)
        throw std::invalid_argument("feed slots require a single-process read-write table");
    store.ThrowIfDurabilityPoisoned();
    auto slots = store.feed_slots_->List(true);
    const auto existing = std::find_if(slots.begin(), slots.end(), [&](const auto& slot) { return slot.name == wanted.name; });
    if (existing == slots.end()) return std::nullopt;
    if (existing->filters != wanted.filters) throw FeedSlotFiltersError("feed slot filters differ from existing slot");
    if (existing->partitions.size() != wanted.partitions.size())
        throw FeedSlotFiltersError("feed slot partitions differ from existing slot");
    if (owner_given && existing->owner != wanted.owner) throw FeedSlotFiltersError("feed slot owner differs from existing slot");
    return std::move(*existing);
}

void Table::RequireNewFeedSlot(const ChunkStore& store, const FeedSlotRecord& wanted) const {
    if (store.access_mode_ != AccessMode::kReadWrite || store.allow_multiple_processes_)
        throw std::invalid_argument("feed slots require a single-process read-write table");
    store.ThrowIfDurabilityPoisoned();
    RequireFeature(store.features(), *FindFeature("feed_slots"));
    if (!wanted.filters.empty()) RequireFeature(store.features(), *FindFeature("slot_filters"));
    if (!wanted.partitions.empty()) RequireFeature(store.features(), *FindFeature("slot_partitions"));
    // Validate the complete filter before baseline, feature or record publication.
    FeedSlotRecords alone;
    alone.epoch = store_id_;
    alone.dims = store.geometry_.dims();
    alone.slots.push_back(wanted);
    (void)SerializeFeedSlotRecords(alone);
    if (wanted.filters.column_ids) {
        const auto& columns = store.geometry_.layout().schema().columns;
        for (const auto id : *wanted.filters.column_ids)
            if (std::none_of(columns.begin(), columns.end(), [&](const auto& column) { return column.id == id; }))
                throw std::invalid_argument("slot projection references an unknown column id");
    }
    const auto slots = store.feed_slots_->List(true);
    if (std::any_of(slots.begin(), slots.end(), [&](const auto& slot) { return slot.name == wanted.name; }))
        throw std::invalid_argument("feed slot already exists: " + wanted.name);
    // Refuse a slot the records cannot hold before any baseline work.
    store.feed_slots_->RequireRoom(wanted);
}

FeedSlot Table::CreateFeedSlot(std::string_view name, bool if_not_exists, const FeedSlotFilters& given,
    std::optional<std::string> owner, bool owner_given, std::uint32_t partitions) {
    auto wanted = NewFeedSlot(name, given, std::move(owner), partitions);
    std::lock_guard ddl(ddl_mutex_);
    RequireLocalDdl("CREATE SLOT");
    if (if_not_exists)
        if (auto existing = KeepsFeedSlot(wanted, owner_given)) return std::move(*existing);
    RequireUserFeedSlotName(name);
    {
        const auto lease = Acquire();
        if (!lease) throw TableNotFoundError("table was dropped");
        RequireFeature(lease->store().features(), *FindFeature("feed_slots"));
        if (!wanted.filters.empty()) RequireFeature(lease->store().features(), *FindFeature("slot_filters"));
        if (partitions > 1U) RequireFeature(lease->store().features(), *FindFeature("slot_partitions"));
    }
    auto store = BeginExclusive();
    if (!store) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
    RequireNewFeedSlot(*store, wanted);
    // Allocate before publishing a slot. Maintenance and cross-table eviction
    // do not take Table leases, so quiesce both before changing cached flags.
    if (!feed_) feed_ = std::make_shared<ChangeFeed>(store_id_, FeedBufferBytes(), store->resources_->feed_budget());
    store->StopMaintenanceThread();
    ScopeExit maintenance([&] {
        try { store->StartMaintenanceThread(); }
        catch (const std::exception& error) { store->PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
    });
    std::unique_lock eviction_lock(store->resources_->stores_mutex_);
    PrepareFeedSlotBaseline(*store);
    return store->feed_slots_->Create(name, store->version_clock_.load(std::memory_order_seq_cst) - 1U, false, wanted.filters,
        std::move(wanted.owner), partitions);
}

void Table::PrepareFeedSlotBaseline(ChunkStore& store) {
    if (!store.feed_slots_->active()) {
        // A pre-slot WAL may outlive a checkpoint whose image also contains
        // staged frames absent from that WAL. Normalize this baseline before
        // promising history, so every future segment has an exact old image.
        std::set<ChunkCoord> coordinates;
        {
            std::lock_guard chunks_lock(store.large_chunks_mutex_);
            for (const auto& [_, large] : store.large_chunks_) {
                std::lock_guard large_lock(large->mutex);
                for (const auto& [coord, chunk] : large->chunks)
                    if (!chunk->wal_batch.empty() || chunk->wal_bytes != 0U)
                        coordinates.insert(coord);
            }
        }
        for (const auto& directory : std::filesystem::directory_iterator(dir_)) {
            if (!directory.is_directory() || directory.path().filename().string().rfind("L_", 0U) != 0U) continue;
            for (const auto& file : std::filesystem::directory_iterator(directory.path())) {
                if (file.path().extension() != ".wal") continue;
                ChunkCoord coord;
                if (!ParseChunkFilePath(file.path().lexically_relative(dir_), store.geometry_, &coord))
                    throw std::runtime_error("pre-slot WAL has noncanonical coordinate placement: " + file.path().string());
                coordinates.insert(coord);
            }
        }
        for (const auto& coord : coordinates) {
            auto chunk = store.TryGetLoadedChunk(coord);
            if (!chunk) {
                // A temporary off-cache state avoids cache admission invoking
                // the global evictor whose registry is quiesced here.
                auto loaded = store.LoadChunkPayload(coord, true);
                if (loaded.revision == 0U) continue;
                BringChunkColumnsToSchema(store.geometry_, loaded.schema_version,
                    store.geometry_.chunk_schema().version, &loaded.chunk_columns);
                BringToCurrentSchema(store.geometry_, loaded.schema_version, loaded.presence_bitmap, &loaded.payload, &loaded.vars);
                chunk = std::make_shared<ChunkStore::RegularChunk>(std::move(loaded.payload), std::move(loaded.presence_bitmap));
                chunk->vars = std::move(loaded.vars);
                chunk->chunk_columns = std::move(loaded.chunk_columns);
                chunk->version = loaded.revision;
                chunk->written = loaded.revision != 0U;
                chunk->commit_time_ms = loaded.commit_time_ms;
                chunk->wal_bytes = loaded.wal_bytes;
                chunk->wal_header_written = loaded.wal_header_written;
                chunk->wal_size_needs_probe = loaded.wal_header_written;
                if (loaded.revision != 0U) store.RaiseVersionClockAbove(loaded.revision);
            }
            std::unique_lock chunk_lock(chunk->mutex);
            if (!chunk->written) continue;
            store.AwaitChunkFilesLocked(chunk_lock, *chunk);
            store.CheckpointChunk(coord, chunk);
        }
        store.feed_slots_->prefix_index().Clear();
    }
}

void Table::DropFeedSlot(std::string_view name, bool if_exists) {
    RequireValidFeedSlotName(name);
    std::lock_guard ddl(ddl_mutex_);
    if (if_exists) {
        auto lease = Acquire();
        if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
        auto& store = lease->store();
        if (store.access_mode_ != AccessMode::kReadWrite || store.allow_multiple_processes_)
            throw std::invalid_argument("feed slots require a single-process read-write table");
        store.ThrowIfDurabilityPoisoned();
        const auto slots = store.feed_slots_->List(true);
        if (std::none_of(slots.begin(), slots.end(), [&](const auto& slot) { return slot.name == name; })) return;
    }
    auto store = BeginExclusive();
    if (!store) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
    if (store->access_mode_ != AccessMode::kReadWrite || store->allow_multiple_processes_)
        throw std::invalid_argument("feed slots require a single-process read-write table");
    store->ThrowIfDurabilityPoisoned();
    if (store->managed_) throw std::logic_error("a managed table changes its slots only through the replication log");
    const std::string key(name);
    store->feed_slots_->Drop(name);
    InvalidateFeedSlotClaims(key);
    store->feed_slots_->Retain();
    if (!store->feed_slots_->active() && feed_subscriptions_ == 0U && feed_ && !RetainIdleFeed()) {
        feed_->End();
        feed_.reset();
    }
}

void Table::InvalidateFeedSlotClaims(const std::string& name) {
    if (const auto claimed = slot_claims_.find(name); claimed != slot_claims_.end()) {
        for (const auto& held : claimed->second)
            if (const auto claim = held.lock()) claim->valid.store(false, std::memory_order_release);
        slot_claims_.erase(claimed);
    }
    if (const auto group = slot_groups_.find(name); group != slot_groups_.end()) {
        group->second->Invalidate();
        slot_groups_.erase(group);
    }
}

std::vector<FeedSlot> Table::ListFeedSlots(bool include_lost, std::string_view prefix,
    const std::function<void(std::size_t)>& reserve) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    return ListFeedSlots(*lease, include_lost, prefix, reserve);
}

std::optional<std::vector<FeedSlot>> Table::TryListFeedSlots(bool include_lost) {
    migration_health_->Check();
    const auto lease = TryAcquire();
    if (!lease) return std::nullopt;
    return ListFeedSlots(*lease, include_lost);
}

std::vector<FeedSlot> Table::ListFeedSlots(const Lease& lease, bool include_lost, std::string_view prefix,
    const std::function<void(std::size_t)>& reserve) {
    auto slots = lease.store().feed_slots_->List(include_lost, prefix, reserve);
    const auto& columns = lease.store().geometry().layout().schema().columns;
    for (auto& slot : slots) {
        slot.partition_holders.resize(FeedSlotPartitionCount(slot.partitions));
        auto latest_ack = FeedSlotClaim::kNoAck;
        const auto attach = [&](const FeedSlotClaim& claim) {
            const auto ack = claim.last_ack.load(std::memory_order_acquire);
            const auto holder = std::make_shared<const FeedSlotHolder>(FeedSlotHolder{
                .user = claim.user, .peer = claim.peer,
                .last_ack = ack == FeedSlotClaim::kNoAck ? std::nullopt :
                    std::optional{std::chrono::steady_clock::time_point(std::chrono::steady_clock::duration(ack))}});
            if (!slot.attached) {
                slot.watch_user = claim.user;
                slot.peer = claim.peer;
            } else {
                // A slot-level peer can name only a single connection.
                slot.watch_user.clear();
                slot.peer.clear();
            }
            slot.attached = true;
            latest_ack = std::max(latest_ack, ack);
            if (claim.partitions.empty()) std::fill(slot.partition_holders.begin(), slot.partition_holders.end(), holder);
            else for (const auto partition : claim.partitions) slot.partition_holders.at(partition) = holder;
        };
        if (const auto group = slot_groups_.find(slot.name); group != slot_groups_.end()) {
            for (const auto& claim : group->second->ReadyClaims()) {
                attach(*claim);
                if (auto* hook = lease.store().feed_slots_->hook_.load(std::memory_order_acquire))
                    hook->Run(FeedSlotTestHook::Point::kAfterMemberHolder, 0U);
            }
        } else if (const auto claimed = slot_claims_.find(slot.name); claimed != slot_claims_.end()) {
            for (const auto& held : claimed->second)
                if (const auto claim = held.lock(); claim && claim->valid.load(std::memory_order_acquire) &&
                    !claim->takeover_reserved) attach(*claim);
        }
        if (latest_ack != FeedSlotClaim::kNoAck)
            slot.last_ack = std::chrono::steady_clock::time_point(std::chrono::steady_clock::duration(latest_ack));
        if (!slot.filters.column_ids) continue;
        for (const auto id : *slot.filters.column_ids) {
            const auto at = std::find_if(columns.begin(), columns.end(), [&](const auto& column) { return column.id == id; });
            slot.column_names.push_back(at == columns.end() ? std::nullopt : std::optional<std::string>(at->name));
        }
    }
    return slots;
}

Table::FeedCounts Table::CountFeeds(const Lease& lease) const {
    const auto bytes = FeedBytes(lease);
    return FeedCounts{.slots = lease.store().feed_slots_->size(), .watches = feed_subscriptions_, .feed_bytes = bytes};
}

std::size_t Table::FeedBytes(const Lease& lease) const {
    if (lease.table_ != this) throw std::logic_error("feed counts need a lease of their table");
    // Subscriptions and the feed change only in exclusive sections, which wait
    // for leases.
    return feed_ ? feed_->bytes_.load(std::memory_order_relaxed) : 0U;
}

bool Table::SlotFrontierFrozen(const Lease& lease) const {
    if (lease.table_ != this) throw std::logic_error("slot frontier state needs a lease of its table");
    // FeedSlots::SyncImpl refuses a fail-closed store, and the slot worker stops.
    const auto& store = lease.store();
    return store.feed_slots_active_.load(std::memory_order_acquire) &&
           store.durability_poisoned_.load(std::memory_order_acquire);
}

std::vector<std::uint32_t> Table::ResolveFeedColumns(const std::vector<std::string>& names) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    const auto& columns = lease->store().geometry().layout().schema().columns;
    std::vector<std::uint32_t> ids;
    for (const auto& name : names) {
        const auto at = std::find_if(columns.begin(), columns.end(), [&](const auto& column) { return column.name == name; });
        if (at == columns.end()) throw std::invalid_argument("unknown feed column: " + name);
        if (std::find(ids.begin(), ids.end(), at->id) != ids.end()) throw std::invalid_argument("duplicate feed column: " + name);
        ids.push_back(at->id);
    }
    if (ids.empty()) throw std::invalid_argument("feed projection must name at least one column");
    return ids;
}

std::pair<FeedSlot, std::shared_ptr<FeedSlotClaim>> Table::ClaimFeedSlot(std::string_view name,
    const FeedOptions& options, bool takeover, std::string user,
    const std::function<void(std::string_view)>& authorize_owner, std::string peer, const SlotLeadership* leadership) {
    std::shared_ptr<FeedSlotClaim> old;
    std::shared_ptr<FeedSlotClaim> replacement;
    std::shared_ptr<SlotWatch> owner;
    auto channels = options.channels;
    NormalizeFeedChannels(channels);
    std::vector<std::uint16_t> partitions;
    const auto validate = [&](ChunkStore& store) {
        if (store.access_mode_ != AccessMode::kReadWrite || store.allow_multiple_processes_)
            throw std::invalid_argument("feed slots require a single-process read-write table");
        if (leadership && slot_term_ != leadership->term) {
            // The caller adds the leader: nobody asks the election about it with
            // a table closed.
            if (leadership->term < slot_term_) throw ReplicationWriteRefused("not_leader", {}, {});
            // Another leader delivered the slots since then, so nobody holds one
            // here. A watch of the earlier term ends by itself.
            for (const auto& [_, claims] : slot_claims_)
                for (const auto& held : claims)
                    if (const auto claim = held.lock()) claim->valid.store(false, std::memory_order_release);
            slot_claims_.clear();
            for (const auto& [_, group] : slot_groups_) group->Invalidate();
            slot_groups_.clear();
            slot_term_ = leadership->term;
        }
        auto slot = store.feed_slots_->Get(name);
        if (slot.owner && authorize_owner) authorize_owner(*slot.owner);
        if (slot.lost) throw FeedSlotLostError(slot.schema_filter_lost ? "feed slot projected column was dropped" : "feed slot exceeded its retention limit",
            slot.schema_filter_lost ? "schema_filter" : "retention_limit");
        // The same areas in any order or repeated keep the same chunks, as for
        // a watch without SLOT.
        auto areas = options.areas;
        SortFeedAreas(areas);
        if ((!areas.empty() && areas != slot.filters.areas) ||
            (!channels.empty() && channels != slot.filters.channels) ||
            (options.column_ids && options.column_ids != slot.filters.column_ids) ||
            (options.no_before && !slot.filters.no_before) || (options.chunks && !slot.filters.chunks))
            throw FeedSlotFiltersError("feed slot filters differ from WATCH filters");
        // Naming every partition, or partition 0 of a slot without partitions, holds the whole slot.
        partitions = NormalizeFeedSlotPartitions(options.partitions, FeedSlotPartitionCount(slot.partitions));
        return slot;
    };
    // The manual watches holding a partition this one asks for. The group
    // coordinator arbitrates member claims. A stale claim leaves the list.
    const auto holders = [&](std::vector<std::weak_ptr<FeedSlotClaim>>& claims) {
        std::erase_if(claims, [](const auto& held) {
            const auto claim = held.lock();
            return !claim || !claim->valid.load(std::memory_order_acquire);
        });
        std::vector<std::shared_ptr<FeedSlotClaim>> result;
        for (const auto& held : claims)
            if (auto claim = held.lock(); claim && FeedSlotPartitionsOverlap(claim->partitions, partitions))
                result.push_back(std::move(claim));
        return result;
    };
    const auto make_claim = [&](ChunkStore& store) {
        auto claim = std::make_shared<FeedSlotClaim>(std::string(name), store.version_clock_.load(std::memory_order_seq_cst) - 1U, slot_output_bytes_, slot_excess_, std::move(user), std::move(peer));
        claim->partitions = partitions;
        if (leadership) claim->term = leadership->term;
        return claim;
    };
    if (options.member) {
        RequireValidFeedSlotName(*options.member);
        if (!options.ack_timeout_ms || takeover || options.after || !options.partitions.empty())
            throw std::invalid_argument("MEMBER requires ACK TIMEOUT and disallows TAKEOVER, AFTER and PARTITION");
        if (*options.ack_timeout_ms > INT32_MAX)
            throw std::invalid_argument("member ACK TIMEOUT must be at most 2147483647 milliseconds");
        std::shared_ptr<FeedSlotGroup> group;
        std::shared_ptr<FeedSlotClaim> claim;
        bool reserved = false;
        ScopeExit abandon([&] {
            if (!reserved) return;
            group->Finish(claim, FeedSlotGroup::End::kAbandon, FeedSlotGroup::Clock::now());
            if (options.notify) options.notify();
        });
        {
            auto store = BeginExclusive();
            if (!store) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
            ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
            const auto slot = validate(*store);
            if (slot.partitions.empty()) throw std::invalid_argument("MEMBER requires a partitioned slot");
            if (const auto claims = slot_claims_.find(std::string(name));
                claims != slot_claims_.end() && !holders(claims->second).empty())
                throw FeedSlotBusyError("feed slot already has a manual watch");
            if (const auto found = slot_groups_.find(name); found != slot_groups_.end()) group = found->second;
            else {
                if (auto* hook = store->feed_slots_->hook_.load(std::memory_order_acquire))
                    hook->Run(FeedSlotTestHook::Point::kBeforeMemberGroupCreate, 0U);
                group = std::make_shared<FeedSlotGroup>(FeedSlotPartitionCount(slot.partitions));
                slot_groups_.emplace(name, group);
            }
            claim = make_claim(*store);
            claim->group = group;
            claim->member = *options.member;
            if (!slot_member_incarnation_) slot_member_incarnation_ = NewStoreId();
            if (next_slot_member_generation_ == 0U) throw std::length_error("slot member generations exhausted");
            claim->generation = StoreIdHex(*slot_member_incarnation_) + "-" + std::to_string(next_slot_member_generation_++);
            group->Reserve(claim, *options.ack_timeout_ms, authorize_owner, !slot.owner);
            reserved = true;
        }
        // The old generations need both table admission and I/O to finish.
        // Neither is held while we wait for them.
        if (options.notify) options.notify();
        group->Await(claim);
        auto slot = ReadClaimedMemberSlot(claim);
        abandon.Dismiss();
        return {std::move(slot), std::move(claim)};
    }
    {
        auto store = BeginExclusive();
        if (!store) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
        ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
        auto slot = validate(*store);
        if (!slot.partitions.empty()) {
            if (const auto group = slot_groups_.find(name); group != slot_groups_.end()) {
                if (group->second->Refresh(FeedSlotGroup::Clock::now()))
                    throw FeedSlotBusyError("feed slot has a member group", "group_active");
                slot_groups_.erase(group);
            }
        }
        auto& claims = slot_claims_[std::string(name)];
        const auto held = holders(claims);
        if (std::any_of(held.begin(), held.end(), [](const auto& claim) {
            return claim->takeover_reserved || claim->takeover_pending.load(std::memory_order_acquire);
        }))
            throw FeedSlotBusyError("feed slot ownership handoff is pending", "takeover_pending");
        if (held.empty()) {
            auto claim = make_claim(*store);
            claims.push_back(claim);
            return {FeedSlotPartitionView(std::move(slot), partitions), std::move(claim)};
        }
        if (!takeover) throw FeedSlotBusyError("feed slot already has a watch");
        // TAKEOVER replaces one watch.
        if (held.size() != 1U) throw FeedSlotBusyError("feed slot partitions are held by several watches");
        old = held.front();
        if (authorize_owner) authorize_owner(old->user);
        {
            std::lock_guard lock(old->owner_mutex);
            owner = old->owner.lock();
            if (!owner || !owner->takeover_ready_.load(std::memory_order_acquire))
                throw FeedSlotBusyError("feed slot owner is attaching or returning", "takeover_pending");
            if (auto* hook = owner->hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeTakeoverReservation, 0U);
            // Reserve the entire request before the displaced watch is fenced.
            // If the decision throws, the weak reservation expires in place.
            auto reserved = make_claim(*store);
            reserved->takeover_reserved = true;
            claims.push_back(reserved);
            EnterStatementDecision();
            replacement = std::move(reserved);
            old->takeover_pending.store(true, std::memory_order_release);
        }
    }
    ScopeExit pending([&] { old->takeover_pending.store(false, std::memory_order_release); });
    if (auto* hook = owner->hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterTakeoverReserved, 0U);
    // No table lease or catalog lock survives this wait. The old generation
    // publishes only accepted ACKs and confirms the socket was actually closed.
    owner->RequestTakeoverAndWait();
    // If the old connection ended just before the fence, its normal cleanup
    // may have staged an ACK without forcing the batch. Complete that accepted
    // position before publishing a replacement generation too.
    std::uint64_t acknowledged;
    { std::lock_guard lock(owner->mutex_); acknowledged = owner->acknowledged_; }
    StageClaimedFeedSlotAck(old, {store_id_, acknowledged});
    if (leadership) {
        leadership->await_progress([&] { return ReadClaimedFeedSlotStatus(old).position.revision >= acknowledged; });
    } else {
        if (ReadClaimedFeedSlotStatus(old).durable_watermark < acknowledged) SyncClaimedFeedSlot(old);
        FlushClaimedFeedSlotAcks(old, true);
        if (ReadClaimedFeedSlotStatus(old).position.revision < acknowledged)
            throw std::logic_error("takeover did not persist the accepted ACK");
    }
    auto store = BeginExclusive();
    if (!store) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
    const auto found = slot_claims_.find(std::string(name));
    if (!replacement->valid.load(std::memory_order_acquire) || !old->valid.load(std::memory_order_acquire) ||
        found == slot_claims_.end())
        throw FeedSlotLostError("feed slot was removed during takeover", "slot_dropped");
    auto slot = FeedSlotPartitionView(validate(*store), replacement->partitions);
    old->valid.store(false, std::memory_order_release);
    std::erase_if(found->second, [&](const auto& claim) { return claim.lock() == old; });
    replacement->completed = store->version_clock_.load(std::memory_order_seq_cst) - 1U;
    replacement->takeover_reserved = false;
    return {std::move(slot), std::move(replacement)};
}

std::string Table::BindClaimedFeedSlotOwner(const std::shared_ptr<FeedSlotClaim>& claim,
    const std::function<void(std::string_view)>& authorize_owner) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    return lease->store().feed_slots_->BindOwner(claim->name, claim->user, authorize_owner);
}

std::optional<std::string> Table::ClaimedFeedSlotOwner(const std::shared_ptr<FeedSlotClaim>& claim,
    const std::function<void(std::string_view)>& authorize_owner) {
    const auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    auto slot = lease->store().feed_slots_->Get(claim->name);
    if (slot.owner) authorize_owner(*slot.owner);
    if (slot.lost) throw FeedSlotLostError(slot.schema_filter_lost ? "feed slot projected column was dropped" : "feed slot exceeded its retention limit",
        slot.schema_filter_lost ? "schema_filter" : "retention_limit");
    return std::move(slot.owner);
}

FeedSlotStatus Table::ReadClaimedFeedSlotStatus(const std::shared_ptr<FeedSlotClaim>& claim, SlotWatch* ready_slot) {
    auto lease = [&]() -> std::optional<Lease> {
        if (ready_slot) {
            CheckStatementCancellation();
            migration_health_->Check();
            if (auto ready = TryAcquire()) return ready;
            ready_slot->FlushSocketWake();
        }
        return Acquire();
    }();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    return lease->store().feed_slots_->GetStatus(claim->name, claim->partitions);
}

FeedSlot Table::ReadClaimedMemberSlot(const std::shared_ptr<FeedSlotClaim>& claim) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    auto& slots = *lease->store().feed_slots_;
    if (auto* hook = slots.hook_.load(std::memory_order_acquire))
        hook->Run(FeedSlotTestHook::Point::kAfterMemberClaim, 0U);
    const auto slot = slots.Get(claim->name);
    if (slot.lost) throw FeedSlotLostError(slot.schema_filter_lost ? "feed slot projected column was dropped" : "feed slot exceeded its retention limit",
        slot.schema_filter_lost ? "schema_filter" : "retention_limit");
    return FeedSlotPartitionView(slot, claim->partitions);
}

void Table::SyncClaimedFeedSlot(const std::shared_ptr<FeedSlotClaim>& claim) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    auto& store = lease->store();
    (void)store.feed_slots_->GetStatus(claim->name);
    store.feed_slots_->Sync(feed_->CompletedWatermark());
}

FeedArchiveReader Table::ReadFeedArchiveForSlot(std::string_view name, FeedPosition after) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    return lease->store().feed_slots_->ReaderCompletedPrefix(name, after);
}

void Table::StageClaimedFeedSlotAck(const std::shared_ptr<FeedSlotClaim>& claim, FeedPosition position) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    lease->store().feed_slots_->StageAck(claim->name, position, claim->partitions, claim->term);
}

bool Table::TryStageClaimedFeedSlotAck(const std::shared_ptr<FeedSlotClaim>& claim, FeedPosition position) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    return lease->store().feed_slots_->TryStageAck(claim->name, position, claim->partitions, claim->term);
}

void Table::PersistClaimedMemberAck(const std::shared_ptr<FeedSlotClaim>& claim, FeedPosition position, std::uint64_t& written) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    auto& slots = *lease->store().feed_slots_;
    if (slots.PersistMemberAck(claim->name, position, claim->partitions)) {
        // The records already cover this ACK. A later archive-cleanup
        // exception must not be reported as a failed ACK to the group.
        written = position.revision;
        slots.Retain();
    }
}

void Table::FlushClaimedFeedSlotAcks(const std::shared_ptr<FeedSlotClaim>& claim, bool force) {
    auto lease = Acquire();
    if (!lease) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    if (!claim->valid.load(std::memory_order_acquire)) throw FeedSlotLostError("feed slot was removed", "slot_dropped");
    auto& slots = *lease->store().feed_slots_;
    (void)slots.GetStatus(claim->name);
    if (slots.FlushAcks(force) == FeedSlots::AckFlush::kPublished) slots.Retain();
}

void Table::AdvanceFeedSlot(std::string_view name, FeedPosition position) {
    auto store = BeginExclusive();
    if (!store) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
    if (store->access_mode_ != AccessMode::kReadWrite || store->allow_multiple_processes_)
        throw std::invalid_argument("feed slots require a single-process read-write table");
    store->feed_slots_->Advance(name, position);
    store->feed_slots_->Retain();
}

FeedArchiveReader Table::ReadFeedArchive(FeedPosition after) {
    auto store = BeginExclusive();
    if (!store) throw TableNotFoundError("table '" + table_name_ + "' was dropped");
    ScopeExit serving([&] { EndExclusive(std::move(store), options_); });
    store->StopMaintenanceThread();
    ScopeExit maintenance([&] {
        try { store->StartMaintenanceThread(); }
        catch (const std::exception& error) { store->PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
    });
    std::unique_lock eviction_lock(store->resources_->stores_mutex_);
    return store->feed_slots_->Reader(after);
}

Geometry Table::geometry() const {
    std::lock_guard lock(mutex_);
    return geometry_;
}

TableInfo Table::Info(bool include_build) const {
    std::lock_guard lock(mutex_);
    const auto* build = include_build && index_build_ && index_build_->store_owner.lock() == store_
        ? index_build_.get() : nullptr;
    return TableInfo{
        .name = name_,
        .store_id = store_id_,
        .geometry = geometry_.config(),
        .schema = geometry_.layout().schema(),
        .options = options_,
        .feed_buffer_bytes = FeedBufferBytes(),
        .slot_max_bytes = slot_max_bytes_,
        .chunk_schema = geometry_.chunk_schema(),
        .follower = follower_,
        .indexes = indexes_ ? *indexes_ : std::vector<TableIndexDefinition>{},
        .building_index = build ? std::optional(build->definition) : std::nullopt,
        .index_chunks_done = build ? build->chunks_done.load(std::memory_order_relaxed) : 0U,
        .index_chunks_total = build ? build->chunks_total.load(std::memory_order_relaxed) : 0U,
        .part = part_,
    };
}

void Table::RequireLocalDdl(std::string_view verb) const {
    if (follower_)
        throw TableArgumentError("follower", "table '" + name_ + "' is a follower: " + std::string(verb) +
            " is refused; it changes only through APPLY");
}

const char* Table::FenceReason() const {
    // store_ cannot close while mutex_ is held: BeginExclusive takes it under mutex_.
    std::lock_guard lock(mutex_);
    if (feed_cleanup_failed_.load(std::memory_order_acquire)) return kFenceFeed;
    return store_ ? StoreFenceReason(*store_) : nullptr;
}

const char* Table::StoreFenceReason(const ChunkStore& store) {
    if (store.durability_poisoned_.load(std::memory_order_acquire)) return kFenceDurability;
    if (store.SnapshotGenerationFailed()) return kFenceSnapshot;
    if (store.SecondaryIndexRecoveryRequired()) return kFenceIndexLayers;
    return nullptr;
}

bool Table::ServesUnfenced() const {
    std::lock_guard lock(mutex_);
    return state_.load(std::memory_order_seq_cst) == State::kOpen && store_ &&
           !feed_cleanup_failed_.load(std::memory_order_acquire) && StoreFenceReason(*store_) == nullptr;
}

std::optional<Table::Lease> Table::Acquire() {
    while (true) {
        CheckStatementCancellation();
        migration_health_->Check();
        active_leases_.fetch_add(1, std::memory_order_seq_cst);
        const State state = state_.load(std::memory_order_seq_cst);
        if (state == State::kOpen) {
            return Lease(this, store_.get());
        }
        // Not open: take the count back (waking an exclusive operation
        // waiting for it to drain), then report the drop or wait for the
        // reopen to finish.
        ReleaseLease();
        // A table recovered after its feed cleanup failed is gone: its name
        // holds the recovered table.
        if (state == State::kGone) {
            return std::nullopt;
        }
        if (state == State::kFailed || feed_cleanup_failed_.load(std::memory_order_acquire))
            throw FeedRecoveryRequiredError();
        std::unique_lock lock(mutex_);
#ifdef CHUNKDB_FAILPOINTS
        if (state_.load(std::memory_order_seq_cst) == State::kBusy) WaitTestHook::Notify(WaitTestHook::Point::kTableBusy);
#endif
        const bool ready = cv_.wait(lock, StatementStopToken(), [this]() {
            return state_.load(std::memory_order_seq_cst) != State::kBusy || feed_cleanup_failed_.load(std::memory_order_acquire);
        });
        if (!ready) CheckStatementCancellation();
    }
}

std::optional<Table::Lease> Table::TryAcquire() {
    active_leases_.fetch_add(1, std::memory_order_seq_cst);
    if (state_.load(std::memory_order_seq_cst) == State::kOpen && !feed_cleanup_failed_.load(std::memory_order_acquire))
        return Lease(this, store_.get());
    ReleaseLease();
    return std::nullopt;
}

std::optional<Table::Lease> Table::AcquireForApply() {
    // Without the mutex, which the snapshot of a new transaction only tries.
    if (auto lease = TryAcquire()) return lease;
    std::unique_lock lock(mutex_);
    // An exclusive statement takes store_ in the same critical section in
    // which it sees the last lease end. Until then another lease is safe:
    // its wait checks the count again under this mutex. A pause that holds
    // back application says so in that section too.
    cv_.wait(lock, [this] {
        const auto state = state_.load(std::memory_order_seq_cst);
        return state != State::kBusy || (store_ != nullptr && !application_paused_) || feed_cleanup_failed_.load(std::memory_order_acquire);
    });
    const auto state = state_.load(std::memory_order_seq_cst);
    if (!store_ || state == State::kGone || state == State::kFailed) return std::nullopt;
    active_leases_.fetch_add(1U, std::memory_order_seq_cst);
    return Lease(this, store_.get());
}

std::optional<Table::Lease> Table::TryAcquireForArchive(const char** fence_reason) {
    // The archiver must make progress on other tables while an exclusive
    // operation holds this table, including while it is draining its feed.
    *fence_reason = nullptr;
    const std::unique_lock lock(mutex_, std::try_to_lock);
    if (feed_cleanup_failed_.load(std::memory_order_acquire)) *fence_reason = kFenceFeed;
    if (*fence_reason || !lock || state_.load(std::memory_order_seq_cst) != State::kOpen) return std::nullopt;
    *fence_reason = StoreFenceReason(*store_);
    if (*fence_reason) return std::nullopt;
    active_leases_.fetch_add(1U, std::memory_order_seq_cst);
    return Lease(this, store_.get());
}

void Table::ReleaseLease() noexcept {
    // The archiver waits with a lease of its own, so its wait ends at one.
    if (active_leases_.fetch_sub(1, std::memory_order_seq_cst) <= 2 &&
        state_.load(std::memory_order_seq_cst) == State::kBusy) {
        // The waiter checks the count under the mutex before it sleeps, so
        // taking the mutex here cannot miss it.
        std::lock_guard lock(mutex_);
        cv_.notify_all();
    }
}

Table::BackupPin::BackupPin(BackupPin&& other) noexcept
    : table_(std::move(other.table_)), store_(std::move(other.store_)) {}
Table::BackupPin::~BackupPin() {
    if (!table_) return;
    // The store goes first: the exclusive section the release admits may
    // close the store and open its table again, which needs it closed.
    store_.reset();
    table_->ReleaseBackupPin();
    if (auto* hook = table_->migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kAfterBackupPinRelease, table_->name_);
}
Table::BackupPin Table::PinForBackup(std::stop_token cancelled) {
    std::unique_lock lock(mutex_);
    ++backup_pin_waiters_;
    cv_.notify_all();
    const bool ready = cv_.wait(lock, cancelled, [this] {
        return state_.load(std::memory_order_seq_cst) != State::kBusy || feed_cleanup_failed_.load(std::memory_order_acquire);
    });
    --backup_pin_waiters_;
    if (!ready || cancelled.stop_requested()) throw std::runtime_error("backup cancelled");
    if (feed_cleanup_failed_.load(std::memory_order_acquire)) throw FeedRecoveryRequiredError();
    if (state_.load(std::memory_order_seq_cst) == State::kGone)
        throw TableNotFoundError("table was dropped");
    ++backup_pins_;
    return BackupPin(shared_from_this(), store_);
}
void Table::ReleaseBackupPin() noexcept {
    std::lock_guard lock(mutex_);
    --backup_pins_;
    cv_.notify_all();
}

void Table::AwaitBackupFiles() {
    const auto stop = StatementStopToken();
    // The pin keeps the store open without a lease. Like the backup's own
    // pin, it only delays exclusive work.
    std::optional<BackupPin> pin;
    try {
        pin.emplace(PinForBackup(stop));
    } catch (const std::runtime_error&) {
        CheckStatementCancellation();
        throw;
    }
    auto& gate = pin->store().backup_maintenance_mutex_;
    if (!gate.lock_shared(stop)) {
        CheckStatementCancellation();
        throw std::logic_error("a statement left a backup wait without a stop");
    }
    gate.unlock_shared();
}

std::shared_ptr<ChunkStore> Table::BeginExclusive(bool closing, std::stop_token cancelled, bool* admitted) {
    const bool statement_wait = !closing && !cancelled.stop_possible();
    if (statement_wait) cancelled = StatementStopToken();
    if (statement_wait) CheckStatementCancellation();
    if (admitted) *admitted = false;
    if (!closing) {
        migration_health_->Check();
        if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
            hook->Run(MigrationTestHook::Point::kBeforeTableExclusive, name_);
    }
    std::unique_lock lock(mutex_);
    if (!cv_.wait(lock, cancelled, [this, closing] {
        return (state_.load(std::memory_order_seq_cst) != State::kBusy && backup_pins_ == 0U) ||
            (!closing && feed_cleanup_failed_.load(std::memory_order_acquire));
    }) ||
        cancelled.stop_requested()) {
        if (statement_wait) CheckStatementCancellation();
        return nullptr;
    }
    if (!closing) migration_health_->Check();
    if (!closing && feed_cleanup_failed_.load(std::memory_order_acquire)) throw FeedRecoveryRequiredError();
    if (state_.load(std::memory_order_seq_cst) == State::kGone) return nullptr;
    state_.store(State::kBusy, std::memory_order_seq_cst);
    if (cancelled.stop_possible()) cv_.notify_all();
    bool drained;
    try {
#ifdef CHUNKDB_FAILPOINTS
        if (active_leases_.load(std::memory_order_seq_cst) != 0) WaitTestHook::Notify(WaitTestHook::Point::kLeases);
#endif
        drained = cv_.wait(lock, cancelled, [this]() { return active_leases_.load(std::memory_order_seq_cst) == 0; });
    } catch (const std::exception&) {
        state_.store(feed_cleanup_failed_.load(std::memory_order_acquire) ? State::kFailed : State::kOpen, std::memory_order_seq_cst);
        cv_.notify_all();
        throw;
    }
    if (!drained) {
        state_.store(feed_cleanup_failed_.load(std::memory_order_acquire) ? State::kFailed : State::kOpen, std::memory_order_seq_cst);
        cv_.notify_all();
        if (statement_wait) CheckStatementCancellation();
        return nullptr;
    }
    if (admitted) *admitted = true;
    return TakeStoreLocked(admitted != nullptr);
}

std::vector<std::shared_ptr<ChunkStore>> Table::BeginExclusiveAll(std::span<const std::shared_ptr<Table>> tables,
    std::stop_token cancelled, const ContentCheck* check) {
    const bool statement_wait = !cancelled.stop_possible();
    if (statement_wait) {
        cancelled = StatementStopToken();
        CheckStatementCancellation();
    }
    for (const auto& table : tables) {
        table->migration_health_->Check();
        if (auto* hook = table->migration_health_->hook.load(std::memory_order_acquire))
            hook->Run(MigrationTestHook::Point::kBeforeTableExclusive, table->name_);
    }
    // The caller holds the lock of the table. False after a stop.
    const auto wait = [&](Table& table, std::unique_lock<std::mutex>& lock, const auto& ready) {
        if (table.cv_.wait(lock, cancelled, ready)) return true;
        lock.unlock();
        if (statement_wait) CheckStatementCancellation();
        return false;
    };
    const auto unpinned = [](const Table& table) {
        return (table.state_.load(std::memory_order_seq_cst) != State::kBusy && table.backup_pins_ == 0U) ||
            table.feed_cleanup_failed_.load(std::memory_order_acquire);
    };
    // Tables that this call keeps busy, and those of them that also hold back
    // the thread that applies a log.
    std::size_t busy = 0U;
    std::size_t held = 0U;
    // The tables of `check` once they are busy, and their next revisions before it.
    std::vector<Table*> checked;
    std::vector<std::uint64_t> checked_clocks;
    const auto is_checked = [&](const Table* table) { return std::ranges::find(checked, table) != checked.end(); };
    const auto admit_application = [&] {
        for (; held != 0U; --held) {
            auto& table = *tables[held - 1U];
            {
                const std::lock_guard lock(table.mutex_);
                table.application_paused_ = false;
            }
            table.cv_.notify_all();
        }
    };
    const auto open = [](Table& table) {
        {
            const std::lock_guard lock(table.mutex_);
            table.state_.store(table.feed_cleanup_failed_.load(std::memory_order_acquire) ? State::kFailed : State::kOpen,
                std::memory_order_seq_cst);
        }
        table.cv_.notify_all();
    };
    const auto reopen = [&] {
        admit_application();
        for (; busy != 0U; --busy)
            if (!is_checked(tables[busy - 1U].get())) open(*tables[busy - 1U]);
    };
    const auto open_checked = [&] {
        for (auto* const table : checked) open(*table);
        checked.clear();
    };
    ScopeExit undo([&] {
        reopen();
        open_checked();
    });
    // The caller holds the lock of the table.
    const auto close = [](Table& table) {
        if (table.feed_cleanup_failed_.load(std::memory_order_acquire)) throw FeedRecoveryRequiredError();
        if (table.state_.load(std::memory_order_seq_cst) == State::kGone)
            throw TableNotFoundError("table '" + table.name_ + "' does not exist");
        table.state_.store(State::kBusy, std::memory_order_seq_cst);
    };
    if (check != nullptr) {
        // As below, none of them is busy while this waits for a pin of another.
        checked.reserve(check->tables.size());
        while (checked.size() != check->tables.size()) {
            open_checked();
            for (const auto at : check->tables) {
                auto& table = *tables[at];
                std::unique_lock lock(table.mutex_);
#ifdef CHUNKDB_FAILPOINTS
                if (!unpinned(table)) WaitTestHook::Notify(WaitTestHook::Point::kTablePins);
#endif
                if (!wait(table, lock, [&] { return unpinned(table); })) return {};
            }
            for (const auto at : check->tables) {
                auto& table = *tables[at];
                {
                    const std::lock_guard lock(table.mutex_);
                    table.migration_health_->Check();
                    if (!unpinned(table)) break;
                    close(table);
                    checked.push_back(&table);
                }
                table.cv_.notify_all();
            }
        }
        for (auto* const table : checked) {
            std::unique_lock lock(table->mutex_);
            const auto drained = [&] { return table->active_leases_.load(std::memory_order_seq_cst) == 0U; };
#ifdef CHUNKDB_FAILPOINTS
            if (!drained()) WaitTestHook::Notify(WaitTestHook::Point::kLeases);
#endif
            if (!wait(*table, lock, drained)) return {};
            // Under this lock no entry is half applied.
            checked_clocks.push_back(table->store_->version_clock_.load(std::memory_order_seq_cst));
        }
        for (auto* const table : checked) check->run(*table->store_);
    }
    while (busy != tables.size()) {
        // One wait at a time, with every table open. An earlier one can change
        // meanwhile, so each is looked at again as it closes. Nothing pins the
        // checked ones, because they are busy.
        for (const auto& table : tables) {
            if (is_checked(table.get())) continue;
            std::unique_lock lock(table->mutex_);
#ifdef CHUNKDB_FAILPOINTS
            if (!unpinned(*table)) WaitTestHook::Notify(WaitTestHook::Point::kTablePins);
#endif
            if (!wait(*table, lock, [&] { return unpinned(*table); })) return {};
        }
        if (cancelled.stop_requested()) {
            if (statement_wait) CheckStatementCancellation();
            return {};
        }
        for (const auto& table : tables) {
            if (is_checked(table.get())) {
                ++busy;
                continue;
            }
            {
                const std::lock_guard lock(table->mutex_);
                table->migration_health_->Check();
                if (!unpinned(*table)) break;
                close(*table);
                ++busy;
            }
            table->cv_.notify_all();
        }
        if (busy != tables.size()) reopen();
    }
    while (held != tables.size()) {
        auto& table = *tables[held];
        std::unique_lock lock(table.mutex_);
        const auto drained = [&] { return table.active_leases_.load(std::memory_order_seq_cst) == 0U; };
        if (!drained()) {
            // The writer that has this table can wait for an entry that also
            // changes one of the others.
            lock.unlock();
            admit_application();
            lock.lock();
#ifdef CHUNKDB_FAILPOINTS
            if (!drained()) WaitTestHook::Notify(WaitTestHook::Point::kLeases);
#endif
            if (!wait(table, lock, drained)) return {};
            continue;
        }
        table.application_paused_ = true;
        ++held;
    }
    // Only an entry whose statement stopped waiting can have come after the check.
    for (std::size_t i = 0U; i < checked.size(); ++i)
        if (checked[i]->store_->version_clock_.load(std::memory_order_seq_cst) != checked_clocks[i])
            check->run(*checked[i]->store_);
    std::vector<std::shared_ptr<ChunkStore>> stores;
    stores.reserve(tables.size());
    undo.Dismiss();
    for (const auto& table : tables) {
        const std::lock_guard lock(table->mutex_);
        table->application_paused_ = false;
        stores.push_back(table->TakeStoreLocked(/*admitted=*/false));
    }
    return stores;
}

std::shared_ptr<ChunkStore> Table::TakeStoreLocked(bool admitted) {
    store_->feed_slots_->Stop();
    if (feed_) {
        if (admitted) feed_->RunHook(FeedTestHook::Point::kBeforeLingerPause, 0U);
        store_->feed_.store(nullptr, std::memory_order_seq_cst);
        if (!store_->feed_slots_->active() && feed_subscriptions_ == 0U && !RetainIdleFeed()) {
            // Automatic slot loss can leave an untracked interval. A fresh
            // feed must establish its floor before accepting another resume.
            feed_->End();
            feed_.reset();
        } else if (feed_->capturing_replication()) {
            // Finish any in-flight reservation before the sender's final
            // drain. Otherwise its bound could leave raw writes queued when
            // the old producer registry is replaced at reopen.
            std::lock_guard publication(store_->checkpoint_publish_mutex_);
            feed_->Pause();
        } else {
            feed_->Pause();
        }
    }
    return std::move(store_);
}

void Table::FailFeed(std::exception_ptr error) {
    // Control-only, after BeginExclusive paused and joined the sender.
    if (feed_) feed_->Fail(std::move(error));
}

void Table::EndExclusive(std::shared_ptr<ChunkStore> store, const TableOptions& options, bool check_feed_error) {
    const auto feed_budget = options.feed_buffer_bytes.value_or(feed_buffer_bytes_);
    if (store && feed_budget != FeedBufferBytes()) {
        if (feed_) feed_->ResizeBudget(feed_budget);
        effective_feed_buffer_bytes_.store(feed_budget, std::memory_order_release);
    }
    if (store && (feed_cleanup_failed_.load(std::memory_order_acquire) ||
        migration_health_->failed.load(std::memory_order_acquire))) {
        store->maintenance_stop_.store(true, std::memory_order_release);
        SetReplicationCapture(*store, false);
        store->feed_.store(nullptr, std::memory_order_seq_cst);
        store->feed_watchers_active_.store(false, std::memory_order_release);
        store->feed_slots_->Stop();
        watch_end_cause_.store(FeedEndCause::kFenced, std::memory_order_release);
        if (feed_) feed_->End(FeedEndCause::kFenced);
        {
            std::lock_guard lock(mutex_);
            store_ = std::move(store);
            SetOptionsLocked(options);
            slot_max_bytes_ = store_->feed_slots_->max_bytes();
            state_.store(State::kFailed, std::memory_order_seq_cst);
        }
        cv_.notify_all();
        return;
    }
    if (store && !store->feed_slots_->active() && feed_subscriptions_ == 0U && feed_ && !RetainIdleFeed()) {
        feed_->End();
        feed_.reset();
    }
    if (store && store->feed_slots_->active() && store->access_mode_ == AccessMode::kReadWrite && !feed_)
        feed_ = std::make_shared<ChangeFeed>(store_id_, FeedBufferBytes(), store->resources_->feed_budget());
    if (store) SetReplicationCapture(*store, feed_ && (feed_->has_replication_watchers() ||
        (feed_->capturing_replication() && feed_subscriptions_ == 0U && RetainIdleFeed())));
    if (feed_) {
        if (store == nullptr) feed_->End(watch_end_cause_.load(std::memory_order_acquire));
        // A slot without a live watcher catches up from the archive. Its
        // worker needs the completed watermark even when only replication is live.
        else if (!feed_->attached()) feed_->Resume(*store, feed_->has_ordinary_watchers() || !feed_->capturing_replication());
        if (store && check_feed_error) feed_->RethrowError();
    }
    if (!store) {
        for (const auto& item : slot_groups_) item.second->Invalidate();
        slot_groups_.clear();
    }
    if (store) {
        store->feed_slots_->UseAckState(slot_ack_state_);
        store->feed_watchers_active_.store(feed_subscriptions_ != 0U || RetainIdleFeed(), std::memory_order_release);
        store->feed_slots_->Start(feed_);
    }
    {
        std::lock_guard lock(mutex_);
        const State next = store != nullptr ? State::kOpen : State::kGone;
        if (store != nullptr) {
            // A reopened store may have other columns.
            geometry_ = store->geometry();
            indexes_ = store->index_definitions_;
            slot_max_bytes_ = store->feed_slots_->max_bytes();
        }
        store_ = std::move(store);
        SetOptionsLocked(options);
        state_.store(next, std::memory_order_seq_cst);
    }
    cv_.notify_all();
}

#ifdef CHUNKDB_FAILPOINTS
namespace {
thread_local BackupTestHook* catalog_startup_backup_hook = nullptr;
}
void SetCatalogStartupBackupHookForTests(BackupTestHook* hook) noexcept { catalog_startup_backup_hook = hook; }
void RunCatalogStartupBackupHookForTests() {
    if (catalog_startup_backup_hook)
        catalog_startup_backup_hook->Run(BackupTestHook::Point::kAfterStartupGuardCheck, {}, 0U);
}
#endif

TableCatalog::TableCatalog(CatalogConfig config) : TableCatalog(std::move(config), nullptr) {}

TableCatalog::TableCatalog(CatalogConfig config, MigrationTestHook* startup_hook)
    : config_(std::move(config)) {
    RequireValidQueryLimits(config_.query_limits);
    RequireValidSharedDurabilitySegmentBytes(config_.shared_durability_segment_bytes);
    if (config_.data_dir.empty()) {
        throw std::invalid_argument("data_dir must not be empty");
    }
    config_.data_dir = std::filesystem::weakly_canonical(config_.data_dir);
    if (config_.replication && (config_.replication->writes.quorum_timeout.count() <= 0 ||
            config_.replication->writes.retain_bytes == 0U))
        throw std::invalid_argument("the replication quorum timeout and retained log bytes must be positive");
    // Validate existing users before a writer creates lock or recovery records.
    if (config_.access_mode == AccessMode::kReadWrite) {
        if (const auto users = ReadUsersFileImage(config_.data_dir)) ValidateUsersImage(*users);
    }
    if (config_.feed_buffer_bytes == 0U) throw std::invalid_argument("feed_buffer_bytes must be positive");
    if (config_.slot_max_bytes == 0U) throw std::invalid_argument("slot_max_bytes must be positive");
    if (config_.disk_check_interval.count() <= 0)
        throw std::invalid_argument("disk_check_interval must be positive");
    if (config_.request_id_window.count() <= 0 || config_.request_id_max_bytes == 0U)
        throw std::invalid_argument("request_id_window and request_id_max_bytes must be positive");
    if (config_.feed_linger.count() < 0 || config_.feed_linger.count() > std::numeric_limits<std::int32_t>::max())
        throw std::invalid_argument("feed_linger must be 0..2147483647 milliseconds");
    RequireNotBackupDirectory(config_.data_dir, config_.access_mode);
#ifdef CHUNKDB_FAILPOINTS
    RunCatalogStartupBackupHookForTests();
#endif
    RequireValidTableOptions(config_.default_options);
    if (config_.wal_archive.enabled()) {
        RequireWalArchiveOutside(config_.wal_archive, config_.data_dir);
        if (config_.access_mode != AccessMode::kReadWrite)
            throw std::invalid_argument("WAL archiving needs a writer; a read-only server archives nothing");
        if (config_.allow_multiple_processes)
            throw std::invalid_argument("WAL archiving requires a single-process data directory");
    }
    resources_ = std::make_shared<StoreResources>(
        config_.max_loaded_chunks, config_.max_open_wal_streams, config_.maintenance_workers, config_.byte_limits);
    resources_->catalog_fenced_ = std::shared_ptr<const std::atomic<bool>>(migration_health_, &migration_health_->failed);

    const bool writable = config_.access_mode == AccessMode::kReadWrite;
    if (config_.replication &&
            (!writable || config_.allow_multiple_processes || !ReadDataDirManifest(config_.data_dir)))
        throw std::invalid_argument("a member of a replication group needs an initialized directory and the exclusive "
            "writer lock");
    if (writable) {
        EnsureWriterDataDirectory(DataDirManifestPath(config_.data_dir));
    } else if (!IsDirectory(config_.data_dir)) {
        throw std::runtime_error(
            "read-only data directory is unavailable: " + config_.data_dir.string());
    }
    // A completed backup is read as it was published: its inventory names
    // every file, so a missing or changed chunk is refused instead of
    // reading as an absent one.
    const bool read_only_backup = !writable && std::filesystem::symlink_status(
        config_.data_dir / kBackupMarkerName).type() != std::filesystem::file_type::not_found;
    if (read_only_backup) {
        try {
            ValidateBackupInventory(config_.data_dir, ReadBackupRecord(config_.data_dir));
        } catch (const std::exception& e) {
            throw std::runtime_error(
                "backup " + config_.data_dir.string() + " does not match its inventory: " + e.what() +
                "; check it with chunkdb_verify");
        }
    }
    if (!std::filesystem::exists(DataDirManifestPath(config_.data_dir)) && ReadReplicationJoin(config_.data_dir))
        throw std::runtime_error("this directory is on its way into a replication group; start chunkdb_server with "
            "--replication-peers and --replication-peer-secret-file");
    // Refuse an unconverted directory before the writer lock touches it.
    // OpenDataDirManifest repeats the check under the lock.
    if (!std::filesystem::exists(DataDirManifestPath(config_.data_dir)) && !CommitOwnerBootstrap::ReadPending(config_.data_dir)) {
        RequireNoUnconvertedDataDir(config_.data_dir);
    }
    const bool shared_writer = writable && config_.allow_multiple_processes;
    if (!shared_writer) process_lock_ = AcquireWriterLock(
        config_.data_dir, config_.access_mode, config_.allow_multiple_processes);
    if (process_lock_) RequireNotBackupDirectory(config_.data_dir, config_.access_mode);
    if (!writable && !read_only_backup) {
        if (!std::filesystem::exists(DataDirManifestPath(config_.data_dir))) OpenDataDirManifest();
        replication_serving_lease_ = std::make_unique<ProcessLock>(
            config_.data_dir, ProcessLock::Mode::kServingReader);
    }

    const auto publication_generation = writable ? std::optional<StoreId>{}
        : ReadTablePublicationGeneration(config_.data_dir);
    const auto require_recovery_lock = [&] {
        if (!process_lock_ && TableSwapPending(config_.data_dir))
            throw std::runtime_error("pending swap recovery requires the exclusive writer lock: " +
                (config_.data_dir / kTableSwapPendingFileName).string());
        if (config_.allow_multiple_processes && std::filesystem::exists(config_.data_dir / kMigrationPendingFileName))
            throw MigrationRecoveryRequiredError("pending migration recovery requires the exclusive writer lock");
    };
    require_recovery_lock();
    OpenDataDirManifest();
    if (shared_writer) {
        // First open can need a temporary exclusive lock to publish the
        // manifest. Now exclude exclusive writers for the catalog lifetime.
        shared_process_lock_ = std::make_unique<ProcessLock>(config_.data_dir, ProcessLock::Mode::kShared);
        RequireNotBackupDirectory(config_.data_dir, config_.access_mode);
        require_recovery_lock();
    }
    if (!writable) {
        if (const auto users = ReadUsersFileImage(config_.data_dir)) ValidateUsersImage(*users);
    }
    const auto activation = ReadFeatureActivationJournal(config_.data_dir);
    if (activation && config_.allow_multiple_processes)
        throw std::runtime_error("pending feature activation requires the exclusive writer lock");
    const auto read_directory = [&] {
        auto manifest = ReadDataDirManifest(config_.data_dir);
        if (!manifest) throw std::runtime_error("data directory manifest disappeared during startup");
        return std::move(*manifest);
    };
    auto directory = read_directory();
    const bool grouped = (directory.features.incompat & kFeatureQuorumFailover) != 0U ||
        (activation && activation->feature == kFeatureQuorumFailover);
    if (config_.replication && !grouped)
        throw std::invalid_argument("this directory is no member of a replication group");
    if (grouped) {
        if (!process_lock_ || config_.wal_archive.enabled())
            throw std::invalid_argument("managed replication needs the exclusive writer lock with WAL archiving off");
        if (config_.replication_transport_check) config_.replication_transport_check();
        replication_serving_lease_ = std::make_unique<ProcessLock>(
            config_.data_dir, ProcessLock::Mode::kServingManaged);
    } else if (writable) {
        // Provision the lease even if no independent reader has opened yet,
        // so an initialized directory can later be mounted read-only.
        const ProcessLock provision(config_.data_dir, ProcessLock::Mode::kServingReader);
    }
    config_.replication_transport_check = {};
    const auto group_decision = ReadReplicationDecision(config_.data_dir, directory);
    // Only the server settles this one, before it opens the catalog.
    if (group_decision)
        throw std::runtime_error("the " + std::string(group_decision->joined ? "admission to" : "creation of") +
            " a replication group is not finished; start chunkdb_server with --replication-peer-secret-file on this "
            "directory");
    if (grouped && !directory.replication_membership)
        throw std::runtime_error("this directory began to become a replication group; start chunkdb_server with "
            "--replication-create and the other flags of its first start to finish it");
    if (grouped && !config_.replication)
        throw std::invalid_argument("this directory belongs to a member of a replication group; start chunkdb_server "
            "with --replication-peer-secret-file");
    if (directory.replication_membership) {
        if (!replication_serving_lease_ || !process_lock_ || activation)
            throw std::runtime_error("replication recovery requires exclusive admission and settled features");
        RecoverReplicationInstall(config_.data_dir, directory);
    }
    // Validate conflicting decisions before either recovery can publish files.
    if (activation) ValidateFeatureActivationJournal(config_.data_dir, *activation);
    RecoverFeatureActivation(config_.data_dir, config_.access_mode, process_lock_.get(), config_.shared_durability_segment_bytes);
    if (activation) directory = read_directory();
    managed_writes_ = directory.replication_membership.has_value();
    if (!grouped && (directory.features.incompat & kFeatureRangeParts) != 0U) {
        CheckRangeDirectory(config_.data_dir, directory);
        const auto ranges = ReadRangeFile(config_.data_dir, directory.data_dir_id);
        if (!config_.precedes_group && ranges && ranges->records.cluster)
            throw std::invalid_argument("this directory has ranges of sharded tables, which only a replication group can "
                "keep; start chunkdb_server with --replication-create to make a new group of it");
    }
    CommitOwnerBootstrap::ValidateDirectoryScopes(config_.data_dir, config_.access_mode);
    const auto migrations_at_open = RecoverMigrations(config_.data_dir, config_.access_mode);
    if (process_lock_ && config_.access_mode == AccessMode::kReadWrite) RecoverPendingTableSwap(config_.data_dir);
    else RequireNoPendingTableSwap(config_.data_dir);
    if (config_.wal_archive.enabled()) {
        auto manifest = read_directory();
        if ((manifest.features.incompat & kFeatureWalArchiveTime) != 0U)
            archive_time_floor_ms_.store(PrepareWalArchiveTimeFloor(config_.data_dir, manifest.data_dir_id, true),
                std::memory_order_relaxed);
        if ((manifest.features.incompat & kFeatureWalArchive) == 0U) {
            manifest.features.incompat |= kFeatureWalArchive;
            AtomicWrite(DataDirManifestPath(config_.data_dir), SerializeDataDirManifest(manifest), true, true);
        }
    }
    commit_owner_context_ = CommitOwnerBootstrap::AdmitDirectory(config_.data_dir, config_.access_mode);
    if (managed_writes_ && directory.commit_owner) SettleManagedTxnFiles(config_.data_dir, *directory.commit_owner);
    last_txn_.store(TxnGroupJournal::Open(config_.data_dir, directory.commit_owner,
        !process_lock_ ? (config_.access_mode == AccessMode::kReadOnly ? TxnGroupOpen::kObserve : TxnGroupOpen::kSettled)
        : config_.access_mode == AccessMode::kReadWrite ? TxnGroupOpen::kRecover : TxnGroupOpen::kSettled));
    if (process_lock_ && config_.access_mode == AccessMode::kReadWrite) {
        requests_ = std::make_shared<TxnRequestLedger>(
            config_.data_dir / kTxnRequestsFile, config_.request_id_window, config_.request_id_max_bytes);
        if (directory.commit_owner) requests_->Load(directory.commit_owner->directory_id);
    }
    if (writable) CleanupAtomicTmpArtifacts(DataDirManifestPath(config_.data_dir));
    if (config_.access_mode == AccessMode::kReadWrite && process_lock_)
        (void)CleanupAtomicTmpArtifacts(config_.data_dir / kAppliedCatalogFileName);
    if (config_.access_mode == AccessMode::kReadWrite) directory = read_directory();
    version_floor_ = DataDirVersionFloor(directory);
    write_tags_enabled_.store((directory.features.incompat & kFeatureWriteTags) != 0U, std::memory_order_relaxed);
    if (config_.access_mode == AccessMode::kReadWrite) {
        EnsureDirectoryPathExists(TablesDir(), /*durable_sync=*/true);
        // A process crash can leave a visible name move before its sync.
        // Confirm the namespace before discarding interrupted-operation evidence.
        if (process_lock_) SyncCatalogNamespace();
        RemoveInterruptedOperations();
        // Without archiving, checkpoints may drop frames the archive never
        // gets: the chain ends before any table opens (docs/design/WAL_ARCHIVE.md).
        if (!config_.wal_archive.enabled()) RemoveWalArchiveStaging(config_.data_dir);
    }
    if (!writable && startup_hook)
        startup_hook->Run(MigrationTestHook::Point::kBeforeReadOnlyTableInventory, {});
    if (!managed_writes_) {
        OpenExistingTables();
    } else {
        // The log is authoritative. The tables hold a durable prefix of it and
        // any part of what follows, so it is repaired before any store opens.
        if (!commit_owner_context_)
            throw std::runtime_error("a replication group requires checked commit_groups catalog ownership");
        for (const auto name : {kReplicationDirectoryLogName, kReplicationAppliedName, kReplicationApplyName,
                std::string_view(kUsersFileName), kDataDirManifestFileName})
            CleanupAtomicTmpArtifacts(config_.data_dir / name, /*exclusively_owned=*/true);
        auto log = ReplicationDirectoryLog::Read(config_.data_dir, directory, std::nullopt);
        if (!log) throw std::runtime_error("a member of a replication group requires its directory log");
        log->Confirm();
        // Only the next installation needs its contents, and that one could then
        // not begin.
        (void)ReplicationGenesis::ReadTables(config_.data_dir / kReplicationInventoryName, log->inventory_digest());
        // A crash can have come before the directory of the last vote was synced.
        // This member must not vote again in a term that it would forget.
        SyncFilePath(DataDirManifestPath(config_.data_dir));
        SyncDirectoryPath(config_.data_dir);
        ReplicationWrites::DiscardCopies(config_.data_dir);
        // A joined member has the features of its group before the first copy
        // brings the ranges.
        const bool copied = !directory.replication_membership->joined || log->applied() != 0U;
        ranges_ = std::make_unique<RangeStore>(config_.data_dir, directory.data_dir_id,
            copied && (directory.features.incompat & kFeatureRangeParts) != 0U);
        {
            const auto marker = ReadChangeMarker(config_.data_dir, commit_owner_context_->scope().directory_id, *log);
            CheckRangesOfLog(ReadRangeFile(config_.data_dir, directory.data_dir_id), *log,
                marker ? *marker - 1U : log->applied());
        }
        const auto repaired = ReplicationWrites::RepairTables(config_.data_dir, *log);
        OpenExistingTables();
        if (!fenced_.empty()) throw std::runtime_error("replication cut has a fenced table");
        ReplicationWrites::Recover(*this, *log, repaired, config_.startup_stop);
        CheckRanges();
        const auto applied = log->applied_position();
        log.reset();
        // A DROP in the log can have raised the version floor there.
        directory = read_directory();
        const auto election = std::make_shared<ReplicationElection>(config_.data_dir, directory,
            config_.replication->election);
        replication_group_ = std::make_unique<ReplicationGroup>(directory.replication_membership.value());
        replication_group_->election = election;
        replication_group_->writes = std::make_shared<ReplicationWrites>(*this, election, config_.replication->writes,
            applied);
        auto* const writes = replication_group_->writes.get();
        auto hooks = std::make_shared<StoreResources::ManagedHooks>();
        hooks->leading = [writes](const ChunkStore& store) { return writes->GivesRevisions(store); };
        hooks->commit = [writes](ChunkStore& store, TxnGroupEdit& edit) {
            const ReplicationWrites::BackgroundScope background;
            std::vector<TxnGroupTable> tables;
            tables.push_back(TxnGroupTable{.store = &store, .snapshot = nullptr,
                .name = store.data_dir().filename().string(), .reads = {}, .writer = true, .edit = &edit});
            (void)writes->Commit(std::move(tables), kMaxTxnDuration, nullptr, writes->ServingTerm());
        };
        hooks->acknowledged = [writes] { writes->NoteSlotAck(); };
        resources_->managed_hooks_ = std::move(hooks);
        // Its log, tables and users come with the first copy.
        replication_group_->joining.store(replication_group_->membership.joined && applied.index == 0U);
    }
    if (!writable) {
        RequireNoPendingTableSwap(config_.data_dir);
        if (ReadTablePublicationGeneration(config_.data_dir) != publication_generation)
            throw std::runtime_error("table directory publication changed during read-only startup");
        // A whole migration can start and finish between the two pending
        // checks. Its append-only ledger detects a mixed table inventory.
        if (Migrations().size() != migrations_at_open)
            throw std::runtime_error("migration ledger changed during read-only startup");
        if (const auto live = ReadDataDirManifest(config_.data_dir);
            live && (live->features.incompat & kFeatureQuorumFailover) != 0U)
            throw std::runtime_error("managed replication requires the exclusive writer lock");
    }

    // The tables of an installed directory open later, whatever this says then.
    config_.startup_stop = {};
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kStore,
        "data directory opened",
        {
            {"data_dir", config_.data_dir.string()},
            {"tables", std::to_string(tables_.size())},
            {"access_mode", AccessModeName(config_.access_mode)},
            {"max_loaded_chunks", std::to_string(resources_->max_loaded_chunks())},
            {"max_open_wal_streams", std::to_string(resources_->max_open_wal_streams())},
        });
    StartExpiryTicker();
    if (config_.access_mode == AccessMode::kReadWrite) {
        // Refuses writes from the start when the disk is already nearly full.
        SampleDisk();
        disk_sampler_ = std::jthread([this](std::stop_token stop) { RunDiskSampler(std::move(stop)); });
    }
    if (config_.wal_archive.enabled()) {
        archiver_ = std::make_unique<WalArchiver>(*this, config_.wal_archive);
        archiver_->Start();
    }
}

void TableCatalog::InstallElectionDirectory(const ElectionDirectory& source, ReceivedSnapshot& snapshot,
    const ReplicationTreeStager& stage) {
    auto* group = replication_group_.get();
    if (!group || !process_lock_ || !replication_serving_lease_)
        throw std::invalid_argument("an election snapshot requires a participating member");
    const std::lock_guard round(group->receiving);
    auto* const writes = group->writes.get();
    std::unique_lock<BackupMaintenanceGate> publish;
    ReplicationWrites::Pause paused;
    std::unique_lock<detail::CheckedSharedMutex> tables_lock;
    std::shared_ptr<UserRegistry> users;
    {
        const std::lock_guard operations(operations_mutex_);
        users = users_;
        // Before the switch, because the tables of the cut need it. A higher
        // floor alone changes nothing.
        RaiseVersionFloor(snapshot.version_floor);
    }
    // This install takes exclusive publication before the election's lock.
    // Heartbeats and votes take only the second one, so they pass while a
    // long statement keeps the first. A superseded snapshot releases both
    // without a change. A statement that still waits for its write needs the
    // applying thread, so that one stops only when no statement is left, and
    // only once this member is sure to follow until the end.
    group->election->InstallDirectory(source, snapshot, stage,
        [&] { publish = std::unique_lock(group->publication); },
        [&] { paused = writes->PauseApplication(); },
        [&] {
            group->recovery_required = true;
            tables_lock = std::unique_lock(tables_mutex_);
            CloseReplicatedTables();
        });
    // The retained results and the transaction counter came with the cut.
    last_txn_.store(std::max(last_txn_.load(), snapshot.commits.last_txn));
    if ((snapshot.commits.features & kFeatureWriteTags) != 0U)
        write_tags_enabled_.store(true, std::memory_order_release);
    requests_ = std::make_shared<TxnRequestLedger>(
        config_.data_dir / kTxnRequestsFile, config_.request_id_window, config_.request_id_max_bytes);
    requests_->Load(commit_owner_context_->scope().directory_id);
    ranges_->Reload((snapshot.commits.features & kFeatureRangeParts) != 0U);
    OpenExistingTables();
    if (!fenced_.empty()) throw std::runtime_error("replication cut has a fenced table");
    // The election and a DROP take their own locks, of the election and of the
    // registry, before the tables lock, so neither is taken under it. Statements
    // stay out until recovery_required is cleared, and the log until `paused`
    // ends.
    tables_lock.unlock();
    CheckRanges();
    if (users) users->Reload();
    writes->Resume(paused, snapshot.boundary.entry.position);
    group->election->FinishInstall();
    group->joining.store(false);
    group->recovery_required = false;
    group->snapshots_installed.fetch_add(1U, std::memory_order_relaxed);
    ChangedDefinitions changed;
    changed.all = true;
    writes->NotifyDefinitions(changed, true);
    writes->NotifyDefinitions(changed, false);
}

void TableCatalog::AttachUsers(std::shared_ptr<UserRegistry> users) {
    if (!replication_group_) {
        users->SetMigrationHealth(migration_health_);
        return;
    }
    // A change of the log holds this lock too, so none falls between the read
    // of the file and the registry that the next one uses.
    const std::lock_guard operations(operations_mutex_);
    users->SetMigrationHealth(migration_health_);
    if (managed_writes_) {
        users->SetDecide([](const UsersPatch& patch) {
            ChangeEntry decision;
            decision.users = MakeChangeUsers(patch);
            (void)ReplicationWrites::DecideDefinition({}, std::move(decision));
        });
    }
    users_ = std::move(users);
}

void TableCatalog::ChangeDirectory(CatalogChange kind, std::uint64_t session_term, const std::function<void()>& change) {
    if (!managed_writes_) {
        change();
        return;
    }
    auto& writes = *replication_group_->writes;
    writes.RequireLeader(session_term);
    // A build for an earlier leader has a name that no definition has.
    if (kind == CatalogChange::kIndex) writes.Indexes().EndPreparations();
    writes.ChangeDefinition(session_term, change);
}

void TableCatalog::CloseReplicatedTables() {
    for (auto& [_, table] : tables_) table->index_scan_stop_.request_stop();
    for (auto& [_, table] : tables_) {
        const auto options = table->Info().options;
        auto store = table->BeginExclusive(/*closing=*/true);
        store.reset();
        table->EndExclusive(nullptr, options);
    }
    tables_.clear();
}

TableCatalog::~TableCatalog() {
    // Statements and sweeps that wait for a quorum end here.
    if (replication_group_) replication_group_->writes->Stop();
    table_stats_sampler_.request_stop();
    if (table_stats_sampler_.joinable()) table_stats_sampler_.join();
    // The sampler reads the tables; it stops before they close.
    disk_sampler_.request_stop();
    if (disk_sampler_.joinable()) disk_sampler_.join();
    StopExpiryTicker();
    if (archiver_) {
        // An already queued expiry sweep can still publish WAL after the
        // ticker stops. Drain those jobs before taking the final archive cut.
        {
            std::shared_lock lock(tables_mutex_);
            for (const auto& [_, table] : tables_) table->StopExpiry();
        }
        archiver_->Stop(/*final_pass=*/true);
    }
    // Close every store while the writer lock is still held.
    std::map<std::string, std::shared_ptr<Table>, std::less<>> tables;
    {
        std::unique_lock lock(tables_mutex_);
        tables.swap(tables_);
    }
    for (auto& [_, table] : tables) {
        const TableOptions options = table->Info().options;
        auto store = table->BeginExclusive(/*closing=*/true);
        store.reset();
        table->EndExclusive(nullptr, options);
    }
    process_lock_.reset();
    shared_process_lock_.reset();
}

std::filesystem::path TableCatalog::TablesDir() const {
    return config_.data_dir / std::string(kTablesDirName);
}

std::filesystem::path TableCatalog::StagingDir() const {
    return config_.data_dir / std::string(kStagingDirName);
}

std::filesystem::path TableCatalog::DroppedDir() const {
    return config_.data_dir / std::string(kDroppedDirName);
}

void TableCatalog::SyncCatalogNamespace() const {
    SyncDirectoryPath(TablesDir());
    (void)SyncDirectoryPathIfPresent(StagingDir());
    (void)SyncDirectoryPathIfPresent(DroppedDir());
}

std::shared_lock<BackupMaintenanceGate> TableCatalog::LockTopologyShared(std::stop_token cancelled) {
    if (!topology_gate_.lock_shared(cancelled)) {
        CheckStatementCancellation();
        throw std::runtime_error("catalog topology admission cancelled");
    }
    return std::shared_lock(topology_gate_, std::adopt_lock);
}

void TableCatalog::OpenDataDirManifest() {
    const auto& data_dir = config_.data_dir;
    auto manifest = ReadDataDirManifest(data_dir);
    const auto pending = CommitOwnerBootstrap::ReadPending(data_dir);
    if (!manifest.has_value() || pending) {
        if (config_.access_mode == AccessMode::kReadOnly) {
            throw std::runtime_error(
                "data directory " + data_dir.string() + " has no " +
                std::string(kDataDirManifestFileName) +
                "; read-only mode opens only an initialized data directory");
        }
        std::unique_ptr<ProcessLock> bootstrap;
        const auto* owner = process_lock_.get();
        if (!owner) {
            try {
                bootstrap = std::make_unique<ProcessLock>(data_dir);
                owner = bootstrap.get();
            } catch (const std::runtime_error&) {
                // Another writer holds the lock while it creates the directory:
                // open what it published, as an initialization that lost the
                // race did before owners existed.
                manifest = ReadDataDirManifest(data_dir);
                if (!manifest || CommitOwnerBootstrap::ReadPending(data_dir)) throw;
            }
        }
        if (owner) {
            RequireNotBackupDirectory(data_dir, config_.access_mode);
            manifest = CommitOwnerBootstrap::InitializeDirectory(data_dir, *owner);
        }
    }
    // Offline restore publishes the catalog manifest after the other entries.
    // Read-only and unlocked opens check the guard after observing that manifest.
    if (!process_lock_) RequireNotBackupDirectory(data_dir, config_.access_mode);
    try {
        RequireOpenableFeatures(manifest->features, config_.access_mode);
    } catch (const std::exception& e) {
        throw std::runtime_error("data directory " + data_dir.string() + ": " + e.what());
    }
    version_floor_ = DataDirVersionFloor(*manifest);
}

void TableCatalog::RaiseVersionFloor(std::uint64_t floor) {
    if (floor <= version_floor_) {
        return;
    }
    if (replication_group_) {
        // The same file holds this member's vote.
        replication_group_->election->RaiseVersionFloor(floor);
        version_floor_ = floor;
        return;
    }
    auto manifest = ReadDataDirManifest(config_.data_dir);
    if (!manifest.has_value()) {
        throw std::runtime_error(
            "data directory manifest " + DataDirManifestPath(config_.data_dir).string() + " disappeared");
    }
    SetDataDirVersionFloor(&*manifest, floor);
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_VERSION_FLOOR_WRITE_FAIL_ONCE")) {
        throw std::runtime_error("injected version floor write failure");
    }
    AtomicWrite(
        DataDirManifestPath(config_.data_dir),
        SerializeDataDirManifest(*manifest),
        /*fsync_file=*/true,
        /*fsync_directory=*/true,
        /*out_replaced=*/nullptr,
        /*after_rename_failpoint=*/nullptr,
        /*enable_generic_failpoints=*/false);
    version_floor_ = floor;
}

void TableCatalog::RecordNameFloor(const std::filesystem::path& dir, std::uint64_t floor, bool* uncertain) {
    if (uncertain) *uncertain = false;
    auto manifest = ReadOpenableManifest(dir);
    // APPLY and follower reads use the primary's revision space.
    if (manifest.follower) return;
    ChunkStore::RequireWritableNameFloor(std::max(floor, manifest.name_floor));
    if (floor <= manifest.name_floor) {
        if (managed_writes_) {
            // A restart that repeats a change can find a replacement that
            // nothing synced.
            SyncFilePath(StoreManifestPath(dir));
            SyncDirectoryPath(dir);
        }
        return;
    }
    manifest.name_floor = floor;
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_NAME_FLOOR_WRITE_FAIL_ONCE")) {
        throw std::runtime_error("injected name floor write failure");
    }
    bool replaced = false;
    try {
        AtomicWrite(
            StoreManifestPath(dir),
            SerializeStoreManifest(manifest),
            /*fsync_file=*/true,
            /*fsync_directory=*/true,
            &replaced,
            /*after_rename_failpoint=*/nullptr,
            /*enable_generic_failpoints=*/false);
    } catch (const std::exception&) {
        if (uncertain) *uncertain = replaced;
        throw;
    }
}

void TableCatalog::RemoveInterruptedOperations(std::string_view table) {
    // Without exclusive ownership, another process may still be using staging.
    if (!process_lock_) return;
    // Operation directories are named `<table>.<suffix>`; table names hold no dot.
    const std::string prefix = table.empty() ? std::string{} : std::string(table) + ".";
    for (const auto& dir : {StagingDir(), DroppedDir()}) {
        if (!IsDirectory(dir)) continue;
        std::error_code ec;
        std::filesystem::directory_iterator it(dir, ec);
        const std::filesystem::directory_iterator end;
        std::vector<std::filesystem::path> leftovers;
        for (; !ec && it != end; it.increment(ec)) {
            const auto name = it->path().filename().string();
            if (dir == StagingDir() && active_staging_.contains(name)) continue;
            if (name.starts_with(prefix)) leftovers.push_back(it->path());
        }
        if (ec) {
            throw std::runtime_error("cannot list " + dir.string() + ": " + ec.message());
        }
        for (const auto& leftover : leftovers) {
            LogMessage(
                LogLevel::kInfo,
                LogComponent::kRecovery,
                dir == StagingDir() ? "removing a table whose creation was interrupted"
                                    : "removing a table whose drop was interrupted",
                {{"path", leftover.string()}});
            std::error_code remove_ec;
            std::filesystem::remove_all(leftover, remove_ec);
            if (remove_ec) {
                throw std::runtime_error(
                    "cannot remove " + leftover.string() + ": " + remove_ec.message());
            }
        }
    }
    // Backups belong to no table, so recovering one table leaves their staging.
    if (!table.empty()) return;
    const auto manifest = ReadDataDirManifest(config_.data_dir);
    if (!manifest) throw std::runtime_error("backup staging catalog manifest disappeared");
    RemoveOrphanedBackupStaging(config_.data_dir, manifest->data_dir_id);
}

struct TableCatalog::FoundTable {
    std::string name;
    std::filesystem::path dir;
    StoreManifest manifest;
    TableOptions options;
    // A narrowing or ADD CHECK a crash interrupted, dropped from `manifest`
    // and published by PublishDroppedPending.
    bool dropped_pending = false;
    bool dropped_check = false;
};

void TableCatalog::OpenExistingTables() {
    const auto tables_dir = TablesDir();
    if (!IsDirectory(tables_dir)) {
        return;
    }
    std::vector<std::pair<std::string, std::filesystem::path>> found;
    std::error_code ec;
    std::filesystem::directory_iterator it(tables_dir, ec);
    const std::filesystem::directory_iterator end;
    for (; !ec && it != end; it.increment(ec)) {
        const auto name = it->path().filename().string();
        if (!IsTableDirectoryName(name) || !IsDirectory(it->path())) {
            // Not something chunkdb creates there (an OS metadata file, say).
            LogMessage(
                LogLevel::kWarn,
                LogComponent::kStore,
                "ignoring an entry of tables/ that is not a table",
                {{"path", it->path().string()}});
            continue;
        }
        found.emplace_back(name, it->path());
    }
    if (ec) {
        throw std::runtime_error("cannot list " + tables_dir.string() + ": " + ec.message());
    }
    std::sort(found.begin(), found.end());

    // Check the manifests for duplicate epochs and conflicting option flags
    // before opening any table.
    std::vector<FoundTable> tables;
    std::set<StoreId> epochs;
    std::string mismatches;
    for (const auto& [name, dir] : found) {
        auto table = ReadTableToOpen(name, dir);
        // Without its range nothing says what may be done with it.
        if (table.manifest.part && !managed_writes_ && !config_.precedes_group)
            throw std::runtime_error("'" + name + "' is a part of a sharded table, which only a replication group can keep");
        const auto& epoch = table.manifest.store_id;
        if (!epochs.insert(epoch).second)
            throw std::runtime_error("duplicate table epoch " + StoreIdHex(epoch) + " in tables/ (table '" + name + "')");
        try {
            RequireCompatibleTableOptions(table.manifest.features, table.options);
        } catch (const IncompatibleTableOptionsError& error) {
            fenced_.emplace(name, Fenced{nullptr, kFenceTableOptions, epoch});
            LogMessage(LogLevel::kError, LogComponent::kRecovery, "incompatible stored options; table fenced",
                {{"table", name}, {"error", error.what()}});
            continue;
        }
        mismatches += OptionFlagMismatches(name, table.options);
        tables.push_back(std::move(table));
    }
    if (!mismatches.empty()) throw std::runtime_error(OptionMismatchMessage(mismatches));

    for (const auto& table : tables) PublishDroppedPending(table);
    for (auto& table : tables) {
        if (config_.startup_stop.stop_requested()) throw StartupStoppedError();
        try {
            tables_.emplace(table.name, OpenFoundTable(table));
        } catch (const IndexRecoveryError& error) {
            fenced_.emplace(table.name, Fenced{nullptr, kFenceIndexLayers, table.manifest.store_id});
            LogMessage(LogLevel::kError, LogComponent::kRecovery, "secondary index recovery failed; table fenced",
                {{"table", table.name}, {"error", error.what()}});
        }
    }
}

TableCatalog::FoundTable TableCatalog::ReadTableToOpen(const std::string& name, const std::filesystem::path& dir) {
    RequireNoPendingNativeWalConversion(dir);
    auto manifest = ReadOpenableManifest(dir);
    const TableOptions options = DecodeTableOptions(manifest.options);
    bool dropped_pending = false;
    bool dropped_check = false;
    if (manifest.schema.pending.has_value() && config_.access_mode == AccessMode::kReadWrite) {
        // A narrowing or ADD CHECK a crash interrupted: the schema stays as
        // it was.
        dropped_pending = true;
        dropped_check = manifest.schema.pending->check.has_value();
        manifest.schema = WithoutPendingNarrowing(manifest.schema);
    }
    return FoundTable{
        .name = name,
        .dir = dir,
        .manifest = std::move(manifest),
        .options = options,
        .dropped_pending = dropped_pending,
        .dropped_check = dropped_check,
    };
}

void TableCatalog::PublishDroppedPending(const FoundTable& table) {
    if (!table.dropped_pending) return;
    AtomicWrite(
        StoreManifestPath(table.dir), SerializeStoreManifest(table.manifest), /*fsync_file=*/true,
        /*fsync_directory=*/true, nullptr, nullptr, /*enable_generic_failpoints=*/false);
    LogMessage(
        LogLevel::kWarn,
        LogComponent::kStore,
        table.dropped_check ? "dropped an ADD CHECK that did not finish; the table keeps its checks"
                            : "dropped a column narrowing that did not finish; the table keeps its columns",
        {{"table", table.name}});
}

std::shared_ptr<Table> TableCatalog::OpenFoundTable(FoundTable& table) {
    auto store = OpenStore(
        table.name,
        table.dir,
        table.manifest.geometry,
        0U,
        table.options);
    // Read from the store before it is moved: argument evaluation order
    // is unspecified.
    const StoreId store_id = store->store_id();
    Geometry geometry = store->geometry();
    return std::shared_ptr<Table>(new Table(
        table.name, table.dir, store_id, std::move(geometry), table.options, std::move(store), config_.feed_buffer_bytes, migration_health_, config_.feed_linger));
}

std::shared_ptr<ChunkStore> TableCatalog::OpenStore(
    const std::string& name,
    const std::filesystem::path& dir,
    const GeometryConfig& geometry,
    std::uint32_t geometry_fields,
    const TableOptions& options,
    std::shared_ptr<const CommitOwnerContext> owner_admission,
    std::optional<std::uint64_t> admitted_version_floor) {
    StoreConfig store_config;
    store_config.query_limits = config_.query_limits;
    store_config.geometry = geometry;
    store_config.geometry_fields = geometry_fields;
    store_config.data_dir = dir;
    store_config.durability_mode = options.durability_mode;
    store_config.checkpoint_update_interval = options.checkpoint_update_interval;
    store_config.checkpoint_wal_bytes = options.checkpoint_wal_bytes;
    store_config.wal_group_commit_updates = options.wal_group_commit_updates;
    store_config.checkpoint_compression = options.checkpoint_compression;
    store_config.var_max_chunk_bytes = options.var_max_chunk_bytes;
    store_config.allow_multiple_processes = config_.allow_multiple_processes;
    store_config.access_mode = config_.access_mode;
    store_config.background_maintenance = config_.background_maintenance;
    store_config.background_checkpoint_queue_limit = config_.background_checkpoint_queue_limit;
    store_config.prime_relaxed_clock = config_.prime_relaxed_clock;
    store_config.measure_io_phases = config_.measure_io_phases;
    store_config.background_relaxed_checkpoints = config_.background_relaxed_checkpoints;
    store_config.txn_history_bytes = config_.txn_history_bytes;
    store_config.slot_max_bytes = options.slot_max_bytes.value_or(config_.slot_max_bytes);
    store_config.slot_sync_interval = config_.slot_sync_interval;
    store_config.slot_sync_interval_explicit = config_.slot_sync_interval_explicit;
    store_config.wal_archive = config_.wal_archive.enabled();
    store_config.measure_wal_durability = config_.measure_wal_durability;
    store_config.shared_durability_segment_bytes = config_.shared_durability_segment_bytes;
    store_config.resources = resources_;
    store_config.acquire_process_lock = false;
    store_config.bootstrap_process_lock = process_lock_.get();
    store_config.managed = managed_writes_;
    store_config.initial_version_floor = admitted_version_floor ? *admitted_version_floor : version_floor_;
    store_config.commit_owner_context = owner_admission ? std::move(owner_admission) :
        (commit_owner_context_ ? commit_owner_context_->ForTable(name) : nullptr);
    try {
        auto store = std::make_shared<ChunkStore>(std::move(store_config));
        if (const auto floor = archive_time_floor_ms_.load(std::memory_order_acquire); floor != 0U)
            store->last_commit_time_ms_.store(floor, std::memory_order_relaxed);
        return store;
    } catch (const IndexRecoveryError& error) {
        throw IndexRecoveryError("table '" + name + "': " + error.what());
    } catch (const std::exception& e) {
        throw std::runtime_error("table '" + name + "': " + e.what());
    }
}

std::string TableCatalog::OptionFlagMismatches(
    const std::string& name,
    const TableOptions& stored) const {
    const auto& given = config_.default_options;
    const std::uint32_t fields = config_.default_option_fields;
    std::string out;
    const auto check = [&](TableOptionField field, const char* flag, const std::string& flag_value,
                           const std::string& stored_value) {
        if ((fields & field) != 0U && flag_value != stored_value) {
            out += " " + std::string(flag) + " " + flag_value + " (table '" + name + "' stores " +
                   stored_value + ")";
        }
    };
    // Relaxed asks for no guarantee, so every stored mode meets it. A synced
    // mode must not open a table that gives less than the flag promises.
    if (given.durability_mode != DurabilityMode::kRelaxed)
        check(kOptionFieldDurabilityMode, "--durability", DurabilityModeName(given.durability_mode),
              DurabilityModeName(stored.durability_mode));
    check(kOptionFieldCheckpointUpdates, "--checkpoint-updates",
          std::to_string(given.checkpoint_update_interval),
          std::to_string(stored.checkpoint_update_interval));
    check(kOptionFieldCheckpointWalBytes, "--checkpoint-wal-bytes",
          std::to_string(given.checkpoint_wal_bytes), std::to_string(stored.checkpoint_wal_bytes));
    check(kOptionFieldWalGroupCommitUpdates, "--wal-group-commit-updates",
          std::to_string(given.wal_group_commit_updates),
          std::to_string(stored.wal_group_commit_updates));
    check(kOptionFieldCheckpointCompression, "--checkpoint-compression",
          CheckpointCompressionName(given.checkpoint_compression),
          CheckpointCompressionName(stored.checkpoint_compression));
    return out;
}

void TableCatalog::RequireWritable(const char* operation) const {
    migration_health_->Check();
    if (config_.access_mode != AccessMode::kReadWrite) {
        throw std::invalid_argument(
            std::string(operation) + " is not available: the data directory is open read-only");
    }
}

std::shared_ptr<Table> TableCatalog::Find(std::string_view name) const {
    std::shared_lock lock(tables_mutex_);
    const auto it = tables_.find(name);
    return it != tables_.end() ? it->second : nullptr;
}

std::shared_ptr<Table> TableCatalog::FindByEpoch(const StoreId& epoch) const {
    std::shared_lock lock(tables_mutex_);
    for (const auto& [_, table] : tables_)
        if (table->store_id() == epoch) return table;
    for (const auto& [_, fenced] : fenced_)
        if (fenced.epoch == epoch) return fenced.table;
    return nullptr;
}

void TableCatalog::RequireUnusedEpoch(const StoreId& epoch, std::string_view except) const {
    std::shared_lock lock(tables_mutex_);
    const auto matches = [&](const auto& entry, const auto& id) {
        return entry.first != except && id == epoch;
    };
    const bool served = std::any_of(tables_.begin(), tables_.end(), [&](const auto& entry) {
        return matches(entry, entry.second->store_id());
    });
    if (served || opening_promotion_epochs_.contains(epoch) || std::any_of(fenced_.begin(), fenced_.end(), [&](const auto& entry) {
            return matches(entry, entry.second.epoch) || matches(entry, entry.second.pending_epoch);
        }))
        throw TableArgumentError("epoch_in_use", "epoch " + StoreIdHex(epoch) +
            " is already the epoch of a table of this server; a follower and its primary are on different servers");
}

std::vector<TableInfo> TableCatalog::List() const {
    std::vector<std::shared_ptr<Table>> tables;
    {
        std::shared_lock lock(tables_mutex_);
        tables.reserve(tables_.size());
        for (const auto& [_, table] : tables_) {
            tables.push_back(table);
        }
    }
    std::vector<TableInfo> infos;
    infos.reserve(tables.size());
    for (const auto& table : tables) {
        infos.push_back(table->Info());
    }
    return infos;
}

std::vector<CatalogTableView> TableCatalog::CatalogTables(std::span<const std::string> names, bool all) const {
    std::shared_lock lock(tables_mutex_);
    std::vector<CatalogTableView> view;
    const auto add_fence = [&](const auto& name, const Fenced& fence) {
        const bool known = fence.table && fence.epoch == fence.table->store_id();
        view.push_back({.name = name, .table = known ? fence.table : nullptr, .fenced = true,
            .catalog_uncertain = fence.reason == kFenceIndexManifest});
    };
    if (all) {
        view.reserve(tables_.size() + fenced_.size());
        // A part has a hidden name.
        for (const auto& [name, table] : tables_)
            if (table->part() == nullptr) view.push_back({.name = name, .table = table});
        for (const auto& [name, fence] : fenced_)
            if (!tables_.contains(name)) add_fence(name, fence);
    } else {
        view.reserve(names.size());
        for (const auto& name : names) {
            if (const auto at = tables_.find(name); at != tables_.end()) view.push_back({.name = name, .table = at->second});
            else if (const auto fence = fenced_.find(name); fence != fenced_.end()) add_fence(name, fence->second);
        }
    }
    lock.unlock();
    for (auto& entry : view)
        if (!entry.fenced) entry.fenced = entry.table->FenceReason() != nullptr;
    return view;
}

std::size_t TableCatalog::TableCount() const {
    std::shared_lock lock(tables_mutex_);
    return tables_.size();
}

std::string TableCatalog::FencedMessage(std::string_view table, std::string_view reason) {
    // The statement does not run in a group, and no other table is sharded.
    if (const auto part = ParsePartName(table))
        return "range " + std::to_string(part->second) + " of table '" + part->first + "' is fenced: " + std::string(reason) +
            "; restart the server";
    return "table '" + std::string(table) + "' is fenced: " + std::string(reason) +
           "; run RECOVER TABLE " + std::string(table);
}

std::string_view TableCatalog::ReplicationRole() const {
    if (replication_group_) return "unknown";
    std::shared_lock lock(tables_mutex_);
    if (!fenced_.empty() || migration_health_->failed.load(std::memory_order_acquire)) return "unknown";
    bool follower = false, primary = false;
    for (const auto& [_, table] : tables_) {
        const auto state = table->state_.load(std::memory_order_seq_cst);
        if (state == Table::State::kFailed || state == Table::State::kGone ||
            table->feed_cleanup_failed_.load(std::memory_order_acquire))
            return "unknown";
        if (table->follower()) follower = true;
        else primary = true;
    }
    return follower ? (primary ? "mixed" : "follower") : "primary";
}

std::shared_ptr<Table> TableCatalog::Require(std::string_view name) const {
    std::shared_lock lock(tables_mutex_);
    if (const auto it = tables_.find(name); it != tables_.end()) return it->second;
    if (const auto it = fenced_.find(name); it != fenced_.end()) throw TableFencedError(FencedMessage(name, it->second.reason));
    throw TableNotFoundError("table '" + std::string(name) + "' does not exist");
}

void TableCatalog::ThrowIfFenced(std::string_view name) const {
    std::shared_lock lock(tables_mutex_);
    if (const auto it = fenced_.find(name); it != fenced_.end()) throw TableFencedError(FencedMessage(name, it->second.reason));
}

std::vector<TableFence> TableCatalog::Fences(std::optional<std::uint64_t> expiry_now_ms) const {
    std::vector<std::pair<std::string, Fenced>> candidates;
    {
        std::shared_lock lock(tables_mutex_);
        for (const auto& [name, table] : tables_) candidates.emplace_back(name, Fenced{table, nullptr});
        for (const auto& [name, fenced] : fenced_) candidates.emplace_back(name, fenced);
    }
    std::sort(candidates.begin(), candidates.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    std::vector<TableFence> fences;
    for (auto& [name, fenced] : candidates) {
        const char* reason = fenced.reason != nullptr ? fenced.reason : fenced.table->FenceReason();
        if (reason == nullptr) continue;
        fences.push_back(TableFence{
            .table = name,
            .reason = reason,
            .info = fenced.table ? std::optional<TableInfo>(fenced.table->Info()) : std::nullopt,
            .expiry = expiry_now_ms && fenced.reason != nullptr && fenced.table
                ? fenced.table->Expiry(*expiry_now_ms) : std::nullopt,
            .catalog_uncertain = reason == kFenceIndexManifest,
        });
    }
    return fences;
}

std::optional<TableFence> TableCatalog::Fence(std::string_view name) const {
    Fenced fenced;
    {
        std::shared_lock lock(tables_mutex_);
        if (const auto it = tables_.find(name); it != tables_.end()) fenced.table = it->second;
        else if (const auto it = fenced_.find(name); it != fenced_.end()) fenced = it->second;
        else return std::nullopt;
    }
    const char* reason = fenced.reason != nullptr ? fenced.reason : fenced.table->FenceReason();
    if (reason == nullptr) return std::nullopt;
    return TableFence{
        .table = std::string(name),
        .reason = reason,
        .info = fenced.table ? std::optional<TableInfo>(fenced.table->Info()) : std::nullopt,
        .catalog_uncertain = reason == kFenceIndexManifest,
    };
}

bool TableCatalog::CatalogTopologyUnresolved() const {
    if (migration_health_->failed.load(std::memory_order_acquire)) return true;
    std::shared_lock lock(tables_mutex_);
    return std::any_of(fenced_.begin(), fenced_.end(), [](const auto& entry) {
        return entry.second.topology_unresolved;
    });
}

TableCatalog::FenceNode TableCatalog::PrepareFence(
    std::shared_ptr<Table> table, const std::string& name, const char* reason, std::optional<StoreId> epoch) {
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLE_FENCE_ALLOC_FAIL_ONCE")) throw std::bad_alloc();
    std::map<std::string, Fenced, std::less<>> one;
    if (table) epoch = table->store_id();
    one.emplace(name, Fenced{std::move(table), reason, epoch});
    return one.extract(one.begin());
}

void TableCatalog::FenceTable(Table& table, const TableOptions& options, FenceNode fence) {
    {
        std::unique_lock lock(tables_mutex_);
        const auto it = tables_.find(table.name_);
        if (it != tables_.end() && it->second.get() == &table) tables_.erase(it);
        // A node insert does not allocate.
        auto inserted = fenced_.insert(std::move(fence));
        if (!inserted.inserted) inserted.position->second = std::move(inserted.node.mapped());
    }
    table.watch_end_cause_.store(FeedEndCause::kFenced, std::memory_order_release);
    table.EndExclusive(nullptr, options);
}

void TableCatalog::RecoverTable(std::string_view name, std::stop_token cancelled) {
    RequireWritable("RECOVER TABLE");
    auto topology = LockTopologyShared(cancelled);
    RequireValidTableName(name);
    const std::string table_name(name);
    const auto not_fenced = [&] { return std::invalid_argument("table '" + table_name + "' is not fenced"); };
    // Feature activation takes its table inventory under this gate, so a
    // table does not reopen while a feature is activated.
    if (!feature_metadata_gate_.lock_shared(cancelled)) throw std::runtime_error("recovery cancelled");
    std::shared_lock feature_metadata(feature_metadata_gate_, std::adopt_lock);
    // Backup metadata capture and pinning exclude recovery, as they exclude
    // migrations: a backup copies the recovered table or refuses.
    if (!backup_metadata_gate_.lock_shared(cancelled)) throw std::runtime_error("recovery cancelled");
    std::shared_lock metadata(backup_metadata_gate_, std::adopt_lock);
    std::shared_ptr<Table> table;
    {
        std::shared_lock lock(tables_mutex_);
        if (const auto it = tables_.find(name); it != tables_.end()) table = it->second;
        else if (const auto it = fenced_.find(name); it != fenced_.end()) table = it->second.table;
        else throw TableNotFoundError("table '" + table_name + "' does not exist");
    }
    // A table that serves answers at once, without waiting for its statements.
    if (table && table->ServesUnfenced()) throw not_fenced();
    // The admission of table DDL: no command runs on the table from here on.
    // Closing admission, which a table whose feed cleanup failed also gives.
    std::unique_lock<Table::DdlMutex> ddl;
    std::shared_ptr<ChunkStore> store;
    TableOptions options;
    if (table) {
        ddl = std::unique_lock(table->ddl_mutex_);
        options = table->Info().options;
        store = table->BeginExclusive(/*closing=*/true, cancelled);
    }
    ScopeExit serving([&] { table->EndExclusive(std::move(store), options); });
    if (!store) serving.Dismiss();
    if (txn_group_failed_.load() && (!store || store->durability_poisoned_.load()))
        throw TableArgumentError("transaction_recovery", "cross-table transaction recovery requires writer restart");
    CheckStatementCancellation();
    std::lock_guard operations(operations_mutex_);
    if (migration_health_->failed.load(std::memory_order_acquire)) {
        // A pending migration decision fences the whole catalog; only a
        // restart completes it.
        if (store) {
            serving.Dismiss();
            store.reset();
            RetireTable(*table, options, FeedEndCause::kMigrationRecovery);
        }
        migration_health_->Check();
    }
    const char* reason = nullptr;
    std::optional<StoreId> fenced_epoch;
    std::optional<StoreId> pending_epoch;
    bool topology_unresolved = false;
    {
        std::shared_lock lock(tables_mutex_);
        const auto served = tables_.find(name);
        const auto fenced = fenced_.find(name);
        if (fenced != fenced_.end() && fenced->second.table == table) {
            reason = fenced->second.reason;
            fenced_epoch = fenced->second.epoch;
            pending_epoch = fenced->second.pending_epoch;
            topology_unresolved = fenced->second.topology_unresolved;
        }
        // Another recovery finished first, or the name serves a new table.
        else if (served != tables_.end() && served->second != table) throw not_fenced();
        else if (served == tables_.end() || !store) throw TableNotFoundError("table '" + table_name + "' does not exist");
    }
    if (reason == nullptr) {
        // Served, so fenced only while its feed cleanup failed or its store
        // refuses changes: its memory may hold what its files lack.
        reason = table->feed_cleanup_failed_.load(std::memory_order_acquire) ? kFenceFeed : Table::StoreFenceReason(*store);
        if (reason == nullptr) throw not_fenced();
    }
    const auto dir = TablesDir() / table_name;
    const bool recovering_swap = reason == kFenceSwapPending;
    // Refuse what opening would refuse while a fail-closed store still
    // serves reads.
    if (!recovering_swap) {
        fenced_epoch.reset();
        if (IsDirectory(dir)) {
            const auto manifest = ReadOpenableManifest(dir);
            RequireRecoverableOptions(table_name, manifest);
            RequireUnusedEpoch(manifest.store_id, table_name);
            fenced_epoch = manifest.store_id;
        }
    }
    // Made now, so that neither fencing again nor publishing allocates.
    const auto recovery_reason = recovering_swap || reason == kFenceIndexManifest ? reason : kFenceRecovery;
    auto fence = PrepareFence(table, table_name, recovery_reason);
    fence.mapped().epoch = fenced_epoch;
    fence.mapped().pending_epoch = pending_epoch;
    fence.mapped().topology_unresolved = topology_unresolved;
    auto entry = PrepareServed(table_name);
    EnterStatementDecision();
    serving.Dismiss();
    // Closed as a server shutdown closes it.
    store.reset();
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RECOVER_TABLE_AFTER_CLOSE_ONCE");
    std::shared_ptr<Table> recovered;
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RECOVER_TABLE_OPEN_FAIL_ONCE"))
            throw std::runtime_error("injected failure recovering a table");
        // What opening the catalog does, for this table only. A pending
        // migration decision cannot be left at this point: it fences the
        // catalog until the restart that completes it.
        if (recovering_swap) RecoverFencedTableSwap(config_.data_dir, name);
        if (topology_unresolved) SyncCatalogNamespace();
        if (reason == kFenceIndexManifest) SyncDirectoryPath(dir);
        RemoveInterruptedOperations(table_name);
        if (recovering_swap || IsDirectory(dir)) {
            auto found = ReadTableToOpen(table_name, dir);
            RequireRecoverableOptions(table_name, found.manifest);
            if (recovering_swap && fenced_epoch != found.manifest.store_id) {
                // The guarded exchange has settled. The two fences reserved
                // the original epochs until their names could be confirmed.
                std::unique_lock lock(tables_mutex_);
                const auto peer = std::find_if(fenced_.begin(), fenced_.end(), [&](const auto& entry) {
                    return entry.first != name && entry.second.reason == kFenceSwapPending &&
                        entry.second.epoch == found.manifest.store_id;
                });
                if (peer != fenced_.end()) {
                    auto& current = fenced_.find(name)->second;
                    std::swap(current.epoch, peer->second.epoch);
                    fence.mapped().epoch = current.epoch;
                }
            }
            if (recovering_swap) {
                RequireUnusedEpoch(found.manifest.store_id, table_name);
                fence.mapped().epoch = found.manifest.store_id;
                fence.mapped().pending_epoch.reset();
            }
            PublishDroppedPending(found);
            recovered = OpenFoundTable(found);
        }
    } catch (const std::exception& error) {
        if (table) FenceTable(*table, options, std::move(fence));
        else {
            std::unique_lock lock(tables_mutex_);
            if (const auto it = fenced_.find(name); it != fenced_.end()) it->second.reason = recovery_reason;
        }
        LogMessage(
            LogLevel::kError,
            LogComponent::kStore,
            "table could not be recovered; it stays fenced",
            {{"table", table_name}, {"error", error.what()}});
        throw;
    }
    {
        std::unique_lock lock(tables_mutex_);
        if (const auto it = fenced_.find(name); it != fenced_.end()) fenced_.erase(it);
        if (const auto it = tables_.find(name); it != tables_.end()) {
            if (recovered) it->second = std::move(recovered);
            else tables_.erase(it);
        } else if (recovered) {
            entry.mapped() = std::move(recovered);
            tables_.insert(std::move(entry));
        }
    }
    // Connections holding the old table find the recovered one; its watches
    // end and resume on it.
    if (table) {
        table->watch_end_cause_.store(FeedEndCause::kRecovered, std::memory_order_release);
        table->EndExclusive(nullptr, options);
    }
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "table recovered", {{"table", table_name}});
}

TableCatalog::ServedNode TableCatalog::PrepareServed(const std::string& name) {
    std::map<std::string, std::shared_ptr<Table>, std::less<>> one;
    one.emplace(name, nullptr);
    return one.extract(one.begin());
}

StoreManifest TableCatalog::ReadOpenableManifest(const std::filesystem::path& dir) const {
    // Tables are published complete, so a table directory always has its
    // manifest; one without it is damage, never an interrupted create.
    auto manifest = ReadStoreManifest(dir);
    if (!manifest.has_value()) {
        throw std::runtime_error(
            "table directory " + dir.string() + " has no " +
            std::string(kStoreManifestFileName) +
            "; it is damaged or was not created by chunkdb. Move it out of " +
            TablesDir().string() + " to start");
    }
    return std::move(*manifest);
}

FeatureFlags TableCatalog::NewTableFeatures(FeatureFlags directory_features, const TableOptions& options,
    bool follower) const {
    auto features = TableScopedFeatures(directory_features);
    if (config_.shared_durability_log_for_new_tables && !follower && !managed_writes_ &&
        !config_.allow_multiple_processes && options.durability_mode == DurabilityMode::kFsyncWal)
        features.incompat |= kFeatureSharedDurabilityLog;
    return features;
}

void TableCatalog::RequireRecoverableOptions(const std::string& name, const StoreManifest& manifest) const {
    const auto options = DecodeTableOptions(manifest.options);
    RequireCompatibleTableOptions(manifest.features, options);
    RequireRecoverableOptions(name, options);
}

void TableCatalog::RequireRecoverableOptions(const std::string& name, const TableOptions& options) const {
    const auto mismatches = OptionFlagMismatches(name, options);
    if (mismatches.empty()) return;
    // The flags belong to the server process: only a restart changes them.
    throw std::invalid_argument(
        "server option flags differ from the options the table stores:" + mismatches +
        ". Restart the server without these flags, or with the stored values, to open it");
}

std::shared_ptr<Table> TableCatalog::Create(
    std::string_view name,
    const GeometryConfig& geometry,
    const TableOptions& options,
    const std::optional<TableSchema>& schema,
    bool if_not_exists) {
    return Create(name, [&] { return TableDefinition{geometry, options, schema}; }, if_not_exists);
}

std::shared_ptr<Table> TableCatalog::Create(
    std::string_view name, const std::function<TableDefinition()>& definition,
    bool if_not_exists) {
    auto topology = LockTopologyShared(StatementStopToken());
    return CreateAdmitted(name, definition, if_not_exists);
}

std::shared_ptr<Table> TableCatalog::CreateAdmitted(
    std::string_view name, const std::function<TableDefinition()>& definition, bool if_not_exists) {
    RequireWritable("CREATE TABLE");
    auto metadata = LockFeatureMetadataShared();
    RequireNewTableName(name);
    const std::string table_name(name);
    std::lock_guard operations(operations_mutex_);
    migration_health_->Check();
    // A fenced table still has its directory, or may have it again.
    ThrowIfFenced(table_name);
    RequireUnshardedName(table_name);
    const auto existing = Find(table_name);
    if (if_not_exists && existing) return existing;
    const auto prepared = definition();
    const auto& geometry = prepared.geometry;
    const auto& options = prepared.options;
    const auto& schema = prepared.schema;
    const TableSchema table_schema = schema.value_or(SingleBitsColumnSchema(geometry.block_bits));
    if (const auto reason = UnsupportedSchemaReason(table_schema); !reason.empty()) {
        throw std::invalid_argument(reason);
    }
    const Geometry table_geometry = prepared.chunk_schema ? Geometry(geometry, table_schema, *prepared.chunk_schema) :
                                                           Geometry(geometry, table_schema);
    RequireValidTableOptions(options);
    if (existing != nullptr) {
        throw TableExistsError("table '" + table_name + "' already exists; use another name, CREATE TABLE IF NOT EXISTS, or DROP TABLE " + table_name + " first");
    }
    // One table of an epoch per data directory: APPLY finds a follower by it.
    const auto epoch = prepared.replicated ? prepared.replicated->store_id :
        prepared.follower_epoch ? *prepared.follower_epoch : NewStoreId();
    RequireUnusedEpoch(epoch);
    const auto directory_manifest = ReadDataDirManifest(config_.data_dir);
    if (!directory_manifest) throw std::runtime_error("data directory manifest disappeared");
    const auto features = NewTableFeatures(directory_manifest->features, options, prepared.follower_epoch.has_value());
    if (prepared.follower_epoch) RequireFeature(features, *FindFeature("feed_slots"));
    const auto target = TablesDir() / table_name;
    // Made now, so that neither serving the table nor fencing it after a
    // failed undo allocates once it is in tables/.
    auto entry = PrepareServed(table_name);
    auto undo_fence = PrepareFence(nullptr, table_name, kFenceCreate, epoch);
    undo_fence.mapped().topology_unresolved = true;

    // Build the complete table under a private name, then publish it with
    // one rename: a crash leaves the staging directory (removed at the next
    // start) or the full table, never part of one.
    EnsureDirectoryPathExists(StagingDir(), /*durable_sync=*/true);
    const auto staging = StagingDir() / UniqueOperationName(table_name);
    if (!CreateOwnerOnlyDirectory(staging)) throw std::runtime_error("table staging directory already exists");
    const auto manifest = prepared.replicated ? *prepared.replicated : StoreManifest{
        .features = features,
        .geometry = geometry,
        .store_id = epoch,
        .options = EncodeTableOptions(options),
        .schema = table_schema,
        .follower = prepared.follower_epoch ? std::optional<std::uint64_t>(0U) : std::nullopt,
        .chunk_schema = table_geometry.chunk_schema(),
        .commit_owner = directory_manifest->commit_owner,
    };
    std::shared_ptr<const CommitOwnerContext> owner_admission;
    try {
        if ((manifest.features.incompat & kFeatureSharedDurabilityLog) != 0U)
            InitializeSharedDurabilityLog(staging, epoch, geometry.dims, !options.max_disk_bytes,
                config_.shared_durability_segment_bytes);
        if (!ChunkCoordinateIndex::InitializeEmpty(staging, table_geometry, manifest.store_id))
            throw std::runtime_error("coordinate inventory appeared in table staging");
        if (!PublishNewFile(StoreManifestPath(staging), SerializeStoreManifest(manifest))) {
            throw std::runtime_error("table manifest appeared in " + staging.string());
        }
        if (commit_owner_context_) owner_admission = commit_owner_context_->ForStagedTable(staging.filename().string(), manifest.store_id);
        if (managed_writes_) {
            ChangeEntry decision;
            decision.tables.push_back({.action = ChangeTable::Action::kCreate, .epoch = epoch, .name = table_name,
                .manifest = SerializeStoreManifest(manifest)});
            (void)ReplicationWrites::DecideDefinition({}, std::move(decision));
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_BEFORE_PUBLISH_ONCE");
        EnterStatementDecision();
        const auto moved = MoveDirectoryNoReplace(staging, target);
        if (moved == std::errc::file_exists) {
            throw TableExistsError(
                "cannot create table '" + table_name + "': " + target.string() +
                " exists but is not a table this server opened");
        }
        if (moved) {
            throw std::runtime_error(
                "cannot publish table " + target.string() + ": " + moved.message());
        }
    } catch (...) {
        std::error_code cleanup_ec;
        std::filesystem::remove_all(staging, cleanup_ec);
        throw;
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE");

    // From here the table is in tables/. If it cannot be made durable or
    // opened, take it back out, so the name is not left with a table this
    // server does not serve; the command then fails.
    std::shared_ptr<ChunkStore> store;
    std::shared_ptr<Table> table;
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLE_CREATE_SYNC_FAIL_ONCE")) {
            throw std::runtime_error("injected directory sync failure after publishing a table");
        }
        SyncDirectoryPath(TablesDir());
        SyncDirectoryPath(StagingDir());
        store = OpenStore(table_name, target, geometry, kAllGeometryFields, options, std::move(owner_admission));
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLE_CREATE_SERVE_ALLOC_FAIL_ONCE")) throw std::bad_alloc();
        Geometry opened_geometry = store->geometry();
        table = std::shared_ptr<Table>(new Table(
            table_name, target, manifest.store_id, std::move(opened_geometry), options, std::move(store), config_.feed_buffer_bytes, migration_health_, config_.feed_linger));
    } catch (const std::exception& e) {
        // The store closes before its directory moves.
        store.reset();
        // The table leaves tables/, or its name is fenced, before anything is
        // logged: a log line allocates, and its failure must not leave a
        // table this server neither serves nor fences.
        bool removed = false;
        try {
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLE_CREATE_UNDO_FAIL_ONCE"))
                throw std::runtime_error("injected failure removing a created table");
            MoveToDropped(target, table_name);
            removed = true;
        } catch (const std::exception& undo_error) {
            {
                std::unique_lock lock(tables_mutex_);
                fenced_.insert(std::move(undo_fence));
            }
            LogMessage(
                LogLevel::kError,
                LogComponent::kStore,
                "created table cannot be made durable or opened and could not be removed again; it is fenced until "
                "RECOVER TABLE or a restart opens it",
                {{"table", table_name}, {"error", e.what()}, {"undo_error", undo_error.what()}});
        }
        if (removed) {
            LogMessage(
                LogLevel::kError,
                LogComponent::kStore,
                "created table cannot be made durable or opened; it was removed",
                {{"table", table_name}, {"error", e.what()}});
        }
        throw;
    }
    {
        // A node insert does not allocate.
        std::unique_lock lock(tables_mutex_);
        entry.mapped() = table;
        tables_.insert(std::move(entry));
    }
    try {
        LogMessage(
            LogLevel::kInfo,
            LogComponent::kStore,
            "table created",
            {
                {"table", table_name},
                {"store_id", StoreIdHex(manifest.store_id)},
                {"geometry", DescribeGeometry(geometry)},
            });
    } catch (...) {
        // Logging is best-effort; the table is created and served.
    }
    return table;
}

void TableCatalog::MoveToDropped(const std::filesystem::path& dir, const std::string& name, const std::string& operation,
    bool remove_tree) {
    EnsureDirectoryPathExists(DroppedDir(), /*durable_sync=*/true);
    const auto dropped = DroppedDir() / (operation.empty() ? UniqueOperationName(name) : operation);
    EnterStatementDecision();
    const auto moved = MoveDirectoryNoReplace(dir, dropped);
    if (moved) {
        throw std::runtime_error(
            "cannot move table directory " + dir.string() + " out of " +
            TablesDir().string() + ": " + moved.message());
    }
    // The rename is the commit point of a drop.
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_RENAME_ONCE");
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLE_DROP_SYNC_FAIL_ONCE"))
        throw std::runtime_error("injected directory sync failure after dropping a table");
    SyncDirectoryPath(TablesDir());
    SyncDirectoryPath(DroppedDir());
    if (remove_tree) RemoveDroppedTree(dropped);
}

struct TableCatalog::GrantJournal {
    explicit GrantJournal(UserRegistry* registry) noexcept : users(registry), wakes(registry) {}
    UserRegistry* users;
    // Declared before `lock`: runs the users' OnChange once it is released.
    UserRegistry::Wakes wakes;
    std::unique_lock<StatementMutex> lock;
    MigrationJournal journal;
    Users next;
    UserPublication publication;
};

std::shared_ptr<TableCatalog::GrantJournal> TableCatalog::PrepareGrantJournal(UserRegistry* users, const Table& table,
    bool rename, const std::string& operation, const std::function<bool(Users&)>& change) {
    std::shared_ptr<GrantJournal> prepared;
    if (users) {
        if (!std::filesystem::equivalent(users->data_dir_, config_.data_dir))
            throw std::invalid_argument("the users belong to another data directory");
        prepared = std::make_shared<GrantJournal>(users);
        // As MIGRATE, keep the registry locked until publication or refusal.
        prepared->lock = std::unique_lock(users->mutex_);
        if (users->migration_health_) users->migration_health_->Check();
        users->ConfirmPublication();
        users->migration_health_ = migration_health_;
    }
    // The on-disk grants still follow their tables while authentication is disabled.
    auto before = ReadUsersFileImage(config_.data_dir);
    if (!before) return nullptr;
    auto next = DecodeUsers(*before);
    if (users && users->users_ != next)
        users->CommitPublication(next, users->PreparePublication(std::make_shared<const Users>(next)), prepared->wakes);
    if (!change(next)) return nullptr;
    if (config_.allow_multiple_processes)
        throw std::invalid_argument("changing table grants requires a single-process catalog");
    if (!prepared) prepared = std::make_shared<GrantJournal>(nullptr);
    const auto root = ReadDataDirManifest(config_.data_dir);
    if (!root) throw std::runtime_error("data directory manifest disappeared");
    auto& journal = prepared->journal;
    journal.catalog_operation = true;
    journal.data_dir_id = root->data_dir_id;
    journal.directory_action = rename ? MigrationDirectoryAction::kRename : MigrationDirectoryAction::kDrop;
    journal.table = table.name_;
    journal.table_id = table.store_id_;
    journal.operation_name = operation;
    journal.files.push_back({std::string(kUsersFileName), std::move(before), EncodeUsers(next)});
    if (users) {
        // Built before the move, so publishing the users cannot fail after it.
        prepared->publication = users->PreparePublication(std::make_shared<const Users>(next));
        prepared->next = std::move(next);
    }
    return prepared;
}

void TableCatalog::WriteGrantJournal(GrantJournal& prepared) {
    ValidateMigrationJournal(config_.data_dir, prepared.journal);
    bool published = false;
    try {
        WriteMigrationJournal(config_.data_dir, prepared.journal, &published);
        if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
            hook->Run(MigrationTestHook::Point::kPrepared, prepared.journal.table);
    } catch (const std::exception&) {
        if (published) DiscardGrantJournal(prepared);
        throw;
    }
}

void TableCatalog::DiscardGrantJournal(GrantJournal& prepared) noexcept {
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CATALOG_JOURNAL_DISCARD_FAIL_ONCE"))
            throw std::runtime_error("injected failure removing a grant journal");
        DiscardMigrationJournal(config_.data_dir);
    } catch (const std::exception& error) {
        // A journal left behind would be taken for the next decision: the
        // catalog refuses statements until the restart that removes it.
        migration_health_->failed.store(true, std::memory_order_release);
        try {
            LogMessage(LogLevel::kError, LogComponent::kStore,
                "the grant journal of a table that kept its name could not be removed; the catalog refuses statements "
                "until a restart removes it",
                {{"table", prepared.journal.table}, {"error", error.what()}});
        } catch (...) {
        }
    }
}

void TableCatalog::CompleteGrantJournal(GrantJournal& prepared) {
    // The move is durable and the journal holds the change: memory follows
    // it now, so no statement sees the grants of the old name again.
    if (prepared.users)
        prepared.users->CommitPublication(std::move(prepared.next), std::move(prepared.publication), prepared.wakes);
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CATALOG_GRANTS_WRITE_FAIL_ONCE"))
            throw std::runtime_error("injected failure writing the grants of a dropped or renamed table");
        CompleteMigrationJournal(config_.data_dir, prepared.journal);
    } catch (...) {
        // As after a decided migration: until a restart completes the journal,
        // the catalog refuses statements.
        migration_health_->failed.store(true, std::memory_order_release);
        throw;
    }
}

void TableCatalog::RemoveDroppedTree(const std::filesystem::path& dropped) noexcept {
    std::error_code ec;
    std::filesystem::remove_all(dropped, ec);
    if (ec) {
        try {
            LogMessage(
                LogLevel::kWarn,
                LogComponent::kStore,
                "dropped table directory not fully removed; the next start removes it",
                {{"path", dropped.string()}, {"error", ec.message()}});
        } catch (...) {
        }
    }
}

void TableCatalog::RetireTable(Table& table, const TableOptions& options, FeedEndCause cause) {
    table.watch_end_cause_.store(cause, std::memory_order_release);
    {
        std::unique_lock lock(tables_mutex_);
        const auto it = tables_.find(table.name_);
        if (it != tables_.end() && it->second.get() == &table) {
            tables_.erase(it);
        }
    }
    table.EndExclusive(nullptr, options);
}

void TableCatalog::ChangeGrants(const std::function<void()>& change) {
    std::lock_guard operations(operations_mutex_);
    change();
}

void TableCatalog::Drop(std::string_view name) {
    Drop(name, nullptr);
}

void TableCatalog::Drop(std::string_view name, bool if_exists) {
    Drop(name, nullptr, if_exists);
}

void TableCatalog::Drop(std::string_view name, UserRegistry* users, bool if_exists) {
    auto topology = LockTopologyShared(StatementStopToken());
    DropAdmitted(name, users, if_exists, std::nullopt);
}

void TableCatalog::DropAdmitted(std::string_view name, UserRegistry* users, bool if_exists, std::optional<StoreId> follower_epoch,
    const ChangeEntry* replicated, const ChangeMigration* migration) {
    RequireWritable("DROP TABLE");
    if (replicated && replicated->migration) migration = &*replicated->migration;
    auto metadata = LockFeatureMetadataShared();
    // As RENAME TO: backup metadata capture and pinning exclude a drop, so a
    // backup holds the table with its grants, or neither.
    if (!backup_metadata_gate_.lock_shared(StatementStopToken())) CheckStatementCancellation();
    std::shared_lock backup_metadata(backup_metadata_gate_, std::adopt_lock);
    CheckStatementCancellation();
    auto table = Find(name);
    if (!table && if_exists) {
        RequireValidTableName(name);
        std::lock_guard operations(operations_mutex_);
        migration_health_->Check();
        table = Find(name);
        if (!table) {
            // A fenced table is not absent: its directory may come back.
            ThrowIfFenced(name);
            return;
        }
    }
    if (table == nullptr) table = Require(name);
    // Its range would still ask for it.
    if (table->part() != nullptr)
        throw TableArgumentError("part_of_table", "'" + table->name_ + "' is a part of a sharded table and goes only with its range");
    std::lock_guard ddl(table->ddl_mutex_);
    if (follower_epoch) RequireCatalogFollower(*table, *follower_epoch);
    // Nobody can want an index of a table that goes away.
    if (managed_writes_ && table->index_build_) table->index_build_->stop.request_stop();
    const TableOptions options = table->Info().options;
    auto store = table->BeginExclusive();
    if (!store) {
        if (if_exists) {
            std::lock_guard operations(operations_mutex_);
            migration_health_->Check();
            return;
        }
        throw TableNotFoundError("table was dropped");
    }
    ScopeExit admission([&] { table->EndExclusive(std::move(store), options); });
    if (txn_group_failed_.load() && store->durability_poisoned_.load())
        throw TableArgumentError("transaction_recovery", "cross-table transaction recovery requires writer restart");
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeCatalogAdmission, table->name_);
    std::lock_guard operations(operations_mutex_);
    if (migration_health_->failed.load(std::memory_order_acquire)) {
        admission.Dismiss();
        store.reset();
        RetireTable(*table, options, FeedEndCause::kMigrationRecovery);
        migration_health_->Check();
    }
    store->StopMaintenanceThread();
    ScopeExit maintenance([&] {
        try { store->StartMaintenanceThread(); }
        catch (const std::exception& error) { store->PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
    });
    // A failed move can reopen a new store. Abort a failed drain while
    // the original store still owns the acknowledged batches. A previously
    // fenced store can be dropped but will stay fenced if the move fails.
    if (!Table::StoreFenceReason(*store)) {
        try {
            store->FlushWalBatchesForReopen();
        } catch (const WriteOutcomeUnknownError& error) {
            // The uncertainty concerns earlier writes. The drop has not begun.
            throw std::runtime_error("table '" + table->name_ + "' was not dropped: " + error.what());
        }
    }
    // Whatever goes wrong after the floor, the table must not stay busy:
    // commands on it would wait forever. Unless it is served again or gone,
    // it is fenced, with a fence made now, while a failure still serves it.
    auto fence = PrepareFence(table, table->name_, kFenceDropUnknown);
    const char* const store_fence = Table::StoreFenceReason(*store);
    const auto unsynced = std::make_shared<ChunkStore::UnsyncedArtifacts>();
    fence.mapped().topology_unresolved = true;
    // A table created later under this name must not issue this table's
    // tokens again: the data directory keeps a floor above all of them,
    // durably before the drop. Failing here fails the drop.
    const auto version_floor = store->version_clock_ceiling_.load(std::memory_order_acquire);
    RaiseVersionFloor(version_floor);
    // The grants on exactly this name go with the table, or a later table of
    // the name would inherit them. Prefix grants and `*` stay.
    const auto remove_grants = [&](Users& next) {
        bool changed = false;
        for (auto& [_, user] : next.users) {
            if (user.grants.erase(table->name_) != 0U) changed = true;
        }
        return changed;
    };
    std::optional<DecidedUsersChange> decided_users;
    if (managed_writes_) {
        // The earlier writes need no sync: nothing of the table is needed
        // after this.
        ChangeEntry decision;
        if (!replicated) {
            decided_users.emplace(config_.data_dir, users_.get());
            if (auto patch = decided_users->Plan([&](Users& next) { (void)remove_grants(next); }))
                decision.users = MakeChangeUsers(std::move(*patch));
        } else if (replicated->users) {
            decided_users.emplace(config_.data_dir, users_.get());
            decided_users->Plan(UsersPatchOf(*replicated->users));
        }
        decision.version_floor = std::max<std::uint64_t>(version_floor, 1U);
        decision.tables.push_back({.action = ChangeTable::Action::kDrop, .epoch = table->store_id_, .name = table->name_});
        if (migration) {
            // Another ledger stops this member before its first effect.
            (void)HasReplicatedMigration(ReadMigrationRecords(config_.data_dir), migration->ledger_count, RecordOf(*migration));
            decision.migration = *migration;
        }
        (void)ReplicationWrites::DecideDefinition({}, std::move(decision));
    }
    // The grant removal is part of the drop: journaled before the move that
    // commits both, it is completed by this statement or by the next writer
    // start, and dropped with the journal when the move does not happen.
    // Inside catalog admission, so a statement creating or granting the same
    // name follows the whole drop.
    const auto operation = UniqueOperationName(table->name_);
    const auto grants = follower_epoch || managed_writes_ ? nullptr : PrepareGrantJournal(users, *table, /*rename=*/false, operation, remove_grants);
    if (grants) WriteGrantJournal(*grants);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_JOURNAL_ONCE");
    maintenance.Dismiss();
    admission.Dismiss();
    ScopeExit retire([&] { FenceTable(*table, options, std::move(fence)); });
    store->HandOverUnsyncedOnClose(unsynced);
    store.reset();
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE")) {
            throw std::runtime_error("injected failure before moving a dropped table");
        }
        MoveToDropped(table->dir_, table->name_, operation, /*remove_tree=*/grants == nullptr);
    } catch (const std::exception& e) {
        std::error_code status_ec;
        const bool in_place = std::filesystem::exists(table->dir_, status_ec);
        if (status_ec) {
            // State unknown: fenced until recovered. A grant journal waits
            // for the restart that decides it by the directory.
            if (grants) migration_health_->failed.store(true, std::memory_order_release);
            throw;
        }
        if (in_place) {
            if (grants) DiscardGrantJournal(*grants);
            if (store_fence || unsynced->durability_failed_on_close) {
                fence.mapped().reason = store_fence ? store_fence : kFenceDurability;
                fence.mapped().topology_unresolved = false;
                throw;
            }
            // Still in place: serve it again with its grants and report the failure.
            try {
                if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLE_DROP_REOPEN_FAIL_ONCE"))
                    throw std::runtime_error("injected failure reopening a table that was not dropped");
                auto reopened =
                    OpenStore(table->name_, table->dir_, table->geometry().config(), 0U, options);
                reopened->AdoptUnsynced(*unsynced);
                retire.Dismiss();
                table->EndExclusive(std::move(reopened), options);
            } catch (const std::exception& reopen_error) {
                LogMessage(
                    LogLevel::kError,
                    LogComponent::kStore,
                    "table could not be dropped or reopened; it is fenced until RECOVER TABLE or a restart",
                    {{"table", table->name_}, {"error", reopen_error.what()}});
                fence.mapped().reason = kFenceDropReopen;
                fence.mapped().topology_unresolved = false;
            }
            throw;
        }
        // The move is visible but may not survive a crash. Reserve the name
        // until recovery inspects it. A grant journal requires writer restart.
        if (grants) migration_health_->failed.store(true, std::memory_order_release);
        throw std::runtime_error(
            "table '" + table->name_ + "' was removed but the change may not be durable: " +
            e.what());
    }
    retire.Dismiss();
    RetireTable(*table, options, FeedEndCause::kDropped);
    // The entry has all of it. A restart after the table went finds it gone and
    // makes the rest.
    if (decided_users) decided_users->Publish();
    if (migration) RecordReplicatedMigration(config_.data_dir, migration->ledger_count, RecordOf(*migration));
    if (grants) {
        CompleteGrantJournal(*grants);
        RemoveDroppedTree(DroppedDir() / operation);
    }
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kStore,
        "table dropped",
        {{"table", table->name_}, {"store_id", StoreIdHex(table->store_id_)}});
}

void TableCatalog::SetOptions(std::string_view name, const TableOptions& options) {
    SetOptions(name, TableOptionsUpdate::From(options));
}

void TableCatalog::SetOptions(std::string_view name, const TableOptionsUpdate& update) {
    RequireWritable("ALTER TABLE ... SET");
    auto metadata = LockFeatureMetadataShared();
    const auto table = Require(name);
    std::lock_guard ddl(table->ddl_mutex_);
    const auto info = table->Info();
    const TableOptions options = update.ApplyTo(info.options, &info.schema);
    RequireValidTableOptions(options);
    RewriteManifest(*table, options, [&](StoreManifest* manifest) {
        RequireCompatibleTableOptions(manifest->features, options);
        ReplaceTableOptions(manifest, options);
    },
        "CHUNKDB_FAILPOINT_TABLESET_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
    if (update.max_disk_bytes) WakeDiskSampler();
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kStore,
        "table options changed",
        {
            {"table", table->name_},
            {"durability_mode", DurabilityModeName(options.durability_mode)},
            {"checkpoint_updates", std::to_string(options.checkpoint_update_interval)},
            {"checkpoint_wal_bytes", std::to_string(options.checkpoint_wal_bytes)},
            {"wal_group_commit_updates", std::to_string(options.wal_group_commit_updates)},
            {"checkpoint_compression", CheckpointCompressionName(options.checkpoint_compression)},
            {"var_max_chunk_bytes", std::to_string(options.var_max_chunk_bytes)},
        });
}

namespace {
// Decides an ALTER of the closed table for its replication group and returns
// the revision of the change.
std::uint64_t DecideAlter(const ChunkStore& store, const std::string& name, std::uint16_t aspects,
    std::uint64_t schema_before, const StoreManifest& manifest) {
    ChangeEntry decision;
    decision.tables.push_back({.action = ChangeTable::Action::kAlter, .aspects = aspects, .epoch = manifest.store_id,
        .name = name, .schema_before = schema_before, .schema_after = manifest.schema.version,
        .manifest = SerializeStoreManifest(manifest)});
    const std::array<const ChunkStore*, 1U> stores{&store};
    return ReplicationWrites::DecideDefinition(stores, std::move(decision)).tables.front().revision;
}

void RemoveUnpublishedIndex(const std::string& table, const std::filesystem::path& dir, const StoreId& epoch, std::uint32_t id) {
    try {
        RemoveTableIndexBuildWorkspace(dir, epoch, id);
        RemoveOwnedTableIndex(dir, epoch, id);
    } catch (const std::exception& error) {
        LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "cannot remove an unpublished index",
            {{"table", table}, {"error", error.what()}});
    }
}
}  // namespace

void TableCatalog::CreateIndex(std::string_view table_name, std::string name, std::string_view column, bool if_not_exists,
    const std::function<void(bool)>& refresh, std::uint32_t prefix, std::uint64_t leader_term) {
    if (managed_writes_ && leader_term != 0U) {
        replication_group_->writes->CreateIndex(leader_term, [&](const auto& offering, auto& builds) {
            const auto index = PrepareIndex(table_name, std::move(name), column, if_not_exists, refresh, prefix,
                [&](const PreparedIndex& captured, const ChangeTable& change) {
                    offering.add(captured);
                    ChangeEntry entry;
                    entry.tables.push_back(change);
                    offering.offer(std::move(entry));
                });
            if (!index) return false;
            builds.push_back(index);
            return true;
        }, [&](std::span<const PreparedIndex> builds) { PublishIndex(builds.front(), refresh); });
        return;
    }
    if (const auto index = PrepareIndex(table_name, std::move(name), column, if_not_exists, refresh, prefix)) PublishIndex(index, refresh);
}

PreparedIndex TableCatalog::PrepareIndex(std::string_view table_name, std::string name, std::string_view column,
    bool if_not_exists, const std::function<void(bool)>& refresh, std::uint32_t prefix, const IndexCaptured& captured) {
    RequireWritable("CREATE INDEX");
    if (config_.allow_multiple_processes) throw std::invalid_argument("secondary indexes require a single writer");
    if (!IsValidIndexName(name)) throw std::invalid_argument("invalid secondary index name");
    auto metadata = LockFeatureMetadataShared();
    const auto table = Require(table_name);
    std::unique_lock ddl(table->ddl_mutex_);
    // Publish while this table's DDL is still serialized. The next table
    // mutation cannot make this definition disappear before it is read. Once
    // the scan has begun, the publication does this.
    ScopeExit publish([&] { if (refresh && ddl.owns_lock()) refresh(false); });
    if (Find(table_name) != table) throw TableNotFoundError("table was dropped");
    const auto info = table->Info();
    if (std::any_of(info.indexes.begin(), info.indexes.end(), [&](const auto& index) { return index.name == name; })) {
        if (if_not_exists) return {};
        throw TableArgumentError("index_exists", "index '" + name + "' already exists on table '" + info.name + "'");
    }
    if (table->index_build_) {
        if (if_not_exists && table->index_build_->definition.name == name && !table->index_build_->stop.stop_requested())
            return {};
        // A server runs every CREATE INDEX on one worker, so only a direct
        // caller of the catalog can start a second build.
        throw TableArgumentError("index_build_in_progress", "another index build is active on table '" + info.name + "'");
    }
    const auto directory = ReadDataDirManifest(config_.data_dir);
    if (!directory) throw std::runtime_error("data directory manifest disappeared");
    RequireFeature(directory->features, *FindFeature("secondary_indexes"));
    if (info.indexes.size() == kMaxTableIndexes) throw std::invalid_argument("table has too many indexes");
    const auto col = std::find_if(info.schema.columns.begin(), info.schema.columns.end(),
        [column](const Column& candidate) { return candidate.name == column; });
    if (col == info.schema.columns.end()) throw std::invalid_argument("unknown block column '" + std::string(column) + "'");
    RequireDiskRoom(table.get());
    TableIndexDefinition definition{.name = std::move(name), .column_id = col->id, .prefix = prefix};
    (void)RequireIndexColumn(info.schema, definition);
    if (info.schema.pending && info.schema.pending->column_id == col->id && info.schema.pending->type != col->type)
        throw std::invalid_argument("cannot index a column with a pending type change");

    std::uint32_t id = 1U;
    for (; id <= kMaxTableIndexes; ++id) {
        if (std::any_of(info.indexes.begin(), info.indexes.end(), [id](const auto& index) { return index.id == id; }))
            continue;
        if (TableIndexSlotAvailable(table->dir_, table->store_id_, id)) break;
    }
    if (id > kMaxTableIndexes) throw std::invalid_argument("no unoccupied index directory is available");
    definition.id = id;
    return BuildIndex(table, std::move(definition), metadata, ddl, {}, captured);
}

PreparedIndex TableCatalog::PrepareIndex(const std::shared_ptr<Table>& table, const TableIndexDefinition& definition,
    const IndexCaptured& captured, std::shared_ptr<ServerByteBudget> capture_budget) {
    RequireWritable("CREATE INDEX");
    auto metadata = LockFeatureMetadataShared();
    std::unique_lock ddl(table->ddl_mutex_);
    const auto info = table->Info();
    if (std::any_of(info.indexes.begin(), info.indexes.end(),
            [&](const auto& index) { return index.name == definition.name || index.id == definition.id; }))
        throw TableArgumentError("index_exists", "index '" + definition.name + "' already exists on table '" + info.name + "'");
    if (table->index_build_)
        throw TableArgumentError("index_build_in_progress", "another index build is active on table '" + info.name + "'");
    const auto directory = ReadDataDirManifest(config_.data_dir);
    if (!directory) throw std::runtime_error("data directory manifest disappeared");
    RequireFeature(directory->features, *FindFeature("secondary_indexes"));
    RequireDiskRoom(table.get());
    if (!TableIndexSlotAvailable(table->dir_, table->store_id_, definition.id))
        throw std::invalid_argument("the index directory is occupied");
    return BuildIndex(table, definition, metadata, ddl, {}, captured, std::move(capture_budget));
}

PreparedIndex TableCatalog::BuildIndex(const std::shared_ptr<Table>& table, TableIndexDefinition definition,
    std::shared_lock<BackupMaintenanceGate>& metadata, std::unique_lock<StatementMutex>& ddl, std::stop_token stop,
    const IndexCaptured& captured, std::shared_ptr<ServerByteBudget> capture_budget) {
    const auto id = definition.id;
    const auto build = std::make_shared<TableIndexBuild>();
    build->capture_budget = std::move(capture_budget);
    build->definition = std::move(definition);
    const std::stop_callback stop_statement(StatementStopToken(), [&] { build->stop.request_stop(); });
    const std::stop_callback stop_change(std::move(stop), [&] { build->stop.request_stop(); });
    // A pin prevents reopening or moving the store while the scanner
    // uses it. Ordinary table leases remain admissible.
    auto pin = table->PinForBackup(StatementStopToken());
    const std::stop_callback stop_closing(table->index_scan_stop_.get_token(), [&] { build->stop.request_stop(); });
    auto& store = pin.store();
    const auto manifest = ReadStoreManifest(table->dir_);
    if (!manifest) throw std::runtime_error("table manifest disappeared");
    ChangeTable change;
    if (captured) {
        auto altered = *manifest;
        altered.indexes.push_back(build->definition);
        altered.features.incompat |= kFeatureSecondaryIndexes;
        change.action = ChangeTable::Action::kAlter;
        change.aspects = kChangeIndexes;
        change.epoch = table->store_id_;
        change.name = table->name_;
        change.schema_before = change.schema_after = manifest->schema.version;
        change.manifest = SerializeStoreManifest(altered);
    }
    ScopeExit discard_uninstalled([&] { RemoveUnpublishedIndex(table->name_, table->dir_, table->store_id_, id); });
    auto overlay = PrepareTableIndexBuild(table->dir_, *manifest, store.geometry_.layout(), *build);
    const auto destination = overlay.layers->directory();
    const auto generation = overlay.layers->BeginOnlineBuild();
    std::optional<ChunkCoord> last;
    {
        auto pause = table->PauseAdmission(StatementStopToken(), /*application=*/true);
        if (store.SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
        last = store.coordinate_index_->LastIdentity();
        change.revision = store.CompletedRevision().value_or(0U) + 1U;
        build->chunks_total.store(store.coordinate_index_->populated_count(), std::memory_order_relaxed);
        store.StopMaintenanceThread();
        ScopeExit maintenance([&] {
            try { store.StartMaintenanceThread(); }
            catch (const std::exception& error) { store.PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
        });
        // Other stores can evict this store's chunks without a table lease.
        const std::unique_lock eviction(store.resources_->stores_mutex_);
        if (store.secondary_indexes_) store.secondary_indexes_->indexes.push_back(std::move(overlay));
        else {
            auto indexes = std::make_unique<TableSecondaryIndexes>(store.secondary_index_recovery_required_);
            indexes->indexes.push_back(std::move(overlay));
            store.secondary_indexes_ = std::move(indexes);
        }
        const std::lock_guard lock(table->mutex_);
        build->store_owner = table->store_;
        table->index_build_ = build;
    }
    discard_uninstalled.Dismiss();
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_AFTER_CAPTURE_ONCE");
    SecondaryIndex::BuildBase base;
    std::exception_ptr failure;
    // Whoever gets the DDL mutex next has to find the owner of the build.
    try { if (captured) captured({.table = table, .build = build}, change); }
    catch (const std::exception&) {
        failure = std::current_exception();
    }
    ddl.unlock();
    metadata.unlock();
    if (!failure) {
        try { base = build->Scan(store, last, destination, generation); }
        catch (const std::exception&) {
            failure = std::current_exception();
        }
    }
    // The pin goes before anyone reacquires DDL. Another table operation
    // may already hold DDL while it waits for this pin.
    build->EndScan(std::move(base), std::move(failure));
    return {.table = table, .build = build};
}

PreparedIndex TableCatalog::TakeIndex(const std::shared_ptr<Table>& table, const TableIndexDefinition& definition,
    const std::stop_token& stop) {
    // As the leader this member could take no write before its scan ends, so one
    // that is ready should win an election. The start applies the log before
    // there is an election.
    auto* const election = replication_group_ ? replication_group_->election.get() : nullptr;
    if (election) election->DelayCampaign(true);
    const ScopeExit scanned([&] { if (election) election->DelayCampaign(false); });
    while (!stop.stop_requested()) {
        auto metadata = LockFeatureMetadataShared();
        std::unique_lock ddl(table->ddl_mutex_);
        const auto build = table->index_build_;
        if (!build) {
            if (!TableIndexSlotAvailable(table->dir_, table->store_id_, definition.id)) return {};
            auto index = BuildIndex(table, definition, metadata, ddl, stop);
            if (!stop.stop_requested() || index.build->state() == TableIndexBuild::State::kReady) return index;
            DiscardIndex(index);
            break;
        }
        const bool wanted = build->definition == definition;
        build->taken.store(wanted);
        ddl.unlock();
        metadata.unlock();
        PreparedIndex index{.table = table, .build = build};
        if (wanted) {
            const bool scanned = build->AwaitScan(stop);
            if (build->state() == TableIndexBuild::State::kReady) return index;
            build->taken.store(false);
            // The scan belongs to whoever prepared it, and can still be used.
            if (!scanned) break;
        }
        DiscardIndex(index);
    }
    return {};
}

void TableCatalog::PublishIndex(const PreparedIndex& index, const std::function<void(bool)>& refresh) {
    EndIndexBuild(index, /*publish=*/true, refresh);
}

void TableCatalog::RequireReadyBuild(const PreparedIndex& index) const {
    if (index.build->state() == TableIndexBuild::State::kReady) return;
    CheckStatementCancellation();
    std::exception_ptr failure;
    {
        const std::lock_guard lock(index.build->mutex);
        failure = index.build->failure;
    }
    if (index.build->stop.stop_requested()) throw TableArgumentError("index_build_cancelled", kIndexBuildStopped);
    if (failure) std::rethrow_exception(failure);
    throw TableArgumentError("index_build_cancelled", "table changed during its index build");
}

void TableCatalog::FinishIndexFiles(ChunkStore& store, TableIndexBuild& build) {
    if (build.store_owner.lock().get() != &store || build.state() != TableIndexBuild::State::kReady)
        throw TableArgumentError("index_build_cancelled", "table changed during its index build");
    // Later passes of an eviction for another table see that maintenance is stopped.
    { const std::unique_lock eviction(store.resources_->stores_mutex_); }
    const std::lock_guard layers(store.secondary_indexes_->mutex);
    const auto staged = std::ranges::find(store.secondary_indexes_->indexes, build.definition.id, &TableSecondaryIndexes::Index::id);
    staged->layers->PublishBuildBase(build.base);
    // What was captured beside the scan. Each chunk names its revision, so the open reads
    // only those again that miss here.
    staged->layers->Flush();
}

void TableCatalog::EndPublishedBuild(Table& table, const std::shared_ptr<TableIndexBuild>& build) {
    {
        const std::lock_guard lock(table.mutex_);
        if (table.index_build_ == build) table.index_build_.reset();
    }
    {
        const std::lock_guard lock(build->mutex);
        build->finished = true;
    }
    build->completed.notify_all();
}

void TableCatalog::DiscardIndex(const PreparedIndex& index) {
    EndIndexBuild(index, /*publish=*/false, {});
}

PreparedIndex TableCatalog::CurrentIndexBuild(const std::shared_ptr<Table>& table) {
    const std::lock_guard lock(table->mutex_);
    if (!table->index_build_) return {};
    return {.table = table, .build = table->index_build_};
}

void TableCatalog::StopIndexBuild(Table& table) const {
    const auto& build = table.index_build_;
    // The change that closes the table publishes the build itself.
    if (!managed_writes_ || !build || build->taken.load()) return;
    if (ReplicationWrites::DecidingChange() && !build->stop.stop_requested() &&
            replication_group_->writes->Indexes().Leads(*build))
        throw TableArgumentError("index_build_in_progress", "index '" + build->definition.name + "' of table '" +
            table.table_name_ + "' is being built; wait for it, or end it with DROP INDEX");
    // The log goes on without a scan that this member was asked for. It can begin
    // again once the change is made.
    if (!ReplicationWrites::DecidingChange()) build->interrupted.store(true);
    build->stop.request_stop();
}

void TableCatalog::EndIndexBuild(const PreparedIndex& index, bool publish, const std::function<void(bool)>& refresh) {
    const auto& table = index.table;
    const auto& build = index.build;
    const auto id = build->definition.id;
    const std::stop_callback stop_statement(publish ? StatementStopToken() : std::stop_token{},
        [&] { build->stop.request_stop(); });
    std::shared_lock<BackupMaintenanceGate> metadata;
    std::unique_lock ddl(table->ddl_mutex_, std::defer_lock);
    {
        // Cancelled CREATE still has to detach the live capture before its
        // caller or a DROP waiting for cleanup can return.
        const ScopedStatementControl detached(nullptr);
        metadata = LockFeatureMetadataShared();
        ddl.lock();
    }
    bool uncertain = false;
    ScopeExit refreshed([&] { if (refresh) refresh(uncertain); });
    if (table->index_build_ != build || (!publish && build->taken.load())) {
        if (!publish) return;
        CheckStatementCancellation();
        throw TableArgumentError("index_build_cancelled", "another change ended the index build");
    }
    // Ends a scan that still runs, because its pin holds up the cut.
    if (!publish) build->stop.request_stop();
    ScopeExit complete([&] {
        {
            std::lock_guard lock(build->mutex);
            build->finished = true;
        }
        build->completed.notify_all();
    });
    const auto clear_build = [&] {
        const std::lock_guard lock(table->mutex_);
        table->index_build_.reset();
    };
    ScopeExit clear(clear_build);
    auto store = table->BeginExclusive(/*closing=*/true);
    const auto options = table->options_;
    if (!store || build->store_owner.lock() != store) {
        if (store) table->EndExclusive(std::move(store), options);
        if (!publish) return;
        CheckStatementCancellation();
        throw TableArgumentError("index_build_cancelled", "table changed during its index build");
    }
    // Free a cancelled overlay's coverage map after serving requests again.
    std::unique_ptr<SecondaryIndex> removed;
    ScopeExit serving([&] { table->EndExclusive(std::move(store), options); });
    store->StopMaintenanceThread();
    ScopeExit maintenance([&] {
        try { store->StartMaintenanceThread(); }
        catch (const std::exception& error) { store->PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
    });
    auto& indexes = store->secondary_indexes_->indexes;
    const auto staged = std::find_if(indexes.begin(), indexes.end(), [id](const auto& staged_index) { return staged_index.id == id; });
    ScopeExit discard([&] {
        {
            const std::unique_lock eviction(store->resources_->stores_mutex_);
            removed = std::move(staged->layers);
            indexes.erase(staged);
            if (indexes.empty()) store->secondary_indexes_.reset();
        }
        RemoveUnpublishedIndex(table->name_, table->dir_, table->store_id_, id);
    });
    {
        // Cross-table background eviction holds this registry lock shared
        // through its checkpoint. Drain passes that had already admitted
        // this victim. Later passes see that maintenance is stopped.
        std::unique_lock eviction(store->resources_->stores_mutex_, std::defer_lock);
#ifdef CHUNKDB_FAILPOINTS
        if (!eviction.try_lock()) {
            RunIndexBuildHookForTests(IndexBuildTestPoint::kEvictionDrainContended, build->stop.get_token());
        }
#endif
        if (!eviction.owns_lock()) eviction.lock();
        assert(eviction.owns_lock());
    }
    if (!publish) return;
    CheckStatementCancellation();
    if (build->stop.stop_requested())
        throw TableArgumentError("index_build_cancelled", kIndexBuildStopped);
    if (build->failure) std::rethrow_exception(build->failure);
    std::unique_lock operations(operations_mutex_);
    migration_health_->Check();
    store->ThrowIfDurabilityPoisoned();
    if (store->SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
    auto fence = PrepareFence(table, table->name_, kFenceIndexManifest);
    const WriteOutcomeUnknownError unknown("cannot confirm the index definition is durable",
        WriteOutcomeUnknownError::Stage::kIndexManifest);
    const IndexDdlCommittedError committed_error;
    auto manifest = ReadStoreManifest(table->dir_);
    if (!manifest) throw std::runtime_error("table manifest disappeared");
    manifest->indexes.push_back(build->definition);
    manifest->features.incompat |= kFeatureSecondaryIndexes;
    auto definitions = std::make_shared<const std::vector<TableIndexDefinition>>(manifest->indexes);
    const auto manifest_bytes = SerializeStoreManifest(*manifest);
    // As in RewriteManifest: a restart takes every write of the table before
    // the decision for durable.
    if (managed_writes_) store->MakeAppliedDurable();
    {
        const std::lock_guard layers(store->secondary_indexes_->mutex);
        staged->layers->PublishBuildBase(build->base);
        staged->build_stop.reset();
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_BUILD_BEFORE_DEFINITION_ONCE");
    std::optional<std::uint64_t> replicated;
    if (managed_writes_) {
        replicated = DecideAlter(*store, table->name_, kChangeIndexes, manifest->schema.version, *manifest);
        store->ReserveReplicatedRevision(*replicated);
    }
    bool replaced = false;
    try {
        const ScopedDurabilitySync sync_scope(store->durability_sync_state_.get());
        AtomicWrite(StoreManifestPath(table->dir_), manifest_bytes, true, true, &replaced,
            "CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_SYNC_FAIL_ONCE", false, EnterStatementDecision,
            "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_BEFORE_SYNC_ONCE");
    } catch (const std::exception&) {
        if (!replaced) throw;
        try {
            store->ThrowIfDurabilityPoisoned();
            const ScopedDurabilitySync sync_scope(store->durability_sync_state_.get());
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_COMPLETION_SYNC_FAIL_ONCE"))
                throw std::runtime_error("injected index manifest completion sync failure");
            SyncDirectoryPath(table->dir_);
        } catch (const std::exception&) {
            uncertain = true;
            discard.Dismiss();
            maintenance.Dismiss();
            serving.Dismiss();
            store.reset();
            FenceTable(*table, options, std::move(fence));
            throw WriteOutcomeUnknownError(unknown, {table, &table->name_});
        }
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_AFTER_SYNC_ONCE");
    discard.Dismiss();
    {
        const std::unique_lock eviction(store->resources_->stores_mutex_);
        store->features_.incompat |= kFeatureSecondaryIndexes;
    }
    store->index_definitions_ = definitions;
    clear_build();
    clear.Dismiss();
    maintenance.Dismiss();
    serving.Dismiss();
    try {
        // The table stays open, and nothing else in it holds this revision.
        if (replicated) (void)store->ApplyReplicatedProgress(*replicated);
#ifdef CHUNKDB_FAILPOINTS
        RunIndexBuildHookForTests(IndexBuildTestPoint::kBeforeMaintenanceRestart, build->stop.get_token());
#endif
        store->StartMaintenanceThread();
        table->EndExclusive(std::move(store), options);
    } catch (const std::exception& error) {
        store.reset();
        {
            const std::lock_guard lock(table->mutex_);
            table->indexes_ = std::move(definitions);
        }
        fence.mapped().reason = kFenceReopen;
        FenceTable(*table, options, std::move(fence));
        LogMessage(LogLevel::kError, LogComponent::kStore, "table could not resume after index publication",
            {{"table", table->name_}, {"error", error.what()}});
        throw committed_error;
    }
}

void TableCatalog::DropIndex(std::string_view table_name, std::string_view name, bool if_exists,
    const std::function<void(bool)>& refresh) {
    RequireWritable("DROP INDEX");
    if (!IsValidIndexName(name)) throw std::invalid_argument("invalid secondary index name");
    auto metadata = LockFeatureMetadataShared();
    const auto table = Require(table_name);
    std::unique_lock ddl(table->ddl_mutex_);
    bool uncertain = false;
    // Publish while this table's DDL is still serialized. The next table
    // mutation cannot make this definition disappear before it is read.
    ScopeExit publish([&] { if (refresh) refresh(uncertain); });
    if (Find(table_name) != table) throw TableNotFoundError("table was dropped");
    if (const auto build = table->index_build_; build && build->definition.name == name) {
        EnterStatementDecision();
        build->stop.request_stop();
        if (refresh) refresh(false);
        publish.Dismiss();
        ddl.unlock();
        metadata.unlock();
        std::unique_lock wait(build->mutex);
        build->completed.wait(wait, [&] { return build->finished; });
        return;
    }
    const auto info = table->Info();
    if (std::none_of(info.indexes.begin(), info.indexes.end(), [&](const auto& index) { return index.name == name; })) {
        if (if_exists) return;
        throw TableArgumentError("index_not_found", "index '" + std::string(name) + "' does not exist on table '" + info.name + "'");
    }
    RewriteManifest(*table, info.options, [&](StoreManifest* manifest) {
        std::erase_if(manifest->indexes, [name](const auto& index) { return index.name == name; });
        if (manifest->indexes.empty()) manifest->features.incompat &= ~kFeatureSecondaryIndexes;
    }, nullptr, std::nullopt, &uncertain);
}

void TableCatalog::ChangeColumns(
    std::string_view name,
    const std::function<TableSchema(const TableSchema&)>& change) {
    (void)ChangeColumnsIfNeeded(name, change);
}

bool TableCatalog::ChangeColumnsIfNeeded(
    std::string_view name,
    const std::function<std::optional<TableSchema>(const TableSchema&)>& change) {
    RequireWritable("ALTER TABLE");
    auto metadata = LockFeatureMetadataShared();
    const auto table = Require(name);
    std::lock_guard ddl(table->ddl_mutex_);
    table->RequireLocalDdl("ALTER TABLE");
    std::optional<TableSchema> changed;
    {
        // Check the store before catalog admission: another exclusive control
        // may wait for leases, and must remain free to acquire operations_mutex_.
        auto lease = table->Acquire();
        if (!lease) throw TableNotFoundError("table was dropped");
        lease->store().ThrowIfDurabilityPoisoned();
    }
    {
        std::lock_guard operations(operations_mutex_);
        migration_health_->Check();
        if (Find(name) != table) throw TableNotFoundError("table was dropped");
        changed = change(table->Info().schema);
        if (!changed) return false;
    }
    RewriteManifest(
        *table, table->Info().options,
        [&](StoreManifest* manifest) {
            if (const auto reason = UnsupportedSchemaReason(*changed); !reason.empty()) {
                throw std::invalid_argument(reason);
            }
            manifest->geometry.block_bits = FixedBitsPerBlock(*changed);
            manifest->schema = *changed;
        },
        "CHUNKDB_FAILPOINT_ALTER_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kStore,
        "table columns changed",
        {{"table", table->name_}, {"schema_version", std::to_string(changed->version)}});
    return true;
}

std::optional<std::string> TableCatalog::ScanNarrowing(Table& table) {
    const auto pending = table.Info().schema.pending;
    if (!pending.has_value()) throw std::logic_error("no narrowing of table '" + table.name_ + "' is in progress");
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeNarrowingScan, table.name_);
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_NARROW_SCAN_FAIL_ONCE")) {
        throw std::runtime_error("injected failure reading the table");
    }
    auto lease = table.Acquire();
    if (!lease.has_value()) {
        throw TableNotFoundError("table '" + table.name_ + "' is unavailable");
    }
    if (pending->check.has_value()) return lease->store().FindCheckFailure();
    return lease->store().FindValueNotFitting(pending->column_id, pending->type, pending->not_null);
}

std::optional<std::string> TableCatalog::FindUnfitValue(ChunkStore& store, const TableSchema& checked) {
    const auto& check = checked.pending.value();
    if (!check.check) return store.FindValueNotFitting(check.column_id, check.type, check.not_null);
    const auto& geometry = store.geometry();
    const Geometry with_check(geometry.config(), checked, geometry.chunk_schema());
    return store.FindCheckFailure(&with_check);
}

void TableCatalog::EndNarrowing(Table& table, const TableOptions& options, const std::function<void(StoreManifest*)>& change) {
    try {
        RewriteManifest(
            table, options,
            [&](StoreManifest* manifest) {
                if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_NARROW_END_FAIL_ONCE")) {
                    throw std::runtime_error("injected failure ending a narrowing");
                }
                change(manifest);
            },
            "CHUNKDB_FAILPOINT_NARROW_END_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
    } catch (const std::exception& error) {
        // Served with the narrowing still recorded, the table would keep
        // restricting the column and refuse every later narrowing: it leaves
        // service until RecoverTable or a restart drops the narrowing.
        bool fenced = false;
        if (!migration_health_->failed.load(std::memory_order_acquire) && Find(table.name_).get() == &table &&
            table.Info().schema.pending.has_value()) {
            // Made before the table is closed: a failure here leaves it
            // served instead of busy until a restart.
            auto fence = PrepareFence(table.shared_from_this(), table.name_, kFenceNarrowing);
            if (auto store = table.BeginExclusive(/*closing=*/true)) {
                std::lock_guard operations(operations_mutex_);
                store.reset();
                FenceTable(table, options, std::move(fence));
                fenced = true;
            }
        }
        LogMessage(
            LogLevel::kError,
            LogComponent::kStore,
            fenced ? "a column narrowing could not be ended; the table is fenced until RECOVER TABLE or a restart"
                   : "a column narrowing could not be ended",
            {{"table", table.name_}, {"error", error.what()}});
        throw;
    }
}

void TableCatalog::CheckColumnValues(std::string_view name, const std::function<TableSchema(const TableSchema&)>& start,
    const std::function<TableSchema(const TableSchema&)>& finish, const std::function<std::string(const std::string&)>& refusal) {
    RequireWritable("ALTER TABLE");
    auto metadata = LockFeatureMetadataShared();
    const auto table = Require(name);
    std::lock_guard ddl(table->ddl_mutex_);
    table->RequireLocalDdl("ALTER TABLE");
    const TableOptions options = table->Info().options;
    if (managed_writes_) {
        // The log carries one finished change, so the table stays closed for
        // the scan and no write can come between. Other members repeat only
        // the change: their blocks are the same.
        RewriteManifest(
            *table, options,
            [&](StoreManifest* manifest) {
                manifest->schema = finish(start(manifest->schema));
                manifest->geometry.block_bits = FixedBitsPerBlock(manifest->schema);
            },
            "CHUNKDB_FAILPOINT_ALTER_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", std::nullopt, nullptr,
            [&](ChunkStore& store) {
                const auto schema = start(store.geometry().layout().schema());
                const auto misfit = FindUnfitValue(store, schema);
                if (!misfit) return;
                if (const auto& added = schema.pending->check) throw CheckFailedError(added->name, refusal(*misfit));
                throw std::invalid_argument(refusal(*misfit));
            });
        return;
    }
    // 1. Every write to the column must pass the check from here on.
    RewriteManifest(
        *table, options,
        [&](StoreManifest* manifest) { manifest->schema = start(manifest->schema); },
        "CHUNKDB_FAILPOINT_NARROW_PENDING_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
    // An ADD CHECK refuses with CHECK_FAILED.
    const auto pending = table->Info().schema.pending;
    const auto* check = pending.has_value() && pending->check.has_value() ? &*pending->check : nullptr;
    // 2. Every value already stored.
    std::optional<std::string> misfit;
    std::exception_ptr scan_failure;
    try {
        misfit = ScanNarrowing(*table);
    } catch (...) {
        scan_failure = std::current_exception();
    }
    // 3. The new version, or the schema as it was.
    const bool change = scan_failure == nullptr && !misfit.has_value();
    if (change) {
        EndNarrowing(*table, options, [&](StoreManifest* manifest) {
            manifest->schema = finish(manifest->schema);
            manifest->geometry.block_bits = FixedBitsPerBlock(manifest->schema);
        });
    } else {
        try {
            EndNarrowing(*table, options, [](StoreManifest* manifest) { manifest->schema = WithoutPendingNarrowing(manifest->schema); });
        } catch (const std::exception&) {
            // Logged, and the table is fenced if it still has the narrowing;
            // the check's own refusal or failure is what the caller gets.
        }
    }
    if (scan_failure != nullptr) {
        std::rethrow_exception(scan_failure);
    }
    if (misfit.has_value()) {
        if (check != nullptr) throw CheckFailedError(check->name, refusal(*misfit));
        throw std::invalid_argument(refusal(*misfit));
    }
}

void TableCatalog::NarrowColumn(std::string_view name, std::string_view column, ColumnType type) {
    CheckColumnValues(
        name, [&](const TableSchema& schema) { return WithPendingNarrowing(schema, column, type); },
        [&](const TableSchema& schema) { return NarrowColumnType(schema, column, type); },
        [&](const std::string& misfit) {
            return "column " + std::string(column) + " cannot be narrowed to " + ColumnTypeName(type) + ": " + misfit + "; " +
                   ColumnTypeRange(type);
        });
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kStore,
        "table column narrowed",
        {{"table", std::string(name)}, {"column", std::string(column)}, {"type", ColumnTypeName(type)}});
}

void TableCatalog::AddCheck(std::string_view name, const std::function<CheckConstraint(const TableSchema&)>& check) {
    std::string check_name;
    CheckColumnValues(
        name,
        [&](const TableSchema& schema) {
            auto added = check(schema);
            check_name = added.name;
            return WithPendingCheck(schema, std::move(added));
        },
        [](const TableSchema& schema) { return AddPendingCheck(schema); },
        [&](const std::string& failure) {
            return "cannot add CHECK " + check_name + ": " + failure + "; change or delete that block first";
        });
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kStore,
        "table CHECK added",
        {{"table", std::string(name)}, {"check", check_name}});
}

void TableCatalog::DropColumnNull(std::string_view name, std::string_view column) {
    CheckColumnValues(
        name, [&](const TableSchema& schema) { return WithPendingNotNull(schema, column); },
        [&](const TableSchema& schema) { return chunkdb::DropColumnNull(schema, column); },
        [&](const std::string& misfit) {
            return "column " + std::string(column) + " cannot drop NULL: " + misfit + "; set a value there first";
        });
    LogMessage(
        LogLevel::kInfo,
        LogComponent::kStore,
        "table column no longer takes NULL",
        {{"table", std::string(name)}, {"column", std::string(column)}});
}

void TableCatalog::RequireCompatibleColumnAdditions(
    const TableSchema& before, const TableSchema& after, ChunkStore& store) {
    for (const auto& column : after.columns) {
        if (!column.required || column.has_default ||
            std::any_of(before.columns.begin(), before.columns.end(), [&](const auto& old) { return old.id == column.id; })) continue;
        if (store.HasPresentBlocks())
            throw std::invalid_argument("column " + column.name + ": a REQUIRED column added to a table needs a DEFAULT for the blocks it has");
        return;  // All new required columns are safe on this exclusively held empty table.
    }
}

void TableCatalog::RewriteManifest(
    Table& table,
    const TableOptions& options,
    const std::function<void(StoreManifest*)>& change,
    const char* dir_sync_failpoint,
    const std::optional<TableSchema>& chunk_schema, bool* index_uncertain,
    const std::function<void(ChunkStore&)>& admit) {
    StopIndexBuild(table);
    const TableOptions previous = table.Info().options;
    auto store = table.BeginExclusive();
    if (!store) throw TableNotFoundError("table was dropped");
    // Until the manifest is replaced, any failure serves the old store again.
    ScopeExit restore([&] { table.EndExclusive(std::move(store), previous); });
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeCatalogAdmission, table.name_);
    std::unique_lock operations(operations_mutex_);

    if (migration_health_->failed.load(std::memory_order_acquire)) {
        restore.Dismiss();
        store.reset();
        RetireTable(table, previous, FeedEndCause::kMigrationRecovery);
        migration_health_->Check();
    }
    // A fail-closed store keeps state in memory that its files lack (a failed
    // write's WAL bytes, a pending rollback); reopening it now would serve
    // those files. It stays as it is until RecoverTable or a restart runs
    // crash recovery.
    store->ThrowIfDurabilityPoisoned();
    if (store->SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
    if (admit) admit(*store);
    store->StopMaintenanceThread();
    ScopeExit maintenance([&] {
        try { store->StartMaintenanceThread(); }
        catch (const std::exception& error) { store->PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
    });
    // Acknowledged writes still in group-commit batches reach the WAL now,
    // while a failure can still leave everything as it was.
    store->FlushWalBatchesForReopen();
    // The decision names this change in the directory, and a restart then takes
    // every earlier write of the table for durable.
    if (managed_writes_) store->MakeAppliedDurable();
    std::optional<std::uint64_t> replicated;
    store->PreserveFeedRecoveryCutBeforeModeChange(options.durability_mode);
    // Made now, while a failure still serves the old store: once the manifest
    // is replaced, nothing may fail before the table is fenced or served.
    auto fence = PrepareFence(table.shared_from_this(), table.name_, kFenceReopen);
    const bool index_ddl = index_uncertain != nullptr;
    std::optional<WriteOutcomeUnknownError> unknown;
    std::optional<IndexDdlCommittedError> committed_error;
    if (index_ddl) unknown.emplace("cannot confirm the index definition is durable",
        WriteOutcomeUnknownError::Stage::kIndexManifest);
    if (index_ddl) committed_error.emplace();
    const auto unsynced = std::make_shared<ChunkStore::UnsyncedArtifacts>();
    std::shared_ptr<const std::vector<TableIndexDefinition>> committed_indexes;
    bool replaced = false;
    std::exception_ptr write_failure;
    try {
        const ScopedDurabilitySync sync_scope(store->durability_sync_state_.get());
        auto manifest = ReadStoreManifest(table.dir_);
        if (!manifest.has_value()) {
            throw std::runtime_error("table manifest of '" + table.name_ + "' disappeared");
        }
        const auto previous_schema = manifest->schema;
        const auto previous_chunk_schema = *manifest->chunk_schema;
        const auto previous_indexes = manifest->indexes;
        change(&*manifest);
        if (chunk_schema) manifest->chunk_schema = *chunk_schema;
        AlignManifestSchemaDomains(&*manifest, previous_schema, previous_chunk_schema);
        RequireCompatibleIndexColumns(previous_indexes, previous_schema, manifest->schema);
        // The leader checked its equal blocks and chunks already.
        const bool checked = ReplicationWrites::ApplyingDefinition();
        if (!checked) RequireCompatibleColumnAdditions(previous_schema, manifest->schema, *store);
        for (const auto& column : manifest->chunk_schema->columns) {
            if (checked || !column.required || column.has_default ||
                std::any_of(previous_chunk_schema.columns.begin(), previous_chunk_schema.columns.end(),
                    [&](const auto& old) { return old.id == column.id; })) continue;
            if (store->HasWrittenChunkIdentities())
                throw std::invalid_argument("chunk column " + column.name +
                    ": a REQUIRED column added to a table needs a DEFAULT for its written chunk identities");
            break;
        }
        if (index_ddl)
            committed_indexes = std::make_shared<const std::vector<TableIndexDefinition>>(manifest->indexes);
        if (managed_writes_) {
            replicated = DecideAlter(*store, table.name_, index_ddl ? kChangeIndexes : kChangeColumns,
                previous_schema.version, *manifest);
            store->ReserveReplicatedRevision(*replicated);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_BEFORE_RENAME_ONCE");
        }
        AtomicWrite(
            StoreManifestPath(table.dir_),
            SerializeStoreManifest(*manifest),
            /*fsync_file=*/true,
            /*fsync_directory=*/true,
            &replaced,
            index_ddl ? "CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_SYNC_FAIL_ONCE" : dir_sync_failpoint,
            /*enable_generic_failpoints=*/false, EnterStatementDecision,
            index_ddl ? "CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_BEFORE_SYNC_ONCE"
                : managed_writes_ ? "CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_AFTER_RENAME_ONCE" : nullptr);
    } catch (const std::exception&) {
        if (!replaced) throw;
        if (index_ddl) {
            try {
                store->ThrowIfDurabilityPoisoned();
                const ScopedDurabilitySync sync_scope(store->durability_sync_state_.get());
                if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_INDEX_TABLE_MANIFEST_COMPLETION_SYNC_FAIL_ONCE"))
                    throw std::runtime_error("injected index manifest completion sync failure");
                SyncDirectoryPath(table.dir_);
            } catch (const std::exception&) {
                *index_uncertain = true;
                maintenance.Dismiss();
                restore.Dismiss();
                store.reset();
                fence.mapped().reason = kFenceIndexManifest;
                FenceTable(table, previous, std::move(fence));
                throw WriteOutcomeUnknownError(*unknown, {table.shared_from_this(), &table.name_});
            }
        } else {
            if (store->durability_poisoned_.load(std::memory_order_acquire)) {
                // Memory still has the old schema. Keep the new manifest for
                // explicit recovery and stop serving this table in the meantime.
                maintenance.Dismiss();
                restore.Dismiss();
                FenceTable(table, previous, std::move(fence));
                throw;
            }
            // The manifest holds the change; only its directory sync failed.
            // Serve what the file says, then report the failure.
            write_failure = std::current_exception();
        }
    }
    if (index_ddl) CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_INDEX_TABLE_MANIFEST_AFTER_SYNC_ONCE");
    maintenance.Dismiss();
    restore.Dismiss();

    // The old store closes; if the new one cannot open, the table is fenced.
    // What it wrote without a sync goes to the new store, so a later
    // WALFLUSH still syncs it.
    ScopeExit retire([&] { FenceTable(table, previous, std::move(fence)); });
    std::shared_ptr<ChunkStore> reopened;
    try {
        store->HandOverUnsyncedOnClose(unsynced);
        store.reset();
        if (unsynced->durability_failed_on_close) {
            fence.mapped().reason = kFenceDurability;
            throw TableFencedError(FencedMessage(table.name_, kFenceDurability));
        }
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TABLESET_REOPEN_FAIL_ONCE")) {
            throw std::runtime_error("injected failure reopening a table");
        }
        reopened = OpenStore(table.name_, table.dir_, table.geometry().config(), 0U, options);
        reopened->AdoptUnsynced(*unsynced);
        // The feed gives the new columns this revision.
        if (replicated) (void)reopened->ApplyReplicatedProgress(*replicated);
        table.EndExclusive(std::move(reopened), options);
    } catch (const std::exception& e) {
        store.reset();
        if (index_ddl) {
            std::lock_guard lock(table.mutex_);
            table.indexes_ = std::move(committed_indexes);
        }
        LogMessage(
            LogLevel::kError,
            LogComponent::kStore,
            "table could not be reopened after its manifest changed; it is fenced until RECOVER TABLE or a restart",
            {{"table", table.name_}, {"error", e.what()}});
        if (committed_error) throw *committed_error;
        throw;
    }
    retire.Dismiss();
    if (write_failure != nullptr) {
        std::rethrow_exception(write_failure);
    }
}

void TableCatalog::WalBarrier() {
    if (config_.access_mode == AccessMode::kReadOnly) return;
    migration_health_->Check();
    std::vector<std::shared_ptr<Table>> tables;
    std::string fenced;
    {
        std::shared_lock lock(tables_mutex_);
        if (!fenced_.empty()) fenced = fenced_.begin()->first;
        for (const auto& [_, table] : tables_) {
            tables.push_back(table);
        }
    }
    if (tables.empty() && fenced.empty()) return;
    const auto pool = resources_->MaintenanceWorkers();
    std::vector<std::shared_ptr<MaintenanceTask>> barriers(tables.size());
    std::vector<std::exception_ptr> failures(tables.size());
    // One failing table must not leave the others unsynced.
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        const auto& table = tables[i];
        try {
            // Acquire on the caller, so workers never wait for an exclusive
            // catalog operation that is itself draining maintenance.
            auto lease = table->Acquire();
            if (!lease) {
                ThrowIfFenced(table->name());
                continue;
            }
            // `tables` keeps each table alive until every barrier ends. The
            // task holds only the lease and releases it within its turn, so a
            // dropped table is never destroyed on a maintenance worker.
            auto held = std::make_shared<std::optional<Table::Lease>>(std::move(lease));
            auto barrier = pool->MakeTask([held] {
                auto lease = std::move(**held);
                held->reset();
                lease.store().WalBarrier();
                return false;
            });
            barriers[i] = barrier;
            if (!pool->Notify(barrier)) throw std::runtime_error("maintenance pool stopped during WAL barrier");
        } catch (const std::exception&) {
            failures[i] = std::current_exception();
        }
    }
    for (std::size_t i = 0U; i < barriers.size(); ++i) {
        if (!barriers[i]) continue;
        auto failure = pool->Wait(barriers[i]);
        if (!failures[i]) failures[i] = failure;
    }
    // Clients must see an ambiguous outcome before deciding whether it is
    // safe to retry. Keep table order for failures of the same priority.
    std::exception_ptr definite_failure;
    for (std::size_t i = 0U; i < failures.size(); ++i) {
        if (!failures[i]) continue;
        try {
            std::rethrow_exception(failures[i]);
        } catch (const WriteOutcomeUnknownError& error) {
            throw WriteOutcomeUnknownError(error, {tables[i], &tables[i]->name()});
        } catch (const std::exception&) {
            if (!definite_failure) definite_failure = failures[i];
        }
    }
    if (definite_failure) std::rethrow_exception(definite_failure);
    if (!fenced.empty()) ThrowIfFenced(fenced);
    migration_health_->Check();
}

TableOptionsUpdate TableOptionsUpdate::From(const TableOptions& options) {
    return TableOptionsUpdate{
        .durability_mode = options.durability_mode,
        .checkpoint_update_interval = options.checkpoint_update_interval,
        .checkpoint_wal_bytes = options.checkpoint_wal_bytes,
        .wal_group_commit_updates = options.wal_group_commit_updates,
        .checkpoint_compression = options.checkpoint_compression,
        .var_max_chunk_bytes = options.var_max_chunk_bytes,
        .feed_buffer_bytes = options.feed_buffer_bytes,
        .slot_max_bytes = options.slot_max_bytes,
        .expire_column = options.expire_column,
        .expire_column_name = std::nullopt,
        .max_disk_bytes = options.max_disk_bytes.value_or(0U),
    };
}

TableOptions TableOptionsUpdate::ApplyTo(TableOptions options, const TableSchema* schema) const {
    if (expire_column) options.expire_column = *expire_column;
    if (expire_column_name && expire_column_name->empty()) {
        options.expire_column = 0U;
    } else if (expire_column_name) {
        if (schema == nullptr) throw std::invalid_argument("expire_column needs the table's columns");
        const auto at = std::find_if(schema->columns.begin(), schema->columns.end(),
            [&](const Column& column) { return column.name == *expire_column_name; });
        if (at == schema->columns.end()) throw std::invalid_argument("the table has no column " + *expire_column_name);
        options.expire_column = at->id;
        RequireValidExpireColumn(options, *schema);
    }
    options.durability_mode = durability_mode.value_or(options.durability_mode);
    options.checkpoint_update_interval =
        checkpoint_update_interval.value_or(options.checkpoint_update_interval);
    options.checkpoint_wal_bytes = checkpoint_wal_bytes.value_or(options.checkpoint_wal_bytes);
    options.wal_group_commit_updates =
        wal_group_commit_updates.value_or(options.wal_group_commit_updates);
    options.checkpoint_compression =
        checkpoint_compression.value_or(options.checkpoint_compression);
    options.var_max_chunk_bytes = var_max_chunk_bytes.value_or(options.var_max_chunk_bytes);
    if (feed_buffer_bytes) options.feed_buffer_bytes = feed_buffer_bytes;
    if (slot_max_bytes) options.slot_max_bytes = slot_max_bytes;
    if (max_disk_bytes) options.max_disk_bytes = *max_disk_bytes == 0U ? std::nullopt : max_disk_bytes;
    return options;
}

bool TableOptionsUpdate::empty() const noexcept {
    return !durability_mode && !checkpoint_update_interval && !checkpoint_wal_bytes &&
           !wal_group_commit_updates && !checkpoint_compression && !var_max_chunk_bytes &&
           !feed_buffer_bytes && !slot_max_bytes && !expire_column && !expire_column_name && !max_disk_bytes;
}

bool TableCatalog::EnableFeature(std::string_view name) {
    RequireWritable("ENABLE FEATURE");
    if (config_.allow_multiple_processes)
        throw std::invalid_argument("ENABLE FEATURE requires a single-process catalog");
    const auto* feature = FindFeature(name);
    if (!feature) throw FeatureAdmissionError("unknown_feature", std::string(name), "unknown feature name");
    if (feature->incompat == kFeatureQuorumFailover)
        throw FeatureAdmissionError("startup_required", std::string(name),
            "quorum_failover is activated by explicit replication bootstrap at startup");
    if (managed_writes_) return EnableReplicatedFeature(*feature);
    if (feature->incompat == kFeatureRangeParts)
        throw FeatureAdmissionError("feature_unavailable", std::string(name),
            "only a replication group keeps ranges of sharded tables");
    const bool shared_log = feature->incompat == kFeatureSharedDurabilityLog;
    auto metadata = LockFeatureMetadata();
    migration_health_->Check();
    auto directory = ReadDataDirManifest(config_.data_dir);
    if (!directory) throw std::runtime_error("data directory manifest disappeared");
    if (feature->incompat != kFeatureActivation && (directory->features.incompat & kFeatureActivation) == 0U)
        throw FeatureAdmissionError("feature_required", "feature_activation", "enable feature_activation before activating another feature");
    std::vector<std::shared_ptr<Table>> tables;
    {
        std::shared_lock lock(tables_mutex_);
        // A fenced table is out of the inventory until RecoverTable reopens it.
        if (const auto fenced = fenced_.begin(); fenced != fenced_.end())
            throw TableFencedError(FencedMessage(fenced->first, fenced->second.reason));
        for (const auto& [_, table] : tables_) tables.push_back(table);
    }
    std::vector<FeatureActivationTarget> targets;
    targets.reserve(tables.size());
    const auto eligible = [shared_log](const ChunkStore& store) {
        return !shared_log || (!store.follower() && store.durability_mode() == DurabilityMode::kFsyncWal);
    };
    bool already_enabled = shared_log || (directory->features.incompat & feature->incompat) != 0U;
    for (const auto& table : tables) {
        targets.push_back({table->name(), table->store_id()});
        const auto lease = table->Acquire();
        if (!lease) throw TableNotFoundError("table disappeared during feature activation");
        lease->store().ThrowIfDurabilityPoisoned();
        if (lease->store().SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
        if (feature->table_scoped && eligible(lease->store()))
            already_enabled = already_enabled && (lease->store().features().incompat & feature->incompat) != 0U;
    }
    ValidateFeatureInventory(config_.data_dir, directory->data_dir_id, targets);
    // A no-op never pauses an existing feed or maintenance worker.
    if (already_enabled) {
        if (feature->incompat == kFeatureCommitGroups)
            (void)CommitOwnerBootstrap::AdmitDirectory(config_.data_dir, config_.access_mode);
        return false;
    }
    // A running reader has the old feature mask. Keep out independent
    // readers until new readers can open with the published table manifest.
    std::unique_ptr<ProcessLock> serving;
    if (shared_log) serving = std::make_unique<ProcessLock>(config_.data_dir, ProcessLock::Mode::kServingManaged);
    struct Participant { std::shared_ptr<Table> table; TableOptions options; std::shared_ptr<ChunkStore> store; };
    std::vector<Participant> participants;
    participants.reserve(tables.size());
    // Never wait for table admission while holding operations_mutex_: an
    // already-admitted slot/DDL operation may need that mutex to finish.
    ScopeExit resume([&] {
        for (auto& participant : participants) {
            if (!migration_health_->failed.load(std::memory_order_acquire)) {
                try { participant.store->StartMaintenanceThread(); }
                catch (const std::exception& error) { participant.store->PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
            }
            participant.table->EndExclusive(std::move(participant.store), participant.options);
        }
    });
    for (const auto& table : tables) {
        const auto options = table->Info().options;
        auto store = table->BeginExclusive();
        if (!store) throw TableNotFoundError("table disappeared during feature activation");
        participants.push_back({table, options, std::move(store)});
        participants.back().store->ThrowIfDurabilityPoisoned();
        if (participants.back().store->SecondaryIndexRecoveryRequired())
            throw SecondaryIndexRecoveryRequiredError();
        participants.back().store->StopMaintenanceThread();
    }
    if (shared_log) {
        // Shared redo starts where the native WAL ends, so recovery needs that
        // prefix after a power loss. An earlier process can have left readable
        // frames, images or directories that nothing has synced since. The
        // first barrier after an open syncs the whole table.
        for (const auto& participant : participants) {
            auto& store = *participant.store;
            if (!eligible(store) || (store.features().incompat & feature->incompat) != 0U) continue;
            store.WalBarrier();
        }
    }
    std::lock_guard operations(operations_mutex_);
    std::unique_lock eviction(resources_->stores_mutex_);
    migration_health_->Check();
    FeatureActivationJournal journal{directory->data_dir_id, feature->incompat, {}};
    if (feature->incompat == kFeatureCommitGroups)
        journal.commit_owner = CommitOwnerScope{directory->data_dir_id, NewStoreId(), CommitOwnerRole::kCatalog};
    bool enabled = shared_log || (directory->features.incompat & feature->incompat) != 0U;
    for (const auto& participant : participants) {
        journal.tables.push_back({participant.table->name(), participant.table->store_id()});
        if (feature->table_scoped && eligible(*participant.store))
            enabled = enabled && (participant.store->features().incompat & feature->incompat) != 0U;
    }
    ValidateFeatureInventory(config_.data_dir, directory->data_dir_id, journal.tables);
    if (enabled) return false;
    bool published = false;
    try {
        if (feature->incompat == kFeatureActivation) {
            directory->features.incompat |= kFeatureActivation;
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_ACTIVATION_BEFORE_PUBLISH_ONCE");
            AtomicWrite(DataDirManifestPath(config_.data_dir), SerializeDataDirManifest(*directory), true, true, &published,
                "CHUNKDB_FAILPOINT_FEATURE_ACTIVATION_SYNC_FAIL_ONCE", true, EnterStatementDecision);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_ACTIVATION_AFTER_PUBLISH_ONCE");
        } else {
            // Persist the floor before the activation decision. A running
            // archiver begins certifying time only on the next startup.
            if (feature->incompat == kFeatureWalArchiveTime && config_.wal_archive.enabled())
                (void)PrepareWalArchiveTimeFloor(config_.data_dir, directory->data_dir_id, false);
            WriteFeatureActivationJournal(config_.data_dir, journal, &published, config_.shared_durability_segment_bytes);
            CompleteFeatureActivationJournal(config_.data_dir, journal, process_lock_.get(), config_.shared_durability_segment_bytes);
            if (feature->incompat == kFeatureCommitGroups) {
                commit_owner_context_ = CommitOwnerBootstrap::AdmitDirectory(config_.data_dir, config_.access_mode);
                for (auto& participant : participants) participant.store->commit_owner_context_ = commit_owner_context_;
            }
            if (feature->table_scoped) {
                for (auto& participant : participants) {
                    auto& store = *participant.store;
                    if (!eligible(store) || (store.features_.incompat & feature->incompat) != 0U) continue;
                    auto features = store.features_;
                    features.incompat |= feature->incompat;
                    if (shared_log) {
                        store.shared_durability_log_ = std::make_unique<SharedDurabilityLog>(
                            store.data_dir_, store.geometry_, store.store_id_, features, store.durability_poisoned_,
                            store.stats_wal_batch_syncs_, store.stats_wal_batch_synced_updates_, std::nullopt,
                            [store_ptr = &store] { store_ptr->RequestSharedLogReclamation(); },
                            store.wal_durability_timing_.get(), !participant.options.max_disk_bytes,
                            config_.shared_durability_segment_bytes);
                        // Native appends can cache a directory without syncing a
                        // previous WAL unlink. Require shared preparation on reuse.
                        {
                            std::lock_guard lock(store.wal_parent_cache_mutex_);
                            store.wal_parent_dir_cache_.clear();
                        }
                        store.feed_slots_->UseSharedDurability();
                    }
                    store.features_ = features;
                }
            }
            if (feature->incompat == kFeatureWriteTags)
                write_tags_enabled_.store(true, std::memory_order_release);
        }
    } catch (const std::exception& error) {
        if (!published) throw;
        migration_health_->feature_failed.store(true, std::memory_order_release);
        migration_health_->failed.store(true, std::memory_order_release);
        const auto fenced = std::make_exception_ptr(FeatureRecoveryRequiredError(
            "feature activation completion failed; restart the server to recover"));
        for (auto& participant : participants) participant.table->FailFeed(fenced);
        throw WriteOutcomeUnknownError("feature activation may be applied: " + std::string(error.what()),
            WriteOutcomeUnknownError::Stage::kFeatureActivation, /*restart_required=*/true);
    }
    return true;
}

CatalogFeatureStatus TableCatalog::FeatureStatus() {
    auto metadata = LockFeatureMetadata();
    migration_health_->Check();
    std::vector<std::shared_ptr<Table>> tables;
    CatalogFeatureStatus status;
    {
        std::shared_lock lock(tables_mutex_);
        for (const auto& [_, table] : tables_) tables.push_back(table);
        // Out of the inventory until RecoverTable: no store is open.
        for (const auto& [name, fenced] : fenced_)
            status.tables.push_back({.name = name, .features = std::nullopt, .fence = std::string(fenced.reason), .frontier_frozen = false});
    }
    for (const auto& table : tables) {
        CatalogTableStatus entry{.name = table->name(), .features = std::nullopt, .fence = std::nullopt, .frontier_frozen = false};
        try {
            const auto lease = table->Acquire();
            if (!lease) throw TableNotFoundError("table disappeared while reading feature status");
            entry.features = lease->store().features();
            entry.epoch = table->store_id();
            entry.follower = table->follower();
            entry.frontier_frozen = table->SlotFrontierFrozen(*lease);
        } catch (const FeedRecoveryRequiredError&) {
            // Its feed cleanup failed, which fences it without a lease.
            entry.fence = kFenceFeed;
        }
        if (!entry.fence) {
            if (const char* reason = table->FenceReason()) entry.fence = reason;
        }
        status.tables.push_back(std::move(entry));
    }
    std::sort(status.tables.begin(), status.tables.end(), [](const auto& a, const auto& b) { return a.name < b.name; });
    std::lock_guard operations(operations_mutex_);
    migration_health_->Check();
    const auto directory = ReadDataDirManifest(config_.data_dir);
    if (!directory) throw std::runtime_error("data directory manifest disappeared");
    status.directory = directory->features;
    status.activation_pending = ReadFeatureActivationJournal(config_.data_dir).has_value();
    return status;
}

std::optional<WalArchiveStatus> TableCatalog::ArchiveStatus() const {
    if (!archiver_) return std::nullopt;
    return archiver_->Status();
}

WalArchiveUsage TableCatalog::SampledWalArchiveUsage(const StoreId& epoch) const {
    return archiver_ ? archiver_->SampledUsage(epoch) : WalArchiveUsage{};
}

void TableCatalog::RunArchivePass() {
    if (!archiver_) throw std::invalid_argument("WAL archiving is off: set --archive-dir or --archive-command");
    archiver_->RunPass();
}

}  // namespace chunkdb
