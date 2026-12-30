#include "chunkdb/table_catalog.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdlib>
#include <limits>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "backup.hpp"
#include "backup_directory.hpp"
#include "checkpoint.hpp"
#include "chunk_coordinate_index.hpp"
#include "catalog_apply.hpp"
#include "commit_owner_bootstrap.hpp"
#include "commit_txn.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "durability_io.hpp"
#include "feature_flags.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slot_records.hpp"
#include "file_permissions.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_swap_guard.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace chunkdb {
namespace {

constexpr const char* kFenceRestore = "a failed restore could not remove it";
constexpr const char* kFencePromote = "the table could not reopen during promotion";

// Runs `fn` when the scope ends, unless dismissed. `fn` must not throw.
template <typename Fn>
class ScopeExit {
  public:
    explicit ScopeExit(Fn fn) : fn_(std::move(fn)) {}
    ScopeExit(const ScopeExit&) = delete;
    ScopeExit& operator=(const ScopeExit&) = delete;
    ~ScopeExit() {
        if (active_) fn_();
    }
    void Dismiss() noexcept { active_ = false; }

  private:
    Fn fn_;
    bool active_ = true;
};


std::string OperationName(const std::string& table) {
    return table + "." + StoreIdHex(NewStoreId()).substr(0, 16);
}

// The source store is closed. Only live data and metadata needed for the
// fork travel to the new epoch, just as in a backup cut.
std::vector<std::filesystem::path> CopyPromotionFiles(const std::filesystem::path& source,
    const std::filesystem::path& staging, const Geometry& geometry, std::stop_token cancelled) {
    std::vector<std::filesystem::path> files;
    const auto copy = [&](const std::filesystem::path& relative) {
        const auto path = source / relative;
        if (!std::filesystem::is_regular_file(std::filesystem::symlink_status(path)))
            throw std::runtime_error("unsafe promotion source: " + path.string());
        (void)CopyBackupFile(path, staging, relative, std::filesystem::file_size(path), cancelled);
        files.push_back(relative);
    };
    for (const auto file : {std::string_view("table.manifest"), std::string_view(".chunkdb.initialized"),
             std::string_view("chunkdb.version"), std::string_view("chunkdb.snapshot"), kChunkIndexFileName})
        copy(std::filesystem::path(file));
    for (const auto& large : backup_detail::OpenDirectory(source, true)) {
        const auto name = large.path().filename();
        const auto spelling = name.string();
        if (!spelling.starts_with("L_")) continue;
        const auto status = large.symlink_status();
        if (!IsLargeChunkStorageEntry(spelling, std::filesystem::is_regular_file(status))) continue;
        LargeChunkCoord lc;
        if (!std::filesystem::is_directory(status) ||
            !ParseLargeChunkName(spelling, geometry.dims(), &lc) ||
            name != LargeChunkDirectory({}, lc, geometry.dims()))
            throw std::runtime_error("unsafe promotion source: " + large.path().string());
        for (const auto& item : backup_detail::OpenDirectory(large.path(), true)) {
            CheckStatementCancellation();
            const auto file = item.path().filename();
            // Replay derives present-block counts from the copied images and WALs.
            if (file == kChunkIndexFileName || file.extension() == ".chk" || file.extension() == ".wal")
                copy(name / file);
        }
    }
    return files;
}

// Logs the start, each tenth of the bytes and the end of a table copy.
class RestoreProgressLog {
  public:
    explicit RestoreProgressLog(const TableRestoreRequest& request) : request_(request) {}
    void operator()(std::uint64_t files, std::uint64_t bytes, std::uint64_t total_files, std::uint64_t total_bytes) {
        if (request_.progress) request_.progress(files, bytes, total_files, total_bytes);
        const std::uint64_t tenth = bytes / std::max<std::uint64_t>(1U, total_bytes / 10U);
        if (files != total_files && tenth <= logged_tenth_) return;
        logged_tenth_ = tenth;
        LogMessage(LogLevel::kInfo, LogComponent::kStore, "table restore copied",
            {{"table", request_.name}, {"files", std::to_string(files) + "/" + std::to_string(total_files)},
             {"bytes", std::to_string(bytes) + "/" + std::to_string(total_bytes)}});
    }

  private:
    const TableRestoreRequest& request_;
    std::uint64_t logged_tenth_ = 0U;
};

}  // namespace

TableRestoreResult TableCatalog::RestoreTable(const TableRestoreRequest& request) {
    RequireWritable("RESTORE TABLE");
    RequireNewTableName(request.name);
    const auto require_name = [&] {
        migration_health_->Check();
        ThrowIfFenced(request.name);
        if (Find(request.name) != nullptr) throw TableExistsError("table '" + request.name + "' already exists");
        RequireUnshardedName(request.name);
    };
    // Build the table under a private name, as Create does: a crash leaves
    // the staging directory, which the next writer start removes. While the
    // restore runs, RECOVER TABLE of the name leaves it alone.
    const auto operation = OperationName(request.name);
    {
        std::lock_guard operations(operations_mutex_);
        require_name();
        if (!active_staging_.insert(operation).second)
            throw std::runtime_error("restore stage already registered");
    }
    // Runs last, after the operations lock taken below is released.
    ScopeExit registration([&] {
        std::lock_guard operations(operations_mutex_);
        active_staging_.erase(operation);
    });
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "table restore started",
        {{"table", request.name}, {"backup", request.backup.string()}, {"backed_up_table", request.table}});

    EnsureDirectoryPathExists(StagingDir(), /*durable_sync=*/true);
    const auto staging = StagingDir() / operation;
    if (!CreateOwnerOnlyDirectory(staging)) throw std::runtime_error("table staging directory already exists");
    const auto target = TablesDir() / request.name;
    TableRestoreResult result;
    result.name = request.name;
    StoreManifest manifest;
    std::shared_lock<BackupMaintenanceGate> topology;
    std::shared_lock<BackupMaintenanceGate> metadata;
    std::unique_lock operations(operations_mutex_, std::defer_lock);
    TableOptions options;
    FenceNode undo_fence;
    ServedNode entry;
    try {
        RestoreProgressLog progress(request);
        const auto copy = [&] {
            try {
                return CopyBackupTable(request.backup, request.table, staging, request.cancelled, std::ref(progress));
            } catch (const std::system_error&) {
                throw;
            } catch (const StatementStoppedError&) {
                throw;
            } catch (const std::runtime_error& error) {
                if (request.cancelled.stop_requested()) throw;
                // Everything else the copy refuses is wrong in the backup.
                throw InvalidBackupError(error.what());
            }
        }();
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_TABLE_AFTER_COPY_ONCE");
        const auto copied = ReadStoreManifest(staging);
        if (!copied) throw std::runtime_error("restored table manifest is missing");
        manifest = *copied;
        if (manifest.part)
            throw TableArgumentError("part_of_table", "'" + request.table + "' is a part of a sharded table and cannot be restored alone");
        if ((manifest.features.incompat & kFeatureTableLineage) == 0U)
            throw FeatureAdmissionError("feature_disabled", "table_lineage",
                "restore requires table_lineage on the backed-up table; enable it on the source and create another backup");
        // Copying can call back into this catalog. Enter topology admission
        // only after the last callback and before any other admission gate.
        topology = LockTopologyShared(request.cancelled);
        // Keep the destination owner stable from the staged rewrite through publication.
        if (!feature_metadata_gate_.lock_shared(request.cancelled)) throw std::runtime_error("backup cancelled");
        metadata = std::shared_lock(feature_metadata_gate_, std::adopt_lock);
        const auto directory_manifest = ReadDataDirManifest(config_.data_dir);
        if (!directory_manifest) throw std::runtime_error("data directory manifest disappeared");
        if (!manifest.indexes.empty()) {
            if (config_.allow_multiple_processes)
                throw std::invalid_argument("secondary indexes require a single writer");
            RequireFeature(directory_manifest->features, *FindFeature("secondary_indexes"));
        }
        // commit_groups follows the directory's owner: the rebind sets or clears it.
        auto served = TableScopedFeatures(directory_manifest->features);
        served.incompat &= ~kFeatureCommitGroups;
        auto restored = TableScopedFeatures(manifest.features);
        restored.incompat &= ~kFeatureCommitGroups;
        if ((restored.incompat & kFeatureSharedDurabilityLog) != 0U && config_.allow_multiple_processes)
            throw std::invalid_argument("shared_durability_log restore requires a single-process catalog");
        // Shared durability belongs to the restored table, not its new
        // catalog. Preserve its materialized cut when rebinding the epoch.
        restored.incompat &= ~kFeatureSharedDurabilityLog;
        const auto add_write_tags = (served.incompat & ~restored.incompat & kFeatureWriteTags) != 0U;
        const auto rebound_incompat = restored.incompat | (add_write_tags ? kFeatureWriteTags : 0U);
        if (rebound_incompat != served.incompat)
            throw std::invalid_argument("the backed-up table has features " + DescribeFeatures(TableScopedFeatures(manifest.features)) +
                " but this data directory gives its tables " + DescribeFeatures(served));
        options = DecodeTableOptions(manifest.options);
        RequireValidTableOptions(options);
        RequireRecoverableOptions(request.name, manifest);
        result.parent_epoch = copy.cut.epoch;
        result.fork_revision = copy.cut.revision;
        auto files = copy.files;
        bool discarded_chunks = copy.skipped_chunks;
        if (request.area) {
            auto selected = SelectRestoredArea(staging, copy.cut, copy.files, *request.area, request.allow_split, request.cancelled);
            files = std::move(selected.files);
            result.chunks = selected.chunks;
            result.split_revisions = std::move(selected.split_revisions);
            discarded_chunks = discarded_chunks || selected.discarded_chunks;
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_TABLE_AFTER_AREA_ONCE");
        }
        result.files = files.size();
        result.bytes = copy.bytes;
        const auto owner = commit_owner_context_ ? std::optional(commit_owner_context_->scope()) : std::nullopt;
        if (owner != directory_manifest->commit_owner) throw std::runtime_error("destination commit owner scope changed");
        // A backup cut holds whole transactions, so only leaving out another
        // table of the backup splits one.
        const std::set<StoreId> others(copy.other_epochs.begin(), copy.other_epochs.end());
        std::set<std::uint64_t> split;
        result.epoch = RebindRestoredTable(staging, copy.cut, files, owner, request.cancelled, add_write_tags, discarded_chunks,
            [&](const CommitTxn& txn) {
                if (std::any_of(txn.tables.begin(), txn.tables.end(), [&](const auto& table) { return others.contains(table.epoch); }))
                    split.insert(txn.id);
            });
        result.split_transactions.assign(split.begin(), split.end());
        if (!result.split_transactions.empty() && !request.allow_split) {
            std::string listed;
            for (std::size_t i = 0; i < result.split_transactions.size() && i < 10U; ++i)
                listed += (i == 0U ? "" : ", ") + std::to_string(result.split_transactions[i]);
            if (result.split_transactions.size() > 10U) listed += ", ...";
            throw TableArgumentError("split_transactions", "restoring only table '" + request.table + "' splits " +
                std::to_string(result.split_transactions.size()) + " transactions that also changed other tables of the backup (txn " +
                listed + "); restore the whole backup, or give --allow-split or ALLOW SPLIT to restore this part anyway");
        }
        manifest.store_id = result.epoch;
        manifest.commit_owner = owner;
        if (owner) manifest.features.incompat |= kFeatureCommitGroups;
        else manifest.features.incompat &= ~kFeatureCommitGroups;
        if (add_write_tags) manifest.features.incompat |= kFeatureWriteTags;
        manifest.lineage = TableLineage{result.parent_epoch, result.fork_revision, discarded_chunks};
        manifest.follower.reset();
        std::ostringstream findings;
        if (VerifyTableDirectory(staging, findings).errors != 0U)
            throw std::runtime_error("restored table failed verification: " + findings.str());
        SyncBackupTree(staging, request.cancelled);
        if (request.cancelled.stop_requested()) throw std::runtime_error("backup cancelled");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_TABLE_BEFORE_PUBLISH_ONCE");
        operations.lock();
        require_name();
        RequireUnusedEpoch(result.epoch);
        undo_fence = PrepareFence(nullptr, request.name, kFenceRestore, result.epoch);
        undo_fence.mapped().topology_unresolved = true;
        entry = PrepareServed(request.name);
        // The copied chunks keep their versions, which may equal versions a
        // table dropped or renamed away under this name gave: they report the
        // name floor, recorded in the copy under the catalog's table
        // operations, which keep the version floor where it is. The copy is
        // still private, and any store that serves it opens from its manifest.
        RecordNameFloor(staging, version_floor_);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_TABLE_AFTER_NAME_FLOOR_ONCE");
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RESTORE_TABLE_PUBLISH_FAIL_ONCE"))
            throw std::runtime_error("injected failure before publishing a restored table");
        // A stop accepted until here leaves nothing restored; after it the
        // statement reports its real outcome.
        EnterStatementDecision();
        const auto moved = MoveDirectoryNoReplace(staging, target);
        if (moved == std::errc::file_exists)
            throw TableExistsError("cannot restore table '" + request.name + "': " + target.string() +
                " exists but is not a table this server opened");
        if (moved) throw std::runtime_error("cannot publish table " + target.string() + ": " + moved.message());
    } catch (const std::exception& error) {
        std::error_code cleanup_ec;
        std::filesystem::remove_all(staging, cleanup_ec);
        const auto* io = dynamic_cast<const std::system_error*>(&error);
        const auto level = io && io->code() == std::errc::no_space_on_device ? LogLevel::kError : LogLevel::kWarn;
        LogMessage(level, LogComponent::kStore, "table restore failed; nothing was published",
            {{"table", request.name}, {"error", error.what()}});
        if (request.cancelled.stop_requested()) throw std::runtime_error("RESTORE TABLE cancelled; nothing was restored");
        throw;
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RESTORE_TABLE_AFTER_PUBLISH_ONCE");

    // From here the table is in tables/. If it cannot be made durable or
    // opened, take it back out, as Create does, so the name is not left with
    // a table this server does not serve.
    std::shared_ptr<ChunkStore> store;
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RESTORE_TABLE_OPEN_FAIL_ONCE"))
            throw std::runtime_error("injected failure opening a restored table");
        SyncDirectoryPath(TablesDir());
        SyncDirectoryPath(StagingDir());
        store = OpenStore(request.name, target, manifest.geometry, 0U, options);
        Geometry geometry = store->geometry();
        entry.mapped() = std::shared_ptr<Table>(new Table(request.name, target, result.epoch, std::move(geometry), options,
            std::move(store), config_.feed_buffer_bytes, migration_health_, config_.feed_linger));
    } catch (const std::exception& e) {
        store.reset();
        try {
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RESTORE_TABLE_UNDO_FAIL_ONCE"))
                throw std::runtime_error("injected failure removing a restored table");
            MoveToDropped(target, request.name);
        } catch (const std::exception& undo_error) {
            {
                std::unique_lock lock(tables_mutex_);
                fenced_.insert(std::move(undo_fence));
            }
            LogMessage(LogLevel::kError, LogComponent::kStore,
                "restored table could not be removed again; it is fenced until RECOVER TABLE or a restart opens it",
                {{"table", request.name}, {"error", undo_error.what()}});
        }
        LogMessage(LogLevel::kError, LogComponent::kStore, "restored table could not be made durable or opened",
            {{"table", request.name}, {"error", e.what()}});
        throw;
    }
    {
        std::unique_lock lock(tables_mutex_);
        tables_.insert(std::move(entry));
    }
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "table restored",
        {{"table", request.name}, {"store_id", StoreIdHex(result.epoch)}, {"parent_epoch", StoreIdHex(result.parent_epoch)},
         {"fork_revision", std::to_string(result.fork_revision)}, {"files", std::to_string(result.files)},
         {"bytes", std::to_string(result.bytes)}});
    return result;
}

TablePromotionResult TableCatalog::PromoteTable(std::string_view name, std::stop_token cancelled) {
    return PromoteTable(name, cancelled, {});
}

TablePromotionResult TableCatalog::PromoteTable(std::string_view name, std::stop_token cancelled,
    const std::function<void(const TablePromotionResult&)>& before_publish) {
    RequireWritable("PROMOTE TABLE");
    auto topology = LockTopologyShared(cancelled);
    RequireValidTableName(name);
    if (!process_lock_) throw std::invalid_argument("PROMOTE TABLE requires the exclusive writer lock");
    if (!feature_metadata_gate_.lock_shared(cancelled)) throw std::runtime_error("PROMOTE TABLE cancelled");
    std::shared_lock feature_metadata(feature_metadata_gate_, std::adopt_lock);
    if (!backup_metadata_gate_.lock_shared(cancelled)) throw std::runtime_error("PROMOTE TABLE cancelled");
    std::shared_lock backup_metadata(backup_metadata_gate_, std::adopt_lock);
    const auto table = Require(name);
    std::lock_guard ddl(table->ddl_mutex_);
    const auto options = table->Info().options;
    auto store = table->BeginExclusive(/*closing=*/false, cancelled);
    if (!store) {
        if (cancelled.stop_requested()) throw std::runtime_error("PROMOTE TABLE cancelled");
        throw TableNotFoundError("table '" + table->name_ + "' does not exist");
    }
    ScopeExit serving([&] { table->EndExclusive(std::move(store), options); });
    const auto require_name = [&] {
        migration_health_->Check();
        if (Find(name) != table) throw TableNotFoundError("table '" + table->name_ + "' does not exist");
    };
    if (!store->follower()) throw TableArgumentError("not_follower", "table '" + table->name_ + "' is already a primary");
    if (const char* reason = Table::StoreFenceReason(*store))
        throw TableFencedError("table '" + table->name_ + "' is fenced: " + reason + "; run RECOVER TABLE " + table->name_);
    if (store->coordinate_index_->failed())
        throw TableFencedError("table '" + table->name_ + "' has a failed coordinate index");
    RequireFeature(store->features(), *FindFeature("table_lineage"));
    RequireDiskRoom(table.get());
    try {
        store->WalBarrier();
    } catch (const WriteOutcomeUnknownError& error) {
        throw WriteOutcomeUnknownError(error, {table, &table->name_});
    }
    const auto cut = *store->CompletedRevision();
    auto manifest = ReadOpenableManifest(table->dir_);
    if (cut == std::numeric_limits<std::uint64_t>::max()) throw std::overflow_error("promotion fork has no successor");
    const auto staging_id = NewStoreId();
    const auto leaf = PromotionStageName(name, staging_id);
    const auto parked_leaf = leaf + ".old";
    const auto inventory_leaf = leaf + ".inventory";
    const auto staging = StagingDir() / leaf;
    const auto parked = StagingDir() / parked_leaf;
    const auto inventory = StagingDir() / inventory_leaf;
    const BackupTableCut parent{table->name_, table->store_id_, cut};
    auto fence = PrepareFence(table, table->name_, kFencePromote);
    const WriteOutcomeUnknownError unknown(
        WriteOutcomeUnknownError("table promotion requires recovery", WriteOutcomeUnknownError::Stage::kTablePromotion),
        {table, &table->name_});
    const auto unsynced = std::make_shared<ChunkStore::UnsyncedArtifacts>();
    if (cancelled.stop_requested()) throw std::runtime_error("PROMOTE TABLE cancelled");
    bool registered = false;
    bool created = false;
    bool promoted = false;
    bool recovery_required = false;
    std::optional<StoreId> reserved_epoch;
    std::unique_lock operations(operations_mutex_, std::defer_lock);
    ScopeExit cleanup([&] {
        if (!registered) return;
        if (!recovery_required && created) {
            if (operations.owns_lock()) operations.unlock();
            std::error_code error;
            std::filesystem::remove_all(promoted ? parked : staging, error);
            std::filesystem::remove(inventory, error);
        }
        // Keep the names registered until garbage deletion finishes. On a
        // fence the guard owns both names, so RECOVER TABLE can reclaim them.
        const ScopedStatementControl detached(nullptr);
        if (!operations.owns_lock()) operations.lock();
        active_staging_.erase(leaf);
        active_staging_.erase(parked_leaf);
        active_staging_.erase(inventory_leaf);
        if (reserved_epoch) opening_promotion_epochs_.erase(*reserved_epoch);
    });
    operations.lock();
    require_name();
    RequireNoPendingTableSwap(config_.data_dir);
    if (active_staging_.contains(leaf) || active_staging_.contains(parked_leaf) || active_staging_.contains(inventory_leaf))
        throw std::runtime_error("promotion stage already registered");
    registered = true;
    active_staging_.insert(leaf);
    active_staging_.insert(parked_leaf);
    active_staging_.insert(inventory_leaf);
    operations.unlock();

    EnsureDirectoryPathExists(StagingDir(), /*durable_sync=*/true);
    if (!CreateOwnerOnlyDirectory(staging)) throw std::runtime_error("promotion staging directory already exists");
    created = true;

    serving.Dismiss();
    store->HandOverUnsyncedOnClose(unsynced);
    store.reset();
    ScopeExit retire([&] {
        const ScopedStatementControl detached(nullptr);
        if (!operations.owns_lock()) operations.lock();
        FenceTable(*table, options, std::move(fence));
    });
    if (unsynced->durability_failed_on_close)
        throw TableFencedError("table durability failed while closing for promotion; run RECOVER TABLE " + table->name_);

    TablePromotionResult result{.epoch = {}, .parent_epoch = parent.epoch, .fork_revision = cut};
    const auto reopen = [&](const GeometryConfig& geometry) {
        const auto floor = version_floor_;  // Captured under catalog admission.
        operations.unlock();
        return OpenStore(table->name_, table->dir_, geometry, 0U, options, {}, floor);
    };
    try {
        if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
            hook->Run(MigrationTestHook::Point::kBeforePromotionCopy, table->name_);
        const auto files = CopyPromotionFiles(table->dir_, staging, table->geometry(), cancelled);
        result.epoch = RebindRestoredTable(staging, parent, files, manifest.commit_owner, cancelled);
        manifest = ReadOpenableManifest(staging);
        std::ostringstream findings;
        if (VerifyTableDirectory(staging, findings).errors != 0U)
            throw std::runtime_error("promotion copy failed verification: " + findings.str());
        SyncBackupTree(staging, cancelled);
        auto seal = WritePromotionInventory(staging, inventory, cancelled);
        if (before_publish) before_publish(result);
        operations.lock();
        require_name();
        RequireNoPendingTableSwap(config_.data_dir);
        RequireUnusedEpoch(result.epoch);
        // Other names may have raised the directory floor while we copied.
        // Only the small final manifest update needs catalog admission.
        manifest.name_floor = std::max({version_floor_, manifest.name_floor, cut + 1U});
        ChunkStore::RequireWritableNameFloor(manifest.name_floor);
        const auto manifest_bytes = SerializeStoreManifest(manifest);
        seal.manifest_size = manifest_bytes.size();
        seal.manifest_digest = crypto::Sha256Of(manifest_bytes);
        AtomicWrite(StoreManifestPath(staging), manifest_bytes, true, true);
        if (cancelled.stop_requested()) throw std::runtime_error("PROMOTE TABLE cancelled");
        opening_promotion_epochs_.insert(result.epoch);
        reserved_epoch = result.epoch;
        fence.mapped().pending_epoch = result.epoch;
        PublishTablePromotion(config_.data_dir, table->name_, parent.epoch, result.epoch, staging_id, seal, recovery_required);
        promoted = true;
    } catch (const std::exception&) {
        if (recovery_required) {
            fence.mapped().reason = kFenceSwapPending;
            fence.mapped().topology_unresolved = true;
            throw unknown;
        }
        fence.mapped().pending_epoch.reset();
        // An unpublished copy leaves the follower and its live progress in
        // service, including when the caller cancelled the copy.
        const ScopedStatementControl detached(nullptr);
        if (!operations.owns_lock()) operations.lock();
        require_name();
        auto reopened = reopen(table->geometry().config());
        reopened->AdoptUnsynced(*unsynced);
        (void)reopened->ApplyReplicatedProgress(cut);
        operations.lock();
        require_name();
        table->EndExclusive(std::move(reopened), options);
        retire.Dismiss();
        throw;
    }

    fence.mapped().epoch = result.epoch;
    fence.mapped().pending_epoch.reset();
    std::shared_ptr<Table> replacement;
    try {
        auto primary = reopen(manifest.geometry);
        operations.lock();
        require_name();
        if (version_floor_ > manifest.name_floor) {
            ChunkStore::RequireWritableNameFloor(version_floor_);
            manifest.name_floor = version_floor_;
            AtomicWrite(StoreManifestPath(table->dir_), SerializeStoreManifest(manifest), true, true);
            primary->name_floor_ = manifest.name_floor;
            const auto was_at_opening = primary->version_clock_.load(std::memory_order_relaxed) == primary->first_version_clock_;
            primary->RaiseVersionClockAbove(manifest.name_floor);
            primary->ThrowIfDurabilityPoisoned();
            if (was_at_opening) primary->first_version_clock_ = primary->version_clock_.load(std::memory_order_relaxed);
        }
        replacement.reset(new Table(table->name_, table->dir_, result.epoch, primary->geometry(), options,
            primary, config_.feed_buffer_bytes, migration_health_, config_.feed_linger));
    } catch (const std::exception&) {
        // Publication and the role change are durable even if opening failed.
        throw unknown;
    }
    {
        std::unique_lock lock(tables_mutex_);
        tables_.find(name)->second = std::move(replacement);
    }
    retire.Dismiss();
    table->watch_end_cause_.store(FeedEndCause::kPromoted, std::memory_order_release);
    table->EndExclusive(nullptr, options);
    return result;
}

}  // namespace chunkdb

namespace chunkdb {
namespace {

constexpr const char* kFenceSwapUnknown = "a failed swap could not make its exchange durable";
constexpr const char* kFenceSwapReopen = "a swap could not open it under its new name";
constexpr const char* kFenceSwapRefusedReopen = "a refused swap could not reopen it";
constexpr const char* kFenceNameFloorUnknown = "a name floor replacement could not be made durable";

// `path` below `from`, moved below `to`; any other path unchanged.
std::string MovedPath(const std::string& path, const std::string& from, const std::string& to) {
    if (path.rfind(from, 0U) != 0U) return path;
    if (path.size() != from.size() && path[from.size()] != '/' &&
        path[from.size()] != static_cast<char>(std::filesystem::path::preferred_separator))
        return path;
    return to + path.substr(from.size());
}

// Marks every slot recorded in `dir` so that its next watch starts with
// resync, durably. Returns the records it replaced, if it replaced any.
std::optional<FeedSlotRecords> RequireSlotResync(const std::filesystem::path& dir, const StoreId& epoch, std::uint8_t dims) {
    auto records = ReadFeedSlotRecords(dir, epoch, dims);
    if (!records) return std::nullopt;
    auto marked = *records;
    bool changed = false;
    for (auto& slot : marked.slots) changed = MarkFeedSlotRecordResync(slot) || changed;
    if (!changed) return std::nullopt;
    WriteFeedSlotRecords(dir, marked);
    return records;
}

}  // namespace

void TableCatalog::SwapTables(std::string_view first, std::string_view second, std::stop_token cancelled) {
    auto topology = LockTopologyShared(cancelled);
    SwapAdmitted(first, second, cancelled, std::nullopt);
}

void TableCatalog::SwapAdmitted(std::string_view first, std::string_view second, std::stop_token cancelled,
    std::optional<std::pair<StoreId, StoreId>> follower_epochs, const ChangeEntry* replicated) {
    RequireWritable("SWAP TABLES");
    RequireValidTableName(first);
    RequireValidTableName(second);
    if (first == second) throw std::invalid_argument("SWAP TABLES needs two different tables");
#ifdef _WIN32
    if (config_.allow_multiple_processes)
        throw std::invalid_argument("SWAP TABLES on Windows requires the exclusive writer lock");
#endif
    // As RecoverTable: feature activation and backup metadata capture and
    // pinning exclude a swap, so a backup copies both names before or after.
    if (!feature_metadata_gate_.lock_shared(cancelled)) throw std::runtime_error("SWAP TABLES cancelled");
    std::shared_lock feature_metadata(feature_metadata_gate_, std::adopt_lock);
    if (!backup_metadata_gate_.lock_shared(cancelled)) throw std::runtime_error("SWAP TABLES cancelled");
    std::shared_lock backup_metadata(backup_metadata_gate_, std::adopt_lock);
    // Name order, so two swaps of overlapping tables admit in the same order.
    const std::array<std::string, 2U> names{std::string(std::min(first, second)), std::string(std::max(first, second))};
    const std::array<std::shared_ptr<Table>, 2U> tables{Require(names[0]), Require(names[1])};
    std::unique_lock ddl_first(tables[0]->ddl_mutex_);
    std::unique_lock ddl_second(tables[1]->ddl_mutex_);
    if (follower_epochs) {
        if (first != names[0]) std::swap(follower_epochs->first, follower_epochs->second);
        RequireCatalogFollower(*tables[0], follower_epochs->first);
        RequireCatalogFollower(*tables[1], follower_epochs->second);
    }
    for (const auto& table : tables) StopIndexBuild(*table);
    const std::array<TableOptions, 2U> options{tables[0]->Info().options, tables[1]->Info().options};
    std::array<std::shared_ptr<ChunkStore>, 2U> stores;
    ScopeExit serving([&] {
        for (std::size_t i = 0; i < stores.size(); ++i)
            if (stores[i]) tables[i]->EndExclusive(std::move(stores[i]), options[i]);
    });
    auto closed = Table::BeginExclusiveAll(tables, cancelled);
    if (closed.empty()) throw std::runtime_error("SWAP TABLES cancelled");
    std::ranges::move(closed, stores.begin());
    std::lock_guard operations(operations_mutex_);
    migration_health_->Check();
    for (std::size_t i = 0; i < stores.size(); ++i) {
        if (Find(names[i]) != tables[i]) throw TableNotFoundError("table '" + names[i] + "' does not exist");
        if (const char* reason = Table::StoreFenceReason(*stores[i]))
            throw TableFencedError("table '" + names[i] + "' is fenced: " + reason + "; run RECOVER TABLE " + names[i]);
    }
    RequireNoPendingTableSwap(config_.data_dir);
    // The decision of a group calls every earlier write durable, so no
    // checkpoint may leave a file without a sync after the barrier.
    ScopeExit maintenance([&] {
        for (const auto& store : stores) {
            try { store->StartMaintenanceThread(); }
            catch (const std::exception& error) { store->PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
        }
    });
    if (managed_writes_)
        for (const auto& store : stores) store->StopMaintenanceThread();
    // Everything acknowledged becomes durable under the old names first.
    // A failed barrier stops the swap before it publishes a name floor.
    for (std::size_t i = 0U; i < stores.size(); ++i) {
        try {
            stores[i]->MakeAppliedDurable();
            // As in RenameAdmitted.
            if (managed_writes_) stores[i]->PersistManagedPosition();
        } catch (const WriteOutcomeUnknownError& error) {
            throw WriteOutcomeUnknownError(error, {tables[i], &tables[i]->name()});
        }
    }
    // An ordinary table must not accept tokens from either old table: the
    // version floor rises above both clocks durably before the exchange.
    // The ceilings of two members differ, so all of them take the leader's.
    const auto floor = replicated ? replicated->version_floor : std::max({version_floor_, std::uint64_t{1U},
        stores[0]->VersionClockCeilingForNameMove(), stores[1]->VersionClockCeilingForNameMove()});
    if (!stores[0]->follower() || !stores[1]->follower()) ChunkStore::RequireWritableNameFloor(floor);
    RaiseVersionFloor(floor);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_VERSION_FLOOR_ONCE");
    const std::array<std::filesystem::path, 2U> dirs{tables[0]->dir_, tables[1]->dir_};
    // Made now, so that fencing does not allocate.
    std::array<FenceNode, 2U> fences{PrepareFence(tables[0], names[0], kFenceSwapUnknown),
        PrepareFence(tables[1], names[1], kFenceSwapUnknown)};
    std::array<std::shared_ptr<ChunkStore::UnsyncedArtifacts>, 2U> unsynced{
        std::make_shared<ChunkStore::UnsyncedArtifacts>(), std::make_shared<ChunkStore::UnsyncedArtifacts>()};
    // Unsynced paths are spelled below each store's own directory.
    const std::array<std::string, 2U> store_dirs{stores[0]->data_dir().string(), stores[1]->data_dir().string()};
    // Carry the fork across the exchange only when this instance proves it
    // issued no revision after the fork. The persisted ceiling alone cannot
    // distinguish a clock jump at open from a reservation used for writes.
    std::array<std::uint64_t, 2U> fork_starts{};
    for (std::size_t i = 0; i < stores.size(); ++i) {
        const auto& store = *stores[i];
        const auto start = store.FeedStartClock(store.version_clock_.load(std::memory_order_seq_cst));
        if (store.lineage_ && store.lineage_->fork_revision == start - 1U) fork_starts[i] = start;
    }
    if (managed_writes_) {
        // Grants stay with the names.
        ChangeEntry decision;
        decision.version_floor = floor;
        for (std::size_t i = 0U; i < tables.size(); ++i)
            decision.names.push_back({.epoch = tables[i]->store_id(), .old_name = names[i], .new_name = names[1U - i]});
        if (decision.names[1].epoch < decision.names[0].epoch) std::swap(decision.names[0], decision.names[1]);
        (void)ReplicationWrites::DecideDefinition({}, std::move(decision));
    }
    // Accept a stop before changing either table manifest. Once closed, any
    // table served again reads its floor from disk even if the exchange fails.
    EnterStatementDecision();
    std::array<std::atomic<bool>, 2U> sync_failed{};
    std::array<DurabilitySyncState, 2U> sync_states{
        DurabilitySyncState(sync_failed[0]), DurabilitySyncState(sync_failed[1])};
    maintenance.Dismiss();
    serving.Dismiss();
    for (std::size_t i = 0; i < stores.size(); ++i) {
        stores[i]->HandOverUnsyncedOnClose(unsynced[i]);
        stores[i].reset();
    }
    // Opens directory `dir` as table `name` with what store `from` still owed.
    const auto open = [&](std::size_t name, std::size_t from) {
        const auto manifest = ReadOpenableManifest(dirs[name]);
        const auto table_options = DecodeTableOptions(manifest.options);
        auto store = OpenStore(names[name], dirs[name], manifest.geometry, 0U, table_options);
        if (fork_starts[from] != 0U) store->opened_clock_ = fork_starts[from];
        ChunkStore::UnsyncedArtifacts moved;
        moved.overflow = unsynced[from]->overflow;
        const auto& old_dir = store_dirs[from];
        const auto new_dir = store->data_dir().string();
        for (const auto& path : unsynced[from]->files) moved.files.insert(MovedPath(path, old_dir, new_dir));
        for (const auto& path : unsynced[from]->dirs) moved.dirs.insert(MovedPath(path, old_dir, new_dir));
        for (const auto& path : unsynced[from]->swept_dirs) moved.swept_dirs.insert(MovedPath(path, old_dir, new_dir));
        store->AdoptUnsynced(moved);
        const StoreId store_id = store->store_id();
        Geometry geometry = store->geometry();
        return std::shared_ptr<Table>(new Table(names[name], dirs[name], store_id, std::move(geometry), table_options,
            std::move(store), config_.feed_buffer_bytes, migration_health_, config_.feed_linger));
    };
    // After the exchange each slot is reached by another name, so its
    // consumer must resync. The marks are durable before the exchange, so no
    // crash loses them; a crash before it leaves only an extra resync.
    std::array<std::optional<FeedSlotRecords>, 2U> slot_records;
    std::array<bool, 2U> uncertain_floor{};
    std::error_code exchanged;
    std::exception_ptr failure;
    bool swap_recovery_required = false;
    try {
        for (const auto& pending : unsynced)
            if (pending->durability_failed_on_close)
                throw std::runtime_error("table durability failed during SWAP TABLES; run RECOVER TABLE or restart");
        for (std::size_t i = 0; i < dirs.size(); ++i) {
            const ScopedDurabilitySync sync_scope(&sync_states[i]);
            RecordNameFloor(dirs[i], floor, &uncertain_floor[i]);
            if (i == 0U) CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_FIRST_NAME_FLOOR_ONCE");
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_NAME_FLOOR_ONCE");
        for (std::size_t i = 0; i < dirs.size(); ++i) {
            const ScopedDurabilitySync sync_scope(&sync_states[i]);
            slot_records[i] = RequireSlotResync(dirs[i], tables[i]->store_id(), tables[i]->geometry().dims());
        }
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SWAP_TABLES_SLOT_MARK_FAIL_ONCE"))
            throw std::runtime_error("injected failure marking swapped slots");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_BEFORE_EXCHANGE_ONCE");
        const auto guarded = [&] {
            SwapTableDirectoriesGuarded(config_.data_dir, names, {tables[0]->store_id(), tables[1]->store_id()},
                swap_recovery_required);
        };
#ifdef _WIN32
        guarded();
#else
        exchanged = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SWAP_TABLES_EXCHANGE_UNSUPPORTED_ONCE")
            ? std::make_error_code(std::errc::function_not_supported) : ExchangeDirectories(dirs[0], dirs[1]);
        // The file systems of two members can differ, and none of them can
        // refuse what the group has decided.
        if (managed_writes_ && exchanged == std::errc::function_not_supported) {
            exchanged.clear();
            guarded();
        }
#endif
    } catch (const std::exception&) {
        failure = std::current_exception();
    }
    if (failure && swap_recovery_required) {
        for (std::size_t i = 0; i < stores.size(); ++i) {
            fences[i].mapped().reason = kFenceSwapPending;
            fences[i].mapped().topology_unresolved = true;
            FenceTable(*tables[i], options[i], std::move(fences[i]));
        }
        try {
            std::rethrow_exception(failure);
        } catch (const std::exception& error) {
            LogMessage(LogLevel::kError, LogComponent::kStore, kFenceSwapPending,
                {{"tables", names[0] + "," + names[1]}, {"error", error.what()}});
        }
        throw TableFencedError(kFenceSwapPending);
    }
    if (exchanged || failure) {
        // Nothing moved. Healthy participants reopen under their old names
        // with any recorded floors.
        for (std::size_t i = 0; i < stores.size(); ++i) {
            if (unsynced[i]->durability_failed_on_close) {
                fences[i].mapped().reason = "its store failed a durability step while closing for swap";
                FenceTable(*tables[i], options[i], std::move(fences[i]));
                continue;
            }
            if (uncertain_floor[i]) {
                fences[i].mapped().reason = kFenceNameFloorUnknown;
                FenceTable(*tables[i], options[i], std::move(fences[i]));
                continue;
            }
            if (slot_records[i]) {
                try {
                    const ScopedDurabilitySync sync_scope(&sync_states[i]);
                    WriteFeedSlotRecords(dirs[i], *slot_records[i]);
                } catch (const std::exception& error) {
                    LogMessage(LogLevel::kWarn, LogComponent::kStore,
                        "slots of a table whose swap failed could not be restored; their next watch resyncs",
                        {{"table", names[i]}, {"error", error.what()}});
                }
            }
            if (sync_failed[i].load(std::memory_order_acquire)) {
                fences[i].mapped().reason = "its slot records could not be synced before swapping";
                FenceTable(*tables[i], options[i], std::move(fences[i]));
                continue;
            }
            try {
                auto store = OpenStore(names[i], dirs[i], tables[i]->geometry().config(), 0U, options[i]);
                if (fork_starts[i] != 0U) store->opened_clock_ = fork_starts[i];
                store->AdoptUnsynced(*unsynced[i]);
                tables[i]->EndExclusive(std::move(store), options[i]);
            } catch (const std::exception& error) {
                LogMessage(LogLevel::kError, LogComponent::kStore,
                    "table could not be reopened after a refused swap; it is fenced until RECOVER TABLE or a restart",
                    {{"table", names[i]}, {"error", error.what()}});
                fences[i].mapped().reason = kFenceSwapRefusedReopen;
                FenceTable(*tables[i], options[i], std::move(fences[i]));
            }
        }
        if (failure) std::rethrow_exception(failure);
        throw std::runtime_error("SWAP TABLES needs an atomic directory exchange, which was refused: " + exchanged.message());
    }
    // Each fence reserves the epoch now on disk under its name.
    std::swap(fences[0].mapped().epoch, fences[1].mapped().epoch);
#ifndef _WIN32
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_EXCHANGE_ONCE");
    try {
#ifdef CHUNKDB_FAILPOINTS
        SyncDirectoryPath(TablesDir(), ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SWAP_TABLES_SYNC_FAIL_ONCE"));
#else
        SyncDirectoryPath(TablesDir());
#endif
    } catch (const std::exception& error) {
        // Exchanged now, but a crash could still undo it: neither name serves
        // until a recovery opens what its directory holds.
        LogMessage(LogLevel::kError, LogComponent::kStore,
            "swapped tables could not be made durable; both are fenced until RECOVER TABLE or a restart",
            {{"tables", names[0] + "," + names[1]}, {"error", error.what()}});
        for (std::size_t i = 0; i < stores.size(); ++i) {
            tables[i]->watch_end_cause_.store(FeedEndCause::kSwapped, std::memory_order_release);
            fences[i].mapped().topology_unresolved = true;
            FenceTable(*tables[i], options[i], std::move(fences[i]));
        }
        throw;
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_SYNC_ONCE");
#endif
    std::array<std::shared_ptr<Table>, 2U> swapped;
    for (std::size_t i = 0; i < swapped.size(); ++i) {
        try {
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SWAP_TABLES_OPEN_FAIL_ONCE"))
                throw std::runtime_error("injected failure opening a swapped table");
            swapped[i] = open(i, 1U - i);
        } catch (const std::exception& error) {
            LogMessage(LogLevel::kError, LogComponent::kStore,
                "swapped table could not be opened under its new name; it is fenced until RECOVER TABLE or a restart",
                {{"table", names[i]}, {"error", error.what()}});
        }
    }
    // Connections holding the old tables find the swapped ones; their
    // watches end, and a watch by name resumes by lineage or resyncs.
    {
        // Both at once, because entries of a replication log and open
        // sessions find a table by its epoch.
        std::unique_lock lock(tables_mutex_);
        for (std::size_t i = 0; i < swapped.size(); ++i)
            if (swapped[i]) tables_[names[i]] = swapped[i];
    }
    for (std::size_t i = 0; i < swapped.size(); ++i) {
        tables[i]->watch_end_cause_.store(FeedEndCause::kSwapped, std::memory_order_release);
        if (swapped[i]) {
            tables[i]->EndExclusive(nullptr, options[i]);
        } else {
            fences[i].mapped().reason = kFenceSwapReopen;
            fences[i].mapped().topology_unresolved = true;
            FenceTable(*tables[i], options[i], std::move(fences[i]));
        }
    }
#ifdef _WIN32
    if (swapped[0] && swapped[1]) CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_REOPEN_ONCE");
#endif
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "tables swapped",
        {{"tables", names[0] + "," + names[1]}, {"store_ids", StoreIdHex(tables[1]->store_id()) + "," + StoreIdHex(tables[0]->store_id())}});
    if (!swapped[0] || !swapped[1]) throw std::runtime_error("swapped tables could not all be opened under their new names");
}

}  // namespace chunkdb

namespace chunkdb {
namespace {

constexpr const char* kFenceRenameUnknown = "a rename could not make it durable";
constexpr const char* kFenceRenameReopen = "a rename could not open it under its new name";
constexpr const char* kFenceRenameRefusedReopen = "a refused rename could not reopen it";

}  // namespace

void TableCatalog::RenameTable(std::string_view name, std::string_view new_name, UserRegistry* users, std::stop_token cancelled) {
    auto topology = LockTopologyShared(cancelled);
    RenameAdmitted(name, new_name, users, cancelled, std::nullopt);
}

void TableCatalog::RenameAdmitted(std::string_view name, std::string_view new_name, UserRegistry* users,
    std::stop_token cancelled, std::optional<StoreId> follower_epoch, const ChangeEntry* replicated) {
    RequireWritable("ALTER TABLE ... RENAME TO");
    RequireValidTableName(name);
    RequireNewTableName(new_name);
    RequireUnshardedName(new_name);
    const std::string from(name), to(new_name);
    if (from == to) throw std::invalid_argument("table '" + from + "' already has the name " + to);
    // As SwapTables: feature activation and backup metadata capture and
    // pinning exclude a rename, so a backup copies the table under one name.
    if (!feature_metadata_gate_.lock_shared(cancelled)) throw std::runtime_error("ALTER TABLE ... RENAME TO cancelled");
    std::shared_lock feature_metadata(feature_metadata_gate_, std::adopt_lock);
    if (!backup_metadata_gate_.lock_shared(cancelled)) throw std::runtime_error("ALTER TABLE ... RENAME TO cancelled");
    std::shared_lock backup_metadata(backup_metadata_gate_, std::adopt_lock);
    const auto table = Require(from);
    std::lock_guard ddl(table->ddl_mutex_);
    if (follower_epoch) RequireCatalogFollower(*table, *follower_epoch);
    StopIndexBuild(*table);
    const TableOptions options = table->Info().options;
    auto store = table->BeginExclusive(/*closing=*/false, cancelled);
    if (!store) {
        if (cancelled.stop_requested()) throw std::runtime_error("ALTER TABLE ... RENAME TO cancelled");
        throw TableNotFoundError("table '" + from + "' does not exist");
    }
    ScopeExit serving([&] { table->EndExclusive(std::move(store), options); });
    std::lock_guard operations(operations_mutex_);
    migration_health_->Check();
    if (Find(from) != table) throw TableNotFoundError("table '" + from + "' does not exist");
    if (const char* reason = Table::StoreFenceReason(*store))
        throw TableFencedError("table '" + from + "' is fenced: " + reason + "; run RECOVER TABLE " + from);
    ThrowIfFenced(to);
    if (Find(to) != nullptr)
        throw TableExistsError("table '" + to + "' already exists; use another name, or DROP TABLE " + to + " first");
    store->StopMaintenanceThread();
    ScopeExit maintenance([&] {
        try { store->StartMaintenanceThread(); }
        catch (const std::exception& error) { store->PoisonDurability("cannot resume maintenance: " + std::string(error.what())); }
    });
    // Everything acknowledged becomes durable under the old name first.
    try {
        store->MakeAppliedDurable();
        // A rename takes no revision, so after the reopen only this file has
        // that of the last change or collection of the table.
        if (managed_writes_) store->PersistManagedPosition();
    } catch (const WriteOutcomeUnknownError& error) {
        throw WriteOutcomeUnknownError(error, {table, &table->name()});
    }
    // As DROP TABLE: a table created later under the old name must not issue
    // this table's tokens, and an ordinary table taking the new name must
    // not issue those of a table dropped under it.
    // The ceilings of two members differ, so all of them take the leader's.
    const auto floor = replicated ? replicated->version_floor
        : std::max({version_floor_, std::uint64_t{1U}, store->VersionClockCeilingForNameMove()});
    if (!store->follower()) ChunkStore::RequireWritableNameFloor(floor);
    RaiseVersionFloor(floor);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_VERSION_FLOOR_ONCE");
    const std::filesystem::path old_dir = table->dir_;
    const std::filesystem::path new_dir = TablesDir() / to;
    const auto destination_exists = [&] {
        return TableExistsError("cannot rename table '" + from + "': " + new_dir.string() +
            " exists but is not a table this server opened");
    };
    // Made now, so that fencing and publishing do not allocate.
    auto fence = PrepareFence(table, to, kFenceRenameUnknown);
    fence.mapped().topology_unresolved = true;
    auto old_fence = PrepareFence(table, from, kFenceRenameRefusedReopen);
    const auto fence_names = [&] {
        table->watch_end_cause_.store(FeedEndCause::kRenamed, std::memory_order_release);
        old_fence.mapped().reason = kFenceRenameUnknown;
        old_fence.mapped().topology_unresolved = true;
        old_fence.mapped().epoch.reset();
        {
            std::unique_lock lock(tables_mutex_);
            fenced_.insert(std::move(old_fence));
        }
        FenceTable(*table, options, std::move(fence));
    };
    auto entry = PrepareServed(to);
    const auto unsynced = std::make_shared<ChunkStore::UnsyncedArtifacts>();
    std::atomic<bool> name_floor_sync_failed{false};
    DurabilitySyncState name_floor_sync_state(name_floor_sync_failed);
    const std::string store_dir = store->data_dir().string();
    // The grants move with the table, a user's higher right kept where both
    // names have one: journaled before the rename that commits both, the
    // change is completed by this statement or by the next writer start, and
    // dropped with the journal when the rename does not happen. Inside
    // catalog admission, so a statement creating or granting either name
    // follows the whole rename.
    const auto move_grants = [&](Users& next) {
        bool changed = false;
        for (auto& [_, user] : next.users) {
            const auto granted = user.grants.find(from);
            if (granted == user.grants.end()) continue;
            changed = true;
            const auto right = granted->second;
            user.grants.erase(granted);
            const auto existing = user.grants.find(to);
            if (existing == user.grants.end()) user.grants.emplace(to, right);
            else existing->second = std::max(existing->second, right);
        }
        return changed;
    };
    const auto grants = follower_epoch || managed_writes_ ? nullptr
        : PrepareGrantJournal(users, *table, /*rename=*/true, to, move_grants);
    if ((grants || managed_writes_) && std::filesystem::exists(std::filesystem::symlink_status(new_dir)))
        throw destination_exists();
    std::optional<DecidedUsersChange> decided_users;
    if (managed_writes_) {
        // The entry has the move and the grants, so a group needs no journal.
        // A restart that finds the move changes the users.
        ChangeEntry decision;
        if (!replicated) {
            decided_users.emplace(config_.data_dir, users_.get());
            if (auto patch = decided_users->Plan([&](Users& next) { (void)move_grants(next); }))
                decision.users = MakeChangeUsers(std::move(*patch));
        } else if (replicated->users) {
            decided_users.emplace(config_.data_dir, users_.get());
            decided_users->Plan(UsersPatchOf(*replicated->users));
        }
        decision.version_floor = floor;
        decision.names.push_back({.epoch = table->store_id(), .old_name = from, .new_name = to});
        (void)ReplicationWrites::DecideDefinition({}, std::move(decision));
    }
    // Accept a stop before publishing the grant journal or the name floor.
    EnterStatementDecision();
    // A failure here still serves the table unchanged.
    if (grants) WriteGrantJournal(*grants);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_JOURNAL_ONCE");
    maintenance.Dismiss();
    serving.Dismiss();
    store->HandOverUnsyncedOnClose(unsynced);
    store.reset();
    if (unsynced->durability_failed_on_close) {
        if (grants) DiscardGrantJournal(*grants);
        old_fence.mapped().reason = "its store failed a durability step while closing for rename";
        FenceTable(*table, options, std::move(old_fence));
        throw std::runtime_error("table durability failed during ALTER TABLE RENAME TO; run RECOVER TABLE or restart");
    }
    bool uncertain_floor = false;
    bool move_attempted = false;
    std::error_code moved;
    std::exception_ptr failure;
    try {
        {
            const ScopedDurabilitySync sync_scope(&name_floor_sync_state);
            RecordNameFloor(old_dir, floor, &uncertain_floor);
        }
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_NAME_FLOOR_ONCE");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_BEFORE_RENAME_ONCE");
        move_attempted = true;
        moved = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RENAME_TABLE_MOVE_FAIL_ONCE")
            ? std::make_error_code(std::errc::io_error) : MoveDirectoryNoReplace(old_dir, new_dir);
        if (!moved && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RENAME_TABLE_MOVE_FAIL_AFTER_RENAME_ONCE"))
            moved = std::make_error_code(std::errc::io_error);
    } catch (const std::exception&) {
        failure = std::current_exception();
    }
    if (moved || failure) {
        std::error_code old_ec, new_ec;
        const bool old_present = !move_attempted || std::filesystem::exists(old_dir, old_ec);
        const bool new_present = move_attempted && std::filesystem::exists(new_dir, new_ec);
        if (grants) {
            // Discard only when the move provably did not happen.
            if (!old_ec && !new_ec && old_present && !new_present) DiscardGrantJournal(*grants);
            else migration_health_->failed.store(true, std::memory_order_release);
        }
        if (move_attempted && (old_ec || new_ec || !old_present)) {
            // A move failure can report after the rename became visible.
            // Hold catalog deltas until the namespace is recovered.
            fence_names();
            if (failure) std::rethrow_exception(failure);
            throw std::runtime_error("cannot confirm rename of table '" + from + "' to '" + to + "': " + moved.message());
        }
        if (uncertain_floor || name_floor_sync_failed.load(std::memory_order_acquire)) {
            old_fence.mapped().reason = kFenceNameFloorUnknown;
            FenceTable(*table, options, std::move(old_fence));
            std::rethrow_exception(failure);
        }
        // Reopen the old name with any recorded floor when it still serves.
        try {
            auto reopened = OpenStore(from, old_dir, table->geometry().config(), 0U, options);
            reopened->AdoptUnsynced(*unsynced);
            table->EndExclusive(std::move(reopened), options);
        } catch (const std::exception& error) {
            LogMessage(LogLevel::kError, LogComponent::kStore,
                "table could not be reopened after a refused rename; it is fenced until RECOVER TABLE or a restart",
                {{"table", from}, {"error", error.what()}});
            FenceTable(*table, options, std::move(old_fence));
        }
        if (failure) std::rethrow_exception(failure);
        if (moved == std::errc::file_exists) throw destination_exists();
        throw std::runtime_error("cannot rename table '" + from + "' to '" + to + "': " + moved.message());
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_RENAME_ONCE");
    try {
#ifdef CHUNKDB_FAILPOINTS
        SyncDirectoryPath(TablesDir(), ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RENAME_TABLE_SYNC_FAIL_ONCE"));
#else
        SyncDirectoryPath(TablesDir());
#endif
    } catch (const std::exception& error) {
        // Renamed now, but a crash could still undo it: as after a failed
        // swap, neither name serves until a recovery opens what its
        // directory holds. A grant journal waits for the restart that decides
        // it by the directory, and the catalog refuses statements until then.
        if (grants) migration_health_->failed.store(true, std::memory_order_release);
        fence_names();
        LogMessage(LogLevel::kError, LogComponent::kStore,
            grants ? "renamed table could not be made durable; the catalog refuses statements until a restart"
                   : "renamed table could not be made durable; both names are fenced until RECOVER TABLE or a restart",
            {{"table", from}, {"name", to}, {"error", error.what()}});
        throw;
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_RENAME_TABLE_AFTER_SYNC_ONCE");
    if (grants || decided_users) {
        try {
            if (grants) CompleteGrantJournal(*grants);
            else decided_users->Publish();
        } catch (const std::exception& error) {
            table->watch_end_cause_.store(FeedEndCause::kRenamed, std::memory_order_release);
            FenceTable(*table, options, std::move(fence));
            LogMessage(LogLevel::kError, LogComponent::kStore,
                "the grants of a renamed table could not be written; the catalog refuses statements until a restart",
                {{"table", from}, {"name", to}, {"error", error.what()}});
            throw;
        }
    }
    std::shared_ptr<Table> renamed;
    try {
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_RENAME_TABLE_OPEN_FAIL_ONCE"))
            throw std::runtime_error("injected failure opening a renamed table");
        auto opened = OpenStore(to, new_dir, table->geometry().config(), 0U, options);
        // What the closed store still owed, spelled below the new directory.
        ChunkStore::UnsyncedArtifacts owed;
        owed.overflow = unsynced->overflow;
        const auto opened_dir = opened->data_dir().string();
        for (const auto& path : unsynced->files) owed.files.insert(MovedPath(path, store_dir, opened_dir));
        for (const auto& path : unsynced->dirs) owed.dirs.insert(MovedPath(path, store_dir, opened_dir));
        for (const auto& path : unsynced->swept_dirs) owed.swept_dirs.insert(MovedPath(path, store_dir, opened_dir));
        opened->AdoptUnsynced(owed);
        const StoreId store_id = opened->store_id();
        Geometry geometry = opened->geometry();
        renamed = std::shared_ptr<Table>(new Table(to, new_dir, store_id, std::move(geometry), options, std::move(opened),
            config_.feed_buffer_bytes, migration_health_, config_.feed_linger));
    } catch (const std::exception& error) {
        LogMessage(LogLevel::kError, LogComponent::kStore,
            "renamed table could not be opened under its new name; it is fenced until RECOVER TABLE or a restart",
            {{"table", from}, {"name", to}, {"error", error.what()}});
        fence.mapped().reason = kFenceRenameReopen;
        table->watch_end_cause_.store(FeedEndCause::kRenamed, std::memory_order_release);
        FenceTable(*table, options, std::move(fence));
        // The rename is durable, and the grants moved with it.
        throw;
    }
    // Connections holding the old table find no table of its name; its
    // watches end, and a watch of the new name resumes in the same epoch.
    {
        std::unique_lock lock(tables_mutex_);
        if (const auto it = tables_.find(from); it != tables_.end() && it->second == table) tables_.erase(it);
        entry.mapped() = std::move(renamed);
        tables_.insert(std::move(entry));
    }
    table->watch_end_cause_.store(FeedEndCause::kRenamed, std::memory_order_release);
    table->EndExclusive(nullptr, options);
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "table renamed",
        {{"table", from}, {"name", to}, {"store_id", StoreIdHex(table->store_id())}});
}

}  // namespace chunkdb
