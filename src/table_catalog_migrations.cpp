#include "migrations.hpp"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include "chunk_store_internal.hpp"
#include "shared_file_input.hpp"
#include "populated_index_format.hpp"
#include "checkpoint.hpp"
#include "file_permissions.hpp"
#include "durability_io.hpp"
#include "feature_flags.hpp"
#include "feed_slots.hpp"
#include "feed_protocol.hpp"
#include "slot_watch.hpp"
#include "user_registry.hpp"
#include "chunk_coordinate_index.hpp"
#include "commit_owner_bootstrap.hpp"
#include "migration_unit.hpp"
#include "replication_write_entry.hpp"
#include "shared_durability_log.hpp"
#include "cql.hpp"
#include "statement_control.hpp"

namespace chunkdb {
namespace {

std::optional<std::vector<std::uint8_t>> FileImage(
    const std::filesystem::path& root, const std::filesystem::path& relative) {
    return ReadOptionalRegularFile(root / relative, MigrationParticipantLimit(relative.generic_string()),
        "migration participant");
}


void CrashAfterUnitStep(const std::string& number) {
    CrashAtFailpoint(("CHUNKDB_FAILPOINT_CRASH_MIGRATION_UNIT_STEP_" + number + "_ONCE").c_str());
}

// The slot filters of `request` on a table of `dims` with block columns `schema`.
FeedSlotFilters MigrationSlotFilters(const MigrationRequest& request, std::uint8_t dims, const TableSchema& schema) {
    auto filters = request.slot_filters;
    for (const auto& area : filters.areas)
        if (area.dims != dims)
            throw std::invalid_argument("coordinate dimensions differ from the table: the table has " +
                                        std::to_string(dims) + " and the slot area " +
                                        std::to_string(area.dims) +
                                        "; give one coordinate per table dimension (DESCRIBE shows dims)");
    SortFeedAreas(filters.areas);
    NormalizeFeedChannels(filters.channels);
    if (request.slot_columns) {
        filters.column_ids.emplace();
        for (const auto& name : *request.slot_columns) {
            const auto at = std::find_if(schema.columns.begin(), schema.columns.end(), [&](const auto& column) { return column.name == name; });
            if (at == schema.columns.end()) throw std::invalid_argument("unknown feed column: " + name);
            auto& ids = *filters.column_ids;
            // As CREATE SLOT outside a migration (Table::ResolveFeedColumns).
            if (std::find(ids.begin(), ids.end(), at->id) != ids.end())
                throw std::invalid_argument("duplicate feed column: " + name);
            ids.push_back(at->id);
        }
    }
    for (const auto id : filters.column_ids.value_or(std::vector<std::uint32_t>{}))
        if (std::none_of(schema.columns.begin(), schema.columns.end(), [&](const auto& column) { return column.id == id; }))
            throw std::invalid_argument("unknown feed projection id");
    return filters;
}

std::string OperationName(const std::string& table) {
    return table + "." + StoreIdHex(NewStoreId()).substr(0, 16);
}

// The columns with the check of stored values that this step needs first, or
// nothing for a step without one.
std::optional<TableSchema> WithStoredValueCheck(const MigrationRequest& step, const TableSchema& schema) {
    if (step.add_check) return WithPendingCheck(schema, step.add_check(schema));
    if (step.drop_null) return WithPendingNotNull(schema, *step.drop_null);
    if (!step.narrowing) return std::nullopt;
    const auto& [name, type] = *step.narrowing;
    const auto at = std::ranges::find_if(schema.columns, [&](const Column& column) { return column.name == name; });
    if (at == schema.columns.end()) throw std::invalid_argument("the table has no column " + name);
    if (HoldsEveryValue(at->type, type)) return std::nullopt;
    return WithPendingNarrowing(schema, name, type);
}

// `misfit` is the first stored value that fails the check of `step`.
[[noreturn]] void RefuseStoredValue(const MigrationRequest& step, const PendingNarrowing& check, const std::string& misfit) {
    if (check.check)
        throw CheckFailedError(check.check->name,
            "cannot add CHECK " + check.check->name + ": " + misfit + "; change or delete that block first");
    if (!step.narrowing)
        throw std::invalid_argument("column " + *step.drop_null + " cannot drop NULL: " + misfit + "; set a value there first");
    const auto& [name, type] = *step.narrowing;
    throw std::invalid_argument("column " + name + " cannot be narrowed to " + ColumnTypeName(type) + ": " + misfit + "; " +
        ColumnTypeRange(type));
}

}  // namespace

bool HasAppliedMigration(const MigrationRequest& request, const std::filesystem::path& root) {
    for (const auto& record : ReadMigrationRecords(root)) {
        if (record.name != request.record.name) continue;
        if (request.require_recorded_access) request.require_recorded_access(record);
        if (record.statement != request.record.statement)
            throw MigrationConflictError("migration '" + record.name + "' has a different statement");
        return true;
    }
    return false;
}

std::vector<MigrationRecord> TableCatalog::Migrations(const std::function<bool()>& can_list) const {
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeListingAdmission, {});
    std::lock_guard lock(operations_mutex_);
    migration_health_->Check();
    if (can_list && !can_list()) return {};
    auto records = ReadMigrationRecords(config_.data_dir);
    // Independent readers do not share the writer's operations lock. Check
    // after reading so a ledger append cannot become visible during redo.
    if (config_.access_mode == AccessMode::kReadOnly &&
        std::filesystem::exists(std::filesystem::symlink_status(config_.data_dir / kMigrationPendingFileName)))
        throw MigrationRecoveryRequiredError("migration publication is pending");
    return records;
}

bool TableCatalog::Migrate(const MigrationRequest& request, UserRegistry* users) {
    RequireWritable("MIGRATE");
    if (request.then.empty() && request.map) return CreateSharded(request.table, *request.map, request.definition, request.if_not_exists, &request);
    if (request.map || std::ranges::any_of(request.then, [](const MigrationRequest& step) { return step.map.has_value(); }))
        throw std::invalid_argument("CREATE TABLE ... IN MAP is a migration of its own; put the other steps into a later one");
    if (request.then.empty() && request.kind == MigrationRequest::Kind::kDrop && Ranges()->tables.contains(request.table))
        return DropSharded(request.table, request.if_exists, &request);
    auto topology = LockTopologyShared(request.cancelled);
    if (managed_writes_ && request.then.empty() && request.kind == MigrationRequest::Kind::kDrop)
        return MigrateReplicatedDrop(request);
    // The log of a group takes a single step as a unit too.
    if (managed_writes_ || !request.then.empty()) return MigrateUnit(request, users);
    if (request.kind == MigrationRequest::Kind::kGrant && !request.revoke) RequireValidGrantTable(request.table);
    if (!feature_metadata_gate_.lock_shared(request.cancelled)) throw std::runtime_error("migration cancelled");
    std::shared_lock feature_metadata(feature_metadata_gate_, std::adopt_lock);
    if (config_.allow_multiple_processes) throw std::invalid_argument("MIGRATE requires a single-process catalog");
    if (!backup_metadata_gate_.lock_shared(request.cancelled)) throw std::runtime_error("migration cancelled");
    std::shared_lock metadata(backup_metadata_gate_, std::adopt_lock);
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire)) hook->Run(MigrationTestHook::Point::kBeforeAdmission, request.record.name);
    std::unique_lock operations(operations_mutex_);
    migration_health_->Check();
    const auto initial_root = ReadDataDirManifest(config_.data_dir);
    if (!initial_root) throw std::runtime_error("data directory manifest disappeared");
    RequireFeature(initial_root->features, *FindFeature("migrations"));
    const auto already_applied = [&] {
        migration_health_->Check();
        if (HasAppliedMigration(request, config_.data_dir)) return true;
        // A fenced table is neither present nor absent until it is recovered.
        if (request.kind != MigrationRequest::Kind::kGrant) ThrowIfFenced(request.table);
        return false;
    };
    if (already_applied()) return false;
    operations.unlock();
    std::shared_ptr<Table> table;
    std::shared_ptr<ChunkStore> store;
    TableOptions previous;
    TableOptions next_options;
    std::filesystem::path staging;
    bool staging_owned = false;
    bool decided = false;
    bool serving_finished = false;
    bool maintenance_stopped = false;
    bool table_admitted = false;
    bool no_op = false;
    TableDefinition definition{request.geometry, request.options, request.schema};
    std::unique_lock<Table::DdlMutex> ddl;
    // Declared before user_lock: runs the users' OnChange after it is released.
    UserRegistry::Wakes users_changed(users);
    std::unique_lock<StatementMutex> user_lock;
    // A narrowing checks the stored values before catalog admission, under the
    // table's DDL lock and a lease; the schema it recorded then is the one the
    // decision may narrow.
    bool narrowing_recorded = false;
    TableSchema scanned_schema;
    // A recorded narrowing that is not decided is dropped again, so a refused or
    // skipped step leaves the schema as it was. A failed catalog or a fenced
    // table drops it when it is recovered; a table whose narrowing cannot be
    // dropped is fenced, and the step reports its own outcome.
    const auto drop_recorded_narrowing = [&] {
        if (!narrowing_recorded) return;
        narrowing_recorded = false;
        if (user_lock.owns_lock()) user_lock.unlock();
        if (operations.owns_lock()) operations.unlock();
        if (migration_health_->failed.load(std::memory_order_acquire) || Find(request.table) != table ||
            !table->Info().schema.pending) return;
        try {
            EndNarrowing(*table, previous, [](StoreManifest* manifest) { manifest->schema = WithoutPendingNarrowing(manifest->schema); });
        } catch (const std::exception&) {
            // Logged by EndNarrowing, which fenced the table if needed.
        }
    };
    try {
        if (request.kind != MigrationRequest::Kind::kCreate && request.kind != MigrationRequest::Kind::kGrant) {
            table = Find(request.table);
            if (!table) {
                operations.lock();
                if (already_applied()) return false;
                // Recheck under catalog admission: a creator may have won
                // while this migration was waiting for the operations lock.
                table = Find(request.table);
                if (!table && request.kind == MigrationRequest::Kind::kDrop && request.if_exists) no_op = true;
                else if (!table) throw TableNotFoundError("table '" + request.table + "' does not exist");
                if (table) operations.unlock();
            }
            if (table) {
                ddl = std::unique_lock(table->ddl_mutex_);
                if (request.kind == MigrationRequest::Kind::kAlter || request.kind == MigrationRequest::Kind::kCreateSlot)
                    table->RequireLocalDdl("MIGRATE");
                if (request.kind == MigrationRequest::Kind::kCreateSlot) {
                    // Checked before any outcome is recorded, a conditional no-op included.
                    if (request.slot_owner) RequireValidFeedSlotOwner(*request.slot_owner);
                    const auto lease = table->Acquire();
                    if (!lease) throw TableNotFoundError("table was dropped");
                    RequireFeature(lease->store().features(), *FindFeature("feed_slots"));
                    if (!request.slot_filters.empty() || request.slot_columns)
                        RequireFeature(lease->store().features(), *FindFeature("slot_filters"));
                }
                previous = table->Info().options;
                next_options = previous;
                if (request.kind == MigrationRequest::Kind::kAlter && request.columns_if_needed) {
                    auto lease = table->Acquire();
                    if (!lease) throw TableNotFoundError("table '" + request.table + "' was dropped");
                    lease->store().ThrowIfDurabilityPoisoned();
                    const auto info = table->Info();
                    no_op = !request.columns_if_needed(request.chunk_column ? info.chunk_schema : info.schema);
                }
                if ((request.kind == MigrationRequest::Kind::kCreateSlot && request.if_not_exists) ||
                    (request.kind == MigrationRequest::Kind::kDropSlot && request.if_exists)) {
                    RequireValidFeedSlotName(request.slot);
                    auto lease = table->Acquire();
                    if (!lease) throw TableNotFoundError("table '" + request.table + "' was dropped");
                    lease->store().ThrowIfDurabilityPoisoned();
                    if (lease->store().allow_multiple_processes_) throw std::invalid_argument("feed slots require a single-process table");
                    const auto slots = lease->store().feed_slots_->List(true);
                    const auto existing = std::find_if(slots.begin(), slots.end(), [&](const auto& slot) { return slot.name == request.slot; });
                    const bool exists = existing != slots.end();
                    if (request.kind == MigrationRequest::Kind::kCreateSlot && exists &&
                        existing->filters != MigrationSlotFilters(request, lease->store().geometry().dims(), lease->store().geometry().layout().schema()))
                        throw FeedSlotFiltersError("feed slot filters differ from existing slot");
                    // A migration creates only slots without partitions.
                    if (request.kind == MigrationRequest::Kind::kCreateSlot && exists && !existing->partitions.empty())
                        throw FeedSlotFiltersError("feed slot partitions differ from existing slot");
                    if (request.kind == MigrationRequest::Kind::kCreateSlot && exists && request.slot_owner_given &&
                        existing->owner != request.slot_owner)
                        throw FeedSlotFiltersError("feed slot owner differs from existing slot");
                    no_op = request.kind == MigrationRequest::Kind::kCreateSlot ? exists : !exists;
                }
                if (!no_op && request.kind == MigrationRequest::Kind::kCreateSlot) RequireUserFeedSlotName(request.slot);
                if (!no_op && request.kind == MigrationRequest::Kind::kAlter && request.add_check) {
                    // An ADD CHECK evaluates every stored block first.
                    operations.lock();
                    if (already_applied()) return false;
                    operations.unlock();
                    narrowing_recorded = !table->Info().schema.pending.has_value();
                    std::string check_name;
                    RewriteManifest(
                        *table, previous,
                        [&](StoreManifest* manifest) {
                            auto check = request.add_check(manifest->schema);
                            check_name = check.name;
                            manifest->schema = WithPendingCheck(manifest->schema, std::move(check));
                        },
                        "CHUNKDB_FAILPOINT_NARROW_PENDING_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
                    scanned_schema = table->Info().schema;
                    if (const auto failure = ScanNarrowing(*table))
                        throw CheckFailedError(check_name,
                            "cannot add CHECK " + check_name + ": " + *failure + "; change or delete that block first");
                }
                if (!no_op && request.kind == MigrationRequest::Kind::kAlter && (request.narrowing || request.drop_null)) {
                    // A narrowing or a DROP NULL check.
                    const std::string column_name = request.narrowing ? request.narrowing->first : *request.drop_null;
                    const auto schema = table->Info().schema;
                    const auto at = std::find_if(schema.columns.begin(), schema.columns.end(),
                        [&](const auto& column) { return column.name == column_name; });
                    if (at == schema.columns.end()) throw std::invalid_argument("the table has no column " + column_name);
                    if (!request.narrowing || !HoldsEveryValue(at->type, request.narrowing->second)) {
                        operations.lock();
                        if (already_applied()) return false;
                        operations.unlock();
                        narrowing_recorded = !schema.pending.has_value();
                        RewriteManifest(
                            *table, previous,
                            [&](StoreManifest* manifest) {
                                manifest->schema = request.narrowing
                                    ? WithPendingNarrowing(manifest->schema, column_name, request.narrowing->second)
                                    : WithPendingNotNull(manifest->schema, column_name);
                            },
                            "CHUNKDB_FAILPOINT_NARROW_PENDING_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
                        scanned_schema = table->Info().schema;
                        if (const auto misfit = ScanNarrowing(*table)) {
                            if (!request.narrowing)
                                throw std::invalid_argument("column " + column_name + " cannot drop NULL: " + *misfit + "; set a value there first");
                            const auto& type = request.narrowing->second;
                            throw std::invalid_argument("column " + column_name + " cannot be narrowed to " + ColumnTypeName(type) + ": " + *misfit + "; " + ColumnTypeRange(type));
                        }
                    }
                }
                if (!no_op) {
                    store = table->BeginExclusive();
                    if (!store) {
                        operations.lock();
                        if (already_applied()) {
                            drop_recorded_narrowing();
                            return false;
                        }
                        if (request.kind != MigrationRequest::Kind::kDrop || !request.if_exists || Find(request.table))
                            throw TableNotFoundError("table '" + request.table + "' was dropped");
                        table.reset();
                        no_op = true;
                    } else table_admitted = true;
                }
            }
        }
        if (!operations.owns_lock()) operations.lock();
        if (already_applied()) {
            if (store) {
                try { table->EndExclusive(std::move(store), previous); }
                catch (const std::exception& error) {
                    migration_health_->failed.store(true, std::memory_order_release);
                    RetireTable(*table, previous, FeedEndCause::kMigrationRecovery);
                    throw MigrationRecoveryRequiredError("cannot resume table '" + request.table + "' after migration retry: " + error.what());
                }
            }
            drop_recorded_narrowing();
            return false;
        }
        if (request.cancelled.stop_requested()) throw std::runtime_error("migration cancelled");
        if (table && Find(request.table) != table) throw TableNotFoundError("table '" + request.table + "' was replaced during migration admission");
        if (request.kind == MigrationRequest::Kind::kCreate) {
            RequireValidTableName(request.table);
            const auto existing = Find(request.table);
            if (existing && request.if_not_exists) {
                table = existing;
                no_op = true;
            } else if (request.definition) definition = request.definition();
        }
        auto records = ReadMigrationRecords(config_.data_dir);
        auto root = ReadDataDirManifest(config_.data_dir);
        if (!root) throw std::runtime_error("data directory manifest disappeared");
        RequireFeature(root->features, *FindFeature("migrations"));
        MigrationJournal journal;
        journal.data_dir_id = root->data_dir_id;
        journal.record = request.record;
        journal.record.applied_ms = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count());
        journal.table = request.kind == MigrationRequest::Kind::kGrant ? std::string{} : request.table;
        const auto add_file = [&](const std::filesystem::path& relative, std::vector<std::uint8_t> after) {
            journal.files.push_back({relative.generic_string(), FileImage(config_.data_dir, relative), std::move(after)});
        };
        std::optional<Users> next_users;
        std::shared_ptr<const CommitOwnerContext> creation_admission;
        if (no_op) {
            // Conditional DDL already holds: only the named ledger append is
            // journaled. Existing table identity is still validated on replay.
            journal.table = table ? request.table : std::string{};
            if (table) journal.table_id = table->store_id_;
        } else if (request.kind == MigrationRequest::Kind::kCreate) {
            RequireNewTableName(request.table);
            RequireValidTableOptions(definition.options);
            if (const auto reason = UnsupportedSchemaReason(definition.schema.value_or(SingleBitsColumnSchema(definition.geometry.block_bits))); !reason.empty()) throw std::invalid_argument(reason);
            const auto block_schema = definition.schema.value_or(SingleBitsColumnSchema(definition.geometry.block_bits));
            const auto geometry = definition.chunk_schema ? Geometry(definition.geometry, block_schema, *definition.chunk_schema)
                                                         : Geometry(definition.geometry, block_schema);
            if (Find(request.table)) throw TableExistsError("table '" + request.table + "' already exists; use another name, CREATE TABLE IF NOT EXISTS, or DROP TABLE " + request.table + " first");
            journal.directory_action = MigrationDirectoryAction::kCreate;
            journal.operation_name = OperationName(request.table);
            journal.table_id = NewStoreId();
            RequireUnusedEpoch(journal.table_id);
            staging = StagingDir() / journal.operation_name;
            EnsureDirectoryPathExists(StagingDir(), true);
            if (!CreateOwnerOnlyDirectory(staging)) throw std::runtime_error("migration stage already exists");
            staging_owned = true;
            StoreManifest manifest{.features = NewTableFeatures(root->features, definition.options),
                                   .geometry = definition.geometry, .store_id = journal.table_id,
                                   .options = EncodeTableOptions(definition.options), .schema = block_schema,
                                   .chunk_schema = geometry.chunk_schema(), .commit_owner = root->commit_owner};
            if ((manifest.features.incompat & kFeatureSharedDurabilityLog) != 0U)
                InitializeSharedDurabilityLog(staging, manifest.store_id, manifest.geometry.dims,
                    !definition.options.max_disk_bytes, config_.shared_durability_segment_bytes);
            if (!ChunkCoordinateIndex::InitializeEmpty(staging, geometry, journal.table_id))
                throw std::runtime_error("coordinate inventory appeared in migration staging");
            const auto bytes = SerializeStoreManifest(manifest);
            if (!PublishNewFile(StoreManifestPath(staging), bytes)) throw std::runtime_error("migration stage manifest already exists");
            if (commit_owner_context_)
                creation_admission = commit_owner_context_->ForStagedTable(journal.operation_name, journal.table_id);
            SyncDirectoryPath(StagingDir());
            journal.files.push_back({"tables/" + request.table + "/" + std::string(kStoreManifestFileName), std::nullopt, bytes});
            journal.files.push_back({"tables/" + request.table + "/" + std::string(kChunkIndexFileName),
                std::nullopt, LoadFile(staging / kChunkIndexFileName, kEmptyIndexInventoryBytes)});
            next_options = definition.options;
        } else if (request.kind != MigrationRequest::Kind::kGrant) {
            store->ThrowIfDurabilityPoisoned();
            store->StopMaintenanceThread();
            maintenance_stopped = true;
            store->FlushWalBatchesForReopen();
            journal.table_id = table->store_id_;
            auto manifest = ReadStoreManifest(table->dir_);
            if (!manifest || manifest->store_id != journal.table_id) throw std::runtime_error("migration table identity changed");
            if (request.kind == MigrationRequest::Kind::kDrop) {
                journal.directory_action = MigrationDirectoryAction::kDrop;
                journal.operation_name = OperationName(request.table);
                EnsureDirectoryPathExists(DroppedDir(), true);
                auto floor = *root;
                SetDataDirVersionFloor(&floor, std::max(version_floor_, store->version_clock_ceiling_.load(std::memory_order_acquire)));
                add_file(std::string(kDataDirManifestFileName), SerializeDataDirManifest(floor));
            } else if (request.kind == MigrationRequest::Kind::kAlter) {
                const auto previous_schema = manifest->schema;
                const auto previous_chunk_schema = *manifest->chunk_schema;
                if (request.narrowing) {
                    const auto& [column_name, type] = *request.narrowing;
                    if (narrowing_recorded) {
                        // The scan checked the values of this schema only.
                        if (manifest->schema != scanned_schema)
                            throw std::runtime_error("table '" + request.table + "' changed during the narrowing check");
                        manifest->schema = NarrowColumnType(manifest->schema, column_name, type);
                    } else {
                        const auto at = std::find_if(manifest->schema.columns.begin(), manifest->schema.columns.end(),
                            [&](const auto& column) { return column.name == column_name; });
                        if (at == manifest->schema.columns.end()) throw std::invalid_argument("the table has no column " + column_name);
                        if (!HoldsEveryValue(at->type, type))
                            throw std::runtime_error("table '" + request.table + "' changed before the narrowing check");
                        manifest->schema = ChangeColumnType(manifest->schema, column_name, type, Conversion::kExact);
                    }
                } else if (request.drop_null) {
                    // The scan checked the values of this schema only.
                    if (!narrowing_recorded || manifest->schema != scanned_schema)
                        throw std::runtime_error("table '" + request.table + "' changed during the DROP NULL check");
                    manifest->schema = chunkdb::DropColumnNull(manifest->schema, *request.drop_null);
                } else if (request.add_check) {
                    // The scan evaluated the blocks of this schema only.
                    if (!narrowing_recorded || manifest->schema != scanned_schema)
                        throw std::runtime_error("table '" + request.table + "' changed during the ADD CHECK scan");
                    manifest->schema = AddPendingCheck(manifest->schema);
                } else request.alter(*manifest);
                AlignManifestSchemaDomains(&*manifest, previous_schema, previous_chunk_schema);
                RequireCompatibleIndexColumns(manifest->indexes, previous_schema, manifest->schema);
                RequireCompatibleColumnAdditions(previous_schema, manifest->schema, *store);
                for (const auto& column : manifest->chunk_schema->columns) {
                    if (!column.required || column.has_default ||
                        std::any_of(previous_chunk_schema.columns.begin(), previous_chunk_schema.columns.end(),
                            [&](const auto& old) { return old.id == column.id; })) continue;
                    if (store->HasWrittenChunkIdentities())
                        throw std::invalid_argument("chunk column " + column.name +
                            ": a REQUIRED column added to a table needs a DEFAULT for its written chunk identities");
                    break;
                }
                if (const auto reason = UnsupportedSchemaReason(manifest->schema); !reason.empty()) throw std::invalid_argument(reason);
                manifest->geometry.block_bits = FixedBitsPerBlock(manifest->schema);
                (void)Geometry(manifest->geometry, manifest->schema, *manifest->chunk_schema);
                next_options = DecodeTableOptions(manifest->options);
                RequireValidTableOptions(next_options);
                RequireCompatibleTableOptions(manifest->features, next_options);
                add_file("tables/" + request.table + "/" + std::string(kStoreManifestFileName), SerializeStoreManifest(*manifest));
            } else {
                RequireValidFeedSlotName(request.slot);
                if (store->allow_multiple_processes_) throw std::invalid_argument("feed slots require a single-process table");
                std::unique_lock eviction(store->resources_->stores_mutex_);
                const auto dims = store->geometry().dims();
                auto slots = ReadFeedSlotRecords(table->dir_, journal.table_id, dims).value_or(
                    FeedSlotRecords{.epoch = journal.table_id, .durable_watermark = 0U, .slots = {}, .dims = dims});
                const auto at = std::find_if(slots.slots.begin(), slots.slots.end(), [&](const auto& slot) { return slot.name == request.slot; });
                if (request.kind == MigrationRequest::Kind::kCreateSlot) {
                    if (at != slots.slots.end()) throw std::invalid_argument("feed slot already exists: " + request.slot);
                    const auto filters = MigrationSlotFilters(request, store->geometry().dims(), store->geometry().layout().schema());
                    // Validate every field before syncing a baseline or preparing publication.
                    if (request.slot_owner) RequireValidFeedSlotOwner(*request.slot_owner);
                    FeedSlotRecord created{request.slot, 0U, false, filters, false, request.slot_owner};
                    (void)SerializeFeedSlotRecords(FeedSlotRecords{.epoch = journal.table_id, .durable_watermark = 0U,
                        .slots = {created}, .dims = dims});
                    RequireFeedSlotRoom(slots, created);
                    RequireFeature(store->features(), *FindFeature("feed_slots"));
                    if (!filters.empty()) RequireFeature(store->features(), *FindFeature("slot_filters"));
                    table->PrepareFeedSlotBaseline(*store);
                    const auto completed = store->version_clock_.load(std::memory_order_seq_cst) - 1U;
                    store->feed_slots_->Sync(completed);
                    slots = ReadFeedSlotRecords(table->dir_, journal.table_id, dims).value_or(
                        FeedSlotRecords{.epoch = journal.table_id, .durable_watermark = completed, .slots = {}, .dims = dims});
                    created.written = completed;
                    slots.slots.push_back(std::move(created));
                    slots.filter_format = slots.filter_format || !filters.empty();
                    // The unchanged manifest image binds redo to the participant
                    // identity; slot creation must not enable missing bits.
                    add_file("tables/" + request.table + "/" + std::string(kStoreManifestFileName), SerializeStoreManifest(*manifest));
                } else {
                    if (at == slots.slots.end()) throw FeedSlotNotFoundError("unknown feed slot: " + request.slot);
                    slots.slots.erase(at);
                }
                add_file("tables/" + request.table + "/" + std::string(kFeedSlotsFileName), SerializeFeedSlotRecords(slots));
            }
        }
        if (users && (request.kind == MigrationRequest::Kind::kGrant || (!no_op && request.kind == MigrationRequest::Kind::kDrop))) {
            if (!std::filesystem::equivalent(users->data_dir_, config_.data_dir))
                throw std::invalid_argument("migration users belong to another data directory");
            user_lock = std::unique_lock(users->mutex_);
            if (users->migration_health_) users->migration_health_->Check();
            users->ConfirmPublication();
            users->migration_health_ = migration_health_;
            const auto disk_users = ReadUsersFile(config_.data_dir);
            if (!disk_users) throw std::runtime_error("migration users file disappeared");
            if (users->users_ != *disk_users) {
                users->CommitPublication(*disk_users,
                    users->PreparePublication(std::make_shared<const Users>(*disk_users)), users_changed);
            }
            next_users = users->users_;
        }
        if (!users && !no_op && request.kind == MigrationRequest::Kind::kDrop) next_users = ReadUsersFile(config_.data_dir);
        if (!no_op && request.kind == MigrationRequest::Kind::kDrop && next_users)
            for (auto& [_, user] : next_users->users) user.grants.erase(request.table);
        if (request.kind == MigrationRequest::Kind::kGrant) {
            if (!next_users) throw std::invalid_argument("this server runs without users (--auth none)");
            const auto at = next_users->users.find(request.user);
            if (at == next_users->users.end()) throw std::invalid_argument("user " + request.user + " does not exist");
            ApplyGrant(at->second, request.table, request.right, request.server_rights, request.revoke);
        }
        if (next_users) add_file(std::string(kUsersFileName), EncodeUsers(*next_users));
        // Built before the decision, so publishing the users cannot fail after it.
        auto next_published_users = next_users && users ?
            users->PreparePublication(std::make_shared<const Users>(*next_users)) : UserPublication{};
        records.push_back(journal.record);
        add_file(std::string(kMigrationsFileName), EncodeMigrationRecords(root->data_dir_id, records));
        ValidateMigrationJournal(config_.data_dir, journal);
        if (store) store->PreserveFeedRecoveryCutBeforeModeChange(next_options.durability_mode);
        if (auto* hook = migration_health_->hook.load(std::memory_order_acquire)) hook->Run(MigrationTestHook::Point::kPrepared, request.record.name);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_DECISION_ONCE");
        WriteMigrationJournal(config_.data_dir, journal, &decided);
        decided = true;
        // The decision makes the users change durable: publish it now, as a
        // later completion failure must not leave memory behind the decision.
        if (next_users && users) users->CommitPublication(std::move(*next_users), std::move(next_published_users), users_changed);
        if (auto* hook = migration_health_->hook.load(std::memory_order_acquire)) hook->Run(MigrationTestHook::Point::kAfterDecision, request.record.name);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_AFTER_DECISION_ONCE");
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE"))
            throw std::runtime_error("injected migration completion failure");
        // Closing the store before participant replacement prevents a final
        // destructor WAL flush from writing under the new schema or slot state.
        std::shared_ptr<ChunkStore::UnsyncedArtifacts> unsynced;
        if (store) {
            unsynced = std::make_shared<ChunkStore::UnsyncedArtifacts>();
            store->HandOverUnsyncedOnClose(unsynced);
            store.reset();
            if (unsynced->durability_failed_on_close)
                throw std::runtime_error("a participating table failed a durability step while closing for migration");
        }
        CompleteMigrationJournal(config_.data_dir, journal);
        version_floor_ = DataDirVersionFloor(*ReadDataDirManifest(config_.data_dir));
        if (user_lock.owns_lock()) user_lock.unlock();
        if (!no_op && request.kind == MigrationRequest::Kind::kCreate) {
            auto opened = OpenStore(request.table, TablesDir() / request.table, definition.geometry, kAllGeometryFields,
                definition.options, std::move(creation_admission));
            auto geometry = opened->geometry();
            auto created = std::shared_ptr<Table>(new Table(request.table, TablesDir() / request.table, journal.table_id,
                std::move(geometry), definition.options, std::move(opened), config_.feed_buffer_bytes, migration_health_, config_.feed_linger));
            std::unique_lock lock(tables_mutex_);
            tables_.emplace(request.table, std::move(created));
        } else if (table && table_admitted) {
            if (request.kind == MigrationRequest::Kind::kDrop) {
                RetireTable(*table, previous, FeedEndCause::kDropped);
                RemoveDroppedTree(DroppedDir() / journal.operation_name);
            }
            else {
                auto reopened = OpenStore(request.table, table->dir_, table->geometry().config(), 0U, next_options);
                if (unsynced) reopened->AdoptUnsynced(*unsynced);
                if (request.kind == MigrationRequest::Kind::kDropSlot) {
                    table->InvalidateFeedSlotClaims(request.slot);
                    table->slot_ack_state_->Erase(request.slot);
                }
                table->EndExclusive(std::move(reopened), next_options);
            }
            serving_finished = true;
        }
        return true;
    } catch (...) {
        const auto failure = std::current_exception();
        if (decided) {
            migration_health_->failed.store(true, std::memory_order_release);
            store.reset();
            if (table && table_admitted && !serving_finished) RetireTable(*table, previous, FeedEndCause::kMigrationRecovery);
        } else {
            if (table && store && migration_health_->failed.load(std::memory_order_acquire)) {
                store.reset();
                RetireTable(*table, previous, FeedEndCause::kMigrationRecovery);
            }
            if (table && store) {
                try {
                    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_MIGRATION_RESUME_FAIL_ONCE"))
                        throw std::runtime_error("injected migration preparation resume failure");
                    if (maintenance_stopped) store->StartMaintenanceThread();
                    table->EndExclusive(std::move(store), previous);
                } catch (const std::exception& restore_error) {
                    migration_health_->failed.store(true, std::memory_order_release);
                    store.reset();
                    RetireTable(*table, previous, FeedEndCause::kMigrationRecovery);
                    std::string reason;
                    try { std::rethrow_exception(failure); }
                    catch (const std::exception& original) { reason = original.what(); }
                    throw MigrationRecoveryRequiredError("migration preparation failed: " + reason +
                                             "; cannot resume table: " + restore_error.what());
                }
            }
            if (staging_owned) {
                std::error_code ec;
                std::filesystem::remove_all(staging, ec);
                if (ec) throw std::runtime_error("migration preparation failed and staging cleanup failed: " + ec.message());
            }
            drop_recorded_narrowing();
        }
        if (decided) {
            try { std::rethrow_exception(failure); }
            catch (const std::exception& error) { throw MigrationOutcomeUnknownError(error.what()); }
        }
        std::rethrow_exception(failure);
    }
}

namespace {

// ADD CHECK and DROP NULL check every stored value before admission.
bool ChecksStoredValues(const MigrationRequest& step) {
    return step.kind == MigrationRequest::Kind::kAlter && (step.add_check || step.drop_null);
}

// Check the shape before waiting for any table. A grant may name any
// member of the unit. Grant-only units still bind one grant target.
void RequireMigrationUnit(const std::vector<const MigrationRequest*>& steps) {
    using Kind = MigrationRequest::Kind;
    if (steps.size() > cql::kMaxMigrationSteps)
        throw std::invalid_argument("a migration has at most " + std::to_string(cql::kMaxMigrationSteps) + " steps");
    const bool grants_only = std::all_of(steps.begin(), steps.end(), [](const auto* step) { return step->kind == Kind::kGrant; });
    for (std::size_t i = 0; i < steps.size(); ++i) {
        const auto& step = *steps[i];
        const auto where = "step " + std::to_string(i + 1U) + " of the migration ";
        if (step.kind == Kind::kDrop)
            throw std::invalid_argument(where + "drops the table; run DROP TABLE as a migration of its own");
        if (step.kind == Kind::kCreate && i != 0U)
            throw std::invalid_argument(where + "creates the table; CREATE TABLE can only be the first step");
        if (ChecksStoredValues(step) && i != 0U)
            throw std::invalid_argument(where + "checks stored values; ADD CHECK and ALTER COLUMN ... DROP NULL can only be the first step");
        if (step.kind == Kind::kGrant) {
            if (!step.revoke) RequireValidGrantTable(step.table);
            if (grants_only && step.table != steps.front()->table)
                throw std::invalid_argument(where + "names a different grant target; use one grant target per migration");
            if (!grants_only && std::none_of(steps.begin(), steps.end(), [&](const auto* other) {
                    return other->kind != Kind::kGrant && other->table == step.table;
                })) throw std::invalid_argument(where + "grants or revokes rights outside the migration's tables");
        }
    }
}

}  // namespace

bool TableCatalog::MigrateUnit(const MigrationRequest& request, UserRegistry* users) {
    using Kind = MigrationRequest::Kind;
    RequireWritable("MIGRATE");
    std::vector<const MigrationRequest*> steps{&request};
    for (const auto& step : request.then) steps.push_back(&step);
    RequireMigrationUnit(steps);
    using Member = MigrationMember;
    // SWAP TABLES also admits DDL and drains leases in name order. Step
    // execution follows statement order and shares each member's images.
    std::map<std::string, Member> members;
    // Of a sharded table each part is a member, and a step changes all of them.
    std::map<std::string, std::vector<std::string>> names;
    const auto sharded = Ranges();
    if (request.recorded && std::ranges::any_of(steps, [&](const auto* step) { return sharded->tables.contains(step->table); })) {
        // A repeat is skipped also while its ranges change.
        const std::lock_guard operations(operations_mutex_);
        if (HasAppliedMigration(request, config_.data_dir)) return false;
    }
    std::string first_table;
    for (const auto* step : steps) {
        if (step->kind == Kind::kGrant) continue;
        if (names.empty()) first_table = step->table;
        const auto [found, added] = names.try_emplace(step->table);
        if (added) {
            if (step->kind != Kind::kCreate && sharded->tables.contains(step->table)) found->second = PartsToChange(step->table);
            else found->second.push_back(step->table);
        }
        for (const auto& name : found->second)
            members[name].requires_local_ddl |= step->kind == Kind::kAlter || step->kind == Kind::kCreateSlot;
    }
    const bool creates = request.kind == Kind::kCreate;
    if (!feature_metadata_gate_.lock_shared(request.cancelled)) throw std::runtime_error("migration cancelled");
    std::shared_lock feature_metadata(feature_metadata_gate_, std::adopt_lock);
    if (config_.allow_multiple_processes) throw std::invalid_argument("MIGRATE requires a single-process catalog");
    if (!backup_metadata_gate_.lock_shared(request.cancelled)) throw std::runtime_error("migration cancelled");
    std::shared_lock metadata(backup_metadata_gate_, std::adopt_lock);
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire)) hook->Run(MigrationTestHook::Point::kBeforeAdmission, request.record.name);
    std::unique_lock operations(operations_mutex_);
    migration_health_->Check();
    const auto initial_root = ReadDataDirManifest(config_.data_dir);
    if (!initial_root) throw std::runtime_error("data directory manifest disappeared");
    if (request.recorded) RequireFeature(initial_root->features, *FindFeature("migrations"));
    const auto already_applied = [&] {
        migration_health_->Check();
        if (request.recorded && HasAppliedMigration(request, config_.data_dir)) return true;
        // A fenced table is neither present nor absent until it is recovered.
        for (const auto& entry : members) ThrowIfFenced(entry.first);
        return false;
    };
    if (already_applied()) return false;
    std::filesystem::path staging;
    bool staging_owned = false;
    bool recovery_required = false;
    // Declared before user_lock: runs the users' OnChange after it is released.
    UserRegistry::Wakes users_changed(users);
    std::unique_lock<StatementMutex> user_lock;
    // In a replication group, which publishes the users as a part of its entry.
    std::optional<DecidedUsersChange> decided_users;
    const auto unlock_users = [&] {
        decided_users.reset();
        if (user_lock.owns_lock()) user_lock.unlock();
    };
    // As in Migrate: a first step that checks stored values records its check
    // before catalog admission, and a step that is not decided drops it again.
    // The log of a group carries only finished changes, so there the table takes
    // no statement during the check and its files say nothing of it.
    bool narrowing_recorded = false;
    TableSchema scanned_schema;
    // Of a table that the unit creates: its staged directory, epoch and index.
    std::string staged_name;
    StoreId staged_epoch{};
    std::vector<std::uint8_t> staged_index;
    std::size_t staged_steps = 0U;
    std::optional<decltype(active_staging_)::iterator> staging_registration;
    const auto forget_staging = [&] {
        if (!staging_registration) return;
        std::unique_lock cleanup(operations_mutex_, std::defer_lock);
        if (!operations.owns_lock()) {
            ScopedStatementControl detached(nullptr);
            cleanup.lock();
        }
        active_staging_.erase(*staging_registration);
        staging_registration.reset();
    };
    const auto discard_staging = [&] {
        if (!staging_registration) return;
        unlock_users();
        if (operations.owns_lock()) operations.unlock();
        std::error_code error;
        if (staging_owned) std::filesystem::remove_all(staging, error);
        forget_staging();
        staging_owned = false;
        if (error) throw std::runtime_error("cannot remove unpublished migration staging: " + error.message());
    };
    const auto drop_recorded_narrowing = [&] {
        if (!std::exchange(narrowing_recorded, false) || managed_writes_) return;
        const auto& member = members.at(request.table);
        const auto& table = member.table;
        unlock_users();
        if (operations.owns_lock()) operations.unlock();
        if (migration_health_->failed.load(std::memory_order_acquire) || Find(request.table) != table ||
            !table->Info().schema.pending) return;
        try {
            EndNarrowing(*table, member.previous, [](StoreManifest* manifest) { manifest->schema = WithoutPendingNarrowing(manifest->schema); });
        } catch (const std::exception&) {
            // Logged by EndNarrowing, which fenced the table if needed.
        }
    };
    const auto apply_alter = [&](const MigrationRequest& step, std::size_t i, Member& member) {
        auto& manifest = member.manifest;
        auto& next_options = member.next_options;
        const auto& store = member.store;
        if (step.columns_if_needed && !step.columns_if_needed(step.chunk_column ? *manifest.chunk_schema : manifest.schema))
            return false;
        const auto previous_schema = manifest.schema;
        const auto previous_chunk_schema = *manifest.chunk_schema;
        if (step.narrowing) {
            const auto& [column_name, type] = *step.narrowing;
            if (i == 0U && narrowing_recorded) {
                // The scan checked the values of this schema only.
                if (manifest.schema != scanned_schema)
                    throw std::runtime_error("table '" + request.table + "' changed during the narrowing check");
                manifest.schema = NarrowColumnType(manifest.schema, column_name, type);
            } else {
                const auto at = std::find_if(manifest.schema.columns.begin(), manifest.schema.columns.end(),
                    [&](const auto& column) { return column.name == column_name; });
                if (at == manifest.schema.columns.end()) throw std::invalid_argument("the table has no column " + column_name);
                if (!HoldsEveryValue(at->type, type)) {
                    if (i == 0U) throw std::runtime_error("table '" + request.table + "' changed before the narrowing check");
                    throw std::invalid_argument("step " + std::to_string(i + 1U) + " of the migration narrows column " + column_name +
                        ", which checks stored values; a narrowing can only be the first step");
                }
                manifest.schema = ChangeColumnType(manifest.schema, column_name, type, Conversion::kExact);
            }
        } else if (step.drop_null) {
            if (!narrowing_recorded || manifest.schema != scanned_schema)
                throw std::runtime_error("table '" + request.table + "' changed during the DROP NULL check");
            manifest.schema = chunkdb::DropColumnNull(manifest.schema, *step.drop_null);
        } else if (step.add_check) {
            if (!narrowing_recorded || manifest.schema != scanned_schema)
                throw std::runtime_error("table '" + request.table + "' changed during the ADD CHECK scan");
            manifest.schema = AddPendingCheck(manifest.schema);
        } else step.alter(manifest);
        AlignManifestSchemaDomains(&manifest, previous_schema, previous_chunk_schema);
        if (store) {
            RequireCompatibleColumnAdditions(previous_schema, manifest.schema, *store);
            for (const auto& column : manifest.chunk_schema->columns) {
                if (!column.required || column.has_default ||
                    std::any_of(previous_chunk_schema.columns.begin(), previous_chunk_schema.columns.end(),
                        [&](const auto& old) { return old.id == column.id; })) continue;
                if (store->HasWrittenChunkIdentities())
                    throw std::invalid_argument("chunk column " + column.name +
                        ": a REQUIRED column added to a table needs a DEFAULT for its written chunk identities");
                break;
            }
        }
        RequireCompatibleIndexColumns(manifest.indexes, previous_schema, manifest.schema);
        if (const auto reason = UnsupportedSchemaReason(manifest.schema); !reason.empty()) throw std::invalid_argument(reason);
        manifest.geometry.block_bits = FixedBitsPerBlock(manifest.schema);
        (void)Geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
        next_options = DecodeTableOptions(manifest.options);
        RequireValidTableOptions(next_options);
        RequireCompatibleTableOptions(manifest.features, next_options);
        return true;
    };
    try {
        for (auto& [name, member] : members) {
            member.table = Find(name);
            if (!member.table && !(creates && name == request.table))
                throw TableNotFoundError("table '" + name + "' does not exist");
        }
        if (creates) {
            auto& member = members.at(request.table);
            auto& table = member.table;
            auto& staged_manifest = member.manifest;
            auto& next_options = member.next_options;
            if (!table) {
                if (request.cancelled.stop_requested()) throw std::runtime_error("migration cancelled");
                RequireNewTableName(request.table);
                RequireUnshardedName(request.table);
                staged_name = OperationName(request.table);
                staging = StagingDir() / staged_name;
                const auto [registration, inserted] = active_staging_.insert(staged_name);
                if (!inserted)
                    throw std::runtime_error("migration stage already registered");
                staging_registration = registration;
                operations.unlock();
                // Prepare only private table files here. Grants and the ledger
                // are planned against current metadata at publication.
                std::exception_ptr preparation_failure;
                try {
                    TableDefinition definition{request.geometry, request.options, request.schema};
                    if (request.definition) definition = request.definition();
                    RequireValidTableOptions(definition.options);
                    const auto block_schema = definition.schema.value_or(SingleBitsColumnSchema(definition.geometry.block_bits));
                    if (const auto reason = UnsupportedSchemaReason(block_schema); !reason.empty()) throw std::invalid_argument(reason);
                    const auto geometry = definition.chunk_schema ? Geometry(definition.geometry, block_schema, *definition.chunk_schema)
                                                                 : Geometry(definition.geometry, block_schema);
                    staged_epoch = NewStoreId();
                    staged_manifest = StoreManifest{.features = TableScopedFeatures(initial_root->features),
                        .geometry = definition.geometry,
                        .store_id = staged_epoch, .options = EncodeTableOptions(definition.options),
                        .schema = block_schema, .chunk_schema = geometry.chunk_schema(), .commit_owner = initial_root->commit_owner};
                    next_options = definition.options;
                    staged_steps = 1U;
                    CrashAfterUnitStep("1");
                    for (std::size_t i = 1U; i < steps.size(); ++i) {
                        const auto& step = *steps[i];
                        if (step.table != request.table) continue;
                        if (step.kind == Kind::kAlter) {
                            apply_alter(step, i, member);
                            if (i == staged_steps) CrashAfterUnitStep(std::to_string(++staged_steps));
                        }
                        if (step.kind == Kind::kCreateSlot || step.kind == Kind::kDropSlot)
                            throw std::invalid_argument("CREATE SLOT and DROP SLOT on a table that the same migration creates run in a later migration");
                    }
                    staged_manifest.features = NewTableFeatures(initial_root->features, next_options);
                    EnsureDirectoryPathExists(StagingDir(), true);
                    if (!CreateOwnerOnlyDirectory(staging)) throw std::runtime_error("migration stage already exists");
                    staging_owned = true;
                    if ((staged_manifest.features.incompat & kFeatureSharedDurabilityLog) != 0U)
                        InitializeSharedDurabilityLog(staging, staged_manifest.store_id, staged_manifest.geometry.dims,
                            !next_options.max_disk_bytes, config_.shared_durability_segment_bytes);
                    const Geometry final_geometry(staged_manifest.geometry, staged_manifest.schema, *staged_manifest.chunk_schema);
                    if (!ChunkCoordinateIndex::InitializeEmpty(staging, final_geometry, staged_epoch))
                        throw std::runtime_error("coordinate inventory appeared in migration staging");
                    if (!PublishNewFile(StoreManifestPath(staging), SerializeStoreManifest(staged_manifest)))
                        throw std::runtime_error("migration stage manifest already exists");
                    SyncDirectoryPath(StagingDir());
                    // A concurrent creator may have made the staging parent without syncing its entry yet.
                    SyncDirectoryPath(config_.data_dir);
                    staged_index = LoadFile(staging / kChunkIndexFileName, kEmptyIndexInventoryBytes);
                } catch (const std::exception&) {
                    preparation_failure = std::current_exception();
                }
                if (!preparation_failure) {
                    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
                        hook->Run(MigrationTestHook::Point::kMigrationCreateStaged, request.record.name);
                }
                operations.lock();
                if (already_applied()) {
                    discard_staging();
                    return false;
                }
                table = Find(request.table);
                if (table) discard_staging();
                else if (preparation_failure) std::rethrow_exception(preparation_failure);
            }
            if (table && !request.if_not_exists)
                throw TableExistsError("table '" + request.table + "' already exists; use another name, CREATE TABLE IF NOT EXISTS, or DROP TABLE " + request.table + " first");
        }
        const bool has_existing = std::any_of(members.begin(), members.end(), [](const auto& entry) {
            return entry.second.table != nullptr;
        });
        while (has_existing) {
            if (operations.owns_lock()) operations.unlock();
            // Take all DDL locks before draining any leases. Never wait for
            // a table with catalog serialization or the users lock held.
            for (auto& [name, member] : members) {
                if (!member.table) continue;
                member.ddl = std::unique_lock(member.table->ddl_mutex_);
                if (member.requires_local_ddl) member.table->RequireLocalDdl("MIGRATE");
                member.previous = member.table->Info().options;
                member.next_options = member.previous;
            }
            if (managed_writes_) {
                std::optional<TableSchema> checked;
                // All parts of a sharded table have the same columns.
                const std::span<const std::string> first = names.empty() ? std::span<const std::string>() : names.at(first_table);
                if (request.kind == Kind::kAlter && !first.empty())
                    checked = WithStoredValueCheck(request, members.at(first.front()).table->Info().schema);
                std::function<void(ChunkStore&)> check;
                if (checked)
                    check = [&](ChunkStore& store) {
                        if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
                            hook->Run(MigrationTestHook::Point::kBeforeNarrowingScan, request.table);
                        if (const auto misfit = FindUnfitValue(store, *checked))
                            RefuseStoredValue(request, checked->pending.value(), *misfit);
                    };
                if (!CloseReplicatedUnit(members, request.cancelled, first, check))
                    throw std::runtime_error("migration cancelled");
                if (checked) {
                    narrowing_recorded = true;
                    scanned_schema = std::move(*checked);
                }
            } else if (request.kind == Kind::kAlter) {
                const auto& member = members.at(request.table);
                const auto& table = member.table;
                const auto& previous = member.previous;
                if (request.add_check) {
                    operations.lock();
                    if (already_applied()) return false;
                    operations.unlock();
                    narrowing_recorded = !table->Info().schema.pending.has_value();
                    std::string check_name;
                    RewriteManifest(
                        *table, previous,
                        [&](StoreManifest* manifest) {
                            auto check = request.add_check(manifest->schema);
                            check_name = check.name;
                            manifest->schema = WithPendingCheck(manifest->schema, std::move(check));
                        },
                        "CHUNKDB_FAILPOINT_NARROW_PENDING_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
                    scanned_schema = table->Info().schema;
                    if (const auto failure = ScanNarrowing(*table))
                        throw CheckFailedError(check_name,
                            "cannot add CHECK " + check_name + ": " + *failure + "; change or delete that block first");
                }
                if (request.narrowing || request.drop_null) {
                    const std::string column_name = request.narrowing ? request.narrowing->first : *request.drop_null;
                    const auto schema = table->Info().schema;
                    const auto at = std::find_if(schema.columns.begin(), schema.columns.end(),
                        [&](const auto& column) { return column.name == column_name; });
                    if (at == schema.columns.end()) throw std::invalid_argument("the table has no column " + column_name);
                    if (!request.narrowing || !HoldsEveryValue(at->type, request.narrowing->second)) {
                        operations.lock();
                        if (already_applied()) return false;
                        operations.unlock();
                        narrowing_recorded = !schema.pending.has_value();
                        RewriteManifest(
                            *table, previous,
                            [&](StoreManifest* manifest) {
                                manifest->schema = request.narrowing
                                    ? WithPendingNarrowing(manifest->schema, column_name, request.narrowing->second)
                                    : WithPendingNotNull(manifest->schema, column_name);
                            },
                            "CHUNKDB_FAILPOINT_NARROW_PENDING_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE");
                        scanned_schema = table->Info().schema;
                        if (const auto misfit = ScanNarrowing(*table)) {
                            if (!request.narrowing)
                                throw std::invalid_argument("column " + column_name + " cannot drop NULL: " + *misfit + "; set a value there first");
                            const auto& type = request.narrowing->second;
                            throw std::invalid_argument("column " + column_name + " cannot be narrowed to " + ColumnTypeName(type) + ": " + *misfit + "; " + ColumnTypeRange(type));
                        }
                    }
                }
            }
            for (auto& [name, member] : members) {
                if (!member.table || member.admitted) continue;
                member.store = member.table->BeginExclusive(false, request.cancelled);
                if (!member.store) {
                    if (request.cancelled.stop_requested()) throw std::runtime_error("migration cancelled");
                    break;
                }
                member.admitted = true;
            }
            operations.lock();
            if (already_applied()) {
                ReleaseUnit(members);
                discard_staging();
                drop_recorded_narrowing();
                return false;
            }
            for (const auto& [name, member] : members) {
                if (member.table && (!member.admitted || Find(name) != member.table))
                    throw TableNotFoundError("table '" + name + "' was dropped or replaced during migration admission");
            }
            if (!creates || members.at(request.table).table) break;
            auto winner = Find(request.table);
            if (!winner) break;
            if (!request.if_not_exists) throw TableExistsError("table '" + request.table + "' already exists");
            // A creator won while another member drained. Include its table
            // in a fresh, name-ordered admission. This can happen only once.
            ReleaseUnit(members);
            for (auto& entry : members) entry.second.ddl = {};
            members.at(request.table).table = std::move(winner);
            discard_staging();
        }
        if (request.cancelled.stop_requested()) throw std::runtime_error("migration cancelled");
        const bool created = creates && !members.at(request.table).table;
        PreparedUnit unit{.members = members, .images = {}, .creation_admission = nullptr, .user_change = std::nullopt};
        if (created) {
            RequireUnusedEpoch(staged_epoch);
            if (commit_owner_context_)
                unit.creation_admission = commit_owner_context_->ForStagedTable(staged_name, staged_epoch);
        }
        auto& images = unit.images;
        auto root = ReadDataDirManifest(config_.data_dir);
        if (!root) throw std::runtime_error("data directory manifest disappeared");
        if (request.recorded) {
            images.ledger = ReadMigrationRecords(config_.data_dir);
            RequireFeature(root->features, *FindFeature("migrations"));
        }
        auto record = request.record;
        record.applied_ms = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count());
        images.first_table = first_table;
        if (created) {
            images.staged = staged_name;
            images.tables[request.table] = {.epoch = staged_epoch, .manifest = members.at(request.table).manifest,
                .slots = std::nullopt, .created_index = std::move(staged_index)};
        }
        for (auto& [name, member] : members) {
            if (!member.admitted) continue; // The staged CREATE already has its final image.
            auto& store = member.store;
            store->ThrowIfDurabilityPoisoned();
            // The other members would stop at such a table.
            if (managed_writes_ && store->SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
            store->StopMaintenanceThread();
            member.maintenance_stopped = true;
            store->FlushWalBatchesForReopen();
            const auto id = member.table->store_id_;
            auto current = ReadStoreManifest(member.table->dir_);
            if (!current || current->store_id != id) throw std::runtime_error("migration table identity changed");
            member.manifest = std::move(*current);
            images.tables[name].epoch = id;
        }
        if (managed_writes_ && narrowing_recorded) {
            // As if the files had the check. The first step ends it.
            for (const auto& name : names.at(request.table)) {
                auto& manifest = members.at(name).manifest;
                if (manifest.schema != WithoutPendingNarrowing(scanned_schema))
                    throw std::runtime_error("table '" + request.table + "' changed during the check of its values");
                manifest.schema = scanned_schema;
            }
        }
        bool grants_changed = false;
        std::optional<Users> next_users;
        // Read each member's slot records once, at its first slot step.
        const auto load_slots = [this](Member& member) -> FeedSlotRecords& {
            if (member.slots) return *member.slots;
            if (!member.store)
                throw std::invalid_argument("CREATE SLOT and DROP SLOT on a table that the same migration creates run in a later migration");
            auto& store = *member.store;
            if (store.allow_multiple_processes_) throw std::invalid_argument("feed slots require a single-process table");
            std::unique_lock eviction(store.resources_->stores_mutex_);
            const auto dims = store.geometry().dims();
            const auto id = member.manifest.store_id;
            // In a group the file can lack the last positions.
            if (managed_writes_) member.slots = store.feed_slots_->CaptureRecords(/*keep_archive=*/false).records;
            else member.slots = ReadFeedSlotRecords(member.table->dir_, id, dims).value_or(
                FeedSlotRecords{.epoch = id, .durable_watermark = 0U, .slots = {}, .dims = dims});
            for (const auto& slot : member.slots->slots) member.earlier_slots.insert(slot.name);
            return *member.slots;
        };
        // Sync the baseline only for the first new slot on this table.
        // Retain the effects of earlier DROP SLOT steps on the same member.
        const auto prepare_baseline = [this](Member& member) {
            if (member.baseline_prepared) return;
            member.baseline_prepared = true;
            auto& store = *member.store;
            std::unique_lock eviction(store.resources_->stores_mutex_);
            const auto dims = store.geometry().dims();
            const auto id = member.manifest.store_id;
            member.table->PrepareFeedSlotBaseline(store);
            // The entry of a group gives the slot its position, and the log keeps
            // what no WAL has synced yet.
            if (managed_writes_) return;
            member.completed = store.version_clock_.load(std::memory_order_seq_cst) - 1U;
            store.feed_slots_->Sync(member.completed);
            *member.slots = ReadFeedSlotRecords(member.table->dir_, id, dims).value_or(
                FeedSlotRecords{.epoch = id, .durable_watermark = member.completed, .slots = {}, .dims = dims});
            for (const auto& name : member.dropped_slots)
                std::erase_if(member.slots->slots, [&](const auto& slot) { return slot.name == name; });
        };
        // The users as the steps change them, read once at the first GRANT or
        // REVOKE step under the registry's lock, as Migrate reads them.
        const auto load_users = [&] {
            if (next_users) return;
            if (users && managed_writes_) {
                decided_users.emplace(config_.data_dir, users);
                next_users = users->users_;
            } else if (users) {
                if (!std::filesystem::equivalent(users->data_dir_, config_.data_dir))
                    throw std::invalid_argument("migration users belong to another data directory");
                user_lock = std::unique_lock(users->mutex_);
                if (users->migration_health_) users->migration_health_->Check();
                users->ConfirmPublication();
                users->migration_health_ = migration_health_;
                const auto disk_users = ReadUsersFile(config_.data_dir);
                if (!disk_users) throw std::runtime_error("migration users file disappeared");
                if (users->users_ != *disk_users) {
                    users->CommitPublication(*disk_users,
                        users->PreparePublication(std::make_shared<const Users>(*disk_users)), users_changed);
                }
                next_users = users->users_;
            }
            if (!next_users) throw std::invalid_argument("this server runs without users (--auth none)");
        };
        for (std::size_t i = 0; i < steps.size(); ++i) {
            const auto& step = *steps[i];
            const auto number = std::to_string(i + 1U);
            if (ConsumeFailpointEnv(("CHUNKDB_FAILPOINT_MIGRATION_UNIT_STEP_" + number + "_FAIL_ONCE").c_str()))
                throw std::runtime_error("injected failure in migration step " + number);
            switch (step.kind) {
                case Kind::kCreate:
                    // Prepared above, or a CREATE TABLE IF NOT EXISTS of the table that exists.
                    break;
                case Kind::kAlter:
                    for (const auto& name : names.at(step.table)) {
                        auto& member = members.at(name);
                        if (member.admitted && apply_alter(step, i, member)) member.manifest_changed = true;
                    }
                    break;
                case Kind::kDropIndex:
                    for (const auto& name : names.at(step.table)) {
                        auto& member = members.at(name);
                        if (std::erase_if(member.manifest.indexes, [&](const auto& index) { return index.name == step.index; }) == 0U) {
                            if (step.if_exists) continue;
                            throw TableArgumentError("index_not_found", "index '" + step.index + "' does not exist on table '" + step.table + "'");
                        }
                        member.manifest_changed = member.indexes_changed = true;
                    }
                    break;
                case Kind::kCreateSlot: for (const auto& table_name : names.at(step.table)) {
                    RequireValidFeedSlotName(step.slot);
                    auto& member = members.at(table_name);
                    auto& slots = load_slots(member);
                    RequireFeature(member.store->features(), *FindFeature("feed_slots"));
                    const auto dims = member.store->geometry().dims();
                    // Columns are named in the schema the earlier steps left.
                    const auto filters = MigrationSlotFilters(step, dims, member.manifest.schema);
                    const auto at = std::find_if(slots.slots.begin(), slots.slots.end(), [&](const auto& slot) { return slot.name == step.slot; });
                    if (at != slots.slots.end()) {
                        if (!step.if_not_exists) throw std::invalid_argument("feed slot already exists: " + step.slot);
                        if (at->filters != filters) throw FeedSlotFiltersError("feed slot filters differ from existing slot");
                        if (at->partitions.size() != (step.slot_partitions > 1U ? step.slot_partitions : 0U))
                            throw FeedSlotFiltersError("feed slot partitions differ from existing slot");
                        if (step.slot_owner_given && at->owner != step.slot_owner)
                            throw FeedSlotFiltersError("feed slot owner differs from existing slot");
                        continue;
                    }
                    RequireUserFeedSlotName(step.slot);
                    if (step.slot_owner) RequireValidFeedSlotOwner(*step.slot_owner);
                    if (step.slot_partitions == 0U || step.slot_partitions > kMaxFeedSlotPartitions)
                        throw std::invalid_argument("PARTITIONS must be between 1 and 256");
                    FeedSlotRecord created_slot{step.slot, 0U, false, filters, false, step.slot_owner};
                    if (step.slot_partitions > 1U) {
                        RequireFeature(member.store->features(), *FindFeature("slot_partitions"));
                        created_slot.partitions.assign(step.slot_partitions, FeedSlotPartition{0U, false});
                    }
                    (void)SerializeFeedSlotRecords(FeedSlotRecords{.epoch = member.manifest.store_id, .durable_watermark = 0U,
                        .slots = {created_slot}, .dims = dims});
                    RequireFeedSlotRoom(slots, created_slot);
                    if (!filters.empty()) RequireFeature(member.store->features(), *FindFeature("slot_filters"));
                    prepare_baseline(member);
                    created_slot.written = member.completed;
                    slots.slots.push_back(std::move(created_slot));
                    slots.filter_format = slots.filter_format || !filters.empty();
                    slots.partition_format = slots.partition_format || step.slot_partitions > 1U;
                    member.created_slots.insert(step.slot);
                    member.slots_changed = true;
                }
                break;
                case Kind::kDropSlot: for (const auto& table_name : names.at(step.table)) {
                    RequireValidFeedSlotName(step.slot);
                    auto& member = members.at(table_name);
                    auto& slots = load_slots(member);
                    const auto at = std::find_if(slots.slots.begin(), slots.slots.end(), [&](const auto& slot) { return slot.name == step.slot; });
                    if (at == slots.slots.end()) {
                        if (step.if_exists) continue;
                        throw FeedSlotNotFoundError("unknown feed slot: " + step.slot);
                    }
                    slots.slots.erase(at);
                    member.dropped_slots.push_back(step.slot);
                    member.created_slots.erase(step.slot);
                    member.slots_changed = true;
                }
                break;
                case Kind::kGrant: {
                    load_users();
                    const auto at = next_users->users.find(step.user);
                    if (at == next_users->users.end()) throw std::invalid_argument("user " + step.user + " does not exist");
                    ApplyGrant(at->second, step.table, step.right, step.server_rights, step.revoke);
                    grants_changed = true;
                    break;
                }
                case Kind::kDrop:
                    throw std::logic_error("RequireMigrationUnit admits no DROP TABLE step");
            }
            if (!created || i >= staged_steps) CrashAfterUnitStep(number);
        }
        if (managed_writes_) {
            ChangeEntry decision;
            if (request.recorded) {
                decision.migration = MakeChangeMigration(images.ledger.size(), record);
                images.ledger.push_back(std::move(record));
                // The ledger has its own limits, and no member can refuse later.
                (void)EncodeMigrationRecords(root->data_dir_id, images.ledger);
            }
            AddMemberChanges(unit, &decision);
            if (decision.tables.size() > kMaxChangeTables || decision.slots.size() > kMaxChangeSlots)
                throw TableArgumentError("range_limit", "one change has at most " + std::to_string(kMaxChangeTables) +
                    " tables and " + std::to_string(kMaxChangeSlots) + " slots, and each part of a sharded table counts; use several migrations");
            // The condition of the statement holds for every part already.
            if (!request.recorded && decision.tables.empty() && decision.slots.empty()) return false;
            if (grants_changed)
                if (auto patch = decided_users->Plan([&](Users& planned) { planned = *next_users; }))
                    decision.users = MakeChangeUsers(std::move(*patch));
            PublishReplicatedUnit(unit, std::move(decision), decided_users ? &*decided_users : nullptr, recovery_required);
            forget_staging();
            return true;
        }
        for (auto& [name, member] : members) {
            if (!member.manifest_changed && !member.slots_changed) continue;
            // A slot change carries its own table's manifest to bind redo.
            auto& image = images.tables.at(name);
            image.manifest = std::move(member.manifest);
            if (member.slots_changed) image.slots = std::move(member.slots);
        }
        // When every step's condition already holds, only the ledger append is
        // journaled; the table identity is still validated on replay.
        if (grants_changed) images.users = std::move(next_users);
        images.ledger.push_back(std::move(record));
        const auto journal = MakeMigrationJournal(config_.data_dir, root->data_dir_id, images);
        // Built before the decision, so publishing the users cannot fail after it.
        if (grants_changed && users)
            unit.user_change.emplace(PreparedUnit::UserChange{.registry = *users, .wakes = users_changed, .lock = user_lock,
                .publication = users->PreparePublication(std::make_shared<const Users>(*images.users))});
        PublishUnit(unit, [&](const std::function<void()>& after_decision) {
            CommitMigrationUnit(config_.data_dir, journal, recovery_required, after_decision);
            forget_staging();
        });
        return true;
    } catch (const std::exception& failure) {
        if (recovery_required) {
            migration_health_->failed.store(true, std::memory_order_release);
            forget_staging();
            ReleaseUnit(members);
            throw MigrationOutcomeUnknownError(failure.what());
        }
        try {
            ReleaseUnit(members);
        } catch (const MigrationRecoveryRequiredError& restore_error) {
            discard_staging();
            throw MigrationRecoveryRequiredError("migration preparation failed: " + std::string(failure.what()) +
                                                 "; " + restore_error.what());
        }
        discard_staging();
        drop_recorded_narrowing();
        throw;
    }
}

// Resume every table on a refusal, even if an earlier resume failed. Once
// fenced, wake its waiters by retiring each outstanding admission.
void TableCatalog::ReleaseUnit(std::map<std::string, MigrationMember>& members) {
    std::exception_ptr failure;
    for (auto& [name, member] : members) {
        if (!member.admitted) continue;
        member.admitted = false;
        if (!migration_health_->failed.load(std::memory_order_acquire)) {
            try {
                if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_MIGRATION_RESUME_FAIL_ONCE"))
                    throw std::runtime_error("injected migration preparation resume failure");
                if (member.maintenance_stopped) member.store->StartMaintenanceThread();
                member.table->EndExclusive(std::move(member.store), member.previous);
                continue;
            } catch (const std::exception&) {
                failure = std::current_exception();
                migration_health_->failed.store(true, std::memory_order_release);
            }
        }
        member.store.reset();
        RetireTable(*member.table, member.previous, FeedEndCause::kMigrationRecovery);
    }
    if (failure) {
        try { std::rethrow_exception(failure); }
        catch (const std::exception& error) {
            throw MigrationRecoveryRequiredError("cannot resume migration table: " + std::string(error.what()));
        }
    }
}

void TableCatalog::PublishUnit(PreparedUnit& unit, const std::function<void(const std::function<void()>&)>& decide) {
    auto& members = unit.members;
    const auto migration = unit.images.ledger.empty() ? std::string() : unit.images.ledger.back().name;
    for (auto& entry : members) {
        auto& member = entry.second;
        if (!member.admitted) continue;
        // Before the one decision that stores every member's mode.
        member.store->PreserveFeedRecoveryCutBeforeModeChange(member.next_options.durability_mode);
        member.unsynced = std::make_shared<ChunkStore::UnsyncedArtifacts>();
    }
    if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kPrepared, migration);
    decide([&] {
        if (auto& change = unit.user_change)
            change->registry.CommitPublication(std::move(*unit.images.users), std::move(change->publication), change->wakes);
        if (auto* hook = migration_health_->hook.load(std::memory_order_acquire))
            hook->Run(MigrationTestHook::Point::kAfterDecision, migration);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_MIGRATION_AFTER_DECISION_ONCE");
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE"))
            throw std::runtime_error("injected migration completion failure");
        // Close every store under its old schema before replacing any images.
        for (auto& [name, member] : members) {
            if (!member.admitted) continue;
            member.store->HandOverUnsyncedOnClose(member.unsynced);
            member.store.reset();
            if (member.unsynced->durability_failed_on_close)
                throw std::runtime_error("table '" + name + "' failed a durability step while closing for migration");
        }
    });
    version_floor_ = DataDirVersionFloor(*ReadDataDirManifest(config_.data_dir));
    // Never wait for a table with the users locked.
    if (unit.user_change) unit.user_change->lock.unlock();
    // Reopen all existing stores before returning any of them to service.
    for (auto& [name, member] : members) {
        if (!member.admitted) continue;
        member.store = OpenStore(name, member.table->dir_, member.table->geometry().config(), 0U, member.next_options);
        member.store->AdoptUnsynced(*member.unsynced);
        // The feed gives the new columns the last revision of the entry.
        if (member.revision != 0U) (void)member.store->ApplyReplicatedProgress(member.revision);
        for (const auto& slot : member.dropped_slots) {
            member.table->InvalidateFeedSlotClaims(slot);
            member.table->slot_ack_state_->Erase(slot);
        }
    }
    if (!unit.images.staged.empty()) {
        const auto& name = unit.images.first_table;
        const auto& image = unit.images.tables.at(name);
        const auto& options = members.at(name).next_options;
        auto opened = OpenStore(name, TablesDir() / name, image.manifest->geometry, 0U, options, std::move(unit.creation_admission));
        auto geometry = opened->geometry();
        auto created = std::shared_ptr<Table>(new Table(name, TablesDir() / name, image.epoch,
            std::move(geometry), options, std::move(opened), config_.feed_buffer_bytes, migration_health_, config_.feed_linger));
        std::unique_lock lock(tables_mutex_);
        tables_.emplace(name, std::move(created));
    }
    for (auto& entry : members) {
        auto& member = entry.second;
        if (!member.admitted) continue;
        member.table->EndExclusive(std::move(member.store), member.next_options);
        member.admitted = false;
        if (member.previous.max_disk_bytes != member.next_options.max_disk_bytes) WakeDiskSampler();
    }
}

}  // namespace chunkdb
