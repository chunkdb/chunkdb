#include "backup.hpp"
#include "wal_archive.hpp"
#include "backup_directory.hpp"
#include "backup_windows_path.hpp"

#include <algorithm>
#include <array>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <regex>
#include <set>
#include <utility>

#include "archive_base_format.hpp"
#include "checkpoint.hpp"
#include "chunk_check.hpp"
#include "chunk_file_header.hpp"
#include "statement_control.hpp"
#include "file_permissions.hpp"
#include "change_feed.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/logging.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feed_slot_partitions.hpp"
#include "feed_slots.hpp"
#include "feature_flags.hpp"
#include "migrations_records.hpp"
#include "replication_group.hpp"
#include "replication_writes.hpp"
#include "snapshot_generation.hpp"
#include "store_manifest.hpp"
#include "shared_durability_log.hpp"
#include "commit_owner_bootstrap.hpp"
#include "txn_group.hpp"
#include "txn_requests.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "wal_replay.hpp"
#include "range_store.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {
namespace {
void CheckCancelled(const BackupCancel& cancelled) {
    if (cancelled.stop_requested()) throw std::runtime_error("backup cancelled");
}
std::unique_lock<BackupMaintenanceGate> CancellableLock(BackupMaintenanceGate& gate, const BackupCancel& cancelled) {
    if (!gate.lock(cancelled)) throw std::runtime_error("backup cancelled");
    return std::unique_lock<BackupMaintenanceGate>(gate, std::adopt_lock);
}
struct PinnedFile {
    std::filesystem::path relative;
    std::uint64_t required, observed;
};
// A segment of a chunk's archived history, named by the chunk and the first
// revision, or the base before a segment. A live WAL has such a base after a
// checkpoint that did not finish.
using ArchivedPart = std::pair<ChunkCoord, std::uint64_t>;
struct PinnedArchiveFile {
    std::string table;
    ArchivedPart part;
    PinnedFile file;
};
// The part that an image or a descriptor in a feed archive belongs to. Nothing
// for other names, such as a file that an atomic write left behind.
std::optional<ArchivedPart> ParseArchivedBaseName(std::string name, std::uint8_t dims) {
    constexpr std::string_view image = ".chk";
    if (name.ends_with(image)) name.replace(name.size() - image.size(), image.size(), ".base");
    ArchivedPart part;
    if (!ParseArchiveBaseFileName(name, dims, &part.first, &part.second)) return std::nullopt;
    return part;
}

void CopyPinnedRange(SharedFileHandle& input, std::uint64_t begin, std::uint64_t end, const AtomicFileSink& sink) {
    std::array<std::uint8_t, 65536U> buffer;
    while (begin < end) {
        const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(end - begin, buffer.size()));
        const auto bytes = std::span(buffer).first(count);
        if (input.ReadAt(begin, bytes) != count) throw std::runtime_error("backup required prefix was shortened");
        sink(bytes);
        begin += count;
    }
}

void CopyNativeImage(SharedFileHandle& input, std::uint64_t size, const ChunkFileContext& source,
    const AtomicFileSink& sink) {
    const auto prefix = input.ReadAt(0U, 12U);
    if (prefix.size() != 12U || ReadLe16(prefix, 10U) > kImageMaxSections)
        throw std::runtime_error("invalid backup image directory");
    const auto header_size = ChunkImageHeaderBytes(source.dims, ReadLe16(prefix, 10U));
    const ChunkImageHeaderLimits limits{.max_file_bytes = kMaxChunkImageFileBytes,
        .max_section_stored_bytes = kMaxChunkImageFileBytes, .max_section_raw_bytes = kMaxChunkImageRawBytes,
        .max_total_raw_bytes = kMaxChunkImageRawBytes};
    auto checked = ParseChunkImageHeader(input.ReadAt(0U, header_size), size, source, limits);
    auto target = source;
    target.admitted_features.incompat &= ~kFeatureSharedDurabilityLog;
    checked.info.features.incompat &= ~kFeatureSharedDurabilityLog;
    sink(SerializeChunkImageHeader(target, checked.info, checked.sections, limits));
    CopyPinnedRange(input, header_size, size, sink);
}

}  // namespace

void CopyNativeWal(SharedFileHandle& input, std::uint64_t size, const ChunkFileContext& source,
    const std::vector<WalFrameBoundary>& boundaries, const AtomicFileSink& sink) {
    auto position = static_cast<std::uint64_t>(ChunkWalHeaderBytes(source.dims));
    auto features = ParseChunkWalHeader(input.ReadAt(0U, static_cast<std::size_t>(position)), source);
    features.incompat &= ~kFeatureSharedDurabilityLog;
    auto target = source;
    target.admitted_features.incompat &= ~kFeatureSharedDurabilityLog;
    sink(SerializeChunkWalHeader(target, features));
    for (const auto& boundary : boundaries) {
        if (boundary.end > size) break;
        const auto fixed = input.ReadAt(position, kWalFrameFixedHeaderSize);
        if (fixed.size() != kWalFrameFixedHeaderSize)
            throw std::runtime_error("WAL frame header was shortened");
        const auto crc_at = kWalFrameFixedHeaderSize + ReadLe16(fixed, 22U);
        const auto header_bytes = crc_at + kWalFrameHeaderCrcSize;
        if (boundary.end < position || boundary.end - position < header_bytes)
            throw std::runtime_error("invalid WAL frame boundary");
        if ((ReadLe16(fixed, 20U) & kWalFrameSharedDurability) != 0U) {
            auto header = input.ReadAt(position, header_bytes);
            if (header.size() != header_bytes || ReadLe32(header, crc_at) !=
                Crc32(header.data() + kWalFrameMagicSize, crc_at - kWalFrameMagicSize))
                throw std::runtime_error("WAL frame header changed");
            header[20U] &= static_cast<std::uint8_t>(~kWalFrameSharedDurability);
            auto crc = Crc32(header.data() + kWalFrameMagicSize, crc_at - kWalFrameMagicSize);
            for (std::size_t i = 0U; i < kWalFrameHeaderCrcSize; ++i) {
                header[crc_at + i] = static_cast<std::uint8_t>(crc);
                crc >>= 8U;
            }
            sink(header);
            position += header_bytes;
        }
        CopyPinnedRange(input, position, boundary.end, sink);
        position = boundary.end;
    }
    if (position != size) throw std::runtime_error("WAL prefix lacks a checked frame boundary");
}

namespace {
// The name of one staging directory, which other copies of this catalog leave
// alone. Taken before the directory exists and given back after it is gone.
class StagingClaim {
  public:
    StagingClaim(std::mutex& mutex, std::set<std::string>& names, std::string name)
        : mutex_(mutex), names_(&names), name_(std::move(name)) {
        std::lock_guard lock(mutex_);
        names_->insert(name_);
    }
    StagingClaim(StagingClaim&& other) noexcept
        : mutex_(other.mutex_), names_(std::exchange(other.names_, nullptr)), name_(std::move(other.name_)) {}
    ~StagingClaim() {
        if (!names_) return;
        std::lock_guard lock(mutex_);
        names_->erase(name_);
    }
  private:
    std::mutex& mutex_;
    std::set<std::string>* names_;
    std::string name_;
};
struct StagingCleanup {
    // Released after the destructor removed the directory.
    StagingClaim claim;
    std::filesystem::path path;
    const std::atomic<BackupTestHook*>* stream_hook = nullptr;
    StagingCleanup(StagingClaim&& claim, const std::filesystem::path& path, const std::atomic<BackupTestHook*>* stream_hook)
        : claim(std::move(claim)), path(path), stream_hook(stream_hook) {}
    StagingCleanup(StagingCleanup&& other) noexcept : claim(std::move(other.claim)), stream_hook(other.stream_hook) {
        path.swap(other.path);
    }
    ~StagingCleanup() {
        if (path.empty()) return;
        if (stream_hook)
            if (auto* hook = stream_hook->load(std::memory_order_acquire)) hook->StreamStagingCleanupAttempt(path);
        RemoveBackupStaging(path);
    }
};
class BackupAdmission {
  public:
    // Null admits a private copy, which excludes nothing.
    explicit BackupAdmission(std::atomic_flag* active) : active_(active) {
        if (active_ && active_->test_and_set(std::memory_order_acquire)) throw BackupBusyError("another backup is running");
    }
    BackupAdmission(BackupAdmission&& other) noexcept : active_(std::exchange(other.active_, nullptr)) {}
    ~BackupAdmission() { if (active_) active_->clear(std::memory_order_release); }
  private:
    std::atomic_flag* active_;
};
// Keep the upstream stop callbacks registered until the staged reader is gone.
class BackupStreamCancellation {
  public:
    explicit BackupStreamCancellation(const BackupStreamRequest& request)
        : cancelled_(request.cancelled, ForwardStop{source_}), shutdown_(request.shutdown, ForwardStop{source_}) {}
    [[nodiscard]] BackupCancel token() const noexcept { return source_.get_token(); }
  private:
    struct ForwardStop {
        std::stop_source& source;
        void operator()() const noexcept { source.request_stop(); }
    };
    std::stop_source source_;
    std::stop_callback<ForwardStop> cancelled_, shutdown_;
};
class StagedBackupStream final : public BackupStreamSource {
  public:
    StagedBackupStream(BackupAdmission&& admission, StagingCleanup&& staging,
        std::unique_ptr<BackupStreamCancellation> cancellation, std::unique_ptr<BackupStreamSource> source)
        : admission_(std::move(admission)), staging_(std::move(staging)), cancellation_(std::move(cancellation)),
          source_(std::move(source)) {}
    BackupStreamFragment Next() override {
        const auto fragment = source_->Next();
        if (fragment.last) {
            // The last fragment needs no staged file. A client that has the
            // whole archive can start another backup at once.
            staging_.reset();
            admission_.reset();
        }
        return fragment;
    }
  private:
    // Close the current file before removing staging, and release admission last.
    std::optional<BackupAdmission> admission_;
    std::optional<StagingCleanup> staging_;
    std::unique_ptr<BackupStreamCancellation> cancellation_;
    std::unique_ptr<BackupStreamSource> source_;
};
void Save(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    AtomicWrite(path, bytes, false, false, nullptr, nullptr, false);
}

// The retained IDs whose commits the backup's tables hold: a commit has one
// revision per table, and each table's cut decides. A commit whose tables are
// not in the backup counts when it preceded the cuts.
std::optional<TxnGroupFiles> BackupTxnRequests(TxnRequestLedger& ledger, const CommitOwnerScope& scope,
    const std::vector<BackupTableCut>& cuts, std::uint64_t last_request_at_cut, std::uint64_t last_txn_at_cut) {
    std::vector<std::vector<std::uint8_t>> kept;
    std::uint64_t last = 0U;
    for (auto& record : ledger.Records()) {
        const auto result = ParseCommitGroupDecision(record, scope.directory_id);
        bool known = false;
        bool included = true;
        for (const auto& version : result.versions) {
            if (version.revision == 0U) continue;
            const auto cut = std::find_if(cuts.begin(), cuts.end(),
                [&](const BackupTableCut& table) { return table.epoch == version.table_epoch; });
            if (cut == cuts.end()) continue;
            known = true;
            included = included && version.revision <= cut->revision;
        }
        if (known ? !included : result.txn > last_request_at_cut) continue;
        last = result.txn;
        kept.push_back(std::move(record));
    }
    if (kept.empty()) return std::nullopt;
    return BuildTxnGroupFiles(scope, std::max(last, last_txn_at_cut), last, kept);
}
// The IDs that a member retained at its cut. The log applied each of them with
// its write, so none is newer than the cut, also where its table is gone.
std::optional<TxnGroupFiles> MemberTxnRequests(const CommitOwnerScope& scope,
    const std::vector<std::vector<std::uint8_t>>& records, std::uint64_t last_txn) {
    if (records.empty()) return std::nullopt;
    const auto last = ParseCommitGroupDecision(records.back(), scope.directory_id).txn;
    return BuildTxnGroupFiles(scope, std::max(last, last_txn), last, records);
}
// The root manifest of a member's copy: a standalone directory that names the
// log entry it was taken at.
std::vector<std::uint8_t> MemberBackupManifest(const std::vector<std::uint8_t>& bytes, const BackupReplicationCut& cut) {
    auto manifest = StandaloneManifest(ParseDataDirManifest(bytes));
    SetDataDirReplicationOrigin(&manifest, {.group = cut.group, .genesis = cut.genesis,
        .position = {cut.term, cut.index}, .prefix = cut.prefix});
    return SerializeDataDirManifest(manifest);
}

struct RetainedBackupIndex {
    Geometry geometry;
    ChunkCoordinateIndex index;
    RetainedBackupIndex(const std::filesystem::path& root, const StoreManifest& manifest)
        : geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema),
          index(root, geometry, manifest.store_id, true) {}
};
}

BackupResult TableCatalog::BackupTo(const std::filesystem::path& target, const BackupOptions& options) {
    return CreateBackup(target, options, nullptr);
}

struct TableCatalog::StreamPreparation {
    const BackupCopyProgress& progress;
    std::unique_ptr<BackupStreamCancellation> cancellation;
    std::unique_ptr<BackupStreamSource> source{};
};

std::unique_ptr<BackupStreamSource> TableCatalog::BackupStream(const BackupStreamRequest& request) {
    StreamPreparation stream{.progress = request.progress, .cancellation = std::make_unique<BackupStreamCancellation>(request)};
    (void)CreateBackup({}, BackupOptions{.cancelled = stream.cancellation->token(),
        .linked = request.linked, .users = request.users}, &stream);
    return std::move(stream.source);
}

BackupResult TableCatalog::CreateBackup(const std::filesystem::path& target, const BackupOptions& options,
    StreamPreparation* stream) {
    RequireWritable("backup");
    migration_health_->Check();
    if (config_.allow_multiple_processes)
        throw std::invalid_argument("backup requires a single-process catalog");
    BackupAdmission admission(options.private_copy ? nullptr : &backup_active_);
    CheckCancelled(options.cancelled);
    if (options.feed_archive && (!options.private_copy || !options.cut || options.skip_damaged))
        throw std::logic_error("only a whole private copy at the cut of a member has the feed archive");
    const auto hook = [&](BackupTestHook::Point point, std::string_view table = {}, std::uint64_t revision = 0) {
        if (auto* current = backup_hook_.load(std::memory_order_acquire)) current->Run(point, table, revision);
        CheckCancelled(options.cancelled);
    };
    if (options.private_copy) {
        if (stream) throw std::logic_error("a private copy has no stream");
        EnsureBackupDirectory(target / "tables");
    } else if (!stream) {
        PrepareBackupTarget(config_.data_dir, target, backup_hook_.load(std::memory_order_acquire), options.backup_directory);
        EnsureBackupDirectory(target / "tables");
        hook(BackupTestHook::Point::kAfterTargetGuard);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_TARGET_GUARD_ONCE");
    }
    const auto source_id = [&] {
        if (!feature_metadata_gate_.lock_shared(options.cancelled)) throw std::runtime_error("backup cancelled");
        std::shared_lock feature_metadata(feature_metadata_gate_, std::adopt_lock);
        migration_health_->Check();
        const auto source = ReadDataDirManifest(config_.data_dir);
        if (!source) throw std::runtime_error("backup source catalog manifest disappeared");
        return source->data_dir_id;
    }();
    // Only a private copy can run beside this one. Staging that no running one
    // claims was left by an earlier one.
    RemoveOrphanedBackupStaging(config_.data_dir, source_id, [&](const std::string& name) {
        std::lock_guard lock(backup_staging_mutex_);
        return live_backup_staging_.contains(name);
    });
    const auto stage_alias = config_.data_dir / kBackupStagingName;
    // Staging roots intentionally allow a configured directory alias.
    const auto stage_parent = CanonicalBackupPath(stage_alias);
    EnsureDirectoryPathExists(stage_parent, false);
    const auto stage_path = stage_parent / (StoreIdHex(source_id) + "." + StoreIdHex(NewStoreId()));
    StagingClaim claim(backup_staging_mutex_, live_backup_staging_, stage_path.filename().string());
    hook(BackupTestHook::Point::kBeforeStagingCreate, stage_path.filename().string());
    if (!CreateOwnerOnlyDirectory(stage_path))
        throw std::runtime_error("backup staging directory already exists");
    // Arm cleanup only after this invocation successfully creates the directory.
    StagingCleanup staging{std::move(claim), stage_path, stream ? &backup_hook_ : nullptr};
    SyncDirectoryPath(stage_parent);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_STAGING_CREATE_ONCE");
    WriteBackupStagingOwner(staging.path, source_id);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_STAGING_OWNER_ONCE");
    const auto capture = stream ? staging.path / "capture" : staging.path;
    std::vector<PinnedFile> files;
    std::vector<PinnedFile> materialized_cut_files;
    // By table, the segments in the copy and the live WALs, whose bases it needs.
    std::map<std::string, std::set<ArchivedPart>> archived_parts;
    std::vector<PinnedArchiveFile> archive_files;
    std::map<std::string, StoreManifest> streamed_shared_tables;
    BackupRecord record;
    record.created_at_ms = UnixMillisNow();
    const auto save = [&](const std::filesystem::path& relative, const std::vector<std::uint8_t>& bytes,
                          bool materialized_cut = false) {
        Save(capture / relative, bytes);
        auto& inventory = materialized_cut ? materialized_cut_files : files;
        inventory.push_back({relative, bytes.size(), bytes.size()});
    };
    const auto link = [&](const backup_detail::OpenedDirectory& parent, const std::filesystem::path& source,
                          const std::filesystem::path& relative, std::optional<std::uint64_t> required = {},
                          bool missing_ok = false, bool listed = true) -> std::uint64_t {
        const auto target_path = capture / relative;
#ifdef _WIN32
        (void)parent;
        const auto status = std::filesystem::symlink_status(source);
        if (missing_ok && status.type() == std::filesystem::file_type::not_found) return 0U;
        if (!std::filesystem::is_regular_file(status))
            throw std::runtime_error("backup source is not a regular file: " + source.string());
        const auto observed = std::filesystem::file_size(source);
        EnsureDirectoryPathExists(target_path.parent_path(), false);
        std::filesystem::create_hard_link(source, target_path);
#else
        const auto leaf = source.filename();
        struct stat before{}, after{};
        if (::fstatat(parent.fd(), leaf.c_str(), &before, AT_SYMLINK_NOFOLLOW) != 0) {
            if (missing_ok && errno == ENOENT) return 0U;
            throw BuildErrnoError("cannot inspect backup source", source, errno);
        }
        if (!S_ISREG(before.st_mode)) throw std::runtime_error("backup source is not a regular file: " + source.string());
        const auto observed = static_cast<std::uint64_t>(before.st_size);
        EnsureDirectoryPathExists(target_path.parent_path(), false);
        if (::linkat(parent.fd(), leaf.c_str(), AT_FDCWD, target_path.c_str(), 0) != 0)
            throw BuildErrnoError("cannot pin backup source", source, errno);
        if (::lstat(target_path.c_str(), &after) != 0 || before.st_dev != after.st_dev || before.st_ino != after.st_ino)
            throw std::runtime_error("backup source changed while linking: " + source.string());
#endif
        if (listed) files.push_back({relative, required.value_or(observed), observed});
        return observed;
    };
    std::optional<CommitOwnerScope> commit_owner;
    std::vector<std::uint8_t> owner_bytes;
    std::optional<BackupReplicationCut> replication;
    // The tables of a member change through its log, so only a pause of the
    // log gives them one cut. It needs no leader and no quorum.
    std::unique_ptr<BackupCut> member_cut;
    if (!options.cut && managed_writes_) member_cut = replication_group_->writes->CutForCopy();
    auto* const log_cut = member_cut ? member_cut.get() : options.cut;
    {
        // One capture on a member runs until its files are linked, and the
        // next one waits here. Behind the metadata gate it would keep the log
        // closed to table changes for as long.
        std::unique_lock<BackupMaintenanceGate> capture_turn;
        if (log_cut) capture_turn = CancellableLock(member_capture_gate_, options.cancelled);
        std::shared_lock<BackupMaintenanceGate> feature_metadata;
        // Releases after metadata on failures during the common-cut phase.
        std::unique_lock<BackupMaintenanceGate> cut_admission;
        std::unique_lock<BackupMaintenanceGate> metadata;
        const auto enter_catalog = [&] {
            if (log_cut) log_cut->Await(options.cancelled);
            if (!feature_metadata_gate_.lock_shared(options.cancelled)) throw std::runtime_error("backup cancelled");
            feature_metadata = std::shared_lock(feature_metadata_gate_, std::adopt_lock);
            metadata = CancellableLock(backup_metadata_gate_, options.cancelled);
        };
        enter_catalog();
        struct CaptureTable {
            std::shared_ptr<Table> table{};
            std::optional<Table::BackupPin> pin{};
            std::unique_lock<BackupMaintenanceGate> maintenance{};
            std::uint64_t cut = 0U;
            std::optional<FeedSlots::Capture> slots{};
        };
        const auto inventory = [&] {
            migration_health_->Check();
            if (ReadMigrationJournal(config_.data_dir)) throw MigrationRecoveryRequiredError("backup requires completed migrations");
            std::vector<CaptureTable> tables;
            std::string fenced;
            {
                std::shared_lock lock(tables_mutex_);
                tables.reserve(tables_.size());
                for (const auto& [_, table] : tables_) tables.push_back({.table = table});
                if (!fenced_.empty()) fenced = fenced_.begin()->first;
            }
            // A fenced table is out of service, not absent: the copy would lack it.
            if (!fenced.empty()) ThrowIfFenced(fenced);
            return tables;
        };
        auto tables = inventory();
        // While application is paused no table changes, and statements that
        // wait for it hold what the common cut would wait for.
        const bool common_cut = tables.size() > 1U && !log_cut;
        if (common_cut) {
            // Drop both holds before taking exclusive feature admission in
            // the normal lock order. Refresh the inventory because metadata
            // or a lease cohort could have been admitted in between.
            metadata.unlock();
            feature_metadata.unlock();
            cut_admission = CancellableLock(feature_metadata_gate_, options.cancelled);
            metadata = CancellableLock(backup_metadata_gate_, options.cancelled);
            tables = inventory();
        }
        // Record the last published archive seal before sampling table revisions.
        bool time_certified_anchor = false;
        if (!stream && archiver_) {
            const auto seal = archiver_->BackupSeal(&time_certified_anchor);
            if (seal != 0U) record.archive_anchor = BackupRecord::ArchiveAnchor{archiver_->ChainId(), seal};
        }
        const auto current = ReadDataDirManifest(config_.data_dir);
        if (!current || current->data_dir_id != source_id)
            throw std::runtime_error("backup source catalog identity changed");
        commit_owner = current->commit_owner;
        if (commit_owner)
            owner_bytes = CommitOwnerBootstrap::ReadInactiveRoot(config_.data_dir, *commit_owner);
        else if (std::filesystem::symlink_status(config_.data_dir / "chunkdb.groups.owner").type() !=
                std::filesystem::file_type::not_found) throw std::runtime_error("unclaimed canonical commit owner exists");
        const auto pin_table = [&](CaptureTable& entry) {
            CheckCancelled(options.cancelled);
            hook(BackupTestHook::Point::kBeforeTablePin, entry.table->name());
            try { entry.pin.emplace(entry.table->PinForBackup(options.cancelled)); }
            catch (const TableNotFoundError&) { ThrowIfFenced(entry.table->name()); throw; }
        };
        const auto hold_files = [&](CaptureTable& entry) {
            hook(BackupTestHook::Point::kBeforeMaintenanceWait, entry.table->name());
            entry.maintenance = CancellableLock(entry.pin->store().backup_maintenance_mutex_, options.cancelled);
            entry.pin->store().PassFeedRecoveryCut();
        };
        std::uint64_t last_request = 0U;
        std::uint64_t last_txn = 0U;
        std::vector<std::vector<std::uint8_t>> member_requests;
        const auto sample_requests = [&] {
            last_request = requests_ ? requests_->LastTxn() : 0U;
            last_txn = last_txn_.load();
            // Who asks for a private copy samples these itself.
            if (member_cut) member_requests = Requests().Records();
        };
        const auto read_migrations = [&]() -> std::optional<std::vector<std::uint8_t>> {
            (void)ReadMigrationRecords(config_.data_dir);
            if (!std::filesystem::exists(config_.data_dir / kMigrationsFileName)) return std::nullopt;
            return LoadFile(config_.data_dir / kMigrationsFileName, kMaxMigrationRecordsBytes);
        };
        std::optional<std::vector<std::uint8_t>> migrations;
        std::optional<Users> users;
        // Whether these tables are pinned and nothing is applied.
        const auto pause_application = [&] {
            try {
                for (auto& entry : tables) pin_table(entry);
            } catch (const TableNotFoundError&) {
                // The log dropped it after the inventory.
                return false;
            }
            // A table that was created, dropped or renamed since is another
            // object. The pins keep these ones, so no address comes back.
            return log_cut->Pause([&] {
                std::shared_lock lock(tables_mutex_);
                return std::equal(tables.begin(), tables.end(), tables_.begin(), tables_.end(),
                    [](const CaptureTable& pinned, const auto& served) { return pinned.table == served.second; });
            }, options.cancelled);
        };
        if (log_cut) {
            // An exclusive statement that waits for the leases of writers
            // needs application to go on, and so does a pin behind it. The
            // files come last: application can wait for them.
            while (!pause_application()) {
                tables.clear();
                metadata.unlock();
                feature_metadata.unlock();
                enter_catalog();
                tables = inventory();
            }
            if (member_cut) {
                for (const auto& entry : tables)
                    if ((entry.pin->store().features().incompat & kFeatureTableLineage) == 0U)
                        throw FeatureAdmissionError("feature_disabled", "table_lineage", "table '" + entry.table->name() +
                            "' has no table_lineage, so its backup could not be restored; no backup was made");
            }
            for (auto& entry : tables) hold_files(entry);
        } else {
            for (auto& entry : tables) {
                pin_table(entry);
                hold_files(entry);
            }
        }
        if (common_cut) {
            // Establish every maintenance hold before any revision is read.
            // After the cut, checkpoints must not replace files with newer images.
            std::vector<Table*> ordered;
            ordered.reserve(tables.size());
            for (const auto& entry : tables) ordered.push_back(entry.table.get());
            std::sort(ordered.begin(), ordered.end(), [](const Table* first, const Table* second) {
                return first->store_id() < second->store_id();
            });
            std::vector<Table::AdmissionPause> paused;
            paused.reserve(tables.size());
            for (auto* table : ordered) paused.push_back(table->PauseAdmission(options.cancelled));
            for (auto& entry : tables)
                entry.cut = entry.pin->store().version_clock_.load(std::memory_order_seq_cst) - 1U;
            sample_requests();
            CheckCancelled(options.cancelled);
            // Release admission before linking, flushing, replaying or copying files.
        } else {
            for (auto& entry : tables) {
                entry.cut = entry.pin->store().version_clock_.load(std::memory_order_seq_cst) - 1U;
                // The log changes the slots too. Their file can be older.
                if (log_cut) entry.slots = entry.pin->store().feed_slots_->CaptureRecords(options.feed_archive);
            }
            sample_requests();
        }
        // Freeze the root manifest while feature admission is still held.
        // The table pins preserve the stores while their own files are linked.
        auto catalog_manifest = LoadFile(DataDirManifestPath(config_.data_dir), kDataDirManifestMaxSize);
        const auto ranges = ReadRangeFile(config_.data_dir, source_id);
        if (log_cut) {
            // The log changes these too, so they belong to the same entry.
            migrations = read_migrations();
            if (options.users) users = options.users->Snapshot();
            else users = ReadUsersFile(config_.data_dir);
        }
        if (cut_admission.owns_lock()) cut_admission.unlock();
        else feature_metadata.unlock();
        if (log_cut) {
            replication = log_cut->Resume();
            catalog_manifest = MemberBackupManifest(catalog_manifest, *replication);
        }
        for (auto& entry : tables) {
            const auto& table = entry.table;
            auto pin = std::move(*entry.pin);
            auto maintenance = std::move(entry.maintenance);
            auto& store = pin.store();
            const auto require_healthy = [&] {
                store.ThrowIfDurabilityPoisoned();
                if (store.coordinate_index_->failed())
                    throw std::runtime_error("backup refuses a failed coordinate index");
                if (store.snapshot_generation_mapping_->IsFailed())
                    throw std::runtime_error("backup refuses a failed snapshot generation");
            };
            require_healthy();
            const auto cut = entry.cut;
            hook(BackupTestHook::Point::kAfterCut, table->name(), cut);
            if (!store.write_producers_->Completed(store.version_clock_, cut)) {
                const auto waiting = [&] { hook(BackupTestHook::Point::kWaitingForCompletion, table->name(), cut); };
                (void)store.write_producers_->WaitCompleted(store.version_clock_, cut, std::nullopt,
                    options.cancelled, std::ref(waiting));
                CheckCancelled(options.cancelled);
            }
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_CUT_ONCE");
            require_healthy();
            // Snapshot resident large names first: an eviction may move a
            // batched-only chunk to disk and retire its registry entry. Its
            // name remains in this union even if no directory existed yet.
            std::set<LargeChunkCoord> names;
            {
                std::lock_guard lock(store.large_chunks_mutex_);
                for (const auto& [lc, _] : store.large_chunks_) names.insert(lc);
            }
            const auto source_table = backup_detail::OpenDirectory(store.data_dir_, true);
#ifndef _WIN32
            std::map<LargeChunkCoord, backup_detail::DirectoryIdentity> bindings;
#endif
            for (const auto& large : source_table) {
                const auto name = large.path().filename().string();
                if (!name.starts_with("L_")) continue;
                LargeChunkCoord lc;
                if (!ParseLargeChunkName(name, store.geometry_.dims(), &lc))
                    throw std::runtime_error("backup large chunk name is not canonical");
#ifdef _WIN32
                if (!std::filesystem::is_directory(large.symlink_status()))
                    throw std::runtime_error("unsafe backup chunk directory: " + large.path().string());
#else
                bindings.emplace(lc, backup_detail::IdentifyDirectory(source_table.fd(), name, large.path()));
#endif
                if (large.path() != LargeChunkDirectory(store.data_dir_, lc, store.geometry_.dims()))
                    throw std::runtime_error("backup large chunk path is not canonical");
                names.insert(lc);
            }
            const auto open_shard = [&](const LargeChunkCoord& lc) {
                const auto path = LargeChunkDirectory(store.data_dir_, lc, store.geometry_.dims());
#ifdef _WIN32
                return backup_detail::OpenDirectory(path, true);
#else
                backup_detail::OpenedDirectory shard(path, true, source_table.fd());
                const auto binding = bindings.try_emplace(lc, shard.identity()).first;
                shard.RequireBinding(source_table.fd(), binding->second);
                return shard;
#endif
            };
            const auto table_root = std::filesystem::path("tables") / table->name();
            const auto inventory_path = store.data_dir_ / kChunkIndexFileName;
            const auto inventory_bytes = link(source_table, inventory_path, table_root / kChunkIndexFileName);
            SharedFileInput inventory(capture / table_root / kChunkIndexFileName);
            if (!inventory) throw std::runtime_error("failed to read pinned coordinate inventory");
            const auto index_header = ReadIndexInventory(inventory, inventory_bytes, store.geometry_, store.store_id_,
                [&](const IndexInventoryEntry& entry) {
                    const auto relative = LargeChunkDirectory({}, entry.coord, store.geometry_.dims()) / kChunkIndexFileName;
                    const auto source = store.data_dir_ / relative;
                    link(open_shard(entry.coord), source, table_root / relative, entry.committed_bytes);
                });
            inventory.close();
            if (index_header.compaction_pending || index_header.retained_deletion_floor > cut)
                throw std::runtime_error("backup coordinate inventory is not admitted at its revision cut");
            for (const auto& lc : names) {
                CheckCancelled(options.cancelled);
                hook(BackupTestHook::Point::kBeforeLargeChunkPin, table->name(), cut);
                std::unique_lock registry_lock(store.large_chunks_mutex_);
                const auto registered = store.large_chunks_.find(lc);
                std::shared_ptr<ChunkStore::LargeChunk> large;
                std::unique_lock<ChunkStore::CacheMutex> large_lock;
                if (registered != store.large_chunks_.end()) {
                    large = registered->second;
                    large_lock = std::unique_lock(large->mutex);
                    if (large->retired) throw std::logic_error("retired backup chunk container is registered");
                    registry_lock.unlock();
                }
                // With no resident container, keep registry admission closed
                // only while listing/linking this cold directory. Do not
                // populate the registry or eviction ring for cold files.
                std::set<ChunkCoord> coords;
                const auto directory = LargeChunkDirectory(store.data_dir_, lc, store.geometry_.dims());
                std::optional<backup_detail::OpenedDirectory> shard;
                const auto has_shard = [&] {
#ifdef _WIN32
                    return std::filesystem::symlink_status(directory).type() != std::filesystem::file_type::not_found;
#else
                    // A shard already seen in the table listing must open
                    // successfully even if its name has since disappeared.
                    return bindings.contains(lc) || source_table.HasChild(directory);
#endif
                };
                if (has_shard()) {
                    hook(BackupTestHook::Point::kBeforeSourceDirectoryOpen, table->name(), cut);
                    shard.emplace(open_shard(lc));
                    for (const auto& entry : *shard) {
                        if (entry.path().extension() != ".chk" && entry.path().extension() != ".wal") continue;
                        if (!std::filesystem::is_regular_file(entry.symlink_status()))
                            throw std::runtime_error("unsafe backup chunk file: " + entry.path().string());
                        ChunkCoord coord;
                        if (!ParseChunkFilePath(entry.path().lexically_relative(store.data_dir_), store.geometry_, &coord))
                            throw std::runtime_error("backup chunk path is not canonical");
                        coords.insert(coord);
                    }
                }
                if (large) for (const auto& [coord, _] : large->chunks) coords.insert(coord);
                for (const auto& coord : coords) {
                    CheckCancelled(options.cancelled);
                    std::unique_lock<RegularChunkMutex> chunk_lock;
                    if (large) {
                        const auto resident = large->chunks.find(coord);
                        if (resident != large->chunks.end()) {
                            chunk_lock = LockStatementChunk(resident->second->mutex);
                            store.AwaitStatementChunkFilesLocked(chunk_lock, *resident->second);
                            if (resident->second->wal_repair_failed) throw std::runtime_error("backup refuses an unrepaired WAL");
                            store.FlushWalBatch(coord, resident->second, false);
                        }
                    }
                    // A batched-only chunk can create its directory on flush.
                    if (!shard) {
                        if (!has_shard()) continue;
                        shard.emplace(open_shard(lc));
                    }
                    // Cold chunks remain cold; WALs, including a crash-shaped
                    // tail, are validated only during the private copy phase.
                    for (const auto& path : {ChunkDataPath(store.data_dir_, store.geometry_, coord),
                                            ChunkWalPath(store.data_dir_, store.geometry_, coord)}) {
#ifdef _WIN32
                        const auto relative = store.data_dir_.native().starts_with(L"\\\\?\\")
                            ? std::filesystem::path(BackupWindowsRelativeName(path.native(), store.data_dir_.native()))
                            : path.lexically_relative(store.data_dir_);
#else
                        const auto relative = path.lexically_relative(store.data_dir_);
#endif
                        link(*shard, path, table_root / relative, {}, /*missing_ok=*/true);
                    }
                }
            }
            hook(BackupTestHook::Point::kAfterFlush, table->name(), cut);
#ifndef _WIN32
            // A removed cold shard cannot disappear from the cut, even
            // when it contributed no resident keys or coordinate log.
            source_table.RequireBinding(AT_FDCWD, source_table.identity());
            for (const auto& [lc, expected] : bindings) {
                const auto path = LargeChunkDirectory(store.data_dir_, lc, store.geometry_.dims());
                if (backup_detail::IdentifyDirectory(source_table.fd(), path.filename(), path) != expected)
                    throw std::runtime_error("backup chunk directory changed: " + path.string());
            }
#endif
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_FLUSH_ONCE");
            require_healthy();
            const auto table_manifest = LoadFile(StoreManifestPath(store.data_dir_), kStoreManifestMaxSize);
            save(table_root / "table.manifest", table_manifest);
            const auto ceiling = store.version_clock_ceiling_.load(std::memory_order_acquire);
            if (ceiling <= cut) throw std::runtime_error("backup clock does not exceed its revision cut");
            save(table_root / "chunkdb.version", SerializeVersionClockRecord(ceiling));
            save(table_root / "chunkdb.snapshot", SerializeSnapshotGenerationRecord(2U));
            if (store.shared_durability_log_ && stream) {
                streamed_shared_tables.emplace(table->name(), ParseStoreManifest(table_manifest));
            } else if (store.shared_durability_log_) {
                const auto log = BuildMaterializedDurabilityCut(store.store_id_, store.geometry_.dims(), cut, 2U);
                save(table_root / kSharedDurabilityDirectory / log.segment_name, log.segment, /*materialized_cut=*/true);
                save(table_root / kSharedDurabilityDirectory / kSharedDurabilitySettled, log.settled, /*materialized_cut=*/true);
            }
            const auto initialized = LoadFile(store.data_dir_ / ".chunkdb.initialized", kInitializedMarkerRecordSize);
            if (!IsValidInitializedStoreMarker(initialized)) throw std::runtime_error("backup initialized marker is damaged");
            save(table_root / ".chunkdb.initialized", initialized);
            std::optional<FeedSlotRecords> slots;
            if (!entry.slots) slots = ReadFeedSlotRecords(store.data_dir_, store.store_id_, store.geometry_.dims());
            else if (!entry.slots->records.slots.empty()) slots = std::move(entry.slots->records);
            if (slots) {
                slots->durable_watermark = std::min(slots->durable_watermark, cut);
                for (auto& slot : slots->slots) LowerFeedSlotRecordPositions(slot, slots->durable_watermark);
                save(table_root / kFeedSlotsFileName, SerializeFeedSlotRecords(*slots));
            }
            if (const auto archive = entry.slots ? std::move(entry.slots->archive) : nullptr) {
                // Retention waits for `archive`, and the maintenance hold keeps
                // checkpoints from adding a segment with later changes.
                auto needed_after = std::numeric_limits<std::uint64_t>::max();
                for (const auto& slot : slots.value().slots)
                    if (!slot.lost) needed_after = std::min(needed_after, slot.written);
                auto& parts = archived_parts[table->name()];
                const auto directory = store.data_dir_ / kFeedArchiveDirName;
                if (std::filesystem::symlink_status(directory).type() != std::filesystem::file_type::not_found) {
#ifdef _WIN32
                    const auto source_archive = backup_detail::OpenDirectory(directory, true);
#else
                    const backup_detail::OpenedDirectory source_archive(directory, true, source_table.fd());
#endif
                    for (const auto& item : source_archive) {
                        CheckCancelled(options.cancelled);
                        const auto name = item.path().filename().string();
                        auto part = ParseArchivedBaseName(name, store.geometry_.dims());
                        if (const auto segment = ParseFeedArchiveWalName(name, store.geometry_.dims())) {
                            if (segment->last > cut) throw std::runtime_error("a feed archive segment exceeds its revision cut: " + name);
                            if (segment->last <= needed_after) continue;
                            part = ArchivedPart{segment->coord, segment->first};
                            parts.insert(*part);
                        }
                        if (!part) continue;
                        const auto relative = table_root / kFeedArchiveDirName / name;
                        const auto bytes = link(source_archive, item.path(), relative, {}, /*missing_ok=*/false, /*listed=*/false);
                        archive_files.push_back({table->name(), *part, {relative, bytes, bytes}});
                    }
                }
            }
            record.tables.push_back({table->name(), store.store_id_, cut});
            if (time_certified_anchor)
                record.archive_anchor->captured_through_ms = std::max(record.archive_anchor->captured_through_ms,
                    store.last_commit_time_ms_.load(std::memory_order_acquire));
            hook(BackupTestHook::Point::kAfterPin, table->name(), cut);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_PIN_ONCE");
        }
        migration_health_->Check();
        save("chunkdb.manifest", catalog_manifest);
        if (commit_owner) {
            if (CommitOwnerBootstrap::ReadInactiveRoot(config_.data_dir, *commit_owner) != owner_bytes)
                throw std::runtime_error("backup owner changed during table capture");
            save("chunkdb.groups.owner", owner_bytes);
            // The commits up to every cut have finished, so their IDs are in.
            if (requests_) {
                const auto kept = member_cut ? MemberTxnRequests(*commit_owner, member_requests, last_txn)
                    : BackupTxnRequests(*requests_, *commit_owner, record.tables, last_request, last_txn);
                if (kept) {
                    save(kTxnGroupFile, kept->slot);
                    save(kTxnGroupOwner, kept->owner);
                    save(kTxnRequestsFile, kept->requests);
                }
            }
        }
        if (!log_cut) {
            migrations = read_migrations();
            users = ReadUsersFile(config_.data_dir);
        }
        if (migrations) save(std::string(kMigrationsFileName), *migrations);
        if (ranges) save(std::string(kRangesFileName), EncodeRangeFile(*ranges));
        if (users) save(kUsersFileName, EncodeUsers(*users));
        if (time_certified_anchor)
            record.archive_anchor->captured_through_ms = std::max({record.archive_anchor->captured_through_ms,
                record.archive_anchor->seal, record.created_at_ms, UnixMillisNow(),
                archive_time_floor_ms_.load(std::memory_order_acquire)});
    }
    // From here on nothing may use the served tables: an installation can
    // replace them.
    if (options.linked) options.linked();
    hook(BackupTestHook::Point::kBeforeCopy);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_BEFORE_COPY_ONCE");
    const auto copy_target = stream ? staging.path / "copy" : target;
    if (stream) EnsureBackupDirectory(copy_target / "tables");
    std::map<std::string, std::unique_ptr<RetainedBackupIndex>> retained_indexes;
    if (options.skip_damaged) {
        // A chunk whose staged image or WAL fails the chunkdb_verify checks
        // is left out whole, before any file is copied.
        std::map<std::string, StoreManifest> manifests;
        std::set<std::pair<std::string, ChunkCoord>> chunks, damaged;
        // The pinned WAL prefix: the live file may grow while it is checked.
        std::map<std::pair<std::string, ChunkCoord>, std::uint64_t> wal_prefixes;
        for (const auto& file : files) {
            if (file.relative.extension() != ".chk" && file.relative.extension() != ".wal") continue;
            const auto table_name = std::next(file.relative.begin())->string();
            const auto table_dir = capture / "tables" / table_name;
            auto manifest = manifests.find(table_name);
            if (manifest == manifests.end()) manifest = manifests.emplace(table_name, *ReadStoreManifest(table_dir)).first;
            auto& retained = retained_indexes[table_name];
            if (!retained) retained = std::make_unique<RetainedBackupIndex>(table_dir, manifest->second);
            ChunkCoord coord;
            if (!ParseChunkFilePath(file.relative.lexically_relative(std::filesystem::path("tables") / table_name), retained->geometry, &coord))
                throw std::logic_error("invalid staged chunk name");
            chunks.emplace(table_name, coord);
            if (file.relative.extension() == ".wal") wal_prefixes[{table_name, coord}] = file.observed;
        }
        for (const auto& [table_name, coord] : chunks) {
            CheckCancelled(options.cancelled);
            const auto table_dir = capture / "tables" / table_name;
            const auto& manifest = manifests.at(table_name);
            const auto& retained = *retained_indexes.at(table_name);
            const auto prefix = wal_prefixes.find({table_name, coord});
            const auto check = CheckChunkFiles(table_dir, retained.geometry, manifest.store_id, manifest.features, coord,
                retained.index.EmptyBoundary(coord), std::nullopt, true,
                prefix == wal_prefixes.end() ? std::nullopt : std::optional{prefix->second});
            const auto* damage = check.damage();
            if (damage == nullptr) continue;
            const auto file = damage->path.lexically_relative(table_dir);
            LogMessage(LogLevel::kWarn, LogComponent::kStore, "backup skips a damaged chunk",
                {{"table", table_name}, {"file", file.generic_string()}, {"code", damage->code}, {"detail", damage->detail}});
            record.skipped.push_back({table_name, retained.geometry.dims(), coord, damage->code, file, damage->detail});
            damaged.emplace(table_name, coord);
        }
        std::erase_if(files, [&](const PinnedFile& file) {
            if (file.relative.extension() != ".chk" && file.relative.extension() != ".wal") return false;
            const auto table_name = std::next(file.relative.begin())->string();
            ChunkCoord coord;
            return ParseChunkFilePath(file.relative.lexically_relative(std::filesystem::path("tables") / table_name),
                       retained_indexes.at(table_name)->geometry, &coord) && damaged.contains({table_name, coord});
        });
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_SKIP_DAMAGED_ONCE");
    }
    // Cut producers finished before pinning, and the maintenance hold and
    // chunk locks protected the captured native prefixes. CopyBackupFile
    // syncs each copy and its directory. Install the certificates last.
    for (auto& file : materialized_cut_files) files.push_back(std::move(file));
    for (auto& file : files) {
        CheckCancelled(options.cancelled);
        BackupFileProducer produce;
        const auto table_name = *file.relative.begin() == "tables" ? std::next(file.relative.begin())->string() : std::string{};
        const auto shared = streamed_shared_tables.find(table_name);
        if (shared != streamed_shared_tables.end() && file.relative.filename() == "table.manifest") {
            auto manifest = shared->second;
            manifest.features.incompat &= ~kFeatureSharedDurabilityLog;
            auto bytes = SerializeStoreManifest(manifest);
            file.required = bytes.size();
            produce = [bytes = std::move(bytes)](SharedFileHandle&, const AtomicFileSink& sink) { sink(bytes); };
        }
        if (shared != streamed_shared_tables.end() && file.relative.extension() == ".chk") {
            const auto& manifest = shared->second;
            const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
            ChunkCoord coord;
            if (!ParseChunkFilePath(file.relative.lexically_relative(std::filesystem::path("tables") / table_name), geometry, &coord))
                throw std::logic_error("invalid staged image name");
            const ChunkFileContext source{geometry.dims(), manifest.store_id, coord, manifest.features};
            produce = [source, size = file.required](SharedFileHandle& input, const AtomicFileSink& sink) {
                CopyNativeImage(input, size, source, sink);
            };
        }
        if (file.relative.extension() == ".wal") {
            const auto table_cut = std::find_if(record.tables.begin(), record.tables.end(), [&](const auto& cut) { return cut.name == table_name; });
            const auto table_dir = capture / "tables" / table_name;
            const auto manifest = *ReadStoreManifest(table_dir);
            const Geometry geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
            ChunkCoord coord;
            if (!ParseChunkFilePath(file.relative.lexically_relative(std::filesystem::path("tables") / table_name), geometry, &coord))
                throw std::logic_error("invalid staged WAL name");
            auto payload = std::vector<std::uint8_t>(geometry.ChunkPayloadBytes(), 0U);
            auto presence = std::vector<std::uint8_t>(ChunkPresenceBitmapBytes(geometry), 0U);
            ChunkVars vars;
            std::shared_ptr<const ChunkColumnState> chunk_columns;
            std::uint64_t base = 0, schema = 0, time = 0;
            const auto image_path = ChunkDataPath(table_dir, geometry, coord);
            if (std::filesystem::exists(image_path)) {
                auto image = ParseChunkImage(LoadChunkImageFile(image_path, geometry, coord,
                    manifest.store_id, manifest.features), geometry, coord, manifest.store_id, manifest.features);
                base = image.revision; schema = image.schema_version; time = image.commit_time_ms;
                if (base > table_cut->revision) throw std::runtime_error("backup image exceeds its revision cut");
                payload = std::move(image.payload); presence = std::move(image.presence_bitmap); vars = std::move(image.vars);
                chunk_columns = std::move(image.chunk_columns);
            }
            auto& retained = retained_indexes[table_name];
            if (!retained) retained = std::make_unique<RetainedBackupIndex>(table_dir, manifest);
            const auto boundary = retained->index.EmptyBoundary(coord);
            if (boundary)
                (void)ApplyRetainedEmptyBase(geometry, *boundary, base, time, schema,
                    payload, presence, vars, chunk_columns);
            SharedFileInput input(capture / file.relative);
            if (!input) throw std::runtime_error("failed to read pinned backup WAL");
            std::vector<WalFrameBoundary> boundaries;
            const auto replay = ReplayWalStream(input, file.observed, geometry, coord, manifest.store_id, manifest.features,
                base, schema, &payload, &presence, &vars, &boundaries, &chunk_columns,
                [&] { hook(BackupTestHook::Point::kBeforeWalReplayRead, table_name, table_cut->revision); }, time,
                boundary ? std::optional{WalKnownIdentity{boundary->revision, boundary->commit_time_ms}} : std::nullopt);
            if (!replay.torn_creation && (!replay.replayable ||
                (replay.tail_truncated_or_corrupt && !replay.stopped_at_crash_tail) || !replay.vars_problem.empty()))
                throw std::runtime_error("backup WAL cannot be replayed: " + replay.stop_reason + " " + replay.vars_problem);
            // A cold WAL remains a whole crash-consistent file, including
            // a recoverable tail. Only accepted changes after S require a
            // cropped prefix; restore performs normal crash recovery.
            const bool after_cut = std::any_of(boundaries.begin(), boundaries.end(),
                [&](const auto& boundary) { return boundary.revision > table_cut->revision; });
            if (after_cut) {
                file.required = 0;
                for (const auto& boundary : boundaries) if (boundary.revision <= table_cut->revision) file.required = boundary.end;
                if (file.required == 0U) continue;
            }
            if (const auto parts = archived_parts.find(table_name); parts != archived_parts.end() && !boundaries.empty())
                parts->second.emplace(coord, boundaries.front().revision);
            if (shared != streamed_shared_tables.end()) {
                if (replay.torn_creation) continue;
                file.required = std::min<std::uint64_t>(file.required, replay.valid_end);
                const ChunkFileContext source{geometry.dims(), manifest.store_id, coord, manifest.features};
                produce = [source, size = file.required, boundaries = std::move(boundaries)](
                              SharedFileHandle& pinned, const AtomicFileSink& sink) {
                    CopyNativeWal(pinned, size, source, boundaries, sink);
                };
            }
        }
        if (file.required > file.observed) throw std::logic_error("backup prefix exceeds its captured bound");
        record.files.push_back(CopyBackupFile(capture / file.relative, copy_target, file.relative, file.required,
            options.cancelled, backup_hook_.load(std::memory_order_acquire), produce));
    }
    for (const auto& [table_name, part, file] : archive_files) {
        CheckCancelled(options.cancelled);
        // The rest of a segment that retention removed.
        if (!archived_parts.at(table_name).contains(part)) continue;
        record.files.push_back(CopyBackupFile(capture / file.relative, copy_target, file.relative, file.required,
            options.cancelled, backup_hook_.load(std::memory_order_acquire)));
    }
    hook(BackupTestHook::Point::kAfterCopy);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_BACKUP_AFTER_COPY_ONCE");
    if (!stream) {
        RemoveBackupStaging(staging.path);
        staging.path.clear();
    }
    BackupResult result{record.tables, record.files.size(), 0U, record.skipped, std::move(replication)};
    for (const auto& file : record.files) {
        if (file.size > std::numeric_limits<std::uint64_t>::max() - result.bytes)
            throw std::overflow_error("backup byte count overflows");
        result.bytes += file.size;
    }
    hook(BackupTestHook::Point::kBeforePublish);
    if (commit_owner) {
        if (!feature_metadata_gate_.lock_shared(options.cancelled)) throw std::runtime_error("backup cancelled");
        std::shared_lock owner_check(feature_metadata_gate_, std::adopt_lock);
        if (CommitOwnerBootstrap::ReadInactiveRoot(config_.data_dir, *commit_owner) != owner_bytes)
            throw std::runtime_error("backup owner changed before completion");
    }
    if (stream) {
        RemoveBackupStaging(capture);
        ValidateBackupContents(copy_target, record, options.cancelled);
        auto source = OpenBackupStream(copy_target, std::move(record), options.cancelled, stream->progress);
        stream->source = std::make_unique<StagedBackupStream>(std::move(admission), std::move(staging),
            std::move(stream->cancellation), std::move(source));
        return result;
    }
    if (options.private_copy) return result;
    if (options.before_publish) options.before_publish(result);
    CheckCancelled(options.cancelled);
    CompleteBackup(target, record, options.cancelled);
    return result;
}
} // namespace chunkdb
