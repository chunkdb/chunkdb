#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <exception>
#include <functional>
#include <map>
#include <set>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <stop_token>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/checked_shared_mutex.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunkdb/migration_health.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/server_defaults.hpp"
#include "chunkdb/statement_mutex.hpp"
#include "chunkdb/wal_archive.hpp"

namespace chunkdb {

class ServerByteBudget;
class WalArchiver;

struct StoreManifest;
struct ChangeEntry;
struct ChangeTable;
struct FeatureDefinition;
class ReplicationGroup;
struct ReplicationOptions;
struct ReplicationTree;
struct ElectionDirectory;
struct ReceivedSnapshot;
struct DirectoryLogEntry;
struct BackupOptions;
struct BackupResult;
struct BackupTestHook;
struct BackupStreamRequest;
class BackupStreamSource;
struct MigrationRequest;
struct MigrationRecord;
struct ChangeMigration;
class UserRegistry;
class DecidedUsersChange;
struct Users;
struct RangeRecords;
struct RangeEntry;
struct FollowedRanges;
class RangeRoutes;
struct TablePart;
class RangeStore;
struct HeldTables;
using RangeId = std::uint64_t;

class ProcessLock;
class TxnGroupJournal;
class TxnRequestLedger;
struct CommitRequestBinding;
struct TxnGroupTable;
class CommitOwnerDirectoryContext;
class CommitOwnerContext;
class SlotWatch;
struct FeedSlotClaim;
struct FeedSlotStatus;
class FeedSlotGroup;
struct FeedExcessPool;
struct FeedSlotAckState;
struct FeedSlotRecord;
struct SlotLeadership;

// Conventional table name for callers that explicitly create it.
inline constexpr std::string_view kDefaultTableName = "default";
inline constexpr std::size_t kMaxTableNameLength = 64;

// Table names become directory names: `[a-z0-9][a-z0-9_-]{0,63}`, and not a
// Windows device name (con, prn, aux, nul, com0-com9, lpt0-lpt9).
[[nodiscard]] bool IsValidTableName(std::string_view name) noexcept;
// Whether tables/ can have a table directory of this name: a table name, or the
// hidden name of a part of a sharded table (docs/storage-format/ranges.md),
// which no statement can use.
[[nodiscard]] bool IsTableDirectoryName(std::string_view name);
// Throws std::invalid_argument stating the rule when `name` breaks it.
void RequireValidTableName(std::string_view name);
// A name a new table cannot take: WATCH CATALOG reserves it. A table of this
// name made before keeps working, but cannot be watched.
inline constexpr std::string_view kReservedTableName = "catalog";
// RequireValidTableName, and refuses kReservedTableName: for CREATE TABLE,
// RENAME TO and RESTORE TABLE.
void RequireNewTableName(std::string_view name);
// Throws std::invalid_argument for an option a table cannot use.
void RequireValidTableOptions(const TableOptions& options);

// The named table does not exist (or was dropped).
class TableNotFoundError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// A table of that name already exists.
class TableExistsError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// The named table is fenced (TableCatalog::Fences) and out of service until
// TableCatalog::RecoverTable or a restart.
class TableFencedError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// A commit of several tables or with an ID left its directory decision
// unsettled, so the directory takes no further one until a writer restart.
class TransactionRecoveryRequiredError : public std::runtime_error {
  public:
    TransactionRecoveryRequiredError()
        : std::runtime_error("an earlier commit of several tables or with an ID has an unknown outcome; restart the "
              "server to settle it before another such commit") {}
};

class IndexDdlCommittedError : public std::runtime_error {
  public:
    IndexDdlCommittedError()
        : std::runtime_error("index definition committed; run RECOVER TABLE before using the table") {}
};

// CatalogConfig::startup_stop ended the start of a catalog. The directory is as
// after a crash there.
class StartupStoppedError : public std::runtime_error {
  public:
    StartupStoppedError() : std::runtime_error("the start was stopped before the directory was open") {}
};

// Bits naming TableOptions fields, for CatalogConfig::default_option_fields.
enum TableOptionField : std::uint32_t {
    kOptionFieldDurabilityMode = 1U << 0U,
    kOptionFieldCheckpointUpdates = 1U << 1U,
    kOptionFieldCheckpointWalBytes = 1U << 2U,
    kOptionFieldWalGroupCommitUpdates = 1U << 3U,
    kOptionFieldCheckpointCompression = 1U << 4U,
};

struct CatalogConfig {
    std::filesystem::path data_dir;
    AccessMode access_mode = AccessMode::kReadWrite;
    bool allow_multiple_processes = false;

    // Defaults the server offers for new tables. Existing tables keep their stored
    // options; a field named in default_option_fields must equal every
    // existing table's stored value, or the catalog refuses to open. A relaxed
    // durability mode is the exception: it accepts every stored mode.
    TableOptions default_options;
    std::uint32_t default_option_fields = 0;

    // Shared by all tables (StoreResources).
    std::size_t max_loaded_chunks = kDefaultMaxLoadedChunks;
    std::size_t max_open_wal_streams = 1024;
    bool background_maintenance = false;
    std::size_t background_checkpoint_queue_limit = 4096;
    std::size_t maintenance_workers = 8;
    // Per table: the chunk states kept for open transactions.
    std::size_t txn_history_bytes = kDefaultTxnHistoryBytes;
    std::size_t slot_max_bytes = kDefaultSlotMaxBytes;
    std::chrono::milliseconds slot_sync_interval = kDefaultSlotSyncInterval;
    std::size_t feed_buffer_bytes = kDefaultFeedBufferBytes;
    std::chrono::milliseconds feed_linger{30000};
    QueryLimits query_limits{};
    // How often primary tables with an expire_column start an expiry sweep; zero
    // starts none (tests run them through ExpiryTestAccess).
    std::chrono::milliseconds expiry_interval{1000};
    // Shared by all tables (StoreResources); zero turns a limit off.
    ServerByteLimits byte_limits{};
    // A writer refuses data writes with DISK_FULL while the file system of
    // the data directory has fewer bytes available; zero turns it off.
    std::uint64_t min_free_disk_bytes = 0U;
    // How often a writer samples the free space and the files of tables
    // with a max_disk_bytes option.
    std::chrono::milliseconds disk_check_interval{1000};
    // Continuous WAL archiving; a writer only.
    WalArchiveConfig wal_archive{};
    // Server startup uses this under the directory lock, before activation
    // recovery or publication can change managed state.
    std::function<void()> replication_transport_check{};
    // For a directory that is a member of a replication group, and only for one.
    std::shared_ptr<const ReplicationOptions> replication{};
    // The directory becomes a replication group next. Every other standalone
    // catalog refuses one that has ranges of a cluster.
    bool precedes_group = false;
    // Ends the start between two tables, between two entries of the log and
    // during the scan of a table for an index from the log.
    std::stop_token startup_stop{};
    bool slot_sync_interval_explicit = false;
    // Creation default for eligible fsync-wal primary tables.
    bool shared_durability_log_for_new_tables = true;
    bool measure_wal_durability = false;
    bool prime_relaxed_clock = false;
    bool measure_io_phases = false;
    std::optional<bool> background_relaxed_checkpoints{};
    std::uint64_t shared_durability_segment_bytes = kDefaultSharedDurabilitySegmentBytes;
    // How long the results of commits with an ID stay known, and the bytes
    // they take together; the oldest leave first.
    std::chrono::milliseconds request_id_window = kDefaultRequestIdWindow;
    std::size_t request_id_max_bytes = kDefaultRequestIdMaxBytes;
};

// A catalog configuration whose new-table options and shared budgets come
// from a store configuration. Geometry belongs to each table. `option_fields`
// names the options given explicitly (TableOptionField bits).
[[nodiscard]] CatalogConfig CatalogConfigFromStoreConfig(
    const StoreConfig& config,
    std::uint32_t option_fields = 0);

// A change to some options of a table; unset fields keep their value.
struct TableOptionsUpdate {
    std::optional<DurabilityMode> durability_mode;
    std::optional<std::size_t> checkpoint_update_interval;
    std::optional<std::size_t> checkpoint_wal_bytes;
    std::optional<std::size_t> wal_group_commit_updates;
    std::optional<CheckpointCompression> checkpoint_compression;
    std::optional<std::size_t> var_max_chunk_bytes;
    std::optional<std::size_t> feed_buffer_bytes;
    std::optional<std::size_t> slot_max_bytes;
    // The expire_column by id (0 for none), or by name (empty for none),
    // which ApplyTo looks up in its schema.
    std::optional<std::uint32_t> expire_column;
    std::optional<std::string> expire_column_name;
    // Zero removes the limit.
    std::optional<std::size_t> max_disk_bytes{};

    // Every field set from `options`.
    [[nodiscard]] static TableOptionsUpdate From(const TableOptions& options);
    // Throws std::invalid_argument for an expire_column name that is not a
    // u64 column of `schema`, or with no schema.
    [[nodiscard]] TableOptions ApplyTo(TableOptions options, const TableSchema* schema = nullptr) const;
    [[nodiscard]] bool empty() const noexcept;
};

struct TableInfo {
    std::string name;
    StoreId store_id{};
    GeometryConfig geometry;
    TableSchema schema;
    TableOptions options;
    // Effective limits; options preserves whether each override was set.
    std::size_t feed_buffer_bytes = kDefaultFeedBufferBytes;
    std::size_t slot_max_bytes = kDefaultSlotMaxBytes;
    TableSchema chunk_schema{};
    // A follower table (docs/design/REPLICATION_APPLY.md).
    bool follower = false;
    std::vector<TableIndexDefinition> indexes{};
    std::optional<TableIndexDefinition> building_index{};
    std::uint64_t index_chunks_done = 0U;
    std::uint64_t index_chunks_total = 0U;
    // Of a part of a sharded table.
    std::shared_ptr<const TablePart> part{};
};

struct CatalogTableStatus {
    std::string name;
    // std::nullopt for a fenced table that refuses leases: its store is not
    // open or its feed cleanup failed.
    std::optional<FeatureFlags> features;
    // Why the table is fenced; std::nullopt while it serves.
    std::optional<std::string> fence;
    // Table::SlotFrontierFrozen: fenced, and its slots' durable frontier
    // stopped advancing.
    bool frontier_frozen = false;
    std::optional<StoreId> epoch{};
    bool follower = false;
};

struct CatalogFeatureStatus {
    FeatureFlags directory;
    // Every table, fenced ones included, by name.
    std::vector<CatalogTableStatus> tables;
    bool activation_pending = false;
};

struct TableDefinition {
    GeometryConfig geometry;
    TableOptions options;
    std::optional<TableSchema> schema;
    std::optional<TableSchema> chunk_schema{};
    // A follower of this epoch at revision 0 (docs/design/REPLICATION_APPLY.md).
    std::optional<StoreId> follower_epoch{};
    // The complete table that a replication log decided, with its epoch.
    std::shared_ptr<const StoreManifest> replicated{};
};

// A table refused for a reason a client can test: INVALID_ARGUMENT reason=...
class TableArgumentError : public std::invalid_argument {
  public:
    TableArgumentError(std::string reason, const std::string& message)
        : std::invalid_argument(message), reason_(std::move(reason)) {}
    [[nodiscard]] const std::string& reason() const noexcept { return reason_; }
  private:
    std::string reason_;
};

// RESTORE TABLE found the backup incomplete, damaged or of an unsupported
// format before it published anything. what() can name files on the server.
class InvalidBackupError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// RESTORE TABLE (docs/design/RESTORE_TABLE.md).
struct TableRestoreRequest {
    // A completed backup, already resolved under --backup-dir.
    std::filesystem::path backup;
    // The table cut in the backup, and the name it is restored under.
    std::string table;
    std::string name;
    // Ends the restore before publication; nothing is published then.
    std::stop_token cancelled{};
    // Called before the first and after each copied file: files and bytes
    // copied, and their totals.
    std::function<void(std::uint64_t, std::uint64_t, std::uint64_t, std::uint64_t)> progress{};
    // Only the chunks this area selects (chunkdb_restore --area).
    std::optional<ChunkAreaSelector> area{};
    // Restore an area that splits commits (SelectRestoredArea), or a table
    // without the other tables its cross-table transactions changed.
    bool allow_split = false;
};
struct TableRestoreResult {
    std::string name;
    StoreId epoch{};
    // The lineage: the backed-up epoch and the backup cut.
    StoreId parent_epoch{};
    std::uint64_t fork_revision = 0;
    std::uint64_t files = 0;
    std::uint64_t bytes = 0;
    // With an area: its chunks, and the revisions of the commits it splits.
    std::uint64_t chunks = 0;
    std::vector<std::uint64_t> split_revisions{};
    // Ascending ids of the transactions, as the restored WAL frames name
    // them, that also changed another table of the backup.
    std::vector<std::uint64_t> split_transactions{};
};

struct TablePromotionResult {
    StoreId epoch{};
    StoreId parent_epoch{};
    std::uint64_t fork_revision = 0U;
};

// One table of a catalog. A connection keeps a shared_ptr<Table> for the
// table it selected; every command on it runs under a Lease.
class Table : public std::enable_shared_from_this<Table> {
  public:
    // Keeps the table's store open (not dropped, not being reopened) while a
    // command runs on it. Holds plain pointers: the table cannot leave its
    // catalog, and its store cannot close, while any lease is active.
    class Lease {
      public:
        Lease(Lease&& other) noexcept;
        Lease& operator=(Lease&&) = delete;
        Lease(const Lease&) = delete;
        Lease& operator=(const Lease&) = delete;
        ~Lease();

        [[nodiscard]] ChunkStore& store() const noexcept { return *store_; }

      private:
        friend class Table;
        Lease(Table* table, ChunkStore* store) noexcept;

        Table* table_ = nullptr;
        ChunkStore* store_ = nullptr;
    };

    ~Table();
    Table(const Table&) = delete;
    Table& operator=(const Table&) = delete;

    [[nodiscard]] const std::string& name() const noexcept { return name_; }
    // The name in statements and replies. Every part of a sharded table has the
    // name of its table.
    [[nodiscard]] const std::string& table_name() const noexcept { return table_name_; }
    [[nodiscard]] const StoreId& store_id() const noexcept { return store_id_; }
    // A follower table (docs/design/REPLICATION_APPLY.md), fixed when the
    // table opens: APPLY alone changes its data, schema, tombstones and slots.
    [[nodiscard]] bool follower() const noexcept { return follower_; }
    // Throws TableArgumentError reason=follower for a follower; DDL calls it
    // under ddl_mutex_.
    void RequireLocalDdl(std::string_view verb) const;
    [[nodiscard]] const std::optional<TableLineage>& lineage() const noexcept { return lineage_; }
    // The range of a part of a sharded table, or null for any other table. It
    // never changes.
    [[nodiscard]] const TablePart* part() const noexcept { return part_.get(); }
    // Changes when the table's columns change.
    [[nodiscard]] Geometry geometry() const;
    // Its axes and the size of its chunks, which never change. The bits of a block
    // do.
    [[nodiscard]] const GeometryConfig& shape() const noexcept { return shape_; }
    [[nodiscard]] TableInfo Info(bool include_build = false) const;
    // Waits while the table is being reopened. std::nullopt once it was
    // dropped: a table of the same name created later is another table.
    [[nodiscard]] std::optional<Lease> Acquire();
    // Never waits: std::nullopt while the table is not open, as while an
    // exclusive statement holds or waits for it, after a failure (its feed
    // cleanup included), or once it was dropped.
    [[nodiscard]] std::optional<Lease> TryAcquire();
    // For the thread that applies the replication log. It enters even while
    // an exclusive statement waits for the leases of writers, which wait for
    // this very application. It waits once that statement has the table.
    [[nodiscard]] std::optional<Lease> AcquireForApply();
    // Waits until no backup owns the table's files. The caller holds no
    // lease: the backup may be draining them.
    void AwaitBackupFiles();

    [[nodiscard]] std::unique_ptr<FeedSubscription> SubscribeFeed(const FeedOptions& options = {});
    [[nodiscard]] std::size_t FeedBufferBytes() const noexcept { return effective_feed_buffer_bytes_.load(std::memory_order_acquire); }
    // Ends existing subscriptions; another subscription can start a fresh feed.
    void StopFeed();

    // Create, drop, advance and archive-reader creation require exclusive table
    // access; callers must not hold a Lease. Listing may hold a Lease.
    // Positions are persisted atomically and synced.
    // `owner` is recorded with a new slot. With `owner_given`, an existing
    // slot that IF NOT EXISTS keeps must have that owner too. `partitions`
    // is 1 for a slot without partitions, or 2 to 256; an existing slot that
    // IF NOT EXISTS keeps must have as many. The log of a replication group
    // changes the slots of its tables, so there TableCatalog has both statements.
    [[nodiscard]] FeedSlot CreateFeedSlot(std::string_view name, bool if_not_exists = false, const FeedSlotFilters& filters = {},
        std::optional<std::string> owner = std::nullopt, bool owner_given = false, std::uint32_t partitions = 1U);
    void DropFeedSlot(std::string_view name, bool if_exists = false);
    [[nodiscard]] std::vector<FeedSlot> ListFeedSlots(bool include_lost = false, std::string_view prefix = {},
        const std::function<void(std::size_t)>& reserve = {});
    // ListFeedSlots on a TryAcquire lease: std::nullopt when TryAcquire gives none.
    [[nodiscard]] std::optional<std::vector<FeedSlot>> TryListFeedSlots(bool include_lost = false);
    struct FeedCounts {
        std::size_t slots = 0U;
        std::size_t watches = 0U;
        std::size_t feed_bytes = 0U;
    };
    // Durable slots, lost ones included, open watches, slot watches included,
    // and the bytes the live feed buffers, under `lease`, a lease of this
    // table.
    [[nodiscard]] FeedCounts CountFeeds(const Lease& lease) const;
    [[nodiscard]] std::size_t FeedBytes(const Lease& lease) const;
    struct FileStats {
        std::optional<std::uint64_t> image_bytes{};
        std::optional<std::uint64_t> wal_bytes{};
        std::optional<std::uint64_t> archive_bytes{};
        std::optional<std::uint64_t> index_bytes{};
    };
    [[nodiscard]] FileStats SampledFileStats() const;
    // Whether the durable frontier of this table's slots stopped advancing,
    // under `lease`, a lease of this table: it has a slot that is not lost
    // and its store is fail-closed after a durability failure, which stops
    // slot passes until RECOVER TABLE or a restart.
    [[nodiscard]] bool SlotFrontierFrozen(const Lease& lease) const;
    [[nodiscard]] std::vector<std::uint32_t> ResolveFeedColumns(const std::vector<std::string>& names);
    // Monotonic, in this epoch, and no higher than the durable frontier. The
    // streaming layer must additionally check its last revision sent.
    void AdvanceFeedSlot(std::string_view name, FeedPosition position);
    [[nodiscard]] FeedArchiveReader ReadFeedArchive(FeedPosition after);

    // Local expiry status for a primary table with an expire_column.
    struct ExpiryStatus {
        // Time since the start of the last completed sweep, or since expiry
        // started on the table before one completed.
        std::uint64_t lag_ms = 0U;
        std::uint64_t expired_blocks = 0U;
        std::uint64_t failed_passes = 0U;
    };
    [[nodiscard]] std::optional<ExpiryStatus> Expiry(std::uint64_t now_ms) const;

  private:
    friend struct CatalogFeedTestAccess;
    friend struct ExpiryTestAccess;
    friend class SlotWatch;
    friend class TableCatalog;
    friend struct FeedSlotTestAccess;
    friend class WalArchiver;
    friend class FeedSubscription;
    friend struct FeedTestAccess;
    friend struct BackupTestAccess;
    friend struct FeatureActivationTestAccess;
    friend struct CatalogTxnTestAccess;
    // With `slot`, a slot watch's live reader: ring entries unprojected, in no projection group.
    [[nodiscard]] std::unique_ptr<FeedSubscription> SubscribeFeed(const FeedOptions& options, bool slot);
    void ReleaseFeed(const std::shared_ptr<ChangeFeed>& feed);
    void SetReplicationCapture(ChunkStore& store, bool enabled);
    // `leadership` is that of the leader of a replication group, or null. Claims
    // of an earlier term end here.
    [[nodiscard]] std::pair<FeedSlot, std::shared_ptr<FeedSlotClaim>> ClaimFeedSlot(std::string_view name, const FeedOptions& options,
        bool takeover, std::string user, const std::function<void(std::string_view)>& authorize_owner, std::string peer = {},
        const SlotLeadership* leadership = nullptr);
    // The parts of CREATE SLOT that change nothing. The slot that a statement
    // asks for, without a position.
    [[nodiscard]] static FeedSlotRecord NewFeedSlot(std::string_view name, const FeedSlotFilters& filters,
        std::optional<std::string> owner, std::uint32_t partitions);
    // The slot that has the name, or nothing. Throws if it is another one than
    // the statement asks for.
    [[nodiscard]] std::optional<FeedSlot> KeepsFeedSlot(const FeedSlotRecord& wanted, bool owner_given);
    // Throws if the open or closed store cannot take the slot.
    void RequireNewFeedSlot(const ChunkStore& store, const FeedSlotRecord& wanted) const;
    [[nodiscard]] FeedSlotStatus ReadClaimedFeedSlotStatus(const std::shared_ptr<FeedSlotClaim>& claim,
        SlotWatch* ready_slot = nullptr);
    [[nodiscard]] FeedSlot ReadClaimedMemberSlot(const std::shared_ptr<FeedSlotClaim>& claim);
    // Under exclusive admission, after the slot has been dropped.
    void InvalidateFeedSlotClaims(const std::string& name);
    [[nodiscard]] std::vector<FeedSlot> ListFeedSlots(const Lease& lease, bool include_lost, std::string_view prefix = {},
        const std::function<void(std::size_t)>& reserve = {});
    // Binds an unowned slot or authorizes the claim against its recorded owner.
    [[nodiscard]] std::string BindClaimedFeedSlotOwner(const std::shared_ptr<FeedSlotClaim>& claim,
        const std::function<void(std::string_view)>& authorize_owner);
    // The recorded owner, authorized, or nothing for a slot without one.
    [[nodiscard]] std::optional<std::string> ClaimedFeedSlotOwner(const std::shared_ptr<FeedSlotClaim>& claim,
        const std::function<void(std::string_view)>& authorize_owner);
    void StageClaimedFeedSlotAck(const std::shared_ptr<FeedSlotClaim>& claim, FeedPosition position);
    bool TryStageClaimedFeedSlotAck(const std::shared_ptr<FeedSlotClaim>& claim, FeedPosition position);
    // Updates written as soon as the final ACK is published, before retention.
    void PersistClaimedMemberAck(const std::shared_ptr<FeedSlotClaim>& claim, FeedPosition position, std::uint64_t& written);
    void FlushClaimedFeedSlotAcks(const std::shared_ptr<FeedSlotClaim>& claim, bool force);
    void SyncClaimedFeedSlot(const std::shared_ptr<FeedSlotClaim>& claim);
    // An empty name captures a table range for watches that validate their own claims.
    [[nodiscard]] FeedArchiveReader ReadFeedArchiveForSlot(std::string_view name, FeedPosition after);
    enum class State { kOpen, kBusy, kFailed, kGone };

    Table(
        std::string name,
        std::filesystem::path dir,
        StoreId store_id,
        Geometry geometry,
        TableOptions options,
        std::shared_ptr<ChunkStore> store,
        std::size_t feed_buffer_bytes,
        std::shared_ptr<MigrationHealth> migration_health,
        std::chrono::milliseconds feed_linger = std::chrono::milliseconds(30000));
    // Blocks new leases, waits for running ones and hands out the store.
    [[nodiscard]] std::shared_ptr<ChunkStore> BeginExclusive(bool closing = false, std::stop_token cancelled = {}, bool* admitted = nullptr);
    // The same for every table of one change. None closes while it waits for
    // another: all serve until no backup has a pin, and then all still take
    // entries of a replication log until the last lease ends. Otherwise an entry
    // for a closed table would hold up the whole log, and with it the writers that
    // have the others. The stores in the order of the tables, or none after
    // `cancelled`. Without that token the stop of the statement throws. Throws
    // TableNotFoundError if a table is gone. All tables are open again then.
    //
    // `check` reads the content of some of them, which can take long. It runs while
    // those take no statement and the others still serve. An entry of the log can
    // change one meanwhile, and then it runs once more on that one when all are
    // closed. Its exception opens all of them.
    struct ContentCheck {
        std::vector<std::size_t> tables{};
        std::function<void(ChunkStore& store)> run{};
    };
    [[nodiscard]] static std::vector<std::shared_ptr<ChunkStore>> BeginExclusiveAll(
        std::span<const std::shared_ptr<Table>> tables, std::stop_token cancelled = {},
        const ContentCheck* check = nullptr);
    // The last step of both, under mutex_ with the table busy and no lease.
    [[nodiscard]] std::shared_ptr<ChunkStore> TakeStoreLocked(bool admitted);
    // Ends BeginExclusive: serving again with `store`, or gone when null.
    void EndExclusive(std::shared_ptr<ChunkStore> store, const TableOptions& options,
                      bool check_feed_error = false);
    void ReleaseLease() noexcept;
    [[nodiscard]] std::optional<Lease> TryAcquireForArchive(const char** fence_reason);
    // Backup drains ordinary admission without detaching the feed, closing
    // the store or changing its maintenance owner.
    class AdmissionPause {
      public:
        AdmissionPause(AdmissionPause&&) noexcept = default;
        AdmissionPause(const AdmissionPause&) = delete;
        AdmissionPause& operator=(const AdmissionPause&) = delete;
        ~AdmissionPause();
      private:
        friend class Table;
        explicit AdmissionPause(std::shared_ptr<Table> table) noexcept : table_(std::move(table)) {}
        std::shared_ptr<Table> table_;
    };
    // The thread that applies a replication log writes to a paused table too,
    // unless `application` holds it back. A copy stops that thread itself.
    [[nodiscard]] AdmissionPause PauseAdmission(std::stop_token cancelled, bool application = false);
    // A pause of the archiver, which holds a lease itself. Empty when another
    // operation has the table or when the other leases last until `deadline`.
    // An archiving directory has no replication log that could still apply.
    [[nodiscard]] std::optional<AdmissionPause> TryPauseAdmission(
        std::chrono::steady_clock::time_point deadline, std::stop_token cancelled);
    [[nodiscard]] std::optional<Lease> TryAcquireForTransaction();
    [[nodiscard]] std::optional<Lease> AcquireUntil(
        std::chrono::steady_clock::time_point deadline, std::stop_token cancelled);
    void ResumeAdmission() noexcept;
    void FailFeed(std::exception_ptr error);
    class BackupPin {
      public:
        BackupPin(BackupPin&& other) noexcept;
        BackupPin(const BackupPin&) = delete;
        BackupPin& operator=(const BackupPin&) = delete;
        ~BackupPin();
        ChunkStore& store() const noexcept { return *store_; }
      private:
        friend class Table;
        BackupPin(std::shared_ptr<Table> table, std::shared_ptr<ChunkStore> store)
            : table_(std::move(table)), store_(std::move(store)) {}
        std::shared_ptr<Table> table_;
        std::shared_ptr<ChunkStore> store_;
    };
    [[nodiscard]] BackupPin PinForBackup(std::stop_token cancelled);
    void ReleaseBackupPin() noexcept;
    void PrepareFeedSlotBaseline(ChunkStore& store);
    [[nodiscard]] bool RetainIdleFeed() const;
    void StopFeedLingerTimer();
    void StartFeedLingerTimer();
    [[nodiscard]] bool ExpireFeedLinger(std::stop_token cancelled);
    // Expiry passes run on `pool` (table_expiry.cpp). RequestExpiry starts a
    // sweep unless one runs or, without `now`, the last one ended less than
    // `interval` ago. Only a primary table with an expire_column can start a
    // sweep; StopExpiry returns once no pass runs or can run.
    struct ExpiryJob;
    [[nodiscard]] bool ExpiryEnabled() const;
    void RequestExpiry(const std::shared_ptr<MaintenancePool>& pool, std::chrono::milliseconds interval, bool now = false);
    void StopExpiry() noexcept;
    // Publishes the reopened table's options under mutex_ after leases drain.
    void SetOptionsLocked(const TableOptions& options);
    void QuarantineFeedLinger(const std::exception& error, std::shared_ptr<ChunkStore> store, bool admitted) noexcept;
    // Why a table in its catalog refuses commands; nullptr when it does not.
    [[nodiscard]] const char* FenceReason() const;
    // Open with a store that is neither fail-closed nor without its feed.
    [[nodiscard]] bool ServesUnfenced() const;
    // Why `store` refuses changes until it is reopened; nullptr when it does not.
    [[nodiscard]] static const char* StoreFenceReason(const ChunkStore& store);

    const std::string name_;
    const std::filesystem::path dir_;
    const StoreId store_id_;
    mutable std::mutex file_stats_mutex_;
    FileStats file_stats_{};
    const std::optional<TableLineage> lineage_;
    const std::shared_ptr<const TablePart> part_;
    const std::string table_name_;
    const GeometryConfig shape_;
    const bool follower_;
    const std::size_t feed_buffer_bytes_;
    std::atomic<std::size_t> effective_feed_buffer_bytes_;
    const std::chrono::milliseconds feed_linger_;
    // Timer control precedes exclusive admission. The worker never takes it.
    std::mutex feed_timer_control_mutex_;
    mutable std::mutex feed_timer_mutex_;
    std::condition_variable_any feed_timer_cv_;
    std::optional<std::chrono::steady_clock::time_point> feed_linger_deadline_;
    std::jthread feed_linger_timer_;
    std::atomic<bool> feed_timer_finished_{true};
    // Guards the expiry members; never held while a pass runs.
    std::mutex expiry_mutex_;
    bool expiry_stopped_ = false;
    std::shared_ptr<ExpiryJob> expiry_;
    std::shared_ptr<MaintenancePool> expiry_pool_;
    std::shared_ptr<MaintenanceTask> expiry_task_;
    std::atomic<bool> feed_cleanup_failed_{false};
    // Published before the exclusive section ends watches on this table.
    std::atomic<FeedEndCause> watch_end_cause_{FeedEndCause::kStopped};
    const std::shared_ptr<MigrationHealth> migration_health_;
    Geometry geometry_;

    // Leases take no lock: an acquirer counts itself in active_leases_ and
    // then checks state_; an exclusive operation sets state_ to kBusy and
    // then waits for the count to drain. Both sides use sequentially
    // consistent operations, so one of them always sees the other.
    std::atomic<State> state_{State::kOpen};
    std::atomic<std::size_t> active_leases_{0};
    // Waiting only: exclusive operations for leases to drain, acquirers for
    // a reopen to finish. Also guards options_.
    mutable std::mutex mutex_;
    std::condition_variable_any cv_;
    using DdlMutex = StatementMutex;
    DdlMutex ddl_mutex_;
    std::size_t backup_pins_ = 0;
    // Under mutex_, only during an admission pause or before several tables
    // close together.
    bool application_paused_ = false;
    std::size_t backup_pin_waiters_ = 0;
    // Written only while state_ is kBusy and no lease is active.
    std::shared_ptr<ChunkStore> store_;
    TableOptions options_;
    std::shared_ptr<const std::vector<TableIndexDefinition>> indexes_{};
    // Index DDL changes this under both ddl_mutex_ and mutex_.
    std::shared_ptr<TableIndexBuild> index_build_{};
    // Requested before the table closes for good without its DDL mutex. A scan
    // for an index has a pin, and the close would wait for its end.
    std::stop_source index_scan_stop_{};
    // Changes to expire_column reset these under mutex_ with no leases active.
    // A sweep updates its counters and frontier while holding a lease.
    std::uint64_t expiry_generation_ = 0U;
    std::atomic<std::uint64_t> expiry_frontier_ms_{0U};
    std::atomic<std::uint64_t> expired_blocks_{0U};
    std::atomic<std::uint64_t> expiry_failed_passes_{0U};
    // Protected with options_ by mutex_.
    std::size_t slot_max_bytes_ = kDefaultSlotMaxBytes;
    std::shared_ptr<ChangeFeed> feed_;
    std::size_t feed_subscriptions_ = 0;
    // Per slot, the claims of its watches: one, or one per set of partitions.
    std::map<std::string, std::vector<std::weak_ptr<FeedSlotClaim>>> slot_claims_;
    std::map<std::string, std::shared_ptr<FeedSlotGroup>, std::less<>> slot_groups_;
    // Created on the first group attach of this table writer. Generations
    // from an earlier writer cannot qualify an ACK against this one.
    std::optional<StoreId> slot_member_incarnation_{};
    std::uint64_t next_slot_member_generation_ = 1U;
    // The term of the leader that the claims and groups belong to.
    std::uint64_t slot_term_ = 0U;
    std::shared_ptr<FeedSlotAckState> slot_ack_state_;
    std::shared_ptr<std::atomic<std::size_t>> slot_output_bytes_ = std::make_shared<std::atomic<std::size_t>>(0U);
    std::shared_ptr<std::atomic<std::size_t>> slot_continuation_bytes_ = std::make_shared<std::atomic<std::size_t>>(0U);
    std::shared_ptr<FeedExcessPool> slot_excess_;
    // What the catalog's last disk sample found for the max_disk_bytes
    // option (TableCatalog::SampleDisk).
    std::atomic<bool> disk_limit_reached_{false};
    std::atomic<std::uint64_t> disk_used_bytes_{0U};
    std::atomic<std::uint64_t> disk_limit_bytes_{0U};
};

// A table that refuses its commands until TableCatalog::RecoverTable or a
// restart recovers it: after a failure that left it out of service, or while
// its store is fail-closed after a durability failure or its feed cleanup
// failed.
struct TableFence {
    std::string table;
    std::string reason;
    // What it served last; std::nullopt when it never served.
    std::optional<TableInfo> info;
    // Requested only by metrics, for a table outside the serving catalog.
    std::optional<Table::ExpiryStatus> expiry{};
    bool catalog_uncertain = false;
};

struct CatalogTableView {
    std::string name{};
    // Pins the table's metadata and epoch even if its catalog name is retired.
    std::shared_ptr<Table> table{};
    bool fenced = false;
    bool catalog_uncertain = false;
};

struct CatalogTxnSnapshot {
    std::string name{};
    std::shared_ptr<Table> table{};
    std::unique_ptr<TxnSnapshot> snapshot{};
    std::exception_ptr unavailable{};
};

struct CatalogTxnParticipant {
    std::shared_ptr<Table> table;
    const TxnSnapshot* snapshot = nullptr;
};

struct CatalogTxnLease {
    // The lease releases before its table owner is destroyed.
    std::shared_ptr<Table> table;
    Table::Lease lease;
};

// An index that no definition names yet. Its table captures every write for it
// until TableCatalog::PublishIndex or DiscardIndex ends the build, so each one
// needs one of them.
struct PreparedIndex {
    std::shared_ptr<Table> table{};
    std::shared_ptr<TableIndexBuild> build{};
    [[nodiscard]] explicit operator bool() const noexcept { return build != nullptr; }
};

// Runs once the table captures its writes for a build, before the scan and
// before the DDL mutex of the table is free. It takes no lock of the catalog. `change` is the ALTER that would publish the index. Its
// revision is the first one that the table had not given by then.
using IndexCaptured = std::function<void(const PreparedIndex& index, const ChangeTable& change)>;

// What a statement changes in a directory besides the content of its tables.
enum class CatalogChange : std::uint8_t {
    kTable,  // CREATE, ALTER or DROP TABLE.
    kUsers,
    kRename,
    kSwap,
    kIndex,
    kSlot,
    kMigration,
    kFeature,
    kParts,  // Sharded tables and the parts of a range that comes or goes.
};

// The tables of one data directory (docs/storage-format/directory-layout.md):
// `chunkdb.manifest`, the writer lock, and one store per `tables/<name>/`.
// Tables share one StoreResources, so the cache and WAL-stream budgets cover
// all of them.
class TableCatalog {
    friend class CommandEngine;
    friend class ReplicationWrites;
    friend class TxnGroupJournal;
    // With `request`, which the caller holds admitted, one table is enough and
    // the result stays known under its ID. With `source`, APPLY GROUP commits
    // that source transaction's parts on follower tables; the group still
    // takes an id of this directory. A commit has at most one of them.
    std::string CommitTxnGroup(std::vector<TxnGroupTable> tables, std::chrono::milliseconds remaining,
        const CommitRequestBinding* request = nullptr, const CommitTxn* source = nullptr);
    // The retained IDs; throws without the exclusive writer.
    [[nodiscard]] TxnRequestLedger& Requests() const;
    std::shared_ptr<TxnRequestLedger> requests_;
    // APPLY of a source table's next schema version and of its tombstone
    // compaction, at the source's revision. Callers hold no lease. Return
    // false, changing nothing, when another APPLY brought the follower to
    // `revision` meanwhile.
    [[nodiscard]] bool ApplyReplicatedSchema(const std::shared_ptr<Table>& table, const TableSchema& blocks,
        const TableSchema& chunks, std::uint64_t revision);
    // A change of a table, of table names, of a slot, of users or of features,
    // with the grants that go or move with a table, or a migration, from the log
    // of a replication group.
    // Changes nothing where a restart finds the change done. False if `stop` ended
    // a scan or the wait for one. The table is then as before.
    [[nodiscard]] bool ApplyReplicatedDefinition(const ChangeEntry& entry, std::stop_token stop = {});
    // The users and the migration of an entry that has no table to change any more.
    void ApplyReplicatedRecords(const ChangeEntry& entry);
    void ApplyReplicatedNames(const ChangeEntry& entry);
    // Every migration but a DROP TABLE, and a change of all parts of a sharded table
    // (table_catalog_group_migrations.cpp). False if `stop` ended the scan for a new index,
    // and then everything is as before.
    [[nodiscard]] bool ApplyReplicatedUnit(const ChangeEntry& entry, const std::stop_token& stop = {});
    // Makes a ready build a finished index of the closed store, in its files. The table
    // has no definition for it yet, so a restart or DiscardIndex removes it. A table that
    // opens with the definition finds it.
    static void FinishIndexFiles(ChunkStore& store, TableIndexBuild& build);
    // The table opened with the index of its build. Under its DDL mutex.
    static void EndPublishedBuild(Table& table, const std::shared_ptr<TableIndexBuild>& build);
    // The change of one slot on every member (table_catalog_slots.cpp). The
    // caller holds the DDL mutex. `admit` is the last check of the leader, on the
    // closed table.
    void MakeSlotChange(const std::shared_ptr<Table>& table, ChangeEntry entry, const std::function<void(ChunkStore&)>& admit = {});
    // ENABLE FEATURE on the leader of a group (table_catalog_features.cpp). False
    // if the directory and every table have the feature.
    [[nodiscard]] bool EnableReplicatedFeature(const FeatureDefinition& feature);
    // The change itself on every member. Without `decided` this is the leader's
    // statement, which looks first whether there is anything to do.
    [[nodiscard]] bool ChangeFeatures(const ChangeEntry& entry, bool decided);
    void RequireMembersKnow(std::uint32_t features) const;
    // The parts of an entry that come and go, with the records of their ranges
    // and the rights on a table that goes (table_catalog_ranges.cpp). On the
    // leader the entry is a plan. Then the version floor and the users join it.
    void MakePartsChange(ChangeEntry entry, std::shared_ptr<const RangeRecords> made = {});
    [[nodiscard]] std::uint64_t PublishedRoutes() const noexcept;
    // Throws FeatureAdmissionError unless the directory has range_parts.
    void RequireRangeParts() const;
    // The tables that this member serves, parts and others.
    [[nodiscard]] HeldTables HeldNow() const;
    // Throws std::runtime_error unless the tables are those that the ranges name.
    void CheckRanges() const;
    // A table of its own cannot have the name of a sharded one.
    void RequireUnshardedName(std::string_view name) const;
    // Sets the bits in the directory manifest, which also holds the vote.
    void PublishDirectoryFeatures(std::uint32_t features);
    // Publishes the one index that `image` has beyond the table, from a scan
    // beside reads. False if the change is another one, if only a reopen can
    // give the index a directory, or after `stop`.
    [[nodiscard]] bool PublishReplicatedIndex(const std::shared_ptr<Table>& table, const StoreManifest& image,
        std::stop_token stop);
    [[nodiscard]] bool ApplyReplicatedCompaction(const std::shared_ptr<Table>& table, std::uint64_t before,
        std::uint64_t revision);
    // With `replicated`, std::nullopt when the follower is not below it.
    // `decide` runs on the closed table of a replication group, whose writes are
    // durable by then, and returns the bound and the revision that the log
    // committed. Nothing is compacted before it.
    using CompactionDecision = std::function<std::pair<std::uint64_t, std::uint64_t>(ChunkStore& store,
        std::uint64_t completed)>;
    std::optional<std::uint64_t> CompactTableTombstones(const std::shared_ptr<Table>& table, std::uint64_t before,
        std::optional<std::uint64_t> replicated, const CompactionDecision& decide = {});
    std::mutex txn_group_mutex_;
    std::condition_variable_any txn_group_changed_;
    bool txn_group_busy_ = false;
    std::atomic<bool> txn_group_failed_{false};
    std::atomic<std::uint64_t> last_txn_{0U};
    friend struct CatalogTxnTestAccess;
    friend struct ExpiryTestAccess;
  public:
    // Opens the data directory and its existing tables. A writer initializes
    // a new directory with an empty catalog.
    explicit TableCatalog(CatalogConfig config);
    TableCatalog(CatalogConfig config, MigrationTestHook* startup_hook);
    ~TableCatalog();

    TableCatalog(const TableCatalog&) = delete;
    TableCatalog& operator=(const TableCatalog&) = delete;

    [[nodiscard]] const std::filesystem::path& data_dir() const noexcept {
        return config_.data_dir;
    }
    [[nodiscard]] AccessMode access_mode() const noexcept { return config_.access_mode; }
    [[nodiscard]] bool allow_multiple_processes() const noexcept { return config_.allow_multiple_processes; }
    // --feed-buffer-bytes: the default feed budget of tables, and the catalog feed's.
    [[nodiscard]] std::size_t feed_buffer_bytes() const noexcept { return config_.feed_buffer_bytes; }
    [[nodiscard]] std::size_t slot_max_bytes() const noexcept { return config_.slot_max_bytes; }
    [[nodiscard]] const QueryLimits& query_limits() const noexcept { return config_.query_limits; }
    [[nodiscard]] std::chrono::milliseconds request_id_window() const noexcept { return config_.request_id_window; }
    [[nodiscard]] std::size_t request_id_max_bytes() const noexcept { return config_.request_id_max_bytes; }
    [[nodiscard]] const TableOptions& default_options() const noexcept {
        return config_.default_options;
    }
    [[nodiscard]] const std::shared_ptr<StoreResources>& resources() const noexcept {
        return resources_;
    }

    // nullptr when there is no such table.
    [[nodiscard]] std::shared_ptr<Table> Find(std::string_view name) const;
    // The serving table whose epoch (store id) is `epoch`, or null.
    [[nodiscard]] std::shared_ptr<Table> FindByEpoch(const StoreId& epoch) const;
    // A part of a sharded table that this member has, or null. Each of them has the
    // same columns, options and chunk size. A range that ended can keep a part of
    // an earlier table with this name, so its parts do not count.
    [[nodiscard]] std::shared_ptr<Table> FindPart(const std::string& table) const;
    // The part of a range, or null.
    [[nodiscard]] std::shared_ptr<Table> FindPart(const std::string& table, std::uint64_t range) const;
    // Captures one common directory boundary before the first transaction
    // statement. That is every table that is not sharded, or with `range` the
    // parts of this range alone, by the names of their tables. Callers hold no table lease. A table without a certified
    // snapshot contributes its captured error for later authorized use.
    // An optional callback filters names and reserves their credit before
    // any snapshot is registered. It runs under the shared directory mutex.
    [[nodiscard]] std::vector<CatalogTxnSnapshot> CaptureTxnSnapshots(
        std::chrono::milliseconds max_duration, std::stop_token cancelled = {},
        const std::function<bool(const std::string&)>& reserve_entry = {}, std::optional<std::uint64_t> range = std::nullopt);
    // Admits a statement on its original table. The participant owns the
    // table for the lifetime of the returned lease.
    [[nodiscard]] Table::Lease AcquireTxnTable(const CatalogTxnParticipant& participant,
        std::chrono::steady_clock::time_point deadline, std::stop_token cancelled);
    // Admits a complete original table cohort in epoch order. Callers hold
    // no table lease and must not re-enter cohort admission while it lives.
    // An optional snapshot must belong to that exact store owner.
    [[nodiscard]] std::vector<CatalogTxnLease> AcquireTxnTables(
        std::span<const CatalogTxnParticipant> participants,
        std::chrono::milliseconds max_duration, std::stop_token cancelled = {});
    // Sorted by name.
    [[nodiscard]] std::vector<TableInfo> List() const;
    // Capture the requested name-to-table mapping and fences under one lock. Parts
    // of sharded tables are not among them.
    [[nodiscard]] std::vector<CatalogTableView> CatalogTables(std::span<const std::string> names, bool all) const;
    [[nodiscard]] std::size_t TableCount() const;
    // Local role summary for HELLO, without inspecting individual stores.
    [[nodiscard]] std::string_view ReplicationRole() const;
    [[nodiscard]] const ReplicationGroup* replication_group() const noexcept { return replication_group_.get(); }
    // Fetch and stage a complete directory from the elected leader while
    // statements keep reading the old cut, then publish it under exclusive
    // admission. A failure before that leaves the member serving. A later one
    // fences statements until a restart recovers the cut.
    void InstallElectionDirectory(const ElectionDirectory& source, ReceivedSnapshot& snapshot,
        const std::function<void(const ReplicationTree&, const std::map<std::string, StoreId, std::less<>>&)>& stage);
    // The registry that serves the users of this directory. It takes over the
    // file as it is now. On a member of a replication group the log and an
    // installed directory then change the users there, and the changes of its
    // own methods go through the log.
    void AttachUsers(std::shared_ptr<UserRegistry> users);
    // Runs `change`, the part of a statement that changes this directory. A
    // replication group takes it on the leader of `session_term` only, as one
    // entry of its log.
    void ChangeDirectory(CatalogChange kind, std::uint64_t session_term, const std::function<void()>& change);
    // What this member's group knows of the ranges of a cluster, after the last
    // entry that is applied here (docs/storage-format/ranges.md). Never null.
    // The records name a new part only once Find returns it, and a part that goes
    // stays there until they no longer do.
    [[nodiscard]] std::shared_ptr<const RangeRecords> Ranges() const;
    // The same as statements use it, and a number that changes with it. The number
    // is 0 without a sharded table, and then there are no routes.
    [[nodiscard]] std::uint64_t RoutesVersion() const noexcept { return ranges_ ? PublishedRoutes() : 0U; }
    [[nodiscard]] std::shared_ptr<const RangeRoutes> Routes() const;
    // Changes the records together with the parts that come and go with them, as
    // one entry of the log. Runs inside ChangeDirectory on the leader. `step`
    // returns the next records, or nothing if there is nothing to do. It holds no
    // lock. A new part gets the definition of its table in these records. `source`
    // gives the epoch of the part that a new part of an imported range is a copy of.
    // The rights on a table that goes go with it. False without a change. Throws
    // TableArgumentError with range_busy if the records changed meanwhile, and what
    // `step` throws.
    //
    // With `migration` the entry also has its record. It is then false if the ledger
    // has the record already, and without a change the entry has the record alone.
    using RangeStep = std::function<std::optional<RangeRecords>(const RangeRecords&)>;
    using PartSource = std::function<StoreId(const std::string& table, RangeId range)>;
    [[nodiscard]] bool ChangeParts(const RangeStep& step, const PartSource& source = {},
        const MigrationRequest* migration = nullptr);
    // CREATE CLUSTER and CREATE RANGE MAP, inside ChangeDirectory with kParts on the leader.
    void CreateCluster(const std::string& name, bool if_not_exists);
    void CreateRangeMap(const std::string& map, std::uint8_t dims, bool if_not_exists);
    // On the leader: brings the endpoints in the group's own record up to date after a
    // change of its members. Whether there was something to do. For a thread of its own.
    bool RefreshOwnEndpoints();
    // The records of the cluster that this group belongs to. Null without one, and for a
    // restored group, which has those of the group that it is a copy of.
    [[nodiscard]] std::shared_ptr<const RangeRecords> OwnCluster() const;
    // A statement on sharded tables or a migration of them, inside ChangeDirectory on
    // the leader (table_catalog_definitions.cpp). It changes the definition in the
    // range records and, in the same entry, every part that this group has. False if
    // nothing changed. Throws RangeRefusedError or TableArgumentError with the reasons of
    // docs/reference/tables/range-statements.md.
    bool ChangeSharded(const MigrationRequest& change, UserRegistry* users = nullptr);
    // CREATE INDEX on a sharded table. It enters the changes of the log by itself, after
    // every member has built the index in each of its parts.
    void CreateShardedIndex(const MigrationRequest& change, std::uint64_t leader_term);
    // CREATE SLOT and DROP SLOT on this very table, also when it has another name
    // by then (table_catalog_slots.cpp). In a group they run inside
    // ChangeDirectory. The arguments are those of Table::CreateFeedSlot.
    void CreateFeedSlot(const std::shared_ptr<Table>& table, std::string_view name, bool if_not_exists,
        const FeedSlotFilters& filters, std::optional<std::string> owner, bool owner_given, std::uint32_t partitions);
    void DropFeedSlot(const std::shared_ptr<Table>& table, std::string_view name, bool if_exists);
    // Gives the slot of a new watch its first owner, or authorizes the watch
    // against the recorded one, which it returns. In a group the owner goes
    // through the log.
    [[nodiscard]] std::string BindFeedSlotOwner(SlotWatch& watch, const std::shared_ptr<Table>& table,
        std::uint64_t session_term, const std::function<void(std::string_view)>& authorize_owner);
    // What a slot watch needs of the leader of a group in this term. Null on a
    // standalone server.
    [[nodiscard]] std::shared_ptr<const SlotLeadership> LeadSlots(std::uint64_t session_term,
        std::stop_token stop = {}) const;
    // Find, but throws TableFencedError when the table is fenced and out of
    // service, and TableNotFoundError when there is no such table.
    [[nodiscard]] std::shared_ptr<Table> Require(std::string_view name) const;
    // Fenced tables, sorted by name: those out of service, which Find does
    // not return, and those it returns that refuse changes. With a time,
    // include expiry status for tables out of service that had expiry.
    [[nodiscard]] std::vector<TableFence> Fences(std::optional<std::uint64_t> expiry_now_ms = std::nullopt) const;
    [[nodiscard]] std::optional<TableFence> Fence(std::string_view name) const;
    // Catalog watches must wait for recovery of any unresolved name change.
    [[nodiscard]] bool CatalogTopologyUnresolved() const;
    // Runs for one fenced table what opening the catalog runs for each table,
    // while other tables keep serving: waits for the commands running on it
    // and closes its store, removes its interrupted creation and drop
    // directories, drops an interrupted narrowing and opens it again. A table
    // whose directory is gone is gone afterwards. Throws std::invalid_argument
    // for a table that is not fenced, and MigrationRecoveryRequiredError or
    // FeatureRecoveryRequiredError while the catalog is fenced, which only a
    // restart recovers. After a failure the table stays fenced.
    // `cancelled` ends the wait for a running feature activation or backup.
    void RecoverTable(std::string_view name, std::stop_token cancelled = {});
    // Drops collected deletion identities older than before and reopens the table.
    // `leader_term` is the caller's term in a replication group.
    [[nodiscard]] std::uint64_t CompactTombstones(std::string_view name, std::uint64_t before,
        std::uint64_t leader_term = 0U);

    // Each is crash-atomic: after a crash the table exists completely, with
    // the old or the new options, or not at all. Throws TableExistsError,
    // TableNotFoundError, std::invalid_argument (bad name, geometry or
    // options, read-only catalog) or std::runtime_error (I/O).
    // Without `schema` the table has one column bits(geometry.block_bits);
    // with it, geometry.block_bits must be its FixedBitsPerBlock.
    std::shared_ptr<Table> Create(
        std::string_view name,
        const GeometryConfig& geometry,
        const TableOptions& options,
        const std::optional<TableSchema>& schema = std::nullopt,
        bool if_not_exists = false);
    // Evaluates the definition only when creation is needed, under admission.
    std::shared_ptr<Table> Create(
        std::string_view name, const std::function<TableDefinition()>& definition,
        bool if_not_exists = false);
    // Waits for running commands on the table (so the calling thread must
    // not hold a Lease on it). Irreversible.
    void Drop(std::string_view name);
    void Drop(std::string_view name, bool if_exists);
    void Drop(std::string_view name, UserRegistry* users, bool if_exists = false);
    [[nodiscard]] FeedPosition ApplyCatalog(std::string_view frame);
    [[nodiscard]] std::optional<FeedPosition> AppliedCatalog();
    // Applies `update` to the table's current options (under the same lock
    // as other table operations, so concurrent changes do not undo each
    // other), persists them and reopens the table; its chunks leave the
    // cache. Waits for running commands like Drop.
    void SetOptions(std::string_view name, const TableOptionsUpdate& update);
    // Replaces every option.
    void SetOptions(std::string_view name, const TableOptions& options);
    // With `leader_term`, the caller's term in a replication group,
    // the other members build the index too, and the log takes it only once
    // they are ready (ReplicationWrites::CreateIndex).
    void CreateIndex(std::string_view table, std::string name, std::string_view column, bool if_not_exists,
        const std::function<void(bool)>& refresh = {}, std::uint32_t prefix = 0U, std::uint64_t leader_term = 0U);
    // The steps of CREATE INDEX. A replication group prepares the index on its
    // members, and publishes it only once they are ready. PrepareIndex checks
    // the statement, captures the writes from then on and scans the chunks. No
    // index if `if_not_exists` finds it or its build. A failed scan is reported
    // by PublishIndex, and before that by the state of the build. `refresh`
    // runs as in CreateIndex, but not for an index that is returned.
    [[nodiscard]] PreparedIndex PrepareIndex(std::string_view table, std::string name, std::string_view column,
        bool if_not_exists, const std::function<void(bool)>& refresh = {}, std::uint32_t prefix = 0U,
        const IndexCaptured& captured = {});
    // The same for a definition with an ID, which another member chose. The builds of the
    // parts of a sharded table share a budget for what they capture.
    [[nodiscard]] PreparedIndex PrepareIndex(const std::shared_ptr<Table>& table, const TableIndexDefinition& definition,
        const IndexCaptured& captured = {}, std::shared_ptr<ServerByteBudget> capture_budget = {});
    // Closes the table for the cut and adds the definition. In a replication
    // group this is a change of the log. After an exception the build is gone.
    void PublishIndex(const PreparedIndex& index, const std::function<void(bool)>& refresh = {});
    // Throws the reason why a build is not ready to be published, if it is not.
    void RequireReadyBuild(const PreparedIndex& index) const;
    // Ends a build without an index, also while another thread still scans for
    // it. Nothing happens if it is over, or if a replicated change took it.
    void DiscardIndex(const PreparedIndex& index);
    // The build that the table captures for, if there is one.
    [[nodiscard]] static PreparedIndex CurrentIndexBuild(const std::shared_ptr<Table>& table);
    void DropIndex(std::string_view table, std::string_view name, bool if_exists,
        const std::function<void(bool)>& refresh = {});
    // Changes the table's columns (docs/design/COLUMNS_DESIGN.md): writes the next
    // schema version, which `change` makes from the current one
    // (AddColumn, DropColumn, RenameColumn of chunkdb/schema.hpp), into the
    // manifest atomically and reopens the table like SetOptions. Nothing else
    // is rewritten: chunks written by earlier versions are translated when
    // they load. Throws std::invalid_argument for a change the schema rules
    // refuse; the table then stays as it was.
    void ChangeColumns(std::string_view name, const std::function<TableSchema(const TableSchema&)>& change);
    // A null result leaves the existing schema/store/feed untouched. The
    // decision is serialized with column changes and table deletion.
    [[nodiscard]] bool ChangeColumnsIfNeeded(
        std::string_view name,
        const std::function<std::optional<TableSchema>(const TableSchema&)>& change);
    // Chunk-column changes share the block schema revision and the same
    // exclusive manifest publication and recovery rules as block columns.
    void ChangeChunkColumns(std::string_view name, const std::function<TableSchema(const TableSchema&)>& change);
    [[nodiscard]] bool ChangeChunkColumnsIfNeeded(
        std::string_view name,
        const std::function<std::optional<TableSchema>(const TableSchema&)>& change);
    // Narrows column `column` to `type`, a type of its family that does not
    // hold every value of its own, after checking every stored value
    // (docs/design/COLUMNS_DESIGN.md): the manifest first records the narrowing in
    // progress, so writes to the column must fit `type` too while every
    // populated chunk is read; then the next schema version is written, or,
    // when a value does not fit, the narrowing is dropped and
    // std::invalid_argument names that block and value. A crash before the
    // end leaves the schema as it was: the next open drops the narrowing.
    // Holds the catalog's table operations for the whole check.
    void NarrowColumn(std::string_view name, std::string_view column, ColumnType type);
    // ALTER COLUMN DROP NULL: makes NULL column `column` refuse NULL after
    // checking every stored value as NarrowColumn does; writes that would
    // leave the column NULL are refused while the check lasts, and a NULL
    // found makes std::invalid_argument name its block.
    void DropColumnNull(std::string_view name, std::string_view column);
    // ALTER TABLE ... ADD CHECK: adds the check `check` makes from the
    // current schema after evaluating it for every stored block as
    // NarrowColumn checks values; writes that fail it are refused while the
    // scan lasts, and a block that fails it makes CheckFailedError name it.
    void AddCheck(std::string_view name, const std::function<CheckConstraint(const TableSchema&)>& check);
    // ALTER TABLE ... RENAME TO (docs/design/RESTORE_TABLE.md): waits for
    // running commands and backup pins, makes acknowledged writes durable,
    // closes the table, renames its directory without replacing anything and
    // opens it under `new_name` as a new Table; epoch, slots and data stay.
    // With `users`, the grants on `name` move to `new_name`, a user's
    // higher right kept where both names have one. After a crash the table
    // has one of the two names. A failure to make the rename durable fences
    // both names, a failure to open the renamed table fences `new_name`,
    // until RecoverTable or a restart. `cancelled` ends the waits.
    void RenameTable(std::string_view name, std::string_view new_name, UserRegistry* users, std::stop_token cancelled = {});
    // Runs `change`, a GRANT or REVOKE, inside catalog admission, as DROP
    // TABLE, RENAME TO and MIGRATE change grants: it sees their grant
    // changes whole, before or after.
    void ChangeGrants(const std::function<void()>& change);

    void SetMigrationTestHook(MigrationTestHook* hook) noexcept { migration_health_->hook.store(hook, std::memory_order_release); }
    [[nodiscard]] bool Migrate(const MigrationRequest& request, UserRegistry* users);
    // Snapshot listing authorization under the same catalog lock as the ledger.
    // If can_list returns false, the ledger is not read.
    [[nodiscard]] std::vector<MigrationRecord> Migrations(const std::function<bool()>& can_list = {}) const;
    [[nodiscard]] const std::shared_ptr<MigrationHealth>& migration_health() const noexcept { return migration_health_; }

    // WalBarrier on every table. Every table is attempted; the first
    // failure is rethrown afterwards.
    [[nodiscard]] bool EnableFeature(std::string_view name);
    [[nodiscard]] CatalogFeatureStatus FeatureStatus();
    [[nodiscard]] bool WriteTagsEnabled() const noexcept { return write_tags_enabled_.load(std::memory_order_acquire); }
    void WalBarrier();
    // Callers hold no table leases. A multi-table backup drains admitted
    // leases to capture its common cut before linking the pinned files.
    [[nodiscard]] BackupResult BackupTo(const std::filesystem::path& target, const BackupOptions& options);
    // The caller holds the catalog until the prepared stream is destroyed.
    [[nodiscard]] std::unique_ptr<BackupStreamSource> BackupStream(const BackupStreamRequest& request);
    // Copies one table of a completed backup into a private directory, gives
    // it a new epoch whose lineage is the backup cut, and publishes it under
    // request.name with one rename. Crash-atomic like Create: afterwards the
    // table exists completely or not at all. Throws TableExistsError,
    // TableFencedError, std::invalid_argument (bad name, no such backed-up
    // table, features or options the catalog cannot serve, read-only catalog)
    // or std::runtime_error (damaged or changed backup, I/O, cancellation).
    TableRestoreResult RestoreTable(const TableRestoreRequest& request);
    // Publishes a writable successor of a follower at its completed cut.
    TablePromotionResult PromoteTable(std::string_view name, std::stop_token cancelled = {});
    // Allows the caller to prepare its reply before the durable decision.
    TablePromotionResult PromoteTable(std::string_view name, std::stop_token cancelled,
        const std::function<void(const TablePromotionResult&)>& before_publish);
    // Exchanges the names of two served tables with one atomic directory
    // exchange (docs/design/RESTORE_TABLE.md). Waits for running commands and
    // backup pins on both, makes their acknowledged writes durable, closes
    // them, exchanges the directories and opens each under its new name as a
    // new Table; epochs, slots and data move with the directories. After a
    // crash both names are exchanged or neither is. Where no atomic exchange
    // exists the tables serve again unchanged and std::runtime_error is
    // thrown. A failure after the exchange fences the affected names until
    // RecoverTable or a restart. `cancelled` ends the waits.
    void SwapTables(std::string_view first, std::string_view second, std::stop_token cancelled = {});
    void SetBackupHookForTests(BackupTestHook* hook) noexcept { backup_hook_.store(hook, std::memory_order_release); }
    // std::nullopt without WAL archiving.
    [[nodiscard]] std::optional<WalArchiveStatus> ArchiveStatus() const;
    [[nodiscard]] WalArchiveUsage SampledWalArchiveUsage(const StoreId& epoch) const;
    // Runs one archive pass now, as the archiver does every interval, and
    // rethrows its failure.
    void RunArchivePass();

    // Throws DiskFullError while the data directory's file system has fewer
    // than min_free_disk_bytes available, or while `table`, when given, has
    // reached its max_disk_bytes option, as the last disk sample found. A
    // single atomic load while neither holds for any table.
    void RequireDiskRoom(const Table* table = nullptr) const {
        if (disk_refusals_.load(std::memory_order_relaxed) != 0U) [[unlikely]] RefuseDiskWrite(table);
    }
    // Samples free space and the files of tables with max_disk_bytes now; a
    // writer also does so every disk_check_interval.
    void SampleDisk();
    // Starts file gauge collection on the first metrics request.
    void StartTableStatsSampler();
    // Replaces the free-space query of later samples; std::nullopt reads as
    // a failed query.
    void SetDiskSpaceProbeForTests(
        std::function<std::optional<std::uint64_t>(const std::filesystem::path&)> probe);

  private:
    // RequireDiskRoom once some refusal holds.
    void RefuseDiskWrite(const Table* table) const;
    // Asks the sampler for a sample now, after a change of max_disk_bytes.
    void WakeDiskSampler();
    void RunDiskSampler(std::stop_token stop);
    void RunTableStatsSampler(std::stop_token stop);
    void SampleTableFiles(std::stop_token stop, const std::function<void()>& between_batches = {});
    friend struct TableStatsTestAccess;
    friend class WalArchiver;
    [[nodiscard]] std::filesystem::path TablesDir() const;
    struct StreamPreparation;
    [[nodiscard]] BackupResult CreateBackup(const std::filesystem::path& target, const BackupOptions& options,
        StreamPreparation* stream);
    friend struct WalArchiveTestAccess;
    friend struct BackupTestAccess;
    friend struct CatalogApplyTestAccess;
    friend struct FeatureActivationTestAccess;
    [[nodiscard]] std::filesystem::path StagingDir() const;
    [[nodiscard]] std::filesystem::path DroppedDir() const;
    void OpenDataDirManifest();
    std::unique_ptr<ReplicationGroup> replication_group_{};
    // On a member of a replication group.
    std::unique_ptr<RangeStore> ranges_{};
    // Raises the data directory's version floor (chunkdb.manifest) durably,
    // under operations_mutex_ or at startup.
    void RaiseVersionFloor(std::uint64_t floor);
    // Needs exclusive publication and table admission.
    void CloseReplicatedTables();
    // Records `floor` as the name floor of the ordinary table in `dir`
    // (ChunkStore::ReportedVersion) durably, when it is higher, before the
    // table takes a name another table may have held. The directory's version
    // floor is at least that high. On failure, uncertain records whether the
    // replacement became visible without a confirmed sync.
    void RecordNameFloor(const std::filesystem::path& dir, std::uint64_t floor, bool* uncertain = nullptr);
    // Cleans interrupted operations, optionally for one table, and preserves
    // staging directories registered by running restores and migrations.
    void RemoveInterruptedOperations(std::string_view table = {});
    void OpenExistingTables();
    struct FoundTable;
    // Reads a table directory to open without changing it; a writer drops an
    // interrupted narrowing or ADD CHECK from the manifest it returns.
    [[nodiscard]] FoundTable ReadTableToOpen(const std::string& name, const std::filesystem::path& dir);
    // Publishes the manifest without the dropped narrowing or ADD CHECK, once
    // every check that could refuse the open has passed.
    void PublishDroppedPending(const FoundTable& table);
    [[nodiscard]] std::shared_ptr<Table> OpenFoundTable(FoundTable& table);
    // Throws as opening does for a table directory without its manifest.
    [[nodiscard]] StoreManifest ReadOpenableManifest(const std::filesystem::path& dir) const;
    [[nodiscard]] FeatureFlags NewTableFeatures(FeatureFlags directory_features,
        const TableOptions& options, bool follower = false) const;
    // Throws std::invalid_argument when opening would refuse the stored options.
    void RequireRecoverableOptions(const std::string& name, const StoreManifest& manifest) const;
    void RequireRecoverableOptions(const std::string& name, const TableOptions& options) const;
    [[nodiscard]] std::shared_ptr<ChunkStore> OpenStore(
        const std::string& name,
        const std::filesystem::path& dir,
        const GeometryConfig& geometry,
        std::uint32_t geometry_fields,
        const TableOptions& options,
        std::shared_ptr<const CommitOwnerContext> owner_admission = {},
        std::optional<std::uint64_t> admitted_version_floor = {});
    // " --flag value (table 'name' stores value)" for every option named in
    // default_option_fields that differs from `stored`; empty when none.
    [[nodiscard]] std::string OptionFlagMismatches(
        const std::string& name,
        const TableOptions& stored) const;
    void RequireWritable(const char* operation) const;
    void LoadAppliedCatalog();  // Under catalog_apply_mutex_.
    [[nodiscard]] std::shared_lock<BackupMaintenanceGate> LockTopologyShared(std::stop_token cancelled);
    // Inner entry points hold either shared topology admission or APPLY's
    // exclusive admission, before feature, backup, table and catalog locks.
    std::shared_ptr<Table> CreateAdmitted(std::string_view name, const std::function<TableDefinition()>& definition,
        bool if_not_exists);
    // `replicated` is the entry of a group that this member applies. On its
    // leader `migration` is the record that a DROP by MIGRATE leaves.
    void DropAdmitted(std::string_view name, UserRegistry* users, bool if_exists, std::optional<StoreId> follower_epoch,
        const ChangeEntry* replicated = nullptr, const ChangeMigration* migration = nullptr);
    void RenameAdmitted(std::string_view name, std::string_view new_name, UserRegistry* users, std::stop_token cancelled,
        std::optional<StoreId> follower_epoch, const ChangeEntry* replicated = nullptr);
    void SwapAdmitted(std::string_view first, std::string_view second, std::stop_token cancelled,
        std::optional<std::pair<StoreId, StoreId>> follower_epochs, const ChangeEntry* replicated = nullptr);
    void SyncCatalogNamespace() const;
    // Migrate for a request with steps after it: every step of one table is
    // applied under one migration decision, or none is. In a replication group
    // also for one step, except DROP TABLE.
    [[nodiscard]] bool MigrateUnit(const MigrationRequest& request, UserRegistry* users);
    // The parts of ChangeSharded. Whether the request has a sharded table; one that has
    // others too is refused.
    [[nodiscard]] bool ChangesSharded(const MigrationRequest& request) const;
    bool CreateSharded(const MigrationRequest& request);
    bool DropSharded(const MigrationRequest& request);
    // `builds` are the ready ones of a new index, one for each part.
    bool ChangeDefinitions(const MigrationRequest& request, UserRegistry* users, std::span<const PreparedIndex> builds = {});
    // Ends the builds of an index of the table, of this name or of any, and waits for
    // the end of their statement. Whether there was one.
    bool EndShardedBuilds(const RangeRecords& records, const std::string& table, const std::string* index) const;
    // Throws std::invalid_argument on a server without a replication group.
    void RequireClusterGroup() const;
    // Throws RangeRefusedError for a group that owns no ranges, such as a restored one.
    void RequireOwnRanges(const RangeRecords& records) const;
    // The records after the definition entry that this thread makes, or later ones that
    // a restart finds.
    [[nodiscard]] FollowedRanges RangesAfter(const RangeEntry& entry) const;
    struct MigrationMember;
    struct PreparedUnit;
    // Publishes a prepared unit and returns its tables to service together.
    // `decide` makes the unit durable, runs its argument once after that and
    // only then replaces the files of the unit. Needs operations_mutex_.
    void PublishUnit(PreparedUnit& unit, const std::function<void(const std::function<void()>&)>& decide);
    // Serves the closed tables again as they were, or retires them once the
    // catalog is fenced.
    void ReleaseUnit(std::map<std::string, MigrationMember>& members);
    // The parts of MIGRATE in a replication group
    // (table_catalog_group_migrations.cpp). The entry of the log is the journal.
    //
    // The next record of the ledger, or nothing if the ledger has the migration. On
    // the leader, where no other definition changes meanwhile.
    [[nodiscard]] std::optional<ChangeMigration> PlanReplicatedRecord(const MigrationRequest& request) const;
    // MIGRATE with DROP TABLE alone. The caller holds shared topology admission.
    [[nodiscard]] bool MigrateReplicatedDrop(const MigrationRequest& request);
    // Closes the tables of a unit together, under their DDL mutexes. `check` first
    // reads the content of `checked`, as in Table::BeginExclusiveAll. False after
    // `cancelled`.
    [[nodiscard]] bool CloseReplicatedUnit(std::map<std::string, MigrationMember>& members, std::stop_token cancelled = {},
        std::span<const std::string> checked = {}, const std::function<void(ChunkStore&)>& check = {});
    // Adds what the steps changed to the entry. A table that stays as it was
    // serves again, because the wait for the group does not concern it.
    void AddMemberChanges(PreparedUnit& unit, ChangeEntry* entry);
    // Decides the entry, or takes it as decided, makes its parts in the files and
    // opens the tables. `decided` tells whether a failure came after the decision.
    // Needs operations_mutex_.
    // `step` makes the records of an entry that changes sharded tables.
    void PublishReplicatedUnit(PreparedUnit& unit, ChangeEntry entry, DecidedUsersChange* users, bool& decided,
        const RangeStep& step = {});
    void MakeReplicatedParts(const PreparedUnit& unit, const ChangeEntry& entry, DecidedUsersChange* users);
    // Waits for the table's commands, writes its batched writes to their WALs,
    // replaces its manifest with `change` applied (atomically, synced) and
    // reopens it with `options`. Before the manifest is replaced a failure
    // leaves the table as it was; after it, the table serves the new manifest
    // or, if it cannot reopen, is fenced until RecoverTable or a restart.
    static void RequireCompatibleColumnAdditions(
        const TableSchema& before, const TableSchema& after, ChunkStore& store);
    void RewriteManifest(
        Table& table,
        const TableOptions& options,
        const std::function<void(StoreManifest*)>& change,
        const char* dir_sync_failpoint,
        const std::optional<TableSchema>& chunk_schema = std::nullopt, bool* index_uncertain = nullptr,
        const std::function<void(ChunkStore&)>& admit = {});
    // Captures the writes to `table` for a new index and scans its chunks. The
    // caller holds both locks. They are free again when the scan starts.
    [[nodiscard]] PreparedIndex BuildIndex(const std::shared_ptr<Table>& table, TableIndexDefinition definition,
        std::shared_lock<BackupMaintenanceGate>& metadata, std::unique_lock<StatementMutex>& ddl,
        std::stop_token stop = {}, const IndexCaptured& captured = {}, std::shared_ptr<ServerByteBudget> capture_budget = {});
    // The ready build of a definition that the replication log publishes: one
    // that this member prepared, or a new one. Nothing if the index cannot have
    // its directory while the table is open, or after `stop`.
    [[nodiscard]] PreparedIndex TakeIndex(const std::shared_ptr<Table>& table, const TableIndexDefinition& definition,
        const std::stop_token& stop);
    void EndIndexBuild(const PreparedIndex& index, bool publish, const std::function<void(bool)>& refresh);
    // In a replication group, before a change closes the table, under its DDL
    // mutex. The build has a pin during its scan, and the change would hold up
    // the log until the scan ends. On the leader the statement of the change is
    // refused instead, because its owner still waits for the index. A change of
    // several tables calls this for all of them before it closes one.
    void StopIndexBuild(Table& table) const;
    // Reads every stored value of the column the table's recorded narrowing
    // names, under a lease and without catalog admission; the narrowing keeps
    // writes from adding values that do not fit meanwhile. Returns the first
    // value that does not fit the narrower type.
    [[nodiscard]] std::optional<std::string> ScanNarrowing(Table& table);
    // The same with the pending check of `checked`, which the store does not have.
    [[nodiscard]] static std::optional<std::string> FindUnfitValue(ChunkStore& store, const TableSchema& checked);
    // Records the check `start` makes, scans with ScanNarrowing and ends it
    // with `finish`, or drops it and throws std::invalid_argument with
    // `refusal` of the first value that fails (NarrowColumn, DropColumnNull).
    void CheckColumnValues(std::string_view name, const std::function<TableSchema(const TableSchema&)>& start,
        const std::function<TableSchema(const TableSchema&)>& finish,
        const std::function<std::string(const std::string&)>& refusal);
    // Ends a narrowing check with `change` under the table's DDL lock. When
    // the manifest cannot be rewritten and the table still serves the
    // narrowing, the failure is logged and the table is fenced, so that
    // RecoverTable or a restart drops the narrowing; the failure is rethrown.
    void EndNarrowing(Table& table, const TableOptions& options, const std::function<void(StoreManifest*)>& change);
    // Moves `dir` out of `tables/` into `.chunkdb.dropped/` and syncs both.
    // `operation` names the moved directory (a new name when empty); with
    // `remove_tree` false the caller removes it.
    void MoveToDropped(const std::filesystem::path& dir, const std::string& name, const std::string& operation = {},
        bool remove_tree = true);
    // The grant change of a DROP TABLE or RENAME TO, journaled before the
    // directory move that commits it (docs/storage-format/named-migrations.md, pending
    // migration decision version 2).
    struct GrantJournal;
    // Under operations_mutex_: locks `users` when present and returns the journal
    // of the change `change` makes to the grants in their file for moving `table`
    // to `.chunkdb.dropped/<operation>`, or with `rename` to
    // `tables/<operation>`; nullptr, and nothing locked, when there is no
    // users file or change returns false after leaving the grants unchanged.
    [[nodiscard]] std::shared_ptr<GrantJournal> PrepareGrantJournal(UserRegistry* users, const Table& table, bool rename,
        const std::string& operation, const std::function<bool(Users&)>& change);
    // Writes the journal before the move; a failure removes it and rethrows.
    void WriteGrantJournal(GrantJournal& journal);
    // After a move that did not happen: removes the journal. A failure
    // fences the catalog until a restart removes it.
    void DiscardGrantJournal(GrantJournal& journal) noexcept;
    // After the move is durable: publishes the users when present and writes their file.
    // A failure fences the catalog until a restart completes the journal.
    void CompleteGrantJournal(GrantJournal& journal);
    void RemoveDroppedTree(const std::filesystem::path& dropped) noexcept;
    // Ends an exclusive section with the table out of service: removed from
    // the catalog and gone for every connection holding it.
    void RetireTable(Table& table, const TableOptions& options, FeedEndCause cause);
    struct Fenced {
        // nullptr for a table that never served.
        std::shared_ptr<Table> table;
        const char* reason = nullptr;
        // The epoch on disk under this name, which can differ from table
        // after a swap. A rename can leave a fence with no directory.
        std::optional<StoreId> epoch{};
        // A guarded promotion can still publish this successor.
        std::optional<StoreId> pending_epoch{};
        bool topology_unresolved = false;
    };
    using FenceNode = std::map<std::string, Fenced, std::less<>>::node_type;
    // Made before the step that may fail, so that fencing does not allocate.
    [[nodiscard]] static FenceNode PrepareFence(std::shared_ptr<Table> table, const std::string& name, const char* reason,
        std::optional<StoreId> epoch = std::nullopt);
    // Called under catalog operations admission, before publishing a table.
    void RequireUnusedEpoch(const StoreId& epoch, std::string_view except = {}) const;
    // RetireTable, with the table's name fenced until RecoverTable.
    void FenceTable(Table& table, const TableOptions& options, FenceNode fence);
    [[nodiscard]] static std::string FencedMessage(std::string_view table, std::string_view reason);
    void ThrowIfFenced(std::string_view name) const;
    using ServedNode = std::map<std::string, std::shared_ptr<Table>, std::less<>>::node_type;
    [[nodiscard]] static ServedNode PrepareServed(const std::string& name);

    CatalogConfig config_;
    std::shared_ptr<StoreResources> resources_;
    std::unique_ptr<ProcessLock> process_lock_;
    // Shared writer admission excludes exclusive recovery without authorizing it.
    std::unique_ptr<ProcessLock> shared_process_lock_;
    std::unique_ptr<ProcessLock> replication_serving_lease_;
    std::shared_ptr<const CommitOwnerDirectoryContext> commit_owner_context_;
    // A member of a replication group: its tables and users change only by applying
    // the replication log.
    bool managed_writes_ = false;
    // On a member of a replication group, under operations_mutex_. Null until a
    // server opened them. The start applies the log before that.
    std::shared_ptr<UserRegistry> users_{};
    // Serializes Create, Drop and SetOptions.
    mutable Table::DdlMutex operations_mutex_;
    // Topology operations otherwise retain their existing admission order.
    BackupMaintenanceGate topology_gate_;
    // Only APPLY CATALOG and position queries use the upstream position.
    Table::DdlMutex catalog_apply_mutex_;
    bool applied_catalog_loaded_ = false;
    std::optional<FeedPosition> applied_catalog_{};
    [[nodiscard]] std::shared_lock<BackupMaintenanceGate> LockFeatureMetadataShared();
    [[nodiscard]] std::unique_lock<BackupMaintenanceGate> LockFeatureMetadata();
    // The stream's staging lease can finish on a different thread from the cut.
    // A private copy for another member runs beside it.
    std::atomic_flag backup_active_{};
    // The staging directories of running backups and copies, by name.
    std::mutex backup_staging_mutex_;
    std::set<std::string> live_backup_staging_;
    // Slow metadata admission only; ordinary read/write leases do not take it.
    BackupMaintenanceGate feature_metadata_gate_;
    std::atomic<bool> write_tags_enabled_{false};
    // Named schema operations cannot straddle backup metadata capture.
    // Ordinary table DDL retains its per-table admission. Copying holds no gate.
    BackupMaintenanceGate backup_metadata_gate_;
    // Captures that take their cut from the replication log, one at a time.
    BackupMaintenanceGate member_capture_gate_;
    std::atomic<BackupTestHook*> backup_hook_{nullptr};
    std::shared_ptr<MigrationHealth> migration_health_ = std::make_shared<MigrationHealth>();
    // The data directory's version floor (see DataDirVersionFloor); changed
    // under operations_mutex_.
    std::uint64_t version_floor_ = 0;
    // Seed reopened stores before any lease can issue a commit time.
    std::atomic<std::uint64_t> archive_time_floor_ms_{0U};
    // Staging directory names of running restores and migration creates, which
    // RECOVER TABLE leaves alone; changed under operations_mutex_.
    std::set<std::string, std::less<>> active_staging_;
    // Successor epochs reserved through promotion replay under operations_mutex_.
    std::set<StoreId> opening_promotion_epochs_;
    mutable detail::CheckedSharedMutex tables_mutex_ = detail::MakeCheckedSharedMutex("TableCatalog::tables_mutex_");
    std::map<std::string, std::shared_ptr<Table>, std::less<>> tables_;
    // Out of service until RecoverTable; disjoint from tables_, which
    // tables_mutex_ guards with it.
    std::map<std::string, Fenced, std::less<>> fenced_;

    // Every expiry_interval, requests an expiry sweep of each served table
    // (table_expiry.cpp).
    void StartExpiryTicker();
    void StopExpiryTicker() noexcept;
    std::mutex expiry_ticker_mutex_;
    std::condition_variable_any expiry_ticker_cv_;
    std::jthread expiry_ticker_;

    // The free-disk floor and max_disk_bytes, as SampleDisk last found them.
    // disk_refusals_ counts what refuses writes: the floor and each table at
    // its limit. Written by SampleDisk under disk_sample_mutex_.
    std::atomic<std::uint32_t> disk_refusals_{0U};
    std::atomic<bool> disk_floor_reached_{false};
    std::atomic<std::uint64_t> disk_available_bytes_{0U};
    std::mutex disk_sample_mutex_;
    std::function<std::optional<std::uint64_t>(const std::filesystem::path&)> disk_space_probe_;
    bool disk_probe_failure_logged_ = false;
    std::mutex disk_sampler_mutex_;
    std::condition_variable_any disk_sampler_cv_;
    bool disk_sample_requested_ = false;
    // Stops before the catalog closes any store.
    std::jthread disk_sampler_;
    // The final pass runs after expiry has stopped and before stores close.
    std::unique_ptr<WalArchiver> archiver_;
    std::mutex table_stats_sampler_mutex_;
    bool table_stats_sampler_started_ = false;
    std::jthread table_stats_sampler_;
};

}  // namespace chunkdb
