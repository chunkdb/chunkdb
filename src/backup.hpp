#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "commit_group_owner_format.hpp"
#include "crypto.hpp"
#include "durability_io.hpp"
#include "users.hpp"

namespace chunkdb {

class SharedFileInput;
class SharedFileHandle;
class UserRegistry;
struct StatementLogInfo;
struct ChunkFileContext;
struct WalFrameBoundary;
struct ArchiveTxnReport;
struct ReplicationOrigin;

// Copies a checked WAL prefix with the shared durability flags removed.
void CopyNativeWal(SharedFileHandle& input, std::uint64_t size, const ChunkFileContext& source,
    const std::vector<WalFrameBoundary>& boundaries, const AtomicFileSink& sink);

inline constexpr std::string_view kBackupMarkerName = "chunkdb.backup";
inline constexpr std::string_view kBackupIncompleteName = ".chunkdb.backup.incomplete";
inline constexpr std::string_view kRestoreIncompleteName = ".chunkdb.restore.incomplete";
inline constexpr std::string_view kBackupStagingName = ".chunkdb.backups";
inline constexpr std::string_view kBackupStagingOwnerName = ".chunkdb.backup.owner";

inline std::vector<std::uint8_t> BackupGuardBytes(std::string_view guard) {
    if (guard == kBackupIncompleteName) return {'C', 'K', 'B', 'I'};
    if (guard == kRestoreIncompleteName) return {'C', 'K', 'R', 'I'};
    throw std::invalid_argument("unknown backup publication guard");
}

struct BackupTableCut {
    std::string name;
    StoreId epoch{};
    std::uint64_t revision = 0;
};
struct BackupFileRecord {
    std::filesystem::path relative_path;
    std::uint64_t size = 0;
    std::uint32_t crc32 = 0;
};
// A chunk BACKUP ... SKIP DAMAGED left out because its files failed the
// chunkdb_verify checks: neither its image nor its WAL is in the backup.
struct BackupSkippedChunk {
    std::string table;
    std::uint8_t dims = 2;
    ChunkCoord coord{};
    // The chunkdb_verify code of the damage.
    std::string code;
    // The damaged file relative to the table directory, and what is wrong;
    // the reply has them, the completion record does not.
    std::filesystem::path file{};
    std::string detail{};
};
struct BackupRecord {
    std::uint64_t created_at_ms = 0;
    std::vector<BackupTableCut> tables;
    std::vector<BackupFileRecord> files;
    // Version 2 and later record the chunks omitted by SKIP DAMAGED.
    std::vector<BackupSkippedChunk> skipped{};
    [[nodiscard]] bool HasSkippedChunks(std::string_view table) const;
    // The published seal observed before any table cut, if archiving is active.
    struct ArchiveAnchor {
        StoreId chain{};
        std::uint64_t seal = 0U;
        // Clock sampled after all cuts and catalog metadata were pinned.
        // Older backups have no time capture bound.
        std::uint64_t captured_through_ms = 0U;
    };
    std::optional<ArchiveAnchor> archive_anchor{};
};
// The last entry of a replication group's log that the copy of a member holds.
struct BackupReplicationCut {
    StoreId group{};
    crypto::Sha256Digest genesis{};
    std::string member{};
    std::uint64_t term = 0;
    std::uint64_t index = 0;
    // The digest of the log through that entry.
    crypto::Sha256Digest prefix{};
};
struct BackupResult {
    std::vector<BackupTableCut> tables;
    std::uint64_t files_count = 0;
    std::uint64_t bytes = 0;
    std::vector<BackupSkippedChunk> skipped{};
    // Set for a copy of a member of a replication group.
    std::optional<BackupReplicationCut> replication{};
};
struct BackupStreamFragment {
    std::span<const std::uint8_t> bytes{};
    bool last = false;
};
class BackupStreamSource {
  public:
    virtual ~BackupStreamSource() = default;
    // The fragment remains valid until the next call or destruction.
    virtual BackupStreamFragment Next() = 0;
};
class BackupStreamTransport {
  public:
    virtual ~BackupStreamTransport() = default;
    virtual void Prepare(const std::function<std::unique_ptr<BackupStreamSource>()>& prepare) = 0;
    virtual bool DeferCompletion(std::chrono::steady_clock::time_point started, StatementLogInfo&& info) = 0;
};
using BackupCopyProgress = std::function<void(std::uint64_t copied_files, std::uint64_t copied_bytes,
    std::uint64_t total_files, std::uint64_t total_bytes)>;
// Deterministic pin/copy boundaries, following the storage test-hook pattern.
struct BackupTestHook {
    // kWaitingForCompletion runs under the producer wait mutex. A producer
    // clearing its bound may need that mutex to exit its write scope.
    // kAfterCopySourceOpen passes the relative file path instead of a table name.
    enum class Point { kBeforeTargetCreate, kBeforeCopyCreate, kBeforeStagingCreate, kAfterTargetGuard, kBeforeTablePin, kBeforeLargeChunkPin, kBeforeMaintenanceWait, kAfterCut, kWaitingForCompletion, kAfterFlush, kAfterPin, kBeforeCopy, kAfterCopy, kBeforePublish, kBeforeWalReplayRead, kAfterTargetValidation, kBeforeSourceDirectoryOpen,
        kBeforeRestoreManifestRead, kAfterRestoreGuardRemoval, kAfterStartupGuardCheck, kBeforeRestoreCleanupMove,
        kAfterArchiveTableList, kAfterCopySourceOpen };
    virtual ~BackupTestHook() = default;
    virtual void Run(Point point, std::string_view table, std::uint64_t revision) = 0;
    virtual void StreamStagingCleanupAttempt(const std::filesystem::path&) noexcept {}
};
#ifdef CHUNKDB_FAILPOINTS
void SetCatalogStartupBackupHookForTests(BackupTestHook* hook) noexcept;
void RunCatalogStartupBackupHookForTests();
#endif
using BackupCancel = std::stop_token;
// Takes the common cut of tables that change only through a replication log.
// What it still holds goes with it.
class BackupCut {
  public:
    virtual ~BackupCut() = default;
    // Before the copy takes a metadata gate or a table pin, first and after
    // each refused Pause: waits until no change of a whole table runs. No
    // other capture has a metadata gate then.
    virtual void Await(const BackupCancel& cancelled) = 0;
    // With every table pinned: pauses application between two entries. False,
    // with application running, where a table changes as a whole or `current`
    // finds other tables than the pinned ones. That change can wait for these
    // pins, so the copy gives up its pins and gates and awaits it.
    [[nodiscard]] virtual bool Pause(const std::function<bool()>& current, const BackupCancel& cancelled) = 0;
    // The revisions are read: application goes on, and the copy keeps its cut
    // by itself.
    [[nodiscard]] virtual BackupReplicationCut Resume() = 0;
};
struct BackupOptions {
    BackupCancel cancelled{};
    // Prepare the caller's reply and do its last fallible work before the
    // durable completion point; no callback runs after publication commits.
    std::function<void(const BackupResult&)> before_publish{};
    // The configured --backup-dir the target lies under; see PrepareBackupTarget.
    std::filesystem::path backup_directory{};
    // SKIP DAMAGED: leave out each chunk whose image or WAL fails the
    // chunkdb_verify checks instead of failing the backup.
    bool skip_damaged = false;
    // A private copy: the caller owns the existing target, no backup marker is
    // published, and it runs beside a backup.
    bool private_copy = false;
    // The cut of a member of a replication group for a private copy. A backup
    // of a member makes its own. Without either the tables pause their own
    // admission.
    BackupCut* cut = nullptr;
    // For a private copy with `cut`: also the archived changes that its slots
    // still need. A backup has none, because a restored slot starts again.
    bool feed_archive = false;
    // Called once every file is linked. From then on the copy reads only its
    // own staging and the record of the commit owner.
    std::function<void()> linked{};
    // The served users, which a member reads at its cut without a file. Unset
    // without a registry; the users file has them too.
    const UserRegistry* users = nullptr;
};
struct BackupStreamRequest {
    BackupCancel cancelled{};
    BackupCopyProgress progress{};
    BackupCancel shutdown{};
    // As in BackupOptions.
    std::function<void()> linked{};
    const UserRegistry* users = nullptr;
};
class BackupBusyError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};
class BackupStreamPipelineError : public std::invalid_argument {
  public:
    BackupStreamPipelineError() : std::invalid_argument("BACKUP STREAM requires a connection without pipelined input") {}
};
class BackupPublicationUnknownError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

// Only staging children bearing this catalog identity and their exact name
// may be removed as orphans, including under a symlinked staging root.
void WriteBackupStagingOwner(const std::filesystem::path& staging, const StoreId& data_dir_id);
[[nodiscard]] bool IsOwnedBackupStaging(const std::filesystem::path& staging, const StoreId& data_dir_id);
// A failed removal is logged as a warning and leaves the directory for the
// next backup or writer start.
void RemoveBackupStaging(const std::filesystem::path& staging) noexcept;
// Removes a private temporary tree without following descendant aliases.
[[nodiscard]] std::error_code RemoveBackupTemporaryTree(const std::filesystem::path& root);
// Removes staging left by failed or interrupted backups of this catalog,
// following a configured staging root alias. The caller holds the writer lock.
// `live` names the entries of running copies, which are kept. Each is asked
// after the listing, so a copy that names its entry before it creates it is
// never missed. Without `live` no copy can be running. The root, unowned
// entries and backup or restore destinations are kept and logged as warnings.
void RemoveOrphanedBackupStaging(const std::filesystem::path& data_dir, const StoreId& data_dir_id,
    const std::function<bool(const std::string& name)>& live = {});

// Validate an absent/empty destination outside the source, then durably
// establish its incomplete guard before any backup contents are copied.
// Resolve configured aliases at the boundary; descendant walks stay no-follow.
[[nodiscard]] std::filesystem::path CanonicalBackupPath(const std::filesystem::path& path);
// Callers canonicalize the operator-selected root before constructing these
// paths. All components below that boundary are opened without following links.
[[nodiscard]] std::unique_ptr<SharedFileInput> OpenBackupSourceFile(const std::filesystem::path& path);
[[nodiscard]] std::vector<std::filesystem::path> ListBackupSourceDirectory(const std::filesystem::path& path);
void RemoveBackupSourceFiles(const std::filesystem::path& directory, const std::vector<std::filesystem::path>& names);
[[nodiscard]] std::filesystem::path ResolveBackupTarget(const std::filesystem::path& backup_directory,
    const std::filesystem::path& requested, BackupTestHook* hook = nullptr);
void RequireDisjointBackupPaths(const std::filesystem::path& source, const std::filesystem::path& target);
// Returns true for an empty directory, false for an absent destination.
bool RequireBackupTarget(const std::filesystem::path& source, const std::filesystem::path& target);
// With `backup_directory`, resolved as ResolveBackupTarget resolves it, the
// target must lie under it. On Linux and macOS, it and every existing directory
// from it down to the target must be owned by the server user or root and not
// writable by group or others; the target itself is always checked there.
void PrepareBackupTarget(const std::filesystem::path& source, const std::filesystem::path& target, BackupTestHook* hook = nullptr,
    const std::filesystem::path& backup_directory = {});
void EnsureBackupDirectory(const std::filesystem::path& path);
// Also checks the enclosing catalog when opening a table directory directly.
// This must run before a store/catalog creates directories or lock artifacts.
// Read-only opening accepts a completed backup; incomplete guards and a
// marker that is not a regular file are refused in every mode.
void RequireNotBackupDirectory(const std::filesystem::path& path, AccessMode access_mode = AccessMode::kReadWrite);
[[nodiscard]] BackupFileRecord InspectBackupFile(const std::filesystem::path& root,
    const std::filesystem::path& relative_path, const BackupCancel& cancelled = {});
// Copies exactly size bytes in bounded blocks and returns their inventory.
// The source may grow afterwards; shortening its required prefix is damage.
using BackupFileProducer = std::function<void(SharedFileHandle&,
    const std::function<void(std::span<const std::uint8_t>)>&)>;
[[nodiscard]] BackupFileRecord CopyBackupFile(const std::filesystem::path& source,
    const std::filesystem::path& root, const std::filesystem::path& relative_path,
    std::uint64_t size, const BackupCancel& cancelled = {}, BackupTestHook* hook = nullptr,
    const BackupFileProducer& produce = {});
// Reads only a pinned prefix, permitting replacement of its live name.
[[nodiscard]] std::vector<std::uint8_t> ReadBackupFile(const std::filesystem::path& source,
    std::uint64_t size, const BackupCancel& cancelled = {});
// The writer refuses a larger backup record and the reader refuses one before
// reading it.
inline constexpr std::uint64_t kMaxBackupRecordBytes = std::uint64_t{1} << 30U;
// Leaves room for bulk framing in the server's 64 KiB output buffer.
inline constexpr std::size_t kBackupStreamBlockBytes = 65536U - 128U;
[[nodiscard]] std::vector<std::uint8_t> SerializeBackupRecord(const BackupRecord& record);
[[nodiscard]] BackupRecord ParseBackupRecord(const std::vector<std::uint8_t>& bytes);
[[nodiscard]] BackupRecord ReadBackupRecord(const std::filesystem::path& root);
// Checks an exact, safe inventory plus every advertised table cut and its
// metadata. Throws on incomplete guards, unexpected entries or damage.
// Internal check while the publisher still owns its incomplete guard.
void ValidateBackupContents(const std::filesystem::path& root, const BackupRecord& record,
    const BackupCancel& cancelled = {});
void ValidateBackupInventory(const std::filesystem::path& root, const BackupRecord& record,
    std::uint64_t* max_wal_time_ms = nullptr);
// Syncs the contents/marker and removes the guard last. A failed completion
// sync durably restores the guard, or reports an unknown publication outcome.
void CompleteBackup(const std::filesystem::path& root, const BackupRecord& record,
    const BackupCancel& cancelled = {});
// Internal publication helpers shared by backup creation and restore.
void SyncBackupTree(const std::filesystem::path& root, const BackupCancel& cancelled = {});
enum class BackupGuardSyncFailure { kReinstate, kPreserve };
void CompleteBackupGuard(const std::filesystem::path& root, std::string_view guard, std::string_view phase,
    BackupGuardSyncFailure failure_policy = BackupGuardSyncFailure::kReinstate, BackupTestHook* hook = nullptr);
// A directory is a BACKUP TO result; a regular file is a BACKUP STREAM container.
// `origin`, when set, receives the replication group that the restored
// directory was copied from, if any.
void RestoreBackup(const std::filesystem::path& backup, const std::filesystem::path& target, BackupTestHook* hook = nullptr,
    std::optional<ReplicationOrigin>* origin = nullptr);
// Extract into an empty private directory owned by the offline restore.
void ExtractBackupStream(const std::filesystem::path& stream, const std::filesystem::path& unpacked);
// Checks everything that a restore checks before it writes, and returns what the
// backup holds. The backup stays as it is. A stream is unpacked into a private
// directory below the system's temporary directory, which is removed again.
// `origin`, when set, receives the replication group that the data was copied
// from, if any.
[[nodiscard]] BackupRecord CheckBackup(const std::filesystem::path& backup, std::optional<ReplicationOrigin>* origin = nullptr);
// The source is a private, validated copy with exactly this inventory.
std::unique_ptr<BackupStreamSource> OpenBackupStream(std::filesystem::path root, BackupRecord record,
    BackupCancel cancelled, BackupCopyProgress progress);
struct TableRestoreRequest;
struct TableRestoreResult;
[[nodiscard]] TableRestoreResult RestoreTableOffline(const std::filesystem::path& data_dir,
    const TableRestoreRequest& request);
// The archive restores refuse to leave out a table of a commit that they keep,
// with TableArgumentError "split_transactions", unless `allow_split` is set.
// `report`, when set, receives the moved cuts and the split commits. It stays
// empty for a retry that only finishes an installed restore.
// Restores the sealed tables and returns diagnostics for the unavailable ones.
// The cut of a table can be below its seal, so that each commit over several
// tables is in all of its restored tables or in none.
[[nodiscard]] std::vector<std::string> RestoreArchiveSeal(const std::filesystem::path& backup,
    const std::filesystem::path& target, const std::filesystem::path& archive, std::uint64_t captured_ms,
    bool allow_split = false, ArchiveTxnReport* report = nullptr);
// Restores one backed-up table through this inclusive revision into a new catalog.
// An empty table name selects the sole table in the backup.
[[nodiscard]] BackupTableCut RestoreArchiveRevision(const std::filesystem::path& backup,
    const std::filesystem::path& target, const std::filesystem::path& archive, std::uint64_t revision,
    std::string_view table = {}, BackupTestHook* hook = nullptr, bool allow_split = false, ArchiveTxnReport* report = nullptr);
// Restores the archived catalog and each selected table's inclusive WAL-time
// prefix, or less of it, as for a seal. With `table`, the cut never moves.
[[nodiscard]] std::vector<BackupTableCut> RestoreArchiveTime(const std::filesystem::path& backup,
    const std::filesystem::path& target, const std::filesystem::path& archive, std::uint64_t until_ms,
    std::string_view table = {}, bool allow_split = false, ArchiveTxnReport* report = nullptr);

// The completed backup a RESTORE TABLE statement names, resolved under the
// configured --backup-dir with the BACKUP TO path rules.
[[nodiscard]] std::filesystem::path ResolveBackupSource(const std::filesystem::path& backup_directory,
    const std::filesystem::path& requested);
// One table of a completed backup, copied into a private directory.
struct BackupTableCopy {
    BackupTableCut cut;
    // Relative to the copied table directory.
    std::vector<std::filesystem::path> files;
    std::uint64_t bytes = 0;
    // The epochs of the backup's other tables.
    std::vector<StoreId> other_epochs{};
    bool skipped_chunks = false;
};
// Copies table `table` of the completed backup `backup` into the existing
// empty `directory`. The source manifest and any claimed INACTIVE owner
// must match the inventory. The table directory must hold exactly its
// inventory files, all regular; every copied length and CRC must match the
// inventory, and the copy must pass the inventory check of its cut. Calls
// `progress` before the first file and after each copied file. Throws
// std::invalid_argument when the backup has no such table.
[[nodiscard]] BackupTableCopy CopyBackupTable(const std::filesystem::path& backup, std::string_view table,
    const std::filesystem::path& directory, const BackupCancel& cancelled = {}, const BackupCopyProgress& progress = {});
// The chunks of a copied table an area selects.
struct RestoredArea {
    // The table's remaining files, relative to it.
    std::vector<std::filesystem::path> files;
    // Chunks with an image or a WAL in the area.
    std::uint64_t chunks = 0;
    // Revisions of commits that changed chunks both inside and outside the
    // area, as the copied images and WAL frames hold them.
    std::vector<std::uint64_t> split_revisions;
    bool discarded_chunks = false;
};
// Keeps only the chunks `area` selects in a table copied by CopyBackupTable,
// before RebindRestoredTable: the images and WALs of the others are removed,
// and so are their coordinate-index records, live or deleted. Without
// `allow_split`, a split commit throws std::invalid_argument naming its
// revisions before any file changes.
[[nodiscard]] RestoredArea SelectRestoredArea(const std::filesystem::path& directory, const BackupTableCut& cut,
    const std::vector<std::filesystem::path>& files, const ChunkAreaSelector& area, bool allow_split,
    const BackupCancel& cancelled = {});
// Gives a copied table directory a new epoch whose lineage is `cut`, with
// parent resume disabled if chunk state was discarded. WAL crash tails are
// normalized, every image, WAL, coordinate log and slot is
// rebound, the clock restarts at the cut's successor, and the manifest is
// written last with the destination directory's owner scope `owner`.
// A destination that enables write tags may add the bit at that final manifest write.
// `files` are the table's inventory files relative to it. Returns the new epoch.
// The TXN identities in the WAL frames name epochs of the backed-up directory,
// so they are left out; `on_transaction`, when set, sees each of them.
[[nodiscard]] StoreId RebindRestoredTable(const std::filesystem::path& directory, const BackupTableCut& cut,
    const std::vector<std::filesystem::path>& files, const std::optional<CommitOwnerScope>& owner,
    const BackupCancel& cancelled = {}, bool enable_write_tags = false, bool discarded_chunks = false,
    const std::function<void(const CommitTxn&)>& on_transaction = {});

} // namespace chunkdb
