#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/wal_archive.hpp"
#include "crypto.hpp"
#include "feed_slot_records.hpp"
#include "txn_requests.hpp"

namespace chunkdb {

class TableCatalog;
class Table;
class SharedFileInput;

// Sealed segments, base descriptors, manifests, users and ledger files and
// the seal record waiting to be shipped, as hard links or private copies,
// and the chain file (docs/design/WAL_ARCHIVE.md).
inline constexpr std::string_view kWalArchiveStagingName = ".chunkdb.archive";
inline constexpr std::string_view kWalArchiveChainName = "chain";
inline constexpr std::string_view kWalArchiveTimeFloorName = "time-floor";
// Runs under the directory writer lock before any archived table opens.
[[nodiscard]] std::uint64_t PrepareWalArchiveTimeFloor(const std::filesystem::path& data_dir, const StoreId& directory,
    bool continuing_time_archive);

struct WalArchiveFile {
    std::string name;
    std::uint64_t size = 0;
    std::uint32_t crc32 = 0;
    crypto::Sha256Digest digest{};
    friend bool operator==(const WalArchiveFile&, const WalArchiveFile&) = default;
};

enum class WalArchiveTableState : std::uint8_t { kUnsealed = 0U, kSealed = 1U, kBusy = 2U, kFenced = 3U, kDetached = 4U };
[[nodiscard]] std::string_view WalArchiveStateName(WalArchiveTableState state) noexcept;

struct WalArchiveTableEntry {
    // Empty for a table whose files a later pass shipped after it was dropped.
    std::string name;
    StoreId epoch{};
    // The current seal point, or the last recorded one for an unsealed,
    // busy or fenced table.
    std::optional<std::uint64_t> revision{};
    // With `revision`: issued from the table's commit-time counter before the
    // seal point was sampled.
    std::uint64_t time_bound_ms = 0;
    std::uint64_t schema_version = 0;
    // `table.<schema version>.<SHA-256>.manifest`; empty for a dropped table.
    std::string manifest;
    // Shipped since the predecessor, in `table.<epoch>/`.
    std::vector<WalArchiveFile> files;
    WalArchiveTableState state = WalArchiveTableState::kUnsealed;
    std::string reason{};
    std::uint64_t deletion_floor = 0U;
    friend bool operator==(const WalArchiveTableEntry&, const WalArchiveTableEntry&) = default;
};

// The section `commits` of a seal: what restore needs to decide which
// cross-table commits and which results of request IDs it can keep.
struct WalArchiveCommits {
    // The last transaction of the directory at the catalog capture; zero before
    // the first. A table sealed here has every commit through it that names it.
    std::uint64_t last_txn = 0U;
    // The transaction of the newest ID result in the ID files of this chain
    // through this seal; zero while there is none.
    std::uint64_t request_txn = 0U;
    // The limits of the request ledger in force.
    std::uint64_t request_window_ms = 0U;
    std::uint64_t request_max_bytes = 0U;
    // ID files first listed here: `requests.<SHA-256>` in `directory.<id>/`.
    std::vector<WalArchiveFile> request_files{};
    friend bool operator==(const WalArchiveCommits&, const WalArchiveCommits&) = default;
};

struct WalArchiveRecord {
    StoreId directory{};
    std::uint64_t captured_ms = 0;
    // The capture time of the previous record of the chain; zero at a chain start.
    std::uint64_t predecessor_ms = 0;
    // `users.<SHA-256>` and `migrations.<SHA-256>` in `directory.<id>/`; empty
    // when the data directory has no such file.
    std::string users;
    std::string ledger;
    std::vector<WalArchiveTableEntry> tables;
    StoreId chain{};
    // Set by SetWalArchiveCoverage and by the parser.
    std::optional<crypto::Sha256Digest> coverage{};
    bool certified_time_bounds = false;
    WalArchiveCommits commits{};
    friend bool operator==(const WalArchiveRecord&, const WalArchiveRecord&) = default;
};

[[nodiscard]] std::vector<std::uint8_t> SerializeWalArchiveRecord(const WalArchiveRecord& record);
// Freeze the published coverage separately from serialization of the seal's inventory.
void SetWalArchiveCoverage(WalArchiveRecord& record);
[[nodiscard]] WalArchiveRecord ParseWalArchiveRecord(const std::vector<std::uint8_t>& bytes);
[[nodiscard]] WalArchiveRecord ReadWalArchiveRecord(const std::filesystem::path& path);
// Returns a verified, rewound file opened without following descendant links.
[[nodiscard]] std::unique_ptr<SharedFileInput> OpenWalArchiveInventoryFile(const std::filesystem::path& directory,
    const WalArchiveFile& expected);
// Checks an ID file of a seal, visits its results and returns the transaction
// of the last one. `directory` is the archive's `directory.<id>/` of `data_dir`.
[[nodiscard]] std::uint64_t ReadWalArchiveRequests(const std::filesystem::path& directory,
    const WalArchiveFile& expected, const StoreId& data_dir, const TxnRequestVisitor& visit = {});
[[nodiscard]] std::vector<std::uint8_t> ReadWalArchiveMetadata(const std::filesystem::path& directory,
    const std::string& name, std::string_view prefix, std::string_view suffix, std::uint64_t limit);
// The chain file: the data-directory id and the capture time of the last
// published record.
[[nodiscard]] std::vector<std::uint8_t> SerializeWalArchiveChain(const StoreId& directory, std::uint64_t captured_ms,
    std::uint64_t certified_floor_ms = 0U);
// The capture time a chain file of `directory` holds.
[[nodiscard]] std::uint64_t ParseWalArchiveChain(const std::vector<std::uint8_t>& bytes, const StoreId& directory,
    std::uint64_t* certified_floor_ms = nullptr);
// `table.<epoch hex32>`, the directory of one table's archive files.
[[nodiscard]] std::string WalArchiveTableDirName(const StoreId& epoch);
// `directory.<data-directory id hex32>`, the directory of its seal records.
[[nodiscard]] std::string WalArchiveDirectoryDirName(const StoreId& directory);
// `seal.<capture time in Unix ms, 20 digits>`.
[[nodiscard]] std::string WalArchiveRecordName(std::uint64_t captured_ms);
// `<prefix>.<SHA-256 of bytes, 64 lowercase hex digits>`, named by content.
[[nodiscard]] std::string WalArchiveContentName(std::string_view prefix, const std::vector<std::uint8_t>& bytes);
// The capture time a seal record name holds; std::nullopt for another name.
[[nodiscard]] std::optional<std::uint64_t> ParseWalArchiveRecordName(std::string_view name);
// The epoch a `table.<epoch>` name holds; std::nullopt for another name.
[[nodiscard]] std::optional<StoreId> ParseWalArchiveTableDirName(std::string_view name);
// Offline restore planning over one chain's seals (capture time -> predecessor).
// Zero for `selected_ms` takes the chain through the newest listed seal.
[[nodiscard]] std::vector<std::uint64_t> WalArchiveRestoreChain(const std::map<std::uint64_t, std::uint64_t>& seals,
    std::uint64_t anchor_ms, std::uint64_t selected_ms = 0U);
struct WalArchiveRevisionSeal {
    std::uint64_t captured_ms = 0U;
    std::uint64_t revision = 0U;
    std::uint64_t deletion_floor = 0U;
    bool follower = false;
};
// `positions` contains only sealed positions for the backed-up epoch, in chain order.
[[nodiscard]] WalArchiveRevisionSeal SelectWalArchiveRevision(std::span<const WalArchiveRevisionSeal> positions,
    std::string_view table, std::uint64_t backup_revision, std::uint64_t requested_revision, std::uint64_t backup_floor = 0U);
// The last revision of a sealed segment name `C_<coordinates>.<first>-<last>.wal`.
[[nodiscard]] std::optional<std::uint64_t> WalArchiveSegmentLast(std::string_view name);
// Also refuses an archive directory that contains the data directory or lies in it.
void RequireWalArchiveOutside(const WalArchiveConfig& config, const std::filesystem::path& data_dir);
// The command line for one file: %p is `local`, %f is `relative`, %% is %.
[[nodiscard]] std::string ExpandWalArchiveCommand(std::string_view command, std::string_view local,
    std::string_view relative);
// Ends the chain before writes that would bypass the archive.
// An offline mutation also syncs an absent name in case removal was retried.
void RemoveWalArchiveStaging(const std::filesystem::path& data_dir, bool sync_if_missing = false);

// The server's archiver: every interval it seals each table, stages its
// sealed segments, ships everything staged and publishes one seal record.
class WalArchiver {
  public:
    WalArchiver(TableCatalog& catalog, WalArchiveConfig config);
    ~WalArchiver();
    WalArchiver(const WalArchiver&) = delete;
    WalArchiver& operator=(const WalArchiver&) = delete;

    // Starts the worker; its first pass runs at once.
    void Start();
    // Stops the worker; with `final_pass`, runs one more pass. Failures are
    // logged.
    void Stop(bool final_pass) noexcept;
    // One pass now; rethrows its failure. `cancel` stops a wait for the
    // backup metadata gate.
    void RunPass(std::stop_token cancel = {}, bool sample_usage = true);
    [[nodiscard]] WalArchiveStatus Status() const;
    [[nodiscard]] WalArchiveUsage SampledUsage(const StoreId& epoch) const;
    [[nodiscard]] std::uint64_t BackupSeal(bool* time_certified) const;
    [[nodiscard]] const StoreId& ChainId() const noexcept { return chain_id_; }

  private:
    friend struct WalArchiveTestAccess;
    // What the pass captured under the backup metadata gate.
    struct CatalogCapture {
        struct TableCapture {
            std::shared_ptr<Table> table{};
            WalArchiveTableEntry entry{};
            std::optional<std::string> manifest_error{};
        };
        std::vector<TableCapture> tables;
        std::string users;
        std::string ledger;
        std::uint64_t captured_ms = 0U;
        WalArchiveCommits commits{};
    };

    void Run(std::stop_token stop);
    void RunPassLogged(std::stop_token cancel, bool sample_usage = true) noexcept;
    void Pass(std::stop_token cancel);
    // Ships a seal record staged before a crash and makes it the chain's last.
    void FinishStagedRecords();
    [[nodiscard]] CatalogCapture CaptureCatalog(std::stop_token cancel);
    // The caller holds a lease of `table`. After some passes without a time
    // bound this pauses the admission of a table that never rests.
    [[nodiscard]] std::optional<ChunkStore::ArchiveSeal> TrySampleTimeCut(Table& table, ChunkStore& store);
    [[nodiscard]] std::optional<ChunkStore::ArchiveSeal> SampleTimeCut(Table& table, ChunkStore& store, bool paused);
    // Stages `bytes` as `<directory>/<name>` unless that file is already staged.
    void StageBytes(const std::filesystem::path& directory, const std::string& name, const std::vector<std::uint8_t>& bytes);
    void UseLastCapture(WalArchiveTableEntry& entry) const;
    void StageTable(CatalogCapture::TableCapture& capture);
    // Stages the results of request IDs that no published seal has. After all
    // tables: a commit through a sealed revision has added its result before.
    void StageRequests(WalArchiveCommits& commits);
    // Also ships the current users and ledger files; superseded ones are dropped.
    // The ID file of `capture` stays staged for PublishRecord.
    void ShipStaged(std::map<StoreId, WalArchiveTableEntry>& entries, const CatalogCapture& capture);
    void PublishRecord(const WalArchiveRecord& record);
    void RememberRecord(const WalArchiveRecord& record);
    void RemoveShipped(const WalArchiveRecord& record);
    struct RetentionPlan {
        std::vector<std::filesystem::path> records{};
        std::set<std::filesystem::path> files{};
    };
    [[nodiscard]] RetentionPlan PlanRetention(WalArchiveRecord& record) const;
    void ApplyRetention(const RetentionPlan& plan);
    void ResumeRetention();
    [[nodiscard]] std::uint64_t StagedBytes() const;
    void SampleUsage(std::stop_token stop);
    void InvalidateUsage(const StoreId& epoch);
    // Ships the local file `source` as `<relative_dir>/<name>`. A checked
    // segment or a retried seal dependency must match its original inventory.
    [[nodiscard]] WalArchiveFile Ship(const std::filesystem::path& source, const std::string& relative_dir,
        const std::string& name, const WalArchiveFile* expected = nullptr);

    TableCatalog& catalog_;
    const WalArchiveConfig config_;
    const StoreId directory_id_;
    const std::filesystem::path staging_;
    std::filesystem::path destination_;
    std::uint32_t destination_parent_syncs_ = 0U;
    StoreId chain_id_{};
    // Serializes passes of the worker, RunPass and Stop.
    std::mutex pass_mutex_;
    std::stop_token command_stop_;
    std::chrono::steady_clock::time_point command_deadline_ = std::chrono::steady_clock::time_point::max();
    bool destination_parents_synced_ = false;
    // The capture time of the chain's last published record; zero before
    // the first of a new chain. Under pass_mutex_.
    std::uint64_t predecessor_ms_ = 0U;
    // The capture time of the last record this process tried to publish.
    std::uint64_t last_attempt_ms_ = 0U;
    std::uint64_t persisted_time_floor_ms_ = 0U;
    const bool time_enabled_;
    // The passes since the last time bound of each table and the time that
    // this pass may still keep tables from writing. Under pass_mutex_.
    std::map<StoreId, std::uint32_t> passes_without_time_;
    std::chrono::steady_clock::duration time_pause_limit_;
    std::chrono::steady_clock::duration time_pause_left_{};
    // Names already shipped by this process, so unchanged manifests, users
    // and ledger files are not shipped again each pass. Under pass_mutex_.
    std::map<StoreId, std::string> shipped_manifests_;
    std::map<StoreId, WalArchiveTableEntry> last_captured_;
    std::string shipped_users_;
    std::string shipped_ledger_;
    // `request_txn` of the last published record.
    std::uint64_t request_txn_ = 0U;
    mutable std::mutex status_mutex_;
    WalArchiveStatus status_;
    // The worker advances these cursors under pass_mutex_, between archive
    // mutations. Readers of the published values take only usage_mutex_.
    struct UsageScan {
        std::optional<std::filesystem::file_time_type> modified{};
        std::filesystem::directory_iterator next{};
        std::uint64_t bytes = 0U;
        std::optional<std::uint64_t> complete_bytes{};
        bool seen_directory = false;
    };
    std::map<StoreId, UsageScan> usage_scans_;
    mutable std::mutex usage_mutex_;
    std::map<StoreId, std::optional<std::uint64_t>> published_usage_;
    std::mutex wait_mutex_;
    std::condition_variable_any wait_cv_;
    std::jthread worker_;
};

}  // namespace chunkdb
