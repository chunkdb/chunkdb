#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <exception>
#include <filesystem>
#include <functional>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "chunkdb/backup_gate.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/metrics.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/reply.hpp"
#include "chunkdb/statement_mutex.hpp"
#include "chunkdb/table_catalog.hpp"

namespace chunkdb {

class IdleIo;
class ServerByteBudget;

namespace cql {
struct SetBlock;
struct DeleteBlock;
struct WriteArea;
struct CopyArea;
struct SetChunks;
struct GetBlockValues;
struct Parsed;
}  // namespace cql

// The wire protocol this engine speaks: CQL statements with typed replies
// (docs/PROTOCOL.md).
inline constexpr int kProtocolVersion = 3;
// Before login a request line and a kept parameter frame each take at most
// this many bytes (or --max-line-bytes when smaller): login messages are
// short, and the server reserves line and frame credit for logins by it.
inline constexpr std::size_t kMaxLoginLineBytes = 8192U;

// docs/design/USERS_DESIGN.md; defined in src/.
class UserRegistry;
class UserConnectionTicket;
class AuditLog;
class SlotWatch;
class CatalogFeed;
class CatalogSubscription;
struct CatalogScope;
struct CatalogState;
struct User;
class ReadRightCheck;
struct PendingLogin;
class PeerSecret;
class ReadTicket;
struct ReadRequirement;
class ReplicationWaiting;
struct MemberRecord;
struct DirectoryCopy;
struct ReplicationPushValue;
enum class Right : std::uint8_t;
enum class ServerRight : std::uint8_t;

// Deterministic command interleavings, following the feed hooks.
struct CommandEngineTestHook {
    enum class Point { kAfterSlotTablesListed, kBeforeSlotTableList, kAfterBackupAborted, kAfterBackupStreamProgress, kBeforeTxnBudgetReclaim,
        kAfterRestoreProgress, kAfterRestoreUserRead, kBeforeTableStatsListing,
        kBeforeCatalogRefresh, kAfterCatalogMark, kBeforeSlotOwnerBind, kAfterCatalogTablesCaptured,
        kBeforeBlockSyntaxCacheAllocation, kReuseBlockSyntax, kBeforeSlotWatchReply, kBeforeSlotWatchUserRecheck,
        kBeforePromotionReply, kBeforeIndexedBlockRecheck,
        // A statement checked its right on `table` and has not resolved the name yet.
        kAfterTableRightCheck };
    virtual ~CommandEngineTestHook() = default;
    virtual void Run(Point point, std::string_view table) = 0;
};

// A statement the logged-in user has no right to run: PERMISSION_DENIED.
class PermissionDeniedError : public std::runtime_error {
  public:
    explicit PermissionDeniedError(std::string_view right, std::string_view table = {});
    PermissionDeniedError(std::string_view right, std::string_view table, const std::string& message);
    [[nodiscard]] const std::string& right() const noexcept { return right_; }
    [[nodiscard]] const std::string& table() const noexcept { return table_; }

  private:
    std::string right_;
    std::string table_;
};

// The user a connection logged in as was dropped, perhaps created again:
// AUTH_REQUIRED, and the connection closes.
class UserDroppedError : public std::runtime_error {
  public:
    UserDroppedError() : std::runtime_error("the user of this connection was dropped; log in again") {}
};

struct EngineConfig {
    // Logins need a user and password of `users` (SCRAM-SHA-256). When false
    // (--auth none, for local development), HELLO 3 logs in without a user,
    // with every right.
    bool require_auth = true;
    // BACKUP TO destinations are relative to this directory; empty disables BACKUP TO.
    std::filesystem::path backup_dir{};
    std::shared_ptr<UserRegistry> users{};
    // Admits the other members of the replication group, which are no users.
    // Null outside a group with elections.
    std::shared_ptr<const PeerSecret> peer_secret{};
    // Admits the other groups of the cluster. Null without --cluster-secret-file.
    std::shared_ptr<const PeerSecret> cluster_secret{};
    // Set while the server has no replication group yet. The catalog is then an
    // empty stand-in, `users` need not belong to it, and the engine takes only the
    // statements about the group.
    std::shared_ptr<const ReplicationWaiting> waiting{};
    // Failed logins that close a connection; failed logins from one source
    // address that ban it (0: no bans), and for how long.
    std::size_t max_auth_failures = 5;
    std::size_t max_auth_failures_per_ip = 5;
    std::size_t auth_failure_delay_ms = 50;
    std::size_t auth_failure_ban_ms = 1000;
    // Every login must be bound to its TLS connection
    // (--auth-channel-binding require).
    bool require_channel_binding = false;
    // Logins and administrative statements, when set (--audit-log).
    std::shared_ptr<AuditLog> audit{};
    // Statements slower than this many ms are logged at WARN; 0: none.
    std::size_t slow_statement_ms = 0;
    // Reported by HELLO.
    std::string server_version = "unknown";
    std::size_t max_line_bytes = 65536;
    // Transactions (docs/design/TRANSACTIONS_DESIGN.md): how long one may stay
    // open, and the bytes of the private chunk copies of one and of all.
    std::chrono::milliseconds txn_max_duration{5000};
    std::size_t txn_max_bytes = 16ULL * 1024ULL * 1024ULL;
    std::size_t txn_total_bytes = 256ULL * 1024ULL * 1024ULL;
};

// What the audit and slow-statement logs say about a statement; the engine
// fills it only while either log is enabled.
struct StatementLogInfo {
    // The statement's verb, e.g. "SET BLOCK"; null until it parses.
    const char* verb = nullptr;
    // The audit event, null for statements the audit log leaves out.
    const char* audit_event = nullptr;
    // Which ALTER USER form ran, e.g. "add_verifier"; null for other statements.
    const char* change = nullptr;
    std::string table;
    std::string target_user;
    std::string slot;
    std::string migration;
    // The chunks the statement read or wrote, where the engine knows.
    std::optional<std::size_t> chunks;
    std::optional<std::uint64_t> target_connection;
};

// Orders chunk coordinates (x, then y, then z).
struct ChunkCoordLess {
    bool operator()(const ChunkCoord& lhs, const ChunkCoord& rhs) const noexcept {
        return lhs < rhs;
    }
};

struct SessionTransaction;
struct SessionTxnBlocks;
struct SessionTxnRequest;
class CommitRequestFingerprint;
class RangeRoutes;
struct CommitRequestBinding;
class TxnRequestHold;
class ReplicationWrites;
struct CommitGroupDecision;
struct TxnGroupTable;
struct TxnGroupEdit;
class TxnOverlayCharge;
enum class TxnBlockAction;
struct TxnBlockKey;
class BackupStreamTransport;

// An engine's open transactions and their charged bytes.
struct TxnBudget {
    // The private copies and snapshot entries of all open transactions.
    std::atomic<std::size_t> bytes{0};
    [[nodiscard]] bool TryReserve(std::size_t amount, std::size_t limit) {
        auto used = bytes.load();
        while (used <= limit && amount <= limit - used) {
            if (bytes.compare_exchange_weak(used, used + amount)) return true;
        }
        return false;
    }
    // Guards `open` and each open transaction's `in_statement`.
    std::mutex mutex;
    std::list<SessionTransaction*> open;
};

struct SessionTxnTable {
    SessionTxnTable();
    ~SessionTxnTable();
    SessionTxnTable(SessionTxnTable&&) noexcept;
    SessionTxnTable& operator=(SessionTxnTable&&) noexcept;

    std::shared_ptr<Table> table{};
    std::unique_ptr<TxnSnapshot> snapshot{};
    std::exception_ptr unavailable{};
    bool touched = false;
    std::set<ChunkCoord, ChunkCoordLess> read_set{};
    std::map<ChunkCoord, ChunkState, ChunkCoordLess> writes{};
    std::unique_ptr<SessionTxnBlocks> blocks{};
};

// A connection's open transaction (docs/design/TRANSACTIONS_DESIGN.md).
// While `in_statement` is set only its session's statement uses it; while
// it is clear, the engine may end it under the budget's mutex once it is
// past --txn-max-duration-ms, so its bytes do not wait for the client.
struct SessionTransaction {
    using Tables = std::map<std::string, SessionTxnTable, std::less<>>;
    // Charge the persistent entry and history registration, both pass
    // vectors, and room for their nodes, names and retained errors.
    [[nodiscard]] static constexpr std::size_t SnapshotTableBytes(std::string_view name) noexcept {
        return sizeof(Tables::value_type) + sizeof(TxnSnapshot) + 3U * sizeof(CatalogTxnSnapshot) +
            32U * sizeof(void*) + 4U * name.size();
    }
    // Registers the transaction in `budget`.
    SessionTransaction(TxnBudget* budget, std::chrono::steady_clock::time_point started);
    SessionTransaction(const SessionTransaction&) = delete;
    SessionTransaction& operator=(const SessionTransaction&) = delete;
    // Unregisters it and releases its bytes.
    ~SessionTransaction();

    TxnBudget* budget;
    // This transaction in budget->open.
    std::list<SessionTransaction*>::iterator entry{};
    // A statement of the session is using the transaction; guarded by
    // budget->mutex.
    bool in_statement = false;
    std::chrono::steady_clock::time_point started;
    // BEGIN READ ONLY: writes are refused and reads keep no read set.
    bool read_only = false;
    // The range that the transaction uses. Its snapshot has the parts of this range
    // only. Without one it uses tables that are not sharded.
    std::optional<std::uint64_t> range{};
    // Capture can succeed when the directory has no tables.
    bool captured = false;
    Tables tables{};
    std::size_t read_chunks = 0;
    std::size_t written_chunks = 0;
    // Most recent writer. A PUBLISH belongs to its own table.
    SessionTxnTable* writer = nullptr;
    SessionTxnTable* message_table = nullptr;
    bool multiple_writers = false;
    void Touch(SessionTxnTable& table, bool writing = false) noexcept;
    void SetMessage(std::optional<FeedMessage> value) noexcept;
    // Snapshot entries, private writes and sparse block state, also counted in budget->bytes.
    std::size_t bytes = 0;
    // The message a write's PUBLISH gave, which COMMIT publishes; at most
    // kMaxFeedMessageBytes, outside `bytes`.
    std::optional<FeedMessage> message{};
    // The effective tag captured by BEGIN, including a possible empty tag.
    std::optional<std::string> tag{};
    // The ID of BEGIN ID and the statements since, which COMMIT compares. It
    // stays when a conflict ends the transaction's work.
    std::unique_ptr<SessionTxnRequest> request{};
    // Set when a statement got CONFLICT: the snapshot, writes and message are
    // gone, and every statement but COMMIT and ROLLBACK answers this reply,
    // so a statement sent after the conflict never runs outside the
    // transaction.
    std::optional<std::string> aborted{};

    // What Detach takes out of the transaction.
    struct Released {
        Tables tables{};
        std::optional<FeedMessage> message{};
    };

    // Ends the transaction, keeping `reply` as the answer and releasing its
    // bytes; the snapshot, copies and message are returned, so a caller
    // holding a lock can destroy them after releasing it.
    [[nodiscard]] Released Detach(std::string reply);
    // Drops the snapshot, writes and message, keeping `reply` as the answer.
    void Abort(std::string reply) { (void)Detach(std::move(reply)); }
};

inline constexpr std::uint64_t kMaxStatementTimeoutMs = 86400000U;

struct SessionHelloOptions {
    std::optional<std::string> client_name;
    std::optional<std::uint64_t> statement_timeout_ms;
    std::optional<std::string> default_tag;
    std::vector<std::string> unknown_options;
    std::optional<bool> block_value_lookup{};
    // Each reply begins with the position it covers.
    std::optional<bool> positions{};
};

// A connection id unique within the process, from one counter for the server
// and the engine.
[[nodiscard]] std::uint64_t NewConnectionId();

struct SessionControlAccess {
    std::uint64_t requester_connection_id = 0U;
    std::uint64_t user_incarnation = 0U;
    bool admin_all = false;
    // Lists every connection without controlling it: ADMIN on `*` or MONITOR.
    bool list_all = false;
};

struct ConnectionInfo {
    std::uint64_t id = 0U;
    std::string user, peer, state, statement;
    // What the running statement reported done; std::nullopt when it reports nothing.
    std::optional<StatementProgress> progress{};
};

struct SessionControlCallbacks {
    std::size_t max_response_bytes = kMaxChunkRangeResponseBytes;
    // Synchronous enumeration; visitor exceptions propagate without truncation.
    std::function<void(const SessionControlAccess&, const std::function<void(const ConnectionInfo&)>&)> enumerate;
    std::function<bool(const SessionControlAccess&, std::uint64_t)> cancel;
    std::function<bool(const SessionControlAccess&, std::uint64_t)> kill;
};

// What a login can bind to on a connection (docs/protocol/transport-and-greeting.md): the server
// fills it after the TLS handshake, and it stays empty without TLS.
struct ChannelBindings {
    // The connection reaches this server over TLS.
    bool tls = false;
    // `tls-exporter` data (RFC 9266); empty unless the connection is TLS 1.3.
    std::vector<std::uint8_t> tls_exporter;
    // `tls-server-end-point` data (RFC 5929), the hash of the certificate the
    // server presented; empty when its signature algorithm defines none.
    std::vector<std::uint8_t> tls_server_end_point;
};

class SlotWatchReservation {
  public:
    virtual ~SlotWatchReservation() = default;
    virtual void Publish(std::shared_ptr<SlotWatch> watch) noexcept = 0;
};

struct SessionState {
    // Transport schedules delayed authentication replies without sleeping.
    std::chrono::steady_clock::time_point reply_not_before{};
    std::shared_ptr<const SessionControlCallbacks> connection_controls;
    // The transport counted this complete request before queue admission.
    bool request_admitted = false;
    // Socket sessions queue audit output so the transport never flushes it.
    bool defer_audit = false;
    // Identifies the connection in HELLO replies and the audit log; unique
    // within the process (NewConnectionId).
    std::uint64_t connection_id = 0U;
    std::size_t idle_timeout_ms = 60000U;
    std::uint64_t default_statement_timeout_ms = 0U;
    std::size_t max_watches = 64U;
    SessionHelloOptions hello_options;
    std::unique_ptr<FeedSubscription> watch;
    std::shared_ptr<SlotWatch> slot_watch;
    // WATCH CATALOG.
    std::shared_ptr<CatalogSubscription> catalog_watch;
    // A WATCH of any kind is open.
    [[nodiscard]] bool Watching() const noexcept { return watch || slot_watch || catalog_watch; }
    std::function<bool()> reserve_watch{};
    std::function<std::unique_ptr<SlotWatchReservation>()> reserve_slot_watch{};
    FeedOptions watch_options;
    // Server shutdown interrupts backup work, independent of client lifetime.
    std::stop_token backup_cancelled;
    std::string remote_address;
    // The client's "[address]:port", as SHOW CONNECTIONS names it; set with
    // remote_address.
    std::string remote_endpoint;
    bool authenticated = false;
    std::size_t failed_auth_attempts = 0;
    bool close_after_reply = false;
    // The refusal a write with RETURNING answered as applied false
    // (VERSION_MISMATCH or CONDITION_FAILED), counted in the metrics as
    // that error; empty otherwise. Set by the statement, cleared by Execute.
    std::string_view refused_write;
    // HELLO succeeded; every other command needs it.
    bool greeted = false;
    // The logged-in user, or the login name of a member of the replication
    // group; empty when logins need no user.
    std::string user;
    // The login proved the peer secret on a bound connection. It belongs to no
    // user, so the session has no rights and runs only peer statements.
    bool peer_login = false;
    // The same with the cluster secret, for the leader of another group.
    bool cluster_login = false;
    ChannelBindings channel_bindings;
    std::shared_ptr<const MemberRecord> replication_peer{};
    std::uint64_t replication_term = 0U;
    // The last answer to REPLICATION JOIN. Only another one is audited, because a
    // server that waits for its place asks every second.
    std::string replication_join{};
    std::shared_ptr<const DirectoryCopy> replication_snapshot{};
    // The incarnation of that user at login, also the incarnation of
    // `user_ticket` (UserRegistry::FindIncarnation).
    std::uint64_t user_incarnation = 0U;
    std::shared_ptr<UserConnectionTicket> user_ticket;
    // That user as of `user_generation` of the registry; null for good once
    // dropped, even when a user of that name is created again.
    std::shared_ptr<const User> user_rights;
    std::uint64_t user_generation = 0;
    // One named read right, valid while user_rights is current.
    std::array<char, kMaxTableNameLength> read_right_table{};
    std::size_t read_right_table_size = 0U;
    std::optional<Right> read_right{};
    // The registry generation at which the published rights view last
    // showed that user, at that incarnation.
    std::uint64_t user_present_generation = 0;
    // READ of that user on the table of the open watch, which the feed checks
    // while it streams; null without users.
    std::shared_ptr<ReadRightCheck> watch_right;
    // The range that `watch` follows; null for a table that is not sharded.
    std::shared_ptr<const TablePart> watch_part{};
    // Between HELLO 3 USER and AUTH: the SCRAM exchange in progress.
    std::shared_ptr<PendingLogin> pending_login;
    // The table the last statement named, kept so the next statement on it
    // skips the catalog; a dropped table is looked up again.
    std::shared_ptr<Table> table;
    // Between BEGIN and COMMIT or ROLLBACK; a closed connection rolls it
    // back.
    std::unique_ptr<SessionTransaction> transaction;
    // The ranges as this session last saw them, and the last table that was not a
    // sharded one then, which the next statement on it need not look up.
    struct RangeView {
        std::uint64_t version = 0U;
        std::shared_ptr<const RangeRoutes> routes{};
        std::string other_table{};
    };
    RangeView ranges{};
    // Of the running statement on a sharded table: the range that answers it, or
    // nothing if it shows the table itself. With coordinates also the smallest box
    // around its chunks, and the chunk sizes that gave this box: of the table, and
    // of `source`, the other table that a COPY reads.
    struct RangeRoute {
        bool sharded = false;
        std::optional<std::uint64_t> range{};
        std::optional<std::pair<ChunkCoord, ChunkCoord>> chunks{};
        GeometryConfig shape{};
        std::string source{};
        GeometryConfig source_shape{};
    };
    RangeRoute route{};
};

class CommandEngine {
  public:
    CommandEngine(
        EngineConfig config,
        std::shared_ptr<TableCatalog> catalog,
        std::shared_ptr<MetricsRegistry> metrics = nullptr);
    ~CommandEngine();
    CommandEngine(const CommandEngine&) = delete;
    CommandEngine& operator=(const CommandEngine&) = delete;

    // Whether the session belongs to a member of this server's replication
    // group: an admitted peer, or a login with the peer secret.
    [[nodiscard]] static bool PeerConnection(const SessionState& session) noexcept;
    // Whether it belongs to another group of the cluster.
    [[nodiscard]] static bool ClusterConnection(const SessionState& session) noexcept { return session.cluster_login; }

    // One admission for a complete post-HELLO request, including a drained rejection.
    [[nodiscard]] std::optional<std::string> AdmitUserStatement(SessionState& session, std::string_view line) const;

    // A statement with parameters ($1 ... $n) is followed by n frames
    // (`$<length>` or `$-1`, then the bytes). PlanPayload tells the
    // connection the most bytes each frame may hold, by the column it is a
    // value of (kParameters), or to drain bounded opaque frames before
    // sending reject_response (kDiscard).
    enum class PayloadPlan { kNone, kParameters, kDiscard };
    struct PayloadRequest {
        PayloadPlan plan = PayloadPlan::kNone;
        std::vector<std::size_t> parameter_limits{};
        std::string reject_response{};
        std::size_t frame_count = 0U;
        // Unknown HELLO option values are bounded and discarded, but their
        // placeholder still participates in numeric parameter indexing.
        std::vector<bool> opaque_parameters{};
        // An oversized known HELLO option is drained, then rejected without
        // counting it as a failed authentication attempt.
        std::vector<std::string> parameter_rejections{};
        // SET BLOCK bounds actual frame lengths together. Other forms keep
        // their existing per-frame bound (a chunk may hold many blocks).
        std::size_t parameter_bytes_limit = std::numeric_limits<std::size_t>::max();
        // Syntax only. Execution still resolves rights and the current schema.
        std::shared_ptr<const cql::Parsed> parsed_block{};
        // With kDiscard inside BEGIN ID: hashes the frames while they drain.
        // The session's transaction owns it.
        CommitRequestFingerprint* transcript = nullptr;
        // The line began with AFTER, whose first `after_bytes` the caller cuts
        // off. The rest of the plan is that of the statement behind it, which
        // runs once AdmitRead lets it. The limits of its frames can be far
        // above what they hold, so charge each one by its announced length.
        std::shared_ptr<const ReadRequirement> after{};
        std::size_t after_bytes = 0U;
    };
    [[nodiscard]] PayloadRequest PlanPayload(SessionState& session, std::string_view line) const;

    // Whether a statement behind AFTER can run. Begins its wait if `ticket` is
    // empty, and otherwise looks at that one, which is done, past its deadline
    // or stopped. Nothing with an empty ticket: it can run now. Nothing with a
    // ticket: it waits, and `notify` runs from any thread once that ends. Else
    // the reply that refuses it. The caller holds nothing meanwhile that the
    // applying thread or the installation of a directory needs.
    [[nodiscard]] std::optional<std::string> AdmitRead(std::shared_ptr<ReadTicket>& ticket,
        const ReadRequirement& requirement, std::function<void()> notify);

    // `parameters` are the frames kParameters asked for, std::nullopt for
    // `$-1`. A line that begins with AFTER waits here, on the caller's thread.
    [[nodiscard]] std::string Execute(
        SessionState& session,
        std::string_view line,
        std::span<const std::optional<std::string>> parameters = {},
        std::unique_ptr<ReplyContinuation>* continuation = nullptr,
        const std::function<void(std::size_t)>* reserve_reply = nullptr,
        BackupStreamTransport* backup_stream = nullptr);
    [[nodiscard]] std::string RejectPayload(SessionState& session, std::string_view line, std::string response);
    // Records a refused login line, including terminal framing errors that
    // the transport replies to directly.
    void AuditRejectedLogin(const SessionState& session, std::string_view line, const std::string& response) const;
    // The error that ends a watch whose user lost READ on `table`: NO_TABLE,
    // as a statement on a table the user cannot see gets, or AUTH_REQUIRED
    // once the user was dropped.
    [[nodiscard]] static std::string LostWatchReply(bool user_dropped, const std::string& table);
    // The error that ends a catalog watch whose user lost MONITOR and ADMIN on
    // `*`, or MANAGES USERS when the watch shows users: PERMISSION_DENIED, or
    // AUTH_REQUIRED once the user was dropped.
    [[nodiscard]] static std::string LostCatalogWatchReply(bool user_dropped, std::string_view missing_right);
    // WATCH AREA changes the areas of an ordinary watch without SLOT.
    // The reply is `{epoch, revision}`, the last position read with the old areas.
    [[nodiscard]] std::string ReplaceWatchAreas(SessionState& session, const std::vector<FeedArea>& areas) const;
    [[nodiscard]] static std::string LostReplicationWatchReply(bool user_dropped);
    [[nodiscard]] const std::shared_ptr<MetricsRegistry>& metrics() const noexcept {
        return metrics_;
    }
    // SHOW METRICS text: the registry with the store counters of every table.
    [[nodiscard]] std::string RenderMetrics() const;
    // The users of the data directory; null without users.
    [[nodiscard]] const std::shared_ptr<UserRegistry>& users() const noexcept { return config_.users; }
    // Test-only visibility into the bounded auth-failure tracking table.
    [[nodiscard]] std::size_t AuthFailureTrackedSourcesForTests();
    void SetHookForTests(CommandEngineTestHook* hook) noexcept {
        hook_.store(hook, std::memory_order_release);
    }
    // What RELOAD TLS runs: the server's reload, which throws when the new
    // certificate or key is refused. Empty (the default, and without TLS):
    // RELOAD TLS is refused. Setting it waits for a reload in progress.
    void SetTlsReload(std::function<void()> reload) {
        std::lock_guard lock(tls_reload_mutex_);
        tls_reload_ = std::move(reload);
    }

  private:
    friend class ChunkServer;
    friend class IdleIo;

    [[nodiscard]] PayloadRequest PlanPayloadWithSyntaxCache(SessionState& session, std::string_view line,
        const std::shared_ptr<ServerByteBudget>& block_syntax_budget) const;
    // These two are for the I/O thread, which must not wait. Nothing while a
    // replication group installs a directory, or waits to do so, and the
    // request needs what the installation replaces. The caller tries again.
    [[nodiscard]] std::optional<PayloadRequest> TryPlanPayload(SessionState& session, std::string_view line,
        const std::shared_ptr<ServerByteBudget>& block_syntax_budget) const;
    [[nodiscard]] std::optional<std::string> TryExecute(SessionState& session, std::string_view line,
        std::span<const std::optional<std::string>> parameters);

    // With `held_back` the call sets it in place of such a wait, and changes
    // nothing. Otherwise the wait ends with the statement.
    [[nodiscard]] std::string ExecutePlanned(
        SessionState& session,
        std::string_view line,
        std::span<const std::optional<std::string>> parameters,
        std::unique_ptr<ReplyContinuation>* continuation,
        const std::function<void(std::size_t)>* reserve_reply,
        BackupStreamTransport* backup_stream,
        const cql::Parsed* planned,
        bool* held_back = nullptr);

    struct IpAuthFailureState {
        std::size_t failures = 0;
        // The part of `failures` per attempted user name; a login clears only
        // its own name's part. Failures of other names stay counted.
        std::vector<std::pair<std::string, std::size_t>> failures_by_user;
        std::chrono::steady_clock::time_point banned_until{};
        std::chrono::steady_clock::time_point last_update{};
    };

    EngineConfig config_;
    std::shared_ptr<TableCatalog> catalog_;
    // APPLY's tables by epoch, checked against the catalog on each use.
    mutable std::mutex epoch_tables_mutex_;
    mutable std::map<StoreId, std::weak_ptr<Table>> epoch_tables_;
    std::shared_ptr<MetricsRegistry> metrics_;
    // SHOW STATUS reports the time since.
    const std::chrono::steady_clock::time_point started_ = std::chrono::steady_clock::now();
    std::mutex auth_failures_mutex_;
    std::unordered_map<std::string, IpAuthFailureState> auth_failures_by_ip_;
    // The open transactions and their bytes.
    TxnBudget txn_budget_;
    std::atomic<CommandEngineTestHook*> hook_{nullptr};
    std::mutex tls_reload_mutex_;
    std::function<void()> tls_reload_;
    // WATCH CATALOG; refreshed after every statement that can change the catalog.
    std::shared_ptr<CatalogFeed> catalog_feed_;
    // The records of the catalog feed (engine_cql.cpp).
    [[nodiscard]] CatalogState ReadCatalog(const CatalogScope& scope) const;
    // Digest of the catalog inputs that can change at startup (engine_cql.cpp).
    [[nodiscard]] std::array<std::uint8_t, 16> CatalogDigest() const;

    // The error reply for an exception a command threw.
    [[nodiscard]] static std::string ErrorReply(const std::exception& error);
    // A protocol 3 statement (engine_cql.cpp); sets `command_class` for the
    // metrics once the statement is known, and fills `info` when not null.
    // BACKUP unlocks `publication`, the hold of a member's directory, once it
    // needs the served tables no longer.
    [[nodiscard]] std::string ExecuteStatement(
        SessionState& session,
        std::string_view line,
        std::span<const std::optional<std::string>> parameters,
        MetricsRegistry::CommandClass& command_class,
        StatementLogInfo* info,
        std::unique_ptr<ReplyContinuation>* continuation,
        const std::function<void(std::size_t)>* reserve_reply,
        BackupStreamTransport* backup_stream,
        const cql::Parsed* planned,
        std::string* payload_rejection = nullptr,
        std::shared_lock<BackupMaintenanceGate>* publication = nullptr);
    // Writes the audit and slow-statement lines of a finished statement.
    void LogStatement(
        const SessionState& session,
        const StatementLogInfo& info,
        std::chrono::steady_clock::time_point started,
        const std::string& response) const;
    void ReportBackupFailure(const std::exception& error);
    std::string FinishBackupStream(SessionState& session, const StatementLogInfo& info,
        std::chrono::steady_clock::time_point started, const std::exception_ptr& failure);
    // Writes the audit line of a login attempt that ended with `response`.
    void AuditLogin(const SessionState& session, std::string_view user, bool known_user, bool unbound_refused,
                    bool succeeded, const std::string& response, bool limited = false) const;
    [[nodiscard]] PayloadRequest PlanParameters(SessionState& session, std::string_view line,
        const std::shared_ptr<ServerByteBudget>& block_syntax_budget) const;
    // The same for a line that begins with AFTER.
    [[nodiscard]] PayloadRequest PlanAfter(SessionState& session, std::string_view line,
        const std::shared_ptr<ServerByteBudget>& block_syntax_budget) const;
    // Execute for such a line.
    [[nodiscard]] std::string ExecuteAfter(
        SessionState& session,
        std::string_view line,
        std::span<const std::optional<std::string>> parameters,
        std::unique_ptr<ReplyContinuation>* continuation,
        const std::function<void(std::size_t)>* reserve_reply,
        BackupStreamTransport* backup_stream);
    // Puts the position that this member has reached before a reply, also one
    // that a continuation holds.
    void AddPosition(const SessionState& session, std::string& response,
        std::unique_ptr<ReplyContinuation>* continuation) const;
    // Whether the tables here can lack what the statement asks for.
    [[nodiscard]] bool MayBeBehind(const ReadRequirement& requirement) const;
    // AUTH_REQUIRED for a session whose user was dropped, closing it after
    // the reply; empty while the user exists.
    [[nodiscard]] std::string LostUserReply(SessionState& session) const;
    // LostUserReply, recorded in the metrics and logs as a refused statement.
    [[nodiscard]] std::string AnswerLostUser(
        SessionState& session, std::string_view line, std::chrono::steady_clock::time_point started);
    // What the logs say about `line` (engine_cql.cpp); nothing when it does
    // not parse.
    static void DescribeLine(std::string_view line, StatementLogInfo& info);
    // The table a statement names, leased for it; the session keeps the
    // table so the next statement on it skips the catalog. `needed` is the
    // right the statement checked, confirmed for the leased table by
    // RecheckRight; std::nullopt when none depends on the name.
    [[nodiscard]] Table::Lease AcquireNamedTable(SessionState& session, const std::string& name,
        std::optional<Right> needed) const;
    // The same without a lease.
    [[nodiscard]] std::shared_ptr<Table> RequireNamedTable(SessionState& session, const std::string& name,
        Right needed) const;

    // Sharded tables (docs/reference/tables/range-statements.md). A part of one is
    // found only by the route of its statement, because its name fits no statement.
    //
    // The ranges as they are now, or null while no table is sharded.
    [[nodiscard]] const RangeRoutes* RoutesOf(SessionState& session) const;
    // Decides which range answers the statement, before it reads or writes. It
    // throws the refusal of a statement that no single range here can answer. The
    // first such statement of a transaction binds it to its range.
    void RouteStatement(SessionState& session, const cql::Parsed& parsed);
    void BindTransaction(SessionState& session, SessionTransaction& txn, std::uint64_t range);
    // The part of the range that the statement goes to.
    [[nodiscard]] std::shared_ptr<Table> RequireRoutedPart(SessionState& session, const std::string& name) const;
    // The last look before the statement uses the part that it leased: the part has
    // the range and all chunks of the route. The table can have been dropped and made
    // again with chunks of another size since then.
    static void RequireRoutedChunks(const SessionState& session, const std::string& name, const Table& table);
    // DESCRIBE of a sharded table without a range.
    [[nodiscard]] std::string DescribeSharded(SessionState& session, const std::string& name) const;
    // SHOW RANGE MAP with the name of a map or, if `table` is given, of that table's map.
    [[nodiscard]] std::string RangeMapReply(SessionState& session, std::string map, const std::string& table) const;
    // Login (engine.cpp): HELLO 3 [USER <name> $1], then AUTH $1.
    [[nodiscard]] std::string HandleHello(
        SessionState& session,
        std::string_view line,
        std::span<const std::optional<std::string>> parameters,
        std::string* audit_user);
    // What the audit log says of a login AUTH refuses, as of AUTH.
    struct AuthAudit {
        bool known_user = false;
        bool unbound_refused = false;
        // Failed without a look at the password, after too many failures.
        bool limited = false;
    };
    [[nodiscard]] std::string HandleAuth(
        SessionState& session,
        std::string_view arguments,
        std::span<const std::optional<std::string>> parameters,
        AuthAudit& audit);
    // The HELLO map that ends a login; `server_signature` is the SCRAM
    // server-final message, empty without a user.
    [[nodiscard]] std::string HelloReply(SessionState& session, std::string_view server_signature) const;
    // The per-source failure tracking of logins: the reply for a banned
    // source (empty when not banned), a failed login (AUTH_FAILED), and a
    // successful one.
    // Whether this server waits for its replication group or for its first copy, and
    // so knows none of the users of the group.
    [[nodiscard]] bool WithoutGroupUsers() const noexcept;
    // What the failures of a login count for: its source address, or nothing if that
    // has no limit. `early`: the login began on a server without the users of its
    // group. The names that this server has then share one count for the address, which
    // limits guesses as elsewhere, but only there, so it keeps nobody out later. All
    // other names share a count that limits nothing, so that they take the same time.
    [[nodiscard]] std::string AuthFailureKey(const SessionState& session, std::string_view user, bool known, bool early) const;
    // The end of the ban, if there is one now.
    [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> AuthBan(const std::string& failure_key);
    [[nodiscard]] std::string AuthBanReply(SessionState& session, const std::string& failure_key);
    // `channel_mismatch`: a bound login made on another connection.
    [[nodiscard]] std::string RecordAuthFailure(SessionState& session, const PendingLogin& login, bool channel_mismatch = false);
    void RecordAuthSuccess(SessionState& session, std::string_view user, const std::string& failure_key);

    // Rights (engine_cql.cpp, docs/design/USERS_DESIGN.md). Each throws
    // TableNotFoundError when the user has no right at all on the table, so
    // names do not leak, and PermissionDeniedError when the right is lower
    // than `needed`.
    [[nodiscard]] const User* CurrentUser(SessionState& session) const;
    [[nodiscard]] SessionControlAccess ControlAccess(SessionState& session) const;
    [[nodiscard]] std::string ListConnections(SessionState& session) const;
    [[nodiscard]] std::string ControlConnection(SessionState& session, std::uint64_t id, bool kill) const;
    [[nodiscard]] std::optional<Right> RightOnTable(SessionState& session, const std::string& table,
        bool cache_read = false) const;
    void RequireRight(SessionState& session, const std::string& table, Right needed) const;
    // After RequireRight, once the statement has resolved the name: confirms
    // the right for the table found. A drop or rename publishes its grants
    // before another table can take the name, so while the users are at the
    // generation RequireRight read, which is one atomic load and compare, the
    // right belongs to that table; otherwise it is read again.
    void RecheckRight(SessionState& session, const std::string& table, Right needed) const;
    // The test hook between RequireRight and the lookup.
    void AfterTableRightCheck(std::string_view table) const;
    void RequireRightOnEveryTable(SessionState& session, Right needed) const;
    // Whether the session's user holds `right`; every right without auth.
    [[nodiscard]] bool HasServerRight(SessionState& session, ServerRight right) const;
    // MONITOR, or ADMIN on `*`, which includes what MONITOR allows.
    void RequireReplication(SessionState& session) const;
    // The table APPLY writes into: the one whose epoch the push names.
    [[nodiscard]] std::shared_ptr<Table> TableOfEpoch(const StoreId& epoch) const;
    // APPLY and APPLY GROUP of commits and progress, and APPLY of one schema,
    // collection or compaction push (docs/design/REPLICATION_APPLY.md).
    [[nodiscard]] std::string ApplyPushes(std::span<const std::optional<std::string>> frames, bool group);
    [[nodiscard]] std::string ApplyMaintenance(const ReplicationPushValue& value);
    void RequireMonitor(SessionState& session) const;
    // CREATE TABLE: ADMIN on the name, on a prefix of it, or on `*`.
    void RequireCreateRight(SessionState& session, const std::string& table) const;
    void RequireManagesUsers(SessionState& session) const;
    // Records a reply in the command metrics.
    // `refusal`, when not empty, is the error code a reply that is not an
    // error stands for (SessionState::refused_write).
    void ObserveReply(
        MetricsRegistry::CommandClass command_class,
        std::chrono::steady_clock::time_point started,
        const std::string& response,
        std::string_view refusal = {});
    [[nodiscard]] std::string HandleMetrics() const;

    // Transactions (engine_cql.cpp, docs/design/TRANSACTIONS_DESIGN.md).
    [[nodiscard]] std::string TxnBegin(SessionState& session, bool read_only, const std::string* tag,
        std::unique_ptr<SessionTxnRequest> request);
    [[nodiscard]] std::string TxnCommit(SessionState& session);
    // Commits with an ID (docs/protocol/request-ids.md). The user IDs belong
    // to: empty without authentication.
    [[nodiscard]] const std::string& RequestUser(const SessionState& session) const noexcept;
    // Holds the ID of a write outside a transaction, or finds its result.
    [[nodiscard]] TxnRequestHold AdmitWrite(const SessionState& session, std::string_view line, const std::string& id,
        std::span<const std::optional<std::string>> parameters, const std::string* tag) const;
    // The same for COMMIT, from the transaction's statements.
    [[nodiscard]] TxnRequestHold AdmitCommit(const SessionState& session, const SessionTransaction& txn) const;
    // Commits one write with its ID on a leased store.
    void CommitEdit(SessionState& session, ChunkStore& store, const std::string& table, const TxnRequestHold* once,
        bool publishes_message, TxnGroupEdit& edit);
    // Every write of a replication group. The user still needs the
    // right to each written table, and to read `source`, when the entry is staged.
    [[nodiscard]] std::optional<CommitGroupDecision> CommitReplicated(SessionState& session, ReplicationWrites& writes,
        std::vector<TxnGroupTable> tables, std::chrono::milliseconds remaining, const CommitRequestBinding* request,
        const std::string* source = nullptr) const;
    // The conflict a transaction past --txn-max-duration-ms ends with.
    [[nodiscard]] TransactionConflictError TxnDurationConflict() const;
    // Whether the transaction is --txn-max-duration-ms old.
    [[nodiscard]] bool TxnPastDuration(
        const SessionTransaction& txn, std::chrono::steady_clock::time_point now) const;
    // Whether it holds a snapshot and private copies that ending it releases;
    // read under the budget's mutex unless its statement is running.
    [[nodiscard]] static bool TxnHoldsBudget(const SessionTransaction& txn);
    // Marks the session's transaction, if any, as used by the statement
    // starting, after ending it when it holds a snapshot and is past
    // --txn-max-duration-ms; returns whether there was one.
    // TxnStatementDone clears the mark when the statement left it open.
    [[nodiscard]] bool TxnStatementStart(SessionState& session);
    void TxnStatementDone(SessionState& session, bool started) noexcept;
    struct TxnStatement {
        CommandEngine& engine;
        SessionState& session;
        bool started = false;
        ~TxnStatement() { engine.TxnStatementDone(session, started); }
    };
    // Ends every transaction past --txn-max-duration-ms that holds a snapshot
    // and that no statement is using, releasing its private copies and
    // snapshot; its next statement answers CONFLICT reason=duration.
    void EndExpiredTransactions();
    [[nodiscard]] std::chrono::milliseconds TxnRemaining(const SessionTransaction& txn) const;
    // With `range` the tables of this range alone.
    void CaptureTxnTables(SessionState& session, SessionTransaction& txn, std::optional<std::uint64_t> range = std::nullopt);
    [[nodiscard]] static SessionTxnTable& TxnTable(SessionTransaction& txn, const std::string& table);
    [[nodiscard]] Table::Lease LeaseTxnEntry(const SessionTransaction& txn, const SessionTxnTable& table);
    // A statement leases the original table and checks that it still owns
    // the snapshot captured at the first executable statement.
    [[nodiscard]] Table::Lease TxnLease(SessionState& session, const std::string& table);
    // TxnLease inside a transaction, which COMMIT checks; otherwise
    // AcquireNamedTable for a data write with WRITE, refused with DISK_FULL while
    // TableCatalog::RequireDiskRoom refuses the table.
    [[nodiscard]] Table::Lease WriteLease(SessionState& session, const std::string& table, std::string_view verb);
    void RequireTxnPointReadRoom(const SessionTransaction& txn, const SessionTxnTable& table, const ChunkCoord& coord) const;
    // Refuses a COPY or MOVE that would read past the transaction's limit,
    // before it adds a dependency. `target` is null if both tables are one.
    void RequireTxnReadRoom(const SessionTransaction& txn, const SessionTxnTable& source, std::span<const ChunkCoord> reads,
        const SessionTxnTable* target, std::span<const TxnChunkWrite> writes) const;
    // Adds chunks to the transaction's read set, or throws past its limit
    // leaving it as it was. Point batches arbitrate cancellation just before publication.
    void TxnRead(SessionTransaction& txn, SessionTxnTable& table, ChunkStore& store,
        std::span<const ChunkCoord> coords, bool decide = false);
    [[nodiscard]] std::optional<ChunkState> TxnBlockOverlay(SessionTxnTable& table, ChunkStore& store, ChunkCoord coord,
        TxnOverlayCharge& charge);
    [[nodiscard]] const ChunkState* TxnAreaOverlay(SessionTxnTable& table, ChunkStore& store, ChunkCoord coord,
        std::optional<ChunkState>& scratch, TxnOverlayCharge& charge);
    // With `explain`, the line of an EXPLAIN, reports the plan and reads nothing.
    [[nodiscard]] std::string GetBlocksByValue(SessionState& session, const cql::GetBlockValues& get,
        std::span<const std::optional<std::string>> parameters,
        const std::function<void(std::size_t)>* reserve_reply, std::optional<std::string_view> explain);
    // Read the private view without publishing a dependency.
    [[nodiscard]] BlockReadMetadata TxnGetBlock(const SessionTxnTable& table, ChunkStore& store, TxnBlockKey key);
    // GET BLOCK prepares its reply from the pending observation before the decision.
    void TxnEditBlock(SessionTransaction& txn, SessionTxnTable& table, ChunkStore& store, TxnBlockKey key, TxnBlockAction action,
        const std::vector<ColumnAssignment>* assignments = nullptr, bool count_read = false,
        const std::function<void(const BlockReadMetadata&)>& prepare_reply = {});
    // Throws as TxnWrite would for a change that leaves the chunk's private
    // copy at `after` bytes, before that change is built or the chunk read.
    void RequireTxnRoom(const SessionTransaction& txn, const SessionTxnTable& table,
        const ChunkCoord& coord, std::size_t after);
    void ReserveTxnGrowth(const SessionTxnTable& table, std::size_t growth);
    void StageTxnChunkBatch(SessionTransaction& txn, SessionTxnTable& table, ChunkStore& store, const ChunkCoord& coord,
        const std::function<void(ChunkState&)>& edit, std::optional<FeedMessage> message);
    // Applies `change` to the transaction's private copy of the chunk, made
    // from the snapshot when it has none. The copy is unchanged when
    // `change` or a limit throws.
    void TxnWrite(
        SessionTransaction& txn,
        SessionTxnTable& table,
        ChunkStore& store,
        const ChunkCoord& coord,
        const std::function<void(ChunkState&)>& change);
    // SET BLOCK (`set`) or DELETE BLOCK (`del`) with IF <expr>, values that
    // read the block (docs/design/EXPRESSIONS_DESIGN.md) or RETURNING: the
    // condition, values and returned row are made under the chunk's lock
    // with the write, or against the transaction's view. A RETURNING reply
    // is written through `continuation` when given, after the lock is
    // released; `reserve_reply`, when given, admits its capture first.
    [[nodiscard]] std::string BlockWriteWithExpressions(
        SessionState& session,
        const cql::SetBlock* set,
        const cql::DeleteBlock* del,
        std::span<const std::optional<std::string>> parameters,
        MetricsRegistry::CommandClass& command_class,
        std::unique_ptr<ReplyContinuation>* continuation = nullptr,
        const std::function<void(std::size_t)>* reserve_reply = nullptr,
        const TxnRequestHold* once = nullptr);
    // Writes of a member of a replication group, or null.
    [[nodiscard]] ReplicationWrites* ManagedWrites() const noexcept;
    // Leases on the two tables of a COPY, in one cohort, and the index of the
    // source's lease.
    [[nodiscard]] std::pair<std::vector<CatalogTxnLease>, std::size_t> LeaseCopyTables(
        SessionState& session, const cql::CopyArea& copy);
    // SET and DELETE over a selection, SET CHUNKS, or COPY and MOVE: one commit
    // outside a transaction, one staged change of the private copies inside it.
    [[nodiscard]] std::string GroupWrite(SessionState& session, const cql::WriteArea* area,
        const cql::SetChunks* batch, const cql::CopyArea* copy, std::span<const std::optional<std::string>> parameters,
        StatementLogInfo* info, std::unique_ptr<ReplyContinuation>* continuation,
        const std::function<void(std::size_t)>* reserve_reply);
};

#ifdef CHUNKDB_FAILPOINTS
// Override auth's monotonic clock on this thread until reset with nullptr.
void SetAuthClockForTests(const std::chrono::steady_clock::time_point* now) noexcept;
#endif

}  // namespace chunkdb
