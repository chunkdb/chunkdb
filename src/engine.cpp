#include "chunkdb/engine.hpp"
#include "audit_log.hpp"
#include "backup.hpp"
#include "catalog_feed.hpp"
#include "chunk_store_internal.hpp"
#include "durability_io.hpp"
#include "decimal.hpp"
#include "source_address.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "chunkdb/change_feed.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/server_defaults.hpp"
#include "cql.hpp"
#include "cql_lexer.hpp"
#include "range_route.hpp"
#include "feature_flags.hpp"
#include "store_manifest.hpp"
#include "scram.hpp"
#include "user_registry.hpp"
#include "statement_control.hpp"
#include "table_options_text.hpp"
#include "table_indexes.hpp"
#include "returning.hpp"
#include "replication_group.hpp"
#include "replication_indexes.hpp"
#include "replication_metrics.hpp"
#include "cluster_report.hpp"
#include "replication_peer_secret.hpp"
#include "replication_reads.hpp"
#include "replication_startup.hpp"
#include "replication_writes.hpp"
#include "txn_requests.hpp"

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#endif

namespace chunkdb {

namespace {
#ifdef CHUNKDB_FAILPOINTS
thread_local const std::chrono::steady_clock::time_point* auth_clock_for_tests = nullptr;
#endif

[[nodiscard]] std::chrono::steady_clock::time_point AuthNow() noexcept {
#ifdef CHUNKDB_FAILPOINTS
    if (auth_clock_for_tests != nullptr) return *auth_clock_for_tests;
#endif
    return std::chrono::steady_clock::now();
}

// Hard bound on distinct tracked auth-failure sources. When the table is
// full, the least-recently-updated entry is evicted so an address spray
// cannot grow memory without bound.
constexpr std::size_t kMaxTrackedAuthFailureSources = 4096;
// Hard bound on the user names whose failures one source tracks separately.
constexpr std::size_t kMaxTrackedAuthFailureNamesPerSource = 8;

std::string_view ErrorCodeOf(std::string_view response) {
    if (!response.starts_with("-ERR ")) return {};
    response.remove_prefix(5U);
    return response.substr(0U, response.find_first_of(" \r\n"));
}

// Read only the leading fields emitted by Protocol::Error.
std::string_view ErrorFieldOf(std::string_view response, std::string_view key) {
    if (!response.starts_with("-ERR ")) return {};
    response.remove_prefix(5U);
    const auto code_end = response.find(' ');
    if (code_end == std::string_view::npos) return {};
    response.remove_prefix(code_end + 1U);
    while (!response.empty()) {
        const auto end = response.find_first_of(" \r\n");
        const auto field = response.substr(0U, end);
        const auto equals = field.find('=');
        if (equals == std::string_view::npos) break;
        if (field.substr(0U, equals) == key) return field.substr(equals + 1U);
        if (end == std::string_view::npos || response[end] != ' ') break;
        response.remove_prefix(end + 1U);
    }
    return {};
}

// Whether a login of this name can succeed somewhere.
bool NamesALogin(std::string_view name) noexcept {
    return IsValidUserName(name) || name == cql::kPeerLogin || name == cql::kClusterLogin;
}

void CloseAtAuthFailureLimit(SessionState& session, std::string& response) {
    // Keep the original diagnosis and all other error fields on the last attempt.
    const auto reason = ErrorFieldOf(response, "reason");
    if (reason.empty()) {
        const auto code_end = response.find_first_of(" \r\n", 5U);
        response.insert(std::min(code_end, response.size()), " reason=auth_failure_limit");
    } else {
        response.replace(static_cast<std::size_t>(reason.data() - response.data()), reason.size(),
            "auth_failure_limit login_reason=" + std::string(reason));
    }
    session.close_after_reply = true;
}

std::string ExpectedHelloReply() {
    return Protocol::Error("PROTOCOL", "expected HELLO 3", {{"reason", "hello_required"}});
}

std::string PermissionDeniedReply(std::string_view message, std::string_view right, std::string_view table,
                                  std::string_view reason = "permission_denied") {
    return Protocol::Error("PERMISSION_DENIED", std::string(message) + "; ask an administrator to grant this right",
        {{"reason", reason}, {"right", right}, {"table", table}});
}

using cql::lexer::TakeRequestWord;

bool HasSupportedHelloVersion(std::string_view arguments) noexcept {
    // Check the protocol version before parsing the rest of the line, so
    // old clients get the protocol error even if their grammar differs.
    static_assert(kProtocolVersion == 3);
    return TakeRequestWord(arguments) == "3";
}

bool IsAuthArgument(std::string_view arguments) noexcept {
    while (!arguments.empty() && (arguments.back() == '\r' || arguments.back() == '\n'))
        arguments.remove_suffix(1);
    return TakeRequestWord(arguments) == "$1" && arguments.find_first_not_of(" \t") == std::string_view::npos;
}

// Case-insensitive match of a key/value key (TABLECREATE, TABLESET).
[[nodiscard]] bool KeyIs(std::string_view actual, std::string_view key) noexcept {
    return actual.size() == key.size() &&
           std::equal(actual.begin(), actual.end(), key.begin(), [](char lhs, char rhs) {
               return std::tolower(static_cast<unsigned char>(lhs)) ==
                      std::tolower(static_cast<unsigned char>(rhs));
           });
}

[[nodiscard]] bool IsGeometryKey(std::string_view key) noexcept {
    return KeyIs(key, "block_bits") ||
           KeyIs(key, "chunk_width_blocks") ||
           KeyIs(key, "chunk_height_blocks") ||
           KeyIs(key, "large_chunk_width_chunks") ||
           KeyIs(key, "large_chunk_height_chunks");
}


[[nodiscard]] std::size_t ParsePositiveSize(std::string_view key, std::string_view value) {
    const auto parsed = ParseDecimal<std::size_t>(value);
    if (!parsed || *parsed == 0U) {
        throw std::invalid_argument(
            std::string(key) + " must be a positive integer, got '" + std::string(value) + "'");
    }
    return *parsed;
}

class HelloOptionError : public std::invalid_argument {
  public:
    HelloOptionError(std::string option, std::string_view reason)
        : std::invalid_argument("invalid HELLO option value"), option_(std::move(option)), reason_(reason) {}
    [[nodiscard]] const std::string& option() const noexcept { return option_; }
    [[nodiscard]] std::string_view reason() const noexcept { return reason_; }
  private:
    std::string option_;
    std::string_view reason_;
};

SessionHelloOptions ParseHelloOptions(
    const cql::HelloRequest& request,
    std::span<const std::optional<std::string>> parameters,
    std::size_t max_text_bytes) {
    SessionHelloOptions result;
    for (const auto& option : request.options) {
        const auto invalid = [&]() -> void {
            throw HelloOptionError(option.name, "option_value");
        };
        if (option.name != "client_name" && option.name != "statement_timeout_ms" && option.name != "default_tag" &&
            option.name != "block_value_lookup" && option.name != "positions") {
            result.unknown_options.push_back(option.name);
            continue;
        }
        const auto* parameter = std::get_if<cql::Parameter>(&option.value);
        const std::optional<std::string>* frame = nullptr;
        if (parameter != nullptr) {
            if (parameter->index == 0U || parameter->index > parameters.size()) invalid();
            frame = &parameters[parameter->index - 1U];
            if (!frame->has_value()) invalid();
        }
        if (option.name == "block_value_lookup" || option.name == "positions") {
            auto& flag = option.name == "positions" ? result.positions : result.block_value_lookup;
            if (frame != nullptr) {
                if ((*frame)->size() != 1U || static_cast<unsigned char>((**frame)[0]) > 1U) invalid();
                flag = (**frame)[0] != 0;
            } else {
                const auto* enabled = std::get_if<bool>(&option.value);
                if (enabled == nullptr) invalid();
                flag = *enabled;
            }
            continue;
        }
        if (option.name == "statement_timeout_ms") {
            std::uint64_t value = 0;
            if (frame != nullptr) {
                if ((*frame)->size() != 8U) invalid();
                for (std::size_t i = 0; i < 8U; ++i)
                    value |= static_cast<std::uint64_t>(static_cast<unsigned char>((**frame)[i])) << (8U * i);
            } else {
                const auto* integer = std::get_if<cql::Integer>(&option.value);
                if (integer == nullptr || integer->negative) invalid();
                value = integer->magnitude;
            }
            if (value > kMaxStatementTimeoutMs) invalid();
            result.statement_timeout_ms = value;
            continue;
        }
        std::string value;
        if (frame != nullptr) value = **frame;
        else if (const auto* text = std::get_if<cql::Text>(&option.value)) value = text->value;
        else if (const auto* bytes = std::get_if<cql::Bytes>(&option.value); bytes && option.name == "default_tag")
            value.assign(bytes->value.begin(), bytes->value.end());
        else invalid();
        if (option.name == "client_name") {
            if (value.size() > max_text_bytes || !IsUtf8(std::span(
                    reinterpret_cast<const std::uint8_t*>(value.data()), value.size()))) invalid();
            result.client_name = std::move(value);
        } else {
            if (value.size() > kMaxWriteTagBytes) invalid();
            result.default_tag = std::move(value);
        }
    }
    return result;
}

}  // namespace

PermissionDeniedError::PermissionDeniedError(std::string_view right, std::string_view table)
    : PermissionDeniedError(right, table, table.empty() ? std::string(right)
        : std::string(right) + " on " + std::string(table)) {}

PermissionDeniedError::PermissionDeniedError(std::string_view right, std::string_view table, const std::string& message)
    : std::runtime_error(message), right_(right), table_(table) {}

std::uint64_t NewConnectionId() {
    static std::atomic<std::uint64_t> next{1U};
    auto value = next.load(std::memory_order_relaxed);
    for (;;) {
        if (value == 0U) throw std::overflow_error("connection ID counter exhausted");
        const auto following = value == std::numeric_limits<std::uint64_t>::max() ? 0U : value + 1U;
        if (next.compare_exchange_weak(value, following, std::memory_order_relaxed)) return value;
    }
}

void ApplyTableOption(TableOptionsUpdate* update, std::string_view key, std::string_view value) {
    if (KeyIs(key, "durability_mode")) {
        update->durability_mode = ParseDurabilityMode(value);
    } else if (KeyIs(key, "checkpoint_updates")) {
        update->checkpoint_update_interval = ParsePositiveSize(key, value);
    } else if (KeyIs(key, "checkpoint_wal_bytes")) {
        update->checkpoint_wal_bytes = ParsePositiveSize(key, value);
    } else if (KeyIs(key, "wal_group_commit_updates")) {
        update->wal_group_commit_updates = ParsePositiveSize(key, value);
    } else if (KeyIs(key, "checkpoint_compression")) {
        update->checkpoint_compression = ParseCheckpointCompression(value);
    } else if (KeyIs(key, "var_max_chunk_bytes")) {
        update->var_max_chunk_bytes = ParsePositiveSize(key, value);
    } else if (KeyIs(key, "feed_buffer_bytes")) {
        update->feed_buffer_bytes = ParsePositiveSize(key, value);
    } else if (KeyIs(key, "slot_max_bytes")) {
        update->slot_max_bytes = ParsePositiveSize(key, value);
    } else if (KeyIs(key, "expire_column")) {
        // Empty for none; the table's columns resolve the name.
        update->expire_column_name = std::string(value);
    } else if (KeyIs(key, "max_disk_bytes")) {
        // Zero removes the limit.
        update->max_disk_bytes = value == "0" ? 0U : ParsePositiveSize(key, value);
    } else if (IsGeometryKey(key)) {
        throw std::invalid_argument(
            std::string(key) + " is part of the geometry, which is fixed when a table is "
            "created");
    } else {
        throw std::invalid_argument("unknown table option '" + std::string(key) + "'");
    }
}

CommandEngine::CommandEngine(
    EngineConfig config,
    std::shared_ptr<TableCatalog> catalog,
    std::shared_ptr<MetricsRegistry> metrics)
    : config_(std::move(config)),
      catalog_(std::move(catalog)),
      metrics_(metrics != nullptr ? std::move(metrics) : std::make_shared<MetricsRegistry>()) {
    if (!catalog_) {
        throw std::invalid_argument("catalog must not be null");
    }
    if (config_.require_auth && config_.users == nullptr) {
        throw std::invalid_argument("logins with users need the users of the data directory");
    }
    if (config_.users && !config_.waiting) {
        if (!std::filesystem::equivalent(config_.users->data_dir(), catalog_->data_dir()))
            throw std::invalid_argument("users belong to another data directory");
        catalog_->AttachUsers(config_.users);
    }
    if (config_.max_auth_failures == 0) {
        throw std::invalid_argument("max_auth_failures must be > 0");
    }
    if (config_.txn_max_duration <= std::chrono::milliseconds::zero() || config_.txn_max_duration > kMaxTxnDuration)
        throw std::invalid_argument("txn_max_duration must be between 1 and " +
                                    std::to_string(kMaxTxnDuration.count()) + " ms");
    // The catalog revision is durable when the directory has catalog_revision
    // and this process changes it alone (docs/design/CATALOG_REVISION.md).
    const auto root = ReadDataDirManifest(catalog_->data_dir());
    // The catalog of a replication group is part of what its members agree
    // on, so no member settles it alone.
    const bool durable = root && (root->features.incompat & kFeatureCatalogRevision) != 0U &&
        catalog_->access_mode() == AccessMode::kReadWrite && !catalog_->replication_group();
    const auto mode = !durable ? CatalogClock::Mode::kMemory
        : catalog_->allow_multiple_processes() ? CatalogClock::Mode::kShared : CatalogClock::Mode::kDurable;
    catalog_feed_ = std::make_shared<CatalogFeed>(
        [this](const CatalogScope& scope) { return ReadCatalog(scope); }, catalog_->feed_buffer_bytes(),
        std::make_unique<CatalogClock>(catalog_->data_dir(), mode, [this] { return CatalogDigest(); }));
    if (const auto* group = catalog_->replication_group()) {
        // Definitions and users that another member decided reach the catalog
        // watches of this one too.
        group->writes->ObserveDefinitions(this, [feed = catalog_feed_](const ChangedDefinitions& changed, bool before) {
            if (before) feed->Begin();
            else feed->Refresh(CatalogScope{.tables = changed.tables, .all_tables = changed.all}, {});
        });
    }
}

CommandEngine::~CommandEngine() {
    if (const auto* group = catalog_->replication_group())
        group->writes->ObserveDefinitions(this, {});
}

// The longest SCRAM message HELLO and AUTH take as a parameter frame.
constexpr std::size_t kMaxScramMessageBytes = 1024;

// The parameter frames a HELLO may carry before authentication: enough for
// $1 of USER, every known option and eight unknown ones. A count that only
// the line length bounds would let an unauthenticated connection hold its
// worker for as many frame waits.
constexpr std::size_t kMaxHelloParameterFrames = 12;

// A login between HELLO 3 USER and AUTH.
struct PendingLogin {
    std::string user;
    // An unknown user runs against a decoy and always fails.
    bool known = false;
    // The user, incarnation and verifier generation HELLO found; AUTH takes
    // a connection ticket only while all are still current.
    std::optional<UserAuthenticationSnapshot> identity;
    // Whether the login is bound: AUTH succeeds only while the user still
    // has the verifier of `exchange` the proof matches and, for an unbound
    // login, still takes unbound logins.
    bool bound = false;
    scram::ServerExchange exchange;
    SessionHelloOptions options;
    // The user takes only bound logins and this one is not: it fails like a
    // wrong password, so the reply does not tell that the user exists.
    bool unbound_refused = false;
    // A member of the replication group, against the peer secret, or another group of
    // the cluster. It has no `identity`.
    bool peer = false;
    // Against the cluster secret.
    bool cluster = false;
    // It began on a server without the users of its group. Such a login fails with one
    // reply, whatever the name and the password are, and shows nothing of a limit.
    bool early = false;
    // See AuthFailureKey.
    std::string failure_key{};
};

// The data a bound login is checked against on this connection; empty for a
// login that is not bound. Throws std::invalid_argument for a binding the
// connection cannot give.
std::span<const std::uint8_t> ChannelBindingData(const ChannelBindings& bindings, const scram::ClientFirst& first) {
    switch (first.binding) {
        case scram::BindingFlag::kNone:
            return {};
        case scram::BindingFlag::kUnused:
            // RFC 5802 section 6: a client that can bind but was told the
            // server cannot has been downgraded.
            if (bindings.tls) {
                throw std::invalid_argument(
                    "this server binds logins to TLS connections: start the SCRAM client-first message with "
                    "p=tls-exporter,, or p=tls-server-end-point,,");
            }
            return {};
        case scram::BindingFlag::kBound:
            break;
    }
    if (!bindings.tls) {
        throw std::invalid_argument(
            "channel binding needs a TLS connection that ends at this server; over plain TCP, or behind a proxy "
            "that ends TLS, log in without it");
    }
    if (first.binding_type == scram::kTlsExporter) {
        if (bindings.tls_exporter.empty()) {
            throw std::invalid_argument(
                "tls-exporter channel binding needs TLS 1.3; use tls-server-end-point on this connection");
        }
        return bindings.tls_exporter;
    }
    if (first.binding_type == scram::kTlsServerEndPoint) {
        if (bindings.tls_server_end_point.empty()) {
            throw std::invalid_argument(
                "tls-server-end-point channel binding is not defined for the signature algorithm of this "
                "server's certificate; use tls-exporter over TLS 1.3");
        }
        return bindings.tls_server_end_point;
    }
    throw std::invalid_argument(
        "unknown channel binding type; this server takes tls-exporter and tls-server-end-point");
}

std::string CommandEngine::Execute(
    SessionState& session,
    std::string_view line,
    std::span<const std::optional<std::string>> parameters,
    std::unique_ptr<ReplyContinuation>* continuation,
    const std::function<void(std::size_t)>* reserve_reply,
    BackupStreamTransport* backup_stream) {
    return ExecutePlanned(session, line, parameters, continuation, reserve_reply, backup_stream, nullptr);
}

std::optional<std::string> CommandEngine::TryExecute(SessionState& session, std::string_view line,
    std::span<const std::optional<std::string>> parameters) {
    bool held_back = false;
    auto response = ExecutePlanned(session, line, parameters, nullptr, nullptr, nullptr, nullptr, &held_back);
    if (held_back) return std::nullopt;
    return response;
}

namespace {
// What keeps a leader and its members in contact. It uses only the election and
// the index builds of this member, which have their own locks.
bool PeerContact(const SessionState& session, std::string_view line) {
    if (!session.replication_peer) return false;
    const auto verb = TakeRequestWord(line);
    if (Protocol::CommandEquals(verb, "PING")) return true;
    if (!Protocol::CommandEquals(verb, "REPLICATION")) return false;
    const auto request = TakeRequestWord(line);
    return Protocol::CommandEquals(request, "APPEND") || Protocol::CommandEquals(request, "VOTE") ||
        Protocol::CommandEquals(request, "PREPARE");
}

// What needs nothing of the directory: before a login that needs a user, HELLO
// 3 alone, as a health check sends it, and after the login the control of
// connections. Someone has to be able to stop the statement that an
// installation waits for.
bool NeedsNoDirectory(const SessionState& session, bool require_auth, std::string_view line) {
    const auto verb = TakeRequestWord(line);
    if (!session.greeted)
        return require_auth && Protocol::CommandEquals(verb, "HELLO") && TakeRequestWord(line) == "3" &&
            TakeRequestWord(line).empty();
    if (session.transaction) return false;
    return Protocol::CommandEquals(verb, "CANCEL") || Protocol::CommandEquals(verb, "KILL") ||
        (Protocol::CommandEquals(verb, "SHOW") && Protocol::CommandEquals(TakeRequestWord(line), "CONNECTIONS"));
}

// Waits as long as its statement and its server run.
std::shared_lock<BackupMaintenanceGate> WaitForPublication(BackupMaintenanceGate& gate, const SessionState& session) {
    std::stop_source ended;
    const auto end = [&] { ended.request_stop(); };
    const std::stop_callback shutdown(session.backup_cancelled, end);
    const std::stop_callback statement(StatementStopToken(), end);
    if (!gate.lock_shared(ended.get_token())) {
        CheckStatementCancellation();
        throw StatementStoppedError(StatementStopReason::kKilled);
    }
    return std::shared_lock(gate, std::adopt_lock);
}
}  // namespace

namespace {
bool BeginsWithAfter(std::string_view line) noexcept {
    // Nearly every line ends at its first letter.
    if (line.empty() || (line.front() != 'A' && line.front() != 'a' && line.front() != ' ' && line.front() != '\t'))
        return false;
    return Protocol::CommandEquals(TakeRequestWord(line), "AFTER");
}

// Reads AFTER and checks what follows it. The reply that refuses the line, or
// nothing.
std::string RefuseAfter(const SessionState& session, std::string_view line, ReadPrefix& prefix) {
    try {
        prefix = TakeReadPrefix(line);
    } catch (const cql::ParseError& error) {
        return Protocol::Error("SYNTAX", error.what());
    } catch (const TableArgumentError& error) {
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", error.reason()}});
    }
    auto words = line.substr(prefix.bytes);
    const auto verb = TakeRequestWord(words);
    if (verb.empty()) return Protocol::Error("SYNTAX", "a statement follows AFTER on the same line");
    const bool control = Protocol::CommandEquals(verb, "SHOW") &&
        Protocol::CommandEquals(TakeRequestWord(words), "CONNECTIONS");
    if (control || Protocol::CommandEquals(verb, "HELLO") || Protocol::CommandEquals(verb, "AUTH") ||
        Protocol::CommandEquals(verb, "CANCEL") || Protocol::CommandEquals(verb, "KILL") ||
        Protocol::CommandEquals(verb, "AFTER"))
        return Protocol::Error("SYNTAX", "AFTER does not go before HELLO, AUTH, SHOW CONNECTIONS, CANCEL, KILL or AFTER");
    if (session.transaction != nullptr)
        return Protocol::Error("INVALID_ARGUMENT", "a transaction reads its own snapshot; put AFTER before BEGIN",
            {{"reason", "position_in_transaction"}});
    return {};
}
}  // namespace

std::optional<std::string> CommandEngine::AdmitRead(std::shared_ptr<ReadTicket>& ticket,
    const ReadRequirement& requirement, std::function<void()> notify) {
    const auto started = std::chrono::steady_clock::now();
    const auto refuse = [&](const std::exception& error) {
        ticket.reset();
        auto reply = ErrorReply(error);
        ObserveReply(MetricsRegistry::CommandClass::kOther, started, reply);
        return reply;
    };
    try {
        CheckStatementCancellation();
        const auto* group = catalog_->replication_group();
        // The first copy can take far longer than any wait. PING gets this too:
        // there is nothing here that a position could speak of.
        if (config_.waiting || (group != nullptr && group->joining.load(std::memory_order_relaxed)))
            throw TableArgumentError("replication_fenced",
                "this server has no copy of the directory of its replication group yet; use another member");
        if (requirement.position && (group == nullptr || group->membership.group != requirement.position->group))
            throw TableArgumentError("position_group", "the position belongs to another replication group than this server");
        if (group == nullptr) {
            // The only copy of its tables, unless another process writes them.
            if (catalog_->access_mode() == AccessMode::kReadOnly)
                throw std::invalid_argument("AFTER LATEST is not available: the server opened its data directory read-only");
            return std::nullopt;
        }
        if (!ticket) ticket = group->writes->StartRead(requirement, std::move(notify));
        if (!ticket->done() && std::chrono::steady_clock::now() < ticket->deadline()) return std::nullopt;
        group->writes->FinishRead(*ticket);
        ticket.reset();
        return std::nullopt;
    } catch (const StatementStoppedError& error) {
        return refuse(error);
    } catch (const ReadRefused& error) {
        return refuse(error);
    } catch (const std::invalid_argument& error) {
        return refuse(error);
    }
}

std::string CommandEngine::ExecuteAfter(
    SessionState& session,
    std::string_view line,
    std::span<const std::optional<std::string>> parameters,
    std::unique_ptr<ReplyContinuation>* continuation,
    const std::function<void(std::size_t)>* reserve_reply,
    BackupStreamTransport* backup_stream) {
    ReadPrefix prefix;
    if (auto refused = RefuseAfter(session, line, prefix); !refused.empty())
        return RejectPayload(session, line, std::move(refused));
    const auto statement = line.substr(prefix.bytes);
    if (!std::exchange(session.request_admitted, false))
        if (auto refused = AdmitUserStatement(session, statement)) return std::move(*refused);
    std::shared_ptr<ReadTicket> ticket;
    auto refused = AdmitRead(ticket, prefix.requirement, {});
    while (!refused && ticket) {
        ticket->Await(StatementStopToken());
        refused = AdmitRead(ticket, prefix.requirement, {});
    }
    if (refused) return std::move(*refused);
    session.request_admitted = true;
    return ExecutePlanned(session, statement, parameters, continuation, reserve_reply, backup_stream, nullptr);
}

namespace {
// A prepared text and then another reply.
class PrefixedReply final : public ReplyContinuation {
  public:
    PrefixedReply(std::string prefix, std::unique_ptr<ReplyContinuation> reply)
        : prefix_(std::move(prefix)), reply_(std::move(reply)) {}
    std::string Next(std::size_t max_bytes) override {
        auto out = prefix_.substr(sent_, max_bytes);
        sent_ += out.size();
        if (out.size() < max_bytes) out += reply_->Next(max_bytes - out.size());
        return out;
    }
    [[nodiscard]] bool done() const noexcept override { return sent_ == prefix_.size() && reply_->done(); }
    [[nodiscard]] std::size_t encoded_size() const noexcept override { return prefix_.size() + reply_->encoded_size(); }

  private:
    const std::string prefix_;
    std::size_t sent_ = 0U;
    const std::unique_ptr<ReplyContinuation> reply_;
};
}  // namespace

void CommandEngine::AddPosition(const SessionState& session, std::string& response,
    std::unique_ptr<ReplyContinuation>* continuation) const {
    const auto* group = catalog_->replication_group();
    const bool continued = continuation != nullptr && *continuation != nullptr;
    // The pushes of a watch have positions of their own.
    if ((response.empty() && !continued) || session.Watching() || group == nullptr) return;
    const auto reached = group->writes->Reached();
    std::string attribute = "|2\r\n";
    Protocol::AppendBulk(attribute, "position");
    Protocol::AppendBulk(attribute, FormatReadPosition({group->membership.group, reached}));
    Protocol::AppendBulk(attribute, "position_index");
    Protocol::AppendInteger(attribute, reached.index);
    if (response.empty()) *continuation = std::make_unique<PrefixedReply>(std::move(attribute), std::move(*continuation));
    else response.insert(0U, attribute);
}

bool CommandEngine::PeerConnection(const SessionState& session) noexcept {
    return session.peer_login || session.replication_peer != nullptr;
}

std::string CommandEngine::ExecutePlanned(
    SessionState& session,
    std::string_view line,
    std::span<const std::optional<std::string>> parameters,
    std::unique_ptr<ReplyContinuation>* continuation,
    const std::function<void(std::size_t)>* reserve_reply,
    BackupStreamTransport* backup_stream,
    const cql::Parsed* planned,
    bool* held_back) {
    if (continuation) continuation->reset();
    // Before the gate below: an installation can bring what the statement
    // waits for, and it waits for every holder.
    if (BeginsWithAfter(line) && session.greeted && !PeerConnection(session) && !ClusterConnection(session)) [[unlikely]]
        return ExecuteAfter(session, line, parameters, continuation, reserve_reply, backup_stream);
    std::shared_lock<BackupMaintenanceGate> publication;
    // An install that waits for a long statement holds new ones back. Behind
    // it, this member would hear no heartbeat and depose a healthy leader.
    // A health check would take it for dead.
    if (const auto* group = catalog_->replication_group(); group && !PeerContact(session, line)) {
        publication = std::shared_lock(group->publication, std::try_to_lock);
        if (!publication && !NeedsNoDirectory(session, config_.require_auth, line)) {
            if (held_back) {
                *held_back = true;
                return {};
            }
            try {
                publication = WaitForPublication(group->publication, session);
            } catch (const std::exception& error) {
                return ErrorReply(error);
            }
        }
        // Without the gate an installation runs, and only it knows its state.
        if (publication && group->recovery_required)
            return Protocol::Error("INVALID_ARGUMENT", "restart required after incomplete replication publication",
                {{"reason", "replication_fenced"}});
    }
    if (!std::exchange(session.request_admitted, false))
        if (auto refused = AdmitUserStatement(session, line)) return std::move(*refused);
    auto arguments = line;
    const auto command_name = TakeRequestWord(arguments);
    const auto started = std::chrono::steady_clock::now();
    const bool hello = Protocol::CommandEquals(command_name, "HELLO");
    // Before parsing: every line of a connection that lost its user, HELLO
    // or one that would not parse too, gets the same reply and closes it.
    if (std::string lost = AnswerLostUser(session, line, started); !lost.empty()) return lost;
    if (hello || (!session.greeted && Protocol::CommandEquals(command_name, "AUTH"))) {
        // The user a login names, for the audit log: from HELLO 3 USER, or
        // the pending login AUTH finishes.
        std::string audit_user;
        // The flags of the login AUTH finishes, which AUTH sets from the
        // user as it is then; a HELLO leaves them unset.
        AuthAudit auth_audit;
        const bool was_greeted = session.greeted;
        if (config_.audit != nullptr && !hello && session.pending_login != nullptr)
            audit_user = session.pending_login->user;
        std::string response;
        bool count_failure = true;
        try {
            response = hello ? HandleHello(session, line, parameters, config_.audit ? &audit_user : nullptr)
                             : HandleAuth(session, arguments, parameters, auth_audit);
        } catch (const cql::DuplicateHelloOptionError& e) {
            response = ErrorReply(e);
            session.pending_login.reset();
            count_failure = false;
        } catch (const HelloOptionError& e) {
            response = ErrorReply(e);
            session.pending_login.reset();
            count_failure = false;
        } catch (const cql::ParseError& e) {
            response = Protocol::Error("SYNTAX", e.what());
            session.pending_login.reset();
        } catch (const std::exception& e) {
            response = ErrorReply(e);
            session.pending_login.reset();
        }
        if (config_.audit != nullptr && !was_greeted) {
            const bool succeeded = session.greeted;
            // A +SCRAM reply only continues the login.
            if (succeeded || (!response.empty() && response[0] == '-')) {
                AuditLogin(session, succeeded ? std::string_view(session.user) : std::string_view(audit_user),
                           auth_audit.known_user, auth_audit.unbound_refused, succeeded, response, auth_audit.limited);
            }
        }
        // Login/grammar failures count toward max_auth_failures (AUTH_FAILED
        // counts itself). Known option validation is not an auth failure;
        // the transport handshake deadline still bounds ungreeted peers.
        if (count_failure && !session.greeted && !session.close_after_reply) {
            const auto code = ErrorCodeOf(response);
            if (!code.empty() && code != "AUTH_FAILED" && code != "RATE_LIMITED" &&
                ++session.failed_auth_attempts >= config_.max_auth_failures) {
                CloseAtAuthFailureLimit(session, response);
            }
        }
        ObserveReply(MetricsRegistry::CommandClass::kAuth, started, response);
        return response;
    }
    if (!session.greeted) {
        // A client of another protocol learns at once what this server speaks
        // instead of misreading a later reply.
        session.close_after_reply = true;
        std::string response = ExpectedHelloReply();
        ObserveReply(MetricsRegistry::CommandClass::kOther, started, response);
        return response;
    }
    auto command_class = MetricsRegistry::CommandClass::kOther;
    ScopedWriteUser write_user(config_.require_auth ? std::string_view(session.user) : std::string_view{});
    // Neither log costs anything while both are off.
    const bool logged = config_.audit != nullptr || config_.slow_statement_ms != 0U;
    StatementLogInfo info;
    std::string response;
    {
        // The session's transaction belongs to this statement until it ends.
        // A continuation owns copies of what it sends, never the snapshot.
        TxnStatement txn_statement{*this, session, TxnStatementStart(session)};
        response = ExecuteStatement(session, line, parameters, command_class, logged ? &info : nullptr,
            continuation, reserve_reply, backup_stream, planned, /*payload_rejection=*/nullptr, &publication);
    }
    if (response.empty() && backup_stream && backup_stream->DeferCompletion(started, std::move(info))) return response;
    ObserveReply(command_class, started, response, std::exchange(session.refused_write, std::string_view{}));
    if (logged && info.verb != nullptr) {
        LogStatement(session, info, started, response);
    }
    if (session.hello_options.positions.value_or(false)) [[unlikely]]
        AddPosition(session, response, continuation);
    return response;
}

void CommandEngine::ReportBackupFailure(const std::exception& error) {
    if (const auto* io = dynamic_cast<const std::system_error*>(&error);
        io != nullptr && io->code() == std::errc::no_space_on_device)
        LogMessage(LogLevel::kError, LogComponent::kStore, "backup ran out of space", {{"error", io->what()}});
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(CommandEngineTestHook::Point::kAfterBackupAborted, {});
}

std::string CommandEngine::FinishBackupStream(SessionState& session, const StatementLogInfo& info,
    std::chrono::steady_clock::time_point started, const std::exception_ptr& failure) {
    std::string response;
    if (failure) {
        try {
            try { std::rethrow_exception(failure); }
            catch (const std::exception& error) {
                ReportBackupFailure(error);
                CheckStatementCancellation();
                throw;
            }
        } catch (const std::exception& error) { response = ErrorReply(error); }
    }
    ObserveReply(MetricsRegistry::CommandClass::kAdmin, started, response,
        std::exchange(session.refused_write, std::string_view{}));
    if (info.verb) LogStatement(session, info, started, response);
    return response;
}

std::string CommandEngine::RejectPayload(SessionState& session, std::string_view line, std::string response) {
    if (!std::exchange(session.request_admitted, false))
        if (auto refused = AdmitUserStatement(session, line)) return std::move(*refused);
    const auto started = std::chrono::steady_clock::now();
    // Whatever the planned rejection, a connection that lost its user gets
    // the same reply as from Execute.
    if (std::string lost = AnswerLostUser(session, line, started); !lost.empty()) return lost;
    if (session.transaction != nullptr) {
        TxnStatement transaction{*this, session, TxnStatementStart(session)};
        auto command_class = MetricsRegistry::CommandClass::kOther;
        response = ExecuteStatement(session, line, {}, command_class, nullptr, nullptr, nullptr, nullptr, nullptr, &response);
    }
    auto arguments = line;
    const auto name = TakeRequestWord(arguments);
    const bool auth = Protocol::CommandEquals(name, "HELLO") ||
        (!session.greeted && Protocol::CommandEquals(name, "AUTH"));
    if (!session.greeted) {
        if (auth) AuditRejectedLogin(session, line, response);
        session.pending_login.reset();
        const auto code = ErrorCodeOf(response);
        if (code == "PROTOCOL") session.close_after_reply = true;
        const auto reason = code == "INVALID_ARGUMENT" ? ErrorFieldOf(response, "reason") : std::string_view{};
        const bool option_error = reason == "option_value" || reason == "duplicate_option";
        if (auth && !option_error && !session.close_after_reply &&
            ++session.failed_auth_attempts >= config_.max_auth_failures)
            CloseAtAuthFailureLimit(session, response);
    }
    ObserveReply(auth ? MetricsRegistry::CommandClass::kAuth : MetricsRegistry::CommandClass::kOther, started, response);
    return response;
}

void CommandEngine::AuditRejectedLogin(
    const SessionState& session, std::string_view line, const std::string& response) const {
    if (config_.audit == nullptr || session.greeted) return;
    auto arguments = line;
    const auto command = TakeRequestWord(arguments);
    if (Protocol::CommandEquals(command, "HELLO")) {
        std::string user;
        if (HasSupportedHelloVersion(arguments)) {
            try {
                (void)cql::ParseHello(line, &user);
            } catch (const cql::ParseError&) {
                // Keep the complete USER field if the parser reached it.
            } catch (const cql::DuplicateHelloOptionError&) {
                // The USER field precedes the options.
            }
        }
        AuditLogin(session, user, false, false, false, response);
    } else if (Protocol::CommandEquals(command, "AUTH")) {
        const auto* pending = session.pending_login.get();
        AuditLogin(session, pending ? std::string_view(pending->user) : std::string_view{},
            pending && pending->known, pending && pending->unbound_refused, false, response);
    }
}

std::string CommandEngine::LostWatchReply(bool user_dropped, const std::string& table) {
    if (user_dropped) return ErrorReply(UserDroppedError());
    return Protocol::Error("NO_TABLE", "table '" + table + "' does not exist; use SHOW TABLES to list accessible tables",
        {{"reason", "watch_access_lost"}});
}

std::string CommandEngine::LostCatalogWatchReply(bool user_dropped, std::string_view missing_right) {
    if (user_dropped) return ErrorReply(UserDroppedError());
    return PermissionDeniedReply("MONITOR or ADMIN on *, and MANAGES USERS for a watch that shows users",
        missing_right, missing_right == "MANAGES USERS" ? "" : "*", "watch_access_lost");
}

std::string CommandEngine::LostReplicationWatchReply(bool user_dropped) {
    if (user_dropped) return ErrorReply(UserDroppedError());
    return PermissionDeniedReply("REPLICATION on *", "REPLICATION", "*", "watch_access_lost");
}

std::string CommandEngine::LostUserReply(SessionState& session) const {
    if (!config_.require_auth || !session.greeted || session.peer_login || session.cluster_login) return {};
    // One atomic load while the users are unchanged; after a change, the
    // published view, never the registry lock a change holds while it syncs.
    const std::uint64_t generation = config_.users->Generation();
    if (session.user_present_generation == generation) return {};
    const auto rights = config_.users->Rights();
    const auto found = rights->users.find(session.user);
    if (found != rights->users.end() && found->second.incarnation == session.user_incarnation) {
        session.user_present_generation = generation;
        return {};
    }
    session.close_after_reply = true;
    return ErrorReply(UserDroppedError());
}

std::string CommandEngine::AnswerLostUser(
    SessionState& session, std::string_view line, std::chrono::steady_clock::time_point started) {
    std::string lost = LostUserReply(session);
    if (lost.empty()) return lost;
    ObserveReply(MetricsRegistry::CommandClass::kAuth, started, lost);
    // Logged as other refused statements are; a line that does not parse is not.
    if (config_.audit != nullptr || config_.slow_statement_ms != 0U) {
        StatementLogInfo info;
        DescribeLine(line, info);
        if (info.verb != nullptr) LogStatement(session, info, started, lost);
    }
    return lost;
}

void CommandEngine::LogStatement(
    const SessionState& session,
    const StatementLogInfo& info,
    std::chrono::steady_clock::time_point started,
    const std::string& response) const {
    const bool ok = response.empty() || response[0] != '-';
    if (config_.audit != nullptr && info.audit_event != nullptr) {
        const AuditLog::Event event{
            .event = info.audit_event,
            .connection = session.connection_id,
            .user = session.user,
            .peer = session.remote_address,
            .ok = ok,
            .error_code = ok ? std::string_view{} : ErrorCodeOf(response),
            .table = info.table,
            .target_user = info.target_user,
            .slot = info.slot,
            .migration = info.migration,
            .change = info.change != nullptr ? std::string_view{info.change} : std::string_view{},
            .target_connection = info.target_connection,
        };
        if (session.defer_audit) config_.audit->Enqueue(event);
        else config_.audit->Write(event);
    }
    if (config_.slow_statement_ms != 0U) {
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
        if (static_cast<std::uint64_t>(elapsed.count()) >= config_.slow_statement_ms) {
            LogMessage(LogLevel::kWarn, LogComponent::kServer, "slow statement", {
                {"statement", info.verb},
                {"table", info.table},
                {"user", session.user},
                {"peer", session.remote_address},
                {"duration_ms", std::to_string(elapsed.count())},
                {"chunks", info.chunks ? std::to_string(*info.chunks) : std::string("unknown")},
                {"ok", ok ? "true" : "false"},
            });
        }
    }
}

void CommandEngine::AuditLogin(
    const SessionState& session,
    std::string_view user,
    bool known_user,
    bool unbound_refused,
    bool succeeded,
    const std::string& response,
    bool limited) const {
    std::string_view reason;
    const auto code = succeeded ? std::string_view{} : ErrorCodeOf(response);
    if (!succeeded) {
        const auto reply_reason = ErrorFieldOf(response, "reason");
        const auto login_reason = reply_reason == "auth_failure_limit" ? ErrorFieldOf(response, "login_reason") : reply_reason;
        if (login_reason == "auth_ban" || limited) {
            reason = "banned";
        } else if (login_reason == "channel_binding") {
            reason = "channel_binding";
        } else if (login_reason == "stale_login") {
            reason = "stale_login";
        } else if (login_reason == "max_connections") {
            reason = "max_connections";
        } else if (code == "AUTH_FAILED") {
            reason = !known_user ? "unknown_user" : unbound_refused ? "channel_binding_required" : "wrong_password";
        } else if (code == "AUTH_REQUIRED") {
            reason = "no_user";
        } else {
            reason = "invalid_login";
        }
        // The name a failed login gives is the client's input: only a name a
        // login could have is written, so the log stays bounded and readable.
        if (!user.empty() && !NamesALogin(user)) {
            user = {};
            if (reason != "banned") reason = "invalid_user_name";
        }
    }
    const AuditLog::Event event{
        .event = "login",
        .connection = session.connection_id,
        .user = user,
        .peer = session.remote_address,
        .ok = succeeded,
        .error_code = code,
        .reason = reason,
    };
    if (session.defer_audit) config_.audit->Enqueue(event);
    else config_.audit->Write(event);
}

void CommandEngine::ObserveReply(
    MetricsRegistry::CommandClass command_class,
    std::chrono::steady_clock::time_point started,
    const std::string& response,
    std::string_view refusal) {
    const auto elapsed = std::chrono::steady_clock::now() - started;

    const bool ok = refusal.empty() && (response.empty() || response[0] != '-');
    metrics_->ObserveCommand(
        command_class,
        std::chrono::duration<double>(elapsed).count(),
        ok);
    if (!ok) {
        const auto code = refusal.empty() ? ErrorCodeOf(response) : refusal;
        metrics_->CountError(MetricsRegistry::ClassifyErrorCode(code));
        if (code == "AUTH_FAILED") {
            metrics_->IncAuthFailure();
        }
    }
}

#ifdef CHUNKDB_FAILPOINTS
void SetAuthClockForTests(const std::chrono::steady_clock::time_point* now) noexcept {
    auth_clock_for_tests = now;
}
#endif

bool CommandEngine::WithoutGroupUsers() const noexcept {
    if (config_.waiting) return true;
    const auto* const group = catalog_->replication_group();
    return group != nullptr && group->joining.load();
}

std::string CommandEngine::AuthFailureKey(
    const SessionState& session, std::string_view user, bool known, bool early) const {
    if (session.remote_address.empty() || config_.max_auth_failures_per_ip == 0) return {};
    auto key = SourceAddressKey(session.remote_address);
    // No address has a space, and no user has this name of a member.
    if (early) key.append(" ").append(user == cql::kPeerLogin || user == cql::kClusterLogin ? user : known ? "users" : "others");
    return key;
}

std::optional<std::chrono::steady_clock::time_point> CommandEngine::AuthBan(const std::string& failure_key) {
    if (failure_key.empty()) return std::nullopt;
    const auto now = AuthNow();
    std::lock_guard lock(auth_failures_mutex_);
    const auto it = auth_failures_by_ip_.find(failure_key);
    if (it == auth_failures_by_ip_.end() || it->second.banned_until <= now) return std::nullopt;
    return it->second.banned_until;
}

std::string CommandEngine::AuthBanReply(SessionState& session, const std::string& failure_key) {
    const auto until = AuthBan(failure_key);
    if (!until) return {};
    session.close_after_reply = true;
    if (config_.auth_failure_delay_ms > 0) {
        session.reply_not_before = AuthNow() +
            std::chrono::milliseconds(config_.auth_failure_delay_ms);
    }
    const auto remaining = std::max<std::int64_t>(0, std::chrono::ceil<std::chrono::milliseconds>(
        *until - std::max(AuthNow(), session.reply_not_before)).count());
    return Protocol::Error("RATE_LIMITED", "temporary auth ban", {
        {"reason", "auth_ban"}, {"retry_after_ms", std::to_string(remaining)}});
}

void CommandEngine::RecordAuthSuccess(SessionState& session, std::string_view user, const std::string& failure_key) {
    session.authenticated = true;
    session.failed_auth_attempts = 0;
    if (!failure_key.empty()) {
        // Only the failures of the name that logged in are cleared: a login
        // under one account does not reset guesses for another from the same
        // source, and an active ban stays.
        std::lock_guard lock(auth_failures_mutex_);
        const auto it = auth_failures_by_ip_.find(failure_key);
        if (it == auth_failures_by_ip_.end()) return;
        auto& by_user = it->second.failures_by_user;
        const auto own = std::find_if(by_user.begin(), by_user.end(), [&](const auto& entry) { return entry.first == user; });
        if (own == by_user.end()) return;
        it->second.failures -= own->second;
        by_user.erase(own);
        if (it->second.failures == 0 && it->second.banned_until <= AuthNow())
            auth_failures_by_ip_.erase(it);
    }
}

std::string CommandEngine::RecordAuthFailure(SessionState& session, const PendingLogin& login, bool channel_mismatch) {
    const std::string_view user = login.user;
    const auto& failure_key = login.failure_key;
    const bool track_remote_ip = !failure_key.empty();
    // The reply hides the limit of such a login, so its time does too, and a client that
    // goes on during a ban does not make it longer.
    const bool hidden = login.early && !login.peer;
    const auto now = AuthNow();
    std::chrono::milliseconds auth_failure_delay{0};
    const bool at_failure_limit = ++session.failed_auth_attempts >= config_.max_auth_failures;
    if (track_remote_ip) {
        std::lock_guard lock(auth_failures_mutex_);
        auto it = auth_failures_by_ip_.find(failure_key);
        if (it == auth_failures_by_ip_.end()) {
            if (auth_failures_by_ip_.size() >= kMaxTrackedAuthFailureSources) {
                // Evict the least-recently-updated entry so the table stays
                // hard-bounded under an address spray — but never evict an
                // entry with an active ban, or an attacker could lift their
                // own ban by spraying fresh sources until the aged banned
                // entry is chosen. Only fall back to a banned victim if every
                // tracked entry is currently banned.
                auto victim = auth_failures_by_ip_.end();
                auto oldest_banned = auth_failures_by_ip_.end();
                for (auto candidate = auth_failures_by_ip_.begin();
                     candidate != auth_failures_by_ip_.end();
                     ++candidate) {
                    const bool banned = candidate->second.banned_until > now;
                    if (banned) {
                        if (oldest_banned == auth_failures_by_ip_.end() ||
                            candidate->second.last_update <
                                oldest_banned->second.last_update) {
                            oldest_banned = candidate;
                        }
                        continue;
                    }
                    if (victim == auth_failures_by_ip_.end() ||
                        candidate->second.last_update < victim->second.last_update) {
                        victim = candidate;
                    }
                }
                if (victim == auth_failures_by_ip_.end()) {
                    victim = oldest_banned;
                }
                auth_failures_by_ip_.erase(victim);
            }
            it = auth_failures_by_ip_.try_emplace(failure_key).first;
        }
        auto& ip_state = it->second;
        // An ended ban starts a new period: the address again has the
        // configured number of failures before it is banned again.
        if (ip_state.banned_until != std::chrono::steady_clock::time_point{} && ip_state.banned_until <= now) {
            ip_state.failures = 0;
            ip_state.failures_by_user.clear();
            ip_state.banned_until = {};
        }
        const bool counts = !hidden || ip_state.banned_until <= now;
        ip_state.last_update = now;
        if (counts) ++ip_state.failures;
        // A name that cannot log in, or one past the per-source bound, is
        // counted but never cleared by a login.
        if (counts && NamesALogin(user)) {
            auto& by_user = ip_state.failures_by_user;
            const auto own = std::find_if(by_user.begin(), by_user.end(), [&](const auto& entry) { return entry.first == user; });
            if (own != by_user.end()) ++own->second;
            else if (by_user.size() < kMaxTrackedAuthFailureNamesPerSource) by_user.emplace_back(std::string(user), 1U);
        }
        if (counts && ip_state.failures >= config_.max_auth_failures_per_ip) {
            if (config_.auth_failure_ban_ms > 0) {
                ip_state.banned_until = now + std::chrono::milliseconds(config_.auth_failure_ban_ms);
            }
            if (config_.auth_failure_delay_ms > 0 && !hidden) {
                auth_failure_delay = std::chrono::milliseconds(config_.auth_failure_delay_ms);
            }
        }
    }
    if (auth_failure_delay.count() > 0) {
        session.reply_not_before = AuthNow() + auth_failure_delay;
    }
    auto response = channel_mismatch
        ? Protocol::Error(
            "AUTH_FAILED",
            "the login is bound to another TLS connection than the one this server sees: something between the "
            "client and the server ends TLS",
            {{"reason", "channel_binding"}})
        : login.cluster
        ? Protocol::Error("AUTH_FAILED", "this server does not accept the cluster secret; compare the files that "
            "--cluster-secret-file names on both servers")
        : login.peer
        ? Protocol::Error("AUTH_FAILED", "this server does not accept the peer secret; compare the files that "
            "--replication-peer-secret-file names on both servers")
        : login.early
        ? Protocol::Error("AUTH_FAILED", "this server has no users of the group yet; use another member",
            {{"reason", "no_group_users"}})
        : Protocol::Error("AUTH_FAILED", "invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password");
    if (at_failure_limit) CloseAtAuthFailureLimit(session, response);
    return response;
}

CommandEngine::PayloadRequest CommandEngine::PlanPayload(
    SessionState& session,
    std::string_view line) const {
    return PlanPayloadWithSyntaxCache(session, line, {});
}

CommandEngine::PayloadRequest CommandEngine::PlanPayloadWithSyntaxCache(
    SessionState& session,
    std::string_view line,
    const std::shared_ptr<ServerByteBudget>& block_syntax_budget) const {
    auto arguments = line;
    const auto name = TakeRequestWord(arguments);
    if (Protocol::CommandEquals(name, "HELLO") && cql::MayHaveParameters(line)) {
        const auto count = cql::CountParameterTokens(line);
        if (session.greeted || !HasSupportedHelloVersion(arguments))
            return PayloadRequest{.plan = PayloadPlan::kDiscard, .reject_response = session.greeted
                ? Protocol::Error("PROTOCOL", "HELLO was already sent on this connection") : ExpectedHelloReply(),
                .frame_count = session.greeted ? count : 0U};
        if (count > kMaxHelloParameterFrames)
            // Closed after the error, without reading the frames.
            return PayloadRequest{.plan = PayloadPlan::kDiscard, .reject_response = Protocol::Error("PROTOCOL",
                "HELLO takes at most " + std::to_string(kMaxHelloParameterFrames) + " parameters",
                {{"reason", "hello_parameter_limit"}}), .frame_count = 0U};
        try {
            const auto hello = cql::ParseHello(line);
            PayloadRequest request{.plan = PayloadPlan::kParameters};
            request.parameter_limits.resize(hello.parameters, std::numeric_limits<std::size_t>::max());
            request.opaque_parameters.resize(hello.parameters, true);
            request.parameter_rejections.resize(hello.parameters);
            if (hello.user) {
                request.parameter_limits[0] = kMaxScramMessageBytes;
                request.opaque_parameters[0] = false;
            }
            for (const auto& option : hello.options) {
                const auto* parameter = std::get_if<cql::Parameter>(&option.value);
                if (parameter == nullptr) continue;
                std::size_t limit = 0U;
                if (option.name == "client_name") limit = std::min(config_.max_line_bytes, kMaxLoginLineBytes);
                else if (option.name == "default_tag") limit = kMaxWriteTagBytes;
                else if (option.name == "statement_timeout_ms") limit = 8U;
                else if (option.name == "block_value_lookup" || option.name == "positions") limit = 1U;
                else continue;
                request.parameter_limits[parameter->index - 1U] = limit;
                request.parameter_rejections[parameter->index - 1U] =
                    Protocol::Error("INVALID_ARGUMENT", "invalid HELLO option value", {
                        {"reason", "option_value"}, {"option", option.name}});
                request.opaque_parameters[parameter->index - 1U] = false;
            }
            return request;
        } catch (const cql::DuplicateHelloOptionError& e) {
            return PayloadRequest{.plan = PayloadPlan::kDiscard, .reject_response = ErrorReply(e), .frame_count = count};
        } catch (const cql::ParseError& e) {
            return PayloadRequest{.plan = PayloadPlan::kDiscard,
                .reject_response = Protocol::Error("SYNTAX", e.what()), .frame_count = count};
        }
    }
    if (!session.greeted) {
        const auto count = cql::CountParameterTokens(line);
        if (Protocol::CommandEquals(name, "AUTH") && IsAuthArgument(arguments))
            return PayloadRequest{.plan = PayloadPlan::kParameters, .parameter_limits = {kMaxScramMessageBytes}};
        if (count != 0U)
            // This unauthenticated stream is closed after the error; waiting
            // for advertised payloads would weaken immediate handshake rejection.
            return PayloadRequest{.plan = PayloadPlan::kDiscard,
                .reject_response = ExpectedHelloReply(), .frame_count = 0U};
        return PayloadRequest{};
    }
    const bool after = Protocol::CommandEquals(name, "AFTER") && !PeerConnection(session) && !ClusterConnection(session);
    auto request = after ? PlanAfter(session, line, block_syntax_budget)
                         : PlanParameters(session, line, block_syntax_budget);
    if (session.transaction != nullptr && session.transaction->request) [[unlikely]] {
        const bool discard = request.plan == PayloadPlan::kDiscard;
        session.transaction->request->Announce(!discard && !Protocol::CommandEquals(name, "COMMIT") &&
            !Protocol::CommandEquals(name, "ROLLBACK") && !Protocol::CommandEquals(name, "PING") &&
            !Protocol::CommandEquals(name, "HELLO"));
        // The refused statement stays in the transcript COMMIT compares.
        auto& transcript = session.transaction->request->transcript;
        if (discard && transcript.complete()) {
            auto statement = line;
            while (!statement.empty() && (statement.back() == '\n' || statement.back() == '\r')) statement.remove_suffix(1);
            transcript.BeginStatement(statement, request.frame_count);
            request.transcript = &transcript;
        }
    }
    return request;
}

CommandEngine::PayloadRequest CommandEngine::PlanAfter(SessionState& session, std::string_view line,
    const std::shared_ptr<ServerByteBudget>& block_syntax_budget) const {
    ReadPrefix prefix;
    if (auto refused = RefuseAfter(session, line, prefix); !refused.empty())
        return PayloadRequest{.plan = PayloadPlan::kDiscard, .reject_response = std::move(refused),
            .frame_count = cql::CountParameterTokens(line)};
    const auto statement = line.substr(prefix.bytes);
    auto request = PlanParameters(session, statement, block_syntax_budget);
    const auto admit = [&] {
        request.after = std::make_shared<const ReadRequirement>(prefix.requirement);
        request.after_bytes = prefix.bytes;
    };
    const bool refused = request.plan == PayloadPlan::kDiscard;
    StatementLogInfo named;
    if (request.plan != PayloadPlan::kNone && MayBeBehind(prefix.requirement)) DescribeLine(statement, named);
    if (named.table.empty()) {
        if (!refused) admit();
        return request;
    }
    auto text = statement;
    while (!text.empty() && (text.back() == '\n' || text.back() == '\r')) text.remove_suffix(1U);
    const auto parsed = cql::Parse(text);
    // The log names both tables of a copy. Its parameters belong to the source.
    if (const auto* copy = std::get_if<cql::CopyArea>(&parsed.statement)) named.table = copy->source;
    // The table here can be older than the one the statement is meant for, or
    // not exist yet. So its definition neither refuses the statement nor
    // bounds the frames that hold its values. Missing rights still do.
    if (refused) {
        const auto code = ErrorCodeOf(request.reject_response);
        if ((code != "NO_TABLE" && code != "INVALID_ARGUMENT" && code != "OUT_OF_RANGE") ||
            !RightOnTable(session, named.table)) return request;
    }
    constexpr std::size_t kBytes = kVarMaxChunkBytesLimit + static_cast<std::size_t>(kMaxColumnsPerTable) * 8U;
    request.parameter_limits.resize(parsed.parameters, 0U);
    std::size_t total = 0U;
    for (const auto limit : request.parameter_limits)
        total += std::min(limit, request.parameter_bytes_limit - total);
    request.parameter_bytes_limit = std::max(total, kBytes);
    for (auto& limit : request.parameter_limits) limit = std::max(limit, kBytes);
    const auto fixed = [&](cql::Parameter parameter, std::size_t limit) {
        if (parameter.index != 0U) request.parameter_limits.at(parameter.index - 1U) = limit;
    };
    std::visit([&](const auto& form) {
        if constexpr (requires { form.tag.index; }) fixed(form.tag, kMaxWriteTagBytes);
        if constexpr (requires { form.id.index; }) fixed(form.id, kMaxRequestIdBytes);
        if constexpr (requires { form.publish->payload; }) {
            const auto* payload = form.publish ? std::get_if<cql::Parameter>(&form.publish->payload) : nullptr;
            if (payload != nullptr) fixed(*payload, kMaxFeedMessageBytes);
        }
    }, parsed.statement);
    request.plan = PayloadPlan::kParameters;
    request.reject_response.clear();
    admit();
    return request;
}

bool CommandEngine::MayBeBehind(const ReadRequirement& requirement) const {
    const auto* group = catalog_->replication_group();
    if (group == nullptr) return false;
    return !requirement.position || requirement.position->entry.index > group->writes->Applied();
}

std::optional<CommandEngine::PayloadRequest> CommandEngine::TryPlanPayload(SessionState& session, std::string_view line,
    const std::shared_ptr<ServerByteBudget>& block_syntax_budget) const {
    // An installation holds the list of the tables while it replaces them. A
    // member of the group sends nothing that names a table.
    std::shared_lock<BackupMaintenanceGate> publication;
    if (const auto* group = catalog_->replication_group();
            group && session.greeted && !PeerConnection(session) && !ClusterConnection(session) && cql::MayHaveParameters(line)) {
        publication = std::shared_lock(group->publication, std::try_to_lock);
        if (!publication) return std::nullopt;
    }
    return PlanPayloadWithSyntaxCache(session, line, block_syntax_budget);
}

std::string CommandEngine::ErrorReply(const std::exception& error) {
    if (const auto* busy = dynamic_cast<const IndexLookupBusyError*>(&error))
        return Protocol::Error("BUSY", error.what(), {{"reason", busy->reason()}});
    if (dynamic_cast<const ReplyAdmissionError*>(&error))
        return Protocol::Error("BUSY", error.what(), {{"reason", "reply_budget"}});
    if (const auto* stopped = dynamic_cast<const StatementStoppedError*>(&error))
        return StatementStoppedReply(stopped->reason());
    if (dynamic_cast<const BackupStreamPipelineError*>(&error))
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", "backup_stream_pipeline"}});
    // In the order a catch chain would test them: the first matching type
    // decides.
    if (dynamic_cast<const ChunkCacheFullError*>(&error))
        return Protocol::Error("BUSY", error.what(), {{"reason", "large_chunk_cache_full"}});
    if (const auto* full = dynamic_cast<const DiskFullError*>(&error)) {
        // min_free_disk names available and limit; max_disk_bytes names
        // table, used and limit.
        const auto& keys = full->keys();
        if (keys.size() == 2U)
            return Protocol::Error("DISK_FULL", error.what(), {{"reason", full->reason()},
                {keys[0].first, keys[0].second}, {keys[1].first, keys[1].second}});
        if (keys.size() == 3U)
            return Protocol::Error("DISK_FULL", error.what(), {{"reason", full->reason()},
                {keys[0].first, keys[0].second}, {keys[1].first, keys[1].second}, {keys[2].first, keys[2].second}});
        return Protocol::Error("DISK_FULL", error.what(), {{"reason", full->reason()}});
    }
    if (const auto* option = dynamic_cast<const HelloOptionError*>(&error))
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", option->reason()}, {"option", option->option()}});
    if (const auto* option = dynamic_cast<const cql::DuplicateHelloOptionError*>(&error))
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", "duplicate_option"}, {"option", option->option()}});
    if (const auto* feature = dynamic_cast<const FeatureAdmissionError*>(&error))
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", feature->reason()}, {"feature", feature->feature()}});
    if (dynamic_cast<const BackupBusyError*>(&error) != nullptr) {
        return Protocol::Error("BUSY", error.what());
    }
    if (dynamic_cast<const BackupPublicationUnknownError*>(&error) != nullptr) {
        return Protocol::Error("OUTCOME_UNKNOWN", error.what(), {{"stage", "publication_guard_reinstatement"}});
    }
    if (dynamic_cast<const FeatureRecoveryRequiredError*>(&error) != nullptr)
        return Protocol::Error("INTERNAL", error.what());
    if (dynamic_cast<const MigrationOutcomeUnknownError*>(&error) != nullptr) {
        LogMessage(LogLevel::kError, LogComponent::kStore, "migration outcome unknown", {{"error", error.what()}});
        return Protocol::Error("OUTCOME_UNKNOWN", std::string(kMigrationRecoveryRequiredMessage), {{"stage", "migration_completion"}});
    }
    if (dynamic_cast<const MigrationRecoveryRequiredError*>(&error) != nullptr) {
        LogMessage(LogLevel::kError, LogComponent::kStore, "migration recovery required", {{"error", error.what()}});
        return Protocol::Error("INTERNAL", std::string(kMigrationRecoveryRequiredMessage));
    }
    if (dynamic_cast<const FeedRecoveryRequiredError*>(&error) != nullptr) {
        return Protocol::Error("INTERNAL", std::string(kFeedRecoveryRequiredMessage));
    }
    if (dynamic_cast<const TableFencedError*>(&error) != nullptr) {
        return Protocol::Error("INTERNAL", error.what());
    }
    // The cause can name files on the server, so only the restore's log line has it.
    if (dynamic_cast<const InvalidBackupError*>(&error) != nullptr)
        return Protocol::Error("INVALID_ARGUMENT", "the backup is incomplete, damaged or of an unsupported version; nothing was "
            "restored. The server log has the cause; check the backup with chunkdb_verify", {{"reason", "backup_invalid"}});
    if (dynamic_cast<const TransactionRecoveryRequiredError*>(&error) != nullptr)
        return Protocol::Error("INTERNAL", error.what(), {{"reason", "transaction_recovery"}});
    if (dynamic_cast<const SecondaryIndexRecoveryRequiredError*>(&error) != nullptr)
        return Protocol::Error("INTERNAL", error.what(), {{"reason", "index_recovery_required"}});
    if (dynamic_cast<const IndexDdlCommittedError*>(&error) != nullptr)
        return Protocol::Error("INTERNAL", error.what(), {{"reason", "index_ddl_committed"}});
    if (dynamic_cast<const MigrationConflictError*>(&error) != nullptr)
        return Protocol::Error("MIGRATION_MISMATCH", error.what());
    if (dynamic_cast<const FeedSlotFiltersError*>(&error) != nullptr)
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", "slot_filters"}});
    if (const auto* busy = dynamic_cast<const FeedSlotBusyError*>(&error)) {
        return Protocol::Error("SLOT_BUSY", error.what(), {{"reason", busy->reason()}});
    }
    if (const auto* lost = dynamic_cast<const FeedSlotLostError*>(&error)) {
        return Protocol::Error("SLOT_LOST", error.what(), {{"reason", lost->reason()}});
    }
    if (dynamic_cast<const FeedSlotNotFoundError*>(&error) != nullptr) {
        return Protocol::Error("INVALID_ARGUMENT", error.what());
    }
    if (dynamic_cast<const TableNotFoundError*>(&error) != nullptr) {
        return Protocol::Error("NO_TABLE", std::string(error.what()) + "; use SHOW TABLES to list accessible tables");
    }
    if (const auto* denied = dynamic_cast<const PermissionDeniedError*>(&error)) {
        return PermissionDeniedReply(error.what(), denied->right(), denied->table());
    }
    if (dynamic_cast<const UserDroppedError*>(&error) != nullptr) {
        return Protocol::Error("AUTH_REQUIRED", error.what(), {{"reason", "user_dropped"}});
    }
    if (dynamic_cast<const TableExistsError*>(&error) != nullptr) {
        return Protocol::Error("TABLE_EXISTS", error.what());
    }
    if (const auto* failed = dynamic_cast<const ConditionFailedError*>(&error); failed != nullptr) {
        return Protocol::Error("CONDITION_FAILED", error.what(), {{"current", std::to_string(failed->current())}});
    }
    if (const auto* conflict = dynamic_cast<const TransactionConflictError*>(&error); conflict != nullptr) {
        return Protocol::Error("CONFLICT", error.what(), {{"reason", TxnConflictReasonName(conflict->reason())}});
    }
    if (const auto* failed = dynamic_cast<const CheckFailedError*>(&error); failed != nullptr) {
        return Protocol::Error("CHECK_FAILED", error.what(), {{"check", failed->check()}});
    }
    if (const auto* range = dynamic_cast<const RangeRefusedError*>(&error); range != nullptr) {
        std::vector<std::pair<std::string_view, std::string_view>> fields{{"reason", range->reason()}};
        for (const auto& [key, value] : range->fields()) fields.emplace_back(key, value);
        return Protocol::ErrorWithFields(range->busy() ? "BUSY" : "INVALID_ARGUMENT", error.what(), fields);
    }
    if (const auto* table = dynamic_cast<const TableArgumentError*>(&error); table != nullptr)
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", table->reason()}});
    if (dynamic_cast<const std::invalid_argument*>(&error) != nullptr) {
        if (std::string_view(error.what()).starts_with("the table has no column "))
            return Protocol::Error("INVALID_ARGUMENT", std::string(error.what()) + "; use DESCRIBE <table> to check column names");
        return Protocol::Error("INVALID_ARGUMENT", error.what());
    }
    if (const auto* returning = dynamic_cast<const ReturningLimitError*>(&error); returning != nullptr) {
        return Protocol::Error("OUT_OF_RANGE", error.what(), {{"reason", "returning_limit"},
            {"bound", returning->limit_name()}, {"limit", std::to_string(returning->limit())}});
    }
    if (const auto* area = dynamic_cast<const AreaEntryTooLargeError*>(&error); area != nullptr) {
        std::string chunk = std::to_string(area->coord().x) + "," + std::to_string(area->coord().y);
        if (area->dims() == 3U) chunk += "," + std::to_string(area->coord().z);
        const auto limit = std::to_string(area->limit());
        if (!area->required())
            return Protocol::Error("OUT_OF_RANGE", error.what(),
                {{"reason", "area_entry_too_large"}, {"chunk", chunk}, {"limit", limit}});
        const auto required = std::to_string(*area->required());
        return Protocol::Error("OUT_OF_RANGE", error.what(),
            {{"reason", "area_entry_too_large"}, {"chunk", chunk}, {"required", required}, {"limit", limit}});
    }
    if (dynamic_cast<const std::out_of_range*>(&error) != nullptr) {
        return Protocol::Error("OUT_OF_RANGE", error.what());
    }
    if (dynamic_cast<const UsersOutcomeUnknownError*>(&error))
        return Protocol::Error("OUTCOME_UNKNOWN", error.what(), {{"stage", "users_record"}});
    if (const auto* refused = dynamic_cast<const ReplicationWriteRefused*>(&error)) {
        if (refused->reason() == "not_leader")
            return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", refused->reason()},
                {"leader_id", refused->leader()}, {"leader_endpoint", refused->endpoint()}});
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", refused->reason()}});
    }
    if (const auto* refused = dynamic_cast<const ReadRefused*>(&error)) {
        if (refused->reason() == "position_timeout")
            return Protocol::Error("TIMEOUT", error.what(), {{"reason", refused->reason()}, {"applied", "false"},
                {"applied_index", std::to_string(refused->applied())}});
        if (refused->reason() == "not_leader")
            return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", refused->reason()},
                {"leader_id", refused->leader()}, {"leader_endpoint", refused->endpoint()}});
        return Protocol::Error("INVALID_ARGUMENT", error.what(), {{"reason", refused->reason()}});
    }
    if (const auto* failed = dynamic_cast<const IndexBuildFailedError*>(&error))
        return Protocol::Error("INVALID_ARGUMENT", error.what(),
            {{"reason", "index_build_failed"}, {"member", failed->member()}});
    if (const auto* outcome = dynamic_cast<const ReplicationOutcomeUnknownError*>(&error))
        return Protocol::Error("OUTCOME_UNKNOWN", error.what(), {{"stage", outcome->stage()}, {"reason", outcome->reason()}});
    if (const auto* outcome = dynamic_cast<const WriteOutcomeUnknownError*>(&error)) {
        LogMessage(
            LogLevel::kError,
            LogComponent::kStore,
            "command execution error; outcome unknown",
            {{"error", error.what()}});
        const std::string_view message = outcome->restart_required()
            ? "write outcome unknown: it may or may not be applied; only a server restart recovers from this"
            : "write outcome unknown: it may or may not be applied; the table is fail-closed until "
              "RECOVER TABLE or a server restart";
        if (!outcome->table().empty())
            return Protocol::Error("OUTCOME_UNKNOWN", message, {{"stage", outcome->stage()}, {"table", outcome->table()}});
        return Protocol::Error("OUTCOME_UNKNOWN", message, {{"stage", outcome->stage()}});
    }
    const auto* sync = dynamic_cast<const SyncFailedError*>(&error);
    if (const auto* io = dynamic_cast<const std::system_error*>(&error);
        io != nullptr && io->code() == std::errc::no_space_on_device && (!sync || !sync->fenced_table()))
        return Protocol::Error("DISK_FULL", "storage has no free space; free space before retrying", {{"reason", "disk_full"}});
    LogMessage(
        LogLevel::kError,
        LogComponent::kStore,
        "command execution error",
        {{"error", error.what()}});
    return Protocol::Error("INTERNAL", "internal error");
}

std::string CommandEngine::HandleHello(
    SessionState& session,
    std::string_view line,
    std::span<const std::optional<std::string>> parameters,
    std::string* audit_user) {
    if (session.greeted) {
        return Protocol::Error("PROTOCOL", "HELLO was already sent on this connection");
    }
    auto arguments = line;
    (void)TakeRequestWord(arguments);
    if (!HasSupportedHelloVersion(arguments)) {
        session.close_after_reply = true;
        return ExpectedHelloReply();
    }
    session.pending_login.reset();
    const auto hello = cql::ParseHello(line, audit_user);
    auto options = ParseHelloOptions(hello, parameters, config_.max_line_bytes);
    if (session.connection_id == 0U) session.connection_id = NewConnectionId();
    if (!hello.user) {
        if (config_.require_auth) {
            return Protocol::Error("AUTH_REQUIRED", "log in with a user name and password: name the user in the URI, such as chunk://admin@host:4242/, and give the client the password (clients use HELLO 3 USER <name> $1 with a SCRAM-SHA-256 client-first message)");
        }
        RecordAuthSuccess(session, {}, {});
        session.hello_options = std::move(options);
        session.greeted = true;
        return HelloReply(session, {});
    }
    if (!config_.require_auth)
        throw std::invalid_argument("this server runs without users (--auth none): use HELLO 3");
    if (parameters.size() != hello.parameters || parameters.empty() || !parameters[0].has_value())
        return Protocol::Error("PROTOCOL", "HELLO 3 USER is followed by the SCRAM client-first message as $1");
    const std::string user(*hello.user);
    const bool cluster = user == cql::kClusterLogin;
    // Another server, which is no user.
    const bool peer = cluster || user == cql::kPeerLogin;
    // Before the look at the users, which a first copy replaces before it ends this.
    const bool early = WithoutGroupUsers();
    // A reply about a ban would tell which names this server has, so the login of a user
    // goes on there and fails at its end.
    if (peer || !early) {
        if (std::string banned = AuthBanReply(session, AuthFailureKey(session, user, peer, early)); !banned.empty())
            return banned;
    }
    auto first = scram::ParseClientFirst(*parameters[0]);
    if (first.user != user) {
        throw std::invalid_argument("the SCRAM client-first message names another user than HELLO");
    }
    const auto binding_data = ChannelBindingData(session.channel_bindings, first);
    const bool bound = first.binding == scram::BindingFlag::kBound;
    if (!bound && config_.require_channel_binding) {
        return Protocol::Error(
            "AUTH_REQUIRED",
            "this server takes only logins bound to their TLS connection; use a client that supports channel binding",
            {{"reason", "channel_binding"}});
    }
    // The members of a group dial a server that left it for another directory again
    // and again. That is no failed login, or their address would be banned here.
    if (cluster && config_.cluster_secret == nullptr) {
        return Protocol::Error("INVALID_ARGUMENT",
            "this server takes no login of another group, because it runs without --cluster-secret-file",
            {{"reason", "no_cluster_secret"}});
    }
    if (peer && !cluster && config_.peer_secret == nullptr) {
        return Protocol::Error("INVALID_ARGUMENT",
            "this server takes no login of a group member, because it is in no replication group",
            {{"reason", "replication_fenced"}});
    }
    if (peer && !bound) {
        return Protocol::Error(
            "AUTH_REQUIRED",
            "a server of the group or the cluster binds its login to the TLS connection; nothing between the servers "
            "may end TLS",
            {{"reason", "channel_binding"}});
    }
    std::optional<UserAuthenticationSnapshot> found;
    std::vector<scram::Verifier> verifiers;
    if (peer) {
        verifiers = (cluster ? config_.cluster_secret : config_.peer_secret)->Accepted();
        if (verifiers.empty() && cluster)
            return Protocol::Error("INTERNAL", "this server cannot read its cluster secret; its log has the cause",
                {{"reason", "cluster_secret"}});
        if (verifiers.empty())
            return Protocol::Error("INTERNAL", "this server cannot read its peer secret; its log has the cause",
                {{"reason", "peer_secret"}});
    } else {
        found = config_.users->AuthenticationSnapshot(user);
        // A user with two verifiers logs in with either.
        verifiers.push_back(found.has_value() ? found->verifier : config_.users->DecoyVerifier(user));
        if (found.has_value() && found->added_verifier.has_value()) verifiers.push_back(*found->added_verifier);
    }
    const bool known = peer || found.has_value();
    session.pending_login = std::make_shared<PendingLogin>(PendingLogin{
        .user = user,
        .known = known,
        .identity = found,
        .bound = bound,
        .exchange = scram::ServerExchange(std::move(first), std::move(verifiers), scram::NewNonce(), binding_data),
        .options = std::move(options),
        .unbound_refused = !bound && found.has_value() && found->requires_channel_binding,
        .peer = peer,
        .cluster = cluster,
        .early = early,
        .failure_key = AuthFailureKey(session, user, known, early),
    });
    return Protocol::SimpleString("SCRAM " + session.pending_login->exchange.ServerFirst());
}

std::string CommandEngine::HandleAuth(
    SessionState& session,
    std::string_view arguments,
    std::span<const std::optional<std::string>> parameters,
    AuthAudit& audit) {
    const auto pending = std::move(session.pending_login);
    if (pending == nullptr) {
        session.close_after_reply = true;
        return Protocol::Error("PROTOCOL", "AUTH follows HELLO 3 USER <name> $1", {{"reason", "auth_without_hello"}});
    }
    audit = {.known_user = pending->known, .unbound_refused = pending->unbound_refused};
    if (!IsAuthArgument(arguments) || parameters.size() != 1U || !parameters[0].has_value()) {
        throw std::invalid_argument("AUTH is AUTH $1 with the SCRAM client-final message");
    }
    // A source banned since its HELLO does not finish logging in either.
    if (pending->peer || !pending->early) {
        if (std::string banned = AuthBanReply(session, pending->failure_key); !banned.empty()) return banned;
    }
    const auto stale = [] {
        return Protocol::Error("AUTH_FAILED", "login context changed; start HELLO again", {{"reason", "stale_login"}});
    };
    std::optional<std::string> server_final;
    std::size_t verifier = 0;
    try {
        server_final = pending->exchange.Finish(*parameters[0], &verifier);
    } catch (const scram::ChannelMismatchError&) {
        // Whoever relays this login ends TLS itself: the reply says so, and
        // it depends on neither the user nor the password.
        return RecordAuthFailure(session, *pending, true);
    }
    // Every name gets the same work and the same reply here, also during a ban.
    const bool limited = pending->early && !pending->peer && AuthBan(pending->failure_key).has_value();
    if (!server_final.has_value() || !pending->known || pending->unbound_refused || limited) {
        audit.limited = limited && pending->known;
        return RecordAuthFailure(session, *pending);
    }
    if (pending->peer) {
        session.hello_options = std::move(pending->options);
        auto reply = HelloReply(session, *server_final);
        RecordAuthSuccess(session, pending->user, pending->failure_key);
        session.user = pending->user;
        session.peer_login = !pending->cluster;
        session.cluster_login = pending->cluster;
        session.greeted = true;
        return reply;
    }
    // The user's credentials as of now, not as of HELLO: the verifier the
    // proof matches replaced or dropped, a user dropped or created again, or
    // a binding requirement added in between fails the login like a wrong
    // password.
    const auto current = config_.users->FindIncarnation(pending->user);
    if (!current.has_value() || current->incarnation != pending->identity->state->incarnation ||
        !HoldsVerifier(current->user, pending->exchange.Verifiers()[verifier]) ||
        (!pending->bound && current->user.requires_channel_binding)) {
        // The audit log gives the reason as of now too, as HELLO would.
        audit.known_user = current.has_value();
        audit.unbound_refused = current.has_value() && !pending->bound && current->user.requires_channel_binding;
        return RecordAuthFailure(session, *pending);
    }
    // A right proof whose credentials changed in another way since HELLO,
    // or change while AUTH runs, takes no ticket: the client starts again.
    auto admission = config_.users->AcquireConnection(*pending->identity);
    if (admission.status == UserAdmissionStatus::kStale) return stale();
    if (admission.status == UserAdmissionStatus::kConnectionLimit)
        return Protocol::Error("RATE_LIMITED", "the user's connection limit is reached",
            {{"reason", "max_connections"}, {"retry_after_ms", std::to_string(admission.retry_after_ms)}});
    std::string authenticated_user = pending->user;
    session.hello_options = std::move(pending->options);
    auto reply = HelloReply(session, *server_final);
    RecordAuthSuccess(session, authenticated_user, pending->failure_key);
    session.user = std::move(authenticated_user);
    session.user_ticket = std::move(admission.ticket);
    session.user_incarnation = session.user_ticket->incarnation();
    session.greeted = true;
    return reply;
}

std::optional<std::string> CommandEngine::AdmitUserStatement(SessionState& session, std::string_view line) const {
    // A member of the group is no user and has no limits.
    if (!session.greeted || !config_.require_auth || session.peer_login || session.cluster_login) return std::nullopt;
    const auto verb = TakeRequestWord(line);
    if (Protocol::CommandEquals(verb, "CANCEL") || Protocol::CommandEquals(verb, "KILL") ||
        Protocol::CommandEquals(verb, "ROLLBACK")) return std::nullopt;
    const auto result = config_.users->AdmitStatement(session.user_ticket);
    // A dropped user's connection gets the lost-user reply from Execute,
    // which logs it as a refused statement and closes the connection.
    if (result.status == UserAdmissionStatus::kAllowed || result.status == UserAdmissionStatus::kStale) return std::nullopt;
    if (result.status == UserAdmissionStatus::kHistoryMemory)
        return Protocol::Error("BUSY", "cannot allocate the user's admission history", {{"reason", "user_admission_memory"}});
    return Protocol::Error("RATE_LIMITED", "the user's statement limit is reached",
        {{"reason", "statements_per_sec"}, {"retry_after_ms", std::to_string(result.retry_after_ms)}});
}

std::string CommandEngine::HelloReply(SessionState& session, std::string_view server_signature) const {
    std::string reply;
    const auto* group = catalog_->replication_group();
    const bool defer_tag = session.hello_options.default_tag && !catalog_->WriteTagsEnabled();
    const auto& limits = catalog_->query_limits();
    const auto entry = [&reply](std::string_view key, std::uint64_t value) {
        Protocol::AppendBulk(reply, key);
        Protocol::AppendInteger(reply, value);
    };
    const auto cluster = catalog_->OwnCluster();
    Protocol::AppendMapHeader(reply, cluster ? 16U : 15U);
    entry("protocol", kProtocolVersion);
    Protocol::AppendBulk(reply, "server_version");
    Protocol::AppendBulk(reply, config_.server_version);
    entry("max_line_bytes", config_.max_line_bytes);
    entry("max_parameters", cql::kMaxParameters);
    entry("max_area_chunks", limits.max_area_chunks);
    entry("max_response_bytes", limits.max_area_response_bytes);
    entry("max_scan_limit", kMaxChunkScanLimit);
    // The client checks it to know the server holds the user's verifier.
    Protocol::AppendBulk(reply, "server_signature");
    if (server_signature.empty()) {
        Protocol::AppendNull(reply);
    } else {
        Protocol::AppendBulk(reply, server_signature);
    }
    entry("connection_id", session.connection_id);
    Protocol::AppendBulk(reply, "features");
    struct Feature {
        std::string_view name{};
        std::size_t wire_position = std::string_view::npos;
    };
    static constexpr auto in_wire_order = [](auto features) {
        std::sort(features.begin(), features.end(), [](const Feature& lhs, const Feature& rhs) {
            if (lhs.wire_position != rhs.wire_position) return lhs.wire_position < rhs.wire_position;
            return lhs.name < rhs.name;
        });
        return features;
    };
    // Add new capabilities alphabetically without a wire position. The
    // unnumbered names follow the frozen prefix in alphabetical order.
    // Before shipping them, freeze their positions in that emitted order.
    static constexpr auto kFeatures = in_wire_order(std::to_array<Feature>({
        {"area_copy"},
        {"area_paging", 10},
        {"area_scale", 11},
        {"area_within"},
        {"area_writes"},
        {"block_selection", 18},
        {"block_value_lookup"},
        {"channel_binding", 9},
        {"connection_controls", 7},
        {"explain"},
        {"failover"},
        {"feed_progress", 3},
        {"feed_transactions"},
        {"lineage", 6},
        {"messages", 20},
        {"ordered_versions", 1},
        {"protocol_foundation", 0},
        {"read_metadata", 2},
        {"read_only_transactions", 12},
        {"replication_apply", 19},
        {"replication_apply_group"},
        {"replication_apply_maintenance"},
        {"replication_apply_tables"},
        {"replication_watch", 22},
        {"range_maps"},
        {"read_positions"},
        {"request_ids"},
        {"returning", 13},
        {"scan_area", 16},
        {"slot_areas", 15},
        {"slot_filters", 4},
        {"slot_members", 24},
        {"slot_partitions", 21},
        {"slot_takeover", 5},
        {"statement_timeout", 8},
        {"watch_area_replace", 17},
        {"watch_catalog", 14},
        {"watch_channel", 23},
        {"block_batches", 25},
        {"secondary_indexes", 26},
        {"write_tags"},
    }));
    static_assert([] {
        for (std::size_t i = 0; i < kFeatures.size(); ++i) {
            const auto position = kFeatures[i].wire_position;
            if (position != std::string_view::npos && position != i) return false;
        }
        return true;
    }(), "frozen HELLO feature positions must be unique and contiguous");
    static_assert([] {
        const auto features = in_wire_order(std::to_array<Feature>({{"zulu"}, {"middle", 0}, {"alpha"}}));
        return features[0].name == "middle" && features[1].name == "alpha" && features[2].name == "zulu";
    }(), "unnumbered HELLO features must follow the frozen prefix in name order");
    // A client of the group must not take a server without one for a standalone
    // server.
    const bool managed = group || config_.waiting;
    Protocol::AppendArrayHeader(reply, kFeatures.size() + (managed ? 1U : 0U) + (group ? 1U : 0U));
    for (const auto& feature : kFeatures) Protocol::AppendBulk(reply, feature.name);
    if (managed) Protocol::AppendBulk(reply, "quorum_failover");
    if (group) Protocol::AppendBulk(reply, "sync_replication");
    Protocol::AppendBulk(reply, "options");
    Protocol::AppendMapHeader(reply, 1U + (session.hello_options.client_name ? 1U : 0U) +
        (session.hello_options.default_tag && !defer_tag ? 1U : 0U) +
        (session.hello_options.block_value_lookup ? 1U : 0U) + (session.hello_options.positions ? 1U : 0U));
    entry("statement_timeout_ms", session.hello_options.statement_timeout_ms.value_or(session.default_statement_timeout_ms));
    if (session.hello_options.client_name) {
        Protocol::AppendBulk(reply, "client_name");
        Protocol::AppendBulk(reply, *session.hello_options.client_name);
    }
    if (session.hello_options.default_tag && !defer_tag) {
        Protocol::AppendBulk(reply, "default_tag");
        Protocol::AppendBulk(reply, *session.hello_options.default_tag);
    }
    if (session.hello_options.block_value_lookup) {
        Protocol::AppendBulk(reply, "block_value_lookup");
        Protocol::AppendBoolean(reply, *session.hello_options.block_value_lookup);
    }
    if (session.hello_options.positions) {
        Protocol::AppendBulk(reply, "positions");
        Protocol::AppendBoolean(reply, *session.hello_options.positions);
    }
    Protocol::AppendBulk(reply, "not_applied");
    Protocol::AppendMapHeader(reply, session.hello_options.unknown_options.size() + (defer_tag ? 1U : 0U));
    const auto deferred = [&reply](std::string_view name, std::string_view reason) {
        Protocol::AppendBulk(reply, name);
        Protocol::AppendMapHeader(reply, 1);
        Protocol::AppendBulk(reply, "reason");
        Protocol::AppendBulk(reply, reason);
    };
    if (defer_tag) {
        deferred("default_tag", "feature_disabled");
        session.hello_options.default_tag.reset();
    }
    for (const auto& name : session.hello_options.unknown_options) deferred(name, "unknown_option");
    entry("idle_timeout_ms", session.idle_timeout_ms);
    Protocol::AppendBulk(reply, "limits");
    Protocol::AppendMapHeader(reply, 10);
    entry("max_area_chunks", limits.max_area_chunks);
    entry("max_area_response_bytes", limits.max_area_response_bytes);
    entry("txn_max_written_chunks", limits.txn_max_written_chunks);
    entry("txn_max_read_chunks", limits.txn_max_read_chunks);
    entry("max_watches", session.max_watches);
    entry("max_returning_rows", kMaxReturningRows);
    entry("max_expression_nodes", 256U);
    entry("max_message_bytes", kMaxFeedMessageBytes);
    entry("request_id_window_ms", static_cast<std::uint64_t>(catalog_->request_id_window().count()));
    entry("request_id_max_bytes", catalog_->request_id_max_bytes());
    Protocol::AppendBulk(reply, "replication");
    Protocol::AppendMapHeader(reply, managed ? 3U : 2U);
    Protocol::AppendBulk(reply, "role");
    const bool leads = group && group->writes->ServingTerm() != 0U;
    // Without its first copy a member has nothing to read.
    const bool unready = config_.waiting || (group && group->joining.load(std::memory_order_relaxed));
    Protocol::AppendBulk(reply, unready ? std::string_view("unknown")
        : group ? std::string_view(leads ? "primary" : "follower") : catalog_->ReplicationRole());
    Protocol::AppendBulk(reply, "read_only");
    Protocol::AppendBoolean(reply, group ? !leads
        : config_.waiting || catalog_->access_mode() == AccessMode::kReadOnly);
    if (config_.waiting) {
        // A readiness check reads the state here. It has to tell a server without
        // its group, or one that still joins it, from a ready standalone one.
        Protocol::AppendBulk(reply, "group");
        config_.waiting->AppendStatus(reply, /*detailed=*/false);
    } else if (group) {
        Protocol::AppendBulk(reply, "group");
        session.replication_term = AppendReplicationGroup(reply, group, ReplicationGroupReply::kHello);
    }
    if (cluster) {
        Protocol::AppendBulk(reply, "cluster");
        AppendClusterHello(reply, *cluster, *catalog_->replication_group());
    }
    return reply;
}

std::size_t CommandEngine::AuthFailureTrackedSourcesForTests() {
    std::lock_guard lock(auth_failures_mutex_);
    return auth_failures_by_ip_.size();
}

std::string CommandEngine::HandleMetrics() const {
    return Protocol::Bulk(RenderMetrics());
}

std::string CommandEngine::RenderMetrics() const {
    catalog_->StartTableStatsSampler();
    // Store counters per table; the cache is shared by them. A table that is
    // not open, such as one an exclusive statement holds or waits for, or one
    // that failed, is left out rather than waited for.
    std::map<std::string, TableRuntimeStats> samples;
    std::map<std::string, MetricsRegistry::TableExpiryMetrics> expiry_samples;
    // The state gauges list every table by name, fenced ones out of service too.
    std::map<std::string, MetricsRegistry::TableState> table_states;
    const auto expiry_now = catalog_->access_mode() == AccessMode::kReadWrite
        ? std::optional<std::uint64_t>(UnixMillisNow()) : std::nullopt;
    const auto add_expiry = [&](const std::string& name, const Table::ExpiryStatus& status) {
        auto& sum = expiry_samples.try_emplace(name, MetricsRegistry::TableExpiryMetrics{.table = name}).first->second;
        sum.lag_ms = std::max(sum.lag_ms, status.lag_ms);
        sum.expired_blocks += status.expired_blocks;
        sum.failed_passes += status.failed_passes;
    };
    const auto state_of = [&](const std::string& name) -> MetricsRegistry::TableState& {
        return table_states.try_emplace(name, MetricsRegistry::TableState{.table = name, .fenced = false,
            .slot_frontier_frozen = std::nullopt}).first->second;
    };
    // A sharded table has one sample, the sum of its parts. A range that ended can
    // keep a part of an earlier table with the same name, so it does not count.
    const auto* const member = catalog_->replication_group();
    const auto routes = catalog_->RoutesVersion() == 0U ? nullptr : catalog_->Routes();
    const auto counts = [&](const std::pair<std::string, RangeId>& part) {
        if (!routes || !routes->Sharded(part.first)) return false;
        const auto held = routes->Held(part.first);
        return std::ranges::binary_search(held, part.second);
    };
    // Tables with a part that is left out. The others alone would look like the
    // whole table.
    std::set<std::string> partial;
    for (const auto& info : catalog_->List()) {
        const auto table = catalog_->Find(info.name);
        if (table == nullptr) {
            continue;
        }
        const auto* const part = table->part();
        const auto& name = table->table_name();
        if (part != nullptr && !counts({name, part->range})) continue;
        // A read-only server runs no expiry.
        if (const auto status = expiry_now ? table->Expiry(*expiry_now) : std::nullopt) add_expiry(name, *status);
        auto& state = state_of(name);
        const auto lease = table->TryAcquire();
        if (!lease) {
            if (part != nullptr) partial.insert(name);
            continue;
        }
        auto& store = lease->store();
        const auto files = table->SampledFileStats();
        TableRuntimeStats sample{.table = name, .stats = store.RuntimeStats(),
            .present_blocks = store.SampledPresentBlocks(), .image_bytes = files.image_bytes,
            .wal_bytes = files.wal_bytes, .archive_bytes = files.archive_bytes, .index_bytes = files.index_bytes,
            .wal_archive_bytes = catalog_->SampledWalArchiveUsage(store.store_id()).bytes, .cache_bytes = store.LoadedChunkBytes(),
            .feed_bytes = table->FeedBytes(*lease), .open_transactions = store.OpenTransactionCount()};
        // The blocks of a copy are still in the range that it comes from.
        if (part != nullptr && !routes->Reads(part->range, member->membership.group)) sample.present_blocks = 0U;
        state.slot_frontier_frozen = state.slot_frontier_frozen.value_or(false) || table->SlotFrontierFrozen(*lease);
        if (const auto sum = samples.find(name); sum != samples.end()) AddPart(sum->second, sample);
        else samples.emplace(name, std::move(sample));
    }
    // Fences waits for no table.
    for (const auto& fence : catalog_->Fences(expiry_now)) {
        // One fenced part is enough for an alert on its table.
        const auto part = ParsePartName(fence.table);
        if (part && !counts(*part)) continue;
        const auto& name = part ? part->first : fence.table;
        // The list above can still have had the same table.
        if (fence.expiry && !part) expiry_samples.erase(name);
        if (fence.expiry) add_expiry(name, *fence.expiry);
        state_of(name).fenced = true;
    }
    std::vector<TableRuntimeStats> tables;
    for (auto& [name, sample] : samples)
        if (!partial.contains(name)) tables.push_back(std::move(sample));
    std::vector<MetricsRegistry::TableExpiryMetrics> expiry;
    for (auto& [_, sample] : expiry_samples) expiry.push_back(std::move(sample));
    std::vector<MetricsRegistry::TableState> states;
    for (auto& [_, state] : table_states) states.push_back(std::move(state));
    return metrics_->RenderPrometheus(tables, static_cast<std::size_t>(catalog_->resources()->LoadedChunkCount()),
               catalog_->resources().get(), expiry) +
        MetricsRegistry::RenderTableStates(states) + (member ? RenderReplicationMetrics(*member) : std::string());
}


// IPv6 sources are bucketed by their /64 prefix: interface identifiers are
// attacker-controlled within one allocation, so per-address tracking would
// let a single /64 create billions of distinct entries. IPv4 and unparsable
// addresses are tracked exactly.
std::string SourceAddressKey(const std::string& remote_address) {
    if (remote_address.find(':') == std::string::npos) {
        return remote_address;
    }
    in6_addr address{};
    if (inet_pton(AF_INET6, remote_address.c_str(), &address) != 1) {
        return remote_address;
    }
    // A dual-stack listener reports IPv4 peers as v4-mapped IPv6
    // ("::ffff:a.b.c.d"). Those addresses only differ in their low 4 bytes, so
    // /64-masking would collapse EVERY IPv4 client into one bucket — banning
    // them together and disabling per-source tracking. Track the embedded
    // IPv4 address exactly instead. (The deprecated v4-compatible form
    // "::a.b.c.d" is intentionally not special-cased: it does not occur from a
    // real dual-stack peer, and some platform macros misclassify low IPv6
    // addresses such as ::1 as v4-compatible.)
    const auto* bytes = reinterpret_cast<const std::uint8_t*>(&address);
    if (IN6_IS_ADDR_V4MAPPED(&address)) {
        in_addr v4{};
        std::memcpy(&v4, bytes + 12, 4);
        char v4_text[INET_ADDRSTRLEN] = {};
        if (inet_ntop(AF_INET, &v4, v4_text, sizeof(v4_text)) == nullptr) {
            return remote_address;
        }
        return v4_text;
    }
    std::memset(reinterpret_cast<std::uint8_t*>(&address) + 8, 0, 8);
    char prefix_text[INET6_ADDRSTRLEN] = {};
    if (inet_ntop(AF_INET6, &address, prefix_text, sizeof(prefix_text)) == nullptr) {
        return remote_address;
    }
    return std::string(prefix_text) + "/64";
}

}  // namespace chunkdb
