#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdlib>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <iostream>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <sys/resource.h>
#endif

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/lifecycle_log.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/server_defaults.hpp"
#include "chunkdb/server.hpp"
#include "server_socket.hpp"
#include "server_tls.hpp"
#include "audit_log.hpp"
#include "chunk_store_internal.hpp"
#include "crypto.hpp"
#include "decimal.hpp"
#include "scram.hpp"
#include "secret_file.hpp"
#include "replication_group.hpp"
#include "replication_election.hpp"
#include "replication_peer_secret.hpp"
#include "replication_push.hpp"
#include "replication_receiver.hpp"
#include "replication_startup.hpp"
#include "replication_writes.hpp"
#include "server_phase.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/uri.hpp"

namespace {

// Set by the signal handler and read by the main thread. A lock-free atomic
// is async-signal-safe and, unlike volatile sig_atomic_t, also safe across
// threads (the handler may run on any thread).
std::atomic<bool> g_shutdown_requested{false};
static_assert(std::atomic<bool>::is_always_lock_free);

// How many stop signals came. The second one ends a handover of the leadership.
std::atomic<unsigned int> g_stop_signals{0U};
static_assert(std::atomic<unsigned int>::is_always_lock_free);

void OnSignal(int) {
    g_stop_signals.fetch_add(1U);
    g_shutdown_requested.store(true);
}

// SIGHUP: reload the TLS certificate and key, and reopen the audit log (log
// rotation). Counted, so a hangup during a reload or reopen is not lost.
std::atomic<std::uint64_t> g_hangups{0};
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

#ifndef _WIN32
void OnHangup(int) {
    g_hangups.fetch_add(1);
}
#endif

// With `hangups`, SIGHUP reloads the TLS certificate and reopens the audit log.
// Without either it keeps its default action, ending the server as before.
void HandleSignals([[maybe_unused]] bool hangups) {
    std::signal(SIGINT, OnSignal);
    std::signal(SIGTERM, OnSignal);
#ifndef _WIN32
    // A write to a connection the peer has reset raises SIGPIPE, whose
    // default action ends the process. Errors are handled per connection.
    std::signal(SIGPIPE, SIG_IGN);
    if (hangups) std::signal(SIGHUP, OnHangup);
#endif
}

// What a member of a replication group does between a signal and the end of its
// service. It returns after the limit, or after its stop.
struct BeforeStop {
    std::function<void(std::stop_token)> run{};
    std::chrono::milliseconds limit{0};
};

// How often the server looks whether its certificate was renewed.
constexpr std::chrono::seconds kTlsFilesInterval{5};

// Serves until a signal, or until `ended` says so. `report` publishes the phase of the
// server and is called until it says that nothing can change any more.
void Serve(chunkdb::ChunkServer& server, const std::shared_ptr<chunkdb::AuditLog>& audit, bool tls_enabled,
    const std::function<bool()>& ended, const std::function<bool()>& report, const BeforeStop& before_stop = {}) {
    if (tls_enabled) server.WatchTls(kTlsFilesInterval);
    const std::jthread signal_watcher([&](std::stop_token served) {
        std::uint64_t hangups = 0;
        bool reported = false;
        while (!served.stop_requested() && !g_shutdown_requested.load() && !ended()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            if (!reported) reported = report();
            if (const auto seen = g_hangups.load(); seen != hangups) {
                hangups = seen;
                if (tls_enabled) {
                    try {
                        server.ReloadTls();
                    } catch (const std::exception&) {
                        // ReloadTls logged why; the current certificate stays.
                    }
                }
                if (audit != nullptr) {
                    try {
                        audit->Reopen();
                        chunkdb::LogMessage(chunkdb::LogLevel::kInfo, chunkdb::LogComponent::kServer,
                                            "audit log reopened", {{"path", audit->path().string()}});
                    } catch (const std::exception& error) {
                        chunkdb::LogMessage(chunkdb::LogLevel::kError, chunkdb::LogComponent::kServer,
                                            "failed to reopen the audit log; writing to the previous file",
                                            {{"path", audit->path().string()}, {"error", error.what()}});
                    }
                }
            }
        }
        // On a thread of its own, so that a disk that does not answer cannot keep the
        // server from stopping. It is joined after the stop.
        std::mutex mutex;
        std::condition_variable changed;
        bool done = false;
        std::jthread last;
        if (before_stop.run && !served.stop_requested() && !ended()) {
            const auto deadline = std::chrono::steady_clock::now() + before_stop.limit;
            try {
                last = std::jthread([&](std::stop_token stop) {
                    before_stop.run(std::move(stop));
                    const std::lock_guard lock(mutex);
                    done = true;
                    changed.notify_all();
                });
            } catch (const std::system_error& error) {
                done = true;
                chunkdb::LogMessage(chunkdb::LogLevel::kWarn, chunkdb::LogComponent::kServer,
                                    "stopping without a handover: its thread did not start", {{"error", error.what()}});
            }
            std::unique_lock lock(mutex);
            while (!done && !served.stop_requested() && g_stop_signals.load() < 2U &&
                   std::chrono::steady_clock::now() < deadline)
                (void)changed.wait_for(lock, std::chrono::milliseconds(50), [&] { return done; });
            lock.unlock();
            (void)last.request_stop();
        }
        server.Stop();
    });
    server.Run();
}

// The first administrator alone, or nobody, for a server without a users file.
chunkdb::Users UsersInMemory(const std::optional<chunkdb::FirstAdministrator>& administrator) {
    std::array<std::uint8_t, 32> secret{};
    std::ranges::copy(chunkdb::crypto::RandomBytes(secret.size()), secret.begin());
    if (administrator) return chunkdb::FirstUsers(administrator->first, administrator->second, secret);
    chunkdb::Users users;
    users.secret = secret;
    return users;
}

// Answers the listed peers and the first administrator while there is no group.
// True once this server may create it or a group has admitted the directory, and
// false after a signal. `config` then has the port that --port 0 found, because
// the peers know it.
bool AwaitReplicationGroup(const chunkdb::ReplicationStartupRequest& request, const std::filesystem::path& root,
    chunkdb::ServerConfig& config, chunkdb::EngineConfig engine_config,
    const std::optional<chunkdb::FirstAdministrator>& administrator,
    const chunkdb::ReplicationPeerCredentials& credentials, const std::shared_ptr<ssl_ctx_st>& tls,
    const std::string& tls_files, chunkdb::ServerPhaseFile& phase) {
    const chunkdb::ReplicationWaitingRoom room(root);
    // Another process could have used the directory until now.
    const auto directory = chunkdb::InspectReplicationDirectory(root);
    if (directory.membership) throw std::runtime_error("this directory became a member of a group during the start");
    chunkdb::CheckReplicationStartup(request, directory);
    const auto waiting = std::make_shared<chunkdb::ReplicationWaiting>(request, directory.tables);
    auto users = chunkdb::ReadUsersFile(root);
    if (!users) users = UsersInMemory(administrator);
    engine_config.users = std::make_shared<chunkdb::UserRegistry>(std::move(*users));
    engine_config.waiting = waiting;
    engine_config.backup_dir.clear();
    chunkdb::CatalogConfig empty;
    empty.data_dir = room.path();
    empty.maintenance_workers = 1U;
    const auto audit = engine_config.audit;
    const auto engine = std::make_shared<chunkdb::CommandEngine>(std::move(engine_config),
        std::make_shared<chunkdb::TableCatalog>(std::move(empty)));
    chunkdb::ChunkServer server(config, engine, tls, tls_files);
    chunkdb::ReplicationPeerClient peers(credentials);
    chunkdb::ReplicationJoin join(root, request,
        [&](const std::string& endpoint, const chunkdb::ReplicationJoinRequest& asked, std::stop_token stop) {
            return peers.Join(endpoint, asked, std::move(stop));
        });
    bool create = false;
    std::exception_ptr failure;
    std::atomic<bool> chosen{false};
    {
        const std::jthread chooser([&](std::stop_token stop) {
            try {
                create = waiting->AwaitCreate([&](const std::string& endpoint, std::stop_token asked) {
                    return peers.Probe(endpoint, std::move(asked));
                }, stop, std::chrono::milliseconds(1000), &join);
            } catch (const std::exception&) {
                failure = std::current_exception();
            }
            chosen.store(true);
        });
        Serve(server, audit, config.tls_enabled, [&] { return chosen.load(); }, [&] {
            (void)phase.Set(waiting->joining() ? chunkdb::ServerPhase::kJoining : chunkdb::ServerPhase::kWaiting);
            return false;
        });
    }
    if (g_shutdown_requested.load()) return false;
    if (failure) {
        // The directory is refused, so it stays as it was.
        phase.Discard();
        std::rethrow_exception(failure);
    }
    config.port = server.port();
    return create;
}

std::vector<std::string> SplitList(const std::string& text) {
    std::vector<std::string> items;
    for (std::size_t start = 0U; start <= text.size();) {
        const auto end = std::min(text.find(',', start), text.size());
        if (end == start) throw std::invalid_argument("--replication-peers has an empty endpoint");
        items.push_back(text.substr(start, end - start));
        start = end + 1U;
    }
    return items;
}

void PrintUsage() {
    std::cout
        << "Usage: chunkdb_server [options]\n"
        << "  --host <host>\n"
        << "  --port <port>\n"
        << "  --workers <n>\n"
        << "  --worker-recv-spin-us <us>\n"
        << "  --client-io-timeout-ms <ms>\n"
        << "  --idle-connection-timeout-ms <ms>\n"
        << "  --statement-timeout-ms <ms>\n"
        << "  --max-pending-clients <n>\n"
        << "  --max-handshakes-per-ip <n>\n"
        << "  --max-line-bytes <n>\n"
        << "  --max-unparsed-parameter-bytes <n>\n"
        << "  --max-area-chunks <n>\n"
        << "  --max-area-response-bytes <n>\n"
        << "  --txn-max-written-chunks <n>\n"
        << "  --txn-max-read-chunks <n>\n"
        << "  --txn-max-duration-ms <ms>\n"
        << "  --txn-max-bytes <n>\n"
        << "  --txn-total-bytes <n>\n"
        << "  --feed-buffer-bytes <n>\n"
        << "  --feed-linger-ms <ms>\n"
        << "  --tcp-keepalive-ms <ms>\n"
        << "  --feed-progress-ms <ms>\n"
        << "  --max-watches <n>\n"
        << "  --slot-max-bytes <n>\n"
        << "  --slot-sync-ms <ms>\n"
        << "      Durable slot frontier interval (default 5 for native fsync-wal tables,\n"
        << "      100 otherwise).\n"
        << "  --txn-history-bytes <n>\n"
        << "      Transactions: how long one stays open (5000), the bytes of the\n"
        << "      chunks one writes (16 MiB) and all open ones write (256 MiB), and\n"
        << "      the bytes per table of chunk states kept for them (64 MiB).\n"
        << "  --request-id-window-ms <ms>\n"
        << "  --request-id-max-bytes <n>\n"
        << "      Writes with an ID: how long their results stay known (600000) and the\n"
        << "      bytes all results take (64 MiB); the oldest leave first.\n"
        << "  --cache-max-bytes <n>\n"
        << "  --feed-total-bytes <n>\n"
        << "  --txn-history-total-bytes <n>\n"
        << "      Byte limits across all tables of cached chunks, live feed buffers and\n"
        << "      chunk states kept for transactions; 0 (default) sets no limit.\n"
        << "  --min-free-disk-bytes <n>\n"
        << "  --disk-check-ms <ms>\n"
        << "      Refuse data writes with DISK_FULL while the data directory's file system\n"
        << "      has fewer bytes available (0, default: off), checked every 1000 ms.\n"
        << "  --log-level <info|warn|error>\n"
        << "  --audit-log <path>\n"
        << "      Logins and administrative statements as JSON Lines; SIGHUP reopens the file.\n"
        << "  --slow-statement-ms <ms>\n"
        << "      Log statements slower than this at WARN; 0 (default) logs none.\n"
        << "  --auth-max-failures-per-connection <n>\n"
        << "  --auth-ban-failures <n>\n"
        << "  --auth-ban-ms <ms>\n"
        << "      Failed logins that close a connection (5), that ban a source address\n"
        << "      (5; 0 disables bans), and the ban length (1000 ms).\n"
        << "  --auth-channel-binding <allow|require>\n"
        << "      require: only logins bound to their TLS connection; allow (default): also unbound ones.\n"
        << "  --proxy-protocol <off|v2>\n"
        << "      v2: every connection starts with a PROXY protocol v2 header.\n"
        << "  --auth <scram|none>\n"
        << "      scram (default): users log in with a password (SCRAM-SHA-256).\n"
        << "      none: no users, every connection has every right; for local development.\n"
        << "  --admin-user <name>\n"
        << "  --admin-password-file <path>\n"
        << "      The first administrator, created when the data directory has no users\n"
        << "      (also CHUNKDB_ADMIN_USER and CHUNKDB_ADMIN_PASSWORD).\n"
        << "  --data-dir <path>\n"
        << "  --print-replication-genesis\n"
        << "      Settle the catalog baseline, print the stopped directory's genesis SHA-256 and exit.\n"
        << "  --replication-member <id> --replication-endpoint <chunks://host:port/>\n"
        << "      This server in its replication group, and where the others and clients reach it.\n"
        << "  --replication-create\n"
        << "      Make the data directory a new group with this server as its only member. With\n"
        << "      --replication-peers only if no listed server has a group and all of them answer.\n"
        << "  --replication-peers <uri,uri,...>\n"
        << "      Where to look for the group; this server can be in the list.\n"
        << "      A server with an empty directory joins the group that they are in.\n"
        << "  --replication-join-as <voter|learner>\n"
        << "      voter (default): the server asks for a vote when it joins. learner: it asks for none.\n"
        << "  --replication-group <id>\n"
        << "      Accept no other group, and create none.\n"
        << "  --replication-peer-secret-file <path> [--replication-peer-ca-file <path>]\n"
        << "      The members of a group share the secret in the first line.\n"
        << "  --replication-bootstrap <path> --replication-member <id>\n"
        << "      Bootstrap fenced group membership from a checked offline copy.\n"
        << "  --replication-elections <off|on>\n"
        << "      Elect a leader in a bootstrapped group.\n"
        << "  --replication-sync-writes <off|on>\n"
        << "      Take writes on the elected leader and acknowledge them once a majority has them durable. Permanent.\n"
        << "  --replication-quorum-timeout-ms <ms>\n"
        << "      The longest wait of a write for its chunks, and then for the majority (default 5000).\n"
        << "  --replication-handover-ms <ms>\n"
        << "      How long a leader that is told to stop waits until another member leads (default 5000).\n"
        << "      0 stops at once, and a second signal does too.\n"
        << "  --replication-log-retain-bytes <bytes>\n"
        << "      Log entries kept in memory and on disk for members that are away (default 256 MiB).\n"
        << "  --convert-shared-durability-log (with --print-replication-genesis)\n"
        << "      Convert the stopped directory's shared-log tables to native WAL before printing genesis.\n"
        << "  --read-only\n"
        << "      Serve a live directory or a completed backup with data changes disabled.\n"
        << "      A live directory requires a shared serving lease.\n"
        << "  --shared-durability-log | --no-shared-durability-log\n"
        << "      Choose shared durability or native WAL for eligible new fsync-wal tables.\n"
        << "      Shared durability is the default for eligible tables.\n"
        << "  --shared-durability-segment-bytes <n>\n"
        << "      Shared log rotation target and reservation per segment (default 16777216).\n"
        << "  --backup-dir <path>\n"
        << "      BACKUP destinations must be relative to this directory; unset disables BACKUP.\n"
        << "  --archive-dir <path>\n"
        << "  --archive-command <command>\n"
        << "      Copy every sealed WAL segment to this directory, or run the command for\n"
        << "      each file with %p its local path and %f its archive name.\n"
        << "  --archive-interval-ms <n>\n"
        << "      How often every table is sealed and shipped (default 60000).\n"
        << "  --archive-retention-ms <n>\n"
        << "      How long --archive-dir keeps seal records and segments (default 0, all).\n"
        << "  --durability <relaxed|fsync-wal|fsync-checkpoint>\n"
        << "  --checkpoint-updates <n>\n"
        << "  --checkpoint-wal-bytes <n>\n"
        << "  --wal-group-commit-updates <n>\n"
        << "  --checkpoint-compression <none|zrle>\n"
        << "      Options of tables this server creates. A given flag must also\n"
        << "      match the options every existing table stores, otherwise the\n"
        << "      server does not start; change a table with ALTER TABLE ... SET.\n"
        << "  --max-loaded-chunks <n>\n"
        << "  --max-open-wal-streams <n>\n"
        << "  --background-maintenance\n"
        << "  --foreground-relaxed-checkpoints\n"
        << "      Run due relaxed checkpoints on the calling thread. Default: background.\n"
        << "  --maintenance-workers <n>\n"
        << "  --background-checkpoint-queue-limit <n>\n"
        << "  --listen-uri <chunk://host:port/>\n"
        << "  --tls-cert <path-to-cert.pem>\n"
        << "  --tls-key <path-to-key.pem>\n"
        << "  --tls-min-version <1.2|1.3>\n"
        << "      Lowest TLS version accepted (1.2). The server takes a renewed certificate\n"
        << "      and key from their files by itself; RELOAD TLS, or SIGHUP outside Windows, at once.\n";
}

}  // namespace

int main(int argc, char** argv) {
    chunkdb::LogLevel log_level = chunkdb::LogLevel::kInfo;
    try {
        chunkdb::ServerConfig server_config;
        chunkdb::StoreConfig store_config;
        chunkdb::WalArchiveConfig wal_archive;
        std::filesystem::path replication_bootstrap;
        chunkdb::ReplicationStartupRequest replication;
        chunkdb::ReplicationPeerCredentials peer_credentials;
        std::string peer_secret_file;
        bool elections = false;
        bool sync_writes = false;
        chunkdb::ReplicationWriteOptions write_options;
        std::chrono::milliseconds handover{5000};
        bool print_replication_genesis = false;
        bool convert_shared_logs = false;
        std::optional<bool> shared_durability_log_for_new_tables;
        chunkdb::EngineConfig engine_config;
        std::uint64_t min_free_disk_bytes = 0U;
        std::size_t disk_check_ms = 1000U;
        std::size_t request_id_window_ms = static_cast<std::size_t>(chunkdb::kDefaultRequestIdWindow.count());
        std::size_t request_id_max_bytes = chunkdb::kDefaultRequestIdMaxBytes;

        store_config.data_dir = "data";
        store_config.durability_mode = chunkdb::DurabilityMode::kRelaxed;
        store_config.background_relaxed_checkpoints = true;
        store_config.checkpoint_update_interval = 256;
        store_config.checkpoint_wal_bytes = 1024 * 1024;

        engine_config.require_auth = true;
        engine_config.max_auth_failures = 5;

        const auto hw_threads = std::thread::hardware_concurrency();
        const bool fallback_worker_count = hw_threads == 0;
        bool workers_overridden = false;
        // Table options given as flags; each must match what every existing
        // table stores (see TableCatalog).
        std::uint32_t option_fields = 0;
        std::string auth_mode = "scram";
        std::optional<std::filesystem::path> audit_log_path;
        std::optional<std::string> admin_user;
        std::optional<std::string> admin_password_file;
        server_config.worker_threads = fallback_worker_count ? 4 : static_cast<std::size_t>(hw_threads);

        constexpr std::size_t kDayMs = 86400000U;
        constexpr auto kMaxIntervalMs = static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max());
        // The server-wide byte budgets use at most 2^60 to leave room for arithmetic.
        constexpr auto kMaxByteBudget = static_cast<std::size_t>(std::min<std::uint64_t>(
            std::numeric_limits<std::size_t>::max(), std::uint64_t{1} << 60U));

        for (int i = 1; i < argc; ++i) {
            const std::string arg = argv[i];
            auto require_value = [&](const char* name) -> std::string {
                if (i + 1 >= argc) {
                    throw std::invalid_argument(std::string("missing value for ") + name);
                }
                ++i;
                return argv[i];
            };

            const auto number = [&](std::size_t min = 1U,
                                    std::size_t max = std::numeric_limits<std::size_t>::max()) {
                return chunkdb::ParseBounded(require_value(arg.c_str()), arg, min, max);
            };
            if (arg == "--host") {
                server_config.host = require_value("--host");
            } else if (arg == "--port") {
                server_config.port = static_cast<std::uint16_t>(number(0U, 65535U));
            } else if (arg == "--workers") {
                server_config.worker_threads = number();
                workers_overridden = true;
            } else if (arg == "--worker-recv-spin-us") {
                server_config.worker_recv_spin_us = number(0U, chunkdb::kMaxReceiveSpinUs);
#ifdef _WIN32
                if (server_config.worker_recv_spin_us != 0U)
                    throw std::invalid_argument("--worker-recv-spin-us requires a POSIX server");
#endif
            } else if (arg == "--client-io-timeout-ms") {
                server_config.client_io_timeout_ms = number(1U, kDayMs);
            } else if (arg == "--idle-connection-timeout-ms") {
                server_config.idle_connection_timeout_ms = number(1U, kDayMs);
            } else if (arg == "--statement-timeout-ms") {
                server_config.statement_timeout_ms = number(0U, chunkdb::kMaxStatementTimeoutMs);
            } else if (arg == "--max-pending-clients") {
                server_config.max_pending_clients = number();
            } else if (arg == "--feed-buffer-bytes") {
                server_config.feed_buffer_bytes = number();
            } else if (arg == "--tcp-keepalive-ms") {
                server_config.tcp_keepalive_ms = number(1U, chunkdb::server_detail::kMaxTcpKeepaliveMs);
            } else if (arg == "--feed-progress-ms") {
                server_config.feed_progress_ms = number(1U, kMaxIntervalMs);
            } else if (arg == "--feed-linger-ms") {
                server_config.feed_linger_ms = number(0U, kMaxIntervalMs);
            } else if (arg == "--max-watches") {
                server_config.max_watches = number();
            } else if (arg == "--slot-max-bytes") {
                store_config.slot_max_bytes = number();
            } else if (arg == "--slot-sync-ms") {
                store_config.slot_sync_interval = std::chrono::milliseconds(number(1U, kMaxIntervalMs));
                store_config.slot_sync_interval_explicit = true;
            } else if (arg == "--max-handshakes-per-ip") {
                server_config.max_handshakes_per_ip = number(0U);
            } else if (arg == "--max-line-bytes") {
                server_config.max_line_bytes = number(1U, std::numeric_limits<std::size_t>::max() - 4096U);
            } else if (arg == "--max-unparsed-parameter-bytes") {
                server_config.max_unparsed_parameter_bytes = number();
            } else if (arg == "--max-area-chunks" || arg == "--max-area-response-bytes" ||
                       arg == "--txn-max-written-chunks" || arg == "--txn-max-read-chunks") {
                const auto parsed = number();
                if (arg == "--max-area-chunks") store_config.query_limits.max_area_chunks = parsed;
                else if (arg == "--max-area-response-bytes") store_config.query_limits.max_area_response_bytes = parsed;
                else if (arg == "--txn-max-written-chunks") store_config.query_limits.txn_max_written_chunks = parsed;
                else store_config.query_limits.txn_max_read_chunks = parsed;
            } else if (arg == "--txn-max-duration-ms") {
                using MillisecondsRep = std::chrono::milliseconds::rep;
                const auto duration = chunkdb::ParseBounded<std::uint64_t>(
                    require_value(arg.c_str()), arg, 1U, chunkdb::kMaxTxnDuration.count());
                engine_config.txn_max_duration = std::chrono::milliseconds(static_cast<MillisecondsRep>(duration));
            } else if (arg == "--request-id-window-ms") {
                request_id_window_ms = number(1U, kDayMs);
            } else if (arg == "--request-id-max-bytes") {
                request_id_max_bytes = number(65536U, std::size_t{1} << 30U);
            } else if (arg == "--txn-max-bytes") {
                engine_config.txn_max_bytes = number();
            } else if (arg == "--txn-total-bytes") {
                engine_config.txn_total_bytes = number();
            } else if (arg == "--cache-max-bytes" || arg == "--feed-total-bytes" ||
                       arg == "--txn-history-total-bytes" || arg == "--min-free-disk-bytes") {
                const auto parsed = number(0U, kMaxByteBudget);
                if (arg == "--cache-max-bytes") store_config.byte_limits.cache_max_bytes = parsed;
                else if (arg == "--feed-total-bytes") store_config.byte_limits.feed_total_bytes = parsed;
                else if (arg == "--txn-history-total-bytes") store_config.byte_limits.txn_history_total_bytes = parsed;
                else min_free_disk_bytes = parsed;
            } else if (arg == "--disk-check-ms") {
                disk_check_ms = number(1U, kDayMs);
            } else if (arg == "--txn-history-bytes") {
                store_config.txn_history_bytes = number();
            } else if (arg == "--log-level") {
                log_level = chunkdb::ParseLogLevel(require_value("--log-level"));
            } else if (arg == "--audit-log") {
                audit_log_path = require_value("--audit-log");
                if (audit_log_path->empty()) throw std::invalid_argument("--audit-log must not be empty");
            } else if (arg == "--slow-statement-ms") {
                engine_config.slow_statement_ms = number(0U, kDayMs);
            } else if (arg == "--auth-max-failures-per-connection") {
                engine_config.max_auth_failures = number(1U, 1000U);
            } else if (arg == "--auth-ban-failures") {
                engine_config.max_auth_failures_per_ip = number(0U, 1000000U);
            } else if (arg == "--auth-ban-ms") {
                engine_config.auth_failure_ban_ms = number(1U, kDayMs);
            } else if (arg == "--proxy-protocol") {
                const auto mode = require_value("--proxy-protocol");
                if (mode != "off" && mode != "v2") throw std::invalid_argument("--proxy-protocol is off or v2, got " + mode);
                server_config.proxy_protocol_v2 = mode == "v2";
            } else if (arg == "--auth-channel-binding") {
                const auto mode = require_value("--auth-channel-binding");
                if (mode != "allow" && mode != "require") {
                    throw std::invalid_argument("--auth-channel-binding is allow or require, got " + mode);
                }
                engine_config.require_channel_binding = mode == "require";
            } else if (arg == "--auth") {
                auth_mode = require_value("--auth");
                if (auth_mode != "scram" && auth_mode != "none") {
                    throw std::invalid_argument("--auth is scram or none, got " + auth_mode);
                }
            } else if (arg == "--admin-user") {
                admin_user = require_value("--admin-user");
            } else if (arg == "--admin-password-file") {
                admin_password_file = require_value("--admin-password-file");
            } else if (arg == "--data-dir") {
                store_config.data_dir = require_value("--data-dir");
            } else if (arg == "--print-replication-genesis") {
                print_replication_genesis = true;
            } else if (arg == "--replication-bootstrap") {
                replication_bootstrap = require_value("--replication-bootstrap");
                if (replication_bootstrap.empty()) throw std::invalid_argument("--replication-bootstrap must not be empty");
            } else if (arg == "--replication-member") {
                replication.member = require_value("--replication-member");
                if (replication.member.empty()) throw std::invalid_argument("--replication-member must not be empty");
            } else if (arg == "--replication-endpoint") {
                replication.endpoint = require_value("--replication-endpoint");
                if (replication.endpoint.empty()) throw std::invalid_argument("--replication-endpoint must not be empty");
            } else if (arg == "--replication-peers") {
                replication.peers = SplitList(require_value("--replication-peers"));
            } else if (arg == "--replication-create") {
                replication.create = true;
            } else if (arg == "--replication-join-as") {
                const auto mode = require_value("--replication-join-as");
                if (mode != "voter" && mode != "learner")
                    throw std::invalid_argument("--replication-join-as is voter or learner, got " + mode);
                replication.learner = mode == "learner";
            } else if (arg == "--replication-group") {
                replication.group = chunkdb::ParseEpochHex(require_value("--replication-group"));
                if (!replication.group || *replication.group == chunkdb::StoreId{})
                    throw std::invalid_argument("--replication-group takes a group ID of 32 lowercase hexadecimal digits");
            } else if (arg == "--replication-elections") {
                const auto mode = require_value("--replication-elections");
                if (mode != "on" && mode != "off")
                    throw std::invalid_argument("--replication-elections is off or on");
                elections = mode == "on";
            } else if (arg == "--replication-sync-writes") {
                const auto mode = require_value("--replication-sync-writes");
                if (mode != "on" && mode != "off")
                    throw std::invalid_argument("--replication-sync-writes is off or on");
                sync_writes = mode == "on";
            } else if (arg == "--replication-quorum-timeout-ms") {
                write_options.quorum_timeout = std::chrono::milliseconds(number(100U, 60000U));
            } else if (arg == "--replication-handover-ms") {
                handover = std::chrono::milliseconds(number(0U, 60000U));
            } else if (arg == "--replication-log-retain-bytes") {
                write_options.retain_bytes = number(1024U * 1024U);
            } else if (arg == "--replication-peer-secret-file") {
                peer_secret_file = require_value("--replication-peer-secret-file");
                if (peer_secret_file.empty())
                    throw std::invalid_argument("--replication-peer-secret-file must not be empty");
            } else if (arg == "--replication-peer-ca-file") {
                peer_credentials.ca_file = require_value("--replication-peer-ca-file");
                if (peer_credentials.ca_file.empty()) throw std::invalid_argument("--replication-peer-ca-file must not be empty");
            } else if (arg == "--convert-shared-durability-log") {
                convert_shared_logs = true;
            } else if (arg == "--read-only") {
                store_config.access_mode = chunkdb::AccessMode::kReadOnly;
            } else if (arg == "--shared-durability-log") {
                shared_durability_log_for_new_tables = true;
            } else if (arg == "--no-shared-durability-log") {
                shared_durability_log_for_new_tables = false;
            } else if (arg == "--shared-durability-segment-bytes") {
                store_config.shared_durability_segment_bytes = number(chunkdb::kMinSharedDurabilitySegmentBytes,
                    chunkdb::kMaxSharedDurabilitySegmentBytes);
            } else if (arg == "--archive-dir") {
                wal_archive.directory = require_value("--archive-dir");
                if (wal_archive.directory.empty()) throw std::invalid_argument("--archive-dir must not be empty");
            } else if (arg == "--archive-command") {
                wal_archive.command = require_value("--archive-command");
                if (wal_archive.command.empty()) throw std::invalid_argument("--archive-command must not be empty");
            } else if (arg == "--archive-interval-ms") {
                wal_archive.interval = std::chrono::milliseconds(number(100U, kDayMs));
            } else if (arg == "--archive-retention-ms") {
                wal_archive.retention = std::chrono::milliseconds(
                    number(0U, static_cast<std::size_t>(std::numeric_limits<std::int64_t>::max())));
            } else if (arg == "--backup-dir") {
                engine_config.backup_dir = require_value("--backup-dir");
                if (engine_config.backup_dir.empty())
                    throw std::invalid_argument("--backup-dir must not be empty");
            } else if (arg == "--durability") {
                store_config.durability_mode = chunkdb::ParseDurabilityMode(require_value("--durability"));
                option_fields |= chunkdb::kOptionFieldDurabilityMode;
            } else if (arg == "--checkpoint-updates") {
                store_config.checkpoint_update_interval = number();
                option_fields |= chunkdb::kOptionFieldCheckpointUpdates;
            } else if (arg == "--checkpoint-wal-bytes") {
                store_config.checkpoint_wal_bytes = number();
                option_fields |= chunkdb::kOptionFieldCheckpointWalBytes;
            } else if (arg == "--wal-group-commit-updates") {
                store_config.wal_group_commit_updates = number();
                option_fields |= chunkdb::kOptionFieldWalGroupCommitUpdates;
            } else if (arg == "--max-loaded-chunks") {
                store_config.max_loaded_chunks = number();
            } else if (arg == "--max-open-wal-streams") {
                store_config.max_open_wal_streams = number();
            } else if (arg == "--checkpoint-compression") {
                store_config.checkpoint_compression =
                    chunkdb::ParseCheckpointCompression(require_value("--checkpoint-compression"));
                option_fields |= chunkdb::kOptionFieldCheckpointCompression;
            } else if (arg == "--background-maintenance") {
                store_config.background_maintenance = true;
            } else if (arg == "--foreground-relaxed-checkpoints") {
                store_config.background_relaxed_checkpoints = false;
            } else if (arg == "--maintenance-workers") {
                store_config.maintenance_workers = number();
            } else if (arg == "--background-checkpoint-queue-limit") {
                store_config.background_checkpoint_queue_limit = number();
            } else if (arg == "--listen-uri") {
                const auto parsed_uri = chunkdb::ParseConnectionUri(require_value("--listen-uri"), chunkdb::UriUse::kListen);
                server_config.host = parsed_uri.host;
                server_config.port = parsed_uri.port;
                server_config.tls_enabled = parsed_uri.secure;
                if (!parsed_uri.user.empty()) {
                    throw std::invalid_argument(
                        "--listen-uri takes no user: users are created with --admin-user and CREATE USER");
                }
            } else if (arg == "--tls-cert") {
                server_config.tls_cert_path = require_value("--tls-cert");
            } else if (arg == "--tls-key") {
                server_config.tls_key_path = require_value("--tls-key");
            } else if (arg == "--tls-min-version") {
                const auto version = require_value("--tls-min-version");
                if (version == "1.2") server_config.tls_min_version = chunkdb::TlsMinVersion::k1_2;
                else if (version == "1.3") server_config.tls_min_version = chunkdb::TlsMinVersion::k1_3;
                else throw std::invalid_argument("--tls-min-version is 1.2 or 1.3, got " + version);
            } else if (arg == "--help" || arg == "-h") {
                PrintUsage();
                return 0;
            } else {
                throw std::invalid_argument("unknown argument: " + arg);
            }
        }

        chunkdb::SetLogLevel(log_level);

        engine_config.require_auth = auth_mode == "scram";
        if (sync_writes && !elections)
            throw std::invalid_argument("--replication-sync-writes on requires --replication-elections on");
        if (elections && print_replication_genesis)
            throw std::invalid_argument(
                "elections require --replication-peer-secret-file and exclude --print-replication-genesis");
        if (convert_shared_logs && !print_replication_genesis)
            throw std::invalid_argument("--convert-shared-durability-log requires --print-replication-genesis");
        if (convert_shared_logs && store_config.access_mode == chunkdb::AccessMode::kReadOnly)
            throw std::invalid_argument("--convert-shared-durability-log requires write access");
        if (print_replication_genesis) {
            if (!replication_bootstrap.empty() || replication.given())
                throw std::invalid_argument("print the replication genesis before specifying bootstrap flags");
            chunkdb::SetLogSink([](const std::string& line) { std::cerr << line << '\n'; });
            const auto digest = chunkdb::PrintReplicationGenesis(store_config.data_dir, convert_shared_logs);
            std::cout << digest << '\n';
            return 0;
        }
        // The first administrator, used only when the data directory has no
        // users yet.
        std::optional<chunkdb::FirstAdministrator> first_admin;
        const bool read_only = store_config.access_mode == chunkdb::AccessMode::kReadOnly;
        if (read_only && engine_config.require_auth &&
            !std::filesystem::exists(store_config.data_dir / chunkdb::kUsersFileName)) {
            throw std::invalid_argument(
                "the data directory has no users and --read-only does not create the first administrator; run "
                "with --auth none");
        }
        if (!read_only && engine_config.require_auth &&
            !std::filesystem::exists(store_config.data_dir / chunkdb::kUsersFileName)) {
            const char* env_user = std::getenv("CHUNKDB_ADMIN_USER");
            const char* env_password = std::getenv("CHUNKDB_ADMIN_PASSWORD");
            std::optional<std::string> user = admin_user;
            if (!user.has_value() && env_user != nullptr && env_user[0] != '\0') {
                user = env_user;
            }
            std::optional<std::string> password;
            if (admin_password_file.has_value()) {
                password = chunkdb::ReadFirstLineSecret(*admin_password_file, "admin password");
            } else if (env_password != nullptr && env_password[0] != '\0') {
                password = env_password;
            }
            if (user.has_value() != password.has_value()) {
                throw std::invalid_argument(
                    "the first administrator needs both a user (--admin-user or CHUNKDB_ADMIN_USER) and a "
                    "password (--admin-password-file or CHUNKDB_ADMIN_PASSWORD)");
            }
            if (user.has_value()) {
                first_admin = std::make_pair(
                    *user,
                    chunkdb::scram::MakeVerifier(*password, chunkdb::crypto::RandomBytes(16), chunkdb::scram::kMinIterations));
            }
        }

        if (fallback_worker_count && !workers_overridden) {
            chunkdb::LogMessage(
                chunkdb::LogLevel::kWarn,
                chunkdb::LogComponent::kServer,
                "worker thread count fallback applied",
                {{"workers", "4"}});
        }

        if (!engine_config.require_auth && !chunkdb::server_detail::IsLoopbackHost(server_config.host)) {
            chunkdb::LogMessage(
                chunkdb::LogLevel::kWarn,
                chunkdb::LogComponent::kServer,
                "authentication disabled on non-loopback bind address",
                {
                    {"host", server_config.host},
                    {"port", std::to_string(server_config.port)},
                });
        }

        if (!server_config.tls_enabled && !chunkdb::server_detail::IsLoopbackHost(server_config.host)) {
            // SCRAM keeps passwords off the wire, but values and statements
            // travel in the clear (docs/design/USERS_DESIGN.md).
            chunkdb::LogMessage(
                chunkdb::LogLevel::kWarn,
                chunkdb::LogComponent::kServer,
                "listening beyond localhost without TLS: data and statements travel unencrypted; set --tls-cert "
                "and --tls-key",
                {
                    {"host", server_config.host},
                    {"port", std::to_string(server_config.port)},
                });
        }

        if (engine_config.require_channel_binding && (!engine_config.require_auth || !server_config.tls_enabled)) {
            throw std::invalid_argument(
                "--auth-channel-binding require needs users (--auth scram) and TLS (a chunks:// listen URI): a login "
                "is bound to the TLS connection it is made on");
        }

        if (server_config.tls_enabled &&
            (server_config.tls_cert_path.empty() || server_config.tls_key_path.empty())) {
            throw std::invalid_argument(
                "TLS is enabled (chunks://) but --tls-cert/--tls-key are missing; set both flags to readable PEM certificate and private key files");
        }

        const auto with_directory_hint = [&](const auto& open) {
            try {
                return open();
            } catch (const chunkdb::StartupStoppedError&) {
                throw;
            } catch (const std::exception& error) {
                const std::string detail(error.what());
                const auto hint = read_only
                    ? "; --read-only opens an initialized data directory or a completed backup, and a directory that "
                      "needs recovery only after a start without --read-only"
                    : "; check --data-dir and its mount/permissions; new data needs a writable empty directory, and existing data must use this storage format";
                throw std::runtime_error(detail + hint);
            }
        };
        // Without a bootstrap file the directory itself says that it is a member,
        // and then it has elections and synchronous writes.
        chunkdb::ReplicationDirectoryState group_directory;
        if (!replication_bootstrap.empty()) {
            if (!replication.endpoint.empty() || !replication.peers.empty() || replication.create || replication.group ||
                replication.learner)
                throw std::invalid_argument("--replication-bootstrap takes only --replication-member beside it");
        } else if (read_only) {
            if (replication.given()) throw std::invalid_argument("a member of a replication group needs write access");
        } else {
            group_directory = with_directory_hint(
                [&] { return chunkdb::InspectReplicationDirectory(store_config.data_dir); });
            chunkdb::CheckReplicationStartup(replication, group_directory);
            if (group_directory.join && !group_directory.membership) {
                // There was a group, so this server makes none beside it.
                replication.create = false;
                if (!replication.group) replication.group = group_directory.join->group;
            }
        }
        const bool enter_group = !group_directory.membership && replication_bootstrap.empty() && replication.given();
        if (enter_group || group_directory.created()) {
            if (peer_secret_file.empty())
                throw std::invalid_argument("a member of a replication group needs --replication-peer-secret-file");
            if (wal_archive.enabled())
                throw std::invalid_argument("a member of a replication group cannot archive its WAL; start it without "
                    "--archive-dir and --archive-command");
            elections = true;
            sync_writes = true;
        }
        if (enter_group && replication.create && !group_directory.users && !first_admin)
            throw std::invalid_argument("--replication-create needs the first administrator, because this directory has "
                "no users: set --admin-user and --admin-password-file, or CHUNKDB_ADMIN_USER and CHUNKDB_ADMIN_PASSWORD");
        if (elections) {
            if (peer_secret_file.empty())
                throw std::invalid_argument(
                    "elections require --replication-peer-secret-file and exclude --print-replication-genesis");
            peer_credentials.secret = std::make_shared<const chunkdb::PeerSecret>(peer_secret_file);
            engine_config.peer_secret = peer_credentials.secret;
        } else if (!peer_secret_file.empty() || !peer_credentials.ca_file.empty()) {
            throw std::invalid_argument(
                "--replication-peer-secret-file and --replication-peer-ca-file require --replication-elections on, or a "
                "server that is or becomes a member of a replication group");
        }

        std::string build_type = "unknown";
#ifdef CHUNKDB_BUILD_TYPE_STR
        build_type = CHUNKDB_BUILD_TYPE_STR;
#endif
        std::string version = "unknown";
#ifdef CHUNKDB_VERSION_STR
        version = CHUNKDB_VERSION_STR;
#endif

#ifndef _WIN32
        // Reserve headroom for other descriptors when sizing the WAL stream
        // pool and the worker queue. The queue holds statements and does not
        // bound the number of open client sockets.
        {
            struct rlimit fd_limit {};
            if (getrlimit(RLIMIT_NOFILE, &fd_limit) == 0 &&
                fd_limit.rlim_cur != RLIM_INFINITY) {
                const std::size_t rlimit_soft =
                    static_cast<std::size_t>(fd_limit.rlim_cur);

                // stdin/stdout/stderr + listening socket + process lock file
                constexpr std::size_t kSystemFds = 8;

                if (rlimit_soft <= kSystemFds) {
                    throw std::runtime_error(
                        "RLIMIT_NOFILE is too small to run the server (soft=" +
                        std::to_string(rlimit_soft) + ")");
                }

                const std::size_t usable = rlimit_soft - kSystemFds;

                // Give WAL streams half the usable budget, capped at what was
                // configured. Use the rest as a heuristic for sizing the worker queue.
                const std::size_t wal_cap =
                    std::min(store_config.max_open_wal_streams, usable / 2);
                const std::size_t worker_budget =
                    usable > wal_cap ? usable - wal_cap : 0;
                const std::size_t max_pending_cap =
                    worker_budget > server_config.worker_threads
                        ? worker_budget - server_config.worker_threads
                        : 1;

                bool adjusted = false;
                if (store_config.max_open_wal_streams > wal_cap) {
                    store_config.max_open_wal_streams = wal_cap;
                    adjusted = true;
                }
                if (server_config.max_pending_clients > max_pending_cap) {
                    server_config.max_pending_clients = max_pending_cap;
                    adjusted = true;
                }

                if (adjusted) {
                    chunkdb::LogMessage(
                        chunkdb::LogLevel::kWarn,
                        chunkdb::LogComponent::kServer,
                        "WAL stream and worker queue limits sized using RLIMIT_NOFILE",
                        {
                            {"rlimit_nofile_soft", std::to_string(rlimit_soft)},
                            {"max_open_wal_streams",
                             std::to_string(store_config.max_open_wal_streams)},
                            {"max_pending_clients",
                             std::to_string(server_config.max_pending_clients)},
                            {"tip", "raise 'ulimit -n' to increase these limits"},
                        });
                }
            }
        }
#endif

        chunkdb::LogServerStartupContext(
            version,
            build_type,
            server_config,
            store_config);

        auto catalog_config = chunkdb::CatalogConfigFromStoreConfig(store_config, option_fields);
        catalog_config.prime_relaxed_clock = true;
        if (shared_durability_log_for_new_tables.has_value())
            catalog_config.shared_durability_log_for_new_tables = *shared_durability_log_for_new_tables;
        catalog_config.feed_buffer_bytes = server_config.feed_buffer_bytes;
        catalog_config.feed_linger = std::chrono::milliseconds(server_config.feed_linger_ms);
        catalog_config.min_free_disk_bytes = min_free_disk_bytes;
        catalog_config.disk_check_interval = std::chrono::milliseconds(disk_check_ms);
        catalog_config.request_id_window = std::chrono::milliseconds(request_id_window_ms);
        catalog_config.request_id_max_bytes = request_id_max_bytes;
        catalog_config.wal_archive = wal_archive;
        if (!replication_bootstrap.empty()) {
            catalog_config.replication_bootstrap = std::move(replication_bootstrap);
            catalog_config.replication_member = replication.member;
        }
        if (elections) catalog_config.replication_elections = std::make_shared<chunkdb::ReplicationElectionOptions>();
        if (sync_writes)
            catalog_config.replication_sync_writes = std::make_shared<const chunkdb::ReplicationWriteOptions>(write_options);
        chunkdb::ServerPhaseFile phase(store_config.data_dir);
        std::shared_ptr<ssl_ctx_st> prepared_tls;
        std::string prepared_files;
        catalog_config.replication_transport_check = [&] {
            if (!engine_config.require_auth || !server_config.tls_enabled)
                throw std::invalid_argument("managed replication requires SCRAM authentication and a TLS listener");
#ifdef CHUNKDB_WITH_OPENSSL
            prepared_files = chunkdb::server_detail::TlsFiles(server_config);
            prepared_tls = std::shared_ptr<SSL_CTX>(chunkdb::server_detail::BuildTlsContext(server_config), SSL_CTX_free);
#else
            throw std::invalid_argument("managed replication requires a server built with TLS");
#endif
        };
        engine_config.server_version = version;
        engine_config.max_line_bytes = server_config.max_line_bytes;
        if (enter_group || group_directory.unfinished) {
            // Before the directory changes, as for every other member.
            catalog_config.replication_transport_check();
            // From here to the end one set of handlers. The default action would
            // miss a signal between two servers as the first process of a container.
            HandleSignals(true);
            if (enter_group && !chunkdb::OtherReplicationPeers(replication).empty()) {
                if (audit_log_path.has_value()) engine_config.audit = std::make_shared<chunkdb::AuditLog>(*audit_log_path);
                if (!AwaitReplicationGroup(replication, store_config.data_dir, server_config, engine_config, first_admin,
                        peer_credentials, prepared_tls, prepared_files, phase))
                    return 0;
                group_directory = chunkdb::InspectReplicationDirectory(store_config.data_dir);
            }
#ifndef _WIN32
            if (chunkdb::ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TERMINATE_BEFORE_REPLICATION_CREATE_ONCE"))
                (void)std::raise(SIGTERM);
#endif
            if (g_shutdown_requested.load()) return 0;
            // Either runs to its end or a crash, and leaves a directory that the
            // next start takes.
            if (group_directory.join) {
                chunkdb::FinishReplicationJoin(store_config.data_dir);
            } else {
                chunkdb::CreateReplicationGroup(catalog_config, first_admin, replication,
                    [&phase] { (void)phase.Set(chunkdb::ServerPhase::kConverting); });
            }
            if (g_shutdown_requested.load()) return 0;
        }
        const auto catalog = with_directory_hint([&] {
            // The log of a member can make its start long. The first process of a
            // container has no default action of a signal, so the start looks for
            // one by itself.
            std::stop_source stopped;
            std::jthread signal_watcher;
            if (sync_writes) {
                HandleSignals(true);
                catalog_config.startup_stop = stopped.get_token();
                signal_watcher = std::jthread([&stopped](std::stop_token opened) {
                    std::mutex mutex;
                    std::condition_variable_any end;
                    std::unique_lock lock(mutex);
                    while (!opened.stop_requested() && !g_shutdown_requested.load())
                        (void)end.wait_for(lock, opened, std::chrono::milliseconds(50), [] { return false; });
                    if (!opened.stop_requested()) (void)stopped.request_stop();
                });
            }
            return std::make_shared<chunkdb::TableCatalog>(std::move(catalog_config));
        });
        if (const auto* group = catalog->replication_group(); group && group->joining.load()) {
            // The users of the group come with the first copy of its directory.
            engine_config.users =
                std::make_shared<chunkdb::UserRegistry>(store_config.data_dir, UsersInMemory(first_admin));
        } else if (engine_config.require_auth) {
            const auto secret_bytes = chunkdb::crypto::RandomBytes(32);
            std::array<std::uint8_t, 32> secret{};
            std::copy(secret_bytes.begin(), secret_bytes.end(), secret.begin());
            engine_config.users =
                std::make_shared<chunkdb::UserRegistry>(store_config.data_dir, std::move(first_admin), secret,
                    catalog->access_mode() == chunkdb::AccessMode::kReadOnly);
        }
        if (audit_log_path.has_value() && !engine_config.audit) {
            engine_config.audit = std::make_shared<chunkdb::AuditLog>(*audit_log_path);
        }
        const auto audit = engine_config.audit;
        auto engine = std::make_shared<chunkdb::CommandEngine>(engine_config, catalog);
        chunkdb::ChunkServer server(server_config, engine, std::move(prepared_tls), std::move(prepared_files));

        const bool tls_enabled = server_config.tls_enabled;
        HandleSignals(tls_enabled || audit != nullptr);
        std::atomic<bool> install_failed{false};
        std::vector<std::jthread> election_workers;
        auto* const replicated_writes = elections ? catalog->replication_group()->writes.get() : nullptr;
        if (replicated_writes) replicated_writes->Start();
        if (elections)
            election_workers = chunkdb::StartElectionWorkers(*catalog->replication_group(), peer_credentials, store_config.data_dir,
                [&](const auto& source, auto& snapshot, const auto& stage) {
                    try {
                        catalog->InstallElectionDirectory(source, snapshot, stage);
                    } catch (const std::exception&) {
                        // Statements are fenced now. Only a restart recovers.
                        if (catalog->replication_group()->RecoveryRequired()) {
                            install_failed.store(true);
                            g_shutdown_requested.store(true);
                        }
                        throw;
                    }
                }, replication.peers);
        const auto* const group = catalog->replication_group();
        const auto report = [&] {
            // It has no writer lock and no phase but this one. The check asks its port.
            if (read_only) return true;
            if (server.port() == 0U) return false;
            const auto now = group ? chunkdb::GroupPhase(*group) : chunkdb::ServerPhase::kServing;
            const bool started = !group || now == chunkdb::ServerPhase::kCaughtUp;
            return phase.Set(now, started) && started;
        };
        // A member that cannot store or apply a committed write is out of the group. A
        // restart applies its log again.
        BeforeStop before_stop;
        if (replicated_writes && handover.count() != 0) {
            before_stop.limit = handover;
            before_stop.run = [&](std::stop_token stop) { replicated_writes->LeaveLeadership(handover, std::move(stop)); };
        }
        Serve(server, audit, tls_enabled, [&] { return replicated_writes && replicated_writes->Failed(); }, report, before_stop);
        for (auto& worker : election_workers) worker.request_stop();
        election_workers.clear();
        return install_failed.load() || (replicated_writes && replicated_writes->Failed()) ? 1 : 0;
    } catch (const chunkdb::StartupStoppedError& stopped) {
        chunkdb::LogMessage(chunkdb::LogLevel::kInfo, chunkdb::LogComponent::kServer, stopped.what());
        return 0;
    } catch (const std::exception& e) {
        chunkdb::SetLogLevel(log_level);
        chunkdb::LogMessage(
            chunkdb::LogLevel::kError,
            chunkdb::LogComponent::kServer,
            "fatal startup error",
            {{"error", e.what()}});
        return 1;
    }
}
