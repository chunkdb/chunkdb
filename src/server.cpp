#include "chunkdb/server.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <csignal>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <optional>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <netinet/tcp.h>
#include <unistd.h>
#endif

#ifdef CHUNKDB_WITH_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#endif

#include <climits>

#include "server_socket.hpp"
#include "server_poller.hpp"
#include "server_tls.hpp"
#include "server_feed.hpp"
#include "server_idle.hpp"
#include "server_request_timing.hpp"
#include "statement_control.hpp"
#include "user_registry.hpp"

namespace chunkdb {

using namespace server_detail;

struct ChunkServer::Listener {
    explicit Listener(ChunkServer& owner)
        : server(owner), socket(CreateListenSocket(owner.config_.host, owner.config_.port)) {}
    ~Listener() {
        {
            std::lock_guard lock(server.lifecycle_mutex_);
            if (server.listener_poller_ == &poller) server.listener_poller_ = nullptr;
        }
        CloseSocket(socket);
    }

    ChunkServer& server;
    SocketPoller poller{1U};
    const SocketHandle socket;
};

void SetServerSocketConfigFailpointForTests(
    std::size_t send_failures,
    std::size_t nonblocking_failures) noexcept {
    g_test_send_timeout_config_failures.store(send_failures, std::memory_order_relaxed);
    g_test_nonblocking_config_failures.store(nonblocking_failures, std::memory_order_relaxed);
}

void ResetServerTimeoutConfigCountersForTests() noexcept {
    g_test_recv_timeout_config_calls.store(0, std::memory_order_relaxed);
}

std::uint64_t ServerRecvTimeoutConfigCallsForTests() noexcept {
    return g_test_recv_timeout_config_calls.load(std::memory_order_relaxed);
}

ChunkServer::ChunkServer(ServerConfig config, std::shared_ptr<CommandEngine> engine,
    std::shared_ptr<ssl_ctx_st> prepared_tls, std::string prepared_files)
    : config_(std::move(config)),
      engine_(std::move(engine)),
      shared_worker_queue_(config_.tls_enabled || (config_.request_timing && config_.request_timing->FifoDispatch())),
      running_(false) {
    if (!engine_) {
        throw std::invalid_argument("engine must not be null");
    }
    if ((engine_->catalog_->replication_group() || engine_->config_.waiting) && (!engine_->config_.require_auth || !config_.tls_enabled))
        throw std::invalid_argument("managed replication requires SCRAM authentication and a TLS listener");
    if (config_.max_line_bytes == 0) {
        throw std::invalid_argument("max_line_bytes must be > 0");
    }
    if (config_.max_line_bytes > std::numeric_limits<std::size_t>::max() - 4096U)
        throw std::invalid_argument("max_line_bytes exceeds the input byte budget range");
    if (config_.worker_threads == 0) {
        throw std::invalid_argument("worker_threads must be > 0");
    }

    if (config_.worker_recv_spin_us > kMaxReceiveSpinUs)
        throw std::invalid_argument("worker_recv_spin_us exceeds 200");
#ifdef _WIN32
    if (config_.worker_recv_spin_us != 0U)
        throw std::invalid_argument("worker receive spin requires a POSIX server");
#endif

    // Deadlines are steady_clock time points; a day keeps them far from
    // overflow on every platform.
    constexpr std::size_t kMaxTimeoutMs = 24U * 60U * 60U * 1000U;
    if (config_.client_io_timeout_ms == 0 || config_.client_io_timeout_ms > kMaxTimeoutMs) {
        throw std::invalid_argument("client_io_timeout_ms must be between 1 and 86400000");
    }
    if (config_.idle_connection_timeout_ms == 0 || config_.idle_connection_timeout_ms > kMaxTimeoutMs) {
        throw std::invalid_argument("idle_connection_timeout_ms must be between 1 and 86400000");
    }
    if (config_.statement_timeout_ms > StatementControl::kMaxTimeoutMs)
        throw std::invalid_argument("statement_timeout_ms must be between 0 and 86400000");
    if (config_.feed_progress_ms == 0 || config_.feed_progress_ms > static_cast<std::size_t>(INT_MAX)) {
        throw std::invalid_argument("feed_progress_ms must be between 1 and 2147483647");
    }
    if (config_.tcp_keepalive_ms == 0 || config_.tcp_keepalive_ms > kMaxTcpKeepaliveMs) {
        throw std::invalid_argument("tcp_keepalive_ms must be between 1 and 32767000");
    }
    if (config_.feed_buffer_bytes == 0 || config_.max_watches == 0) {
        throw std::invalid_argument("feed_buffer_bytes and max_watches must be positive");
    }
    if (config_.max_pending_clients == 0) {
        throw std::invalid_argument("max_pending_clients must be > 0");
    }

#ifndef CHUNKDB_WITH_OPENSSL
    (void)prepared_tls;
    (void)prepared_files;
    if (config_.tls_enabled) {
        throw std::invalid_argument("TLS requested but build does not include OpenSSL");
    }
#else
    if (config_.tls_enabled) {
        if (config_.tls_cert_path.empty() || config_.tls_key_path.empty()) {
            throw std::invalid_argument("TLS requires both tls_cert_path and tls_key_path; set --tls-cert and --tls-key to readable PEM files");
        }

        SSL_load_error_strings();
        OpenSSL_add_ssl_algorithms();

        tls_files_ = prepared_tls ? std::move(prepared_files) : TlsFiles(config_);
        tls_context_ = prepared_tls ? std::move(prepared_tls) :
            std::shared_ptr<SSL_CTX>(BuildTlsContext(config_), SSL_CTX_free);
        engine_->SetTlsReload([this] { ReloadTls(); });
    }
#endif
}

ChunkServer::~ChunkServer() {
#ifdef CHUNKDB_WITH_OPENSSL
    // Waits for a RELOAD TLS in progress, and refuses later ones.
    if (config_.tls_enabled) engine_->SetTlsReload(nullptr);
#endif
    Stop();
}

void ChunkServer::ReloadTls() {
#ifndef CHUNKDB_WITH_OPENSSL
    throw std::invalid_argument("this server has no TLS listener to reload");
#else
    if (!config_.tls_enabled) {
        throw std::invalid_argument("this server has no TLS listener to reload");
    }
    const std::lock_guard reload(tls_reload_mutex_);
    LoadTls(/*once=*/false);
#endif
}

void ChunkServer::ReloadChangedTls() {
#ifdef CHUNKDB_WITH_OPENSSL
    if (!config_.tls_enabled) return;
    const std::lock_guard reload(tls_reload_mutex_);
    const auto files = TlsFiles(config_);
    const bool settled = std::exchange(tls_files_seen_, files) == files;
    if (files == tls_files_) {
        tls_refusal_.clear();
        return;
    }
    if (!settled) return;
    try {
        LoadTls(/*once=*/true);
    } catch (const std::invalid_argument&) {
        // LoadTls logged why; the current certificate stays.
    }
#endif
}

#ifdef CHUNKDB_WITH_OPENSSL
void ChunkServer::LoadTls(bool once) {
    // Before the files are read, so that a change meanwhile is seen as one.
    auto files = TlsFiles(config_);
    std::shared_ptr<SSL_CTX> next;
    try {
        next = std::shared_ptr<SSL_CTX>(BuildTlsContext(config_), SSL_CTX_free);
    } catch (const std::exception& error) {
        const bool known = std::exchange(tls_refusal_, error.what()) == error.what();
        if (!once || !known)
            LogMessage(LogLevel::kError, LogComponent::kServer, "TLS reload failed; the current certificate stays in use", {
                {"cert", config_.tls_cert_path}, {"key", config_.tls_key_path}, {"error", error.what()},
            });
        throw std::invalid_argument(std::string("TLS reload failed; the current certificate stays in use: ") +
                                    error.what());
    }
    {
        std::lock_guard lock(tls_context_mutex_);
        EnterStatementDecision();
        tls_context_.swap(next);
    }
    tls_files_ = std::move(files);
    tls_refusal_.clear();
    // Open sessions hold their own reference to the previous context.
    next.reset();
    LogMessage(LogLevel::kInfo, LogComponent::kServer, "TLS certificate reloaded", {
        {"cert", config_.tls_cert_path}, {"key", config_.tls_key_path},
    });
}
#endif

std::shared_ptr<FeedIo> ChunkServer::FeedIoHandle() {
    std::lock_guard lock(lifecycle_mutex_);
    return feed_io_;
}

std::shared_ptr<IdleIo> ChunkServer::IdleIoHandle() {
    std::lock_guard lock(lifecycle_mutex_);
    return idle_io_;
}

void ChunkServer::StartWorkers() {
    auto io = std::make_shared<FeedIo>(*this);
    auto idle = std::make_shared<IdleIo>(*this);
    { std::lock_guard lock(lifecycle_mutex_); feed_io_ = io; idle_io_ = idle; }
    if (const auto& users = engine_->users())
        users_changed_ = users->OnChange([weak = std::weak_ptr<FeedIo>(io)] {
            if (auto feed = weak.lock()) feed->WakePoll();
        });
    {
        std::vector<std::shared_ptr<WorkerState>> states;
        for (std::size_t i = 0; i < config_.worker_threads; ++i) {
            auto worker = std::make_shared<WorkerState>();
            if (config_.tls_enabled) worker->input_poller.emplace(1U);
            states.push_back(std::move(worker));
        }
        std::lock_guard lock(pending_clients_mutex_);
        if (config_.tls_enabled || config_.worker_threads > 1U) input_waiters_.reserve(states.size());
        if (!shared_worker_queue_) parked_workers_.reserve(states.size());
        worker_states_ = std::move(states);
        free_workers_ = config_.worker_threads;
        PublishWorkerAvailabilityLocked();
    }
    io->Start();
    idle->Start();
    auto index_worker = std::make_shared<WorkerState>();
    index_build_worker_ = std::thread([this, index_worker] { IndexBuildWorkerLoop(*index_worker); });
    workers_.reserve(config_.worker_threads);
    for (std::size_t i = 0; i < config_.worker_threads; ++i) {
        workers_.emplace_back(&ChunkServer::WorkerLoop, this, i);
    }
}

void ChunkServer::JoinWorkers() {
    if (auto io = FeedIoHandle()) io->Stop();
    if (auto io = IdleIoHandle()) io->Stop();
    if (index_build_worker_.joinable()) index_build_worker_.join();
    for (auto& worker : peer_workers_) worker.join();
    peer_workers_.clear();
    for (std::size_t index = 0U; index < workers_.size(); ++index) {
        auto& worker = workers_[index];
        if (worker.joinable()) {
            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeWorkerJoin, index);
            worker.join();
            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterWorkerJoin, index);
        }
    }
    workers_.clear();
    {
        std::lock_guard lock(pending_clients_mutex_);
        parked_workers_.clear();
        worker_states_.clear();
    }
    users_changed_.reset();
    { std::lock_guard lock(lifecycle_mutex_); feed_io_.reset(); idle_io_.reset(); }
}

void ChunkServer::Run() {
    const auto run_started = std::chrono::steady_clock::now();
    const auto note_run_failed = [this] {
        { std::lock_guard lock(lifecycle_mutex_); run_failed_ = true; }
        listening_cv_.notify_all();
    };
    { std::lock_guard lock(lifecycle_mutex_); run_failed_ = false; }
#ifndef _WIN32
    // A write to a connection the peer has reset raises SIGPIPE, whose
    // default action ends the process; TLS writes go through OpenSSL's
    // write(), which takes no flag against it. Ignored unless the embedding
    // program already chose a disposition.
    struct sigaction sigpipe_action {};
    if (sigaction(SIGPIPE, nullptr, &sigpipe_action) == 0 && sigpipe_action.sa_handler == SIG_DFL) {
        std::signal(SIGPIPE, SIG_IGN);
    }
#endif
#ifdef _WIN32
    WSADATA wsa_data;
    if (WSAStartup(MAKEWORD(2, 2), &wsa_data) != 0) {
        LogMessage(
            LogLevel::kError,
            LogComponent::kServer,
            "server runtime initialization failed",
            {{"error", "WSAStartup failed"}});
        note_run_failed();
        throw std::runtime_error("WSAStartup failed");
    }
#endif

    try {
        std::optional<Listener> listener(std::in_place, *this);
        const auto listen_socket = listener->socket;
        std::string error;
        if (!SetSocketNonBlocking(listen_socket, true, &error))
            throw std::runtime_error("cannot configure nonblocking listener: " + error);
        // Port 0 binds a port the system picks; report that one.
        bound_port_.store(ListenSocketPort(listen_socket), std::memory_order_release);
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kBeforeListenerPublication, 0U);
        // Publish the listener and running_ together. A prior Stop skips
        // publication, and a later Stop can reach this listener's wake channel.
        bool stopped = false;
        {
            std::lock_guard lock(lifecycle_mutex_);
            stopped = stop_requested_;
            if (!stopped) {
                listener_poller_ = &listener->poller;
                backup_stop_ = std::stop_source{};
                running_.store(true);
            }
        }
        listening_cv_.notify_all();
        if (stopped) {
            listener.reset();
            LogMessage(LogLevel::kInfo, LogComponent::kServer, "stopped before accepting connections");
#ifdef _WIN32
            WSACleanup();
#endif
            return;
        }
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterListenerPublication, 0U);

        StartWorkers();
        LogMessage(
            LogLevel::kInfo,
            LogComponent::kServer,
            "ready to accept connections",
            {
                {"protocol", config_.tls_enabled ? "tls" : "tcp"},
                {"host", config_.host},
                {"port", std::to_string(bound_port_.load(std::memory_order_acquire))},
                {"tls", config_.tls_enabled ? "on" : "off"},
                {"workers", std::to_string(config_.worker_threads)},
            });
        // A reader of a pipe or file learns the port of --port 0 from this line.
        FlushLog();

        AcceptBackoff accept_backoff;
        bool poll_failed = false;
        const auto wait_listener = [&](std::span<SocketInterest> interests, int timeout) {
            try {
                if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire)) {
                    hook->Run(FeedDeliveryTestHook::Point::kBeforeListenerPoll, 0U);
                    if (const auto injected = hook->ListenerPollError()) throw SocketPollError(*injected);
                }
                (void)listener->poller.Wait(interests, timeout);
                poll_failed = false;
                return true;
            } catch (const SocketPollError& failure) {
#ifdef _WIN32
                if (failure.code() != WSAENOBUFS) throw;
#else
                if (failure.code() != ENOMEM && failure.code() != EAGAIN) throw;
#endif
                if (!std::exchange(poll_failed, true))
                    LogMessage(LogLevel::kWarn, LogComponent::kServer, "server listener cannot poll",
                        {{"error", FormatSocketError(failure.code())}});
                // A resource failure can also affect a poll of the wake socket alone.
                std::unique_lock lock(lifecycle_mutex_);
                listening_cv_.wait_for(lock, AcceptBackoff::kDelay, [this] { return !running_.load(); });
                return false;
            }
        };
#if defined(CHUNKDB_FAILPOINTS) && defined(__linux__)
        const bool trace_accept_exhaustion = std::getenv("CHUNKDB_TEST_TRACE_ACCEPT_EXHAUSTION") != nullptr;
#endif
        while (true) {
            listener->poller.DrainWake();
            if (!running_.load()) break;
            if (accept_backoff.until() != AcceptBackoff::Clock::time_point::min()) {
                const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
                    accept_backoff.until() - AcceptBackoff::Clock::now());
                if (remaining.count() > 0) {
                    // A continuously readable listener cannot bypass the backoff.
                    (void)wait_listener({}, static_cast<int>(remaining.count()));
                    continue;
                }
            }
            SocketInterest interest{listen_socket, POLLIN, 0};
            if (!wait_listener(std::span(&interest, 1U), -1)) continue;
            if (!running_.load()) break;
            if ((interest.ready & POLLIN) == 0) {
                if ((interest.ready & (POLLERR | POLLHUP | POLLNVAL)) != 0)
                    throw std::runtime_error("server listener readiness failed");
                continue;
            }

            sockaddr_storage client_address;
#ifdef _WIN32
            int client_size = sizeof(client_address);
#else
            socklen_t client_size = sizeof(client_address);
#endif

            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeAccept, static_cast<std::size_t>(listen_socket));
            SocketHandle client_socket = accept(
                listen_socket,
                reinterpret_cast<sockaddr*>(&client_address),
                &client_size);

            if (client_socket == kInvalidSocket) {
                const int code = CurrentSocketErrorCode();
                if (!running_.load()) break;
                if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                    hook->Run(FeedDeliveryTestHook::Point::kAfterAcceptError, static_cast<std::size_t>(code));
                (void)accept_backoff.OnError(code, "server listener cannot accept");
#if defined(CHUNKDB_FAILPOINTS) && defined(__linux__)
                if (trace_accept_exhaustion && code == EMFILE) {
                    LogMessage(LogLevel::kInfo, LogComponent::kServer, "test observed accept EMFILE");
                    FlushLog();
                }
#endif
                continue;
            }
            accept_backoff.OnAccepted();

#if defined(SO_NOSIGPIPE)
            // Where send() has no MSG_NOSIGNAL (macOS), per socket.
            {
                const int on = 1;
                (void)setsockopt(client_socket, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
            }
#endif
            std::string keepalive_error;
            if (!ConfigureTcpKeepalive(client_socket, config_.tcp_keepalive_ms, &keepalive_error)) {
                LogMessage(LogLevel::kWarn, LogComponent::kServer,
                    "failed to configure TCP keepalive; closing connection", {{"error", keepalive_error}});
                CloseSocket(client_socket);
                continue;
            }
            std::string nodelay_error;
            if (!EnableTcpNoDelay(client_socket, &nodelay_error)) {
                LogMessage(
                    LogLevel::kWarn,
                    LogComponent::kServer,
                    "failed to set TCP_NODELAY",
                    {{"error", nodelay_error}});
            }

            std::string timeout_error;
            const bool send_timeout_ok =
                !ConsumeTestFailureBudget(&g_test_send_timeout_config_failures) &&
                ConfigureSocketSendTimeout(client_socket, config_.client_io_timeout_ms, &timeout_error);
            if (!send_timeout_ok) {
                if (timeout_error.empty()) {
                    timeout_error = "injected timeout config failure";
                }
                LogMessage(
                    LogLevel::kWarn,
                    LogComponent::kServer,
                    "failed to configure client send timeout; closing connection",
                    {
                        {"timeout_ms", std::to_string(config_.client_io_timeout_ms)},
                        {"error", timeout_error},
                    });
                CloseSocket(client_socket);
                continue;
            }

            struct AcceptedSocket {
                SocketHandle socket;
                ~AcceptedSocket() { if (socket != kInvalidSocket) CloseSocket(socket); }
            } accepted{client_socket};
            auto connection = std::make_shared<ServerConnection>();
            connection->socket = client_socket;
            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeWorkerRegister, 0U);
            bool admitted = false;
            {
                std::lock_guard lock(active_clients_mutex_);
                admitted = running_.load();
                if (admitted) active_clients_.push_back(client_socket);
            }
            if (!admitted) continue;
            engine_->metrics()->IncActiveConnections();
            accepted.socket = kInvalidSocket;
            if (!ParkClient(connection)) CloseClient(*connection);
        }

        listener.reset();
        (void)StopRunning();
        RequestBackupStop();
        (void)ShutdownActiveClients();
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterRunPendingStop, 0U);
        JoinWorkers();

        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - run_started);
        LogMessage(
            LogLevel::kInfo,
            LogComponent::kServer,
            "shutdown complete",
            {{"elapsed_ms", std::to_string(elapsed.count())}});
    } catch (const std::exception& e) {
        LogMessage(
            LogLevel::kError,
            LogComponent::kServer,
            "server run loop failed",
            {{"error", e.what()}});
        note_run_failed();
        (void)StopRunning();
        RequestBackupStop();
        (void)ShutdownActiveClients();
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterRunPendingStop, 0U);
        JoinWorkers();
#ifdef _WIN32
        WSACleanup();
#endif
        throw;
    }

#ifdef _WIN32
    WSACleanup();
#endif
}

bool ChunkServer::TryAcquireHandshake(const std::string& source) {
    std::lock_guard lock(handshakes_mutex_);
    auto& count = handshakes_[source];
    if (count >= config_.max_handshakes_per_ip) {
        if (count == 0U) {
            handshakes_.erase(source);
        }
        return false;
    }
    ++count;
    return true;
}

std::size_t ChunkServer::HandshakesInProgressForTests(const std::string& source) {
    std::lock_guard lock(handshakes_mutex_);
    const auto it = handshakes_.find(source);
    return it == handshakes_.end() ? 0U : it->second;
}

bool ChunkServer::WaitListeningForTests(std::chrono::milliseconds timeout) {
    std::unique_lock lock(lifecycle_mutex_);
    (void)listening_cv_.wait_for(
        lock, timeout, [&] { return run_failed_ || stop_requested_ || listener_poller_ != nullptr; });
    return !run_failed_ && !stop_requested_ && listener_poller_ != nullptr;
}

void ChunkServer::ReleaseHandshake(const std::string& source) noexcept {
    std::lock_guard lock(handshakes_mutex_);
    const auto it = handshakes_.find(source);
    if (it != handshakes_.end() && --it->second == 0U) {
        handshakes_.erase(it);
    }
}

void ChunkServer::RequestBackupStop() {
    std::stop_source source(std::nostopstate);
    { std::lock_guard lock(lifecycle_mutex_); source = backup_stop_; }
    source.request_stop();
}

bool ChunkServer::StopRunning() {
    bool was_running;
    {
        // The predicate and its publication use the same mutex. Otherwise a
        // worker can miss the notification between a false predicate and wait.
        std::lock_guard lock(pending_clients_mutex_);
        was_running = running_.exchange(false);
        for (auto* worker : input_waiters_) worker->input_poller->Wake();
        for (auto* worker : parked_workers_) worker->pending_ready.notify_one();
        parked_workers_.clear();
    }
    // The listener can wait indefinitely. Signal before collecting or
    // cancelling statements, which can allocate or wait for other owners.
    {
        std::lock_guard lock(lifecycle_mutex_);
        if (listener_poller_) listener_poller_->Wake();
    }
    listening_cv_.notify_all();
    if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterRunningStopPublication, was_running ? 1U : 0U);
    pending_clients_cv_.notify_all();
    index_build_cv_.notify_one();
    peers_cv_.notify_all();
    std::vector<std::shared_ptr<StatementControl>> statements;
    {
        std::lock_guard lock(connections_mutex_);
        for (const auto& [id, weak] : connections_) {
            (void)id;
            if (const auto connection = weak.lock()) {
                std::lock_guard state_lock(connection->record->mutex);
                if (connection->record->statement) statements.push_back(connection->record->statement);
            }
        }
    }
    for (const auto& statement : statements) (void)statement->RequestStop(StatementStopReason::kKilled);
    return was_running;
}

std::size_t ChunkServer::ShutdownActiveClients() {
    std::lock_guard lock(active_clients_mutex_);
    const auto count = active_clients_.size();
    for (const auto client_socket : active_clients_) {
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kBeforeClientShutdown,
                      static_cast<std::size_t>(client_socket));
        const int error = ShutdownSocket(static_cast<SocketHandle>(client_socket));
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterClientShutdown,
                      static_cast<std::size_t>(error));
    }
    active_clients_.clear();
    return count;
}

void ChunkServer::Stop() {
    if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kBeforePendingShutdown, running_.load() ? 1U : 0U);
    // Run either sees this request before publishing its listener, or wakes
    // from the listener poll and closes the sockets itself.
    bool listener_published;
    {
        std::lock_guard lock(lifecycle_mutex_);
        listener_published = listener_poller_ != nullptr && !stop_requested_;
        stop_requested_ = true;
    }
    listening_cv_.notify_all();
    const bool was_running = StopRunning();
    RequestBackupStop();

    std::size_t pending_count = 0;
    std::size_t active_count = 0;

    if (auto io = FeedIoHandle()) io->Wake();
    if (auto io = IdleIoHandle()) io->Wake();

    {
        std::lock_guard lock(pending_clients_mutex_);
        pending_count = pending_clients_.size();
        // Tracked statements retain their connection until the transport
        // claims queued cancellation or the running worker returns it.
        pending_clients_.clear();
        pending_peers_.clear();
        PublishWorkerAvailabilityLocked();
    }

    active_count = ShutdownActiveClients();

    if (was_running || listener_published || pending_count > 0 || active_count > 0) {
        LogMessage(
            LogLevel::kInfo,
            LogComponent::kServer,
            "stop requested",
            {
                {"pending_clients", std::to_string(pending_count)},
                {"active_clients", std::to_string(active_count)},
            });
        LogMessage(
            LogLevel::kInfo,
            LogComponent::kServer,
            "workers and connections draining",
            {
                {"pending_clients", std::to_string(pending_count)},
                {"active_clients", std::to_string(active_count)},
            });
    }
}

bool ChunkServer::DispatchIndexBuild(const std::shared_ptr<ServerConnection>& connection) {
    std::lock_guard lock(pending_clients_mutex_);
    if (!running_.load() || pending_index_build_) return false;
    pending_index_build_.emplace(PendingClient{.resumed = connection, .statement = connection->record->statement});
    connection->worker_queued = true;
    index_build_cv_.notify_one();
    return true;
}

void ChunkServer::IndexBuildWorkerLoop(WorkerState& worker) {
    for (;;) {
        PendingClient client;
        {
            std::unique_lock lock(pending_clients_mutex_);
            index_build_cv_.wait(lock, [&] { return !running_.load() || pending_index_build_.has_value(); });
            if (!pending_index_build_) return;
            client = std::move(*pending_index_build_);
            pending_index_build_.reset();
        }
        // A queued stop belongs to the I/O thread, as for ordinary workers.
        if (client.statement->Start() && !HandleClient(client.resumed, worker, /*keep_connection=*/false))
            CloseClient(*client.resumed);
    }
}

bool ChunkServer::DispatchPeerLocked(const std::shared_ptr<ServerConnection>& connection) {
    // A large append, the heartbeats beside it, and pieces of a directory
    // copy with their metadata can be on their way at once.
    constexpr std::size_t kPeerWorkers = 4U;
    try {
        while (peer_workers_.size() < kPeerWorkers)
            peer_workers_.emplace_back([this, worker = std::make_shared<WorkerState>()] { PeerWorkerLoop(*worker); });
    } catch (const std::system_error& error) {
        LogMessage(LogLevel::kWarn, LogComponent::kServer, "a worker for replication peers did not start",
            {{"error", error.what()}});
        if (peer_workers_.empty()) return false;
    }
    pending_peers_.push_back({.resumed = connection, .statement = connection->record->statement});
    connection->worker_queued = true;
    peers_cv_.notify_one();
    return true;
}

void ChunkServer::PeerWorkerLoop(WorkerState& worker) {
    for (;;) {
        PendingClient client;
        {
            std::unique_lock lock(pending_clients_mutex_);
            peers_cv_.wait(lock, [&] { return !running_.load() || !pending_peers_.empty(); });
            if (pending_peers_.empty()) return;
            client = std::move(pending_peers_.front());
            pending_peers_.pop_front();
        }
        // A queued stop belongs to the I/O thread, as for ordinary workers.
        if (client.statement->Start() && !HandleClient(client.resumed, worker, /*keep_connection=*/false))
            CloseClient(*client.resumed);
    }
}

void ChunkServer::WorkerLoop(std::size_t worker_index) {
    if (config_.request_timing) {
        if (config_.worker_recv_spin_us) RunWorker<true, true>(worker_index);
        else RunWorker<true, false>(worker_index);
    } else {
        if (config_.worker_recv_spin_us) RunWorker<false, true>(worker_index);
        else RunWorker<false, false>(worker_index);
    }
}

template <bool Measure, bool Spin>
void ChunkServer::RunWorker(std::size_t worker_index) {
    auto& worker = *worker_states_[worker_index];
    const auto trace = [&](FeedDeliveryTestHook::Point point) {
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(point, worker_index);
    };
    while (true) {
        trace(FeedDeliveryTestHook::Point::kWorkerReady);
        PendingClient client;

        bool wake_io = false;
        {
            std::unique_lock lock(pending_clients_mutex_);
            const auto ready = [&] {
                if (!running_.load() || !pending_clients_.empty()) return true;
                trace(FeedDeliveryTestHook::Point::kBeforePendingWait);
                return false;
            };
            if (shared_worker_queue_) pending_clients_cv_.wait(lock, ready);
            else if (running_.load() && pending_clients_.empty()) {
                parked_workers_.push_back(&worker);
                worker.pending_ready.wait(lock, [&] { return worker.assigned.resumed || ready(); });
            }
            trace(FeedDeliveryTestHook::Point::kAfterPendingWait);
            if (worker.assigned.resumed) {
                // Dispatch already counted the worker as reserved.
                client = std::exchange(worker.assigned, {});
            } else {
                if (pending_clients_.empty()) return;
                client = std::move(pending_clients_.front());
                pending_clients_.pop_front();
                --free_workers_;
                PublishWorkerAvailabilityLocked();
                // A refused dispatch stays with IdleIo until a FIFO pop.
                wake_io = std::exchange(dispatch_refused_, false);
                engine_->metrics()->SetPendingConnections(pending_clients_.size());
            }
        }
        [[maybe_unused]] RequestTimingClock::time_point took{};
        if constexpr (Measure) took = RequestTimingClock::now();
        worker.holding = true;
        const auto& connection = client.resumed;
        if (wake_io)
            if (auto io = IdleIoHandle()) io->Wake();
        // However this iteration ends, the worker then holds no connection.
        struct Holding {
            ChunkServer& server;
            WorkerState& worker;
            ~Holding() { server.FreeWorker(worker); }
        } holding{*this, worker};
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kBeforeStatementStart, connection->session.connection_id);
        if (!client.statement->Start()) {
            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterStatementStartRefused, 0U);
            continue;
        }
        if constexpr (Measure) {
            if (const auto& timing = connection->request_timing) timing->WorkerStarted(took);
        }
        auto& current = *connection;
        trace(FeedDeliveryTestHook::Point::kBeforeWorkerHandle);
        const bool handed_off = HandleClient<Measure, Spin>(connection, worker);
        trace(FeedDeliveryTestHook::Point::kAfterWorkerHandle);
        if (!handed_off) {
            trace(FeedDeliveryTestHook::Point::kBeforeWorkerClose);
            CloseClient(current);
            trace(FeedDeliveryTestHook::Point::kAfterWorkerClose);
        }
    }
}

}  // namespace chunkdb
