#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <thread>
#include <vector>

#include "chunkdb/engine.hpp"

// OpenSSL's SSL_CTX. Declared here so the class layout does not depend on
// whether a translation unit is built with CHUNKDB_WITH_OPENSSL.
struct ssl_ctx_st;

namespace chunkdb {
struct ServerConnection;
class FeedIo;
class IdleIo;
struct WorkerState;
class StatementControl;
class ServerRequestTiming;
struct FeedDeliveryTestHook;
namespace server_detail {
class ReceiveSpinCounter;
class SocketPoller;
class TlsReloader;
}

// The lowest TLS version a chunks:// listener accepts.
enum class TlsMinVersion { k1_2, k1_3 };
inline constexpr std::size_t kMaxReceiveSpinUs = 200U;

struct ServerConfig {
    std::string host = "127.0.0.1";
    // 0 listens on a free port the system picks; ChunkServer::port() names it.
    std::uint16_t port = 4242;
    std::size_t max_line_bytes = 65536;
    std::size_t max_unparsed_parameter_bytes = 1048576;
    std::size_t worker_threads = 4;
    std::size_t client_io_timeout_ms = 5000;
    std::size_t idle_connection_timeout_ms = 60000;
    std::uint64_t statement_timeout_ms = 0U;
    std::size_t tcp_keepalive_ms = 60000;
    std::size_t max_pending_clients = 1024;
    // Connections from one source (an IPv4 address, an IPv6 /64) that may
    // remain before HELLO succeeds (TLS handshake included);
    // more get -ERR BUSY. 0: no limit.
    std::size_t max_handshakes_per_ip = 64;
    // Every connection starts with a PROXY protocol v2 header, whose source
    // address replaces the socket's peer; connections without a valid header
    // are refused. When false, no header is ever read or trusted.
    bool proxy_protocol_v2 = false;

    std::size_t feed_buffer_bytes = kDefaultFeedBufferBytes;
    std::size_t feed_linger_ms = 30000;
    std::size_t feed_progress_ms = 1000;
    std::size_t max_watches = 64;

    bool tls_enabled = false;
    std::string tls_cert_path;
    std::string tls_key_path;
    TlsMinVersion tls_min_version = TlsMinVersion::k1_2;
    // In-process benchmark instrumentation, selected when the owners start.
    std::shared_ptr<ServerRequestTiming> request_timing{};
    // Optional plaintext worker receive spin. Zero preserves the default wait.
    std::size_t worker_recv_spin_us = 0U;
    std::shared_ptr<server_detail::ReceiveSpinCounter> worker_recv_spin_counter{};
};

class ChunkServer {
  public:
    // `prepared_files` is what TlsFiles said before `prepared_tls` was loaded.
    ChunkServer(ServerConfig config, std::shared_ptr<CommandEngine> engine,
        std::shared_ptr<ssl_ctx_st> prepared_tls = {}, std::string prepared_files = {});
    ~ChunkServer();

    void Run();
    // Requests shutdown and returns; the listening socket stays bound until Run()
    // returns, so join the thread running Run() before binding the port again.
    void Stop();

    // Loads the TLS certificate chain and key again from their paths into a
    // new context used by the connections that start after it; connections
    // already open keep their session. Throws std::invalid_argument, keeping
    // the current context, when TLS is off or the files are refused.
    void ReloadTls();
    // One look of WatchTls. A change counts when two looks in a row see it, because
    // whoever replaces a file in place can still be writing. Files that cannot be used
    // are tried at each look and logged once for each cause. Throws nothing for them.
    void ReloadChangedTls();
    // Takes a renewed certificate and key by itself: looks at their files in this
    // interval until the server ends. A look has its own thread and holds nothing that
    // others need, so one that hangs with its file system stops neither ReloadTls nor
    // the server. Called once at most. Does nothing without TLS.
    void WatchTls(std::chrono::milliseconds interval);

    // Connections from `source` (a SourceAddressKey) admitted
    // before HELLO, counted while max_handshakes_per_ip is set.
    [[nodiscard]] std::size_t HandshakesInProgressForTests(const std::string& source);

    // Waits until Run has bound its listener (true), or until Run fails, Stop
    // is called or `timeout` passes (false). A test harness checks this before it
    // connects, so another socket on the same port is never taken for this
    // server.
    [[nodiscard]] bool WaitListeningForTests(std::chrono::milliseconds timeout);

    // The port Run listens on: the configured one, or the one the system
    // picked for port 0. It is 0 until Run has bound its listener.
    [[nodiscard]] std::uint16_t port() const noexcept { return bound_port_.load(std::memory_order_acquire); }

  private:
    friend class FeedIo;
    friend class IdleIo;
    friend struct FeedDeliveryTestAccess;
    friend struct WorkerState;
    struct Listener;
    struct PendingClient {
        std::shared_ptr<ServerConnection> resumed{};
        std::shared_ptr<StatementControl> statement{};
    };

    ServerConfig config_;
    std::shared_ptr<CommandEngine> engine_;
    const bool shared_worker_queue_ = false;
    std::atomic<bool> running_;
    std::atomic<std::uint16_t> bound_port_{0U};
    // Isolated schedule observer; installed hooks outlive server shutdown.
    std::atomic<FeedDeliveryTestHook*> delivery_test_hook_{nullptr};
    std::stop_source backup_stop_;

    // Null unless the server was built with TLS support and TLS is enabled. Shared with
    // the thread that watches the files, which can outlive the server.
    std::shared_ptr<server_detail::TlsReloader> tls_{};
    std::thread tls_watch_;

#ifdef _WIN32
    std::deque<PendingClient> pending_clients_;
    std::vector<std::uintptr_t> active_clients_;
#else
    std::deque<PendingClient> pending_clients_;
    std::vector<int> active_clients_;
#endif
    std::mutex lifecycle_mutex_;
    // Published under lifecycle_mutex_ while Run owns the listener. Stop can
    // wake it, and Run unpublishes it before closing the sockets.
    server_detail::SocketPoller* listener_poller_ = nullptr;
    // Under lifecycle_mutex_: the last Run failed; cleared when Run starts.
    bool run_failed_ = false;
    // Under lifecycle_mutex_: Stop was called. Run, before or while it binds
    // its listener, then returns without serving.
    bool stop_requested_ = false;
    // Signalled when Run publishes the listener, fails or sees a prior Stop,
    // and when Stop is requested.
    std::condition_variable listening_cv_;
    std::mutex pending_clients_mutex_;
    std::mutex active_clients_mutex_;
    std::condition_variable pending_clients_cv_;
    std::vector<std::thread> workers_;
    // One CREATE INDEX can wait while the dedicated worker owns another.
    // Admission shares the pending client mutex.
    std::condition_variable index_build_cv_;
    std::optional<PendingClient> pending_index_build_{};
    std::thread index_build_worker_;
    // Requests of the other members of a replication group. Writers that wait
    // for a quorum can hold every ordinary worker, and those requests are what
    // the quorum needs. Those of other groups of the cluster have workers of their own,
    // so that no group holds up the quorum of another one. The workers start with the
    // first such request, and admission shares the pending client mutex.
    struct LinkWorkers {
        std::size_t limit = 0U;
        std::condition_variable ready{};
        std::deque<PendingClient> pending{};
        std::vector<std::thread> threads{};
    };
    // A large append, the heartbeats beside it, and pieces of a directory
    // copy with their metadata can be on their way at once.
    LinkWorkers peer_workers_{.limit = 4U};
    LinkWorkers cluster_workers_{.limit = 2U};
    // Under pending_clients_mutex_: workers holding no connection, and
    // whether a dispatch was refused since the last pop.
    std::size_t free_workers_ = 0U;
    bool dispatch_refused_ = false;
    enum class WorkerAvailability { kShort, kCovered, kSpare };
    // The queue and free-worker counts are published under their mutex so
    // the checks before a bounded receive or poll need no mutex.
    std::atomic<WorkerAvailability> worker_availability_{WorkerAvailability::kCovered};
    std::vector<std::shared_ptr<WorkerState>> worker_states_;
    // Under pending_clients_mutex_. Plain workers waiting without a socket,
    // most recently parked at the back. Capacity is reserved at startup.
    std::vector<WorkerState*> parked_workers_;
    // Under pending_clients_mutex_. Each selected waiter yields one worker.
    std::vector<WorkerState*> input_waiters_;
    std::size_t yielding_workers_ = 0U;
    // Connections before HELLO, by source address key.
    std::mutex handshakes_mutex_;
    std::unordered_map<std::string, std::size_t> handshakes_;
    std::atomic<bool> handshake_limit_warned_{false};
    std::atomic<bool> proxy_header_refusal_warned_{false};

    [[nodiscard]] bool TryAcquireHandshake(const std::string& source);
    void ReleaseHandshake(const std::string& source) noexcept;

    void RequestBackupStop();
    bool StopRunning();
    std::size_t ShutdownActiveClients();
    void StartWorkers();
    void JoinWorkers();
    void WorkerLoop(std::size_t worker_index);
    template <bool Measure, bool Spin> void RunWorker(std::size_t worker_index);
    void IndexBuildWorkerLoop(WorkerState& worker);
    void LinkWorkerLoop(LinkWorkers& workers, WorkerState& worker);
    // Hands the request to one of these workers; under pending_clients_mutex_.
    [[nodiscard]] bool DispatchLinkLocked(LinkWorkers& workers, const std::shared_ptr<ServerConnection>& connection);

    template <bool Measure = false, bool Spin = false>
    bool HandleClient(const std::shared_ptr<ServerConnection>& connection, WorkerState& worker,
        bool keep_connection = true);
    enum class NextRequest { kRead, kReturn, kClose };
    // Permit one bounded plain POSIX receive or TLS readiness wait.
    // `replied` is the clock reading before the send that set the idle deadline.
    NextRequest PrepareWorkerReceive(WorkerState& worker, ServerConnection& connection,
        std::chrono::steady_clock::time_point replied);
    NextRequest AwaitWorkerInput(WorkerState& worker, ServerConnection& connection,
        std::optional<std::chrono::steady_clock::time_point> plain_until = std::nullopt);
    void RemoveInputWaiterLocked(WorkerState& worker) noexcept;
    void WakeWorkerInput(const ServerConnection& connection) noexcept;
    // The worker holds no connection any more: it counts for queued requests.
    void FreeWorker(WorkerState& worker) noexcept;
    // Stores worker_availability_; the caller holds pending_clients_mutex_.
    void PublishWorkerAvailabilityLocked() noexcept;
    bool HandOff(const std::shared_ptr<ServerConnection>& connection);
    bool ParkClient(const std::shared_ptr<ServerConnection>& connection);
    template <bool Measure, typename Lookup>
    bool ParkClient(const std::shared_ptr<ServerConnection>& connection, Lookup lookup);
    // Clears the I/O owner's reference once dispatched or closed.
    template <bool Measure> void DispatchClient(std::shared_ptr<ServerConnection>& connection);
    bool DispatchIndexBuild(const std::shared_ptr<ServerConnection>& connection);
    void ReturnClient(std::shared_ptr<ServerConnection> connection);
    void CloseClient(ServerConnection& connection);
    std::shared_ptr<FeedIo> feed_io_;
    std::shared_ptr<IdleIo> idle_io_;
    std::shared_ptr<FeedIo> FeedIoHandle();
    std::shared_ptr<IdleIo> IdleIoHandle();
    // Wakes the feed on every change of the users, so a watch whose user
    // lost READ ends without waiting for its next push; held while it runs.
    std::shared_ptr<const std::function<void()>> users_changed_;
    std::atomic<std::size_t> watch_count_{0};
    std::mutex connections_mutex_;
    std::unordered_map<std::uint64_t, std::weak_ptr<ServerConnection>> connections_;
};

}  // namespace chunkdb
