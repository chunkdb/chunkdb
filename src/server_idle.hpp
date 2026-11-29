#pragma once

#include "backup.hpp"
#include "chunkdb/byte_budget.hpp"
#include "server_poller.hpp"
#include "server_credit.hpp"
#include "statement_control.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace chunkdb {
class ChunkServer;
struct FeedDeliveryTestHook;
struct ServerConnection;

// A bounded output prefix. The worker collects it, and IdleIo can flush it
// while a point statement runs. The mutex arbitrates access to the socket for
// that flush. It is never held during statement execution or a socket wait.
struct PipelineReply {
    using Clock = std::chrono::steady_clock;
    static constexpr std::size_t kMaxBytes = 4096U;
    static constexpr std::size_t kMaxReplies = 16U;
    explicit PipelineReply(std::shared_ptr<server_detail::ConnectionByteBudget::Credit> credit,
        Clock::time_point deadline) : credit(std::move(credit)), deadline(deadline) {}

    void Append(std::string_view reply) {
        size += reply.copy(bytes.data() + size, reply.size());
        ++replies;
    }
    [[nodiscard]] std::string_view View() const { return {bytes.data(), size}; }

    const std::shared_ptr<server_detail::ConnectionByteBudget::Credit> credit;
    std::array<char, kMaxBytes> bytes{};
    std::size_t size = 0U, replies = 0U, offset = 0U;
    int write_size = 0;
    short wait = POLLOUT;
    Clock::time_point deadline{};
    std::mutex mutex;
    std::condition_variable unregistered;
    bool armed = false; // Worker only. A deferred flush was published.
    bool writing = false; // A deferred attempt can pin the buffer in TLS.
    std::uint64_t registered_token = 0U;
    // Intrusive release queue. Its owner holds a reference until it consumes
    // the release, even if the registration retired on a readiness event.
    std::shared_ptr<PipelineReply> next_release{};
    bool released = false; // The worker reclaimed the socket or is closing it.
    bool failed = false;
};

// The bound of a worker's first wait after a reply on a plain POSIX socket,
// and of each of its sends while it keeps that connection.
inline constexpr std::size_t kWorkerReceiveWaitMs = 2U;

// A statement worker waiting for the next request of the idle connection it
// just answered. Its waiting, yield, connection and holding fields are
// guarded by the server's pending_clients_mutex_.
struct WorkerWait {
    server_detail::SocketPoller poller{1U};
    // Registered: a queued request may ask this worker to yield.
    bool waiting = false;
    // Asked to return its connection to the I/O owner.
    bool yield = false;
    // The connection it waits on, for KILL to wake only this worker.
    const ServerConnection* connection = nullptr;
    // It holds a connection, so it is not one of the free workers.
    bool holding = false;
    // Only its worker reads or sets this: the poller failed, so this worker
    // returns every connection to the I/O owner instead of waiting.
    bool failed = false;
};

// Owns transport phases; statement workers receive only complete requests.
class IdleIo : public std::enable_shared_from_this<IdleIo> {
  public:
    explicit IdleIo(ChunkServer& server);
    ~IdleIo();
    void Start();
    void Stop();
    void Wake() noexcept;
    bool Add(std::shared_ptr<ServerConnection> connection);
    // Makes the I/O thread serve `connection` if it owns it, after another
    // thread changed what the connection waits for.
    void Touch(const std::shared_ptr<ServerConnection>& connection);

  private:
    friend class ChunkServer;
    friend struct FeedDeliveryTestAccess;
    friend struct IdleTransportTestAccess;
    void Run();
    bool Initialize(ServerConnection& connection);
    bool Progress(ServerConnection& connection);
    bool Read(ServerConnection& connection);
    bool ReadInput(ServerConnection& connection, FeedDeliveryTestHook* hook);
    // A gathering worker can already own the record mutex for a complete,
    // frame-free PING that needs neither admission nor deadline registration.
    bool Parse(ServerConnection& connection, bool worker = false, bool record_locked = false);
    // keep: the writing worker waits for this connection's next request, so
    // its ordinary reply reservation, data line credit and buffers stay.
    // now: a clock reading the caller took just before, for the held-back
    // time and the idle deadline of a finished reply.
    bool Write(ServerConnection& connection, bool keep = false,
        std::optional<std::chrono::steady_clock::time_point> now = std::nullopt);
    bool WriteBuffer(ServerConnection& connection);
    bool WriteBuffer(const ServerConnection& connection, std::string_view bytes, std::size_t& offset,
        int& write_size, short& wait, int send_flags = 0);
    void ArmPipelineReply(const std::shared_ptr<ServerConnection>& connection,
        const std::shared_ptr<PipelineReply>& reply, PipelineReply::Clock::time_point ready);
    // Reclaim socket ownership. Only removal of the readiness registration can wait.
    void ReleasePipelineReply(const std::shared_ptr<PipelineReply>& reply);
    void ResetRequest(ServerConnection& connection, bool keep);
    void StreamBackup(ServerConnection& connection, WorkerWait& wait,
        const std::shared_ptr<StatementControl>& control,
        const std::function<void(const BackupStreamWrite&)>& produce, bool& close_on_error);
    // Returns what Write kept once no reply or line is in progress.
    void ReleaseKept(ServerConnection& connection);
    // listing: a SHOW CONNECTIONS reply, charged to the listing reserve.
    void Reply(ServerConnection& connection, std::string response, bool listing = false);
    void ReplyStopped(ServerConnection& connection, StatementStopReason reason, bool keep_reply_credit = false);
    bool ReserveReply(ServerConnection& connection, std::size_t bytes, bool control);
    bool ReserveReply(ServerConnection& connection, std::size_t bytes, server_detail::ConnectionByteBudget& pool);
    bool RejectProtocol(ServerConnection& connection, const std::exception& error);
    void ExpireFrame(ServerConnection& connection);
    void ReplyTerminalInputError(ServerConnection& connection, std::string response);
    void RestartPieceDeadline(ServerConnection& connection, std::chrono::steady_clock::time_point now);
    // One connection's step on this thread; its failure closes only it.
    void Serve(std::shared_ptr<ServerConnection>& connection);
    void Abandon(std::shared_ptr<ServerConnection>& connection, const std::exception& error);
    void PumpCredits();
    // Charges a request before login for the kept frame lengths its headers
    // gave so far; false when the login credit cannot hold them.
    bool ChargeLoginInput(ServerConnection& connection);
    // The longest line a connection may send: before login kMaxLoginLineBytes.
    std::size_t LineBytes(const ServerConnection& connection) const noexcept;
    // Line credit for one unfinished line, before login from its own reserve.
    std::shared_ptr<server_detail::ConnectionByteBudget::Credit> TakeLineCredit(const ServerConnection& connection);
    void CheckStatements();
    ChunkServer& server_;
    server_detail::ReadinessPoller poller_;
    std::mutex mutex_;
    std::vector<std::shared_ptr<ServerConnection>> incoming_;
    struct DeferredPipeline {
        std::weak_ptr<ServerConnection> connection;
        // Keep the credit until the timer is retired, which also bounds the
        // number of timer entries if the I/O owner falls behind the workers.
        std::shared_ptr<PipelineReply> reply;
        PipelineReply::Clock::time_point ready{};
    };
    std::vector<DeferredPipeline> incoming_pipelines_;
    std::shared_ptr<PipelineReply> pipeline_releases_{};
    // Connections another thread changed, such as by KILL, for the next pass to serve.
    std::vector<std::weak_ptr<ServerConnection>> touched_incoming_;
    std::thread thread_;
    std::shared_ptr<server_detail::ConnectionByteBudget> data_credit_, control_credit_, line_credit_, data_line_credit_;
    std::shared_ptr<server_detail::ConnectionByteBudget> data_output_credit_, control_output_credit_, listing_output_credit_;
    static constexpr std::size_t kPipelineOutputBytes = 16777216U;
    std::shared_ptr<server_detail::ConnectionByteBudget> pipeline_output_credit_;
    std::shared_ptr<server_detail::ConnectionByteBudget> login_credit_, login_line_credit_;
    // Cache admission never waits for space or takes it from frame credit.
    const std::shared_ptr<ServerByteBudget> block_syntax_budget_ = std::make_shared<ServerByteBudget>(16777216U);
    std::deque<std::weak_ptr<ServerConnection>> data_waiters_, control_waiters_;
    std::atomic<std::size_t> data_waiter_count_{0U};
    struct TrackedStatement {
        std::shared_ptr<ServerConnection> connection;
        std::shared_ptr<StatementControl> statement;
        bool io_claimed = false;
        bool deadline_processed = false;
    };
    std::vector<TrackedStatement> statements_;
    std::vector<TrackedStatement> incoming_statements_;
    std::vector<std::shared_ptr<ServerConnection>> clients_returned_;
    // This thread only: connections that PumpCredits granted credit, and
    // those CheckStatements answered without returning them, to be served.
    std::vector<std::shared_ptr<ServerConnection>> granted_, touched_;
    // A worker owns all reads/writes and the statement. The I/O owner only
    // reports socket activity while that worker can be blocked on the cut.
    struct BackupInput {
        enum State { kWatching, kPeerInput, kReleased };
        BackupInput(server_detail::SocketHandle socket, std::shared_ptr<StatementControl> control)
            : socket(socket), control(std::move(control)) {}
        const server_detail::SocketHandle socket;
        const std::shared_ptr<StatementControl> control;
        std::atomic<State> state{kWatching};
        // The worker may release an unregistered input immediately. Once
        // registered, the poller must remove it before the worker can leave.
        std::mutex mutex;
        std::condition_variable unregistered;
        bool registered = false;
    };
    std::vector<std::shared_ptr<BackupInput>> incoming_backup_inputs_;
};
}  // namespace chunkdb
