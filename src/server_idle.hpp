#pragma once

#include "backup.hpp"
#include "chunkdb/byte_budget.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/server.hpp"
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

struct BackupInput {
    enum State { kWatching, kPeerInput, kReleased };
    BackupInput(server_detail::SocketHandle socket, std::shared_ptr<StatementControl> control)
        : socket(socket), control(std::move(control)) {}
    const server_detail::SocketHandle socket;
    const std::shared_ptr<StatementControl> control;
    std::atomic<State> state{kWatching};
    std::mutex mutex;
    std::condition_variable unregistered;
    std::uint64_t token = 0U;
};

// IdleIo owns the socket and submits one read or cleanup at a time. Posting
// the job publishes its inputs. 'done' publishes its results back to IdleIo.
struct BackupOutput {
    enum class Job { kNone, kRead, kFinish };
    std::shared_ptr<BackupInput> input{};
    std::unique_ptr<BackupStreamSource> source{};
    std::stop_token stop{};
    std::chrono::steady_clock::time_point admitted{};
    StatementLogInfo log{};
    Job job = Job::kNone;
    std::atomic<bool> done{false};
    BackupStreamFragment fragment{};
    std::exception_ptr failure{}, job_error{};
    std::string result{};
    short ready = 0;
    bool started = false, terminal = false, peer_input = false;
};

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

// The bound of a worker's plain POSIX receive or TLS wait after a reply.
inline constexpr std::size_t kWorkerReceiveWaitMs = 2U;
// Total time from a plain reply, including any preceding bounded receive.
inline constexpr auto kPlainWorkerRetention = std::chrono::milliseconds(16);

struct WorkerState {
    // Worker only. This worker's connection does not count toward free_workers_.
    bool holding = false;
    // Plain workers wait on this condition when they have no connection.
    // The handoff slot and the wait predicate share pending_clients_mutex_.
    std::condition_variable pending_ready{};
    ChunkServer::PendingClient assigned{};
    // TLS channels open at startup. Plain workers open a channel on their
    // first eligible wait. A failed channel retires with its worker.
    std::optional<server_detail::SocketPoller> input_poller{};
    bool input_poll_failed = false;
    // Guarded by pending_clients_mutex_. During an armed wait, an absent
    // index means dispatch has selected this worker to yield.
    std::optional<std::size_t> input_wait_index{};
};

// Owns transport phases; statement workers receive only complete requests.
class IdleIo : public std::enable_shared_from_this<IdleIo> {
  public:
    explicit IdleIo(ChunkServer& server);
    ~IdleIo();
    void Start();
    void Stop();
    void Wake() noexcept;
    template <bool Measure = false> bool Add(std::shared_ptr<ServerConnection> connection);
    // Makes the I/O thread serve `connection` if it owns it, after another
    // thread changed what the connection waits for.
    void Touch(const std::shared_ptr<ServerConnection>& connection);

  private:
    friend class ChunkServer;
    friend struct FeedDeliveryTestAccess;
    friend struct IdleTransportTestAccess;
    static std::chrono::steady_clock::time_point NextDeadline(const ServerConnection& connection, bool delayed);
    template <bool Measure> void Run();
    void ClaimTiming(ServerConnection& connection);
    bool Initialize(ServerConnection& connection);
    template <bool Measure = false>
    bool Progress(ServerConnection& connection);
    bool Read(ServerConnection& connection, int recv_flags = 0);
    bool ReadInput(ServerConnection& connection, FeedDeliveryTestHook* hook, int recv_flags);
    // A gathering worker can already own the record mutex for a complete,
    // frame-free PING that needs neither admission nor deadline registration.
    template <bool Measure = false>
    bool Parse(ServerConnection& connection, bool worker = false, bool record_locked = false);
    // keep: the writing worker may take another request before handoff, so
    // its ordinary reply reservation, data line credit and buffers stay.
    // now: a clock reading the caller took just before, for the held-back
    // time and the idle deadline of a finished reply.
    template <bool Measure = false>
    bool Write(ServerConnection& connection, bool keep = false,
        std::optional<std::chrono::steady_clock::time_point> now = std::nullopt);
    template <bool Measure = false> bool WriteBuffer(ServerConnection& connection);
    template <bool Measure = false>
    bool WriteBuffer(const ServerConnection& connection, std::string_view bytes, std::size_t& offset,
        int& write_size, short& wait);
    void ArmPipelineReply(const std::shared_ptr<ServerConnection>& connection,
        const std::shared_ptr<PipelineReply>& reply, PipelineReply::Clock::time_point ready);
    // Reclaim socket ownership. Only removal of the readiness registration can wait.
    void ReleasePipelineReply(const std::shared_ptr<PipelineReply>& reply);
    void ResetRequest(ServerConnection& connection, bool keep);
    void PrepareBackup(ServerConnection& connection,
        const std::shared_ptr<StatementControl>& control,
        const std::function<std::unique_ptr<BackupStreamSource>()>& prepare, bool& close_on_error);
    bool ReleaseBackupInput(BackupInput& input);
    void CancelPreparedBackup(ServerConnection& connection);
    template <bool Measure> bool AdvanceBackup(ServerConnection& connection);
    void QueueBackup(ServerConnection& connection, BackupOutput::Job job);
    void RunBackupProducer();
    void JoinBackupProducer();
    // Returns what Write kept once no reply or line is in progress.
    void ReleaseKept(ServerConnection& connection);
    // listing: a SHOW CONNECTIONS reply, charged to the listing reserve.
    void Reply(ServerConnection& connection, std::string response, bool listing = false);
    // Runs a complete request of this thread and replies. One that an
    // installation of a directory holds back stays ready for a later pass.
    void RunControl(ServerConnection& connection);
    // Starts the wait of a request that is held back, unless it waits already.
    void Hold(ServerConnection& connection);
    // Ends the wait for a plan, with the stop that its statement got.
    std::optional<StatementStopReason> EndPlanHold(ServerConnection& connection);
    void ReplyStopped(ServerConnection& connection, StatementStopReason reason, bool keep_reply_credit = false);
    bool ReserveReply(ServerConnection& connection, std::size_t bytes, bool control);
    bool ReserveReply(ServerConnection& connection, std::size_t bytes, server_detail::ConnectionByteBudget& pool);
    bool RejectProtocol(ServerConnection& connection, const std::exception& error);
    void ExpireFrame(ServerConnection& connection);
    void ReplyTerminalInputError(ServerConnection& connection, std::string response);
    void RestartPieceDeadline(ServerConnection& connection, std::chrono::steady_clock::time_point now);
    // One connection's step on this thread; its failure closes only it.
    template <bool Measure = false>
    void Serve(std::shared_ptr<ServerConnection>& connection, bool first_service);
    // A worker gives a statement behind AFTER up to wait. It keeps nothing of
    // the credit that other statements need. False if too many wait already.
    bool HoldWaitingRead(ServerConnection& connection);
    // Whether that statement still waits. If not, a worker goes on.
    bool StillWaits(ServerConnection& connection);
    // Whether its client closed the connection. Takes no input.
    static bool ClientGone(ServerConnection& connection);
    void Abandon(std::shared_ptr<ServerConnection>& connection, const std::exception& error);
    template <bool Measure> void PumpCredits();
    // Charges a request for the kept frame lengths its headers gave so far;
    // false when `pool` cannot hold them.
    bool ChargeInput(ServerConnection& connection, server_detail::ConnectionByteBudget& pool);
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
    // Lines, parameters and buffered input of statements that wait for a
    // position. Each one is charged a minimum, which bounds their number.
    static constexpr std::size_t kReadWaitBytes = 134217728U, kMinReadWaitBytes = 16384U;
    std::shared_ptr<server_detail::ConnectionByteBudget> read_wait_credit_;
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
    // This thread only: connections whose credit wait ended or expired, and
    // those CheckStatements answered without returning them, to be served.
    std::vector<std::shared_ptr<ServerConnection>> credit_ready_, touched_;
    // During the cut a worker owns the connection, and IdleIo only checks for
    // peer input. On success the same poller registration goes to the stream.
    std::vector<std::shared_ptr<BackupInput>> incoming_backup_inputs_;
    std::mutex backup_mutex_;
    std::condition_variable backup_ready_;
    // The catalog's single-backup lease allows only one job at a time.
    std::shared_ptr<ServerConnection> backup_job_{};
    bool backup_stopping_ = false;
    std::thread backup_producer_;
};
}  // namespace chunkdb
