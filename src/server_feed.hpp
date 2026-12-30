#pragma once
#include "chunkdb/server.hpp"
#include "request_framing.hpp"
#include "server_deadlines.hpp"
#include "server_poller.hpp"
#include "server_credit.hpp"
#include "statement_control.hpp"
#include "slot_watch.hpp"
#include <array>
#include <deque>
#include <map>
#include <type_traits>
#include <utility>
struct ssl_st;
namespace chunkdb {
struct PipelineReply;
struct BackupOutput;
class RequestTimingConnection;
struct ConnectionRecord {
    std::mutex mutex;
    std::uint64_t incarnation = 0U;
    std::string user, peer, state = "handshake", verb;
    std::shared_ptr<StatementControl> statement;
    std::atomic<bool> killed{false};
    std::atomic<bool> self_kill_reply{false};
};
struct ServerConnection : public std::enable_shared_from_this<ServerConnection> {
    server_detail::SocketHandle socket = server_detail::kInvalidSocket;
    ssl_st* tls = nullptr;
    SessionState session;
    server_detail::PendingLineBuffer pending;
    bool watch_slot = false;
    bool read_ready = false;
    std::size_t completed_replies = 0U;
    std::chrono::steady_clock::time_point idle_deadline{};
    std::optional<std::size_t> recv_timeout_ms;
    enum class Phase { kStarting, kProxy, kTls, kInput, kReady, kReply, kBackup };
    Phase phase = Phase::kStarting;
    short io_wait = POLLIN;
    std::chrono::steady_clock::time_point handshake_deadline{};
    server_detail::PhaseDeadline input_deadline, output_deadline;
    // The clock reading of the read that buffered a request's first bytes,
    // until the Parse that follows it starts its deadlines from it.
    std::optional<std::chrono::steady_clock::time_point> received_at;
    // While waiting for payload credit, or for the end of an installation: the
    // frame or handshake deadline is suspended and this one bounds the wait.
    server_detail::PhaseDeadline credit_deadline;
    bool record_deadline = false;
    std::string handshake_source, proxy_header;
    bool handshake_slot = false;
    std::size_t proxy_size = 16U;
    std::string request_line, payload_rejection, response;
    CommandEngine::PayloadRequest payload;
    std::unique_ptr<server_detail::ParameterFrameDecoder> frames;
    std::vector<std::optional<std::string>> parameters;
    std::size_t response_offset = 0U;
    std::size_t response_replies = 1U; // Logical replies in the current output buffer.
    std::shared_ptr<PipelineReply> response_prefix{}; // A batch, possibly followed by a standalone reply.
    std::shared_ptr<BackupOutput> backup_output{};
    int response_write_size = 0;
    std::unique_ptr<ReplyContinuation> reply_continuation;
    std::shared_ptr<server_detail::ConnectionByteBudget::Credit> line_credit, payload_credit;
    std::shared_ptr<server_detail::ConnectionByteBudget::Credit> reply_credit;
    std::size_t reply_credit_bytes = 0U;
    bool waiting_credit = false, waiting_line_credit = false, control_request = false, framing_started = false;
    bool index_build_request = false;
    // An installation of a directory holds the planning of the line back. The
    // connection then waits as for credit, with `waiting_credit` set too.
    bool waiting_plan = false;
    // Meanwhile it takes the statement's timeout and a CANCEL.
    std::shared_ptr<StatementControl> held_statement;
    std::size_t payload_credit_bytes = 0U;
    std::shared_ptr<ConnectionRecord> record = std::make_shared<ConnectionRecord>();
    // The I/O thread's poller token while it owns the connection; that thread alone uses it.
    std::uint64_t io_token = 0U;
    bool worker_queued = false;
    bool irreversible_reply = false;
    // The socket owner is sending the bounded refusal for a KILL that won
    // before the statement's decision. This reply always closes the socket.
    bool killed_statement_reply = false;
    // A statement its worker parsed, started and published; it runs next.
    std::shared_ptr<StatementControl> started_statement;
    // A statement behind AFTER that has to wait, and whether the I/O thread
    // keeps it from the workers meanwhile.
    std::shared_ptr<ReadTicket> read_ticket{};
    bool read_waiting = false;
    // It waits, and the I/O thread still looks for the end of its client.
    bool read_watched = false;
    // What the statement keeps from its wait to its reply, in place of its
    // line and payload credit.
    std::shared_ptr<server_detail::ConnectionByteBudget::Credit> read_credit{};
    // Only the POSIX worker receive uses blocking mode. Its timeout is set once.
    bool worker_blocking = false, worker_recv_timeout = false;
    // The worker polling this socket, protected by pending_clients_mutex_.
    WorkerState* input_waiter = nullptr;
    // The client's address and "[address]:port": the socket's peer, or the
    // source a PROXY header carried. Set when the connection starts.
    std::string peer_address;
    std::string peer_endpoint;
    // Bench timing follows the same exclusive ownership as request framing.
    std::size_t quick_worker_reads = 0U;
    bool timing_checked = false;
    std::shared_ptr<RequestTimingConnection> request_timing{};
};
static_assert(std::is_nothrow_move_constructible_v<ServerConnection>);
static_assert(std::is_nothrow_move_assignable_v<ServerConnection>);
class FeedIo : public std::enable_shared_from_this<FeedIo>, public SlotWatch::Notifier {
  public:
    explicit FeedIo(ChunkServer& server);
    ~FeedIo() override;
    void Start();
    void Stop();
    void Wake() noexcept;
    // Only the poll loop, without a catch-up sweep of the slot watches: for
    // a change that only the poll loop acts on, such as a rights change.
    void WakePoll() noexcept;
    bool Add(std::shared_ptr<ServerConnection> connection);
    std::unique_ptr<SlotWatchReservation> ReserveSlot();
  private:
    class ReservedSlot;
    friend struct FeedDeliveryTestAccess;
    friend struct AckDeadlineIoTestAccess;
    std::atomic<FeedDeliveryTestHook*> hook_{nullptr};
    struct Watch {
        std::shared_ptr<ServerConnection> connection;
        struct Output { std::shared_ptr<const std::string> bytes; std::optional<std::uint64_t> revision{}; bool charged = false, excess = false; };
        std::deque<Output> output;
        std::size_t offset = 0, bytes = 0;
        bool observe_writes = false;
        int write_size = 0; // TLS retries pin the front buffer and this length.
        short write_wait = POLLOUT, read_wait = POLLIN;
        std::array<char, 4096> input{};
        bool unwatch = false, return_ready = false, close = false, dead = false, read_paused = false;
        bool close_immediate = false;
        bool closing = false; // Wait for the slot worker to release its claim before closing the socket.
        bool right_lost = false;
        bool read_again = true, pull_again = false, write_blocked = false;
        std::optional<SlotWatch::WorkSignal> slot_work{};
        std::size_t share = 0U, buffer_bytes = 0U;
        std::chrono::steady_clock::time_point next_progress{};
        // The deadline covers every member frame and manual excess-pool frames.
        std::size_t excess_frames = 0U;
        std::optional<std::chrono::steady_clock::time_point> write_progress{};
        [[nodiscard]] bool IsMember() const {
            const auto& slot = connection->session.slot_watch;
            return slot && !slot->member_generation().empty();
        }
        // An ordinary CHUNKS watch with unsent output merges its next pushes
        // here; `held` is a push read after them that waits for their frame.
        FeedChunksMerge merge;
        std::shared_ptr<const FeedEntry> held;
        // A successful WATCH AREA reply waiting behind these old-area pushes.
        std::shared_ptr<const std::string> area_reply{};
    };
    void Run();
    // Returns true while the I/O owner still owns this socket.
    bool Serve(Watch& watch, std::uint64_t token, short ready);
    bool CloseWatch(Watch& watch, std::uint64_t token);
    bool RemoveInterest(Watch& watch, std::uint64_t token);
    short Interest(const Watch& watch) const;
    server_detail::ConnectionDeadlines::TimePoint Deadline(const Watch& watch) const;
    void WakeCatchUp() noexcept;
    void WakeSlotSocket(SlotWatch& slot) noexcept override;
    void WakeSlotWork(const SlotWatch& slot, SlotWatch::WorkSignal reason) noexcept override;
    static std::size_t PlainBatchSize() noexcept;
    void QueueSlotArchive(SlotWatch& slot, const std::shared_ptr<SlotWatch::ArchiveOpen>& request) override;
    void RetireSlotFeed(std::list<SlotWatch::RetiredFeed>& feed) noexcept override;
    void OpenSlotArchives(std::size_t worker);
    void CatchUp();
    using WireBatch = std::span<FeedSubscription::WireFrame>;
    void Pull(Watch& watch, std::size_t share, WireBatch* direct = nullptr);
    void AdvanceOrdinary(Watch& watch, WireBatch frames, std::size_t written);
    void Read(Watch& watch);
    void Write(Watch& watch);
    void WritePlain(Watch& watch, WireBatch direct = {});
    void Advance(Watch& watch, std::size_t bytes);
    void Queue(Watch& watch, std::shared_ptr<const std::string> bytes, std::optional<std::uint64_t> revision = {}, bool charged = false, bool excess = false);
    void ReleaseOutput(Watch& watch, const std::shared_ptr<SlotWatch>& slot);
    // Request cleanup without blocking I/O; ready only after the slot claim is released.
    bool ReadyToEnd(Watch& watch);
    [[nodiscard]] std::optional<std::chrono::steady_clock::time_point> WriteDeadline(const Watch& watch) const;
    // Marks a watch dead when deadline-covered output made no write progress for the client I/O timeout;
    // never while cleanup or rebalance prevents the socket from writing.
    bool ExpireStalledWrite(Watch& watch, std::chrono::steady_clock::time_point now);
    void Reject(Watch& watch, std::string message);
    // Whether the user still has READ on the watched table: one atomic load
    // while the users are unchanged. A lost right ends the watch once.
    bool Permitted(Watch& watch);
    ChunkServer& server_;
    server_detail::ReadinessPoller poller_;
    const std::size_t plain_batch_ = PlainBatchSize();
    std::array<FeedSubscription::WireFrame, SlotWatch::kReadyBatch> pulled_ordinary_output_{};
    std::array<SlotWatch::Output, SlotWatch::kReadyBatch> pulled_slot_output_{};
    std::atomic<bool> io_scan_{false};
    std::mutex mutex_;
    std::vector<std::shared_ptr<ServerConnection>> incoming_;
    std::thread thread_;
    std::mutex catchup_mutex_;
    std::condition_variable catchup_cv_;
    bool catchup_stop_ = false, catchup_wake_ = false, catchup_pending_ = false;
    // Shared source publications wake both owners. Slot output and released
    // credit signal the watches that can use them.
    std::atomic<std::size_t> slot_count_{0};
    std::atomic<bool> catchup_signaled_{false};
    struct SlotWork {
        std::shared_ptr<SlotWatch> state{};
        std::optional<server_detail::ConnectionDeadlines::Entry> deadline{};
        bool pending = false;
    };
    struct SlotTableWork {
        std::size_t watches = 0U;
        bool credit = false;
        bool pool_turn = false;
        bool archive_ready = false;
        std::shared_ptr<SlotWatch::ArchiveHistory> history{};
    };
    std::map<std::uint64_t, SlotWork> slots_;
    std::map<const Table*, SlotTableWork> slot_tables_;
    std::size_t reserved_slots_ = 0U; // Reservations own both nodes until publication.
    std::uint64_t next_slot_token_ = 0U;
    std::thread catchup_thread_;
    struct ArchiveJob {
        std::uint64_t token = 0U;
        const Table* table = nullptr;
        std::weak_ptr<SlotWatch> watch{};
        std::weak_ptr<SlotWatch::ArchiveOpen> request{};
    };
    struct ActiveArchiveJob {
        const Table* table = nullptr;
        bool retiring = false;
    };
    std::mutex archive_mutex_;
    std::condition_variable archive_cv_;
    bool archive_stop_ = false;
    std::list<ArchiveJob> archive_jobs_;
    std::list<SlotWatch::RetiredFeed> retired_feeds_;
    std::array<std::thread, 2U> archive_threads_;
    std::array<ActiveArchiveJob, 2U> active_archives_{};
};
}
