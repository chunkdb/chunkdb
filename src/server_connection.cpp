#include "chunkdb/server.hpp"

#include "chunkdb/logging.hpp"
#include "server_feed.hpp"
#include "server_idle.hpp"

#include <algorithm>
#include <array>
#include <climits>

namespace chunkdb {
using namespace server_detail;

namespace {
// Looking ahead is safe only for work that does not wait on storage or a
// transaction. Check only the complete, frame-free spelling at the cursor.
bool BufferedPing(const PendingLineBuffer& pending, std::size_t max_line_bytes) {
    const auto input = std::string_view(pending.bytes).substr(pending.cursor);
    if (input.size() < 5U || !Protocol::CommandEquals(input.substr(0, 4U), "PING")) return false;
    return (max_line_bytes >= 5U && input[4] == '\n') ||
        (max_line_bytes >= 6U && input.substr(4U, 2U) == "\r\n");
}
}

bool ChunkServer::HandleClient(
#ifdef _WIN32
    std::uintptr_t client_socket
#else
    int client_socket
#endif
    , const std::shared_ptr<ServerConnection>& connection, WorkerWait& wait) {
    (void)client_socket;
    if (connection->phase != ServerConnection::Phase::kReady)
        throw std::logic_error("statement worker requires a complete request");
    const auto io = IdleIoHandle();
    if (!io) return false;
    auto& session = connection->session;
    // Authentication can wait in user admission or on a rights snapshot.
    // Slow-statement logging and deadline registration can also wait. Drain
    // the previous reply before admitting another command in those modes.
    const bool gather = !engine_->config_.require_auth && engine_->config_.slow_statement_ms == 0U &&
        session.hello_options.statement_timeout_ms.value_or(config_.statement_timeout_ms) == 0U;
    // A connection handed back is the I/O thread's to dispatch: return what
    // its waiting worker kept, and free the worker first, so that dispatch
    // counts it.
    const auto park = [&] {
        // The I/O thread needs its nonblocking socket back.
        if (connection->worker_blocking) {
            std::string error;
            if (!SetSocketNonBlocking(connection->socket, true, &error)) {
                LogMessage(LogLevel::kWarn, LogComponent::kServer,
                    "failed to restore nonblocking client I/O; closing connection", {{"error", error}});
                return false;
            }
            connection->worker_blocking = false;
        }
        io->ReleaseKept(*connection);
        FreeWorker(wait);
        return ParkClient(connection);
    };
    // An ordinary reply reservation covers this prefix and the next PING's
    // bounded reply. No further input is read while a prefix is staged.
    constexpr std::size_t kPrefixBytes = 512U;
    constexpr std::size_t kMaxReplies = 16U;
    std::array<char, kPrefixBytes> prefix;
    std::size_t prefix_size = 0U;
    std::size_t prefix_replies = 0U;
    std::chrono::steady_clock::time_point first_deadline{};
    // A session-control request can hold this mutex while inspecting a
    // connection. Try it before staging output and carry it through PING
    // publication and completion so neither waits with an unwritten prefix.
    std::unique_lock record_lock(connection->record->mutex, std::defer_lock);
    const auto pack_replies = [&] {
        if (prefix_replies == 0U) return;
        if (connection->reply_credit_bytes < kPrefixBytes ||
            connection->response.capacity() > connection->reply_credit_bytes - kPrefixBytes)
            throw std::logic_error("buffered PING reply exceeds its reservation");
        connection->response.insert(0U, prefix.data(), prefix_size);
        if (connection->response.capacity() > connection->reply_credit_bytes - kPrefixBytes)
            throw std::logic_error("gathered reply exceeds its reservation");
        connection->response_replies = prefix_replies + 1U;
        connection->output_deadline = first_deadline;
        prefix_size = prefix_replies = 0U;
    };
    try {
        while (running_.load()) {
            // A statement this worker parsed was published running already.
            auto control = std::move(connection->started_statement);
            if (!control) {
                std::lock_guard lock(connection->record->mutex);
                control = connection->record->statement;
                connection->record->state = "running";
            }
            connection->worker_queued = false;
            if (!io->ReserveReply(*connection, 65536U, false)) {
                if (record_lock.owns_lock()) record_lock.unlock();
                const auto stopped = control->Complete();
                connection->parameters.clear();
                connection->payload_credit.reset();
                if (stopped) io->ReplyStopped(*connection, *stopped);
                else io->Reply(*connection, Protocol::Error("BUSY", "reply admission budget is full", {{"reason", "reply_budget"}}));
                pack_replies();
                return park();
            }
            std::optional<StatementStopReason> stopped;
            {
                ScopedStatementControl context(control.get());
                bool close_on_stream_error = false;
                const auto stream_backup = [&](const auto& produce) {
                    io->StreamBackup(*connection, wait, control, produce, close_on_stream_error);
                };
                struct Transport final : BackupStreamTransport {
                    explicit Transport(const decltype(stream_backup)& stream) : stream(stream) {}
                    void Run(const std::function<void(const BackupStreamWrite&)>& produce) override { stream(produce); }
                    const decltype(stream_backup)& stream;
                } transport(stream_backup);
                const std::function<void(std::size_t)> reserve_reply = [&](std::size_t bytes) {
                    if (!io->ReserveReply(*connection, bytes, false))
                        throw ReplyAdmissionError("reply capture budget is full");
                };
                const auto& plan = connection->payload;
                connection->response = plan.plan == CommandEngine::PayloadPlan::kDiscard ?
                    engine_->RejectPayload(session, connection->request_line, plan.reject_response) :
                    !connection->payload_rejection.empty() ? engine_->RejectPayload(session, connection->request_line,
                        std::move(connection->payload_rejection)) :
                    engine_->ExecutePlanned(session, connection->request_line, connection->parameters,
                        &connection->reply_continuation, &reserve_reply, &transport, plan.parsed_block.get());
                connection->payload.parsed_block.reset();
                if (close_on_stream_error) return false;
                stopped = control->Complete(&connection->irreversible_reply);
                if (stopped) {
                    connection->reply_continuation.reset();
                    if (*stopped != StatementStopReason::kKilled) connection->response = StatementStoppedReply(*stopped);
                    session.watch.reset();
                    session.catalog_watch.reset();
                    if (session.slot_watch) session.slot_watch->Cancel();
                    session.slot_watch.reset();
                }
            }
            connection->parameters.clear();
            connection->payload_credit.reset();
            if (stopped == StatementStopReason::kKilled) {
                // A started stream already returned through close_on_stream_error.
                if (record_lock.owns_lock()) record_lock.unlock();
                io->ReplyStopped(*connection, *stopped, prefix_replies != 0U);
                pack_replies();
                return park();
            }
            const auto encoded_buffer = connection->response.capacity() + (connection->reply_continuation ? 65536U : 0U);
            if (connection->record->killed.load() && !connection->irreversible_reply) return false;
            if (!io->ReserveReply(*connection, encoded_buffer, false)) {
                // A lost reply after an irreversible decision is ambiguous, never a retryable refusal.
                if (connection->irreversible_reply) return false;
                if (record_lock.owns_lock()) record_lock.unlock();
                connection->reply_continuation.reset();
                std::string{}.swap(connection->response);
                io->Reply(*connection, Protocol::Error("BUSY", "reply capture budget is full", {{"reason", "reply_budget"}}));
                pack_replies();
                return park();
            }
            if (connection->watch_slot) {
                // Failed watch admission returns capacity before the refusal is sent.
                if (!session.Watching()) {
                    connection->watch_slot = false;
                    watch_count_.fetch_sub(1U);
                } else if (session.slot_watch && connection->response.starts_with('%')) {
                    // The reply can be observed before the feed I/O thread starts
                    // delivery. From here the socket goes to that thread or closes.
                    session.slot_watch->MarkTakeoverReady();
                }
            }
            connection->response_offset = 0U;
            if (!record_lock.owns_lock()) record_lock.lock();
            connection->record->state = "writing";
            record_lock.unlock();
            connection->response_write_size = 0;
            connection->phase = ServerConnection::Phase::kReply;
            connection->io_wait = POLLOUT;
            // The one clock reading after execution starts the output deadline,
            // and the idle deadline and bounded receive of a reply finished at once.
            const auto replied = std::chrono::steady_clock::now();
            connection->output_deadline = replied + std::chrono::milliseconds(config_.client_io_timeout_ms);
            if (!connection->pending.empty() && gather && prefix_replies < kMaxReplies - 1U &&
                !connection->response.empty() && connection->response.size() <= kPrefixBytes - prefix_size &&
                connection->response.capacity() <= kPrefixBytes && !connection->reply_continuation &&
                !connection->irreversible_reply && !session.close_after_reply && !session.Watching() &&
                !session.transaction && BufferedPing(connection->pending, config_.max_line_bytes) &&
                (prefix_replies == 0U || replied < first_deadline) &&
                io->data_line_credit_->Owns(connection->line_credit) && record_lock.try_lock()) {
                if (prefix_replies == 0U) first_deadline = *connection->output_deadline;
                std::copy(connection->response.begin(), connection->response.end(), prefix.data() + prefix_size);
                prefix_size += connection->response.size();
                ++prefix_replies;
                std::string{}.swap(connection->response);
                io->ResetRequest(*connection, true);
                connection->phase = ServerConnection::Phase::kInput;
            } else {
                pack_replies();
                if (!io->Write(*connection, true, replied)) return false;
                if (connection->phase != ServerConnection::Phase::kInput || session.Watching()) return park();
            }
            // The first wait after a reply is the bounded receive, then the poller.
            bool receive = true;
            while (connection->pending.empty()) {
                const auto brief = receive ? AwaitReceive(*connection, replied) : std::nullopt;
                receive = false;
                const auto next = brief ? *brief : AwaitNextRequest(wait, *connection);
                if (next == NextRequest::kClose) return false;
                if (next == NextRequest::kReturn) return park();
                connection->read_ready = false;
                const bool alive = io->Read(*connection);
                if (!alive) return false;
                // Nothing arrived: keep waiting, unless part of a TLS record, a TLS
                // write or credit is waited for, which the I/O owner times.
                if (connection->pending.empty() && (connection->input_deadline || connection->io_wait != POLLIN ||
                    connection->waiting_line_credit || connection->waiting_credit)) return park();
            }
            try { (void)io->Parse(*connection, true, record_lock.owns_lock()); }
            catch (const std::runtime_error& error) {
                if (record_lock.owns_lock()) record_lock.unlock();
                if (!io->RejectProtocol(*connection, error)) return false;
            } catch (const std::invalid_argument& error) {
                if (record_lock.owns_lock()) record_lock.unlock();
                if (!io->RejectProtocol(*connection, error)) return false;
            }
            if (connection->phase != ServerConnection::Phase::kReady) {
                if (record_lock.owns_lock()) record_lock.unlock();
                if (prefix_replies != 0U) {
                    // An already-buffered PING can be refused at admission, but
                    // cannot need more input or a control handoff.
                    if (connection->phase != ServerConnection::Phase::kReply)
                        throw std::logic_error("buffered PING did not reach admission");
                    pack_replies();
                }
                return park();
            }
        }
    } catch (const std::exception& error) {
        LogMessage(LogLevel::kError, LogComponent::kServer,
            "statement connection closed", {{"error", error.what()}});
    }
    return false;
}

bool ChunkServer::ParkClient(const std::shared_ptr<ServerConnection>& connection) {
    try {
        if (auto io = IdleIoHandle(); io && io->Add(connection)) return true;
    } catch (const std::exception& error) {
        LogMessage(LogLevel::kError, LogComponent::kServer,
            "connection transport hand-off failed", {{"error", error.what()}});
    }
    return false;
}

// The worker that wrote a reply first waits with one receive bounded by
// kWorkerReceiveWaitMs, the single system call main's worker makes, while no
// queued request needs it. A request queued meanwhile, KILL and stop take
// effect when that receive returns; no wake reaches it.
std::optional<ChunkServer::NextRequest> ChunkServer::AwaitReceive(
    ServerConnection& connection, std::chrono::steady_clock::time_point replied) {
#ifdef _WIN32
    // A Windows socket is indeterminate after a receive times out.
    (void)connection;
    (void)replied;
    return std::nullopt;
#else
    // OpenSSL keeps record state across reads; its nonblocking reads stay with the poller.
    if (connection.tls) return std::nullopt;
    // The reply was sent after `replied` by one send that waits at most
    // kWorkerReceiveWaitMs, so the receive ends by the idle deadline when
    // twice that bound remained at `replied`.
    if (connection.idle_deadline - replied <= std::chrono::milliseconds(2 * kWorkerReceiveWaitMs)) return std::nullopt;
    // A request queued after this check waits for the receive like one
    // queued during it, so the published shortage needs no mutex here.
    if (!running_.load() || workers_short_.load(std::memory_order_acquire)) return NextRequest::kReturn;
    if (connection.record->killed.load()) return NextRequest::kClose;
    std::string error;
    if (!connection.worker_timeouts) {
        // Set once per connection; a nonblocking socket ignores them.
        if (!ConfigureSocketRecvTimeout(connection.socket, kWorkerReceiveWaitMs, &error) ||
            !ConfigureSocketSendTimeout(connection.socket, kWorkerReceiveWaitMs, &error)) {
            LogMessage(LogLevel::kWarn, LogComponent::kServer,
                "worker receive timeouts unavailable; waiting on the poller", {{"error", error}});
            return std::nullopt;
        }
        connection.worker_timeouts = true;
    }
    if (!connection.worker_blocking) {
        if (!SetSocketNonBlocking(connection.socket, false, &error)) {
            LogMessage(LogLevel::kWarn, LogComponent::kServer,
                "worker blocking receive unavailable; waiting on the poller", {{"error", error}});
            return std::nullopt;
        }
        connection.worker_blocking = true;
    }
    // From here on a queued request, KILL or stop waits for the receive to end.
    if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kBeforeWorkerReceive, connection.session.connection_id);
    return NextRequest::kRead;
#endif
}

// The worker that wrote a reply keeps its idle connection while no queued
// request needs a worker, so the next request needs no hand-off. A queued
// request, KILL, shutdown and the idle deadline return or close it first.
ChunkServer::NextRequest ChunkServer::AwaitNextRequest(WorkerWait& wait, ServerConnection& connection) {
    using Clock = std::chrono::steady_clock;
    if (wait.failed) return NextRequest::kReturn;
    // Decrypted bytes may already wait inside the TLS session.
    if (connection.read_ready) return NextRequest::kRead;
    const auto stop_waiting = [&](const std::runtime_error& error) {
        wait.failed = true;
        LogMessage(LogLevel::kError, LogComponent::kServer,
            "statement worker returns idle connections to the I/O thread", {{"error", error.what()}});
        return NextRequest::kReturn;
    };
    for (;;) {
        // Drain before the scan below, so a wake published after it is kept.
        try { wait.poller.DrainWake(); }
        catch (const std::runtime_error& error) { return stop_waiting(error); }
        struct Registration {
            ChunkServer& server;
            WorkerWait& wait;
            bool registered = false;
            bool yielded = false;
            void Leave() noexcept {
                if (!std::exchange(registered, false)) return;
                std::lock_guard lock(server.pending_clients_mutex_);
                wait.waiting = false;
                wait.connection = nullptr;
                yielded = std::exchange(wait.yield, false);
                if (yielded) {
                    --server.yielding_workers_;
                    server.PublishWorkerShortageLocked();
                }
            }
            ~Registration() { Leave(); }
        } registration{*this, wait};
        {
            std::lock_guard lock(pending_clients_mutex_);
            // Queued requests that free workers will take need no yield.
            if (!running_.load() || pending_clients_.size() > free_workers_ + yielding_workers_)
                return NextRequest::kReturn;
            wait.waiting = true;
            wait.connection = &connection;
            registration.registered = true;
        }
        // A KILL published before the registration sent no wake; one after it did.
        bool ready = false;
        if (!connection.record->killed.load()) {
            // From here on only the wake reports a yield, KILL or stop.
            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeWorkerIdleWait, connection.session.connection_id);
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
                connection.idle_deadline - Clock::now()).count();
            SocketInterest interest{connection.socket, POLLIN, 0};
            try {
                ready = wait.poller.Wait(std::span(&interest, 1U),
                    static_cast<int>(std::clamp<std::int64_t>(remaining, 0, INT_MAX))) && interest.ready != 0;
            } catch (const std::runtime_error& error) {
                registration.Leave();
                return stop_waiting(error);
            }
        }
        registration.Leave();
        if (connection.record->killed.load()) return NextRequest::kClose;
        if (registration.yielded || !running_.load() || Clock::now() >= connection.idle_deadline) {
            // A request that arrived by then is the I/O thread's to read, as if it had polled.
            connection.read_ready = ready;
            return NextRequest::kReturn;
        }
        if (ready) return NextRequest::kRead;
    }
}

void ChunkServer::FreeWorker(WorkerWait& wait) noexcept {
    std::lock_guard lock(pending_clients_mutex_);
    if (!std::exchange(wait.holding, false)) return;
    ++free_workers_;
    PublishWorkerShortageLocked();
}

void ChunkServer::PublishWorkerShortageLocked() noexcept {
    workers_short_.store(pending_clients_.size() > free_workers_ + yielding_workers_, std::memory_order_release);
}

void ChunkServer::WakeWaitingWorker(const ServerConnection& connection) {
    std::lock_guard lock(pending_clients_mutex_);
    for (const auto& wait : worker_waits_)
        if (wait->waiting && wait->connection == &connection) wait->poller.Wake();
}

bool ChunkServer::DispatchClient(const std::shared_ptr<ServerConnection>& connection) {
    {
        std::lock_guard lock(pending_clients_mutex_);
        if (running_.load()) {
            if (pending_clients_.size() >= config_.max_pending_clients) {
                dispatch_refused_ = true;
                if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                    hook->Run(FeedDeliveryTestHook::Point::kIdleQueueBackpressure, pending_clients_.size());
                return false;
            }
            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeResumedClientQueue, 0U);
            pending_clients_.push(PendingClient{.resumed = connection,
                .statement = connection->record->statement,
                .socket = static_cast<decltype(listen_socket_)>(connection->socket),
                .accepted_at = std::chrono::steady_clock::now()});
            connection->worker_queued = true;
            if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterStatementQueued, connection->session.connection_id);
            // A worker waiting on an idle connection returns it when no free
            // worker or yielding one remains for this request. The search starts
            // after the last worker asked, so no one connection always loses its
            // worker first.
            if (pending_clients_.size() > free_workers_ + yielding_workers_) {
                for (std::size_t k = 0U; k < worker_waits_.size(); ++k) {
                    const auto index = (next_yield_ + k) % worker_waits_.size();
                    auto& wait = *worker_waits_[index];
                    if (!wait.waiting || wait.yield) continue;
                    wait.yield = true;
                    ++yielding_workers_;
                    next_yield_ = index + 1U;
                    wait.poller.Wake();
                    break;
                }
            }
            PublishWorkerShortageLocked();
            pending_clients_cv_.notify_one();
            engine_->metrics()->SetPendingConnections(pending_clients_.size());
            return true;
        }
    }
    CloseClient(*connection);
    return true;
}
}  // namespace chunkdb
