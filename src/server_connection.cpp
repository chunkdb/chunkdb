#include "chunkdb/server.hpp"

#include "chunkdb/logging.hpp"
#include "cql_lexer.hpp"
#include "server_feed.hpp"
#include "server_idle.hpp"

#include <algorithm>
#include <climits>

namespace chunkdb {
using namespace server_detail;

namespace {
enum class BufferedRequest { kNone, kPing, kPoint };

// Only admit a complete frame-free point request or a bare PING while output
// is pending. Everything else uses the normal parser after that output drains.
BufferedRequest LookAhead(const PendingLineBuffer& pending, std::size_t max_line_bytes) {
    const auto input = std::string_view(pending.bytes).substr(pending.cursor);
    if (input.size() >= 5U && Protocol::CommandEquals(input.substr(0U, 4U), "PING") &&
        ((max_line_bytes >= 5U && input[4] == '\n') ||
            (max_line_bytes >= 6U && input.substr(4U, 2U) == "\r\n"))) return BufferedRequest::kPing;
    const auto end = input.substr(0U, max_line_bytes).find('\n');
    if (end == std::string_view::npos) return BufferedRequest::kNone;
    const auto line = input.substr(0U, end + 1U);
    auto words = line;
    const auto verb = cql::lexer::TakeRequestWord(words);
    if ((Protocol::CommandEquals(verb, "GET") || Protocol::CommandEquals(verb, "SET") ||
        Protocol::CommandEquals(verb, "DELETE")) &&
        Protocol::CommandEquals(cql::lexer::TakeRequestWord(words), "BLOCK") && !cql::MayHaveParameters(line))
        return BufferedRequest::kPoint;
    return BufferedRequest::kNone;
}
}

bool ChunkServer::HandleClient(
#ifdef _WIN32
    std::uintptr_t client_socket
#else
    int client_socket
#endif
    , const std::shared_ptr<ServerConnection>& connection, WorkerWait& wait, bool keep_connection) {
    (void)client_socket;
    if (connection->phase != ServerConnection::Phase::kReady)
        throw std::logic_error("statement worker requires a complete request");
    const auto io = IdleIoHandle();
    if (!io) return false;
    auto& session = connection->session;
    // Authentication can wait in user admission or on a rights snapshot.
    // Slow-statement logging and deadline registration can also wait. Drain
    // the previous reply before admitting another command in those modes.
    const bool gather = keep_connection && !engine_->config_.require_auth && engine_->config_.slow_statement_ms == 0U &&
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
    std::shared_ptr<PipelineReply> prefix;
    struct ReleasePrefix {
        IdleIo& io;
        const std::shared_ptr<PipelineReply>& reply;
        ~ReleasePrefix() { if (reply && reply->armed) io.ReleasePipelineReply(reply); }
    } release{*io, prefix};
    // Try the record mutex before staging output. Only a bare PING can keep
    // it through publication; point admission can wait while output drains.
    std::unique_lock record_lock(connection->record->mutex, std::defer_lock);
    const auto stage_reply = [&](std::chrono::steady_clock::time_point replied) {
        if (!prefix) {
            auto credit = io->pipeline_output_credit_->TryAcquire(PipelineReply::kMaxBytes);
            if (!credit) return false;
            prefix = std::make_shared<PipelineReply>(std::move(credit), *connection->output_deadline);
        }
        std::unique_lock lock(prefix->mutex, std::defer_lock);
        if (prefix->armed) lock.lock();
        if (prefix->writing || prefix->failed || replied >= prefix->deadline || !record_lock.try_lock()) {
            return false;
        }
        prefix->Append(connection->response);
        return true;
    };
    const auto pack_replies = [&] {
        if (!prefix) return true;
        if (prefix->armed) io->ReleasePipelineReply(prefix);
        if (prefix->failed) return false;
        if (prefix->offset == prefix->size) {
            connection->completed_replies += prefix->replies;
            prefix.reset();
            return true;
        }
        connection->response_replies = prefix->replies + 1U;
        connection->output_deadline = prefix->deadline;
        connection->io_wait = prefix->wait;
        if (!prefix->writing && !connection->reply_continuation && !session.Watching() &&
            connection->response.size() <= PipelineReply::kMaxBytes - prefix->size) {
            prefix->Append(connection->response);
            std::string{}.swap(connection->response);
        }
        connection->response_prefix = std::move(prefix);
        return true;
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
                if (!pack_replies()) return false;
                return park();
            }
            std::optional<StatementStopReason> stopped;
            const bool in_transaction = !connection->pending.empty() && session.transaction != nullptr;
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
                if (prefix && prefix->armed) {
                    // Starting execution and failing the deferred transport
                    // arbitrate here. Storage runs with neither mutex held.
                    std::lock_guard lock(prefix->mutex);
                    if (prefix->failed || (prefix->offset != prefix->size &&
                        std::chrono::steady_clock::now() >= prefix->deadline)) return false;
                }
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
                io->ReplyStopped(*connection, *stopped, static_cast<bool>(prefix));
                if (!pack_replies()) return false;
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
                if (!pack_replies()) return false;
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
            auto next_request = BufferedRequest::kNone;
            if (!connection->pending.empty() && gather && (!prefix || prefix->replies < PipelineReply::kMaxReplies - 1U) &&
                !connection->response.empty() && connection->response.size() < PipelineReply::kMaxBytes - (prefix ? prefix->size : 0U) &&
                !connection->reply_continuation && !connection->irreversible_reply && !session.close_after_reply &&
                !session.Watching() && !in_transaction && !session.transaction &&
                (next_request = LookAhead(connection->pending, config_.max_line_bytes)) != BufferedRequest::kNone &&
                io->data_line_credit_->Owns(connection->line_credit) && stage_reply(replied)) {
                std::string{}.swap(connection->response);
                io->ResetRequest(*connection, true);
                connection->phase = ServerConnection::Phase::kInput;
                if (prefix->armed || next_request == BufferedRequest::kPoint) record_lock.unlock();
                if (next_request == BufferedRequest::kPoint && !prefix->armed) {
                    // Publish before parsing or registering the successor.
                    // Session controls can take the record mutex even if
                    // publication stalls, and IdleIo can send the prefix.
                    const auto timeout = std::chrono::milliseconds(config_.client_io_timeout_ms);
                    auto delay = std::chrono::milliseconds(2);
                    if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                        delay = hook->PipelineFlushDelay(delay);
                    const auto ready = prefix->deadline - timeout + std::min(delay, timeout / 2);
                    io->ArmPipelineReply(connection, prefix, ready);
                }
            } else {
                next_request = BufferedRequest::kNone;
                if (!pack_replies()) return false;
                if (!keep_connection) return park();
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
                if (prefix) {
                    // A complete frame-free request cannot need another read or
                    // a control handoff. An admission error follows the prefix.
                    if (connection->phase != ServerConnection::Phase::kReply)
                        throw std::logic_error("buffered request did not reach admission");
                    if (!pack_replies()) return false;
                }
                return park();
            }
            if (next_request == BufferedRequest::kPoint)
                if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                    hook->Run(FeedDeliveryTestHook::Point::kBeforeBufferedPointExecution, session.connection_id);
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
