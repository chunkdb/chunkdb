#include "chunkdb/server.hpp"

#include "chunkdb/logging.hpp"
#include "cql_lexer.hpp"
#include "server_feed.hpp"
#include "server_idle.hpp"
#include "server_request_timing.hpp"
#include "server_receive_spin.hpp"

#include <algorithm>
#include <optional>
#include <span>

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

template <bool Measure, typename Lookup>
bool ChunkServer::ParkClient(const std::shared_ptr<ServerConnection>& connection, Lookup lookup) {
    try {
        if (const auto& io = lookup(); io && io->template Add<Measure>(connection)) return true;
    } catch (const std::exception& error) {
        LogMessage(LogLevel::kError, LogComponent::kServer,
            "connection transport hand-off failed", {{"error", error.what()}});
    }
    return false;
}

template <bool Measure, bool Spin>
bool ChunkServer::HandleClient(const std::shared_ptr<ServerConnection>& connection, WorkerState& worker,
    bool keep_connection) {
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
    // A connection handed back is the I/O thread's to dispatch. Release idle
    // credits and count the worker as free before publishing the handoff.
    const auto park = [&] {
        if constexpr (Spin) connection->quick_worker_reads = 0U;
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
        FreeWorker(worker);
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire);
            hook && connection->phase == ServerConnection::Phase::kInput && !connection->input_deadline &&
            connection->pending.empty() && connection->request_line.empty() && !session.Watching())
            hook->Run(FeedDeliveryTestHook::Point::kBeforeWorkerIdleHandoff, session.connection_id);
        return ParkClient<Measure>(connection, [&io]() -> const auto& { return io; });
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
                const auto prepare_backup = [&](const auto& prepare) {
                    io->PrepareBackup(*connection, control, prepare, close_on_stream_error);
                };
                struct Transport final : BackupStreamTransport {
                    Transport(const decltype(prepare_backup)& prepare, ServerConnection& connection)
                        : prepare(prepare), connection(connection) {}
                    void Prepare(const std::function<std::unique_ptr<BackupStreamSource>()>& factory) override {
                        prepare(factory);
                    }
                    bool DeferCompletion(std::chrono::steady_clock::time_point started, StatementLogInfo&& info) override {
                        if (!connection.backup_output) return false;
                        connection.backup_output->admitted = started;
                        connection.backup_output->log = std::move(info);
                        return true;
                    }
                    const decltype(prepare_backup)& prepare;
                    ServerConnection& connection;
                } transport(prepare_backup, *connection);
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
                if constexpr (Measure) {
                    if (const auto& timing = connection->request_timing) timing->ExecutionStarted();
                }
                connection->response = plan.plan == CommandEngine::PayloadPlan::kDiscard ?
                    engine_->RejectPayload(session, connection->request_line, plan.reject_response) :
                    !connection->payload_rejection.empty() ? engine_->RejectPayload(session, connection->request_line,
                        std::move(connection->payload_rejection)) :
                    engine_->ExecutePlanned(session, connection->request_line, connection->parameters,
                        &connection->reply_continuation, &reserve_reply, &transport, plan.parsed_block.get());
                if (connection->backup_output) {
                    connection->phase = ServerConnection::Phase::kBackup;
                    connection->io_wait = 0;
                    connection->read_ready = false;
                    if (park()) return true;
                    io->CancelPreparedBackup(*connection);
                    return false;
                }
                if constexpr (Measure) {
                    if (const auto& timing = connection->request_timing) timing->ReplyBuilt();
                }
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
                if (!io->Write<Measure>(*connection, true, replied)) return false;
                if (connection->phase != ServerConnection::Phase::kInput || session.Watching()) return park();
                if constexpr (Spin) {
                    if (!connection->tls && !session.transaction && !connection->pending.empty() &&
                        workers_short_.load(std::memory_order_acquire)) return park();
                }
            }
            // Take buffered input or make one brief attempt to retain the worker.
            // If it brings no bytes, the shared I/O owner waits for input.
            if (connection->pending.empty()) {
                int recv_flags = 0;
                bool readable = false;
                [[maybe_unused]] std::optional<std::chrono::steady_clock::time_point> spin_deadline;
#ifndef _WIN32
                if constexpr (Spin) {
                    if (!connection->tls && !session.transaction &&
                        connection->idle_deadline - replied > std::chrono::milliseconds(2 * kWorkerReceiveWaitMs)) {
                        const auto yield = [&] {
                            return !running_.load() || workers_short_.load(std::memory_order_acquire) ||
                                connection->record->killed.load();
                        };
                        if (!yield()) {
                            const auto now = std::chrono::steady_clock::now();
                            if (connection->idle_deadline - now <= std::chrono::milliseconds(2 * kWorkerReceiveWaitMs))
                                return park();
                            spin_deadline = now + std::chrono::microseconds(config_.worker_recv_spin_us);
                            if (connection->quick_worker_reads == kReceiveSpinWarmReads) {
                                const auto outcome = SpinForSocketRead(connection->socket, *spin_deadline, yield,
                                    config_.worker_recv_spin_counter.get());
                                if (outcome == ReceiveSpinOutcome::kYield || yield())
                                    return !connection->record->killed.load() && park();
                                readable = outcome == ReceiveSpinOutcome::kReady;
                                if (readable) recv_flags = MSG_DONTWAIT;
                            }
                        }
                    }
                }
#endif
                const auto next = readable ? NextRequest::kRead : PrepareWorkerReceive(worker, *connection, replied);
                if (next == NextRequest::kClose) return false;
                connection->read_ready = false;
                if (next != NextRequest::kRead) return park();
                if (!io->Read(*connection, recv_flags)) return false;
                if constexpr (Spin) {
                    auto& streak = connection->quick_worker_reads;
                    streak = ReceiveSpinStreak(streak,
                        spin_deadline && connection->received_at && *connection->received_at <= *spin_deadline);
                }
                if (connection->pending.empty()) return !connection->record->killed.load() && park();
            }
            try { (void)io->Parse<Measure>(*connection, true, record_lock.owns_lock()); }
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
        if (connection->backup_output) io->CancelPreparedBackup(*connection);
        LogMessage(LogLevel::kError, LogComponent::kServer,
            "statement connection closed", {{"error", error.what()}});
    }
    return false;
}

template bool ChunkServer::HandleClient<false, false>(
    const std::shared_ptr<ServerConnection>&, WorkerState&, bool);
template bool ChunkServer::HandleClient<true, false>(
    const std::shared_ptr<ServerConnection>&, WorkerState&, bool);

template bool ChunkServer::HandleClient<false, true>(
    const std::shared_ptr<ServerConnection>&, WorkerState&, bool);
template bool ChunkServer::HandleClient<true, true>(
    const std::shared_ptr<ServerConnection>&, WorkerState&, bool);

bool ChunkServer::ParkClient(const std::shared_ptr<ServerConnection>& connection) {
    return ParkClient<false>(connection, [this] { return IdleIoHandle(); });
}

#ifdef CHUNKDB_WITH_OPENSSL
ChunkServer::NextRequest ChunkServer::AwaitTlsWorkerInput(WorkerState& worker, const ServerConnection& connection) {
    if (connection.read_ready) return NextRequest::kRead;
    if (!worker.tls_poller || !running_.load() || workers_short_.load(std::memory_order_acquire))
        return NextRequest::kReturn;
    if (connection.record->killed.load()) return NextRequest::kClose;
    if (connection.idle_deadline - std::chrono::steady_clock::now() <=
        std::chrono::milliseconds(2 * kWorkerReceiveWaitMs)) return NextRequest::kReturn;

    bool yielded = false;
    SocketInterest input{connection.socket, POLLIN, 0};
    try {
        auto& poller = *worker.tls_poller;
        // Drain before publishing the waiter. Dispatch and stop publish under
        // the same mutex, so a wake in the gap before poll stays readable.
        poller.DrainWake();
        {
            std::lock_guard lock(pending_clients_mutex_);
            if (!running_.load() || pending_clients_.size() > free_workers_ + tls_yielding_workers_)
                return NextRequest::kReturn;
            tls_waiters_.push_back(&worker); // Reserved at worker startup.
            worker.tls_wait_index = tls_waiters_.size() - 1U;
        }
        struct Registration {
            ChunkServer& server;
            WorkerState& worker;
            bool& yielded;
            ~Registration() {
                std::lock_guard lock(server.pending_clients_mutex_);
                yielded = !worker.tls_wait_index;
                if (yielded) --server.tls_yielding_workers_;
                else server.RemoveTlsWaiterLocked(worker);
            }
        } registration{*this, worker, yielded};
        auto timeout_ms = static_cast<int>(kWorkerReceiveWaitMs);
        if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire)) {
            timeout_ms = hook->TlsWorkerWaitTimeout(connection.session.connection_id, timeout_ms);
            hook->Run(FeedDeliveryTestHook::Point::kBeforeWorkerReceive, connection.session.connection_id);
        }
        (void)poller.Wait(std::span(&input, 1U), timeout_ms);
    } catch (const std::runtime_error& error) {
        // The registration is gone before the wake channel is closed.
        worker.tls_poller.reset();
        LogMessage(LogLevel::kWarn, LogComponent::kServer,
            "TLS worker readiness wait failed; returning connections to the I/O owner", {{"error", error.what()}});
        return NextRequest::kReturn;
    }
    // SSL_read stays nonblocking. Return to IdleIo on timeout, interruption
    // or yield. If yield races client readiness, the level-triggered poller
    // will see the unread bytes after the handoff.
    if (connection.record->killed.load()) return NextRequest::kClose;
    if (yielded || input.ready == 0 || !running_.load() || workers_short_.load(std::memory_order_acquire))
        return NextRequest::kReturn;
    return NextRequest::kRead;
}
#endif

ChunkServer::NextRequest ChunkServer::PrepareWorkerReceive(
    [[maybe_unused]] WorkerState& worker, ServerConnection& connection, std::chrono::steady_clock::time_point replied) {
#ifdef CHUNKDB_WITH_OPENSSL
    if (connection.tls) return AwaitTlsWorkerInput(worker, connection);
#endif
#ifdef _WIN32
    // A Windows socket is indeterminate after a receive times out.
    (void)connection;
    (void)replied;
    return NextRequest::kReturn;
#else
    // Use the same clock reading as the writer. Leave room for the receive
    // and timer rounding before the idle deadline.
    if (connection.idle_deadline - replied <= std::chrono::milliseconds(2 * kWorkerReceiveWaitMs))
        return NextRequest::kReturn;
    // A request queued after this check waits for the receive like one
    // queued during it, so the published shortage needs no mutex here.
    if (!running_.load() || workers_short_.load(std::memory_order_acquire)) return NextRequest::kReturn;
    if (connection.record->killed.load()) return NextRequest::kClose;
    std::string error;
    if (!connection.worker_recv_timeout) {
        // Set once per connection; a nonblocking socket ignores it.
        if (!ConfigureSocketRecvTimeout(connection.socket, kWorkerReceiveWaitMs, &error)) {
            LogMessage(LogLevel::kWarn, LogComponent::kServer,
                "worker receive timeout unavailable; returning to the I/O owner", {{"error", error}});
            return NextRequest::kReturn;
        }
        connection.worker_recv_timeout = true;
    }
    if (!connection.worker_blocking) {
        if (!SetSocketNonBlocking(connection.socket, false, &error)) {
            LogMessage(LogLevel::kWarn, LogComponent::kServer,
                "worker blocking receive unavailable; returning to the I/O owner", {{"error", error}});
            return NextRequest::kReturn;
        }
        connection.worker_blocking = true;
    }
    // From here on a queued request, KILL or stop waits for the receive to end.
    if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kBeforeWorkerReceive, connection.session.connection_id);
    return NextRequest::kRead;
#endif
}

void ChunkServer::FreeWorker(WorkerState& worker) noexcept {
    if (!std::exchange(worker.holding, false)) return;
    std::lock_guard lock(pending_clients_mutex_);
    ++free_workers_;
    PublishWorkerShortageLocked();
}

void ChunkServer::PublishWorkerShortageLocked() noexcept {
    workers_short_.store(pending_clients_.size() > free_workers_, std::memory_order_release);
}

void ChunkServer::RemoveTlsWaiterLocked(WorkerState& worker) noexcept {
    const auto index = *worker.tls_wait_index;
    auto* last = tls_waiters_.back();
    tls_waiters_[index] = last;
    last->tls_wait_index = index;
    tls_waiters_.pop_back();
    worker.tls_wait_index.reset();
}

template <bool Measure>
void ChunkServer::DispatchClient(std::shared_ptr<ServerConnection>& connection) {
    // IdleIo dispatches and is joined before the worker states are destroyed.
    // Wake after releasing the mutex the selected worker needs to take its slot.
    struct DirectWake {
        WorkerState* worker = nullptr;
        ~DirectWake() { if (worker) worker->pending_ready.notify_one(); }
    } wake;
    {
        std::lock_guard lock(pending_clients_mutex_);
        if (running_.load()) {
            if (pending_clients_.size() >= config_.max_pending_clients) {
                dispatch_refused_ = true;
                if (auto* hook = delivery_test_hook_.load(std::memory_order_acquire))
                    hook->Run(FeedDeliveryTestHook::Point::kIdleQueueBackpressure, pending_clients_.size());
                return;
            }
            auto* hook = delivery_test_hook_.load(std::memory_order_acquire);
            if (hook) hook->Run(FeedDeliveryTestHook::Point::kBeforeResumedClientQueue, 0U);
            PendingClient client{.resumed = connection, .statement = connection->record->statement};
            // Plain workers park only when the FIFO is empty. Prefer the
            // last to park so sparse arrivals can reuse a warm worker.
            if (!parked_workers_.empty()) {
                wake.worker = parked_workers_.back();
                parked_workers_.pop_back();
                wake.worker->assigned = std::move(client);
                --free_workers_;
            } else pending_clients_.push(std::move(client));
            const auto dispatched = std::move(connection);
            dispatched->worker_queued = true;
            if constexpr (Measure) {
                if (const auto& timing = dispatched->request_timing) timing->Dispatched(wake.worker != nullptr);
            }
            if (!wake.worker) {
                PublishWorkerShortageLocked();
                if (!tls_waiters_.empty() && pending_clients_.size() > free_workers_ + tls_yielding_workers_) {
                    auto& waiter = *tls_waiters_.back();
                    RemoveTlsWaiterLocked(waiter);
                    ++tls_yielding_workers_;
                    waiter.tls_poller->Wake();
                }
                if (shared_worker_queue_) pending_clients_cv_.notify_one();
                engine_->metrics()->SetPendingConnections(pending_clients_.size());
            }
            if (hook) {
                hook->Run(FeedDeliveryTestHook::Point::kAfterStatementQueued, dispatched->session.connection_id);
                if (wake.worker)
                    hook->Run(FeedDeliveryTestHook::Point::kAfterDirectWorkerDispatch, dispatched->session.connection_id);
            }
            return;
        }
    }
    CloseClient(*connection);
    connection.reset();
}

template void ChunkServer::DispatchClient<false>(std::shared_ptr<ServerConnection>&);
template void ChunkServer::DispatchClient<true>(std::shared_ptr<ServerConnection>&);
}  // namespace chunkdb
