#include "server_idle.hpp"

#include "backup.hpp"
#include "chunkdb/logging.hpp"
#include "cql_lexer.hpp"
#include "proxy_protocol.hpp"
#include "replication_reads.hpp"
#include "server_deadlines.hpp"
#include "server_feed.hpp"
#include "server_request_timing.hpp"
#include "server_tls.hpp"
#include "source_address.hpp"

#include <algorithm>
#include <array>
#include <climits>
#include <limits>
#include <new>
#include <unordered_map>

#ifdef CHUNKDB_WITH_OPENSSL
#include <openssl/err.h>
#endif

namespace chunkdb {
using namespace server_detail;
namespace {
std::string HandshakeLimitReply() {
    return Protocol::Error("BUSY", "too many connections before HELLO from this address",
        {{"reason", "handshake_limit"}});
}

bool WouldBlock(int error) {
#ifdef _WIN32
    return error == WSAEWOULDBLOCK;
#else
    return error == EAGAIN || error == EWOULDBLOCK;
#endif
}

// A readiness batch can omit bytes that arrive before the backup decision.
// The backup owner has already put this socket in nonblocking mode.
bool BackupPeerInputPending(const ServerConnection& connection) {
#ifdef CHUNKDB_WITH_OPENSSL
    if (connection.tls && SSL_pending(connection.tls) > 0) return true;
#endif
#ifdef _WIN32
    constexpr int flags = MSG_PEEK;
#else
    constexpr int flags = MSG_PEEK | MSG_DONTWAIT;
#endif
    char byte{};
    for (;;) {
        if (recv(connection.socket, &byte, 1, flags) >= 0) return true;
        const auto error = CurrentSocketErrorCode();
        if (!IsSocketInterruptedError(error)) return !WouldBlock(error);
    }
}
// A login failure or ban reply held back by the failed-login delay. Its
// write deadline, from the end of the delay, replaces the HELLO deadline,
// which then ends the connection once the reply is written.
bool DelayedLoginReply(const ServerConnection& connection) {
    return connection.phase == ServerConnection::Phase::kReply &&
        connection.session.reply_not_before != std::chrono::steady_clock::time_point{};
}
bool ControlRequest(std::string_view line, bool& index_build) {
    const auto verb = cql::lexer::TakeRequestWord(line);
    index_build = Protocol::CommandEquals(verb, "CREATE") &&
        Protocol::CommandEquals(cql::lexer::TakeRequestWord(line), "INDEX");
    return Protocol::CommandEquals(verb, "HELLO") || Protocol::CommandEquals(verb, "AUTH") ||
        Protocol::CommandEquals(verb, "CANCEL") || Protocol::CommandEquals(verb, "KILL") ||
        (Protocol::CommandEquals(verb, "SHOW") &&
         Protocol::CommandEquals(cql::lexer::TakeRequestWord(line), "CONNECTIONS"));
}

template <bool Measure>
RequestTimingClock::time_point BeforeTimedWrite(const ServerConnection& connection) {
    if constexpr (Measure) {
        if (const auto& timing = connection.request_timing) return timing->BeforeSend();
    }
    return {};
}

void RecordTimedWrite(const ServerConnection& connection, int result, RequestTimingClock::time_point attempt) {
    const auto& timing = connection.request_timing;
    if (result > 0 && timing) timing->Written(attempt);
}

// How soon a request that an installation of a directory holds back is tried
// again. Nothing tells this thread the end of the installation.
constexpr std::chrono::milliseconds kHeldRequestRetry{20};
bool HeldBack(const ServerConnection& connection) {
    return connection.waiting_plan ||
        (connection.phase == ServerConnection::Phase::kReady && connection.control_request);
}

void LogTransportTimeout(SocketHandle socket, std::string_view peer, const ConnectionTermination& termination) {
    LogMessage(LogLevel::kWarn, LogComponent::kServer, "connection terminated", {
        {"phase", termination.phase}, {"reason", termination.reason}, {"error", termination.error},
        {"socket", std::to_string(socket)}, {"peer", peer},
    });
}
void LogTransportTimeout(const ServerConnection& connection, const ConnectionTermination& termination) {
    LogTransportTimeout(connection.socket, connection.peer_endpoint, termination);
}
void LogHandshakeTimeout(const ServerConnection& connection) {
    LogTransportTimeout(connection, MakePhaseDeadlineTermination("handshake", "handshake deadline exceeded"));
}
bool HandshakeExpired(const ServerConnection& connection) {
    if (std::chrono::steady_clock::now() < connection.handshake_deadline) return false;
    LogHandshakeTimeout(connection);
    return true;
}
bool RequestLineExpired(const ServerConnection& connection) {
    if (!connection.session.greeted || !connection.request_line.empty() || !connection.input_deadline ||
        std::chrono::steady_clock::now() < *connection.input_deadline) return false;
    LogTransportTimeout(connection, MakePhaseDeadlineTermination("read", "request line deadline exceeded"));
    return true;
}
}

IdleIo::IdleIo(ChunkServer& server)
    : server_(server) {}
IdleIo::~IdleIo() { Stop(); }
void IdleIo::Start() {
    const auto wake = [weak = weak_from_this()] { if (auto io = weak.lock()) io->Wake(); };
    data_credit_ = std::make_shared<ConnectionByteBudget>(2147483648ULL, wake);
    control_credit_ = std::make_shared<ConnectionByteBudget>(16777216U, wake);
    data_output_credit_ = std::make_shared<ConnectionByteBudget>(2147483648ULL, wake);
    pipeline_output_credit_ = std::make_shared<ConnectionByteBudget>(kPipelineOutputBytes, [] {});
    control_output_credit_ = std::make_shared<ConnectionByteBudget>(16777216U, wake);
    // SHOW CONNECTIONS listings have their own output reserve, so their slow
    // readers cannot hold what login and error replies need.
    listing_output_credit_ = std::make_shared<ConnectionByteBudget>(16777216U, wake);
    const auto line_bound = server_.config_.max_line_bytes + 4096U;
    line_credit_ = std::make_shared<ConnectionByteBudget>(std::max<std::size_t>(16777216U, line_bound), wake);
    data_line_credit_ = std::make_shared<ConnectionByteBudget>(std::max<std::size_t>(67108864U, line_bound), wake);
    // Requests before login have their own frame and line credit, so they
    // cannot take what logged-in connections read and control with.
    login_credit_ = std::make_shared<ConnectionByteBudget>(16777216U, wake);
    login_line_credit_ = std::make_shared<ConnectionByteBudget>(16777216U, wake);
    read_wait_credit_ = std::make_shared<ConnectionByteBudget>(kReadWaitBytes, [] {});
    backup_producer_ = std::thread([this] { RunBackupProducer(); });
    thread_ = std::thread([this] {
        if (server_.config_.request_timing) Run<true>();
        else Run<false>();
    });
}
void IdleIo::Stop() {
    Wake();
    if (thread_.joinable()) thread_.join();
    JoinBackupProducer();
}
void IdleIo::Wake() noexcept { poller_.Wake(); }
void IdleIo::Touch(const std::shared_ptr<ServerConnection>& connection) {
    {
        std::lock_guard lock(mutex_);
        touched_incoming_.push_back(connection);
    }
    Wake();
}
template <bool Measure>
bool IdleIo::Add(std::shared_ptr<ServerConnection> connection) {
    {
        std::lock_guard lock(mutex_);
        if (!server_.running_.load()) return false;
        incoming_.push_back(std::move(connection));
        if constexpr (Measure) {
            const auto& parked = *incoming_.back();
            if (const auto& timing = parked.request_timing; timing && parked.phase == ServerConnection::Phase::kInput &&
                !parked.input_deadline && parked.pending.empty() && parked.request_line.empty() && !parked.session.Watching())
                timing->HandbackPublished();
        }
    }
    Wake();
    return true;
}

template bool IdleIo::Add<false>(std::shared_ptr<ServerConnection>);
template bool IdleIo::Add<true>(std::shared_ptr<ServerConnection>);

void IdleIo::Reply(ServerConnection& connection, std::string response, bool listing) {
    connection.payload.parsed_block.reset();
    connection.read_ticket.reset();
    connection.read_waiting = false;
    connection.response = std::move(response);
    // A listing reserves its encoded size once it is built; one the listing
    // reserve cannot hold is refused from the control reserve instead.
    if (listing) {
        connection.response.shrink_to_fit();
        listing = ReserveReply(connection, connection.response.capacity(), *listing_output_credit_);
        if (!listing) connection.response = Protocol::Error("BUSY", "control reply budget is full",
            {{"reason", connection.session.close_after_reply ? "closing_reply_budget" : "reply_budget"}});
    }
    if (!listing && !ReserveReply(connection, connection.response.capacity(), true)) {
        connection.session.close_after_reply = true;
        std::string{}.swap(connection.response);
    }
    connection.response_offset = 0U;
    connection.response_write_size = 0;
    connection.phase = ServerConnection::Phase::kReply;
    connection.io_wait = POLLOUT;
    const auto now = std::chrono::steady_clock::now();
    connection.output_deadline = std::max(now, connection.session.reply_not_before) +
        std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
    if (!connection.session.greeted && connection.session.reply_not_before > now)
        if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterAuthReplyScheduled, connection.session.connection_id);
    {
        std::lock_guard lock(connection.record->mutex);
        connection.record->state = "writing";
        connection.record->user = connection.session.user;
        connection.record->incarnation = connection.session.user_incarnation;
    }
}

void IdleIo::ReplyStopped(ServerConnection& connection, StatementStopReason reason, bool keep_reply_credit) {
    if (reason == StatementStopReason::kKilled) {
        connection.killed_statement_reply = true;
        connection.session.close_after_reply = true;
        if (!keep_reply_credit) {
            connection.reply_credit.reset();
            connection.reply_credit_bytes = 0U;
        }
    }
    Reply(connection, StatementStoppedReply(reason));
}

bool IdleIo::ReserveReply(ServerConnection& connection, std::size_t bytes, bool control) {
    return ReserveReply(connection, bytes, control ? *control_output_credit_ : *data_output_credit_);
}

bool IdleIo::ReserveReply(ServerConnection& connection, std::size_t bytes, ConnectionByteBudget& pool) {
    if (connection.reply_credit && bytes <= connection.reply_credit_bytes) return true;
    const auto limit = &pool == data_output_credit_.get() ? 2147483648ULL : 16777216ULL;
    if (bytes > limit) return false;
    if (pool.Owns(connection.reply_credit)) {
        if (!pool.TryResize(connection.reply_credit, bytes)) return false;
        connection.reply_credit_bytes = bytes;
        return true;
    }
    auto credit = pool.TryAcquire(bytes);
    if (!credit) return false;
    connection.reply_credit = std::move(credit);
    connection.reply_credit_bytes = bytes;
    return true;
}

void IdleIo::RestartPieceDeadline(ServerConnection& connection, std::chrono::steady_clock::time_point now) {
    connection.input_deadline = now +
        std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
    connection.record_deadline = false;
}

void IdleIo::ExpireFrame(ServerConnection& connection) {
    const auto progress = connection.frames->Progress(connection.pending.unconsumed_size());
    LogTransportTimeout(connection, MakePhaseDeadlineTermination("read", "payload deadline exceeded: " + progress.Describe()));
    connection.frames.reset();
    connection.input_deadline.reset();
    ReplyTerminalInputError(connection, Protocol::Error("PROTOCOL", "incomplete parameter frame",
        {{"reason", "parameter_timeout"}}));
}

bool IdleIo::RejectProtocol(ServerConnection& connection, const std::exception& error) {
    if (connection.phase == ServerConnection::Phase::kProxy) {
        server_.engine_->metrics()->CountConnectionRejected();
        if (!server_.proxy_header_refusal_warned_.exchange(true))
            LogMessage(LogLevel::kWarn, LogComponent::kServer,
                "connection refused without a valid PROXY header; later refusals are only counted", {{"error", error.what()}});
        return false;
    }
    server_.engine_->metrics()->CountMalformedRequest();
    LogMessage(LogLevel::kWarn, LogComponent::kServer, "bad request disconnect", {{"reason", error.what()}});
    const auto reason = connection.request_line.empty() ? "request_line_limit"
        : dynamic_cast<const ParameterFrameLimitError*>(&error) ? "parameter_frame_limit" : "parameter_framing";
    ReplyTerminalInputError(connection, Protocol::Error("PROTOCOL", error.what(), {{"reason", reason}}));
    return true;
}

void IdleIo::ReplyTerminalInputError(ServerConnection& connection, std::string response) {
    connection.session.close_after_reply = true;
    server_.engine_->AuditRejectedLogin(connection.session, connection.request_line, response);
    Reply(connection, std::move(response));
}

bool IdleIo::Initialize(ServerConnection& connection) {
    std::string error;
    if (ConsumeTestFailureBudget(&g_test_nonblocking_config_failures) ||
        !SetSocketNonBlocking(connection.socket, true, &error)) {
        if (error.empty()) error = "injected nonblocking configuration failure";
        LogMessage(LogLevel::kWarn, LogComponent::kServer,
            "failed to configure nonblocking client I/O; closing connection", {{"phase", "handshake"}, {"error", error}});
        return false;
    }
    auto& session = connection.session;
    session.defer_audit = true;
    session.connection_id = NewConnectionId();
    const auto now = std::chrono::steady_clock::now();
    connection.handshake_deadline = now + std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
    connection.idle_deadline = now + std::chrono::milliseconds(std::min(
        server_.config_.client_io_timeout_ms, server_.config_.idle_connection_timeout_ms));
    {
        std::lock_guard lock(server_.connections_mutex_);
        server_.connections_.emplace(session.connection_id, connection.weak_from_this());
    }
    connection.peer_address = PeerAddressForSocket(connection.socket);
    connection.peer_endpoint = PeerEndpointForSocket(connection.socket);
    { std::lock_guard lock(connection.record->mutex); connection.record->peer = connection.peer_endpoint; }
    connection.handshake_source = SourceAddressKey(connection.peer_address);
    if (server_.config_.max_handshakes_per_ip != 0U) {
        if (!server_.TryAcquireHandshake(connection.handshake_source)) {
            server_.engine_->metrics()->CountConnectionRejected();
            if (server_.config_.tls_enabled) return false;
            session.close_after_reply = true;
            Reply(connection, HandshakeLimitReply());
            return true;
        }
        connection.handshake_slot = true;
    }
    session.idle_timeout_ms = server_.config_.idle_connection_timeout_ms;
    session.default_statement_timeout_ms = server_.config_.statement_timeout_ms;
    auto controls = std::make_shared<SessionControlCallbacks>();
    controls->max_response_bytes = 1048576U;
    controls->enumerate = [this](const SessionControlAccess& access, const auto& visitor) {
        std::lock_guard lock(server_.connections_mutex_);
        for (const auto& [id, weak] : server_.connections_) {
            if (const auto target = weak.lock()) {
                std::lock_guard state_lock(target->record->mutex);
                const auto& record = *target->record;
                if (!access.list_all && (access.user_incarnation == 0U || record.incarnation != access.user_incarnation)) continue;
                visitor(ConnectionInfo{.id = id, .user = record.user, .peer = record.peer,
                    .state = record.state, .statement = record.verb,
                    .progress = record.statement ? record.statement->progress() : std::nullopt});
            }
        }
    };
    const auto lookup = [this](const SessionControlAccess& access, std::uint64_t id) {
        std::shared_ptr<ServerConnection> target;
        {
            std::lock_guard lock(server_.connections_mutex_);
            const auto found = server_.connections_.find(id);
            if (found != server_.connections_.end()) target = found->second.lock();
        }
        bool authorized = true;
        if (target) {
            std::lock_guard lock(target->record->mutex);
            if (!access.admin_all && (access.user_incarnation == 0U || target->record->incarnation != access.user_incarnation))
                authorized = false;
        }
        if (!authorized) target.reset();
        return target;
    };
    controls->cancel = [this, lookup](const SessionControlAccess& access, std::uint64_t id) {
        if (id == access.requester_connection_id) return false;
        const auto target = lookup(access, id);
        if (!target) return false;
        std::shared_ptr<StatementControl> statement;
        { std::lock_guard lock(target->record->mutex); statement = target->record->statement; }
        const bool cancelled = statement && statement->RequestStop(StatementStopReason::kCancelled);
        if (cancelled) Wake();
        return cancelled;
    };
    controls->kill = [this, lookup](const SessionControlAccess& access, std::uint64_t id) {
        const auto target = lookup(access, id);
        if (!target) return false;
        if (id == access.requester_connection_id) target->record->self_kill_reply.store(true);
        const bool killed = !target->record->killed.exchange(true);
        std::shared_ptr<StatementControl> statement;
        { std::lock_guard lock(target->record->mutex); statement = target->record->statement; }
        if (statement) (void)statement->RequestStop(StatementStopReason::kKilled);
        server_.WakeWorkerInput(*target);
        Touch(target);
        if (auto feed = server_.FeedIoHandle()) feed->Wake();
        return killed;
    };
    session.connection_controls = std::move(controls);
    session.max_watches = server_.config_.max_watches;
    session.watch_options.progress_interval = std::chrono::milliseconds(server_.config_.feed_progress_ms);
    session.watch_options.notify = [weak = std::weak_ptr<FeedIo>(server_.FeedIoHandle())] {
        if (auto io = weak.lock()) io->Wake();
    };
    session.reserve_watch = [this, &connection] {
        if (connection.watch_slot) return true;
        auto count = server_.watch_count_.load();
        while (count < server_.config_.max_watches && !server_.watch_count_.compare_exchange_weak(count, count + 1U)) {}
        return connection.watch_slot = count < server_.config_.max_watches;
    };
    session.reserve_slot_watch = [weak = std::weak_ptr<FeedIo>(server_.FeedIoHandle())]() -> std::unique_ptr<SlotWatchReservation> {
        if (auto io = weak.lock()) return io->ReserveSlot();
        return {};
    };
    { std::lock_guard lock(server_.lifecycle_mutex_); session.backup_cancelled = server_.backup_stop_.get_token(); }
    connection.phase = server_.config_.proxy_protocol_v2 ? ServerConnection::Phase::kProxy : ServerConnection::Phase::kTls;
    return true;
}

bool IdleIo::Read(ServerConnection& connection, int recv_flags) {
    auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire);
    if (hook) hook->Run(FeedDeliveryTestHook::Point::kBeforeClientRead, connection.completed_replies);
    const bool alive = ReadInput(connection, hook, recv_flags);
    if (hook) hook->Run(FeedDeliveryTestHook::Point::kAfterClientRead, connection.completed_replies);
    return alive;
}

bool IdleIo::ReadInput(ServerConnection& connection, FeedDeliveryTestHook* hook, int recv_flags) {
    if (connection.waiting_credit) return true;
    // Credit taken for this read is returned if it brings nothing to buffer.
    // A connection that logged in with bytes still buffered reads on under
    // logged-in line credit.
    const bool acquired = !connection.line_credit ||
        (connection.session.greeted && login_line_credit_->Owns(connection.line_credit));
    const auto unused = [&] {
        if (acquired && connection.pending.empty() && connection.request_line.empty()) connection.line_credit.reset();
    };
    if (acquired) {
        if (server_.config_.max_line_bytes > std::numeric_limits<std::size_t>::max() - 4096U)
            throw std::invalid_argument("request line byte bound overflows");
        auto credit = TakeLineCredit(connection);
        if (!credit) { connection.waiting_line_credit = true; return true; }
        connection.line_credit = std::move(credit);
    }
    if (RequestLineExpired(connection)) return false;
    std::array<char, 4096> buffer{};
    int read = 0;
#ifdef CHUNKDB_WITH_OPENSSL
    if (connection.tls) {
        ERR_clear_error();
        read = SSL_read(connection.tls, buffer.data(), static_cast<int>(buffer.size()));
        if (read <= 0) {
            const auto error = SSL_get_error(connection.tls, read);
            if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) return false;
            connection.io_wait = error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
            const bool in_record = SSL_has_pending(connection.tls) != 0;
            if (in_record && !connection.input_deadline) {
                connection.input_deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
                connection.record_deadline = true;
            } else if (!in_record && connection.record_deadline) {
                connection.input_deadline.reset();
                connection.record_deadline = false;
            }
            if (!in_record) unused();
            return true;
        }
    } else
#endif
    {
        read = static_cast<int>(recv(connection.socket, buffer.data(), static_cast<int>(buffer.size()), recv_flags));
        if (read < 0) {
            const auto error = CurrentSocketErrorCode();
            if (WouldBlock(error) || IsSocketInterruptedError(error)) { unused(); return true; }
            return false;
        }
        if (read == 0) return false;
    }
    connection.io_wait = POLLIN;
    connection.record_deadline = false;
    if (!connection.input_deadline) {
        connection.received_at = std::chrono::steady_clock::now();
        connection.input_deadline = *connection.received_at +
            std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
    }
    auto received = static_cast<std::size_t>(read);
    if (hook) received = std::min(hook->ClientReadChunk(connection.session.connection_id, buffer, received), buffer.size());
    connection.pending.append(buffer.data(), received);
#ifdef CHUNKDB_WITH_OPENSSL
    // OpenSSL can also hold unprocessed records. Only schedule another
    // attempt after progress: WANT_READ/WRITE above waits for socket readiness.
    if (connection.tls && SSL_has_pending(connection.tls) != 0) connection.read_ready = true;
#endif
    return true;
}

void IdleIo::ClaimTiming(ServerConnection& connection) {
    if (!connection.timing_checked && connection.session.greeted) {
        connection.request_timing = server_.config_.request_timing->Claim(connection.session.connection_id);
        connection.timing_checked = true;
    }
}

template <bool Measure>
bool IdleIo::Parse(ServerConnection& connection, bool worker, bool record_locked) {
    // Buffered input can complete a line and replace its deadline without another read.
    // The read that just started the deadline needs no second clock reading.
    if (!connection.received_at && !connection.pending.empty() && RequestLineExpired(connection)) return false;
    // Parsing does not wait, so one clock reading serves every deadline this
    // call starts: that of the read that buffered the bytes, or one taken
    // when first needed.
    auto at = std::exchange(connection.received_at, std::nullopt);
    if constexpr (Measure) {
        if (at && !connection.pending.empty()) {
            ClaimTiming(connection);
            if (connection.request_timing) {
                connection.request_timing->ObserveInput(*at, false);
                connection.request_timing->Received(*at);
            }
        }
    }
    struct FramingTime {
        RequestTimingConnection* timing = nullptr;
        RequestTimingClock::time_point started{};
        void Finish() noexcept {
            if constexpr (Measure) {
                if (auto* owner = std::exchange(timing, nullptr))
                    owner->AddFramingTime(RequestTimingClock::now() - started);
            }
        }
        ~FramingTime() { Finish(); }
    } framing;
    if constexpr (Measure) {
        const auto& timing = connection.request_timing;
        if (timing && timing->SamplesInput() && !connection.waiting_credit &&
            (!connection.pending.empty() || !connection.request_line.empty())) {
            framing.timing = timing.get();
            framing.started = RequestTimingClock::now();
        }
    }
    const auto now = [&at] {
        if (!at) at = std::chrono::steady_clock::now();
        return *at;
    };
    if ((!connection.pending.empty() || !connection.request_line.empty()) && !connection.input_deadline &&
        !connection.waiting_credit)
        connection.input_deadline = now() +
            std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
    if (connection.request_line.empty() || connection.waiting_plan) {
        if (!connection.session.greeted) {
            const auto& pending = connection.pending;
            const auto end = pending.bytes.find('\n', pending.cursor);
            if ((end == std::string::npos ? pending.unconsumed_size() : end - pending.cursor + 1U) > LineBytes(connection))
                throw std::runtime_error("a request line before login takes at most " + std::to_string(LineBytes(connection)) + " bytes");
        }
        if (!connection.waiting_plan) {
            connection.pending.enforce_partial_line_limit(server_.config_.max_line_bytes);
            if (!connection.pending.extract_line(&connection.request_line, server_.config_.max_line_bytes)) return true;
        }
        // After authentication the line had its own deadline; the frames
        // that follow it start another. Before it, the HELLO deadline bounds
        // the whole exchange.
        if (connection.session.greeted) RestartPieceDeadline(connection, now());
        if (worker) {
            connection.payload = server_.engine_->PlanPayloadWithSyntaxCache(
                connection.session, connection.request_line, block_syntax_budget_);
        } else {
            std::optional<StatementStopReason> stopped;
            if (connection.waiting_plan) stopped = connection.held_statement->TakeQueuedStop();
            std::optional<CommandEngine::PayloadRequest> payload;
            if (!stopped)
                payload = server_.engine_->TryPlanPayload(connection.session, connection.request_line, block_syntax_budget_);
            // A stop that was accepted until now still ends the statement.
            if (connection.waiting_plan && (stopped || payload)) stopped = EndPlanHold(connection);
            if (stopped) {
                // Its unread frames follow the line, so the connection closes.
                connection.input_deadline.reset();
                connection.session.close_after_reply = true;
                ReplyStopped(connection, *stopped);
                return true;
            }
            if (!payload) {
                connection.waiting_plan = connection.waiting_credit = true;
                Hold(connection);
                return true;
            }
            connection.payload = std::move(*payload);
        }
        // Only now: a line that was held back is planned again as a whole.
        connection.request_line.erase(0U, connection.payload.after_bytes);
        connection.control_request = !connection.session.greeted ||
            ControlRequest(connection.request_line, connection.index_build_request);
        if (!connection.control_request && !data_line_credit_->Owns(connection.line_credit)) {
            auto credit = data_line_credit_->TryAcquire(server_.config_.max_line_bytes + 4096U);
            if (!credit) {
                connection.session.close_after_reply = true;
                Reply(connection, Protocol::Error("BUSY", "aggregate request line byte bound reached",
                    {{"reason", "request_line_budget"}}));
                return true;
            }
            connection.line_credit = std::move(credit);
        }
    }
    // The I/O owner routes reserved controls and builds to their executors.
    if (worker && (connection.control_request || connection.index_build_request)) return true;
    const auto& plan = connection.payload;
    const bool discard = plan.plan == CommandEngine::PayloadPlan::kDiscard;
    // Before login, kept frames are charged by the lengths their headers give,
    // as each header arrives, and drained frames are not kept or charged.
    const bool login = !connection.session.greeted;
    // Behind AFTER the tables here can bound no frame, so the limits can be
    // far above what the frames hold.
    const bool by_length = login || (!discard && plan.after != nullptr);
    // Waits in line for payload_credit_bytes in all. Only on the I/O thread.
    const auto queue_for_credit = [&] {
        (connection.control_request ? control_waiters_ : data_waiters_).push_back(connection.weak_from_this());
        if (!connection.control_request) data_waiter_count_.fetch_add(1U, std::memory_order_release);
        connection.waiting_credit = true;
        // The server's wait is not the client's lateness: the frame
        // deadline starts again when the credit is granted.
        connection.input_deadline.reset();
        connection.credit_deadline = now() + std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
        if constexpr (Measure) {
            framing.Finish();
            if (const auto& timing = connection.request_timing) timing->PayloadCreditQueued();
        }
        if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterPayloadCreditQueued, connection.session.connection_id);
    };
    if (discard || plan.plan == CommandEngine::PayloadPlan::kParameters) {
        if (!connection.framing_started) {
            if (!by_length && !connection.payload_credit && !connection.waiting_credit) {
                std::size_t retained = 0U;
                bool opaque = discard;
                for (std::size_t i = 0U; !discard && i < plan.parameter_limits.size(); ++i) {
                    const bool skipped = i < plan.opaque_parameters.size() && plan.opaque_parameters[i];
                    opaque = opaque || skipped || (i < plan.parameter_rejections.size() && !plan.parameter_rejections[i].empty());
                    if (skipped) continue;
                    const auto limit = plan.parameter_limits[i];
                    retained += std::min(limit, plan.parameter_bytes_limit - retained);
                }
                const auto drained = opaque ? server_.config_.max_unparsed_parameter_bytes : 0U;
                if (retained > std::numeric_limits<std::size_t>::max() - drained)
                    throw std::invalid_argument("statement parameter byte bound overflows");
                connection.payload_credit_bytes = retained + drained;
                const auto pool_limit = connection.control_request ? 16777216ULL : 2147483648ULL;
                if (connection.payload_credit_bytes > pool_limit) {
                    connection.session.close_after_reply = true;
                    Reply(connection, Protocol::Error("PROTOCOL", "request exceeds the aggregate input byte bound",
                        {{"reason", "aggregate_input_limit"}}));
                    return true;
                }
                if (worker) {
                    if (data_waiter_count_.load(std::memory_order_acquire) != 0U) return true;
                    connection.payload_credit = data_credit_->TryAcquire(connection.payload_credit_bytes);
                    if (!connection.payload_credit) return true;
                } else {
                    queue_for_credit();
                    return true;
                }
            }
            if (connection.waiting_credit) return true;
            if (by_length) { connection.payload_credit.reset(); connection.payload_credit_bytes = 0U; }
            connection.frames = std::make_unique<ParameterFrameDecoder>(ParameterFrameRules{
                .frame_count = discard ? plan.frame_count : plan.parameter_limits.size(),
                .limits = plan.parameter_limits,
                .total_limit = discard ? server_.config_.max_unparsed_parameter_bytes : plan.parameter_bytes_limit,
                .discard = discard, .opaque = &plan.opaque_parameters, .rejections = &plan.parameter_rejections,
                .opaque_limit = server_.config_.max_unparsed_parameter_bytes,
                .transcript = plan.transcript,
            }, std::move(connection.parameters));
            connection.framing_started = true;
        }
    }
    if (connection.frames) {
        // Its credit is not granted yet, so no body may be kept.
        if (connection.waiting_credit) return true;
        // A readable socket or buffered bytes can be served after the frame's
        // deadline. Check it before Consume can finish the frame or renew it.
        if (!login && connection.input_deadline && (connection.read_ready || !connection.pending.empty()) &&
            now() >= *connection.input_deadline) {
            ExpireFrame(connection);
            return true;
        }
        const auto pieces = connection.frames->pieces();
        const auto charged = [&] { return by_length ? connection.payload_credit_bytes : std::numeric_limits<std::size_t>::max(); };
        bool complete = connection.frames->Consume(connection.pending, LineBytes(connection), charged());
        while (!complete && by_length && connection.frames->kept_bytes() > connection.payload_credit_bytes) {
            if (login) {
                if (!ChargeInput(connection, *login_credit_)) {
                    // Unread frames follow the line, so the refused request closes.
                    ReplyTerminalInputError(connection,
                        Protocol::Error("BUSY", "login input byte budget is full", {{"reason", "input_budget"}}));
                    return true;
                }
            } else if (data_waiter_count_.load(std::memory_order_acquire) != 0U || !ChargeInput(connection, *data_credit_)) {
                // Nobody passes a request that waits longer. A worker leaves
                // the line to the I/O thread.
                if (!worker) {
                    connection.payload_credit_bytes = connection.frames->kept_bytes();
                    queue_for_credit();
                }
                return true;
            }
            complete = connection.frames->Consume(connection.pending, LineBytes(connection), charged());
        }
        // After authentication each frame header and each frame body (from
        // the end of its header) has the I/O timeout of its own.
        if (connection.session.greeted && connection.frames->pieces() != pieces) RestartPieceDeadline(connection, now());
        if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire)) {
            if (complete) hook->ClientFrameProgress(connection.session.connection_id, nullptr);
            else {
                const auto progress = connection.frames->Progress(connection.pending.unconsumed_size());
                hook->ClientFrameProgress(connection.session.connection_id, &progress);
            }
        }
        if (!complete) return true;
        if (connection.frames->total_exceeded()) {
            const auto total_limit = discard ? server_.config_.max_unparsed_parameter_bytes : plan.parameter_bytes_limit;
            ReplyTerminalInputError(connection, Protocol::Error(discard ? "PROTOCOL" : "INVALID_ARGUMENT",
                "the parameters of one statement take at most " + std::to_string(total_limit) + " bytes together",
                {{"reason", "statement_parameter_limit"}}));
            return true;
        }
        connection.parameters = connection.frames->TakeParameters();
        connection.payload_rejection = connection.frames->rejection();
        connection.frames.reset();
    }
    connection.input_deadline.reset();
    if constexpr (Measure) {
        framing.Finish();
        if (!connection.control_request && !connection.index_build_request && connection.request_timing)
            connection.request_timing->Parsed();
    }
    if (auto refused = server_.engine_->AdmitUserStatement(connection.session, connection.request_line)) {
        Reply(connection, std::move(*refused));
        return true;
    }
    connection.session.request_admitted = true;
    connection.phase = ServerConnection::Phase::kReady;
    if (connection.control_request) {
        RunControl(connection);
    } else {
        // The admission time matters only to a statement deadline.
        const auto timeout_ms =
            connection.session.hello_options.statement_timeout_ms.value_or(server_.config_.statement_timeout_ms);
        auto statement_clock = &std::chrono::steady_clock::now;
        std::chrono::steady_clock::time_point admitted{};
        if (timeout_ms != 0U) {
            const auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire);
            const auto clock = hook ? hook->StatementClock() : nullptr;
            if (clock) statement_clock = clock;
            admitted = clock ? clock() : now();
        }
        auto control = std::make_shared<StatementControl>(admitted, timeout_ms, statement_clock);
        if (worker) {
            if (!control->Start()) {
                ReplyStopped(connection, *control->TakeQueuedStop());
                return true;
            }
            // The tracker also finds a stop of a statement that gives its
            // worker back to wait.
            if (control->deadline() || connection.payload.after) {
                {
                    std::lock_guard lock(mutex_);
                    if (!server_.running_.load()) {
                        (void)control->RequestStop(StatementStopReason::kKilled);
                        ReplyStopped(connection, StatementStopReason::kKilled);
                        return true;
                    }
                    incoming_statements_.push_back({connection.shared_from_this(), control});
                }
                Wake();
            }
        } else statements_.push_back({connection.shared_from_this(), control});
        if (worker)
            if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeBufferedStatementPublication, connection.session.connection_id);
        std::shared_ptr<StatementControl> killed_statement;
        {
            std::unique_lock lock(connection.record->mutex, std::defer_lock);
            if (!record_locked) lock.lock();
            connection.record->state = worker ? "running" : "queued";
            std::string_view line = connection.request_line;
            connection.record->verb = cql::lexer::TakeRequestWord(line).substr(0, 32U);
            connection.record->statement = std::move(control);
            if (worker) connection.started_statement = connection.record->statement;
            if (connection.record->killed.load()) killed_statement = connection.record->statement;
        }
        if (killed_statement) (void)killed_statement->RequestStop(StatementStopReason::kKilled);
    }
    return true;
}

void IdleIo::RunControl(ServerConnection& connection) {
    std::string_view line = connection.request_line;
    // SHOW CONNECTIONS is built here, one listing at a time, before its
    // encoded size is reserved.
    const bool listing = Protocol::CommandEquals(cql::lexer::TakeRequestWord(line), "SHOW");
    auto response = connection.payload.plan == CommandEngine::PayloadPlan::kDiscard ?
        server_.engine_->RejectPayload(connection.session, connection.request_line, connection.payload.reject_response) :
        !connection.payload_rejection.empty() ? server_.engine_->RejectPayload(connection.session,
            connection.request_line, std::move(connection.payload_rejection)) :
        server_.engine_->TryExecute(connection.session, connection.request_line, connection.parameters);
    if (!response) {
        Hold(connection);
        return;
    }
    if (std::exchange(connection.credit_deadline, std::nullopt) && !connection.session.greeted)
        // The rest of the login has its whole time.
        connection.handshake_deadline = std::chrono::steady_clock::now() +
            std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
    Reply(connection, std::move(*response), listing);
}

void IdleIo::Hold(ServerConnection& connection) {
    // As for credit, this wait is not the client's lateness.
    connection.input_deadline.reset();
    if (connection.credit_deadline) return;
    const auto now = std::chrono::steady_clock::now();
    connection.credit_deadline = now + std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
    if (!connection.waiting_plan) return;
    connection.held_statement = std::make_shared<StatementControl>(now,
        connection.session.hello_options.statement_timeout_ms.value_or(server_.config_.statement_timeout_ms));
    std::string_view line = connection.request_line;
    std::lock_guard lock(connection.record->mutex);
    connection.record->state = "queued";
    connection.record->verb = cql::lexer::TakeRequestWord(line).substr(0, 32U);
    connection.record->statement = connection.held_statement;
}

std::optional<StatementStopReason> IdleIo::EndPlanHold(ServerConnection& connection) {
    connection.waiting_plan = connection.waiting_credit = false;
    connection.credit_deadline.reset();
    {
        std::lock_guard lock(connection.record->mutex);
        connection.record->state = "idle";
        connection.record->verb.clear();
        connection.record->statement.reset();
    }
    return std::exchange(connection.held_statement, nullptr)->Complete();
}

void IdleIo::CheckStatements() {
    if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kBeforeQueuedStopScan, statements_.size());
    for (auto& tracked : statements_) {
        if (!tracked.statement) continue;
        auto connection = tracked.connection;
        if (!connection || tracked.statement->phase() == StatementControl::Phase::kComplete) {
            tracked.statement.reset();
            continue;
        }
        if (const auto deadline = tracked.statement->deadline(); deadline && !tracked.deadline_processed &&
            tracked.statement->DeadlineNow(std::chrono::steady_clock::now()) >= *deadline) {
            (void)tracked.statement->RequestStop(StatementStopReason::kTimeout);
            tracked.deadline_processed = true;
        }
        if (const auto stopped = tracked.statement->TakeQueuedStop()) {
            tracked.io_claimed = true;
            if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterQueuedStopClaim, connection->session.connection_id);
            tracked.statement.reset();
            const bool queued = std::exchange(connection->worker_queued, false);
            try {
                ReplyStopped(*connection, *stopped);
                if (connection->record->killed.load()) connection->session.close_after_reply = true;
                if (queued) clients_returned_.push_back(connection);
                else touched_.push_back(connection);
            } catch (const std::exception& error) { Abandon(connection, error); }
        }
    }
    std::erase_if(statements_, [](const auto& tracked) { return !tracked.statement; });
    if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterStatementTrackerScan, statements_.size());
}

bool IdleIo::ChargeInput(ServerConnection& connection, ConnectionByteBudget& pool) {
    const auto bytes = connection.frames->kept_bytes();
    if (pool.Owns(connection.payload_credit)) {
        if (!pool.TryResize(connection.payload_credit, bytes)) return false;
    } else {
        auto credit = pool.TryAcquire(bytes);
        if (!credit) return false;
        connection.payload_credit = std::move(credit);
    }
    connection.payload_credit_bytes = bytes;
    if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kAfterPayloadCreditGranted, connection.session.connection_id);
    return true;
}

std::size_t IdleIo::LineBytes(const ServerConnection& connection) const noexcept {
    return connection.session.greeted ? server_.config_.max_line_bytes :
        std::min(server_.config_.max_line_bytes, kMaxLoginLineBytes);
}

std::shared_ptr<ConnectionByteBudget::Credit> IdleIo::TakeLineCredit(const ServerConnection& connection) {
    // A read appends at most 4096 bytes to an unfinished line.
    return (connection.session.greeted ? line_credit_ : login_line_credit_)->TryAcquire(LineBytes(connection) + 4096U);
}

template <bool Measure>
void IdleIo::PumpCredits() {
    const auto pump = [&](auto& waiters, const auto& pool, bool data) {
        while (!waiters.empty()) {
            auto connection = waiters.front().lock();
            if (!connection || connection->socket == kInvalidSocket || !connection->waiting_credit) {
                waiters.pop_front();
                if (data) data_waiter_count_.fetch_sub(1U, std::memory_order_release);
                continue;
            }
            std::shared_ptr<ConnectionByteBudget::Credit> credit;
            try { credit = pool->TryAcquire(connection->payload_credit_bytes); }
            catch (const std::exception& error) {
                waiters.pop_front();
                if (data) data_waiter_count_.fetch_sub(1U, std::memory_order_release);
                Abandon(connection, error);
                continue;
            }
            // Acquiring credit can itself cross the deadline. Leave an expired
            // wait intact for Serve to send the terminal input_budget reply.
            const auto now = std::chrono::steady_clock::now();
            const bool expired = connection->credit_deadline && now >= *connection->credit_deadline;
            if (!credit && !expired) break;
            waiters.pop_front();
            if (data) data_waiter_count_.fetch_sub(1U, std::memory_order_release);
            credit_ready_.push_back(connection);
            if (expired) continue;
            connection->payload_credit = std::move(credit);
            connection->waiting_credit = false;
            connection->credit_deadline.reset();
            RestartPieceDeadline(*connection, now);
            if constexpr (Measure) {
                if (const auto& timing = connection->request_timing) timing->PayloadCreditGranted(now);
            }
            connection->read_ready = true;
            if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterPayloadCreditGranted, connection->session.connection_id);
        }
    };
    pump(control_waiters_, control_credit_, false);
    pump(data_waiters_, data_credit_, true);
}

void IdleIo::ArmPipelineReply(const std::shared_ptr<ServerConnection>& connection,
    const std::shared_ptr<PipelineReply>& reply, PipelineReply::Clock::time_point ready) {
    {
        std::lock_guard lock(mutex_);
        if (!server_.running_.load()) return;
        incoming_pipelines_.push_back({connection, reply, ready});
        reply->armed = true;
    }
    Wake();
}

void IdleIo::ReleasePipelineReply(const std::shared_ptr<PipelineReply>& reply) {
    std::unique_lock lock(reply->mutex);
    reply->released = true;
    if (reply->registered_token == 0U) return;
    {
        std::lock_guard io_lock(mutex_);
        reply->next_release = std::move(pipeline_releases_);
        pipeline_releases_ = reply;
    }
    Wake();
    if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire)) {
        const auto token = reply->registered_token;
        lock.unlock();
        hook->Run(FeedDeliveryTestHook::Point::kAfterPipelineReleaseQueued, token);
        lock.lock();
    }
    reply->unregistered.wait(lock, [&] { return reply->registered_token == 0U; });
}

template <bool Measure>
bool IdleIo::WriteBuffer(ServerConnection& connection) {
    if (connection.response_offset != connection.response.size() && !connection.reply_credit)
        throw std::logic_error("reply write requires reserved output credit");
    return WriteBuffer<Measure>(connection, connection.response, connection.response_offset,
        connection.response_write_size, connection.io_wait);
}

template <bool Measure>
bool IdleIo::WriteBuffer(const ServerConnection& connection, std::string_view bytes, std::size_t& offset,
    int& write_size, short& wait) {
#ifndef CHUNKDB_WITH_OPENSSL
    (void)write_size;
#endif
    const auto remaining = bytes.size() - offset;
    if (remaining != 0U) {
        auto* write_hook = server_.delivery_test_hook_.load(std::memory_order_acquire);
        if (write_hook && write_hook->HoldReplyWrite(connection.session.connection_id)) {
            wait = 0;
            return true;
        }
        if (write_hook) write_hook->Run(FeedDeliveryTestHook::Point::kBeforeReplyBufferWrite, bytes.size());
        const auto take = [&](std::size_t limit) {
            auto offered = std::min(remaining, limit);
            if (write_hook) {
                offered = std::clamp(write_hook->ReplyWriteLimit(connection.session.connection_id, offset, offered),
                    std::size_t{1}, offered);
            }
            return static_cast<int>(offered);
        };
        int written = 0;
#ifdef CHUNKDB_WITH_OPENSSL
        if (connection.tls) {
            // As for feed writes, account for progress at TLS record boundaries.
            if (write_size == 0) write_size = take(16384U);
            ERR_clear_error();
            [[maybe_unused]] const auto attempt = BeforeTimedWrite<Measure>(connection);
            written = SSL_write(connection.tls, bytes.data() + offset, write_size);
            if constexpr (Measure) RecordTimedWrite(connection, written, attempt);
            if (written <= 0) {
                const auto error = SSL_get_error(connection.tls, written);
                if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) return false;
                wait = error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
                if (error == SSL_ERROR_WANT_WRITE)
                    if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                        hook->Run(FeedDeliveryTestHook::Point::kAfterBlockedReplyWrite, offset);
                return true;
            }
            write_size = 0;
        } else
#endif
        {
            // A kept plain POSIX socket may be blocking for its next receive.
#ifdef _WIN32
            constexpr int send_flags = 0;
#else
            constexpr int send_flags = MSG_DONTWAIT;
#endif
            const auto offered = take(65536U);
            const auto send_error = write_hook ? write_hook->PlainReplySendError(connection.session.connection_id, send_flags)
                                               : std::nullopt;
            [[maybe_unused]] const auto attempt = BeforeTimedWrite<Measure>(connection);
            written = send_error ? -1 : static_cast<int>(send(connection.socket,
                bytes.data() + offset, offered, send_flags));
            if constexpr (Measure) RecordTimedWrite(connection, written, attempt);
            if (written < 0) {
                const auto error = send_error ? *send_error : CurrentSocketErrorCode();
                if (WouldBlock(error)) {
                    if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                        hook->Run(FeedDeliveryTestHook::Point::kAfterBlockedReplyWrite, offset);
                    return true;
                }
                if (IsSocketInterruptedError(error)) return true;
            }
            if (written <= 0) return false;
        }
        offset += static_cast<std::size_t>(written);
        if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterReplyBufferWrite, offset);
        wait = POLLOUT;
    }
    return true;
}

void IdleIo::PrepareBackup(ServerConnection& connection,
    const std::shared_ptr<StatementControl>& control,
    const std::function<std::unique_ptr<BackupStreamSource>()>& prepare, bool& close_on_error) {
    bool has_input = !connection.pending.empty();
#ifdef CHUNKDB_WITH_OPENSSL
    if (connection.tls && SSL_pending(connection.tls) > 0) has_input = true;
#endif
    if (has_input) {
        connection.session.close_after_reply = true;
        throw BackupStreamPipelineError();
    }
    if (connection.worker_blocking) {
        std::string error;
        if (!SetSocketNonBlocking(connection.socket, true, &error))
            throw std::runtime_error("cannot configure backup stream socket: " + error);
        connection.worker_blocking = false;
    }
    auto backup = std::make_shared<BackupOutput>();
    backup->input = std::make_shared<BackupInput>(connection.socket, control);
    backup->stop = control->StopToken();
    {
        std::lock_guard lock(mutex_);
        if (!server_.running_.load()) throw std::runtime_error("server is stopping");
        incoming_backup_inputs_.push_back(backup->input);
    }
    Wake();
    try {
        control->Check();
        if (!server_.running_.load() || connection.record->killed.load())
            throw std::runtime_error("backup stream connection closed");
        backup->source = prepare();
    } catch (const std::exception&) {
        close_on_error = ReleaseBackupInput(*backup->input);
        throw;
    }
    connection.backup_output = std::move(backup);
}

bool IdleIo::ReleaseBackupInput(BackupInput& input) {
    std::unique_lock lock(input.mutex);
    const bool peer_input = input.state.exchange(BackupInput::kReleased) == BackupInput::kPeerInput;
    if (input.token != 0U) {
        Wake();
        input.unregistered.wait(lock, [&] { return input.token == 0U; });
    }
    return peer_input;
}

void IdleIo::CancelPreparedBackup(ServerConnection& connection) {
    auto backup = std::move(connection.backup_output);
    (void)ReleaseBackupInput(*backup->input);
    (void)backup->input->control->RequestStop(StatementStopReason::kKilled);
    if (backup->job == BackupOutput::Job::kFinish && backup->done.load(std::memory_order_acquire)) {
        if (backup->job_error) std::rethrow_exception(backup->job_error);
        return;
    }
    backup->source.reset();
    const ScopedStatementControl context(backup->input->control.get());
    if (!backup->failure) backup->failure = backup->job_error;
    if (!backup->failure)
        backup->failure = std::make_exception_ptr(std::runtime_error("backup stream connection closed"));
    (void)server_.engine_->FinishBackupStream(connection.session, backup->log, backup->admitted, backup->failure);
}

void IdleIo::QueueBackup(ServerConnection& connection, BackupOutput::Job job) {
    auto& backup = *connection.backup_output;
    backup.job = job;
    backup.done.store(false, std::memory_order_relaxed);
    backup.job_error = {};
    {
        std::lock_guard lock(backup_mutex_);
        backup_job_ = connection.shared_from_this();
    }
    backup_ready_.notify_one();
}

void IdleIo::RunBackupProducer() {
    for (;;) {
        std::shared_ptr<ServerConnection> connection;
        {
            std::unique_lock lock(backup_mutex_);
            backup_ready_.wait(lock, [&] { return backup_job_ || backup_stopping_; });
            if (!backup_job_) return;
            connection = std::move(backup_job_);
        }
        auto& backup = *connection->backup_output;
        const ScopedStatementControl context(backup.input->control.get());
        try {
            if (backup.job == BackupOutput::Job::kRead) backup.fragment = backup.source->Next();
            else {
                backup.source.reset();
                backup.result = server_.engine_->FinishBackupStream(connection->session, backup.log,
                    backup.admitted, backup.failure);
            }
        } catch (const std::exception&) {
            backup.job_error = std::current_exception();
        }
        backup.done.store(true, std::memory_order_release);
        Wake();
    }
}

void IdleIo::JoinBackupProducer() {
    if (!backup_producer_.joinable()) return;
    {
        std::lock_guard lock(backup_mutex_);
        backup_stopping_ = true;
    }
    backup_ready_.notify_one();
    backup_producer_.join();
}

template <bool Measure>
bool IdleIo::AdvanceBackup(ServerConnection& connection) {
    using Job = BackupOutput::Job;
    using Clock = std::chrono::steady_clock;
    auto& backup = *connection.backup_output;
    const auto& control = backup.input->control;
    const bool done = backup.done.load(std::memory_order_acquire);
    const auto ready = std::exchange(backup.ready, 0);
    const auto mark_peer_input = [&] {
        if (backup.peer_input) return;
        backup.peer_input = true;
        (void)control->RequestStop(StatementStopReason::kKilled);
        if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterBackupPeerInput, connection.session.connection_id);
    };
    if (!backup.terminal && (ready & (POLLIN | POLLERR | POLLHUP | POLLNVAL)) != 0) mark_peer_input();
    if (backup.job == Job::kFinish) {
        if (!done) return true;
        if (backup.job_error) std::rethrow_exception(backup.job_error);
        if constexpr (Measure) {
            if (const auto& timing = connection.request_timing) timing->ReplyBuilt();
        }
        // The error may be ready on a producer-only wake. Check the receive
        // queue before relinquishing the guard and sending a pre-stream error.
        if (backup.failure && !backup.started && !backup.peer_input && BackupPeerInputPending(connection))
            mark_peer_input();
        const auto stopped = control->Complete(&connection.irreversible_reply);
        if ((backup.failure && backup.started) || backup.peer_input || !server_.running_.load()) return false;
        auto response = std::move(backup.result);
        connection.backup_output.reset();
        if (stopped == StatementStopReason::kKilled) {
            ReplyStopped(connection, *stopped);
        } else {
            if (stopped) response = StatementStoppedReply(*stopped);
            connection.response = std::move(response);
            connection.response_offset = 0U;
            connection.response_write_size = 0;
            connection.phase = ServerConnection::Phase::kReply;
            connection.io_wait = POLLOUT;
            connection.output_deadline = Clock::now() + std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
        }
        if (!Write<Measure>(connection)) return false;
#ifdef CHUNKDB_WITH_OPENSSL
        if (connection.phase == ServerConnection::Phase::kInput && connection.tls && SSL_pending(connection.tls) > 0)
            connection.read_ready = true;
#endif
        return true;
    }

    bool timed_out = false;
    if (!backup.failure) {
        try {
            const auto check_open = [&] {
                control->Check();
                if (!server_.running_.load() || connection.record->killed.load() || backup.peer_input ||
                    (ready & (POLLERR | POLLHUP | POLLNVAL)) != 0)
                    throw std::runtime_error("backup stream connection closed");
            };
            check_open();

            const auto interval = std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
            bool new_buffer = false;
            if (backup.job == Job::kRead) {
                if (!done) return true;
                backup.job = Job::kNone;
                if (backup.job_error) std::rethrow_exception(backup.job_error);
                const auto [bytes, last] = backup.fragment;
                connection.response.clear();
                if (!backup.started) {
                    connection.response.reserve(65536U);
                    connection.response.assign("+BACKUP STREAM\r\n");
                    std::lock_guard lock(connection.record->mutex);
                    connection.record->state = "writing";
                }
                Protocol::AppendBulk(connection.response,
                    std::string_view(reinterpret_cast<const char*>(bytes.data()), bytes.size()));
                if (last) Protocol::AppendBulk(connection.response, "");
                if (connection.response.size() > connection.reply_credit_bytes)
                    throw std::logic_error("backup stream frame exceeds reserved output credit");
                if (last) {
                    if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                        hook->Run(FeedDeliveryTestHook::Point::kBeforeBackupTerminalDecision,
                            static_cast<std::size_t>(connection.socket));
                    if (BackupPeerInputPending(connection)) {
                        mark_peer_input();
                        check_open();
                    }
                    // The peer can send a new request once it reads the terminator.
                    control->EnterDecision();
                    backup.terminal = true;
                }
                backup.started = true;
                connection.response_offset = 0U;
                connection.response_write_size = 0;
                connection.io_wait = POLLOUT;
                connection.output_deadline = Clock::now() + interval;
                new_buffer = true;
            }
            if (connection.output_deadline) {
                const bool can_write = new_buffer || (ready & connection.io_wait) != 0;
                // Bound this turn to one encoded buffer. Once a write makes
                // no progress, resume only on readiness or its deadline.
                while (connection.response_offset != connection.response.size()) {
                    check_open();
                    if (Clock::now() >= *connection.output_deadline) {
                        timed_out = true;
                        throw std::runtime_error("backup stream output deadline exceeded");
                    }
                    if (!can_write) return true;
                    const auto offset = connection.response_offset;
                    if (!WriteBuffer(connection)) throw std::runtime_error("backup stream write failed");
                    if (connection.response_offset == offset) return true;
                    if (connection.response_offset != connection.response.size())
                        connection.output_deadline = Clock::now() + interval;
                }
                connection.output_deadline.reset();
            }
            connection.io_wait = 0;
            QueueBackup(connection, backup.terminal ? Job::kFinish : Job::kRead);
            return true;
        } catch (const std::exception&) {
            backup.failure = std::current_exception();
            connection.output_deadline.reset();
            connection.io_wait = 0;
            if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterBackupFailure, connection.session.connection_id);
        }
    }
    if (backup.job != Job::kRead || done) QueueBackup(connection, Job::kFinish);
    if (timed_out)
        DeferWriteDeadlineTermination(connection.response_offset, connection.response.size());
    return true;
}

template <bool Measure>
bool IdleIo::Write(ServerConnection& connection, bool keep, std::optional<std::chrono::steady_clock::time_point> now) {
    const auto clock = [&now] { return now ? *now : std::chrono::steady_clock::now(); };
    if (!keep)
        if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kBeforeTimedReplyResume, connection.session.connection_id);
    // A single reply written at once starts its deadline from `now`; a batch keeps its first reply's.
    if ((connection.response_replies > 1U ? std::chrono::steady_clock::now() : clock()) >= *connection.output_deadline) {
        const auto& prefix = connection.response_prefix;
        LogTransportTimeout(connection, prefix ? MakeWriteDeadlineTermination(prefix->offset, prefix->size) :
            MakeWriteDeadlineTermination(connection.response_offset, connection.response.size()));
        return false;
    }
    if (auto& prefix = connection.response_prefix; prefix) {
        const auto offset = prefix->offset;
        if (!WriteBuffer(connection, prefix->View(), prefix->offset, prefix->write_size, connection.io_wait)) return false;
        const bool prefix_done = prefix->offset == prefix->size;
        if (prefix->offset != offset && (!prefix_done || !connection.response.empty() || connection.reply_continuation))
            connection.output_deadline = std::chrono::steady_clock::now() +
                std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
        if (!prefix_done) return true;
        prefix.reset();
    }
    // Only a held-back login reply has a time before which it is not written.
    if (connection.session.reply_not_before != std::chrono::steady_clock::time_point{} &&
        clock() < connection.session.reply_not_before) return true;
    if (connection.response_offset == connection.response.size() && connection.reply_continuation) {
        connection.reply_continuation->NextInto(connection.response, 65536U);
        connection.response_offset = 0U;
        if (connection.reply_continuation->done()) connection.reply_continuation.reset();
    }
    const auto offset = connection.response_offset;
    if (!WriteBuffer<Measure>(connection)) return false;
    if (connection.response_offset != connection.response.size() || connection.reply_continuation) {
        if (connection.response_offset != offset)
            connection.output_deadline = std::chrono::steady_clock::now() +
                std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
        return true;
    }
    if constexpr (Measure) {
        if (const auto& timing = connection.request_timing) timing->ReplyDrained();
    }
    if (const auto& slot = connection.session.slot_watch;
        slot && !slot->member_generation().empty() && !connection.response.empty() && connection.response.front() == '%') {
        slot->MemberReplySent();
        if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
            hook->Run(FeedDeliveryTestHook::Point::kAfterMemberWatchReply, connection.session.connection_id);
    }
    connection.completed_replies += std::exchange(connection.response_replies, 1U);
    std::string{}.swap(connection.response);
    // A kept connection returns what a larger reply reserved beyond the
    // ordinary reservation and keeps that reservation for its next request.
    if (keep && connection.reply_credit_bytes > 65536U && data_output_credit_->Owns(connection.reply_credit) &&
        data_output_credit_->TryResize(connection.reply_credit, 65536U))
        connection.reply_credit_bytes = 65536U;
    if (!keep || connection.reply_credit_bytes != 65536U || !data_output_credit_->Owns(connection.reply_credit)) {
        connection.reply_credit.reset();
        connection.reply_credit_bytes = 0U;
    }
    ResetRequest(connection, keep);
    if (connection.pending.empty() && !(keep && data_line_credit_->Owns(connection.line_credit))) {
        std::string{}.swap(connection.pending.bytes);
        connection.line_credit.reset();
    } else if (!connection.pending.empty() && !connection.line_credit) {
        // A wait for a position gave the credit up. Whoever goes on with the
        // buffered input needs it again.
        connection.line_credit = TakeLineCredit(connection);
        connection.waiting_line_credit = !connection.line_credit;
    }
    connection.output_deadline.reset();
    connection.session.reply_not_before = {};
    connection.session.request_admitted = false;
    connection.irreversible_reply = false;
    {
        std::lock_guard lock(connection.record->mutex);
        connection.record->user = connection.session.user;
        connection.record->incarnation = connection.session.user_incarnation;
        connection.record->state = connection.session.Watching() ? "watch" : "idle";
        connection.record->verb.clear();
        connection.record->statement.reset();
    }
    if (connection.record->killed.load()) connection.session.close_after_reply = true;
    if (connection.session.greeted && connection.handshake_slot) {
        server_.ReleaseHandshake(connection.handshake_source);
        connection.handshake_slot = false;
    }
    if (connection.session.close_after_reply) return false;
    connection.phase = ServerConnection::Phase::kInput;
    connection.io_wait = POLLIN;
    connection.idle_deadline = clock() +
        std::chrono::milliseconds(server_.config_.idle_connection_timeout_ms);
    if (!connection.pending.empty()) connection.read_ready = !connection.waiting_line_credit;
#ifdef CHUNKDB_WITH_OPENSSL
    else if (connection.tls) {
        // A successful write can expose TLS input that the socket poller
        // cannot see. Refresh the hint as we leave the reply phase.
        connection.read_ready = SSL_has_pending(connection.tls) != 0;
    }
#endif
    if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
        hook->Run(FeedDeliveryTestHook::Point::kBeforeClientIdleRead, connection.completed_replies);
    return true;
}

void IdleIo::ResetRequest(ServerConnection& connection, bool keep) {
    if (keep) connection.request_line.clear();
    else std::string{}.swap(connection.request_line);
    connection.parameters.clear();
    // Keep small frame lists for the next request without retaining a wide
    // request's vector for the lifetime of the connection.
    if (connection.parameters.capacity() > 8U)
        std::vector<std::optional<std::string>>{}.swap(connection.parameters);
    connection.frames.reset();
    connection.payload_credit.reset();
    connection.read_credit.reset();
    connection.framing_started = false;
    connection.payload_rejection.clear();
    connection.payload = {};
    connection.index_build_request = false;
}

void IdleIo::ReleaseKept(ServerConnection& connection) {
    if (connection.phase != ServerConnection::Phase::kInput) return; // A reply in flight keeps its reservation.
    if (!connection.reply_continuation) {
        connection.reply_credit.reset();
        connection.reply_credit_bytes = 0U;
    }
    if (connection.pending.empty() && connection.request_line.empty()) {
        std::string{}.swap(connection.pending.bytes);
        std::string{}.swap(connection.request_line);
        connection.line_credit.reset();
    }
}

template <bool Measure>
bool IdleIo::Progress(ServerConnection& connection) {
    using Phase = ServerConnection::Phase;
    if (connection.phase == Phase::kStarting && !Initialize(connection)) return false;
    if (connection.phase == Phase::kProxy) {
        if (HandshakeExpired(connection)) return false;
        std::array<char, proxy_protocol::kPrefixBytes + proxy_protocol::kMaxPayloadBytes> bytes{};
        const auto need = connection.proxy_size - connection.proxy_header.size();
        const auto count = static_cast<int>(recv(connection.socket, bytes.data(), static_cast<int>(need), 0));
        if (count < 0 && (WouldBlock(CurrentSocketErrorCode()) || IsSocketInterruptedError(CurrentSocketErrorCode()))) return true;
        if (count <= 0) return false;
        connection.proxy_header.append(bytes.data(), static_cast<std::size_t>(count));
        const auto header = [&] { return std::span(reinterpret_cast<const std::uint8_t*>(connection.proxy_header.data()),
            connection.proxy_header.size()); };
        if (connection.proxy_header.size() == proxy_protocol::kPrefixBytes)
            connection.proxy_size = proxy_protocol::kPrefixBytes + proxy_protocol::PayloadLength(header());
        if (connection.proxy_header.size() != connection.proxy_size) return true;
        const auto source = proxy_protocol::Parse(header());
        if (!source.use_peer) {
            if (connection.handshake_slot) {
                server_.ReleaseHandshake(connection.handshake_source);
                connection.handshake_slot = false;
            }
            connection.peer_address = source.address;
            connection.peer_endpoint = source.endpoint;
            connection.handshake_source = SourceAddressKey(source.address);
            if (server_.config_.max_handshakes_per_ip != 0U) {
                if (!server_.TryAcquireHandshake(connection.handshake_source)) {
                    server_.engine_->metrics()->CountConnectionRejected();
                    if (server_.config_.tls_enabled) return false;
                    connection.session.close_after_reply = true;
                    Reply(connection, HandshakeLimitReply());
                    return true;
                }
                connection.handshake_slot = true;
            }
        }
        connection.proxy_header.clear();
        connection.phase = Phase::kTls;
        // The TLS handshake has an interval of its own after the PROXY header.
        connection.handshake_deadline = std::chrono::steady_clock::now() +
            std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
    }
    if (connection.phase == Phase::kTls) {
        connection.session.remote_address = connection.peer_address;
        connection.session.remote_endpoint = connection.peer_endpoint;
        { std::lock_guard lock(connection.record->mutex); connection.record->peer = connection.peer_endpoint; }
#ifdef CHUNKDB_WITH_OPENSSL
        if (server_.config_.tls_enabled) {
            if (connection.tls == nullptr) {
                std::lock_guard lock(server_.tls_context_mutex_);
                connection.tls = SSL_new(server_.tls_context_.get());
                if (!connection.tls) return false;
                SSL_set_fd(connection.tls, static_cast<int>(connection.socket));
            }
            if (HandshakeExpired(connection)) return false;
            ERR_clear_error();
            const auto result = SSL_accept(connection.tls);
            if (result != 1) {
                const auto error = SSL_get_error(connection.tls, result);
                if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) return false;
                connection.io_wait = error == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT;
                return true;
            }
            // A bound login is checked against this connection's own session.
            connection.session.channel_bindings = TlsChannelBindings(connection.tls);
            if (SSL_has_pending(connection.tls) != 0) connection.read_ready = true;
        }
#endif
        connection.phase = Phase::kInput;
        connection.io_wait = POLLIN;
        connection.handshake_deadline = std::chrono::steady_clock::now() +
            std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
        connection.idle_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(std::min(
            server_.config_.client_io_timeout_ms, server_.config_.idle_connection_timeout_ms));
    }
    if (connection.phase == Phase::kReply) return Write<Measure>(connection);
    if (connection.phase != Phase::kInput) return true;
    // Lines read with WATCH belong to the watch stream: Serve hands them to the feed reader.
    if (connection.session.Watching()) return true;
    if (connection.waiting_line_credit) {
        auto credit = TakeLineCredit(connection);
        if (!credit) return true;
        connection.line_credit = std::move(credit);
        connection.waiting_line_credit = false;
        connection.read_ready = true;
    }
    if (!Parse<Measure>(connection)) return false;
    if (connection.phase != Phase::kInput || !connection.read_ready) return true;
    connection.read_ready = false;
    if constexpr (Measure) {
        if (const auto& timing = connection.request_timing) timing->BeforeRead();
    }
    const auto alive = Read(connection);
    return alive && Parse<Measure>(connection);
}

bool IdleIo::HoldWaitingRead(ServerConnection& connection) {
    auto& pending = connection.pending;
    pending.bytes.erase(0U, pending.cursor);
    pending.cursor = 0U;
    pending.bytes.shrink_to_fit();
    connection.request_line.shrink_to_fit();
    std::size_t bytes = pending.bytes.capacity() + connection.request_line.capacity();
    for (const auto& parameter : connection.parameters)
        if (parameter) bytes += parameter->capacity();
    bytes = std::max(bytes, kMinReadWaitBytes);
    auto credit = bytes <= kReadWaitBytes ? read_wait_credit_->TryAcquire(bytes) : nullptr;
    if (!credit) return false;
    // The parsed form is part of a cache that all statements share. The worker
    // that goes on parses the line again.
    connection.payload.parsed_block.reset();
    connection.read_credit = std::move(credit);
    connection.line_credit.reset();
    connection.payload_credit.reset();
    connection.payload_credit_bytes = 0U;
    connection.reply_credit.reset();
    connection.reply_credit_bytes = 0U;
    connection.read_waiting = connection.read_watched = true;
    return true;
}

bool IdleIo::ClientGone(ServerConnection& connection) {
    char byte{};
    // Input that comes first hides the end of the connection, and the socket
    // stays readable. The wait then ends as if nobody looked.
#ifdef CHUNKDB_WITH_OPENSSL
    if (connection.tls) {
        ERR_clear_error();
        const int count = SSL_peek(connection.tls, &byte, 1);
        const int error = count > 0 ? SSL_ERROR_NONE : SSL_get_error(connection.tls, count);
        if (error == SSL_ERROR_WANT_READ) return false;
        connection.read_watched = false;
        return error != SSL_ERROR_NONE && error != SSL_ERROR_WANT_WRITE;
    }
#endif
    const auto count = recv(connection.socket, &byte, 1, MSG_PEEK);
    if (count < 0) {
        const auto error = CurrentSocketErrorCode();
        return !WouldBlock(error) && !IsSocketInterruptedError(error);
    }
    connection.read_watched = false;
    return count == 0;
}

bool IdleIo::StillWaits(ServerConnection& connection) {
    // Queued again, so that CheckStatements answers a cancellation, a timeout
    // and a KILL as for any statement that waits for a worker.
    if (connection.record->statement->Requeue()) Wake();
    {
        std::lock_guard lock(connection.record->mutex);
        connection.record->state = "queued";
    }
    const auto& ticket = *connection.read_ticket;
    connection.read_waiting = !ticket.done() && std::chrono::steady_clock::now() < ticket.deadline();
    return connection.read_waiting;
}

template <bool Measure>
void IdleIo::Serve(std::shared_ptr<ServerConnection>& connection, bool first_service) {
    using Phase = ServerConnection::Phase;
    if (connection->phase == Phase::kBackup) {
        if (!AdvanceBackup<Measure>(*connection)) {
            connection->backup_output.reset();
            server_.CloseClient(*connection);
            connection.reset();
        }
        return;
    }
    if (connection->read_waiting) {
        const bool readable = std::exchange(connection->read_ready, false);
        if (readable && connection->read_watched && ClientGone(*connection)) {
            server_.CloseClient(*connection);
            connection.reset();
            return;
        }
        if (StillWaits(*connection)) return;
    }
    bool alive = true;
    if (connection->record->killed.load()) {
        // The control request can arrive after this pass scanned queued
        // stops. Leave an undispatched statement for the next scan.
        if (connection->phase == Phase::kReady && !connection->control_request) return;
        alive = connection->phase == Phase::kReply && (connection->irreversible_reply ||
            connection->killed_statement_reply || connection->record->self_kill_reply.load());
    }
    try {
        // The wait for a plan ends when a new attempt succeeds.
        if (connection->waiting_plan) connection->waiting_credit = false;
        if (alive && !connection->waiting_credit) {
            // A quiet worker handoff has yet to be polled on this owner.
            // Registered connections use the readiness reported by the poll.
            if (first_service && connection->phase == Phase::kInput && connection->session.greeted &&
                !connection->read_ready && !connection->input_deadline &&
                !connection->waiting_line_credit && connection->pending.empty() &&
                connection->request_line.empty() && !connection->session.Watching() &&
                std::chrono::steady_clock::now() >= connection->idle_deadline)
                connection->read_ready = true;
            alive = Progress<Measure>(*connection);
        }
    } catch (const std::invalid_argument& error) {
        alive = RejectProtocol(*connection, error);
    } catch (const std::runtime_error& error) {
        alive = RejectProtocol(*connection, error);
    }
    const auto now = std::chrono::steady_clock::now();
    const bool held = HeldBack(*connection);
    if (alive && !connection->session.greeted && !DelayedLoginReply(*connection) && !held &&
        now >= connection->handshake_deadline) {
        if (connection->phase == Phase::kTls || connection->phase == Phase::kProxy) {
            LogHandshakeTimeout(*connection);
            alive = false;
        } else if (connection->phase == Phase::kReply) alive = false;
        else {
            // A slow client, not a malformed request: told why, then closed.
            LogMessage(LogLevel::kWarn, LogComponent::kServer, "connection terminated", {
                {"phase", "handshake"}, {"reason", "timeout"},
                {"error", "HELLO 3 was not completed within the I/O timeout"},
                {"socket", std::to_string(connection->socket)}, {"peer", connection->peer_endpoint},
            });
            // A request still queued for credit leaves the queue with this reply.
            connection->waiting_credit = false;
            connection->credit_deadline.reset();
            ReplyTerminalInputError(*connection,
                Protocol::Error("PROTOCOL", "HELLO 3 was not completed within the I/O timeout",
                    {{"reason", "hello_timeout"}}));
        }
    } else if (alive && (connection->waiting_credit || held)) {
        if (connection->credit_deadline && now >= *connection->credit_deadline) {
            // Unread frames follow the line, so the refused request closes.
            // One that is held back is no failed login, and not audited.
            std::optional<StatementStopReason> stopped;
            if (connection->waiting_plan) stopped = EndPlanHold(*connection);
            const std::string_view reason = held ? "replication_install" : "input_budget";
            LogMessage(LogLevel::kWarn, LogComponent::kServer, "request refused", {
                {"reason", reason}, {"error", held ? "an installation of a directory held the request back for the I/O timeout"
                                                   : "payload credit was not granted within the I/O timeout"},
                {"phase", "input_credit"}, {"requested_bytes", std::to_string(connection->payload_credit_bytes)},
                {"socket", std::to_string(connection->socket)}, {"peer", connection->peer_endpoint},
            });
            connection->waiting_credit = false;
            connection->credit_deadline.reset();
            connection->session.close_after_reply = true;
            if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterPayloadCreditRefused, connection->session.connection_id);
            if (stopped) ReplyStopped(*connection, *stopped);
            else Reply(*connection, Protocol::Error("BUSY", held ? "this member replaces its tables" : "input byte budget is full",
                {{"reason", reason}}));
        }
    } else if (alive && ((connection->input_deadline && now >= *connection->input_deadline) ||
        (connection->output_deadline && now >= *connection->output_deadline) ||
        (connection->phase == Phase::kInput && !connection->input_deadline &&
         now >= connection->idle_deadline))) {
        // A frame that stops arriving is told before the close;
        // a stalled line or reply is closed without one.
        if (connection->phase == Phase::kInput && !connection->output_deadline && connection->frames &&
            !connection->waiting_credit) {
            ExpireFrame(*connection);
        } else {
            const auto& prefix = connection->response_prefix;
            const auto termination = connection->output_deadline
                ? (prefix ? MakeWriteDeadlineTermination(prefix->offset, prefix->size) :
                    MakeWriteDeadlineTermination(connection->response_offset, connection->response.size()))
                : MakePhaseDeadlineTermination("read", connection->request_line.empty() ?
                    "request line deadline exceeded" : "payload deadline exceeded");
            LogTransportTimeout(*connection, termination);
            if (!connection->input_deadline && !connection->output_deadline)
                if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                    hook->Run(FeedDeliveryTestHook::Point::kBeforeIdleTimeoutClose, connection->session.connection_id);
            alive = false;
        }
    }
    if (!alive) {
        connection->waiting_credit = false;
        server_.CloseClient(*connection);
        connection.reset();
        PumpCredits<Measure>();
    } else if (connection->phase == Phase::kReady && connection->control_request) {
        RunControl(*connection);
    } else if (connection->phase == Phase::kReady) {
        // Out of this thread's wait before another thread can own or close the socket.
        if constexpr (Measure) {
            auto* timing = connection->index_build_request ? nullptr : connection->request_timing.get();
            if (timing) timing->BeforeUnregister();
            poller_.Remove<true>(connection->io_token, timing ? timing->HandoffUnregister() : nullptr);
            if (timing) timing->AfterUnregister();
        } else poller_.Remove(connection->io_token);
        if (connection->index_build_request) {
            if (server_.DispatchIndexBuild(connection)) connection.reset();
            else if (const auto stop = connection->record->statement->Complete()) ReplyStopped(*connection, *stop);
            else Reply(*connection, Protocol::Error("BUSY", "the index build executor is full",
                {{"reason", "index_build_capacity"}}));
        } else server_.DispatchClient<Measure>(connection);
    } else if (connection->phase == Phase::kInput &&
        (connection->session.Watching())) {
        poller_.Remove(connection->io_token);
        if (server_.HandOff(connection)) connection.reset();
        else { server_.CloseClient(*connection); connection.reset(); }
    }
}

void IdleIo::Abandon(std::shared_ptr<ServerConnection>& connection, const std::exception& error) {
    // Replying could need the memory that just ran out, so the client gets
    // none. A connection a worker already received belongs to that worker.
    if (connection && !connection->worker_queued) {
        connection->waiting_credit = false;
        server_.CloseClient(*connection);
    }
    connection.reset();
    LogMessage(LogLevel::kError, LogComponent::kServer,
        "connection closed after an internal error", {{"error", error.what()}});
}

std::chrono::steady_clock::time_point IdleIo::NextDeadline(const ServerConnection& connection, bool delayed) {
    using Clock = std::chrono::steady_clock;
    auto due = Clock::time_point::max();
    const auto until = [&](Clock::time_point at) { due = std::min(due, at); };
    if (delayed) until(connection.session.reply_not_before);
    const bool held = HeldBack(connection);
    if (!connection.session.greeted && !DelayedLoginReply(connection) && !held) until(connection.handshake_deadline);
    if (connection.input_deadline) until(*connection.input_deadline);
    if (connection.output_deadline) until(*connection.output_deadline);
    if (connection.read_waiting) until(connection.read_ticket->deadline());
    if ((connection.waiting_credit || held) && connection.credit_deadline) until(*connection.credit_deadline);
    else if (connection.phase == ServerConnection::Phase::kInput && !connection.input_deadline) until(connection.idle_deadline);
    return due;
}

template <bool Measure>
void IdleIo::Run() {
    using Clock = std::chrono::steady_clock;
    using Phase = ServerConnection::Phase;
    struct Owned {
        explicit Owned(std::uint64_t token) : deadline(token) {}
        std::shared_ptr<ServerConnection> connection;
        ConnectionDeadlines::Entry deadline;
        bool first_service = true;
    };
    // The connections this thread owns, by poller token. The map keeps timer
    // entries at stable addresses even when it rehashes.
    std::unordered_map<std::uint64_t, Owned> clients;
    ConnectionDeadlines deadlines;
    std::uint64_t next_token = 0U;
    // serve: this pass. waiting: a queue refusal or line credit, retried on
    // every pass. immediate: buffered input or granted credit, served by a
    // pass that does not wait.
    std::vector<std::uint64_t> serve, waiting, immediate;
    // Whether one of `waiting` is held back.
    bool held_back = false;
    std::vector<std::shared_ptr<ServerConnection>> arrived;
    std::vector<std::weak_ptr<ServerConnection>> touched;
    std::vector<server_detail::ReadinessPoller::Ready> ready;
    std::vector<std::shared_ptr<BackupInput>> backup_arrived;
    std::unordered_map<std::uint64_t, std::shared_ptr<BackupInput>> backup_inputs;
    std::vector<std::uint64_t> backup_outputs;
    struct PipelineOutput {
        PipelineOutput(std::uint64_t token, DeferredPipeline args) : args(std::move(args)), deadline(token) {}
        DeferredPipeline args;
        ConnectionDeadlines::Entry deadline;
    };
    std::vector<DeferredPipeline> pipeline_arrived;
    std::unordered_map<std::uint64_t, PipelineOutput> pipelines;
    const auto retire_pipeline = [&](const auto& entry, PipelineReply& reply) {
        poller_.Remove(entry->first);
        deadlines.Remove(entry->second.deadline);
        pipelines.erase(entry);
        if (std::exchange(reply.registered_token, 0U) != 0U) reply.unregistered.notify_one();
    };
    const auto flush_pipeline = [&](const auto& entry) {
        const auto reply = entry->second.args.reply;
        const auto connection = entry->second.args.connection.lock();
        std::unique_lock lock(reply->mutex);
        auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire);
        if (!reply->released && reply->writing && connection && hook) {
            lock.unlock();
            hook->Run(FeedDeliveryTestHook::Point::kBeforeTimedReplyResume, connection->session.connection_id);
            lock.lock();
        }
        if (reply->released || !connection || connection->record->killed.load()) {
            retire_pipeline(entry, *reply);
            return;
        }
        const auto socket = connection->socket;
        const auto close_pipeline = [&] {
            reply->failed = true;
            retire_pipeline(entry, *reply);
            // The worker still owns the statement and will close the socket.
            (void)ShutdownSocket(socket);
            lock.unlock();
        };
        if (Clock::now() >= reply->deadline) {
            const auto offset = reply->offset, size = reply->size;
            close_pipeline();
            LogTransportTimeout(socket, connection->peer_endpoint, MakeWriteDeadlineTermination(offset, size));
            return;
        }
        reply->writing = true;
        const auto before = reply->offset;
        if (!WriteBuffer(*connection, reply->View(), reply->offset, reply->write_size, reply->wait)) {
            close_pipeline();
            return;
        }
        if (reply->offset == reply->size) {
            retire_pipeline(entry, *reply);
            return;
        }
        if (reply->offset != before)
            reply->deadline = Clock::now() + std::chrono::milliseconds(server_.config_.client_io_timeout_ms);
        const auto registration_failed = [&](const std::exception& error) {
            close_pipeline();
            DeferLogMessage(LogLevel::kError, LogComponent::kServer, "cannot register pipelined output", {{"error", error.what()}});
        };
        try {
            poller_.Set(entry->first, socket, reply->wait);
            reply->registered_token = entry->first;
            deadlines.Set(entry->second.deadline, reply->deadline);
        } catch (const std::runtime_error& error) {
            registration_failed(error);
            return;
        } catch (const std::invalid_argument& error) {
            registration_failed(error);
            return;
        } catch (const std::bad_alloc& error) {
            registration_failed(error);
            return;
        }
        lock.unlock();
        if (hook) hook->Run(FeedDeliveryTestHook::Point::kAfterDeferredPipelineRegistered, connection->session.connection_id);
    };
    const auto stop_backup = [](BackupInput& input) {
        auto watching = BackupInput::kWatching;
        if (input.state.compare_exchange_strong(watching, BackupInput::kPeerInput))
            (void)input.control->RequestStop(StatementStopReason::kKilled);
    };
    const auto release_backup = [](BackupInput& input) {
        {
            std::lock_guard lock(input.mutex);
            input.token = 0U;
        }
        input.unregistered.notify_one();
    };
    const auto fail = [&](const std::exception& error) {
        LogMessage(LogLevel::kError, LogComponent::kServer,
            "connection transport terminated", {{"error", error.what()}});
        server_.Stop();
    };
    const auto own = [&](std::shared_ptr<ServerConnection>& connection) {
        auto token = ++next_token;
        if (auto& backup = connection->backup_output; backup) {
            auto& input = *backup->input;
            backup->peer_input = input.state.exchange(BackupInput::kReleased) == BackupInput::kPeerInput;
            // Transfer the input guard's registration without a gap. The
            // worker published the prepared connection and no longer uses it.
            if (input.token != 0U) {
                token = input.token;
                backup_inputs.erase(token);
                release_backup(input);
            }
            backup_outputs.push_back(token);
        }
        connection->io_token = token;
        if (connection->session.slot_watch)
            if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kBeforeIdleWatchAdoption, 0U);
        // Even a rehash failure must leave the socket where shutdown can
        // close it and notify a takeover waiting for its closure.
        auto& adopted = clients.try_emplace(token, token).first->second;
        adopted.connection = std::move(connection);
        serve.push_back(token);
    };
    const auto mark = [&](const std::shared_ptr<ServerConnection>& connection, std::vector<std::uint64_t>& into) {
        const auto found = clients.find(connection->io_token);
        if (found != clients.end() && found->second.connection == connection) into.push_back(found->first);
    };
    // After a step: the events the connection waits for and its next deadline.
    const auto settle = [&](std::uint64_t token, Owned& owned) {
        const auto& connection = *owned.connection;
        if (connection.phase == Phase::kBackup) {
            const auto& backup = *connection.backup_output;
            auto events = connection.io_wait;
            if (!backup.terminal && !backup.peer_input) events = static_cast<short>(events | POLLIN);
            poller_.Set(token, connection.socket, events);
            deadlines.Set(owned.deadline, connection.output_deadline.value_or(Clock::time_point::max()));
            return;
        }
        const bool delayed = connection.phase == Phase::kReply && Clock::now() < connection.session.reply_not_before;
        const bool held = HeldBack(connection);
        held_back = held_back || held;
        const bool parked = connection.phase == Phase::kReady || connection.waiting_line_credit || held;
        const bool watched = connection.read_waiting && connection.read_watched;
        const auto events = static_cast<short>(watched ? POLLIN :
            parked || delayed || connection.waiting_credit ? 0 : connection.io_wait);
        if constexpr (Measure) {
            auto* timing = connection.phase == Phase::kInput ? connection.request_timing.get() : nullptr;
            poller_.Set<true>(token, connection.socket, events,
                timing ? timing->InputPollerChange(events == 0) : nullptr);
            if (timing && (events & POLLIN) != 0) timing->InputArmed();
        } else poller_.Set(token, connection.socket, events);
        deadlines.Set(owned.deadline, NextDeadline(connection, delayed));
        // The end of its wait serves it.
        if (parked && !connection.read_waiting) waiting.push_back(token);
        if (connection.read_ready && !connection.waiting_credit && connection.phase == Phase::kInput) {
            immediate.push_back(token);
        } else if (connection.phase == Phase::kInput && connection.input_deadline && (events & POLLIN) != 0) {
            if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire))
                hook->Run(FeedDeliveryTestHook::Point::kAfterInputReadRegistered, connection.session.connection_id);
        }
    };
    try {
        while (server_.running_.load()) {
            poller_.DrainWake();
            std::shared_ptr<PipelineReply> pipeline_releases;
            {
                std::lock_guard lock(mutex_);
                arrived.swap(incoming_);
                statements_.insert(statements_.end(), std::make_move_iterator(incoming_statements_.begin()),
                    std::make_move_iterator(incoming_statements_.end()));
                incoming_statements_.clear();
                touched.swap(touched_incoming_);
                backup_arrived.swap(incoming_backup_inputs_);
                pipeline_arrived.swap(incoming_pipelines_);
                pipeline_releases.swap(pipeline_releases_);
            }
            while (pipeline_releases) {
                const auto reply = std::move(pipeline_releases);
                pipeline_releases = std::move(reply->next_release);
                std::lock_guard lock(reply->mutex);
                if (reply->registered_token != 0U)
                    retire_pipeline(pipelines.find(reply->registered_token), *reply);
            }
            for (const auto& args : pipeline_arrived) {
                const auto token = ++next_token;
                try {
                    auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire);
                    if (hook) hook->Run(FeedDeliveryTestHook::Point::kBeforeDeferredPipelineInsert, token);
                    const auto entry = pipelines.try_emplace(token, token, args).first;
                    if (hook) hook->Run(FeedDeliveryTestHook::Point::kBeforeDeferredPipelineDeadline, token);
                    deadlines.Set(entry->second.deadline, args.ready);
                } catch (const std::bad_alloc&) {
                    {
                        std::lock_guard lock(args.reply->mutex);
                        if (const auto entry = pipelines.find(token); entry != pipelines.end())
                            retire_pipeline(entry, *args.reply);
                        if (!args.reply->released) {
                            args.reply->failed = true;
                            if (const auto connection = args.connection.lock()) (void)ShutdownSocket(connection->socket);
                        }
                    }
                    DeferLogMessage(LogLevel::kError, LogComponent::kServer, "cannot allocate pipelined output timer");
                }
            }
            pipeline_arrived.clear();
            for (const auto& input : backup_arrived) {
                std::lock_guard lock(input->mutex);
                if (input->state.load() != BackupInput::kWatching) continue;
                const auto token = ++next_token;
                const auto registered = backup_inputs.try_emplace(token, input).first;
                try {
                    poller_.Set(token, input->socket, POLLIN);
                    input->token = token;
                } catch (const std::exception& error) {
                    poller_.Remove(token);
                    backup_inputs.erase(registered);
                    stop_backup(*input);
                    DeferLogMessage(LogLevel::kError, LogComponent::kServer, "cannot monitor backup connection",
                        {{"error", error.what()}});
                }
            }
            backup_arrived.clear();
            for (auto& connection : arrived) own(connection);
            arrived.clear();
            for (const auto& weak : touched) if (const auto connection = weak.lock()) mark(connection, serve);
            touched.clear();
            CheckStatements();
            std::erase_if(backup_outputs, [&](std::uint64_t token) {
                const auto found = clients.find(token);
                if (found == clients.end() || found->second.connection->phase != Phase::kBackup) return true;
                const auto& backup = *found->second.connection->backup_output;
                if ((backup.job != BackupOutput::Job::kNone && backup.done.load(std::memory_order_acquire)) ||
                    (backup.job != BackupOutput::Job::kFinish && !backup.failure && backup.stop.stop_requested()))
                    serve.push_back(token);
                return false;
            });
            for (auto& connection : clients_returned_) own(connection);
            clients_returned_.clear();
            for (const auto& connection : touched_) mark(connection, serve);
            touched_.clear();
            PumpCredits<Measure>();
            for (const auto& connection : credit_ready_) mark(connection, serve);
            credit_ready_.clear();
            serve.insert(serve.end(), waiting.begin(), waiting.end());
            waiting.clear();
            held_back = false;
            serve.insert(serve.end(), immediate.begin(), immediate.end());
            immediate.clear();
            const auto due_now = Clock::now();
            while (const auto token = deadlines.TakeDue(due_now)) {
                if (auto* hook = server_.delivery_test_hook_.load(std::memory_order_acquire)) {
                    const auto found = clients.find(*token);
                    if (found != clients.end()) {
                        const auto& connection = *found->second.connection;
                        if (connection.phase == Phase::kTls || connection.phase == Phase::kProxy)
                            hook->Run(FeedDeliveryTestHook::Point::kBeforeHandshakeDeadlineService, connection.session.connection_id);
                        else if (connection.phase == Phase::kInput && !connection.read_ready)
                            hook->Run(FeedDeliveryTestHook::Point::kBeforeInputDeadlineService, connection.session.connection_id);
                    }
                }
                serve.push_back(*token);
            }
            std::sort(serve.begin(), serve.end());
            serve.erase(std::unique(serve.begin(), serve.end()), serve.end());
            for (const auto token : serve) {
                const auto found = clients.find(token);
                if (found == clients.end()) {
                    if (const auto pipeline = pipelines.find(token); pipeline != pipelines.end()) flush_pipeline(pipeline);
                    continue;
                }
                auto connection = found->second.connection;
                // Closed while its stopped statement was answered.
                if (connection->socket == kInvalidSocket) connection.reset();
                else {
                    try { Serve<Measure>(connection, std::exchange(found->second.first_service, false)); }
                    catch (const std::exception& error) {
                        // AdvanceBackup reports failures after its cleanup job.
                        // An exception escaping it is a failure of finalization.
                        if (connection) connection->backup_output.reset();
                        Abandon(connection, error);
                    }
                }
                if (connection) {
                    // A registration the poller refuses closes only this connection.
                    try { settle(token, found->second); continue; }
                    catch (const std::exception& error) {
                        if (connection->phase == Phase::kBackup) {
                            auto& backup = *connection->backup_output;
                            if (backup.job != BackupOutput::Job::kFinish && !backup.failure)
                                backup.failure = std::current_exception();
                            backup.peer_input = true;
                            (void)backup.input->control->RequestStop(StatementStopReason::kKilled);
                            connection->io_wait = 0;
                            connection->output_deadline.reset();
                            poller_.Remove(token);
                            deadlines.Remove(found->second.deadline);
                            if (backup.job == BackupOutput::Job::kNone) immediate.push_back(token);
                            DeferLogMessage(LogLevel::kError, LogComponent::kServer, "cannot monitor backup connection",
                                {{"error", error.what()}});
                            continue;
                        }
                        Abandon(connection, error);
                    }
                }
                // Handed on, which Serve took out of the wait first, or closed.
                poller_.Forget(token);
                deadlines.Remove(found->second.deadline);
                clients.erase(found);
            }
            serve.clear();
            PumpCredits<Measure>();
            for (const auto& connection : credit_ready_) mark(connection, immediate);
            credit_ready_.clear();
            int timeout = -1;
            const auto now = Clock::now();
            const auto limit_wait = [&](Clock::duration duration) {
                const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(duration).count();
                const auto bounded = static_cast<int>(std::clamp<std::int64_t>(remaining, 0, INT_MAX));
                timeout = timeout < 0 ? bounded : std::min(timeout, bounded);
            };
            if (const auto deadline = deadlines.Next()) limit_wait(*deadline - now);
            // A deadline can pass after CheckStatements. Poll with zero timeout
            // for it until that scan dispatches the stop, then retire the timer.
            for (const auto& tracked : statements_)
                if (const auto deadline = tracked.statement->deadline(); deadline && !tracked.deadline_processed)
                    limit_wait(*deadline - tracked.statement->DeadlineNow(now));
            std::erase_if(backup_inputs, [&](const auto& entry) {
                if (entry.second->state.load() == BackupInput::kWatching) return false;
                poller_.Remove(entry.first);
                release_backup(*entry.second);
                return true;
            });
            if (held_back) limit_wait(kHeldRequestRetry);
            if (!immediate.empty()) timeout = 0;
            if (!server_.running_.load()) break;
            (void)poller_.Wait(timeout, ready);
            [[maybe_unused]] Clock::time_point reported_at{};
            if constexpr (Measure) if (!ready.empty()) reported_at = Clock::now();
            for (const auto& reported : ready) {
                const auto found = clients.find(reported.token);
                if (found == clients.end()) {
                    if (const auto backup = backup_inputs.find(reported.token); backup != backup_inputs.end())
                        stop_backup(*backup->second);
                    else if (pipelines.contains(reported.token)) serve.push_back(reported.token);
                    continue;
                }
                // A writable reply is not input: Write runs in its phase regardless.
                auto& connection = *found->second.connection;
                if (connection.phase == Phase::kBackup)
                    connection.backup_output->ready = static_cast<short>(connection.backup_output->ready | reported.events);
                else if (connection.phase != Phase::kReply) connection.read_ready = true;
                if constexpr (Measure) {
                    if (connection.phase == Phase::kInput && (reported.events & POLLIN) != 0) {
                        ClaimTiming(connection);
                        if (connection.request_timing) connection.request_timing->ObserveInput(reported_at, true);
                    }
                }
                serve.push_back(reported.token);
            }
        }
    } catch (const std::exception& error) {
        // Only the poller, wake-ups and the scan itself fail here.
        fail(error);
    }
    // The poller will not wait again. Workers can close their borrowed sockets,
    // including when an error prevented removal of a kernel registration.
    for (const auto& entry : backup_inputs) release_backup(*entry.second);
    for (const auto& entry : pipelines) {
        auto& reply = *entry.second.args.reply;
        std::lock_guard lock(reply.mutex);
        reply.registered_token = 0U;
        reply.unregistered.notify_one();
    }
    for (const auto& entry : clients) {
        if (const auto& backup = entry.second.connection->backup_output; backup)
            (void)backup->input->control->RequestStop(StatementStopReason::kKilled);
    }
    JoinBackupProducer();
    const auto close_owned = [&](const std::shared_ptr<ServerConnection>& connection) {
        if (!connection) return;
        if (connection->backup_output) {
            try { CancelPreparedBackup(*connection); }
            catch (const std::exception& error) {
                LogMessage(LogLevel::kError, LogComponent::kServer, "backup stream finalization failed",
                    {{"error", error.what()}});
            }
        }
        server_.CloseClient(*connection);
    };
    for (const auto& entry : clients) close_owned(entry.second.connection);
    for (const auto& connection : arrived) close_owned(connection);
    for (const auto& connection : clients_returned_) close_owned(connection);
    arrived.clear();
    const auto close_queued = [&](const auto& tracked) {
        if (tracked.statement) (void)tracked.statement->RequestStop(StatementStopReason::kKilled);
        if (tracked.io_claimed || (tracked.statement && tracked.statement->TakeQueuedStop()))
            server_.CloseClient(*tracked.connection);
    };
    for (const auto& tracked : statements_) close_queued(tracked);
    statements_.clear();
    {
        std::lock_guard lock(mutex_);
        for (const auto& tracked : incoming_statements_) close_queued(tracked);
        incoming_statements_.clear();
        arrived.swap(incoming_);
        incoming_backup_inputs_.clear();
        incoming_pipelines_.clear();
        while (pipeline_releases_) {
            const auto reply = std::move(pipeline_releases_);
            pipeline_releases_ = std::move(reply->next_release);
        }
    }
    for (const auto& connection : arrived) close_owned(connection);
}

// The worker and transport tests call these from other translation units.
template bool IdleIo::Parse<false>(ServerConnection&, bool, bool);
template bool IdleIo::Parse<true>(ServerConnection&, bool, bool);
template bool IdleIo::Write<false>(ServerConnection&, bool, std::optional<RequestTimingClock::time_point>);
template bool IdleIo::Write<true>(ServerConnection&, bool, std::optional<RequestTimingClock::time_point>);
template bool IdleIo::Progress<false>(ServerConnection&);
template bool IdleIo::WriteBuffer<false>(ServerConnection&);
template void IdleIo::PumpCredits<false>();
template void IdleIo::Serve<false>(std::shared_ptr<ServerConnection>&, bool);

}  // namespace chunkdb
