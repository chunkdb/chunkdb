#include "chunkdb/logging.hpp"
#include "server_feed.hpp"
#include "server_idle.hpp"
#include "server_slots_test_utils.hpp"
#include "server_tls.hpp"

#include <openssl/bio.h>
#include <openssl/err.h>

#include <array>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

namespace chunkdb {
struct IdleTransportTestAccess {
    static void SetPools(IdleIo& io, const std::shared_ptr<server_detail::ConnectionByteBudget>& pool) {
        io.login_line_credit_ = pool;
        io.line_credit_ = pool;
        io.data_line_credit_ = pool;
        io.control_output_credit_ = pool;
    }
    static auto HoldInputCredit(IdleIo& io) {
        io.data_credit_ = std::make_shared<server_detail::ConnectionByteBudget>(1U, [] {});
        return io.data_credit_->TryAcquire(1U);
    }
    static auto Pump(IdleIo& io) {
        io.PumpCredits<false>();
        assert(io.data_waiter_count_.load() == io.data_waiters_.size());
        return std::exchange(io.credit_ready_, {});
    }
    static bool Progress(IdleIo& io, ServerConnection& connection) { return io.Progress(connection); }
    static bool Read(IdleIo& io, ServerConnection& connection) { return io.Read(connection); }
    static bool WriteBuffer(IdleIo& io, ServerConnection& connection) { return io.WriteBuffer(connection); }
    static bool Write(IdleIo& io, ServerConnection& connection) { return io.Write(connection); }
    static void Serve(IdleIo& io, std::shared_ptr<ServerConnection>& connection) {
        // The BIO fixture drives an established connection, outside worker handoff.
        io.Serve(connection, /*first_service=*/false);
    }
};
}

namespace {
using namespace chunkdb;
using namespace chunkdb::server_detail;
using chunkdb::test::tls_detail::Owned;
using Phase = ServerConnection::Phase;
using Clock = std::chrono::steady_clock;

ServerConfig TlsConfig(const std::filesystem::path& directory) {
    const auto cert = directory / "test-cert.pem";
    const auto key = directory / "test-key.pem";
    test::WriteTestTlsFiles(cert, key);
    ServerConfig config;
    config.tls_enabled = true;
    config.tls_cert_path = cert.string();
    config.tls_key_path = key.string();
    return config;
}

struct Transport {
    test::ScopedTempDir directory{"chunkdb-tls-error-queue"};
    const ServerConfig config = TlsConfig(directory.path());
    ChunkServer server{config, std::make_shared<CommandEngine>(EngineConfig{.require_auth = false},
        std::make_shared<TableCatalog>(feed_test::Config(std::filesystem::canonical(directory.path()))))};
    IdleIo io{server};
    Owned<SSL_CTX, SSL_CTX_free> server_context{BuildTlsContext(config)};
    std::shared_ptr<ConnectionByteBudget> pool = std::make_shared<ConnectionByteBudget>(1048576U, [] {});

    Transport() { IdleTransportTestAccess::SetPools(io, pool); }
};

// A bounded BIO pair drives real TLS operations one readiness step at a time.
// An empty input or full output deterministically forces OpenSSL to return WANT.
struct TlsPair {
    explicit TlsPair(Transport& owner) : transport(owner) {
        assert(client_context);
        assert(SSL_CTX_set_max_proto_version(client_context.get(), TLS1_2_VERSION) == 1);
        SSL_CTX_set_options(client_context.get(), SSL_OP_NO_COMPRESSION);
        client.reset(SSL_new(client_context.get()));
        assert(server && client);
        BIO* server_bio = nullptr;
        BIO* client_bio = nullptr;
        assert(BIO_new_bio_pair(&server_bio, 32768U, &client_bio, 32768U) == 1);
        SSL_set_bio(server.get(), server_bio, server_bio);
        SSL_set_bio(client.get(), client_bio, client_bio);
        connection.tls = server.get();
        // This fixture enters the TLS phase directly, bypassing IdleIo::Initialize.
        connection.handshake_deadline = Clock::now() + std::chrono::milliseconds(transport.config.client_io_timeout_ms);
        connection.phase = Phase::kTls;
    }

    void ConnectStep(bool finished) {
        ERR_clear_error();
        const auto result = SSL_connect(client.get());
        if (finished) assert(result == 1);
        else assert(result < 0 && SSL_get_error(client.get(), result) == SSL_ERROR_WANT_READ);
    }

    void FinishHandshake() {
        ConnectStep(false); // ClientHello
        assert(IdleTransportTestAccess::Progress(transport.io, connection));
        assert(connection.phase == Phase::kTls && connection.io_wait == POLLIN);
        ConnectStep(false); // client Finished
        assert(IdleTransportTestAccess::Progress(transport.io, connection));
        assert(connection.phase == Phase::kInput);
        ConnectStep(true); // server Finished
    }

    Transport& transport;
    Owned<SSL_CTX, SSL_CTX_free> client_context{SSL_CTX_new(TLS_client_method())};
    Owned<SSL, SSL_free> server{SSL_new(transport.server_context.get())};
    Owned<SSL, SSL_free> client;
    std::shared_ptr<ServerConnection> owned = std::make_shared<ServerConnection>();
    ServerConnection& connection = *owned;
};

void PriorThreadErrorDoesNotEndHandshake(Transport& transport) {
    TlsPair pair(transport);
    ERR_raise(ERR_LIB_SSL, ERR_R_INTERNAL_ERROR);
    assert(ERR_peek_error() != 0);
    assert(IdleTransportTestAccess::Progress(transport.io, pair.connection));
    assert(pair.connection.phase == Phase::kTls && pair.connection.io_wait == POLLIN);
    assert(ERR_peek_error() == 0);
    pair.FinishHandshake();
    assert(!pair.connection.session.channel_bindings.tls_server_end_point.empty());
}

void PriorThreadErrorDoesNotEndRead(Transport& transport, bool syscall) {
    TlsPair pair(transport);
    pair.FinishHandshake();
    if (syscall) ERR_raise(ERR_LIB_SYS, EPIPE);
    else ERR_raise(ERR_LIB_SSL, ERR_R_INTERNAL_ERROR);
    assert(ERR_peek_error() != 0);
    assert(IdleTransportTestAccess::Read(transport.io, pair.connection));
    assert(pair.connection.io_wait == POLLIN && pair.connection.pending.empty() && !pair.connection.input_deadline);
    assert(ERR_peek_error() == 0);

    assert(SSL_write(pair.client.get(), "PING\r\n", 6) == 6);
    assert(IdleTransportTestAccess::Read(transport.io, pair.connection));
    std::string line;
    assert(pair.connection.pending.extract_line(&line, 1024U) && line == "PING\r\n");
}

void PriorThreadErrorDoesNotEndWrite(Transport& transport) {
    TlsPair pair(transport);
    pair.FinishHandshake();
    auto& connection = pair.connection;
    connection.response = "+PONG\r\n";
    connection.reply_credit = transport.pool->TryAcquire(connection.response.size());
    assert(connection.reply_credit);

    // Occupy the entire BIO before the first SSL_write. Remove these bytes
    // from the peer BIO before letting the client read any TLS data.
    auto* output = SSL_get_wbio(pair.server.get());
    auto* input = SSL_get_rbio(pair.client.get());
    assert(BIO_ctrl_pending(input) == 0U);
    const std::string filler(BIO_get_write_guarantee(output), 'x');
    assert(!filler.empty());
    std::size_t count = 0U;
    assert(BIO_write_ex(output, filler.data(), filler.size(), &count) == 1 && count == filler.size());
    assert(BIO_get_write_guarantee(output) == 0U);

    ERR_raise(ERR_LIB_SSL, ERR_R_INTERNAL_ERROR);
    assert(ERR_peek_error() != 0);
    assert(IdleTransportTestAccess::WriteBuffer(transport.io, connection));
    assert(connection.io_wait == POLLOUT && connection.response_offset == 0U);
    assert(connection.response_write_size == static_cast<int>(connection.response.size()));
    assert(ERR_peek_error() == 0);

    std::string drained(filler.size(), '\0');
    assert(BIO_read_ex(input, drained.data(), drained.size(), &count) == 1 && drained == filler);
    assert(IdleTransportTestAccess::WriteBuffer(transport.io, connection));
    assert(connection.response_offset == connection.response.size() && connection.response_write_size == 0);
    std::string reply(connection.response.size(), '\0');
    assert(SSL_read_ex(pair.client.get(), reply.data(), reply.size(), &count) == 1);
    assert(count == reply.size() && reply == connection.response);
}

void ReadAheadSurvivesReply(Transport& transport, bool split_record) {
    TlsPair pair(transport);
    SSL_set_read_ahead(pair.server.get(), 1);
    pair.FinishHandshake();
    auto& connection = pair.connection;
    constexpr std::string_view hello = "HELLO 3\r\n";
    const auto bytes = static_cast<int>(hello.size());
    assert(SSL_write(pair.client.get(), hello.data(), bytes) == bytes);
    assert(SSL_write(pair.client.get(), hello.data(), bytes) == bytes);
    auto* input = SSL_get_rbio(pair.server.get());
    auto* output = SSL_get_wbio(pair.client.get());
    char last_byte{};
    if (split_record) {
        // Deliver both encrypted records except for the last byte of the second.
        std::string records(BIO_ctrl_pending(input), '\0');
        std::size_t count = 0U;
        assert(records.size() > 1U);
        assert(BIO_read_ex(input, records.data(), records.size(), &count) == 1 && count == records.size());
        last_byte = records.back();
        records.pop_back();
        assert(BIO_write_ex(output, records.data(), records.size(), &count) == 1 && count == records.size());
    }
    connection.read_ready = true;
    assert(IdleTransportTestAccess::Progress(transport.io, connection));
    assert(connection.phase == Phase::kReply && connection.session.greeted);
    assert(BIO_ctrl_pending(input) == 0U && SSL_pending(pair.server.get()) == 0);
    assert(SSL_has_pending(pair.server.get()) != 0 && connection.read_ready);

    // Exercise the write-to-input transition independently of the read hint.
    connection.read_ready = false;
    assert(IdleTransportTestAccess::Progress(transport.io, connection));
    assert(connection.phase == Phase::kInput && connection.read_ready);
    assert(IdleTransportTestAccess::Progress(transport.io, connection));
    if (split_record) {
        assert(connection.phase == Phase::kInput && connection.io_wait == POLLIN);
        assert(connection.record_deadline && connection.input_deadline && !connection.read_ready);
        assert(SSL_has_pending(pair.server.get()) != 0 && BIO_ctrl_pending(input) == 0U);
        std::size_t count = 0U;
        assert(BIO_write_ex(output, &last_byte, 1U, &count) == 1 && count == 1U);
        connection.read_ready = true; // The transport has reported readability for the remainder.
        assert(IdleTransportTestAccess::Progress(transport.io, connection));
        assert(!connection.record_deadline && !connection.input_deadline);
    }
    assert(connection.phase == Phase::kReply);
    assert(connection.response.find("HELLO was already sent on this connection") != std::string::npos);
}

void GreetingParsesReadyBytesBeforeExpiry(Transport& transport) {
    TlsPair pair(transport);
    pair.FinishHandshake();
    auto& connection = pair.connection;
    connection.pending.append("HELLO ", 6U);
    assert(SSL_write(pair.client.get(), "3\r\n", 3) == 3);
    connection.handshake_deadline = Clock::now();
    connection.input_deadline = connection.handshake_deadline;
    connection.read_ready = true;
    auto ready = pair.owned;
    IdleTransportTestAccess::Serve(transport.io, ready);
    assert(ready && connection.session.greeted && connection.phase == Phase::kReply);
    assert(connection.response.starts_with('%') && !connection.session.close_after_reply);
}

void ExpiredLineDoesNotConsumeRemainder(Transport& transport, bool buffered) {
    TlsPair pair(transport);
    pair.FinishHandshake();
    auto& connection = pair.connection;
    connection.session.greeted = true;
    connection.pending.append("PI", 2U);
    assert(SSL_write(pair.client.get(), "NG\r\n", 4) == 4);
    if (buffered) assert(IdleTransportTestAccess::Read(transport.io, connection));
    auto* input = SSL_get_rbio(pair.server.get());
    const auto queued = BIO_ctrl_pending(input);
    assert((queued == 0U) == buffered);
    // Only a later service can find the deadline expired, not the parse right after the read.
    connection.received_at.reset();
    connection.input_deadline = Clock::now();
    connection.read_ready = !buffered;
    auto ready = pair.owned;
    IdleTransportTestAccess::Serve(transport.io, ready);
    assert(!ready && !connection.session.request_admitted && connection.request_line.empty());
    assert(BIO_ctrl_pending(input) == queued);
    assert(connection.pending.unconsumed_size() == (buffered ? 6U : 2U));
}

void ExpiredFrameRefusesReadableRemainder(Transport& transport) {
    TlsPair pair(transport);
    pair.FinishHandshake();
    auto& connection = pair.connection;
    connection.session.greeted = true;
    connection.request_line = "SET BLOCK 0 0 IN default data = $1\r\n";
    connection.framing_started = true;
    const std::array<std::size_t, 1> limits{3U};
    connection.frames = std::make_unique<ParameterFrameDecoder>(
        ParameterFrameRules{.frame_count = limits.size(), .limits = limits});
    connection.pending.append("$3\r\nab", 6U);
    assert(!connection.frames->Consume(connection.pending, 1024U) && connection.pending.empty());
    connection.input_deadline = Clock::now() - std::chrono::milliseconds(1);
    assert(SSL_write(pair.client.get(), "c\r\n", 3) == 3);
    auto* input = SSL_get_rbio(pair.server.get());
    const auto queued = BIO_ctrl_pending(input);
    assert(queued != 0U);
    connection.read_ready = true;

    auto ready = pair.owned;
    IdleTransportTestAccess::Serve(transport.io, ready);
    assert(ready && connection.phase == Phase::kReply && connection.session.close_after_reply);
    assert(!connection.session.request_admitted);
    assert(BIO_ctrl_pending(input) == queued);
    const std::string expected = "-ERR PROTOCOL reason=parameter_timeout incomplete parameter frame\r\n";
    assert(connection.response == expected);
    IdleTransportTestAccess::Serve(transport.io, ready);
    assert(!ready);
    std::string reply(expected.size(), '\0');
    assert(SSL_read(pair.client.get(), reply.data(), static_cast<int>(reply.size())) == static_cast<int>(reply.size()));
    assert(reply == expected);
}

void ExpiredCreditWaitYieldsToNextRequest(Transport& transport) {
    auto held = IdleTransportTestAccess::HoldInputCredit(transport.io);
    assert(held);
    auto expired = std::make_shared<ServerConnection>();
    auto next = std::make_shared<ServerConnection>();
    for (const auto& connection : {expired, next}) {
        connection->socket = ::socket(AF_INET, SOCK_STREAM, 0);
        assert(connection->socket != kInvalidSocket);
        connection->phase = Phase::kInput;
        connection->session.greeted = true;
        connection->request_line = "SET BLOCK 0 0 IN default bits=$1\r\n";
        connection->payload.plan = CommandEngine::PayloadPlan::kParameters;
        connection->payload.parameter_limits = {1U};
        connection->pending.append("$1\r\nx\r\n", 7U);
        assert(IdleTransportTestAccess::Progress(transport.io, *connection));
        assert(connection->waiting_credit && connection->credit_deadline);
    }
    assert(IdleTransportTestAccess::Pump(transport.io).empty());
    // The only byte is returned after the first wait expires, before the next scan.
    expired->credit_deadline = Clock::now();
    held.reset();
    const auto ready = IdleTransportTestAccess::Pump(transport.io);
    assert(ready.size() == 2U && ready[0] == expired && ready[1] == next);
    assert(next->payload_credit && !next->waiting_credit && next->input_deadline);
    IdleTransportTestAccess::Serve(transport.io, expired);
    assert(expired && expired->session.close_after_reply && expired->phase == Phase::kReply);
    assert(expired->response.starts_with("-ERR BUSY reason=input_budget "));
    assert(!expired->payload_credit && !expired->session.request_admitted && !expired->framing_started);
    assert(expired->pending.unconsumed_size() == 7U);
    for (const auto& connection : ready) CloseSocket(std::exchange(connection->socket, kInvalidSocket));
}

void WriteTimeoutCountsCompletedTlsRecord(Transport& transport) {
    TlsPair pair(transport);
    pair.FinishHandshake();
    auto& connection = pair.connection;
    connection.session.greeted = true;
    connection.phase = Phase::kReply;
    connection.response.assign(65536U, 'w');
    connection.reply_credit = transport.pool->TryAcquire(connection.response.size());
    assert(connection.reply_credit);
    const auto start = Clock::now();
    const auto interval = std::chrono::milliseconds(transport.config.client_io_timeout_ms);
    connection.output_deadline = start + interval / 2;

    // One record fits in the BIO pair, but two records plus their overhead do not.
    assert(IdleTransportTestAccess::Write(transport.io, connection));
    assert(connection.response_offset == 16384U);
    assert(connection.output_deadline && *connection.output_deadline >= start + interval);
    const auto extended = connection.output_deadline;
    assert(IdleTransportTestAccess::Write(transport.io, connection));
    assert(connection.response_offset == 16384U && connection.response_write_size == 16384);
    assert(connection.io_wait == POLLOUT && connection.output_deadline == extended);

    // A retry could now write the next record. Expiry must win over readiness.
    std::string record(16384U, '\0');
    assert(SSL_read(pair.client.get(), record.data(), static_cast<int>(record.size())) == static_cast<int>(record.size()));
    assert(record == std::string(record.size(), 'w'));
    std::string log;
    SetLogSinkForTests([&](const std::string& line) { log += line; });
    connection.output_deadline = Clock::now() - std::chrono::milliseconds(1);
    auto ready = pair.owned;
    IdleTransportTestAccess::Serve(transport.io, ready);
    ResetLogSinkForTests();
    assert(!ready);
    assert(log.find("reply progress deadline exceeded after 16384 of 65536 bytes in the current reply buffer") !=
        std::string::npos);
    assert(connection.response_offset == 16384U);
}
}

int main(int argc, char** argv) {
    slot_socket_test::InitializeSockets();
    Transport transport;
    if (argc == 2) {
        if (std::string_view(argv[1]) == "--read") { PriorThreadErrorDoesNotEndRead(transport, true); return 0; }
        if (std::string_view(argv[1]) == "--read-ssl") { PriorThreadErrorDoesNotEndRead(transport, false); return 0; }
        if (std::string_view(argv[1]) == "--handshake") { PriorThreadErrorDoesNotEndHandshake(transport); return 0; }
        if (std::string_view(argv[1]) == "--write") { PriorThreadErrorDoesNotEndWrite(transport); return 0; }
    }
    PriorThreadErrorDoesNotEndHandshake(transport);
    PriorThreadErrorDoesNotEndRead(transport, true);
    PriorThreadErrorDoesNotEndRead(transport, false);
    PriorThreadErrorDoesNotEndWrite(transport);
    ReadAheadSurvivesReply(transport, false);
    ReadAheadSurvivesReply(transport, true);
    GreetingParsesReadyBytesBeforeExpiry(transport);
    ExpiredLineDoesNotConsumeRemainder(transport, false);
    ExpiredLineDoesNotConsumeRemainder(transport, true);
    ExpiredFrameRefusesReadableRemainder(transport);
    ExpiredCreditWaitYieldsToNextRequest(transport);
    WriteTimeoutCountsCompletedTlsRecord(transport);
    std::puts("TLS transport tests passed for error handling, buffered reads, input credit and I/O deadlines");
}
