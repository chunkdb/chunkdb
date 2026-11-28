#include "server_feed.hpp"
#include "server_idle.hpp"
#include "server_slots_test_utils.hpp"
#include "server_tls.hpp"

#include <openssl/bio.h>
#include <openssl/err.h>

#include <cassert>
#include <cerrno>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>

namespace chunkdb {
struct IdleTransportTestAccess {
    static void SetLoginLinePool(IdleIo& io, const std::shared_ptr<server_detail::ConnectionByteBudget>& pool) {
        io.login_line_credit_ = pool;
    }
    static bool Progress(IdleIo& io, ServerConnection& connection) { return io.Progress(connection); }
    static bool Read(IdleIo& io, ServerConnection& connection) { return io.Read(connection); }
    static bool WriteBuffer(IdleIo& io, ServerConnection& connection) { return io.WriteBuffer(connection); }
};
}

namespace {
using namespace chunkdb;
using namespace chunkdb::server_detail;
using chunkdb::test::tls_detail::Owned;
using Phase = ServerConnection::Phase;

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

    Transport() { IdleTransportTestAccess::SetLoginLinePool(io, pool); }
};

// A bounded BIO pair drives real TLS operations one readiness step at a time.
// An empty input or full output deterministically forces OpenSSL to return WANT.
struct TlsPair {
    explicit TlsPair(Transport& owner) : transport(owner) {
        assert(client_context);
        assert(SSL_CTX_set_max_proto_version(client_context.get(), TLS1_2_VERSION) == 1);
        client.reset(SSL_new(client_context.get()));
        assert(server && client);
        BIO* server_bio = nullptr;
        BIO* client_bio = nullptr;
        assert(BIO_new_bio_pair(&server_bio, 32768U, &client_bio, 32768U) == 1);
        SSL_set_bio(server.get(), server_bio, server_bio);
        SSL_set_bio(client.get(), client_bio, client_bio);
        connection.tls = server.get();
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
    ServerConnection connection;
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
    std::puts("TLS error queue passed: handshake, two reads and a write on the server transport");
}
