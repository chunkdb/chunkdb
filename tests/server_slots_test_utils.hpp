#pragma once

#include <array>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <exception>
#include <utility>
#include <iostream>
#include <memory>
#include <mutex>
#include <source_location>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>
#endif
#ifdef CHUNKDB_WITH_OPENSSL
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#endif
#include "chunkdb/server.hpp"
#include "feed_test_utils.hpp"
#include "feed_phase_watchdog.hpp"
#include "listener_port_test_utils.hpp"
#include "login_helpers.hpp"
#include "server_socket.hpp"
#include "tls_test_utils.hpp"

namespace chunkdb::slot_socket_test {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
#ifdef _WIN32
using Socket = SOCKET;
inline constexpr Socket kInvalid = INVALID_SOCKET;
inline void CloseSocket(Socket socket) { closesocket(socket); }
inline int ClientSocketError() { return WSAGetLastError(); }
inline bool WouldBlock(int error) { return error == WSAEWOULDBLOCK || error == WSAEINTR; }
inline void InitializeSockets() {
    static const int initialized = [] { WSADATA data{}; return WSAStartup(MAKEWORD(2, 2), &data); }();
    assert(initialized == 0);
}
#else
using Socket = int;
inline constexpr Socket kInvalid = -1;
inline void CloseSocket(Socket socket) { close(socket); }
inline int ClientSocketError() { return errno; }
inline bool WouldBlock(int error) { return error == EAGAIN || error == EWOULDBLOCK || error == EINTR; }
inline void InitializeSockets() {}
#endif
inline sockaddr_in Address(std::uint16_t port) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    return address;
}
struct Reply {
    char type = 0;
    std::string value;
    std::vector<Reply> items;
    bool operator==(const Reply&) const = default;
};
inline std::string DescribeReply(const Reply& reply, const Reply* enclosing = nullptr) {
    std::string result;
    const auto append_quoted = [&](std::string_view value) {
        constexpr char hex[] = "0123456789abcdef";
        result += '"';
        for (const char ch : value) {
            const auto byte = static_cast<unsigned char>(ch);
            if (ch == '"' || ch == '\\') result += '\\';
            if (byte >= 0x20U && byte <= 0x7eU) {
                result += ch;
            } else {
                result += "\\x";
                result += hex[byte >> 4U];
                result += hex[byte & 0x0fU];
            }
        }
        result += '"';
    };
    const auto append = [&](const auto& self, const Reply& part) -> void {
        append_quoted(std::string_view(&part.type, 1U));
        result += ' ';
        append_quoted(part.value);
        if (part.items.empty()) return;
        result += " [";
        for (std::size_t i = 0; i < part.items.size(); ++i) {
            if (i != 0U) result += ", ";
            self(self, part.items[i]);
        }
        result += ']';
    };
    append(append, reply);
    if (enclosing != nullptr) {
        result += " in reply ";
        append(append, *enclosing);
    }
    return result;
}

inline void ExpectType(const Reply& reply, char type, const Reply* enclosing = nullptr,
    const std::source_location& where = std::source_location::current()) {
    if (reply.type != type)
        throw std::runtime_error(std::string(where.file_name()) + ":" + std::to_string(where.line()) +
            ": expected a '" + type + "' reply, got " + DescribeReply(reply, enclosing));
}
inline void ExpectSameReply(const Reply& actual, const Reply& expected, const Reply* enclosing = nullptr) {
    if (actual != expected)
        throw std::runtime_error("expected reply " + DescribeReply(expected) + ", got " + DescribeReply(actual, enclosing));
}
inline const Reply& Field(const Reply& map, std::string_view name) {
    ExpectType(map, '%');
    for (std::size_t i = 0; i < map.items.size(); i += 2U)
        if (map.items[i].value == name) return map.items[i + 1U];
    throw std::runtime_error("missing map field: " + std::string(name));
}
inline std::uint64_t Number(const Reply& reply, const Reply* enclosing = nullptr,
    const std::source_location& where = std::source_location::current()) {
    ExpectType(reply, ':', enclosing, where);
    return std::stoull(reply.value);
}
inline bool Boolean(const Reply& reply) {
    ExpectType(reply, '#');
    assert(reply.value == "t" || reply.value == "f");
    return reply.value == "t";
}

// A real nonblocking loopback connection. Readiness waits share one parser
// deadline over the entire reply, including TLS WANT_READ retries.
class Client {
  public:
    // `max_tls_version`: the highest TLS version offered, e.g. TLS1_2_VERSION;
    // 0 offers every version the library supports.
    explicit Client(std::uint16_t port, bool tls = false, [[maybe_unused]] int max_tls_version = 0) {
        InitializeSockets();
        peer_ = "127.0.0.1:" + std::to_string(port);
        socket_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (socket_ == kInvalid) Fail("socket failed");
        auto address = Address(port);
        if (connect(socket_, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
            socket_error_ = ClientSocketError();
            CloseSocket(socket_); socket_ = kInvalid;
            Fail("connect failed");
        }
        sockaddr_in local{};
#ifdef _WIN32
        int local_length = sizeof(local);
#else
        socklen_t local_length = sizeof(local);
#endif
        if (getsockname(socket_, reinterpret_cast<sockaddr*>(&local), &local_length) == 0) {
            local_port_ = ntohs(local.sin_port);
            endpoint_ = "127.0.0.1:" + std::to_string(local_port_);
        }
        try {
            std::string error;
            if (!server_detail::SetSocketNonBlocking(socket_, true, &error)) Fail(error);
#ifndef _WIN32
#ifdef SO_NOSIGPIPE
            const int no_sigpipe = 1;
            setsockopt(socket_, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe, sizeof(no_sigpipe));
#endif
#endif
#ifdef CHUNKDB_WITH_OPENSSL
            if (tls) {
                context_ = SSL_CTX_new(TLS_client_method()); assert(context_);
                SSL_CTX_set_verify(context_, SSL_VERIFY_NONE, nullptr);
                if (max_tls_version != 0) assert(SSL_CTX_set_max_proto_version(context_, max_tls_version) == 1);
                ssl_ = SSL_new(context_); assert(ssl_);
                assert(SSL_set_fd(ssl_, static_cast<int>(socket_)) == 1);
                const auto deadline = Clock::now() + 10s;
                while (true) {
                    ERR_clear_error(); errno = 0;
                    const int result = SSL_connect(ssl_);
                    if (result == 1) break;
                    if (!RetryTls(result, deadline)) Fail("TLS handshake failed");
                }
            }
#else
            if (tls) Fail("TLS test requested without TLS");
#endif
        } catch (const std::exception&) { Close(); throw; }
    }
    ~Client() { Close(); }
    void Close() noexcept {
        test::FeedPhaseWatchdog::Phase("client: close");
#ifdef CHUNKDB_WITH_OPENSSL
        if (ssl_) { SSL_free(ssl_); ssl_ = nullptr; }
        if (context_) { SSL_CTX_free(context_); context_ = nullptr; }
#endif
        if (socket_ != kInvalid) { CloseSocket(socket_); socket_ = kInvalid; }
    }
#ifdef CHUNKDB_WITH_OPENSSL
    [[nodiscard]] int TlsVersion() const { return SSL_version(ssl_); }
    // What this side of the TLS connection gives a login to bind to
    // (RFC 9266, RFC 5929); empty when `type` is not defined for it.
    [[nodiscard]] std::vector<std::uint8_t> ChannelBinding(std::string_view type) const {
        if (type == scram::kTlsExporter) {
            constexpr std::string_view kLabel = "EXPORTER-Channel-Binding";
            std::vector<std::uint8_t> exporter(32);
            const unsigned char no_context = 0;
            if (SSL_version(ssl_) != TLS1_3_VERSION ||
                SSL_export_keying_material(ssl_, exporter.data(), exporter.size(), kLabel.data(), kLabel.size(),
                                           &no_context, 0, 1) != 1) return {};
            return exporter;
        }
        assert(type == scram::kTlsServerEndPoint);
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
        auto* certificate = SSL_get1_peer_certificate(ssl_);
#else
        auto* certificate = SSL_get_peer_certificate(ssl_);
#endif
        assert(certificate != nullptr);
        std::vector<std::uint8_t> hash;
        int digest_nid = NID_undef;
        if (X509_get_signature_info(certificate, &digest_nid, nullptr, nullptr, nullptr) == 1 && digest_nid != NID_undef) {
            if (digest_nid == NID_md5 || digest_nid == NID_sha1) digest_nid = NID_sha256;
            unsigned int size = 0;
            hash.resize(EVP_MAX_MD_SIZE);
            assert(X509_digest(certificate, EVP_get_digestbynid(digest_nid), hash.data(), &size) == 1);
            hash.resize(size);
        }
        X509_free(certificate);
        return hash;
    }
    // Send the TLS closure alert while leaving the TCP connection open.
    void CloseTlsWrite() {
        assert(ssl_);
        const auto deadline = Clock::now() + 10s;
        for (;;) {
            ERR_clear_error(); errno = 0;
            const int result = SSL_shutdown(ssl_);
            if (result >= 0) return;
            if (!RetryTls(result, deadline))
                throw std::runtime_error("TLS close notification failed");
        }
    }
#endif
    [[nodiscard]] std::uint16_t LocalPort() const { return local_port_; }
    void SetReceiveBuffer(int bytes) {
#ifdef _WIN32
        assert(setsockopt(socket_, SOL_SOCKET, SO_RCVBUF, reinterpret_cast<const char*>(&bytes), sizeof(bytes)) == 0);
#else
        assert(setsockopt(socket_, SOL_SOCKET, SO_RCVBUF, &bytes, sizeof(bytes)) == 0);
#endif
    }
    void CloseWrite() {
#ifdef _WIN32
        assert(shutdown(socket_, SD_SEND) == 0);
#else
        assert(shutdown(socket_, SHUT_WR) == 0);
#endif
    }
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;
    void Send(std::string_view bytes) {
        const auto deadline = Clock::now() + 10s;
        std::size_t offset = 0;
        while (offset < bytes.size()) {
            int count = 0;
#ifdef CHUNKDB_WITH_OPENSSL
            if (ssl_) {
                ERR_clear_error(); errno = 0;
                count = SSL_write(ssl_, bytes.data() + offset, static_cast<int>(bytes.size() - offset));
                if (count <= 0 && RetryTls(count, deadline)) continue;
            } else
#endif
            {
#ifdef MSG_NOSIGNAL
                constexpr int flags = MSG_NOSIGNAL;
#else
                constexpr int flags = 0;
#endif
                count = static_cast<int>(send(socket_, bytes.data() + offset,
                    static_cast<int>(bytes.size() - offset), flags));
                socket_error_ = count < 0 ? ClientSocketError() : 0;
                if (count < 0 && WouldBlock(socket_error_) && Wait(deadline, false, true)) continue;
            }
            if (count <= 0) Fail("socket write failed");
            offset += static_cast<std::size_t>(count);
        }
    }
    void Line(std::string_view line) { test::FeedPhaseWatchdog::Command("client: send", line); last_request_ = std::string(line.substr(0U, 80U)); Send(std::string(line) + "\r\n"); }
    Reply Read(std::chrono::milliseconds timeout = 10s) { test::FeedPhaseWatchdog::Command("client: read reply after", last_request_); return ReadAt(Clock::now() + timeout); }
    std::pair<Reply, std::string> ReadFrame() {
        test::FeedPhaseWatchdog::Command("client: read frame after", last_request_);
        std::string frame;
        auto reply = ReadAt(Clock::now() + 10s, &frame);
        return {std::move(reply), std::move(frame)};
    }
    Reply Command(std::string_view line) { Line(line); return Read(); }
    void Ok(std::string_view line) {
        const auto reply = Command(line);
        if (reply.type != '+' || reply.value != "OK")
            throw std::runtime_error("expected OK for " + std::string(line) + ", got " + DescribeReply(reply));
    }
    bool Ready(std::chrono::milliseconds timeout) {
        if (!pending_.empty()) return true;
        return Fetch(Clock::now() + timeout);
    }
    void Hello() {
        const auto reply = Command("HELLO 3");
        ExpectType(reply, '%');
        assert(reply.items.size() >= 16U && reply.items.size() % 2U == 0U);
        const auto& protocol = Field(reply, "protocol");
        ExpectType(protocol, ':', &reply);
        assert(protocol.value == "3");
    }
    // HELLO 3 USER and AUTH, bound to `binding_data` when `binding_type` names
    // a type: the reply that ends the login, the HELLO map or the error.
    Reply LoginReply(std::string_view user, std::string_view password, std::string_view binding_type = {},
                     std::span<const std::uint8_t> binding_data = {}) {
        const auto login = scram::StartClientLogin(user, scram::NewNonce(), binding_type);
        last_request_ = "HELLO USER " + std::string(user);
        Send(test::HelloUserBytes(login, user));
        const auto first = Read();
        if (first.type != '+') return first;
        const auto auth = test::AuthBytes(login, password, "+" + first.value, binding_data);
        last_request_ = "AUTH";
        Send(auth.bytes);
        auto reply = Read();
        if (reply.type == '%') assert(Field(reply, "server_signature").value == auth.server_signature);
        return reply;
    }
    void Login(std::string_view user = "admin", std::string_view password = "secret") {
        test::FeedPhaseWatchdog::Phase("client: HELLO USER");
        const auto login = scram::StartClientLogin(user, scram::NewNonce());
        last_request_ = "HELLO USER " + std::string(user);
        Send(test::HelloUserBytes(login, user));
        const auto first = Read();
        ExpectType(first, '+');
        test::FeedPhaseWatchdog::Phase("client: derive AUTH response");
        const auto auth = test::AuthBytes(login, password, "+" + first.value);
        test::FeedPhaseWatchdog::Phase("client: AUTH");
        last_request_ = "AUTH";
        Send(auth.bytes);
        const auto hello = Read();
        assert(Field(hello, "server_signature").value == auth.server_signature);
    }
  private:
    bool Wait(Clock::time_point deadline, bool read, bool write) {
        wait_expired_ = false;
        const auto now = Clock::now();
        if (now >= deadline) { wait_expired_ = true; return false; }
        const auto result = server_detail::WaitForSocketReady(socket_, read, write,
            std::chrono::ceil<std::chrono::milliseconds>(deadline - now), &socket_error_);
        if (result == server_detail::SocketWaitResult::kError) Fail("socket readiness failed");
        wait_expired_ = result == server_detail::SocketWaitResult::kTimeout || Clock::now() >= deadline;
        return !wait_expired_;
    }
#ifdef CHUNKDB_WITH_OPENSSL
    bool RetryTls(int result, Clock::time_point deadline) {
        socket_error_ = ClientSocketError();
        const int error = SSL_get_error(ssl_, result);
        tls_error_ = error;
        if (error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE)
            return Wait(deadline, error == SSL_ERROR_WANT_READ, error == SSL_ERROR_WANT_WRITE);
        return error == SSL_ERROR_SYSCALL && WouldBlock(socket_error_) &&
            Wait(deadline, SSL_want_write(ssl_) == 0, SSL_want_write(ssl_) != 0);
    }
    SSL_CTX* context_ = nullptr;
    SSL* ssl_ = nullptr;
#endif
    [[noreturn]] void Fail(std::string_view message) const {
        std::string detail(message);
        detail += " [client=" + endpoint_ + " peer=" + peer_ + " request=" + last_request_;
#ifdef CHUNKDB_WITH_OPENSSL
        if (ssl_) detail += " tls_error=" + std::to_string(tls_error_);
#endif
        detail += " errno=" + std::to_string(socket_error_) + "]";
        throw std::runtime_error(detail);
    }
    std::string endpoint_ = "unbound", peer_ = "unknown", last_request_ = "connect";
    std::uint16_t local_port_ = 0U;
    int socket_error_ = 0;
    bool wait_expired_ = false;
#ifdef CHUNKDB_WITH_OPENSSL
    int tls_error_ = 0;
#endif
    Socket socket_ = kInvalid;
    std::string pending_;
    bool Fetch(Clock::time_point deadline) {
        wait_expired_ = false;
        do {
            char bytes[4096];
            int count = 0;
            bool retry = false;
#ifdef CHUNKDB_WITH_OPENSSL
            if (ssl_) {
                ERR_clear_error(); errno = 0;
                count = SSL_read(ssl_, bytes, sizeof(bytes));
                retry = count <= 0 && RetryTls(count, deadline);
                if (wait_expired_) return false;
            } else
#endif
            {
                count = static_cast<int>(recv(socket_, bytes, sizeof(bytes), 0));
                socket_error_ = count < 0 ? ClientSocketError() : 0;
                if (count < 0 && WouldBlock(socket_error_)) {
                    if (!Wait(deadline, true, false)) return false;
                    retry = true;
                }
            }
            if (count > 0) { pending_.append(bytes, static_cast<std::size_t>(count)); return true; }
            if (!retry) Fail("socket closed while reading");
        } while (Clock::now() < deadline);
        return false;
    }
    std::string Take(std::size_t size, Clock::time_point deadline, std::string* frame) {
        while (pending_.size() < size)
            if (!Fetch(deadline)) Fail("reply timed out");
        auto result = pending_.substr(0, size);
        if (frame) frame->append(result);
        pending_.erase(0, size);
        return result;
    }
    std::string ReadLine(Clock::time_point deadline, std::string* frame) {
        for (;;) {
            const auto end = pending_.find("\r\n");
            if (end != std::string::npos) return Take(end + 2U, deadline, frame).substr(0, end);
            if (!Fetch(deadline)) Fail("reply line timed out");
        }
    }
    Reply ReadAt(Clock::time_point deadline, std::string* frame = nullptr) {
        const auto line = ReadLine(deadline, frame);
        if (line.empty()) throw std::runtime_error("empty reply line");
        Reply reply{line[0], line.substr(1), {}};
        if (reply.type == '$') {
            const auto size = static_cast<std::size_t>(std::stoull(reply.value));
            reply.value = Take(size, deadline, frame);
            assert(Take(2, deadline, frame) == "\r\n");
        } else if (reply.type == '*' || reply.type == '%' || reply.type == '>') {
            auto size = static_cast<std::size_t>(std::stoull(reply.value));
            if (reply.type == '%') size *= 2U;
            for (std::size_t i = 0; i < size; ++i) reply.items.push_back(ReadAt(deadline, frame));
        }
        return reply;
    }
};

inline thread_local std::exception_ptr background_server_error;
inline void RethrowBackgroundServerError() {
    if (auto error = std::exchange(background_server_error, {})) std::rethrow_exception(error);
}
class Harness {
  public:
    test::ScopedTempDir directory{"chunkdb-slots-socket"};
    std::shared_ptr<TableCatalog> catalog;
    std::uint16_t port = 0; // The port the server picked; set once it listens.
    bool tls;
    bool auth;
    Harness(bool use_tls, bool use_auth = false, std::size_t max_bytes = kDefaultSlotMaxBytes,
            std::chrono::milliseconds sync = 100ms, std::size_t feed_bytes = kDefaultFeedBufferBytes, std::filesystem::path backup_dir = {}, std::chrono::milliseconds progress = 60000ms,
            std::chrono::milliseconds io_timeout = 0ms, std::shared_ptr<AuditLog> audit = {}, std::size_t max_watches = 64U,
            std::size_t workers = 4U)
        : tls(use_tls), auth(use_auth) {
        test::FeedPhaseWatchdog::Phase("harness: constructor");
        auto& config = catalog_config_;
        config = feed_test::Config(std::filesystem::canonical(directory.path()));
        config.slot_max_bytes = max_bytes;
        config.feed_buffer_bytes = feed_bytes;
        config.slot_sync_interval = sync;
        config.default_options.wal_group_commit_updates = 1000;
        // Disk and expiry ticks probe the table mutex during transaction
        // snapshot capture. Keep those periodic checks outside these fixtures.
        config.disk_check_interval = 1h;
        config.expiry_interval = 0ms;
        catalog = std::make_shared<TableCatalog>(config);
        (void)feed_test::CreateDefault(*catalog);
        auto& engine_config = engine_config_;
        engine_config.require_auth = auth;
        // The protocol fixtures bound individual socket and hook waits separately.
        engine_config.txn_max_duration = txn_test::kTxnDuration;
        engine_config.backup_dir = std::move(backup_dir);
        engine_config.audit = std::move(audit);
        if (auth) engine_config.users = test::MakeUsers(directory.path(), "admin", "secret");
        engine_ = std::make_shared<CommandEngine>(engine_config, catalog);
        ServerConfig server_config;
        server_config.port = 0;
        server_config.worker_threads = workers;
        server_config.max_watches = max_watches;
        // Software SCRAM in Debug/sanitizer builds needs a bounded functional
        // login budget; these fixtures do not test handshake deadlines.
        if (auth) server_config.client_io_timeout_ms = 30000;
        server_config.feed_buffer_bytes = feed_bytes;
        // Data/terminal fixtures isolate their push sequence from periodic progress.
        // Dedicated progress fixtures use a short interval and read every frame.
        server_config.feed_progress_ms = static_cast<std::size_t>(progress.count());
        if (io_timeout.count() != 0) server_config.client_io_timeout_ms = static_cast<std::size_t>(io_timeout.count());
        server_config.tls_enabled = tls;
#ifdef CHUNKDB_WITH_OPENSSL
        if (tls) {
            const auto cert = directory.path() / "test-cert.pem";
            const auto key = directory.path() / "test-key.pem";
            test::WriteTestTlsFiles(cert, key);
            server_config.tls_cert_path = cert.string(); server_config.tls_key_path = key.string();
        }
#endif
        server_config_ = server_config;
        server_ = std::make_unique<ChunkServer>(server_config, engine_);
        Start();
    }
    // Another process may have bound the old port since Stop; no caller needs
    // the same port, so the server restarts on one the system picks again.
    void Restart(bool reopen_writer = false) {
        test::FeedPhaseWatchdog::Phase("harness: restart Stop"); server_->Stop();
        test::FeedPhaseWatchdog::Phase("harness: restart join"); thread_.join();
        { std::lock_guard lock(error_mutex_); if (error_) std::rethrow_exception(error_); }
        if (reopen_writer) {
            server_.reset();
            engine_.reset();
            catalog.reset();
            catalog = std::make_shared<TableCatalog>(catalog_config_);
            engine_ = std::make_shared<CommandEngine>(engine_config_, catalog);
        }
        server_ = std::make_unique<ChunkServer>(server_config_, engine_);
        Start();
    }
    ~Harness() {
        test::FeedPhaseWatchdog::Phase("harness: destructor Stop"); server_->Stop();
        test::FeedPhaseWatchdog::Phase("harness: destructor join"); thread_.join();
        if (error_) background_server_error = error_;
        test::FeedPhaseWatchdog::Phase("harness: reset server"); server_.reset();
        test::FeedPhaseWatchdog::Phase("harness: reset engine"); engine_.reset();
        test::FeedPhaseWatchdog::Phase("harness: reset catalog"); catalog.reset();
    }
    ChunkServer& server() { return *server_; }
    CommandEngine& engine() { return *engine_; }
    std::unique_ptr<Client> Connect() {
        auto client = std::make_unique<Client>(port, tls);
        if (auth) client->Login(); else client->Hello();
        return client;
    }
  private:
    void Start() {
        test::FeedPhaseWatchdog::Phase("harness: start and await listener");
        thread_ = std::thread([this] {
            try { server_->Run(); }
            catch (const std::exception&) { std::lock_guard lock(error_mutex_); error_ = std::current_exception(); }
        });
        try {
            // Run reports its own listener, so the probe never reaches another
            // socket on this port; a failed Run ends the wait at once.
            if (!server_->WaitListeningForTests(10s)) throw std::runtime_error("server did not start listening in time");
            port = server_->port();
            const auto probe = std::make_unique<Client>(port, tls);
            // TCP can connect while Run is still constructing its feed I/O.
            // A completed handshake proves workers are ready before installing
            // observers. Protocol/auth failures are not connection retries.
            if (auth) probe->Login(); else probe->Hello();
        } catch (const std::exception&) {
            test::FeedPhaseWatchdog::Phase("harness: failed startup Stop"); server_->Stop();
            test::FeedPhaseWatchdog::Phase("harness: failed startup join"); thread_.join();
            // Report the server's own error, such as a port already in use.
            { std::lock_guard lock(error_mutex_); if (auto error = std::exchange(error_, {})) std::rethrow_exception(error); }
            throw;
        }
    }
    CatalogConfig catalog_config_{};
    EngineConfig engine_config_{};
    std::shared_ptr<CommandEngine> engine_;
    ServerConfig server_config_;
    std::unique_ptr<ChunkServer> server_;
    std::thread thread_;
    std::mutex error_mutex_;
    std::exception_ptr error_;
};
inline std::pair<std::string, std::uint64_t> Start(const Reply& reply) {
    ExpectType(reply, '%');
    const auto& epoch = Field(reply, "epoch");
    ExpectType(epoch, '$', &reply);
    assert(epoch.value.size() == 32U);
    return {epoch.value, Number(Field(reply, "revision"), &reply)};
}

inline void CheckTag(const Reply& reply, std::optional<std::string_view> tag) {
    ExpectType(reply.items[7], tag ? '$' : '_', &reply);
    ExpectType(reply.items[8], '_', &reply);
    if (tag) assert(reply.items[7].value == *tag);
}

inline std::uint64_t Change(const Reply& reply, std::size_t blocks = 1U,
    std::optional<std::string_view> tag = std::nullopt) {
    ExpectType(reply, '>');
    if (reply.items.size() != 10U || reply.items[0].value != "change")
        throw std::runtime_error("expected change, got " + DescribeReply(reply));
    ExpectType(reply.items[6], '*', &reply);
    assert(reply.items[6].items.size() == blocks);
    CheckTag(reply, tag);
    ExpectType(reply.items[9], '*', &reply);
    assert(reply.items[9].items.empty());
    return Number(reply.items[2], &reply);
}
inline Reply ChangeFrom(Client& client, Reply reply, const Reply* expected = nullptr,
    std::optional<std::string_view> tag = std::nullopt) {
    std::optional<std::uint64_t> schema_version;
    if (reply.type == '>' && !reply.items.empty() && reply.items[0].value == "schema") {
        assert(reply.items.size() == 2U);
        const auto& metadata = reply.items[1];
        ExpectType(metadata, '%', &reply);
        assert(Field(metadata, "epoch").value.size() == 32U);
        const auto& columns = Field(metadata, "columns");
        ExpectType(columns, '*', &reply);
        assert(!columns.items.empty());
        assert(Number(Field(metadata, "dims"), &reply) == 2U && Field(metadata, "chunk_columns").items.empty());
        schema_version = Number(Field(metadata, "schema_version"), &reply);
        reply = client.Read();
    }
    if (expected != nullptr) ExpectSameReply(reply, *expected);
    if (schema_version) {
        ExpectType(reply, '>');
        assert(reply.items.size() == 10U && Number(reply.items[5], &reply) == *schema_version);
    }
    (void)Change(reply, reply.items.size() == 10U ? reply.items[6].items.size() : 0U, tag);
    return reply;
}
inline Reply NextChange(Client& client, std::optional<std::string_view> tag = std::nullopt) {
    return ChangeFrom(client, client.Read(), nullptr, tag);
}
inline Reply NextMessageChange(Client& client) {
    auto reply = client.Read();
    if (reply.type == '>' && !reply.items.empty() && reply.items[0].value == "schema") reply = client.Read();
    ExpectType(reply, '>');
    if (reply.items.size() != 11U || reply.items[0].value != "change")
        throw std::runtime_error("expected a change carrying a message, got " + DescribeReply(reply));
    const auto& messages = reply.items[10];
    ExpectType(messages, '*', &reply);
    assert(messages.items.size() == 1U);
    ExpectType(messages.items[0], '*', &reply);
    assert(messages.items[0].items.size() == 2U);
    return reply;
}
// A watch that idles for its progress interval receives a progress push, so a
// fixture with a short interval can read progress before a change on a slow host.
inline Reply NextChangeAfterProgress(Client& client) {
    auto reply = client.Read();
    while (reply.type == '>' && reply.items.size() == 3U && reply.items[0].value == "progress") reply = client.Read();
    return ChangeFrom(client, std::move(reply));
}
inline void Error(const Reply& reply, std::string_view code,
    const std::source_location& where = std::source_location::current()) {
    ExpectType(reply, '-', nullptr, where);
    if (!reply.value.starts_with("ERR " + std::string(code)))
        throw std::runtime_error("expected " + std::string(code) + ", got " + DescribeReply(reply));
}
inline void Closed(Client& client) {
    try { (void)client.Read(1s); }
    catch (const std::runtime_error& error) {
        assert(std::string_view(error.what()).starts_with("socket closed while reading [client="));
        return;
    }
    throw std::runtime_error("terminal watch error left the connection usable");
}
inline void Unwatch(Client& client) {
    client.Line("UNWATCH");
    for (;;) {
        const auto reply = client.Read();
        if (reply.type == '+') { assert(reply.value == "OK"); return; }
        ExpectType(reply, '>');
    }
}
inline const Reply& Slot(const Reply& slots, std::string_view table, std::string_view name) {
    ExpectType(slots, '*');
    for (const auto& slot : slots.items) {
        ExpectType(slot, '%', &slots);
        if (Field(slot, "table").value == table && Field(slot, "name").value == name) return slot;
    }
    throw std::runtime_error("slot not shown");
}
inline void WaitAck(Client& observer, std::string_view table, std::string_view slot, std::uint64_t revision,
    std::chrono::milliseconds timeout = 10s) {
    const auto deadline = Clock::now() + timeout;
    do {
        const auto listed = observer.Command("SHOW SLOTS ON " + std::string(table));
        if (Number(Field(Slot(listed, table, slot), "acked")) == revision) return;
    } while (Clock::now() < deadline);
    throw std::runtime_error("ACK was not persisted without further traffic on watch");
}
} // namespace chunkdb::slot_socket_test
