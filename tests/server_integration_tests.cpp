#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include <version>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/chunk_vars.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/lifecycle_log.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/server.hpp"
#include "chunkdb/table_catalog.hpp"
#include "catalog_test_utils.hpp"
#include "login_helpers.hpp"
#include "feed_phase_watchdog.hpp"
#include "listener_port_test_utils.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "../src/audit_log.hpp"
#include "../src/change_feed.hpp"
#include "../src/proxy_protocol.hpp"
#include "../src/server_feed.hpp"
#include "../src/server_request_timing.hpp"
#include "../src/slot_watch.hpp"
#include "../src/server_socket.hpp"
#include "../src/server_idle.hpp"
#include "../src/server_tls.hpp"
#include "../src/statement_control.hpp"
#include "../src/table_indexes.hpp"
#include "../src/replication_group.hpp"
#include "../src/user_registry.hpp"
#include "../src/sectioned_chunk_form.hpp"

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#if defined(__linux__)
#include <linux/sockios.h>
#include <netinet/tcp.h>
#include <sys/ioctl.h>
#endif
#endif

#ifdef CHUNKDB_WITH_OPENSSL
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include "tls_test_utils.hpp"
#endif

namespace chunkdb {
struct IdleTransportTestAccess {
    static auto Deadline(const ServerConnection& connection) {
        return IdleIo::NextDeadline(connection, false);
    }
    static void FinishReply(ChunkServer& server, ServerConnection& connection, std::chrono::steady_clock::time_point now) {
        IdleIo io(server);
        connection.phase = ServerConnection::Phase::kReply;
        connection.output_deadline = now + std::chrono::seconds(1);
        assert(io.Write(connection, false, now));
    }
};
void SetServerSocketConfigFailpointForTests(
    std::size_t send_failures,
    std::size_t nonblocking_failures) noexcept;
void ResetServerTimeoutConfigCountersForTests() noexcept;
std::uint64_t ServerRecvTimeoutConfigCallsForTests() noexcept;
std::shared_ptr<ServerByteBudget> FeedDeliveryTestAccess::BlockSyntaxBudget(ChunkServer& server) {
    if (const auto io = server.IdleIoHandle()) return io->block_syntax_budget_;
    return {};
}
std::shared_ptr<ConnectionRecord> FeedDeliveryTestAccess::Record(ChunkServer& server, std::uint64_t id) {
    return TransportConnection(server, id)->record;
}
std::shared_ptr<ServerConnection> FeedDeliveryTestAccess::TransportConnection(ChunkServer& server, std::uint64_t id) {
    std::lock_guard lock(server.connections_mutex_);
    const auto connection = server.connections_.at(id).lock();
    assert(connection);
    return connection;
}
std::size_t FeedDeliveryTestAccess::FillActiveClientSendQueue(ChunkServer& server, int bytes) {
    std::lock_guard lock(server.active_clients_mutex_);
    assert(server.active_clients_.size() == 1U);
    const auto socket = static_cast<
#ifdef _WIN32
        SOCKET
#else
        int
#endif
    >(server.active_clients_.front());
    assert(setsockopt(socket, SOL_SOCKET, SO_SNDBUF, reinterpret_cast<const char*>(&bytes), sizeof(bytes)) == 0);
    int actual = 0;
#ifdef _WIN32
    int length = sizeof(actual);
#else
    socklen_t length = sizeof(actual);
#endif
    assert(getsockopt(socket, SOL_SOCKET, SO_SNDBUF, reinterpret_cast<char*>(&actual), &length) == 0);
    assert(actual > 0);
#ifndef _WIN32
    const int original_flags = fcntl(socket, F_GETFL, 0);
    if (original_flags < 0) throw std::runtime_error("reading the filler socket flags failed: " + server_detail::SocketErrorText());
#endif
    std::string error;
    if (!server_detail::SetSocketNonBlocking(socket, true, &error))
        throw std::runtime_error("configuring the filler socket failed: " + error);

    // Use bounded stream writes on a nonblocking descriptor. A single huge
    // send can hit a kernel resource limit before the send queue is full.
    std::array<char, 4096U> filler{};
    filler.fill('x');
    const auto offered = std::min(filler.size(), static_cast<std::size_t>(actual));
    constexpr std::size_t kMaxFillBytes = 64U * 1024U * 1024U;
    std::size_t filled = 0U;
    bool blocked = false;
    std::optional<int> send_error;
    while (filled < kMaxFillBytes) {
        const auto count = std::min(offered, kMaxFillBytes - filled);
        const auto sent = send(socket, filler.data(), static_cast<int>(count), 0);
        if (sent > 0) { filled += static_cast<std::size_t>(sent); continue; }
        if (sent == 0) break;
        const auto code = server_detail::CurrentSocketErrorCode();
        if (server_detail::IsSocketInterruptedError(code)) continue;
#ifdef _WIN32
        blocked = code == WSAEWOULDBLOCK;
#else
        blocked = code == EAGAIN || code == EWOULDBLOCK;
#endif
        if (!blocked) send_error = code;
        break;
    }
#ifndef _WIN32
    // The retained POSIX worker must still exercise its ordinary send on
    // a blocking descriptor when the hook returns.
    if ((original_flags & O_NONBLOCK) == 0 && !server_detail::SetSocketNonBlocking(socket, false, &error))
        throw std::runtime_error("restoring the filler socket mode failed: " + error);
#endif
    if (!blocked || filled == 0U) {
        std::string failure = "send queue prefill did not establish backpressure after " + std::to_string(filled) + " bytes";
        if (send_error) failure += ", " + server_detail::FormatSocketError(*send_error);
        std::cerr << failure << '\n';
        throw std::runtime_error(failure);
    }
    std::cout << "steady reader: send_buffer=" << actual << " prefilled=" << filled << '\n' << std::flush;
    return filled;
}
}

namespace {

using Clock = std::chrono::steady_clock;

#ifdef _WIN32
using SocketHandle = SOCKET;
using SocketLen = int;
constexpr SocketHandle kInvalidSocket = INVALID_SOCKET;
#else
using SocketHandle = int;
using SocketLen = socklen_t;
constexpr SocketHandle kInvalidSocket = -1;
#endif

void CloseSocket(SocketHandle s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

bool IsWouldBlockError(int code = chunkdb::server_detail::CurrentSocketErrorCode()) {
#ifdef _WIN32
    return code == WSAEWOULDBLOCK || code == WSAETIMEDOUT;
#else
    return code == EAGAIN || code == EWOULDBLOCK;
#endif
}

// Whether the last socket error says the peer closed or reset the connection.
bool IsPeerClosedError() {
#ifdef _WIN32
    const int code = WSAGetLastError();
    return code == WSAECONNRESET || code == WSAECONNABORTED || code == WSAESHUTDOWN;
#else
    return errno == EPIPE || errno == ECONNRESET;
#endif
}

void ConfigureSocketNoSigPipe(SocketHandle socket) {
#if defined(__APPLE__)
    const int enabled = 1;
    (void)setsockopt(socket, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
#else
    (void)socket;
#endif
}

class ScopedServerSocketFailpoint {
  public:
    ScopedServerSocketFailpoint(std::size_t send_failures, std::size_t nonblocking_failures) {
        chunkdb::SetServerSocketConfigFailpointForTests(send_failures, nonblocking_failures);
    }

    ~ScopedServerSocketFailpoint() {
        chunkdb::SetServerSocketConfigFailpointForTests(0, 0);
    }
};

std::filesystem::path TempDataDir(const std::string& suffix) {
    const auto base = std::filesystem::temp_directory_path();
    const auto wall_tick = static_cast<long long>(
        std::filesystem::file_time_type::clock::now().time_since_epoch().count());
    const auto mono_tick = static_cast<unsigned long long>(
        std::chrono::steady_clock::now().time_since_epoch().count());
    const auto tid = static_cast<unsigned long long>(
        std::hash<std::thread::id>{}(std::this_thread::get_id()));
    return base / (
        "chunkdb-server-it-" + suffix + "-" + std::to_string(wall_tick) + "-" +
        std::to_string(mono_tick) + "-" + std::to_string(tid));
}

void RemoveAllWithRetry(const std::filesystem::path& dir) {
    for (int attempt = 0; attempt < 25; ++attempt) {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
        if (!std::filesystem::exists(dir)) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
}

#ifdef _WIN32
class WinsockRuntime {
  public:
    WinsockRuntime() {
        WSADATA wsa_data{};
        const int rc = WSAStartup(MAKEWORD(2, 2), &wsa_data);
        if (rc != 0) {
            throw std::runtime_error("WSAStartup failed: " + std::to_string(rc));
        }
    }

    ~WinsockRuntime() { WSACleanup(); }

    WinsockRuntime(const WinsockRuntime&) = delete;
    WinsockRuntime& operator=(const WinsockRuntime&) = delete;
};

WinsockRuntime& EnsureWinsockRuntime() {
    static WinsockRuntime runtime;
    return runtime;
}
#endif

// A loopback port held by a listening socket for the lifetime of the object,
// so a server configured for it deterministically fails to listen. Unlike an
// unresolvable host name this does not depend on DNS: resolvers with a
// `localhost` search domain turn any name into 127.0.0.1. Port 0 holds a port
// the kernel picks.
class OccupiedPort {
  public:
    OccupiedPort() {
#ifdef _WIN32
        (void)EnsureWinsockRuntime();
#endif
        socket_ = chunkdb::server_detail::CreateListenSocket("127.0.0.1", 0);
        try {
            port_ = chunkdb::server_detail::ListenSocketPort(socket_);
        } catch (const std::exception&) {
            CloseSocket(socket_);
            throw;
        }
    }

    ~OccupiedPort() { CloseSocket(socket_); }

    OccupiedPort(const OccupiedPort&) = delete;
    OccupiedPort& operator=(const OccupiedPort&) = delete;

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] SocketHandle listening_socket() const noexcept { return socket_; }

    // A connection waits to be accepted, as a startup probe would leave one.
    [[nodiscard]] bool HasPendingConnection() const {
        fd_set ready;
        FD_ZERO(&ready);
        FD_SET(socket_, &ready);
        timeval none{0, 0};
#ifdef _WIN32
        return select(0, &ready, nullptr, nullptr, &none) == 1;
#else
        return select(socket_ + 1, &ready, nullptr, nullptr, &none) == 1;
#endif
    }

  private:
    SocketHandle socket_ = kInvalidSocket;
    std::uint16_t port_ = 0;
};

// The first administrator ServerHarness creates when logins need users.
constexpr const char* kAdminUser = "admin";
constexpr const char* kAdminPassword = "secret";

// Read the HELLO 3 map, consuming nested values in addition to the scalar
// fields these tests use.
template <typename Client>
std::unordered_map<std::string, std::string> ReadHelloReply(Client& client) {
    chunkdb::test::FeedPhaseWatchdog::Phase("client: read HELLO reply");
    const auto text = [&client]() {
        std::string line = client.ReadLine(false);
        while (!line.empty() && (line.back() == '\r' || line.back() == '\n')) {
            line.pop_back();
        }
        return line;
    };
    const std::string header = text();
    if (header != "%15") {
        throw std::runtime_error("unexpected HELLO reply: " + header);
    }
    const auto read_value = [&](auto&& self) -> std::string {
        std::string value = text();
        if (value.starts_with('*') || value.starts_with('%')) {
            const auto count = std::stoull(value.substr(1)) * (value[0] == '%' ? 2U : 1U);
            for (std::size_t i = 0; i < count; ++i) (void)self(self);
            return value;
        }
        if (value.starts_with(':') || value.starts_with('(')) return value.substr(1);
        if (value == "#t" || value == "#f") return value;
        if (value.starts_with('$')) return text();
        if (value == "_") return {};
        throw std::runtime_error("unexpected HELLO reply value: " + value);
    };
    std::unordered_map<std::string, std::string> fields;
    for (int i = 0; i < 15; ++i) {
        if (text().rfind('$', 0) != 0) {
            throw std::runtime_error("HELLO reply key is not a bulk string");
        }
        const std::string key = text();
        std::string value = read_value(read_value);
        fields.emplace(key, value);
    }
    return fields;
}

// HELLO 3 USER and AUTH (SCRAM-SHA-256) over a client connection; returns
// the reply that ends the login: the first line of the HELLO map, or the
// error. A successful login's map is read and its server signature checked.
template <typename Client>
std::string LoginReply(Client& client, const std::string& user, const std::string& password,
    std::uint64_t* connection_id = nullptr) {
    const auto login = chunkdb::scram::StartClientLogin(user, chunkdb::scram::NewNonce());
    client.SendBytes(chunkdb::test::HelloUserBytes(login, user));
    const std::string first = client.ReadLine();
    if (first.rfind("+SCRAM ", 0) != 0) {
        return first;
    }
    chunkdb::test::FeedPhaseWatchdog::Phase("client: build prepared AUTH response");
    const auto step = chunkdb::test::AuthBytes(login, password, first);
    client.SendBytes(step.bytes);
    const auto fields = ReadHelloReply(client);
    if (fields.at("protocol") != "3" || fields.at("server_signature") != step.server_signature) {
        throw std::runtime_error("unexpected HELLO reply after AUTH");
    }
    if (connection_id) *connection_id = std::stoull(fields.at("connection_id"));
    return "%15\r\n";
}

// A login with a wrong password: the error line.
template <typename Client>
std::string FailedLoginReply(Client& client, const std::string& user, const std::string& /*password*/) {
    const auto login = chunkdb::scram::StartClientLogin(user, chunkdb::scram::NewNonce());
    client.SendBytes(chunkdb::test::HelloUserBytes(login, user));
    const std::string first = client.ReadLine();
    if (first.rfind("+SCRAM ", 0) != 0) {
        return first;
    }
    chunkdb::test::FeedPhaseWatchdog::Phase("client: send rejected AUTH response");
    // Wrong-password cryptography is covered by the RFC exchange tests.
    // The timed socket fixture needs an invalid proof without key derivation.
    client.SendBytes(chunkdb::test::WrongAuthBytes(first));
    return client.ReadLine();
}

template <typename Receive>
bool WaitForPeerClose(std::chrono::milliseconds timeout, std::string& pending, Receive receive) {
    const auto deadline = Clock::now() + timeout;
    while (Clock::now() < deadline) {
        std::array<char, 256> buffer;
        const auto [received, error] = receive(buffer);
        if (received == 0) return true;
        if (received > 0) {
            pending.append(buffer.data(), static_cast<std::size_t>(received));
            continue;
        }
        if (chunkdb::server_detail::IsSocketInterruptedError(error)) continue;
        if (IsWouldBlockError(error)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            continue;
        }
        return chunkdb::server_detail::IsSocketPeerCloseError(error);
    }
    return false;
}

class RawClient {
  public:
    RawClient(std::string host, std::uint16_t port, int initial_receive_bytes = 0)
        : host_(std::move(host)), port_(port), socket_(Connect(host_, port_, initial_receive_bytes)) {}

    ~RawClient() {
        if (socket_ != kInvalidSocket) {
            CloseSocket(socket_);
            socket_ = kInvalidSocket;
        }
    }

    RawClient(const RawClient&) = delete;
    RawClient& operator=(const RawClient&) = delete;

    void SendLine(const std::string& command) {
        SendBytes(command + "\r\n");
    }

    // HELLO 3 without a user (--auth none); every connection starts with
    // HELLO.
    void Hello() {
        SendLine("HELLO 3");
        if (ReadHelloReply(*this).at("protocol") != "3") {
            throw std::runtime_error("unexpected HELLO reply");
        }
    }

    // HELLO 3 USER and AUTH: logs in as `user`.
    void Login(const std::string& user = kAdminUser, const std::string& password = kAdminPassword) {
        const std::string reply = LoginReply(*this, user, password);
        if (reply != "%15\r\n") {
            throw std::runtime_error("login failed: " + reply);
        }
    }

    void SendBytes(std::string_view data) { (void)Send(data, false); }

    // Sends `data`, or returns false when the server has already closed or
    // reset the connection, as a request deadline may before the next byte.
    [[nodiscard]] bool SendBytesUnlessClosed(const std::string& data) { return Send(data, true); }

    bool Send(std::string_view data, bool closed_ok) {
        using Watchdog = chunkdb::test::FeedPhaseWatchdog;
        Watchdog::Command("client: send", data);
        // Keep the verb only: AUTH and statements may carry credentials or data.
        last_request_ = Watchdog::Verb(data);
        ++request_number_;
        const bool large = data.size() > kLargeTransferBytes;
        std::optional<IoTrace> trace;
        if (large) trace.emplace();
        std::size_t next_progress = kTransferProgressBytes;
        std::size_t offset = 0;
        bool stall_reported = false;
        const auto progress = [&] { return std::to_string(offset) + " of " + std::to_string(data.size()) + " bytes"; };
        if (large) Watchdog::Phase("client: sent " + progress());
        while (offset < data.size()) {
#ifdef _WIN32
            const int written = send(
                socket_,
                data.data() + static_cast<int>(offset),
                static_cast<int>(data.size() - offset),
                0);
#else
#if defined(MSG_NOSIGNAL)
            constexpr int kSendFlags = MSG_NOSIGNAL;
#else
            constexpr int kSendFlags = 0;
#endif
            const ssize_t written = send(
                socket_,
                data.data() + offset,
                data.size() - offset,
                kSendFlags);
#endif
            // Preserve the socket error before tracing can make any syscalls.
#ifndef _WIN32
            const bool retry = written < 0 && IsWouldBlockError();
#endif
            const bool peer_closed = closed_ok && written < 0 && IsPeerClosedError();
            if (trace) trace->Returned(written > 0);
            if (written <= 0) {
                if (trace && !stall_reported && trace->SinceLastByte() >= stall_report_after_) {
                    stall_reported = true;
                    RecordStall("bulk send stalled " + ReadContext() + " sent=" + progress() +
                        trace->Describe("send"));
                }
#ifndef _WIN32
                // The 200 ms send timeout exists for the reads' deadlines. A
                // blocking send that times out has queued nothing (POSIX), so
                // a server that pauses while draining a large request is not
                // a failure; a closed or reset connection still is.
                if (retry) {
                    continue;
                }
#endif
                if (peer_closed) return false;
                throw std::runtime_error("failed to send client bytes " + ReadContext() +
                    " sent=" + progress() + (trace ? trace->Describe("send") : "") + StallDetail());
            }
            offset += static_cast<std::size_t>(written);
            stall_reported = false;
            if (large && (offset >= next_progress || offset == data.size())) {
                Watchdog::Phase("client: sent " + progress());
                next_progress = (offset / kTransferProgressBytes + 1U) * kTransferProgressBytes;
            }
        }
        return true;
    }

    void Disconnect() {
        chunkdb::test::FeedPhaseWatchdog::Phase("client: disconnect");
#ifdef _WIN32
        (void)shutdown(socket_, SD_BOTH);
#else
        (void)shutdown(socket_, SHUT_RDWR);
#endif
    }
    void Unread(const std::string& bytes) { pending_ = bytes + pending_; }
    void SetReadDeadline(std::chrono::milliseconds timeout) { test_read_deadline_ = Clock::now() + timeout; }
    void ReportStallsAfter(std::chrono::milliseconds pause) { stall_report_after_ = pause; }
    void SetStallDetail(std::function<std::string()> detail) { stall_detail_ = std::move(detail); }
#ifndef _WIN32
    void SetSendBuffer(int bytes) {
        if (setsockopt(socket_, SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes)) != 0)
            throw std::runtime_error("failed to set test client send buffer");
    }
#endif
#if defined(__linux__)
    // The fixture keeps the borrowed descriptor open while its client reports stalls.
    void SetStallPeer(SocketHandle peer) { stall_peer_ = peer; }
#endif
    [[nodiscard]] const std::string& LastStallReport() const { return last_stall_report_; }
    void SmallReceiveBuffer() {
        const int bytes = 65536;
        assert(setsockopt(socket_, SOL_SOCKET, SO_RCVBUF, reinterpret_cast<const char*>(&bytes), sizeof(bytes)) == 0);
    }
    std::string ReadLine(bool report_phase = true) {
        if (report_phase) chunkdb::test::FeedPhaseWatchdog::Phase("client: read reply line");
        auto extract = [&]() -> bool {
            const auto pos = pending_.find('\n');
            if (pos == std::string::npos) {
                return false;
            }
            line_cache_ = pending_.substr(0, pos + 1);
            pending_.erase(0, pos + 1);
            return true;
        };

        if (extract()) {
            return line_cache_;
        }

        char buffer[4096];
        IoTrace trace;
        bool stall_reported = false;
        while (true) {
            if (test_read_deadline_ && Clock::now() >= *test_read_deadline_) throw std::runtime_error("feed test read deadline");
            if (stall_detail_ && !stall_reported && trace.SinceLastByte() >= stall_report_after_) {
                stall_reported = true;
                RecordStall("reply line stalled " + ReadContext() + " received=" + std::to_string(pending_.size()) +
                    trace.Describe("recv"));
            }
#ifdef _WIN32
            const int read = recv(socket_, buffer, static_cast<int>(sizeof(buffer)), 0);
#else
            const ssize_t read = recv(socket_, buffer, sizeof(buffer), 0);
#endif
            trace.Returned(read > 0);
            if (read == 0) {
                throw std::runtime_error("socket closed while waiting for line " + ReadContext() +
                    trace.Describe("recv") + StallDetail());
            }
            if (read < 0) {
                if (IsWouldBlockError()) {
                    continue;
                }
                throw std::runtime_error("recv failed while waiting for line " + ReadContext() +
                    trace.Describe("recv") + StallDetail());
            }

            pending_.append(buffer, static_cast<std::size_t>(read));
            if (extract()) {
                return line_cache_;
            }
        }
    }

    bool ReadLineWithin(std::chrono::milliseconds timeout, std::string* out) {
        auto extract = [&]() -> bool {
            const auto pos = pending_.find('\n');
            if (pos == std::string::npos) {
                return false;
            }
            line_cache_ = pending_.substr(0, pos + 1);
            pending_.erase(0, pos + 1);
            *out = line_cache_;
            return true;
        };

        if (extract()) {
            return true;
        }

        const auto deadline = Clock::now() + timeout;
        char buffer[4096];
        while (Clock::now() < deadline) {
#ifdef _WIN32
            const int read = recv(socket_, buffer, static_cast<int>(sizeof(buffer)), 0);
#else
            const ssize_t read = recv(socket_, buffer, sizeof(buffer), 0);
#endif
            if (read == 0) {
                return false;
            }
            if (read < 0) {
                if (IsWouldBlockError()) {
                    continue;
                }
                return false;
            }

            pending_.append(buffer, static_cast<std::size_t>(read));
            if (extract()) {
                return true;
            }
        }

        return false;
    }

    std::string ReadBulkText(std::string storage = {}) {
        const std::string header = ReadLine();
        const std::size_t len = ParseBulkLength(header);
        const bool large = len > kLargeTransferBytes;
        if (large) {
            std::cerr << "bulk read started " << ReadContext() << " expected=" << len << '\n';
        }
        auto payload = ReadExact(len, std::move(storage));
        const std::string crlf = ReadExact(2);
        if (crlf != "\r\n") {
            throw std::runtime_error("invalid bulk text terminator");
        }
        if (large) {
            std::cerr << "bulk read completed " << ReadContext() << " received=" << payload.size() << '\n';
        }
        return payload;
    }

    std::vector<std::uint8_t> ReadBulkBytes() {
        const std::string header = ReadLine();
        const std::size_t len = ParseBulkLength(header);
        const std::string payload = ReadExact(len);
        const std::string crlf = ReadExact(2);
        if (crlf != "\r\n") {
            throw std::runtime_error("invalid bulk bytes terminator");
        }
        return std::vector<std::uint8_t>(payload.begin(), payload.end());
    }

    // One whole reply as sent, an aggregate with all its elements.
    std::string ReadReply() {
        const std::string header = ReadLine();
        std::string reply = header;
        if (header.rfind('$', 0) == 0) {
            reply += ReadExact(ParseBulkLength(header) + 2U);
        } else if (header.rfind('*', 0) == 0 || header.rfind('%', 0) == 0) {
            const std::size_t count = std::stoull(header.substr(1)) * (header[0] == '%' ? 2U : 1U);
            for (std::size_t i = 0; i < count; ++i) {
                reply += ReadReply();
            }
        }
        return reply;
    }

    // Passes the next `size` bytes to `sink` in pieces of at most 4096 bytes
    // without holding them.
    template <typename Sink>
    void ReadExactTo(std::size_t size, Sink&& sink) {
        std::size_t done = 0U;
        while (done < size) {
            if (test_read_deadline_ && Clock::now() >= *test_read_deadline_)
                throw std::runtime_error("test read deadline " + ReadContext() + " expected=" + std::to_string(size) +
                    " received=" + std::to_string(done));
            if (pending_.empty()) {
                char buffer[4096];
#ifdef _WIN32
                const int read = recv(socket_, buffer, static_cast<int>(sizeof(buffer)), 0);
#else
                const ssize_t read = recv(socket_, buffer, sizeof(buffer), 0);
#endif
                if (read <= 0) {
                    if (read < 0 && IsWouldBlockError()) continue;
                    throw std::runtime_error("socket closed while streaming payload " + ReadContext() +
                        " expected=" + std::to_string(size) + " received=" + std::to_string(done));
                }
                pending_.append(buffer, static_cast<std::size_t>(read));
            }
            const auto take = std::min(size - done, pending_.size());
            sink(std::string_view(pending_.data(), take));
            pending_.erase(0, take);
            done += take;
        }
    }

    void SetReceiveBuffer(std::size_t size) {
        const int value = static_cast<int>(size);
#ifdef _WIN32
        (void)setsockopt(
            socket_,
            SOL_SOCKET,
            SO_RCVBUF,
            reinterpret_cast<const char*>(&value),
            sizeof(value));
#else
        (void)setsockopt(socket_, SOL_SOCKET, SO_RCVBUF, &value, sizeof(value));
#endif
    }

    bool ReadSomeWithin(
        std::chrono::milliseconds timeout,
        std::size_t max_bytes,
        std::size_t* out_bytes) {
        const auto deadline = Clock::now() + timeout;
        std::array<char, 4096> buffer{};
        const auto read_size = std::min(max_bytes, buffer.size());

        while (Clock::now() < deadline) {
#ifdef _WIN32
            const int read = recv(socket_, buffer.data(), static_cast<int>(read_size), 0);
#else
            const ssize_t read = recv(socket_, buffer.data(), read_size, 0);
#endif
            if (read == 0) {
                *out_bytes = 0;
                return true;
            }
            if (read < 0) {
                if (IsWouldBlockError()) {
                    continue;
                }
                throw std::runtime_error("recv failed while reading partial payload");
            }
            *out_bytes = static_cast<std::size_t>(read);
            return true;
        }

        return false;
    }

    // Half-closes the connection: the server sees end of stream.
    void ShutdownWrite() {
#ifdef _WIN32
        (void)shutdown(socket_, SD_SEND);
#else
        (void)shutdown(socket_, SHUT_WR);
#endif
    }

    // Bytes received but not yet read as lines.
    [[nodiscard]] const std::string& Received() const noexcept { return pending_; }

    bool WaitForClose(std::chrono::milliseconds timeout) {
        return WaitForPeerClose(timeout, pending_, [&](auto& buffer) {
            const auto received = recv(socket_, buffer.data(), static_cast<int>(buffer.size()), 0);
            return std::pair{received, received < 0 ? chunkdb::server_detail::CurrentSocketErrorCode() : 0};
        });
    }

  private:
    std::string host_;
    std::uint16_t port_ = 0;
    SocketHandle socket_ = kInvalidSocket;
    std::string pending_;
    std::string line_cache_;
    std::optional<Clock::time_point> test_read_deadline_;
    std::string last_request_;
    std::size_t request_number_ = 0;
    static constexpr std::size_t kLargeTransferBytes = 32U * 1024U * 1024U;
    static constexpr std::size_t kTransferProgressBytes = 8U * 1024U * 1024U;
    Clock::duration stall_report_after_ = std::chrono::seconds(5);
    std::string last_stall_report_;
    std::function<std::string()> stall_detail_{};

#if defined(__linux__)
    SocketHandle stall_peer_ = kInvalidSocket;

    // The kernel's view of one socket: queued bytes and TCP_INFO counters.
    static std::string TcpState(int fd) {
        tcp_info info{};
        socklen_t length = sizeof(info);
        if (getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &length) != 0) return "unavailable";
        int inq = -1, outq = -1, notsent = -1;
        (void)ioctl(fd, SIOCINQ, &inq);
        (void)ioctl(fd, SIOCOUTQ, &outq);
        (void)ioctl(fd, SIOCOUTQNSD, &notsent);
        return "inq=" + std::to_string(inq) + " outq=" + std::to_string(outq) + " notsent=" + std::to_string(notsent) +
            " unacked=" + std::to_string(info.tcpi_unacked) + " retransmits=" + std::to_string(info.tcpi_retransmits) +
            " total_retrans=" + std::to_string(info.tcpi_total_retrans) + " probes=" + std::to_string(info.tcpi_probes) +
            " backoff=" + std::to_string(info.tcpi_backoff) + " rto_us=" + std::to_string(info.tcpi_rto) +
            " snd_cwnd=" + std::to_string(info.tcpi_snd_cwnd) + " rcv_space=" + std::to_string(info.tcpi_rcv_space) +
            " last_data_sent_ms=" + std::to_string(info.tcpi_last_data_sent) +
            " last_data_recv_ms=" + std::to_string(info.tcpi_last_data_recv);
    }
#endif

    // Both ends of this connection, where the server runs in this process.
    // The server may close its descriptor during the scan.
    [[nodiscard]] std::string ConnectionState() const {
#if defined(__linux__)
        if (stall_peer_ != kInvalidSocket)
            return " client_socket={" + TcpState(socket_) + "} server_socket_fd=" + std::to_string(stall_peer_) +
                " server_socket={" + TcpState(stall_peer_) + "}";
        sockaddr_in local{}, remote{};
        socklen_t length = sizeof(local);
        if (getsockname(socket_, reinterpret_cast<sockaddr*>(&local), &length) != 0) return "";
        length = sizeof(remote);
        if (getpeername(socket_, reinterpret_cast<sockaddr*>(&remote), &length) != 0) return "";
        std::string server = "none";
        for (int fd = 0; fd < 4096; ++fd) {
            if (fd == socket_) continue;
            sockaddr_in fd_local{}, fd_remote{};
            length = sizeof(fd_local);
            if (getsockname(fd, reinterpret_cast<sockaddr*>(&fd_local), &length) != 0 || fd_local.sin_family != AF_INET) continue;
            length = sizeof(fd_remote);
            if (getpeername(fd, reinterpret_cast<sockaddr*>(&fd_remote), &length) != 0) continue;
            if (fd_local.sin_port == remote.sin_port && fd_local.sin_addr.s_addr == remote.sin_addr.s_addr &&
                fd_remote.sin_port == local.sin_port && fd_remote.sin_addr.s_addr == local.sin_addr.s_addr) {
                server = TcpState(fd);
                break;
            }
        }
        return " client_socket={" + TcpState(socket_) + "} server_socket={" + server + "}";
#else
        return "";
#endif
    }

    [[nodiscard]] std::string StallDetail() const { return stall_detail_ ? " " + stall_detail_() : ""; }

    void RecordStall(std::string report) {
        last_stall_report_ = std::move(report) + ConnectionState() + StallDetail();
        std::cerr << last_stall_report_ << '\n';
    }

    // Gaps between socket returns help distinguish a paused thread from
    // one repeatedly reaching its socket timeout without transferring bytes.
    class IoTrace {
      public:
        void Returned(bool bytes) {
            const auto now = Clock::now();
            longest_gap_ = std::max(longest_gap_, now - last_return_);
            last_return_ = now;
            if (bytes) last_byte_ = now;
            else ++empty_returns_;
        }
        [[nodiscard]] Clock::duration SinceLastByte() const { return Clock::now() - last_byte_; }
        [[nodiscard]] std::string Describe(std::string_view operation) const {
            const auto ms = [](Clock::duration d) {
                return std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(d).count());
            };
            const auto now = Clock::now();
            const std::string name(operation);
            return " " + name + "_ms=" + ms(now - started_) + " since_last_byte_ms=" + ms(now - last_byte_) +
                " longest_" + name + "_gap_ms=" + ms(longest_gap_) + " empty_" + name + "s=" + std::to_string(empty_returns_);
        }

      private:
        Clock::time_point started_ = Clock::now();
        Clock::time_point last_return_ = started_;
        Clock::time_point last_byte_ = started_;
        Clock::duration longest_gap_{};
        std::size_t empty_returns_ = 0;
    };

    [[nodiscard]] std::string ReadContext() const {
        sockaddr_in local{};
        SocketLen len = sizeof(local);
        const auto local_port = getsockname(socket_, reinterpret_cast<sockaddr*>(&local), &len) == 0
            ? ntohs(local.sin_port) : 0;
        return "client=127.0.0.1:" + std::to_string(local_port) + " server=" + host_ + ":" +
            std::to_string(port_) + " request=" + std::to_string(request_number_) + " command=\"" + last_request_ + "\"";
    }

    static SocketHandle Connect(const std::string& host, std::uint16_t port, int initial_receive_bytes) {
#ifdef _WIN32
        (void)EnsureWinsockRuntime();
#endif
        struct addrinfo hints;
        std::memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;

        struct addrinfo* result = nullptr;
        const std::string port_text = std::to_string(port);
        if (getaddrinfo(host.c_str(), port_text.c_str(), &hints, &result) != 0) {
            throw std::runtime_error("getaddrinfo failed");
        }

        SocketHandle socket = kInvalidSocket;
        for (auto* ai = result; ai != nullptr; ai = ai->ai_next) {
            socket = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
            if (socket == kInvalidSocket) {
                continue;
            }

            SetSocketTimeouts(socket);

            const bool buffer_set = initial_receive_bytes == 0 || setsockopt(socket, SOL_SOCKET, SO_RCVBUF,
                reinterpret_cast<const char*>(&initial_receive_bytes), sizeof(initial_receive_bytes)) == 0;
            if (buffer_set && ::connect(socket, ai->ai_addr, static_cast<int>(ai->ai_addrlen)) == 0) {
                break;
            }

            CloseSocket(socket);
            socket = kInvalidSocket;
        }

        freeaddrinfo(result);
        if (socket == kInvalidSocket) {
            throw std::runtime_error("connect failed");
        }
        return socket;
    }

    static void SetSocketTimeouts(SocketHandle socket) {
        ConfigureSocketNoSigPipe(socket);
#ifdef _WIN32
        const DWORD timeout_ms = 200;
        (void)setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout_ms), sizeof(timeout_ms));
        (void)setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&timeout_ms), sizeof(timeout_ms));
#else
        timeval timeout{};
        timeout.tv_sec = 0;
        timeout.tv_usec = 200000;
        (void)setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        (void)setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
#endif
    }

    // A large read publishes a phase when it starts, which is after the reply
    // began and so after the server's write deadline was set, and for each
    // 8 MiB it receives. The phase watchdog then measures a pause rather than
    // the whole exchange: a stalled reply ends at the server's write deadline,
    // which reports the bytes written, and here, with the bytes received. The
    // first pause of `stall_report_after_` is described once while both
    // sockets are open.
    std::string ReadExact(std::size_t size, std::string out = {}) {
        out.resize(size);
        std::size_t done = pending_.copy(out.data(), size);
        pending_.erase(0, done);
        IoTrace trace;
        const bool large = size > kLargeTransferBytes;
        std::size_t next_progress = kTransferProgressBytes;
        bool stall_reported = false;
        if (large) chunkdb::test::FeedPhaseWatchdog::Phase("client: read 0 of " + std::to_string(size) + " bytes");

        while (done < size) {
            if (test_read_deadline_ && Clock::now() >= *test_read_deadline_) {
                throw std::runtime_error("test read deadline " + ReadContext() +
                    " expected=" + std::to_string(size) + " received=" + std::to_string(done) + trace.Describe("recv") + StallDetail());
            }
            if (large && !stall_reported && trace.SinceLastByte() >= stall_report_after_) {
                stall_reported = true;
                RecordStall("bulk read stalled " + ReadContext() + " expected=" + std::to_string(size) +
                    " received=" + std::to_string(done) + trace.Describe("recv"));
            }

            const auto take = std::min<std::size_t>(size - done, 65536U);
#ifdef _WIN32
            const int read = recv(socket_, out.data() + done, static_cast<int>(take), 0);
#else
            const ssize_t read = recv(socket_, out.data() + done, take, 0);
#endif
            const bool retry = read < 0 && IsWouldBlockError();
            trace.Returned(read > 0);
            if (read <= 0) {
                if (retry) continue;
                throw std::runtime_error("socket closed while reading exact payload " + ReadContext() +
                    " expected=" + std::to_string(size) + " received=" + std::to_string(done) + trace.Describe("recv") + StallDetail());
            }
            done += static_cast<std::size_t>(read);
            if (large && done >= next_progress) {
                chunkdb::test::FeedPhaseWatchdog::Phase(
                    "client: read " + std::to_string(done) + " of " + std::to_string(size) + " bytes");
                next_progress = (done / kTransferProgressBytes + 1U) * kTransferProgressBytes;
            }
        }

        return out;
    }

    static std::size_t ParseBulkLength(const std::string& header) {
        std::string text = header;
        while (!text.empty() && (text.back() == '\r' || text.back() == '\n')) {
            text.pop_back();
        }
        if (text.empty() || text[0] != '$') {
            throw std::runtime_error("invalid bulk header");
        }

        std::size_t consumed = 0;
        const std::size_t len = std::stoull(text.substr(1), &consumed, 10);
        if (consumed != text.size() - 1) {
            throw std::runtime_error("invalid bulk length");
        }
        return len;
    }
};

#ifdef CHUNKDB_WITH_OPENSSL

void WriteTextFile(const std::filesystem::path& path, std::string_view contents) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) {
        throw std::runtime_error("failed to open file for writing: " + path.string());
    }
    out.write(contents.data(), static_cast<std::streamsize>(contents.size()));
    if (!out) {
        throw std::runtime_error("failed to write file: " + path.string());
    }
}

struct TlsTestCredentials {
    std::filesystem::path cert_path;
    std::filesystem::path key_path;
};

TlsTestCredentials WriteTlsTestCredentials(const std::filesystem::path& dir) {
    std::filesystem::create_directories(dir);
    const auto cert_path = dir / "test-cert.pem";
    const auto key_path = dir / "test-key.pem";
    chunkdb::test::WriteTestTlsFiles(cert_path, key_path);
    return {.cert_path = cert_path, .key_path = key_path};
}

// The common name of `certificate`'s subject, or empty. Reads the name entry
// itself; OpenSSL 4.1 renamed the length accessor.
std::string CommonNameOf(const X509* certificate) {
    const auto* subject = X509_get_subject_name(certificate);
    const int index = subject == nullptr ? -1 : X509_NAME_get_index_by_NID(subject, NID_commonName, -1);
    if (index < 0) return {};
    const auto* data = X509_NAME_ENTRY_get_data(X509_NAME_get_entry(subject, index));
    if (data == nullptr) return {};
#if OPENSSL_VERSION_MAJOR > 4 || (OPENSSL_VERSION_MAJOR == 4 && OPENSSL_VERSION_MINOR >= 1)
    const auto length = ASN1_STRING_get_length(data);
#else
    const auto length = ASN1_STRING_length(data);
#endif
    return std::string(reinterpret_cast<const char*>(ASN1_STRING_get0_data(data)), static_cast<std::size_t>(length));
}

class TlsClient {
  public:
    // `max_version`: the highest TLS version offered, e.g. TLS1_2_VERSION;
    // 0 offers every version the library supports. `prefix`: bytes sent in
    // the clear before the handshake, such as a PROXY protocol header.
    // `ciphers`: the TLS 1.2 cipher list offered; empty keeps the default.
    // `pause`: when set, the prefix is sent in two halves this far apart, and
    // the handshake starts this long after the prefix.
    TlsClient(std::string host, std::uint16_t port, int max_version = 0, const std::string& prefix = {},
              const std::string& ciphers = {}, std::chrono::milliseconds pause = {})
        : host_(std::move(host)), port_(port) {
        SSL_load_error_strings();
        OpenSSL_add_ssl_algorithms();
        context_ = SSL_CTX_new(TLS_client_method());
        if (context_ == nullptr) {
            throw std::runtime_error("failed to create TLS client context");
        }
        SSL_CTX_set_verify(context_, SSL_VERIFY_NONE, nullptr);
        if (max_version != 0 && SSL_CTX_set_max_proto_version(context_, max_version) != 1) {
            SSL_CTX_free(context_);
            context_ = nullptr;
            throw std::runtime_error("failed to set the TLS client's highest version");
        }
        if (!ciphers.empty() && SSL_CTX_set_cipher_list(context_, ciphers.c_str()) != 1) {
            SSL_CTX_free(context_);
            context_ = nullptr;
            throw std::runtime_error("failed to set the TLS client's cipher list");
        }
        try {
            socket_ = ConnectSocket(host_, port_);
            const auto half = pause.count() != 0 ? prefix.size() / 2U : prefix.size();
            for (std::size_t sent = 0; sent < prefix.size();) {
                if (sent == half) std::this_thread::sleep_for(pause);
                const auto end = sent < half ? half : prefix.size();
                const auto n = send(socket_, prefix.data() + sent, static_cast<int>(end - sent), 0);
                if (n <= 0) throw std::runtime_error("failed to send bytes before the TLS handshake");
                sent += static_cast<std::size_t>(n);
            }
            if (pause.count() != 0) std::this_thread::sleep_for(pause);
        } catch (...) {
            // The destructor does not run for a constructor that throws.
            if (socket_ != kInvalidSocket) {
                CloseSocket(socket_);
                socket_ = kInvalidSocket;
            }
            SSL_CTX_free(context_);
            context_ = nullptr;
            throw;
        }
        session_ = SSL_new(context_);
        if (session_ == nullptr) {
            CloseSocket(socket_);
            socket_ = kInvalidSocket;
            SSL_CTX_free(context_);
            context_ = nullptr;
            throw std::runtime_error("failed to create TLS client session");
        }
        SSL_set_fd(session_, static_cast<int>(socket_));
        int connected = 0;
        do {
            ClearErrors();
            connected = SSL_connect(session_);
        } while (connected != 1 && TimedOut(connected));
        if (connected != 1) {
            // SSL_ERROR_SSL: the handshake itself failed, such as on a TLS alert.
            const int failure = SSL_get_error(session_, connected);
            const char* reason = ERR_reason_error_string(ERR_peek_last_error());
            SSL_free(session_);
            session_ = nullptr;
            CloseSocket(socket_);
            socket_ = kInvalidSocket;
            SSL_CTX_free(context_);
            context_ = nullptr;
            throw std::runtime_error("failed to complete TLS client handshake: ssl_error=" + std::to_string(failure) +
                                     " " + (reason != nullptr ? reason : "unknown"));
        }
    }

    ~TlsClient() {
        if (session_ != nullptr) {
            (void)SSL_shutdown(session_);
            SSL_free(session_);
            session_ = nullptr;
        }
        if (socket_ != kInvalidSocket) {
            CloseSocket(socket_);
            socket_ = kInvalidSocket;
        }
        if (context_ != nullptr) {
            SSL_CTX_free(context_);
            context_ = nullptr;
        }
    }

    TlsClient(const TlsClient&) = delete;
    TlsClient& operator=(const TlsClient&) = delete;

    // The common name of the certificate the server presented.
    [[nodiscard]] std::string PeerCommonName() const {
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
        X509* certificate = SSL_get1_peer_certificate(session_);
#else
        X509* certificate = SSL_get_peer_certificate(session_);
#endif
        if (certificate == nullptr) return {};
        auto name = CommonNameOf(certificate);
        X509_free(certificate);
        return name;
    }

    // The common names of the certificates the server sent, in order.
    [[nodiscard]] std::vector<std::string> PeerChainCommonNames() const {
        std::vector<std::string> names;
        STACK_OF(X509)* chain = SSL_get_peer_cert_chain(session_);
        for (int i = 0; chain != nullptr && i < sk_X509_num(chain); ++i) {
            names.push_back(CommonNameOf(sk_X509_value(chain, i)));
        }
        return names;
    }

    [[nodiscard]] int Version() const { return SSL_version(session_); }
    [[nodiscard]] std::string Cipher() const { return SSL_get_cipher_name(session_); }

    void SendLine(const std::string& command) {
        SendBytes(command + "\r\n");
    }

    // HELLO 3 without a user (--auth none); every connection starts with
    // HELLO.
    void Hello() {
        SendLine("HELLO 3");
        if (ReadHelloReply(*this).at("protocol") != "3") {
            throw std::runtime_error("unexpected HELLO reply");
        }
    }

    // HELLO 3 USER and AUTH: logs in as `user`.
    void Login(const std::string& user = kAdminUser, const std::string& password = kAdminPassword) {
        const std::string reply = LoginReply(*this, user, password);
        if (reply != "%15\r\n") {
            throw std::runtime_error("login failed: " + reply);
        }
    }

    void SendBytes(const std::string& data) {
        chunkdb::test::FeedPhaseWatchdog::Command("client: send", data);
        std::size_t offset = 0;
        while (offset < data.size()) {
            ClearErrors();
            const int written = SSL_write(
                session_,
                data.data() + offset,
                static_cast<int>(data.size() - offset));
            if (written <= 0) {
                if (TimedOut(written)) {
                    continue;
                }
                throw std::runtime_error("failed to send TLS client bytes");
            }
            offset += static_cast<std::size_t>(written);
        }
    }

    // A TLS 1.3 key update: a whole record that carries no request.
    void KeyUpdate() {
        if (SSL_version(session_) != TLS1_3_VERSION ||
            SSL_key_update(session_, SSL_KEY_UPDATE_NOT_REQUESTED) != 1 || SSL_do_handshake(session_) != 1) {
            throw std::runtime_error("failed to send a TLS key update");
        }
    }

    // Bytes sent under the TLS layer, e.g. part of a record that never
    // completes. False once the server has closed the connection.
    bool SendRaw(const std::string& data) {
#ifdef _WIN32
        const int written = send(socket_, data.data(), static_cast<int>(data.size()), 0);
#else
#if defined(MSG_NOSIGNAL)
        constexpr int kSendFlags = MSG_NOSIGNAL;
#else
        constexpr int kSendFlags = 0;
#endif
        const ssize_t written = send(socket_, data.data(), data.size(), kSendFlags);
#endif
        return written >= 0 && static_cast<std::size_t>(written) == data.size();
    }

    // Waits for the server to close the socket (a TLS alert may come first).
    bool WaitForRawClose(std::chrono::milliseconds timeout) {
        const auto deadline = Clock::now() + timeout;
        while (Clock::now() < deadline) {
            char buffer[256];
#ifdef _WIN32
            const int read = recv(socket_, buffer, static_cast<int>(sizeof(buffer)), 0);
#else
            const ssize_t read = recv(socket_, buffer, sizeof(buffer), 0);
#endif
            if (read > 0) {
                continue;
            }
            if (read < 0 && IsWouldBlockError()) {
                continue;
            }
            return true;
        }
        return false;
    }

    void Disconnect() {
        chunkdb::test::FeedPhaseWatchdog::Phase("client: disconnect");
#ifdef _WIN32
        (void)shutdown(socket_, SD_BOTH);
#else
        (void)shutdown(socket_, SHUT_RDWR);
#endif
    }
    void Unread(const std::string& bytes) { pending_ = bytes + pending_; }
    void SetReadDeadline(std::chrono::milliseconds timeout) { test_read_deadline_ = Clock::now() + timeout; }
    void SmallReceiveBuffer() {
        const int bytes = 65536;
        assert(setsockopt(socket_, SOL_SOCKET, SO_RCVBUF, reinterpret_cast<const char*>(&bytes), sizeof(bytes)) == 0);
    }
    std::string ReadLine(bool report_phase = true) {
        if (report_phase) chunkdb::test::FeedPhaseWatchdog::Phase("client: read reply line");
        auto extract = [&]() -> bool {
            const auto pos = pending_.find('\n');
            if (pos == std::string::npos) {
                return false;
            }
            line_cache_ = pending_.substr(0, pos + 1);
            pending_.erase(0, pos + 1);
            return true;
        };

        if (extract()) {
            return line_cache_;
        }

        char buffer[4096];
        while (true) {
            const int read = Read(buffer, static_cast<int>(sizeof(buffer)));
            if (read <= 0) {
                throw std::runtime_error("TLS socket closed while waiting for line");
            }
            pending_.append(buffer, static_cast<std::size_t>(read));
            if (extract()) {
                return line_cache_;
            }
        }
    }

    // `$<n>\r\n<n bytes>\r\n`; the body may span several TLS records.
    std::string ReadBulkText() {
        const std::string header = ReadLine();
        if (header.size() < 3 || header[0] != '$') {
            throw std::runtime_error("expected TLS bulk reply, got: " + header);
        }
        const std::size_t length = std::stoull(header.substr(1, header.size() - 3));
        char buffer[4096];
        while (pending_.size() < length + 2U) {
            const int read = Read(buffer, static_cast<int>(sizeof(buffer)));
            if (read <= 0) {
                throw std::runtime_error("TLS socket closed while waiting for bulk body");
            }
            pending_.append(buffer, static_cast<std::size_t>(read));
        }
        if (pending_.compare(length, 2, "\r\n") != 0) {
            throw std::runtime_error("TLS bulk body is not terminated by CRLF");
        }
        std::string body = pending_.substr(0, length);
        pending_.erase(0, length + 2U);
        return body;
    }

    std::string ReadReply() {
        const auto header = ReadLine();
        std::string reply = header;
        if (header.starts_with('$')) {
            const auto length = std::stoull(header.substr(1));
            std::array<char, 4096> buffer{};
            while (pending_.size() < length + 2U) {
                const auto read = Read(buffer.data(), static_cast<int>(buffer.size()));
                if (read <= 0) throw std::runtime_error("TLS socket closed inside reply body");
                pending_.append(buffer.data(), static_cast<std::size_t>(read));
            }
            if (pending_.compare(length, 2U, "\r\n") != 0U)
                throw std::runtime_error("TLS bulk body is not terminated by CRLF");
            reply.append(pending_.data(), length + 2U);
            pending_.erase(0U, length + 2U);
        } else if (header.starts_with('*') || header.starts_with('%')) {
            const auto count = std::stoull(header.substr(1)) * (header[0] == '%' ? 2U : 1U);
            for (std::size_t i = 0U; i < count; ++i) reply += ReadReply();
        }
        return reply;
    }

    bool WaitForClose(std::chrono::milliseconds timeout) {
        test_read_deadline_ = Clock::now() + timeout;
        std::array<char, 4096> buffer{};
        while (Clock::now() < *test_read_deadline_) {
            const auto count = Read(buffer.data(), static_cast<int>(buffer.size()));
            if (count <= 0) return true;
            pending_.append(buffer.data(), static_cast<std::size_t>(count));
        }
        return false;
    }

    const std::string& Received() const noexcept { return pending_; }

  private:
    std::string host_;
    std::uint16_t port_ = 0;
    SSL_CTX* context_ = nullptr;
    SSL* session_ = nullptr;
    SocketHandle socket_ = kInvalidSocket;
    std::string pending_;
    std::string line_cache_;
    std::optional<Clock::time_point> test_read_deadline_;

    // SSL_get_error needs an empty error queue before the call, and the
    // socket error tells a timeout from a closed connection only if no
    // earlier call left one behind.
    static void ClearErrors() {
        ERR_clear_error();
#ifdef _WIN32
        WSASetLastError(0);
#else
        errno = 0;
#endif
    }

    // Whether a TLS call that returned `result` only ran into the socket's
    // 200 ms timeout, which is short so that WaitForRawClose can watch its
    // deadline. Callers without a deadline wait on, as RawClient::ReadLine
    // does: a slow server is not a closed connection.
    bool TimedOut(int result) const {
        const int error = SSL_get_error(session_, result);
        return error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE ||
               (error == SSL_ERROR_SYSCALL && IsWouldBlockError());
    }

    // Decrypted bytes into `buffer`: their count, or at most 0 once the
    // connection is closed or broken. With nothing buffered, the wait for the
    // next record happens here rather than in recv: on Windows the socket's
    // receive timeout fails recv with WSAETIMEDOUT, which OpenSSL 4 treats as
    // a fatal error of the TLS session, not as a retry.
    int Read(char* buffer, int size) {
        while (true) {
            if (test_read_deadline_ && Clock::now() >= *test_read_deadline_) throw std::runtime_error("feed test TLS read deadline");
            if (SSL_has_pending(session_) == 0) {
                int socket_error = 0;
                if (chunkdb::server_detail::WaitForSocketReady(
                        socket_, true, false, std::chrono::milliseconds(200), &socket_error) ==
                    chunkdb::server_detail::SocketWaitResult::kTimeout) {
                    continue;
                }
            }
            ClearErrors();
            const int read = SSL_read(session_, buffer, size);
            if (read > 0 || !TimedOut(read)) {
                return read;
            }
        }
    }

    static SocketHandle ConnectSocket(const std::string& host, std::uint16_t port) {
        struct addrinfo hints;
        std::memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;

        struct addrinfo* result = nullptr;
        const std::string port_text = std::to_string(port);
        if (getaddrinfo(host.c_str(), port_text.c_str(), &hints, &result) != 0) {
            throw std::runtime_error("getaddrinfo failed");
        }

        SocketHandle socket = kInvalidSocket;
        for (auto* ai = result; ai != nullptr; ai = ai->ai_next) {
            socket = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
            if (socket == kInvalidSocket) {
                continue;
            }

            SetSocketTimeouts(socket);

            if (::connect(socket, ai->ai_addr, static_cast<int>(ai->ai_addrlen)) == 0) {
                break;
            }

            CloseSocket(socket);
            socket = kInvalidSocket;
        }

        freeaddrinfo(result);
        if (socket == kInvalidSocket) {
            throw std::runtime_error("connect failed");
        }
        return socket;
    }

    static void SetSocketTimeouts(SocketHandle socket) {
        ConfigureSocketNoSigPipe(socket);
#ifdef _WIN32
        const DWORD timeout_ms = 200;
        (void)setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout_ms), sizeof(timeout_ms));
        (void)setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&timeout_ms), sizeof(timeout_ms));
#else
        timeval timeout{};
        timeout.tv_sec = 0;
        timeout.tv_usec = 200000;
        (void)setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        (void)setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
#endif
    }
};

#endif

class ScopedLogCapture {
  public:
    explicit ScopedLogCapture(chunkdb::LogLevel level, chunkdb::LogSink before_capture = {})
        : previous_level_(chunkdb::GetLogLevel()) {
        chunkdb::SetLogLevel(level);
        chunkdb::SetLogSinkForTests([this, before_capture = std::move(before_capture)](const std::string& line) {
            if (before_capture) before_capture(line);
            std::lock_guard lock(lines_mutex_);
            lines_.push_back(line);
            lines_cv_.notify_all();
        });
    }

    ~ScopedLogCapture() {
        chunkdb::ResetLogSinkForTests();
        chunkdb::SetLogLevel(previous_level_);
    }

    [[nodiscard]] bool Contains(std::string_view needle) const {
        std::lock_guard lock(lines_mutex_);
        for (const auto& line : lines_) {
            if (line.find(needle) != std::string::npos) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] std::string Text() const {
        std::lock_guard lock(lines_mutex_);
        std::string text;
        for (const auto& line : lines_) text += line + '\n';
        return text;
    }

    [[nodiscard]] std::size_t CountContains(std::string_view needle) const {
        std::lock_guard lock(lines_mutex_);
        std::size_t count = 0;
        for (const auto& line : lines_) {
            if (line.find(needle) != std::string::npos) {
                ++count;
            }
        }
        return count;
    }

    [[nodiscard]] std::string FirstContaining(std::string_view needle) const {
        std::lock_guard lock(lines_mutex_);
        for (const auto& line : lines_) {
            if (line.find(needle) != std::string::npos) return line;
        }
        return {};
    }

    [[nodiscard]] std::size_t IndexOf(std::string_view needle) const {
        std::lock_guard lock(lines_mutex_);
        return IndexOfLocked(needle);
    }

    [[nodiscard]] bool WaitContains(
        std::string_view needle,
        std::chrono::milliseconds timeout) const {
        std::unique_lock lock(lines_mutex_);
        if (ContainsLocked(needle)) {
            return true;
        }
        return lines_cv_.wait_for(lock, timeout, [&]() {
            return ContainsLocked(needle);
        });
    }

    [[nodiscard]] std::size_t WaitIndexOf(
        std::string_view needle,
        std::chrono::milliseconds timeout) const {
        std::unique_lock lock(lines_mutex_);
        if (IndexOfLocked(needle) != std::string::npos) {
            return IndexOfLocked(needle);
        }
        const bool ready = lines_cv_.wait_for(lock, timeout, [&]() {
            return IndexOfLocked(needle) != std::string::npos;
        });
        if (!ready) {
            return std::string::npos;
        }
        return IndexOfLocked(needle);
    }

  private:
    [[nodiscard]] bool ContainsLocked(std::string_view needle) const {
        for (const auto& line : lines_) {
            if (line.find(needle) != std::string::npos) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] std::size_t IndexOfLocked(std::string_view needle) const {
        for (std::size_t i = 0; i < lines_.size(); ++i) {
            if (lines_[i].find(needle) != std::string::npos) {
                return i;
            }
        }
        return std::string::npos;
    }

    chunkdb::LogLevel previous_level_;
    mutable std::mutex lines_mutex_;
    mutable std::condition_variable lines_cv_;
    std::vector<std::string> lines_;
};

thread_local std::exception_ptr background_server_error;

void RethrowBackgroundServerError() {
    const auto error = background_server_error;
    background_server_error = {};
    if (error) {
        std::rethrow_exception(error);
    }
}

struct ServerHarness {
    std::filesystem::path data_dir;
    std::shared_ptr<chunkdb::TableCatalog> catalog;
    std::shared_ptr<chunkdb::CommandEngine> engine;
    std::unique_ptr<chunkdb::ChunkServer> server;
    std::thread thread;
    // The port the server listens on: a test-given one, kept across Restart,
    // or with 0 in the config one the server picks at each start.
    std::uint16_t port = 0;
    bool tls_enabled = false;
    chunkdb::StoreConfig saved_store_config;
    chunkdb::ServerConfig saved_server_config;
    chunkdb::EngineConfig saved_engine_config;

    void JoinStopped() {
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: join stopped server without another Stop");
        if (thread.joinable()) thread.join();
        RethrowRunError();
    }

    void JoinFailed(std::string_view expected) {
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: join expected Run failure without Stop");
        if (thread.joinable()) thread.join();
        const auto error = RunError();
        if (!error) throw std::runtime_error("expected server Run failure was not reported");
        try { std::rethrow_exception(error); }
        catch (const std::runtime_error& reported) {
            if (std::string_view(reported.what()) != expected) throw;
        }
        // Consume only the checked failure; the destructor still reports any
        // unexpected background Run error from ordinary tests.
        { std::lock_guard lock(run_error_mutex); run_error = {}; }
    }

    void Restart() {
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: restart");
        StopAndJoin();
        RethrowRunError();
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: reset server/engine/catalog for restart");
        server.reset(); engine.reset(); catalog.reset();
        auto catalog_config = chunkdb::CatalogConfigFromStoreConfig(saved_store_config);
        catalog_config.feed_linger = std::chrono::milliseconds(saved_server_config.feed_linger_ms);
        catalog = std::make_shared<chunkdb::TableCatalog>(catalog_config);
        engine = std::make_shared<chunkdb::CommandEngine>(saved_engine_config, catalog);
        server = std::make_unique<chunkdb::ChunkServer>(saved_server_config, engine);
        {
            std::lock_guard lock(run_error_mutex);
            run_error = {};
        }
        StartAndWait();
    }

    [[nodiscard]] chunkdb::Geometry geometry() const {
        return catalog->Find("default")->geometry();
    }

    ServerHarness(
        std::string name,
        chunkdb::StoreConfig store_config,
        chunkdb::EngineConfig engine_config,
        chunkdb::ServerConfig server_config)
        : data_dir(TempDataDir(std::move(name))),
          port(server_config.port) {
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: constructor");
        store_config.data_dir = data_dir;
        server_config.host = "127.0.0.1";
#ifdef CHUNKDB_WITH_OPENSSL
        if (server_config.tls_enabled &&
            (server_config.tls_cert_path.empty() || server_config.tls_key_path.empty())) {
            // Beside the data directory, which holds only store files.
            const auto creds = WriteTlsTestCredentials(TlsCredentialsDir());
            server_config.tls_cert_path = creds.cert_path.string();
            server_config.tls_key_path = creds.key_path.string();
        }
#endif
        tls_enabled = server_config.tls_enabled;

        auto catalog_config = chunkdb::CatalogConfigFromStoreConfig(store_config);
        catalog_config.feed_linger = std::chrono::milliseconds(server_config.feed_linger_ms);
        catalog = std::make_shared<chunkdb::TableCatalog>(catalog_config);
        (void)chunkdb::test::CreateBitsTable(*catalog, store_config.geometry);
        if (engine_config.require_auth && engine_config.users == nullptr) {
            engine_config.users = chunkdb::test::MakeUsers(data_dir, kAdminUser, kAdminPassword);
        }
        saved_store_config = store_config;
        saved_server_config = server_config;
        saved_engine_config = engine_config;
        engine = std::make_shared<chunkdb::CommandEngine>(engine_config, catalog);
        server = std::make_unique<chunkdb::ChunkServer>(server_config, engine);

        try {
            StartAndWait();
        } catch (const std::exception&) {
            server.reset();
            engine.reset();
            catalog.reset();
            RemoveAllWithRetry(data_dir);
            RemoveAllWithRetry(TlsCredentialsDir());
            throw;
        }
    }

    ~ServerHarness() {
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: destructor");
        StopAndJoin();
        const auto error = RunError();
        if (error && !background_server_error) {
            background_server_error = error;
        }

        chunkdb::test::FeedPhaseWatchdog::Phase("harness: reset server");
        server.reset();
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: reset engine");
        engine.reset();
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: reset catalog");
        catalog.reset();

        RemoveAllWithRetry(data_dir);
        RemoveAllWithRetry(TlsCredentialsDir());
    }

  private:
    std::mutex run_error_mutex;
    std::exception_ptr run_error;

    [[nodiscard]] std::exception_ptr RunError() {
        std::lock_guard lock(run_error_mutex);
        return run_error;
    }

    void RethrowRunError() {
        if (const auto error = RunError()) {
            std::rethrow_exception(error);
        }
    }

    void StopAndJoin() {
        if (server) {
            chunkdb::test::FeedPhaseWatchdog::Phase("harness: Stop");
            server->Stop();
        }
        if (thread.joinable()) {
            chunkdb::test::FeedPhaseWatchdog::Phase("harness: join");
            thread.join();
        }
    }

    void StartAndWait() {
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: start and await listener");
        thread = std::thread([this, report = chunkdb::test::FeedPhaseWatchdog::Reporter()] {
            report("server: enter Run");
            try {
                server->Run();
            } catch (const std::exception&) {
                std::lock_guard lock(run_error_mutex);
                run_error = std::current_exception();
            }
            report("server: leave Run");
        });
        try {
            WaitUntilListening();
        } catch (const std::exception&) {
            StopAndJoin();
            // A listener failure may race the last startup probe.
            RethrowRunError();
            throw;
        }
    }

    [[nodiscard]] std::filesystem::path TlsCredentialsDir() const {
        return data_dir.string() + "-tls";
    }

    void WaitUntilListening() {
        // Run reports its own listener, so the probe never reaches another
        // socket on this port; a failed Run ends the wait at once and
        // StartAndWait reports its error.
        if (!server->WaitListeningForTests(std::chrono::seconds(3))) {
            throw std::runtime_error("server did not start listening in time");
        }
        port = server->port();
#ifdef CHUNKDB_WITH_OPENSSL
        // With PROXY headers a TLS handshake needs one first; a connection
        // alone reaches the listener.
        if (tls_enabled && !saved_server_config.proxy_protocol_v2) {
            TlsClient probe("127.0.0.1", port);
        } else {
            RawClient probe("127.0.0.1", port);
        }
#else
        RawClient probe("127.0.0.1", port);
#endif
    }
};

chunkdb::StoreConfig BaseStoreConfig() {
    return chunkdb::StoreConfig{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = "",
        .durability_mode = chunkdb::DurabilityMode::kRelaxed,
        .checkpoint_update_interval = 32,
        .checkpoint_wal_bytes = 4096,
        .wal_group_commit_updates = 1,
        .max_loaded_chunks = 128,
        .allow_multiple_processes = false,
        .access_mode = chunkdb::AccessMode::kReadWrite,
    };
}

chunkdb::ServerConfig BaseServerConfig() {
    return chunkdb::ServerConfig{
        .host = "127.0.0.1",
        .port = 0,
        .max_line_bytes = 65536,
        .worker_threads = 2,
        // Functional logins include software SCRAM; deadline tests override this budget.
        .client_io_timeout_ms = 30000,
        .idle_connection_timeout_ms = 60000,
        .max_pending_clients = 1024,
        .tls_enabled = false,
        .tls_cert_path = "",
        .tls_key_path = "",
    };
}

// SHOW METRICS text: each sample's name (with its labels) and value.
std::unordered_map<std::string, std::string> ParseMetrics(const std::string& payload) {
    std::unordered_map<std::string, std::string> samples;
    std::istringstream in(payload);
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty() || line[0] == '#') {
            continue;
        }
        const auto sep = line.rfind(' ');
        if (sep == std::string::npos) {
            continue;
        }
        samples.emplace(line.substr(0, sep), line.substr(sep + 1));
    }
    return samples;
}

// The reply of SET BLOCK, DELETE BLOCK and SET CHUNK: the chunk version.
template <typename Client>
std::uint64_t ReadVersion(Client& client) {
    const std::string line = client.ReadLine();
    if (line.size() < 4 || line[0] != ':') {
        throw std::runtime_error("expected a chunk version, got: " + line);
    }
    return std::stoull(line.substr(1, line.size() - 3));
}

// The GET BLOCK reply of a block of the one-column tables these tests use:
// its bits value as bytes, the lowest bit first.
std::string BitsReply(std::string_view bytes) {
    return "*1\r\n$" + std::to_string(bytes.size()) + "\r\n" + std::string(bytes) + "\r\n";
}

// The checked form sections used by these one-column transport fixtures.
struct ChunkForm {
    std::uint64_t version = 0;
    std::string presence;
    std::string payload;
    std::string vars;
};

ChunkForm ParseChunkForm(const std::string& form, std::size_t presence_bytes, std::size_t payload_bytes) {
    const auto bytes = std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(form.data()), form.size());
    const auto envelope = chunkdb::ParseChunkFormSections(bytes, UINT32_MAX, chunkdb::ChunkFormReadMode::kRead);
    ChunkForm parsed;
    parsed.version = envelope.header.chunk_version;
    for (const auto& section : envelope.sections) {
        const auto text = std::string(reinterpret_cast<const char*>(section.body.data()), section.body.size());
        if (section.kind == static_cast<unsigned>(chunkdb::ChunkFormSectionKind::kPresence)) parsed.presence = text;
        if (section.kind == static_cast<unsigned>(chunkdb::ChunkFormSectionKind::kFixedValues)) parsed.payload = text;
        if (section.kind == static_cast<unsigned>(chunkdb::ChunkFormSectionKind::kVariableValues)) parsed.vars = text;
    }
    assert(parsed.presence.size() == presence_bytes && parsed.payload.size() == payload_bytes);
    return parsed;
}

// A chunk form to send for a table at schema version 1; SET CHUNK does not
// read its version.
std::string ChunkFormOf(const std::string& presence, const std::string& payload) {
    std::vector<std::uint8_t> descriptor;
    const auto append = [&](std::uint32_t value) {
        for (unsigned i = 0U; i < 4U; ++i) descriptor.push_back(static_cast<std::uint8_t>(value >> (8U * i)));
    };
    assert(!presence.empty() && payload.size() % presence.size() == 0U);
    append(1U); append(1U); append(static_cast<std::uint32_t>(payload.size() / presence.size()));
    append(0U); append(static_cast<std::uint32_t>(payload.size())); append(0U); append(0U);
    const std::array<chunkdb::ChunkFormSection, 3> sections{{
        {1U, {reinterpret_cast<const std::uint8_t*>(presence.data()), presence.size()}},
        {2U, {reinterpret_cast<const std::uint8_t*>(payload.data()), payload.size()}}, {6U, descriptor}}};
    const auto bytes = chunkdb::SerializeChunkFormSections({.schema_version = 1U}, sections, UINT32_MAX);
    return {bytes.begin(), bytes.end()};
}

std::size_t ChunkFormLimit(ServerHarness& harness, std::string_view table) {
    chunkdb::SessionState session;
    session.greeted = session.authenticated = true;
    const auto plan = harness.engine->PlanPayload(session, "SET CHUNK 0 0 IN " + std::string(table) + " $1\r\n");
    assert(plan.parameter_limits.size() == 1U);
    return plan.parameter_limits.front();
}

// One parameter frame: `$<length>`, the bytes, an empty line.
std::string Frame(const std::string& bytes) {
    return "$" + std::to_string(bytes.size()) + "\r\n" + bytes + "\r\n";
}

std::string ExpectedChunkLockMode() {
#if defined(__MINGW32__) && \
    (!defined(CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS) || CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS)
    return "serial-mutex";
#else
    return "shared-mutex";
#endif
}

void TestPing() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("ping", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);

    client.Hello();
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
}

template <typename Client>
void TestIdleConnectionsReleaseWorker(bool tls) {
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    config.tls_enabled = tls;
    ServerHarness harness(tls ? "idle-worker-tls" : "idle-worker-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = chunkdb::txn_test::kTxnDuration}, config);
    std::vector<std::unique_ptr<Client>> clients;
    for (std::size_t i = 0U; i < 8U; ++i) {
        auto client = std::make_unique<Client>("127.0.0.1", harness.port);
        client->SetReadDeadline(std::chrono::seconds(10));
        client->Hello();
        clients.push_back(std::move(client));
    }
    auto& transaction = *clients.front();
    transaction.SendLine("BEGIN");
    assert(transaction.ReadLine() == "+OK\r\n");
    transaction.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
    assert(transaction.ReadLine() == "_\r\n");
    for (std::size_t i = 1U; i < clients.size(); ++i) {
        clients[i]->SendBytes("PING\r\nPING\r\nPING\r\n");
        for (std::size_t reply = 0U; reply < 3U; ++reply)
            assert(clients[i]->ReadLine() == "+PONG\r\n");
    }
    transaction.SendLine("GET BLOCK 0 0 FROM default");
    assert(transaction.ReadLine() == "*1\r\n");
    assert(transaction.ReadLine() == "$1\r\n");
    assert(transaction.ReadLine() == "\x01\r\n");
    transaction.SendLine("COMMIT");
    (void)ReadVersion(transaction);
    clients.back()->SendLine("GET BLOCK 0 0 FROM default");
    assert(clients.back()->ReadLine() == "*1\r\n");
    assert(clients.back()->ReadLine() == "$1\r\n");
    assert(clients.back()->ReadLine() == "\x01\r\n");
}

class QueuedOwnershipHook : public chunkdb::FeedDeliveryTestHook {
  public:
    explicit QueuedOwnershipHook(bool pause_scan) : pause_scan_(pause_scan) {}
    void Run(Point point, std::size_t value) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforePendingWait) { parked_ = true; changed_.notify_all(); }
        if (point == Point::kAfterDirectWorkerDispatch && value == target_id_) direct_ = true;
        if (point == Point::kBeforeStatementStart && !worker_) {
            report_("statement worker: entered queued statement barrier");
            worker_ = true; changed_.notify_all();
            changed_.wait(lock, [&] { return release_worker_; });
            report_("statement worker: released from queued statement barrier");
        }
        if (pause_scan_ ? point == Point::kBeforeQueuedStopScan && value != 0U && !io_ :
                          point == Point::kAfterQueuedStopClaim && value == target_id_) {
            report_(pause_scan_ ? "idle I/O: entered barrier before queued stop scan" :
                                 "idle I/O: entered barrier after claiming queued reply");
            io_ = true; changed_.notify_all();
            changed_.wait(lock, [&] { return release_io_; });
            report_("idle I/O: released from queued reply barrier");
        }
        if (point == Point::kAfterStatementStartRefused) { refused_ = true; changed_.notify_all(); }
        if (point == Point::kWorkerReady && refused_) { drained_ = true; changed_.notify_all(); }
    }
    void WaitWorker() {
        chunkdb::test::FeedPhaseWatchdog::Phase("hook: wait for queued statement worker");
        Wait([&] { return worker_; });
    }
    void WaitParked() { Wait([&] { return parked_; }); }
    void WaitIo() {
        chunkdb::test::FeedPhaseWatchdog::Phase("hook: wait for queued reply barrier in idle I/O");
        Wait([&] { return io_; });
    }
    void WaitRefused() {
        chunkdb::test::FeedPhaseWatchdog::Phase("hook: wait for worker to refuse expired statement");
        Wait([&] { return drained_; });
    }
    void SetTarget(std::uint64_t id) { std::lock_guard lock(mutex_); target_id_ = id; }
    bool WasDirect() { std::lock_guard lock(mutex_); return direct_; }
    void ReleaseWorker() { { std::lock_guard lock(mutex_); release_worker_ = true; } changed_.notify_all(); }
    void ReleaseIo() { { std::lock_guard lock(mutex_); release_io_ = true; } changed_.notify_all(); }
  private:
    template <typename Predicate> void Wait(Predicate predicate) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), predicate));
    }
    bool pause_scan_, worker_ = false, io_ = false, refused_ = false, drained_ = false, release_worker_ = false, release_io_ = false;
    bool parked_ = false, direct_ = false;
    std::uint64_t target_id_ = 0U;
    std::mutex mutex_;
    std::condition_variable changed_;
    const std::function<void(std::string_view)> report_ = chunkdb::test::FeedPhaseWatchdog::Reporter();
};

void TestExpiredQueueRetainsTransportOwner() {
    QueuedOwnershipHook hook(true);
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("expired-queue-owner", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient target("127.0.0.1", harness.port);
    target.SetReadDeadline(std::chrono::seconds(10));
    target.SendLine("HELLO 3 WITH statement_timeout_ms=1000");
    const auto hello = ReadHelloReply(target);
    const auto id = std::stoull(hello.at("connection_id"));
    hook.SetTarget(id);
    chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(*harness.server, &hook);
    hook.WaitParked();
    target.SendLine("PING");
    hook.WaitWorker(); hook.WaitIo();
    assert(hook.WasDirect());
    const auto statement = chunkdb::FeedDeliveryTestAccess::CurrentStatement(*harness.server, id);
    assert(statement && statement->deadline());
    std::mutex deadline_mutex;
    std::condition_variable deadline_wait;
    std::unique_lock deadline_lock(deadline_mutex);
    (void)deadline_wait.wait_until(deadline_lock, *statement->deadline(), [] { return false; });
    hook.ReleaseWorker(); hook.WaitRefused();
    assert(chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
    hook.ReleaseIo();
    assert(target.ReadLine().starts_with("-ERR TIMEOUT applied=false"));
    target.SendLine("PING");
    assert(target.ReadLine() == "+PONG\r\n");
}

void TestStopDoesNotCloseQueuedReplyOwner() {
    QueuedOwnershipHook hook(false);
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("stop-queued-reply", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release {
        QueuedOwnershipHook& hook;
        ~Release() { hook.ReleaseIo(); hook.ReleaseWorker(); }
    } release{hook};
    RawClient worker("127.0.0.1", harness.port); worker.Hello();
    RawClient target("127.0.0.1", harness.port);
    target.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(target).at("connection_id"));
    RawClient controller("127.0.0.1", harness.port); controller.Hello();
    hook.SetTarget(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    target.SendLine("PING");
    controller.SendLine("CANCEL " + std::to_string(id));
    hook.WaitIo();
    chunkdb::test::FeedPhaseWatchdog::Phase("harness: Stop with queued reply held by idle I/O");
    harness.server->Stop();
    assert(chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
    hook.ReleaseIo(); hook.ReleaseWorker();
    harness.JoinStopped();
    assert(target.WaitForClose(std::chrono::seconds(10)));
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
}

class ProgressiveReplyHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t bytes) override {
        if (point == Point::kBeforeReplyBufferWrite) assert(bytes <= 65536U);
        if (point != Point::kBeforeWorkerHandle && point != Point::kAfterReplyBufferWrite) return;
        std::unique_lock lock(mutex_);
        const auto thread = std::this_thread::get_id();
        if (point == Point::kBeforeWorkerHandle) {
            worker_ = thread;
            return;
        }
        // Pause the worker's first successful send. The transport thread
        // needs to keep serving controls while the rest of the reply waits.
        if (entered_ || thread != worker_) return;
        assert(bytes > 0U);
        entered_ = true; changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return entered_; }));
    }
    void Release() { { std::lock_guard lock(mutex_); released_ = true; } changed_.notify_all(); }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::thread::id worker_{};
    bool entered_ = false, released_ = false;
};

template <typename Client>
void TestProgressiveReplyOwnsSnapshot(bool tls, bool area) {
    ProgressiveReplyHook hook;
    auto store = BaseStoreConfig();
    store.geometry.chunk_width_blocks = 256U;
    store.geometry.chunk_height_blocks = 256U;
    store.geometry.block_bits = 16U;
    auto config = BaseServerConfig(); config.tls_enabled = tls; config.client_io_timeout_ms = 30000U;
    ServerHarness harness("progressive-snapshot", store, chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { ProgressiveReplyHook& hook; ~Release() { hook.Release(); } } release{hook};
    chunkdb::SessionState writer;
    (void)harness.engine->Execute(writer, "HELLO 3");
    assert(!harness.engine->Execute(writer, "SET BLOCK 0 0 IN default bits = b'1000000000000000'").starts_with('-'));
    const std::string query = area ? "GET AREA 0 0 TO 0 0 FROM default" : "GET CHUNK 0 0 FROM default";
    const auto expected = harness.engine->Execute(writer, query);
    Client reader("127.0.0.1", harness.port); reader.SetReadDeadline(std::chrono::seconds(20)); reader.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    reader.SendLine(query);
    hook.Wait();
    auto changed = std::async(std::launch::async, [&] {
        assert(!harness.engine->Execute(writer, "SET BLOCK 0 0 IN default bits = b'0100000000000000'").starts_with('-'));
        assert(harness.engine->Execute(writer, "ALTER TABLE default ADD COLUMN light u8") == "+OK\r\n");
    });
    assert(changed.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    changed.get();
    hook.Release();
    assert(reader.ReadReply() == expected);
    reader.SendLine("PING"); assert(reader.ReadLine() == "+PONG\r\n");
}

template <typename Client>
void TestKillReadReplyReleasesCredit(bool tls) {
    ProgressiveReplyHook hook;
    auto store = BaseStoreConfig();
    store.geometry.chunk_width_blocks = 256U;
    store.geometry.chunk_height_blocks = 256U;
    store.geometry.block_bits = 16U;
    auto config = BaseServerConfig(); config.tls_enabled = tls; config.worker_threads = 1U;
    config.client_io_timeout_ms = 30000U;
    ServerHarness harness("kill-read-reply", store, chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { ProgressiveReplyHook& hook; ~Release() { hook.Release(); } } release{hook};
    {
        auto lease = harness.catalog->Require("default")->Acquire();
        lease->store().SetBlockBits(0, 0, "1000000000000000");
    }
    Client reader("127.0.0.1", harness.port); reader.SetReadDeadline(std::chrono::seconds(10));
    reader.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(reader).at("connection_id"));
    Client controller("127.0.0.1", harness.port); controller.SetReadDeadline(std::chrono::seconds(10)); controller.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    reader.SendLine("GET CHUNK 0 0 FROM default");
    hook.Wait();
    controller.SendLine("KILL CONNECTION " + std::to_string(id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    hook.Release();
    const auto header = reader.ReadLine();
    assert(header.starts_with('$'));
    const auto expected_body = std::stoull(header.substr(1)) + 2U;
    assert(reader.WaitForClose(std::chrono::seconds(5)));
    assert(reader.Received().size() < expected_body);
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
    auto returned = chunkdb::FeedDeliveryTestAccess::ReserveReplyCredit(*harness.server, 2147483648ULL);
    assert(returned);
}

class BufferedPublicationHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        if (point != Point::kBeforeBufferedStatementPublication) return;
        std::unique_lock lock(mutex_);
        entered_ = true; changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(5), [&] { return entered_; }));
    }
    void Release() { { std::lock_guard lock(mutex_); released_ = true; } changed_.notify_all(); }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_ = false, released_ = false;
};
void TestKilledBufferedStatementCannotPublish() {
    BufferedPublicationHook hook;
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("kill-buffered-publication", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { BufferedPublicationHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient target("127.0.0.1", harness.port); target.SetReadDeadline(std::chrono::seconds(10)); target.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(target).at("connection_id"));
    RawClient controller("127.0.0.1", harness.port); controller.SetReadDeadline(std::chrono::seconds(10)); controller.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    target.SendBytes("PING\r\nSET BLOCK 0 0 IN default bits = b'1000'\r\n");
    hook.Wait();
    assert(target.ReadLine() == "+PONG\r\n");
    controller.SendLine("KILL CONNECTION " + std::to_string(id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    hook.Release();
    assert(target.ReadLine() == "-ERR CANCELLED applied=false reason=connection_killed connection killed before the statement commit decision\r\n");
    assert(target.WaitForClose(std::chrono::seconds(5)) && target.Received().empty());
    auto lease = harness.catalog->Require("default")->Acquire();
    assert(!lease->store().GetBlock(0, 0));
}

class BufferedWorkerHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override { if (point == Point::kBeforeWorkerHandle) ++turns; }
    std::atomic<std::size_t> turns{0U};
};

void TestBufferedRequestsRetainWorker() {
    BufferedWorkerHook hook;
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("buffered-worker", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient client("127.0.0.1", harness.port); client.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendBytes("SET BLOCK 0 0 IN default bits = $1\r\n$1\r\n\x01\r\nPING\r\nPING\r\n");
    (void)ReadVersion(client);
    assert(client.ReadLine() == "+PONG\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    assert(hook.turns.load() == 1U);
}

void TestOnlineIndexBuildLeavesSingleWorkerAvailable() {
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    ServerHarness harness("online-index-one-worker", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient creator("127.0.0.1", harness.port);
    creator.Hello();
    RawClient other("127.0.0.1", harness.port);
    other.Hello();
    other.SendLine("ENABLE FEATURE 'secondary_indexes'");
    assert(other.ReadLine() == "+OK\r\n");
    other.SendLine("CREATE TABLE t (n u16) CHUNK 4 x 4");
    assert(other.ReadLine() == "+OK\r\n");
    other.SendLine("SET BLOCK 0 0 IN t n = 7");
    (void)ReadVersion(other);

    std::mutex mutex;
    std::condition_variable_any cancelled;
    std::promise<void> scanned;
    auto reached = scanned.get_future();
    const chunkdb::IndexBuildTestHook hook = [&](chunkdb::IndexBuildTestPoint point, std::stop_token stop) {
        if (point != chunkdb::IndexBuildTestPoint::kAfterChunk) return;
        scanned.set_value();
        std::unique_lock lock(mutex);
        (void)cancelled.wait(lock, stop, [] { return false; });
    };
    chunkdb::SetIndexBuildHookForTests(&hook);
    creator.SendBytes("PING\r\nCREATE INDEX idx ON t (n)\r\nPING\r\n");
    assert(creator.ReadLine() == "+PONG\r\n");
    assert(reached.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    other.SendLine("GET BLOCK 0 0 FROM t COLUMNS n");
    assert(other.ReadLine() == "*1\r\n" && other.ReadLine() == ":7\r\n");
    other.SendLine("SET BLOCK 4 0 IN t n = 9");
    (void)ReadVersion(other);
    other.SendLine("DROP INDEX idx ON t");
    assert(other.ReadLine() == "+OK\r\n");
    assert(creator.ReadLine().starts_with("-ERR INVALID_ARGUMENT reason=index_build_cancelled "));
    assert(creator.ReadLine() == "+PONG\r\n");
    chunkdb::SetIndexBuildHookForTests(nullptr);
    assert(harness.catalog->Require("t")->Info().indexes.empty());
}

class IdleDispatchFailureHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        if (point == Point::kBeforeResumedClientQueue && !failed_.exchange(true)) {
            reached_.set_value();
            throw std::bad_alloc();
        }
    }
    void Wait() {
        auto reached = reached_.get_future();
        assert(reached.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    }
  private:
    std::atomic<bool> failed_{false};
    std::promise<void> reached_;
};

// A failure while one connection is dispatched closes that connection only.
void TestIdleDispatchFailureClosesItsConnection() {
    IdleDispatchFailureHook failure;
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    ServerHarness harness("idle-dispatch-failure", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient first("127.0.0.1", harness.port);
    first.Hello();
    RawClient second("127.0.0.1", harness.port);
    second.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &failure);
    first.SendLine("PING");
    failure.Wait();
    assert(first.WaitForClose(std::chrono::seconds(10)));
    assert(first.Received().empty());
    second.SendLine("PING");
    assert(second.ReadLine() == "+PONG\r\n");
    RawClient third("127.0.0.1", harness.port);
    third.Hello();
}

// Throws `Error` once, from the I/O thread, when it reads a client.
template <typename Error>
class ClientReadFailureHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        if (point == Point::kBeforeClientRead && !failed_.exchange(true)) throw Error();
    }
  private:
    std::atomic<bool> failed_{false};
};

struct InjectedOutOfRange : std::out_of_range {
    InjectedOutOfRange() : std::out_of_range("injected out of range") {}
};

// Any exception while the I/O thread serves one connection closes that
// connection without a reply; the others and the listener keep working.
template <typename Error>
void CheckClientReadFailureClosesItsConnection() {
    ClientReadFailureHook<Error> failure;
    ServerHarness harness("client-read-failure", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient first("127.0.0.1", harness.port);
    first.Hello();
    RawClient second("127.0.0.1", harness.port);
    second.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &failure);
    first.SendLine("PING");
    assert(first.WaitForClose(std::chrono::seconds(10)));
    assert(first.Received().empty());
    second.SendLine("PING");
    assert(second.ReadLine() == "+PONG\r\n");
    RawClient third("127.0.0.1", harness.port);
    third.Hello();
}

void TestClientReadFailureClosesItsConnection() {
    CheckClientReadFailureClosesItsConnection<std::bad_alloc>();
    CheckClientReadFailureClosesItsConnection<InjectedOutOfRange>();
    CheckClientReadFailureClosesItsConnection<std::bad_function_call>();
}

class IdleQueuePressureHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t value) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforeWorkerHandle && !entered_) {
            entered_ = true;
            changed_.notify_all();
            report_("statement worker: held before handling request");
            changed_.wait(lock, [&] { return released_; });
            report_("statement worker: resumed handling request");
        }
        if (point == Point::kIdleQueueBackpressure) {
            assert(value == 1U);
            backpressure_ = true;
            changed_.notify_all();
        }
    }
    void WaitWorker() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return entered_; }));
    }
    void WaitBackpressure() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return backpressure_; }));
    }
    void Release() {
        { std::lock_guard lock(mutex_); released_ = true; }
        changed_.notify_all();
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_ = false, released_ = false, backpressure_ = false;
    const std::function<void(std::string_view)> report_ = chunkdb::test::FeedPhaseWatchdog::Reporter();
};

void FreezeUserAdmission(ServerHarness& harness) {
    harness.server->Stop();
    harness.JoinStopped();
    harness.saved_engine_config.users = std::make_shared<chunkdb::UserRegistry>(harness.data_dir, std::nullopt,
        std::array<std::uint8_t, 32>{}, false, [] { return chunkdb::UserAdmissionTime{}; });
    harness.Restart();
}

class RateQueueHook : public IdleQueuePressureHook {
  public:
    void SetTarget(std::uint64_t target) { target_ = target; }
    void Run(Point point, std::size_t value) override {
        IdleQueuePressureHook::Run(point, value);
        if (point == Point::kAfterStatementQueued && value == target_) {
            { std::lock_guard lock(mutex_); queued_ = true; }
            changed_.notify_all();
        }
    }
    void WaitQueued() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return queued_; }));
    }
  private:
    std::uint64_t target_ = 0U;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool queued_ = false;
};

void TestKillQueuedWriteReplies() {
    RateQueueHook hook;
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("kill-queued-write", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { RateQueueHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient worker("127.0.0.1", harness.port); worker.Hello();
    RawClient target("127.0.0.1", harness.port); target.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(target).at("connection_id"));
    RawClient controller("127.0.0.1", harness.port); controller.Hello();
    hook.SetTarget(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    target.SendBytes("SET BLOCK 0 0 IN default bits = b'1000'\r\nPING\r\n");
    hook.WaitQueued();
    controller.SendLine("KILL CONNECTION " + std::to_string(id));
    assert(controller.ReadReply() == "%1\r\n$6\r\nkilled\r\n#t\r\n");
    assert(target.ReadLine() == "-ERR CANCELLED applied=false reason=connection_killed connection killed before the statement commit decision\r\n");
    assert(target.WaitForClose(std::chrono::seconds(5)) && target.Received().empty());
    hook.Release();
    assert(worker.ReadLine() == "+PONG\r\n");
    controller.SendLine("GET BLOCK 0 0 FROM default");
    assert(controller.ReadLine() == "_\r\n");
}

void TestKillRunningWriteReplies() {
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("kill-running-write", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient controller("127.0.0.1", harness.port); controller.Hello();
    controller.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
    const auto version = ReadVersion(controller);
    RawClient target("127.0.0.1", harness.port); target.SendLine("HELLO 3");
    const auto id = ReadHelloReply(target).at("connection_id");
    auto lease = harness.catalog->Require("default")->Acquire();
    auto& store = lease->store();
    store.ArmConditionalMutationPauseForTests(chunkdb::ConditionalMutationPausePoint::kBeforeWalAppend);
    struct Resume { chunkdb::ChunkStore& store; ~Resume() { store.ResumeConditionalMutationForTests(); } } resume{store};
    const auto form = ChunkFormOf(std::string("\x01\0", 2U), std::string("\x02", 1U) + std::string(7U, '\0'));
    target.SendBytes("SET CHUNK 0 0 IN default $1 IF VERSION " + std::to_string(version) + "\r\n" + Frame(form) + "PING\r\n");
    assert(store.WaitForConditionalMutationPauseForTests());
    controller.SendLine("KILL CONNECTION " + id);
    assert(controller.ReadReply() == "%1\r\n$6\r\nkilled\r\n#t\r\n");
    store.ResumeConditionalMutationForTests();
    assert(target.ReadLine() == "-ERR CANCELLED applied=false reason=connection_killed connection killed before the statement commit decision\r\n");
    assert(target.WaitForClose(std::chrono::seconds(5)) && target.Received().empty());
    assert(store.GetBlockBits(0, 0) == "1000");
}

void TestConnectionListingTrimsStatementWhitespace() {
    RateQueueHook hook;
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("connection-listing-whitespace", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { RateQueueHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient worker("127.0.0.1", harness.port); worker.Hello();
    RawClient target("127.0.0.1", harness.port); target.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(target).at("connection_id"));
    RawClient controller("127.0.0.1", harness.port); controller.Hello();
    hook.SetTarget(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    target.SendLine("  \tPING"); hook.WaitQueued();
    controller.SendLine("SHOW CONNECTIONS");
    const auto listing = controller.ReadReply();
    const auto at = listing.find("$2\r\nid\r\n:" + std::to_string(id) + "\r\n");
    assert(at != std::string::npos);
    const auto end = listing.find("%6\r\n", at);
    const auto entry = listing.substr(at, end == std::string::npos ? std::string::npos : end - at);
    assert(entry.find("$5\r\nstate\r\n$6\r\nqueued\r\n") != std::string::npos);
    assert(entry.find("$9\r\nstatement\r\n$4\r\nPING\r\n$8\r\nprogress\r\n_\r\n") != std::string::npos);
    hook.Release();
    assert(worker.ReadLine() == "+PONG\r\n" && target.ReadLine() == "+PONG\r\n");
}

// MONITOR lists every user's connections and controls none of them; a user
// without it lists only its own.
void TestMonitorListsConnectionsWithoutControl() {
    ServerHarness harness("monitor-connections", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = true}, BaseServerConfig());
    RawClient admin("127.0.0.1", harness.port); admin.SetReadDeadline(std::chrono::seconds(15)); admin.Login();
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = chunkdb::scram::FormatVerifier(chunkdb::test::PrepareLoginVerifier("pw", salt, chunkdb::scram::kMinIterations));
    for (const std::string name : {"mon", "bot"}) {
        admin.SendLine("CREATE USER " + name + " VERIFIER '" + verifier + "'");
        assert(admin.ReadLine() == "+OK\r\n");
    }
    admin.SendLine("GRANT MONITOR ON * TO mon");
    assert(admin.ReadLine() == "+OK\r\n");
    RawClient bot("127.0.0.1", harness.port); bot.SetReadDeadline(std::chrono::seconds(15));
    std::uint64_t bot_id = 0U;
    assert(LoginReply(bot, "bot", "pw", &bot_id) == "%15\r\n" && bot_id != 0U);
    RawClient mon("127.0.0.1", harness.port); mon.SetReadDeadline(std::chrono::seconds(15));
    std::uint64_t mon_id = 0U;
    assert(LoginReply(mon, "mon", "pw", &mon_id) == "%15\r\n" && mon_id != 0U);
    const auto entry = [](std::uint64_t id) { return "$2\r\nid\r\n:" + std::to_string(id) + "\r\n"; };

    mon.SendLine("SHOW CONNECTIONS");
    const auto listing = mon.ReadReply();
    assert(listing.find(entry(bot_id)) != std::string::npos && listing.find(entry(mon_id)) != std::string::npos);
    bot.SendLine("SHOW CONNECTIONS");
    const auto own = bot.ReadReply();
    assert(own.find(entry(bot_id)) != std::string::npos && own.find(entry(mon_id)) == std::string::npos);

    mon.SendLine("CANCEL " + std::to_string(bot_id));
    assert(mon.ReadReply() == "%1\r\n$9\r\ncancelled\r\n#f\r\n");
    mon.SendLine("KILL CONNECTION " + std::to_string(bot_id));
    assert(mon.ReadReply() == "%1\r\n$6\r\nkilled\r\n#f\r\n");
    bot.SendLine("PING");
    assert(bot.ReadLine() == "+PONG\r\n");
    bot.SendBytes("KILL CONNECTION " + std::to_string(bot_id) + "\r\nPING\r\n");
    assert(bot.ReadReply() == "%2\r\n$6\r\nkilled\r\n#t\r\n$6\r\nreason\r\n$9\r\nself_kill\r\n");
    assert(bot.WaitForClose(std::chrono::seconds(5)) && bot.Received().empty());
}

class ShutdownPublicationHook : public RateQueueHook {
  public:
    void Run(Point point, std::size_t value) override {
        RateQueueHook::Run(point, value);
        std::unique_lock lock(mutex_);
        if (point == Point::kAfterRunningStopPublication && value != 0U) {
            stop_published_ = true; changed_.notify_all();
            changed_.wait(lock, [&] { return stop_released_; });
        } else if (point == Point::kBeforeQueuedStopScan && idle_scan_armed_) {
            idle_scan_entered_ = true; changed_.notify_all();
            changed_.wait(lock, [&] { return idle_scan_released_; });
        } else if (point == Point::kBeforeWorkerJoin) {
            // JoinWorkers joins IdleIo before reaching this hook.
            idle_io_joined_ = true; changed_.notify_all();
        }
    }
    void ArmIdleScan() { std::lock_guard lock(mutex_); idle_scan_armed_ = true; }
    void WaitIdleScan() { Wait(idle_scan_entered_); }
    void WaitPublication() { Wait(stop_published_); }
    void WaitIdleIoJoined() { Wait(idle_io_joined_); }
    void ReleaseIdleScan() {
        { std::lock_guard lock(mutex_); idle_scan_released_ = true; }
        changed_.notify_all();
    }
    void Release() {
        {
            std::lock_guard lock(mutex_);
            stop_released_ = true;
            idle_scan_released_ = true;
        }
        changed_.notify_all();
        RateQueueHook::Release();
    }
  private:
    void Wait(const bool& reached) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return reached; }));
    }
    std::mutex mutex_;
    std::condition_variable changed_;
    bool stop_published_ = false, stop_released_ = false;
    bool idle_scan_armed_ = false, idle_scan_entered_ = false, idle_scan_released_ = false;
    bool idle_io_joined_ = false;
};

void CheckStopPublicationGap(bool hold_idle_io) {
    ShutdownPublicationHook hook;
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("stop-publication-gap", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient worker("127.0.0.1", harness.port); worker.Hello();
    RawClient target("127.0.0.1", harness.port); target.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(target).at("connection_id"));
    std::future<void> stopping;
    struct Release { ShutdownPublicationHook& hook; ~Release() { hook.Release(); } } release{hook};
    hook.SetTarget(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    target.SendLine("PING"); hook.WaitQueued();
    if (hold_idle_io) {
        hook.ArmIdleScan();
        chunkdb::FeedDeliveryTestAccess::WakeTransport(*harness.server);
        hook.WaitIdleScan();
    }
    stopping = std::async(std::launch::async, [&] { harness.server->Stop(); });
    hook.WaitPublication();
    chunkdb::FeedDeliveryTestAccess::WakeTransport(*harness.server);
    assert(target.WaitForClose(std::chrono::seconds(10)));
    if (hold_idle_io) {
        // Run can shut down the socket while the idle owner is still held.
        assert(target.Received().empty());
        assert(chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
        hook.ReleaseIdleScan();
    }
    hook.WaitIdleIoJoined();
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
    hook.Release();
    stopping.get();
    harness.JoinStopped();
}

void TestStopPublicationGapClosesQueuedOwner() {
    CheckStopPublicationGap(false);
}

void TestStopPeerClosePrecedesQueuedOwnerRelease() {
    CheckStopPublicationGap(true);
}

void TestRawClientCloseChecksReceiveErrors() {
#ifdef _WIN32
    constexpr int interrupted = WSAEINTR;
    constexpr int reset = WSAECONNRESET;
    constexpr int unexpected = WSAENOTSOCK;
#else
    constexpr int interrupted = EINTR;
    constexpr int reset = ECONNRESET;
    constexpr int unexpected = EBADF;
#endif
    std::string pending;
    const auto wait = [&](const auto& errors) {
        std::size_t attempts = 0U;
        const bool closed = WaitForPeerClose(std::chrono::seconds(10), pending, [&](auto&) {
            const int error = errors.at(attempts++);
            return std::pair{error == 0 ? 0 : -1, error};
        });
        assert(attempts == errors.size());
        return closed;
    };
    assert(wait(std::array{interrupted, 0}));
    assert(wait(std::array{reset}));
    assert(!wait(std::array{unexpected}));
}

void TestQueuedCancellationConsumesUserRate() {
    RateQueueHook hook;
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("queue-cancel-rate", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = true}, config);
    FreezeUserAdmission(harness);
    RawClient worker("127.0.0.1", harness.port); worker.Login();
    RawClient target("127.0.0.1", harness.port); target.SetReadDeadline(std::chrono::seconds(10));
    std::uint64_t id = 0U;
    assert(LoginReply(target, kAdminUser, kAdminPassword, &id) == "%15\r\n");
    assert(id != 0U);
    RawClient controller("127.0.0.1", harness.port); controller.Login();
    hook.SetTarget(id);
    struct Release { RateQueueHook& hook; ~Release() { hook.Release(); } } release{hook};
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    harness.saved_engine_config.users->SetLimits(kAdminUser, std::nullopt, 1U);
    target.SendLine("PING"); hook.WaitQueued();
    controller.SendLine("CANCEL " + std::to_string(id));
    assert(controller.ReadLine() == "%1\r\n");
    assert(controller.ReadLine() == "$9\r\n");
    assert(controller.ReadLine() == "cancelled\r\n");
    assert(controller.ReadLine() == "#t\r\n");
    assert(target.ReadLine().starts_with("-ERR CANCELLED applied=false"));
    target.SendLine("PING");
    assert(target.ReadLine().starts_with("-ERR RATE_LIMITED reason=statements_per_sec"));
    hook.Release();
    assert(worker.ReadLine() == "+PONG\r\n");
}

class RateFeedPressureHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t bytes) override {
        if (point == Point::kAfterFeedReplyQueue) assert(bytes <= 512U);
        if (point == Point::kFeedInputBackpressure) {
            { std::lock_guard lock(mutex_); paused_ = true; }
            changed_.notify_all();
        }
    }
    void WaitPaused() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return paused_; }));
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool paused_ = false;
};

void TestOrdinaryWatchRateRepliesAreBounded() {
    RateFeedPressureHook hook;
    auto config = BaseServerConfig(); config.feed_buffer_bytes = 512U; config.max_watches = 1U;
    ServerHarness harness("watch-rate-bound", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = true}, config);
    FreezeUserAdmission(harness);
    RawClient watch("127.0.0.1", harness.port); watch.Login();
    RawClient caller("127.0.0.1", harness.port); caller.Login();
    caller.SendLine("ALTER TABLE default SET feed_buffer_bytes = 512");
    assert(caller.ReadLine() == "+OK\r\n");
    watch.SendLine("WATCH default");
    assert(watch.ReadReply().starts_with('%'));
    harness.saved_engine_config.users->SetLimits(kAdminUser, std::nullopt, 1U);
    caller.SendLine("PING"); assert(caller.ReadLine() == "+PONG\r\n");
    chunkdb::FeedDeliveryTestAccess::SetHook(*harness.server, &hook);
    std::string flood;
    for (std::size_t i = 0U; i < 64U; ++i) flood += "UNWATCH\r\n";
    watch.SendBytes(flood);
    hook.WaitPaused();
}

void TestIdleDispatchRespectsQueueCredit() {
    IdleQueuePressureHook hook;
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    config.max_pending_clients = 1U;
    ServerHarness harness("idle-dispatch-credit", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { IdleQueuePressureHook& hook; ~Release() { hook.Release(); } } release{hook};
    // Its first statement is dispatched; a later one would be read by the
    // worker that answered the previous one.
    RawClient worker("127.0.0.1", harness.port);
    worker.Hello();
    std::vector<std::unique_ptr<RawClient>> idle;
    for (std::size_t i = 0U; i < 3U; ++i) {
        auto client = std::make_unique<RawClient>("127.0.0.1", harness.port);
        client->SetReadDeadline(std::chrono::seconds(20));
        client->Hello();
        idle.push_back(std::move(client));
    }
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING");
    hook.WaitWorker();
    for (const auto& client : idle) client->SendLine("PING");
    hook.WaitBackpressure();
    hook.Release();
    assert(worker.ReadLine() == "+PONG\r\n");
    for (const auto& client : idle) assert(client->ReadLine() == "+PONG\r\n");
}

// Synchronizes with a worker just before it publishes an idle handoff.
class WorkerHandoffHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t value) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforeWorkerIdleHandoff) {
            ++handoffs_[value];
            if (value == hold_handoff_ && !handoff_held_) {
                handoff_held_ = true;
                changed_.notify_all();
                changed_.wait(lock, [&] { return handoff_released_; });
            }
        }
        if (point == Point::kBeforeWorkerReceive && value == hold_receive_ && !receive_held_) {
            receive_held_ = true;
            changed_.notify_all();
            changed_.wait(lock, [&] { return receive_released_; });
        }
        if (point == Point::kBeforeInputDeadlineService && value == hold_deadline_) {
            deadline_held_ = true;
            changed_.notify_all();
            changed_.wait(lock, [&] { return deadline_released_; });
        }
        if (point == Point::kAfterStatementQueued) ++queued_[value];
        if (point == Point::kAfterRunningStopPublication) ++stop_publications_;
        changed_.notify_all();
    }
    void HoldHandoff(std::uint64_t id) { std::lock_guard lock(mutex_); hold_handoff_ = id; }
    void WaitHandoff(std::uint64_t id) { Wait([&] { return handoffs_[id] != 0U; }); }
    void WaitHandoffHeld() { Wait([&] { return handoff_held_; }); }
    void ReleaseHandoff() { { std::lock_guard lock(mutex_); handoff_released_ = true; } changed_.notify_all(); }
    void HoldReceive(std::uint64_t id) { std::lock_guard lock(mutex_); hold_receive_ = id; }
    void WaitReceiveHeld() { Wait([&] { return receive_held_; }); }
    void ReleaseReceive() { { std::lock_guard lock(mutex_); receive_released_ = true; } changed_.notify_all(); }
    void HoldDeadline(std::uint64_t id) { std::lock_guard lock(mutex_); hold_deadline_ = id; }
    void WaitDeadlineHeld() { Wait([&] { return deadline_held_; }); }
    void ReleaseDeadline() { { std::lock_guard lock(mutex_); deadline_released_ = true; } changed_.notify_all(); }
    void WaitQueued(std::uint64_t id) { Wait([&] { return queued_[id] != 0U; }); }
    std::size_t Queued(std::uint64_t id) { std::lock_guard lock(mutex_); return queued_[id]; }
    void WaitStopPublished() { Wait([&] { return stop_publications_ != 0U; }); }
    void Release() { ReleaseHandoff(); ReleaseReceive(); ReleaseDeadline(); }
  private:
    template <typename Predicate> void Wait(Predicate predicate) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), predicate));
    }
    std::mutex mutex_;
    std::condition_variable changed_;
    std::unordered_map<std::uint64_t, std::size_t> handoffs_, queued_;
    std::uint64_t hold_handoff_ = 0U, hold_receive_ = 0U;
    std::uint64_t hold_deadline_ = 0U;
    std::size_t stop_publications_ = 0U;
    bool handoff_held_ = false, handoff_released_ = false;
    bool receive_held_ = false, receive_released_ = false;
    bool deadline_held_ = false, deadline_released_ = false;
};

chunkdb::ServerConfig OneWorkerConfig() {
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    config.idle_connection_timeout_ms = 120000U; // Longer than every wait below.
    return config;
}

std::uint64_t HelloId(RawClient& client) {
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3");
    return std::stoull(ReadHelloReply(client).at("connection_id"));
}

void TestRequestTimingInputOwners() {
    WorkerHandoffHook hook;
    auto config = OneWorkerConfig();
    config.request_timing = std::make_shared<chunkdb::ServerRequestTiming>();
    ServerHarness harness("request-timing-input-owners", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
#ifdef _WIN32
    constexpr std::size_t requests = 2U;
#else
    constexpr std::size_t requests = 3U;
    hook.HoldReceive(id);
#endif
    const auto timing = std::make_shared<chunkdb::RequestTimingConnection>(0U, requests, 1U);
    config.request_timing->Register(id, timing);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
#ifndef _WIN32
    hook.WaitReceiveHeld();
    client.SendLine("PING");
    const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*harness.server, id);
    assert(connection);
    assert(chunkdb::server_detail::WaitForSocketReady(connection->socket, true, false, std::chrono::seconds(5), nullptr) ==
        chunkdb::server_detail::SocketWaitResult::kReady);
    hook.ReleaseReceive();
    assert(client.ReadLine() == "+PONG\r\n");
#endif
    // Wait for the worker to park before issuing the last request.
    hook.WaitHandoff(id);
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");

    const auto samples = timing->Take(std::chrono::seconds(5));
    assert(samples.size() == requests);
    assert(samples.front().polled && samples.back().polled);
#ifndef _WIN32
    assert(!samples[1].polled);
#endif
    assert(hook.Queued(id) == 2U);
    for (const auto& sample : samples) {
        assert(sample.input && sample.parsed && sample.executing && sample.built && sample.written);
        assert(*sample.input <= *sample.parsed && *sample.parsed <= *sample.executing &&
            *sample.executing <= *sample.built && *sample.built <= *sample.written);
    }
    assert(samples.back().dispatched && samples.back().worker_took && samples.back().worker_started);
    assert(*samples.back().dispatched <= *samples.back().worker_took &&
        *samples.back().worker_took <= *samples.back().worker_started);
    const auto& before_park = samples[samples.size() - 2U];
    assert(before_park.reply_drained && before_park.handback_published && before_park.input_armed);
    assert(*before_park.written <= *before_park.reply_drained && *before_park.reply_drained <= *before_park.handback_published &&
        *before_park.handback_published <= *before_park.input_armed && *before_park.input_armed <= *samples.back().input);
}

// KILL closes a parked connection before its idle deadline.
void TestKillClosesParkedConnection() {
    WorkerHandoffHook hook;
    ServerHarness harness("kill-parked-connection", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    RawClient target("127.0.0.1", harness.port);
    const auto id = HelloId(target);
    RawClient controller("127.0.0.1", harness.port);
    controller.SetReadDeadline(std::chrono::seconds(10)); controller.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    target.SendLine("PING"); assert(target.ReadLine() == "+PONG\r\n");
    hook.WaitHandoff(id);
    controller.SendLine("KILL CONNECTION " + std::to_string(id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    assert(target.WaitForClose(std::chrono::seconds(5)));
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
    controller.SendLine("PING"); assert(controller.ReadLine() == "+PONG\r\n");
}

// The original idle deadline still closes the connection after handoff.
void TestIdleHandoffKeepsIdleDeadline() {
    WorkerHandoffHook hook;
    auto config = OneWorkerConfig();
    config.idle_connection_timeout_ms = 300U;
    ServerHarness harness("idle-handoff-deadline", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    // The idle deadline starts when the reply is written, after this.
    const auto sent = std::chrono::steady_clock::now();
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitHandoff(id);
    assert(client.WaitForClose(std::chrono::seconds(10)));
    assert(std::chrono::steady_clock::now() - sent >= std::chrono::milliseconds(300));
    RawClient next("127.0.0.1", harness.port);
    (void)HelloId(next);
    next.SendLine("PING"); assert(next.ReadLine() == "+PONG\r\n");
}

// A timer-only wake closes a registered idle socket even when a write
// becomes readable before the reactor serves the deadline.
void TestRegisteredIdleDeadlineRejectsLateWrite() {
    WorkerHandoffHook hook;
    auto config = OneWorkerConfig();
    config.idle_connection_timeout_ms = 1000U;
    ServerHarness harness("registered-idle-deadline", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    hook.HoldDeadline(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitHandoff(id);
    hook.WaitDeadlineHeld();
    const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*harness.server, id);
    assert(!connection->input_deadline && !connection->read_ready);
    client.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
    assert(chunkdb::server_detail::WaitForSocketReady(connection->socket, true, false, std::chrono::seconds(5), nullptr) ==
        chunkdb::server_detail::SocketWaitResult::kReady);
    hook.ReleaseDeadline();
    assert(client.WaitForClose(std::chrono::seconds(5)) && client.Received().empty());
    assert(hook.Queued(id) == 1U);
    const auto lease = harness.catalog->Require("default")->Acquire();
    assert(lease && !lease->store().GetBlock(0, 0));
}

#ifndef _WIN32
// Preserve the deadline started by a partial read on the kept worker.
void TestPartialInputExpiresAfterIdleHandoff() {
    struct PartialInputHook final : WorkerHandoffHook {
        chunkdb::ChunkServer* server = nullptr;
        std::uint64_t id = 0U;
        std::atomic<bool> observed_read{false};
        std::thread::id receiver{};
        std::promise<Clock::time_point> received_deadline, expired_deadline;

        Clock::time_point InputDeadline() const {
            const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*server, id);
            assert(connection->input_deadline);
            return *connection->input_deadline;
        }
        void Run(Point point, std::size_t value) override {
            if (point == Point::kBeforeWorkerReceive && value == id) receiver = std::this_thread::get_id();
            WorkerHandoffHook::Run(point, value);
            if (point == Point::kAfterClientRead && value == 2U && !observed_read.exchange(true)) {
                assert(std::this_thread::get_id() == receiver);
                received_deadline.set_value(InputDeadline());
            }
            if (point == Point::kBeforeInputDeadlineService && value == id)
                expired_deadline.set_value(InputDeadline());
        }
    } hook;
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    auto config = OneWorkerConfig();
    config.client_io_timeout_ms = 2000U;
    ServerHarness harness("idle-handoff-partial-input", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient slow("127.0.0.1", harness.port);
    const auto id = HelloId(slow);
    RawClient other("127.0.0.1", harness.port);
    (void)HelloId(other);
    hook.server = harness.server.get();
    hook.id = id;
    hook.HoldReceive(id);
    auto received_deadline = hook.received_deadline.get_future();
    auto expired_deadline = hook.expired_deadline.get_future();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    slow.SendLine("PING"); assert(slow.ReadLine() == "+PONG\r\n");
    hook.WaitReceiveHeld();
    slow.SendBytes("PI");
    const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*harness.server, id);
    assert(chunkdb::server_detail::WaitForSocketReady(connection->socket, true, false, std::chrono::seconds(5), nullptr) ==
        chunkdb::server_detail::SocketWaitResult::kReady);
    hook.ReleaseReceive();
    assert(received_deadline.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    other.SendLine("PING"); assert(other.ReadLine() == "+PONG\r\n");
    assert(expired_deadline.wait_for(std::chrono::seconds(0)) == std::future_status::timeout);
    assert(expired_deadline.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    assert(expired_deadline.get() == received_deadline.get());
    assert(slow.WaitForClose(std::chrono::seconds(10)));
    assert(slow.Received().empty());
    assert(hook.Queued(id) == 1U);
    assert(logs.WaitContains("request line deadline exceeded", std::chrono::seconds(5)));
}
#endif

// Shutdown closes an idle connection after its worker has handed it off.
void TestStopClosesParkedConnection() {
    WorkerHandoffHook hook;
    ServerHarness harness("stop-parked-connection", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitHandoff(id);
    harness.server->Stop();
    harness.JoinStopped();
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
    assert(client.WaitForClose(std::chrono::seconds(5)));
}

// A FLUSH WAL whose barrier runs on a shared maintenance worker when the
// server stops ends before the server's workers are joined, and the stopped
// server leaves the maintenance workers to the catalog that owns them.
void TestStopDuringPooledWalBarrier() {
    auto store_config = BaseStoreConfig();
    store_config.background_maintenance = true;
    ServerHarness harness("stop-pooled-barrier", store_config,
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    client.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
    assert(client.ReadLine().starts_with(":"));
    auto lease = harness.catalog->Require("default")->Acquire();
    assert(lease);
    auto& store = lease->store();
    store.ArmBarrierBeforeSyncPauseForTests();
    struct Resume {
        chunkdb::ChunkStore& store;
        ~Resume() { store.ResumeBarrierBeforeSyncForTests(); }
    } resume{store};
    client.SendLine("FLUSH WAL");
    assert(store.WaitForBarrierBeforeSyncForTests());
    harness.server->Stop();
    auto stopped = std::async(std::launch::async, [&] { harness.JoinStopped(); });
    assert(stopped.wait_for(std::chrono::milliseconds(200)) == std::future_status::timeout);
    store.ResumeBarrierBeforeSyncForTests();
    assert(stopped.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    stopped.get();
    // The barrier ended; the shutdown may have closed the connection first.
    try {
        const auto reply = client.ReadLine();
        assert(reply == "+OK\r\n" || reply.starts_with("-ERR CANCELLED"));
    } catch (const std::runtime_error&) {}
    store.SetBlockBits(1, 0, "0100");
    lease.reset();
    harness.catalog->WalBarrier();
}

// A queued request can take the worker after it publishes an idle handoff.
void TestQueuedRequestDuringIdleHandoff() {
    WorkerHandoffHook hook;
    ServerHarness harness("queue-during-idle-handoff", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient first("127.0.0.1", harness.port);
    const auto first_id = HelloId(first);
    RawClient second("127.0.0.1", harness.port);
    const auto second_id = HelloId(second);
    hook.HoldHandoff(first_id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    first.SendLine("PING"); assert(first.ReadLine() == "+PONG\r\n");
    hook.WaitHandoffHeld();
    second.SendLine("PING");
    hook.WaitQueued(second_id);
    hook.ReleaseHandoff();
    assert(second.ReadLine() == "+PONG\r\n");
    first.SendLine("PING"); assert(first.ReadLine() == "+PONG\r\n");
}

// A KILL published while ownership is in transit is seen at adoption.
void TestKillDuringIdleHandoff() {
    WorkerHandoffHook hook;
    ServerHarness harness("kill-during-idle-handoff", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient target("127.0.0.1", harness.port);
    const auto id = HelloId(target);
    RawClient controller("127.0.0.1", harness.port);
    controller.SetReadDeadline(std::chrono::seconds(10)); controller.Hello();
    hook.HoldHandoff(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    target.SendLine("PING"); assert(target.ReadLine() == "+PONG\r\n");
    hook.WaitHandoffHeld();
    controller.SendLine("KILL CONNECTION " + std::to_string(id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    hook.ReleaseHandoff();
    assert(target.WaitForClose(std::chrono::seconds(5)));
    controller.SendLine("PING"); assert(controller.ReadLine() == "+PONG\r\n");
}

// Stop during handoff still closes the socket and retires its record.
void TestStopDuringIdleHandoff() {
    WorkerHandoffHook hook;
    ServerHarness harness("stop-during-idle-handoff", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    hook.HoldHandoff(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitHandoffHeld();
    auto stopping = std::async(std::launch::async, [&] { harness.server->Stop(); });
    hook.WaitStopPublished();
    hook.ReleaseHandoff();
    assert(stopping.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
    stopping.get();
    harness.JoinStopped();
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
    assert(client.WaitForClose(std::chrono::seconds(5)));
}

// Readable input wins over the idle deadline when the I/O owner adopts
// a connection after the deadline fell due.
void TestRequestAtIdleDeadlineIsServed() {
    WorkerHandoffHook hook;
    auto config = OneWorkerConfig();
    config.idle_connection_timeout_ms = 300U;
    ServerHarness harness("request-at-idle-deadline", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    hook.HoldHandoff(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    // The reply was written, and its idle deadline set, before it was read.
    const auto expired = std::chrono::steady_clock::now() + std::chrono::milliseconds(400);
    hook.WaitHandoffHeld();
    client.SendLine("PING");
    std::mutex deadline_mutex;
    std::condition_variable deadline_wait;
    std::unique_lock deadline_lock(deadline_mutex);
    (void)deadline_wait.wait_until(deadline_lock, expired, [] { return false; });
    hook.ReleaseHandoff();
    assert(client.ReadLine() == "+PONG\r\n");
}

// Holds a named migration after it is prepared, before its decision.
class PreparedMigrationPause : public chunkdb::MigrationTestHook {
  public:
    void Run(Point point, std::string_view) override {
        if (point != Point::kPrepared) return;
        std::unique_lock lock(mutex_);
        entered_ = true;
        changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return entered_; }));
    }
    void Release() { { std::lock_guard lock(mutex_); released_ = true; } changed_.notify_all(); }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_ = false, released_ = false;
};

// A statement dispatched after an idle handoff is cancellable before its
// decision and leaves its connection usable.
void TestCancelStatementAfterIdleHandoff() {
    WorkerHandoffHook hook;
    PreparedMigrationPause pause;
    ServerHarness harness("cancel-after-idle-handoff", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release {
        ServerHarness& harness; PreparedMigrationPause& pause; WorkerHandoffHook& hook;
        ~Release() { pause.Release(); hook.Release(); harness.catalog->SetMigrationTestHook(nullptr); }
    } release{harness, pause, hook};
    RawClient target("127.0.0.1", harness.port);
    const auto id = HelloId(target);
    RawClient controller("127.0.0.1", harness.port);
    controller.SetReadDeadline(std::chrono::seconds(10)); controller.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    target.SendLine("PING"); assert(target.ReadLine() == "+PONG\r\n");
    hook.WaitHandoff(id);
    harness.catalog->SetMigrationTestHook(&pause);
    const auto queued = hook.Queued(id);
    target.SendLine("MIGRATE 'add_light' ALTER TABLE default ADD COLUMN light u8 NULL");
    pause.Wait();
    assert(hook.Queued(id) == queued + 1U);
    controller.SendLine("CANCEL " + std::to_string(id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    pause.Release();
    assert(target.ReadLine().starts_with("-ERR CANCELLED applied=false"));
    harness.catalog->SetMigrationTestHook(nullptr);
    target.SendLine("MIGRATE 'add_light' ALTER TABLE default ADD COLUMN light u8 NULL");
    assert(target.ReadLine() == "+applied\r\n");
}

// A quiet connection that hands back its worker returns its whole ordinary
// output reservation and releases the buffer for its last request line.
void TestIdleHandoffReturnsKeptCredits() {
    WorkerHandoffHook hook;
    ServerHarness harness("idle-handoff-returns-credits", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    constexpr std::size_t kLongLine = 60000U;
    client.SendLine("PING" + std::string(kLongLine, ' '));
    assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitHandoff(id);
    constexpr std::size_t kPool = 2147483648ULL;
    assert(chunkdb::FeedDeliveryTestAccess::ReserveReplyCredit(*harness.server, kPool));
    assert(chunkdb::FeedDeliveryTestAccess::RequestLineCapacity(*harness.server, id).value() < kLongLine);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    assert(hook.Queued(id) == 2U);
}

// An idle greeted connection holds no request line credit: with lines this
// long the general pool holds one reservation, so a second HELLO completes
// only if the first, answered connection holds none.
void TestIdleConnectionsHoldNoLineCredit() {
    auto config = BaseServerConfig();
    config.max_line_bytes = 9U * 1048576U;
    ServerHarness harness("idle-no-line-credit", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    std::vector<std::unique_ptr<RawClient>> clients;
    for (std::size_t i = 0U; i < 3U; ++i) {
        clients.push_back(std::make_unique<RawClient>("127.0.0.1", harness.port));
        (void)HelloId(*clients.back());
    }
    for (const auto& client : clients) {
        client->SendLine("PING");
        assert(client->ReadLine() == "+PONG\r\n");
    }
}

#ifndef _WIN32 // Only POSIX workers use the bounded receive.
// A request queued while the only worker is inside its bounded receive gets
// that worker once the receive ends; no wake reaches the receive.
void TestQueuedRequestTakesWorkerAfterReceive() {
    WorkerHandoffHook hook;
    ServerHarness harness("queued-after-receive", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient first("127.0.0.1", harness.port);
    const auto first_id = HelloId(first);
    RawClient second("127.0.0.1", harness.port);
    const auto second_id = HelloId(second);
    hook.HoldReceive(first_id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    first.SendLine("PING"); assert(first.ReadLine() == "+PONG\r\n");
    hook.WaitReceiveHeld();
    second.SendLine("PING");
    hook.WaitQueued(second_id);
    hook.ReleaseReceive();
    assert(second.ReadLine() == "+PONG\r\n");
    first.SendLine("PING"); assert(first.ReadLine() == "+PONG\r\n");
}

// KILL of a connection whose worker is inside its bounded receive closes it
// when that receive ends.
void TestKillDuringWorkerReceive() {
    WorkerHandoffHook hook;
    ServerHarness harness("kill-during-receive", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient target("127.0.0.1", harness.port);
    const auto id = HelloId(target);
    RawClient controller("127.0.0.1", harness.port);
    controller.SetReadDeadline(std::chrono::seconds(10)); controller.Hello();
    hook.HoldReceive(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    target.SendLine("PING"); assert(target.ReadLine() == "+PONG\r\n");
    hook.WaitReceiveHeld();
    controller.SendLine("KILL CONNECTION " + std::to_string(id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    hook.ReleaseReceive();
    assert(target.WaitForClose(std::chrono::seconds(5)));
    controller.SendLine("PING"); assert(controller.ReadLine() == "+PONG\r\n");
}

// Stop published while the worker is inside its bounded receive returns the
// connection when that receive ends, before the client sockets are shut down.
void TestStopDuringWorkerReceive() {
    WorkerHandoffHook hook;
    ServerHarness harness("stop-during-receive", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    hook.HoldReceive(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitReceiveHeld();
    auto stopping = std::async(std::launch::async, [&] { harness.server->Stop(); });
    hook.WaitStopPublished();
    hook.ReleaseReceive();
    assert(stopping.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
    stopping.get();
    harness.JoinStopped();
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, id));
    assert(client.WaitForClose(std::chrono::seconds(5)));
}

// Only the brief POSIX receive needs a blocking socket. Its timeout is
// installed once, and the socket is nonblocking again at handoff.
void TestHandedBackSocketIsNonblocking() {
    WorkerHandoffHook hook;
    auto config = OneWorkerConfig();
    ServerHarness harness("handed-back-nonblocking", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    hook.HoldReceive(id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitReceiveHeld();
    const auto kept = chunkdb::FeedDeliveryTestAccess::SocketNonBlocking(*harness.server, id);
    const auto timeouts = chunkdb::FeedDeliveryTestAccess::SocketTimeouts(*harness.server, id);
    assert(kept && !*kept);
    assert(timeouts && timeouts->first == static_cast<long>(chunkdb::kWorkerReceiveWaitMs) &&
        timeouts->second == static_cast<long>(config.client_io_timeout_ms));
    hook.ReleaseReceive();
    hook.WaitHandoff(id);
    const auto returned = chunkdb::FeedDeliveryTestAccess::SocketNonBlocking(*harness.server, id);
    assert(returned && *returned);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    assert(hook.Queued(id) == 2U);
}

void TestRetainedWorkerSendUsesDontWait() {
    struct SendHook final : WorkerHandoffHook {
        chunkdb::ChunkServer* server = nullptr;
        std::uint64_t id = 0U;
        std::atomic<bool> armed{false};
        std::atomic<std::size_t> attempts{0U};
        std::thread::id first_writer{};

        std::size_t ClientReadChunk(std::uint64_t connection, std::span<char> buffer, std::size_t received) override {
            if (connection != id || !armed.load()) return received;
            assert(received == 1U && buffer.front() == '~');
            return std::string_view("PING\r\n").copy(buffer.data(), buffer.size());
        }
        std::optional<int> PlainReplySendError(std::uint64_t connection, int flags) override {
            if (connection != id || !armed.load()) return std::nullopt;
            const auto nonblocking = chunkdb::FeedDeliveryTestAccess::SocketNonBlocking(*server, id);
            assert(nonblocking && (flags & MSG_DONTWAIT) != 0);
            if (attempts.fetch_add(1U) == 0U) {
                assert(!*nonblocking);
                first_writer = std::this_thread::get_id();
                return EAGAIN;
            }
            assert(*nonblocking && std::this_thread::get_id() != first_writer);
            return std::nullopt;
        }
    } hook;
    ServerHarness harness("retained-worker-send", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient client("127.0.0.1", harness.port);
    hook.id = HelloId(client);
    hook.server = harness.server.get();
    hook.HoldReceive(hook.id);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitReceiveHeld();
    hook.armed.store(true);
    client.SendBytes("~");
    const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*harness.server, hook.id);
    assert(chunkdb::server_detail::WaitForSocketReady(connection->socket, true, false, std::chrono::seconds(5), nullptr) ==
        chunkdb::server_detail::SocketWaitResult::kReady);
    hook.ReleaseReceive();
    assert(client.ReadLine() == "+PONG\r\n");
    assert(hook.Queued(hook.id) == 1U && hook.attempts.load() == 2U);
}
#endif

// Write one real reply byte, then withhold further socket readiness. The
// deadline and its teardown still run through the shared I/O owner.
template <typename Client>
void TestStalledReplyReleasesWorker(bool tls) {
    struct StalledReplyHook final : WorkerHandoffHook {
        chunkdb::ChunkServer* server = nullptr;
        std::uint64_t slow_id = 0U;
        std::atomic<bool> armed{false}, first_byte_written{false}, holding{false}, pong_while_held{false};
        std::promise<void> stalled;

        std::size_t ReplyWriteLimit(std::uint64_t id, std::size_t, std::size_t offered) override {
            return id == slow_id && armed.load() ? 1U : offered;
        }
        bool HoldReplyWrite(std::uint64_t id) override {
            if (id != slow_id || !first_byte_written.load()) return false;
            if (!holding.exchange(true)) stalled.set_value();
            return true;
        }
        void Run(Point point, std::size_t value) override {
            WorkerHandoffHook::Run(point, value);
            if (point != Point::kAfterReplyBufferWrite || !armed.load()) return;
            // The other client is greeted before arming and submits no work
            // until the slow reply has written its one byte and handed off.
            if (!holding.load()) {
                assert(value == 1U);
                first_byte_written.store(true);
            } else if (value == 7U) {
                pong_while_held.store(chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*server, slow_id));
            }
        }
    } hook;
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    auto store = BaseStoreConfig();
    store.geometry.chunk_width_blocks = 512U;
    store.geometry.chunk_height_blocks = 512U;
    store.geometry.block_bits = 128U;
    auto config = OneWorkerConfig();
    config.tls_enabled = tls;
    config.client_io_timeout_ms = 5000U;
    ServerHarness harness(tls ? "stalled-reply-tls" : "stalled-reply-plain", store,
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { WorkerHandoffHook& hook; ~Release() { hook.Release(); } } release{hook};
    {
        auto lease = harness.catalog->Find("default")->Acquire();
        lease->store().SetBlockBits(0, 0, "1" + std::string(127U, '0'));
    }
    Client other("127.0.0.1", harness.port);
    other.SetReadDeadline(std::chrono::seconds(10));
    other.SendLine("HELLO 3");
    const auto other_id = std::stoull(ReadHelloReply(other).at("connection_id"));
    Client slow("127.0.0.1", harness.port);
    slow.SetReadDeadline(std::chrono::seconds(10));
    slow.SendLine("HELLO 3");
    const auto slow_id = std::stoull(ReadHelloReply(slow).at("connection_id"));
    hook.server = harness.server.get();
    hook.slow_id = slow_id;
    auto stalled = hook.stalled.get_future();
#ifndef _WIN32
    if (!tls) hook.HoldReceive(slow_id);
#endif
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    slow.SendLine("PING"); assert(slow.ReadLine() == "+PONG\r\n");
#ifndef _WIN32
    if (!tls) hook.WaitReceiveHeld();
    else
#endif
        hook.WaitHandoff(slow_id);
    hook.armed.store(true);
    slow.SendLine("GET CHUNK 0 0 FROM default");
    hook.ReleaseReceive();
    if (stalled.wait_for(std::chrono::seconds(10)) != std::future_status::ready)
        throw std::runtime_error("large reply did not hand off with pending output\n" + logs.Text());
    constexpr std::size_t kPool = 2147483648ULL;
    assert(!chunkdb::FeedDeliveryTestAccess::ReserveReplyCredit(*harness.server, kPool));
#ifdef _WIN32
    assert(hook.Queued(slow_id) == 2U);
#else
    if (tls) assert(hook.Queued(slow_id) == 2U);
#endif
    other.SendLine("PING"); assert(other.ReadLine() == "+PONG\r\n");
    // Check ownership at the server's send. The client thread can receive
    // the PONG after the reactor has processed the slow reply's deadline.
    hook.WaitHandoff(other_id);
    if (!hook.pong_while_held.load())
        throw std::runtime_error("the slow reply was no longer owned when the server sent PONG\n" + logs.Text());
    if (!logs.WaitContains("reply progress deadline exceeded after 1 of 65536 bytes", std::chrono::seconds(15)))
        throw std::runtime_error("stalled reply did not report its write deadline\n" + logs.Text());
    // This control runs on the shared owner after it closes the stalled socket.
    other.SendLine("SHOW CONNECTIONS"); assert(other.ReadReply().starts_with('*'));
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, slow_id));
    assert(chunkdb::FeedDeliveryTestAccess::ReserveReplyCredit(*harness.server, kPool));
}

// Holds the only worker after it hands a connection back until the I/O
// thread has been refused queue space again, so only the following pop can
// tell it that space returned.
class RefusedDispatchHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t value) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforePendingWait) parked_ = true;
        if (point == Point::kAfterDirectWorkerDispatch) { ++direct_count_; direct_id_ = value; }
        if (point == Point::kIdleQueueBackpressure) ++refusals_;
        if (point == Point::kAfterStatementQueued) ++queued_;
        if (point == Point::kBeforeWorkerHandle && !entered_) {
            entered_ = true;
            changed_.notify_all();
            changed_.wait(lock, [&] { return released_; });
        }
        if (point == Point::kAfterWorkerHandle && released_ && !held_) {
            held_ = true;
            refused_again_ = changed_.wait_for(lock, std::chrono::seconds(10), [&] { return refusals_ > base_; });
        }
        changed_.notify_all();
    }
    template <typename Predicate> void Wait(Predicate predicate) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), predicate));
    }
    void WaitEntered() { Wait([&] { return entered_; }); }
    void WaitParked() { Wait([&] { return parked_; }); }
    void WaitQueued() { Wait([&] { return queued_ >= 2U; }); }
    void WaitRefused() { Wait([&] { return refusals_ >= 1U; }); }
    void Release() {
        { std::lock_guard lock(mutex_); base_ = refusals_; released_ = true; }
        changed_.notify_all();
    }
    bool RefusedAgain() { std::lock_guard lock(mutex_); return held_ && refused_again_; }
    bool OnlyDirectDispatchWas(std::uint64_t id) {
        std::lock_guard lock(mutex_);
        return direct_count_ == 1U && direct_id_ == id;
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::size_t refusals_ = 0U, queued_ = 0U, base_ = 0U;
    std::size_t direct_count_ = 0U;
    std::uint64_t direct_id_ = 0U;
    bool parked_ = false;
    bool entered_ = false, released_ = false, held_ = false, refused_again_ = false;
};

void TestRefusedDispatchWakesAfterPop() {
    RefusedDispatchHook hook;
    auto config = OneWorkerConfig();
    config.max_pending_clients = 1U;
    ServerHarness harness("refused-dispatch-pop", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { RefusedDispatchHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient busy("127.0.0.1", harness.port); const auto busy_id = HelloId(busy);
    RawClient queued("127.0.0.1", harness.port); (void)HelloId(queued);
    RawClient refused("127.0.0.1", harness.port); (void)HelloId(refused);
    chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(*harness.server, &hook);
    hook.WaitParked();
    busy.SendLine("PING");
    hook.WaitEntered();
    queued.SendLine("PING");
    hook.WaitQueued();
    refused.SendLine("PING");
    hook.WaitRefused();
    // Only the first request had a parked worker. The second filled the
    // one-entry FIFO, so the third must wait for that worker to pop it.
    assert(hook.OnlyDirectDispatchWas(busy_id));
    hook.Release();
    assert(busy.ReadLine() == "+PONG\r\n");
    assert(queued.ReadLine() == "+PONG\r\n");
    assert(refused.ReadLine() == "+PONG\r\n");
    assert(hook.RefusedAgain());
}

template <typename Client>
void TestHelloIndependentOfStatementWorkers(bool tls) {
    IdleQueuePressureHook hook;
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    config.tls_enabled = tls;
    ServerHarness harness(tls ? "hello-busy-tls" : "hello-busy-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { IdleQueuePressureHook& hook; ~Release() { hook.Release(); } } release{hook};
    Client worker("127.0.0.1", harness.port);
    worker.SetReadDeadline(std::chrono::seconds(10));
    worker.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING");
    hook.WaitWorker();
    Client newcomer("127.0.0.1", harness.port);
    newcomer.SetReadDeadline(std::chrono::seconds(10));
    newcomer.Hello();
    hook.Release();
    assert(worker.ReadLine() == "+PONG\r\n");
    newcomer.SendLine("PING");
    assert(newcomer.ReadLine() == "+PONG\r\n");
}

template <typename Client>
void TestPartialInputDoesNotHoldWorker(bool tls) {
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    config.tls_enabled = tls;
    ServerHarness harness(tls ? "partial-worker-tls" : "partial-worker-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    Client partial("127.0.0.1", harness.port);
    partial.SetReadDeadline(std::chrono::seconds(10));
    partial.Hello();
    partial.SendBytes("SET BLOCK 0 0 IN default bits = $1\r\n$1\r\n");
    Client ready("127.0.0.1", harness.port);
    ready.SetReadDeadline(std::chrono::seconds(10));
    ready.Hello();
    ready.SendLine("PING");
    assert(ready.ReadLine() == "+PONG\r\n");
    partial.SendBytes("\x01\r\nPING\r\n");
    (void)ReadVersion(partial);
    assert(partial.ReadLine() == "+PONG\r\n");
}

// A client of protocol 1 or 2 fails at once with a clear error, and so does
// any command before HELLO or an unsupported protocol version.
void TestProtocolOneClientIsRefused() {
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = true,
        .max_auth_failures = 5,
    };
    ServerHarness harness("protocol-one", BaseStoreConfig(), engine_cfg, BaseServerConfig());
    for (const char* first :
         {"PING", "INFO", "HELLO 1", "HELLO 2", "HELLO 2 AUTH secret", "HELLO 4 AUTH secret"}) {
        RawClient client("127.0.0.1", harness.port);
        client.SendLine(first);
        assert(client.ReadLine() == "-ERR PROTOCOL reason=hello_required expected HELLO 3\r\n");
        assert(client.WaitForClose(std::chrono::seconds(5)));
    }
    // AUTH <token> of protocol 2 now reads as an AUTH without HELLO 3 USER.
    const std::string stray_auth = "-ERR PROTOCOL reason=auth_without_hello AUTH follows HELLO 3 USER <name> $1\r\n";
    {
        RawClient client("127.0.0.1", harness.port);
        client.SendLine("AUTH secret");
        assert(client.ReadLine() == stray_auth);
        assert(client.WaitForClose(std::chrono::seconds(5)));
    }
    {
        // A client of another protocol that pipelines AUTH and a binary write gets the error
        // for AUTH and the connection closes before the payload is parsed.
        RawClient client("127.0.0.1", harness.port);
        client.SendBytes("AUTH secret\r\nCHUNKSETBIN 0 0 8\r\n12345678\r\n");
        assert(client.ReadLine() == stray_auth);
        assert(client.WaitForClose(std::chrono::seconds(5)));
    }
    RawClient client("127.0.0.1", harness.port);
    client.Login();
    client.SendLine("HELLO 3");
    assert(client.ReadLine().rfind("-ERR PROTOCOL reason=protocol HELLO was already sent", 0) == 0);
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
    client.SendBytes("HELLO 3 WITH client_name=$1\r\n" + Frame("duplicate") + "PING\r\n");
    assert(client.ReadLine() == "-ERR PROTOCOL reason=protocol HELLO was already sent on this connection\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
}

void TestAuthAndSetGet() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = true,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("auth", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);

    client.SendLine("HELLO 3");
    assert(client.ReadLine().rfind("-ERR AUTH_REQUIRED", 0) == 0);

    assert(FailedLoginReply(client, kAdminUser, "bad") == "-ERR AUTH_FAILED reason=auth_failed invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password\r\n");
    assert(FailedLoginReply(client, "nobody", kAdminPassword) == "-ERR AUTH_FAILED reason=auth_failed invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password\r\n");

    // HELLO has no TABLE option: statements name their table. The token
    // option is gone.
    client.SendBytes("HELLO 3 USER admin $1 TABLE default\r\n$-1\r\n");
    assert(client.ReadLine().starts_with("-ERR SYNTAX reason=syntax column"));

    client.Login();

    client.SendLine("SET BLOCK 1 2 IN default bits = b'1111'");
    (void)ReadVersion(client);
    client.SendLine("GET BLOCK 1 2 FROM default");
    assert(client.ReadReply() == BitsReply("\x0f"));

    // An explicit zero is a value; an absent block is _.
    client.SendLine("SET BLOCK 2 2 IN default bits = b'0000'");
    (void)ReadVersion(client);
    client.SendLine("GET BLOCK 2 2 FROM default");
    assert(client.ReadReply() == BitsReply(std::string(1, '\0')));
    client.SendLine("DELETE BLOCK 2 2 FROM default");
    (void)ReadVersion(client);
    client.SendLine("GET BLOCK 2 2 FROM default");
    assert(client.ReadLine() == "_\r\n");
    client.SendLine("GET BLOCK 1 2 FROM default");
    assert(client.ReadReply() == BitsReply("\x0f"));
}

void TestChunkPutWritesAndFraming() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("chunkput", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);
    client.Hello();

    const auto geometry = harness.geometry();
    const std::size_t payload_bytes = geometry.ChunkPayloadBytes();
    const std::size_t presence_bytes = (geometry.ChunkBlockCount() + 7U) / 8U;
    assert(payload_bytes == 8);
    assert(presence_bytes == 2);
    // A chunk frame is bounded by the chunk form and the VARS budget.
    const std::size_t frame_limit =
        ChunkFormLimit(harness, "default");
    const auto read_chunk = [&](RawClient& reader, int chunk_x) {
        reader.SendLine("GET CHUNK " + std::to_string(chunk_x) + " 0 FROM default");
        return ParseChunkForm(reader.ReadBulkText(), presence_bytes, payload_bytes);
    };
    const auto chunk_absent = [&](int chunk_x) {
        client.SendLine("GET CHUNK " + std::to_string(chunk_x) + " 0 FROM default");
        return client.ReadLine() == "_\r\n";
    };

    std::string payload;
    for (std::size_t i = 0; i < payload_bytes; ++i) {
        payload.push_back(static_cast<char>(0xA0 + i));
    }
    const std::string full_presence(presence_bytes, '\xFF');

    // Every block present. The reply is the new version, as GET CHUNK
    // reports it.
    client.SendBytes("SET CHUNK 0 0 IN default $1\r\n" + Frame(ChunkFormOf(full_presence, payload)));
    const std::uint64_t first = ReadVersion(client);
    const auto read_back = read_chunk(client, 0);
    assert(read_back.version == first);
    assert(read_back.presence == full_presence);
    assert(read_back.payload == payload);
    assert(read_back.vars.empty());

    // Writing the same state again changes nothing: the current version.
    client.SendBytes("SET CHUNK 0 0 IN default $1\r\n" + Frame(ChunkFormOf(full_presence, payload)));
    assert(ReadVersion(client) == first);

    // A sparse presence bitmap (blocks 0 and 15: bit i of the bitmap is byte
    // i/8, 1 << (i % 8)), an LF terminator, and a pipelined statement in the
    // same write.
    const std::string sparse_presence("\x01\x80", 2);
    const std::string sparse = ChunkFormOf(sparse_presence, payload);
    client.SendBytes(
        "SET CHUNK 1 0 IN default $1\r\n$" + std::to_string(sparse.size()) + "\r\n" + sparse + "\nPING\r\n");
    (void)ReadVersion(client);
    assert(client.ReadLine() == "+PONG\r\n");
    client.SendLine("GET CHUNK 1 0 FROM default");
    const std::string sparse_text = client.ReadBulkText();
    const auto sparse_back = ParseChunkForm(sparse_text, presence_bytes, payload_bytes);
    assert(sparse_back.presence == sparse_presence);
    // Absent blocks are canonicalized to zero payload bits: only block 0
    // (bits 0..3, the low nibble of byte 0) and block 15 (bits 60..63, the
    // high nibble of the last byte) survive.
    assert(sparse_back.payload[0] == static_cast<char>(payload[0] & 0x0F));
    assert(sparse_back.payload[payload_bytes - 1] == static_cast<char>(payload[payload_bytes - 1] & 0xF0));
    for (std::size_t i = 1; i + 1 < payload_bytes; ++i) {
        assert(sparse_back.payload[i] == 0);
    }

    // IF VERSION: the conditional write, binary and free of the line limit.
    const std::uint64_t current = sparse_back.version;
    client.SendBytes(
        "SET CHUNK 1 0 IN default $1 IF VERSION " + std::to_string(current + 1) + "\r\n" +
        Frame(ChunkFormOf(full_presence, std::string(payload_bytes, '\x55'))));
    assert(client.ReadLine() == "-ERR VERSION_MISMATCH current=" + std::to_string(current) + " reason=version_mismatch\r\n");
    client.SendLine("GET CHUNK 1 0 FROM default");
    assert(client.ReadBulkText() == sparse_text);  // unchanged
    client.SendBytes(
        "SET CHUNK 1 0 IN default $1 IF VERSION " + std::to_string(current) + "\r\n" +
        Frame(ChunkFormOf(full_presence, payload)));
    const std::uint64_t after_if = ReadVersion(client);
    assert(after_if > current);
    const auto if_back = read_chunk(client, 1);
    assert(if_back.version == after_if);
    assert(if_back.payload == payload);

    // A frame of the wrong size that still fits the bound is read and
    // drained, the statement fails, and the connection stays usable.
    client.SendBytes("SET CHUNK 3 0 IN default $1\r\n$2\r\n\x01\x02\r\n");
    assert(client.ReadLine().rfind("-ERR INVALID_ARGUMENT reason=invalid_argument chunk form header is truncated", 0) == 0);
    assert(chunk_absent(3));

    // Invalid statements drain their lexical frame count, then preserve
    // the next pipelined request.
    for (const char* line :
         {"SET CHUNK 3 0 IN default $1 BOGUS", "SET CHUNK 3 0 IN default $1x",
          "SET CHUNK 3 $1"}) {
        RawClient bad("127.0.0.1", harness.port);
        bad.Hello();
        bad.SendBytes("PING\r\n" + std::string(line) + "\r\n" + Frame(ChunkFormOf(full_presence, payload)) + "PING\r\n");
        assert(bad.ReadLine() == "+PONG\r\n");
        assert(bad.ReadLine().rfind("-ERR SYNTAX", 0) == 0);
        assert(bad.ReadLine() == "+PONG\r\n");
    }
    assert(chunk_absent(3));

    // A frame not followed by an empty line desynchronizes the stream, so
    // the server answers PROTOCOL and closes.
    {
        RawClient bad_terminator("127.0.0.1", harness.port);
        bad_terminator.Hello();
        const std::string form = ChunkFormOf(full_presence, payload);
        bad_terminator.SendBytes(
            "SET CHUNK 3 0 IN default $1\r\n$" + std::to_string(form.size()) + "\r\n" + form + "XX\r\n");
        assert(bad_terminator.ReadLine() == "-ERR PROTOCOL reason=parameter_framing a parameter must be followed by an empty line\r\n");
        assert(bad_terminator.WaitForClose(std::chrono::seconds(5)));
    }

    // A declared length above what a chunk frame holds is refused before
    // any byte of it is buffered.
    {
        RawClient oversize("127.0.0.1", harness.port);
        oversize.Hello();
        oversize.SendBytes("SET CHUNK 3 0 IN default $1\r\n$" + std::to_string(frame_limit + 1) + "\r\n");
        assert(
            oversize.ReadLine() ==
            "-ERR PROTOCOL reason=parameter_frame_limit $1 is longer than its column holds (" + std::to_string(frame_limit) + " bytes)\r\n");
        assert(oversize.WaitForClose(std::chrono::seconds(5)));
    }
    // Frame headers that cannot be framed (unparsable length) are refused
    // and the connection closed, since the frame length is unknown.
    for (const char* header : {"$18x", "$+18", "18", "$"}) {
        RawClient bad("127.0.0.1", harness.port);
        bad.Hello();
        bad.SendBytes("SET CHUNK 3 0 IN default $1\r\n" + std::string(header) + "\r\n");
        assert(bad.ReadLine().rfind("-ERR PROTOCOL reason=parameter_framing expected a parameter frame", 0) == 0);
        assert(bad.WaitForClose(std::chrono::seconds(5)));
    }
    assert(chunk_absent(3));
}

void TestParameterFrameSum() {
    ServerHarness harness("parameter-frame-sum", BaseStoreConfig(),
                          chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    client.SendLine("CREATE TABLE large_columns (f u8 REQUIRED, b1 bytes(16777216) NULL, "
                    "b2 bytes(16777216) NULL, b3 bytes(16777216) NULL, "
                    "b4 bytes(16777216) NULL, b5 bytes(16777216) NULL) CHUNK 4 x 4");
    assert(client.ReadLine() == "+OK\r\n");
    client.SendBytes("SET BLOCK 0 0 IN large_columns f = 7, b1 = $1, b2 = $2, "
                     "b3 = $3, b4 = $4, b5 = $5\r\n" +
                     Frame("a") + Frame("b") + Frame("c") + Frame("d") + Frame("e"));
    (void)ReadVersion(client);
    client.SendLine("GET BLOCK 0 0 FROM large_columns");
    assert(client.ReadLine() == "*6\r\n");
    assert(client.ReadLine() == ":7\r\n");
    for (const char* value : {"a", "b", "c", "d", "e"}) assert(client.ReadBulkText() == value);
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");

    // NULL contributes no bytes; the remaining frames and next statement
    // must still be consumed at their exact boundaries.
    client.SendBytes("SET BLOCK 1 0 IN large_columns f = 8, b1 = $1, b2 = $2, "
                     "b3 = $3, b4 = $4, b5 = $5\r\n$-1\r\n" +
                     Frame("b") + "$-1\r\n" + Frame("d") + "$-1\r\nPING\r\n");
    (void)ReadVersion(client);
    assert(client.ReadLine() == "+PONG\r\n");

    constexpr std::size_t kFrameBytes = chunkdb::kMaxVariableValueBytes;
    constexpr std::size_t kRemainder = chunkdb::kMaxColumnsPerTable * 8U;
    const std::string payload(kFrameBytes, 'x');
    for (const bool over_limit : {false, true}) {
        RawClient bounded("127.0.0.1", harness.port);
        bounded.Hello();
        bounded.SendLine("SET BLOCK 0 0 IN large_columns f = 9, "
                         "b1 = $1, b1 = $2, b1 = $3, b1 = $4, b1 = $5");
        // Reuse one client buffer; do not construct a 64MiB combined request.
        for (int frame = 0; frame < 4; ++frame) {
            bounded.SendBytes("$" + std::to_string(kFrameBytes) + "\r\n");
            bounded.SendBytes(payload);
            bounded.SendBytes("\r\n");
        }
        const std::size_t final_length = kRemainder + (over_limit ? 1U : 0U);
        bounded.SendBytes("$" + std::to_string(final_length) + "\r\n");
        if (over_limit) {
            // No fifth payload is sent. Reading an immediate refusal proves
            // the server did not wait to read it; source-order validation
            // also keeps read_bytes allocation behind this check.
            assert(bounded.ReadLine() ==
                   "-ERR INVALID_ARGUMENT reason=statement_parameter_limit the parameters of one statement take at most 67117056 bytes together\r\n");
            assert(bounded.WaitForClose(std::chrono::seconds(5)));
        } else {
            bounded.SendBytes(std::string(final_length, 'y'));
            bounded.SendBytes("\r\n");
            assert(bounded.ReadLine() == "-ERR INVALID_ARGUMENT reason=invalid_argument column b1 is given twice\r\n");
            bounded.SendLine("PING");
            assert(bounded.ReadLine() == "+PONG\r\n");
        }
    }
    // Neither a duplicate assignment nor an incomplete oversized request
    // may execute or replace the original values.
    client.SendLine("GET BLOCK 0 0 FROM large_columns");
    assert(client.ReadLine() == "*6\r\n");
    assert(client.ReadLine() == ":7\r\n");
    for (const char* value : {"a", "b", "c", "d", "e"}) assert(client.ReadBulkText() == value);
}

void TestApplyGroupParameters() {
    ServerHarness harness("apply-group-parameters", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = true}, BaseServerConfig());
    RawClient small("127.0.0.1", harness.port);
    small.Login();
    small.SendBytes("APPLY GROUP $1 $2\r\n" + Frame("one") + Frame("two") + "PING\r\n");
    assert(small.ReadLine().starts_with("-ERR PERMISSION_DENIED reason=permission_denied right=REPLICATION "));
    assert(small.ReadLine() == "+PONG\r\n");

    RawClient oversized("127.0.0.1", harness.port);
    oversized.Login();
    constexpr std::size_t bytes = 700U * 1024U;
    oversized.SendLine("APPLY GROUP $1 $2");
    oversized.SendBytes(Frame(std::string(bytes, 'x')));
    // Each length fits the budget on its own. The second header makes the
    // aggregate exceed it, so the server closes without draining that body.
    oversized.SendBytes("$" + std::to_string(bytes) + "\r\n");
    assert(oversized.ReadLine() == "-ERR PROTOCOL reason=parameter_framing unparsed parameter bytes exceed the configured limit\r\n");
    assert(oversized.WaitForClose(std::chrono::seconds(5)));

    small.SendLine("GRANT REPLICATION ON * TO admin");
    assert(small.ReadLine() == "+OK\r\n");
    const std::string epoch(32U, 'b');
    small.SendLine("CREATE TABLE mirror (v u8) CHUNK 2 x 2 WITH follower = '" + epoch + "'");
    assert(small.ReadLine() == "+OK\r\n");
    const auto member = [&](int x) {
        return Frame(">10\r\n+replication\r\n+" + epoch + "\r\n:5\r\n:123\r\n_\r\n:1\r\n*1\r\n*5\r\n:" +
            std::to_string(x) + "\r\n:0\r\n:5\r\n+rows\r\n*2\r\n*1\r\n*3\r\n:" + std::to_string(2 * x) +
            "\r\n:0\r\n*1\r\n" + Frame(std::string(1U, '\x07') + std::string(7U, '\0')) + "_\r\n_\r\n_\r\n_\r\n");
    };
    const auto request = "APPLY GROUP $1 $2\r\n" + member(0);
    small.SendBytes(request + Frame("bad") + request + member(1) + "GET BLOCK 2 0 FROM mirror\r\n");
    assert(small.ReadLine().starts_with("-ERR INVALID_ARGUMENT "));
    assert(small.ReadLine() == "+applied\r\n");
    assert(small.ReadLine() == "*1\r\n" && small.ReadLine() == ":7\r\n");

    // Authorized parameters share the feed byte limit. The second header
    // exceeds the remaining allowance before any of its body arrives.
    const auto limit = std::to_string(harness.catalog->feed_buffer_bytes());
    small.SendBytes(request + "$" + limit + "\r\n");
    assert(small.ReadLine() == "-ERR INVALID_ARGUMENT reason=statement_parameter_limit the parameters of one statement take at most " +
        limit + " bytes together\r\n");
    assert(small.WaitForClose(std::chrono::seconds(5)));
}

// A request line cut off by the end of the stream is not executed: the
// client may have been interrupted in the middle of it ("DROP TABLE t" of
// "DROP TABLE t2").
void TestUnterminatedLineIsNotExecuted() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    ServerHarness harness("unterminated", BaseStoreConfig(), engine_cfg, BaseServerConfig());
    RawClient admin("127.0.0.1", harness.port);
    admin.Hello();
    admin.SendLine("CREATE TABLE t (bits bits(4)) CHUNK 4 x 4");
    assert(admin.ReadLine() == "+OK\r\n");
    admin.SendLine("SET BLOCK 0 0 IN default bits = b'0001'");
    (void)ReadVersion(admin);
    {
        RawClient cut("127.0.0.1", harness.port);
        cut.Hello();
        cut.SendBytes("DROP TABLE t");
        cut.ShutdownWrite();
        assert(cut.WaitForClose(std::chrono::seconds(5)));
    }
    {
        // Cut where the statement so far is valid (an IF VERSION may follow).
        RawClient cut("127.0.0.1", harness.port);
        cut.Hello();
        cut.SendBytes("SET BLOCK 1 0 IN default bits = b'1111'");
        cut.ShutdownWrite();
        assert(cut.WaitForClose(std::chrono::seconds(5)));
    }
    admin.SendLine("GET BLOCK 1 0 FROM default");
    assert(admin.ReadLine() == "_\r\n");
    assert(harness.catalog->Find("t") != nullptr);
    // The same statement, terminated, is applied.
    admin.SendLine("SET BLOCK 1 0 IN default bits = b'1111'");
    (void)ReadVersion(admin);
    admin.SendLine("GET BLOCK 1 0 FROM default");
    assert(admin.ReadReply() == BitsReply("\x0f"));
}

// Before HELLO succeeds a connection has proved nothing: failed HELLOs count
// toward max_auth_failures, and HELLO must succeed within the I/O timeout.
void TestHandshakeIsBounded() {
    {
        // Three failed HELLOs end the connection at once, long before the
        // handshake deadline.
        auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 3};
        auto server_cfg = BaseServerConfig();
        server_cfg.client_io_timeout_ms = 4000;
        ServerHarness harness("handshake-failures", BaseStoreConfig(), engine_cfg, server_cfg);
        RawClient client("127.0.0.1", harness.port);
        for (int i = 0; i < 2; ++i) {
            client.SendLine("HELLO 3");
            assert(client.ReadLine().rfind("-ERR AUTH_REQUIRED", 0) == 0);
        }
        client.SendLine("HELLO 3 TABLE missing BOGUS");
        assert(client.ReadLine() ==
            "-ERR SYNTAX reason=auth_failure_limit login_reason=syntax column 9: expected the end of HELLO\r\n");
        assert(client.WaitForClose(std::chrono::milliseconds(1000)));
    }
    {
        // A failed HELLO leaves the original handshake deadline in force.
        auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 1000};
        auto server_cfg = BaseServerConfig();
        server_cfg.client_io_timeout_ms = 800;
        ServerHarness harness("handshake-deadline", BaseStoreConfig(), engine_cfg, server_cfg);
        // Prepare real SCRAM keys before either connection's bounded handshake.
        // Recovery tests worker availability, not software PBKDF2 throughput.
        const auto admin = harness.saved_engine_config.users->Find(kAdminUser);
        assert(admin.has_value());
        const auto& verifier = admin->verifier;
        assert(verifier.iterations == chunkdb::scram::kMinIterations);
        const auto salted = chunkdb::crypto::Pbkdf2Sha256(
            chunkdb::crypto::Bytes(kAdminPassword), verifier.salt, verifier.iterations);
        const auto client_key = chunkdb::crypto::HmacSha256(salted, chunkdb::crypto::Bytes("Client Key"));
        const auto stored_key = chunkdb::crypto::Sha256Of(client_key);
        const auto server_key = chunkdb::crypto::HmacSha256(salted, chunkdb::crypto::Bytes("Server Key"));
        assert(stored_key == verifier.stored_key && server_key == verifier.server_key);
        RawClient client("127.0.0.1", harness.port);
        client.SendLine("HELLO 3");
        assert(client.ReadLine().starts_with("-ERR AUTH_REQUIRED"));
        std::string last;
        assert(client.ReadLineWithin(std::chrono::seconds(10), &last));
        assert(last.starts_with("-ERR PROTOCOL reason=hello_timeout"));
        assert(client.WaitForClose(std::chrono::seconds(10)));
        const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
        RawClient ok("127.0.0.1", harness.port);
        ok.SendBytes(chunkdb::test::HelloUserBytes(login, kAdminUser));
        const auto first = ok.ReadLine();
        assert(first.rfind("+SCRAM ", 0) == 0);
        const auto server_first = chunkdb::test::ServerFirstOf(first);
        const auto salt_at = server_first.find(",s=");
        assert(server_first.rfind("r=", 0) == 0 && salt_at != std::string::npos);
        const auto nonce = server_first.substr(2, salt_at - 2);
        assert(nonce.rfind(login.nonce, 0) == 0 && nonce.size() > login.nonce.size());
        assert(server_first.substr(salt_at) == ",s=" + chunkdb::crypto::Base64Encode(verifier.salt) +
               ",i=" + std::to_string(verifier.iterations));
        const std::string without_proof = "c=biws,r=" + nonce;
        const std::string auth_message = login.first_bare + "," + server_first + "," + without_proof;
        const auto signature = chunkdb::crypto::HmacSha256(stored_key, chunkdb::crypto::Bytes(auth_message));
        chunkdb::crypto::Sha256Digest proof{};
        for (std::size_t i = 0; i < proof.size(); ++i) {
            proof[i] = static_cast<std::uint8_t>(client_key[i] ^ signature[i]);
        }
        ok.SendBytes(chunkdb::test::LineWithFrame(
            "AUTH $1", without_proof + ",p=" + chunkdb::crypto::Base64Encode(proof)));
        const auto fields = ReadHelloReply(ok);
        assert(fields.at("protocol") == "3");
        assert(fields.at("server_signature") == "v=" + chunkdb::crypto::Base64Encode(
            chunkdb::crypto::HmacSha256(server_key, chunkdb::crypto::Bytes(auth_message))));
        ok.SendLine("PING");
        assert(ok.ReadLine() == "+PONG\r\n");
    }
    {
        // A login stalled between HELLO 3 USER and AUTH ends at the deadline
        // too.
        auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 1000};
        auto server_cfg = BaseServerConfig();
        server_cfg.client_io_timeout_ms = 800;
        ServerHarness harness("handshake-scram-deadline", BaseStoreConfig(), engine_cfg, server_cfg);
        RawClient stalled("127.0.0.1", harness.port);
        const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
        stalled.SendBytes(chunkdb::test::HelloUserBytes(login, kAdminUser));
        assert(stalled.ReadLine().rfind("+SCRAM r=", 0) == 0);
        std::string line;
        assert(stalled.ReadLineWithin(std::chrono::seconds(10), &line));
        assert(line.starts_with("-ERR PROTOCOL reason=hello_timeout HELLO 3 was not completed"));
        assert(stalled.WaitForClose(std::chrono::seconds(10)));
    }
}

// The HELLO deadline also ends a line begun before it, and a client that
// sends nothing is told why it is closed.
void TestHelloDeadlineEndsAPartialLine() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.client_io_timeout_ms = 1000;
    server_cfg.idle_connection_timeout_ms = 10000;
    ServerHarness harness("hello-partial", BaseStoreConfig(), engine_cfg, server_cfg);
    const std::string refused = "-ERR PROTOCOL reason=hello_timeout HELLO 3 was not completed within the I/O timeout\r\n";
    {
        // A partial line and a failed login both leave the original HELLO
        // deadline in force, even when the new I/O deadline is later.
        using namespace std::chrono_literals;
        const Clock::time_point start{};
        chunkdb::ServerConnection connection;
        connection.phase = chunkdb::ServerConnection::Phase::kInput;
        connection.handshake_deadline = start + 1s;
        connection.idle_deadline = start + 10s;
        connection.input_deadline = start + 1500ms;
        assert(chunkdb::IdleTransportTestAccess::Deadline(connection) == start + 1s);
        connection.input_deadline.reset();
        chunkdb::IdleTransportTestAccess::FinishReply(*harness.server, connection, start + 700ms);
        assert(chunkdb::IdleTransportTestAccess::Deadline(connection) == start + 1s);

        RawClient slow("127.0.0.1", harness.port);
        slow.SendBytes("HELLO 3");
        std::string reply;
        assert(slow.ReadLineWithin(10s, &reply));
        assert(reply == refused);
        assert(slow.WaitForClose(10s));
    }
    {
        RawClient silent("127.0.0.1", harness.port);
        std::string reply;
        assert(silent.ReadLineWithin(std::chrono::seconds(10), &reply));
        assert(reply == refused);
        assert(silent.WaitForClose(std::chrono::seconds(10)));
    }
}

// `HELLO 3 WITH o1=$1,...,oN=$N`: N unknown options, each with a frame.
std::string HelloWithOptionFrames(unsigned count) {
    std::string line = "HELLO 3 WITH ";
    for (unsigned i = 1U; i <= count; ++i) {
        line += (i == 1U ? "o" : ",o") + std::to_string(i) + "=$" + std::to_string(i);
    }
    return line + "\r\n";
}

// Sends `piece` `count` times, `gap` apart, each well within the I/O
// timeout; stops once the server has closed the connection.
template <typename Client>
std::thread Trickle(Client& client, const std::string& piece, unsigned count, std::chrono::milliseconds gap) {
    return std::thread([&client, piece, count, gap] {
        for (unsigned i = 0U; i < count; ++i) {
            std::this_thread::sleep_for(gap);
            try {
                client.SendBytes(piece);
            } catch (const std::exception&) {
                return;  // closed by the server
            }
        }
    });
}

// Whether a close came at a deadline of `io_timeout`: not before it, and
// bounded rather than waiting for the client. The upper bound is loose so
// a loaded machine does not fail it.
bool ClosedAtDeadline(Clock::duration elapsed, std::chrono::milliseconds io_timeout) {
    return elapsed >= io_timeout - std::chrono::milliseconds(100) && elapsed < io_timeout * 3;
}

// Before authentication every read ends at the HELLO deadline, frames
// included, however steadily they arrive. After it, each frame has the I/O
// timeout of its own. The server closes while frames are still being sent,
// so its log tells why and when.
template <typename Client>
void CheckTrickledFramesAreBounded(std::uint16_t port, std::size_t io_timeout_ms) {
    const auto io_timeout = std::chrono::milliseconds(io_timeout_ms);
    {
        ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
        Client client("127.0.0.1", port);
        // After the TLS handshake, where the HELLO deadline starts.
        const auto start = Clock::now();
        client.SendBytes(HelloWithOptionFrames(12U));
        auto sender = Trickle(client, "$-1\r\n", 12U, io_timeout / 4);
        const bool refused = logs.WaitContains("HELLO 3 was not completed within the I/O timeout", io_timeout * 5);
        const auto elapsed = Clock::now() - start;
        sender.join();
        assert(refused);
        assert(ClosedAtDeadline(elapsed, io_timeout));
        // A frame that arrives as the server closes turns the close into a
        // reset, which may discard the reply.
        try {
            assert(client.ReadLine() == "-ERR PROTOCOL reason=hello_timeout HELLO 3 was not completed within the I/O timeout\r\n");
        } catch (const std::runtime_error&) {
        }
    }
    Client client("127.0.0.1", port);
    client.Hello();
    client.SendLine("CREATE TABLE trickle (c1 text(8), c2 text(8), c3 text(8), c4 text(8), marker u8) CHUNK 4 x 4");
    const auto created = client.ReadLine();
    if (created != "+OK\r\n") throw std::runtime_error("create trickle table: " + created);
    const std::string set = "SET BLOCK 0 0 IN trickle c1 = $1, c2 = $2, c3 = $3, c4 = $4\r\n";
    const std::string frame = "$1\r\nx\r\n";
    // Frames a third of the timeout apart: the statement takes longer than
    // the timeout as a whole. The next pipelined line survives framing.
    client.SendBytes(set);
    for (const auto& piece : {frame, frame, frame, frame + "PING\r\n"}) {
        std::this_thread::sleep_for(io_timeout / 3);
        client.SendBytes(piece);
    }
    assert(client.ReadLine().front() == ':');
    assert(client.ReadLine() == "+PONG\r\n");
    {
        // A gap in the second frame body closes the connection.
        ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
        const auto start = Clock::now();
        client.SendBytes(set + frame + "$3\r\ny");
        const bool ended = logs.WaitContains("phase=read reason=timeout", io_timeout * 5);
        const auto elapsed = Clock::now() - start;
        assert(ended);
        assert(logs.Contains("payload deadline exceeded"));
        assert(logs.Contains("frame=2 frame_phase=body body_bytes_received=2 body_bytes_declared=4"));
        assert(ClosedAtDeadline(elapsed, io_timeout));
        assert(client.ReadLine() == "-ERR PROTOCOL reason=parameter_timeout incomplete parameter frame\r\n");
    }
    {
        // A drained body, like a kept one, arrives whole within the timeout
        // from the end of its header, however steadily its pieces come.
        ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
        Client drained("127.0.0.1", port);
        drained.Hello();
        const auto start = Clock::now();
        drained.SendBytes("SET BLOCK 0 0 IN missing c1 = $1\r\n$64\r\n");
        auto sender = Trickle(drained, "xxxx", 16U, io_timeout / 4);
        const bool ended = logs.WaitContains("payload deadline exceeded", io_timeout * 5);
        const auto elapsed = Clock::now() - start;
        sender.join();
        assert(ended);
        assert(ClosedAtDeadline(elapsed, io_timeout));
        try {
            assert(drained.ReadLine() == "-ERR PROTOCOL reason=parameter_timeout incomplete parameter frame\r\n");
        } catch (const std::runtime_error&) {
        }
    }
    // The single worker is free again.
    Client fast("127.0.0.1", port);
    fast.Hello();
    fast.SendLine("PING");
    assert(fast.ReadLine() == "+PONG\r\n");
}

// AUTH and its frame end at the HELLO deadline too, counted from the
// connection's start rather than from the AUTH line.
template <typename Client>
void CheckTrickledAuthIsBounded(std::uint16_t port, std::size_t io_timeout_ms) {
    const auto io_timeout = std::chrono::milliseconds(io_timeout_ms);
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    Client client("127.0.0.1", port);
    const auto start = Clock::now();
    const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
    client.SendBytes(chunkdb::test::HelloUserBytes(login, kAdminUser));
    assert(client.ReadLine().rfind("+SCRAM ", 0) == 0);
    std::this_thread::sleep_for(io_timeout / 2);
    client.SendBytes("AUTH $1\r\n$64\r\n");
    auto sender = Trickle(client, "x", 12U, io_timeout / 4);
    const bool refused = logs.WaitContains("HELLO 3 was not completed within the I/O timeout", io_timeout * 5);
    const auto elapsed = Clock::now() - start;
    sender.join();
    assert(refused);
    assert(ClosedAtDeadline(elapsed, io_timeout));
    try {
        assert(client.ReadLine() == "-ERR PROTOCOL reason=hello_timeout HELLO 3 was not completed within the I/O timeout\r\n");
    } catch (const std::runtime_error&) {
    }
}

void TestTrickledFramesAreBounded() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    auto auth_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 1000;
    server_cfg.idle_connection_timeout_ms = 10000;
    {
        ServerHarness harness("trickled-frames", BaseStoreConfig(), engine_cfg, server_cfg);
        CheckTrickledFramesAreBounded<RawClient>(harness.port, server_cfg.client_io_timeout_ms);
        ServerHarness auth("trickled-auth", BaseStoreConfig(), auth_cfg, server_cfg);
        CheckTrickledAuthIsBounded<RawClient>(auth.port, server_cfg.client_io_timeout_ms);
    }
#ifdef CHUNKDB_WITH_OPENSSL
    server_cfg.tls_enabled = true;
    ServerHarness tls("trickled-frames-tls", BaseStoreConfig(), engine_cfg, server_cfg);
    CheckTrickledFramesAreBounded<TlsClient>(tls.port, server_cfg.client_io_timeout_ms);
    ServerHarness tls_auth("trickled-auth-tls", BaseStoreConfig(), auth_cfg, server_cfg);
    CheckTrickledAuthIsBounded<TlsClient>(tls_auth.port, server_cfg.client_io_timeout_ms);
#endif
}

// With max_handshakes_per_ip, one source holds at most that many workers
// before HELLO; another connection gets -ERR BUSY at once, and HELLO frees
// a slot.
void TestHandshakesPerIpAreLimited() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 4;
    server_cfg.max_handshakes_per_ip = 2;
    server_cfg.client_io_timeout_ms = 5000;
    ServerHarness harness("handshake-limit", BaseStoreConfig(), engine_cfg, server_cfg);
    const auto wait_for_handshakes = [&](std::size_t count) {
        const auto deadline = Clock::now() + std::chrono::seconds(5);
        while (harness.server->HandshakesInProgressForTests("127.0.0.1") != count) {
            if (Clock::now() >= deadline) {
                std::fprintf(
                    stderr, "expected %zu handshakes in progress, have %zu\n", count,
                    harness.server->HandshakesInProgressForTests("127.0.0.1"));
                assert(false);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    };
    // The harness's readiness probe holds a slot from when a worker takes it
    // until the worker sees it closed. Workers take connections in order, so
    // once a later one has said HELLO the probe was taken; then wait for its
    // slot.
    {
        RawClient later("127.0.0.1", harness.port);
        later.Hello();
    }
    wait_for_handshakes(0);
    RawClient first("127.0.0.1", harness.port);
    RawClient second("127.0.0.1", harness.port);
    wait_for_handshakes(2);
    {
        RawClient third("127.0.0.1", harness.port);
        const auto start = Clock::now();
        std::string reply;
        assert(third.ReadLineWithin(std::chrono::milliseconds(2000), &reply));
        assert(reply == "-ERR BUSY reason=handshake_limit too many connections before HELLO from this address\r\n");
        assert(Clock::now() - start < std::chrono::milliseconds(1500));
    }
    first.Hello();
    wait_for_handshakes(1);
    RawClient fourth("127.0.0.1", harness.port);
    fourth.Hello();
    fourth.SendLine("PING");
    assert(fourth.ReadLine() == "+PONG\r\n");
}

// max_handshakes_per_ip = 0 turns the limit off: one source holds more
// workers before HELLO than the default limit of 64, none is counted, and
// each is served.
void TestHandshakeLimitZeroIsOff() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    constexpr std::size_t kWaiting = 65;
    server_cfg.worker_threads = kWaiting + 2;
    server_cfg.max_handshakes_per_ip = 0;
    ServerHarness harness("handshake-limit-off", BaseStoreConfig(), engine_cfg, server_cfg);
    std::vector<std::unique_ptr<RawClient>> waiting;
    for (std::size_t i = 0; i < kWaiting; ++i) {
        waiting.push_back(std::make_unique<RawClient>("127.0.0.1", harness.port));
    }
    // Workers take connections in order, so once a later one is served every
    // waiting one is held by a worker before HELLO.
    RawClient later("127.0.0.1", harness.port);
    later.Hello();
    later.SendLine("PING");
    assert(later.ReadLine() == "+PONG\r\n");
    assert(harness.server->HandshakesInProgressForTests("127.0.0.1") == 0U);
    for (auto& client : waiting) {
        client->Hello();
        client->SendLine("PING");
        assert(client->ReadLine() == "+PONG\r\n");
    }
}

// Area replies are bounded: a chunk whose reply would exceed
// max_response_bytes is refused with its coordinate and size, a page ends
// before it, GET CHUNK reads it, and the connection stays usable.
void TestAreaReplyIsBounded() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    ServerHarness harness("area-bound", BaseStoreConfig(), engine_cfg, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    // One chunk of this table is 64 MiB, more than one reply holds.
    client.SendLine("CREATE TABLE wide (v bits(512)) CHUNK 1024 x 1024");
    assert(client.ReadLine() == "+OK\r\n");
    client.SendLine("SET BLOCK 0 0 IN wide v = b'1" + std::string(511, '0') + "'");
    (void)ReadVersion(client);
    const std::string limit = "67108864";
    client.SendLine("GET CHUNK 0 0 FROM wide");
    const std::string full = client.ReadReply();
    assert(full.rfind('$', 0) == 0 && full.size() > std::stoull(limit));
    const std::string row = "*3\r\n:0\r\n:0\r\n" + full;
    const auto refusal = [&](std::size_t required) {
        return "-ERR OUT_OF_RANGE reason=area_entry_too_large chunk=0,0 required=" + std::to_string(required) +
            " limit=" + limit + " ";
    };
    for (const char* line : {"GET AREA 0 0 TO 1 1 FROM wide", "GET AREA AROUND 0 0 RADIUS 1 FROM wide"}) {
        client.SendLine(line);
        assert(client.ReadLine().rfind(refusal(("*1\r\n" + row).size()), 0) == 0);
    }
    const std::string page = "%3\r\n$6\r\nchunks\r\n";
    const std::string more = "$4\r\nmore\r\n";
    const std::string after = "$5\r\nafter\r\n";
    // A page that starts on an empty cell ends before the chunk.
    client.SendLine("GET AREA -1 0 TO 1 0 FROM wide LIMIT 3");
    assert(client.ReadReply() == page + "*0\r\n" + more + "#t\r\n" + after + "*2\r\n:-1\r\n:0\r\n");
    client.SendLine("GET AREA -1 0 TO 1 0 FROM wide AFTER -1 0 LIMIT 3");
    const std::string paged_required = page + "*1\r\n" + row + more + "#t\r\n" + after + "*2\r\n:0\r\n:0\r\n";
    assert(client.ReadLine().rfind(refusal(paged_required.size()), 0) == 0);
    // The client continues AFTER the chunk it read with GET CHUNK.
    client.SendLine("GET AREA -1 0 TO 1 0 FROM wide AFTER 0 0 LIMIT 3");
    assert(client.ReadReply() == page + "*0\r\n" + more + "#f\r\n" + after + "_\r\n");
    client.SendLine("GET AREA 1 1 TO 2 2 FROM wide");
    assert(client.ReadLine() == "*0\r\n");
}

void TestTimeoutsAreBounded() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    auto catalog = std::make_shared<chunkdb::TableCatalog>(
        chunkdb::CatalogConfigFromStoreConfig([] {
            auto config = BaseStoreConfig();
            config.data_dir = TempDataDir("timeout-bounds");
            return config;
        }()));
    auto engine = std::make_shared<chunkdb::CommandEngine>(engine_cfg, catalog);
    for (const bool idle : {false, true}) {
        auto server_cfg = BaseServerConfig();
        (idle ? server_cfg.idle_connection_timeout_ms : server_cfg.client_io_timeout_ms) = 10'000'000'000'000ULL;
        bool refused = false;
        try {
            chunkdb::ChunkServer server(server_cfg, engine);
        } catch (const std::invalid_argument&) {
            refused = true;
        }
        assert(refused);
    }
}

void TestChunkPutRequiresHelloBeforePayload() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = true,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("chunkput-hello", store_cfg, engine_cfg, server_cfg);
    const std::size_t payload_bytes = harness.geometry().ChunkPayloadBytes();
    const std::size_t presence_bytes = (harness.geometry().ChunkBlockCount() + 7U) / 8U;
    const std::string form = ChunkFormOf(std::string(presence_bytes, '\xFF'), std::string(payload_bytes, '\x0F'));

    // Before HELLO: the statement is refused and the connection closed
    // before its frame is read, so unauthenticated clients cannot make the
    // server buffer.
    {
        RawClient client("127.0.0.1", harness.port);
        client.SendLine("SET CHUNK 0 0 IN default $1");
        assert(client.ReadLine() == "-ERR PROTOCOL reason=hello_required expected HELLO 3\r\n");
        assert(client.WaitForClose(std::chrono::seconds(5)));
    }

    RawClient client("127.0.0.1", harness.port);
    client.Login();
    client.SendLine("GET CHUNK 0 0 FROM default");
    assert(client.ReadLine() == "_\r\n");
    client.SendBytes("SET CHUNK 0 0 IN default $1\r\n" + Frame(form));
    (void)ReadVersion(client);
    client.SendLine("GET CHUNK 0 0 FROM default");
    assert(ParseChunkForm(client.ReadBulkText(), presence_bytes, payload_bytes).presence ==
           std::string(presence_bytes, '\xFF'));
}

class LargestChunkInputObserver final : public WorkerHandoffHook {
  public:
    std::uint64_t id = 0U;
    std::weak_ptr<chunkdb::ServerConnection> transport;
    std::chrono::milliseconds timeout{};
    std::atomic<std::size_t> renewals{0U};

    // Only the socket owner visits these hooks. A successful write must
    // buy a full interval, even when it ends a continuation buffer. Force
    // one would-block after progress and check that it buys no extra time.
    std::optional<int> PlainReplySendError(std::uint64_t connection, int) override {
        if (connection != id || !deadline_floor_) return std::nullopt;
        const auto current = transport.lock();
        assert(current && current->output_deadline && *current->output_deadline >= *deadline_floor_);
        if (renewals.load() == 0U && !blocked_deadline_) {
            blocked_deadline_ = current->output_deadline;
#ifdef _WIN32
            return WSAEWOULDBLOCK;
#else
            return EAGAIN;
#endif
        }
        if (blocked_deadline_) {
            assert(current->output_deadline == blocked_deadline_);
            blocked_deadline_.reset();
        }
        deadline_floor_.reset();
        ++renewals;
        return std::nullopt;
    }

    void Run(Point point, std::size_t value) override {
        if (point == Point::kAfterReplyBufferWrite) {
            if (const auto current = transport.lock(); current && current->reply_continuation)
                deadline_floor_ = Clock::now() + timeout;
            return;
        }
        if (value != id) return;
        switch (point) {
            case Point::kBeforeWorkerReceive: WorkerHandoffHook::Run(point, value); break;
            case Point::kAfterPayloadCreditQueued: credit_.store(Credit::kQueued); break;
            case Point::kAfterPayloadCreditGranted: credit_.store(Credit::kGranted); break;
            case Point::kAfterPayloadCreditRefused: credit_.store(Credit::kRefused); break;
            case Point::kAfterInputReadRegistered:
                {
                    std::lock_guard lock(mutex_);
                    registered_bytes_ = received();
                }
                changed_.notify_one();
                break;
            default: break;
        }
    }

    std::size_t ClientReadChunk(std::uint64_t connection, std::span<char>, std::size_t received) override {
        if (connection == id) received_.fetch_add(received, std::memory_order_relaxed);
        return received;
    }

    void ClientFrameProgress(std::uint64_t connection, const chunkdb::server_detail::ParameterFrameProgress* progress) override {
        if (connection != id) return;
        auto frame = progress ? std::make_shared<const chunkdb::server_detail::ParameterFrameProgress>(*progress) : nullptr;
#if defined(__cpp_lib_atomic_shared_ptr)
        frame_.store(std::move(frame), std::memory_order_release);
#else
        std::atomic_store_explicit(&frame_, std::move(frame), std::memory_order_release);
#endif
    }

    void WaitForReadRegistration(std::size_t sent) {
        chunkdb::test::FeedPhaseWatchdog::Phase("client: wait for read interest after " + std::to_string(sent) + " request bytes");
        std::unique_lock lock(mutex_);
        if (!changed_.wait_for(lock, std::chrono::seconds(60), [&] { return registered_bytes_ >= sent; }))
            throw std::runtime_error("server registered read interest after " + std::to_string(registered_bytes_) +
                " of " + std::to_string(sent) + " request bytes");
        assert(received() == sent);
    }

    [[nodiscard]] std::size_t received() const { return received_.load(std::memory_order_relaxed); }
    [[nodiscard]] std::string Describe() const {
        constexpr std::array names{"none", "queued", "granted", "refused"};
        std::string description = "server_request_bytes=" + std::to_string(received()) + " payload_credit=" +
            names[static_cast<std::size_t>(credit_.load())] + " reply_deadline_renewals=" + std::to_string(renewals.load());
#if defined(__cpp_lib_atomic_shared_ptr)
        const auto frame = frame_.load(std::memory_order_acquire);
#else
        const auto frame = std::atomic_load_explicit(&frame_, std::memory_order_acquire);
#endif
        if (frame) description += " " + frame->Describe();
        return description;
    }

  private:
    enum class Credit { kNone, kQueued, kGranted, kRefused };
    std::optional<Clock::time_point> deadline_floor_, blocked_deadline_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::size_t registered_bytes_ = 0U;
    std::atomic<std::size_t> received_{0U};
    std::atomic<Credit> credit_{Credit::kNone};
#if defined(__cpp_lib_atomic_shared_ptr)
    std::atomic<std::shared_ptr<const chunkdb::server_detail::ParameterFrameProgress>> frame_{};
#else
    // Some libc++ versions provide the free functions only.
    std::shared_ptr<const chunkdb::server_detail::ParameterFrameProgress> frame_{};
#endif
};

// The conditional write works for the largest geometry the server accepts:
// 1024x1024 blocks of 512 bits, a 64 MiB chunk.
void TestChunkPutIfLargestGeometry() {
    const auto input = std::make_shared<LargestChunkInputObserver>();
    auto store_cfg = BaseStoreConfig();
    store_cfg.geometry = {
        .large_chunk_width_chunks = 1,
        .large_chunk_height_chunks = 1,
        .chunk_width_blocks = 1024,
        .chunk_height_blocks = 1024,
        .block_bits = 512,
    };
    store_cfg.checkpoint_wal_bytes = 1ULL << 40U;
    store_cfg.checkpoint_update_interval = 1000;
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.client_io_timeout_ms = 60000;
    server_cfg.request_timing = std::make_shared<chunkdb::ServerRequestTiming>();
    ServerHarness harness("chunkput-largest", store_cfg, engine_cfg, server_cfg);
    const std::size_t payload_bytes = harness.geometry().ChunkPayloadBytes();
    const std::size_t presence_bytes = (harness.geometry().ChunkBlockCount() + 7U) / 8U;
    assert(payload_bytes == 64U * 1024U * 1024U);

    // Fault in the fixed-width reply buffer before the server starts its
    // write deadline. Reuse the upload storage for the second large GET.
    std::string seed(ChunkFormLimit(harness, "default") - chunkdb::kVarMaxChunkBytesLimit, '\0');
    RawClient client("127.0.0.1", harness.port);
    client.SendLine("HELLO 3");
    input->id = std::stoull(ReadHelloReply(client).at("connection_id"));
    input->transport = chunkdb::FeedDeliveryTestAccess::TransportConnection(*harness.server, input->id);
    input->timeout = std::chrono::milliseconds(server_cfg.client_io_timeout_ms);
    constexpr std::array requests{"seed_set", "seed_get", "conditional_set", "stale_set", "read_back"};
    const auto timing = std::make_shared<chunkdb::RequestTimingConnection>(0U, requests.size(), 1U);
    server_cfg.request_timing->Register(input->id, timing);
    const auto detail = [timing, input, requests] {
        std::string description = input->Describe() + " server_stages";
        const auto samples = timing->Snapshot();
        for (std::size_t i = 0; i < samples.size(); ++i) {
            const auto& sample = samples[i];
            const char* stage = "awaiting_input";
            if (sample.input) stage = "input_observed";
            if (sample.parsed) stage = "request_parsed";
            if (sample.executing) stage = "executing";
            if (sample.built) stage = "reply_built";
            if (sample.send_started) stage = "sending";
            if (sample.written) stage = "first_reply_bytes_written";
            description += " ";
            description += requests[i];
            description += "=";
            description += stage;
        }
        return description;
    };
    chunkdb::test::FeedPhaseWatchdog::SetTimeoutDetail(detail);
    client.SetStallDetail(detail);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, input.get());
    // Seed a known version before exercising the largest conditional replace.
    client.SendLine("SET BLOCK 0 0 IN default bits = b'" + std::string(512, '0') + "'");
    const auto version = ReadVersion(client);
    client.SendLine("GET CHUNK 0 0 FROM default");
    const auto seed_version = ParseChunkForm(client.ReadBulkText(std::move(seed)), presence_bytes, payload_bytes).version;
    assert(seed_version == version);
    const auto seed_renewals = input->renewals.load();
    assert(seed_renewals >= payload_bytes / 65536U);
    std::string payload(payload_bytes, '\0');
    for (std::size_t i = 0; i < payload.size(); i += 4093) {
        payload[i] = static_cast<char>(i % 251 + 1);
    }
    std::string frame = Frame(ChunkFormOf(std::string(presence_bytes, '\xFF'), payload));
    const std::string set = "SET CHUNK 0 0 IN default $1 IF VERSION " + std::to_string(version) + "\r\n";
    const std::string_view framed(frame);
    const auto body = framed.find('\n') + 1U;
    const auto terminator = framed.size() - 2U;
    std::size_t sent = input->received();
    const auto send_slice = [&](std::string_view slice) {
        client.SendBytes(slice);
        sent += slice.size();
        input->WaitForReadRegistration(sent);
    };
    // Send each suffix once the I/O owner has handled the prefix and is
    // registered for a fresh read, including after any worker handoff.
    send_slice(std::string_view(set).substr(0U, set.size() - 1U));
    send_slice(std::string_view(set).substr(set.size() - 1U));
    send_slice(framed.substr(0U, 2U));
    send_slice(framed.substr(2U, body - 2U));
    send_slice(framed.substr(body, 1U));
    send_slice(framed.substr(body + 1U, terminator - body - 1U));
    send_slice(framed.substr(terminator, 1U));
    client.SendBytes(framed.substr(terminator + 1U));
    const std::uint64_t written = ReadVersion(client);
    assert(written > version);
    client.SendBytes(set + frame);
    assert(client.ReadLine() == "-ERR VERSION_MISMATCH current=" + std::to_string(written) + " reason=version_mismatch\r\n");
    client.SendLine("GET CHUNK 0 0 FROM default");
    const auto read_back = ParseChunkForm(client.ReadBulkText(std::move(frame)), presence_bytes, payload_bytes);
    assert(input->renewals.load() - seed_renewals >= payload_bytes / 65536U);
    assert(read_back.version == written);
    assert(read_back.presence == std::string(presence_bytes, '\xFF'));
    assert(read_back.payload == payload);
    (void)timing->Take(std::chrono::seconds(5));
}

void TestWatchdogReportsIncompleteFrame() {
    const auto input = std::make_shared<LargestChunkInputObserver>();
    auto config = BaseServerConfig();
    config.client_io_timeout_ms = 60000U;
    ServerHarness harness("watchdog-incomplete-frame", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    {
        RawClient setup("127.0.0.1", harness.port);
        setup.SetReadDeadline(std::chrono::seconds(10));
        setup.Hello();
        setup.SendLine("CREATE TABLE notes (v text(8), marker u8 DEFAULT 0) CHUNK 4 x 4");
        const auto created = setup.ReadLine();
        if (created != "+OK\r\n") throw std::runtime_error("create watchdog fixture table: " + created);
    }
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3");
    input->id = std::stoull(ReadHelloReply(client).at("connection_id"));
#ifndef _WIN32
    input->HoldReceive(input->id);
    struct ReleaseReceive {
        WorkerHandoffHook& hook;
        ~ReleaseReceive() { hook.ReleaseReceive(); }
    } release_receive{*input};
#endif
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, input.get());

    constexpr std::string_view command = "SET BLOCK 0 0 IN notes v = $1\r";
    constexpr std::string_view prefix = "\n$4\r\nab";
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
    const auto before = input->received();
#ifndef _WIN32
    input->WaitReceiveHeld();
#endif
    client.SendBytes(command);
#ifndef _WIN32
    const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*harness.server, input->id);
    assert(connection);
    assert(chunkdb::server_detail::WaitForSocketReady(connection->socket, true, false, std::chrono::seconds(5), nullptr) ==
        chunkdb::server_detail::SocketWaitResult::kReady);
    input->ReleaseReceive();
#endif
    input->WaitForReadRegistration(before + command.size());
    client.SendBytes(prefix);
    const auto prefix_end = before + command.size() + prefix.size();
    input->WaitForReadRegistration(prefix_end);
    assert(input->Describe().find("frame=1 frame_phase=body body_bytes_received=2 body_bytes_declared=4 buffered_bytes=0") !=
        std::string::npos);
    client.SendBytes("cd\r");
    input->WaitForReadRegistration(prefix_end + 3U);

    // Withhold the final LF until the watchdog fires, well before the server's frame deadline.
    std::promise<std::string> captured;
    auto report = captured.get_future();
    {
        chunkdb::test::FeedPhaseWatchdog watchdog("IncompleteFrame", std::chrono::milliseconds(100),
            [input] { return input->Describe(); }, [&](std::string detail) { captured.set_value(std::move(detail)); });
        assert(report.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
        assert(report.get().find("frame=1 frame_phase=terminator body_bytes_received=4 body_bytes_declared=4 buffered_bytes=1") !=
            std::string::npos);
    }
    client.SendBytes("\n");
    assert(ReadVersion(client) != 0U);
    assert(input->Describe().find("frame_phase=") == std::string::npos);
}

void TestChunkGetLengthsAndForms() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("chunk-len", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);
    client.Hello();

    // 4x4 blocks of 4 bits: 8 payload bytes and 2 presence bytes, after the
    // version and the schema version.
    const auto geometry = harness.geometry();
    const std::size_t payload_bytes = geometry.ChunkPayloadBytes();
    const std::size_t presence_bytes = (geometry.ChunkBlockCount() + 7U) / 8U;
    const std::size_t form_bytes = 100U + presence_bytes + payload_bytes;
    assert(payload_bytes == 8U && form_bytes == 110U);

    // A never-written chunk is null, including a repeated cached read.
    client.SendLine("GET CHUNK 0 0 FROM default");
    assert(client.ReadLine() == "_\r\n");
    client.SendLine("GET CHUNK 0 0 FROM default COLUMNS bits");
    assert(client.ReadLine() == "_\r\n");

    const std::string zero_chunk(payload_bytes, '\0');
    client.SendBytes("SET CHUNK 0 0 IN default $1\r\n" + Frame(ChunkFormOf(std::string(presence_bytes, '\xFF'), zero_chunk)));
    const std::uint64_t version = ReadVersion(client);
    client.SendLine("GET CHUNK 0 0 FROM default");
    const std::string full = client.ReadBulkText();
    assert(full.size() == form_bytes);
    const auto state = ParseChunkForm(full, presence_bytes, payload_bytes);
    assert(state.version == version);
    assert(state.presence == "\xFF\xFF");
    assert(state.payload == zero_chunk);

    // COLUMNS naming the one column, and an area read, give the same form.
    client.SendLine("GET CHUNK 0 0 FROM default COLUMNS bits");
    assert(ParseChunkForm(client.ReadBulkText(), presence_bytes, payload_bytes).payload == zero_chunk);
    client.SendLine("GET AREA 0 0 TO 0 0 FROM default");
    assert(client.ReadReply() == "*1\r\n*3\r\n:0\r\n:0\r\n$" + std::to_string(form_bytes) + "\r\n" + full + "\r\n");

    // A sparse state: blocks 0 and 15 present.
    const std::string sparse = ChunkFormOf(std::string("\x01\x80", 2), std::string("\x0f", 1) + std::string(7, '\0'));
    client.SendBytes("SET CHUNK 1 0 IN default $1\r\n" + Frame(sparse));
    const std::uint64_t sparse_version = ReadVersion(client);
    client.SendLine("GET CHUNK 1 0 FROM default");
    const std::string sparse_back = client.ReadBulkText();
    assert(ParseChunkForm(sparse_back, presence_bytes, payload_bytes).version == sparse_version);
    assert(sparse_back.substr(32) == sparse.substr(32));
    client.SendLine("GET BLOCK 4 0 FROM default");
    assert(client.ReadReply() == BitsReply("\x0f"));
    client.SendLine("GET BLOCK 5 0 FROM default");
    assert(client.ReadLine() == "_\r\n");
}

void TestPipelinedCommandsSinglePacket() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("pipeline-single-packet", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);

    std::string payload = "HELLO 3\r\n";
    payload.reserve(220 * 6 + 128);
    for (int i = 0; i < 220; ++i) {
        payload += "PING\r\n";
    }
    payload += "SET BLOCK 0 0 IN default bits = b'1010'\r\n";
    payload += "GET BLOCK 0 0 FROM default\r\n";
    payload += "PING\r\n";
    client.SendBytes(payload);

    assert(ReadHelloReply(client).at("protocol") == "3");
    for (int i = 0; i < 220; ++i) {
        assert(client.ReadLine() == "+PONG\r\n");
    }
    (void)ReadVersion(client);
    assert(client.ReadReply() == BitsReply("\x05"));
    assert(client.ReadLine() == "+PONG\r\n");
}

class PipelineIoObserver : public chunkdb::FeedDeliveryTestHook {
  public:
    std::function<void(Point, std::size_t)> on_event;
    std::function<std::size_t(std::uint64_t, std::size_t, std::size_t)> write_limit;
    std::optional<std::chrono::milliseconds> flush_delay;

    std::chrono::milliseconds PipelineFlushDelay(std::chrono::milliseconds delay) const noexcept override {
        return flush_delay.value_or(delay);
    }

    void Run(Point point, std::size_t value) override {
        if (point == Point::kBeforeReplyBufferWrite) {
            std::lock_guard lock(mutex_);
            writes_.push_back(value);
        }
        if (on_event) on_event(point, value);
    }
    // A one-byte transport marker makes each parser fill independent of TCP
    // segmentation. All requests still run through the normal parser and writer.
    template <typename Client>
    void SendChunk(Client& client, std::uint64_t id, std::string bytes) {
        {
            std::lock_guard lock(mutex_);
            assert(input_.empty());
            if (id != input_id_) delivered_ = 0U;
            input_id_ = id;
            input_ = std::move(bytes);
        }
        client.SendBytes("~");
    }
    std::size_t ClientReadChunk(std::uint64_t id, std::span<char> buffer, std::size_t received) override {
        std::lock_guard lock(mutex_);
        if (id != input_id_ || input_.empty()) return received;
        assert(received == 1U && buffer.front() == '~' && input_.size() <= buffer.size());
        const auto size = input_.copy(buffer.data(), input_.size());
        input_.clear();
        delivered_ += size;
        changed_.notify_all();
        return size;
    }
    std::size_t ReplyWriteLimit(std::uint64_t id, std::size_t offset, std::size_t offered) override {
        return write_limit ? write_limit(id, offset, offered) : offered;
    }
    std::vector<std::size_t> TakeWrites() {
        std::lock_guard lock(mutex_);
        return std::exchange(writes_, {});
    }
    void WaitForOffset(std::size_t offset) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return delivered_ >= offset; }));
        assert(delivered_ == offset);
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<std::size_t> writes_;
    std::uint64_t input_id_ = 0U;
    std::size_t delivered_ = 0U;
    std::string input_;
};

struct PipelinePause {
    explicit PipelinePause(std::string_view stage) : stage(stage) {}
    void Hold() {
        std::unique_lock lock(mutex);
        entered = true;
        changed.notify_all();
        report(std::string("pipeline: paused at ") + std::string(stage));
        changed.wait(lock, [&] { return released; });
        report(std::string("pipeline: resumed from ") + std::string(stage));
    }
    void Wait() {
        chunkdb::test::FeedPhaseWatchdog::Phase(std::string("client: await pipeline pause at ") + std::string(stage));
        std::unique_lock lock(mutex);
        assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return entered; }));
    }
    void Release() {
        { std::lock_guard lock(mutex); released = true; }
        changed.notify_all();
    }
    void ExpireAfter(std::chrono::milliseconds interval) {
        std::unique_lock lock(mutex);
        (void)changed.wait_until(lock, Clock::now() + interval, [] { return false; });
    }
    std::mutex mutex;
    std::condition_variable changed;
    bool entered = false, released = false;
    const std::string_view stage;
    const std::function<void(std::string_view)> report = chunkdb::test::FeedPhaseWatchdog::Reporter();
};

// The quiet handoff has happened before the client starts its framed write.
// Each piece is consumed separately and the reply crosses writer ownership
// after its first byte. The frame, statement and following reply stay ordered.
template <typename Client>
void TestBytewiseRequestAfterIdleHandoff(bool tls) {
    PipelineIoObserver observer;
    std::promise<void> handoff;
    std::atomic<bool> signaled{false}, split_output{false};
    std::atomic<std::size_t> queued{0U}, reply_attempts{0U};
    auto config = OneWorkerConfig();
    config.tls_enabled = tls;
    ServerHarness harness(tls ? "bytewise-handoff-tls" : "bytewise-handoff-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    Client client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
    auto parked = handoff.get_future();
    observer.on_event = [&, id](auto point, std::size_t value) {
        if (value != id) return;
        if (point == PipelineIoObserver::Point::kBeforeWorkerIdleHandoff && !signaled.exchange(true))
            handoff.set_value();
        if (point == PipelineIoObserver::Point::kAfterStatementQueued) ++queued;
    };
    observer.write_limit = [&, id](std::uint64_t connection, std::size_t, std::size_t offered) {
        if (connection != id || !split_output.load()) return offered;
        ++reply_attempts;
        return std::size_t{1};
    };
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    assert(parked.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    split_output.store(true);

    const std::string prefix = "SET BLOCK 0 0 IN default bits = $1\r\n$1\r\n";
    const std::string write = prefix + "\x01\r\n";
    for (std::size_t offset = 0U; offset < write.size(); ++offset) {
        observer.SendChunk(client, id, write.substr(offset, 1U));
        observer.WaitForOffset(offset + 1U);
        if (offset + 1U == prefix.size()) {
            Client other("127.0.0.1", harness.port);
            other.SetReadDeadline(std::chrono::seconds(10)); other.Hello();
            other.SendLine("PING"); assert(other.ReadLine() == "+PONG\r\n");
            assert(queued.load() == 1U);
        }
    }
    const auto version = client.ReadLine();
    assert(version.starts_with(':') && version.ends_with("\r\n") && std::stoull(version.substr(1U)) > 0U);
    assert(queued.load() == 2U && reply_attempts.load() >= version.size());
    client.SendLine("GET BLOCK 0 0 FROM default");
    assert(client.ReadReply() == BitsReply("\x01"));
}

class PlainWorkerWaitHook final : public WorkerHandoffHook {
  public:
    explicit PlainWorkerWaitHook(bool expire = false) : expire_(expire) {}

    int PlainWorkerWaitTimeout(std::uint64_t id, int timeout_ms) const noexcept override {
        if (id != target || armed_.load()) return timeout_ms;
        static_assert(chunkdb::kPlainWorkerRetention > std::chrono::milliseconds(10));
        assert(timeout_ms >= 0 && timeout_ms <= chunkdb::kPlainWorkerRetention.count());
        // Let the test schedule readiness or a wake without racing the short
        // production timeout. The expiry case uses an actual bounded poll.
        return expire_ ? std::max(1, timeout_ms) : 30000;
    }

    void Run(Point point, std::size_t value) override {
        WorkerHandoffHook::Run(point, value);
        if (point == Point::kBeforeStatementStart && blocker != 0U && value == blocker) blocked.Hold();
        if (point == Point::kBeforeClientShutdown && hold_shutdown) shutting_down.Hold();
        if (point != Point::kBeforePlainWorkerWait) return;
        assert(no_spare == 0U || value != no_spare);
        if (value == target && !armed_.exchange(true)) waiting_.set_value();
    }

    std::size_t ClientReadChunk(std::uint64_t id, std::span<char> buffer, std::size_t received) override {
        if (id != target || !script_follow_on || !armed_.load()) return received;
        // Preserve a real readiness event and make request boundaries independent of TCP segmentation.
        assert(received == 1U && buffer.front() == '~');
        return std::string_view("GET BLOCK 0 0 FROM default\r\n").copy(buffer.data(), buffer.size());
    }

    void WaitArmed() {
        assert(waiting_.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    }

    std::uint64_t target = 0U, blocker = 0U, no_spare = 0U;
    bool script_follow_on = false, hold_shutdown = false;
    PipelinePause blocked{"the other statement worker"};
    PipelinePause shutting_down{"before shutting down client sockets"};

  private:
    const bool expire_;
    std::atomic<bool> armed_{false};
    std::promise<void> waiting_;
};

void TestPlainWorkerWait(bool expire) {
    PlainWorkerWaitHook hook(expire);
    auto config = OneWorkerConfig();
    config.worker_threads = 2U;
    ServerHarness harness(expire ? "plain-worker-wait-expires" : "plain-worker-follow-on", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient client("127.0.0.1", harness.port);
    hook.target = HelloId(client);
    hook.script_follow_on = true;
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);

    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitArmed();
    if (expire) hook.WaitHandoff(hook.target);
    client.SendBytes("~");
    assert(client.ReadLine() == "_\r\n");
    assert(hook.Queued(hook.target) == (expire ? 2U : 1U));
}

void TestQueuedWorkWakesPlainWorker() {
    PlainWorkerWaitHook hook;
    auto config = OneWorkerConfig();
    config.worker_threads = 2U;
    ServerHarness harness("plain-worker-shortage", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PipelinePause& pause; ~Release() { pause.Release(); } } release{hook.blocked};
    RawClient retained("127.0.0.1", harness.port);
    RawClient blocker("127.0.0.1", harness.port);
    RawClient queued("127.0.0.1", harness.port);
    hook.target = HelloId(retained);
    hook.blocker = HelloId(blocker);
    hook.no_spare = HelloId(queued);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);

    retained.SendLine("PING");
    assert(retained.ReadLine() == "+PONG\r\n");
    hook.WaitArmed();
    blocker.SendLine("PING");
    hook.blocked.Wait();
    queued.SendLine("PING");
    assert(queued.ReadLine() == "+PONG\r\n");
    hook.WaitHandoff(hook.target);
    hook.WaitHandoff(hook.no_spare);
    assert(hook.Queued(hook.target) == 1U && hook.Queued(hook.no_spare) == 1U);
    hook.blocked.Release();
    assert(blocker.ReadLine() == "+PONG\r\n");
    retained.SendLine("PING");
    assert(retained.ReadLine() == "+PONG\r\n");
    assert(hook.Queued(hook.target) == 2U);
}

// The other members of a replication group must hear from this one while
// writers wait for a quorum on every worker and more of them queue.
class PeerQueueHook final : public WorkerHandoffHook {
  public:
    void Run(Point point, std::size_t value) override {
        WorkerHandoffHook::Run(point, value);
        if (point == Point::kBeforeStatementStart) {
            // The worker owns the connection here.
            const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*server, value);
            if (value == peer && !connection->session.replication_peer)
                connection->session.replication_peer = std::make_shared<const chunkdb::MemberRecord>();
            {
                std::lock_guard lock(order_mutex_);
                order_.push_back(value);
            }
            if (value == blocker) blocked.Hold();
        }
    }
    std::vector<std::uint64_t> Order() {
        std::lock_guard lock(order_mutex_);
        return order_;
    }

    chunkdb::ChunkServer* server = nullptr;
    std::uint64_t peer = 0U, blocker = 0U;
    PipelinePause blocked{"the only statement worker"};

  private:
    std::mutex order_mutex_;
    std::vector<std::uint64_t> order_;
};

void TestReplicationPeerHasItsOwnWorkers() {
    PeerQueueHook hook;
    auto config = OneWorkerConfig();
    config.max_pending_clients = 1U;
    ServerHarness harness("replication-peer-queue", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PipelinePause& pause; ~Release() { pause.Release(); } } release{hook.blocked};
    RawClient peer("127.0.0.1", harness.port);
    RawClient blocker("127.0.0.1", harness.port);
    RawClient writer("127.0.0.1", harness.port);
    hook.server = harness.server.get();
    hook.peer = HelloId(peer);
    hook.blocker = HelloId(blocker);
    const auto queued = HelloId(writer);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    peer.SendLine("PING");
    assert(peer.ReadLine() == "+PONG\r\n");
    hook.WaitHandoff(hook.peer);

    blocker.SendLine("PING");
    hook.blocked.Wait();
    // The writer takes the only place in the queue.
    writer.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
    hook.WaitQueued(queued);
    // The only ordinary worker stays held.
    peer.SendLine("PING");
    assert(peer.ReadLine() == "+PONG\r\n");
    hook.blocked.Release();
    assert(blocker.ReadLine() == "+PONG\r\n");
    assert(writer.ReadLine().starts_with(':'));
    assert((hook.Order() == std::vector<std::uint64_t>{hook.peer, hook.blocker, queued}));
}

void TestKillWakesPlainWorkerPoll() {
    PlainWorkerWaitHook hook;
    auto config = OneWorkerConfig();
    config.worker_threads = 2U;
    ServerHarness harness("kill-plain-worker-poll", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient retained("127.0.0.1", harness.port);
    RawClient controller("127.0.0.1", harness.port);
    hook.target = HelloId(retained);
    (void)HelloId(controller);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);

    retained.SendLine("PING");
    assert(retained.ReadLine() == "+PONG\r\n");
    hook.WaitArmed();
    controller.SendLine("KILL CONNECTION " + std::to_string(hook.target));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    assert(retained.WaitForClose(std::chrono::seconds(5)) && retained.Received().empty());
}

void TestStopWakesPlainWorkerPoll() {
    PlainWorkerWaitHook hook;
    auto config = OneWorkerConfig();
    config.worker_threads = 2U;
    ServerHarness harness("stop-plain-worker-poll", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient retained("127.0.0.1", harness.port);
    hook.target = HelloId(retained);
    hook.HoldHandoff(hook.target);
    hook.hold_shutdown = true;
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);

    retained.SendLine("PING");
    assert(retained.ReadLine() == "+PONG\r\n");
    hook.WaitArmed();
    std::jthread stopper([&] { harness.server->Stop(); });
    struct Release {
        PlainWorkerWaitHook& hook;
        ~Release() { hook.ReleaseHandoff(); hook.shutting_down.Release(); }
    } release{hook};
    hook.shutting_down.Wait();
    // The worker's channel must release it before a socket shutdown can.
    hook.WaitHandoff(hook.target);
    hook.ReleaseHandoff();
    hook.shutting_down.Release();
    stopper.join();
    harness.JoinStopped();
    assert(retained.WaitForClose(std::chrono::seconds(5)));
}

#ifdef CHUNKDB_WITH_OPENSSL
class TlsWorkerWaitHook final : public WorkerHandoffHook {
  public:
    chunkdb::ChunkServer* server = nullptr;
    std::uint64_t target = 0U;

    int TlsWorkerWaitTimeout(std::uint64_t id, int timeout_ms) const noexcept override {
        if (id != target || armed_) return timeout_ms;
        assert(timeout_ms > 0);
        // Leave the registered wait open while the test schedules its event.
        return 30000;
    }

    void Run(Point point, std::size_t value) override {
        WorkerHandoffHook::Run(point, value);
        if (point != Point::kBeforeWorkerReceive || value != target || armed_) return;
        const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*server, target);
        assert(connection && !connection->worker_blocking);
        char byte{};
        assert(recv(connection->socket, &byte, 1, MSG_PEEK) < 0 && IsWouldBlockError());
        armed_ = true;
        waiting_.set_value();
    }

    void WaitArmed() {
        assert(waiting_.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    }

  private:
    bool armed_ = false; // Single worker, read and written only by that worker.
    std::promise<void> waiting_;
};

void TestTlsWorkerWait(bool queue_other_client) {
    TlsWorkerWaitHook hook;
    auto config = OneWorkerConfig();
    config.tls_enabled = true;
    config.tls_min_version = chunkdb::TlsMinVersion::k1_3;
    ServerHarness harness(queue_other_client ? "tls-worker-shortage" : "tls-worker-follow-on", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    TlsClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
    std::unique_ptr<TlsClient> other;
    std::uint64_t other_id = 0U;
    if (queue_other_client) {
        other = std::make_unique<TlsClient>("127.0.0.1", harness.port);
        other->SetReadDeadline(std::chrono::seconds(10));
        other->SendLine("HELLO 3");
        other_id = std::stoull(ReadHelloReply(*other).at("connection_id"));
    }
    hook.server = harness.server.get();
    hook.target = id;
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);

    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
    hook.WaitArmed();
    if (other) {
        // The first client stays quiet. The second has to complete without
        // waiting out the first client's extended readiness timeout.
        other->SendLine("PING");
        hook.WaitQueued(other_id);
        assert(other->ReadLine() == "+PONG\r\n");
    } else {
        // Both follow-on requests arrive in one TLS record after the wait
        // has been armed on the empty socket.
        client.SendBytes("GET BLOCK 0 0 FROM default\r\nPING\r\n");
        assert(client.ReadLine() == "_\r\n");
        assert(client.ReadLine() == "+PONG\r\n");
    }
    hook.WaitHandoff(id);
    assert(hook.Queued(id) == 1U);
}
#endif

template <typename Client>
void TestLargePartialBodyReleasesWorker(bool tls) {
    struct BodyObserver : chunkdb::FeedDeliveryTestHook {
        PipelinePause before_read{"idle I/O before reading pipelined input"};
        std::atomic<bool> pause_scan{true};
        std::atomic<bool> observe_body{true};
        std::atomic<std::size_t> queued{0U};
        chunkdb::ChunkServer* server = nullptr;
        std::uint64_t id = 0U;
        std::string prefix;
        std::mutex mutex;
        std::condition_variable changed;
        std::size_t received = 0U;
        std::thread::id worker{};

        void Run(Point point, std::size_t value) override {
            if (point == Point::kBeforeQueuedStopScan && pause_scan.exchange(false)) before_read.Hold();
            if (value != id) return;
            if (point == Point::kAfterStatementQueued) ++queued;
            if (point == Point::kBeforeStatementStart && queued.load() == 1U) {
                const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*server, id);
                assert(connection && std::string_view(connection->pending.bytes).substr(connection->pending.cursor) == prefix);
                std::lock_guard lock(mutex);
                worker = std::this_thread::get_id();
            }
        }
        std::size_t ClientReadChunk(std::uint64_t connection, std::span<char>, std::size_t count) override {
            if (connection != id || !observe_body.load()) return count;
            {
                std::lock_guard lock(mutex);
                assert(std::this_thread::get_id() != worker);
                received += count;
            }
            changed.notify_all();
            return count;
        }
        void WaitForBytes(std::size_t offset) {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return received >= offset; }));
            assert(received == offset);
        }
    } observer;
    auto config = OneWorkerConfig();
    config.tls_enabled = tls;
    config.client_io_timeout_ms = 30000U;
    ServerHarness harness(tls ? "large-partial-body-tls" : "large-partial-body-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PipelinePause& pause; ~Release() { pause.Release(); } } release{observer.before_read};
    Client other("127.0.0.1", harness.port);
    other.SetReadDeadline(std::chrono::seconds(10));
    other.Hello();
    other.SendLine("CREATE TABLE payload (kind u8 DEFAULT 0, v bytes(8193)) CHUNK 4 x 4");
    assert(other.ReadLine() == "+OK\r\n");

    Client writer("127.0.0.1", harness.port);
    writer.SetReadDeadline(std::chrono::seconds(10));
    writer.SendLine("HELLO 3");
    observer.id = std::stoull(ReadHelloReply(writer).at("connection_id"));
    observer.server = harness.server.get();
    observer.prefix = "SET BLOCK 0 0 IN payload v=$1\r\n$8193\r";
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    chunkdb::FeedDeliveryTestAccess::WakeTransport(*harness.server);
    observer.before_read.Wait();
    const auto first_send = "PING\r\n" + observer.prefix;
    writer.SendBytes(first_send);
    observer.before_read.Release();
    assert(writer.ReadLine() == "+PONG\r\n");
    std::size_t received = first_send.size();
    const auto send_part = [&](std::string_view part) {
        writer.SendBytes(std::string(part));
        received += part.size();
        observer.WaitForBytes(received);
    };
    const auto ping_while_incomplete = [&] {
        other.SetReadDeadline(std::chrono::seconds(10));
        other.SendLine("PING");
        assert(other.ReadLine() == "+PONG\r\n");
        assert(observer.queued.load() == 1U);
    };
    std::string body(8193U, 'x');
    body[4095U] = '\r';
    body[4096U] = '\n';
    body.back() = '\0';
    const std::string_view bytes(body);
    send_part("\n");
    send_part(bytes.substr(0U, 4095U));
    send_part(bytes.substr(4095U, 1U));
    send_part(bytes.substr(4096U, 4096U));
    ping_while_incomplete();
    send_part(bytes.substr(8192U));
    send_part("\r");
    ping_while_incomplete();
    send_part("\nPING\r\n");
    observer.observe_body.store(false);
    (void)ReadVersion(writer);
    assert(writer.ReadLine() == "+PONG\r\n");
    writer.SendLine("GET BLOCK 0 0 FROM payload COLUMNS v");
    assert(writer.ReadReply() == "*1\r\n" + Frame(body));
}

void TestBufferedWorkerStatementTimesOut() {
    PipelineIoObserver observer;
    PipelinePause publication("buffered statement publication");
    ServerHarness harness("buffered-worker-statement-timeout", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release { PipelinePause& pause; ~Release() { pause.Release(); } } release{publication};
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3 WITH statement_timeout_ms=200");
    const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
    observer.on_event = [&, id](auto point, std::size_t value) {
        if (point == PipelineIoObserver::Point::kBeforeBufferedStatementPublication && value == id) publication.Hold();
    };
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(client, id, "PING\r\nSET BLOCK 0 0 IN default bits = b'1000'\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    publication.Wait();
    publication.ExpireAfter(std::chrono::milliseconds(300));
    publication.Release();
    assert(client.ReadLine().starts_with("-ERR TIMEOUT applied=false"));
    client.SendLine("GET BLOCK 0 0 FROM default"); assert(client.ReadLine() == "_\r\n");
}

template <typename Client> void TestPipelinedReplyGathering(bool tls) {
    PipelineIoObserver observer;
    auto config = BaseServerConfig();
    config.tls_enabled = tls;
    ServerHarness harness(tls ? "gathered-replies-tls" : "gathered-replies", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    Client client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
    assert(observer.TakeWrites() == std::vector<std::size_t>{7U});

    std::string batch = "PING\npInG\r\n";
    for (std::size_t i = 2U; i < 18U; ++i) batch += "PING\r\n";
    observer.SendChunk(client, id, std::move(batch));
    for (std::size_t i = 0U; i < 18U; ++i) assert(client.ReadLine() == "+PONG\r\n");
    assert((observer.TakeWrites() == std::vector<std::size_t>{112U, 14U}));

    observer.SendChunk(client, id, "PING\r\nQUIT\r\nPING\r\nPING\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    const auto error = client.ReadLine();
    assert(error == "-ERR UNKNOWN_COMMAND reason=unknown_command column 1: unknown statement 'QUIT'; the CQL reference lists every statement\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    assert((observer.TakeWrites() == std::vector<std::size_t>{7U, error.size() + 14U}));

    observer.SendChunk(client, id, "SET BLOCK 0 0 IN default bits = b'1000'\r\nPING\r\nPING\r\n");
    const auto version = client.ReadLine();
    assert(version.starts_with(':'));
    assert(client.ReadLine() == "+PONG\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    assert((observer.TakeWrites() == std::vector<std::size_t>{version.size(), 14U}));
}

template <typename Client> void TestPipelinedDataReplyGathering(bool tls) {
    PipelineIoObserver observer;
    observer.flush_delay = std::chrono::seconds(10);
    auto config = BaseServerConfig();
    config.tls_enabled = tls;
    config.max_line_bytes = 128U;
    ServerHarness harness(tls ? "gathered-data-tls" : "gathered-data", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    Client client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);

    client.SendLine("GET BLOCK 0 0 FROM default");
    assert(client.ReadReply() == "_\r\n");
    assert(observer.TakeWrites() == std::vector<std::size_t>{3U});
    client.SendLine("GET BLOCK 0 0 FROM missing");
    const auto expected_error = client.ReadReply();
    assert(expected_error.starts_with("-ERR NO_TABLE"));
    assert(observer.TakeWrites() == std::vector<std::size_t>{expected_error.size()});

    observer.SendChunk(client, id, "GET BLOCK 0 0 FROM default\r\nGET BLOCK 0 0 FROM missing\r\n"
        "sEt BLOCK 0 0 IN default bits = b'1000'\nGET BLOCK 0 0 FROM default\r\nGET BLOCK 1 0 FROM default\r\n");
    assert(client.ReadReply() == "_\r\n");
    assert(client.ReadReply() == expected_error);
    const auto version = client.ReadReply();
    assert(version.starts_with(':'));
    const auto bits = BitsReply("\x01");
    assert(client.ReadReply() == bits);
    assert(client.ReadReply() == "_\r\n");
    assert((observer.TakeWrites() == std::vector<std::size_t>{3U + expected_error.size() + version.size(), bits.size() + 3U}));

    observer.SendChunk(client, id, "GET BLOCK 1 0 FROM default\r\nGET BLOCK 1 0 FROM default\r\nGET BLOCK " +
        std::string(config.max_line_bytes, 'x') + "\r\nSET BLOCK 1 0 IN default bits = b'1000'\r\n");
    assert(client.ReadReply() == "_\r\n");
    assert(client.ReadReply() == "_\r\n");
    const auto terminal = client.ReadReply();
    assert(terminal == "-ERR PROTOCOL reason=request_line_limit request line exceeds max_line_bytes\r\n");
    assert(client.WaitForClose(std::chrono::seconds(5)) && client.Received().empty());
    assert((observer.TakeWrites() == std::vector<std::size_t>{6U, terminal.size()}));

    Client check("127.0.0.1", harness.port);
    check.SetReadDeadline(std::chrono::seconds(10));
    check.Hello();
    check.SendLine("GET BLOCK 1 0 FROM default");
    assert(check.ReadReply() == "_\r\n");
}

void TestPipelinedDataReplyByteBudget() {
    PipelineIoObserver observer;
    observer.flush_delay = std::chrono::seconds(10);
    ServerHarness harness("pipeline-reply-bytes", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    const auto id = HelloId(client);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    client.SendLine("CREATE TABLE payload (kind u8 DEFAULT 0, v bytes(4096)) CHUNK 4 x 4");
    assert(client.ReadLine() == "+OK\r\n");
    const std::string small(2035U, 's'), large(4096U, 'l');
    client.SendBytes("SET BLOCK 0 0 IN payload v=$1\r\n" + Frame(small));
    (void)ReadVersion(client);
    client.SendBytes("SET BLOCK 1 0 IN payload v=$1\r\n" + Frame(large));
    (void)ReadVersion(client);
    (void)observer.TakeWrites();
    const auto small_reply = "*1\r\n$2035\r\n" + small + "\r\n";
    const auto large_reply = "*1\r\n$4096\r\n" + large + "\r\n";
    assert(small_reply.size() == 2048U);
    const std::string get_small = "GET BLOCK 0 0 FROM payload COLUMNS v\r\n";
    const std::string get_large = "GET BLOCK 1 0 FROM payload COLUMNS v\r\n";
    {
        auto credit = chunkdb::FeedDeliveryTestAccess::ReservePipelineReplyCredit(*harness.server, 16777216U);
        assert(credit);
        observer.SendChunk(client, id, get_small + get_small);
        assert(client.ReadReply() == small_reply);
        assert(client.ReadReply() == small_reply);
        assert((observer.TakeWrites() == std::vector<std::size_t>{small_reply.size(), small_reply.size()}));
    }
    observer.SendChunk(client, id, get_small + get_small + get_small + get_large);
    for (std::size_t i = 0U; i < 3U; ++i) assert(client.ReadReply() == small_reply);
    assert(client.ReadReply() == large_reply);
    assert((observer.TakeWrites() == std::vector<std::size_t>{4096U, small_reply.size(), large_reply.size()}));
}

void TestPipelinedDataSplitAtEveryByte() {
    PipelineIoObserver observer;
    ServerHarness harness("pipeline-data-splits", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    std::string batch = "GET BLOCK 1 0 FROM default\nSET BLOCK 0 0 IN default bits = b'1000'\r\n"
        "GET BLOCK 0 0 FROM default\n";
    const auto value_at = batch.find("1000");
    for (std::size_t split = 1U; split < batch.size(); ++split) {
        const bool odd = split % 2U != 0U;
        batch.replace(value_at, 4U, odd ? "1000" : "0100");
        RawClient client("127.0.0.1", harness.port);
        client.SetReadDeadline(std::chrono::seconds(10));
        const auto id = HelloId(client);
        if (split == 1U) chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
        observer.SendChunk(client, id, batch.substr(0U, split));
        observer.WaitForOffset(split);
        observer.SendChunk(client, id, batch.substr(split));
        assert(client.ReadReply() == "_\r\n");
        (void)ReadVersion(client);
        assert(client.ReadReply() == BitsReply(odd ? "\x01" : "\x02"));
        observer.WaitForOffset(batch.size());
        client.ShutdownWrite();
        assert(client.WaitForClose(std::chrono::seconds(5)) && client.Received().empty());
    }
}

void TestKillWithGatheredReply() {
    PipelineIoObserver observer;
    ServerHarness harness("kill-gathered-reply", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    const auto id = HelloId(client);
    // Resolve the record before the worker takes its mutex. Stop scans the
    // registry while holding its mutex and then takes each record mutex.
    const auto record = chunkdb::FeedDeliveryTestAccess::Record(*harness.server, id);
    observer.on_event = [record, id](auto point, std::size_t value) {
        // Model a KILL that found the connection before the worker took its
        // record lock and published the flag just before this PING was registered.
        if (point == PipelineIoObserver::Point::kBeforeBufferedStatementPublication && value == id)
            record->killed.store(true);
    };
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(client, id, "PING\r\nPING\r\nPING\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    assert(client.ReadLine() == "-ERR CANCELLED applied=false reason=connection_killed connection killed before the statement commit decision\r\n");
    assert(client.WaitForClose(std::chrono::seconds(5)) && client.Received().empty());
}

void TestPipelinedRequestsSplitAtEveryByte() {
    PipelineIoObserver observer;
    ServerHarness harness("pipeline-byte-splits", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    const std::string batch = "PING\r\nSET BLOCK 0 0 IN default bits = $1\r\n$1\r\n\x01\r\nPING\r\nPING\r\n";
    for (std::size_t split = 1U; split < batch.size(); ++split) {
        RawClient client("127.0.0.1", harness.port);
        client.SetReadDeadline(std::chrono::seconds(10));
        client.SendLine("HELLO 3");
        const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
        if (split == 1U)
            chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
        observer.SendChunk(client, id, batch.substr(0U, split));
        observer.WaitForOffset(split);
        observer.SendChunk(client, id, batch.substr(split));
        assert(client.ReadLine() == "+PONG\r\n");
        (void)ReadVersion(client);
        assert(client.ReadLine() == "+PONG\r\n");
        assert(client.ReadLine() == "+PONG\r\n");
        observer.WaitForOffset(batch.size());
    }
}

void TestPipelinedTransactionBoundary() {
    PipelineIoObserver observer;
    observer.flush_delay = std::chrono::seconds(10);
    ServerHarness harness("pipeline-transaction", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = chunkdb::txn_test::kTxnDuration}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    const auto id = HelloId(client);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    const std::string get = "GET BLOCK 0 0 FROM default\r\n";
    observer.SendChunk(client, id, get + get + "BEGIN\r\nSET BLOCK 0 0 IN default bits = b'1000'\r\n" +
        get + get + "ROLLBACK\r\n" + get + get);
    assert(client.ReadLine() == "_\r\n");
    assert(client.ReadLine() == "_\r\n");
    assert(client.ReadLine() == "+OK\r\n");
    assert(client.ReadLine() == "_\r\n");
    const auto bits = BitsReply("\x01");
    assert(client.ReadReply() == bits);
    assert(client.ReadReply() == bits);
    assert(client.ReadLine() == "+OK\r\n");
    assert(client.ReadLine() == "_\r\n");
    assert(client.ReadLine() == "_\r\n");
    assert((observer.TakeWrites() == std::vector<std::size_t>{6U, 5U, 3U, bits.size(), bits.size(), 5U, 6U}));
    observer.SendChunk(client, id, "BEGIN\r\nCOMMIT\r\n" + get + get);
    assert(client.ReadLine() == "+OK\r\n");
    assert(client.ReadLine() == "_\r\n");
    assert(client.ReadLine() == "_\r\n");
    assert(client.ReadLine() == "_\r\n");
    assert((observer.TakeWrites() == std::vector<std::size_t>{5U, 3U, 6U}));
}

void TestPipelinedStatementTimeoutBoundary() {
    PipelineIoObserver observer;
    ServerHarness harness("pipeline-statement-timeout", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3 WITH statement_timeout_ms=10000");
    const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(client, id, "GET BLOCK 0 0 FROM default\r\nGET BLOCK 0 0 FROM default\r\n");
    assert(client.ReadReply() == "_\r\n");
    assert(client.ReadReply() == "_\r\n");
    assert((observer.TakeWrites() == std::vector<std::size_t>{3U, 3U}));
}

template <typename Client> void TestPipelinedDataFlushWhileExecuting(bool tls, bool expire) {
    PipelineIoObserver observer;
    PipelinePause executing("buffered point execution"), resume("deferred output resume");
    PipelinePause diagnostic("deferred timeout log sink");
    std::promise<void> worker_closed;
    auto closed = worker_closed.get_future();
    std::atomic<bool> reported_close{false};
    constexpr std::string_view timeout_message = "reply progress deadline exceeded after 1 of 3 bytes in the current reply buffer";
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn, [&](const std::string& line) {
        if (expire && line.find(timeout_message) != std::string::npos) diagnostic.Hold();
    });
    auto config = BaseServerConfig();
    config.tls_enabled = tls;
    if (expire) config.client_io_timeout_ms = 1000U;
    ServerHarness harness(expire ? "pipeline-deferred-output-deadline" : "pipeline-flush-during-execution", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release {
        PipelinePause& executing;
        PipelinePause& resume;
        PipelinePause& diagnostic;
        ~Release() { executing.Release(); resume.Release(); diagnostic.Release(); }
    } release{executing, resume, diagnostic};
    Client client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
    observer.on_event = [&](auto point, std::size_t value) {
        using Point = PipelineIoObserver::Point;
        if (expire && point == Point::kAfterWorkerClose && !reported_close.exchange(true)) worker_closed.set_value();
        if (value != id) return;
        if (point == (expire ? Point::kBeforeBufferedStatementPublication : Point::kBeforeBufferedPointExecution))
            executing.Hold();
        if (expire && point == Point::kBeforeTimedReplyResume) resume.Hold();
    };
    observer.write_limit = [id](std::uint64_t connection, std::size_t offset, std::size_t offered) {
        return connection == id && offset == 0U && offered == 3U ? 1U : offered;
    };
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(client, id, "GET BLOCK 0 0 FROM default\r\nSET BLOCK 0 0 IN default bits = b'1000'\r\n"
        "GET BLOCK 0 0 FROM default\r\n");
    executing.Wait();
    if (expire) {
        resume.Wait();
        resume.ExpireAfter(std::chrono::milliseconds(config.client_io_timeout_ms));
        resume.Release();
        diagnostic.Wait();
        const bool peer_closed = client.WaitForClose(std::chrono::seconds(5));
        executing.Release();
        const bool closed_while_logging = closed.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
        diagnostic.Release();
        assert(peer_closed && client.Received() == "_" && closed_while_logging);
        assert(logs.WaitContains(timeout_message, std::chrono::seconds(5)));
        RawClient inspector("127.0.0.1", harness.port);
        (void)HelloId(inspector);
        inspector.SendLine("GET BLOCK 0 0 FROM default");
        assert(inspector.ReadReply() == "_\r\n");
        return;
    }
    assert(client.ReadReply() == "_\r\n");
    assert((observer.TakeWrites() == std::vector<std::size_t>{3U, 3U}));
    executing.Release();
    (void)ReadVersion(client);
    assert(client.ReadReply() == BitsReply("\x01"));
}

void TestDeferredPipelineTimerAllocationFailure(bool deadline) {
    PipelineIoObserver observer;
    PipelinePause publishing("buffered point publication");
    std::promise<void> worker_closed;
    auto closed = worker_closed.get_future();
    std::atomic<bool> reported_close{false};
    ServerHarness harness(deadline ? "pipeline-deadline-allocation" : "pipeline-map-allocation", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    struct Release { PipelinePause& pause; ~Release() { pause.Release(); } } release{publishing};
    RawClient target("127.0.0.1", harness.port), fast("127.0.0.1", harness.port);
    const auto id = HelloId(target);
    (void)HelloId(fast);
    observer.on_event = [&](auto point, std::size_t value) {
        using Point = PipelineIoObserver::Point;
        if (point == (deadline ? Point::kBeforeDeferredPipelineDeadline : Point::kBeforeDeferredPipelineInsert))
            throw std::bad_alloc{};
        if (point == Point::kBeforeBufferedStatementPublication && value == id) publishing.Hold();
        if (point == Point::kAfterWorkerClose && !reported_close.exchange(true)) worker_closed.set_value();
    };
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(target, id, "GET BLOCK 0 0 FROM default\r\nSET BLOCK 0 0 IN default bits = b'1000'\r\n");
    publishing.Wait();
    assert(target.WaitForClose(std::chrono::seconds(5)) && target.Received().empty());
    fast.SendLine("PING");
    assert(fast.ReadLine() == "+PONG\r\n");
    publishing.Release();
    assert(closed.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    fast.SendLine("GET BLOCK 0 0 FROM default");
    assert(fast.ReadReply() == "_\r\n");
    assert(chunkdb::FeedDeliveryTestAccess::ReservePipelineReplyCredit(*harness.server, 16777216U));
}

void TestReclaimRegisteredDeferredPipeline() {
    PipelineIoObserver observer;
    PipelinePause executing("buffered point execution"), registered("deferred socket registered");
    std::promise<std::uint64_t> release_queued;
    auto released_token = release_queued.get_future();
    std::atomic<std::size_t> filler_bytes{0U};
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    ServerHarness harness("pipeline-reclaim-registered", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release {
        PipelinePause& executing;
        PipelinePause& registered;
        ~Release() { executing.Release(); registered.Release(); }
    } release{executing, registered};
    RawClient slow("127.0.0.1", harness.port, 4096);
    const auto id = HelloId(slow);
    observer.write_limit = [id](auto connection, auto offset, auto offered) {
        return connection == id && offset == 0U && offered == 3U ? 1U : offered;
    };
    observer.on_event = [&](auto point, std::size_t value) {
        using Point = PipelineIoObserver::Point;
        if (point == Point::kBeforeBufferedPointExecution && value == id) executing.Hold();
        if (point == Point::kAfterReplyBufferWrite && value == 1U && filler_bytes.load() == 0U)
            filler_bytes.store(chunkdb::FeedDeliveryTestAccess::FillActiveClientSendQueue(*harness.server, 4096));
        if (point == Point::kAfterDeferredPipelineRegistered && value == id) registered.Hold();
        if (point == Point::kAfterPipelineReleaseQueued) release_queued.set_value(value);
    };
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(slow, id, "GET BLOCK 0 0 FROM default\r\nSET BLOCK 0 0 IN default bits = b'1000'\r\n"
        "GET BLOCK 0 0 FROM default\r\n");
    executing.Wait();
    registered.Wait();
    const auto filled = filler_bytes.load();
    assert(filled > 0U);
    executing.Release();
    assert(released_token.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    assert(released_token.get() != 0U);
    registered.Release();

    // The slow client still has a full receive window. The only worker must
    // be available to another client before the slow one drains anything.
    RawClient fast("127.0.0.1", harness.port);
    (void)HelloId(fast);
    fast.SendLine("PING");
    assert(fast.ReadLine() == "+PONG\r\n");

    slow.SetReadDeadline(std::chrono::seconds(10));
    std::string first;
    slow.ReadExactTo(1U, [&](std::string_view bytes) { first.append(bytes); });
    assert(first == "_");
    slow.ReadExactTo(filled, [](std::string_view bytes) { assert(bytes.find_first_not_of('x') == std::string_view::npos); });
    assert(slow.ReadLine() == "\r\n");
    assert(slow.ReadLine() == ":1\r\n");
    assert(slow.ReadReply() == BitsReply("\x01"));
    slow.ShutdownWrite();
    assert(slow.WaitForClose(std::chrono::seconds(5)) && slow.Received().empty());
}

void TestPipelinedAuthenticatedAdmission(bool expire_refusal) {
    PipelineIoObserver observer;
    PipelinePause first_statement("first statement start"), resume("refusal handoff");
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    auto config = BaseServerConfig();
    if (expire_refusal) config.client_io_timeout_ms = 2000U;
    ServerHarness harness(expire_refusal ? "pipeline-user-refusal-deadline" : "pipeline-user-admission",
        BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = true}, config);
    struct Release {
        PipelinePause& first;
        PipelinePause& resume;
        ~Release() { first.Release(); resume.Release(); }
    } release{first_statement, resume};
    FreezeUserAdmission(harness);
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(15));
    std::uint64_t id = 0U;
    assert(LoginReply(client, kAdminUser, kAdminPassword, &id) == "%15\r\n");
    auto& users = *harness.saved_engine_config.users;
    users.SetLimits(kAdminUser, std::nullopt, 1U);
    const auto admission = users.AuthenticationSnapshot(kAdminUser)->state;

    observer.on_event = [&](auto point, std::size_t value) {
        using Point = PipelineIoObserver::Point;
        if (value != id) return;
        if (point == Point::kBeforeStatementStart) first_statement.Hold();
        if (expire_refusal && point == Point::kBeforeTimedReplyResume) resume.Hold();
    };
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(client, id, "GET BLOCK 0 0 FROM default\r\nPING\r\n");
    first_statement.Wait();
    std::string response;
    bool received;
    {
        // The first command was admitted. Hold the lock its successor needs.
        std::lock_guard lock(admission->mutex);
        first_statement.Release();
        received = client.ReadLineWithin(std::chrono::seconds(2), &response);
    }
    assert(received && response == "_\r\n");
    if (!expire_refusal) {
        assert(client.ReadLine().starts_with("-ERR RATE_LIMITED reason=statements_per_sec"));
        return;
    }
    resume.Wait();
    resume.ExpireAfter(std::chrono::milliseconds(config.client_io_timeout_ms));
    resume.Release();
    assert(client.WaitForClose(std::chrono::seconds(5)));
    assert(client.Received().empty());
    assert(logs.Contains("reply progress deadline exceeded after 0 of "));
}

void TestPipelinedReplyDeadline(bool handoff) {
    PipelineIoObserver observer;
    PipelinePause resume(handoff ? "short-write handoff" : "buffered PING publication");
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    auto config = BaseServerConfig();
    config.client_io_timeout_ms = 1000U;
    ServerHarness harness(handoff ? "pipeline-resumed-output-deadline" : "pipeline-first-output-deadline", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PipelinePause& pause; ~Release() { pause.Release(); } } release{resume};
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    observer.write_limit = [=](std::uint64_t connection, std::size_t offset, std::size_t offered) {
        if (!handoff || connection != id || offset != 0U) return offered;
        assert(offered == 14U);
        return std::size_t{3};
    };
    observer.on_event = [&](auto point, std::size_t value) {
        using Point = PipelineIoObserver::Point;
        if (point == (handoff ? Point::kBeforeTimedReplyResume : Point::kBeforeBufferedStatementPublication) &&
            value == id) resume.Hold();
    };
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(client, id, "PING\r\nPING\r\n");
    resume.Wait();
    // The first reply is ready. On handoff the short write has already
    // refreshed the deadline. In both cases the next write is too late.
    resume.ExpireAfter(std::chrono::milliseconds(config.client_io_timeout_ms));
    resume.Release();
    assert(client.WaitForClose(std::chrono::seconds(5)));
    assert(client.Received() == (handoff ? "+PO" : ""));
    assert(logs.Contains(handoff ? "reply progress deadline exceeded after 3 of 14 bytes in the current reply buffer" :
        "reply progress deadline exceeded after 0 of 14 bytes in the current reply buffer"));
}

void TestPipelinedSlowReader() {
    PipelineIoObserver observer;
    observer.flush_delay = std::chrono::seconds(10);
    PipelinePause first_statement("first statement start"), resume("short-write handoff");
    std::promise<void> other_queued;
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    ServerHarness harness("pipeline-slow-reader", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release {
        PipelinePause& first;
        PipelinePause& resume;
        ~Release() { first.Release(); resume.Release(); }
    } release{first_statement, resume};
    RawClient slow("127.0.0.1", harness.port);
    slow.SetReadDeadline(std::chrono::seconds(10));
    const auto slow_id = HelloId(slow);
    RawClient fast("127.0.0.1", harness.port);
    fast.SetReadDeadline(std::chrono::seconds(10));
    const auto fast_id = HelloId(fast);

    observer.write_limit = [slow_id](std::uint64_t connection, std::size_t offset, std::size_t offered) {
        if (connection != slow_id || offset != 0U) return offered;
        assert(offered == 13U);
        return std::size_t{2};
    };
    observer.on_event = [&](auto point, std::size_t value) {
        using Point = PipelineIoObserver::Point;
        if (point == Point::kBeforeStatementStart && value == slow_id) first_statement.Hold();
        if (point == Point::kAfterStatementQueued && value == fast_id) other_queued.set_value();
        if (point == Point::kBeforeTimedReplyResume && value == slow_id) resume.Hold();
    };

    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &observer);
    observer.SendChunk(slow, slow_id, "GET BLOCK 0 0 FROM default\r\nGET BLOCK 0 0 FROM default\r\nPING\r\n");
    first_statement.Wait();
    fast.SendLine("PING");
    assert(other_queued.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    first_statement.Release();

    resume.Wait();
    fast.SetReadDeadline(std::chrono::seconds(10));
    assert(fast.ReadLine() == "+PONG\r\n");
    resume.Release();
    slow.SetReadDeadline(std::chrono::seconds(10));
    assert(slow.ReadLine() == "_\r\n");
    assert(slow.ReadLine() == "_\r\n");
    assert(slow.ReadLine() == "+PONG\r\n");
    slow.ShutdownWrite();
    assert(slow.WaitForClose(std::chrono::seconds(5)));
    assert(slow.Received().empty());
}

void TestBlockBatchRoundTrips() {
    ServerHarness harness("block-batch-wire", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    for (const auto* table : {"separate", "batched"}) {
        client.SendLine(std::string("CREATE TABLE ") + table + " (v u8) CHUNK 4 x 4");
        assert(client.ReadLine() == "+OK\r\n");
    }

    struct Traffic {
        std::size_t statements = 0U;
        std::size_t reply_bytes = 0U;
    };
    const auto exchange = [&](Traffic& traffic, const std::string& request) {
        ++traffic.statements;
        client.SendBytes(request);
        auto reply = client.ReadReply();
        traffic.reply_bytes += reply.size();
        return reply;
    };
    const std::array<std::string_view, 4> points{"0 0", "3 0", "1 2", "3 3"};
    Traffic plain_writes;
    for (std::size_t i = 0U; i < points.size(); ++i)
        assert(exchange(plain_writes, "SET BLOCK " + std::string(points[i]) + " IN separate v = " +
            std::to_string(i + 1U) + "\r\n").starts_with(":"));
    const auto value = [](char byte) { return Frame(std::string(1U, byte) + std::string(7U, '\0')); };
    Traffic batch_write;
    assert(exchange(batch_write,
        "SET CHUNK 0 0 IN batched BLOCKS (SET 0 0 v=$2), (SET 3 0 v=$1), (SET 1 2 v=3), (SET 3 3 v=4)\r\n" +
        value('\x02') + value('\x01') + "PING\r\n") == ":1\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    assert(plain_writes.statements == 4U && batch_write.statements == 1U);
    assert(plain_writes.reply_bytes == 16U && batch_write.reply_bytes == 4U);

    Traffic plain_reads;
    for (std::size_t i = 0U; i < points.size(); ++i)
        assert(exchange(plain_reads, "GET BLOCK " + std::string(points[i]) + " FROM separate WITH SCHEMA\r\n") ==
            "*2\r\n:1\r\n*1\r\n:" + std::to_string(i + 1U) + "\r\n");
    Traffic batch_read;
    assert(exchange(batch_read, "GET BLOCKS (0 0), (3 0), (1 2), (3 3) FROM batched WITH SCHEMA\r\n") ==
        "*2\r\n:1\r\n*4\r\n*1\r\n:1\r\n*1\r\n:2\r\n*1\r\n:3\r\n*1\r\n:4\r\n");
    assert(plain_reads.statements == 4U && batch_read.statements == 1U);
    assert(plain_reads.reply_bytes == 64U && batch_read.reply_bytes == 44U);

    client.SendBytes("SET CHUNK 0 0 IN batched BLOCKS (SET 0 0 missing=$1)\r\n" + Frame("data") + "PING\r\n");
    assert(client.ReadLine().starts_with("-ERR INVALID_ARGUMENT "));
    assert(client.ReadLine() == "+PONG\r\n");

    RawClient oversized("127.0.0.1", harness.port);
    oversized.Hello();
    oversized.SendBytes("SET CHUNK 0 0 IN batched BLOCKS (SET 0 0 v=$1)\r\n$9\r\n");
    assert(oversized.ReadLine().starts_with("-ERR PROTOCOL "));
    assert(oversized.WaitForClose(std::chrono::seconds(2)));
}

void TestSmallBlockBatchUnderLargeReplyLimit() {
    auto store_cfg = BaseStoreConfig();
    store_cfg.query_limits.max_area_response_bytes = 536870912U;
    ServerHarness harness("block-batch-reply-credit", store_cfg,
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    client.SendLine("CREATE TABLE p (n u8, payload bytes(1048576) NULL) CHUNK 2 x 2");
    assert(client.ReadLine() == "+OK\r\n");
    std::string statement = "GET BLOCKS (0 0)";
    std::string expected = "*1024\r\n";
    for (std::size_t i = 0U; i < 1024U; ++i) {
        expected += "_\r\n";
        if (i != 0U) statement += ", (0 0)";
    }
    client.SendLine(statement + " FROM p");
    assert(client.ReadReply() == expected && expected.size() == 3079U);
}

void TestExtremeChunkRangeKeepsConnectionUsable() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    ServerHarness harness("extreme-chunk-range", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);
    client.Hello();

    client.SendLine(
        "GET AREA -9223372036854775808 0 TO 9223372036854775807 0 FROM default");
    assert(client.ReadLine().rfind("-ERR ", 0) == 0);
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
    client.SendLine(
        "GET AREA 9223372036854775807 9223372036854775807 "
        "TO 9223372036854775807 9223372036854775807 FROM default");
    assert(client.ReadLine() == "*0\r\n");
}

// QUIT is gone: a client ends its connection by closing it, and the server
// then closes its side.
void TestQuitClosesConnection() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("quit", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);
    client.Hello();

    client.SendLine("QUIT");
    assert(client.ReadLine() == "-ERR UNKNOWN_COMMAND reason=unknown_command column 1: unknown statement 'QUIT'; the CQL reference lists every statement\r\n");
    client.ShutdownWrite();
    assert(client.WaitForClose(std::chrono::seconds(2)));
}

void TestPipelinedBadRequestDisconnectPolicy() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.max_line_bytes = 32;

    ServerHarness harness("pipeline-bad-request", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);
    client.Hello();

    std::string payload;
    payload.reserve(160);
    payload += "PING\r\n";
    payload += "PING\r\n";
    payload += "PING ";
    payload += std::string(80, 'X');
    payload += "\r\n";
    payload += "PING\r\n";
    client.SendBytes(payload);

    assert(client.ReadLine() == "+PONG\r\n");
    assert(client.ReadLine() == "+PONG\r\n");
    const std::string response = client.ReadLine();
    assert(response == "-ERR PROTOCOL reason=request_line_limit request line exceeds max_line_bytes\r\n");
    assert(client.WaitForClose(std::chrono::seconds(2)));
    assert(client.Received().empty());
}

void TestMaxLineOverflowDisconnects() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.max_line_bytes = 32;

    ServerHarness harness("max-line", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);

    client.SendLine("PING " + std::string(80, 'A'));
    const std::string response = client.ReadLine();
    assert(response == "-ERR PROTOCOL reason=request_line_limit a request line before login takes at most 32 bytes\r\n");
    assert(client.WaitForClose(std::chrono::seconds(2)));
}

// Protocol 3: statements, parameter frames pipelined with the next
// statement, and a frame longer than its column, which closes the
// connection unread.
template <typename Client>
void CheckMalformedHelloRecovery(std::uint16_t port) {
    {
        Client malformed("127.0.0.1", port);
        malformed.SendBytes("HELLO 3 USER admin $1 BOGUS\r\n$8\r\nPING\r\nxx\r\nHELLO 3\r\nPING\r\n");
        assert(malformed.ReadLine().starts_with("-ERR SYNTAX reason=syntax "));
        assert(ReadHelloReply(malformed).at("protocol") == "3");
        assert(malformed.ReadLine() == "+PONG\r\n");
    }
}

template <typename Client>
void CheckHelloNegotiation(std::uint16_t port) {
    {
        // Twelve parameter frames, the most HELLO carries before authentication.
        Client most("127.0.0.1", port);
        std::string frames;
        for (unsigned i = 0U; i < 12U; ++i) frames += "$-1\r\n";
        most.SendBytes(HelloWithOptionFrames(12U) + frames + "PING\r\n");
        const auto hello = ReadHelloReply(most);
        assert(hello.at("protocol") == "3" && hello.at("not_applied") == "%12");
        assert(most.ReadLine() == "+PONG\r\n");
    }
    {
        // One more is refused before any frame is read.
        Client too_many("127.0.0.1", port);
        too_many.SendBytes(HelloWithOptionFrames(13U));
        assert(too_many.ReadLine() == "-ERR PROTOCOL reason=hello_parameter_limit HELLO takes at most 12 parameters\r\n");
        if constexpr (requires { too_many.WaitForClose(std::chrono::seconds(2)); })
            assert(too_many.WaitForClose(std::chrono::seconds(2)));
        else assert(too_many.WaitForRawClose(std::chrono::seconds(2)));
    }
    {
        Client known_duplicate("127.0.0.1", port);
        for (unsigned attempt = 0U; attempt < 4U; ++attempt) {
            known_duplicate.SendBytes("HELLO 3 WITH client_name=$1,CLIENT_NAME=$2\r\n$3\r\none\r\n$3\r\ntwo\r\n");
            assert(known_duplicate.ReadLine().starts_with("-ERR INVALID_ARGUMENT reason=duplicate_option option=client_name "));
        }
        known_duplicate.SendBytes("HELLO 3\r\nPING\r\n");
        assert(ReadHelloReply(known_duplicate).at("protocol") == "3");
        assert(known_duplicate.ReadLine() == "+PONG\r\n");
    }
    {
        Client too_large("127.0.0.1", port);
        too_large.SendBytes("HELLO 3 WITH default_tag=$1\r\n$1025\r\n");
        assert(too_large.ReadLine().starts_with("-ERR PROTOCOL "));
        if constexpr (requires { too_large.WaitForClose(std::chrono::seconds(2)); })
            assert(too_large.WaitForClose(std::chrono::seconds(2)));
        else assert(too_large.WaitForRawClose(std::chrono::seconds(2)));
    }
    {
        Client client("127.0.0.1", port);
        // Unknown payload bytes never become another command, including embedded CRLF.
        client.SendBytes("HELLO 3 WITH future=$1,CLIENT_NAME=$2,statement_timeout_ms=0,default_tag=x'00'\r\n$8\r\nPING\r\nxx\r\n$3\r\napp\r\nPING\r\n");
        const auto hello = ReadHelloReply(client);
        assert(hello.at("protocol") == "3" && std::stoull(hello.at("connection_id")) != 0U);
        assert(hello.at("options") == "%3" && hello.at("not_applied") == "%1");
        assert(hello.at("idle_timeout_ms") == "1234");
        assert(client.ReadLine() == "+PONG\r\n");
    }
    {
        Client duplicate("127.0.0.1", port);
        duplicate.SendBytes("HELLO 3 WITH x=$1,X=$2\r\n$3\r\none\r\n$3\r\ntwo\r\nHELLO 3\r\nPING\r\n");
        assert(duplicate.ReadLine().starts_with("-ERR INVALID_ARGUMENT reason=duplicate_option option=x "));
        assert(ReadHelloReply(duplicate).at("protocol") == "3");
        assert(duplicate.ReadLine() == "+PONG\r\n");
    }
    {
        Client invalid("127.0.0.1", port);
        invalid.SendBytes("HELLO 3 WITH default_tag=$1\r\n$257\r\n" + std::string(257U, 'x') + "\r\nHELLO 3\r\nPING\r\n");
        assert(invalid.ReadLine().starts_with("-ERR INVALID_ARGUMENT reason=option_value option=default_tag "));
        assert(ReadHelloReply(invalid).at("protocol") == "3");
        assert(invalid.ReadLine() == "+PONG\r\n");
    }
    {
        Client unbounded("127.0.0.1", port);
        unbounded.SendBytes("HELLO 3 WITH future=$1\r\n$1025\r\n");
        assert(unbounded.ReadLine().starts_with("-ERR PROTOCOL "));
        if constexpr (requires { unbounded.WaitForClose(std::chrono::seconds(2)); })
            assert(unbounded.WaitForClose(std::chrono::seconds(2)));
        else assert(unbounded.WaitForRawClose(std::chrono::seconds(2)));
    }
}

void TestHelloNegotiation() {
    auto config = BaseServerConfig();
    config.max_unparsed_parameter_bytes = 1024U;
    config.idle_connection_timeout_ms = 1234U;
    ServerHarness harness("hello-negotiation", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 1U}, config);
    CheckHelloNegotiation<RawClient>(harness.port);
    ServerHarness retry("hello-syntax-retry", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 3U}, config);
    CheckMalformedHelloRecovery<RawClient>(retry.port);
#ifdef CHUNKDB_WITH_OPENSSL
    config.tls_enabled = true;
    ServerHarness tls("hello-negotiation-tls", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 1U}, config);
    CheckHelloNegotiation<TlsClient>(tls.port);
    ServerHarness tls_retry("hello-syntax-retry-tls", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 3U}, config);
    CheckMalformedHelloRecovery<TlsClient>(tls_retry.port);
#endif
}

void TestGrammarIndependentFrames() {
    auto config = BaseServerConfig();
    config.max_unparsed_parameter_bytes = 8U;
    ServerHarness harness("lexical-frames", BaseStoreConfig(),
                          chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    const std::vector<std::pair<std::string, std::string>> rejected{
        {"? $1\r\n$3\r\nabc\r\n", "SYNTAX"},
        {"SET BLOCK 0 0 IN default bits = $1, bits = $1\r\n$1\r\na\r\n$1\r\nb\r\n", "SYNTAX"},
        {"SET BLOCK 0 0 IN default bits = $3\r\n$0\r\n\r\n", "SYNTAX"},
        {"FUTURE $0 $65536\r\n$-1\r\n$2\r\nab\r\n", "UNKNOWN_COMMAND"},
        {"SET BLOCK 0 0 IN missing bits = $1\r\n$1\r\nx\r\n", "NO_TABLE"},
        {"SET BLOCK 0 0 IN default bits = 'unfinished $1\r\n", "SYNTAX"},
    };
    for (const auto& [request, code] : rejected) {
        client.SendBytes("PING\r\n" + request + "PING\r\n");
        assert(client.ReadLine() == "+PONG\r\n");
        assert(client.ReadLine().rfind("-ERR " + code, 0U) == 0U);
        assert(client.ReadLine() == "+PONG\r\n");
    }
    client.SendLine("CREATE TABLE framed (a text(8), b text(8), marker u8) CHUNK 4 x 4");
    const auto create_reply = client.ReadLine();
    if (create_reply != "+OK\r\n") throw std::runtime_error("create framed table: " + create_reply);
    client.SendBytes("SET BLOCK 0 0 IN framed a = $2, b = $1\r\n$3\r\none\r\n$3\r\ntwo\r\nGET BLOCK 0 0 FROM framed\r\n");
    assert(client.ReadLine().front() == ':');
    assert(client.ReadLine() == "*3\r\n");
    assert(client.ReadLine() == "$3\r\n");
    assert(client.ReadLine() == "two\r\n");
    assert(client.ReadLine() == "$3\r\n");
    assert(client.ReadLine() == "one\r\n");
    assert(client.ReadLine() == ":0\r\n");
    for (const std::string& request : {std::string("? $1\r\n$9\r\n"),
                                       std::string("? $1 $2\r\n$6\r\nabcdef\r\n$3\r\n")}) {
        RawClient excessive("127.0.0.1", harness.port);
        excessive.Hello();
        excessive.SendBytes(request);
        assert(excessive.ReadLine() == "-ERR PROTOCOL reason=parameter_framing unparsed parameter bytes exceed the configured limit\r\n");
        assert(excessive.WaitForClose(std::chrono::seconds(2)));
    }
}

void TestProtocolThreeFrames() {
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    ServerHarness harness("protocol-three", BaseStoreConfig(), engine_cfg, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.SendLine("HELLO 3");
    assert(ReadHelloReply(client).at("protocol") == "3");

    client.SendLine("SET BLOCK 1 1 IN default bits = b'1010'");
    assert(client.ReadLine().rfind(':', 0) == 0);
    client.SendLine("GET BLOCK 1 1 FROM default");
    assert(client.ReadLine() == "*1\r\n");
    assert(client.ReadLine() == "$1\r\n");
    assert(client.ReadLine() == "\x05\r\n");

    client.SendBytes(std::string("SET BLOCK 2 1 IN default bits = $1\r\n$1\r\n\x06\r\nGET BLOCK 2 1 FROM default\r\n"));
    assert(client.ReadLine().rfind(':', 0) == 0);
    assert(client.ReadLine() == "*1\r\n");
    assert(client.ReadLine() == "$1\r\n");
    assert(client.ReadLine() == "\x06\r\n");

    // NULL for a column that cannot be NULL is an error of the statement.
    client.SendBytes("SET BLOCK 3 1 IN default bits = $1\r\n$-1\r\nGET BLOCK 3 1 FROM default\r\n");
    assert(client.ReadLine().rfind("-ERR INVALID_ARGUMENT reason=invalid_argument column bits cannot be NULL", 0) == 0);
    assert(client.ReadLine() == "_\r\n");

    client.SendBytes("SET BLOCK 3 1 IN default bits = $1\r\n$2\r\nxx\r\n");
    assert(client.ReadLine() == "-ERR PROTOCOL reason=parameter_frame_limit $1 is longer than its column holds (1 bytes)\r\n");
    assert(client.WaitForClose(std::chrono::seconds(2)));
}

void TestMaxAuthFailuresDisconnects() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = true,
        .max_auth_failures = 2,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("auth-fail-limit", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);

    const std::string message = "invalid user or password; check the user name and password your client sends, "
        "or reset the password with chunkdb_admin reset-password\r\n";
    assert(FailedLoginReply(client, kAdminUser, "no1") == "-ERR AUTH_FAILED reason=auth_failed " + message);
    assert(FailedLoginReply(client, kAdminUser, "no2") ==
        "-ERR AUTH_FAILED reason=auth_failure_limit login_reason=auth_failed " + message);
    assert(client.WaitForClose(std::chrono::seconds(2)));

    for (const auto malformed : {"HELLO 3 BOGUS\r\n", "HELLO 3 USER admin $1 BOGUS\r\n$0\r\n\r\n"}) {
        RawClient syntax("127.0.0.1", harness.port);
        syntax.SendBytes(malformed);
        const auto first = syntax.ReadLine();
        const std::string_view prefix = "-ERR SYNTAX reason=syntax ";
        assert(first.starts_with(prefix));
        syntax.SendBytes(malformed);
        assert(syntax.ReadLine() == "-ERR SYNTAX reason=auth_failure_limit login_reason=syntax " + first.substr(prefix.size()));
        assert(syntax.WaitForClose(std::chrono::seconds(2)));
    }
}

// A delivery hook is refused before the server's transports exist, which it
// would not reach; clearing one needs none.
void TestDeliveryHookNeedsTransports() {
    struct Unused : chunkdb::FeedDeliveryTestHook {
        void Run(Point, std::size_t) override {}
    } hook;
    auto store_cfg = BaseStoreConfig();
    store_cfg.data_dir = TempDataDir("hook-before-start");
    {
        auto catalog = std::make_shared<chunkdb::TableCatalog>(chunkdb::CatalogConfigFromStoreConfig(store_cfg));
        auto engine = std::make_shared<chunkdb::CommandEngine>(chunkdb::EngineConfig{.require_auth = false}, catalog);
        chunkdb::ChunkServer server(BaseServerConfig(), engine);
        bool refused = false;
        try { chunkdb::FeedDeliveryTestAccess::SetObserverHook(server, &hook); }
        catch (const std::logic_error& error) { refused = std::string(error.what()).find("transports") != std::string::npos; }
        assert(refused);
        chunkdb::FeedDeliveryTestAccess::SetHook(server, nullptr);
    }
    RemoveAllWithRetry(store_cfg.data_dir);
}

// Calls Stop on the Run thread at one point of Run's startup.
class StopAtStartupHook : public chunkdb::FeedDeliveryTestHook {
  public:
    StopAtStartupHook(chunkdb::ChunkServer& server, Point point) : server_(server), point_(point) {}
    void Run(Point point, std::size_t) override {
        if (point == point_ && !fired.exchange(true)) server_.Stop();
    }
    std::atomic<bool> fired{false};

  private:
    chunkdb::ChunkServer& server_;
    const Point point_;
};

// Port 0 listens on a port the system picks: port() names it once Run has
// bound it, the ready line names the same port, and a restart picks again.
void TestPortZeroReportsPickedPort() {
    ScopedLogCapture logs(chunkdb::LogLevel::kInfo);
    auto server_cfg = BaseServerConfig();
    assert(server_cfg.port == 0);
    ServerHarness harness("port-zero", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, server_cfg);
    assert(harness.port != 0 && harness.server->port() == harness.port);
    (void)logs.WaitIndexOf(" ready to accept connections ", std::chrono::seconds(2));
    assert(logs.Contains(" port=" + std::to_string(harness.port) + " "));
    const auto ping = [&] {
        RawClient client("127.0.0.1", harness.port);
        client.Hello();
        client.SendLine("PING");
        assert(client.ReadLine() == "+PONG\r\n");
    };
    ping();
    harness.Restart();
    assert(harness.port != 0 && harness.server->port() == harness.port);
    ping();
}

// A Stop just before Run publishes its listener, or between the listener
// and running_, ends Run; before, Run kept polling a closed socket and the
// next Stop found nothing to stop.
void TestStopDuringStartup() {
    using Point = chunkdb::FeedDeliveryTestHook::Point;
    for (const auto point : {Point::kBeforeListenerPublication, Point::kAfterListenerPublication}) {
        auto store_cfg = BaseStoreConfig();
        store_cfg.data_dir = TempDataDir("stop-during-startup");
        {
            auto server_cfg = BaseServerConfig();
            auto catalog = std::make_shared<chunkdb::TableCatalog>(chunkdb::CatalogConfigFromStoreConfig(store_cfg));
            auto engine = std::make_shared<chunkdb::CommandEngine>(chunkdb::EngineConfig{.require_auth = false}, catalog);
            chunkdb::ChunkServer server(server_cfg, engine);
            StopAtStartupHook hook(server, point);
            chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(server, &hook);
            auto run = std::async(std::launch::async, [&server] { server.Run(); });
            const bool ended = run.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
            if (!ended) server.Stop();
            run.get();
            assert(hook.fired.load());
            assert(ended);
            assert(!server.WaitListeningForTests(std::chrono::milliseconds(0)));
            chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(server, nullptr);
        }
        RemoveAllWithRetry(store_cfg.data_dir);
    }
}

template <typename Client>
void TestListenerStaleReadiness(bool tls) {
    struct DrainOnce : chunkdb::FeedDeliveryTestHook {
        bool drained = false;
        bool reported = false;
        std::promise<std::size_t> failed_accept;
        void Run(Point point, std::size_t value) override {
            if (point == Point::kBeforeAccept && !drained) {
                // Remove the connection that made the listener readable.
                const auto socket = accept(static_cast<SocketHandle>(value), nullptr, nullptr);
                assert(socket != kInvalidSocket);
                CloseSocket(socket);
                drained = true;
            } else if (point == Point::kAfterAcceptError && drained && !reported) {
                reported = true;
                failed_accept.set_value(value);
            }
        }
    } hook;
    auto config = BaseServerConfig();
    config.tls_enabled = tls;
    ServerHarness harness(tls ? "stale-listener-tls" : "stale-listener-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    // HELLO proves the transports are running before the hook is installed.
    Client probe("127.0.0.1", harness.port);
    probe.SetReadDeadline(std::chrono::seconds(10));
    probe.Hello();
    chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(*harness.server, &hook);
    auto failed_accept = hook.failed_accept.get_future();
    RawClient stale("127.0.0.1", harness.port);
    assert(failed_accept.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    const auto error = failed_accept.get();
#ifdef _WIN32
    assert(error == static_cast<std::size_t>(WSAEWOULDBLOCK));
#else
    assert(error == static_cast<std::size_t>(EAGAIN) || error == static_cast<std::size_t>(EWOULDBLOCK));
#endif
    Client next("127.0.0.1", harness.port);
    next.SetReadDeadline(std::chrono::seconds(10));
    next.Hello();
    next.SendLine("PING");
    assert(next.ReadLine() == "+PONG\r\n");
    harness.server->Stop();
    harness.JoinStopped();
}

void TestListenerWakesBeforeStatementCollection() {
    struct StopObserver : chunkdb::FeedDeliveryTestHook {
        PipelinePause listener{"listener about to poll"};
        PipelinePause worker{"worker with an active statement"};
        PipelinePause collection{"Stop before statement collection"};
        std::promise<void> run_draining;
        bool accepted_nudge = false;
        bool listener_held = false;

        void Run(Point point, std::size_t value) override {
            if (point == Point::kBeforeAccept) accepted_nudge = true;
            if (point == Point::kBeforeListenerPoll && accepted_nudge && !std::exchange(listener_held, true)) listener.Hold();
            if (point == Point::kBeforeWorkerHandle) worker.Hold();
            if (point == Point::kAfterRunningStopPublication && value != 0U) collection.Hold();
            if (point == Point::kAfterRunPendingStop) run_draining.set_value();
        }
    } hook;
    ServerHarness harness("listener-wake-before-collection", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    struct Release {
        StopObserver& hook;
        ~Release() { hook.listener.Release(); hook.worker.Release(); hook.collection.Release(); }
    } release{hook};
    RawClient client("127.0.0.1", harness.port);
    const auto id = HelloId(client);
    chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(*harness.server, &hook);
    // Wake any poll already underway so the next poll is held at the hook.
    RawClient nudge("127.0.0.1", harness.port);
    hook.listener.Wait();
    client.SendLine("PING");
    hook.worker.Wait();
    assert(chunkdb::FeedDeliveryTestAccess::CurrentStatement(*harness.server, id));
    auto draining = hook.run_draining.get_future();
    auto stopping = std::async(std::launch::async, [&] { harness.server->Stop(); });
    hook.collection.Wait();
    hook.listener.Release();
    const bool woke = draining.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    hook.collection.Release();
    hook.worker.Release();
    stopping.get();
    harness.JoinStopped();
    assert(woke);
}

void TestListenerPollResourceErrorPreservesSessions() {
    struct PollFailure : chunkdb::FeedDeliveryTestHook {
        std::atomic<bool> fail{true};
        void Run(Point, std::size_t) override {}
        std::optional<int> ListenerPollError() override {
            if (!fail.exchange(false)) return std::nullopt;
#ifdef _WIN32
            return WSAENOBUFS;
#else
            return ENOMEM;
#endif
        }
    } hook;
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    ServerHarness harness("listener-poll-resource-error", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, OneWorkerConfig());
    RawClient existing("127.0.0.1", harness.port);
    (void)HelloId(existing);
    chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(*harness.server, &hook);
    RawClient newcomer("127.0.0.1", harness.port);
    newcomer.SetReadDeadline(std::chrono::seconds(10));
    // One further accept forces a fresh poll even if installing the hook
    // raced the previous poll. Wait for the failure before using the session.
    assert(logs.WaitContains("server listener cannot poll", std::chrono::seconds(5)));
    existing.SendLine("PING");
    assert(existing.ReadLine() == "+PONG\r\n");
    newcomer.Hello();
    newcomer.SendLine("PING");
    assert(newcomer.ReadLine() == "+PONG\r\n");
}

// While ALTER TABLE waits for a lease to drain, SHOW METRICS answers at once
// without that table's store samples, and the server stops without waiting
// for either.
void TestShowMetricsBusyTable() {
    ServerHarness harness("metrics-busy", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false},
                          BaseServerConfig());
    const auto table = harness.catalog->Find("default");
    assert(table != nullptr);
    auto lease = table->Acquire();
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    client.SendLine("ALTER TABLE default SET checkpoint_updates = 3");
    // The table is busy once a lease can no longer be taken without waiting.
    const auto busy_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (table->TryAcquire().has_value()) {
        assert(std::chrono::steady_clock::now() < busy_deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    RawClient monitor("127.0.0.1", harness.port);
    monitor.Hello();
    auto scrape = std::async(std::launch::async, [&monitor] {
        monitor.SendLine("SHOW METRICS");
        return monitor.ReadBulkText();
    });
    const bool scraped = scrape.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    auto stop = std::async(std::launch::async, [&harness] { harness.server->Stop(); harness.JoinStopped(); });
    const bool stopped = stop.wait_for(std::chrono::seconds(15)) == std::future_status::ready;
    lease.reset();
    stop.get();
    assert(scraped && stopped);
    const auto response = scrape.get();
    // Only its chunkdb_table_fenced sample, which needs no lease.
    const auto labelled = response.find("table=\"default\"");
    assert(labelled != std::string::npos && response.find("table=\"default\"", labelled + 1U) == std::string::npos);
    assert(response.find("\nchunkdb_table_fenced{table=\"default\"} 0\n") != std::string::npos);
    assert(response.find("chunkdb_commands_total") != std::string::npos);
}

// The runtime counters: those SHOW METRICS exports are read over the wire,
// the eviction details it does not export from the store.
void TestMetricsRuntimeCounters() {
    auto store_cfg = BaseStoreConfig();
    store_cfg.max_loaded_chunks = 8;
    store_cfg.wal_group_commit_updates = 64;
    store_cfg.checkpoint_update_interval = 10'000;
    store_cfg.checkpoint_wal_bytes = 10'000'000;
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("info-counters", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    const auto read_metrics = [&client]() {
        client.SendLine("SHOW METRICS");
        return ParseMetrics(client.ReadBulkText());
    };
    const auto store_stats = [&harness]() {
        const auto lease = harness.catalog->Find("default")->Acquire();
        assert(lease.has_value());
        return lease->store().RuntimeStats();
    };

    for (int i = 0; i < 64; ++i) {
        client.SendLine(
            "SET BLOCK " + std::to_string(i * static_cast<int>(store_cfg.geometry.chunk_width_blocks)) +
            " 0 IN default bits = b'1010'");
        (void)ReadVersion(client);
    }
    client.SendLine("GET BLOCK 0 0 FROM default");
    assert(client.ReadReply() == BitsReply("\x05"));

    const auto metrics_first = read_metrics();
    const auto stats_first = store_stats();
    for (const char* name :
         {"chunkdb_loaded_chunks", "chunkdb_evictions_total{table=\"default\"}", "chunkdb_checkpoints_total{table=\"default\"}",
          "chunkdb_wal_batch_flushes_total{table=\"default\"}", "chunkdb_unique_loaded_chunks_total{table=\"default\"}", "chunkdb_open_wal_streams{table=\"default\"}"}) {
        assert(metrics_first.contains(name));
    }
    assert(std::string(chunkdb::ChunkLockModeName()) == ExpectedChunkLockMode());

    const auto loaded_chunks_first = std::stoull(metrics_first.at("chunkdb_loaded_chunks"));
    const auto unique_loaded_chunks_first = std::stoull(metrics_first.at("chunkdb_unique_loaded_chunks_total{table=\"default\"}"));
    const auto evictions_first = std::stoull(metrics_first.at("chunkdb_evictions_total{table=\"default\"}"));
    const auto checkpoints_first = std::stoull(metrics_first.at("chunkdb_checkpoints_total{table=\"default\"}"));
    const auto wal_batch_flushes_first = std::stoull(metrics_first.at("chunkdb_wal_batch_flushes_total{table=\"default\"}"));
    const auto open_wal_streams_first = std::stoull(metrics_first.at("chunkdb_open_wal_streams{table=\"default\"}"));

    assert(loaded_chunks_first >= 1);
    assert(unique_loaded_chunks_first >= loaded_chunks_first);
    assert(evictions_first > 0);
    assert(stats_first.eviction_probes >= evictions_first);
    assert(stats_first.eviction_forced_wal_flushes > 0);
    assert(
        stats_first.eviction_forced_wal_flushes ==
        stats_first.eviction_forced_wal_flushes_with_data + stats_first.eviction_forced_wal_flushes_empty_batch);

    for (int i = 64; i < 96; ++i) {
        client.SendLine(
            "SET BLOCK " + std::to_string(i * static_cast<int>(store_cfg.geometry.chunk_width_blocks)) +
            " 0 IN default bits = b'0101'");
        (void)ReadVersion(client);
    }

    const auto metrics_second = read_metrics();
    const auto stats_second = store_stats();

    assert(std::stoull(metrics_second.at("chunkdb_evictions_total{table=\"default\"}")) >= evictions_first);
    assert(std::stoull(metrics_second.at("chunkdb_checkpoints_total{table=\"default\"}")) >= checkpoints_first);
    assert(std::stoull(metrics_second.at("chunkdb_wal_batch_flushes_total{table=\"default\"}")) >= wal_batch_flushes_first);
    assert(std::stoull(metrics_second.at("chunkdb_open_wal_streams{table=\"default\"}")) >= open_wal_streams_first);
    assert(stats_second.eviction_snapshot_builds >= stats_first.eviction_snapshot_builds);
    assert(stats_second.eviction_probes >= stats_first.eviction_probes);
    assert(stats_second.eviction_no_progress_cycles >= stats_first.eviction_no_progress_cycles);
    assert(stats_second.eviction_forced_wal_flushes >= stats_first.eviction_forced_wal_flushes);
    assert(
        stats_second.eviction_forced_wal_flushes ==
        stats_second.eviction_forced_wal_flushes_with_data + stats_second.eviction_forced_wal_flushes_empty_batch);
    assert(stats_second.eviction_forced_wal_flushes_with_data >= stats_first.eviction_forced_wal_flushes_with_data);
    assert(stats_second.eviction_forced_wal_flushes_empty_batch >= stats_first.eviction_forced_wal_flushes_empty_batch);
}

void TestSlowClientTimeoutReleasesWorker() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 150;

    ServerHarness harness("slow-client-timeout", store_cfg, engine_cfg, server_cfg);
    RawClient stalled("127.0.0.1", harness.port);
    stalled.SendBytes("PING");

    std::this_thread::sleep_for(std::chrono::milliseconds(40));

    RawClient fast("127.0.0.1", harness.port);
    fast.SendLine("HELLO 3");

    std::string response;
    assert(fast.ReadLineWithin(std::chrono::milliseconds(1500), &response));
    assert(response == "%15\r\n");
    assert(stalled.WaitForClose(std::chrono::milliseconds(1500)));
}

#ifdef CHUNKDB_WITH_OPENSSL
void TestTlsFinishedAtExpiredHandshakeDeadline() {
    struct HandshakeObserver : chunkdb::FeedDeliveryTestHook {
        PipelinePause expired{"TLS handshake deadline due"};
        std::uint64_t id = 0U;
        void Run(Point point, std::size_t value) override {
            if (point != Point::kBeforeHandshakeDeadlineService) return;
            id = value;
            expired.Hold();
        }
    } hook;
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    auto config = OneWorkerConfig();
    config.tls_enabled = true;
    config.client_io_timeout_ms = 3000U;
    ServerHarness harness("late-tls-finished", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PipelinePause& pause; ~Release() { pause.Release(); } } release{hook.expired};
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    RawClient peer("127.0.0.1", harness.port);
    peer.SetReadDeadline(std::chrono::seconds(10));

    // Drive the client with memory BIOs to hold back its valid TLS 1.3
    // Finished flight while exchanging every earlier record over TCP.
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(SSL_CTX_new(TLS_client_method()), SSL_CTX_free);
    assert(context && SSL_CTX_set_min_proto_version(context.get(), TLS1_3_VERSION) == 1);
    SSL_CTX_set_verify(context.get(), SSL_VERIFY_NONE, nullptr);
    std::unique_ptr<SSL, decltype(&SSL_free)> tls(SSL_new(context.get()), SSL_free);
    std::unique_ptr<BIO, decltype(&BIO_free)> input(BIO_new(BIO_s_mem()), BIO_free);
    std::unique_ptr<BIO, decltype(&BIO_free)> output(BIO_new(BIO_s_mem()), BIO_free);
    assert(tls && input && output);
    SSL_set_bio(tls.get(), input.release(), output.release());
    const auto take_output = [&] {
        auto* bio = SSL_get_wbio(tls.get());
        std::string data(BIO_ctrl_pending(bio), '\0');
        if (!data.empty()) assert(BIO_read(bio, data.data(), static_cast<int>(data.size())) == static_cast<int>(data.size()));
        return data;
    };
    std::string finished;
    for (;;) {
        ERR_clear_error();
        const int result = SSL_connect(tls.get());
        const int error = result == 1 ? SSL_ERROR_NONE : SSL_get_error(tls.get(), result);
        auto flight = take_output();
        if (result == 1) {
            finished = std::move(flight);
            break;
        }
        assert(error == SSL_ERROR_WANT_READ);
        if (!flight.empty()) peer.SendBytes(flight);
        std::string header;
        peer.ReadExactTo(5U, [&](std::string_view bytes) { header.append(bytes); });
        const auto size = static_cast<std::size_t>(static_cast<unsigned char>(header[3])) * 256U +
            static_cast<unsigned char>(header[4]);
        const auto feed = [&](std::string_view bytes) {
            assert(BIO_write(SSL_get_rbio(tls.get()), bytes.data(), static_cast<int>(bytes.size())) == static_cast<int>(bytes.size()));
        };
        feed(header);
        peer.ReadExactTo(size, feed);
    }
    assert(!finished.empty());

    hook.expired.Wait();
    const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*harness.server, hook.id);
    assert(connection && Clock::now() >= connection->handshake_deadline);
    peer.SendBytes(finished);
    assert(chunkdb::server_detail::WaitForSocketReady(connection->socket, true, false, std::chrono::seconds(5), nullptr) ==
        chunkdb::server_detail::SocketWaitResult::kReady);
    hook.expired.Release();
    assert(peer.WaitForClose(std::chrono::seconds(5)));
    assert(peer.Received().empty());
    assert(logs.Contains("phase=handshake reason=timeout error=\"handshake deadline exceeded\""));
}

void TestTlsHandshakeDeadlineReleasesWorker() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.tls_enabled = true;
    server_cfg.client_io_timeout_ms = 250;

    ServerHarness harness("tls-handshake-deadline", store_cfg, engine_cfg, server_cfg);
    RawClient stalled("127.0.0.1", harness.port);

    stalled.SendBytes(std::string("\x16\x03\x03\x01\x00", 5));
    for (int i = 0; i < 6; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        try {
            stalled.SendBytes(std::string(1, '\0'));
        } catch (...) {
            break;
        }
    }

    assert(stalled.WaitForClose(std::chrono::milliseconds(1500)));
    assert(logs.WaitContains("connection terminated", std::chrono::seconds(2)));
    assert(logs.Contains("phase=handshake"));
    assert(logs.Contains("reason=timeout"));

    TlsClient fast("127.0.0.1", harness.port);
    fast.Hello();
    fast.SendLine("PING");
    assert(fast.ReadLine() == "+PONG\r\n");
}

// A TLS record sent a byte at a time, each byte well inside the idle
// timeout, must not hold the worker: once record bytes arrive, the request
// has the I/O timeout to complete.
void TestTlsTrickledRecordIsBounded() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.tls_enabled = true;
    server_cfg.client_io_timeout_ms = 300;
    server_cfg.idle_connection_timeout_ms = 10000;

    ServerHarness harness("tls-trickle", store_cfg, engine_cfg, server_cfg);
    TlsClient slow("127.0.0.1", harness.port);
    slow.Hello();
    // Header of a 16 KiB application-data record, then its body.
    assert(slow.SendRaw(std::string("\x17\x03\x03\x40\x00", 5)));
    const auto start = Clock::now();
    while (Clock::now() - start < std::chrono::seconds(4) && slow.SendRaw(std::string(1, '\0'))) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    assert(slow.WaitForRawClose(std::chrono::milliseconds(1500)));
    assert(Clock::now() - start < std::chrono::seconds(3));
    assert(logs.WaitContains("request line deadline exceeded", std::chrono::seconds(2)));

    TlsClient fast("127.0.0.1", harness.port);
    fast.Hello();
    fast.SendLine("PING");
    assert(fast.ReadLine() == "+PONG\r\n");
}

// A record without data (a TLS 1.3 key update) starts no request: a greeted
// connection still waits the idle timeout, and an ungreeted one is still
// closed at the HELLO deadline.
void TestTlsKeyUpdateIsNotARequest() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.tls_enabled = true;
    server_cfg.client_io_timeout_ms = 300;
    server_cfg.idle_connection_timeout_ms = 10000;
    ServerHarness harness("tls-key-update", BaseStoreConfig(), engine_cfg, server_cfg);

    TlsClient greeted("127.0.0.1", harness.port);
    greeted.Hello();
    greeted.KeyUpdate();
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    greeted.SendLine("PING");
    assert(greeted.ReadLine() == "+PONG\r\n");

    TlsClient ungreeted("127.0.0.1", harness.port);
    const auto start = Clock::now();
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    ungreeted.KeyUpdate();
    assert(ungreeted.WaitForRawClose(std::chrono::milliseconds(2000)));
    assert(Clock::now() - start < std::chrono::milliseconds(1500));
}

// Logins work over TLS as over a plain socket.
void TestLoginOverTls() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.tls_enabled = true;
    ServerHarness harness("tls-login", BaseStoreConfig(), engine_cfg, server_cfg);
    TlsClient client("127.0.0.1", harness.port);
    client.SendLine("HELLO 3");
    assert(client.ReadLine().rfind("-ERR AUTH_REQUIRED", 0) == 0);
    assert(FailedLoginReply(client, kAdminUser, "wrong") == "-ERR AUTH_FAILED reason=auth_failed invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password\r\n");
    client.SendLine("PING");
    assert(client.ReadLine() == "-ERR PROTOCOL reason=hello_required expected HELLO 3\r\n");
    TlsClient authed("127.0.0.1", harness.port);
    authed.Login();
    authed.SendLine("PING");
    assert(authed.ReadLine() == "+PONG\r\n");
}

// A fresh P-256 key for test certificates.
EVP_PKEY* NewTestKey() {
    EVP_PKEY_CTX* context = EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr);
    EVP_PKEY* key = nullptr;
    const bool made = context != nullptr && EVP_PKEY_keygen_init(context) == 1 &&
                      EVP_PKEY_CTX_set_ec_paramgen_curve_nid(context, NID_X9_62_prime256v1) == 1 &&
                      EVP_PKEY_keygen(context, &key) == 1;
    EVP_PKEY_CTX_free(context);
    if (!made) throw std::runtime_error("failed to generate a test key");
    return key;
}

struct TestKey {
    EVP_PKEY* key = NewTestKey();
    TestKey() = default;
    TestKey(const TestKey&) = delete;
    TestKey& operator=(const TestKey&) = delete;
    ~TestKey() { EVP_PKEY_free(key); }
};

// A certificate for `subject` with common name `name`, issued by `issuer`
// and signed with `signer`; the caller frees it.
X509* NewTestCertificate(const std::string& name, EVP_PKEY* subject, const std::string& issuer, EVP_PKEY* signer) {
    X509* certificate = X509_new();
    if (certificate == nullptr) throw std::runtime_error("X509_new failed");
    X509_set_version(certificate, 2);
    ASN1_INTEGER_set(X509_get_serialNumber(certificate), 1);
    X509_gmtime_adj(X509_getm_notBefore(certificate), -60);
    X509_gmtime_adj(X509_getm_notAfter(certificate), 3600);
    X509_set_pubkey(certificate, subject);
    // The names are built apart and copied in: OpenSSL 4 returns a
    // certificate's names as const.
    const auto set_name = [&](const std::string& common_name, bool issuer_name) {
        X509_NAME* built = X509_NAME_new();
        const bool ok = built != nullptr &&
                        X509_NAME_add_entry_by_txt(built, "CN", MBSTRING_ASC,
                                                   reinterpret_cast<const unsigned char*>(common_name.c_str()), -1, -1,
                                                   0) == 1 &&
                        (issuer_name ? X509_set_issuer_name(certificate, built) : X509_set_subject_name(certificate, built)) == 1;
        X509_NAME_free(built);
        return ok;
    };
    if (!set_name(name, false) || !set_name(issuer, true) || X509_sign(certificate, signer, EVP_sha256()) <= 0) {
        X509_free(certificate);
        throw std::runtime_error("failed to sign a test certificate");
    }
    return certificate;
}

// Writes `certificates` in order to `cert_path` and `key_on_disk` to
// `key_path`.
void WriteTestFiles(const std::filesystem::path& cert_path, const std::filesystem::path& key_path,
                    const std::vector<X509*>& certificates, EVP_PKEY* key_on_disk) {
    // BIOs rather than FILE*: OpenSSL may use another C runtime on Windows.
    BIO* cert_out = BIO_new_file(cert_path.string().c_str(), "w");
    BIO* key_out = BIO_new_file(key_path.string().c_str(), "w");
    bool written = cert_out != nullptr && key_out != nullptr &&
                   PEM_write_bio_PrivateKey(key_out, key_on_disk, nullptr, nullptr, 0, nullptr, nullptr) == 1;
    for (X509* certificate : certificates) {
        written = written && PEM_write_bio_X509(cert_out, certificate) == 1;
    }
    BIO_free(cert_out);
    BIO_free(key_out);
    if (!written) throw std::runtime_error("failed to write a test certificate");
}

// Writes a self-signed certificate for `subject` with common name `name` to
// `cert_path`, and `key_on_disk` to `key_path`: the subject's own key, or
// another one for a mismatched pair.
void WriteTestCertificate(const std::filesystem::path& cert_path, const std::filesystem::path& key_path,
                          const std::string& name, EVP_PKEY* subject, EVP_PKEY* key_on_disk) {
    const std::unique_ptr<X509, decltype(&X509_free)> certificate(NewTestCertificate(name, subject, name, subject),
                                                                  &X509_free);
    WriteTestFiles(cert_path, key_path, {certificate.get()}, key_on_disk);
}

// Writes a certificate for `leaf`, issued by an intermediate whose own
// certificate follows it in `cert_path`, and the leaf's key to `key_path`.
void WriteTestChain(const std::filesystem::path& cert_path, const std::filesystem::path& key_path,
                    const std::string& leaf_name, EVP_PKEY* leaf, const std::string& intermediate_name,
                    EVP_PKEY* intermediate) {
    const std::unique_ptr<X509, decltype(&X509_free)> leaf_certificate(
        NewTestCertificate(leaf_name, leaf, intermediate_name, intermediate), &X509_free);
    const std::unique_ptr<X509, decltype(&X509_free)> intermediate_certificate(
        NewTestCertificate(intermediate_name, intermediate, "chunkdb-test-root", intermediate), &X509_free);
    WriteTestFiles(cert_path, key_path, {leaf_certificate.get(), intermediate_certificate.get()}, leaf);
}

// RELOAD TLS loads the certificate and key from their files again: new
// connections see the new certificate, open ones keep their session, a key
// that does not match is refused without changing what is served, and the
// statement needs ADMIN on every table.
void TestTlsReload() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.tls_enabled = true;
    ServerHarness harness("tls-reload", BaseStoreConfig(), engine_cfg, server_cfg);
    const std::filesystem::path cert = harness.saved_server_config.tls_cert_path;
    const std::filesystem::path key = harness.saved_server_config.tls_key_path;
    TlsClient open("127.0.0.1", harness.port);
    open.Login();
    const auto original = open.PeerCommonName();
    assert(!original.empty() && original != "chunkdb-reloaded");

    const TestKey reloaded;
    WriteTestCertificate(cert, key, "chunkdb-reloaded", reloaded.key, reloaded.key);
    for (const auto reason : {chunkdb::StatementStopReason::kCancelled, chunkdb::StatementStopReason::kTimeout}) {
        // Stop after loading the replacement, while publication can still be cancelled.
        static thread_local Clock::time_point sampled{};
        chunkdb::StatementControl control(sampled, 1U, []() noexcept { return sampled; });
        assert(control.Start());
        chunkdb::ScopedStatementControl scope(&control);
        bool entered = false;
        chunkdb::ScopedDecisionHook stop([&] {
            if (reason == chunkdb::StatementStopReason::kTimeout) sampled = *control.deadline();
            else assert(control.RequestStop(reason));
        }, entered);
        bool stopped = false;
        try { harness.server->ReloadTls(); }
        catch (const chunkdb::StatementStoppedError& error) {
            stopped = error.reason() == reason;
        }
        assert(stopped && !entered && control.Complete() == reason);
        TlsClient fresh(harness.saved_server_config.host, harness.port);
        assert(fresh.PeerCommonName() == original);
    }
    open.SendLine("RELOAD TLS");
    assert(open.ReadLine() == "+OK\r\n");
    {
        TlsClient fresh("127.0.0.1", harness.port);
        assert(fresh.PeerCommonName() == "chunkdb-reloaded");
        fresh.Login();
        fresh.SendLine("PING");
        assert(fresh.ReadLine() == "+PONG\r\n");
    }
    // The open connection keeps its session and still answers.
    open.SendLine("PING");
    assert(open.ReadLine() == "+PONG\r\n");

    // A certificate issued through an intermediate: new connections receive
    // the whole chain from the file.
    const TestKey leaf;
    const TestKey intermediate;
    WriteTestChain(cert, key, "chunkdb-leaf", leaf.key, "chunkdb-intermediate", intermediate.key);
    {
        // Cancellation after the swap cannot replace the successful result.
        chunkdb::StatementControl control(Clock::now(), 0U);
        assert(control.Start());
        chunkdb::ScopedStatementControl scope(&control);
        harness.server->ReloadTls();
        assert(!control.RequestStop(chunkdb::StatementStopReason::kCancelled));
        assert(control.decision_entered() && !control.Complete());
    }
    {
        TlsClient fresh("127.0.0.1", harness.port);
        const auto chain = fresh.PeerChainCommonNames();
        assert((chain == std::vector<std::string>{"chunkdb-leaf", "chunkdb-intermediate"}));
        fresh.Login();
    }
    WriteTestCertificate(cert, key, "chunkdb-reloaded", reloaded.key, reloaded.key);
    open.SendLine("RELOAD TLS");
    assert(open.ReadLine() == "+OK\r\n");

    // A certificate whose key is not the one on disk.
    const TestKey other;
    WriteTestCertificate(cert, key, "chunkdb-mismatch", other.key, reloaded.key);
    open.SendLine("RELOAD TLS");
    const auto refused = open.ReadLine();
    assert(refused.rfind("-ERR INVALID_ARGUMENT reason=invalid_argument TLS reload failed", 0) == 0);
    // OpenSSL 3 reports the mismatch while loading the key, earlier versions
    // when checking the pair.
    assert(refused.find("mismatch") != std::string::npos || refused.find("does not match") != std::string::npos);
    {
        TlsClient fresh("127.0.0.1", harness.port);
        assert(fresh.PeerCommonName() == "chunkdb-reloaded");
        fresh.Login();
    }
    open.SendLine("PING");
    assert(open.ReadLine() == "+PONG\r\n");

    // READ on a table is not enough.
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = chunkdb::scram::FormatVerifier(chunkdb::test::PrepareLoginVerifier("pw", salt, chunkdb::scram::kMinIterations));
    open.SendLine("CREATE USER reader VERIFIER '" + verifier + "'");
    assert(open.ReadLine() == "+OK\r\n");
    open.SendLine("GRANT READ ON default TO reader");
    assert(open.ReadLine() == "+OK\r\n");
    WriteTestCertificate(cert, key, "chunkdb-reloaded", reloaded.key, reloaded.key);
    TlsClient reader("127.0.0.1", harness.port);
    reader.Login("reader", "pw");
    reader.SendLine("RELOAD TLS");
    assert(reader.ReadLine().rfind("-ERR PERMISSION_DENIED", 0) == 0);
}

// The server takes a renewed certificate by itself, but only a pair that has settled
// and matches. Each call stands for one look at the files.
void TestTlsFilesAreWatched() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.tls_enabled = true;
    ServerHarness harness("tls-watch", BaseStoreConfig(), engine_cfg, server_cfg);
    const std::filesystem::path cert = harness.saved_server_config.tls_cert_path;
    const std::filesystem::path key = harness.saved_server_config.tls_key_path;
    auto& server = *harness.server;
    const auto served = [&] { return TlsClient("127.0.0.1", harness.port).PeerCommonName(); };
    const auto look = [&](unsigned int times) {
        for (unsigned int i = 0; i < times; ++i) server.ReloadChangedTls();
    };
    // Later than the files before, also for a file system with a coarse clock.
    const auto write = [&](const std::string& name, EVP_PKEY* subject, EVP_PKEY* key_on_disk) {
        const auto before = std::filesystem::last_write_time(cert);
        do {
            WriteTestCertificate(cert, key, name, subject, key_on_disk);
        } while (std::filesystem::last_write_time(cert) == before);
    };
    ScopedLogCapture logs(chunkdb::LogLevel::kInfo);
    const auto reloads = [&] { return logs.CountContains("TLS certificate reloaded"); };
    const auto failures = [&] { return logs.CountContains("TLS reload failed"); };
    const auto original = served();
    look(3);
    assert(reloads() == 0 && served() == original);

    const TestKey first;
    const TestKey second;
    write("chunkdb-first", first.key, first.key);
    look(1);
    assert(reloads() == 0 && served() == original);
    look(3);
    assert(reloads() == 1 && served() == "chunkdb-first");

    // The certificate comes before its key. The old pair stays, and the log says it once.
    write("chunkdb-second", second.key, first.key);
    look(5);
    assert(reloads() == 1 && failures() == 1 && served() == "chunkdb-first");
    write("chunkdb-second", second.key, second.key);
    look(2);
    assert(reloads() == 2 && failures() == 1 && served() == "chunkdb-second");
    std::filesystem::remove(key);
    look(5);
    assert(reloads() == 2 && failures() == 2 && served() == "chunkdb-second");

    // A statement that took the files first leaves nothing to do.
    write("chunkdb-first", first.key, first.key);
    server.ReloadTls();
    look(3);
    assert(reloads() == 3 && failures() == 2 && served() == "chunkdb-first");
#ifndef _WIN32
    // Kubernetes keeps each version in a directory of its own and swaps a link to it.
    const auto directory = cert.parent_path() / "mounted";
    for (const auto* version : {"v1", "v2"}) std::filesystem::create_directories(directory / version);
    WriteTestCertificate(directory / "v1" / "tls.crt", directory / "v1" / "tls.key", "chunkdb-v1", first.key, first.key);
    WriteTestCertificate(directory / "v2" / "tls.crt", directory / "v2" / "tls.key", "chunkdb-v2", second.key, second.key);
    const auto swap = [&](const char* version) {
        std::filesystem::create_directory_symlink(version, directory / "..data_tmp");
        std::filesystem::rename(directory / "..data_tmp", directory / "..data");
    };
    swap("v1");
    for (const auto& path : {cert, key}) std::filesystem::remove(path);
    std::filesystem::create_symlink(directory / "..data" / "tls.crt", cert);
    std::filesystem::create_symlink(directory / "..data" / "tls.key", key);
    look(2);
    assert(reloads() == 4 && served() == "chunkdb-v1");
    swap("v2");
    look(3);
    assert(reloads() == 5 && failures() == 2 && served() == "chunkdb-v2");

    // A look never opens a pipe, which would wait for a writer.
    for (const auto& path : {cert, key}) std::filesystem::remove(path);
    WriteTestCertificate(cert, key, "chunkdb-first", first.key, first.key);
    std::filesystem::remove(key);
    assert(::mkfifo(key.c_str(), 0600) == 0);
    look(5);
    assert(reloads() == 5 && failures() == 2 && served() == "chunkdb-v2");
    assert(logs.CountContains("the TLS files cannot be watched") == 1);
#endif
}

// The file system of the certificate hangs during a look. A statement still loads the
// files, and the server ends.
void TestHungTlsLookHoldsNothing() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.tls_enabled = true;
    // The thread of the look can still return from them when the test ends.
    static std::promise<void> entered;
    static std::promise<void> release;
    static std::promise<void> left;
    static const std::function<void()> hang = [released = release.get_future().share()] {
        entered.set_value();
        released.wait();
        left.set_value();
    };
    {
        ServerHarness harness("tls-hang", BaseStoreConfig(), engine_cfg, server_cfg);
        chunkdb::server_detail::SetTlsLookHookForTests(&hang);
        harness.server->WatchTls(std::chrono::milliseconds(1));
        entered.get_future().wait();
        const TestKey renewed;
        WriteTestCertificate(harness.saved_server_config.tls_cert_path, harness.saved_server_config.tls_key_path,
            "chunkdb-renewed", renewed.key, renewed.key);
        harness.server->ReloadTls();
        TlsClient client("127.0.0.1", harness.port);
        assert(client.PeerCommonName() == "chunkdb-renewed");
    }
    // The server is gone, and the look is still there.
    chunkdb::server_detail::SetTlsLookHookForTests(nullptr);
    release.set_value();
    left.get_future().wait();
}

#ifdef _WIN32
// OpenSSL opens a path in the code page of the system, and the file functions of the
// look refuse it. That must not stop a start.
void TestTlsPathInAnotherEncoding() {
    chunkdb::ServerConfig config;
    config.tls_cert_path = "\xff\xfe.pem";
    config.tls_key_path = "\xff\xfe.key";
    (void)chunkdb::server_detail::TlsFiles(config);
}
#endif

// --tls-min-version 1.3 refuses a client that offers at most TLS 1.2; the
// default accepts it.
void TestTlsMinimumVersion() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    for (const auto minimum : {chunkdb::TlsMinVersion::k1_2, chunkdb::TlsMinVersion::k1_3}) {
        auto server_cfg = BaseServerConfig();
        server_cfg.tls_enabled = true;
        server_cfg.tls_min_version = minimum;
        ServerHarness harness("tls-minimum", BaseStoreConfig(), engine_cfg, server_cfg);
        bool refused = false;
        try {
            TlsClient old("127.0.0.1", harness.port, TLS1_2_VERSION);
            assert(old.Version() == TLS1_2_VERSION);
            old.Login();
        } catch (const std::runtime_error&) {
            refused = true;
        }
        assert(refused == (minimum == chunkdb::TlsMinVersion::k1_3));
        TlsClient current("127.0.0.1", harness.port);
        assert(current.Version() == TLS1_3_VERSION);
        current.Login();
        // A reloaded context keeps the minimum.
        current.SendLine("RELOAD TLS");
        assert(current.ReadLine() == "+OK\r\n");
        bool refused_after_reload = false;
        try {
            TlsClient old("127.0.0.1", harness.port, TLS1_2_VERSION);
            old.Login();
        } catch (const std::runtime_error&) {
            refused_after_reload = true;
        }
        assert(refused_after_reload == (minimum == chunkdb::TlsMinVersion::k1_3));
    }
}

// TLS 1.2 accepts only ECDHE key exchange with AEAD ciphers: a client that
// offers only static RSA key exchange with CBC fails the handshake.
void TestTls12CipherList() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    auto server_cfg = BaseServerConfig();
    server_cfg.tls_enabled = true;
    ServerHarness harness("tls-ciphers", BaseStoreConfig(), engine_cfg, server_cfg);
    // The connection must reach the handshake and fail there, not before. On
    // a system whose crypto policy already disables static RSA key exchange,
    // this passes without the server's cipher list.
    std::string refusal;
    try {
        TlsClient weak("127.0.0.1", harness.port, TLS1_2_VERSION, {}, "AES128-SHA");
    } catch (const std::runtime_error& error) {
        refusal = error.what();
    }
    assert(refusal.rfind("failed to complete TLS client handshake: ssl_error=" + std::to_string(SSL_ERROR_SSL) + " ", 0) == 0);
    std::vector<std::string> ciphers{"ECDHE-RSA-AES128-GCM-SHA256", "ECDHE-RSA-AES256-GCM-SHA384"};
    {
        // ChaCha20-Poly1305 only where the linked OpenSSL offers it.
        SSL_CTX* probe = SSL_CTX_new(TLS_client_method());
        assert(probe != nullptr);
        if (SSL_CTX_set_cipher_list(probe, "ECDHE-RSA-CHACHA20-POLY1305") == 1) ciphers.emplace_back("ECDHE-RSA-CHACHA20-POLY1305");
        SSL_CTX_free(probe);
        ERR_clear_error();
    }
    for (const auto& cipher : ciphers) {
        TlsClient client("127.0.0.1", harness.port, TLS1_2_VERSION, {}, cipher);
        assert(client.Version() == TLS1_2_VERSION && client.Cipher() == cipher);
        client.Login();
    }
    TlsClient current("127.0.0.1", harness.port);
    assert(current.Version() == TLS1_3_VERSION);
    current.Login();
}

void TestChunkPutOverTls() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.tls_enabled = true;

    ServerHarness harness("tls-chunkput", store_cfg, engine_cfg, server_cfg);
    TlsClient client("127.0.0.1", harness.port);
    client.Hello();

    const std::size_t payload_bytes = harness.geometry().ChunkPayloadBytes();
    const std::size_t presence_bytes = (harness.geometry().ChunkBlockCount() + 7U) / 8U;

    // A frame split across two TLS records, then a frame with a pipelined
    // statement in the same write; both must be reassembled by the server.
    const std::string payload(payload_bytes, '\xF0');
    const std::string form = ChunkFormOf(std::string(presence_bytes, '\xFF'), payload);
    client.SendLine("SET CHUNK 0 0 IN default $1");
    client.SendBytes("$" + std::to_string(form.size()) + "\r\n" + form.substr(0, 3));
    client.SendBytes(form.substr(3) + "\r\n");
    const std::uint64_t version = ReadVersion(client);
    assert(version > 0);

    client.SendLine("GET CHUNK 0 0 FROM default");
    const auto read_back = ParseChunkForm(client.ReadBulkText(), presence_bytes, payload_bytes);
    assert(read_back.version == version);
    assert(read_back.payload == payload);

    // A successful full replacement establishes its producing identity even
    // when the supplied state is the empty baseline.
    const std::string empty = ChunkFormOf(std::string(presence_bytes, '\x00'), payload);
    client.SendBytes("SET CHUNK 1 0 IN default $1\r\n" + Frame(empty) + "GET CHUNK 1 0 FROM default\r\n");
    const auto initialized = ReadVersion(client);
    const auto baseline = ParseChunkForm(client.ReadBulkText(), presence_bytes, payload_bytes);
    assert(baseline.version == initialized && baseline.presence == std::string(presence_bytes, '\0') &&
        baseline.payload == std::string(payload_bytes, '\0'));
    // Replacing the previously written chunk retains its versioned tombstone.
    client.SendBytes("SET CHUNK 0 0 IN default $1\r\n" + Frame(empty) + "GET CHUNK 0 0 FROM default\r\n");
    const auto empty_version = ReadVersion(client);
    const auto absent = ParseChunkForm(client.ReadBulkText(), presence_bytes, payload_bytes);
    assert(absent.version == empty_version);
    assert(absent.presence == std::string(presence_bytes, '\0'));
    assert(absent.payload == std::string(payload_bytes, '\0'));
    // The reject-and-close paths are covered by the plain-socket test; over
    // TLS the close can race ahead of the client reading the error reply.
}
#endif

void TestReadTimeoutLogsPhaseAndReason() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 150;

    ServerHarness harness("slow-client-timeout-log", store_cfg, engine_cfg, server_cfg);
    RawClient stalled("127.0.0.1", harness.port);
    stalled.SetReadDeadline(std::chrono::seconds(2));
    stalled.Hello();
    stalled.SendBytes("PING");

    if (!stalled.WaitForClose(std::chrono::milliseconds(1500)))
        throw std::runtime_error("partial request line did not time out; captured log:\n" + logs.Text());
    constexpr std::string_view expected = "connection terminated phase=read reason=timeout";
    if (!logs.WaitContains(expected, std::chrono::seconds(2)) || logs.CountContains("connection terminated") != 1U)
        throw std::runtime_error("expected one read-timeout termination; captured log:\n" + logs.Text());
}

void TestSendAfterTimedOutCloseReturnsErrorInsteadOfSigpipe() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 150;

    ServerHarness harness("post-close-send-no-sigpipe", store_cfg, engine_cfg, server_cfg);
    RawClient stalled("127.0.0.1", harness.port);
    stalled.SendBytes("PING");
    assert(stalled.WaitForClose(std::chrono::milliseconds(1500)));

    // Closing the local write side makes the next send fail immediately.
    // Temporarily restore the default SIGPIPE action after the server starts
    // so the client socket's own suppression is exercised on POSIX.
    stalled.ShutdownWrite();
    {
#ifndef _WIN32
        struct RestoreSignal {
            struct sigaction previous {};
            ~RestoreSignal() { assert(sigaction(SIGPIPE, &previous, nullptr) == 0); }
        } signal;
        struct sigaction action {};
        action.sa_handler = SIG_DFL;
        assert(sigemptyset(&action.sa_mask) == 0);
        assert(sigaction(SIGPIPE, &action, &signal.previous) == 0);
#endif
        bool rejected = false;
        try {
            stalled.SendBytes("X");
        } catch (const std::runtime_error& error) {
            rejected = std::string_view(error.what()).starts_with("failed to send client bytes");
        }
        assert(rejected);
    }

    RawClient ok("127.0.0.1", harness.port);
    ok.Hello();
    ok.SendLine("PING");
    assert(ok.ReadLine() == "+PONG\r\n");
}

void TestSendTimeoutSetupFailureClosesConnection() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("send-timeout-setup-failure", store_cfg, engine_cfg, server_cfg);
    {
        ScopedServerSocketFailpoint failpoint(2, 0);
        RawClient client("127.0.0.1", harness.port);
        client.SendLine("PING");
        assert(logs.WaitContains(
            "failed to configure client send timeout; closing connection",
            std::chrono::seconds(2)));
        assert(client.WaitForClose(std::chrono::milliseconds(1500)));
    }

    RawClient ok("127.0.0.1", harness.port);
    ok.Hello();
    ok.SendLine("PING");
    assert(ok.ReadLine() == "+PONG\r\n");
}

void TestNonblockingSetupFailureClosesConnection() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("nonblocking-setup-failure", store_cfg, engine_cfg, server_cfg);
    {
        ScopedServerSocketFailpoint failpoint(0, 2);
        RawClient client("127.0.0.1", harness.port);
        assert(logs.WaitContains(
            "failed to configure nonblocking client I/O; closing connection",
            std::chrono::seconds(2)));
        client.SendLine("PING");
        assert(client.WaitForClose(std::chrono::milliseconds(1500)));
    }

    assert(logs.Contains("phase=handshake"));

    RawClient ok("127.0.0.1", harness.port);
    ok.Hello();
    ok.SendLine("PING");
    assert(ok.ReadLine() == "+PONG\r\n");
}

void TestSlowRequestDribbleDeadlineReleasesWorker() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 250;
    server_cfg.idle_connection_timeout_ms = 1000;

    ServerHarness harness("slow-request-dribble-deadline", store_cfg, engine_cfg, server_cfg);
    RawClient stalled("127.0.0.1", harness.port);
    stalled.Hello();
    stalled.SendBytes("P");
    // The 250 ms request deadline runs from "P". On a slow host it can close the
    // connection before a later byte is sent; the test asserts that close below.
    std::this_thread::sleep_for(std::chrono::milliseconds(90));
    (void)stalled.SendBytesUnlessClosed("I");
    std::this_thread::sleep_for(std::chrono::milliseconds(90));

    RawClient fast("127.0.0.1", harness.port);
    fast.SendLine("HELLO 3");

    (void)stalled.SendBytesUnlessClosed("N");

    std::string response;
    assert(fast.ReadLineWithin(std::chrono::milliseconds(1500), &response));
    assert(response == "%15\r\n");
    assert(stalled.WaitForClose(std::chrono::milliseconds(1500)));
    assert(logs.WaitContains("connection terminated", std::chrono::seconds(2)));
    assert(logs.Contains("phase=read"));
    assert(logs.Contains("reason=timeout"));
}

void TestIdleClientRemainsConnectedBetweenCommands() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    ServerHarness harness("idle-client-kept-alive", store_cfg, engine_cfg, server_cfg);
    chunkdb::ServerConnection connection;
    connection.session.greeted = true;
    const Clock::time_point replied{};
    chunkdb::IdleTransportTestAccess::FinishReply(*harness.server, connection, replied);
    const auto idle = chunkdb::IdleTransportTestAccess::Deadline(connection);
    assert(idle == replied + std::chrono::milliseconds(server_cfg.idle_connection_timeout_ms));
    assert(idle > replied + std::chrono::milliseconds(server_cfg.client_io_timeout_ms));
    RawClient client("127.0.0.1", harness.port);

    client.Hello();

    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");

    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
}

void TestReceiveTimeoutIsNotReconfiguredForIdleKeepAliveRequests() {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("recv-timeout-state-cache", store_cfg, engine_cfg, server_cfg);
    chunkdb::ResetServerTimeoutConfigCountersForTests();

    RawClient client("127.0.0.1", harness.port);
    constexpr std::size_t kRequests = 32;
    std::string batch = "HELLO 3\r\n";
    for (std::size_t i = 0; i < kRequests; ++i) {
        batch += "PING\r\n";
    }
    client.SendBytes(batch);
    assert(ReadHelloReply(client).at("protocol") == "3");
    for (std::size_t i = 0; i < kRequests; ++i) {
        assert(client.ReadLine() == "+PONG\r\n");
    }
    // Requests sent one by one each start with the worker's bounded receive.
    for (std::size_t i = 0; i < kRequests; ++i) {
        client.SendLine("PING");
        assert(client.ReadLine() == "+PONG\r\n");
    }

    // The receive timeout belongs to the connection, set once at most.
    const std::uint64_t recv_timeout_calls = chunkdb::ServerRecvTimeoutConfigCallsForTests();
    if (recv_timeout_calls > 1U) {
        throw std::runtime_error(
            "requests reconfigured the receive timeout: calls=" +
            std::to_string(recv_timeout_calls));
    }
}

void TestLongIdleConnectionTimeoutReleasesWorker(bool greeted = true) {
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.idle_connection_timeout_ms = 150;

    ServerHarness harness("long-idle-timeout", store_cfg, engine_cfg, server_cfg);
    RawClient idle("127.0.0.1", harness.port);
    if (greeted) idle.Hello();

    RawClient fast("127.0.0.1", harness.port);
    fast.SendLine("HELLO 3");

    fast.SetReadDeadline(std::chrono::milliseconds(1500));
    assert(ReadHelloReply(fast).at("protocol") == "3");
    assert(idle.WaitForClose(std::chrono::milliseconds(1500)));
}

void TestQueuedStatementTimeoutPreservesConnection() {
    IdleQueuePressureHook hook;
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("queued-statement-timeout", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { IdleQueuePressureHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient worker("127.0.0.1", harness.port); worker.Hello();
    RawClient queued("127.0.0.1", harness.port); queued.SetReadDeadline(std::chrono::seconds(10));
    queued.SendLine("HELLO 3 WITH statement_timeout_ms=1000");
    assert(ReadHelloReply(queued).at("protocol") == "3");
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    queued.SendLine("PING");
    assert(queued.ReadLine().starts_with("-ERR TIMEOUT applied=false"));
    hook.Release();
    assert(worker.ReadLine() == "+PONG\r\n");
    queued.SendLine("PING"); assert(queued.ReadLine() == "+PONG\r\n");
}

struct DeadlineGapHook final : IdleQueuePressureHook {
    static constexpr auto kTimeout = std::chrono::milliseconds(2000);
    inline static std::atomic<bool> crossed{false};

    static Clock::time_point Now() noexcept {
        return Clock::time_point{} + (crossed.load() ? kTimeout : std::chrono::milliseconds::zero());
    }
    chunkdb::StatementControl::Now StatementClock() const noexcept override { return &Now; }
    void Run(Point point, std::size_t value) override {
        IdleQueuePressureHook::Run(point, value);
        if (point == Point::kAfterStatementQueued && value == target) {
            // Publish the wake from I/O itself so it is drained before the
            // cancellation scan for the now-queued target.
            chunkdb::FeedDeliveryTestAccess::WakeTransport(*server);
        }
        if (point != Point::kAfterStatementTrackerScan || value != 2U || crossed.load()) return;
        const auto statement = chunkdb::FeedDeliveryTestAccess::CurrentStatement(*server, target);
        assert(statement && statement->phase() == chunkdb::StatementControl::Phase::kQueued);
        assert(statement->deadline() == Now() + kTimeout);
        crossed.store(true);
        report("idle I/O: statement clock reached deadline between scan and poll");
    }
    chunkdb::ChunkServer* server = nullptr;
    std::uint64_t target = 0U;
    const std::function<void(std::string_view)> report = chunkdb::test::FeedPhaseWatchdog::Reporter();
};

void TestStatementDeadlineExpiresAfterScan() {
    DeadlineGapHook hook;
    DeadlineGapHook::crossed.store(false);
    auto config = BaseServerConfig(); config.worker_threads = 1U;
    ServerHarness harness("statement-deadline-after-scan", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { IdleQueuePressureHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient worker("127.0.0.1", harness.port); worker.SetReadDeadline(std::chrono::seconds(10)); worker.Hello();
    RawClient queued("127.0.0.1", harness.port); queued.SetReadDeadline(std::chrono::seconds(10));
    queued.SendLine("HELLO 3 WITH statement_timeout_ms=" + std::to_string(DeadlineGapHook::kTimeout.count()));
    hook.target = std::stoull(ReadHelloReply(queued).at("connection_id"));
    hook.server = harness.server.get();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    // Both sockets are queued or worker-owned. Keep the worker held and send
    // nothing else so the poll timeout alone must drive the cancellation.
    queued.SendLine("PING");
    queued.SetReadDeadline(std::chrono::seconds(10));
    assert(queued.ReadLine().starts_with("-ERR TIMEOUT applied=false"));
    assert(DeadlineGapHook::crossed.load());
    hook.Release();
    worker.SetReadDeadline(std::chrono::seconds(10));
    assert(worker.ReadLine() == "+PONG\r\n");
    queued.SetReadDeadline(std::chrono::seconds(10));
    queued.SendLine("PING"); assert(queued.ReadLine() == "+PONG\r\n");
}

// Holds the first statement a worker takes and records the connections whose
// statements were queued for a worker.
class HeldWorkerQueueHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t value) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kAfterStatementQueued) {
            queued_.push_back(value);
            changed_.notify_all();
        }
        if (point == Point::kBeforeWorkerHandle && !entered_) {
            entered_ = true;
            changed_.notify_all();
            changed_.wait(lock, [&] { return released_; });
        }
    }
    void WaitWorker() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return entered_; }));
    }
    void WaitQueued(std::uint64_t id) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10),
            [&] { return std::find(queued_.begin(), queued_.end(), id) != queued_.end(); }));
    }
    void Release() {
        { std::lock_guard lock(mutex_); released_ = true; }
        changed_.notify_all();
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<std::uint64_t> queued_;
    bool entered_ = false, released_ = false;
};

// The HELLO reply's `options` statement_timeout_ms and its connection id.
std::pair<std::string, std::uint64_t> HelloStatementTimeout(RawClient& client) {
    const auto reply = client.ReadReply();
    const std::string option = "$20\r\nstatement_timeout_ms\r\n:";
    const auto at = reply.find(option);
    assert(reply.starts_with("%15\r\n") && at != std::string::npos && reply.find(option, at + 1U) == std::string::npos);
    const auto value = reply.substr(at + option.size(), reply.find("\r\n", at + option.size()) - at - option.size());
    const std::string id_key = "$13\r\nconnection_id\r\n:";
    const auto id_at = reply.find(id_key);
    assert(id_at != std::string::npos);
    return {value, std::stoull(reply.substr(id_at + id_key.size()))};
}

// The server default statement timeout (--statement-timeout-ms) is the
// effective option HELLO reports when it names none and applies to such a
// session's statements; HELLO statement_timeout_ms=0 turns it off for that
// session and a nonzero value replaces it.
void TestServerDefaultStatementTimeout() {
    HeldWorkerQueueHook hook;
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    config.statement_timeout_ms = 1000U;
    ServerHarness harness("server-statement-timeout", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { HeldWorkerQueueHook& hook; ~Release() { hook.Release(); } } release{hook};
    // The statement that holds the worker must outlive the default itself.
    RawClient worker("127.0.0.1", harness.port); worker.SetReadDeadline(std::chrono::seconds(10));
    worker.SendLine("HELLO 3 WITH statement_timeout_ms=0");
    assert(HelloStatementTimeout(worker).first == "0");
    RawClient defaulted("127.0.0.1", harness.port); defaulted.SetReadDeadline(std::chrono::seconds(10));
    defaulted.SendLine("HELLO 3");
    const auto [default_value, default_id] = HelloStatementTimeout(defaulted);
    assert(default_value == "1000");
    RawClient disabled("127.0.0.1", harness.port); disabled.SetReadDeadline(std::chrono::seconds(10));
    disabled.SendLine("HELLO 3 WITH statement_timeout_ms=0");
    const auto [disabled_value, disabled_id] = HelloStatementTimeout(disabled);
    assert(disabled_value == "0");
    RawClient replaced("127.0.0.1", harness.port); replaced.SetReadDeadline(std::chrono::seconds(10));
    replaced.SendLine("HELLO 3 WITH statement_timeout_ms=86400000");
    const auto [replaced_value, replaced_id] = HelloStatementTimeout(replaced);
    assert(replaced_value == "86400000");

    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    // Queued in this order, behind the held worker.
    disabled.SendLine("PING"); hook.WaitQueued(disabled_id);
    replaced.SendLine("PING"); hook.WaitQueued(replaced_id);
    defaulted.SendLine("PING"); hook.WaitQueued(default_id);
    const auto disabled_statement = chunkdb::FeedDeliveryTestAccess::CurrentStatement(*harness.server, disabled_id);
    const auto replaced_statement = chunkdb::FeedDeliveryTestAccess::CurrentStatement(*harness.server, replaced_id);
    const auto default_statement = chunkdb::FeedDeliveryTestAccess::CurrentStatement(*harness.server, default_id);
    assert(disabled_statement && !disabled_statement->deadline());
    assert(replaced_statement && replaced_statement->deadline());
    assert(default_statement && default_statement->deadline());
    assert(*replaced_statement->deadline() - *default_statement->deadline() > std::chrono::hours(23));
    // The defaulted statement times out in the queue; the two queued before it
    // have waited longer and are still queued.
    assert(defaulted.ReadLine().starts_with("-ERR TIMEOUT applied=false"));
    assert(disabled_statement->phase() == chunkdb::StatementControl::Phase::kQueued);
    assert(replaced_statement->phase() == chunkdb::StatementControl::Phase::kQueued);
    hook.Release();
    assert(worker.ReadLine() == "+PONG\r\n");
    assert(disabled.ReadLine() == "+PONG\r\n");
    assert(replaced.ReadLine() == "+PONG\r\n");
    defaulted.SendLine("PING"); assert(defaulted.ReadLine() == "+PONG\r\n");
}

void TestReadRelatedChunksAtOneCut() {
    auto store = BaseStoreConfig();
    store.query_limits.txn_max_read_chunks = 1U;
    store.query_limits.max_area_chunks = 1U;
    ServerHarness harness("read-related-chunks", store,
        chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = std::chrono::seconds(60)}, BaseServerConfig());
    RawClient reader("127.0.0.1", harness.port);
    RawClient terrain_writer("127.0.0.1", harness.port);
    RawClient entities_writer("127.0.0.1", harness.port);
    for (auto* client : {&reader, &terrain_writer, &entities_writer}) {
        client->SetReadDeadline(std::chrono::seconds(10));
        client->Hello();
    }
    const auto run = [](RawClient& client, const char* statement) {
        client.SendLine(statement);
        return client.ReadReply();
    };
    assert(run(terrain_writer, "CREATE TABLE terrain (height i16) CHUNK 4 x 4") == "+OK\r\n");
    assert(run(entities_writer, "CREATE TABLE entities (units u16) CHUNK 4 x 4") == "+OK\r\n");
    assert(run(terrain_writer, "SET BLOCK 4 -4 IN terrain height = 10").starts_with(':'));
    assert(run(entities_writer, "SET BLOCK 4 -4 IN entities units = 1").starts_with(':'));

    constexpr auto terrain_read = "GET CHUNK 1 -1 FROM terrain";
    constexpr auto entities_read = "GET CHUNK 1 -1 FROM entities";
    const auto terrain_before = run(terrain_writer, terrain_read);
    const auto entities_before = run(entities_writer, entities_read);
    assert(terrain_before.starts_with('$') && entities_before.starts_with('$'));

    assert(run(reader, "BEGIN") == "+OK\r\n");
    assert(run(reader, terrain_read) == terrain_before);
    assert(run(reader, entities_read) == "-ERR INVALID_ARGUMENT reason=invalid_argument a transaction reads at most 1 chunks\r\n");
    assert(run(reader, terrain_read) == terrain_before);
    assert(run(reader, "COMMIT") == "_\r\n");

    // Wait for both writes to be acknowledged between the two reads.
    // Reading the second table at its live revision would mix the cuts.
    assert(run(reader, "BEGIN READ ONLY") == "+OK\r\n");
    assert(run(reader, terrain_read) == terrain_before);
    assert(run(terrain_writer, "SET BLOCK 4 -4 IN terrain height = 20").starts_with(':'));
    assert(run(entities_writer, "SET BLOCK 4 -4 IN entities units = 2").starts_with(':'));
    assert(run(reader, entities_read) == entities_before);
    assert(run(reader, terrain_read) == terrain_before);
    assert(run(reader, "GET AREA 1 -1 TO 2 -1 FROM entities") ==
        "-ERR INVALID_ARGUMENT reason=invalid_argument area exceeds its limit of 1 requested chunks; use LIMIT\r\n");
    const auto page = run(reader, "GET AREA 1 -1 TO 2 -1 FROM entities LIMIT 1");
    assert(page.find("*3\r\n:1\r\n:-1\r\n" + entities_before) != std::string::npos);
    assert(run(reader, "AGGREGATE AREA 1 -1 TO 2 -1 FROM entities COUNT(*)") ==
        "-ERR INVALID_ARGUMENT reason=invalid_argument AGGREGATE covers at most 1 chunks; aggregate smaller areas and combine their results\r\n");
    assert(run(reader, "SCAN CHUNKS FROM entities LIMIT 1025") ==
        "-ERR INVALID_ARGUMENT reason=invalid_argument LIMIT must be between 1 and 1024\r\n");
    assert(run(reader, "SCAN CHUNKS FROM entities SINCE 0") ==
        "-ERR INVALID_ARGUMENT reason=invalid_argument SCAN CHUNKS SINCE does not run inside a transaction\r\n");
    assert(run(reader, "COMMIT") == "_\r\n");
    assert(run(reader, "GET BLOCK 4 -4 FROM terrain") == "*1\r\n:20\r\n");
    assert(run(reader, "GET BLOCK 4 -4 FROM entities") == "*1\r\n:2\r\n");

    assert(run(reader, "BEGIN READ ONLY") == "+OK\r\n");
    assert(run(reader, "GET BLOCK 4 -4 FROM terrain") == "*1\r\n:20\r\n");
    assert(run(terrain_writer, "BEGIN") == "+OK\r\n");
    assert(run(terrain_writer, "SET BLOCK 4 -4 IN terrain height = 30") == "_\r\n");
    assert(run(terrain_writer, "SET BLOCK 4 -4 IN entities units = 3") == "_\r\n");
    const auto committed = run(terrain_writer, "COMMIT");
    assert(committed.starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n$8\r\nversions\r\n%2\r\n"));
    assert(committed.find("$7\r\nterrain\r\n:") != std::string::npos);
    assert(committed.find("$8\r\nentities\r\n:") != std::string::npos);
    assert(run(entities_writer, "SHOW STATUS").find("$3\r\ntxn\r\n:1\r\n") != std::string::npos);
    assert(run(reader, "GET BLOCK 4 -4 FROM entities") == "*1\r\n:2\r\n");
    assert(run(reader, "COMMIT") == "_\r\n");
    assert(run(reader, "GET BLOCK 4 -4 FROM terrain") == "*1\r\n:30\r\n");
    assert(run(reader, "GET BLOCK 4 -4 FROM entities") == "*1\r\n:3\r\n");
}

// A transaction past --txn-max-duration-ms whose client sends nothing does
// not keep other connections' transactional writes out of
// --txn-total-bytes, and an idle connection with an open transaction still
// closes at the idle timeout, releasing its bytes.
void TestExpiredTransactionReleasesBudget() {
    // One private copy of a chunk of t fits, two do not.
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
        .txn_max_duration = std::chrono::milliseconds(500),
        .txn_total_bytes = 2U * (chunkdb::SessionTransaction::SnapshotTableBytes("t") +
            chunkdb::SessionTransaction::SnapshotTableBytes("default")) + 50U,
    };
    {
        ServerHarness harness("txn-expired-budget", BaseStoreConfig(), engine_cfg, BaseServerConfig());
        RawClient holder("127.0.0.1", harness.port);
        holder.Hello();
        holder.SendLine("CREATE TABLE t (n u16 REQUIRED) CHUNK 4 x 4");
        assert(holder.ReadLine() == "+OK\r\n");
        holder.SendLine("BEGIN");
        assert(holder.ReadLine() == "+OK\r\n");
        holder.SendLine("GET CHUNK 0 0 FROM t");
        assert(holder.ReadLine() == "_\r\n");
        holder.SendLine("SET BLOCK 0 0 IN t n = 1");
        assert(holder.ReadLine() == "_\r\n");
        std::this_thread::sleep_for(std::chrono::milliseconds(700));

        RawClient other("127.0.0.1", harness.port);
        other.Hello();
        other.SendLine("BEGIN");
        assert(other.ReadLine() == "+OK\r\n");
        other.SendLine("GET CHUNK 1 0 FROM t");
        assert(other.ReadLine() == "_\r\n");
        other.SendLine("SET BLOCK 4 0 IN t n = 2");
        assert(other.ReadLine() == "_\r\n");
        holder.SendLine("PING");
        assert(holder.ReadLine().rfind("-ERR CONFLICT reason=duration ", 0) == 0);
        holder.SendLine("COMMIT");
        assert(holder.ReadLine().rfind("-ERR CONFLICT reason=duration ", 0) == 0);
        other.SendLine("COMMIT");
        assert(other.ReadLine().rfind(":", 0) == 0);
        other.SendLine("GET BLOCK 0 0 FROM t");
        assert(other.ReadLine() == "_\r\n");
    }
    engine_cfg.txn_max_duration = std::chrono::milliseconds(60000);
    auto server_cfg = BaseServerConfig();
    server_cfg.idle_connection_timeout_ms = 300;
    ServerHarness harness("txn-idle-budget", BaseStoreConfig(), engine_cfg, server_cfg);
    RawClient idle("127.0.0.1", harness.port);
    idle.Hello();
    idle.SendLine("CREATE TABLE t (n u16 REQUIRED) CHUNK 4 x 4");
    assert(idle.ReadLine() == "+OK\r\n");
    idle.SendLine("BEGIN");
    assert(idle.ReadLine() == "+OK\r\n");
    idle.SendLine("GET CHUNK 0 0 FROM t");
    assert(idle.ReadLine() == "_\r\n");
    idle.SendLine("SET BLOCK 0 0 IN t n = 1");
    assert(idle.ReadLine() == "_\r\n");
    assert(idle.WaitForClose(std::chrono::milliseconds(5000)));
    RawClient other("127.0.0.1", harness.port);
    other.Hello();
    other.SendLine("BEGIN");
    assert(other.ReadLine() == "+OK\r\n");
    other.SendLine("GET CHUNK 1 0 FROM t");
    assert(other.ReadLine() == "_\r\n");
    other.SendLine("SET BLOCK 4 0 IN t n = 2");
    assert(other.ReadLine() == "_\r\n");
}

void TestSlowResponseDrainDeadlineReleasesWorker() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    auto store_cfg = BaseStoreConfig();
    store_cfg.geometry.chunk_width_blocks = 512;
    store_cfg.geometry.chunk_height_blocks = 512;
    store_cfg.geometry.block_bits = 32;

    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 250;
    server_cfg.idle_connection_timeout_ms = 1000;

    ServerHarness harness("slow-response-drain-deadline", store_cfg, engine_cfg, server_cfg);
    {
        auto lease = harness.catalog->Find("default")->Acquire();
        lease->store().SetBlockBits(0, 0, std::string(32, '0'));
    }
    RawClient slow("127.0.0.1", harness.port);
    slow.SetReceiveBuffer(1024);
    // HELLO and a 1 MiB GET CHUNK reply in one write, read slowly.
    slow.SendBytes("HELLO 3\r\nGET CHUNK 0 0 FROM default\r\n");

    std::size_t bytes_read = 0;
    assert(slow.ReadSomeWithin(std::chrono::milliseconds(1000), 512, &bytes_read));
    assert(bytes_read > 0);

    for (int i = 0; i < 4; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
        assert(slow.ReadSomeWithin(std::chrono::milliseconds(500), 512, &bytes_read));
        if (bytes_read == 0) {
            break;
        }
    }

    // The server terminates the slow connection server-side once the deadline
    // is hit; assert that via the log. We intentionally do NOT assert that the
    // slow client observes the TCP close within a fixed window: the test set
    // SO_RCVBUF=1024, which throttles delivery of the already-buffered response
    // so severely that graceful close (drain + FIN) can take tens of seconds on
    // Linux (verified: a continuously-draining client still saw no EOF after
    // 30s). Likewise, whether the deadline fires in the write phase or the
    // following idle-read phase depends on OS socket-buffer autotuning (differs
    // across Linux/macOS), so accept either phase.
    assert(logs.WaitContains("connection terminated", std::chrono::seconds(5)));
    assert(logs.Contains("phase=write") || logs.Contains("phase=read"));
    assert(logs.Contains("reason=timeout"));
    // A write deadline reports progress within the current reply buffer.
    assert(!logs.Contains("phase=write") || logs.Contains("reply progress deadline exceeded"));

    // After the slow connection is terminated, the single worker must be able
    // to serve a new client.
    RawClient fast("127.0.0.1", harness.port);
    fast.SendLine("HELLO 3");
    std::string response;
    assert(fast.ReadLineWithin(std::chrono::milliseconds(2000), &response));
    assert(response == "%15\r\n");
}

class PayloadCreditHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t id) override {
        std::vector<std::uint64_t>* entries;
        switch (point) {
            case Point::kAfterPayloadCreditQueued: entries = &queued_; break;
            case Point::kAfterPayloadCreditGranted: entries = &granted_; break;
            case Point::kAfterPayloadCreditRefused: entries = &refused_; break;
            default: return;
        }
        { std::lock_guard lock(mutex_); entries->push_back(id); }
        changed_.notify_all();
    }
    void Wait(std::uint64_t id, bool granted) {
        std::unique_lock lock(mutex_);
        const auto& entries = granted ? granted_ : queued_;
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] {
            return std::find(entries.begin(), entries.end(), id) != entries.end();
        }));
    }
    bool Granted(std::uint64_t id) {
        std::lock_guard lock(mutex_);
        return std::find(granted_.begin(), granted_.end(), id) != granted_.end();
    }
    bool Refused(std::uint64_t id) {
        std::lock_guard lock(mutex_);
        return std::find(refused_.begin(), refused_.end(), id) != refused_.end();
    }
    void RequireRefusalBeforeReply(std::uint64_t id) { refusal_reply_.store(id); }
    std::size_t ReplyWriteLimit(std::uint64_t id, std::size_t, std::size_t offered) override {
        if (id != 0U && id == refusal_reply_.load()) assert(Refused(id));
        return offered;
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<std::uint64_t> queued_, granted_, refused_;
    std::atomic<std::uint64_t> refusal_reply_{0U};
};

void TestBufferedFrameTimingIncludesCreditPark() {
    struct BufferedChunk final : chunkdb::FeedDeliveryTestHook {
        void Run(Point, std::size_t) override {}

        std::size_t ClientReadChunk(std::uint64_t connection, std::span<char> buffer, std::size_t received) override {
            if (connection != id) return received;
            // Script a single recv containing the entire request independent of TCP segmentation.
            assert(received == 1U && buffer.front() == '~' && request.size() <= buffer.size());
            return request.copy(buffer.data(), buffer.size());
        }

        const std::string request = "SET CHUNK 0 0 IN default $1\r\n" +
            Frame(ChunkFormOf(std::string(2U, '\xff'), std::string(8U, '\x44')));
        std::uint64_t id = 0U;
    } hook;
    auto config = OneWorkerConfig();
    config.request_timing = std::make_shared<chunkdb::ServerRequestTiming>();
    ServerHarness harness("buffered-frame-timing", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient client("127.0.0.1", harness.port);
    hook.id = HelloId(client);
    const auto timing = std::make_shared<chunkdb::RequestTimingConnection>(0U, 1U, 1U);
    config.request_timing->Register(hook.id, timing);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    client.SendBytes("~");
    assert(ReadVersion(client) != 0U);

    const auto samples = timing->Take(std::chrono::seconds(5));
    const auto& sample = samples.front();
    assert(sample.polled && sample.received && sample.parsed && sample.framing && sample.payload_credit_wait);
    assert(sample.input_poller.unregister_time && !sample.handoff_unregister);
    assert(!sample.input_poller.register_time && sample.unregistering && sample.unregistered);
    assert(*sample.input_poller.unregister_time <= *sample.payload_credit_wait);
    assert(*sample.framing + *sample.payload_credit_wait <= *sample.parsed - *sample.received);
}

void TestFramedSetBlockResolvesCurrentSchema() {
    PayloadCreditHook hook;
    auto config = BaseServerConfig();
    config.client_io_timeout_ms = 30000;
    ServerHarness harness("framed-set-block-schema", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient ddl("127.0.0.1", harness.port);
    ddl.SetReadDeadline(std::chrono::seconds(10));
    ddl.Hello();
    ddl.SendLine("CREATE TABLE changing (a u8) CHUNK 4 x 4");
    assert(ddl.ReadLine() == "+OK\r\n");

    RawClient writer("127.0.0.1", harness.port);
    writer.SetReadDeadline(std::chrono::seconds(10));
    writer.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(writer).at("connection_id"));
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    writer.SendLine("SET BLOCK 0 0 IN changing a=$1");
    hook.Wait(id, true);

    ddl.SendLine("ALTER TABLE changing RENAME COLUMN a TO b");
    ddl.SetReadDeadline(std::chrono::seconds(10));
    assert(ddl.ReadLine() == "+OK\r\n");
    std::string frame = "$8\r\n";
    frame += '\x07';
    frame.append(7U, '\0');
    frame += "\r\n";
    writer.SendBytes(frame + "GET BLOCK 0 0 FROM changing\r\nSET BLOCK 0 0 IN changing b=$1\r\n" +
        frame + "GET BLOCK 0 0 FROM changing\r\n");
    writer.SetReadDeadline(std::chrono::seconds(10));
    assert(writer.ReadLine() == "-ERR INVALID_ARGUMENT reason=invalid_argument the table has no column a; "
        "use DESCRIBE <table> to check column names\r\n");
    assert(writer.ReadLine() == "_\r\n");
    (void)ReadVersion(writer);
    assert(writer.ReadReply() == "*1\r\n:7\r\n");
}

class BlockSyntaxCacheHook final : public chunkdb::CommandEngineTestHook {
  public:
    explicit BlockSyntaxCacheHook(bool fail_first_allocation = false) : fail_next_(fail_first_allocation) {}

    void Run(Point point, std::string_view) override {
        if (point == Point::kBeforeBlockSyntaxCacheAllocation) {
            allocation_attempts.fetch_add(1U);
            if (fail_next_.exchange(false)) throw std::bad_alloc{};
        } else if (point == Point::kReuseBlockSyntax) {
            hits.fetch_add(1U);
        }
    }

    std::atomic<std::size_t> allocation_attempts{0U};
    std::atomic<std::size_t> hits{0U};

  private:
    std::atomic<bool> fail_next_;
};

void TestFramedSetBlockSurvivesSyntaxAllocationFailure() {
    PayloadCreditHook credit_hook;
    BlockSyntaxCacheHook syntax_hook(true);
    ServerHarness harness("framed-set-block-syntax-allocation", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(10));
    client.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
    const auto budget = chunkdb::FeedDeliveryTestAccess::BlockSyntaxBudget(*harness.server);
    assert(budget);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &credit_hook);
    harness.engine->SetHookForTests(&syntax_hook);
    client.SendLine("SET BLOCK 0 0 IN default bits=$1");
    credit_hook.Wait(id, true);
    assert(syntax_hook.allocation_attempts.load() == 1U && budget->used() == 0U);

    client.SendBytes("$1\r\n\x06\r\nGET BLOCK 0 0 FROM default\r\n");
    client.SetReadDeadline(std::chrono::seconds(10));
    (void)ReadVersion(client);
    assert(client.ReadReply() == "*1\r\n$1\r\n\x06\r\n");
    assert(syntax_hook.hits.load() == 0U);
}

void TestFramedSetBlockSyntaxBudget() {
    PayloadCreditHook hook;
    BlockSyntaxCacheHook syntax_hook;
    auto config = BaseServerConfig();
    config.client_io_timeout_ms = 60000;
    ServerHarness harness("framed-set-block-syntax-budget", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient setup("127.0.0.1", harness.port);
    setup.SetReadDeadline(std::chrono::seconds(10));
    setup.Hello();
    setup.SendLine("CREATE TABLE wide (n u8, note text(4096)) CHUNK 4 x 4");
    assert(setup.ReadLine() == "+OK\r\n");
    const auto budget = chunkdb::FeedDeliveryTestAccess::BlockSyntaxBudget(*harness.server);
    assert(budget && budget->used() == 0U);
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    harness.engine->SetHookForTests(&syntax_hook);

    const std::string note(4096U, 'x');
    const auto park = [&](RawClient& client, unsigned x) {
        client.SetReadDeadline(std::chrono::seconds(10));
        client.SendLine("HELLO 3");
        const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
        client.SendLine("SET BLOCK " + std::to_string(x) + " 0 IN wide n=$1, note='" + note + "'");
        hook.Wait(id, true);
    };
    RawClient first("127.0.0.1", harness.port);
    park(first, 0U);
    const auto first_bytes = budget->used();
    assert(first_bytes > note.size());
    RawClient second("127.0.0.1", harness.port);
    park(second, 1U);
    const auto parked_bytes = budget->used();
    assert(parked_bytes > first_bytes + note.size());

    // Fill the remaining reserve while both requests are waiting on the wire.
    // Another statement must still admit its frame and execute by reparsing.
    const auto held = budget->limit() - parked_bytes;
    assert(budget->TryReserve(held));
    RawClient fallback("127.0.0.1", harness.port);
    park(fallback, 2U);
    assert(budget->used() == budget->limit());
    std::string frame = "$8\r\n";
    frame += '\x07';
    frame.append(7U, '\0');
    frame += "\r\n";
    fallback.SendBytes(frame + "GET BLOCK 2 0 FROM wide\r\n");
    fallback.SetReadDeadline(std::chrono::seconds(10));
    (void)ReadVersion(fallback);
    assert(fallback.ReadReply() == "*2\r\n:7\r\n$4096\r\n" + note + "\r\n");
    assert(syntax_hook.allocation_attempts.load() == 2U && syntax_hook.hits.load() == 0U);
    assert(budget->used() == budget->limit());
    budget->Release(held);

    first.SendBytes(frame);
    first.SetReadDeadline(std::chrono::seconds(10));
    (void)ReadVersion(first);
    assert(syntax_hook.hits.load() == 1U);
    assert(budget->used() == parked_bytes - first_bytes);

    second.SendBytes("$9\r\n");
    second.SetReadDeadline(std::chrono::seconds(10));
    assert(second.ReadLine() == "-ERR PROTOCOL reason=parameter_frame_limit $1 is longer than its column holds (8 bytes)\r\n");
    assert(budget->used() == 0U);
}

template <typename Client>
void TestKillIdleTransactionReleasesHistory(bool tls) {
    auto config = BaseServerConfig(); config.tls_enabled = tls; config.worker_threads = 1U;
    ServerHarness harness(tls ? "kill-idle-txn-tls" : "kill-idle-txn", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = chunkdb::txn_test::kTxnDuration}, config);
    Client owner("127.0.0.1", harness.port); owner.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(owner).at("connection_id"));
    Client controller("127.0.0.1", harness.port); controller.Hello();
    controller.SendLine("SET BLOCK 0 0 IN default bits = b'1000'"); (void)ReadVersion(controller);
    owner.SendLine("BEGIN"); assert(owner.ReadLine() == "+OK\r\n");
    owner.SendLine("SET BLOCK 0 0 IN default bits = b'0100'"); assert(owner.ReadLine() == "_\r\n");
    controller.SendLine("SET BLOCK 0 0 IN default bits = b'0010'"); (void)ReadVersion(controller);
    auto lease = harness.catalog->Require("default")->Acquire();
    assert(lease->store().TxnRegisteredCountForTests() == 1U);
    assert(lease->store().TxnKeptStateCountForTests() == 1U);
    controller.SendLine("KILL CONNECTION " + std::to_string(id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    assert(owner.WaitForClose(std::chrono::seconds(5)));
    assert(lease->store().TxnRegisteredCountForTests() == 0U);
    assert(lease->store().TxnKeptStateCountForTests() == 0U);
    assert(lease->store().GetBlockBits(0, 0) == "0010");
}

template <typename Client>
void TestKillDecidedCommitPreservesOutcome(bool tls) {
    auto config = BaseServerConfig(); config.tls_enabled = tls; config.worker_threads = 1U;
    ServerHarness harness(tls ? "kill-decided-commit-tls" : "kill-decided-commit", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = chunkdb::txn_test::kTxnDuration}, config);
    Client owner("127.0.0.1", harness.port); owner.SetReadDeadline(std::chrono::seconds(10));
    owner.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(owner).at("connection_id"));
    Client controller("127.0.0.1", harness.port); controller.SetReadDeadline(std::chrono::seconds(10)); controller.Hello();
    owner.SendLine("BEGIN"); assert(owner.ReadLine() == "+OK\r\n");
    owner.SendLine("SET BLOCK 0 0 IN default bits = b'0100'"); assert(owner.ReadLine() == "_\r\n");
    auto lease = harness.catalog->Require("default")->Acquire();
    auto& store = lease->store();
    constexpr auto point = chunkdb::TxnPausePoint::kBeforePostCommitOutcome;
    store.ArmTxnPauseForTests(point);
    struct Resume {
        chunkdb::ChunkStore& store;
        bool armed = true;
        ~Resume() { if (armed) store.ResumeTxnForTests(point); }
    } resume{store};
    owner.SendLine("COMMIT");
    assert(store.WaitForTxnPauseForTests(point));
    controller.SendLine("KILL CONNECTION " + std::to_string(id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    store.ResumeTxnForTests(point); resume.armed = false;
    assert(ReadVersion(owner) != 0U);
    assert(owner.WaitForClose(std::chrono::seconds(5)));
    assert(store.GetBlockBits(0, 0) == "0100");
    assert(store.TxnRegisteredCountForTests() == 0U);
}

void TestRemovingCreditHeadAdmitsNextWaiter() {
    PayloadCreditHook hook;
    auto config = BaseServerConfig(); config.client_io_timeout_ms = 30000;
    ServerHarness harness("payload-credit-head", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient controller("127.0.0.1", harness.port); controller.Hello();
    controller.SendLine("CREATE TABLE wide (v bits(512)) CHUNK 1024 x 1024");
    assert(controller.ReadLine() == "+OK\r\n");
    controller.SendLine("ALTER TABLE wide SET var_max_chunk_bytes = 67108864");
    assert(controller.ReadLine() == "+OK\r\n");
    controller.SendLine("CREATE TABLE small (f u8 REQUIRED, v bytes(16777216) NULL) CHUNK 1 x 1");
    assert(controller.ReadLine() == "+OK\r\n");
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    std::vector<std::unique_ptr<RawClient>> owners;
    std::uint64_t head_id = 0U;
    for (std::size_t i = 0U; i < 16U; ++i) {
        auto client = std::make_unique<RawClient>("127.0.0.1", harness.port);
        client->SendLine("HELLO 3");
        const auto id = std::stoull(ReadHelloReply(*client).at("connection_id"));
        client->SendLine("SET CHUNK 0 0 IN wide $1");
        hook.Wait(id, i < 15U);
        if (i == 15U) { head_id = id; assert(!hook.Granted(id)); }
        owners.push_back(std::move(client));
    }
    RawClient small("127.0.0.1", harness.port); small.SendLine("HELLO 3");
    const auto small_id = std::stoull(ReadHelloReply(small).at("connection_id"));
    small.SendLine("SET BLOCK 0 0 IN small v = $1");
    hook.Wait(small_id, false);
    assert(!hook.Granted(small_id));
    // The removed head owns no payload reservation, so its removal returns no bytes.
    controller.SendLine("KILL CONNECTION " + std::to_string(head_id));
    assert(controller.ReadReply().ends_with("#t\r\n"));
    hook.Wait(small_id, true);
}

class LoginCreditHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        if (point != Point::kAfterPayloadCreditGranted) return;
        { std::lock_guard lock(mutex_); ++granted_; }
        changed_.notify_all();
    }
    void WaitGranted(std::size_t count) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(10), [&] { return granted_ >= count; }));
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::size_t granted_ = 0U;
};

// Before login a kept frame is charged the length its header gives, so many
// logins with an unfinished client_name frame hold only those bytes; charged
// the most such a HELLO could keep and drain, 15 of them filled the reserve.
void TestLoginFramesChargedByLength() {
    LoginCreditHook hook;
    auto config = BaseServerConfig(); config.client_io_timeout_ms = 30000;
    ServerHarness harness("login-frame-credit", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    // A completed HELLO shows the transports the hook is installed in have started.
    RawClient ready("127.0.0.1", harness.port); ready.SetReadDeadline(std::chrono::seconds(10)); ready.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    std::vector<std::unique_ptr<RawClient>> logins;
    for (std::size_t i = 0U; i < 24U; ++i) {
        auto client = std::make_unique<RawClient>("127.0.0.1", harness.port);
        client->SetReadDeadline(std::chrono::seconds(10));
        client->SendBytes("HELLO 3 WITH client_name=$1\r\n$4\r\n");
        hook.WaitGranted(i + 1U);
        logins.push_back(std::move(client));
    }
    for (auto& client : logins) {
        client->SendBytes("name\r\n");
        (void)ReadHelloReply(*client);
    }
}

// Before login a line and a kept frame take at most 8192 bytes, and the
// login reserves hold more stalled logins than one source may open: 64
// connections stopped inside a client_name frame at that limit leave a new
// login and a logged-in connection's reads unaffected; charged the
// --max-line-bytes of 1 MiB per line, 16 of them filled the line reserve.
void TestStalledLoginsLeaveLoginsAndReads() {
    LoginCreditHook hook;
    auto config = BaseServerConfig(); config.client_io_timeout_ms = 30000; config.max_line_bytes = 1048576U;
    config.max_handshakes_per_ip = 0U;
    ServerHarness harness("login-stalled", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient logged("127.0.0.1", harness.port); logged.SetReadDeadline(std::chrono::seconds(10)); logged.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    std::vector<std::unique_ptr<RawClient>> stalled;
    for (std::size_t i = 0U; i < 64U; ++i) {
        stalled.push_back(std::make_unique<RawClient>("127.0.0.1", harness.port));
        stalled.back()->SendBytes("HELLO 3 WITH client_name=$1\r\n$8192\r\n" + std::string(4000, 'a'));
        hook.WaitGranted(i + 1U);
    }
    RawClient login("127.0.0.1", harness.port); login.SetReadDeadline(std::chrono::seconds(10));
    login.SendBytes("HELLO 3 WITH client_name=$1\r\n$4\r\nname\r\n");
    (void)ReadHelloReply(login);
    logged.SendLine("PING"); assert(logged.ReadLine() == "+PONG\r\n");
    // Longer values and lines before login are refused.
    RawClient long_name("127.0.0.1", harness.port); long_name.SetReadDeadline(std::chrono::seconds(10));
    long_name.SendBytes("HELLO 3 WITH client_name=$1\r\n$8193\r\n" + std::string(8193, 'a') + "\r\n");
    assert(long_name.ReadLine().starts_with("-ERR INVALID_ARGUMENT reason=option_value option=client_name "));
    RawClient long_line("127.0.0.1", harness.port); long_line.SetReadDeadline(std::chrono::seconds(10));
    long_line.SendBytes("HELLO 3 WITH client_name='" + std::string(8200, 'a') + "'\r\n");
    assert(long_line.ReadLine().starts_with("-ERR PROTOCOL reason=request_line_limit "));
    assert(long_line.WaitForClose(std::chrono::seconds(5)));
}

// Time spent waiting for the server's input credit is not the client's
// lateness: the frame deadline starts when the credit is granted, and a
// wait longer than the I/O timeout is refused with BUSY.
void CheckPayloadCreditWait(bool granted) {
    PayloadCreditHook hook;
    constexpr auto io_timeout = std::chrono::milliseconds(1000);
    auto config = BaseServerConfig(); config.client_io_timeout_ms = io_timeout.count(); config.worker_threads = 1U;
    ServerHarness harness("payload-credit-wait", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false, .txn_max_duration = chunkdb::txn_test::kTxnDuration}, config);
    RawClient controller("127.0.0.1", harness.port); controller.Hello();
    controller.SendLine("CREATE TABLE wide (v bits(512)) CHUNK 1024 x 1024");
    assert(controller.ReadLine() == "+OK\r\n");
    controller.SendLine("ALTER TABLE wide SET var_max_chunk_bytes = 67108864");
    assert(controller.ReadLine() == "+OK\r\n");
    // A paused COMMIT holds the only worker, so complete requests keep their credit in its queue.
    RawClient owner("127.0.0.1", harness.port); owner.SetReadDeadline(std::chrono::seconds(20)); owner.Hello();
    owner.SendLine("BEGIN"); assert(owner.ReadLine() == "+OK\r\n");
    owner.SendLine("SET BLOCK 0 0 IN default bits = b'0100'"); assert(owner.ReadLine() == "_\r\n");
    auto lease = harness.catalog->Require("default")->Acquire();
    auto& store = lease->store();
    constexpr auto point = chunkdb::TxnPausePoint::kBeforePostCommitOutcome;
    store.ArmTxnPauseForTests(point);
    struct Resume {
        chunkdb::ChunkStore& store;
        bool armed = true;
        void operator()() { if (std::exchange(armed, false)) store.ResumeTxnForTests(point); }
        ~Resume() { (*this)(); }
    } resume{store};
    owner.SendLine("COMMIT");
    assert(store.WaitForTxnPauseForTests(point));
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    std::vector<std::unique_ptr<RawClient>> holders;
    for (std::size_t i = 0U; i < 15U; ++i) {
        auto client = std::make_unique<RawClient>("127.0.0.1", harness.port);
        client->SetReadDeadline(std::chrono::seconds(20));
        client->SendLine("HELLO 3");
        const auto id = std::stoull(ReadHelloReply(*client).at("connection_id"));
        client->SendBytes("SET CHUNK 0 0 IN wide $1\r\n$0\r\n\r\n");
        hook.Wait(id, true);
        holders.push_back(std::move(client));
    }
    const auto waiter = [&](RawClient& client) {
        client.SetReadDeadline(std::chrono::seconds(20));
        client.SendLine("HELLO 3");
        const auto id = std::stoull(ReadHelloReply(client).at("connection_id"));
        return id;
    };
    if (!granted) {
        // Line and frame on time, and no credit within the timeout.
        ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
        const auto credit_bytes = ChunkFormLimit(harness, "wide");
        RawClient refused("127.0.0.1", harness.port);
        const auto id = waiter(refused);
        hook.RequireRefusalBeforeReply(id);
        const auto start = Clock::now();
        refused.SendBytes("SET CHUNK 0 0 IN wide $1\r\n$0\r\n\r\n");
        hook.Wait(id, false);
        assert(refused.ReadLine().starts_with("-ERR BUSY reason=input_budget "));
        assert(hook.Refused(id));
        assert(logs.Contains("phase=input_credit requested_bytes=" + std::to_string(credit_bytes) + " "));
        assert(ClosedAtDeadline(Clock::now() - start, io_timeout));
        assert(refused.WaitForClose(std::chrono::seconds(5)));
        assert(!hook.Granted(id));
        return;
    }
    // Credit granted within the timeout of the wait; the frame follows more
    // than the timeout after its line, and within it of the grant.
    RawClient late("127.0.0.1", harness.port);
    const auto id = waiter(late);
    late.SendLine("SET CHUNK 0 0 IN wide $1");
    hook.Wait(id, false);
    std::this_thread::sleep_for(io_timeout * 6 / 10);
    resume();
    hook.Wait(id, true);
    std::this_thread::sleep_for(io_timeout * 6 / 10);
    late.SendBytes("$0\r\n\r\n");
    const auto reply = late.ReadLine();
    assert(!reply.starts_with("-ERR PROTOCOL"));
    late.SendLine("PING");
    assert(late.ReadLine() == "+PONG\r\n");
    assert(ReadVersion(owner) != 0U);
}

void TestPayloadCreditWaitIsRefused() { CheckPayloadCreditWait(false); }
void TestPayloadCreditGrantRestartsFrameDeadline() { CheckPayloadCreditWait(true); }

void TestAggregateInputRefusals() {
    LoginCreditHook hook;
    auto config = BaseServerConfig();
    config.client_io_timeout_ms = 30000U;
    // One data line reservation fits in the fixed 64 MiB pool.
    config.max_line_bytes = 40U * 1024U * 1024U;
    config.max_unparsed_parameter_bytes = std::size_t{2147483649ULL};
    ServerHarness harness("aggregate-input-refusals", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient holder("127.0.0.1", harness.port); holder.Hello();
    RawClient refused("127.0.0.1", harness.port); refused.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    holder.SendLine("SET BLOCK 0 0 IN default bits = $1");
    hook.WaitGranted(1U);
    refused.SendBytes("SET BLOCK 1 0 IN default bits = $1\r\n$-1\r\nPING\r\n");
    assert(refused.ReadLine() == "-ERR BUSY reason=request_line_budget aggregate request line byte bound reached\r\n");
    assert(refused.WaitForClose(std::chrono::seconds(5)) && refused.Received().empty());
    holder.SendBytes("$1\r\n\x01\r\n");
    assert(ReadVersion(holder) != 0U);

    // An invalid parameterized statement needs the configured discard
    // allowance, which exceeds the whole 2 GiB data input pool here.
    holder.SendLine("SET BLOCK 0 0 IN missing bits = $1");
    assert(holder.ReadLine() == "-ERR PROTOCOL reason=aggregate_input_limit request exceeds the aggregate input byte bound\r\n");
    assert(holder.WaitForClose(std::chrono::seconds(5)));
}

void TestWideNullableReadHasBoundedReplyAdmission() {
    ServerHarness harness("wide-nullable-reply", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port); client.SetReadDeadline(std::chrono::seconds(10)); client.Hello();
    std::string create = "CREATE TABLE wide (f u8 REQUIRED";
    for (std::size_t i = 0U; i < 32U; ++i) create += ",b" + std::to_string(i) + " bytes(16777216) NULL";
    client.SendLine(create + ") CHUNK 1 x 1"); assert(client.ReadLine() == "+OK\r\n");
    client.SendLine("SET BLOCK 0 0 IN wide f = 1"); (void)ReadVersion(client);
    client.SendLine("GET BLOCK 0 0 FROM wide COLUMNS f");
    assert(client.ReadReply() == "*1\r\n:1\r\n");
    client.SendLine("GET BLOCK 0 0 FROM wide");
    std::string expected = "*33\r\n:1\r\n";
    for (std::size_t i = 0U; i < 32U; ++i) expected += "_\r\n";
    assert(client.ReadReply() == expected);
    chunkdb::SessionState writer;
    (void)harness.engine->Execute(writer, "HELLO 3");
    const std::vector<std::optional<std::string>> parameters{std::string(1048564U, 'x')};
    assert(!harness.engine->Execute(writer, "SET BLOCK 0 0 IN wide f = 1, b0 = $1", parameters).starts_with('-'));
    std::string repeated = "GET BLOCK 0 0 FROM wide COLUMNS b0";
    for (std::size_t i = 1U; i < 65U; ++i) repeated += ",b0";
    client.SendLine(repeated);
    assert(client.ReadLine().starts_with("-ERR OUT_OF_RANGE"));
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
}
class StatementTrackerHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t count) override {
        if (point != Point::kAfterStatementTrackerScan) return;
        last.store(count);
        maximum.store(std::max(maximum.load(), count));
    }
    std::atomic<std::size_t> last{0U}, maximum{0U};
};
// SHOW CONNECTIONS reserves the encoded size of its listing, from a reserve of
// its own: with all but 64 KiB of it held a listing is answered, where the most
// a listing could take was reserved before; with all of it held the listing is
// refused with BUSY, and logins and other replies are answered.
void TestListingReplyShare() {
    ServerHarness harness("listing-reply-share", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false},
        BaseServerConfig());
    RawClient controller("127.0.0.1", harness.port); controller.SetReadDeadline(std::chrono::seconds(10)); controller.Hello();
    constexpr std::size_t kReserve = 16777216U;
    auto held = chunkdb::FeedDeliveryTestAccess::ReserveListingReplyCredit(*harness.server, kReserve - 65536U);
    assert(held);
    controller.SendLine("SHOW CONNECTIONS"); assert(controller.ReadReply().starts_with('*'));
    // The answered PING follows the end of the listing's write, which returned its reservation.
    controller.SendLine("PING"); assert(controller.ReadLine() == "+PONG\r\n");
    held.reset();
    held = chunkdb::FeedDeliveryTestAccess::ReserveListingReplyCredit(*harness.server, kReserve);
    assert(held);
    controller.SendLine("SHOW CONNECTIONS");
    assert(controller.ReadLine().starts_with("-ERR BUSY reason=reply_budget "));
    RawClient early("127.0.0.1", harness.port); early.SetReadDeadline(std::chrono::seconds(10));
    early.SendLine("SHOW CONNECTIONS");
    assert(early.ReadLine() == "-ERR BUSY reason=closing_reply_budget control reply budget is full\r\n");
    assert(early.WaitForClose(std::chrono::seconds(5)));
    RawClient login("127.0.0.1", harness.port); login.SetReadDeadline(std::chrono::seconds(10));
    login.SendLine("HELLO 3"); (void)ReadHelloReply(login);
    login.SendLine("HELLO 3"); assert(login.ReadLine().starts_with("-ERR PROTOCOL"));
    controller.SendLine("PING"); assert(controller.ReadLine() == "+PONG\r\n");
}

void TestReplyAdmissionPrecedesMutation() {
    StatementTrackerHook hook;
    ServerHarness harness("reply-credit-before-write", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port); client.SetReadDeadline(std::chrono::seconds(5)); client.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    auto credit = chunkdb::FeedDeliveryTestAccess::ReserveReplyCredit(*harness.server, 2147483648ULL);
    assert(credit);
    for (std::size_t i = 0U; i < 8U; ++i) {
        client.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
        assert(client.ReadLine().starts_with("-ERR BUSY reason=reply_budget"));
    }
    client.SendLine("SHOW CONNECTIONS");
    assert(client.ReadReply().starts_with('*'));
    assert(hook.last.load() == 0U && hook.maximum.load() <= 1U);
    {
        auto lease = harness.catalog->Require("default")->Acquire();
        assert(!lease->store().GetBlock(0, 0).has_value());
    }
    credit.reset();
    client.SendLine("SET BLOCK 0 0 IN default bits = b'1000'"); (void)ReadVersion(client);
    auto lease = harness.catalog->Require("default")->Acquire();
    assert(lease->store().GetBlockBits(0, 0) == "1000");
}

// A reply read steadily keeps renewing its progress deadline across many
// deadline intervals; once the reader stops, the connection is dropped at the
// deadline. GET CHUNK, GET AREA and SCAN CHUNKS WITH DATA replies larger than
// the socket buffers are written from their continuation in pieces of at most
// 64 KiB. `header` is the first byte of the reply; `reads_per_tick` 4 KiB
// reads every 50 ms keep it steady. `setup`, when given, prepares the data
// in place of the default table's block.
void TestSteadyReaderRenewsReplyProgressDeadline(bool fail_before_read = false,
    const std::string& query = "GET CHUNK 0 0 FROM default", char header = '$', std::size_t block_bits = 512U,
    int reads_per_tick = 256, const std::function<void(ServerHarness&)>& setup = {}) {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    struct QueueHook final : chunkdb::FeedDeliveryTestHook {
        chunkdb::ChunkServer* server = nullptr;
        std::mutex mutex;
        std::condition_variable changed;
        bool ready = false, released = false;
        std::size_t filled = 0U, reads = 0U, prefills = 0U;
        std::size_t buffer_size = 0U, buffer_offset = 0U; // As the last write attempt left the reply buffer.
        std::atomic<std::size_t> current_write{0U}, largest_write{0U}, writes{0U};
        void Run(Point point, std::size_t completed) override {
            if (point == Point::kBeforeReplyBufferWrite) {
                current_write.store(completed);
                largest_write.store(std::max(largest_write.load(), completed));
                writes.fetch_add(1U);
            }
            // The deadline is checked before each write, so the last attempt
            // can be the one that made progress rather than a blocked one.
            if (point == Point::kAfterReplyBufferWrite || point == Point::kAfterBlockedReplyWrite) {
                std::lock_guard lock(mutex);
                buffer_size = current_write.load();
                buffer_offset = completed;
            }
            if (point != Point::kAfterClientRead || completed != 1U) return;
            std::unique_lock lock(mutex);
            ++reads;
            changed.notify_all();
            if (ready) return;
            filled = chunkdb::FeedDeliveryTestAccess::FillActiveClientSendQueue(*server, 65536);
            ++prefills;
            ready = true;
            changed.notify_all();
            report("reply transport: paused after partial request read");
            changed.wait(lock, [&] { return released; });
            report("reply transport: partial request read resumed");
        }
        bool Wait() {
            std::unique_lock lock(mutex);
            return changed.wait_for(lock, std::chrono::seconds(10), [&] { return ready; });
        }
        void CheckSecondRead() {
            std::unique_lock lock(mutex);
            assert(changed.wait_for(lock, std::chrono::seconds(10), [&] { return reads >= 2U; }));
            assert(prefills == 1U);
        }
        void Release() {
            { std::lock_guard lock(mutex); released = true; }
            changed.notify_all();
        }
        std::string TimeoutMessage() {
            std::lock_guard lock(mutex);
            assert(buffer_size != 0U && buffer_offset <= buffer_size);
            return "reply progress deadline exceeded after " + std::to_string(buffer_offset) +
                " of " + std::to_string(buffer_size) + " bytes in the current reply buffer";
        }
        const std::function<void(std::string_view)> report = chunkdb::test::FeedPhaseWatchdog::Reporter();
    } hook;

    // This response remains in progress across several transport intervals.
    auto store_cfg = BaseStoreConfig();
    store_cfg.geometry = {
        .large_chunk_width_chunks = 1,
        .large_chunk_height_chunks = 1,
        .chunk_width_blocks = 1024,
        .chunk_height_blocks = 1024,
        .block_bits = static_cast<std::uint32_t>(block_bits),
    };
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 600;
    server_cfg.idle_connection_timeout_ms = 10000;

    ServerHarness harness("steady-slow-reader-deadline", store_cfg, engine_cfg, server_cfg);
    struct ReleaseHook {
        QueueHook& hook;
        ~ReleaseHook() { hook.Release(); }
    } release{hook};
    if (setup) {
        setup(harness);
    } else {
        auto lease = harness.catalog->Find("default")->Acquire();
        lease->store().SetBlockBits(0, 0, std::string(block_bits, '0'));
    }
    RawClient slow("127.0.0.1", harness.port);
    slow.SetReceiveBuffer(1048576);
    slow.Hello();
    hook.server = harness.server.get();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    slow.SendBytes(query.substr(0U, 6U));
    assert(hook.Wait());
    if (fail_before_read) throw std::runtime_error("injected first read failure");
    std::size_t first_read = 0U;
    assert(slow.ReadSomeWithin(std::chrono::seconds(1), 4096U, &first_read) && first_read != 0U);
    hook.Release();
    slow.SendBytes(query.substr(6U) + "\r\n" + query + "\r\n");
    hook.CheckSecondRead();
    // Discard exactly the fixture bytes before interpreting the actual reply.
    // The filled queue proves backpressure without exposing its bytes as CQL.
    assert(first_read <= hook.filled);
    for (auto remaining = hook.filled - first_read; remaining != 0U;) {
        std::size_t bytes_read = 0U;
        assert(slow.ReadSomeWithin(std::chrono::seconds(1), std::min<std::size_t>(remaining, 1048576U),
            &bytes_read) && bytes_read != 0U);
        remaining -= bytes_read;
    }
    assert(slow.ReadLine().starts_with(header));
    const auto start = Clock::now();
    std::mutex cadence_mutex;
    std::condition_variable cadence;
    std::unique_lock cadence_lock(cadence_mutex);
    for (std::size_t tick = 1U; tick <= 32U; ++tick) {
        for (int read = 0; read < reads_per_tick; ++read) {
            std::size_t bytes_read = 0;
            assert(slow.ReadSomeWithin(std::chrono::milliseconds(200), 4096, &bytes_read) && bytes_read != 0U);
        }
        (void)cadence.wait_until(cadence_lock, start + std::chrono::milliseconds(50U * tick), [] { return false; });
        if (logs.Contains("connection terminated")) throw std::runtime_error(logs.Text());
    }
    // No further reads return window credit, so output must now stop progressing.
    assert(logs.WaitContains("reply progress deadline exceeded after ", std::chrono::seconds(6)));
    assert(logs.Contains("phase=write"));
    assert(logs.Contains("reason=timeout"));
    assert(logs.Contains(hook.TimeoutMessage()));
    // The reply was written from its continuation, not from one encoded buffer.
    assert(hook.largest_write.load() <= 65536U && hook.writes.load() >= 64U);
}

// FNV-1a over streamed bytes.
struct StreamHash {
    std::uint64_t value = 14695981039346656037ULL;
    void operator()(std::string_view bytes) {
        for (const char c : bytes) value = (value ^ static_cast<unsigned char>(c)) * 1099511628211ULL;
    }
};

// One bulk string of `client`'s reply: its length and the hash of its bytes.
std::pair<std::size_t, std::uint64_t> StreamBulk(RawClient& client) {
    const auto header = client.ReadLine();
    assert(header.starts_with('$'));
    const auto length = static_cast<std::size_t>(std::stoull(header.substr(1U)));
    StreamHash hash;
    client.ReadExactTo(length, hash);
    assert(client.ReadLine() == "\r\n");
    return {length, hash.value};
}

// At the largest chunk geometry a server whose area response bound admits a
// whole 64 MiB chunk returns it through GET AREA, plain and paged, written
// from the reply continuation; the client streams it without holding it.
void TestAreaReturnsLargestChunkWithinBound() {
    struct WriteHook final : chunkdb::FeedDeliveryTestHook {
        std::atomic<std::size_t> largest{0U}, writes{0U};
        void Run(Point point, std::size_t bytes) override {
            if (point != Point::kBeforeReplyBufferWrite) return;
            largest.store(std::max(largest.load(), bytes));
            writes.fetch_add(1U);
        }
    } hook;
    auto store_cfg = BaseStoreConfig();
    store_cfg.geometry = {
        .large_chunk_width_chunks = 1,
        .large_chunk_height_chunks = 1,
        .chunk_width_blocks = 1024,
        .chunk_height_blocks = 1024,
        .block_bits = 512,
    };
    const auto bound = 2U * chunkdb::QueryLimits{}.max_area_response_bytes;
    store_cfg.query_limits.max_area_response_bytes = bound;
    auto server_cfg = BaseServerConfig();
    server_cfg.client_io_timeout_ms = 60000;
    ServerHarness harness("area-largest-chunk", store_cfg, chunkdb::EngineConfig{.require_auth = false}, server_cfg);
    assert(harness.geometry().ChunkPayloadBytes() == 64U * 1024U * 1024U);
    {
        auto lease = harness.catalog->Find("default")->Acquire();
        std::string bits(512, '0');
        for (std::size_t i = 0U; i < bits.size(); i += 7U) bits[i] = '1';
        lease->store().SetBlockBits(5, 9, bits);
        lease->store().SetBlockBits(1023, 1023, std::string(512, '1'));
    }
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(120));
    client.SendLine("HELLO 3");
    const auto hello = ReadHelloReply(client);
    assert(hello.at("max_response_bytes") == std::to_string(bound));
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);

    client.SendLine("GET CHUNK 0 0 FROM default");
    const auto chunk = StreamBulk(client);
    assert(chunk.first > 64U * 1024U * 1024U && chunk.first < bound);
    client.SendLine("GET AREA 0 0 TO 1 0 FROM default");
    assert(client.ReadLine() == "*1\r\n");
    assert(client.ReadLine() == "*3\r\n" && client.ReadLine() == ":0\r\n" && client.ReadLine() == ":0\r\n");
    assert(StreamBulk(client) == chunk);
    client.SendLine("GET AREA 0 0 TO 1 0 FROM default LIMIT 2");
    assert(client.ReadLine() == "%3\r\n" && client.ReadLine() == "$6\r\n" && client.ReadLine() == "chunks\r\n");
    assert(client.ReadLine() == "*1\r\n");
    assert(client.ReadLine() == "*3\r\n" && client.ReadLine() == ":0\r\n" && client.ReadLine() == ":0\r\n");
    assert(StreamBulk(client) == chunk);
    assert(client.ReadLine() == "$4\r\n" && client.ReadLine() == "more\r\n" && client.ReadLine() == "#f\r\n");
    assert(client.ReadLine() == "$5\r\n" && client.ReadLine() == "after\r\n" && client.ReadLine() == "_\r\n");
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");
    assert(hook.largest.load() <= 65536U && hook.writes.load() >= 3U * (64U * 1024U * 1024U / 65536U));
}

void TestIdlePeerCloseDoesNotLogTerminationWarning() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("idle-peer-close-no-log", store_cfg, engine_cfg, server_cfg);
    {
        RawClient client("127.0.0.1", harness.port);
        client.Hello();
        client.SendLine("PING");
        assert(client.ReadLine() == "+PONG\r\n");
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    assert(!logs.Contains("connection terminated"));
}

void TestPendingStatementQueueKeepsHelloAvailable() {
    IdleQueuePressureHook hook;
    auto config = BaseServerConfig(); config.worker_threads = 1U; config.max_pending_clients = 1U;
    ServerHarness harness("pending-queue-hello", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { IdleQueuePressureHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient partial("127.0.0.1", harness.port); partial.SendBytes("HELLO 3");
    RawClient worker("127.0.0.1", harness.port); worker.Hello();
    RawClient queued("127.0.0.1", harness.port); queued.Hello();
    RawClient waiting("127.0.0.1", harness.port); waiting.Hello();
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    worker.SendLine("PING"); hook.WaitWorker();
    queued.SendLine("PING"); waiting.SendLine("PING"); hook.WaitBackpressure();
    RawClient newcomer("127.0.0.1", harness.port); newcomer.SetReadDeadline(std::chrono::seconds(10)); newcomer.Hello();
    partial.SendBytes("\r\n");
    assert(ReadHelloReply(partial).at("protocol") == "3");
    hook.Release();
    for (auto* client : {&worker, &queued, &waiting}) assert(client->ReadLine() == "+PONG\r\n");
    newcomer.SendLine("PING"); assert(newcomer.ReadLine() == "+PONG\r\n");
}

void TestReadinessLogLineExists() {
    ScopedLogCapture logs(chunkdb::LogLevel::kInfo);
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();

    ServerHarness harness("log-readiness", store_cfg, engine_cfg, server_cfg);
    assert(logs.WaitContains(" INFO server pid=", std::chrono::seconds(2)));
    assert(logs.WaitContains("Z INFO server pid=", std::chrono::seconds(2)));
    assert(logs.WaitContains("ready to accept connections", std::chrono::seconds(2)));
    assert(logs.WaitContains("protocol=tcp", std::chrono::seconds(2)));
}

void TestWarnLineOnBadRequest() {
    ScopedLogCapture logs(chunkdb::LogLevel::kInfo);
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.max_line_bytes = 32;

    ServerHarness harness("log-warn", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);

    client.SendLine("PING " + std::string(80, 'A'));
    const std::string response = client.ReadLine();
    assert(response.rfind("-ERR PROTOCOL", 0) == 0);
    assert(client.WaitForClose(std::chrono::seconds(2)));
    assert(logs.Contains(" WARN server pid="));
    assert(logs.Contains("bad request disconnect"));
}

void TestErrorLineOnListenFailure() {
    ScopedLogCapture logs(chunkdb::LogLevel::kInfo);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    const OccupiedPort occupied;
    server_cfg.host = "127.0.0.1";
    server_cfg.port = occupied.port();
    const std::filesystem::path data_dir = TempDataDir("log-error-listen");
    store_cfg.data_dir = data_dir;

    auto catalog = std::make_shared<chunkdb::TableCatalog>(
        chunkdb::CatalogConfigFromStoreConfig(store_cfg));
    auto engine = std::make_shared<chunkdb::CommandEngine>(engine_cfg, catalog);
    auto server = std::make_unique<chunkdb::ChunkServer>(server_cfg, engine);

    bool failed = false;
    try {
        server->Run();
    } catch (const std::exception& error) {
        const std::string message = error.what();
        assert(message.find("port is already in use") != std::string::npos);
        assert(message.find(std::to_string(occupied.port())) != std::string::npos);
        assert(message.find("choose another --port") != std::string::npos);
        failed = true;
    }

    server.reset();
    engine.reset();
    catalog.reset();
    RemoveAllWithRetry(data_dir);

    assert(failed);
    assert(logs.Contains(" ERROR server pid="));
    assert(logs.Contains("server run loop failed"));
}

#ifdef CHUNKDB_WITH_OPENSSL
void TestTlsConfigurationErrors() {
    const auto dir = TempDataDir("tls-configuration-errors");
    const auto credentials = WriteTlsTestCredentials(dir);
    auto store = BaseStoreConfig();
    store.data_dir = dir / "data";
    auto catalog = std::make_shared<chunkdb::TableCatalog>(chunkdb::CatalogConfigFromStoreConfig(store));
    auto engine = std::make_shared<chunkdb::CommandEngine>(chunkdb::EngineConfig{.require_auth = false}, catalog);
    auto config = BaseServerConfig();
    config.tls_enabled = true;
    auto expect = [&](const std::string& hint, const std::string& path) {
        bool failed = false;
        try {
            chunkdb::ChunkServer server(config, engine);
        } catch (const std::exception& error) {
            const std::string message = error.what();
            assert(message.find(hint) != std::string::npos);
            assert(path.empty() || message.find(path) != std::string::npos);
            failed = true;
        }
        assert(failed);
    };
    expect("set --tls-cert and --tls-key", "");
    config.tls_cert_path = (dir / "missing-cert.pem").string();
    config.tls_key_path = credentials.key_path.string();
    expect("set --tls-cert to a readable PEM", config.tls_cert_path);
    config.tls_cert_path = credentials.cert_path.string();
    config.tls_key_path = (dir / "missing-key.pem").string();
    expect("set --tls-key to a readable PEM", config.tls_key_path);
    config.tls_key_path = credentials.key_path.string();
    config.tls_cert_path = (dir / "invalid-cert.pem").string();
    WriteTextFile(config.tls_cert_path, "invalid PEM");
    expect("set --tls-cert to a readable PEM", config.tls_cert_path);
    engine.reset();
    catalog.reset();
    RemoveAllWithRetry(dir);
}
#endif

void TestServerHarnessStartupFailure() {
    const OccupiedPort occupied;
    auto config = BaseServerConfig();
    config.port = occupied.port();
    bool failed = false;
    try {
        ServerHarness harness("harness-startup-failure", BaseStoreConfig(),
            chunkdb::EngineConfig{.require_auth = false}, config);
    } catch (const std::runtime_error& error) {
        const std::string_view message(error.what());
        failed = message.find("port is already in use") != std::string_view::npos &&
            message.find(std::to_string(occupied.port())) != std::string_view::npos;
    }
    assert(failed && "a failed startup must report its server error from the constructor");
    // The harness waits for its own listener and never probes the occupied one.
    assert(!occupied.HasPendingConnection());
    RethrowBackgroundServerError();
    // Restart reports the listen failure instead of probing another listener.
    {
        ServerHarness harness("harness-restart-taken-port", BaseStoreConfig(),
            chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
        const OccupiedPort taken;
        harness.server->Stop();
        harness.JoinStopped();
        harness.saved_server_config.port = taken.port();
        const auto restarted = Clock::now();
        std::string reported;
        try {
            harness.Restart();
        } catch (const std::runtime_error& error) {
            reported = error.what();
        }
        assert(reported.find("port is already in use") != std::string::npos &&
            reported.find(std::to_string(taken.port())) != std::string::npos);
        // Reported by Run, not after the 3 s listener wait.
        assert(Clock::now() - restarted < std::chrono::seconds(3));
        assert(!taken.HasPendingConnection());
        harness.JoinFailed(reported);
    }
    RethrowBackgroundServerError();
    // A caught startup failure must not poison the next server lifetime.
    TestPing();
}

#if defined(__APPLE__) || defined(__linux__)
// A host asleep for longer than the limit has not stalled the test. On macOS
// steady_clock counts sleep, and a full run on a laptop that slept failed
// feed_watch at this watchdog in a phase that takes milliseconds.
void TestPhaseWatchdogExcludesSuspension() {
    chunkdb::test::FeedPhaseWatchdog watchdog("PhaseWatchdogSuspension", std::chrono::milliseconds(300));
    chunkdb::test::FeedPhaseWatchdog::Phase("control: host suspended past the limit");
    chunkdb::test::FeedPhaseWatchdog::SimulateSuspension(std::chrono::hours(1));
    // Elapsed time is the subject here: three limits pass while "asleep".
    std::this_thread::sleep_for(std::chrono::milliseconds(900));
}
#endif

#ifndef _WIN32
// CI twice stalled the 64 MiB GET of TestChunkPutIfLargestGeometry for 60 s.
// The phase watchdog, started before the request, ended the run just before
// the server's write deadline would report the bytes it wrote, and the client
// reported nothing. A large read now publishes its progress, so a pause, not
// the transfer, is timed, and describes its first pause with both sockets.
void TestLargeReadReportsProgressAndStall() {
    const OccupiedPort listener;
    constexpr std::size_t kPiece = 8U * 1024U * 1024U;
    constexpr std::size_t kDeclared = 5U * kPiece;
    const std::string piece(kPiece, 'x');
    std::jthread peer([&] {
        const SocketHandle accepted = accept(listener.listening_socket(), nullptr, nullptr);
        if (accepted == kInvalidSocket) return;
        const auto send_all = [&](const std::string& bytes) {
            for (std::size_t sent = 0; sent < bytes.size();) {
                const ssize_t written = send(accepted, bytes.data() + sent, bytes.size() - sent, 0);
                if (written <= 0) return;
                sent += static_cast<std::size_t>(written);
            }
        };
        send_all("$" + std::to_string(kDeclared) + "\r\n");
        send_all(piece);
        // Each pause exceeds the client's stall report threshold; together
        // they exceed the watchdog limit, each alone does not.
        for (int i = 0; i < 3; ++i) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
            send_all(piece);
        }
        std::this_thread::sleep_for(std::chrono::seconds(1));
        CloseSocket(accepted);
    });
    RawClient client("127.0.0.1", listener.port());
    client.ReportStallsAfter(std::chrono::milliseconds(300));
    std::string error;
    {
        chunkdb::test::FeedPhaseWatchdog watchdog("LargeReadProgress", std::chrono::milliseconds(2500));
        try {
            (void)client.ReadBulkText();
        } catch (const std::runtime_error& failure) {
            error = failure.what();
        }
    }
    peer.join();
    assert(error.find("socket closed while reading exact payload") != std::string::npos);
    assert(error.find(" received=" + std::to_string(4U * kPiece) + " ") != std::string::npos);
    const std::string& report = client.LastStallReport();
    assert(report.find(" received=" + std::to_string(kPiece) + " ") != std::string::npos);
#if defined(__linux__)
    assert(report.find("server_socket={inq=") != std::string::npos);
#endif
}

// The peer reads one window after the first stall report, then pauses again
// until the same upload reports the second stall.
void TestClientSendOutlastsAPausedReader() {
    const OccupiedPort listener;
    const int receive_bytes = 128 * 1024;
    assert(setsockopt(listener.listening_socket(), SOL_SOCKET, SO_RCVBUF, &receive_bytes, sizeof(receive_bytes)) == 0);
    const std::string request(64U * 1024U * 1024U, 'x');
    constexpr std::size_t first_window = 1024U * 1024U;
    std::size_t received = 0;
    std::mutex mutex;
    std::condition_variable stalled;
    std::size_t reports = 0U;
    std::promise<SocketHandle> accepted_socket;
    auto peer_ready = accepted_socket.get_future();
    std::jthread peer([&] {
        const SocketHandle accepted = accept(listener.listening_socket(), nullptr, nullptr);
        accepted_socket.set_value(accepted);
        if (accepted == kInvalidSocket) return;
        const auto wait_for_report = [&](std::size_t count) {
            std::unique_lock lock(mutex);
            return stalled.wait_for(lock, std::chrono::seconds(10), [&] { return reports >= count; });
        };
        std::vector<char> buffer(65536);
        const auto drain_to = [&](std::size_t target) {
            while (received < target) {
                const ssize_t read = recv(accepted, buffer.data(), std::min(buffer.size(), target - received), 0);
                if (read <= 0) return false;
                received += static_cast<std::size_t>(read);
            }
            return true;
        };
        if (wait_for_report(1U) && drain_to(first_window) && wait_for_report(2U))
            (void)drain_to(request.size());
        CloseSocket(accepted);
    });
    RawClient client("127.0.0.1", listener.port());
    assert(peer_ready.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    const auto accepted = peer_ready.get();
    if (accepted == kInvalidSocket) throw std::runtime_error("paused reader could not accept its connection");
    client.SetSendBuffer(64 * 1024);
#if defined(__linux__)
    client.SetStallPeer(accepted);
#endif
    client.ReportStallsAfter(std::chrono::milliseconds(300));
    std::string first_report;
    client.SetStallDetail([&] {
        std::size_t report;
        {
            std::lock_guard lock(mutex);
            report = ++reports;
        }
        if (report == 2U) {
            first_report = client.LastStallReport();
            // The fixture deliberately pauses twice. Leave later scheduling gaps to the watchdog.
            client.ReportStallsAfter(std::chrono::seconds(60));
        }
        stalled.notify_one();
        return "paused_reader_report=" + std::to_string(report);
    });
    client.SendBytes(request);
    peer.join();
    assert(received == request.size());
    assert(reports == 2U);
    const auto& report = client.LastStallReport();
    const auto sent_bytes = [](std::string_view detail) {
        const auto start = detail.find(" sent=");
        assert(start != std::string_view::npos);
        return std::stoull(std::string(detail.substr(start + 6U)));
    };
    assert(sent_bytes(report) > sent_bytes(first_report));
    assert(report.starts_with("bulk send stalled "));
    assert(report.find(" of " + std::to_string(request.size()) + " bytes") != std::string::npos);
    assert(report.find(" longest_send_gap_ms=") != std::string::npos);
#if defined(__linux__)
    const std::string peer_state = "server_socket_fd=" + std::to_string(accepted) + " server_socket={inq=";
    assert(first_report.find(peer_state) != std::string::npos);
    assert(report.find(peer_state) != std::string::npos);
#endif
}
#endif

void TestLogLevelFilteringWarn() {
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.max_line_bytes = 32;

    ServerHarness harness("log-filter", store_cfg, engine_cfg, server_cfg);
    RawClient client("127.0.0.1", harness.port);

    client.SendLine("PING " + std::string(80, 'A'));
    const std::string response = client.ReadLine();
    assert(response.rfind("-ERR PROTOCOL", 0) == 0);
    assert(client.WaitForClose(std::chrono::seconds(2)));

    assert(!logs.Contains("ready to accept connections"));
    assert(logs.Contains(" WARN server pid="));
}

void TestLogLevelFilteringError() {
    ScopedLogCapture logs(chunkdb::LogLevel::kError);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    const OccupiedPort occupied;
    server_cfg.host = "127.0.0.1";
    server_cfg.port = occupied.port();
    const std::filesystem::path data_dir = TempDataDir("log-filter-error");
    store_cfg.data_dir = data_dir;

    auto catalog = std::make_shared<chunkdb::TableCatalog>(
        chunkdb::CatalogConfigFromStoreConfig(store_cfg));
    auto engine = std::make_shared<chunkdb::CommandEngine>(engine_cfg, catalog);
    auto server = std::make_unique<chunkdb::ChunkServer>(server_cfg, engine);

    try {
        server->Run();
    } catch (...) {
    }

    server.reset();
    engine.reset();
    catalog.reset();
    RemoveAllWithRetry(data_dir);

    assert(logs.Contains(" ERROR server pid="));
    assert(!logs.Contains(" WARN "));
    assert(!logs.Contains(" INFO "));
}

void TestStartupLogOrder() {
    ScopedLogCapture logs(chunkdb::LogLevel::kInfo);

    auto store_cfg = BaseStoreConfig();
    auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    const std::filesystem::path data_dir = TempDataDir("log-order");
    store_cfg.data_dir = data_dir;

    chunkdb::LogServerStartupContext(
        "test-version",
        "test-build",
        server_cfg,
        store_cfg);

    ServerHarness harness("log-order", store_cfg, engine_cfg, server_cfg);

    const auto i_starting = logs.WaitIndexOf(" server starting ", std::chrono::seconds(2));
    const auto i_config = logs.WaitIndexOf(" effective config ", std::chrono::seconds(2));
    const auto i_recovery = logs.WaitIndexOf(" startup recovery summary ", std::chrono::seconds(2));
    const auto i_store = logs.WaitIndexOf(" store initialized ", std::chrono::seconds(2));
    const auto i_ready = logs.WaitIndexOf(" ready to accept connections ", std::chrono::seconds(2));

    assert(i_starting != std::string::npos);
    assert(i_config != std::string::npos);
    assert(i_recovery != std::string::npos);
    assert(i_store != std::string::npos);
    assert(i_ready != std::string::npos);

    assert(i_starting < i_config);
    assert(i_config < i_recovery);
    assert(i_recovery < i_store);
    assert(i_store < i_ready);

    assert(logs.Contains("wal_group_commit_updates=1"));
    assert(logs.Contains("max_loaded_chunks=128"));
    assert(logs.Contains("client_io_timeout_ms=30000"));
    assert(logs.Contains("idle_connection_timeout_ms=60000"));
    assert(logs.Contains("max_pending_clients=1024"));
}

}  // namespace

// Tables over the wire: each statement works on the table it names, the
// table's geometry governs its statements (including SET CHUNK frame
// bounds), and a drop reaches every connection that uses the table.
void TestTablesOverProtocol() {
    const auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = false,
        .max_auth_failures = 5,
    };
    auto server_cfg = BaseServerConfig();
    server_cfg.worker_threads = 4;  // two long-lived connections plus short ones
    ServerHarness harness("tables", BaseStoreConfig(), engine_cfg, server_cfg);
    RawClient a("127.0.0.1", harness.port);
    RawClient b("127.0.0.1", harness.port);
    const auto read_tables = [](RawClient& client) {
        client.SendLine("SHOW TABLES");
        const auto header = client.ReadLine();
        assert(header.rfind("*", 0) == 0);
        std::vector<std::string> names;
        for (int i = 0; i < std::stoi(header.substr(1)); ++i) {
            names.push_back(client.ReadBulkText());
        }
        return names;
    };
    const auto describe = [](RawClient& client, const std::string& table) {
        client.SendLine("DESCRIBE " + table);
        const std::string reply = client.ReadReply();
        assert(reply.rfind("%10\r\n$5\r\ntable\r\n$" + std::to_string(table.size()) + "\r\n" + table + "\r\n", 0) == 0);
        return reply;
    };
    const auto contains = [](const std::string& reply, const std::string& part) {
        return reply.find(part) != std::string::npos;
    };

    // The harness creates `default`: one column of 4 bits.
    a.Hello();
    b.Hello();
    assert(read_tables(a) == (std::vector<std::string>{"default"}));
    assert(contains(describe(a, "default"), "$4\r\nname\r\n$4\r\nbits\r\n$4\r\ntype\r\n$7\r\nbits(4)\r\n"));

    a.SendLine("CREATE TABLE terrain (bits bits(9)) CHUNK 8 x 2 WITH durability_mode = 'fsync-wal'");
    assert(a.ReadLine() == "+OK\r\n");
    a.SendLine("CREATE TABLE terrain (bits bits(9)) CHUNK 8 x 2");
    assert(a.ReadLine().rfind("-ERR TABLE_EXISTS", 0) == 0);
    a.SendLine("CREATE TABLE Terrain (bits bits(9)) CHUNK 8 x 2");
    assert(a.ReadLine() == "-ERR SYNTAX reason=syntax column 14: names are lowercase: 'Terrain'\r\n");
    assert(read_tables(b) == (std::vector<std::string>{"default", "terrain"}));

    // An unknown name is an error of the statement.
    a.SendLine("GET BLOCK 0 0 FROM nope");
    assert(a.ReadLine().rfind("-ERR NO_TABLE", 0) == 0);

    // DESCRIBE gives the geometry and options.
    const std::string terrain = describe(a, "terrain");
    assert(contains(terrain, "$4\r\ntype\r\n$7\r\nbits(9)\r\n"));
    assert(contains(terrain, "$5\r\nchunk\r\n*2\r\n:8\r\n:2\r\n"));
    assert(contains(terrain, "$15\r\ndurability_mode\r\n$9\r\nfsync-wal\r\n"));

    // Same coordinates, independent tables.
    a.SendLine("SET BLOCK 1 1 IN terrain bits = b'101010101'");
    (void)ReadVersion(a);
    b.SendLine("SET BLOCK 1 1 IN default bits = b'1010'");
    (void)ReadVersion(b);
    a.SendLine("GET BLOCK 1 1 FROM terrain");
    assert(a.ReadReply() == BitsReply(std::string("\x55\x01", 2)));
    b.SendLine("GET BLOCK 1 1 FROM default");
    assert(b.ReadReply() == BitsReply("\x05"));

    // SET CHUNK is framed by the named table's geometry: a terrain chunk is
    // 8x2 blocks of 9 bits, 18 bytes, after the version and 2 presence bytes.
    std::string payload;
    for (int i = 0; i < 18; ++i) {
        payload.push_back(static_cast<char>(0x30 + i));
    }
    const std::string form = ChunkFormOf(std::string(2, '\xFF'), payload);
    a.SendBytes("SET CHUNK 5 5 IN terrain $1\r\n" + Frame(form));
    assert(ReadVersion(a) > 0U);
    a.SendLine("GET CHUNK 5 5 FROM terrain");
    const std::string chunk = a.ReadBulkText();
    assert(ParseChunkForm(chunk, 2, 18).payload == payload);
    {
        // Another connection reads the same chunk by name.
        RawClient on_terrain("127.0.0.1", harness.port);
        on_terrain.Hello();
        on_terrain.SendLine("GET CHUNK 5 5 FROM terrain");
        assert(on_terrain.ReadBulkText() == chunk);
        // HELLO has no TABLE option; the connection stays open and not
        // greeted.
        RawClient unknown("127.0.0.1", harness.port);
        unknown.SendLine("HELLO 3 TABLE terrain");
        assert(unknown.ReadLine().starts_with("-ERR SYNTAX reason=syntax column"));
        unknown.Hello();
    }
    {
        // A frame of a length that a terrain chunk takes is read; the same
        // length is more than a default chunk holds and is refused unread.
        const std::size_t default_limit =
            ChunkFormLimit(harness, "default");
        const std::size_t terrain_limit =
            ChunkFormLimit(harness, "terrain");
        assert(default_limit < terrain_limit);
        const std::string long_form = form + std::string(default_limit + 1U - form.size(), '\0');
        a.SendBytes("SET CHUNK 6 6 IN terrain $1\r\n" + Frame(long_form));
        assert(a.ReadLine().rfind("-ERR INVALID_ARGUMENT", 0) == 0);
        RawClient on_default("127.0.0.1", harness.port);
        on_default.Hello();
        on_default.SendLine("SET CHUNK 5 5 IN default $1");
        on_default.SendBytes("$" + std::to_string(long_form.size()) + "\r\n");
        assert(
            on_default.ReadLine() ==
            "-ERR PROTOCOL reason=parameter_frame_limit $1 is longer than its column holds (" + std::to_string(default_limit) + " bytes)\r\n");
        assert(on_default.WaitForClose(std::chrono::seconds(5)));
    }

    // Options change while another connection uses the table.
    b.SendLine("ALTER TABLE terrain SET checkpoint_updates = 3");
    assert(b.ReadLine() == "+OK\r\n");
    b.SendLine("ALTER TABLE terrain SET checkpoint_compression = 'zrle'");
    assert(b.ReadLine() == "+OK\r\n");
    b.SendLine("ALTER TABLE terrain SET block_bits = 5");
    assert(b.ReadLine().rfind("-ERR INVALID_ARGUMENT reason=invalid_argument block_bits is part of the geometry", 0) == 0);
    const std::string altered = describe(b, "terrain");
    assert(contains(altered, "$18\r\ncheckpoint_updates\r\n:3\r\n"));
    assert(contains(altered, "$22\r\ncheckpoint_compression\r\n$4\r\nzrle\r\n"));
    a.SendLine("GET BLOCK 1 1 FROM terrain");
    assert(a.ReadReply() == BitsReply(std::string("\x55\x01", 2)));

    // A drop reaches a connection that used the table, and a table of the
    // same name created again is a new table.
    b.SendLine("DROP TABLE terrain");
    assert(b.ReadLine() == "+OK\r\n");
    a.SendLine("GET BLOCK 1 1 FROM terrain");
    assert(a.ReadLine().rfind("-ERR NO_TABLE", 0) == 0);
    b.SendLine("CREATE TABLE terrain (bits bits(3)) CHUNK 4 x 4");
    assert(b.ReadLine() == "+OK\r\n");
    assert(contains(describe(a, "terrain"), "$4\r\ntype\r\n$7\r\nbits(3)\r\n"));
    a.SendLine("GET BLOCK 1 1 FROM terrain");
    assert(a.ReadLine() == "_\r\n");
    // SET CHUNK takes the new geometry: 4x4 blocks of 3 bits, 6 bytes.
    const std::string small = ChunkFormOf(std::string(2, '\xFF'), "\x01\x02\x03\x04\x05\x06");
    a.SendBytes("SET CHUNK 5 5 IN terrain $1\r\n" + Frame(small));
    (void)ReadVersion(a);
    a.SendLine("GET CHUNK 5 5 FROM terrain");
    assert(a.ReadBulkText().substr(32) == small.substr(32));

    // FLUSH WAL covers every table.
    a.SendLine("FLUSH WAL");
    assert(a.ReadLine() == "+OK\r\n");

    b.SendLine("DROP TABLE default");
    assert(b.ReadLine() == "+OK\r\n");
    {
        // HELLO needs no table; a statement on the dropped table is refused,
        // and a SET CHUNK drains its bounded opaque frame before replying.
        RawClient fresh("127.0.0.1", harness.port);
        fresh.Hello();
        fresh.SendLine("GET BLOCK 0 0 FROM default");
        assert(fresh.ReadLine().rfind("-ERR NO_TABLE", 0) == 0);
        fresh.SendBytes("SET CHUNK 0 0 IN default $1\r\n" + Frame("discarded") + "PING\r\n");
        assert(fresh.ReadLine().rfind("-ERR NO_TABLE", 0) == 0);
        assert(fresh.ReadLine() == "+PONG\r\n");
    }
    assert(read_tables(b) == (std::vector<std::string>{"terrain"}));
}

// Table statements need an authenticated HELLO like every other statement;
// a table statement before HELLO is a protocol error that closes the
// connection.
void TestTableCommandsRequireAuth() {
    const auto engine_cfg = chunkdb::EngineConfig{
        .require_auth = true,
        .max_auth_failures = 5,
    };
    ServerHarness harness("tables-auth", BaseStoreConfig(), engine_cfg, BaseServerConfig());
    for (const char* command :
         {"SHOW TABLES", "DESCRIBE default", "CREATE TABLE x (bits bits(4)) CHUNK 4 x 4",
          "ALTER TABLE default SET checkpoint_updates = 3", "DROP TABLE default"}) {
        RawClient early("127.0.0.1", harness.port);
        early.SendLine(command);
        assert(early.ReadLine() == "-ERR PROTOCOL reason=hello_required expected HELLO 3\r\n");
        assert(early.WaitForClose(std::chrono::seconds(5)));
    }
    RawClient client("127.0.0.1", harness.port);
    client.SendLine("HELLO 3");
    assert(client.ReadLine().rfind("-ERR AUTH_REQUIRED", 0) == 0);
    client.SendLine("SHOW TABLES");
    assert(client.ReadLine() == "-ERR PROTOCOL reason=hello_required expected HELLO 3\r\n");
    assert(client.WaitForClose(std::chrono::seconds(5)));
    RawClient authed("127.0.0.1", harness.port);
    authed.Login();
    authed.SendLine("SHOW TABLES");
    assert(authed.ReadLine() == "*1\r\n");
}

struct FeedReply {
    char type = 0;
    std::string value;
    std::vector<FeedReply> items;
    friend bool operator==(const FeedReply&, const FeedReply&) = default;
};
template <typename Client> FeedReply ReadFeedReply(Client& client) {
    const auto line = client.ReadLine();
    assert(line.size() >= 3U);
    FeedReply reply{line[0], line.substr(1, line.size() - 3U), {}};
    if (reply.type == '$') { client.Unread(line); reply.value = client.ReadBulkText(); }
    else if (reply.type == '*' || reply.type == '%' || reply.type == '>') {
        const auto count = std::stoull(reply.value) * (reply.type == '%' ? 2U : 1U);
        for (std::size_t i = 0; i < count; ++i) reply.items.push_back(ReadFeedReply(client));
    }
    return reply;
}
const FeedReply& FeedMap(const FeedReply& reply, std::string_view key) {
    for (std::size_t i = 0; i < reply.items.size(); i += 2U)
        if (reply.items[i].value == key) return reply.items[i + 1U];
    throw std::logic_error("missing feed test map key");
}
std::string FeedStart(const FeedReply& reply) {
    assert(reply.type == '%');
    const auto& epoch = FeedMap(reply, "epoch");
    const auto& revision = FeedMap(reply, "revision");
    assert(epoch.type == '$' && epoch.value.size() == 32U);
    assert(revision.type == ':' || revision.type == '(');
    return epoch.value + " " + revision.value;
}
chunkdb::ServerConfig AuthenticatedFeedServerConfig() {
    auto config = BaseServerConfig();
    // Software SCRAM derivation in Debug/sanitizer builds can exceed 5 seconds.
    // Functional feed tests still authenticate, with a bounded handshake budget.
    config.client_io_timeout_ms = 30000;
    // These cases check mutation envelopes, not periodic idle progress.
    config.feed_progress_ms = 60000;
    return config;
}
template <typename Client> void TestWatchProtocol(bool tls) {
    auto config = AuthenticatedFeedServerConfig();
    config.worker_threads = 2;
    config.tls_enabled = tls;
    config.max_watches = 2;
    ServerHarness harness(tls ? "watch-tls" : "watch-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.txn_max_duration = chunkdb::txn_test::kTxnDuration}, config);
    Client writer("127.0.0.1", harness.port); writer.SetReadDeadline(std::chrono::seconds(15)); writer.Login();
    writer.SendLine("CREATE TABLE t (n u8, label text(100), active bool, weight f32, flags bits(3), blob bytes(10)) CHUNK 4 x 4");
    assert(writer.ReadLine() == "+OK\r\n");
    Client whole("127.0.0.1", harness.port); whole.SetReadDeadline(std::chrono::seconds(15)); whole.Login();
    whole.SendLine("WATCH t");
    const auto start = ReadFeedReply(whole);
    const auto position = FeedStart(start);
    Client area("127.0.0.1", harness.port); area.SetReadDeadline(std::chrono::seconds(15)); area.Login();
    // Other clients' SCRAM setup must not consume this protocol phase's budget.
    writer.SetReadDeadline(std::chrono::seconds(15));
    whole.SetReadDeadline(std::chrono::seconds(15));
    area.SetReadDeadline(std::chrono::seconds(15));
    area.SendLine("WATCH t AREA 0 0 TO 0 0"); assert(!FeedStart(ReadFeedReply(area)).empty());
    // Two watches leave both workers available; this third connection writes.
    writer.SendLine("WATCH default"); assert(writer.ReadLine().rfind("-ERR BUSY", 0) == 0);
    writer.SendLine("SET BLOCK 0 0 IN t n = 7, label = 'hello', active = true, weight = 1.5, flags = b'101', blob = x'00ff'");
    const auto revision = ReadVersion(writer);
    const auto change = ReadFeedReply(whole);
    assert(change.type == '>' && change.items.size() == 10U && change.items[0].value == "change");
    assert(change.items[2].value == std::to_string(revision) && change.items[4].value == kAdminUser);
    assert(change.items[7].type == '_' && change.items[8].type == '_');
    assert(change.items[9].type == '*' && change.items[9].items.empty());
    const auto& block = change.items[6].items.at(0);
    assert(block.items[0].value == "0" && block.items[1].value == "0" && block.items[2].type == '_');
    const auto& row = block.items[3].items;
    assert(row[0].value == "7" && row[1].value == "hello" && row[2].value == "t" && row[3].value == "1.5");
    assert(row[4].value == std::string(1, '\x05') && row[5].value == std::string("\0\xff", 2));
    assert(ReadFeedReply(area) == change);
    const auto expect = [&](const std::string& statement, const std::string& expected) {
        writer.SendLine(statement);
        const auto reply = writer.ReadLine();
        chunkdb::test::RequireReply(reply == expected, reply, expected);
    };
    expect("BEGIN", "+OK\r\n");
    expect("SET BLOCK 0 0 IN t n = 8", "_\r\n");
    expect("SET BLOCK 4 0 IN t n = 9", "_\r\n");
    writer.SendLine("COMMIT"); const auto committed = ReadVersion(writer);
    const auto transaction = ReadFeedReply(whole);
    assert(transaction.items[2].value == std::to_string(committed) && committed > revision);
    assert(transaction.items[6].items.size() == 2U);
    const auto cut = ReadFeedReply(area);
    assert(cut.items[6].items.size() == 1U && cut.items[6].items[0].items[0].value == "0");
    assert(cut.items[6].items[0].items[2].items == row);
    assert(cut.items[6].items[0].items[3].items[0].value == "8");
    area.SendBytes("UNWATCH\r\nPING\r\n");
    assert(area.ReadLine() == "+OK\r\n" && area.ReadLine() == "+PONG\r\n");
    area.SendLine("WATCH t AFTER " + position); assert(ReadFeedReply(area) == start);
    assert(ReadFeedReply(area) == change && ReadFeedReply(area) == transaction);
    writer.SendLine("ALTER TABLE t ADD COLUMN extra u16 DEFAULT 2"); assert(writer.ReadLine() == "+OK\r\n");
    const auto schema = ReadFeedReply(whole);
    assert(schema.type == '>' && schema.items[0].value == "schema" && FeedMap(schema.items[1], "schema_version").value == "2");
    assert(ReadFeedReply(area) == schema);
    writer.SendLine("DESCRIBE t"); assert(FeedMap(ReadFeedReply(writer), "columns") == FeedMap(schema.items[1], "columns"));
    writer.SendLine("DROP TABLE t"); assert(writer.ReadLine() == "+OK\r\n");
    for (auto* watch : {&whole, &area}) {
        assert(watch->ReadLine() == "-ERR NO_TABLE reason=watch_table_dropped watched table was dropped\r\n");
        assert(watch->WaitForClose(std::chrono::seconds(5)));
    }
    // A command other than UNWATCH terminates the stream, after an error.
    writer.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(writer)).empty());
    writer.SendLine("PING"); assert(writer.ReadLine().rfind("-ERR PROTOCOL", 0) == 0);
}
void TestPublishParameterFraming() {
    auto config = BaseServerConfig();
    config.feed_progress_ms = 60000;
    ServerHarness harness("publish-parameters", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    RawClient writer("127.0.0.1", harness.port);
    writer.Hello();
    RawClient watch("127.0.0.1", harness.port);
    watch.Hello();
    watch.SendLine("WATCH default");
    assert(!FeedStart(ReadFeedReply(watch)).empty());

    const auto expect_message = [&](std::uint64_t revision, const std::string& payload) {
        const auto change = ReadFeedReply(watch);
        assert(change.type == '>' && change.items.size() == 11U && change.items[0].value == "change");
        assert(change.items[2].value == std::to_string(revision));
        const auto& messages = change.items.back();
        assert(messages.type == '*' && messages.items.size() == 1U);
        const auto& pair = messages.items.front();
        assert(pair.type == '*' && pair.items.size() == 2U);
        assert(pair.items[0].type == '$' && pair.items[0].value == "audit");
        assert(pair.items[1].type == '$' && pair.items[1].value == payload);
    };

    constexpr std::size_t message_limit = 16384U;
    std::string payload(message_limit, 'm');
    payload.replace(0U, 3U, "\0\r\n", 3U);
    const auto form = ChunkFormOf(std::string(2U, '\xff'), std::string(8U, '\x11'));
    writer.SendBytes("SET CHUNK 0 0 IN default $1 PUBLISH 'audit' $2\r\n" + Frame(form) + Frame(payload) + "PING\r\n");
    const auto first = ReadVersion(writer);
    assert(writer.ReadLine() == "+PONG\r\n");
    expect_message(first, payload);

    // The server refuses the declared length without reading a body.
    RawClient oversized("127.0.0.1", harness.port);
    oversized.Hello();
    oversized.SendBytes("DELETE BLOCK 0 0 FROM default PUBLISH 'audit' $1\r\n$" + std::to_string(message_limit + 1U) + "\r\n");
    assert(oversized.ReadLine().starts_with("-ERR PROTOCOL reason=parameter_frame_limit "));
    assert(oversized.WaitForClose(std::chrono::seconds(5)));
    writer.SendLine("DELETE BLOCK 0 0 FROM default PUBLISH 'audit' '" + std::string(message_limit + 1U, 'm') + "'");
    assert(writer.ReadLine().starts_with("-ERR SYNTAX "));
    writer.SendLine("GET BLOCK 0 0 FROM default");
    assert(writer.ReadReply() == BitsReply("\x01"));

    const std::string deleted("\0\xff", 2U);
    writer.SendBytes("DELETE BLOCK 0 0 FROM default PUBLISH 'audit' $1\r\n" + Frame(deleted));
    const auto last = ReadVersion(writer);
    assert(last > first);
    expect_message(last, deleted);
    writer.SendLine("GET BLOCK 0 0 FROM default");
    assert(writer.ReadLine() == "_\r\n");
}

template <typename Client> void TestWatchDefaultProgress(bool tls) {
    auto config = BaseServerConfig(); config.tls_enabled = tls;
    assert(config.feed_progress_ms == 1000U);
    ServerHarness harness("watch-default-progress", BaseStoreConfig(), chunkdb::EngineConfig{.require_auth = false}, config);
    Client writer("127.0.0.1", harness.port); writer.SetReadDeadline(std::chrono::seconds(10)); writer.Hello();
    writer.SendLine("CREATE TABLE t (n u8) CHUNK 4 x 4"); assert(writer.ReadLine() == "+OK\r\n");
    Client watch("127.0.0.1", harness.port); watch.SetReadDeadline(std::chrono::seconds(10)); watch.Hello();
    watch.SendLine("WATCH t AREA 0 0 TO 0 0");
    const auto start = ReadFeedReply(watch);
    writer.SendLine("SET BLOCK 4 0 IN t n = 1");
    const auto revision = ReadVersion(writer);
    const auto progress = ReadFeedReply(watch);
    assert(progress.type == '>' && progress.items.size() == 3U && progress.items[0].value == "progress");
    assert(progress.items[1].value == FeedMap(start, "epoch").value);
    assert(std::stoull(progress.items[2].value) >= revision);
    const auto idle = ReadFeedReply(watch);
    assert(idle == progress);
    watch.SendBytes("UNWATCH\r\nPING\r\n");
    for (;;) {
        const auto event = ReadFeedReply(watch);
        if (event.type == '>') { assert(event.items[0].value == "progress"); continue; }
        assert(event.type == '+' && event.value == "OK"); break;
    }
    assert(watch.ReadLine() == "+PONG\r\n");
}

// Lines sent in the same packet as WATCH are read by the watch stream: the
// first one other than UNWATCH ends it, and each closed watch frees its count.
template <typename Client> void TestWatchPipelinedLines(bool tls) {
    auto config = BaseServerConfig(); config.tls_enabled = tls;
    config.max_watches = 2U;
    config.feed_progress_ms = 60000U; // No progress frame precedes the refusal.
    ServerHarness harness(tls ? "watch-pipelined-tls" : "watch-pipelined", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    for (int round = 0; round < 3; ++round) {
        Client pipelined("127.0.0.1", harness.port); pipelined.SetReadDeadline(std::chrono::seconds(10)); pipelined.Hello();
        pipelined.SendBytes("PING\r\nPING\r\nWATCH default\r\nPING\r\nPING\r\nWATCH default\r\nUNWATCH\r\n");
        assert(pipelined.ReadLine() == "+PONG\r\n" && pipelined.ReadLine() == "+PONG\r\n");
        assert(!FeedStart(ReadFeedReply(pipelined)).empty());
        assert(pipelined.ReadLine() == "-ERR PROTOCOL reason=watch_protocol only UNWATCH, WATCH AREA and a slot's ACK are accepted while watching\r\n");
        assert(pipelined.WaitForClose(std::chrono::seconds(10)));
    }
    // UNWATCH in the same packet ends the watch, and the next line runs as a statement.
    Client returned("127.0.0.1", harness.port); returned.SetReadDeadline(std::chrono::seconds(10)); returned.Hello();
    // Register the same descriptor again after returning its ownership to IdleIo.
    for (int round = 0; round < 3; ++round) {
        returned.SendBytes("WATCH default\r\nUNWATCH\r\nPING\r\n");
        assert(!FeedStart(ReadFeedReply(returned)).empty());
        assert(returned.ReadLine() == "+OK\r\n" && returned.ReadLine() == "+PONG\r\n");
    }
    // Both watches hold a registration while waiting for input. The second
    // must register the same descriptor after the first returns it.
    for (int round = 0; round < 2; ++round) {
        returned.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(returned)).empty());
        returned.SendLine("WATCH AREA 0 0 TO 0 0"); assert(ReadFeedReply(returned).type == '%');
        returned.SendBytes("UNWATCH\r\nPING\r\n");
        assert(returned.ReadLine() == "+OK\r\n" && returned.ReadLine() == "+PONG\r\n");
    }
    // Every closed or ended watch released its count: both watches are free.
    Client first("127.0.0.1", harness.port); first.SetReadDeadline(std::chrono::seconds(10)); first.Hello();
    first.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(first)).empty());
    Client second("127.0.0.1", harness.port); second.SetReadDeadline(std::chrono::seconds(10)); second.Hello();
    second.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(second)).empty());
}

// WATCH AREA on a watching connection replaces the areas of its watch: pushes
// after its reply keep chunks in the new areas only, a refused replacement
// leaves the watch open with its areas, and a full second WATCH still closes.
template <typename Client> void TestWatchAreaReplace(bool tls) {
    auto config = BaseServerConfig(); config.tls_enabled = tls;
    config.feed_progress_ms = 60000U; // No progress frame between the replies and pushes read here.
    ServerHarness harness(tls ? "watch-area-replace-tls" : "watch-area-replace", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    Client writer("127.0.0.1", harness.port); writer.SetReadDeadline(std::chrono::seconds(10)); writer.Hello();
    Client watch("127.0.0.1", harness.port); watch.SetReadDeadline(std::chrono::seconds(10)); watch.Hello();
    const auto set = [&](int x, int y) {
        writer.SendLine("SET BLOCK " + std::to_string(x) + " " + std::to_string(y) + " IN default bits = b'0100'");
        return ReadVersion(writer);
    };
    const auto changed = [&](std::uint64_t revision, const char* x) {
        const auto change = ReadFeedReply(watch);
        assert(change.type == '>' && change.items[0].value == "change" && change.items[2].value == std::to_string(revision));
        assert(change.items[6].items.size() == 1U && change.items[6].items[0].items[0].value == x);
    };
    watch.SendLine("WATCH default AREA 0 0 TO 0 0");
    const auto start = FeedStart(ReadFeedReply(watch));
    const auto low = set(0, 0);
    changed(low, "0");
    // Chunk 2 2 holds block 8 8.
    watch.SendLine("WATCH AREA 2 2 TO 2 2, AREA 5 5 TO 6 6");
    const auto replaced = FeedStart(ReadFeedReply(watch));
    assert(replaced.substr(0U, 32U) == start.substr(0U, 32U) && std::stoull(replaced.substr(33U)) >= low);
    (void)set(1, 1); // Chunk 0 0 is no longer watched.
    changed(set(8, 8), "8");
    watch.SendLine("WATCH AREA 0 0 0 TO 0 0 0");
    assert(watch.ReadLine().rfind("-ERR INVALID_ARGUMENT", 0) == 0);
    (void)set(0, 0);
    changed(set(9, 9), "9");
    // Chunk 5 5 is in the second replacement area and survives the refusal too.
    changed(set(20, 20), "20");
    watch.SendLine("WATCH default");
    assert(watch.ReadLine().rfind("-ERR PROTOCOL", 0) == 0);
    assert(watch.WaitForClose(std::chrono::seconds(10)));
}

void TestWatchPositionsAndRights() {
    auto config = AuthenticatedFeedServerConfig(); config.worker_threads = 2; config.feed_buffer_bytes = 16384;
    config.feed_linger_ms = 0U;
    ServerHarness harness("watch-positions", BaseStoreConfig(), chunkdb::EngineConfig{}, config);
    RawClient writer("127.0.0.1", harness.port); writer.SetReadDeadline(std::chrono::seconds(15)); writer.Login();
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = chunkdb::scram::FormatVerifier(chunkdb::test::PrepareLoginVerifier("pw", salt, chunkdb::scram::kMinIterations));
    writer.SetReadDeadline(std::chrono::seconds(15));
    writer.SendLine("CREATE USER reader VERIFIER '" + verifier + "'"); assert(writer.ReadLine() == "+OK\r\n");
    RawClient reader("127.0.0.1", harness.port); reader.SetReadDeadline(std::chrono::seconds(15)); reader.Login("reader", "pw");
    // Re-arm the same bounded read window after verifier/login CPU setup.
    writer.SetReadDeadline(std::chrono::seconds(15));
    reader.SetReadDeadline(std::chrono::seconds(15));
    reader.SendLine("WATCH default"); const auto hidden = reader.ReadLine();
    reader.SendLine("WATCH missing"); const auto missing = reader.ReadLine();
    assert(hidden.rfind("-ERR NO_TABLE", 0) == 0 && missing.rfind("-ERR NO_TABLE", 0) == 0);
    writer.SendLine("GRANT READ ON default TO reader"); assert(writer.ReadLine() == "+OK\r\n");
    reader.SendLine("WATCH default");
    const auto old = FeedStart(ReadFeedReply(reader));
    for (std::size_t i = 0; i < 100U; ++i) {
        writer.SendLine("SET BLOCK 0 0 IN default bits = b'" + std::string(i % 2U ? "1000" : "0100") + "'");
        (void)ReadVersion(writer);
    }
    reader.SendLine("UNWATCH");
    while (ReadFeedReply(reader).type != '+') {}
    reader.SendLine("WATCH default AFTER " + old); assert(!FeedStart(ReadFeedReply(reader)).empty());
    assert(ReadFeedReply(reader).items[0].value == "resync");
    reader.SendLine("UNWATCH"); assert(reader.ReadLine() == "+OK\r\n");
    // Last watch gone: the new feed has no replay history, even in this process.
    reader.SendLine("WATCH default AFTER " + old); assert(!FeedStart(ReadFeedReply(reader)).empty());
    assert(ReadFeedReply(reader).items[0].value == "resync");
    reader.SendLine("UNWATCH"); assert(reader.ReadLine() == "+OK\r\n");
    reader.SendLine("WATCH default AFTER ffffffffffffffffffffffffffffffff 0"); assert(!FeedStart(ReadFeedReply(reader)).empty());
    assert(ReadFeedReply(reader).items[0].value == "resync");
    writer.SendBytes("SET CHUNK 9223372036854775807 0 IN default $1\r\n" +
        Frame(ChunkFormOf(std::string("\x01\0", 2), std::string("\x01", 1) + std::string(7, '\0'))));
    (void)ReadVersion(writer);
    const auto coordinate = ReadFeedReply(reader).items[6].items[0].items[0];
    assert(coordinate.type == '*' && coordinate.items[0].value == "9223372036854775807" && coordinate.items[1].value == "0");
    harness.Restart();
    RawClient restarted("127.0.0.1", harness.port); restarted.SetReadDeadline(std::chrono::seconds(15)); restarted.Login("reader", "pw");
    restarted.SendLine("WATCH default AFTER " + old); assert(!FeedStart(ReadFeedReply(restarted)).empty());
    assert(ReadFeedReply(restarted).items[0].value == "resync");
    harness.saved_store_config.access_mode = chunkdb::AccessMode::kReadOnly;
    harness.Restart();
    RawClient readonly("127.0.0.1", harness.port); readonly.SetReadDeadline(std::chrono::seconds(15)); readonly.Login();
    readonly.SendLine("WATCH default"); assert(readonly.ReadLine().rfind("-ERR INVALID_ARGUMENT", 0) == 0);
    harness.saved_store_config.access_mode = chunkdb::AccessMode::kReadWrite;
    harness.saved_store_config.allow_multiple_processes = true;
    harness.Restart();
    RawClient multi("127.0.0.1", harness.port); multi.SetReadDeadline(std::chrono::seconds(15)); multi.Login();
    multi.SendLine("WATCH default"); assert(multi.ReadLine().rfind("-ERR INVALID_ARGUMENT", 0) == 0);
}
// The next catalog push, after any progress a statement without a change
// the watch can see sent.
template <typename Client> FeedReply ReadCatalogPush(Client& client) {
    for (;;) {
        auto reply = ReadFeedReply(client);
        if (reply.type != '>' || reply.items.empty() || reply.items[0].value != "progress") return reply;
    }
}
// A watch error, after any progress before it.
template <typename Client> std::string ReadWatchError(Client& client) {
    const auto reply = ReadCatalogPush(client);
    assert(reply.type == '-');
    return reply.value;
}

template <typename Client>
void TestWatchReplication(bool tls) {
    auto config = AuthenticatedFeedServerConfig();
    config.tls_enabled = tls;
    ServerHarness harness(tls ? "watch-replication-tls" : "watch-replication", BaseStoreConfig(), chunkdb::EngineConfig{}, config);
    Client admin("127.0.0.1", harness.port); admin.SetReadDeadline(std::chrono::seconds(15)); admin.Login();
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = chunkdb::scram::FormatVerifier(chunkdb::test::PrepareLoginVerifier("pw", salt, chunkdb::scram::kMinIterations));
    admin.SendLine("CREATE USER mirror VERIFIER '" + verifier + "'"); assert(admin.ReadLine() == "+OK\r\n");
    admin.SendLine("GRANT READ ON default TO mirror"); assert(admin.ReadLine() == "+OK\r\n");
    Client mirror("127.0.0.1", harness.port); mirror.SetReadDeadline(std::chrono::seconds(15)); mirror.Login("mirror", "pw");
    mirror.SendLine("WATCH default REPLICATION");
    assert(mirror.ReadLine().starts_with("-ERR PERMISSION_DENIED reason=permission_denied right=REPLICATION table=* REPLICATION on *"));
    admin.SendLine("REVOKE READ ON default FROM mirror"); assert(admin.ReadLine() == "+OK\r\n");
    admin.SendLine("GRANT REPLICATION ON * TO mirror"); assert(admin.ReadLine() == "+OK\r\n");
    mirror.SendLine("WATCH default REPLICATION"); assert(!FeedStart(ReadFeedReply(mirror)).empty());
    mirror.SendLine("WATCH AREA 1 1 TO 1 1");
    assert(mirror.ReadLine() == "-ERR INVALID_ARGUMENT reason=invalid_argument WATCH REPLICATION has no areas\r\n");
    admin.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
    const auto revision = ReadVersion(admin);
    const auto push = ReadFeedReply(mirror);
    assert(push.type == '>' && push.items.size() == 10U && push.items[0].value == "replication");
    assert(push.items[2].value == std::to_string(revision) && push.items[9].type == '_');
    admin.SendLine("REVOKE REPLICATION ON * FROM mirror"); assert(admin.ReadLine() == "+OK\r\n");
    assert(mirror.ReadLine().starts_with("-ERR PERMISSION_DENIED reason=watch_access_lost right=REPLICATION table=* REPLICATION on *"));
    assert(mirror.WaitForClose(std::chrono::seconds(5)));
}

// The event of a catalog push for `kind` and `name`, or null.
const FeedReply* CatalogEvent(const FeedReply& push, std::string_view kind, std::string_view name) {
    assert(push.type == '>' && push.items.size() == 9U && push.items[0].value == "catalog");
    assert(push.items[3].type == ':' && push.items[5].type == '*' && push.items[6].type == '_');
    for (const auto& event : push.items[5].items)
        if (FeedMap(event, "kind").value == kind && FeedMap(event, "name").value == name) return &event;
    return nullptr;
}
// Who sees users, who keeps the watch, and the watch limit.
void TestWatchCatalogRights() {
    auto config = AuthenticatedFeedServerConfig(); config.worker_threads = 2; config.max_watches = 3;
    ServerHarness harness("watch-catalog-rights", BaseStoreConfig(), chunkdb::EngineConfig{}, config);
    RawClient admin("127.0.0.1", harness.port); admin.SetReadDeadline(std::chrono::seconds(15)); admin.Login();
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = chunkdb::scram::FormatVerifier(chunkdb::test::PrepareLoginVerifier("pw", salt, chunkdb::scram::kMinIterations));
    admin.SetReadDeadline(std::chrono::seconds(15));
    for (const std::string name : {"ops", "um", "gone"}) {
        admin.SendLine("CREATE USER " + name + " VERIFIER '" + verifier + "'"); assert(admin.ReadLine() == "+OK\r\n");
    }
    admin.SendLine("GRANT ADMIN ON * TO ops"); assert(admin.ReadLine() == "+OK\r\n");
    admin.SendLine("GRANT MONITOR ON * TO um"); assert(admin.ReadLine() == "+OK\r\n");
    admin.SendLine("ALTER USER um MANAGES USERS"); assert(admin.ReadLine() == "+OK\r\n");
    admin.SendLine("GRANT MONITOR ON * TO gone"); assert(admin.ReadLine() == "+OK\r\n");
    RawClient ops("127.0.0.1", harness.port); ops.SetReadDeadline(std::chrono::seconds(15)); ops.Login("ops", "pw");
    RawClient um("127.0.0.1", harness.port); um.SetReadDeadline(std::chrono::seconds(15)); um.Login("um", "pw");
    RawClient gone("127.0.0.1", harness.port); gone.SetReadDeadline(std::chrono::seconds(15)); gone.Login("gone", "pw");
    for (auto* client : {&admin, &ops, &um, &gone}) client->SetReadDeadline(std::chrono::seconds(15));

    // ADMIN on * without MANAGES USERS: no user records.
    ops.SendLine("WATCH CATALOG"); (void)ReadFeedReply(ops);
    const auto ops_whole = ReadFeedReply(ops);
    assert(CatalogEvent(ops_whole, "table", "default") != nullptr && CatalogEvent(ops_whole, "user", "ops") == nullptr);
    um.SendLine("WATCH CATALOG"); (void)ReadFeedReply(um);
    assert(CatalogEvent(ReadFeedReply(um), "user", "um") != nullptr);
    gone.SendLine("WATCH CATALOG"); (void)ReadFeedReply(gone);
    (void)ReadFeedReply(gone);
    // Catalog watches count against --max-watches.
    admin.SendLine("WATCH CATALOG"); assert(admin.ReadLine().rfind("-ERR BUSY", 0) == 0);

    // Who ran a statement is shown with MANAGES USERS only.
    admin.SendLine("CREATE TABLE rights_t (n u8) CHUNK 4 x 4"); assert(admin.ReadLine() == "+OK\r\n");
    const auto hidden = ReadCatalogPush(ops);
    assert(CatalogEvent(hidden, "table", "rights_t") != nullptr && hidden.items[4].type == '_');
    const auto shown = ReadCatalogPush(um);
    assert(CatalogEvent(shown, "table", "rights_t") != nullptr && shown.items[4].value == kAdminUser);
    assert(ReadCatalogPush(gone).items[2].value == shown.items[2].value);

    // Losing MANAGES USERS ends a watch that shows users.
    admin.SendLine("ALTER USER um NO MANAGES USERS"); assert(admin.ReadLine() == "+OK\r\n");
    assert(ReadWatchError(um).starts_with("ERR PERMISSION_DENIED reason=watch_access_lost right=MANAGES%20USERS table= "));
    assert(um.WaitForClose(std::chrono::seconds(5)));
    // A dropped user's watch ends.
    admin.SendLine("DROP USER gone"); assert(admin.ReadLine() == "+OK\r\n");
    assert(ReadWatchError(gone).starts_with("ERR AUTH_REQUIRED reason=user_dropped "));
    assert(gone.WaitForClose(std::chrono::seconds(5)));
    // The ADMIN watch saw neither user change and goes on.
    admin.SendLine("DROP TABLE rights_t"); assert(admin.ReadLine() == "+OK\r\n");
    const auto dropped = ReadCatalogPush(ops);
    assert(dropped.items[5].items.size() == 1U && CatalogEvent(dropped, "table", "rights_t") != nullptr);
    ops.SendBytes("UNWATCH\r\nPING\r\n");
    assert(ops.ReadLine() == "+OK\r\n" && ops.ReadLine() == "+PONG\r\n");
}
void TestWatchCatalog() {
    auto config = AuthenticatedFeedServerConfig(); config.worker_threads = 2;
    ServerHarness harness("watch-catalog", BaseStoreConfig(), chunkdb::EngineConfig{}, config);
    RawClient admin("127.0.0.1", harness.port); admin.SetReadDeadline(std::chrono::seconds(15)); admin.Login();
    const std::array<std::uint8_t, 16> salt{};
    const auto verifier = chunkdb::scram::FormatVerifier(chunkdb::test::PrepareLoginVerifier("pw", salt, chunkdb::scram::kMinIterations));
    admin.SetReadDeadline(std::chrono::seconds(15));
    for (const std::string name : {"mon", "reader"}) {
        admin.SendLine("CREATE USER " + name + " VERIFIER '" + verifier + "'"); assert(admin.ReadLine() == "+OK\r\n");
    }
    admin.SendLine("GRANT MONITOR ON * TO mon"); assert(admin.ReadLine() == "+OK\r\n");
    admin.SendLine("GRANT READ ON default TO reader"); assert(admin.ReadLine() == "+OK\r\n");
    RawClient reader("127.0.0.1", harness.port); reader.SetReadDeadline(std::chrono::seconds(15)); reader.Login("reader", "pw");
    RawClient full("127.0.0.1", harness.port); full.SetReadDeadline(std::chrono::seconds(15)); full.Login();
    RawClient mon("127.0.0.1", harness.port); mon.SetReadDeadline(std::chrono::seconds(15)); mon.Login("mon", "pw");
    // Re-arm the read windows after the SCRAM setup of every client.
    for (auto* client : {&admin, &reader, &full, &mon}) client->SetReadDeadline(std::chrono::seconds(15));
    reader.SendLine("WATCH CATALOG");
    assert(reader.ReadLine() == "-ERR PERMISSION_DENIED reason=permission_denied right=MONITOR%20or%20ADMIN table=* "
        "MONITOR or ADMIN on *; ask an administrator to grant this right\r\n");
    reader.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
    assert(reader.ReadLine() == "-ERR PERMISSION_DENIED reason=permission_denied right=WRITE table=default "
        "WRITE on default; ask an administrator to grant this right\r\n");
    reader.SendBytes("APPLY $1\r\n$0\r\n\r\nPING\r\n");
    assert(reader.ReadLine() == "-ERR PERMISSION_DENIED reason=permission_denied right=REPLICATION table= "
        "REPLICATION; ask an administrator to grant this right\r\n");
    assert(reader.ReadLine() == "+PONG\r\n");

    // ADMIN on * with MANAGES USERS: tables, users and slot owners.
    full.SendLine("WATCH CATALOG");
    const auto start = ReadFeedReply(full);
    const auto epoch = FeedStart(start).substr(0, 32U);
    const auto whole = ReadFeedReply(full);
    assert(whole.items[1].value == epoch && whole.items[4].type == '_');
    assert(whole.items.size() == 9U && whole.items[7].type == '#' && whole.items[7].value == "t");
    assert(whole.items[8].type == '$' && whole.items[8].value == "snapshot");
    const auto* table = CatalogEvent(whole, "table", "default");
    assert(table != nullptr && FeedMap(*table, "action").value == "create" && FeedMap(*table, "table").type == '_');
    assert(CatalogEvent(whole, "user", kAdminUser) != nullptr && CatalogEvent(whole, "user", "mon") != nullptr);
    full.SendLine("WATCH AREA 0 0 TO 0 0");
    assert(ReadWatchError(full).starts_with("ERR INVALID_ARGUMENT"));
    // MONITOR without MANAGES USERS: no user records and no slot owners.
    mon.SendLine("WATCH CATALOG");
    assert(FeedStart(ReadFeedReply(mon)).substr(0, 32U) == epoch);
    const auto limited = ReadFeedReply(mon);
    assert(CatalogEvent(limited, "table", "default") != nullptr && CatalogEvent(limited, "user", "mon") == nullptr);

    admin.SendLine("CREATE TABLE cat_t (n u8) CHUNK 4 x 4"); assert(admin.ReadLine() == "+OK\r\n");
    const auto created = ReadCatalogPush(full);
    assert(created.items[1].value == epoch && created.items[4].value == kAdminUser);
    assert(created.items.size() == 9U && created.items[7].type == '#' && created.items[7].value == "f");
    assert(created.items[8].type == '$' && created.items[8].value == "delta");
    const auto created_revision = std::stoull(created.items[2].value);
    table = CatalogEvent(created, "table", "cat_t");
    assert(table != nullptr && FeedMap(*table, "action").value == "create");
    // DESCRIBE's map without the data revision.
    const auto& described = FeedMap(*table, "data");
    assert(described.type == '%' && described.items.size() == 18U && FeedMap(described, "version").value == "1");
    const auto seen = ReadCatalogPush(mon);
    assert(seen.items[2].value == created.items[2].value && CatalogEvent(seen, "table", "cat_t") != nullptr);

    admin.SendLine("ALTER TABLE cat_t ADD COLUMN m u16"); assert(admin.ReadLine() == "+OK\r\n");
    const auto altered = ReadCatalogPush(full);
    table = CatalogEvent(altered, "table", "cat_t");
    assert(table != nullptr && FeedMap(*table, "action").value == "alter");
    assert(FeedMap(FeedMap(*table, "data"), "version").value == "2");
    assert(CatalogEvent(ReadCatalogPush(mon), "table", "cat_t") != nullptr);

    admin.SendLine("CREATE SLOT 'sub' ON cat_t AREA 2 3 TO 4 5, AREA -4 -3 TO -2 -1, AREA -4 -3 TO -2 -1");
    assert(admin.ReadLine() == "+OK\r\n");
    const auto slot_full = ReadCatalogPush(full);
    const auto* slot = CatalogEvent(slot_full, "slot", "sub");
    assert(slot != nullptr && FeedMap(*slot, "action").value == "create" && FeedMap(*slot, "table").value == "cat_t");
    const auto& slot_data = FeedMap(*slot, "data");
    assert(FeedMap(slot_data, "owner").value == kAdminUser);
    const auto& filters = FeedMap(slot_data, "filters");
    const FeedReply expected_areas{'*', "2", {
        {'*', "4", {{':', "-4", {}}, {':', "-3", {}}, {':', "-2", {}}, {':', "-1", {}}}},
        {'*', "4", {{':', "2", {}}, {':', "3", {}}, {':', "4", {}}, {':', "5", {}}}},
    }};
    assert(FeedMap(filters, "area").type == '_' && FeedMap(filters, "areas") == expected_areas);
    const auto slot_push = ReadCatalogPush(mon);
    slot = CatalogEvent(slot_push, "slot", "sub");
    assert(slot != nullptr);
    const auto& monitor_slot = FeedMap(*slot, "data");
    assert(FeedMap(monitor_slot, "owner").type == '_' && FeedMap(monitor_slot, "filters") == filters);

    // WATCH CATALOG reserves the name for new tables.
    admin.SendLine("CREATE TABLE catalog (n u8) CHUNK 4 x 4"); assert(admin.ReadLine().rfind("-ERR INVALID_ARGUMENT", 0) == 0);
    admin.SendLine("ALTER TABLE cat_t RENAME TO catalog"); assert(admin.ReadLine().rfind("-ERR INVALID_ARGUMENT", 0) == 0);

    // A user change reaches only the watch that shows users.
    admin.SendLine("CREATE USER bob VERIFIER '" + verifier + "'"); assert(admin.ReadLine() == "+OK\r\n");
    const auto bob_push = ReadCatalogPush(full);
    const auto* bob = CatalogEvent(bob_push, "user", "bob");
    assert(bob != nullptr && FeedMap(*bob, "action").value == "create" && FeedMap(FeedMap(*bob, "data"), "verifiers").value == "1");
    admin.SendLine("DROP TABLE cat_t"); assert(admin.ReadLine() == "+OK\r\n");
    const auto dropped = ReadCatalogPush(full);
    table = CatalogEvent(dropped, "table", "cat_t");
    slot = CatalogEvent(dropped, "slot", "sub");
    assert(table != nullptr && FeedMap(*table, "action").value == "drop" && FeedMap(*table, "data").type == '_');
    assert(slot != nullptr && FeedMap(*slot, "action").value == "drop");
    const auto mon_dropped = ReadCatalogPush(mon);
    assert(CatalogEvent(mon_dropped, "table", "cat_t") != nullptr && CatalogEvent(mon_dropped, "user", "bob") == nullptr);
    assert(mon_dropped.items[2].value == dropped.items[2].value);
    // Every catalog statement that changed something took a revision; the
    // refused ones took none.
    assert(std::stoull(dropped.items[2].value) == created_revision + 4U);

    // Losing MONITOR ends that watch; the other one receives the user change.
    admin.SendLine("REVOKE MONITOR ON * FROM mon"); assert(admin.ReadLine() == "+OK\r\n");
    assert(ReadWatchError(mon).starts_with("ERR PERMISSION_DENIED reason=watch_access_lost right=MONITOR%20or%20ADMIN table=* "));
    assert(mon.WaitForClose(std::chrono::seconds(5)));
    const auto revoke_push = ReadCatalogPush(full);
    const auto* revoked = CatalogEvent(revoke_push, "user", "mon");
    assert(revoked != nullptr && FeedMap(*revoked, "action").value == "alter");
    assert(FeedMap(FeedMap(*revoked, "data"), "server_rights").items.empty());

    full.SendBytes("UNWATCH\r\nPING\r\n");
    assert(full.ReadLine() == "+OK\r\n" && full.ReadLine() == "+PONG\r\n");

    // The catalog revision survives a restart: a consumer at the last one
    // continues without the whole catalog.
    const auto position = epoch + " " + revoke_push.items[2].value;
    harness.Restart();
    RawClient resumed("127.0.0.1", harness.port); resumed.SetReadDeadline(std::chrono::seconds(15)); resumed.Login();
    RawClient writer("127.0.0.1", harness.port); writer.SetReadDeadline(std::chrono::seconds(15)); writer.Login();
    resumed.SetReadDeadline(std::chrono::seconds(15));
    resumed.SendLine("WATCH CATALOG AFTER " + position);
    assert(FeedStart(ReadFeedReply(resumed)) == position);
    writer.SendLine("CREATE TABLE after_restart (n u8) CHUNK 4 x 4"); assert(writer.ReadLine() == "+OK\r\n");
    const auto resumed_push = ReadFeedReply(resumed);
    assert(resumed_push.items[1].value == epoch && resumed_push.items[5].items.size() == 1U);
    assert(CatalogEvent(resumed_push, "table", "after_restart") != nullptr);

    // Another process could change the catalog without a push.
    harness.saved_store_config.allow_multiple_processes = true;
    harness.Restart();
    RawClient multi("127.0.0.1", harness.port); multi.SetReadDeadline(std::chrono::seconds(15)); multi.Login();
    multi.SendLine("WATCH CATALOG"); assert(multi.ReadLine().rfind("-ERR INVALID_ARGUMENT", 0) == 0);
}
template <typename Client> void TestWatchSlowReader(bool tls) {
    auto config = BaseServerConfig(); config.worker_threads = 2; config.max_watches = 10;
    config.feed_buffer_bytes = 32U * 1024U * 1024U; config.tls_enabled = tls;
    ServerHarness harness(tls ? "watch-slow-tls" : "watch-slow-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    Client writer("127.0.0.1", harness.port); writer.SetReadDeadline(std::chrono::seconds(60)); writer.Hello();
    writer.SendLine("CREATE TABLE t (n u8, data bytes(32768)) CHUNK 4 x 4"); assert(writer.ReadLine() == "+OK\r\n");
    Client slow("127.0.0.1", harness.port); slow.SetReadDeadline(std::chrono::seconds(60)); slow.SmallReceiveBuffer(); slow.Hello();
    slow.SendLine("WATCH t"); assert(!FeedStart(ReadFeedReply(slow)).empty());
    Client fast("127.0.0.1", harness.port); fast.SetReadDeadline(std::chrono::seconds(60)); fast.Hello();
    fast.SendLine("WATCH t"); assert(!FeedStart(ReadFeedReply(fast)).empty());
    std::vector<std::unique_ptr<Client>> idle;
    for (int i = 0; i < 6; ++i) {
        auto watch = std::make_unique<Client>("127.0.0.1", harness.port);
        watch->SetReadDeadline(std::chrono::seconds(60)); watch->Hello();
        watch->SendLine("WATCH t AREA 100 100 TO 100 100"); assert(!FeedStart(ReadFeedReply(*watch)).empty());
        idle.push_back(std::move(watch));
    }
    constexpr std::size_t writes = 200U;
    // The writer stays at most kLead changes ahead of the fast reader, well
    // inside its share of the buffer, so only the reader that stops reading
    // can fall behind, however slow the machine is.
    constexpr std::size_t kLead = 8U;
    std::mutex progress_mutex;
    std::condition_variable progress;
    std::size_t consumed = 0;
    std::thread drain([&] {
        std::uint64_t last = 0;
        for (std::size_t i = 0; i < writes; ++i) {
            auto entry = ReadFeedReply(fast);
            // A slow machine gives the server time for one between two changes.
            while (entry.items[0].value == "progress") entry = ReadFeedReply(fast);
            assert(entry.items[0].value == "change");
            const auto revision = std::stoull(entry.items[2].value);
            assert(revision > last); last = revision;
            {
                std::lock_guard lock(progress_mutex);
                consumed = i + 1U;
            }
            progress.notify_one();
        }
        fast.SendLine("UNWATCH"); assert(fast.ReadLine() == "+OK\r\n");
    });
    for (std::size_t i = 0; i < writes; ++i) {
        {
            std::unique_lock lock(progress_mutex);
            progress.wait(lock, [&] { return consumed + kLead >= i; });
        }
        const std::string bytes(32768, static_cast<char>(i % 2U));
        writer.SendBytes("SET BLOCK 0 0 IN t data = $1\r\n" + Frame(bytes));
        (void)ReadVersion(writer);
    }
    drain.join();
    fast.Disconnect();
    slow.SendLine("UNWATCH");
    bool resync = false;
    for (;;) {
        const auto entry = ReadFeedReply(slow);
        if (entry.type == '+') break;
        assert(entry.type == '>');
        resync |= entry.items[0].value == "resync";
    }
    assert(resync && "unsent byte share must force resync without ring eviction");
    slow.SendLine("PING"); assert(slow.ReadLine() == "+PONG\r\n");
}
template <typename Client> void TestWatchNoIdle(bool tls) {
    auto config = BaseServerConfig(); config.worker_threads = 2;
    config.idle_connection_timeout_ms = 100; config.tls_enabled = tls;
    ServerHarness harness(tls ? "watch-idle-tls" : "watch-idle-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    Client a("127.0.0.1", harness.port); a.SetReadDeadline(std::chrono::seconds(5)); a.Hello();
    a.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(a)).empty());
    Client b("127.0.0.1", harness.port); b.SetReadDeadline(std::chrono::seconds(5)); b.Hello();
    b.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(b)).empty());
    // Exercise the configured timeout, not an ordering workaround.
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    Client writer("127.0.0.1", harness.port); writer.SetReadDeadline(std::chrono::seconds(5)); writer.Hello();
    writer.SendLine("SET BLOCK 0 0 IN default bits = b'1000'"); (void)ReadVersion(writer);
    assert(ReadFeedReply(a).items[0].value == "change" && ReadFeedReply(b).items[0].value == "change");
}
class UnwatchReturnHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        if (point != Point::kBeforeReturnClient) return;
        std::unique_lock lock(mutex_);
        reached_ = true;
        changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    bool Wait() {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(10), [&] { return reached_; });
    }
    void Release() {
        { std::lock_guard lock(mutex_); released_ = true; }
        changed_.notify_all();
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool reached_ = false, released_ = false;
};

template <class Client>
void TestUnwatchReleaseBeforeReply(bool tls) {
    UnwatchReturnHook hook; // Outlives the server's callbacks.
    auto config = BaseServerConfig();
    config.tls_enabled = tls;
    config.feed_linger_ms = 0U;
    ServerHarness harness("unwatch-release-before-reply", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    Client reader("127.0.0.1", harness.port);
    reader.SetReadDeadline(std::chrono::seconds(15)); reader.Hello();
    // HELLO completes on a worker after its feed I/O loop has been installed.
    chunkdb::FeedDeliveryTestAccess::SetHook(*harness.server, &hook);
    try {
        reader.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(reader)).empty());
        auto table = harness.catalog->Find("default");
        assert(chunkdb::FeedTestAccess::Capturing(*table));
        reader.SendLine("UNWATCH"); assert(reader.ReadLine() == "+OK\r\n");
        assert(hook.Wait());
        // The I/O loop is paused after the reply, before returning this socket
        // to a worker. Subscription removal must already be complete.
        assert(!chunkdb::FeedTestAccess::Capturing(*table));
    } catch (...) { hook.Release(); throw; }
    hook.Release();
    reader.SendLine("PING"); assert(reader.ReadLine() == "+PONG\r\n");
}

class UnwatchDeadlineHook : public chunkdb::FeedDeliveryTestHook {
  public:
    using Clock = std::chrono::steady_clock;

    void Run(Point point, std::size_t value) override {
        if (point != Point::kAfterIoAdd && point != Point::kBeforeReturnClient &&
            point != Point::kBeforeIdleTimeoutClose) return;
        std::lock_guard lock(mutex_);
        if (point == Point::kAfterIoAdd) {
            ++watch_handoffs_;
            changed_.notify_all();
        } else if (server_ && value == idle_id_) {
            if (point == Point::kBeforeReturnClient) {
                idle_returned_at_ = Clock::now();
                return;
            }
            const auto connection = chunkdb::FeedDeliveryTestAccess::TransportConnection(*server_, idle_id_);
            assert(idle_returned_at_ && !connection->session.Watching());
            assert(connection->phase == chunkdb::ServerConnection::Phase::kInput &&
                !connection->input_deadline && !connection->output_deadline);
            assert(Clock::now() >= connection->idle_deadline);
            expired_idle_interval_ = connection->idle_deadline - *idle_returned_at_;
        }
    }
    bool WaitForWatchHandoffs(std::size_t count) {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(10), [&] { return watch_handoffs_ >= count; });
    }
    void TrackIdleExpiry(chunkdb::ChunkServer& server, std::uint64_t id) {
        std::lock_guard lock(mutex_);
        server_ = &server;
        idle_id_ = id;
    }
    std::optional<Clock::duration> ExpiredIdleInterval() {
        std::lock_guard lock(mutex_);
        return expired_idle_interval_;
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::size_t watch_handoffs_ = 0U;
    chunkdb::ChunkServer* server_ = nullptr;
    std::uint64_t idle_id_ = 0U;
    std::optional<Clock::time_point> idle_returned_at_{};
    std::optional<Clock::duration> expired_idle_interval_{};
};

// Send WATCH before waiting for HELLO so the client cannot go idle between them.
std::uint64_t SendHelloAndWatch(RawClient& client, std::string_view watch) {
    client.SendBytes("HELLO 3\r\n" + std::string(watch) + "\r\n");
    const auto hello = ReadHelloReply(client);
    assert(hello.at("protocol") == "3");
    return std::stoull(hello.at("connection_id"));
}

// A watch held past the idle timeout: the idle interval of the connection
// starts when UNWATCH is answered, and still closes it after that.
void TestUnwatchRestartsIdleDeadline(bool slot) {
    using Clock = std::chrono::steady_clock;
    UnwatchDeadlineHook hook; // Outlives the server.
    constexpr auto kIdle = std::chrono::milliseconds(1000);
    auto config = BaseServerConfig();
    config.idle_connection_timeout_ms = static_cast<std::size_t>(kIdle.count());
    config.feed_progress_ms = 60000U; // No progress frame precedes the UNWATCH reply.
    ServerHarness harness(slot ? "unwatch-idle-slot" : "unwatch-idle-plain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    {
        // A completed reply makes the feed transport available for the hook.
        // Finish any slot persistence before opening the watchers.
        RawClient setup("127.0.0.1", harness.port); setup.SetReadDeadline(std::chrono::seconds(15));
        setup.SendBytes(slot ? "HELLO 3\r\nCREATE SLOT 'kept' ON default\r\nCREATE SLOT 'idle' ON default\r\n"
                             : "HELLO 3\r\n");
        assert(ReadHelloReply(setup).at("protocol") == "3");
        if (slot) {
            assert(setup.ReadLine() == "+OK\r\n");
            assert(setup.ReadLine() == "+OK\r\n");
        }
        chunkdb::FeedDeliveryTestAccess::SetHook(*harness.server, &hook);
    }
    RawClient kept("127.0.0.1", harness.port); kept.SetReadDeadline(std::chrono::seconds(15));
    (void)SendHelloAndWatch(kept, slot ? "WATCH default SLOT 'kept'" : "WATCH default");
    RawClient idle("127.0.0.1", harness.port); idle.SetReadDeadline(std::chrono::seconds(15));
    const auto idle_id = SendHelloAndWatch(idle, slot ? "WATCH default SLOT 'idle'" : "WATCH default");
    hook.TrackIdleExpiry(*harness.server, idle_id);
    assert(hook.WaitForWatchHandoffs(2U));
    // Both WATCH replies have set their idle deadlines before the feed handoffs.
    // The witness enters idle later, so its timeout orders us past both deadlines.
    RawClient witness("127.0.0.1", harness.port); witness.SetReadDeadline(std::chrono::seconds(15));
    const auto witness_hello = Clock::now();
    witness.Hello();
    assert(witness.WaitForClose(std::chrono::seconds(10)) && witness.Received().empty());
    assert(Clock::now() - witness_hello >= kIdle);
    assert(!FeedStart(ReadFeedReply(kept)).empty());
    assert(!FeedStart(ReadFeedReply(idle)).empty());
    kept.SendBytes(slot ? "UNWATCH\r\nPING\r\nDROP SLOT 'kept' ON default\r\n" : "UNWATCH\r\nPING\r\n");
    assert(kept.ReadLine() == "+OK\r\n");
    assert(kept.ReadLine() == "+PONG\r\n");
    if (slot) assert(kept.ReadLine() == "+OK\r\n");
    idle.SendLine("UNWATCH"); assert(idle.ReadLine() == "+OK\r\n");
    assert(idle.WaitForClose(std::chrono::seconds(10)) && idle.Received().empty());
    const auto interval = hook.ExpiredIdleInterval();
    assert(interval && *interval >= kIdle);
}

void TestIdleDeadlineDuringSlotSetup() {
    using Clock = std::chrono::steady_clock;
    PipelineIoObserver observer;
    PipelinePause creation("worker before CREATE SLOT");
    ScopedLogCapture logs(chunkdb::LogLevel::kWarn);
    constexpr auto kIdle = std::chrono::milliseconds(1000);
    auto config = BaseServerConfig();
    config.idle_connection_timeout_ms = static_cast<std::size_t>(kIdle.count());
    ServerHarness harness("idle-deadline-during-slot-setup", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PipelinePause& pause; ~Release() { pause.Release(); } } release{creation};
    observer.on_event = [&creation](auto point, std::size_t) {
        if (point == PipelineIoObserver::Point::kBeforeStatementStart) creation.Hold();
    };
    chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(*harness.server, &observer);
    RawClient setup("127.0.0.1", harness.port); setup.SetReadDeadline(std::chrono::seconds(15));
    setup.SendBytes("HELLO 3\r\nCREATE SLOT 'consumer' ON default\r\n");
    assert(ReadHelloReply(setup).at("protocol") == "3");
    creation.Wait();

    // A client that greets while slots are being prepared can expire before WATCH.
    RawClient early("127.0.0.1", harness.port); early.SetReadDeadline(std::chrono::seconds(15));
    const auto early_hello = Clock::now();
    early.Hello();
    assert(logs.WaitContains("connection terminated phase=read reason=timeout", std::chrono::seconds(10)));
    assert(Clock::now() - early_hello >= kIdle);
    creation.Release();
    assert(setup.ReadLine() == "+OK\r\n");
    chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(*harness.server, nullptr);
    (void)early.SendBytesUnlessClosed("WATCH default SLOT 'consumer'\r\n");
    assert(early.WaitForClose(std::chrono::seconds(10)) && early.Received().empty());

    RawClient ready("127.0.0.1", harness.port); ready.SetReadDeadline(std::chrono::seconds(15));
    (void)SendHelloAndWatch(ready, "WATCH default SLOT 'consumer'");
    assert(!FeedStart(ReadFeedReply(ready)).empty());
}

// Signals the first ordinary read after UNWATCH, following HELLO and WATCH replies.
class ReturnedReadHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t value) override {
        std::lock_guard lock(mutex_);
        if (point == Point::kBeforeReturnClient) returning_ = true;
        else if (point == Point::kAfterClientRead && returning_ && value == 2U) read_ = true;
        else return;
        changed_.notify_all();
    }
    bool WaitRead() {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(10), [&] { return read_; });
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    bool returning_ = false, read_ = false;
};

// A connection that UNWATCH returned is listed as idle, not as watching.
void TestUnwatchListsIdle() {
    ReturnedReadHook hook; // Outlives the server.
    ServerHarness harness("unwatch-lists-idle", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    RawClient target("127.0.0.1", harness.port); target.SetReadDeadline(std::chrono::seconds(15));
    target.SendLine("HELLO 3");
    const auto id = std::stoull(ReadHelloReply(target).at("connection_id"));
    chunkdb::FeedDeliveryTestAccess::SetHook(*harness.server, &hook);
    target.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(target)).empty());
    target.SendLine("UNWATCH"); assert(target.ReadLine() == "+OK\r\n");
    assert(hook.WaitRead());
    RawClient controller("127.0.0.1", harness.port); controller.Hello();
    controller.SendLine("SHOW CONNECTIONS");
    const auto listing = controller.ReadReply();
    const auto at = listing.find("$2\r\nid\r\n:" + std::to_string(id) + "\r\n");
    assert(at != std::string::npos);
    const auto end = listing.find("%6\r\n", at);
    const auto entry = listing.substr(at, end == std::string::npos ? std::string::npos : end - at);
    assert(entry.find("$5\r\nstate\r\n$4\r\nidle\r\n") != std::string::npos);
}

template <class Client>
void TestWatchLinger(bool tls, bool expires, bool disabled = false, bool slot = false) {
    std::cerr << "LINGER tls=" << tls << " expires=" << expires
              << " disabled=" << disabled << " slot=" << slot << '\n';
    auto config = AuthenticatedFeedServerConfig();
    config.tls_enabled = tls;
    config.worker_threads = 2;
    if (expires) config.feed_linger_ms = 1U;
    if (disabled) config.feed_linger_ms = 0U;
    ServerHarness harness("watch-linger", BaseStoreConfig(), chunkdb::EngineConfig{}, config);
    Client writer("127.0.0.1", harness.port);
    writer.SetReadDeadline(std::chrono::seconds(15)); writer.Login();
    if (slot) { writer.SendLine("CREATE SLOT 'consumer' ON default"); assert(writer.ReadLine() == "+OK\r\n"); }
    Client reader("127.0.0.1", harness.port);
    reader.SetReadDeadline(std::chrono::seconds(15)); reader.Login();
    writer.SetReadDeadline(std::chrono::seconds(15));
    reader.SetReadDeadline(std::chrono::seconds(15));
    reader.SendLine("WATCH default"); assert(!FeedStart(ReadFeedReply(reader)).empty());
    writer.SendLine("SET BLOCK 0 0 IN default bits = b'1000'");
    const auto first = ReadVersion(writer);
    const auto entry = ReadFeedReply(reader);
    assert(entry.items[0].value == "change");
    const auto position = entry.items[1].value + " " + std::to_string(first);
    reader.SendLine("UNWATCH"); assert(reader.ReadLine() == "+OK\r\n");
    if (slot) { writer.SendLine("DROP SLOT 'consumer' ON default"); assert(writer.ReadLine() == "+OK\r\n"); }
    auto table = harness.catalog->Find("default");
    if (expires) assert(chunkdb::FeedTestAccess::WaitLingerExpired(*table, std::chrono::seconds(10)));
    assert(chunkdb::FeedTestAccess::Capturing(*table) == (!expires && !disabled));
    writer.SendLine("SET BLOCK 0 0 IN default bits = b'0100'");
    const auto second = ReadVersion(writer);
    reader.SendLine("WATCH default AFTER " + position);
    assert(!FeedStart(ReadFeedReply(reader)).empty());
    const auto resumed = ReadFeedReply(reader);
    if (expires || disabled) assert(resumed.items[0].value == "resync");
    else {
        assert(resumed.items[0].value == "change");
        assert(std::stoull(resumed.items[2].value) == second);
    }
    reader.SendLine("UNWATCH"); assert(reader.ReadLine() == "+OK\r\n");
}

void TestLingerRejectedSubscription() {
    auto config = BaseServerConfig();
    config.feed_linger_ms = 3600000U;
    ServerHarness harness("watch-linger-rejected", BaseStoreConfig(), chunkdb::EngineConfig{}, config);
    for (const auto value : {-1LL, std::numeric_limits<long long>::max()}) {
        auto invalid = chunkdb::CatalogConfigFromStoreConfig(BaseStoreConfig());
        invalid.data_dir = harness.data_dir / "invalid-linger";
        invalid.feed_linger = std::chrono::milliseconds(value);
        bool refused = false;
        try { chunkdb::TableCatalog catalog(invalid); }
        catch (const std::invalid_argument&) { refused = true; }
        assert(refused && !std::filesystem::exists(invalid.data_dir));
    }
    auto table = harness.catalog->Find("default");
    auto subscription = table->SubscribeFeed();
    subscription.reset();
    assert(chunkdb::FeedTestAccess::Capturing(*table));
    bool rejected = false;
    try { (void)table->SubscribeFeed(chunkdb::FeedOptions{.buffer_bytes = config.feed_buffer_bytes + 1U}); }
    catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected && chunkdb::FeedTestAccess::Capturing(*table));
    chunkdb::FeedTestAccess::ExpireLinger(*table);
    assert(chunkdb::FeedTestAccess::WaitLingerExpired(*table, std::chrono::seconds(10)));
    assert(!chunkdb::FeedTestAccess::Capturing(*table));
    // A completed timer can be joined and a new one started for this table.
    subscription = table->SubscribeFeed();
    subscription.reset();
    assert(chunkdb::FeedTestAccess::Capturing(*table));
    chunkdb::FeedTestAccess::ExpireLinger(*table);
    assert(chunkdb::FeedTestAccess::WaitLingerExpired(*table, std::chrono::seconds(10)));
    assert(!chunkdb::FeedTestAccess::Capturing(*table));
}

void TestLingerCancellationDuringLeaseDrain() {
    auto config = BaseServerConfig();
    config.feed_linger_ms = 3600000U;
    ServerHarness harness("watch-linger-cancel", BaseStoreConfig(), chunkdb::EngineConfig{}, config);
    auto table = harness.catalog->Find("default");
    auto subscription = table->SubscribeFeed();
    subscription.reset();
    auto lease = table->Acquire();
    assert(lease);
    chunkdb::FeedTestAccess::ExpireLinger(*table);
    assert(chunkdb::FeedTestAccess::WaitLingerDraining(*table, std::chrono::seconds(10)));
    // Keep the lease alive while joining: cancellation must reopen admission
    // before waiting for this writer to finish.
    auto stopped = std::async(std::launch::async, [&] { chunkdb::FeedTestAccess::CancelLingerTimer(*table); });
    assert(stopped.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    stopped.get();
    assert(chunkdb::FeedTestAccess::Capturing(*table));
    lease.reset();
    table->StopFeed();
    assert(!chunkdb::FeedTestAccess::Capturing(*table));
}

class LingerFailureHook : public chunkdb::FeedTestHook {
  public:
    explicit LingerFailureHook(Point point) : point_(point) {}
    void Arm() { armed_.store(true, std::memory_order_release); }
    void Run(Point point, std::uint64_t) override {
        if (point == point_ && armed_.exchange(false, std::memory_order_acq_rel))
            throw std::runtime_error("injected linger cleanup failure");
    }
  private:
    Point point_;
    std::atomic<bool> armed_{false};
};

// Own the observer before the harness so shutdown callbacks cannot outlive it.
// Stage names and indices contain no commands, credentials or payloads.
class ShutdownTraceHook : public chunkdb::FeedDeliveryTestHook {
  public:
    explicit ShutdownTraceHook(bool block_idle = false)
        : block_idle_(block_idle), report_(chunkdb::test::FeedPhaseWatchdog::Reporter()) {}
    void Run(Point point, std::size_t index) override {
        const char* stage = nullptr;
        switch (point) {
            case Point::kBeforeIoJoin: stage = "before I/O join"; break;
            case Point::kAfterIoJoin: stage = "after I/O join"; break;
            case Point::kBeforeCatchUpJoin: stage = "before catchup join"; break;
            case Point::kAfterCatchUpJoin: stage = "after catchup join"; break;
            case Point::kBeforeClientShutdown: stage = "shutdown socket"; break;
            case Point::kAfterClientShutdown: stage = "shutdown result (0 success)"; break;
            case Point::kAfterClientIoCancel: stage = "cancellation result (Win32 code)"; break;
            case Point::kBeforeWorkerRegister: stage = "before active publication"; break;
            case Point::kBeforeWorkerJoin: stage = "before worker join"; break;
            case Point::kAfterWorkerJoin: stage = "after worker join"; break;
            case Point::kWorkerReady: stage = "worker ready"; break;
            case Point::kBeforePendingWait: stage = "pending false predicate"; break;
            case Point::kAfterPendingWait: stage = "pending wait returned"; break;
            case Point::kBeforeWorkerHandle: stage = "before HandleClient"; break;
            case Point::kAfterWorkerHandle: stage = "after HandleClient"; break;
            case Point::kBeforeWorkerClose: stage = "before CloseClient"; break;
            case Point::kAfterWorkerClose: stage = "after CloseClient"; break;
            case Point::kBeforeClientIdleRead: stage = "before idle read (reply ordinal)"; break;
            case Point::kBeforeClientRead: stage = "before read_line (reply ordinal)"; break;
            case Point::kAfterClientRead: stage = "after read_line (reply ordinal)"; break;
            default: break;
        }
        if (stage) {
            std::ostringstream detail;
            detail << "shutdown: " << stage << " index=" << index
                   << " thread=" << std::this_thread::get_id();
            report_(detail.str());
        }
        std::unique_lock lock(mutex_);
        if (point == Point::kAfterWorkerJoin) ++joined_workers_;
        if (point == Point::kBeforeClientIdleRead && block_idle_ && index >= 2U && !entered_) {
            entered_ = true;
            changed_.notify_all();
            changed_.wait(lock, [&] { return released_; });
        }
    }
    void WaitIdle() {
        std::unique_lock lock(mutex_);
        if (!changed_.wait_for(lock, std::chrono::seconds(10), [&] { return entered_; }))
            throw std::runtime_error("idle shutdown barrier: waiting for read after PONG");
    }
    void Release() {
        { std::lock_guard lock(mutex_); released_ = true; }
        changed_.notify_all();
    }
    std::size_t JoinedWorkers() {
        std::lock_guard lock(mutex_);
        return joined_workers_;
    }
  private:
    const bool block_idle_;
    const std::function<void(std::string_view)> report_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::size_t joined_workers_ = 0U;
    bool entered_ = false, released_ = false;
};

void TestStopConnectedIdleClient() {
    ShutdownTraceHook hook(true);
    auto config = BaseServerConfig();
    config.idle_connection_timeout_ms = 120000U; // The 60s watchdog must precede natural idle expiry.
    ServerHarness harness("stop-connected-idle-client", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { ShutdownTraceHook& hook; ~Release() { hook.Release(); } } release{hook};
    {
        RawClient probe("127.0.0.1", harness.port);
        probe.Hello(); // FeedIo is published before the hook is installed.
    }
    chunkdb::FeedDeliveryTestAccess::SetHook(*harness.server, &hook);
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(15));
    client.Hello();
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    chunkdb::test::FeedPhaseWatchdog::Phase("hook: wait for connected idle read after PONG");
    hook.WaitIdle();
    chunkdb::test::FeedPhaseWatchdog::Phase("harness: single Stop with connected idle client");
    harness.server->Stop();
    hook.Release(); // Release the handler only after Stop requested closure.
    harness.JoinStopped(); // Keep the client alive and supply no second Stop.
    assert(hook.JoinedWorkers() == config.worker_threads);
}

class WorkerPublicationHook final : public ShutdownTraceHook {
  public:
    void Run(Point point, std::size_t value) override {
        ShutdownTraceHook::Run(point, value);
        if (point == Point::kBeforeWorkerHandle) handled_.store(true);
        if (point != Point::kBeforeWorkerRegister) return;
        std::unique_lock lock(mutex_);
        entered_ = true;
        changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void WaitPublication() {
        std::unique_lock lock(mutex_);
        if (!changed_.wait_for(lock, std::chrono::seconds(10), [&] { return entered_; }))
            throw std::runtime_error("active publication barrier: waiting for dequeued connection");
    }
    void ReleasePublication() {
        { std::lock_guard lock(mutex_); released_ = true; }
        changed_.notify_all();
    }
    bool Handled() const { return handled_.load(); }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::atomic<bool> handled_{false};
    bool entered_ = false, released_ = false;
};

void TestStopDequeuedClient() {
    WorkerPublicationHook hook;
    auto config = BaseServerConfig();
    config.idle_connection_timeout_ms = 120000U;
    ServerHarness harness("stop-dequeued-client", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { WorkerPublicationHook& hook; ~Release() { hook.ReleasePublication(); } } release{hook};
    {
        RawClient probe("127.0.0.1", harness.port);
        probe.Hello();
        probe.ShutdownWrite();
        assert(probe.WaitForClose(std::chrono::seconds(5)));
    }
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    RawClient client("127.0.0.1", harness.port);
    chunkdb::test::FeedPhaseWatchdog::Phase("hook: wait before publishing dequeued connection");
    hook.WaitPublication();
    harness.server->Stop();
    hook.ReleasePublication();
    harness.JoinStopped();
    assert(!hook.Handled());
    assert(client.WaitForClose(std::chrono::seconds(5)));
    assert(hook.JoinedWorkers() == config.worker_threads);
}

#ifdef _WIN32
class ScopedWindowsHandle {
  public:
    explicit ScopedWindowsHandle(HANDLE handle) : handle_(handle) {}
    ~ScopedWindowsHandle() { if (handle_ != nullptr) CloseHandle(handle_); }
    ScopedWindowsHandle(const ScopedWindowsHandle&) = delete;
    ScopedWindowsHandle& operator=(const ScopedWindowsHandle&) = delete;
    HANDLE Get() const { return handle_; }
  private:
    HANDLE handle_;
};

class PolledPartialInputHook : public ShutdownTraceHook {
  public:
    PolledPartialInputHook()
        : release_(CreateEvent(nullptr, TRUE, FALSE, nullptr)) {
        if (release_.Get() == nullptr)
            throw std::runtime_error("partial-input-poll: CreateEvent failed");
    }
    void Run(Point point, std::size_t ordinal) override {
        ShutdownTraceHook::Run(point, ordinal);
        if (point == Point::kAfterClientRead && ordinal >= 2U) {
            { std::lock_guard lock(mutex_); returned_ = true; }
            changed_.notify_all();
        }
        if (point != Point::kBeforeClientRead || ordinal < 2U) return;
        bool block = false;
        {
            std::lock_guard lock(mutex_);
            if (thread_id_ == 0U) {
                thread_id_ = GetCurrentThreadId();
                block = true;
                changed_.notify_all();
            }
        }
        // Use the documented nonalertable native wait, independent of the
        // C++ library's condition-variable implementation on Windows.
        if (block && WaitForSingleObject(release_.Get(), INFINITE) != WAIT_OBJECT_0)
            throw std::runtime_error("partial-input-poll: idle barrier wait failed");
    }
    void Release() { (void)SetEvent(release_.Get()); }
    void WaitPolledRead() {
        {
            std::unique_lock lock(mutex_);
            if (!changed_.wait_for(lock, std::chrono::seconds(10), [&] { return thread_id_ != 0U; }))
                throw std::runtime_error("partial-input-poll: waiting for idle read after PONG");
        }
        Release();
        std::unique_lock lock(mutex_);
        if (!changed_.wait_for(lock, std::chrono::seconds(10), [&] { return returned_; }))
            throw std::runtime_error("partial-input-poll: nonblocking read did not return");
    }
  private:
    ScopedWindowsHandle release_;
    std::mutex mutex_;
    std::condition_variable changed_;
    DWORD thread_id_ = 0U;
    bool returned_ = false;
};

void TestStopPolledPartialInputWindows() {
    PolledPartialInputHook hook;
    auto config = BaseServerConfig();
    config.client_io_timeout_ms = 120000U;
    config.idle_connection_timeout_ms = 120000U;
    ServerHarness harness("stop-blocking-idle-read", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PolledPartialInputHook& hook; ~Release() { hook.Release(); } } release{hook};
    {
        RawClient probe("127.0.0.1", harness.port);
        probe.Hello(); // FeedIo is published before observer installation.
    }
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(15));
    client.Hello();
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    // After PING the I/O thread reads and holds the partial line.
    client.SendBytes("PI");
    chunkdb::test::FeedPhaseWatchdog::Phase("partial-input-poll: confirm ongoing partial-line recv");
    hook.WaitPolledRead();
    chunkdb::test::FeedPhaseWatchdog::Phase("harness: single Stop with ongoing recv");
    harness.server->Stop();
    harness.JoinStopped(); // Keep client alive; no second Stop or disconnect.
    assert(client.WaitForClose(std::chrono::seconds(5)));
    assert(hook.JoinedWorkers() == config.worker_threads);
}

class PolledInputShutdownHook final : public PolledPartialInputHook {
  public:
    explicit PolledInputShutdownHook(const char* case_name) : case_name_(case_name) {}
    void FailNextAccept() { fail_accept_.store(true); }
    void ArmIdleScan() { std::lock_guard lock(scan_mutex_); scan_armed_ = true; }
    void WaitIdleScan() {
        std::unique_lock lock(scan_mutex_);
        assert(scan_changed_.wait_for(lock, std::chrono::seconds(10), [&] { return scan_entered_; }));
    }
    void Release() {
        { std::lock_guard lock(scan_mutex_); scan_released_ = true; }
        scan_changed_.notify_all();
        PolledPartialInputHook::Release();
    }
    void Run(Point point, std::size_t value) override {
        if (point == Point::kBeforeAccept && fail_accept_.exchange(false))
            throw std::runtime_error("injected accept-loop failure");
        if (point == Point::kBeforeQueuedStopScan) {
            std::unique_lock lock(scan_mutex_);
            if (scan_armed_) {
                scan_entered_ = true;
                scan_changed_.notify_all();
                scan_changed_.wait(lock, [&] { return scan_released_; });
            }
        }
        // Stop holds active_clients_mutex_ across these two callbacks. Use only
        // nonthrowing recording/C APIs here; never close or retain for later I/O.
        if (point == Point::kBeforeClientShutdown) {
            if (shutdown_sockets_.fetch_add(1U) == 0U) socket_.store(static_cast<SOCKET>(value));
            else {
                std::fprintf(stderr, "FAIL partial-input fixture: unexpected extra shutdown socket=%zu\n", value);
                std::fflush(stderr);
            }
            return;
        }
        if (point == Point::kAfterClientShutdown) {
            const auto results = shutdown_results_.fetch_add(1U);
            if (results == 0U && shutdown_sockets_.load() == 1U) shutdown_error_.store(value);
            Release(); // The poller may close the socket only after native shutdown was observed.
            return;
        }
        if (point == Point::kAfterClientRead && value == 2U) read_returned_.store(true);
        PolledPartialInputHook::Run(point, value);
    }
    void CheckCompleted(std::size_t workers) {
        assert(shutdown_sockets_.load() == 1U && shutdown_results_.load() == 1U);
        assert(shutdown_error_.load() == 0U);
        assert(read_returned_.load());
        assert(JoinedWorkers() == workers);
        std::fprintf(stderr, "POLLED completed pid=%lu case=%s socket=%llu\n", GetCurrentProcessId(), case_name_,
            static_cast<unsigned long long>(socket_.load()));
    }
  private:
    const char* case_name_;
    std::atomic<SOCKET> socket_{INVALID_SOCKET};
    std::atomic<std::size_t> shutdown_sockets_{0U}, shutdown_results_{0U}, shutdown_error_{0U};
    std::atomic<bool> read_returned_{false};
    std::atomic<bool> fail_accept_{false};
    std::mutex scan_mutex_;
    std::condition_variable scan_changed_;
    bool scan_armed_ = false, scan_entered_ = false, scan_released_ = false;
};

void TestPolledInputOwnershipWindows(bool run_error = false) {
    const char* case_name = run_error ? "TestRunErrorPolledInputWindows" : "TestPolledInputOwnershipWindows";
    PolledInputShutdownHook hook(case_name);
    struct TerminationTrace {
        chunkdb::LogLevel previous = chunkdb::GetLogLevel();
        std::atomic<bool> observed{false};
        TerminationTrace() {
            chunkdb::SetLogLevel(chunkdb::LogLevel::kWarn);
            chunkdb::SetLogSinkForTests([this](const std::string& line) {
                if (line.find("connection terminated") == std::string::npos) return;
                observed.store(true);
                std::fprintf(stderr, "CANCEL termination: %s\n", line.c_str());
                std::fflush(stderr);
            });
        }
        ~TerminationTrace() {
            chunkdb::ResetLogSinkForTests();
            chunkdb::SetLogLevel(previous);
        }
    } termination; // Survives harness join, including exception cleanup.
    auto config = BaseServerConfig();
    config.client_io_timeout_ms = 120000U;
    config.idle_connection_timeout_ms = 120000U;
    ServerHarness harness("cancel-blocking-idle-read", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PolledInputShutdownHook& hook; ~Release() { hook.Release(); } } release{hook};
    {
        RawClient probe("127.0.0.1", harness.port);
        probe.Hello();
        probe.ShutdownWrite();
        chunkdb::test::FeedPhaseWatchdog::Phase("cancel fixture: await readiness probe close before observer");
        assert(probe.WaitForClose(std::chrono::seconds(5)));
    }
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(15));
    client.SendLine("HELLO 3");
    const auto connection_id = std::stoull(ReadHelloReply(client).at("connection_id"));
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    client.SendBytes("PI");
    chunkdb::test::FeedPhaseWatchdog::Phase("partial-input-poll: confirm partial input returned to polling");
    hook.WaitPolledRead();
    // Freeze the idle owner before Stop publishes running=false, so this
    // fixture observes the native shutdown path rather than an earlier close.
    hook.ArmIdleScan();
    chunkdb::FeedDeliveryTestAccess::WakeTransport(*harness.server);
    hook.WaitIdleScan();
    if (run_error) {
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: fail accept loop with ongoing recv");
        hook.FailNextAccept();
        RawClient trigger("127.0.0.1", harness.port);
        harness.JoinFailed("injected accept-loop failure"); // No public Stop rescues this drain.
    } else {
        chunkdb::test::FeedPhaseWatchdog::Phase("harness: single Stop with production cancellation observer");
        harness.server->Stop();
        harness.JoinStopped(); // Client remains alive; no second Stop/disconnect.
    }
    std::fprintf(stderr, "CANCEL completed pid=%lu case=%s termination_warn=%s\n",
                 GetCurrentProcessId(), case_name, termination.observed.load() ? "present" : "absent");
    std::fflush(stderr); // recv==0 has no WARN; do not invent its termination error.
    hook.CheckCompleted(config.worker_threads);
    assert(client.WaitForClose(std::chrono::seconds(5)));
    assert(!chunkdb::FeedDeliveryTestAccess::ConnectionStillOwned(*harness.server, connection_id));
}
#endif

class PendingShutdownHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t value) override {
        trace_.Run(point, value);
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforePendingWait && !entered_) {
            entered_ = true;
            changed_.notify_all();
            changed_.wait(lock, [&] { return released_; });
        } else if (point == Point::kAfterRunPendingStop) {
            run_stopped_ = true;
            changed_.notify_all();
        } else if (point == Point::kBeforePendingShutdown) {
            // The old ordering notified before taking the pending mutex. Wait
            // for Run's last notification too, so neither can rescue that gap.
            // A locked publication has not changed running yet: release the
            // predicate now, before Stop acquires its mutex and notifies.
            if (value == 0U && !changed_.wait_for(lock, std::chrono::seconds(10), [&] { return run_stopped_; }))
                throw std::runtime_error("pending shutdown barrier: waiting for Run's stop notification");
            released_ = true;
            changed_.notify_all();
        }
    }
    void WaitPending() {
        std::unique_lock lock(mutex_);
        if (!changed_.wait_for(lock, std::chrono::seconds(10), [&] { return entered_; }))
            throw std::runtime_error("pending shutdown barrier: waiting for false predicate snapshot");
    }
    void Release() {
        { std::lock_guard lock(mutex_); released_ = true; }
        changed_.notify_all();
    }
    std::size_t JoinedWorkers() { return trace_.JoinedWorkers(); }
  private:
    ShutdownTraceHook trace_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool entered_ = false, released_ = false, run_stopped_ = false;
};

void TestStopWaitingWorker() {
    PendingShutdownHook hook;
    auto config = BaseServerConfig();
    config.worker_threads = 1U;
    ServerHarness harness("stop-waiting-worker", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, config);
    struct Release { PendingShutdownHook& hook; ~Release() { hook.Release(); } } release{hook};
    {
        RawClient probe("127.0.0.1", harness.port);
        probe.Hello();
    }
    // Only arm the initial predicate; supply no notification after Stop.
    chunkdb::FeedDeliveryTestAccess::SetPendingObserverHook(*harness.server, &hook);
    hook.WaitPending();
    chunkdb::test::FeedPhaseWatchdog::Phase("harness: single Stop at pending predicate gap");
    harness.server->Stop();
    harness.JoinStopped();
    assert(hook.JoinedWorkers() == config.worker_threads);
}

void TestLingerFailureFence(bool resume) {
    ShutdownTraceHook shutdown;
    // The hook remains alive through all store/feed shutdown callbacks.
    LingerFailureHook hook(resume ? chunkdb::FeedTestHook::Point::kAfterResume :
        chunkdb::FeedTestHook::Point::kBeforeLingerPause);
    ScopedLogCapture logs(chunkdb::LogLevel::kError);
    auto config = AuthenticatedFeedServerConfig();
    config.feed_linger_ms = 3600000U;
    ServerHarness harness("watch-linger-failure", BaseStoreConfig(), chunkdb::EngineConfig{}, config);
    auto table = harness.catalog->Find("default");
    if (resume) (void)table->CreateFeedSlot("consumer");
    auto subscription = table->SubscribeFeed();
    chunkdb::FeedTestAccess::SetHook(*table, &hook);
    subscription.reset();
    hook.Arm();
    chunkdb::FeedTestAccess::ExpireLinger(*table);
    assert(chunkdb::FeedTestAccess::WaitLingerExpired(*table, std::chrono::seconds(10)));
    bool fenced = false;
    try { (void)table->Acquire(); }
    catch (const chunkdb::FeedRecoveryRequiredError& error) {
        fenced = std::string_view(error.what()).find("restart server") != std::string_view::npos;
    }
    assert(fenced);
    fenced = false;
    try { (void)table->SubscribeFeed(); }
    catch (const chunkdb::FeedRecoveryRequiredError&) { fenced = true; }
    assert(fenced && logs.Contains("injected linger cleanup failure"));
    // The failure closes only this table and shutdown/reopen must remain safe.
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &shutdown);
    RawClient client("127.0.0.1", harness.port); client.SetReadDeadline(std::chrono::seconds(15)); client.Login();
    client.SendLine("PING"); assert(client.ReadLine() == "+PONG\r\n");
    harness.Restart();
    table = harness.catalog->Find("default");
    auto lease = table->Acquire();
    assert(lease);
}

void TestFeedPhaseSanitizedVerb() {
    using Watchdog = chunkdb::test::FeedPhaseWatchdog;
    for (const auto input : {std::string_view("private-password"), std::string_view("$32\r\nsecret"),
                            std::string_view("00110110"), std::string_view("\xff\0secret", 8),
                            std::string_view("AUTHsecret"), std::string_view("hello-private")}) {
        assert(Watchdog::Verb(input) == "<bytes>");
        Watchdog::Command("control: raw send", input);
    }
    assert(Watchdog::Verb("AUTH private-proof") == "AUTH");
    assert(Watchdog::Verb("WATCH table\r\nprivate-body") == "WATCH");
    Watchdog::Command("control: command send", "AUTH private-proof");
}

class IoDrainStopHook final : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t frame_count) override {
        std::unique_lock lock(mutex_);
        if (point == Point::kBeforeIoDrain && !entered_) {
            entered_ = true; changed_.notify_all();
            changed_.wait(lock, [&] { return released_; });
        } else if (point == Point::kBeforeIoJoin) {
            joining_ = true; changed_.notify_all();
        } else if (point == Point::kAfterOrdinaryFeedBatch) {
            batches_.push_back(frame_count);
        } else if (point == Point::kBeforePlainFeedWrite) {
            offered_.push_back(frame_count);
        }
    }
    bool ObserveOrdinaryFrames() const noexcept override { return !sent_.empty(); }
    void ObserveOrdinaryFrame(OrdinaryFrameStage stage, std::uint64_t revision,
        std::chrono::steady_clock::time_point) noexcept override {
        if (stage != OrdinaryFrameStage::kSent) return;
        std::lock_guard lock(mutex_);
        assert(sent_count_ < sent_.size());
        sent_[sent_count_++] = revision;
    }
    void WaitDrain() {
        std::unique_lock lock(mutex_);
        changed_.wait(lock, [&] { return entered_; });
    }
    void WaitJoin() {
        std::unique_lock lock(mutex_);
        changed_.wait(lock, [&] { return joining_; });
    }
    void Release() {
        { std::lock_guard lock(mutex_); released_ = true; }
        changed_.notify_all();
    }
    std::vector<std::size_t> Batches() {
        std::lock_guard lock(mutex_);
        return batches_;
    }
    std::vector<std::size_t> Offered() {
        std::lock_guard lock(mutex_);
        return offered_;
    }
    std::vector<std::uint64_t> Sent() {
        std::lock_guard lock(mutex_);
        return std::vector<std::uint64_t>(sent_.begin(), sent_.begin() + static_cast<std::ptrdiff_t>(sent_count_));
    }
    void SizeSentBuffer(std::size_t size) { sent_.resize(size); }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::vector<std::size_t> batches_;
    std::vector<std::size_t> offered_;
    std::vector<std::uint64_t> sent_;
    std::size_t sent_count_ = 0U;
    bool entered_ = false, joining_ = false, released_ = false;
};

void TestOrdinaryWatchBatchesReadyChanges() {
    IoDrainStopHook hook;
    ServerHarness harness("ordinary-watch-batch", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, AuthenticatedFeedServerConfig());
    struct Release { IoDrainStopHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient watch("127.0.0.1", harness.port), first("127.0.0.1", harness.port), second("127.0.0.1", harness.port);
    watch.Hello(); first.Hello(); second.Hello();
    watch.SendLine("WATCH default");
    const auto start = ReadFeedReply(watch);
    const auto epoch = FeedMap(start, "epoch").value;
    auto published = harness.catalog->Find("default")->SubscribeFeed();

#ifdef _WIN32
    constexpr std::size_t batch_size = 64U;
#else
    const auto maximum = sysconf(_SC_IOV_MAX);
    const auto batch_size = maximum > 0 ? std::min(static_cast<std::size_t>(maximum), std::size_t{256U}) : 64U;
#endif
    std::vector<std::uint64_t> revisions(2U * batch_size + 2U);
    hook.SizeSentBuffer(revisions.size());
    chunkdb::FeedDeliveryTestAccess::SetHook(*harness.server, &hook);
    hook.WaitDrain();
    for (std::size_t i = 0U; i < revisions.size(); ++i) {
        auto& writer = i % 2U == 0U ? first : second;
        writer.SendLine(i % 2U == 0U ? "SET BLOCK 0 0 IN default bits = b'0001'" : "SET BLOCK 0 0 IN default bits = b'0010'");
        const auto revision = ReadVersion(writer);
        revisions[i] = revision;
        // The writer and sender both complete while the watch socket is held.
        const auto entry = published->Next(std::chrono::seconds(10));
        assert(entry && entry->kind == chunkdb::FeedEntry::Kind::kChange && entry->position.revision == revision);
    }
    hook.Release();
    for (const auto& revision : revisions) {
        const auto push = ReadFeedReply(watch);
        assert(push.type == '>' && push.items.size() == 10U);
        assert(push.items[0].value == "change" && push.items[1].value == epoch && push.items[2].value == std::to_string(revision));
    }
    watch.SendLine("UNWATCH");
    assert(watch.ReadLine() == "+OK\r\n");
    assert((hook.Batches() == std::vector<std::size_t>{batch_size, batch_size, 2U}));
    const auto offered = hook.Offered();
    assert(!offered.empty() && offered.front() == batch_size);
    assert(hook.Sent() == revisions);
}

void TestFeedIoStopAfterDrain() {
    IoDrainStopHook hook; // Its storage outlives the server and every callback.
    ServerHarness harness("feed-io-stop-after-drain", BaseStoreConfig(),
        chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
    struct Release { IoDrainStopHook& hook; ~Release() { hook.Release(); } } release{hook};
    RawClient probe("127.0.0.1", harness.port);
    probe.Hello(); // A worker has installed FeedIo before admitting HELLO.
    chunkdb::FeedDeliveryTestAccess::SetHook(*harness.server, &hook);
    chunkdb::test::FeedPhaseWatchdog::Phase("hook: wait before wake drain");
    hook.WaitDrain();
    probe.Disconnect(); // Leave only the feed wake descriptor; no client wake.
    chunkdb::test::FeedPhaseWatchdog::Phase("harness: single Stop");
    harness.server->Stop();
    chunkdb::test::FeedPhaseWatchdog::Phase("hook: wait for FeedIo Stop wake before join");
    hook.WaitJoin(); // Run() has reached its second/coalesced wake.
    hook.Release();
    harness.JoinStopped(); // Must not supply a third wake and mask the race.
}

#ifdef _WIN32
// A phase-watchdog exit must end only this case, never leave its server threads
// alive in the process that will run the next case.
bool IsIsolatedShutdownCase(std::string_view name) {
    return name == "TestPolledInputOwnershipWindows" || name == "TestStopPolledPartialInputWindows" ||
           name == "TestRunErrorPolledInputWindows" ||
           name == "TestLingerFailureFenceFalse" || name == "TestLingerFailureFenceTrue";
}

DWORD RunIsolatedShutdownCase(const char* name) {
    std::vector<wchar_t> executable(32768);
    const DWORD length = GetModuleFileNameW(nullptr, executable.data(), static_cast<DWORD>(executable.size()));
    if (length == 0 || length >= executable.size())
        throw std::runtime_error("shutdown child: cannot find test executable");
    // The executable is a Windows filename (no quote character), ends in a
    // filename rather than a backslash, and case IDs are fixed ASCII tokens.
    std::wstring command = L"\"" + std::wstring(executable.data(), length) + L"\" --case ";
    for (const char* at = name; *at; ++at) command += static_cast<wchar_t>(*at);
    STARTUPINFOW startup{};
    startup.cb = sizeof(startup);
    startup.dwFlags = STARTF_USESTDHANDLES;
    startup.hStdInput = GetStdHandle(STD_INPUT_HANDLE);
    startup.hStdOutput = GetStdHandle(STD_OUTPUT_HANDLE);
    startup.hStdError = GetStdHandle(STD_ERROR_HANDLE);
    PROCESS_INFORMATION child{};
    if (!CreateProcessW(executable.data(), command.data(), nullptr, nullptr, TRUE, 0,
                        nullptr, nullptr, &startup, &child))
        throw std::runtime_error("shutdown child: CreateProcessW failed for " + std::string(name));
    CloseHandle(child.hThread);
    struct ProcessOwner {
        HANDLE process;
        const char* name;
        void StopAndWait() const {
            if (WaitForSingleObject(process, 0) == WAIT_OBJECT_0) return;
            if (!TerminateProcess(process, 124)) {
                const DWORD error = GetLastError();
                if (WaitForSingleObject(process, 0) == WAIT_OBJECT_0) return;
                std::fprintf(stderr, "FAIL child cleanup case=%s phase=terminate-child error=%lu\n", name, error);
                std::fflush(stderr);
                std::_Exit(125); // Never continue with a possibly live child.
            }
            constexpr DWORD kShutdownChildCleanupGuardMs = 10000;
            const DWORD waited = WaitForSingleObject(process, kShutdownChildCleanupGuardMs);
            if (waited == WAIT_OBJECT_0) return;
            if (waited == WAIT_TIMEOUT)
                std::fprintf(stderr, "TIMEOUT case=%s phase=shutdown-child-cleanup-guard limit_ms=%lu error=0\n",
                             name, kShutdownChildCleanupGuardMs);
            else
                std::fprintf(stderr, "FAIL case=%s phase=shutdown-child-cleanup-guard wait=%lu limit_ms=%lu error=%lu\n",
                             name, waited, kShutdownChildCleanupGuardMs, GetLastError());
            std::fflush(stderr);
            std::_Exit(125);
        }
        ~ProcessOwner() { StopAndWait(); CloseHandle(process); }
    } owner{child.hProcess, name};
    std::fprintf(stderr, "CHILD case=%s pid=%lu\n", name, child.dwProcessId);
    std::fflush(stderr);
    // Secondary total-process guard exceeds the child's 60s phase watchdog.
    constexpr DWORD kShutdownChildProcessGuardMs = 90000;
    const DWORD waited = WaitForSingleObject(owner.process, kShutdownChildProcessGuardMs);
    if (waited == WAIT_TIMEOUT) {
        std::fprintf(stderr, "TIMEOUT case=%s phase=shutdown-child-process-guard limit_ms=%lu\n",
                     name, kShutdownChildProcessGuardMs);
        std::fflush(stderr);
        owner.StopAndWait();
    } else if (waited != WAIT_OBJECT_0) {
        owner.StopAndWait();
        throw std::runtime_error("shutdown child: process wait failed for " + std::string(name));
    }
    DWORD exit_code = 0;
    if (!GetExitCodeProcess(owner.process, &exit_code))
        throw std::runtime_error("shutdown child: cannot read exit code for " + std::string(name));
    std::fprintf(stderr, "CHILD END case=%s pid=%lu exit=%lu\n", name, child.dwProcessId, exit_code);
    std::fflush(stderr);
    return waited == WAIT_TIMEOUT ? 124 : exit_code;
}

// Optional --case control; not part of the normal case count. It proves that
// a watchdog exit and a test failure do not prevent a subsequent child run.
void TestShutdownChildControls() {
    const auto expect = [](const char* name, DWORD expected) {
        const auto actual = RunIsolatedShutdownCase(name);
        if (actual != expected)
            throw std::runtime_error("shutdown child control: " + std::string(name) +
                                     " expected exit=" + std::to_string(expected) +
                                     " actual=" + std::to_string(actual));
    };
    expect("TestFeedPhaseSanitizedVerb", 0);
    expect("PhaseWatchdogStall", 124);
    expect("client-exception", 1);
    expect("TestFeedPhaseSanitizedVerb", 0);
}
#endif

void TestFeedWatch() {
#ifdef _WIN32
    std::size_t failed_children = 0;
#endif
    const auto run = [&](const char* name, auto function) {
#ifdef _WIN32
        if (IsIsolatedShutdownCase(name)) {
            try {
                const auto exit_code = RunIsolatedShutdownCase(name);
                if (exit_code != 0) {
                    ++failed_children;
                    std::cerr << "FAIL " << name << ": child exit=" << exit_code << '\n';
                }
            } catch (const std::exception& error) {
                ++failed_children;
                std::cerr << "FAIL " << name << ": " << error.what() << '\n';
            }
            return;
        }
#endif
        chunkdb::test::FeedPhaseWatchdog group(name);
        function();
    };
    run("TestFeedPhaseSanitizedVerb", TestFeedPhaseSanitizedVerb);
    run("TestFeedIoStopAfterDrain()", [] { TestFeedIoStopAfterDrain(); });
    run("TestStopConnectedIdleClient", TestStopConnectedIdleClient);
    run("TestStopDequeuedClient", TestStopDequeuedClient);
#ifdef _WIN32
    run("TestPolledInputOwnershipWindows", [] { TestPolledInputOwnershipWindows(); });
    run("TestRunErrorPolledInputWindows", [] { TestPolledInputOwnershipWindows(true); });
    run("TestStopPolledPartialInputWindows", TestStopPolledPartialInputWindows);
#endif
    run("TestStopWaitingWorker", TestStopWaitingWorker);
    run("TestUnwatchReleaseBeforeReply<RawClient>(false)", [] { TestUnwatchReleaseBeforeReply<RawClient>(false); });
    run("TestUnwatchRestartsIdleDeadline(false)", [] { TestUnwatchRestartsIdleDeadline(false); });
    run("TestUnwatchRestartsIdleDeadline(true)", [] { TestUnwatchRestartsIdleDeadline(true); });
    run("TestIdleDeadlineDuringSlotSetup", TestIdleDeadlineDuringSlotSetup);
    run("TestUnwatchListsIdle", TestUnwatchListsIdle);
#ifdef CHUNKDB_WITH_OPENSSL
    run("TestUnwatchReleaseBeforeReply<TlsClient>(true)", [] { TestUnwatchReleaseBeforeReply<TlsClient>(true); });
#endif
#ifdef _WIN32
    run("TestLingerFailureFenceFalse", [] { TestLingerFailureFence(false); });
    run("TestLingerFailureFenceTrue", [] { TestLingerFailureFence(true); });
#else
    run("TestLingerFailureFence(false)", [] { TestLingerFailureFence(false); });
    run("TestLingerFailureFence(true)", [] { TestLingerFailureFence(true); });
#endif
    run("TestLingerCancellationDuringLeaseDrain()", [] { TestLingerCancellationDuringLeaseDrain(); });
    run("TestLingerRejectedSubscription()", [] { TestLingerRejectedSubscription(); });
    run("TestWatchLinger<RawClient>(false, false)", [] { TestWatchLinger<RawClient>(false, false); });
    run("TestWatchLinger<RawClient>(false, true)", [] { TestWatchLinger<RawClient>(false, true); });
    run("TestWatchLinger<RawClient>(false, false, true)", [] { TestWatchLinger<RawClient>(false, false, true); });
    run("TestWatchLinger<RawClient>(false, false, false, true)", [] { TestWatchLinger<RawClient>(false, false, false, true); });
    run("TestWatchProtocol<RawClient>(false)", [] { TestWatchProtocol<RawClient>(false); });
    run("TestWatchPipelinedLines<RawClient>(false)", [] { TestWatchPipelinedLines<RawClient>(false); });
    run("TestWatchAreaReplace<RawClient>(false)", [] { TestWatchAreaReplace<RawClient>(false); });
    run("TestWatchNoIdle<RawClient>(false)", [] { TestWatchNoIdle<RawClient>(false); });
    run("TestWatchPositionsAndRights()", [] { TestWatchPositionsAndRights(); });
    run("TestWatchCatalog()", [] { TestWatchCatalog(); });
    run("TestWatchCatalogRights()", [] { TestWatchCatalogRights(); });
    run("TestWatchSlowReader<RawClient>(false)", [] { TestWatchSlowReader<RawClient>(false); });
#ifdef CHUNKDB_WITH_OPENSSL
    run("TestWatchLinger<TlsClient>(true, false)", [] { TestWatchLinger<TlsClient>(true, false); });
    run("TestWatchLinger<TlsClient>(true, true)", [] { TestWatchLinger<TlsClient>(true, true); });
    run("TestWatchLinger<TlsClient>(true, false, true)", [] { TestWatchLinger<TlsClient>(true, false, true); });
    run("TestWatchLinger<TlsClient>(true, false, false, true)", [] { TestWatchLinger<TlsClient>(true, false, false, true); });
    run("TestWatchProtocol<TlsClient>(true)", [] { TestWatchProtocol<TlsClient>(true); });
    run("TestWatchPipelinedLines<TlsClient>(true)", [] { TestWatchPipelinedLines<TlsClient>(true); });
    run("TestWatchAreaReplace<TlsClient>(true)", [] { TestWatchAreaReplace<TlsClient>(true); });
    run("TestWatchNoIdle<TlsClient>(true)", [] { TestWatchNoIdle<TlsClient>(true); });
    run("TestWatchSlowReader<TlsClient>(true)", [] { TestWatchSlowReader<TlsClient>(true); });
    run("TestWatchReplicationTls", [] { TestWatchReplication<TlsClient>(true); });
#endif
    run("TestPublishParameterFraming", TestPublishParameterFraming);
    run("TestWatchReplication()", [] { TestWatchReplication<RawClient>(false); });
#ifdef _WIN32
    if (failed_children != 0)
        throw std::runtime_error("feed watch: " + std::to_string(failed_children) + " isolated shutdown cases failed");
#endif
}

// A PROXY protocol v2 header: `command` 0x21 (PROXY) for a TCP connection
// from `source` (IPv4 or IPv6) port 4321 to the server, or 0x20 (LOCAL);
// `extra` payload bytes stand for TLVs.
std::string ProxyV2Header(const std::string& source, std::uint8_t command = 0x21, std::size_t extra = 0) {
    std::string header("\r\n\r\n\0\r\nQUIT\n", 12);
    header += static_cast<char>(command);
    std::string payload;
    std::array<unsigned char, 16> address{};
    const bool v6 = source.find(':') != std::string::npos;
    if (inet_pton(v6 ? AF_INET6 : AF_INET, source.c_str(), address.data()) != 1) {
        throw std::runtime_error("bad test address " + source);
    }
    const std::size_t size = v6 ? 16U : 4U;
    std::array<unsigned char, 16> destination{};
    destination[size - 1U] = 1;  // ::1 or 0.0.0.1, unused
    payload.append(reinterpret_cast<const char*>(address.data()), size);
    payload.append(reinterpret_cast<const char*>(destination.data()), size);
    payload += std::string("\x10\xe1", 2);  // source port 4321
    payload += std::string("\x10\x92", 2);  // destination port 4242
    payload += std::string(extra, '\x04');
    header += static_cast<char>(v6 ? 0x21 : 0x11);
    header += static_cast<char>((payload.size() >> 8U) & 0xFFU);
    header += static_cast<char>(payload.size() & 0xFFU);
    return header + payload;
}

std::vector<std::uint8_t> Bytes(const std::string& text) { return {text.begin(), text.end()}; }

bool ProxyHeaderRefused(const std::string& header) {
    try {
        (void)chunkdb::proxy_protocol::Parse(Bytes(header));
    } catch (const std::invalid_argument&) {
        return true;
    }
    return false;
}

// The header parser: IPv4, IPv6, LOCAL and an unspecified family, TLVs after
// the addresses, and every malformed form.
void TestProxyProtocolParser() {
    namespace proxy = chunkdb::proxy_protocol;
    const auto v4 = proxy::Parse(Bytes(ProxyV2Header("198.51.100.7")));
    assert(!v4.use_peer && v4.address == "198.51.100.7" && v4.endpoint == "[198.51.100.7]:4321");
    const auto v6 = proxy::Parse(Bytes(ProxyV2Header("2001:db8::5", 0x21, 40)));
    assert(!v6.use_peer && v6.address == "2001:db8::5" && v6.endpoint == "[2001:db8::5]:4321");
    assert(proxy::Parse(Bytes(ProxyV2Header("198.51.100.7", 0x20))).use_peer);
    std::string unspecified = ProxyV2Header("198.51.100.7");
    unspecified[13] = 0x00;
    assert(proxy::Parse(Bytes(unspecified)).use_peer);
    assert(proxy::PayloadLength(Bytes(ProxyV2Header("198.51.100.7"))) == 12U);

    std::string signature = ProxyV2Header("198.51.100.7");
    signature[3] = 'X';
    assert(ProxyHeaderRefused(signature));
    std::string version = ProxyV2Header("198.51.100.7");
    version[12] = 0x11;
    assert(ProxyHeaderRefused(version));
    std::string command = ProxyV2Header("198.51.100.7");
    command[12] = 0x22;
    assert(ProxyHeaderRefused(command));
    std::string udp = ProxyV2Header("198.51.100.7");
    udp[13] = 0x12;
    assert(ProxyHeaderRefused(udp));
    std::string short_v4 = ProxyV2Header("198.51.100.7");
    short_v4[15] = 4;
    assert(ProxyHeaderRefused(short_v4.substr(0, 20)));
    assert(ProxyHeaderRefused(ProxyV2Header("198.51.100.7").substr(0, 20)));
    assert(ProxyHeaderRefused(ProxyV2Header("198.51.100.7", 0x21, proxy::kMaxPayloadBytes)));
    assert(!ProxyHeaderRefused(ProxyV2Header("198.51.100.7", 0x21, proxy::kMaxPayloadBytes - 12U)));
    assert(ProxyHeaderRefused("PROXY TCP4 198.51.100.7 127.0.0.1 4321 4242\r\n"));
}

chunkdb::ServerConfig ProxyServerConfig(bool tls) {
    auto config = BaseServerConfig();
    config.proxy_protocol_v2 = true;
    config.tls_enabled = tls;
    config.worker_threads = 4;
    return config;
}

class ScheduledAuthHook : public chunkdb::FeedDeliveryTestHook {
  public:
    void Run(Point point, std::size_t) override {
        if (point != Point::kAfterAuthReplyScheduled) return;
        { std::lock_guard lock(mutex_); ++scheduled_; }
        changed_.notify_all();
    }
    void Wait(std::size_t count) {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, std::chrono::seconds(5), [&] { return scheduled_ >= count; }));
    }
  private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::size_t scheduled_ = 0U;
};

void TestTabSeparatedScramAndFramingAudit() {
    chunkdb::test::ScopedTempDir directory("chunkdb-hello-tab-audit");
    const auto audit_path = directory.path() / "audit.jsonl";
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true};
    engine_cfg.audit = std::make_shared<chunkdb::AuditLog>(audit_path);
    ServerHarness harness("hello-tab-audit", BaseStoreConfig(), engine_cfg, BaseServerConfig());

    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(5));
    const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
    const std::string hello = "\tHELLO\t3\tUSER\t" + std::string(kAdminUser) + "\t$1";
    client.SendBytes(chunkdb::test::LineWithFrame(hello + "\tWITH\tclient_name\t=\t'tab-client'", login.first));
    const auto first = client.ReadLine();
    assert(first.starts_with("+SCRAM "));
    auto auth = chunkdb::test::AuthBytes(login, kAdminPassword, first);
    auth.bytes[4] = '\t';
    client.SendBytes(auth.bytes);
    const auto fields = ReadHelloReply(client);
    assert(fields.at("protocol") == "3" && fields.at("server_signature") == auth.server_signature);
    client.SendLine("PING");
    assert(client.ReadLine() == "+PONG\r\n");

    RawClient rejected("127.0.0.1", harness.port);
    rejected.SetReadDeadline(std::chrono::seconds(5));
    const auto next = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
    const std::string oversized_tag(257U, 'x');
    rejected.SendBytes(chunkdb::test::LineWithFrame(hello + "\tWITH\tdefault_tag\t=\t$2", next.first) +
                       "$257\r\n" + oversized_tag + "\r\n");
    assert(rejected.ReadLine().starts_with("-ERR INVALID_ARGUMENT reason=option_value"));

    RawClient malformed("127.0.0.1", harness.port);
    malformed.SetReadDeadline(std::chrono::seconds(5));
    malformed.SendBytes(chunkdb::test::LineWithFrame("HELLO 3 USER admin! $1", next.first));
    assert(malformed.ReadLine().starts_with("-ERR SYNTAX "));
    malformed.SendBytes(chunkdb::test::LineWithFrame("HELLO 3 USER admin$1 WITH statement_timeout_ms = -1", next.first));
    assert(malformed.ReadLine().starts_with("-ERR SYNTAX "));

    RawClient terminal_hello("127.0.0.1", harness.port);
    terminal_hello.SetReadDeadline(std::chrono::seconds(5));
    terminal_hello.SendBytes(chunkdb::test::LineWithFrame(hello + " WITH default_tag = $2", next.first) +
                             "$1048577\r\n");
    assert(terminal_hello.ReadLine() ==
           "-ERR PROTOCOL reason=parameter_framing unparsed parameter bytes exceed the configured limit\r\n");
    assert(terminal_hello.WaitForClose(std::chrono::seconds(5)));

    RawClient terminal_auth("127.0.0.1", harness.port);
    terminal_auth.SetReadDeadline(std::chrono::seconds(5));
    terminal_auth.SendBytes(chunkdb::test::LineWithFrame(hello, next.first));
    assert(terminal_auth.ReadLine().starts_with("+SCRAM "));
    terminal_auth.SendBytes("AUTH\t$1\r\n$1025\r\n");
    assert(terminal_auth.ReadLine() ==
           "-ERR PROTOCOL reason=parameter_frame_limit $1 is longer than its column holds (1024 bytes)\r\n");
    assert(terminal_auth.WaitForClose(std::chrono::seconds(5)));

    engine_cfg.audit->DrainPendingForTests();
    std::ifstream audit(audit_path);
    std::string success, extra;
    assert(std::getline(audit, success));
    assert(success.find("\"event\":\"login\"") != std::string::npos &&
           success.find("\"ok\":true") != std::string::npos);
    const auto check_failure = [&](const char* code, const char* user, const char* reason) {
        std::string failure;
        assert(std::getline(audit, failure));
        assert(failure.find("\"event\":\"login\"") != std::string::npos &&
               failure.find("\"ok\":false") != std::string::npos &&
               failure.find(std::string("\"error_code\":\"") + code + "\"") != std::string::npos &&
               failure.find(std::string("\"user\":\"") + user + "\"") != std::string::npos &&
               failure.find(std::string("\"reason\":\"") + reason + "\"") != std::string::npos);
        assert(failure.find(next.first) == std::string::npos && failure.find(oversized_tag) == std::string::npos);
    };
    check_failure("INVALID_ARGUMENT", "admin", "invalid_login");
    check_failure("SYNTAX", "", "invalid_user_name");
    check_failure("SYNTAX", "", "invalid_user_name");
    check_failure("PROTOCOL", "admin", "invalid_login");
    check_failure("PROTOCOL", "admin", "invalid_login");
    assert(!std::getline(audit, extra));
}

std::string ReadText(const std::filesystem::path& path);

void TestStalledAuthFrameIsAudited() {
    chunkdb::test::ScopedTempDir directory("chunkdb-stalled-auth-audit");
    const auto path = directory.path() / "audit.jsonl";
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true};
    engine_cfg.audit = std::make_shared<chunkdb::AuditLog>(path);
    auto config = BaseServerConfig();
    config.client_io_timeout_ms = 2000U;
    ServerHarness harness("stalled-auth-audit", BaseStoreConfig(), engine_cfg, config);
    RawClient client("127.0.0.1", harness.port);
    client.SetReadDeadline(std::chrono::seconds(8));
    const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
    client.SendBytes(chunkdb::test::HelloUserBytes(login, kAdminUser));
    assert(client.ReadLine().starts_with("+SCRAM "));
    client.SendBytes("AUTH $1\r\n$8\r\npart");
    assert(client.ReadLine() == "-ERR PROTOCOL reason=hello_timeout HELLO 3 was not completed within the I/O timeout\r\n");
    assert(client.WaitForClose(std::chrono::seconds(5)));
    engine_cfg.audit->DrainPendingForTests();
    const auto audit = ReadText(path);
    assert(audit.find("\"event\":\"login\",\"user\":\"admin\"") != std::string::npos);
    assert(audit.find("\"ok\":false,\"error_code\":\"PROTOCOL\",\"reason\":\"invalid_login\"") != std::string::npos);
}

void TestBlockedAuditDoesNotBlockTransport() {
    chunkdb::test::ScopedTempDir directory("chunkdb-blocked-audit");
    const auto path = directory.path() / "audit.jsonl";
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true};
    engine_cfg.audit = std::make_shared<chunkdb::AuditLog>(path);
    ServerHarness harness("blocked-audit", BaseStoreConfig(), engine_cfg, BaseServerConfig());
    RawClient admin("127.0.0.1", harness.port);
    admin.SetReadDeadline(std::chrono::seconds(5));
    admin.Login();
    engine_cfg.audit->DrainPendingForTests();

    std::mutex mutex;
    std::condition_variable changed;
    bool blocked = false;
    bool released = false;
    const std::function<void()> hook = [&] {
        std::unique_lock lock(mutex);
        blocked = true;
        changed.notify_all();
        changed.wait(lock, [&] { return released; });
    };
    engine_cfg.audit->SetBeforeWriteHookForTests(&hook);
    admin.SendLine("CREATE TABLE audited (kind u8)");
    {
        std::unique_lock lock(mutex);
        assert(changed.wait_for(lock, std::chrono::seconds(5), [&] { return blocked; }));
    }
    RawClient malformed("127.0.0.1", harness.port);
    malformed.SetReadDeadline(std::chrono::seconds(5));
    const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
    malformed.SendBytes(chunkdb::test::LineWithFrame("HELLO 3 USER admin $1 WITH default_tag = $2", login.first) +
                        "$1048577\r\n");
    std::string rejected, created, pong;
    const bool rejected_before_release = malformed.ReadLineWithin(std::chrono::seconds(5), &rejected);
    const bool created_before_release = rejected_before_release && admin.ReadLineWithin(std::chrono::seconds(5), &created);
    bool pong_before_release = false;
    if (created_before_release) {
        admin.SendLine("PING");
        pong_before_release = admin.ReadLineWithin(std::chrono::seconds(5), &pong);
    }
    {
        std::lock_guard lock(mutex);
        released = true;
    }
    changed.notify_all();
    engine_cfg.audit->DrainPendingForTests();
    engine_cfg.audit->SetBeforeWriteHookForTests(nullptr);
    assert(rejected_before_release && rejected.starts_with("-ERR PROTOCOL "));
    assert(created_before_release && created == "+OK\r\n");
    assert(pong_before_release && pong == "+PONG\r\n");
    const auto audit = ReadText(path);
    assert(audit.find("\"event\":\"create_table\"") != std::string::npos);
    assert(audit.find("\"error_code\":\"PROTOCOL\",\"reason\":\"invalid_login\"") != std::string::npos);
}

void TestDelayedAuthRepliesDoNotOccupyWorkers() {
    ScheduledAuthHook hook;
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    engine_cfg.max_auth_failures_per_ip = 1;
    engine_cfg.auth_failure_delay_ms = 20000;
    engine_cfg.auth_failure_ban_ms = 20000;
    auto server_cfg = ProxyServerConfig(false);
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 30000;
    ServerHarness harness("scheduled-auth", BaseStoreConfig(), engine_cfg, server_cfg);
    {
        // A listening socket can precede transport publication during startup.
        // Complete a separate login before installing the transport observer.
        RawClient ready("127.0.0.1", harness.port);
        ready.SetReadDeadline(std::chrono::seconds(5));
        ready.SendBytes(ProxyV2Header("192.0.2.250"));
        ready.Login();
    }
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);
    std::vector<std::unique_ptr<RawClient>> rejected;
    for (std::size_t i = 0U; i < 8U; ++i) {
        auto client = std::make_unique<RawClient>("127.0.0.1", harness.port);
        client->SetReadDeadline(std::chrono::seconds(5));
        client->SendBytes(ProxyV2Header("198.51.100." + std::to_string(i + 1U)));
        const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
        client->SendBytes(chunkdb::test::HelloUserBytes(login, kAdminUser));
        const auto challenge = client->ReadLine();
        assert(challenge.starts_with("+SCRAM "));
        client->SendBytes(chunkdb::test::WrongAuthBytes(challenge));
        hook.Wait(i + 1U);
        rejected.push_back(std::move(client));
    }
    RawClient banned("127.0.0.1", harness.port);
    const auto banned_login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
    banned.SendBytes(ProxyV2Header("198.51.100.1") + chunkdb::test::HelloUserBytes(banned_login, kAdminUser));
    hook.Wait(9U);
    RawClient accepted("127.0.0.1", harness.port);
    accepted.SetReadDeadline(std::chrono::seconds(5));
    accepted.SendBytes(ProxyV2Header("203.0.113.20"));
    accepted.Login();
    accepted.SendLine("PING");
    assert(accepted.ReadLine() == "+PONG\r\n");
}

// A login failure or ban reply held back past the HELLO deadline by
// --auth-failure-delay-ms is still written, then the connection closes.
void TestDelayedAuthReplyOutlivesHelloDeadline() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    engine_cfg.max_auth_failures_per_ip = 1;
    engine_cfg.auth_failure_delay_ms = 1500;
    engine_cfg.auth_failure_ban_ms = 60000;
    auto server_cfg = BaseServerConfig();
    server_cfg.client_io_timeout_ms = 1000;
    ServerHarness harness("delayed-auth-deadline", BaseStoreConfig(), engine_cfg, server_cfg);
    {
        RawClient ready("127.0.0.1", harness.port);
        ready.SetReadDeadline(std::chrono::seconds(5));
        ready.Login();
    }
    RawClient failing("127.0.0.1", harness.port);
    failing.SetReadDeadline(std::chrono::seconds(5));
    const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
    failing.SendBytes(chunkdb::test::HelloUserBytes(login, kAdminUser));
    const auto challenge = failing.ReadLine();
    assert(challenge.starts_with("+SCRAM "));
    failing.SendBytes(chunkdb::test::WrongAuthBytes(challenge));
    assert(failing.ReadLine().starts_with("-ERR AUTH_FAILED "));
    assert(failing.WaitForClose(std::chrono::seconds(5)));
    RawClient banned("127.0.0.1", harness.port);
    banned.SetReadDeadline(std::chrono::seconds(5));
    const auto banned_login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
    banned.SendBytes(chunkdb::test::HelloUserBytes(banned_login, kAdminUser));
    assert(banned.ReadLine().starts_with("-ERR RATE_LIMITED reason=auth_ban retry_after_ms="));
    assert(banned.WaitForClose(std::chrono::seconds(5)));
}

// A sustained stream of failed logins from several sources, each failure or
// ban reply held back by the failed-login delay, runs beside logged-in
// clients on one worker. Every request of those clients is answered within a
// bound far below the delay, between every two failures, while every held
// reply is still pending.
void TestFailedLoginStreamBesideGoodClients() {
    ScheduledAuthHook hook;
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    engine_cfg.max_auth_failures_per_ip = 1;
    engine_cfg.auth_failure_delay_ms = 60000;
    engine_cfg.auth_failure_ban_ms = 60000;
    auto server_cfg = ProxyServerConfig(false);
    server_cfg.worker_threads = 1;
    server_cfg.client_io_timeout_ms = 30000;
    ServerHarness harness("failed-login-stream", BaseStoreConfig(), engine_cfg, server_cfg);
    constexpr std::size_t kGoodClients = 4U, kSources = 4U, kAttempts = 6U, kRequestsPerRound = 16U;
    constexpr std::size_t kMinRequests = 200U;
    constexpr auto kBound = std::chrono::milliseconds(5000);
    std::vector<std::unique_ptr<RawClient>> good;
    for (std::size_t i = 0U; i < kGoodClients; ++i) {
        good.push_back(std::make_unique<RawClient>("127.0.0.1", harness.port));
        good.back()->SetReadDeadline(std::chrono::seconds(60));
        good.back()->SendBytes(ProxyV2Header("203.0.113." + std::to_string(i + 1U)));
        good.back()->Login();
    }
    chunkdb::FeedDeliveryTestAccess::SetObserverHook(*harness.server, &hook);

    std::mutex progress_mutex;
    std::condition_variable progress_changed;
    std::size_t answered = 0U;
    bool stream_done = false;
    std::atomic<bool> failed{false};
    std::string first_error;
    const auto fail = [&](const std::string& error) {
        std::lock_guard lock(progress_mutex);
        if (first_error.empty()) first_error = error;
        failed.store(true);
        progress_changed.notify_all();
    };
    std::vector<std::thread> threads;
    for (std::size_t i = 0U; i < kGoodClients; ++i) {
        threads.emplace_back([&, i] {
            try {
                auto& client = *good[i];
                const auto x = std::to_string(i);
                for (std::size_t n = 0U; !failed.load(); ++n) {
                    {
                        std::lock_guard lock(progress_mutex);
                        if (stream_done && n >= kMinRequests) return;
                    }
                    const auto bits = n % 2U == 0U ? std::string("1000") : std::string("0100");
                    const std::array<std::pair<std::string, std::string>, 3> requests{{
                        {"SET BLOCK " + x + " 0 IN default bits = b'" + bits + "'", ":"},
                        {"GET BLOCK " + x + " 0 FROM default", BitsReply(bits == "1000" ? "\x01" : "\x02")},
                        {"PING", "+PONG\r\n"}}};
                    for (const auto& [request, expected] : requests) {
                        const auto sent = Clock::now();
                        client.SendLine(request);
                        std::string reply;
                        if (!client.ReadLineWithin(kBound, &reply)) {
                            fail("no reply within the bound to " + request);
                            return;
                        }
                        if (reply.starts_with('*')) {
                            std::string rest;
                            if (!client.ReadLineWithin(kBound, &rest) || !client.ReadLineWithin(kBound, &reply)) {
                                fail("incomplete reply to " + request);
                                return;
                            }
                            reply = "*1\r\n" + rest + reply;
                        }
                        if (expected == ":" ? !reply.starts_with(':') : reply != expected) {
                            fail("unexpected reply to " + request + ": " + reply);
                            return;
                        }
                        if (Clock::now() - sent >= kBound) {
                            fail("reply past the bound to " + request);
                            return;
                        }
                    }
                    {
                        std::lock_guard lock(progress_mutex);
                        answered += requests.size();
                    }
                    progress_changed.notify_all();
                }
            } catch (const std::exception& error) {
                fail(std::string("logged-in client: ") + error.what());
            }
        });
    }

    // Per source, the first login fails and bans the source; the later ones
    // receive the ban reply. Each reply is held for the whole test.
    std::vector<std::unique_ptr<RawClient>> rejected;
    std::size_t scheduled = 0U;
    try {
        for (std::size_t attempt = 0U; attempt < kAttempts && !failed.load(); ++attempt) {
            for (std::size_t source = 0U; source < kSources && !failed.load(); ++source) {
                auto client = std::make_unique<RawClient>("127.0.0.1", harness.port);
                client->SetReadDeadline(std::chrono::seconds(10));
                const auto login = chunkdb::scram::StartClientLogin(kAdminUser, chunkdb::scram::NewNonce());
                client->SendBytes(ProxyV2Header("198.51.100." + std::to_string(source + 1U)) +
                    chunkdb::test::HelloUserBytes(login, kAdminUser));
                if (attempt == 0U) {
                    const auto challenge = client->ReadLine();
                    assert(challenge.starts_with("+SCRAM "));
                    client->SendBytes(chunkdb::test::WrongAuthBytes(challenge));
                }
                hook.Wait(++scheduled);
                rejected.push_back(std::move(client));
                // The logged-in clients make progress before the next failure.
                std::size_t before = 0U;
                {
                    std::lock_guard lock(progress_mutex);
                    before = answered;
                }
                std::unique_lock lock(progress_mutex);
                if (!progress_changed.wait_for(lock, std::chrono::seconds(30),
                        [&] { return failed.load() || answered >= before + kRequestsPerRound; })) {
                    if (first_error.empty()) first_error = "no progress beside held login replies";
                    failed.store(true);
                }
            }
        }
    } catch (const std::exception& error) {
        fail(std::string("failed-login stream: ") + error.what());
    }
    {
        std::lock_guard lock(progress_mutex);
        stream_done = true;
    }
    progress_changed.notify_all();
    for (auto& thread : threads) thread.join();
    if (!first_error.empty()) throw std::runtime_error(first_error);
    assert(scheduled == kSources * kAttempts && answered >= kGoodClients * kMinRequests);
    // The first and the last held replies are both still pending.
    std::string held;
    assert(!rejected.front()->ReadLineWithin(std::chrono::milliseconds(1), &held));
    assert(!rejected.back()->ReadLineWithin(std::chrono::milliseconds(1), &held));
}

std::string ReadText(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

// With --proxy-protocol v2 the header's source address is the client's for
// login bans, the per-address handshake limit and the audit log, over IPv4,
// IPv6 and LOCAL headers.
void TestProxyProtocolSourceAddress() {
    const auto audit_path = TempDataDir("proxy-audit") / "audit.log";
    std::filesystem::create_directories(audit_path.parent_path());
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    engine_cfg.max_auth_failures_per_ip = 2;
    engine_cfg.auth_failure_ban_ms = 60000;
    engine_cfg.auth_failure_delay_ms = 0;
    engine_cfg.audit = std::make_shared<chunkdb::AuditLog>(audit_path);
    auto server_cfg = ProxyServerConfig(false);
    // Two, not one: while a header is read the connection also holds a slot
    // for the socket's peer, 127.0.0.1 here, and the startup probe may still
    // hold one.
    server_cfg.max_handshakes_per_ip = 2;
    {
        ServerHarness harness("proxy-source", BaseStoreConfig(), engine_cfg, server_cfg);
        {
            RawClient failing("127.0.0.1", harness.port);
            failing.SendBytes(ProxyV2Header("198.51.100.7"));
            const auto first_failure = FailedLoginReply(failing, kAdminUser, "wrong-1");
            if (!first_failure.starts_with("-ERR AUTH_FAILED")) std::cerr << "unexpected login refusal: " << first_failure;
            assert(first_failure.rfind("-ERR AUTH_FAILED", 0) == 0);
            assert(FailedLoginReply(failing, kAdminUser, "wrong-2").rfind("-ERR AUTH_FAILED", 0) == 0);
        }
        {
            RawClient banned("127.0.0.1", harness.port);
            banned.SendBytes(ProxyV2Header("198.51.100.7"));
            assert(LoginReply(banned, kAdminUser, kAdminPassword).find("temporary auth ban") != std::string::npos);
        }
        for (const auto& source : {std::string("198.51.100.8"), std::string("2001:db8::5")}) {
            RawClient other("127.0.0.1", harness.port);
            other.SendBytes(ProxyV2Header(source));
            other.Login();
            other.SendLine("PING");
            assert(other.ReadLine() == "+PONG\r\n");
        }
        {
            // A LOCAL header (the proxy's own check) keeps the socket's peer.
            RawClient local("127.0.0.1", harness.port);
            local.SendBytes(ProxyV2Header("198.51.100.7", 0x20));
            local.Login();
        }
        // Two connections before HELLO per carried source address.
        const auto wait_for_handshakes = [&](const std::string& source, std::size_t count) {
            const auto deadline = Clock::now() + std::chrono::seconds(5);
            while (harness.server->HandshakesInProgressForTests(source) != count) {
                assert(Clock::now() < deadline);
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        };
        RawClient holding("127.0.0.1", harness.port);
        holding.SendBytes(ProxyV2Header("203.0.113.1"));
        wait_for_handshakes("203.0.113.1", 1);
        RawClient holding_second("127.0.0.1", harness.port);
        holding_second.SendBytes(ProxyV2Header("203.0.113.1"));
        wait_for_handshakes("203.0.113.1", 2);
        {
            RawClient busy("127.0.0.1", harness.port);
            busy.SendBytes(ProxyV2Header("203.0.113.1"));
            std::string reply;
            assert(busy.ReadLineWithin(std::chrono::milliseconds(3000), &reply));
            assert(reply == "-ERR BUSY reason=handshake_limit too many connections before HELLO from this address\r\n");
        }
        RawClient elsewhere("127.0.0.1", harness.port);
        elsewhere.SendBytes(ProxyV2Header("203.0.113.2"));
        elsewhere.Login();
    }
    engine_cfg.audit->DrainPendingForTests();
    const auto audit = ReadText(audit_path);
    const auto has = [&](const std::string& peer, const std::string& outcome) {
        for (std::size_t at = 0; (at = audit.find("\"peer\":\"" + peer + "\"", at)) != std::string::npos; ++at) {
            const auto begin = audit.rfind('{', at);
            const auto end = audit.find('}', at);
            if (audit.substr(begin, end - begin).find(outcome) != std::string::npos) return true;
        }
        return false;
    };
    assert(has("198.51.100.7", "\"reason\":\"wrong_password\""));
    assert(has("198.51.100.7", "\"reason\":\"banned\""));
    assert(has("198.51.100.8", "\"ok\":true"));
    assert(has("2001:db8::5", "\"ok\":true"));
    assert(has("127.0.0.1", "\"ok\":true"));
    assert(has("203.0.113.2", "\"ok\":true"));
    RemoveAllWithRetry(audit_path.parent_path());
}

// Absent, malformed, oversized and truncated headers close the connection
// without a reply, and the server keeps serving.
void TestProxyProtocolRefusesBadHeaders() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    auto server_cfg = ProxyServerConfig(false);
    server_cfg.client_io_timeout_ms = 500;
    ServerHarness harness("proxy-refused", BaseStoreConfig(), engine_cfg, server_cfg);
    std::string bad_signature = ProxyV2Header("198.51.100.7");
    bad_signature[0] = 'H';
    std::string version_one = ProxyV2Header("198.51.100.7");
    version_one[12] = 0x11;
    std::string oversized = ProxyV2Header("198.51.100.7");
    oversized[14] = 0x08;  // 2048 + 12 bytes announced
    for (const std::string& bytes : {std::string("HELLO 3\r\nPING\r\n"), bad_signature, version_one, oversized,
                                     std::string("PROXY TCP4 198.51.100.7 127.0.0.1 4321 4242\r\nHELLO 3\r\n"),
                                     ProxyV2Header("198.51.100.7").substr(0, 10),
                                     ProxyV2Header("198.51.100.7").substr(0, 20)}) {
        RawClient client("127.0.0.1", harness.port);
        client.SendBytes(bytes);
        assert(client.WaitForClose(std::chrono::seconds(5)));
        assert(client.Received().empty());
    }
    RawClient good("127.0.0.1", harness.port);
    good.SendBytes(ProxyV2Header("198.51.100.7") + "HELLO 3\r\nPING\r\n");
    assert(ReadHelloReply(good).at("protocol") == "3");
    assert(good.ReadLine() == "+PONG\r\n");
}

// Without --proxy-protocol v2 a header is never read as one: it reaches the
// server as protocol bytes, which it refuses.
void TestProxyProtocolOffIgnoresHeaders() {
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5};
    ServerHarness harness("proxy-off", BaseStoreConfig(), engine_cfg, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.SendBytes(ProxyV2Header("198.51.100.7") + "HELLO 3\r\n");
    std::string reply;
    assert(client.ReadLineWithin(std::chrono::milliseconds(3000), &reply));
    assert(reply.rfind("-ERR ", 0) == 0);
    assert(client.WaitForClose(std::chrono::seconds(5)));
}

#ifdef CHUNKDB_WITH_OPENSSL
// Over TLS the header comes before the handshake; a client without one
// cannot complete the handshake.
void TestProxyProtocolOverTls() {
    const auto audit_path = TempDataDir("proxy-tls-audit") / "audit.log";
    std::filesystem::create_directories(audit_path.parent_path());
    auto engine_cfg = chunkdb::EngineConfig{.require_auth = true, .max_auth_failures = 5};
    engine_cfg.audit = std::make_shared<chunkdb::AuditLog>(audit_path);
    auto server_cfg = ProxyServerConfig(true);
    server_cfg.client_io_timeout_ms = 2000;
    {
        ServerHarness harness("proxy-tls", BaseStoreConfig(), engine_cfg, server_cfg);
        for (const auto& source : {std::string("198.51.100.9"), std::string("2001:db8::9")}) {
            TlsClient client("127.0.0.1", harness.port, 0, ProxyV2Header(source));
            client.Login();
            client.SendLine("PING");
            assert(client.ReadLine() == "+PONG\r\n");
        }
        {
            // A slow header, then a slow handshake: each within the timeout,
            // both together longer, since the handshake has an interval of its own.
            TlsClient slow("127.0.0.1", harness.port, 0, ProxyV2Header("198.51.100.10"), {},
                std::chrono::milliseconds(server_cfg.client_io_timeout_ms * 6 / 10));
            slow.Login();
            slow.SendLine("PING");
            assert(slow.ReadLine() == "+PONG\r\n");
        }
        bool refused = false;
        try {
            TlsClient missing("127.0.0.1", harness.port);
        } catch (const std::runtime_error&) {
            refused = true;
        }
        assert(refused);
    }
    engine_cfg.audit->DrainPendingForTests();
    const auto audit = ReadText(audit_path);
    assert(audit.find("\"peer\":\"198.51.100.9\",\"ok\":true") != std::string::npos);
    assert(audit.find("\"peer\":\"2001:db8::9\",\"ok\":true") != std::string::npos);
    RemoveAllWithRetry(audit_path.parent_path());
}
#endif

// RELOAD TLS on a server without a TLS listener is refused.
void TestReloadTlsWithoutTls() {
    ServerHarness harness("reload-tls-plain", BaseStoreConfig(),
                          chunkdb::EngineConfig{.require_auth = false, .max_auth_failures = 5}, BaseServerConfig());
    RawClient client("127.0.0.1", harness.port);
    client.Hello();
    client.SendLine("RELOAD TLS");
    assert(client.ReadLine() == "-ERR INVALID_ARGUMENT reason=invalid_argument this server has no TLS listener to reload\r\n");
    client.SendLine("RELOAD");
    assert(client.ReadLine().rfind("-ERR SYNTAX", 0) == 0);
}

int main(int argc, char** argv) {
    chunkdb::test::FeedPhaseWatchdog::SuppressWindowsDialogs();
#ifdef _WIN32
    (void)EnsureWinsockRuntime();
#else
    (void)signal(SIGPIPE, SIG_IGN);
#endif
    std::string_view selected;
    bool feed_watch = false;
    bool quick_start_errors = false;
    for (int argument = 1; argument < argc; ++argument) {
        const std::string_view option(argv[argument]);
        if (option == "--feed-watch") feed_watch = true;
        else if (option == "--quick-start-errors") quick_start_errors = true;
        else if (option == "--case" && argument + 1 < argc) selected = argv[++argument];
        else { std::cerr << "unknown test option: " << option << '\n'; return 2; }
    }
    if (selected == "PhaseWatchdogStall") chunkdb::test::FeedPhaseWatchdog::StalledControl();
    std::size_t passed = 0, total = 0;
    const auto run = [&](const char* name, auto function) {
        if (!selected.empty() && selected != name) return;
        ++total;
        std::optional<chunkdb::test::FeedPhaseWatchdog> watchdog;
#ifdef _WIN32
        const bool isolated = selected.empty() && IsIsolatedShutdownCase(name);
#else
        constexpr bool isolated = false;
#endif
        if (std::string_view(name) != "TestFeedWatch" && !isolated) watchdog.emplace(name);
        std::cerr << "RUN " << name << '\n';
        try {
#ifdef _WIN32
            if (isolated) {
                const auto exit_code = RunIsolatedShutdownCase(name);
                if (exit_code != 0)
                    throw std::runtime_error("isolated shutdown child exit=" + std::to_string(exit_code));
            } else
#endif
            function();
            RethrowBackgroundServerError();
            ++passed;
            std::cerr << "PASS " << name << '\n';
        } catch (const std::exception& error) {
            std::cerr << "FAIL " << name << ": " << error.what() << '\n';
            if (background_server_error) {
                try { RethrowBackgroundServerError(); }
                catch (const std::exception& background) {
                    std::cerr << "background server: " << background.what() << '\n';
                }
            }
        }
    };
    if (feed_watch) run("TestFeedWatch", TestFeedWatch);
    else if (quick_start_errors) {
        run("TestAuthAndSetGet", TestAuthAndSetGet);
        run("TestErrorLineOnListenFailure", TestErrorLineOnListenFailure);
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestTlsConfigurationErrors", TestTlsConfigurationErrors);
        run("TestLoginOverTls", TestLoginOverTls);
#endif
    } else {
#ifdef _WIN32
        if (selected == "ShutdownChildControls") run("ShutdownChildControls", TestShutdownChildControls);
#endif
        if (selected == "client-exception") run("client-exception", [] {
            ServerHarness harness("client-exception", BaseStoreConfig(),
                chunkdb::EngineConfig{.require_auth = false}, BaseServerConfig());
            RawClient client("127.0.0.1", harness.port);
            client.Hello();
            client.Disconnect();
            (void)client.ReadBulkText();
        });
        run("TestFeedPhaseSanitizedVerb", TestFeedPhaseSanitizedVerb);
        run("TestFeedIoStopAfterDrain", TestFeedIoStopAfterDrain);
        run("TestStopConnectedIdleClient", TestStopConnectedIdleClient);
        run("TestStopDequeuedClient", TestStopDequeuedClient);
#ifdef _WIN32
        run("TestPolledInputOwnershipWindows", [] { TestPolledInputOwnershipWindows(); });
        run("TestRunErrorPolledInputWindows", [] { TestPolledInputOwnershipWindows(true); });
        run("TestStopPolledPartialInputWindows", TestStopPolledPartialInputWindows);
#endif
        run("TestStopWaitingWorker", TestStopWaitingWorker);
        run("TestLingerFailureFenceFalse", [] { TestLingerFailureFence(false); });
        run("TestLingerFailureFenceTrue", [] { TestLingerFailureFence(true); });
        run("TestUnwatchReleaseBeforeReply", [] { TestUnwatchReleaseBeforeReply<RawClient>(false); });
        run("TestUnwatchRestartsIdleDeadline", [] { TestUnwatchRestartsIdleDeadline(false); });
        run("TestUnwatchRestartsIdleDeadlineSlot", [] { TestUnwatchRestartsIdleDeadline(true); });
        run("TestIdleDeadlineDuringSlotSetup", TestIdleDeadlineDuringSlotSetup);
        run("TestUnwatchListsIdle", TestUnwatchListsIdle);
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestUnwatchReleaseBeforeReplyTls", [] { TestUnwatchReleaseBeforeReply<TlsClient>(true); });
#endif
        run("TestWatchDefaultProgress", [] { TestWatchDefaultProgress<RawClient>(false); });
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestWatchDefaultProgressTls", [] { TestWatchDefaultProgress<TlsClient>(true); });
#endif
        run("TestPing", TestPing);
        run("TestIdleConnectionsReleaseWorker", [] { TestIdleConnectionsReleaseWorker<RawClient>(false); });
        run("TestIdleDispatchFailureClosesItsConnection", TestIdleDispatchFailureClosesItsConnection);
        run("TestClientReadFailureClosesItsConnection", TestClientReadFailureClosesItsConnection);
        run("TestIdleDispatchRespectsQueueCredit", TestIdleDispatchRespectsQueueCredit);
        run("TestRequestTimingInputOwners", TestRequestTimingInputOwners);
        run("TestKillClosesParkedConnection", TestKillClosesParkedConnection);
        run("TestIdleHandoffKeepsIdleDeadline", TestIdleHandoffKeepsIdleDeadline);
        run("TestRegisteredIdleDeadlineRejectsLateWrite", TestRegisteredIdleDeadlineRejectsLateWrite);
        run("TestStopClosesParkedConnection", TestStopClosesParkedConnection);
        run("TestStopDuringPooledWalBarrier", TestStopDuringPooledWalBarrier);
        run("TestQueuedRequestDuringIdleHandoff", TestQueuedRequestDuringIdleHandoff);
        run("TestKillDuringIdleHandoff", TestKillDuringIdleHandoff);
        run("TestStopDuringIdleHandoff", TestStopDuringIdleHandoff);
        run("TestRequestAtIdleDeadlineIsServed", TestRequestAtIdleDeadlineIsServed);
        run("TestCancelStatementAfterIdleHandoff", TestCancelStatementAfterIdleHandoff);
        run("TestIdleHandoffReturnsKeptCredits", TestIdleHandoffReturnsKeptCredits);
        run("TestIdleConnectionsHoldNoLineCredit", TestIdleConnectionsHoldNoLineCredit);
#ifndef _WIN32
        run("TestPartialInputExpiresAfterIdleHandoff", TestPartialInputExpiresAfterIdleHandoff);
        run("TestQueuedRequestTakesWorkerAfterReceive", TestQueuedRequestTakesWorkerAfterReceive);
        run("TestKillDuringWorkerReceive", TestKillDuringWorkerReceive);
        run("TestStopDuringWorkerReceive", TestStopDuringWorkerReceive);
        run("TestHandedBackSocketIsNonblocking", TestHandedBackSocketIsNonblocking);
        run("TestRetainedWorkerSendUsesDontWait", TestRetainedWorkerSendUsesDontWait);
#endif
        run("TestStalledReplyReleasesWorker", [] { TestStalledReplyReleasesWorker<RawClient>(false); });
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestStalledTlsReplyReleasesWorker", [] { TestStalledReplyReleasesWorker<TlsClient>(true); });
#endif
        run("TestRefusedDispatchWakesAfterPop", TestRefusedDispatchWakesAfterPop);
        run("TestQueuedCancellationConsumesUserRate", TestQueuedCancellationConsumesUserRate);
        run("TestConnectionListingTrimsStatementWhitespace", TestConnectionListingTrimsStatementWhitespace);
        run("TestKillQueuedWriteReplies", TestKillQueuedWriteReplies);
        run("TestKillRunningWriteReplies", TestKillRunningWriteReplies);
        run("TestMonitorListsConnectionsWithoutControl", TestMonitorListsConnectionsWithoutControl);
        run("TestStopPublicationGapClosesQueuedOwner", TestStopPublicationGapClosesQueuedOwner);
        run("TestStopPeerClosePrecedesQueuedOwnerRelease", TestStopPeerClosePrecedesQueuedOwnerRelease);
        run("TestRawClientCloseChecksReceiveErrors", TestRawClientCloseChecksReceiveErrors);
        run("TestOrdinaryWatchRateRepliesAreBounded", TestOrdinaryWatchRateRepliesAreBounded);
        run("TestExpiredQueueRetainsTransportOwner", TestExpiredQueueRetainsTransportOwner);
        run("TestStopDoesNotCloseQueuedReplyOwner", TestStopDoesNotCloseQueuedReplyOwner);
        run("TestBufferedRequestsRetainWorker", TestBufferedRequestsRetainWorker);
        run("TestOnlineIndexBuildLeavesSingleWorkerAvailable", TestOnlineIndexBuildLeavesSingleWorkerAvailable);
        run("TestKilledBufferedStatementCannotPublish", TestKilledBufferedStatementCannotPublish);
        run("TestProgressiveChunkReplyOwnsSnapshot", [] { TestProgressiveReplyOwnsSnapshot<RawClient>(false, false); });
        run("TestProgressiveAreaReplyOwnsSnapshot", [] { TestProgressiveReplyOwnsSnapshot<RawClient>(false, true); });
        run("TestKillReadReplyReleasesCredit", [] { TestKillReadReplyReleasesCredit<RawClient>(false); });
        run("TestHelloIndependentOfStatementWorkers", [] { TestHelloIndependentOfStatementWorkers<RawClient>(false); });
        run("TestPartialInputDoesNotHoldWorker", [] { TestPartialInputDoesNotHoldWorker<RawClient>(false); });
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestIdleConnectionsReleaseWorkerTls", [] { TestIdleConnectionsReleaseWorker<TlsClient>(true); });
        run("TestProgressiveChunkReplyOwnsSnapshotTls", [] { TestProgressiveReplyOwnsSnapshot<TlsClient>(true, false); });
        run("TestProgressiveAreaReplyOwnsSnapshotTls", [] { TestProgressiveReplyOwnsSnapshot<TlsClient>(true, true); });
        run("TestKillReadReplyReleasesCreditTls", [] { TestKillReadReplyReleasesCredit<TlsClient>(true); });
        run("TestHelloIndependentOfStatementWorkersTls", [] { TestHelloIndependentOfStatementWorkers<TlsClient>(true); });
        run("TestPartialInputDoesNotHoldWorkerTls", [] { TestPartialInputDoesNotHoldWorker<TlsClient>(true); });
#endif
        run("TestProtocolOneClientIsRefused", TestProtocolOneClientIsRefused);
        run("TestAuthAndSetGet", TestAuthAndSetGet);
        run("TestChunkGetLengthsAndForms", TestChunkGetLengthsAndForms);
        run("TestChunkPutWritesAndFraming", TestChunkPutWritesAndFraming);
        run("TestParameterFrameSum", TestParameterFrameSum);
        run("TestUnterminatedLineIsNotExecuted", TestUnterminatedLineIsNotExecuted);
        run("TestHandshakeIsBounded", TestHandshakeIsBounded);
        run("TestHelloDeadlineEndsAPartialLine", TestHelloDeadlineEndsAPartialLine);
        run("TestTrickledFramesAreBounded", TestTrickledFramesAreBounded);
        run("TestHandshakesPerIpAreLimited", TestHandshakesPerIpAreLimited);
        run("TestHandshakeLimitZeroIsOff", TestHandshakeLimitZeroIsOff);
        run("TestAreaReplyIsBounded", TestAreaReplyIsBounded);
        run("TestTimeoutsAreBounded", TestTimeoutsAreBounded);
        run("TestChunkPutRequiresHelloBeforePayload", TestChunkPutRequiresHelloBeforePayload);
        run("TestChunkPutIfLargestGeometry", TestChunkPutIfLargestGeometry);
        run("TestWatchdogReportsIncompleteFrame", TestWatchdogReportsIncompleteFrame);
        run("TestPipelinedCommandsSinglePacket", TestPipelinedCommandsSinglePacket);
        run("TestExtremeChunkRangeKeepsConnectionUsable", TestExtremeChunkRangeKeepsConnectionUsable);
        run("TestQuitClosesConnection", TestQuitClosesConnection);
        run("TestMaxLineOverflowDisconnects", TestMaxLineOverflowDisconnects);
        run("TestProtocolThreeFrames", TestProtocolThreeFrames);
        run("TestFramedSetBlockResolvesCurrentSchema", TestFramedSetBlockResolvesCurrentSchema);
        run("TestBufferedFrameTimingIncludesCreditPark", TestBufferedFrameTimingIncludesCreditPark);
        run("TestFramedSetBlockSurvivesSyntaxAllocationFailure", TestFramedSetBlockSurvivesSyntaxAllocationFailure);
        run("TestFramedSetBlockSyntaxBudget", TestFramedSetBlockSyntaxBudget);
        run("TestHelloNegotiation", TestHelloNegotiation);
        run("TestGrammarIndependentFrames", TestGrammarIndependentFrames);
        run("TestPipelinedBadRequestDisconnectPolicy", TestPipelinedBadRequestDisconnectPolicy);
        run("TestMaxAuthFailuresDisconnects", TestMaxAuthFailuresDisconnects);
        run("TestMetricsRuntimeCounters", TestMetricsRuntimeCounters);
        run("TestShowMetricsBusyTable", TestShowMetricsBusyTable);
        run("TestStopDuringStartup", TestStopDuringStartup);
        run("TestDeliveryHookNeedsTransports", TestDeliveryHookNeedsTransports);
        run("TestPortZeroReportsPickedPort", TestPortZeroReportsPickedPort);
        run("TestListenerStaleReadiness", [] { TestListenerStaleReadiness<RawClient>(false); });
        run("TestListenerWakesBeforeStatementCollection", TestListenerWakesBeforeStatementCollection);
        run("TestListenerPollResourceErrorPreservesSessions", TestListenerPollResourceErrorPreservesSessions);
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestTlsListenerStaleReadiness", [] { TestListenerStaleReadiness<TlsClient>(true); });
#endif
        run("TestSlowClientTimeoutReleasesWorker", TestSlowClientTimeoutReleasesWorker);
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestTlsHandshakeDeadlineReleasesWorker", TestTlsHandshakeDeadlineReleasesWorker);
        run("TestTlsFinishedAtExpiredHandshakeDeadline", TestTlsFinishedAtExpiredHandshakeDeadline);
        run("TestTlsTrickledRecordIsBounded", TestTlsTrickledRecordIsBounded);
        run("TestTlsKeyUpdateIsNotARequest", TestTlsKeyUpdateIsNotARequest);
        run("TestLoginOverTls", TestLoginOverTls);
        run("TestTlsConfigurationErrors", TestTlsConfigurationErrors);
        run("TestChunkPutOverTls", TestChunkPutOverTls);
        run("TestTlsReload", TestTlsReload);
        run("TestTlsFilesAreWatched", TestTlsFilesAreWatched);
        run("TestHungTlsLookHoldsNothing", TestHungTlsLookHoldsNothing);
#ifdef _WIN32
        run("TestTlsPathInAnotherEncoding", TestTlsPathInAnotherEncoding);
#endif
        run("TestTlsMinimumVersion", TestTlsMinimumVersion);
        run("TestTls12CipherList", TestTls12CipherList);
#endif
        run("TestReadTimeoutLogsPhaseAndReason", TestReadTimeoutLogsPhaseAndReason);
        run("TestProxyProtocolParser", TestProxyProtocolParser);
        run("TestProxyProtocolSourceAddress", TestProxyProtocolSourceAddress);
        run("TestTabSeparatedScramAndFramingAudit", TestTabSeparatedScramAndFramingAudit);
        run("TestStalledAuthFrameIsAudited", TestStalledAuthFrameIsAudited);
        run("TestBlockedAuditDoesNotBlockTransport", TestBlockedAuditDoesNotBlockTransport);
        run("TestDelayedAuthRepliesDoNotOccupyWorkers", TestDelayedAuthRepliesDoNotOccupyWorkers);
        run("TestDelayedAuthReplyOutlivesHelloDeadline", TestDelayedAuthReplyOutlivesHelloDeadline);
        run("TestFailedLoginStreamBesideGoodClients", TestFailedLoginStreamBesideGoodClients);
        run("TestProxyProtocolRefusesBadHeaders", TestProxyProtocolRefusesBadHeaders);
        run("TestProxyProtocolOffIgnoresHeaders", TestProxyProtocolOffIgnoresHeaders);
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestProxyProtocolOverTls", TestProxyProtocolOverTls);
#endif
        run("TestReloadTlsWithoutTls", TestReloadTlsWithoutTls);
        run("TestSendAfterTimedOutCloseReturnsErrorInsteadOfSigpipe", TestSendAfterTimedOutCloseReturnsErrorInsteadOfSigpipe);
        run("TestSendTimeoutSetupFailureClosesConnection", TestSendTimeoutSetupFailureClosesConnection);
        run("TestNonblockingSetupFailureClosesConnection", TestNonblockingSetupFailureClosesConnection);
        run("TestSlowRequestDribbleDeadlineReleasesWorker", TestSlowRequestDribbleDeadlineReleasesWorker);
        run("TestIdleClientRemainsConnectedBetweenCommands", TestIdleClientRemainsConnectedBetweenCommands);
        run("TestReceiveTimeoutIsNotReconfiguredForIdleKeepAliveRequests", TestReceiveTimeoutIsNotReconfiguredForIdleKeepAliveRequests);
        run("TestLongIdleConnectionTimeoutReleasesWorker", [] { TestLongIdleConnectionTimeoutReleasesWorker(); });
        run("TestBeforeHelloIdleDeadlineRemainsBounded", [] { TestLongIdleConnectionTimeoutReleasesWorker(false); });
        run("TestQueuedStatementTimeoutPreservesConnection", TestQueuedStatementTimeoutPreservesConnection);
        run("TestStatementDeadlineExpiresAfterScan", TestStatementDeadlineExpiresAfterScan);
        run("TestServerDefaultStatementTimeout", TestServerDefaultStatementTimeout);
        run("TestWideNullableReadHasBoundedReplyAdmission", TestWideNullableReadHasBoundedReplyAdmission);
        run("TestReplyAdmissionPrecedesMutation", TestReplyAdmissionPrecedesMutation);
        run("TestListingReplyShare", TestListingReplyShare);
        run("TestRemovingCreditHeadAdmitsNextWaiter", TestRemovingCreditHeadAdmitsNextWaiter);
        run("TestLoginFramesChargedByLength", TestLoginFramesChargedByLength);
        run("TestStalledLoginsLeaveLoginsAndReads", TestStalledLoginsLeaveLoginsAndReads);
        run("TestPayloadCreditWaitIsRefused", TestPayloadCreditWaitIsRefused);
        run("TestPayloadCreditGrantRestartsFrameDeadline", TestPayloadCreditGrantRestartsFrameDeadline);
        run("TestAggregateInputRefusals", TestAggregateInputRefusals);
        run("TestKillIdleTransactionReleasesHistory", [] { TestKillIdleTransactionReleasesHistory<RawClient>(false); });
        run("TestKillDecidedCommitPreservesOutcome", [] { TestKillDecidedCommitPreservesOutcome<RawClient>(false); });
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestKillIdleTransactionReleasesHistoryTls", [] { TestKillIdleTransactionReleasesHistory<TlsClient>(true); });
        run("TestKillDecidedCommitPreservesOutcomeTls", [] { TestKillDecidedCommitPreservesOutcome<TlsClient>(true); });
#endif
        run("TestExpiredTransactionReleasesBudget", TestExpiredTransactionReleasesBudget);
        run("TestSlowResponseDrainDeadlineReleasesWorker", TestSlowResponseDrainDeadlineReleasesWorker);
        run("TestSteadyReaderRenewsReplyProgressDeadline", [] { TestSteadyReaderRenewsReplyProgressDeadline(); });
        run("TestSteadyReaderFirstReadFailureTeardown", [] {
            bool failed = false;
            try { TestSteadyReaderRenewsReplyProgressDeadline(true); }
            catch (const std::runtime_error& error) {
                failed = std::string_view(error.what()) == "injected first read failure";
            }
            assert(failed);
        });
        // 32 MiB replies: 16 MiB is read steadily, then the reader stops.
        run("TestSteadyAreaReaderRenewsReplyProgressDeadline", [] {
            TestSteadyReaderRenewsReplyProgressDeadline(false, "GET AREA 0 0 TO 0 0 FROM default", '*', 256U, 128);
        });
        run("TestSteadyScanReaderRenewsReplyProgressDeadline", [] {
            TestSteadyReaderRenewsReplyProgressDeadline(false, "SCAN CHUNKS FROM default WITH DATA", '%', 256U, 128);
        });
        // A 48 MiB RETURNING row, written after the write's lock is released.
        run("TestSteadyReturningReaderRenewsReplyProgressDeadline", [] {
            TestSteadyReaderRenewsReplyProgressDeadline(false, "SET BLOCK 0 0 IN wide f = 1 RETURNING OLD *", '%', 256U, 128,
                [](ServerHarness& harness) {
                    chunkdb::SessionState writer;
                    (void)harness.engine->Execute(writer, "HELLO 3");
                    assert(harness.engine->Execute(writer, "CREATE TABLE wide (f u8, b0 bytes(16777216) NULL, "
                        "b1 bytes(16777216) NULL, b2 bytes(16777216) NULL) CHUNK 1 x 1") == "+OK\r\n");
                    assert(harness.engine->Execute(writer, "ALTER TABLE wide SET var_max_chunk_bytes = 67108864") == "+OK\r\n");
                    for (char column = '0'; column <= '2'; ++column) {
                        const std::vector<std::optional<std::string>> value{std::string(16777216U, column)};
                        assert(harness.engine->Execute(writer, std::string("SET BLOCK 0 0 IN wide b") + column + " = $1",
                            value).starts_with(':'));
                    }
                });
        });
        run("TestAreaReturnsLargestChunkWithinBound", TestAreaReturnsLargestChunkWithinBound);
        run("TestIdlePeerCloseDoesNotLogTerminationWarning", TestIdlePeerCloseDoesNotLogTerminationWarning);
        run("TestPendingStatementQueueKeepsHelloAvailable", TestPendingStatementQueueKeepsHelloAvailable);
        run("TestReadinessLogLineExists", TestReadinessLogLineExists);
        run("TestWarnLineOnBadRequest", TestWarnLineOnBadRequest);
        run("TestErrorLineOnListenFailure", TestErrorLineOnListenFailure);
        run("TestServerHarnessStartupFailure", TestServerHarnessStartupFailure);
#ifndef _WIN32
        run("TestClientSendOutlastsAPausedReader", TestClientSendOutlastsAPausedReader);
        run("TestLargeReadReportsProgressAndStall", TestLargeReadReportsProgressAndStall);
#endif
#if defined(__APPLE__) || defined(__linux__)
        run("TestPhaseWatchdogExcludesSuspension", TestPhaseWatchdogExcludesSuspension);
#endif
        run("TestLogLevelFilteringWarn", TestLogLevelFilteringWarn);
        run("TestLogLevelFilteringError", TestLogLevelFilteringError);
        run("TestStartupLogOrder", TestStartupLogOrder);
        run("TestTablesOverProtocol", TestTablesOverProtocol);
        run("TestTableCommandsRequireAuth", TestTableCommandsRequireAuth);
        run("TestReadRelatedChunksAtOneCut", TestReadRelatedChunksAtOneCut);
        run("TestBytewiseRequestAfterIdleHandoff", [] { TestBytewiseRequestAfterIdleHandoff<RawClient>(false); });
        run("TestPlainWorkerReadsFollowOn", [] { TestPlainWorkerWait(false); });
        run("TestPlainWorkerWaitExpires", [] { TestPlainWorkerWait(true); });
        run("TestQueuedWorkWakesPlainWorker", TestQueuedWorkWakesPlainWorker);
        run("TestReplicationPeerHasItsOwnWorkers", TestReplicationPeerHasItsOwnWorkers);
        run("TestKillWakesPlainWorkerPoll", TestKillWakesPlainWorkerPoll);
        run("TestStopWakesPlainWorkerPoll", TestStopWakesPlainWorkerPoll);
        run("TestLargePartialBodyReleasesWorker", [] { TestLargePartialBodyReleasesWorker<RawClient>(false); });
        run("TestBufferedWorkerStatementTimesOut", TestBufferedWorkerStatementTimesOut);
        run("TestPipelinedReplyGathering", [] { TestPipelinedReplyGathering<RawClient>(false); });
        run("TestPipelinedDataReplyGathering", [] { TestPipelinedDataReplyGathering<RawClient>(false); });
#ifdef CHUNKDB_WITH_OPENSSL
        run("TestBytewiseTlsRequestAfterIdleHandoff", [] { TestBytewiseRequestAfterIdleHandoff<TlsClient>(true); });
        run("TestTlsWorkerReadsFollowOnRecord", [] { TestTlsWorkerWait(false); });
        run("TestQueuedWorkWakesTlsWorker", [] { TestTlsWorkerWait(true); });
        run("TestLargePartialTlsBodyReleasesWorker", [] { TestLargePartialBodyReleasesWorker<TlsClient>(true); });
        run("TestPipelinedReplyGatheringTls", [] { TestPipelinedReplyGathering<TlsClient>(true); });
        run("TestPipelinedDataReplyGatheringTls", [] { TestPipelinedDataReplyGathering<TlsClient>(true); });
        run("TestPipelinedDataFlushWhileExecutingTls", [] { TestPipelinedDataFlushWhileExecuting<TlsClient>(true, false); });
#endif
        run("TestPipelinedRequestsSplitAtEveryByte", TestPipelinedRequestsSplitAtEveryByte);
        run("TestPipelinedDataSplitAtEveryByte", TestPipelinedDataSplitAtEveryByte);
        run("TestPipelinedDataReplyByteBudget", TestPipelinedDataReplyByteBudget);
        run("TestPipelinedTransactionBoundary", TestPipelinedTransactionBoundary);
        run("TestPipelinedStatementTimeoutBoundary", TestPipelinedStatementTimeoutBoundary);
        run("TestPipelinedDataFlushWhileExecuting", [] { TestPipelinedDataFlushWhileExecuting<RawClient>(false, false); });
        run("TestPipelinedDeferredOutputDeadline", [] { TestPipelinedDataFlushWhileExecuting<RawClient>(false, true); });
        run("TestDeferredPipelineMapAllocationFailure", [] { TestDeferredPipelineTimerAllocationFailure(false); });
        run("TestDeferredPipelineDeadlineAllocationFailure", [] { TestDeferredPipelineTimerAllocationFailure(true); });
        run("TestReclaimRegisteredDeferredPipeline", TestReclaimRegisteredDeferredPipeline);
        run("TestPipelinedAuthenticatedReplyPrecedesAdmissionWait", [] { TestPipelinedAuthenticatedAdmission(false); });
        run("TestPipelinedAdmissionRefusalChecksDeadlineAfterHandoff", [] { TestPipelinedAuthenticatedAdmission(true); });
        run("TestPipelinedReplyKeepsFirstDeadline", [] { TestPipelinedReplyDeadline(false); });
        run("TestPipelinedReplyChecksDeadlineAfterHandoff", [] { TestPipelinedReplyDeadline(true); });
        run("TestPipelinedSlowReader", TestPipelinedSlowReader);
        run("TestBlockBatchRoundTrips", TestBlockBatchRoundTrips);
        run("TestSmallBlockBatchUnderLargeReplyLimit", TestSmallBlockBatchUnderLargeReplyLimit);
        run("TestKillWithGatheredReply", TestKillWithGatheredReply);
        run("TestApplyGroupParameters", TestApplyGroupParameters);
        run("TestOrdinaryWatchBatchesReadyChanges", TestOrdinaryWatchBatchesReadyChanges);
    }
    std::cerr << passed << '/' << total << " integration cases passed\n";
    if (total == 0) return 2;
    return passed == total ? 0 : 1;
}
