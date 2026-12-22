#include "server_socket.hpp"
#include "server_receive_spin.hpp"
#include "chunkdb/logging.hpp"

#include <cassert>
#include <cerrno>
#include <cmath>
#include <cstdio>

namespace {
using namespace chunkdb::server_detail;
struct Loopback {
    SocketHandle listener = kInvalidSocket, client = kInvalidSocket, accepted = kInvalidSocket;
    Loopback() {
#ifdef _WIN32
        static const int started = [] { WSADATA data{}; return WSAStartup(MAKEWORD(2, 2), &data); }();
        assert(started == 0);
#endif
        listener = CreateListenSocket("127.0.0.1", 0);
        sockaddr_in address{};
#ifdef _WIN32
        int length = sizeof(address);
#else
        socklen_t length = sizeof(address);
#endif
        assert(getsockname(listener, reinterpret_cast<sockaddr*>(&address), &length) == 0);
        client = socket(AF_INET, SOCK_STREAM, 0); assert(client != kInvalidSocket);
        assert(connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
        accepted = accept(listener, nullptr, nullptr); assert(accepted != kInvalidSocket);
    }
    ~Loopback() { for (const auto fd : {accepted, client, listener}) if (fd != kInvalidSocket) CloseSocket(fd); }
    void ClosePeer(bool reset) {
        if (reset) {
            const linger immediate{1, 0};
#ifdef _WIN32
            assert(setsockopt(client, SOL_SOCKET, SO_LINGER, reinterpret_cast<const char*>(&immediate), sizeof(immediate)) == 0);
#else
            assert(setsockopt(client, SOL_SOCKET, SO_LINGER, &immediate, sizeof(immediate)) == 0);
#endif
        }
        CloseSocket(client); client = kInvalidSocket;
        int code = 0;
        assert(WaitForSocketReady(accepted, true, false, std::chrono::seconds(5), &code) == SocketWaitResult::kReady);
    }
};
int InvalidArgument() {
#ifdef _WIN32
    return WSAEINVAL;
#else
    return EINVAL;
#endif
}
void LiveClientAndPendingData() {
    Loopback connection;
    std::string error; int code = -1;
    assert(ConfigureSocketRecvTimeout(connection.accepted, 5000U, &error, &code) && code == 0);
    assert(!SocketTimeoutFailureIsPeerClose(connection.accepted, InvalidArgument()));
    const auto endpoint = PeerEndpointForSocket(connection.accepted);
    assert(endpoint.find("127.0.0.1") != std::string::npos && endpoint.find(':') != std::string::npos);
    assert(send(connection.client, "x", 1, 0) == 1);
    assert(WaitForSocketReady(connection.accepted, true, false, std::chrono::seconds(5), &code) == SocketWaitResult::kReady);
    assert(!SocketTimeoutFailureIsPeerClose(connection.accepted, InvalidArgument()));
    char byte{}; assert(recv(connection.accepted, &byte, 1, 0) == 1 && byte == 'x');
}

void BoundedReceiveSpin() {
    using Clock = std::chrono::steady_clock;
    assert(ReceiveSpinStreak(0U, true) == 1U);
    assert(ReceiveSpinStreak(1U, true) == kReceiveSpinWarmReads);
    assert(ReceiveSpinStreak(kReceiveSpinWarmReads, true) == kReceiveSpinWarmReads);
    assert(ReceiveSpinStreak(kReceiveSpinWarmReads, false) == 0U);

    Loopback connection;
    assert(send(connection.client, "x", 1, 0) == 1);
    assert(WaitForSocketReady(connection.accepted, true, false, std::chrono::seconds(5), nullptr) == SocketWaitResult::kReady);
    ReceiveSpinCounter counter([]() -> std::optional<double> {
        static std::uint64_t ticks = 0U;
        ticks += 125U;
        return static_cast<double>(ticks) / 1e9;
    });
    const auto deadline = [] { return Clock::now() + std::chrono::seconds(5); };
    assert(SpinForSocketRead(connection.accepted, deadline(), [] { return false; }, &counter) == ReceiveSpinOutcome::kReady);
    assert(SpinForSocketRead(connection.accepted, deadline(), [] { return true; }, &counter) == ReceiveSpinOutcome::kYield);
    int checks = 0;
    assert(SpinForSocketRead(connection.accepted, deadline(), [&] { return ++checks == 2; }, &counter) == ReceiveSpinOutcome::kYield);
    assert(SpinForSocketRead(connection.accepted, Clock::now(), [] { return false; }, &counter) == ReceiveSpinOutcome::kFallback);
    const auto stats = counter.Snapshot();
    assert(stats.attempts == 4U && stats.probes == 2U && stats.ready == 1U && stats.yielded == 2U);
    assert(stats.cpu_s && std::abs(*stats.cpu_s - 0.000000500) < 1e-14);
    // The probe leaves bytes for the ordinary receive and framing paths.
    char byte{};
    assert(recv(connection.accepted, &byte, 1, 0) == 1 && byte == 'x');
}
void ClosedPeer(bool reset) {
    Loopback connection; connection.ClosePeer(reset);
    std::string error; int code = -1;
    const bool configured = ConfigureSocketRecvTimeout(connection.accepted, 5000U, &error, &code);
    std::printf("peer=%s configured=%d socket_error=%d error=%s\n", reset ? "reset" : "FIN", configured, code, error.c_str());
#ifdef __APPLE__
    if (reset) assert(!configured && code == EINVAL);
#endif
    assert(SocketTimeoutFailureIsPeerClose(connection.accepted, InvalidArgument()));
    assert(!SocketTimeoutFailureIsPeerClose(connection.accepted, 0));
}
int SocketOption(SocketHandle socket, int level, int option) {
    int value = 0;
#ifdef _WIN32
    int size = sizeof(value);
    assert(getsockopt(socket, level, option, reinterpret_cast<char*>(&value), &size) == 0);
#else
    socklen_t size = sizeof(value);
    assert(getsockopt(socket, level, option, &value, &size) == 0);
#endif
    return value;
}

void ListenerBindingAndAcceptBackoff() {
    Loopback connection;
#ifdef _WIN32
    assert(SocketOption(connection.listener, SOL_SOCKET, SO_EXCLUSIVEADDRUSE) != 0);
    constexpr int exhausted = WSAEMFILE;
    constexpr int interrupted = WSAEINTR;
#else
    constexpr int exhausted = EMFILE;
    constexpr int interrupted = EINTR;
#endif
    int warnings = 0;
    chunkdb::SetLogSinkForTests([&warnings](const std::string& line) {
        assert(line.find("test listener cannot accept") != std::string::npos);
        ++warnings;
    });
    AcceptBackoff backoff;
    const auto initial = backoff.until();
    assert(!backoff.OnError(interrupted, "test listener cannot accept"));
    assert(backoff.until() == initial && warnings == 0);
    const auto before = AcceptBackoff::Clock::now();
    assert(backoff.OnError(exhausted, "test listener cannot accept"));
    assert(backoff.until() >= before + std::chrono::milliseconds(250) && warnings == 1);
    const auto first_pause = backoff.until();
    assert(backoff.OnError(exhausted, "test listener cannot accept"));
    assert(backoff.until() >= first_pause && warnings == 1);
    backoff.OnAccepted();
    assert(backoff.until() == initial);
    assert(backoff.OnError(exhausted, "test listener cannot accept") && warnings == 2);
    chunkdb::ResetLogSinkForTests();
}
void Keepalive() {
    Loopback connection;
    std::string error;
    for (const auto interval : {std::size_t{1}, std::size_t{1001}, std::size_t{60000}, kMaxTcpKeepaliveMs}) {
        assert(ConfigureTcpKeepalive(connection.accepted, interval, &error));
        assert(SocketOption(connection.accepted, SOL_SOCKET, SO_KEEPALIVE) != 0);
#ifndef _WIN32
#ifdef __APPLE__
        constexpr int idle_option = TCP_KEEPALIVE;
#else
        constexpr int idle_option = TCP_KEEPIDLE;
#endif
        const int seconds = static_cast<int>((interval + 999U) / 1000U);
        assert(SocketOption(connection.accepted, IPPROTO_TCP, idle_option) == seconds);
        assert(SocketOption(connection.accepted, IPPROTO_TCP, TCP_KEEPINTVL) == seconds);
        assert(SocketOption(connection.accepted, IPPROTO_TCP, TCP_KEEPCNT) == 3);
#endif
    }
    for (const auto interval : {std::size_t{0}, kMaxTcpKeepaliveMs + 1U})
        assert(!ConfigureTcpKeepalive(connection.accepted, interval, &error) && !error.empty());
    assert(!ConfigureTcpKeepalive(kInvalidSocket, 60000U, &error) && !error.empty());
}
void LoopbackHosts() {
    for (const auto* host : {"localhost", "127.0.0.1", "127.1.2.3", "::1", "::ffff:127.0.0.1"}) assert(IsLoopbackHost(host));
    // A name is not an address, whatever it starts with.
    for (const auto* host : {"", "0.0.0.0", "::", "192.0.2.1", "::ffff:192.0.2.1", "127.db.example", "127.0.0.1.example"})
        assert(!IsLoopbackHost(host));
}
void InvalidDescriptorRemainsFailure() {
    std::string error; int code = 0;
    assert(!ConfigureSocketRecvTimeout(kInvalidSocket, 5000U, &error, &code));
    assert(code != 0 && !error.empty());
    assert(!SocketTimeoutFailureIsPeerClose(kInvalidSocket, InvalidArgument()));
}
}
int main() {
    Keepalive(); LiveClientAndPendingData(); ClosedPeer(false); ClosedPeer(true); InvalidDescriptorRemainsFailure();
    BoundedReceiveSpin();
    LoopbackHosts();
    ListenerBindingAndAcceptBackoff();
    std::puts("socket timeout passed: live, pending data, FIN, reset, invalid descriptor");
}
