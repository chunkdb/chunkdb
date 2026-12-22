#include "server_socket.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include "chunkdb/logging.hpp"

#ifdef _WIN32
#include <mstcpip.h>
#endif


namespace chunkdb {
namespace server_detail {

std::atomic<std::size_t> g_test_send_timeout_config_failures{0};
std::atomic<std::size_t> g_test_nonblocking_config_failures{0};
std::atomic<std::uint64_t> g_test_recv_timeout_config_calls{0};

bool ConsumeTestFailureBudget(std::atomic<std::size_t>* counter) {
    if (counter == nullptr) {
        return false;
    }
    std::size_t current = counter->load(std::memory_order_relaxed);
    while (current > 0) {
        if (counter->compare_exchange_weak(
                current,
                current - 1,
                std::memory_order_relaxed,
                std::memory_order_relaxed)) {
            return true;
        }
    }
    return false;
}

int CurrentSocketErrorCode() {
#ifdef _WIN32
    return WSAGetLastError();
#else
    return errno;
#endif
}

std::string FormatSocketError(int code) {
#ifdef _WIN32
    return "wsa=" + std::to_string(code);
#else
    return "errno=" + std::to_string(code) + " msg='" + std::strerror(code) + "'";
#endif
}

bool IsSocketInterruptedError(int code) {
#ifdef _WIN32
    return code == WSAEINTR;
#else
    return code == EINTR;
#endif
}

bool IsSocketPeerCloseError(int code) {
#ifdef _WIN32
    return code == WSAECONNRESET || code == WSAECONNABORTED || code == WSAESHUTDOWN ||
           code == WSAENOTCONN;
#else
    return code == ECONNRESET || code == EPIPE || code == ENOTCONN;
#endif
}

void DeferWriteDeadlineTermination(std::size_t written, std::size_t size) noexcept {
    try {
        const auto termination = MakeWriteDeadlineTermination(written, size);
        DeferLogMessage(LogLevel::kWarn, LogComponent::kServer, "connection terminated", {
            {"phase", termination.phase}, {"reason", termination.reason}, {"error", termination.error},
        });
    } catch (const std::bad_alloc&) {
        // A diagnostic must not interfere with cleanup already queued.
    }
}

ConnectionTermination MakePhaseDeadlineTermination(
    std::string_view phase,
    std::string_view detail) {
    ConnectionTermination termination;
    termination.should_log = true;
    termination.phase = std::string(phase);
    termination.reason = "timeout";
    termination.error = std::string(detail);
    return termination;
}

ConnectionTermination MakeWriteDeadlineTermination(std::size_t written, std::size_t size) {
    return MakePhaseDeadlineTermination("write", "reply progress deadline exceeded after " +
        std::to_string(written) + " of " + std::to_string(size) + " bytes in the current reply buffer");
}

void CloseSocket(SocketHandle socket_fd) {
#ifdef _WIN32
    closesocket(socket_fd);
#else
    close(socket_fd);
#endif
}

int ShutdownSocket(SocketHandle socket_fd) {
#ifdef _WIN32
    const int result = shutdown(socket_fd, SD_BOTH);
#else
    const int result = shutdown(socket_fd, SHUT_RDWR);
#endif
    return result == 0 ? 0 : CurrentSocketErrorCode();
}

std::string PeerAddressForSocket(SocketHandle socket_fd) {
    sockaddr_storage peer{};
#ifdef _WIN32
    int peer_len = static_cast<int>(sizeof(peer));
#else
    socklen_t peer_len = static_cast<socklen_t>(sizeof(peer));
#endif

    if (getpeername(socket_fd, reinterpret_cast<sockaddr*>(&peer), &peer_len) != 0) {
        return {};
    }

    std::array<char, NI_MAXHOST> host{};
#ifdef _WIN32
    const DWORD host_len = static_cast<DWORD>(host.size());
#else
    const socklen_t host_len = static_cast<socklen_t>(host.size());
#endif
    if (getnameinfo(
            reinterpret_cast<const sockaddr*>(&peer),
            peer_len,
            host.data(),
            host_len,
            nullptr,
            0,
            NI_NUMERICHOST) != 0) {
        return {};
    }
    return host.data();
}

std::string PeerEndpointForSocket(SocketHandle socket_fd) {
    sockaddr_storage peer{};
#ifdef _WIN32
    int peer_len = static_cast<int>(sizeof(peer));
#else
    socklen_t peer_len = static_cast<socklen_t>(sizeof(peer));
#endif
    if (getpeername(socket_fd, reinterpret_cast<sockaddr*>(&peer), &peer_len) != 0) return {};
    std::array<char, NI_MAXHOST> host{};
    std::array<char, NI_MAXSERV> port{};
    if (getnameinfo(reinterpret_cast<const sockaddr*>(&peer), peer_len,
            host.data(), static_cast<socklen_t>(host.size()), port.data(), static_cast<socklen_t>(port.size()),
            NI_NUMERICHOST | NI_NUMERICSERV) != 0) return {};
    return "[" + std::string(host.data()) + "]:" + port.data();
}
bool SocketTimeoutFailureIsPeerClose(SocketHandle socket_fd, int socket_error_code) {
#ifdef _WIN32
    if (socket_error_code != WSAEINVAL) return false;
    // The worker is the socket's sole reader. A zero-time poll avoids blocking
    // before MSG_PEEK, without altering its configured blocking mode.
    WSAPOLLFD descriptor{}; descriptor.fd = socket_fd; descriptor.events = POLLRDNORM;
    if (WSAPoll(&descriptor, 1, 0) <= 0) return false;
    char byte{};
    const int result = recv(socket_fd, &byte, 1, MSG_PEEK);
#else
    if (socket_error_code != EINVAL) return false;
    char byte{};
    const auto result = recv(socket_fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
#endif
    return result == 0 || (result < 0 && IsSocketPeerCloseError(CurrentSocketErrorCode()));
}

std::string SocketErrorText() {
#ifdef _WIN32
    const int code = WSAGetLastError();
    return "wsa=" + std::to_string(code);
#else
    return "errno=" + std::to_string(errno) + " msg='" + std::strerror(errno) + "'";
#endif
}

bool EnableTcpNoDelay(SocketHandle socket_fd, std::string* error) {
    int value = 1;
#ifdef _WIN32
    const int rc = setsockopt(
        socket_fd,
        IPPROTO_TCP,
        TCP_NODELAY,
        reinterpret_cast<const char*>(&value),
        static_cast<int>(sizeof(value)));
#else
    const int rc = setsockopt(
        socket_fd,
        IPPROTO_TCP,
        TCP_NODELAY,
        &value,
        static_cast<socklen_t>(sizeof(value)));
#endif
    if (rc == 0) {
        return true;
    }
    if (error != nullptr) {
        *error = SocketErrorText();
    }
    return false;
}

bool ConfigureTcpKeepalive(SocketHandle socket_fd, std::size_t interval_ms, std::string* error) {
    if (interval_ms == 0U || interval_ms > kMaxTcpKeepaliveMs) {
        if (error) *error = "keepalive interval must be between 1 and 32767000 milliseconds";
        return false;
    }
#ifdef _WIN32
    tcp_keepalive values{1UL, static_cast<ULONG>(interval_ms), static_cast<ULONG>(interval_ms)};
    DWORD returned = 0U;
    if (WSAIoctl(socket_fd, SIO_KEEPALIVE_VALS, &values, sizeof(values), nullptr, 0U,
                 &returned, nullptr, nullptr) == 0) return true;
#else
    const int enabled = 1;
    const int seconds = static_cast<int>((interval_ms + 999U) / 1000U);
    const int probes = 3;
#ifdef __APPLE__
    constexpr int idle_option = TCP_KEEPALIVE;
#else
    constexpr int idle_option = TCP_KEEPIDLE;
#endif
    if (setsockopt(socket_fd, SOL_SOCKET, SO_KEEPALIVE, &enabled, sizeof(enabled)) == 0 &&
        setsockopt(socket_fd, IPPROTO_TCP, idle_option, &seconds, sizeof(seconds)) == 0 &&
        setsockopt(socket_fd, IPPROTO_TCP, TCP_KEEPINTVL, &seconds, sizeof(seconds)) == 0 &&
        setsockopt(socket_fd, IPPROTO_TCP, TCP_KEEPCNT, &probes, sizeof(probes)) == 0) return true;
#endif
    if (error) *error = SocketErrorText();
    return false;
}

bool ConfigureSocketTimeout(
    SocketHandle socket_fd,
    int option_name,
    std::size_t timeout_ms,
    std::string* error,
    int* socket_error_code) {
    if (socket_error_code) *socket_error_code = 0;
#ifdef _WIN32
    const DWORD timeout = static_cast<DWORD>(
        std::min<std::size_t>(timeout_ms, static_cast<std::size_t>(std::numeric_limits<DWORD>::max())));
    if (setsockopt(
            socket_fd,
            SOL_SOCKET,
            option_name,
            reinterpret_cast<const char*>(&timeout),
            static_cast<int>(sizeof(timeout))) != 0) {
        const int code = CurrentSocketErrorCode();
        if (socket_error_code) *socket_error_code = code;
        if (error != nullptr) {
            *error = std::string(option_name == SO_RCVTIMEO ? "SO_RCVTIMEO " : "SO_SNDTIMEO ") + FormatSocketError(code);
        }
        return false;
    }
#else
    timeval timeout{};
    timeout.tv_sec = static_cast<decltype(timeout.tv_sec)>(timeout_ms / 1000);
    timeout.tv_usec = static_cast<decltype(timeout.tv_usec)>((timeout_ms % 1000) * 1000);
    if (setsockopt(socket_fd, SOL_SOCKET, option_name, &timeout, sizeof(timeout)) != 0) {
        const int code = CurrentSocketErrorCode();
        if (socket_error_code) *socket_error_code = code;
        if (error != nullptr) {
            *error = std::string(option_name == SO_RCVTIMEO ? "SO_RCVTIMEO " : "SO_SNDTIMEO ") + FormatSocketError(code);
        }
        return false;
    }
#endif
    return true;
}

bool ConfigureSocketRecvTimeout(
    SocketHandle socket_fd,
    std::size_t timeout_ms,
    std::string* error,
    int* socket_error_code) {
    g_test_recv_timeout_config_calls.fetch_add(1, std::memory_order_relaxed);
    return ConfigureSocketTimeout(socket_fd, SO_RCVTIMEO, timeout_ms, error, socket_error_code);
}

bool ConfigureSocketSendTimeout(
    SocketHandle socket_fd,
    std::size_t timeout_ms,
    std::string* error) {
    return ConfigureSocketTimeout(socket_fd, SO_SNDTIMEO, timeout_ms, error, nullptr);
}

bool SetSocketNonBlocking(
    SocketHandle socket_fd,
    bool enabled,
    std::string* error) {
#ifdef _WIN32
    u_long mode = enabled ? 1UL : 0UL;
    if (ioctlsocket(socket_fd, FIONBIO, &mode) != 0) {
        if (error != nullptr) {
            *error = "FIONBIO " + SocketErrorText();
        }
        return false;
    }
#else
    const int flags = fcntl(socket_fd, F_GETFL, 0);
    if (flags < 0) {
        if (error != nullptr) {
            *error = "fcntl(F_GETFL) " + SocketErrorText();
        }
        return false;
    }
    const int next_flags = enabled ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK);
    if (fcntl(socket_fd, F_SETFL, next_flags) != 0) {
        if (error != nullptr) {
            *error = "fcntl(F_SETFL) " + SocketErrorText();
        }
        return false;
    }
#endif
    return true;
}

SocketWaitResult WaitForSocketReady(
    SocketHandle socket_fd,
    bool want_read,
    bool want_write,
    std::chrono::milliseconds timeout,
    int* socket_error_code) {
    if (timeout <= std::chrono::milliseconds::zero()) {
        return SocketWaitResult::kTimeout;
    }

    // poll() rather than select(): select's fd_set is a fixed FD_SETSIZE-wide bitmap
    // (1024 on glibc) and FD_SET performs an unchecked store, so a descriptor at or
    // above that bound writes past the stack object. Descriptor numbers here come
    // straight from accept() and are driven by concurrent connection count, so the
    // bound is reachable under the file-descriptor limits this project ships.
    const auto timeout_ms = timeout.count();
    const int poll_timeout = timeout_ms > static_cast<std::chrono::milliseconds::rep>(std::numeric_limits<int>::max())
        ? std::numeric_limits<int>::max()
        : static_cast<int>(timeout_ms);

    int ready = 0;
    do {
#ifdef _WIN32
        WSAPOLLFD poll_fd{};
        poll_fd.fd = socket_fd;
        poll_fd.events = static_cast<SHORT>((want_read ? POLLRDNORM : 0) | (want_write ? POLLWRNORM : 0));
        ready = WSAPoll(&poll_fd, 1, poll_timeout);
#else
        pollfd poll_fd{};
        poll_fd.fd = socket_fd;
        poll_fd.events = static_cast<short>((want_read ? POLLIN : 0) | (want_write ? POLLOUT : 0));
        ready = poll(&poll_fd, 1, poll_timeout);
#endif
    } while (ready < 0 && IsSocketInterruptedError(CurrentSocketErrorCode()));

    if (ready > 0) {
        return SocketWaitResult::kReady;
    }
    if (ready == 0) {
        return SocketWaitResult::kTimeout;
    }
    if (socket_error_code != nullptr) {
        *socket_error_code = CurrentSocketErrorCode();
    }
    return SocketWaitResult::kError;
}

bool AcceptBackoff::OnError(int code, std::string_view message) {
    if (IsSocketInterruptedError(code)) return false;
#ifdef _WIN32
    if (code == WSAEWOULDBLOCK || code == WSAECONNRESET) return false;
#else
    if (code == EAGAIN || code == EWOULDBLOCK || code == ECONNABORTED) return false;
#endif
    if (until_ == Clock::time_point::min()) {
        LogMessage(LogLevel::kWarn, LogComponent::kServer, message, {{"error", FormatSocketError(code)}});
    }
    until_ = Clock::now() + kDelay;
    return true;
}

bool IsLoopbackAddress(const sockaddr_storage& address) {
    if (address.ss_family == AF_INET) {
        sockaddr_in v4{};
        std::memcpy(&v4, &address, sizeof(v4));
        unsigned char bytes[4];
        std::memcpy(bytes, &v4.sin_addr, sizeof(bytes));
        return bytes[0] == 127U;
    }
    if (address.ss_family == AF_INET6) {
        sockaddr_in6 v6{};
        std::memcpy(&v6, &address, sizeof(v6));
        unsigned char bytes[16];
        std::memcpy(bytes, &v6.sin6_addr, sizeof(bytes));
        const bool zero_prefix = std::all_of(bytes, bytes + 10, [](unsigned char b) { return b == 0U; });
        if (!zero_prefix) return false;
        // ::1, or an IPv4-mapped 127.0.0.0/8 address.
        if (bytes[10] == 0U && bytes[11] == 0U)
            return std::all_of(bytes + 12, bytes + 15, [](unsigned char b) { return b == 0U; }) && bytes[15] == 1U;
        return bytes[10] == 0xffU && bytes[11] == 0xffU && bytes[12] == 127U;
    }
    return false;
}

bool IsLoopbackHost(const std::string& host) {
    if (host == "localhost") return true;
    sockaddr_storage address{};
    sockaddr_in v4{};
    sockaddr_in6 v6{};
    if (inet_pton(AF_INET, host.c_str(), &v4.sin_addr) == 1) {
        v4.sin_family = AF_INET;
        std::memcpy(&address, &v4, sizeof(v4));
    } else if (inet_pton(AF_INET6, host.c_str(), &v6.sin6_addr) == 1) {
        v6.sin6_family = AF_INET6;
        std::memcpy(&address, &v6, sizeof(v6));
    } else {
        return false;
    }
    return IsLoopbackAddress(address);
}

SocketHandle CreateListenSocket(const std::string& host, std::uint16_t port) {
    struct addrinfo hints;
    std::memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    struct addrinfo* result = nullptr;
    const std::string port_text = std::to_string(port);

    const int gai = getaddrinfo(host.empty() ? nullptr : host.c_str(), port_text.c_str(), &hints, &result);
    if (gai != 0) {
        throw std::runtime_error("getaddrinfo failed");
    }

    SocketHandle listen_socket = kInvalidSocket;
    int last_error = 0;
    bool address_in_use = false;
#ifdef _WIN32
    bool address_reserved = false;
#endif

    for (auto* ai = result; ai != nullptr; ai = ai->ai_next) {
        listen_socket = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (listen_socket == kInvalidSocket) {
            last_error = CurrentSocketErrorCode();
            continue;
        }

#ifdef _WIN32
        const int exclusive = 1;
        if (setsockopt(listen_socket, SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
                       reinterpret_cast<const char*>(&exclusive), sizeof(exclusive)) != 0) {
            const int code = CurrentSocketErrorCode();
            CloseSocket(listen_socket);
            freeaddrinfo(result);
            throw std::runtime_error("cannot set SO_EXCLUSIVEADDRUSE on the listener: " + FormatSocketError(code));
        }
#else
        const int reuse = 1;
        setsockopt(listen_socket, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
#endif

        if (bind(listen_socket, ai->ai_addr, static_cast<int>(ai->ai_addrlen)) == 0 &&
            listen(listen_socket, SOMAXCONN) == 0) {
            break;
        }
        last_error = CurrentSocketErrorCode();
#ifdef _WIN32
        address_in_use |= last_error == WSAEADDRINUSE;
        address_reserved |= last_error == WSAEACCES;
#else
        address_in_use |= last_error == EADDRINUSE;
#endif

        CloseSocket(listen_socket);
        listen_socket = kInvalidSocket;
    }

    freeaddrinfo(result);

    if (listen_socket == kInvalidSocket) {
        const auto endpoint = host + ":" + port_text;
#ifdef _WIN32
        if (address_reserved)
            throw std::runtime_error("cannot listen on " + endpoint + ": port is already in use or reserved; stop the other listener or choose another --port");
#endif
        if (address_in_use)
            throw std::runtime_error("cannot listen on " + endpoint + ": port is already in use; stop the other listener or choose another --port");
        throw std::runtime_error("cannot listen on " + endpoint + ": " + FormatSocketError(last_error) + "; check --host, --port and socket permissions");
    }

    return listen_socket;
}

std::uint16_t ListenSocketPort(SocketHandle socket_fd) {
    sockaddr_storage address{};
#ifdef _WIN32
    int length = static_cast<int>(sizeof(address));
#else
    socklen_t length = static_cast<socklen_t>(sizeof(address));
#endif
    if (getsockname(socket_fd, reinterpret_cast<sockaddr*>(&address), &length) != 0)
        throw std::runtime_error("cannot read the listener port: " + FormatSocketError(CurrentSocketErrorCode()));
    if (address.ss_family == AF_INET) return ntohs(reinterpret_cast<const sockaddr_in*>(&address)->sin_port);
    if (address.ss_family == AF_INET6) return ntohs(reinterpret_cast<const sockaddr_in6*>(&address)->sin6_port);
    throw std::runtime_error("cannot read the listener port: address family " + std::to_string(address.ss_family));
}

}  // namespace server_detail
}  // namespace chunkdb
