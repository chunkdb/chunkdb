#pragma once

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <netinet/tcp.h>
#include <unistd.h>
#endif

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace chunkdb {
namespace server_detail {

#ifdef _WIN32
using SocketHandle = SOCKET;
inline constexpr SocketHandle kInvalidSocket = INVALID_SOCKET;
#else
using SocketHandle = int;
inline constexpr SocketHandle kInvalidSocket = -1;
#endif

struct ConnectionTermination {
    bool should_log = false;
    std::string phase;
    std::string reason;
    std::string error;
};

using PhaseDeadline = std::optional<std::chrono::steady_clock::time_point>;

extern std::atomic<std::size_t> g_test_send_timeout_config_failures;
extern std::atomic<std::size_t> g_test_nonblocking_config_failures;
extern std::atomic<std::uint64_t> g_test_recv_timeout_config_calls;

enum class SocketWaitResult {
    kReady,
    kTimeout,
    kError,
};

bool ConsumeTestFailureBudget(std::atomic<std::size_t>* counter);

int CurrentSocketErrorCode();

std::string FormatSocketError(int code);

bool IsSocketInterruptedError(int code);

bool IsSocketPeerCloseError(int code);

void DeferWriteDeadlineTermination(std::size_t written, std::size_t size) noexcept;

ConnectionTermination MakePhaseDeadlineTermination(
    std::string_view phase,
    std::string_view detail);

// A streamed reply may have more buffers after this one.
ConnectionTermination MakeWriteDeadlineTermination(std::size_t written, std::size_t size);

void CloseSocket(SocketHandle socket_fd);

// Returns zero on success, otherwise the socket error code.
int ShutdownSocket(SocketHandle socket_fd);

std::string PeerAddressForSocket(SocketHandle socket_fd);
std::string PeerEndpointForSocket(SocketHandle socket_fd);
// A configuration error alone is not evidence that the client has closed.
bool SocketTimeoutFailureIsPeerClose(SocketHandle socket_fd, int socket_error_code);

bool SetSocketNonBlocking(
    SocketHandle socket_fd,
    bool enabled,
    std::string* error);

SocketWaitResult WaitForSocketReady(
    SocketHandle socket_fd,
    bool want_read,
    bool want_write,
    std::chrono::milliseconds timeout,
    int* socket_error_code);

std::string SocketErrorText();

bool EnableTcpNoDelay(SocketHandle socket_fd, std::string* error);

// Failure is terminal for an accepted connection; no weaker configuration fallback.
// Linux caps both options at 32767 seconds; use this portable ceiling everywhere.
inline constexpr std::size_t kMaxTcpKeepaliveMs = 32767000U;
bool ConfigureTcpKeepalive(SocketHandle socket_fd, std::size_t interval_ms, std::string* error);

bool ConfigureSocketRecvTimeout(
    SocketHandle socket_fd,
    std::size_t timeout_ms,
    std::string* error,
    int* socket_error_code = nullptr);

bool ConfigureSocketSendTimeout(
    SocketHandle socket_fd,
    std::size_t timeout_ms,
    std::string* error);

// 127.0.0.0/8, ::1, or an IPv4-mapped address of 127.0.0.0/8.
bool IsLoopbackAddress(const sockaddr_storage& address);
// Whether `host` surely binds a loopback address: "localhost" or such an
// address in numeric form. Any other name can resolve to another interface.
bool IsLoopbackHost(const std::string& host);

SocketHandle CreateListenSocket(const std::string& host, std::uint16_t port);
// The local port a bound socket listens on; throws when the system cannot say.
std::uint16_t ListenSocketPort(SocketHandle socket_fd);

// A listening socket can stay readable after accept fails (for example,
// when the process is out of descriptors). Wait outside the socket poll
// until the deadline. A successful accept ends the failure episode.
class AcceptBackoff {
  public:
    using Clock = std::chrono::steady_clock;
    static constexpr auto kDelay = std::chrono::milliseconds(250);

    [[nodiscard]] bool OnError(int code, std::string_view message);
    void OnAccepted() noexcept { until_ = Clock::time_point::min(); }
    [[nodiscard]] Clock::time_point until() const noexcept { return until_; }

  private:
    Clock::time_point until_ = Clock::time_point::min();
};

}  // namespace server_detail
}  // namespace chunkdb
