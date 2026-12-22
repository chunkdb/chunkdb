#include "chunkdb/server_bench.hpp"
#include "chunkdb/bench_build.hpp"
#include "bench_args.hpp"
#include "bench_data_dir.hpp"
#include "bench_statistics.hpp"
#include "bench_workers.hpp"
#include "server_bench_geometry.hpp"
#include "server_bench_cpu.hpp"
#include "server_bench_watch_clock.hpp"
#include "server_bench_watch_delivery.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <numeric>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/server.hpp"
#include "chunkdb/uri.hpp"
#include "crypto.hpp"
#include "scram.hpp"
#include "secret_file.hpp"
#include "user_registry.hpp"
#include "sectioned_chunk_form.hpp"
#include "store_manifest.hpp"
#include "feature_flags.hpp"
#include "server_bench_system.hpp"
#include "server_request_timing.hpp"
#include "server_receive_spin.hpp"
#include "slot_watch.hpp"
#include "change_feed.hpp"

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/time.h>
#include <sys/resource.h>
#include <poll.h>
#include <unistd.h>
#endif

#ifdef CHUNKDB_WITH_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#endif

namespace chunkdb::server_bench {

using bench::ParseSize;
using bench::PercentileFromSorted;

namespace {

using Clock = std::chrono::steady_clock;
constexpr std::size_t kSpawnMaxLineBytes = 65536U;
constexpr std::size_t kMaxSquareChunkSide = 1024U;

#ifdef _WIN32
using SocketHandle = SOCKET;
constexpr SocketHandle kInvalidSocket = INVALID_SOCKET;
#else
using SocketHandle = int;
constexpr SocketHandle kInvalidSocket = -1;
#endif

#ifdef _WIN32
double FileTimeSeconds(const FILETIME& value) {
    return static_cast<double>((static_cast<std::uint64_t>(value.dwHighDateTime) << 32U) | value.dwLowDateTime) / 1e7;
}
#endif
// CPU seconds the calling thread has used, if the counter is available.
std::optional<double> ThreadCpuSeconds() {
#ifdef _WIN32
    FILETIME creation{}, exited{}, kernel{}, user{};
    if (!GetThreadTimes(GetCurrentThread(), &creation, &exited, &kernel, &user)) return std::nullopt;
    return FileTimeSeconds(kernel) + FileTimeSeconds(user);
#else
    return detail::PosixThreadCpuSeconds();
#endif
}
ReceiveSpinReport SpinReport(const server_detail::ReceiveSpinCounter& counter) {
    const auto spin = counter.Snapshot();
    return {.attempts = spin.attempts, .probes = spin.probes, .ready = spin.ready, .yielded = spin.yielded,
        .cpu_s = spin.cpu_s};
}
// CPU seconds and context switches of this process so far; switches stay 0 on Windows.
struct ProcessUsage {
    std::optional<double> cpu_s{};
    std::optional<std::uint64_t> switches{};
};
ProcessUsage SampleProcessUsage() {
#ifdef _WIN32
    FILETIME creation{}, exited{}, kernel{}, user{};
    if (!GetProcessTimes(GetCurrentProcess(), &creation, &exited, &kernel, &user)) return {};
    return {.cpu_s = FileTimeSeconds(kernel) + FileTimeSeconds(user)};
#else
    rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) != 0) return {};
    const auto seconds = [](const timeval& value) { return static_cast<double>(value.tv_sec) + static_cast<double>(value.tv_usec) / 1e6; };
    return {seconds(usage.ru_utime) + seconds(usage.ru_stime),
        static_cast<std::uint64_t>(usage.ru_nvcsw) + static_cast<std::uint64_t>(usage.ru_nivcsw)};
#endif
}

void RecordProcessUsage(ScenarioResult& result, const ProcessUsage& start, const ProcessUsage& end) {
    result.cpu_s = detail::CpuCounterDelta(start.cpu_s, end.cpu_s);
    result.context_switches = detail::CpuCounterDelta(start.switches, end.switches);
}

constexpr std::array<double, 8> kPercentiles{
    50.0,
    75.0,
    90.0,
    95.0,
    97.5,
    99.0,
    99.5,
    99.9,
};

[[nodiscard]] std::size_t CeilDiv(std::size_t num, std::size_t den) {
    return (num + den - 1) / den;
}

[[nodiscard]] std::string TrimCrLf(std::string value) {
    while (!value.empty() && (value.back() == '\r' || value.back() == '\n')) {
        value.pop_back();
    }
    return value;
}

[[nodiscard]] std::string JsonEscape(std::string_view text) {
    std::string out;
    out.reserve(text.size() + 8);
    for (const char ch : text) {
        switch (ch) {
            case '\\':
                out += "\\\\";
                break;
            case '"':
                out += "\\\"";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                out.push_back(ch);
                break;
        }
    }
    return out;
}

[[nodiscard]] std::string JoinResultNames(const std::vector<ScenarioResult>& results) {
    std::ostringstream out;
    for (std::size_t i = 0; i < results.size(); ++i) {
        if (i != 0) {
            out << ",";
        }
        out << results[i].name;
    }
    return out.str();
}

[[nodiscard]] std::vector<std::string> SplitCsv(std::string_view text) {
    std::vector<std::string> out;
    std::size_t begin = 0;
    while (begin <= text.size()) {
        const std::size_t comma = text.find(',', begin);
        const std::size_t end = comma == std::string_view::npos ? text.size() : comma;
        std::string token(text.substr(begin, end - begin));
        if (!token.empty()) {
            out.push_back(std::move(token));
        }
        if (comma == std::string_view::npos) {
            break;
        }
        begin = comma + 1;
    }
    return out;
}

[[nodiscard]] Scenario ParseScenarioToken(std::string_view token) {
    if (token == "ping") {
        return Scenario::kPing;
    }
    if (token == "set") {
        return Scenario::kSet;
    }
    if (token == "get") {
        return Scenario::kGet;
    }
    if (token == "chunkgetstate") {
        return Scenario::kChunkGetState;
    }
    if (token == "mixed") {
        return Scenario::kMixed;
    }
    if (token == "world") {
        return Scenario::kWorld;
    }
    if (token == "canvas") {
        return Scenario::kCanvas;
    }
    if (token == "simulation") {
        return Scenario::kSimulation;
    }
    if (token == "takeover") return Scenario::kTakeover;
    throw std::invalid_argument("invalid --tests entry: " + std::string(token));
}

void RequireGeometrySize(std::size_t value, const char* flag, std::size_t maximum) {
    if (value == 0U || value > maximum)
        throw std::invalid_argument(std::string(flag) + " must be between 1 and " + std::to_string(maximum));
}

[[nodiscard]] ServerMode ParseServerMode(std::string_view text) {
    if (text == "external") {
        return ServerMode::kExternal;
    }
    if (text == "spawn") {
        return ServerMode::kSpawn;
    }
    throw std::invalid_argument("invalid --server-mode value: " + std::string(text));
}

[[nodiscard]] OutputMode ParseOutputMode(std::string_view text) {
    if (text == "human") {
        return OutputMode::kHuman;
    }
    if (text == "json") {
        return OutputMode::kJson;
    }
    throw std::invalid_argument("invalid --output value: " + std::string(text));
}

void CloseSocket(SocketHandle s) {
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

class ScopedSocketPlatform {
  public:
    ScopedSocketPlatform() {
#ifdef _WIN32
        WSADATA wsa_data;
        const int rc = WSAStartup(MAKEWORD(2, 2), &wsa_data);
        if (rc != 0) {
            throw std::runtime_error("WSAStartup failed: " + std::to_string(rc));
        }
#endif
    }
    ~ScopedSocketPlatform() {
#ifdef _WIN32
        WSACleanup();
#endif
    }
};

#ifdef _WIN32
[[nodiscard]] bool IsWindowsSharingViolation(const std::error_code& ec) {
    return ec.category() == std::system_category() &&
           (ec.value() == ERROR_SHARING_VIOLATION || ec.value() == ERROR_LOCK_VIOLATION);
}
#endif

void RemoveDataDirForBenchmark(bench::OwnedDataDir& workspace) {
#ifdef _WIN32
    constexpr int kMaxRetries = 12;
    for (int attempt = 0; attempt < kMaxRetries; ++attempt) {
        try {
            workspace.Remove();
            return;
        } catch (const std::filesystem::filesystem_error& error) {
            if (!IsWindowsSharingViolation(error.code())) throw;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10 * (attempt + 1)));
    }
#endif
    workspace.Remove();
}

class PeerClosed : public std::runtime_error {
  public: PeerClosed() : std::runtime_error("peer closed the connection") {}
};

class WireServerError : public std::runtime_error {
  public:
    explicit WireServerError(const std::string& line) : std::runtime_error("server error response: " + line) {
        if (line.starts_with("-ERR ")) code_ = line.substr(5, line.find(' ', 5) - 5);
    }
    [[nodiscard]] bool RejectsSlotCreation() const {
        return code_ == "SYNTAX" || code_ == "INVALID_ARGUMENT" || code_ == "PERMISSION_DENIED" ||
            code_ == "NO_TABLE";
    }
  private:
    std::string code_;
};

class Client {
  public:
    explicit Client(const Args& args)
        : io_timeout_ms_(args.io_timeout_ms), socket_(Connect(args.host, args.port, io_timeout_ms_)) {
#ifdef CHUNKDB_WITH_OPENSSL
        if (args.tls) {
            try { StartTls(args); }
            catch (const std::exception&) {
                tls_.reset();
                CloseSocket(socket_);
                throw;
            }
        }
#endif
    }

    ~Client() {
#ifdef CHUNKDB_WITH_OPENSSL
        tls_.reset();
#endif
        if (socket_ != kInvalidSocket) {
            CloseSocket(socket_);
            socket_ = kInvalidSocket;
        }
    }

    void Shutdown() noexcept {
#ifdef _WIN32
        (void)shutdown(socket_, SD_BOTH);
#else
        (void)shutdown(socket_, SHUT_RDWR);
#endif
    }
    void SetStopDeadline(const std::atomic<Clock::duration::rep>* deadline) noexcept { stop_deadline_ = deadline; }
    void ObserveSocketReads() noexcept { observe_reads_ = true; }
    [[nodiscard]] Clock::time_point last_socket_read() const noexcept { return last_socket_read_; }
    [[nodiscard]] std::size_t consumed_bytes() const noexcept { return consumed_bytes_; }
    // Whether received input is waiting to be parsed.
    [[nodiscard]] bool Buffered() const noexcept { return cursor_ != pending_.size(); }
    void CheckReadDeadline() const {
        if (stop_deadline_) {
            const auto deadline = stop_deadline_->load(std::memory_order_acquire);
            if (deadline != 0 && Clock::now().time_since_epoch().count() >= deadline)
                throw std::runtime_error("stream read exceeded its absolute I/O deadline");
        }
    }
    // Readiness waits allow a quiet feed without turning silence into an I/O
    // error. A partially received frame retains the normal receive timeout.
    [[nodiscard]] bool WaitReply(std::chrono::milliseconds wait) const {
        return Buffered() || WaitSocket(wait);
    }
    [[nodiscard]] bool ReceiveWatchReply(std::chrono::milliseconds wait, Clock::time_point* ready_at = nullptr) {
        if (!Buffered()) {
            const bool ready = WaitSocket(wait);
            if (ready_at) *ready_at = Clock::now();
            if (!ready) return false;
            ReceiveLineBytes<false>(nullptr, true);
        }
        return true;
    }
    [[nodiscard]] bool WaitSocket(std::chrono::milliseconds wait) const {
        CheckReadDeadline();
        if (stop_deadline_) {
            const auto deadline = stop_deadline_->load(std::memory_order_acquire);
            if (deadline != 0) {
                const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                    Clock::time_point(Clock::duration(deadline)) - Clock::now());
                wait = std::min(wait, std::max(std::chrono::milliseconds(1), remaining));
            }
        }
        // poll has no descriptor bound; select fails once a descriptor
        // number reaches FD_SETSIZE, as it can beside an in-process server.
        const auto millis = static_cast<int>(std::clamp<std::chrono::milliseconds::rep>(
            wait.count(), 0, std::numeric_limits<int>::max()));
#ifdef _WIN32
        WSAPOLLFD readable{};
        readable.fd = socket_; readable.events = POLLRDNORM;
        const int ready = WSAPoll(&readable, 1, millis);
#else
        pollfd readable{};
        readable.fd = socket_; readable.events = POLLIN;
        const int ready = poll(&readable, 1, millis);
        // A signal ends the wait early; callers wait again.
        if (ready < 0 && errno == EINTR) return false;
#endif
        if (ready < 0) throw IoFailure("watch readiness", true);
        // Hang-up and errors are readable: the next recv reports them.
        return ready != 0;
    }
    template <bool Measure = false>
    void SendLine(std::string_view command, std::optional<Clock::time_point>* started = nullptr) {
        std::string line(command);
        line += "\r\n";
        SendRaw<Measure>(line, started);
    }

    void SendBurst(const std::string& requests) { SendRaw(requests); }

    void SpinForFirstReply(Clock::time_point deadline, std::stop_token stop, server_detail::ReceiveSpinCounter& counter) {
        (void)server_detail::SpinForSocketRead(socket_, deadline, [&] { return stop.stop_requested(); }, &counter);
    }

    void ReadFirstReplyBytes(std::optional<Clock::time_point>& first_byte) {
        if (Buffered()) throw std::runtime_error("unexpected buffered data before timed reply");
        ReceiveLineBytes<true>(&first_byte);
    }

    [[nodiscard]] std::string ReadSimpleLine() {
        const std::string line = ReadLine();
        if (line.empty() || (line[0] != '+' && line[0] != '-')) {
            throw std::runtime_error("unexpected simple response line");
        }
        return line;
    }

    [[nodiscard]] std::string ReadBulkText() {
        const std::string header = ReadLine();
        if (!header.empty() && header[0] == '-') {
            throw std::runtime_error("server error response: " + TrimCrLf(header));
        }
        if (header.empty() || header[0] != '$') {
            throw std::runtime_error("unexpected bulk header");
        }
        std::string payload;
        ReadBulkBody(ParseBulkLength(header), &payload);
        return payload;
    }

    // A bulk reply, or std::nullopt for `$-1`.
    [[nodiscard]] std::optional<std::string> ReadBulkTextOrNull() {
        const std::string header = ReadLine();
        if (TrimCrLf(header) == "$-1") {
            return std::nullopt;
        }
        Unread(header);
        return ReadBulkText();
    }

    // Rewinds the header just read, for callers that inspected it first.
    void Unread(const std::string& text) {
        if (text.size() > cursor_ || std::string_view(pending_).substr(cursor_ - text.size(), text.size()) != text)
            throw std::logic_error("can only unread buffered reply bytes");
        cursor_ -= text.size();
        consumed_bytes_ -= text.size();
    }

    // One reply line of any type: headers and scalars.
    [[nodiscard]] std::string ReadReplyLine() {
        return ReadLine();
    }

    // Valid until the next read. Consume each line in place.
    [[nodiscard]] std::string_view ReadLineView() {
        for (;;) {
            CheckReadDeadline();
            const auto nl = pending_.find('\n', cursor_);
            if ((nl == std::string::npos ? pending_.size() : nl) - cursor_ > 65536U)
                throw std::runtime_error("reply line exceeds limit");
            if (nl != std::string::npos) return Consume(nl + 1U - cursor_);
            ReceiveLineBytes();
        }
    }

    template <class String>
    void ReadBulkBody(std::size_t size, String* payload) {
        CheckReadDeadline();
        if (payload) { payload->clear(); payload->reserve(size); }
        while (size != 0U) {
            if (!Buffered()) ReceiveLineBytes<false, true>();
            const auto bytes = Consume(std::min(size, pending_.size() - cursor_));
            if (payload) payload->append(bytes);
            size -= bytes.size();
        }
        char term[2];
        for (auto& c : term) {
            if (!Buffered()) ReceiveLineBytes<false, true>();
            c = Consume(1U).front();
        }
        if (std::string_view(term, sizeof(term)) != "\r\n") throw std::runtime_error("invalid bulk terminator");
    }

    [[nodiscard]] std::vector<std::uint8_t> ReadBulkBytes() {
        const std::string payload = ReadBulkText();
        return std::vector<std::uint8_t>(payload.begin(), payload.end());
    }

    // A request line followed by its payload, in one send.
    template <bool Measure = false>
    void SendLineWithPayload(std::string_view command, const std::string& payload,
        std::optional<Clock::time_point>* started = nullptr) {
        std::string bytes(command);
        bytes += "\r\n";
        bytes += payload;
        bytes += "\r\n";
        SendRaw<Measure>(bytes, started);
    }

    // `*<n>`: the number of items that follow.
    [[nodiscard]] std::size_t ReadArrayHeader() {
        const std::string header = TrimCrLf(ReadLine());
        if (!header.empty() && header[0] == '-') {
            throw std::runtime_error("server error response: " + header);
        }
        if (header.size() < 2 || header[0] != '*') {
            throw std::runtime_error("unexpected array header");
        }
        std::size_t consumed = 0;
        const auto count = std::stoull(header.substr(1), &consumed, 10);
        if (consumed != header.size() - 1) {
            throw std::runtime_error("invalid array length");
        }
        return static_cast<std::size_t>(count);
    }

  private:
    std::size_t io_timeout_ms_;
    const std::atomic<Clock::duration::rep>* stop_deadline_ = nullptr;
    SocketHandle socket_ = kInvalidSocket;
    std::string pending_;
    std::size_t cursor_ = 0;
    std::size_t consumed_bytes_ = 0;
    bool observe_reads_ = false;
    Clock::time_point last_socket_read_{};

#ifdef CHUNKDB_WITH_OPENSSL
    std::unique_ptr<SSL, decltype(&SSL_free)> tls_{nullptr, SSL_free};

    [[noreturn]] static void TlsFailure(const char* operation) {
        const auto code = ERR_get_error();
        if (code == 0UL) throw IoFailure(operation, true);
        char detail[256];
        ERR_error_string_n(code, detail, sizeof(detail));
        throw std::runtime_error(std::string(operation) + ": " + detail);
    }

    void StartTls(const Args& args) {
        ERR_clear_error();
        const std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(SSL_CTX_new(TLS_client_method()), SSL_CTX_free);
        if (!context || SSL_CTX_set_min_proto_version(context.get(), TLS1_3_VERSION) != 1 ||
            SSL_CTX_set_max_proto_version(context.get(), TLS1_3_VERSION) != 1)
            TlsFailure("configure TLS 1.3");
        SSL_CTX_set_verify(context.get(), SSL_VERIFY_PEER, nullptr);
        if (SSL_CTX_load_verify_locations(context.get(), args.tls_ca_file.c_str(), nullptr) != 1)
            TlsFailure("load benchmark TLS CA file");
        tls_.reset(SSL_new(context.get()));
        if (!tls_ || SSL_set_fd(tls_.get(), static_cast<int>(socket_)) != 1) TlsFailure("attach benchmark TLS socket");
        unsigned char ip[16];
        const char* host = args.host.c_str();
        auto* verify = SSL_get0_param(tls_.get());
        if (inet_pton(AF_INET, host, ip) == 1 || inet_pton(AF_INET6, host, ip) == 1) {
            if (X509_VERIFY_PARAM_set1_ip_asc(verify, host) != 1)
                TlsFailure("set benchmark TLS IP address");
        } else if (X509_VERIFY_PARAM_set1_host(verify, host, args.host.size()) != 1 ||
            SSL_set_tlsext_host_name(tls_.get(), host) != 1) {
            TlsFailure("set benchmark TLS host name");
        }
        ERR_clear_error();
        if (SSL_connect(tls_.get()) != 1) TlsFailure("benchmark TLS handshake");
    }
#endif

    [[nodiscard]] std::ptrdiff_t ReadIncoming(char* buffer, std::size_t capacity, bool ready) {
#ifdef CHUNKDB_WITH_OPENSSL
        if (tls_) {
            ERR_clear_error();
            const auto read = SSL_read(tls_.get(), buffer, static_cast<int>(capacity));
            if (read > 0) return read;
            if (SSL_get_error(tls_.get(), read) == SSL_ERROR_ZERO_RETURN) return 0;
            TlsFailure("benchmark TLS read");
        }
#endif
        if (stop_deadline_ && !ready) {
            const auto read_deadline = Clock::now() + std::chrono::milliseconds(io_timeout_ms_);
            for (;;) {
                const auto stop = stop_deadline_->load(std::memory_order_acquire);
                if (Clock::now() >= read_deadline || (stop != 0 && Clock::now().time_since_epoch().count() >= stop))
                    throw std::runtime_error("watch partial frame exceeded its I/O deadline");
                if (WaitSocket(std::chrono::milliseconds(100))) break;
            }
        }
#ifdef _WIN32
        return recv(socket_, buffer, static_cast<int>(capacity), 0);
#else
        return recv(socket_, buffer, capacity, 0);
#endif
    }

    static SocketHandle Connect(const std::string& host, std::uint16_t port, std::size_t io_timeout_ms) {
        struct addrinfo hints;
        std::memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;

        struct addrinfo* result = nullptr;
        const std::string port_text = std::to_string(port);
        if (getaddrinfo(host.c_str(), port_text.c_str(), &hints, &result) != 0) {
            throw std::runtime_error("getaddrinfo failed for " + host + ":" + port_text);
        }

        SocketHandle socket = kInvalidSocket;
        for (auto* ai = result; ai != nullptr; ai = ai->ai_next) {
            socket = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
            if (socket == kInvalidSocket) {
                continue;
            }
            if (::connect(socket, ai->ai_addr, static_cast<int>(ai->ai_addrlen)) == 0) {
                break;
            }
            CloseSocket(socket);
            socket = kInvalidSocket;
        }
        freeaddrinfo(result);

        if (socket == kInvalidSocket) {
            throw std::runtime_error("connect failed to " + host + ":" + port_text);
        }
#ifdef _WIN32
        const DWORD timeout = static_cast<DWORD>(io_timeout_ms);
#else
        const timeval timeout{
            static_cast<time_t>(io_timeout_ms / 1000),
            static_cast<suseconds_t>((io_timeout_ms % 1000) * 1000)};
#endif
        for (const auto option : {SO_RCVTIMEO, SO_SNDTIMEO}) {
            if (setsockopt(socket, SOL_SOCKET, option,
                    reinterpret_cast<const char*>(&timeout), sizeof(timeout)) != 0) {
                CloseSocket(socket);
                throw std::runtime_error("failed to configure benchmark socket I/O timeout");
            }
        }
        return socket;
    }

    static std::runtime_error IoFailure(const char* operation, bool failed) {
#ifdef _WIN32
        const bool timed_out = failed && WSAGetLastError() == WSAETIMEDOUT;
#else
        const bool timed_out = failed &&
            (errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT);
#endif
        return std::runtime_error(std::string(operation) + (timed_out ? " timed out" : " failed"));
    }

    template <bool Measure = false>
    void SendRaw(const std::string& bytes, [[maybe_unused]] std::optional<Clock::time_point>* started = nullptr) {
        std::size_t off = 0;
        if constexpr (Measure) *started = Clock::now();
        while (off < bytes.size()) {
#ifdef CHUNKDB_WITH_OPENSSL
            if (tls_) {
                ERR_clear_error();
                const auto size = static_cast<int>(std::min<std::size_t>(bytes.size() - off, 1U << 20U));
                const auto written = SSL_write(tls_.get(), bytes.data() + off, size);
                if (written <= 0) TlsFailure("benchmark TLS write");
                off += static_cast<std::size_t>(written);
                continue;
            }
#endif
#ifdef _WIN32
            const int written = send(
                socket_,
                bytes.data() + static_cast<int>(off),
                static_cast<int>(bytes.size() - off),
                0);
#else
            const ssize_t written = send(socket_, bytes.data() + off, bytes.size() - off, 0);
#endif
            if (written <= 0) {
                throw IoFailure("send", written < 0);
            }
            off += static_cast<std::size_t>(written);
        }
    }

    template <bool Measure = false, bool Bulk = false>
    void ReceiveLineBytes([[maybe_unused]] std::optional<Clock::time_point>* first_byte = nullptr, bool ready = false) {
        char buffer[16384];
        const auto read = ReadIncoming(buffer, stop_deadline_ ? sizeof(buffer) : 4096U, ready);
        if constexpr (!Bulk) if (read == 0 && !Buffered()) throw PeerClosed();
        if (read <= 0) throw IoFailure(Bulk ? "recv while reading exact bytes" : "recv while reading line", read < 0);
        if constexpr (Measure) *first_byte = Clock::now();
        if (observe_reads_) last_socket_read_ = Clock::now();
        if (cursor_ != 0U) {
            pending_.erase(0, cursor_);
            cursor_ = 0U;
        }
        pending_.append(buffer, static_cast<std::size_t>(read));
    }

    [[nodiscard]] std::string_view Consume(std::size_t size) noexcept {
        const auto result = std::string_view(pending_.data() + cursor_, size);
        cursor_ += size;
        consumed_bytes_ += size;
        return result;
    }

    [[nodiscard]] std::string ReadLine() { return std::string(ReadLineView()); }

    static std::size_t ParseBulkLength(const std::string& header) {
        const std::string text = TrimCrLf(header);
        if (text.empty() || text[0] != '$') {
            throw std::runtime_error("invalid bulk header");
        }
        std::size_t consumed = 0;
        const auto length = std::stoull(text.substr(1), &consumed, 10);
        if (consumed != text.size() - 1) {
            throw std::runtime_error("invalid bulk length");
        }
        return static_cast<std::size_t>(length);
    }
};

struct GeometryInfo {
    std::size_t block_bits = 0;
    std::size_t chunk_width_blocks = 0;
    std::size_t chunk_height_blocks = 0;
    std::size_t chunk_bits = 0;
    std::size_t chunk_bytes = 0;
    std::size_t presence_bytes = 0;
    // The schema version a chunk form must be encoded for.
    std::uint64_t schema_version = 1;
    std::uint32_t column_id = 1U;
    // The line limit of the server this benchmark spawned, when known.
    std::size_t block_write_line_limit = std::numeric_limits<std::size_t>::max();
};

void ReadReplyScalars(Client& client, std::vector<std::string>* out);
void ValidateHelloReply(Client& client, const std::string& expected_signature, std::uint64_t* connection_id);

// Every connection starts with HELLO 3, logging in with SCRAM-SHA-256 when
// the bench has a user. The reply is a map: server_version a bulk string,
// server_signature the SCRAM server-final message (or `_`), the rest
// integers or extensible nested values.
void Hello(Client& client, const Args& args, std::uint64_t* connection_id = nullptr) {
    std::string expected_signature;
    if (args.user.empty()) {
        client.SendLine("HELLO 3");
    } else {
        const auto login = chunkdb::scram::StartClientLogin(args.user, chunkdb::scram::NewNonce());
        client.SendLineWithPayload("HELLO 3 USER " + args.user + " $1", "$" + std::to_string(login.first.size()) + "\r\n" + login.first);
        const std::string server_first = TrimCrLf(client.ReadReplyLine());
        if (server_first.rfind("+SCRAM ", 0) != 0) {
            throw std::runtime_error("login refused: " + server_first);
        }
        const auto final_message = chunkdb::scram::FinishClientLogin(login, args.password, server_first.substr(7));
        client.SendLineWithPayload(
            "AUTH $1", "$" + std::to_string(final_message.message.size()) + "\r\n" + final_message.message);
        expected_signature = final_message.server_signature;
    }
    ValidateHelloReply(client, expected_signature, connection_id);
}

// A typed, bounded RESP value. Unknown map fields are fully consumed without
// confusing null arrays/bulks with unsigned lengths or flattening identities.
struct ReplyValue {
    explicit ReplyValue(std::pmr::memory_resource* storage) : text(storage), children(storage) {}
    char type = '_';
    std::pmr::string text;
    std::pmr::vector<ReplyValue> children;
};
std::uint64_t Unsigned(std::string_view digits) {
    std::uint64_t value = 0;
    const auto parsed = std::from_chars(digits.data(), digits.data() + digits.size(), value);
    if (digits.empty() || parsed.ec != std::errc{} || parsed.ptr != digits.data() + digits.size())
        throw std::runtime_error("invalid unsigned reply value");
    return value;
}
struct FrameBudget {
    static constexpr std::size_t kWireBytes = 64U * 1024U * 1024U;
    std::size_t start = 0;
    std::size_t nodes_left = 1048575U; // The top-level stack value is the first node.
    std::size_t allocations_left = 128U * 1024U * 1024U;
    void Wire(const Client& client, std::size_t additional = 0) const {
        const auto consumed = client.consumed_bytes() - start;
        if (consumed > kWireBytes || additional > kWireBytes - consumed)
            throw std::runtime_error("reply exceeds frame wire budget");
    }
    void Allocation(std::size_t bytes) {
        if (bytes > allocations_left) throw std::runtime_error("reply exceeds frame allocation budget");
        allocations_left -= bytes;
    }
    void Children(std::size_t count) {
        if (count > nodes_left) throw std::runtime_error("reply exceeds frame node budget");
        Allocation(count * sizeof(ReplyValue));
        nodes_left -= count;
    }
};
// A null destination validates and charges a subtree without constructing it.
// Only WATCH change rows use this path. Their shape is checked as each child
// returns, before the reader can record the push or advance its position.
template <bool Watch>
char ReadFrameValue(Client& client, FrameBudget& budget, std::size_t depth, std::pmr::memory_resource* storage,
    ReplyValue* value, bool change_rows = false) {
    if (depth > 64U) throw std::runtime_error("reply nesting exceeds limit");
    const auto raw = [&] {
        try { return client.ReadLineView(); }
        catch (const PeerClosed&) {
            if (depth != 0U) throw std::runtime_error("peer truncated a reply aggregate");
            throw;
        }
    }();
    if (raw.size() < 2U || raw.substr(raw.size() - 2U) != "\r\n") throw std::runtime_error("invalid reply line terminator");
    const auto line = raw.substr(0, raw.size() - 2U);
    if (line.empty()) throw std::runtime_error("empty reply");
    budget.Wire(client);
    budget.Allocation(raw.size());
    const auto type = line.front();
    const auto text = line.substr(1);
    if (type == '-') throw WireServerError(std::string(line));
    if (type == '*' || type == '%' || type == '>') {
        if (text == "-1" && type == '*') return '_';
        auto count = Unsigned(text);
        if (count > 1048576U) throw std::runtime_error("reply item count exceeds limit");
        if (type == '%') count *= 2U;
        budget.Children(static_cast<std::size_t>(count));
        if (change_rows && depth == 2U && (type != '*' || count != 4U))
            throw std::runtime_error("invalid watch entry");
        if (value && !change_rows) {
            value->text = text;
            value->children.reserve(static_cast<std::size_t>(count));
        }
        for (std::uint64_t i = 0; i < count; ++i) {
            if (change_rows) {
                const auto child = ReadFrameValue<Watch>(client, budget, depth + 1U, storage, nullptr, true);
                if ((depth == 1U && child != '*') || (depth == 2U && i < 2U && child != ':'))
                    throw std::runtime_error("invalid watch entry");
                if (depth == 2U && i >= 2U && child != '*' && child != '_')
                    throw std::runtime_error("invalid change row");
            } else {
                const bool rows = Watch && depth == 0U && i == 6U && type == '>' &&
                    value->children.front().type == '$' && value->children.front().text == "change";
                auto& child = value->children.emplace_back(storage);
                child.type = ReadFrameValue<Watch>(client, budget, depth + 1U, storage, &child, rows);
            }
        }
    } else if (type == '$') {
        if (text == "-1") return '_';
        const auto bytes = Unsigned(text);
        if (bytes > FrameBudget::kWireBytes) throw std::runtime_error("reply bulk exceeds limit");
        budget.Wire(client, static_cast<std::size_t>(bytes) + 2U);
        // Keep the existing frame allocation limit, including bulk headroom.
        budget.Allocation(static_cast<std::size_t>(bytes) * 2U);
        client.ReadBulkBody(static_cast<std::size_t>(bytes), value ? &value->text : nullptr);
    } else {
        if (type == ':' || type == '(') {
            auto digits = text;
            if (!digits.empty() && digits.front() == '-') digits.remove_prefix(1U);
            if (digits.empty() || std::any_of(digits.begin(), digits.end(), [](char digit) { return digit < '0' || digit > '9'; }))
                throw std::runtime_error("invalid integer reply value");
        } else if ((type == '_' && !text.empty()) || (type == '#' && text != "t" && text != "f") ||
                   (type != '_' && type != '#' && type != ',' && type != '+')) {
            throw std::runtime_error("invalid reply scalar");
        }
        if (value) value->text = text;
    }
    budget.Wire(client);
    return type;
}
template <bool Watch = false>
ReplyValue ReadValue(Client& client, std::pmr::memory_resource* storage = std::pmr::new_delete_resource()) {
    FrameBudget budget; budget.start = client.consumed_bytes();
    ReplyValue result(storage);
    result.type = ReadFrameValue<Watch>(client, budget, 0U, storage, &result);
    return result;
}
const ReplyValue& Field(const ReplyValue& map, std::string_view key) {
    if (map.type != '%') throw std::runtime_error("expected reply map");
    const ReplyValue* found = nullptr;
    for (std::size_t i = 0; i < map.children.size(); i += 2U) {
        if (map.children[i].type != '$') throw std::runtime_error("invalid map key");
        if (map.children[i].text == key) {
            if (found) throw std::runtime_error("duplicate reply field");
            found = &map.children[i + 1U];
        }
    }
    if (!found) throw std::runtime_error("missing reply field " + std::string(key));
    return *found;
}
void ValidateHelloReply(Client& client, const std::string& expected_signature, std::uint64_t* connection_id) {
    const auto hello = ReadValue(client);
    const auto& protocol = Field(hello, "protocol");
    if (protocol.type != ':' || protocol.text != "3") throw std::runtime_error("unexpected HELLO protocol");
    if (Field(hello, "server_version").type != '$') throw std::runtime_error("invalid HELLO server version");
    const auto& signature = Field(hello, "server_signature");
    if ((signature.type != '$' && signature.type != '_') || std::string_view(signature.text) != expected_signature)
        throw std::runtime_error("the server did not prove it knows the user's password");
    if (connection_id) {
        const auto& id = Field(hello, "connection_id");
        if (id.type != ':' && id.type != '(') throw std::runtime_error("invalid HELLO connection id");
        *connection_id = Unsigned(id.text);
    }
}
void Flatten(const ReplyValue& value, std::vector<std::string>* out) {
    if (value.type == '*' || value.type == '%' || value.type == '>') {
        for (const auto& child : value.children) Flatten(child, out);
    } else out->emplace_back(value.text);
}
void ReadReplyScalars(Client& client, std::vector<std::string>* out) { Flatten(ReadValue(client), out); }
struct WatchPosition { std::string epoch; std::uint64_t revision = 0; };
void ValidateEpoch(std::string_view epoch) {
    if (epoch.size() != 32U || epoch.find_first_not_of("0123456789abcdef") != std::string_view::npos)
        throw std::runtime_error("invalid watch epoch");
}
std::uint64_t Revision(const ReplyValue& value) {
    if (value.type != ':' && value.type != '(') throw std::runtime_error("expected integer revision");
    return Unsigned(value.text);
}
WatchPosition WatchStart(Client& client) {
    auto value = ReadValue(client);
    WatchPosition position;
    if (value.type == '%') {
        const auto& epoch = Field(value, "epoch");
        if (epoch.type != '$') throw std::runtime_error("invalid watch epoch type");
        position.epoch = epoch.text;
        position.revision = Revision(Field(value, "revision"));
    } else if (value.type == '+') {
        std::istringstream input{std::string(value.text)};
        std::string ok, revision, extra;
        if (!(input >> ok >> position.epoch >> revision) || ok != "OK" || (input >> extra))
            throw std::runtime_error("invalid legacy WATCH start");
        position.revision = Unsigned(revision);
    } else throw std::runtime_error("unexpected WATCH start");
    ValidateEpoch(position.epoch);
    return position;
}

enum class SlotCreation { kNotSent, kRejected, kUnconfirmed, kConfirmed };

struct OwnedWatchSlot {
    std::string name;
    std::string epoch;
    SlotCreation creation = SlotCreation::kNotSent;
    std::shared_ptr<SlotDeliveryMetrics> metrics{};
    std::array<std::uint64_t, SlotDeliveryMetrics::kCount> metrics_at_writes_end{};
};

class BenchSlotObserver final : public FeedDeliveryTestHook {
  public:
    void Expect(const std::vector<OwnedWatchSlot>& slots) {
        std::lock_guard lock(mutex_);
        slots_.clear();
        for (const auto& slot : slots) slots_.emplace_back(slot.name, slot.metrics);
    }
    void Run(Point, std::size_t) override {}
    std::shared_ptr<SlotDeliveryMetrics> ObserveSlot(std::string_view name) noexcept override {
        std::lock_guard lock(mutex_);
        for (const auto& [slot, metrics] : slots_)
            if (slot == name) return metrics;
        return {};
    }
  private:
    std::mutex mutex_;
    std::vector<std::pair<std::string, std::shared_ptr<SlotDeliveryMetrics>>> slots_;
};

void AddSlotStats(WatcherResult& watcher, const OwnedWatchSlot& slot) {
    constexpr auto names = std::to_array<std::string_view>({
        "turns", "steps", "turn_step_limit", "turn_time_limit", "replay_limit", "status_ns", "ack_stage_deferred",
        "durable_waits", "discovery_waits", "discovery_ns", "archive_scan_ns", "queue_full", "watch_credit_waits",
        "table_credit_waits", "pool_waits", "admissions", "socket_wakes", "pulls", "pulled_frames", "writes",
        "offered_frames", "write_blocked", "written_bytes", "acks", "window_waits", "progress_waits",
        "turn_ns", "runnable_ns", "durable_wait_ns", "discovery_wait_ns", "credit_wait_ns", "window_wait_ns", "progress_wait_ns", "idle_ns",
        "ready_batches", "ready_live_changes", "ready_archive_changes"
    });
    static_assert(names.size() == SlotDeliveryMetrics::kCount);
    for (std::size_t i = 0U; i < names.size(); ++i) {
        watcher.delivery_stats.emplace_back(names[i], slot.metrics->values[i].load(std::memory_order_relaxed));
        watcher.delivery_stats.emplace_back("drain_" + std::string(names[i]),
            watcher.delivery_stats.back().second - slot.metrics_at_writes_end[i]);
    }
}

std::string DescribeEpoch(Client& client, const std::string& table) {
    client.SendLine("DESCRIBE " + table);
    const auto reply = ReadValue(client);
    const auto& epoch = Field(reply, "epoch");
    if (epoch.type != '$') throw std::runtime_error("invalid table epoch type");
    ValidateEpoch(epoch.text);
    return std::string(epoch.text);
}

void DropWatchSlots(const Args& args, const std::vector<OwnedWatchSlot>& slots) {
    std::unique_ptr<Client> admin;
    std::string failure;
    const auto unverified = [&](const OwnedWatchSlot& slot, std::string_view reason) {
        if (!failure.empty()) failure += "; ";
        failure += "slot '" + slot.name + "' on table '" + args.watch_table + "' at epoch '" + slot.epoch +
            "' remains unverified: " + std::string(reason);
    };
    for (const auto& slot : slots) {
        if (slot.creation == SlotCreation::kUnconfirmed) {
            // The public slot record has no creation receipt. An identical
            // name and epoch alone cannot identify which request created it.
            unverified(slot, "CREATE SLOT outcome unknown");
            continue;
        }
        if (slot.creation != SlotCreation::kConfirmed) continue;
        try {
            if (!admin) {
                admin = std::make_unique<Client>(args);
                Hello(*admin, args);
            }
            admin->SendLine("DROP SLOT IF EXISTS '" + slot.name + "' ON " + args.watch_table +
                " IF EPOCH '" + slot.epoch + "'");
            const auto reply = ReadValue(*admin);
            if (reply.type != '+' || reply.text != "OK") throw std::runtime_error("unexpected reply: " + std::string(reply.text));
        } catch (const std::exception& error) {
            unverified(slot, error.what());
            admin.reset();
        }
    }
    if (!failure.empty()) throw std::runtime_error(failure);
}

class WatchStageObserver final : public FeedTestHook, public FeedDeliveryTestHook {
  public:
    WatchStageObserver(std::size_t requests, Table& table, bool track_cpu)
        : table_(table), stages_(requests), track_cpu_(track_cpu) {}
    void Arm(std::uint64_t baseline) {
        stages_.Arm(baseline);
        FeedTestAccess::SetHook(table_, this);
        FeedTestAccess::SetWriteHook(table_, this);
    }
    void StopWriters() { FeedTestAccess::SetWriteHook(table_, nullptr); }
    [[nodiscard]] const detail::WatchStageTrace& stages() const noexcept { return stages_; }
    struct CpuSample {
        std::optional<double> sender{}, feed_io{}, reader{};
    };
    [[nodiscard]] CpuSample SampleCpu() const noexcept {
        return {sender_cpu_.Read(), feed_io_cpu_.Read(), reader_cpu_.Read()};
    }
    void TrackReaderCpu() noexcept { if (track_cpu_) reader_cpu_.TrackCurrent(); }
    void AppendCpuWindow(std::vector<std::pair<std::string, std::string>>& stats, const CpuSample& start,
        const CpuSample& end, std::string_view suffix) const {
        const auto append = [&](std::string name, std::optional<double> delta) {
            if (delta) stats.emplace_back(name + std::string(suffix), std::to_string(*delta));
        };
        append("watch_sender", sender_cpu_.Delta(start.sender, end.sender));
        append("watch_feed_io", feed_io_cpu_.Delta(start.feed_io, end.feed_io));
        append("watch_reader", reader_cpu_.Delta(start.reader, end.reader));
    }

    void Run(FeedTestHook::Point point, std::uint64_t revision) override {
        using Point = FeedTestHook::Point;
        using Stage = detail::WatchStage;
        switch (point) {
            case Point::kBeforeMergeDrain:
                if (track_cpu_) sender_cpu_.TrackCurrent();
                cut_ = Clock::now();
                break;
            case Point::kBeforeDecode:
                stages_.Mark(Stage::kDecode, revision);
                stages_.Mark(Stage::kCut, revision, cut_);
                break;
            case Point::kBeforeEncode: stages_.Mark(Stage::kEncode, revision); break;
            case Point::kAfterEncode: stages_.Mark(Stage::kEncoded, revision); break;
            case Point::kAfterRingAppend: stages_.Mark(Stage::kPublished, revision); break;
            default: break;
        }
    }
    void Run(FeedDeliveryTestHook::Point point, std::size_t) override {
        if (track_cpu_ && point == FeedDeliveryTestHook::Point::kBeforeIoDrain) feed_io_cpu_.TrackCurrent();
    }
    void ObserveProducerCut(std::uint64_t clock, std::uint64_t producer) noexcept override {
        stages_.RecordProducerCut(clock, producer);
    }
    void ObserveWritePhase(WritePhase phase, std::uint64_t revision, Clock::time_point start, Clock::time_point end) noexcept override {
        using Stage = detail::WatchStage;
        const auto record = [&](Stage first, Stage last) {
            stages_.Mark(first, revision, start);
            stages_.Mark(last, revision, end);
        };
        switch (phase) {
            case WritePhase::kWalFlush: record(Stage::kWalFlushStart, Stage::kWalFlushEnd); break;
            case WritePhase::kInlineCheckpoint: record(Stage::kCheckpointStart, Stage::kCheckpointEnd); break;
            case WritePhase::kVersionClockWait: record(Stage::kVersionWaitStart, Stage::kVersionWaitEnd); break;
        }
    }
    bool ObserveOrdinaryFrames() const noexcept override { return true; }
    void ObserveOrdinaryFrame(OrdinaryFrameStage stage, std::uint64_t revision, Clock::time_point time) noexcept override {
        stages_.Mark(stage == OrdinaryFrameStage::kQueued ? detail::WatchStage::kQueued : detail::WatchStage::kSent, revision, time);
    }

  private:
    Table& table_;
    detail::WatchStageTrace stages_;
    Clock::time_point cut_{}; // Only the table sender reads or writes it.
    const bool track_cpu_;
    detail::ThreadCpuCounter sender_cpu_, feed_io_cpu_, reader_cpu_;
};

// Only the reader parses input; Unwatch sends UNWATCH and sets a bounded stop
// deadline. Quiet readiness is allowed; EOF, malformed data and recv errors
// remain failures. An ordinary watch sends no ACK. A slot watch acknowledges
// the last change, chunks or progress push it read whenever its buffered input
// runs dry; sends share one lock with UNWATCH.
class WatchingClient {
  public:
    WatchingClient(const Args& args, std::size_t index, OwnedWatchSlot* slot, const detail::WatchClock& watch_now,
        detail::WatchWriteAudit* audit, WatchStageObserver* observer)
        : client_(args), timeout_(args.io_timeout_ms), args_(args),
          slot_(slot ? slot->name : std::string{}), index_(index), measure_(args.watch_delivery == "measure"), audit_(audit),
          trace_(observer ? &observer->stages() : nullptr),
          commit_lag_(measure_ && !slot && args.watch_mode == "ordinary"
              ? std::max(std::size_t{1U}, args.requests) : 0U) {
        Hello(client_, args);
        std::string filters;
        if (args.watch_mode == "progress") filters = " AREA -1 -1 TO -1 -1";
        if (args.watch_mode == "filtered") filters = " AREA 0 0 TO 0 0 COLUMNS bits NO BEFORE";
        if (args.watch_mode == "chunks") filters = " CHUNKS";
        std::string command = "WATCH " + args.watch_table;
        if (slot) {
            // The slot persists the mode's filters; WATCH inherits them.
            const auto create = "CREATE SLOT '" + slot_ + "' ON " + args.watch_table +
                " IF EPOCH '" + slot->epoch + "'" + filters;
            slot->creation = SlotCreation::kUnconfirmed;
            client_.SendLine(create);
            const auto sent = Clock::now();
            if (measure_) {
                // The first slot on a table checkpoints every chunk that has
                // WAL data before it replies, so its reply time grows with
                // the filled region. This setup is outside the timed window.
                const auto deadline = sent + std::chrono::milliseconds(args.slot_create_timeout_ms);
                while (!client_.WaitReply(std::chrono::milliseconds(100)))
                    if (Clock::now() >= deadline)
                        throw std::runtime_error("CREATE SLOT reply exceeded --slot-create-timeout-ms");
            }
            try {
                const auto created = ReadValue(client_);
                if (created.type != '+' || created.text != "OK") throw std::runtime_error("CREATE SLOT failed: " + std::string(created.text));
                slot->creation = SlotCreation::kConfirmed;
            } catch (const WireServerError& error) {
                if (error.RejectsSlotCreation()) slot->creation = SlotCreation::kRejected;
                throw;
            }
            slot_create_ms_ = std::chrono::duration<double, std::milli>(Clock::now() - sent).count();
            command += " SLOT '" + slot_ + "'";
        } else command += filters;
        client_.SendLine(command);
        position_ = WatchStart(client_);
        start_revision_ = position_.revision;
        if (observer) {
            observer->Arm(start_revision_);
            client_.ObserveSocketReads();
        }
        if (slot && position_.epoch != slot->epoch)
            throw std::runtime_error("WATCH started on a different epoch than the created slot");
        acknowledged_ = position_.revision;
        ackable_ = position_.revision;
        initial_bytes_ = client_.consumed_bytes();
        start_ = watch_now(index_);
        client_.SetStopDeadline(&stop_deadline_);
        reader_ = std::thread([this, &watch_now, observer] {
            if (observer) observer->TrackReaderCpu();
            const bool stats = args_.system_stats && measure_ && !slot_.empty();
            const auto stamp = [stats] { return stats ? Clock::now() : Clock::time_point{}; };
            const auto elapsed = [](auto start) {
                return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                    Clock::now() - start).count());
            };
            try {
                // Reuse storage for point writes and the benchmark's default
                // 16x16 single-column chunk writes. Larger trees use the heap
                // within the same frame limits.
                alignas(std::max_align_t) std::array<std::byte, 192U * 1024U> scratch;
                for (;;) {
                    const bool wait_for_input = stats && !client_.Buffered();
                    const auto wait_start = wait_for_input ? stamp() : Clock::time_point{};
                    auto ready_at = Clock::time_point{};
                    const bool ready = client_.ReceiveWatchReply(std::chrono::milliseconds(100),
                        wait_for_input ? &ready_at : nullptr);
                    if (wait_for_input) {
                        ++readiness_calls_;
                        readiness_ns_ += static_cast<std::uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(ready_at - wait_start).count());
                    }
                    if (!ready) continue;
                    const auto read_start = wait_for_input ? ready_at : stamp();
                    std::pmr::monotonic_buffer_resource storage(scratch.data(), scratch.size());
                    const auto value = ReadValue<true>(client_, &storage);
                    if (stats) read_ns_ += elapsed(read_start);
                    if (value.type == '+' && value.text == "OK") {
                        if (stop_deadline_.load(std::memory_order_acquire) == 0)
                            throw std::runtime_error("unsolicited UNWATCH completion");
                        end_ = watch_now(index_);
                        if (args_.report_cpu) cpu_s_ = ThreadCpuSeconds().value_or(0.0);
                        return;
                    }
                    std::uint64_t read;
                    {
                        std::lock_guard lock(event_mutex_);
                        last_push_ = Clock::now();
                        ValidatePush(value);
                        if (lag_.Advance(position_.revision, last_push_) && audit_ && args_.report_cpu)
                            drained_ = Sample(last_push_, args_, observer);
                        read = ackable_;
                    }
                    event_cv_.notify_all();
                    if (!slot_.empty() && !client_.Buffered() && read > acknowledged_) {
                        std::lock_guard lock(send_mutex_);
                        if (!stopping_) {
                            const auto ack_start = stamp();
                            client_.SendLine("ACK " + std::to_string(read));
                            if (stats) {
                                ++ack_calls_;
                                ack_ns_ += elapsed(ack_start);
                            }
                        }
                        acknowledged_ = read;
                    }
                }
            } catch (const std::exception&) {
                { std::lock_guard lock(event_mutex_); error_ = std::current_exception(); }
                event_cv_.notify_all();
            }
        });
    }
    ~WatchingClient() { client_.Shutdown(); if (reader_.joinable()) reader_.join(); }
    struct Sample {
        Clock::time_point at;
        WatchStageObserver::CpuSample threads;
        ProcessUsage process;
        Sample(Clock::time_point time, const Args& args, WatchStageObserver* observer)
            : at(time), threads(observer && args.report_cpu && args.system_stats
                  ? observer->SampleCpu() : WatchStageObserver::CpuSample{}),
              process(args.report_cpu ? SampleProcessUsage() : ProcessUsage{}) {}
    };
    static Sample EndWrites(const std::vector<std::unique_ptr<WatchingClient>>& watches,
        std::optional<std::uint64_t> frontier, const Args& args, WatchStageObserver* observer) {
        // Receipt timestamps and positions advance under these locks. No
        // reader can cross the frontier between the timestamp and Sample.
        std::vector<std::unique_lock<std::mutex>> locks;
        locks.reserve(watches.size());
        for (const auto& watch : watches) locks.emplace_back(watch->event_mutex_);
        const Sample end(Clock::now(), args, observer);
        for (const auto& watch : watches) {
            if (frontier && args.watch_table == "default")
                watch->lag_.Sample(watch->position_.revision, *frontier, end.at);
            if (watch->audit_ && args.report_cpu) watch->drained_ = end;
        }
        return end;
    }
    Sample TrackedDrain() {
        std::lock_guard lock(event_mutex_);
        return drained_.value();
    }
    // Waits until the watch has read what the scenario wrote.
    void Drain(std::optional<std::uint64_t> write_frontier) {
        if (args_.watch_mode == "progress") {
            Client metadata(args_);
            Hello(metadata, args_);
            metadata.SendLine("DESCRIBE " + args_.watch_table);
            const auto describe = ReadValue(metadata);
            if (std::string_view(Field(describe, "epoch").text) != position_.epoch)
                throw std::runtime_error("progress target changed epoch");
            const auto target = Revision(Field(describe, "revision"));
            WaitEvents([&] { return progress_ != 0U && position_.revision >= target; },
                       "watch waited for filtered progress frontier past its I/O deadline");
        }
        if (args_.watch_table == "default" && write_frontier)
            WaitEvents([&] { return position_.revision >= *write_frontier; },
                       "watch waited for completed write frontier past its I/O deadline");
    }
    void Unwatch() {
        std::lock_guard lock(send_mutex_);
        stopping_ = true;
        stop_deadline_.store((Clock::now() + std::chrono::milliseconds(timeout_)).time_since_epoch().count(),
                             std::memory_order_release);
        client_.SendLine("UNWATCH");
    }
    void WaitForUnwatch() {
        reader_.join();
    }
    // Adds this watch's counts to the result; the duration is the longest watch's.
    void Finish(ScenarioResult* result, Clock::time_point writes_start, Clock::time_point writes_end) {
        if (error_) std::rethrow_exception(error_);
        if (args_.report_cpu) result->watch_cpu_s += cpu_s_;
        result->watch_bytes += client_.consumed_bytes() - initial_bytes_;
        result->watch_changes += changes_; result->watch_progress += progress_; result->watch_chunks += chunks_; result->watch_other += other_;
        result->watch_duration_s = std::max(result->watch_duration_s, std::chrono::duration<double>(end_ - start_).count());
        WatcherResult watcher;
        watcher.index = index_; watcher.slot = !slot_.empty();
        watcher.changes = changes_; watcher.chunks = chunks_; watcher.progress = progress_; watcher.other = other_;
        watcher.resyncs = resyncs_;
        watcher.events = changes_ + chunks_ + progress_ + other_ + resyncs_;
        watcher.bytes = client_.consumed_bytes() - initial_bytes_;
        watcher.lag_revisions_at_end = lag_.revisions();
        watcher.catch_up_s = lag_.catch_up_s();
        commit_lag_.Summarize(watcher);
        if (audit_) watcher.write_delivery = audit_->Summarize(start_revision_, trace_, writes_start, writes_end);
        watcher.slot_create_ms = slot_create_ms_;
        if (args_.system_stats && measure_ && watcher.slot) {
            watcher.delivery_stats = {{"client_readiness_calls", readiness_calls_}, {"client_readiness_ns", readiness_ns_},
                {"client_read_parse_ns", read_ns_}, {"client_ack_calls", ack_calls_}, {"client_ack_ns", ack_ns_}};
        }
        result->watchers.push_back(std::move(watcher));
    }
  private:
    // Strict delivery bounds the whole wait by the I/O timeout. Measurement
    // waits while pushes arrive and fails only after a whole I/O timeout
    // without one, so a slow but live watch reports its catch-up time.
    template <typename Done>
    void WaitEvents(Done done, const char* message) {
        std::unique_lock lock(event_mutex_);
        const auto timeout = std::chrono::milliseconds(timeout_);
        if (!measure_) {
            if (!event_cv_.wait_for(lock, timeout, [&] { return error_ || done(); })) throw std::runtime_error(message);
        } else {
            last_push_ = std::max(last_push_, Clock::now());
            while (!error_ && !done()) {
                const auto quiet_until = last_push_ + timeout;
                if (Clock::now() >= quiet_until) throw std::runtime_error(std::string(message) + " without a push");
                event_cv_.wait_until(lock, quiet_until);
            }
        }
        if (error_) std::rethrow_exception(error_);
    }
    void ValidatePush(const ReplyValue& value) {
        if (value.type != '>' || value.children.empty() || value.children[0].type != '$')
            throw std::runtime_error("invalid watch push");
        const auto& kind = value.children[0].text;
        const auto count = value.children.size();
        // A slot watch describes the schema once, before its first mutation.
        if (kind == "schema" && !slot_.empty() && !described_ && changes_ == 0U && chunks_ == 0U) {
            if (count != 2U || value.children[1].type != '%' || std::string_view(Field(value.children[1], "epoch").text) != position_.epoch)
                throw std::runtime_error("invalid slot watch schema");
            described_ = true; ++other_; return;
        }
        if (measure_ && kind == "resync") {
            // An ordinary watch that falls behind its share resumes after the
            // resync position on the same connection; the skipped changes are
            // not delivered. Measurement counts it and keeps reading.
            if (count != 5U || value.children[1].type != '$' || std::string_view(value.children[1].text) != position_.epoch)
                throw std::runtime_error("invalid watch resync");
            const auto revision = Revision(value.children[2]);
            if (revision < position_.revision) throw std::runtime_error("watch resync went backwards");
            position_.revision = revision;
            ++resyncs_;
            return;
        }
        if (measure_ && kind == "schema") {
            // The schema is fixed during a run; a resumed watch can describe it again.
            if (count != 2U || value.children[1].type != '%' || std::string_view(Field(value.children[1], "epoch").text) != position_.epoch)
                throw std::runtime_error("invalid watch schema");
            ++other_; return;
        }
        if (kind == "resync" || kind == "schema" || kind == "end")
            throw std::runtime_error("watch invalidated the fixed schema or delivery prefix: " + std::string(kind));
        if (kind != "change" && kind != "chunks" && kind != "progress") { ++other_; return; }
        if ((kind == "change" && count != 7U && count < 10U) ||
            (kind == "chunks" && count < 9U) || (kind == "progress" && count < 3U) ||
            (kind != "change" && kind != "chunks" && kind != "progress"))
            throw std::runtime_error("unexpected watch event " + std::string(kind));
        if (value.children[1].type != '$' || std::string_view(value.children[1].text) != position_.epoch)
            throw std::runtime_error("watch epoch changed");
        const auto revision = Revision(value.children[2]);
        if (revision < position_.revision || (kind != "progress" && revision == position_.revision))
            throw std::runtime_error("watch revision went backwards");
        position_.revision = revision;
        ackable_ = revision;
        if (kind == "progress") { ++progress_; return; }
        if (value.children[6].type != '*') throw std::runtime_error("invalid watch entries");
        // Change entries were validated in place by ReadFrameValue.
        if (kind == "chunks") for (const auto& entry : value.children[6].children) {
            if (entry.type != '*' || entry.children.size() != 4U ||
                entry.children[0].type != ':' || entry.children[1].type != ':')
                throw std::runtime_error("invalid watch entry");
            (void)Revision(entry.children[2]);
            if (entry.children[3].type != '$' && entry.children[3].type != '_')
                throw std::runtime_error("invalid chunk form event");
        }
        if (kind == "change") {
            ++changes_;
            if (audit_) {
                if (count < 10U || value.children[7].type != '$')
                    throw std::runtime_error("tracked watch change has no benchmark write tag");
                audit_->Receive(Unsigned(value.children[7].text), revision, last_push_, client_.last_socket_read());
            }
            if (measure_ && slot_.empty() && args_.watch_mode == "ordinary" && count >= 10U) {
                const auto committed = Revision(value.children[3]);
                const auto now = std::chrono::system_clock::now().time_since_epoch();
                const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
                if (committed != 0U && now_ms >= 0 && committed <= static_cast<std::uint64_t>(now_ms)) {
                    const auto stamp = std::chrono::milliseconds(static_cast<std::chrono::milliseconds::rep>(committed));
                    commit_lag_.Add(std::chrono::duration<double, std::milli>(now - stamp).count());
                }
            }
        } else ++chunks_;
    }
    Client client_;
    std::size_t timeout_, initial_bytes_ = 0;
    Args args_;
    std::string slot_;
    std::mutex event_mutex_;
    std::condition_variable event_cv_;
    WatchPosition position_;
    std::uint64_t start_revision_ = 0U;
    Clock::time_point start_;
    Clock::time_point end_{};  // Set by the reader before WaitForUnwatch joins it.
    std::atomic<Clock::duration::rep> stop_deadline_{0};
    std::size_t index_;
    bool measure_;
    detail::WatchWriteAudit* audit_ = nullptr;
    const detail::WatchStageTrace* trace_ = nullptr;
    std::size_t changes_ = 0, progress_ = 0, chunks_ = 0, other_ = 0, resyncs_ = 0;
    std::uint64_t readiness_calls_ = 0U, readiness_ns_ = 0U, read_ns_ = 0U, ack_calls_ = 0U, ack_ns_ = 0U;
    bool described_ = false;
    // The last change, chunks or progress revision: what a slot watch may ACK.
    std::uint64_t ackable_ = 0;
    // Sampled and advanced under event_mutex_.
    detail::WatchFrontierLag lag_;
    std::optional<Sample> drained_;
    Clock::time_point last_push_{};
    detail::CommitLagSamples commit_lag_;
    double slot_create_ms_ = 0.0;
    double cpu_s_ = 0.0;
    // Only the reader writes the acknowledged revision; send_mutex_ orders ACK with UNWATCH.
    std::uint64_t acknowledged_ = 0;
    std::mutex send_mutex_;
    bool stopping_ = false;
    std::thread reader_;
    std::exception_ptr error_;
};

// The geometry of table `default`, from DESCRIBE: one bits(N) column and the
// chunk size.
[[nodiscard]] GeometryInfo LoadGeometryInfo(const Args& args) {
    Client client(args);
    Hello(client, args);
    if (args.create_default) {
        client.SendLine("CREATE TABLE default (bits bits(16)) CHUNK 16 x 16");
        const auto reply = ReadValue(client);
        if (reply.type != '+' || reply.text != "OK") throw std::runtime_error("unexpected CREATE TABLE reply");
    }
    client.SendLine("DESCRIBE default");
    std::vector<std::string> scalars;
    ReadReplyScalars(client, &scalars);
    const auto after = [&scalars](std::string_view key, std::size_t offset) -> const std::string& {
        const auto at = std::find(scalars.begin(), scalars.end(), key);
        if (at == scalars.end() || static_cast<std::size_t>(scalars.end() - at) <= offset) {
            throw std::runtime_error("DESCRIBE default has no " + std::string(key));
        }
        return *(at + static_cast<std::ptrdiff_t>(offset));
    };
    const std::string& type = after("type", 1);
    if (type.rfind("bits(", 0) != 0 || std::count(scalars.begin(), scalars.end(), "type") != 1) {
        throw std::runtime_error("the bench needs table default with one bits(N) column, got " + type);
    }

    GeometryInfo geometry;
    geometry.block_bits = std::stoull(type.substr(5));
    geometry.schema_version = std::stoull(after("version", 1));
    const auto column_id = std::stoull(after("id", 1));
    if (column_id == 0U || column_id > std::numeric_limits<std::uint32_t>::max())
        throw std::runtime_error("DESCRIBE default has an invalid block column ID");
    geometry.column_id = static_cast<std::uint32_t>(column_id);
    geometry.chunk_width_blocks = std::stoull(after("chunk", 1));
    geometry.chunk_height_blocks = std::stoull(after("chunk", 2));
    geometry.chunk_bits =
        geometry.block_bits * geometry.chunk_width_blocks * geometry.chunk_height_blocks;
    geometry.chunk_bytes = CeilDiv(geometry.chunk_bits, static_cast<std::size_t>(8));
    geometry.presence_bytes = CeilDiv(
        geometry.chunk_width_blocks * geometry.chunk_height_blocks, static_cast<std::size_t>(8));
    if (args.server_mode == ServerMode::kSpawn) geometry.block_write_line_limit = kSpawnMaxLineBytes;
    return geometry;
}

[[nodiscard]] std::string AlternatingBits(std::size_t bits, bool first_one) {
    std::string out(bits, '0');
    for (std::size_t i = 0; i < bits; ++i) {
        const bool one = ((i % 2) == 0) ? first_one : !first_one;
        out[i] = one ? '1' : '0';
    }
    return out;
}

enum class RequestKind { kPing, kSetBlock, kGetBlock, kSetChunk, kGetChunk, kGetArea };
constexpr std::array<const char*, 6> kRequestNames{"ping", "set_block", "get_block", "set_chunk", "get_chunk", "get_area"};

struct ExpectedResponse {
    enum class Kind {
        kSimplePrefix,
        // A block read: `*1` and the bits as `length` bytes, or `_` for an
        // absent block.
        kBlockValuesOrNull,
        // A write: `:` and the chunk version.
        kInteger,
        // An area read: `[cx, cy, chunk form]` per chunk, each form `length`
        // bytes.
        kAreaArray,
        kBulkBytesLength,
        kChunkFormOrNull,
    };

    Kind kind = Kind::kSimplePrefix;
    std::string prefix;
    std::size_t length = 0;
    bool with_version = false;
    bool with_schema = false;
    std::uint64_t schema_version = 0;
};

struct RequestPlan {
    std::string command;
    // Sent after the line when not empty: a parameter frame.
    std::string payload;
    ExpectedResponse expected;
    RequestKind kind = RequestKind::kPing;
};

bool IsWriteRequest(RequestKind kind) {
    return kind == RequestKind::kSetBlock || kind == RequestKind::kSetChunk;
}

void TagWrite(RequestPlan& plan, std::size_t request) {
    // Each write plan has zero or one existing bulk parameter.
    if (plan.payload.empty()) plan.command += " TAG $1";
    else {
        plan.command += " TAG $2";
        plan.payload += "\r\n";
    }
    const auto tag = std::to_string(request);
    plan.payload += "$" + std::to_string(tag.size()) + "\r\n" + tag;
}

// Where a client of the world scenario stands, in chunk coordinates.
struct ClientState {
    std::int64_t player_cx = 0;
    std::int64_t player_cy = 0;
};

// The chunks a grid-world scenario works on: [0, chunks_x) x [0, chunks_y),
// covering `keyspace` blocks along each axis.
struct ScenarioRegion {
    std::int64_t chunks_x = 1;
    std::int64_t chunks_y = 1;
};

[[nodiscard]] ScenarioRegion RegionFor(const Args& args, const GeometryInfo& geometry) {
    return ScenarioRegion{
        .chunks_x = static_cast<std::int64_t>(std::max<std::size_t>(1, args.keyspace / geometry.chunk_width_blocks)),
        .chunks_y = static_cast<std::int64_t>(std::max<std::size_t>(1, args.keyspace / geometry.chunk_height_blocks)),
    };
}

[[nodiscard]] bool IsGridScenario(Scenario scenario) {
    return scenario == Scenario::kWorld || scenario == Scenario::kCanvas || scenario == Scenario::kSimulation;
}

// A chunk state with every block present and payload bytes `fill`; padding
// bits past the last block stay zero, as the protocol requires.
[[nodiscard]] std::string FullChunkState(const GeometryInfo& geometry, std::uint8_t fill) {
    std::string state(geometry.chunk_bytes + geometry.presence_bytes, '\0');
    std::fill(state.begin(), state.begin() + static_cast<std::ptrdiff_t>(geometry.chunk_bytes), static_cast<char>(fill));
    const std::size_t payload_tail = geometry.chunk_bits % 8U;
    if (payload_tail != 0U) {
        state[geometry.chunk_bytes - 1U] =
            static_cast<char>(fill & static_cast<std::uint8_t>((1U << payload_tail) - 1U));
    }
    const std::size_t blocks = geometry.chunk_width_blocks * geometry.chunk_height_blocks;
    std::fill(state.begin() + static_cast<std::ptrdiff_t>(geometry.chunk_bytes), state.end(), static_cast<char>(0xFF));
    const std::size_t presence_tail = blocks % 8U;
    if (presence_tail != 0U) {
        state.back() = static_cast<char>((1U << presence_tail) - 1U);
    }
    return state;
}

[[nodiscard]] ExpectedResponse IntegerExpected() {
    return ExpectedResponse{
        .kind = ExpectedResponse::Kind::kInteger,
        .prefix = {},
        .length = 0,
    };
}

// A nonnullable bits column uses presence, fixed values and one descriptor.
[[nodiscard]] std::size_t ChunkFormBytes(const GeometryInfo& geometry) {
    return 36U + 3U * 12U + 4U + 24U + geometry.presence_bytes + geometry.chunk_bytes;
}

[[nodiscard]] RequestPlan ChunkPutPlan(std::int64_t cx, std::int64_t cy, const GeometryInfo& geometry, std::uint8_t fill) {
    const std::string state = FullChunkState(geometry, fill);
    const auto* data = reinterpret_cast<const std::uint8_t*>(state.data());
    std::vector<std::uint8_t> descriptor;
    const auto append32 = [&descriptor](std::uint32_t value) {
        for (unsigned shift = 0U; shift != 32U; shift += 8U)
            descriptor.push_back(static_cast<std::uint8_t>(value >> shift));
    };
    append32(1U); append32(geometry.column_id); append32(static_cast<std::uint32_t>(geometry.block_bits));
    append32(0U); append32(static_cast<std::uint32_t>(geometry.chunk_bytes)); append32(0U); append32(0U);
    const std::array<ChunkFormSection, 3> sections{{
        {static_cast<std::uint16_t>(ChunkFormSectionKind::kPresence), {data + geometry.chunk_bytes, geometry.presence_bytes}},
        {static_cast<std::uint16_t>(ChunkFormSectionKind::kFixedValues), {data, geometry.chunk_bytes}},
        {static_cast<std::uint16_t>(ChunkFormSectionKind::kBlockSpans), descriptor},
    }};
    const auto form = SerializeChunkFormSections({.schema_version = geometry.schema_version}, sections,
        std::numeric_limits<std::uint32_t>::max());
    std::string frame = "$" + std::to_string(form.size()) + "\r\n";
    frame.append(reinterpret_cast<const char*>(form.data()), form.size());
    return RequestPlan{
        .command = "SET CHUNK " + std::to_string(cx) + " " + std::to_string(cy) + " IN default $1",
        .payload = std::move(frame),
        .expected = IntegerExpected(),
        .kind = RequestKind::kSetChunk,
    };
}

[[nodiscard]] RequestPlan ChunkGetPlan(std::int64_t cx, std::int64_t cy, const GeometryInfo& geometry) {
    return RequestPlan{
        .command = "GET CHUNK " + std::to_string(cx) + " " + std::to_string(cy) + " FROM default",
        .payload = {},
        .expected = ExpectedResponse{
            .kind = ExpectedResponse::Kind::kBulkBytesLength,
            .prefix = {},
            .length = ChunkFormBytes(geometry),
        },
        .kind = RequestKind::kGetChunk,
    };
}

[[nodiscard]] RequestPlan BlockSetPlan(std::int64_t x, std::int64_t y, const GeometryInfo& geometry, std::size_t request_index) {
    RequestPlan plan{
        .command = "SET BLOCK " + std::to_string(x) + " " + std::to_string(y) + " IN default bits = b'",
        .payload = {},
        .expected = IntegerExpected(),
        .kind = RequestKind::kSetBlock,
    };
    const bool first_one = request_index % 2U == 0U;
    constexpr std::size_t literal_end_bytes = std::string_view("'\r\n").size();
    if (plan.command.size() + geometry.block_bits + literal_end_bytes <= geometry.block_write_line_limit) {
        plan.command = std::move(plan.command) + AlternatingBits(geometry.block_bits, first_one) + "'";
    } else {
        plan.command.replace(plan.command.size() - 2U, 2U, "$1");
        const auto bytes = CeilDiv(geometry.block_bits, 8U);
        // A binary bits parameter packs the first digit into the low bit.
        const unsigned pattern = first_one ? 0x55U : 0xAAU;
        plan.payload = "$" + std::to_string(bytes) + "\r\n";
        plan.payload.append(bytes, static_cast<char>(pattern));
        const auto tail = geometry.block_bits % 8U;
        if (tail != 0U) plan.payload.back() = static_cast<char>(pattern & ((1U << tail) - 1U));
    }
    return plan;
}

[[nodiscard]] RequestPlan BlockGetPlan(std::int64_t x, std::int64_t y, const GeometryInfo& geometry) {
    return RequestPlan{
        .command = "GET BLOCK " + std::to_string(x) + " " + std::to_string(y) + " FROM default",
        .payload = {},
        .expected = ExpectedResponse{
            .kind = ExpectedResponse::Kind::kBlockValuesOrNull,
            .prefix = {},
            .length = CeilDiv(geometry.block_bits, static_cast<std::size_t>(8)),
        },
        .kind = RequestKind::kGetBlock,
    };
}

[[nodiscard]] ExpectedResponse AreaExpected(const GeometryInfo& geometry) {
    return ExpectedResponse{
        .kind = ExpectedResponse::Kind::kAreaArray,
        .prefix = {},
        .length = ChunkFormBytes(geometry),
    };
}

// A game world: each client is a player that walks one chunk at a time.
// Every 50 requests it moves and loads the chunks within 2 chunks of it
// (GET AREA AROUND), once saves its chunk whole (SET CHUNK), and otherwise writes
// (76%) and reads (20%) blocks within 2 chunks of it.
[[nodiscard]] RequestPlan WorldPlan(
    std::size_t request_index,
    std::mt19937& rng,
    ClientState& state,
    const ScenarioRegion& region,
    const GeometryInfo& geometry) {
    const std::size_t phase = request_index % 50U;
    if (phase == 0U) {
        std::uniform_int_distribution<int> step(-1, 1);
        state.player_cx = std::clamp<std::int64_t>(state.player_cx + step(rng), 0, region.chunks_x - 1);
        state.player_cy = std::clamp<std::int64_t>(state.player_cy + step(rng), 0, region.chunks_y - 1);
        RequestPlan plan;
        plan.command = "GET AREA AROUND " + std::to_string(state.player_cx) + " " +
                       std::to_string(state.player_cy) + " RADIUS 2 FROM default";
        plan.expected = AreaExpected(geometry);
        plan.kind = RequestKind::kGetArea;
        return plan;
    }
    if (phase == 25U) {
        return ChunkPutPlan(state.player_cx, state.player_cy, geometry, static_cast<std::uint8_t>(request_index));
    }
    const auto width = static_cast<std::int64_t>(geometry.chunk_width_blocks);
    const auto height = static_cast<std::int64_t>(geometry.chunk_height_blocks);
    std::uniform_int_distribution<std::int64_t> dx(-2 * width, 3 * width - 1);
    std::uniform_int_distribution<std::int64_t> dy(-2 * height, 3 * height - 1);
    const std::int64_t x = std::clamp<std::int64_t>(state.player_cx * width + dx(rng), 0, region.chunks_x * width - 1);
    const std::int64_t y = std::clamp<std::int64_t>(state.player_cy * height + dy(rng), 0, region.chunks_y * height - 1);
    if (phase % 5U == 1U) {
        return BlockGetPlan(x, y, geometry);
    }
    return BlockSetPlan(x, y, geometry, request_index);
}

// A shared canvas: clients write random blocks anywhere (95%), and one
// request in 20 reads a 4x4-chunk viewport (GET AREA).
[[nodiscard]] RequestPlan CanvasPlan(
    std::size_t request_index,
    std::mt19937& rng,
    const ScenarioRegion& region,
    const GeometryInfo& geometry) {
    if (request_index % 20U == 0U) {
        std::uniform_int_distribution<std::int64_t> cx(0, std::max<std::int64_t>(0, region.chunks_x - 4));
        std::uniform_int_distribution<std::int64_t> cy(0, std::max<std::int64_t>(0, region.chunks_y - 4));
        const std::int64_t x0 = cx(rng);
        const std::int64_t y0 = cy(rng);
        RequestPlan plan;
        const std::string x1 = std::to_string(std::min(x0 + 3, region.chunks_x - 1));
        const std::string y1 = std::to_string(std::min(y0 + 3, region.chunks_y - 1));
        plan.command =
            "GET AREA " + std::to_string(x0) + " " + std::to_string(y0) + " TO " + x1 + " " + y1 + " FROM default";
        plan.expected = AreaExpected(geometry);
        plan.kind = RequestKind::kGetArea;
        return plan;
    }
    std::uniform_int_distribution<std::int64_t> x(0, region.chunks_x * static_cast<std::int64_t>(geometry.chunk_width_blocks) - 1);
    std::uniform_int_distribution<std::int64_t> y(0, region.chunks_y * static_cast<std::int64_t>(geometry.chunk_height_blocks) - 1);
    return BlockSetPlan(x(rng), y(rng), geometry, request_index);
}

// A simulation step: each client sweeps the region from its own offset,
// reading a chunk whole and writing it back whole.
[[nodiscard]] RequestPlan SimulationPlan(
    std::size_t request_index,
    std::size_t client_id,
    const ScenarioRegion& region,
    const GeometryInfo& geometry) {
    const auto chunks = static_cast<std::size_t>(region.chunks_x * region.chunks_y);
    const std::size_t index = (client_id * 7919U + request_index / 2U) % chunks;
    const auto cx = static_cast<std::int64_t>(index) % region.chunks_x;
    const auto cy = static_cast<std::int64_t>(index) / region.chunks_x;
    if (request_index % 2U == 0U) {
        return ChunkGetPlan(cx, cy, geometry);
    }
    return ChunkPutPlan(cx, cy, geometry, static_cast<std::uint8_t>(request_index));
}

struct ScenarioPayload {
    std::size_t bytes = 0;
    std::string label;
};

[[nodiscard]] ScenarioPayload ScenarioPayloadInfo(
    Scenario scenario,
    const GeometryInfo& geometry) {
    switch (scenario) {
        case Scenario::kPing:
            return ScenarioPayload{0, "simple"};
        case Scenario::kSet:
            return ScenarioPayload{geometry.block_bits, "simple"};
        case Scenario::kGet:
            return ScenarioPayload{geometry.block_bits, "bulk-bytes(bits)"};
        case Scenario::kChunkGetState:
            return ScenarioPayload{ChunkFormBytes(geometry), "bulk-bytes(chunk form) or null"};
        case Scenario::kMixed:
            return ScenarioPayload{geometry.block_bits, "mixed(get/set)"};
        case Scenario::kWorld:
            return ScenarioPayload{geometry.block_bits, "world(set/get block, get area around, set chunk)"};
        case Scenario::kCanvas:
            return ScenarioPayload{geometry.block_bits, "canvas(set block, get area)"};
        case Scenario::kTakeover: return ScenarioPayload{0, "idle slot ownership cycle"};
        case Scenario::kSimulation:
            return ScenarioPayload{
                geometry.chunk_bytes + geometry.presence_bytes, "simulation(chunkget/chunkput state)"};
    }
    return ScenarioPayload{0, "unknown"};
}

[[nodiscard]] RequestPlan BuildPlainRequestPlan(
    Scenario scenario,
    std::size_t request_index,
    std::size_t client_id,
    std::mt19937& rng,
    ClientState& state,
    const Args& args,
    const GeometryInfo& geometry) {
    switch (scenario) {
        case Scenario::kWorld:
            return WorldPlan(request_index, rng, state, RegionFor(args, geometry), geometry);
        case Scenario::kCanvas:
            return CanvasPlan(request_index, rng, RegionFor(args, geometry), geometry);
        case Scenario::kSimulation:
            return SimulationPlan(request_index, client_id, RegionFor(args, geometry), geometry);
        default:
            break;
    }
    std::uniform_int_distribution<int> coords(0, static_cast<int>(args.keyspace - 1));
    const int x = coords(rng);
    const int y = coords(rng);

    switch (scenario) {
        case Scenario::kPing:
            return RequestPlan{
                .command = "PING",
                .payload = {},
                .expected = ExpectedResponse{
                    .kind = ExpectedResponse::Kind::kSimplePrefix,
                    .prefix = "+PONG",
                    .length = 0,
                },
            };
        case Scenario::kChunkGetState: {
            auto plan = ChunkGetPlan(x, y, geometry);
            plan.expected.kind = ExpectedResponse::Kind::kChunkFormOrNull;
            return plan;
        }
        case Scenario::kGet:
            return BlockGetPlan(x, y, geometry);
        case Scenario::kMixed:
            return (request_index % 10) < 7 ? BlockGetPlan(x, y, geometry)
                                            : BlockSetPlan(x, y, geometry, request_index);
        default:
            return BlockSetPlan(x, y, geometry, request_index);
    }
}

[[nodiscard]] RequestPlan BuildRequestPlan(
    Scenario scenario, std::size_t request_index, std::size_t client_id,
    std::mt19937& rng, ClientState& state, const Args& args, const GeometryInfo& geometry) {
    auto plan = BuildPlainRequestPlan(scenario, request_index, client_id, rng, state, args, geometry);
    if (plan.kind == RequestKind::kGetBlock) {
        plan.expected.with_version = args.with_metadata == "version" || args.with_metadata == "both";
        plan.expected.with_schema = args.with_metadata == "schema" || args.with_metadata == "both";
    } else if (plan.kind == RequestKind::kGetArea) {
        plan.expected.with_schema = args.with_metadata == "schema" || args.with_metadata == "both";
    }
    plan.expected.schema_version = geometry.schema_version;
    if (plan.expected.with_version) plan.command += " WITH VERSION";
    if (plan.expected.with_schema) plan.command += " WITH SCHEMA";
    return plan;
}

std::size_t ValidateResponse(
    Client& client,
    const ExpectedResponse& expected,
    std::string_view scenario_name, std::uint64_t* write_version = nullptr) {
    if (expected.with_version || expected.with_schema) {
        const auto count = client.ReadArrayHeader();
        if (count != 1U + static_cast<std::size_t>(expected.with_version) + static_cast<std::size_t>(expected.with_schema))
            throw std::runtime_error("invalid read metadata envelope");
        if (expected.with_version) {
            const auto version = ReadValue(client);
            if (version.type != '_') (void)Revision(version);
        }
        if (expected.with_schema && Revision(ReadValue(client)) != expected.schema_version)
            throw std::runtime_error("read schema disagrees with DESCRIBE");
    }
    switch (expected.kind) {
        case ExpectedResponse::Kind::kSimplePrefix: {
            const std::string line = TrimCrLf(client.ReadSimpleLine());
            if (line.rfind(expected.prefix, 0) != 0) {
                throw std::runtime_error(
                    "scenario=" + std::string(scenario_name) +
                    " validation failed: expected simple prefix '" + expected.prefix +
                    "', got '" + line + "'");
            }
            return 0;
        }
        case ExpectedResponse::Kind::kBlockValuesOrNull: {
            const std::string header = TrimCrLf(client.ReadReplyLine());
            if (header == "_") {
                return 0;
            }
            if (header != "*1") {
                throw std::runtime_error(
                    "scenario=" + std::string(scenario_name) + " validation failed: expected *1 or _, got '" +
                    header + "'");
            }
            const std::string payload = client.ReadBulkText();
            if (payload.size() != expected.length) {
                throw std::runtime_error(
                    "scenario=" + std::string(scenario_name) + " validation failed: expected " +
                    std::to_string(expected.length) + " bytes of bits, got " + std::to_string(payload.size()));
            }
            return 0;
        }
        case ExpectedResponse::Kind::kAreaArray: {
            const std::string header = TrimCrLf(client.ReadReplyLine());
            if (header.size() < 2 || header[0] != '*') {
                throw std::runtime_error(
                    "scenario=" + std::string(scenario_name) + " validation failed: expected an array, got '" +
                    header + "'");
            }
            const std::size_t items = std::stoull(header.substr(1));
            for (std::size_t i = 0; i < items; ++i) {
                const std::string triple = TrimCrLf(client.ReadReplyLine());
                const std::string cx = TrimCrLf(client.ReadReplyLine());
                const std::string cy = TrimCrLf(client.ReadReplyLine());
                const std::string form = client.ReadBulkText();
                if (triple != "*3" || cx.empty() || cx[0] != ':' || cy.empty() || cy[0] != ':' ||
                    form.size() != expected.length) {
                    throw std::runtime_error(
                        "scenario=" + std::string(scenario_name) + " validation failed: area entry " + triple + " " +
                        cx + " " + cy + " with " + std::to_string(form.size()) + " bytes");
                }
            }
            return items;
        }
        case ExpectedResponse::Kind::kInteger: {
            const std::string line = TrimCrLf(client.ReadReplyLine());
            if (line.size() < 2 || (line[0] != ':' && line[0] != '(')) {
                throw std::runtime_error(
                    "scenario=" + std::string(scenario_name) + " validation failed: expected :<version>, got '" +
                    line + "'");
            }
            const auto version = Unsigned(std::string_view(line).substr(1U));
            if (write_version) *write_version = version;
            return 0;
        }
        case ExpectedResponse::Kind::kChunkFormOrNull:
        case ExpectedResponse::Kind::kBulkBytesLength: {
            if (expected.kind == ExpectedResponse::Kind::kChunkFormOrNull) {
                const auto header = client.ReadReplyLine();
                if (header == "_\r\n") {
                    return 0;
                }
                client.Unread(header);
            }
            const auto payload = client.ReadBulkBytes();
            if (payload.size() != expected.length) {
                throw std::runtime_error(
                    "scenario=" + std::string(scenario_name) +
                    " validation failed: expected bulk bytes length " + std::to_string(expected.length) +
                    ", got " + std::to_string(payload.size()));
            }
            return 0;
        }
    }
    throw std::logic_error("unknown benchmark response kind");
}

// Writes every chunk of a grid scenario's region whole, so area reads and
// block reads find data; not timed.
void FillRegion(const Args& args, const GeometryInfo& geometry) {
    const ScenarioRegion region = RegionFor(args, geometry);
    Client client(args);
    Hello(client, args);
    constexpr std::size_t kWindow = 64;
    std::size_t in_flight = 0;
    for (std::int64_t cy = 0; cy < region.chunks_y; ++cy) {
        for (std::int64_t cx = 0; cx < region.chunks_x; ++cx) {
            const RequestPlan plan = ChunkPutPlan(cx, cy, geometry, static_cast<std::uint8_t>(cx + cy));
            client.SendLineWithPayload(plan.command, plan.payload);
            if (++in_flight == kWindow) {
                ValidateResponse(client, plan.expected, "fill");
                --in_flight;
            }
        }
    }
    const ExpectedResponse version = IntegerExpected();
    for (; in_flight > 0; --in_flight) {
        ValidateResponse(client, version, "fill");
    }
}

// One login as the bench user with a wrong password; returns the refusal, a
// failed login or, once the address is banned, the ban.
std::string FailedLogin(const Args& args) {
    Client client(args);
    const auto login = chunkdb::scram::StartClientLogin(args.user, chunkdb::scram::NewNonce());
    client.SendLineWithPayload("HELLO 3 USER " + args.user + " $1", "$" + std::to_string(login.first.size()) + "\r\n" + login.first);
    std::string reply = TrimCrLf(client.ReadReplyLine());
    if (reply.rfind("+SCRAM ", 0) == 0) {
        const auto final_message =
            chunkdb::scram::FinishClientLogin(login, args.password + "-wrong", reply.substr(7));
        client.SendLineWithPayload(
            "AUTH $1", "$" + std::to_string(final_message.message.size()) + "\r\n" + final_message.message);
        reply = TrimCrLf(client.ReadReplyLine());
    }
    if (reply.rfind("-ERR AUTH_FAILED", 0) != 0 && reply.rfind("-ERR RATE_LIMITED", 0) != 0)
        throw std::runtime_error("unexpected reply to a failed login: " + reply);
    return reply;
}

// Failed logins ban the bench's address; a login is refused with the ban's
// retry_after_ms until it ends. Waits for that, outside any timed window.
void AwaitLoginAfterBan(const Args& args) {
    for (int attempt = 0; attempt < 100; ++attempt) {
        Client client(args);
        try {
            Hello(client, args);
            return;
        } catch (const std::runtime_error& error) {
            const std::string_view text = error.what();
            const std::string_view key = "retry_after_ms=";
            const auto at = text.find(key);
            if (text.find("RATE_LIMITED") == std::string_view::npos || at == std::string_view::npos) throw;
            std::uint64_t wait_ms = 0;
            const auto digits = text.substr(at + key.size());
            (void)std::from_chars(digits.data(), digits.data() + digits.size(), wait_ms);
            std::this_thread::sleep_for(std::chrono::milliseconds(std::min<std::uint64_t>(wait_ms, 86400000U) + 1U));
        }
    }
    throw std::runtime_error("the failed logins' ban of this address did not end");
}

struct PendingRequest {
    Clock::time_point sent_at;
    ExpectedResponse expected;
    RequestKind kind = RequestKind::kPing;
};

struct ClientRequestSample {
    std::size_t request = 0U;
    RequestKind kind = RequestKind::kPing;
    std::optional<Clock::time_point> sent{}, send_return{}, first_byte{}, validated{};
};

struct ClientRequestTiming {
    std::shared_ptr<RequestTimingConnection> server{};
    std::vector<ClientRequestSample> samples{};
};

double TimingUs(Clock::duration elapsed) {
    return std::chrono::duration<double, std::micro>(elapsed).count();
}

double TimingUs(Clock::time_point start, Clock::time_point end) {
    return TimingUs(end - start);
}

std::optional<Clock::duration> PollerUnregisterTime(const ServerRequestSample& sample) {
    if (!sample.input_poller.unregister_time) return sample.handoff_unregister;
    return *sample.input_poller.unregister_time + sample.handoff_unregister.value_or(Clock::duration::zero());
}

void WriteIncompleteRequestTiming(std::ostream& out, std::size_t client, const ClientRequestSample& c,
    const ServerRequestSample& s) {
    out << "\nIncomplete request timing client=" << client << " request=" << c.request;
    if (!c.sent) return;
    out << " client_send_us=0" << std::fixed << std::setprecision(3);
    const auto mark = [&](const char* name, std::optional<Clock::time_point> stamp) {
        if (stamp) out << ' ' << name << "=" << TimingUs(*c.sent, *stamp);
    };
    if (s.input) out << " server_input_source=" << (s.polled ? "poll_ready" : "recv_return");
    mark("server_input_us", s.input);
    mark("server_read_start_us", s.read_started);
    mark("server_recv_return_us", s.received);
    mark("server_parsed_us", s.parsed);
    mark("server_unregister_start_us", s.unregistering);
    mark("server_unregister_return_us", s.unregistered);
    const auto duration = [&](const char* name, std::optional<Clock::duration> elapsed) {
        if (elapsed) out << ' ' << name << "=" << TimingUs(*elapsed);
    };
    duration("server_framing_us", s.framing);
    duration("server_payload_credit_wait_us", s.payload_credit_wait);
    duration("server_poller_register_us", s.input_poller.register_time);
    duration("server_poller_unregister_us", PollerUnregisterTime(s));
    if (s.dispatched) out << " server_dispatch_route=" << (s.direct ? "direct" : "fifo");
    mark("server_dispatch_us", s.dispatched);
    mark("server_worker_take_us", s.worker_took);
    mark("server_worker_start_us", s.worker_started);
    mark("server_execution_start_us", s.executing);
    mark("server_reply_built_us", s.built);
    mark("server_send_start_us", s.send_started);
    mark("server_write_return_us", s.written);
    mark("server_reply_drained_us", s.reply_drained);
    mark("server_handback_published_us", s.handback_published);
    mark("server_input_armed_us", s.input_armed);
    mark("client_send_return_us", c.send_return);
    mark("client_first_byte_us", c.first_byte);
}

// A failure snapshot includes every available interval and each incomplete
// sampled request. Successful runs wait for the last send return publication.
std::vector<RequestStageResult> SummarizeRequestTiming(const std::vector<ClientRequestTiming>& clients,
    std::chrono::milliseconds timeout, std::ostream* incomplete = nullptr, ScenarioResult* report = nullptr) {
    constexpr std::array names{
        "server_poll_ready_to_parsed", "server_recv_return_to_parsed", "server_parsed_to_execution",
        "server_execution", "server_reply_built_to_write_return", "client_send_to_first_byte",
        "client_send_to_server_poll_ready", "client_send_to_server_recv_return",
        "server_write_return_to_client_first_byte", "client_first_byte_to_validation", "client_send_to_validation",
        "client_send_syscalls", "client_send_return_to_validation", "server_reply_built_to_first_send",
        "server_successful_send_syscall",
        "server_poll_ready_to_read_begin", "server_read_begin_to_recv_return", "server_poll_recv_return_to_parsed",
        "server_parsed_to_unregister_begin", "server_handoff_unregister_call", "server_unregister_to_dispatch",
        "server_direct_dispatch_to_worker_start", "server_fifo_dispatch_to_worker_start", "server_worker_start_to_execution",
        "server_framing", "server_payload_credit_wait", "server_poller_register", "server_poller_unregister",
        "server_dispatch_to_worker_take", "server_worker_take_to_statement_start", "server_first_write_to_reply_drained",
        "server_reply_drained_to_handback", "server_handback_to_input_armed",
    };
    constexpr std::array<std::string_view, RequestStorageTiming::kPhases> storage_names{
        "file_write", "sync", "checkpoint_publish", "clock_wait", "chunk_lock_wait",
        "checkpoint_ownership_wait", "checkpoint_publish_wait", "wal_stream_wait", "wal_drain_other",
    };
    std::array<std::vector<double>, names.size()> stages;
    std::array<double, storage_names.size()> storage_totals{};
    const auto add = [&](std::size_t stage, std::optional<Clock::time_point> start,
        std::optional<Clock::time_point> end) {
        if (start && end) stages[stage].push_back(TimingUs(*start, *end));
    };
    const auto add_duration = [&](std::size_t stage, std::optional<Clock::duration> elapsed) {
        if (elapsed) stages[stage].push_back(TimingUs(*elapsed));
    };
    for (std::size_t id = 0; id < clients.size(); ++id) {
        const auto& client = clients[id];
        if (!client.server) continue;
        const auto server = incomplete ? client.server->Snapshot() : client.server->Take(timeout);
        if (!incomplete && server.size() != client.samples.size()) throw std::logic_error("unpaired request timing samples");
        for (const auto& c : client.samples) {
            const auto& s = server[client.server->SampleSlot(c.request)];
            add(s.polled ? 0 : 1, s.input, s.parsed);
            add(2, s.parsed, s.executing);
            add(3, s.executing, s.built);
            add(4, s.built, s.written);
            add(5, c.sent, c.first_byte);
            add(s.polled ? 6 : 7, c.sent, s.input);
            add(8, s.written, c.first_byte);
            add(9, c.first_byte, c.validated);
            add(10, c.sent, c.validated);
            add(11, c.sent, c.send_return);
            add(12, c.send_return, c.validated);
            add(13, s.built, s.send_started);
            add(14, s.write_attempt, s.written);
            if (report && s.executing && s.built) {
                SlowRequestStorage* row = nullptr;
                if (c.send_return && c.validated && *c.validated - *c.send_return >= std::chrono::milliseconds(100)) {
                    row = &report->slow_request_storage.emplace_back(SlowRequestStorage{
                        .client = id, .request = c.request,
                        .latency_us = TimingUs(*c.send_return, *c.validated),
                        .execution_us = TimingUs(*s.executing, *s.built),
                        .kind = kRequestNames[static_cast<std::size_t>(c.kind)],
                    });
                    if (s.input) {
                        row->phases.emplace_back("send_return_to_server_input_us", TimingUs(*c.send_return, *s.input));
                        row->phases.emplace_back("server_input_to_execution_us", TimingUs(*s.input, *s.executing));
                    } else {
                        row->phases.emplace_back("send_return_to_execution_us", TimingUs(*c.send_return, *s.executing));
                    }
                    if (c.first_byte) {
                        row->phases.emplace_back("reply_built_to_first_byte_us", TimingUs(*s.built, *c.first_byte));
                        row->phases.emplace_back("first_byte_to_validation_us", TimingUs(*c.first_byte, *c.validated));
                    } else {
                        row->phases.emplace_back("reply_built_to_validation_us", TimingUs(*s.built, *c.validated));
                    }
                }
                double measured = 0.0;
                for (std::size_t phase = 0; phase < storage_names.size(); ++phase) {
                    const double elapsed = std::chrono::duration<double, std::micro>(s.storage.elapsed[phase]).count();
                    storage_totals[phase] += elapsed;
                    if (row) row->phases.emplace_back(std::string(storage_names[phase]) + "_us", elapsed);
                    measured += elapsed;
                }
                if (row) row->phases.emplace_back("unmeasured_execution_us", std::max(0.0, row->execution_us - measured));
            }
            add(15, s.input, s.read_started);
            add(16, s.read_started, s.received);
            add(17, s.received, s.parsed);
            add(18, s.parsed, s.unregistering);
            add(19, s.unregistering, s.unregistered);
            add(20, s.unregistered, s.dispatched);
            add(s.direct ? 21 : 22, s.dispatched, s.worker_started);
            add(23, s.worker_started, s.executing);
            add_duration(24, s.framing);
            add_duration(25, s.payload_credit_wait);
            add_duration(26, s.input_poller.register_time);
            add_duration(27, PollerUnregisterTime(s));
            add(28, s.dispatched, s.worker_took);
            add(29, s.worker_took, s.worker_started);
            add(30, s.written, s.reply_drained);
            add(31, s.reply_drained, s.handback_published);
            add(32, s.handback_published, s.input_armed);
            if (incomplete && !c.validated) WriteIncompleteRequestTiming(*incomplete, id, c, s);
        }
    }
    if (report)
        for (std::size_t phase = 0; phase < storage_names.size(); ++phase)
            report->storage_phase_totals_us.emplace_back(storage_names[phase], storage_totals[phase]);
    std::vector<RequestStageResult> result;
    for (std::size_t i = 0; i < stages.size(); ++i) {
        auto& stage = stages[i];
        std::sort(stage.begin(), stage.end());
        result.push_back({.name = names[i], .samples = stage.size(),
            .p50_us = PercentileFromSorted(stage, 50.0), .p99_us = PercentileFromSorted(stage, 99.0),
            .max_us = stage.empty() ? std::nullopt : std::optional{stage.back()}});
    }
    return result;
}

void WriteRequestStages(std::ostream& out, const std::vector<RequestStageResult>& stages) {
    for (const auto& stage : stages) {
        out << stage.name << " samples=" << stage.samples;
        if (stage.samples) out << std::fixed << std::setprecision(3)
            << " p50_us=" << stage.p50_us << " p99_us=" << stage.p99_us;
        if (stage.max_us) out << " max_us=" << *stage.max_us;
        out << "\n";
    }
}

void WriteStagesJson(std::ostream& out, const std::vector<RequestStageResult>& stages) {
    out << "{";
    for (std::size_t i = 0U; i < stages.size(); ++i) {
        const auto& stage = stages[i];
        out << (i ? "," : "") << "\"" << stage.name << "\":{\"samples\":" << stage.samples;
        if (stage.samples) out << std::fixed << std::setprecision(3)
            << ",\"p50_us\":" << stage.p50_us << ",\"p99_us\":" << stage.p99_us;
        if (stage.max_us) out << ",\"max_us\":" << *stage.max_us;
        out << "}";
    }
    out << "}";
}

struct ThreadWork {
    std::size_t client_id = 0;
    std::size_t request_count = 0;
    std::size_t first_request = 0U;
};

[[nodiscard]] std::vector<ThreadWork> BuildWorkSplit(
    std::size_t requests,
    std::size_t clients) {
    std::vector<ThreadWork> split;
    split.reserve(clients);
    const std::size_t base = requests / clients;
    const std::size_t extra = requests % clients;
    for (std::size_t i = 0; i < clients; ++i) {
        split.push_back(ThreadWork{
            .client_id = i,
            .request_count = base + (i < extra ? 1U : 0U),
            .first_request = i * base + std::min(i, extra),
        });
    }
    return split;
}

[[nodiscard]] std::size_t CountActiveWorkers(const std::vector<ThreadWork>& split) {
    std::size_t active = 0;
    for (const auto& work : split) {
        if (work.request_count != 0) {
            ++active;
        }
    }
    return active;
}

void WriteSystemStats(std::ostream& out, const std::vector<std::pair<std::string, std::string>>& stats) {
    out << "System:";
    for (const auto& [name, value] : stats) out << " " << name << "=" << value;
}

[[nodiscard]] ScenarioResult RunScenarioWithWatches(
    Scenario scenario,
    const Args& args,
    const GeometryInfo& geometry,
    const SystemWindow::EngineStats& engine_stats,
    std::vector<OwnedWatchSlot>& slots,
    const detail::WatchClock& watch_now,
    const detail::WorkerLauncher& worker_launcher,
    const std::shared_ptr<ServerRequestTiming>& timing, WatchStageObserver* observer) {
    const auto payload = ScenarioPayloadInfo(scenario, geometry);
    const auto work_split = BuildWorkSplit(args.requests, args.clients);
    auto measured_geometry = geometry;
    if (args.track_write_delivery) measured_geometry.block_write_line_limit -= std::string_view(" TAG $1").size();
    if (IsGridScenario(scenario)) {
        FillRegion(args, geometry);
    }

    std::optional<detail::WatchWriteAudit> audit;
    if (args.track_write_delivery && !args.watch_table.empty()) audit.emplace(args.requests);
    std::vector<std::unique_ptr<WatchingClient>> watches;
    if (!args.watch_table.empty()) {
        watches.reserve(args.watch_count);
        for (std::size_t i = 0; i < args.watch_count; ++i) {
            watches.push_back(std::make_unique<WatchingClient>(args, i, slots.empty() ? nullptr : &slots[i], watch_now,
                audit ? &*audit : nullptr, observer));
        }
    }
    // Logged in before the timed window and silent through it; closed after it.
    std::vector<std::unique_ptr<Client>> idle;
    idle.reserve(args.idle_connections);
    for (std::size_t i = 0; i < args.idle_connections; ++i) {
        idle.push_back(std::make_unique<Client>(args));
        Hello(*idle.back(), args);
    }

    std::vector<ClientRequestTiming> client_timings(timing ? work_split.size() : 0U);
    server_detail::ReceiveSpinCounter client_spin(ThreadCpuSeconds);
    std::mutex latencies_mutex;
    std::vector<double> latencies_ms;
    latencies_ms.reserve(args.requests);
    const auto chunk_blocks = geometry.chunk_width_blocks * geometry.chunk_height_blocks;
    std::size_t completed_blocks = 0;
    std::size_t returned_area_chunks = 0;
    std::size_t response_bytes = 0;
    std::size_t metadata_envelopes = 0;
    std::optional<std::uint64_t> write_frontier;
    std::array<std::size_t, kRequestNames.size()> request_mix{};

    std::atomic<std::size_t> max_in_flight{0};
    std::size_t request_bursts = 0U;
    std::atomic<bool> failed{false};
    std::mutex error_mutex;
    std::string first_error;
    // The --failed-logins clients start once every measured client has logged in.
    const auto measured_clients = CountActiveWorkers(work_split);
    std::mutex login_mutex;
    std::condition_variable_any login_changed;
    std::stop_source cancellation;
    std::size_t logged_in = 0;
    bool measured_done = false;
    std::atomic<std::size_t> failed_logins{0};
    double client_cpu_s = 0.0;

    std::optional<SystemWindow> system_window;
    if (args.system_stats) system_window.emplace(engine_stats);
    const auto usage_start = args.report_cpu ? SampleProcessUsage() : ProcessUsage{};
    const bool track_watch_cpu = observer && args.report_cpu && args.system_stats;
    const auto watch_cpu_start = track_watch_cpu ? observer->SampleCpu() : WatchStageObserver::CpuSample{};
    const auto start = Clock::now();
    bench::WorkerPool workers(work_split.size(), cancellation);
    bench::WorkerPool failing(args.failed_logins, cancellation);
    const auto launch = [&](detail::WorkerGroup group, auto work) {
        if (worker_launcher) return worker_launcher(group, cancellation.get_token(), std::move(work));
        return std::jthread(std::move(work));
    };

    for (const auto& work : work_split) {
        if (work.request_count == 0) {
            continue;
        }
        workers.Start([&, work](std::stop_token stop) {
            if (stop.stop_requested()) return;
            const auto cpu_start = args.report_cpu ? ThreadCpuSeconds() : std::nullopt;
            try {
                Client client(args);
                std::uint64_t connection_id = 0U;
                Hello(client, args, timing ? &connection_id : nullptr);
                if (timing) {
                    auto& trace = client_timings[work.client_id];
                    trace.server = std::make_shared<RequestTimingConnection>(
                        work.client_id, work.request_count, args.request_timing_every);
                    trace.samples.reserve(trace.server->count());
                    timing->Register(connection_id, trace.server);
                }
                {
                    std::lock_guard lock(login_mutex);
                    ++logged_in;
                }
                login_changed.notify_all();

                std::mt19937 rng(
                    args.seed ^
                    static_cast<std::uint32_t>((work.client_id + 1U) * 2654435761ULL) ^
                    static_cast<std::uint32_t>(static_cast<int>(scenario) * 2246822519ULL));

                const ScenarioRegion region = RegionFor(args, geometry);
                ClientState state{
                    .player_cx = static_cast<std::int64_t>(work.client_id) % region.chunks_x,
                    .player_cy = static_cast<std::int64_t>(work.client_id / static_cast<std::size_t>(region.chunks_x)) %
                                 region.chunks_y,
                };
                std::vector<double> local_latencies_ms;
                local_latencies_ms.reserve(work.request_count);
                std::size_t local_max_in_flight = 0;
                std::size_t local_bursts = 0U;
                std::size_t local_blocks = 0;
                std::size_t local_area_chunks = 0;
                std::size_t local_response_bytes = 0;
                std::size_t local_metadata_envelopes = 0;
                std::optional<std::uint64_t> local_write_frontier;
                std::array<std::size_t, kRequestNames.size()> local_mix{};

                const auto consume = [&](Clock::time_point sent_at, const ExpectedResponse& expected, RequestKind kind,
                    std::size_t request = 0U, std::optional<Clock::time_point> write_started = std::nullopt) {
                    const auto before_bytes = client.consumed_bytes();
                    std::uint64_t write_version = 0;
                    const auto area_chunks = ValidateResponse(client, expected, ScenarioName(scenario), &write_version);
                    if (IsWriteRequest(kind))
                        local_write_frontier = std::max(local_write_frontier.value_or(0U), write_version);
                    local_response_bytes += client.consumed_bytes() - before_bytes;
                    if (expected.with_version || expected.with_schema) ++local_metadata_envelopes;
                    ++local_mix[static_cast<std::size_t>(kind)];
                    switch (kind) {
                        case RequestKind::kPing: break;
                        case RequestKind::kSetBlock:
                        case RequestKind::kGetBlock: ++local_blocks; break;
                        case RequestKind::kSetChunk:
                        case RequestKind::kGetChunk: local_blocks += chunk_blocks; break;
                        case RequestKind::kGetArea:
                            local_area_chunks += area_chunks;
                            local_blocks += area_chunks * chunk_blocks;
                            break;
                    }
                    const auto now = Clock::now();
                    if (write_started) audit->Write(request, write_version, *write_started, now);
                    const auto latency_ms =
                        std::chrono::duration<double, std::milli>(now - sent_at).count();
                    local_latencies_ms.push_back(latency_ms);
                    return now;
                };

                const auto send_request = [&]<bool Measure>(const RequestPlan& plan,
                    std::optional<Clock::time_point>* started = nullptr) {
                    if (plan.payload.empty()) client.SendLine<Measure>(plan.command, started);
                    else client.SendLineWithPayload<Measure>(plan.command, plan.payload, started);
                };
                const auto run_sequential = [&]<bool Measure, bool Spin>() {
                    const auto gap = std::chrono::milliseconds(args.request_gap_ms);
                    // A rate is an open schedule: a late request does not move the ones after it.
                    const auto slot = [&](std::size_t request) {
                        return std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(
                            static_cast<double>(request * args.clients + work.client_id) / static_cast<double>(args.request_rate)));
                    };
                    std::optional<std::condition_variable_any> pace;
                    std::mutex pace_mutex;
                    const auto schedule_start = Clock::now();
                    Clock::time_point next_send = schedule_start;
                    if (args.request_gap_ms != 0U || args.request_rate != 0U) pace.emplace();
                    if (args.request_rate != 0U) next_send += slot(0U);
                    const auto plan_next = [&](Clock::time_point completed, std::size_t i) {
                        next_send = args.request_rate != 0U ? schedule_start + slot(i + 1U) : completed + gap;
                    };
                    [[maybe_unused]] std::size_t quick_replies = 0U;
                    [[maybe_unused]] const auto read_first = [&]([[maybe_unused]] Clock::time_point sent_at,
                        std::optional<Clock::time_point>& first_byte) {
                        if constexpr (Spin) {
                            const auto deadline = sent_at + std::chrono::microseconds(args.client_recv_spin_us);
                            if (quick_replies == server_detail::kReceiveSpinWarmReads)
                                client.SpinForFirstReply(deadline, stop, client_spin);
                            client.ReadFirstReplyBytes(first_byte);
                            quick_replies = server_detail::ReceiveSpinStreak(quick_replies, *first_byte <= deadline);
                        } else client.ReadFirstReplyBytes(first_byte);
                    };
                    for (std::size_t i = 0; i < work.request_count; ++i) {
                        if (stop.stop_requested()) return false;
                        auto plan = BuildRequestPlan(scenario, i, work.client_id, rng, state, args, measured_geometry);
                        const auto request = work.first_request + i;
                        const bool tagged = args.track_write_delivery && IsWriteRequest(plan.kind);
                        if (tagged) TagWrite(plan, request);
                        const bool track = tagged && audit.has_value();
                        if (pace && (i != 0U || args.request_rate != 0U)) {
                            std::unique_lock lock(pace_mutex);
                            (void)pace->wait_until(lock, stop, next_send, [] { return false; });
                            if (stop.stop_requested()) return false;
                        }
                        if constexpr (Measure) {
                            auto& trace = client_timings[work.client_id];
                            if (trace.server->Samples(i)) {
                                auto& sample = trace.samples.emplace_back(ClientRequestSample{.request = i, .kind = plan.kind});
                                send_request.template operator()<true>(plan, &sample.sent);
                                sample.send_return = Clock::now();
                                read_first(*sample.send_return, sample.first_byte);
                                const auto completed = consume(*sample.send_return, plan.expected, plan.kind,
                                    request, track ? sample.sent : std::nullopt);
                                sample.validated = completed;
                                if (pace) plan_next(completed, i);
                                continue;
                            }
                        }
                        std::optional<Clock::time_point> write_started;
                        if (track) send_request.template operator()<true>(plan, &write_started);
                        else send_request.template operator()<false>(plan);
                        const auto sent_at = Clock::now();
                        if constexpr (Spin) {
                            std::optional<Clock::time_point> first_byte;
                            read_first(sent_at, first_byte);
                        }
                        const auto completed = consume(sent_at, plan.expected, plan.kind, request, write_started);
                        if (pace) plan_next(completed, i);
                    }
                    local_max_in_flight = 1U;
                    return true;
                };

                const auto run_pipeline = [&] {
                    std::deque<PendingRequest> pending;
                    const auto consume_one = [&] {
                        const auto request = std::move(pending.front());
                        pending.pop_front();
                        consume(request.sent_at, request.expected, request.kind);
                    };
                    // Keep a burst within one server input fill. A larger request
                    // goes alone, so its reply can drain before more input is sent.
                    constexpr std::size_t kBurstBytes = 4096U;
                    std::string burst;
                    const auto send_burst = [&] {
                        if (burst.empty()) return true;
                        if (stop.stop_requested()) return false;
                        client.SendBurst(burst);
                        ++local_bursts;
                        const auto sent_at = Clock::now();
                        burst.clear();
                        for (auto& request : pending) request.sent_at = sent_at;
                        while (!pending.empty()) {
                            if (stop.stop_requested()) return false;
                            consume_one();
                        }
                        return true;
                    };
                    for (std::size_t i = 0; i < work.request_count; ++i) {
                        if (stop.stop_requested()) return false;
                        const RequestPlan plan = BuildRequestPlan(scenario, i, work.client_id, rng, state, args, geometry);
                        if (args.pipeline_burst) {
                            const auto bytes = plan.command.size() + 2U + (plan.payload.empty() ? 0U : plan.payload.size() + 2U);
                            if (bytes > kBurstBytes - burst.size() && !send_burst()) return false;
                            burst.append(plan.command).append("\r\n");
                            if (!plan.payload.empty()) burst.append(plan.payload).append("\r\n");
                        } else {
                            send_request.template operator()<false>(plan);
                        }
                        pending.push_back(PendingRequest{
                            .sent_at = args.pipeline_burst ? Clock::time_point{} : Clock::now(),
                            .expected = plan.expected,
                            .kind = plan.kind,
                        });
                        local_max_in_flight = std::max(local_max_in_flight, pending.size());

                        if (args.pipeline_burst) {
                            if ((pending.size() >= args.pipeline || burst.size() >= kBurstBytes) && !send_burst()) return false;
                        } else if (pending.size() >= args.pipeline) {
                            consume_one();
                        }
                    }
                    if (!send_burst()) return false;
                    while (!pending.empty()) {
                        if (stop.stop_requested()) return false;
                        consume_one();
                    }
                    return true;
                };
                if (args.pipeline == 1U && !args.pipeline_burst) {
                    const bool complete = args.client_recv_spin_us
                        ? (timing ? run_sequential.template operator()<true, true>()
                                  : run_sequential.template operator()<false, true>())
                        : (timing ? run_sequential.template operator()<true, false>()
                                  : run_sequential.template operator()<false, false>());
                    if (!complete) return;
                } else if (!run_pipeline()) return;
                const double cpu_s = args.report_cpu ? detail::CpuCounterDelta(cpu_start, ThreadCpuSeconds()) : 0.0;

                {
                    std::lock_guard lock(latencies_mutex);
                    completed_blocks += local_blocks;
                    request_bursts += local_bursts;
                    returned_area_chunks += local_area_chunks;
                    response_bytes += local_response_bytes;
                    metadata_envelopes += local_metadata_envelopes;
                    if (args.report_cpu) client_cpu_s += cpu_s;
                    if (local_write_frontier) write_frontier = std::max(write_frontier.value_or(0U), *local_write_frontier);
                    for (std::size_t i = 0; i < request_mix.size(); ++i) request_mix[i] += local_mix[i];
                    latencies_ms.insert(
                        latencies_ms.end(),
                        local_latencies_ms.begin(),
                        local_latencies_ms.end());
                }

                std::size_t observed = max_in_flight.load(std::memory_order_relaxed);
                while (observed < local_max_in_flight &&
                       !max_in_flight.compare_exchange_weak(
                           observed,
                           local_max_in_flight,
                           std::memory_order_relaxed,
                           std::memory_order_relaxed)) {
                }
            } catch (const std::exception& e) {
                failed.store(true, std::memory_order_release);
                (void)cancellation.request_stop();
                std::lock_guard lock(error_mutex);
                if (first_error.empty()) {
                    first_error = e.what();
                }
            }
        }, [&](auto worker) { return launch(detail::WorkerGroup::kMeasured, std::move(worker)); });
    }
    for (std::size_t i = 0; i < args.failed_logins; ++i) {
        failing.Start([&](std::stop_token stop) {
            {
                std::unique_lock lock(login_mutex);
                if (!login_changed.wait(lock, stop, [&] { return logged_in == measured_clients || measured_done; }))
                    return;
            }
            // Each client makes at least one attempt; one after the measured
            // clients finish is outside the timed window.
            try {
                for (bool more = true; more && !stop.stop_requested();) {
                    (void)FailedLogin(args);
                    failed_logins.fetch_add(1U, std::memory_order_relaxed);
                    std::lock_guard lock(login_mutex);
                    more = !measured_done;
                }
            } catch (const std::exception& e) {
                failed.store(true, std::memory_order_release);
                (void)cancellation.request_stop();
                std::lock_guard lock(error_mutex);
                if (first_error.empty()) first_error = std::string("failed-login client: ") + e.what();
            }
        }, [&](auto worker) { return launch(detail::WorkerGroup::kFailedLogin, std::move(worker)); });
    }
    workers.Wait();
    const auto writes_end = WatchingClient::EndWrites(watches, write_frontier, args, observer);
    const auto end = writes_end.at;
    const auto& usage_end = writes_end.process;
    for (auto& slot : slots)
        if (slot.metrics)
            for (std::size_t i = 0U; i < slot.metrics_at_writes_end.size(); ++i)
                slot.metrics_at_writes_end[i] = slot.metrics->values[i].load(std::memory_order_relaxed);
    {
        std::lock_guard lock(login_mutex);
        measured_done = true;
    }
    login_changed.notify_all();
    std::vector<std::pair<std::string, std::string>> system_stats;
    if (system_window) {
        const auto writes = request_mix[static_cast<std::size_t>(RequestKind::kSetBlock)] +
                            request_mix[static_cast<std::size_t>(RequestKind::kSetChunk)];
        system_stats = system_window->Finish(latencies_ms.size() == args.requests ? std::optional{writes} : std::nullopt);
    }
    failing.Wait();
    if (args.failed_logins != 0U && !failed.load(std::memory_order_acquire)) AwaitLoginAfterBan(args);

    if (failed.load(std::memory_order_acquire)) {
        auto message = "scenario=" + std::string(ScenarioName(scenario)) +
            " failed: " + (first_error.empty() ? std::string("unknown error") : first_error);
        std::ostringstream details;
        if (!system_stats.empty()) {
            details << '\n';
            WriteSystemStats(details, system_stats);
        }
        if (timing) {
            std::ostringstream incomplete;
            const auto stages = SummarizeRequestTiming(client_timings, std::chrono::milliseconds(0), &incomplete);
            details << "\nRequest timing before failure:\n";
            WriteRequestStages(details, stages);
            details << incomplete.str();
        }
        throw std::runtime_error(message + details.str());
    }
    if (latencies_ms.size() != args.requests) {
        throw std::runtime_error(
            "scenario=" + std::string(ScenarioName(scenario)) +
            " completed requests mismatch: expected=" + std::to_string(args.requests) +
            " got=" + std::to_string(latencies_ms.size()));
    }

    std::sort(latencies_ms.begin(), latencies_ms.end());

    ScenarioResult result;
    result.name = ScenarioName(scenario);
    result.completed_requests = latencies_ms.size();
    result.completed_blocks = completed_blocks;
    result.returned_area_chunks = returned_area_chunks;
    result.response_bytes = response_bytes;
    result.metadata_envelopes = metadata_envelopes;
    result.failed_logins = failed_logins.load();
    if (args.report_cpu) {
        RecordProcessUsage(result, usage_start, usage_end);
        result.client_cpu_s = client_cpu_s;
    }
    result.blocks_per_request = static_cast<double>(completed_blocks) / result.completed_requests;
    for (std::size_t i = 0; i < request_mix.size(); ++i) result.request_mix.emplace_back(kRequestNames[i], request_mix[i]);
    result.duration_s = std::chrono::duration<double>(end - start).count();
    result.throughput_req_s =
        result.duration_s > 0.0
            ? static_cast<double>(result.completed_requests) / result.duration_s
            : 0.0;
    result.throughput_blocks_s = result.duration_s > 0.0 ? static_cast<double>(completed_blocks) / result.duration_s : 0.0;
    result.latency_min_ms = latencies_ms.empty() ? 0.0 : latencies_ms.front();
    result.latency_max_ms = latencies_ms.empty() ? 0.0 : latencies_ms.back();
    result.latency_avg_ms =
        latencies_ms.empty()
            ? 0.0
            : (std::accumulate(latencies_ms.begin(), latencies_ms.end(), 0.0) /
               static_cast<double>(latencies_ms.size()));
    result.latency_p50_ms = PercentileFromSorted(latencies_ms, 50.0);
    result.latency_p95_ms = PercentileFromSorted(latencies_ms, 95.0);
    result.latency_p99_ms = PercentileFromSorted(latencies_ms, 99.0);
    result.percentiles_ms.reserve(kPercentiles.size());
    for (const double p : kPercentiles) {
        result.percentiles_ms.push_back({p, PercentileFromSorted(latencies_ms, p)});
    }
    if (system_window) {
        // Requests of 100 ms or more and their total time.
        const auto slow = std::lower_bound(latencies_ms.begin(), latencies_ms.end(), 100.0);
        system_stats.emplace_back("requests_over_100ms", std::to_string(latencies_ms.end() - slow));
        std::ostringstream slow_s;
        slow_s << std::fixed << std::setprecision(6) << std::accumulate(slow, latencies_ms.end(), 0.0) / 1000.0;
        system_stats.emplace_back("requests_over_100ms_s", slow_s.str());
        result.system_stats = std::move(system_stats);
    }
    result.payload_bytes = payload.bytes;
    result.payload_label = payload.label;
    result.max_in_flight = max_in_flight.load(std::memory_order_relaxed);
    result.request_bursts = request_bursts;
    if (args.client_recv_spin_us) result.client_recv_spin = SpinReport(client_spin);
    if (timing) result.request_stages = SummarizeRequestTiming(client_timings,
        std::chrono::milliseconds(args.io_timeout_ms), nullptr, &result);
    result.keepalive = true;
    for (const auto& watch : watches) watch->Drain(write_frontier);
    if (args.report_cpu && !watches.empty()) {
        // Tracking has one reader. Use its first arrival, even if the
        // coordinator was still collecting stats or sorting latencies.
        const auto drained = audit ? watches.front()->TrackedDrain() : WatchingClient::Sample(Clock::now(), args, nullptr);
        if (usage_end.cpu_s && drained.process.cpu_s)
            result.watch_drain_cpu_s = detail::CpuCounterDelta(usage_end.cpu_s, drained.process.cpu_s);
        if (track_watch_cpu) {
            observer->AppendCpuWindow(result.system_stats, watch_cpu_start, writes_end.threads, "_cpu_s");
            observer->AppendCpuWindow(result.system_stats, watch_cpu_start, drained.threads, "_through_drain_cpu_s");
            if (drained.threads.sender || drained.threads.feed_io || drained.threads.reader)
                result.system_stats.emplace_back("watch_through_drain_s",
                    std::to_string(std::chrono::duration<double>(drained.at - start).count()));
        }
    }
    for (const auto& watch : watches) watch->Unwatch();
    for (const auto& watch : watches) watch->WaitForUnwatch();
    for (const auto& watch : watches) watch->Finish(&result, start, end);
    return result;
}

[[nodiscard]] ScenarioResult RunScenario(
    Scenario scenario, const Args& args, const GeometryInfo& geometry,
    const SystemWindow::EngineStats& engine_stats, const detail::WatchClock& watch_now,
    const detail::WorkerLauncher& worker_launcher,
    const std::shared_ptr<ServerRequestTiming>& timing, WatchStageObserver* observer, BenchSlotObserver* slot_observer) {
    std::vector<OwnedWatchSlot> slots;
    if (args.watch_slots && !args.watch_table.empty()) {
        Client metadata(args);
        Hello(metadata, args);
        const auto epoch = DescribeEpoch(metadata, args.watch_table);
        const auto prefix = "bench_" + StoreIdHex(NewStoreId()) + "_";
        slots.reserve(args.watch_count);
        for (std::size_t i = 0; i < args.watch_count; ++i) slots.push_back({prefix + std::to_string(i), epoch});
    }
    if (slot_observer) {
        for (auto& slot : slots) slot.metrics = std::make_shared<SlotDeliveryMetrics>();
        slot_observer->Expect(slots);
    }
    ScenarioResult result;
    try {
        result = RunScenarioWithWatches(scenario, args, geometry, engine_stats, slots, watch_now, worker_launcher, timing, observer);
    } catch (const std::exception& error) {
        // The scenario has already closed its watch sockets and joined the
        // readers. Use a fresh session even when WATCH or UNWATCH failed.
        try {
            DropWatchSlots(args, slots);
        } catch (const std::exception& cleanup) {
            throw std::runtime_error(std::string(error.what()) + "; slot cleanup failed: " + cleanup.what());
        }
        throw;
    }
    DropWatchSlots(args, slots);
    if (slot_observer)
        for (auto& watcher : result.watchers)
            if (watcher.slot) AddSlotStats(watcher, slots.at(watcher.index));
    return result;
}

// Error fields precede the human message. Unknown fields may appear in any
// order; the known reason must occur exactly once with valid percent encoding.
bool TakeoverTerminal(std::string_view line) {
    std::istringstream input{std::string(line)};
    std::string marker, code, token;
    if (!(input >> marker >> code) || marker != "-ERR" || code != "KILLED") return false;
    std::optional<std::string> reason;
    const auto hex = [](char digit) -> int {
        if (digit >= '0' && digit <= '9') return digit - '0';
        if (digit >= 'a' && digit <= 'f') return digit - 'a' + 10;
        if (digit >= 'A' && digit <= 'F') return digit - 'A' + 10;
        return -1;
    };
    while (input >> token) {
        const auto equal = token.find('=');
        if (equal == std::string::npos) break; // The remaining tokens are message text.
        const auto key = token.substr(0, equal);
        if (key.empty() || key.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") != std::string::npos)
            return false;
        std::string value;
        for (std::size_t i = equal + 1U; i < token.size(); ++i) {
            if (token[i] == '%') {
                if (token.size() - i < 3U || hex(token[i + 1U]) < 0 || hex(token[i + 2U]) < 0) return false;
                value += static_cast<char>(hex(token[i + 1U]) * 16 + hex(token[i + 2U])); i += 2U;
            } else {
                const auto byte = static_cast<unsigned char>(token[i]);
                if (byte <= 0x20U || byte >= 0x7fU || byte == '=') return false;
                value += token[i];
            }
        }
        if (key == "reason") { if (reason) return false; reason = std::move(value); }
    }
    return reason && *reason == "slot_takeover";
}

// Idle takeover measures an accepted new owner plus the old peer's closure.
// There are no delivered mutations and no ACKs; no unsent revision is ACKed.
[[nodiscard]] ScenarioResult RunTakeover(const Args& args) {
    Client admin(args);
    Hello(admin, args);
    const std::string slot = "bench_" + std::to_string(Clock::now().time_since_epoch().count());
    admin.SendLine("CREATE SLOT '" + slot + "' ON default");
    if (TrimCrLf(admin.ReadSimpleLine()) != "+OK") throw std::runtime_error("takeover CREATE SLOT failed");
    auto owner = std::make_unique<Client>(args);
    Hello(*owner, args);
    owner->SendLine("WATCH default SLOT '" + slot + "'");
    const auto baseline = WatchStart(*owner);
    admin.SendLine("SHOW SLOTS ON default");
    const auto slots = ReadValue(admin);
    if (slots.type != '*') throw std::runtime_error("invalid SHOW SLOTS reply");
    bool found = false;
    for (const auto& record : slots.children) {
        if (std::string_view(Field(record, "name").text) != slot) continue;
        if (found || std::string_view(Field(record, "epoch").text) != baseline.epoch ||
            Revision(Field(record, "acked")) != baseline.revision)
            throw std::runtime_error("takeover baseline disagrees with persisted slot frontier");
        found = true;
    }
    if (!found) throw std::runtime_error("takeover slot missing from SHOW SLOTS");
    std::vector<double> latencies;
    latencies.reserve(args.requests);
    ScenarioResult result; result.name = "takeover"; result.max_in_flight = 1;
    result.payload_label = "ownership_cycles (connect+HELLO+WATCH TAKEOVER+old closure), ACKs=0";
    const auto usage_start = args.report_cpu ? SampleProcessUsage() : ProcessUsage{};
    const auto cpu_start = args.report_cpu ? ThreadCpuSeconds() : std::nullopt;
    const auto start = Clock::now();
    for (std::size_t i = 0; i < args.requests; ++i) {
        const auto cycle_start = Clock::now();
        auto next = std::make_unique<Client>(args);
        Hello(*next, args);
        next->SendLine("WATCH default SLOT '" + slot + "' TAKEOVER");
        const auto position = WatchStart(*next);
        if (position.epoch != baseline.epoch || position.revision != baseline.revision)
            throw std::runtime_error("idle takeover start changed the slot frontier");
        const auto old_before = owner->consumed_bytes();
        const auto deadline = Clock::now() + std::chrono::milliseconds(args.io_timeout_ms);
        const std::atomic<Clock::duration::rep> old_deadline{deadline.time_since_epoch().count()};
        owner->SetStopDeadline(&old_deadline);
        bool killed = false;
        for (;;) {
            if (Clock::now() >= deadline || !owner->WaitReply(std::chrono::milliseconds(args.io_timeout_ms)))
                throw std::runtime_error("takeover waited for old owner closure past its I/O deadline");
            try {
                const auto line = owner->ReadReplyLine();
                if (line.size() < 2U || line.substr(line.size() - 2U) != "\r\n")
                    throw std::runtime_error("invalid takeover terminal line terminator");
                const auto trimmed = TrimCrLf(line);
                if (!trimmed.empty() && trimmed.front() == '-') {
                    if (killed || !TakeoverTerminal(trimmed)) throw std::runtime_error("invalid takeover terminal error fields");
                    killed = true; continue;
                }
                owner->Unread(line);
                const auto push = ReadValue(*owner);
                if (killed || push.type != '>' || push.children.size() < 3U ||
                    push.children[0].type != '$' || push.children[0].text != "progress" ||
                    push.children[1].type != '$' || std::string_view(push.children[1].text) != baseline.epoch ||
                    Revision(push.children[2]) != baseline.revision)
                    throw std::runtime_error("unexpected idle takeover terminal event");
            } catch (const PeerClosed&) { break; }
        }
        result.response_bytes += next->consumed_bytes() + owner->consumed_bytes() - old_before;
        owner = std::move(next);
        latencies.push_back(std::chrono::duration<double, std::milli>(Clock::now() - cycle_start).count());
    }
    const auto end = Clock::now();
    if (args.report_cpu) {
        const auto cpu_end = ThreadCpuSeconds();
        RecordProcessUsage(result, usage_start, SampleProcessUsage());
        result.client_cpu_s = detail::CpuCounterDelta(cpu_start, cpu_end);
    }
    owner->SendLine("UNWATCH");
    const auto cleanup_deadline = Clock::now() + std::chrono::milliseconds(args.io_timeout_ms);
    const std::atomic<Clock::duration::rep> cleanup_read_deadline{cleanup_deadline.time_since_epoch().count()};
    owner->SetStopDeadline(&cleanup_read_deadline);
    for (;;) {
        if (Clock::now() >= cleanup_deadline) throw std::runtime_error("takeover waited for UNWATCH cleanup past deadline");
        const auto reply = ReadValue(*owner);
        if (reply.type == '+' && reply.text == "OK") break;
        if (reply.type != '>' || reply.children.size() < 3U || reply.children[0].type != '$' || reply.children[0].text != "progress" ||
            reply.children[1].type != '$' || std::string_view(reply.children[1].text) != baseline.epoch || Revision(reply.children[2]) != baseline.revision)
            throw std::runtime_error("takeover cleanup received an unexpected event");
    }
    owner.reset();
    admin.SendLine("DROP SLOT '" + slot + "' ON default");
    if (TrimCrLf(admin.ReadSimpleLine()) != "+OK") throw std::runtime_error("takeover DROP SLOT failed");
    std::sort(latencies.begin(), latencies.end());
    result.ownership_cycles = latencies.size();
    result.completed_requests = latencies.size() * (args.user.empty() ? 2U : 3U);
    result.duration_s = std::chrono::duration<double>(end - start).count();
    result.throughput_req_s = result.duration_s > 0.0 ? result.completed_requests / result.duration_s : 0.0;
    result.request_mix = {{"hello", args.requests}, {"watch_takeover", args.requests}};
    if (!args.user.empty()) result.request_mix.emplace_back("auth", args.requests);
    result.latency_min_ms = latencies.front(); result.latency_max_ms = latencies.back();
    result.latency_avg_ms = std::accumulate(latencies.begin(), latencies.end(), 0.0) / latencies.size();
    result.latency_p50_ms = PercentileFromSorted(latencies, 50.0);
    result.latency_p95_ms = PercentileFromSorted(latencies, 95.0);
    result.latency_p99_ms = PercentileFromSorted(latencies, 99.0);
    for (const auto p : kPercentiles) result.percentiles_ms.emplace_back(p, PercentileFromSorted(latencies, p));
    return result;
}

void ValidateEnabledArgs(const Args& args, bool geometry_flags_supplied = false) {
    if (args.port == 0 && args.server_mode != ServerMode::kSpawn)
        throw std::invalid_argument("--port 0 requires --server-mode spawn");
    const bool takeover = std::find(args.tests.begin(), args.tests.end(), Scenario::kTakeover) != args.tests.end();
    if (args.request_gap_ms > 86400000U)
        throw std::invalid_argument("--request-gap-ms must be between 0 and 86400000");
    if (args.request_gap_ms && (args.pipeline != 1U || args.pipeline_burst || takeover))
        throw std::invalid_argument("--request-gap-ms requires pipeline depth 1, no --pipeline-burst and no takeover");
    if (args.request_rate > 1000000000U)
        throw std::invalid_argument("--request-rate must be between 0 and 1000000000");
    if (args.request_rate && (args.request_gap_ms || args.pipeline != 1U || args.pipeline_burst || takeover))
        throw std::invalid_argument("--request-rate requires pipeline depth 1, no --request-gap-ms, no --pipeline-burst and no takeover");
    if (args.create_default && args.server_mode != ServerMode::kExternal)
        throw std::invalid_argument("--create-default requires --server-mode external");
    if (args.tls) {
#ifndef CHUNKDB_WITH_OPENSSL
        throw std::invalid_argument("chunks:// requires a build with OpenSSL support");
#else
        if (args.tls_ca_file.empty()) throw std::invalid_argument("chunks:// requires --tls-ca-file");
        if (args.server_mode != ServerMode::kExternal || args.pipeline != 1U || args.pipeline_burst ||
            args.client_recv_spin_us || !args.watch_table.empty() || takeover)
            throw std::invalid_argument("chunks:// requires an external server, pipeline depth 1 and no burst, receive spin, watches or takeover");
#endif
    } else if (!args.tls_ca_file.empty()) throw std::invalid_argument("--tls-ca-file requires a chunks:// URI");
    if (args.request_timing_every != 0U &&
        (args.server_mode != ServerMode::kSpawn || args.pipeline != 1U || args.pipeline_burst ||
         std::find(args.tests.begin(), args.tests.end(), Scenario::kTakeover) != args.tests.end()))
        throw std::invalid_argument("--request-timing requires spawn, pipeline depth 1, no --pipeline-burst and no takeover");
    if (args.request_timing_fifo && args.request_timing_every == 0U)
        throw std::invalid_argument("--request-timing-fifo requires --request-timing");
    if (args.server_recv_spin_us > kMaxReceiveSpinUs || args.client_recv_spin_us > kMaxReceiveSpinUs)
        throw std::invalid_argument("receive spin bounds must be between 0 and 200 microseconds");
#ifdef _WIN32
    if (args.server_recv_spin_us != 0U)
        throw std::invalid_argument("--server-recv-spin-us requires a POSIX server");
#endif
    if (args.server_recv_spin_us && args.server_mode != ServerMode::kSpawn)
        throw std::invalid_argument("--server-recv-spin-us requires --server-mode spawn");
    if (args.client_recv_spin_us &&
        (args.pipeline != 1U || args.pipeline_burst ||
         std::find(args.tests.begin(), args.tests.end(), Scenario::kTakeover) != args.tests.end()))
        throw std::invalid_argument("--client-recv-spin-us requires pipeline depth 1, no --pipeline-burst and no takeover");
    if (args.keyspace == 0 || args.keyspace > static_cast<std::size_t>(std::numeric_limits<int>::max()))
        throw std::invalid_argument("--keyspace must be between 1 and " + std::to_string(std::numeric_limits<int>::max()));
    if (args.server_mode != ServerMode::kSpawn && (geometry_flags_supplied || args.chunk_blocks != 16U || args.block_bits != 16U))
        throw std::invalid_argument("--chunk-blocks and --block-bits require --server-mode spawn");
    if (!args.archive_dir.empty() && args.server_mode != ServerMode::kSpawn)
        throw std::invalid_argument("--archive-dir requires --server-mode spawn");
    if (args.server_mode != ServerMode::kSpawn && args.shared_durability_log_for_new_tables.has_value()) {
        const auto* flag = *args.shared_durability_log_for_new_tables ? "--shared-durability-log" : "--no-shared-durability-log";
        throw std::invalid_argument(std::string(flag) + " requires --server-mode spawn");
    }
    if (args.shared_durability_segment_bytes) {
        if (args.server_mode != ServerMode::kSpawn)
            throw std::invalid_argument("--shared-durability-segment-bytes requires --server-mode spawn");
        if (*args.shared_durability_segment_bytes < kMinSharedDurabilitySegmentBytes ||
            *args.shared_durability_segment_bytes > kMaxSharedDurabilitySegmentBytes)
            throw std::invalid_argument("--shared-durability-segment-bytes must be 1048576..67108864");
    }
    if (args.wal_durability_timing && (args.server_mode != ServerMode::kSpawn || !args.system_stats))
        throw std::invalid_argument("--wal-durability-timing requires --server-mode spawn and --system-stats");
    if (args.background_maintenance && args.server_mode != ServerMode::kSpawn)
        throw std::invalid_argument("--background-maintenance requires --server-mode spawn");
    if (args.foreground_relaxed_checkpoints && args.server_mode != ServerMode::kSpawn)
        throw std::invalid_argument("--foreground-relaxed-checkpoints requires --server-mode spawn");
    if (args.with_metadata != "none" && args.with_metadata != "version" &&
        args.with_metadata != "schema" && args.with_metadata != "both") throw std::invalid_argument("invalid --with value");
    if (args.watch_mode != "ordinary" && args.watch_mode != "progress" &&
        args.watch_mode != "filtered" && args.watch_mode != "chunks") throw std::invalid_argument("invalid --watch-mode value");
    if (args.watch_mode != "ordinary" && args.watch_table != "default")
        throw std::invalid_argument("enabled watch modes require --watch default");
    if (args.watch_delivery != "strict" && args.watch_delivery != "measure")
        throw std::invalid_argument("invalid --watch-delivery value");
    if (args.watch_delivery == "measure" && args.watch_table.empty())
        throw std::invalid_argument("--watch-delivery measure requires --watch");
    if (args.track_write_delivery) {
        if (args.pipeline != 1U || args.pipeline_burst ||
            std::find(args.tests.begin(), args.tests.end(), Scenario::kTakeover) != args.tests.end())
            throw std::invalid_argument("--track-write-delivery requires pipeline depth 1, no --pipeline-burst and no takeover");
        if (!args.watch_table.empty() && (args.watch_table != "default" || args.watch_count != 1U ||
            args.watch_mode != "ordinary" || args.watch_delivery != "measure"))
            throw std::invalid_argument("--track-write-delivery requires one unfiltered --watch default in measure mode or no watch");
    }
    if (args.watch_stage_timing &&
        (args.server_mode != ServerMode::kSpawn || !args.track_write_delivery || args.watch_table.empty() || args.watch_slots))
        throw std::invalid_argument("--watch-stage-timing requires spawn mode, --track-write-delivery and one ordinary watch without a slot");
    if (std::find(args.tests.begin(), args.tests.end(), Scenario::kTakeover) != args.tests.end() &&
        (args.clients != 1U || args.pipeline != 1U || !args.watch_table.empty() || args.with_metadata != "none"))
        throw std::invalid_argument("takeover requires clients=1, pipeline=1, no --watch or --with");
    if (args.failed_logins != 0U && args.user.empty())
        throw std::invalid_argument("--failed-logins requires --user");
    if (args.failed_logins != 0U && std::find(args.tests.begin(), args.tests.end(), Scenario::kTakeover) != args.tests.end())
        throw std::invalid_argument("--failed-logins does not run with takeover");
    if (args.idle_connections != 0U && std::find(args.tests.begin(), args.tests.end(), Scenario::kTakeover) != args.tests.end())
        throw std::invalid_argument("--idle-connections does not run with takeover");
}

void WaitForServerReady(const Args& args) {
    std::string last_error = "unknown";
    for (int attempt = 0; attempt < 100; ++attempt) {
        try {
            Client client(args);
            Hello(client, args);
            client.SendLine("PING");
            const std::string pong = TrimCrLf(client.ReadSimpleLine());
            if (pong.rfind("+PONG", 0) == 0) {
                return;
            }
            last_error = "unexpected PING response: " + pong;
        } catch (const std::exception& e) {
            last_error = e.what();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    throw std::runtime_error("failed to connect to spawned benchmark server: " + last_error);
}

}  // namespace

GeometryConfig SpawnGeometry(const Args& args) {
    RequireGeometrySize(args.chunk_blocks, "--chunk-blocks", kMaxSquareChunkSide);
    RequireGeometrySize(args.block_bits, "--block-bits", kMaxFixedBitsPerBlock);
    const GeometryConfig config{
        .large_chunk_width_chunks = 8U,
        .large_chunk_height_chunks = 8U,
        .chunk_width_blocks = static_cast<std::uint32_t>(args.chunk_blocks),
        .chunk_height_blocks = static_cast<std::uint32_t>(args.chunk_blocks),
        .block_bits = static_cast<std::uint32_t>(args.block_bits),
        .dims = 2U,
        .chunk_depth_blocks = 1U,
        .large_chunk_depth_chunks = 1U,
    };
    (void)Geometry(config);
    return config;
}

const char* ServerModeName(ServerMode mode) noexcept {
    switch (mode) {
        case ServerMode::kExternal:
            return "external";
        case ServerMode::kSpawn:
            return "spawn";
    }
    return "unknown";
}

const char* OutputModeName(OutputMode mode) noexcept {
    switch (mode) {
        case OutputMode::kHuman:
            return "human";
        case OutputMode::kJson:
            return "json";
    }
    return "unknown";
}

const char* ScenarioName(Scenario scenario) noexcept {
    switch (scenario) {
        case Scenario::kPing:
            return "ping";
        case Scenario::kSet:
            return "set";
        case Scenario::kGet:
            return "get";
        case Scenario::kChunkGetState:
            return "chunkgetstate";
        case Scenario::kMixed:
            return "mixed";
        case Scenario::kWorld:
            return "world";
        case Scenario::kCanvas:
            return "canvas";
        case Scenario::kSimulation:
            return "simulation";
        case Scenario::kTakeover: return "takeover";
    }
    return "unknown";
}

std::vector<Scenario> DefaultScenarios() {
    return {
        Scenario::kPing,
        Scenario::kSet,
        Scenario::kGet,
        Scenario::kChunkGetState,
        Scenario::kMixed,
    };
}

std::string UsageText() {
    std::ostringstream out;
    out
        << "Usage: chunkdb_server_bench [options]\n"
        << "  --server-mode <external|spawn>   default: external\n"
        << "  --uri <chunk[s]://host:port/>    optional endpoint URI\n"
        << "  --tls-ca-file <PEM>             verify an external chunks:// endpoint with TLS 1.3\n"
        << "                                   requires depth 1, no burst, spin, watch or takeover\n"
        << "  --create-default                create the benchmark table on a fresh external server\n"
        << "  --host <host>                    default: 127.0.0.1\n"
        << "  --port <port>                    default: 4242; 0 with --server-mode spawn\n"
        << "                                   listens on a free port\n"
        << "  --clients <N>                    default: 50\n"
        << "  --pipeline <N>                   default: 1\n"
        << "  --request-gap-ms <N>            pause after each depth-one reply before the next request\n"
        << "  --request-rate <N>              send N requests/s in all, spread over the clients; 0 sends without a pause\n"
        << "  --request-timing <N>             sample one in N requests (spawn, depth 1)\n"
        << "  --request-timing-fifo            use the shared worker queue for the timing control\n"
        << "  --pipeline-burst                 send up to N requests in one batch, then read replies\n"
        << "                                   batches up to 4096 bytes; larger requests are sent alone\n"
        << "  --io-timeout-ms <N>              send/receive wait: 1..86400000 ms (default: 5000);\n"
        << "                                   also configures the spawned server\n"
        << "  --requests <N>                   default: 5000\n"
        << "  --ops <N>                        alias for --requests\n"
        << "  --tests <list>                   comma list: ping,set,get,chunkgetstate,mixed,\n"
        << "                                   world,canvas,simulation (grid workloads over keyspace x\n"
        << "                                   keyspace blocks, filled before they are timed)\n"
        << "  --keyspace <N>                   default: 512\n"
        << "  --seed <N>                       default: 1337\n"
        << "  --durability-mode <mode>         spawn mode: relaxed (default), fsync-wal, fsync-checkpoint\n"
        << "  --archive-dir <path>             spawn mode: archive sealed WAL segments there\n"
        << "  --archive-interval-ms <N>        spawn mode: archive pass interval (default: 1000)\n"
        << "  --watch <table>[:N][:slots]      N watches (default 1) read pushes after each scenario\n"
        << "                                   warmup; with slots, each owns a durable slot and ACKs\n"
        << "  --watch-mode <mode>              report-only: ordinary (default), progress, filtered, chunks\n"
        << "  --watch-delivery <strict|measure> strict (default): a resync or a drain longer than\n"
        << "                                   --io-timeout-ms fails; measure: counts resyncs, waits\n"
        << "                                   while pushes arrive, reports each watch\n"
        << "  --track-write-delivery          tag timed writes and verify exact sends to one ordinary default watch\n"
        << "  --watch-stage-timing            spawn: trace stages of tracked delivery to one ordinary watch\n"
        << "  --slot-create-timeout-ms <N>     measure: CREATE SLOT reply wait (default: 600000)\n"
        << "  --with <none|version|schema|both> report-only metadata on applicable block/area reads\n"
        << "  --tests takeover                report-only idle ownership cycles; clients/pipeline must be 1\n"
        << "  --server-recv-spin-us <us>        spawn: POSIX worker receive spin (0-200, default: 0)\n"
        << "  --client-recv-spin-us <us>        client first-reply receive spin (0-200, default: 0)\n"
        << "  --server-workers <N>             spawn mode: statement worker threads (default: 4)\n"
        << "  --chunk-blocks <N>               spawn mode: N x N blocks (1..1024, default: 16)\n"
        << "  --block-bits <N>                 spawn mode: bits(N) blocks (1..65535, default: 16)\n"
        << "                                   Combined chunk payload must fit in 64 MiB.\n"
        << "  --failed-logins <N>              report-only: N clients log in with a wrong password\n"
        << "                                   beside the measured clients; requires --user\n"
        << "  --system-stats                   report-only: process and machine counters of each window\n"
        << "                                   except takeover, plus engine counters, WAL flush and sync ratios,\n"
        << "                                   and close time in spawn mode\n"
        << "  --shared-durability-log          use shared durability for eligible spawned fsync-wal tables (server default)\n"
        << "  --no-shared-durability-log       use native WAL for spawned fsync-wal tables\n"
        << "  --shared-durability-segment-bytes <N> shared segment target in spawn mode (default 16777216)\n"
        << "  --wal-durability-timing          time WAL syncs and shared-group queueing with --system-stats\n"
        << "  --background-maintenance        enable background maintenance on the spawned server\n"
        << "  --foreground-relaxed-checkpoints run due relaxed checkpoints inline in spawn mode\n"
        << "  --report-cpu                     report-only: process, client and watch CPU seconds\n"
        << "  --idle-connections <N>           N more connections log in before each scenario and stay\n"
        << "                                   idle until it ends; an external server's\n"
        << "                                   --idle-connection-timeout-ms must outlast the run\n"
        << "  --user <name>                    log in as this user (also from --uri)\n"
        << "  --password-file <path>           the user's password (first line)\n"
        << "  --log-level <info|warn|error>    default: info\n"
        << "  --output <human|json>            default: human\n";
    return out.str();
}

Args ParseArgs(int argc, char** argv) {
    std::vector<std::string> args;
    args.reserve(static_cast<std::size_t>(argc));
    for (int i = 0; i < argc; ++i) {
        args.emplace_back(argv[i] == nullptr ? "" : argv[i]);
    }
    return ParseArgs(args);
}

Args ParseArgs(const std::vector<std::string>& argv) {
    Args args;
    args.tests = DefaultScenarios();
    std::optional<ConnectionUri> parsed_uri;
    bool host_overridden = false;
    bool port_overridden = false;
    bool user_overridden = false;
    bool geometry_flags_supplied = false;

    for (std::size_t i = 1; i < argv.size(); ++i) {
        const std::string& arg = argv[i];
        auto require_value = [&](const char* name) -> std::string {
            if (i + 1 >= argv.size()) {
                throw std::invalid_argument(std::string("missing value for ") + name);
            }
            ++i;
            return argv[i];
        };

        if (arg == "--help" || arg == "-h") {
            args.show_help = true;
            return args;
        }
        if (arg == "--server-mode") {
            args.server_mode = ParseServerMode(require_value("--server-mode"));
            continue;
        }
        if (arg == "--uri") {
            parsed_uri = ParseConnectionUri(require_value("--uri"));
            continue;
        }
        if (arg == "--tls-ca-file") {
            args.tls_ca_file = require_value("--tls-ca-file");
            continue;
        }
        if (arg == "--create-default") {
            args.create_default = true;
            continue;
        }
        if (arg == "--host") {
            args.host = require_value("--host");
            host_overridden = true;
            continue;
        }
        if (arg == "--port") {
            // 0 asks the spawned server for a free port. External mode rejects it.
            args.port = ParseSize<std::uint16_t>(require_value("--port"), "--port", 0);
            port_overridden = true;
            continue;
        }
        if (arg == "--clients") {
            args.clients = ParseSize(require_value("--clients"), "--clients");
            continue;
        }
        if (arg == "--pipeline") {
            args.pipeline = ParseSize(require_value("--pipeline"), "--pipeline");
            continue;
        }
        if (arg == "--request-gap-ms") {
            args.request_gap_ms = ParseSize(require_value("--request-gap-ms"), "--request-gap-ms", 0U);
            continue;
        }
        if (arg == "--request-rate") {
            args.request_rate = ParseSize(require_value("--request-rate"), "--request-rate", 0U);
            continue;
        }
        if (arg == "--request-timing") {
            args.request_timing_every = ParseSize(require_value("--request-timing"), "--request-timing");
            if (args.request_timing_every == 0U) throw std::invalid_argument("--request-timing must be > 0");
            continue;
        }
        if (arg == "--request-timing-fifo") {
            args.request_timing_fifo = true;
            continue;
        }
        if (arg == "--pipeline-burst") {
            args.pipeline_burst = true;
            continue;
        }
        if (arg == "--requests" || arg == "--ops") {
            const std::string value = require_value(arg.c_str());
            args.requests = ParseSize(value, arg.c_str());
            continue;
        }
        if (arg == "--tests") {
            const auto tokens = SplitCsv(require_value("--tests"));
            if (tokens.empty()) {
                throw std::invalid_argument("--tests must not be empty");
            }
            std::vector<Scenario> parsed;
            parsed.reserve(tokens.size());
            for (const auto& token : tokens) {
                parsed.push_back(ParseScenarioToken(token));
            }
            args.tests = std::move(parsed);
            continue;
        }
        if (arg == "--keyspace") {
            args.keyspace = ParseSize(require_value("--keyspace"), "--keyspace");
            continue;
        }
        if (arg == "--seed") {
            args.seed = ParseSize<std::uint32_t>(require_value("--seed"), "--seed", 0);
            continue;
        }
        if (arg == "--watch") {
            args.watch_table = require_value("--watch");
            if (args.watch_table.ends_with(":slots")) {
                args.watch_slots = true;
                args.watch_table.resize(args.watch_table.size() - 6U);
            }
            if (const auto colon = args.watch_table.find(':'); colon != std::string::npos) {
                args.watch_count = ParseSize(std::string_view(args.watch_table).substr(colon + 1U), "--watch");
                args.watch_table.resize(colon);
            }
            if (args.watch_table.empty() || args.watch_table.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") != std::string::npos ||
                (args.watch_table.front() >= '0' && args.watch_table.front() <= '9'))
                throw std::invalid_argument("--watch takes a lowercase table name");
            continue;
        }
        if (arg == "--with") {
            args.with_metadata = require_value("--with");
            if (args.with_metadata != "none" && args.with_metadata != "version" &&
                args.with_metadata != "schema" && args.with_metadata != "both")
                throw std::invalid_argument("invalid --with value");
            continue;
        }
        if (arg == "--watch-mode") {
            args.watch_mode = require_value("--watch-mode");
            if (args.watch_mode != "ordinary" && args.watch_mode != "progress" &&
                args.watch_mode != "filtered" && args.watch_mode != "chunks")
                throw std::invalid_argument("invalid --watch-mode value");
            continue;
        }
        if (arg == "--watch-delivery") {
            args.watch_delivery = require_value("--watch-delivery");
            if (args.watch_delivery != "strict" && args.watch_delivery != "measure")
                throw std::invalid_argument("invalid --watch-delivery value");
            continue;
        }
        if (arg == "--track-write-delivery") {
            args.track_write_delivery = true;
            continue;
        }
        if (arg == "--watch-stage-timing") {
            args.watch_stage_timing = true;
            continue;
        }
        if (arg == "--slot-create-timeout-ms") {
            args.slot_create_timeout_ms = ParseSize<std::size_t>(
                require_value("--slot-create-timeout-ms"), "--slot-create-timeout-ms", 1, 86400000);
            continue;
        }
        if (arg == "--io-timeout-ms") {
            args.io_timeout_ms = ParseSize<std::size_t>(require_value("--io-timeout-ms"), "--io-timeout-ms", 1, 86400000);
            continue;
        }
        if (arg == "--server-recv-spin-us") {
            args.server_recv_spin_us = ParseSize<std::size_t>(
                require_value("--server-recv-spin-us"), arg.c_str(), 0U, kMaxReceiveSpinUs);
            continue;
        }
        if (arg == "--client-recv-spin-us") {
            args.client_recv_spin_us = ParseSize<std::size_t>(
                require_value("--client-recv-spin-us"), arg.c_str(), 0U, kMaxReceiveSpinUs);
            continue;
        }
        if (arg == "--server-workers") {
            args.server_workers = ParseSize(require_value("--server-workers"), "--server-workers");
            continue;
        }
        if (arg == "--chunk-blocks" || arg == "--block-bits") {
            const bool chunk_blocks = arg == "--chunk-blocks";
            const auto value = require_value(arg.c_str());
            auto& width = chunk_blocks ? args.chunk_blocks : args.block_bits;
            width = ParseSize<std::size_t>(value, arg.c_str(), 1,
                                           chunk_blocks ? kMaxSquareChunkSide : kMaxFixedBitsPerBlock);
            geometry_flags_supplied = true;
            continue;
        }
        if (arg == "--failed-logins") {
            args.failed_logins = ParseSize(require_value("--failed-logins"), "--failed-logins");
            continue;
        }
        if (arg == "--system-stats") {
            args.system_stats = true;
            continue;
        }
        if (arg == "--shared-durability-log" || arg == "--no-shared-durability-log") {
            args.shared_durability_log_for_new_tables = arg == "--shared-durability-log";
            continue;
        }
        if (arg == "--shared-durability-segment-bytes") {
            args.shared_durability_segment_bytes = ParseSize<std::uint64_t>(require_value(arg.c_str()), arg.c_str());
            continue;
        }
        if (arg == "--wal-durability-timing") {
            args.wal_durability_timing = true;
            continue;
        }
        if (arg == "--background-maintenance") {
            args.background_maintenance = true;
            continue;
        }
        if (arg == "--foreground-relaxed-checkpoints") {
            args.foreground_relaxed_checkpoints = true;
            continue;
        }
        if (arg == "--idle-connections") {
            args.idle_connections = ParseSize(require_value("--idle-connections"), "--idle-connections");
            continue;
        }
        if (arg == "--durability-mode") {
            args.durability_mode = require_value("--durability-mode");
            (void)ParseDurabilityMode(args.durability_mode);
            continue;
        }
        if (arg == "--archive-dir") {
            args.archive_dir = require_value("--archive-dir");
            if (args.archive_dir.empty()) throw std::invalid_argument("--archive-dir must not be empty");
            continue;
        }
        if (arg == "--archive-interval-ms") {
            args.archive_interval_ms = ParseSize<std::uint64_t>(
                require_value("--archive-interval-ms"), "--archive-interval-ms", 100, 86400000);
            continue;
        }
        if (arg == "--user") {
            args.user = require_value("--user");
            user_overridden = true;
            continue;
        }
        if (arg == "--password-file") {
            args.password = ReadFirstLineSecret(require_value("--password-file"), "--password-file");
            continue;
        }
        if (arg == "--log-level") {
            args.log_level = ParseLogLevel(require_value("--log-level"));
            continue;
        }
        if (arg == "--report-cpu") {
            args.report_cpu = true;
            continue;
        }
        if (arg == "--output") {
            args.output_mode = ParseOutputMode(require_value("--output"));
            continue;
        }

        throw std::invalid_argument("unknown argument: " + arg);
    }

    if (parsed_uri.has_value()) {
        args.tls = parsed_uri->secure;
        if (!host_overridden) {
            args.host = parsed_uri->host;
        }
        if (!port_overridden) {
            args.port = parsed_uri->port;
        }
        if (!user_overridden && !parsed_uri->user.empty()) {
            args.user = parsed_uri->user;
            // --password-file wins over a password in the URI.
            if (args.password.empty()) {
                args.password = parsed_uri->password;
            }
        }
    }

    if (args.host.empty()) {
        throw std::invalid_argument("--host must not be empty");
    }
    if (args.clients == 0) {
        throw std::invalid_argument("--clients must be > 0");
    }
    if (args.pipeline == 0) {
        throw std::invalid_argument("--pipeline must be > 0");
    }
    if (args.requests == 0) {
        throw std::invalid_argument("--requests must be > 0");
    }
    if (args.tests.empty()) {
        throw std::invalid_argument("--tests must not be empty");
    }
    ValidateEnabledArgs(args, geometry_flags_supplied);
    if (args.server_mode == ServerMode::kSpawn) (void)SpawnGeometry(args);
    return args;
}

BenchmarkReport Run(const Args& requested) {
    return detail::RunWithWatchClock(requested, [](std::size_t) { return Clock::now(); });
}

BenchmarkReport detail::RunWithWatchClock(const Args& requested, const WatchClock& watch_now,
    const WorkerLauncher& worker_launcher, FeedDeliveryTestHook* spawn_hook) {
    ValidateEnabledArgs(requested);
    if (requested.watch_stage_timing && spawn_hook)
        throw std::invalid_argument("watch stage timing requires exclusive use of the feed I/O observer");
    const auto spawn_geometry = requested.server_mode == ServerMode::kSpawn ? SpawnGeometry(requested) : GeometryConfig{};
    // A spawned server on port 0 sets the port the clients use.
    Args args = requested;
    if (args.server_recv_spin_us || args.client_recv_spin_us) args.report_cpu = true;
    if (args.io_timeout_ms == 0 || args.io_timeout_ms > 86400000) {
        throw std::invalid_argument("--io-timeout-ms must be between 1 and 86400000");
    }
    ScopedSocketPlatform socket_platform;
    (void)socket_platform;
    SetLogLevel(args.log_level);

    BenchmarkReport report;
    report.source_commit = CHUNKDB_BENCH_SOURCE_COMMIT;
    report.source_state = CHUNKDB_BENCH_SOURCE_STATE;
    report.benchmark_source_sha256 = CHUNKDB_BENCH_SOURCE_SHA256;
    report.build_type = CHUNKDB_BENCH_BUILD_TYPE;
    report.server_mode = args.server_mode;
    report.spawned_server = false;
    report.host = args.host;
    report.port = args.port;
    report.requested_clients = args.clients;
    report.active_clients = 0;
    report.pipeline = args.pipeline;
    report.pipeline_burst = args.pipeline_burst;
    report.request_timing_every = args.request_timing_every;
    report.background_maintenance = args.background_maintenance;
    report.request_timing_fifo = args.request_timing_fifo;
    report.server_recv_spin_us = args.server_recv_spin_us;
    report.client_recv_spin_us = args.client_recv_spin_us;
    report.io_timeout_ms = args.io_timeout_ms;
    report.requests = args.requests;
    report.keyspace = args.keyspace;
    report.seed = args.seed;
    report.with_metadata = args.with_metadata;
    report.watch_mode = args.watch_mode;
    report.watch_delivery = args.watch_delivery;
    report.track_write_delivery = args.track_write_delivery;
    report.watch_stage_timing = args.watch_stage_timing;
    report.watch_table = args.watch_table;
    report.failed_login_clients = args.failed_logins;
    report.report_cpu = args.report_cpu;
    report.idle_connections = args.idle_connections;
    report.request_gap_ms = args.request_gap_ms;
    report.request_rate = args.request_rate;
    report.tls = args.tls;
    if (!args.watch_table.empty()) {
        report.watch = args.watch_table;
        if (args.watch_count != 1U || args.watch_slots) report.watch += ":" + std::to_string(args.watch_count);
        if (args.watch_slots) report.watch += ":slots";
    }

    // The spawned server's table, for the engine counters of --system-stats.
    TableCatalog* stats_catalog = nullptr;
    const SystemWindow::EngineStats engine_stats = [&]() -> std::optional<StoreRuntimeStats> {
        if (stats_catalog == nullptr) return std::nullopt;
        const auto table = stats_catalog->Find("default");
        if (!table) return std::nullopt;
        const auto lease = table->Acquire();
        if (!lease) return std::nullopt;
        return lease->store().RuntimeStats();
    };
    const auto timing = args.request_timing_every ? std::make_shared<ServerRequestTiming>(args.request_timing_fifo) : nullptr;
    const auto server_spin = args.server_recv_spin_us
        ? std::make_shared<server_detail::ReceiveSpinCounter>(ThreadCpuSeconds) : nullptr;
    // Hooks can remain loaded until the spawned transports and feed stop.
    std::vector<std::unique_ptr<WatchStageObserver>> watch_observers;
    BenchSlotObserver slot_observer;
    const bool observe_slots = args.system_stats && args.watch_delivery == "measure" &&
        args.watch_slots && args.server_mode == ServerMode::kSpawn && !spawn_hook;
    auto run_against_endpoint = [&](ChunkServer* server) {
        const GeometryInfo geometry = LoadGeometryInfo(args);
        report.chunk_width_blocks = geometry.chunk_width_blocks;
        report.chunk_height_blocks = geometry.chunk_height_blocks;
        const auto split = BuildWorkSplit(args.requests, args.clients);
        report.active_clients = CountActiveWorkers(split);
        report.results.reserve(args.tests.size());
        for (const Scenario scenario : args.tests) {
            WatchStageObserver* observer = nullptr;
            if (args.watch_stage_timing) {
                observer = watch_observers.emplace_back(std::make_unique<WatchStageObserver>(args.requests,
                    *stats_catalog->Require("default"), args.report_cpu && args.system_stats)).get();
                FeedDeliveryTestAccess::SetFeedIoObserverHook(*server, observer);
            }
            report.results.push_back(scenario == Scenario::kTakeover
                ? RunTakeover(args) : RunScenario(scenario, args, geometry, engine_stats, watch_now, worker_launcher, timing, observer,
                    observe_slots ? &slot_observer : nullptr));
            if (observer) observer->StopWriters();
        }
    };

    if (args.server_mode == ServerMode::kExternal) {
        run_against_endpoint(nullptr);
        return report;
    }

    const bench::OwnedDataDir workspace(bench::WorkspacePath({}, "chunkdb-server-bench"),
        false, bench::DataDirCleanup::kEmpty);
    // Close the catalog before explicit cleanup of its own directory.
    bench::OwnedDataDir storage(workspace.path() / "catalog", true);
    const auto& data_dir = storage.path();

    std::shared_ptr<TableCatalog> catalog;
    std::shared_ptr<CommandEngine> engine;
    std::unique_ptr<ChunkServer> server;
    std::thread server_thread;
    try {
        const StoreConfig store_config{
            .geometry = spawn_geometry,
            .data_dir = data_dir,
            .durability_mode = ParseDurabilityMode(args.durability_mode),
            .checkpoint_update_interval = 512,
            .checkpoint_wal_bytes = 1024 * 1024,
            .wal_group_commit_updates = 8,
            .max_loaded_chunks = 16384,
            .max_open_wal_streams = 1024,
            .allow_multiple_processes = false,
            .measure_wal_durability = args.wal_durability_timing,
            .shared_durability_segment_bytes = args.shared_durability_segment_bytes.value_or(kDefaultSharedDurabilitySegmentBytes),
        };
        auto catalog_config = CatalogConfigFromStoreConfig(store_config);
        catalog_config.prime_relaxed_clock = true;
        catalog_config.measure_io_phases = args.system_stats;
        catalog_config.background_maintenance = args.background_maintenance;
        catalog_config.background_relaxed_checkpoints = !args.foreground_relaxed_checkpoints;
        if (args.shared_durability_log_for_new_tables.has_value())
            catalog_config.shared_durability_log_for_new_tables = *args.shared_durability_log_for_new_tables;
        if (!args.archive_dir.empty()) {
            catalog_config.wal_archive.directory = args.archive_dir;
            catalog_config.wal_archive.interval = std::chrono::milliseconds(args.archive_interval_ms);
        }
        catalog = std::make_shared<TableCatalog>(std::move(catalog_config));
        const auto table = catalog->Create("default", store_config.geometry, catalog->default_options());
        if (store_config.durability_mode == DurabilityMode::kFsyncWal) {
            const auto lease = table->Acquire();
            report.wal_durability_path = (lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U
                ? "shared-durability-log" : "native-wal";
        }

        // With a user, the spawned server requires logins and that user is
        // its first administrator.
        std::shared_ptr<UserRegistry> users;
        if (!args.user.empty()) {
            const auto secret_bytes = chunkdb::crypto::RandomBytes(32);
            std::array<std::uint8_t, 32> secret{};
            std::copy(secret_bytes.begin(), secret_bytes.end(), secret.begin());
            users = std::make_shared<UserRegistry>(
                data_dir,
                std::make_pair(
                    args.user,
                    chunkdb::scram::MakeVerifier(args.password, chunkdb::crypto::RandomBytes(16), chunkdb::scram::kMinIterations)),
                secret);
        }
        engine = std::make_shared<CommandEngine>(
            EngineConfig{
                .require_auth = !args.user.empty(),
                .users = users,
                .max_auth_failures = 5,
            },
            catalog);

        server = std::make_unique<ChunkServer>(
            ServerConfig{
                .host = args.host,
                .port = args.port,
                .max_line_bytes = kSpawnMaxLineBytes,
                .worker_threads = args.server_workers,
                .client_io_timeout_ms = args.io_timeout_ms,
                // Idle connections stay open for the whole run.
                .idle_connection_timeout_ms = args.idle_connections != 0U ? 86400000U : ServerConfig{}.idle_connection_timeout_ms,
                .max_watches = std::max<std::size_t>(64U, args.watch_count),
                .tls_enabled = false,
                .tls_cert_path = "",
                .tls_key_path = "",
                .request_timing = timing,
                .worker_recv_spin_us = args.server_recv_spin_us,
                .worker_recv_spin_counter = server_spin,
            },
            engine);

        server_thread = std::thread([&]() { server->Run(); });
        if (!server->WaitListeningForTests(std::chrono::seconds(10)))
            throw std::runtime_error("spawned benchmark server did not start listening");
        args.port = server->port();
        report.port = args.port;
        WaitForServerReady(args);
        if (spawn_hook) FeedDeliveryTestAccess::SetObserverHook(*server, spawn_hook);
        else if (observe_slots) FeedDeliveryTestAccess::SetObserverHook(*server, &slot_observer);

        report.spawned_server = true;
        report.chunk_lock_mode = chunkdb::ChunkLockModeName();
#ifdef CHUNKDB_FAILPOINTS
        report.failpoints = true;
#else
        report.failpoints = false;
#endif
#ifdef CHUNKDB_BENCH_CONSTANT_COMMIT_TIME
        report.commit_time_mode = "constant";
#else
        report.commit_time_mode = "wall-clock";
#endif
        report.durability_mode = DurabilityModeName(store_config.durability_mode);
        report.background_relaxed_checkpoints = store_config.durability_mode == DurabilityMode::kRelaxed &&
            !args.foreground_relaxed_checkpoints;
        stats_catalog = catalog.get();
        report.archive_dir = args.archive_dir;
        if (!args.archive_dir.empty()) report.archive_interval_ms = args.archive_interval_ms;
        run_against_endpoint(server.get());

        stats_catalog = nullptr;
        const auto close_started = Clock::now();
        server->Stop();
        if (server_thread.joinable()) {
            server_thread.join();
        }
        server.reset();
        if (server_spin) report.server_recv_spin = SpinReport(*server_spin);
        engine.reset();
        catalog.reset();
        if (args.system_stats) report.server_close_s = std::chrono::duration<double>(Clock::now() - close_started).count();
        RemoveDataDirForBenchmark(storage);
        return report;
    } catch (...) {
        if (server != nullptr) {
            server->Stop();
        }
        if (server_thread.joinable()) {
            server_thread.join();
        }
        server.reset();
        engine.reset();
        catalog.reset();
        std::error_code cleanup_ec;
        try {
            RemoveDataDirForBenchmark(storage);
        } catch (...) {
            cleanup_ec = std::make_error_code(std::errc::io_error);
        }
        if (cleanup_ec) {
            throw std::runtime_error("benchmark failed and cleanup failed");
        }
        throw;
    }
}

void WriteSpinReport(std::ostream& out, const char* name, const ReceiveSpinReport& spin, bool json) {
    const auto fallback = spin.attempts - spin.ready - spin.yielded;
    if (json) {
        out << '"' << name << "\":{\"attempts\":" << spin.attempts << ",\"probes\":" << spin.probes
            << ",\"ready\":" << spin.ready << ",\"yielded\":" << spin.yielded << ",\"fallback\":" << fallback
            << ",\"cpu_s\":";
        if (spin.cpu_s) out << std::fixed << std::setprecision(9) << *spin.cpu_s;
        else out << "null";
        out << "},";
    } else {
        out << name << " attempts=" << spin.attempts << " probes=" << spin.probes
            << " ready=" << spin.ready << " yielded=" << spin.yielded << " fallback=" << fallback << " cpu_s=";
        if (spin.cpu_s) out << std::fixed << std::setprecision(9) << *spin.cpu_s;
        else out << "unavailable";
        out << '\n';
    }
}

std::string RenderHumanReport(const BenchmarkReport& report) {
    std::ostringstream out;
    out << "chunkdb protocol benchmark\n";
    out << "source_commit=" << report.source_commit << " source_state=" << report.source_state
        << " build_type=" << report.build_type << " chunk=" << report.chunk_width_blocks
        << "x" << report.chunk_height_blocks << "\n";
    out << "server_mode=" << ServerModeName(report.server_mode);
    if (report.server_mode == ServerMode::kSpawn) {
        out << " (opt-in)";
    }
    out << " spawned=" << (report.spawned_server ? "yes" : "no") << "\n";
    out << "endpoint=" << report.host << ":" << report.port
        << (report.tls ? " tls=1.3" : "")
        << " chunk_lock_mode=" << report.chunk_lock_mode
        << " failpoints=" << (report.failpoints ? (*report.failpoints ? "on" : "off") : "unknown")
        << " commit_time_mode=" << report.commit_time_mode << "\n";
    out << "requests=" << report.requests
        << " requested_clients=" << report.requested_clients
        << " active_clients=" << report.active_clients
        << " io_timeout_ms=" << report.io_timeout_ms
        << " pipeline=" << report.pipeline
        << (report.pipeline_burst ? " pipeline_burst=on" : "")
        << " keyspace=" << report.keyspace
        << " seed=" << report.seed
        << " keepalive=on\n";
    if (report.request_gap_ms) out << "request_gap_ms=" << report.request_gap_ms << "\n";
    if (report.request_rate) out << "request_rate=" << report.request_rate << "\n";
    if (!report.durability_mode.empty()) {
        out << "durability_mode=" << report.durability_mode << "\n";
    }
    if (!report.wal_durability_path.empty()) out << "wal_durability_path=" << report.wal_durability_path << "\n";
    if (!report.archive_dir.empty()) out << "archive_dir=" << report.archive_dir << "\n";
    if (report.active_clients < report.requested_clients) {
        out << "some clients were idle due to requests distribution\n";
    }
    if (!report.watch.empty()) {
        out << "watch=" << report.watch << "\n";
    }
    out << "tests=" << JoinResultNames(report.results) << "\n";
    const bool descriptive = report.with_metadata != "none" || !report.watch_table.empty() || report.track_write_delivery;
    if (descriptive) out << "report_only with=" << report.with_metadata << " watch=" << report.watch
                         << " watch_mode=" << report.watch_mode
                         << (report.watch_delivery == "measure" ? " watch_delivery=measure" : "")
                         << (report.track_write_delivery ? " track_write_delivery=true" : "")
                         << (report.watch_stage_timing ? " watch_stage_timing=true" : "") << "\n";
    if (report.failed_login_clients != 0U) out << "report_only failed_login_clients=" << report.failed_login_clients << "\n";
    if (report.server_close_s) out << "report_only server_close_s=" << std::fixed << std::setprecision(4) << *report.server_close_s << "\n";
    if (report.idle_connections != 0U) out << "idle_connections=" << report.idle_connections << "\n";
    if (report.request_timing_every) out << "request_timing_every=" << report.request_timing_every << "\n";
    if (report.background_maintenance) out << "background_maintenance=on\n";
    if (report.spawned_server && report.durability_mode == "relaxed")
        out << "background_relaxed_checkpoints=" << (report.background_relaxed_checkpoints ? "on" : "off") << "\n";
    if (report.request_timing_fifo) out << "request_timing_fifo=true\n";
    if (report.server_recv_spin_us || report.client_recv_spin_us)
        out << "server_recv_spin_us=" << report.server_recv_spin_us << " client_recv_spin_us=" << report.client_recv_spin_us << "\n";
    if (report.server_recv_spin) WriteSpinReport(out, "server_recv_spin", *report.server_recv_spin, false);

    for (const auto& result : report.results) {
        out << "\n[" << result.name << "]\n";
        out << "Completed Requests: " << result.completed_requests
            << "  Duration(s): " << std::fixed << std::setprecision(4) << result.duration_s
            << "  Requested Clients: " << report.requested_clients
            << "  Active Clients: " << report.active_clients
            << "  Pipeline: " << report.pipeline
            << "  Payload: " << result.payload_label
            << " (" << result.payload_bytes << ")"
            << "  Keepalive: " << (result.keepalive ? "on" : "off")
            << "  Max In-Flight: " << result.max_in_flight
            << "\n";
        if (report.pipeline_burst) out << "Request bursts: " << result.request_bursts << "\n";
        if (descriptive || result.ownership_cycles != 0U) {
            out << "Response bytes: " << result.response_bytes << " Metadata envelopes: " << result.metadata_envelopes
                << " Watch bytes: " << result.watch_bytes << " change=" << result.watch_changes
                << " progress=" << result.watch_progress << " chunks=" << result.watch_chunks << " other=" << result.watch_other
                << " watch_duration_s=" << result.watch_duration_s << "\n";
            if (report.watch_delivery == "measure")
                for (const auto& w : result.watchers) {
                    out << "Watcher " << w.index << (w.slot ? " slot" : "") << ": events=" << w.events
                        << " change=" << w.changes << " chunks=" << w.chunks << " progress=" << w.progress
                        << " other=" << w.other << " resyncs=" << w.resyncs << " bytes=" << w.bytes
                        << " lag_revisions_at_end=" << w.lag_revisions_at_end << " catch_up_s=" << w.catch_up_s
                        << " slot_create_ms=" << w.slot_create_ms << " commit_lag_samples=" << w.commit_lag_samples
                        << " commit_lag_percentile_samples=" << w.commit_lag_percentile_samples
                        << " commit_lag_p50_ms=" << w.commit_lag_p50_ms << " commit_lag_p99_ms=" << w.commit_lag_p99_ms;
                    if (const auto& d = w.write_delivery)
                        out << " expected_changes=" << d->expected_changes << " matched_changes=" << d->matched_changes
                            << " send_lag_samples=" << d->send_lag_samples << " send_lag_p50_ms=" << d->send_lag_p50_ms
                            << " send_lag_p99_ms=" << d->send_lag_p99_ms;
                    out << '\n';
                    if (const auto& d = w.write_delivery) {
                        if (const auto& rates = d->rates)
                            out << "  Delivery rate: changes_during_writes=" << rates->changes_during_writes
                                << " changes_after_writes=" << rates->changes_after_writes
                                << " changes_per_second_during_writes=" << rates->changes_per_second_during_writes
                                << " changes_per_second_during_drain=" << rates->changes_per_second_during_drain << '\n';
                        WriteRequestStages(out, d->stages);
                        if (const auto& cut = d->producer_cut)
                            out << "  Producer cuts: samples=" << cut->samples << " limited_samples=" << cut->limited_samples
                                << " clock_at_largest_gap=" << cut->clock_at_largest_gap
                                << " producer_at_largest_gap=" << cut->producer_at_largest_gap << '\n';
                    }
                    if (!w.delivery_stats.empty()) {
                        out << "  Delivery:";
                        for (const auto& [name, value] : w.delivery_stats) out << ' ' << name << '=' << value;
                        out << "\n";
                    }
                }
            if (result.ownership_cycles != 0U)
                out << "Ownership cycles: " << result.ownership_cycles << " cycles/s="
                    << result.ownership_cycles / result.duration_s << " latency_unit=ownership_cycle ACKs=0\n";
        }
        if (report.failed_login_clients != 0U) out << "Failed logins: " << result.failed_logins << "\n";
        if (!result.system_stats.empty()) {
            WriteSystemStats(out, result.system_stats);
            out << "\n";
        }
        if (report.report_cpu) {
            out << "CPU: process_s=" << result.cpu_s << " clients_s=" << result.client_cpu_s << " watchers_s=" << result.watch_cpu_s
                << " context_switches=" << result.context_switches;
            if (result.watch_drain_cpu_s) out << " watch_drain_process_s=" << *result.watch_drain_cpu_s;
            out << "\n";
        }
        out << "Throughput (req/s): " << std::fixed << std::setprecision(2) << result.throughput_req_s << "\n";
        out << "Blocks: " << result.completed_blocks << "  Blocks/request: " << result.blocks_per_request
            << "  Blocks/s: " << result.throughput_blocks_s << "  Mix:";
        for (const auto& [kind, count] : result.request_mix) out << " " << kind << "=" << count;
        out << "\n";
        out << "Latency (ms): avg=" << std::fixed << std::setprecision(4) << result.latency_avg_ms
            << " min=" << result.latency_min_ms
            << " p50=" << result.latency_p50_ms
            << " p95=" << result.latency_p95_ms
            << " p99=" << result.latency_p99_ms
            << " max=" << result.latency_max_ms
            << "\n";
        if (result.client_recv_spin) WriteSpinReport(out, "client_recv_spin", *result.client_recv_spin, false);
        WriteRequestStages(out, result.request_stages);
        if (!result.storage_phase_totals_us.empty()) {
            out << "Sampled storage totals (us):";
            for (const auto& [phase, time] : result.storage_phase_totals_us) out << ' ' << phase << '=' << time;
            out << '\n';
        }
        for (const auto& slow : result.slow_request_storage) {
            out << "Slow request client=" << slow.client << " request=" << slow.request
                << " kind=" << slow.kind << " latency_us=" << slow.latency_us << " execution_us=" << slow.execution_us;
            for (const auto& [phase, time] : slow.phases) out << ' ' << phase << '=' << time;
            out << '\n';
        }
        out << "Percentile Distribution (ms):\n";
        for (const auto& [p, value] : result.percentiles_ms) {
            out << "  p" << std::fixed << std::setprecision((p < 100.0 && std::fmod(p, 1.0) != 0.0) ? 1 : 0)
                << p
                << " = " << std::fixed << std::setprecision(4) << value
                << "\n";
        }
    }

    return out.str();
}

std::string RenderJsonReport(const BenchmarkReport& report) {
    std::ostringstream out;
    out << "{";
    out << "\"server_mode\":\"" << JsonEscape(ServerModeName(report.server_mode)) << "\",";
    out << "\"spawned_server\":" << (report.spawned_server ? "true" : "false") << ",";
    out << "\"host\":\"" << JsonEscape(report.host) << "\",";
    out << "\"port\":" << report.port << ",";
    out << "\"requests\":" << report.requests << ",";
    out << "\"requested_clients\":" << report.requested_clients << ",";
    out << "\"active_clients\":" << report.active_clients << ",";
    out << "\"pipeline\":" << report.pipeline << ",";
    if (report.request_gap_ms) out << "\"request_gap_ms\":" << report.request_gap_ms << ",";
    if (report.request_rate) out << "\"request_rate\":" << report.request_rate << ",";
    if (report.tls) out << "\"tls_version\":\"1.3\",";
    if (report.pipeline_burst) out << "\"pipeline_burst\":true,";
    if (report.request_timing_every) out << "\"request_timing_every\":" << report.request_timing_every << ",";
    if (report.background_maintenance) out << "\"background_maintenance\":true,";
    if (report.spawned_server && report.durability_mode == "relaxed")
        out << "\"background_relaxed_checkpoints\":" << (report.background_relaxed_checkpoints ? "true" : "false") << ",";
    if (report.request_timing_fifo) out << "\"request_timing_fifo\":true,";
    if (report.server_recv_spin_us || report.client_recv_spin_us)
        out << "\"server_recv_spin_us\":" << report.server_recv_spin_us
            << ",\"client_recv_spin_us\":" << report.client_recv_spin_us << ",";
    if (report.server_recv_spin) WriteSpinReport(out, "server_recv_spin", *report.server_recv_spin, true);
    out << "\"io_timeout_ms\":" << report.io_timeout_ms << ",";
    out << "\"keyspace\":" << report.keyspace << ",";
    out << "\"seed\":" << report.seed << ",";
    out << "\"durability_mode\":\"" << JsonEscape(report.durability_mode) << "\",";
    if (!report.wal_durability_path.empty())
        out << "\"wal_durability_path\":\"" << JsonEscape(report.wal_durability_path) << "\",";
    out << "\"watch\":\"" << JsonEscape(report.watch) << "\",";
    out << "\"keepalive\":\"on\",";
    out << "\"chunk_lock_mode\":\"" << JsonEscape(report.chunk_lock_mode) << "\",";
    out << "\"failpoints\":" << (report.failpoints ? (*report.failpoints ? "true" : "false") : "null") << ",";
    out << "\"commit_time_mode\":\"" << JsonEscape(report.commit_time_mode) << "\",";
    out << "\"source_commit\":\"" << JsonEscape(report.source_commit) << "\",";
    out << "\"source_state\":\"" << JsonEscape(report.source_state) << "\",";
    out << "\"benchmark_source_sha256\":\"" << JsonEscape(report.benchmark_source_sha256) << "\",";
    out << "\"build_type\":\"" << JsonEscape(report.build_type) << "\",";
    out << "\"chunk_width_blocks\":" << report.chunk_width_blocks << ",";
    out << "\"chunk_height_blocks\":" << report.chunk_height_blocks << ",";
    if (!report.archive_dir.empty())
        out << "\"archive_enabled\":true,\"archive_interval_ms\":" << report.archive_interval_ms << ",";
    const bool descriptive = report.with_metadata != "none" || !report.watch_table.empty() || report.track_write_delivery;
    if (descriptive) out << "\"enabled_config\":{\"report_only\":true,\"with\":\"" << JsonEscape(report.with_metadata)
        << "\",\"watch\":\"" << JsonEscape(report.watch) << "\",\"watch_mode\":\""
        << JsonEscape(report.watch_mode) << "\""
        << (report.watch_delivery == "measure" ? ",\"watch_delivery\":\"measure\"" : "")
        << (report.track_write_delivery ? ",\"track_write_delivery\":true" : "")
        << (report.watch_stage_timing ? ",\"watch_stage_timing\":true" : "") << "},";
    if (report.failed_login_clients != 0U) out << "\"failed_login_clients\":" << report.failed_login_clients << ",";
    if (report.server_close_s) out << "\"server_close_s\":" << std::fixed << std::setprecision(6) << *report.server_close_s << ",";
    if (report.idle_connections != 0U) out << "\"idle_connections\":" << report.idle_connections << ",";
    out << "\"results\":[";
    for (std::size_t i = 0; i < report.results.size(); ++i) {
        if (i != 0) {
            out << ",";
        }
        const auto& r = report.results[i];
        out << "{";
        out << "\"test\":\"" << JsonEscape(r.name) << "\",";
        out << "\"completed_requests\":" << r.completed_requests << ",";
        if (report.pipeline_burst) out << "\"request_bursts\":" << r.request_bursts << ",";
        out << "\"duration_s\":" << std::fixed << std::setprecision(6) << r.duration_s << ",";
        out << "\"throughput_req_s\":" << std::fixed << std::setprecision(3) << r.throughput_req_s << ",";
        out << "\"completed_blocks\":" << r.completed_blocks << ",";
        out << "\"blocks_per_request\":" << std::fixed << std::setprecision(6) << r.blocks_per_request << ",";
        out << "\"throughput_blocks_s\":" << r.throughput_blocks_s << ",";
        out << "\"returned_area_chunks\":" << r.returned_area_chunks << ",";
        if (report.failed_login_clients != 0U) out << "\"failed_logins\":" << r.failed_logins << ",";
        if (!r.system_stats.empty()) {
            out << "\"system\":{";
            for (std::size_t k = 0; k < r.system_stats.size(); ++k)
                out << (k ? "," : "") << "\"" << JsonEscape(r.system_stats[k].first) << "\":" << r.system_stats[k].second;
            out << "},";
        }
        if (report.report_cpu)
            out << "\"cpu_s\":" << r.cpu_s << ",\"client_cpu_s\":" << r.client_cpu_s << ",\"watch_cpu_s\":" << r.watch_cpu_s
                << ",\"context_switches\":" << r.context_switches << ",";
        if (r.watch_drain_cpu_s) out << "\"watch_drain_process_s\":" << *r.watch_drain_cpu_s << ",";
        if (descriptive || r.ownership_cycles != 0U) {
            out << "\"response_bytes\":" << r.response_bytes << ",\"metadata_envelopes\":" << r.metadata_envelopes
                << ",\"watch_bytes\":" << r.watch_bytes << ",\"watch_changes\":" << r.watch_changes
                << ",\"watch_progress\":" << r.watch_progress << ",\"watch_chunks\":" << r.watch_chunks
                << ",\"watch_other\":" << r.watch_other << ",\"watch_duration_s\":" << r.watch_duration_s << ",";
            if (report.watch_delivery == "measure") {
                out << "\"watchers\":[";
                for (std::size_t w = 0; w < r.watchers.size(); ++w) {
                    const auto& watcher = r.watchers[w];
                    out << (w ? "," : "") << "{\"index\":" << watcher.index << ",\"slot\":" << (watcher.slot ? "true" : "false")
                        << ",\"events\":" << watcher.events << ",\"changes\":" << watcher.changes << ",\"chunks\":" << watcher.chunks
                        << ",\"progress\":" << watcher.progress << ",\"other\":" << watcher.other << ",\"resyncs\":" << watcher.resyncs
                        << ",\"bytes\":" << watcher.bytes << ",\"lag_revisions_at_end\":" << watcher.lag_revisions_at_end
                        << ",\"catch_up_s\":" << watcher.catch_up_s << ",\"slot_create_ms\":" << watcher.slot_create_ms
                        << ",\"commit_lag_samples\":" << watcher.commit_lag_samples
                        << ",\"commit_lag_percentile_samples\":" << watcher.commit_lag_percentile_samples
                        << ",\"commit_lag_p50_ms\":" << watcher.commit_lag_p50_ms
                        << ",\"commit_lag_p99_ms\":" << watcher.commit_lag_p99_ms;
                    if (const auto& d = watcher.write_delivery) {
                        out << ",\"write_delivery\":{\"expected_changes\":" << d->expected_changes
                            << ",\"matched_changes\":" << d->matched_changes << ",\"send_lag_samples\":" << d->send_lag_samples
                            << ",\"send_lag_p50_ms\":" << d->send_lag_p50_ms << ",\"send_lag_p99_ms\":" << d->send_lag_p99_ms;
                        if (!d->stages.empty()) {
                            out << ",\"stages\":";
                            WriteStagesJson(out, d->stages);
                            out << std::setprecision(6);
                        }
                        if (const auto& cut = d->producer_cut)
                            out << ",\"producer_cut\":{\"samples\":" << cut->samples << ",\"limited_samples\":" << cut->limited_samples
                                << ",\"clock_at_largest_gap\":" << cut->clock_at_largest_gap
                                << ",\"producer_at_largest_gap\":" << cut->producer_at_largest_gap << '}';
                        if (const auto& rates = d->rates)
                            out << ",\"changes_during_writes\":" << rates->changes_during_writes
                                << ",\"changes_after_writes\":" << rates->changes_after_writes
                                << ",\"changes_per_second_during_writes\":" << rates->changes_per_second_during_writes
                                << ",\"changes_per_second_during_drain\":" << rates->changes_per_second_during_drain;
                        out << "}";
                    }
                    if (!watcher.delivery_stats.empty()) {
                        out << ",\"delivery\":{";
                        for (std::size_t i = 0U; i < watcher.delivery_stats.size(); ++i) {
                            const auto& [name, value] = watcher.delivery_stats[i];
                            out << (i ? "," : "") << "\"" << JsonEscape(name) << "\":" << value;
                        }
                        out << "}";
                    }
                    out << "}";
                }
                out << "],";
            }
            if (r.ownership_cycles != 0U)
                out << "\"report_only\":true,\"ownership_cycles\":" << r.ownership_cycles
                    << ",\"ownership_cycles_s\":" << r.ownership_cycles / r.duration_s
                    << ",\"latency_unit\":\"ownership_cycle\",\"acks_sent\":0,";
        }
        out << "\"request_mix\":{";
        for (std::size_t k = 0; k < r.request_mix.size(); ++k) {
            if (k) out << ",";
            out << "\"" << JsonEscape(r.request_mix[k].first) << "\":" << r.request_mix[k].second;
        }
        out << "},";
        out << "\"payload\":\"" << JsonEscape(r.payload_label) << "\",";
        out << "\"payload_bytes\":" << r.payload_bytes << ",";
        out << "\"max_in_flight\":" << r.max_in_flight << ",";
        out << "\"keepalive\":\"" << (r.keepalive ? "on" : "off") << "\",";
        if (r.client_recv_spin) WriteSpinReport(out, "client_recv_spin", *r.client_recv_spin, true);
        if (!r.request_stages.empty()) {
            out << "\"request_stages\":";
            WriteStagesJson(out, r.request_stages);
            out << ",\"storage_phase_totals_us\":{";
            for (std::size_t j = 0; j < r.storage_phase_totals_us.size(); ++j) {
                const auto& [phase, time] = r.storage_phase_totals_us[j];
                out << (j ? "," : "") << "\"" << phase << "\":" << time;
            }
            out << "},\"slow_request_storage\":[";
            for (std::size_t j = 0; j < r.slow_request_storage.size(); ++j) {
                const auto& slow = r.slow_request_storage[j];
                if (j) out << ',';
                out << "{\"client\":" << slow.client << ",\"request\":" << slow.request
                    << ",\"kind\":\"" << JsonEscape(slow.kind)
                    << "\",\"latency_us\":" << slow.latency_us << ",\"execution_us\":" << slow.execution_us;
                for (const auto& [phase, time] : slow.phases) out << ",\"" << phase << "\":" << time;
                out << '}';
            }
            out << "],";
        }
        out << "\"latency_ms\":{";
        out << "\"avg\":" << std::fixed << std::setprecision(6) << r.latency_avg_ms << ",";
        out << "\"min\":" << r.latency_min_ms << ",";
        out << "\"p50\":" << r.latency_p50_ms << ",";
        out << "\"p95\":" << r.latency_p95_ms << ",";
        out << "\"p99\":" << r.latency_p99_ms << ",";
        out << "\"max\":" << r.latency_max_ms;
        out << "},";
        out << "\"percentiles_ms\":[";
        for (std::size_t j = 0; j < r.percentiles_ms.size(); ++j) {
            if (j != 0) {
                out << ",";
            }
            out << "{"
                << "\"p\":" << std::fixed << std::setprecision(1) << r.percentiles_ms[j].first << ","
                << "\"value\":" << std::fixed << std::setprecision(6) << r.percentiles_ms[j].second
                << "}";
        }
        out << "]";
        out << "}";
    }
    out << "]";
    out << "}";
    return out.str();
}

}  // namespace chunkdb::server_bench
