// The chunkdb_server binary as a process: what only a real process shows,
// such as the default action of SIGPIPE when a peer resets a connection.
// Usage: chunkdb_server_process_test <chunkdb_server>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <source_location>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "chunk_form.hpp"
#include "listener_port_test_utils.hpp"
#include "test_utils.hpp"

#ifndef _WIN32
#include "chunkdb/engine.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_activation_records.hpp"
#include "login_helpers.hpp"
#include "process_lock.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"
#include "replication_election.hpp"
#include "replication_genesis.hpp"
#include "replication_group.hpp"
#include "replication_snapshot.hpp"
#include "replication_tree.hpp"
#include "server_socket.hpp"
#include "server_slots_test_utils.hpp"
#include "store_manifest.hpp"
#include "tls_test_utils.hpp"
#include "txn_test_utils.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace {

constexpr std::size_t kProcessWalGroupCommitUpdates = 100U;

[[noreturn]] void ExecServer(const std::string& binary, std::vector<std::string> arguments) {
    // A stale bootstrap username must not affect a persisted registry.
    assert(setenv("CHUNKDB_ADMIN_USER", "ignored", 1) == 0);
    assert(unsetenv("CHUNKDB_ADMIN_PASSWORD") == 0);
    arguments.insert(arguments.begin(), binary);
    std::vector<char*> argv;
    for (auto& argument : arguments) argv.push_back(argument.data());
    argv.push_back(nullptr);
    execv(binary.c_str(), argv.data());
    _exit(127);
}

void WriteFile(const std::filesystem::path& path, const std::string& bytes) {
    std::ofstream out(path, std::ios::binary);
    out << bytes;
    assert(out.good());
}

std::string ReadFile(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    assert(in.good());
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

std::string RunToExit(const std::string& binary, const std::filesystem::path& log,
                      std::vector<std::string> arguments, int expected_exit = 1) {
    const pid_t pid = fork();
    assert(pid >= 0);
    if (pid == 0) {
        FILE* out = std::fopen(log.c_str(), "w");
        assert(out != nullptr);
        assert(dup2(fileno(out), STDERR_FILENO) >= 0);
        assert(dup2(fileno(out), STDOUT_FILENO) >= 0);
        ExecServer(binary, std::move(arguments));
    }
    int status = 0;
    assert(waitpid(pid, &status, 0) == pid);
    auto output = ReadFile(log);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != expected_exit) {
        std::fprintf(stderr, "%s: expected exit %d, got wait status %d\n%s",
            binary.c_str(), expected_exit, status, output.c_str());
    }
    assert(WIFEXITED(status) && WEXITSTATUS(status) == expected_exit);
    return output;
}

int Connect(int port) {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<std::uint16_t>(port));
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
        close(fd);
        return -1;
    }
    timeval timeout{.tv_sec = 10, .tv_usec = 0};
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    return fd;
}

void SendAll(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t n = send(fd, data.data() + sent, data.size() - sent, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) {
            return;  // the server may already have closed: what the caller tests
        }
        sent += static_cast<std::size_t>(n);
    }
}

constexpr std::string_view kHelloMapHeader = "%15\r\n";

// Consume one complete HELLO map, including future nested values.
std::size_t HelloReplySize(const std::string& all) {
    assert(all.starts_with(kHelloMapHeader));
    std::size_t cursor = 0;
    const auto consume = [&](auto&& self) -> void {
        const auto line_end = all.find("\r\n", cursor);
        assert(line_end != std::string::npos);
        const char prefix = all[cursor];
        const auto start = cursor;
        cursor = line_end + 2U;
        if (prefix == '$') {
            const auto length = std::stoull(all.substr(start + 1U, line_end - start - 1U));
            cursor += length + 2U;
            assert(cursor <= all.size());
        } else if (prefix == '*' || prefix == '%') {
            const auto count = std::stoull(all.substr(start + 1U, line_end - start - 1U)) * (prefix == '%' ? 2U : 1U);
            for (std::size_t i = 0; i < count; ++i) self(self);
        } else assert(prefix == ':' || prefix == '(' || prefix == '_' || prefix == '#');
    };
    consume(consume);
    return cursor;
}

// The reply to one statement on a fresh connection: the client sends HELLO 3
// and the statement, then closes its side, and the server closes after
// answering.
std::string Command(int port, const std::string& line, std::string* hello = nullptr,
                    const std::source_location& caller = std::source_location::current()) {
    const int fd = Connect(port);
    assert(fd >= 0);
    SendAll(fd, "HELLO 3\r\n" + line + "\r\n");
    assert(shutdown(fd, SHUT_WR) == 0);
    std::string all;
    char buffer[4096];
    int receive_error = 0;
    for (;;) {
        const ssize_t n = recv(fd, buffer, sizeof(buffer), 0);
        if (n == 0) break;
        if (n < 0) {
            if (errno == EINTR) continue;
            receive_error = errno;
            break;
        }
        all.append(buffer, static_cast<std::size_t>(n));
    }
    close(fd);
    if (!all.starts_with(kHelloMapHeader)) {
        const auto header_bytes = std::min({all.size(), all.find("\r\n"), std::size_t{160U}});
        std::fprintf(stderr, "%s:%u: %s on port %d: received %zu bytes before %s; first line: %.*s\n",
            caller.file_name(), static_cast<unsigned>(caller.line()), line.c_str(), port, all.size(),
            receive_error == 0 ? "EOF" : std::strerror(receive_error), static_cast<int>(header_bytes), all.data());
    }
    const auto hello_size = HelloReplySize(all);
    if (hello != nullptr) *hello = all.substr(0U, hello_size);
    return all.substr(hello_size);
}

class ServerProcess {
  public:
    // The server listens on a port it picks (--port 0) and names it in its
    // ready line; its output goes to `log`, or to a new file beside `data_dir`.
    ServerProcess(const std::string& binary, const std::filesystem::path& data_dir,
                  const std::vector<std::string>& options = {"--auth", "none"},
                  std::filesystem::path log = {}, rlim_t descriptor_limit = 0, const char* failpoint = nullptr)
        : log_(std::move(log)) {
        static int starts = 0;
        if (log_.empty())
            log_ = data_dir.parent_path() / (data_dir.filename().string() + "-server-" + std::to_string(++starts) + ".log");
        const bool started = Start(binary, data_dir, options, descriptor_limit, failpoint);
        if (!started) {
            std::fprintf(stderr, "server for %s exited before ready (wait status %d)\n%s",
                data_dir.c_str(), exit_status_, ReadFile(log_).c_str());
        }
        assert(started && "server did not start");
    }

    ServerProcess(const ServerProcess&) = delete;
    ServerProcess& operator=(const ServerProcess&) = delete;

    ~ServerProcess() {
        if (pid_ > 0 && Alive()) {
            kill(pid_, SIGKILL);
            (void)waitpid(pid_, nullptr, 0);
        }
    }

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }

    [[nodiscard]] bool Alive() {
        int status = 0;
        const pid_t done = waitpid(pid_, &status, WNOHANG);
        if (done == pid_) {
            exit_status_ = status;
            pid_ = -1;
            return false;
        }
        return pid_ > 0;
    }

    int Terminate() { return Stop(SIGTERM); }

    void Kill() {
        const int status = Stop(SIGKILL);
        assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
    }

    [[nodiscard]] int exit_status() const noexcept { return exit_status_; }

    void Signal(int signal_number) {
        assert(pid_ > 0);
        assert(kill(pid_, signal_number) == 0);
    }

  private:
    int Stop(int signal_number) {
        Signal(signal_number);
        int status = 0;
        assert(waitpid(pid_, &status, 0) == pid_);
        pid_ = -1;
        return status;
    }

    bool Start(const std::string& binary, const std::filesystem::path& data_dir,
               const std::vector<std::string>& options, rlim_t descriptor_limit, const char* failpoint) {
        // Emptied before the fork: a server that reuses `log_` must not show an
        // earlier server's ready line to the wait below.
        const int out = open(log_.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
        assert(out >= 0);
        pid_ = fork();
        assert(pid_ >= 0);
        if (pid_ == 0) {
            if (failpoint != nullptr) assert(setenv(failpoint, "1", 1) == 0);
            if (descriptor_limit != 0) {
                rlimit limit{};
                assert(getrlimit(RLIMIT_NOFILE, &limit) == 0);
                limit.rlim_cur = descriptor_limit;
                assert(setrlimit(RLIMIT_NOFILE, &limit) == 0);
                assert(setenv("CHUNKDB_TEST_TRACE_ACCEPT_EXHAUSTION", "1", 1) == 0);
            }
            // A test runner may ignore SIGPIPE; the server must not rely on it.
            signal(SIGPIPE, SIG_DFL);
            const std::string dir = data_dir.string();
            assert(dup2(out, STDERR_FILENO) >= 0);
            assert(dup2(out, STDOUT_FILENO) >= 0);
            // The ready line naming the port is an INFO line.
            std::vector<std::string> arguments = {"--host", "127.0.0.1", "--port", "0", "--data-dir", dir,
                "--log-level", "info", "--workers", "2", "--wal-group-commit-updates",
                std::to_string(kProcessWalGroupCommitUpdates)};
            arguments.insert(arguments.end(), options.begin(), options.end());
            ExecServer(binary, std::move(arguments));
        }
        close(out);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
        for (;;) {
            if (!Alive()) {
                return false;
            }
            if (const auto ready = chunkdb::test::ReadyLinePort(log_)) {
                port_ = *ready;
                return true;
            }
            assert(std::chrono::steady_clock::now() < deadline);
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }

    std::filesystem::path log_;
    std::uint16_t port_ = 0;
    pid_t pid_ = -1;
    int exit_status_ = 0;
};

// Peers that send many requests and close the connection without reading
// the replies make the server write to a dead socket. Both a reset and a
// plain close: Linux raises SIGPIPE on the write after the peer's reset of a
// closed socket, not on the first write after a reset.
void TestResetPeersDoNotKillTheServer(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-sigpipe");
    ServerProcess server(binary, dir.path() / "data");
    for (int attempt = 0; attempt < 20; ++attempt) {
        const int fd = Connect(server.port());
        assert(fd >= 0);
        std::string flood = "HELLO 3\r\n";
        for (int i = 0; i < 2000; ++i) {
            flood += "PING\r\n";
        }
        SendAll(fd, flood);
        if (attempt % 2 == 0) {
            linger reset{.l_onoff = 1, .l_linger = 0};
            (void)setsockopt(fd, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset));
        }
        close(fd);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        if (!server.Alive()) {
            std::fprintf(stderr, "server died on attempt %d (status %d)\n", attempt, server.exit_status());
            assert(false);
        }
    }
    assert(Command(server.port(), "PING") == "+PONG\r\n");
}

// SIGTERM with a client in the middle of a line stops the server cleanly,
// and acknowledged relaxed writes still in the group-commit batch survive.
void TestTerminateKeepsAcknowledgedWrites(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-term");
    const auto data = dir.path() / "data";
    const auto log = dir.path() / "writer.log";
    {
        ServerProcess server(binary, data, {"--auth", "none"}, log);
        assert(Command(server.port(), "CREATE TABLE default (bits bits(16))") == "+OK\r\n");
        for (int i = 0; i < 3; ++i) {
            const std::string reply =
                Command(server.port(), "SET BLOCK " + std::to_string(i) + " 0 IN default bits = b'1111000011110000'");
            assert(reply.rfind(":", 0) == 0 && reply.size() > 3 && reply.find("\r\n") == reply.size() - 2);
        }
        const int partial = Connect(server.port());
        SendAll(partial, "HELLO 3\r\nPIN");
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        const int status = server.Terminate();
        close(partial);
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        assert(ReadFile(log).find("background_relaxed_checkpoints=on") != std::string::npos);
    }
    ServerProcess restarted(binary, data);
    for (int i = 0; i < 3; ++i) {
        // bits(16), lowest bit first: 0x0f 0x0f.
        assert(Command(restarted.port(), "GET BLOCK " + std::to_string(i) + " 0 FROM default") ==
               "*1\r\n$2\r\n\x0f\x0f\r\n");
    }
}

void TestStartupDiagnostics(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-startup-errors");
    const auto log = dir.path() / "startup.log";
    auto failure = [&](const std::filesystem::path& data, std::vector<std::string> extra = {}) {
        std::vector<std::string> args = {"--auth", "none", "--data-dir", data.string(), "--log-level", "error"};
        args.insert(args.end(), extra.begin(), extra.end());
        return RunToExit(binary, log, std::move(args));
    };
    const auto blocked = dir.path() / "not-a-directory";
    WriteFile(blocked, "file");
    auto message = failure(blocked / "data");
    assert(message.find("--data-dir") != std::string::npos);
    assert(message.find("mount/permissions") != std::string::npos);

    const auto foreign = dir.path() / "foreign";
    std::filesystem::create_directory(foreign);
    WriteFile(foreign / "chunkdb.manifest", std::string(64, 'x'));
    message = failure(foreign);
    assert(message.find("chunkdb.manifest") != std::string::npos);
    assert(message.find("storage format") != std::string::npos);

    const auto backup = dir.path() / "backup";
    std::filesystem::create_directory(backup);
    WriteFile(backup / ".chunkdb.backup.incomplete", "CKBI");
    message = failure(backup);
    assert(message.find("use chunkdb_restore") != std::string::npos);

    message = failure(dir.path() / "tls", {"--listen-uri", "chunks://127.0.0.1:6499"});
    assert(message.find("set both flags to readable PEM") != std::string::npos);
    message = failure(dir.path() / "binding", {"--auth-channel-binding", "on"});
    assert(message.find("--auth-channel-binding is allow or require, got on") != std::string::npos);
    // Requiring bound logins needs users and TLS: --auth none and a plain listener have neither.
    message = failure(dir.path() / "binding", {"--auth-channel-binding", "require"});
    assert(message.find("--auth-channel-binding require needs users (--auth scram) and TLS") != std::string::npos);
    for (const auto* value : {"-1", "2147483648", "no", "1ms"}) {
        message = failure(dir.path() / "linger", {"--feed-linger-ms", value});
        assert(message.find("invalid --feed-linger-ms") != std::string::npos);
    }

    for (const auto* value : {"0", "-1", "2147483648", "no", "1ms"}) {
        message = failure(dir.path() / "progress", {"--feed-progress-ms", value});
        assert(message.find("feed-progress-ms") != std::string::npos);
        assert(!std::filesystem::exists(dir.path() / "progress"));
        message = failure(dir.path() / "keepalive", {"--tcp-keepalive-ms", value});
        assert(message.find("tcp-keepalive-ms") != std::string::npos);
        assert(!std::filesystem::exists(dir.path() / "keepalive"));
    }

    message = failure(dir.path() / "keepalive", {"--tcp-keepalive-ms", "32767001"});
    assert(message.find("tcp-keepalive-ms") != std::string::npos);
    assert(!std::filesystem::exists(dir.path() / "keepalive"));

    if (geteuid() != 0) {
        const auto locked = dir.path() / "locked";
        std::filesystem::create_directory(locked);
        std::filesystem::permissions(locked, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
        message = failure(locked / "missing-data");
        std::filesystem::permissions(locked, std::filesystem::perms::owner_all);
        assert(message.find("mount/permissions") != std::string::npos);
    }
}

void TestListenWarnings(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-listen-warnings");
    const auto blocked = dir.path() / "file";
    WriteFile(blocked, "file");
    auto warning = [&](const std::string& host, bool tls) {
        std::vector<std::string> arguments{"--host", host, "--auth", "none", "--log-level", "warn",
            "--data-dir", (blocked / "data").string()};
        if (tls) arguments.insert(arguments.end(), {"--listen-uri", "chunks://" + host + ":6499"});
        return RunToExit(binary, dir.path() / "warnings.log", std::move(arguments));
    };
    const auto plain = warning("0.0.0.0", false);
    assert(plain.find("authentication disabled on non-loopback bind address") != std::string::npos);
    assert(plain.find("listening beyond localhost without TLS") != std::string::npos);
    const auto named = warning("127.db.example", false);
    assert(named.find("authentication disabled on non-loopback bind address") != std::string::npos);
    assert(named.find("listening beyond localhost without TLS") != std::string::npos);
    const auto loopback = warning("127.0.0.1", false);
    assert(loopback.find("authentication disabled on non-loopback") == std::string::npos);
    assert(loopback.find("listening beyond localhost without TLS") == std::string::npos);
    const auto tls = warning("0.0.0.0", true);
    assert(tls.find("authentication disabled on non-loopback bind address") != std::string::npos);
    assert(tls.find("listening beyond localhost without TLS") == std::string::npos);
}

void TestRemovedServerFlags(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-removed-flags");
    const auto log = dir.path() / "server.log";
    const auto help = RunToExit(binary, log, {"--help"}, 0);
    for (const std::string flag : {"--block-bits", "--chunk-width", "--chunk-height",
                                  "--large-chunk-width", "--large-chunk-height", "--allow-multi-process"}) {
        assert(help.find(flag) == std::string::npos);
        const auto data = dir.path() / flag.substr(2);
        std::vector<std::string> arguments{"--data-dir", data.string(), flag};
        if (flag != "--allow-multi-process") arguments.push_back("1");
        // Removed options are rejected even when --help would skip startup.
        arguments.push_back("--help");
        const auto error = RunToExit(binary, log, arguments);
        assert(error.find("unknown argument: " + flag) != std::string::npos);
        assert(!std::filesystem::exists(data));
    }
}

void TestFeedLingerFlag(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-linger");
    for (const auto* value : {"0", "30000"}) {
        ServerProcess server(binary, dir.path() / value, {"--auth", "none", "--feed-linger-ms", value});
        assert(Command(server.port(), "PING") == "+PONG\r\n");
        const int status = server.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
}

void TestQueryLimitFlags(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-query-limits");
    const auto log = dir.path() / "server.log";
    const auto help = RunToExit(binary, log, {"--help"}, 0);
    for (const std::string flag : {"--max-area-chunks", "--max-area-response-bytes",
                                 "--txn-max-written-chunks", "--txn-max-read-chunks"}) {
        assert(help.find(flag) != std::string::npos);
        const auto data = dir.path() / flag.substr(2U);
        for (const char* value : {"0", "-1", "+1", "1x", "18446744073709551616", ""}) {
            const auto error = RunToExit(binary, log, {"--data-dir", data.string(), "--auth", "none", flag, value});
            assert(error.find("invalid " + flag) != std::string::npos);
            assert(!std::filesystem::exists(data));
        }
        const auto missing = RunToExit(binary, log, {"--data-dir", data.string(), "--auth", "none", flag});
        assert(missing.find("missing value for " + flag) != std::string::npos);
        assert(!std::filesystem::exists(data));
    }
    ServerProcess server(binary, dir.path() / "positive", {"--auth", "none", "--max-area-chunks", "2",
        "--max-area-response-bytes", "12345", "--txn-max-written-chunks", "3", "--txn-max-read-chunks", "5",
        "--request-id-window-ms", "7000", "--request-id-max-bytes", "70000"});
    std::string hello;
    assert(Command(server.port(), "PING", &hello) == "+PONG\r\n");
    for (const auto& [name, value] : {std::pair{"max_area_chunks", "2"},
        {"max_response_bytes", "12345"}, {"max_area_response_bytes", "12345"},
        {"txn_max_written_chunks", "3"}, {"txn_max_read_chunks", "5"},
        {"request_id_window_ms", "7000"}, {"request_id_max_bytes", "70000"}}) {
        const auto field = "$" + std::to_string(std::string_view(name).size()) + "\r\n" + name + "\r\n:" + value + "\r\n";
        assert(hello.find(field) != std::string::npos);
    }
    assert(Command(server.port(), "CREATE TABLE t (v u8) CHUNK 1 x 1") == "+OK\r\n");
    assert(Command(server.port(), "GET AREA 0 0 TO 2 0 FROM t").starts_with("-ERR INVALID_ARGUMENT "));
    assert(Command(server.port(), "GET AREA 0 0 TO 1 0 FROM t") == "*0\r\n");
}

// --statement-timeout-ms takes 0 (off, the default) through 86400000, and
// HELLO without the option reports the flag's value as the session's
// statement timeout.
void TestStatementTimeoutFlag(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-statement-timeout");
    const auto log = dir.path() / "server.log";
    assert(RunToExit(binary, log, {"--help"}, 0).find("--statement-timeout-ms") != std::string::npos);
    const auto data = dir.path() / "refused";
    for (const char* value : {"-1", "+1", "1s", "", "86400001", "18446744073709551616"}) {
        const auto error = RunToExit(binary, log, {"--data-dir", data.string(), "--auth", "none",
                                                        "--statement-timeout-ms", value});
        assert(error.find("invalid --statement-timeout-ms") != std::string::npos);
        assert(!std::filesystem::exists(data));
    }
    for (const char* value : {"0", "1500", "86400000"}) {
        ServerProcess server(binary, dir.path() / value, {"--auth", "none", "--statement-timeout-ms", value});
        std::string hello;
        assert(Command(server.port(), "PING", &hello) == "+PONG\r\n");
        assert(hello.find(std::string("$20\r\nstatement_timeout_ms\r\n:") + value + "\r\n") != std::string::npos);
    }
}

// SIGHUP reopens the audit log at its path, so a renamed file stops
// growing (log rotation), and leaves the server running.
void WaitForText(const std::filesystem::path& path, const std::string& text);

void TestAuditLogReopensOnHangup(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-audit");
    const auto audit = dir.path() / "audit.log";
    const auto rotated = dir.path() / "audit.log.1";
    ServerProcess server(binary, dir.path() / "data", {"--auth", "none", "--audit-log", audit.string()});
    assert(Command(server.port(), "CREATE TABLE before_hangup (kind u8)") == "+OK\r\n");
    WaitForText(audit, "before_hangup");
    std::filesystem::rename(audit, rotated);
    server.Signal(SIGHUP);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!std::filesystem::exists(audit)) {
        assert(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    assert(server.Alive());
    assert(Command(server.port(), "CREATE TABLE after_hangup (kind u8)") == "+OK\r\n");
    WaitForText(audit, "after_hangup");
    const auto old_lines = ReadFile(rotated);
    const auto new_lines = ReadFile(audit);
    assert(old_lines.find("before_hangup") != std::string::npos && old_lines.find("after_hangup") == std::string::npos);
    assert(new_lines.find("after_hangup") != std::string::npos && new_lines.find("before_hangup") == std::string::npos);
    assert(new_lines.find("\"event\":\"create_table\"") != std::string::npos);
    const int status = server.Terminate();
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

// The output of a shell command.
std::string Output(const std::string& command) {
    FILE* pipe = popen(command.c_str(), "r");
    assert(pipe != nullptr);
    std::string out;
    char buffer[1024];
    for (std::size_t n; (n = std::fread(buffer, 1, sizeof(buffer), pipe)) > 0;) out.append(buffer, n);
    (void)pclose(pipe);
    return out;
}

// Waits until `path` holds `text`, written at WARN or ERROR, which the
// server flushes at once.
void WaitForText(const std::filesystem::path& path, const std::string& text) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (ReadFile(path).find(text) == std::string::npos) {
        assert(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}

// SIGHUP reloads the TLS certificate and key from their files; new
// connections see the new certificate, and a key that does not match keeps
// the current one in use. Uses the openssl command, when installed.
void TestTlsReloadsOnHangup(const std::string& binary) {
#ifndef CHUNKDB_WITH_OPENSSL
    (void)binary;
    std::puts("server built without TLS; TLS reload on SIGHUP not tested");
    return;
#endif
    if (std::system("openssl version > /dev/null 2>&1") != 0) {
        std::puts("openssl command not found; TLS reload on SIGHUP not tested");
        return;
    }
    chunkdb::test::ScopedTempDir dir("chunkdb-process-tls-reload");
    const auto make = [&](const std::string& name) {
        const auto base = (dir.path() / name).string();
        assert(std::system(("openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 "
                            "-subj /CN=" + name + " -keyout " + base + ".key -out " + base + ".pem > /dev/null 2>&1")
                               .c_str()) == 0);
    };
    make("first");
    make("second");
    const auto cert = dir.path() / "cert.pem";
    const auto key = dir.path() / "key.pem";
    const auto install = [&](const std::string& cert_name, const std::string& key_name) {
        std::filesystem::copy_file(dir.path() / (cert_name + ".pem"), cert, std::filesystem::copy_options::overwrite_existing);
        std::filesystem::copy_file(dir.path() / (key_name + ".key"), key, std::filesystem::copy_options::overwrite_existing);
    };
    install("first", "first");
    const auto log = dir.path() / "server.log";
    ServerProcess server(binary, dir.path() / "data", {"--auth", "none", "--listen-uri", "chunks://127.0.0.1:0/",
        "--tls-cert", cert.string(), "--tls-key", key.string(), "--log-level", "info"}, log);
    const auto served = [&] {
        return Output("openssl s_client -connect 127.0.0.1:" + std::to_string(server.port()) +
                      " < /dev/null 2> /dev/null | openssl x509 -noout -subject 2> /dev/null");
    };
    assert(served().find("first") != std::string::npos);
    install("second", "second");
    server.Signal(SIGHUP);
    // The INFO line for a reload is not flushed at once; the certificate
    // served shows it.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (served().find("second") == std::string::npos) {
        assert(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    install("first", "second");  // a key that is not the certificate's
    server.Signal(SIGHUP);
    WaitForText(log, "TLS reload failed");
    assert(server.Alive());
    assert(served().find("second") != std::string::npos);
    const int status = server.Terminate();
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

// The log, login-limit and PROXY flags refuse values outside their ranges,
// and an audit log that cannot be opened stops startup.
void TestLogAndLimitFlagsAreValidated(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-log-flags");
    const auto log = dir.path() / "server.log";
    const auto data = dir.path() / "data";
    {
        // 0 turns the handshake limit off: one address holds more workers
        // before HELLO than the default limit of 64, and a later connection
        // is still served.
        ServerProcess server(binary, dir.path() / "no-handshake-limit",
                             {"--auth", "none", "--workers", "67", "--max-handshakes-per-ip", "0"});
        std::vector<int> waiting;
        for (int i = 0; i < 65; ++i) {
            waiting.push_back(Connect(server.port()));
            assert(waiting.back() >= 0);
        }
        assert(Command(server.port(), "PING") == "+PONG\r\n");
        for (const int fd : waiting) {
            close(fd);
        }
    }
    for (const auto& [flag, value] : std::vector<std::pair<std::string, std::string>>{
             {"--slow-statement-ms", "-1"}, {"--slow-statement-ms", "86400001"}, {"--slow-statement-ms", "1s"},
             {"--auth-max-failures-per-connection", "0"}, {"--auth-max-failures-per-connection", "1001"},
             {"--auth-ban-failures", "1000001"}, {"--auth-ban-ms", "0"}, {"--auth-ban-ms", "86400001"},
             {"--proxy-protocol", "v1"}, {"--proxy-protocol", "on"}, {"--audit-log", ""},
             {"--max-handshakes-per-ip", "-1"}, {"--max-handshakes-per-ip", "no"}, {"--max-handshakes-per-ip", "1x"}}) {
        const auto error = RunToExit(binary, log, {"--data-dir", data.string(), "--auth", "none", flag, value});
        assert(error.find(flag) != std::string::npos);
        if (flag == "--max-handshakes-per-ip") {
            assert(error.find("(expected 0 or more)") != std::string::npos);
        }
    }
    const auto unopenable = RunToExit(binary, log, {"--data-dir", data.string(), "--auth", "none",
                                                         "--audit-log", (dir.path() / "missing" / "audit.log").string()});
    assert(unopenable.find("audit log") != std::string::npos);
    const auto help = RunToExit(binary, log, {"--help"}, 0);
    for (const char* flag : {"--audit-log", "--slow-statement-ms", "--auth-max-failures-per-connection",
                             "--auth-ban-failures", "--auth-ban-ms", "--proxy-protocol", "--max-handshakes-per-ip"}) {
        assert(help.find(flag) != std::string::npos);
    }
    // In range, each starts.
    ServerProcess server(binary, data, {"--auth", "none", "--slow-statement-ms", "0",
        "--auth-max-failures-per-connection", "1000", "--auth-ban-failures", "0", "--auth-ban-ms", "86400000",
        "--proxy-protocol", "off"});
    assert(Command(server.port(), "PING") == "+PONG\r\n");
}

void TestUnsignedNumericFlags(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-numeric-flags");
    const auto log = dir.path() / "server.log";
    for (const auto& [flag, value] : std::vector<std::pair<std::string, std::string>>{
             {"--port", "+1"}, {"--port", " 1"}, {"--port", "65536"},
             {"--workers", "-1"}, {"--workers", "18446744073709551616"},
             {"--worker-recv-spin-us", "-1"}, {"--worker-recv-spin-us", "201"},
             {"--max-pending-clients", "-1"}, {"--max-line-bytes", "-1"},
             {"--txn-max-duration-ms", "-1"}, {"--txn-max-duration-ms", "9223372036854775808"},
             {"--max-open-wal-streams", "-1"}, {"--wal-group-commit-updates", "+1"},
             {"--maintenance-workers", "1 "}, {"--slot-sync-ms", "2147483648"},
             {"--request-id-window-ms", "0"}, {"--request-id-window-ms", "86400001"}, {"--request-id-max-bytes", "65535"},
             {"--client-io-timeout-ms", "86400001"}, {"--idle-connection-timeout-ms", "0"}}) {
        // --help skips startup, so a failure here has to come from flag parsing.
        const auto error = RunToExit(binary, log, {flag, value, "--help"});
        assert(error.find("invalid " + flag + ":") != std::string::npos);
        assert(error.find("(expected ") != std::string::npos);
    }
    const auto too_long = RunToExit(binary, log, {"--txn-max-duration-ms", "31536000001", "--help"});
    assert(too_long.find("invalid --txn-max-duration-ms: 31536000001 (expected 1 to 31536000000)") != std::string::npos);
    (void)RunToExit(binary, log, {"--txn-max-duration-ms", "31536000000", "--help"}, 0);
    const auto help = RunToExit(binary, log, {"--worker-recv-spin-us", "200", "--help"}, 0);
    assert(help.find("--worker-recv-spin-us") != std::string::npos);
}

#ifdef __linux__
void TestAcceptRecoversFromDescriptorExhaustion(const std::string& binary) {
#if defined(__SANITIZE_ADDRESS__)
    constexpr bool kAddressSanitizer = true;
#elif defined(__has_feature)
    constexpr bool kAddressSanitizer = __has_feature(address_sanitizer);
#else
    constexpr bool kAddressSanitizer = false;
#endif
    if (kAddressSanitizer) {
        // Real EMFILE leaves no descriptors for the sanitizer's own pipes.
        std::puts("Skipping native descriptor exhaustion under AddressSanitizer");
        return;
    }

    chunkdb::test::ScopedTempDir dir("chunkdb-process-accept-exhaustion");
    const auto log = dir.path() / "server.log";
    const auto data = dir.path() / "data";
    {
        ServerProcess seed(binary, data);
        const int status = seed.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    // Only the child is limited. Opening more than 48 clients forces accept
    // to fail while the listening socket still has connections queued.
    // Read-only mode keeps the writer heartbeat from borrowing descriptors.
    ServerProcess server(binary, data, {
        "--auth", "none", "--read-only", "--client-io-timeout-ms", "30000", "--max-handshakes-per-ip", "0",
    }, log, 48);
    std::vector<int> peers;
    for (int i = 0; i < 56; ++i) {
        const int fd = Connect(server.port());
        assert(fd >= 0);
        peers.push_back(fd);
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    const auto warning = std::string("server listener cannot accept error=\"errno=") + std::to_string(EMFILE);
    const std::string_view attempt = "test observed accept EMFILE";
    std::string exhausted;
    for (;;) {
        exhausted = ReadFile(log);
        const auto first = exhausted.find(attempt);
        if (first != std::string::npos && exhausted.find(attempt, first + attempt.size()) != std::string::npos) break;
        assert(server.Alive() && std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    assert(exhausted.find("WAL stream and worker queue limits sized using RLIMIT_NOFILE") != std::string::npos);
    assert(exhausted.find(warning) != std::string::npos && exhausted.find(warning) == exhausted.rfind(warning));
    // Signal EOF to all peers before waiting on any one of them. A local
    // close alone leaves accepted and queued sockets competing with PING.
    for (const auto fd : peers) assert(shutdown(fd, SHUT_WR) == 0);
    for (const auto fd : peers) {
        char byte;
        ssize_t result;
        do { result = recv(fd, &byte, 1U, 0); } while (result < 0 && errno == EINTR);
        if (result != 0) {
            const int error = result < 0 ? errno : 0;
            std::fprintf(stderr, "draining exhaustion peer: recv=%zd errno=%d (%s)\n",
                result, error, std::strerror(error));
            if (server.Alive()) {
                std::fputs("server still running\n", stderr);
            } else {
                const int status = server.exit_status();
                if (WIFEXITED(status)) std::fprintf(stderr, "server exit code: %d\n", WEXITSTATUS(status));
                else if (WIFSIGNALED(status)) std::fprintf(stderr, "server exit signal: %d\n", WTERMSIG(status));
            }
            const auto output = ReadFile(log);
            constexpr std::size_t kLogTailBytes = 4096U;
            std::fputs(output.c_str() + (output.size() - std::min(output.size(), kLogTailBytes)), stderr);
        }
        assert(result == 0);
        close(fd);
    }
    assert(Command(server.port(), "PING") == "+PONG\r\n");
    const int status = server.Terminate();
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}
#endif

// --tls-min-version takes 1.2 or 1.3.
void TestTlsMinVersionFlag(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-tls-min");
    const auto log = dir.path() / "server.log";
    for (const char* value : {"1.1", "1.0", "1.4", "tls1.3", ""}) {
        const auto error = RunToExit(binary, log, {"--data-dir", (dir.path() / "data").string(), "--auth", "none",
                                                        "--tls-min-version", value});
        assert(error.find("--tls-min-version") != std::string::npos);
    }
    assert(RunToExit(binary, log, {"--help"}, 0).find("--tls-min-version") != std::string::npos);
}

void TestReplicationTransport(const std::string& binary) {
    using namespace chunkdb;
    constexpr std::string_view kReaderPassword = "reader-secret";
    test::ScopedTempDir dir("chunkdb-process-replication-transport");
    const auto data = dir.path() / "data";
    const auto log = dir.path() / "server.log";
    const auto roster = dir.path() / "roster";
    CatalogConfig config;
    config.data_dir = data;
    config.default_options.wal_group_commit_updates = kProcessWalGroupCommitUpdates;
    {
        auto seed = std::make_shared<TableCatalog>(config);
        const auto users = test::MakeUsers(data, "peer_a", "secret");
        users->Create("reader", test::PrepareLoginVerifier(kReaderPassword, crypto::RandomBytes(16U),
            scram::kMinIterations), false);
        users->Grant("reader", "blocks", Right::kRead, 0U);
        CommandEngine engine(EngineConfig{.require_auth = false}, seed);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        assert(engine.Execute(session, "CREATE TABLE blocks (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
        assert(engine.Execute(session, "SET BLOCK 0 0 IN blocks n = 42\r\n").starts_with(':'));
        assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
    }
    const auto genesis = PrintReplicationGenesis(data);
    WriteFile(roster, "group a0123456789abcdef0123456789abcde\ngenesis " + genesis +
        "\nvoter a chunks://localhost:4242/ peer_a\n");
    const auto refuse_plaintext = [&] {
        // If the transport check regresses, this audit path still makes the
        // process exit before listening.
        const auto reply = RunToExit(binary, log, {"--data-dir", data.string(), "--audit-log",
            (dir.path() / "missing" / "audit.log").string()});
        assert(reply.find("managed replication requires SCRAM authentication and a TLS listener") != std::string::npos);
    };
#ifdef CHUNKDB_WITH_OPENSSL
    const auto files_at_cut = [&] {
        std::map<std::filesystem::path, std::optional<std::string>> files;
        for (auto it = std::filesystem::recursive_directory_iterator(data);
                it != std::filesystem::recursive_directory_iterator(); ++it) {
            if (it->path().filename() == ".chunkdb.lock") {
                it.disable_recursion_pending();
                continue;
            }
            const auto name = it->path().lexically_relative(data);
            if (name == kDataDirManifestFileName || name == kReplicationDirectoryLogName ||
                name == kReplicationInventoryName) continue;
            if (it->is_directory()) files.emplace(name, std::nullopt);
            else {
                assert(it->is_regular_file());
                files.emplace(name, ReadFile(it->path()));
            }
        }
        return files;
    };
    const auto seed_files = files_at_cut();
    const auto seed_manifest = ReadFile(DataDirManifestPath(data));
    const auto cert = dir.path() / "cert.pem";
    const auto key = dir.path() / "key.pem";
    test::WriteTestTlsFiles(cert, key);
    const auto bad_key = dir.path() / "bad.key";
    WriteFile(bad_key, "invalid TLS key");
    for (const auto& invalid : {bad_key, dir.path() / "missing.key"}) {
        const auto reply = RunToExit(binary, log, {"--data-dir", data.string(), "--replication-bootstrap", roster.string(),
            "--replication-member", "a", "--listen-uri", "chunks://127.0.0.1:0/", "--tls-cert", cert.string(),
            "--tls-key", invalid.string()});
        assert(reply.find("failed to load TLS private key") != std::string::npos);
        const auto manifest = *ReadDataDirManifest(data);
        assert((manifest.features.incompat & kFeatureQuorumFailover) == 0U && !manifest.replication_membership);
        assert(!ReadFeatureActivationJournal(data) && !std::filesystem::exists(data / kReplicationGenesisFileName));
    }
    {
        using namespace slot_socket_test;
        ServerProcess reader(binary, data, {"--auth", "scram", "--read-only"});
        Client client(reader.port());
        ExpectType(client.LoginReply("reader", kReaderPassword), '%');
        const Reply block{'*', "1", {{':', "42", {}}}};
        ExpectSameReply(client.Command("GET BLOCK 0 0 FROM blocks"), block);
        const auto refusal = RunToExit(binary, log, {"--data-dir", data.string(), "--replication-bootstrap", roster.string(),
            "--replication-member", "a", "--listen-uri", "chunks://127.0.0.1:0/", "--tls-cert", cert.string(),
            "--tls-key", key.string(), "--audit-log", (dir.path() / "missing" / "audit.log").string()});
        assert(refusal.find("replication serving lease is held") != std::string::npos);
        assert(ReadFile(DataDirManifestPath(data)) == seed_manifest);
        assert(!ReadFeatureActivationJournal(data) && !std::filesystem::exists(data / kReplicationGenesisFileName));
        ExpectSameReply(client.Command("GET BLOCK 0 0 FROM blocks"), block);
        const int status = reader.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_GENESIS_ONCE", "1");
        (void)RunToExit(binary, log, {"--data-dir", data.string(), "--replication-bootstrap", roster.string(),
            "--replication-member", "a", "--listen-uri", "chunks://127.0.0.1:0/", "--tls-cert", cert.string(),
            "--tls-key", key.string()}, 86);
    }
    const auto pending_manifest = *ReadDataDirManifest(data);
    assert(!pending_manifest.replication_membership && ReadReplicationDecision(data, pending_manifest));
    refuse_plaintext();
    const auto after_refusal = *ReadDataDirManifest(data);
    assert(!after_refusal.replication_membership && ReadReplicationDecision(data, after_refusal));
    const auto check_serving = [&](std::uint16_t port) {
        using namespace slot_socket_test;
        Client client(port, true);
        const auto binding = client.ChannelBinding(scram::kTlsServerEndPoint);
        assert(!binding.empty());
        ExpectType(client.LoginReply("peer_a", "secret", scram::kTlsServerEndPoint, binding), '%');
        const auto group = client.Command("SHOW REPLICATION GROUP");
        assert(Field(group, "state").value == "bootstrapped" && Field(group, "member_id").value == "a");
        assert(Field(group, "genesis").value == genesis && Boolean(Field(group, "writes_fenced")));
        ExpectSameReply(client.Command("GET BLOCK 0 0 FROM blocks"), {'*', "1", {{':', "42", {}}}});
        const auto fenced = client.Command("SET BLOCK 0 0 IN blocks n = 43");
        assert(fenced.type == '-' && fenced.value.find("replication_fenced") != std::string::npos);
    };
    const std::vector<std::string> tls_options{"--listen-uri", "chunks://127.0.0.1:0/",
        "--tls-cert", cert.string(), "--tls-key", key.string()};
    {
        auto options = tls_options;
        options.insert(options.end(), {"--data-dir", data.string(), "--audit-log",
            (dir.path() / "missing" / "audit.log").string()});
        const auto failure = RunToExit(binary, log, std::move(options));
        assert(failure.find("audit log") != std::string::npos);
        const auto published = ReadDataDirManifest(data).value();
        assert(published.replication_term_vote == ReplicationTermVote{});
        assert(!ReadReplicationDecision(data, published));
    }
    {
        ServerProcess managed(binary, data, tls_options);
        check_serving(managed.port());
        managed.Kill();
    }
    assert(files_at_cut() == seed_files);
    const auto published_manifest = ReadFile(DataDirManifestPath(data));
    const auto published_log = ReadFile(data / kReplicationDirectoryLogName);
    const auto published_inventory = ReadFile(data / kReplicationInventoryName);
    {
        ServerProcess managed(binary, data, tls_options);
        check_serving(managed.port());
        const int status = managed.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    assert(files_at_cut() == seed_files);
    assert(ReadFile(DataDirManifestPath(data)) == published_manifest);
    assert(ReadFile(data / kReplicationDirectoryLogName) == published_log);
    assert(ReadFile(data / kReplicationInventoryName) == published_inventory);
    auto baseline = *ReadDataDirManifest(data);
    baseline.features.incompat &= ~kFeatureQuorumFailover;
    baseline.replication_membership.reset();
    baseline.replication_log_required = false;
    baseline.replication_term_vote.reset();
    const auto normalized = SerializeDataDirManifest(baseline);
    assert(std::string(normalized.begin(), normalized.end()) == seed_manifest);
    {
        const ProcessLock lock(data);
        const auto manifest = ReadDataDirManifest(data).value();
        const auto before_users = ReadUsersFileImage(data).value();
        auto users = DecodeUsers(before_users);
        ApplyGrant(users.users.at("reader"), "blocks", Right::kRead, 0U, /*revoke=*/true);
        const auto before_catalog = ReadCatalogRevision(data).value();
        auto after_catalog = before_catalog;
        ++after_catalog.revision;
        const std::array entries{DirectoryLogEntry{{1U, 1U}, EncodeManagedCatalogEntry({
            .before_users = crypto::Sha256Of(before_users), .before_catalog = before_catalog,
            .after_catalog = after_catalog, .after_users = EncodeUsers(users),
        })}};
        auto history = ReplicationDirectoryLog::Read(data, manifest, std::nullopt).value();
        assert(history.Append({}, entries, 1U) == entries.back().position);
    }
    {
        using namespace slot_socket_test;
        ServerProcess managed(binary, data, tls_options);
        Client client(managed.port(), true);
        const auto binding = client.ChannelBinding(scram::kTlsServerEndPoint);
        ExpectType(client.LoginReply("reader", kReaderPassword, scram::kTlsServerEndPoint, binding), '%');
        ExpectSameReply(client.Command("GET BLOCK 0 0 FROM blocks"),
            {'-', "ERR NO_TABLE reason=no_table table 'blocks' does not exist; use SHOW TABLES to list accessible tables", {}});
        const auto refusal = RunToExit(binary, dir.path() / "reader-refused.log",
            {"--data-dir", data.string(), "--auth", "scram", "--read-only", "--audit-log",
                (dir.path() / "missing" / "audit.log").string()});
        assert(refusal.find("replication serving lease is held") != std::string::npos);
        check_serving(managed.port());
        const int status = managed.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
#else
    {
        // Populate the same durable state through the library for a server
        // built without TLS, then exercise the plaintext restart refusal.
        config.replication_bootstrap = roster;
        config.replication_member = "a";
        TableCatalog managed(config);
    }
#endif
    const auto published = ReadDataDirManifest(data).value().replication_membership.value();
    assert(published.local_member == "a");
    refuse_plaintext();
    assert(ReadDataDirManifest(data).value().replication_membership == published);
}

#ifdef CHUNKDB_WITH_OPENSSL
void TestReplicationLogFetch(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    test::ScopedTempDir dir("chunkdb-process-replication-fetch");
    const auto data = dir.path() / "data";
    const auto roster = dir.path() / "roster";
    const auto cert = dir.path() / "cert.pem";
    const auto key = dir.path() / "key.pem";
    constexpr std::string_view group_id = "a0123456789abcdef0123456789abcde";
    CatalogConfig config;
    config.data_dir = data;
    {
        TableCatalog catalog(config);
        const auto users = test::MakeUsers(data, "peer_a", "secret");
        users->Create("peer_b", test::PrepareLoginVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations),
            false);
    }
    const auto genesis = PrintReplicationGenesis(data);
    WriteFile(roster, "group " + std::string(group_id) + "\ngenesis " + genesis +
        "\nvoter a chunks://localhost:4242/ peer_a\nvoter b chunks://localhost:4243/ peer_b\n");
    config.replication_bootstrap = roster;
    config.replication_member = "a";
    const auto roster_digest = [&] {
        TableCatalog catalog(config);
        return catalog.replication_group()->roster_digest;
    }();
    test::WriteTestTlsFiles(cert, key);
    const std::vector<std::string> options{"--listen-uri", "chunks://127.0.0.1:0/",
        "--tls-cert", cert.string(), "--tls-key", key.string()};
    const auto manifest = ReadDataDirManifest(data).value();
    const auto log_path = data / kReplicationDirectoryLogName;
    const auto write_batch = [&](DirectoryLogPosition previous, std::span<const DirectoryLogEntry> entries,
                                 std::uint64_t commit) {
        const ProcessLock owner(data);
        const ProcessLock serving(data, ProcessLock::Mode::kServingManaged);
        auto log = ReplicationDirectoryLog::Read(data, manifest, std::nullopt).value();
        const auto matched = log.Append(previous, entries, commit);
        assert(matched == (entries.empty() ? previous : entries.back().position));
    };
    const auto original_users = ReadUsersFileImage(data).value();
    auto before_users = crypto::Sha256Of(original_users);
    auto catalog = ReadCatalogRevision(data).value();
    const auto entry = [&](DirectoryLogPosition position, const std::vector<std::uint8_t>& users) {
        auto after = catalog;
        ++after.revision;
        auto payload = EncodeManagedCatalogEntry({
            .before_users = before_users, .before_catalog = catalog, .after_catalog = after, .after_users = users,
        });
        catalog = after;
        before_users = crypto::Sha256Of(users);
        return DirectoryLogEntry{position, std::move(payload)};
    };
    auto large_users = DecodeUsers(original_users);
    for (std::size_t i = 0; i < 1100U; ++i)
        ApplyGrant(large_users.users.at("peer_b"), "future_table_for_peer_fetch_" + std::to_string(i),
            Right::kRead, 0U, false);
    const std::array initial{entry({1U, 1U}, EncodeUsers(large_users)), entry({1U, 2U}, original_users),
        DirectoryLogEntry{{1U, 3U}, {0xffU}}};
    assert(initial.front().payload.size() > kReplicationFetchBytes);
    write_batch({}, initial, 2U);
    const auto initial_log = ReadFile(log_path);
    const auto admit = [&](Client& peer, std::string_view group, std::string_view peer_genesis) {
        return peer.Command("REPLICATION HELLO '" + std::string(group) + "' 'b' '" + std::string(peer_genesis) +
            "' '" + roster_digest + "'");
    };
    const auto admit_fetch_peer = [&](Client& peer) {
        const auto greeting = admit(peer, group_id, genesis);
        assert(Field(greeting, "member_id").value == "a");
        assert(Boolean(Field(greeting, "log_fetch")));
    };
    const auto login = [&](Client& client, std::string_view who) {
        ExpectType(client.LoginReply(who, "secret", scram::kTlsServerEndPoint,
            client.ChannelBinding(scram::kTlsServerEndPoint)), '%');
    };
    const auto check_entry = [&](const Reply& reply, const DirectoryLogEntry& expected, std::size_t offset,
                                 std::uint64_t commit) {
        assert(Field(reply, "state").value == "entry");
        assert(Number(Field(reply, "commit_index")) == commit);
        assert(Number(Field(reply, "entry_term")) == expected.position.term);
        assert(Number(Field(reply, "entry_index")) == expected.position.index);
        assert(Number(Field(reply, "entry_size")) == expected.payload.size());
        assert(Number(Field(reply, "offset")) == offset);
        const std::string_view payload(reinterpret_cast<const char*>(expected.payload.data()), expected.payload.size());
        const auto& fragment = Field(reply, "data");
        ExpectType(fragment, '$');
        assert(fragment.value == payload.substr(offset, kReplicationFetchBytes));
    };
    {
        ServerProcess source(binary, data, options);
        Client ordinary(source.port(), true);
        login(ordinary, "peer_a");
        ExpectSameReply(ordinary.Command("REPLICATION FETCH 0 0"),
            {'-', "ERR AUTH_FAILED reason=peer_required directory log fetch requires an admitted peer", {}});
        Client peer(source.port(), true);
        login(peer, "peer_b");
        const auto foreign_genesis = admit(peer, group_id, std::string(64U, '1'));
        assert(foreign_genesis.type == '-' && foreign_genesis.value.find("reason=peer_mismatch") != std::string::npos);
        const auto foreign_group = admit(peer, std::string(32U, '1'), genesis);
        assert(foreign_group.type == '-' && foreign_group.value.find("reason=peer_mismatch") != std::string::npos);
        const auto refused = peer.Command("REPLICATION FETCH 0 0");
        assert(refused.type == '-' && refused.value.find("reason=peer_required") != std::string::npos);
        admit_fetch_peer(peer);
        const auto fenced = peer.Command("SHOW TABLES");
        assert(fenced.type == '-' && fenced.value.find("reason=peer_connection") != std::string::npos);
        check_entry(peer.Command("REPLICATION FETCH 0 0"), initial.front(), 0U, 2U);
        const auto invalid = peer.Command("REPLICATION FETCH 0 0 OFFSET " + std::to_string(initial.front().payload.size()));
        assert(invalid.type == '-' && invalid.value.find("reason=replication_offset") != std::string::npos);
        source.Kill();
    }
    {
        ServerProcess restarted(binary, data, options);
        Client peer(restarted.port(), true);
        login(peer, "peer_b");
        admit_fetch_peer(peer);
        check_entry(peer.Command("REPLICATION FETCH 0 0"), initial.front(), 0U, 2U);
        check_entry(peer.Command("REPLICATION FETCH 0 0 OFFSET " + std::to_string(kReplicationFetchBytes)),
            initial.front(), kReplicationFetchBytes, 2U);
        check_entry(peer.Command("REPLICATION FETCH 1 1"), initial[1U], 0U, 2U);
        const auto caught_up = peer.Command("REPLICATION FETCH 1 2");
        assert(Field(caught_up, "state").value == "caught_up" && Number(Field(caught_up, "commit_index")) == 2U);
        assert(Number(Field(caught_up, "commit_term")) == 1U);
        assert(Field(peer.Command("REPLICATION FETCH 1 3"), "state").value == "no_match");
        assert(Field(peer.Command("REPLICATION FETCH 0 2"), "state").value == "no_match");
    }
    assert(ReadFile(log_path) == initial_log);

    std::vector<DirectoryLogEntry> suffix;
    for (std::uint64_t index = 3U; index <= 65U; ++index) suffix.push_back(entry({2U, index}, original_users));
    const DirectoryLogPosition base{2U, 64U};
    write_batch({1U, 2U}, suffix, base.index - 1U);
    {
        // Leave just the last entry for the child to replay before it compacts.
        const ProcessLock owner(data);
        const ProcessLock serving(data, ProcessLock::Mode::kServingManaged);
        auto log = ReplicationDirectoryLog::Read(data, manifest, std::nullopt).value();
        log.Confirm();
        (void)ReplayManagedCatalog(data, manifest, log);
        assert(log.applied() == base.index - 1U && log.snapshot().entry.position == DirectoryLogPosition{});
        assert(log.Append(base, {}, base.index) == base);
    }
    const auto check_compacted_base = [&](Client& peer, std::uint64_t commit) {
        const auto snapshot = peer.Command("REPLICATION FETCH 1 2");
        assert(Field(snapshot, "state").value == "snapshot_required");
        assert(Number(Field(snapshot, "base_index")) == base.index && Number(Field(snapshot, "base_term")) == base.term);
        assert(Number(Field(snapshot, "commit_index")) == commit);
        assert(Number(Field(snapshot, "commit_term")) == base.term);
    };
    {
        ServerProcess compacting(binary, data, options);
        assert(ReplicationDirectoryLog::Read(data, manifest, std::nullopt)->snapshot().entry.position == base);
        Client peer(compacting.port(), true);
        login(peer, "peer_b");
        admit_fetch_peer(peer);
        check_compacted_base(peer, base.index);
    }
    write_batch(suffix.back().position, {}, 65U);
    {
        ServerProcess compacted(binary, data, options);
        Client peer(compacted.port(), true);
        login(peer, "peer_b");
        admit_fetch_peer(peer);
        check_compacted_base(peer, 65U);
        check_entry(peer.Command("REPLICATION FETCH 2 64"), suffix.back(), 0U, 65U);
        assert(Field(peer.Command("REPLICATION FETCH 2 65"), "state").value == "caught_up");
    }
}

// The parent keeps the roster endpoint bound across source restarts. A
// short-lived relay child forwards opaque TLS bytes to each ephemeral listener.
class RosterListener {
  public:
    RosterListener() : socket_(chunkdb::server_detail::CreateListenSocket("127.0.0.1", 0)) {
        assert(fcntl(socket_, F_SETFD, FD_CLOEXEC) == 0);
    }
    ~RosterListener() { close(socket_); }
    RosterListener(const RosterListener&) = delete;
    RosterListener& operator=(const RosterListener&) = delete;

    [[nodiscard]] int socket() const { return socket_; }
    [[nodiscard]] std::uint16_t port() const { return chunkdb::server_detail::ListenSocketPort(socket_); }

  private:
    int socket_;
};

class RosterRelay {
  public:
    // With `cut`, the first connection closes after that many source bytes.
    RosterRelay(const RosterListener& listener, std::uint16_t source_port, bool once = false,
        std::size_t cut = std::numeric_limits<std::size_t>::max()) : pid_(fork()) {
        assert(pid_ >= 0);
        if (pid_ != 0) return;
        signal(SIGPIPE, SIG_IGN);
        for (;;) {
            const int downstream = accept(listener.socket(), nullptr, nullptr);
            if (downstream < 0 && errno == EINTR) continue;
            if (downstream < 0) _exit(1);
            const int upstream = Connect(source_port);
            if (upstream < 0) _exit(1);
            Forward(downstream, upstream, std::exchange(cut, std::numeric_limits<std::size_t>::max()));
            close(upstream);
            close(downstream);
            if (once) _exit(0);
        }
    }
    ~RosterRelay() {
        (void)kill(pid_, SIGKILL);
        assert(waitpid(pid_, nullptr, 0) == pid_);
    }
    RosterRelay(const RosterRelay&) = delete;
    RosterRelay& operator=(const RosterRelay&) = delete;

  private:
    static void Forward(int downstream, int upstream, std::size_t left) {
        std::array<pollfd, 2U> sockets{{{downstream, POLLIN, 0}, {upstream, POLLIN, 0}}};
        std::array<char, 16384U> buffer{};
        for (;;) {
            const int ready = poll(sockets.data(), sockets.size(), -1);
            if (ready < 0 && errno == EINTR) continue;
            if (ready < 0) return;
            for (std::size_t i = 0U; i < sockets.size(); ++i) {
                if (sockets[i].revents == 0) continue;
                const auto count = recv(sockets[i].fd, buffer.data(), buffer.size(), 0);
                if (count <= 0) return;
                std::size_t sent = 0U;
                const auto size = static_cast<std::size_t>(count);
                if (i == 1U) {
                    if (size >= left) return;
                    left -= size;
                }
                while (sent < size) {
                    const auto n = send(sockets[1U - i].fd, buffer.data() + sent, size - sent, 0);
                    if (n < 0 && errno == EINTR) continue;
                    if (n <= 0) return;
                    sent += static_cast<std::size_t>(n);
                }
            }
        }
    }

    pid_t pid_;
};

struct ReplicationCatchUpFixture {
    static constexpr std::string_view kGroup = "a0123456789abcdef0123456789abcde";
    chunkdb::test::ScopedTempDir temp{"chunkdb-process-replication-receive"};
    const std::filesystem::path seed = temp.path() / "seed";
    const std::filesystem::path source = temp.path() / "source";
    const std::filesystem::path receiver = temp.path() / "receiver";
    const std::filesystem::path roster = temp.path() / "roster";
    const std::filesystem::path cert = temp.path() / "cert.pem";
    const std::filesystem::path key = temp.path() / "key.pem";
    const std::filesystem::path password = temp.path() / "peer-password";
    const std::filesystem::path child_log = temp.path() / "receiver-exit.log";
    const RosterListener listener{};
    const RosterListener receiver_listener{};
    std::string genesis;
    std::vector<std::uint8_t> original_users;
    chunkdb::CatalogRevisionRecord catalog;
    chunkdb::crypto::Sha256Digest users_digest{};

    explicit ReplicationCatchUpFixture(std::uint64_t rate = 0U) {
        using namespace chunkdb;
        {
            auto tables = std::make_shared<TableCatalog>(Config(seed));
            auto users = test::MakeUsers(seed, "peer_a", "source-secret");
            users->Create("peer_b", test::PrepareLoginVerifier("receiver-secret", crypto::RandomBytes(16U),
                scram::kMinIterations), false);
            if (rate != 0U) users->SetLimits("peer_b", std::nullopt, rate);
            users->Create("reader", test::PrepareLoginVerifier("reader-secret", crypto::RandomBytes(16U),
                scram::kMinIterations), false);
            users->Grant("reader", "blocks", Right::kRead, 0U);
            CommandEngine engine(EngineConfig{.require_auth = false}, tables);
            SessionState session;
            assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
            assert(engine.Execute(session, "CREATE TABLE blocks (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
            assert(engine.Execute(session, "SET BLOCK 0 0 IN blocks n = 42\r\n").starts_with(':'));
            assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
        }
        genesis = PrintReplicationGenesis(seed);
        original_users = ReadUsersFileImage(seed).value();
        users_digest = crypto::Sha256Of(original_users);
        catalog = ReadCatalogRevision(seed).value();
        test::WriteTestTlsFiles(cert, key);
        WriteFile(password, "receiver-secret\n");
        std::filesystem::permissions(password, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
        WriteRoster(roster, genesis);
        CopySeed(source);
        CopySeed(receiver);
        Bootstrap(source, roster, "a");
        Bootstrap(receiver, roster, "b");
    }

    [[nodiscard]] static chunkdb::CatalogConfig Config(const std::filesystem::path& directory) {
        chunkdb::CatalogConfig config;
        config.data_dir = directory;
        config.default_options.wal_group_commit_updates = kProcessWalGroupCommitUpdates;
        return config;
    }

    void WriteRoster(const std::filesystem::path& path, std::string_view digest) const {
        WriteFile(path, "group " + std::string(kGroup) + "\ngenesis " + std::string(digest) +
            "\nvoter a chunks://127.0.0.1:" + std::to_string(listener.port()) +
            "/ peer_a\nvoter b chunks://127.0.0.1:" + std::to_string(receiver_listener.port()) + "/ peer_b\n");
    }

    void CopySeed(const std::filesystem::path& destination) const {
        std::filesystem::create_directory(destination);
        for (const auto& entry : std::filesystem::directory_iterator(seed)) {
            if (entry.path().filename() == ".chunkdb.lock") continue;
            std::filesystem::copy(entry.path(), destination / entry.path().filename(),
                std::filesystem::copy_options::recursive);
        }
    }

    static void Bootstrap(const std::filesystem::path& directory, const std::filesystem::path& bootstrap,
                          std::string member) {
        auto config = Config(directory);
        config.replication_bootstrap = bootstrap;
        config.replication_member = std::move(member);
        chunkdb::TableCatalog tables(config);
    }

    [[nodiscard]] std::vector<std::string> Listen() const {
        return {"--listen-uri", "chunks://127.0.0.1:0/",
            "--tls-cert", cert.string(), "--tls-key", key.string()};
    }

    [[nodiscard]] std::vector<std::string> CatchUp(std::uint64_t term, std::string_view member = "a",
                                                   const std::filesystem::path& ca = {}) const {
        auto options = Listen();
        options.insert(options.end(), {"--replication-catch-up-from", std::string(member), "--replication-catch-up-term",
            std::to_string(term), "--replication-peer-password-file", password.string(),
            "--replication-peer-ca-file", (ca.empty() ? cert : ca).string()});
        return options;
    }

    [[nodiscard]] std::string Refused(const std::string& binary, const std::filesystem::path& directory,
                                      std::uint64_t term) const {
        return Refused(binary, directory, CatchUp(term));
    }

    [[nodiscard]] std::string Refused(const std::string& binary, const std::filesystem::path& directory,
                                      std::vector<std::string> options) const {
        // If catch-up regresses to allowing startup, the audit path still
        // makes this child exit before listening.
        options.insert(options.end(), {"--data-dir", directory.string(), "--audit-log",
            (temp.path() / "missing" / "audit.log").string()});
        return RunToExit(binary, child_log, std::move(options));
    }

    [[nodiscard]] chunkdb::DirectoryLogEntry Entry(chunkdb::DirectoryLogPosition position,
        const std::vector<std::uint8_t>& users) {
        using namespace chunkdb;
        auto after = catalog;
        ++after.revision;
        auto payload = EncodeManagedCatalogEntry({
            .before_users = users_digest, .before_catalog = catalog, .after_catalog = after, .after_users = users,
        });
        catalog = after;
        users_digest = crypto::Sha256Of(users);
        return {position, std::move(payload)};
    }

    [[nodiscard]] chunkdb::DirectoryLogEntry RevokeReader(chunkdb::DirectoryLogPosition position = {1U, 1U}) {
        using namespace chunkdb;
        auto users = DecodeUsers(original_users);
        ApplyGrant(users.users.at("reader"), "blocks", Right::kRead, 0U, true);
        for (std::size_t i = 0; i < 1100U; ++i)
            ApplyGrant(users.users.at("peer_b"), "future_table_for_peer_fetch_" + std::to_string(i),
                Right::kRead, 0U, false);
        auto entry = Entry(position, EncodeUsers(users));
        assert(entry.payload.size() > kReplicationFetchBytes);
        return entry;
    }

    void Commit(chunkdb::DirectoryLogPosition previous, std::span<const chunkdb::DirectoryLogEntry> entries,
                std::uint64_t index) const {
        CommitTo(source, previous, entries, index);
    }

    static void CommitTo(const std::filesystem::path& directory, chunkdb::DirectoryLogPosition previous,
                         std::span<const chunkdb::DirectoryLogEntry> entries, std::uint64_t index) {
        using namespace chunkdb;
        const ProcessLock owner(directory);
        const ProcessLock publication(directory, ProcessLock::Mode::kServingManaged);
        const auto manifest = ReadDataDirManifest(directory).value();
        auto log = ReplicationDirectoryLog::Read(directory, manifest, std::nullopt).value();
        assert(log.Append(previous, entries, index) == entries.back().position);
    }

    void CheckReads(std::uint16_t receiver_port, chunkdb::DirectoryLogPosition position, bool reader_has_access,
        unsigned value = 42U) const {
        using namespace chunkdb;
        using namespace slot_socket_test;
        Client reader(receiver_port, true);
        const auto login = [](Client& client, std::string_view user, std::string_view secret) {
            ExpectType(client.LoginReply(user, secret, scram::kTlsServerEndPoint,
                client.ChannelBinding(scram::kTlsServerEndPoint)), '%');
        };
        login(reader, "reader", "reader-secret");
        const auto block = reader.Command("GET BLOCK 0 0 FROM blocks");
        if (reader_has_access) ExpectSameReply(block, {'*', "1", {{':', std::to_string(value), {}}}});
        else assert(block.type == '-' && block.value.find("NO_TABLE") != std::string::npos);
        Client admin(receiver_port, true);
        login(admin, "peer_a", "source-secret");
        const auto status = admin.Command("SHOW REPLICATION GROUP");
        assert(Number(Field(status, "commit_index")) == position.index);
        assert(Number(Field(status, "commit_term")) == position.term);
        assert(Number(Field(status, "term")) == position.term);
        assert(Boolean(Field(status, "writes_fenced")) && Boolean(Field(status, "elections_fenced")));
        const auto fenced = admin.Command("SET BLOCK 0 0 IN blocks n = 43");
        assert(fenced.type == '-' && fenced.value.find("replication_fenced") != std::string::npos);
        assert(Boolean(Field(admin.Command("REPLICATION HELLO '" + std::string(kGroup) + "' 'a' '" + genesis +
            "' '" + Field(status, "roster_digest").value + "'"), "log_fetch")));
        const auto caught_up = admin.Command("REPLICATION FETCH " + std::to_string(position.term) + " " +
            std::to_string(position.index));
        assert(Field(caught_up, "state").value == "caught_up");
        assert(Number(Field(caught_up, "commit_index")) == position.index);
        const auto manifest = ReadDataDirManifest(receiver).value();
        const auto log = ReplicationDirectoryLog::Read(receiver, manifest, std::nullopt).value();
        const auto& digest = log.applied_prefix();
        ExpectSameReply(Field(caught_up, "preceding_prefix"),
            {'$', std::string(reinterpret_cast<const char*>(digest.data()), digest.size()), {}});
    }

    [[nodiscard]] std::array<std::optional<std::string>, 5U> ReceiverCut() const {
        using namespace chunkdb;
        const auto read = [&](std::string_view name) -> std::optional<std::string> {
            const auto path = receiver / name;
            if (!std::filesystem::exists(path)) return std::nullopt;
            return ReadFile(path);
        };
        return {read(kReplicationDirectoryLogName), read(kReplicationAppliedName),
            read(kUsersFileName), read(kCatalogRevisionFileName), read(kReplicationApplyName)};
    }
};

void TestLiveElections(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    test::ScopedTempDir temp{"chunkdb-election-process"};
    const auto seed = temp.path() / "seed";
    const auto roster = temp.path() / "roster";
    const auto cert = temp.path() / "cert.pem";
    const auto key = temp.path() / "key.pem";
    test::WriteTestTlsFiles(cert, key);
    constexpr std::array names{"a", "b", "c"};
    std::array<RosterListener, 3> listeners;
    {
        TableCatalog tables(ReplicationCatchUpFixture::Config(seed));
        const auto users = test::MakeUsers(seed, "admin", "secret");
        for (const auto* id : names) {
            const auto user = "peer_" + std::string(id);
            users->Create(user, test::PrepareLoginVerifier(user, crypto::RandomBytes(16U),
                scram::kMinIterations), false);
            WriteFile(temp.path() / user, user + "\n");
            std::filesystem::permissions(temp.path() / user, std::filesystem::perms::owner_read);
        }
    }
    std::string contents = "group a0123456789abcdef0123456789abcde\ngenesis " + PrintReplicationGenesis(seed) + "\n";
    for (std::size_t i = 0; i < names.size(); ++i)
        contents += "voter " + std::string(names[i]) + " chunks://127.0.0.1:" +
            std::to_string(listeners[i].port()) + "/ peer_" + names[i] + "\n";
    WriteFile(roster, contents);
    std::array<std::unique_ptr<ServerProcess>, 3> servers;
    std::array<std::unique_ptr<Client>, 3> clients;
    std::vector<std::unique_ptr<RosterRelay>> relays;
    const auto start = [&](std::size_t i, bool bootstrap) {
        const auto directory = temp.path() / names[i];
        if (bootstrap) {
            std::filesystem::copy(seed, directory, std::filesystem::copy_options::recursive);
            ReplicationCatchUpFixture::Bootstrap(directory, roster, names[i]);
        }
        const std::vector<std::string> options{"--listen-uri", "chunks://127.0.0.1:0/",
            "--tls-cert", cert.string(), "--tls-key", key.string(), "--replication-elections", "on",
            "--replication-peer-password-file", (temp.path() / ("peer_" + std::string(names[i]))).string(),
            "--replication-peer-ca-file", cert.string()};
        servers[i] = std::make_unique<ServerProcess>(binary, directory, options);
        clients[i] = std::make_unique<Client>(servers[i]->port(), true);
        clients[i]->Login();
    };
    for (std::size_t i = 0; i < names.size(); ++i) start(i, true);
    // The existing opaque relay holds one TLS stream per peer.
    for (std::size_t i = 0; i < names.size(); ++i)
        for (std::size_t j = 1; j < names.size(); ++j)
            relays.push_back(std::make_unique<RosterRelay>(listeners[i], servers[i]->port()));
    const auto leader = [&](std::uint64_t after) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (std::chrono::steady_clock::now() < until) {
            for (std::size_t i = 0; i < names.size(); ++i) {
                if (!clients[i]) continue;
                const auto status = clients[i]->Command("SHOW REPLICATION GROUP");
                if (Boolean(Field(status, "writes_fenced")) || Number(Field(status, "term")) <= after) continue;
                assert(Field(status, "role").value == "leader" && Field(status, "leader_id").value == names[i]);
                assert(Number(Field(status, "term")) == Number(Field(status, "commit_term")));
                return std::make_pair(i, Number(Field(status, "term")));
            }
        }
        throw std::runtime_error("no serving leader after term " + std::to_string(after));
    };
    const auto [first, term] = leader(0U);
    assert(clients[first]->Command("REPLICATION VOTE 'x' 42 0 0 'x'").value.find("peer_required") != std::string::npos);
    clients[first].reset();
    servers[first]->Kill();
    const auto [second, successor] = leader(term);
    assert(second != first && successor > term);
    Client admin(servers[second]->port(), true);
    admin.Login();
    admin.Ok("ALTER REPLICATION GROUP REMOVE MEMBER '" + std::string(names[first]) + "'");
    const auto result = admin.Command("SHOW REPLICATION GROUP");
    assert(Field(result, "voters").items.size() == 2 && Field(result, "incoming_voters").items.empty());
    assert(Number(Field(result, "applied_index")) == Number(Field(result, "commit_index")));
    relays.clear();
    clients[second].reset();
    servers[second]->Kill();
    start(second, false);
    const auto restarted = clients[second]->Command("SHOW REPLICATION GROUP");
    assert(Field(restarted, "voters") == Field(result, "voters"));
    assert(Boolean(Field(restarted, "writes_fenced")));
}

// Three servers over real sockets: concurrent writers on the leader, its
// death, and its return as a follower with everything acknowledged. By then
// the log lacks what it missed, so it takes a copy of the directory first.
void TestSynchronousWrites(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    test::ScopedTempDir temp{"chunkdb-writes-process"};
    const auto seed = temp.path() / "seed";
    const auto roster = temp.path() / "roster";
    const auto cert = temp.path() / "cert.pem";
    const auto key = temp.path() / "key.pem";
    test::WriteTestTlsFiles(cert, key);
    constexpr std::array names{"a", "b", "c"};
    std::array<RosterListener, 3> listeners;
    {
        auto tables = std::make_shared<TableCatalog>(ReplicationCatchUpFixture::Config(seed));
        {
            CommandEngine engine(EngineConfig{.require_auth = false}, tables);
            SessionState session;
            assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
            assert(engine.Execute(session, "CREATE TABLE t (n u32) CHUNK 4 x 4\r\n") == "+OK\r\n");
            assert(engine.Execute(session, "CREATE TABLE large (n u32) CHUNK 128 x 128\r\n") == "+OK\r\n");
        }
        const auto users = test::MakeUsers(seed, "admin", "secret");
        for (const auto* id : names) {
            const auto user = "peer_" + std::string(id);
            users->Create(user, test::PrepareLoginVerifier(user, crypto::RandomBytes(16U),
                scram::kMinIterations), false);
            WriteFile(temp.path() / user, user + "\n");
            std::filesystem::permissions(temp.path() / user, std::filesystem::perms::owner_read);
        }
    }
    std::string contents = "group a0123456789abcdef0123456789abcde\ngenesis " + PrintReplicationGenesis(seed) + "\n";
    for (std::size_t i = 0; i < names.size(); ++i)
        contents += "voter " + std::string(names[i]) + " chunks://127.0.0.1:" +
            std::to_string(listeners[i].port()) + "/ peer_" + names[i] + "\n";
    WriteFile(roster, contents);
    std::array<std::unique_ptr<ServerProcess>, 3> servers;
    std::array<std::vector<std::unique_ptr<RosterRelay>>, 3> relays;
    const auto start = [&](std::size_t i, bool bootstrap) {
        const auto directory = temp.path() / names[i];
        if (bootstrap) {
            std::filesystem::copy(seed, directory, std::filesystem::copy_options::recursive);
            ReplicationCatchUpFixture::Bootstrap(directory, roster, names[i]);
        }
        const std::vector<std::string> options{"--listen-uri", "chunks://127.0.0.1:0/",
            "--tls-cert", cert.string(), "--tls-key", key.string(), "--replication-elections", "on",
            "--replication-sync-writes", "on", "--replication-log-retain-bytes", "1048576",
            "--replication-peer-password-file", (temp.path() / ("peer_" + std::string(names[i]))).string(),
            "--replication-peer-ca-file", cert.string()};
        servers[i] = std::make_unique<ServerProcess>(binary, directory, options);
        // Each peer has a control and a heartbeat connection here, and one
        // more fetches the directory.
        for (std::size_t j = 0; j < 5U; ++j)
            relays[i].push_back(std::make_unique<RosterRelay>(listeners[i], servers[i]->port()));
    };
    const auto connect = [&](std::size_t i) {
        auto client = std::make_unique<Client>(servers[i]->port(), true);
        client->Login();
        return client;
    };
    for (std::size_t i = 0; i < names.size(); ++i) start(i, true);
    // A session belongs to the term it logged in under, so ask a new one.
    const auto leader = [&] {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (std::chrono::steady_clock::now() < until) {
            for (std::size_t i = 0; i < names.size(); ++i) {
                if (!servers[i]) continue;
                auto client = connect(i);
                if (client->Command("SET BLOCK 1000 0 IN t n = 1").type == ':') return i;
            }
        }
        throw std::runtime_error("no leader accepted a synchronous write");
    };
    // A busy machine can change the leader. Setting a value again is harmless,
    // so each writer goes on with the next one.
    const auto write = [&](std::uint64_t base) {
        std::vector<std::thread> writers;
        std::atomic<unsigned int> failed{0U};
        for (std::uint64_t w = 0U; w < 4U; ++w)
            writers.emplace_back([&, w] {
                try {
                    auto client = connect(leader());
                    for (std::uint64_t n = 0U; n < 16U; ++n) {
                        const auto x = std::to_string(4U * (w * 16U + n));
                        const auto line = "SET BLOCK " + x + " 0 IN t n = " + std::to_string(base + n);
                        while (client->Command(line).type != ':') client = connect(leader());
                    }
                } catch (const std::exception&) {
                    ++failed;
                }
            });
        for (auto& writer : writers) writer.join();
        assert(failed.load() == 0U);
    };
    const auto check = [&](std::size_t server, std::uint64_t base) {
        const auto client = connect(server);
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        const auto complete = [&] {
            for (std::uint64_t i = 0U; i < 64U; ++i) {
                const auto row = client->Command("GET BLOCK " + std::to_string(4U * i) + " 0 FROM t");
                if (row.items.size() != 1U || Number(row.items[0]) != base + i % 16U) return false;
            }
            return true;
        };
        while (!complete()) assert(std::chrono::steady_clock::now() < until);
    };
    write(100U);
    const auto first = leader();
    servers[first]->Kill();
    servers[first].reset();
    relays[first].clear();
    check(leader(), 100U);
    write(200U);
    // More than the log retains: each statement rewrites a chunk of 64 KiB.
    {
        auto client = connect(leader());
        for (unsigned int n = 1U; n <= 24U; ++n) {
            const auto line = "SET BLOCKS 0 0 TO 127 127 IN large n = pos_x + " + std::to_string(1000U * n) +
                " WHERE NOT EXISTS OR n >= 0";
            while (client->Command(line).type != '%') client = connect(leader());
        }
    }
    // A barrier makes the tables durable, and then the log can drop entries.
    const auto second = leader();
    assert(second != first && connect(second)->Command("FLUSH WAL").value == "OK");
    start(first, false);
    for (std::size_t i = 0; i < names.size(); ++i) check(i, 200U);
    ExpectSameReply(connect(first)->Command("GET BLOCK 127 127 FROM large"), {'*', "1", {{':', "24127", {}}}});
    write(300U);
    for (std::size_t i = 0; i < names.size(); ++i) check(i, 300U);

    for (std::size_t i = 0; i < names.size(); ++i) {
        relays[i].clear();
        servers[i]->Kill();
        servers[i].reset();
    }
    const auto returned = temp.path() / names[first];
    const auto log = ReplicationDirectoryLog::Read(returned, ReadDataDirManifest(returned).value(), std::nullopt).value();
    assert(log.segmented() && log.base_covers_writes());
}

// Members built up to a compacted election log without sockets. The clock
// stands still, so each election takes only its durable writes.
class OfflineElections {
  public:
    void Open(const std::filesystem::path& root, std::uint64_t seed) {
        using namespace chunkdb;
        auto config = ReplicationCatchUpFixture::Config(root);
        auto options = std::make_shared<ReplicationElectionOptions>();
        options->now = [this] { return now_; };
        options->seed = seed;
        config.replication_elections = std::move(options);
        members_.push_back(std::make_unique<TableCatalog>(config));
        names_.push_back(members_.back()->replication_group()->membership->local_member);
        for (std::size_t i = 0; i + 1U < members_.size(); ++i) {
            Election(i).SetPeerInstance(names_.back(), Election(members_.size() - 1U).instance);
            Election(members_.size() - 1U).SetPeerInstance(names_[i], Election(i).instance);
        }
    }
    [[nodiscard]] chunkdb::ReplicationElection& Election(std::size_t i) const {
        return *members_[i]->replication_group()->election;
    }
    void Deliver(std::size_t from, std::size_t to) const {
        const auto request = Election(from).Request(names_[to]).value();
        Election(from).Observe(names_[to], request, Election(to).Receive(names_[from], Election(from).instance, request));
    }
    // The first member wins every term with the vote of the second one.
    void Lead() {
        for (unsigned i = 0U; i < 2U && Election(0).Status().role != "candidate"; ++i) {
            now_ = std::max(now_, Election(0).Status().deadline);
            Election(0).Tick();
        }
        Deliver(0, 1);
        Deliver(0, 1);
        assert(Election(0).Status().serving);
        Deliver(0, 1);
    }

  private:
    chunkdb::ElectionClock::time_point now_{};
    std::vector<std::unique_ptr<chunkdb::TableCatalog>> members_{};
    std::vector<std::string> names_{};
};

// Over real sockets, C returns behind the compacted log of the group and gets
// its base. D joins with the sealed cut and gets users, catalog and tables.
void TestElectionDirectoryTransfer(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    test::ScopedTempDir temp{"chunkdb-election-directory"};
    const auto seed = temp.path() / "seed";
    const auto roster = temp.path() / "roster";
    const auto cert = temp.path() / "cert.pem";
    const auto key = temp.path() / "key.pem";
    test::WriteTestTlsFiles(cert, key);
    constexpr std::array names{"a", "b", "c", "d"};
    std::array<RosterListener, 4> listeners;
    const auto execute = [](const std::filesystem::path& root, const std::vector<std::string>& statements) {
        auto tables = std::make_shared<TableCatalog>(ReplicationCatchUpFixture::Config(root));
        CommandEngine engine(EngineConfig{.require_auth = false}, tables);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        for (const auto& statement : statements) assert(!engine.Execute(session, statement + "\r\n").starts_with('-'));
        assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
    };
    {
        TableCatalog tables(ReplicationCatchUpFixture::Config(seed));
        const auto users = test::MakeUsers(seed, "admin", "secret");
        for (const auto* id : names) {
            const auto user = "peer_" + std::string(id);
            users->Create(user, test::PrepareLoginVerifier(user, crypto::RandomBytes(16U),
                scram::kMinIterations), false);
            WriteFile(temp.path() / user, user + "\n");
            std::filesystem::permissions(temp.path() / user, std::filesystem::perms::owner_read);
        }
    }
    execute(seed, {"CREATE TABLE blocks (n u8) CHUNK 2 x 2", "SET BLOCK 0 0 IN blocks n = 42"});
    std::string contents = "group a0123456789abcdef0123456789abcde\ngenesis " + PrintReplicationGenesis(seed) + "\n";
    for (std::size_t i = 0; i < names.size(); ++i)
        contents += std::string(i == 3U ? "learner " : "voter ") + names[i] + " chunks://127.0.0.1:" +
            std::to_string(listeners[i].port()) + "/ peer_" + names[i] + "\n";
    WriteFile(roster, contents);
    const auto prepared = temp.path() / "prepared";
    std::filesystem::copy(seed, prepared, std::filesystem::copy_options::recursive);
    execute(prepared, {"DROP TABLE blocks", "CREATE TABLE blocks (n u8) CHUNK 2 x 2",
        "SET BLOCK 0 0 IN blocks n = 91", "CREATE TABLE extra (n u8) CHUNK 2 x 2", "SET BLOCK 0 0 IN extra n = 7"});
    const auto users = ReadUsersFileImage(seed).value();
    ManagedCatalogEntry change{.before_users = crypto::Sha256Of(users), .before_catalog = ReadCatalogRevision(seed).value(),
        .after_catalog = ReadCatalogRevision(seed).value(), .after_users = users};
    ++change.after_catalog.revision;
    for (std::size_t i = 0; i < names.size(); ++i) {
        const auto directory = temp.path() / names[i];
        std::filesystem::copy(seed, directory, std::filesystem::copy_options::recursive);
        ReplicationCatchUpFixture::Bootstrap(directory, roster, names[i]);
        if (i == 3U) continue;
        const std::array entries{DirectoryLogEntry{{1U, 1U}, PrepareManagedTableEntry(directory, directory / "tables",
            prepared / "tables", DataDirVersionFloor(ReadDataDirManifest(prepared).value()),
            EncodeManagedCatalogEntry(change))}};
        ReplicationCatchUpFixture::CommitTo(directory, {}, entries, 1U);
    }
    {
        OfflineElections group;
        for (std::size_t i = 0; i < 3U; ++i) group.Open(temp.path() / names[i], 20U + i);
        group.Lead();
        for (unsigned i = 0; i < 4U && group.Election(2).Status().committed != group.Election(0).Status().committed; ++i)
            group.Deliver(0, 2);
        assert(group.Election(2).Status().committed.index == 2U);
        while (group.Election(0).Status().committed.index < 64U) group.Lead();
        assert(group.Election(1).Status().committed.index == 64U);
    }
    std::array<std::unique_ptr<ServerProcess>, 4> servers;
    std::array<std::unique_ptr<Client>, 4> clients;
    for (std::size_t i = 0; i < names.size(); ++i) {
        const std::vector<std::string> options{"--listen-uri", "chunks://127.0.0.1:0/",
            "--tls-cert", cert.string(), "--tls-key", key.string(), "--replication-elections", "on",
            "--replication-peer-password-file", (temp.path() / ("peer_" + std::string(names[i]))).string(),
            "--replication-peer-ca-file", cert.string()};
        servers[i] = std::make_unique<ServerProcess>(binary, temp.path() / names[i], options);
        clients[i] = std::make_unique<Client>(servers[i]->port(), true);
        clients[i]->Login();
    }
    ExpectSameReply(clients[3]->Command("GET BLOCK 0 0 FROM blocks"), {'*', "1", {{':', "42", {}}}});
    std::vector<std::unique_ptr<RosterRelay>> relays;
    // Three control streams reach each member, and D opens one more stream to
    // the leader for the directory.
    for (std::size_t i = 0; i < names.size(); ++i)
        for (std::size_t j = 0; j < names.size(); ++j)
            relays.push_back(std::make_unique<RosterRelay>(listeners[i], servers[i]->port()));
    const auto applied = [&](std::size_t i) {
        return Number(Field(clients[i]->Command("SHOW REPLICATION GROUP"), "applied_index"));
    };
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (applied(2) < 65U || applied(3) < 65U)
        if (std::chrono::steady_clock::now() >= until) throw std::runtime_error("a member did not catch up");
    ExpectSameReply(clients[3]->Command("GET BLOCK 0 0 FROM blocks"), {'*', "1", {{':', "91", {}}}});
    ExpectSameReply(clients[3]->Command("GET BLOCK 0 0 FROM extra"), {'*', "1", {{':', "7", {}}}});
    assert(Field(clients[3]->Command("SHOW REPLICATION GROUP"), "role").value == "learner");
    // Now D shares the catalog of the voters and can become one.
    const auto voters = [&] {
        // Any voter can lead by now, including C.
        for (std::size_t i = 0; i < 3U; ++i) {
            const auto status = clients[i]->Command("SHOW REPLICATION GROUP");
            if (Field(status, "voters").items.size() == names.size()) return true;
            if (Boolean(Field(status, "writes_fenced"))) continue;
            // The leader can still wait for the last receipt from D, or lose
            // its term. The committed roster alone ends the loop.
            Client admin(servers[i]->port(), true);
            admin.Login();
            (void)admin.Command("ALTER REPLICATION GROUP ADD MEMBER 'd'");
        }
        return false;
    };
    while (!voters())
        if (std::chrono::steady_clock::now() >= until) throw std::runtime_error("the learner was not admitted");

    relays.clear();
    for (std::size_t i = 0; i < names.size(); ++i) {
        clients[i].reset();
        servers[i]->Kill();
    }
    for (const std::size_t i : {std::size_t{2}, std::size_t{3}}) {
        const auto directory = temp.path() / names[i];
        const auto log = ReplicationDirectoryLog::Read(directory, ReadDataDirManifest(directory).value(), std::nullopt).value();
        assert(log.snapshot().entry.position.index >= 64U);
        assert(ReadTableNamespace(directory / "tables") == ReadTableNamespace(prepared / "tables"));
        std::ostringstream output;
        assert(VerifyDataDirectory(directory, output).errors == 0U);
    }
}

void TestReplicationCatchUp(const std::string& binary) {
    using namespace chunkdb;
    ReplicationCatchUpFixture fixture;
    const std::array initial{fixture.Entry({1U, 1U}, fixture.original_users),
        fixture.RevokeReader({1U, 2U}), DirectoryLogEntry{{1U, 3U}, {0xffU}}};
    const auto first_cut = initial[1U].position;
    fixture.Commit({}, initial, first_cut.index);
    const auto genesis_cut = fixture.ReceiverCut();
    {
        ServerProcess source(binary, fixture.source, fixture.Listen(), {}, 0,
            "CHUNKDB_FAILPOINT_REPLICATION_BAD_FINAL_PREFIX_ONCE");
        const RosterRelay relay(fixture.listener, source.port());
        assert(fixture.Refused(binary, fixture.receiver, 1U).find("prefix digest differs") != std::string::npos);
        assert(fixture.ReceiverCut() == genesis_cut);
    }
    const auto foreign = fixture.temp.path() / "foreign";
    const auto foreign_roster = fixture.temp.path() / "foreign-roster";
    fixture.CopySeed(foreign);
    {
        TableCatalog tables(fixture.Config(foreign));
        auto users = test::MakeUsers(foreign, "unused", "unused");
        users->Create("different_genesis", test::PrepareLoginVerifier("other-secret", crypto::RandomBytes(16U),
            scram::kMinIterations), false);
    }
    const auto other_genesis = PrintReplicationGenesis(foreign);
    assert(other_genesis != fixture.genesis);
    fixture.WriteRoster(foreign_roster, other_genesis);
    fixture.Bootstrap(foreign, foreign_roster, "b");
    const auto foreign_log = ReadFile(foreign / kReplicationDirectoryLogName);
    const auto log_path = fixture.receiver / kReplicationDirectoryLogName;
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        const RosterRelay relay(fixture.listener, source.port());
        assert(fixture.Refused(binary, foreign, 1U).find("peer_mismatch") != std::string::npos);
        assert(ReadFile(foreign / kReplicationDirectoryLogName) == foreign_log);
        ServerProcess receiver(binary, fixture.receiver, fixture.CatchUp(1U));
        fixture.CheckReads(receiver.port(), first_cut, false);
        const auto manifest = ReadDataDirManifest(fixture.receiver).value();
        const auto received = ReplicationDirectoryLog::Read(fixture.receiver, manifest, std::nullopt).value();
        assert(received.applied() == first_cut.index && received.entries().size() == 2U);
        assert(std::ranges::equal(received.entries(), std::span(initial).first(2U)));
    }
    const auto first_log = ReadFile(log_path);
    const std::array next{fixture.Entry({2U, 3U}, fixture.original_users)};
    fixture.Commit(first_cut, next, next.back().position.index);
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        const RosterRelay relay(fixture.listener, source.port());
        ServerProcess receiver(binary, fixture.receiver, fixture.CatchUp(2U));
        fixture.CheckReads(receiver.port(), next.back().position, true);
    }
    const auto second_log = ReadFile(log_path);
    assert(first_log != second_log);
    assert(fixture.Refused(binary, fixture.receiver, 1U).find("older than the local log") != std::string::npos);
    assert(ReadFile(log_path) == second_log);
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        const RosterRelay relay(fixture.listener, source.port());
        assert(fixture.Refused(binary, fixture.receiver, 3U).find("differs from the pinned term") != std::string::npos);
        assert(ReadFile(log_path) == second_log);
    }
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        const RosterRelay relay(fixture.listener, source.port());
        ServerProcess receiver(binary, fixture.receiver, fixture.CatchUp(2U));
        fixture.CheckReads(receiver.port(), next.back().position, true);
    }
    assert(ReadFile(log_path) == second_log);
    std::vector<DirectoryLogEntry> compacted;
    for (std::uint64_t index = 4U; index <= 64U; ++index)
        compacted.push_back(fixture.Entry({2U, index}, fixture.original_users));
    fixture.Commit(next.back().position, compacted, 64U);
    { TableCatalog source(fixture.Config(fixture.source)); }
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        const RosterRelay relay(fixture.listener, source.port());
        ServerProcess receiver(binary, fixture.receiver, fixture.CatchUp(2U));
        fixture.CheckReads(receiver.port(), compacted.back().position, true);
        const auto manifest = ReadDataDirManifest(fixture.receiver).value();
        const auto installed = ReplicationDirectoryLog::Read(fixture.receiver, manifest, std::nullopt).value();
        assert(installed.snapshot().entry == compacted.back() && installed.entries().empty());
    }
}

void TestReplicationCatchUpBoundsAndSource(const std::string& binary) {
    using namespace chunkdb;
    ReplicationCatchUpFixture fixture;
    const std::array entries{fixture.RevokeReader(), fixture.Entry({1U, 2U}, fixture.original_users)};
    fixture.Commit({}, entries, entries.back().position.index);
    const auto genesis_cut = fixture.ReceiverCut();

    for (const auto member : {"b", "missing"}) {
        const auto refused = fixture.Refused(binary, fixture.receiver, fixture.CatchUp(1U, member));
        assert(refused.find("source must be a different member in the local roster") != std::string::npos);
        assert(fixture.ReceiverCut() == genesis_cut);
    }

    for (const auto& [hook, diagnostic] : std::array{
             std::pair{"CHUNKDB_FAILPOINT_REPLICATION_FETCH_ENTRY_BOUND_ONCE", "outside the fetch bound"},
             std::pair{"CHUNKDB_FAILPOINT_REPLICATION_FETCH_FIRST_ENTRY_BYTE_BOUND_ONCE", "exceeds the log bound"},
             std::pair{"CHUNKDB_FAILPOINT_REPLICATION_FETCH_BYTE_BOUND_ONCE", "exceeds the log bound"}}) {
        ServerProcess source(binary, fixture.source, fixture.Listen(), {}, 0, hook);
        const RosterRelay relay(fixture.listener, source.port());
        const auto refused = fixture.Refused(binary, fixture.receiver, 1U);
        assert(refused.find(diagnostic) != std::string::npos);
        assert(fixture.ReceiverCut() == genesis_cut);
    }

    const auto wrong_ca = fixture.temp.path() / "unrelated-ca.pem";
    WriteFile(wrong_ca, test::NewTestTls().cert_pem);
    ServerProcess source(binary, fixture.source, fixture.Listen());
    const RosterRelay relay(fixture.listener, source.port());
    const auto refused = fixture.Refused(binary, fixture.receiver, fixture.CatchUp(1U, "a", wrong_ca));
    assert(refused.find("the server certificate is not trusted") != std::string::npos);
    assert(fixture.ReceiverCut() == genesis_cut);

    // The same source and receiver succeed with the source's certificate trusted.
    ServerProcess receiver(binary, fixture.receiver, fixture.CatchUp(1U));
    fixture.CheckReads(receiver.port(), entries.back().position, true);
}

void TestReplicationCatchUpNoMatch(const std::string& binary) {
    using namespace chunkdb;
    ReplicationCatchUpFixture fixture;
    const std::array entries{fixture.RevokeReader(), fixture.Entry({2U, 2U}, fixture.original_users)};
    fixture.Commit({}, entries, entries.back().position.index);
    // The receiver's term at index 1 differs from the source's retained term.
    // The source's committed end is in term 2, so it still passes the term pin.
    auto local = entries.front();
    local.position.term = 2U;
    ReplicationCatchUpFixture::CommitTo(fixture.receiver, {}, std::span(&local, 1U), local.position.index);
    {
        ServerProcess receiver(binary, fixture.receiver, fixture.Listen());
        fixture.CheckReads(receiver.port(), local.position, false);
    }
    const auto local_cut = fixture.ReceiverCut();
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        const RosterRelay relay(fixture.listener, source.port());
        const auto refused = fixture.Refused(binary, fixture.receiver, entries.back().position.term);
        assert(refused.find("source does not match the local cut") != std::string::npos);
        assert(fixture.ReceiverCut() == local_cut);
    }
    ServerProcess receiver(binary, fixture.receiver, fixture.Listen());
    fixture.CheckReads(receiver.port(), local.position, false);
}

void TestReplicationCatchUpRateLimit(const std::string& binary) {
    using namespace chunkdb;
    ReplicationCatchUpFixture fixture(1U);
    const std::array entries{fixture.RevokeReader()};
    fixture.Commit({}, entries, 1U);
    const auto genesis_cut = fixture.ReceiverCut();
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        const RosterRelay relay(fixture.listener, source.port());
        // Admission, the fragments and the final proof need at least four
        // statement credits. At one credit per second they need at least 3s.
        auto options = fixture.CatchUp(1U);
        options.insert(options.end(), {"--replication-catch-up-timeout-ms", "2000"});
        const auto refused = fixture.Refused(binary, fixture.receiver, std::move(options));
        assert(refused.find("peer transfer deadline") != std::string::npos ||
            refused.find("the server did not answer in time") != std::string::npos);
        assert(fixture.ReceiverCut() == genesis_cut);
    }
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        const RosterRelay relay(fixture.listener, source.port());
        ServerProcess receiver(binary, fixture.receiver, fixture.CatchUp(1U));
        fixture.CheckReads(receiver.port(), entries.back().position, false);
    }
}

void TestRunningReplicationCatchUp(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    ReplicationCatchUpFixture fixture;
    const std::array first{fixture.Entry({1U, 1U}, fixture.original_users)};
    fixture.Commit({}, first, 1U);
    std::unique_ptr<ServerProcess> receiver;
    {
        ServerProcess source(binary, fixture.source, fixture.Listen());
        // Forward exactly the startup connection. The bound roster socket
        // queues the next connection until the second committed cut is ready.
        const RosterRelay relay(fixture.listener, source.port(), true);
        auto options = fixture.CatchUp(1U);
        options.insert(options.end(), {"--replication-catch-up-interval-ms", "100"});
        receiver = std::make_unique<ServerProcess>(binary, fixture.receiver, std::move(options));
        fixture.CheckReads(receiver->port(), first.front().position, true);
    }
    Client reader(receiver->port(), true);
    ExpectType(reader.LoginReply("reader", "reader-secret", scram::kTlsServerEndPoint,
        reader.ChannelBinding(scram::kTlsServerEndPoint)), '%');
    // The source is down. Accept a second round after dropping the first to
    // prove that the member retries and keeps serving its previous cut.
    for (unsigned round = 0U; round < 2U; ++round) {
        pollfd pending{fixture.listener.socket(), POLLIN, 0};
        assert(poll(&pending, 1, 20000) == 1);
        const int dropped = accept(fixture.listener.socket(), nullptr, nullptr);
        assert(dropped >= 0);
        close(dropped);
    }
    ExpectSameReply(reader.Command("GET BLOCK 0 0 FROM blocks"), {'*', "1", {{':', "42", {}}}});
    const std::array next{fixture.RevokeReader({1U, 2U})};
    fixture.Commit(first.front().position, next, 2U);
    ServerProcess source(binary, fixture.source, fixture.Listen());
    const RosterRelay relay(fixture.listener, source.port());
    Client admin(receiver->port(), true);
    ExpectType(admin.LoginReply("peer_a", "source-secret", scram::kTlsServerEndPoint,
        admin.ChannelBinding(scram::kTlsServerEndPoint)), '%');
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (Number(Field(admin.Command("SHOW REPLICATION GROUP"), "commit_index")) == 1U)
        assert(std::chrono::steady_clock::now() < deadline);
    const auto denied = reader.Command("GET BLOCK 0 0 FROM blocks");
    assert(denied.type == '-' && denied.value.find("NO_TABLE") != std::string::npos);
    fixture.CheckReads(receiver->port(), next.front().position, false);
    receiver.reset();
}

// The connection is lost inside the second table piece. The source can still
// hold the dead session when the receiver returns, and one start succeeds.
void TestReplicationCatchUpResumesTables(const std::string& binary) {
    using namespace chunkdb;
    constexpr std::size_t kCut = 1310720U;
    ReplicationCatchUpFixture fixture;
    {
        auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.seed));
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        const auto created = engine.Execute(session, "CREATE TABLE extra (n u8 DEFAULT 0, label text(1000)) CHUNK 16 x 16\r\n");
        if (created != "+OK\r\n") throw std::runtime_error(created);
        // Hexadecimal noise keeps the files large even if they are compressed.
        std::mt19937_64 random(7U);
        constexpr std::string_view digits = "0123456789abcdef";
        for (std::size_t x = 0U; x < 192U; ++x) {
            for (std::size_t y = 0U; y < 16U; ++y) {
                std::string label;
                for (std::size_t i = 0U; i < 1000U; ++i) label.push_back(digits[static_cast<std::size_t>(random() & 15U)]);
                assert(engine.Execute(session, "SET BLOCK " + std::to_string(x) + " " + std::to_string(y) +
                    " IN extra label = '" + label + "'\r\n").starts_with(':'));
            }
        }
        assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
    }
    auto entry = fixture.Entry({1U, 1U}, fixture.original_users);
    entry.payload = PrepareManagedTableEntry(fixture.source, fixture.source / "tables", fixture.seed / "tables",
        DataDirVersionFloor(ReadDataDirManifest(fixture.seed).value()), entry.payload);
    const auto tables = DescribeReplicationTree(fixture.seed / "tables");
    assert(tables.content_bytes > kCut);
    const std::array entries{std::move(entry)};
    fixture.Commit({}, entries, 1U);
    ServerProcess source(binary, fixture.source, fixture.Listen());
    const RosterRelay relay(fixture.listener, source.port(), false, kCut);
    ServerProcess receiver(binary, fixture.receiver, fixture.CatchUp(1U));
    fixture.CheckReads(receiver.port(), entries.front().position, true);
    assert(DescribeReplicationTree(fixture.receiver / "tables") == tables);
}

void TestReplicationInstallCrash(const std::string& binary) {
    using namespace chunkdb;
    // The member that restarts below cannot contact the source. The last
    // crash also exercises replay of a committed, unapplied table payload.
    for (const auto* point : {
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_PIECE_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_STAGED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_RENAME_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_LOG_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_SYNC_ONCE"}) {
        ReplicationCatchUpFixture fixture;
        const auto original = fixture.ReceiverCut();
        const bool retained = std::string_view(point) == "CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_SYNC_ONCE";
        const bool staging = std::string_view(point).find("REPLICATION_TREE") != std::string_view::npos;
        const bool before = staging ||
            std::string_view(point) == "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE";
        // Between these two moves the name belongs to neither epoch.
        const bool replaced = retained || std::string_view(point).find("INSTALL_PARK") != std::string_view::npos ||
            std::string_view(point).find("INSTALL_TABLES") != std::string_view::npos;
        {
            auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.seed));
            CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
            SessionState session;
            assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
            if (replaced) {
                assert(engine.Execute(session, "DROP TABLE blocks\r\n") == "+OK\r\n");
                assert(engine.Execute(session, "CREATE TABLE blocks (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
            }
            assert(engine.Execute(session, "SET BLOCK 0 0 IN blocks n = 91\r\n").starts_with(':'));
            assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
        }
        std::vector<DirectoryLogEntry> entries;
        auto first = fixture.Entry({1U, 1U}, fixture.original_users);
        first.payload = PrepareManagedTableEntry(fixture.source, fixture.source / "tables", fixture.seed / "tables",
            DataDirVersionFloor(ReadDataDirManifest(fixture.seed).value()), first.payload);
        const auto epochs = ReadTableNamespace(fixture.seed / "tables");
        assert((epochs != ReadTableNamespace(fixture.receiver / "tables")) == replaced);
        entries.push_back(std::move(first));
        if (!retained) {
            for (std::uint64_t index = 2U; index <= 64U; ++index)
                entries.push_back(fixture.Entry({1U, index}, fixture.original_users));
        }
        const auto committed = entries.back().position;
        fixture.Commit({}, entries, committed.index);
        {
            ServerProcess source(binary, fixture.source, fixture.Listen());
            const RosterRelay relay(fixture.listener, source.port());
            auto options = fixture.CatchUp(1U);
            options.insert(options.end(), {"--data-dir", fixture.receiver.string()});
            txn_test::ScopedEnv crash(point, "1");
            (void)RunToExit(binary, fixture.child_log, std::move(options), 86);
        }
        if (before) assert(fixture.ReceiverCut() == original);
        if (std::string_view(point) == "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE") {
            assert(!std::filesystem::exists(fixture.receiver / "tables"));
            std::ostringstream pending;
            assert(VerifyDataDirectory(fixture.receiver, pending).errors == 0U);
            assert(pending.str().find("replication_install_pending") != std::string::npos);
            const auto guard = fixture.receiver / kReplicationInstallName;
            const auto checked = ReadFile(guard);
            auto broken = checked;
            broken.back() ^= 1;
            WriteFile(guard, broken);
            assert(fixture.Refused(binary, fixture.receiver, fixture.Listen()).find("install guard checksum") !=
                std::string::npos);
            WriteFile(guard, checked);
            const auto staged = fixture.receiver / ".chunkdb.lock" / "replication.stage" / kReplicationAppliedName;
            const auto applied = ReadFile(staged);
            WriteFile(staged, "corrupt");
            assert(fixture.Refused(binary, fixture.receiver, fixture.Listen()).find("guarded successor") !=
                std::string::npos);
            assert(!std::filesystem::exists(fixture.receiver / "tables"));
            WriteFile(staged, applied);
        }
        for (unsigned start = 0U; start < 2U; ++start) {
            ServerProcess receiver(binary, fixture.receiver, fixture.Listen());
            fixture.CheckReads(receiver.port(), before ? DirectoryLogPosition{} : committed, true, before ? 42U : 91U);
            assert(!std::filesystem::exists(fixture.receiver / kReplicationInstallName));
            assert(!std::filesystem::exists(fixture.receiver / ".chunkdb.lock" / "replication.stage"));
            // Neither an unfinished tree nor an unused one outlives recovery.
            const auto trees = fixture.receiver / ".chunkdb.lock" / "replication.trees";
            assert(!std::filesystem::exists(trees) || std::filesystem::is_empty(trees));
            if (!before) assert(ReadTableNamespace(fixture.receiver / "tables") == epochs);
        }
        if (staging) {
            // The same transfer succeeds from the start after a crash.
            ServerProcess source(binary, fixture.source, fixture.Listen());
            const RosterRelay relay(fixture.listener, source.port());
            ServerProcess receiver(binary, fixture.receiver, fixture.CatchUp(1U));
            fixture.CheckReads(receiver.port(), committed, true, 91U);
        }
    }
}

void TestReplicationCatchUpCrash(const std::string& binary) {
    using namespace chunkdb;
    struct CrashPoint {
        const char* hook = nullptr;
        bool committed = false;
        bool guarded = false;
    };
    const std::array points{
        CrashPoint{"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_BEFORE_RENAME_ONCE", false, false},
        CrashPoint{"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_SYNC_ONCE", true, false},
        CrashPoint{"CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_USERS_RENAME_ONCE", true, true},
    };
    for (const auto& point : points) {
        ReplicationCatchUpFixture fixture;
        const std::array entries{fixture.Entry({1U, 1U}, fixture.original_users), fixture.RevokeReader({1U, 2U})};
        const auto final = entries.back().position;
        fixture.Commit({}, entries, final.index);
        const auto genesis_cut = fixture.ReceiverCut();
        {
            ServerProcess source(binary, fixture.source, fixture.Listen());
            const RosterRelay relay(fixture.listener, source.port());
            auto options = fixture.CatchUp(1U);
            options.insert(options.end(), {"--data-dir", fixture.receiver.string()});
            txn_test::ScopedEnv crash(point.hook, "1");
            (void)RunToExit(binary, fixture.child_log, std::move(options), 86);
        }
        const auto manifest = ReadDataDirManifest(fixture.receiver).value();
        const auto interrupted = ReplicationDirectoryLog::Read(fixture.receiver, manifest, std::nullopt).value();
        assert(interrupted.committed() == (point.committed ? final.index : 0U));
        if (!point.committed) assert(fixture.ReceiverCut() == genesis_cut);
        // The users rename hook fires during the first guarded entry,
        // before any applied position has been published.
        assert(interrupted.applied() == 0U);
        assert(std::filesystem::exists(fixture.receiver / kReplicationApplyName) == point.guarded);
        if (!point.guarded)
            assert(ReadUsersFileImage(fixture.receiver) == fixture.original_users &&
                ReadCatalogRevision(fixture.receiver) == ReadCatalogRevision(fixture.seed));
        ServerProcess receiver(binary, fixture.receiver, fixture.Listen());
        fixture.CheckReads(receiver.port(), point.committed ? final : DirectoryLogPosition{}, !point.committed);
        assert(!std::filesystem::exists(fixture.receiver / kReplicationApplyName));
        assert(ReadCatalogRevision(fixture.receiver) ==
            (point.committed ? std::optional{fixture.catalog} : ReadCatalogRevision(fixture.seed)));
    }
}
#endif

void TestPersistedUsersIgnoreBootstrap(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-bootstrap");
    const auto data = dir.path() / "data";
    const auto password = dir.path() / "password";
    WriteFile(password, "secret\n");
    {
        ServerProcess server(binary, data, {"--auth", "scram", "--admin-user", "admin",
                                           "--admin-password-file", password.string()});
        const int status = server.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    const auto persisted = ReadFile(data / "chunkdb.users");
    for (const auto& options : std::vector<std::vector<std::string>>{
             {"--auth", "scram"},
             {"--auth", "scram", "--admin-password-file", (dir.path() / "missing-password").string()}}) {
        ServerProcess server(binary, data, options);
        const int fd = Connect(server.port());
        assert(fd >= 0);
        SendAll(fd, "HELLO 3\r\n");
        char buffer[1024];
        std::string reply;
        while (reply.find("\r\n") == std::string::npos) {
            const auto n = recv(fd, buffer, sizeof(buffer), 0);
            assert(n > 0);
            reply.append(buffer, static_cast<std::size_t>(n));
        }
        assert(reply.rfind("-ERR AUTH_REQUIRED", 0) == 0);
        close(fd);
        const int status = server.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        assert(ReadFile(data / "chunkdb.users") == persisted);
    }
    WriteFile(data / "chunkdb.users", "corrupt persisted users");
    const auto message = RunToExit(binary, dir.path() / "corrupt.log",
        {"--data-dir", data.string(), "--auth", "scram", "--admin-user", "admin",
         "--admin-password-file", (dir.path() / "missing-password").string()});
    assert(message.find("chunkdb.users") != std::string::npos);
    assert(message.find("missing-password") == std::string::npos);
    assert(ReadFile(data / "chunkdb.users") == "corrupt persisted users");
}

// Every entry under `root` with the bytes of its files.
std::map<std::string, std::string> Tree(const std::filesystem::path& root) {
    std::map<std::string, std::string> tree;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
        const auto relative = entry.path().lexically_relative(root).generic_string();
        tree[relative] = entry.is_regular_file() ? ReadFile(entry.path()) : std::string("<directory>");
    }
    return tree;
}

// The reply to GET BLOCK of a bits(16) block holding these two bytes.
std::string Bits(unsigned char low, unsigned char high) {
    return std::string("*1\r\n$2\r\n") + static_cast<char>(low) + static_cast<char>(high) + "\r\n";
}

// Read the single scan row's chunk form and return the page's epoch.
std::string CheckBaselineScan(std::string_view reply, const std::string& revision, std::uint8_t expected_byte) {
    const std::string prefix = "%5\r\n$6\r\nchunks\r\n*1\r\n*4\r\n:0\r\n:0\r\n" + revision + "$";
    assert(reply.starts_with(prefix));
    reply.remove_prefix(prefix.size());
    const auto header_end = reply.find("\r\n");
    assert(header_end != std::string_view::npos);
    const auto form_size = std::stoul(std::string(reply.substr(0U, header_end)));
    reply.remove_prefix(header_end + 2U);
    assert(form_size <= reply.size());
    const chunkdb::Geometry geometry({.chunk_width_blocks = 2U, .chunk_height_blocks = 2U, .block_bits = 16U});
    const auto chunk = chunkdb::DecodeChunkForm(geometry, reply.substr(0U, form_size));
    assert(!chunk.presence_bitmap.empty() && (chunk.presence_bitmap.front() & 1U) != 0U);
    assert(chunk.payload.size() >= 2U && chunk.payload[0] == expected_byte && chunk.payload[1] == expected_byte);

    reply.remove_prefix(form_size);
    constexpr std::string_view epoch_header = "\r\n$4\r\nmore\r\n#f\r\n$5\r\nepoch\r\n$32\r\n";
    assert(reply.starts_with(epoch_header));
    reply.remove_prefix(epoch_header.size());
    assert(reply.size() >= 34U && reply.substr(32U, 2U) == "\r\n");
    return std::string(reply.substr(0U, 32U));
}

// A baseline scan includes relaxed writes still in memory. With no slot
// maintenance, only the explicit barrier can preserve this batch on restart.
void TestRelaxedScanBaselineAfterCrash(const std::string& binary) {
    for (const bool flush : {false, true}) {
        chunkdb::test::ScopedTempDir dir("chunkdb-process-relaxed-baseline");
        const auto data = dir.path() / "data";
        {
            ServerProcess writer(binary, data);
            assert(Command(writer.port(), "CREATE TABLE t (bits bits(16)) CHUNK 2 x 2") == "+OK\r\n");
            const auto first = Command(writer.port(), "SET BLOCK 0 0 IN t bits = b'1111000011110000'");
            assert(first.starts_with(":"));
            assert(Command(writer.port(), "FLUSH WAL") == "+OK\r\n");

            ServerProcess reader(binary, data, {"--auth", "none", "--read-only"});
            const auto revision = Command(writer.port(), "SET BLOCK 0 0 IN t bits = b'0000111100001111'");
            assert(revision.starts_with(":"));
            const auto epoch = CheckBaselineScan(Command(writer.port(), "SCAN CHUNKS FROM t WITH DATA"), revision, 0xf0);
            // The read-only server sees the old file contents under the same epoch.
            assert(CheckBaselineScan(Command(reader.port(), "SCAN CHUNKS FROM t WITH DATA"), first, 0x0f) == epoch);
            if (flush) assert(Command(writer.port(), "FLUSH WAL") == "+OK\r\n");
        } // The process fixture kills and reaps the writer without shutdown.
        ServerProcess reopened(binary, data);
        assert(Command(reopened.port(), "GET BLOCK 0 0 FROM t") == (flush ? Bits(0xf0, 0xf0) : Bits(0x0f, 0x0f)));
    }
}

// What a --read-only server refuses: every statement that changes data,
// schema, users, rights or slots, and those that need a writer.
void ExpectReadOnlyRefusals(int port) {
    for (const std::string statement : {
             "SET BLOCK 0 0 IN default bits = b'0000000000000000'",
             "SET CHUNK 0 0 IN default $1\r\n$1\r\nx",
             "DELETE BLOCK 0 0 FROM default",
             "CREATE TABLE other (n u8) CHUNK 2 x 2",
             "ALTER TABLE default ADD COLUMN n u8 DEFAULT 1",
             "DROP TABLE default",
             "RECOVER TABLE default",
             "ENABLE FEATURE 'slot_filters'",
             "MIGRATE 'other' CREATE TABLE other (n u8) CHUNK 2 x 2",
             "CREATE SLOT 'consumer' ON default",
             "DROP SLOT 'consumer' ON default",
             "ALTER USER bot MANAGES USERS",
             "DROP USER bot",
             "GRANT READ ON default TO bot",
             "REVOKE READ ON default FROM bot",
             "WATCH default",
             "BEGIN",
             "FLUSH WAL",
             "BACKUP TO 'copy'",
         }) {
        const auto reply = Command(port, statement);
        if (reply.rfind("-ERR INVALID_ARGUMENT reason=invalid_argument ", 0) != 0 ||
            reply.find("is not available: the server opened its data directory read-only") == std::string::npos) {
            std::fprintf(stderr, "%s answered %s", statement.c_str(), reply.c_str());
            assert(false);
        }
    }
}

// --read-only next to a live writer: no writer lock, the writer's changes
// are read once they reach the files, and writes are refused.
void TestReadOnlyNextToWriter(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-read-only-live");
    const auto data = dir.path() / "data";
    auto writer = std::make_unique<ServerProcess>(binary, data);
    assert(Command(writer->port(), "CREATE TABLE default (bits bits(16)) CHUNK 2 x 2") == "+OK\r\n");
    const auto produced = Command(writer->port(), "SET BLOCK 0 0 IN default bits = b'1111000011110000'");
    assert(produced.rfind(":", 0) == 0);
    assert(Command(writer->port(), "FLUSH WAL") == "+OK\r\n");

    ServerProcess reader(binary, data, {"--auth", "none", "--read-only"});
    // bits(16), lowest bit first: 0x0f 0x0f.
    assert(Command(reader.port(), "GET BLOCK 0 0 FROM default") == "*1\r\n$2\r\n\x0f\x0f\r\n");
    assert(Command(reader.port(), "SHOW TABLES") == "*1\r\n$7\r\ndefault\r\n");
    assert(Command(reader.port(), "DESCRIBE default").find("bits") != std::string::npos);
    const auto scan = Command(reader.port(), "SCAN CHUNKS FROM default");
    const std::string scan_prefix = "%5\r\n$6\r\nchunks\r\n*1\r\n*3\r\n:0\r\n:0\r\n" + produced +
        "$4\r\nmore\r\n#f\r\n$5\r\nepoch\r\n$32\r\n";
    assert(scan.starts_with(scan_prefix));
    const auto scan_epoch = scan.substr(scan_prefix.size(), 32U);
    assert(scan == scan_prefix + scan_epoch + "\r\n$8\r\nposition\r\n_\r\n$23\r\nretained_deletion_floor\r\n:0\r\n");
    assert(Command(reader.port(), "GET CHUNK 0 0 FROM default").rfind("$", 0) == 0);
    assert(Command(reader.port(), "GET AREA 0 0 TO 1 1 FROM default").rfind("*1\r\n*3\r\n:0\r\n:0\r\n$", 0) == 0);
    assert(Command(reader.port(), "GET BLOCKS 0 0 TO 0 0 FROM default").starts_with("*1\r\n*3\r\n:0\r\n:0\r\n$"));
    assert(Command(reader.port(), "SHOW METRICS").find("chunkdb_") != std::string::npos);
    assert(Command(reader.port(), "SHOW SLOTS") == "*0\r\n");
    assert(Command(reader.port(), "SHOW MIGRATIONS") == "*0\r\n");
    assert(Command(reader.port(), "SHOW STATUS").rfind("%8\r\n$7\r\nversion\r\n", 0) == 0 &&
        Command(reader.port(), "SHOW STATUS").find("$9\r\nread_only\r\n#t\r\n$9\r\ndirectory\r\n") != std::string::npos);
    // A reader cannot establish the writer's completed frontier.
    assert(Command(reader.port(), "DESCRIBE default").find("$8\r\nrevision\r\n_\r\n") != std::string::npos);
    ExpectReadOnlyRefusals(reader.port());

    // The writer keeps writing; the reader sees its changes.
    assert(Command(writer->port(), "SET BLOCK 0 0 IN default bits = b'0000111100001111'").rfind(":", 0) == 0);
    assert(Command(writer->port(), "SET BLOCK 4 4 IN default bits = b'1000000000000000'").rfind(":", 0) == 0);
    assert(Command(writer->port(), "FLUSH WAL") == "+OK\r\n");
    assert(Command(reader.port(), "GET BLOCK 0 0 FROM default") == Bits(0xf0, 0xf0));
    assert(Command(reader.port(), "GET BLOCK 4 4 FROM default") == Bits(0x01, 0x00));

    // The reader holds no writer lock: the writer stops and starts again beside it.
    const int status = writer->Terminate();
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    assert(Command(reader.port(), "GET BLOCK 0 0 FROM default") == Bits(0xf0, 0xf0));
    writer = std::make_unique<ServerProcess>(binary, data);
    assert(Command(writer->port(), "SET BLOCK 0 0 IN default bits = b'1100000000000000'").rfind(":", 0) == 0);
    assert(Command(writer->port(), "FLUSH WAL") == "+OK\r\n");
    assert(Command(reader.port(), "GET BLOCK 0 0 FROM default") == Bits(0x03, 0x00));
}

// A writer that stopped without closing leaves recovery that only a writer
// runs: --read-only refuses the directory and leaves it as it was.
void TestReadOnlyRefusesRecovery(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-read-only-recovery");
    const auto data = dir.path() / "data";
    {
        ServerProcess writer(binary, data);
        assert(Command(writer.port(), "CREATE TABLE default (bits bits(16)) CHUNK 2 x 2") == "+OK\r\n");
        assert(Command(writer.port(), "SET BLOCK 0 0 IN default bits = b'1111000011110000'").rfind(":", 0) == 0);
        assert(Command(writer.port(), "FLUSH WAL") == "+OK\r\n");
        writer.Signal(SIGKILL);
        while (writer.Alive()) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const auto before = Tree(data);
    const auto message = RunToExit(binary, dir.path() / "recovery.log",
        {"--data-dir", data.string(), "--auth", "none", "--read-only"});
    assert(message.find("needs recovery") != std::string::npos);
    assert(message.find("without --read-only") != std::string::npos);
    assert(Tree(data) == before);
    {
        ServerProcess writer(binary, data);
        const int status = writer.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    ServerProcess reader(binary, data, {"--auth", "none", "--read-only"});
    assert(Command(reader.port(), "GET BLOCK 0 0 FROM default") == "*1\r\n$2\r\n\x0f\x0f\r\n");

    // --read-only never creates the first administrator.
    const auto users = RunToExit(binary, dir.path() / "users.log",
        {"--data-dir", data.string(), "--auth", "scram", "--read-only", "--admin-user", "admin"});
    assert(users.find("does not create the first administrator") != std::string::npos);
    assert(!std::filesystem::exists(data / "chunkdb.users"));
}

// A completed backup opens with --read-only after its inventory checks out,
// reads as its cut, and stays byte for byte what BACKUP published.
void TestReadOnlyBackup(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-read-only-backup");
    const auto data = dir.path() / "data";
    const auto backups = dir.path() / "backups";
    {
        ServerProcess writer(binary, data, {"--auth", "none", "--backup-dir", backups.string()});
        assert(Command(writer.port(), "CREATE TABLE default (bits bits(16)) CHUNK 2 x 2") == "+OK\r\n");
        assert(Command(writer.port(), "SET BLOCK 0 0 IN default bits = b'1111000011110000'").rfind(":", 0) == 0);
        assert(Command(writer.port(), "SET BLOCK 4 4 IN default bits = b'1000000000000000'").rfind(":", 0) == 0);
        assert(Command(writer.port(), "BACKUP TO 'snapshot'").rfind("%4\r\n", 0) == 0);
        assert(Command(writer.port(), "SET BLOCK 0 0 IN default bits = b'0000000000000000'").rfind(":", 0) == 0);
    }
    const auto backup = backups / "snapshot";
    const auto published = Tree(backup);
    {
        ServerProcess reader(binary, backup, {"--auth", "none", "--read-only"});
        assert(Command(reader.port(), "GET BLOCK 0 0 FROM default") == "*1\r\n$2\r\n\x0f\x0f\r\n");
        assert(Command(reader.port(), "GET BLOCK 4 4 FROM default") == Bits(0x01, 0x00));
        assert(Command(reader.port(), "SCAN CHUNKS FROM default").find("*3\r\n:2\r\n:2\r\n") != std::string::npos);
        ExpectReadOnlyRefusals(reader.port());
        const int status = reader.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    assert(Tree(backup) == published);

    // Without --read-only a backup is still refused.
    auto message = RunToExit(binary, dir.path() / "writer.log",
        {"--data-dir", backup.string(), "--auth", "none"});
    assert(message.find("use chunkdb_restore") != std::string::npos);
    assert(Tree(backup) == published);

    // A backup missing, changing or adding a file is refused, not read as if
    // a chunk were empty or held other values.
    const auto refused = [&](const char* name, const auto& damage) {
        const auto damaged = dir.path() / name;
        std::filesystem::copy(backup, damaged, std::filesystem::copy_options::recursive);
        std::filesystem::path chunk;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(damaged / "tables")) {
            if (entry.path().extension() == ".chk" || entry.path().extension() == ".wal") chunk = entry.path();
        }
        assert(!chunk.empty());
        damage(damaged, chunk);
        const auto failure = RunToExit(binary, dir.path() / (std::string(name) + ".log"),
            {"--data-dir", damaged.string(), "--auth", "none", "--read-only"});
        assert(failure.find("does not match its inventory") != std::string::npos);
    };
    refused("missing", [](const auto&, const auto& chunk) { std::filesystem::remove(chunk); });
    refused("changed", [](const auto&, const auto& chunk) {
        auto bytes = ReadFile(chunk);
        bytes.back() = static_cast<char>(bytes.back() ^ 0x01);
        WriteFile(chunk, bytes);
    });
    refused("extra", [](const auto& root, const auto&) { WriteFile(root / "foreign", "x"); });
}

// A table whose image predates ALTER TABLE ADD COLUMN reads by the current
// columns on a reader, live and from a backup, as on the writer.
void TestReadOnlyOldSchemaImages(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-read-only-old-schema");
    const auto data = dir.path() / "data";
    const auto backups = dir.path() / "backups";
    const auto log = dir.path() / "writer.log";
    {
        ServerProcess writer(binary, data,
            {"--auth", "none", "--backup-dir", backups.string(), "--foreground-relaxed-checkpoints"}, log);
        assert(Command(writer.port(), "CREATE TABLE default (a u8) CHUNK 2 x 2 WITH checkpoint_updates = 1") == "+OK\r\n");
        assert(Command(writer.port(), "SET BLOCK 0 0 IN default a = 7").rfind(":", 0) == 0);
        assert(Command(writer.port(), "SET BLOCK 1 1 IN default a = 9").rfind(":", 0) == 0);
        // The foreground policy completes the fixture's checkpoint before
        // the reply, so the image predates the schema change below.
        const int status = writer.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        assert(ReadFile(log).find("background_relaxed_checkpoints=off") != std::string::npos);
    }
    bool image = false;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(data / "tables" / "default")) {
        image = image || entry.path().extension() == ".chk";
    }
    assert(image);
    ServerProcess writer(binary, data, {"--auth", "none", "--backup-dir", backups.string()});
    assert(Command(writer.port(), "ALTER TABLE default ADD COLUMN b u16 DEFAULT 513") == "+OK\r\n");
    assert(Command(writer.port(), "BACKUP TO 'snapshot'").rfind("%4\r\n", 0) == 0);
    const std::vector<std::string> reads = {
        "GET AREA 0 0 TO 1 1 FROM default",
        "GET AREA 0 0 TO 1 1 FROM default COLUMNS b",
        "GET AREA 0 0 TO 1 1 FROM default COLUMNS b, a",
        "GET CHUNK 0 0 FROM default",
        "GET BLOCK 1 1 FROM default",
    };
    std::vector<std::string> expected;
    for (const auto& read : reads) expected.push_back(Command(writer.port(), read));
    assert(expected[4] == std::string("*2\r\n:9\r\n:513\r\n"));
    for (const auto& directory : {data, backups / "snapshot"}) {
        ServerProcess reader(binary, directory, {"--auth", "none", "--read-only"});
        for (std::size_t i = 0; i < reads.size(); ++i) {
            const auto reply = Command(reader.port(), reads[i]);
            if (reply != expected[i]) {
                std::fprintf(stderr, "%s on %s differs from the writer\n", reads[i].c_str(), directory.c_str());
                assert(false);
            }
        }
    }
}

// --auth scram with --read-only: logins use the stored users, and the users
// file keeps its bytes and its permissions, even wider than owner-only.
void TestReadOnlyWithUsers(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-read-only-users");
    const auto data = dir.path() / "data";
    const auto password = dir.path() / "password";
    WriteFile(password, "secret\n");
    {
        ServerProcess writer(binary, data, {"--auth", "scram", "--admin-user", "admin",
                                           "--admin-password-file", password.string()});
        const int status = writer.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    const auto users = data / "chunkdb.users";
    std::filesystem::permissions(users, std::filesystem::perms::group_read | std::filesystem::perms::others_read,
                                 std::filesystem::perm_options::add);
    const auto mode = std::filesystem::status(users).permissions();
    const auto bytes = ReadFile(users);
    const auto log = dir.path() / "reader.log";
    {
        ServerProcess reader(binary, data, {"--auth", "scram", "--read-only"}, log);
        const int fd = Connect(reader.port());
        assert(fd >= 0);
        SendAll(fd, "HELLO 3\r\n");
        char buffer[1024];
        std::string reply;
        while (reply.find("\r\n") == std::string::npos) {
            const auto n = recv(fd, buffer, sizeof(buffer), 0);
            assert(n > 0);
            reply.append(buffer, static_cast<std::size_t>(n));
        }
        assert(reply.rfind("-ERR AUTH_REQUIRED", 0) == 0);
        close(fd);
        const int status = reader.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    assert(std::filesystem::status(users).permissions() == mode);
    assert(ReadFile(users) == bytes);
    assert(ReadFile(log).find("users file is not owner-only") != std::string::npos);
}

using chunkdb::slot_socket_test::Boolean;
using chunkdb::slot_socket_test::Client;
using chunkdb::slot_socket_test::Closed;
using chunkdb::slot_socket_test::Error;
using chunkdb::slot_socket_test::ExpectSameReply;
using chunkdb::slot_socket_test::Field;
using chunkdb::slot_socket_test::Number;
using chunkdb::slot_socket_test::Reply;
using chunkdb::slot_socket_test::Start;

constexpr std::string_view kWatchReplication = "WATCH t REPLICATION";
constexpr std::string_view kCreatePrimary =
    "CREATE TABLE t (n u8) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'";
const std::vector<std::string> kReplicationOptions = {
    "--auth", "none", "--feed-linger-ms", "0", "--feed-progress-ms", "3600000"};

void StopCleanly(ServerProcess& server) {
    const auto status = server.Terminate();
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

std::string After(std::string_view watch, const std::string& epoch, std::uint64_t revision) {
    return std::string(watch) + " AFTER " + epoch + " " + std::to_string(revision);
}

std::string NextReplication(Client& watch, const std::string& epoch, std::uint64_t revision) {
    auto [reply, frame] = watch.ReadFrame();
    assert(reply.type == '>' && reply.items.size() == 10U && reply.items[0].value == "replication");
    assert(reply.items[1].value == epoch && Number(reply.items[2]) == revision);
    return frame;
}

Reply Apply(Client& follower, std::string_view frame) {
    std::string request = "APPLY $1\r\n";
    chunkdb::Protocol::AppendBulk(request, frame);
    follower.Send(request);
    return follower.Read();
}

std::pair<Reply, std::string> CheckResync(Client& watch, const std::string& epoch, std::uint64_t revision) {
    auto result = watch.ReadFrame();
    const auto& reply = result.first;
    assert(reply.type == '>' && reply.items.size() == 5U && reply.items[0].value == "resync");
    assert(reply.items[1].value == epoch && Number(reply.items[2]) == revision);
    return result;
}

std::uint64_t WriteBlock(Client& writer, unsigned x, unsigned value) {
    return Number(writer.Command("SET BLOCK " + std::to_string(x) + " 0 IN t n = " + std::to_string(value)));
}

void CheckBlock(Client& reader, unsigned x, std::optional<unsigned> value) {
    const auto block = reader.Command("GET BLOCK " + std::to_string(x) + " 0 FROM t");
    if (value) ExpectSameReply(block, {'*', "1", {{':', std::to_string(*value), {}}}});
    else ExpectSameReply(block, {'_', "", {}});
}

void CheckRole(Client& client, std::string_view role, const std::string& epoch, bool read_only = false) {
    const auto status = client.Command("SHOW STATUS");
    assert(Boolean(Field(status, "read_only")) == read_only);
    const auto& tables = Field(status, "tables").items;
    assert(tables.size() == 1U && Field(tables.front(), "name").value == "t");
    assert(Field(tables.front(), "state").value == "ok");
    assert(Field(tables.front(), "role").value == role && Field(tables.front(), "epoch").value == epoch);
}

struct ReplicationPair {
    chunkdb::test::ScopedTempDir dir{"chunkdb-process-replication"};
    ServerProcess primary;
    ServerProcess follower;
    Client writer;
    Client replica;
    std::string epoch;

    explicit ReplicationPair(const std::string& binary, const char* failpoint = nullptr)
        : primary(binary, dir.path() / "primary", kReplicationOptions),
          follower(binary, dir.path() / "follower", kReplicationOptions, {}, 0, failpoint),
          writer(primary.port()), replica(follower.port()) {
        writer.Hello();
        replica.Hello();
        writer.Ok(kCreatePrimary);
        epoch = Start(writer.Command("DESCRIBE t")).first;
        replica.Ok("CREATE TABLE t (n u8) CHUNK 2 x 2 WITH follower = '" + epoch + "', durability_mode = 'relaxed'");
        assert(Start(replica.Command("DESCRIBE t")) == std::make_pair(epoch, std::uint64_t{0}));
    }
};

void TestPrimaryCrashBeforeApply(const std::string& binary) {
    ReplicationPair pair(binary);
    Client watch(pair.primary.port());
    watch.Hello();
    assert(Start(watch.Command(kWatchReplication)).first == pair.epoch);
    const auto applied = WriteBlock(pair.writer, 0, 11);
    ExpectSameReply(Apply(pair.replica, NextReplication(watch, pair.epoch, applied)), {'+', "applied", {}});
    const auto acknowledged = WriteBlock(pair.writer, 2, 22);
    const auto in_flight = NextReplication(watch, pair.epoch, acknowledged);
    pair.primary.Kill();
    Closed(pair.writer);
    Closed(watch);
    const auto primary_data = pair.dir.path() / "primary";
    const auto refusal = RunToExit(binary, pair.dir.path() / "primary-read-only.log",
        {"--data-dir", primary_data.string(), "--auth", "none", "--read-only"});
    assert(refusal.find("needs recovery: its last writer stopped without closing it") != std::string::npos);
    {
        // Recover the isolated old primary, then stop it before promoting the follower.
        ServerProcess recovered(binary, primary_data, kReplicationOptions);
        Client old_client(recovered.port());
        old_client.Hello();
        CheckRole(old_client, "primary", pair.epoch);
        CheckBlock(old_client, 0, 11);
        CheckBlock(old_client, 2, 22);
        StopCleanly(recovered);
    }

    // A successful data APPLY also survives a follower process crash in relaxed mode.
    pair.follower.Kill();
    ServerProcess restarted(binary, pair.dir.path() / "follower", kReplicationOptions);
    Client replica(restarted.port());
    replica.Hello();
    CheckRole(replica, "follower", pair.epoch);
    assert(Start(replica.Command("DESCRIBE t")) == std::make_pair(pair.epoch, applied));
    CheckBlock(replica, 0, 11);
    CheckBlock(replica, 2, std::nullopt);
    Error(replica.Command("SET BLOCK 2 0 IN t n = 99"), "INVALID_ARGUMENT reason=follower ");

    const auto promoted = replica.Command("PROMOTE TABLE t");
    const auto epoch = Field(promoted, "epoch").value;
    assert(epoch != pair.epoch && Field(promoted, "parent_epoch").value == pair.epoch);
    assert(Number(Field(promoted, "fork_revision")) == applied);
    CheckRole(replica, "primary", epoch);
    Error(Apply(replica, in_flight), "NO_TABLE ");
    Error(replica.Command("PROMOTE TABLE t"), "INVALID_ARGUMENT reason=not_follower ");
    CheckBlock(replica, 0, 11);
    CheckBlock(replica, 2, std::nullopt);
    assert(WriteBlock(replica, 4, 33) > applied);
    CheckBlock(replica, 4, 33);
}

void TestReplicationLinkGap(const std::string& binary) {
    ReplicationPair pair(binary);
    Client watch(pair.primary.port());
    watch.Hello();
    assert(Start(watch.Command(kWatchReplication)).first == pair.epoch);
    const auto applied = WriteBlock(pair.writer, 0, 11);
    ExpectSameReply(Apply(pair.replica, NextReplication(watch, pair.epoch, applied)), {'+', "applied", {}});

    // The server releases the watch before closing its socket. With zero linger
    // this proves the next write runs without replication capture.
    watch.CloseWrite();
    Closed(watch);
    const auto missed = WriteBlock(pair.writer, 2, 22);
    assert(Start(pair.writer.Command("DESCRIBE t")) == std::make_pair(pair.epoch, missed));
    CheckBlock(pair.writer, 2, 22);
    Error(pair.writer.Command("PROMOTE TABLE t"), "INVALID_ARGUMENT reason=not_follower ");

    Client resumed(pair.primary.port());
    resumed.Hello();
    assert(Start(resumed.Command(After(kWatchReplication, pair.epoch, applied))) == std::make_pair(pair.epoch, applied));
    const auto capture = Start(pair.writer.Command("DESCRIBE t"));
    assert(capture.first == pair.epoch && capture.second > missed);
    const auto [resync, frame] = CheckResync(resumed, pair.epoch, capture.second);
    assert(resync.items[3].type == '_' && resync.items[4].type == '_');
    Error(Apply(pair.replica, frame), "INVALID_ARGUMENT ");
    assert(Start(pair.replica.Command("DESCRIBE t")) == std::make_pair(pair.epoch, applied));
    CheckBlock(pair.replica, 0, 11);
    CheckBlock(pair.replica, 2, std::nullopt);
    const auto live = WriteBlock(pair.writer, 4, 33);
    (void)NextReplication(resumed, pair.epoch, live);
    CheckBlock(pair.replica, 4, std::nullopt);
}

void TestLaggingFollowerPromotionFence(const std::string& binary) {
    ReplicationPair pair(binary, "CHUNKDB_FAILPOINT_PROMOTE_SYNC_FAIL_ONCE");
    Client watch(pair.primary.port());
    watch.Hello();
    assert(Start(watch.Command(kWatchReplication)).first == pair.epoch);
    const auto applied = WriteBlock(pair.writer, 0, 11);
    ExpectSameReply(Apply(pair.replica, NextReplication(watch, pair.epoch, applied)), {'+', "applied", {}});
    std::string last_frame;
    std::uint64_t head = applied;
    for (unsigned x = 2; x <= 16; x += 2) {
        const auto revision = WriteBlock(pair.writer, x, x);
        assert(revision > head);
        head = revision;
        last_frame = NextReplication(watch, pair.epoch, revision);
    }
    assert(Start(pair.writer.Command("DESCRIBE t")) == std::make_pair(pair.epoch, head));
    StopCleanly(pair.primary);
    Closed(pair.writer);
    Closed(watch);

    // Reopen the old storage read-only to model the operator's fence.
    ServerProcess old(binary, pair.dir.path() / "primary", {"--auth", "none", "--read-only"});

    assert(Start(pair.replica.Command("DESCRIBE t")) == std::make_pair(pair.epoch, applied));
    Error(pair.replica.Command("PROMOTE TABLE t"), "OUTCOME_UNKNOWN stage=table_promotion table=t ");
    const auto status = pair.replica.Command("SHOW STATUS");
    const auto& fenced = Field(status, "fenced").items;
    assert(fenced.size() == 1U && Field(fenced.front(), "name").value == "t");
    Error(pair.replica.Command("SET BLOCK 0 0 IN t n = 99"), "INTERNAL ");
    Error(pair.replica.Command("PROMOTE TABLE t"), "INTERNAL ");
    pair.replica.Ok("RECOVER TABLE t");
    const auto position = Start(pair.replica.Command("DESCRIBE t"));
    assert(position.first != pair.epoch);
    CheckRole(pair.replica, "primary", position.first);

    Client resume(pair.follower.port());
    resume.Hello();
    (void)Start(resume.Command(After("WATCH t", pair.epoch, head)));
    const auto resync = CheckResync(resume, position.first, position.second).first;
    assert(resync.items[3].value == pair.epoch && Number(resync.items[4]) == applied);
    Error(Apply(pair.replica, last_frame), "NO_TABLE ");
    CheckBlock(pair.replica, 0, 11);
    for (unsigned x = 2; x <= 16; x += 2) CheckBlock(pair.replica, x, std::nullopt);

    Client old_client(old.port());
    old_client.Hello();
    CheckRole(old_client, "primary", pair.epoch, true);
    const auto refused = old_client.Command("SET BLOCK 0 0 IN t n = 99");
    Error(refused, "INVALID_ARGUMENT reason=invalid_argument ");
    assert(refused.value.find("the server opened its data directory read-only") != std::string::npos);
    CheckBlock(old_client, 0, 11);
    for (unsigned x = 2; x <= 16; x += 2) CheckBlock(old_client, x, x);
}

void TestArchiveRestoreCannotSeedFollower(const std::string& binary, const std::string& restore) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-replication-archive");
    const auto data = dir.path() / "primary";
    const auto backups = dir.path() / "backups";
    const auto archive = dir.path() / "archive";
    const auto target = dir.path() / "restored";
    auto options = kReplicationOptions;
    options.insert(options.end(), {"--archive-dir", archive.string(), "--backup-dir", backups.string(),
        "--archive-interval-ms", "86400000"});
    std::string epoch;
    std::uint64_t base = 0;
    std::uint64_t restore_cut = 0;
    {
        ServerProcess primary(binary, data, options);
        Client writer(primary.port());
        writer.Hello();
        writer.Ok(kCreatePrimary);
        epoch = Start(writer.Command("DESCRIBE t")).first;
        base = WriteBlock(writer, 0, 11);
        StopCleanly(primary);  // The final pass publishes the backup's anchor.
    }
    {
        ServerProcess primary(binary, data, options);
        Client writer(primary.port());
        writer.Hello();
        // Finish the startup pass before either write so the first seal that
        // covers the requested revision is the shutdown seal covering both.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        for (;;) {
            const auto status = writer.Command("SHOW STATUS");
            const auto& archive_status = Field(status, "archive");
            assert(Field(archive_status, "error").type == '_');
            if (Number(Field(archive_status, "last_seal_ms")) != 0U) break;
            if (std::chrono::steady_clock::now() >= deadline)
                throw std::runtime_error("archive startup pass did not publish a seal");
        }
        const auto backup = writer.Command("BACKUP TO 'snapshot'");
        const auto& cuts = Field(backup, "cuts").items;
        assert(cuts.size() == 1U);
        const auto cut = Start(cuts.front());
        assert(cut.first == epoch && cut.second >= base);
        restore_cut = WriteBlock(writer, 2, 22);
        assert(restore_cut > cut.second);
        // The two revisions share a chunk WAL, so restore has to cut the segment.
        assert(WriteBlock(writer, 3, 33) > restore_cut);
        StopCleanly(primary);
    }

    const auto result = RunToExit(restore, dir.path() / "restore.log",
        {(backups / "snapshot").string(), target.string(), "--archive", archive.string(),
            "--until-revision", std::to_string(restore_cut), "--table", "t"}, 0);
    ServerProcess restored(binary, target, kReplicationOptions);
    Client recovered(restored.port());
    recovered.Hello();
    const auto [restored_epoch, restored_revision] = Start(recovered.Command("DESCRIBE t"));
    assert(restored_epoch != epoch && restored_revision == restore_cut);
    // The restore takes a writer lock and logs its acquisition before the summary.
    const auto summary = "restored table t: epoch " + restored_epoch + " at revision " + std::to_string(restore_cut) + "\n";
    assert(result == summary || result.ends_with('\n' + summary));
    CheckRole(recovered, "primary", restored_epoch);
    CheckBlock(recovered, 0, 11);
    CheckBlock(recovered, 2, 22);
    CheckBlock(recovered, 3, std::nullopt);
    Error(recovered.Command("PROMOTE TABLE t"), "INVALID_ARGUMENT reason=not_follower ");

    ServerProcess primary(binary, data, options);
    Client writer(primary.port());
    Client watch(primary.port());
    writer.Hello();
    watch.Hello();
    assert(Start(watch.Command(After(kWatchReplication, epoch, restore_cut))) == std::make_pair(epoch, restore_cut));
    const auto capture = Start(writer.Command("DESCRIBE t"));
    assert(capture.first == epoch && capture.second > restore_cut);
    (void)CheckResync(watch, epoch, capture.second);
    CheckBlock(writer, 3, 33);
    const auto live = WriteBlock(writer, 4, 44);
    Error(Apply(recovered, NextReplication(watch, epoch, live)), "NO_TABLE ");
    CheckBlock(recovered, 0, 11);
    CheckBlock(recovered, 2, 22);
    CheckBlock(recovered, 3, std::nullopt);
    CheckBlock(recovered, 4, std::nullopt);
    CheckBlock(writer, 4, 44);

    Client restored_watch(restored.port());
    restored_watch.Hello();
    (void)Start(restored_watch.Command(After("WATCH t", epoch, live)));
    const auto lineage = CheckResync(restored_watch, restored_epoch, restored_revision).first;
    assert(lineage.items[3].value == epoch && Number(lineage.items[4]) == restore_cut);
}

void TestRebuildFromCapturedPushes(const std::string& binary) {
    ReplicationPair pair(binary);
    Client watch(pair.primary.port());
    watch.Hello();
    assert(Start(watch.Command(kWatchReplication)).first == pair.epoch);
    const auto first = WriteBlock(pair.writer, 0, 11);
    const auto first_frame = NextReplication(watch, pair.epoch, first);
    ExpectSameReply(Apply(pair.replica, first_frame), {'+', "applied", {}});
    const auto saved = WriteBlock(pair.writer, 2, 22);
    const auto saved_frame = NextReplication(watch, pair.epoch, saved);
    pair.follower.Kill();

    ServerProcess replacement(binary, pair.dir.path() / "replacement", kReplicationOptions);
    Client replica(replacement.port());
    replica.Hello();
    replica.Ok("CREATE TABLE t (n u8) CHUNK 2 x 2 WITH follower = '" + pair.epoch + "'");
    assert(Start(replica.Command("DESCRIBE t")) == std::make_pair(pair.epoch, std::uint64_t{0}));
    ExpectSameReply(Apply(replica, first_frame), {'+', "applied", {}});
    ExpectSameReply(Apply(replica, saved_frame), {'+', "applied", {}});
    assert(Start(replica.Command("DESCRIBE t")) == std::make_pair(pair.epoch, saved));
    CheckBlock(replica, 0, 11);
    CheckBlock(replica, 2, 22);
    CheckBlock(replica, 4, std::nullopt);

    const auto live = WriteBlock(pair.writer, 4, 33);
    const auto live_frame = NextReplication(watch, pair.epoch, live);
    Client resumed(pair.primary.port());
    resumed.Hello();
    assert(Start(resumed.Command(After(kWatchReplication, pair.epoch, saved))) == std::make_pair(pair.epoch, saved));
    const auto replayed = NextReplication(resumed, pair.epoch, live);
    assert(replayed == live_frame);
    ExpectSameReply(Apply(replica, replayed), {'+', "applied", {}});
    CheckRole(replica, "follower", pair.epoch);
    assert(Start(replica.Command("DESCRIBE t")) == std::make_pair(pair.epoch, live));
    CheckBlock(replica, 0, 11);
    CheckBlock(replica, 2, 22);
    CheckBlock(replica, 4, 33);
}

}  // namespace
#endif

int main(int argc, char** argv) {
#ifndef _WIN32
#ifdef CHUNKDB_WITH_OPENSSL
    if (argc == 3 && std::string_view(argv[1]) == "--replication-elections") {
        TestLiveElections(argv[2]);
        TestElectionDirectoryTransfer(argv[2]);
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-sync-writes") {
        TestSynchronousWrites(argv[2]);
        std::puts("synchronous replicated write test passed");
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-catch-up-crash") {
        TestReplicationCatchUpCrash(argv[2]);
        TestReplicationInstallCrash(argv[2]);
        std::puts("replication catch-up crash test passed");
        return 0;
    }
#endif
    if (argc == 4 && std::string_view(argv[1]) == "--replication-failures") {
        TestPrimaryCrashBeforeApply(argv[2]);
        TestReplicationLinkGap(argv[2]);
        TestLaggingFollowerPromotionFence(argv[2]);
        TestArchiveRestoreCannotSeedFollower(argv[2], argv[3]);
        TestRebuildFromCapturedPushes(argv[2]);
        std::puts("replication failure tests passed");
        return 0;
    }
#endif
    if (argc != 2 && !(argc == 3 && std::string(argv[2]) == "--startup-errors")) {
        throw std::invalid_argument("usage: chunkdb_server_process_test <chunkdb_server>");
    }
#ifdef _WIN32
    (void)argv;
    std::puts("server process tests are POSIX-only (SIGPIPE); skipped");
#else
    TestStartupDiagnostics(argv[1]);
    TestListenWarnings(argv[1]);
    TestFeedLingerFlag(argv[1]);
    TestQueryLimitFlags(argv[1]);
    TestStatementTimeoutFlag(argv[1]);
    TestRemovedServerFlags(argv[1]);
    TestPersistedUsersIgnoreBootstrap(argv[1]);
    TestLogAndLimitFlagsAreValidated(argv[1]);
    TestAuditLogReopensOnHangup(argv[1]);
    TestTlsMinVersionFlag(argv[1]);
    TestReplicationTransport(argv[1]);
#ifdef CHUNKDB_WITH_OPENSSL
    TestReplicationLogFetch(argv[1]);
    TestReplicationCatchUp(argv[1]);
    TestRunningReplicationCatchUp(argv[1]);
    TestReplicationCatchUpResumesTables(argv[1]);
    TestReplicationCatchUpBoundsAndSource(argv[1]);
    TestReplicationCatchUpNoMatch(argv[1]);
    TestReplicationCatchUpRateLimit(argv[1]);
#endif
    TestTlsReloadsOnHangup(argv[1]);
    TestUnsignedNumericFlags(argv[1]);
    if (argc == 3) {
        std::puts("startup diagnostics and persisted bootstrap tests passed");
        return 0;
    }
    TestResetPeersDoNotKillTheServer(argv[1]);
    TestRelaxedScanBaselineAfterCrash(argv[1]);
    TestReadOnlyNextToWriter(argv[1]);
    TestReadOnlyRefusesRecovery(argv[1]);
    TestReadOnlyBackup(argv[1]);
    TestReadOnlyOldSchemaImages(argv[1]);
    TestReadOnlyWithUsers(argv[1]);
    TestTerminateKeepsAcknowledgedWrites(argv[1]);
#ifdef __linux__
    TestAcceptRecoversFromDescriptorExhaustion(argv[1]);
#endif
    std::puts("server process tests passed");
#endif
    return 0;
}
