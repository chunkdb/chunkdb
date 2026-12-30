// The chunkdb_server binary as a process: what only a real process shows,
// such as the default action of SIGPIPE when a peer resets a connection.
// Usage: chunkdb_server_process_test <chunkdb_server>
//        chunkdb_server_process_test --replication-restore <chunkdb_server> <chunkdb_restore>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <source_location>
#include <span>
#include <sstream>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "catalog_revision.hpp"
#include "chunk_form.hpp"
#include "listener_port_test_utils.hpp"
#include "test_utils.hpp"

#ifndef _WIN32
#include "chunkdb/engine.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "crypto.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "login_helpers.hpp"
#include "process_lock.hpp"
#include "replication_directory_log.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_peer_secret.hpp"
#include "replication_startup.hpp"
#include "replication_test_members.hpp"
#include "replication_write_entry.hpp"
#include "scram.hpp"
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

// In a child: ends it with the test, also when a signal ends the test.
void EndWithParent() {
#ifdef __linux__
    (void)prctl(PR_SET_PDEATHSIG, SIGKILL);
#endif
}

// What a test with several servers does now, so that a timeout says where it was.
[[maybe_unused]] void Step(const std::string& text) {
    std::fprintf(stderr, "step: %s\n", text.c_str());
    std::fflush(stderr);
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

    [[nodiscard]] pid_t pid() const noexcept { return pid_; }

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
    [[nodiscard]] std::string Output() const { return ReadFile(log_); }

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
            EndWithParent();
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
                                  "--large-chunk-width", "--large-chunk-height", "--allow-multi-process",
                                  "--replication-catch-up-from", "--replication-catch-up-term",
                                  "--replication-catch-up-timeout-ms", "--replication-catch-up-interval-ms"}) {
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
    // Development builds made groups with these. The error says what to do now.
    const std::pair<std::string, std::string_view> replaced[]{
        {"--replication-bootstrap", "--replication-create"},
        {"--print-replication-genesis", "--replication-create"},
        {"--convert-shared-durability-log", "--replication-create"},
        {"--replication-elections", "every replication group has elections"},
        {"--replication-sync-writes", "every replication group has elections and synchronous writes"},
    };
    for (const auto& [flag, instead] : replaced) {
        assert(help.find(flag) == std::string::npos);
        const auto data = dir.path() / flag.substr(2);
        const auto error = RunToExit(binary, log, {"--data-dir", data.string(), flag, "on"});
        assert(error.find(flag + " is not a flag any more: ") != std::string::npos);
        assert(error.find(instead) != std::string::npos && !std::filesystem::exists(data));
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

#ifdef __linux__
constexpr bool kCheckRuns = true;
#else
// The check compares the file with /proc.
constexpr bool kCheckRuns = false;
#endif

std::filesystem::path PhaseFile(const std::filesystem::path& directory) {
    return directory / ".chunkdb.lock" / "server.phase";
}

// `chunkdb-healthcheck started`, as in the container of the server.
bool Started(const std::string& check, const ServerProcess& server) {
    return std::system(("sh '" + check + "' started /proc/" + std::to_string(server.pid()) +
        "/cmdline > /dev/null 2>&1").c_str()) == 0;
}

// Waits for the phase and compares it with the check.
void AwaitPhase(const std::string& check, ServerProcess& server, const std::filesystem::path& directory,
    const std::string& phase, bool started) {
    const auto wanted = "phase=" + phase + "\nstarted=" + (started ? "1" : "0") + "\n";
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    std::string seen;
    for (;;) {
        if (std::filesystem::exists(PhaseFile(directory))) seen = ReadFile(PhaseFile(directory));
        // A restarted server writes its first phase when it serves. Until then the file
        // is that of the process before.
        const bool own = !kCheckRuns || seen.find("\npid=" + std::to_string(server.pid()) + "\n") != std::string::npos;
        if (own && seen.find(wanted) != std::string::npos) break;
        if (!server.Alive() || std::chrono::steady_clock::now() >= until)
            throw std::runtime_error("no phase " + phase + " in " + directory.string() + ": " + seen);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    if (kCheckRuns) assert(Started(check, server) == started);
}

// A standalone server has started once it serves. The file of a server that was
// killed counts for no later one.
void TestStandalonePhase(const std::string& binary, const std::string& check) {
    chunkdb::test::ScopedTempDir dir("chunkdb-process-phase");
    const auto data = dir.path() / "data";
    std::string killed;
    {
        ServerProcess server(binary, data);
        AwaitPhase(check, server, data, "serving", true);
        killed = ReadFile(PhaseFile(data));
        server.Kill();
    }
    assert(ReadFile(PhaseFile(data)) == killed);
    ServerProcess server(binary, data);
    AwaitPhase(check, server, data, "serving", true);
    // The server has said its last word, so it does not write the file again.
    WriteFile(PhaseFile(data), killed);
    if (kCheckRuns) assert(!Started(check, server));
    assert(Command(server.port(), "PING") == "+PONG\r\n");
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

constexpr std::string_view kPeerSecret = "a-secret-of-this-group";

// Replaces the file as a whole, because a running server reads it at any time.
std::filesystem::path WritePeerSecret(const std::filesystem::path& directory,
    const std::string& content = std::string(kPeerSecret) + "\n") {
    const auto path = directory / "peer-secret";
    const auto next = directory / "peer-secret.next";
    WriteFile(next, content);
    std::filesystem::permissions(next, std::filesystem::perms::owner_read);
    std::filesystem::rename(next, path);
    return path;
}

// A directory becomes a member only where the server can take TLS connections, and
// no member starts without them.
void TestReplicationTransport(const std::string& binary) {
    using namespace chunkdb;
    test::ScopedTempDir dir("chunkdb-process-replication-transport");
    const auto data = dir.path() / "data";
    const auto log = dir.path() / "server.log";
    const auto secret = WritePeerSecret(dir.path());
    CatalogConfig config;
    config.data_dir = data;
    config.default_options.wal_group_commit_updates = kProcessWalGroupCommitUpdates;
    {
        auto seed = std::make_shared<TableCatalog>(config);
        (void)test::MakeUsers(data, "admin", "secret");
        CommandEngine engine(EngineConfig{.require_auth = false}, seed);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        assert(engine.Execute(session, "CREATE TABLE blocks (n u8) CHUNK 2 x 2\r\n") == "+OK\r\n");
        assert(engine.Execute(session, "SET BLOCK 0 0 IN blocks n = 42\r\n").starts_with(':'));
        assert(engine.Execute(session, "FLUSH WAL\r\n") == "+OK\r\n");
    }
    // If a check regresses, the missing directory of the audit log still makes the
    // process exit before listening.
    const auto refused = [&](std::vector<std::string> options, std::string_view detail) {
        options.insert(options.end(), {"--data-dir", data.string(), "--audit-log",
            (dir.path() / "missing" / "audit.log").string()});
        const auto output = RunToExit(binary, log, std::move(options));
        assert(output.find(detail) != std::string::npos);
    };
    const auto refuse_plaintext = [&] {
        refused({"--replication-peer-secret-file", secret.string()},
            "managed replication requires SCRAM authentication and a TLS listener");
        refused({}, "a member of a replication group needs --replication-peer-secret-file");
    };
#ifdef CHUNKDB_WITH_OPENSSL
    const auto cert = dir.path() / "cert.pem";
    const auto key = dir.path() / "key.pem";
    test::WriteTestTlsFiles(cert, key);
    const auto tls = [&](const std::filesystem::path& private_key) {
        return std::vector<std::string>{"--listen-uri", "chunks://127.0.0.1:0/", "--tls-cert", cert.string(),
            "--tls-key", private_key.string(), "--replication-peer-secret-file", secret.string()};
    };
    const auto create = [&](const std::filesystem::path& private_key) {
        auto options = tls(private_key);
        options.insert(options.end(), {"--replication-create", "--replication-member", "a", "--replication-endpoint",
            "chunks://localhost:4242/"});
        return options;
    };
    const auto standalone = [&] {
        const auto manifest = ReadDataDirManifest(data).value();
        return (manifest.features.incompat & kFeatureQuorumFailover) == 0U && !manifest.replication_membership &&
            !ReadFeatureActivationJournal(data) && !std::filesystem::exists(data / kReplicationGenesisFileName);
    };
    const auto bad_key = dir.path() / "bad.key";
    WriteFile(bad_key, "invalid TLS key");
    for (const auto& invalid : {bad_key, dir.path() / "missing.key"}) {
        refused(create(invalid), "failed to load TLS private key");
        assert(standalone());
    }
    {
        using namespace slot_socket_test;
        ServerProcess reader(binary, data, {"--auth", "scram", "--read-only"});
        Client client(reader.port());
        client.Login();
        const Reply block{'*', "1", {{':', "42", {}}}};
        ExpectSameReply(client.Command("GET BLOCK 0 0 FROM blocks"), block);
        refused(create(key), "replication serving lease is held");
        assert(standalone());
        ExpectSameReply(client.Command("GET BLOCK 0 0 FROM blocks"), block);
        const int status = reader.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    {
        txn_test::ScopedEnv crash("CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_GENESIS_ONCE", "1");
        auto options = create(key);
        options.insert(options.end(), {"--data-dir", data.string()});
        (void)RunToExit(binary, log, std::move(options), 86);
    }
    const auto decided = ReadReplicationDecision(data, ReadDataDirManifest(data).value()).value();
    // The chunks, the users and the catalog. A start also writes the clocks and the
    // generations of the tables that it opens.
    const auto contents = [&] {
        std::map<std::filesystem::path, std::string> found;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(data)) {
            const auto name = entry.path().filename();
            if (name == kUsersFileName || name == kCatalogRevisionFileName || name.extension() == ".wal" ||
                name.extension() == ".chk")
                found.emplace(entry.path().lexically_relative(data), ReadFile(entry.path()));
        }
        return found;
    };
    const auto before = contents();
    assert(before.size() >= 3U);
    refuse_plaintext();
    const auto pending = ReadDataDirManifest(data).value();
    assert(!pending.replication_membership && ReadReplicationDecision(data, pending) == decided);
    // The rest of the creation needs no flag of the first start, and touches no
    // table and no user.
    refused(tls(key), "audit log");
    const auto finished = ReadDataDirManifest(data).value();
    assert(finished.replication_membership == decided && finished.replication_term_vote == ReplicationTermVote{});
    assert(!ReadReplicationDecision(data, finished));
    assert(contents() == before);
    {
        using namespace slot_socket_test;
        ServerProcess member(binary, data, tls(key));
        Client client(member.port(), true);
        client.Login();
        const auto group = client.Command("SHOW REPLICATION GROUP");
        assert(Field(group, "state").value == "bootstrapped" && Field(group, "member_id").value == "a");
        assert(Field(group, "genesis").value == ReplicationDigestHex(decided.genesis));
        ExpectSameReply(client.Command("GET BLOCK 0 0 FROM blocks"), {'*', "1", {{':', "42", {}}}});
        // Nobody else reads the directory of a member.
        refused({"--auth", "scram", "--read-only"}, "replication serving lease is held");
        const int status = member.Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
#else
    // A server without TLS can make no group. It refuses the directory of one all
    // the same.
    SealReplicationGroup(data, "a", "chunks://localhost:4242/");
#endif
    const auto published = ReadDataDirManifest(data).value().replication_membership.value();
    assert(published.local_member == "a");
    refuse_plaintext();
    assert(ReadDataDirManifest(data).value().replication_membership == published);
}

#ifdef CHUNKDB_WITH_OPENSSL
// Takes one connection of a member and refuses its login with an answer that
// only another member may give. Whether the caller got as far as its login.
bool RefuseAsRemoved(int listener, SSL_CTX* context) {
    const int socket = accept(listener, nullptr, nullptr);
    assert(socket >= 0);
    bool answered = false;
    {
        const std::unique_ptr<SSL, decltype(&SSL_free)> session(SSL_new(context), &SSL_free);
        assert(session && SSL_set_fd(session.get(), socket) == 1);
        std::array<char, 4096U> buffer{};
        const auto read = [&] { return SSL_read(session.get(), buffer.data(), static_cast<int>(buffer.size())); };
        const int size = SSL_accept(session.get()) == 1 ? read() : 0;
        if (size > 0) {
            const std::string_view line(buffer.data(), static_cast<std::size_t>(size));
            assert(line.starts_with("HELLO 3 USER chunkdb.peer "));
            constexpr std::string_view refusal = "-ERR AUTH_FAILED reason=member_removed no member said this\r\n";
            answered = SSL_write(session.get(), refusal.data(), static_cast<int>(refusal.size())) > 0;
            // A close with unread bytes could take the answer with it.
            while (read() > 0) {}
        }
    }
    close(socket);
    return answered;
}

// Over TLS, whoever proves the peer secret is a member. Neither a user nor
// another secret is one, and the secret changes under a running server.
void TestReplicationPeerAdmission(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    test::ScopedTempDir dir("chunkdb-process-replication-peer");
    const auto data = dir.path() / "data";
    const auto cert = dir.path() / "cert.pem";
    const auto key = dir.path() / "key.pem";
    CatalogConfig config;
    config.data_dir = data;
    {
        TableCatalog catalog(config);
        (void)test::MakeUsers(data, "admin", "secret");
    }
    test::WriteTestTlsFiles(cert, key);
    const auto secret = WritePeerSecret(dir.path());
    std::vector<std::string> options{"--listen-uri", "chunks://127.0.0.1:0/",
        "--tls-cert", cert.string(), "--tls-key", key.string()};
    const auto refuse_start = [&](const std::vector<std::string>& more, std::string_view detail) {
        auto arguments = options;
        arguments.insert(arguments.end(), more.begin(), more.end());
        // Without the check the server would reach the missing audit log.
        arguments.insert(arguments.end(), {"--data-dir", data.string(), "--audit-log",
            (dir.path() / "missing" / "audit.log").string()});
        const auto refused = RunToExit(binary, dir.path() / "refused.log", std::move(arguments));
        assert(refused.find(detail) != std::string::npos);
    };
    const std::string_view no_member = "belong to a member of a replication group, and this directory is none";
    refuse_start({"--replication-peer-secret-file", secret.string()}, no_member);
    refuse_start({"--replication-peer-ca-file", cert.string()}, no_member);
    refuse_start({"--cluster-secret-file", secret.string()}, "belong to a member of a replication group, and this server is none");
    // B never starts, so A leads nothing.
    const auto genesis = replication_test::SettleTestSeed(data);
    const auto a = replication_test::TestMember("a", true, "chunks://127.0.0.1:1/");
    const auto b = replication_test::TestMember("b", true, "chunks://127.0.0.1:2/");
    replication_test::MakeTestMember(data, genesis, replication_test::TestMembers({a, b}), "a");
    const auto membership = ReadDataDirManifest(data).value().replication_membership.value();
    refuse_start({}, "a member of a replication group needs --replication-peer-secret-file");
    options.insert(options.end(), {"--replication-peer-secret-file", secret.string(),
        "--replication-peer-ca-file", cert.string()});
    (void)WritePeerSecret(dir.path(), "too-short\n");
    refuse_start({}, "has a line of fewer than 16 bytes");
    (void)WritePeerSecret(dir.path());
    refuse_start({"--cluster-secret-file", secret.string()}, "have the same secret");
    refuse_start({"--cluster-ca-file", cert.string()}, "--cluster-ca-file needs --cluster-secret-file");
    const auto admit_as = [&](Client& peer, const ReplicationMembership& sender, const MemberRecord& self) {
        const auto hello = PeerHelloStatement(sender, self);
        const auto& record = hello.parameter.value();
        peer.Send(hello.line + "\r\n$" + std::to_string(record.size()) + "\r\n" +
            std::string(record.begin(), record.end()) + "\r\n");
        return peer.Read();
    };
    const auto admit = [&](Client& peer, const ReplicationMembership& sender) {
        return admit_as(peer, sender, b);
    };
    auto other_genesis = membership;
    other_genesis.genesis.fill(0x11U);
    auto other_group = membership;
    other_group.group.fill(0x11U);
    const auto login = [&](Client& client, std::string_view who, std::string_view password) {
        return client.LoginReply(who, password, scram::kTlsServerEndPoint,
            client.ChannelBinding(scram::kTlsServerEndPoint));
    };
    const auto refuses = [](const Reply& reply, std::string_view reason) {
        return reply.type == '-' && reply.value.find(reason) != std::string::npos;
    };
    constexpr std::string_view kNextSecret = "the-next-secret-of-it";
    const auto salt = PeerSecret(secret.string()).Accepted().front().salt;
    for (const auto password : {kPeerSecret, kNextSecret})
        (void)test::PrepareLoginVerifier(password, salt, scram::kMinIterations);
    for (unsigned start = 0U; start < 2U; ++start) {
        (void)WritePeerSecret(dir.path());
        ServerProcess source(binary, data, options);
        Client ordinary(source.port(), true);
        ExpectType(login(ordinary, "admin", "secret"), '%');
        assert(refuses(admit(ordinary, membership), "reason=peer_required"));
        ExpectSameReply(ordinary.Command("REPLICATION FETCH SNAPSHOT 0 0"),
            {'-', "ERR AUTH_FAILED reason=peer_required a directory copy requires an admitted peer", {}});
        {
            // A proxy that ends TLS cannot stand between two members.
            Client unbound(source.port(), true);
            assert(refuses(unbound.LoginReply(cql::kPeerLogin, kPeerSecret), "reason=channel_binding"));
            Client stranger(source.port(), true);
            assert(refuses(login(stranger, cql::kPeerLogin, kNextSecret), "does not accept the peer secret"));
        }
        Client peer(source.port(), true);
        ExpectType(login(peer, cql::kPeerLogin, kPeerSecret), '%');
        assert(refuses(admit(peer, other_genesis), "reason=peer_mismatch"));
        assert(refuses(admit(peer, other_group), "reason=peer_mismatch"));
        assert(refuses(peer.Command("REPLICATION FETCH SNAPSHOT 0 0"), "reason=peer_required"));
        const auto greeting = admit(peer, membership);
        assert(Field(greeting, "member_id").value == "a" && greeting.items.size() == 28U);
        assert(Field(greeting, "identity").value == StoreIdHex(a.identity));
        assert(Number(Field(greeting, "configuration_index")) == 1U);
        assert(Number(Field(greeting, "entry_version")) == kReplicationEntryVersion);
        assert(Number(Field(greeting, "known_features")) == kKnownFeatures.incompat);
        assert(refuses(peer.Command("SHOW TABLES"), "reason=peer_connection"));
        assert(refuses(peer.Command("REPLICATION FETCH 0 0"), "ERR SYNTAX"));
        assert(refuses(peer.Command("REPLICATION FETCH SNAPSHOT 0 0"), "reason=replication_fenced"));
        assert(Field(peer.Command("REPLICATION FETCH TREE '" + std::string(64U, '0') + "'"), "state").value == "no_tree");

        // The log of this server does not name this member yet. It is admitted,
        // and the server connects to its endpoint in turn.
        {
            const int listener = server_detail::CreateListenSocket("127.0.0.1", 0);
            MemberRecord newcomer;
            newcomer.identity.fill(0xeeU);
            newcomer.voter = true;
            newcomer.admitted = 100U;
            newcomer.name = "c";
            newcomer.endpoint = "chunks://127.0.0.1:" + std::to_string(server_detail::ListenSocketPort(listener)) + "/";
            Client introduced(source.port(), true);
            ExpectType(login(introduced, cql::kPeerLogin, kPeerSecret), '%');
            ExpectType(admit_as(introduced, membership, newcomer), '%');
            const std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context(SSL_CTX_new(TLS_server_method()),
                &SSL_CTX_free);
            assert(context && SSL_CTX_use_certificate_file(context.get(), cert.c_str(), SSL_FILETYPE_PEM) == 1 &&
                SSL_CTX_use_PrivateKey_file(context.get(), key.c_str(), SSL_FILETYPE_PEM) == 1);
            // That endpoint has a valid certificate and not the secret, so the
            // server does not believe that it is no member any more. It dials
            // again only after it has read the last answer.
            const auto previous = signal(SIGPIPE, SIG_IGN);
            unsigned int answers = 0U;
            for (unsigned int i = 0U; answers < 3U; ++i) {
                pollfd waiting{listener, POLLIN, 0};
                assert(i < 100U && poll(&waiting, 1, 60000) == 1);
                if (RefuseAsRemoved(listener, context.get())) ++answers;
            }
            assert(Field(ordinary.Command("SHOW REPLICATION GROUP"), "role").value != "removed");
            (void)signal(SIGPIPE, previous);
            close(listener);
        }

        // The secret changes in steps, and an open connection stays.
        (void)WritePeerSecret(dir.path(), std::string(kPeerSecret) + "\n" + std::string(kNextSecret) + "\n");
        for (const auto accepted : {kPeerSecret, kNextSecret}) {
            Client member(source.port(), true);
            ExpectType(login(member, cql::kPeerLogin, accepted), '%');
        }
        (void)WritePeerSecret(dir.path(), std::string(kNextSecret) + "\n");
        Client late(source.port(), true);
        assert(refuses(login(late, cql::kPeerLogin, kPeerSecret), "does not accept the peer secret"));
        Client renewed(source.port(), true);
        ExpectType(login(renewed, cql::kPeerLogin, kNextSecret), '%');
        assert(peer.Command("PING").value == "PONG");
        // Without its secret the server admits no member, and users still log in.
        std::filesystem::remove(secret);
        Client locked(source.port(), true);
        assert(refuses(login(locked, cql::kPeerLogin, kNextSecret), "reason=peer_secret"));
        Client again(source.port(), true);
        ExpectType(login(again, "admin", "secret"), '%');
        source.Kill();
    }
}

// The parent keeps the endpoint of a member bound across source restarts. A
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
    // With `cut`, the first connection to carry that many source bytes closes.
    RosterRelay(const RosterListener& listener, std::uint16_t source_port,
        std::size_t cut = std::numeric_limits<std::size_t>::max()) : pid_(fork()) {
        assert(pid_ >= 0);
        if (pid_ != 0) return;
        EndWithParent();
        // The runner reads the output of the test until every holder has closed it.
        const int nowhere = open("/dev/null", O_WRONLY);
        if (nowhere < 0 || dup2(nowhere, STDOUT_FILENO) < 0 || dup2(nowhere, STDERR_FILENO) < 0) _exit(1);
        signal(SIGPIPE, SIG_IGN);
        for (;;) {
            const int downstream = accept(listener.socket(), nullptr, nullptr);
            if (downstream < 0 && errno == EINTR) continue;
            if (downstream < 0) _exit(1);
            const int upstream = Connect(source_port);
            if (upstream < 0) {
                // The server is down, or between waiting and serving.
                close(downstream);
                continue;
            }
            if (Forward(downstream, upstream, cut)) cut = std::numeric_limits<std::size_t>::max();
            close(upstream);
            close(downstream);
        }
    }
    ~RosterRelay() {
        (void)kill(pid_, SIGKILL);
        assert(waitpid(pid_, nullptr, 0) == pid_);
    }
    RosterRelay(const RosterRelay&) = delete;
    RosterRelay& operator=(const RosterRelay&) = delete;

    // Open connections stay open and new ones are taken by the system, but no byte passes.
    void Freeze() const { assert(kill(pid_, SIGSTOP) == 0); }
    void Thaw() const { assert(kill(pid_, SIGCONT) == 0); }

  private:
    // Returns whether the cut closed the connection.
    static bool Forward(int downstream, int upstream, std::size_t left) {
        std::array<pollfd, 2U> sockets{{{downstream, POLLIN, 0}, {upstream, POLLIN, 0}}};
        std::array<char, 16384U> buffer{};
        for (;;) {
            const int ready = poll(sockets.data(), sockets.size(), -1);
            if (ready < 0 && errno == EINTR) continue;
            if (ready < 0) return false;
            for (std::size_t i = 0U; i < sockets.size(); ++i) {
                if (sockets[i].revents == 0) continue;
                const auto count = recv(sockets[i].fd, buffer.data(), buffer.size(), 0);
                if (count <= 0) return false;
                std::size_t sent = 0U;
                const auto size = static_cast<std::size_t>(count);
                if (i == 1U) {
                    if (size >= left) return true;
                    left -= size;
                }
                while (sent < size) {
                    const auto n = send(sockets[1U - i].fd, buffer.data() + sent, size - sent, 0);
                    if (n < 0 && errno == EINTR) continue;
                    if (n <= 0) return false;
                    sent += static_cast<std::size_t>(n);
                }
            }
        }
    }

    pid_t pid_;
};

chunkdb::CatalogConfig MemberConfig(const std::filesystem::path& directory) {
    chunkdb::CatalogConfig config;
    config.data_dir = directory;
    config.default_options.wal_group_commit_updates = kProcessWalGroupCommitUpdates;
    return config;
}

// Servers of one group whose directories are made without a server, one after the
// other from the same seed. The relays keep the endpoints that the log names.
class GroupServers {
  public:
    GroupServers(const std::string& binary, const std::vector<std::string>& tables, std::size_t members,
        std::size_t learners = 0U) : binary_(binary), secret_(WritePeerSecret(temp_.path())) {
        using namespace chunkdb;
        test::WriteTestTlsFiles(cert_, key_);
        const auto seed = temp_.path() / "seed";
        {
            auto catalog = std::make_shared<TableCatalog>(MemberConfig(seed));
            CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
            SessionState session;
            assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
            for (const auto& table : tables) assert(engine.Execute(session, table + "\r\n") == "+OK\r\n");
            (void)test::MakeUsers(seed, "admin", "secret");
        }
        const auto genesis = replication_test::SettleTestSeed(seed);
        std::vector<MemberRecord> records;
        for (std::size_t i = 0U; i < members; ++i)
            records.push_back(replication_test::TestMember(kNames.at(i), i + learners < members,
                "chunks://127.0.0.1:" + std::to_string(listeners_.at(i).port()) + "/"));
        const auto group = replication_test::TestMembers(std::move(records));
        for (std::size_t i = 0U; i < members; ++i) {
            std::filesystem::copy(seed, Path(i), std::filesystem::copy_options::recursive);
            replication_test::MakeTestMember(Path(i), genesis, group, kNames.at(i));
        }
    }

    [[nodiscard]] std::filesystem::path Path(std::size_t i) const { return temp_.path() / kNames.at(i); }
    [[nodiscard]] static std::string Name(std::size_t i) { return kNames.at(i); }
    [[nodiscard]] bool Runs(std::size_t i) const { return servers_.at(i) != nullptr; }
    ServerProcess& Server(std::size_t i) { return *servers_.at(i); }

    // With `cut`, each relay closes the first connection to carry that many bytes
    // of the server.
    void Start(std::size_t i, const std::filesystem::path& log = {},
        std::size_t cut = std::numeric_limits<std::size_t>::max()) {
        const std::vector<std::string> options{"--listen-uri", "chunks://127.0.0.1:0/", "--tls-cert", cert_.string(),
            "--tls-key", key_.string(), "--replication-log-retain-bytes", "1048576",
            "--replication-peer-secret-file", secret_.string(), "--replication-peer-ca-file", cert_.string()};
        servers_.at(i) = std::make_unique<ServerProcess>(binary_, Path(i), options, log);
        // Each peer has a control and a heartbeat connection here, and one more
        // fetches the directory.
        for (std::size_t j = 0U; j < 7U; ++j)
            relays_.at(i).push_back(std::make_unique<RosterRelay>(listeners_.at(i), servers_.at(i)->port(), cut));
    }
    void Kill(std::size_t i) {
        servers_.at(i)->Kill();
        servers_.at(i).reset();
        relays_.at(i).clear();
    }
    // Leaves tables that are durable through everything that the member applied.
    void Stop(std::size_t i) {
        const int status = servers_.at(i)->Terminate();
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        servers_.at(i).reset();
        relays_.at(i).clear();
    }
    [[nodiscard]] std::unique_ptr<chunkdb::slot_socket_test::Client> Connect(std::size_t i) {
        auto client = std::make_unique<chunkdb::slot_socket_test::Client>(servers_.at(i)->port(), true);
        client->Login();
        return client;
    }
    // The member that takes writes. A session belongs to the term it logged in
    // under, so each question has a new one.
    std::size_t Leader() {
        using namespace chunkdb::slot_socket_test;
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (std::chrono::steady_clock::now() < until) {
            for (std::size_t i = 0U; i < servers_.size(); ++i) {
                if (!servers_[i]) continue;
                const auto status = Connect(i)->Command("SHOW REPLICATION GROUP");
                if (Boolean(Field(status, "writes_fenced"))) continue;
                assert(Field(status, "role").value == "leader" && Field(status, "leader_id").value == kNames[i]);
                assert(Number(Field(status, "term")) == Number(Field(status, "commit_term")));
                return i;
            }
        }
        throw std::runtime_error("no member takes writes");
    }
    // Repeats a statement that no second run changes until a leader confirms it.
    void Change(const std::string& line) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        for (;;) {
            const auto reply = Connect(Leader())->Command(line);
            if (reply.value == "OK") return;
            if (std::chrono::steady_clock::now() >= until) throw std::runtime_error(line + ": " + reply.value);
        }
    }

  private:
    static constexpr std::array<const char*, 4U> kNames{"a", "b", "c", "d"};
    chunkdb::test::ScopedTempDir temp_{"chunkdb-group-process"};
    const std::string binary_;
    const std::filesystem::path cert_ = temp_.path() / "cert.pem";
    const std::filesystem::path key_ = temp_.path() / "key.pem";
    const std::filesystem::path secret_;
    std::array<RosterListener, 4U> listeners_{};
    std::array<std::unique_ptr<ServerProcess>, 4U> servers_{};
    // Declared last, so that they end first.
    std::array<std::vector<std::unique_ptr<RosterRelay>>, 4U> relays_{};
};

// The leader dies, and the other two take it out of the group. A member that comes
// back alone does not lead.
void TestLiveElections(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    GroupServers group(binary, {}, 3U);
    for (std::size_t i = 0U; i < 3U; ++i) group.Start(i);
    const auto first = group.Leader();
    const auto before = group.Connect(first)->Command("SHOW REPLICATION GROUP");
    assert(group.Connect(first)->Command("REPLICATION VOTE 'x' 42 0 0 'x'").value.find("peer_required") !=
        std::string::npos);
    group.Kill(first);
    const auto second = group.Leader();
    assert(second != first);
    assert(Number(Field(group.Connect(second)->Command("SHOW REPLICATION GROUP"), "term")) > Number(Field(before, "term")));
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    const auto removed = [&] {
        const auto status = group.Connect(group.Leader())->Command("SHOW REPLICATION GROUP");
        return Field(status, "voters").items.size() == 2U && Field(status, "incoming_voters").items.empty();
    };
    while (!removed()) {
        if (std::chrono::steady_clock::now() >= until) throw std::runtime_error("the lost member was not removed");
        (void)group.Connect(group.Leader())->Command("ALTER REPLICATION GROUP REMOVE MEMBER '" + GroupServers::Name(first) +
            "'");
    }
    // The removed server returns with a log that still gives it a vote. The
    // others no longer contact it, so it learns the change from their answer.
    group.Start(first);
    const auto told = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (Field(group.Connect(first)->Command("SHOW REPLICATION GROUP"), "role").value != "removed")
        if (std::chrono::steady_clock::now() >= told) throw std::runtime_error("the removed member was not told");
    const auto last = group.Leader();
    const auto result = group.Connect(last)->Command("SHOW REPLICATION GROUP");
    // Only a clean stop makes the committed end durable at once. After a crash a member
    // that is alone does not know yet that the last entries of its log are committed,
    // so it would still report the voters before them.
    group.Stop(last);
    for (std::size_t i = 0U; i < 3U; ++i)
        if (i != last) group.Kill(i);
    group.Start(last);
    const auto restarted = group.Connect(last)->Command("SHOW REPLICATION GROUP");
    assert(Field(restarted, "voters") == Field(result, "voters"));
    assert(Field(restarted, "configuration_index") == Field(result, "configuration_index"));
    assert(Boolean(Field(restarted, "writes_fenced")));
}

// Three servers over real sockets: concurrent writers on the leader, its
// death, and its return as a follower with everything acknowledged. By then
// the log lacks what it missed, so it takes a copy of the directory first.
void TestWritesOverTheNetwork(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    GroupServers group(binary, {"CREATE TABLE t (n u32) CHUNK 4 x 4", "CREATE TABLE large (n u32) CHUNK 128 x 128"}, 3U);
    for (std::size_t i = 0U; i < 3U; ++i) group.Start(i);
    // A busy machine can change the leader. Setting a value again is harmless,
    // so each writer goes on with the next one.
    const auto write = [&](std::uint64_t base) {
        std::vector<std::thread> writers;
        std::atomic<unsigned int> failed{0U};
        for (std::uint64_t w = 0U; w < 4U; ++w)
            writers.emplace_back([&, w] {
                try {
                    auto client = group.Connect(group.Leader());
                    for (std::uint64_t n = 0U; n < 16U; ++n) {
                        const auto x = std::to_string(4U * (w * 16U + n));
                        const auto line = "SET BLOCK " + x + " 0 IN t n = " + std::to_string(base + n);
                        while (client->Command(line).type != ':') client = group.Connect(group.Leader());
                    }
                } catch (const std::exception&) {
                    ++failed;
                }
            });
        for (auto& writer : writers) writer.join();
        assert(failed.load() == 0U);
    };
    const auto check = [&](std::size_t server, std::uint64_t base) {
        const auto client = group.Connect(server);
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
    const auto first = group.Leader();
    // Users go through the same log.
    const auto verifier = [](const std::string& password) {
        return scram::FormatVerifier(test::PrepareLoginVerifier(password, crypto::RandomBytes(16U), scram::kMinIterations));
    };
    group.Change("CREATE USER IF NOT EXISTS app VERIFIER '" + verifier("first") + "'");
    group.Change("GRANT READ ON t TO app");
    group.Kill(first);
    check(group.Leader(), 100U);
    write(200U);
    group.Change("CREATE USER IF NOT EXISTS late VERIFIER '" + verifier("late") + "'");
    group.Change("GRANT READ ON t TO late");
    // More than the log retains: each statement rewrites a chunk of 64 KiB.
    {
        auto client = group.Connect(group.Leader());
        for (unsigned int n = 1U; n <= 24U; ++n) {
            const auto line = "SET BLOCKS 0 0 TO 127 127 IN large n = pos_x + " + std::to_string(1000U * n) +
                " WHERE NOT EXISTS OR n >= 0";
            while (client->Command(line).type != '%') client = group.Connect(group.Leader());
        }
    }
    // A barrier makes the tables durable, and then the log can drop entries.
    const auto second = group.Leader();
    assert(second != first && group.Connect(second)->Command("FLUSH WAL").value == "OK");
    group.Start(first);
    for (std::size_t i = 0U; i < 3U; ++i) check(i, 200U);
    ExpectSameReply(group.Connect(first)->Command("GET BLOCK 127 127 FROM large"), {'*', "1", {{':', "24127", {}}}});
    // The copy of the directory brought the user that it missed, and the log
    // brings the next change of that user.
    const auto reads = [&](std::size_t server, const std::string& table, char type) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        const auto admin = group.Connect(server);
        const auto known = [&] {
            const auto users = admin->Command("SHOW USERS");
            return std::ranges::any_of(users.items, [](const Reply& user) { return Field(user, "name").value == "late"; });
        };
        while (!known()) assert(std::chrono::steady_clock::now() < until);
        Client client(group.Server(server).port(), true);
        client.Login("late", "late");
        while (client.Command("GET BLOCK 0 0 FROM " + table).type != type) assert(std::chrono::steady_clock::now() < until);
    };
    reads(first, "t", '*');
    group.Change("GRANT READ ON large TO late");
    for (std::size_t i = 0U; i < 3U; ++i) reads(i, "large", '*');
    group.Change("REVOKE READ ON t FROM late");
    for (std::size_t i = 0U; i < 3U; ++i) reads(i, "t", '-');
    write(300U);
    for (std::size_t i = 0U; i < 3U; ++i) check(i, 300U);

    // The leadership can change on a busy machine, so ask again then.
    while (group.Connect(group.Leader())->Command("AFTER LATEST GET BLOCK 0 0 FROM t").type != '*') {}
    // More reads wait for a position than the server has workers.
    {
        const auto line = "AFTER POSITION '1:a0123456789abcdef0123456789abcde:1:1000000000' WITHIN 60000 "
            "GET BLOCK 0 0 FROM t";
        std::vector<std::unique_ptr<Client>> waiting;
        for (unsigned int i = 0U; i < 4U; ++i) {
            waiting.push_back(group.Connect(first));
            waiting.back()->Line(line);
        }
        const auto other = group.Connect(first);
        const auto queued = [&] {
            std::vector<std::string> ids;
            for (const auto& entry : other->Command("SHOW CONNECTIONS").items)
                if (Field(entry, "state").value == "queued") ids.push_back(Field(entry, "id").value);
            return ids;
        };
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (queued().size() != waiting.size()) assert(std::chrono::steady_clock::now() < until);
        assert(other->Command("GET BLOCK 0 0 FROM t").type == '*');
        for (const auto& id : queued()) assert(Boolean(Field(other->Command("CANCEL " + id), "cancelled")));
        for (auto& client : waiting) {
            const auto reply = client->Read();
            assert(reply.type == '-' && reply.value.find("CANCELLED applied=false") != std::string::npos);
            assert(client->Command("AFTER POSITION '1:a0123456789abcdef0123456789abcde:0:0' GET BLOCK 0 0 FROM t").type == '*');
        }
    }

    for (std::size_t i = 0U; i < 3U; ++i) group.Kill(i);
    const auto returned = group.Path(first);
    const auto log = ReplicationDirectoryLog::Read(returned, ReadDataDirManifest(returned).value(), std::nullopt).value();
    assert(log.snapshot().entry.position.index > 1U);
}

// Servers that make a group from their flags alone. The relays keep the endpoints,
// so each server can pick its port, which stays the same after it has waited.
class CreatedServers {
  public:
    explicit CreatedServers(const std::string& binary) : binary_(binary), secret_(WritePeerSecret(temp_.path())) {
        chunkdb::test::WriteTestTlsFiles(cert_, key_);
        WriteFile(password_, "secret\n");
    }

    [[nodiscard]] std::filesystem::path Path(std::size_t i) const { return temp_.path() / kNames.at(i); }
    [[nodiscard]] std::string Endpoint(std::size_t i) const {
        return "chunks://127.0.0.1:" + std::to_string(listeners_.at(i).port()) + "/";
    }
    [[nodiscard]] std::vector<std::string> Tls() const {
        return {"--listen-uri", "chunks://127.0.0.1:0/", "--tls-cert", cert_.string(), "--tls-key", key_.string(),
            "--replication-peer-secret-file", secret_.string(), "--replication-peer-ca-file", cert_.string()};
    }
    // `peers` are the servers of the list, which every one of them gets.
    [[nodiscard]] std::vector<std::string> Options(std::size_t i, bool create, const std::vector<std::size_t>& peers) const {
        auto options = Tls();
        options.insert(options.end(), {"--admin-user", "admin", "--admin-password-file", password_.string(),
            "--replication-member", kNames.at(i), "--replication-endpoint", Endpoint(i)});
        if (create) options.push_back("--replication-create");
        std::string list;
        for (const auto peer : peers) list += (list.empty() ? "" : ",") + Endpoint(peer);
        if (!list.empty()) options.insert(options.end(), {"--replication-peers", list});
        return options;
    }
    void Start(std::size_t i, const std::vector<std::string>& options, const char* failpoint = nullptr) {
        Step("start server " + std::to_string(i));
        relays_.at(i).clear();
        servers_.at(i) = std::make_unique<ServerProcess>(binary_, Path(i), options, std::filesystem::path{}, 0,
            failpoint);
        // Two other members with their copies, probes and requests at once.
        for (unsigned int j = 0U; j < 8U; ++j)
            relays_.at(i).push_back(std::make_unique<RosterRelay>(listeners_.at(i), servers_.at(i)->port()));
    }
    ServerProcess& Server(std::size_t i) { return *servers_.at(i); }
    // The flags without a listener of the harness.
    std::string Refusal(std::size_t i, std::vector<std::string> options, int exit_code = 1) const {
        Step("server " + std::to_string(i) + " has to end by itself with " + std::to_string(exit_code));
        options.insert(options.end(), {"--data-dir", Path(i).string()});
        return RunToExit(binary_, temp_.path() / "refused.log", std::move(options), exit_code);
    }

    // The server made its own verifier, so no key is prepared for it.
    [[nodiscard]] std::unique_ptr<chunkdb::slot_socket_test::Client> Connect(std::size_t i,
        chunkdb::slot_socket_test::Reply* hello = nullptr) {
        return ConnectTo(servers_.at(i)->port(), hello);
    }
    // For a thread that runs while another one stops and starts servers.
    [[nodiscard]] static std::unique_ptr<chunkdb::slot_socket_test::Client> ConnectTo(std::uint16_t port,
        chunkdb::slot_socket_test::Reply* hello = nullptr) {
        using namespace chunkdb;
        using namespace chunkdb::slot_socket_test;
        auto client = std::make_unique<Client>(port, true);
        const auto login = scram::StartClientLogin("admin", scram::NewNonce());
        client->Send(test::HelloUserBytes(login, "admin"));
        const auto first = client->Read();
        ExpectType(first, '+');
        const auto last = scram::FinishClientLogin(login, "secret", test::ServerFirstOf("+" + first.value));
        client->Send(test::LineWithFrame("AUTH $1", last.message));
        const auto reply = client->Read();
        ExpectType(reply, '%');
        if (hello != nullptr) *hello = reply;
        return client;
    }
    // Waits until SHOW REPLICATION GROUP has this value. The connection can fail
    // while the server goes from waiting to serving.
    chunkdb::slot_socket_test::Reply Await(std::size_t i, std::string_view field, std::string_view value) {
        using namespace chunkdb::slot_socket_test;
        Step("wait for " + std::string(field) + "=" + std::string(value) + " on server " + std::to_string(i));
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        std::string seen;
        while (std::chrono::steady_clock::now() < until) {
            assert(servers_.at(i)->Alive());
            try {
                const auto status = Connect(i)->Command("SHOW REPLICATION GROUP");
                seen = DescribeReply(status);
                for (std::size_t at = 0U; at < status.items.size(); at += 2U)
                    if (status.items[at].value == field && status.items[at + 1U].value == value) return status;
            } catch (const std::runtime_error& error) {
                seen = error.what();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        throw std::runtime_error("server " + std::to_string(i) + " has no " + std::string(field) + "=" +
            std::string(value) + ": " + seen);
    }
    // The network loses all that the others send to this server. They also refuse what it
    // sends to them, because they talk only to members that they reach. A client of the
    // test connects without a relay and still gets answers.
    void Cut(std::size_t i) const {
        Step("cut server " + std::to_string(i) + " off");
        for (const auto& relay : relays_.at(i)) relay->Freeze();
    }
    void Heal(std::size_t i) const {
        Step("connect server " + std::to_string(i) + " again");
        for (const auto& relay : relays_.at(i)) relay->Thaw();
    }
    // Without a clean stop, and nobody answers at its endpoint any more.
    void Kill(std::size_t i) {
        servers_.at(i)->Kill();
        Discard(i);
    }
    // The server has ended already.
    void Discard(std::size_t i) {
        relays_.at(i).clear();
        servers_.at(i).reset();
    }
    // A server has to end soon, whatever it waits for.
    void Stop(std::size_t i) {
        Step("stop server " + std::to_string(i));
        auto& server = *servers_.at(i);
        server.Signal(SIGTERM);
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (server.Alive()) {
            if (std::chrono::steady_clock::now() >= until)
                throw std::runtime_error("server " + std::to_string(i) + " does not stop:\n" + server.Output());
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        const int status = server.exit_status();
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
            throw std::runtime_error("server " + std::to_string(i) + " ended with wait status " + std::to_string(status) +
                ":\n" + server.Output());
        servers_.at(i).reset();
    }

  private:
    static constexpr std::array<const char*, 4U> kNames{"a", "b", "c", "d"};
    chunkdb::test::ScopedTempDir temp_{"chunkdb-create-process"};
    const std::string binary_;
    const std::filesystem::path cert_ = temp_.path() / "cert.pem";
    const std::filesystem::path key_ = temp_.path() / "key.pem";
    const std::filesystem::path password_ = temp_.path() / "password";
    const std::filesystem::path secret_;
    std::array<RosterListener, 4U> listeners_{};
    std::array<std::unique_ptr<ServerProcess>, 4U> servers_{};
    // Declared last, so that they end first.
    std::array<std::vector<std::unique_ptr<RosterRelay>>, 4U> relays_{};
};

// One server alone: a new directory and one in use become a group with the first
// start, which takes writes. Every later start needs only the secret.
void TestCreateAlone(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    CreatedServers servers(binary);
    auto plain = servers.Options(0U, true, {});
    std::ranges::replace(plain, std::string("chunks://127.0.0.1:0/"), std::string("chunk://127.0.0.1:0/"));
    assert(servers.Refusal(0U, plain).find("requires SCRAM authentication and a TLS listener") != std::string::npos);
    assert(!ReadDataDirManifest(servers.Path(0U)));

    {
        // A signal between two servers ends the start, and nothing was created.
        const txn_test::ScopedEnv signal("CHUNKDB_FAILPOINT_TERMINATE_BEFORE_REPLICATION_CREATE_ONCE", "1");
        (void)servers.Refusal(0U, servers.Options(0U, true, {}), 0);
        assert(!ReadDataDirManifest(servers.Path(0U)));
    }

    servers.Start(0U, servers.Options(0U, true, {}));
    const auto first = servers.Await(0U, "role", "leader");
    assert(Field(first, "state").value == "bootstrapped");
    assert(Field(first, "voters").items.size() == 1U && Number(Field(first, "failures_tolerated")) == 0U);
    (void)servers.Await(0U, "writes_fenced", "f");
    servers.Connect(0U)->Ok("CREATE TABLE t (n u32) CHUNK 4 x 4");
    ExpectType(servers.Connect(0U)->Command("SET BLOCK 0 0 IN t n = 5"), ':');
    servers.Stop(0U);
    const auto again = [&](const std::vector<std::string>& options) {
        servers.Start(0U, options);
        const auto status = servers.Await(0U, "writes_fenced", "f");
        for (const auto* field : {"group_id", "identity", "genesis"})
            assert(Field(status, field) == Field(first, field));
        ExpectSameReply(servers.Connect(0U)->Command("GET BLOCK 0 0 FROM t"), {'*', "1", {{':', "5", {}}}});
        servers.Stop(0U);
    };
    again(servers.Options(0U, true, {}));
    again(servers.Tls());
    auto moved = servers.Options(0U, true, {});
    std::ranges::replace(moved, servers.Endpoint(0U), std::string("chunks://127.0.0.1:1/"));
    assert(servers.Refusal(0U, moved).find("the endpoint of a member cannot change") != std::string::npos);
    auto archived = servers.Tls();
    archived.insert(archived.end(), {"--archive-dir", (servers.Path(0U).parent_path() / "archive").string()});
    assert(servers.Refusal(0U, archived).find("cannot archive its WAL") != std::string::npos);

    // A directory in use, with its own users.
    {
        auto tables = std::make_shared<TableCatalog>(MemberConfig(servers.Path(1U)));
        CommandEngine engine(EngineConfig{.require_auth = false}, tables);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        assert(engine.Execute(session, "CREATE TABLE t (n u32) CHUNK 4 x 4\r\n") == "+OK\r\n");
        assert(engine.Execute(session, "SET BLOCK 0 0 IN t n = 6\r\n").starts_with(':'));
        (void)test::MakeUsers(servers.Path(1U), "admin", "secret");
    }
    servers.Start(1U, servers.Options(1U, true, {}));
    const auto second = servers.Await(1U, "writes_fenced", "f");
    assert(Field(second, "group_id") != Field(first, "group_id"));
    const auto client = servers.Connect(1U);
    ExpectSameReply(client->Command("GET BLOCK 0 0 FROM t"), {'*', "1", {{':', "6", {}}}});
    ExpectType(client->Command("SET BLOCK 0 0 IN t n = 7"), ':');
}

// Three servers with one list. Nobody creates the group before all of them are
// there, and then one of the two that may does.
void TestCreateAmongPeers(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    CreatedServers servers(binary);
    const std::vector<std::size_t> all{0U, 1U, 2U};
    servers.Start(1U, servers.Options(1U, true, all));
    servers.Start(2U, servers.Options(2U, false, all));
    (void)servers.Await(1U, "reason", "peer_unreachable");
    (void)servers.Await(2U, "reason", "no_group");
    Reply hello;
    const auto client = servers.Connect(1U, &hello);
    const auto& group = Field(Field(hello, "replication"), "group");
    assert(Field(group, "state").value == "waiting" && Field(group, "member_id").value == "b");
    assert(client->Command("BACKUP TO 'x'").value.find("reason=replication_fenced") != std::string::npos);
    assert(client->Command("SHOW TABLES").value.find("reason=replication_fenced") != std::string::npos);
    assert(!ReadDataDirManifest(servers.Path(1U)));

    // A signal ends the wait, and the directory is still empty.
    servers.Stop(1U);
    assert(!ReadDataDirManifest(servers.Path(1U)));
    assert(!std::filesystem::exists(servers.Path(1U) / ".chunkdb.lock" / "replication.waiting"));
    servers.Start(1U, servers.Options(1U, true, all));
    (void)servers.Await(1U, "reason", "peer_unreachable");

    servers.Start(0U, servers.Options(0U, true, all));
    const auto created = servers.Await(0U, "writes_fenced", "f");
    // The others join the new group by themselves, and get their votes too.
    for (const std::size_t i : {std::size_t{1U}, std::size_t{2U}}) {
        const auto status = servers.Await(i, "role", "follower");
        assert(Field(status, "group_id") == Field(created, "group_id"));
        assert(Field(status, "identity") != Field(created, "identity"));
    }

    // Tables cannot come into a group that exists.
    (void)TableCatalog(MemberConfig(servers.Path(3U))).Create("t", GeometryConfig{}, {});
    const auto refused = servers.Refusal(3U, servers.Options(3U, true, {0U, 3U}));
    assert(refused.find("this directory has tables") != std::string::npos);
    const auto joining = servers.Refusal(3U, servers.Options(3U, false, {0U, 3U}));
    assert(joining.find("this directory has tables") != std::string::npos);
    // The first one was refused after a wait, and neither left a phase.
    assert(!std::filesystem::exists(PhaseFile(servers.Path(3U))));
    assert((ReadDataDirManifest(servers.Path(3U))->features.incompat & kFeatureQuorumFailover) == 0U);
}

// The salt that a login gets does not tell which name is the first administrator, also
// not when the server goes from waiting to serving.
void TestNamesKeepTheirSalts(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    CreatedServers servers(binary);
    const auto salt = [&](const std::string& user) {
        Client client(servers.Server(1U).port(), true);
        client.Send(test::HelloUserBytes(scram::StartClientLogin(user, scram::NewNonce()), user));
        const auto first = client.Read();
        ExpectType(first, '+');
        const auto text = test::ServerFirstOf("+" + first.value);
        const auto at = text.find(",s=");
        assert(at != std::string::npos);
        return text.substr(at, text.find(",i=") - at);
    };
    servers.Start(1U, servers.Options(1U, true, {0U, 1U}));
    (void)servers.Await(1U, "reason", "peer_unreachable");
    const std::array<std::string, 2U> waiting{salt("admin"), salt("nobody")};
    // B is the one that may create, and now everyone answers.
    servers.Start(0U, servers.Options(0U, false, {0U, 1U}));
    (void)servers.Await(1U, "writes_fenced", "f");
    const std::array<std::string, 2U> serving{salt("admin"), salt("nobody")};
    assert(serving == waiting && waiting.front() != waiting.back());
}

// Servers with empty directories join a group that has data, follow it, come back
// after a restart and after the loss of a disk. One without the secret does not.
void TestJoinOverTheNetwork(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    CreatedServers servers(binary);
    const std::vector<std::size_t> all{0U, 1U, 2U};
    auto founder = servers.Options(0U, true, {});
    const auto audit = servers.Path(0U).parent_path() / "audit.log";
    founder.insert(founder.end(), {"--audit-log", audit.string()});
    servers.Start(0U, founder);
    const auto created = servers.Await(0U, "writes_fenced", "f");
    servers.Connect(0U)->Ok("CREATE TABLE t (n u32) CHUNK 4 x 4");
    const auto write = [&](unsigned int n) {
        Step("write n=" + std::to_string(n));
        ExpectType(servers.Connect(0U)->Command("SET BLOCK 0 0 IN t n = " + std::to_string(n)), ':');
    };
    const auto follows = [&](std::size_t i, unsigned int n) {
        Step("wait for n=" + std::to_string(n) + " on server " + std::to_string(i));
        const Reply expected{'*', "1", {{':', std::to_string(n), {}}}};
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        std::string seen;
        while (std::chrono::steady_clock::now() < until) {
            assert(servers.Server(i).Alive());
            try {
                const auto reply = servers.Connect(i)->Command("GET BLOCK 0 0 FROM t");
                if (reply == expected) return;
                seen = DescribeReply(reply);
            } catch (const std::runtime_error& error) {
                seen = error.what();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        throw std::runtime_error("server " + std::to_string(i) + " does not follow: " + seen);
    };
    write(5U);
    // Neither asks for a vote, so that only the statement below gives one.
    auto voter = servers.Options(1U, true, all);
    auto learner = servers.Options(2U, false, all);
    for (auto* options : {&voter, &learner}) options->insert(options->end(), {"--replication-join-as", "learner"});
    servers.Start(1U, voter);
    servers.Start(2U, learner);
    std::array<std::string, 3U> identities{};
    for (const std::size_t i : {std::size_t{1U}, std::size_t{2U}}) {
        const auto status = servers.Await(i, "role", "learner");
        assert(Field(status, "group_id") == Field(created, "group_id") && Field(status, "genesis") == Field(created, "genesis"));
        identities.at(i) = Field(status, "identity").value;
        follows(i, 5U);
    }
    write(6U);
    follows(1U, 6U);
    follows(2U, 6U);

    // The same flags serve the next start of a member, and later the secret alone.
    servers.Stop(1U);
    write(7U);
    servers.Start(1U, voter);
    follows(1U, 7U);
    servers.Stop(1U);
    servers.Start(1U, servers.Tls());
    follows(1U, 7U);
    assert(Field(servers.Await(1U, "role", "learner"), "identity").value == identities[1U]);
    Step("give server 1 a vote");
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (servers.Connect(0U)->Command("ALTER REPLICATION GROUP ADD MEMBER 'b'").value != "OK") {
        assert(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    write(8U);
    follows(1U, 8U);

    // A new disk is a new member, which takes the place of the lost learner.
    servers.Stop(2U);
    std::filesystem::remove_all(servers.Path(2U));
    servers.Start(2U, learner);
    follows(2U, 8U);
    const auto replaced = servers.Await(2U, "role", "learner");
    assert(Field(replaced, "identity").value != identities[2U]);
    const auto members = servers.Await(0U, "role", "leader");
    assert(Field(members, "voters").items.size() == 2U && Field(members, "learners").items.size() == 1U);
    assert(Field(Field(members, "learners").items.front(), "identity") == Field(replaced, "identity"));

    // The name of a voter is not free. The server goes on asking, on one connection
    // and without a line in the audit log for each question.
    auto twin = servers.Options(3U, false, {0U});
    std::ranges::replace(twin, std::string("d"), std::string("b"));
    servers.Start(3U, twin);
    assert(Field(servers.Await(3U, "reason", "name_in_use"), "state").value == "joining");
    const auto peers = [&] {
        const auto log = ReadFile(audit);
        std::size_t lines = 0U;
        for (auto at = log.find("chunkdb.peer"); at != std::string::npos; at = log.find("chunkdb.peer", at + 1U)) ++lines;
        return lines;
    };
    Step("count the audit lines of a server that waits");
    // The log is written behind the statements.
    std::this_thread::sleep_for(std::chrono::seconds(1));
    const auto before = peers();
    std::this_thread::sleep_for(std::chrono::seconds(4));
    assert(before != 0U && peers() == before);
    servers.Stop(3U);
    std::filesystem::remove_all(servers.Path(3U));

    // Without the secret a server learns nothing and changes nothing.
    const auto wrong = servers.Path(3U).parent_path() / "wrong-secret";
    WriteFile(wrong, "not-the-secret-of-this-group\n");
    std::filesystem::permissions(wrong, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    auto stranger = servers.Options(3U, false, {0U});
    const auto file = std::ranges::find(stranger, std::string("--replication-peer-secret-file"));
    *std::next(file) = wrong.string();
    servers.Start(3U, stranger);
    const auto refused = servers.Await(3U, "reason", "no_group");
    assert(Field(refused, "state").value == "waiting");
    assert(Field(refused, "detail").value.find("AUTH_FAILED") != std::string::npos);
    servers.Stop(3U);
    assert(!ReadReplicationJoin(servers.Path(3U)) && !ReadDataDirManifest(servers.Path(3U)));
}

// The leader builds an index together with two servers that joined, while a client
// writes. Every member then has it, and none after the drop.
void TestIndexesOverTheNetwork(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    CreatedServers servers(binary);
    {
        auto tables = std::make_shared<TableCatalog>(MemberConfig(servers.Path(0U)));
        CommandEngine engine(EngineConfig{.require_auth = false}, tables);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        assert(engine.Execute(session, "ENABLE FEATURE 'secondary_indexes'\r\n") == "+OK\r\n");
        assert(engine.Execute(session, "CREATE TABLE t (n u32) CHUNK 4 x 4\r\n") == "+OK\r\n");
        for (int x = 0; x < 400; x += 4)
            assert(engine.Execute(session, "SET BLOCK " + std::to_string(x) + " 0 IN t n = 7\r\n").starts_with(':'));
        (void)test::MakeUsers(servers.Path(0U), "admin", "secret");
    }
    const std::vector<std::size_t> all{0U, 1U, 2U};
    servers.Start(0U, servers.Options(0U, true, {}));
    (void)servers.Await(0U, "writes_fenced", "f");
    for (const std::size_t i : {std::size_t{1U}, std::size_t{2U}}) {
        auto options = servers.Options(i, false, all);
        options.insert(options.end(), {"--replication-join-as", "learner"});
        servers.Start(i, options);
        (void)servers.Await(i, "role", "learner");
    }
    // Waits until all members answer alike, and as the caller expects.
    const auto agree = [&](std::string_view part) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        std::string seen;
        while (std::chrono::steady_clock::now() < until) {
            seen.clear();
            std::vector<std::string> answers;
            for (const auto i : all)
                answers.push_back(DescribeReply(servers.Connect(i)->Command("GET BLOCKS FROM t COLUMNS n WHERE n = 9")));
            for (const auto& answer : answers) seen += answer + '\n';
            if (answers[0].find(part) != std::string::npos && answers[1] == answers[0] && answers[2] == answers[0]) return;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        throw std::runtime_error("the members have different indexes: " + seen);
    };
    agree("no_index");
    std::atomic<bool> built{false};
    std::jthread writer([&] {
        const auto client = servers.Connect(0U);
        for (int x = 0; !built.load() || x < 40; x = x + 4)
            ExpectType(client->Command("SET BLOCK " + std::to_string(x % 400) + " 0 IN t n = 9"), ':');
    });
    servers.Connect(0U)->Ok("CREATE INDEX idx ON t (n)");
    built.store(true);
    writer.join();
    agree("rows");
    servers.Connect(0U)->Ok("CREATE INDEX IF NOT EXISTS idx ON t (n)");
    assert(servers.Connect(1U)->Command("DROP INDEX idx ON t").value.find("reason=not_leader") != std::string::npos);
    servers.Connect(0U)->Ok("DROP INDEX idx ON t");
    agree("no_index");
}

// A consumer of a slot follows the leadership of three servers while a client
// writes. The first leader dies, and the second one sleeps through its election.
// Every acknowledged write arrives, and the position of the slot never goes back.
void TestSlotsOverTheNetwork(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    CreatedServers servers(binary);
    const std::vector<std::size_t> all{0U, 1U, 2U};
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(180);
    const auto pause = [&] {
        assert(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    };
    servers.Start(0U, servers.Options(0U, true, {}));
    (void)servers.Await(0U, "writes_fenced", "f");
    servers.Connect(0U)->Ok("CREATE TABLE t (n u32) CHUNK 4 x 4");
    servers.Connect(0U)->Ok("CREATE SLOT 's' ON t PARTITIONS 4");
    for (const std::size_t i : {std::size_t{1U}, std::size_t{2U}}) servers.Start(i, servers.Options(i, false, all));
    // They get their votes by themselves once they follow.
    const auto complete = [](const Reply& status) {
        return Field(status, "voters").items.size() == 3U && Field(status, "incoming_voters").items.empty();
    };
    while (!complete(servers.Connect(0U)->Command("SHOW REPLICATION GROUP"))) pause();

    // 0 for a server that does not run.
    std::array<std::atomic<std::uint16_t>, 3U> ports{};
    for (const auto i : all) ports.at(i) = servers.Server(i).port();
    // A new session on the leader, or none for now.
    const auto connect = [&]() -> std::pair<std::size_t, std::unique_ptr<Client>> {
        for (const auto i : all) {
            const auto port = ports.at(i).load();
            if (port == 0U) continue;
            try {
                auto client = CreatedServers::ConnectTo(port);
                if (!Boolean(Field(client->Command("SHOW REPLICATION GROUP"), "writes_fenced"))) return {i, std::move(client)};
            } catch (const std::runtime_error&) {
                // It stops or starts. The next look finds another one.
            }
        }
        return {all.size(), nullptr};
    };
    std::mutex mutex;
    std::set<std::uint64_t> written;
    unsigned int n = 0U;
    const auto write = [&](std::stop_token stop) {
        std::unique_ptr<Client> client;
        for (++n; !stop.stop_requested(); ++n) {
            try {
                if (!client) client = connect().second;
                if (!client) continue;
                const auto reply = client->Command("SET BLOCK " + std::to_string(4U * (n % 64U)) + " 0 IN t n = " + std::to_string(n));
                if (reply.type != ':') {
                    client.reset();
                    continue;
                }
                const std::lock_guard lock(mutex);
                written.insert(Number(reply));
            } catch (const std::runtime_error&) {
                client.reset();
            }
        }
    };
    std::jthread writer(write);
    const auto stop_writer = [&] {
        (void)writer.request_stop();
        writer.join();
    };

    std::unique_ptr<Client> consumer;
    std::size_t at = all.size();
    std::uint64_t acked = 0U;
    std::uint64_t sent = 0U;
    std::set<std::uint64_t> seen;
    std::string end;
    const auto attach = [&] {
        for (;; pause()) {
            std::tie(at, consumer) = connect();
            if (!consumer) continue;
            try {
                const auto slots = consumer->Command("SHOW SLOTS ON t");
                if (slots.type != '*') continue;
                const auto position = Number(Field(slots.items.at(0U), "acked"));
                assert(position >= acked);
                acked = position;
                if (consumer->Command("WATCH t SLOT 's'").type == '%') return;
            } catch (const std::runtime_error&) {
                // The leader left again.
            }
        }
    };
    // Reads one event and acknowledges it. False once the watch has ended.
    bool acknowledge = true;
    const auto step = [&] {
        assert(std::chrono::steady_clock::now() < until);
        try {
            const auto event = consumer->Read();
            if (event.type != '>') {
                end = event.value;
                return false;
            }
            const auto& kind = event.items.at(0U).value;
            if (kind != "change" && kind != "progress") return true;
            const auto revision = Number(event.items.at(2U));
            if (kind == "change") seen.insert(revision);
            if (!acknowledge) return true;
            consumer->Line("ACK " + std::to_string(revision));
            sent = revision;
            return true;
        } catch (const std::runtime_error& error) {
            end = error.what();
            return false;
        }
    };
    const auto more = [&] {
        const auto target = seen.size() + 50U;
        while (seen.size() < target)
            if (!step()) attach();
    };
    attach();
    more();

    const auto first = at;
    ports.at(first) = 0U;
    servers.Server(first).Kill();
    while (step()) {}
    attach();
    assert(at != first);
    more();
    // A process is forked with one thread only.
    stop_writer();
    servers.Start(first, servers.Tls());
    ports.at(first) = servers.Server(first).port();
    // Until another one can stop. Any of them can lead by then.
    const auto healthy = [&] {
        const auto client = connect().second;
        if (!client) return false;
        try {
            const auto status = client->Command("SHOW REPLICATION GROUP");
            return !Boolean(Field(status, "writes_fenced")) && Number(Field(status, "failures_tolerated")) == 1U;
        } catch (const std::runtime_error&) {
            return false;
        }
    };
    while (!healthy()) pause();
    writer = std::jthread(write);
    more();

    // The others elect a leader meanwhile. When the old one wakes, it ends the
    // watch and names the new one.
    const auto second = at;
    const auto port = ports.at(second).exchange(0U);
    servers.Server(second).Signal(SIGSTOP);
    while (!connect().second) pause();
    servers.Server(second).Signal(SIGCONT);
    // An ACK could meet the closed connection before the last reply is read.
    acknowledge = false;
    while (step()) {}
    acknowledge = true;
    if (end.find("reason=not_leader leader_id=") == std::string::npos)
        throw std::runtime_error("the watch of the old leader ended with: " + end);
    ports.at(second) = port;
    attach();
    more();

    stop_writer();
    // Writes without an answer can arrive too.
    while (!std::ranges::includes(seen, written))
        if (!step()) attach();
    // UNWATCH answers once the group has the last position.
    for (;;) {
        try {
            consumer->Line("UNWATCH");
            auto reply = consumer->Read();
            while (reply.type == '>') reply = consumer->Read();
            if (reply.type == '+') break;
        } catch (const std::runtime_error&) {
            // A new leader has to answer it.
        }
        attach();
        sent = 0U;
    }
    for (const auto i : all) {
        const auto position = [&] {
            return Number(Field(CreatedServers::ConnectTo(ports.at(i))->Command("SHOW SLOTS ON t").items.at(0U), "acked"));
        };
        while (position() < std::max(sent, acked)) pause();
    }
}

// Writers go on while the leadership moves by a statement and with a stop of the
// leader. Each adds one to its own number and repeats a write with the same ID until it
// is acknowledged, so a lost or a repeated write shows in the sum. Prints how long
// nobody got an answer.
void TestHandoverOverTheNetwork(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    using Clock = std::chrono::steady_clock;
    constexpr std::size_t kWriters = 3U;
    CreatedServers servers(binary);
    const std::vector<std::size_t> all{0U, 1U, 2U};
    const auto until = Clock::now() + std::chrono::seconds(240);
    const auto pause = [&] {
        assert(Clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    };
    const auto name = [&](std::size_t i) { return servers.Path(i).filename().string(); };
    // Writes that wait must not keep the statements of this test out, and a slow
    // machine gets more time than an operator would.
    const std::vector<std::string> more{"--workers", "6", "--replication-handover-ms", "20000"};
    const auto start = [&](std::size_t i, std::vector<std::string> flags) {
        flags.insert(flags.end(), more.begin(), more.end());
        servers.Start(i, flags);
    };
    start(0U, servers.Options(0U, true, {}));
    (void)servers.Await(0U, "writes_fenced", "f");
    servers.Connect(0U)->Ok("CREATE TABLE t (n u32) CHUNK 4 x 4");
    const auto place = [](std::size_t writer) { return std::to_string(4U * writer) + " 0"; };
    for (std::size_t i = 0U; i < kWriters; ++i)
        ExpectType(servers.Connect(0U)->Command("SET BLOCK " + place(i) + " IN t n = 0"), ':');
    for (const std::size_t i : {std::size_t{1U}, std::size_t{2U}}) start(i, servers.Options(i, false, all));

    // 0 for a server that does not run.
    std::array<std::atomic<std::uint16_t>, 3U> ports{};
    for (const auto i : all) ports.at(i) = servers.Server(i).port();
    // A new session on the leader, or none for now.
    const auto connect = [&]() -> std::pair<std::size_t, std::unique_ptr<Client>> {
        for (const auto i : all) {
            const auto port = ports.at(i).load();
            if (port == 0U) continue;
            try {
                auto client = CreatedServers::ConnectTo(port);
                if (!Boolean(Field(client->Command("SHOW REPLICATION GROUP"), "writes_fenced"))) return {i, std::move(client)};
            } catch (const std::runtime_error&) {
                // It stops or starts. The next look finds another one.
            }
        }
        return {all.size(), nullptr};
    };
    // The leader once every member has its vote and can be missed.
    const auto complete = [&] {
        for (;; pause()) {
            const auto [at, client] = connect();
            if (!client) continue;
            try {
                const auto status = client->Command("SHOW REPLICATION GROUP");
                if (Field(status, "voters").items.size() == 3U && Field(status, "incoming_voters").items.empty() &&
                        !Boolean(Field(status, "writes_fenced")) && Number(Field(status, "failures_tolerated")) == 1U)
                    return std::pair(at, Number(Field(status, "term")));
            } catch (const std::runtime_error&) {
                // The leader left. Another one has the answer.
            }
        }
    };

    std::mutex mutex;
    Clock::time_point last{};
    Clock::duration gap{};
    std::uint64_t acknowledged = 0U;
    std::atomic<std::size_t> unknown{0U};
    std::array<std::uint64_t, kWriters> made{};
    // Ends only after an acknowledgement, so the numbers are exact then.
    const auto write = [&](const std::stop_token& stop, std::size_t writer) {
        std::unique_ptr<Client> client;
        for (bool done = false; !done || !stop.stop_requested();) {
            assert(Clock::now() < until);
            done = false;
            try {
                if (!client) client = connect().second;
                if (!client) continue;
                client->Send(test::LineWithFrame("SET BLOCK " + place(writer) + " IN t n = n + 1 ID $1",
                    "w" + std::to_string(writer) + "-" + std::to_string(made.at(writer))));
                const auto reply = client->Read();
                done = reply.type == ':';
                if (reply.value.find("OUTCOME_UNKNOWN") != std::string::npos) unknown.fetch_add(1U);
            } catch (const std::runtime_error&) {
                // The connection is gone, and the next leader knows whether it was made.
            }
            if (!done) {
                client.reset();
                continue;
            }
            ++made.at(writer);
            const std::lock_guard lock(mutex);
            const auto now = Clock::now();
            if (acknowledged++ != 0U) gap = std::max(gap, now - last);
            last = now;
        }
    };
    std::vector<std::jthread> writers;
    const auto load = [&] {
        acknowledged = 0U;
        gap = {};
        for (std::size_t i = 0U; i < kWriters; ++i)
            writers.emplace_back([&write, i](std::stop_token stop) { write(stop, i); });
    };
    const auto count = [&] {
        const std::lock_guard lock(mutex);
        return acknowledged;
    };
    const auto go_on = [&] {
        const auto target = count() + 30U;
        while (count() < target) pause();
    };
    const auto report = [&](const std::string& what) {
        const std::lock_guard lock(mutex);
        std::printf("%s: longest time without an acknowledged write %lld ms\n", what.c_str(),
            static_cast<long long>(std::chrono::duration_cast<std::chrono::milliseconds>(gap).count()));
        std::fflush(stdout);
        gap = {};
    };
    // A process is forked with one thread only.
    const auto rest = [&] {
        for (auto& writer : writers) (void)writer.request_stop();
        writers.clear();
    };

    // The term of whoever leads now.
    const auto term_now = [&] {
        for (;; pause()) {
            const auto client = connect().second;
            if (!client) continue;
            try {
                return Number(Field(client->Command("SHOW REPLICATION GROUP"), "term"));
            } catch (const std::runtime_error&) {
                // The leader left. Another one has the answer.
            }
        }
    };
    // Every write has a definite outcome while one handover is the only election. A busy
    // machine can add another one, so each handover is looked at by itself.
    std::size_t clean = 0U;
    std::size_t disturbed = 0U;
    const auto check = [&](std::uint64_t term, std::size_t seen) {
        const auto more_unknown = unknown.load() - seen;
        const auto terms = term_now() - term;
        if (terms == 1U) {
            ++clean;
            assert(more_unknown == 0U && "a handover left a write without an outcome");
            return;
        }
        ++disturbed;
        std::printf("another election came between: %llu terms and %zu writes without an outcome\n",
            static_cast<unsigned long long>(terms), more_unknown);
        std::fflush(stdout);
    };

    (void)complete();
    load();
    go_on();
    for (unsigned int round = 0U; round < 3U; ++round) {
        const auto [from, term] = complete();
        const auto seen = unknown.load();
        const auto target = (from + 1U) % all.size();
        Step("transfer to server " + std::to_string(target));
        report("before the transfer");
        // A repeat is harmless, also after a lost connection.
        for (bool moved = false; !moved; pause()) {
            const auto client = connect().second;
            if (!client) continue;
            try {
                const auto reply = client->Command("ALTER REPLICATION GROUP TRANSFER LEADERSHIP TO '" + name(target) + "'");
                moved = reply.type == '%' && Field(reply, "leader_id").value == name(target) &&
                    Field(reply, "leader_endpoint").value == servers.Endpoint(target);
            } catch (const std::runtime_error&) {
                // Ask whoever leads now.
            }
        }
        go_on();
        check(term, seen);
        report("transfer");
    }
    for (unsigned int round = 0U; round < 2U; ++round) {
        const auto [leader, term] = complete();
        const auto seen = unknown.load();
        Step("stop the leader, server " + std::to_string(leader));
        report("before the stop");
        auto& server = servers.Server(leader);
        ports.at(leader) = 0U;
        server.Signal(SIGTERM);
        while (server.Alive()) pause();
        const auto output = server.Output();
        const int ended = server.exit_status();
        if (!WIFEXITED(ended) || WEXITSTATUS(ended) != 0 ||
                output.find("another member leads, so this one can stop") == std::string::npos)
            throw std::runtime_error("the leader did not hand over before it stopped:\n" + output);
        go_on();
        check(term, seen);
        report("planned stop");
        rest();
        start(leader, servers.Tls());
        ports.at(leader) = servers.Server(leader).port();
        load();
    }
    go_on();
    rest();
    const auto at = complete().first;
    const auto status = servers.Connect(at)->Command("SHOW REPLICATION GROUP");
    std::printf("%zu handovers without another election, %zu with one\n", clean, disturbed);
    if (clean == 0U) throw std::runtime_error("every handover met another election, so none was checked");
    const auto end = Number(Field(status, "commit_index"));
    for (const auto i : all) {
        while (Number(Field(servers.Connect(i)->Command("SHOW REPLICATION GROUP"), "applied_index")) < end) pause();
        for (std::size_t writer = 0U; writer < kWriters; ++writer)
            ExpectSameReply(servers.Connect(i)->Command("GET BLOCK " + place(writer) + " FROM t"),
                {'*', "1", {{':', std::to_string(made.at(writer)), {}}}});
    }
}

// A leader whose peers do not answer waits for its whole limit, unless a second signal
// comes. With the limit 0 it does not begin to hand over at all.
void TestStopsWithoutAHandover(const std::string& binary) {
    using Clock = std::chrono::steady_clock;
    constexpr std::string_view kBegins = "this leader hands over before it stops";
    const auto until = Clock::now() + std::chrono::seconds(120);
    const auto pause = [&] {
        assert(Clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    };
    const auto ends = [&](ServerProcess& server) {
        while (server.Alive()) pause();
        const int ended = server.exit_status();
        if (!WIFEXITED(ended) || WEXITSTATUS(ended) != 0)
            throw std::runtime_error("a server did not stop cleanly:\n" + server.Output());
        return server.Output();
    };
    {
        CreatedServers servers(binary);
        auto flags = servers.Options(0U, true, {});
        flags.insert(flags.end(), {"--replication-handover-ms", "0"});
        servers.Start(0U, flags);
        (void)servers.Await(0U, "writes_fenced", "f");
        servers.Server(0U).Signal(SIGTERM);
        assert(ends(servers.Server(0U)).find(kBegins) == std::string::npos);
    }
    CreatedServers servers(binary);
    const std::vector<std::size_t> all{0U, 1U, 2U};
    for (const auto i : all) {
        auto flags = servers.Options(i, i == 0U, i == 0U ? std::vector<std::size_t>{} : all);
        flags.insert(flags.end(), {"--replication-handover-ms", "60000"});
        servers.Start(i, flags);
        if (i == 0U) (void)servers.Await(0U, "writes_fenced", "f");
    }
    // Another election is possible on a busy machine, but the first server leads long
    // before the others have a vote.
    (void)servers.Await(0U, "failures_tolerated", "1");
    (void)servers.Await(0U, "role", "leader");
    auto& leader = servers.Server(0U);
    Step("freeze the followers and stop the leader twice");
    for (const std::size_t i : {std::size_t{1U}, std::size_t{2U}}) servers.Server(i).Signal(SIGSTOP);
    const auto began = Clock::now();
    leader.Signal(SIGTERM);
    while (leader.Output().find(kBegins) == std::string::npos) pause();
    assert(leader.Alive());
    leader.Signal(SIGTERM);
    const auto output = ends(leader);
    if (output.find("stops without a handover") == std::string::npos || Clock::now() - began >= std::chrono::seconds(50))
        throw std::runtime_error("the second signal did not end the handover:\n" + output);
}

// A server stops between its admission and its first copy, and another one with the
// same member ID and its own endpoint takes the place. The first one learns it when
// it comes back, although nobody connects to it any more.
void TestALostPlaceIsNoticed(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    CreatedServers servers(binary);
    servers.Start(0U, servers.Options(0U, true, {}));
    (void)servers.Await(0U, "writes_fenced", "f");
    servers.Start(2U, servers.Options(2U, false, {0U}), "CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_BEFORE_SEAL_ONCE");
    Step("wait for the crash of server 2 after its admission");
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (servers.Server(2U).Alive()) {
        assert(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    const auto lost = InspectReplicationDirectory(servers.Path(2U));
    assert(lost.unfinished && lost.membership->joined && lost.membership->admitted_by == servers.Endpoint(0U));

    auto successor = servers.Options(3U, false, {0U});
    successor.insert(successor.end(), {"--replication-join-as", "learner"});
    std::ranges::replace(successor, std::string("d"), std::string("c"));
    servers.Start(3U, successor);
    const auto taken = servers.Await(3U, "role", "learner");
    assert(Field(taken, "member_id").value == "c");
    // Without a peer list it still knows who admitted it.
    servers.Start(2U, servers.Options(2U, false, {}));
    const auto removed = servers.Await(2U, "role", "removed");
    assert(Field(removed, "identity").value == StoreIdHex(lost.membership->identity));
    const auto learners = Field(servers.Await(0U, "role", "leader"), "learners");
    assert(learners.items.size() == 1U && Field(learners.items.front(), "identity") == Field(taken, "identity"));
}

// Writers that go on while servers come and go. Each has blocks of its own, writes
// rising numbers to them, and remembers what the group acknowledged.
class ConstantWrites {
  public:
    static constexpr std::size_t kWriters = 3U;
    static constexpr std::size_t kBlocks = 32U;

    ConstantWrites(CreatedServers& servers, std::vector<std::size_t> members)
        : servers_(servers), members_(std::move(members)) {
        for (std::size_t writer = 0U; writer < kWriters; ++writer) threads_.emplace_back([this, writer] { Run(writer); });
    }
    ~ConstantWrites() { Stop(); }
    ConstantWrites(const ConstantWrites&) = delete;
    ConstantWrites& operator=(const ConstantWrites&) = delete;

    // Starts or stops servers while no writer is inside a call, because a process
    // that forks copies the locks of its other threads. The writers then use `members`.
    template <class Call>
    void Change(std::vector<std::size_t> members, const Call& call) {
        {
            std::unique_lock lock(mutex_);
            resting_ = true;
            changed_.wait(lock, [this] { return busy_ == 0U; });
        }
        call();
        const std::lock_guard lock(mutex_);
        members_ = std::move(members);
        resting_ = false;
        changed_.notify_all();
    }
    // Until the group has acknowledged so many more writes.
    void Await(std::uint64_t more) {
        std::unique_lock lock(mutex_);
        const auto target = acknowledged_ + more;
        const bool reached = changed_.wait_for(lock, std::chrono::seconds(120), [&] { return acknowledged_ >= target; });
        assert(reached && "the group takes no writes");
    }
    void Stop() {
        {
            const std::lock_guard lock(mutex_);
            stopped_ = true;
            changed_.notify_all();
        }
        for (auto& thread : threads_) thread.join();
        threads_.clear();
    }
    // Every block has what was acknowledged last, or a later write whose outcome its
    // writer does not know. Call it after Stop.
    void Check(chunkdb::slot_socket_test::Client& client) const {
        using namespace chunkdb::slot_socket_test;
        for (std::size_t writer = 0U; writer < kWriters; ++writer) {
            for (std::size_t block = 0U; block < kBlocks; ++block) {
                const auto& numbers = numbers_[writer][block];
                if (numbers.acknowledged == 0U) continue;
                const auto row = client.Command("GET BLOCK " + Position(writer, block) + " FROM t");
                assert(row.type == '*' && row.items.size() == 1U);
                const auto value = Number(row.items.front());
                assert(value >= numbers.acknowledged && value <= numbers.sent);
            }
        }
    }

  private:
    struct Numbers {
        std::uint64_t sent = 0U;
        std::uint64_t acknowledged = 0U;
    };

    static std::string Position(std::size_t writer, std::size_t block) {
        return std::to_string(4U * (writer * kBlocks + block)) + " 0";
    }
    void Run(std::size_t writer) {
        using namespace chunkdb::slot_socket_test;
        std::unique_ptr<Client> client;
        std::size_t next = writer;
        for (std::uint64_t n = 1U;; ++n) {
            std::size_t server = 0U;
            {
                std::unique_lock lock(mutex_);
                changed_.wait(lock, [this] { return stopped_ || !resting_; });
                if (stopped_) return;
                ++busy_;
                server = members_[next % members_.size()];
            }
            // Only this thread uses its numbers until Stop.
            auto& numbers = numbers_[writer][n % kBlocks];
            bool done = false;
            try {
                if (!client) {
                    client = std::make_unique<Client>(servers_.Server(server).port(), true);
                    client->Login();
                }
                numbers.sent = n;
                const auto line = "SET BLOCK " + Position(writer, n % kBlocks) + " IN t n = " + std::to_string(n);
                done = client->Command(line).type == ':';
            } catch (const std::runtime_error&) {
                // The server is gone. The outcome of the write is unknown.
                done = false;
            }
            if (done) {
                numbers.acknowledged = n;
            } else {
                // Not the leader, or not in this term.
                client.reset();
                ++next;
            }
            {
                const std::lock_guard lock(mutex_);
                --busy_;
                if (done) ++acknowledged_;
                changed_.notify_all();
            }
            if (!done) std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }

    CreatedServers& servers_;
    std::mutex mutex_{};
    std::condition_variable changed_{};
    std::vector<std::size_t> members_;
    bool resting_ = false;
    bool stopped_ = false;
    std::size_t busy_ = 0U;
    std::uint64_t acknowledged_ = 0U;
    std::array<std::array<Numbers, kBlocks>, kWriters> numbers_{};
    std::vector<std::thread> threads_{};
};

// Three servers with one list become voters by themselves. Under a constant load a
// follower loses its disk and is replaced under its member ID. Then the leader is
// lost, and a server with another member ID takes its vote. Nothing acknowledged is
// missing, and the old leader learns that it is out.
void TestVotesOverTheNetwork(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    using Members = std::vector<std::size_t>;
    CreatedServers servers(binary);
    {
        const auto tables = std::make_shared<TableCatalog>(MemberConfig(servers.Path(0U)));
        CommandEngine engine(EngineConfig{.require_auth = false}, tables);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        assert(engine.Execute(session, "CREATE TABLE t (n u32) CHUNK 4 x 4\r\n") == "+OK\r\n");
        (void)test::MakeUsers(servers.Path(0U), "admin", "secret");
    }
    const Members all{0U, 1U, 2U};
    const auto options = [&](std::size_t i, bool create) {
        auto flags = servers.Options(i, create, all);
        // Writes that wait for a quorum must not keep the statements of this test out.
        flags.insert(flags.end(), {"--workers", "6"});
        return flags;
    };
    const auto name = [&](std::size_t i) { return servers.Path(i).filename().string(); };
    const auto login = [&](std::size_t i) {
        auto client = std::make_unique<Client>(servers.Server(i).port(), true);
        try {
            client->Login();
        } catch (const std::logic_error&) {
            // The users come with the first copy. Before it the server has only the
            // administrator of its flags, for whom no key was prepared.
            throw std::runtime_error("server " + std::to_string(i) + " has no copy yet");
        }
        return client;
    };
    // Repeats `look` on the leader among `members` until it is content, and returns the
    // server.
    const auto until = [&](const Members& members, const std::string& what, const auto& look) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(120);
        std::string seen;
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto i : members) {
                try {
                    const auto client = login(i);
                    const auto status = client->Command("SHOW REPLICATION GROUP");
                    seen = DescribeReply(status);
                    if (Field(status, "role").value != "leader" || Boolean(Field(status, "writes_fenced"))) continue;
                    if (look(*client, status)) return i;
                } catch (const std::runtime_error& error) {
                    seen = error.what();
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        throw std::runtime_error(what + ": " + seen);
    };
    const auto identity = [&](const Reply& status, const std::string& member) {
        for (const auto* const list : {"voters", "learners"})
            for (const auto& entry : Field(status, list).items)
                if (Field(entry, "member_id").value == member) return Field(entry, "identity").value;
        return std::string{};
    };
    // Three voters, and one of them can fail.
    const auto complete = [&](const Members& voters) {
        return [&, voters](Client&, const Reply& status) {
            const auto& items = Field(status, "voters").items;
            return items.size() == voters.size() && Field(status, "incoming_voters").items.empty() &&
                Number(Field(status, "failures_tolerated")) == 1U && std::ranges::all_of(voters, [&](std::size_t i) {
                    return std::ranges::any_of(items,
                        [&](const Reply& entry) { return Field(entry, "member_id").value == name(i); });
                });
        };
    };

    for (const auto i : all) servers.Start(i, options(i, i == 0U));
    // On a busy machine any of them can lead, here and at each later step.
    (void)until(all, "no three voters", complete(all));
    ConstantWrites load(servers, all);
    load.Await(50U);

    std::size_t lost = 0U;
    std::string lost_identity;
    (void)until(all, "no follower", [&](Client&, const Reply& status) {
        lost = Field(status, "member_id").value == name(1U) ? 2U : 1U;
        lost_identity = identity(status, name(lost));
        return !lost_identity.empty();
    });
    Members rest;
    for (const auto i : all)
        if (i != lost) rest.push_back(i);
    load.Change(rest, [&] {
        servers.Server(lost).Kill();
        std::filesystem::remove_all(servers.Path(lost));
    });
    load.Await(50U);
    load.Change(rest, [&] { servers.Start(lost, options(lost, false)); });
    assert(Field(servers.Await(lost, "reason", "name_in_use"), "state").value == "joining");
    // A repeat after an unknown outcome is refused, so look at the members first.
    (void)until(rest, "the lost member was not replaced", [&](Client& client, const Reply& status) {
        const auto taken = [&](std::string_view list) {
            return std::ranges::any_of(Field(status, list).items, [&](const Reply& entry) {
                return Field(entry, "member_id").value == name(lost) && Field(entry, "identity").value != lost_identity;
            });
        };
        if (taken("learners") || taken("voters")) return true;
        (void)client.Command("ALTER REPLICATION GROUP REPLACE MEMBER '" + name(lost) + "'");
        return false;
    });
    (void)until(all, "the replacement has no vote", [&](Client& client, const Reply& status) {
        return complete(all)(client, status) && identity(status, name(lost)) != lost_identity;
    });
    load.Await(50U);

    // A spare server copies the data before the leader is lost.
    auto spare = options(3U, false);
    spare.insert(spare.end(), {"--replication-join-as", "learner"});
    load.Change(all, [&] { servers.Start(3U, spare); });
    (void)servers.Await(3U, "role", "learner");
    const auto old = until(all, "no leader", [](Client&, const Reply&) { return true; });
    rest.clear();
    for (const auto i : all)
        if (i != old) rest.push_back(i);
    load.Change(rest, [&] { servers.Server(old).Kill(); });
    // Of the two others one lost its disk before, so its vote and its copy count now.
    load.Await(50U);
    auto next = rest;
    next.push_back(3U);
    (void)until(next, "the lost leader was not replaced", [&](Client& client, const Reply& status) {
        if (complete(next)(client, status)) return true;
        (void)client.Command("ALTER REPLICATION GROUP REPLACE MEMBER '" + name(old) + "' WITH 'd' AT CONFIGURATION " +
            std::to_string(Number(Field(status, "configuration_index"))));
        return false;
    });
    load.Change(next, [] {});
    load.Await(50U);
    load.Stop();

    std::uint64_t end = 0U;
    (void)until(next, "no leader", [&](Client&, const Reply& status) {
        end = Number(Field(status, "commit_index"));
        return true;
    });
    for (const auto i : next) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (Number(Field(login(i)->Command("SHOW REPLICATION GROUP"), "applied_index")) < end) {
            assert(std::chrono::steady_clock::now() < deadline);
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        load.Check(*login(i));
    }
    servers.Start(old, servers.Tls());
    (void)servers.Await(old, "role", "removed");
}

void TestTwoPopulatedServersRefuse(const std::string& binary) {
    using namespace chunkdb;
    CreatedServers servers(binary);
    for (const std::size_t i : {std::size_t{0U}, std::size_t{1U}})
        (void)TableCatalog(MemberConfig(servers.Path(i))).Create("t", GeometryConfig{}, {});
    for (const std::size_t i : {std::size_t{0U}, std::size_t{1U}})
        servers.Start(i, servers.Options(i, true, {0U, 1U}));
    for (const std::size_t i : {std::size_t{0U}, std::size_t{1U}})
        (void)servers.Await(i, "reason", "several_with_tables");
    for (const std::size_t i : {std::size_t{0U}, std::size_t{1U}}) {
        servers.Stop(i);
        TableCatalog standalone(MemberConfig(servers.Path(i)));
        assert(!standalone.replication_group() && standalone.access_mode() == AccessMode::kReadWrite);
    }
}

// A member has started once it has caught up with a leader. One that waits, that has
// no place yet or that finds no leader has not, although each answers its port.
void TestMemberPhases(const std::string& binary, const std::string& check) {
    CreatedServers servers(binary);
    const auto await = [&](std::size_t i, const std::string& phase, bool started) {
        AwaitPhase(check, servers.Server(i), servers.Path(i), phase, started);
    };
    servers.Start(1U, servers.Options(1U, false, {0U, 1U}));
    await(1U, "waiting", false);
    servers.Start(0U, servers.Options(0U, true, {}));
    await(0U, "caught_up", true);
    await(1U, "caught_up", true);

    // The name of a voter is taken, so this one goes on asking.
    auto twin = servers.Options(2U, false, {0U});
    std::ranges::replace(twin, std::string("c"), std::string("a"));
    servers.Start(2U, twin);
    await(2U, "joining", false);
    servers.Stop(2U);

    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (servers.Connect(0U)->Command("ALTER REPLICATION GROUP ADD MEMBER 'b'").value != "OK") {
        assert(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    // The survivor of a lost majority serves reads, and nobody can tell how old they are.
    servers.Stop(0U);
    servers.Stop(1U);
    servers.Start(1U, servers.Tls());
    (void)servers.Await(1U, "role", "candidate");
    await(1U, "serving", false);
    servers.Start(0U, servers.Tls());
    await(0U, "caught_up", true);
    await(1U, "caught_up", true);
}

// Nobody asks for a reload here. The files come as Kubernetes mounts a secret: each
// version in a directory of its own, behind a link that is swapped.
void TestRenewedCertificateIsTaken(const std::string& binary) {
    if (std::system("openssl version > /dev/null 2>&1") != 0) {
        std::puts("openssl command not found; the renewal of a certificate not tested");
        return;
    }
    chunkdb::test::ScopedTempDir dir("chunkdb-process-tls-renewal");
    const auto make = [&](const std::string& name) {
        std::filesystem::create_directory(dir.path() / name);
        const auto base = (dir.path() / name / "tls").string();
        assert(std::system(("openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 "
                            "-subj /CN=" + name + " -keyout " + base + ".key -out " + base + ".crt > /dev/null 2>&1")
                               .c_str()) == 0);
    };
    const auto swap = [&](const std::string& name) {
        std::filesystem::create_directory_symlink(name, dir.path() / "..data_tmp");
        std::filesystem::rename(dir.path() / "..data_tmp", dir.path() / "..data");
    };
    for (const auto* name : {"first", "second", "mixed"}) make(name);
    std::filesystem::copy_file(dir.path() / "first" / "tls.key", dir.path() / "mixed" / "tls.key",
        std::filesystem::copy_options::overwrite_existing);
    swap("first");
    for (const auto* file : {"tls.crt", "tls.key"})
        std::filesystem::create_symlink(std::filesystem::path("..data") / file, dir.path() / file);
    const auto log = dir.path() / "server.log";
    ServerProcess server(binary, dir.path() / "data", {"--auth", "none", "--listen-uri", "chunks://127.0.0.1:0/",
        "--tls-cert", (dir.path() / "tls.crt").string(), "--tls-key", (dir.path() / "tls.key").string()}, log);
    const auto served = [&] {
        return Output("openssl s_client -connect 127.0.0.1:" + std::to_string(server.port()) +
                      " < /dev/null 2> /dev/null | openssl x509 -noout -subject 2> /dev/null");
    };
    assert(served().find("first") != std::string::npos);
    swap("second");
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (served().find("second") == std::string::npos) {
        assert(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    swap("mixed");
    const auto failed = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (ReadFile(log).find("TLS reload failed") == std::string::npos) {
        assert(std::chrono::steady_clock::now() < failed);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    assert(served().find("second") != std::string::npos);
    const int status = server.Terminate();
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

// The learner D has nothing of what the group wrote, and the log no longer has it
// either. The connection of its copy breaks in the middle, and the copy goes on.
void TestDirectoryTransfer(const std::string& binary) {
    using namespace chunkdb;
    using namespace slot_socket_test;
    GroupServers group(binary, {"CREATE TABLE noise (n u8 DEFAULT 0, label text(1000)) CHUNK 16 x 16"}, 4U, 1U);
    // Inside the second piece of the tables.
    constexpr std::size_t kCut = 1310720U;
    for (std::size_t i = 0U; i < 3U; ++i) group.Start(i, {}, kCut);
    // Hexadecimal noise stays large even if it is compressed.
    constexpr std::size_t kWriters = 8U;
    constexpr std::size_t kBlocks = 384U;
    std::vector<std::thread> writers;
    std::atomic<unsigned int> failed{0U};
    for (std::size_t w = 0U; w < kWriters; ++w)
        writers.emplace_back([&, w] {
            try {
                std::mt19937_64 random(w);
                constexpr std::string_view digits = "0123456789abcdef";
                auto client = group.Connect(group.Leader());
                for (std::size_t n = 0U; n < kBlocks; ++n) {
                    std::string label;
                    for (std::size_t i = 0U; i < 1000U; ++i)
                        label.push_back(digits[static_cast<std::size_t>(random() & 15U)]);
                    const auto line = "SET BLOCK " + std::to_string(16U * w + n % 16U) + " " + std::to_string(n / 16U) +
                        " IN noise label = '" + label + "'";
                    while (client->Command(line).type != ':') client = group.Connect(group.Leader());
                }
            } catch (const std::exception&) {
                ++failed;
            }
        });
    for (auto& writer : writers) writer.join();
    assert(failed.load() == 0U);
    // A barrier makes the tables durable, and then every log can drop entries.
    for (std::size_t i = 0U; i < 3U; ++i) assert(group.Connect(i)->Command("FLUSH WAL").value == "OK");
    const auto index = [&](std::size_t i, std::string_view field) {
        return Number(Field(group.Connect(i)->Command("SHOW REPLICATION GROUP"), field));
    };
    const auto cut = index(group.Leader(), "commit_index");
    const auto learner_log = group.Path(3U).parent_path() / "learner.log";
    group.Start(3U, learner_log);
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (index(3U, "applied_index") < cut)
        if (std::chrono::steady_clock::now() >= until) throw std::runtime_error("the learner did not catch up");
    const auto last = "GET BLOCK " + std::to_string(16U * kWriters - 1U) + " 15 FROM noise";
    assert(group.Connect(3U)->Command(last) == group.Connect(group.Leader())->Command(last));
    assert(Field(group.Connect(3U)->Command("SHOW REPLICATION GROUP"), "role").value == "learner");
    // It has what the voters have, so it can become one.
    const auto voters = [&] {
        const auto status = group.Connect(group.Leader())->Command("SHOW REPLICATION GROUP");
        return Field(status, "voters").items.size() == 4U && Field(status, "incoming_voters").items.empty();
    };
    while (!voters()) {
        if (std::chrono::steady_clock::now() >= until) throw std::runtime_error("the learner got no vote");
        // The leader can still wait for the last receipt from D, or lose its term.
        (void)group.Connect(group.Leader())->Command("ALTER REPLICATION GROUP ADD MEMBER 'd'");
    }
    // An orderly end writes out the log of D.
    const int status = group.Server(3U).Terminate();
    assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    assert(ReadFile(learner_log).find("replication source connection lost; resuming") != std::string::npos);
    const auto directory = group.Path(3U);
    const auto log = ReplicationDirectoryLog::Read(directory, ReadDataDirManifest(directory).value(), std::nullopt).value();
    assert(log.snapshot().entry.position.index > 1U);
    std::ostringstream output;
    assert(VerifyDataDirectory(directory, output).errors == 0U);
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

#ifdef CHUNKDB_WITH_OPENSSL
// Repeats a step until it succeeds. A busy machine can change the leader at any
// time, and a server ends its connections when it starts to serve.
template <class Step>
void Eventually(const std::string& what, Step&& step) {
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(90);
    std::string seen = "not yet";
    while (std::chrono::steady_clock::now() < until) {
        try {
            if (step()) return;
        } catch (const std::runtime_error& error) {
            seen = error.what();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    throw std::runtime_error(what + ": " + seen);
}

// One replication group after another on the same endpoints. All users come from
// the first directory, which this process makes, so their logins are prepared.
class RestorableGroup {
  public:
    using Members = std::vector<std::size_t>;
    // What a client reads of a group, apart from its epochs. A row of a scan has
    // the version of a chunk, and its form also the commit time.
    struct Contents {
        // t, other, the users and one retained result, which no session of a load
        // changes.
        std::vector<Reply> settled{};
        // The tables of the load.
        std::vector<Reply> load{};
    };

    RestorableGroup(const std::string& binary, std::string restore) : servers(binary), restore_(std::move(restore)) {
        using namespace chunkdb;
        const auto tables = std::make_shared<TableCatalog>(MemberConfig(servers.Path(0U)));
        CommandEngine engine(EngineConfig{.require_auth = false}, tables);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        for (const std::string table : {"t", "other", "left", "right"})
            assert(engine.Execute(session, "CREATE TABLE " + table + " (n u32) CHUNK 4 x 4\r\n") == "+OK\r\n");
        (void)test::MakeUsers(servers.Path(0U), "admin", "secret");
    }

    CreatedServers servers;

    [[nodiscard]] std::filesystem::path Root() const { return servers.Path(0U).parent_path(); }
    [[nodiscard]] std::filesystem::path Backups() const { return Root() / "backups"; }
    [[nodiscard]] std::vector<std::string> Options(std::size_t i, bool create, const Members& peers) const {
        auto options = servers.Options(i, create, peers);
        options.insert(options.end(), {"--backup-dir", Backups().string(), "--request-id-window-ms", "3600000",
            "--workers", "6"});
        return options;
    }
    [[nodiscard]] std::unique_ptr<Client> Login(std::size_t i, std::string_view user = "admin",
        std::string_view password = "secret") {
        auto client = std::make_unique<Client>(servers.Server(i).port(), true);
        try {
            client->Login(user, password);
        } catch (const std::logic_error&) {
            // The users come with the first copy. Before it the server has only the
            // administrator of its flags, for whom no key was prepared.
            throw std::runtime_error("server " + std::to_string(i) + " has no copy yet");
        }
        return client;
    }
    [[nodiscard]] Reply Show(std::size_t i) { return Login(i)->Command("SHOW REPLICATION GROUP"); }
    // One look at each member. Throws if one does not answer.
    [[nodiscard]] std::optional<std::size_t> FindLeader(const Members& members) {
        for (const auto i : members) {
            const auto status = Show(i);
            if (Field(status, "role").value == "leader" && Field(status, "writes_fenced").value == "f") return i;
        }
        return std::nullopt;
    }
    [[nodiscard]] std::size_t Leader(const Members& members) {
        std::size_t leader = 0U;
        Eventually("no leader", [&] {
            const auto found = FindLeader(members);
            leader = found.value_or(0U);
            return found.has_value();
        });
        return leader;
    }
    // The first server makes a group of its directory. The others are empty, join it
    // and get their votes by themselves. All start at once, as after the loss of a
    // group. Any of them can lead at the end, and one of them can fail.
    void Form(const Members& members) {
        assert(members.size() == 3U);
        for (const auto i : members) servers.Start(i, Options(i, i == members.front(), members));
        Eventually("no three voters", [&] {
            const auto leader = FindLeader(members);
            if (!leader) return false;
            const auto status = Show(*leader);
            // Only a leader reports the failures.
            return Field(status, "voters").items.size() == members.size() &&
                Field(status, "incoming_voters").items.empty() && Number(Field(status, "failures_tolerated")) == 1U;
        });
    }
    // Every acknowledged write is at or below this entry.
    [[nodiscard]] std::uint64_t Committed(const Members& members) {
        return Number(Field(Show(Leader(members)), "commit_index"));
    }
    void AwaitApplied(std::size_t i, std::uint64_t index) {
        Eventually("a member is behind", [&] { return Number(Field(Show(i), "applied_index")) >= index; });
    }
    // Sends a transaction over both tables until the leader answers it, which the
    // ID makes safe.
    Reply Commit(const Members& members, const std::string& id, unsigned int value) {
        Reply result;
        Eventually("no commit of " + id, [&] {
            const auto client = Login(Leader(members));
            client->Send("BEGIN ID $1\r\n$" + std::to_string(id.size()) + "\r\n" + id + "\r\n");
            ExpectType(client->Read(), '+');
            for (const std::string table : {"t", "other"})
                ExpectType(client->Command("SET BLOCK 1000 0 IN " + table + " n = " + std::to_string(value)), '_');
            result = client->Command("COMMIT");
            return result.type == '%';
        });
        return result;
    }
    void Run(const Members& members, const std::string& line) {
        Eventually(line, [&] { return Login(Leader(members))->Command(line).value == "OK"; });
    }
    [[nodiscard]] Reply Lookup(std::size_t i, const std::string& id) {
        const auto client = Login(i);
        client->Send("SHOW COMMIT $1\r\n$" + std::to_string(id.size()) + "\r\n" + id + "\r\n");
        return client->Read();
    }
    [[nodiscard]] Contents Read(std::size_t i) {
        const auto client = Login(i);
        const auto scan = [&](const std::string& table) {
            const auto page = client->Command("SCAN CHUNKS FROM " + table + " WITH DATA");
            assert(!Boolean(Field(page, "more")));
            return Field(page, "chunks");
        };
        Contents contents;
        for (const std::string table : {"t", "other"}) contents.settled.push_back(scan(table));
        contents.settled.push_back(client->Command("SHOW USERS"));
        contents.settled.push_back(Field(Lookup(i, "kept"), "versions"));
        for (const std::string table : {"left", "right"}) contents.load.push_back(scan(table));
        return contents;
    }
    // A copy takes longer than other replies, above all under a sanitizer.
    [[nodiscard]] Reply BackUp(std::size_t i, const std::string& name) {
        const auto client = Login(i);
        client->Line("BACKUP TO '" + name + "'");
        auto reply = client->Read(kCopyTime);
        ExpectType(reply, '%');
        return reply;
    }
    [[nodiscard]] std::filesystem::path Stream(std::size_t i, const std::string& name) {
        const auto client = Login(i);
        const auto path = Root() / name;
        client->Line("BACKUP STREAM");
        ExpectSameReply(client->Read(kCopyTime), {'+', "BACKUP STREAM", {}});
        std::ofstream out(path, std::ios::binary);
        for (;;) {
            const auto frame = client->Read(kCopyTime);
            ExpectType(frame, '$');
            if (frame.value.empty()) break;
            out.write(frame.value.data(), static_cast<std::streamsize>(frame.value.size()));
        }
        out.close();
        assert(out);
        return path;
    }
    // Returns what chunkdb_restore prints.
    std::string Restore(const std::filesystem::path& backup, const std::filesystem::path& target) const {
        return RunToExit(restore_, Root() / "restore.log", {backup.string(), target.string()}, 0);
    }

  private:
    static constexpr std::chrono::seconds kCopyTime{120};
    const std::string restore_;
};

// Sessions that change both tables in each transaction. Every session has its own
// blocks and counts up, one transaction after the other.
class CrossTableLoad {
  public:
    static constexpr std::size_t kSessions = 3U;
    static constexpr std::uint64_t kBlocks = 512U;
    // Every transaction that a session knows to be committed, in order.
    using History = std::array<std::vector<std::uint64_t>, kSessions>;

    CrossTableLoad(RestorableGroup& group, const RestorableGroup::Members& members) {
        for (std::size_t i = 0U; i < kSessions; ++i)
            sessions_.at(i) = std::jthread([this, &group, members, i](std::stop_token stop) { Run(stop, group, members, i); });
    }
    [[nodiscard]] static std::string Block(std::size_t session, std::uint64_t count) {
        return std::to_string(4U * session) + " " + std::to_string(count % kBlocks);
    }
    [[nodiscard]] History Acknowledged() const {
        const std::lock_guard lock(mutex_);
        return acknowledged_;
    }
    // Waits until every session has committed `more` further transactions.
    void Await(std::size_t more) const {
        const auto start = Acknowledged();
        Eventually("the load stands still", [&] {
            const auto now = Acknowledged();
            for (std::size_t i = 0U; i < kSessions; ++i)
                if (now.at(i).size() < start.at(i).size() + more) return false;
            return true;
        });
    }
    [[nodiscard]] History End() {
        for (auto& session : sessions_) session.request_stop();
        for (auto& session : sessions_) session.join();
        return Acknowledged();
    }

  private:
    void Run(const std::stop_token& stop, RestorableGroup& group, const RestorableGroup::Members& members, std::size_t i) {
        std::unique_ptr<Client> client;
        std::uint64_t n = 0U;
        while (!stop.stop_requested()) {
            try {
                if (!client) {
                    if (const auto leader = group.FindLeader(members)) client = group.Login(*leader);
                }
                if (client) {
                    // One with an unknown outcome is not repeated: the next one has
                    // another value.
                    ++n;
                    bool done = client->Command("BEGIN").value == "OK";
                    for (const std::string table : {"left", "right"})
                        done = done && client->Command("SET BLOCK " + Block(i, n) + " IN " + table + " n = " +
                            std::to_string(n)).type == '_';
                    done = done && client->Command("COMMIT").type == '%';
                    if (done) {
                        const std::lock_guard lock(mutex_);
                        acknowledged_.at(i).push_back(n);
                        continue;
                    }
                }
            } catch (const std::runtime_error&) {
                // The servers can be gone for good. The next look says so again.
            }
            client.reset();
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }

    mutable std::mutex mutex_;
    History acknowledged_{};
    // Declared last, so that they end first.
    std::array<std::jthread, kSessions> sessions_{};
};

// Checks what a backup has of the load. `before` was acknowledged before the backup
// and `written` until the group was gone. `value` reads one block, 0 if absent.
void ExpectTransactions(const std::function<std::uint64_t(const std::string& block, const std::string& table)>& value,
    const CrossTableLoad::History& before, const CrossTableLoad::History& written) {
    for (std::size_t i = 0U; i < CrossTableLoad::kSessions; ++i) {
        std::vector<std::uint64_t> found;
        std::uint64_t last = 0U;
        for (std::uint64_t n = 0U; n < CrossTableLoad::kBlocks; ++n) {
            const auto block = CrossTableLoad::Block(i, n);
            const auto count = value(block, "left");
            // Each transaction is in both tables or in neither.
            assert(value(block, "right") == count);
            assert(count == 0U || count % CrossTableLoad::kBlocks == n);
            found.push_back(count);
            last = std::max(last, count);
        }
        // Everything from before the backup is there, and nothing is missing below
        // the last one that is there. A later one can have the block by now.
        assert(!before.at(i).empty());
        const auto through = std::max(last, before.at(i).back());
        for (const auto n : written.at(i)) {
            if (n > through) break;
            assert(found.at(n % CrossTableLoad::kBlocks) >= n);
        }
        // The sessions went on after the backup.
        assert(last < written.at(i).back());
    }
}

// The same for a restored directory, which opens as a standalone one.
void ExpectTransactions(const std::filesystem::path& root, const CrossTableLoad::History& before,
    const CrossTableLoad::History& written) {
    using namespace chunkdb;
    const auto tables = std::make_shared<TableCatalog>(MemberConfig(root));
    assert(!tables->replication_group());
    CommandEngine engine(EngineConfig{.require_auth = false}, tables);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
    ExpectTransactions([&](const std::string& block, const std::string& table) -> std::uint64_t {
        constexpr std::string_view kRow = "*1\r\n:";
        const auto row = engine.Execute(session, "GET BLOCK " + block + " FROM " + table + "\r\n");
        if (row == "_\r\n") return 0U;
        assert(row.starts_with(kRow));
        return std::stoull(row.substr(kRow.size()));
    }, before, written);
}

// The line of chunkdb_restore for a backup with this reply.
std::string OriginLine(const Reply& backup) {
    const auto& cut = Field(backup, "replication");
    return "replication origin: copied from group=" + Field(cut, "group_id").value + " term=" + Field(cut, "term").value +
        " index=" + Field(cut, "index").value + "\n";
}

std::pair<std::string, std::uint64_t> CutOf(const Reply& backup, std::string_view table) {
    for (const auto& cut : Field(backup, "cuts").items)
        if (Field(cut, "table").value == table) return Start(cut);
    throw std::runtime_error("the backup has no cut of " + std::string(table));
}

// Backups under load on a leader and on a follower. All servers die in the middle of
// the load, their directories are gone, and the last backup makes a new group.
void TestAllMembersAreLost(const std::string& binary, const std::string& restore) {
    using namespace chunkdb;
    const RestorableGroup::Members all{0U, 1U, 2U};
    RestorableGroup group(binary, restore);
    group.Form(all);
    const auto old = Field(group.Show(0U), "group_id").value;
    const auto verifier = scram::FormatVerifier(
        test::PrepareLoginVerifier("of-the-app", crypto::RandomBytes(16U), scram::kMinIterations));
    group.Run(all, "CREATE USER IF NOT EXISTS app VERIFIER '" + verifier + "'");
    group.Run(all, "GRANT READ ON t TO app");
    for (const std::string table : {"t", "other"}) {
        Eventually("no rows in " + table, [&] {
            return group.Login(group.Leader(all))->Command("SET BLOCKS 0 0 TO 15 15 IN " + table +
                " n = pos_x + pos_y WHERE NOT EXISTS OR n >= 0").type == '%';
        });
    }

    CrossTableLoad::History before_copies{};
    CrossTableLoad::History before_last{};
    CrossTableLoad::History written{};
    std::filesystem::path stream;
    std::vector<Reply> expected;
    Reply kept;
    Reply last;
    {
        CrossTableLoad load(group, all);
        load.Await(5U);
        const auto leader = group.Leader(all);
        const std::size_t follower = leader == 0U ? 1U : 0U;
        before_copies = load.Acknowledged();
        const auto index = group.Committed(all);
        for (const auto i : {leader, follower}) group.AwaitApplied(i, index);
        stream = group.Stream(follower, "follower.ckst");
        const auto directory = group.BackUp(leader, "leader");
        assert(Field(Field(directory, "replication"), "group_id").value == old);
        load.Await(5U);

        kept = group.Commit(all, "kept", 1U);
        // Any member can make the last backup once it has everything so far.
        before_last = load.Acknowledged();
        group.AwaitApplied(1U, group.Committed(all));
        expected = group.Read(1U).settled;
        last = group.BackUp(1U, "last");
        (void)group.Commit(all, "late", 2U);
        load.Await(5U);
        // All servers die while the sessions write.
        for (const auto i : all) group.servers.Server(i).Kill();
        written = load.End();
    }
    for (const auto i : all) {
        group.servers.Discard(i);
        std::filesystem::remove_all(group.servers.Path(i));
    }

    for (const auto& source : {group.Backups() / "leader", stream}) {
        const auto target = group.Root() / ("restored-" + source.filename().string());
        const auto printed = group.Restore(source, target);
        assert(printed.find("replication origin: copied from group=" + old) != std::string::npos);
        ExpectTransactions(target, before_copies, written);
    }
    const auto founder = group.servers.Path(0U);
    const auto printed = group.Restore(group.Backups() / "last", founder);
    assert(printed.find(OriginLine(last)) != std::string::npos);
    ExpectTransactions(founder, before_last, written);

    group.Form(all);
    const auto load = group.Read(0U).load;
    for (const auto i : all) {
        Eventually("a member differs from the backup", [&] {
            const auto contents = group.Read(i);
            return contents.settled == expected && contents.load == load;
        });
        assert(Field(group.Show(i), "group_id").value != old);
        // Also a member that joined over the network says where its data is from.
        const auto manifest = ReadDataDirManifest(group.servers.Path(i)).value();
        assert(StoreIdHex(DataDirReplicationOrigin(manifest).value().group) == old);
    }
    {
        // A member that joined has the transactions from the leader.
        const auto member = group.Login(2U);
        ExpectTransactions([&](const std::string& block, const std::string& table) -> std::uint64_t {
            const auto row = member->Command("GET BLOCK " + block + " FROM " + table);
            return row.type == '_' ? 0U : Number(row.items.at(0U));
        }, before_last, written);
    }
    // The retained result answers a repeat. The commit after the backup is lost
    // with its ID, so the same transaction runs as a new one.
    const auto repeated = group.Commit(all, "kept", 1U);
    assert(Field(repeated, "versions") == Field(kept, "versions"));
    ExpectType(group.Lookup(group.Leader(all), "late"), '_');
    const auto [epoch, cut] = CutOf(last, "t");
    const auto late = group.Commit(all, "late", 2U);
    assert(Number(Field(Field(late, "versions"), "t")) > cut);
    const Reply row{'*', "1", {{':', "2", {}}}};
    for (const auto i : all) {
        for (const std::string table : {"t", "other"}) {
            Eventually("a member does not follow", [&] {
                return group.Login(i)->Command("GET BLOCK 1000 0 FROM " + table) == row;
            });
        }
        // The user came along with its password and its only right.
        const auto app = group.Login(i, "app", "of-the-app");
        ExpectSameReply(app->Command("GET BLOCK 1000 0 FROM t"), row);
        // Without any right the table does not exist for it.
        Error(app->Command("GET BLOCK 1000 0 FROM other"), "NO_TABLE");

        // A watch of the lost group starts again, and learns where the table is from.
        const auto now = Start(group.Login(i)->Command("DESCRIBE t")).first;
        assert(now != epoch);
        const auto watch = group.Login(i);
        (void)Start(watch->Command(After("WATCH t", epoch, cut - 1U)));
        const auto resync = watch->Read();
        assert(resync.type == '>' && resync.items.size() == 5U && resync.items[0].value == "resync");
        assert(resync.items[1].value == now && resync.items[3].value == epoch && Number(resync.items[4]) == cut);
    }
}

// Two of three members are gone for good. The last one still makes a backup, which
// becomes a new group. The old member then comes back between the new ones.
void TestTheMajorityIsLost(const std::string& binary, const std::string& restore) {
    using namespace chunkdb;
    const RestorableGroup::Members all{0U, 1U, 2U};
    const RestorableGroup::Members lost{0U, 1U};
    const RestorableGroup::Members renewed{0U, 1U, 3U};
    RestorableGroup group(binary, restore);
    group.Form(all);
    (void)group.Commit(all, "first", 1U);
    const auto index = group.Committed(all);
    group.AwaitApplied(2U, index);
    for (const auto i : lost) {
        group.servers.Kill(i);
        std::filesystem::remove_all(group.servers.Path(i));
    }
    (void)group.servers.Await(2U, "writes_fenced", "t");
    Error(group.Login(2U)->Command("SET BLOCK 0 0 IN t n = 9"), "INVALID_ARGUMENT");
    const auto survivor = group.BackUp(2U, "survivor");
    const auto& position = Field(survivor, "replication");
    assert(Field(position, "member_id").value == "c" && Number(Field(position, "index")) >= index);
    group.servers.Kill(2U);
    const auto old = ReadDataDirManifest(group.servers.Path(2U)).value().replication_membership.value();
    const auto old_group = StoreIdHex(old.group);

    const auto printed = group.Restore(group.Backups() / "survivor", group.servers.Path(0U));
    assert(printed.find(OriginLine(survivor)) != std::string::npos);
    group.Form(renewed);
    const auto new_group = Field(group.Show(0U), "group_id").value;
    assert(new_group != old_group);
    (void)group.Commit(renewed, "second", 2U);

    // The endpoints and the peer secret are those of its lost peers. After several
    // elections it has dialled both of them again and again.
    group.servers.Start(2U, group.Options(2U, false, all));
    const auto term = Number(Field(group.Show(2U), "term"));
    Eventually("the old member starts no election", [&] { return Number(Field(group.Show(2U), "term")) >= term + 3U; });
    const auto alone = group.Show(2U);
    assert(Field(alone, "group_id").value == old_group && Field(alone, "role").value != "leader");
    assert(Field(alone, "writes_fenced").value == "t" && Field(alone, "voters").items.size() == 3U);
    ExpectSameReply(group.Login(2U)->Command("GET BLOCK 1000 0 FROM t"), {'*', "1", {{':', "1", {}}}});
    const auto leader = group.Leader(renewed);
    const auto members = group.Show(leader);
    assert(Field(members, "group_id").value == new_group && Field(members, "voters").items.size() == 3U);
    assert(Field(members, "learners").items.empty() && Field(members, "joining").items.empty());
    (void)group.Commit(renewed, "third", 3U);
    {
        // What the new leader answers to the greeting of the old member.
        const PeerSecret secret((group.Root() / "peer-secret").string());
        (void)test::PrepareLoginVerifier(kPeerSecret, secret.Accepted().front().salt, scram::kMinIterations);
        Client peer(group.servers.Server(leader).port(), true);
        ExpectType(peer.LoginReply(cql::kPeerLogin, kPeerSecret, scram::kTlsServerEndPoint,
            peer.ChannelBinding(scram::kTlsServerEndPoint)), '%');
        MemberRecord self;
        self.identity = old.identity;
        self.voter = true;
        self.admitted = std::max<std::uint64_t>(old.admitted, 1U);
        self.name = old.local_member;
        self.endpoint = old.endpoint;
        const auto hello = PeerHelloStatement(old, self);
        const auto& record = hello.parameter.value();
        peer.Send(hello.line + "\r\n$" + std::to_string(record.size()) + "\r\n" +
            std::string(record.begin(), record.end()) + "\r\n");
        Error(peer.Read(), "AUTH_FAILED reason=peer_mismatch");
    }

    // With an empty directory the old server takes no place in the new group while it
    // wants the old one. Without that flag it is a new member.
    group.servers.Kill(2U);
    std::filesystem::remove_all(group.servers.Path(2U));
    auto stranger = group.Options(2U, false, all);
    stranger.insert(stranger.end(), {"--replication-group", old_group});
    group.servers.Start(2U, stranger);
    (void)group.servers.Await(2U, "reason", "group_mismatch");
    group.servers.Stop(2U);
    group.servers.Start(2U, group.Options(2U, false, all));
    const Reply row{'*', "1", {{':', "3", {}}}};
    Eventually("the new member does not follow", [&] {
        return group.Login(2U)->Command("GET BLOCK 1000 0 FROM t") == row;
    });
    const auto joined = group.Show(2U);
    assert(Field(joined, "group_id").value == new_group && Field(joined, "identity").value != StoreIdHex(old.identity));
}

// Clients that go on while the servers of a group fail: two that write single blocks, one
// with transactions over two tables, one that reads a slot, and one that changes
// definitions. Each repeats a step until the group confirms it, so at the end the test
// knows exactly what the group has to have.
class GroupHistory {
  public:
    using Clock = std::chrono::steady_clock;
    static constexpr std::size_t kServers = 4U;
    static constexpr std::size_t kSingle = 2U;
    // Two that write single blocks, the transactions, the definitions and the consumer.
    static constexpr std::size_t kClients = kSingle + 3U;
    static constexpr std::size_t kTransactions = kSingle;
    static constexpr std::size_t kDefinitions = kSingle + 1U;
    static constexpr std::size_t kConsumer = kSingle + 2U;

    // The whole test has to be over by `until`.
    explicit GroupHistory(Clock::time_point until) : until_(until) {}
    ~GroupHistory() {
        {
            const std::lock_guard lock(mutex_);
            given_up_ = true;
            changed_.notify_all();
        }
        for (auto& thread : threads_) thread.join();
    }
    GroupHistory(const GroupHistory&) = delete;
    GroupHistory& operator=(const GroupHistory&) = delete;

    void Begin() {
        for (std::size_t client = 0U; client < kClients; ++client) threads_.emplace_back([this, client] { Run(client); });
    }
    // The port of a server that is up, or 0.
    void Up(std::size_t server, std::uint16_t port) { ports_.at(server) = port; }
    void Down(std::size_t server) { ports_.at(server) = 0U; }

    // A session on the leader among the servers that are up, or none for now.
    [[nodiscard]] std::unique_ptr<Client> Connect(std::size_t* leader = nullptr) const {
        for (std::size_t i = 0U; i < kServers; ++i) {
            const auto port = ports_.at(i).load();
            if (port == 0U) continue;
            try {
                auto client = std::make_unique<Client>(port, true);
                client->Login();
                if (Boolean(Field(client->Command("SHOW REPLICATION GROUP"), "writes_fenced"))) continue;
                if (leader != nullptr) *leader = i;
                return client;
            } catch (const std::runtime_error&) {
                // It stops or starts. The next look finds another one.
            } catch (const std::logic_error&) {
                // The users come with the first copy. Before it the server has only the
                // administrator of its flags, for whom no key was prepared.
            }
        }
        return nullptr;
    }

    // Starts servers while no client has a connection or is inside a call. A process that
    // forks copies the locks of its other threads, and its child keeps every connection
    // open.
    template <class Call>
    void Rest(const Call& call) {
        std::unique_lock lock(mutex_);
        resting_ = true;
        WaitFor(lock, "a client does not rest", [this] { return at_rest_ == kClients; });
        call();
        resting_ = false;
        changed_.notify_all();
    }
    // Until every client has made some more steps.
    void Await() {
        std::unique_lock lock(mutex_);
        auto target = steps_;
        for (std::size_t client = 0U; client < kClients; ++client) target.at(client) += client == kDefinitions ? 2U : 10U;
        WaitFor(lock, "the group does not go on", [&] {
            for (std::size_t client = 0U; client < kClients; ++client)
                if (steps_.at(client) < target.at(client)) return false;
            return true;
        });
    }
    // Each client confirms its last step. The consumer reads until it has everything.
    void End() {
        {
            std::unique_lock lock(mutex_);
            ending_ = true;
            changed_.notify_all();
            WaitFor(lock, "a client does not end", [this] { return ended_ == kClients; });
        }
        for (auto& thread : threads_) thread.join();
        threads_.clear();
    }

    [[nodiscard]] static std::string Block(std::size_t client) { return std::to_string(4U * client) + " 0"; }
    // Call these after End.
    [[nodiscard]] std::uint64_t Count(std::size_t client) const { return made_.at(client); }
    [[nodiscard]] const std::vector<std::string>& Migrations() const { return migrations_; }
    // Everything that was acknowledged came at least once, and in order without a gap from
    // the start of each watch on.
    void CheckConsumer() const {
        std::set<std::uint64_t> seen;
        for (const auto& [start, revisions] : watches_) {
            auto last = start;
            for (const auto revision : revisions) {
                assert(revision > last && "a watch went back");
                last = revision;
            }
            for (auto written = written_.upper_bound(start); written != written_.end() && *written <= last; ++written)
                assert(std::ranges::binary_search(revisions, *written) && "a watch left a change out");
            seen.insert(revisions.begin(), revisions.end());
        }
        assert(std::ranges::includes(seen, written_));
    }

  private:
    template <class Reached>
    void WaitFor(std::unique_lock<std::mutex>& lock, const std::string& what, const Reached& reached) {
        if (changed_.wait_until(lock, until_, reached)) return;
        auto text = what;
        for (std::size_t client = 0U; client < kClients; ++client)
            text += "\n  client " + std::to_string(client) + " made " + std::to_string(steps_.at(client)) +
                " steps, last trouble: " + trouble_.at(client);
        throw std::runtime_error(text);
    }

    void Run(std::size_t client) {
        std::unique_ptr<Client> connection;
        for (bool confirmed = true;;) {
            {
                std::unique_lock lock(mutex_);
                if (given_up_) return;
                if (resting_) {
                    connection.reset();
                    ++at_rest_;
                    changed_.notify_all();
                    changed_.wait(lock, [this] { return !resting_ || given_up_; });
                    --at_rest_;
                    continue;
                }
                bool over = ending_ && client != kConsumer && confirmed;
                if (client == kConsumer && ended_ == kClients - 1U && Complete()) {
                    lock.unlock();
                    over = LeaveSlot(connection);
                    if (!over) connection.reset();
                    lock.lock();
                    if (!over) continue;
                }
                if (over) {
                    ++ended_;
                    changed_.notify_all();
                    return;
                }
            }
            std::string trouble;
            try {
                if (!connection) connection = Open(client);
                confirmed = connection && Make(client, *connection, trouble);
            } catch (const std::runtime_error& error) {
                // The connection is gone, and with it the answer.
                confirmed = false;
                trouble = error.what();
            }
            if (confirmed) {
                const std::lock_guard lock(mutex_);
                // An event of the slot counts, and not a look for one.
                if (client != kConsumer) ++steps_.at(client);
                changed_.notify_all();
            } else {
                connection.reset();
                const std::lock_guard lock(mutex_);
                if (!trouble.empty()) trouble_.at(client) = trouble;
            }
            if (!confirmed) std::this_thread::sleep_for(std::chrono::milliseconds(20));
            else if (client == kDefinitions) std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
    }

    [[nodiscard]] std::unique_ptr<Client> Open(std::size_t client) {
        auto connection = Connect();
        if (!connection || client != kConsumer) return connection;
        const auto slots = connection->Command("SHOW SLOTS ON t");
        if (slots.type != '*') return nullptr;
        const auto position = Number(Field(slots.items.at(0U), "acked"));
        assert(position >= position_ && "the position of the slot went back");
        position_ = position;
        const auto watch = connection->Command("WATCH t SLOT 's'");
        if (watch.type != '%') return nullptr;
        watches_.emplace_back(Start(watch).second, std::vector<std::uint64_t>{});
        return connection;
    }
    // One step, which is the same one again until the group has confirmed it.
    bool Make(std::size_t client, Client& connection, std::string& trouble) {
        if (client == kConsumer) return Consume(connection, trouble);
        if (client == kDefinitions) return Define(connection, trouble);
        const auto next = made_.at(client) + 1U;
        const auto id = "c" + std::to_string(client) + "-" + std::to_string(next);
        std::uint64_t revision = 0U;
        if (client == kTransactions) {
            connection.Send(chunkdb::test::LineWithFrame("BEGIN ID $1", id));
            auto reply = connection.Read();
            for (const std::string table : {"t", "other"})
                if (reply.type != '-')
                    reply = connection.Command("SET BLOCK " + Block(client) + " IN " + table + " n = " + std::to_string(next));
            if (reply.type != '-') reply = connection.Command("COMMIT");
            if (reply.type != '%') {
                trouble = reply.value;
                return false;
            }
            revision = Number(Field(Field(reply, "versions"), "t"));
        } else {
            connection.Send(chunkdb::test::LineWithFrame("SET BLOCK " + Block(client) + " IN t n = n + 1 ID $1", id));
            const auto reply = connection.Read();
            if (reply.type != ':') {
                trouble = reply.value;
                return false;
            }
            revision = Number(reply);
        }
        made_.at(client) = next;
        const std::lock_guard lock(mutex_);
        written_.insert(revision);
        return true;
    }
    // Every statement can be repeated after an unknown outcome.
    bool Define(Client& connection, std::string& trouble) {
        constexpr std::uint64_t kKinds = 8U;
        const auto round = std::to_string(made_.at(kDefinitions) / kKinds);
        // Some statements of a later round find nothing to do.
        const auto name = std::to_string(made_.at(kDefinitions) / kKinds % 3U);
        std::string migration;
        std::string line;
        switch (made_.at(kDefinitions) % kKinds) {
            case 0U:
                migration = "up_" + round;
                line = "MIGRATE '" + migration + "' ALTER TABLE t ADD COLUMN c" + round + " u8 NULL; ALTER TABLE other ADD COLUMN c" +
                    round + " u8 NULL; CREATE SLOT 'x" + round + "' ON other; GRANT READ ON t TO app";
                break;
            case 1U: line = "CREATE USER IF NOT EXISTS u" + name + " VERIFIER '" + verifier_ + "'"; break;
            case 2U: line = "CREATE INDEX IF NOT EXISTS i" + name + " ON other (n)"; break;
            case 3U: line = "CREATE TABLE IF NOT EXISTS s" + name + " (n u32) CHUNK 4 x 4"; break;
            case 4U: line = "GRANT WRITE ON s" + name + " TO u" + name; break;
            case 5U:
                migration = "down_" + round;
                line = "MIGRATE '" + migration + "' ALTER TABLE t DROP COLUMN c" + round + "; ALTER TABLE other DROP COLUMN c" +
                    round + "; DROP SLOT 'x" + round + "' ON other; REVOKE READ ON t FROM app";
                break;
            case 6U: line = "DROP INDEX IF EXISTS i" + name + " ON other"; break;
            default: line = "DROP TABLE IF EXISTS s" + std::to_string((made_.at(kDefinitions) / kKinds + 1U) % 3U); break;
        }
        connection.Line(line);
        // An index is built on all members first.
        const auto reply = connection.Read(std::chrono::seconds(60));
        const bool done = migration.empty() ? reply.value == "OK" : reply.value == "applied" || reply.value == "skipped";
        if (!done) {
            trouble = line + ": " + reply.value;
            return false;
        }
        if (!migration.empty()) migrations_.push_back(migration);
        ++made_.at(kDefinitions);
        return true;
    }
    // Reads one event and acknowledges it. True if there is none yet.
    bool Consume(Client& connection, std::string& trouble) {
        if (!connection.Ready(std::chrono::milliseconds(50))) return true;
        const auto event = connection.Read();
        if (event.type != '>') {
            trouble = event.value;
            return false;
        }
        const auto& kind = event.items.at(0U).value;
        if (kind != "change" && kind != "progress") {
            assert(kind == "schema" && "nothing moves this slot");
            return true;
        }
        const auto revision = Number(event.items.at(2U));
        if (kind == "change") {
            watches_.back().second.push_back(revision);
            const std::lock_guard lock(mutex_);
            latest_ = revision;
            ++steps_.at(kConsumer);
            changed_.notify_all();
        }
        connection.Line("ACK " + std::to_string(revision));
        return true;
    }
    // Whether the consumer has the last change that a client knows of. Each watch
    // delivers in order, so it has the ones before it too. Needs the mutex.
    [[nodiscard]] bool Complete() const { return written_.empty() || latest_ >= *written_.rbegin(); }
    // The group has the last position once this returns true.
    bool LeaveSlot(std::unique_ptr<Client>& connection) {
        try {
            if (!connection) connection = Open(kConsumer);
            if (!connection) return false;
            connection->Line("UNWATCH");
            auto reply = connection->Read();
            while (reply.type == '>') reply = connection->Read();
            return reply.type == '+';
        } catch (const std::runtime_error&) {
            // A new leader has to answer it.
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            return false;
        }
    }

    const Clock::time_point until_;
    const std::string verifier_ = chunkdb::scram::FormatVerifier(chunkdb::scram::MakeVerifier("of-a-user",
        chunkdb::crypto::RandomBytes(16U), chunkdb::scram::kMinIterations));
    std::array<std::atomic<std::uint16_t>, kServers> ports_{};

    std::mutex mutex_{};
    std::condition_variable changed_{};
    bool resting_ = false;
    bool ending_ = false;
    bool given_up_ = false;
    std::size_t at_rest_ = 0U;
    std::size_t ended_ = 0U;
    std::array<std::uint64_t, kClients> steps_{};
    std::array<std::string, kClients> trouble_{};
    // The revisions of table t that the group acknowledged.
    std::set<std::uint64_t> written_{};
    // The last change that the consumer got.
    std::uint64_t latest_ = 0U;

    // Each of these belongs to one client until End.
    std::array<std::uint64_t, kClients> made_{};
    std::vector<std::string> migrations_{};
    // The start of each watch and the changes that it sent.
    std::vector<std::pair<std::uint64_t, std::vector<std::uint64_t>>> watches_{};
    std::uint64_t position_ = 0U;
    std::vector<std::thread> threads_{};
};

// The whole life of a group under a constant load. Its first server dies while it creates
// the group. Then the leadership moves by a statement, with the death of the leader and
// with a cut network, a follower is cut off, every server stops and starts as for an
// upgrade, a new server takes the vote of a live member while the leader is cut off, a
// server that lost its disk is replaced and is cut off before it has its vote, and at last all
// servers die at once. Nothing acknowledged is lost or made twice, and all members end
// with the same.
void TestAWholeHistory(const std::string& binary) {
    using namespace chunkdb;
    using Members = std::vector<std::size_t>;
    const auto until = GroupHistory::Clock::now() + std::chrono::seconds(540);
    const auto pause = [&] {
        if (GroupHistory::Clock::now() >= until) throw std::runtime_error("the test takes too long");
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    };
    CreatedServers servers(binary);
    {
        const auto tables = std::make_shared<TableCatalog>(MemberConfig(servers.Path(0U)));
        CommandEngine engine(EngineConfig{.require_auth = false}, tables);
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        for (const std::string line : {"ENABLE FEATURE 'secondary_indexes'", "CREATE TABLE t (n u32) CHUNK 4 x 4",
                 "CREATE TABLE other (n u32) CHUNK 4 x 4", "CREATE SLOT 's' ON t"})
            assert(engine.Execute(session, line + "\r\n") == "+OK\r\n");
        for (std::size_t client = 0U; client < GroupHistory::kSingle; ++client)
            assert(engine.Execute(session, "SET BLOCK " + GroupHistory::Block(client) + " IN t n = 0\r\n").starts_with(':'));
        (void)test::MakeUsers(servers.Path(0U), "admin", "secret");
    }
    const Members founders{0U, 1U, 2U};
    const Members every{0U, 1U, 2U, 3U};
    const auto name = [&](std::size_t i) { return servers.Path(i).filename().string(); };
    // Writes that wait for a quorum must not keep the statements of this test out.
    const auto flags = [&](std::vector<std::string> options) {
        options.insert(options.end(), {"--workers", "8"});
        return options;
    };

    Step("the first server dies while it creates the group, and the others end too");
    servers.Start(0U, flags(servers.Options(0U, true, founders)), "CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_MEMBERSHIP_ONCE");
    for (const std::size_t i : {std::size_t{1U}, std::size_t{2U}}) servers.Start(i, flags(servers.Options(i, false, founders)));
    while (servers.Server(0U).Alive()) pause();
    const int crashed = servers.Server(0U).exit_status();
    assert(WIFEXITED(crashed) && WEXITSTATUS(crashed) == 86);
    servers.Discard(0U);
    for (const std::size_t i : {std::size_t{1U}, std::size_t{2U}}) servers.Kill(i);
    for (const auto i : founders) servers.Start(i, flags(servers.Options(i, i == 0U, founders)));

    GroupHistory history(until);
    const auto up = [&](std::size_t i) { history.Up(i, servers.Server(i).port()); };
    for (const auto i : founders) up(i);
    // Repeats `look` on the leader until it is content, and returns that server.
    const auto await = [&](const std::string& what, const auto& look) {
        Step("wait until " + what);
        std::string seen = "no leader";
        for (; GroupHistory::Clock::now() < until; std::this_thread::sleep_for(std::chrono::milliseconds(50))) {
            std::size_t leader = 0U;
            const auto client = history.Connect(&leader);
            if (!client) continue;
            try {
                const auto status = client->Command("SHOW REPLICATION GROUP");
                seen = DescribeReply(status);
                if (look(*client, status)) return leader;
            } catch (const std::runtime_error& error) {
                // The leader left. Another one has the answer.
                seen = error.what();
            }
        }
        throw std::runtime_error("not in time: " + what + ", " + seen);
    };
    const auto voters_are = [&](const Reply& status, const Members& members) {
        const auto& items = Field(status, "voters").items;
        return items.size() == members.size() && Field(status, "incoming_voters").items.empty() &&
            std::ranges::all_of(members, [&](std::size_t i) {
                return std::ranges::any_of(items, [&](const Reply& entry) { return Field(entry, "member_id").value == name(i); });
            });
    };
    // These are the members, all of them vote, and one of them can fail.
    const auto complete = [&](const Members& members) {
        return await("all members vote and one of them can fail", [&](Client&, const Reply& status) {
            return voters_are(status, members) && Field(status, "learners").items.empty() &&
                !Boolean(Field(status, "writes_fenced")) && Number(Field(status, "failures_tolerated")) == 1U;
        });
    };
    const auto change = [&](const std::string& line) {
        (void)await(line, [&](Client& client, const Reply&) { return client.Command(line).value == "OK"; });
    };
    // A member starts again with nothing but its secret and its certificate.
    const auto again = [&](std::size_t i) { servers.Start(i, flags(servers.Tls())); };

    (void)complete(founders);
    const auto verifier = scram::MakeVerifier("of-the-app", crypto::RandomBytes(16U), scram::kMinIterations);
    change("CREATE USER IF NOT EXISTS app VERIFIER '" + scram::FormatVerifier(verifier) + "'");
    history.Begin();
    history.Await();

    {
        const auto next = name((complete(founders) + 1U) % founders.size());
        // A repeat is harmless, also after a lost reply.
        (void)await("server " + next + " leads by a statement", [&](Client& client, const Reply&) {
            const auto reply = client.Command("ALTER REPLICATION GROUP TRANSFER LEADERSHIP TO '" + next + "'");
            return reply.type == '%' && Field(reply, "leader_id").value == next;
        });
        history.Await();
    }
    {
        const auto lost = complete(founders);
        Step("kill the leader, server " + std::to_string(lost));
        history.Down(lost);
        servers.Server(lost).Kill();
        history.Await();
        history.Rest([&] { again(lost); });
        up(lost);
    }
    {
        const auto lonely = complete(founders);
        servers.Cut(lonely);
        (void)await("another member leads", [&](Client&, const Reply& status) {
            return Field(status, "member_id").value != name(lonely);
        });
        // It cannot reach a majority, so it takes no writes any more.
        (void)servers.Await(lonely, "writes_fenced", "t");
        history.Await();
        servers.Heal(lonely);
    }
    {
        const auto lonely = (complete(founders) + 1U) % founders.size();
        servers.Cut(lonely);
        history.Await();
        servers.Heal(lonely);
        (void)complete(founders);
    }
    {
        // As for an upgrade, the leader last.
        const auto last = complete(founders);
        for (std::size_t step = 1U; step <= founders.size(); ++step) {
            const auto next = (last + step) % founders.size();
            history.Down(next);
            servers.Stop(next);
            history.Await();
            history.Rest([&] { again(next); });
            up(next);
            (void)complete(founders);
        }
        history.Await();
    }

    // The leader is cut off right after it got the statement. The others have the change or
    // not, and then make it. A member that is to leave can lead by then.
    Members members;
    {
        auto spare = flags(servers.Options(3U, false, every));
        spare.insert(spare.end(), {"--replication-join-as", "learner"});
        history.Rest([&] { servers.Start(3U, spare); });
        up(3U);
        (void)servers.Await(3U, "role", "learner");
        std::size_t leader = 0U;
        auto client = history.Connect(&leader);
        for (; !client; client = history.Connect(&leader)) pause();
        const auto leaving = (leader + 1U) % founders.size();
        const auto staying = (leader + 2U) % founders.size();
        members = {leader, staying, 3U};
        const auto replace = "ALTER REPLICATION GROUP REPLACE MEMBER '" + name(leaving) + "' WITH '" + name(3U) + "'";
        Step(replace + " on server " + std::to_string(leader));
        client->Line(replace);
        servers.Cut(leader);
        client.reset();
        (void)await("the spare server has the vote", [&](Client& other, const Reply& status) {
            if (voters_are(status, members)) return true;
            if (Field(status, "member_id").value == name(leaving))
                (void)other.Command("ALTER REPLICATION GROUP TRANSFER LEADERSHIP TO '" + name(staying) + "'");
            else
                (void)other.Command(replace + " AT CONFIGURATION " + Field(status, "configuration_index").value);
            return false;
        });
        history.Await();
        servers.Heal(leader);
        (void)complete(members);
        (void)servers.Await(leaving, "role", "removed");
        history.Down(leaving);
        servers.Stop(leaving);
    }
    {
        const auto leader = complete(members);
        const auto lost = members.front() == leader ? members.back() : members.front();
        const auto identity = Field(servers.Connect(lost)->Command("SHOW REPLICATION GROUP"), "identity").value;
        Step("server " + std::to_string(lost) + " loses its disk");
        history.Down(lost);
        servers.Server(lost).Kill();
        std::filesystem::remove_all(servers.Path(lost));
        history.Await();
        history.Rest([&] { servers.Start(lost, flags(servers.Options(lost, false, every))); });
        up(lost);
        (void)servers.Await(lost, "reason", "name_in_use");
        // A repeat after an unknown outcome is refused, so look at the members first.
        (void)await("the lost server has a new place", [&](Client& client, const Reply& status) {
            for (const auto* const list : {"learners", "voters"})
                for (const auto& entry : Field(status, list).items)
                    if (Field(entry, "member_id").value == name(lost) && Field(entry, "identity").value != identity) return true;
            (void)client.Command("ALTER REPLICATION GROUP REPLACE MEMBER '" + name(lost) + "'");
            return false;
        });
        // It copies the data and gets the vote by itself. The network fails meanwhile.
        servers.Cut(lost);
        history.Await();
        servers.Heal(lost);
        (void)complete(members);
        history.Await();
    }
    Step("all servers die at once");
    for (const auto i : members) history.Down(i);
    for (const auto i : members) servers.Server(i).Kill();
    history.Rest([&] {
        for (const auto i : members) again(i);
    });
    for (const auto i : members) up(i);
    (void)complete(members);
    history.Await();
    Step("the clients end");
    history.End();

    // What a client reads of a member, apart from what belongs to its server.
    const auto contents = [&](std::size_t i) {
        Client client(servers.Server(i).port(), true);
        client.Login();
        std::vector<Reply> replies;
        for (const std::string line : {"SHOW TABLES", "SHOW USERS", "SHOW MIGRATIONS", "GET BLOCKS FROM other COLUMNS n WHERE n = 0"})
            replies.push_back(client.Command(line));
        const auto tables = replies.front().items;
        for (const auto& table : tables) {
            replies.push_back(client.Command("DESCRIBE " + table.value));
            replies.push_back(client.Command("SCAN CHUNKS FROM " + table.value + " WITH DATA"));
            const auto slots = client.Command("SHOW SLOTS ON " + table.value);
            for (const auto& slot : slots.items)
                for (const auto* const field : {"name", "epoch", "acked", "lost", "owner"}) replies.push_back(Field(slot, field));
        }
        return replies;
    };
    const auto leader = complete(members);
    const auto want = contents(leader);
    for (const auto i : members) {
        Step("compare server " + std::to_string(i));
        // The leader can still collect something, so both are read again.
        while (contents(i) != contents(leader)) pause();
    }
    std::vector<std::string> migrations;
    for (const auto& record : want.at(2U).items) migrations.push_back(Field(record, "name").value);
    assert(migrations == history.Migrations() && migrations.size() > 2U);
    {
        Client client(servers.Server(leader).port(), true);
        client.Login();
        const auto count = [&](std::size_t writer, const std::string& table) {
            const auto row = client.Command("GET BLOCK " + GroupHistory::Block(writer) + " FROM " + table + " COLUMNS n");
            return Number(row.items.at(0U));
        };
        for (std::size_t writer = 0U; writer < GroupHistory::kSingle; ++writer) assert(count(writer, "t") == history.Count(writer));
        for (const std::string table : {"t", "other"})
            assert(count(GroupHistory::kTransactions, table) == history.Count(GroupHistory::kTransactions));
    }
    history.CheckConsumer();

    for (const auto i : members) {
        servers.Stop(i);
        std::ostringstream report;
        if (VerifyDataDirectory(servers.Path(i), report).errors != 0U)
            throw std::runtime_error("server " + std::to_string(i) + " left a damaged directory:\n" + report.str());
    }
}
#endif

}  // namespace
#endif

int main(int argc, char** argv) {
#ifndef _WIN32
#ifdef CHUNKDB_WITH_OPENSSL
    // These tests talk to servers that end connections at any time, between two
    // phases or with the users of a copy. OpenSSL writes without a flag against
    // SIGPIPE, whose default action would end the test without a word. A server
    // starts with the default action.
    if (argc >= 3 && std::string_view(argv[1]).starts_with("--replication-")) signal(SIGPIPE, SIG_IGN);
    if (argc == 3 && std::string_view(argv[1]) == "--replication-failover") {
        TestLiveElections(argv[2]);
        TestDirectoryTransfer(argv[2]);
        std::puts("replication failover tests passed");
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-create") {
        TestCreateAlone(argv[2]);
        TestCreateAmongPeers(argv[2]);
        TestNamesKeepTheirSalts(argv[2]);
        TestTwoPopulatedServersRefuse(argv[2]);
        std::puts("replication group creation tests passed");
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-join") {
        TestJoinOverTheNetwork(argv[2]);
        TestALostPlaceIsNoticed(argv[2]);
        TestIndexesOverTheNetwork(argv[2]);
        std::puts("replication group join test passed");
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-slots") {
        TestSlotsOverTheNetwork(argv[2]);
        std::puts("replicated slot test passed");
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-handover") {
        TestHandoverOverTheNetwork(argv[2]);
        TestStopsWithoutAHandover(argv[2]);
        std::puts("replication group handover test passed");
        return 0;
    }
    if (argc == 4 && std::string_view(argv[1]) == "--replication-restore") {
        TestAllMembersAreLost(argv[2], argv[3]);
        TestTheMajorityIsLost(argv[2], argv[3]);
        std::puts("replication group restore tests passed");
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-votes") {
        TestVotesOverTheNetwork(argv[2]);
        std::puts("replication group votes test passed");
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-history") {
        TestAWholeHistory(argv[2]);
        std::puts("replication group history test passed");
        return 0;
    }
    if (argc == 3 && std::string_view(argv[1]) == "--replication-writes") {
        TestWritesOverTheNetwork(argv[2]);
        std::puts("replicated write test passed");
        return 0;
    }
#endif
    if (argc == 4 && std::string_view(argv[1]) == "--started") {
        TestStandalonePhase(argv[2], argv[3]);
#ifdef CHUNKDB_WITH_OPENSSL
        TestMemberPhases(argv[2], argv[3]);
        TestRenewedCertificateIsTaken(argv[2]);
#endif
        std::puts("server phase and certificate renewal tests passed");
        return 0;
    }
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
    TestReplicationPeerAdmission(argv[1]);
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
