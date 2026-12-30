// chunkdb_exporter as a process against a chunkdb_server process: flags,
// login with the MONITOR right, scrapes, refusals, a server restart and TLS.
// Usage: chunkdb_exporter_test <chunkdb_exporter> <chunkdb_server> <suite>
#include <cassert>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "../src/exporter_client.hpp"
#include "../src/scram.hpp"
#include "chunkdb/logging.hpp"
#include "child_process.hpp"
#include "listener_port_test_utils.hpp"
#include "server_slots_test_utils.hpp"
#include "test_utils.hpp"

namespace {

using Clock = std::chrono::steady_clock;
using chunkdb::exporter::ChunkConnection;
using chunkdb::exporter::ExporterOptions;
using Process = chunkdb::test::ChildProcess;
using namespace std::chrono_literals;

int WaitListening(Process& process, const std::string& message) {
    std::istringstream lines(process.WaitForLine(" " + message + " "));
    const auto port = chunkdb::test::LogLinePort(lines, message);
    if (!port || !*port) throw std::runtime_error("missing listener port: " + lines.str());
    return *port;
}

// The exporter requires owner-only password files on POSIX.
void WriteFile(const std::filesystem::path& path, const std::string& bytes) {
    std::filesystem::remove(path);
#ifdef _WIN32
    std::ofstream file(path, std::ios::binary);
    file << bytes;
    file.close();
    assert(file);
#else
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    assert(fd >= 0);
    std::size_t written = 0;
    while (written < bytes.size()) {
        const auto n = ::write(fd, bytes.data() + written, bytes.size() - written);
        assert(n > 0);
        written += static_cast<std::size_t>(n);
    }
    assert(::close(fd) == 0);
#endif
}

// One HTTP exchange, with a deadline covering the complete response.
std::string Http(int port, const std::string& request) {
    using namespace chunkdb::server_detail;
    const auto fd = socket(AF_INET, SOCK_STREAM, 0);
    assert(fd != kInvalidSocket);
    const auto address = chunkdb::slot_socket_test::Address(static_cast<std::uint16_t>(port));
    assert(connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0);
    std::size_t sent = 0;
    while (sent < request.size()) {
        const auto count = send(fd, request.data() + sent, static_cast<int>(request.size() - sent), 0);
        assert(count > 0);
        sent += static_cast<std::size_t>(count);
    }
    const auto deadline = Clock::now() + 20s;
    std::string response;
    char buffer[4096];
    for (;;) {
        int error = 0;
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
        assert(left > 0ms && WaitForSocketReady(fd, true, false, left, &error) == SocketWaitResult::kReady);
        const auto count = recv(fd, buffer, sizeof(buffer), 0);
        if (count == 0) break;
        assert(count > 0);
        response.append(buffer, static_cast<std::size_t>(count));
    }
    CloseSocket(fd);
    return response;
}

std::string StatusLine(const std::string& response) { return response.substr(0, response.find("\r\n")); }

std::string Body(const std::string& response) {
    const auto end = response.find("\r\n\r\n");
    assert(end != std::string::npos);
    return response.substr(end + 4U);
}

std::string Scrape(int port) { return Http(port, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n"); }

struct Fixture {
    chunkdb::test::ScopedTempDir dir{"chunkdb-exporter"};
    std::string exporter;
    std::string server_binary;
    // 0 until the first start, where the server picks it; restarts keep it.
    int server_port = 0;
    std::filesystem::path admin_password = dir.path() / "admin.password";
    std::vector<std::string> server_tls;
    std::string idle_timeout_ms = "60000";

    std::unique_ptr<Process> StartServer() {
        std::vector<std::string> arguments = {
            "--host", "127.0.0.1", "--data-dir", (dir.path() / "data").string(),
            "--auth", "scram", "--admin-user", "admin", "--admin-password-file", admin_password.string(),
            "--log-level", "info", "--workers", "2", "--idle-connection-timeout-ms", idle_timeout_ms};
        arguments.insert(arguments.end(), server_tls.begin(), server_tls.end());
        // After a --listen-uri in server_tls, so this port is the one used.
        arguments.insert(arguments.end(), {"--port", std::to_string(server_port)});
        auto server = std::make_unique<Process>(server_binary, arguments);
        const int port = WaitListening(*server, "ready to accept connections");
        assert(server_port == 0 || port == server_port);
        server_port = port;
        return server;
    }

    std::string Uri(const std::string& user) const {
        return std::string(server_tls.empty() ? "chunk" : "chunks") + "://" + user + "@127.0.0.1:" +
               std::to_string(server_port) + "/";
    }

    // Runs `statements` as the administrator; the reply of the last.
    std::string Admin(const std::vector<std::string>& statements) {
        ExporterOptions options;
        options.uri = chunkdb::ParseConnectionUri(Uri("admin"));
        options.password_file = admin_password.string();
        options.tls_ca_file = server_tls.empty() ? std::string() : (dir.path() / "server.pem").string();
        const auto deadline = Clock::now() + std::chrono::seconds(10);
        ChunkConnection admin(options, deadline, {});
        std::string reply;
        for (const auto& statement : statements) reply = admin.Query(statement, deadline, {});
        return reply;
    }

    // chunkdb_auth_failures_total of the server.
    std::uint64_t AuthFailures() {
        const auto metrics = Admin({"SHOW METRICS"});
        constexpr std::string_view kName = "\nchunkdb_auth_failures_total ";
        const auto at = metrics.find(kName);
        assert(at != std::string::npos);
        return std::stoull(metrics.substr(at + kName.size()));
    }

    void CreateUser(const std::string& name, const std::string& password) {
        const auto verifier = chunkdb::scram::MakeVerifier(password, chunkdb::crypto::RandomBytes(16),
                                                           chunkdb::scram::kMinIterations);
        Admin({"CREATE USER " + name + " VERIFIER '" + chunkdb::scram::FormatVerifier(verifier) + "'"});
        WriteFile(dir.path() / (name + ".password"), password + "\n");
    }

    // The exporter listens on a free port, which `port` receives.
    std::unique_ptr<Process> StartExporter(const std::string& user, int& port, std::vector<std::string> extra = {}) {
        std::vector<std::string> arguments = {"--uri", Uri(user), "--password-file",
                                              (dir.path() / (user + ".password")).string(),
                                              "--listen", "127.0.0.1:0", "--timeout-ms", "2000"};
        if (!server_tls.empty()) {
            arguments.push_back("--tls-ca-file");
            arguments.push_back((dir.path() / "server.pem").string());
        }
        arguments.insert(arguments.end(), extra.begin(), extra.end());
        auto process = std::make_unique<Process>(exporter, arguments);
        port = WaitListening(*process, "serving metrics");
        return process;
    }
};

// Help and bad flags end the exporter before it listens.
void TestFlags(const std::string& exporter) {
    chunkdb::test::ScopedTempDir dir("chunkdb-exporter-flags");
    const auto password = dir.path() / "monitor.password";
    WriteFile(password, "secret\n");
    {
        Process process(exporter, {"--help"});
        assert(process.Wait() == 0);
        const auto help = process.Output();
        assert(help.find("--uri <chunk[s]://[user@]host:port/> [--password-file <path>] [options]") != std::string::npos);
        assert(help.find("Required only when the URI names a user.") != std::string::npos);
        assert(help.find("--log-level <level>         info, warn or error (info).") != std::string::npos);
    }
    for (const char* level : {"info", "warn", "error"}) {
        Process process(exporter, {"--log-level", level, "--help"});
        assert(process.Wait() == 0);
    }
    const auto refused = [&](std::vector<std::string> arguments, int code, std::string_view message) {
        Process process(exporter, std::move(arguments));
        assert(process.Wait() == code);
        assert(process.Output().find(message) != std::string::npos);
    };
    refused({}, 2, "--uri is required");
    refused({"--uri", "chunk://m:pw@127.0.0.1:4242/"}, 2, "must not carry a password");
    refused({"--uri", "chunk://m@127.0.0.1:4242/"}, 2, "--password-file is required");
    refused({"--uri", "chunk://127.0.0.1:4242/", "--listen", "127.0.0.1"}, 2, "invalid --listen");
    refused({"--uri", "chunk://127.0.0.1:4242/", "--password-file", password.string()}, 2, "--password-file needs a user");
    refused({"--uri", "chunk://m@127.0.0.1:4242/", "--password-file", (dir.path() / "missing").string()}, 2,
            "cannot open the password file");
    refused({"--uri", "chunk://m@127.0.0.1:4242/", "--password-file", password.string(), "--listen", "127.0.0.1"}, 2,
            "invalid --listen");
    refused({"--uri", "chunk://m@127.0.0.1:4242/", "--password-file", password.string(), "--timeout-ms", "0"}, 2,
            "--timeout-ms");
    refused({"--uri", "chunk://m@127.0.0.1:4242/", "--password-file", password.string(), "--listen",
             "0.0.0.0:0"},
            1, "--allow-remote");
    refused({"--bogus"}, 2, "unknown option --bogus");
    refused({"--uri", "chunk://127.0.0.1:4242/", "--check", "live"}, 2, "--check is read or write");
    refused({"--uri", "chunk://127.0.0.1:4242/", "--check", "read", "--listen", "127.0.0.1:0"}, 2, "--check serves nothing");
    refused({"--uri", "chunk://m@127.0.0.1:4242/", "--check", "read"}, 2, "--password-file is required");
    refused({"--log-level", "debug", "--help"}, 2, "invalid log level: debug");
#ifndef _WIN32
    const auto shared = dir.path() / "shared.password";
    WriteFile(shared, "secret\n");
    std::filesystem::permissions(shared, std::filesystem::perms::others_read, std::filesystem::perm_options::add);
    refused({"--uri", "chunk://m@127.0.0.1:4242/", "--password-file", shared.string()}, 2, "accessible by group or others");
#endif
}

std::uint64_t Metric(const std::string& body, std::string_view name) {
    const auto at = body.find(name);
    assert(at != std::string::npos);
    return std::stoull(body.substr(at + name.size()));
}

constexpr auto kAuthCommands = "\nchunkdb_commands_total{class=\"auth\",outcome=\"ok\"} ";

void TestAgainstServer(Fixture& fixture) {
    WriteFile(fixture.admin_password, "admin-password\n");
    auto server = fixture.StartServer();
    fixture.CreateUser("monitor", "monitor-password");
    fixture.CreateUser("plain", "plain-password");
    fixture.Admin({"GRANT MONITOR ON * TO monitor", "CREATE TABLE terrain (bits bits(16))"});

    int port = 0;
    auto exporter = fixture.StartExporter("monitor", port);
    auto response = Scrape(port);
    assert(StatusLine(response) == "HTTP/1.1 200 OK");
    assert(response.find("\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n") != std::string::npos);
    auto body = Body(response);
    assert(body.find("\nchunkdb_up 1\n") != std::string::npos);
    assert(body.find("\nchunkdb_checkpoints_total{table=\"terrain\"} ") != std::string::npos);
    assert(body.find("\nchunkdb_table_present_blocks{table=\"terrain\"} 0\n") != std::string::npos);
    assert(body.find("chunkdb_table_wal_archive_bytes{table=") == std::string::npos);
    assert(body.find("# TYPE chunkdb_commands_total counter\n") != std::string::npos);
    // A second scrape reuses the authenticated connection.
    const auto kept = Scrape(port);
    assert(StatusLine(kept) == "HTTP/1.1 200 OK");
    assert(Metric(Body(kept), kAuthCommands) == Metric(body, kAuthCommands));

    const auto head = Http(port, "HEAD /metrics HTTP/1.1\r\n\r\n");
    assert(StatusLine(head) == "HTTP/1.1 200 OK" && Body(head).empty());
    assert(StatusLine(Http(port, "GET / HTTP/1.1\r\n\r\n")) == "HTTP/1.1 404 Not Found");
    assert(StatusLine(Http(port, "POST /metrics HTTP/1.1\r\n\r\n")) == "HTTP/1.1 405 Method Not Allowed");
    assert(StatusLine(Http(port, "nonsense\r\n\r\n")) == "HTTP/1.1 400 Bad Request");

    // A readiness check needs a login and no right.
    const auto check = [&](const std::string& ready_for, int code, std::string_view message) {
        Process process(fixture.exporter, {"--check", ready_for, "--uri", fixture.Uri("plain"), "--password-file",
            (fixture.dir.path() / "plain.password").string()});
        const int status = process.Wait();
        assert(status == code && process.Output().find(message) != std::string::npos);
    };
    check("read", 0, "ready for reads: standalone server");
    check("write", 0, "ready for writes: standalone server");

    // A user without MONITOR: the server refuses SHOW METRICS.
    int plain_port = 0;
    auto plain = fixture.StartExporter("plain", plain_port);
    const auto refused = Scrape(plain_port);
    assert(StatusLine(refused) == "HTTP/1.1 503 Service Unavailable");
    assert(Body(refused).find("\nchunkdb_up 0\n") != std::string::npos);
    assert(Body(refused).find("chunkdb_commands_total") == std::string::npos);
    plain->WaitForLine("SHOW METRICS refused");
    plain.reset();

    // A wrong password: the login fails.
    WriteFile(fixture.dir.path() / "plain.password", "wrong\n");
    const auto failures_before = fixture.AuthFailures();
    auto wrong = fixture.StartExporter("plain", plain_port);
    const auto failed = Scrape(plain_port);
    assert(StatusLine(failed) == "HTTP/1.1 503 Service Unavailable");
    assert(Body(failed).find("\nchunkdb_up 0\n") != std::string::npos);
    wrong->WaitForLine("login refused");
    wrong.reset();
    assert(fixture.AuthFailures() == failures_before + 1U);

    // Drive only retry eligibility. Socket deadlines still use real time.
    auto now = Clock::time_point{};
    ExporterOptions options;
    options.uri = chunkdb::ParseConnectionUri(fixture.Uri("plain"));
    options.password_file = (fixture.dir.path() / "plain.password").string();
    chunkdb::exporter::Exporter retry(options, [&] { return now; });
    assert(!retry.Scrape({}).available);
    auto failures = failures_before + 2U;
    assert(fixture.AuthFailures() == failures);
    for (const auto delay : {1s, 2s}) {
        now += delay - 1ms;
        assert(!retry.Scrape({}).available);
        assert(fixture.AuthFailures() == failures);
        now += 1ms;
        assert(!retry.Scrape({}).available);
        ++failures;
        assert(fixture.AuthFailures() == failures);
    }

#ifndef _WIN32
    // A restart between two scrapes: the second opens a new connection.
    server->Stop();
    server = fixture.StartServer();
    assert(StatusLine(Scrape(port)) == "HTTP/1.1 200 OK");
    assert(exporter->Output().find("cannot read") == std::string::npos);

    // The server stops: 503; it starts again: the exporter logs in again
    // once its backoff ends.
    server->Stop();
    response = Scrape(port);
    assert(StatusLine(response) == "HTTP/1.1 503 Service Unavailable");
    assert(Body(response) == std::string("# HELP chunkdb_up Whether chunkdb_exporter read the server's metrics in this "
                                         "scrape.\n# TYPE chunkdb_up gauge\nchunkdb_up 0\n"));
    exporter->WaitForLine("cannot read the server's metrics");
    check("read", 1, "not ready: ");
    options.uri = chunkdb::ParseConnectionUri(fixture.Uri("monitor"));
    options.password_file = (fixture.dir.path() / "monitor.password").string();
    chunkdb::exporter::Exporter recovering(options, [&] { return now; });
    assert(!recovering.Scrape({}).available);
    server = fixture.StartServer();
    assert(!recovering.Scrape({}).available);
    now += 1s;
    bool logged_recovery = false;
    chunkdb::SetLogSinkForTests([&](const std::string& line) {
        if (line.find("reading the server's metrics again") != std::string::npos) logged_recovery = true;
    });
    const auto restarted = recovering.Scrape({});
    chunkdb::ResetLogSinkForTests();
    assert(logged_recovery);
    assert(restarted.available && restarted.body.find("\nchunkdb_up 1\n") != std::string::npos);
    exporter->Stop();
#endif
}

void TestIdleReconnect(const std::string& exporter, const std::string& server_binary) {
    Fixture fixture;
    fixture.exporter = exporter;
    fixture.server_binary = server_binary;
    fixture.idle_timeout_ms = "500";
    WriteFile(fixture.admin_password, "admin-password\n");
    auto server = fixture.StartServer();
    int port = 0;
    auto monitor = fixture.StartExporter("admin", port);
    const auto first = Scrape(port);
    assert(StatusLine(first) == "HTTP/1.1 200 OK");
    // Only the polling administrator remains after the idle socket closes.
    const auto deadline = Clock::now() + 20s;
    std::string metrics;
    do {
        assert(Clock::now() < deadline);
        metrics = fixture.Admin({"SHOW METRICS"});
    } while (Metric(metrics, "\nchunkdb_active_connections ") != 1U);
    const auto second = Scrape(port);
    assert(StatusLine(second) == "HTTP/1.1 200 OK");
    assert(Metric(Body(second), kAuthCommands) == Metric(metrics, kAuthCommands) + 2U); // HELLO USER and AUTH.
}

#ifdef CHUNKDB_WITH_OPENSSL
void TestTlsSmoke(const std::string& binary) {
    chunkdb::test::ScopedTempDir dir("chunkdb-server-tls");
    const auto cert = dir.path() / "server.pem";
    const auto key = dir.path() / "server.key";
    chunkdb::test::WriteTestTlsFiles(cert, key);
    Process server(binary, {"--listen-uri", "chunks://127.0.0.1:0/", "--auth", "none", "--log-level", "info",
                            "--tls-cert", cert.string(), "--tls-key", key.string(), "--workers", "2",
                            "--data-dir", (dir.path() / "data").string()});
    const int port = WaitListening(server, "ready to accept connections");
    assert(server.Output().find("tls=on") != std::string::npos);
    chunkdb::slot_socket_test::Client client(static_cast<std::uint16_t>(port), true);
    client.Hello();
    const auto pong = client.Command("PING");
    assert(pong.type == '+' && pong.value == "PONG");
}

// chunks://: the exporter verifies the certificate and binds the login.
void TestTls(const std::string& exporter, const std::string& server_binary) {
    Fixture fixture;
    fixture.exporter = exporter;
    fixture.server_binary = server_binary;
    const auto base = (fixture.dir.path() / "server").string();
    chunkdb::test::WriteTestTlsFiles(base + ".pem", base + ".key");
    fixture.server_tls = {"--listen-uri", "chunks://127.0.0.1:0/",
                          "--tls-cert", base + ".pem", "--tls-key", base + ".key", "--auth-channel-binding", "require"};
    WriteFile(fixture.admin_password, "admin-password\n");
    auto server = fixture.StartServer();
    fixture.CreateUser("monitor", "monitor-password");
    fixture.Admin({"GRANT MONITOR ON * TO monitor"});
    int port = 0;
    {
        auto process = fixture.StartExporter("monitor", port);
        const auto response = Scrape(port);
        assert(StatusLine(response) == "HTTP/1.1 200 OK");
        assert(Body(response).find("\nchunkdb_up 1\n") != std::string::npos);
    }
    // Without binding, a server that requires it refuses the login.
    {
        auto process = fixture.StartExporter("monitor", port, {"--no-channel-binding"});
        assert(StatusLine(Scrape(port)) == "HTTP/1.1 503 Service Unavailable");
        process->WaitForLine("login refused");
    }
    // A certificate the exporter does not trust.
    {
        const auto other = fixture.dir.path() / "other.pem";
        WriteFile(other, chunkdb::test::NewTestTls().cert_pem);
        Process process(exporter, {"--uri", fixture.Uri("monitor"), "--password-file",
            (fixture.dir.path() / "monitor.password").string(), "--listen", "127.0.0.1:0", "--tls-ca-file", other.string()});
        port = WaitListening(process, "serving metrics");
        assert(StatusLine(Scrape(port)) == "HTTP/1.1 503 Service Unavailable");
        process.WaitForLine("not trusted");
    }
}
#endif

}  // namespace

int main(int argc, char** argv) {
    assert(argc == 4);
    chunkdb::slot_socket_test::InitializeSockets();
#ifndef _WIN32
    signal(SIGPIPE, SIG_IGN);
#endif
    const std::string_view suite = argv[3];
    try {
        if (suite == "exporter") {
            TestFlags(argv[1]);
            Fixture fixture;
            fixture.exporter = argv[1];
            fixture.server_binary = argv[2];
            TestAgainstServer(fixture);
            TestIdleReconnect(argv[1], argv[2]);
#ifdef CHUNKDB_WITH_OPENSSL
        } else if (suite == "exporter_tls") {
            TestTls(argv[1], argv[2]);
        } else if (suite == "server_tls_smoke") {
            TestTlsSmoke(argv[2]);
#endif
        } else {
            throw std::invalid_argument("unknown exporter test suite");
        }
    } catch (const std::exception& error) {
        std::fprintf(stderr, "FAIL exporter: %s\n", error.what());
        return 1;
    }
    std::printf("%s passed\n", argv[3]);
    return 0;
}
