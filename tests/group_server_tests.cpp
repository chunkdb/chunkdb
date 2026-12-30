// A server whose replication group installs a directory: the installation holds
// statements back for as long as an older one runs, and the connections that
// check, control and enter the server must not wait with them.

#include <array>
#include <cassert>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

#include "audit_log.hpp"
#include "feed_slots.hpp"
#include "replication_writes.hpp"
#include "server_slots_test_utils.hpp"

#include "replication_cluster.hpp"
#include "replication_reads.hpp"

namespace {
using namespace chunkdb;
using namespace std::chrono_literals;
using replication_test::Cluster;
using slot_socket_test::Client;
using slot_socket_test::Reply;

// Serves member A with one worker for statements.
class Server {
  public:
    explicit Server(const Cluster& group, std::chrono::milliseconds io_timeout = 30s, const std::filesystem::path& audit = {}) {
        const auto root = group.Path(0U);
        EngineConfig engine_config;
        engine_config.require_auth = true;
        engine_config.users = std::make_shared<UserRegistry>(root, std::nullopt, std::array<std::uint8_t, 32>{}, true);
        const auto verifier = engine_config.users->Find("admin")->verifier;
        (void)test::PrepareLoginVerifier("secret", verifier.salt, verifier.iterations);
        if (!audit.empty()) engine_config.audit = std::make_shared<AuditLog>(audit);
        auto engine = std::make_shared<CommandEngine>(engine_config, group.catalogs[0]);
        ServerConfig config;
        config.port = 0;
        config.worker_threads = 1;
        config.client_io_timeout_ms = static_cast<std::size_t>(io_timeout.count());
        config.tls_enabled = true;
        const auto cert = group.temp.path() / "server.pem";
        const auto key = group.temp.path() / "server.key";
        test::WriteTestTlsFiles(cert, key);
        config.tls_cert_path = cert.string();
        config.tls_key_path = key.string();
        server_ = std::make_unique<ChunkServer>(config, std::move(engine));
        thread_ = std::thread([this] {
            try {
                server_->Run();
            } catch (const std::exception& error) {
                std::fprintf(stderr, "the server failed: %s\n", error.what());
                failed_ = true;
            }
        });
        if (!server_->WaitListeningForTests(30s)) {
            Stop();
            throw std::runtime_error("the server did not start");
        }
    }
    ~Server() { Stop(); }
    void Stop() {
        server_->Stop();
        if (thread_.joinable()) thread_.join();
        assert(!failed_);
    }
    [[nodiscard]] std::uint16_t port() const { return server_->port(); }

  private:
    std::unique_ptr<ChunkServer> server_;
    // Read after the join.
    bool failed_ = false;
    std::thread thread_;
};

// An installation that waits for a running statement.
class WaitingInstall {
  public:
    explicit WaitingInstall(const Cluster& group) : gate_(group.Group(0U).publication), statement_(gate_) {
        install_ = std::async(std::launch::async, [this] { const std::unique_lock exclusive(gate_); });
        while (gate_.SharedAdmissionOpen()) std::this_thread::yield();
    }
    ~WaitingInstall() { End(); }
    void End() {
        if (statement_.owns_lock()) statement_.unlock();
        if (install_.valid()) install_.get();
    }

  private:
    BackupMaintenanceGate& gate_;
    std::shared_lock<BackupMaintenanceGate> statement_;
    std::future<void> install_;
};

std::string Error(const Reply& reply) {
    if (reply.type != '-') throw std::runtime_error("expected an error, got " + slot_socket_test::DescribeReply(reply));
    return reply.value;
}

// The live check of a container.
std::string Live(const Server& server) {
    Client probe(server.port(), true);
    return Error(probe.Command("HELLO 3"));
}
void ExpectLive(const Server& server) { assert(Live(server).starts_with("ERR AUTH_REQUIRED ")); }

std::uint64_t LogIn(Client& client) {
    const auto hello = client.LoginReply("admin", "secret");
    return slot_socket_test::Number(slot_socket_test::Field(hello, "connection_id"));
}

// Until the server reports this state for the connection.
void AwaitState(Client& control, std::uint64_t id, std::string_view state) {
    const auto until = std::chrono::steady_clock::now() + 30s;
    for (;;) {
        const auto list = control.Command("SHOW CONNECTIONS");
        for (const auto& item : list.items)
            if (slot_socket_test::Number(slot_socket_test::Field(item, "id")) == id &&
                    slot_socket_test::Field(item, "state").value == state)
                return;
        assert(std::chrono::steady_clock::now() < until);
        std::this_thread::sleep_for(1ms);
    }
}
// The only worker runs its statement.
void AwaitRunning(Client& control, std::uint64_t id) { AwaitState(control, id, "running"); }

// Logs in and ends every statement after this time.
void LogInWithTimeout(Client& client, std::chrono::milliseconds timeout) {
    const auto login = scram::StartClientLogin("admin", scram::NewNonce());
    client.Send("HELLO 3 USER admin $1 WITH statement_timeout_ms=" + std::to_string(timeout.count()) + "\r\n$" +
        std::to_string(login.first.size()) + "\r\n" + login.first + "\r\n");
    const auto first = client.Read();
    client.Send(test::AuthBytes(login, "secret", "+" + first.value).bytes);
    assert(client.Read().type == '%');
}


void AWaitingInstallHoldsNoConnectionUp() {
    Cluster group;
    group.Elect(0U, 1U);
    const Server server(group);
    Client blocked(server.port(), true);
    Client writer(server.port(), true);
    Client control(server.port(), true);
    const auto id = LogIn(blocked);
    (void)LogIn(writer);
    (void)LogIn(control);
    ExpectLive(server);

    WaitingInstall install(group);
    blocked.Line("PING");
    AwaitRunning(control, id);
    ExpectLive(server);

    // Neither a login nor the plan of a statement stops the I/O thread.
    Client late(server.port(), true);
    const auto login = scram::StartClientLogin("admin", scram::NewNonce());
    late.Send(test::HelloUserBytes(login, "admin"));
    assert(!late.Ready(200ms));
    writer.Send(test::LineWithFrame("SHOW COMMIT $1", "unknown"));
    assert(!writer.Ready(200ms));
    ExpectLive(server);

    // The worker's wait ends with its statement.
    assert(slot_socket_test::Boolean(slot_socket_test::Field(
        control.Command("CANCEL " + std::to_string(id)), "cancelled")));
    assert(Error(blocked.Read()).starts_with("ERR CANCELLED applied=false "));
    assert(!late.Ready(0ms) && !writer.Ready(0ms));

    install.End();
    assert(late.Read().type == '+');
    assert(writer.Read().type != 0);
    const auto pong = blocked.Command("PING");
    assert(pong.type == '+' && pong.value == "PONG");
}

// AFTER while an installation holds the gate. The wait for a position needs no
// gate, only the statement behind it does, and every limit holds in each part.
void AStatementBehindAfterKeepsItsLimits() {
    Cluster group;
    group.Elect(0U, 1U);
    const Server server(group);
    const auto after = [](DirectoryLogPosition entry, const std::string& rest) {
        return "AFTER POSITION '" + FormatReadPosition({replication_test::kTestGroupId, entry}) + "' " + rest;
    };
    // A position that the group does not reach here.
    const DirectoryLogPosition beyond{1U, 1000000U};
    Client waiting(server.port(), true);
    Client limited(server.port(), true);
    Client planned(server.port(), true);
    Client control(server.port(), true);
    const auto id = LogIn(waiting);
    LogInWithTimeout(limited, 200ms);
    const auto planned_id = LogIn(planned);
    (void)LogIn(control);
    const auto cancel = [&](std::uint64_t target) {
        return slot_socket_test::Boolean(slot_socket_test::Field(
            control.Command("CANCEL " + std::to_string(target)), "cancelled"));
    };
    waiting.Line(after(beyond, "WITHIN 60000 PING"));
    AwaitState(control, id, "queued");

    WaitingInstall install(group);
    // The only worker is free, although a statement waits since before.
    assert(Error(limited.Command(after(beyond, "WITHIN 0 PING"))).starts_with("ERR TIMEOUT reason=position_timeout "));
    assert(Error(limited.Command(after(beyond, "WITHIN 60000 PING"))).starts_with("ERR TIMEOUT applied=false "));
    assert(!waiting.Ready(0ms) && cancel(id));
    assert(Error(waiting.Read()).starts_with("ERR CANCELLED applied=false "));

    // The position is there, so this one goes on to the gate.
    waiting.Line(after({}, "PING"));
    AwaitRunning(control, id);
    assert(cancel(id));
    assert(Error(waiting.Read()).starts_with("ERR CANCELLED applied=false "));

    // With parameters the plan is held back first. Tried again, it is still the
    // plan of the whole line.
    planned.Send(test::LineWithFrame(after(beyond, "WITHIN 100 SHOW COMMIT $1"), "unknown"));
    AwaitState(control, planned_id, "queued");
    assert(!planned.Ready(300ms));
    assert(Error(limited.Command(after(beyond, "WITHIN 60000 SHOW COMMIT $1"))).starts_with("ERR TIMEOUT applied=false "));
    slot_socket_test::Closed(limited);
    install.End();
    assert(Error(planned.Read()).starts_with("ERR TIMEOUT reason=position_timeout "));
    planned.Send(test::LineWithFrame(after({}, "SHOW COMMIT $1"), "unknown"));
    assert(planned.Read().type == '_');
    const auto pong = waiting.Command(after({}, "PING"));
    assert(pong.type == '+' && pong.value == "PONG");
}

void AStatementTimeoutEndsTheWait() {
    Cluster group;
    group.Elect(0U, 1U);
    const Server server(group);
    Client client(server.port(), true);
    Client planned(server.port(), true);
    LogInWithTimeout(client, 200ms);
    LogInWithTimeout(planned, 200ms);
    const WaitingInstall install(group);
    assert(Error(client.Command("PING")).starts_with("ERR TIMEOUT applied=false "));
    // The frame is not here yet, and the plan that would ask for it is held.
    assert(Error(planned.Command("SHOW COMMIT $1")).starts_with("ERR TIMEOUT applied=false "));
    slot_socket_test::Closed(planned);
}

void ACancelEndsTheWaitForAPlan() {
    Cluster group;
    group.Elect(0U, 1U);
    const Server server(group);
    Client planned(server.port(), true);
    Client control(server.port(), true);
    const auto id = LogIn(planned);
    (void)LogIn(control);
    WaitingInstall install(group);
    const auto cancel = [&] {
        return slot_socket_test::Boolean(slot_socket_test::Field(
            control.Command("CANCEL " + std::to_string(id)), "cancelled"));
    };
    planned.Line("SHOW COMMIT $1");
    AwaitState(control, id, "queued");
    assert(cancel());
    assert(Error(planned.Read()).starts_with("ERR CANCELLED applied=false "));
    slot_socket_test::Closed(planned);
    // The next request of another connection gets its plan once the wait ends.
    Client later(server.port(), true);
    install.End();
    (void)LogIn(later);
    later.Send(test::LineWithFrame("SHOW COMMIT $1", "unknown"));
    assert(later.Read().type != 0);
}

// Each held request has a limit. None of them is a failed login.
void AHeldRequestIsRefusedInTheEnd() {
    Cluster group;
    group.Elect(0U, 1U);
    const auto audit = group.temp.path() / "audit";
    {
        const Server server(group, 2s, audit);
        Client writer(server.port(), true);
        Client reader(server.port(), true);
        (void)LogIn(writer);
        (void)LogIn(reader);
        assert(reader.Command("BEGIN READ ONLY").type != '-');
        Client late(server.port(), true);
        const WaitingInstall install(group);
        const auto login = scram::StartClientLogin("admin", scram::NewNonce());
        late.Send(test::HelloUserBytes(login, "admin"));
        writer.Line("SHOW COMMIT $1");
        reader.Line("SHOW CONNECTIONS");
        for (auto* const client : {&late, &writer, &reader}) {
            assert(Error(client->Read()).starts_with("ERR BUSY reason=replication_install "));
            slot_socket_test::Closed(*client);
        }
    }
    std::ifstream in(audit, std::ios::binary);
    const std::string events{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
    // The two logins before the installation are there, and nothing failed.
    assert(events.find("\"ok\":true") != std::string::npos && events.find("\"ok\":false") == std::string::npos);
}

// The wait does not use up the time for the rest of a login.
void AHeldLoginCanFinish() {
    Cluster group;
    group.Elect(0U, 1U);
    const Server server(group, 2s);
    Client late(server.port(), true);
    WaitingInstall install(group);
    const auto login = scram::StartClientLogin("admin", scram::NewNonce());
    late.Send(test::HelloUserBytes(login, "admin"));
    assert(!late.Ready(1500ms));
    install.End();
    const auto first = late.Read();
    assert(first.type == '+');
    std::this_thread::sleep_for(1s);
    late.Send(test::AuthBytes(login, "secret", "+" + first.value).bytes);
    assert(late.Read().type == '%');
}

void AStopEndsTheWait() {
    Cluster group;
    group.Elect(0U, 1U);
    Server server(group);
    Client blocked(server.port(), true);
    Client control(server.port(), true);
    const auto id = LogIn(blocked);
    (void)LogIn(control);
    WaitingInstall install(group);
    blocked.Line("PING");
    AwaitRunning(control, id);
    auto stopping = std::async(std::launch::async, [&] { server.Stop(); });
    const bool stopped = stopping.wait_for(30s) == std::future_status::ready;
    // Lets the server end before the test reports it.
    install.End();
    stopping.get();
    assert(stopped);
}

// A takeover waits for the last position of the old watch, and here the group has
// no quorum for it.
void AStopEndsATakeover() {
    Cluster group;
    group.Elect(0U, 1U);
    std::uint64_t written = 0U;
    {
        replication_test::Session s(group.catalogs[0]);
        replication_test::Expect(group.Write(0U, 1U, s, "CREATE SLOT 's' ON t OWNER admin"), "+OK\r\n");
        written = replication_test::Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 2"));
    }
    Server server(group);
    Client old(server.port(), true);
    Client next(server.port(), true);
    (void)LogIn(old);
    (void)LogIn(next);
    assert(old.Command("WATCH t SLOT 's'").type == '%');
    while (old.Read(30s).items.at(0U).value != "change") {}
    old.Line("ACK " + std::to_string(written));
    const auto table = group.catalogs[0]->Require("t");
    const auto acknowledged = [&] {
        const auto lease = table->Acquire();
        return !FeedSlotTestAccess::Slots(lease->store()).DecideProgress(group.Writes(0U).ServingTerm(), false).empty();
    };
    while (!acknowledged()) std::this_thread::sleep_for(1ms);
    next.Line("WATCH t SLOT 's' TAKEOVER");
    // The old watch ends without the group.
    try {
        for (;;) (void)old.Read(30s);
    } catch (const std::runtime_error& error) {
        if (!std::string_view(error.what()).starts_with("socket closed")) throw;
    }
    auto stopping = std::async(std::launch::async, [&] { server.Stop(); });
    const bool stopped = stopping.wait_for(30s) == std::future_status::ready;
    // Gives the takeover its position before the test reports it.
    if (!stopped) (void)group.Pump(0U, 1U, [&] { return group.Writes(0U).StageSlotProgress(false); });
    stopping.get();
    assert(stopped);
}

void AMemberThatNeedsARestartIsNotLive() {
    Cluster group;
    group.Elect(0U, 1U);
    const Server server(group);
    ExpectLive(server);
    replication_test::NeedRestart(group, 0U);
    assert(Live(server).starts_with("ERR INVALID_ARGUMENT reason=replication_fenced "));
}

}  // namespace

int main() {
    slot_socket_test::InitializeSockets();
#ifndef _WIN32
    signal(SIGPIPE, SIG_IGN);
#endif
    try {
        AWaitingInstallHoldsNoConnectionUp();
        AStatementBehindAfterKeepsItsLimits();
        AStatementTimeoutEndsTheWait();
        ACancelEndsTheWaitForAPlan();
        AHeldRequestIsRefusedInTheEnd();
        AHeldLoginCanFinish();
        AStopEndsTheWait();
        AStopEndsATakeover();
        AMemberThatNeedsARestartIsNotLive();
    } catch (const std::exception& error) {
        std::fprintf(stderr, "FAIL group server: %s\n", error.what());
        return 1;
    }
    return 0;
}
