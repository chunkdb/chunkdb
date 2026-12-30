// Read positions through a real server (docs/protocol/read-positions.md): the
// reply forms, waiting statements that hold no worker and no credit of others,
// and every way in which a wait ends.
//
// The server runs on one member of the group of replication_cluster.hpp, which
// the test moves step by step.

#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/server.hpp"
#include "replication_cluster.hpp"
#include "replication_reads.hpp"
#include "replication_writes.hpp"
#include "server_credit.hpp"
#include "server_idle.hpp"
#include "server_slots_test_utils.hpp"
#include "tls_test_utils.hpp"
#include "user_registry.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
    static bool AnyRead(const ReplicationWrites& writes) { return writes.reads_->any(); }
};
struct FeedDeliveryTestAccess {
    using Pool = std::shared_ptr<server_detail::ConnectionByteBudget>;
    static constexpr std::size_t kWaits = IdleIo::kReadWaitBytes;
    static constexpr std::size_t kOneWait = IdleIo::kMinReadWaitBytes;
    static Pool Waits(ChunkServer& server) { return server.IdleIoHandle()->read_wait_credit_; }
    static Pool Lines(ChunkServer& server) { return server.IdleIoHandle()->data_line_credit_; }
    static Pool Input(ChunkServer& server) { return server.IdleIoHandle()->data_credit_; }
    static Pool Output(ChunkServer& server) { return server.IdleIoHandle()->data_output_credit_; }
};
}  // namespace chunkdb

namespace {
using namespace std::chrono_literals;
using chunkdb::replication_test::Cluster;
using chunkdb::slot_socket_test::Client;
using chunkdb::slot_socket_test::DescribeReply;
using chunkdb::slot_socket_test::Field;
using chunkdb::slot_socket_test::Reply;
using Access = chunkdb::FeedDeliveryTestAccess;
constexpr std::size_t kLineBytes = 67108864U;
constexpr std::size_t kDataBytes = 2147483648U;

template <class Condition>
void Await(const char* what, Condition&& condition) {
    const auto until = std::chrono::steady_clock::now() + 20s;
    while (!condition()) {
        if (std::chrono::steady_clock::now() >= until) {
            std::fprintf(stderr, "waited too long for %s\n", what);
            std::abort();
        }
        std::this_thread::yield();
    }
}

class Server {
  public:
    Server(Cluster& group, std::size_t member) {
        auto users = std::make_shared<chunkdb::UserRegistry>(
            group.Path(member), std::nullopt, std::array<std::uint8_t, 32>{}, true);
        const auto verifier = users->Find("admin")->verifier;
        (void)chunkdb::test::PrepareLoginVerifier("secret", verifier.salt, verifier.iterations);
        chunkdb::EngineConfig engine;
        engine.users = std::move(users);
        engine.txn_max_duration = 60s;
        chunkdb::ServerConfig config;
        config.port = 0;
        config.worker_threads = 2U;
        // Software SCRAM in Debug and sanitizer builds needs a login budget.
        config.client_io_timeout_ms = 30000;
        config.tls_enabled = true;
        const auto cert = group.temp.path() / "test-cert.pem";
        const auto key = group.temp.path() / "test-key.pem";
        chunkdb::test::WriteTestTlsFiles(cert, key);
        config.tls_cert_path = cert.string();
        config.tls_key_path = key.string();
        server_ = std::make_unique<chunkdb::ChunkServer>(config,
            std::make_shared<chunkdb::CommandEngine>(engine, group.catalogs[member]));
        thread_ = std::thread([this] {
            try {
                server_->Run();
            } catch (const std::exception&) {
                error_ = std::current_exception();
            }
        });
        if (!server_->WaitListeningForTests(20s)) {
            Stop();
            if (error_) std::rethrow_exception(error_);
            throw std::runtime_error("the server did not listen in time");
        }
    }
    ~Server() { Stop(); }
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    void Stop() {
        if (!thread_.joinable()) return;
        server_->Stop();
        thread_.join();
    }
    chunkdb::ChunkServer& operator*() const { return *server_; }

    std::unique_ptr<Client> Connect(bool positions = false, std::string_view user = "admin") const {
        auto client = std::make_unique<Client>(server_->port(), true);
        const auto login = chunkdb::scram::StartClientLogin(user, chunkdb::scram::NewNonce());
        client->Send(chunkdb::test::LineWithFrame(
            chunkdb::test::HelloUserLine(user) + (positions ? " WITH positions=true" : ""), login.first));
        const auto first = client->Read();
        assert(first.type == '+');
        client->Send(chunkdb::test::AuthBytes(login, "secret", "+" + first.value).bytes);
        // The attribute never comes before the greeting.
        assert(client->Read().type == '%');
        return client;
    }

  private:
    std::unique_ptr<chunkdb::ChunkServer> server_{};
    std::thread thread_{};
    std::exception_ptr error_{};
};

void ExpectError(const Reply& reply, std::string_view part) {
    if (reply.type == '-' && reply.value.find(part) != std::string::npos) return;
    std::fprintf(stderr, "expected an error with '%.*s', got %s\n", static_cast<int>(part.size()), part.data(),
        DescribeReply(reply).c_str());
    std::abort();
}

void ExpectPong(Client& client) {
    const auto reply = client.Read();
    assert(reply.type == '+' && reply.value == "PONG");
}

// The reply after its attribute, which must name `index`.
Reply ReadPositioned(Client& client, std::uint64_t index, std::string_view line) {
    const auto head = client.Read();
    if (head.type != '|' || head.value != "2") {
        std::fprintf(stderr, "no attribute before the reply of %.*s: %s\n", static_cast<int>(line.size()), line.data(),
            DescribeReply(head).c_str());
        std::abort();
    }
    assert(client.Read().value == "position");
    const auto position = chunkdb::ParseReadPosition(client.Read().value);
    assert(client.Read().value == "position_index");
    assert(position.group == chunkdb::replication_test::kTestGroupId && position.entry.index == index);
    assert(client.Read().value == std::to_string(index));
    return client.Read();
}

std::string After(chunkdb::DirectoryLogPosition entry, std::string_view statement, unsigned int within = 60000U) {
    return "AFTER POSITION '" + chunkdb::FormatReadPosition({chunkdb::replication_test::kTestGroupId, entry}) +
        "' WITHIN " + std::to_string(within) + ' ' + std::string(statement);
}

// A position that the group does not reach in a test.
constexpr chunkdb::DirectoryLogPosition kBeyond{1U, 1000000U};

// The connections whose statement is queued. One that waits stays there.
std::vector<std::string> Queued(Client& client) {
    std::vector<std::string> ids;
    for (const auto& entry : client.Command("SHOW CONNECTIONS").items)
        if (Field(entry, "state").value == "queued") ids.push_back(Field(entry, "id").value);
    return ids;
}

bool Waiting(const Cluster& group, std::size_t member) {
    return chunkdb::ReplicationWritesTestAccess::AnyRead(group.Writes(member));
}

void AwaitFree(const char* what, const Access::Pool& pool, std::size_t bytes) {
    Await(what, [&] { return pool->TryAcquire(bytes) != nullptr; });
}

void EveryReplyFormHasItsPosition() {
    Cluster group;
    group.Elect(0U, 1U);
    const Server server(group, 0U);
    const auto client = server.Connect(true);
    const auto pump = [&] {
        while (!client->Ready(0ms)) {
            (void)group[0].SyncLog();
            (void)group.Deliver(0U, 1U);
            (void)group.Writes(0U).Step();
            std::this_thread::yield();
        }
    };
    for (const std::string_view line : {"SET BLOCK 0 0 IN t n = 5", "SET BLOCK 0 0 IN t n = 6 RETURNING n",
             "SET BLOCK 0 0 IN t n = 7 IF VERSION 1 RETURNING n",
             "SET BLOCKS 0 0 TO 3 0 IN t n = pos_x + 10 WHERE NOT EXISTS OR n >= 0 RETURNING NEW n",
             "DELETE BLOCK 1 0 FROM t RETURNING OLD n", "GET BLOCK 0 0 FROM t", "GET CHUNK 0 0 FROM t",
             "GET AREA 0 0 TO 1 1 FROM t", "GET BLOCKS 0 0 TO 3 3 FROM t", "SCAN CHUNKS FROM t", "DESCRIBE t",
             "SHOW TABLES", "SHOW CONNECTIONS", "SHOW REPLICATION GROUP", "PING", "AFTER LATEST GET CHUNK 0 0 FROM t",
             "BEGIN", "SET BLOCK 2 0 IN t n = 3 RETURNING n", "GET CHUNK 0 0 FROM t", "COMMIT"}) {
        client->Line(line);
        pump();
        const auto reply = ReadPositioned(*client, group.Writes(0U).Reached().index, line);
        if (reply.type == '-') ExpectError(reply, std::string("no error for ") + std::string(line));
    }
    const auto index = group.Writes(0U).Reached().index;
    assert(index == group[0].Status().last.index);
    ExpectError((client->Line("GET BLOCK 0 0 FROM nothing"), ReadPositioned(*client, index, "an error")), "NO_TABLE");
    client->Send("GET CHUNK 0 0 FROM t\r\nPING\r\nGET AREA 0 0 TO 1 1 FROM t\r\nPING\r\n");
    for (unsigned int i = 0U; i < 4U; ++i) assert(ReadPositioned(*client, index, "a pipeline").type != '-');
    // A watch has its own positions, up to the reply that ends it.
    assert(client->Command("WATCH t").type == '%');
    client->Line("UNWATCH");
    auto end = client->Read();
    while (end.type == '>') end = client->Read();
    assert(end.type == '+' && end.value == "OK");
    client->Line("PING");
    assert(ReadPositioned(*client, index, "PING").value == "PONG");
}

void AWaitKeepsTheOrderOfAPipeline() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    chunkdb::replication_test::Session writer(group.catalogs[0]);
    (void)group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 21");
    const auto position = group.Writes(0U).Reached();
    const Server server(group, 2U);
    const auto client = server.Connect();
    client->Send(After(kBeyond, "GET BLOCK 0 0 FROM t", 50U) + "\r\nPING\r\n");
    ExpectError(client->Read(), "ERR TIMEOUT reason=position_timeout applied=false");
    ExpectPong(*client);

    client->Send(After(position, "GET BLOCK 0 0 FROM t") + "\r\nGET CHUNK 0 0 FROM t\r\nPING\r\n");
    Await("the statement to wait", [&] { return Waiting(group, 2U); });
    assert(!client->Ready(0ms));
    group.CatchUp(0U, 2U);
    const auto row = client->Read();
    assert(row.type == '*' && row.items.size() == 1U && row.items.front().value == "21");
    assert(client->Read().type != '-');
    ExpectPong(*client);
}

void AWaitEndsWithItsClient() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const Server server(group, 2U);
    const auto other = server.Connect();
    const auto line = After(kBeyond, "GET BLOCK 0 0 FROM t");
    const auto wait = [&] {
        auto client = server.Connect();
        client->Line(line);
        Await("the statement to wait", [&] { return Queued(*other).size() == 1U && Waiting(group, 2U); });
        return client;
    };
    auto client = wait();
    assert(chunkdb::slot_socket_test::Boolean(
        Field(other->Command("KILL CONNECTION " + Queued(*other).front()), "killed")));
    ExpectError(client->Read(), "ERR CANCELLED applied=false reason=connection_killed");
    assert(chunkdb::replication_test::Throws([&] { (void)client->Read(); }) && !Waiting(group, 2U));

    // The client says that it ends, and one that only goes away.
    client = wait();
    client->CloseTlsWrite();
    Await("the end of a wait after a TLS closure", [&] { return !Waiting(group, 2U); });
    client = wait();
    client.reset();
    Await("the end of a wait without its client", [&] { return !Waiting(group, 2U); });
    assert(other->Command("GET BLOCK 0 0 FROM t").type == '*');
}

void AStopEndsEveryWait() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Server server(group, 2U);
    std::vector<std::unique_ptr<Client>> clients;
    for (unsigned int i = 0U; i < 3U; ++i) {
        clients.push_back(server.Connect());
        clients.back()->Line(After(kBeyond, "GET BLOCK 0 0 FROM t"));
    }
    const auto other = server.Connect();
    Await("three waits", [&] { return Queued(*other).size() == clients.size(); });
    const auto start = std::chrono::steady_clock::now();
    server.Stop();
    assert(std::chrono::steady_clock::now() - start < 30s && !Waiting(group, 2U));
}

// Statements that wait take nothing of what the others need.
void WaitsAreBoundedApartFromOthers() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const Server server(group, 2U);
    const auto line = After(kBeyond, "GET BLOCK 0 0 FROM t");
    const auto other = server.Connect();
    const auto taken = Access::Waits(*server)->TryAcquire(Access::kWaits - 2U * Access::kOneWait);
    assert(taken);
    std::vector<std::unique_ptr<Client>> clients;
    for (unsigned int i = 0U; i < 3U; ++i) clients.push_back(server.Connect());
    for (unsigned int i = 0U; i < 2U; ++i) clients[i]->Line(line);
    Await("two waits", [&] { return Queued(*other).size() == 2U; });
    AwaitFree("the line credit", Access::Lines(*server), kLineBytes);
    AwaitFree("the input credit", Access::Input(*server), kDataBytes);
    AwaitFree("the output credit", Access::Output(*server), kDataBytes);

    // One too many is told so and goes on.
    ExpectError(clients[2]->Command(line), "ERR BUSY reason=read_wait_budget");
    assert(clients[2]->Command("GET BLOCK 0 0 FROM t").type == '*');
    clients[0].reset();
    Await("room for a wait", [&] { return Queued(*other).size() == 1U; });
    clients[2]->Line(line);
    Await("the third statement to wait", [&] { return Queued(*other).size() == 2U; });
}

void FramesAreChargedByTheirLength() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const Server server(group, 2U);
    const auto client = server.Connect();
    client->Send(After(kBeyond, "SET BLOCK 0 0 IN t n = $1", 50U) + "\r\n$8\r\n");
    const auto input = Access::Input(*server);
    Await("the header of the frame", [&] { return input->TryAcquire(kDataBytes) == nullptr; });
    assert(input->TryAcquire(kDataBytes - 65536U) != nullptr);
    client->Send(std::string(8U, '\0') + "\r\n");
    ExpectError(client->Read(), "reason=position_timeout");
    // Without a right on the table no frame is kept and nothing waits.
    const auto reader = server.Connect(false, "reader");
    reader->Send(chunkdb::test::LineWithFrame(After(kBeyond, "SET BLOCK 0 0 IN t n = $1"), std::string(8U, '\0')));
    ExpectError(reader->Read(), "ERR NO_TABLE");
    ExpectError(reader->Command("GET BLOCK 0 0 FROM t"), "ERR NO_TABLE");
}

}  // namespace

int main() {
    EveryReplyFormHasItsPosition();
    AWaitKeepsTheOrderOfAPipeline();
    AWaitEndsWithItsClient();
    AStopEndsEveryWait();
    WaitsAreBoundedApartFromOthers();
    FramesAreChargedByTheirLength();
    return 0;
}
