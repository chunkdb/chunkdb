// Read positions through a real server (docs/protocol/read-positions.md): the
// reply forms, waiting statements that hold no worker and no credit of others,
// and every way in which a wait ends.
//
// The server runs on one member of the group of replication_cluster.hpp, which
// the test moves step by step.

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <fstream>
#include <future>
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
#include "replication_peer_secret.hpp"
#include "replication_receiver.hpp"
#include "server_credit.hpp"
#include "server_feed.hpp"
#include "server_idle.hpp"
#include "server_slots_test_utils.hpp"
#include "server_socket.hpp"
#include "tls_test_utils.hpp"
#include "user_registry.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
    static bool AnyRead(const ReplicationWrites& writes) { return writes.reads_->any(); }
};
std::shared_ptr<IdleIo> FeedDeliveryTestAccess::Transport(ChunkServer& server) { return server.IdleIoHandle(); }
std::shared_ptr<ServerByteBudget> FeedDeliveryTestAccess::BlockSyntaxBudget(ChunkServer& server) {
    return Transport(server)->block_syntax_budget_;
}
// A server listens before it has its transport. So a test connects first: a
// login that ended shows that the transport runs.
struct IdleTransportTestAccess {
    using Pool = std::shared_ptr<server_detail::ConnectionByteBudget>;
    static constexpr std::size_t kWaits = IdleIo::kReadWaitBytes;
    static constexpr std::size_t kOneWait = IdleIo::kMinReadWaitBytes;
    static Pool Waits(ChunkServer& server) { return FeedDeliveryTestAccess::Transport(server)->read_wait_credit_; }
    static Pool Lines(ChunkServer& server) { return FeedDeliveryTestAccess::Transport(server)->data_line_credit_; }
    static Pool Input(ChunkServer& server) { return FeedDeliveryTestAccess::Transport(server)->data_credit_; }
    static Pool Output(ChunkServer& server) { return FeedDeliveryTestAccess::Transport(server)->data_output_credit_; }
    // Of lines that are not read to their end.
    static Pool NewLines(ChunkServer& server) { return FeedDeliveryTestAccess::Transport(server)->line_credit_; }
    static std::size_t QueuedForInput(ChunkServer& server) { return FeedDeliveryTestAccess::Transport(server)->data_waiter_count_.load(); }
    static bool ClientGone(ServerConnection& connection) { return IdleIo::ClientGone(connection); }
};
}  // namespace chunkdb

namespace {
using namespace std::chrono_literals;
using chunkdb::replication_test::Cluster;
using chunkdb::slot_socket_test::Client;
using chunkdb::slot_socket_test::DescribeReply;
using chunkdb::slot_socket_test::Field;
using chunkdb::slot_socket_test::Reply;
using Access = chunkdb::IdleTransportTestAccess;
constexpr std::size_t kLineBytes = 67108864U;
constexpr std::size_t kDataBytes = 2147483648U;

template <class Condition>
void Await(const char* what, Condition&& condition) {
    const auto until = std::chrono::steady_clock::now() + 60s;
    while (!condition()) {
        if (std::chrono::steady_clock::now() >= until) {
            std::fprintf(stderr, "waited too long for %s\n", what);
            std::abort();
        }
        // Some conditions take a whole credit pool for a moment, which the
        // server needs too.
        std::this_thread::sleep_for(1ms);
    }
}

class Server {
  public:
    Server(Cluster& group, std::size_t member, std::shared_ptr<const chunkdb::PeerSecret> secret = {}) {
        auto users = std::make_shared<chunkdb::UserRegistry>(
            group.Path(member), std::nullopt, std::array<std::uint8_t, 32>{});
        const auto verifier = users->Find("admin")->verifier;
        (void)chunkdb::test::PrepareLoginVerifier("secret", verifier.salt, verifier.iterations);
        chunkdb::EngineConfig engine;
        engine.users = std::move(users);
        engine.peer_secret = std::move(secret);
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
    [[nodiscard]] std::uint16_t port() const { return server_->port(); }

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

// The connection of the only statement that waits.
std::string AwaitOneWait(const Cluster& group, std::size_t member, Client& client) {
    // From here on it is queued for good, and not only until a worker takes it.
    Await("a statement to wait", [&] { return Waiting(group, member); });
    std::vector<std::string> ids;
    Await("its connection", [&] { return (ids = Queued(client)).size() == 1U; });
    return ids.front();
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
    std::string id;
    const auto wait = [&] {
        auto client = server.Connect();
        client->Line(line);
        id = AwaitOneWait(group, 2U, *other);
        return client;
    };
    auto client = wait();
    assert(chunkdb::slot_socket_test::Boolean(Field(other->Command("KILL CONNECTION " + id), "killed")));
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
    AwaitFree("room for a wait", Access::Waits(*server), Access::kOneWait);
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

// The copy waits because its source may get the column first. The reader has
// rights on the source alone, under its own name.
void ACopyIsPlannedByItsSource() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const Server server(group, 2U);
    const auto reader = server.Connect(false, "reader");
    const auto copy = [](std::string_view source) {
        return chunkdb::test::LineWithFrame(After(kBeyond, "COPY AREA 0 0 TO 0 0 FROM " + std::string(source) +
            " INTO other AT 0 0 WHERE extra = $1", 50U), std::string(8U, '\0'));
    };
    reader->Send(copy("words"));
    ExpectError(reader->Read(), "reason=position_timeout");
    reader->Send(copy("t"));
    ExpectError(reader->Read(), "ERR NO_TABLE");
}

// Frames behind AFTER wait in the line of all other statements.
void FramesQueueForTheirCredit() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const Server server(group, 2U);
    const auto first = server.Connect();
    const auto second = server.Connect();
    const auto input = Access::Input(*server);
    constexpr std::size_t kFrame = 2097152U;
    auto taken = input->TryAcquire(kDataBytes - kFrame / 2U);
    assert(taken);
    const auto line = After(kBeyond, "SET BLOCK 0 0 IN t n = $1", 50U);
    first->Send(line + "\r\n$" + std::to_string(kFrame) + "\r\n");
    Await("the large frame to queue", [&] { return Access::QueuedForInput(*server) == 1U; });
    // There is room for this one, but it came later.
    second->Send(chunkdb::test::LineWithFrame(line, std::string(8U, '\0')));
    Await("the small frame to queue", [&] { return Access::QueuedForInput(*server) == 2U; });
    taken.reset();
    ExpectError(second->Read(), "reason=position_timeout");
    first->Send(std::string(kFrame, '\0') + "\r\n");
    ExpectError(first->Read(), "reason=position_timeout");
    AwaitFree("the input credit", input, kDataBytes);
}

void AWaitLeavesTheSyntaxCache() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const Server server(group, 2U);
    const auto client = server.Connect();
    const auto other = server.Connect();
    client->Send(chunkdb::test::LineWithFrame(After(kBeyond, "SET BLOCK 0 0 IN t n = $1"), std::string(8U, '\0')));
    const auto id = AwaitOneWait(group, 2U, *other);
    assert(chunkdb::FeedDeliveryTestAccess::BlockSyntaxBudget(*server)->used() == 0U);
    // The line still runs without its parsed form.
    assert(chunkdb::slot_socket_test::Boolean(Field(other->Command("CANCEL " + id), "cancelled")));
    ExpectError(client->Read(), "ERR CANCELLED applied=false");
    client->Send(chunkdb::test::LineWithFrame(After(kBeyond, "SET BLOCK 0 0 IN t n = $1", 50U), std::string(8U, '\0')));
    ExpectError(client->Read(), "reason=position_timeout");
}

// The statement gave its line credit up, and there is none for the next line.
void ThePipelineWaitsForLineCredit() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    chunkdb::replication_test::Session writer(group.catalogs[0]);
    (void)group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 22");
    const auto position = group.Writes(0U).Reached();
    const Server server(group, 2U);
    const auto client = server.Connect();
    client->Send(After(position, "GET BLOCK 0 0 FROM t") + "\r\nPING\r\n");
    Await("the statement to wait", [&] { return Waiting(group, 2U); });
    Access::Pool pool = Access::NewLines(*server);
    std::shared_ptr<chunkdb::server_detail::ConnectionByteBudget::Credit> taken;
    Await("the line credit", [&] { return (taken = pool->TryAcquire(16777216U)) != nullptr; });
    group.CatchUp(0U, 2U);
    assert(client->Read().type == '*');
    assert(!client->Ready(500ms));
    taken.reset();
    ExpectPong(*client);
}

chunkdb::server_detail::SocketHandle ListenHere() {
    chunkdb::slot_socket_test::InitializeSockets();
    return chunkdb::server_detail::CreateListenSocket("127.0.0.1", 0U);
}

std::uint16_t PortOf(chunkdb::server_detail::SocketHandle socket) {
    return static_cast<std::uint16_t>(chunkdb::server_detail::ListenSocketPort(socket));
}

// The end of a client without TLS. A group takes none, so this calls the check.
void APlainClientLeaves() {
    namespace sockets = chunkdb::server_detail;
    const auto listener = ListenHere();
    for (const bool speaks : {false, true}) {
        auto client = std::make_unique<Client>(PortOf(listener));
        chunkdb::ServerConnection connection;
        connection.socket = accept(listener, nullptr, nullptr);
        assert(connection.socket != sockets::kInvalidSocket);
        std::string error;
        assert(sockets::SetSocketNonBlocking(connection.socket, true, &error));
        connection.read_watched = true;
        assert(!Access::ClientGone(connection) && connection.read_watched);
        if (speaks) {
            // Its input hides what comes after, and stays unread.
            client->Send("x");
            Await("input", [&] { return Access::ClientGone(connection) || !connection.read_watched; });
            char byte{};
            assert(!connection.read_watched && recv(connection.socket, &byte, 1, 0) == 1 && byte == 'x');
        } else {
            client.reset();
            Await("the end of the client", [&] { return Access::ClientGone(connection); });
        }
        sockets::CloseSocket(connection.socket);
        connection.socket = sockets::kInvalidSocket;
    }
    sockets::CloseSocket(listener);
}

// Stands at an endpoint that must be known before its server listens. Once
// armed it holds a connection back that carries a large append.
class Relay {
  public:
    Relay() : listener_(ListenHere()) {}
    ~Relay() {
        stopped_ = true;
        if (acceptor_.joinable()) acceptor_.join();
        for (auto& pump : pumps_) pump.join();
        for (const auto socket : sockets_) chunkdb::server_detail::CloseSocket(socket);
        chunkdb::server_detail::CloseSocket(listener_);
    }
    Relay(const Relay&) = delete;
    Relay& operator=(const Relay&) = delete;

    [[nodiscard]] std::string Uri() const { return "chunks://127.0.0.1:" + std::to_string(PortOf(listener_)) + "/"; }
    void Start(std::uint16_t target) {
        acceptor_ = std::thread([this, target] { Accept(target); });
    }
    void Arm(bool armed) { armed_ = armed; }
    [[nodiscard]] unsigned int held() const { return held_.load(); }
    [[nodiscard]] unsigned int connections() const { return connections_.load(); }

  private:
    using Socket = chunkdb::server_detail::SocketHandle;
    static constexpr std::size_t kLarge = 32768U;

    bool Readable(Socket socket) const {
        int error = 0;
        while (!stopped_) {
            const auto result = chunkdb::server_detail::WaitForSocketReady(socket, true, false, 50ms, &error);
            if (result != chunkdb::server_detail::SocketWaitResult::kTimeout) return true;
        }
        return false;
    }
    void Accept(std::uint16_t target) {
        while (Readable(listener_)) {
            const auto client = accept(listener_, nullptr, nullptr);
            if (client == chunkdb::server_detail::kInvalidSocket) continue;
            sockets_.push_back(client);
            const auto server = ::socket(AF_INET, SOCK_STREAM, 0);
            sockets_.push_back(server);
            const auto address = chunkdb::slot_socket_test::Address(target);
            if (connect(server, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
                (void)chunkdb::server_detail::ShutdownSocket(client);
                continue;
            }
            pumps_.emplace_back([this, client, server] { Pump(client, server, true); });
            pumps_.emplace_back([this, client, server] { Pump(server, client, false); });
            ++connections_;
        }
    }
    void Pump(Socket from, Socket to, bool request) {
        std::array<char, 4096> bytes{};
        std::size_t seen = 0U;
        while (Readable(from)) {
            const auto count = static_cast<int>(recv(from, bytes.data(), static_cast<int>(bytes.size()), 0));
            if (count <= 0) break;
            if (request && armed_) seen += static_cast<std::size_t>(count);
            if (seen > kLarge) {
                ++held_;
                while (armed_ && !stopped_) std::this_thread::sleep_for(1ms);
                seen = 0U;
            }
            int sent = 0;
            while (sent < count) {
                const auto part = static_cast<int>(send(to, bytes.data() + sent, count - sent, 0));
                if (part <= 0) break;
                sent += part;
            }
            if (sent < count) break;
        }
        (void)chunkdb::server_detail::ShutdownSocket(from);
        (void)chunkdb::server_detail::ShutdownSocket(to);
    }

    const Socket listener_;
    std::atomic<bool> stopped_{false};
    std::atomic<bool> armed_{false};
    std::atomic<unsigned int> held_{0U};
    std::atomic<unsigned int> connections_{0U};
    std::thread acceptor_{};
    // Of the acceptor, until it ended.
    std::vector<std::thread> pumps_{};
    std::vector<Socket> sockets_{};
};

// A talks to B with the threads of a running server, and nothing applies its
// log. So only the thread that gets the answer of B can let a read go on: the
// first connection, or the second one while a large append blocks the first.
void WhoeverGetsTheAnswerConfirms() {
    Relay relay;
    Cluster group(3U, 0U, {"CREATE TABLE large (n u8 NULL, w text(8192) NULL) CHUNK 4 x 4"},
        {"chunks://127.0.0.1:1/", relay.Uri(), "chunks://127.0.0.1:2/"});
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const auto path = group.temp.path() / "secret";
    std::ofstream(path) << "a-secret-of-this-group\n";
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    const auto secret = std::make_shared<const chunkdb::PeerSecret>(path.string());
    const Server server(group, 1U, secret);
    relay.Start(server.port());
    auto workers = chunkdb::StartElectionWorkers(group.Group(0U),
        {secret, (group.temp.path() / "test-cert.pem").string()}, group.Path(0U),
        [](const chunkdb::ElectionDirectory&, chunkdb::ReceivedSnapshot&, const chunkdb::ReplicationTreeStager&) {});
    chunkdb::replication_test::Session reader(group.catalogs[0]);
    chunkdb::replication_test::Session writer(group.catalogs[0]);
    const auto start = [&] {
        return std::async(std::launch::async,
            [&] { return reader.Run("AFTER LATEST WITHIN 60000 GET BLOCK 0 0 FROM t"); });
    };
    // A wait that only its end confirms takes much longer.
    auto read = start();
    assert(read.wait_for(30s) == std::future_status::ready);
    chunkdb::replication_test::Expect(read.get(), chunkdb::replication_test::Row(1U));

    Await("both connections", [&] { return relay.connections() >= 2U; });
    relay.Arm(true);
    // 4 MiB, for which A waits six seconds before it connects again.
    auto write = std::async(std::launch::async, [&] {
        return writer.Run("SET BLOCKS 0 0 TO 31 15 IN large w = $1 WHERE NOT EXISTS", {std::string(8192U, 'w')});
    });
    group.AwaitPending(0U, 1U);
    (void)group[0].SyncLog();
    Await("the append to block", [&] { return relay.held() != 0U; });
    read = start();
    Await("the read to wait", [&] { return Waiting(group, 0U); });
    // The second connection speaks once the append is a heartbeat old by the
    // clock of A. In all the clock moves by less than an election takes.
    for (unsigned int i = 0U; i < 3U && read.wait_for(0s) != std::future_status::ready; ++i) {
        group.ahead += std::chrono::duration_cast<chunkdb::ElectionClock::duration>(300ms).count();
        (void)read.wait_for(12s);
    }
    assert(read.wait_for(0s) == std::future_status::ready);
    chunkdb::replication_test::Expect(read.get(), chunkdb::replication_test::Row(1U));

    relay.Arm(false);
    Await("the write", [&] {
        (void)group.Writes(0U).Step();
        return write.wait_for(1ms) == std::future_status::ready;
    });
    assert(write.get().starts_with('%'));
    for (auto& worker : workers) worker.request_stop();
    workers.clear();
}

// C takes a copy of the directory of A, with the threads of a running server on both.
// What C tells of it reaches A only in the answers to the heartbeats of A.
void TheLeaderReadsHowFarACopyIs() {
    using chunkdb::replication_test::Id;
    Relay to_leader;
    Relay to_copy;
    Cluster group(3U, 0U, {}, {to_leader.Uri(), "chunks://127.0.0.1:1/", to_copy.Uri()});
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    {
        chunkdb::replication_test::Session session(group.catalogs[0]);
        for (const auto* const n : {"5", "6"})
            assert(group.Write(0U, 1U, session, std::string("SET BLOCK 0 0 IN t n = ") + n).starts_with(':'));
    }
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    assert(group[2].WantedDirectory());

    const auto path = group.temp.path() / "secret";
    std::ofstream(path) << "a-secret-of-this-group\n";
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    const auto secret = std::make_shared<const chunkdb::PeerSecret>(path.string());
    const Server leader(group, 0U, secret);
    const Server copy(group, 2U, secret);
    to_leader.Start(leader.port());
    to_copy.Start(copy.port());
    const chunkdb::ReplicationPeerCredentials credentials{secret, (group.temp.path() / "test-cert.pem").string()};
    // The answer of C as A has it, and what C says itself.
    const auto known = [&] {
        for (const auto& peer : group[0].Status().peers)
            if (peer.identity == Id("c")) return peer.copy;
        return std::optional<chunkdb::ElectionCopy>{};
    };
    const auto own = [&] { return group[2].Status().copy; };
    const auto both = [&](const char* what, const auto& condition) {
        Await(what, [&] {
            const auto here = own();
            const auto there = known();
            return here && there && condition(*here) && condition(*there);
        });
    };

    // No message carried this one yet.
    group[2].NoteCopyFailed();
    auto workers = chunkdb::StartElectionWorkers(group.Group(0U), credentials, group.Path(0U),
        [](const chunkdb::ElectionDirectory&, chunkdb::ReceivedSnapshot&, const chunkdb::ReplicationTreeStager&) {});
    both("the failed try", [](const chunkdb::ElectionCopy& seen) { return seen.failed_tries == 1U; });

    // The leader has no thread that makes its private copy, so C stays there.
    std::atomic<bool> staged{false};
    std::atomic<bool> released{false};
    auto takers = chunkdb::StartElectionWorkers(group.Group(2U), credentials, group.Path(2U),
        [&](const chunkdb::ElectionDirectory& source, chunkdb::ReceivedSnapshot& snapshot,
            const chunkdb::ReplicationTreeStager& stage) {
            group.catalogs[2]->InstallElectionDirectory(source, snapshot,
                [&](const chunkdb::ReplicationTree& tree, const chunkdb::TableNamespace& names) {
                    stage(tree, names);
                    staged = true;
                    while (!released) std::this_thread::sleep_for(1ms);
                });
        });
    both("the preparation", [](const chunkdb::ElectionCopy& seen) { return seen.state == "preparing"; });
    group.Writes(0U).MakeCopy();
    Await("the tables", [&] { return staged.load(); });
    both("the whole copy", [](const chunkdb::ElectionCopy& seen) {
        return seen.state == "copying" && seen.bytes != 0U && seen.bytes == seen.total_bytes && seen.files != 0U &&
            seen.files == seen.total_files;
    });
    released = true;
    Await("the switch", [&] { return group.Group(2U).snapshots_installed.load() == 1U && !own() && !known(); });
    for (auto* const threads : {&takers, &workers}) {
        for (auto& worker : *threads) worker.request_stop();
        threads->clear();
    }
}

}  // namespace

int main() {
    // A crash leaves no other trace of the place.
    const auto run = [](const char* name, void (*test)()) {
        std::fprintf(stderr, "RUN %s\n", name);
        std::fflush(stderr);
        test();
    };
    run("EveryReplyFormHasItsPosition", EveryReplyFormHasItsPosition);
    run("AWaitKeepsTheOrderOfAPipeline", AWaitKeepsTheOrderOfAPipeline);
    run("AWaitEndsWithItsClient", AWaitEndsWithItsClient);
    run("AStopEndsEveryWait", AStopEndsEveryWait);
    run("WaitsAreBoundedApartFromOthers", WaitsAreBoundedApartFromOthers);
    run("FramesAreChargedByTheirLength", FramesAreChargedByTheirLength);
    run("ACopyIsPlannedByItsSource", ACopyIsPlannedByItsSource);
    run("FramesQueueForTheirCredit", FramesQueueForTheirCredit);
    run("AWaitLeavesTheSyntaxCache", AWaitLeavesTheSyntaxCache);
    run("ThePipelineWaitsForLineCredit", ThePipelineWaitsForLineCredit);
    run("APlainClientLeaves", APlainClientLeaves);
    run("WhoeverGetsTheAnswerConfirms", WhoeverGetsTheAnswerConfirms);
    run("TheLeaderReadsHowFarACopyIs", TheLeaderReadsHowFarACopyIs);
    return 0;
}
