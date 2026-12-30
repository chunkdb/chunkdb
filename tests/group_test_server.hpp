#pragma once

// A real server on one member of the group of replication_cluster.hpp, which the test
// moves step by step, and a relay in front of a server. Needs TLS and the server sources.

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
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
#include "replication_peer_secret.hpp"
#include "server_slots_test_utils.hpp"
#include "server_socket.hpp"
#include "tls_test_utils.hpp"
#include "user_registry.hpp"

namespace chunkdb::replication_test {
using slot_socket_test::Client;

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
    Server(Cluster& group, std::size_t member, std::shared_ptr<const PeerSecret> secret = {},
        std::shared_ptr<const PeerSecret> cluster_secret = {}) {
        auto users = std::make_shared<chunkdb::UserRegistry>(
            group.Path(member), std::nullopt, std::array<std::uint8_t, 32>{});
        const auto verifier = users->Find("admin")->verifier;
        (void)chunkdb::test::PrepareLoginVerifier("secret", verifier.salt, verifier.iterations);
        chunkdb::EngineConfig engine;
        engine.users = std::move(users);
        engine.peer_secret = std::move(secret);
        engine.cluster_secret = std::move(cluster_secret);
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

inline chunkdb::server_detail::SocketHandle ListenHere() {
    chunkdb::slot_socket_test::InitializeSockets();
    return chunkdb::server_detail::CreateListenSocket("127.0.0.1", 0U);
}

inline std::uint16_t PortOf(chunkdb::server_detail::SocketHandle socket) {
    return static_cast<std::uint16_t>(chunkdb::server_detail::ListenSocketPort(socket));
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

}  // namespace chunkdb::replication_test
