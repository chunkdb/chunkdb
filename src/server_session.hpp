#pragma once

#include <chrono>
#include <stdexcept>
#include <stop_token>

#include "chunk_connection.hpp"
#include "server_socket.hpp"

namespace chunkdb {

#ifdef _WIN32
class WinsockSession {
  public:
    WinsockSession() {
        WSADATA data{};
        if (WSAStartup(MAKEWORD(2, 2), &data) != 0) throw std::runtime_error("WSAStartup failed");
    }
    ~WinsockSession() { WSACleanup(); }
    WinsockSession(const WinsockSession&) = delete;
    WinsockSession& operator=(const WinsockSession&) = delete;
};
#endif

// A connection to another server with what the platform needs for it.
struct ServerSession {
#ifdef _WIN32
    WinsockSession sockets;
#endif
    ChunkConnection connection;

    ServerSession(const ChunkConnectionOptions& options, std::chrono::steady_clock::time_point deadline, std::stop_token stop)
        : connection(options, deadline, std::move(stop)) {}
};

}  // namespace chunkdb
