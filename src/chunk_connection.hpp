#pragma once

#include <chrono>
#include <cstddef>
#include <map>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>

#include "chunkdb/uri.hpp"

namespace chunkdb {

struct ChunkConnectionOptions {
    ConnectionUri uri{};
    std::string password_file{};
    // Certificates that verify a chunks:// server; the system's when empty.
    std::string tls_ca_file{};
    bool channel_binding = true;
    // Zero leaves the aggregate wire size unrestricted; each bulk value
    // still has the connection's default bulk-size bound.
    std::size_t max_reply_bytes = 0U;
};

class ServerReplyError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};

[[nodiscard]] std::string ReadPasswordFile(const std::string& path);

struct ChunkReplyField {
    char type = '_';
    std::string text{};
};
using ChunkReplyMap = std::map<std::string, ChunkReplyField, std::less<>>;

class ChunkConnection {
  public:
    // Connects, verifies TLS for chunks:// and logs in by deadline.
    ChunkConnection(const ChunkConnectionOptions& options, std::chrono::steady_clock::time_point deadline,
        std::stop_token stop);
    ~ChunkConnection();
    ChunkConnection(const ChunkConnection&) = delete;
    ChunkConnection& operator=(const ChunkConnection&) = delete;

    // Both queries throw ServerReplyError for a refusal.
    [[nodiscard]] std::string Query(std::string_view statement, std::chrono::steady_clock::time_point deadline,
        std::stop_token stop);
    [[nodiscard]] ChunkReplyMap QueryMap(std::string_view statement, std::chrono::steady_clock::time_point deadline,
        std::stop_token stop);

  private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace chunkdb
