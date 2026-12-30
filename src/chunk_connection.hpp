#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkdb/uri.hpp"

namespace chunkdb {

struct ChunkConnectionOptions {
    ConnectionUri uri{};
    std::string password_file{};
    // Gives the password of each login instead of the file, when set.
    std::function<std::string()> password{};
    // Certificates that verify a chunks:// server; the system's when empty.
    std::string tls_ca_file{};
    bool channel_binding = true;
    // Zero leaves the aggregate wire size unrestricted; each bulk value
    // still has the connection's default bulk-size bound.
    std::size_t max_reply_bytes = 0U;
    // Startup is terminal on a timeout. A resolver stuck in a platform
    // lookup can finish independently without keeping startup admission.
    bool bound_resolution = false;
};

class ChunkConnectionStopped final : public std::runtime_error {
  public:
    ChunkConnectionStopped() : std::runtime_error("stopped") {}
};

class ServerReplyError : public std::runtime_error {
  public:
    ServerReplyError(std::string_view operation, std::string reply)
        : std::runtime_error(std::string(operation) + ": " + reply), reply_(std::move(reply)) {}
    [[nodiscard]] std::string_view reply() const noexcept { return reply_; }

  private:
    std::string reply_;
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

    // The values of the HELLO map that ended the login, without its arrays. A
    // value in a nested map has a name such as replication.read_only.
    [[nodiscard]] const ChunkReplyMap& Greeting() const noexcept { return greeting_; }

    // Both queries throw ServerReplyError for a refusal.
    [[nodiscard]] std::string Query(std::string_view statement, std::chrono::steady_clock::time_point deadline,
        std::stop_token stop);
    // `parameter`, when given, is the statement's $1.
    [[nodiscard]] ChunkReplyMap QueryMap(std::string_view statement, std::chrono::steady_clock::time_point deadline,
        std::stop_token stop, const std::vector<std::uint8_t>* parameter = nullptr);

  private:
    struct State;
    std::unique_ptr<State> state_;
    ChunkReplyMap greeting_{};
};

}  // namespace chunkdb
