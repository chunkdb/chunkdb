#pragma once

#include <functional>

#include "chunk_connection.hpp"
#include "metrics_http.hpp"

// The chunkdb side of chunkdb_exporter (docs/EXPORTER.md).
namespace chunkdb::exporter {

using ::chunkdb::ChunkConnection;
using ::chunkdb::ReadPasswordFile;
using ::chunkdb::ServerReplyError;

struct ExporterOptions : ChunkConnectionOptions {
    // For one scrape: connecting, logging in and reading the reply.
    std::chrono::milliseconds timeout{5000};
};

[[nodiscard]] std::string DownBody();

// What a server can do now, by the greeting of a login (docs/MONITORING.md).
struct Readiness {
    bool reads = false;
    bool writes = false;
    // For people: what the server is.
    std::string state{};
};
// Throws std::runtime_error if the greeting lacks a field that decides.
[[nodiscard]] Readiness ReadinessOf(const ChunkReplyMap& greeting);

enum class ReadinessCheck { kRead, kWrite };
// Logs in once and says whether the server is ready, with the reason in
// `message`. A server that gives no answer in time is not.
[[nodiscard]] bool CheckReadiness(const ExporterOptions& options, ReadinessCheck check, std::string& message);

// SHOW METRICS with chunkdb_up appended: 1 and the server's samples when the
// scrape worked, DownBody (served with 503) when it did not. The connection
// is kept between scrapes; when a kept one fails, a new one is opened once
// in the same scrape. After a failed connect or login no new one is tried
// for 1 second, doubled after each failure up to 30 seconds.
class Exporter {
  public:
    using RetryClock = std::function<std::chrono::steady_clock::time_point()>;
    explicit Exporter(ExporterOptions options, RetryClock retry_clock = std::chrono::steady_clock::now);
    ~Exporter();
    [[nodiscard]] server_detail::MetricsScrape Scrape(std::stop_token stop);

  private:
    ExporterOptions options_;
    RetryClock retry_clock_;
    std::unique_ptr<ChunkConnection> connection_;
    // Whether the last scrape worked, so that a change is logged once.
    bool up_ = true;
    std::chrono::milliseconds backoff_{0};
    std::chrono::steady_clock::time_point retry_at_{};
};

}  // namespace chunkdb::exporter
