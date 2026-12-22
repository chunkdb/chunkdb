#include "exporter_client.hpp"

#include <algorithm>
#include <utility>

#include "chunkdb/logging.hpp"

namespace chunkdb::exporter {

using Clock = std::chrono::steady_clock;

Exporter::Exporter(ExporterOptions options, RetryClock retry_clock)
    : options_(std::move(options)), retry_clock_(std::move(retry_clock)) {}

Exporter::~Exporter() = default;

namespace {

// After a failed connect or login: the first wait before the next, doubled
// after each failure up to the last.
constexpr std::chrono::milliseconds kFirstBackoff{1000};
constexpr std::chrono::milliseconds kMaxBackoff{30000};

constexpr std::string_view kUpHeader =
    "# HELP chunkdb_up Whether chunkdb_exporter read the server's metrics in this scrape.\n"
    "# TYPE chunkdb_up gauge\n";

}  // namespace

std::string DownBody() {
    return std::string(kUpHeader) + "chunkdb_up 0\n";
}

server_detail::MetricsScrape Exporter::Scrape(std::stop_token stop) {
    const auto deadline = Clock::now() + options_.timeout;
    const server_detail::MetricsScrape down{.available = false, .body = DownBody()};
    // After a failed connect or login, none again before retry_at_.
    if (connection_ == nullptr && retry_clock_() < retry_at_) return down;
    std::string failure;
    for (int attempt = 0; attempt < 2; ++attempt) {
        const bool reused = connection_ != nullptr;
        try {
            if (!reused) {
                try {
                    connection_ = std::make_unique<ChunkConnection>(options_, deadline, stop);
                } catch (...) {
                    backoff_ = backoff_.count() == 0 ? kFirstBackoff : std::min(backoff_ * 2, kMaxBackoff);
                    retry_at_ = retry_clock_() + backoff_;
                    throw;
                }
            }
            auto body = connection_->Query("SHOW METRICS", deadline, stop);
            backoff_ = std::chrono::milliseconds::zero();
            if (!up_) LogMessage(LogLevel::kInfo, LogComponent::kServer, "reading the server's metrics again");
            up_ = true;
            if (!body.empty() && body.back() != '\n') body += '\n';
            body += kUpHeader;
            body += "chunkdb_up 1\n";
            return {.available = true, .body = std::move(body)};
        } catch (const ServerReplyError& error) {
            // A refused statement leaves the connection usable.
            failure = error.what();
            break;
        } catch (const std::exception& error) {
            failure = error.what();
            connection_.reset();
            // A kept connection may have been closed by the server's idle
            // timeout or a restart: one fresh connection, in the same time.
            if (reused && !stop.stop_requested() && Clock::now() < deadline) continue;
            break;
        }
    }
    if (up_) LogMessage(LogLevel::kWarn, LogComponent::kServer, "cannot read the server's metrics", {{"error", failure}});
    up_ = false;
    return down;
}

}  // namespace chunkdb::exporter
