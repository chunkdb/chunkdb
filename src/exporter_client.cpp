#include "exporter_client.hpp"

#include <algorithm>
#include <array>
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

// The roles of a member that follows the log of its group and serves its
// tables. One that this program does not know is not ready.
constexpr std::array<std::string_view, 4U> kServingRoles{"follower", "candidate", "leader", "learner"};

const std::string& GreetingField(const ChunkReplyMap& greeting, std::string_view name, char type) {
    const auto field = greeting.find(name);
    if (field == greeting.end() || field->second.type != type)
        throw std::runtime_error("the greeting of the server has no valid " + std::string(name));
    return field->second.text;
}

}  // namespace

std::string DownBody() {
    return std::string(kUpHeader) + "chunkdb_up 0\n";
}

Readiness ReadinessOf(const ChunkReplyMap& greeting) {
    const bool read_only = GreetingField(greeting, "replication.read_only", '#') != "f";
    if (!greeting.contains("replication.group.state"))
        return {.reads = true, .writes = !read_only, .state = read_only ? "read-only server" : "standalone server"};
    const auto& state = GreetingField(greeting, "replication.group.state", '$');
    // A member without a role does not follow the group, so its tables stay as
    // they are.
    if (!greeting.contains("replication.group.role"))
        return {.reads = false, .writes = false, .state = "group member without a role, state " + state};
    const auto& role = GreetingField(greeting, "replication.group.role", '$');
    const bool serves = state == "bootstrapped" && std::ranges::find(kServingRoles, role) != kServingRoles.end();
    return {.reads = serves,
        .writes = serves && role == "leader" && !read_only &&
            GreetingField(greeting, "replication.group.writes_fenced", '#') == "f",
        .state = "group member, state " + state + ", role " + role};
}

bool CheckReadiness(const ExporterOptions& options, ReadinessCheck check, std::string& message) {
    try {
        ChunkConnectionOptions connection = options;
        // The time limit covers the lookup of the host too.
        connection.bound_resolution = true;
        const ChunkConnection server(connection, Clock::now() + options.timeout, {});
        const auto readiness = ReadinessOf(server.Greeting());
        const bool ready = check == ReadinessCheck::kRead ? readiness.reads : readiness.writes;
        message = std::string(ready ? "ready" : "not ready") + " for " +
            (check == ReadinessCheck::kRead ? "reads" : "writes") + ": " + readiness.state;
        return ready;
    } catch (const std::exception& error) {
        message = std::string("not ready: ") + error.what();
        return false;
    }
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
