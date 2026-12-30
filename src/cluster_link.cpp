#include "cluster_link.hpp"

#include <algorithm>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "replication_members.hpp"
#include "server_session.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

using Clock = std::chrono::steady_clock;

constexpr std::size_t kMaxAnswerBytes = 65536U;

const ChunkReplyField& ProbeField(const ChunkReplyMap& answer, std::string_view name, char type) {
    const auto field = answer.find(name);
    if (field == answer.end() || field->second.type != type)
        throw std::runtime_error("its answer to CLUSTER PROBE has no valid " + std::string(name));
    return field->second;
}

ChunkConnectionOptions ClusterOptions(const std::string& endpoint, const ReplicationPeerCredentials& credentials) {
    auto uri = ParseConnectionUri(endpoint);
    uri.user = cql::kClusterLogin;
    return {.uri = std::move(uri), .password = [secret = credentials.secret] { return secret->Sent(); },
        .tls_ca_file = credentials.ca_file, .channel_binding = true, .max_reply_bytes = kMaxAnswerBytes,
        .bound_resolution = true};
}

}  // namespace

struct ClusterPeer::Line {
    std::unique_ptr<ServerSession> session{};
    std::string leader{};
    // Of the last search that found no leader.
    std::string failure{};
    std::chrono::milliseconds pause{0};
    Clock::time_point retry{};
};

ClusterPeer::ClusterPeer(StoreId group, ReplicationPeerCredentials credentials, std::chrono::milliseconds answer_time)
    : group_(group), credentials_(std::move(credentials)), answer_time_(answer_time), line_(std::make_unique<Line>()) {
    if (!credentials_.secret) throw std::invalid_argument("the groups of a cluster need a cluster secret");
}

ClusterPeer::~ClusterPeer() = default;

std::string ClusterPeer::Leader() const { return line_->session ? line_->leader : std::string(); }

ChunkReplyMap ClusterPeer::Query(const ReplicationStatement& statement, std::stop_token stop) const {
    return line_->session->connection.QueryMap(statement.line, Clock::now() + answer_time_, std::move(stop),
        statement.parameter ? &*statement.parameter : nullptr);
}

ChunkReplyMap ClusterPeer::Ask(const std::vector<std::string>& endpoints, const ReplicationStatement& statement,
    std::stop_token stop) {
    if (line_->session) {
        try {
            return Query(statement, stop);
        } catch (const ServerReplyError&) {
            throw;  // An answer. The connection goes on.
        } catch (const std::runtime_error&) {
            // It ended since the last question, for example with a restart, or the server
            // hangs. Another one can lead by now.
            line_->session.reset();
            if (stop.stop_requested()) throw;
        }
    }
    FindLeader(endpoints, stop);
    try {
        return Query(statement, stop);
    } catch (const ServerReplyError&) {
        throw;
    } catch (const std::runtime_error&) {
        line_->session.reset();
        throw;
    }
}

void ClusterPeer::FindLeader(const std::vector<std::string>& endpoints, std::stop_token stop) {
    constexpr std::chrono::milliseconds kFirstPause{1000};
    constexpr std::chrono::milliseconds kLongestPause{16000};
    // Servers that name each other in turn cannot keep the search going.
    constexpr std::size_t kMostHints = 8U;
    auto& line = *line_;
    if (Clock::now() < line.retry) throw std::runtime_error(line.failure);
    std::deque<std::string> next(endpoints.begin(), endpoints.end());
    if (!line.leader.empty()) next.push_front(line.leader);
    std::set<std::string> asked;
    std::size_t hints = 0U;
    std::string detail = "it has no endpoint";
    while (!next.empty()) {
        const auto endpoint = std::move(next.front());
        next.pop_front();
        try {
            if (!asked.insert(EndpointKey(endpoint)).second) continue;
            const auto deadline = Clock::now() + answer_time_;
            auto session = std::make_unique<ServerSession>(ClusterOptions(endpoint, credentials_), deadline, stop);
            const auto answer = session->connection.QueryMap("CLUSTER PROBE", deadline, stop);
            if (ProbeField(answer, "group_id", '$').text != StoreIdHex(group_))
                throw std::runtime_error("the server is in another group");
            if (ProbeField(answer, "leads", '#').text == "t") {
                line.session = std::move(session);
                line.leader = endpoint;
                line.pause = std::chrono::milliseconds(0);
                return;
            }
            const auto& leader = ProbeField(answer, "leader_endpoint", '$').text;
            detail = endpoint + ": the server does not lead its group";
            // The record can be older than the member that leads now.
            if (!leader.empty() && hints++ < kMostHints) next.push_front(leader);
        } catch (const std::exception& error) {
            if (stop.stop_requested()) throw;
            detail = endpoint + ": " + error.what();
        }
    }
    line.pause = std::clamp(2 * line.pause, kFirstPause, kLongestPause);
    line.retry = Clock::now() + line.pause;
    line.failure = "no leader of group " + StoreIdHex(group_) + " answers; the last one asked was " + detail;
    throw std::runtime_error(line.failure);
}

std::jthread StartClusterWorker(TableCatalog& catalog) {
    return std::jthread([&catalog](std::stop_token stop) {
        std::mutex mutex;
        std::condition_variable_any timer;
        std::string reported;
        while (!stop.stop_requested()) {
            try {
                StatementControl control(Clock::now(), 0U);
                (void)control.Start();
                const ScopedStatementControl scope(&control);
                const std::stop_callback ended(stop, [&] { (void)control.RequestStop(StatementStopReason::kCancelled); });
                (void)catalog.RefreshOwnEndpoints();
                reported.clear();
            } catch (const std::exception& error) {
                // The next round tries it again, here or on the next leader.
                if (!stop.stop_requested() && std::exchange(reported, error.what()) != error.what())
                    LogMessage(LogLevel::kWarn, LogComponent::kServer,
                        "the cluster does not have the current endpoints of this group yet", {{"error", error.what()}});
            }
            std::unique_lock lock(mutex);
            (void)timer.wait_for(lock, stop, std::chrono::seconds(1), [] { return false; });
        }
    });
}

}  // namespace chunkdb
