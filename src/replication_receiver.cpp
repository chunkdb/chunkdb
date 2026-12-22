#include "replication_receiver.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "chunk_connection.hpp"
#include "chunkdb/logging.hpp"
#include "decimal.hpp"
#include "replication_election.hpp"
#include "replication_push.hpp"
#include "server_socket.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

using Clock = std::chrono::steady_clock;

[[noreturn]] void Refuse(std::string_view detail) {
    throw std::runtime_error("replication catch-up: " + std::string(detail));
}

const std::string& Field(const ChunkReplyMap& reply, std::string_view name, char type) {
    const auto field = reply.find(name);
    if (field == reply.end() || field->second.type != type)
        Refuse("invalid peer reply field " + std::string(name));
    return field->second.text;
}

std::uint64_t Number(const ChunkReplyMap& reply, std::string_view name) {
    const auto field = reply.find(name);
    if (field != reply.end() && (field->second.type == ':' || field->second.type == '(')) {
        if (const auto value = ParseDecimal<std::uint64_t>(field->second.text)) return *value;
    }
    Refuse("invalid peer reply number " + std::string(name));
}

std::optional<std::chrono::milliseconds> StatementRetryDelay(std::string_view reply) {
    constexpr std::string_view code = "ERR RATE_LIMITED ";
    if (!reply.starts_with(code)) return std::nullopt;
    reply.remove_prefix(code.size());
    std::string_view reason;
    std::optional<std::uint64_t> delay;
    while (!reply.empty()) {
        const auto end = reply.find(' ');
        const auto field = reply.substr(0U, end);
        const auto equals = field.find('=');
        if (equals == std::string_view::npos) break;
        const auto value = field.substr(equals + 1U);
        const auto key = field.substr(0U, equals);
        if (key == "reason") reason = value;
        else if (key == "retry_after_ms") delay = ParseDecimal<std::uint64_t>(value);
        if (end == std::string_view::npos) break;
        reply.remove_prefix(end + 1U);
    }
    if (reason != "statements_per_sec" || !delay || *delay == 0U || *delay > 1000U) return std::nullopt;
    return std::chrono::milliseconds(*delay);
}

ChunkReplyMap QueryPeer(ChunkConnection& peer, std::string_view statement, Clock::time_point deadline,
    std::stop_token stop, const std::vector<std::uint8_t>* parameter = nullptr) {
    for (;;) {
        try {
            return peer.QueryMap(statement, deadline, stop, parameter);
        } catch (const ServerReplyError& error) {
            const auto delay = StatementRetryDelay(error.reply());
            if (!delay) throw;
            const auto retry = Clock::now() + *delay;
            if (retry >= deadline) Refuse("statement rate limit exceeds the peer transfer deadline");
            std::mutex mutex;
            std::condition_variable_any wake;
            std::unique_lock lock(mutex);
            wake.wait_until(lock, stop, retry, [] { return false; });
        }
    }
}

#ifdef _WIN32
class WinsockSession {
  public:
    WinsockSession() {
        WSADATA data{};
        if (WSAStartup(MAKEWORD(2, 2), &data) != 0) Refuse("WSAStartup failed");
    }
    ~WinsockSession() { WSACleanup(); }
};
#endif

ElectionReply ParseReceipt(const ChunkReplyMap& fields, bool vote) {
    const auto& accepted = Field(fields, vote ? "granted" : "matched", '#');
    ElectionReply result{Number(fields, "term"), accepted == "t", Number(fields, "index")};
    const auto& prefix = Field(fields, "prefix", '$');
    if (prefix.size() != result.prefix.size() || (accepted != "t" && accepted != "f"))
        throw std::runtime_error("invalid election reply");
    std::ranges::copy(prefix, result.prefix.begin());
    return result;
}

void WaitUntil(std::stop_token stop, Clock::time_point deadline) {
    std::mutex mutex;
    std::unique_lock lock(mutex);
    std::condition_variable_any timer;
    timer.wait_until(lock, stop, deadline, [] { return false; });
}

void RunPeer(std::stop_token stop, const ReplicationGroup& group, const ReplicationVoter& destination,
    const ChunkConnectionOptions& options) {
    const auto& membership = *group.membership;
    auto& election = *group.election;
    const auto id = StoreIdHex(membership.group);
    const auto genesis = ReplicationDigestHex(membership.genesis);
    const auto hello = "REPLICATION HELLO '" + id + "' '" + membership.local_member + "' '" +
        genesis + "' '" + group.roster_digest + "'";
    bool disconnected = false;
    while (!stop.stop_requested() && election.Status().enabled) {
        try {
#ifdef _WIN32
            const WinsockSession sockets;
#endif
            const auto deadline = Clock::now() + 5 * kReplicationHeartbeat;
            ChunkConnection peer(options, deadline, stop);
            const auto greeting = peer.QueryMap(hello, deadline, stop);
            const auto& instance = Field(greeting, "instance_id", '$');
            if (Field(greeting, "state", '$') != "bootstrapped" || Field(greeting, "group_id", '$') != id ||
                    Field(greeting, "member_id", '$') != destination.member || Field(greeting, "genesis", '$') != genesis ||
                    Field(greeting, "roster_digest", '$') != group.roster_digest ||
                    Field(greeting, "catalog_cut", '$') != election.CatalogCut() ||
                    Field(greeting, "elections_fenced", '#') != "f" || !ParseEpochHex(instance))
                throw std::runtime_error("election peer identity or admission mismatch");
            const auto mode = greeting.find("sync_writes");
            const bool synchronous = mode != greeting.end() && mode->second.text == "t";
            election.SetPeerInstance(destination.member, instance, synchronous);
            election.Observe(destination.member, {}, {.term = Number(greeting, "term")});
            disconnected = false;
            while (!stop.stop_requested() && election.Status().enabled) {
                const auto start = Clock::now();
                auto until = start + 4 * kReplicationHeartbeat;
                if (const auto request = election.Request(destination.member)) {
                    // The peer answers entries after its own log sync.
                    if (!request->entries.empty()) until = start + 10 * kReplicationHeartbeat;
                    std::optional<std::vector<std::uint8_t>> entries;
                    const auto statement = ReplicationRpcStatement(election.instance, *request,
                        election.synchronous() && synchronous ? &entries : nullptr);
                    const auto fields = QueryPeer(peer, statement, until, stop, entries ? &*entries : nullptr);
                    const auto receipt = ParseReceipt(fields, request->vote);
                    election.Observe(destination.member, *request, receipt);
                    // Stream a retained suffix without a heartbeat delay per entry.
                    if ((!request->entries.empty() || request->snapshot) && receipt.accepted) continue;
                } else if (peer.Query("PING", until, stop) != "PONG") {
                    throw std::runtime_error("invalid peer heartbeat");
                }
                if (election.synchronous())
                    election.WaitForPeerWork(destination.member, start + kReplicationHeartbeat, stop);
                else
                    WaitUntil(stop, start + kReplicationHeartbeat);
            }
        } catch (const std::exception& error) {
            election.SetPeerInstance(destination.member, {});
            if (!stop.stop_requested() && !disconnected) {
                LogMessage(LogLevel::kWarn, LogComponent::kServer, "replication peer disconnected",
                    {{"member", destination.member}, {"error", error.what()}});
                disconnected = true;
            }
            WaitUntil(stop, Clock::now() + kReplicationHeartbeat);
        }
    }
}

struct PeerSession {
#ifdef _WIN32
    WinsockSession sockets;
#endif
    ChunkConnection connection;

    PeerSession(const ChunkConnectionOptions& options, Clock::time_point deadline, std::stop_token stop)
        : connection(options, deadline, stop) {}
};

}  // namespace

std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationCatchUpOptions& credentials) {
    const auto& roster = *group.membership;
    const auto local = std::ranges::find(roster.voters, roster.local_member, &ReplicationVoter::member);
    std::vector<std::jthread> workers;
    for (const auto& destination : roster.voters) {
        if (destination.member == roster.local_member) continue;
        auto uri = ParseConnectionUri(destination.endpoint);
        uri.user = local->user;
        ChunkConnectionOptions options{.uri = std::move(uri), .password_file = credentials.password_file,
            .tls_ca_file = credentials.ca_file, .channel_binding = true, .max_reply_bytes = 65536U,
            .bound_resolution = true};
        workers.emplace_back(RunPeer, std::cref(group), std::cref(destination), std::move(options));
    }
    workers.emplace_back([&group](std::stop_token stop) {
        while (!stop.stop_requested() && group.election->Status().enabled) {
            try {
                group.election->Tick();
            } catch (const std::exception& error) {
                LogMessage(LogLevel::kError, LogComponent::kRecovery, "replication election failed",
                    {{"error", error.what()}});
                return;
            }
            WaitUntil(stop, Clock::now() + kReplicationHeartbeat / 10);
        }
    });
    return workers;
}

ReplicationTransfer FetchReplicationCut(const ReplicationCatchUpOptions& options,
    const ReplicationMembership& membership, const ReplicationDirectoryLog& log, std::stop_token stop) {
    // There is no election term yet. The operator pins the only authorized
    // member for this run and the term of its committed end.
    if (options.term == 0U || options.term < log.last().term)
        Refuse("source term is older than the local log");
    if (log.applied() != log.committed()) Refuse("local committed history requires replay");
    const auto source = std::ranges::find(membership.voters, options.source, &ReplicationVoter::member);
    const auto local = std::ranges::find(membership.voters, membership.local_member, &ReplicationVoter::member);
    if (source == membership.voters.end() || local == membership.voters.end() || source == local)
        Refuse("source must be a different member in the local roster");
    auto uri = ParseConnectionUri(source->endpoint);
    uri.user = local->user;
    const auto deadline = Clock::now() + options.timeout.value_or(std::chrono::seconds(30));
    auto peer = std::make_shared<PeerSession>(ChunkConnectionOptions{.uri = std::move(uri),
        .password_file = options.password_file, .tls_ca_file = options.ca_file, .channel_binding = true,
        .max_reply_bytes = 64U * 1024U, .bound_resolution = true}, deadline, stop);
    const auto group = StoreIdHex(membership.group);
    const auto genesis = ReplicationDigestHex(membership.genesis);
    const auto roster = ReplicationRosterDigest(membership);
    const auto greeting = QueryPeer(peer->connection, "REPLICATION HELLO '" + group + "' '" + membership.local_member +
        "' '" + genesis + "' '" + roster + "'", deadline, stop);
    if (Field(greeting, "state", '$') != "bootstrapped" || Field(greeting, "group_id", '$') != group ||
        Field(greeting, "member_id", '$') != source->member || Field(greeting, "genesis", '$') != genesis ||
        Field(greeting, "roster_digest", '$') != roster || Field(greeting, "writes_fenced", '#') != "t" ||
        Field(greeting, "elections_fenced", '#') != "t" || Field(greeting, "log_fetch", '#') != "t")
        Refuse("peer identity, lineage or fetch admission differs from the local roster");

    return ReceiveReplicationTransfer(membership, log, options.term, [peer, deadline, stop](std::string_view statement) {
        return QueryPeer(peer->connection, statement, deadline, stop);
    });
}

}  // namespace chunkdb
