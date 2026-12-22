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
#include "decimal.hpp"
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
    std::stop_token stop) {
    for (;;) {
        try {
            return peer.QueryMap(statement, deadline, stop);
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

struct PeerSession {
#ifdef _WIN32
    WinsockSession sockets;
#endif
    ChunkConnection connection;

    PeerSession(const ChunkConnectionOptions& options, Clock::time_point deadline, std::stop_token stop)
        : connection(options, deadline, stop) {}
};

}  // namespace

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
