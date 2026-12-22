#include "replication_receiver.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <thread>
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

ChunkReplyMap QueryPeer(ChunkConnection& peer, std::string_view statement, Clock::time_point deadline) {
    for (;;) {
        try {
            return peer.QueryMap(statement, deadline, {});
        } catch (const ServerReplyError& error) {
            const auto delay = StatementRetryDelay(error.reply());
            if (!delay) throw;
            const auto retry = Clock::now() + *delay;
            if (retry >= deadline) Refuse("statement rate limit exceeds the peer transfer deadline");
            std::this_thread::sleep_until(retry);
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

std::string ElectionStatement(const std::string& instance, const ElectionRequest& request) {
    std::string line = request.vote ? "REPLICATION VOTE '" : "REPLICATION APPEND '";
    line += instance + "' " + std::to_string(request.term) + " " + std::to_string(request.previous.term) +
        " " + std::to_string(request.previous.index) + " '" + ReplicationDigestHex(request.prefix) + "'";
    if (!request.vote) line += " " + std::to_string(request.commit);
    if (request.entry) {
        constexpr std::string_view digits = "0123456789abcdef";
        line += " ENTRY " + std::to_string(request.entry->position.term) + " '";
        for (const auto byte : request.entry->payload) {
            line += digits[byte >> 4U];
            line += digits[byte & 15U];
        }
        line += "'";
    }
    return line;
}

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
            election.SetPeerInstance(destination.member, instance);
            election.Observe(destination.member, {}, {.term = Number(greeting, "term")});
            disconnected = false;
            while (!stop.stop_requested() && election.Status().enabled) {
                const auto start = Clock::now();
                const auto until = start + 4 * kReplicationHeartbeat;
                if (const auto request = election.Request(destination.member)) {
                    const auto fields = peer.QueryMap(ElectionStatement(election.instance, *request), until, stop);
                    const auto receipt = ParseReceipt(fields, request->vote);
                    election.Observe(destination.member, *request, receipt);
                    // Stream a retained suffix without a heartbeat delay per entry.
                    if (request->entry && receipt.accepted) continue;
                } else if (peer.Query("PING", until, stop) != "PONG") {
                    throw std::runtime_error("invalid peer heartbeat");
                }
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

std::vector<DirectoryLogEntry> FetchReplicationSuffix(const ReplicationCatchUpOptions& options,
    const ReplicationMembership& membership, const ReplicationDirectoryLog& log) {
    // There is no election term yet. The operator pins the only authorized
    // member for this run and the term of its committed end.
    if (options.term == 0U || options.term < log.last().term)
        Refuse("source term is older than the local log");
    if (log.applied() != log.committed()) Refuse("local committed history requires replay");
    const auto source = std::ranges::find(membership.voters, options.source, &ReplicationVoter::member);
    const auto local = std::ranges::find(membership.voters, membership.local_member, &ReplicationVoter::member);
    if (source == membership.voters.end() || local == membership.voters.end() || source == local)
        Refuse("source must be a different member in the local roster");
#ifdef _WIN32
    const WinsockSession sockets;
#endif
    auto uri = ParseConnectionUri(source->endpoint);
    uri.user = local->user;
    const auto deadline = Clock::now() + options.timeout.value_or(std::chrono::seconds(30));
    ChunkConnection peer({.uri = std::move(uri), .password_file = options.password_file,
        .tls_ca_file = options.ca_file, .channel_binding = true, .max_reply_bytes = 64U * 1024U,
        .bound_resolution = true}, deadline, {});
    const auto group = StoreIdHex(membership.group);
    const auto genesis = ReplicationDigestHex(membership.genesis);
    const auto roster = ReplicationRosterDigest(membership);
    const auto greeting = QueryPeer(peer, "REPLICATION HELLO '" + group + "' '" + membership.local_member +
        "' '" + genesis + "' '" + roster + "'", deadline);
    if (Field(greeting, "state", '$') != "bootstrapped" || Field(greeting, "group_id", '$') != group ||
        Field(greeting, "member_id", '$') != source->member || Field(greeting, "genesis", '$') != genesis ||
        Field(greeting, "roster_digest", '$') != roster || Field(greeting, "writes_fenced", '#') != "t" ||
        Field(greeting, "elections_fenced", '#') != "t" || Field(greeting, "log_fetch", '#') != "t")
        Refuse("peer identity, lineage or fetch admission differs from the local roster");

    auto preceding = log.applied_position();
    auto prefix = log.applied_prefix();
    std::vector<DirectoryLogEntry> batch;
    std::size_t payload_bytes = 0U;
    std::optional<std::uint64_t> target;
    for (;;) {
        const auto statement = "REPLICATION FETCH " + std::to_string(preceding.term) + " " +
            std::to_string(preceding.index);
        const auto fetch = [&](std::size_t offset) {
            auto reply = QueryPeer(peer, statement + " OFFSET " + std::to_string(offset), deadline);
            const auto term = Number(reply, "commit_term");
            const auto commit = Number(reply, "commit_index");
            if (term != options.term) Refuse("source committed term differs from the pinned term");
            if (target && *target != commit) Refuse("source committed end changed during transfer");
            target = commit;
            const auto& state = Field(reply, "state", '$');
            if (state == "snapshot_required") Refuse("source compacted past the local cut and requires a snapshot");
            if (state != "entry" && state != "caught_up") Refuse("source does not match the local cut");
            const auto& proof = Field(reply, "preceding_prefix", '$');
            if (proof != std::string_view(reinterpret_cast<const char*>(prefix.data()), prefix.size()))
                Refuse("source prefix digest differs from the local cut");
            return reply;
        };

        const auto reply = fetch(0U);
        if (Field(reply, "state", '$') == "caught_up") {
            if (preceding.index != *target || preceding.term != options.term)
                Refuse("invalid caught-up position");
            return batch;
        }
        if (preceding.index >= *target || *target - preceding.index > kReplicationLogMaxEntries ||
            batch.size() == kReplicationLogMaxEntries)
            Refuse("source committed position is outside the fetch bound");
        DirectoryLogEntry entry{.position = {Number(reply, "entry_term"), Number(reply, "entry_index")}};
        const auto size = Number(reply, "entry_size");
        if (entry.position.index != preceding.index + 1U || entry.position.term == 0U ||
            entry.position.term < preceding.term || entry.position.term > options.term ||
            size == 0U || size > kReplicationLogMaxBytes - payload_bytes)
            Refuse("source entry is out of order or exceeds the log bound");

        const auto append_fragment = [&](const ChunkReplyMap& fragment) {
            const auto offset = entry.payload.size();
            if (Field(fragment, "state", '$') != "entry" || Number(fragment, "entry_term") != entry.position.term ||
                Number(fragment, "entry_index") != entry.position.index || Number(fragment, "entry_size") != size ||
                Number(fragment, "offset") != offset)
                Refuse("source entry changed between fragments");
            const auto& data = Field(fragment, "data", '$');
            if (data.size() != std::min(static_cast<std::size_t>(size) - offset, kReplicationFetchBytes))
                Refuse("invalid source fragment length");
            entry.payload.insert(entry.payload.end(), data.begin(), data.end());
        };
        entry.payload.reserve(static_cast<std::size_t>(size));
        append_fragment(reply);
        while (entry.payload.size() < size) append_fragment(fetch(entry.payload.size()));
        preceding = entry.position;
        prefix = ExtendDirectoryLogPrefix(prefix, entry);
        payload_bytes += entry.payload.size();
        batch.push_back(std::move(entry));
    }
}

}  // namespace chunkdb
