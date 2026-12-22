#include "replication_receiver.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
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
#include "replication_tree.hpp"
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

// How long a peer has for one append: a disk sync, and a slow link for a
// large entry. Heartbeats go on meanwhile on the second connection.
std::chrono::milliseconds AppendTime(const ElectionRequest& request) {
    if (request.entries.empty()) return 4 * kReplicationHeartbeat;
    std::size_t bytes = 0U;
    for (const auto& entry : request.entries) bytes += entry.payload.size();
    return 10 * kReplicationHeartbeat + std::chrono::milliseconds(bytes / 1024U);
}

// Admits a connection to `destination` and returns its greeting.
ChunkReplyMap GreetElectionPeer(ChunkConnection& peer, const ReplicationGroup& group, const ReplicationVoter& destination,
    Clock::time_point deadline, std::stop_token stop) {
    const auto& membership = *group.membership;
    const auto& election = *group.election;
    const auto id = StoreIdHex(membership.group);
    const auto genesis = ReplicationDigestHex(membership.genesis);
    auto greeting = peer.QueryMap("REPLICATION HELLO '" + id + "' '" + membership.local_member + "' '" +
        genesis + "' '" + group.roster_digest + "'", deadline, stop);
    if (Field(greeting, "state", '$') != "bootstrapped" || Field(greeting, "group_id", '$') != id ||
            Field(greeting, "member_id", '$') != destination.member || Field(greeting, "genesis", '$') != genesis ||
            Field(greeting, "roster_digest", '$') != group.roster_digest ||
            (Field(greeting, "catalog_cut", '$') != election.CatalogCut() &&
                !election.MayHoldAnotherCatalog(destination.member)) ||
            Field(greeting, "elections_fenced", '#') != "f" || !ParseEpochHex(Field(greeting, "instance_id", '$')))
        throw std::runtime_error("election peer identity or admission mismatch");
    return greeting;
}

// The second connection of a leader with synchronous writes. The first one
// carries one statement at a time, so a large append would silence it.
void RunPulse(std::stop_token stop, const ReplicationGroup& group, const ReplicationVoter& destination,
    const ChunkConnectionOptions& options) {
    auto& election = *group.election;
    while (!stop.stop_requested() && election.Status().enabled) {
        try {
#ifdef _WIN32
            const WinsockSession sockets;
#endif
            std::optional<ChunkConnection> peer;
            while (!stop.stop_requested()) {
                const auto status = election.Status();
                if (!status.enabled) return;
                const auto start = Clock::now();
                const auto until = start + 5 * kReplicationHeartbeat;
                if (status.role != "leader") {
                    peer.reset();
                } else if (!peer) {
                    // Open before it is needed: a login takes longer than a beat.
                    peer.emplace(options, until, stop);
                    (void)GreetElectionPeer(*peer, group, destination, until, stop);
                }
                if (const auto request = peer ? election.Pulse(destination.member) : std::nullopt) {
                    const auto fields = QueryPeer(*peer, ReplicationRpcStatement(election.instance, *request, nullptr), until, stop);
                    election.ObservePulse(destination.member, *request, ParseReceipt(fields, false));
                } else if (peer && peer->Query("PING", until, stop) != "PONG") {
                    throw std::runtime_error("invalid peer heartbeat");
                }
                WaitUntil(stop, start + kReplicationHeartbeat);
            }
        } catch (const std::exception&) {
            // The first connection reports a peer that is away.
            WaitUntil(stop, Clock::now() + 5 * kReplicationHeartbeat);
        }
    }
}

void RunPeer(std::stop_token stop, const ReplicationGroup& group, const ReplicationVoter& destination,
    const ChunkConnectionOptions& options) {
    auto& election = *group.election;
    bool disconnected = false;
    while (!stop.stop_requested() && election.Status().enabled) {
        try {
#ifdef _WIN32
            const WinsockSession sockets;
#endif
            const auto deadline = Clock::now() + 5 * kReplicationHeartbeat;
            ChunkConnection peer(options, deadline, stop);
            const auto greeting = GreetElectionPeer(peer, group, destination, deadline, stop);
            const auto& instance = Field(greeting, "instance_id", '$');
            const auto mode = greeting.find("sync_writes");
            const bool synchronous = mode != greeting.end() && mode->second.text == "t";
            election.SetPeerInstance(destination.member, instance, synchronous);
            election.Observe(destination.member, {}, {.term = Number(greeting, "term")});
            disconnected = false;
            while (!stop.stop_requested() && election.Status().enabled) {
                const auto start = Clock::now();
                if (const auto request = election.Request(destination.member)) {
                    // The peer answers entries after its own log sync.
                    const auto until = start + AppendTime(*request);
                    std::optional<std::vector<std::uint8_t>> entries;
                    const auto statement = ReplicationRpcStatement(election.instance, *request,
                        election.synchronous() && synchronous ? &entries : nullptr);
                    const auto fields = QueryPeer(peer, statement, until, stop, entries ? &*entries : nullptr);
                    const auto receipt = ParseReceipt(fields, request->vote);
                    election.Observe(destination.member, *request, receipt);
                    // Stream a retained suffix without a heartbeat delay per
                    // entry. A peer that took less has to apply some first.
                    const auto sent = request->previous.index + request->entries.size();
                    if ((!request->entries.empty() || request->snapshot) && receipt.accepted && receipt.index == sent) continue;
                } else if (peer.Query("PING", start + 4 * kReplicationHeartbeat, stop) != "PONG") {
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

// One authenticated source. The timeout covers the connection and the log or
// snapshot metadata together. Table pieces are independent of a connection,
// so each one gets the timeout anew and can move to another connection.
class PeerSource {
  public:
    PeerSource(ChunkConnectionOptions options, std::string hello, std::function<void(const ChunkReplyMap&)> check,
        std::chrono::milliseconds timeout, std::stop_token stop)
        : options_(std::move(options)), hello_(std::move(hello)), check_(std::move(check)), timeout_(timeout),
          stop_(std::move(stop)) {
        Connect();
    }

    ChunkReplyMap Query(std::string_view statement) {
        // A long staging can precede the exchange that follows the metadata.
        const bool metadata = statement.starts_with("REPLICATION FETCH SNAPSHOT ");
        pieces_ = pieces_ || (snapshot_ && !metadata) || statement.starts_with("REPLICATION FETCH TREE ");
        snapshot_ = snapshot_ || metadata;
        if (pieces_) deadline_ = Clock::now() + timeout_;
        for (;;) {
            try {
                auto reply = QueryPeer(session_->connection, statement, deadline_, stop_);
                answered_ = true;
                return reply;
            } catch (const ServerReplyError&) {
                throw;
            } catch (const ChunkConnectionStopped&) {
                throw;
            } catch (const std::runtime_error& error) {
                // Reconnect only after an exchange on the lost connection. A
                // source that answers nothing ends the round instead.
                if (!pieces_ || !answered_) throw;
                LogMessage(LogLevel::kInfo, LogComponent::kRecovery, "replication source connection lost; resuming",
                    {{"error", error.what()}});
                Connect(/*resuming=*/true);
            }
        }
    }

  private:
    void Connect(bool resuming = false) {
        session_.reset();
        answered_ = false;
        deadline_ = Clock::now() + timeout_;
        session_ = std::make_unique<PeerSession>(options_, deadline_, stop_);
        for (;;) {
            try {
                check_(QueryPeer(session_->connection, hello_, deadline_, stop_));
                return;
            } catch (const ServerReplyError& error) {
                // A source without elections admits one session per member. It
                // keeps the lost one until it notices that it has closed.
                const auto retry = Clock::now() + kReplicationHeartbeat;
                if (!resuming || retry >= deadline_ ||
                    error.reply().find("reason=duplicate_peer") == std::string_view::npos) throw;
                WaitUntil(stop_, retry);
            }
        }
    }

    const ChunkConnectionOptions options_;
    const std::string hello_;
    const std::function<void(const ChunkReplyMap&)> check_;
    const std::chrono::milliseconds timeout_;
    const std::stop_token stop_;
    std::unique_ptr<PeerSession> session_{};
    Clock::time_point deadline_{};
    bool snapshot_ = false;
    bool pieces_ = false;
    bool answered_ = false;
};

ChunkConnectionOptions SourceOptions(const ReplicationMembership& membership, const ReplicationVoter& source,
    const ReplicationCatchUpOptions& credentials) {
    const auto local = std::ranges::find(membership.voters, membership.local_member, &ReplicationVoter::member);
    auto uri = ParseConnectionUri(source.endpoint);
    uri.user = local->user;
    return {.uri = std::move(uri), .password_file = credentials.password_file, .tls_ca_file = credentials.ca_file,
        .channel_binding = true, .max_reply_bytes = kReplicationPieceBytes + 65536U, .bound_resolution = true};
}

std::string PeerHelloStatement(const ReplicationMembership& membership) {
    return "REPLICATION HELLO '" + StoreIdHex(membership.group) + "' '" + membership.local_member + "' '" +
        ReplicationDigestHex(membership.genesis) + "' '" + ReplicationRosterDigest(membership) + "'";
}

bool SamePeer(const ChunkReplyMap& greeting, const ReplicationMembership& membership, const ReplicationVoter& source) {
    return Field(greeting, "state", '$') == "bootstrapped" &&
        Field(greeting, "group_id", '$') == StoreIdHex(membership.group) &&
        Field(greeting, "member_id", '$') == source.member &&
        Field(greeting, "genesis", '$') == ReplicationDigestHex(membership.genesis) &&
        Field(greeting, "roster_digest", '$') == ReplicationRosterDigest(membership);
}

// Fetch the leader's directory when appends cannot bring this member up to
// date. The control connections continue on their own sessions meanwhile.
void RunDirectoryInstalls(std::stop_token stop, const ReplicationGroup& group,
    const ReplicationCatchUpOptions& credentials, const std::filesystem::path& root,
    const ElectionDirectoryInstall& install) {
    constexpr std::chrono::milliseconds kFirstRetry{1000};
    constexpr std::chrono::milliseconds kLongestRetry{60000};
    const auto& membership = *group.membership;
    auto& election = *group.election;
    auto pause = kFirstRetry;
    std::string reported;
    while (!stop.stop_requested() && election.Status().enabled) {
        const auto wanted = election.WantedDirectory();
        if (!wanted) {
            WaitUntil(stop, Clock::now() + kReplicationHeartbeat);
            continue;
        }
        try {
#ifdef _WIN32
            const WinsockSession sockets;
#endif
            const auto leader = std::ranges::find(membership.voters, wanted->leader, &ReplicationVoter::member);
            if (leader == membership.voters.end()) Refuse("the leader is not in the roster");
            PeerSource source(SourceOptions(membership, *leader, credentials), PeerHelloStatement(membership),
                [&](const ChunkReplyMap& greeting) {
                    if (!SamePeer(greeting, membership, *leader) || Field(greeting, "elections_fenced", '#') != "f")
                        Refuse("the leader's identity or admission differs from the local roster");
                }, credentials.timeout.value_or(std::chrono::seconds(30)), stop);
            const ReplicationQuery query = [&](std::string_view statement) { return source.Query(statement); };
            auto observed = wanted->position.index;
            auto snapshot = ReceiveReplicationSnapshot(membership, query, wanted->term, observed);
            install(*wanted, snapshot, [&](const ReplicationTree& tree, const TableNamespace& names) {
                StageTreeFromPeer(root, query, tree, names);
            });
            LogMessage(LogLevel::kInfo, LogComponent::kRecovery, "installed the leader's directory",
                {{"leader", wanted->leader}, {"index", std::to_string(snapshot.boundary.entry.position.index)}});
            pause = kFirstRetry;
            reported.clear();
        } catch (const ChunkConnectionStopped&) {
            return;
        } catch (const ReplicationCopyPending&) {
            WaitUntil(stop, Clock::now() + 5 * kReplicationHeartbeat);
        } catch (const std::exception& error) {
            const bool fenced = group.RecoveryRequired();
            if (fenced || reported != error.what()) {
                reported = error.what();
                LogMessage(LogLevel::kError, LogComponent::kRecovery,
                    fenced ? "replication publication failed; restart to recover the local cut"
                           : "directory transfer from the leader failed; serving the previous cut and retrying",
                    {{"leader", wanted->leader}, {"error", reported}});
            }
            if (fenced) return;
            WaitUntil(stop, Clock::now() + pause);
            pause = std::min(pause * 2, kLongestRetry);
        }
    }
}

}  // namespace

std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationCatchUpOptions& credentials, const std::filesystem::path& root, ElectionDirectoryInstall install) {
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
        if (group.election->synchronous())
            workers.emplace_back(RunPulse, std::cref(group), std::cref(destination), options);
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
    workers.emplace_back([&group, credentials, root, install = std::move(install)](std::stop_token stop) {
        RunDirectoryInstalls(std::move(stop), group, credentials, root, install);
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
    const auto peer = std::make_shared<PeerSource>(SourceOptions(membership, *source, options),
        PeerHelloStatement(membership), [&membership, voter = *source](const ChunkReplyMap& greeting) {
            if (!SamePeer(greeting, membership, voter) || Field(greeting, "writes_fenced", '#') != "t" ||
                Field(greeting, "elections_fenced", '#') != "t" || Field(greeting, "log_fetch", '#') != "t")
                Refuse("peer identity, lineage or fetch admission differs from the local roster");
        }, options.timeout.value_or(std::chrono::seconds(30)), std::move(stop));
    return ReceiveReplicationTransfer(membership, log, options.term,
        [peer](std::string_view statement) { return peer->Query(statement); });
}

}  // namespace chunkdb
