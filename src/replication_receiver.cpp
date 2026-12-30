#include "replication_receiver.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string_view>
#include <system_error>
#include <utility>

#include "chunk_connection.hpp"
#include "chunkdb/logging.hpp"
#include "cql.hpp"
#include "decimal.hpp"
#include "replication_election.hpp"
#include "replication_indexes.hpp"
#include "replication_push.hpp"
#include "replication_tree.hpp"
#include "replication_writes.hpp"
#include "server_socket.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

using Clock = std::chrono::steady_clock;

// For a connection to the leader with the snapshot metadata, and for each piece.
constexpr std::chrono::seconds kSourceTimeout{30};
// For the connection, the login and the answer to a probe or to a request to join.
constexpr std::chrono::seconds kProbeTimeout{5};
constexpr std::size_t kMaxControlReplyBytes = 65536U;

[[noreturn]] void Refuse(std::string_view detail) {
    throw std::runtime_error("replication transfer: " + std::string(detail));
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

ChunkReplyMap QueryPeer(ChunkConnection& peer, const ReplicationStatement& statement, Clock::time_point deadline,
    std::stop_token stop) {
    return peer.QueryMap(statement.line, deadline, std::move(stop),
        statement.parameter ? &*statement.parameter : nullptr);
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

ElectionReply ParseReceipt(const ChunkReplyMap& fields, const ElectionRequest& request) {
    const auto& accepted = Field(fields, request.vote ? "granted" : request.transfer ? "accepted" : "matched", '#');
    ElectionReply result{Number(fields, "term"), accepted == "t", Number(fields, "index")};
    const auto& prefix = Field(fields, "prefix", '$');
    if (prefix.size() != result.prefix.size() || (accepted != "t" && accepted != "f"))
        throw std::runtime_error("invalid election reply");
    std::ranges::copy(prefix, result.prefix.begin());
    if (!request.vote) result.applied = Number(fields, "applied");
    return result;
}

// The group took this member out, as the peer's committed log says.
bool SaysRemoved(const std::exception& error) {
    const auto* const refused = dynamic_cast<const ServerReplyError*>(&error);
    return refused != nullptr && refused->reply().starts_with("ERR AUTH_FAILED reason=member_removed");
}

void WaitUntil(std::stop_token stop, Clock::time_point deadline) {
    std::mutex mutex;
    std::unique_lock lock(mutex);
    std::condition_variable_any timer;
    timer.wait_until(lock, stop, deadline, [] { return false; });
}

void NoteRemoved(ReplicationElection& election, const std::string& answered_by) {
    if (!election.NoteRemoved()) return;
    LogMessage(LogLevel::kWarn, LogComponent::kServer, "this member was removed from the replication group",
        {{"answered_by", answered_by}});
}

// How long a peer has for one append: a disk sync, and a slow link for a
// large entry. Heartbeats go on meanwhile on the second connection.
std::chrono::milliseconds AppendTime(const ElectionRequest& request) {
    if (request.transfer) return kReplicationAnswerTime;
    if (request.entries.empty()) return 4 * kReplicationHeartbeat;
    std::size_t bytes = 0U;
    for (const auto& entry : request.entries) bytes += entry.payload.size();
    return 10 * kReplicationHeartbeat + std::chrono::milliseconds(bytes / 1024U);
}

// Whether the greeting is that of `destination` and it takes part in elections.
bool SamePeer(const ChunkReplyMap& greeting, const ReplicationMembership& membership, const MemberRecord& destination) {
    return Field(greeting, "state", '$') == "bootstrapped" &&
        Field(greeting, "group_id", '$') == StoreIdHex(membership.group) &&
        Field(greeting, "identity", '$') == StoreIdHex(destination.identity) &&
        Field(greeting, "genesis", '$') == ReplicationDigestHex(membership.genesis) &&
        Field(greeting, "elections_fenced", '#') == "f";
}

// Admits a connection to `destination` and returns its greeting.
ChunkReplyMap GreetElectionPeer(ChunkConnection& peer, const ReplicationGroup& group, const MemberRecord& destination,
    Clock::time_point deadline, std::stop_token stop) {
    const auto hello = PeerHelloStatement(*group.membership, group.election->Self());
    auto greeting = QueryPeer(peer, hello, deadline, stop);
    if (!SamePeer(greeting, *group.membership, destination) || !ParseEpochHex(Field(greeting, "instance_id", '$')))
        throw std::runtime_error("election peer identity or admission mismatch");
    return greeting;
}

// Offers an index to a member and asks how far it is. The answer never waits for
// the build.
IndexReport AskForIndex(ChunkConnection& peer, const std::string& instance, const IndexOffer& offer,
    Clock::time_point deadline, std::stop_token stop) {
    try {
        return ReadIndexReport(QueryPeer(peer, IndexOfferStatement(instance, offer), deadline, std::move(stop)));
    } catch (const ServerReplyError& refused) {
        // Otherwise the group took it out, or its server had no room for this
        // statement. The next connection asks again.
        if (auto report = ReadIndexRefusal(refused.reply())) return std::move(*report);
        throw;
    }
}

// The second connection of a leader with synchronous writes. The first one
// carries one statement at a time, so a large append would silence it. It also
// offers the indexes that the leader builds.
void RunPulse(std::stop_token stop, const ReplicationGroup& group, const MemberRecord& destination,
    const ChunkConnectionOptions& options) {
    auto& election = *group.election;
    auto& indexes = group.writes->Indexes();
    // The member can have left the group. A statement that waited for it looks
    // again.
    struct Forgotten {
        ReplicationIndexes& indexes;
        const MemberIdentity& member;
        ~Forgotten() { indexes.Forget(member); }
    };
    const Forgotten forgotten{indexes, destination.identity};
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
                if (const auto request = peer ? election.Pulse(destination.identity) : std::nullopt) {
                    const auto fields = QueryPeer(*peer, ReplicationRpcStatement(election.instance, *request), until, stop);
                    election.ObservePulse(destination.identity, *request, ParseReceipt(fields, *request));
                    if (group.writes) group.writes->ConfirmReads();
                } else if (peer && peer->Query("PING", until, stop) != "PONG") {
                    throw std::runtime_error("invalid peer heartbeat");
                }
                if (const auto offer = peer ? indexes.Offered() : nullptr)
                    indexes.Observe(destination.identity, *offer,
                        AskForIndex(*peer, election.instance, *offer, until, stop));
                WaitUntil(stop, start + kReplicationHeartbeat);
            }
        } catch (const std::exception&) {
            indexes.Forget(destination.identity);
            // The first connection reports a peer that is away.
            WaitUntil(stop, Clock::now() + 5 * kReplicationHeartbeat);
        }
    }
}

void RunPeer(std::stop_token stop, const ReplicationGroup& group, const MemberRecord& destination,
    const ChunkConnectionOptions& options) {
    auto& election = *group.election;
    bool disconnected = false;
    while (!stop.stop_requested() && election.Status().enabled) {
        // Whether the other side has proved that it knows the peer secret.
        bool proven = false;
        try {
#ifdef _WIN32
            const WinsockSession sockets;
#endif
            const auto deadline = Clock::now() + 5 * kReplicationHeartbeat;
            ChunkConnection peer(options, deadline, stop);
            proven = true;
            const auto greeting = GreetElectionPeer(peer, group, destination, deadline, stop);
            const auto& instance = Field(greeting, "instance_id", '$');
            const auto mode = greeting.find("sync_writes");
            const bool synchronous = mode != greeting.end() && mode->second.text == "t";
            const MemberVersions versions{Number(greeting, "entry_version"), Number(greeting, "known_features")};
            election.SetPeerInstance(destination.identity, instance, synchronous, versions);
            election.Observe(destination.identity, {}, {.term = Number(greeting, "term")});
            disconnected = false;
            while (!stop.stop_requested() && election.Status().enabled) {
                const auto start = Clock::now();
                if (const auto request = election.Request(destination.identity)) {
                    // The peer answers entries after its own log sync.
                    const auto until = start + AppendTime(*request);
                    const auto fields = QueryPeer(peer, ReplicationRpcStatement(election.instance, *request), until, stop);
                    const auto receipt = ParseReceipt(fields, *request);
                    election.Observe(destination.identity, *request, receipt);
                    if (group.writes) group.writes->ConfirmReads();
                    // Stream a retained suffix without a heartbeat delay per
                    // entry. A peer that took less has to apply some first.
                    const auto sent = request->previous.index + request->entries.size();
                    if ((!request->entries.empty() || request->snapshot) && receipt.accepted && receipt.index == sent) continue;
                } else if (peer.Query("PING", start + 4 * kReplicationHeartbeat, stop) != "PONG") {
                    throw std::runtime_error("invalid peer heartbeat");
                }
                if (election.synchronous())
                    election.WaitForPeerWork(destination.identity, start + kReplicationHeartbeat, stop);
                else
                    WaitUntil(stop, start + kReplicationHeartbeat);
            }
        } catch (const std::exception& error) {
            election.SetPeerInstance(destination.identity, {});
            // Whoever holds that endpoint can refuse the login. Only a member
            // can say that the group took this one out.
            const bool removed = proven && SaysRemoved(error);
            if (removed) NoteRemoved(election, destination.name);
            if (!stop.stop_requested() && !disconnected && !removed) {
                LogMessage(LogLevel::kWarn, LogComponent::kServer, "replication peer disconnected",
                    {{"member", destination.name}, {"error", error.what()}});
                disconnected = true;
            }
            // A removed member only has to keep its state until an operator
            // stops it.
            WaitUntil(stop, Clock::now() + (removed ? 25 : 1) * kReplicationHeartbeat);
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

// One authenticated source. The time limit covers the connection and the
// snapshot metadata together. Table pieces are independent of a connection,
// so each one gets it anew and can move to another connection.
class PeerSource {
  public:
    PeerSource(ChunkConnectionOptions options, ReplicationStatement hello, std::function<void(const ChunkReplyMap&)> check,
        std::stop_token stop)
        : options_(std::move(options)), hello_(std::move(hello)), check_(std::move(check)), stop_(std::move(stop)) {
        Connect();
    }

    ChunkReplyMap Query(std::string_view statement) {
        const ReplicationStatement request{std::string(statement), std::nullopt};
        pieces_ = pieces_ || statement.starts_with("REPLICATION FETCH TREE ");
        if (pieces_) deadline_ = Clock::now() + kSourceTimeout;
        for (;;) {
            try {
                auto reply = QueryPeer(session_->connection, request, deadline_, stop_);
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
                Connect();
            }
        }
    }

  private:
    void Connect() {
        session_.reset();
        answered_ = false;
        deadline_ = Clock::now() + kSourceTimeout;
        session_ = std::make_unique<PeerSession>(options_, deadline_, stop_);
        check_(QueryPeer(session_->connection, hello_, deadline_, stop_));
    }

    const ChunkConnectionOptions options_;
    const ReplicationStatement hello_;
    const std::function<void(const ChunkReplyMap&)> check_;
    const std::stop_token stop_;
    std::unique_ptr<PeerSession> session_{};
    Clock::time_point deadline_{};
    bool pieces_ = false;
    bool answered_ = false;
};

ChunkConnectionOptions PeerOptions(const std::string& endpoint, const ReplicationPeerCredentials& credentials,
    std::size_t max_reply_bytes) {
    auto uri = ParseConnectionUri(endpoint);
    uri.user = cql::kPeerLogin;
    return {.uri = std::move(uri), .password = [secret = credentials.secret] { return secret->Sent(); },
        .tls_ca_file = credentials.ca_file, .channel_binding = true, .max_reply_bytes = max_reply_bytes,
        .bound_resolution = true};
}

// Keeps the connections to every other member. Runs until the stop, because a
// change of the members can end and start some at any time.
void RunPeers(std::stop_token stop, const ReplicationGroup& group, const ReplicationPeerCredentials& credentials) {
    auto& election = *group.election;
    struct Worker {
        std::uint64_t since = 0U;
        std::vector<std::jthread> threads{};
    };
    std::map<MemberIdentity, Worker> workers;
    auto peers = election.Peers();
    while (!stop.stop_requested()) {
        // A member can leave and come back between two looks. Its new entry
        // knows nothing of the old connection.
        std::erase_if(workers, [&](const auto& worker) {
            return std::ranges::none_of(peers.members, [&](const ElectionPeer& peer) {
                return peer.record.identity == worker.first && peer.since == worker.second.since;
            });
        });
        try {
            for (const auto& [peer, since] : peers.members) {
                if (workers.contains(peer.identity)) continue;
                const auto options = PeerOptions(peer.endpoint, credentials, kMaxControlReplyBytes);
                std::vector<std::jthread> threads;
                if (election.synchronous())
                    threads.emplace_back([&group, peer = peer, options](std::stop_token token) {
                        RunPulse(std::move(token), group, peer, options);
                    });
                threads.emplace_back([&group, peer = peer, options](std::stop_token token) {
                    RunPeer(std::move(token), group, peer, options);
                });
                auto& worker = workers[peer.identity];
                worker.since = since;
                worker.threads = std::move(threads);
            }
        } catch (const std::system_error& error) {
            // The system has no thread for it now.
            LogMessage(LogLevel::kError, LogComponent::kServer, "a connection to a replication peer did not start",
                {{"error", error.what()}});
            WaitUntil(stop, Clock::now() + kSourceTimeout);
            continue;
        }
        peers = election.WaitForPeers(peers.version, stop);
    }
    // All at once, so that the end takes one connection timeout at most.
    for (auto& worker : workers)
        for (auto& thread : worker.second.threads) thread.request_stop();
}

// A member without its first copy knows nobody until another one connects to it.
// If a server with a new disk has taken its member ID meanwhile, nobody ever does.
// So it asks by itself, less and less often, because each time is a login there.
void AskForPlace(std::stop_token stop, const ReplicationGroup& group, const ReplicationPeerCredentials& credentials,
    const std::vector<std::string>& endpoints) {
    constexpr std::chrono::milliseconds kLongestPause{60000};
    auto& election = *group.election;
    auto pause = 10 * kReplicationHeartbeat;
    while (group.joining.load() && election.Status().enabled) {
        WaitUntil(stop, Clock::now() + pause);
        if (stop.stop_requested()) return;
        // The connections to those that found it tell the same.
        if (!election.Peers().members.empty()) continue;
        pause = std::min(2 * pause, kLongestPause);
        for (const auto& endpoint : endpoints) {
            // Only a server that knows the peer secret can say so.
            bool proven = false;
            try {
#ifdef _WIN32
                const WinsockSession sockets;
#endif
                const auto deadline = Clock::now() + kProbeTimeout;
                ChunkConnection peer(PeerOptions(endpoint, credentials, kMaxControlReplyBytes), deadline, stop);
                proven = true;
                (void)QueryPeer(peer, PeerHelloStatement(*group.membership, election.Self()), deadline, stop);
            } catch (const std::exception& error) {
                // One that is away, waits or is in another group knows nothing
                // about this member. The next one can.
                if (!proven || !SaysRemoved(error)) continue;
                NoteRemoved(election, endpoint);
                return;
            }
        }
    }
}

// Fetch the leader's directory when appends cannot bring this member up to
// date. The control connections continue on their own sessions meanwhile.
void RunDirectoryInstalls(std::stop_token stop, const ReplicationGroup& group,
    const ReplicationPeerCredentials& credentials, const std::filesystem::path& root,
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
        const auto leader = election.Member(wanted->leader);
        const auto name = leader ? leader->name : StoreIdHex(wanted->leader);
        try {
#ifdef _WIN32
            const WinsockSession sockets;
#endif
            if (!leader) Refuse("the leader is no member of the group any more");
            PeerSource source(PeerOptions(leader->endpoint, credentials, kReplicationPieceBytes + kMaxControlReplyBytes),
                PeerHelloStatement(membership, election.Self()),
                [&](const ChunkReplyMap& greeting) {
                    if (!SamePeer(greeting, membership, *leader))
                        Refuse("the leader's identity or admission differs from the local log");
                }, stop);
            const ReplicationQuery query = [&](std::string_view statement) { return source.Query(statement); };
            auto observed = wanted->position.index;
            auto snapshot = ReceiveReplicationSnapshot(membership, query, wanted->term, observed);
            install(*wanted, snapshot, [&](const ReplicationTree& tree, const TableNamespace& names) {
                StageTreeFromPeer(root, query, tree, names);
            });
            LogMessage(LogLevel::kInfo, LogComponent::kRecovery, "installed the leader's directory",
                {{"leader", name}, {"index", std::to_string(snapshot.boundary.entry.position.index)}});
            pause = kFirstRetry;
            reported.clear();
        } catch (const ChunkConnectionStopped&) {
            return;
        } catch (const ReplicationCopyPending&) {
            WaitUntil(stop, Clock::now() + 5 * kReplicationHeartbeat);
        } catch (const std::exception& error) {
            group.snapshots_failed.fetch_add(1U, std::memory_order_relaxed);
            const bool fenced = group.RecoveryRequired();
            if (fenced || reported != error.what()) {
                reported = error.what();
                LogMessage(LogLevel::kError, LogComponent::kRecovery,
                    fenced ? "replication publication failed; restart to recover the local cut"
                           : "directory transfer from the leader failed; serving the previous cut and retrying",
                    {{"leader", name}, {"error", reported}});
            }
            if (fenced) return;
            WaitUntil(stop, Clock::now() + pause);
            pause = std::min(pause * 2, kLongestRetry);
        }
    }
}

}  // namespace

struct ReplicationPeerClient::Line {
    std::mutex mutex{};
    std::unique_ptr<PeerSession> session{};
    // Of the last refused login.
    std::string refusal{};
    std::chrono::milliseconds pause{0};
    Clock::time_point retry{};
};

ReplicationPeerClient::ReplicationPeerClient(ReplicationPeerCredentials credentials)
    : credentials_(std::move(credentials)) {}

ReplicationPeerClient::~ReplicationPeerClient() = default;

ReplicationPeerClient::Line& ReplicationPeerClient::Open(const std::string& endpoint) {
    const std::lock_guard lock(mutex_);
    auto& line = lines_[endpoint];
    if (!line) line = std::make_unique<Line>();
    return *line;
}

ChunkReplyMap ReplicationPeerClient::Query(Line& line, const std::string& endpoint,
    const ReplicationStatement& statement, std::stop_token stop) {
    constexpr std::chrono::milliseconds kFirstPause{1000};
    constexpr std::chrono::milliseconds kLongestPause{16000};
    const std::lock_guard lock(line.mutex);
    if (line.session) {
        try {
            return QueryPeer(line.session->connection, statement, Clock::now() + kProbeTimeout, stop);
        } catch (const ServerReplyError&) {
            throw;  // An answer. The connection goes on.
        } catch (const ChunkConnectionStopped&) {
            throw;
        } catch (const std::runtime_error&) {
            // The other server ended it since the last question, for example with a
            // restart. A new connection says how it is now.
            line.session.reset();
        }
    }
    if (Clock::now() < line.retry) throw std::runtime_error(line.refusal);
    const auto deadline = Clock::now() + kProbeTimeout;
    try {
        // An admission has the directory manifest, which can be larger than any
        // other control reply.
        line.session = std::make_unique<PeerSession>(
            PeerOptions(endpoint, credentials_, kReplicationPieceBytes + kMaxControlReplyBytes), deadline, stop);
    } catch (const ServerReplyError& error) {
        line.pause = std::clamp(2 * line.pause, kFirstPause, kLongestPause);
        line.retry = Clock::now() + line.pause;
        line.refusal = error.what();
        throw std::runtime_error(line.refusal);
    }
    line.pause = std::chrono::milliseconds(0);
    try {
        return QueryPeer(line.session->connection, statement, deadline, stop);
    } catch (const ServerReplyError&) {
        throw;
    } catch (const std::runtime_error&) {
        line.session.reset();
        throw;
    }
}

ReplicationProbeAnswer ReplicationPeerClient::Probe(const std::string& endpoint, std::stop_token stop) {
    try {
        const ReplicationStatement probe{"REPLICATION PROBE", std::nullopt};
        return ReadProbeReply(endpoint, Query(Open(endpoint), endpoint, probe, std::move(stop)));
    } catch (const std::exception& error) {
        ReplicationProbeAnswer answer;
        answer.endpoint = endpoint;
        answer.failure = error.what();
        return answer;
    }
}

ReplicationJoinAnswer ReplicationPeerClient::Join(const std::string& endpoint, const ReplicationJoinRequest& request,
    std::stop_token stop) {
    const auto failed = [](ReplicationJoinAnswer::State state, const std::exception& error) {
        ReplicationJoinAnswer answer;
        answer.state = state;
        answer.detail = error.what();
        return answer;
    };
    try {
        return ReadJoinReply(Query(Open(endpoint), endpoint, ReplicationJoinStatement(request), std::move(stop)));
    } catch (const ServerReplyError& error) {
        return failed(ReplicationJoinAnswer::State::kRefused, error);
    } catch (const std::exception& error) {
        return failed(ReplicationJoinAnswer::State::kFailed, error);
    }
}

std::vector<std::jthread> StartElectionWorkers(const ReplicationGroup& group,
    const ReplicationPeerCredentials& credentials, const std::filesystem::path& root, ElectionDirectoryInstall install,
    std::vector<std::string> peers) {
    // Before any thread, which could not report it.
    if (!credentials.secret) throw std::invalid_argument("the members of a group need a peer secret");
    std::vector<std::jthread> workers;
    workers.emplace_back([&group, credentials](std::stop_token stop) { RunPeers(std::move(stop), group, credentials); });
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
    if (group.joining.load()) {
        // The one that admitted it can be gone by now, and the flags can be.
        std::erase_if(peers, [&](const std::string& peer) {
            return EndpointKey(peer) == EndpointKey(group.membership->endpoint);
        });
        if (std::ranges::find(peers, group.membership->admitted_by) == peers.end())
            peers.push_back(group.membership->admitted_by);
        workers.emplace_back([&group, credentials, peers = std::move(peers)](std::stop_token stop) {
            AskForPlace(std::move(stop), group, credentials, peers);
        });
    }
    return workers;
}

}  // namespace chunkdb
