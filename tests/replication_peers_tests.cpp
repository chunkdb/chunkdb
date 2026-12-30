// How the members of a replication group know each other: the secret that they
// share, and a member that the log of another one does not name yet.

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "audit_log.hpp"
#include "checkpoint.hpp"
#include "chunkdb/logging.hpp"
#include "cql.hpp"
#include "crypto.hpp"
#include "feature_flags.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_members.hpp"
#include "replication_peer_secret.hpp"
#include "replication_write_entry.hpp"
#include "scram.hpp"
#include "user_registry.hpp"
#include "users.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using Introduction = ReplicationElection::Introduction;

constexpr std::string_view kSecret = "a-secret-of-this-group";
constexpr std::string_view kNext = "the-next-secret-of-it";

void WriteSecret(const std::filesystem::path& path, const std::string& content) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out << content;
    out.close();
    assert(out);
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
}

std::string Lines(std::string_view first, std::string_view second = {}) {
    std::string content(first);
    content += '\n';
    if (!second.empty()) content.append(second).push_back('\n');
    return content;
}

bool Proves(const scram::Verifier& verifier, std::string_view secret) {
    return scram::MakeVerifier(secret, verifier.salt, verifier.iterations) == verifier;
}

// Collects the lines of the server log.
class CapturedLog {
  public:
    CapturedLog() { SetLogSinkForTests([this](const std::string& line) { lines_.push_back(line); }); }
    ~CapturedLog() { ResetLogSinkForTests(); }
    CapturedLog(const CapturedLog&) = delete;
    CapturedLog& operator=(const CapturedLog&) = delete;
    [[nodiscard]] std::size_t Count(std::string_view part) const {
        return static_cast<std::size_t>(std::ranges::count_if(lines_,
            [&](const std::string& line) { return line.find(part) != std::string::npos; }));
    }

  private:
    std::vector<std::string> lines_{};
};

void TheSecretIsReadAtEachLogin() {
    const test::ScopedTempDir temp{"chunkdb-peer-secret"};
    const auto path = temp.path() / "secret";
    const auto refused = [&](const std::string& content, std::string_view detail) {
        WriteSecret(path, content);
        std::string reason;
        try {
            const PeerSecret bad(path.string());
        } catch (const std::invalid_argument& error) {
            reason = error.what();
        }
        ExpectPart(reason, detail);
    };
    refused("", "has an empty first line");
    refused("fifteen-bytes..\n", "has a line of fewer than 16 bytes");
    refused(Lines(kSecret, "short"), "has a line of fewer than 16 bytes");

    WriteSecret(path, Lines(kSecret) + "\n");
    const PeerSecret secret(path.string());
    const auto alone = secret.Accepted();
    assert(secret.Sent() == kSecret && alone.size() == 1U && Proves(alone.front(), kSecret));
    WriteSecret(path, Lines(kNext, kSecret));
    const auto both = secret.Accepted();
    assert(secret.Sent() == kNext && both.size() == 2U && both.back() == alone.front() && Proves(both.front(), kNext));

    // The members retry all the time, so one cause gives one line.
    const CapturedLog log;
    std::filesystem::remove(path);
    for (unsigned int i = 0U; i < 3U; ++i) assert(secret.Accepted().empty());
    assert(log.Count("the peer secret cannot be read") == 1U && Throws([&] { (void)secret.Sent(); }));
    WriteSecret(path, Lines(kNext));
    assert(secret.Accepted().size() == 1U && secret.Accepted().front() == both.front());
    WriteSecret(path, "short\n");
    assert(secret.Accepted().empty() && log.Count("the peer secret cannot be read") == 2U);
}

// The last reply of a login on a connection of its own.
std::string LogIn(CommandEngine& engine, SessionState& session, const std::string& name, std::string_view password,
    bool bound = true) {
    session.remote_address = "10.0.0.7";
    session.channel_bindings.tls = true;
    session.channel_bindings.tls_exporter.assign(32U, 0x42U);
    const auto login = scram::StartClientLogin(name, scram::NewNonce(), bound ? "tls-exporter" : "");
    const Parameters first{login.first};
    const auto challenge = engine.Execute(session, "HELLO 3 USER " + name + " $1\r\n", first);
    constexpr std::string_view kChallenge = "+SCRAM ";
    if (!challenge.starts_with(kChallenge)) return challenge;
    const auto answer = scram::FinishClientLogin(login, password,
        std::string_view(challenge).substr(kChallenge.size(), challenge.size() - kChallenge.size() - 2U),
        bound ? std::span<const std::uint8_t>(session.channel_bindings.tls_exporter) : std::span<const std::uint8_t>{});
    const Parameters last{answer.message};
    return engine.Execute(session, "AUTH $1\r\n", last);
}

std::string PeerLogin(CommandEngine& engine, std::string_view secret) {
    SessionState session;
    auto reply = LogIn(engine, session, std::string(cql::kPeerLogin), secret);
    assert(session.greeted == session.peer_login);
    return reply;
}

void AMemberIsNoUser() {
    Cluster group;
    const auto path = group.temp.path() / "secret";
    const auto audit = group.temp.path() / "audit.log";
    WriteSecret(path, Lines(kSecret));
    EngineConfig config;
    config.users = std::make_shared<UserRegistry>(group.Path(0U), std::nullopt, std::array<std::uint8_t, 32>{}, true);
    config.peer_secret = std::make_shared<const PeerSecret>(path.string());
    config.max_auth_failures_per_ip = 2U;
    config.auth_failure_delay_ms = 0U;
    config.audit = std::make_shared<AuditLog>(audit);
    {
        CommandEngine engine(config, group.catalogs[0]);
        SessionState member;
        assert(LogIn(engine, member, std::string(cql::kPeerLogin), kSecret).starts_with('%'));
        assert(member.peer_login && CommandEngine::PeerConnection(member) && !member.user_ticket);
        assert(engine.Execute(member, "PING\r\n") == "+PONG\r\n");
        // It has no rights at all, whatever the statement needs.
        for (const auto* line : {"SHOW TABLES", "SHOW USERS", "SHOW REPLICATION GROUP", "GET BLOCK 0 0 FROM t",
                 "SET BLOCK 0 0 IN t n = 5", "BACKUP TO 'copy'", "ALTER REPLICATION GROUP REMOVE MEMBER 'b'"})
            ExpectPart(engine.Execute(member, std::string(line) + "\r\n"), "reason=peer_connection");
        const auto planned = engine.PlanPayload(member, "SET BLOCK 0 0 IN t n = $1\r\n");
        assert(planned.plan == CommandEngine::PayloadPlan::kDiscard);
        ExpectPart(planned.reject_response, "reason=peer_connection");
        ExpectPart(engine.Execute(member, "REPLICATION VOTE 'x' 1 0 0 'x'\r\n"), "reason=peer_required");

        const auto hello = PeerHelloStatement(group.Group(1U).membership, group[1].Self());
        const Parameters record{std::string(hello.parameter->begin(), hello.parameter->end())};
        SessionState admin;
        assert(LogIn(engine, admin, "admin", "secret").starts_with('%') && !admin.peer_login);
        const auto users = engine.Execute(admin, "SHOW USERS\r\n");
        assert(users.starts_with('*') && users.find(cql::kPeerLogin) == std::string::npos);
        ExpectPart(engine.Execute(admin, hello.line + "\r\n", record), "reason=peer_required");
        const auto greeting = engine.Execute(member, hello.line + "\r\n", record);
        ExpectPart(greeting, "$13\r\nentry_version\r\n:" + std::to_string(kReplicationEntryVersion) + "\r\n");
        ExpectPart(greeting, "$14\r\nknown_features\r\n:" + std::to_string(kKnownFeatures.incompat) + "\r\n");

        // A login that nothing ties to its connection could be passed on.
        SessionState unbound;
        ExpectPart(LogIn(engine, unbound, std::string(cql::kPeerLogin), kSecret, false), "reason=channel_binding");
        // One failure stays below the limit of two, because a login follows it.
        for (unsigned int i = 0U; i < 3U; ++i) {
            ExpectPart(PeerLogin(engine, kNext), "does not accept the peer secret");
            assert(PeerLogin(engine, kSecret).starts_with('%'));
        }

        // The new secret in steps. The first connection stays open.
        WriteSecret(path, Lines(kSecret, kNext));
        assert(PeerLogin(engine, kSecret).starts_with('%') && PeerLogin(engine, kNext).starts_with('%'));
        WriteSecret(path, Lines(kNext));
        ExpectPart(PeerLogin(engine, kSecret), "does not accept the peer secret");
        assert(PeerLogin(engine, kNext).starts_with('%'));
        assert(engine.Execute(member, "PING\r\n") == "+PONG\r\n");
        std::filesystem::remove(path);
        ExpectPart(PeerLogin(engine, kNext), "INTERNAL reason=peer_secret");
    }
    // A server that is in no group has no secret. The others dial it all the
    // time, which must not ban the users behind their address.
    config.peer_secret.reset();
    config.audit.reset();
    CommandEngine other(config, group.catalogs[0]);
    for (std::size_t i = 0U; i <= config.max_auth_failures_per_ip; ++i)
        ExpectPart(PeerLogin(other, kNext), "ERR INVALID_ARGUMENT reason=replication_fenced");
    SessionState user;
    assert(LogIn(other, user, "admin", "secret").starts_with('%'));

    std::ifstream in(audit);
    const std::string events{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
    ExpectPart(events, "\"chunkdb.peer\"");
    ExpectPart(events, "wrong_password");
    assert(events.find("invalid_user_name") == std::string::npos && events.find("unknown_user") == std::string::npos);
}

// The leader of another group of the cluster has a secret and a name of its own.
void AnotherGroupIsNoUser() {
    Cluster group;
    const auto path = group.temp.path() / "secret";
    const auto cluster = group.temp.path() / "cluster-secret";
    WriteSecret(path, Lines(kSecret));
    WriteSecret(cluster, Lines(kNext));
    EngineConfig config;
    config.users = std::make_shared<UserRegistry>(group.Path(0U), std::nullopt, std::array<std::uint8_t, 32>{}, true);
    config.peer_secret = std::make_shared<const PeerSecret>(path.string());
    config.cluster_secret = std::make_shared<const PeerSecret>(cluster.string(), PeerSecret::Kind::kCluster);
    config.auth_failure_delay_ms = 0U;
    assert(!config.cluster_secret->SharesLineWith(*config.peer_secret));
    WriteSecret(cluster, Lines("one-more-secret-of-it", kSecret));
    assert(config.cluster_secret->SharesLineWith(*config.peer_secret));
    WriteSecret(cluster, Lines(kNext));

    const std::string name(cql::kClusterLogin);
    CommandEngine engine(config, group.catalogs[0]);
    SessionState other;
    assert(LogIn(engine, other, name, kNext).starts_with('%'));
    assert(other.cluster_login && !other.peer_login && CommandEngine::ClusterConnection(other) && !CommandEngine::PeerConnection(other));
    assert(engine.Execute(other, "PING\r\n") == "+PONG\r\n");
    const auto probe = engine.Execute(other, "CLUSTER PROBE\r\n");
    ExpectPart(probe, "$8\r\ngroup_id\r\n$32\r\n" + StoreIdHex(group.Group(0U).membership.group) + "\r\n");
    ExpectPart(probe, "$5\r\nleads\r\n#f\r\n");
    for (const auto* line : {"SHOW TABLES", "SHOW CLUSTER", "SHOW REPLICATION GROUP", "GET BLOCK 0 0 FROM t", "SET BLOCK 0 0 IN t n = 5",
             "REPLICATION PROBE", "BACKUP TO 'copy'"})
        ExpectPart(engine.Execute(other, std::string(line) + "\r\n"), "reason=peer_connection");

    // Neither a member nor a user takes the place of another group.
    SessionState member;
    assert(LogIn(engine, member, std::string(cql::kPeerLogin), kSecret).starts_with('%'));
    ExpectPart(engine.Execute(member, "CLUSTER PROBE\r\n"), "reason=peer_connection");
    SessionState admin;
    assert(LogIn(engine, admin, "admin", "secret").starts_with('%'));
    ExpectPart(engine.Execute(admin, "CLUSTER PROBE\r\n"), "AUTH_FAILED reason=cluster_required");
    const auto refused = [&](CommandEngine& at, const std::string& user, std::string_view secret, bool bound, std::string_view part) {
        SessionState session;
        ExpectPart(LogIn(at, session, user, secret, bound), part);
        assert(!session.greeted && !session.cluster_login && !session.peer_login);
    };
    refused(engine, name, kSecret, true, "does not accept the cluster secret");
    refused(engine, std::string(cql::kPeerLogin), kNext, true, "does not accept the peer secret");
    refused(engine, name, kNext, false, "reason=channel_binding");
    std::filesystem::remove(cluster);
    refused(engine, name, kNext, true, "INTERNAL reason=cluster_secret");
    config.cluster_secret.reset();
    CommandEngine without(config, group.catalogs[1]);
    refused(without, name, kNext, true, "INVALID_ARGUMENT reason=no_cluster_secret");
}

// A member of the group that only its later log entries name.
MemberRecord Newcomer(std::uint8_t last, std::uint64_t admitted) {
    MemberRecord member;
    member.identity.fill(0xffU);
    member.identity.back() = last;
    member.voter = true;
    member.admitted = admitted;
    member.name = "e";
    member.endpoint = "chunks://e.example:4242/";
    return member;
}

// An election record that fits the catalog of the directory.
DirectoryLogEntry Record(const std::filesystem::path& root, DirectoryLogPosition position, MembersEntry::Kind kind,
    const GroupMembers& members) {
    MembersEntry record;
    record.kind = kind;
    record.users = crypto::Sha256Of(ReadUsersFileImage(root).value());
    record.catalog = crypto::Sha256Of(EncodeCatalogRevision(ReadCatalogRevision(root).value()));
    record.members = members;
    return {position, EncodeMembersEntry(record)};
}

const ElectionPeer* Find(const ElectionPeers& peers, const MemberIdentity& identity) {
    const auto found = std::ranges::find_if(peers.members,
        [&](const ElectionPeer& peer) { return peer.record.identity == identity; });
    return found == peers.members.end() ? nullptr : &*found;
}

// E got its vote in entries that B lacks. B is needed to elect it, and then
// takes those entries from it.
void AVoterElectsAMemberItsLogDoesNotName() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    auto& voter = group[1];
    const auto before = voter.Status();
    const auto last = before.last;
    const auto beat = group[0].Request(Id("b")).value();
    assert(beat.entries.empty() && beat.previous == last && before.committed == last);
    const auto candidate = Newcomer(1U, last.index + 1U);
    const ElectionRequest vote{.vote = true, .term = last.term + 1U, .previous = {last.term, last.index + 3U}};

    // The secret alone is not enough: the member says who it is first.
    voter.SetPeerInstance(candidate.identity, "e");
    assert(!voter.Receive(candidate.identity, "e", vote).accepted && voter.Status().state.term == last.term);
    const auto peers = voter.Peers();
    assert(voter.Introduce(candidate) == Introduction::kMember && voter.Introduce(candidate) == Introduction::kMember);
    const auto introduced = voter.Peers();
    assert(introduced.version != peers.version && introduced.members.size() == 3U);
    assert(Find(introduced, candidate.identity)->record == candidate);
    auto moved = candidate;
    moved.endpoint = "chunks://elsewhere.example:4242/";
    assert(voter.Introduce(moved) == Introduction::kMismatch);
    // It is a peer here, and no member of the group.
    assert(*voter.Status().members == *before.members);
    // The vote needs the process that B sees at that endpoint.
    assert(!voter.Receive(candidate.identity, "e", vote).accepted && voter.Status().state.term == last.term);
    voter.SetPeerInstance(candidate.identity, "e");
    assert(voter.Receive(candidate.identity, "e", vote).accepted);
    assert(voter.Status().voted_for == "e" && voter.Status().state.term == last.term + 1U);

    const auto root = group.Path(1U);
    auto members = *before.members;
    std::vector<DirectoryLogEntry> entries;
    const auto add = [&](std::uint64_t term, MembersEntry::Kind kind) {
        entries.push_back(Record(root, {term, last.index + entries.size() + 1U}, kind, members));
    };
    auto learner = candidate;
    learner.voter = false;
    members.index = last.index + 1U;
    members.members.push_back(learner);
    add(last.term, MembersEntry::Kind::kLearners);
    members.index = last.index + 2U;
    for (auto& member : members.members) member.incoming = true;
    add(last.term, MembersEntry::Kind::kJoint);
    members = members.Final(last.index + 3U);
    add(last.term, MembersEntry::Kind::kFinal);
    add(last.term + 1U, MembersEntry::Kind::kTermStart);
    ElectionRequest append{.term = last.term + 1U, .previous = last, .prefix = beat.prefix,
        .commit = last.index + 3U, .entries = entries};
    const auto reply = voter.Receive(candidate.identity, "e", append);
    assert(reply.accepted && reply.index == last.index + 4U);
    const auto after = voter.Status();
    assert(after.leader == "e" && after.leader_endpoint == candidate.endpoint && *after.members == members);
    // The log names it now. The connection to it goes on.
    assert(voter.Member(candidate.identity) == *members.Find(candidate.identity));
    const auto named = voter.Peers();
    assert(named.members.size() == 3U);
    assert(Find(named, candidate.identity)->since == Find(introduced, candidate.identity)->since);
}

void AnIntroductionCountsInNoQuorum() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    auto& leader = group[0];
    const auto committed = leader.Status().committed.index;
    const auto stranger = Newcomer(1U, committed + 1U);
    assert(leader.Introduce(stranger) == Introduction::kMember);
    leader.SetPeerInstance(stranger.identity, "e");
    const auto status = leader.Status();
    assert(status.peers.size() == 2U && status.failures_tolerated == 0U && leader.Peers().members.size() == 3U);
    assert(!leader.Request(stranger.identity) && !leader.Pulse(stranger.identity));
    // Its greeting cannot end a term, because it may have left the group since.
    leader.Observe(stranger.identity, {}, {.term = 99U});
    assert(leader.Status().role == "leader" && leader.Status().state.term < 99U);
    // As a candidate it does not ask for that vote either, and takes none.
    auto& voter = group[1];
    assert(voter.Introduce(stranger) == Introduction::kMember);
    voter.SetPeerInstance(stranger.identity, "e");
    group.now = std::max(group.now, voter.Status().deadline);
    voter.Tick();
    assert(voter.Status().role == "candidate" && !voter.Request(stranger.identity));
    const auto asked = voter.Request(Id("c")).value();
    const ElectionReply granted{.term = asked.term, .accepted = true, .index = asked.previous.index,
        .prefix = asked.prefix};
    voter.Observe(stranger.identity, asked, granted);
    assert(voter.Status().role == "candidate");
    voter.Observe(Id("c"), asked, granted);
    assert(voter.Status().role == "leader");
}

// The committed log decides once it reaches the admission.
void AnIntroductionEndsWithTheCommittedLog() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    auto& leader = group[0];
    const auto next = leader.Status().committed.index + 1U;
    for (std::size_t i = 0U; i < kMaxGroupMembers; ++i)
        assert(leader.Introduce(Newcomer(static_cast<std::uint8_t>(i), next)) == Introduction::kMember);
    const auto late = Newcomer(static_cast<std::uint8_t>(kMaxGroupMembers), next);
    assert(leader.Introduce(late) == Introduction::kFull);
    assert(leader.Introduce(leader.Member(Id("b")).value()) == Introduction::kMember);

    Session peer(group.catalogs[0]);
    peer.state.peer_login = true;
    const auto greet = [&](const MemberRecord& member) {
        const auto hello = PeerHelloStatement(group.Group(0U).membership, member);
        const Parameters record{std::string(hello.parameter->begin(), hello.parameter->end())};
        return peer.Run(hello.line, record);
    };
    ExpectPart(greet(late), "ERR BUSY reason=peer_introductions");
    Session writer(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN t n = 5"));
    assert(leader.Status().committed.index >= next && leader.Peers().members.size() == 2U);
    assert(!leader.Member(late.identity) && leader.Introduce(late) == Introduction::kRemoved);
    ExpectPart(greet(late), "ERR AUTH_FAILED reason=member_removed");
    assert(!peer.state.replication_peer);

    // Entries can take a member out of the log again after its greeting. Its
    // next message introduces it anew.
    const auto returned = Newcomer(1U, leader.Status().committed.index + 1U);
    peer.state.replication_peer = std::make_shared<const MemberRecord>(returned);
    const ElectionRequest vote{.vote = true, .term = 1U};
    ExpectPart(peer.Run(ReplicationRpcStatement("e", vote).line), "$7\r\ngranted\r\n#f\r\n");
    assert(leader.Member(returned.identity) == returned);
}

// Nothing is committed in a new group, but its founder is known. Nobody else can
// claim to have been there from the start.
void AStrangerIsNoFounder() {
    const test::ScopedTempDir temp{"chunkdb-founder"};
    CatalogConfig config;
    config.data_dir = temp.path() / "a";
    {
        const TableCatalog standalone(config);
        const auto verifier = scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations);
        const UserRegistry users(config.data_dir, std::make_pair(std::string("admin"), verifier),
            std::array<std::uint8_t, 32>{});
    }
    SealReplicationGroup(config.data_dir, "a", "chunks://a.example:4242/");
    ElectionClock::time_point now{};
    ReplicationOptions options;
    options.election.now = [&now] { return now; };
    config.replication = std::make_shared<const ReplicationOptions>(std::move(options));
    const TableCatalog catalog(config);
    auto& founder = *catalog.replication_group()->election;
    const auto stranger = Newcomer(1U, 1U);
    const auto before = founder.Peers();
    assert(founder.Status().committed.index == 0U && before.members.empty());
    assert(founder.Introduce(stranger) == Introduction::kMismatch);
    assert(founder.Peers().version == before.version && !founder.Member(stranger.identity));
    founder.SetPeerInstance(stranger.identity, "e");
    const ElectionRequest vote{.vote = true, .term = 1U};
    assert(!founder.Receive(stranger.identity, "e", vote).accepted && founder.Status().state.term == 0U);
    assert(founder.Introduce(founder.Self()) == Introduction::kMember);
    // A later admission can still be on its way.
    assert(founder.Introduce(Newcomer(2U, 2U)) == Introduction::kMember);
    // Now the log names every member that was there from the start.
    now = founder.Status().deadline;
    founder.Tick();
    while (founder.SyncLog()) {}
    assert(founder.Status().committed.index == 1U);
    assert(founder.Introduce(stranger) == Introduction::kRemoved);
}

// A connection from before the removal stays open, and serves nothing more.
void ARemovedMemberGetsNoDirectory() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const auto term = group[0].Status().state.term;
    const std::array<std::string, 2U> requests{"REPLICATION FETCH TREE '" + std::string(64U, '0') + "'\r\n",
        "REPLICATION FETCH SNAPSHOT " + std::to_string(term) + " 0\r\n"};
    PeerSession removed(group, 0U);
    PeerSession kept(group, 0U, 1U);
    for (const auto& request : requests) assert(removed.engine.Execute(removed.session, request).starts_with('%'));
    const auto change = group[0].Propose(term, false, "c");
    assert(change.refusal.empty());
    for (unsigned int i = 0U; i < 6U; ++i) {
        (void)group[0].SyncLog();
        (void)group.Deliver(0U, 1U);
        (void)group.Writes(0U).Step();
    }
    assert(group[0].Result(change, false).empty());
    for (const auto& request : requests) {
        ExpectPart(removed.engine.Execute(removed.session, request), "ERR AUTH_FAILED reason=member_removed");
        assert(kept.engine.Execute(kept.session, request).starts_with('%'));
    }
}

// A leader uses a new kind of entry only if no voter can refuse it.
void EveryVoterReportsItsVersion() {
    Cluster group;
    group.Elect(0U, 1U);
    auto& leader = group[0];
    const auto report = [&](std::size_t member, MemberVersions versions) {
        leader.SetPeerInstance(Id(group.names[member]), group[member].instance, versions);
    };
    for (const std::size_t member : {1U, 2U}) report(member, {});
    assert(!leader.EveryVoterKnows({.entry_version = 1U, .known_features = 0U}));
    report(1U, {.entry_version = 2U, .known_features = 7U});
    assert(!leader.EveryVoterKnows({.entry_version = 1U, .known_features = 0U}));
    report(2U, {.entry_version = 1U, .known_features = 3U});
    const MemberVersions common{.entry_version = 1U, .known_features = 3U};
    assert(leader.EveryVoterKnows(common));
    assert(!leader.EveryVoterKnows({.entry_version = 2U, .known_features = 0U}));
    assert(!leader.EveryVoterKnows({.entry_version = 1U, .known_features = 4U}));
    const auto lacking = leader.MembersWithout({.entry_version = 1U, .known_features = 4U});
    assert(lacking.size() == 1U && lacking.front() == "c");
    assert(leader.Introduce(Newcomer(1U, 100U)) == Introduction::kMember && leader.EveryVoterKnows(common));

    // What C said counts for this term. In the next one it can be another
    // program, so it has to say it again.
    leader.SetPeerInstance(Id("c"), {});
    assert(leader.EveryVoterKnows(common));
    group.now = std::max(group.now, leader.Status().deadline);
    leader.Tick();
    group.Drain(0U);
    group.Elect(0U, 1U);
    assert(!leader.EveryVoterKnows(common));
    report(2U, common);
    assert(leader.EveryVoterKnows(common));
}

}  // namespace

int main() {
    TheSecretIsReadAtEachLogin();
    AMemberIsNoUser();
    AnotherGroupIsNoUser();
    AVoterElectsAMemberItsLogDoesNotName();
    AnIntroductionCountsInNoQuorum();
    AnIntroductionEndsWithTheCommittedLog();
    AStrangerIsNoFounder();
    ARemovedMemberGetsNoDirectory();
    EveryVoterReportsItsVersion();
}
