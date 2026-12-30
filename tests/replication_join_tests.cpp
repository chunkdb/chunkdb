// How a server with an empty directory joins a replication group over the network:
// who may ask, what the leader puts into its log, what the directory of the joiner
// holds after every step and every crash, and its first copy.
//
// The leader is a group of one from CreateReplicationGroup. Messages, log syncs and
// application are explicit steps, and the clock stands still unless a test moves it.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <sstream>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "audit_log.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_owner_bootstrap.hpp"
#include "crypto.hpp"
#include "feature_flags.hpp"
#include "login_helpers.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"
#include "replication_peer_secret.hpp"
#include "replication_push.hpp"
#include "replication_reads.hpp"
#include "replication_snapshot.hpp"
#include "replication_startup.hpp"
#include "replication_transfer.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "server_phase.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using Path = std::filesystem::path;
using Join = ReplicationJoinAnswer::State;

constexpr std::chrono::milliseconds kSilence = 10 * kReplicationHeartbeat;

std::string Endpoint(const std::string& name) { return "chunks://" + name + ".example:4242/"; }

template <class Call>
void Refused(std::string_view detail, Call&& call) {
    try {
        call();
    } catch (const std::exception& error) {
        ExpectPart(error.what(), detail);
        return;
    }
    Expect("no refusal", detail);
}

// A map reply as a connection to a peer reads it.
ChunkReplyMap Fields(const std::string& reply) {
    if (!reply.starts_with('%')) Expect(reply, "a map");
    const auto map = DecodeReplicationValue(reply);
    ChunkReplyMap fields;
    for (std::size_t i = 0U; i < map.items.size(); i += 2U) {
        const auto& value = map.items[i + 1U];
        ChunkReplyField field;
        field.type = value.type;
        field.text = value.type == ':' || value.type == '(' ? std::to_string(value.unsigned_value) : std::string(value.text);
        fields.emplace(std::string(map.items[i].text), std::move(field));
    }
    return fields;
}

FirstAdministrator User(const std::string& name) {
    return {name, test::PrepareLoginVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations)};
}

CatalogConfig Standalone(const Path& root) {
    CatalogConfig config;
    config.data_dir = root;
    return config;
}

ReplicationStartupRequest Request(const std::string& name, const std::vector<std::string>& peers = {"a"}) {
    ReplicationStartupRequest request;
    request.member = name;
    request.endpoint = Endpoint(name);
    for (const auto& peer : peers) request.peers.push_back(Endpoint(peer));
    return request;
}

// The warnings of a clean directory.
std::string Verified(const Path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
    return report.str();
}

// One running server, without the threads of chunkdb_server.
struct Member {
    std::shared_ptr<TableCatalog> catalog;
    CommandEngine engine;
    SessionState session{};
    // Proved the peer secret.
    SessionState peer{};

    explicit Member(CatalogConfig config)
        : catalog(std::make_shared<TableCatalog>(std::move(config))),
          engine(EngineConfig{.require_auth = false, .txn_max_duration = 60s}, catalog) {
        Login();
        assert(engine.Execute(peer, "HELLO 3\r\n").starts_with('%'));
        peer.peer_login = true;
    }
    // A session belongs to the term of its login.
    void Login() {
        session = SessionState{};
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
    }
    [[nodiscard]] const ReplicationGroup& Group() const { return *catalog->replication_group(); }
    [[nodiscard]] ReplicationElection& Election() const { return *Group().election; }
    [[nodiscard]] ReplicationWrites& Writes() const { return *Group().writes; }
    [[nodiscard]] const ReplicationMembership& Self() const { return Group().membership; }
    std::string Run(const std::string& line) { return engine.Execute(session, line + "\r\n"); }
    std::string Ask(const std::string& line, const Parameters& parameters = {}) {
        return engine.Execute(peer, line + "\r\n", parameters);
    }
};

// The leader "a" and one server that joins it, each in a directory of its name.
class Group {
  public:
    explicit Group(Path base) : base_(std::move(base)) { std::filesystem::create_directories(base_); }

    ElectionClock::time_point now{};
    std::unique_ptr<Member> leader{};

    [[nodiscard]] Path Root(const std::string& name) const { return base_ / name; }

    void Create(bool populated) {
        const auto root = Root("a");
        if (populated) {
            Session session(std::make_shared<TableCatalog>(Standalone(root)));
            Expect(session.Run("CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n");
            (void)Revision(session.Run("SET BLOCK 0 0 IN t n = 7"));
        }
        auto request = Request("a", {});
        request.create = true;
        CreateReplicationGroup(Standalone(root), User("admin"), request);
    }
    [[nodiscard]] std::unique_ptr<Member> Open(const std::string& name) {
        auto config = Standalone(Root(name));
        config.maintenance_workers = 1U;
        config.expiry_interval = 0ms;
        ReplicationOptions replication;
        replication.election.now = [this] { return now; };
        replication.election.seed = 7U;
        replication.writes = {.quorum_timeout = 60s, .retain_bytes = 64U * 1024U * 1024U};
        config.replication = std::make_shared<const ReplicationOptions>(std::move(replication));
        return std::make_unique<Member>(std::move(config));
    }
    // A group of one needs nobody for its election.
    void Lead() {
        leader = Open("a");
        leader->Election().Tick();
        assert(leader->Election().Status().role == "leader");
        Settle();
        assert(leader->Writes().ServingTerm() != 0U);
        leader->Login();
    }
    // Commits and applies what the leader staged.
    void Settle() const {
        while (leader->Election().SyncLog()) {}
        while (leader->Writes().Step()) {}
        (void)leader->Writes().AwaitTableChange();
    }
    std::string Write(const std::string& line) {
        auto result = std::async(std::launch::async, [&] { return leader->Run(line); });
        while (result.wait_for(0s) != std::future_status::ready) {
            (void)leader->Election().SyncLog();
            (void)leader->Writes().Step();
            std::this_thread::yield();
        }
        return result.get();
    }

    [[nodiscard]] ReplicationJoinRequest NewRequest(const std::string& name) const {
        ReplicationJoinRequest request;
        request.group = StoreIdHex(leader->Self().group);
        request.self.identity = NewStoreId();
        request.self.name = name;
        request.self.endpoint = Endpoint(name);
        return request;
    }
    // The answer as the joiner reads it.
    [[nodiscard]] ReplicationJoinAnswer Ask(const ReplicationJoinRequest& request) const {
        const auto statement = ReplicationJoinStatement(request);
        const auto& record = statement.parameter.value();
        const Parameters parameters{std::string(record.begin(), record.end())};
        const auto reply = leader->Ask(statement.line, parameters);
        if (!reply.starts_with('-')) return ReadJoinReply(Fields(reply));
        ReplicationJoinAnswer refused;
        refused.state = Join::kRefused;
        refused.detail = reply;
        return refused;
    }
    // Asks until the entry is committed.
    [[nodiscard]] ReplicationJoinAnswer Admit(const ReplicationJoinRequest& request) const {
        assert(Ask(request).state == Join::kPending);
        Settle();
        auto answer = Ask(request);
        assert(answer.state == Join::kAdmitted);
        return answer;
    }
    [[nodiscard]] GroupMembers Members() const { return *leader->Election().Status().members; }

    [[nodiscard]] ReplicationProbeAnswer Probe(const std::string& endpoint) const {
        return ReadProbeReply(endpoint, Fields(leader->Ask("REPLICATION PROBE")));
    }
    // The start of chunkdb_server on this directory up to its catalog.
    void Start(const ReplicationStartupRequest& request) {
        const auto root = Root(request.member);
        const auto state = InspectReplicationDirectory(root);
        CheckReplicationStartup(request, state);
        if (!state.membership) {
            const ReplicationWaitingRoom room(root);
            ReplicationJoin join(root, request,
                [&](const std::string& endpoint, const ReplicationJoinRequest& asked, std::stop_token) {
                    assert(endpoint == Endpoint("a"));
                    auto answer = Ask(asked);
                    Settle();
                    return answer;
                });
            ReplicationWaiting waiting(request, state.tables);
            const bool done = waiting.AwaitCreate(
                [&](const std::string& endpoint, std::stop_token) { return Probe(endpoint); }, {}, 1ms, &join);
            assert(done);
        }
        if (InspectReplicationDirectory(root).join) FinishReplicationJoin(root);
    }

    // Both connections between the leader and a member stand.
    void Meet(const Member& member) const {
        const auto greet = [](const Member& here, const Member& there) {
            const auto self = there.Election().Self();
            assert(here.Election().Introduce(self) == ReplicationElection::Introduction::kMember);
            here.Election().SetPeerInstance(self.identity, there.Election().instance,
                {kReplicationEntryVersion, kKnownFeatures.incompat});
        };
        greet(member, *leader);
        greet(*leader, member);
    }
    bool Deliver(const Member& member) const {
        const auto& to = member.Self().identity;
        const auto request = leader->Election().Request(to);
        if (!request) return false;
        const auto reply = member.Election().Receive(leader->Self().identity, leader->Election().instance, *request);
        leader->Election().Observe(to, *request, reply);
        return reply.accepted;
    }
    void CatchUp(const Member& member) const {
        for (unsigned int i = 0U; i < 32U; ++i) {
            (void)Deliver(member);
            while (member.Writes().Step()) {}
            (void)member.Writes().AwaitTableChange();
            const auto here = leader->Election().Status();
            const auto there = member.Election().Status();
            if (there.last == here.last && there.committed == here.committed) return;
        }
        assert(false && "the member did not catch up");
    }
    // The member asks for the leader's directory and installs it.
    void Copy(Member& member) const {
        (void)Deliver(member);
        const auto wanted = member.Election().WantedDirectory().value();
        SessionState peer;
        assert(leader->engine.Execute(peer, "HELLO 3\r\n").starts_with('%'));
        peer.replication_peer = std::make_shared<const MemberRecord>(member.Election().Self());
        const ReplicationQuery query = [&](std::string_view statement) {
            return Fields(leader->engine.Execute(peer, std::string(statement) + "\r\n"));
        };
        const auto receive = [&] {
            auto observed = wanted.position.index;
            return ReceiveReplicationSnapshot(member.Self(), query, wanted.term, observed);
        };
        // The first request only starts the copy.
        bool pending = false;
        try {
            (void)receive();
        } catch (const ReplicationCopyPending&) {
            pending = true;
        }
        assert(pending);
        leader->Writes().MakeCopy();
        auto snapshot = receive();
        member.catalog->InstallElectionDirectory(wanted, snapshot,
            [&](const ReplicationTree& tree, const TableNamespace& names) {
                StageTreeFromPeer(Root(member.Self().local_member), query, tree, names);
            });
    }

  private:
    const Path base_;
};

ReplicationMembership Membership(const Path& root) {
    return ReadDataDirManifest(root).value().replication_membership.value();
}

// Only a login with the peer secret can ask, and what it asks has to be complete.
void OnlyThePeerSecretAsks() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    auto& leader = *group.leader;
    const auto before = leader.Election().Status().last;
    const auto request = group.NewRequest("b");
    const auto statement = ReplicationJoinStatement(request);
    const auto record = [](const MemberRecord& member) {
        const auto bytes = EncodeMemberRecord(member);
        return std::string(bytes.begin(), bytes.end());
    };
    const Parameters own{record(request.self)};
    // The session of a user, whatever its rights, also before it sends the record.
    ExpectPart(leader.engine.Execute(leader.session, statement.line + "\r\n", own), "AUTH_FAILED reason=peer_required");
    const auto plan = leader.engine.PlanPayload(leader.session, statement.line + "\r\n");
    assert(plan.plan == CommandEngine::PayloadPlan::kDiscard);
    ExpectPart(plan.reject_response, "AUTH_FAILED reason=peer_required");
    ExpectPart(leader.Ask("REPLICATION JOIN 'x' 1 1 $1 OBSERVER", own), "ERR SYNTAX");

    const auto refused = [&](std::string_view reason, const std::string& line, const Parameters& parameters) {
        ExpectPart(leader.Ask(line, parameters), reason);
    };
    const auto versions = " 1 " + std::to_string(kKnownFeatures.incompat) + " $1 VOTER";
    const auto any = "REPLICATION JOIN ''" + versions;
    refused("INVALID_ARGUMENT reason=group_mismatch", "REPLICATION JOIN '" + StoreIdHex(NewStoreId()) + "'" + versions, own);
    const Parameters garbage{std::string("not a record")};
    refused("AUTH_FAILED reason=peer_mismatch", any, garbage);
    const Parameters nothing{std::nullopt};
    refused("AUTH_FAILED reason=peer_mismatch", any, nothing);
    // A server cannot say that it is a member, or a voter.
    auto member = request.self;
    member.admitted = 1U;
    const Parameters admitted{record(member)};
    refused("AUTH_FAILED reason=peer_mismatch", any, admitted);
    member = request.self;
    member.voter = true;
    const Parameters voter{record(member)};
    refused("AUTH_FAILED reason=peer_mismatch", any, voter);
    member = request.self;
    member.endpoint = "chunks://A.example.:4242/";
    const Parameters taken{record(member)};
    refused("INVALID_ARGUMENT reason=endpoint_in_use", any, taken);
    // An older program could not read the log or the directory.
    refused("INVALID_ARGUMENT reason=member_feature", "REPLICATION JOIN '' 0 " + std::to_string(kKnownFeatures.incompat) +
        " $1 VOTER", own);
    refused("INVALID_ARGUMENT reason=member_feature", "REPLICATION JOIN '' 1 0 $1 VOTER", own);
    assert(leader.Election().Status().last == before && group.Members().members.size() == 1U);

    // A server that waits has no group to offer.
    Path stand_in = temp.path() / "stand-in";
    EngineConfig config;
    config.require_auth = false;
    config.waiting = std::make_shared<ReplicationWaiting>(Request("w"), false);
    CommandEngine waiting(std::move(config), std::make_shared<TableCatalog>(Standalone(stand_in)));
    SessionState peer;
    assert(waiting.Execute(peer, "HELLO 3\r\n").starts_with('%'));
    peer.peer_login = true;
    ExpectPart(waiting.Execute(peer, any + "\r\n", own), "reason=replication_fenced");
    // And no tables that a position could speak of.
    SessionState user;
    assert(waiting.Execute(user, "HELLO 3\r\n").starts_with('%'));
    const auto position = FormatReadPosition({leader.Self().group, before});
    for (const auto& line : {"AFTER POSITION '" + position + "' GET BLOCK 0 0 FROM t", std::string("AFTER LATEST PING")})
        ExpectPart(waiting.Execute(user, line + "\r\n"), "INVALID_ARGUMENT reason=replication_fenced");
}

// A server that waits asks every second. The log of the leader has a line for each
// new answer, and not for each question.
void EqualAnswersAreAuditedOnce() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    const auto path = temp.path() / "audit.log";
    EngineConfig config;
    config.require_auth = false;
    config.audit = std::make_shared<AuditLog>(path);
    CommandEngine engine(std::move(config), group.leader->catalog);
    SessionState peer;
    assert(engine.Execute(peer, "HELLO 3\r\n").starts_with('%'));
    peer.peer_login = true;
    const auto statement = ReplicationJoinStatement(group.NewRequest("b"));
    const auto& record = statement.parameter.value();
    const Parameters parameters{std::string(record.begin(), record.end())};
    const auto ask = [&](std::string_view state) {
        ExpectPart(engine.Execute(peer, statement.line + "\r\n", parameters), state);
    };
    for (unsigned int i = 0U; i < 5U; ++i) ask("pending");
    group.Settle();
    for (unsigned int i = 0U; i < 5U; ++i) ask("admitted");
    std::ifstream log(path);
    std::size_t lines = 0U;
    for (std::string line; std::getline(log, line);) lines += line.find("replication_join") != std::string::npos ? 1U : 0U;
    assert(lines == 2U);
}

// One entry admits a server, however often and in whatever state it asks.
void TheLeaderAdmitsOnce() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    const auto request = group.NewRequest("b");
    const auto start = group.leader->Election().Status().last.index;
    assert(group.Ask(request).state == Join::kPending);
    // Not committed yet. Nobody else gets in between.
    assert(group.Ask(request).state == Join::kPending);
    assert(group.Ask(group.NewRequest("c")).state == Join::kPending);
    assert(group.leader->Election().Status().last.index == start + 1U && group.Members().members.size() == 1U);
    group.Settle();
    const auto answer = group.Ask(request);
    assert(answer.state == Join::kAdmitted && answer.admitted == start + 1U);
    assert(answer.group == request.group && answer.genesis == ReplicationDigestHex(group.leader->Self().genesis));
    const auto members = group.Members();
    assert(members.index == start + 1U && members.members.size() == 2U);
    const auto* const learner = members.Find(request.self.identity);
    assert(learner != nullptr && !learner->voter && learner->wants_vote && learner->admitted == start + 1U);
    // The common part of the directory, without the group and without users.
    const auto manifest = ParseDataDirManifest(answer.manifest);
    const auto own = ReadDataDirManifest(group.Root("a")).value();
    assert(manifest.data_dir_id == own.data_dir_id && manifest.commit_owner == own.commit_owner);
    assert(!manifest.replication_membership && (manifest.features.incompat & kFeatureQuorumFailover) == 0U);
    assert(answer.catalog == LoadFile(group.Root("a") / kCatalogRevisionFileName));

    auto quiet = group.NewRequest("c");
    quiet.learner = true;
    (void)group.Admit(quiet);
    assert(!group.Members().Find(quiet.self.identity)->wants_vote);
    // The identity belongs to its name and endpoint.
    auto moved = request;
    moved.self.endpoint = Endpoint("moved");
    const auto refused = group.Ask(moved);
    assert(refused.state == Join::kRefused);
    ExpectPart(refused.detail, "reason=peer_mismatch");

    // A restarted leader answers from its log.
    const auto last = group.leader->Election().Status().last.index;
    const auto settled = group.Members();
    group.leader.reset();
    group.Lead();
    const auto again = group.Ask(request);
    assert(again.state == Join::kAdmitted && again.admitted == answer.admitted);
    assert(group.leader->Election().Status().last.index == last + 1U && group.Members() == settled);
    // It has no vote, so the group of one goes on without it.
    assert(group.leader->Election().Status().failures_tolerated == 0U);
}

// A new disk is a new identity. It gets the name of a learner that is away, and
// waits for an operator if the name has a vote or its server is there.
void ANameIsTakenOnlyFromALostLearner() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    const auto first = group.NewRequest("b");
    (void)group.Admit(first);
    const auto second = group.NewRequest("b");
    assert(group.Ask(second).state == Join::kWaiting);
    const auto status = group.leader->Election().Status();
    assert(status.joining.size() == 1U && status.joining.front().identity == second.self.identity);
    ExpectPart(group.leader->Run("SHOW REPLICATION GROUP"), "$7\r\njoining\r\n*1\r\n%3\r\n$9\r\nmember_id\r\n$1\r\nb\r\n$8\r\n"
        "identity\r\n$32\r\n" + StoreIdHex(second.self.identity) + "\r\n");
    // The first one still asks, so it is about to start.
    group.now += kSilence - 1ms;
    group.leader->Election().Tick();
    assert(group.Ask(first).state == Join::kAdmitted);
    group.now += kSilence - 1ms;
    assert(group.Ask(second).state == Join::kWaiting);
    // A connection counts for as long as it stands, and for a while after.
    auto& election = group.leader->Election();
    election.SetPeerInstance(first.self.identity, "instance");
    group.now += 10 * kSilence;
    assert(group.Ask(second).state == Join::kWaiting);
    election.SetPeerInstance(first.self.identity, {});
    group.now += kSilence - 1ms;
    election.SetPeerInstance(first.self.identity, {});
    assert(group.Ask(second).state == Join::kWaiting);
    group.now += 1ms;
    (void)group.Admit(second);
    const auto members = group.Members();
    assert(members.members.size() == 2U && members.Find(first.self.identity) == nullptr);
    assert(election.Status().joining.empty());
    // The first one learns that it is out, and gets the name back only if the
    // second one is lost.
    auto gone = first.self;
    gone.admitted = members.Find(second.self.identity)->admitted - 1U;
    assert(election.Introduce(gone) == ReplicationElection::Introduction::kRemoved);
    assert(group.Ask(first).state == Join::kWaiting);

    // The name of a voter stays, also without contact.
    auto voter = group.NewRequest("a");
    voter.self.endpoint = Endpoint("other");
    group.now += 10 * kSilence;
    assert(group.Ask(voter).state == Join::kWaiting);
    // Who does not ask any more is not shown.
    group.now += 50 * kReplicationHeartbeat;
    assert(election.Status().joining.empty());
}

// SHOW lists them by member ID and only then by their random identities.
void WaitingServersAreInOrder() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    (void)group.Admit(group.NewRequest("b"));
    std::string order;
    for (const auto& [name, byte] : {std::pair{"a", 0xffU}, std::pair{"b", 0x01U}, std::pair{"b", 0x02U}}) {
        auto request = group.NewRequest(name);
        request.self.identity.fill(static_cast<std::uint8_t>(byte));
        // A waiting server can come back at another address.
        request.self.endpoint = Endpoint("next-" + std::string(name));
        assert(group.Ask(request).state == Join::kWaiting);
        order += "%3\r\n$9\r\nmember_id\r\n$1\r\n" + request.self.name + "\r\n$8\r\nidentity\r\n$32\r\n" +
            StoreIdHex(request.self.identity) + "\r\n$8\r\nendpoint\r\n$" + std::to_string(request.self.endpoint.size()) +
            "\r\n" + request.self.endpoint + "\r\n";
    }
    ExpectPart(group.leader->Run("SHOW REPLICATION GROUP"), "$7\r\njoining\r\n*3\r\n" + order);
}

// The whole way, for a group with and without tables.
void AnEmptyDirectoryJoins() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    for (const bool populated : {false, true}) {
        Group group(temp.path() / (populated ? "populated" : "empty"));
        group.Create(populated);
        group.Lead();
        const auto root = group.Root("b");
        // What the file system put there stays, and does not count.
        std::filesystem::create_directories(root / "lost+found");
        group.Start(Request("b"));
        const auto membership = Membership(root);
        const auto common = group.leader->Self();
        assert(membership.joined && membership.group == common.group && membership.genesis == common.genesis);
        assert(membership.local_member == "b" && membership.endpoint == Endpoint("b") &&
            membership.identity != common.identity);
        assert(membership.admitted == group.Members().Find(membership.identity)->admitted);
        assert(membership.admitted_by == Endpoint("a"));
        assert(!std::filesystem::exists(root / kUsersFileName) && !std::filesystem::exists(root / kReplicationGenesisFileName));
        ExpectPart(Verified(root), "replication_copy_pending");
        // No other start changes it, and none opens it without the group.
        FinishReplicationJoin(root);
        assert(Membership(root) == membership);
        assert(Throws([&] { (void)TableCatalog(Standalone(root)); }));
        const auto state = InspectReplicationDirectory(root);
        assert(state.membership && !state.unfinished && !state.join);
        CheckReplicationStartup(Request("b"), state);

        auto member = group.Open("b");
        assert(member->Group().joining.load());
        auto status = member->Election().Status();
        assert(status.role == "joining" && status.members->members.empty() && status.last.index == 0U);
        assert(member->Election().Self().admitted == membership.admitted);
        assert(GroupPhase(member->Group()) == ServerPhase::kJoining);
        // It never starts an election, however long nobody comes.
        group.now += 10 * kSilence;
        group.leader->Election().Tick();
        member->Election().Tick();
        assert(member->Election().Status().role == "joining" && member->Election().Status().state.term == 0U);
        // It has nothing to read yet, and an empty backup would look complete.
        for (const auto* statement : {"GET BLOCK 0 0 FROM t", "SHOW TABLES", "BACKUP TO 'x'", "CREATE TABLE x (n u8)",
                "BEGIN", "SHOW STATUS"})
            ExpectPart(member->Run(statement), "INVALID_ARGUMENT reason=replication_fenced");
        ExpectPart(member->Run("SHOW REPLICATION GROUP"), "$4\r\nrole\r\n$7\r\njoining\r\n");
        // Nobody waits for a position here, because the copy can take long.
        const auto after = [&](DirectoryLogPosition entry, const std::string& statement, const std::string& within) {
            return "AFTER POSITION '" + FormatReadPosition({common.group, entry}) + "' WITHIN " + within + ' ' + statement;
        };
        for (const auto& line : {after({}, "GET BLOCK 0 0 FROM t", "60000"),
                after(group.leader->Writes().Reached(), "GET BLOCK 0 0 FROM t", "60000"), std::string("AFTER LATEST PING")})
            ExpectPart(member->Run(line), "INVALID_ARGUMENT reason=replication_fenced");

        // The leader has every entry since its genesis, but the tables are not in
        // them. So the member takes none and asks for the directory.
        group.Meet(*member);
        assert(!group.Deliver(*member) && !group.Deliver(*member));
        assert(member->Election().Status().last.index == 0U);
        const auto wanted = member->Election().WantedDirectory().value();
        assert(wanted.position.index >= membership.admitted);
        assert(GroupPhase(member->Group()) == ServerPhase::kCopying);
        const auto offer = group.leader->Election().Request(membership.identity).value();
        assert(offer.entries.empty());
        assert(group.leader->Election().Status().peers.front().needs_snapshot);
        if (populated) (void)Revision(group.Write("SET BLOCK 1 0 IN t n = 8"));
        group.Copy(*member);

        assert(!member->Group().joining.load());
        // The copy is as old as its cut, and the leader can be further by now.
        assert(GroupPhase(member->Group()) == ServerPhase::kServing);
        status = member->Election().Status();
        assert(status.role == "learner" && status.members->members.size() == 2U);
        const auto users = LoadFile(root / kUsersFileName);
        assert(users == LoadFile(group.Root("a") / kUsersFileName));
        const auto copied = member->Writes().Reached();
        assert(copied == status.last && copied.index != 0U);
        Expect(member->Run(after(copied, "PING", "0")), "+PONG\r\n");
        Expect(populated ? member->Run("GET BLOCK 1 0 FROM t") : Row(8U), Row(8U));
        // From here on it follows the log like every other member.
        Expect(group.Write("CREATE TABLE late (n u16) CHUNK 4 x 4"), "+OK\r\n");
        (void)Revision(group.Write("SET BLOCK 0 0 IN late n = 9"));
        group.CatchUp(*member);
        assert(GroupPhase(member->Group()) == ServerPhase::kCaughtUp);
        member->Login();
        Expect(member->Run(after(group.leader->Writes().Reached(), "GET BLOCK 0 0 FROM late", "0")), Row(9U));
        ExpectPart(member->Run("SET BLOCK 0 0 IN late n = 1"), "reason=not_leader");
        // An operator can already give it a vote.
        const auto change = group.leader->Election().Propose(group.leader->Election().Status().state.term, true, "b");
        assert(change.refusal.empty());
        for (unsigned int i = 0U; i < 6U; ++i) {
            group.Settle();
            (void)group.Deliver(*member);
        }
        assert(group.leader->Election().Result(change, false).empty());
        assert(group.Members().Find(membership.identity)->voter);
        group.CatchUp(*member);

        member.reset();
        assert(std::filesystem::is_directory(root / "lost+found"));
        assert(Verified(root).find("replication_copy_pending") == std::string::npos);
        member = group.Open("b");
        assert(!member->Group().joining.load() && member->Election().Status().role == "follower");
        Expect(member->Run("GET BLOCK 0 0 FROM late"), Row(9U));
    }
}

// Before the first copy the logins are in memory, and nothing makes a users file. The
// secret beside them is not that of the group, so no digest is made with it.
void UsersComeWithTheCopy() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    group.Start(Request("b"));
    const auto root = group.Root("b");
    auto member = group.Open("b");
    const auto first = User("helper");
    std::array<std::uint8_t, 32> own{};
    own.fill(0x5aU);
    const auto registry = std::make_shared<UserRegistry>(root, FirstUsers(first.first, first.second, own));
    const auto file = temp.path() / "peer-secret";
    std::ofstream(file, std::ios::binary) << "a-secret-of-this-group\n";
    std::filesystem::permissions(file, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    const auto secret = std::make_shared<const PeerSecret>(file.string());
    EngineConfig config;
    config.users = registry;
    config.peer_secret = secret;
    CommandEngine engine(std::move(config), member->catalog);
    SessionState early;
    const auto hello = test::LoginOnEngine(engine, early, "helper", "secret");
    // A client that looks for a member to read from passes this one by.
    ExpectPart(hello, "$4\r\nrole\r\n$7\r\nunknown\r\n");
    ExpectPart(hello, "$4\r\nrole\r\n$7\r\njoining\r\n");
    const auto show = engine.Execute(early, "SHOW REPLICATION GROUP\r\n");
    ExpectPart(show, "$4\r\nrole\r\n$7\r\njoining\r\n");
    assert(show.find("peer_secret_digests") == std::string::npos);
    ExpectPart(engine.Execute(early, "SHOW USERS\r\n"), "reason=replication_fenced");
    Refused("no copy of its group's directory", [&] { registry->Create("late", first.second, false); });
    assert(!std::filesystem::exists(root / kUsersFileName));

    group.Meet(*member);
    group.Copy(*member);
    assert(registry->Find("admin") && !registry->Find("helper"));
    ExpectPart(engine.Execute(early, "SHOW REPLICATION GROUP\r\n"), "AUTH_REQUIRED reason=user_dropped");
    // Now the member has the key that all others have.
    const auto key = ReadUsersFile(group.Root("a")).value().secret;
    assert(key != own);
    SessionState admin;
    assert(test::LoginOnEngine(engine, admin, "admin", "secret").starts_with('%'));
    ExpectPart(engine.Execute(admin, "SHOW REPLICATION GROUP\r\n"),
        "$19\r\npeer_secret_digests\r\n*1\r\n$32\r\n" + secret->Digests(key).at(0U) + "\r\n");
}

// A member without the users of its group cannot say that a password is wrong. It gives
// one reply for every name, limits guesses for the names that it has, and forgets all of
// that with the first copy.
void LoginsBeforeTheCopyAreNoFailures() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    group.Start(Request("b"));
    auto member = group.Open("b");
    const auto first = User("helper");
    const auto audit = temp.path() / "audit.log";
    EngineConfig config;
    config.users = std::make_shared<UserRegistry>(group.Root("b"), FirstUsers(first.first, first.second, {}));
    config.max_auth_failures = 3U;
    config.max_auth_failures_per_ip = 2U;
    // No ban ends during the test.
    config.auth_failure_ban_ms = 3600000U;
    config.audit = std::make_shared<AuditLog>(audit);
    CommandEngine engine(std::move(config), member->catalog);
    const std::string early = "-ERR AUTH_FAILED reason=no_group_users this server has no users of the group yet; "
        "use another member\r\n";
    const auto attempt = [&](const std::string& user, const std::optional<std::string>& password,
                             const std::string& address = "198.51.100.7") {
        SessionState session;
        session.remote_address = address;
        auto reply = test::LoginOnEngine(engine, session, user, password);
        // Neither the time nor the connection tells what the server knows.
        if (reply == early) assert(session.reply_not_before == SessionState{}.reply_not_before && !session.close_after_reply);
        return reply;
    };
    const auto banned = [&] {
        std::ifstream log(audit);
        std::size_t lines = 0U;
        for (std::string line; std::getline(log, line);) lines += line.find("\"banned\"") != std::string::npos ? 1U : 0U;
        return lines;
    };
    // The administrator of the group has the right password. No number of tries matters.
    for (unsigned int i = 0U; i < 5U; ++i) Expect(attempt("admin", "secret"), early);
    assert(attempt("helper", "secret").starts_with('%') && banned() == 0U);
    // Two guesses for the name that is there. Then even the right password gets the reply
    // of every other name, only from that address and only for that name.
    for (unsigned int i = 0U; i < 2U; ++i) Expect(attempt("helper", std::nullopt), early);
    Expect(attempt("helper", "secret"), early);
    Expect(attempt("helper", std::nullopt), early);
    assert(banned() == 2U);
    Expect(attempt("admin", "secret"), early);
    assert(attempt("helper", "secret", "198.51.100.8").starts_with('%'));

    // The limit of one connection is the same for both names.
    std::vector<std::string> last;
    for (const auto* user : {"helper", "admin"}) {
        SessionState session;
        for (unsigned int i = 0U; i < 2U; ++i) Expect(test::FailedLoginOnEngine(engine, session, user), early);
        last.push_back(test::FailedLoginOnEngine(engine, session, user));
        ExpectPart(last.back(), "AUTH_FAILED reason=auth_failure_limit login_reason=no_group_users ");
        assert(session.close_after_reply);
    }
    Expect(last.front(), last.back());

    // One login began before the copy.
    SessionState late;
    late.remote_address = "198.51.100.7";
    const auto login = scram::StartClientLogin("admin", scram::NewNonce());
    const Parameters hello{login.first};
    const auto challenge = test::ServerFirstOf(engine.Execute(late, test::HelloUserLine("admin") + "\r\n", hello));
    group.Meet(*member);
    group.Copy(*member);
    const Parameters proof{scram::FinishClientLogin(login, "secret", challenge).message};
    Expect(engine.Execute(late, "AUTH $1\r\n", proof), early);
    // The address has all its tries, and a wrong password is one again.
    assert(attempt("admin", "secret").starts_with('%'));
    for (unsigned int i = 0U; i < 2U; ++i) ExpectPart(attempt("admin", std::nullopt), "AUTH_FAILED reason=auth_failed ");
    ExpectPart(attempt("admin", "secret"), "RATE_LIMITED reason=auth_ban ");
}

// A directory with anything of chunkdb in it is refused before the first write.
void UsedDirectoriesDoNotJoin() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    const auto index = group.leader->Election().Status().last.index;
    const auto refuse = [&](const std::string& name, std::string_view detail, std::string_view beside_a_group) {
        const auto root = group.Root(name);
        const auto files = [&] {
            std::vector<std::string> names;
            for (const auto& entry : std::filesystem::recursive_directory_iterator(root))
                if (entry.path().string().find(".chunkdb.lock") == std::string::npos) names.push_back(entry.path().string());
            std::ranges::sort(names);
            return names;
        };
        const auto before = files();
        Refused(detail, [&] { group.Start(Request(name)); });
        // It may create a group of its own, but not when there is one already.
        auto create = Request(name);
        create.create = true;
        Refused(beside_a_group, [&] { group.Start(create); });
        assert(files() == before);
    };
    {
        Session session(std::make_shared<TableCatalog>(Standalone(group.Root("tables"))));
        Expect(session.Run("CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n");
    }
    refuse("tables", "has tables", "has tables");
    // Without tables it still has an identity, and perhaps users.
    (void)TableCatalog(Standalone(group.Root("used")));
    refuse("used", "belongs to a server of its own", "joins with an empty directory");
    // Data of an older chunkdb has no chunkdb.manifest.
    std::filesystem::create_directories(group.Root("older") / "L_0_0");
    refuse("older", "written by an older chunkdb", "written by an older chunkdb");
    std::filesystem::create_directories(group.Root("half"));
    std::ofstream(group.Root("half") / "chunkdb.users") << "x";
    refuse("half", "written by an older chunkdb", "written by an older chunkdb");
    // The files of a table whose creation did not finish.
    std::filesystem::create_directories(group.Root("part"));
    std::ofstream(group.Root("part") / "table.manifest.tmp.1.2.3.4") << "x";
    refuse("part", "belongs to a server of its own", "joins with an empty directory");
    assert(group.leader->Election().Status().last.index == index);
}

// Requests and admissions as the next start reads them.
void TheDecisionIsChecked() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    Group group(temp.path());
    group.Create(false);
    group.Lead();
    const auto root = group.Root("b");
    std::filesystem::create_directories(root);
    ReplicationJoinDecision decision;
    decision.self = group.NewRequest("b").self;
    decision.group = kTestGroupId;
    decision.asked = kTestGroupId;
    DecideReplicationJoin(root, decision);
    auto state = InspectReplicationDirectory(root);
    assert(state.join && !state.membership && !state.used);
    assert(state.join->self == decision.self && state.join->group == decision.group && state.join->asked == decision.asked);
    ExpectPart([&] {
        std::ostringstream report;
        assert(VerifyDataDirectory(root, report).errors == 0U);
        return report.str();
    }(), "replication_join_pending");
    // The same server goes on. Its identity could already be in the log, so no
    // other name can use it.
    CheckReplicationStartup(Request("b"), state);
    Refused("start it with --replication-peers", [&] { CheckReplicationStartup({}, state); });
    auto other = Request("c");
    Refused("asked to join a replication group as 'b'", [&] { CheckReplicationStartup(other, state); });
    Refused("on its way into a replication group", [&] { (void)TableCatalog(Standalone(root)); });
    Refused("fences offline mutations", [&] { RequireStandaloneMutation(root); });
    Refused("no group has admitted", [&] { FinishReplicationJoin(root); });
    auto second = decision;
    second.self.identity = NewStoreId();
    Refused("joins as another member", [&] { DecideReplicationJoin(root, second); });

    // A damaged file ends the start.
    const auto path = root / kReplicationGenesisFileName;
    const auto stored = LoadFile(path);
    auto damaged = stored;
    damaged[30U] ^= 1U;
    AtomicWrite(path, damaged, true, true);
    Refused("decision checksum", [&] { (void)InspectReplicationDirectory(root); });
    auto later = stored;
    later.resize(later.size() - 4U);
    later[7U] = 3U;
    WriteLe32(later, Crc32(later));
    AtomicWrite(path, later, true, true);
    Refused("invalid decision header", [&] { (void)InspectReplicationDirectory(root); });
    AtomicWrite(path, stored, true, true);

    // The answer of another group is not taken.
    const auto request = Request("b");
    auto answer = group.NewRequest("b");
    answer.self = decision.self;
    auto admitted = group.Admit(answer);
    admitted.group = StoreIdHex(kTestGroupId);
    const std::vector<ReplicationProbeAnswer> probes{group.Probe(Endpoint("a"))};
    ReplicationJoin foreign(root, request,
        [&](const std::string&, const ReplicationJoinRequest&, std::stop_token) { return admitted; });
    Refused("another replication group", [&] { (void)foreign.Ask(probes, 0U, {}); });
    assert(LoadFile(path) == stored);
    // Nor does a program join that cannot open the directory.
    auto newer = probes;
    newer.front().features |= std::uint64_t{1U} << 40U;
    const auto fresh = group.Root("fresh");
    std::filesystem::create_directories(fresh);
    ReplicationJoin old(fresh, Request("fresh"),
        [&](const std::string&, const ReplicationJoinRequest&, std::stop_token) { return ReplicationJoinAnswer{}; });
    Refused("features that this program does not know", [&] { (void)old.Ask(newer, 0U, {}); });
    assert(std::filesystem::is_empty(fresh));
}

// Where the joiner asks, and what an operator reads meanwhile.
void TheJoinerFindsTheLeader() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    const auto root = temp.path() / "b";
    std::filesystem::create_directories(root);
    StoreId id{};
    id.fill(7U);
    const auto member = [&](const std::string& name, const std::string& leader) {
        ReplicationProbeAnswer answer;
        answer.endpoint = answer.own_endpoint = Endpoint(name);
        answer.member = name;
        answer.state = ReplicationProbeAnswer::State::kMember;
        answer.group = StoreIdHex(id);
        if (!leader.empty()) answer.leader_endpoint = Endpoint(leader);
        return answer;
    };
    std::vector<std::string> asked;
    std::function<ReplicationJoinAnswer(const std::string&)> script;
    ReplicationJoin join(root, Request("b"),
        [&](const std::string& endpoint, const ReplicationJoinRequest& request, std::stop_token) {
            assert(request.group == StoreIdHex(id) && request.self.name == "b" && request.self.admitted == 0U);
            asked.push_back(endpoint);
            return script(endpoint);
        });
    const auto answers = [](Join state, const std::string& leader = {}) {
        ReplicationJoinAnswer answer;
        answer.state = state;
        answer.detail = "the detail";
        if (!leader.empty()) answer.leader_endpoint = Endpoint(leader);
        return answer;
    };
    const auto expect = [&](const std::vector<ReplicationProbeAnswer>& found, std::string_view reason,
                            const std::vector<std::string>& endpoints) {
        asked.clear();
        const auto step = join.Ask(found, 0U, {});
        assert(!step.admitted && !step.detail.empty());
        Expect(std::string(step.reason), reason);
        assert(asked == endpoints);
    };
    script = [&](const std::string&) { return answers(Join::kNoLeader); };
    expect({member("x", {}), member("y", {})}, "no_leader", {Endpoint("x")});
    // Any member can know the leader.
    script = [&](const std::string&) { return answers(Join::kPending); };
    expect({member("x", {}), member("y", "z")}, "admission_pending", {Endpoint("z")});
    // One that is lost, and one that sends us on.
    script = [&](const std::string& endpoint) {
        if (endpoint == Endpoint("z")) return answers(Join::kFailed);
        return endpoint == Endpoint("x") ? answers(Join::kRedirect, "y") : answers(Join::kWaiting);
    };
    expect({member("x", "z")}, "name_in_use", {Endpoint("z"), Endpoint("x"), Endpoint("y")});
    // Two members that send us to each other do not keep us.
    script = [&](const std::string& endpoint) { return answers(Join::kRedirect, endpoint == Endpoint("x") ? "y" : "x"); };
    expect({member("x", {})}, "no_leader", {Endpoint("x"), Endpoint("y"), Endpoint("x")});
    script = [&](const std::string&) { return answers(Join::kFailed); };
    expect({member("x", {})}, "peer_unreachable", {Endpoint("x")});
    script = [&](const std::string&) { return answers(Join::kRefused); };
    expect({member("x", {})}, "join_refused", {Endpoint("x")});

    // SHOW and the greeting say that the server is on its way.
    ReplicationWaiting waiting(Request("b"), false);
    std::string status;
    waiting.AppendStatus(status);
    assert(Fields(status).at("state").text == "waiting");
    std::stop_source stop;
    script = [&](const std::string&) {
        stop.request_stop();
        return answers(Join::kPending);
    };
    const bool done = waiting.AwaitCreate([&](const std::string&, std::stop_token) { return member("a", {}); },
        stop.get_token(), 1ms, &join);
    assert(!done);
    status.clear();
    waiting.AppendStatus(status);
    const auto fields = Fields(status);
    assert(fields.at("state").text == "joining" && fields.at("reason").text == "admission_pending");

    // It tells the others of the group, also after a restart and before an answer.
    // So the founder does not start over beside it on an empty disk.
    const auto known = [](const ReplicationWaiting& server) {
        std::string reply;
        server.AppendProbe(reply);
        return ReadProbeReply(Endpoint("b"), Fields(reply)).known_group;
    };
    assert(known(waiting) == StoreIdHex(id));
    ReplicationJoin again(root, Request("b"),
        [&](const std::string&, const ReplicationJoinRequest&, std::stop_token) { return answers(Join::kNoLeader); });
    ReplicationWaiting restarted(Request("b"), false);
    assert(known(restarted).empty());
    const bool created = restarted.AwaitCreate([&](const std::string&, std::stop_token) { return member("a", {}); },
        stop.get_token(), 1ms, &again);
    assert(!created && known(restarted) == StoreIdHex(id));
}

// Other waits grow longer, but a server that asks for a place has to see a new
// leader and its admission soon.
void TheJoinerDoesNotSlowDown() {
    const test::ScopedTempDir temp{"chunkdb-join"};
    ReplicationProbeAnswer found;
    found.endpoint = found.own_endpoint = Endpoint("a");
    found.member = "a";
    found.state = ReplicationProbeAnswer::State::kMember;
    found.group = StoreIdHex(kTestGroupId);
    std::stop_source stop;
    unsigned int asked = 0U;
    ReplicationJoin join(temp.path(), Request("b"),
        [&](const std::string&, const ReplicationJoinRequest&, std::stop_token) {
            if (++asked == 12U) stop.request_stop();
            ReplicationJoinAnswer answer;
            answer.state = Join::kNoLeader;
            return answer;
        });
    ReplicationWaiting waiting(Request("b"), false);
    const auto start = std::chrono::steady_clock::now();
    const bool done = waiting.AwaitCreate([&](const std::string&, std::stop_token) { return found; }, stop.get_token(),
        50ms, &join);
    // Eleven equal pauses take 550 ms. Growing ones would take more than 6 s.
    assert(!done && asked == 12U && std::chrono::steady_clock::now() - start < 5s);
}

ElectionJoin AskMember(const Cluster& group, std::size_t member, const MemberRecord& request) {
    const MemberVersions versions{kReplicationEntryVersion, kKnownFeatures.incompat};
    return group[member].Join(request, true, versions, versions);
}

MemberRecord Newcomer() {
    MemberRecord request;
    request.identity = NewStoreId();
    request.name = "d";
    request.endpoint = Endpoint("d");
    return request;
}

// Commits what the leader staged with the help of one voter.
void Commit(const Cluster& group, std::size_t leader, std::size_t voter) {
    for (unsigned int i = 0U; i < 4U; ++i) {
        while (group[leader].SyncLog()) {}
        (void)group.Deliver(leader, voter);
        while (group.Writes(leader).Step()) {}
    }
}

// Only the leader writes the entry. The others name it, once they know it.
void FollowersNameTheLeader() {
    using Answer = ElectionJoin::State;
    Cluster group;
    const auto request = Newcomer();
    for (std::size_t i = 0U; i < 3U; ++i) assert(AskMember(group, i, request).state == Answer::kNoLeader);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    const auto last = group[0].Status().last;
    for (std::size_t i = 1U; i < 3U; ++i) {
        const auto answer = AskMember(group, i, request);
        assert(answer.state == Answer::kRedirect && answer.leader == "a");
        assert(answer.leader_endpoint == group[0].Status().leader_endpoint && !answer.leader_endpoint.empty());
        assert(group[i].Status().last == last);
    }
    // A leader without its majority cannot admit anyone, and knows no better one.
    group.now += 10 * kSilence;
    const auto alone = AskMember(group, 0U, request);
    assert(alone.state == Answer::kNoLeader && group[0].Status().last == last);
}

// The server asks each new leader with the same identity. Whatever became of the
// entry of the old one, the group has it once in the end.
void ALeaderChangeAdmitsOnce() {
    using Answer = ElectionJoin::State;
    for (const bool committed : {false, true}) {
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        group.CatchUp(0U, 2U);
        const auto request = Newcomer();
        assert(AskMember(group, 0U, request).state == Answer::kPending);
        const auto staged = group[0].Status().last.index;
        if (committed) {
            // B has the entry, and only A knows that it is committed.
            (void)group[0].SyncLog();
            assert(group.Deliver(0U, 1U));
            const auto answer = AskMember(group, 0U, request);
            assert(answer.state == Answer::kAdmitted && answer.admitted == staged);
            assert(group[1].Status().last.index == staged && group[1].Status().committed.index < staged);
        }
        // A is lost, and C votes for B.
        group.Elect(1U, 2U);
        auto answer = AskMember(group, 1U, request);
        if (committed) {
            assert(answer.state == Answer::kAdmitted && answer.admitted == staged);
        } else {
            assert(answer.state == Answer::kPending && answer.admitted == 0U);
            assert(AskMember(group, 1U, request).state == Answer::kPending);
            Commit(group, 1U, 2U);
            answer = AskMember(group, 1U, request);
            assert(answer.state == Answer::kAdmitted);
        }
        const auto end = group[1].Status().last;
        assert(AskMember(group, 1U, request).admitted == answer.admitted && group[1].Status().last == end);

        // A comes back, drops its own entry if nobody had it, and sends the server on.
        group.CatchUp(1U, 0U);
        group.CatchUp(1U, 2U);
        const auto members = *group[1].Status().members;
        assert(members.members.size() == 4U && members.Find(request.identity)->admitted == answer.admitted);
        for (const std::size_t i : {std::size_t{0U}, std::size_t{2U}}) {
            assert(*group[i].Status().members == members);
            const auto elsewhere = AskMember(group, i, request);
            assert(elsewhere.state == Answer::kRedirect && elsewhere.leader == "b");
        }
    }
}

// The leader and the joiner run in the child. The point counts from the first step
// of the joiner on.
int JoinChild(const Path& base, const char* point) {
    Group group(base);
    group.Lead();
    const txn_test::ScopedEnv failpoint(point, "1");
    group.Start(Request("b"));
    auto member = group.Open("b");
    if (member->Group().joining.load()) {
        group.Meet(*member);
        group.Copy(*member);
    }
    return 3;
}

struct Point {
    const char* name;
    // What the crash leaves: an empty directory, a request, an admission, or a
    // member that has no copy, or has one.
    enum class Left { kEmpty, kRequested, kAdmitted, kMember, kCopied } left;
};

void CrashBoundaries(const std::string& executable) {
    using Left = Point::Left;
    const std::vector<Point> points{
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_BEFORE_REQUEST_ONCE", Left::kEmpty},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_REQUEST_AFTER_RENAME_ONCE", Left::kRequested},
        // The leader does not know the server yet.
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_AFTER_REQUEST_ONCE", Left::kRequested},
        // The group has admitted it, and it does not know.
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_BEFORE_ADMISSION_ONCE", Left::kRequested},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_ADMISSION_AFTER_RENAME_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_OWNER_BOOTSTRAP_BEFORE_DECISION_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_OWNER_BOOTSTRAP_AFTER_DECISION_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_OWNER_BOOTSTRAP_AFTER_OWNER_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_DATA_DIR_MANIFEST_BEFORE_PUBLISH_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_DATA_DIR_MANIFEST_AFTER_PUBLISH_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_OWNER_BOOTSTRAP_BEFORE_PENDING_REMOVE_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_OWNER_BOOTSTRAP_AFTER_PENDING_REMOVE_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_AFTER_DIRECTORY_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_CATALOG_AFTER_RENAME_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_JOIN_BEFORE_SEAL_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INVENTORY_AFTER_RENAME_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_HEADER_BEFORE_RENAME_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_HEADER_AFTER_RENAME_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_MEMBERSHIP_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_MEMBERSHIP_AFTER_RENAME_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_DECISION_REMOVE_ONCE", Left::kAdmitted},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_DECISION_AFTER_UNLINK_ONCE", Left::kMember},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_DECISION_REMOVE_ONCE", Left::kMember},
        // The first copy.
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_PIECE_ONCE", Left::kMember},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_STAGED_ONCE", Left::kMember},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE", Left::kMember},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_RENAME_ONCE", Left::kCopied},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE", Left::kCopied},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE", Left::kCopied},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE", Left::kCopied},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_LOG_ONCE", Left::kCopied},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE", Left::kCopied},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE", Left::kCopied},
    };
    const test::ScopedTempDir temp{"chunkdb-join"};
    const auto seed = temp.path() / "seed";
    Group(seed).Create(true);
    const auto base = temp.path() / "crashed";
    for (const auto& [name, left] : points) {
        std::filesystem::remove_all(base);
        CopyDirectory(seed, base);
        test::ChildProcess child(executable, {"--join-child", base.string(), name});
        if (const auto code = child.Wait(); code != 86)
            Expect(std::string(name) + " exited " + std::to_string(code) + '\n' + child.Output(), "86");
        const auto root = base / "b";
        const auto state = InspectReplicationDirectory(root);
        const bool admitted = left != Left::kEmpty && left != Left::kRequested;
        assert(state.join.has_value() == (left == Left::kRequested || left == Left::kAdmitted));
        assert(state.membership.has_value() == admitted && state.unfinished == (left == Left::kAdmitted));
        // Whatever is there, no standalone server takes it but an empty directory.
        if (left != Left::kEmpty) {
            (void)Verified(root);
            assert(Throws([&] { (void)TableCatalog(Standalone(root)); }));
        }
        if (std::string_view(name).ends_with("JOIN_BEFORE_REQUEST_ONCE")) {
            // The file without its last name is there, and it locks nobody out.
            const auto unpublished = [](const Path& directory) {
                return std::ranges::any_of(std::filesystem::directory_iterator(directory), [](const auto& entry) {
                    return entry.path().filename().string().starts_with(std::string(kReplicationGenesisFileName) + ".tmp.");
                });
            };
            assert(unpublished(root));
            const auto alone = temp.path() / "alone";
            CopyDirectory(root, alone);
            { const TableCatalog standalone(Standalone(alone)); }
            const auto founder = temp.path() / "founder";
            CopyDirectory(root, founder);
            auto request = Request("b", {});
            request.create = true;
            CreateReplicationGroup(Standalone(founder), User("admin"), request);
            assert(!unpublished(founder));
            (void)Verified(founder);
            const ReplicationWaitingRoom room(root);
            assert(!unpublished(root));
        }
        const auto identity = state.membership ? std::optional(state.membership->identity)
            : state.join ? std::optional(state.join->self.identity) : std::nullopt;

        Group group(base);
        group.Lead();
        // The rest of an admission needs no word from the leader.
        if (admitted) {
            if (state.unfinished) FinishReplicationJoin(root);
        } else {
            group.Start(Request("b"));
        }
        const auto membership = Membership(root);
        assert(!identity || membership.identity == *identity);
        // The leader has one entry for it, whatever happened.
        const auto members = group.Members();
        assert(members.members.size() == 2U);
        assert(members.Find(membership.identity)->admitted == membership.admitted);
        auto member = group.Open("b");
        assert(member->Group().joining.load() == (left != Left::kCopied));
        group.Meet(*member);
        if (left != Left::kCopied) group.Copy(*member);
        group.CatchUp(*member);
        Expect(member->Run("GET BLOCK 0 0 FROM t"), Row(7U));
        member.reset();
        assert(LoadFile(root / kUsersFileName) == LoadFile(group.Root("a") / kUsersFileName));
        const auto report = Verified(root);
        for (const auto* pending : {"replication_join_pending", "replication_copy_pending", "replication_install_pending"})
            assert(report.find(pending) == std::string::npos);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--join-child") return JoinChild(argv[2], argv[3]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        CrashBoundaries(argv[0]);
        return 0;
    }
    OnlyThePeerSecretAsks();
    EqualAnswersAreAuditedOnce();
    TheLeaderAdmitsOnce();
    ANameIsTakenOnlyFromALostLearner();
    WaitingServersAreInOrder();
    FollowersNameTheLeader();
    ALeaderChangeAdmitsOnce();
    AnEmptyDirectoryJoins();
    UsersComeWithTheCopy();
    LoginsBeforeTheCopyAreNoFailures();
    UsedDirectoriesDoNotJoin();
    TheDecisionIsChecked();
    TheJoinerFindsTheLeader();
    TheJoinerDoesNotSlowDown();
    return 0;
}
