#pragma once

// A replication group whose servers joined one after another, in one process. As in
// replication_cluster.hpp every message, log sync and application is an explicit
// step, and the clock moves only when a test moves it.
//
// Every server has a label, which is also the name of its directory. The member ID
// can differ, because a new server can come under the member ID of a lost one.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "feature_flags.hpp"
#include "login_helpers.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"
#include "replication_push.hpp"
#include "replication_snapshot.hpp"
#include "replication_startup.hpp"
#include "replication_transfer.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"

namespace chunkdb::replication_test {

// One running server, without the threads of chunkdb_server.
struct JoinedServer {
    std::shared_ptr<TableCatalog> catalog;
    CommandEngine engine;

    explicit JoinedServer(CatalogConfig config)
        : catalog(std::make_shared<TableCatalog>(std::move(config))),
          engine(EngineConfig{.require_auth = false, .txn_max_duration = 60s}, catalog) {}
    [[nodiscard]] const ReplicationGroup& Group() const { return *catalog->replication_group(); }
    [[nodiscard]] ReplicationElection& Election() const { return *Group().election; }
    [[nodiscard]] ReplicationWrites& Writes() const { return *Group().writes; }
    [[nodiscard]] const MemberIdentity& Identity() const { return Group().membership.identity; }
    [[nodiscard]] ElectionStatus Status() const { return Election().Status(); }
    // In a session of its own, because a session belongs to the term of its login.
    std::string Run(const std::string& line) {
        SessionState session;
        assert(engine.Execute(session, "HELLO 3\r\n").starts_with('%'));
        return engine.Execute(session, line + "\r\n");
    }
};

class JoinedGroup {
  public:
    using Path = std::filesystem::path;
    using Labels = std::vector<std::string>;

    ElectionClock::time_point now{};

    // The server "a" with a table, as the only member.
    JoinedGroup() {
        {
            Session session(std::make_shared<TableCatalog>(Standalone("a")));
            Expect(session.Run("CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n");
        }
        auto request = Request("a");
        request.peers.clear();
        request.create = true;
        const FirstAdministrator admin{"admin",
            test::PrepareLoginVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations)};
        CreateReplicationGroup(Standalone("a"), admin, request);
        Start("a");
        Elect("a");
    }
    // The servers of a group that was saved, led by the first one.
    JoinedGroup(const Path& saved, const Labels& labels, std::uint64_t written,
        std::chrono::milliseconds handover_pause = 60s) : written_(written), handover_pause_(handover_pause) {
        for (const auto& label : labels) CopyDirectory(saved / label, Root(label));
        for (const auto& label : labels) Start(label);
        Elect(labels.front());
        Pass(5 * kReplicationHeartbeat);
    }
    JoinedGroup(const JoinedGroup&) = delete;
    JoinedGroup& operator=(const JoinedGroup&) = delete;

    [[nodiscard]] Path Root(const std::string& label) const { return temp_.path() / label; }
    [[nodiscard]] JoinedServer& operator[](std::string_view label) const {
        const auto found = servers_.find(label);
        assert(found != servers_.end());
        return *found->second;
    }
    [[nodiscard]] bool Runs(const std::string& label) const { return servers_.contains(label); }
    [[nodiscard]] static std::string Endpoint(const std::string& member) {
        return "chunks://" + member + ".example:4242/";
    }

    void Start(const std::string& label) {
        auto config = Standalone(label);
        config.maintenance_workers = 1U;
        config.expiry_interval = 0ms;
        ReplicationOptions replication;
        replication.election.now = [this] { return now; };
        replication.election.seed = 10U + static_cast<unsigned char>(label.front());
        replication.writes = {.quorum_timeout = 60s, .retain_bytes = 64U * 1024U * 1024U, .handover_time = 60s,
            .handover_pause = handover_pause_};
        config.replication = std::make_shared<const ReplicationOptions>(std::move(replication));
        servers_[label] = std::make_unique<JoinedServer>(std::move(config));
        labels_[servers_.at(label)->Identity()] = label;
        Link();
    }
    // Leaves the files as they were at this moment, as a killed process does.
    void Kill(const std::string& label) {
        const auto copy = temp_.path() / "killed";
        CopyDirectory(Root(label), copy);
        Unlink(label);
        servers_.erase(label);
        std::filesystem::remove_all(Root(label));
        std::filesystem::rename(copy, Root(label));
    }
    void Lose(const std::string& label) {
        Unlink(label);
        servers_.erase(label);
        std::filesystem::remove_all(Root(label));
    }
    // Stops all servers and keeps their directories for later groups.
    void Save(const Path& target) {
        const auto labels = Running();
        servers_.clear();
        for (const auto& label : labels) CopyDirectory(Root(label), target / label);
    }
    [[nodiscard]] std::uint64_t written() const noexcept { return written_; }

    // No message passes between a server that is cut off and any other one.
    void Cut(const std::string& label) {
        Unlink(label);
        cut_.insert(label);
    }
    void Heal(const std::string& label) {
        cut_.erase(label);
        Link();
    }

    [[nodiscard]] Labels Running() const {
        Labels labels;
        for (const auto& server : servers_) labels.push_back(server.first);
        return labels;
    }
    [[nodiscard]] std::string Leader() const {
        for (const auto& [label, server] : servers_)
            if (!cut_.contains(label) && Serves(*server))
                return label;
        assert(false && "the group has no leader");
        return {};
    }
    [[nodiscard]] ElectionStatus Status() const { return (*this)[Leader()].Status(); }
    // The labels of the committed members of one kind, as `label` knows them.
    [[nodiscard]] std::string Voters(const std::string& label) const {
        return Names(label, [](const MemberRecord& member) { return member.voter; });
    }
    [[nodiscard]] std::string Learners(const std::string& label) const {
        return Names(label, [](const MemberRecord& member) { return !member.voter && !member.incoming; });
    }
    [[nodiscard]] std::string Voters() const { return Voters(Leader()); }
    [[nodiscard]] std::string Learners() const { return Learners(Leader()); }
    [[nodiscard]] std::uint64_t Tolerated() const { return Status().failures_tolerated.value(); }

    void Sync(const std::string& label) const {
        while ((*this)[label].Election().SyncLog()) {}
    }
    void Apply(const std::string& label) const {
        auto& server = (*this)[label];
        if (server.Group().joining.load()) return;
        while (server.Writes().Step()) {}
        (void)server.Writes().AwaitTableChange();
    }
    // One request and its receipt, which can get lost.
    bool Deliver(const std::string& from, const std::string& to, bool answered = true) const {
        if (!Reaches(from, to)) return false;
        auto& sender = (*this)[from];
        auto& receiver = (*this)[to];
        const auto request = sender.Election().Request(receiver.Identity());
        if (!request) return false;
        const auto reply = receiver.Election().Receive(sender.Identity(), sender.Election().instance, *request);
        if (answered) sender.Election().Observe(receiver.Identity(), *request, reply);
        return reply.accepted;
    }
    // Every leader syncs its log and sends once to each other member, a candidate asks
    // for the votes, and all apply what is committed.
    void Turn() {
        Link();
        const auto labels = Running();
        for (const auto& from : labels) {
            const auto role = (*this)[from].Status().role;
            if (role != "leader" && role != "candidate") continue;
            Sync(from);
            for (const auto& to : labels) (void)Deliver(from, to);
        }
        for (const auto& label : labels) Apply(label);
        // Never two leaders in one term, whatever happens to the members.
        for (const auto& label : labels) {
            const auto status = (*this)[label].Status();
            if (!status.serving) continue;
            const auto led = leaders_.emplace(status.state.term, (*this)[label].Identity());
            assert(led.first->second == (*this)[label].Identity());
        }
    }
    // Time goes by in heartbeats. Only leaders look at the clock, so no other member
    // starts an election.
    template <class Watch>
    void Pass(ElectionClock::duration time, const Watch& watch) {
        const auto end = now + time;
        while (now < end) {
            now = std::min(end, now + kReplicationHeartbeat);
            Turn();
            for (const auto& label : Running())
                if ((*this)[label].Status().role == "leader") (*this)[label].Election().Tick();
            watch();
        }
    }
    void Pass(ElectionClock::duration time) {
        Pass(time, [] {});
    }
    void Elect(const std::string& label) {
        Link();
        auto& election = (*this)[label].Election();
        for (unsigned int i = 0U; i < 8U && election.Status().role != "leader"; ++i) {
            now = std::max(now, election.Status().deadline);
            election.Tick();
            for (const auto& voter : Running())
                if (voter != label && election.Status().role == "candidate") (void)Deliver(label, voter);
        }
        assert(election.Status().role == "leader");
        // A leader of an earlier term still serves that one until it applies.
        for (unsigned int i = 0U; i < 64U && !Serves((*this)[label]); ++i) Turn();
        assert(Serves((*this)[label]));
    }

    // Whether it takes writes as the leader of its present term.
    [[nodiscard]] static bool Serves(const JoinedServer& server) {
        const auto status = server.Status();
        return status.role == "leader" && server.Writes().ServingTerm() == status.state.term;
    }

    // Runs a statement on the leader while the group goes on.
    std::string Run(const std::string& line) {
        auto& leader = (*this)[Leader()];
        auto reply = std::async(std::launch::async, [&] { return leader.Run(line); });
        while (reply.wait_for(0s) != std::future_status::ready) {
            Turn();
            std::this_thread::yield();
        }
        return reply.get();
    }
    std::string Alter(const std::string& change) { return Run("ALTER REPLICATION GROUP " + change); }
    // Writes one more block, which the group acknowledges.
    void Write() {
        const auto n = std::to_string(written_ + 1U);
        (void)Revision(Run("SET BLOCK " + n + " 0 IN t n = " + n));
        ++written_;
    }
    void ExpectData(const std::string& label) const {
        for (std::uint64_t n = 1U; n <= written_; ++n)
            Expect((*this)[label].Run("GET BLOCK " + std::to_string(n) + " 0 FROM t"), Row(n));
    }

    // A server with this directory asks the leader once for a place.
    ReplicationJoin::Step Ask(const std::string& label, const std::string& member, bool learner = false) const {
        std::filesystem::create_directories(Root(label));
        auto& engine = (*this)[Leader()].engine;
        SessionState peer;
        assert(engine.Execute(peer, "HELLO 3\r\n").starts_with('%'));
        peer.peer_login = true;
        auto request = Request(member);
        request.learner = learner;
        ReplicationJoin join(Root(label), request,
            [&](const std::string&, const ReplicationJoinRequest& asked, std::stop_token) {
                const auto statement = ReplicationJoinStatement(asked);
                const auto& record = statement.parameter.value();
                const Parameters parameters{std::string(record.begin(), record.end())};
                const auto reply = engine.Execute(peer, statement.line + "\r\n", parameters);
                if (!reply.starts_with('-')) return ReadJoinReply(Fields(reply));
                ReplicationJoinAnswer refused;
                refused.state = ReplicationJoinAnswer::State::kRefused;
                refused.detail = reply;
                return refused;
            });
        const auto probe = engine.Execute(peer, "REPLICATION PROBE\r\n");
        const std::array<ReplicationProbeAnswer, 1U> answers{ReadProbeReply(Endpoint("a"), Fields(probe))};
        return join.Ask(answers, 0U, {});
    }
    // The way of an empty directory to a member with a copy of the tables. No time
    // goes by.
    void Bring(const std::string& label, const std::string& member, bool learner = false) {
        bool admitted = false;
        for (unsigned int i = 0U; i < 8U && !admitted; ++i) {
            admitted = Ask(label, member, learner).admitted;
            if (!admitted) Turn();
        }
        assert(admitted);
        FinishReplicationJoin(Root(label));
        Start(label);
        Turn();
        Copy(label);
        for (unsigned int i = 0U; i < 3U; ++i) Turn();
        assert(!(*this)[label].Group().joining.load());
    }
    void Bring(const std::string& label) { Bring(label, label); }

  private:
    template <class Selects>
    [[nodiscard]] std::string Names(const std::string& label, const Selects& selects) const {
        std::set<std::string> names;
        const auto status = (*this)[label].Status();
        for (const auto& member : status.members->members) {
            if (!selects(member)) continue;
            const auto found = labels_.find(member.identity);
            names.insert(found == labels_.end() ? "?" : found->second);
        }
        std::string text;
        for (const auto& name : names) text += name;
        return text;
    }
    [[nodiscard]] CatalogConfig Standalone(const std::string& label) const {
        CatalogConfig config;
        config.data_dir = Root(label);
        return config;
    }
    [[nodiscard]] static ReplicationStartupRequest Request(const std::string& member) {
        ReplicationStartupRequest request;
        request.member = member;
        request.endpoint = Endpoint(member);
        request.peers.push_back(Endpoint("a"));
        return request;
    }
    // A map reply as a connection to a peer reads it.
    [[nodiscard]] static ChunkReplyMap Fields(const std::string& reply) {
        if (!reply.starts_with('%')) Expect(reply, "a map");
        const auto map = DecodeReplicationValue(reply);
        ChunkReplyMap fields;
        for (std::size_t i = 0U; i < map.items.size(); i += 2U) {
            const auto& value = map.items[i + 1U];
            ChunkReplyField field;
            field.type = value.type;
            const bool number = value.type == ':' || value.type == '(';
            field.text = number ? std::to_string(value.unsigned_value) : std::string(value.text);
            fields.emplace(std::string(map.items[i].text), std::move(field));
        }
        return fields;
    }
    [[nodiscard]] bool Reaches(const std::string& from, const std::string& to) const {
        return from != to && Runs(from) && Runs(to) && !cut_.contains(from) && !cut_.contains(to);
    }
    // Every server connects to each one that it knows, as the threads of
    // chunkdb_server do.
    void Link() const {
        for (const auto& [from, here] : servers_)
            for (const auto& [to, there] : servers_)
                if (Reaches(from, to)) Dial(*here, *there);
    }
    static void Dial(const JoinedServer& here, const JoinedServer& there) {
        using Introduction = ReplicationElection::Introduction;
        const auto& to = there.Identity();
        if (!here.Election().Member(to)) return;
        const auto answer = there.Election().Introduce(here.Election().Self());
        if (answer == Introduction::kRemoved) {
            (void)here.Election().NoteRemoved();
            here.Election().SetPeerInstance(to, {});
            return;
        }
        assert(answer == Introduction::kMember);
        here.Election().SetPeerInstance(to, there.Election().instance,
            {kReplicationEntryVersion, kKnownFeatures.incompat});
    }
    void Unlink(const std::string& label) const {
        const auto& gone = (*this)[label];
        for (const auto& [name, server] : servers_) {
            if (name == label) continue;
            server->Election().SetPeerInstance(gone.Identity(), {});
            gone.Election().SetPeerInstance(server->Identity(), {});
        }
    }
    // The member asks for the leader's directory and installs it.
    void Copy(const std::string& label) const {
        auto& leader = (*this)[Leader()];
        auto& member = (*this)[label];
        const auto wanted = member.Election().WantedDirectory().value();
        SessionState peer;
        assert(leader.engine.Execute(peer, "HELLO 3\r\n").starts_with('%'));
        peer.replication_peer = std::make_shared<const MemberRecord>(member.Election().Self());
        const ReplicationQuery query = [&](std::string_view statement) {
            return Fields(leader.engine.Execute(peer, std::string(statement) + "\r\n"));
        };
        const auto receive = [&] {
            auto observed = wanted.position.index;
            return ReceiveReplicationSnapshot(member.Group().membership, query, wanted.term, observed);
        };
        // The first request only starts the copy, unless one of this term is there.
        std::optional<ReceivedSnapshot> snapshot;
        try {
            snapshot.emplace(receive());
        } catch (const ReplicationCopyPending&) {
            leader.Writes().MakeCopy();
            snapshot.emplace(receive());
        }
        member.catalog->InstallElectionDirectory(wanted, *snapshot,
            [&](const ReplicationTree& tree, const TableNamespace& names) {
                StageTreeFromPeer(Root(label), query, tree, names,
                    [&](const ReplicationTreeProgress& progress) { member.Election().NoteCopied(progress); });
            });
    }

    const test::ScopedTempDir temp_{"chunkdb-joined"};
    std::map<std::string, std::unique_ptr<JoinedServer>, std::less<>> servers_{};
    std::map<MemberIdentity, std::string> labels_{};
    std::set<std::string> cut_{};
    std::map<std::uint64_t, MemberIdentity> leaders_{};
    std::uint64_t written_ = 0U;
    std::chrono::milliseconds handover_pause_ = 60s;
};

}  // namespace chunkdb::replication_test
