// How a group finds the leader of another one and keeps the connection to it
// (docs/protocol/cluster.md, Between groups), and the thread that keeps the endpoints in
// the group's own record current.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "chunk_connection.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cluster_link.hpp"
#include "cluster_report.hpp"
#include "group_test_server.hpp"
#include "range_records.hpp"
#include "replication_cluster.hpp"
#include "replication_peer_secret.hpp"
#include "replication_range_steps.hpp"
#include "tls_test_utils.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;

const ReplicationStatement kProbe{"CLUSTER PROBE", std::nullopt};

std::shared_ptr<const PeerSecret> Secret(const std::filesystem::path& path, std::string_view line) {
    std::ofstream(path) << line << '\n';
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    return std::make_shared<const PeerSecret>(path.string(), PeerSecret::Kind::kCluster);
}

// Three members whose endpoints are relays.
struct Fixture {
    std::array<Relay, 3> relays{};
    Cluster group;
    std::shared_ptr<const PeerSecret> secret;

    Fixture()
        : group(3U, 0U, {}, {relays[0].Uri(), relays[1].Uri(), relays[2].Uri()}),
          secret(Secret(group.temp.path() / "cluster-secret", "a-secret-of-this-cluster")) {
        group.Elect(0U, 1U);
        for (const std::size_t member : {1U, 2U}) group.CatchUp(0U, member);
    }
    std::unique_ptr<Server> Serve(std::size_t member) {
        auto server = std::make_unique<Server>(group, member, nullptr, secret);
        relays[member].Start(server->port());
        return server;
    }
    [[nodiscard]] ReplicationPeerCredentials Credentials() const {
        return {secret, (group.temp.path() / "test-cert.pem").string()};
    }
};

// What stops the question. Empty for an answer.
std::string Failure(ClusterPeer& peer, const std::vector<std::string>& endpoints) {
    try {
        (void)peer.Ask(endpoints, kProbe, {});
    } catch (const std::runtime_error& error) {
        assert(peer.Leader().empty());
        return error.what();
    }
    return {};
}

void TheLeaderAnswers() {
    Fixture f;
    const auto first = f.Serve(0U);
    const auto second = f.Serve(1U);
    // Software SCRAM in Debug and sanitizer builds needs a login budget.
    ClusterPeer peer(kTestGroupId, f.Credentials(), 60s);
    // The record of the group can lack the leader. Another member names it.
    const std::vector<std::string> known{f.relays[1].Uri()};
    for (unsigned int i = 0U; i < 3U; ++i) {
        const auto answer = peer.Ask(known, kProbe, {});
        assert(answer.at("group_id").text == StoreIdHex(kTestGroupId) && answer.at("leads").text == "t");
        assert(answer.at("cluster").text.empty() && peer.Leader() == f.relays[0].Uri());
    }
    // A refusal is an answer too, and no reason for another connection.
    bool refused = false;
    try {
        (void)peer.Ask(known, {"SHOW TABLES", std::nullopt}, {});
    } catch (const ServerReplyError& error) {
        refused = error.reply().find("reason=peer_connection") != std::string_view::npos;
    }
    assert(refused && !peer.Leader().empty());
    assert(f.relays[0].connections() == 1U && f.relays[1].connections() == 1U);

    // The leader goes away and another one follows it.
    f.group.Elect(1U, 2U);
    first->Stop();
    assert(peer.Ask(known, kProbe, {}).at("leads").text == "t" && peer.Leader() == f.relays[1].Uri());
}

void OnlyItsGroupCounts() {
    Fixture f;
    const auto server = f.Serve(0U);
    const std::vector<std::string> known{f.relays[0].Uri()};
    auto other = kTestGroupId;
    other.front() ^= 1U;
    ClusterPeer stranger(other, f.Credentials(), 60s);
    ExpectPart(Failure(stranger, known), "the server is in another group");
    // The search does not begin again at once.
    ExpectPart(Failure(stranger, known), "the server is in another group");
    assert(f.relays[0].connections() == 1U);

    auto credentials = f.Credentials();
    credentials.secret = Secret(f.group.temp.path() / "other-secret", "a-secret-of-another-one");
    ClusterPeer unknown(kTestGroupId, credentials, 60s);
    ExpectPart(Failure(unknown, known), "does not accept the cluster secret");
    ClusterPeer lost(kTestGroupId, f.Credentials(), 60s);
    ExpectPart(Failure(lost, {}), "it has no endpoint");
}

void AServerThatHangs() {
    Fixture f;
    // Its listener takes the connection, and nobody ever answers.
    const std::vector<std::string> silent{f.relays[2].Uri()};
    test::WriteTestTlsFiles(f.group.temp.path() / "test-cert.pem", f.group.temp.path() / "test-key.pem");
    ClusterPeer hasty(kTestGroupId, f.Credentials(), 200ms);
    ExpectPart(Failure(hasty, silent), "no leader of group " + StoreIdHex(kTestGroupId) + " answers");

    // A stop does not wait for the end of the time.
    ClusterPeer patient(kTestGroupId, f.Credentials(), 600s);
    std::stop_source stop;
    auto asked = std::async(std::launch::async, [&] {
        try {
            (void)patient.Ask(silent, kProbe, stop.get_token());
        } catch (const ChunkConnectionStopped&) {
            return true;
        }
        return false;
    });
    assert(asked.wait_for(50ms) == std::future_status::timeout);
    (void)stop.request_stop();
    assert(asked.wait_for(60s) == std::future_status::ready && asked.get());
}

void TheOwnRecordFollowsTheMembers() {
    Fixture f;
    {
        Session session(f.group.catalogs[0]);
        for (const std::string line : {"ENABLE FEATURE 'range_parts'", "CREATE CLUSTER GROUP 'west'"})
            Expect(f.group.Write(0U, 1U, session, line), "+OK\r\n");
    }
    const bool changed = Of(f.group, 0U, 1U).Records([](const RangeRecords& records) {
        auto next = records;
        next.groups.begin()->second.endpoints = {"chunks://old.example:4242/"};
        return next;
    });
    assert(changed);
    const auto version = f.group.catalogs[0]->Ranges()->cluster.value().version;
    auto worker = StartClusterWorker(*f.group.catalogs[0]);
    Await("the endpoints of the members", [&] {
        (void)f.group[0].SyncLog();
        (void)f.group.Deliver(0U, 1U);
        (void)f.group.Writes(0U).Step();
        return f.group.catalogs[0]->Ranges()->cluster->version != version;
    });
    worker = {};
    const auto records = f.group.catalogs[0]->Ranges();
    const auto now = MemberEndpoints(f.group.Group(0U));
    assert(now.size() == 3U && std::ranges::find(now, f.relays[0].Uri()) != now.end());
    assert(records->cluster->version == version + 1U);
    assert(records->groups.begin()->second.endpoints == now);
}

}  // namespace

int main() {
    // A crash leaves no other trace of the place.
    const auto run = [](const char* name, void (*test)()) {
        std::fprintf(stderr, "RUN %s\n", name);
        std::fflush(stderr);
        test();
    };
    run("TheLeaderAnswers", TheLeaderAnswers);
    run("OnlyItsGroupCounts", OnlyItsGroupCounts);
    run("AServerThatHangs", AServerThatHangs);
    run("TheOwnRecordFollowsTheMembers", TheOwnRecordFollowsTheMembers);
    return 0;
}
