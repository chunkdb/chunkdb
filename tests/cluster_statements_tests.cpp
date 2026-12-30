// CREATE CLUSTER, CREATE RANGE MAP and what a group says about its cluster
// (docs/reference/server/cluster.md, docs/protocol/cluster.md).

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "range_change.hpp"
#include "range_records.hpp"
#include "replication_cluster.hpp"
#include "replication_group.hpp"
#include "replication_range_steps.hpp"
#include "scram.hpp"
#include "test_utils.hpp"
#include "user_registry.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;

std::string Bulk(std::string_view text) { return "$" + std::to_string(text.size()) + "\r\n" + std::string(text) + "\r\n"; }
std::string Pair(std::string_view key, const std::string& value) { return Bulk(key) + value; }
std::string Field(std::string_view key, std::string_view text) { return Bulk(key) + Bulk(text); }

struct Fixture {
    Cluster group;
    std::size_t leading = 0U;
    std::optional<Session> session;

    Fixture() {
        group.Elect(0U, 1U);
        session.emplace(group.catalogs[0]);
    }
    std::string Run(const std::string& line) { return group.Write(leading, leading == 0U ? 1U : 2U, *session, line); }
    [[nodiscard]] std::uint64_t Last() const { return group[leading].Status().last.index; }
    // One statement is one entry, or none.
    void Makes(std::uint64_t entries, const std::string& line) {
        const auto before = Last();
        if (const auto reply = Run(line); reply != "+OK\r\n") Expect(line + ": " + reply, "+OK\r\n");
        if (Last() != before + entries) Expect(line + " made " + std::to_string(Last() - before) + " entries", std::to_string(entries));
    }
    void Refused(const std::string& line, const std::string& want) {
        const auto before = group[leading].Status().last;
        if (const auto reply = Run(line); !reply.starts_with("-ERR " + want)) Expect(line + ": " + reply, want);
        assert(group[leading].Status().last == before);
    }
    void MakeWest() {
        Makes(1U, "ENABLE FEATURE 'range_parts'");
        Makes(1U, "CREATE CLUSTER GROUP 'west'");
    }
    [[nodiscard]] std::shared_ptr<const RangeRecords> Records() const { return group.catalogs[leading]->Ranges(); }
    [[nodiscard]] std::uint64_t Version() const { return Records()->cluster.value().version; }
    [[nodiscard]] std::string GroupId() const { return StoreIdHex(group.Group(0U).membership.group); }
};

void AClusterBegins() {
    Fixture f;
    Expect(f.Run("SHOW CLUSTER"), "%1\r\n" + Field("state", "none"));
    f.Refused("CREATE CLUSTER GROUP 'west'", "INVALID_ARGUMENT reason=feature_disabled");
    f.Makes(1U, "ENABLE FEATURE 'range_parts'");
    f.Refused("CREATE RANGE MAP terrain DIMENSIONS 2", "INVALID_ARGUMENT reason=no_cluster ");
    f.Refused("SHOW RANGE MAP terrain", "INVALID_ARGUMENT reason=no_cluster ");
    f.Refused("SHOW RANGE MAP FOR t", "INVALID_ARGUMENT reason=not_sharded ");
    f.Refused("SHOW RANGE MAP FOR nothing", "NO_TABLE ");
    f.Refused("CREATE CLUSTER GROUP 'West'", "INVALID_ARGUMENT ");
    f.Refused("CREATE CLUSTER GROUP ''", "INVALID_ARGUMENT ");
    f.group.CatchUp(0U, 1U);
    Session follower(f.group.catalogs[1]);
    ExpectPart(follower.Run("CREATE CLUSTER GROUP 'west'"), "reason=not_leader leader_id=a");

    f.Makes(1U, "CREATE CLUSTER GROUP 'west'");
    f.Makes(0U, "CREATE CLUSTER IF NOT EXISTS GROUP 'west'");
    f.Refused("CREATE CLUSTER GROUP 'west'", "INVALID_ARGUMENT reason=cluster_exists ");
    f.Refused("CREATE CLUSTER IF NOT EXISTS GROUP 'east'", "INVALID_ARGUMENT reason=cluster_exists ");
    const auto records = f.Records();
    const auto own = f.group.Group(0U).membership.group;
    assert(records->cluster->group == own && records->cluster->map_group == own && records->cluster->version == 1U);
    auto endpoints = records->groups.at(own).endpoints;
    std::ranges::sort(endpoints);
    assert((endpoints == std::vector<std::string>{"chunks://a.example:4242/", "chunks://b.example:4242/", "chunks://c.example:4242/"}));
    ExpectPart(f.Run("SHOW CLUSTER"), "%8\r\n" + Field("state", "member") + Field("cluster", StoreIdHex(records->cluster->id)) +
        Pair("version", ":1\r\n") + Field("map_group", f.GroupId()) + Field("group", f.GroupId()) + Pair("groups", "*1\r\n%3\r\n") +
        Field("id", f.GroupId()) + Field("name", "west") + Pair("endpoints", "*3\r\n"));
    // A client learns the cluster as it logs in.
    SessionState state;
    const auto hello = f.session->engine->Execute(state, "HELLO 3\r\n");
    assert(hello.starts_with("%16\r\n"));
    ExpectPart(hello, Pair("cluster", "%5\r\n") + Field("id", StoreIdHex(records->cluster->id)) + Field("group", f.GroupId()) +
        Pair("version", ":1\r\n") + Field("map_group", f.GroupId()) + Pair("endpoints", "*3\r\n"));

    // Tables that are not sharded stay as they are.
    assert(Revision(f.Run("SET BLOCK 0 0 IN t n = 5")) != 0U);
}

void MapsAndTheirVersion() {
    Fixture f;
    f.MakeWest();
    f.Makes(1U, "CREATE RANGE MAP terrain DIMENSIONS 2");
    assert(f.Version() == 2U);
    f.Makes(0U, "CREATE RANGE MAP IF NOT EXISTS terrain DIMENSIONS 2");
    f.Refused("CREATE RANGE MAP terrain DIMENSIONS 2", "INVALID_ARGUMENT reason=map_exists ");
    f.Refused("CREATE RANGE MAP IF NOT EXISTS terrain DIMENSIONS 3", "INVALID_ARGUMENT reason=map_exists ");
    f.Makes(1U, "CREATE RANGE MAP caves DIMENSIONS 3");
    f.Makes(1U, "CREATE TABLE world (n u16) CHUNK 4 x 4 IN MAP terrain");
    f.Refused("CREATE TABLE deep (n u16) CHUNK 4 x 4 IN MAP caves", "INVALID_ARGUMENT ");
    assert(f.Version() == 4U && Revision(f.Run("SET BLOCK 100 -100 IN world n = 7")) != 0U);
    // A map without a table has a range that waits for one.
    assert(f.Records()->ranges.size() == 2U && f.Records()->cluster->last_range == 2U);

    const auto id = StoreIdHex(f.Records()->cluster->id);
    std::string groups = Pair("groups", "*1\r\n%3\r\n") + Field("id", f.GroupId()) + Field("name", "west") + Pair("endpoints", "*3\r\n");
    for (const auto& endpoint : f.Records()->groups.begin()->second.endpoints) groups += Bulk(endpoint);
    const auto terrain = "%7\r\n" + Field("cluster", id) + Pair("version", ":4\r\n") + Field("map", "terrain") +
        Pair("dimensions", ":2\r\n") + Pair("tables", "*1\r\n" + Bulk("world")) + groups +
        Pair("nodes", "*1\r\n*3\r\n:3\r\n:1\r\n" + Bulk(f.GroupId()));
    Expect(f.Run("SHOW RANGE MAP terrain"), terrain);
    Expect(f.Run("SHOW RANGE MAP FOR world"), terrain);
    ExpectPart(f.Run("SHOW RANGE MAP caves"), Field("map", "caves") + Pair("dimensions", ":3\r\n") + Pair("tables", "*0\r\n"));
    f.Refused("SHOW RANGE MAP world", "INVALID_ARGUMENT reason=unknown_map ");
    f.Refused("SHOW RANGE MAP FOR t", "INVALID_ARGUMENT reason=not_sharded ");
    // Every member answers from what it has.
    f.group.CatchUp(0U, 1U);
    Session follower(f.group.catalogs[1]);
    Expect(follower.Run("SHOW RANGE MAP terrain"), terrain);

    // Definitions change what SHOW CLUSTER says, and nothing else raises the version.
    f.Makes(1U, "ALTER TABLE world ADD COLUMN x u8 NULL");
    assert(f.Version() == 5U);
    const auto table = f.Records()->tables.at("world");
    ExpectPart(f.Run("SHOW CLUSTER"), Pair("maps", "*2\r\n%3\r\n") + Field("map", "caves") + Pair("dimensions", ":3\r\n") +
        Pair("ranges", ":1\r\n") + "%3\r\n" + Field("map", "terrain") + Pair("dimensions", ":2\r\n") + Pair("ranges", ":1\r\n") +
        Pair("tables", "*1\r\n%5\r\n") + Field("table", "world") + Field("map", "terrain") + Field("id", StoreIdHex(table.id)) +
        Pair("definition", ":2\r\n") + Field("definition_key", StoreIdHex(DefinitionKey(table))));
    f.Makes(1U, "DROP TABLE IF EXISTS never ID '" + StoreIdHex(Number(3U)) + "'");
    (void)f.Run("SET BLOCK 1 1 IN world n = 1");
    assert(f.Version() == 5U);
    f.Makes(1U, "DROP TABLE world");
    assert(f.Version() == 6U);
}

// A split is published with one new version, and its steps before that show nothing.
void ASplitRaisesTheVersionOnce() {
    Fixture f;
    f.MakeWest();
    f.Makes(1U, "CREATE RANGE MAP terrain DIMENSIONS 2");
    f.Makes(1U, "CREATE TABLE world (n u16) CHUNK 4 x 4 IN MAP terrain");
    const auto leader = Of(f.group, 0U, 1U);
    PlanTheSplit(leader);
    BeginImports(leader);
    assert(Freeze(leader));
    HandOverAll(leader);
    assert(f.Version() == 3U);
    PublishTheSplit(leader);
    assert(f.Version() == 4U);
    ExpectPart(f.Run("SHOW RANGE MAP terrain"), Pair("nodes", "*3\r\n*2\r\n:0\r\n:8\r\n*3\r\n:3\r\n:2\r\n" + Bulk(f.GroupId()) +
        "*3\r\n:3\r\n:3\r\n" + Bulk(f.GroupId())));
}

// The next leader and a restart go on with the numbers of the last one.
void ANewLeaderGoesOn() {
    Fixture f;
    f.MakeWest();
    f.Makes(1U, "CREATE RANGE MAP terrain DIMENSIONS 2");
    f.group.Elect(1U, 2U);
    f.leading = 1U;
    f.session.reset();
    f.session.emplace(f.group.catalogs[1]);
    f.Makes(1U, "CREATE RANGE MAP caves DIMENSIONS 3");
    assert(f.Version() == 3U && f.Records()->cluster->last_range == 2U);
    f.session.reset();
    for (const std::size_t member : {0U, 2U}) {
        f.group.CatchUp(1U, member);
        const auto records = *f.group.catalogs[member]->Ranges();
        f.group.Crash(member);
        assert(*f.group.catalogs[member]->Ranges() == records && records == *f.Records());
        f.group.ExpectClean(member);
    }
}

// A restored group has the records of another one, whose cluster may still run.
void ACopyIsNoMemberOfTheCluster() {
    Fixture f;
    f.MakeWest();
    f.Makes(1U, "CREATE RANGE MAP terrain DIMENSIONS 2");
    const auto original = Number(0xeeU);
    const bool changed = Of(f.group, 0U, 1U).Records([&](const RangeRecords& records) {
        auto next = records;
        next.cluster->group = next.cluster->map_group = original;
        const auto own = next.groups.begin()->second;
        next.groups.clear();
        next.groups.emplace(original, own);
        next.maps.at("terrain").map = RangeMap(2U, 1U, original);
        return next;
    });
    assert(changed);
    ExpectPart(f.Run("SHOW CLUSTER"), Field("state", "detached"));
    f.Refused("SHOW RANGE MAP terrain", "INVALID_ARGUMENT reason=range_not_here ");
    f.Refused("CREATE RANGE MAP caves DIMENSIONS 3", "INVALID_ARGUMENT reason=range_not_here ");
    f.Refused("CREATE CLUSTER IF NOT EXISTS GROUP 'west'", "INVALID_ARGUMENT reason=cluster_exists ");
    SessionState state;
    assert(f.session->engine->Execute(state, "HELLO 3\r\n").starts_with("%15\r\n"));
}

// The record of the group can have the endpoints of before a change of its members.
void EndpointsAreThoseOfNow() {
    Fixture f;
    f.MakeWest();
    f.Makes(1U, "CREATE RANGE MAP terrain DIMENSIONS 2");
    const auto own = [&] { return f.Records()->groups.begin()->second.endpoints.front(); };
    SessionState before;
    const auto hello = f.session->engine->Execute(before, "HELLO 3\r\n");
    const auto endpoint = own();
    ExpectPart(hello, Bulk(endpoint));
    const bool changed = Of(f.group, 0U, 1U).Records([&](const RangeRecords& records) {
        auto next = records;
        next.groups.begin()->second.endpoints = {"chunks://old.example:4242/"};
        return next;
    });
    assert(changed && own() != endpoint);
    for (const std::string line : {"SHOW RANGE MAP terrain", "SHOW CLUSTER"}) {
        const auto reply = f.Run(line);
        ExpectPart(reply, Bulk(endpoint));
        assert(reply.find("old.example") == std::string::npos);
    }
    SessionState after;
    const auto now = f.session->engine->Execute(after, "HELLO 3\r\n");
    ExpectPart(now, Bulk(endpoint));
    assert(now.find("old.example") == std::string::npos);

    // The leader brings the record up to date, once and with a new version of the maps.
    const auto version = f.Version();
    const auto refresh = [&] { return f.group.catalogs[0]->RefreshOwnEndpoints(); };
    assert(f.group.Pump(0U, 1U, refresh) && own() == endpoint && f.Version() == version + 1U);
    const auto last = f.Last();
    assert(!refresh() && !f.group.catalogs[1]->RefreshOwnEndpoints() && f.Last() == last);
}

// Another group knows where the maps are.
void AnotherGroupHasTheMaps() {
    Fixture f;
    f.MakeWest();
    const auto maps = Number(0xeeU);
    const bool changed = Of(f.group, 0U, 1U).Records([&](const RangeRecords& records) {
        auto next = records;
        next.cluster->map_group = maps;
        next.cluster->version = 0U;
        GroupRecord other;
        other.name = "maps";
        other.endpoints = {"chunks://m.example:4242/", "chunks://n.example:4242/"};
        next.groups.emplace(maps, other);
        return next;
    });
    assert(changed);
    const auto refusal = "INVALID_ARGUMENT reason=not_map_group map_group=" + StoreIdHex(maps) +
        " endpoints=chunks://m.example:4242/,chunks://n.example:4242/ ";
    f.Refused("SHOW RANGE MAP terrain", refusal);
    f.Refused("CREATE RANGE MAP terrain DIMENSIONS 2", refusal);
    ExpectPart(f.Run("SHOW CLUSTER"), Pair("version", "_\r\n") + Field("map_group", StoreIdHex(maps)));
}

void RightsOfTheStatements() {
    Fixture f;
    f.MakeWest();
    f.Makes(1U, "CREATE RANGE MAP terrain DIMENSIONS 2");
    f.Makes(1U, "CREATE TABLE world (n u16) CHUNK 4 x 4 IN MAP terrain");
    EngineConfig config;
    config.users = std::make_shared<UserRegistry>(f.group.Path(0U), std::nullopt, std::array<std::uint8_t, 32>{});
    CommandEngine engine(std::move(config), f.group.catalogs[0]);
    const auto run = [&](SessionState& state, const std::string& line, const Parameters& parameters = {}) {
        return f.group.Pump(0U, 1U, [&] { return engine.Execute(state, line + "\r\n", parameters); });
    };
    const auto open = [&](const std::string& user) {
        auto state = std::make_unique<SessionState>();
        const auto login = scram::StartClientLogin(user, scram::NewNonce());
        const auto first = run(*state, "HELLO 3 USER " + user + " $1", {login.first});
        assert(first.starts_with("+SCRAM "));
        const auto end = scram::FinishClientLogin(login, "secret", first.substr(7U, first.size() - 9U));
        assert(run(*state, "AUTH $1", {end.message}).starts_with('%'));
        return state;
    };
    const auto admin = open("admin");
    const auto reader = open("reader");
    for (const std::string line : {"SHOW CLUSTER", "CREATE RANGE MAP caves DIMENSIONS 3", "CREATE CLUSTER GROUP 'x'"})
        ExpectPart(run(*reader, line), "PERMISSION_DENIED");
    // Without a right on a table of the map nothing says that the map exists.
    ExpectPart(run(*reader, "SHOW RANGE MAP terrain"), "reason=unknown_map");
    ExpectPart(run(*reader, "SHOW RANGE MAP nothing"), "reason=unknown_map");
    ExpectPart(run(*reader, "SHOW RANGE MAP FOR world"), "NO_TABLE");
    Expect(run(*admin, "GRANT READ ON world TO reader"), "+OK\r\n");
    ExpectPart(run(*reader, "SHOW RANGE MAP terrain"), Field("map", "terrain"));
    ExpectPart(run(*reader, "SHOW RANGE MAP FOR world"), Field("map", "terrain"));
    // It names only the tables that the user may read.
    Expect(run(*admin, "CREATE TABLE hidden (n u16) CHUNK 4 x 4 IN MAP terrain"), "+OK\r\n");
    for (const std::string line : {"SHOW RANGE MAP terrain", "SHOW RANGE MAP FOR world"}) {
        ExpectPart(run(*reader, line), Pair("tables", "*1\r\n" + Bulk("world")));
        ExpectPart(run(*admin, line), Pair("tables", "*2\r\n" + Bulk("hidden") + Bulk("world")));
    }
    Expect(run(*admin, "CREATE RANGE MAP caves DIMENSIONS 3"), "+OK\r\n");
    ExpectPart(run(*reader, "SHOW RANGE MAP caves"), "reason=unknown_map");
    ExpectPart(run(*admin, "SHOW RANGE MAP caves"), Field("map", "caves"));
}

void AServerWithoutAGroup() {
    test::ScopedTempDir directory("chunkdb-no-cluster");
    CatalogConfig config;
    config.data_dir = directory.path();
    Session session(std::make_shared<TableCatalog>(config));
    Expect(session.Run("SHOW CLUSTER"), "%1\r\n" + Field("state", "none"));
    for (const std::string line : {"CREATE CLUSTER GROUP 'west'", "CREATE RANGE MAP terrain DIMENSIONS 2"})
        ExpectPart(session.Run(line), "a cluster needs a replication group");
    ExpectPart(session.Run("SHOW RANGE MAP terrain"), "reason=no_cluster");
}

}  // namespace

int main() {
    AClusterBegins();
    MapsAndTheirVersion();
    ASplitRaisesTheVersionOnce();
    ANewLeaderGoesOn();
    ACopyIsNoMemberOfTheCluster();
    EndpointsAreThoseOfNow();
    AnotherGroupHasTheMaps();
    RightsOfTheStatements();
    AServerWithoutAGroup();
    return 0;
}
