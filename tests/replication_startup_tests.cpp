// How a server comes into a replication group: which of
// several servers creates the group, what the others answer while they wait, and
// how a directory with or without tables becomes a group of one.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "backup.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "crypto.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "feed_slots.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_genesis.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"
#include "replication_peer_secret.hpp"
#include "replication_push.hpp"
#include "replication_startup.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "slot_watch.hpp"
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
using State = ReplicationProbeAnswer::State;
using Kind = ReplicationStartupChoice::Kind;

constexpr std::string_view kSecret = "a-secret-of-this-group";

std::string Endpoint(const std::string& name) { return "chunks://" + name + ".example:4242/"; }

ReplicationStartupRequest Request(const std::string& name, bool create, const std::vector<std::string>& peers = {}) {
    ReplicationStartupRequest request;
    request.member = name;
    request.endpoint = Endpoint(name);
    for (const auto& peer : peers) request.peers.push_back(Endpoint(peer));
    request.create = create;
    return request;
}

FirstAdministrator Administrator() {
    return {"admin", scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations)};
}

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
ChunkReplyMap Fields(const ReplicationPushValue& map) {
    assert(map.type == '%');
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

const ReplicationPushValue& Item(const ReplicationPushValue& map, std::string_view key) {
    assert(map.type == '%');
    for (std::size_t i = 0U; i < map.items.size(); i += 2U)
        if (map.items[i].text == key) return map.items[i + 1U];
    Expect("no field " + std::string(key), "a field");
    std::abort();
}

ReplicationProbeAnswer Ask(const std::string& endpoint, const ReplicationWaiting& server) {
    std::string reply;
    server.AppendProbe(reply);
    return ReadProbeReply(endpoint, Fields(DecodeReplicationValue(reply)));
}

std::string Reason(const ReplicationWaiting& server) {
    std::string reply;
    server.AppendStatus(reply);
    return std::string(Item(DecodeReplicationValue(reply), "reason").text);
}

ReplicationProbeAnswer Waiting(const std::string& name, const std::string& list, bool create = true, bool tables = false) {
    ReplicationProbeAnswer answer;
    answer.endpoint = answer.own_endpoint = Endpoint(name);
    answer.member = name;
    answer.create = create;
    answer.tables = tables;
    answer.peers = list;
    return answer;
}

ReplicationProbeAnswer Member(const std::string& name, const StoreId& group) {
    ReplicationProbeAnswer answer;
    answer.endpoint = answer.own_endpoint = Endpoint(name);
    answer.member = name;
    answer.state = State::kMember;
    answer.group = StoreIdHex(group);
    return answer;
}

ReplicationProbeAnswer Silent(const std::string& name) {
    ReplicationProbeAnswer answer;
    answer.endpoint = Endpoint(name);
    answer.failure = "connection refused";
    return answer;
}

// The same peers in another order, with or without the server itself, are one list.
void EqualListsHaveOneDigest() {
    const auto a = Request("a", true, {"a", "b", "c"});
    const auto b = Request("b", true, {"c", "a"});
    assert(ReplicationPeerListDigest(a) == ReplicationPeerListDigest(b));
    assert(ReplicationPeerListDigest(a) != ReplicationPeerListDigest(Request("a", true, {"b"})));
    const std::vector<std::string> others{Endpoint("b"), Endpoint("c")};
    assert(OtherReplicationPeers(a) == others);
    auto twice = Request("a", true, {"b", "b"});
    twice.peers.push_back("chunks://A.example.:4242/");
    assert(OtherReplicationPeers(twice).size() == 1U);
}

void OneServerIsChosen() {
    const auto request = Request("b", true, {"a", "b", "c"});
    const auto list = ReplicationPeerListDigest(request);
    const auto choose = [&](const ReplicationStartupRequest& asked, bool tables,
                            const std::vector<ReplicationProbeAnswer>& answers) {
        return ChooseReplicationStart(asked, tables, answers);
    };
    const auto waits = [&](std::string_view reason, bool tables, const std::vector<ReplicationProbeAnswer>& answers) {
        const auto choice = choose(request, tables, answers);
        assert(choice.kind == Kind::kWait);
        Expect(std::string(choice.reason), reason);
        assert(!choice.detail.empty());
    };
    StoreId group{};
    group.fill(7U);
    StoreId other{};
    other.fill(8U);

    // The lower name creates, and only a server that was told to counts.
    waits("other_creator", false, {Waiting("a", list), Waiting("c", list)});
    assert(choose(request, false, {Waiting("a", list, false), Waiting("c", list)}).kind == Kind::kCreate);
    // Tables come before names.
    assert(choose(request, true, {Waiting("a", list), Waiting("c", list)}).kind == Kind::kCreate);
    waits("other_creator", false, {Waiting("a", list, false), Waiting("c", list, true, true)});
    waits("several_with_tables", true, {Waiting("a", list), Waiting("c", list, true, true)});
    waits("several_with_tables", false, {Waiting("a", list, true, true), Waiting("c", list, true, true)});
    // Whoever does not answer could have a group.
    waits("peer_unreachable", false, {Silent("a"), Waiting("c", list)});
    waits("peer_list_differs", false, {Waiting("a", list, false), Waiting("c", "another")});
    waits("equal_names", false, {Waiting("a", list, false), Waiting("a", list, false)});
    auto same = Waiting("a", list, false);
    same.member = "b";
    waits("equal_names", false, {same, Waiting("c", list)});
    auto alias = Waiting("c", list);
    alias.own_endpoint = Endpoint("d");
    waits("peer_endpoint", false, {Waiting("a", list, false), alias});
    auto creating = Waiting("c", list);
    creating.state = State::kCreating;
    waits("other_creator", false, {Waiting("a", list, false), creating});

    // The others still remember a group whose member came back without its volume.
    auto witness = Waiting("c", list);
    witness.known_group = StoreIdHex(group);
    waits("group_known", false, {Waiting("a", list, false), witness});
    waits("group_known", true, {Silent("a"), witness});
    assert(choose(request, false, {Member("a", group), witness}).kind == Kind::kJoin);

    // A server that lost its disk finds the group that it was in, whatever the
    // others say.
    const std::vector<ReplicationProbeAnswer> found{Silent("a"), Member("c", group)};
    const auto join = choose(request, false, found);
    assert(join.kind == Kind::kJoin && join.peer == 1U && join.reason == "group_found");
    const auto refused = choose(request, true, found);
    assert(refused.kind == Kind::kRefuse);
    ExpectPart(refused.detail, "this directory has tables");
    waits("several_groups", false, {Member("a", group), Member("c", other)});
    auto guarded = request;
    guarded.group = other;
    assert(choose(guarded, false, {Member("a", group), Member("c", other)}).peer == 1U);
    const auto strange = choose(guarded, false, {Member("a", group), Waiting("c", list)});
    assert(strange.kind == Kind::kWait && strange.reason == "group_mismatch");
    // A group that has to exist is never created.
    const auto named = choose(guarded, false, {Waiting("a", list, false), Waiting("c", list)});
    assert(named.kind == Kind::kWait && named.reason == "no_group");
    // So it is for a server that only joins.
    const auto joiner = choose(Request("b", false, {"a", "c"}), false, {Waiting("a", list), Silent("c")});
    assert(joiner.kind == Kind::kWait && joiner.reason == "no_group");
    ExpectPart(joiner.detail, "connection refused");
}

void RequestsAreChecked() {
    const ReplicationDirectoryState empty;
    ReplicationDirectoryState populated;
    populated.tables = true;
    CheckReplicationStartup({}, populated);
    CheckReplicationStartup(Request("a", true), populated);
    CheckReplicationStartup(Request("a", false, {"a", "b"}), empty);
    Refused("needs --replication-create", [&] { CheckReplicationStartup(Request("a", false, {"a"}), empty); });
    Refused("this directory has tables", [&] { CheckReplicationStartup(Request("a", false, {"b"}), populated); });
    auto request = Request("a", true);
    request.group = kTestGroupId;
    Refused("only --replication-peers can find it", [&] { CheckReplicationStartup(request, empty); });
    request = Request("a", true);
    request.endpoint.clear();
    Refused("--replication-endpoint", [&] { CheckReplicationStartup(request, empty); });
    request.endpoint = "chunk://a.example:4242/";
    Refused("endpoints must be chunks://", [&] { CheckReplicationStartup(request, empty); });
    request = Request("not a name", true);
    Refused("invalid member name", [&] { CheckReplicationStartup(request, empty); });

    // A member takes the same flags again, and no others.
    ReplicationDirectoryState member;
    member.membership.emplace();
    member.membership->group = kTestGroupId;
    member.membership->local_member = "a";
    member.membership->endpoint = Endpoint("a");
    CheckReplicationStartup(Request("a", true, {"a", "b"}), member);
    CheckReplicationStartup({}, member);
    Refused("belongs to the member 'a'", [&] { CheckReplicationStartup(Request("b", true), member); });
    request = Request("a", true);
    request.endpoint = Endpoint("moved");
    Refused("the endpoint of a member cannot change", [&] { CheckReplicationStartup(request, member); });
    request = Request("a", true);
    request.group.emplace();
    request.group->fill(1U);
    Refused("belongs to the replication group", [&] { CheckReplicationStartup(request, member); });
}

// Both may create, and both ask all the time.
void OneOfTwoServersCreates() {
    ReplicationWaiting a(Request("a", true, {"b"}), false);
    ReplicationWaiting b(Request("b", true, {"a"}), false);
    std::stop_source stop;
    std::atomic<bool> member{false};
    StoreId group{};
    group.fill(7U);
    auto second = std::async(std::launch::async, [&] {
        return b.AwaitCreate([&](const std::string& endpoint, std::stop_token) {
            return member.load() ? Member("a", group) : Ask(endpoint, a);
        }, stop.get_token(), 1ms);
    });
    const bool first = a.AwaitCreate([&](const std::string& endpoint, std::stop_token) { return Ask(endpoint, b); },
        stop.get_token(), 1ms);
    assert(first && Ask(Endpoint("a"), a).state == State::kCreating);
    while (Reason(b) != "other_creator") std::this_thread::yield();
    member.store(true);
    while (Reason(b) != "group_found") std::this_thread::yield();
    assert(second.wait_for(0s) == std::future_status::timeout);
    stop.request_stop();
    assert(!second.get());
}

// A server that names a group creates none, so the others do not wait for it.
void ANamedGroupIsNotCreated() {
    auto request = Request("a", true, {"b"});
    request.group = kTestGroupId;
    const ReplicationWaiting a(request, false);
    const auto answer = Ask(Endpoint("a"), a);
    assert(!answer.create);
    const std::vector<ReplicationProbeAnswer> answers{answer};
    assert(ChooseReplicationStart(Request("b", true, {"a"}), false, answers).kind == Kind::kCreate);
}

// The only member of a group comes back on an empty disk, as a server that may
// create one. Neither it nor the server that saw the group does.
void AGroupThatWasSeenIsRemembered() {
    StoreId group{};
    group.fill(7U);
    ReplicationWaiting b(Request("b", true, {"a"}), false);
    const auto list = ReplicationPeerListDigest(Request("a", true, {"b"}));
    assert(Ask(Endpoint("b"), b).known_group.empty());
    std::stop_source stop;
    unsigned int asked = 0U;
    const bool created = b.AwaitCreate([&](const std::string&, std::stop_token) {
        if (++asked == 4U) stop.request_stop();
        return asked == 1U ? Member("a", group) : Waiting("a", list, false);
    }, stop.get_token(), 1ms);
    assert(!created && Reason(b) == "group_known");
    const auto witness = Ask(Endpoint("b"), b);
    assert(witness.known_group == StoreIdHex(group));
    const std::vector<ReplicationProbeAnswer> answers{witness};
    const auto choice = ChooseReplicationStart(Request("a", true, {"b"}), false, answers);
    assert(choice.kind == Kind::kWait && choice.reason == "group_known");
}

// The text of a peer can change with every answer. That is no news, so the log has
// one line, and the server asks less and less often. Nor can the text make lines.
void EqualAnswersAreNoNews() {
    std::vector<std::string> lines;
    SetLogSinkForTests([&](const std::string& line) { lines.push_back(line); });
    ReplicationWaiting b(Request("b", true, {"a"}), false);
    std::stop_source stop;
    std::vector<std::chrono::steady_clock::time_point> asked;
    assert(!b.AwaitCreate([&](const std::string& endpoint, std::stop_token) {
        asked.push_back(std::chrono::steady_clock::now());
        if (asked.size() == 5U) stop.request_stop();
        ReplicationProbeAnswer answer;
        answer.endpoint = endpoint;
        answer.failure = "retry_after_ms=" + std::to_string(asked.size()) + "\nforged line\r\x1b";
        return answer;
    }, stop.get_token(), 10ms));
    ResetLogSinkForTests();
    assert(lines.size() == 1U && lines.front().find_first_of("\n\r\x1b") == std::string::npos);
    ExpectPart(lines.front(), "retry_after_ms=1\\x0aforged line\\x0d\\x1b");
    // After the first news 10, 20, 40 and 80 ms.
    assert(asked.back() - asked[3U] >= 80ms && asked[1U] - asked[0U] >= 10ms);
}

void DamagedProbeRepliesAreRefused() {
    const auto field = [](char type, const std::string& text) {
        ChunkReplyField value;
        value.type = type;
        value.text = text;
        return value;
    };
    ChunkReplyMap reply;
    reply.emplace("state", field('$', "member"));
    reply.emplace("member_id", field('$', "a"));
    reply.emplace("endpoint", field('$', Endpoint("a")));
    reply.emplace("group_id", field('$', std::string(kTestGroup)));
    reply.emplace("genesis", field('$', std::string(64U, '0')));
    reply.emplace("leader_endpoint", field('$', ""));
    reply.emplace("features", field(':', "1"));
    assert(ReadProbeReply(Endpoint("a"), reply).group == kTestGroup);
    for (const auto* group : {"", "a0123456789abcdef0123456789abcd", "a0123456789abcdef0123456789abcd\n"}) {
        reply.at("group_id").text = group;
        Refused("group_id", [&] { (void)ReadProbeReply(Endpoint("a"), reply); });
    }
}

// A server can come back with other flags right after its answer. The second look
// finds that out, and by then the first server has said what it wants.
void AStaleAnswerCreatesNoSecondGroup() {
    ReplicationWaiting b(Request("b", true, {"a"}), false);
    const auto list = ReplicationPeerListDigest(Request("a", true, {"b"}));
    std::stop_source stop;
    unsigned int asked = 0U;
    const bool created = b.AwaitCreate([&](const std::string&, std::stop_token) {
        const auto shown = Ask(Endpoint("b"), b).state;
        assert(shown == (asked == 1U ? State::kCreating : State::kWaiting));
        if (++asked == 4U) stop.request_stop();
        return Waiting("a", list, asked != 1U);
    }, stop.get_token(), 1ms);
    assert(!created && asked == 4U);
}

void TablesBesideAGroupEndTheStart() {
    ReplicationWaiting b(Request("b", true, {"a"}), true);
    StoreId group{};
    group.fill(7U);
    Refused("already, and this directory has tables", [&] {
        (void)b.AwaitCreate([&](const std::string&, std::stop_token) { return Member("a", group); }, {}, 1ms);
    });
}

std::shared_ptr<const PeerSecret> Secret(const std::filesystem::path& directory) {
    const auto path = directory / "peer-secret";
    std::ofstream(path, std::ios::binary) << kSecret << '\n';
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    return std::make_shared<const PeerSecret>(path.string());
}

std::string Login(CommandEngine& engine, SessionState& session, const std::string& user, std::string_view password) {
    session.channel_bindings.tls = true;
    session.channel_bindings.tls_exporter.assign(32U, 0x42U);
    const auto login = scram::StartClientLogin(user, scram::NewNonce(), "tls-exporter");
    const Parameters hello{login.first};
    const auto first = engine.Execute(session, "HELLO 3 USER " + user + " $1\r\n", hello);
    if (!first.starts_with("+SCRAM ")) return first;
    const auto last = scram::FinishClientLogin(login, password, first.substr(7U, first.size() - 9U),
        session.channel_bindings.tls_exporter);
    const Parameters proof{last.message};
    return engine.Execute(session, "AUTH $1\r\n", proof);
}

void AWaitingServerAnswersOnlyAboutTheGroup() {
    const test::ScopedTempDir temp{"chunkdb-waiting"};
    const auto root = temp.path() / "data";
    std::filesystem::path stand_in;
    {
        const ReplicationWaitingRoom room(root);
        stand_in = room.path();
        // The directory is in use, and nothing was put into it.
        Refused("active writer", [&] {
            CatalogConfig config;
            config.data_dir = root;
            (void)TableCatalog(std::move(config));
        });
        assert(!ReadDataDirManifest(root));
        CatalogConfig config;
        config.data_dir = stand_in;
        EngineConfig engine_config;
        const auto administrator = Administrator();
        engine_config.users = std::make_shared<UserRegistry>(FirstUsers(administrator.first, administrator.second, {}));
        engine_config.peer_secret = Secret(temp.path());
        engine_config.backup_dir = temp.path();
        const auto waiting = std::make_shared<ReplicationWaiting>(Request("a", true, {"b"}), true);
        engine_config.waiting = waiting;
        CommandEngine engine(std::move(engine_config), std::make_shared<TableCatalog>(std::move(config)));

        SessionState admin;
        const auto hello = Login(engine, admin, "admin", "secret");
        ExpectPart(hello, "quorum_failover");
        const auto run = [&](SessionState& session, const std::string& line) {
            return engine.Execute(session, line + "\r\n");
        };
        // A readiness check and a client see here that this is no ready server.
        const auto greeting = DecodeReplicationValue(hello);
        const auto& replication = Item(greeting, "replication");
        assert(Item(replication, "role").text == "unknown" && Item(replication, "read_only").text == "t");
        const auto& group = Item(replication, "group");
        assert(Item(group, "state").text == "waiting" && Item(group, "reason").text == "starting");
        assert(Item(group, "member_id").text == "a" && Item(group, "endpoint").text == Endpoint("a"));
        assert(Item(group, "writes_fenced").text == "t");
        // Every user gets the greeting, and only some may see the other servers.
        assert(hello.find("$6\r\ndetail\r\n") == std::string::npos);
        const auto detailed = run(admin, "SHOW REPLICATION GROUP");
        ExpectPart(detailed, "$6\r\ndetail\r\n");
        std::string status;
        waiting->AppendStatus(status);
        Expect(run(admin, "SHOW REPLICATION GROUP"), status);
        Expect(run(admin, "PING"), "+PONG\r\n");
        ExpectPart(run(admin, "REPLICATION PROBE"), "reason=peer_required");
        // An empty backup would look complete.
        for (const auto* statement : {"BACKUP TO 'empty'", "SHOW TABLES", "CREATE TABLE t (n u8)", "SHOW STATUS",
                "GET BLOCK 0 0 FROM t", "DROP USER admin", "BEGIN", "FLUSH WAL", "SHOW USERS"})
            ExpectPart(run(admin, statement), "ERR INVALID_ARGUMENT reason=replication_fenced");
        const auto plan = engine.PlanPayload(admin, "SET BLOCK 0 0 IN t n = $1\r\n");
        assert(plan.plan == CommandEngine::PayloadPlan::kDiscard);
        ExpectPart(plan.reject_response, "reason=replication_fenced");
        assert(!std::filesystem::exists(temp.path() / "empty"));

        // It can say nothing about the users of a group, and not which names it has.
        for (const auto* user : {"admin", "nobody"}) {
            SessionState stranger;
            Expect(Login(engine, stranger, user, "a-wrong-password"), "-ERR AUTH_FAILED reason=no_group_users this "
                "server has no users of the group yet; use another member\r\n");
        }
        SessionState wrong;
        ExpectPart(Login(engine, wrong, std::string(cql::kPeerLogin), "a-secret-of-another-group"),
            "AUTH_FAILED reason=auth_failed this server does not accept the peer secret");

        SessionState peer;
        assert(Login(engine, peer, std::string(cql::kPeerLogin), kSecret).starts_with('%') && peer.peer_login);
        const auto answer = ReadProbeReply(Endpoint("a"), Fields(DecodeReplicationValue(run(peer, "REPLICATION PROBE"))));
        assert(answer.state == State::kWaiting && answer.member == "a" && answer.own_endpoint == Endpoint("a"));
        assert(answer.create && answer.tables);
        assert(answer.peers == ReplicationPeerListDigest(Request("b", false, {"a"})));
        ExpectPart(run(peer, "SHOW REPLICATION GROUP"), "reason=peer_connection");
    }
    assert(!std::filesystem::exists(stand_in));
    assert(!std::filesystem::exists(root / kUsersFileName));
}

// A waiting server can have a users file with many names. All of them share one limit
// for each address, and nothing in a reply shows it.
void AWaitingServerLimitsGuesses() {
    const test::ScopedTempDir temp{"chunkdb-waiting"};
    const ReplicationWaitingRoom room(temp.path() / "data");
    CatalogConfig config;
    config.data_dir = room.path();
    const auto administrator = Administrator();
    auto users = FirstUsers(administrator.first, administrator.second, {});
    for (const auto* name : {"one", "two", "three"}) {
        User user;
        user.verifier = Administrator().second;
        users.users.emplace(name, std::move(user));
    }
    EngineConfig engine_config;
    engine_config.users = std::make_shared<UserRegistry>(std::move(users));
    engine_config.waiting = std::make_shared<ReplicationWaiting>(Request("a", true, {"b"}), true);
    engine_config.max_auth_failures_per_ip = 3U;
    engine_config.auth_failure_ban_ms = 1000U;
    CommandEngine engine(std::move(engine_config), std::make_shared<TableCatalog>(std::move(config)));
    std::chrono::steady_clock::time_point now{1s};
    SetAuthClockForTests(&now);
    const auto accepts = [&](const std::string& user, std::string_view password, const std::string& address = "198.51.100.7") {
        SessionState session;
        session.remote_address = address;
        const auto reply = Login(engine, session, user, password);
        if (reply.starts_with('%')) return true;
        Expect(reply, "-ERR AUTH_FAILED reason=no_group_users this server has no users of the group yet; use another "
            "member\r\n");
        assert(session.reply_not_before == SessionState{}.reply_not_before && !session.close_after_reply);
        return false;
    };
    for (unsigned int i = 0U; i < 5U; ++i) assert(!accepts("nobody", "wrong"));
    assert(accepts("admin", "secret"));
    // One guess for each of three names. That was all for every name of this server.
    for (const auto* name : {"one", "two", "three"}) assert(!accepts(name, "wrong"));
    for (const auto* name : {"admin", "one"}) assert(!accepts(name, "secret"));
    assert(accepts("one", "secret", "198.51.100.8"));
    // Tries during the ban do not make it longer. It ends, and the address has all its
    // tries again.
    now += 999ms;
    assert(!accepts("admin", "secret") && !accepts("nobody", "wrong"));
    now += 1ms;
    assert(accepts("admin", "secret"));
    for (unsigned int i = 0U; i < 2U; ++i) assert(!accepts("two", "wrong"));
    assert(accepts("one", "secret") && accepts("two", "secret"));
    SetAuthClockForTests(nullptr);
}

// Users without a directory change nothing.
void UsersInMemoryAreReadOnly() {
    UserRegistry users{Users{}};
    assert(users.Snapshot().users.empty() && users.Generation() != 0U);
    const auto verifier = Administrator().second;
    Refused("read-only", [&] { users.Create("late", verifier, true); });
    assert(!users.AuthenticationSnapshot("late"));
}

CatalogConfig Standalone(const std::filesystem::path& root) {
    CatalogConfig config;
    config.data_dir = root;
    return config;
}

CatalogConfig MemberConfig(const std::filesystem::path& root) {
    auto config = Standalone(root);
    config.replication = std::make_shared<const ReplicationOptions>();
    return config;
}

// Whether a standalone server opens the directory for writes.
bool OpensStandalone(const std::filesystem::path& root) {
    try {
        const auto catalog = std::make_shared<TableCatalog>(Standalone(root));
        return catalog->replication_group() == nullptr && catalog->access_mode() == AccessMode::kReadWrite;
    } catch (const std::exception&) {
        return false;
    }
}

void Create(const std::filesystem::path& root, const std::string& name = "a",
    const std::optional<FirstAdministrator>& administrator = Administrator()) {
    CreateReplicationGroup(Standalone(root), administrator, Request(name, true));
}

void ExpectVerified(const std::filesystem::path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
}

ReplicationMembership Membership(const std::filesystem::path& root) {
    return ReadDataDirManifest(root).value().replication_membership.value();
}

// Two tables with a value each. `durable` ones use the shared log.
void Populate(const std::filesystem::path& root, bool durable = false) {
    auto config = Standalone(root);
    if (durable) config.default_options.durability_mode = DurabilityMode::kFsyncWal;
    Session session(std::make_shared<TableCatalog>(std::move(config)));
    for (const std::string table : {"t", "other"}) {
        Expect(session.Run("CREATE TABLE " + table + " (n u16) CHUNK 4 x 4"), "+OK\r\n");
        (void)Revision(session.Run("SET BLOCK 0 0 IN " + table + " n = 7"));
    }
}

constexpr auto kNeeded = kFeatureActivation | kFeatureCommitGroups | kFeatureCatalogRevision | kFeatureTableLineage;

// A directory from before the features that a group needs.
void Older(const std::filesystem::path& root) {
    (void)std::make_shared<TableCatalog>(Standalone(root));
    auto manifest = ReadDataDirManifest(root).value();
    manifest.features.incompat &= ~kNeeded;
    manifest.commit_owner.reset();
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(manifest), true, true);
    assert(std::filesystem::remove(root / "chunkdb.groups.owner"));
    Populate(root);
    assert((ReadDataDirManifest(root)->features.incompat & kNeeded) == 0U);
    assert((ReadStoreManifest(root / "tables" / "t")->features.incompat & kFeatureTableLineage) == 0U);
}

// The group elects its only member at once, keeps the data and takes writes.
void ExpectServes(const std::filesystem::path& root, bool populated) {
    const auto catalog = std::make_shared<TableCatalog>(MemberConfig(root));
    const auto& group = *catalog->replication_group();
    // At the first look, without the time that a voter waits for a leader.
    group.election->Tick();
    assert(group.election->Status().role == "leader");
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
    Session session(catalog);
    if (populated) {
        for (const std::string table : {"t", "other"}) Expect(session.Run("GET BLOCK 0 0 FROM " + table), Row(7U));
        (void)Revision(session.Run("SET BLOCK 1 0 IN t n = 8"));
        Expect(session.Run("GET BLOCK 1 0 FROM t"), Row(8U));
    }
    Expect(session.Run("CREATE TABLE late (n u16) CHUNK 4 x 4"), "+OK\r\n");
    Expect(session.Run("DROP TABLE late"), "+OK\r\n");
    const auto status = group.election->Status();
    assert(status.members->members.size() == 1U && status.failures_tolerated == 0U);
}

// A name that nobody has keeps its salt while the server waits, joins and creates its
// group, as the first administrator does.
void EveryNameKeepsItsSalt() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    const auto root = temp.path() / "data";
    const auto administrator = Administrator();
    std::array<std::uint8_t, 32> secret{};
    secret.fill(0x5aU);
    const UserRegistry waiting(FirstUsers(administrator.first, administrator.second, secret));
    CreateReplicationGroup(Standalone(root), administrator, Request("a", true), {}, secret);
    const UserRegistry created(root, std::nullopt, {}, true);
    assert(created.DecoyVerifier("nobody") == waiting.DecoyVerifier("nobody"));
    assert(created.Find("admin")->verifier == administrator.second);
    // Without that, two groups have nothing in common.
    const auto other = temp.path() / "other";
    CreateReplicationGroup(Standalone(other), administrator, Request("a", true));
    assert(ReadUsersFile(other).value().secret != secret);
}

void AnEmptyDirectoryBecomesAGroup() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    const auto root = temp.path() / "data";
    Refused("no users", [&] { Create(root, "a", std::nullopt); });
    assert(OpensStandalone(root));
    Create(root);
    const auto membership = Membership(root);
    assert(membership.local_member == "a" && membership.endpoint == Endpoint("a"));
    assert(!membership.joined && membership.identity != MemberIdentity{});
    assert(ReadUsersFile(root)->users.at("admin").manages_users);
    assert(!OpensStandalone(root));
    ExpectVerified(root);
    const auto state = InspectReplicationDirectory(root);
    assert(state.membership && !state.unfinished && !state.tables && state.users);
    ExpectServes(root, false);
    ExpectVerified(root);
    // The same command again changes nothing.
    const auto manifest = LoadFile(DataDirManifestPath(root));
    Create(root);
    assert(LoadFile(DataDirManifestPath(root)) == manifest);
    // Another directory gets other random values.
    const auto next = temp.path() / "next";
    Create(next);
    const auto second = Membership(next);
    assert(second.group != membership.group && second.identity != membership.identity &&
        second.genesis != membership.genesis);
}

void APopulatedDirectoryBecomesAGroup() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    for (const bool durable : {false, true}) {
        const auto root = temp.path() / (durable ? "durable" : "relaxed");
        Populate(root, durable);
        const auto features = ReadStoreManifest(root / "tables" / "t")->features.incompat;
        assert(((features & kFeatureSharedDurabilityLog) != 0U) == durable);
        assert(InspectReplicationDirectory(root).tables);
        Create(root);
        ExpectVerified(root);
        ExpectServes(root, true);
        ExpectVerified(root);
    }
    const auto older = temp.path() / "older";
    Older(older);
    Create(older);
    assert((ReadDataDirManifest(older)->features.incompat & kNeeded) == kNeeded);
    assert((ReadStoreManifest(older / "tables" / "t")->features.incompat & kFeatureTableLineage) != 0U);
    ExpectServes(older, true);
    ExpectVerified(older);
}

// The backup of a member, restored, is a new group that still names the old one.
void ARestoredBackupBecomesAnotherGroup() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    const auto root = temp.path() / "first";
    Populate(root);
    Create(root);
    // A backup is not written through a link, and the temporary directory can be one.
    const auto backup = std::filesystem::canonical(temp.path()) / "backup";
    {
        const auto catalog = std::make_shared<TableCatalog>(MemberConfig(root));
        (void)catalog->BackupTo(backup, {});
    }
    const auto restored = temp.path() / "restored";
    RestoreBackup(backup, restored);
    const auto origin = DataDirReplicationOrigin(ReadDataDirManifest(restored).value()).value();
    assert(origin.group == Membership(root).group);
    Create(restored, "b");
    const auto membership = Membership(restored);
    assert(membership.group != origin.group && membership.genesis != origin.genesis);
    assert(DataDirReplicationOrigin(ReadDataDirManifest(restored).value()) == origin);
    ExpectServes(restored, true);
    ExpectVerified(restored);
}

// The first push of a watch that is a resync, or not, and the changes of its slot
// until the one with this revision.
std::pair<bool, std::vector<std::uint64_t>> ReadSlot(Session& session, std::uint64_t through) {
    const auto reply = session.Run("WATCH t SLOT 's'");
    if (!reply.starts_with('%')) Expect(reply, "an open watch");
    const auto watch = std::exchange(session.state.slot_watch, nullptr);
    (void)watch->Activate();
    std::optional<bool> resync;
    std::vector<std::uint64_t> changes;
    while (changes.empty() || changes.back() < through) {
        (void)watch->WorkStep();
        while (const auto output = watch->Take(kDefaultFeedBufferBytes)) {
            if (!resync) resync = output->bytes->find("\r\nresync\r\n") != std::string::npos;
            if (output->revision) watch->Sent(*output->revision);
            watch->Consumed(output->bytes->size());
            if (output->revision && output->bytes->find("\r\nchange\r\n") != std::string::npos) changes.push_back(*output->revision);
        }
        assert(!watch->Finished());
        std::this_thread::yield();
    }
    watch->Cancel();
    (void)watch->WorkStep();
    return {resync.value(), changes};
}

// A slot goes on in the new group where it was. A server of its own can have
// given a revision that no chunk has, and the group does not give it again: the
// slot would miss that write. After a restore the next watch starts with resync.
void ADirectoryKeepsItsSlots() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    const auto root = temp.path() / "first";
    Populate(root);
    std::uint64_t acked = 0U;
    {
        const auto catalog = std::make_shared<TableCatalog>(Standalone(root));
        Session session(catalog);
        Expect(session.Run("CREATE SLOT 's' ON t"), "+OK\r\n");
        Expect(session.Run("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
        const auto table = catalog->Require("t");
        {
            const auto lease = table->Acquire();
            acked = lease->store().CompletedRevision().value();
            FeedSlotTestAccess::Slots(lease->store()).Sync(acked);
        }
        table->AdvanceFeedSlot("s", {table->store_id(), acked});
    }
    const auto check = [&](const std::filesystem::path& directory, bool restored) {
        const auto catalog = std::make_shared<TableCatalog>(MemberConfig(directory));
        const auto& group = *catalog->replication_group();
        group.writes->Start();
        while (group.writes->ServingTerm() == 0U) {
            group.election->Tick();
            std::this_thread::yield();
        }
        const auto slots = catalog->Require("t")->ListFeedSlots(true);
        assert(slots.size() == 1U && !slots.front().lost && slots.front().resync == restored);
        assert(restored || slots.front().position.revision == acked);
        Session session(catalog);
        // Another value each time: a write that changes nothing has no revision of
        // its own, and the restored directory has the block of the first one.
        const auto written = Revision(session.Run("SET BLOCK 2 0 IN t n = " + std::string(restored ? "9" : "8")));
        assert(written > slots.front().position.revision);
        // The watch opens after the write, so only the saved position can bring it.
        const auto [resync, changes] = ReadSlot(session, written);
        assert(resync == restored && changes.size() == 1U && changes.front() == written);
    };
    Create(root);
    check(root, false);
    ExpectVerified(root);

    const auto backup = std::filesystem::canonical(temp.path()) / "backup";
    {
        const auto catalog = std::make_shared<TableCatalog>(MemberConfig(root));
        (void)catalog->BackupTo(backup, {});
    }
    const auto restored = temp.path() / "restored";
    RestoreBackup(backup, restored);
    Create(restored, "b");
    check(restored, true);
    ExpectVerified(restored);
}

void OtherDirectoriesAreRefused() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    const auto refuse = [&](const std::string& name, const std::string& statement, std::string_view detail) {
        const auto root = temp.path() / name;
        Populate(root);
        {
            Session session(std::make_shared<TableCatalog>(Standalone(root)));
            Expect(session.Run(statement), "+OK\r\n");
        }
        const auto before = ReadDataDirManifest(root)->features.incompat;
        Refused(detail, [&] { Create(root); });
        assert(ReadDataDirManifest(root)->features.incompat == before && OpensStandalone(root));
        assert(!std::filesystem::exists(root / kUsersFileName));
    };
    refuse("follower", "CREATE TABLE f (n u16) CHUNK 4 x 4 WITH follower = '0123456789abcdef0123456789abcdef'",
        "table 'f' is a follower");
}

// What belongs to the volume and not to chunkdb is no part of the group. It can be
// unreadable, and it can change at any time.
void ForeignFilesStayOut() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    const auto root = temp.path() / "data";
    Populate(root);
    const auto manifest = ReadDataDirManifest(root).value();
    std::filesystem::create_directory(root / "lost+found");
    std::filesystem::permissions(root / "lost+found", std::filesystem::perms::none);
    std::ofstream(root / "notes") << "one";
    // Not every system lets a user make a link.
    std::error_code unsupported;
    std::filesystem::create_symlink("nowhere", root / "link", unsupported);
    Create(root);
    const auto membership = Membership(root);
    const auto genesis = ReplicationGenesis::Digest(root, manifest, false);
    std::ofstream(root / "notes") << "another";
    std::ofstream(root / "more") << "new";
    assert(ReplicationGenesis::Digest(root, manifest, false) == genesis);
    ExpectServes(root, true);
    assert(Membership(root) == membership);
    std::filesystem::permissions(root / "lost+found", std::filesystem::perms::owner_all);
}

// What a creation could change before the group exists: the names in the directory,
// its manifest and those of its tables.
std::map<std::string, std::vector<std::uint8_t>> Definitions(const std::filesystem::path& root) {
    std::map<std::string, std::vector<std::uint8_t>> found;
    for (const auto& entry : std::filesystem::directory_iterator(root))
        found.emplace(entry.path().filename().string(), std::vector<std::uint8_t>{});
    found[std::string(kDataDirManifestFileName)] = LoadFile(DataDirManifestPath(root));
    for (const std::string table : {"t", "other"}) found[table] = LoadFile(StoreManifestPath(root / "tables" / table));
    return found;
}

// A directory that cannot be sealed is refused while it still is a standalone one.
void AnUnusableTableChangesNothing() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    // Returns whether a standalone server opens the directory, before and after.
    const auto refuse = [&](const std::filesystem::path& root, std::string_view detail) {
        const auto opened = OpensStandalone(root);
        const auto before = Definitions(root);
        Refused(detail, [&] { Create(root); });
        assert(Definitions(root) == before && !std::filesystem::exists(root / kUsersFileName));
        assert(OpensStandalone(root) == opened);
        return opened;
    };
    // Where table t has the files of its only chunk.
    const auto chunks = [](const std::filesystem::path& root) {
        auto directory = LargeChunkDirectory(root / "tables" / "t", LargeChunkCoord{}, 2U);
        assert(std::filesystem::is_directory(directory));
        return directory;
    };
    const auto linked = temp.path() / "linked";
    Older(linked);
    std::error_code unsupported;
    std::filesystem::create_symlink("nowhere", linked / "tables" / "t" / "link", unsupported);
    if (!unsupported) assert(refuse(linked, "expected a plain file or directory"));

    // A rollback record beside a chunk is never run, because a start looks for them
    // in one directory only. So a server opens the table, and only the check of the
    // whole table finds it.
    const auto undone = temp.path() / "undone";
    Populate(undone);
    AtomicWrite(chunks(undone) / "C_0_0.rollback", {1U}, true, true);
    assert(refuse(undone, "table 't' is damaged, so its directory cannot become a group"));

    // A start reads every chunk, so it refuses a damaged one itself.
    const auto damaged = temp.path() / "damaged";
    Populate(damaged);
    {
        const auto catalog = std::make_shared<TableCatalog>(Standalone(damaged));
        const auto lease = catalog->Require("t")->Acquire();
        lease->store().CheckpointForTests(0, 0);
    }
    const auto image = chunks(damaged) / "C_0_0.chk";
    auto bytes = LoadFile(image);
    bytes.back() ^= 0xffU;
    AtomicWrite(image, bytes, true, true);
    assert(!refuse(damaged, "checksum mismatch"));
}

// An older chunkdb wrote no chunkdb.manifest. Its directory is not an empty one.
void AnUnconvertedDirectoryIsNotEmpty() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    const auto root = temp.path() / "data";
    assert(!InspectReplicationDirectory(root).tables);
    std::filesystem::create_directories(root / "lost+found");
    assert(!InspectReplicationDirectory(root).tables);
    std::filesystem::create_directory(root / "L_0_0");
    Refused("was written by an older chunkdb", [&] { (void)InspectReplicationDirectory(root); });
    assert(!std::filesystem::exists(root / kProcessLockDirName));
}

// The decision alone finishes the group. A decision of another build does not.
void ADecisionHasItsKind() {
    const test::ScopedTempDir temp{"chunkdb-create"};
    const auto root = temp.path() / "data";
    Create(root);
    const auto published = ReadDataDirManifest(root).value();
    const auto membership = Membership(root);
    std::vector<std::uint8_t> decision{'C', 'K', 'R', 'G', 2U, 0U, 1U, 0U};
    decision.insert(decision.end(), published.data_dir_id.begin(), published.data_dir_id.end());
    const auto payload = EncodeReplicationMembership(membership, published.replication_term_vote.value());
    decision.insert(decision.end(), payload.begin(), payload.end());
    WriteLe32(decision, Crc32(decision));
    const auto path = root / kReplicationGenesisFileName;
    auto undecided = published;
    undecided.replication_membership.reset();
    undecided.replication_term_vote.reset();
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(undecided), true, true);
    for (const std::size_t field : {std::size_t{4U}, std::size_t{6U}, std::size_t{7U}}) {
        auto other = decision;
        other.resize(other.size() - 4U);
        other[field] = 3U;
        WriteLe32(other, Crc32(other));
        AtomicWrite(path, other, true, true);
        Refused("invalid decision header", [&] { (void)InspectReplicationDirectory(root); });
    }
    AtomicWrite(path, decision, true, true);
    const auto state = InspectReplicationDirectory(root);
    assert(state.unfinished && state.membership == membership);
    Refused("is not finished", [&] { (void)TableCatalog(MemberConfig(root)); });
    // The flags do not count any more.
    CreateReplicationGroup(Standalone(root), std::nullopt, {});
    assert(Membership(root) == membership && !std::filesystem::exists(path));
    ExpectServes(root, false);
}

int CreateChild(const std::filesystem::path& root, const char* point) {
    const txn_test::ScopedEnv failpoint(point, "1");
    Create(root);
    return 3;
}

struct Point {
    const char* name;
    // What the crash leaves: a standalone directory, one that the same command
    // goes on with, or one whose group is decided.
    enum class Left { kStandalone, kActivated, kDecided } left;
};

void CrashesAt(const std::string& executable, const std::filesystem::path& seed, const std::vector<Point>& points) {
    const auto root = seed.parent_path() / "crashed";
    for (const auto& [name, left] : points) {
        std::filesystem::remove_all(root);
        CopyDirectory(seed, root);
        test::ChildProcess child(executable, {"--create-child", root.string(), name});
        if (const auto code = child.Wait(); code != 86)
            Expect(std::string(name) + " exited " + std::to_string(code) + '\n' + child.Output(), "86");
        const auto state = InspectReplicationDirectory(root);
        const auto manifest = ReadDataDirManifest(root).value();
        const auto activation = ReadFeatureActivationJournal(root);
        const bool activated = (manifest.features.incompat & kFeatureQuorumFailover) != 0U ||
            (activation && activation->feature == kFeatureQuorumFailover);
        assert(activated == (left != Point::Left::kStandalone));
        assert(state.membership.has_value() == (left == Point::Left::kDecided));
        assert(state.unfinished == std::filesystem::exists(root / kReplicationGenesisFileName));
        assert(OpensStandalone(root) == (left == Point::Left::kStandalone));
        if (left == Point::Left::kStandalone) {
            Session session(std::make_shared<TableCatalog>(Standalone(root)));
            Expect(session.Run("GET BLOCK 0 0 FROM t"), Row(7U));
        }
        // A decided group needs neither the flags nor the administrator again.
        if (left == Point::Left::kDecided) CreateReplicationGroup(Standalone(root), std::nullopt, {});
        else Create(root);
        if (state.membership) assert(Membership(root) == *state.membership);
        assert(!std::filesystem::exists(root / kReplicationGenesisFileName));
        ExpectVerified(root);
        ExpectServes(root, true);
        ExpectVerified(root);
    }
}

void CrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-create"};
    using Left = Point::Left;
    // Here the first features to come are not that of the group.
    const auto older = temp.path() / "older";
    Older(older);
    const std::vector<Point> preparing{
        {"CHUNKDB_FAILPOINT_CRASH_USERS_BEFORE_RENAME_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_USERS_AFTER_RENAME_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_ACTIVATION_BEFORE_PUBLISH_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_ACTIVATION_AFTER_PUBLISH_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_DECISION_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_OWNER_FEATURE_AFTER_OWNER_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_AFTER_PUBLISH_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_FEATURE_TABLE_0_AFTER_PUBLISH_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_PENDING_REMOVE_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_CREATE_BEFORE_ACTIVATION_ONCE", Left::kStandalone},
    };
    CrashesAt(executable, older, preparing);
    // Every feature is there, and the tables have a shared log to convert.
    const auto durable = temp.path() / "durable";
    Populate(durable, true);
    const std::vector<Point> sealing{
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_CREATE_BEFORE_ACTIVATION_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_DECISION_ONCE", Left::kStandalone},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_DECISION_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_BEFORE_PUBLISH_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_AFTER_PUBLISH_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_PENDING_REMOVE_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_PENDING_REMOVE_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_CHECKPOINT_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_DECISION_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_AFTER_MANIFEST_RENAME_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_NATIVE_CONVERSION_DURING_RETIRE_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_GENESIS_ONCE", Left::kActivated},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_GENESIS_AFTER_RENAME_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_GENESIS_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INVENTORY_AFTER_RENAME_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_HEADER_BEFORE_RENAME_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_HEADER_AFTER_RENAME_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_MEMBERSHIP_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_MEMBERSHIP_AFTER_RENAME_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_MEMBERSHIP_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_DECISION_REMOVE_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_DECISION_AFTER_UNLINK_ONCE", Left::kDecided},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_DECISION_REMOVE_ONCE", Left::kDecided},
    };
    CrashesAt(executable, durable, sealing);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--create-child") return CreateChild(argv[2], argv[3]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        CrashBoundaries(argv[0]);
        return 0;
    }
    EqualListsHaveOneDigest();
    OneServerIsChosen();
    RequestsAreChecked();
    OneOfTwoServersCreates();
    AStaleAnswerCreatesNoSecondGroup();
    ANamedGroupIsNotCreated();
    AGroupThatWasSeenIsRemembered();
    EqualAnswersAreNoNews();
    DamagedProbeRepliesAreRefused();
    TablesBesideAGroupEndTheStart();
    UsersInMemoryAreReadOnly();
    AWaitingServerAnswersOnlyAboutTheGroup();
    AWaitingServerLimitsGuesses();
    EveryNameKeepsItsSalt();
    AnEmptyDirectoryBecomesAGroup();
    APopulatedDirectoryBecomesAGroup();
    ARestoredBackupBecomesAnotherGroup();
    ADirectoryKeepsItsSlots();
    OtherDirectoriesAreRefused();
    ForeignFilesStayOut();
    AnUnusableTableChangesNothing();
    AnUnconvertedDirectoryIsNotEmpty();
    ADecisionHasItsKind();
    return 0;
}
