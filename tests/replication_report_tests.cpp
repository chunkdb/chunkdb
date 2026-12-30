// What SHOW REPLICATION GROUP says for a program that runs a group, for example during
// an upgrade: the changes of the members that are not complete, the programs of the
// members and what the log needs, and the digests of the peer secret. Also what a
// founder does that comes back without its disk.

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
#include "replication_joined_group.hpp"
#include "replication_members.hpp"
#include "replication_peer_secret.hpp"
#include "replication_push.hpp"
#include "replication_startup.hpp"
#include "replication_write_entry.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "user_registry.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using Change = MembershipChange::Kind;

constexpr auto kBeat = kReplicationHeartbeat;
// As in replication_votes_tests.cpp: when a silent member counts as away, and the time
// for a vote whose wait is over.
constexpr auto kSilence = 10 * kBeat;
constexpr auto kSoon = kSilence + 10 * kBeat;
constexpr std::string_view kOk = "+OK\r\n";

const ReplicationPushValue* Find(const ReplicationPushValue& map, std::string_view key) {
    assert(map.type == '%');
    for (std::size_t i = 0U; i < map.items.size(); i += 2U)
        if (map.items[i].text == key) return &map.items[i + 1U];
    return nullptr;
}
const ReplicationPushValue& Get(const ReplicationPushValue& map, std::string_view key) {
    const auto* const found = Find(map, key);
    if (found == nullptr) Expect("no field", key);
    return *found;
}
std::uint64_t Number(const ReplicationPushValue& map, std::string_view key) {
    const auto& value = Get(map, key);
    assert(value.type == ':' || value.type == '(');
    return value.unsigned_value;
}
bool IsNull(const ReplicationPushValue& map, std::string_view key) { return Get(map, key).type == '_'; }

// One reply of SHOW REPLICATION GROUP. The values point into its bytes.
class Show {
  public:
    explicit Show(std::string wire) : wire_(std::move(wire)), map_(DecodeReplicationValue(wire_)) {}
    Show(const Show&) = delete;
    Show& operator=(const Show&) = delete;
    [[nodiscard]] const ReplicationPushValue& map() const noexcept { return map_; }

  private:
    const std::string wire_;
    const ReplicationPushValue map_;
};

constexpr const char* kShow = "SHOW REPLICATION GROUP";

// The changes that a member names, each as `kind state member[>successor] from`, with a
// question mark for a configuration that it does not know. A member that is no leader
// has no such field.
std::string Changes(const JoinedGroup& group, const std::string& label) {
    const Show show(group[label].Run(kShow));
    const auto* const changes = Find(show.map(), "pending_changes");
    if (changes == nullptr) return "none reported";
    std::string text;
    for (const auto& change : changes->items) {
        if (!text.empty()) text += ", ";
        text.append(Get(change, "kind").text).append(" ").append(Get(change, "state").text).append(" ");
        text.append(Get(change, "member_id").text);
        assert(Get(change, "identity").text.size() == 32U);
        const auto* const successor = Find(change, "successor_id");
        assert((successor != nullptr) == (Get(change, "kind").text == "replace"));
        if (successor != nullptr) text.append(">").append(successor->text);
        text += ' ' + (IsNull(change, "from_configuration") ? std::string("?")
            : std::to_string(Number(change, "from_configuration")));
    }
    return text;
}

std::uint64_t Configuration(const JoinedGroup& group, const std::string& label) {
    return group[label].Status().members->index;
}

// A group of "a", "b" and "c", all with a vote.
void Form(JoinedGroup& group) {
    group.Bring("b");
    group.Bring("c");
    group.Pass(kSoon);
    assert(group.Voters() == "abc" && group.Learners().empty());
}

void Propose(const JoinedGroup& group, Change kind, const std::string& member, const std::string& successor = {}) {
    MembershipChange change;
    change.kind = kind;
    change.member = member;
    if (!successor.empty()) change.successor = successor;
    auto& election = group[group.Leader()].Election();
    assert(election.Propose(election.Status().state.term, change).refusal.empty());
}

// One member after the other hears of the change of A, until one more entry of it is
// committed.
void Commit(const JoinedGroup& group, bool joint) {
    group.Sync("a");
    for (const auto& label : group.Running())
        if (group["a"].Status().members->joint() != joint) (void)group.Deliver("a", label);
    assert(group["a"].Status().members->joint() == joint);
}

// The changes that the leader names one after another, without repeats.
std::vector<std::string> Watch(JoinedGroup& group, ElectionClock::duration time) {
    std::vector<std::string> seen{Changes(group, group.Leader())};
    group.Pass(time, [&] {
        auto next = Changes(group, group.Leader());
        if (next != seen.back()) seen.push_back(std::move(next));
    });
    return seen;
}
void ExpectSeen(const std::vector<std::string>& seen, const std::vector<std::string>& want) {
    for (std::size_t i = 0U; i < std::max(seen.size(), want.size()); ++i)
        Expect(i < seen.size() ? seen[i] : "no further change", i < want.size() ? want[i] : "no further change");
}

// The leader names a statement from the moment when it took it until the last entry is
// committed. The other members do not.
void AStatementIsNamedUntilItIsCommitted() {
    JoinedGroup group;
    Form(group);
    group.Bring("d", "d", true);
    group.Bring("e", "e", true);
    Expect(Changes(group, "a"), "");
    const auto run = [&](Change kind, const std::string& what, const std::string& member, const std::string& successor = {}) {
        const auto from = Configuration(group, "a");
        const auto tail = " " + member + (successor.empty() ? "" : ">" + successor) + " " + std::to_string(from);
        Propose(group, kind, member, successor);
        Expect(Changes(group, "a"), what + " proposed" + tail);
        Commit(group, true);
        Expect(Changes(group, "a"), what + " joint" + tail);
        // The number has risen, and the change is not complete.
        assert(Configuration(group, "a") > from);
        Expect(Changes(group, "b"), "none reported");
        Commit(group, false);
        Expect(Changes(group, "a"), "");
        group.Pass(2 * kBeat);
        Expect(Changes(group, "a"), "");
    };
    const auto c = StoreIdHex(group["c"].Identity());
    const auto d = StoreIdHex(group["d"].Identity());
    Propose(group, Change::kReplace, "c", "d");
    {
        const Show show(group["a"].Run(kShow));
        const auto& change = Get(show.map(), "pending_changes").items.at(0U);
        assert(Get(change, "identity").text == c && Get(change, "successor_identity").text == d);
    }
    group.Pass(2 * kBeat);
    assert(group.Voters() == "abd" && group.Learners() == "e");
    run(Change::kAdd, "add", "e");
    assert(group.Voters() == "abde");
    run(Change::kRemove, "remove", "d");
    assert(group.Voters() == "abe");
    group.Bring("f", "f", true);
    run(Change::kReplace, "replace", "e", "f");
    assert(group.Voters() == "abf");

    // One entry admits or removes a learner.
    const auto before = std::to_string(Configuration(group, "a"));
    assert(group.Ask("g", "g", true).reason == "admission_pending");
    Expect(Changes(group, "a"), "join proposed g " + before);
    group.Bring("g", "g", true);
    Expect(Changes(group, "a"), "");
    const auto after = std::to_string(Configuration(group, "a"));
    Propose(group, Change::kRemove, "g");
    Expect(Changes(group, "a"), "remove proposed g " + after);
    group.Pass(2 * kBeat);
    Expect(Changes(group, "a"), "");
}

// Nobody ordered these votes.
void TheLeaderNamesItsOwnVotes() {
    JoinedGroup group;
    group.Bring("c");
    group.Bring("b");
    const auto from = " " + std::to_string(Configuration(group, "a"));
    ExpectSeen(Watch(group, kSoon), {"", "add proposed b" + from + ", add proposed c" + from,
        "add joint b" + from + ", add joint c" + from, ""});
    assert(group.Voters() == "abc");
}

// Every member tells a learner that waits for its vote from one that stays a learner.
void LearnersSayWhetherTheyWantAVote() {
    JoinedGroup group;
    const auto expect = [&](const std::string& want) {
        // What is committed reaches the others.
        group.Pass(2 * kBeat);
        for (const auto& label : group.Running()) {
            const Show show(group[label].Run(kShow));
            std::string text;
            for (const auto& learner : Get(show.map(), "learners").items) {
                const auto& wants = Get(learner, "wants_vote");
                assert(wants.type == '#');
                if (!text.empty()) text += ' ';
                text.append(Get(learner, "member_id").text).append(wants.text == "t" ? "+" : "-");
                if (Find(learner, "replaces") != nullptr) text += '!';
            }
            Expect(text, want);
            for (const auto& voter : Get(show.map(), "voters").items) assert(Find(voter, "wants_vote") == nullptr);
        }
    };
    group.Bring("b");
    group.Bring("c");
    group.Bring("d", "d", true);
    expect("b+ c+ d-");
    group.Pass(kSoon);
    assert(group.Voters() == "abc");
    expect("d-");

    // A replacement waits for the vote of the lost member.
    group.Lose("c");
    group.Pass(kSilence + kBeat);
    assert(group.Ask("x", "c").reason == "name_in_use");
    Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
    expect("c+! d-");
    group.Bring("x", "c");
    group.Pass(kSoon);
    assert(group.Voters() == "abx");
    expect("d-");
    Expect(group.Alter("ADD MEMBER 'd'"), kOk);
    expect("");
}

// The statement was answered long ago, and the vote still moves later.
void AReplacementIsNamedWhileItWaits() {
    JoinedGroup group;
    Form(group);
    const auto lost = StoreIdHex(group["c"].Identity());
    group.Lose("c");
    group.Pass(kSilence + kBeat);
    assert(group.Ask("x", "c").reason == "name_in_use");
    const auto from = std::to_string(Configuration(group, "a"));
    Propose(group, Change::kReplace, "c");
    Expect(Changes(group, "a"), "replace proposed c>c " + from);
    group.Turn();
    const auto waiting = "replace waiting c>c " + from;
    Expect(Changes(group, "a"), waiting);

    // Other changes go on beside it.
    const auto beside = std::to_string(Configuration(group, "a"));
    assert(group.Ask("e", "e", true).reason == "admission_pending");
    Expect(Changes(group, "a"), "join proposed e " + beside + ", " + waiting);
    group.Pass(2 * kBeat);
    Expect(Changes(group, "a"), waiting);

    // The next leader has it from its log.
    group.Elect("b");
    group.Pass(kBeat);
    Expect(Changes(group, "b"), waiting);
    Expect(Changes(group, "a"), "none reported");
    group.Bring("x", "c");
    {
        const Show show(group["b"].Run(kShow));
        const auto& change = Get(show.map(), "pending_changes").items.at(0U);
        assert(Get(change, "identity").text == lost);
        assert(Get(change, "successor_identity").text == StoreIdHex(group["x"].Identity()));
    }
    const auto last = std::to_string(Configuration(group, "b"));
    ExpectSeen(Watch(group, kSoon), {waiting, "replace proposed c>c " + last, "replace joint c>c " + last, ""});
    assert(group.Voters() == "abx");
}

// The log of D begins after the admission of the replacement.
void AShortLogDoesNotKnowTheConfiguration() {
    JoinedGroup group;
    Form(group);
    group.Lose("c");
    group.Pass(kSilence + kBeat);
    (void)group.Ask("x", "c");
    Expect(group.Alter("REPLACE MEMBER 'c'"), kOk);
    group.Bring("d", "d", true);
    group.Pass(2 * kBeat);
    Expect(group.Alter("ADD MEMBER 'd'"), kOk);
    group.Pass(2 * kBeat);
    group.Elect("d");
    Expect(Changes(group, "d"), "replace waiting c>c ?");
}

// The leader dies with a joint entry that nobody has committed. The next one names the
// change before it can commit anything, and ends it.
void AnInheritedChangeIsNamed() {
    JoinedGroup group;
    Form(group);
    group.Bring("d", "d", true);
    group.Pass(2 * kBeat);
    const auto from = std::to_string(Configuration(group, "a"));
    Propose(group, Change::kReplace, "c", "d");
    group.Sync("a");
    const bool stored = group.Deliver("a", "b", false);
    assert(stored);
    Expect(Changes(group, "b"), "none reported");
    group.Kill("a");
    auto& election = group["b"].Election();
    for (unsigned int i = 0U; i < 8U && election.Status().role != "candidate"; ++i) {
        group.now = std::max(group.now, election.Status().deadline);
        election.Tick();
    }
    for (const auto* voter : {"c", "d"}) (void)group.Deliver("b", voter);
    assert(election.Status().role == "leader" && !election.Status().serving);
    Expect(Changes(group, "b"), "replace proposed c>d " + from);
    group.Pass(5 * kBeat);
    assert(group.Leader() == "b" && group.Voters() == "abd");
    Expect(Changes(group, "b"), "");
}

// A leader that is cut off cannot know that the others gave its change up. It names the
// change until it hears of them.
void AChangeThatIsGivenUpDisappears() {
    JoinedGroup group;
    Form(group);
    group.Bring("d", "d", true);
    group.Pass(2 * kBeat);
    const auto from = std::to_string(Configuration(group, "a"));
    Propose(group, Change::kReplace, "c", "d");
    group.Sync("a");
    group.Cut("a");
    group.Elect("b");
    Expect(Changes(group, "a"), "replace proposed c>d " + from);
    Expect(Changes(group, "b"), "");
    group.Heal("a");
    group.Pass(3 * kBeat);
    Expect(Changes(group, "a"), "none reported");
    Expect(Changes(group, "b"), "");
    assert(group.Voters() == "abc" && group.Learners() == "d");
}

// Each member says what its program knows and what its log needs. The leader says of the
// others what they told it, and NULL where they did not.
void VersionsAreThoseThatWereReported() {
    // The features that a group can turn on while it runs.
    constexpr std::uint32_t lacking = kReplicatedFeatures & ~(kFeatureActivation | kFeatureSecondaryIndexes);
    Cluster group(3U, 0U, {}, {}, lacking);
    group.Elect(0U, 1U);
    const auto show = [&](std::size_t member) {
        Session session(group.catalogs[member]);
        return std::make_unique<const Show>(session.Run(kShow));
    };
    const auto bits = [&](std::size_t member) {
        return std::uint64_t{ReadDataDirManifest(group.Path(member)).value().features.incompat};
    };
    for (std::size_t i = 0U; i < 3U; ++i) {
        const auto status = show(i);
        assert(Number(status->map(), "entry_version") == kReplicationEntryVersion);
        assert(Number(status->map(), "known_features") == kKnownFeatures.incompat);
        assert(Number(status->map(), "log_entry_version") == 1U && Number(status->map(), "log_features") == bits(i));
        assert(Get(status->map(), "progress").items.size() == (i == 0U ? 2U : 0U));
    }
    const auto expect = [&](std::size_t peer, bool connected, const std::optional<MemberVersions>& versions) {
        const auto status = show(0U);
        const auto& entry = Get(status->map(), "progress").items.at(peer - 1U);
        assert(Get(entry, "member_id").text == group.names[peer]);
        assert((Get(entry, "connected").text == "t") == connected);
        if (!versions) {
            assert(IsNull(entry, "entry_version") && IsNull(entry, "known_features"));
            return;
        }
        assert(Number(entry, "entry_version") == versions->entry_version);
        assert(Number(entry, "known_features") == versions->known_features);
    };
    const MemberVersions present{kReplicationEntryVersion, kKnownFeatures.incompat};
    expect(1U, true, present);
    expect(2U, true, present);
    // A program can know no feature at all. That is not the same as silence.
    const MemberVersions old{kReplicationEntryVersion, 0U};
    group[0].SetPeerInstance(Id("c"), group[2].instance, old);
    expect(2U, true, old);
    // C goes away, and then the leader is elected again. C can come back with any program.
    group[0].SetPeerInstance(Id("c"), {});
    expect(2U, false, old);
    group.now = std::max(group.now, group[0].Status().deadline);
    group[0].Tick();
    group.Drain(0U);
    group.Elect(0U, 1U);
    expect(1U, true, present);
    expect(2U, false, std::nullopt);
    group.Greet(0U, 2U);
    expect(2U, true, present);

    // An entry counts from the moment when the log has it.
    group.CatchUp(0U, 1U);
    const auto before = bits(0U);
    assert((before & kFeatureWriteTags) == 0U);
    Session session(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return session.Run("ENABLE FEATURE 'write_tags'"); });
    group.AwaitPending(0U, 1U);
    assert(bits(0U) == before && group[0].Status().needed.known_features == (before | kFeatureWriteTags));
    assert(group[1].Status().needed.known_features == before);
    group.Commit(0U, 1U);
    Expect(reply.get(), kOk);
    assert(Number(show(1U)->map(), "log_features") == (before | kFeatureWriteTags));
    // A restart reads the log and the directory again.
    session.Close();
    group.CatchUp(0U, 1U);
    group.Open(0U);
    assert(bits(0U) == (before | kFeatureWriteTags) && Number(show(0U)->map(), "log_features") == bits(0U));
}

constexpr std::string_view kSecret = "a-secret-of-this-group";
constexpr std::string_view kNext = "the-next-secret-of-it";

void WriteSecret(const std::filesystem::path& path, const std::vector<std::string_view>& lines) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    for (const auto line : lines) out << line << '\n';
    out.close();
    assert(out);
    std::filesystem::permissions(path, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
}

using Digests = std::vector<std::string>;

// A member that takes logins and has a peer secret of its own, as chunkdb_server has.
struct SecretServer {
    const std::filesystem::path secret;
    CommandEngine engine;

    SecretServer(const JoinedGroup& group, const std::string& label, std::filesystem::path file)
        : secret(std::move(file)), engine(Config(group.Root(label), secret), group[label].catalog) {}
    static EngineConfig Config(const std::filesystem::path& root, const std::filesystem::path& secret) {
        EngineConfig config;
        config.users = std::make_shared<UserRegistry>(root, std::nullopt, std::array<std::uint8_t, 32>{});
        config.peer_secret = std::make_shared<const PeerSecret>(secret.string());
        return config;
    }
    std::string Run(const std::string& user, const std::string& line) {
        SessionState session;
        const auto hello = test::LoginOnEngine(engine, session, user, "secret");
        if (!hello.starts_with('%')) Expect(hello, "a login");
        return engine.Execute(session, line + "\r\n");
    }
    // Nothing if the reply has no such field.
    std::optional<Digests> Shown(const std::string& user) {
        const Show show(Run(user, kShow));
        const auto* const field = Find(show.map(), "peer_secret_digests");
        if (field == nullptr) return std::nullopt;
        assert(field->type == '*');
        Digests digests;
        for (const auto& item : field->items) digests.emplace_back(item.text);
        return digests;
    }
};

// A new secret goes from member to member, and an administrator sees where it is.
void DigestsFollowARotation() {
    JoinedGroup group;
    group.Bring("b");
    const test::ScopedTempDir temp{"chunkdb-report"};
    const auto path = [&](const std::string& name) { return temp.path() / name; };
    for (const auto* name : {"a", "b"}) WriteSecret(path(name), {kSecret});
    SecretServer a(group, "a", path("a"));
    const auto run = [&](const std::string& line) {
        auto reply = std::async(std::launch::async, [&] { return a.Run("admin", line); });
        while (reply.wait_for(0s) != std::future_status::ready) {
            group.Turn();
            std::this_thread::yield();
        }
        Expect(reply.get(), kOk);
    };
    const auto verifier = scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations);
    run("CREATE USER watcher VERIFIER '" + scram::FormatVerifier(verifier) + "'");
    run("GRANT MONITOR, BACKUP ON * TO watcher");
    group.Pass(2 * kBeat);
    SecretServer b(group, "b", path("b"));

    // Members with one secret have one digest, and it is not the secret or its hash.
    const auto first = a.Shown("admin").value();
    assert(first.size() == 1U && first.front().size() == 32U && b.Shown("admin") == first);
    assert(first.front() != ReplicationDigestHex(crypto::Sha256Of(crypto::Bytes(kSecret))).substr(0U, 32U));
    // Whoever takes backups has the key of the digests, so MONITOR does not show them.
    assert(!a.Shown("watcher") && !b.Shown("watcher"));

    WriteSecret(b.secret, {kSecret, kNext});
    const auto both = b.Shown("admin").value();
    assert(both.size() == 2U && both.front() == first.front() && both.back() != both.front());
    assert(a.Shown("admin") == first);
    WriteSecret(b.secret, {kNext, kSecret});
    const Digests swapped{both.back(), both.front()};
    assert(b.Shown("admin") == swapped);
    WriteSecret(a.secret, {kNext});
    const Digests last{both.back()};
    assert(a.Shown("admin") == last);
    // A file that cannot be used accepts nobody.
    std::filesystem::remove(b.secret);
    assert(b.Shown("admin") == Digests{});

    // The digest needs the key, so nobody can compute it from a guess alone, and another
    // group has others.
    WriteSecret(b.secret, {kSecret});
    const PeerSecret alone(b.secret.string());
    const auto key = ReadUsersFile(group.Root("b")).value().secret;
    assert(alone.Digests(key) == first);
    auto other = key;
    other.back() ^= 1U;
    assert(alone.Digests(other) != first);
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
        const bool number = value.type == ':' || value.type == '(';
        field.text = number ? std::to_string(value.unsigned_value) : std::string(value.text);
        fields.emplace(std::string(map.items[i].text), std::move(field));
    }
    return fields;
}

ReplicationStartupRequest Request(const std::string& name, bool create) {
    ReplicationStartupRequest request;
    request.member = name;
    request.endpoint = JoinedGroup::Endpoint(name);
    for (const auto* peer : {"a", "b", "c"}) request.peers.push_back(JoinedGroup::Endpoint(peer));
    request.create = create;
    return request;
}

// What answers REPLICATION PROBE at the endpoint of B and of C. The others are silent.
using Answers = std::map<std::string, std::function<std::string()>>;

// A starts with --replication-create and the complete list of peers.
class Founder {
  public:
    explicit Founder(JoinedGroup& group) : group_(group), root_(group.Root("a")) {}

    // Whether it may create a group. If not, it asks for some rounds.
    bool Start(const Answers& answers) {
        const auto request = Request("a", true);
        const auto state = InspectReplicationDirectory(root_);
        CheckReplicationStartup(request, state);
        assert(!state.membership && !state.used);
        const ReplicationWaitingRoom room(root_);
        ReplicationJoin join(root_, request, [&](const std::string& endpoint, const ReplicationJoinRequest& asked,
                                                 std::stop_token) { return Join(answers, endpoint, asked); });
        ReplicationWaiting waiting(request, state.tables);
        std::stop_source stop;
        std::atomic<unsigned int> asked{0U};
        const bool create = waiting.AwaitCreate([&](const std::string& endpoint, std::stop_token) {
            // Four rounds with two peers.
            if (asked.fetch_add(1U) + 1U == 8U) stop.request_stop();
            for (const auto& [name, reply] : answers)
                if (JoinedGroup::Endpoint(name) == endpoint) return ReadProbeReply(endpoint, Fields(reply()));
            ReplicationProbeAnswer silent;
            silent.endpoint = endpoint;
            silent.failure = "connection refused";
            return silent;
        }, stop.get_token(), 1ms, &join);
        std::string status;
        waiting.AppendStatus(status);
        reason = Fields(status).at("reason").text;
        // Nothing of a group is there before the server may create one.
        assert(!ReadDataDirManifest(root_) && !InspectReplicationDirectory(root_).membership);
        return create;
    }
    void Refuses(const Answers& answers, std::string_view why) {
        const bool create = Start(answers);
        assert(!create);
        Expect(reason, why);
    }
    // The group that it asked for a place, which its directory remembers.
    [[nodiscard]] std::optional<StoreId> Asked() const {
        const auto join = InspectReplicationDirectory(root_).join;
        return join ? std::optional(join->asked) : std::nullopt;
    }
    void Wipe() const { std::filesystem::remove_all(root_); }
    // The answer of a member.
    [[nodiscard]] std::function<std::string()> Member(const std::string& label) const {
        return [this, label] { return Ask(label, "REPLICATION PROBE"); };
    }
    std::string reason{};

  private:
    std::string Ask(const std::string& label, const std::string& line, const Parameters& parameters = {}) const {
        auto& engine = group_[label].engine;
        SessionState peer;
        assert(engine.Execute(peer, "HELLO 3\r\n").starts_with('%'));
        peer.peer_login = true;
        return engine.Execute(peer, line + "\r\n", parameters);
    }
    [[nodiscard]] ReplicationJoinAnswer Join(const Answers& answers, const std::string& endpoint,
        const ReplicationJoinRequest& request) const {
        ReplicationJoinAnswer answer;
        for (const auto& entry : answers) {
            const auto& name = entry.first;
            if (JoinedGroup::Endpoint(name) != endpoint) continue;
            const auto statement = ReplicationJoinStatement(request);
            const auto& record = statement.parameter.value();
            const Parameters parameters{std::string(record.begin(), record.end())};
            const auto reply = Ask(name, statement.line, parameters);
            if (!reply.starts_with('-')) return ReadJoinReply(Fields(reply));
            answer.state = ReplicationJoinAnswer::State::kRefused;
            answer.detail = reply;
            return answer;
        }
        answer.detail = "connection refused";
        return answer;
    }

    JoinedGroup& group_;
    const std::filesystem::path root_;
};

// The founder lost its disk and has the flags of its first start. One peer in the group is
// enough to stop a second one, and so is one that does not answer.
void AFounderWithoutItsDiskCreatesNoSecondGroup() {
    JoinedGroup group;
    Form(group);
    group.Write();
    const auto id = group["a"].Group().membership.group;
    group.Lose("a");
    group.Elect("b");
    Founder founder(group);
    const auto b = founder.Member("b");
    const auto c = founder.Member("c");

    // It finds its group, whose log still gives a vote to the lost disk.
    founder.Refuses({{"b", b}, {"c", c}}, "name_in_use");
    assert(founder.Asked() == id && group.Status().joining.size() == 1U);
    // From now on its own directory names the group, also if nobody answers.
    founder.Refuses({}, "peer_unreachable");
    assert(founder.Asked() == id);

    // Only a follower answers. The leader does not.
    founder.Wipe();
    founder.Refuses({{"c", c}}, "no_leader");
    assert(founder.Asked() == id);

    // Nobody answers, or the only one that does has no disk any more either.
    founder.Wipe();
    founder.Refuses({}, "peer_unreachable");
    ReplicationWaiting empty_b(Request("b", false), false);
    ReplicationWaiting empty_c(Request("c", false), false);
    const auto waits = [](const ReplicationWaiting& server) {
        return [&server] {
            std::string reply;
            server.AppendProbe(reply);
            return reply;
        };
    };
    founder.Refuses({{"c", waits(empty_c)}}, "peer_unreachable");
    // It asked no group for a place.
    assert(!founder.Asked());
    founder.Refuses({{"b", b}, {"c", waits(empty_c)}}, "name_in_use");

    // A member that has failed still belongs to its group.
    founder.Wipe();
    group["c"].Election().Fence();
    founder.Refuses({{"b", waits(empty_b)}, {"c", c}}, "join_refused");
    assert(founder.Asked() == id);
    // It remembers the group even if all the others come back with empty disks.
    founder.Refuses({{"b", waits(empty_b)}, {"c", waits(empty_c)}}, "group_known");
    // Only if every listed server answers and none knows of a group, there is none.
    founder.Wipe();
    const bool create = founder.Start({{"b", waits(empty_b)}, {"c", waits(empty_c)}});
    assert(create);
}

}  // namespace

int main() {
    AStatementIsNamedUntilItIsCommitted();
    TheLeaderNamesItsOwnVotes();
    LearnersSayWhetherTheyWantAVote();
    AReplacementIsNamedWhileItWaits();
    AShortLogDoesNotKnowTheConfiguration();
    AnInheritedChangeIsNamed();
    AChangeThatIsGivenUpDisappears();
    VersionsAreThoseThatWereReported();
    DigestsFollowARotation();
    AFounderWithoutItsDiskCreatesNoSecondGroup();
}
