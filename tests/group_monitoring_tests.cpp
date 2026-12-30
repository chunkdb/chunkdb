// The metrics of a replication group, the readiness of its members and the
// files under monitoring/ (docs/MONITORING.md).
// Usage: chunkdb_group_monitoring_test <source-directory>

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "exporter_client.hpp"
#include "replication_cluster.hpp"
#include "replication_push.hpp"
#include "replication_receiver.hpp"
#include "store_manifest.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;

[[noreturn]] void Fail(const std::string& reason) {
    std::fprintf(stderr, "%s\n", reason.c_str());
    std::abort();
}

// SHOW METRICS of one server.
class Metrics {
  public:
    explicit Metrics(std::string_view text) {
        while (!text.empty()) {
            const auto line = text.substr(0U, text.find('\n'));
            text.remove_prefix(std::min(text.size(), line.size() + 1U));
            constexpr std::string_view kType = "# TYPE ";
            if (line.starts_with(kType)) {
                const auto end = line.find(' ', kType.size());
                const std::string name(line.substr(kType.size(), end - kType.size()));
                if (!families_.emplace(name, line.substr(end + 1U)).second) Fail("two families " + name);
            } else if (!line.empty() && line.front() != '#') {
                const auto end = line.rfind(' ');
                const std::string name(line.substr(0U, end));
                if (!samples_.emplace(name, line.substr(end + 1U)).second) Fail("two samples " + name);
            }
        }
    }
    static Metrics Of(Session& session) {
        const auto wire = session.Run("SHOW METRICS");
        const auto reply = DecodeReplicationValue(wire);
        assert(reply.type == '$');
        return Metrics(reply.text);
    }

    [[nodiscard]] bool Has(const std::string& name) const { return samples_.contains(name); }
    [[nodiscard]] std::uint64_t Value(const std::string& name) const {
        const auto found = samples_.find(name);
        if (found == samples_.end()) Fail("no sample " + name);
        return std::stoull(found->second);
    }
    void Expect(const std::string& name, std::uint64_t value) const {
        if (const auto found = Value(name); found != value)
            Fail(name + " is " + std::to_string(found) + " and not " + std::to_string(value));
    }
    [[nodiscard]] std::size_t Count(std::string_view family) const {
        return static_cast<std::size_t>(std::ranges::count_if(samples_,
            [&](const auto& sample) { return sample.first.starts_with(std::string(family) + "{"); }));
    }
    [[nodiscard]] const std::map<std::string, std::string>& families() const noexcept { return families_; }
    [[nodiscard]] const std::map<std::string, std::string>& samples() const noexcept { return samples_; }

  private:
    // The type of each family, and the value of each sample by its name with
    // its labels.
    std::map<std::string, std::string> families_{};
    std::map<std::string, std::string> samples_{};
};

const ReplicationPushValue* Find(const ReplicationPushValue& map, std::string_view key) {
    assert(map.type == '%');
    for (std::size_t i = 0U; i < map.items.size(); i += 2U)
        if (map.items[i].text == key) return &map.items[i + 1U];
    return nullptr;
}
const ReplicationPushValue& Get(const ReplicationPushValue& map, std::string_view key) {
    const auto* const found = Find(map, key);
    if (found == nullptr) Fail("SHOW REPLICATION GROUP has no " + std::string(key));
    return *found;
}
std::uint64_t Number(const ReplicationPushValue& map, std::string_view key) { return Get(map, key).unsigned_value; }
std::uint64_t Flag(const ReplicationPushValue& map, std::string_view key) {
    const auto& value = Get(map, key);
    assert(value.type == '#');
    return value.text == "t" ? 1U : 0U;
}
std::string MemberLabels(const ReplicationPushValue& map) {
    return "member_id=\"" + std::string(Get(map, "member_id").text) + "\",identity=\"" +
        std::string(Get(map, "identity").text) + "\"";
}

// The numbers of a copy, or no sample where SHOW has NULL.
void CompareCopy(const Metrics& metrics, const ReplicationPushValue& show, const std::string& prefix,
    const std::string& labels) {
    const auto& copy = Get(show, "copy");
    assert(copy.type == '%' || copy.type == '_');
    for (const auto* const field : {"bytes", "total_bytes", "files", "total_files", "failed_tries"}) {
        const auto name = prefix + "copy_" + field + labels;
        const auto* const value = copy.type == '%' ? &Get(copy, field) : nullptr;
        const bool known = value != nullptr && value->type != '_';
        assert(metrics.Has(name) == known);
        if (known) metrics.Expect(name, value->unsigned_value);
    }
    const auto idle = prefix + "copy_idle_seconds" + labels;
    assert(metrics.Has(idle) == (copy.type == '%'));
    if (copy.type == '%') metrics.Expect(idle, Number(copy, "idle_ms") / 1000U);
}

// Every metric of the group has the value of its field in SHOW REPLICATION
// GROUP. Nothing runs between the two statements.
Metrics Compare(const Cluster& group, std::size_t member) {
    Session session(group.catalogs[member]);
    const auto wire = session.Run("SHOW REPLICATION GROUP");
    const auto show = DecodeReplicationValue(wire);
    auto metrics = Metrics::Of(session);
    metrics.Expect("chunkdb_group_info{group_id=\"" + std::string(Get(show, "group_id").text) + "\"," + MemberLabels(show) + "}", 1U);
    metrics.Expect("chunkdb_group_writes_fenced", Flag(show, "writes_fenced"));
    for (const auto* const field : {"term", "commit_index", "applied_index", "last_index", "durable_index", "applied_durable_index"})
        metrics.Expect("chunkdb_group_" + std::string(field), Number(show, field));
    const std::string role(Get(show, "role").text);
    assert(metrics.Count("chunkdb_group_role") == kElectionRoles.size());
    for (const auto name : kElectionRoles)
        metrics.Expect("chunkdb_group_role{role=\"" + std::string(name) + "\"}", name == role ? 1U : 0U);
    metrics.Expect("chunkdb_group_role{role=\"" + role + "\"}", 1U);
    metrics.Expect("chunkdb_group_members{kind=\"voter\"}", Get(show, "voters").items.size());
    metrics.Expect("chunkdb_group_members{kind=\"incoming_voter\"}", Get(show, "incoming_voters").items.size());
    metrics.Expect("chunkdb_group_members{kind=\"learner\"}", Get(show, "learners").items.size());
    const auto* const tolerated = Find(show, "failures_tolerated");
    assert(metrics.Has("chunkdb_group_failures_tolerated") == (tolerated != nullptr));
    if (tolerated != nullptr) metrics.Expect("chunkdb_group_failures_tolerated", tolerated->unsigned_value);

    CompareCopy(metrics, show, "chunkdb_group_", {});
    const auto& progress = Get(show, "progress").items;
    for (const auto* const family : {"connected", "matched_index", "applied_index", "needs_snapshot"})
        assert(metrics.Count("chunkdb_group_member_" + std::string(family)) == progress.size());
    for (const auto& peer : progress) {
        const auto labels = "{" + MemberLabels(peer) + "}";
        metrics.Expect("chunkdb_group_member_connected" + labels, Flag(peer, "connected"));
        metrics.Expect("chunkdb_group_member_matched_index" + labels, Number(peer, "matched_index"));
        metrics.Expect("chunkdb_group_member_applied_index" + labels, Number(peer, "applied_index"));
        metrics.Expect("chunkdb_group_member_needs_snapshot" + labels, Flag(peer, "needs_snapshot"));
        CompareCopy(metrics, peer, "chunkdb_group_member_", labels);
        const auto lag = "chunkdb_group_member_lag_entries" + labels;
        const auto applied = Number(peer, "applied_index");
        assert(metrics.Has(lag) == (applied != 0U));
        if (applied != 0U) metrics.Expect(lag, Number(show, "commit_index") - applied);
    }
    // A log can end with entries of others, which are no writes of this member.
    assert(metrics.Value("chunkdb_group_undecided_writes") <= Number(show, "last_index") - Number(show, "commit_index"));
    return metrics;
}

void AddGreeting(const ReplicationPushValue& map, const std::string& prefix, ChunkReplyMap& greeting) {
    for (std::size_t i = 0U; i < map.items.size(); i += 2U) {
        const auto name = prefix + std::string(map.items[i].text);
        const auto& value = map.items[i + 1U];
        if (value.type == '%') AddGreeting(value, name + '.', greeting);
        else greeting.emplace(name, ChunkReplyField{value.type, std::string(value.text)});
    }
}

exporter::Readiness Ready(const Cluster& group, std::size_t member) {
    CommandEngine engine(EngineConfig{.require_auth = false}, group.catalogs[member]);
    SessionState session;
    const auto wire = engine.Execute(session, "HELLO 3\r\n");
    ChunkReplyMap greeting;
    AddGreeting(DecodeReplicationValue(wire), {}, greeting);
    return exporter::ReadinessOf(greeting);
}
void ExpectReady(const Cluster& group, std::size_t member, bool reads, bool writes) {
    const auto ready = Ready(group, member);
    if (ready.reads != reads || ready.writes != writes)
        Fail("member " + group.names[member] + " is not ready as expected: " + ready.state);
}

void TheMetricsFollowAFailover() {
    Cluster group;
    const auto compare = [&] {
        for (std::size_t i = 0U; i < group.members; ++i) (void)Compare(group, i);
    };
    const auto changes = [&](std::size_t member) {
        return Compare(group, member).Value("chunkdb_group_leader_changes_total");
    };
    compare();
    for (std::size_t i = 0U; i < group.members; ++i) ExpectReady(group, i, true, false);

    group.Elect(0U, 1U);
    compare();
    ExpectReady(group, 0U, true, true);
    ExpectReady(group, 1U, true, false);

    // A write that no quorum has decided.
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 5"); });
    group.AwaitPending(0U, 1U);
    Compare(group, 0U).Expect("chunkdb_group_undecided_writes", 1U);
    // Decided now, although no table has it yet.
    (void)group[0].SyncLog();
    (void)group.Deliver(0U, 1U);
    assert(group.Writes(0U).Pending() == 1U && group[0].Status().committed == group[0].Status().last);
    Compare(group, 0U).Expect("chunkdb_group_undecided_writes", 0U);
    group.Commit(0U, 1U);
    (void)Revision(reply.get());
    Compare(group, 0U).Expect("chunkdb_group_undecided_writes", 0U);

    const auto c = "{member_id=\"c\",identity=\"" + StoreIdHex(Id("c")) + "\"}";
    const auto settle = [&] {
        for (const std::size_t member : {1U, 2U}) {
            group.CatchUp(0U, member);
            // The next receipt reports what the last one let the member apply.
            (void)group.Deliver(0U, member);
        }
        compare();
        const auto metrics = Compare(group, 0U);
        metrics.Expect("chunkdb_group_member_lag_entries" + c, 0U);
        metrics.Expect("chunkdb_group_failures_tolerated", 1U);
    };
    settle();
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 6"));
    Compare(group, 0U).Expect("chunkdb_group_member_lag_entries" + c, 1U);
    settle();

    // A hears no majority any more. It takes no writes from that moment, and
    // still answers and serves reads.
    group.now = group[0].Status().deadline;
    ExpectReady(group, 0U, true, false);
    group[0].Tick();
    assert(group[0].Status().role == "follower");
    ExpectReady(group, 0U, true, false);
    compare();
    while (group.Writes(0U).Step()) {}
    s.Close();

    group.Elect(1U, 2U);
    compare();
    ExpectReady(group, 1U, true, true);
    ExpectReady(group, 0U, true, false);
    Session next(group.catalogs[1]);
    (void)Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 7"));
    group.CatchUp(1U, 0U);
    group.CatchUp(1U, 2U);
    compare();
    for (std::size_t i = 0U; i < group.members; ++i) assert(changes(i) == 1U);

    // The new leader loses C.
    group[1].SetPeerInstance(Id("c"), {});
    const auto lost = Compare(group, 1U);
    lost.Expect("chunkdb_group_member_connected" + c, 0U);
    lost.Expect("chunkdb_group_failures_tolerated", 0U);

    // A member that failed answers, but neither follows the group nor leads it.
    group[2].Fence();
    Session fenced(group.catalogs[2]);
    const auto metrics = Metrics::Of(fenced);
    metrics.Expect("chunkdb_group_role{role=\"fenced\"}", 1U);
    assert(!metrics.Has("chunkdb_group_durable_index") && !metrics.Has("chunkdb_group_applied_durable_index"));
    ExpectReady(group, 2U, false, false);
}

// What a member said to an earlier leadership is no news in the next one.
void TheLagStartsAnewWithEachTerm() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    (void)group.Deliver(0U, 2U);
    const auto lag = "chunkdb_group_member_lag_entries{member_id=\"c\",identity=\"" + StoreIdHex(Id("c")) + "\"}";
    Compare(group, 0U).Expect(lag, 0U);
    group.now = group[0].Status().deadline;
    group[0].Tick();
    while (group.Writes(0U).Step()) {}
    group.Elect(0U, 1U);
    assert(!Compare(group, 0U).Has(lag));
    group.CatchUp(0U, 2U);
    (void)group.Deliver(0U, 2U);
    Compare(group, 0U).Expect(lag, 0U);
}

// C misses entries that the log of A no longer has.
void OfferDirectory(const Cluster& group) {
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    assert(group[2].WantedDirectory());
}

void TheMetricsCountDirectoryCopies() {
    // Nobody listens there, so each try of C fails.
    Cluster group(3U, 0U, {}, {"chunks://127.0.0.1:1/", "chunks://127.0.0.1:2/", "chunks://127.0.0.1:3/"});
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 6"));
    Compare(group, 2U).Expect("chunkdb_group_snapshot_needed", 0U);
    OfferDirectory(group);
    // The next receipt tells the leader of the copy.
    (void)group.Deliver(0U, 2U);
    // Only for a look, or C would campaign below.
    group.now += 1500ms;
    Compare(group, 2U).Expect("chunkdb_group_copy_idle_seconds", 1U);
    Compare(group, 0U).Expect("chunkdb_group_member_copy_idle_seconds{member_id=\"c\",identity=\"" + StoreIdHex(Id("c")) + "\"}", 1U);
    group.now -= 1500ms;
    Compare(group, 0U).Expect("chunkdb_group_member_needs_snapshot{member_id=\"c\",identity=\"" + StoreIdHex(Id("c")) + "\"}", 1U);
    Compare(group, 2U).Expect("chunkdb_group_snapshot_needed", 1U);

    const std::string failed = "chunkdb_group_snapshot_transfers_total{outcome=\"failed\"}";
    const std::string installed = "chunkdb_group_snapshot_transfers_total{outcome=\"installed\"}";
    Compare(group, 2U).Expect(failed, 0U);
    {
        const auto secret = group.temp.path() / "secret";
        std::ofstream out(secret);
        out << "a-secret-of-this-group\n";
        out.close();
        assert(out);
        std::filesystem::permissions(secret, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
        const ReplicationPeerCredentials credentials{std::make_shared<const PeerSecret>(secret.string()), {}};
        const auto workers = StartElectionWorkers(group.Group(2U), credentials, group.Path(2U),
            [](const ElectionDirectory&, ReceivedSnapshot&, const ReplicationTreeStager&) {});
        Session session(group.catalogs[2]);
        const auto until = std::chrono::steady_clock::now() + 60s;
        while (Metrics::Of(session).Value(failed) == 0U) {
            assert(std::chrono::steady_clock::now() < until);
            std::this_thread::sleep_for(20ms);
        }
    }
    Compare(group, 2U).Expect(installed, 0U);
    assert(Compare(group, 2U).Value("chunkdb_group_copy_failed_tries") != 0U);
    TakeDirectory(group, 0U);
    const auto after = Compare(group, 2U);
    after.Expect(installed, 1U);
    after.Expect("chunkdb_group_snapshot_needed", 0U);
    assert(!after.Has("chunkdb_group_copy_bytes"));
}

// An installation holds back every statement, for as long as an older one
// runs. The live check still gets its answer.
void AWaitingInstallDoesNotLookDead() {
    Cluster group;
    EngineConfig config;
    config.require_auth = true;
    config.users = std::make_shared<UserRegistry>(group.Path(0U), std::nullopt, std::array<std::uint8_t, 32>{}, true);
    CommandEngine engine(config, group.catalogs[0]);
    SessionState session;
    std::unique_lock install(group.Group(0U).publication);
    auto reply = std::async(std::launch::async, [&] { return engine.Execute(session, "HELLO 3\r\n"); });
    const bool answered = reply.wait_for(30s) == std::future_status::ready;
    // Lets a waiting statement end before the test reports it.
    install.unlock();
    const auto text = reply.get();
    assert(answered && text.starts_with("-ERR AUTH_REQUIRED"));

    // An installation that failed needs a restart, which the check asks for.
    NeedRestart(group, 0U);
    SessionState later;
    ExpectPart(engine.Execute(later, "HELLO 3\r\n"), "-ERR INVALID_ARGUMENT reason=replication_fenced ");
}

void OnlyAKnownStateIsReady() {
    const auto ready = [](std::string_view state, std::string_view role, bool read_only, bool fenced) {
        ChunkReplyMap greeting;
        greeting.emplace("replication.read_only", ChunkReplyField{'#', read_only ? "t" : "f"});
        if (!state.empty()) {
            greeting.emplace("replication.group.state", ChunkReplyField{'$', std::string(state)});
            greeting.emplace("replication.group.writes_fenced", ChunkReplyField{'#', fenced ? "t" : "f"});
        }
        if (!role.empty()) greeting.emplace("replication.group.role", ChunkReplyField{'$', std::string(role)});
        const auto result = exporter::ReadinessOf(greeting);
        assert(!result.state.empty());
        return std::pair(result.reads, result.writes);
    };
    const std::pair neither(false, false);
    const std::pair reads(true, false);
    const std::pair both(true, true);
    // Without a group.
    assert(ready({}, {}, false, false) == both && ready({}, {}, true, false) == reads);
    assert(ready("bootstrapped", "leader", false, false) == both);
    // A leader that serves its term and lost its quorum, and one that still
    // applies what it inherited.
    assert(ready("bootstrapped", "leader", false, true) == reads && ready("bootstrapped", "leader", true, false) == reads);
    for (const auto* const role : {"follower", "candidate", "learner"})
        assert(ready("bootstrapped", role, true, true) == reads);
    for (const auto* const role : {"removed", "fenced", "joining", ""})
        assert(ready("bootstrapped", role, false, false) == neither);
    for (const auto* const state : {"waiting", "joining"})
        assert(ready(state, "leader", false, false) == neither && ready(state, {}, false, false) == neither);
    assert(Throws([] { (void)exporter::ReadinessOf({}); }));
}

std::string ReadText(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) Fail("cannot read " + path.string());
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

bool IsNamePart(char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'; }

// One use of a metric in a query: its name and the labels that it selects.
struct Use {
    std::string name{};
    // The value is empty if the query does not compare it with a plain text.
    std::vector<std::pair<std::string, std::string>> labels{};
};

std::vector<Use> Uses(std::string text) {
    // Quotes inside a JSON string.
    std::erase(text, '\\');
    std::vector<Use> uses;
    for (std::size_t at = text.find("chunkdb_"); at != std::string::npos; at = text.find("chunkdb_", at)) {
        auto& use = uses.emplace_back();
        while (at < text.size() && IsNamePart(text[at])) use.name += text[at++];
        if (at == text.size() || text[at] != '{') continue;
        while (text[at] != '}') {
            ++at;
            std::string label;
            while (IsNamePart(text.at(at))) label += text[at++];
            const auto quote = text.find('"', at);
            const auto end = text.find('"', quote + 1U);
            if (label.empty() || end == std::string::npos) Fail("cannot read the labels of " + use.name);
            const bool plain = text.substr(at, quote - at) == "=" && text[quote + 1U] != '$';
            use.labels.emplace_back(label, plain ? text.substr(quote + 1U, end - quote - 1U) : std::string());
            at = end + 1U;
        }
    }
    return uses;
}

// The dashboards and the alerts ask only for what a server exports, and the
// documentation names every metric and alert.
void TheFilesUseExistingMetrics(const std::filesystem::path& source) {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    (void)group.Deliver(0U, 2U);
    Session session(group.catalogs[0]);
    const auto server = Metrics::Of(session);
    // What the exporter adds.
    const Metrics added(exporter::DownBody());
    auto families = server.families();
    families.insert(added.families().begin(), added.families().end());

    const auto manual = ReadText(source / "docs" / "EXPORTER.md");
    for (const auto& family : families)
        if (manual.find('`' + family.first + '`') == std::string::npos) Fail("docs/EXPORTER.md does not name " + family.first);

    const auto check = [&](const std::filesystem::path& path) {
        const auto uses = Uses(ReadText(path));
        if (uses.empty()) Fail(path.string() + " uses no metric");
        for (const auto& use : uses) {
            auto family = use.name;
            for (const std::string_view suffix : {"_bucket", "_sum", "_count"}) {
                if (!family.ends_with(suffix)) continue;
                const auto base = families.find(family.substr(0U, family.size() - suffix.size()));
                if (base != families.end() && base->second == "histogram") family = base->first;
            }
            if (!families.contains(family)) Fail(path.string() + " uses " + use.name + ", which no server exports");
            for (const auto& [label, value] : use.labels) {
                // Prometheus adds these two.
                if (label == "job" || label == "instance") continue;
                const auto wanted = label + "=\"" + (value.empty() ? std::string() : value + '"');
                const bool known = std::ranges::any_of(server.samples(), [&](const auto& sample) {
                    return sample.first.starts_with(use.name + '{') && sample.first.find(wanted) != std::string::npos;
                });
                if (!known) Fail(path.string() + ": " + use.name + " has no label " + wanted);
            }
        }
    };
    const auto guide = ReadText(source / "docs" / "MONITORING.md");
    std::size_t files = 0U;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(source / "monitoring")) {
        if (!entry.is_regular_file()) continue;
        const auto extension = entry.path().extension();
        if (extension != ".json" && extension != ".yml") continue;
        ++files;
        check(entry.path());
        if (guide.find(entry.path().filename().string()) == std::string::npos)
            Fail("docs/MONITORING.md does not name " + entry.path().string());
        if (extension != ".yml") continue;
        const auto rules = ReadText(entry.path());
        constexpr std::string_view kAlert = "- alert: ";
        std::size_t alerts = 0U;
        for (auto at = rules.find(kAlert); at != std::string::npos; at = rules.find(kAlert, at)) {
            at += kAlert.size();
            const auto name = rules.substr(at, rules.find_first_of("\r\n", at) - at);
            if (guide.find('`' + name + '`') == std::string::npos) Fail("docs/MONITORING.md does not name " + name);
            ++alerts;
        }
        assert(alerts != 0U);
    }
    assert(files == 4U);
}

}  // namespace

int main(int argc, char** argv) {
    assert(argc == 2);
    TheMetricsFollowAFailover();
    TheLagStartsAnewWithEachTerm();
    TheMetricsCountDirectoryCopies();
    AWaitingInstallDoesNotLookDead();
    OnlyAKnownStateIsReady();
    TheFilesUseExistingMetrics(argv[1]);
    return 0;
}
