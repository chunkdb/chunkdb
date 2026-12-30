// ENABLE FEATURE in a replication group with synchronous writes
// (docs/design/SYNCHRONOUS_WRITES.md, Features): one entry for each feature on every
// member, the programs that have to know it, entries that need it, the vote in
// the same file, copies and backups, and a stop at every durable step.
//
// The group of replication_cluster.hpp runs step by step.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <ios>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "backup.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "process_lock.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_cluster.hpp"
#include "replication_directory_log.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"
#include "replication_snapshot.hpp"
#include "replication_transfer.hpp"
#include "replication_tree.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "verify.hpp"
#include "wait_test_utils.hpp"

namespace chunkdb {
struct ReplicationWritesTestAccess {
    // The statement whose turn it is, and `count` - 1 that wait for theirs.
    static void AwaitStatements(ReplicationWrites& writes, std::size_t count) {
        const auto waiting = [&] {
            std::lock_guard lock(writes.exclusive_.mutex_);
            return writes.exclusive_.queue_.size();
        };
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (waiting() < count) {
            assert(std::chrono::steady_clock::now() < deadline);
            std::this_thread::yield();
        }
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using Path = std::filesystem::path;

constexpr const char* kBeforeMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_BEFORE_MARKER_ONCE";
constexpr const char* kAfterMarker = "CHUNKDB_FAILPOINT_CRASH_REPLICATION_CHANGE_AFTER_MARKER_ONCE";
constexpr const char* kBeforeTables = "CHUNKDB_FAILPOINT_FEATURE_TABLE_0_BEFORE_PUBLISH_ONCE";
constexpr const char* kBetweenTables = "CHUNKDB_FAILPOINT_FEATURE_TABLE_1_AFTER_PUBLISH_ONCE";
constexpr const char* kBeforeRoot = "CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_BEFORE_PUBLISH_ONCE";
constexpr const char* kAfterRoot = "CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_AFTER_PUBLISH_ONCE";

// What a group can lack that was made from an older directory. It always has
// feature_activation, and new directories lack secondary_indexes too.
constexpr std::uint32_t kLacking = kReplicatedFeatures & ~(kFeatureActivation | kFeatureSecondaryIndexes);

std::string Enable(std::string_view feature) { return "ENABLE FEATURE '" + std::string(feature) + "'"; }

// A program that lacks these features.
MemberVersions Without(std::uint32_t features) {
    return {kReplicationEntryVersion, std::uint64_t{kKnownFeatures.incompat} & ~std::uint64_t{features}};
}

std::uint32_t DirectoryBits(const Path& root) { return ReadDataDirManifest(root).value().features.incompat; }

// Whether the directory has the feature. All its tables have it then, if it is
// one of tables, and none has it otherwise.
bool Enabled(const Path& root, const FeatureDefinition& feature) {
    const bool enabled = (DirectoryBits(root) & feature.incompat) != 0U;
    std::size_t tables = 0U;
    for (const auto& entry : std::filesystem::directory_iterator(root / "tables")) {
        const auto manifest = ReadStoreManifest(entry.path()).value();
        assert(((manifest.features.incompat & feature.incompat) != 0U) == (enabled && feature.table_scoped));
        ++tables;
    }
    assert(tables != 0U);
    return enabled;
}
bool Enabled(const Path& root, std::string_view feature) { return Enabled(root, *FindFeature(feature)); }

// The open tables of a member know the feature too.
void ExpectServed(const Cluster& group, std::size_t member, const FeatureDefinition& feature) {
    assert(Enabled(group.Path(member), feature));
    if (!feature.table_scoped) return;
    for (const char* const table : {"mortal", "other", "t", "words"}) {
        const auto lease = group.catalogs[member]->Require(table)->Acquire();
        assert((lease->store().features().incompat & feature.incompat) != 0U);
    }
}

// Whether a new session on this member can give all its writes a tag.
bool TakesDefaultTag(const Cluster& group, std::size_t member) {
    CommandEngine engine(EngineConfig{.require_auth = false}, group.catalogs[member]);
    SessionState session;
    const auto reply = engine.Execute(session, "HELLO 3 WITH default_tag=x'41'\r\n");
    const bool applied = session.hello_options.default_tag.has_value();
    ExpectPart(reply, applied ? "$11\r\ndefault_tag\r\n$1\r\nA\r\n$11\r\nnot_applied\r\n%0\r\n"
        : "$11\r\nnot_applied\r\n%1\r\n$11\r\ndefault_tag\r\n%1\r\n$6\r\nreason\r\n$16\r\nfeature_disabled\r\n");
    return applied;
}

std::string Verified(const Path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
    return report.str();
}

void EveryFeatureReachesEveryMember() {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    {
        Session s(group.catalogs[0]);
        Session follower(group.catalogs[1]);
        const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
            return group.Write(0U, 1U, s, line, parameters);
        };
        ExpectPart(run("SET BLOCK 0 0 IN t n = 2 TAG $1", {"tag"}), "reason=feature_disabled feature=write_tags");
        ExpectPart(run("SET BLOCK 0 0 IN t n = 2 PUBLISH 'c' $1", {"message"}), "reason=feature_disabled feature=messages");
        for (const auto& feature : kFeatureRegistry) {
            if ((kReplicatedFeatures & feature.incompat) == 0U) continue;
            const auto line = Enable(feature.name);
            const bool missing = feature.incompat != kFeatureActivation;
            assert(Enabled(group.Path(0U), feature) != missing);
            ExpectPart(follower.Run(line), "INVALID_ARGUMENT reason=not_leader leader_id=a");
            const auto before = group[0].Status().last.index;
            Expect(run(line), "+OK\r\n");
            assert(group[0].Status().last.index == before + (missing ? 1U : 0U));
            if (missing) {
                const auto entry = group[0].ReadyEntry(group[0].Status().committed.index);
                assert(FeaturesOf(entry) == feature.incompat && DecodeChangeEntry(entry.payload).tables.empty());
                assert(!Enabled(group.Path(1U), feature));
            }
            group.CatchUp(0U, 1U);
            for (std::size_t i = 0U; i < 2U; ++i) {
                ExpectServed(group, i, feature);
                assert(!std::filesystem::exists(group.Path(i) / kFeaturePendingFileName));
                assert(TakesDefaultTag(group, i) == Enabled(group.Path(i), "write_tags"));
            }
            // It is on already.
            Expect(run(line), "+OK\r\n");
            assert(group[0].Status().last.index == before + (missing ? 1U : 0U));
        }
        (void)Revision(run("SET BLOCK 0 0 IN t n = 2 PUBLISH 'c' $1 TAG $2", {"message", "tag"}));
        Expect(run("CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
        (void)Revision(run("SET BLOCK 0 0 IN fresh n = 3 TAG $1", {"tag"}));
        group.CatchUp(0U, 1U);
        Expect(follower.Run("GET BLOCK 0 0 FROM t"), Row(2U));
        Expect(follower.Run("GET BLOCK 0 0 FROM fresh"), Row(3U));
        // C makes all of it at once.
        group.CatchUp(0U, 2U);
    }
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        for (const auto& feature : kFeatureRegistry)
            if ((kReplicatedFeatures & feature.incompat) != 0U) ExpectServed(group, i, feature);
        group.ExpectClean(i);
    }
}

// What a group cannot use is refused by name. What it has from its start is on.
void TheOtherFeaturesAreNoChange() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto last = group[0].Status().last;
    const auto bits = DirectoryBits(group.Path(0U));
    for (const char* const name : {"shared_durability_log", "wal_archive", "wal_archive_time"})
        ExpectPart(s.Run(Enable(name)), "INVALID_ARGUMENT reason=feature_unavailable feature=" + std::string(name));
    ExpectPart(s.Run(Enable("quorum_failover")), "reason=startup_required feature=quorum_failover");
    ExpectPart(s.Run(Enable("nothing")), "reason=unknown_feature feature=nothing");
    for (const char* const name : {"chunk_model", "commit_groups", "catalog_revision", "feature_activation"})
        Expect(group.Write(0U, 1U, s, Enable(name)), "+OK\r\n");
    assert(group[0].Status().last == last && DirectoryBits(group.Path(0U)) == bits);
}

// Every voter has to know the feature, also one that is away. A learner only
// must not have said that it does not.
void EveryMemberHasToKnowTheFeature() {
    Cluster group(4U, 1U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    const auto report = [&](std::size_t member, MemberVersions versions) {
        group.programs[member] = versions;
        group.Greet(0U, member);
    };
    const MemberVersions known = Without(0U);
    auto s = std::make_unique<Session>(group.catalogs[0]);
    const auto refused = [&](const std::string& name, const std::string& member) {
        const auto last = group[0].Status().last;
        const auto reply = group.Write(0U, 1U, *s, Enable(name));
        ExpectPart(reply, "INVALID_ARGUMENT reason=member_feature feature=" + name);
        ExpectPart(reply, "'" + name + "': " + member + ";");
        assert(group[0].Status().last == last && !Enabled(group.Path(0U), name));
    };
    report(2U, Without(kFeatureWriteTags));
    refused("write_tags", "c");
    report(2U, {kReplicationEntryVersion - 1U, known.known_features});
    refused("write_tags", "c");
    report(3U, Without(kFeatureWriteTags));
    refused("write_tags", "c, d");
    report(2U, known);
    refused("write_tags", "d");
    // D has said nothing yet, and C has said it before it went away.
    report(3U, {});
    group[0].SetPeerInstance(Id("c"), {});
    Expect(group.Write(0U, 1U, *s, Enable("write_tags")), "+OK\r\n");
    s.reset();

    // C can come back with another program, so it has to say it in each term.
    group.now = std::max(group.now, group[0].Status().deadline);
    group[0].Tick();
    group.Drain(0U);
    group.Elect(0U, 1U);
    s = std::make_unique<Session>(group.catalogs[0]);
    refused("messages", "c");
    group.Greet(0U, 2U);
    Expect(group.Write(0U, 1U, *s, Enable("messages")), "+OK\r\n");

    // C comes back with an older program while the statement waits for a table.
    // The entry is not staged, and the table serves again.
    auto lease = group.catalogs[0]->Require("t")->Acquire();
    auto reply = test::RunUntilWaiting(test::WaitPoint::kLeases, [&] { return s->Run(Enable("feed_slots")); });
    const auto last = group[0].Status().last;
    report(2U, Without(kFeatureFeedSlots));
    lease.reset();
    ExpectPart(reply.get(), "INVALID_ARGUMENT reason=member_feature feature=feed_slots");
    assert(group[0].Status().last == last && !Enabled(group.Path(0U), "feed_slots"));
    (void)Revision(group.Write(0U, 1U, *s, "SET BLOCK 0 0 IN t n = 2"));

    // A learner that would refuse what the log has gets no vote.
    group.Greet(0U, 3U);
    group.CatchUp(0U, 3U);
    (void)group.Deliver(0U, 3U);
    const auto term = group[0].Status().state.term;
    report(3U, Without(kFeatureMessages));
    assert(group[0].Propose(term, true, "d").refusal == "member_feature");
    report(3U, known);
    assert(group[0].Propose(term, true, "d").refusal.empty());
}

// A server that joins has to know what the log enables, also before the leader
// applied it. From its admission on it counts for the next feature.
void AJoiningServerCounts() {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    MemberRecord request;
    request.identity.fill(0xeeU);
    request.name = "new";
    request.endpoint = "chunks://new.example:4242/";
    const auto join = [&](MemberVersions versions) {
        return group[0].Join(request, true, versions, {kReplicationEntryVersion, DirectoryBits(group.Path(0U))});
    };
    auto reply = std::async(std::launch::async, [&] { return s.Run(Enable("write_tags")); });
    group.AwaitPending(0U, 1U);
    assert(!Enabled(group.Path(0U), "write_tags"));
    const auto early = join(Without(kFeatureWriteTags));
    assert(early.state == ElectionJoin::State::kRefused && early.refusal == "member_feature");
    group.Commit(0U, 1U);
    Expect(reply.get(), "+OK\r\n");
    assert(join(Without(kFeatureWriteTags)).refusal == "member_feature");
    assert(join(Without(kFeatureMessages)).state == ElectionJoin::State::kPending);
    const auto refused = group.Write(0U, 1U, s, Enable("messages"));
    ExpectPart(refused, "INVALID_ARGUMENT reason=member_feature feature=messages");
    ExpectPart(refused, ": new;");
}

// A program from before a feature stores no entry that enables it. An unknown
// bit stands in for that feature.
void AnOldProgramRefusesTheEntry() {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run(Enable("write_tags")); });
    group.AwaitPending(0U, 1U);
    (void)group[0].SyncLog();
    const auto request = group[0].Request(Id("b")).value();
    auto newer = request;
    auto& entry = newer.entries.back();
    auto change = DecodeChangeEntry(entry.payload);
    change.features = 0x80000000U;
    entry.payload = EncodeChangeEntry(change);
    const auto last = group[1].Status().last;
    std::string refusal;
    try {
        (void)group[1].Receive(Id("a"), group[0].instance, newer);
    } catch (const std::exception& error) {
        refusal = error.what();
    }
    ExpectPart(refusal, "upgrade this member");
    assert(group[1].Status().last == last && group[1].Status().enabled);
    assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
    group.Commit(0U, 2U);
    Expect(reply.get(), "+OK\r\n");
}

// Tagged writes and a new table follow the feature in the log. A member that has
// all of them in one append applies them in that order, also after a restart.
void EntriesFollowTheFeatureTheyNeed() {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    {
        Session s(group.catalogs[0]);
        const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
            return group.Write(0U, 1U, s, line, parameters);
        };
        const auto watch = group.catalogs[2]->Require("t")->SubscribeFeed();
        (void)Revision(run("SET BLOCK 0 0 IN t n = 2"));
        Expect(run(Enable("write_tags")), "+OK\r\n");
        (void)Revision(run("SET BLOCK 0 0 IN t n = 3 TAG $1", {"first"}));
        Expect(run("CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
        (void)Revision(run("SET BLOCK 0 0 IN fresh n = 4 TAG $1", {"second"}));
        while (group[2].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 2U);
        assert(!Enabled(group.Path(2U), "write_tags"));
        group.Drain(2U);
        const auto plain = watch->Next(30s);
        assert(plain && plain->kind == FeedEntry::Kind::kChange && !plain->tag);
        const auto tagged = watch->Next(30s);
        assert(tagged && tagged->kind == FeedEntry::Kind::kChange && tagged->tag && *tagged->tag == "first");
        // B stops with all of them in its log and none in its tables.
        while (group[1].Status().last != group[0].Status().last) (void)group.Deliver(0U, 1U);
    }
    group.Crash(1U);
    group.CatchUp(0U, 1U);
    group.Kill(0U);
    // B leads, and a session there can tag its writes.
    group.Elect(1U, 2U);
    {
        Session next(group.catalogs[1]);
        Expect(next.Run("GET BLOCK 0 0 FROM fresh"), Row(4U));
        (void)Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN fresh n = 5 TAG $1", {"third"}));
        Expect(group.Write(1U, 2U, next, Enable("write_tags")), "+OK\r\n");
    }
    group.CatchUp(1U, 2U);
    group.ExpectClean(1U);
    group.ExpectClean(2U);
}

// The leadership ends while the statement waits for its quorum with every table
// closed. The entry is lost, or the next leader keeps it.
void ANewLeaderDecidesTheFeature() {
    for (const bool kept : {false, true}) {
        Cluster group(3U, 0U, {}, {}, kLacking);
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        Session s(group.catalogs[0]);
        auto reply = std::async(std::launch::async, [&] { return s.Run(Enable("write_tags")); });
        group.AwaitPending(0U, 1U);
        assert(group[0].SyncLog());
        if (kept) {
            // B stores the entry, and its receipt is lost with the leader.
            const auto request = group[0].Request(Id("b")).value();
            assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
        }
        group.Elect(1U, 2U);
        assert(Enabled(group.Path(1U), "write_tags") == kept && !Enabled(group.Path(0U), "write_tags"));
        group.CatchUp(1U, 0U);
        ExpectPart(reply.get(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
        assert(Enabled(group.Path(0U), "write_tags") == kept);
        ExpectPart(s.Run(Enable("write_tags")), "reason=stale_term");

        // A repeat on the next leader ends the same way in both cases.
        Session next(group.catalogs[1]);
        const auto before = group[1].Status().last.index;
        Expect(group.Write(1U, 2U, next, Enable("write_tags")), "+OK\r\n");
        assert(group[1].Status().last.index == before + (kept ? 0U : 1U));
        (void)Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 2 TAG $1", {"tag"}));
        group.CatchUp(1U, 0U);
        ExpectServed(group, 0U, *FindFeature("write_tags"));
        Session member(group.catalogs[0]);
        Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(2U));
    }
}

// The statement waits for a reader of table t. An entry of table other is still
// on its way then, and the applying thread has to get in for it.
void TablesCloseTogether() {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    auto lease = group.catalogs[0]->Require("t")->Acquire();
    ExpectPart(writer.Run("SET BLOCK 0 0 IN other n = 5"), "OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout");
    auto reply = test::RunUntilWaiting(test::WaitPoint::kLeases, [&] { return s.Run(Enable("write_tags")); });
    group.Commit(0U, 1U);
    lease.reset();
    Expect(group.Pump(0U, 1U, [&] { return reply.get(); }), "+OK\r\n");
    Expect(s.Run("GET BLOCK 0 0 FROM other"), Row(5U));
    ExpectServed(group, 0U, *FindFeature("write_tags"));
}

// The user loses ADMIN while the statement waits for the change that takes it.
void ARightIsCheckedAgain() {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    const auto users = std::make_shared<UserRegistry>(group.Path(0U), std::nullopt, std::array<std::uint8_t, 32>{});
    EngineConfig config;
    config.users = users;
    config.txn_max_duration = 60s;
    CommandEngine engine(std::move(config), group.catalogs[0]);
    const auto run = [&](SessionState& session, const std::string& line, const Parameters& parameters = {}) {
        return engine.Execute(session, line + "\r\n", parameters);
    };
    const auto open = [&](SessionState& session, const std::string& user) {
        const auto login = scram::StartClientLogin(user, scram::NewNonce());
        const auto first = run(session, "HELLO 3 USER " + user + " $1", {login.first});
        assert(first.starts_with("+SCRAM "));
        const auto last = scram::FinishClientLogin(login, "secret", first.substr(7U, first.size() - 9U));
        assert(run(session, "AUTH $1", {last.message}).starts_with('%'));
    };
    SessionState admin;
    SessionState bot;
    open(admin, "admin");
    open(bot, "reader");
    ExpectPart(run(bot, Enable("write_tags")), "PERMISSION_DENIED");
    Expect(group.Pump(0U, 1U, [&] { return run(admin, "GRANT ADMIN ON * TO reader"); }), "+OK\r\n");
    auto taken = std::async(std::launch::async, [&] { return run(admin, "REVOKE ADMIN ON * FROM reader"); });
    group.AwaitPending(0U, 1U);
    auto late = std::async(std::launch::async, [&] { return run(bot, Enable("write_tags")); });
    ReplicationWritesTestAccess::AwaitStatements(group.Writes(0U), 2U);
    const auto last = group[0].Status().last;
    group.Pump(0U, 1U, [&] {
        taken.wait();
        late.wait();
        return true;
    });
    Expect(taken.get(), "+OK\r\n");
    ExpectPart(late.get(), "PERMISSION_DENIED");
    assert(group[0].Status().last == last && !Enabled(group.Path(0U), "write_tags"));
    Expect(group.Pump(0U, 1U, [&] { return run(admin, Enable("write_tags")); }), "+OK\r\n");
}

// The bits, the version floor and the vote are in one file.
void NoVoteAndNoBitIsLost() {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    auto& member = group[2];
    const auto last = member.Status().last;
    const auto prefix = member.AppliedCut(last).value();
    const auto term = member.Status().state.term;
    std::thread enabling([&] {
        std::uint64_t floor = 1000U;
        for (const auto& feature : kFeatureRegistry) {
            if ((kLacking & feature.incompat) == 0U) continue;
            member.EnableFeatures(feature.incompat);
            member.RaiseVersionFloor(++floor);
        }
    });
    constexpr std::uint64_t kVotes = 24U;
    for (std::uint64_t i = 1U; i <= kVotes; ++i) {
        ElectionRequest request;
        request.vote = true;
        request.term = term + i;
        request.previous = last;
        request.prefix = prefix;
        assert(member.Receive(Id("b"), group[1].instance, request).accepted);
    }
    enabling.join();
    const auto manifest = ReadDataDirManifest(group.Path(2U)).value();
    assert((manifest.features.incompat & kLacking) == kLacking && DataDirVersionFloor(manifest) > 1000U);
    assert(manifest.replication_term_vote->term == term + kVotes && manifest.replication_term_vote->voted_for == Id("b"));
}

// A manifest without a bit that the log enabled was put there, and the journal of
// a standalone activation is none of a member. Neither directory opens.
void AStartRefusesForeignMetadata() {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Expect(group.Write(0U, 1U, s, Enable("write_tags")), "+OK\r\n");
    group.CatchUp(0U, 1U);
    group.Writes(1U).MakeAppliedDurable();
    group.Kill(1U);
    const auto root = group.Path(1U);
    const auto file = LoadFile(DataDirManifestPath(root));
    auto manifest = ParseDataDirManifest(file);
    manifest.features.incompat &= ~kFeatureWriteTags;
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(manifest), true, true);
    assert(Throws([&] { group.Open(1U); }));
    std::ostringstream report;
    assert(VerifyDataDirectory(root, report).errors != 0U);
    ExpectPart(report.str(), "the directory manifest lacks a feature that the log enabled");
    AtomicWrite(DataDirManifestPath(root), file, true, true);

    FeatureActivationJournal journal;
    journal.data_dir_id = manifest.data_dir_id;
    journal.feature = kFeatureMessages;
    AtomicWrite(root / kFeaturePendingFileName, EncodeFeatureActivationJournal(journal), true, true);
    assert(Throws([&] { group.Open(1U); }));
    assert(!Enabled(root, "messages") && std::filesystem::remove(root / kFeaturePendingFileName));
    group.Open(1U);
    group.CatchUp(0U, 1U);
    group.ExpectClean(1U);
}

// Takes the bit out of the manifest of one table, as an older copy of it would.
void PutBack(const Path& table, std::uint32_t feature) {
    auto manifest = ReadStoreManifest(table).value();
    manifest.features.incompat &= ~feature;
    AtomicWrite(StoreManifestPath(table), SerializeStoreManifest(manifest), true, true);
}

// Nothing brings a table the bit of a finished entry again. That is an error also
// if the log no longer has the entry, as long as another table shows the bit.
void VerifyFindsATableThatWasPutBack() {
    enum class Log { kApplied, kBeforeTheMarker, kDropped };
    for (const auto state : {Log::kApplied, Log::kBeforeTheMarker, Log::kDropped}) {
        Cluster group(3U, 0U, {}, {}, kLacking);
        if (state == Log::kDropped) {
            group.options.retain_bytes = 1U;
            group.Open(1U);
        }
        group.Elect(0U, 1U);
        Session s(group.catalogs[0]);
        Expect(group.Write(0U, 1U, s, Enable("write_tags")), "+OK\r\n");
        if (state == Log::kBeforeTheMarker) Expect(group.Write(0U, 1U, s, Enable("secondary_indexes")), "+OK\r\n");
        group.CatchUp(0U, 1U);
        if (state != Log::kBeforeTheMarker) group.Writes(1U).MakeAppliedDurable();
        group.Kill(1U);
        const auto root = group.Path(1U);
        (void)Verified(root);
        PutBack(root / "tables" / "t", kFeatureWriteTags);
        std::ostringstream report;
        assert(VerifyDataDirectory(root, report).errors != 0U);
        ExpectPart(report.str(), "feature_owner_missing");
        assert(report.str().find("replication_copy_pending") == std::string::npos);
        if (state != Log::kDropped) continue;
        // Without any sign of the entry this looks like an installation that
        // stopped after the bits of the directory.
        for (const char* const table : {"mortal", "other", "words"}) PutBack(root / "tables" / table, kFeatureWriteTags);
        ExpectPart(Verified(root), "replication_copy_pending");
    }
}

// Stops a copy or a backup after its cut, until the test lets it go.
class HeldCopy final : public BackupTestHook {
  public:
    explicit HeldCopy(TableCatalog& catalog) : catalog_(catalog) { catalog_.SetBackupHookForTests(this); }
    ~HeldCopy() override { catalog_.SetBackupHookForTests(nullptr); }
    void Run(Point point, std::string_view table, std::uint64_t) override {
        if (point != Point::kAfterCut || table != "t") return;
        std::unique_lock lock(mutex_);
        reached_ = true;
        changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, 60s, [&] { return reached_; }));
    }
    void Release() {
        std::lock_guard lock(mutex_);
        released_ = true;
        changed_.notify_all();
    }

  private:
    TableCatalog& catalog_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool reached_ = false;
    bool released_ = false;
};

// A copy and a backup have the features of their cut, also if the group enables
// more while they link their files. The member with the copy keeps its vote, gets
// the later feature from the log and can lead. The restored backup is a
// standalone directory, which enables features by itself again. While the copy has
// table t, a feature of the directory alone does not wait for it. The one that
// waits closes no other table.
void ACopyHasTheFeaturesOfItsCut() {
    // No restore takes a table without its lineage.
    Cluster group(3U, 0U, {}, {}, kLacking & ~kFeatureTableLineage);
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    auto s = std::make_unique<Session>(group.catalogs[0]);
    Expect(group.Write(0U, 1U, *s, Enable("write_tags")), "+OK\r\n");
    (void)Revision(group.Write(0U, 1U, *s, "SET BLOCK 0 0 IN t n = 2 TAG $1", {"tag"}));
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    const auto wanted = group[2].WantedDirectory().value();
    std::uint64_t value = 0U;
    const auto held_copy = [&](const std::function<void()>& copy, const std::string& directory, const std::string& feature) {
        HeldCopy held(*group.catalogs[0]);
        auto copying = std::async(std::launch::async, copy);
        held.Wait();
        Expect(group.Write(0U, 1U, *s, Enable(directory)), "+OK\r\n");
        auto reply = test::RunUntilWaiting(test::WaitPoint::kTablePins, [&] { return s->Run(Enable(feature)); });
        Session other(group.catalogs[0]);
        (void)Revision(group.Write(0U, 1U, other, "SET BLOCK 0 0 IN mortal n = " + std::to_string(++value)));
        Expect(other.Run("GET BLOCK 0 0 FROM mortal"), "*2\r\n:" + std::to_string(value) + "\r\n_\r\n");
        assert(reply.wait_for(0s) == std::future_status::timeout && copying.wait_for(0s) == std::future_status::timeout);
        held.Release();
        // The statement has the feature gate until its entry is committed, and the
        // copy looks at the owner of the directory once more behind that gate. So
        // both need the messages of the group from here on.
        group.Pump(0U, 1U, [&] {
            copying.wait();
            reply.wait();
            return true;
        });
        copying.get();
        Expect(reply.get(), "+OK\r\n");
    };

    const auto base = std::filesystem::canonical(group.temp.path());
    held_copy([&] { (void)group.catalogs[0]->BackupTo(base / "backup", {}); }, "migrations", "messages");
    assert(Enabled(group.Path(0U), "messages") && !Enabled(base / "backup", "migrations"));
    RestoreBackup(base / "backup", base / "restored");
    assert(Enabled(base / "restored", "write_tags") && !Enabled(base / "restored", "messages"));
    {
        CatalogConfig config;
        config.data_dir = base / "restored";
        Session restored(std::make_shared<TableCatalog>(config));
        (void)Revision(restored.Run("SET BLOCK 0 0 IN t n = 3 TAG $1", {"tag"}));
        Expect(restored.Run(Enable("messages")), "+OK\r\n");
        (void)Revision(restored.Run("SET BLOCK 0 0 IN t n = 4 PUBLISH 'c' $1", {"message"}));
    }
    assert(Enabled(base / "restored", "messages"));

    held_copy([&] { group.Writes(0U).MakeCopy(); }, "secondary_indexes", "feed_slots");
    PeerSession peer(group, 0U);
    const ReplicationQuery query = [&](std::string_view statement) { return peer.Query(statement); };
    auto observed = wanted.position.index;
    auto snapshot = ReceiveReplicationSnapshot(*group.Group(2U).membership, query, wanted.term, observed);
    assert((snapshot.commits->features & kFeatureMessages) != 0U && (snapshot.commits->features & kFeatureFeedSlots) == 0U);
    assert((snapshot.commits->features & kFeatureSecondaryIndexes) == 0U && !TakesDefaultTag(group, 2U));
    const auto vote = group[2].Status().state;
    group.catalogs[2]->InstallElectionDirectory(wanted, snapshot,
        [&](const ReplicationTree& tree, const TableNamespace& names) { StageTreeFromPeer(group.Path(2U), query, tree, names); });
    for (const char* const name : {"write_tags", "messages"}) ExpectServed(group, 2U, *FindFeature(name));
    assert(!Enabled(group.Path(2U), "feed_slots") && TakesDefaultTag(group, 2U));
    assert(ReadDataDirManifest(group.Path(2U)).value().replication_term_vote == vote);
    group.CatchUp(0U, 2U);
    for (const char* const name : {"feed_slots", "secondary_indexes"}) ExpectServed(group, 2U, *FindFeature(name));

    s.reset();
    group.Elect(2U, 1U);
    {
        Session next(group.catalogs[2]);
        (void)Revision(group.Write(2U, 1U, next, "SET BLOCK 0 0 IN t n = 5 PUBLISH 'c' $1 TAG $2", {"message", "tag"}));
        Expect(group.Write(2U, 1U, next, Enable("slot_filters")), "+OK\r\n");
    }
    group.ExpectClean(2U);
}

// One statement and the points inside its change.
struct Change {
    const char* feature;
    std::vector<const char*> points;
};

std::vector<Change> Changes() {
    std::vector<Change> changes;
    changes.push_back({"write_tags", {kBeforeMarker, kAfterMarker, kBeforeTables, kBetweenTables, kBeforeRoot, kAfterRoot}});
    // In the directory alone.
    changes.push_back({"secondary_indexes", {kBeforeMarker, kAfterMarker, kBeforeRoot, kAfterRoot}});
    return changes;
}

CatalogConfig SingleConfig(const Path& root) {
    CatalogConfig config;
    config.data_dir = root;
    config.replication_elections = std::make_shared<ReplicationElectionOptions>();
    config.replication_sync_writes = std::make_shared<const ReplicationWriteOptions>();
    return config;
}

// A group of one voter decides alone, so its own threads finish a statement.
void Serve(const TableCatalog& catalog) {
    const auto& group = *catalog.replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
}

int LeaderChild(const Path& root, const char* feature, const char* point) {
    const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(*catalog);
    Session s(catalog);
    (void)Revision(s.Run("SET BLOCK 0 0 IN other n = 6"));
    txn_test::ScopedEnv failpoint(point, "1");
    (void)s.Run(Enable(feature));
    return 3;
}

// The same on B, which follows. The parent finds its directory in `out`.
int FollowerChild(const Path& out, const char* feature, const char* point) {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 6"));
    Expect(group.Write(0U, 1U, s, Enable(feature)), "+OK\r\n");
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    std::ofstream(out) << group.Path(1U).string();
    txn_test::ScopedEnv failpoint(point, "1");
    group.Drain(1U);
    return 3;
}

// Stops again while the start finishes the change.
int OpenChild(const Path& root, const char* point) {
    txn_test::ScopedEnv failpoint(point, "1");
    (void)std::make_shared<TableCatalog>(SingleConfig(root));
    return 3;
}

// Installs a copy of the leader's directory over the closed one at `root`.
int InstallChild(const Path& root, const Path& copy, const char* point) {
    const ProcessLock writer(root);
    const ProcessLock serving(root, ProcessLock::Mode::kServingManaged);
    auto manifest = ReadDataDirManifest(root).value();
    auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
    log.Confirm();
    DirectoryLogPosition cut;
    std::ifstream(copy / "position") >> cut.term >> cut.index;
    auto snapshot = DecodeReplicationSnapshot(LoadFile(copy / "snapshot"), manifest.replication_membership.value(), cut);
    txn_test::ScopedEnv failpoint(point, "1");
    StageElectionDirectory(root, manifest, snapshot, [&](const ReplicationTree& tree, const TableNamespace&) {
        const auto staged = StageLocalReplicationTree(root, copy / "tables");
        assert(staged == tree);
    });
    (void)InstallElectionDirectory(root, manifest, log, snapshot);
    return 3;
}

void ExpectCrash(const std::string& executable, const std::vector<std::string>& arguments) {
    test::ChildProcess child(executable, arguments);
    if (const auto code = child.Wait(); code != 86)
        Expect(arguments.back() + " exited " + std::to_string(code) + '\n' + child.Output(), "86");
}

void LeaderCrashBoundaries(const std::string& executable) {
    Cluster group(1U, 0U, {}, {}, kLacking);
    group.catalogs[0].reset();
    const auto root = group.temp.path() / "crashed";
    for (const auto& change : Changes()) {
        for (const char* const point : change.points) {
            std::filesystem::remove_all(root);
            CopyDirectory(group.Path(0U), root);
            ExpectCrash(executable, {"--leader-child", root.string(), change.feature, point});
            (void)Verified(root);
            {
                const auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
                if (point != kBeforeMarker) assert(Enabled(root, change.feature));
                // The only voter has the entry, so its next term keeps it.
                Serve(*catalog);
                assert(Enabled(root, change.feature));
                Session s(catalog);
                Expect(s.Run("GET BLOCK 0 0 FROM other"), Row(6U));
                Expect(s.Run(Enable("write_tags")), "+OK\r\n");
                (void)Revision(s.Run("SET BLOCK 0 0 IN other n = 7 TAG $1", {"tag"}));
            }
            (void)Verified(root);
        }
    }
}

void FollowerCrashBoundaries(const std::string& executable) {
    const test::ScopedTempDir temp{"chunkdb-features"};
    const auto out = temp.path() / "directory";
    for (const auto& change : Changes()) {
        for (const char* const point : change.points) {
            ExpectCrash(executable, {"--follower-child", out.string(), change.feature, point});
            std::string directory;
            std::getline(std::ifstream(out), directory);
            const Path root(directory);
            (void)Verified(root);
            // The start stops at each later point too, and the next one goes on.
            if (point != kBeforeMarker) {
                const auto at = std::ranges::find(change.points, point);
                for (auto later = std::next(at); later != change.points.end(); ++later) {
                    ExpectCrash(executable, {"--open-child", directory, *later});
                    (void)Verified(root);
                }
            }
            for (unsigned int i = 0U; i < 2U; ++i) {
                Session s(std::make_shared<TableCatalog>(SingleConfig(root)));
                assert(Enabled(root, change.feature) == (point != kBeforeMarker));
                Expect(s.Run("GET BLOCK 0 0 FROM other"), Row(6U));
                s.Close();
                (void)Verified(root);
            }
            std::filesystem::remove_all(root.parent_path());
        }
    }
}

// C gets the bits of the copy before the guard names them, and the tables after
// it. A stop in between leaves a member that goes on with the log.
void InstallCrashBoundaries(const std::string& executable) {
    Cluster group(3U, 0U, {}, {}, kLacking);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    {
        Session s(group.catalogs[0]);
        Expect(group.Write(0U, 1U, s, Enable("write_tags")), "+OK\r\n");
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 40 TAG $1", {"tag"}));
    }
    (void)group.Writes(0U).RequestCopy(group[0].Status().state.term, 1U);
    group.Writes(0U).MakeCopy();
    const auto copied = group.Writes(0U).CurrentCopy();
    const auto cut = copied->position;
    const auto copy = group.temp.path() / "copy";
    CopyDirectory(copied->directory, copy);
    std::ofstream(copy / "position") << cut.term << ' ' << cut.index;
    std::ofstream(copy / "snapshot", std::ios::binary).write(
        reinterpret_cast<const char*>(copied->snapshot.data()), static_cast<std::streamsize>(copied->snapshot.size()));
    const auto old = group.temp.path() / "old";
    group.catalogs[2].reset();
    CopyDirectory(group.Path(2U), old);
    for (const std::string point : {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_AFTER_FEATURES_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE",
             "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE"}) {
        const auto root = group.Path(2U);
        group.catalogs[2].reset();
        std::filesystem::remove_all(root);
        CopyDirectory(old, root);
        ExpectCrash(executable, {"--install-child", root.string(), copy.string(), point});
        assert((DirectoryBits(root) & kFeatureWriteTags) != 0U);
        const bool before = point.ends_with("AFTER_FEATURES_ONCE") || point.ends_with("BEFORE_GUARD_ONCE");
        const auto report = Verified(root);
        if (before) ExpectPart(report, "replication_copy_pending");
        group.Open(2U);
        assert((group[2].Status().committed == cut) == !before);
        group.CatchUp(0U, 2U);
        ExpectServed(group, 2U, *FindFeature("write_tags"));
        Session member(group.catalogs[2]);
        Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(40U));
        member.Close();
        group.ExpectClean(2U);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 5 && std::string_view(argv[1]) == "--leader-child") return LeaderChild(argv[2], argv[3], argv[4]);
    if (argc == 5 && std::string_view(argv[1]) == "--follower-child") return FollowerChild(argv[2], argv[3], argv[4]);
    if (argc == 4 && std::string_view(argv[1]) == "--open-child") return OpenChild(argv[2], argv[3]);
    if (argc == 5 && std::string_view(argv[1]) == "--install-child") return InstallChild(argv[2], argv[3], argv[4]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        LeaderCrashBoundaries(argv[0]);
        FollowerCrashBoundaries(argv[0]);
        InstallCrashBoundaries(argv[0]);
        return 0;
    }
    EveryFeatureReachesEveryMember();
    TheOtherFeaturesAreNoChange();
    EveryMemberHasToKnowTheFeature();
    AJoiningServerCounts();
    AnOldProgramRefusesTheEntry();
    EntriesFollowTheFeatureTheyNeed();
    ANewLeaderDecidesTheFeature();
    TablesCloseTogether();
    ARightIsCheckedAgain();
    NoVoteAndNoBitIsLost();
    AStartRefusesForeignMetadata();
    VerifyFindsATableThatWasPutBack();
    ACopyHasTheFeaturesOfItsCut();
    return 0;
}
