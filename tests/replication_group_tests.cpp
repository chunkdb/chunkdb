#include <array>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunkdb/engine.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_activation_records.hpp"
#include "checkpoint.hpp"
#include "replication_group.hpp"
#include "scram.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using Parameters = std::vector<std::optional<std::string>>;

constexpr std::string_view kGroup = "a0123456789abcdef0123456789abcde";
constexpr std::string_view kRoster = "voter a chunks://a.example:4242/ peer_a\n"
    "voter b chunks://b.example:4242/ peer_b\n"
    "voter c chunks://c.example:4242/ peer_c\n";

template <class Action>
void Reject(Action action, std::string_view detail) {
    try {
        action();
        assert(false);
    } catch (const std::exception& error) {
        assert(std::string_view(error.what()).find(detail) != std::string_view::npos);
    }
}

std::string Run(CommandEngine& engine, SessionState& session, const std::string& line, const Parameters& parameters = {}) {
    return engine.Execute(session, line + "\r\n", parameters);
}

std::string Login(CommandEngine& engine, SessionState& session, const std::string& user, bool bound) {
    session.channel_bindings.tls = bound;
    if (bound) session.channel_bindings.tls_exporter.assign(32U, 0x42U);
    const auto login = scram::StartClientLogin(user, scram::NewNonce(), bound ? "tls-exporter" : "");
    const auto first = Run(engine, session, "HELLO 3 USER " + user + " $1", {login.first});
    assert(first.starts_with("+SCRAM "));
    const auto final = scram::FinishClientLogin(login, user, first.substr(7U, first.size() - 9U),
        session.channel_bindings.tls_exporter);
    const auto reply = Run(engine, session, "AUTH $1", {final.message});
    assert(session.greeted && session.user == user && reply.find(final.server_signature) != std::string::npos);
    return reply;
}

scram::Verifier Verifier(const std::string& user) {
    return scram::MakeVerifier(user, crypto::RandomBytes(16U), scram::kMinIterations);
}

struct Fixture {
    test::ScopedTempDir temp{"chunkdb-replication-membership"};
    std::filesystem::path root = temp.path() / "seed";
    std::filesystem::path bootstrap = temp.path() / "roster";
    std::string genesis;

    explicit Fixture(bool populated = true, bool grouped = true) {
        CatalogConfig config;
        config.data_dir = root;
        if (!grouped) {
            { TableCatalog initial(config); }
            auto manifest = *ReadDataDirManifest(root);
            manifest.features.incompat &= ~kFeatureCommitGroups;
            manifest.commit_owner.reset();
            AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(manifest), true, true);
            assert(std::filesystem::remove(root / "chunkdb.groups.owner"));
        }
        {
            auto catalog = std::make_shared<TableCatalog>(config);
            auto users = std::make_shared<UserRegistry>(root, std::make_pair(std::string("admin"), Verifier("admin")),
                std::array<std::uint8_t, 32>{});
            for (const auto& user : {"peer_a", "peer_b", "peer_c", "observer"})
                users->Create(user, Verifier(user), false);
            users->Grant("observer", "*", std::nullopt, static_cast<std::uint8_t>(ServerRight::kMonitor));
            CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
            SessionState session;
            const auto hello = Run(engine, session, "HELLO 3");
            assert(hello.find("quorum_failover") == std::string::npos);
            assert(Run(engine, session, "SHOW REPLICATION GROUP") == "%1\r\n$5\r\nstate\r\n$10\r\nstandalone\r\n");
            assert(Run(engine, session, "ENABLE FEATURE 'quorum_failover'").find("startup_required") != std::string::npos);
            if (populated) {
                assert(Run(engine, session, "CREATE TABLE blocks (n u8) CHUNK 2 x 2") == "+OK\r\n");
                assert(Run(engine, session, "SET BLOCK 0 0 IN blocks n = 42").front() == ':');
                assert(Run(engine, session, "GET BLOCK 0 0 FROM blocks").find(":42\r\n") != std::string::npos);
                assert(Run(engine, session, "FLUSH WAL") == "+OK\r\n");
            }
        }
        genesis = PrintReplicationGenesis(root);
        SaveBootstrap(kGroup, genesis, kRoster);
    }

    void SaveBootstrap(std::string_view group, std::string_view cut, std::string_view roster) const {
        std::ofstream out(bootstrap, std::ios::binary | std::ios::trunc);
        out << "group " << group << "\ngenesis " << cut << '\n' << roster;
        out.close();
        assert(out);
    }

    CatalogConfig Config(const std::filesystem::path& path, std::string member = {}) const {
        CatalogConfig config;
        config.data_dir = path;
        if (!member.empty()) {
            config.replication_bootstrap = bootstrap;
            config.replication_member = std::move(member);
        }
        return config;
    }
};

std::string PeerHello(std::string_view member, std::string_view genesis, std::string_view roster,
    std::string_view group = kGroup) {
    return "REPLICATION HELLO '" + std::string(group) + "' '" + std::string(member) + "' '" +
        std::string(genesis) + "' '" + std::string(roster) + "'";
}

void AssertFenced(CommandEngine& engine, SessionState& session) {
    for (const auto* statement : {"SET BLOCK 0 0 IN blocks n = 43", "DROP TABLE blocks",
            "CREATE TABLE other (n u8) CHUNK 2 x 2", "PROMOTE TABLE blocks", "BEGIN", "FLUSH WAL",
            "DROP USER peer_c", "CREATE SLOT 'test' ON blocks", "ENABLE FEATURE 'wal_archive'"}) {
        assert(Run(engine, session, statement).find("replication_fenced") != std::string::npos);
    }
    assert(Run(engine, session, "APPLY CATALOG $1", {std::string("invalid payload")}).find("replication_fenced") !=
        std::string::npos);
}

void CopySeedToAnotherHost() {
    Fixture fixture;
    const auto lock = fixture.root / ".chunkdb.lock";
    const auto writer = lock / "writer.meta";
    std::ifstream input(writer);
    const std::string original{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    input.close();
    assert(original.find("host=") != std::string::npos);
    const std::string foreign = "host=remote-" + original.substr(original.find("host=") + 5U);
    std::ofstream(writer, std::ios::binary | std::ios::trunc) << foreign;
    const auto copied = fixture.temp.path() / "copied";
    std::filesystem::copy(fixture.root, copied, std::filesystem::copy_options::recursive);
    Reject([&] { TableCatalog refused(fixture.Config(copied, "b")); }, "writer metadata must be cleared");
    assert((ReadDataDirManifest(copied)->features.incompat & kFeatureQuorumFailover) == 0U);

    const auto clean = fixture.temp.path() / "clean-copy";
    std::filesystem::create_directory(clean);
    for (const auto& entry : std::filesystem::directory_iterator(fixture.root)) {
        if (entry.path() != lock)
            std::filesystem::copy(entry.path(), clean / entry.path().filename(), std::filesystem::copy_options::recursive);
    }
    assert(!std::filesystem::exists(clean / ".chunkdb.lock"));
    assert(PrintReplicationGenesis(clean) == fixture.genesis);
    TableCatalog member(fixture.Config(clean, "b"));
    assert(member.replication_group()->membership->local_member == "b");
    std::ifstream unchanged(writer);
    assert(std::string(std::istreambuf_iterator<char>(unchanged), std::istreambuf_iterator<char>()) == foreign);
}

void PeerDecision(CommandEngine& engine, const std::string& peer) {
    static StatementControl::Clock::time_point now;
    const auto clock = []() noexcept { return now; };
    SessionState refused;
    (void)Login(engine, refused, "peer_b", true);
    for (const auto reason : {StatementStopReason::kCancelled, StatementStopReason::kTimeout}) {
        now = {};
        StatementControl stopped(now, 1U, clock);
        assert(stopped.Start());
        bool entered = false;
        ScopedStatementControl control(&stopped);
        ScopedDecisionHook stop([&] {
            if (reason == StatementStopReason::kTimeout) now += std::chrono::milliseconds(1);
            assert(stopped.RequestStop(reason));
        }, entered);
        const auto reply = Run(engine, refused, peer);
        assert(reply == StatementStoppedReply(reason) && reply.find("applied=false") != std::string::npos);
        assert(!entered && !refused.replication_peer);
        assert(stopped.Complete() == reason);
    }
    SessionState accepted;
    (void)Login(engine, accepted, "peer_b", true);
    now = {};
    StatementControl submitted(now, 1U, clock);
    assert(submitted.Start());
    {
        bool entered = false;
        ScopedStatementControl control(&submitted);
        ScopedDecisionHook decision({}, entered);
        assert(Run(engine, accepted, peer).starts_with("%7\r\n"));
        assert(entered && submitted.decision_entered() && accepted.replication_peer);
        now += std::chrono::milliseconds(1);
        assert(!submitted.RequestStop(StatementStopReason::kCancelled));
        assert(!submitted.RequestStop(StatementStopReason::kTimeout));
        assert(!submitted.Complete());
    }
    assert(Run(engine, refused, peer).find("duplicate_peer") != std::string::npos);
}

void BootstrapAndPeerAdmission() {
    Fixture fixture;
    const auto other = fixture.temp.path() / "other";
    std::filesystem::copy(fixture.root, other, std::filesystem::copy_options::recursive);
    assert(PrintReplicationGenesis(other) == fixture.genesis);
    {
        const auto second = std::make_shared<TableCatalog>(fixture.Config(other, "b"));
        const auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.root, "a"));
        const auto* group = catalog->replication_group();
        assert(group && group->membership && group->membership->local_member == "a");
        assert(second->replication_group()->membership->local_member == "b");
        assert(group->roster_digest == second->replication_group()->roster_digest);
        assert(group->membership->genesis == second->replication_group()->membership->genesis);
        auto users = std::make_shared<UserRegistry>(fixture.root, std::nullopt, std::array<std::uint8_t, 32>{}, true);
        CommandEngine engine(EngineConfig{.require_auth = true, .users = users}, catalog);
        SessionState admin;
        const auto hello = Login(engine, admin, "admin", false);
        assert(hello.find("quorum_failover") != std::string::npos);
        assert(hello.find("bootstrapped") != std::string::npos);
        const auto show = Run(engine, admin, "SHOW REPLICATION GROUP");
        assert(show.starts_with("%8\r\n") && show.find(fixture.genesis) != std::string::npos &&
            show.find(group->roster_digest) != std::string::npos && show.find("chunks://b.example:4242/") != std::string::npos);
        assert(show.find("$13\r\nwrites_fenced\r\n#t\r\n") != std::string::npos);
        assert(show.find("$16\r\nelections_fenced\r\n#t\r\n") != std::string::npos);
        AssertFenced(engine, admin);
        assert(Run(engine, admin, "GET BLOCK 0 0 FROM blocks").find(":42\r\n") != std::string::npos);
        Reject([&] { (void)catalog->Create("new", {1U, 1U, 2U, 2U, 8U}, {}); }, "read-only");

        SessionState unbound;
        (void)Login(engine, unbound, "peer_b", false);
        const auto peer = PeerHello("b", fixture.genesis, group->roster_digest);
        assert(Run(engine, unbound, peer).find("peer_mismatch") != std::string::npos);
        SessionState foreign;
        (void)Login(engine, foreign, "observer", true);
        assert(Run(engine, foreign, "SHOW REPLICATION GROUP") == show);
        assert(Run(engine, foreign, peer).find("peer_mismatch") != std::string::npos);
        SessionState duplicate;
        (void)Login(engine, duplicate, "peer_b", true);
        assert(Run(engine, duplicate, "SHOW REPLICATION GROUP").find("PERMISSION_DENIED") != std::string::npos);
        {
            SessionState live;
            (void)Login(engine, live, "peer_b", true);
            for (const auto& refused : {
                PeerHello("b", fixture.genesis, group->roster_digest, std::string(32U, 'f')),
                PeerHello("b", std::string(64U, 'f'), group->roster_digest),
                PeerHello("b", fixture.genesis, std::string(64U, 'f')),
                PeerHello("c", fixture.genesis, group->roster_digest),
                PeerHello("missing", fixture.genesis, group->roster_digest),
                PeerHello("a", fixture.genesis, group->roster_digest)}) {
                assert(Run(engine, live, refused).find("peer_mismatch") != std::string::npos);
            }
            const auto reply = Run(engine, live, peer);
            assert(reply.starts_with("%7\r\n") && reply.find("$9\r\nmember_id\r\n$1\r\na\r\n") != std::string::npos);
            assert(Run(engine, live, "PING") == "+PONG\r\n");
            assert(Run(engine, live, "SHOW REPLICATION GROUP").find("peer_connection") != std::string::npos);
            assert(Run(engine, duplicate, peer).find("duplicate_peer") != std::string::npos);
        }
        assert(Run(engine, duplicate, peer).starts_with("%7\r\n"));
        duplicate.replication_peer.reset();
        PeerDecision(engine, peer);
    }
    const auto disk = *ReadDataDirManifest(fixture.root);
    assert(disk.replication_membership && disk.replication_membership->local_member == "a");
    assert(!ReadReplicationDecision(fixture.root, disk));
    const auto check_restart = [&](CatalogConfig config) {
        TableCatalog restarted(std::move(config));
        assert(restarted.replication_group()->membership == disk.replication_membership);
        assert(restarted.access_mode() == AccessMode::kReadOnly);
    };
    check_restart(fixture.Config(fixture.root));
    check_restart(fixture.Config(fixture.root, "a"));
    Reject([&] { TableCatalog mismatch(fixture.Config(fixture.root, "b")); }, "differs from the recorded bootstrap");
    fixture.SaveBootstrap(kGroup, fixture.genesis, kRoster.substr(0U, kRoster.find("voter c")));
    Reject([&] { TableCatalog mismatch(fixture.Config(fixture.root, "a")); }, "differs from the recorded bootstrap");
    auto unlocked = fixture.Config(fixture.root);
    unlocked.allow_multiple_processes = true;
    Reject([&] { TableCatalog refused(unlocked); }, "exclusive writer lock");
    auto read_only = fixture.Config(fixture.root);
    read_only.access_mode = AccessMode::kReadOnly;
    Reject([&] { TableCatalog refused(read_only); }, "exclusive writer lock");
    check_restart(fixture.Config(fixture.root));
    std::ofstream(fixture.root / "different-file") << "a changed genesis";
    Reject([&] { TableCatalog damaged(fixture.Config(fixture.root)); }, "differs from the sealed genesis");
}

void BootstrapRefusals() {
    Fixture fixture(false);
    for (const auto& extra : {"voter b chunks://new.example:4242 peer_extra\n",
            "voter d chunks://new.example:4242 peer_b\n", "voter d chunks://B.example.:4242 peer_extra\n"}) {
        fixture.SaveBootstrap(kGroup, fixture.genesis, std::string(kRoster) + extra);
        Reject([&] { TableCatalog duplicate(fixture.Config(fixture.root, "a")); }, "duplicate");
    }
    fixture.SaveBootstrap(kGroup, fixture.genesis, kRoster);
    Reject([&] { TableCatalog missing(fixture.Config(fixture.root, "missing")); }, "missing from the voter roster");
    fixture.SaveBootstrap(kGroup, std::string(64U, 'f'), kRoster);
    Reject([&] { TableCatalog wrong_cut(fixture.Config(fixture.root, "a")); }, "differs from the requested genesis");
    assert((ReadDataDirManifest(fixture.root)->features.incompat & kFeatureQuorumFailover) == 0U);
    assert(!ReadFeatureActivationJournal(fixture.root));
    fixture.SaveBootstrap(kGroup, fixture.genesis,
        "voter a chunks://[::1]:4242/ peer_a\nvoter b chunks://[0:0:0:0:0:0:0:1]:4242/ peer_b\n");
    Reject([&] { TableCatalog duplicate(fixture.Config(fixture.root, "a")); }, "duplicate peer endpoint");
}

int Child(const std::string& command) {
#ifdef _WIN32
    return std::system(("\"" + command + "\"").c_str());
#else
    const auto result = std::system(command.c_str());
    return result >= 0 && WIFEXITED(result) ? WEXITSTATUS(result) : -1;
#endif
}

std::string Quoted(const std::filesystem::path& path) {
    return '"' + path.string() + '"';
}

void LegacyDirectOpen(const std::filesystem::path& root, bool allowed) {
    if (const auto* probe = std::getenv("CHUNKDB_LEGACY_REPLICATION_TABLE_PROBE")) {
        const auto command = Quoted(probe) + ' ' + Quoted(root / "tables/blocks");
        assert(Child(command) == (allowed ? 0 : 1));
        if (!allowed) assert(Child(command + " --allow-multiple-processes") == 1);
    }
}

void BootstrapRefusesUngrouped() {
    Fixture fixture(true, false);
    LegacyDirectOpen(fixture.root, true);
    // The legacy writer can advance bookkeeping during a writable open.
    fixture.genesis = PrintReplicationGenesis(fixture.root);
    fixture.SaveBootstrap(kGroup, fixture.genesis, kRoster);
    Reject([&] { TableCatalog root(fixture.Config(fixture.root, "a")); }, "checked commit_groups catalog ownership");
    const auto disk = *ReadDataDirManifest(fixture.root);
    assert((disk.features.incompat & kFeatureQuorumFailover) == 0U);
    assert(!ReadFeatureActivationJournal(fixture.root) && !ReadReplicationDecision(fixture.root, disk));
}

void LegacyOpen(const Fixture& fixture, bool allowed) {
    // The older server's TLS-disabled build exits after catalog admission
    // without binding any socket. Probe a copy so writer startup is isolated.
    const auto* server = std::getenv("CHUNKDB_LEGACY_REPLICATION_SERVER");
    const auto manifest = *ReadDataDirManifest(fixture.root);
    const auto activation = ReadFeatureActivationJournal(fixture.root);
    auto supported = kKnownFeatures;
    supported.incompat &= ~kFeatureQuorumFailover;
    if (allowed) RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite, supported);
    else if (!activation || (manifest.features.incompat & kFeatureQuorumFailover) != 0U) {
        Reject([&] { RequireOpenableFeatures(manifest.features, AccessMode::kReadWrite, supported); }, "unknown");
    } else {
        assert((activation->feature & supported.incompat) == 0U);
    }
    if (!server) return;
    const auto legacy_root = fixture.temp.path() / "legacy";
    std::filesystem::copy(fixture.root, legacy_root, std::filesystem::copy_options::recursive);
    const auto log = fixture.temp.path() / "legacy.log";
    assert(Child(Quoted(server) + " --auth none --data-dir " + Quoted(legacy_root) +
        " --listen-uri chunks://127.0.0.1:0 --tls-cert unused --tls-key unused > " + Quoted(log) + " 2>&1") == 1);
    std::ifstream input(log);
    const std::string output{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    if (allowed) assert(output.find("TLS requested but build does not include OpenSSL") != std::string::npos);
    else assert(output.find("unknown or directory-only feature") != std::string::npos ||
        output.find("uses features this build does not support") != std::string::npos ||
        output.find("unknown option type 3") != std::string::npos);
    LegacyDirectOpen(legacy_root, false);
}

void VerifyPendingDecision(const Fixture& fixture, const DataDirManifest& manifest) {
    const auto path = fixture.root / kReplicationGenesisFileName;
    const auto decision = ReadOptionalRegularFile(path, 65536U, "test replication decision").value();
    const auto verify = [&](std::string_view finding, std::string_view detail, bool error) {
        std::ostringstream output;
        const auto counters = VerifyDataDirectory(fixture.root, output);
        assert((counters.errors != 0U) == error);
        assert(output.str().find(finding) != std::string::npos && output.str().find(detail) != std::string::npos);
    };
    verify("replication_recovery_pending", "finish bootstrap", false);
    auto corrupt = decision;
    corrupt.back() ^= 1U;
    AtomicWrite(path, corrupt, true, true);
    verify("replication_pending_invalid", "checksum", true);

    auto foreign = decision;
    foreign.resize(foreign.size() - 4U);
    foreign[8U] ^= 1U;
    WriteLe32(foreign, Crc32(foreign));
    AtomicWrite(path, foreign, true, true);
    verify("replication_pending_invalid", "another directory", true);
    AtomicWrite(path, decision, true, true);

    auto unowned = manifest;
    unowned.replication_membership.reset();
    unowned.features.incompat &= ~kFeatureQuorumFailover;
    AtomicWrite(DataDirManifestPath(fixture.root), SerializeDataDirManifest(unowned), true, true);
    verify("replication_pending_invalid", "requires quorum_failover", true);

    auto membership = manifest.replication_membership.value();
    membership.local_member = "b";
    const DataDirManifest mismatch{
        .features = manifest.features,
        .data_dir_id = manifest.data_dir_id,
        .options = manifest.options,
        .commit_owner = manifest.commit_owner,
        .replication_membership = std::move(membership),
    };
    AtomicWrite(DataDirManifestPath(fixture.root), SerializeDataDirManifest(mismatch), true, true);
    verify("replication_pending_invalid", "differs from published membership", true);
    AtomicWrite(DataDirManifestPath(fixture.root), SerializeDataDirManifest(manifest), true, true);
}

void CrashBoundaries(const std::filesystem::path& executable) {
    struct Boundary { const char* point; bool activation; bool genesis; bool membership; };
    const Boundary points[]{
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_DECISION_ONCE", false, false, false},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_DECISION_ONCE", true, false, false},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_BEFORE_PUBLISH_ONCE", true, false, false},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_AFTER_PUBLISH_ONCE", true, false, false},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_PENDING_REMOVE_ONCE", true, false, false},
        {"CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_PENDING_REMOVE_ONCE", true, false, false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_GENESIS_ONCE", true, false, false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_GENESIS_AFTER_RENAME_ONCE", true, true, false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_GENESIS_ONCE", true, true, false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_MEMBERSHIP_ONCE", true, true, false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_MEMBERSHIP_AFTER_RENAME_ONCE", true, true, true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_MEMBERSHIP_ONCE", true, true, true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_DECISION_REMOVE_ONCE", true, true, true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_DECISION_AFTER_UNLINK_ONCE", true, false, true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_DECISION_REMOVE_ONCE", true, false, true},
    };
    for (const auto& point : points) {
        Fixture fixture;
        assert(Child(Quoted(executable) + " --child " + Quoted(fixture.root) + ' ' + Quoted(fixture.bootstrap) +
            " " + point.point) == 86);
        const auto disk = *ReadDataDirManifest(fixture.root);
        const auto journal = ReadFeatureActivationJournal(fixture.root);
        assert((journal.has_value() || (disk.features.incompat & kFeatureQuorumFailover) != 0U) == point.activation);
        assert(ReadReplicationDecision(fixture.root, disk).has_value() == point.genesis);
        assert(disk.replication_membership.has_value() == point.membership);
        LegacyOpen(fixture, !point.activation);
        if (point.genesis && !point.membership) {
            Reject([&] { TableCatalog stale(fixture.Config(fixture.root, "b")); }, "differs from the recorded bootstrap");
            assert(ReadReplicationDecision(fixture.root, disk)->local_member == "a");
        }
        if (std::string_view(point.point) == "CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_MEMBERSHIP_ONCE")
            VerifyPendingDecision(fixture, disk);
        const bool bootstrapped = point.genesis || point.membership;
        {
            const auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.root));
            assert(!ReadFeatureActivationJournal(fixture.root));
            if (!point.activation) {
                assert(!catalog->replication_group() && catalog->access_mode() == AccessMode::kReadWrite);
                continue;
            }
            assert(catalog->replication_group() &&
                catalog->replication_group()->membership.has_value() == bootstrapped);
            if (bootstrapped) assert(catalog->replication_group()->membership->local_member == "a");
            CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
            SessionState monitor;
            (void)Run(engine, monitor, "HELLO 3");
            const auto status = Run(engine, monitor, "SHOW REPLICATION GROUP");
            assert(status.find(bootstrapped ? "bootstrapped" : "bootstrap_required") != std::string::npos);
            assert(status.find("$13\r\nwrites_fenced\r\n#t\r\n") != std::string::npos);
            assert(status.find("$16\r\nelections_fenced\r\n#t\r\n") != std::string::npos);
            AssertFenced(engine, monitor);
            assert(Run(engine, monitor, PeerHello("b", fixture.genesis, std::string(64U, '0')))
                .find(bootstrapped ? "peer_mismatch" : "replication_fenced") != std::string::npos);
        }
        const auto after = *ReadDataDirManifest(fixture.root);
        assert(!ReadReplicationDecision(fixture.root, after));
        TableCatalog explicit_restart(fixture.Config(fixture.root, "a"));
        assert(explicit_restart.replication_group()->membership->local_member == "a");
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 5 && std::string_view(argv[1]) == "--child") {
        txn_test::ScopedEnv failpoint(argv[4], "1");
        CatalogConfig config;
        config.data_dir = argv[2];
        config.replication_bootstrap = argv[3];
        config.replication_member = "a";
        TableCatalog catalog(std::move(config));
        return 3;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        BootstrapRefusesUngrouped();
        CrashBoundaries(argv[0]);
        return 0;
    }
    assert(argc == 1);
    BootstrapAndPeerAdmission();
    BootstrapRefusals();
    CopySeedToAnotherHost();
    BootstrapRefusesUngrouped();
}
