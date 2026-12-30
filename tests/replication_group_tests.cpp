#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

#include "child_process.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_activation_records.hpp"
#include "feed_slot_records.hpp"
#include "checkpoint.hpp"
#include "cql.hpp"
#include "process_lock.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"
#include "replication_genesis.hpp"
#include "replication_group.hpp"
#include "replication_peer_secret.hpp"
#include "replication_snapshot.hpp"
#include "replication_test_members.hpp"
#include "replication_tree.hpp"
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
using chunkdb::replication_test::Id;
using Parameters = std::vector<std::optional<std::string>>;

constexpr std::string_view kGroup = chunkdb::replication_test::kTestGroup;
constexpr std::string_view kRoster = "voter a chunks://a.example:4242/\n"
    "voter b chunks://b.example:4242/\n"
    "voter c chunks://c.example:4242/\n";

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

constexpr std::string_view kPeerSecret = "a-secret-of-this-group";

std::string Login(CommandEngine& engine, SessionState& session, const std::string& user, bool bound,
    std::string_view password) {
    session.channel_bindings.tls = bound;
    if (bound) session.channel_bindings.tls_exporter.assign(32U, 0x42U);
    const auto login = scram::StartClientLogin(user, scram::NewNonce(), bound ? "tls-exporter" : "");
    const auto first = Run(engine, session, "HELLO 3 USER " + user + " $1", {login.first});
    assert(first.starts_with("+SCRAM "));
    const auto final = scram::FinishClientLogin(login, password, first.substr(7U, first.size() - 9U),
        session.channel_bindings.tls_exporter);
    const auto reply = Run(engine, session, "AUTH $1", {final.message});
    assert(session.greeted && session.user == user && reply.find(final.server_signature) != std::string::npos);
    return reply;
}
std::string Login(CommandEngine& engine, SessionState& session, const std::string& user, bool bound) {
    return Login(engine, session, user, bound, user);
}
void LoginPeer(CommandEngine& engine, SessionState& session) {
    (void)Login(engine, session, std::string(cql::kPeerLogin), true, kPeerSecret);
    assert(session.peer_login && !session.user_ticket);
}

scram::Verifier Verifier(const std::string& user) {
    return scram::MakeVerifier(user, crypto::RandomBytes(16U), scram::kMinIterations);
}

struct Fixture {
    test::ScopedTempDir temp{"chunkdb-replication-membership"};
    std::filesystem::path root = temp.path() / "seed";
    std::filesystem::path bootstrap = temp.path() / "roster";
    std::string genesis;

    explicit Fixture(bool populated = true, bool grouped = true, bool shared = false) {
        CatalogConfig config;
        config.data_dir = root;
        if (shared) config.default_options.durability_mode = DurabilityMode::kFsyncWal;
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
            users->Create("observer", Verifier("observer"), false);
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
        if (shared) {
            auto read_only = config;
            read_only.access_mode = AccessMode::kReadOnly;
            TableCatalog reader(read_only);
            assert((ReadStoreManifest(root / "tables/blocks")->features.incompat & kFeatureSharedDurabilityLog) != 0U);
            Reject([&] { (void)PrintReplicationGenesis(root, true); }, "replication serving lease");
        }
        genesis = PrintReplicationGenesis(root, shared);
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

MemberRecord Founder(std::string_view name) {
    MemberRecord member;
    member.identity = Id(name);
    member.voter = true;
    member.admitted = 1U;
    member.name = name;
    member.endpoint = "chunks://" + member.name + ".example:4242/";
    return member;
}

struct PeerHello {
    std::string line;
    Parameters parameters;
};

PeerHello Hello(const MemberRecord& sender, std::string_view genesis, std::string_view group = kGroup) {
    const auto record = EncodeMemberRecord(sender);
    return {"REPLICATION HELLO '" + std::string(group) + "' '" + StoreIdHex(sender.identity) + "' '" +
        std::string(genesis) + "' $1", {std::string(record.begin(), record.end())}};
}
PeerHello Hello(std::string_view name, std::string_view genesis, std::string_view group = kGroup) {
    return Hello(Founder(name), genesis, group);
}

std::string Run(CommandEngine& engine, SessionState& session, const PeerHello& hello) {
    return Run(engine, session, hello.line, hello.parameters);
}

// The state of an interrupted bootstrap: decided, and not published yet.
DataDirManifest WriteDecision(const std::filesystem::path& root, const ReplicationMembership& membership) {
    auto manifest = *ReadDataDirManifest(root);
    manifest.replication_membership.reset();
    manifest.replication_term_vote.reset();
    std::vector<std::uint8_t> decision{'C', 'K', 'R', 'G', 2U, 0U, 1U, 0U};
    decision.insert(decision.end(), manifest.data_dir_id.begin(), manifest.data_dir_id.end());
    const auto bytes = EncodeReplicationMembership(membership);
    decision.insert(decision.end(), bytes.begin(), bytes.end());
    WriteLe32(decision, Crc32(decision));
    AtomicWrite(root / kReplicationGenesisFileName, decision, true, true);
    AtomicWrite(DataDirManifestPath(root), SerializeDataDirManifest(manifest), true, true);
    return manifest;
}

void AssertFenced(CommandEngine& engine, SessionState& session) {
    for (const auto* statement : {"SET BLOCK 0 0 IN blocks n = 43", "DROP TABLE blocks",
            "CREATE TABLE other (n u8) CHUNK 2 x 2", "PROMOTE TABLE blocks", "BEGIN", "FLUSH WAL",
            "DROP USER observer", "CREATE SLOT 'test' ON blocks", "ENABLE FEATURE 'wal_archive'"}) {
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

void PeerDecision(CommandEngine& engine, const PeerHello& peer) {
    static StatementControl::Clock::time_point now;
    const auto clock = []() noexcept { return now; };
    SessionState refused;
    LoginPeer(engine, refused);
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
    LoginPeer(engine, accepted);
    now = {};
    StatementControl submitted(now, 1U, clock);
    assert(submitted.Start());
    {
        bool entered = false;
        ScopedStatementControl control(&submitted);
        ScopedDecisionHook decision({}, entered);
        assert(Run(engine, accepted, peer).starts_with("%10\r\n"));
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
        auto independent = fixture.Config(fixture.root);
        independent.access_mode = AccessMode::kReadOnly;
        Reject([&] { TableCatalog refused(independent); }, "replication serving lease is held");
        assert(FoundingMembers(*group->membership) == FoundingMembers(*second->replication_group()->membership));
        assert(group->membership->genesis == second->replication_group()->membership->genesis);
        auto users = std::make_shared<UserRegistry>(fixture.root, std::nullopt, std::array<std::uint8_t, 32>{}, true);
        const auto secret = fixture.temp.path() / "secret";
        std::ofstream(secret) << kPeerSecret << '\n';
        std::filesystem::permissions(secret,
            std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
        CommandEngine engine(EngineConfig{.require_auth = true, .users = users,
            .peer_secret = std::make_shared<const PeerSecret>(secret.string())}, catalog);
        SessionState admin;
        const auto hello = Login(engine, admin, "admin", false);
        assert(hello.find("quorum_failover") != std::string::npos);
        assert(hello.find("bootstrapped") != std::string::npos);
        const auto show = Run(engine, admin, "SHOW REPLICATION GROUP");
        assert(show.starts_with("%12\r\n") && show.find(fixture.genesis) != std::string::npos &&
            show.find("$19\r\nconfiguration_index\r\n:1\r\n") != std::string::npos);
        assert(show.find("$6\r\nvoters\r\n*3\r\n%3\r\n$9\r\nmember_id\r\n$1\r\na\r\n") != std::string::npos);
        assert(show.find("$9\r\nmember_id\r\n$1\r\nb\r\n$8\r\nidentity\r\n$32\r\n" + StoreIdHex(Id("b")) +
            "\r\n$8\r\nendpoint\r\n$24\r\nchunks://b.example:4242/\r\n") != std::string::npos);
        assert(show.find("peer_user") == std::string::npos && show.find("roster_digest") == std::string::npos);
        assert(show.find("$13\r\nwrites_fenced\r\n#t\r\n") != std::string::npos);
        assert(show.find("$16\r\nelections_fenced\r\n#t\r\n") != std::string::npos);
        assert(show.find("$4\r\nterm\r\n:0\r\n") != std::string::npos);
        assert(show.find("$11\r\ncommit_term\r\n:0\r\n") != std::string::npos);
        assert(show.find("$12\r\ncommit_index\r\n:0\r\n") != std::string::npos);
        AssertFenced(engine, admin);
        assert(Run(engine, admin, "GET BLOCK 0 0 FROM blocks").find(":42\r\n") != std::string::npos);
        Reject([&] { (void)catalog->Create("new", {1U, 1U, 2U, 2U, 8U}, {}); }, "read-only");

        const auto peer = Hello("b", fixture.genesis);
        SessionState foreign;
        (void)Login(engine, foreign, "observer", true);
        assert(Run(engine, foreign, "SHOW REPLICATION GROUP") == show);
        assert(Run(engine, foreign, peer).find("peer_required") != std::string::npos);
        SessionState duplicate;
        LoginPeer(engine, duplicate);
        assert(Run(engine, duplicate, "SHOW REPLICATION GROUP").find("peer_connection") != std::string::npos);
        {
            SessionState live;
            LoginPeer(engine, live);
            // The group dials the endpoint that it knows.
            auto moved = Founder("b");
            moved.endpoint = "chunks://elsewhere.example:4242/";
            auto borrowed = Hello("b", fixture.genesis);
            borrowed.parameters = Hello("c", fixture.genesis).parameters;
            auto cut = Hello("b", fixture.genesis);
            cut.parameters.front()->pop_back();
            const std::vector<PeerHello> refusals{
                Hello("b", fixture.genesis, std::string(32U, 'f')), Hello("b", std::string(64U, 'f')),
                Hello(moved, fixture.genesis), borrowed, cut, Hello("missing", fixture.genesis),
                Hello("a", fixture.genesis)};
            for (const auto& refused : refusals)
                assert(Run(engine, live, refused).find("peer_mismatch") != std::string::npos);
            const auto reply = Run(engine, live, peer);
            assert(reply.starts_with("%10\r\n") && reply.find("$9\r\nmember_id\r\n$1\r\na\r\n") != std::string::npos);
            assert(reply.find("log_fetch") == std::string::npos);
            // The log has no statement of its own, and only an election has a
            // leader that serves its directory.
            for (const auto* removed : {"REPLICATION FETCH 0 0", "REPLICATION FETCH 0 0 OFFSET 0"})
                assert(Run(engine, live, removed).starts_with("-ERR SYNTAX"));
            for (const auto& fenced : {std::string("REPLICATION FETCH SNAPSHOT 0 0"),
                    "REPLICATION FETCH TREE '" + std::string(64U, '0') + "'"})
                assert(Run(engine, live, fenced).find("replication_fenced") != std::string::npos);
            assert(Run(engine, live, "PING") == "+PONG\r\n");
            assert(Run(engine, live, "SHOW REPLICATION GROUP").find("peer_connection") != std::string::npos);
            assert(Run(engine, duplicate, peer).find("duplicate_peer") != std::string::npos);
        }
        assert(Run(engine, duplicate, peer).starts_with("%10\r\n"));
        duplicate.replication_peer.reset();
        PeerDecision(engine, peer);
    }
    const auto disk = *ReadDataDirManifest(fixture.root);
    assert(disk.replication_membership && disk.replication_membership->local_member == "a");
    assert(disk.replication_membership->identity == Id("a") && disk.replication_term_vote == ReplicationTermVote{});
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
    const auto extra = fixture.root / "chunkdb.different-file";
    std::ofstream(extra) << "a changed genesis";
    Reject([&] { TableCatalog damaged(fixture.Config(fixture.root)); }, "artifact names differ from the sealed genesis");
    assert(std::filesystem::remove(extra));
    const auto table_path = fixture.root / "tables/blocks";
    const auto parked = fixture.temp.path() / "parked";
    std::filesystem::rename(table_path, parked);
    Reject([&] { TableCatalog damaged(fixture.Config(fixture.root)); }, "sealed artifacts are missing");
    std::filesystem::rename(parked, table_path);

    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto saved_log = *ReadOptionalRegularFile(log_path, 1024U, "directory log");
    assert(ReadDataDirManifest(other)->data_dir_id == disk.data_dir_id);
    const auto other_log = *ReadOptionalRegularFile(other / kReplicationDirectoryLogName, 1024U, "directory log");
    AtomicWrite(log_path, other_log, true, true);
    Reject([&] { TableCatalog damaged(fixture.Config(fixture.root)); }, "another directory or membership");
    auto corrupt = saved_log;
    corrupt.back() ^= 1U;
    AtomicWrite(log_path, corrupt, true, true);
    Reject([&] { TableCatalog damaged(fixture.Config(fixture.root)); }, "checksum mismatch");
    assert(std::filesystem::remove(log_path));
    Reject([&] { TableCatalog damaged(fixture.Config(fixture.root)); }, "required file is missing");
    std::ostringstream output;
    assert(VerifyDataDirectory(fixture.root, output).errors != 0U);
    assert(output.str().find("replication_log_invalid") != std::string::npos);
    AtomicWrite(log_path, saved_log, true, true);
    check_restart(fixture.Config(fixture.root));
}

void BootstrapConvertedSharedTable() {
    Fixture fixture(/*populated=*/true, /*grouped=*/true, /*shared=*/true);
    assert(PrintReplicationGenesis(fixture.root) == fixture.genesis);
    auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.root, "a"));
    assert(catalog->replication_group()->membership->local_member == "a");
    const auto table = catalog->Require("blocks");
    assert(table->Info().options.durability_mode == DurabilityMode::kFsyncWal);
    assert((table->Acquire()->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(Run(engine, session, "HELLO 3").starts_with('%'));
    assert(Run(engine, session, "GET BLOCK 0 0 FROM blocks").find(":42\r\n") != std::string::npos);
}

std::vector<std::uint8_t> ReadTestFile(const std::filesystem::path& path) {
    return ReadOptionalRegularFile(path, 1024U * 1024U, "test artifact").value();
}

auto ReplayFiles(const std::filesystem::path& root) {
    std::map<std::filesystem::path, std::optional<std::vector<std::uint8_t>>> files;
    for (auto it = std::filesystem::recursive_directory_iterator(root);
            it != std::filesystem::recursive_directory_iterator(); ++it) {
        // Writer-lock diagnostics can change even when startup refuses the cut.
        if (it->path().parent_path().filename() == ".chunkdb.lock" &&
                it->path().filename().string().starts_with("writer.meta")) {
            continue;
        }
        const auto path = it->path().lexically_relative(root);
        if (it->is_directory()) files.emplace(path, std::nullopt);
        else files.emplace(path, ReadTestFile(it->path()));
    }
    return files;
}

void RejectReplayWithoutChanges(const Fixture& fixture, std::string_view detail) {
    const auto before = ReplayFiles(fixture.root);
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, detail);
    assert(ReplayFiles(fixture.root) == before);
}

void RestartRejectsOlderWal() {
    Fixture fixture(false);
    std::filesystem::path wal;
    std::vector<std::uint8_t> first_frame;
    {
        auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.root));
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(Run(engine, session, "HELLO 3").starts_with('%'));
        assert(Run(engine, session, "CREATE TABLE blocks (n u8) CHUNK 2 x 2") == "+OK\r\n");
        wal = ChunkWalPath(fixture.root / "tables/blocks", catalog->Find("blocks")->geometry(), {});
        assert(Run(engine, session, "SET BLOCK 0 0 IN blocks n = 41").starts_with(':'));
        assert(Run(engine, session, "FLUSH WAL") == "+OK\r\n");
        assert(Run(engine, session, "GET BLOCK 0 0 FROM blocks") == "*1\r\n:41\r\n");
        first_frame = ReadTestFile(wal);
        assert(Run(engine, session, "SET BLOCK 0 0 IN blocks n = 42").starts_with(':'));
        assert(Run(engine, session, "SET BLOCK 4 0 IN blocks n = 44").starts_with(':'));
        assert(Run(engine, session, "FLUSH WAL") == "+OK\r\n");
    }
    const auto sealed = ReadTestFile(wal);
    assert(sealed.size() > first_frame.size() && std::equal(first_frame.begin(), first_frame.end(), sealed.begin()));
    fixture.genesis = PrintReplicationGenesis(fixture.root);
    fixture.SaveBootstrap(kGroup, fixture.genesis, kRoster);
    { TableCatalog member(fixture.Config(fixture.root, "a")); }

    AtomicWrite(wal, first_frame, true, true);
    Reject([&] { TableCatalog rewound(fixture.Config(fixture.root)); }, "artifact size differs from the sealed genesis");
    auto changed = sealed;
    changed.back() ^= 1U;
    AtomicWrite(wal, changed, true, true);
    const auto read = [&] {
        auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.root));
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        assert(Run(engine, session, "HELLO 3").starts_with('%'));
        assert(Run(engine, session, "GET BLOCK 2 0 FROM blocks") == "_\r\n");
        assert(Run(engine, session, "GET BLOCK 4 0 FROM blocks") == "*1\r\n:44\r\n");
        return Run(engine, session, "GET BLOCK 0 0 FROM blocks");
    };
    {
        TableCatalog catalog(fixture.Config(fixture.root));
        auto lease = catalog.Find("blocks")->Acquire();
        assert(lease);
        Reject([&] { (void)lease->store().GetBlock(0, 0); }, "chunk artifact differs from the sealed genesis");
    }
    AtomicWrite(wal, sealed, true, true);
    {
        TableCatalog catalog(fixture.Config(fixture.root));
        auto lease = catalog.Find("blocks")->Acquire();
        assert(lease);
        std::filesystem::resize_file(wal, sealed.size() + 1024U * 1024U);
        Reject([&] { (void)lease->store().GetBlock(0, 0); }, "WAL extent differs from the sealed genesis");
    }
    AtomicWrite(wal, sealed, true, true);
    assert(read() == "*1\r\n:42\r\n");
}

void StreamedGenesisInventory() {
    Fixture fixture(false);
    for (unsigned i = 0U; i < 512U; ++i) {
        std::ofstream file(fixture.root / ("chunkdb.artifact-" + std::to_string(i) + std::string(96U, 'x')), std::ios::binary);
        assert(file);
    }
    const ProcessLock lock(fixture.root);
    const auto manifest = *ReadDataDirManifest(fixture.root);
    const auto genesis = ReplicationGenesis::Digest(fixture.root, manifest, false);
    const auto digest = ReplicationGenesis::Seal(fixture.root, manifest, false, genesis, {});
    const auto path = fixture.root / kReplicationInventoryName;
    auto bytes = ReadTestFile(path);
    assert(bytes.size() > 65536U && crypto::Sha256Of(bytes) == digest);
    assert(ReplicationGenesis::Read(fixture.root, manifest, digest));
    auto wrong_digest = digest;
    wrong_digest.back() ^= 1U;
    Reject([&] { (void)ReplicationGenesis::Read(fixture.root, manifest, wrong_digest); },
        "inventory digest differs from the directory log");
    bytes.pop_back();
    AtomicWrite(path, bytes, true, true);
    Reject([&] { (void)ReplicationGenesis::Read(fixture.root, manifest, digest); }, "truncated record");
}

void ArchivedGenesisIsCheckedOffline() {
    Fixture fixture;
    const auto archive = fixture.root / "tables/blocks" / kFeedArchiveDirName;
    std::filesystem::create_directory(archive);
    // An interrupted archive publication can leave a sealed temporary file.
    // The feed verifier skips its format, so the genesis check must catch
    // the same-size change when the offline verifier scans the directory.
    const auto segment = archive / "segment.wal.tmp.123.456.789.1";
    AtomicWrite(segment, {1U, 2U}, true, true);
    fixture.genesis = PrintReplicationGenesis(fixture.root);
    fixture.SaveBootstrap(kGroup, fixture.genesis, kRoster);
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    std::ostringstream valid;
    assert(VerifyDataDirectory(fixture.root, valid).errors == 0U);
    AtomicWrite(segment, {1U, 3U}, true, true);
    { TableCatalog restarted(fixture.Config(fixture.root)); }
    std::ostringstream damaged;
    assert(VerifyDataDirectory(fixture.root, damaged).errors != 0U);
    assert(damaged.str().find("artifact bytes differ from the sealed genesis") != std::string::npos);
    AtomicWrite(segment, {1U}, true, true);
    Reject([&] { TableCatalog restarted(fixture.Config(fixture.root)); }, "artifact size differs from the sealed genesis");
}

void OrphanedLogFencesWrites() {
    Fixture fixture;
    const auto manifest_path = DataDirManifestPath(fixture.root);
    const auto standalone = ReadTestFile(manifest_path);
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto inventory_path = fixture.root / kReplicationInventoryName;
    const auto inventory = ReadTestFile(inventory_path);
    const auto member = ReadTestFile(manifest_path);
    assert(std::filesystem::remove(inventory_path));
    Reject([&] { TableCatalog missing(fixture.Config(fixture.root)); }, "replication genesis inventory: required file is missing");

    AtomicWrite(manifest_path, standalone, true, true);
    Reject([&] { TableCatalog orphan(fixture.Config(fixture.root)); }, "no bootstrap or membership owner");
    Reject([&] { RequireStandaloneMutation(fixture.root); }, "no bootstrap or membership owner");
    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto log = ReadTestFile(log_path);
    assert(std::filesystem::remove(log_path));
    AtomicWrite(inventory_path, inventory, true, true);
    Reject([&] { TableCatalog orphan(fixture.Config(fixture.root)); }, "no bootstrap or membership owner");
    Reject([&] { RequireStandaloneMutation(fixture.root); }, "no bootstrap or membership owner");
    AtomicWrite(manifest_path, member, true, true);
    AtomicWrite(log_path, log, true, true);
    TableCatalog restored(fixture.Config(fixture.root));
    assert(restored.access_mode() == AccessMode::kReadOnly);
}

void BootstrapRefusals() {
    Fixture fixture(false);
    for (const auto& extra : {"voter b chunks://new.example:4242\n", "voter d chunks://B.example.:4242\n"}) {
        fixture.SaveBootstrap(kGroup, fixture.genesis, std::string(kRoster) + extra);
        Reject([&] { TableCatalog duplicate(fixture.Config(fixture.root, "a")); }, "duplicate");
    }
    // A member has no user of its own.
    fixture.SaveBootstrap(kGroup, fixture.genesis, std::string(kRoster) + "voter d chunks://d.example:4242/ peer_d\n");
    Reject([&] { TableCatalog named(fixture.Config(fixture.root, "a")); }, "expected voter MEMBER ENDPOINT line");
    fixture.SaveBootstrap(kGroup, fixture.genesis, kRoster);
    Reject([&] { TableCatalog missing(fixture.Config(fixture.root, "missing")); }, "missing from the voter roster");
    fixture.SaveBootstrap(kGroup, std::string(64U, 'f'), kRoster);
    Reject([&] { TableCatalog wrong_cut(fixture.Config(fixture.root, "a")); }, "differs from the requested genesis");
    assert((ReadDataDirManifest(fixture.root)->features.incompat & kFeatureQuorumFailover) == 0U);
    assert(!ReadFeatureActivationJournal(fixture.root));
    fixture.SaveBootstrap(kGroup, fixture.genesis,
        "voter a chunks://[::1]:4242/\nvoter b chunks://[0:0:0:0:0:0:0:1]:4242/\n");
    Reject([&] { TableCatalog duplicate(fixture.Config(fixture.root, "a")); }, "duplicate endpoint");
    fixture.SaveBootstrap(kGroup, fixture.genesis,
        "voter a chunks://[::ffff:10.0.0.1]:4242/\nvoter b chunks://10.0.0.1:4242/\n");
    Reject([&] { TableCatalog duplicate(fixture.Config(fixture.root, "a")); }, "duplicate endpoint");
}

void BootstrapComments() {
    Fixture fixture;
    std::ofstream(fixture.bootstrap, std::ios::binary | std::ios::trunc)
        << "\n # voters\r\ngroup " << kGroup << " # group ID\n\n"
        << "genesis " << fixture.genesis << "\n\t\n" << kRoster << "\n# done\n\n";
    TableCatalog member(fixture.Config(fixture.root, "a"));
    assert(member.replication_group()->membership->founders.size() == 3U);
}

// Option 3 of the root manifest, version 6.
void MembershipCodec() {
    Fixture fixture(false);
    const auto membership = ReadReplicationBootstrap(fixture.bootstrap, "b");
    assert(membership.identity == Id("b") && membership.endpoint == "chunks://b.example:4242/" && !membership.joined);
    const auto members = FoundingMembers(membership);
    assert(members.index == 1U && members.members.size() == 3U && *members.Find(Id("c")) == Founder("c"));
    const ReplicationTermVote voted{7U, Id("c")};
    const auto encoded = EncodeReplicationMembership(membership, voted);
    ReplicationTermVote state;
    assert(DecodeReplicationMembership(encoded, &state) == membership && state == voted);
    const ReplicationTermVote empty{};
    assert(EncodeReplicationMembership(membership, empty).size() == encoded.size());
    const auto refuse = [](const std::vector<std::uint8_t>& bytes, std::string_view detail) {
        Reject([&] { (void)DecodeReplicationMembership(bytes, nullptr); }, detail);
    };
    auto older = encoded;
    older.front() = 5U;
    refuse(older, "unknown membership version; create the group again");
    auto shorter = encoded;
    shorter.pop_back();
    refuse(shorter, "truncated membership");
    auto longer = encoded;
    longer.push_back(0U);
    refuse(longer, "trailing membership bytes");
    const ReplicationTermVote no_term{0U, Id("b")};
    Reject([&] { (void)EncodeReplicationMembership(membership, no_term); }, "invalid persisted replication vote");
    const ReplicationTermVote no_elections{1U, {}, false, true};
    Reject([&] { (void)EncodeReplicationMembership(membership, no_elections); }, "require elections");

    // A later version adds a section. An optional one survives every rewrite.
    const auto at = 92U + membership.local_member.size() + membership.endpoint.size();
    const auto with_section = [&](std::uint8_t flags) {
        auto bytes = encoded;
        const auto length = static_cast<std::uint16_t>(ReadLe16(bytes, at) + 9U);
        bytes[at] = static_cast<std::uint8_t>(length & 0xffU);
        bytes[at + 1U] = static_cast<std::uint8_t>(length >> 8U);
        bytes.insert(bytes.end(), {9U, 0U, flags, 0U, 1U, 0U, 0U, 0U, 42U});
        return bytes;
    };
    const auto extended = with_section(0U);
    const auto kept = DecodeReplicationMembership(extended, &state);
    assert(kept.unknown.size() == 9U && EncodeReplicationMembership(kept, state) == extended);
    refuse(with_section(1U), "unknown required membership section");

    // Without a bootstrap roster the only founder is the member itself, and a
    // joined member knows nobody before its first directory.
    auto alone = membership;
    alone.founders.clear();
    const ReplicationTermVote synchronous{3U, Id("b"), true, true};
    Reject([&] { (void)EncodeReplicationMembership(alone, empty); }, "has synchronous writes");
    assert(DecodeReplicationMembership(EncodeReplicationMembership(alone, synchronous), &state) == alone);
    assert(state == synchronous);
    const auto founder = FoundingMembers(alone);
    assert(founder.members.size() == 1U && founder.members.front() == Founder("b"));
    alone.joined = true;
    Reject([&] { (void)EncodeReplicationMembership(alone, synchronous); }, "the index of its admission");
    alone.admitted = 9U;
    Reject([&] { (void)EncodeReplicationMembership(alone, synchronous); }, "endpoint");
    alone.admitted_by = "chunks://a.example:4242/";
    assert(DecodeReplicationMembership(EncodeReplicationMembership(alone, synchronous), nullptr) == alone);
    assert(FoundingMembers(alone).members.empty() && FoundingMembers(alone).index == 0U);
    auto confused = membership;
    confused.joined = true;
    confused.admitted = 2U;
    confused.admitted_by = "chunks://a.example:4242/";
    Reject([&] { (void)EncodeReplicationMembership(confused); }, "a joined member has no bootstrap roster");

    // The digest names the group and this member, whoever the others are.
    alone.joined = false;
    Reject([&] { (void)EncodeReplicationMembership(alone, synchronous); }, "a founder has none");
    alone.admitted = 0U;
    Reject([&] { (void)EncodeReplicationMembership(alone, synchronous); }, "a founder has none");
    alone.admitted_by.clear();
    assert(ReplicationMemberDigest(alone) == ReplicationMemberDigest(membership));
    assert(ReplicationMemberDigest(ReadReplicationBootstrap(fixture.bootstrap, "c")) != ReplicationMemberDigest(membership));
}

void RejectLegacyLogVersion() {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto current = ReadTestFile(log_path);
    const auto table = ReadTestFile(StoreManifestPath(fixture.root / "tables/blocks"));
    crypto::Sha256 hash;
    hash.Update("chunkdb replication genesis tables v1");
    hash.Update(std::array<std::uint8_t, 1U>{6U});
    hash.Update("blocks");
    hash.Update(crypto::Sha256Of(table));
    const auto binding = hash.Finish();
    auto legacy = current;
    legacy[4U] = 1U;
    std::ranges::copy(binding, legacy.begin() + 56U);
    legacy.resize(legacy.size() - 4U);
    WriteLe32(legacy, Crc32(legacy));
    AtomicWrite(log_path, legacy, true, true);
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "unknown log version");
    assert(ReadTestFile(log_path) == legacy);
}

void AssertAppendFenced(const std::filesystem::path& root, const DataDirManifest& manifest,
    const std::optional<ReplicationMembership>& pending) {
    const ProcessLock lock(root);
    const auto path = root / kReplicationDirectoryLogName;
    const auto before = ReadTestFile(path);
    auto log = ReplicationDirectoryLog::Read(root, manifest, pending).value();
    const std::array batch{DirectoryLogEntry{{1U, 1U}, {10U}}};
    Reject([&] { (void)log.Append({}, batch, 1U); }, "append requires completed bootstrap");
    assert(log.last() == DirectoryLogPosition{} && log.committed() == 0U && ReadTestFile(path) == before);
}

void InterruptedBootstrapFencesAppend() {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto membership = ReadDataDirManifest(fixture.root)->replication_membership;
    const auto undecided = WriteDecision(fixture.root, *membership);
    AssertAppendFenced(fixture.root, undecided, membership);
    TableCatalog member(fixture.Config(fixture.root));
    assert(member.replication_group()->membership == membership);
    assert(ReadDataDirManifest(fixture.root)->replication_membership == membership);
}

void LogSyncErrorFencesInstance() {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto disk = *ReadDataDirManifest(fixture.root);
    const ProcessLock lock(fixture.root);
    auto log = ReplicationDirectoryLog::Read(fixture.root, disk, std::nullopt).value();
    const std::array old{DirectoryLogEntry{{1U, 1U}, {10U}}, DirectoryLogEntry{{1U, 2U}, {20U}}};
    const std::array successor{DirectoryLogEntry{{2U, 2U}, {21U}}};
    assert(log.Append({}, old, 1U) == old.back().position);
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_DIRECTORY_LOG_SYNC_FAIL_ONCE", "1");
        Reject([&] { (void)log.Append(old.front().position, successor, 2U); }, "before directory sync");
    }
    const auto detail = "publication outcome is unknown";
    Reject([&] { (void)log.last(); }, detail);
    Reject([&] { (void)log.committed(); }, detail);
    Reject([&] { (void)log.entries(); }, detail);
    Reject([&] { (void)log.inventory_digest(); }, detail);
    Reject([&] { (void)log.Append(old.front().position, successor, 2U); }, detail);
    auto reopened = ReplicationDirectoryLog::Read(fixture.root, disk, std::nullopt).value();
    reopened.Confirm();
    assert(reopened.last() == successor.front().position && reopened.committed() == 2U);
    assert(reopened.entries().size() == 2U && reopened.entries().front() == old.front());
    assert(reopened.entries().back() == successor.front());
}

void LogPrefixReconciliation() {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto disk = *ReadDataDirManifest(fixture.root);
    const auto open = [&] { return ReplicationDirectoryLog::Read(fixture.root, disk, std::nullopt).value(); };
    const std::array local{
        DirectoryLogEntry{{1U, 1U}, {10U}}, DirectoryLogEntry{{1U, 2U}, {20U}}, DirectoryLogEntry{{2U, 3U}, {30U}},
    };
    {
        const ProcessLock lock(fixture.root);
        auto log = open();
        assert(log.Append({}, local, 0U) == local.back().position);
        assert(!log.Append({9U, 1U}, {}, 3U));
        assert(log.committed() == 0U);
        assert(log.Append(local[0].position, {}, 3U) == local[0].position);
        assert(log.committed() == 1U && std::ranges::equal(log.entries(), local));
    }
    {
        const ProcessLock lock(fixture.root);
        auto log = open();
        assert(log.committed() == 1U && std::ranges::equal(log.entries(), local));
        assert(log.Append(local[0].position, std::span(local).subspan(1U, 1U), 3U) == local[1].position);
        assert(log.committed() == 2U && std::ranges::equal(log.entries(), local));
        assert(log.Append(local[0].position, {}, 0U) == local[0].position);
        assert(log.committed() == 2U && log.last() == local.back().position);
        const std::array replace_committed{DirectoryLogEntry{{3U, 2U}, {21U}}};
        Reject([&] { (void)log.Append(local[0].position, replace_committed, 0U); }, "replace committed history");
        const std::array conflicting_payload{DirectoryLogEntry{{1U, 2U}, {21U}}};
        Reject([&] { (void)log.Append(local[0].position, conflicting_payload, 0U); }, "different payloads");
        const std::array gap{DirectoryLogEntry{{3U, 4U}, {40U}}};
        Reject([&] { (void)log.Append(local[1].position, gap, 0U); }, "out of order");
        const std::array successor{DirectoryLogEntry{{3U, 3U}, {31U}}};
        assert(log.Append(local[1].position, successor, 4U) == successor.front().position);
        assert(log.committed() == 3U && log.entries().back() == successor.front());
    }
    {
        const ProcessLock lock(fixture.root);
        auto log = open();
        assert(log.committed() == 3U);
        assert((log.last() == DirectoryLogPosition{3U, 3U}));
        assert((log.entries().back().payload == std::vector<std::uint8_t>{31U}));
        const std::array later{DirectoryLogEntry{{3U, 4U}, {40U}}};
        assert(log.Append(log.last(), later, 4U) == later.front().position);
        assert(log.committed() == 4U);
    }
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "unsupported committed directory-log payload");
}

std::array<ManagedCatalogEntry, 2U> PrepareCatalogHistory(const std::filesystem::path& root) {
    const auto before_users = ReadUsersFileImage(root).value();
    auto users = DecodeUsers(before_users);
    const auto before_catalog = ReadCatalogRevision(root).value();
    assert(!before_catalog.in_progress);
    auto after_catalog = before_catalog;
    ++after_catalog.revision;
    ApplyGrant(users.users.at("observer"), "blocks", Right::kRead, 0U, false);
    ManagedCatalogEntry first{
        .before_users = crypto::Sha256Of(before_users), .before_catalog = before_catalog,
        .after_catalog = after_catalog, .after_users = EncodeUsers(users),
    };
    ++after_catalog.revision;
    ApplyGrant(users.users.at("observer"), "blocks", Right::kWrite, 0U, false);
    ManagedCatalogEntry second{
        .before_users = crypto::Sha256Of(first.after_users), .before_catalog = first.after_catalog,
        .after_catalog = after_catalog, .after_users = EncodeUsers(users),
    };
    return {std::move(first), std::move(second)};
}

void AppendCatalogHistory(const std::filesystem::path& root, std::span<const ManagedCatalogEntry> history) {
    std::vector<DirectoryLogEntry> entries;
    entries.reserve(history.size());
    std::uint64_t index = 0U;
    for (const auto& entry : history) {
        entries.push_back({{1U, ++index}, EncodeManagedCatalogEntry(entry)});
    }
    const ProcessLock lock(root);
    auto log = ReplicationDirectoryLog::Read(root, *ReadDataDirManifest(root), std::nullopt).value();
    assert(log.Append({}, entries, index) == entries.back().position);
}

std::array<ManagedCatalogEntry, 2U> CommitCatalogHistory(const Fixture& fixture, bool discontinuous = false) {
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    auto history = PrepareCatalogHistory(fixture.root);
    if (discontinuous) history.back().before_users.front() ^= 1U;
    AppendCatalogHistory(fixture.root, history);
    return history;
}

void CheckReplayedCatalog(const Fixture& fixture, const ManagedCatalogEntry& expected) {
    const auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.root));
    assert(!std::filesystem::exists(fixture.root / kReplicationApplyName));
    assert(ReadUsersFileImage(fixture.root) == expected.after_users);
    assert(ReadCatalogRevision(fixture.root) == expected.after_catalog);
    const auto manifest = *ReadDataDirManifest(fixture.root);
    const auto log = ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value();
    assert(log.applied() == 2U && log.committed() == 2U);
    assert(catalog->replication_group()->committed == log.applied_position());
    auto users = std::make_shared<UserRegistry>(fixture.root, std::nullopt, std::array<std::uint8_t, 32>{}, true);
    CommandEngine engine(EngineConfig{.require_auth = true, .users = users}, catalog);
    SessionState observer;
    (void)Login(engine, observer, "observer", false);
    assert(Run(engine, observer, "GET BLOCK 0 0 FROM blocks") == "*1\r\n:42\r\n");
    assert(Run(engine, observer, "SET BLOCK 0 0 IN blocks n = 43").find("replication_fenced") != std::string::npos);
}

// Produce a checked after-image with the normal table writer on a private
// copy. Managed client writes stay fenced throughout these tests.
std::filesystem::path PrepareTableImage(const Fixture& fixture, const std::filesystem::path& from,
    const std::string& name, const std::vector<std::string>& statements) {
    const auto image = fixture.temp.path() / name;
    std::filesystem::copy(from, image, std::filesystem::copy_options::recursive);
    auto catalog = std::make_shared<TableCatalog>(fixture.Config(image));
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(Run(engine, session, "HELLO 3").starts_with('%'));
    for (const auto& statement : statements) assert(!Run(engine, session, statement).starts_with('-'));
    assert(Run(engine, session, "FLUSH WAL") == "+OK\r\n");
    return image / "tables";
}

std::filesystem::path PrepareTableImage(const Fixture& fixture) {
    return PrepareTableImage(fixture, fixture.root, "prepared", {"SET BLOCK 0 0 IN blocks n = 73"});
}

// Stage a prepared image in the member at `root` and encode its log entry.
std::vector<std::uint8_t> TableEntry(const std::filesystem::path& root, const std::filesystem::path& before,
    const std::filesystem::path& after, const ManagedCatalogEntry& catalog) {
    const auto floor = DataDirVersionFloor(ReadDataDirManifest(after.parent_path()).value());
    return PrepareManagedTableEntry(root, before, after, floor, EncodeManagedCatalogEntry(catalog));
}

// The next catalog entry with the same users.
void AdvanceCatalog(ManagedCatalogEntry& change) {
    change.before_users = crypto::Sha256Of(change.after_users);
    change.before_catalog = change.after_catalog;
    ++change.after_catalog.revision;
}

std::filesystem::path StagedTrees(const std::filesystem::path& root) {
    return root / ".chunkdb.lock" / "replication.trees";
}

std::shared_ptr<UserRegistry> ManagedUsers(const std::filesystem::path& root) {
    return std::make_shared<UserRegistry>(root, std::nullopt, std::array<std::uint8_t, 32>{}, true);
}

// Commits received entries to the closed member at `root`.
void CommitEntries(const std::filesystem::path& root, std::span<const DirectoryLogEntry> entries) {
    const ProcessLock lock(root);
    auto log = ReplicationDirectoryLog::Read(root, ReadDataDirManifest(root).value(), std::nullopt).value();
    assert(log.Append(log.last(), entries, entries.back().position.index) == entries.back().position);
}

std::size_t CountNames(const std::vector<std::uint8_t>& payload, bool creates, bool drops) {
    const DirectoryLogEntry entry{{1U, 1U}, payload};
    std::span<const std::uint8_t> catalog;
    const auto change = DecodeManagedTables(entry, catalog).value();
    assert(!catalog.empty() && change.tree.record_bytes != 0U);
    return static_cast<std::size_t>(std::ranges::count_if(change.names, [&](const TableNameChange& name) {
        return name.from.empty() == creates && name.to.empty() == drops;
    }));
}

void CheckBlock(CommandEngine& engine, SessionState& session, const std::string& table, std::optional<int> value) {
    const auto reply = Run(engine, session, "GET BLOCK 0 0 FROM " + table);
    if (value) assert(reply == "*1\r\n:" + std::to_string(*value) + "\r\n");
    else assert(reply.find("NO_TABLE") != std::string::npos);
}

// One member replays every table entry by itself and one replays all of them
// together. Both must reach the same names, epochs and version floor.
void StartupReplaysTableNamespaces() {
    Fixture fixture;
    const std::array members{fixture.temp.path() / "steps", fixture.temp.path() / "batch"};
    for (const auto& member : members)
        std::filesystem::copy(fixture.root, member, std::filesystem::copy_options::recursive);
    const auto created = PrepareTableImage(fixture, fixture.root, "created",
        {"CREATE TABLE extra (n u8) CHUNK 2 x 2", "SET BLOCK 0 0 IN extra n = 1"});
    const auto renamed = PrepareTableImage(fixture, created.parent_path(), "renamed",
        {"SWAP TABLES blocks, extra", "ALTER TABLE extra RENAME TO moved"});
    const auto replaced = PrepareTableImage(fixture, renamed.parent_path(), "replaced",
        {"DROP TABLE blocks", "CREATE TABLE blocks (n u16) CHUNK 2 x 2", "SET BLOCK 0 0 IN blocks n = 300"});
    const auto dropped = PrepareTableImage(fixture, replaced.parent_path(), "dropped", {"DROP TABLE moved"});
    const auto floor = DataDirVersionFloor(ReadDataDirManifest(dropped.parent_path()).value());
    assert(floor != 0U);
    auto change = PrepareCatalogHistory(fixture.root).front();
    for (const auto& member : members) { TableCatalog bootstrap(fixture.Config(member, "b")); }
    std::vector<DirectoryLogEntry> entries;
    using Values = std::vector<std::pair<std::string, std::optional<int>>>;
    const auto check = [&](const std::filesystem::path& root, const std::filesystem::path& tables, const Values& values) {
        auto catalog = std::make_shared<TableCatalog>(fixture.Config(root));
        assert(catalog->replication_group()->committed == entries.back().position);
        assert(ReadTableNamespace(root / "tables") == ReadTableNamespace(tables));
        assert(std::filesystem::is_empty(StagedTrees(root)));
        CommandEngine engine(EngineConfig{.require_auth = true, .users = ManagedUsers(root)}, catalog);
        SessionState admin;
        (void)Login(engine, admin, "admin", false);
        for (const auto& [table, value] : values) CheckBlock(engine, admin, table, value);
        return catalog->replication_group()->inventory->tables().version_floor;
    };
    const auto step = [&](const std::filesystem::path& before, const std::filesystem::path& after, const Values& values) {
        if (!entries.empty()) AdvanceCatalog(change);
        entries.push_back({{1U, entries.size() + 1U}, TableEntry(members[0], before, after, change)});
        // A reference stays small, whatever the tables hold.
        assert(entries.back().payload.size() < EncodeManagedCatalogEntry(change).size() + 1024U);
        CommitEntries(members[0], std::span(entries).last(1U));
        return check(members[0], after, values);
    };
    (void)step(members[0] / "tables", created, {{"extra", 1}, {"blocks", 42}});
    assert(CountNames(entries.back().payload, true, false) == 1U);
    (void)step(created, renamed, {{"blocks", 1}, {"moved", 42}, {"extra", std::nullopt}});
    assert(CountNames(entries.back().payload, false, false) == 2U);
    (void)step(renamed, replaced, {{"blocks", 300}, {"moved", 42}});
    assert(CountNames(entries.back().payload, false, false) == 1U);
    const Values last{{"blocks", 300}, {"moved", std::nullopt}, {"extra", std::nullopt}};
    assert(step(replaced, dropped, last) == floor);
    assert(CountNames(entries.back().payload, false, true) == 1U);

    // Only the last tree is needed. The earlier digests link the history.
    (void)StageLocalReplicationTree(members[1], dropped);
    CommitEntries(members[1], entries);
    for (const auto& member : members) {
        assert(check(member, dropped, last) == floor);
        std::ostringstream report;
        assert(VerifyDataDirectory(member, report).errors == 0U);
    }
}

// Serves the pieces of a prepared tree and counts them.
struct LocalSource {
    std::filesystem::path tables;
    ReplicationTreeRecords records{};
    std::vector<std::pair<std::uint64_t, std::size_t>> pieces{};
    std::size_t fail_at = std::numeric_limits<std::size_t>::max();

    LocalSource(std::filesystem::path source, const std::filesystem::path& file) : tables(std::move(source)) {
        std::vector<std::uint8_t> bytes;
        records.file = file;
        records.tree = DescribeReplicationTree(tables,
            [&](std::span<const std::uint8_t> part) { bytes.insert(bytes.end(), part.begin(), part.end()); });
        AtomicWrite(file, bytes, false, false);
    }
    void Stage(const std::filesystem::path& root,
        const std::function<std::filesystem::path(std::string_view)>& local = {}) {
        const ReplicationTreeSource source{
            .records = [&](std::uint64_t offset, std::size_t limit) { return ReadTreeRecords(records, offset, limit); },
            .content = [&](std::uint64_t position, std::uint64_t offset, std::size_t limit) {
                if (pieces.size() == fail_at) throw std::runtime_error("connection lost");
                assert(limit <= kReplicationPieceBytes);
                pieces.emplace_back(offset, limit);
                return ReadTreeContent(records, tables, position, offset, limit);
            }};
        StageReplicationTree(root, records.tree, source, local);
    }
    void Check(const std::filesystem::path& root) const {
        CheckReplicationTree(StagedReplicationRecords(root, records.tree),
            StagedReplicationTables(root, records.tree.digest), ReplicationTreeCheck::kContents);
    }
};

void WriteTestFile(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    std::filesystem::create_directories(path.parent_path());
    AtomicWrite(path, bytes, false, false);
}

// A tree above the former 64 MiB bound moves in pieces, and a lost
// connection keeps those that arrived.
void StagedTreeResumes() {
    test::ScopedTempDir temp{"chunkdb-replication-tree"};
    const auto root = temp.path() / "member";
    const auto tables = temp.path() / "source";
    std::filesystem::create_directories(root / ".chunkdb.lock");
    const auto large = std::filesystem::path("blocks") / "L_0_0" / "C_0_0.wal";
    WriteTestFile(tables / large, {1U, 2U, 3U});
    const auto large_size = std::uint64_t{64U * 1024U * 1024U} + 3U;
    std::filesystem::resize_file(tables / large, large_size);
    WriteTestFile(tables / "blocks" / "b.bin", {4U, 5U});
    WriteTestFile(tables / "blocks" / "deep" / "c.bin", {});
    WriteTestFile(tables / "blocks" / "deep" / "d.bin", {6U});
    LocalSource source(tables, temp.path() / "records");
    assert(source.records.tree.content_bytes == large_size + 3U);
    source.fail_at = 3U;
    Reject([&] { source.Stage(root); }, "connection lost");
    assert(std::filesystem::file_size(StagedTrees(root) / "incoming" / "tables" / large) == 3U * kReplicationPieceBytes);
    source.pieces.clear();
    source.fail_at = std::numeric_limits<std::size_t>::max();
    source.Stage(root);
    // The rest of the large file, then both small files in one piece.
    assert(source.pieces.size() == 63U);
    assert(source.pieces.front().first == 3U * kReplicationPieceBytes);
    assert(source.pieces.back().first == 0U && source.pieces.back().second == 3U);
    source.Check(root);
    source.pieces.clear();
    source.Stage(root);
    assert(source.pieces.empty());
}

// Equal local files and files left by an earlier transfer are not fetched.
void StagedTreeReusesFiles() {
    test::ScopedTempDir temp{"chunkdb-replication-tree"};
    const auto root = temp.path() / "member";
    std::filesystem::create_directories(root / ".chunkdb.lock");
    const auto old = temp.path() / "old";
    const auto next = temp.path() / "next";
    for (const auto& tables : {old, next}) {
        WriteTestFile(tables / "blocks" / "a.bin", {1U, 2U, 3U});
        WriteTestFile(tables / "blocks" / "z.bin", {9U});
    }
    WriteTestFile(old / "blocks" / "b.bin", {4U, 5U});
    WriteTestFile(old / "blocks" / "gone.bin", {6U});
    WriteTestFile(next / "blocks" / "b.bin", {7U, 8U});
    const auto local = [&](std::string_view name) {
        return old / std::filesystem::path(name.substr(kReplicationTreePrefix.size()));
    };
    LocalSource changed(next, temp.path() / "next.records");
    changed.Stage(root, local);
    // The file with the same length but other bytes came from the source.
    assert(changed.pieces.size() == 1U && changed.pieces.front().second == 2U);
    changed.Check(root);

    // The unused tree starts the next transfer. One of its files is damaged.
    PruneReplicationTrees(root, {}, true);
    const auto incoming = StagedTrees(root) / "incoming" / "tables" / "blocks";
    assert(std::filesystem::exists(incoming / "a.bin"));
    WriteTestFile(incoming / "z.bin", {8U});
    LocalSource first(old, temp.path() / "old.records");
    first.fail_at = 0U;
    Reject([&] { first.Stage(root); }, "connection lost");
    first.fail_at = 1U;
    first.Stage(root);
    // `b.bin`, `gone.bin` and `z.bin` are neighbors and share one piece.
    assert(first.pieces.size() == 1U && first.pieces.front().second == 4U);
    first.Check(root);

    // A shorter file of another tree is not a prefix of the wanted one. The
    // same attempt fetches it again from its start.
    PruneReplicationTrees(root, {}, true);
    WriteTestFile(incoming / "a.bin", {5U});
    first.pieces.clear();
    first.fail_at = std::numeric_limits<std::size_t>::max();
    first.Stage(root);
    assert(first.pieces.size() == 2U);
    assert(first.pieces.front().first == 1U && first.pieces.front().second == 2U);
    assert(first.pieces.back().first == 0U && first.pieces.back().second == 3U);
    first.Check(root);
    PruneReplicationTrees(root, {}, false);
    assert(std::filesystem::is_empty(StagedTrees(root)));
}

void TableEntryRefusals() {
    Fixture fixture;
    const auto tables = PrepareTableImage(fixture);
    auto change = PrepareCatalogHistory(fixture.root).front();
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto payload = TableEntry(fixture.root, fixture.root / "tables", tables, change);
    const auto decode = [](const std::vector<std::uint8_t>& bytes) {
        std::span<const std::uint8_t> catalog;
        (void)DecodeManagedTables({{1U, 1U}, bytes}, catalog);
    };
    decode(payload);
    auto version = payload;
    version[4U] = 1U;
    Reject([&] { decode(version); }, "unsupported table entry version");
    // A later writer can add a section. An older member must not skip it.
    auto section = payload;
    section.insert(section.end(), {9U, 0U, 0U, 0U, 0U, 0U, 0U, 0U});
    Reject([&] { decode(section); }, "unsupported table entry section");
    section = payload;
    section.resize(8U);
    Reject([&] { decode(section); }, "lacks a required section");

    // A committed entry without its tree fences the member and is damage.
    const std::array entries{DirectoryLogEntry{{1U, 1U}, payload}};
    {
        const ProcessLock lock(fixture.root);
        auto log = ReplicationDirectoryLog::Read(fixture.root, *ReadDataDirManifest(fixture.root), std::nullopt).value();
        assert(log.Append({}, entries, 1U) == entries.front().position);
    }
    const auto hidden = fixture.temp.path() / "hidden";
    std::filesystem::rename(StagedTrees(fixture.root), hidden);
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "table payload is missing");
    std::ostringstream damaged;
    assert(VerifyDataDirectory(fixture.root, damaged).errors != 0U);
    std::filesystem::rename(hidden, StagedTrees(fixture.root));
    std::ostringstream pending;
    assert(VerifyDataDirectory(fixture.root, pending).errors == 0U);
    assert(pending.str().find("replication_apply_pending") != std::string::npos);
    TableCatalog recovered(fixture.Config(fixture.root));
    assert(recovered.replication_group()->committed == entries.front().position);
}

void StartupCatalogReplay() {
    Fixture fixture;
    const auto history = CommitCatalogHistory(fixture);
    {
        const ProcessLock owner(fixture.root);
        const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
        const auto manifest = ReadDataDirManifest(fixture.root).value();
        auto log = ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value();
        // Leave room under ReadTestFile's 1 MiB cap for the committed entries and log framing.
        constexpr std::size_t kTailBytes = 512U * 1024U;
        const std::array tail{DirectoryLogEntry{{1U, 3U}, std::vector<std::uint8_t>(kTailBytes, 0xffU)}};
        assert(log.Append(log.last(), tail, 2U) == tail.back().position);
    }
    std::ostringstream pending;
    assert(VerifyDataDirectory(fixture.root, pending).errors == 0U);
    assert(pending.str().find("replication_apply_pending") != std::string::npos);
    const auto log_before = ReadTestFile(fixture.root / kReplicationDirectoryLogName);
    CheckReplayedCatalog(fixture, history.back());
    const auto path = fixture.root / kReplicationAppliedName;
    const auto progress = ReadTestFile(path);
    assert(progress.size() == 140U);
    CheckReplayedCatalog(fixture, history.back());
    assert(ReadTestFile(fixture.root / kReplicationDirectoryLogName) == log_before);
    assert(ReadTestFile(path) == progress);
    auto foreign = progress;
    foreign[104U] ^= 1U;  // Prefix digest, with a valid outer checksum.
    foreign.resize(foreign.size() - 4U);
    WriteLe32(foreign, Crc32(foreign));
    AtomicWrite(path, foreign, true, true);
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "applied position does not match the committed prefix");
    AtomicWrite(path, progress, true, true);
    std::ostringstream settled;
    assert(VerifyDataDirectory(fixture.root, settled).errors == 0U);
    assert(settled.str().find("replication_apply_pending") == std::string::npos);

    // A stale but valid users record cannot be adopted as the current cut.
    AtomicWrite(fixture.root / kUsersFileName, history.front().after_users, true, true);
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "metadata differs from the applied or guarded cut");
}

void SnapshotPayloadCountsTowardCompaction() {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto manifest = *ReadDataDirManifest(fixture.root);
    const ProcessLock lock(fixture.root);
    auto log = ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value();
    const DirectoryLogPosition initial_base{1U, 64U};
    std::vector<DirectoryLogEntry> entries;
    for (std::uint64_t index = 1U; index < initial_base.index; ++index)
        entries.push_back({{initial_base.term, index}, {42U}});
    entries.push_back({initial_base, std::vector<std::uint8_t>(32U * 1024U * 1024U, 42U)});
    assert(log.Append({}, entries, initial_base.index) == initial_base);
    entries.clear();
    // Exercise the storage thresholds using opaque payloads. Catalog replay
    // validation under pressure is covered by AppendCompactsVerifiedCut.
    for (std::uint64_t index = 1U; index <= initial_base.index; ++index)
        log.AdvanceApplied({initial_base.term, index});
    log.CompactApplied({});
    assert(log.snapshot().entry.position == initial_base && log.entries().empty());
    const std::array successor{DirectoryLogEntry{{1U, 65U}, {43U}}};
    assert(log.Append(initial_base, successor, 65U) == successor.front().position);
    log.AdvanceApplied(successor.front().position);
    log.CompactApplied({});
    assert(log.snapshot().entry == successor.front() && log.entries().empty());
    const auto reopened = ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value();
    assert(reopened.applied() == 65U && reopened.committed() == 65U && reopened.snapshot().entry == successor.front());
}

void AppendCompactsVerifiedCut() {
    Fixture fixture;
    const auto history = CommitCatalogHistory(fixture);
    CheckReplayedCatalog(fixture, history.back());
    const auto manifest = *ReadDataDirManifest(fixture.root);
    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto applied_path = fixture.root / kReplicationAppliedName;
    const auto users_path = fixture.root / kUsersFileName;
    const auto original = ReadTestFile(log_path);
    const auto applied = ReadTestFile(applied_path);
    constexpr std::size_t kLogLimit = 64U * 1024U * 1024U;
    constexpr std::size_t kEntryHeader = 20U;
    // Keeping both applied entries would exceed the size cap by one byte.
    {
        const ProcessLock lock(fixture.root);
        auto log = ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value();
        const auto boundary = log.entries().back();
        const std::array batch{boundary, DirectoryLogEntry{{2U, 3U},
            std::vector<std::uint8_t>(kLogLimit + 1U - original.size() - kEntryHeader, 44U)}};
        AtomicWrite(users_path, history.front().after_users, true, true);
        Reject([&] { (void)log.Append({1U, 1U}, batch, 2U); }, "metadata differs from the applied or guarded cut");
        assert(ReadTestFile(log_path) == original);
        AtomicWrite(users_path, history.back().after_users, true, true);
        assert(log.Append({1U, 1U}, batch, 2U) == batch.back().position);
        assert(log.snapshot().entry == boundary && log.entries().size() == 1U && log.entries().front() == batch.back());
        assert(log.committed() == 2U && log.applied() == 2U);
        assert(ReadTestFile(applied_path) == applied);
        assert(std::filesystem::file_size(log_path) <= kLogLimit);
    }
    CheckReplayedCatalog(fixture, history.back());
}

void BootstrapSettlesCatalogBaseline() {
    Fixture fixture(false);
    const auto path = fixture.root / kCatalogRevisionFileName;
    assert(std::filesystem::remove(path));
    Reject([&] { TableCatalog bootstrap(fixture.Config(fixture.root, "a")); }, "settle the catalog baseline");
    const auto genesis = PrintReplicationGenesis(fixture.root);
    const auto baseline = ReadCatalogRevision(fixture.root).value();
    assert(!baseline.in_progress && PrintReplicationGenesis(fixture.root) == genesis);
    MarkCatalogRevision(fixture.root);
    assert(ReadCatalogRevision(fixture.root)->in_progress);
    const auto settled_genesis = PrintReplicationGenesis(fixture.root);
    const auto settled = ReadCatalogRevision(fixture.root).value();
    assert(!settled.in_progress && settled.epoch == baseline.epoch && settled.revision == baseline.revision + 1U);
    fixture.SaveBootstrap(kGroup, settled_genesis, kRoster);
    TableCatalog member(fixture.Config(fixture.root, "a"));
    assert(member.replication_group()->membership);
}

void ReplayLegacyCatalogBaseline() {
    for (const bool missing : {true, false}) {
        Fixture fixture(false);
        const auto catalog = fixture.root / kCatalogRevisionFileName;
        if (missing) assert(std::filesystem::remove(catalog));
        else MarkCatalogRevision(fixture.root);
        const auto before = ReadCatalogRevision(fixture.root);
        assert(missing ? !before : before && before->in_progress);
        {
            const ProcessLock lock(fixture.root);
            auto manifest = *ReadDataDirManifest(fixture.root);
            const auto genesis = ReplicationDigestHex(ReplicationGenesis::Digest(fixture.root, manifest, false));
            fixture.SaveBootstrap(kGroup, genesis, kRoster);
            ActivateReplicationGroup(fixture.root, manifest, lock);
            // A decision is final, so its cut is not checked for a settled
            // baseline again.
            (void)WriteDecision(fixture.root, ReadReplicationBootstrap(fixture.bootstrap, "a"));
        }
        { TableCatalog decided(fixture.Config(fixture.root)); }
        auto after = before.value_or(CatalogRevisionRecord{.epoch = NewStoreId()});
        after.in_progress = false;
        ++after.revision;
        {
            const ProcessLock lock(fixture.root);
            const auto users = ReadUsersFileImage(fixture.root).value();
            const std::array batch{DirectoryLogEntry{{1U, 1U}, EncodeManagedCatalogEntry({
                .before_users = crypto::Sha256Of(users), .before_catalog = before.value_or(CatalogRevisionRecord{}),
                .after_catalog = after, .after_users = users,
            })}};
            auto log = ReplicationDirectoryLog::Read(fixture.root, *ReadDataDirManifest(fixture.root), std::nullopt).value();
            assert(log.Append({}, batch, 1U) == batch.back().position);
        }
        for (int restart = 0; restart < 2; ++restart) {
            TableCatalog member(fixture.Config(fixture.root));
            assert(ReadCatalogRevision(fixture.root) == after);
            assert(ReplicationDirectoryLog::Read(fixture.root, *ReadDataDirManifest(fixture.root), std::nullopt)->applied() == 1U);
        }
    }
}

void StartupRefusesDiscontinuousCatalogReplay() {
    Fixture fixture;
    const auto history = CommitCatalogHistory(fixture, /*discontinuous=*/true);
    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto before_log = ReadTestFile(log_path);
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "does not extend the preceding cut");
    assert(crypto::Sha256Of(ReadUsersFileImage(fixture.root).value()) == history.front().before_users);
    assert(ReadCatalogRevision(fixture.root) == history.front().before_catalog);
    assert(ReadTestFile(log_path) == before_log && !std::filesystem::exists(fixture.root / kReplicationApplyName));
}

void StartupRefusesInvalidCatalogHistory() {
    using History = std::array<ManagedCatalogEntry, 2U>;
    const struct {
        std::string_view detail{};
        void (*invalidate)(History&) = nullptr;
        std::size_t entry_count = 1U;
    } cases[]{
        {"catalog after-image is not settled", [](History& history) {
            history.front().after_catalog.in_progress = true;
        }},
        {"invalid absent catalog baseline", [](History& history) {
            history.back().before_catalog = {};
        }, 2U},
        {"catalog epoch or revision would regress or change lineage", [](History& history) {
            history.front().after_catalog.revision = history.front().before_catalog.revision;
        }},
        {"users image removes the last user manager", [](History& history) {
            auto users = DecodeUsers(history.front().after_users);
            users.users.at("admin").manages_users = false;
            history.front().after_users = EncodeUsers(users);
        }},
        {"metadata history does not start at genesis", [](History& history) {
            history.front().before_users.front() ^= 1U;
        }},
    };
    for (const auto& test : cases) {
        Fixture fixture(false);
        { TableCatalog member(fixture.Config(fixture.root, "a")); }
        auto history = PrepareCatalogHistory(fixture.root);
        test.invalidate(history);
        AppendCatalogHistory(fixture.root, std::span(history).first(test.entry_count));
        RejectReplayWithoutChanges(fixture, test.detail);
    }
}

void StartupRefusesReplayWithoutCatalogRevision() {
    Fixture fixture(false);
    (void)CommitCatalogHistory(fixture);
    // The log still matches the directory ID and membership, so startup
    // reaches the catalog feature check before checking the sealed cut.
    auto manifest = *ReadDataDirManifest(fixture.root);
    manifest.features.incompat &= ~kFeatureCatalogRevision;
    AtomicWrite(DataDirManifestPath(fixture.root), SerializeDataDirManifest(manifest), true, true);
    RejectReplayWithoutChanges(fixture, "catalog replay requires membership and catalog_revision");
}

void StartupRefusesAppliedPositionWithoutLog() {
    Fixture fixture(false);
    (void)CommitCatalogHistory(fixture);
    { TableCatalog member(fixture.Config(fixture.root)); }
    assert(std::filesystem::exists(fixture.root / kReplicationAppliedName));
    assert(std::filesystem::remove(fixture.root / kReplicationDirectoryLogName));
    RejectReplayWithoutChanges(fixture, "applied position requires a committed directory log");
}

void StartupRefusesAppliedPositionBeyondCommit() {
    Fixture fixture(false);
    (void)CommitCatalogHistory(fixture);
    { TableCatalog member(fixture.Config(fixture.root)); }
    const auto path = fixture.root / kReplicationDirectoryLogName;
    auto log = ReadTestFile(path);
    constexpr std::size_t kCommittedIndexOffset = 88U;
    assert(ReadLe64(log, kCommittedIndexOffset) == 2U);
    // Restore an older commit bound with a valid checksum and the same entries.
    log[kCommittedIndexOffset] = 1U;
    log.resize(log.size() - 4U);
    WriteLe32(log, Crc32(log));
    AtomicWrite(path, log, true, true);
    RejectReplayWithoutChanges(fixture, "applied position is outside the committed prefix");
}

void StartupRefusesApplyDecisionWithoutLog() {
    Fixture fixture(false);
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    // Only an undecided bootstrap can lack its log.
    (void)WriteDecision(fixture.root, *ReadDataDirManifest(fixture.root)->replication_membership);
    assert(std::filesystem::remove(fixture.root / kReplicationDirectoryLogName));
    AtomicWrite(fixture.root / kReplicationApplyName, {1U}, true, true);
    RejectReplayWithoutChanges(fixture, "apply decision requires a committed directory log");
}

int Child(const std::filesystem::path& binary, std::vector<std::string> arguments, std::string* output = nullptr) {
    chunkdb::test::ChildProcess child(binary.string(), std::move(arguments));
    const auto code = child.Wait();
    if (output) *output = child.Output();
    else std::cerr << child.Output();
    return code;
}

void ReplicationTermVoteStorage() {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto path = DataDirManifestPath(fixture.root);
    const auto bootstrapped = *ReadDataDirManifest(fixture.root);
    assert(bootstrapped.replication_term_vote == ReplicationTermVote{});
    {
        const ProcessLock writer(fixture.root);
        const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
        auto log = ReplicationDirectoryLog::Read(fixture.root, bootstrapped, std::nullopt).value();
        const std::array tail{DirectoryLogEntry{{7U, 1U}, {42U}}};
        assert(log.Append({}, tail, 0U) == tail.back().position);
    }
    {
        auto member = std::make_shared<TableCatalog>(fixture.Config(fixture.root));
        assert(member->replication_group()->term == 7U);
        assert(member->replication_group()->committed == DirectoryLogPosition{});
        CommandEngine engine(EngineConfig{.require_auth = false}, member);
        SessionState monitor;
        (void)Run(engine, monitor, "HELLO 3");
        const auto show = Run(engine, monitor, "SHOW REPLICATION GROUP");
        assert(show.find("$4\r\nterm\r\n:7\r\n") != std::string::npos);
        assert(show.find("$11\r\ncommit_term\r\n:0\r\n") != std::string::npos);
    }
    {
        const ProcessLock writer(fixture.root);
        const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
        auto admitted = *ReadDataDirManifest(fixture.root);
        assert(admitted.replication_term_vote == ReplicationTermVote{.term = 7U});
        auto updated = admitted;
        constexpr std::uint64_t floor = 70U;
        SetDataDirVersionFloor(&updated, floor);
        AtomicWrite(path, SerializeDataDirManifest(updated), true, true);
        {
            bool parent_synced = false;
            struct ResetObserver {
                ~ResetObserver() { SetDirectorySyncObserverForTests({}); }
            } reset_observer;
            SetDirectorySyncObserverForTests([&](const auto& synced) {
                if (synced != fixture.root ||
                        ReadDataDirManifest(fixture.root)->replication_term_vote != ReplicationTermVote{7U, Id("b")}) return;
                assert(admitted.replication_term_vote == ReplicationTermVote{.term = 7U});
                parent_synced = true;
            });
            PersistReplicationTermVote(fixture.root, admitted, {7U, Id("b")});
            assert(parent_synced);
        }
        assert(DataDirVersionFloor(admitted) == floor);
        assert(DataDirVersionFloor(*ReadDataDirManifest(fixture.root)) == floor);
        // Restore the genesis-bound options for the following restart.
        admitted.options = bootstrapped.options;
        AtomicWrite(path, SerializeDataDirManifest(admitted), true, true);
        const auto before = ReadTestFile(path);
        PersistReplicationTermVote(fixture.root, admitted, {7U, Id("b")});
        Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {7U, Id("c")}); }, "vote already recorded");
        Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {.term = 7U}); }, "vote already recorded");
        Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {6U, Id("b")}); }, "term cannot regress");
        assert(ReadTestFile(path) == before);
    }
    {
        TableCatalog member(fixture.Config(fixture.root));
        assert((ReadDataDirManifest(fixture.root)->replication_term_vote == ReplicationTermVote{7U, Id("b")}));
    }
    {
        const ProcessLock writer(fixture.root);
        const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
        auto admitted = *ReadDataDirManifest(fixture.root);
        txn_test::ScopedEnv failpoint("CHUNKDB_FAILPOINT_REPLICATION_TERM_SYNC_FAIL_ONCE", "1");
        try {
            PersistReplicationTermVote(fixture.root, admitted, {8U, Id("c")});
            assert(false);
        } catch (const SyncFailedError& error) {
            assert(std::string_view(error.what()).find("directory") != std::string_view::npos);
        }
        assert((admitted.replication_term_vote == ReplicationTermVote{7U, Id("b")}));
        Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {8U, Id("b")}); }, "restart required");
    }
    {
        TableCatalog member(fixture.Config(fixture.root));
        assert(member.replication_group()->term == 8U);
        assert((ReadDataDirManifest(fixture.root)->replication_term_vote == ReplicationTermVote{8U, Id("c")}));
    }
}

void AdoptedTermReclaimsManifestTemporary() {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto path = DataDirManifestPath(fixture.root);
    {
        const ProcessLock writer(fixture.root);
        auto directory_log = ReplicationDirectoryLog::Read(fixture.root, *ReadDataDirManifest(fixture.root), std::nullopt).value();
        const std::array tail{DirectoryLogEntry{{7U, 1U}, {42U}}};
        assert(directory_log.Append({}, tail, 0U) == tail.back().position);
    }
    // The interrupted process ID now belongs to a live process, this one.
    const auto stale = path.string() + ".tmp." + std::to_string(CurrentProcessIdValue()) + ".456.789.1";
    std::filesystem::copy_file(path, stale);
    const auto log = std::filesystem::weakly_canonical(fixture.root / kReplicationDirectoryLogName);
    bool checked = false;
    struct ResetObserver {
        ~ResetObserver() { SetFileSyncObserverForTests({}); }
    } reset_observer;
    // Startup confirms the log before it replaces the manifest.
    SetFileSyncObserverForTests([&](const auto& synced) {
        if (std::filesystem::weakly_canonical(synced) != log) return;
        checked = true;
        assert(!std::filesystem::exists(stale));
        assert(ReadDataDirManifest(fixture.root)->replication_term_vote == ReplicationTermVote{});
    });
    { TableCatalog member(fixture.Config(fixture.root)); }
    assert(checked && !std::filesystem::exists(stale));
    assert(ReadDataDirManifest(fixture.root)->replication_term_vote == ReplicationTermVote{.term = 7U});
}

void RestartConfirmsTermAndVoteBeforeAdmission() {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    {
        const ProcessLock writer(fixture.root);
        const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
        auto admitted = *ReadDataDirManifest(fixture.root);
        txn_test::ScopedEnv failpoint("CHUNKDB_FAILPOINT_REPLICATION_TERM_SYNC_FAIL_ONCE", "1");
        Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {8U, Id("b")}); }, "directory");
    }
    const auto root = std::filesystem::weakly_canonical(fixture.root);
    const auto manifest = std::filesystem::weakly_canonical(DataDirManifestPath(fixture.root));
    bool file_synced = false;
    bool confirmed = false;
    enum class Fail { kNone, kFile, kDirectory } fail = Fail::kFile;
    struct ResetObservers {
        ~ResetObservers() {
            SetFileSyncObserverForTests({});
            SetDirectorySyncObserverForTests({});
        }
    } reset_observers;
    SetFileSyncObserverForTests([&](const auto& synced) {
        if (std::filesystem::weakly_canonical(synced) != manifest) return;
        file_synced = true;
        if (fail == Fail::kFile) throw std::runtime_error("injected manifest confirmation error");
    });
    // The log confirmation also syncs the root. Only a sync after the
    // manifest's own can settle the replacement that lost its directory sync.
    SetDirectorySyncObserverForTests([&](const auto& synced) {
        if (!file_synced || std::filesystem::weakly_canonical(synced) != root) return;
        confirmed = true;
        if (fail == Fail::kDirectory) throw std::runtime_error("injected manifest confirmation error");
    });
    for (const auto injected : {Fail::kFile, Fail::kDirectory}) {
        fail = injected;
        file_synced = confirmed = false;
        Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "injected manifest confirmation error");
    }
    fail = Fail::kNone;
    file_synced = confirmed = false;
    TableCatalog member(fixture.Config(fixture.root));
    assert(file_synced && confirmed && member.replication_group()->term == 8U);
}

// A vote always has its place in the root manifest, so one that takes the
// membership takes every later term too.
void AFullManifestTakesEveryVote() {
    for (const bool fits : {true, false}) {
        Fixture fixture(false);
        auto seed = *ReadDataDirManifest(fixture.root);
        auto member = seed;
        member.features.incompat |= kFeatureQuorumFailover;
        member.replication_membership = ReadReplicationBootstrap(fixture.bootstrap, "a");
        member.replication_term_vote = ReplicationTermVote{};
        const auto unpadded_size = SerializeDataDirManifest(member).size();
        // Make an unknown TLV owned by a synthetic compatible extension.
        seed.features.compat |= 0x80000000U;
        const auto option_bytes = kDataDirManifestMaxSize - unpadded_size + (fits ? 0U : 1U);
        WriteLe16(seed.options, 0xffffU);
        WriteLe16(seed.options, static_cast<std::uint16_t>(option_bytes - 4U));
        seed.options.resize(seed.options.size() + option_bytes - 4U, 0x5aU);
        const auto path = DataDirManifestPath(fixture.root);
        AtomicWrite(path, SerializeDataDirManifest(seed), true, true);
        fixture.genesis = PrintReplicationGenesis(fixture.root);
        fixture.SaveBootstrap(kGroup, fixture.genesis, kRoster);
        if (!fits) {
            Reject([&] { TableCatalog refused(fixture.Config(fixture.root, "a")); }, "options are too large");
            assert((ReadDataDirManifest(fixture.root)->features.incompat & kFeatureQuorumFailover) == 0U);
            continue;
        }
        { TableCatalog bootstrapped(fixture.Config(fixture.root, "a")); }
        assert(ReadTestFile(path).size() == kDataDirManifestMaxSize);
        {
            const ProcessLock writer(fixture.root);
            const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
            auto admitted = *ReadDataDirManifest(fixture.root);
            assert(admitted.options == seed.options);
            PersistReplicationTermVote(fixture.root, admitted, {7U, Id("b")});
        }
        assert(ReadTestFile(path).size() == kDataDirManifestMaxSize);
        TableCatalog restarted(fixture.Config(fixture.root));
        assert(restarted.replication_group()->term == 7U);
    }
}

void ReplicationTermVoteCrashBoundaries(const std::filesystem::path& executable) {
    struct Boundary { const char* point; bool replaced; };
    const Boundary points[]{
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_BEFORE_RENAME_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_AFTER_RENAME_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_TERM_AFTER_SYNC_ONCE", true},
    };
    for (const auto& point : points) {
        Fixture fixture;
        { TableCatalog member(fixture.Config(fixture.root, "a")); }
        assert(Child(executable, {"--term-vote-child", fixture.root.string(), point.point}) == 86);
        {
            TableCatalog restarted(fixture.Config(fixture.root));
            assert(restarted.replication_group()->term == (point.replaced ? 8U : 0U));
        }
        const ProcessLock writer(fixture.root);
        const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
        auto admitted = *ReadDataDirManifest(fixture.root);
        if (point.replaced) {
            assert((admitted.replication_term_vote == ReplicationTermVote{8U, Id("b")}));
            PersistReplicationTermVote(fixture.root, admitted, {8U, Id("b")});
            Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {8U, Id("c")}); }, "vote already recorded");
        } else {
            assert(admitted.replication_term_vote == ReplicationTermVote{});
            PersistReplicationTermVote(fixture.root, admitted, {8U, Id("c")});
            assert((admitted.replication_term_vote == ReplicationTermVote{8U, Id("c")}));
        }
        PersistReplicationTermVote(fixture.root, admitted, {.term = 9U});
        assert(admitted.replication_term_vote == ReplicationTermVote{.term = 9U});
        PersistReplicationTermVote(fixture.root, admitted, {9U, Id("a")});
        assert((ReadDataDirManifest(fixture.root)->replication_term_vote == ReplicationTermVote{9U, Id("a")}));
    }
}

void LegacyDirectOpen(const std::filesystem::path& root, bool allowed) {
    if (const auto* probe = std::getenv("CHUNKDB_LEGACY_REPLICATION_TABLE_PROBE")) {
        const auto table = (root / "tables/blocks").string();
        assert(Child(probe, {table}) == (allowed ? 0 : 1));
        if (!allowed) assert(Child(probe, {table, "--allow-multiple-processes"}) == 1);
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
    std::string output;
    assert(Child(server, {"--auth", "none", "--data-dir", legacy_root.string(), "--listen-uri", "chunks://127.0.0.1:0",
        "--tls-cert", "unused", "--tls-key", "unused"}, &output) == 1);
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
    unowned.replication_term_vote.reset();
    unowned.features.incompat &= ~kFeatureQuorumFailover;
    AtomicWrite(DataDirManifestPath(fixture.root), SerializeDataDirManifest(unowned), true, true);
    verify("replication_pending_invalid", "requires quorum_failover", true);

    auto mismatch = manifest;
    mismatch.replication_membership = ReadReplicationBootstrap(fixture.bootstrap, "b");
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
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_INVENTORY_AFTER_RENAME_ONCE", true, true, false},
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_BEFORE_RENAME_ONCE", true, true, false},
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_RENAME_ONCE", true, true, false},
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_SYNC_ONCE", true, true, false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_MEMBERSHIP_ONCE", true, true, false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_MEMBERSHIP_AFTER_RENAME_ONCE", true, true, true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_MEMBERSHIP_ONCE", true, true, true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_BEFORE_DECISION_REMOVE_ONCE", true, true, true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_DECISION_AFTER_UNLINK_ONCE", true, false, true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_DECISION_REMOVE_ONCE", true, false, true},
    };
    for (const auto& point : points) {
        Fixture fixture;
        assert(Child(executable, {"--child", fixture.root.string(), std::filesystem::path(fixture.bootstrap).string(), point.point}) == 86);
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
        if (std::string_view(point.point) == "CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_MEMBERSHIP_ONCE") {
            AssertAppendFenced(fixture.root, disk, ReadReplicationDecision(fixture.root, disk));
            AssertAppendFenced(fixture.root, disk, std::nullopt);
            VerifyPendingDecision(fixture, disk);
        }
        if (std::string_view(point.point) == "CHUNKDB_FAILPOINT_CRASH_REPLICATION_AFTER_GENESIS_ONCE") {
            assert(!std::filesystem::exists(fixture.root / kReplicationDirectoryLogName));
            const auto extra = fixture.root / "chunkdb.changed-cut";
            AtomicWrite(extra, {1U}, true, true);
            std::ostringstream invalid;
            assert(VerifyDataDirectory(fixture.root, invalid).errors != 0U);
            assert(invalid.str().find("bootstrap cut differs from the decided genesis") != std::string::npos);
            assert(invalid.str().find("replication_recovery_pending") == std::string::npos);
            Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "differs from the sealed genesis");
            assert(std::filesystem::remove(extra));
            std::ostringstream valid;
            assert(VerifyDataDirectory(fixture.root, valid).errors == 0U);
            assert(valid.str().find("replication_recovery_pending") != std::string::npos);
        }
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
            assert(Run(engine, monitor, Hello("b", fixture.genesis))
                .find(bootstrapped ? "peer_required" : "replication_fenced") != std::string::npos);
        }
        const auto after = *ReadDataDirManifest(fixture.root);
        assert(!ReadReplicationDecision(fixture.root, after));
        TableCatalog explicit_restart(fixture.Config(fixture.root, "a"));
        assert(explicit_restart.replication_group()->membership->local_member == "a");
        assert(ReadDataDirManifest(fixture.root)->replication_membership);
    }
}

void LogCrashBoundaries(const std::filesystem::path& executable) {
    struct Boundary { const char* point; bool replaced; };
    const Boundary points[]{
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_BEFORE_RENAME_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_RENAME_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_SYNC_ONCE", true},
    };
    const std::array local{
        DirectoryLogEntry{{1U, 1U}, {10U}}, DirectoryLogEntry{{1U, 2U}, {20U}}, DirectoryLogEntry{{1U, 3U}, {30U}},
    };
    for (const auto& point : points) {
        Fixture fixture;
        { TableCatalog member(fixture.Config(fixture.root, "a")); }
        const auto manifest = *ReadDataDirManifest(fixture.root);
        {
            const ProcessLock lock(fixture.root);
            auto log = ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value();
            assert(log.Append({}, local, 0U) == local.back().position);
        }
        assert(Child(executable, {"--log-child", fixture.root.string(), point.point}) == 86);
        const auto log = ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value();
        if (point.replaced) {
            assert(log.committed() == 2U && log.entries().size() == 2U);
            assert(log.entries().front() == local.front());
            assert((log.entries().back() == DirectoryLogEntry{{2U, 2U}, {21U}}));
            Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "unsupported committed directory-log payload");
        } else {
            assert(log.committed() == 0U && std::ranges::equal(log.entries(), local));
            TableCatalog member(fixture.Config(fixture.root));
            assert(member.replication_group()->membership == manifest.replication_membership);
        }
    }
}

void CatalogCompactionAndSuffixReplay(const std::filesystem::path& executable) {
    Fixture fixture;
    { TableCatalog member(fixture.Config(fixture.root, "a")); }
    const auto manifest = *ReadDataDirManifest(fixture.root);
    const auto open = [&] { return ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value(); };
    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto applied_path = fixture.root / kReplicationAppliedName;
    const auto history = PrepareCatalogHistory(fixture.root);
    auto cut = history.back();
    const auto next = [&](DirectoryLogPosition position) {
        cut.before_catalog = cut.after_catalog;
        cut.before_users = crypto::Sha256Of(cut.after_users);
        ++cut.after_catalog.revision;
        return DirectoryLogEntry{position, EncodeManagedCatalogEntry(cut)};
    };
    std::vector<DirectoryLogEntry> batch{
        {{1U, 1U}, EncodeManagedCatalogEntry(history.front())},
        {{1U, 2U}, EncodeManagedCatalogEntry(cut)},
    };
    const DirectoryLogPosition base{1U, 64U};
    for (std::uint64_t index = 3U; index <= base.index; ++index)
        batch.push_back(next({base.term, index}));
    const DirectoryLogEntry speculative{{1U, 65U}, {42U}};
    batch.push_back(speculative);
    {
        const ProcessLock lock(fixture.root);
        auto log = open();
        assert(log.Append({}, batch, base.index) == speculative.position);
    }
    const auto original_log = ReadTestFile(log_path);
    const auto restart = [&] { return Child(executable, {"--startup-child", fixture.root.string()}); };
    const auto crash = [&](const char* point) { return Child(executable, {"--apply-child", fixture.root.string(), point}); };
    const auto temporary_count = [&] {
        return std::ranges::count_if(std::filesystem::directory_iterator(fixture.root), [&](const auto& entry) {
            return entry.path().filename().string().starts_with("chunkdb.replication.log.tmp.");
        });
    };
    struct Boundary { const char* point; bool compacted; };
    const Boundary points[]{
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_BEFORE_RENAME_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_RENAME_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_SYNC_ONCE", true},
    };
    for (const auto& point : points) {
        if (point.compacted) {
            // Restore the equivalent v2 log to test a different crash
            // boundary with the already durable catalog and applied record.
            AtomicWrite(log_path, original_log, true, true);
        }
        assert(crash(point.point) == 86);
        const auto log = open();
        assert(log.snapshot().entry.position == (point.compacted ? base : DirectoryLogPosition{}));
        assert(log.applied() == base.index && log.committed() == base.index && log.last() == speculative.position);
        assert(log.entries().back() == speculative);
        assert(!std::filesystem::exists(fixture.root / kReplicationApplyName));
        assert(ReadCatalogRevision(fixture.root) == cut.after_catalog);
        assert(ReadUsersFileImage(fixture.root) == cut.after_users);
        const auto applied = ReadTestFile(applied_path);
        if (!point.compacted) {
            // One replacement fits. Model ENOSPC on the new attempt while
            // the first process's synced temporary still takes that space.
            assert(temporary_count() == 1);
            {
                const auto canonical_log = std::filesystem::weakly_canonical(log_path);
                std::optional<txn_test::ScopedEnv> full;
                bool checked = false;
                struct ResetObserver {
                    ~ResetObserver() { SetFileSyncObserverForTests({}); }
                } reset_observer;
                SetFileSyncObserverForTests([&](const auto& synced) {
                    if (synced != canonical_log) return;
                    checked = true;
                    if (temporary_count() != 0) full.emplace("CHUNKDB_FAILPOINT_ATOMIC_REPLACE_DISK_FULL_ONCE", "1");
                });
                TableCatalog member(fixture.Config(fixture.root));
                assert(checked && open().snapshot().entry.position == base);
                assert(temporary_count() == 0);
            }
            AtomicWrite(log_path, original_log, true, true);
            {
                const auto* failure = "CHUNKDB_FAILPOINT_ATOMIC_REPLACE_DISK_FULL_ONCE";
                txn_test::ScopedEnv full(failure, "1");
                TableCatalog member(fixture.Config(fixture.root));
                const auto* armed = std::getenv(failure);
                assert(!armed || *armed == '\0');
                assert(ReadTestFile(log_path) == original_log && ReadTestFile(applied_path) == applied);
            }
            {
                const auto* failure = "CHUNKDB_FAILPOINT_DIRECTORY_LOG_COMPACTION_QUOTA_ONCE";
                txn_test::ScopedEnv full(failure, "1");
                // Match the version clock's policy for generic and replacement
                // failpoints. Only the compaction callback should consume this.
                const auto unrelated = fixture.temp.path() / "quota-scope";
                AtomicWrite(unrelated, original_log, true, true, nullptr, nullptr, false);
                const auto* before = std::getenv(failure);
                assert(before && std::string_view(before) == "1");
                assert(ReadTestFile(unrelated) == original_log);
                TableCatalog member(fixture.Config(fixture.root));
                const auto* armed = std::getenv(failure);
                assert(!armed || *armed == '\0');
                assert(ReadTestFile(log_path) == original_log && ReadTestFile(applied_path) == applied);
                assert(temporary_count() == 0);
            }
            {
                // Quota exhaustion after rename must still prevent admission.
                const auto root = std::filesystem::weakly_canonical(fixture.root);
#ifdef _WIN32
                const std::error_code quota(ERROR_DISK_QUOTA_EXCEEDED, std::system_category());
#else
                const std::error_code quota(EDQUOT, std::generic_category());
#endif
                struct ResetObserver {
                    ~ResetObserver() { SetDirectorySyncObserverForTests({}); }
                } reset_observer;
                SetDirectorySyncObserverForTests([&](const auto& synced) {
                    if (synced == root && ReadTestFile(log_path) != original_log)
                        throw std::system_error(quota, "injected directory log sync error after replacement");
                });
                Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "sync error after replacement");
                assert(open().snapshot().entry.position == base);
            }
        }
        assert(restart() == 0);
        assert(ReadTestFile(applied_path) == applied);
        assert(open().snapshot().entry == batch[63U]);
    }
    const auto compacted = ReadTestFile(log_path);
    const auto base_applied = ReadTestFile(applied_path);
    std::ostringstream verified;
    assert(VerifyDataDirectory(fixture.root, verified).errors == 0U);
    assert(verified.str().find("replication_apply_pending") == std::string::npos);

    // Compaction must still bind the live metadata and applied prefix.
    auto foreign = manifest;
    foreign.replication_membership->genesis.front() ^= 1U;
    Reject([&] { (void)ReplicationDirectoryLog::Read(fixture.root, foreign, std::nullopt); },
        "file belongs to another directory or membership");
    assert(std::filesystem::remove(applied_path));
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "snapshot requires an applied position");
    AtomicWrite(applied_path, base_applied, true, true);
    auto wrong_prefix = compacted;
    wrong_prefix[116U] ^= 1U;
    wrong_prefix.resize(wrong_prefix.size() - 4U);
    WriteLe32(wrong_prefix, Crc32(wrong_prefix));
    AtomicWrite(log_path, wrong_prefix, true, true);
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "applied position does not match the committed prefix");
    AtomicWrite(log_path, compacted, true, true);
    AtomicWrite(fixture.root / kUsersFileName, history.front().after_users, true, true);
    Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "metadata differs from the applied or guarded cut");
    AtomicWrite(fixture.root / kUsersFileName, cut.after_users, true, true);

    const auto base_users = cut.after_users;
    const auto base_catalog = cut.after_catalog;
    auto users = DecodeUsers(base_users);
    ApplyGrant(users.users.at("observer"), "blocks", Right::kAdmin, 0U, false);
    cut.before_users = crypto::Sha256Of(base_users);
    cut.before_catalog = base_catalog;
    ++cut.after_catalog.revision;
    cut.after_users = EncodeUsers(users);
    assert(cut.after_users != base_users);
    const std::array successor{DirectoryLogEntry{{2U, 65U}, EncodeManagedCatalogEntry(cut)}};
    {
        const ProcessLock lock(fixture.root);
        auto log = open();
        assert(!log.Append({1U, 63U}, {}, 65U));
        assert(!log.Append({2U, 64U}, {}, 65U));
        const std::array gap{DirectoryLogEntry{{2U, 66U}, successor.front().payload}};
        Reject([&] { (void)log.Append(base, gap, 66U); }, "out of order");
        assert(ReadTestFile(log_path) == compacted);
        assert(log.Append(base, {}, 65U) == base);
        assert(log.committed() == base.index && log.entries().front() == speculative);
        assert(log.Append(base, successor, 65U) == successor.front().position);
    }
    assert(crash("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_USERS_SYNC_ONCE") == 86);
    assert(open().applied() == base.index);
    assert(std::filesystem::exists(fixture.root / kReplicationApplyName));
    assert(ReadUsersFileImage(fixture.root) == cut.after_users);
    assert(ReadCatalogRevision(fixture.root) == base_catalog);
    assert(restart() == 0);
    assert(!std::filesystem::exists(fixture.root / kReplicationApplyName));
    assert(ReadUsersFileImage(fixture.root) == cut.after_users);
    assert(ReadCatalogRevision(fixture.root) == cut.after_catalog);
    const auto after_suffix = ReadTestFile(applied_path);
    {
        const ProcessLock lock(fixture.root);
        auto log = open();
        assert(log.applied() == 65U && log.committed() == 65U);
        assert(log.Append(base, successor, 64U) == successor.front().position);
        assert(log.committed() == 65U && log.entries().size() == 1U && log.snapshot().entry == batch[63U]);
    }
    assert(restart() == 0);
    assert(ReadTestFile(applied_path) == after_suffix);

    const DirectoryLogPosition later_base{2U, 128U};
    std::vector<DirectoryLogEntry> continuation;
    for (std::uint64_t index = 66U; index <= later_base.index; ++index)
        continuation.push_back(next({later_base.term, index}));
    {
        const ProcessLock lock(fixture.root);
        auto log = open();
        assert(log.Append(successor.front().position, continuation, later_base.index) == later_base);
    }
    assert(restart() == 0);
    assert(ReadCatalogRevision(fixture.root) == cut.after_catalog);
    {
        const ProcessLock lock(fixture.root);
        auto log = open();
        assert(log.snapshot().entry == continuation.back());
        assert(log.last() == later_base && log.applied() == later_base.index && log.entries().empty());
        assert(!log.Append(successor.front().position, {}, later_base.index));
        assert(!log.Append({base.term, later_base.index}, {}, later_base.index));
        assert(log.Append(later_base, {}, later_base.index) == later_base);
    }
    assert(restart() == 0);
}

void StartupRefusesMismatchedPublishedCatalog(const Fixture& fixture, const ManagedCatalogEntry& entry) {
    const auto root = std::filesystem::weakly_canonical(fixture.root);
    const auto path = root / kCatalogRevisionFileName;
    const auto before = ReadTestFile(path);
    const auto after = EncodeCatalogRevision(entry.after_catalog);
    assert(before != after);
    bool restored = false;
    struct ResetObserver {
        ~ResetObserver() { SetDirectorySyncObserverForTests({}); }
    } reset_observer;
    SetDirectorySyncObserverForTests([&](const auto& synced) {
        if (synced != root || restored || ReadTestFile(path) != after) return;
        restored = true;
        // Simulate the old image reappearing after the replacement was synced.
        // The observer holds the directory-sync hook mutex.
        AtomicWrite(path, before, /*fsync_file=*/true, /*fsync_directory=*/false);
    });
    // The interrupted apply already published the users after-image. The
    // hook restores the catalog's old bytes so the entire guarded cut can be
    // compared across the failed restart, including the unapplied position.
    RejectReplayWithoutChanges(fixture, "published files differ from the prepared after-images");
    assert(restored);
}

void CatalogApplyCrashBoundaries(const std::filesystem::path& executable) {
    const char* points[]{
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_GUARD_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_GUARD_RENAME_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_GUARD_SYNC_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_USERS_RENAME_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_USERS_RENAME_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_USERS_SYNC_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_CATALOG_RENAME_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_CATALOG_RENAME_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_CATALOG_SYNC_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLIED_BEFORE_RENAME_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLIED_AFTER_RENAME_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_POSITION_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_BEFORE_REMOVE_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_AFTER_UNLINK_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_AFTER_REMOVE_ONCE",
    };
    for (const auto* point : points) {
        Fixture fixture;
        const auto legacy_temp = fixture.root / "chunkdb.users.tmp.123.456.789.1";
        const std::vector<std::uint8_t> sealed_temp{42U};
        AtomicWrite(legacy_temp, sealed_temp, true, true);
        fixture.genesis = PrintReplicationGenesis(fixture.root);
        fixture.SaveBootstrap(kGroup, fixture.genesis, kRoster);
        const auto history = CommitCatalogHistory(fixture);
        assert(Child(executable, {"--apply-child", fixture.root.string(), point}) == 86);
        const auto manifest = *ReadDataDirManifest(fixture.root);
        const auto log = ReplicationDirectoryLog::Read(fixture.root, manifest, std::nullopt).value();
        assert(log.applied() <= 1U && log.committed() == 2U);
        if (std::string_view(point) == "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLY_USERS_SYNC_ONCE") {
            assert(log.applied() == 0U && std::filesystem::exists(fixture.root / kReplicationApplyName));
            assert(ReadUsersFileImage(fixture.root) == history.front().after_users);
            assert(ReadCatalogRevision(fixture.root) == history.front().before_catalog);
            std::ostringstream pending;
            assert(VerifyDataDirectory(fixture.root, pending).errors == 0U);
            assert(pending.str().find("replication_apply_pending") != std::string::npos);
            const auto path = fixture.root / kReplicationApplyName;
            const auto guard = ReadTestFile(path);
            auto wrong = guard;
            wrong[40U] ^= 1U;
            wrong.resize(wrong.size() - 4U);
            WriteLe32(wrong, Crc32(wrong));
            AtomicWrite(path, wrong, true, true);
            Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, "does not match the committed prefix");
            assert(ReadUsersFileImage(fixture.root) == history.front().after_users);
            assert(ReadCatalogRevision(fixture.root) == history.front().before_catalog);
            AtomicWrite(path, guard, true, true);
            StartupRefusesMismatchedPublishedCatalog(fixture, history.front());
        }
        CheckReplayedCatalog(fixture, history.back());
        CheckReplayedCatalog(fixture, history.back());
        assert(ReadTestFile(legacy_temp) == sealed_temp);
    }
}

// The member stops at each step of replacing a table with another epoch from
// its own log. No other member is there to help the restart.
void TableReplayCrashBoundaries(const std::filesystem::path& executable) {
    for (const auto* point : {
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_RENAME_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_LOG_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE"}) {
        Fixture fixture;
        const auto tables = PrepareTableImage(fixture, fixture.root, "replaced",
            {"DROP TABLE blocks", "CREATE TABLE blocks (n u8) CHUNK 2 x 2", "SET BLOCK 0 0 IN blocks n = 91"});
        const auto change = PrepareCatalogHistory(fixture.root).front();
        { TableCatalog member(fixture.Config(fixture.root, "a")); }
        const std::array entries{DirectoryLogEntry{{1U, 1U},
            TableEntry(fixture.root, fixture.root / "tables", tables, change)}};
        CommitEntries(fixture.root, entries);
        assert(Child(executable, {"--apply-child", fixture.root.string(), point}) == 86);
        const auto guard = fixture.root / kReplicationInstallName;
        const auto stage = fixture.root / ".chunkdb.lock" / "replication.stage";
        if (std::string_view(point).ends_with("PARK_ONCE")) {
            // Between the two moves the name belongs to neither epoch.
            assert(!std::filesystem::exists(fixture.root / "tables"));
            std::ostringstream pending;
            assert(VerifyDataDirectory(fixture.root, pending).errors == 0U);
            assert(pending.str().find("replication_install_pending") != std::string::npos);
            const auto refuse = [&](const std::filesystem::path& path, std::string_view detail) {
                const auto checked = ReadTestFile(path);
                auto broken = checked;
                broken.back() ^= 1U;
                AtomicWrite(path, broken, true, true);
                Reject([&] { TableCatalog member(fixture.Config(fixture.root)); }, detail);
                assert(!std::filesystem::exists(fixture.root / "tables"));
                AtomicWrite(path, checked, true, true);
            };
            refuse(guard, "install guard checksum");
            refuse(stage / kReplicationAppliedName, "guarded successor");
        }
        for (unsigned start = 0U; start < 2U; ++start) {
            const auto catalog = std::make_shared<TableCatalog>(fixture.Config(fixture.root));
            assert(catalog->replication_group()->committed == entries.back().position);
            CommandEngine engine(EngineConfig{.require_auth = true, .users = ManagedUsers(fixture.root)}, catalog);
            SessionState admin;
            (void)Login(engine, admin, "admin", false);
            CheckBlock(engine, admin, "blocks", 91);
            assert(ReadTableNamespace(fixture.root / "tables") == ReadTableNamespace(tables));
            assert(!std::filesystem::exists(guard) && !std::filesystem::exists(stage));
            assert(std::filesystem::is_empty(StagedTrees(fixture.root)));
        }
        std::ostringstream report;
        assert(VerifyDataDirectory(fixture.root, report).errors == 0U);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 3 && std::string_view(argv[1]) == "--startup-child") {
        CatalogConfig config;
        config.data_dir = argv[2];
        TableCatalog catalog(std::move(config));
        return 0;
    }
    if (argc == 4 && std::string_view(argv[1]) == "--apply-child") {
        txn_test::ScopedEnv failpoint(argv[3], "1");
        CatalogConfig config;
        config.data_dir = argv[2];
        TableCatalog catalog(std::move(config));
        return 3;
    }
    if (argc == 4 && std::string_view(argv[1]) == "--log-child") {
        const std::filesystem::path root(argv[2]);
        const ProcessLock lock(root);
        const auto manifest = *ReadDataDirManifest(root);
        auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
        const std::array replacement{DirectoryLogEntry{{2U, 2U}, {21U}}};
        txn_test::ScopedEnv failpoint(argv[3], "1");
        (void)log.Append({1U, 1U}, replacement, 2U);
        return 3;
    }
    if (argc == 4 && std::string_view(argv[1]) == "--term-vote-child") {
        const std::filesystem::path root(argv[2]);
        const ProcessLock writer(root);
        const ProcessLock serving(root, ProcessLock::Mode::kServingManaged);
        auto admitted = *ReadDataDirManifest(root);
        txn_test::ScopedEnv failpoint(argv[3], "1");
        PersistReplicationTermVote(root, admitted, {8U, Id("b")});
        return 3;
    }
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
        ReplicationTermVoteCrashBoundaries(argv[0]);
        LogCrashBoundaries(argv[0]);
        CatalogCompactionAndSuffixReplay(argv[0]);
        CatalogApplyCrashBoundaries(argv[0]);
        TableReplayCrashBoundaries(argv[0]);
        return 0;
    }
    assert(argc == 1);
    BootstrapAndPeerAdmission();
    BootstrapConvertedSharedTable();
    BootstrapRefusals();
    BootstrapComments();
    RestartRejectsOlderWal();
    StreamedGenesisInventory();
    ArchivedGenesisIsCheckedOffline();
    OrphanedLogFencesWrites();
    MembershipCodec();
    RejectLegacyLogVersion();
    InterruptedBootstrapFencesAppend();
    LogSyncErrorFencesInstance();
    LogPrefixReconciliation();
    StartupReplaysTableNamespaces();
    StagedTreeResumes();
    StagedTreeReusesFiles();
    TableEntryRefusals();
    StartupCatalogReplay();
    SnapshotPayloadCountsTowardCompaction();
    AppendCompactsVerifiedCut();
    BootstrapSettlesCatalogBaseline();
    ReplayLegacyCatalogBaseline();
    StartupRefusesDiscontinuousCatalogReplay();
    StartupRefusesInvalidCatalogHistory();
    StartupRefusesReplayWithoutCatalogRevision();
    StartupRefusesAppliedPositionWithoutLog();
    StartupRefusesAppliedPositionBeyondCommit();
    StartupRefusesApplyDecisionWithoutLog();
    CopySeedToAnotherHost();
    BootstrapRefusesUngrouped();
    ReplicationTermVoteStorage();
    AdoptedTermReclaimsManifestTemporary();
    RestartConfirmsTermAndVoteBeforeAdmission();
    AFullManifestTakesEveryVote();
}
