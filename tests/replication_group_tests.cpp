// The directory of a member of a replication group: how it is made, its manifest,
// its log and its applied record, the term and the vote, the table trees that a
// transfer stages, and how it admits its peers.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "child_process.hpp"
#include "checkpoint.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_activation_records.hpp"
#include "cql.hpp"
#include "crypto.hpp"
#include "process_lock.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_directory_log.hpp"
#include "replication_election.hpp"
#include "replication_genesis.hpp"
#include "replication_group.hpp"
#include "replication_peer_secret.hpp"
#include "replication_snapshot.hpp"
#include "replication_test_members.hpp"
#include "replication_tree.hpp"
#include "replication_writes.hpp"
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
using chunkdb::replication_test::kTestGroupId;
using chunkdb::replication_test::MakeTestMember;
using chunkdb::replication_test::SettleTestSeed;
using chunkdb::replication_test::TestMember;
using chunkdb::replication_test::TestMembers;
using Parameters = std::vector<std::optional<std::string>>;

constexpr std::string_view kGroup = chunkdb::replication_test::kTestGroup;
constexpr const char* kEndpoint = "chunks://a.example:4242/";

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
    // A stopped standalone directory with two users.
    std::filesystem::path root = temp.path() / "seed";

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
        if (!populated) return;
        assert(Run(engine, session, "CREATE TABLE blocks (n u8) CHUNK 2 x 2") == "+OK\r\n");
        assert(Run(engine, session, "SET BLOCK 0 0 IN blocks n = 42").front() == ':');
        assert(Run(engine, session, "GET BLOCK 0 0 FROM blocks").find(":42\r\n") != std::string::npos);
        assert(Run(engine, session, "FLUSH WAL") == "+OK\r\n");
    }

    // Makes the directory a group of its own.
    void Found() const { SealReplicationGroup(root, "a", kEndpoint); }

    static CatalogConfig Standalone(const std::filesystem::path& path) {
        CatalogConfig config;
        config.data_dir = path;
        return config;
    }
    static CatalogConfig Member(const std::filesystem::path& path) {
        auto config = Standalone(path);
        config.replication = std::make_shared<const ReplicationOptions>();
        return config;
    }
};

ReplicationMembership Founder(std::string_view name = "a") {
    ReplicationMembership membership;
    membership.group = kTestGroupId;
    membership.genesis.fill(7U);
    membership.identity = Id(name);
    membership.local_member = name;
    membership.endpoint = "chunks://" + membership.local_member + ".example:4242/";
    return membership;
}

ReplicationMembership MembershipAt(const std::filesystem::path& root) {
    return ReadDataDirManifest(root).value().replication_membership.value();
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
    return Hello(TestMember(name), genesis, group);
}

std::string Run(CommandEngine& engine, SessionState& session, const PeerHello& hello) {
    return Run(engine, session, hello.line, hello.parameters);
}

// The state of an interrupted creation: decided, and not published yet.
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

std::vector<std::uint8_t> ReadTestFile(const std::filesystem::path& path) {
    return ReadOptionalRegularFile(path, 1024U * 1024U, "test artifact").value();
}

// Changes one byte before the checksum at the end, which stays valid.
std::vector<std::uint8_t> Altered(std::vector<std::uint8_t> bytes, std::size_t offset) {
    bytes[offset] ^= 1U;
    bytes.resize(bytes.size() - 4U);
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

// What a member that does not lead refuses, and why.
void AssertNoWrites(CommandEngine& engine, SessionState& session) {
    for (const auto* statement : {"SET BLOCK 0 0 IN blocks n = 43", "DROP TABLE blocks",
            "CREATE TABLE other (n u8) CHUNK 2 x 2", "DROP USER observer", "CREATE SLOT 'test' ON blocks",
            "ENABLE FEATURE 'secondary_indexes'"})
        assert(Run(engine, session, statement).find("not_leader") != std::string::npos);
    assert(Run(engine, session, "PROMOTE TABLE blocks").find("replication_fenced") != std::string::npos);
    assert(Run(engine, session, "APPLY CATALOG $1", {std::string("invalid payload")}).find("replication_fenced") !=
        std::string::npos);
}

void CopySeedToAnotherHost() {
    Fixture fixture;
    const auto lock = fixture.root / ".chunkdb.lock";
    const auto writer = lock / "writer.meta";
    std::ifstream input(writer);
    std::stringstream text;
    text << input.rdbuf();
    input.close();
    const auto original = text.str();
    assert(original.find("host=") != std::string::npos);
    const std::string foreign = "host=remote-" + original.substr(original.find("host=") + 5U);
    std::ofstream(writer, std::ios::binary | std::ios::trunc) << foreign;
    const auto copied = fixture.temp.path() / "copied";
    std::filesystem::copy(fixture.root, copied, std::filesystem::copy_options::recursive);
    Reject([&] { SealReplicationGroup(copied, "a", kEndpoint); }, "writer metadata must be cleared");
    assert((ReadDataDirManifest(copied)->features.incompat & kFeatureQuorumFailover) == 0U);

    const auto clean = fixture.temp.path() / "clean-copy";
    std::filesystem::create_directory(clean);
    for (const auto& entry : std::filesystem::directory_iterator(fixture.root)) {
        if (entry.path() != lock)
            std::filesystem::copy(entry.path(), clean / entry.path().filename(), std::filesystem::copy_options::recursive);
    }
    assert(!std::filesystem::exists(clean / ".chunkdb.lock"));
    SealReplicationGroup(clean, "a", kEndpoint);
    TableCatalog member(Fixture::Member(clean));
    assert(member.replication_group()->membership.local_member == "a");
    std::ifstream unchanged(writer);
    std::stringstream after;
    after << unchanged.rdbuf();
    assert(after.str() == foreign);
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
        assert(Run(engine, accepted, peer).starts_with("%14\r\n"));
        assert(entered && submitted.decision_entered() && accepted.replication_peer);
        now += std::chrono::milliseconds(1);
        assert(!submitted.RequestStop(StatementStopReason::kCancelled));
        assert(!submitted.RequestStop(StatementStopReason::kTimeout));
        assert(!submitted.Complete());
    }
}

// The admission of peers by a member that follows nobody yet, and what it answers
// to users meanwhile.
void PeerAdmission() {
    Fixture fixture;
    const auto genesis = SettleTestSeed(fixture.root);
    const auto hex = ReplicationDigestHex(genesis);
    const auto members = TestMembers({TestMember("a"), TestMember("b"), TestMember("c")});
    const auto other = fixture.temp.path() / "other";
    std::filesystem::copy(fixture.root, other, std::filesystem::copy_options::recursive);
    MakeTestMember(fixture.root, genesis, members, "a");
    MakeTestMember(other, genesis, members, "b");
    {
        const auto second = std::make_shared<TableCatalog>(Fixture::Member(other));
        const auto catalog = std::make_shared<TableCatalog>(Fixture::Member(fixture.root));
        const auto* group = catalog->replication_group();
        assert(group && group->membership.local_member == "a" && group->membership.genesis == genesis);
        assert(second->replication_group()->membership.local_member == "b");
        assert(*group->election->Status().members == *second->replication_group()->election->Status().members);
        auto independent = Fixture::Standalone(fixture.root);
        independent.access_mode = AccessMode::kReadOnly;
        Reject([&] { TableCatalog refused(independent); }, "replication serving lease is held");
        auto users = std::make_shared<UserRegistry>(fixture.root, std::nullopt, std::array<std::uint8_t, 32>{});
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
        assert(show.starts_with("%27\r\n") && show.find(hex) != std::string::npos &&
            show.find("$19\r\nconfiguration_index\r\n:1\r\n") != std::string::npos);
        // The users of this directory have no random secret, so nobody gets digests that
        // anybody could test guesses with.
        assert(show.find("peer_secret_digests") == std::string::npos);
        assert(show.find("$6\r\nvoters\r\n*3\r\n%3\r\n$9\r\nmember_id\r\n$1\r\na\r\n") != std::string::npos);
        assert(show.find("$9\r\nmember_id\r\n$1\r\nb\r\n$8\r\nidentity\r\n$32\r\n" + StoreIdHex(Id("b")) +
            "\r\n$8\r\nendpoint\r\n$24\r\nchunks://b.example:4242/\r\n") != std::string::npos);
        // Every group has the same mode, so no field names it.
        for (const auto* gone : {"peer_user", "roster_digest", "$4\r\nmode\r\n", "sync_writes", "elections_fenced"})
            assert(show.find(gone) == std::string::npos && hello.find(gone) == std::string::npos);
        assert(show.find("$13\r\nwrites_fenced\r\n#t\r\n") != std::string::npos);
        assert(show.find("$4\r\nterm\r\n:1\r\n") != std::string::npos);
        assert(show.find("$11\r\ncommit_term\r\n:1\r\n") != std::string::npos);
        assert(show.find("$12\r\ncommit_index\r\n:1\r\n") != std::string::npos);
        AssertNoWrites(engine, admin);
        assert(Run(engine, admin, "GET BLOCK 0 0 FROM blocks").find(":42\r\n") != std::string::npos);

        const auto peer = Hello("b", hex);
        SessionState foreign;
        (void)Login(engine, foreign, "observer", true);
        assert(Run(engine, foreign, "SHOW REPLICATION GROUP") == show);
        assert(Run(engine, foreign, peer).find("peer_required") != std::string::npos);
        SessionState live;
        LoginPeer(engine, live);
        assert(Run(engine, live, "SHOW REPLICATION GROUP").find("peer_connection") != std::string::npos);
        // The group dials the endpoint that it knows.
        auto moved = TestMember("b");
        moved.endpoint = "chunks://elsewhere.example:4242/";
        auto borrowed = Hello("b", hex);
        borrowed.parameters = Hello("c", hex).parameters;
        auto cut = Hello("b", hex);
        cut.parameters.front()->pop_back();
        const std::vector<PeerHello> refusals{
            Hello("b", hex, std::string(32U, 'f')), Hello("b", std::string(64U, 'f')),
            Hello(moved, hex), borrowed, cut, Hello("a", hex)};
        for (const auto& refused : refusals)
            assert(Run(engine, live, refused).find("peer_mismatch") != std::string::npos);
        // The log has the index of its admission, and does not name it.
        assert(Run(engine, live, Hello("missing", hex)).find("member_removed") != std::string::npos);
        assert(!live.replication_peer);
        const auto reply = Run(engine, live, peer);
        assert(reply.starts_with("%14\r\n") && reply.find("$9\r\nmember_id\r\n$1\r\na\r\n") != std::string::npos);
        // The log has no statement of its own, and only a leader serves its
        // directory.
        for (const auto* removed : {"REPLICATION FETCH 0 0", "REPLICATION FETCH 0 0 OFFSET 0"})
            assert(Run(engine, live, removed).starts_with("-ERR SYNTAX"));
        assert(Run(engine, live, "REPLICATION FETCH SNAPSHOT 0 0").find("replication_fenced") != std::string::npos);
        assert(Run(engine, live, "REPLICATION FETCH TREE '" + std::string(64U, '0') + "'").find("no_tree") !=
            std::string::npos);
        assert(Run(engine, live, "PING") == "+PONG\r\n");
        assert(Run(engine, live, "SHOW REPLICATION GROUP").find("peer_connection") != std::string::npos);
        assert(Run(engine, live, peer).find("duplicate_peer") != std::string::npos);
        // The first connection can be dead without a word, so a second one is
        // no duplicate.
        PeerDecision(engine, peer);
    }
    const auto disk = *ReadDataDirManifest(fixture.root);
    const auto check_restart = [&] {
        TableCatalog restarted(Fixture::Member(fixture.root));
        assert(restarted.replication_group()->membership == disk.replication_membership);
    };
    check_restart();
    Reject([&] { TableCatalog refused(Fixture::Standalone(fixture.root)); }, "belongs to a member of a replication group");
    auto unlocked = Fixture::Member(fixture.root);
    unlocked.allow_multiple_processes = true;
    Reject([&] { TableCatalog refused(unlocked); }, "exclusive writer lock");
    auto read_only = Fixture::Standalone(fixture.root);
    read_only.access_mode = AccessMode::kReadOnly;
    Reject([&] { TableCatalog refused(read_only); }, "exclusive writer lock");
    check_restart();

    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto saved_log = ReadTestFile(log_path);
    assert(ReadDataDirManifest(other)->data_dir_id == disk.data_dir_id);
    AtomicWrite(log_path, ReadTestFile(other / kReplicationDirectoryLogName), true, true);
    Reject([&] { TableCatalog damaged(Fixture::Member(fixture.root)); }, "another directory or membership");
    auto corrupt = saved_log;
    corrupt.back() ^= 1U;
    AtomicWrite(log_path, corrupt, true, true);
    Reject([&] { TableCatalog damaged(Fixture::Member(fixture.root)); }, "checksum mismatch");
    assert(std::filesystem::remove(log_path));
    Reject([&] { TableCatalog damaged(Fixture::Member(fixture.root)); }, "applied position requires a committed directory log");
    std::ostringstream output;
    assert(VerifyDataDirectory(fixture.root, output).errors != 0U);
    assert(output.str().find("replication_log_invalid") != std::string::npos);
    AtomicWrite(log_path, saved_log, true, true);
    check_restart();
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
    auto other = genesis;
    other.front() ^= 1U;
    Reject([&] { (void)ReplicationGenesis::Seal(fixture.root, manifest, false, other, {}); },
        "differs from the sealed genesis cut");
    const auto digest = ReplicationGenesis::Seal(fixture.root, manifest, false, genesis, {});
    const auto path = fixture.root / kReplicationInventoryName;
    auto bytes = ReadTestFile(path);
    assert(bytes.size() > 65536U && crypto::Sha256Of(bytes) == digest);
    assert(ReplicationGenesis::ReadTables(path, digest).version_floor == 0U);
    auto wrong_digest = digest;
    wrong_digest.back() ^= 1U;
    Reject([&] { (void)ReplicationGenesis::ReadTables(path, wrong_digest); },
        "inventory digest differs from the directory log");
    bytes.pop_back();
    AtomicWrite(path, bytes, true, true);
    Reject([&] { (void)ReplicationGenesis::ReadTables(path, digest); }, "truncated record");
}

void OrphanedLogFencesWrites() {
    Fixture fixture;
    const auto manifest_path = DataDirManifestPath(fixture.root);
    const auto standalone = ReadTestFile(manifest_path);
    fixture.Found();
    const auto member = ReadTestFile(manifest_path);
    const auto membership = MembershipAt(fixture.root);
    const auto refused = [&] {
        Reject([&] { TableCatalog orphan(Fixture::Standalone(fixture.root)); }, "no membership owner");
        Reject([&] { RequireStandaloneMutation(fixture.root); }, "no membership owner");
        Reject([&] { fixture.Found(); }, "no membership owner");
    };
    AtomicWrite(manifest_path, standalone, true, true);
    refused();
    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto log = ReadTestFile(log_path);
    const auto segments = fixture.root / kReplicationSegmentsName;
    const auto parked = fixture.temp.path() / "segments";
    assert(std::filesystem::remove(log_path));
    std::filesystem::rename(segments, parked);
    // The inventory alone says it too.
    refused();
    AtomicWrite(manifest_path, member, true, true);
    AtomicWrite(log_path, log, true, true);
    std::filesystem::rename(parked, segments);
    TableCatalog restored(Fixture::Member(fixture.root));
    assert(restored.replication_group()->membership == membership);
}

// Option 3 of the root manifest, version 6.
void MembershipCodec() {
    const auto membership = Founder("b");
    const ReplicationTermVote voted{7U, Id("c")};
    const auto encoded = EncodeReplicationMembership(membership, voted);
    ReplicationTermVote state;
    assert(DecodeReplicationMembership(encoded, &state) == membership && state == voted);
    assert(EncodeReplicationMembership(membership).size() == encoded.size());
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

    // A later version adds a section. An optional one survives every rewrite.
    const auto at = 92U + membership.local_member.size() + membership.endpoint.size();
    const auto with_section = [&](std::uint8_t type, std::uint8_t flags) {
        auto bytes = encoded;
        const auto length = static_cast<std::uint16_t>(ReadLe16(bytes, at) + 9U);
        bytes[at] = static_cast<std::uint8_t>(length & 0xffU);
        bytes[at + 1U] = static_cast<std::uint8_t>(length >> 8U);
        bytes.insert(bytes.end(), {type, 0U, flags, 0U, 1U, 0U, 0U, 0U, 42U});
        return bytes;
    };
    const auto extended = with_section(9U, 0U);
    const auto kept = DecodeReplicationMembership(extended, &state);
    assert(kept.unknown.size() == 9U && EncodeReplicationMembership(kept, state) == extended);
    refuse(with_section(9U, 1U), "unknown required membership section");
    // A development build put its bootstrap file into the first section.
    refuse(with_section(1U, 1U), "create the group again with --replication-create");

    // The only founder is the member itself, and a joined member knows nobody
    // before its first directory.
    const auto founding = FoundingMembers(membership);
    assert(founding.index == 1U && founding.members == std::vector<MemberRecord>{TestMember("b")});
    auto joined = membership;
    joined.joined = true;
    Reject([&] { (void)EncodeReplicationMembership(joined, voted); }, "the index of its admission");
    joined.admitted = 9U;
    Reject([&] { (void)EncodeReplicationMembership(joined, voted); }, "endpoint");
    joined.admitted_by = kEndpoint;
    assert(DecodeReplicationMembership(EncodeReplicationMembership(joined, voted), nullptr) == joined);
    assert(FoundingMembers(joined).members.empty() && FoundingMembers(joined).index == 0U);

    // The digest names the group and this member, however it came there.
    joined.joined = false;
    Reject([&] { (void)EncodeReplicationMembership(joined, voted); }, "a founder has none");
    joined.admitted = 0U;
    Reject([&] { (void)EncodeReplicationMembership(joined, voted); }, "a founder has none");
    joined.joined = true;
    assert(ReplicationMemberDigest(joined) == ReplicationMemberDigest(membership));
    assert(ReplicationMemberDigest(Founder("c")) != ReplicationMemberDigest(membership));
}

// Development builds had other layouts of this file. None was released.
void RejectOlderLogVersions() {
    Fixture fixture;
    fixture.Found();
    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto current = ReadTestFile(log_path);
    for (std::uint8_t version = 1U; version < current[4U]; ++version) {
        auto older = current;
        older[4U] = version;
        older.resize(older.size() - 4U);
        WriteLe32(older, Crc32(older));
        AtomicWrite(log_path, older, true, true);
        Reject([&] { TableCatalog member(Fixture::Member(fixture.root)); }, "unknown log version; create the group again");
        assert(ReadTestFile(log_path) == older);
    }
}

ReplicationDirectoryLog OpenLog(const std::filesystem::path& root) {
    auto log = ReplicationDirectoryLog::Read(root, *ReadDataDirManifest(root), std::nullopt).value();
    log.Confirm();
    return log;
}

void InterruptedCreationFencesAppend() {
    Fixture fixture;
    fixture.Found();
    const auto membership = MembershipAt(fixture.root);
    const auto undecided = WriteDecision(fixture.root, membership);
    {
        const ProcessLock lock(fixture.root);
        const auto path = fixture.root / kReplicationDirectoryLogName;
        const auto before = ReadTestFile(path);
        auto log = ReplicationDirectoryLog::Read(fixture.root, undecided, membership).value();
        log.Confirm();
        const std::array batch{DirectoryLogEntry{{1U, 1U}, {10U}}};
        Reject([&] { (void)log.Append({}, batch, 1U); }, "append requires a published membership");
        assert(log.last() == DirectoryLogPosition{} && log.committed() == 0U && ReadTestFile(path) == before);
    }
    Reject([&] { TableCatalog member(Fixture::Member(fixture.root)); }, "is not finished");
    // The rest of the creation asks for nothing.
    SealReplicationGroup(fixture.root, {}, {});
    TableCatalog member(Fixture::Member(fixture.root));
    assert(member.replication_group()->membership == membership);
}

void LogSyncErrorFencesInstance() {
    Fixture fixture;
    fixture.Found();
    const ProcessLock lock(fixture.root);
    const std::array old{DirectoryLogEntry{{1U, 1U}, {10U}}, DirectoryLogEntry{{1U, 2U}, {20U}}};
    const std::array successor{DirectoryLogEntry{{2U, 2U}, {21U}}};
    {
        auto log = OpenLog(fixture.root);
        assert(log.Append({}, old, 1U) == old.back().position);
        {
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_REPLICATION_LOG_SYNC_FAIL_ONCE", "1");
            Reject([&] { (void)log.Append(old.front().position, successor, 2U); }, "injected replication log sync failure");
        }
        const auto detail = "publication outcome is unknown";
        Reject([&] { (void)log.last(); }, detail);
        Reject([&] { (void)log.committed(); }, detail);
        Reject([&] { (void)log.entries(); }, detail);
        Reject([&] { (void)log.inventory_digest(); }, detail);
        Reject([&] { (void)log.Append(old.front().position, successor, 2U); }, detail);
    }
    const auto reopened = OpenLog(fixture.root);
    assert(reopened.last() == successor.front().position && reopened.committed() == 2U);
    assert(reopened.entries().size() == 2U && reopened.entries().front() == old.front());
    assert(reopened.entries().back() == successor.front());
}

void LogPrefixReconciliation() {
    Fixture fixture;
    fixture.Found();
    const std::array local{
        DirectoryLogEntry{{1U, 1U}, {10U}}, DirectoryLogEntry{{1U, 2U}, {20U}}, DirectoryLogEntry{{2U, 3U}, {30U}},
    };
    {
        const ProcessLock lock(fixture.root);
        auto log = OpenLog(fixture.root);
        assert(log.Append({}, local, 0U) == local.back().position);
        assert(!log.Append({9U, 1U}, {}, 3U));
        assert(log.committed() == 0U);
        assert(log.Append(local[0].position, {}, 3U) == local[0].position);
        assert(log.committed() == 1U && std::ranges::equal(log.entries(), local));
    }
    {
        const ProcessLock lock(fixture.root);
        auto log = OpenLog(fixture.root);
        // No batch had the commit index yet. The leader names it again.
        assert(log.committed() == 0U && std::ranges::equal(log.entries(), local));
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
        auto log = OpenLog(fixture.root);
        assert(log.committed() == 3U);
        assert((log.last() == DirectoryLogPosition{3U, 3U}));
        assert((log.entries().back().payload == std::vector<std::uint8_t>{31U}));
        const std::array later{DirectoryLogEntry{{3U, 4U}, {40U}}};
        assert(log.Append(log.last(), later, 4U) == later.front().position);
        assert(log.committed() == 4U);
    }
    // No member knows an entry of that kind.
    std::ostringstream report;
    assert(VerifyDataDirectory(fixture.root, report).errors != 0U);
    assert(report.str().find("replication_log_invalid") != std::string::npos);
}

// The applied record and the base prove the log, and the log the users file.
void TheAppliedRecordIsChecked() {
    Fixture fixture(false);
    const auto genesis = SettleTestSeed(fixture.root);
    MakeTestMember(fixture.root, genesis, TestMembers({TestMember("a"), TestMember("b")}), "a");
    const auto opens = [&] { TableCatalog member(Fixture::Member(fixture.root)); };
    opens();
    const auto applied_path = fixture.root / kReplicationAppliedName;
    const auto log_path = fixture.root / kReplicationDirectoryLogName;
    const auto applied = ReadTestFile(applied_path);
    const auto log = ReadTestFile(log_path);
    assert(applied.size() == 140U);
    constexpr std::size_t kIndexOffset = 96U;
    constexpr std::size_t kPrefixOffset = 104U;
    AtomicWrite(applied_path, Altered(applied, kPrefixOffset), true, true);
    Reject(opens, "applied position does not match the committed prefix");
    // Index 1 becomes 3, which the log does not have.
    auto later = applied;
    later[kIndexOffset] ^= 3U;
    AtomicWrite(applied_path, Altered(later, kIndexOffset), true, true);
    Reject(opens, "applied position is outside the committed prefix");
    assert(std::filesystem::remove(applied_path));
    Reject(opens, "snapshot requires an applied position");
    AtomicWrite(applied_path, applied, true, true);
    AtomicWrite(log_path, Altered(log, kPrefixOffset), true, true);
    Reject(opens, "applied position does not match the committed prefix");
    AtomicWrite(log_path, log, true, true);
    auto foreign = *ReadDataDirManifest(fixture.root);
    foreign.replication_membership->genesis.front() ^= 1U;
    Reject([&] { (void)ReplicationDirectoryLog::Read(fixture.root, foreign, std::nullopt); },
        "file belongs to another directory or membership");

    // Users that the log does not name cannot be adopted.
    const auto users_path = fixture.root / kUsersFileName;
    const auto image = ReadUsersFileImage(fixture.root).value();
    auto users = DecodeUsers(image);
    ApplyGrant(users.users.at("observer"), "blocks", Right::kRead, 0U, false);
    AtomicWrite(users_path, EncodeUsers(users), true, true);
    Reject(opens, "differs from the users of the replication log");
    std::ostringstream report;
    assert(VerifyDataDirectory(fixture.root, report).errors != 0U);
    AtomicWrite(users_path, image, true, true);
    opens();
    std::ostringstream clean;
    assert(VerifyDataDirectory(fixture.root, clean).errors == 0U);
}

// Only the next installation needs the inventory. A member without it is refused
// before that, by a start and by the verification.
void ADamagedInventoryIsRefused() {
    Fixture fixture;
    fixture.Found();
    const auto path = fixture.root / kReplicationInventoryName;
    const auto intact = ReadTestFile(path);
    auto damaged = intact;
    damaged.back() ^= 1U;
    for (const bool missing : {false, true}) {
        if (missing) assert(std::filesystem::remove(path));
        else AtomicWrite(path, damaged, true, true);
        Reject([&] { TableCatalog member(Fixture::Member(fixture.root)); },
            missing ? std::string_view(kReplicationInventoryName) : "inventory digest differs from the directory log");
        std::ostringstream report;
        assert(VerifyDataDirectory(fixture.root, report).errors != 0U);
        assert(report.str().find("replication_log_invalid") != std::string::npos);
        AtomicWrite(path, intact, true, true);
    }
    std::ostringstream report;
    assert(VerifyDataDirectory(fixture.root, report).errors == 0U);
    TableCatalog member(Fixture::Member(fixture.root));
}

std::filesystem::path StagedTrees(const std::filesystem::path& root) {
    return root / ".chunkdb.lock" / "replication.trees";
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

// A creation needs a finished revision of the catalog that can still grow.
void CreationSettlesTheCatalog() {
    // The first change of the catalog writes the record.
    {
        Fixture fixture;
        assert(std::filesystem::remove(fixture.root / kCatalogRevisionFileName));
        fixture.Found();
        assert(!ReadCatalogRevision(fixture.root).value().in_progress);
        TableCatalog member(Fixture::Member(fixture.root));
    }
    Fixture fixture;
    const auto before = ReadCatalogRevision(fixture.root).value();
    MarkCatalogRevision(fixture.root);
    assert(ReadCatalogRevision(fixture.root)->in_progress);
    fixture.Found();
    const auto settled = ReadCatalogRevision(fixture.root).value();
    assert(!settled.in_progress && settled.epoch == before.epoch && settled.revision == before.revision + 1U);
}

void AnApplyDecisionNeedsALog() {
    Fixture fixture(false);
    fixture.Found();
    // Only an unfinished creation can lack its log.
    (void)WriteDecision(fixture.root, MembershipAt(fixture.root));
    assert(std::filesystem::remove(fixture.root / kReplicationDirectoryLogName));
    AtomicWrite(fixture.root / kReplicationApplyName, {1U}, true, true);
    Reject([&] { SealReplicationGroup(fixture.root, {}, {}); }, "apply decision requires a committed directory log");
    std::ostringstream report;
    assert(VerifyDataDirectory(fixture.root, report).errors != 0U);
}

int Child(const std::filesystem::path& binary, std::vector<std::string> arguments, std::string* output = nullptr) {
    chunkdb::test::ChildProcess child(binary.string(), std::move(arguments));
    const auto code = child.Wait();
    if (output) *output = child.Output();
    else std::cerr << child.Output();
    return code;
}

std::uint64_t TermOf(const TableCatalog& catalog) { return catalog.replication_group()->election->Status().state.term; }

void ReplicationTermVoteStorage() {
    Fixture fixture;
    fixture.Found();
    const auto path = DataDirManifestPath(fixture.root);
    assert(ReadDataDirManifest(fixture.root)->replication_term_vote == ReplicationTermVote{});
    {
        const ProcessLock writer(fixture.root);
        const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
        auto admitted = *ReadDataDirManifest(fixture.root);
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
                assert(admitted.replication_term_vote == ReplicationTermVote{});
                parent_synced = true;
            });
            PersistReplicationTermVote(fixture.root, admitted, {7U, Id("b")});
            assert(parent_synced);
        }
        assert(DataDirVersionFloor(admitted) == floor);
        assert(DataDirVersionFloor(*ReadDataDirManifest(fixture.root)) == floor);
        const auto before = ReadTestFile(path);
        PersistReplicationTermVote(fixture.root, admitted, {7U, Id("b")});
        Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {7U, Id("c")}); }, "vote already recorded");
        Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {7U, {}}); }, "vote already recorded");
        Reject([&] { PersistReplicationTermVote(fixture.root, admitted, {6U, Id("b")}); }, "term cannot regress");
        assert(ReadTestFile(path) == before);
    }
    {
        TableCatalog member(Fixture::Member(fixture.root));
        assert(TermOf(member) == 7U);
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
        TableCatalog member(Fixture::Member(fixture.root));
        assert(TermOf(member) == 8U);
        assert((ReadDataDirManifest(fixture.root)->replication_term_vote == ReplicationTermVote{8U, Id("c")}));
    }
}

void AStartReclaimsManifestTemporaries() {
    Fixture fixture;
    fixture.Found();
    const auto path = DataDirManifestPath(fixture.root);
    // The interrupted process ID now belongs to a live process, this one.
    const auto stale = path.string() + ".tmp." + std::to_string(CurrentProcessIdValue()) + ".456.789.1";
    std::filesystem::copy_file(path, stale);
    { TableCatalog member(Fixture::Member(fixture.root)); }
    assert(!std::filesystem::exists(stale));
}

void RestartConfirmsTermAndVoteBeforeAdmission() {
    Fixture fixture;
    fixture.Found();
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
        Reject([&] { TableCatalog member(Fixture::Member(fixture.root)); }, "injected manifest confirmation error");
    }
    fail = Fail::kNone;
    file_synced = confirmed = false;
    TableCatalog member(Fixture::Member(fixture.root));
    assert(file_synced && confirmed && TermOf(member) == 8U);
}

// A vote always has its place in the root manifest, and a version floor too, so a
// directory that can found a group has room for all that follows.
void AFullManifestTakesEveryVote() {
    for (const bool fits : {true, false}) {
        Fixture fixture(false);
        auto seed = *ReadDataDirManifest(fixture.root);
        auto member = seed;
        member.features.incompat |= kFeatureQuorumFailover;
        member.replication_membership = Founder();
        member.replication_term_vote = ReplicationTermVote{};
        SetDataDirVersionFloor(&member, 1U);
        const auto unpadded_size = SerializeDataDirManifest(member).size();
        // Make an unknown TLV owned by a synthetic compatible extension.
        seed.features.compat |= 0x80000000U;
        const auto option_bytes = kDataDirManifestMaxSize - unpadded_size + (fits ? 0U : 1U);
        WriteLe16(seed.options, 0xffffU);
        WriteLe16(seed.options, static_cast<std::uint16_t>(option_bytes - 4U));
        seed.options.resize(seed.options.size() + option_bytes - 4U, 0x5aU);
        const auto path = DataDirManifestPath(fixture.root);
        AtomicWrite(path, SerializeDataDirManifest(seed), true, true);
        if (!fits) {
            Reject([&] { fixture.Found(); }, "options are too large");
            assert((ReadDataDirManifest(fixture.root)->features.incompat & kFeatureQuorumFailover) == 0U);
            continue;
        }
        fixture.Found();
        {
            const ProcessLock writer(fixture.root);
            const ProcessLock serving(fixture.root, ProcessLock::Mode::kServingManaged);
            auto admitted = *ReadDataDirManifest(fixture.root);
            SetDataDirVersionFloor(&admitted, 70U);
            AtomicWrite(path, SerializeDataDirManifest(admitted), true, true);
            assert(ReadTestFile(path).size() == kDataDirManifestMaxSize);
            PersistReplicationTermVote(fixture.root, admitted, {7U, Id("b")});
        }
        assert(ReadTestFile(path).size() == kDataDirManifestMaxSize);
        TableCatalog restarted(Fixture::Member(fixture.root));
        assert(TermOf(restarted) == 7U);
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
        fixture.Found();
        assert(Child(executable, {"--term-vote-child", fixture.root.string(), point.point}) == 86);
        {
            TableCatalog restarted(Fixture::Member(fixture.root));
            assert(TermOf(restarted) == (point.replaced ? 8U : 0U));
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
        PersistReplicationTermVote(fixture.root, admitted, {9U, {}});
        assert((admitted.replication_term_vote == ReplicationTermVote{9U, {}}));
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

void CreationRefusesUngrouped() {
    Fixture fixture(true, false);
    LegacyDirectOpen(fixture.root, true);
    Reject([&] { fixture.Found(); }, "a group requires commit_groups");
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

// A server from before the groups opens the directory until it is a member.
void OlderServersRefuseAMember() {
    Fixture fixture;
    LegacyOpen(fixture, true);
    std::filesystem::remove_all(fixture.temp.path() / "legacy");
    fixture.Found();
    LegacyOpen(fixture, false);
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
    verify("replication_recovery_pending", "finishes the creation", false);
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
    mismatch.replication_membership->local_member = "b";
    AtomicWrite(DataDirManifestPath(fixture.root), SerializeDataDirManifest(mismatch), true, true);
    verify("replication_pending_invalid", "differs from published membership", true);
    AtomicWrite(DataDirManifestPath(fixture.root), SerializeDataDirManifest(manifest), true, true);
}

// A decision beside the membership that it published, and one whose log is not
// there yet.
void ADecisionIsVerified() {
    Fixture fixture;
    fixture.Found();
    const auto published = *ReadDataDirManifest(fixture.root);
    (void)WriteDecision(fixture.root, published.replication_membership.value());
    AtomicWrite(DataDirManifestPath(fixture.root), SerializeDataDirManifest(published), true, true);
    VerifyPendingDecision(fixture, published);
    (void)WriteDecision(fixture.root, published.replication_membership.value());
    {
        // The log is there already, so the next start needs the inventory that it names.
        const auto inventory = fixture.root / kReplicationInventoryName;
        const auto intact = ReadTestFile(inventory);
        auto damaged = intact;
        damaged.back() ^= 1U;
        AtomicWrite(inventory, damaged, true, true);
        std::ostringstream report;
        assert(VerifyDataDirectory(fixture.root, report).errors != 0U);
        assert(report.str().find("inventory digest differs from the directory log") != std::string::npos);
        Reject([&] { SealReplicationGroup(fixture.root, {}, {}); }, "inventory digest differs from the directory log");
        AtomicWrite(inventory, intact, true, true);
    }
    std::filesystem::remove(fixture.root / kReplicationDirectoryLogName);
    std::filesystem::remove(fixture.root / kReplicationInventoryName);
    std::filesystem::remove_all(fixture.root / kReplicationSegmentsName);
    const auto extra = fixture.root / "chunkdb.changed-cut";
    AtomicWrite(extra, {1U}, true, true);
    std::ostringstream invalid;
    assert(VerifyDataDirectory(fixture.root, invalid).errors != 0U);
    assert(invalid.str().find("directory differs from the decided genesis") != std::string::npos);
    assert(invalid.str().find("replication_recovery_pending") == std::string::npos);
    Reject([&] { SealReplicationGroup(fixture.root, {}, {}); }, "differs from the sealed genesis");
    assert(std::filesystem::remove(extra));
    std::ostringstream valid;
    assert(VerifyDataDirectory(fixture.root, valid).errors == 0U);
    assert(valid.str().find("replication_recovery_pending") != std::string::npos);
    SealReplicationGroup(fixture.root, {}, {});
    assert(MembershipAt(fixture.root) == published.replication_membership);
}

// A new suffix that replaces an uncommitted one is there completely or not at all.
void LogCrashBoundaries(const std::filesystem::path& executable) {
    struct Boundary { const char* point; bool replaced; };
    const Boundary points[]{
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_TORN_BATCH_ONCE", false},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_BEFORE_SYNC_ONCE", true},
        {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_AFTER_SYNC_ONCE", true},
    };
    const std::array local{
        DirectoryLogEntry{{1U, 1U}, {10U}}, DirectoryLogEntry{{1U, 2U}, {20U}}, DirectoryLogEntry{{1U, 3U}, {30U}},
    };
    for (const auto& point : points) {
        Fixture fixture;
        fixture.Found();
        {
            const ProcessLock lock(fixture.root);
            auto log = OpenLog(fixture.root);
            assert(log.Append({}, local, 0U) == local.back().position);
        }
        assert(Child(executable, {"--log-child", fixture.root.string(), point.point}) == 86);
        const ProcessLock lock(fixture.root);
        const auto log = OpenLog(fixture.root);
        if (point.replaced) {
            assert(log.committed() == 2U && log.entries().size() == 2U);
            assert(log.entries().front() == local.front());
            assert((log.entries().back() == DirectoryLogEntry{{2U, 2U}, {21U}}));
        } else {
            assert(log.committed() == 0U && std::ranges::equal(log.entries(), local));
        }
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--log-child") {
        const std::filesystem::path root(argv[2]);
        const ProcessLock lock(root);
        auto log = OpenLog(root);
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
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        CreationRefusesUngrouped();
        OlderServersRefuseAMember();
        ReplicationTermVoteCrashBoundaries(argv[0]);
        LogCrashBoundaries(argv[0]);
        return 0;
    }
    assert(argc == 1);
    PeerAdmission();
    StreamedGenesisInventory();
    OrphanedLogFencesWrites();
    MembershipCodec();
    RejectOlderLogVersions();
    InterruptedCreationFencesAppend();
    LogSyncErrorFencesInstance();
    LogPrefixReconciliation();
    TheAppliedRecordIsChecked();
    ADamagedInventoryIsRefused();
    StagedTreeResumes();
    StagedTreeReusesFiles();
    CreationSettlesTheCatalog();
    AnApplyDecisionNeedsALog();
    ADecisionIsVerified();
    CopySeedToAnotherHost();
    CreationRefusesUngrouped();
    ReplicationTermVoteStorage();
    AStartReclaimsManifestTemporaries();
    RestartConfirmsTermAndVoteBeforeAdmission();
    AFullManifestTakesEveryVote();
}
