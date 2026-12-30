// The members of a replication group with synchronous writes: what the leader
// reports about them, what a log keeps of them, and what a directory copy
// carries besides them.

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "feature_flags.hpp"
#include "migrations_records.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_cluster.hpp"
#include "replication_directory_log.hpp"
#include "replication_election.hpp"
#include "replication_members.hpp"
#include "replication_receiver.hpp"
#include "replication_snapshot.hpp"
#include "replication_transfer.hpp"
#include "server_socket.hpp"
#include "store_manifest.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;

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

// A write and what follows it reach B and are applied everywhere.
void Settle(const Cluster& group) {
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    // The next receipts report what the last ones let the members apply.
    (void)group.Deliver(0U, 1U);
    (void)group.Deliver(0U, 2U);
}

void TheLeaderReportsWhoMayFail() {
    Cluster group;
    group.Elect(0U, 1U);
    // C has confirmed nothing in this term.
    assert(group[0].Status().failures_tolerated == 0U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
    Settle(group);
    const auto status = group[0].Status();
    assert(status.failures_tolerated == 1U && status.peers.size() == 2U);
    for (std::size_t i = 0U; i < 2U; ++i) {
        const auto& peer = status.peers[i];
        assert(peer.member == group.names[i + 1U] && peer.identity == Id(peer.member) && peer.connected);
        assert(peer.matched == status.last.index && peer.applied == group.Writes(i + 1U).Applied());
        assert(peer.applied == status.committed.index && !peer.needs_snapshot);
    }
    const auto show = s.Run("SHOW REPLICATION GROUP");
    ExpectPart(show, "$18\r\nfailures_tolerated\r\n:1\r\n");
    ExpectPart(show, "$8\r\nprogress\r\n*2\r\n%6\r\n$9\r\nmember_id\r\n$1\r\nb\r\n$8\r\nidentity\r\n$32\r\n" +
        StoreIdHex(Id("b")) + "\r\n$9\r\nconnected\r\n#t\r\n");
    Session follower(group.catalogs[1]);
    const auto other = follower.Run("SHOW REPLICATION GROUP");
    ExpectPart(other, "$8\r\nprogress\r\n*0\r\n");
    assert(other.find("failures_tolerated") == std::string::npos && !group[1].Status().failures_tolerated);

    // Without C both others are needed.
    group[0].SetPeerInstance(Id("c"), {});
    const auto lost = group[0].Status();
    assert(lost.failures_tolerated == 0U && !lost.peers.at(1U).connected && lost.peers.at(0U).connected);
    group[0].SetPeerInstance(Id("c"), group[2].instance, true);
    Settle(group);
    assert(group[0].Status().failures_tolerated == 1U);
    // During a joint change the smaller set of voters decides.
    assert(group[0].Propose(group[0].Status().state.term, false, "c").refusal.empty());
    assert(group[0].Status().failures_tolerated == 0U);
}

// The index of the last change stays when its entry leaves the log.
void ACompactedLogKeepsTheConfigurationIndex() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session s(group.catalogs[0]);
    const auto term = group[0].Status().state.term;
    const auto change = group[0].Propose(term, false, "c");
    assert(change.refusal.empty());
    for (unsigned int i = 0U; i < 6U; ++i) {
        (void)group[0].SyncLog();
        (void)group.Deliver(0U, 1U);
        (void)group.Writes(0U).Step();
    }
    assert(group[0].Result(change, false).empty());
    const auto members = *group[0].Status().members;
    assert(members.index == change.index + 1U && Everyone(members) == 3U);
    for (const auto* line : {"SET BLOCK 0 0 IN t n = 5", "SET BLOCK 0 0 IN t n = 6"})
        (void)Revision(group.Write(0U, 1U, s, line));
    group.Writes(0U).MakeAppliedDurable();
    s.Close();
    group.catalogs[0].reset();
    const auto root = group.Path(0U);
    {
        const auto log = ReplicationDirectoryLog::Read(root, ReadDataDirManifest(root).value(), std::nullopt).value();
        assert(log.base_covers_writes() && log.snapshot().entry.position.index > members.index);
        assert(DecodeMembersEntry(log.snapshot().entry).members == members);
    }
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
    group.Open(0U);
    assert(*group[0].Status().members == members && !group[0].Member(Id("c")));
}

// An election record that fits the catalog of the directory.
DirectoryLogEntry Record(const std::filesystem::path& root, DirectoryLogPosition position, MembersEntry::Kind kind,
    const GroupMembers& members) {
    MembersEntry record;
    record.kind = kind;
    record.users = crypto::Sha256Of(ReadUsersFileImage(root).value());
    record.catalog = crypto::Sha256Of(EncodeCatalogRevision(ReadCatalogRevision(root).value()));
    record.members = members;
    return {position, EncodeMembersEntry(record)};
}

// Adds one entry at the end of the closed log of a member.
void AppendRecord(const std::filesystem::path& root, MembersEntry::Kind kind, const GroupMembers& members) {
    auto log = ReplicationDirectoryLog::Read(root, ReadDataDirManifest(root).value(), std::nullopt).value();
    log.Confirm();
    log.Stage(Record(root, {log.last().term, log.last().index + 1U}, kind, members));
    const auto batch = log.EncodePending();
    log.Write(batch);
    log.FinishPending(batch, true);
}

// Offline verification follows the members through every retained record.
void VerificationFollowsTheMembers() {
    Cluster group(1U);
    group.now = std::max(group.now, group[0].Status().deadline);
    group[0].Tick();
    while (group[0].SyncLog()) {}
    while (group.Writes(0U).Step()) {}
    auto members = *group[0].Status().members;
    const auto last = group[0].Status().last.index;
    assert(members.index == 1U && last == 1U);
    group.catalogs[0].reset();
    const auto root = group.Path(0U);
    MemberRecord joiner;
    joiner.identity.fill(0xffU);
    joiner.admitted = members.index = last + 1U;
    joiner.name = "b";
    joiner.endpoint = "chunks://b.example:4242/";
    members.members.push_back(joiner);
    AppendRecord(root, MembersEntry::Kind::kLearners, members);
    std::ostringstream valid;
    if (VerifyDataDirectory(root, valid).errors != 0U) Expect(valid.str(), "a clean directory");
    group.Open(0U);
    const auto peers = group[0].Peers().members;
    assert(peers.size() == 1U && peers.front().record == joiner);
    group.catalogs[0].reset();

    // Each record is valid by itself, but this one skips the joint change.
    members.index = last + 2U;
    members.members.back().voter = true;
    AppendRecord(root, MembersEntry::Kind::kFinal, members);
    std::ostringstream invalid;
    assert(VerifyDataDirectory(root, invalid).errors != 0U);
    ExpectPart(invalid.str(), "replication_log_invalid");
    ExpectPart(invalid.str(), "a final record does not finish the joint change");
    Refused("a final record does not finish the joint change", [&] { group.Open(0U); });
}

// The bootstrap file of C gives D a vote, that of the others does not. The
// first entries are gone from the log of A, so only the base can show it.
void ADifferentBootstrapFileIsReported() {
    Cluster group(4U, 1U);
    const auto roster = group.temp.path() / "roster";
    std::string text;
    {
        std::ifstream in(roster);
        std::ostringstream all;
        all << in.rdbuf();
        text = all.str();
    }
    const auto line = text.find("learner d ");
    assert(line != std::string::npos);
    text.replace(line, 7U, "voter");
    {
        std::ofstream out(roster);
        out << text;
        out.close();
        assert(out);
    }
    group.catalogs[2].reset();
    std::filesystem::remove_all(group.Path(2U));
    std::filesystem::copy(group.temp.path() / "seed", group.Path(2U), std::filesystem::copy_options::recursive);
    group.Open(2U, true);
    assert(Voters(*group[2].Status().members) == 15U && Voters(*group[0].Status().members) == 7U);

    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
    group.CatchUp(0U, 1U);
    group.Writes(0U).MakeAppliedDurable();
    Refused("the bootstrap files differ", [&] {
        for (unsigned int i = 0U; i < 3U; ++i) (void)group.Deliver(0U, 2U);
    });
    const auto status = group[2].Status();
    assert(status.enabled && status.last.index == 0U && !group[2].WantedDirectory());
    // D agrees with A and gets the offer.
    for (unsigned int i = 0U; i < 3U && !group[3].WantedDirectory(); ++i) (void)group.Deliver(0U, 3U);
    assert(group[3].WantedDirectory()->leader == Id("a"));
}

// An endpoint that only shows who dials it. It ends each connection at once,
// and then the caller dials again.
class Endpoint {
  public:
    Endpoint() : socket_(Listen()) {
        std::string error;
        if (!server_detail::SetSocketNonBlocking(socket_, true, &error)) Expect(error, "a nonblocking listener");
    }
    ~Endpoint() { server_detail::CloseSocket(socket_); }
    Endpoint(const Endpoint&) = delete;
    Endpoint& operator=(const Endpoint&) = delete;

    [[nodiscard]] std::string Uri() const {
        return "chunks://127.0.0.1:" + std::to_string(server_detail::ListenSocketPort(socket_)) + "/";
    }
    // Takes a connection that waits already.
    bool Take() {
        const auto peer = ::accept(socket_, nullptr, nullptr);
        if (peer == server_detail::kInvalidSocket) return false;
        server_detail::CloseSocket(peer);
        return true;
    }
    void Await(unsigned int connections = 1U) {
        const auto until = std::chrono::steady_clock::now() + 60s;
        while (connections != 0U) {
            int error = 0;
            (void)server_detail::WaitForSocketReady(socket_, true, false, 100ms, &error);
            if (Take()) --connections;
            else if (std::chrono::steady_clock::now() >= until) Expect("no connection to " + Uri(), "a connection");
        }
    }

  private:
    static server_detail::SocketHandle Listen() {
#ifdef _WIN32
        static const int started = [] { WSADATA data{}; return WSAStartup(MAKEWORD(2, 2), &data); }();
        assert(started == 0);
#endif
        return server_detail::CreateListenSocket("127.0.0.1", 0U);
    }

    server_detail::SocketHandle socket_;
};

// The threads of a running server dial whom the log names, at the endpoint
// that it names, and nobody else.
void ConnectionsFollowTheLog() {
    std::array<Endpoint, 3U> founders;
    Endpoint first;
    Endpoint second;
    Endpoint third;
    Endpoint fourth;
    Cluster group(3U, 0U, {}, {founders[0].Uri(), founders[1].Uri(), founders[2].Uri()});
    group.Elect(0U, 1U);
    auto& member = group[1];
    const auto root = group.Path(1U);
    const auto members = *member.Status().members;
    auto request = group[0].Request(Id("b")).value();
    assert(request.entries.empty() && !request.snapshot && request.previous == member.Status().last);
    assert(request.previous.index == 1U && request.previous.term == 1U && members.index == 1U);
    const auto start = request;

    const auto secret = group.temp.path() / "secret";
    {
        std::ofstream out(secret);
        out << "a-secret-of-this-group\n";
        out.close();
        assert(out);
    }
    std::filesystem::permissions(secret, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    // A missing file of certificates ends each connection before its login.
    const ReplicationPeerCredentials credentials{
        std::make_shared<const PeerSecret>(secret.string()), (group.temp.path() / "no-certificates").string()};
    const auto workers = StartElectionWorkers(group.Group(1U), credentials, root,
        [](const ElectionDirectory&, ReceivedSnapshot&, const ReplicationTreeStager&) {});
    founders[0].Await();
    founders[2].Await();

    const auto append = [&](std::size_t leader, std::vector<DirectoryLogEntry> entries) {
        const auto sender = Id(group.names[leader]);
        const auto& instance = group[leader].instance;
        request.term = entries.back().position.term;
        request.entries = std::move(entries);
        // A thread that fails to log in forgets the instance of that peer, so
        // B can refuse a message right after this names it.
        bool accepted = false;
        for (unsigned int i = 0U; i < 1000U && !accepted; ++i) {
            member.SetPeerInstance(sender, instance, true);
            accepted = member.Receive(sender, instance, request).accepted;
        }
        assert(accepted);
        for (const auto& entry : request.entries) {
            request.prefix = ExtendDirectoryLogPrefix(request.prefix, entry);
            request.previous = entry.position;
        }
    };
    // The founders and one learner, which the entry at this index adds.
    const auto with = [&](std::uint64_t index, std::uint8_t identity, const Endpoint& endpoint) {
        MemberRecord learner;
        learner.identity.fill(0xffU);
        learner.identity.back() = identity;
        learner.admitted = index;
        learner.name = "e";
        learner.endpoint = endpoint.Uri();
        auto next = members;
        next.index = index;
        next.members.push_back(std::move(learner));
        return next;
    };
    const auto learners = MembersEntry::Kind::kLearners;
    std::vector<DirectoryLogEntry> entries;
    entries.push_back(Record(root, {1U, 2U}, learners, with(2U, 1U, first)));
    append(0U, std::move(entries));
    first.Await();

    // C leads now and replaces that entry. One batch takes the learner out and
    // adds it at another endpoint, so no thread sees the state between them.
    request = start;
    entries.clear();
    entries.push_back(Record(root, {2U, 2U}, MembersEntry::Kind::kTermStart, members));
    entries.push_back(Record(root, {2U, 3U}, learners, with(3U, 1U, second)));
    append(2U, std::move(entries));
    second.Await();
    // The old threads ended before the new ones started. While those dial
    // again and again, nobody dials the old endpoint.
    while (first.Take()) {}
    second.Await(5U);
    assert(!first.Take());

    // Another member takes the place of the learner.
    entries.clear();
    entries.push_back(Record(root, {2U, 4U}, learners, with(4U, 2U, third)));
    append(2U, std::move(entries));
    third.Await();
    while (second.Take()) {}
    third.Await(5U);
    assert(!second.Take() && !first.Take());
    // A member that introduced itself gets a connection too, before the log of
    // B has its admission.
    MemberRecord candidate;
    candidate.identity.fill(0xeeU);
    candidate.voter = true;
    candidate.admitted = 100U;
    candidate.name = "f";
    candidate.endpoint = fourth.Uri();
    assert(member.Introduce(candidate) == ReplicationElection::Introduction::kMember);
    fourth.Await();
    // The connections to the others went on.
    while (founders[0].Take()) {}
    founders[0].Await();
    assert(!founders[1].Take());
}

// A member that takes a directory gets the names of the applied migrations and
// proves that it knows every feature of the leader's directory.
void ACopyCarriesTheLedgerAndTheFeatures() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    const auto directory = ReadDataDirManifest(group.Path(0U)).value();
    // No statement changes the ledger of a group yet, so the files stand in.
    const auto write = [&](std::size_t member, const std::vector<MigrationRecord>& records) {
        AtomicWrite(group.Path(member) / kMigrationsFileName,
            EncodeMigrationRecords(directory.data_dir_id, records), true, true);
    };
    const MigrationRecord first{"first", 7U, "admin", "ALTER TABLE t ADD COLUMN m u8"};
    const MigrationRecord second{"second", 8U, "admin", "ALTER TABLE t ADD COLUMN o u8"};
    write(0U, {first});
    (void)group.Writes(0U).RequestCopy(group[0].Status().state.term, 1U);
    group.Writes(0U).MakeCopy();
    const auto copy = group.Writes(0U).CurrentCopy();
    const auto membership = group.Group(2U).membership.value();
    const auto decode = [&](const std::vector<std::uint8_t>& bytes) {
        return DecodeReplicationSnapshot(bytes, membership, copy->position);
    };
    const auto snapshot = decode(copy->snapshot);
    const auto& commits = snapshot.commits.value();
    assert(commits.features == directory.features.incompat && (commits.features & kFeatureQuorumFailover) != 0U);
    assert(DecodeMigrationRecords(commits.ledger, directory.data_dir_id) == std::vector<MigrationRecord>{first});

    // A later leader can add a section. Its flag says who may ignore it.
    auto later = copy->snapshot;
    later.insert(later.end(), {9U, 0U, 0U, 0U, 1U, 0U, 0U, 0U, 42U});
    assert(decode(later).commits->ledger == commits.ledger);
    later[later.size() - 7U] = 1U;
    Refused("unknown required snapshot section", [&] { (void)decode(later); });
    auto shorter = copy->snapshot;
    shorter.resize(shorter.size() - 12U);
    Refused("a required snapshot section is missing", [&] { (void)decode(shorter); });

    const auto root = group.Path(2U);
    const auto refuse = [&](const ReceivedSnapshot& received, std::string_view detail) {
        Refused(detail, [&] { StageElectionDirectory(root, ReadDataDirManifest(root).value(), received, {}); });
    };
    auto newer = snapshot;
    newer.commits->features |= kFeatureWalArchive;
    refuse(newer, "the feature 'wal_archive', which this member lacks");
    newer.commits->features = commits.features | 0x80000000U;
    refuse(newer, "which this member lacks");
    // C knows a migration that the snapshot lacks, or another one in its place.
    write(2U, {first, second});
    refuse(snapshot, "would lose an applied migration");
    write(2U, {second});
    refuse(snapshot, "would lose an applied migration");
}

}  // namespace

int main() {
    TheLeaderReportsWhoMayFail();
    ACompactedLogKeepsTheConfigurationIndex();
    VerificationFollowsTheMembers();
    ADifferentBootstrapFileIsReported();
    ConnectionsFollowTheLog();
    ACopyCarriesTheLedgerAndTheFeatures();
}
