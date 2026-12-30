// What becomes of the backup of a replication group
// (docs/backup/replication-group.md): a standalone server, a new group with its
// own identities, one table, or the start of a WAL archive. Damaged backups are
// refused before the destination is touched.
//
// The old group is the one of replication_cluster.hpp, which runs step by step.
// Usage: chunkdb_replication_restore_test <chunkdb_restore>

#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <fstream>
#include <memory>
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
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "file_permissions.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"
#include "replication_startup.hpp"
#include "replication_writes.hpp"
#include "store_manifest.hpp"
#include "users.hpp"
#include "verify.hpp"
#include "wal_archive.hpp"

namespace chunkdb {
struct WalArchiveTestAccess {
    static void Stop(TableCatalog& catalog) { catalog.archiver_->Stop(false); }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using Path = std::filesystem::path;

// Needs the index, because a scan has to be allowed in the statement.
constexpr std::string_view kLookup = "GET BLOCKS FROM t WHERE n = 20";

class StreamTransport final : public BackupStreamTransport {
  public:
    void Prepare(const std::function<std::unique_ptr<BackupStreamSource>()>& prepare) override { source = prepare(); }
    bool DeferCompletion(std::chrono::steady_clock::time_point, StatementLogInfo&&) override { return true; }
    std::unique_ptr<BackupStreamSource> source{};
};

struct Finished {
    int code = 0;
    std::string output{};
};

Finished Run(const std::string& tool, const std::vector<std::string>& arguments) {
    test::ChildProcess child(tool, arguments);
    Finished finished;
    finished.code = child.Wait();
    finished.output = child.Output();
    return finished;
}

void ExpectExit(const Finished& finished, int code) {
    if (finished.code != code) Expect(finished.output, "exit code " + std::to_string(code));
}

CatalogConfig Standalone(const Path& root) {
    CatalogConfig config;
    config.data_dir = root;
    return config;
}

std::optional<ReplicationOrigin> Origin(const Path& root) {
    return DataDirReplicationOrigin(ReadDataDirManifest(root).value());
}

void ExpectVerified(const Path& root) {
    std::ostringstream report;
    if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
}

const std::vector<std::string> kSeed{"ENABLE FEATURE 'secondary_indexes'", "CREATE INDEX by_n ON t (n)",
    "CREATE TABLE zones (n u16) CHUNK 4 x 4 CHUNK COLUMNS (owner u8 DEFAULT 0)"};

// A group of three with one of everything that a restore keeps, the backups of a
// follower in both forms, and one more write that they do not have.
struct LostGroup {
    Cluster group{3U, 0U, kSeed};
    const Path root = std::filesystem::canonical(group.temp.path());
    const Path backup = root / "backups" / "member";
    const Path stream = root / "backups" / "stream";
    BackupReplicationCut cut{};
    std::uint64_t last = 0U;
    // Statements and what the backed-up member answered. A chunk form has the
    // version, the schema version and the commit time of its chunk.
    std::vector<std::pair<std::string, std::string>> reads{};

    LostGroup() {
        group.Elect(0U, 1U);
        Session s(group.catalogs[0]);
        const auto write = [&](const std::string& line, const Parameters& parameters = {}) {
            return group.Write(0U, 1U, s, line, parameters);
        };
        (void)Revision(write("SET BLOCK 0 0 IN t n = 20"));
        (void)Revision(write("SET BLOCK 0 0 IN words w = 'copied'"));
        (void)Revision(write("SET CHUNK 0 0 IN zones META owner = 3"));
        // An empty chunk that the leader has not collected.
        (void)Revision(write("SET BLOCK 40 0 IN t n = 1"));
        (void)Revision(write("DELETE BLOCK 40 0 FROM t"));
        Expect(s.Run("BEGIN ID $1", {"both"}), "+OK\r\n");
        Expect(s.Run("SET BLOCK 4 0 IN t n = 7"), "_\r\n");
        Expect(s.Run("SET BLOCK 4 0 IN other n = 7"), "_\r\n");
        ExpectPart(write("COMMIT"), "versions");
        last = group.Position(0U, "t");
        group.CatchUp(0U, 1U);

        const auto directory = backup.parent_path();
        if (!CreateOwnerOnlyDirectory(directory)) Expect("no directory", "the backup directory");
        cut = group.catalogs[1]->BackupTo(backup, {}).replication.value();
        CommandEngine engine(EngineConfig{.require_auth = false, .backup_dir = directory}, group.catalogs[1]);
        SessionState state;
        assert(engine.Execute(state, "HELLO 3\r\n").starts_with('%'));
        StreamTransport transport;
        Expect(engine.Execute(state, "BACKUP STREAM\r\n", {}, nullptr, nullptr, &transport), "");
        std::ofstream out(stream, std::ios::binary);
        for (bool more = true; more;) {
            const auto fragment = transport.source->Next();
            out.write(reinterpret_cast<const char*>(fragment.bytes.data()), static_cast<std::streamsize>(fragment.bytes.size()));
            more = !fragment.last;
        }
        out.close();
        assert(out);

        Session follower(group.catalogs[1]);
        for (const auto* const read : {"GET CHUNK 0 0 FROM t", "GET CHUNK 1 0 FROM t", "GET CHUNK 1 0 FROM other",
                  "GET CHUNK 0 0 FROM words", "GET CHUNK 0 0 FROM zones"}) {
            const auto reply = follower.Run(read);
            assert(reply.starts_with('$'));
            reads.emplace_back(read, reply);
        }
        (void)Revision(write("SET BLOCK 0 0 IN t n = 99 ID $1", {"lost"}));
    }

    // The line that chunkdb_restore prints.
    [[nodiscard]] std::string OriginLine() const {
        return "replication origin: copied from group=" + StoreIdHex(cut.group) + " term=" + std::to_string(cut.term) +
            " index=" + std::to_string(cut.index);
    }
    void ExpectState(const Path& data, Session& s) const {
        for (const auto& [read, reply] : reads) Expect(s.Run(read), reply);
        Expect(s.Run("GET BLOCK 40 0 FROM t"), "_\r\n");
        ExpectPart(s.Run(std::string(kLookup)), ":20\r\n");
        ExpectPart(s.Run("SHOW COMMIT $1", {"both"}), "durability");
        Expect(s.Run("SHOW COMMIT $1", {"lost"}), "_\r\n");
        const auto users = ReadUsersFile(data).value();
        assert(users.users == ReadUsersFile(group.Path(1U)).value().users);
        assert(RightOn(users.users.at("reader"), "words") == Right::kRead);
        const auto origin = Origin(data).value();
        assert(origin.group == cut.group && origin.genesis == cut.genesis && origin.prefix == cut.prefix);
        assert((origin.position == DirectoryLogPosition{cut.term, cut.index}));
    }
};

// Starts a new group in a directory, as `chunkdb_server --replication-create` does.
void Create(const Path& root) {
    ReplicationStartupRequest request;
    request.member = "a";
    request.endpoint = "chunks://a.example:4242/";
    request.create = true;
    CreateReplicationGroup(Standalone(root), std::nullopt, request);
}

// Opens the only member of a new group and lets it lead.
std::shared_ptr<TableCatalog> Lead(const Path& root) {
    auto config = Standalone(root);
    config.replication_elections = std::make_shared<ReplicationElectionOptions>();
    config.replication_sync_writes = std::make_shared<const ReplicationWriteOptions>();
    auto catalog = std::make_shared<TableCatalog>(std::move(config));
    const auto& group = *catalog->replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
    return catalog;
}

// Both forms restore as a standalone server, and that directory starts a group.
void ABackupStartsAServerAndAGroup(const std::string& restore, const LostGroup& lost) {
    for (const auto& source : {lost.backup, lost.stream}) {
        const auto target = lost.root / ("restored-" + source.filename().string());
        const auto restored = Run(restore, {source.string(), target.string()});
        ExpectExit(restored, 0);
        ExpectPart(restored.output, lost.OriginLine());
        ExpectVerified(target);
        const auto manifest = ReadDataDirManifest(target).value();
        assert((manifest.features.incompat & kFeatureQuorumFailover) == 0U && !manifest.replication_membership);
        {
            Session standalone(std::make_shared<TableCatalog>(Standalone(target)));
            assert(!standalone.catalog->replication_group());
            lost.ExpectState(target, standalone);
        }

        Create(target);
        {
            Session leader(Lead(target));
            lost.ExpectState(target, leader);
            const auto& membership = *leader.catalog->replication_group()->membership;
            assert(membership.group != lost.cut.group && membership.genesis != lost.cut.genesis);
            // Revisions go on above the backup, and the lost write can be sent again.
            assert(Revision(leader.Run("SET BLOCK 0 0 IN t n = 99 ID $1", {"lost"})) > lost.last);
            Expect(leader.Run("GET BLOCK 0 0 FROM t"), Row(99U));
            // A group takes no single table.
            ExpectPart(leader.Run("RESTORE TABLE t FROM 'member' AS again"), "reason=replication_fenced");
        }
        ExpectVerified(target);
        assert(Origin(target)->group == lost.cut.group);
    }
}

// Whether `here` refuses the greeting of a member of another group.
bool Refuses(const ReplicationGroup& here, const ReplicationMembership& sender, const MemberRecord& self) {
    std::shared_ptr<const MemberRecord> ticket;
    const auto record = EncodeMemberRecord(self);
    const auto admitted = here.AdmitPeer(StoreIdHex(sender.group), StoreIdHex(self.identity),
        ReplicationDigestHex(sender.genesis), record, ticket);
    return admitted == ReplicationGroup::Admission::kMismatch && ticket == nullptr;
}

// Two groups from one backup and the old one have nothing in common, although all
// of them have a member "a" at the same endpoint.
void GroupsOfOneBackupDoNotMix(LostGroup& lost) {
    std::vector<std::shared_ptr<TableCatalog>> members{lost.group.catalogs[0]};
    for (const auto* const name : {"one", "two"}) {
        const auto target = lost.root / name;
        RestoreBackup(lost.backup, target);
        Create(target);
        members.push_back(Lead(target));
    }
    for (std::size_t i = 0U; i < members.size(); ++i) {
        const auto& here = *members[i]->replication_group();
        for (std::size_t j = 0U; j < members.size(); ++j) {
            if (i == j) continue;
            const auto& there = *members[j]->replication_group();
            assert(here.membership->group != there.membership->group);
            assert(here.membership->genesis != there.membership->genesis);
            assert(here.membership->identity != there.membership->identity);
            const auto self = there.election->Self();
            assert(Refuses(here, *there.membership, self));
            // A name for the group is not enough. The genesis is of one directory.
            auto disguised = *there.membership;
            disguised.group = here.membership->group;
            assert(Refuses(here, disguised, self));
        }
    }

    // The directory of an old member goes on as that member. No flag brings it
    // into the new group.
    lost.group.catalogs[2].reset();
    const auto old = InspectReplicationDirectory(lost.group.Path(2U));
    ReplicationStartupRequest request;
    request.member = "c";
    request.endpoint = "chunks://c.example:4242/";
    request.peers = {"chunks://a.example:4242/", "chunks://c.example:4242/"};
    request.create = true;
    CheckReplicationStartup(request, old);
    assert(old.membership->group == lost.cut.group);
    request.group = members[1]->replication_group()->membership->group;
    std::string refusal;
    try {
        CheckReplicationStartup(request, old);
    } catch (const std::exception& error) {
        refusal = error.what();
    }
    ExpectPart(refusal, "belongs to the replication group " + StoreIdHex(lost.cut.group));
}

// Every damaged file and every incomplete copy ends the restore while its
// destination is still absent.
void DamagedBackupsAreRefused(const std::string& restore, const LostGroup& lost) {
    const auto out = lost.root / "out";
    const auto target = out / "restored";
    std::filesystem::create_directory(out);
    const auto refused = [&](const Path& source) {
        const bool threw = Throws([&] { RestoreBackup(source, target); });
        if (!threw) Expect("restored " + source.string(), "a refusal");
        assert(std::filesystem::is_empty(out));
    };
    const auto tool_refuses = [&](std::vector<std::string> arguments, std::string_view detail) {
        const auto finished = Run(restore, arguments);
        ExpectExit(finished, 1);
        ExpectPart(finished.output, detail);
        assert(finished.output.find("replication origin") == std::string::npos);
        assert(std::filesystem::is_empty(out));
    };

    const auto copy = lost.root / "damaged";
    std::filesystem::copy(lost.backup, copy, std::filesystem::copy_options::recursive);
    auto names = std::vector<Path>{Path(kBackupMarkerName)};
    for (const auto& file : ReadBackupRecord(copy).files) names.push_back(file.relative_path);
    for (const auto& name : names) {
        const auto original = LoadFile(copy / name);
        auto damaged = original;
        if (damaged.empty()) damaged.push_back(1U);
        else damaged.back() ^= 1U;
        AtomicWrite(copy / name, damaged, true, true);
        refused(copy);
        // A copy to other storage that lost a file.
        std::filesystem::remove(copy / name);
        refused(copy);
        AtomicWrite(copy / name, original, true, true);
    }
    // The server stopped during the backup.
    AtomicWrite(copy / kBackupIncompleteName, BackupGuardBytes(kBackupIncompleteName), true, true);
    refused(copy);
    tool_refuses({copy.string(), target.string()}, "incomplete");
    tool_refuses({"--table", "words", copy.string(), target.string()}, "incomplete");
    std::filesystem::remove(copy / kBackupIncompleteName);
    RestoreBackup(copy, target);
    std::filesystem::remove_all(target);

    // The connection ended during a stream, or its file is damaged.
    const auto whole = LoadFile(lost.stream);
    const auto part = lost.root / "part";
    for (const std::size_t size : {std::size_t{0U}, whole.size() / 2U, whole.size() - 1U}) {
        AtomicWrite(part, std::vector<std::uint8_t>(whole.begin(), whole.begin() + static_cast<std::ptrdiff_t>(size)), true, true);
        refused(part);
    }
    tool_refuses({part.string(), target.string()}, "chunkdb_restore: ");
    auto damaged = whole;
    damaged[damaged.size() / 2U] ^= 1U;
    AtomicWrite(part, damaged, true, true);
    refused(part);

    // A group has no archive, so nothing can lead its backup to a later point.
    const auto archive = lost.root / "no-archive";
    std::filesystem::create_directory(archive);
    const std::vector<std::vector<std::string>> points{{"--until-time", "1"}, {"--seal-ms", "1"},
        {"--until-revision", "1", "--table", "words"}};
    for (const auto& point : points) {
        std::vector<std::string> arguments{lost.backup.string(), target.string(), "--archive", archive.string()};
        arguments.insert(arguments.end(), point.begin(), point.end());
        tool_refuses(std::move(arguments), "never archives");
    }
}

// One table of the backup goes into a standalone directory. The restored server
// can archive its WAL, and its own backup then restores to a point in time.
void OneTableAndAPointInTime(const std::string& restore, const LostGroup& lost) {
    const auto data = lost.root / "in-use";
    {
        Session own(std::make_shared<TableCatalog>(Standalone(data)));
        Expect(own.Run("ENABLE FEATURE 'secondary_indexes'"), "+OK\r\n");
        Expect(own.Run("CREATE TABLE mine (n u16) CHUNK 4 x 4"), "+OK\r\n");
        (void)Revision(own.Run("SET BLOCK 0 0 IN mine n = 1"));
    }
    const auto added = Run(restore, {"--table", "words", "--as", "saved", lost.backup.string(), data.string()});
    ExpectExit(added, 0);
    ExpectPart(added.output, "restored table words as saved");
    ExpectPart(added.output, lost.OriginLine());
    {
        Session own(std::make_shared<TableCatalog>(Standalone(data)));
        ExpectPart(own.Run("GET BLOCK 0 0 FROM saved"), "copied");
        Expect(own.Run("GET BLOCK 0 0 FROM mine"), Row(1U));
        // The directory itself is no copy of the group.
        assert(!Origin(data));
    }

    const auto server = lost.root / "archiving";
    const auto archive = lost.root / "archive";
    const auto anchored = lost.backup.parent_path() / "anchored";
    RestoreBackup(lost.backup, server);
    std::uint64_t point = 0U;
    {
        auto config = Standalone(server);
        config.wal_archive.directory = archive;
        config.wal_archive.interval = 24h;
        const auto catalog = std::make_shared<TableCatalog>(std::move(config));
        // The passes run when the test wants them.
        WalArchiveTestAccess::Stop(*catalog);
        catalog->RunArchivePass();
        (void)catalog->BackupTo(anchored, {});
        Session s(catalog);
        point = Revision(s.Run("SET BLOCK 0 0 IN other n = 30"));
        (void)Revision(s.Run("SET BLOCK 0 0 IN other n = 31"));
        catalog->RunArchivePass();
    }
    const auto target = lost.root / "at-a-point";
    ExpectExit(Run(restore, {anchored.string(), target.string(), "--archive", archive.string(), "--until-revision",
        std::to_string(point), "--table", "other"}), 0);
    Session restored(std::make_shared<TableCatalog>(Standalone(target)));
    Expect(restored.Run("GET BLOCK 0 0 FROM other"), Row(30U));
    Expect(restored.Run("GET BLOCK 4 0 FROM other"), Row(7U));
    assert(Origin(target)->group == lost.cut.group);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::fprintf(stderr, "usage: chunkdb_replication_restore_test <chunkdb_restore>\n");
        return 2;
    }
    LostGroup lost;
    ABackupStartsAServerAndAGroup(argv[1], lost);
    DamagedBackupsAreRefused(argv[1], lost);
    OneTableAndAPointInTime(argv[1], lost);
    GroupsOfOneBackupDoNotMix(lost);
    return 0;
}
