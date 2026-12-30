// Every change of a definition in a replication group against the failures of its
// members: a leader that is lost before the group has decided, a member that was
// away, the end of all servers at once, and each failed sync of a leader or of a
// follower after the decision. All members have to end with the same state, with the
// change or without it, and the group goes on.
//
// The tests of one kind of change have its other cases and the crash at every step.
// The group of replication_cluster.hpp runs step by step.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "feature_flags.hpp"
#include "migrations_records.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_indexes.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "user_registry.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;
using Statements = std::vector<std::string>;

// A slot on one of the tables that a swap exchanges.
const Statements kSeed{"ENABLE FEATURE 'secondary_indexes'", "CREATE SLOT 's' ON other"};

// Two statements, of which the second one takes the first one back, so that a test can
// repeat them.
struct Pair {
    // `round` gives each migration a new name.
    std::function<Statements(unsigned int round)> statements;
};

std::vector<Pair> Pairs() {
    const auto fixed = [](std::string change, std::string back) {
        const Statements both{std::move(change), std::move(back)};
        return Pair{[both](unsigned int) { return both; }};
    };
    const auto verifier = scram::FormatVerifier(scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations));
    const std::string compact = "COMPACT TOMBSTONES t BEFORE 18446744073709551615";
    std::vector<Pair> pairs;
    pairs.push_back(fixed("CREATE USER app VERIFIER '" + verifier + "'", "DROP USER app"));
    pairs.push_back(fixed("GRANT WRITE ON t TO reader", "REVOKE READ ON t FROM reader"));
    pairs.push_back(fixed("SWAP TABLES t, other", "SWAP TABLES t, other"));
    pairs.push_back(fixed("CREATE TABLE made (n u16) CHUNK 4 x 4", "DROP TABLE made"));
    pairs.push_back(fixed("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4", "ALTER TABLE t DROP COLUMN m"));
    pairs.push_back(fixed("CREATE INDEX idx ON t (n)", "DROP INDEX idx ON t"));
    pairs.push_back(fixed("CREATE SLOT 'late' ON t", "DROP SLOT 'late' ON t"));
    pairs.push_back(fixed(compact, compact));
    pairs.push_back({[](unsigned int round) {
        const auto name = std::to_string(round);
        return Statements{"MIGRATE 'up_" + name + "' ALTER TABLE t ADD COLUMN k u8 NULL; ALTER TABLE words ADD COLUMN k u8 NULL; "
                "CREATE SLOT 'both' ON words; GRANT READ ON t TO reader",
            "MIGRATE 'down_" + name + "' ALTER TABLE t DROP COLUMN k; ALTER TABLE words DROP COLUMN k; "
                "DROP SLOT 'both' ON words; REVOKE READ ON t FROM reader"};
    }});
    pairs.push_back({[](unsigned int round) {
        const auto name = std::to_string(round);
        return Statements{"MIGRATE 'make_" + name + "' CREATE TABLE fresh (n u16) CHUNK 4 x 4; GRANT READ ON fresh TO reader",
            "MIGRATE 'drop_" + name + "' DROP TABLE fresh"};
    }});
    // The last one, because the others name table words.
    pairs.push_back(fixed("ALTER TABLE words RENAME TO moved", "ALTER TABLE moved RENAME TO words"));
    return pairs;
}

// OK, the result of a migration, or the floor of a compaction.
bool Succeeded(const std::string& reply) { return reply.starts_with('+') || reply.starts_with(':'); }

// A member that takes logins, as chunkdb_server does.
struct Server {
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;

    explicit Server(std::shared_ptr<TableCatalog> source) : catalog(std::move(source)) {
        EngineConfig config;
        config.users = std::make_shared<UserRegistry>(catalog->data_dir(), std::nullopt, std::array<std::uint8_t, 32>{});
        config.txn_max_duration = 60s;
        engine = std::make_unique<CommandEngine>(std::move(config), catalog);
    }
    std::string Run(SessionState& session, const std::string& line, const Parameters& parameters = {}) const {
        return engine->Execute(session, line + "\r\n", parameters);
    }
    std::unique_ptr<SessionState> Open() const {
        auto session = std::make_unique<SessionState>();
        const auto login = scram::StartClientLogin("admin", scram::NewNonce());
        const auto first = Run(*session, "HELLO 3 USER admin $1", {login.first});
        if (!first.starts_with("+SCRAM ")) Expect(first, "a challenge");
        const auto last = scram::FinishClientLogin(login, "secret", first.substr(7U, first.size() - 9U));
        const auto reply = Run(*session, "AUTH $1", {last.message});
        if (!reply.starts_with('%')) Expect(reply, "a login");
        return session;
    }
};

// Lets one sync of a directory fail in the next change of a definition on this member,
// counted from the marker of the change on.
class FailedSync {
  public:
    FailedSync(const Cluster& group, std::size_t member, unsigned int which) : group_(group), member_(member) {
        left_->store(which);
        // In the thread that makes the change, right before the marker.
        group.Writes(member).SetTableChangeHookForTests([left = left_, hit = hit_](const std::string&) {
            SetBeforeDirectorySyncHookForTests([left, hit](const std::filesystem::path& path) {
                if (left->load() == 0U || left->fetch_sub(1U) != 1U) return;
                hit->store(true);
                throw std::system_error(std::make_error_code(std::errc::io_error), "injected failure of the sync of " + path.string());
            });
        });
    }
    ~FailedSync() { group_.Writes(member_).SetTableChangeHookForTests({}); }
    FailedSync(const FailedSync&) = delete;
    FailedSync& operator=(const FailedSync&) = delete;

    [[nodiscard]] bool hit() const { return hit_->load(); }

  private:
    const Cluster& group_;
    const std::size_t member_;
    const std::shared_ptr<std::atomic<unsigned int>> left_ = std::make_shared<std::atomic<unsigned int>>(0U);
    const std::shared_ptr<std::atomic<bool>> hit_ = std::make_shared<std::atomic<bool>>(false);
};

// Three members of which each one leads in its turn.
class Trio {
  public:
    explicit Trio(const Statements& seeding, std::uint32_t without = 0U, bool short_log = false)
        : cluster_(3U, 0U, seeding, {}, without) {
        if (short_log) {
            cluster_.options.retain_bytes = 1U;
            for (std::size_t i = 0U; i < 3U; ++i) cluster_.Open(i);
        }
        Lead(0U);
        Settle();
    }

    [[nodiscard]] const Cluster& cluster() const noexcept { return cluster_; }
    [[nodiscard]] std::size_t leader() const noexcept { return leader_; }
    [[nodiscard]] std::size_t voter() const noexcept { return (leader_ + 1U) % 3U; }
    [[nodiscard]] std::size_t third() const noexcept { return (leader_ + 2U) % 3U; }

    // Everything that the members of a group have in common, as text, so that a
    // difference can be read.
    [[nodiscard]] std::string State(std::size_t member) const {
        const auto& catalog = cluster_.catalogs[member];
        const auto root = cluster_.Path(member);
        const auto digest = [](const auto& bytes) { return ReplicationDigestHex(crypto::Sha256Of(bytes)); };
        std::ostringstream text;
        text << "users " << digest(LoadFile(root / kUsersFileName)) << '\n';
        text << "features " << ReadDataDirManifest(root).value().features.incompat << '\n';
        for (const auto& record : ReadMigrationRecords(root))
            text << "migration " << record.name << " at " << record.applied_ms << " by " << record.user << ": " << record.statement << '\n';
        auto tables = catalog->List();
        std::ranges::sort(tables, {}, [](const TableInfo& table) { return table.name; });
        assert(catalog->TableCount() == tables.size());
        Session reader(catalog);
        for (const auto& table : tables) {
            const auto manifest = ReadStoreManifest(root / "tables" / table.name).value();
            text << "table " << table.name << " epoch " << StoreIdHex(manifest.store_id) << " position "
                 << cluster_.Position(member, table.name) << " floor " << manifest.name_floor << " features "
                 << manifest.features.incompat << " options " << digest(EncodeTableOptions(DecodeTableOptions(manifest.options)))
                 << " columns " << digest(EncodeTableSchema(manifest.schema)) << ' '
                 << digest(EncodeChunkSchema(manifest.chunk_schema.value())) << '\n';
            for (const auto& index : manifest.indexes)
                text << "  index " << index.name << ' ' << index.id << " on " << index.column_id << '\n';
            auto slots = catalog->Require(table.name)->ListFeedSlots(true);
            std::ranges::sort(slots, {}, [](const FeedSlot& slot) { return slot.name; });
            for (const auto& slot : slots)
                text << "  slot " << slot.name << " at " << slot.position.revision << " of " << StoreIdHex(slot.position.epoch)
                     << " owner " << slot.owner.value_or("(none)") << (slot.lost ? " lost" : "") << (slot.resync ? " resync" : "") << '\n';
            const auto chunks = reader.Run("SCAN CHUNKS FROM " + table.name + " WITH DATA");
            if (!chunks.starts_with('%')) Expect(chunks, "the chunks of " + table.name);
            text << "  chunks " << digest(crypto::Bytes(chunks)) << '\n';
        }
        return text.str();
    }

    // The others get all that the leader has. All members have the same state then.
    void Settle() {
        for (const auto member : {voter(), third()}) cluster_.CatchUp(leader_, member);
        const auto want = State(leader_);
        for (const auto member : {voter(), third()}) Expect(State(member), want);
        for (std::size_t i = 0U; i < 3U; ++i) assert(!cluster_.Writes(i).Failed());
    }
    // One more write, which every member applies.
    void Write() {
        {
            Session session(cluster_.catalogs[leader_]);
            const auto n = std::to_string(++written_);
            (void)Revision(cluster_.Write(leader_, voter(), session, "SET BLOCK " + n + " 0 IN t n = " + n));
        }
        Settle();
    }

    // Starts a statement in a thread of its own.
    class Statement {
      public:
        Statement(const std::shared_ptr<TableCatalog>& catalog, const std::string& line)
            : server_(catalog), session_(server_.Open()),
              reply_(std::async(std::launch::async, [this, line] { return server_.Run(*session_, line); })) {}
        [[nodiscard]] bool Ended() const { return reply_.wait_for(0s) == std::future_status::ready; }
        [[nodiscard]] std::string Reply() { return reply_.get(); }

      private:
        const Server server_;
        const std::unique_ptr<SessionState> session_;
        // Ends before the others go.
        std::future<std::string> reply_;
    };
    [[nodiscard]] std::unique_ptr<Statement> Begin(const std::string& line) const {
        return std::make_unique<Statement>(cluster_.catalogs[leader_], line);
    }
    // Until the entry of the statement is staged. No other member gets it.
    void AwaitStaged(Statement& statement) {
        while (cluster_.Writes(leader_).Pending() == 0U) {
            if (statement.Ended()) Expect(statement.Reply(), "a staged entry");
            for (const auto member : {voter(), third()}) Offer(member);
            std::this_thread::yield();
        }
    }
    // Until the statement ends. The member `still` stores the entries and applies none.
    std::string Finish(Statement& statement, const std::vector<std::size_t>& reached, std::optional<std::size_t> still = {}) {
        while (!statement.Ended()) {
            (void)cluster_[leader_].SyncLog();
            for (const auto member : reached) {
                (void)cluster_.Deliver(leader_, member);
                Offer(member);
                while (member != still && cluster_.Writes(member).Step()) {}
            }
            (void)cluster_.Writes(leader_).Step();
            std::this_thread::yield();
        }
        return statement.Reply();
    }
    // Runs a statement to its end on every member.
    void Run(const std::string& line) {
        const auto statement = Begin(line);
        const auto reply = Finish(*statement, {voter(), third()});
        if (!Succeeded(reply)) Expect(line + " got " + reply, "a success");
    }
    // The voter stores all that the leader has, and the leader does not hear of it.
    void StoreUnheard() const {
        const auto request = cluster_[leader_].Request(Id(cluster_.names[voter()])).value();
        const auto stored = cluster_[voter()].Receive(Id(cluster_.names[leader_]), cluster_[leader_].instance, request);
        assert(stored.accepted);
    }

    // The next member leads, with the vote of the one after it.
    void Lead(std::size_t member) {
        peers_.clear();
        leader_ = member;
        cluster_.Elect(leader_, voter());
        // Each voter says in each term what its program knows.
        for (const auto other : {voter(), third()}) cluster_.Greet(leader_, other);
    }
    void Restart(std::size_t member) {
        peers_.clear();
        StandStill(member);
        cluster_.Kill(member);
        // What the member left behind is not damaged.
        std::ostringstream report;
        if (VerifyDataDirectory(cluster_.Path(member), report).errors != 0U) Expect(report.str(), "a clean directory");
        cluster_.Open(member);
    }
    // No message passes between the third member and any other one.
    void CutThird() {
        for (const auto member : {leader_, voter()}) {
            cluster_[member].SetPeerInstance(Id(cluster_.names[third()]), {});
            cluster_[third()].SetPeerInstance(Id(cluster_.names[member]), {});
        }
        cluster_.Writes(leader_).Indexes().Forget(Id(cluster_.names[third()]));
    }
    void HealThird() const {
        for (const auto member : {leader_, voter()}) {
            cluster_.Greet(member, third());
            cluster_.Greet(third(), member);
        }
    }
    // The files of all members as they are now, as if every process was killed.
    void SaveAll() const {
        for (const auto member : {voter(), third()}) StandStill(member);
        // A statement can wait on the leader, and its table is closed until then.
        (void)cluster_.Writes(leader_).AwaitTableChange();
        for (std::size_t i = 0U; i < 3U; ++i) CopyDirectory(cluster_.Path(i), Saved(i));
    }
    // Starts all members on the files of SaveAll. Nobody leads then.
    void StartSaved() {
        peers_.clear();
        for (auto& catalog : cluster_.catalogs) catalog.reset();
        for (std::size_t i = 0U; i < 3U; ++i) {
            std::filesystem::remove_all(cluster_.Path(i));
            std::filesystem::rename(Saved(i), cluster_.Path(i));
        }
        for (std::size_t i = 0U; i < 3U; ++i) cluster_.Open(i);
    }

  private:
    // Ends what this member still does beside the steps of a test. A copy of its files is
    // not made in one moment, so nothing may change them meanwhile. A build of an index
    // begins again after a change that failed, also on a member that needs a restart.
    void StandStill(std::size_t member) const {
        (void)cluster_.Writes(member).AwaitTableChange();
        cluster_.Writes(member).Indexes().Stop();
    }
    [[nodiscard]] std::filesystem::path Saved(std::size_t i) const {
        return cluster_.temp.path() / ("saved-" + cluster_.names[i]);
    }
    // Asks a member for the index that the leader builds, if there is one.
    void Offer(std::size_t member) {
        auto& indexes = cluster_.Writes(leader_).Indexes();
        const auto offer = indexes.Offered();
        if (!offer) return;
        auto& peer = peers_[member];
        if (!peer) peer = std::make_unique<PeerSession>(cluster_, member, leader_);
        const Parameters payload{std::string(offer->payload.begin(), offer->payload.end())};
        auto report = ReadIndexReport(peer->Query(IndexOfferStatement(cluster_[leader_].instance, *offer).line, payload));
        indexes.Observe(Id(cluster_.names[member]), *offer, std::move(report));
    }

    Cluster cluster_;
    std::size_t leader_ = 0U;
    std::uint64_t written_ = 0U;
    // The sessions of the leader at the others. They hold their catalogs.
    std::map<std::size_t, std::unique_ptr<PeerSession>> peers_{};
};

void ExpectChanged(const Trio& group, const std::string& before, bool changed, const std::string& line) {
    if ((group.State(group.leader()) != before) == changed) return;
    Expect(line + (changed ? " left everything as it was" : " was made after all"), "the other outcome");
}

// The leadership ends while a change waits for its quorum. The entry is lost with the old
// leader, or the next one keeps it. The old leader follows it in both cases.
void ANewLeaderDecidesEveryChange() {
    Trio group(kSeed);
    unsigned int round = 0U;
    for (const auto& pair : Pairs()) {
        for (const auto& line : pair.statements(++round)) {
            for (const bool kept : {false, true}) {
                group.Write();
                const auto before = group.State(group.leader());
                {
                    const auto statement = group.Begin(line);
                    group.AwaitStaged(*statement);
                    assert(group.cluster()[group.leader()].SyncLog());
                    if (kept) group.StoreUnheard();
                    group.Lead(group.voter());
                    group.Settle();
                    ExpectPart(statement->Reply(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
                }
                ExpectChanged(group, before, kept, line);
            }
        }
    }
}

// One member hears nothing while the others make every change. It gets all of them from
// the log at once, or with a copy of the directory, and can lead then.
void AMemberThatWasAwayHasEveryChange(bool copies) {
    Trio group(kSeed, 0U, copies);
    group.Write();
    const auto away = group.third();
    group.CutThird();
    const auto run = [&](const std::string& line) {
        const auto statement = group.Begin(line);
        const auto reply = group.Finish(*statement, {group.voter()});
        if (!Succeeded(reply)) Expect(line + " got " + reply, "a success");
    };
    unsigned int round = 0U;
    // At the end every change is made and not taken back.
    for (const bool back : {true, false}) {
        for (const auto& pair : Pairs()) {
            const auto lines = pair.statements(++round);
            run("SET BLOCK 0 0 IN t n = " + std::to_string(round));
            run(lines.front());
            if (back) run(lines.back());
        }
    }
    group.HealThird();
    if (copies) {
        group.cluster().Writes(group.leader()).MakeAppliedDurable();
        for (unsigned int i = 0U; i < 3U && !group.cluster()[away].WantedDirectory(); ++i)
            (void)group.cluster().Deliver(group.leader(), away);
        TakeDirectory(group.cluster(), group.leader());
    }
    group.Settle();
    group.Restart(away);
    group.Settle();
    group.Lead(away);
    group.Settle();
    group.Run("MIGRATE 'after' ALTER TABLE t ADD COLUMN z u8 NULL; DROP SLOT 'both' ON moved");
    group.Settle();
}

// How far an entry got when all servers end at once.
enum class Reach { kLeaderAlone, kQuorum, kApplied };

// All servers are killed at once. They start again, and another member than before leads.
// The change is there if a majority had its entry.
void MakeAndKillAll(Trio& group, const std::string& line, Reach reach) {
    group.Write();
    const auto before = group.State(group.leader());
    {
        const auto statement = group.Begin(line);
        if (reach == Reach::kApplied) {
            const auto reply = group.Finish(*statement, {group.voter(), group.third()});
            if (!Succeeded(reply)) Expect(line + " got " + reply, "a success");
            group.SaveAll();
        } else {
            group.AwaitStaged(*statement);
            assert(group.cluster()[group.leader()].SyncLog());
            if (reach == Reach::kQuorum) group.StoreUnheard();
            group.SaveAll();
            // Only to end the statement. The files are saved.
            group.cluster().Writes(group.leader()).Stop();
            ExpectPart(statement->Reply(), "OUTCOME_UNKNOWN stage=replication_quorum");
        }
    }
    group.StartSaved();
    group.Lead(group.voter());
    group.Settle();
    ExpectChanged(group, before, reach != Reach::kLeaderAlone, line);
}

void EveryChangeSurvivesTheEndOfAllServers() {
    Trio group(kSeed);
    unsigned int round = 0U;
    for (const auto& pair : Pairs()) {
        for (const auto reach : {Reach::kQuorum, Reach::kApplied}) {
            for (const auto& line : pair.statements(++round)) {
                if (reach == Reach::kQuorum) MakeAndKillAll(group, line, Reach::kLeaderAlone);
                MakeAndKillAll(group, line, reach);
            }
        }
    }
}

// A feature cannot be disabled again.
constexpr std::array<const char*, 2U> kFeatures{"write_tags", "messages"};
constexpr std::uint32_t kLacking = kFeatureWriteTags | kFeatureMessages;

std::string Enable(const std::string& feature) { return "ENABLE FEATURE '" + feature + "'"; }

void EveryFeatureSurvivesTheEndOfAllServers() {
    Trio group({}, kLacking);
    MakeAndKillAll(group, Enable(kFeatures[0]), Reach::kLeaderAlone);
    MakeAndKillAll(group, Enable(kFeatures[0]), Reach::kQuorum);
    MakeAndKillAll(group, Enable(kFeatures[1]), Reach::kApplied);
}

// A sync of the leader fails after the group has decided the change. The leader stops
// and cannot say that the change is made, although it is, and its start finishes it.
// Returns whether the change had so many syncs.
bool FailOnLeader(Trio& group, const std::string& line, unsigned int which) {
    group.Write();
    const auto failing = group.leader();
    const auto before = group.State(failing);
    bool hit = false;
    {
        const FailedSync failure(group.cluster(), failing, which);
        std::string reply;
        {
            const auto statement = group.Begin(line);
            reply = group.Finish(*statement, {group.voter(), group.third()});
        }
        hit = failure.hit();
        const bool failed = group.cluster().Writes(failing).Failed();
        if (failed) {
            assert(hit);
            ExpectPart(reply, "OUTCOME_UNKNOWN stage=replication_quorum reason=storage");
            group.Lead(group.voter());
            group.Restart(failing);
        } else if (!Succeeded(reply)) {
            // Without a failure, or after one that the change can do without.
            Expect(line + " got " + reply, "a success");
        }
    }
    group.Settle();
    ExpectChanged(group, before, true, line);
    return hit;
}

// The same on a member that follows. The others go on without it.
bool FailOnFollower(Trio& group, const std::string& line, unsigned int which) {
    group.Write();
    const auto failing = group.third();
    const auto before = group.State(group.leader());
    bool hit = false;
    {
        const FailedSync failure(group.cluster(), failing, which);
        {
            const auto statement = group.Begin(line);
            const auto reply = group.Finish(*statement, {group.voter(), failing}, failing);
            if (!Succeeded(reply)) Expect(line + " got " + reply, "a success");
        }
        const auto& cluster = group.cluster();
        while (cluster[failing].Status().committed != cluster[group.leader()].Status().committed)
            (void)cluster.Deliver(group.leader(), failing);
        cluster.Drain(failing);
        hit = failure.hit();
        const bool failed = cluster.Writes(failing).Failed();
        assert(!failed || hit);
        if (failed) group.Restart(failing);
    }
    group.Settle();
    ExpectChanged(group, before, true, line);
    return hit;
}

using FailOnce = bool (*)(Trio& group, const std::string& line, unsigned int which);

// More syncs than any change has.
constexpr unsigned int kManySyncs = 200U;

void EveryFailedSync(FailOnce fail) {
    {
        Trio group(kSeed);
        unsigned int round = 0U;
        for (const auto& pair : Pairs()) {
            unsigned int which = 0U;
            for (bool more = true; more;) {
                more = false;
                ++which;
                assert(which < kManySyncs);
                for (const auto& line : pair.statements(++round)) more = fail(group, line, which) || more;
            }
            // The marker alone has one.
            assert(which > 1U);
        }
    }
    unsigned int which = 0U;
    for (bool more = true; more;) {
        ++which;
        assert(which < kManySyncs);
        Trio group({}, kLacking);
        more = fail(group, Enable(kFeatures[0]), which);
    }
    assert(which > 1U);
}

}  // namespace

int main(int argc, char** argv) {
    const std::string_view mode = argc == 2 ? argv[1] : "";
    if (mode == "--all-servers") {
        EveryChangeSurvivesTheEndOfAllServers();
        EveryFeatureSurvivesTheEndOfAllServers();
        return 0;
    }
    if (mode == "--leader-syncs") {
        EveryFailedSync(FailOnLeader);
        return 0;
    }
    if (mode == "--follower-syncs") {
        EveryFailedSync(FailOnFollower);
        return 0;
    }
    ANewLeaderDecidesEveryChange();
    for (const bool copies : {false, true}) AMemberThatWasAwayHasEveryChange(copies);
    return 0;
}
