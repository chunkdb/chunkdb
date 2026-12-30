// Every change of a definition in a replication group against the failures of its
// members: a leader that is lost before the group has decided, a member that was
// away, the end of all servers at once, and each sync of a file or a directory that the
// thread of the change makes on a leader or on a follower after the decision. All members have to end with the same state, with the
// change or without it, and the group goes on.
//
// The syncs of the replication log and those of the other threads of a member, which
// make its tables durable, belong to other tests. So do the other cases of each kind of
// change and the crash at every step.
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
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/feed_slots.hpp"
#include "chunkdb/schema.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "feature_flags.hpp"
#include "migrations_records.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_indexes.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "secondary_index.hpp"
#include "store_manifest.hpp"
#include "table_swap_guard.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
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
    // Whether the member whose syncs fail has a file system that exchanges two
    // directories at once. Windows never has.
    bool exchange = true;
};

// A feature cannot be disabled again.
constexpr std::array<const char*, 2U> kFeatures{"write_tags", "messages"};
constexpr std::uint32_t kLacking = kFeatureWriteTags | kFeatureMessages;
constexpr const char* kNoExchange = "CHUNKDB_FAILPOINT_SWAP_TABLES_EXCHANGE_UNSUPPORTED_ONCE";

std::string Enable(const std::string& feature) { return "ENABLE FEATURE '" + feature + "'"; }

void Need(bool holds, const std::string& what) {
    if (!holds) throw std::runtime_error(what);
}

// For a loop that waits for something. No machine is so slow.
class Patience {
  public:
    [[nodiscard]] bool Over() const { return std::chrono::steady_clock::now() >= until_; }

  private:
    const std::chrono::steady_clock::time_point until_ = std::chrono::steady_clock::now() + 2min;
};

// Runs the cells of a matrix. One that fails does not hide the next ones. A check of
// the harness ends the whole test, and then the last line names the cell.
class Cells {
  public:
    template <class Run>
    bool Make(const std::string& name, const Run& run) {
        std::fprintf(stderr, "%s\n", name.c_str());
        try {
            run();
            return true;
        } catch (const std::exception& error) {
            failed_.push_back(name + ": " + error.what());
            return false;
        }
    }
    // More of them would say nothing new.
    [[nodiscard]] bool Enough() const { return failed_.size() >= 20U; }
    [[nodiscard]] int Report() const {
        for (const auto& text : failed_) std::fprintf(stderr, "FAILED %s\n", text.c_str());
        return failed_.empty() ? 0 : 1;
    }

  private:
    std::vector<std::string> failed_{};
};

std::vector<Pair> Pairs() {
    const auto fixed = [](std::string change, std::string back) {
        const Statements both{std::move(change), std::move(back)};
        return Pair{.statements = [both](unsigned int) { return both; }};
    };
    const auto verifier = scram::FormatVerifier(scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations));
    const std::string compact = "COMPACT TOMBSTONES t BEFORE 18446744073709551615";
    std::vector<Pair> pairs;
    pairs.push_back(fixed("CREATE USER app VERIFIER '" + verifier + "'", "DROP USER app"));
    pairs.push_back(fixed("ALTER USER reader LIMIT max_connections = 4", "ALTER USER reader LIMIT max_connections = 5"));
    pairs.push_back(fixed("GRANT WRITE ON t TO reader", "REVOKE READ ON t FROM reader"));
    pairs.push_back(fixed("SWAP TABLES t, other", "SWAP TABLES t, other"));
    pairs.push_back(fixed("CREATE TABLE made (n u16) CHUNK 4 x 4", "DROP TABLE made"));
    pairs.push_back(fixed("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4", "ALTER TABLE t DROP COLUMN m"));
    pairs.push_back(fixed("CREATE INDEX idx ON t (n)", "DROP INDEX idx ON t"));
    pairs.push_back(fixed("CREATE SLOT 'late' ON t", "DROP SLOT 'late' ON t"));
    pairs.push_back(fixed(compact, compact));
    pairs.push_back({.statements = [](unsigned int round) {
        const auto name = std::to_string(round);
        return Statements{"MIGRATE 'up_" + name + "' ALTER TABLE t ADD COLUMN k u8 NULL; ALTER TABLE words ADD COLUMN k u8 NULL; "
                "CREATE SLOT 'both' ON words; GRANT READ ON t TO reader",
            "MIGRATE 'down_" + name + "' ALTER TABLE t DROP COLUMN k; ALTER TABLE words DROP COLUMN k; "
                "DROP SLOT 'both' ON words; REVOKE READ ON t FROM reader"};
    }});
    pairs.push_back({.statements = [](unsigned int round) {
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

// Every change writes this record before its first effect.
bool IsMarker(const std::filesystem::path& path) {
    return path.filename().string().starts_with(kReplicationApplyName);
}

// Which sync of files and directories fails. The thread of the change counts them from
// the marker on, or up to it. A follower makes its tables durable before the marker, and
// threads that share this work make that count another one each time.
struct Fault {
    unsigned int which = 0U;
    bool before = false;
    // As in Pair.
    bool exchange = true;
};

// Lets one sync fail in the next change of a definition on this member.
class FailedSync {
  public:
    FailedSync(const Cluster& group, std::size_t member, const Fault& fault) : group_(group), member_(member) {
        state_->left = fault.which;
        state_->before = fault.before;
        group.Writes(member).SetTableChangeHookForTests([state = state_](const std::string&) {
            SetSyncFailureHookForTests([state](const std::filesystem::path& path) {
                const std::lock_guard lock(state->mutex);
                state->marked = state->marked || IsMarker(path);
                if (state->marked == state->before) return false;
                if (state->left == 0U || --state->left != 0U) return false;
                state->path = path;
                return true;
            });
        });
    }
    ~FailedSync() { group_.Writes(member_).SetTableChangeHookForTests({}); }
    FailedSync(const FailedSync&) = delete;
    FailedSync& operator=(const FailedSync&) = delete;

    // What could not be synced, or nothing if the change has fewer syncs.
    [[nodiscard]] std::optional<std::filesystem::path> path() const {
        const std::lock_guard lock(state_->mutex);
        return state_->path;
    }

  private:
    struct State {
        std::mutex mutex{};
        unsigned int left = 0U;
        bool before = false;
        bool marked = false;
        std::optional<std::filesystem::path> path{};
    };
    const Cluster& group_;
    const std::size_t member_;
    const std::shared_ptr<State> state_ = std::make_shared<State>();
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
        for (const auto member : {voter(), third()}) {
            const auto got = State(member);
            Need(got == want, "member " + cluster_.names[member] + " has\n" + got + "and the leader has\n" + want);
        }
        for (std::size_t i = 0U; i < 3U; ++i) Need(!cluster_.Writes(i).Failed(), "member " + cluster_.names[i] + " failed");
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
        const Patience patience;
        while (cluster_.Writes(leader_).Pending() == 0U) {
            if (statement.Ended()) throw std::runtime_error("ended before its entry was staged: " + statement.Reply());
            if (patience.Over()) GiveUp("no entry was staged");
            for (const auto member : {voter(), third()}) Offer(member);
            std::this_thread::yield();
        }
    }
    // Until the statement ends. The members `still` store the entries and apply none.
    std::string Finish(Statement& statement, const std::vector<std::size_t>& reached, const std::vector<std::size_t>& still = {}) {
        const Patience patience;
        while (!statement.Ended()) {
            if (patience.Over()) GiveUp("the statement does not end");
            (void)cluster_[leader_].SyncLog();
            for (const auto member : reached) {
                (void)cluster_.Deliver(leader_, member);
                Offer(member);
                if (std::ranges::find(still, member) != still.end()) continue;
                while (cluster_.Writes(member).Step()) {}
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
        Need(Succeeded(reply), line + " got " + reply);
    }
    // The member stores and knows as committed all that the leader has.
    void Commit(std::size_t member) const {
        const Patience patience;
        while (cluster_[member].Status().committed != cluster_[leader_].Status().committed) {
            Need(!patience.Over(), "member " + cluster_.names[member] + " does not get the entries");
            (void)cluster_.Deliver(leader_, member);
        }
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
        Need(VerifyDataDirectory(cluster_.Path(member), report).errors == 0U, "a damaged directory:\n" + report.str());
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
    // Ends the statement too, so that its thread does not wait for ever.
    [[noreturn]] void GiveUp(const std::string& what) {
        cluster_.Writes(leader_).Stop();
        throw std::runtime_error(what);
    }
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
    Need((group.State(group.leader()) != before) == changed,
        line + (changed ? " left everything as it was" : " was made after all"));
}

// The leadership ends while a change waits for its quorum. The entry is lost with the old
// leader, or the next one keeps it. The old leader follows it in both cases.
void ANewLeaderDecides(Trio& group, const std::string& line, bool kept) {
    group.Write();
    const auto before = group.State(group.leader());
    std::string reply;
    {
        const auto statement = group.Begin(line);
        group.AwaitStaged(*statement);
        assert(group.cluster()[group.leader()].SyncLog());
        if (kept) group.StoreUnheard();
        group.Lead(group.voter());
        group.Settle();
        reply = statement->Reply();
    }
    Need(reply.find("OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed") != std::string::npos, "got " + reply);
    ExpectChanged(group, before, kept, line);
}

void ANewLeaderDecidesEveryChange(Cells& cells) {
    const auto decides = [&](Trio& group, const std::string& line) {
        for (const bool kept : {false, true})
            if (!cells.Make(line + ", the next leader " + (kept ? "has" : "lacks") + " the entry",
                    [&] { ANewLeaderDecides(group, line, kept); })) return false;
        return true;
    };
    std::unique_ptr<Trio> group;
    unsigned int round = 0U;
    for (const auto& pair : Pairs()) {
        if (cells.Enough()) return;
        if (!group) group = std::make_unique<Trio>(kSeed);
        for (const auto& line : pair.statements(++round)) {
            if (decides(*group, line)) continue;
            // Nobody knows the state of this group.
            group.reset();
            break;
        }
    }
    Trio lacking({}, kLacking);
    for (const std::string feature : kFeatures)
        if (!decides(lacking, Enable(feature))) return;
}

// One member hears nothing while the others make every change. It gets all of them from
// the log at once, or with a copy of the directory, and can lead then.
void AMemberThatWasAwayHasEveryChange(bool copies) {
    Trio group(kSeed, kLacking, copies);
    group.Write();
    const auto away = group.third();
    group.CutThird();
    const auto run = [&](const std::string& line) {
        const auto statement = group.Begin(line);
        const auto reply = group.Finish(*statement, {group.voter()});
        Need(Succeeded(reply), line + " got " + reply);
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
    for (const std::string feature : kFeatures) run(Enable(feature));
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
            Need(Succeeded(reply), "got " + reply);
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

std::string Where(Reach reach) {
    return reach == Reach::kLeaderAlone ? "the leader alone has the entry"
        : reach == Reach::kQuorum ? "a majority has the entry" : "all have the change";
}

void EveryChangeSurvivesTheEndOfAllServers(Cells& cells) {
    std::unique_ptr<Trio> group;
    const auto make = [&](const std::string& line, Reach reach) {
        return cells.Make(line + ", all servers end, " + Where(reach), [&] { MakeAndKillAll(*group, line, reach); });
    };
    unsigned int round = 0U;
    for (const auto& pair : Pairs()) {
        for (const auto reach : {Reach::kQuorum, Reach::kApplied}) {
            if (cells.Enough()) return;
            if (!group) group = std::make_unique<Trio>(kSeed);
            for (const auto& line : pair.statements(++round)) {
                if ((reach != Reach::kQuorum || make(line, Reach::kLeaderAlone)) && make(line, reach)) continue;
                group.reset();
                break;
            }
        }
    }
    group = std::make_unique<Trio>(Statements{}, kLacking);
    if (make(Enable(kFeatures[0]), Reach::kLeaderAlone) && make(Enable(kFeatures[0]), Reach::kQuorum))
        (void)make(Enable(kFeatures[1]), Reach::kApplied);
}

// A member votes for the next leader while another thread of it moves the tables of a
// swap one after the other, which a file system without an exchange needs.
void AMemberVotesWhileItMovesTables() {
    Trio group(kSeed);
    group.Write();
    const auto before = group.State(group.leader());
    const auto moving = group.third();
    const auto& cluster = group.cluster();
    const std::string line = "SWAP TABLES t, other";
    {
        const auto statement = group.Begin(line);
        const auto reply = group.Finish(*statement, {group.voter(), moving}, {moving});
        Need(Succeeded(reply), "got " + reply);
    }
    cluster.Drain(group.voter());
    std::promise<void> reached;
    std::promise<void> released;
    const auto stop = [&, root = cluster.Path(moving), seen = false](const std::filesystem::path&) mutable {
        if (seen || !TableSwapPending(root)) return;
        seen = true;
        reached.set_value();
        released.get_future().wait();
    };
    cluster.Writes(moving).SetTableChangeHookForTests([&](const std::string&) { SetBeforeDirectorySyncHookForTests(stop); });
    {
        const txn_test::ScopedEnv missing(kNoExchange, "1");
        group.Commit(moving);
        while (cluster.Writes(moving).Step()) {}
        const bool moves = reached.get_future().wait_for(2min) == std::future_status::ready;
        // It fails here if the member refuses to vote now.
        if (moves) group.Lead(group.voter());
        released.set_value();
        Need(moves, "the member does not move the tables one after the other");
        assert(cluster.Writes(moving).AwaitTableChange());
    }
    cluster.Writes(moving).SetTableChangeHookForTests({});
    group.Settle();
    ExpectChanged(group, before, true, line);
}

// The syncs without which a member goes on. Every other one that fails has to stop it.
bool CanDoWithout(const std::string& line, const std::filesystem::path& path) {
    // The last record of a closed table, for servers that only read. The next start
    // recovers the table without it.
    if (path.filename().string().starts_with("chunkdb.snapshot")) return true;
    // A start builds an index again from the blocks.
    const auto within = [&](std::string_view directory) {
        return std::ranges::any_of(path, [&](const std::filesystem::path& part) { return part.string() == directory; });
    };
    if (within(kIndexesDirectoryName)) return true;
    // A change of an index syncs the directory of its table once more before it gives up.
    if (line.find(" INDEX ") != std::string::npos && path.parent_path().filename() == "tables") return true;
    // Nothing of a dropped table is needed again.
    constexpr std::string_view kDrop = "DROP TABLE ";
    const auto drop = line.find(kDrop);
    return drop != std::string::npos && within(std::string_view(line).substr(drop + kDrop.size()));
}

void ExpectStopped(const std::string& line, const std::optional<std::filesystem::path>& path, bool failed) {
    if (failed) Need(path.has_value(), "the member failed without a failed sync");
    else if (path) Need(CanDoWithout(line, *path), "the member went on without the sync of " + path->string());
}

// A sync of the leader fails after the group has decided the change. The leader stops
// and cannot say that the change is made, although it is, and its start finishes it.
// The others get the change later. Returns what was not synced.
std::optional<std::filesystem::path> FailOnLeader(Trio& group, const std::string& line, const Fault& fault) {
    group.Write();
    const auto failing = group.leader();
    const auto before = group.State(failing);
    std::optional<std::filesystem::path> path;
    {
        const FailedSync failure(group.cluster(), failing, fault);
        std::optional<txn_test::ScopedEnv> missing;
        if (!fault.exchange) missing.emplace(kNoExchange, "1");
        const std::vector<std::size_t> others{group.voter(), group.third()};
        std::string reply;
        {
            const auto statement = group.Begin(line);
            reply = group.Finish(*statement, others, others);
        }
        path = failure.path();
        const bool failed = group.cluster().Writes(failing).Failed();
        ExpectStopped(line, path, failed);
        if (failed) {
            Need(reply.find("OUTCOME_UNKNOWN stage=replication_quorum reason=storage") != std::string::npos, "got " + reply);
            group.Lead(group.voter());
            group.Restart(failing);
        } else {
            Need(Succeeded(reply), "got " + reply);
        }
    }
    group.Settle();
    ExpectChanged(group, before, true, line);
    return path;
}

// The same on a member that follows. The others go on without it.
std::optional<std::filesystem::path> FailOnFollower(Trio& group, const std::string& line, const Fault& fault) {
    group.Write();
    const auto failing = group.third();
    const auto before = group.State(group.leader());
    std::optional<std::filesystem::path> path;
    {
        const FailedSync failure(group.cluster(), failing, fault);
        const std::vector<std::size_t> others{group.voter(), failing};
        {
            const auto statement = group.Begin(line);
            const auto reply = group.Finish(*statement, others, others);
            Need(Succeeded(reply), "got " + reply);
        }
        // The next swap of any member takes it.
        std::optional<txn_test::ScopedEnv> missing;
        if (!fault.exchange) missing.emplace(kNoExchange, "1");
        group.Commit(failing);
        group.cluster().Drain(failing);
        path = failure.path();
        const bool failed = group.cluster().Writes(failing).Failed();
        ExpectStopped(line, path, failed);
        if (failed) group.Restart(failing);
    }
    group.Settle();
    ExpectChanged(group, before, true, line);
    return path;
}

using FailOnce = std::optional<std::filesystem::path> (*)(Trio& group, const std::string& line, const Fault& fault);

// More syncs than any change has.
constexpr unsigned int kManySyncs = 400U;

void EveryFailedSync(Cells& cells, FailOnce fail) {
    std::unique_ptr<Trio> group;
    unsigned int round = 0U;
    // `once` is for changes that nothing takes back.
    const auto every = [&](const Pair& pair, const std::function<std::unique_ptr<Trio>()>& found, bool once) {
        for (const bool before : {false, true}) {
            // The turn of a leader begins with the marker.
            if (before && fail == FailOnLeader) continue;
            unsigned int which = 0U;
            for (bool more = true; more && !cells.Enough();) {
                more = false;
                ++which;
                for (const auto& line : pair.statements(++round)) {
                    if (!group) group = found();
                    const auto name = line + (pair.exchange ? "" : ", no exchange") + ", sync " + std::to_string(which) +
                        (before ? " before the marker" : "");
                    const bool made = cells.Make(name, [&] {
                        Need(which < kManySyncs, "the change has no end of syncs");
                        const auto path = fail(*group, line, {.which = which, .before = before, .exchange = pair.exchange});
                        if (!before && which == 1U) Need(path && IsMarker(*path), "the first sync is not that of the marker");
                        if (!path) return;
                        more = true;
                        std::fprintf(stderr, "  failed for %s\n", path->string().c_str());
                    });
                    if (!made || once) group.reset();
                    if (made) continue;
                    more = which < kManySyncs;
                    break;
                }
            }
        }
    };
    const auto usual = [] { return std::make_unique<Trio>(kSeed); };
    for (const auto& pair : Pairs()) every(pair, usual, false);
#ifndef _WIN32
    const Statements swaps{"SWAP TABLES t, other", "SWAP TABLES t, other"};
    every({.statements = [swaps](unsigned int) { return swaps; }, .exchange = false}, usual, false);
#endif
    group.reset();
    every({.statements = [](unsigned int) { return Statements{Enable(kFeatures[0])}; }},
        [] { return std::make_unique<Trio>(Statements{}, kLacking); }, true);
}

}  // namespace

int main(int argc, char** argv) {
    const std::string_view mode = argc == 2 ? argv[1] : "";
    Cells cells;
    if (mode == "--all-servers") {
        EveryChangeSurvivesTheEndOfAllServers(cells);
    } else if (mode == "--leader-syncs") {
        EveryFailedSync(cells, FailOnLeader);
    } else if (mode == "--follower-syncs") {
        EveryFailedSync(cells, FailOnFollower);
    } else {
        ANewLeaderDecidesEveryChange(cells);
        for (const bool copies : {false, true})
            (void)cells.Make(std::string("a member that was away gets everything ") + (copies ? "with a copy" : "from the log"),
                [&] { AMemberThatWasAwayHasEveryChange(copies); });
        (void)cells.Make("a member votes while it moves tables", AMemberVotesWhileItMovesTables);
    }
    return cells.Report();
}
