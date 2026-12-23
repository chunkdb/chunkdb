// Commits over several tables in a WAL archive: a restore holds each of them
// in all of its tables or in none, at every seal and at every time.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <latch>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "archive_txn_cuts.hpp"
#include "backup.hpp"
#include "checkpoint.hpp"
#include "child_process.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "feed_slots.hpp"
#include "feed_test_utils.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"
#include "verify.hpp"
#include "wait_test_hook.hpp"
#include "wal_archive.hpp"

namespace chunkdb {
struct WalArchiveTestAccess {
    static void Stop(TableCatalog& catalog) { catalog.archiver_->Stop(false); }
    static void SetTimePause(TableCatalog& catalog, std::chrono::milliseconds limit) {
        auto& archiver = *catalog.archiver_;
        std::lock_guard lock(archiver.pass_mutex_);
        archiver.time_pause_limit_ = limit;
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using Names = std::vector<std::string>;
using Parameters = std::vector<std::optional<std::string>>;

// The cuts alone.

StoreId Epoch(std::uint8_t number) {
    StoreId id{};
    id.front() = number;
    return id;
}

CommitTxn Commit(std::uint64_t txn, const std::vector<std::uint8_t>& tables) {
    CommitTxn commit;
    commit.id = txn;
    for (const auto table : tables) commit.tables.push_back({"t" + std::to_string(table), Epoch(table)});
    return commit;
}

struct Cuts {
    ArchiveTxnLists lists;
    ArchiveTxnCatalog catalog;
    std::vector<ArchiveTxnTable> tables;

    void Table(std::uint8_t number, std::uint64_t cut, std::uint64_t sealed_txn) {
        ArchiveTxnTable table;
        table.epoch = Epoch(number);
        table.name = "t" + std::to_string(number);
        table.cut = cut;
        table.sealed_txn = sealed_txn;
        tables.push_back(std::move(table));
        catalog.epochs.insert(Epoch(number));
        catalog.last_txn = std::max(catalog.last_txn, sealed_txn);
    }
    // The frame of one table in a commit that changed `all`.
    void Frame(std::uint8_t number, std::uint64_t revision, std::uint64_t txn, const std::vector<std::uint8_t>& all) {
        const auto epoch = Epoch(number);
        for (auto& table : tables)
            if (table.epoch == epoch) table.commits.push_back({txn, revision, lists.Intern(Commit(txn, all))});
    }
    [[nodiscard]] ArchiveTxnReport Align() { return AlignArchiveTxnCuts(catalog, tables); }
    [[nodiscard]] std::vector<std::uint64_t> Result() const {
        std::vector<std::uint64_t> cuts;
        for (const auto& table : tables) cuts.push_back(table.cut);
        return cuts;
    }
    [[nodiscard]] std::string Damage() {
        try { (void)Align(); }
        catch (const std::runtime_error& error) { return error.what(); }
        return {};
    }
};

void CutsFollowEachOther() {
    // Table 4 is newer than the catalog, so commit 5 cannot stay in table 2.
    // Commit 6 goes with it, also from table 3. There commit 7 is later than
    // commit 6, so it goes as well, also from table 1.
    Cuts cuts;
    cuts.Table(1U, 40U, 3U);
    cuts.Table(2U, 99U, 3U);
    cuts.Table(3U, 99U, 3U);
    cuts.Frame(1U, 10U, 1U, {1U, 2U});
    cuts.Frame(2U, 10U, 1U, {1U, 2U});
    cuts.Frame(1U, 30U, 7U, {1U, 3U});
    cuts.Frame(3U, 30U, 7U, {1U, 3U});
    cuts.Frame(3U, 20U, 6U, {2U, 3U});
    cuts.Frame(2U, 25U, 6U, {2U, 3U});
    cuts.Frame(2U, 20U, 5U, {2U, 4U});
    const auto report = cuts.Align();
    assert((cuts.Result() == std::vector<std::uint64_t>{29U, 19U, 19U}));
    const std::vector<ArchiveMovedCut> moved{{"t1", 40U, 29U, 7U}, {"t2", 99U, 19U, 5U}, {"t3", 99U, 19U, 6U}};
    assert(report.moved == moved && report.split.empty());

    // The same cuts are stable.
    assert(cuts.Align().moved.empty());
}

void AbsentTables() {
    ArchiveTxnCatalog catalog;
    catalog.last_txn = 10U;
    catalog.epochs = {Epoch(1U)};
    catalog.later = {Epoch(3U)};
    using enum ArchiveTxnAbsence;
    const auto classify = [&](bool follower, std::uint64_t txn, std::uint8_t table) {
        return ClassifyArchiveTxnAbsence(catalog, follower, txn, Epoch(table));
    };
    assert(classify(false, 5U, 1U) == kSplit && classify(false, 11U, 1U) == kSplit);
    assert(classify(false, 10U, 2U) == kWhole && classify(false, 11U, 2U) == kLater);
    // The transactions of a follower say nothing. Only the seals do.
    assert(classify(true, 5U, 1U) == kSplit);
    assert(classify(true, 500U, 2U) == kWhole && classify(true, 5U, 3U) == kLater);
    catalog.unknown_epoch = true;
    assert(classify(false, 10U, 2U) == kSplit && classify(false, 11U, 2U) == kLater && classify(true, 5U, 2U) == kSplit);
    // A restore of one table leaves out the newer tables too.
    catalog.unknown_epoch = false;
    catalog.one_table = true;
    assert(classify(false, 10U, 2U) == kWhole && classify(false, 11U, 2U) == kSplit && classify(true, 5U, 3U) == kSplit);

    Cuts cuts;
    cuts.Table(1U, 50U, 10U);
    cuts.catalog.epochs.insert(Epoch(2U));
    cuts.Frame(1U, 10U, 4U, {1U, 2U});
    cuts.Frame(1U, 20U, 5U, {1U, 3U});
    cuts.Frame(1U, 60U, 6U, {1U, 2U});
    const auto report = cuts.Align();
    assert(report.moved.empty() && report.split == std::set<std::uint64_t>{4U} && cuts.tables.front().cut == 50U);

    // A follower table can be behind another one at any transaction.
    Cuts followers;
    followers.Table(1U, 50U, 100U);
    followers.Table(2U, 50U, 100U);
    for (auto& table : followers.tables) table.follower = true;
    followers.Frame(1U, 10U, 4U, {1U, 2U});
    followers.Frame(2U, 10U, 4U, {1U, 2U});
    followers.Frame(1U, 20U, 9U, {1U, 2U});
    const auto behind = followers.Align();
    assert(behind.moved.size() == 1U && (followers.Result() == std::vector<std::uint64_t>{19U, 50U}));
}

void DamagedCommits() {
    const auto damaged = [](std::uint64_t cut, const std::function<void(Cuts&)>& frames) {
        Cuts cuts;
        cuts.Table(1U, cut, 10U);
        cuts.Table(2U, 50U, 10U);
        frames(cuts);
        return cuts.Damage();
    };
    const auto missing = [](Cuts& cuts) { cuts.Frame(1U, 10U, 4U, {1U, 2U}); };
    assert(damaged(50U, missing).find("transaction 4 has no frame in table 't2'") != std::string::npos);
    // The cut excludes the commit, so the missing frame does not matter.
    assert(damaged(9U, missing).empty());
    assert(damaged(50U, [](Cuts& cuts) {
        cuts.Frame(1U, 10U, 4U, {1U, 2U});
        cuts.Frame(2U, 10U, 4U, {1U, 2U, 3U});
    }).find("names other tables") != std::string::npos);
    assert(damaged(50U, [](Cuts& cuts) {
        cuts.Frame(1U, 10U, 4U, {1U, 3U});
        cuts.Frame(1U, 11U, 3U, {1U, 3U});
    }).find("out of order") != std::string::npos);
    assert(damaged(50U, [](Cuts& cuts) { cuts.Frame(1U, 10U, 4U, {2U, 3U}); }).find("does not name its own") != std::string::npos);
}

// Compares the cuts with the best ones among all combinations.
void CutsMatchASearch() {
    constexpr std::uint8_t kTables = 4U;
    constexpr std::uint8_t kLaterTable = 9U, kDroppedTable = 8U;
    std::mt19937 random(488U);
    const auto below = [&](std::uint32_t bound) { return static_cast<std::uint32_t>(random() % bound); };
    std::size_t moved = 0U;
    for (int round = 0; round < 2000; ++round) {
        struct Model {
            std::map<std::uint8_t, std::uint64_t> revisions{};
            bool later = false;
        };
        std::vector<Model> commits;
        std::map<std::uint8_t, std::uint64_t> clock;
        for (std::uint32_t i = 0U; i < 1U + below(8U); ++i) {
            Model commit;
            while (commit.revisions.size() < 2U)
                for (std::uint8_t table = 1U; table <= kTables; ++table)
                    if (below(3U) == 0U) commit.revisions[table] = 0U;
            for (auto& entry : commit.revisions) entry.second = clock[entry.first] += 1U + below(3U);
            commit.later = below(12U) == 0U;
            commits.push_back(std::move(commit));
        }
        Cuts cuts;
        std::map<std::uint8_t, std::uint64_t> bound;
        // Every table has all commits through this one.
        std::uint64_t sealed = commits.size();
        for (std::uint8_t table = 1U; table <= kTables; ++table) {
            bound[table] = below(static_cast<std::uint32_t>(clock[table]) + 2U);
            for (std::size_t i = 0U; i < commits.size(); ++i) {
                const auto entry = commits[i].revisions.find(table);
                if (entry != commits[i].revisions.end() && entry->second > bound[table])
                    sealed = std::min<std::uint64_t>(sealed, i);
            }
        }
        // A table newer than the catalog appears only after its last transaction.
        std::uint64_t catalog = sealed;
        for (std::size_t i = 0U; i < commits.size(); ++i)
            if (commits[i].later) catalog = std::min<std::uint64_t>(catalog, i);
        std::vector<std::vector<std::uint64_t>> choices;
        for (std::uint8_t table = 1U; table <= kTables; ++table) {
            const auto cut = below(static_cast<std::uint32_t>(bound[table]) + 1U);
            cuts.Table(table, cut, sealed);
            auto& choice = choices.emplace_back();
            for (std::uint64_t value = 0U; value <= cut; ++value) choice.push_back(value);
        }
        cuts.catalog.last_txn = catalog;
        for (std::size_t i = 0U; i < commits.size(); ++i) {
            std::vector<std::uint8_t> all;
            for (const auto& entry : commits[i].revisions) all.push_back(entry.first);
            if (commits[i].later) all.push_back(kLaterTable);
            else if (i < catalog && below(4U) == 0U) all.push_back(kDroppedTable);
            for (const auto& entry : commits[i].revisions)
                if (entry.second <= bound[entry.first]) cuts.Frame(entry.first, entry.second, i + 1U, all);
        }

        const auto whole = [&](const std::vector<std::uint64_t>& candidate) {
            return std::all_of(commits.begin(), commits.end(), [&](const Model& commit) {
                const auto included = std::count_if(commit.revisions.begin(), commit.revisions.end(),
                    [&](const auto& entry) { return entry.second <= candidate[entry.first - 1U]; });
                return included == 0 ||
                    (!commit.later && static_cast<std::size_t>(included) == commit.revisions.size());
            });
        };
        std::vector<std::uint64_t> best(kTables, 0U);
        std::vector<std::size_t> digits(kTables, 0U);
        for (bool more = true; more;) {
            std::vector<std::uint64_t> candidate;
            for (std::size_t i = 0U; i < kTables; ++i) candidate.push_back(choices[i][digits[i]]);
            if (whole(candidate))
                for (std::size_t i = 0U; i < kTables; ++i) best[i] = std::max(best[i], candidate[i]);
            more = false;
            for (std::size_t i = 0U; i < kTables && !more; ++i) {
                more = ++digits[i] < choices[i].size();
                if (!more) digits[i] = 0U;
            }
        }
        const auto report = cuts.Align();
        assert(report.split.empty() && cuts.Result() == best);
        moved += report.moved.size();
    }
    assert(moved > 100U);
}

// Through a server.

bool HasSharedLog(const FeatureFlags& features) { return (features.incompat & kFeatureSharedDurabilityLog) != 0U; }

CatalogConfig PlainConfig(const std::filesystem::path& data) {
    CatalogConfig config;
    config.data_dir = data;
    return config;
}

CatalogConfig ArchiveConfig(const std::filesystem::path& root) {
    auto config = PlainConfig(root / "data");
    config.wal_archive.directory = root / "archive";
    config.wal_archive.interval = std::chrono::hours(24);
    return config;
}

std::uint64_t Field(const std::string& reply, const std::string& name) {
    const auto key = "$" + std::to_string(name.size()) + "\r\n" + name + "\r\n:";
    const auto at = reply.find(key);
    test::RequireReply(at != std::string::npos, reply, "a reply with " + name);
    return std::stoull(reply.substr(at + key.size()));
}

// One change of the block (x, 0) in one or several tables.
struct Change {
    // Zero for a change of one table.
    std::uint64_t txn = 0U;
    std::map<std::string, std::uint64_t> revisions{};
    std::int64_t x = 0;
    std::uint32_t value = 0U;
    std::uint64_t time_ms = 0U;
    // Empty for a commit without a request ID.
    std::string id{};
};

struct Server {
    std::shared_ptr<TableCatalog> catalog;
    CommandEngine engine;
    SessionState session;
    // Set to give each commit of Write an ID.
    bool with_ids = false;
    std::uint64_t next_id = 0U;

    explicit Server(const CatalogConfig& config)
        : catalog(std::make_shared<TableCatalog>(config)), engine(EngineConfig{.require_auth = false}, catalog) {
        // The tests choose the moment of each pass.
        if (config.wal_archive.enabled()) WalArchiveTestAccess::Stop(*catalog);
        assert(Run("HELLO 3").starts_with('%'));
    }
    std::string Run(const std::string& statement, const Parameters& parameters = {}) {
        return engine.Execute(session, statement + "\r\n", parameters);
    }
    // A synced table has a shared durability log.
    void Create(const Names& names, bool synced = false) {
        for (const auto& name : names) {
            feed_test::ExpectReply(Run("CREATE TABLE " + name + " (n u32) CHUNK 1 x 1" +
                (synced ? " WITH durability_mode = 'fsync-wal'" : "")), "+OK\r\n");
            assert(HasSharedLog(Named(name).Acquire()->store().features()) == synced);
        }
    }
    Change Write(const Names& names, std::int64_t x, std::uint32_t value) {
        Change change;
        change.x = x;
        change.value = value;
        if (with_ids) change.id = "id-" + std::to_string(++next_id);
        const Parameters id = with_ids ? Parameters{change.id} : Parameters{};
        const std::string suffix = with_ids ? " ID $1" : "";
        const auto set = [&](const std::string& name) {
            return "SET BLOCK " + std::to_string(x) + " 0 IN " + name + " n = " + std::to_string(value);
        };
        if (names.size() == 1U) {
            change.revisions.emplace(names.front(), feed_test::VersionReply(Run(set(names.front()) + suffix, id)));
            return change;
        }
        std::vector<std::string> writes;
        for (const auto& name : names) writes.push_back(set(name));
        txn_test::BeginWithWrites([&] { return Run("BEGIN" + suffix, id); },
            [this](const std::string& line) { return Run(line); }, writes);
        const auto reply = Run("COMMIT");
        change.txn = Field(reply, "txn");
        for (const auto& name : names) change.revisions.emplace(name, Field(reply, name));
        return change;
    }
    // Returns the time that names the seal.
    std::uint64_t Pass() {
        catalog->RunArchivePass();
        const auto status = catalog->ArchiveStatus();
        assert(status && !status->error);
        return status->last_seal_ms;
    }
    [[nodiscard]] Table& Named(const std::string& name) const { return *catalog->Require(name); }
};

std::vector<WalArchiveRecord> Seals(const std::filesystem::path& root) {
    const auto directory = root / "archive" / WalArchiveDirectoryDirName(ReadDataDirManifest(root / "data")->data_dir_id);
    std::map<std::uint64_t, std::filesystem::path> paths;
    for (const auto& entry : std::filesystem::directory_iterator(directory))
        if (const auto stamp = ParseWalArchiveRecordName(entry.path().filename().string())) paths.emplace(*stamp, entry.path());
    std::vector<WalArchiveRecord> seals;
    for (const auto& entry : paths) seals.push_back(ReadWalArchiveRecord(entry.second));
    return seals;
}

void ExpectHealthyArchive(const std::filesystem::path& root) {
    std::ostringstream findings;
    const auto errors = VerifyWalArchive(root / "archive", findings).errors;
    if (errors != 0U) std::fprintf(stderr, "%s\n", findings.str().c_str());
    assert(errors == 0U);
}

using TableCuts = std::map<std::string, std::uint64_t>;

// Compares each restored table with the history through its cut, and each
// commit with the rule that it is whole or absent. The tables have a shared
// durability log if they were `synced`. Returns the cuts.
TableCuts CheckRestored(const std::filesystem::path& target, const Names& names, const std::vector<Change>& history,
    bool synced = false) {
    std::ostringstream findings;
    const auto errors = VerifyDataDirectory(target, findings).errors;
    if (errors != 0U) std::fprintf(stderr, "%s\n", findings.str().c_str());
    assert(errors == 0U);
    TableCuts cuts;
    for (const auto& name : names) {
        const auto manifest = ReadStoreManifest(target / "tables" / name);
        assert(manifest && manifest->lineage && HasSharedLog(manifest->features) == synced);
        cuts.emplace(name, manifest->lineage->fork_revision);
    }
    Server restored(PlainConfig(target));
    assert(restored.catalog->List().size() == names.size());
    for (const auto& name : names) assert(HasSharedLog(restored.Named(name).Acquire()->store().features()) == synced);
    for (const auto& cut : cuts) {
        for (std::int64_t x = 0; x < 3; ++x) {
            std::uint64_t latest = 0U;
            std::string expected = "_\r\n";
            for (const auto& change : history) {
                const auto revision = change.revisions.find(cut.first);
                if (change.x != x || revision == change.revisions.end() || revision->second > cut.second ||
                    revision->second < latest) continue;
                latest = revision->second;
                expected = "*1\r\n:" + std::to_string(change.value) + "\r\n";
            }
            feed_test::ExpectReply(restored.Run("GET BLOCK " + std::to_string(x) + " 0 FROM " + cut.first), expected);
        }
    }
    for (const auto& change : history) {
        std::size_t present = 0U, tables = 0U;
        for (const auto& revision : change.revisions) {
            const auto cut = cuts.find(revision.first);
            if (cut == cuts.end()) continue;
            ++tables;
            if (revision.second <= cut->second) ++present;
        }
        assert(present == 0U || present == tables);
        if (change.id.empty()) continue;
        // The result of an ID comes back exactly with all changes of its commit.
        const Parameters id{change.id};
        const auto reply = restored.Run("SHOW COMMIT $1", id);
        const bool held = present == change.revisions.size();
        test::RequireReply((reply != "_\r\n") == held, reply, held ? "a known ID" : "an unknown ID");
        if (!held) continue;
        for (const auto& revision : change.revisions) assert(Field(reply, revision.first) == revision.second);
    }
    return cuts;
}

bool Holds(const TableCuts& cuts, const Change& change) {
    return std::all_of(change.revisions.begin(), change.revisions.end(), [&](const auto& revision) {
        const auto cut = cuts.find(revision.first);
        return cut != cuts.end() && revision.second <= cut->second;
    });
}

// Runs `action` after the pass has chosen the seal revision of `table` and
// before it reaches the next table. The tables are sealed in name order.
class DuringSeal final : public FeedSlotTestHook {
  public:
    DuringSeal(Table& table, std::function<void()> action) : table_(table), action_(std::move(action)) {
        FeedSlotTestAccess::SetHook(table_, this);
    }
    ~DuringSeal() override { FeedSlotTestAccess::SetHook(table_, nullptr); }
    DuringSeal(const DuringSeal&) = delete;
    DuringSeal& operator=(const DuringSeal&) = delete;
    void Run(Point point, std::uint64_t) override {
        if (point != Point::kBeforeFlush || std::this_thread::get_id() != pass_thread_ || ran_) return;
        ran_ = true;
        std::async(std::launch::async, action_).get();
    }
    [[nodiscard]] bool ran() const noexcept { return ran_; }

  private:
    Table& table_;
    std::function<void()> action_;
    const std::thread::id pass_thread_ = std::this_thread::get_id();
    bool ran_ = false;
};

void SealKeepsWholeCommits() {
    test::ScopedTempDir temporary("chunkdb-archive-txn-seal");
    const auto root = std::filesystem::canonical(temporary.path());
    const Names names{"a", "b", "c"};
    Server server(ArchiveConfig(root));
    server.with_ids = true;
    server.Create(names);
    std::vector<Change> history;
    for (const auto& name : names) history.push_back(server.Write({name}, 0, 1U));
    (void)server.Pass();
    (void)server.catalog->BackupTo(root / "backup", {});
    const auto before = server.Write(names, 0, 2U);
    history.push_back(before);
    Change split, after, chained;
    std::uint64_t seal = 0U;
    {
        DuringSeal hook(server.Named("a"), [&] {
            split = server.Write({"a", "b"}, 1, 3U);
            after = server.Write({"b"}, 2, 4U);
            chained = server.Write({"b", "c"}, 1, 5U);
        });
        seal = server.Pass();
        assert(hook.ran());
    }
    for (const auto& change : {split, after, chained}) history.push_back(change);

    ArchiveTxnReport report;
    assert(RestoreArchiveSeal(root / "backup", root / "first", root / "archive", seal, false, &report).empty());
    const auto cuts = CheckRestored(root / "first", names, history);
    assert(Holds(cuts, before) && !Holds(cuts, split) && !Holds(cuts, after) && !Holds(cuts, chained));
    assert(report.split.empty() && report.moved.size() == 2U);
    assert(report.moved[0].table == "b" && report.moved[0].txn == split.txn &&
        report.moved[0].to == split.revisions.at("b") - 1U && report.moved[0].from >= chained.revisions.at("b"));
    assert(report.moved[1].table == "c" && report.moved[1].txn == chained.txn && report.moved[1].to == cuts.at("c"));

    const auto next = server.Pass();
    report = {};
    assert(RestoreArchiveSeal(root / "backup", root / "second", root / "archive", next, false, &report).empty());
    const auto complete = CheckRestored(root / "second", names, history);
    assert(report.moved.empty());
    for (const auto& change : history) assert(Holds(complete, change));
    ExpectHealthyArchive(root);
}

Names SomeTables(std::mt19937& random, const Names& names) {
    Names selected;
    while (selected.empty())
        for (const auto& name : names)
            if (random() % 2U == 0U) selected.push_back(name);
    return selected;
}

void EverySealMatchesTheHistory() {
    std::size_t moved = 0U;
    for (const auto seed : {1U, 2U, 3U}) {
        test::ScopedTempDir temporary("chunkdb-archive-txn-seals");
        const auto root = std::filesystem::canonical(temporary.path());
        const Names names{"a", "b", "c"};
        std::mt19937 random(seed);
        Server server(ArchiveConfig(root));
        server.with_ids = true;
        const bool synced = seed == 2U;
        server.Create(names, synced);
        std::vector<Change> history;
        std::uint32_t value = 0U;
        const auto write = [&](std::uint32_t count) {
            for (std::uint32_t i = 0U; i < count; ++i) {
                const auto x = static_cast<std::int64_t>(random() % 3U);
                history.push_back(server.Write(SomeTables(random, names), x, ++value));
            }
        };
        write(6U);
        (void)server.Pass();
        write(6U);
        (void)server.catalog->BackupTo(root / "backup", {});
        std::vector<std::pair<std::uint64_t, std::size_t>> seals;
        for (int pass = 0; pass < 6; ++pass) {
            write(5U);
            // The restore must hold at least what preceded the pass.
            const auto complete = history.size();
            DuringSeal first(server.Named("a"), [&] { write(3U); });
            DuringSeal second(server.Named("b"), [&] { write(3U); });
            seals.emplace_back(server.Pass(), complete);
            assert(first.ran() && second.ran());
        }
        ExpectHealthyArchive(root);
        for (const auto& [seal, complete] : seals) {
            const auto target = root / ("seal-" + std::to_string(seal));
            ArchiveTxnReport report;
            assert(RestoreArchiveSeal(root / "backup", target, root / "archive", seal, false, &report).empty());
            const auto cuts = CheckRestored(target, names, history, synced);
            for (std::size_t i = 0U; i < complete; ++i) assert(Holds(cuts, history[i]));
            assert(report.split.empty());
            moved += report.moved.size();
        }
    }
    assert(moved != 0U);
}

template <typename Restore>
void RefusesSplit(Restore&& restore, std::optional<std::uint64_t> txn = {}) {
    std::string message;
    try { restore(); }
    catch (const TableArgumentError& error) {
        assert(error.reason() == "split_transactions");
        message = error.what();
    }
    assert(message.find("--allow-split") != std::string::npos);
    assert(!txn || message.find(std::to_string(*txn)) != std::string::npos);
}

void OneTableNamesItsSplitCommits(const std::string& tool) {
    test::ScopedTempDir temporary("chunkdb-archive-txn-split");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto backup = root / "backup", archive = root / "archive";
    Server server(ArchiveConfig(root));
    server.Create({"a", "b", "c"});
    (void)server.Write({"a"}, 0, 1U);
    (void)server.Pass();
    // Only the backup's own WAL names this commit in the restored range.
    const auto backed_up = server.Write({"a", "b"}, 0, 2U);
    const auto cut = server.catalog->BackupTo(backup, {}).tables.front();
    assert(cut.name == "a" && cut.revision >= backed_up.revisions.at("a"));
    const auto archived = server.Write({"a", "c"}, 0, 3U);
    (void)server.Pass();

    const auto target = root / "target";
    const auto refuse = [&](std::uint64_t revision, std::uint64_t txn) {
        RefusesSplit([&] { (void)RestoreArchiveRevision(backup, target, archive, revision, "a"); }, txn);
        assert(std::filesystem::exists(target / kRestoreIncompleteName) && !std::filesystem::exists(target / "tables"));
    };
    refuse(cut.revision, backed_up.txn);
    refuse(archived.revisions.at("a"), archived.txn);
    // The same destination takes the explicit choice.
    ArchiveTxnReport report;
    assert(RestoreArchiveRevision(backup, target, archive, archived.revisions.at("a"), "a", nullptr, true, &report).revision ==
        archived.revisions.at("a"));
    assert(report.moved.empty() && (report.split == std::set<std::uint64_t>{backed_up.txn, archived.txn}));
    {
        Server restored(PlainConfig(target));
        feed_test::ExpectReply(restored.Run("GET BLOCK 0 0 FROM a"), "*1\r\n:3\r\n");
        assert(restored.catalog->List().size() == 1U);
    }

    // A dropped table takes nothing from a commit that preceded its drop.
    feed_test::ExpectReply(server.Run("DROP TABLE c"), "+OK\r\n");
    const auto last = server.Write({"a"}, 0, 4U);
    const auto seal = server.Pass();
    report = {};
    assert(RestoreArchiveRevision(backup, root / "dropped", archive, last.revisions.at("a"), "a", nullptr, true, &report).revision ==
        last.revisions.at("a"));
    assert(report.split == std::set<std::uint64_t>{backed_up.txn});
    report = {};
    assert(RestoreArchiveSeal(backup, root / "catalog", archive, seal, false, &report).empty());
    assert(report.moved.empty() && report.split.empty());

    const auto run = [&](const std::filesystem::path& destination, std::vector<std::string> options) {
        std::vector<std::string> arguments{backup.string(), destination.string(), "--archive", archive.string()};
        arguments.insert(arguments.end(), options.begin(), options.end());
        test::ChildProcess child(tool, arguments);
        const auto code = child.Wait();
        return std::pair{code, child.Output()};
    };
    const auto revision = std::to_string(last.revisions.at("a"));
    const auto refused = run(root / "tool", {"--until-revision", revision, "--table", "a"});
    test::RequireReply(refused.first == 1 && refused.second.find("give --allow-split") != std::string::npos, refused.second,
        "a refusal");
    const auto allowed = run(root / "tool", {"--until-revision", revision, "--table", "a", "--allow-split"});
    test::RequireReply(allowed.first == 0 &&
        allowed.second.find("split transactions: " + std::to_string(backed_up.txn)) != std::string::npos, allowed.second,
        "the split transaction");

    // The tool also names each moved cut.
    Change moved;
    std::uint64_t moved_seal = 0U;
    {
        DuringSeal hook(server.Named("a"), [&] { moved = server.Write({"a", "b"}, 0, 5U); });
        moved_seal = server.Pass();
        assert(hook.ran());
    }
    const auto sealed = run(root / "tool-seal", {"--seal-ms", std::to_string(moved_seal)});
    test::RequireReply(sealed.first == 0 && sealed.second.find("table b ends at revision " +
        std::to_string(moved.revisions.at("b") - 1U) + " instead of ") != std::string::npos &&
        sealed.second.find(": transaction " + std::to_string(moved.txn) + " is not whole") != std::string::npos,
        sealed.second, "the moved cut");
}

void SkippedTableSplitsItsCommits() {
    test::ScopedTempDir temporary("chunkdb-archive-txn-skipped");
    const auto root = std::filesystem::canonical(temporary.path());
    Server server(ArchiveConfig(root));
    server.Create({"a", "b"});
    (void)server.Pass();
    (void)server.catalog->BackupTo(root / "backup", {});
    const auto change = server.Write({"a", "b"}, 0, 7U);
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_TABLESET_REOPEN_FAIL_ONCE", "1");
        TableOptionsUpdate options;
        options.checkpoint_update_interval = 200U;
        assert(txn_test::Throws([&] { server.catalog->SetOptions("b", options); }));
    }
    assert(server.catalog->Fence("b"));
    server.catalog->RunArchivePass();
    const auto seal = Seals(root).back().captured_ms;
    const auto target = root / "restored";
    RefusesSplit([&] { (void)RestoreArchiveSeal(root / "backup", target, root / "archive", seal); }, change.txn);
    assert(!std::filesystem::exists(target));
    ArchiveTxnReport report;
    assert(RestoreArchiveSeal(root / "backup", target, root / "archive", seal, true, &report).size() == 1U);
    assert(report.split == std::set<std::uint64_t>{change.txn});
    Server restored(PlainConfig(target));
    feed_test::ExpectReply(restored.Run("GET BLOCK 0 0 FROM a"), "*1\r\n:7\r\n");
}

void MissingFrameIsDamage() {
    test::ScopedTempDir temporary("chunkdb-archive-txn-damage");
    const auto root = std::filesystem::canonical(temporary.path());
    Server server(ArchiveConfig(root));
    server.Create({"a", "b"});
    (void)server.Pass();
    (void)server.catalog->BackupTo(root / "backup", {});
    const auto change = server.Write({"a", "b"}, 0, 7U);
    (void)server.Pass();
    ExpectHealthyArchive(root);
    auto seal = Seals(root).back();
    const auto epoch = server.Named("b").store_id();
    const auto entry = std::find_if(seal.tables.begin(), seal.tables.end(), [&](const auto& table) { return table.epoch == epoch; });
    assert(entry != seal.tables.end() && std::erase_if(entry->files, [](const auto& file) { return file.name.starts_with("C_"); }) != 0U);
    SetWalArchiveCoverage(seal);
    AtomicWrite(root / "archive" / WalArchiveDirectoryDirName(seal.directory) / WalArchiveRecordName(seal.captured_ms),
        SerializeWalArchiveRecord(seal), true, true);

    std::ostringstream findings;
    assert(VerifyWalArchive(root / "archive", findings).errors == 1U);
    assert(findings.str().find("wal_archive_transaction_split") != std::string::npos);
    assert(findings.str().find("table 'b' has no frame of transaction " + std::to_string(change.txn)) != std::string::npos);
    std::string error;
    try { (void)RestoreArchiveSeal(root / "backup", root / "restored", root / "archive", seal.captured_ms, true); }
    catch (const std::runtime_error& failure) { error = failure.what(); }
    assert(error.find("WAL archive is damaged") != std::string::npos && !std::filesystem::exists(root / "restored"));
}

// A follower server archives the commits of its source, whose transactions the
// seals of this directory do not count.
void FollowersKeepWholeCommits() {
    test::ScopedTempDir temporary("chunkdb-archive-txn-followers");
    const auto root = std::filesystem::canonical(temporary.path());
    const Names names{"a", "b"};
    Server primary(PlainConfig(root / "primary"));
    primary.Create({"a", "b", "z"});
    Server server(ArchiveConfig(root));
    std::vector<std::unique_ptr<SessionState>> watches;
    for (const auto& name : names) {
        const auto epoch = StoreIdHex(primary.Named(name).store_id());
        feed_test::ExpectReply(server.Run("CREATE TABLE " + name + " (n u32) CHUNK 1 x 1 WITH follower = '" + epoch + "'"), "+OK\r\n");
        auto& watch = watches.emplace_back(std::make_unique<SessionState>());
        assert(primary.engine.Execute(*watch, "HELLO 3\r\n").starts_with('%'));
        (void)primary.engine.Execute(*watch, "WATCH " + name + " REPLICATION\r\n");
        assert(watch->watch);
    }
    std::vector<Change> history;
    const auto forward = [&](const Names& changed, std::int64_t x, std::uint32_t value) {
        const auto change = primary.Write(changed, x, value);
        std::string command = "APPLY GROUP";
        Parameters frames;
        for (std::size_t i = 0U; i < names.size(); ++i) {
            if (!change.revisions.contains(names[i])) continue;
            const auto push = feed_test::Next(*watches[i]->watch);
            assert(push->kind == FeedEntry::Kind::kReplication && push->protocol_frame);
            frames.emplace_back(*push->protocol_frame);
            command += " $" + std::to_string(frames.size());
        }
        feed_test::ExpectReply(server.Run(command, frames), "+applied\r\n");
        history.push_back(change);
        return change;
    };
    (void)forward(names, 0, 1U);
    (void)server.Pass();
    (void)server.catalog->BackupTo(root / "backup", {});
    const auto before = forward(names, 0, 2U);
    Change during;
    std::uint64_t seal = 0U;
    {
        DuringSeal hook(server.Named("a"), [&] { during = forward(names, 1, 3U); });
        seal = server.Pass();
        assert(hook.ran());
    }
    ArchiveTxnReport report;
    assert(RestoreArchiveSeal(root / "backup", root / "first", root / "archive", seal, false, &report).empty());
    const auto cuts = CheckRestored(root / "first", names, history);
    assert(Holds(cuts, before) && !Holds(cuts, during));
    assert(report.moved.size() == 1U && report.moved.front().table == "b" && report.moved.front().txn == during.txn);

    // This server never had the table z.
    const auto partial = forward({"a", "z"}, 2, 4U);
    const auto next = server.Pass();
    report = {};
    assert(RestoreArchiveSeal(root / "backup", root / "second", root / "archive", next, false, &report).empty());
    assert(report.moved.empty() && report.split.empty());
    const auto complete = CheckRestored(root / "second", names, history);
    assert(Holds(complete, during) && complete.at("a") >= partial.revisions.at("a"));
    ExpectHealthyArchive(root);
}

#ifdef CHUNKDB_FAILPOINTS
std::atomic<std::uint64_t> test_time_ms{1000U};

struct TestClock {
    TestClock() {
        test_time_ms.store(1000U);
        SetUnixMillisClockForTests(+[] { return test_time_ms.load(); });
    }
    ~TestClock() { SetUnixMillisClockForTests(nullptr); }
    std::uint64_t Advance(std::uint64_t ms) const { return test_time_ms += ms; }
};

CatalogConfig TimeArchiveConfig(const std::filesystem::path& root) {
    TableCatalog catalog(PlainConfig(root / "data"));
    assert(catalog.EnableFeature("wal_archive_time"));
    return ArchiveConfig(root);
}

// A table that never rests gets its time bound from a pause, which ends in
// time also when a lease outlives it.
void APauseCertifiesABusyTable() {
    test::ScopedTempDir temporary("chunkdb-archive-txn-pause");
    const auto root = std::filesystem::canonical(temporary.path());
    Server server(TimeArchiveConfig(root));
    server.Create({"a"});
    std::vector<Change> history{server.Write({"a"}, 0, 1U)};
    auto& table = server.Named("a");
    const auto bound = [&] {
        (void)server.Pass();
        const auto status = server.catalog->ArchiveStatus();
        assert(status->tables.size() == 1U);
        return status->tables.front().time_bound_ms;
    };
    assert(bound() != 0U);
    (void)server.catalog->BackupTo(root / "backup", {});
    auto lease = table.Acquire();
    assert(lease);
    {
        const WaitTestHook pauses(WaitTestHook::Point::kLeases);
        for (int pass = 0; pass < 3; ++pass) assert(bound() == 0U);
        assert(pauses.count() == 0U);
        assert(bound() == 0U && pauses.count() == 1U);
        // The table serves again, and the next passes leave it alone.
        history.push_back(server.Write({"a"}, 0, 2U));
        for (int pass = 0; pass < 3; ++pass) assert(bound() == 0U);
        assert(pauses.count() == 1U);
    }

    WalArchiveTestAccess::SetTimePause(*server.catalog, std::chrono::minutes(1));
    std::promise<void> paused;
    auto release = std::async(std::launch::async, [&, pause = paused.get_future()] {
        pause.wait();
        std::promise<void> blocked;
        const auto refused = blocked.get_future();
        auto late = std::async(std::launch::async, [&] {
            const WaitTestHook wait(WaitTestHook::Point::kTableBusy, &blocked);
            assert(table.Acquire());
        });
        // No lease starts in the pause. It ends with the last one before it.
        refused.wait();
        lease.reset();
        late.get();
    });
    std::uint64_t certified = 0U;
    {
        const WaitTestHook wait(WaitTestHook::Point::kLeases, &paused);
        certified = bound();
    }
    assert(certified != 0U);
    release.get();
    history.push_back(server.Write({"a"}, 0, 3U));
    (void)server.Pass();
    assert(RestoreArchiveTime(root / "backup", root / "restored", root / "archive", certified - 1U).size() == 1U);
    const auto cuts = CheckRestored(root / "restored", {"a"}, history);
    assert(Holds(cuts, history[1]) && !Holds(cuts, history[2]));
}

void EveryTimeMatchesTheHistory(bool synced) {
    const TestClock clock;
    test::ScopedTempDir temporary("chunkdb-archive-txn-times");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto backup = root / "backup", archive = root / "archive";
    const Names names{"a", "b", "c"};
    std::mt19937 random(4U);
    Server server(TimeArchiveConfig(root));
    server.with_ids = true;
    server.Create(names, synced);
    std::vector<Change> history;
    std::uint32_t value = 0U;
    const auto write = [&](const Names& changed, std::int64_t x) {
        const auto time = clock.Advance(10U);
        auto change = server.Write(changed, x, ++value);
        change.time_ms = time;
        history.push_back(change);
        return change;
    };
    const auto some = [&](std::uint32_t count) {
        for (std::uint32_t i = 0U; i < count; ++i)
            (void)write(SomeTables(random, names), static_cast<std::int64_t>(random() % 3U));
    };
    some(6U);
    (void)clock.Advance(10U);
    (void)server.Pass();
    some(4U);
    const auto oldest = clock.Advance(10U);
    (void)server.catalog->BackupTo(backup, {});
    for (int pass = 0; pass < 4; ++pass) {
        some(8U);
        (void)clock.Advance(10U);
        (void)server.Pass();
    }
    const auto newest = test_time_ms.load();
    const auto restore = [&](std::uint64_t time, const Names& expected, ArchiveTxnReport& report) {
        const auto target = root / ("time-" + std::to_string(time));
        assert(RestoreArchiveTime(backup, target, archive, time, {}, false, &report).size() == expected.size());
        return CheckRestored(target, expected, history, synced);
    };
    for (int i = 0; i < 12; ++i) {
        const auto time = oldest + random() % (newest - oldest);
        if (std::filesystem::exists(root / ("time-" + std::to_string(time)))) continue;
        ArchiveTxnReport report;
        const auto cuts = restore(time, names, report);
        // Each commit has one time, so no cut has to move.
        assert(report.moved.empty() && report.split.empty());
        for (const auto& change : history) assert(Holds(cuts, change) == (change.time_ms <= time));
    }

    // The catalog of the last seal does not have the table d yet. So a commit
    // with d leaves, and the later commits of its other table with it.
    server.Create({"d"}, synced);
    const auto newer = write({"a", "d"}, 0);
    const auto chained = write({"a", "b"}, 0);
    const auto kept = write({"c"}, 0);
    const auto between = clock.Advance(5U);
    (void)clock.Advance(50U);
    const auto listed = server.Pass();
    (void)clock.Advance(50U);
    (void)server.Pass();
    ArchiveTxnReport report;
    const auto cuts = restore(between, names, report);
    assert(!Holds(cuts, chained) && Holds(cuts, kept) && cuts.at("a") == newer.revisions.at("a") - 1U);
    assert(report.moved.size() == 2U && report.moved[0].table == "a" && report.moved[0].txn == newer.txn &&
        report.moved[1].table == "b" && report.moved[1].txn == chained.txn);
    report = {};
    const auto complete = restore(listed, {"a", "b", "c", "d"}, report);
    assert(report.moved.empty());
    for (const auto& change : history) assert(Holds(complete, change));

    // One table alone.
    const auto target = root / "one-table";
    RefusesSplit([&] { (void)RestoreArchiveTime(backup, target, archive, listed, "a"); });
    report = {};
    assert(RestoreArchiveTime(backup, target, archive, listed, "a", true, &report).size() == 1U);
    assert(report.split.contains(newer.txn) && report.split.contains(chained.txn));
    ExpectHealthyArchive(root);
}

// The restore of one table never ends early for a commit with a table that is
// newer than the catalog. It refuses, as for any other table it leaves out.
void OneTableAndANewerTable() {
    const TestClock clock;
    test::ScopedTempDir temporary("chunkdb-archive-txn-newer");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto backup = root / "backup", archive = root / "archive", target = root / "one-table";
    Server server(TimeArchiveConfig(root));
    server.Create({"a"});
    std::vector<Change> history;
    history.push_back(server.Write({"a"}, 0, 1U));
    (void)clock.Advance(100U);
    (void)server.Pass();
    (void)clock.Advance(100U);
    (void)server.catalog->BackupTo(backup, {});
    (void)clock.Advance(100U);
    server.Create({"d"});
    const auto newer = server.Write({"a", "d"}, 0, 2U);
    history.push_back(newer);
    (void)clock.Advance(100U);
    history.push_back(server.Write({"a"}, 1, 3U));
    const auto time = clock.Advance(100U);
    (void)clock.Advance(100U);
    (void)server.Pass();

    RefusesSplit([&] { (void)RestoreArchiveTime(backup, target, archive, time, "a"); }, newer.txn);
    // The refused target holds the claim of the restore and no data, and the
    // same request can use it again.
    assert(std::filesystem::exists(target / kRestoreIncompleteName) && !std::filesystem::exists(target / "tables"));
    ArchiveTxnReport report;
    assert(RestoreArchiveTime(backup, target, archive, time, "a", true, &report).size() == 1U);
    assert(report.moved.empty() && report.split == std::set<std::uint64_t>{newer.txn});
    const auto cuts = CheckRestored(target, {"a"}, history);
    for (const auto& change : history) assert(cuts.at("a") >= change.revisions.at("a"));
}

// The catalog seal is older than the feature. The frames of the archive, or of
// a backup taken since, already name their commits.
void FeatureEnabledAfterTheSeal() {
    const TestClock clock;
    test::ScopedTempDir temporary("chunkdb-archive-txn-feature");
    const auto root = std::filesystem::canonical(temporary.path());
    const auto config = TimeArchiveConfig(root);
    auto legacy = *ReadDataDirManifest(config.data_dir);
    legacy.features.incompat &= ~kFeatureCommitGroups;
    legacy.commit_owner.reset();
    AtomicWrite(DataDirManifestPath(config.data_dir), SerializeDataDirManifest(legacy), true, true);
    assert(std::filesystem::remove(config.data_dir / "chunkdb.groups.owner"));

    const Names names{"a", "b"};
    Server server(config);
    server.Create(names);
    std::vector<Change> history;
    for (const auto& name : names) history.push_back(server.Write({name}, 0, 1U));
    (void)clock.Advance(100U);
    (void)server.Pass();
    (void)clock.Advance(100U);
    (void)server.catalog->BackupTo(root / "older", {});
    assert(server.catalog->EnableFeature("commit_groups"));
    (void)clock.Advance(100U);
    history.push_back(server.Write(names, 0, 2U));
    (void)clock.Advance(100U);
    (void)server.catalog->BackupTo(root / "newer", {});
    const auto time = clock.Advance(100U);
    (void)clock.Advance(100U);
    (void)server.Pass();
    for (const auto* backup : {"older", "newer"}) {
        const auto target = root / (std::string(backup) + "-restored");
        assert(RestoreArchiveTime(root / backup, target, root / "archive", time).size() == names.size());
        const auto cuts = CheckRestored(target, names, history);
        for (const auto& change : history) assert(Holds(cuts, change));
    }
}
#endif

// Two sessions commit to both tables while the archiver runs, until the parent
// ends the process. Each session logs what the server acknowledged.
constexpr std::size_t kSessions = 2U;

std::string LoadId(std::size_t session, std::uint64_t value) {
    return std::to_string(session) + "-" + std::to_string(value);
}

std::filesystem::path LogPath(const std::filesystem::path& root, std::size_t session) {
    return root / ("log-" + std::to_string(session));
}

int RunLoad(const std::filesystem::path& root, std::uint32_t first) {
    auto config = ArchiveConfig(root);
    config.wal_archive.interval = std::chrono::milliseconds(100);
    const auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    std::latch committed(static_cast<std::ptrdiff_t>(kSessions));
    std::array<std::atomic<std::int64_t>, kSessions> longest_ms{};
    std::vector<std::thread> writers;
    for (std::size_t i = 0U; i < kSessions; ++i) {
        writers.emplace_back([&, i] {
            SessionState session;
            const auto run = [&](const std::string& statement) { return engine.Execute(session, statement + "\r\n"); };
            assert(run("HELLO 3").starts_with('%'));
            std::ofstream log(LogPath(root, i), std::ios::app);
            for (auto value = first;; ++value) {
                const Parameters id{LoadId(i, value)};
                const auto started = std::chrono::steady_clock::now();
                std::vector<std::string> writes;
                for (const auto* name : {"a", "b"})
                    writes.push_back("SET BLOCK " + std::to_string(i) + " 0 IN " + name + " n = " + std::to_string(value));
                txn_test::BeginWithWrites([&] { return engine.Execute(session, "BEGIN ID $1\r\n", id); }, run, writes);
                log << Field(run("COMMIT"), "txn") << ' ' << value << '\n' << std::flush;
                assert(log);
                const auto spent = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
                longest_ms[i] = std::max<std::int64_t>(longest_ms[i], spent.count());
                if (value == first) committed.count_down();
            }
        });
    }
    committed.wait();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(50);
    std::map<std::string, std::set<std::uint64_t>> bounds;
    const auto certified = [&] {
        return bounds.size() == 2U && std::all_of(bounds.begin(), bounds.end(), [](const auto& table) { return table.second.size() >= 3U; });
    };
    std::uint64_t seen = 0U;
    for (int seals = 0; seals < 6 || !certified();) {
        if (std::chrono::steady_clock::now() >= deadline) {
            std::fprintf(stderr, "the tables got too few time certificates in %d seals under load\n", seals);
            ExitAbruptly(3);
        }
        const auto status = catalog->ArchiveStatus();
        assert(status && !status->error);
        if (status->last_seal_ms != seen) {
            // The passes of the first two can have begun before the load.
            if (++seals > 2)
                for (const auto& table : status->tables)
                    if (table.time_bound_ms != 0U) bounds[table.name].insert(table.time_bound_ms);
        }
        seen = status->last_seal_ms;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::printf("longest commit under load: %lld ms\n",
        static_cast<long long>(std::max(longest_ms[0].load(), longest_ms[1].load())));
    std::puts("sealed under load");
    std::fflush(stdout);
    for (auto& writer : writers) writer.join();
    return 1;
}

// The newest seal whose capture time every table can be restored to, because
// each of them got a later time bound.
std::optional<std::uint64_t> RestorableTime(const std::vector<WalArchiveRecord>& seals) {
    std::map<StoreId, std::uint64_t> bounds;
    for (auto seal = seals.rbegin(); seal != seals.rend(); ++seal) {
        bool restorable = true;
        for (const auto& table : seal->tables) {
            if (table.state == WalArchiveTableState::kDetached) continue;
            const bool sealed = table.state == WalArchiveTableState::kSealed;
            auto& bound = bounds[table.epoch];
            if (sealed) bound = std::max(bound, table.time_bound_ms);
            restorable = restorable && sealed && bound > seal->captured_ms;
        }
        if (restorable) return seal->captured_ms;
    }
    return std::nullopt;
}

void KilledUnderLoad(const std::string& executable) {
    test::ScopedTempDir temporary("chunkdb-archive-txn-kill");
    const auto root = std::filesystem::canonical(temporary.path());
    {
        TableCatalog catalog(PlainConfig(root / "data"));
        assert(catalog.EnableFeature("wal_archive_time"));
    }
    {
        Server server(ArchiveConfig(root));
        server.Create({"a"});
        server.Create({"b"}, /*synced=*/true);
        (void)server.Pass();
        (void)server.catalog->BackupTo(root / "backup", {});
    }
    for (const auto first : {1U, 1'000'000U}) {
        test::ChildProcess child(executable, {"--load", root.string(), std::to_string(first)});
        child.WaitForLine("sealed under load");
        child.Kill();
        std::fputs(child.Output().c_str(), stdout);
        const auto seals = Seals(root);
        const auto& last = seals.back();
        const auto target = root / ("restored-" + std::to_string(first));
        assert(RestoreArchiveSeal(root / "backup", target, root / "archive", last.captured_ms).empty());
        Server restored(PlainConfig(target));
        for (std::size_t i = 0U; i < kSessions; ++i) {
            const auto block = "GET BLOCK " + std::to_string(i) + " 0 FROM ";
            const auto row = restored.Run(block + "a");
            feed_test::ExpectReply(restored.Run(block + "b"), row);
            const std::uint64_t value = row == "_\r\n" ? 0U : std::stoull(row.substr(row.find(':') + 1U));
            std::ifstream log(LogPath(root, i));
            std::uint64_t txn = 0U, acknowledged = 0U, covered = 0U;
            while (log >> txn >> acknowledged) {
                if (txn > last.commits.last_txn) continue;
                covered = std::max(covered, acknowledged);
                // The seal has the result of each commit that it covers.
                const Parameters id{LoadId(i, acknowledged)};
                const auto reply = restored.Run("SHOW COMMIT $1", id);
                test::RequireReply(reply != "_\r\n" && Field(reply, "txn") == txn, reply, "the result of an ID");
            }
            assert(covered != 0U && value >= covered);
        }
        ExpectHealthyArchive(root);
        // The load did not keep the archive from points in time.
        const auto time = RestorableTime(seals);
        assert(time);
        const auto timed = root / ("timed-" + std::to_string(first));
        assert(RestoreArchiveTime(root / "backup", timed, root / "archive", *time).size() == 2U);
        Server at_time(PlainConfig(timed));
        for (std::size_t i = 0U; i < kSessions; ++i) {
            const auto block = "GET BLOCK " + std::to_string(i) + " 0 FROM ";
            feed_test::ExpectReply(at_time.Run(block + "b"), at_time.Run(block + "a"));
        }
        // How often a table under this load gets a time certificate.
        std::size_t sealed = 0U, certified = 0U;
        for (const auto& seal : seals) {
            for (const auto& table : seal.tables) {
                if (table.state != WalArchiveTableState::kSealed) continue;
                ++sealed;
                if (table.time_bound_ms != 0U) ++certified;
            }
        }
        std::printf("time certificates under load: %zu of %zu table seals\n", certified, sealed);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--load")
        return RunLoad(argv[2], static_cast<std::uint32_t>(std::stoul(argv[3])));
    if (argc != 2) {
        std::fprintf(stderr, "usage: chunkdb_archive_txn_cuts_test <chunkdb_restore>\n");
        return 2;
    }
    CutsFollowEachOther();
    AbsentTables();
    DamagedCommits();
    CutsMatchASearch();
    SealKeepsWholeCommits();
    EverySealMatchesTheHistory();
    OneTableNamesItsSplitCommits(argv[1]);
    SkippedTableSplitsItsCommits();
    MissingFrameIsDamage();
    FollowersKeepWholeCommits();
#ifdef CHUNKDB_FAILPOINTS
    APauseCertifiesABusyTable();
    for (const bool synced : {false, true}) EveryTimeMatchesTheHistory(synced);
    OneTableAndANewerTable();
    FeatureEnabledAfterTheSeal();
#endif
    KilledUnderLoad(std::filesystem::absolute(argv[0]).string());
    std::puts("archive transaction cut tests passed");
    return 0;
}
