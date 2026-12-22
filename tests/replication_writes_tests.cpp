// Synchronous writes of a replication group (docs/design/FAILOVER.md): the
// write entry and the segmented log, commits with and without a quorum,
// leader changes, restarts, repeats by ID and crashes.
//
// Every message, log sync and application is an explicit step, so a test
// stops a write at any point. Only a waiting statement has a thread.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunk_file_header.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "maintenance_pool.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_election.hpp"
#include "replication_log_segments.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "table_expiry.hpp"
#include "test_utils.hpp"
#include "txn_group.hpp"
#include "txn_requests.hpp"
#include "txn_test_utils.hpp"
#include "user_registry.hpp"
#include "verify.hpp"

namespace {
using namespace chunkdb;
using namespace std::chrono_literals;
using Parameters = std::vector<std::optional<std::string>>;

void Expect(const std::string& reply, std::string_view want) {
    if (reply == want) return;
    std::fprintf(stderr, "expected '%.*s', got '%s'\n", static_cast<int>(want.size()), want.data(), reply.c_str());
    std::abort();
}

void ExpectPart(const std::string& reply, std::string_view part) {
    if (reply.find(part) != std::string::npos) return;
    std::fprintf(stderr, "expected a part '%.*s', got '%s'\n", static_cast<int>(part.size()), part.data(), reply.c_str());
    std::abort();
}

std::uint64_t Revision(const std::string& reply) {
    if (!reply.starts_with(':')) Expect(reply, "a revision");
    return std::stoull(reply.substr(1U));
}

std::string Row(std::uint64_t n) { return "*1\r\n:" + std::to_string(n) + "\r\n"; }

template <class Call>
bool Throws(Call&& call) {
    try {
        call();
    } catch (const std::exception&) {
        return true;
    }
    return false;
}

struct Session {
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    SessionState state;
    explicit Session(std::shared_ptr<TableCatalog> source)
        : catalog(std::move(source)),
          engine(std::make_unique<CommandEngine>(EngineConfig{.require_auth = false, .txn_max_duration = 60s}, catalog)) {
        Login();
    }
    void Login() { assert(engine->Execute(state, "HELLO 3\r\n").starts_with('%')); }
    std::string Run(const std::string& line, const Parameters& parameters = {}) {
        return engine->Execute(state, line + "\r\n", parameters);
    }
    // Lets the test close the directory.
    void Close() {
        state = SessionState{};
        engine.reset();
        catalog.reset();
    }
};

struct Cluster {
    std::size_t members;
    std::vector<std::string> names{};
    test::ScopedTempDir temp{"chunkdb-writes"};
    ElectionClock::time_point now{};
    ReplicationWriteOptions options{.quorum_timeout = 60s, .retain_bytes = 64U * 1024U * 1024U};
    std::vector<std::shared_ptr<TableCatalog>> catalogs{};

    explicit Cluster(std::size_t count = 3U) : members(count), catalogs(count) {
        for (std::size_t i = 0U; i < members; ++i) names.push_back(std::string(1U, static_cast<char>('a' + i)));
        const auto seed = temp.path() / "seed";
        {
            CatalogConfig config;
            config.data_dir = seed;
            auto initial = std::make_shared<TableCatalog>(config);
            {
                Session session(initial);
                Expect(session.Run("CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n");
                Expect(session.Run("CREATE TABLE other (n u16) CHUNK 4 x 4"), "+OK\r\n");
                Expect(session.Run("CREATE TABLE words (n u16 DEFAULT 0, w text(64) NULL) CHUNK 4 x 4"), "+OK\r\n");
                Expect(session.Run("CREATE TABLE mortal (n u16, until u64 NULL) CHUNK 4 x 4 WITH expire_column = until"), "+OK\r\n");
                (void)Revision(session.Run("SET BLOCK 0 0 IN t n = 1"));
            }
            const auto verifier = scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations);
            UserRegistry users(seed, std::make_pair(std::string("admin"), verifier), std::array<std::uint8_t, 32>{});
            for (const auto& name : names) users.Create("peer_" + name, verifier, false);
        }
        std::ofstream roster(temp.path() / "roster");
        roster << "group a0123456789abcdef0123456789abcde\ngenesis " << PrintReplicationGenesis(seed) << '\n';
        for (const auto& name : names) roster << "voter " << name << " chunks://" << name << ".example:4242/ peer_" << name << '\n';
        roster.close();
        assert(roster);
        for (std::size_t i = 0U; i < members; ++i) {
            std::filesystem::copy(seed, Path(i), std::filesystem::copy_options::recursive);
            Open(i, true);
        }
    }

    std::filesystem::path Path(std::size_t i) const { return temp.path() / names[i]; }
    const ReplicationGroup& Group(std::size_t i) const { return *catalogs[i]->replication_group(); }
    ReplicationElection& operator[](std::size_t i) const { return *Group(i).election; }
    ReplicationWrites& Writes(std::size_t i) const { return *Group(i).writes; }

    CatalogConfig Config(std::size_t i, bool bootstrap = false) {
        CatalogConfig config;
        config.data_dir = Path(i);
        if (bootstrap) {
            config.replication_bootstrap = temp.path() / "roster";
            config.replication_member = names[i];
        }
        auto election = std::make_shared<ReplicationElectionOptions>();
        election->now = [this] { return now; };
        election->seed = 10U + i;
        config.replication_elections = std::move(election);
        // Tests start each expiry sweep.
        config.expiry_interval = 0ms;
        config.maintenance_workers = 1U;
        config.replication_sync_writes = std::make_shared<const ReplicationWriteOptions>(options);
        return config;
    }

    void Open(std::size_t i, bool bootstrap = false) {
        catalogs[i].reset();
        catalogs[i] = std::make_shared<TableCatalog>(Config(i, bootstrap));
        for (std::size_t j = 0U; j < members; ++j) {
            if (j == i || !catalogs[j]) continue;
            (*this)[j].SetPeerInstance(names[i], (*this)[i].instance, true);
            (*this)[i].SetPeerInstance(names[j], (*this)[j].instance, true);
        }
    }

    // Leaves the files as they were at this moment, without the clean stop
    // that would make the tables durable first.
    void Kill(std::size_t i) {
        const auto copy = temp.path() / "crashed";
        std::filesystem::remove_all(copy);
        std::filesystem::copy(Path(i), copy, std::filesystem::copy_options::recursive);
        catalogs[i].reset();
        std::filesystem::remove_all(Path(i));
        std::filesystem::rename(copy, Path(i));
    }
    void Crash(std::size_t i) {
        Kill(i);
        Open(i);
    }

    // One request and its receipt. The receiver syncs before it answers.
    bool Deliver(std::size_t from, std::size_t to) const {
        auto& sender = (*this)[from];
        const auto request = sender.Request(names[to]);
        if (!request) return false;
        const auto reply = (*this)[to].Receive(names[from], sender.instance, *request);
        sender.Observe(names[to], *request, reply);
        return reply.accepted;
    }

    // Everything `from` has reaches `to` and is applied there.
    void CatchUp(std::size_t from, std::size_t to) const {
        for (unsigned int i = 0U; i < 32U; ++i) {
            (void)Deliver(from, to);
            while (Writes(to).Step()) {}
            const auto source = (*this)[from].Status();
            const auto target = (*this)[to].Status();
            if (target.last == source.last && target.committed == source.committed) return;
        }
        assert(false && "the member did not catch up");
    }

    // Votes, then one log round and its application on the leader.
    void Elect(std::size_t leader, std::size_t voter) {
        for (unsigned int i = 0U; i < 4U && (*this)[leader].Status().role != "candidate"; ++i) {
            now = std::max(now, (*this)[leader].Status().deadline);
            (*this)[leader].Tick();
        }
        assert(Deliver(leader, voter));
        assert((*this)[leader].Status().role == "leader" && Writes(leader).ServingTerm() == 0U);
        while ((*this)[leader].SyncLog()) {}
        for (unsigned int i = 0U; i < 8U && Writes(leader).ServingTerm() == 0U; ++i) {
            (void)Deliver(leader, voter);
            while (Writes(leader).Step()) {}
        }
        assert(Writes(leader).ServingTerm() == (*this)[leader].Status().state.term);
    }

    void AwaitPending(std::size_t i, std::size_t count) const {
        while (Writes(i).Pending() != count) std::this_thread::yield();
    }

    // Commits everything staged on the leader with one voter.
    void Commit(std::size_t leader, std::size_t voter) const {
        (void)(*this)[leader].SyncLog();
        while (Writes(leader).Pending() != 0U) {
            (void)Deliver(leader, voter);
            (void)Writes(leader).Step();
        }
    }

    // Runs one write to its end.
    std::string Write(std::size_t leader, std::size_t voter, Session& session, const std::string& line,
        const Parameters& parameters = {}) const {
        auto reply = std::async(std::launch::async, [&] { return session.Run(line, parameters); });
        while (reply.wait_for(0s) != std::future_status::ready) {
            (void)(*this)[leader].SyncLog();
            if ((*this)[leader].Status().last != (*this)[leader].Status().committed) (void)Deliver(leader, voter);
            (void)Writes(leader).Step();
            std::this_thread::yield();
        }
        return reply.get();
    }

    void ExpectClean(std::size_t i) {
        catalogs[i].reset();
        std::ostringstream report;
        if (VerifyDataDirectory(Path(i), report).errors != 0U) Expect(report.str(), "a clean directory");
        Open(i);
    }
};

WriteEntry Sample() {
    WriteEntry entry{.txn = 7U, .created_ms = 1234U, .user = "alice"};
    entry.request = CommitRequestBinding{.user = "alice", .id = {1U, 2U, 3U}, .fingerprint = {4U}};
    WriteEntryTable first{.epoch = {}, .name = "one", .revision = 9U, .commit_time_ms = 55U};
    first.epoch[15] = 1U;
    first.chunks = {{.coord = {-3, 4, 0}, .before_revision = 8U, .frame = {9U, 9U}},
        {.coord = {5, -6, 7}, .before_revision = 0U, .frame = {1U}}};
    WriteEntryTable second{.epoch = {}, .name = "two"};
    second.epoch[15] = 2U;
    entry.tables = {first, second};
    return entry;
}

void EntryCodec() {
    const auto entry = Sample();
    const auto bytes = EncodeWriteEntry(entry);
    assert(DecodeWriteEntry(bytes) == entry);
    assert(IsWriteEntry({{1U, 1U}, bytes}) && !IsWriteEntry({{1U, 1U}, {'C', 'K', 'M', 'E'}}));
    for (std::size_t size = 0U; size < bytes.size(); ++size)
        assert(Throws([&] { (void)DecodeWriteEntry(std::span(bytes).first(size)); }));
    const auto section = [&](std::uint8_t flags) {
        auto extended = bytes;
        extended.insert(extended.end(), {99U, 0U, flags, 0U, 2U, 0U, 0U, 0U, 1U, 2U});
        return extended;
    };
    // A newer writer decides whether an older member may ignore a section.
    assert(DecodeWriteEntry(section(0U)) == entry);
    assert(Throws([&] { (void)DecodeWriteEntry(section(1U)); }));
    const auto refused = [](auto&& change) {
        auto damaged = Sample();
        change(damaged);
        return Throws([&] { (void)EncodeWriteEntry(damaged); });
    };
    assert(refused([](WriteEntry& e) { e.txn = 0U; }));
    assert(refused([](WriteEntry& e) { std::swap(e.tables[0], e.tables[1]); }));
    assert(refused([](WriteEntry& e) { std::swap(e.tables[0].chunks[0], e.tables[0].chunks[1]); }));
    assert(refused([](WriteEntry& e) { e.tables[0].chunks[0].before_revision = 9U; }));
    assert(refused([](WriteEntry& e) { e.tables[0].chunks.clear(); e.tables[0].revision = 0U; }));
    assert(refused([](WriteEntry& e) { e.tables[1].revision = 3U; }));
}

void SegmentedLog() {
    test::ScopedTempDir dir("chunkdb-segments");
    const StoreId directory{1U};
    const crypto::Sha256Digest membership{2U};
    const auto entry = [](std::uint64_t term, std::uint64_t index, std::size_t size = 3U) {
        return DirectoryLogEntry{{term, index}, std::vector<std::uint8_t>(size, static_cast<std::uint8_t>(index))};
    };
    const auto append = [&](ReplicationLogSegments& log, std::uint64_t previous, std::uint64_t commit,
        const std::vector<DirectoryLogEntry>& entries) {
        log.Append(previous, ReplicationLogSegments::EncodeBatch(previous, commit, entries));
    };
    const auto segment = dir.path() / kReplicationSegmentsName / "segment-0000000000000001";
    {
        ReplicationLogSegments log(dir.path(), directory, membership);
        log.Create(4U, std::vector{entry(1U, 5U)});
        append(log, 5U, 5U, {entry(1U, 6U), entry(1U, 7U)});
        // A new leader's suffix replaces entries after the commit index.
        append(log, 5U, 5U, {entry(2U, 6U)});
    }
    const auto load = [&](std::uint64_t first = 1U, std::uint64_t base = 4U) {
        ReplicationLogSegments log(dir.path(), directory, membership);
        auto contents = log.Load(first, base);
        log.Repair();
        return contents;
    };
    auto contents = load();
    assert(contents.entries.size() == 2U && contents.entries[1] == entry(2U, 6U) && contents.commit == 5U);
    // An interrupted append is dropped. The same bytes before a later batch,
    // or a foreign file, are damage.
    const auto intact = std::filesystem::file_size(segment);
    const auto batch = ReplicationLogSegments::EncodeBatch(6U, 6U, std::vector{entry(2U, 7U)});
    const auto write = [&](std::span<const std::uint8_t> bytes) {
        std::ofstream file(segment, std::ios::binary | std::ios::app);
        file.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    };
    write(std::span(batch).first(batch.size() - 1U));
    const auto link = dir.path() / "before";
    std::filesystem::create_hard_link(segment, link);
    contents = load();
    assert(contents.entries.size() == 2U && contents.torn_bytes == batch.size() - 1U);
    assert(std::filesystem::file_size(segment) == intact);
    // The kept batches went to a new synced file. The old one can have pages
    // that a failed sync dropped.
    assert(std::filesystem::file_size(link) == intact + batch.size() - 1U);
    std::filesystem::remove(link);
    // The highest commit index of a batch can name its own entries.
    {
        ReplicationLogSegments log(dir.path(), directory, membership);
        (void)log.Load(1U, 4U);
        log.Repair();
        append(log, 6U, 7U, {entry(2U, 7U), entry(2U, 8U)});
    }
    contents = load();
    assert(contents.entries.size() == 4U && contents.commit == 7U);
    std::filesystem::resize_file(segment, intact);
    auto broken = batch;
    broken.back() ^= 1U;
    write(broken);
    write(batch);
    assert(Throws([&] { (void)load(); }));
    std::filesystem::resize_file(segment, intact);
    {
        ReplicationLogSegments foreign(dir.path(), StoreId{3U}, membership);
        assert(Throws([&] { (void)foreign.Load(1U, 4U); }));
    }

    // Full segments rotate, and a moved base retires the ones before it.
    std::uint64_t first = 0U;
    {
        ReplicationLogSegments log(dir.path(), directory, membership);
        (void)log.Load(1U, 4U);
        log.Repair();
        for (std::uint64_t index = 7U; index <= 12U; ++index)
            append(log, index - 1U, index - 1U, {entry(2U, index, 6U * 1024U * 1024U)});
        assert(log.FirstFor(4U) == 1U && log.FirstFor(12U) > 1U);
        first = log.FirstFor(10U);
        log.Retire(first);
    }
    contents = load(first, 10U);
    assert(contents.entries.size() == 2U && contents.entries.back() == entry(2U, 12U, 6U * 1024U * 1024U));
    assert(Throws([&] { (void)load(1U, 4U); }));
}

void CommitNeedsAQuorum() {
    Cluster group;
    group.Elect(0U, 1U);
    Session leader(group.catalogs[0]);
    Session follower(group.catalogs[1]);
    ExpectPart(leader.Run("SHOW REPLICATION GROUP"), "$11\r\nsynchronous\r\n");
    SessionState fresh;
    ExpectPart(leader.engine->Execute(fresh, "HELLO 3\r\n"), "sync_replication");
    ExpectPart(follower.Run("SET BLOCK 0 0 IN t n = 5"), "reason=not_leader leader_id=a leader_endpoint=chunks://a.example:4242/");
    ExpectPart(leader.Run("CREATE TABLE u (n u16)"), "reason=replication_fenced");
    Expect(follower.Run("GET BLOCK 0 0 FROM t"), Row(1U));

    auto reply = std::async(std::launch::async, [&] { return leader.Run("SET BLOCK 0 0 IN t n = 5"); });
    group.AwaitPending(0U, 1U);
    // Neither the entry nor its local copy changes what anyone reads.
    Session reader(group.catalogs[0]);
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    assert(group[0].SyncLog());
    (void)group.Writes(0U).Step();
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    assert(reply.wait_for(0s) != std::future_status::ready);
    // One more durable copy decides it.
    assert(group.Deliver(0U, 1U));
    assert(group.Writes(0U).Step());
    const auto revision = Revision(reply.get());
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(5U));
    for (std::size_t i = 1U; i < 3U; ++i) {
        group.CatchUp(0U, i);
        Session member(group.catalogs[i]);
        Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(5U));
        const auto lease = group.catalogs[i]->Require("t")->Acquire();
        assert(lease->store().GetChunkVersion(0, 0) == revision);
    }
    // A value that is there already needs no entry.
    const auto last = group[0].Status().last;
    assert(Revision(leader.Run("SET BLOCK 0 0 IN t n = 5")) == revision && group[0].Status().last == last);
}

void WritersShareOneRound() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    constexpr std::size_t kWriters = 8U;
    std::vector<std::unique_ptr<Session>> sessions;
    std::vector<std::future<std::string>> replies;
    for (std::size_t i = 0U; i < kWriters; ++i) {
        sessions.push_back(std::make_unique<Session>(group.catalogs[0]));
        replies.push_back(std::async(std::launch::async, [&, i] {
            return sessions[i]->Run("SET BLOCK " + std::to_string(4U * i) + " 0 IN t n = " + std::to_string(i));
        }));
        group.AwaitPending(0U, i + 1U);
    }
    // A second write to a chunk waits for the first. It is no entry yet.
    Session later(group.catalogs[0]);
    auto second = std::async(std::launch::async, [&] { return later.Run("SET BLOCK 1 0 IN t n = 77"); });
    assert(group[0].SyncLog() && !group[0].SyncLog());
    const auto request = group[0].Request("b").value();
    assert(request.entries.size() == kWriters);
    const auto receipt = group[1].Receive("a", group[0].instance, request);
    assert(receipt.accepted);
    group[0].Observe("b", request, receipt);
    assert(group.Writes(0U).Step());
    std::uint64_t before = 0U;
    for (auto& reply : replies) {
        const auto revision = Revision(reply.get());
        assert(revision > before);
        before = revision;
    }
    group.AwaitPending(0U, 1U);
    group.Commit(0U, 1U);
    assert(Revision(second.get()) > before);
    group.CatchUp(0U, 1U);
    Session follower(group.catalogs[1]);
    Expect(follower.Run("GET BLOCK 28 0 FROM t"), Row(7U));
    Expect(follower.Run("GET BLOCK 1 0 FROM t"), Row(77U));
}

void EveryKindOfWrite() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
        return group.Write(0U, 1U, s, line, parameters);
    };
    (void)Revision(run("SET BLOCK 0 0 IN words w = 'first'"));
    (void)Revision(run("SET BLOCK 1 0 IN words w = 'second text'"));
    (void)Revision(run("SET BLOCK 0 0 IN words w = 'other'"));
    const auto revision = Revision(run("SET BLOCK 0 0 IN t n = 2"));
    ExpectPart(run("SET BLOCK 0 0 IN t n = 3 IF VERSION " + std::to_string(revision - 1U)), "VERSION_MISMATCH");
    (void)Revision(run("SET BLOCK 0 0 IN t n = 3 IF VERSION " + std::to_string(revision)));
    (void)Revision(run("SET BLOCK 0 0 IN t n = n + 1 IF n = 3"));
    ExpectPart(run("SET BLOCK 0 0 IN t n = 9 IF n = 3"), "CONDITION_FAILED");
    Expect(s.Run("GET BLOCK 0 0 FROM t"), Row(4U));
    ExpectPart(run("SET BLOCK 0 0 IN t n = 5 RETURNING n"), ":5\r\n");
    (void)Revision(run("SET CHUNK 1 0 IN other BLOCKS (SET 4 0 n = 6), (SET 5 0 n = 7)"));

    // One transaction over two tables, read back before COMMIT.
    Expect(s.Run("BEGIN"), "+OK\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN t n = 10"), "_\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN other n = 11"), "_\r\n");
    Expect(s.Run("DELETE BLOCK 4 0 IN other"), "_\r\n");
    ExpectPart(s.Run("GET BLOCK 0 0 FROM t"), ":10\r\n");
    ExpectPart(run("COMMIT"), "versions");
    // One table without an ID answers its revision.
    Expect(s.Run("BEGIN"), "+OK\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN other n = 12"), "_\r\n");
    (void)Revision(run("COMMIT"));
    // A snapshot older than a commit still conflicts.
    Session reader(group.catalogs[0]);
    Expect(reader.Run("BEGIN"), "+OK\r\n");
    ExpectPart(reader.Run("GET BLOCK 0 0 FROM t"), ":10\r\n");
    Expect(reader.Run("SET BLOCK 8 0 IN t n = 1"), "_\r\n");
    (void)Revision(run("DELETE BLOCK 0 0 IN t"));
    ExpectPart(group.Write(0U, 1U, reader, "COMMIT"), "CONFLICT");

    for (std::size_t i = 1U; i < 3U; ++i) {
        group.CatchUp(0U, i);
        Session follower(group.catalogs[i]);
        ExpectPart(follower.Run("GET BLOCK 0 0 FROM words"), "other");
        ExpectPart(follower.Run("GET BLOCK 1 0 FROM words"), "second text");
        Expect(follower.Run("GET BLOCK 0 0 FROM t"), "_\r\n");
        Expect(follower.Run("GET BLOCK 8 0 FROM t"), "_\r\n");
        Expect(follower.Run("GET BLOCK 0 0 FROM other"), Row(12U));
        Expect(follower.Run("GET BLOCK 4 0 FROM other"), "_\r\n");
        Expect(follower.Run("GET BLOCK 5 0 FROM other"), Row(7U));
        Expect(follower.Run("BEGIN READ ONLY"), "+OK\r\n");
        Expect(follower.Run("GET BLOCK 0 0 FROM other"), Row(12U));
        Expect(follower.Run("COMMIT"), "_\r\n");
        follower.Close();
        group.ExpectClean(i);
    }
}

void TheNextLeaderCutsAnUnsharedEntry() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    Session old(group.catalogs[0]);
    const auto watch = group.catalogs[0]->Require("t")->SubscribeFeed();
    auto lost = std::async(std::launch::async, [&] { return old.Run("SET BLOCK 0 0 IN t n = 40"); });
    group.AwaitPending(0U, 1U);
    assert(group[0].SyncLog());
    (void)group.Writes(0U).Step();
    assert(!watch->Next());
    // The leader alone has the entry when the others elect B.
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    const auto kept = Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 41"));
    group.CatchUp(1U, 0U);
    ExpectPart(lost.get(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
    ExpectPart(old.Run("SET BLOCK 0 0 IN t n = 42"), "reason=stale_term");
    Session member(group.catalogs[0]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(41U));
    const auto lease = group.catalogs[0]->Require("t")->Acquire();
    assert(lease->store().GetChunkVersion(0, 0) == kept);
    // The former leader's watch skipped the cut entry and goes on.
    const auto event = watch->Next(30s);
    assert(event && event->kind == FeedEntry::Kind::kChange && event->position.revision == kept);
}

void APeerQuorumCommitsBeforeTheLeadersOwnSync() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    Session old(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return old.Run("SET BLOCK 0 0 IN t n = 45"); });
    group.AwaitPending(0U, 1U);
    // Both peers store the entry while the leader's disk has not.
    assert(group.Deliver(0U, 1U) && group.Deliver(0U, 2U));
    auto status = group[0].Status();
    assert(status.committed == status.last && status.durable < status.last.index);
    // It is committed, but no table shows what the local log could lose.
    (void)group.Writes(0U).Step();
    Session member(group.catalogs[0]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    assert(reply.wait_for(0s) != std::future_status::ready);
    // The deposed leader keeps the entry and writes it before its receipt.
    group.Elect(1U, 2U);
    const auto next = group[1].Status().state.term;
    (void)group.Deliver(1U, 0U);
    status = group[0].Status();
    assert(status.enabled && status.state.term == next && status.durable == status.last.index);
    group.CatchUp(1U, 0U);
    ExpectPart(reply.get(), "stage=replication_quorum reason=leader_changed");
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(45U));
}

std::atomic<std::uint64_t> clock_ms{1'700'000'000'000U};
std::uint64_t TestClock() { return clock_ms.load(); }

void ExpiryRunsOnTheLeader() {
    SetUnixMillisClockForTests(&TestClock);
    {
        Cluster group;
        group.Elect(0U, 1U);
        group.CatchUp(0U, 1U);
        Session s(group.catalogs[0]);
        const auto watch = group.catalogs[1]->Require("mortal")->SubscribeFeed();
        const auto until = std::to_string(clock_ms.load() + 1000U);
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN mortal n = 1, until = " + until));
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 1 0 IN mortal n = 2"));
        group.CatchUp(0U, 1U);
        clock_ms += 2000U;
        // A follower leaves the deletion to its leader.
        const auto last = group[1].Status().last;
        ExpiryTestAccess::RunSweep(*group.catalogs[1], "mortal");
        assert(group[1].Status().last == last);
        assert(group.catalogs[1]->Require("mortal")->Expiry(clock_ms.load())->lag_ms == 0U);
        // Applying a write can wait for a checkpoint, so a sweep that waits
        // for its own write must leave the shared workers free.
        std::promise<void> checkpoint;
        const auto pool = ExpiryTestAccess::SharedWorkers(*group.catalogs[0]);
        const auto busy = pool->MakeTask([&] {
            checkpoint.get_future().wait();
            return false;
        });
        assert(pool->Notify(busy));
        auto sweep = std::async(std::launch::async, [&] { ExpiryTestAccess::RunSweep(*group.catalogs[0], "mortal"); });
        group.AwaitPending(0U, 1U);
        group.Commit(0U, 1U);
        sweep.get();
        checkpoint.set_value();
        assert(!pool->Wait(busy));
        group.CatchUp(0U, 1U);
        for (std::size_t i = 0U; i < 2U; ++i) {
            Session member(group.catalogs[i]);
            Expect(member.Run("GET BLOCK 0 0 FROM mortal"), "_\r\n");
            ExpectPart(member.Run("GET BLOCK 1 0 FROM mortal"), ":2\r\n");
        }
        // The follower's watch has the same three commits in order.
        std::uint64_t before = 0U;
        for (unsigned int i = 0U; i < 3U; ++i) {
            const auto event = watch->Next(30s);
            assert(event && event->position.revision > before);
            before = event->position.revision;
        }
    }
    SetUnixMillisClockForTests(nullptr);
}

void TheNextLeaderKeepsASharedEntry() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    Session old(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return old.Run("SET BLOCK 0 0 IN t n = 50 ID $1", {"kept"}); });
    group.AwaitPending(0U, 1U);
    assert(group[0].SyncLog());
    // B stores the entry, and its receipt is lost with the leader.
    const auto request = group[0].Request("b").value();
    assert(group[1].Receive("a", group[0].instance, request).accepted);
    Session reader(group.catalogs[1]);
    Expect(reader.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    Expect(next.Run("GET BLOCK 0 0 FROM t"), Row(50U));
    // The repeat finds the result and writes nothing.
    const auto last = group[1].Status().last;
    const auto revision = Revision(next.Run("SET BLOCK 0 0 IN t n = 50 ID $1", {"kept"}));
    assert(group[1].Status().last == last);
    group.CatchUp(1U, 0U);
    ExpectPart(reply.get(), "reason=leader_changed");
    const auto lease = group.catalogs[0]->Require("t")->Acquire();
    assert(lease->store().GetChunkVersion(0, 0) == revision);
}

void ATimedOutWriteIsDecidedLater() {
    Cluster group;
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    ExpectPart(s.Run("SET BLOCK 0 0 IN t n = 60 ID $1", {"late"}), "stage=replication_quorum reason=quorum_timeout");
    // It keeps its chunk and its ID, and blocks nothing else.
    assert(group.Writes(0U).Pending() == 1U);
    ExpectPart(s.Run("SET BLOCK 1 0 IN t n = 61"), "INVALID_ARGUMENT reason=no_quorum");
    ExpectPart(s.Run("SET BLOCK 0 0 IN t n = 60 ID $1", {"late"}), "CONFLICT");
    Expect(s.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    group.Commit(0U, 1U);
    Expect(s.Run("GET BLOCK 0 0 FROM t"), Row(60U));
    const auto last = group[0].Status().last;
    (void)Revision(s.Run("SET BLOCK 0 0 IN t n = 60 ID $1", {"late"}));
    assert(group[0].Status().last == last);
    ExpectPart(s.Run("SHOW COMMIT $1", {"late"}), "synced");
}

// Its first statement stopped waiting, so nothing held the ID when this one
// was admitted, and the write was applied before it could be planned.
void ARepeatedCommitRunsNoEdit() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto revision = Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 62 ID $1", {"twice"}));
    const auto last = group[0].Status().last;
    const auto request = DecodeWriteEntry(group[0].ReadyEntry(last.index).payload).request.value();
    const auto lease = group.catalogs[0]->Require("t")->Acquire();
    bool ran = false;
    TxnGroupEdit edit{.coord = {0, 0, 0}, .apply = [&](ChunkState&, std::uint64_t) { return ran = true; }};
    std::vector<TxnGroupTable> tables;
    tables.push_back(TxnGroupTable{.store = &lease->store(), .snapshot = nullptr, .name = "t", .reads = {}, .writer = true,
        .edit = &edit});
    const auto decision = group.Writes(0U).Commit(std::move(tables), 60s, &request, group.Writes(0U).ServingTerm());
    assert(decision && !ran && edit.applied && edit.repeated && edit.revision == revision);
    assert(group[0].Status().last == last);
}

// The background publication reads the counter while the next commit with an
// ID is being applied, and gets that commit's result with it.
void AResultCanPassItsCounter() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 63 ID $1", {"result"}));
    s.Close();
    group.catalogs[0].reset();
    const auto root = group.Path(0U);
    const auto scope = ReadDataDirManifest(root).value().commit_owner.value();
    std::vector<std::vector<std::uint8_t>> records;
    const auto extent = ReadTxnRequests(root / kTxnRequestsFile, scope.directory_id,
        [&](std::vector<std::uint8_t>&& record, CommitGroupDecision&&) { records.push_back(std::move(record)); });
    assert(extent && records.size() == 1U);
    PublishManagedTxnFiles(root, scope, extent->last_txn - 1U, records);
    group.Open(0U);
    Session member(group.catalogs[0]);
    ExpectPart(member.Run("SHOW COMMIT $1", {"result"}), "synced");
}

void RestartsKeepCommittedWrites() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    for (unsigned int n = 1U; n <= 5U; ++n) {
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = " + std::to_string(n) + " ID $1", {"w" + std::to_string(n)}));
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK " + std::to_string(4U * n) + " 0 IN t n = " + std::to_string(n)));
    }
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    const auto end = group[0].Status().committed;
    // Every member stops with tables that no barrier has covered.
    s.Close();
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        assert(group.Writes(i).Applied() == end.index);
        Session member(group.catalogs[i]);
        Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(5U));
        Expect(member.Run("GET BLOCK 20 0 FROM t"), Row(5U));
    }
    group.Elect(2U, 0U);
    Session next(group.catalogs[2]);
    const auto last = group[2].Status().last;
    (void)Revision(next.Run("SET BLOCK 0 0 IN t n = 5 ID $1", {"w5"}));
    assert(group[2].Status().last == last);
    (void)Revision(group.Write(2U, 0U, next, "SET BLOCK 0 0 IN t n = 6"));
    group.CatchUp(2U, 1U);
    next.Close();
    for (std::size_t i = 0U; i < 3U; ++i) group.ExpectClean(i);
}

void ALostWalTailComesBackFromTheLog() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto wal = [&](const char* table = "t") {
        for (const auto& file : std::filesystem::recursive_directory_iterator(group.Path(0U) / "tables" / table))
            if (file.path().extension() == ".wal" && file.path().string().find("feed") == std::string::npos) return file.path();
        assert(false);
        return std::filesystem::path{};
    };
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 69"));
    group.Writes(0U).MakeAppliedDurable();
    const auto kept = std::filesystem::file_size(wal());
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 70"));
    const auto first = std::filesystem::file_size(wal());
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 71"));
    // A power loss keeps the second unsynced frame and not the first.
    {
        std::fstream file(wal(), std::ios::binary | std::ios::in | std::ios::out);
        file.seekp(static_cast<std::streamoff>(kept));
        const std::string hole(static_cast<std::size_t>(first - kept), '\0');
        file.write(hole.data(), static_cast<std::streamsize>(hole.size()));
        assert(file.good());
    }
    // A new WAL can lose the block with its header and keep a later one.
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 73"));
    {
        std::fstream file(wal("other"), std::ios::binary | std::ios::in | std::ios::out);
        const std::string hole(ChunkWalHeaderBytes(2U), '\0');
        file.write(hole.data(), static_cast<std::streamsize>(hole.size()));
        assert(file.good());
    }
    s.Close();
    group.Crash(0U);
    Session member(group.catalogs[0]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(71U));
    Expect(member.Run("GET BLOCK 0 0 FROM other"), Row(73U));
    member.Close();
    group.ExpectClean(0U);
}

void ARestartSyncsWhatTheTablesAlreadyHave() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    group.Writes(0U).MakeAppliedDurable();
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 72"));
    s.Close();
    group.Kill(0U);
    // The applied frame survived the process, but nothing synced it. The
    // applied position may cover it only after a sync, which fails here.
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_BARRIER_FILE_SYNC_FAIL_ONCE", "1");
        assert(Throws([&] { group.Open(0U); }));
    }
    group.Open(0U);
    Session member(group.catalogs[0]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(72U));
}

void AFollowerCannotApplyADivergedChunk() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 80"); });
    group.AwaitPending(0U, 1U);
    auto request = group[0].Request("b").value();
    auto write = DecodeWriteEntry(request.entries.at(0).payload);
    write.tables[0].chunks[0].before_revision -= 1U;
    request.entries[0].payload = EncodeWriteEntry(write);
    request.commit = request.entries[0].position.index;
    assert(group[1].Receive("a", group[0].instance, request).accepted);
    assert(group.Writes(1U).Step() && group.Writes(1U).Failed());
    assert(!group[1].Status().enabled);
    Session follower(group.catalogs[1]);
    Expect(follower.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    group.Commit(0U, 2U);
    (void)Revision(reply.get());
}

void AnExclusiveStatementLetsTheApplierIn() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 90"); });
    group.AwaitPending(0U, 1U);
    // Subscribing drains the table's leases, and the waiting write holds one.
    auto watch = std::async(std::launch::async, [&] { return group.catalogs[0]->Require("t")->SubscribeFeed(); });
    group.Commit(0U, 1U);
    (void)Revision(reply.get());
    assert(watch.get() != nullptr);
}

void FailedLogSyncFencesTheLeader() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 95"); });
    group.AwaitPending(0U, 1U);
    {
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_REPLICATION_LOG_SYNC_FAIL_ONCE", "1");
        assert(Throws([&] { (void)group[0].SyncLog(); }));
    }
    assert(group.Writes(0U).Step() && group.Writes(0U).Failed());
    ExpectPart(reply.get(), "stage=replication_quorum reason=storage");
    ExpectPart(s.Run("SET BLOCK 0 0 IN t n = 96"), "reason=replication_fenced");
    Expect(s.Run("GET BLOCK 0 0 FROM t"), Row(1U));
}

void MembershipChangesUnderWrites() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 97"); });
    group.AwaitPending(0U, 1U);
    const auto term = group[0].Status().state.term;
    const auto change = group[0].Propose(term, false, "c");
    assert(change.refusal.empty());
    assert(group[0].Propose(term, false, "b").refusal == "membership_pending");
    for (unsigned int i = 0U; i < 6U; ++i) {
        (void)group[0].SyncLog();
        (void)group.Deliver(0U, 1U);
        (void)group.Writes(0U).Step();
    }
    (void)Revision(reply.get());
    assert(group[0].Result(change, false).empty());
    assert(group[0].Status().configuration.voters == 3U && group[0].Status().configuration.incoming == 0U);
}

void TheLogDropsWhatEveryTableHas() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 98"));
    group.CatchUp(0U, 1U);
    group.Writes(0U).MakeAppliedDurable();
    assert(group[0].Status().applied_durable == group[0].Status().committed.index);
    // C is behind the base now and needs a copy of the directory.
    (void)group.Deliver(0U, 2U);
    (void)group.Deliver(0U, 2U);
    const auto status = group[0].Status();
    assert(!status.peers[0].needs_snapshot && status.peers[1].needs_snapshot);
    s.Close();
    group.Crash(0U);
    group.Elect(0U, 1U);
    Session next(group.catalogs[0]);
    Expect(next.Run("GET BLOCK 0 0 FROM t"), Row(98U));
    (void)Revision(group.Write(0U, 1U, next, "SET BLOCK 0 0 IN t n = 99"));
}

int Child(const std::string& command) {
#ifdef _WIN32
    return std::system(("\"" + command + "\"").c_str());
#else
    const auto result = std::system(command.c_str());
    return result >= 0 && WIFEXITED(result) ? WEXITSTATUS(result) : -1;
#endif
}

CatalogConfig SingleConfig(const std::filesystem::path& root) {
    CatalogConfig config;
    config.data_dir = root;
    config.replication_elections = std::make_shared<ReplicationElectionOptions>();
    config.replication_sync_writes = std::make_shared<const ReplicationWriteOptions>();
    return config;
}

// A group of one voter decides alone, so its own threads finish a write.
void Serve(const std::shared_ptr<TableCatalog>& catalog) {
    const auto& group = *catalog->replication_group();
    group.writes->Start();
    while (group.writes->ServingTerm() == 0U) {
        group.election->Tick();
        std::this_thread::yield();
    }
}

int CrashChild(const std::filesystem::path& root, const char* point) {
    auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(catalog);
    Session s(catalog);
    Expect(s.Run("BEGIN ID $1", {"crash"}), "+OK\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN t n = 7"), "_\r\n");
    Expect(s.Run("SET BLOCK 4 0 IN t n = 7"), "_\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN other n = 7"), "_\r\n");
    txn_test::ScopedEnv failpoint(point, "1");
    (void)s.Run("COMMIT");
    (void)s.Run("FLUSH WAL");
    return 3;
}

void CrashBoundaries(const std::string& executable) {
    Cluster group(1U);
    group.catalogs[0].reset();
    const auto quoted = [](const std::string& text) { return '"' + text + '"'; };
    for (const auto& [point, applied] : std::vector<std::pair<const char*, std::optional<bool>>>{
             {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_TORN_BATCH_ONCE", false},
             {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_BEFORE_SYNC_ONCE", std::nullopt},
             {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_AFTER_SYNC_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_WRITE_AFTER_FRAME_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_REQUESTS_AFTER_PUBLISH_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLIED_BEFORE_RENAME_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLIED_AFTER_RENAME_ONCE", true}}) {
        const auto root = group.temp.path() / "crashed";
        std::filesystem::remove_all(root);
        std::filesystem::copy(group.Path(0U), root, std::filesystem::copy_options::recursive);
        const auto code = Child(quoted(executable) + " --write-child " + quoted(root.string()) + ' ' + point);
        if (code != 86) Expect(std::string(point) + " exited " + std::to_string(code), "86");
        auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
        // Whatever the tables show before the election is committed, and a
        // half-applied transaction was completed.
        const auto complete = [&] {
            Session s(catalog);
            const bool one = s.Run("GET BLOCK 4 0 FROM t") == Row(7U);
            const bool two = s.Run("GET BLOCK 0 0 FROM other") == Row(7U);
            assert(one == two);
            return one;
        };
        (void)complete();
        Serve(catalog);
        const bool result = complete();
        if (applied) assert(result == *applied);
        Session s(catalog);
        assert(s.Run("SHOW COMMIT $1", {"crash"}).starts_with('%') == result);
        (void)Revision(s.Run("SET BLOCK 0 0 IN t n = 8"));
        s.Close();
        catalog.reset();
        std::ostringstream report;
        if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--write-child") return CrashChild(argv[2], argv[3]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        CrashBoundaries(argv[0]);
        return 0;
    }
    EntryCodec();
    SegmentedLog();
    CommitNeedsAQuorum();
    WritersShareOneRound();
    EveryKindOfWrite();
    TheNextLeaderCutsAnUnsharedEntry();
    APeerQuorumCommitsBeforeTheLeadersOwnSync();
    ExpiryRunsOnTheLeader();
    TheNextLeaderKeepsASharedEntry();
    ATimedOutWriteIsDecidedLater();
    ARepeatedCommitRunsNoEdit();
    AResultCanPassItsCounter();
    RestartsKeepCommittedWrites();
    ALostWalTailComesBackFromTheLog();
    ARestartSyncsWhatTheTablesAlreadyHave();
    AFollowerCannotApplyADivergedChunk();
    AnExclusiveStatementLetsTheApplierIn();
    FailedLogSyncFencesTheLeader();
    MembershipChangesUnderWrites();
    TheLogDropsWhatEveryTableHas();
}
