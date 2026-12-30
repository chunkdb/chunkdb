#pragma once

// A replication group with synchronous writes in one process. Every message,
// log sync and application is an explicit step, so a test stops a write at any
// point. Only a waiting statement has a thread.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "crypto.hpp"
#include "feature_flags.hpp"
#include "process_lock.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_push.hpp"
#include "replication_snapshot.hpp"
#include "replication_test_members.hpp"
#include "replication_transfer.hpp"
#include "replication_tree.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "user_registry.hpp"
#include "verify.hpp"

namespace chunkdb::replication_test {
using namespace std::chrono_literals;
using Parameters = std::vector<std::optional<std::string>>;

inline void Expect(const std::string& reply, std::string_view want) {
    if (reply == want) return;
    std::fprintf(stderr, "expected '%.*s', got '%s'\n", static_cast<int>(want.size()), want.data(), reply.c_str());
    std::abort();
}

// Copies the directory of a running member without its lock files, which
// Windows refuses to read while they are held.
inline void CopyDirectory(const std::filesystem::path& from, const std::filesystem::path& to) {
    std::filesystem::create_directories(to);
    for (const auto& entry : std::filesystem::directory_iterator(from)) {
        const auto target = to / entry.path().filename();
        if (entry.is_directory()) {
            CopyDirectory(entry.path(), target);
            continue;
        }
        if (from.filename() != kProcessLockDirName) std::filesystem::copy_file(entry.path(), target);
    }
}

inline void ExpectPart(const std::string& reply, std::string_view part) {
    if (reply.find(part) != std::string::npos) return;
    std::fprintf(stderr, "expected a part '%.*s', got '%s'\n", static_cast<int>(part.size()), part.data(), reply.c_str());
    std::abort();
}

inline std::uint64_t Revision(const std::string& reply) {
    if (!reply.starts_with(':')) Expect(reply, "a revision");
    return std::stoull(reply.substr(1U));
}

inline std::string Row(std::uint64_t n) { return "*1\r\n:" + std::to_string(n) + "\r\n"; }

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
    // Of a member that opens after it was set.
    std::uint64_t min_free_disk_bytes = 0U;
    ElectionClock::time_point now{};
    // How far the clock of each member is behind `now`.
    std::vector<ElectionClock::duration> slow{};
    // Moves every clock while threads of a member run.
    std::atomic<ElectionClock::rep> ahead{0};
    // What the program of each member says about itself in a greeting.
    std::vector<MemberVersions> programs;
    ReplicationWriteOptions options{.quorum_timeout = 60s, .retain_bytes = 64U * 1024U * 1024U, .handover_time = 60s,
        .handover_pause = 60s};
    std::vector<std::shared_ptr<TableCatalog>> catalogs{};

    // The last `learners` members start without a vote. `seeding` runs in the
    // directory that every member starts from. Without `endpoints` no member has
    // one that a connection could reach. The seed and its tables lack the
    // features `without`.
    explicit Cluster(std::size_t count = 3U, std::size_t learners = 0U, const std::vector<std::string>& seeding = {},
        const std::vector<std::string>& endpoints = {}, std::uint32_t without = 0U)
        : members(count), slow(count), programs(count, MemberVersions{kReplicationEntryVersion, kKnownFeatures.incompat}),
          catalogs(count) {
        for (std::size_t i = 0U; i < members; ++i) names.push_back(std::string(1U, static_cast<char>('a' + i)));
        const auto seed = temp.path() / "seed";
        {
            CatalogConfig config;
            config.data_dir = seed;
            if (without != 0U) {
                // New tables take the features of their directory.
                (void)std::make_shared<TableCatalog>(config);
                auto manifest = ReadDataDirManifest(seed).value();
                manifest.features.incompat &= ~without;
                AtomicWrite(DataDirManifestPath(seed), SerializeDataDirManifest(manifest), true, true);
            }
            auto initial = std::make_shared<TableCatalog>(config);
            {
                Session session(initial);
                Expect(session.Run("CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n");
                Expect(session.Run("CREATE TABLE other (n u16) CHUNK 4 x 4"), "+OK\r\n");
                Expect(session.Run("CREATE TABLE words (n u16 DEFAULT 0, w text(64) NULL) CHUNK 4 x 4"), "+OK\r\n");
                Expect(session.Run("CREATE TABLE mortal (n u16, until u64 NULL) CHUNK 4 x 4 WITH expire_column = until"), "+OK\r\n");
                (void)Revision(session.Run("SET BLOCK 0 0 IN t n = 1"));
                for (const auto& statement : seeding) Expect(session.Run(statement), "+OK\r\n");
            }
            const auto verifier = scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations);
            UserRegistry users(seed, std::make_pair(std::string("admin"), verifier), std::array<std::uint8_t, 32>{});
            users.Create("reader", verifier, false);
            users.Grant("reader", "words", Right::kRead);
        }
        std::ofstream roster(temp.path() / "roster");
        roster << "group a0123456789abcdef0123456789abcde\ngenesis " << PrintReplicationGenesis(seed) << '\n';
        for (std::size_t i = 0U; i < members; ++i)
            roster << (i + learners < members ? "voter " : "learner ") << names[i] << ' '
                   << (endpoints.empty() ? "chunks://" + names[i] + ".example:4242/" : endpoints.at(i)) << '\n';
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
        election->now = [this, i] { return now - slow[i] + ElectionClock::duration(ahead.load()); };
        election->seed = 10U + i;
        config.replication_elections = std::move(election);
        // Tests start each expiry sweep.
        config.expiry_interval = 0ms;
        config.maintenance_workers = 1U;
        config.min_free_disk_bytes = min_free_disk_bytes;
        config.replication_sync_writes = std::make_shared<const ReplicationWriteOptions>(options);
        return config;
    }

    void Open(std::size_t i, bool bootstrap = false) {
        catalogs[i].reset();
        catalogs[i] = std::make_shared<TableCatalog>(Config(i, bootstrap));
        for (std::size_t j = 0U; j < members; ++j) {
            if (j == i || !catalogs[j]) continue;
            Greet(j, i);
            Greet(i, j);
        }
    }

    // `at` connects to `member` and learns what program that is.
    void Greet(std::size_t at, std::size_t member) const {
        (*this)[at].SetPeerInstance(Id(names[member]), (*this)[member].instance, true, programs[member]);
    }

    // Leaves the files as they were at this moment, without the clean stop
    // that would make the tables durable first.
    void Kill(std::size_t i) {
        const auto copy = temp.path() / "crashed";
        std::filesystem::remove_all(copy);
        CopyDirectory(Path(i), copy);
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
        const auto request = sender.Request(Id(names[to]));
        if (!request) return false;
        const auto reply = (*this)[to].Receive(Id(names[from]), sender.instance, *request);
        sender.Observe(Id(names[to]), *request, reply);
        // As the thread of a running server that got the reply.
        Writes(from).ConfirmReads();
        return reply.accepted;
    }

    // Applies what is ready, and waits for a change of a whole table that
    // runs beside it.
    void Drain(std::size_t i) const {
        while (Writes(i).Step()) {}
        Writes(i).AwaitTableChange();
    }

    // The highest revision that this member's table reached.
    std::uint64_t Position(std::size_t i, const std::string& table) const {
        const auto lease = catalogs[i]->Require(table)->Acquire();
        return lease->store().CompletedRevision().value();
    }

    // Everything `from` has reaches `to` and is applied there.
    void CatchUp(std::size_t from, std::size_t to) const {
        for (unsigned int i = 0U; i < 32U; ++i) {
            (void)Deliver(from, to);
            Drain(to);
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

    // Runs `call` while its entries, or the question whether this member still
    // leads, reach one voter, and the entries the leader's tables.
    template <class Call>
    auto Pump(std::size_t leader, std::size_t voter, Call&& call) const {
        auto result = std::async(std::launch::async, std::forward<Call>(call));
        while (result.wait_for(0s) != std::future_status::ready) {
            (void)(*this)[leader].SyncLog();
            if ((*this)[leader].Status().last != (*this)[leader].Status().committed || Writes(leader).Confirming() != 0U)
                (void)Deliver(leader, voter);
            (void)Writes(leader).Step();
            std::this_thread::yield();
        }
        return result.get();
    }

    // Runs one write to its end.
    std::string Write(std::size_t leader, std::size_t voter, Session& session, const std::string& line,
        const Parameters& parameters = {}) const {
        return Pump(leader, voter, [&] { return session.Run(line, parameters); });
    }

    void ExpectClean(std::size_t i) {
        catalogs[i].reset();
        std::ostringstream report;
        if (VerifyDataDirectory(Path(i), report).errors != 0U) Expect(report.str(), "a clean directory");
        Open(i);
    }
};
// Leaves the member as an installation that failed after its first change does.
inline void NeedRestart(const Cluster& group, std::size_t member) {
    // The catalog owns the group and only shows it to others as const.
    auto& state = const_cast<ReplicationGroup&>(group.Group(member));
    const std::unique_lock exclusive(state.publication);
    state.recovery_required = true;
}

// The admitted peer session of one member, C by default, at another one.
struct PeerSession {
    CommandEngine engine;
    SessionState session{};

    PeerSession(const Cluster& group, std::size_t source, std::size_t member = 2U)
        : engine(EngineConfig{.require_auth = false}, group.catalogs[source]) {
        (void)engine.Execute(session, "HELLO 3\r\n");
        session.replication_peer = std::make_shared<const MemberRecord>(
            group.Group(source).membership->founders.at(member));
    }
    ChunkReplyMap Query(std::string_view statement, const Parameters& parameters = {}) {
        const auto wire = engine.Execute(session, std::string(statement) + "\r\n", parameters);
        const auto reply = DecodeReplicationValue(wire);
        assert(reply.type == '%');
        ChunkReplyMap fields;
        for (std::size_t i = 0U; i < reply.items.size(); i += 2U) {
            const auto& field = reply.items[i + 1U];
            fields.emplace(std::string(reply.items[i].text), ChunkReplyField{field.type,
                field.type == '$' ? std::string(field.text) : std::to_string(field.unsigned_value)});
        }
        return fields;
    }
};

// C fetches the directory that `source` copied and installs it. `staged` runs
// after the transfer.
inline void TakeDirectory(const Cluster& group, std::size_t source, const std::function<void()>& staged = {}) {
    PeerSession peer(group, source);
    const ReplicationQuery query = [&](std::string_view statement) { return peer.Query(statement); };
    const auto wanted = group[2].WantedDirectory().value();
    const auto receive = [&] {
        auto observed = wanted.position.index;
        return ReceiveReplicationSnapshot(*group.Group(2U).membership, query, wanted.term, observed);
    };
    // The first request only starts the copy.
    bool pending = false;
    try {
        (void)receive();
    } catch (const ReplicationCopyPending&) {
        pending = true;
    }
    assert(pending);
    group.Writes(source).MakeCopy();
    auto snapshot = receive();
    group.catalogs[2]->InstallElectionDirectory(wanted, snapshot,
        [&](const ReplicationTree& tree, const TableNamespace& names) {
            StageTreeFromPeer(group.Path(2U), query, tree, names);
            if (staged) staged();
        });
}

}  // namespace chunkdb::replication_test
