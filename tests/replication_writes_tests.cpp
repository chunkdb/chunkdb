// Synchronous writes of a replication group (docs/design/SYNCHRONOUS_WRITES.md): the
// write entry and the segmented log, commits with and without a quorum,
// leader changes, restarts, repeats by ID and crashes.
//
// The group of replication_cluster.hpp runs step by step.

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <sstream>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "backup.hpp"
#include "backup_metadata_test_access.hpp"
#include "checkpoint.hpp"
#include "chunk_file_header.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "catalog_feed.hpp"
#include "file_permissions.hpp"
#include "maintenance_pool.hpp"
#include "migrations_records.hpp"
#include "process_lock.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_log_segments.hpp"
#include "replication_push.hpp"
#include "replication_snapshot.hpp"
#include "replication_transfer.hpp"
#include "replication_tree.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "sectioned_chunk_form.hpp"
#include "store_manifest.hpp"
#include "table_expiry.hpp"
#include "test_utils.hpp"
#include "txn_group.hpp"
#include "txn_requests.hpp"
#include "txn_test_utils.hpp"
#include "typed_chunk_form.hpp"
#include "user_registry.hpp"
#include "verify.hpp"
#include "wait_test_utils.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;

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

void MaintenanceCodec() {
    MaintenanceEntry collection{.epoch = {}, .name = "one", .revision = 9U};
    collection.epoch[15] = 1U;
    collection.chunks = {{.coord = {-3, 4, 0}, .version = 8U, .commit_time_ms = 5U},
        {.coord = {5, -6, 7}, .version = 2U, .commit_time_ms = 0U}};
    MaintenanceEntry compaction{.epoch = collection.epoch, .name = "one", .revision = 12U, .before = 12U};
    assert(collection.last_revision() == 10U && compaction.last_revision() == 12U);
    for (const auto& entry : {collection, compaction}) {
        const auto bytes = EncodeMaintenanceEntry(entry);
        assert(DecodeMaintenanceEntry(bytes) == entry);
        const DirectoryLogEntry logged{{1U, 1U}, bytes};
        assert(IsMaintenanceEntry(logged) && IsTableEntry(logged) && !IsWriteEntry(logged));
        for (std::size_t size = 0U; size < bytes.size(); ++size)
            assert(Throws([&] { (void)DecodeMaintenanceEntry(std::span(bytes).first(size)); }));
    }
    const auto refused = [&](auto&& change) {
        auto damaged = collection;
        change(damaged);
        return Throws([&] { (void)EncodeMaintenanceEntry(damaged); });
    };
    assert(refused([](MaintenanceEntry& e) { std::swap(e.chunks[0], e.chunks[1]); }));
    assert(refused([](MaintenanceEntry& e) { e.chunks[0].version = 9U; }));
    assert(refused([](MaintenanceEntry& e) { e.before = 5U; }));
    assert(refused([](MaintenanceEntry& e) { e.chunks.clear(); }));
    assert(refused([](MaintenanceEntry& e) { e.chunks.clear(); e.before = 10U; }));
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
        log.Create(4U, 1U);
        append(log, 4U, 4U, {entry(1U, 5U)});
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
    // A stored value can have the bytes of a complete batch. Inside a torn
    // one they are no later batch.
    {
        DirectoryLogEntry carrier{{2U, 7U}, batch};
        carrier.payload.resize(batch.size() + 64U);
        const auto outer = ReplicationLogSegments::EncodeBatch(6U, 6U, std::vector{carrier});
        write(std::span(outer).first(outer.size() - 32U));
        contents = load();
        assert(contents.entries.size() == 2U && contents.torn_bytes == outer.size() - 32U);
    }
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
    ExpectPart(leader.Run("SHOW REPLICATION GROUP"), "$4\r\nrole\r\n$6\r\nleader\r\n");
    SessionState fresh;
    ExpectPart(leader.engine->Execute(fresh, "HELLO 3\r\n"), "sync_replication");
    ExpectPart(follower.Run("SET BLOCK 0 0 IN t n = 5"), "reason=not_leader leader_id=a leader_endpoint=chunks://a.example:4242/");
    ExpectPart(leader.Run("RECOVER TABLE t"), "reason=replication_fenced");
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
    assert(Revision(group.Write(0U, 1U, leader, "SET BLOCK 0 0 IN t n = 5")) == revision && group[0].Status().last == last);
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
    const auto request = group[0].Request(Id("b")).value();
    assert(request.entries.size() == kWriters);
    const auto receipt = group[1].Receive(Id("a"), group[0].instance, request);
    assert(receipt.accepted);
    group[0].Observe(Id("b"), request, receipt);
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
    Expect(s.Run("DELETE BLOCK 4 0 FROM other"), "_\r\n");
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
    (void)Revision(run("DELETE BLOCK 0 0 FROM t"));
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

// The same chunk as a parameter of SET CHUNKS.
// The log carries a write's tag in its frame, so watches on every member see
// it, for a single write and for every table of a transaction.
void WriteTagsReachEveryMember() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    std::vector<std::unique_ptr<FeedSubscription>> watches;
    for (std::size_t i = 0U; i < 2U; ++i)
        for (const auto* table : {"t", "other"}) watches.push_back(group.catalogs[i]->Require(table)->SubscribeFeed());
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 2 TAG $1", {"single"}));
    Expect(s.Run("BEGIN TAG $1", {"group"}), "+OK\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN t n = 3"), "_\r\n");
    Expect(s.Run("SET BLOCK 0 0 IN other n = 3"), "_\r\n");
    ExpectPart(group.Write(0U, 1U, s, "COMMIT"), "versions");
    group.CatchUp(0U, 1U);
    const auto tagged = [](FeedSubscription& watch, std::string_view tag) {
        const auto event = watch.Next(30s);
        assert(event && event->kind == FeedEntry::Kind::kChange && event->tag && *event->tag == tag);
    };
    for (std::size_t i = 0U; i < 2U; ++i) {
        tagged(*watches[2U * i], "single");
        tagged(*watches[2U * i], "group");
        tagged(*watches[2U * i + 1U], "group");
    }
}

std::string ChunkForm(Session& session, const std::string& line) {
    const auto reply = session.Run(line);
    assert(reply.starts_with('$') && reply.ends_with("\r\n"));
    const auto start = reply.find("\r\n") + 2U;
    const std::span bytes(reinterpret_cast<const std::uint8_t*>(reply.data() + start), reply.size() - start - 2U);
    const auto header = ParseChunkFormSections(bytes, bytes.size(), ChunkFormReadMode::kRead).header;
    const auto geometry = session.catalog->Require("t")->geometry();
    auto state = DecodeSectionedChunkState(geometry, bytes, kVarMaxChunkBytesLimit);
    state.version = header.chunk_version;
    state.commit_time_ms = header.commit_time_ms;
    state.written = true;
    const std::vector<std::size_t> every_column;
    const auto form = EncodeSectionedChunkState(geometry, state, kVarMaxChunkBytesLimit, every_column);
    return {reinterpret_cast<const char*>(form.data()), form.size()};
}

// However many chunks such a statement changes, it is one entry with one
// revision, and one that changes nothing is none.
void AreaAndBatchWritesAreOneEntry() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session follower(group.catalogs[1]);
    const auto run = [&](const std::string& line, const Parameters& parameters = {}) {
        return group.Write(0U, 1U, s, line, parameters);
    };
    const auto last = [&] { return group[0].Status().last.index; };
    auto before = last();
    const auto inserted = run("SET BLOCKS 0 0 TO 7 0 IN t n = pos_x + 10 WHERE NOT EXISTS RETURNING NEW n");
    ExpectPart(inserted, "%4\r\n$6\r\nchunks\r\n:2\r\n$6\r\nblocks\r\n:7\r\n");
    assert(last() == before + 1U);
    Expect(s.Run("GET BLOCK 0 0 FROM t"), Row(1U));
    Expect(s.Run("GET BLOCK 5 0 FROM t"), Row(15U));
    before = last();
    ExpectPart(run("SET AREA 0 0 TO 1 0 IN t n = n"), "$6\r\nchunks\r\n:0\r\n");
    assert(last() == before);
    ExpectPart(follower.Run("SET AREA 0 0 TO 1 0 IN t n = 1"), "reason=not_leader");
    // WITHIN leaves one chunk of the ball, or none, which has no entry either.
    ExpectPart(run("SET AREA AROUND 0 0 RADIUS 1 WITHIN 1 0 TO 9 9 IN t n = n + 5"), "$6\r\nchunks\r\n:1\r\n");
    ExpectPart(run("SET AREA AROUND 0 0 RADIUS 1 WITHIN 1 0 TO 9 9 IN t n = n - 5"), "$6\r\nchunks\r\n:1\r\n");
    assert(last() == before + 2U);
    before = last();
    for (const auto* empty : {"SET AREA AROUND 0 0 RADIUS 1 WITHIN 1 1 TO 9 9 IN t n = 1",
             "DELETE AREA AROUND 0 0 RADIUS 1 WITHIN 1 1 TO 9 9 FROM t",
             "COPY AREA AROUND 0 0 RADIUS 1 WITHIN 1 1 TO 9 9 FROM t INTO other AT 0 0",
             "MOVE AREA AROUND 0 0 RADIUS 1 WITHIN 1 1 TO 9 9 IN t AT 0 0"}) {
        ExpectPart(run(empty), "%3\r\n$6\r\nchunks\r\n:0\r\n$6\r\nblocks\r\n:0\r\n$8\r\nversions\r\n*0\r\n");
        ExpectPart(follower.Run(empty), "reason=not_leader");
    }
    assert(last() == before);

    const auto form = ChunkForm(s, "GET CHUNK 1 0 FROM t");
    ExpectPart(follower.Run("SET CHUNKS IN t (4 0 $1)", {form}), "reason=not_leader");
    ExpectPart(run("SET CHUNKS IN t (4 0 $1 IF VERSION 0), (5 0 $2 IF ABSENT)", {form, form}),
        "$6\r\nchunks\r\n:2\r\n$6\r\nblocks\r\n:8\r\n");
    assert(last() == before + 1U);
    // One failed condition refuses the whole statement.
    ExpectPart(run("SET CHUNKS IN t (6 0 $1), (4 0 $2 IF VERSION 0)", {form, form}),
        "VERSION_MISMATCH reason=if_version chunk=4,0");
    Expect(s.Run("GET BLOCK 24 0 FROM t"), "_\r\n");
    assert(last() == before + 1U);

    Expect(s.Run("BEGIN"), "+OK\r\n");
    ExpectPart(s.Run("SET AREA 4 0 TO 5 0 IN t n = n + 100"), "$6\r\nchunks\r\n:2\r\n");
    ExpectPart(s.Run("DELETE AREA 0 0 TO 0 0 FROM t"), "$6\r\nchunks\r\n:1\r\n");
    (void)Revision(run("COMMIT"));
    assert(last() == before + 2U);
    group.CatchUp(0U, 1U);
    Expect(follower.Run("GET BLOCK 0 0 FROM t"), "_\r\n");
    Expect(follower.Run("GET BLOCK 5 0 FROM t"), Row(15U));
    Expect(follower.Run("GET BLOCK 17 0 FROM t"), Row(115U));
    follower.Close();
    group.ExpectClean(1U);
}

// A copy reads one table under the locks of the other, and a move writes what
// it reads. Each is one entry that names only the written table.
void CopiesAndMovesAreOneEntry() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session follower(group.catalogs[1]);
    const auto run = [&](const std::string& line) { return group.Write(0U, 1U, s, line); };
    const auto last = [&] { return group[0].Status().last.index; };
    ExpectPart(run("SET BLOCKS 0 0 TO 5 1 IN t n = pos_x + 10 WHERE EXISTS OR NOT EXISTS"), "$6\r\nblocks\r\n:12\r\n");
    // Either epoch order of the two tables, one of which has the lower epoch.
    for (const auto* tables : {"FROM t INTO other AT -3 2", "FROM other INTO t AT 20 20"}) {
        const auto before = last();
        ExpectPart(run("COPY BLOCKS " + std::string(tables[5] == 't' ? "0 0 TO 5 1 " : "-3 2 TO 2 3 ") + tables),
            "$6\r\nblocks\r\n:12\r\n");
        assert(last() == before + 1U);
    }
    const auto before = last();
    ExpectPart(run("MOVE BLOCKS 0 0 TO 5 1 IN t AT 1 0 RETURNING NEW n"), "$6\r\nblocks\r\n:14\r\n");
    assert(last() == before + 1U);
    ExpectPart(run("COPY BLOCKS 0 0 TO 5 1 FROM t INTO t AT 0 0"), "$6\r\nchunks\r\n:0\r\n");
    assert(last() == before + 1U);
    ExpectPart(follower.Run("COPY AREA 0 0 TO 0 0 FROM t INTO other AT 0 0"), "reason=not_leader");
    group.CatchUp(0U, 1U);
    for (auto* session : {&s, &follower}) {
        Expect(session->Run("GET BLOCK 0 0 FROM t"), "_\r\n");
        Expect(session->Run("GET BLOCK 6 1 FROM t"), Row(15U));
        Expect(session->Run("GET BLOCK -3 2 FROM other"), Row(10U));
        Expect(session->Run("GET BLOCK 25 21 FROM t"), Row(15U));
    }
    follower.Close();
    group.ExpectClean(1U);
}

// A deleted chunk keeps its files until the leader collects it. The
// tombstones and their compaction then are the same on every member, also
// after a restart that applies the log again.
void DeletedChunksAreCollectedThroughTheLog() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    group.Writes(0U).MakeAppliedDurable();
    for (const auto* x : {"40", "44"}) {
        (void)Revision(group.Write(0U, 1U, s, std::string("SET BLOCK ") + x + " 0 IN t n = 1"));
        (void)Revision(group.Write(0U, 1U, s, std::string("DELETE BLOCK ") + x + " 0 FROM t"));
    }
    const auto files = [&](std::size_t i) {
        std::size_t count = 0U;
        for (const auto& file : std::filesystem::recursive_directory_iterator(group.Path(i) / "tables" / "t"))
            count += file.path().extension() == ".wal" || file.path().extension() == ".chk" ? 1U : 0U;
        return count;
    };
    const auto held = files(0U);
    const auto collect = [&] { return group.Pump(0U, 1U, [&] { return group.Writes(0U).CollectEmptyChunks(); }); };
    assert(collect() == 2U && collect() == 0U && files(0U) == held - 2U);
    // A chunk that is written again keeps its content.
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 44 0 IN t n = 2"));
    group.CatchUp(0U, 1U);
    const auto floor = [&](std::size_t i) {
        const auto lease = group.catalogs[i]->Require("t")->Acquire();
        return lease->store().RetainedDeletionFloor();
    };
    assert(floor(0U) == 0U && floor(1U) == 0U);

    Session follower(group.catalogs[1]);
    const std::string compact = "COMPACT TOMBSTONES t BEFORE 18446744073709551615";
    ExpectPart(follower.Run(compact), "reason=not_leader");
    const auto raised = Revision(group.Write(0U, 1U, s, compact));
    assert(raised != 0U && floor(0U) == raised);
    // It would not raise the floor again, so no entry repeats it.
    const auto last = group[0].Status().last;
    assert(Revision(group.Write(0U, 1U, s, "COMPACT TOMBSTONES t BEFORE " + std::to_string(raised))) == raised);
    assert(group[0].Status().last == last);
    const auto written = Revision(group.Write(0U, 1U, s, "SET BLOCK 40 0 IN t n = 3"));
    assert(written > raised);
    group.CatchUp(0U, 1U);
    assert(floor(1U) == raised);
    s.Close();
    follower.Close();
    for (std::size_t i = 0U; i < 2U; ++i) {
        group.Crash(i);
        assert(floor(i) == raised);
        Session member(group.catalogs[i]);
        Expect(member.Run("GET BLOCK 40 0 FROM t"), Row(3U));
        Expect(member.Run("GET BLOCK 44 0 FROM t"), Row(2U));
        member.Close();
        group.ExpectClean(i);
    }
}

StoreManifest TableManifest(const Cluster& group, std::size_t member, const std::string& table) {
    return ReadStoreManifest(group.Path(member) / "tables" / table).value();
}

void ExpectSameTable(const Cluster& group, std::size_t member, const std::string& table) {
    const auto leader = TableManifest(group, 0U, table);
    const auto other = TableManifest(group, member, table);
    assert(leader.store_id == other.store_id && leader.features.incompat == other.features.incompat && leader.schema == other.schema);
    assert(leader.chunk_schema == other.chunk_schema && leader.options == other.options);
}

// The compaction dropped what an earlier entry would need, so a restart must
// know that it was committed.
void ACompactionProvesItsOwnCommit() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 40 0 IN t n = 1"));
    group.CatchUp(0U, 1U);
    for (std::size_t i = 0U; i < 2U; ++i) group.Writes(i).MakeAppliedDurable();
    (void)Revision(group.Write(0U, 1U, s, "DELETE BLOCK 40 0 FROM t"));
    const auto floor = Revision(group.Write(0U, 1U, s, "COMPACT TOMBSTONES t BEFORE 18446744073709551615"));
    group.CatchUp(0U, 1U);
    s.Close();
    for (std::size_t i = 0U; i < 2U; ++i) {
        group.Crash(i);
        Session member(group.catalogs[i]);
        Expect(member.Run("GET BLOCK 40 0 FROM t"), "_\r\n");
        const auto lease = group.catalogs[i]->Require("t")->Acquire();
        assert(lease->store().RetainedDeletionFloor() == floor);
    }
    assert(group.Position(0U, "t") == group.Position(1U, "t"));
    for (std::size_t i = 0U; i < 2U; ++i) group.ExpectClean(i);
}

// A change of the table, a collection and a compaction take a revision that
// no chunk holds. Every member reports it, also after a restart.
void EveryMemberReportsTheSamePosition() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    const auto check = [&] {
        const auto position = group.Position(0U, "t");
        group.CatchUp(0U, 1U);
        assert(group.Position(1U, "t") == position);
        // The log no longer brings anything back.
        for (std::size_t i = 0U; i < 2U; ++i) group.Writes(i).MakeAppliedDurable();
        group.ExpectClean(1U);
        assert(group.Position(1U, "t") == position);
    };
    const auto before = group.Position(0U, "t");
    // It changes nothing, and still takes a revision.
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = 256"), "+OK\r\n");
    assert(group.Position(0U, "t") > before);
    check();
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    check();
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 40 0 IN t n = 1"));
    (void)Revision(group.Write(0U, 1U, s, "DELETE BLOCK 40 0 FROM t"));
    assert(group.Pump(0U, 1U, [&] { return group.Writes(0U).CollectEmptyChunks(); }) == 1U);
    check();
    (void)Revision(group.Write(0U, 1U, s, "COMPACT TOMBSTONES t BEFORE 18446744073709551615"));
    check();
    // A copy of the directory carries it too.
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    TakeDirectory(group, 0U);
    assert(group.Position(2U, "t") == group.Position(0U, "t"));
}

// While one table changes as a whole, the others go on: on the leader, where
// a statement makes the change, and on a member that repeats it.
void ATableChangeLetsOtherTablesGoOn() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session writer(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 40 0 IN t n = 1"));
    (void)Revision(group.Write(0U, 1U, s, "DELETE BLOCK 40 0 FROM t"));
    std::array<std::promise<void>, 2U> reached;
    std::array<std::promise<void>, 2U> release;
    for (std::size_t i = 0U; i < 2U; ++i)
        group.Writes(i).SetTableChangeHookForTests([&, i](const std::string& table) {
            assert(table == "t");
            reached[i].set_value();
            release[i].get_future().wait();
        });
    auto compact = std::async(std::launch::async,
        [&] { return s.Run("COMPACT TOMBSTONES t BEFORE 18446744073709551615"); });
    auto held = reached[0].get_future();
    while (held.wait_for(0s) != std::future_status::ready) {
        (void)group[0].SyncLog();
        if (group[0].Status().last != group[0].Status().committed) (void)group.Deliver(0U, 1U);
        (void)group.Writes(0U).Step();
        std::this_thread::yield();
    }
    const auto before = group.Writes(0U).Applied();
    (void)Revision(group.Write(0U, 1U, writer, "SET BLOCK 0 0 IN other n = 5"));
    Expect(writer.Run("GET BLOCK 0 0 FROM other"), Row(5U));
    // The position waits for the change, so a restart starts before it.
    assert(compact.wait_for(0s) != std::future_status::ready && group.Writes(0U).Applied() == before);
    release[0].set_value();
    (void)Revision(compact.get());
    assert(group.Writes(0U).Applied() == group[0].Status().committed.index);

    held = reached[1].get_future();
    while (group[1].Status().committed != group[0].Status().committed) (void)group.Deliver(0U, 1U);
    while (group.Writes(1U).Step()) {}
    held.wait();
    Session follower(group.catalogs[1]);
    Expect(follower.Run("GET BLOCK 0 0 FROM other"), Row(5U));
    assert(group.Writes(1U).Applied() < group[1].Status().committed.index);
    release[1].set_value();
    group.Drain(1U);
    assert(group.Writes(1U).Applied() == group[1].Status().committed.index);
    for (std::size_t i = 0U; i < 2U; ++i) group.Writes(i).SetTableChangeHookForTests({});
}

// However many chunks a collection has, the applying thread syncs only a few
// files for it.
void ACollectionSharesItsSyncs() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    constexpr std::size_t kChunks = 96U;
    const auto until = std::to_string(4U * kChunks - 1U);
    for (std::size_t i = 0U; i < kChunks; ++i)
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK " + std::to_string(4U * i) + " 0 IN words n = 1"));
    ExpectPart(group.Write(0U, 1U, s, "DELETE AREA 0 0 TO " + until + " 0 FROM words"),
        "$6\r\nchunks\r\n:" + std::to_string(kChunks) + "\r\n");
    group.Writes(0U).MakeAppliedDurable();
    std::atomic<std::size_t> syncs{0U};
    SetFileSyncObserverForTests([&](const std::filesystem::path&) { ++syncs; });
    const auto collected = group.Pump(0U, 1U, [&] { return group.Writes(0U).CollectEmptyChunks(); });
    SetFileSyncObserverForTests({});
    assert(collected == kChunks && syncs < kChunks);
    s.Close();
    group.ExpectClean(0U);
}

// The copy waits for a table that a WATCH closes, the WATCH for a writer, and
// the writer for the applying thread, which nothing may hold then.
void ACopyBehindAWatchStopsNoWrite() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 91"); });
    group.AwaitPending(0U, 1U);
    const auto table = group.catalogs[0]->Require("t");
    auto watch = test::RunUntilWaiting(test::WaitPoint::kLeases, [&] { return table->SubscribeFeed(); });
    auto copy = std::async(std::launch::async, [&] { group.Writes(0U).MakeCopy(); });
    BackupTestAccess::WaitForPinWaiter(*table);
    group.Commit(0U, 1U);
    (void)Revision(reply.get());
    assert(watch.get() != nullptr);
    copy.get();
    assert(group.Writes(0U).CurrentCopy()->position == group[0].Status().committed);
}

// Stops a copy when it first reaches a point, until the test lets it go.
class HeldCopy final : public BackupTestHook {
  public:
    HeldCopy(TableCatalog& catalog, Point point, std::string_view table = {})
        : catalog_(catalog), point_(point), table_(table) {
        catalog_.SetBackupHookForTests(this);
    }
    ~HeldCopy() override { catalog_.SetBackupHookForTests(nullptr); }
    void Run(Point point, std::string_view table, std::uint64_t) override {
        if (point != point_ || (!table_.empty() && table != table_)) return;
        std::unique_lock lock(mutex_);
        if (std::exchange(reached_, true)) return;
        changed_.notify_all();
        changed_.wait(lock, [&] { return released_; });
    }
    void Wait() {
        std::unique_lock lock(mutex_);
        assert(changed_.wait_for(lock, 60s, [&] { return reached_; }));
    }
    void Release() {
        std::lock_guard lock(mutex_);
        released_ = true;
        changed_.notify_all();
    }

  private:
    TableCatalog& catalog_;
    const Point point_;
    const std::string table_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool reached_ = false;
    bool released_ = false;
};

std::filesystem::path CopyPath(const Cluster& group) { return std::filesystem::canonical(group.temp.path()) / "copy"; }

// A private copy of one member's tables, on a leader or a follower.
BackupResult CopyTables(const Cluster& group, std::size_t i, std::stop_token stop = {}) {
    const auto target = CopyPath(group);
    std::filesystem::remove_all(target);
    if (!CreateOwnerOnlyDirectory(target)) Expect("an existing copy", "a new directory");
    const auto cut = group.Writes(i).CutForCopy();
    return group.catalogs[i]->BackupTo(target, {.cancelled = stop, .private_copy = true, .cut = cut.get()});
}

// The committed entries of the leader reach the member, which applies none.
void DeliverAll(const Cluster& group, std::size_t from, std::size_t to) {
    while (group[to].Status().committed != group[from].Status().committed) (void)group.Deliver(from, to);
}

std::uint64_t CopiedRevision(const BackupResult& copy, std::string_view table) {
    const auto found = std::ranges::find(copy.tables, table, &BackupTableCut::name);
    assert(found != copy.tables.end());
    return found->revision;
}

// The change of a table needs a pin of the copy, the next entry of the table
// needs the change, and the copy needs the gate which that entry holds. The
// copy gives its pins up and has the change whole.
void ACopyOfAFollowerGivesWayToATableChange() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    // Every other table, t among them, is pinned here.
    HeldCopy held(*group.catalogs[1], BackupTestHook::Point::kBeforeTablePin, "words");
    auto copying = std::async(std::launch::async, [&] { return CopyTables(group, 1U); });
    held.Wait();
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    std::map<std::uint64_t, std::uint64_t> expected{{group[0].Status().committed.index, group.Position(0U, "t")}};
    DeliverAll(group, 0U, 1U);
    while (group.Writes(1U).Step()) {}
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5, m = 6"));
    expected.emplace(group[0].Status().committed.index, group.Position(0U, "t"));
    DeliverAll(group, 0U, 1U);
    auto applying = std::async(std::launch::async, [&] {
        while (group.Writes(1U).Step()) {}
    });
    held.Release();
    const auto copy = copying.get();
    applying.get();
    group.Drain(1U);
    const auto cut = copy.replication.value();
    assert(expected.contains(cut.index) && CopiedRevision(copy, "t") == expected.at(cut.index));
    assert(ReadStoreManifest(CopyPath(group) / "tables" / "t")->schema.columns.size() == 2U);
    assert(cut.member == "b" && cut.group == group.Group(1U).membership.group);
    assert(group[0].CutAt({cut.term, cut.index})->prefix == cut.prefix);
    Session follower(group.catalogs[1]);
    Expect(follower.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:5\r\n:6\r\n");
}

// A table can come or go while the copy pins the ones that it found.
void ACopyOfAFollowerHasTheTablesOfItsCut() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    const auto found = [&](const BackupResult& copy, bool fresh) {
        assert(copy.tables.size() == (fresh ? 5U : 4U));
        assert(std::ranges::any_of(copy.tables, [](const auto& table) { return table.name == "fresh"; }) == fresh);
        assert(std::filesystem::exists(CopyPath(group) / "tables" / "fresh") == fresh);
        assert(copy.replication->index == group[0].Status().committed.index);
    };
    {
        HeldCopy held(*group.catalogs[1], BackupTestHook::Point::kBeforeTablePin);
        auto copying = std::async(std::launch::async, [&] { return CopyTables(group, 1U); });
        held.Wait();
        Expect(group.Write(0U, 1U, s, "CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN fresh n = 5"));
        group.CatchUp(0U, 1U);
        held.Release();
        found(copying.get(), true);
    }
    HeldCopy held(*group.catalogs[1], BackupTestHook::Point::kBeforeTablePin);
    auto copying = std::async(std::launch::async, [&] { return CopyTables(group, 1U); });
    held.Wait();
    Expect(group.Write(0U, 1U, s, "DROP TABLE fresh"), "+OK\r\n");
    DeliverAll(group, 0U, 1U);
    // The change runs from here on, and waits for the copy.
    while (group.Writes(1U).Step()) {}
    held.Release();
    found(copying.get(), false);
}

// Copies follow each other on a member that applies every kind of change.
void CopiesOfAFollowerAreWholeUnderChanges() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    // The revision of each table by log index, unset for one without a write.
    std::map<std::uint64_t, std::map<std::string, std::optional<std::uint64_t>>> expected;
    const auto note = [&](bool empty = false) {
        auto& tables = expected[group[0].Status().committed.index];
        for (const std::string name : {"extra", "mortal", "other", "t", "words"}) {
            if (!group.catalogs[0]->Find(name)) continue;
            tables[name] = name == "extra" && empty ? std::nullopt : std::optional(group.Position(0U, name));
        }
        group.CatchUp(0U, 1U);
    };
    note();
    std::atomic<bool> done{false};
    auto copying = std::async(std::launch::async, [&] {
        std::vector<BackupResult> copies;
        do copies.push_back(CopyTables(group, 1U));
        while (!done);
        return copies;
    });
    for (unsigned int round = 0U; round < 4U; ++round) {
        for (const auto* line : {"SET BLOCK 40 0 IN t n = 1", "DELETE BLOCK 40 0 FROM t"}) {
            (void)Revision(group.Write(0U, 1U, s, line));
            note();
        }
        assert(group.Pump(0U, 1U, [&] { return group.Writes(0U).CollectEmptyChunks(); }) == 1U);
        note();
        (void)Revision(group.Write(0U, 1U, s, "COMPACT TOMBSTONES t BEFORE 18446744073709551615"));
        note();
        Expect(group.Write(0U, 1U, s, "CREATE TABLE extra (n u16) CHUNK 4 x 4"), "+OK\r\n");
        note(/*empty=*/true);
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN extra n = 2"));
        note();
        Expect(group.Write(0U, 1U, s, "ALTER TABLE t SET checkpoint_updates = " + std::to_string(200U + round)), "+OK\r\n");
        note();
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 3"));
        note();
        Expect(group.Write(0U, 1U, s, "DROP TABLE extra"), "+OK\r\n");
        note();
    }
    done = true;
    for (const auto& copy : copying.get()) {
        const auto& tables = expected.at(copy.replication.value().index);
        assert(copy.tables.size() == tables.size());
        for (const auto& [name, revision] : tables) {
            const auto copied = CopiedRevision(copy, name);
            assert(!revision || copied == *revision);
        }
    }
    s.Close();
    for (std::size_t i = 0U; i < 2U; ++i) group.ExpectClean(i);
}

// The entry could have reached one of its tables and not the next one.
void AFailedMemberMakesNoCopy() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    HeldCopy held(*group.catalogs[1], BackupTestHook::Point::kBeforeTablePin, "words");
    const auto refused = [&] {
        try {
            (void)CopyTables(group, 1U);
        } catch (const ReplicationWriteRefused& error) {
            return error.reason() == "replication_fenced";
        }
        return false;
    };
    auto copying = std::async(std::launch::async, refused);
    held.Wait();
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 80"); });
    group.AwaitPending(0U, 1U);
    auto request = group[0].Request(Id("b")).value();
    auto write = DecodeWriteEntry(request.entries.at(0).payload);
    write.tables[0].chunks[0].before_revision -= 1U;
    request.entries[0].payload = EncodeWriteEntry(write);
    request.commit = request.entries[0].position.index;
    assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
    assert(group.Writes(1U).Step() && group.Writes(1U).Failed());
    held.Release();
    assert(copying.get());
    assert(refused());
    group.Commit(0U, 2U);
    (void)Revision(reply.get());
}

// A backup statement holds the only place for one, and its files. The copy for
// a member needs neither and leaves the staging of the statement alone.
void ACopyRunsBesideABackup() {
    Cluster group;
    group.Elect(0U, 1U);
    auto& catalog = *group.catalogs[0];
    const auto root = std::filesystem::canonical(group.temp.path());
    const auto staged = [&] {
        const std::filesystem::directory_iterator entries(group.Path(0U) / kBackupStagingName);
        return std::count_if(begin(entries), end(entries),
            [](const auto& entry) { return std::filesystem::exists(entry.path() / "tables" / "t" / "table.manifest"); });
    };
    HeldCopy held(catalog, BackupTestHook::Point::kBeforeCopy);
    std::stop_source cancel;
    auto backup = std::async(std::launch::async, [&] {
        return Throws([&] { (void)catalog.BackupTo(root / "backup", {.cancelled = cancel.get_token()}); });
    });
    held.Wait();
    assert(staged() == 1);
    group.Writes(0U).MakeCopy();
    assert(group.Writes(0U).CurrentCopy()->position == group[0].Status().committed);
    assert(staged() == 1);
    cancel.request_stop();
    held.Release();
    assert(backup.get() && staged() == 0);
}

// Each wait of a copy ends with its stop and leaves every gate free.
void ACancelledCopyLeavesTheGatesFree() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    std::promise<void> release;
    group.Writes(1U).SetTableChangeHookForTests([&](const std::string&) { release.get_future().wait(); });
    Expect(group.Write(0U, 1U, s, "ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    DeliverAll(group, 0U, 1U);
    while (group.Writes(1U).Step()) {}
    const auto cancelled = [&](std::stop_token stop) { return Throws([&] { (void)CopyTables(group, 1U, stop); }); };
    {
        // It waits for the change that cannot end.
        std::stop_source stop;
        auto copy = std::async(std::launch::async, cancelled, stop.get_token());
        stop.request_stop();
        assert(copy.get());
    }
    release.set_value();
    group.Drain(1U);
    group.Writes(1U).SetTableChangeHookForTests({});
    {
        // It waits for the apply gate with its pins.
        const auto pause = group.Writes(1U).PauseApplication();
        HeldCopy held(*group.catalogs[1], BackupTestHook::Point::kBeforeTablePin, "words");
        std::stop_source stop;
        auto copy = std::async(std::launch::async, cancelled, stop.get_token());
        held.Wait();
        held.Release();
        stop.request_stop();
        assert(copy.get());
    }
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 5"));
    group.CatchUp(0U, 1U);
    const auto copy = CopyTables(group, 1U);
    assert(copy.replication->index == group[0].Status().committed.index);
    assert(CopiedRevision(copy, "t") == group.Position(0U, "t"));
}

// A member that lost the leadership can still have a copy to make. Its pins
// would stop an installation, which holds the apply gate.
void AMemberThatFollowsMakesNoCopyForOthers() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const auto pause = group.Writes(1U).PauseApplication();
    assert(Throws([&] { group.Writes(1U).MakeCopy(); }));
}

// Nothing is decided while a change of a definition waits for another one, so
// it gives up at the wait limit.
void ADefinitionDoesNotWaitForever() {
    Cluster group;
    group.options.quorum_timeout = 1ms;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    Session other(group.catalogs[0]);
    auto alter = std::async(std::launch::async, [&] { return s.Run("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"); });
    group.AwaitPending(0U, 1U);
    ExpectPart(other.Run("CREATE TABLE late (n u16) CHUNK 4 x 4"), "INVALID_ARGUMENT reason=no_quorum");
    group.Commit(0U, 1U);
    Expect(alter.get(), "+OK\r\n");
    // The refused statement left no place in the queue behind.
    Expect(group.Write(0U, 1U, other, "CREATE TABLE late (n u16) CHUNK 4 x 4"), "+OK\r\n");
}

// Tables are created, changed and dropped on the leader. Every member ends
// with the same epochs, columns, options and data, also after a restart that
// applies any part of the log again.
void TableDefinitionsReachEveryMember() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session follower(group.catalogs[1]);
    group.Writes(0U).MakeAppliedDurable();
    const auto run = [&](const std::string& line) { return group.Write(0U, 1U, s, line); };
    const auto change = [&](const std::string& line) { Expect(run(line), "+OK\r\n"); };

    ExpectPart(follower.Run("CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "reason=not_leader leader_id=a");
    change("CREATE TABLE fresh (n u16) CHUNK 4 x 4");
    ExpectPart(run("CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "TABLE_EXISTS");
    const auto last = group[0].Status().last;
    Expect(run("CREATE TABLE IF NOT EXISTS fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
    assert(group[0].Status().last == last);
    (void)Revision(run("SET BLOCK 0 0 IN fresh n = 300"));

    // Both ends of a watch get the new column at the same revision.
    group.CatchUp(0U, 1U);
    {
        const auto leader_watch = group.catalogs[0]->Require("fresh")->SubscribeFeed();
        const auto other_watch = group.catalogs[1]->Require("fresh")->SubscribeFeed();
        change("ALTER TABLE fresh ADD COLUMN m u16 DEFAULT 3");
        (void)Revision(run("SET BLOCK 4 0 IN fresh n = 6, m = 7"));
        group.CatchUp(0U, 1U);
        const auto first = leader_watch->Next(30s);
        const auto second = other_watch->Next(30s);
        assert(first && second && first->kind == FeedEntry::Kind::kSchema && second->kind == FeedEntry::Kind::kSchema);
        assert(first->position == second->position && first->schema_version == second->schema_version);
    }
    Expect(follower.Run("GET BLOCK 0 0 FROM fresh"), "*2\r\n:300\r\n:3\r\n");
    Expect(follower.Run("GET BLOCK 4 0 FROM fresh"), "*2\r\n:6\r\n:7\r\n");

    // A change that the stored values forbid stages nothing.
    const auto before = group[0].Status().last;
    ExpectPart(s.Run("ALTER TABLE fresh ALTER COLUMN n TYPE u8"), "cannot be narrowed");
    ExpectPart(s.Run("ALTER TABLE fresh ADD CHECK small (n < 100)"), "CHECK_FAILED");
    assert(group[0].Status().last == before);
    Expect(s.Run("GET BLOCK 0 0 FROM fresh"), "*2\r\n:300\r\n:3\r\n");
    change("ALTER TABLE fresh ALTER COLUMN m TYPE u8");
    change("ALTER TABLE fresh ADD CHECK large (n < 1000)");
    ExpectPart(s.Run("SET BLOCK 0 0 IN fresh n = 2000"), "CHECK_FAILED");
    change("ALTER TABLE fresh ADD CHUNK COLUMN biome u8 DEFAULT 2");
    change("ALTER TABLE fresh SET checkpoint_updates = 77");
    const auto old = Revision(run("SET BLOCK 0 0 IN fresh n = 301"));
    group.CatchUp(0U, 1U);
    ExpectSameTable(group, 1U, "fresh");

    // A table of the same name is another table, with later versions.
    const auto epoch = TableManifest(group, 0U, "fresh").store_id;
    change("DROP TABLE fresh");
    ExpectPart(s.Run("GET BLOCK 0 0 FROM fresh"), "NO_TABLE");
    change("CREATE TABLE fresh (n u16) CHUNK 4 x 4");
    assert(TableManifest(group, 0U, "fresh").store_id != epoch);
    assert(Revision(run("SET BLOCK 0 0 IN fresh n = 8")) > old);
    change("DROP TABLE other");
    change("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4");
    (void)Revision(run("SET BLOCK 4 0 IN t n = 9"));
    s.Close();
    follower.Close();

    // C applies all of it at once. The others have every change already, but
    // their applied positions are behind.
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    for (std::size_t i = 0U; i < 3U; ++i) {
        group.Crash(i);
        Session member(group.catalogs[i]);
        Expect(member.Run("GET BLOCK 0 0 FROM fresh"), Row(8U));
        ExpectPart(member.Run("GET BLOCK 0 0 FROM other"), "NO_TABLE");
        Expect(member.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:1\r\n:4\r\n");
        Expect(member.Run("GET BLOCK 4 0 FROM t"), "*2\r\n:9\r\n:4\r\n");
        member.Close();
        group.ExpectClean(i);
        ExpectSameTable(group, i, "fresh");
        ExpectSameTable(group, i, "t");
    }

    // Another leader goes on with the tables and with later versions.
    group.Elect(2U, 1U);
    Session next(group.catalogs[2]);
    Expect(group.Write(2U, 1U, next, "DROP TABLE fresh"), "+OK\r\n");
    Expect(group.Write(2U, 1U, next, "CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
    assert(Revision(group.Write(2U, 1U, next, "SET BLOCK 0 0 IN fresh n = 1")) > old);
}

// A member that did not decide a change tells its own catalog watches.
void CatalogWatchesFollowTheLog() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    Session watcher(group.catalogs[1]);
    ExpectPart(watcher.Run("WATCH CATALOG"), "epoch");
    const auto& watch = watcher.state.catalog_watch;
    const auto whole = watch->Next();
    assert(whole && whole->bytes->find("fresh") == std::string::npos && !watch->Next());
    Expect(group.Write(0U, 1U, s, "CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    const auto created = watch->Next();
    assert(created && created->bytes->find("fresh") != std::string::npos);
    Expect(group.Write(0U, 1U, s, "DROP TABLE fresh"), "+OK\r\n");
    group.CatchUp(0U, 1U);
    const auto dropped = watch->Next();
    assert(dropped && dropped->bytes->find("fresh") != std::string::npos);
}

// The next leader decides an ALTER that its statement could not finish.
void ADefinitionSurvivesItsLeader() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"); });
    group.AwaitPending(0U, 1U);
    assert(group.Deliver(0U, 1U));
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    Expect(next.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:1\r\n:4\r\n");
    // A receives the higher term, which ends the statement, and then makes
    // the change like any follower.
    (void)group.Deliver(1U, 0U);
    while (group.Writes(0U).ServingTerm() != 0U) (void)group.Writes(0U).Step();
    ExpectPart(reply.get(), "OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed");
    group.CatchUp(1U, 0U);
    Session member(group.catalogs[0]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), "*2\r\n:1\r\n:4\r\n");
    ExpectSameTable(group, 1U, "t");
}

// A member whose tables stand still takes no more than its backlog. It still
// follows the leader, which goes on where that member stopped.
void AFullBacklogTakesAPartOfTheBatch() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    const auto term = group[0].Status().state.term;
    const auto applied = group.Writes(1U).Applied();
    auto entry = Sample();
    entry.request.reset();
    const auto payload = EncodeWriteEntry(entry);
    DirectoryLogPosition position;
    for (std::size_t i = 0U; i < kReplicationBacklogEntries + 100U; ++i)
        assert(group[0].StageWrite(term, payload, position).empty());
    for (unsigned int i = 0U; i < 64U; ++i) assert(group.Deliver(0U, 1U));
    const auto status = group[1].Status();
    assert(status.last.index == applied + kReplicationBacklogEntries && status.last.index < position.index);
    assert(group[0].Status().peers.at(0U).matched == status.last.index && !group[0].Status().peers.at(0U).needs_snapshot);
    assert(group[1].Status().leader == "a");
    // The entry names a table that no member has. The first one that is
    // applied fences this member, so stop before that.
}

void AHeartbeatPassesALargeAppend() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    assert(!group[0].Pulse(Id("b")));
    Session s(group.catalogs[0]);
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 5"); });
    group.AwaitPending(0U, 1U);
    const auto append = group[0].Request(Id("b")).value();
    assert(append.entries.size() == 1U && !group[0].Pulse(Id("b")));
    // Longer than any election timeout.
    const auto start = group.now;
    while (group.now < start + 12 * kReplicationHeartbeat) {
        group.now += kReplicationHeartbeat;
        const auto pulse = group[0].Pulse(Id("b")).value();
        assert(pulse.entries.empty() && !pulse.snapshot);
        const auto answer = group[1].Receive(Id("a"), group[0].instance, pulse);
        assert(answer.accepted);
        group[0].ObservePulse(Id("b"), pulse, answer);
        group[0].Tick();
        group[1].Tick();
    }
    // The majority heard the leader, and the append is still the current one.
    assert(group[0].Status().role == "leader" && group[1].Status().leader == "a");
    const auto receipt = group[1].Receive(Id("a"), group[0].instance, append);
    group[0].Observe(Id("b"), append, receipt);
    assert(receipt.accepted && !group[0].Pulse(Id("b")));
    group.Commit(0U, 1U);
    (void)Revision(reply.get());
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

// The entry gives every member one commit time for all tables of a
// transaction, also when the leader's clock of one table is ahead.
void ATransactionHasOneCommitTime() {
    constexpr std::uint64_t kNow = 1'800'000'000'000U;
    clock_ms.store(kNow);
    SetUnixMillisClockForTests(&TestClock);
    {
        Cluster group;
        group.Elect(0U, 1U);
        Session s(group.catalogs[0]);
        // In the order of a commit.
        std::array<std::string, 2> names{"t", "other"};
        if (group.catalogs[0]->Require("other")->store_id() < group.catalogs[0]->Require("t")->store_id())
            std::swap(names[0], names[1]);
        auto time = kNow;
        // The wall clock steps back after a write of this table.
        const auto run_ahead = [&](const std::string& table) {
            clock_ms.store(time += 1000U);
            (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN " + table + " n = " + std::to_string(time - kNow)));
            clock_ms.store(kNow);
        };
        const auto expect_time = [&](std::size_t member) {
            for (const auto& name : names) {
                const auto lease = group.catalogs[member]->Require(name)->Acquire();
                assert(lease->store().ChunkCommitTimeForTests(0, 0) == time);
            }
        };
        for (const auto& ahead : names) {
            run_ahead(ahead);
            Expect(s.Run("BEGIN"), "+OK\r\n");
            for (const auto& name : names)
                Expect(s.Run("SET BLOCK 0 0 IN " + name + " n = " + std::to_string(time - kNow + 1U)), "_\r\n");
            ExpectPart(group.Write(0U, 1U, s, "COMMIT"), "versions");
            expect_time(0U);
        }
        // An edit gets the shared time before it changes its chunk.
        for (const auto& ahead : names) {
            run_ahead(ahead);
            const auto first = group.catalogs[0]->Require(names[0])->Acquire();
            const auto second = group.catalogs[0]->Require(names[1])->Acquire();
            std::vector<std::uint64_t> seen;
            TxnGroupEdit edit{.coord = {0, 0, 0}, .apply = [&](ChunkState& state, std::uint64_t commit_time_ms) {
                seen.push_back(commit_time_ms);
                ++state.payload[0];
                return true;
            }};
            auto other = edit;
            std::vector<TxnGroupTable> tables;
            tables.push_back(TxnGroupTable{.store = &first->store(), .snapshot = nullptr, .name = names[0], .reads = {},
                .writer = true, .edit = &edit});
            tables.push_back(TxnGroupTable{.store = &second->store(), .snapshot = nullptr, .name = names[1], .reads = {},
                .writer = true, .edit = &other});
            const auto term = group.Writes(0U).ServingTerm();
            const auto decision = group.Pump(0U, 1U,
                [&] { return group.Writes(0U).Commit(std::move(tables), 60s, nullptr, term); });
            assert(decision && edit.applied && other.applied && (seen == std::vector<std::uint64_t>{time, time}));
            expect_time(0U);
        }
        group.CatchUp(0U, 1U);
        expect_time(1U);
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
    const auto request = group[0].Request(Id("b")).value();
    assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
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
    const auto unknown = s.Run("SET BLOCK 0 0 IN t n = 60 ID $1", {"late"});
    ExpectPart(unknown, "stage=replication_quorum reason=quorum_timeout");
    // The group settles it, so no recovery is asked for.
    ExpectPart(unknown, "read the data, or repeat a write that has an ID");
    assert(unknown.find("RECOVER") == std::string::npos && unknown.find("restart") == std::string::npos);
    // It keeps its chunk and its ID, and blocks nothing else.
    assert(group.Writes(0U).Pending() == 1U);
    ExpectPart(s.Run("SET BLOCK 1 0 IN t n = 61"), "INVALID_ARGUMENT reason=no_quorum");
    ExpectPart(s.Run("SET BLOCK 0 0 IN t n = 60 ID $1", {"late"}), "CONFLICT");
    // The write has its place before any change of the table.
    ExpectPart(s.Run("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "INVALID_ARGUMENT reason=no_quorum");
    ExpectPart(s.Run("DROP TABLE t"), "INVALID_ARGUMENT reason=no_quorum");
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
    // Nothing here proves that the last entry was committed. The next term
    // does.
    group.Elect(0U, 1U);
    Expect(member.Run("GET BLOCK 0 0 FROM other"), Row(73U));
    member.Close();
    group.ExpectClean(0U);
}

// An entry that is not committed never reached a WAL. Damage in a chunk that
// only it names is lost data, not a tail that the log brings back.
void ARestartFindsALostRevision() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    std::vector<std::uintmax_t> sizes;
    std::filesystem::path wal;
    for (unsigned int n = 80U; n < 83U; ++n) {
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = " + std::to_string(n)));
        group.CatchUp(0U, 1U);
        group.Writes(1U).MakeAppliedDurable();
        for (const auto& file : std::filesystem::recursive_directory_iterator(group.Path(1U) / "tables" / "t"))
            if (file.path().extension() == ".wal") wal = file.path();
        sizes.push_back(std::filesystem::file_size(wal));
    }
    auto reply = std::async(std::launch::async, [&] { return s.Run("SET BLOCK 0 0 IN t n = 83"); });
    group.AwaitPending(0U, 1U);
    assert(group.Deliver(0U, 1U) && group[1].Status().last != group[1].Status().committed);
    group.Kill(1U);
    {
        std::fstream file(wal, std::ios::binary | std::ios::in | std::ios::out);
        file.seekp(static_cast<std::streamoff>(sizes[0]));
        const std::string hole(static_cast<std::size_t>(sizes[1] - sizes[0]), '\0');
        file.write(hole.data(), static_cast<std::streamsize>(hole.size()));
        assert(file.good());
    }
    assert(Throws([&] { group.Open(1U); }));
    group.Commit(0U, 2U);
    (void)Revision(reply.get());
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
    auto request = group[0].Request(Id("b")).value();
    auto write = DecodeWriteEntry(request.entries.at(0).payload);
    write.tables[0].chunks[0].before_revision -= 1U;
    request.entries[0].payload = EncodeWriteEntry(write);
    request.commit = request.entries[0].position.index;
    assert(group[1].Receive(Id("a"), group[0].instance, request).accepted);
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
    assert(Voters(*group[0].Status().members) == 3U && Incoming(*group[0].Status().members) == 0U);
}

// A member that waits for a long statement before it installs a directory
// still hears its leader, so it starts no election.
void HeartbeatsPassAWaitingInstall() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    PeerSession leader(group, 2U, 0U);
    auto& gate = group.Group(2U).publication;
    std::shared_lock statement(gate);
    auto install = std::async(std::launch::async, [&] { const std::unique_lock exclusive(gate); });
    while (gate.SharedAdmissionOpen()) std::this_thread::yield();
    const auto beat = group[0].Request(Id("c")).value();
    assert(beat.entries.empty());
    for (const auto& line : {ReplicationRpcStatement(group[0].instance, beat).line, std::string("PING")}) {
        auto reply = std::async(std::launch::async, [&] { return leader.engine.Execute(leader.session, line + "\r\n"); });
        const bool answered = reply.wait_for(30s) == std::future_status::ready;
        // Lets a waiting statement end before the test reports it.
        if (!answered) statement.unlock();
        const auto text = reply.get();
        assert(answered && (text.starts_with('%') || text == "+PONG\r\n"));
    }
    statement.unlock();
    install.get();
}

// C misses entries that the leader's log no longer has. It takes a copy of the
// directory while the leader writes on, and then follows the log again.
void AMemberBehindTheLogTakesTheDirectory() {
    Cluster group;
    // Less than the entries before the copy, and at least half of those after it.
    group.options.retain_bytes = 512U;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session s(group.catalogs[0]);
    const auto write = [&](const std::string& line, const Parameters& parameters = {}) {
        (void)Revision(group.Write(0U, 1U, s, line, parameters));
    };
    write("SET BLOCK 0 0 IN t n = 30");
    write("SET BLOCK 0 0 IN words w = 'copied'");
    write("SET BLOCK 0 0 IN other n = 31 ID $1", {"copied"});
    const auto offer = [&] {
        group.Writes(0U).MakeAppliedDurable();
        for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
        assert(group[2].WantedDirectory()->leader == Id("a") && group[0].Status().peers.at(1U).needs_snapshot);
    };
    offer();
    // The copy keeps its cut although the tables go on. The log keeps what
    // follows the copy.
    TakeDirectory(group, 0U, [&] {
        write("SET BLOCK 0 0 IN t n = 32");
        write("SET BLOCK 8 0 IN t n = 33");
        group.Writes(0U).MakeAppliedDurable();
    });
    Session member(group.catalogs[2]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(30U));
    Expect(member.Run("GET BLOCK 8 0 FROM t"), "_\r\n");
    ExpectPart(member.Run("GET BLOCK 0 0 FROM words"), "copied");
    ExpectPart(member.Run("SHOW COMMIT $1", {"copied"}), "synced");
    assert(!group[2].WantedDirectory());
    group.CatchUp(0U, 2U);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(32U));
    Expect(member.Run("GET BLOCK 8 0 FROM t"), Row(33U));
    member.Close();
    group.Crash(2U);
    Session restarted(group.catalogs[2]);
    Expect(restarted.Run("GET BLOCK 8 0 FROM t"), Row(33U));
    restarted.Close();
    group.ExpectClean(2U);

    // With the leader gone, the restored member and B are a majority.
    s.Close();
    group.Kill(0U);
    group.Elect(1U, 2U);
    Session next(group.catalogs[1]);
    (void)Revision(group.Write(1U, 2U, next, "SET BLOCK 0 0 IN t n = 34"));
}

void AnOvertakenCopyChangesNothing() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 35"));
    group.CatchUp(0U, 1U);
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    bool superseded = false;
    try {
        TakeDirectory(group, 0U, [&] {
            // B asks C for its vote in a higher term meanwhile.
            group.now = std::max(group.now, group[1].Status().deadline);
            group[1].Tick();
            (void)group.Deliver(1U, 2U);
        });
    } catch (const std::runtime_error& error) {
        superseded = std::string_view(error.what()).find("superseded") != std::string_view::npos;
    }
    assert(superseded && group[2].Status().enabled && group[2].Status().committed.index == 1U);
    Session member(group.catalogs[2]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(1U));
}

// The switch needs the inventory of C. A damaged one ends the installation while the
// tables are still open, before the transfer or right after it.
void ADamagedInventoryLetsNoDirectoryIn() {
    for (const bool during : {false, true}) {
        Cluster group;
        group.options.retain_bytes = 1U;
        group.Open(0U);
        group.Elect(0U, 1U);
        Session s(group.catalogs[0]);
        (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 35"));
        group.CatchUp(0U, 1U);
        group.Writes(0U).MakeAppliedDurable();
        for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
        const auto path = group.Path(2U) / kReplicationInventoryName;
        const auto intact = LoadFile(path);
        const auto damage = [&] {
            auto damaged = intact;
            damaged.back() ^= 1U;
            AtomicWrite(path, damaged, true, true);
        };
        if (!during) damage();
        bool transferred = false;
        std::string refusal;
        try {
            TakeDirectory(group, 0U, [&] {
                transferred = true;
                damage();
            });
        } catch (const std::runtime_error& error) {
            refusal = error.what();
        }
        ExpectPart(refusal, "inventory digest differs from the directory log");
        assert(transferred == during && !group.Group(2U).RecoveryRequired());
        assert(!std::filesystem::exists(group.Path(2U) / kReplicationInstallName));
        assert(group[2].Status().enabled && group[2].WantedDirectory());
        Session member(group.catalogs[2]);
        Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(1U));
        AtomicWrite(path, intact, true, true);
    }
}

// C becomes the leader while it stages a directory it no longer needs. Its
// write is in flight then, so nothing of its leadership may start over.
void AnInstallLeavesANewLeaderAlone() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.options = {.quorum_timeout = 1ms, .retain_bytes = 64U * 1024U * 1024U};
    group.Open(2U);
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 35"));
    group.CatchUp(0U, 1U);
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    bool superseded = false;
    try {
        TakeDirectory(group, 0U, [&] {
            // B still has the whole log, brings C up to date and leaves.
            group.Elect(1U, 2U);
            group.CatchUp(1U, 2U);
            group.Elect(2U, 1U);
            Session late(group.catalogs[2]);
            ExpectPart(late.Run("SET BLOCK 0 0 IN t n = 36"), "reason=quorum_timeout");
        });
    } catch (const std::runtime_error& error) {
        superseded = std::string_view(error.what()).find("superseded") != std::string_view::npos;
    }
    assert(superseded && group[2].Status().role == "leader" && group.Writes(2U).Pending() == 1U);
    assert(group.Writes(2U).ServingTerm() == group[2].Status().state.term);
    // The chunk still belongs to that write.
    Session next(group.catalogs[2]);
    ExpectPart(next.Run("SET BLOCK 0 0 IN t n = 37"), "INVALID_ARGUMENT reason=no_quorum");
    group.Commit(2U, 1U);
    Expect(next.Run("GET BLOCK 0 0 FROM t"), Row(36U));
    group.CatchUp(2U, 1U);
    Session follower(group.catalogs[1]);
    Expect(follower.Run("GET BLOCK 0 0 FROM t"), Row(36U));
}

// C finishes a DROP after a crash and raises its version floor by that. The
// directory it takes in the same term must not find an older manifest.
void ARecoveredDropLetsADirectoryIn() {
    Cluster group;
    group.options.retain_bytes = 1U;
    group.Open(0U);
    group.Elect(0U, 1U);
    group.CatchUp(0U, 2U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN other n = 1"));
    Expect(group.Write(0U, 1U, s, "DROP TABLE other"), "+OK\r\n");
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 38"));
    // C has the entries and their commit index, and applies none of them.
    while (group[2].Status().last != group[0].Status().last) (void)group.Deliver(0U, 2U);
    group.Crash(2U);
    assert(!group.catalogs[2]->Find("other") && group[2].Status().state.term == group[0].Status().state.term);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 39"));
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 40"));
    group.Writes(0U).MakeAppliedDurable();
    for (unsigned int i = 0U; i < 3U && !group[2].WantedDirectory(); ++i) (void)group.Deliver(0U, 2U);
    TakeDirectory(group, 0U);
    assert(group[2].Status().enabled);
    Session member(group.catalogs[2]);
    Expect(member.Run("GET BLOCK 0 0 FROM t"), Row(40U));
}

// A learner that is away has confirmed nothing, however short the log is.
void ALearnerFollowsBeforeItVotes() {
    Cluster group(2U, 1U);
    group.now = std::max(group.now, group[0].Status().deadline);
    group[0].Tick();
    while (group[0].SyncLog()) {}
    while (group.Writes(0U).Step()) {}
    const auto term = group[0].Status().state.term;
    assert(group.Writes(0U).ServingTerm() == term);
    assert(group[0].Propose(term, true, "b").refusal == "learner_behind");
    group.CatchUp(0U, 1U);
    group[0].SetPeerInstance(Id("b"), {});
    assert(group[0].Propose(term, true, "b").refusal == "learner_behind");
    group.Greet(0U, 1U);
    assert(group[0].Propose(term, true, "b").refusal == "learner_behind");
    group.CatchUp(0U, 1U);
    (void)group.Deliver(0U, 1U);
    assert(group[0].Propose(term, true, "b").refusal.empty());
}

// Constant writes leave the log file free only between two batches. Whoever
// waits for it gets it there.
void TheAppliedPositionGetsTheLogFile() {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 41"));
    const auto applied = group.Writes(0U).Applied();
    const auto term = group[0].Status().state.term;
    assert(group[0].Status().applied_durable < applied);
    auto entry = Sample();
    entry.request.reset();
    const auto payload = EncodeWriteEntry(entry);
    DirectoryLogPosition position;
    assert(group[0].StageWrite(term, payload, position).empty());

    std::promise<void> syncing;
    std::promise<void> release;
    std::atomic<unsigned int> batches{0U};
    std::atomic<std::uint64_t> recorded{0U};
    SetFileSyncObserverForTests([&](const std::filesystem::path& path) {
        if (!path.filename().string().starts_with("segment-")) return;
        if (++batches == 1U) {
            syncing.set_value();
            release.get_future().wait();
        } else recorded = group[0].Status().applied_durable;
    });
    auto log = std::async(std::launch::async, [&] {
        assert(group[0].SyncLog());
        while (!group[0].SyncLog()) std::this_thread::yield();
    });
    syncing.get_future().wait();
    auto waiter = test::RunUntilWaiting(test::WaitPoint::kReplicationLog,
        [&] { group[0].RecordApplied(applied, group.options.retain_bytes, std::numeric_limits<std::uint64_t>::max()); });
    assert(group[0].StageWrite(term, payload, position).empty());
    release.set_value();
    log.get();
    waiter.get();
    SetFileSyncObserverForTests({});
    assert(batches == 2U && recorded == applied);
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
    config.replication = std::make_shared<const ReplicationOptions>();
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

// Creates, changes and drops a table after writes that nothing made durable.
int DefinitionChild(const std::filesystem::path& root, const char* point) {
    auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(catalog);
    Session s(catalog);
    (void)Revision(s.Run("SET BLOCK 0 0 IN t n = 7"));
    (void)Revision(s.Run("SET BLOCK 0 0 IN other n = 7"));
    txn_test::ScopedEnv failpoint(point, "1");
    Expect(s.Run("CREATE TABLE fresh (n u16) CHUNK 4 x 4"), "+OK\r\n");
    (void)Revision(s.Run("SET BLOCK 0 0 IN fresh n = 8"));
    Expect(s.Run("ALTER TABLE t ADD COLUMN m u16 DEFAULT 4"), "+OK\r\n");
    (void)Revision(s.Run("SET BLOCK 4 0 IN t n = 9"));
    Expect(s.Run("DROP TABLE other"), "+OK\r\n");
    return 3;
}

// Compacts a tombstone whose chunk was written before the applied position.
int CompactionChild(const std::filesystem::path& root, const char* point) {
    auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
    Serve(catalog);
    Session s(catalog);
    (void)Revision(s.Run("SET BLOCK 40 0 IN t n = 1"));
    Expect(s.Run("FLUSH WAL"), "+OK\r\n");
    (void)Revision(s.Run("DELETE BLOCK 40 0 FROM t"));
    txn_test::ScopedEnv failpoint(point, "1");
    (void)s.Run("COMPACT TOMBSTONES t BEFORE 18446744073709551615");
    return 3;
}

std::string Quoted(const std::string& text) { return '"' + text + '"'; }

// Installs a copy of the leader's directory over the closed one at `root`.
int InstallChild(const std::filesystem::path& root, const std::filesystem::path& copy, const char* point) {
    const ProcessLock writer(root);
    const ProcessLock serving(root, ProcessLock::Mode::kServingManaged);
    auto manifest = ReadDataDirManifest(root).value();
    auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
    log.Confirm();
    DirectoryLogPosition cut;
    std::ifstream(copy / "position") >> cut.term >> cut.index;
    auto snapshot = DecodeReplicationSnapshot(LoadFile(copy / "snapshot"), manifest.replication_membership.value(), cut);
    PersistReplicationTermVote(root, manifest, {.term = cut.term, .voted_for = {}});
    txn_test::ScopedEnv failpoint(point, "1");
    StageElectionDirectory(root, manifest, snapshot, [&](const ReplicationTree& tree, const TableNamespace&) {
        const auto staged = StageLocalTree(root, copy / "tables");
        assert(staged == tree);
    });
    InstallElectionDirectory(root, manifest, log, snapshot);
    return 3;
}

// C stops at each step of replacing its directory with a copy of the leader's.
void InstallCrashBoundaries(const std::string& executable) {
    Cluster group;
    group.Elect(0U, 1U);
    Session s(group.catalogs[0]);
    // It leaves its marker in the directory of C.
    Expect(group.Write(0U, 1U, s, "ALTER TABLE words SET checkpoint_updates = 77"), "+OK\r\n");
    group.CatchUp(0U, 2U);
    const auto held = group[2].Status().committed.index;
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 0 0 IN t n = 40"));
    (void)Revision(group.Write(0U, 1U, s, "SET BLOCK 4 0 IN other n = 41 ID $1", {"installed"}));
    // No statement changes the ledger of a group yet, so the file stands in
    // for one that C missed.
    const std::vector<MigrationRecord> ledger{{"first", 7U, "admin", "ALTER TABLE t ADD COLUMN m u8"}};
    AtomicWrite(group.Path(0U) / kMigrationsFileName,
        EncodeMigrationRecords(ReadDataDirManifest(group.Path(0U)).value().data_dir_id, ledger), true, true);
    (void)group.Writes(0U).RequestCopy(group[0].Status().state.term, 1U);
    group.Writes(0U).MakeCopy();
    const auto copied = group.Writes(0U).CurrentCopy();
    assert(copied && copied->position == group[0].Status().committed);
    const auto copy = group.temp.path() / "copy";
    CopyDirectory(copied->directory, copy);
    std::ofstream(copy / "position") << copied->position.term << ' ' << copied->position.index;
    std::ofstream(copy / "snapshot", std::ios::binary).write(
        reinterpret_cast<const char*>(copied->snapshot.data()), static_cast<std::streamsize>(copied->snapshot.size()));
    const auto cut = copied->position;
    s.Close();
    group.catalogs[2].reset();
    assert(std::filesystem::exists(group.Path(2U) / kReplicationApplyName));
    for (const std::string point : {
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_TREE_STAGED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_RENAME_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_REQUESTS_AFTER_PUBLISH_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_LOG_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE"}) {
        const auto root = group.temp.path() / "crashed";
        std::filesystem::remove_all(root);
        CopyDirectory(group.Path(2U), root);
        const auto code = Child(Quoted(executable) + " --install-child " + Quoted(root.string()) + ' ' +
            Quoted(copy.string()) + ' ' + point);
        if (code != 86) Expect(point + " exited " + std::to_string(code), "86");
        const bool before = point.ends_with("STAGED_ONCE") || point.ends_with("BEFORE_GUARD_ONCE");
        assert(std::filesystem::exists(root / kReplicationInstallName) == (!before && !point.ends_with("RETIRED_ONCE")));
        std::ostringstream report;
        if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory at " + point);
        if (point.ends_with("REQUESTS_AFTER_PUBLISH_ONCE")) {
            // Half of the pair is pending. A damaged half is still an error.
            ExpectPart(report.str(), "transaction_requests_pending");
            const auto damaged = group.temp.path() / "damaged";
            std::filesystem::remove_all(damaged);
            std::filesystem::copy(root, damaged, std::filesystem::copy_options::recursive);
            std::filesystem::resize_file(damaged / kTxnRequestsFile,
                std::filesystem::file_size(damaged / kTxnRequestsFile) - 1U);
            std::ostringstream findings;
            assert(VerifyDataDirectory(damaged, findings).errors != 0U);
            ExpectPart(findings.str(), "transaction_group_invalid");
        }
        if (point.ends_with("PARK_ONCE")) {
            // Between the two moves the old tables are parked. No start goes on
            // with damaged evidence, and none touches them.
            const auto stage = root / ".chunkdb.lock" / "replication.stage";
            const auto parked = ReadTableNamespace(stage / "prior");
            for (const auto& [path, detail] : {
                    std::pair{root / kReplicationInstallName, std::string_view("install guard checksum")},
                    std::pair{stage / kReplicationAppliedName, std::string_view("guarded successor")}}) {
                const auto intact = LoadFile(path);
                auto damaged = intact;
                damaged.back() ^= 1U;
                AtomicWrite(path, damaged, true, true);
                std::ostringstream findings;
                assert(VerifyDataDirectory(root, findings).errors != 0U);
                ExpectPart(findings.str(), "replication_install_invalid");
                ExpectPart(findings.str(), detail);
                std::string refusal;
                try {
                    const TableCatalog refused(SingleConfig(root));
                } catch (const std::exception& error) {
                    refusal = error.what();
                }
                ExpectPart(refusal, detail);
                assert(!std::filesystem::exists(root / "tables") && ReadTableNamespace(stage / "prior") == parked);
                AtomicWrite(path, intact, true, true);
            }
        }
        const auto member = std::make_shared<TableCatalog>(SingleConfig(root));
        const auto status = member->replication_group()->election->Status();
        assert(before ? status.committed.index == held : status.committed == cut);
        assert(status.last == status.committed && Voters(*status.members) == 7U);
        Session session(member);
        Expect(session.Run("GET BLOCK 0 0 FROM t"), before ? Row(1U) : Row(40U));
        Expect(session.Run("GET BLOCK 4 0 FROM other"), before ? "_\r\n" : Row(41U));
        assert(session.Run("SHOW COMMIT $1", {"installed"}).starts_with('%') == !before);
        // A migration that C forgot could be applied there a second time.
        assert(ReadMigrationRecords(root) == (before ? std::vector<MigrationRecord>{} : ledger));
    }
}

void CrashBoundaries(const std::string& executable) {
    Cluster group(1U);
    group.catalogs[0].reset();
    const auto& quoted = Quoted;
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
        CopyDirectory(group.Path(0U), root);
        const auto code = Child(quoted(executable) + " --write-child " + quoted(root.string()) + ' ' + point);
        if (code != 86) Expect(std::string(point) + " exited " + std::to_string(code), "86");
        {
            std::ostringstream report;
            if (VerifyDataDirectory(root, report).errors != 0U)
                Expect(report.str(), "a clean directory at " + std::string(point));
        }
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

// Each change is in the log before its first step on disk, so a restart
// finishes it and keeps the writes around it.
void DefinitionCrashBoundaries(const std::string& executable) {
    Cluster group(1U);
    group.catalogs[0].reset();
    enum class Step { kCreate, kAlter, kDrop };
    for (const auto& [point, step] : std::vector<std::pair<const char*, Step>>{
             {"CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_BEFORE_PUBLISH_ONCE", Step::kCreate},
             {"CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE", Step::kCreate},
             {"CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_BEFORE_RENAME_ONCE", Step::kAlter},
             {"CHUNKDB_FAILPOINT_CRASH_TABLE_ALTER_AFTER_RENAME_ONCE", Step::kAlter},
             {"CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_JOURNAL_ONCE", Step::kDrop},
             {"CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_RENAME_ONCE", Step::kDrop}}) {
        const auto root = group.temp.path() / "crashed";
        std::filesystem::remove_all(root);
        CopyDirectory(group.Path(0U), root);
        const auto code = Child(Quoted(executable) + " --definition-child " + Quoted(root.string()) + ' ' + point);
        if (code != 86) Expect(std::string(point) + " exited " + std::to_string(code), "86");
        {
            std::ostringstream report;
            if (VerifyDataDirectory(root, report).errors != 0U)
                Expect(report.str(), "a clean directory at " + std::string(point));
        }
        auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
        Serve(catalog);
        Session s(catalog);
        Expect(s.Run("GET BLOCK 0 0 FROM fresh"), step == Step::kCreate ? "_\r\n" : Row(8U));
        Expect(s.Run("GET BLOCK 0 0 FROM t"), step == Step::kCreate ? Row(7U) : "*2\r\n:7\r\n:4\r\n");
        if (step == Step::kDrop) {
            Expect(s.Run("GET BLOCK 4 0 FROM t"), "*2\r\n:9\r\n:4\r\n");
            ExpectPart(s.Run("GET BLOCK 0 0 FROM other"), "NO_TABLE");
            Expect(s.Run("CREATE TABLE other (n u16) CHUNK 4 x 4"), "+OK\r\n");
        } else {
            Expect(s.Run("GET BLOCK 0 0 FROM other"), Row(7U));
        }
        (void)Revision(s.Run("SET BLOCK 0 0 IN other n = 8"));
        (void)Revision(s.Run("SET BLOCK 0 0 IN fresh n = 9"));
        s.Close();
        catalog.reset();
        std::ostringstream report;
        if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
        Session again(std::make_shared<TableCatalog>(SingleConfig(root)));
        Expect(again.Run("GET BLOCK 0 0 FROM other"), Row(8U));
        Expect(again.Run("GET BLOCK 0 0 FROM fresh"), Row(9U));
    }
}

// The compaction is the last entry of the log, and nothing recorded that it
// was committed.
void CompactionCrashBoundaries(const std::string& executable) {
    Cluster group(1U);
    group.catalogs[0].reset();
    for (const std::string point : {
            "CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_DECISION_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_INDEX_COMPACTION_AFTER_FINAL_INVENTORY_ONCE"}) {
        const auto root = group.temp.path() / "crashed";
        std::filesystem::remove_all(root);
        CopyDirectory(group.Path(0U), root);
        const auto code = Child(Quoted(executable) + " --compaction-child " + Quoted(root.string()) + ' ' + point);
        if (code != 86) Expect(point + " exited " + std::to_string(code), "86");
        auto catalog = std::make_shared<TableCatalog>(SingleConfig(root));
        Serve(catalog);
        Session s(catalog);
        Expect(s.Run("GET BLOCK 40 0 FROM t"), "_\r\n");
        assert(catalog->Require("t")->Acquire()->store().RetainedDeletionFloor() != 0U);
        (void)Revision(s.Run("SET BLOCK 40 0 IN t n = 2"));
        s.Close();
        catalog.reset();
        std::ostringstream report;
        if (VerifyDataDirectory(root, report).errors != 0U) Expect(report.str(), "a clean directory");
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--compaction-child") return CompactionChild(argv[2], argv[3]);
    if (argc == 4 && std::string_view(argv[1]) == "--definition-child") return DefinitionChild(argv[2], argv[3]);
    if (argc == 4 && std::string_view(argv[1]) == "--write-child") return CrashChild(argv[2], argv[3]);
    if (argc == 5 && std::string_view(argv[1]) == "--install-child") return InstallChild(argv[2], argv[3], argv[4]);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        InstallCrashBoundaries(argv[0]);
        CrashBoundaries(argv[0]);
        DefinitionCrashBoundaries(argv[0]);
        CompactionCrashBoundaries(argv[0]);
        return 0;
    }
    EntryCodec();
    MaintenanceCodec();
    SegmentedLog();
    CommitNeedsAQuorum();
    WritersShareOneRound();
    EveryKindOfWrite();
    WriteTagsReachEveryMember();
    AreaAndBatchWritesAreOneEntry();
    CopiesAndMovesAreOneEntry();
    DeletedChunksAreCollectedThroughTheLog();
    ACompactionProvesItsOwnCommit();
    EveryMemberReportsTheSamePosition();
    ATableChangeLetsOtherTablesGoOn();
    ACollectionSharesItsSyncs();
    ACopyBehindAWatchStopsNoWrite();
    ACopyOfAFollowerGivesWayToATableChange();
    ACopyOfAFollowerHasTheTablesOfItsCut();
    CopiesOfAFollowerAreWholeUnderChanges();
    AFailedMemberMakesNoCopy();
    ACopyRunsBesideABackup();
    ACancelledCopyLeavesTheGatesFree();
    AMemberThatFollowsMakesNoCopyForOthers();
    ADefinitionDoesNotWaitForever();
    TableDefinitionsReachEveryMember();
    CatalogWatchesFollowTheLog();
    ADefinitionSurvivesItsLeader();
    AFullBacklogTakesAPartOfTheBatch();
    AHeartbeatPassesALargeAppend();
    TheNextLeaderCutsAnUnsharedEntry();
    APeerQuorumCommitsBeforeTheLeadersOwnSync();
    ExpiryRunsOnTheLeader();
    ATransactionHasOneCommitTime();
    TheNextLeaderKeepsASharedEntry();
    ATimedOutWriteIsDecidedLater();
    ARepeatedCommitRunsNoEdit();
    AResultCanPassItsCounter();
    RestartsKeepCommittedWrites();
    ALostWalTailComesBackFromTheLog();
    ARestartFindsALostRevision();
    ARestartSyncsWhatTheTablesAlreadyHave();
    AFollowerCannotApplyADivergedChunk();
    AnExclusiveStatementLetsTheApplierIn();
    FailedLogSyncFencesTheLeader();
    MembershipChangesUnderWrites();
    ALearnerFollowsBeforeItVotes();
    HeartbeatsPassAWaitingInstall();
    AMemberBehindTheLogTakesTheDirectory();
    AnOvertakenCopyChangesNothing();
    ADamagedInventoryLetsNoDirectoryIn();
    AnInstallLeavesANewLeaderAlone();
    ARecoveredDropLetsADirectoryIn();
    TheAppliedPositionGetsTheLogFile();
    TheLogDropsWhatEveryTableHas();
}
