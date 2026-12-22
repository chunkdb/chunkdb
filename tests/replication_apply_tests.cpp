// Follower tables and APPLY (docs/design/REPLICATION_APPLY.md): a primary
// engine and a follower engine in separate data directories. The mirror
// forwards real catalog and table pushes; focused cases build their own.
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <latch>
#include <thread>
#include <tuple>
#include <memory>
#include <new>
#include <sstream>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "backup.hpp"
#include "backup_metadata_test_access.hpp"
#include "chunk_coordinate_index.hpp"
#include "catalog_apply.hpp"
#include "catalog_feed.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "feature_flags.hpp"
#include "feed_archive.hpp"
#include "feed_test_utils.hpp"
#include "replication_push.hpp"
#include "store_manifest.hpp"
#include "table_expiry.hpp"
#include "table_indexes.hpp"
#include "table_swap_guard.hpp"
#include "test_utils.hpp"
#include "verify.hpp"
#include "wal_replay.hpp"

#ifndef _WIN32
#include <sys/wait.h>
#endif

namespace chunkdb {
struct CatalogApplyTestAccess {
    static bool TryAdmitTopology(TableCatalog& catalog) {
        std::shared_lock guard(catalog.topology_gate_, std::try_to_lock);
        return guard.owns_lock();
    }
    static bool TryAdmitReplay(TableCatalog& catalog) {
        std::unique_lock guard(catalog.topology_gate_, std::try_to_lock);
        return guard.owns_lock();
    }
};
}  // namespace chunkdb

namespace {
using namespace chunkdb;
using Parameters = std::vector<std::optional<std::string>>;

constexpr const char* kColumns = "(n u8, s text(8) NULL) CHUNK 2 x 2";
constexpr std::string_view kPrimaryUser = "primary_writer";

class ScopedEnv {
  public:
    ScopedEnv(const char* key, const char* value) : key_(key) {
#ifdef _WIN32
        _putenv_s(key_, value);
#else
        setenv(key_, value, 1);
#endif
    }
    ~ScopedEnv() {
#ifdef _WIN32
        _putenv_s(key_, "");
#else
        unsetenv(key_);
#endif
    }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;
  private:
    const char* key_;
};

std::unique_ptr<SessionState> Greeted(CommandEngine& engine) {
    auto session = std::make_unique<SessionState>();
    assert(engine.Execute(*session, "HELLO 3\r\n").front() == '%');
    return session;
}

struct Server {
    test::ScopedTempDir dir;
    std::filesystem::path backups;
    std::size_t written_chunk_limit = kMaxTxnWrittenChunks;
    std::uint64_t min_free_disk_bytes = 0U;
    std::optional<std::size_t> enforced_checkpoint_updates{};
    std::shared_ptr<TableCatalog> catalog;
    std::unique_ptr<CommandEngine> engine;
    std::unique_ptr<SessionState> session;

    explicit Server(const std::string& prefix, std::filesystem::path backup_dir = {},
                    std::size_t chunk_limit = kMaxTxnWrittenChunks, std::optional<std::size_t> checkpoint_updates = {})
        : dir(prefix), backups(std::move(backup_dir)), written_chunk_limit(chunk_limit),
          enforced_checkpoint_updates(checkpoint_updates) { Open(); }

    void Open() {
        CatalogConfig config;
        config.data_dir = dir.path();
        config.query_limits.txn_max_written_chunks = written_chunk_limit;
        config.min_free_disk_bytes = min_free_disk_bytes;
        // Expiry tests drive the sweep explicitly.
        config.expiry_interval = std::chrono::milliseconds::zero();
        if (enforced_checkpoint_updates) {
            config.default_option_fields |= kOptionFieldCheckpointUpdates;
            config.default_options.checkpoint_update_interval = *enforced_checkpoint_updates;
        }
        catalog = std::make_shared<TableCatalog>(config);
        // Snapshot-conflict cases hold a transaction across disk publication.
        engine = std::make_unique<CommandEngine>(
            EngineConfig{.require_auth = false, .backup_dir = backups, .txn_max_duration = std::chrono::hours(1)}, catalog);
        session = Greeted(*engine);
    }

    void Close() {
        session.reset();
        engine.reset();
        catalog.reset();
    }

    void Restart() {
        Close();
        Open();
    }

    std::string Run(const std::string& line, const Parameters& parameters = {}) {
        return engine->Execute(*session, line + "\r\n", parameters);
    }
    std::string Apply(const std::string& push) { return Run("APPLY $1", Parameters{push}); }
    std::string ApplyCatalog(const std::string& push) { return Run("APPLY CATALOG $1", Parameters{push}); }
};

bool StartsWith(std::string_view text, std::string_view prefix) { return text.substr(0, prefix.size()) == prefix; }

void ExpectError(const std::string& reply, std::string_view prefix) {
    if (!StartsWith(reply, "-ERR " + std::string(prefix))) {
        std::fprintf(stderr, "expected -ERR %.*s, got %s\n", static_cast<int>(prefix.size()), prefix.data(), reply.c_str());
        assert(false);
    }
}

std::string DescribeField(const std::string& describe, std::string_view key) {
    const std::string marker = "$" + std::to_string(key.size()) + "\r\n" + std::string(key) + "\r\n";
    const auto at = describe.find(marker);
    assert(at != std::string::npos);
    const auto value = at + marker.size();
    const auto end = describe.find("\r\n", value);
    if (describe[value] == '$') {
        const auto start = end + 2U;
        return describe.substr(start, std::stoull(describe.substr(value + 1U, end - value - 1U)));
    }
    return describe.substr(value, end - value);
}

// The form of a GET CHUNK reply, and the fields of its header.
std::string Form(const std::string& reply) {
    assert(reply.front() == '$');
    const auto end = reply.find("\r\n");
    return reply.substr(end + 2U, std::stoull(reply.substr(1U, end - 1U)));
}
std::uint64_t Le64(const std::string& bytes, std::size_t at) {
    std::uint64_t value = 0U;
    for (std::size_t i = 0; i < 8U; ++i) value |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(bytes[at + i])) << (8U * i);
    return value;
}
std::uint64_t FormVersion(const std::string& form) { return Le64(form, 8U); }
std::uint64_t FormSchema(const std::string& form) { return Le64(form, 16U); }
std::uint64_t FormTime(const std::string& form) { return Le64(form, 24U); }

std::string Bulk(std::string_view text) {
    std::string out;
    Protocol::AppendBulk(out, text);
    return out;
}
std::string Int(std::int64_t value) { return ":" + std::to_string(value) + "\r\n"; }
std::string UInt(std::uint64_t value) {
    std::string out;
    Protocol::AppendInteger(out, value);
    return out;
}
std::string Null() { return "_\r\n"; }

void SaveBytes(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    output.close();
    assert(output);
}

std::string U64Parameter(std::uint64_t value) {
    std::string bytes(8U, '\0');
    for (std::size_t i = 0; i < 8U; ++i) bytes[i] = static_cast<char>((value >> (8U * i)) & 0xFFU);
    return bytes;
}

struct Chunk {
    std::int64_t cx = 0;
    std::int64_t cy = 0;
    std::uint64_t version = 0;
    std::string data;  // kind and data
};
Chunk FormChunk(std::int64_t cx, std::int64_t cy, std::uint64_t version, const std::optional<std::string>& form) {
    return {cx, cy, version, Bulk("form") + (form ? Bulk(*form) : Null())};
}
struct Row {
    std::int64_t x = 0;
    std::int64_t y = 0;
    std::optional<std::vector<std::optional<std::string>>> after;
};
Chunk RowsChunk(std::int64_t cx, std::int64_t cy, std::uint64_t version, const std::vector<Row>& rows) {
    std::string data = Bulk("rows") + "*2\r\n*" + std::to_string(rows.size()) + "\r\n";
    for (const auto& row : rows) {
        data += "*3\r\n" + Int(row.x) + Int(row.y);
        if (!row.after) { data += Null(); continue; }
        data += "*" + std::to_string(row.after->size()) + "\r\n";
        for (const auto& value : *row.after) data += value ? Bulk(*value) : Null();
    }
    return {cx, cy, version, data + Null()};
}

std::string CommitPush(const std::string& epoch, std::uint64_t revision, std::uint64_t time,
    std::optional<std::string> user, std::uint64_t schema, const std::vector<Chunk>& chunks,
    const std::optional<std::string>& txn_tables = std::nullopt, std::optional<std::uint64_t> txn = {},
    const std::optional<std::string>& tag = std::nullopt) {
    std::string push = (txn_tables ? ">10\r\n" : ">9\r\n") + Bulk("replication") + Bulk(epoch) + UInt(revision) +
        UInt(time) + (user ? Bulk(*user) : Null()) + UInt(schema) +
        "*" + std::to_string(chunks.size()) + "\r\n";
    for (const auto& chunk : chunks)
        push += "*5\r\n" + Int(chunk.cx) + Int(chunk.cy) + UInt(chunk.version) + chunk.data;
    return push + (tag ? Bulk(*tag) : Null()) + (txn ? UInt(*txn) : Null()) + txn_tables.value_or(std::string{});
}

std::string ProgressPush(const std::string& epoch, std::uint64_t revision) {
    return ">3\r\n" + Bulk("progress") + Bulk(epoch) + UInt(revision);
}

std::string CatalogPosition(const std::string& epoch, std::uint64_t revision) {
    return "%2\r\n" + Bulk("epoch") + Bulk(epoch) + Bulk("revision") + UInt(revision);
}

std::string CatalogEvent(std::string_view kind, std::string_view action, std::string_view name,
    std::string_view table, std::string_view data) {
    return "%5\r\n" + Bulk("kind") + Bulk(kind) + Bulk("action") + Bulk(action) + Bulk("name") + Bulk(name) +
        Bulk("table") + (table.empty() ? Null() : Bulk(table)) + Bulk("data") + std::string(data);
}

std::string CatalogFrame(const std::string& epoch, std::uint64_t revision, const std::vector<std::string>& events,
    std::string_view marker = "$5\r\ndelta\r\n") {
    std::string frame = (marker.empty() ? ">7\r\n" : ">8\r\n") + Bulk("catalog") + Bulk(epoch) + UInt(revision) + UInt(1U) +
        Null() + "*" + std::to_string(events.size()) + "\r\n";
    for (const auto& event : events) frame += event;
    return frame + Null() + std::string(marker);
}

// The same DESCRIBE map the catalog producer sends, without its data revision.
std::string CatalogTable(Server& primary, const std::string& name, std::string_view action = "create") {
    std::string data = primary.Run("DESCRIBE " + name);
    const auto key = Bulk("revision");
    const auto at = data.find(key);
    assert(at != std::string::npos);
    const auto end = data.find("\r\n", at + key.size());
    data.erase(at, end + 2U - at);
    const auto header = data.find("\r\n");
    const auto fields = std::stoull(data.substr(1U, header - 1U));
    data.replace(1U, header - 1U, std::to_string(fields - 1U));
    return CatalogEvent("table", action, name, {}, data);
}

std::string NextCatalogFrame(SessionState& watcher) {
    const auto frame = watcher.catalog_watch->Next();
    assert(frame && frame->bytes && !frame->close);
    return *frame->bytes;
}

std::string ForwardCatalogFrame(Server& follower, SessionState& watcher) {
    const auto bytes = NextCatalogFrame(watcher);
    const auto frame = DecodeReplicationValue(bytes);
    assert(frame.items[0].text == "catalog");
    const auto expected = CatalogPosition(std::string(frame.items[1].text), frame.items[2].unsigned_value);
    assert(follower.ApplyCatalog(bytes) == expected);
    return expected;
}

struct MirrorWatches {
    std::unique_ptr<SessionState> replication;
    std::unique_ptr<FeedSubscription> changes;
};

MirrorWatches WatchMirror(Server& server, const std::string& table,
    std::optional<FeedPosition> after = std::nullopt) {
    auto watcher = Greeted(*server.engine);
    std::string command = "WATCH " + table + " REPLICATION";
    if (after) command += " AFTER " + StoreIdHex(after->epoch) + " " + std::to_string(after->revision);
    const auto reply = server.engine->Execute(*watcher, command + "\r\n");
    assert(watcher->watch);
    const auto position = watcher->watch->position();
    assert(reply == CatalogPosition(StoreIdHex(position.epoch), position.revision));
    if (after) assert(position == *after);
    return {std::move(watcher), server.catalog->Require(table)->SubscribeFeed()};
}

void ForwardMirrorCommit(Server& follower, MirrorWatches& source_watch, MirrorWatches& follower_watch,
    bool expect_rows, std::size_t expected_chunks = 1U, std::optional<std::string> expected_user = {}) {
    const auto source = feed_test::Next(*source_watch.replication->watch);
    assert(source->kind == FeedEntry::Kind::kReplication && source->protocol_frame);
    const auto input = ReadReplicationPush(DecodeReplicationValue(*source->protocol_frame), 2U, {});
    assert(input.user == expected_user && input.chunks.size() == expected_chunks);
    const auto command = expected_chunks > 1U ? "APPLY GROUP $1" : "APPLY $1";
    assert(follower.Run(command, {*source->protocol_frame}) == "+applied\r\n");
    assert(follower.Run(command, {*source->protocol_frame}) == "+skipped\r\n");
    const auto mirror = feed_test::Next(*follower_watch.replication->watch);
    assert(mirror->kind == FeedEntry::Kind::kReplication && mirror->protocol_frame);
    const auto output = ReadReplicationPush(DecodeReplicationValue(*mirror->protocol_frame), 2U, {});
    assert(mirror->position == source->position && output.chunks.size() == expected_chunks);
    assert(output.epoch == input.epoch && output.revision == input.revision &&
        output.commit_time_ms == input.commit_time_ms && output.schema_version == input.schema_version &&
        output.user == input.user);
    for (std::size_t i = 0U; i < expected_chunks; ++i) {
        assert(input.chunks[i].rows == expect_rows && !output.chunks[i].rows);
        assert(input.chunks[i].coord == output.chunks[i].coord && input.chunks[i].version == output.chunks[i].version);
    }
    // APPLY writes through the transaction path and publishes whole forms.
    if (!expect_rows) assert(*mirror->protocol_frame == *source->protocol_frame);
    // Ordinary watches expose the same before and after rows even when
    // replication encodes the source as rows and the follower as forms.
    const auto change = feed_test::Next(*source_watch.changes);
    const auto replay = feed_test::Next(*follower_watch.changes);
    assert(change->kind == FeedEntry::Kind::kChange && replay->kind == change->kind);
    assert(change->position == source->position && replay->position == change->position);
    assert(change->protocol_frame && replay->protocol_frame && *replay->protocol_frame == *change->protocol_frame);
}

// Forwards the next push of a table, which must be of `kind`, and expects the
// follower to send the same one.
void ForwardMirrorEvent(Server& follower, MirrorWatches& source_watch, MirrorWatches& follower_watch, FeedEntry::Kind kind) {
    const auto source = feed_test::Next(*source_watch.replication->watch);
    assert(source->kind == kind && source->protocol_frame);
    const auto applied = follower.Apply(*source->protocol_frame);
    test::RequireReply(applied == "+applied\r\n", applied, "applied");
    assert(follower.Apply(*source->protocol_frame) == "+skipped\r\n");
    const auto mirror = feed_test::Next(*follower_watch.replication->watch);
    assert(mirror->kind == kind && mirror->position == source->position && *mirror->protocol_frame == *source->protocol_frame);
    if (kind != FeedEntry::Kind::kSchema) return;
    const auto change = feed_test::Next(*source_watch.changes);
    const auto replay = feed_test::Next(*follower_watch.changes);
    assert(change->kind == kind && replay->kind == kind && *replay->protocol_frame == *change->protocol_frame);
}

struct MirrorTable {
    MirrorWatches* source;
    MirrorWatches* mirror;
};

// Forwards the next push of each table as one source transaction.
void ForwardMirrorTransaction(Server& follower, const std::vector<MirrorTable>& tables, const std::vector<std::string>& names) {
    Parameters frames;
    std::shared_ptr<const CommitTxn> txn;
    std::string command = "APPLY GROUP";
    for (const auto& table : tables) {
        const auto source = feed_test::Next(*table.source->replication->watch);
        assert(source->kind == FeedEntry::Kind::kReplication && source->protocol_frame);
        const auto push = ReadReplicationPush(DecodeReplicationValue(*source->protocol_frame), 2U, {});
        assert(push.txn && (!txn || *txn == *push.txn));
        txn = push.txn;
        frames.emplace_back(*source->protocol_frame);
        command += " $" + std::to_string(frames.size());
    }
    assert(txn->tables.size() == names.size());
    for (std::size_t i = 0U; i < names.size(); ++i) assert(txn->tables[i].name == names[i]);
    // Neither part goes in alone.
    ExpectError(follower.Apply(*frames.front()), "INVALID_ARGUMENT reason=group_required ");
    ExpectError(follower.Run("APPLY GROUP $1", {frames.back()}), "INVALID_ARGUMENT reason=group_incomplete ");
    const auto applied = follower.Run(command, frames);
    test::RequireReply(applied == "+applied\r\n", applied, "applied");
    assert(follower.Run(command, frames) == "+skipped\r\n");
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        const auto mirror = feed_test::Next(*tables[i].mirror->replication->watch);
        assert(*mirror->protocol_frame == *frames[i]);
        const auto change = feed_test::Next(*tables[i].source->changes);
        const auto replay = feed_test::Next(*tables[i].mirror->changes);
        assert(change->txn && *change->txn == *txn && *replay->protocol_frame == *change->protocol_frame);
    }
}

// Two tables under cross-table transactions, ALTER on a populated table,
// expiry, collection, compaction, rename, DROP and follower restarts.
void TestCrossTableMirror() {
    Server primary("chunkdb-group-mirror-primary");
    Server follower("chunkdb-group-mirror-follower", {}, 1U);
    assert(primary.Run(std::string("CREATE TABLE cells ") + kColumns) == "+OK\r\n");
    assert(primary.Run("CREATE TABLE jobs (v u8, until u64 NULL) CHUNK 2 x 2 WITH expire_column = until") == "+OK\r\n");
    auto catalog_watch = Greeted(*primary.engine);
    assert(primary.engine->Execute(*catalog_watch, "WATCH CATALOG\r\n").starts_with("%2\r\n"));
    ForwardCatalogFrame(follower, *catalog_watch);
    auto source_cells = WatchMirror(primary, "cells");
    auto mirror_cells = WatchMirror(follower, "cells");
    auto source_jobs = WatchMirror(primary, "jobs");
    auto mirror_jobs = WatchMirror(follower, "jobs");
    const std::vector<MirrorTable> both{{&source_cells, &mirror_cells}, {&source_jobs, &mirror_jobs}};
    const auto run = [&](const std::string& statement, std::string_view expected) {
        const auto reply = primary.Run(statement);
        test::RequireReply(reply.starts_with(expected), reply, std::string(expected));
    };
    const auto transaction = [&](const std::vector<std::string>& statements) {
        run("BEGIN", "+OK");
        for (const auto& statement : statements) run(statement, "_");
        run("COMMIT", "%2\r\n$3\r\ntxn\r\n");
    };
    const auto expect_same = [&](const std::string& table) {
        for (const auto& statement : {"SCAN CHUNKS FROM " + table + " SINCE 0 WITH DATA", "SCAN CHUNKS FROM " + table + " WITH DATA"})
            assert(primary.Run(statement) == follower.Run(statement));
        const auto describe = "DESCRIBE " + table;
        assert(DescribeField(primary.Run(describe), "revision") == DescribeField(follower.Run(describe), "revision"));
        const auto source = primary.catalog->Require(table)->Info();
        const auto mirror = follower.catalog->Require(table)->Info();
        assert(mirror.follower && source.store_id == mirror.store_id && source.schema == mirror.schema &&
            source.chunk_schema == mirror.chunk_schema);
        const auto stats = "SHOW TABLE STATS " + table;
        for (const auto* field : {"present_blocks", "tombstones"})
            assert(DescribeField(primary.Run(stats), field) == DescribeField(follower.Run(stats), field));
    };
    const auto restart = [&](const std::string& jobs) {
        const auto cells_cut = mirror_cells.replication->watch->position();
        const auto jobs_cut = mirror_jobs.replication->watch->position();
        mirror_cells = {};
        mirror_jobs = {};
        follower.Restart();
        mirror_cells = WatchMirror(follower, "cells", cells_cut);
        mirror_jobs = WatchMirror(follower, jobs, jobs_cut);
    };

    transaction({"SET BLOCK 0 0 IN jobs v = 5, until = 1", "SET BLOCK 0 0 IN cells n = 1, s = 'a'", "SET BLOCK 2 0 IN cells n = 2"});
    ForwardMirrorTransaction(follower, both, {"cells", "jobs"});
    expect_same("cells");
    expect_same("jobs");
    restart("jobs");
    expect_same("cells");
    expect_same("jobs");

    // ALTER on a populated table: old chunks read through the new schema.
    run("ALTER TABLE cells ADD COLUMN extra u8 DEFAULT 7", "+OK");
    ForwardMirrorEvent(follower, source_cells, mirror_cells, FeedEntry::Kind::kSchema);
    ForwardCatalogFrame(follower, *catalog_watch);
    assert(follower.Run("GET BLOCK 0 0 FROM cells COLUMNS n, extra") == "*2\r\n:1\r\n:7\r\n");
    expect_same("cells");
    run("SET BLOCK 1 0 IN cells n = 3, extra = 9", ":");
    ForwardMirrorCommit(follower, source_cells, mirror_cells, true);
    run("ALTER TABLE cells RENAME COLUMN s TO label", "+OK");
    ForwardMirrorEvent(follower, source_cells, mirror_cells, FeedEntry::Kind::kSchema);
    ForwardCatalogFrame(follower, *catalog_watch);
    run("ALTER TABLE cells ADD CHECK small (n < 200)", "+OK");
    ForwardMirrorEvent(follower, source_cells, mirror_cells, FeedEntry::Kind::kSchema);
    ForwardCatalogFrame(follower, *catalog_watch);
    {
        // The schema and its revision are one durable step.
        const auto cut = DescribeField(follower.Run("DESCRIBE cells"), "revision");
        const auto position = mirror_jobs.replication->watch->position();
        const auto cells_position = mirror_cells.replication->watch->position();
        mirror_cells = {};
        mirror_jobs = {};
        follower.Restart();
        assert(DescribeField(follower.Run("DESCRIBE cells"), "revision") == cut);
        mirror_cells = WatchMirror(follower, "cells", cells_position);
        mirror_jobs = WatchMirror(follower, "jobs", position);
    }
    expect_same("cells");

    // Expiry empties the jobs chunk, then the primary's checkpoint collects it.
    ExpiryTestAccess::RunSweep(*primary.catalog, "jobs");
    ForwardMirrorCommit(follower, source_jobs, mirror_jobs, false, 1U, "@expire");
    expect_same("jobs");
    primary.catalog->Require("jobs")->Acquire()->store().CheckpointForTests(0, 0);
    ForwardMirrorEvent(follower, source_jobs, mirror_jobs, FeedEntry::Kind::kCollect);
    expect_same("jobs");
    assert(DescribeField(follower.Run("SHOW TABLE STATS jobs"), "tombstones") == ":1");

    transaction({"SET BLOCK 1 1 IN cells n = 4, label = 'b'", "SET BLOCK 1 0 IN jobs v = 6", "DELETE BLOCK 2 0 FROM cells"});
    ForwardMirrorTransaction(follower, both, {"cells", "jobs"});
    restart("jobs");
    expect_same("cells");
    expect_same("jobs");

    // Compaction drops the tombstone of the deleted cells chunk.
    primary.catalog->Require("cells")->Acquire()->store().CheckpointForTests(1, 0);
    ForwardMirrorEvent(follower, source_cells, mirror_cells, FeedEntry::Kind::kCollect);
    assert(DescribeField(follower.Run("SHOW TABLE STATS cells"), "tombstones") == ":1");
    const auto before = std::stoull(DescribeField(primary.Run("DESCRIBE cells"), "revision").substr(1U)) + 1U;
    run("COMPACT TOMBSTONES cells BEFORE " + std::to_string(before), ":");
    ForwardMirrorEvent(follower, source_cells, mirror_cells, FeedEntry::Kind::kCompact);
    expect_same("cells");
    assert(DescribeField(follower.Run("SHOW TABLE STATS cells"), "tombstones") == ":0");

    // A rename ends the table's watches. A new one starts at a fresh cut,
    // which progress brings to the follower.
    run("ALTER TABLE jobs RENAME TO tasks", "+OK");
    ForwardCatalogFrame(follower, *catalog_watch);
    source_jobs = WatchMirror(primary, "tasks");
    const auto cut = source_jobs.replication->watch->position();
    assert(follower.Apply(ProgressPush(StoreIdHex(cut.epoch), cut.revision)) == "+applied\r\n");
    mirror_jobs = WatchMirror(follower, "tasks");
    transaction({"SET BLOCK 0 0 IN tasks v = 8", "SET BLOCK 0 1 IN cells n = 5"});
    ForwardMirrorTransaction(follower, both, {"cells", "tasks"});
    expect_same("cells");
    expect_same("tasks");

    // The primary drops a table before its last part is forwarded. The other
    // table takes its part once the follower dropped the table too.
    transaction({"SET BLOCK 0 0 IN tasks v = 9", "SET BLOCK 0 1 IN cells n = 6"});
    source_jobs = {};
    run("DROP TABLE tasks", "+OK");
    const auto last = feed_test::Next(*source_cells.replication->watch);
    ExpectError(follower.Run("APPLY GROUP $1", {*last->protocol_frame}), "INVALID_ARGUMENT reason=group_incomplete ");
    mirror_jobs = {};
    ForwardCatalogFrame(follower, *catalog_watch);
    assert(!follower.catalog->Find("tasks"));
    assert(follower.Run("APPLY GROUP $1", {*last->protocol_frame}) == "+applied\r\n");
    assert(*feed_test::Next(*mirror_cells.replication->watch)->protocol_frame == *last->protocol_frame);
    assert(*feed_test::Next(*mirror_cells.changes)->protocol_frame == *feed_test::Next(*source_cells.changes)->protocol_frame);
    expect_same("cells");
    mirror_cells = {};
    follower.Restart();
    expect_same("cells");
}

void TestTwoTableMirrorAcrossRestart() {
    Server primary("chunkdb-mirror-primary");
    Server follower("chunkdb-mirror-follower", {}, 1U);
    assert(primary.Run(std::string("CREATE TABLE cells ") + kColumns + " WITH feed_buffer_bytes = 16384") == "+OK\r\n");
    assert(primary.Run("CREATE TABLE jobs (v u8, until u64 NULL) CHUNK 2 x 2 "
        "WITH expire_column = until, feed_buffer_bytes = 16384") == "+OK\r\n");
    assert(primary.Run("ALTER TABLE jobs ADD COLUMN note text(8) NULL") == "+OK\r\n");
    auto catalog_watch = Greeted(*primary.engine);
    assert(primary.engine->Execute(*catalog_watch, "WATCH CATALOG\r\n").starts_with("%2\r\n"));
    ForwardCatalogFrame(follower, *catalog_watch);

    auto source_cells = WatchMirror(primary, "cells");
    auto mirror_cells = WatchMirror(follower, "cells");
    assert(primary.Run("SET BLOCK 0 0 IN cells n = 1, s = 'initial'").front() == ':');
    ForwardMirrorCommit(follower, source_cells, mirror_cells, true);

    const auto jobs_epoch = primary.catalog->Require("jobs")->store_id();
    assert(primary.Run("ALTER TABLE jobs RENAME TO tasks") == "+OK\r\n");
    const auto catalog_position = ForwardCatalogFrame(follower, *catalog_watch);
    assert(!follower.catalog->Find("jobs") && follower.catalog->Require("tasks")->store_id() == jobs_epoch);
    auto source_tasks = WatchMirror(primary, "tasks");
    auto mirror_tasks = WatchMirror(follower, "tasks");
    assert(primary.Run("SET BLOCK 0 0 IN tasks v = 5, until = 1").front() == ':');
    ForwardMirrorCommit(follower, source_tasks, mirror_tasks, true);
    assert(primary.Run("SET BLOCK 1 0 IN tasks v = 6, note = 'queued'").front() == ':');
    ForwardMirrorCommit(follower, source_tasks, mirror_tasks, true);

    // The snapshot covers both tables. Only the written table emits a commit.
    assert(primary.Run("BEGIN") == "+OK\r\n");
    assert(primary.Run("GET BLOCK 1 0 FROM tasks COLUMNS v") == "*1\r\n:6\r\n");
    assert(primary.Run("SET BLOCK 1 1 IN cells n = 2") == "_\r\n");
    assert(primary.Run("SET BLOCK 2 0 IN cells n = 3") == "_\r\n");
    assert(primary.Run("COMMIT").front() == ':');
    ForwardMirrorCommit(follower, source_cells, mirror_cells, false, 2U);

    const auto scan = [](Server& server, const std::string& table) {
        const auto reply = server.Run("SCAN CHUNKS FROM " + table + " SINCE 0 WITH DATA");
        assert(reply.starts_with("%5\r\n") && reply.find(Bulk("more") + "#f\r\n") != std::string::npos);
        return reply;
    };
    const auto expect_same_state = [&](const std::string& table) {
        for (auto* server : {&primary, &follower}) {
            const auto watched = server->catalog->Require(table);
            assert(watched->FeedBufferBytes() == 16384U);
            assert(FeedTestAccess::BufferedBytes(*watched) <= watched->FeedBufferBytes());
        }
        const auto source = primary.catalog->Require(table)->Info();
        const auto mirror = follower.catalog->Require(table)->Info();
        assert(mirror.follower && source.store_id == mirror.store_id && source.schema == mirror.schema &&
            source.chunk_schema == mirror.chunk_schema && source.options.expire_column == mirror.options.expire_column);
        const auto describe = "DESCRIBE " + table;
        assert(DescribeField(primary.Run(describe), "revision") == DescribeField(follower.Run(describe), "revision"));
        const auto state = scan(primary, table);
        assert(scan(follower, table) == state);
        return state;
    };
    const auto cells_before = expect_same_state("cells");
    const auto tasks_before = expect_same_state("tasks");
    const auto cells_cut = mirror_cells.replication->watch->position();
    const auto tasks_cut = mirror_tasks.replication->watch->position();

    mirror_cells = {};
    mirror_tasks = {};
    follower.Close();
    assert(primary.Run("DELETE BLOCK 2 0 FROM cells").front() == ':');
    ExpiryTestAccess::RunSweep(*primary.catalog, "tasks");
    assert(primary.Run("SET BLOCK 0 1 IN cells n = 4").front() == ':');
    assert(primary.Run("BEGIN") == "+OK\r\n");
    assert(primary.Run("GET BLOCK 0 1 FROM cells COLUMNS n") == "*1\r\n:4\r\n");
    assert(primary.Run("SET BLOCK 1 0 IN tasks note = 'done'") == "_\r\n");
    assert(primary.Run("SET BLOCK -1 0 IN tasks v = 7") == "_\r\n");
    assert(primary.Run("COMMIT").front() == ':');

    follower.Open();
    assert(follower.Run("SHOW APPLIED CATALOG") == catalog_position);
    ExpiryTestAccess::RunSweep(*follower.catalog, "tasks");
    assert(scan(follower, "cells") == cells_before && scan(follower, "tasks") == tasks_before);
    mirror_cells = WatchMirror(follower, "cells", cells_cut);
    mirror_tasks = WatchMirror(follower, "tasks", tasks_cut);
    ForwardMirrorCommit(follower, source_cells, mirror_cells, true);
    ForwardMirrorCommit(follower, source_tasks, mirror_tasks, false, 1U, "@expire");
    ForwardMirrorCommit(follower, source_cells, mirror_cells, true);
    ForwardMirrorCommit(follower, source_tasks, mirror_tasks, false, 2U);
    expect_same_state("cells");
    expect_same_state("tasks");
    assert(follower.Run("GET BLOCK 0 0 FROM tasks") == "_\r\n");
    assert(follower.Run("GET BLOCK 1 0 FROM tasks COLUMNS v") == "*1\r\n:6\r\n");
    assert(follower.Run("GET BLOCK -1 0 FROM tasks COLUMNS v") == "*1\r\n:7\r\n");
    assert(follower.Run("GET BLOCK 2 0 FROM cells") == "_\r\n");
}

void TestCatalogOverlapKeepsRenameTogether() {
    Server primary("chunkdb-catalog-overlap-source");
    Server follower("chunkdb-catalog-overlap-follower");
    assert(primary.Run(std::string("CREATE TABLE a ") + kColumns) == "+OK\r\n");
    auto watcher = Greeted(*primary.engine);
    assert(primary.engine->Execute(*watcher, "WATCH CATALOG\r\n").starts_with("%2\r\n"));
    ForwardCatalogFrame(follower, *watcher);
    assert(primary.Run("SET BLOCK 0 0 IN a n = 9").front() == ':');
    const auto form = Form(primary.Run("GET CHUNK 0 0 FROM a"));
    const auto epoch = StoreIdHex(primary.catalog->Require("a")->store_id());
    assert(follower.Apply(CommitPush(epoch, FormVersion(form), FormTime(form), std::nullopt,
        FormSchema(form), {FormChunk(0, 0, FormVersion(form), form)})) == "+applied\r\n");

    struct PauseRefresh final : CommandEngineTestHook {
        std::atomic<bool> first{true};
        std::latch arrived_first{1}, arrived_second{1}, release_first{1}, release_second{1};
        void Run(Point point, std::string_view) override {
            if (point != Point::kBeforeCatalogRefresh) return;
            if (first.exchange(false)) {
                arrived_first.count_down();
                release_first.wait();
            } else {
                arrived_second.count_down();
                release_second.wait();
            }
        }
    } pause;
    primary.engine->SetHookForTests(&pause);
    std::thread alter([&] {
        auto session = Greeted(*primary.engine);
        assert(primary.engine->Execute(*session, "ALTER TABLE a SET checkpoint_updates = 32\r\n") == "+OK\r\n");
    });
    pause.arrived_first.wait();
    std::thread rename([&] {
        auto session = Greeted(*primary.engine);
        assert(primary.engine->Execute(*session, "ALTER TABLE a RENAME TO b\r\n") == "+OK\r\n");
    });
    pause.arrived_second.wait();
    pause.release_first.count_down();
    alter.join();
    assert(!watcher->catalog_watch->Next());
    pause.release_second.count_down();
    rename.join();
    primary.engine->SetHookForTests(nullptr);
    ForwardCatalogFrame(follower, *watcher);
    assert(!follower.catalog->Find("a") && !watcher->catalog_watch->Next());
    assert(Form(follower.Run("GET CHUNK 0 0 FROM b")) == form);
}

void TestCatalogSeedsCoalescedCreateAndAlter() {
    Server primary("chunkdb-catalog-schema-source");
    Server follower("chunkdb-catalog-schema-follower");
    auto watcher = Greeted(*primary.engine);
    assert(primary.engine->Execute(*watcher, "WATCH CATALOG\r\n").starts_with("%2\r\n"));
    ForwardCatalogFrame(follower, *watcher);

    struct PauseCreateRefresh final : CommandEngineTestHook {
        std::atomic<bool> armed{true};
        std::latch entered{1}, release{1};
        void Run(Point point, std::string_view) override {
            if (point != Point::kBeforeCatalogRefresh || !armed.exchange(false)) return;
            entered.count_down();
            release.wait();
        }
    } pause;
    primary.engine->SetHookForTests(&pause);
    std::thread create([&] {
        auto session = Greeted(*primary.engine);
        assert(primary.engine->Execute(*session, std::string("CREATE TABLE t ") + kColumns + "\r\n") == "+OK\r\n");
    });
    pause.entered.wait();
    assert(primary.Run("ALTER TABLE t ADD COLUMN extra u8 NULL") == "+OK\r\n");
    assert(!watcher->catalog_watch->Next());
    pause.release.count_down();
    create.join();
    primary.engine->SetHookForTests(nullptr);
    const auto position = ForwardCatalogFrame(follower, *watcher);
    const auto source = primary.catalog->Require("t")->Info();
    assert(source.schema.version == 2U && source.schema.history.size() == 1U && !watcher->catalog_watch->Next());
    follower.Restart();
    const auto restored = follower.catalog->Require("t")->Info();
    assert(restored.follower && restored.store_id == source.store_id && restored.schema == source.schema &&
        restored.chunk_schema == source.chunk_schema);
    assert(follower.Run("SHOW APPLIED CATALOG") == position);
    assert(primary.Run("SET BLOCK 0 0 IN t n = 7, extra = 3").front() == ':');
    const auto form = Form(primary.Run("GET CHUNK 0 0 FROM t"));
    assert(follower.Apply(CommitPush(StoreIdHex(source.store_id), FormVersion(form), FormTime(form), std::nullopt,
        FormSchema(form), {FormChunk(0, 0, FormVersion(form), form)})) == "+applied\r\n");
    assert(Form(follower.Run("GET CHUNK 0 0 FROM t")) == form);
}

void TestCatalogSubnormalAndOversizedDefaults() {
    Server primary("chunkdb-catalog-defaults-source");
    Server follower("chunkdb-catalog-defaults-follower");
    assert(primary.Run("CREATE TABLE t (small f32 DEFAULT 1e-40, tiny f64 DEFAULT 1e-310) CHUNK 2 x 2") == "+OK\r\n");
    auto watcher = Greeted(*primary.engine);
    assert(primary.engine->Execute(*watcher, "WATCH CATALOG\r\n").starts_with("%2\r\n"));
    ForwardCatalogFrame(follower, *watcher);
    const auto expected = primary.catalog->Require("t")->Info().schema;
    const auto actual = follower.catalog->Require("t")->Info().schema;
    assert(actual == expected);
    assert(std::fpclassify(std::get<float>(DecodeColumnValue(actual.columns[0], actual.columns[0].default_value.data()))) == FP_SUBNORMAL);
    assert(std::fpclassify(std::get<double>(DecodeColumnValue(actual.columns[1], actual.columns[1].default_value.data()))) == FP_SUBNORMAL);

    const std::string epoch(32U, 'd');
    for (const auto* type : {"text(1) DEFAULT 'x'", "bytes(1) DEFAULT x'78'"}) {
        const std::string create = std::string("CREATE TABLE v (n u8, payload ") + type + ") CHUNK 2 x 2";
        assert(primary.Run(create) == "+OK\r\n");
        auto event = CatalogTable(primary, "v");
        const auto key = Bulk("default");
        const auto marker = key + Bulk("x");
        const auto at = event.find(marker);
        assert(at != std::string::npos);
        event.replace(at + key.size(), marker.size() - key.size(), Bulk(std::string(65536U, 'x')));
        const auto push = CatalogFrame(epoch, 1U, {event}, Bulk("snapshot"));
        ExpectError(follower.ApplyCatalog(push), "INVALID_ARGUMENT reason=invalid_argument malformed catalog push: variable default exceeds the width of column payload");
        assert(follower.catalog->Find("t") && !follower.catalog->Find("v"));
        assert(primary.Run("DROP TABLE v") == "+OK\r\n");
    }
}

void TestCatalogRecoversVisibleCursorAfterSyncFailure() {
    Server follower("chunkdb-catalog-cursor-recheck");
    const std::string epoch(32U, 'a');
    assert(follower.ApplyCatalog(CatalogFrame(epoch, 10U, {}, Bulk("snapshot"))) == CatalogPosition(epoch, 10U));
    const auto progress = ProgressPush(epoch, 11U);
    {
        const ScopedEnv fail("CHUNKDB_FAILPOINT_APPLY_CATALOG_POSITION_SYNC_FAIL_ONCE", "1");
        ExpectError(follower.ApplyCatalog(progress), "INTERNAL ");
    }
    const auto root = follower.catalog->data_dir();
    const auto visible = ReadAppliedCatalog(root);
    assert(visible && visible->revision == 11U);
    std::atomic<bool> synced{false};
    {
        struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset;
        SetDirectorySyncObserverForTests([&](const auto& path) { if (path == root) synced.store(true); });
        assert(follower.Run("SHOW APPLIED CATALOG") == CatalogPosition(epoch, 11U));
    }
    assert(synced.load());
    assert(follower.ApplyCatalog(progress) == CatalogPosition(epoch, 11U));
}

void TestCatalogDropSkipsFencedWritableTable() {
    Server primary("chunkdb-catalog-drop-fenced-source");
    Server follower("chunkdb-catalog-drop-fenced-target");
    assert(primary.Run(std::string("CREATE TABLE a ") + kColumns) == "+OK\r\n");
    assert(follower.Run(std::string("CREATE TABLE b ") + kColumns) == "+OK\r\n");
    const std::string epoch(32U, 'a');
    assert(follower.ApplyCatalog(CatalogFrame(epoch, 1U, {CatalogTable(primary, "a")}, Bulk("snapshot"))) ==
        CatalogPosition(epoch, 1U));
    {
        const ScopedEnv fail("CHUNKDB_FAILPOINT_TABLESET_REOPEN_FAIL_ONCE", "1");
        ExpectError(follower.Run("ALTER TABLE b SET checkpoint_updates = 19"), "INTERNAL ");
    }
    const auto local = follower.catalog->Fence("b");
    assert(local && local->info && !local->info->follower);
    const auto drop = CatalogFrame(epoch, 2U, {CatalogEvent("table", "drop", "a", {}, Null()),
        CatalogEvent("table", "drop", "b", {}, Null())});
    assert(follower.ApplyCatalog(drop) == CatalogPosition(epoch, 2U));
    assert(!follower.catalog->Find("a") && follower.catalog->Fence("b"));
}

void TestRestoreAllowsCatalogApplyFromProgress() {
    test::ScopedTempDir backups("chunkdb-restore-catalog-progress-backup");
    Server source("chunkdb-restore-catalog-progress-source", backups.path());
    Server target("chunkdb-restore-catalog-progress-target");
    assert(source.Run(std::string("CREATE TABLE t ") + kColumns) == "+OK\r\n");
    assert(source.Run("BACKUP TO 'snapshot'").starts_with("%"));
    const std::string epoch(32U, 'b');
    const auto push = CatalogFrame(epoch, 1U, {CatalogTable(source, "t")}, Bulk("snapshot"));
    const auto backup = ResolveBackupSource(backups.path(), "snapshot");
    bool called = false;
    const auto restored = target.catalog->RestoreTable(TableRestoreRequest{.backup = backup, .table = "t",
        .name = "restored", .progress = [&](std::uint64_t, std::uint64_t, std::uint64_t, std::uint64_t) {
            if (called) return;
            called = true;
            // Assert before the synchronous callback would deadlock.
            assert(CatalogApplyTestAccess::TryAdmitReplay(*target.catalog));
            assert(target.ApplyCatalog(push) == CatalogPosition(epoch, 1U));
        }});
    assert(called && restored.name == "restored" && target.catalog->Require("t")->follower());
    assert(!target.catalog->Require("restored")->follower());
}

void TestCatalogWaitsForDropRecovery() {
    Server primary("chunkdb-catalog-drop-source");
    Server follower("chunkdb-catalog-drop-follower");
    assert(primary.Run(std::string("CREATE TABLE t ") + kColumns) == "+OK\r\n");
    auto watcher = Greeted(*primary.engine);
    assert(primary.engine->Execute(*watcher, "WATCH CATALOG\r\n").starts_with("%2\r\n"));
    const auto position = ForwardCatalogFrame(follower, *watcher);
    {
        const ScopedEnv fail("CHUNKDB_FAILPOINT_TABLE_DROP_SYNC_FAIL_ONCE", "1");
        ExpectError(primary.Run("DROP TABLE t"), "INTERNAL ");
    }
    assert(primary.catalog->Fence("t") && !watcher->catalog_watch->Next());
    auto resuming = Greeted(*primary.engine);
    assert(primary.engine->Execute(*resuming, "WATCH CATALOG AFTER " + std::string(32U, 'f') + " 0\r\n").starts_with("%2\r\n"));
    const auto resync = NextCatalogFrame(*resuming);
    assert(DecodeReplicationValue(resync).items[0].text == "resync");
    const auto incomplete = NextCatalogFrame(*resuming);
    assert(DecodeReplicationValue(incomplete).items[8].text == "incomplete");
    ExpectError(follower.ApplyCatalog(incomplete), "INVALID_ARGUMENT reason=catalog_snapshot_required ");
    assert(follower.catalog->Find("t") && follower.Run("SHOW APPLIED CATALOG") == position);

    const auto tables = primary.catalog->data_dir() / "tables";
    std::atomic<bool> synced{false};
    {
        struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset_observer;
        SetDirectorySyncObserverForTests([&](const auto& path) { if (path == tables) synced.store(true); });
        assert(primary.Run("RECOVER TABLE t") == "+OK\r\n");
    }
    assert(synced.load());
    assert(ForwardCatalogFrame(follower, *watcher) != position);
    assert(!follower.catalog->Find("t"));
    resuming = Greeted(*primary.engine);
    assert(primary.engine->Execute(*resuming, "WATCH CATALOG\r\n").starts_with("%2\r\n"));
    const auto recovered = NextCatalogFrame(*resuming);
    const auto inventory = DecodeReplicationValue(recovered);
    assert(inventory.items.at(8U).text == "snapshot" && inventory.items.at(5U).items.empty());
    const auto recovered_position = follower.ApplyCatalog(recovered);
    assert(recovered_position == follower.Run("SHOW APPLIED CATALOG"));
}

void TestCatalogWaitsForUnconfirmedRename() {
    Server primary("chunkdb-catalog-rename-recovery-source");
    Server follower("chunkdb-catalog-rename-recovery-follower");
    assert(primary.Run(std::string("CREATE TABLE t ") + kColumns) == "+OK\r\n");
    auto watcher = Greeted(*primary.engine);
    assert(primary.engine->Execute(*watcher, "WATCH CATALOG\r\n").starts_with("%2\r\n"));
    const auto position = ForwardCatalogFrame(follower, *watcher);
    const auto epoch = follower.catalog->Require("t")->store_id();
    {
        const ScopedEnv fail("CHUNKDB_FAILPOINT_RENAME_TABLE_MOVE_FAIL_AFTER_RENAME_ONCE", "1");
        ExpectError(primary.Run("ALTER TABLE t RENAME TO moved"), "INTERNAL ");
    }
    assert(primary.catalog->Fence("t") && primary.catalog->Fence("moved"));
    assert(!watcher->catalog_watch->Next() && follower.Run("SHOW APPLIED CATALOG") == position);
    assert(primary.Run("RECOVER TABLE t") == "+OK\r\n");
    assert(!watcher->catalog_watch->Next());
    assert(primary.Run("RECOVER TABLE moved") == "+OK\r\n");
    assert(ForwardCatalogFrame(follower, *watcher) != position);
    assert(!follower.catalog->Find("t") && follower.catalog->Require("moved")->store_id() == epoch);
}

void TestCatalogChecksExplicitOptionsBeforeChangingNames() {
    Server primary("chunkdb-catalog-options-source");
    Server follower("chunkdb-catalog-options-follower", {}, kMaxTxnWrittenChunks, 32U);
    const std::string epoch(32U, 'e');
    assert(primary.Run(std::string("CREATE TABLE old ") + kColumns + " WITH checkpoint_updates = 32") == "+OK\r\n");
    assert(primary.Run(std::string("CREATE TABLE new ") + kColumns + " WITH checkpoint_updates = 64") == "+OK\r\n");
    const auto snapshot = CatalogFrame(epoch, 1U, {CatalogTable(primary, "old")}, Bulk("snapshot"));
    assert(follower.ApplyCatalog(snapshot) == CatalogPosition(epoch, 1U));
    const auto replacement = CatalogFrame(epoch, 2U, {CatalogTable(primary, "new")}, Bulk("snapshot"));
    ExpectError(follower.ApplyCatalog(replacement), "INVALID_ARGUMENT reason=invalid_argument server option flags differ");
    assert(follower.catalog->Find("old") && !follower.catalog->Find("new"));
    follower.Restart();
    assert(follower.Run("SHOW APPLIED CATALOG") == CatalogPosition(epoch, 1U));
}

void TestCatalogChecksSeedBeforeChangingNames() {
    Server primary("chunkdb-catalog-seed-source");
    Server follower("chunkdb-catalog-seed-follower");
    const std::string epoch(32U, 'e');
    assert(primary.Run("CREATE TABLE old (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(follower.ApplyCatalog(CatalogFrame(epoch, 1U, {CatalogTable(primary, "old")}, Bulk("snapshot"))) ==
        CatalogPosition(epoch, 1U));
    assert(primary.Run("CREATE TABLE t (n u8) CHUNK 2 x 2") == "+OK\r\n");
    const auto table_epoch = StoreIdHex(primary.catalog->Require("t")->store_id());
    const auto seed = " WITH follower = '" + table_epoch + "'";
    const auto snapshot = [&] { return CatalogFrame(epoch, 2U, {CatalogTable(primary, "t")}, Bulk("snapshot")); };
    const auto reject = [&](std::string_view reason) {
        ExpectError(follower.ApplyCatalog(snapshot()), reason);
        assert(follower.catalog->Find("old") && follower.Run("SHOW APPLIED CATALOG") == CatalogPosition(epoch, 1U));
    };
    assert(follower.Run("CREATE TABLE t (m u8) CHUNK 2 x 2" + seed) == "+OK\r\n");
    reject("INVALID_ARGUMENT reason=catalog_conflict schema differs");
    assert(follower.Run("DROP TABLE t") == "+OK\r\n");
    assert(follower.Run("CREATE TABLE t (n u8) CHUNK 4 x 2" + seed) == "+OK\r\n");
    assert(primary.Run("ALTER TABLE t ADD COLUMN extra u8 NULL") == "+OK\r\n");
    reject("INVALID_ARGUMENT reason=catalog_conflict geometry differs");
    assert(follower.Run("DROP TABLE t") == "+OK\r\n");
    assert(follower.Run("CREATE TABLE t (n u8) CHUNK 2 x 2" + seed) == "+OK\r\n");
    assert(follower.ApplyCatalog(snapshot()) == CatalogPosition(epoch, 2U));
    assert(!follower.catalog->Find("old") && follower.catalog->Require("t")->Info().schema.version == 1U);
}

void TestCatalogChecksUnmanagedDestinationBeforeDrop() {
    Server primary("chunkdb-catalog-destination-source");
    Server follower("chunkdb-catalog-destination-follower");
    const std::string epoch(32U, 'e');
    assert(primary.Run("CREATE TABLE old (n u8) CHUNK 2 x 2") == "+OK\r\n");
    assert(follower.ApplyCatalog(CatalogFrame(epoch, 1U, {CatalogTable(primary, "old")}, Bulk("snapshot"))) ==
        CatalogPosition(epoch, 1U));
    const auto table_epoch = StoreIdHex(primary.catalog->Require("old")->store_id());
    assert(follower.Apply(CommitPush(table_epoch, 1U, 1U, std::nullopt, 1U,
        {RowsChunk(0, 0, 1U, {Row{0, 0, std::vector<std::optional<std::string>>{U64Parameter(7U)}}})})) == "+applied\r\n");
    const auto data = follower.Run("GET CHUNK 0 0 FROM old");
    assert(data.starts_with('$'));
    assert(primary.Run("CREATE TABLE blocked (n u8) CHUNK 2 x 2") == "+OK\r\n");
    const auto path = follower.dir.path() / "tables" / "blocked";
    {
        std::ofstream occupied(path, std::ios::binary);
        occupied << "occupied";
        occupied.close();
        assert(occupied);
    }
    follower.Restart();
    const auto replacement = CatalogFrame(epoch, 2U, {CatalogTable(primary, "blocked")}, Bulk("snapshot"));
    ExpectError(follower.ApplyCatalog(replacement), "TABLE_EXISTS ");
    assert(follower.Run("SHOW APPLIED CATALOG") == CatalogPosition(epoch, 1U));
    assert(follower.Run("GET CHUNK 0 0 FROM old") == data && std::filesystem::is_regular_file(path));
    assert(std::filesystem::remove(path));
    assert(follower.ApplyCatalog(replacement) == CatalogPosition(epoch, 2U));
    assert(!follower.catalog->Find("old") && follower.catalog->Require("blocked")->follower());
}

void TestCatalogHoldsTopologyThroughPositionPublication() {
    Server primary("chunkdb-catalog-admission-source");
    Server follower("chunkdb-catalog-admission-follower");
    const std::string epoch(32U, 'e');
    assert(primary.Run(std::string("CREATE TABLE t ") + kColumns) == "+OK\r\n");
    const auto event = CatalogTable(primary, "t");
    assert(follower.ApplyCatalog(CatalogFrame(epoch, 1U, {event}, Bulk("snapshot"))) == CatalogPosition(epoch, 1U));
    const auto root = follower.catalog->data_dir();
    std::atomic<bool> observed{false};
    {
        struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset_observer;
        SetDirectorySyncObserverForTests([&](const auto& path) {
            if (path != root) return;
            const auto position = ReadAppliedCatalog(root);
            if (!position || position->revision != 2U) return;
            // Local rename takes this admission before its normal DDL locks.
            assert(!CatalogApplyTestAccess::TryAdmitTopology(*follower.catalog));
            observed.store(true);
        });
        assert(follower.ApplyCatalog(CatalogFrame(epoch, 2U, {event}, Bulk("snapshot"))) == CatalogPosition(epoch, 2U));
    }
    assert(observed.load());
    assert(follower.Run("ALTER TABLE t RENAME TO moved") == "+OK\r\n");
}

void TestCatalogExcludesLegacyNameAndRejectsBooleanMarker() {
    Server primary("chunkdb-catalog-legacy-source");
    Server follower("chunkdb-catalog-legacy-follower");
    const std::string epoch(32U, 'e');
    assert(primary.Run(std::string("CREATE TABLE t ") + kColumns) == "+OK\r\n");
    const auto legacy = CatalogEvent("table", "create", "catalog", {}, "%0\r\n");
    const auto snapshot = CatalogFrame(epoch, 1U, {CatalogTable(primary, "t"), legacy}, Bulk("snapshot"));
    assert(follower.ApplyCatalog(snapshot) == CatalogPosition(epoch, 1U));
    assert(follower.catalog->Find("t") && !follower.catalog->Find("catalog"));
    ExpectError(follower.ApplyCatalog(CatalogFrame(epoch, 2U, {}, "#f\r\n")), "INVALID_ARGUMENT ");
    assert(follower.Run("SHOW APPLIED CATALOG") == CatalogPosition(epoch, 1U));
    const auto drops = CatalogFrame(epoch, 2U, {CatalogEvent("table", "drop", "catalog", {}, Null()),
        CatalogEvent("table", "drop", "t", {}, Null())});
    assert(follower.ApplyCatalog(drops) == CatalogPosition(epoch, 2U));
    assert(!follower.catalog->Find("t"));
}

void TestCatalogReplacesEpochInCoalescedAlter() {
    Server primary("chunkdb-catalog-recreate-source");
    Server follower("chunkdb-catalog-recreate-follower");
    const std::string epoch(32U, 'e');
    const auto create = std::string("CREATE TABLE t ") + kColumns;
    assert(primary.Run(create) == "+OK\r\n");
    assert(follower.ApplyCatalog(CatalogFrame(epoch, 1U, {CatalogTable(primary, "t")}, Bulk("snapshot"))) ==
        CatalogPosition(epoch, 1U));
    const auto previous = follower.catalog->Require("t")->store_id();
    assert(primary.Run("DROP TABLE t") == "+OK\r\n");
    assert(primary.Run(create) == "+OK\r\n");
    const auto replacement = CatalogFrame(epoch, 3U, {CatalogTable(primary, "t", "alter")});
    assert(follower.ApplyCatalog(replacement) == CatalogPosition(epoch, 3U));
    assert(follower.catalog->Require("t")->store_id() == primary.catalog->Require("t")->store_id());
    assert(follower.catalog->Require("t")->store_id() != previous);
}

void TestApplyCatalog() {
    Server primary("chunkdb-catalog-source");
    Server follower("chunkdb-catalog-target");
    assert(!primary.catalog->replication_group() && !follower.catalog->replication_group());
    const std::string epoch(32U, '7');
    const std::string another(32U, '8');
    const auto create = "CREATE TABLE t (n u8 DEFAULT 3 CHECK (n < 10), at u64 DEFAULT COMMIT_TIME, "
        "label text(12) DEFAULT 'COMMIT_TIME', scale f32 DEFAULT -0.25, mask bits(5) DEFAULT b'10101') "
        "CHUNK 2 x 3 x 4 LARGE 4 x 4 x 2 CHUNK COLUMNS (tag bytes(4) NULL, on_flag bool DEFAULT true) "
        "WITH durability_mode = 'fsync-wal', checkpoint_updates = 32, expire_column = at";
    assert(primary.Run(create) == "+OK\r\n");
    assert(primary.Run(std::string("CREATE TABLE b ") + kColumns) == "+OK\r\n");
    assert(follower.Run(std::string("CREATE TABLE local ") + kColumns) == "+OK\r\n");
    const auto t = primary.catalog->Require("t")->Info();
    const auto b = primary.catalog->Require("b")->Info();
    const auto user = "%6\r\n" + Bulk("name") + Bulk("foreign") + Bulk("manages_users") + "#f\r\n" +
        Bulk("requires_channel_binding") + "#f\r\n" + Bulk("verifiers") + UInt(1U) + Bulk("grants") + "%0\r\n" +
        Bulk("server_rights") + "*0\r\n";
    const auto slot = "%2\r\n" + Bulk("owner") + Null() + Bulk("filters") + "%6\r\n" +
        Bulk("area") + Null() + Bulk("areas") + Null() + Bulk("column_ids") + Null() + Bulk("columns") + Null() +
        Bulk("no_before") + "#f\r\n" + Bulk("chunks") + "#f\r\n";
    const auto first = CatalogFrame(epoch, 0U, {CatalogTable(primary, "t"), CatalogTable(primary, "b"),
        CatalogEvent("user", "create", "foreign", {}, user), CatalogEvent("slot", "create", "foreign", "t", slot)}, Bulk("snapshot"));
    ExpectError(follower.ApplyCatalog(ProgressPush(epoch, 1U)), "INVALID_ARGUMENT reason=catalog_snapshot_required ");
    ExpectError(follower.ApplyCatalog(CatalogFrame(epoch, 0U, {}, Bulk("incomplete"))), "INVALID_ARGUMENT reason=catalog_snapshot_required ");
    assert(follower.ApplyCatalog(first) == CatalogPosition(epoch, 0U));
    const auto mirrored = follower.catalog->Require("t")->Info();
    assert(mirrored.follower && mirrored.store_id == t.store_id && mirrored.schema == t.schema && mirrored.chunk_schema == t.chunk_schema);
    assert(mirrored.geometry.dims == 3U && mirrored.geometry.chunk_height_blocks == 3U && mirrored.geometry.chunk_depth_blocks == 4U);
    assert(mirrored.options.durability_mode == t.options.durability_mode && mirrored.options.checkpoint_update_interval == 32U &&
        mirrored.options.expire_column == t.options.expire_column);
    assert(follower.Run("SHOW SLOTS ON t") == "*0\r\n");
    ExpectError(follower.Run("SET BLOCK 0 0 0 IN t n = 1"), "INVALID_ARGUMENT reason=follower ");
    assert(primary.Run("SET BLOCK 0 0 IN b n = 9").front() == ':');
    const auto form = Form(primary.Run("GET CHUNK 0 0 FROM b"));
    assert(follower.Apply(CommitPush(StoreIdHex(b.store_id), FormVersion(form), FormTime(form), std::nullopt,
        FormSchema(form), {FormChunk(0, 0, FormVersion(form), form)})) == "+applied\r\n");

    assert(primary.Run("ALTER TABLE t RENAME TO moved") == "+OK\r\n");
    const auto rename = CatalogFrame(epoch, 4U, {CatalogEvent("table", "drop", "t", {}, Null()), CatalogTable(primary, "moved")});
    assert(follower.ApplyCatalog(rename) == CatalogPosition(epoch, 4U));
    assert(!follower.catalog->Find("t") && follower.catalog->Require("moved")->store_id() == t.store_id);
    assert(primary.Run("SWAP TABLES b, moved") == "+OK\r\n");
    const auto swap = CatalogFrame(epoch, 7U, {CatalogTable(primary, "b", "alter"), CatalogTable(primary, "moved", "alter")});
    assert(follower.ApplyCatalog(swap) == CatalogPosition(epoch, 7U));
    assert(follower.catalog->Require("b")->store_id() == t.store_id && follower.catalog->Require("moved")->store_id() == b.store_id);
    assert(Form(follower.Run("GET CHUNK 0 0 FROM moved")) == form);
    assert(follower.ApplyCatalog(rename) == CatalogPosition(epoch, 7U));
    assert(follower.ApplyCatalog(swap) == CatalogPosition(epoch, 7U));

    assert(primary.Run("ALTER TABLE b ADD COLUMN extra u8 NULL") == "+OK\r\n");
    assert(primary.Run("ALTER TABLE b ADD CHECK limit_extra (extra < 9)") == "+OK\r\n");
    assert(follower.Run("ALTER TABLE b SET checkpoint_updates = 34") == "+OK\r\n");
    assert(follower.ApplyCatalog(CatalogFrame(epoch, 8U, {CatalogTable(primary, "b", "alter")})) == CatalogPosition(epoch, 8U));
    assert(follower.catalog->Require("b")->Info().schema.version == 1U);
    assert(follower.catalog->Require("b")->Info().options.checkpoint_update_interval == 34U);
    assert(follower.ApplyCatalog(ProgressPush(epoch, 11U)) == CatalogPosition(epoch, 11U));
    follower.Restart();
    assert(follower.Run("SHOW STATUS").ends_with(Bulk("applied_catalog") + CatalogPosition(epoch, 11U)));
    ExpectError(follower.ApplyCatalog(ProgressPush(another, 12U)), "INVALID_ARGUMENT reason=catalog_snapshot_required ");
    assert(follower.ApplyCatalog(CatalogFrame(another, 1U, {CatalogTable(primary, "b")}, Bulk("snapshot"))) == CatalogPosition(another, 1U));
    assert(!follower.catalog->Find("moved") && follower.catalog->Find("local") && follower.catalog->Require("b")->store_id() == t.store_id);
    const auto drop = CatalogFrame(another, 2U, {CatalogEvent("table", "drop", "b", {}, Null()),
        CatalogEvent("table", "drop", "local", {}, Null())});
    assert(follower.ApplyCatalog(drop) == CatalogPosition(another, 2U));
    assert(!follower.catalog->Find("b") && follower.catalog->Find("local"));
}

void TestApplyCatalogRefusals() {
    Server source("chunkdb-catalog-source");
    Server follower("chunkdb-catalog-target");
    const std::string epoch(32U, 'a');
    assert(source.Run(std::string("CREATE TABLE a ") + kColumns) == "+OK\r\n");
    assert(source.Run(std::string("CREATE TABLE z ") + kColumns) == "+OK\r\n");
    assert(source.Run("ALTER TABLE z ADD COLUMN extra u8 NULL") == "+OK\r\n");
    ExpectError(follower.ApplyCatalog(CatalogFrame(epoch, 0U, {CatalogTable(source, "a"), CatalogTable(source, "z")}, Bulk("snapshot"))),
        "INVALID_ARGUMENT reason=catalog_seed_required ");
    assert(!follower.catalog->Find("a") && !follower.catalog->AppliedCatalog());
    assert(follower.Run(std::string("CREATE TABLE a ") + kColumns) == "+OK\r\n");
    const auto push = CatalogFrame(epoch, 0U, {CatalogTable(source, "a")}, Bulk("snapshot"));
    ExpectError(follower.ApplyCatalog(CatalogFrame(epoch, 0U, {}, {})), "INVALID_ARGUMENT ");
    ExpectError(follower.ApplyCatalog(CatalogFrame(epoch, 0U, {}, "#f\r\n")), "INVALID_ARGUMENT ");
    auto mismatch = CatalogFrame(epoch, 0U, {}, "#f\r\n" + Bulk("snapshot"));
    mismatch[1] = '9';
    ExpectError(follower.ApplyCatalog(mismatch), "INVALID_ARGUMENT ");
    ExpectError(follower.ApplyCatalog(push), "INVALID_ARGUMENT reason=catalog_conflict ");
    ExpectError(follower.ApplyCatalog(push + Null()), "INVALID_ARGUMENT ");
    ExpectError(follower.Run("APPLY GROUP $1 $2", Parameters{push, push}), "INVALID_ARGUMENT ");
    assert(follower.Run("BEGIN") == "+OK\r\n");
    ExpectError(follower.ApplyCatalog(push), "INVALID_ARGUMENT ");
    assert(follower.Run("ROLLBACK") == "+OK\r\n");
    assert(!follower.catalog->AppliedCatalog());
    assert(follower.ApplyCatalog(CatalogFrame(epoch, 0U, {}, Bulk("snapshot"))) == CatalogPosition(epoch, 0U));
    follower.Close();
    const auto position_file = follower.dir.path() / kAppliedCatalogFileName;
    auto damaged = LoadFile(position_file);
    // Change the saved revision without changing its checksum.
    damaged.at(24U) ^= 1U;
    SaveBytes(position_file, damaged);
    follower.Open();
    ExpectError(follower.ApplyCatalog(CatalogFrame(epoch, 0U, {}, Bulk("snapshot"))), "INTERNAL ");
    ExpectError(follower.Run("SHOW STATUS"), "INTERNAL ");
}

// A primary with table t and a follower with table f of t's epoch.
struct Pair {
    Server primary;
    Server follower;
    std::string epoch;
    explicit Pair(const std::filesystem::path& backups = {}, std::size_t follower_chunk_limit = kMaxTxnWrittenChunks)
        : primary("chunkdb-apply-primary"), follower("chunkdb-apply-follower", backups, follower_chunk_limit) {
        assert(primary.Run(std::string("CREATE TABLE t ") + kColumns) == "+OK\r\n");
        epoch = DescribeField(primary.Run("DESCRIBE t"), "epoch");
        assert(epoch.size() == 32U);
        assert(follower.Run(std::string("CREATE TABLE f ") + kColumns + " WITH follower = '" + epoch + "'") == "+OK\r\n");
    }
    // Applies the primary's current form of each chunk as one commit.
    std::string ApplyForms(const std::vector<std::pair<std::int64_t, std::int64_t>>& coords) {
        std::vector<Chunk> chunks;
        std::uint64_t version = 0U, time = 0U, schema = 0U;
        for (const auto& [cx, cy] : coords) {
            const auto form = Form(primary.Run("GET CHUNK " + std::to_string(cx) + " " + std::to_string(cy) + " FROM t"));
            version = FormVersion(form);
            time = FormTime(form);
            schema = FormSchema(form);
            chunks.push_back(FormChunk(cx, cy, version, form));
        }
        return follower.Apply(CommitPush(epoch, version, time, std::nullopt, schema, chunks));
    }
    void ExpectSameChunk(std::int64_t cx, std::int64_t cy) {
        const std::string get = "GET CHUNK " + std::to_string(cx) + " " + std::to_string(cy) + " FROM ";
        assert(primary.Run(get + "t") == follower.Run(get + "f"));
    }
    void ExpectSameRevision() {
        assert(DescribeField(primary.Run("DESCRIBE t"), "revision") == DescribeField(follower.Run("DESCRIBE f"), "revision"));
    }
};

void TestApplyMaintenanceRefusals() {
    Pair pair;
    auto& follower = pair.follower;
    auto watch = pair.primary.catalog->Require("t")->SubscribeFeed(
        FeedOptions{.after = FeedPosition{pair.primary.catalog->Require("t")->store_id(), 0U}, .replication = true});
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    assert(follower.Apply(*feed_test::Next(*watch)->protocol_frame) == "+applied\r\n");
    assert(pair.primary.Run("ALTER TABLE t ADD COLUMN one u8 NULL") == "+OK\r\n");
    assert(pair.primary.Run("ALTER TABLE t ADD COLUMN two u8 NULL") == "+OK\r\n");
    const auto first = *feed_test::Next(*watch)->protocol_frame;
    const auto second = *feed_test::Next(*watch)->protocol_frame;
    // A version may not be skipped, and its own history must continue.
    ExpectError(follower.Apply(second), "SCHEMA_MISMATCH ");
    auto old_sender = first;
    old_sender.replace(old_sender.find("block_schema"), 5U, "other");
    ExpectError(follower.Apply(old_sender), "INVALID_ARGUMENT ");
    const auto revision = [&] { return std::stoull(DescribeField(follower.Run("DESCRIBE f"), "revision").substr(1U)); };
    const auto held = revision();
    const auto collect = [&](std::uint64_t at, std::uint64_t version, std::uint64_t time) {
        return ">4\r\n" + Bulk("collect") + Bulk(pair.epoch) + UInt(at) + "*1\r\n*4\r\n" + Int(0) + Int(0) + UInt(version) + UInt(time);
    };
    const auto compact = [&](std::uint64_t at, std::uint64_t before) {
        return ">4\r\n" + Bulk("compact") + Bulk(pair.epoch) + UInt(at) + UInt(before);
    };
    // Block (0,0) is present, so its chunk is no collected one.
    ExpectError(follower.Apply(collect(held + 1U, held, 1U)), "INVALID_ARGUMENT ");
    ExpectError(follower.Apply(compact(held + 1U, held + 2U)), "INVALID_ARGUMENT ");
    ExpectError(follower.Apply(compact(held + 1U, 0U)), "INVALID_ARGUMENT ");
    assert(follower.Apply(collect(held, held, 1U)) == "+skipped\r\n");
    ExpectError(follower.Run("APPLY GROUP $1", {first}), "INVALID_ARGUMENT ");
    ExpectError(pair.primary.Apply(first), "INVALID_ARGUMENT reason=not_follower ");
    assert(revision() == held && follower.catalog->Require("f")->Info().schema.version == 1U);
    assert(follower.Apply(first) == "+applied\r\n");
    assert(follower.Apply(second) == "+applied\r\n" && follower.Apply(second) == "+skipped\r\n");
    pair.ExpectSameRevision();
    follower.Restart();
    pair.ExpectSameRevision();
    assert(follower.catalog->Require("f")->Info().schema == pair.primary.catalog->Require("t")->Info().schema);
    assert(pair.primary.Run("SET BLOCK 1 0 IN t n = 2, two = 5").front() == ':');
    assert(follower.Apply(*feed_test::Next(*watch)->protocol_frame) == "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
}

// Stops a backup that holds the files of a table and has taken its cut.
struct PausedBackup final : BackupTestHook {
    std::promise<void> reached;
    std::promise<void> released;
    void Run(Point point, std::string_view, std::uint64_t) override {
        if (point != Point::kAfterCut) return;
        reached.set_value();
        released.get_future().wait();
    }
};

// A collection that arrives while a backup links the follower's files waits
// for them: its tombstone is above the backup's cut.
void TestApplyCollectionDuringBackup() {
    Pair pair;
    auto& follower = pair.follower;
    const auto source = pair.primary.catalog->Require("t");
    auto watch = source->SubscribeFeed(FeedOptions{.after = FeedPosition{source->store_id(), 0U}, .replication = true});
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    assert(follower.Apply(*feed_test::Next(*watch)->protocol_frame) == "+applied\r\n");
    test::ScopedTempDir temp("chunkdb-apply-collect-backup");
    const auto root = std::filesystem::canonical(temp.path());
    PausedBackup paused;
    follower.catalog->SetBackupHookForTests(&paused);
    auto backup = std::async(std::launch::async, [&] { return follower.catalog->BackupTo(root / "backup", {}); });
    assert(paused.reached.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);

    assert(pair.primary.Run("DELETE BLOCK 0 0 FROM t").front() == ':');
    assert(follower.Apply(*feed_test::Next(*watch)->protocol_frame) == "+applied\r\n");
    source->Acquire()->store().CheckpointForTests(0, 0);
    const auto collected = feed_test::Next(*watch);
    assert(collected->kind == FeedEntry::Kind::kCollect);
    auto apply = std::async(std::launch::async, [&] { return follower.Apply(*collected->protocol_frame); });
    BackupTestAccess::WaitForQueuedWriters(follower.catalog->Require("f")->Acquire()->store(), 1U);
    assert(follower.catalog->Require("f")->Acquire()->store().RetainedTombstoneCount() == 0U);
    paused.released.set_value();
    const auto reply = apply.get();
    test::RequireReply(reply == "+applied\r\n", reply, "applied");
    const auto result = backup.get();
    follower.catalog->SetBackupHookForTests(nullptr);
    assert(result.tables.size() == 1U && result.tables.front().revision < collected->position.revision);
    assert(follower.catalog->Require("f")->Acquire()->store().RetainedTombstoneCount() == 1U);
    pair.ExpectSameRevision();

    RestoreBackup(root / "backup", root / "restored");
    CatalogConfig config;
    config.data_dir = root / "restored";
    TableCatalog restored(config);
    assert(restored.Require("f")->Acquire()->store().GetBlock(0, 0).has_value());
}

// Collection and compaction revisions are not stored. After a restart both
// events can arrive again, the collection for a tombstone that is gone.
void TestApplyMaintenanceAgainAfterRestart() {
    Pair pair;
    auto& follower = pair.follower;
    const auto source = pair.primary.catalog->Require("t");
    auto watch = source->SubscribeFeed(FeedOptions{.after = FeedPosition{source->store_id(), 0U}, .replication = true});
    const auto forward = [&] {
        const auto push = feed_test::Next(*watch);
        const auto reply = follower.Apply(*push->protocol_frame);
        test::RequireReply(reply == "+applied\r\n", reply, "applied");
        return push;
    };
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    (void)forward();
    const auto deleted = feed_test::VersionReply(pair.primary.Run("DELETE BLOCK 0 0 FROM t"));
    (void)forward();
    source->Acquire()->store().CheckpointForTests(0, 0);
    const auto collected = forward();
    assert(collected->kind == FeedEntry::Kind::kCollect);
    // The bound drops the tombstone and stays below the collection's revision.
    assert(pair.primary.Run("COMPACT TOMBSTONES t BEFORE " + std::to_string(deleted + 1U)).front() == ':');
    const auto compacted = forward();
    assert(compacted->kind == FeedEntry::Kind::kCompact);
    pair.ExpectSameRevision();

    follower.Restart();
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":" + std::to_string(deleted));
    auto mirror = follower.catalog->Require("f")->SubscribeFeed(FeedOptions{.replication = true});
    for (const auto& push : {collected, compacted}) {
        const auto reply = follower.Apply(*push->protocol_frame);
        test::RequireReply(reply == "+applied\r\n", reply, "applied");
        assert(follower.Apply(*push->protocol_frame) == "+skipped\r\n");
        assert(*feed_test::Next(*mirror)->protocol_frame == *push->protocol_frame);
    }
    pair.ExpectSameRevision();
    assert(follower.catalog->Require("f")->Acquire()->store().RetainedTombstoneCount() == 0U);

    // Of two connections that send one schema push, one applies it.
    assert(pair.primary.Run("ALTER TABLE t ADD COLUMN extra u8 NULL") == "+OK\r\n");
    const auto schema = feed_test::Next(*watch);
    auto second = Greeted(*follower.engine);
    std::latch start(2);
    auto other = std::async(std::launch::async, [&] {
        start.arrive_and_wait();
        return follower.engine->Execute(*second, "APPLY $1\r\n", Parameters{*schema->protocol_frame});
    });
    start.arrive_and_wait();
    auto replies = std::vector{follower.Apply(*schema->protocol_frame), other.get()};
    std::sort(replies.begin(), replies.end());
    assert((replies == std::vector<std::string>{"+applied\r\n", "+skipped\r\n"}));
    assert(*feed_test::Next(*mirror)->protocol_frame == *schema->protocol_frame);
    pair.ExpectSameRevision();
}

void TestFollowerTable() {
    Pair pair;
    auto& follower = pair.follower;
    const auto describe = follower.Run("DESCRIBE f");
    assert(DescribeField(describe, "epoch") == pair.epoch);
    assert(DescribeField(describe, "revision") == ":0");
    assert(describe.find("$8\r\nfollower\r\n#t\r\n") != std::string::npos);
    assert(pair.primary.Run("DESCRIBE t").find("follower") == std::string::npos);

    ExpectError(follower.Run("SET BLOCK 0 0 IN f n = 1"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("SET BLOCK 0 0 IN f n = n + 1 IF n = 0"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("DELETE BLOCK 0 0 FROM f"), "INVALID_ARGUMENT reason=follower ");
    {
        const auto table = follower.catalog->Require("f");
        const auto lease = table->Acquire();
        assert(lease);
        bool refused = false;
        try {
            lease->store().SetBlock(0, 0, {ColumnAssignment{.column = "n", .value = std::uint64_t{1U}}});
        } catch (const std::invalid_argument& error) {
            refused = std::string_view(error.what()) == "a follower takes its revisions only through APPLY";
        }
        assert(refused && lease->store().CompletedRevision() == 0U);
    }
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    const auto form = Form(pair.primary.Run("GET CHUNK 0 0 FROM t"));
    ExpectError(follower.Run("SET CHUNK 0 0 IN f $1", Parameters{form}), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("SET CHUNKS IN f (0 0 $1)", Parameters{form}), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("SET AREA 0 0 TO 0 0 IN f n = 1"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("DELETE BLOCKS 0 0 TO 1 1 FROM f"), "INVALID_ARGUMENT reason=follower ");
    assert(follower.Run("BEGIN") == "+OK\r\n");
    ExpectError(follower.Run("SET AREA 0 0 TO 0 0 IN f n = 1"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("SET BLOCK 0 0 IN f n = 1"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("DELETE BLOCK 0 0 FROM f"), "INVALID_ARGUMENT reason=follower ");
    assert(follower.Run("ROLLBACK") == "+OK\r\n");
    ExpectError(follower.Run("ALTER TABLE f ADD COLUMN extra u8 NULL"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("ALTER TABLE f ADD CHECK (n < 9)"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("COMPACT TOMBSTONES f BEFORE 1"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("CREATE SLOT 's' ON f"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("MIGRATE 'm1' ALTER TABLE f ADD COLUMN extra u8 NULL"), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("MIGRATE 'unit_alter' DROP SLOT IF EXISTS 'absent' ON f; ALTER TABLE f ADD COLUMN extra u8 NULL"),
        "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("MIGRATE 'unit_slot' DROP SLOT IF EXISTS 'absent' ON f; CREATE SLOT 's' ON f"),
        "INVALID_ARGUMENT reason=follower ");
    assert(follower.Run("SHOW MIGRATIONS") == "*0\r\n");
    // Local options and reads stay.
    assert(follower.Run("ALTER TABLE f SET checkpoint_updates = 100") == "+OK\r\n");
    assert(follower.Run("GET CHUNK 0 0 FROM f") == "_\r\n");
    assert(follower.Run("DESCRIBE f").find("$8\r\nfollower\r\n#t\r\n") != std::string::npos);

    // One table of an epoch per data directory, and a valid epoch.
    ExpectError(follower.Run(std::string("CREATE TABLE g ") + kColumns + " WITH follower = '" + pair.epoch + "'"),
        "INVALID_ARGUMENT reason=epoch_in_use ");
    ExpectError(follower.Run(std::string("CREATE TABLE g ") + kColumns + " WITH follower = 'abc'"), "INVALID_ARGUMENT ");
    ExpectError(follower.Run(std::string("CREATE TABLE g ") + kColumns + " WITH follower = '" +
        std::string(32U, '0') + "'"), "INVALID_ARGUMENT ");
    ExpectError(follower.Run("ALTER TABLE f SET follower = '" + pair.epoch + "'"), "INVALID_ARGUMENT ");
    ExpectError(pair.primary.Run(std::string("CREATE TABLE g ") + kColumns + " WITH follower = '" + pair.epoch + "'"),
        "INVALID_ARGUMENT reason=epoch_in_use ");
    // The follower opens as a follower again.
    follower.Restart();
    ExpectError(follower.Run("SET BLOCK 0 0 IN f n = 1"), "INVALID_ARGUMENT reason=follower ");
    assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") == pair.epoch);
}

void TestFollowerRequiresFeedSlots() {
    Server server("chunkdb-apply-feature");
    server.Close();
    auto manifest = ReadDataDirManifest(server.dir.path());
    assert(manifest);
    manifest->features.incompat &= ~(kFeatureFeedSlots | kFeatureSlotFilters);
    SaveBytes(DataDirManifestPath(server.dir.path()), SerializeDataDirManifest(*manifest));
    server.Open();
    const auto create = std::string("CREATE TABLE f ") + kColumns + " WITH follower = '" + std::string(32U, 'a') + "'";
    const auto refused = server.Run(create);
    ExpectError(refused, "INVALID_ARGUMENT reason=feature_disabled feature=feed_slots ");
    assert(refused.find("ENABLE FEATURE 'feed_slots'") != std::string::npos);
    assert(!std::filesystem::exists(server.dir.path() / "tables" / "f"));
    assert(server.Run("ENABLE FEATURE 'feed_slots'") == "+OK\r\n");
    assert(server.Run(create) == "+OK\r\n");
}

void TestFencedFollowerReservesEpoch() {
    Server server("chunkdb-apply-fenced");
    const auto option = " WITH follower = '" + std::string(32U, 'a') + "'";
    {
        ScopedEnv sync("CHUNKDB_FAILPOINT_TABLE_CREATE_SYNC_FAIL_ONCE", "1");
        ScopedEnv undo("CHUNKDB_FAILPOINT_TABLE_CREATE_UNDO_FAIL_ONCE", "1");
        ExpectError(server.Run(std::string("CREATE TABLE f ") + kColumns + option), "INTERNAL ");
    }
    assert(server.catalog->Fence("f"));
    const auto duplicate = std::string("CREATE TABLE g ") + kColumns + option;
    ExpectError(server.Run(duplicate), "INVALID_ARGUMENT reason=epoch_in_use ");
    assert(server.Run("RECOVER TABLE f") == "+OK\r\n");
    ExpectError(server.Run(duplicate), "INVALID_ARGUMENT reason=epoch_in_use ");
    assert(server.Run("DROP TABLE f") == "+OK\r\n");
    assert(server.Run(duplicate) == "+OK\r\n");
}

void TestDuplicateEpochRefusesStartup() {
    Pair pair;
    pair.follower.Close();
    const auto tables = pair.follower.dir.path() / "tables";
    // Keep the directory's owner scope while duplicating the epoch.
    std::filesystem::copy(tables / "f", tables / "g", std::filesystem::copy_options::recursive);
    bool refused = false;
    try {
        pair.follower.Open();
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find("duplicate table epoch") != std::string_view::npos;
    }
    assert(refused);
}

void TestApplyForms() {
    Pair pair;
    assert(pair.follower.Run("ENABLE FEATURE 'secondary_indexes'") == "+OK\r\n");
    assert(pair.follower.Run("CREATE INDEX by_n ON f (n)") == "+OK\r\n");
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1, s = 'a'").front() == ':');
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameRevision();
    // A push the follower holds is skipped.
    assert(pair.ApplyForms({{0, 0}}) == "+skipped\r\n");

    // A transaction over two chunks commits at one revision.
    assert(pair.primary.Run("BEGIN") == "+OK\r\n");
    assert(pair.primary.Run("SET BLOCK 1 1 IN t n = 2") == "_\r\n");
    assert(pair.primary.Run("SET BLOCK 2 0 IN t n = 3, s = 'bc'") == "_\r\n");
    assert(!StartsWith(pair.primary.Run("COMMIT"), "-ERR"));
    assert(pair.ApplyForms({{0, 0}, {1, 0}}) == "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameChunk(1, 0);
    pair.ExpectSameRevision();

    // A commit that leaves a chunk empty: its form, and null for a deletion.
    assert(pair.primary.Run("DELETE BLOCK 2 0 FROM t").front() == ':');
    assert(pair.ApplyForms({{1, 0}}) == "+applied\r\n");
    pair.ExpectSameChunk(1, 0);
    assert(pair.primary.Run("SET BLOCK 3 1 IN t n = 4").front() == ':');
    assert(pair.ApplyForms({{1, 0}}) == "+applied\r\n");
    assert(pair.primary.Run("DELETE BLOCK 3 1 FROM t").front() == ':');
    const auto empty = Form(pair.primary.Run("GET CHUNK 1 0 FROM t"));
    assert(pair.follower.Apply(CommitPush(pair.epoch, FormVersion(empty), FormTime(empty), std::nullopt, FormSchema(empty),
        {FormChunk(1, 0, FormVersion(empty), std::nullopt)})) == "+applied\r\n");
    pair.ExpectSameChunk(1, 0);
    pair.ExpectSameRevision();
    auto lease = pair.follower.catalog->Require("f")->Acquire();
    assert(lease);
    auto& store = lease->store();
    store.CheckpointForTests(0, 0);
    const auto root = pair.follower.dir.path() / "tables" / "f";
    const auto manifest = ReadStoreManifest(root);
    assert(manifest && manifest->indexes.size() == 1U);
    const auto& definition = manifest->indexes.front();
    SecondaryIndex layers(TableIndexDirectory(root, manifest->store_id, definition.id), store.geometry().layout(), 0U,
        TableIndexIdentity(*manifest, definition), true);
    const IndexChunkSource source{
        .for_each = [&](const auto& visit) {
            visit({0, 0}, store.ReadChunkState({0, 0}).version, true);
            visit({1, 0}, store.ReadChunkState({1, 0}).version, false);
        },
        .read = [&](const auto& coord) { return store.ReadChunkState(coord); },
        .retain_empty_revisions = true,
    };
    const auto report = layers.Open(source);
    assert(report.rebuilt.empty() && report.recomputed == 0U);
    assert(layers.Verify(source).empty());
    std::vector<std::uint8_t> keys;
    layers.ForEach([&](const IndexEntry& entry) {
        assert(entry.key.size() == 1U);
        keys.push_back(entry.key.front());
        return true;
    });
    assert((keys == std::vector<std::uint8_t>{1U, 2U}));

}

// A follower keeps the write tag of the source's commit, for one chunk, for
// several and for a transaction of several tables, and sends it on.
void TestApplyTags() {
    Server primary("chunkdb-apply-tags-primary");
    Server follower("chunkdb-apply-tags-follower");
    for (const std::string name : {"cells", "jobs"}) {
        assert(primary.Run("CREATE TABLE " + name + " " + kColumns) == "+OK\r\n");
        const auto epoch = StoreIdHex(primary.catalog->Require(name)->store_id());
        assert(follower.Run("CREATE TABLE " + name + " " + kColumns + " WITH follower = '" + epoch + "'") == "+OK\r\n");
    }
    auto source_cells = WatchMirror(primary, "cells");
    auto mirror_cells = WatchMirror(follower, "cells");
    auto source_jobs = WatchMirror(primary, "jobs");
    auto mirror_jobs = WatchMirror(follower, "jobs");
    const auto run = [&](const std::string& statement, std::string_view expected, const Parameters& parameters = {}) {
        const auto reply = primary.Run(statement, parameters);
        test::RequireReply(reply.starts_with(expected), reply, std::string(expected));
    };
    int value = 0;
    for (const auto& tag : {std::string("one"), std::string(), std::string("\0\r\n", 3U)}) {
        run("SET BLOCK 0 0 IN cells n = " + std::to_string(++value) + " TAG $1", ":", {tag});
        ForwardMirrorCommit(follower, source_cells, mirror_cells, true);
    }
    run("BEGIN TAG $1", "+OK", {"many"});
    run("SET BLOCK 0 0 IN cells n = 7", "_");
    run("SET BLOCK 2 0 IN cells n = 8", "_");
    run("COMMIT", ":");
    ForwardMirrorCommit(follower, source_cells, mirror_cells, false, 2U);
    run("BEGIN TAG $1", "+OK", {"both"});
    run("SET BLOCK 0 0 IN cells n = 9", "_");
    run("SET BLOCK 0 0 IN jobs n = 9", "_");
    run("COMMIT", "%2");
    ForwardMirrorTransaction(follower, {{&source_cells, &mirror_cells}, {&source_jobs, &mirror_jobs}}, {"cells", "jobs"});

    // The tag comes from the push, never from the connection that sends APPLY.
    {
        SessionState relay;
        assert(follower.engine->Execute(relay, "HELLO 3 WITH default_tag=x'41'\r\n").front() == '%');
        run("SET BLOCK 0 0 IN jobs n = 10", ":");
        const auto source = feed_test::Next(*source_jobs.replication->watch);
        assert(!ReadReplicationPush(DecodeReplicationValue(*source->protocol_frame), 2U, "jobs").tag);
        assert(follower.engine->Execute(relay, "APPLY $1\r\n", Parameters{*source->protocol_frame}) == "+applied\r\n");
        const auto mirror = feed_test::Next(*mirror_jobs.replication->watch);
        assert(!ReadReplicationPush(DecodeReplicationValue(*mirror->protocol_frame), 2U, "jobs").tag);
    }

    // The WAL frames keep the tag.
    run("SET BLOCK 0 0 IN jobs n = 11 TAG $1", ":", {"kept"});
    const auto tagged = feed_test::Next(*source_jobs.replication->watch);
    assert(ReadReplicationPush(DecodeReplicationValue(*tagged->protocol_frame), 2U, "jobs").tag == "kept");
    assert(follower.Apply(*tagged->protocol_frame) == "+applied\r\n");
    mirror_cells = {};
    mirror_jobs = {};
    follower.Restart();
    assert(follower.Apply(*tagged->protocol_frame) == "+skipped\r\n");
    assert(follower.Run("GET BLOCK 0 0 FROM jobs") == primary.Run("GET BLOCK 0 0 FROM jobs"));
    const auto next = std::stoull(DescribeField(follower.Run("DESCRIBE jobs"), "revision").substr(1U)) + 1U;
    const auto epoch = StoreIdHex(follower.catalog->Require("jobs")->store_id());
    ExpectError(follower.Apply(CommitPush(epoch, next, 1U, std::nullopt, 1U, {FormChunk(1, 0, next, std::nullopt)},
        std::nullopt, {}, std::string(257U, 'x'))), "INVALID_ARGUMENT ");
    std::ostringstream findings;
    follower.Close();
    assert(VerifyDataDirectory(follower.dir.path(), findings).errors == 0U);
}

// A tagged push needs the feature that owns tags in the follower's WAL.
void TestApplyTagRequiresFeature() {
    Server follower("chunkdb-apply-tag-feature");
    follower.Close();
    auto manifest = ReadDataDirManifest(follower.dir.path());
    assert(manifest);
    manifest->features.incompat &= ~kFeatureWriteTags;
    SaveBytes(DataDirManifestPath(follower.dir.path()), SerializeDataDirManifest(*manifest));
    follower.Open();
    const std::string epoch(32U, 'a');
    assert(follower.Run(std::string("CREATE TABLE f ") + kColumns + " WITH follower = '" + epoch + "'") == "+OK\r\n");
    const auto push = [&](const std::optional<std::string>& tag) {
        return CommitPush(epoch, 1U, 1U, std::nullopt, 1U, {RowsChunk(0, 0, 1U, {Row{0, 0,
            std::vector<std::optional<std::string>>{U64Parameter(1U), std::nullopt}}})}, std::nullopt, {}, tag);
    };
    ExpectError(follower.Apply(push("tag")), "INVALID_ARGUMENT reason=feature_disabled feature=write_tags ");
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":0");
    assert(follower.Run("ENABLE FEATURE 'write_tags'") == "+OK\r\n");
    assert(follower.Apply(push("tag")) == "+applied\r\n");
}

void TestApplyTxnTables() {
    Pair pair;
    const auto push = [&](std::uint64_t revision, const std::optional<std::string>& tables) {
        return CommitPush(pair.epoch, revision, 1U, std::nullopt, 1U,
            {RowsChunk(0, 0, revision, {Row{0, 0, std::vector<std::optional<std::string>>{
                U64Parameter(revision), std::nullopt}}})}, tables);
    };
    auto& follower = pair.follower;
    assert(follower.Apply(push(1U, std::nullopt)) == "+applied\r\n");
    assert(follower.Apply(push(2U, Null())) == "+applied\r\n");
    assert(follower.Apply(push(3U, "*1\r\n" + Bulk("f"))) == "+applied\r\n");
    const auto before = follower.Run("GET CHUNK 0 0 FROM f");
    const auto another_table = push(4U, "*1\r\n" + Bulk("g"));
    constexpr std::string_view wrong_tables = "INVALID_ARGUMENT reason=invalid_argument APPLY requires txn_tables";
    ExpectError(follower.Apply(another_table), wrong_tables);
    for (const auto& tables : {std::string("*0\r\n"), "*2\r\n" + Bulk("f") + Bulk("g"), Int(1), "*1\r\n" + Null()})
        ExpectError(follower.Apply(push(4U, tables)), wrong_tables);
    assert(follower.Run("GET CHUNK 0 0 FROM f") == before);
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":3");
    assert(follower.Run("ALTER TABLE f RENAME TO g") == "+OK\r\n");
    assert(follower.Apply(another_table) == "+applied\r\n");
    assert(DescribeField(follower.Run("DESCRIBE g"), "revision") == ":4");
}

void TestReplicationWatchOnFollower() {
    Pair pair;
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    const auto first = FormVersion(Form(pair.follower.Run("GET CHUNK 0 0 FROM f")));

    auto watcher = Greeted(*pair.follower.engine);
    const auto reply = pair.follower.engine->Execute(*watcher,
        "WATCH f REPLICATION AFTER " + pair.epoch + " " + std::to_string(first) + "\r\n");
    assert(reply.starts_with("%2\r\n") && watcher->watch);
    pair.ExpectSameRevision();

    assert(pair.primary.Run("SET BLOCK 1 0 IN t n = 2").front() == ':');
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    const auto next = watcher->watch->Next(std::chrono::seconds(5));
    assert(next && next->kind == FeedEntry::Kind::kReplication && next->protocol_frame);
    const auto push = DecodeReplicationValue(*next->protocol_frame);
    assert(push.type == '>' && push.items.size() == 10U && push.items[0].text == "replication");
    assert(push.items[2].unsigned_value == first + 1U && push.items[9].type == '_');
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameRevision();
}

void TestFollowerRevisionCeiling() {
    Pair pair;
    auto& follower = pair.follower;
    follower.Close();
    const auto clock = follower.dir.path() / "tables" / "f" / "chunkdb.version";
    SaveBytes(clock, SerializeVersionClockRecord(UINT64_MAX));
    follower.Open();
    const auto push = [&](std::uint64_t revision) {
        return CommitPush(pair.epoch, revision, 1U, std::nullopt, 1U,
            {RowsChunk(0, 0, revision, {Row{0, 0, std::vector<std::optional<std::string>>{
                U64Parameter(7U), std::nullopt}}})});
    };
    constexpr std::string_view exhausted = "INVALID_ARGUMENT reason=invalid_argument the push's revision is out of range";
    ExpectError(follower.Apply(push(UINT64_MAX)), exhausted);
    {
        const auto table = follower.catalog->Require("f");
        assert(!std::filesystem::exists(ChunkWalPath(clock.parent_path(), table->geometry(), {0, 0})));
    }
    assert(follower.Run("GET CHUNK 0 0 FROM f") == "_\r\n");
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":0");
    assert(follower.Apply(push(UINT64_MAX - 1U)) == "+applied\r\n");
    ExpectError(follower.Apply(ProgressPush(pair.epoch, UINT64_MAX)), exhausted);
    follower.Restart();
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == "(" + std::to_string(UINT64_MAX - 1U));
    assert(FormVersion(Form(follower.Run("GET CHUNK 0 0 FROM f"))) == UINT64_MAX - 1U);
}

void TestFollowerAfterNameMoves() {
    Pair pair;
    auto& follower = pair.follower;
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    const auto revision = DescribeField(follower.Run("DESCRIBE f"), "revision");
    const auto chunk = follower.Run("GET CHUNK 0 0 FROM f");
    assert(follower.Run(std::string("CREATE TABLE ordinary ") + kColumns) == "+OK\r\n");
    assert(follower.Run("SET BLOCK 0 0 IN ordinary n = 9").front() == ':');
    const auto local_token = FormVersion(Form(follower.Run("GET CHUNK 0 0 FROM ordinary")));
    assert(follower.Run("SWAP TABLES f, ordinary") == "+OK\r\n");
    assert(follower.Run("GET CHUNK 0 0 FROM ordinary") == chunk);
    const auto floor = FormVersion(Form(follower.Run("GET CHUNK 0 0 FROM f")));
    assert(floor > local_token && floor > FormVersion(Form(chunk)));
    assert(follower.Run("ALTER TABLE ordinary RENAME TO moved") == "+OK\r\n");
    follower.Restart();
    assert(follower.Run("GET CHUNK 0 0 FROM moved") == chunk);
    assert(DescribeField(follower.Run("DESCRIBE moved"), "revision") == revision);

    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 2").front() == ':');
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    assert(follower.Run("GET CHUNK 0 0 FROM moved") == pair.primary.Run("GET CHUNK 0 0 FROM t"));
}

void TestApplyRows() {
    Pair pair;
    // SET BLOCK: the full row, each value in its parameter encoding.
    assert(pair.primary.Run("SET BLOCK 1 1 IN t n = 7, s = 'ab'").front() == ':');
    auto form = Form(pair.primary.Run("GET CHUNK 0 0 FROM t"));
    assert(pair.follower.Apply(CommitPush(pair.epoch, FormVersion(form), FormTime(form), std::string("writer"), FormSchema(form),
        {RowsChunk(0, 0, FormVersion(form), {Row{1, 1, std::vector<std::optional<std::string>>{U64Parameter(7), "ab"}}})})) ==
        "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameRevision();
    // A NULL value, then a deletion.
    assert(pair.primary.Run("SET BLOCK 0 1 IN t n = 5").front() == ':');
    form = Form(pair.primary.Run("GET CHUNK 0 0 FROM t"));
    assert(pair.follower.Apply(CommitPush(pair.epoch, FormVersion(form), FormTime(form), std::nullopt, FormSchema(form),
        {RowsChunk(0, 0, FormVersion(form), {Row{0, 1, std::vector<std::optional<std::string>>{U64Parameter(5), std::nullopt}}})})) ==
        "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
    assert(pair.primary.Run("DELETE BLOCK 1 1 FROM t").front() == ':');
    form = Form(pair.primary.Run("GET CHUNK 0 0 FROM t"));
    assert(pair.follower.Apply(CommitPush(pair.epoch, FormVersion(form), FormTime(form), std::nullopt, FormSchema(form),
        {RowsChunk(0, 0, FormVersion(form), {Row{1, 1, std::nullopt}})})) == "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameRevision();
    // A row of the wrong length or a block of another chunk changes nothing.
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 9").front() == ':');
    form = Form(pair.primary.Run("GET CHUNK 0 0 FROM t"));
    const auto version = FormVersion(form);
    ExpectError(pair.follower.Apply(CommitPush(pair.epoch, version, FormTime(form), std::nullopt, FormSchema(form),
        {RowsChunk(0, 0, version, {Row{0, 0, std::vector<std::optional<std::string>>{U64Parameter(9)}}})})),
        "INVALID_ARGUMENT reason=apply ");
    ExpectError(pair.follower.Apply(CommitPush(pair.epoch, version, FormTime(form), std::nullopt, FormSchema(form),
        {RowsChunk(0, 0, version, {Row{2, 0, std::vector<std::optional<std::string>>{U64Parameter(9), std::nullopt}}})})),
        "INVALID_ARGUMENT reason=apply ");
    assert(DescribeField(pair.follower.Run("DESCRIBE f"), "revision") != ":" + std::to_string(version));
}

void TestApplyCommitTimeAndExpiry() {
    Server follower("chunkdb-apply-expiry");
    const std::string epoch(32U, '1');
    assert(follower.Run("CREATE TABLE f (v u8, at u64 DEFAULT COMMIT_TIME, until u64) CHUNK 2 x 2 "
        "WITH follower = '" + epoch + "', expire_column = until") == "+OK\r\n");
    const auto describe = follower.Run("DESCRIBE f");
    assert(describe.find("$7\r\noptions\r\n%10\r\n") != std::string::npos);
    assert(DescribeField(describe, "follower") == "#t");
    assert(DescribeField(describe, "expire_column") == "until");
    assert(follower.Run("ALTER TABLE f SET max_disk_bytes = 1073741824") == "+OK\r\n");
    const auto with_disk_limit = follower.Run("DESCRIBE f");
    assert(with_disk_limit.find("$7\r\noptions\r\n%11\r\n") != std::string::npos);
    assert(with_disk_limit.find("$8\r\nfollower\r\n#t\r\n$13\r\nexpire_column\r\n$5\r\nuntil\r\n"
        "$14\r\nmax_disk_bytes\r\n:1073741824\r\n") != std::string::npos);

    // A stored zero can come from a block that predates DEFAULT COMMIT_TIME.
    const std::vector<std::optional<std::string>> after{U64Parameter(7), U64Parameter(0), U64Parameter(1)};
    assert(follower.Apply(CommitPush(epoch, 1U, 10U, std::nullopt, 1U,
        {RowsChunk(0, 0, 1U, {Row{0, 0, after}})})) == "+applied\r\n");
    assert(FormTime(Form(follower.Run("GET CHUNK 0 0 FROM f"))) == 10U);
    const std::string get = "GET BLOCK 0 0 FROM f COLUMNS at";
    assert(follower.Run(get) == "*1\r\n:0\r\n");

    ExpiryTestAccess::RunSweep(*follower.catalog, "f");
    assert(follower.Run(get) == "*1\r\n:0\r\n");
    assert(follower.Run("SHOW METRICS").find("chunkdb_expiry_lag_seconds") == std::string::npos);
    assert(follower.Apply(CommitPush(epoch, 2U, 20U, std::string("@expire"), 1U,
        {RowsChunk(0, 0, 2U, {Row{0, 0, std::nullopt}})})) == "+applied\r\n");
    assert(follower.Run(get) == "_\r\n");
}

void TestApplyRefusals() {
    Pair pair;
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    const auto form = Form(pair.primary.Run("GET CHUNK 0 0 FROM t"));
    const auto version = FormVersion(form), time = FormTime(form), schema = FormSchema(form);
    auto& follower = pair.follower;
    ExpectError(follower.Apply(CommitPush(std::string(32U, 'a'), version, time, std::nullopt, schema,
        {FormChunk(0, 0, version, form)})), "NO_TABLE ");
    ExpectError(follower.Apply(CommitPush(pair.epoch, version + 1U, time, std::nullopt, schema,
        {FormChunk(0, 0, version, form)})), "INVALID_ARGUMENT reason=apply ");
    ExpectError(follower.Apply(CommitPush(pair.epoch, version + 1U, time, std::nullopt, schema,
        {FormChunk(0, 0, version + 1U, form)})), "INVALID_ARGUMENT reason=apply ");
    ExpectError(follower.Apply(CommitPush(pair.epoch, version, time, std::nullopt, schema + 1U,
        {FormChunk(0, 0, version, form)})), "SCHEMA_MISMATCH ");
    ExpectError(follower.Apply("not a push"), "INVALID_ARGUMENT ");
    ExpectError(follower.Apply(ProgressPush(pair.epoch, version) + "_\r\n"), "INVALID_ARGUMENT ");
    ExpectError(follower.Apply(">5\r\n" + Bulk("resync") + Bulk(pair.epoch) + Int(1) + Null() + Null()), "INVALID_ARGUMENT ");
    ExpectError(follower.Apply(">2\r\n" + Bulk("schema") + "%0\r\n"), "INVALID_ARGUMENT ");
    ExpectError(follower.Run("APPLY $1", Parameters{std::nullopt}), "INVALID_ARGUMENT ");
    ExpectError(follower.Run("APPLY 1"), "SYNTAX ");
    // The primary's own table is not a follower.
    ExpectError(pair.primary.Apply(CommitPush(pair.epoch, version + 1U, time, std::nullopt, schema,
        {FormChunk(0, 0, version + 1U, form)})), "INVALID_ARGUMENT reason=not_follower ");
    assert(follower.Run("BEGIN") == "+OK\r\n");
    ExpectError(follower.Apply(ProgressPush(pair.epoch, version)), "INVALID_ARGUMENT ");
    assert(follower.Run("ROLLBACK") == "+OK\r\n");
    // Nothing was applied.
    assert(follower.Run("GET CHUNK 0 0 FROM f") == "_\r\n");
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":0");
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
}

// Progress raises the revision in memory; a restart keeps the last applied
// commit, and the next commit applies at its own revision.
void TestProgressAndRestart() {
    Pair pair;
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    const auto applied = DescribeField(pair.follower.Run("DESCRIBE f"), "revision");
    const auto last = std::stoull(applied.substr(1U));
    assert(pair.follower.Apply(ProgressPush(pair.epoch, last + 1000U)) == "+applied\r\n");
    assert(DescribeField(pair.follower.Run("DESCRIBE f"), "revision") == ":" + std::to_string(last + 1000U));
    assert(pair.follower.Apply(ProgressPush(pair.epoch, last + 10U)) == "+skipped\r\n");
    pair.follower.Restart();
    assert(DescribeField(pair.follower.Run("DESCRIBE f"), "revision") == applied);
    pair.ExpectSameChunk(0, 0);
    assert(pair.ApplyForms({{0, 0}}) == "+skipped\r\n");
    assert(pair.primary.Run("SET BLOCK 1 0 IN t n = 2").front() == ':');
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameRevision();
    pair.follower.Restart();
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameRevision();
}

void TestApplyDiskLimitAndFence() {
    Pair pair;
    auto& follower = pair.follower;
    assert(follower.Run("ALTER TABLE f SET max_disk_bytes = 1") == "+OK\r\n");
    follower.catalog->SampleDisk();
    const auto describe = follower.Run("DESCRIBE f");
    assert(describe.find("$7\r\noptions\r\n%10\r\n") != std::string::npos);
    assert(describe.find("$8\r\nfollower\r\n#t\r\n$14\r\nmax_disk_bytes\r\n:1\r\n") != std::string::npos);

    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    const auto revision = FormVersion(Form(pair.primary.Run("GET CHUNK 0 0 FROM t")));
    const auto refused = "DISK_FULL reason=max_disk_bytes table=f ";
    ExpectError(pair.ApplyForms({{0, 0}}), refused);
    ExpectError(follower.Apply(ProgressPush(pair.epoch, revision)), refused);
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":0");
    assert(follower.Run("GET CHUNK 0 0 FROM f") == "_\r\n");
    assert(follower.Apply(ProgressPush(pair.epoch, 0U)) == "+skipped\r\n");

    assert(follower.Run("ALTER TABLE f SET max_disk_bytes = 0") == "+OK\r\n");
    follower.catalog->SampleDisk();
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    pair.ExpectSameChunk(0, 0);
    {
        ScopedEnv fail("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE", "1");
        ExpectError(follower.Run("FLUSH WAL"), "OUTCOME_UNKNOWN stage=barrier_sync table=f ");
    }
    assert(follower.catalog->Fence("f"));
    ExpectError(follower.Apply(ProgressPush(pair.epoch, revision + 1U)), "INTERNAL ");
    const auto table = follower.catalog->Find("f");
    assert(table);
    const auto lease = table->Acquire();
    assert(lease && lease->store().CompletedRevision() == revision);
}

void TestFollowerRefusalBeforeDiskAdmission() {
    Pair pair;
    auto& follower = pair.follower;
    follower.min_free_disk_bytes = 1U;
    follower.Restart();
    assert(follower.Run(std::string("CREATE TABLE local ") + kColumns) == "+OK\r\n");
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 1").front() == ':');
    const auto form = Form(pair.primary.Run("GET CHUNK 0 0 FROM t"));
    follower.catalog->SetDiskSpaceProbeForTests([](const std::filesystem::path&) {
        return std::optional<std::uint64_t>(0U);
    });
    follower.catalog->SampleDisk();
    ExpectError(follower.Run("SET BLOCK 0 0 IN local n = 1"), "DISK_FULL reason=min_free_disk ");
    for (const auto* statement : {"SET BLOCK 0 0 IN f n = 1", "DELETE BLOCK 0 0 FROM f",
             "SET BLOCK 0 0 IN f n = n + 1 IF n = 0", "DELETE BLOCK 0 0 FROM f IF n = 0",
             "SET CHUNK 0 0 IN f BLOCKS (SET 0 0 n = 1)"})
        ExpectError(follower.Run(statement), "INVALID_ARGUMENT reason=follower ");
    ExpectError(follower.Run("SET CHUNK 0 0 IN f $1", {form}), "INVALID_ARGUMENT reason=follower ");
    ExpectError(pair.ApplyForms({{0, 0}}), "DISK_FULL reason=min_free_disk ");
    assert(follower.Run("GET CHUNK 0 0 FROM f") == "_\r\n");
}

void TestDecoder() {
    const auto value = DecodeReplicationValue(">2\r\n$4\r\nkind\r\n*3\r\n:-5\r\n(18446744073709551615\r\n_\r\n");
    assert(value.type == '>' && value.items.size() == 2U && value.items[0].text == "kind");
    assert(value.items[1].items[0].integer == -5 && value.items[1].items[0].negative);
    assert(value.items[1].items[1].unsigned_value == UINT64_MAX);
    for (const std::string bad : {"", "*1\r\n", "$5\r\nab\r\n", "*99999999999\r\n", ":x\r\n", "_\r\nmore", "%1\r\n",
             ":99999999999999999999\r\n", "$-1\r\n", "*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n*1\r\n_\r\n"}) {
        bool refused = false;
        try {
            (void)DecodeReplicationValue(bad);
        } catch (const std::invalid_argument&) {
            refused = true;
        }
        assert(refused);
    }
    assert(DecodeReplicationValue("*3\r\n_\r\n_\r\n_\r\n", 8U, 4U).items.size() == 3U);
    bool over = false;
    try {
        (void)DecodeReplicationValue("*3\r\n_\r\n_\r\n_\r\n", 8U, 3U);
    } catch (const std::invalid_argument&) {
        over = true;
    }
    assert(over);
    const Parameters frames{"*1\r\n_\r\n", "*1\r\n_\r\n"};
    assert(DecodeReplicationFrames(frames, 14U, 4U).size() == 2U);
    for (const auto& [bytes, count] : {std::pair{13U, 4U}, std::pair{14U, 3U}}) {
        bool refused = false;
        try {
            (void)DecodeReplicationFrames(frames, bytes, count);
        } catch (const std::invalid_argument&) {
            refused = true;
        }
        assert(refused);
    }
    assert(ParseEpochHex(std::string(32U, 'F')).has_value());
    assert(!ParseEpochHex(std::string(31U, 'f')).has_value());
    assert(!ParseEpochHex(std::string(32U, 'g')).has_value());
}

// The follower flag is fixed when the table opens: DDL that a reopen (ALTER
// TABLE SET) holds up is still refused, and DESCRIBE keeps `follower`.
void TestDdlRacingReopen() {
    Pair pair;
    auto& engine = *pair.follower.engine;
    std::atomic<bool> done{false};
    std::thread reopen([&] {
        auto session = Greeted(engine);
        for (int i = 0; i < 40; ++i)
            assert(engine.Execute(*session, "ALTER TABLE f SET checkpoint_updates = " + std::to_string(100 + i) + "\r\n") ==
                "+OK\r\n");
        done = true;
    });
    std::thread describe([&] {
        auto session = Greeted(engine);
        while (!done) assert(engine.Execute(*session, "DESCRIBE f\r\n").find("$8\r\nfollower\r\n#t\r\n") != std::string::npos);
    });
    auto session = Greeted(engine);
    for (int i = 0; !done || i < 10; ++i) {
        for (const char* line : {"ALTER TABLE f ADD COLUMN extra u8 NULL\r\n", "ALTER TABLE f ADD CHECK (n < 9)\r\n",
                 "ALTER TABLE f ADD CHUNK COLUMN meta u8 NULL\r\n", "ALTER TABLE f RENAME COLUMN n TO m\r\n",
                 "CREATE SLOT 's' ON f\r\n", "COMPACT TOMBSTONES f BEFORE 1\r\n",
                 "MIGRATE 'race' ALTER TABLE f ADD COLUMN extra u8 NULL\r\n"})
            ExpectError(engine.Execute(*session, line), "INVALID_ARGUMENT reason=follower ");
    }
    reopen.join();
    describe.join();
    assert(DescribeField(pair.follower.Run("DESCRIBE f"), "version") == ":1");
}

// A follower's checkpoint keeps an emptied chunk instead of collecting it.
void TestFollowerCheckpoint() {
    Pair pair;
    assert(pair.follower.Run("ALTER TABLE f SET checkpoint_updates = 1") == "+OK\r\n");
    assert(pair.primary.Run("SET BLOCK 2 0 IN t n = 3").front() == ':');
    assert(pair.ApplyForms({{1, 0}}) == "+applied\r\n");
    assert(pair.follower.Run("SHOW TABLE STATS f").find("$14\r\npresent_blocks\r\n:1\r\n") != std::string::npos);
    assert(pair.primary.Run("DELETE BLOCK 2 0 FROM t").front() == ':');
    assert(pair.ApplyForms({{1, 0}}) == "+applied\r\n");
    pair.ExpectSameChunk(1, 0);
    assert(pair.follower.Run("SHOW TABLE STATS f").find("$10\r\ntombstones\r\n:0\r\n") != std::string::npos);
    pair.follower.Restart();
    pair.ExpectSameChunk(1, 0);
    pair.ExpectSameRevision();
    assert(pair.follower.Run("SHOW TABLE STATS f").find("$10\r\ntombstones\r\n:0\r\n") != std::string::npos);
    assert(pair.follower.Run("SHOW TABLE STATS f").find("$14\r\npresent_blocks\r\n:0\r\n") != std::string::npos);
}

// The primary's commit of two chunks, as one push.
std::string TwoChunkCommit(Pair& pair) {
    assert(pair.primary.Run("BEGIN") == "+OK\r\n");
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 4") == "_\r\n");
    assert(pair.primary.Run("SET BLOCK 2 0 IN t n = 5, s = 'x'") == "_\r\n");
    assert(!StartsWith(pair.primary.Run("COMMIT"), "-ERR"));
    std::vector<Chunk> chunks;
    std::string first;
    for (const auto& [cx, cy] : std::vector<std::pair<std::int64_t, std::int64_t>>{{0, 0}, {1, 0}}) {
        const auto form = Form(pair.primary.Run("GET CHUNK " + std::to_string(cx) + " " + std::to_string(cy) + " FROM t"));
        if (first.empty()) first = form;
        chunks.push_back(FormChunk(cx, cy, FormVersion(form), form));
    }
    return CommitPush(pair.epoch, FormVersion(first), FormTime(first), std::string(kPrimaryUser), FormSchema(first), chunks);
}

void ExpectReplayedCommit(const Pair& pair, const std::string& push, bool committed) {
    const auto header = ReadReplicationPushHeader(DecodeReplicationValue(push));
    auto lease = pair.follower.catalog->Require("f")->Acquire();
    assert(lease);
    const auto& store = lease->store();
    for (const ChunkCoord coord : {ChunkCoord{0, 0}, ChunkCoord{1, 0}}) {
        const auto path = ChunkWalPath(store.data_dir(), store.geometry(), coord);
        if (!committed && !std::filesystem::exists(path)) continue;
        std::ifstream input(path, std::ios::binary);
        const auto frame = InspectFirstWalFrameStream(input, std::filesystem::file_size(path), store.geometry(), coord,
            header.epoch, store.features());
        if (committed) {
            assert(frame && frame->revision == header.revision && frame->user && *frame->user == kPrimaryUser);
        } else {
            assert(!frame);
        }
    }
    // Replay a stable WAL after recovery with the same reader that encodes
    // catch-up change pushes. Followers do not create durable slots.
    auto replay = FeedArchiveAccess::Create(store.data_dir(), store.geometry(), header.epoch,
        FeedPosition{header.epoch, 0U}, header.revision, {}, store.features());
    const auto event = replay.Next();
    if (!committed) {
        assert(!event);
        return;
    }
    assert(event && event->kind == FeedEntry::Kind::kChange && event->position.revision == header.revision);
    assert(event->user && *event->user == kPrimaryUser && event->protocol_frame);
    const auto prefix = ">10\r\n" + Bulk("change") + Bulk(pair.epoch) + UInt(header.revision) +
        UInt(event->commit_time_ms) + Bulk(kPrimaryUser);
    assert(event->protocol_frame->starts_with(prefix));
    assert(!replay.Next());
}

void TestAppliedAuthorSurvivesReopen() {
    Pair pair;
    const auto push = TwoChunkCommit(pair);
    assert(pair.follower.Apply(push) == "+applied\r\n");
    pair.follower.Restart();
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameChunk(1, 0);
    ExpectReplayedCommit(pair, push, true);
}

Parameters TwoChunkMembers(const std::string& push) {
    const auto commit = ReadReplicationPush(DecodeReplicationValue(push), 2U, "f");
    assert(commit.chunks.size() == 2U);
    Parameters members;
    for (const auto& chunk : commit.chunks) {
        assert(!chunk.rows);
        members.emplace_back(CommitPush(StoreIdHex(commit.epoch), commit.revision, commit.commit_time_ms,
            commit.user, commit.schema_version, {FormChunk(chunk.coord.x, chunk.coord.y, chunk.version, chunk.form)}, Null()));
    }
    return members;
}

void TestApplyGroup() {
    Pair pair({}, 1U);
    const auto push = TwoChunkCommit(pair);
    auto members = TwoChunkMembers(push);
    const auto commit = ReadReplicationPush(DecodeReplicationValue(push), 2U, "f");
    const auto revision = commit.revision;
    const auto time = commit.commit_time_ms;
    const auto user = commit.user;
    const auto chunk = FormChunk(1, 0, revision, commit.chunks[1].form);
    // Deliver the second chunk as rows alongside the first chunk's form.
    members[1] = CommitPush(pair.epoch, revision, time, user, 1U,
        {RowsChunk(1, 0, revision, {Row{2, 0, std::vector<std::optional<std::string>>{U64Parameter(5U), "x"}}})}, Null());
    auto& follower = pair.follower;
    const auto apply = [&](const Parameters& frames) { return follower.Run("APPLY GROUP $1 $2", frames); };
    auto other = pair.epoch;
    other.front() = other.front() == '1' ? '2' : '1';
    assert(follower.Run(std::string("CREATE TABLE g ") + kColumns + " WITH follower = '" + other + "'") == "+OK\r\n");
    const auto another = CommitPush(other, revision, time, user, 1U, {chunk});
    const auto empty = CommitPush(pair.epoch, revision, time, user, 1U, {});
    const auto tables = "*2\r\n*2\r\n" + Bulk("t") + Bulk(pair.epoch) + "*2\r\n" + Bulk("u") + Bulk(other);
    const auto transaction = CommitPush(pair.epoch, revision, time, user, 1U, {chunk}, tables, 1U);
    // Another transaction id, and a part whose declared partner is missing.
    ExpectError(apply({transaction, CommitPush(other, revision, time, user, 1U, {chunk}, tables, 2U)}),
        "INVALID_ARGUMENT ");
    // One transaction has one tag.
    ExpectError(apply({transaction, CommitPush(other, revision, time, user, 1U, {chunk}, tables, 1U, "tag")}),
        "INVALID_ARGUMENT ");
    ExpectError(follower.Run("APPLY GROUP $1", {transaction}), "INVALID_ARGUMENT reason=group_incomplete ");
    ExpectError(follower.Apply(transaction), "INVALID_ARGUMENT reason=group_required ");
    const auto foreign = "*1\r\n*2\r\n" + Bulk("u") + Bulk(other);
    ExpectError(follower.Apply(CommitPush(pair.epoch, revision, time, user, 1U, {chunk}, foreign, 1U)), "INVALID_ARGUMENT ");
    for (const auto& bad : Parameters{std::nullopt, "bad", *members[1] + Null(), members[0], another, empty,
             transaction, ProgressPush(pair.epoch, revision),
             CommitPush(pair.epoch, revision + 1U, time, user, 1U, {FormChunk(1, 0, revision + 1U, std::nullopt)}),
             CommitPush(pair.epoch, revision, time + 1U, user, 1U, {chunk}),
             CommitPush(pair.epoch, revision, time, std::nullopt, 1U, {chunk}),
             CommitPush(pair.epoch, revision, time, user, 1U, {chunk}, std::nullopt, {}, "tag"),
             CommitPush(pair.epoch, revision, time, user, 2U, {chunk}),
             CommitPush(pair.epoch, revision, time, user, 1U, {chunk}, "*2\r\n" + Bulk("f") + Bulk("g")),
             CommitPush(pair.epoch, revision, time, user, 1U, {FormChunk(1, 0, revision + 1U, std::nullopt)}),
             CommitPush(pair.epoch, revision, time, user, 1U, {RowsChunk(1, 0, revision, {Row{0, 0, std::nullopt}})})}) {
        ExpectError(apply({members[0], bad}), "INVALID_ARGUMENT ");
    }
    ExpectError(follower.Run("APPLY GROUP $1", {ProgressPush(pair.epoch, revision)}), "INVALID_ARGUMENT ");
    ExpectError(follower.Run("APPLY GROUP $1", {CommitPush(pair.epoch, revision, time, user, 2U, {chunk})}),
        "SCHEMA_MISMATCH ");
    ExpectError(pair.primary.Run("APPLY GROUP $1", {push}), "INVALID_ARGUMENT reason=not_follower ");
    assert(follower.Run("BEGIN") == "+OK\r\n");
    ExpectError(apply(members), "INVALID_ARGUMENT ");
    assert(follower.Run("ROLLBACK") == "+OK\r\n");
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":0");
    assert(DescribeField(follower.Run("DESCRIBE g"), "revision") == ":0");

    auto watcher = follower.catalog->Require("f")->SubscribeFeed(FeedOptions{.replication = true});
    {
        ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT", "1");
        ExpectError(apply(members), "INTERNAL ");
    }
    assert(follower.Run("GET CHUNK 0 0 FROM f") == "_\r\n" && follower.Run("GET CHUNK 1 0 FROM f") == "_\r\n");
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":0");
    assert(apply({members[1], members[0]}) == "+applied\r\n");
    const auto event = feed_test::Next(*watcher);
    assert(event->kind == FeedEntry::Kind::kReplication && event->protocol_frame);
    const auto replay = ReadReplicationPush(DecodeReplicationValue(*event->protocol_frame), 2U, "f");
    assert(replay.chunks.size() == 2U && replay.epoch == commit.epoch && replay.revision == revision &&
        replay.commit_time_ms == time && replay.user == user);
    watcher.reset();
    follower.Restart();
    assert(apply(members) == "+skipped\r\n");
    ExpectError(apply({members[0], another}), "INVALID_ARGUMENT ");
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameChunk(1, 0);
    pair.ExpectSameRevision();
    ExpectReplayedCommit(pair, push, true);
}

// The follower after a failed APPLY of TwoChunkCommit: both chunks or
// neither, and sending the push again completes it.
void ExpectWholeOrNothing(Pair& pair, const std::string& push, bool committed, bool group = false) {
    auto& follower = pair.follower;
    const auto resend = [&] {
        return group ? follower.Run("APPLY GROUP $1 $2", TwoChunkMembers(push)) : follower.Apply(push);
    };
    if (committed) {
        pair.ExpectSameChunk(0, 0);
        pair.ExpectSameChunk(1, 0);
        pair.ExpectSameRevision();
        assert(resend() == "+skipped\r\n");
    } else {
        assert(follower.Run("GET CHUNK 0 0 FROM f") == "_\r\n");
        assert(follower.Run("GET CHUNK 1 0 FROM f") == "_\r\n");
        assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":0");
        assert(resend() == "+applied\r\n");
    }
    pair.ExpectSameChunk(0, 0);
    pair.ExpectSameChunk(1, 0);
    pair.ExpectSameRevision();
}

// A follower directory can commit with IDs of its own. APPLY GROUP takes the
// next local transaction, keeps the source's in the frames, and neither side's
// request IDs reach the other.
void TestApplyGroupBesideLocalIds() {
    Server primary("chunkdb-group-ids-primary");
    Server follower("chunkdb-group-ids-follower");
    assert(follower.Run("CREATE TABLE local (n u8) CHUNK 2 x 2") == "+OK\r\n");
    std::vector<std::unique_ptr<FeedSubscription>> watches;
    for (const auto* name : {"a", "b"}) {
        assert(primary.Run(std::string("CREATE TABLE ") + name + " " + kColumns) == "+OK\r\n");
        const auto table = primary.catalog->Require(name);
        assert(follower.Run(std::string("CREATE TABLE ") + name + " " + kColumns + " WITH follower = '" +
            StoreIdHex(table->store_id()) + "'") == "+OK\r\n");
        watches.push_back(table->SubscribeFeed(FeedOptions{.replication = true}));
    }
    const std::string local = "SET BLOCK 0 0 IN local n = n + 1 ID $1";
    assert(follower.Run("SET BLOCK 0 0 IN local n = 1 ID $1", {"shared"}).starts_with(":"));
    const auto before = follower.Run("SHOW COMMIT $1", {"shared"});
    assert(before.starts_with("%3\r\n$3\r\ntxn\r\n:1\r\n"));

    // The source uses the same request ID and the same transaction number.
    assert(primary.Run("BEGIN ID $1", {"shared"}) == "+OK\r\n");
    assert(primary.Run("SET BLOCK 0 0 IN a n = 1") == "_\r\n");
    assert(primary.Run("SET BLOCK 0 0 IN b n = 2") == "_\r\n");
    assert(primary.Run("COMMIT").starts_with("%2\r\n$3\r\ntxn\r\n:1\r\n"));
    Parameters frames;
    for (const auto& watch : watches) frames.emplace_back(*feed_test::Next(*watch)->protocol_frame);
    const auto applied = follower.Run("APPLY GROUP $1 $2", frames);
    test::RequireReply(applied == "+applied\r\n", applied, "applied");
    assert(follower.Run("SHOW COMMIT $1", {"shared"}) == before);

    assert(follower.Run(local, {"next"}).starts_with(":"));
    const auto after = follower.Run("SHOW COMMIT $1", {"next"});
    assert(after.starts_with("%3\r\n$3\r\ntxn\r\n:3\r\n"));
    ExpectError(follower.Run("SET BLOCK 0 0 IN a n = 9 ID $1", {"refused"}), "INVALID_ARGUMENT reason=follower ");
    follower.Restart();
    assert(follower.Run("SHOW COMMIT $1", {"shared"}) == before);
    assert(follower.Run("SHOW COMMIT $1", {"next"}) == after);
    assert(follower.Run(local, {"next"}).starts_with(":"));
    assert(follower.Run("GET BLOCK 0 0 FROM local") == "*1\r\n:2\r\n");
    assert(follower.Run("APPLY GROUP $1 $2", frames) == "+skipped\r\n");
    for (const auto* name : {"a", "b"}) {
        const auto lease = follower.catalog->Require(name)->Acquire();
        const auto& store = lease->store();
        auto reader = FeedArchiveAccess::Create(store.data_dir(), store.geometry(), store.store_id(),
            FeedPosition{store.store_id(), 0U}, store.CompletedRevision().value(), {}, store.features());
        const auto event = reader.Next();
        assert(event && event->txn && event->txn->id == 1U && event->txn->tables.size() == 2U);
    }
    follower.Close();
    std::ostringstream findings;
    assert(VerifyDataDirectory(follower.dir.path(), findings).errors == 0U);
}

void TestApplyRollbackCanRetry() {
    Pair pair;
    const auto push = TwoChunkCommit(pair);
    {
        ScopedEnv fail("CHUNKDB_FAILPOINT_TXN_APPEND_FAIL_AT", "1");
        ExpectError(pair.follower.Apply(push), "INTERNAL ");
    }
    ExpectWholeOrNothing(pair, push, false);
}

// Refuse a resend until recovery resolves the uncertain commit record.
void TestOutcomeUnknownResend(bool group) {
    Pair pair;
    const auto push = TwoChunkCommit(pair);
    const auto send = [&] {
        return group ? pair.follower.Run("APPLY GROUP $1 $2", TwoChunkMembers(push)) : pair.follower.Apply(push);
    };
    {
        ScopedEnv rename("CHUNKDB_FAILPOINT_TXN_COMMIT_INTENT_AFTER_RENAME_BEFORE_DIR_SYNC_ONCE", "1");
        ExpectError(send(), "OUTCOME_UNKNOWN stage=transaction_commit_sync ");
    }
    assert(pair.follower.catalog->Fence("f").has_value());
    ExpectError(send(), "INTERNAL ");
    const auto revision = ReadReplicationPushHeader(DecodeReplicationValue(push)).revision;
    ExpectError(pair.follower.Apply(ProgressPush(pair.epoch, revision)), "INTERNAL ");
    pair.follower.Restart();
    ExpectWholeOrNothing(pair, push, true, group);
    ExpectReplayedCommit(pair, push, true);
}

void TestApplyResendOnSnapshotFence() {
    Pair pair;
    const auto push = TwoChunkCommit(pair);
    const auto revision = ReadReplicationPushHeader(DecodeReplicationValue(push)).revision;
    {
        ScopedEnv fail("CHUNKDB_FAILPOINT_SNAPSHOT_GENERATION_END_FAIL_ONCE", "1");
        assert(pair.follower.Apply(push) == "+applied\r\n");
    }
    const auto fence = pair.follower.catalog->Fence("f");
    assert(fence && fence->reason.find("snapshot") != std::string::npos);
    ExpectError(pair.follower.Apply(push), "INTERNAL ");
    ExpectError(pair.follower.Apply(ProgressPush(pair.epoch, revision + 1U)), "INTERNAL ");
    {
        const auto lease = pair.follower.catalog->Require("f")->Acquire();
        assert(lease && lease->store().CompletedRevision() == revision);
    }
    pair.follower.Restart();
    ExpectWholeOrNothing(pair, push, true);
}

constexpr int kCrashExit = 86;
constexpr std::size_t kCrashFollowerChunkLimit = 1U;

int RunChild(const std::string& executable, const std::vector<std::string>& args) {
    std::string command = "\"" + executable + "\"";
    for (const auto& arg : args) command += " \"" + arg + "\"";
#ifdef _WIN32
    command = "\"" + command + "\"";
    return std::system(command.c_str());
#else
    const int status = std::system(command.c_str());
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
#endif
}

// Child: APPLY of the push in `push_file` into the catalog at `dir` with a
// crash failpoint armed; returns only when it did not crash.
int RunApplyCrashChild(const std::filesystem::path& dir, const std::filesystem::path& push_file,
    const char* failpoint, const char* value, std::string_view command) {
    std::ifstream input(push_file, std::ios::binary);
    const std::string push{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
    CatalogConfig config;
    config.data_dir = dir;
    config.query_limits.txn_max_written_chunks = kCrashFollowerChunkLimit;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    auto session = Greeted(engine);
    const ScopedEnv armed(failpoint, value);
    const auto parameters = command.starts_with("APPLY GROUP") ? TwoChunkMembers(push) : Parameters{push};
    (void)engine.Execute(*session, command, parameters);
    return 3;
}

void TestCrashDuringApplyCatalog(const std::string& executable) {
    Server source("chunkdb-catalog-crash-source");
    assert(source.Run(std::string("CREATE TABLE a ") + kColumns) == "+OK\r\n");
    assert(source.Run(std::string("CREATE TABLE b ") + kColumns) == "+OK\r\n");
    const std::string epoch(32U, 'a');
    const auto push = CatalogFrame(epoch, 2U, {CatalogTable(source, "a"), CatalogTable(source, "b")});
    for (const auto& [failpoint, created, committed] : std::vector<std::tuple<const char*, bool, bool>>{
            {"CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE", false, false},
            {"CHUNKDB_FAILPOINT_CRASH_APPLY_CATALOG_BEFORE_POSITION_ONCE", true, false},
            {"CHUNKDB_FAILPOINT_CRASH_APPLY_CATALOG_AFTER_REPLACE_ONCE", true, true},
            {"CHUNKDB_FAILPOINT_CRASH_APPLY_CATALOG_AFTER_POSITION_ONCE", true, true}}) {
        Server follower("chunkdb-catalog-crash-target");
        assert(follower.ApplyCatalog(CatalogFrame(epoch, 1U, {}, Bulk("snapshot"))) == CatalogPosition(epoch, 1U));
        test::ScopedTempDir files("chunkdb-catalog-crash-push");
        const auto push_file = files.path() / "push";
        {
            std::ofstream output(push_file, std::ios::binary);
            output.write(push.data(), static_cast<std::streamsize>(push.size()));
            assert(output);
        }
        follower.Close();
        assert(RunChild(executable, {"--catalog-apply-crash-child", follower.dir.path().string(), push_file.string(), failpoint, "1"}) == kCrashExit);
        follower.Open();
        assert(follower.catalog->Find("a") && static_cast<bool>(follower.catalog->Find("b")) == created);
        // A process crash leaves the replacement visible before its directory
        // sync. A power loss at that boundary may expose the earlier record.
        if (std::string_view(failpoint) == "CHUNKDB_FAILPOINT_CRASH_APPLY_CATALOG_AFTER_REPLACE_ONCE") {
            const auto root = follower.catalog->data_dir();
            std::atomic<bool> synced{false};
            struct ResetObserver { ~ResetObserver() { SetDirectorySyncObserverForTests({}); } } reset_observer;
            SetDirectorySyncObserverForTests([&](const auto& path) { if (path == root) synced.store(true); });
            // The first access is a duplicate retry, with no cursor rewrite.
            assert(follower.ApplyCatalog(push) == CatalogPosition(epoch, 2U));
            assert(synced.load());
        } else {
            assert(follower.Run("SHOW STATUS").ends_with(Bulk("applied_catalog") + CatalogPosition(epoch, committed ? 2U : 1U)));
        }
        assert(follower.ApplyCatalog(push) == CatalogPosition(epoch, 2U));
        follower.Restart();
        assert(follower.catalog->Require("a")->store_id() == source.catalog->Require("a")->store_id());
        assert(follower.catalog->Require("b")->store_id() == source.catalog->Require("b")->store_id());
        assert(follower.Run("SHOW STATUS").ends_with(Bulk("applied_catalog") + CatalogPosition(epoch, 2U)));
    }
}

// A process that crashes at each step of a two-chunk APPLY leaves the
// follower with the whole commit or none of it.
void TestCrashDuringApply(const std::string& executable, DurabilityMode mode) {
    struct Case {
        const char* failpoint;
        const char* value;
        bool committed;
        bool group = false;
    };
    for (const auto& item : std::vector<Case>{
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1", false},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "0", false},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1", false},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "2", false},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", "1", false},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1", true},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1", false, true},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true, true}}) {
        Pair pair({}, kCrashFollowerChunkLimit);
        assert(pair.follower.Run(std::string("ALTER TABLE f SET durability_mode = '") +
            DurabilityModeName(mode) + "'") == "+OK\r\n");
        const auto push = TwoChunkCommit(pair);
        test::ScopedTempDir files("chunkdb-apply-push");
        const auto push_file = files.path() / "push";
        {
            std::ofstream output(push_file, std::ios::binary);
            output.write(push.data(), static_cast<std::streamsize>(push.size()));
        }
        pair.follower.Close();
        const auto child = item.group ? "--group-apply-crash-child" : "--apply-crash-child";
        const int code = RunChild(executable,
            {child, pair.follower.dir.path().string(), push_file.string(), item.failpoint, item.value});
        if (code != kCrashExit) {
            std::fprintf(stderr, "%s child for %s=%s exited with %d\n", DurabilityModeName(mode), item.failpoint, item.value, code);
            assert(false);
        }
        pair.follower.Open();
        ExpectReplayedCommit(pair, push, item.committed);
        ExpectWholeOrNothing(pair, push, item.committed, item.group);
        pair.follower.Restart();
        pair.ExpectSameChunk(0, 0);
        pair.ExpectSameRevision();
        if (!item.committed) ExpectReplayedCommit(pair, push, true);
    }
}

// Child: APPLY GROUP of two tables' pushes with a crash failpoint armed.
int RunTablesCrashChild(const std::filesystem::path& dir, const std::filesystem::path& pushes, const char* failpoint, const char* value) {
    Parameters frames;
    for (const auto* name : {"0", "1"}) {
        std::ifstream input(pushes / name, std::ios::binary);
        frames.emplace_back(std::string{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()});
    }
    CatalogConfig config;
    config.data_dir = dir;
    config.query_limits.txn_max_written_chunks = kCrashFollowerChunkLimit;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    auto session = Greeted(engine);
    const ScopedEnv armed(failpoint, value);
    (void)engine.Execute(*session, "APPLY GROUP $1 $2\r\n", frames);
    return 3;
}

// A process that stops at any step of a two-table APPLY GROUP leaves both
// followers at the source revisions or both below them.
void TestCrashDuringTablesApply(const std::string& executable, DurabilityMode mode) {
    struct Case {
        const char* failpoint;
        const char* value;
        bool committed;
    };
    for (const auto& item : std::vector<Case>{
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_INTENT_PUBLISH_ONCE", "1", false},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_FRAMES", "1", false},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_COMMIT_PUBLISH_ONCE", "1", false},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_AFTER_COMMIT_PUBLISH_ONCE", "1", true},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_GROUP_AFTER_INSTALL_ONCE", "1", true},
             {"CHUNKDB_FAILPOINT_CRASH_TXN_BEFORE_INTENT_UNLINK_ONCE", "1", true}}) {
        Server primary("chunkdb-tables-crash-primary");
        Server follower("chunkdb-tables-crash-follower", {}, kCrashFollowerChunkLimit);
        std::vector<std::unique_ptr<FeedSubscription>> watches;
        for (const auto* name : {"a", "b"}) {
            assert(primary.Run(std::string("CREATE TABLE ") + name + " " + kColumns) == "+OK\r\n");
            const auto table = primary.catalog->Require(name);
            assert(follower.Run(std::string("CREATE TABLE ") + name + " " + kColumns + " WITH follower = '" +
                StoreIdHex(table->store_id()) + "', durability_mode = '" + DurabilityModeName(mode) + "'") == "+OK\r\n");
            watches.push_back(table->SubscribeFeed(FeedOptions{.replication = true}));
        }
        assert(primary.Run("BEGIN") == "+OK\r\n");
        for (const auto* statement : {"SET BLOCK 0 0 IN a n = 1", "SET BLOCK 2 0 IN a n = 2", "SET BLOCK 0 0 IN b n = 3"})
            assert(primary.Run(statement) == "_\r\n");
        assert(primary.Run("COMMIT").starts_with("%2\r\n"));
        test::ScopedTempDir files("chunkdb-tables-crash-pushes");
        Parameters frames;
        for (std::size_t i = 0U; i < watches.size(); ++i) {
            const auto entry = feed_test::Next(*watches[i]);
            frames.emplace_back(*entry->protocol_frame);
            std::ofstream output(files.path() / std::to_string(i), std::ios::binary);
            output.write(entry->protocol_frame->data(), static_cast<std::streamsize>(entry->protocol_frame->size()));
            output.close();
            assert(output);
        }
        follower.Close();
        const int code = RunChild(executable,
            {"--tables-apply-crash-child", follower.dir.path().string(), files.path().string(), item.failpoint, item.value});
        if (code != kCrashExit) {
            std::fprintf(stderr, "%s child for %s=%s exited with %d\n", DurabilityModeName(mode), item.failpoint, item.value, code);
            assert(false);
        }
        follower.Open();
        const auto same = [&] {
            for (const auto* name : {"a", "b"}) {
                const auto scan = std::string("SCAN CHUNKS FROM ") + name + " SINCE 0 WITH DATA";
                if (primary.Run(scan) != follower.Run(scan)) return false;
            }
            return true;
        };
        if (item.committed) {
            assert(same());
        } else {
            for (const auto* name : {"a", "b"})
                assert(DescribeField(follower.Run(std::string("DESCRIBE ") + name), "revision") == ":0");
        }
        assert(follower.Run("APPLY GROUP $1 $2", frames) == (item.committed ? "+skipped\r\n" : "+applied\r\n"));
        assert(same());
        // The source's identity survives with the frames.
        auto replay = follower.catalog->Require("b")->Acquire();
        auto reader = FeedArchiveAccess::Create(replay->store().data_dir(), replay->store().geometry(), replay->store().store_id(),
            FeedPosition{replay->store().store_id(), 0U}, *replay->store().CompletedRevision(), {}, replay->store().features());
        const auto event = reader.Next();
        assert(event && event->txn && event->txn->id == 1U && event->txn->tables.size() == 2U);
    }
}

void TestPromoteFollower() {
    Pair pair;
    auto& follower = pair.follower;
    const auto hello_role = [&](std::string_view role) {
        SessionState fresh;
        const auto hello = follower.engine->Execute(fresh, "HELLO 3\r\n");
        assert(hello.find(Bulk("replication") + "%2\r\n" + Bulk("role") + Bulk(role) +
            Bulk("read_only") + "#f\r\n") != std::string::npos);
    };
    hello_role("follower");
    assert(follower.Run("SHOW STATUS").find(Bulk("role") + Bulk("follower") + Bulk("epoch") + Bulk(pair.epoch)) !=
        std::string::npos);
    assert(follower.Run(std::string("CREATE TABLE local ") + kColumns) == "+OK\r\n");
    hello_role("mixed");
    assert(follower.Run("DROP TABLE local") == "+OK\r\n");
    assert(follower.Run("ENABLE FEATURE 'secondary_indexes'") == "+OK\r\n");
    assert(follower.Run("CREATE INDEX by_n ON f (n)") == "+OK\r\n");
    const auto push = TwoChunkCommit(pair);
    assert(follower.Apply(push) == "+applied\r\n");
    const auto old_form = Form(follower.Run("GET CHUNK 0 0 FROM f"));
    const auto old_version = FormVersion(old_form);
    const auto cut = old_version + 1U;
    assert(follower.Apply(ProgressPush(pair.epoch, cut)) == "+applied\r\n");
    pair.primary.Restart();
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 99").front() == ':');
    assert(pair.primary.Run("GET BLOCK 0 0 FROM t") != follower.Run("GET BLOCK 0 0 FROM f"));

    auto watch = Greeted(*follower.engine);
    assert(follower.engine->Execute(*watch, "WATCH f\r\n").starts_with("%2\r\n") && watch->watch);
    assert(follower.Run("BEGIN READ ONLY") == "+OK\r\n");
    assert(follower.Run("GET CHUNK 0 0 FROM f").front() == '$');
    ExpectError(follower.Run("PROMOTE TABLE f"), "INVALID_ARGUMENT reason=invalid_argument inside a READ ONLY transaction");

    auto admin = Greeted(*follower.engine);
    const auto promoted = follower.engine->Execute(*admin, "PROMOTE TABLE f\r\n");
    assert(promoted.starts_with("%4\r\n"));
    const auto epoch = DescribeField(promoted, "epoch");
    assert(epoch.size() == 32U && epoch != pair.epoch);
    assert(DescribeField(promoted, "parent_epoch") == pair.epoch);
    assert(DescribeField(promoted, "fork_revision") == ":" + std::to_string(cut));
    const auto root = follower.dir.path() / "tables" / "f";
    const auto manifest = ReadStoreManifest(root);
    assert(manifest && StoreIdHex(manifest->store_id) == epoch && manifest->indexes.size() == 1U);
    const auto& index = manifest->indexes.front();
    assert(index.name == "by_n");
    const auto index_dir = TableIndexDirectory(root, manifest->store_id, index.id);
    assert(OwnsTableIndexDirectory(index_dir, manifest->store_id, index.id));
    assert(std::filesystem::is_regular_file(SecondaryIndex::ManifestPath(index_dir)));
    ExpectError(follower.Run("GET CHUNK 0 0 FROM f"), "CONFLICT reason=table_changed ");
    ExpectError(follower.Run("COMMIT"), "CONFLICT reason=table_changed ");
    const auto end = watch->watch->Next(std::chrono::milliseconds(0));
    assert(end && end->kind == FeedEntry::Kind::kEnd && end->protocol_frame &&
        *end->protocol_frame == "-ERR INTERNAL reason=watch_feed_failed watched table was promoted; watch it again\r\n");
    hello_role("primary");
    assert(follower.Run("SHOW STATUS").find(Bulk("role") + Bulk("primary") + Bulk("epoch") + Bulk(epoch)) !=
        std::string::npos);
    const auto new_form = Form(follower.Run("GET CHUNK 0 0 FROM f"));
    assert(FormVersion(new_form) > cut);
    assert(new_form.substr(16U) == old_form.substr(16U));
    ExpectError(follower.Run("SET BLOCK 0 0 IN f n = 7 IF VERSION " + std::to_string(old_version)), "VERSION_MISMATCH ");
    ExpectError(follower.Apply(push), "NO_TABLE ");
    ExpectError(follower.Run("PROMOTE TABLE f"), "INVALID_ARGUMENT reason=not_follower ");
    auto resumed = Greeted(*follower.engine);
    const auto resume = follower.engine->Execute(*resumed, "WATCH f AFTER " + pair.epoch + " " + std::to_string(cut));
    assert(DescribeField(resume, "epoch") == epoch && resumed->watch);
    assert(!resumed->watch->Next(std::chrono::milliseconds(0)));
    auto divergent = Greeted(*follower.engine);
    assert(follower.engine->Execute(*divergent, "WATCH f AFTER " + pair.epoch + " " + std::to_string(cut + 1U)).starts_with("%2\r\n"));
    const auto resync = divergent->watch->Next(std::chrono::milliseconds(0));
    assert(resync && resync->kind == FeedEntry::Kind::kResync && StoreIdHex(resync->position.epoch) == epoch);
    resumed.reset();
    divergent.reset();
    assert(follower.Run("CREATE SLOT 'successor' ON f") == "+OK\r\n");
    assert(follower.Run("SET BLOCK 1 1 IN f n = 42").front() == ':');
    const auto after = follower.Run("GET CHUNK 0 0 FROM f");
    watch.reset();
    admin.reset();
    follower.Restart();
    hello_role("primary");
    assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") == epoch);
    assert(follower.Run("GET CHUNK 0 0 FROM f") == after);
    assert(follower.Run("SHOW SLOTS ON f").find(Bulk("successor")) != std::string::npos);
}

void TestPromoteUnknownOutcome() {
    Pair pair;
    auto& follower = pair.follower;
    const auto push = TwoChunkCommit(pair);
    assert(follower.Apply(push) == "+applied\r\n");
    const auto form = Form(follower.Run("GET CHUNK 0 0 FROM f"));
    const auto cut = FormVersion(form) + 1U;
    assert(follower.Apply(ProgressPush(pair.epoch, cut)) == "+applied\r\n");
    {
        const ScopedEnv failure("CHUNKDB_FAILPOINT_PROMOTE_BEFORE_GUARD_FAIL_ONCE", "1");
        ExpectError(follower.Run("PROMOTE TABLE f"), "INTERNAL ");
    }
    assert(follower.catalog->ReplicationRole() == "follower");
    assert(DescribeField(follower.Run("DESCRIBE f"), "revision") == ":" + std::to_string(cut));
    assert(Form(follower.Run("GET CHUNK 0 0 FROM f")) == form);
    {
        const ScopedEnv failure("CHUNKDB_FAILPOINT_PROMOTE_SYNC_FAIL_ONCE", "1");
        ExpectError(follower.Run("PROMOTE TABLE f"), "OUTCOME_UNKNOWN stage=table_promotion table=f ");
    }
    assert(follower.catalog->ReplicationRole() == "unknown");
    assert(follower.catalog->Fence("f"));
    assert(follower.Run("RECOVER TABLE f") == "+OK\r\n");
    assert(follower.catalog->ReplicationRole() == "primary");
    assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") != pair.epoch);
    ExpectError(follower.Apply(push), "NO_TABLE ");
    assert(follower.Run("SET BLOCK 0 0 IN f n = 10").front() == ':');
}

void TestPromoteReopenFailure() {
    Pair pair;
    auto& follower = pair.follower;
    const auto push = TwoChunkCommit(pair);
    assert(follower.Apply(push) == "+applied\r\n");
    const auto form = Form(follower.Run("GET CHUNK 0 0 FROM f"));
    {
        const ScopedEnv failure("CHUNKDB_FAILPOINT_VERSION_READ_FAIL_ONCE", "1");
        ExpectError(follower.Run("PROMOTE TABLE f"), "OUTCOME_UNKNOWN stage=table_promotion table=f ");
    }
    const auto root = follower.dir.path();
    assert(!TableSwapPending(root) && follower.catalog->ReplicationRole() == "unknown");
    const auto manifest = ReadStoreManifest(root / "tables" / "f");
    assert(manifest && !manifest->follower && StoreIdHex(manifest->store_id) != pair.epoch);
    assert(follower.Run("RECOVER TABLE f") == "+OK\r\n");
    assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") == StoreIdHex(manifest->store_id));
    assert(Form(follower.Run("GET CHUNK 0 0 FROM f")).substr(16U) == form.substr(16U));
    assert(follower.Run("SET BLOCK 0 0 IN f n = 10").front() == ':');
}

void TestPromoteFirstMoveRefused() {
    Pair pair;
    auto& follower = pair.follower;
    const auto push = TwoChunkCommit(pair);
    assert(follower.Apply(push) == "+applied\r\n");
    const auto form = Form(follower.Run("GET CHUNK 0 0 FROM f"));
    {
        const ScopedEnv failure("CHUNKDB_FAILPOINT_PROMOTE_PARK_FIRST_FAIL_ONCE", "1");
        ExpectError(follower.Run("PROMOTE TABLE f"), "INTERNAL ");
    }
    assert(!TableSwapPending(follower.dir.path()));
    assert(std::filesystem::is_empty(follower.dir.path() / ".chunkdb.staging"));
    assert(follower.catalog->ReplicationRole() == "follower");
    follower.Restart();
    assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") == pair.epoch);
    assert(Form(follower.Run("GET CHUNK 0 0 FROM f")) == form);
    assert(follower.Apply(push) == "+skipped\r\n");
}

void TestPromoteReplyFailure() {
    struct ReplyFailure final : CommandEngineTestHook {
        bool reached = false;
        void Run(Point point, std::string_view name) override {
            if (point != Point::kBeforePromotionReply || name != "f") return;
            reached = true;
            throw std::bad_alloc();
        }
    } hook;
    Pair pair;
    auto& follower = pair.follower;
    follower.engine->SetHookForTests(&hook);
    ExpectError(follower.Run("PROMOTE TABLE f"), "INTERNAL ");
    follower.engine->SetHookForTests(nullptr);
    assert(hook.reached && !TableSwapPending(follower.dir.path()));
    assert(follower.catalog->ReplicationRole() == "follower");
    assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") == pair.epoch);
    ExpectError(follower.Run("SET BLOCK 0 0 IN f n = 1"), "INVALID_ARGUMENT reason=follower ");
    assert(follower.Run("PROMOTE TABLE f").starts_with("%4\r\n"));
}

void TestPromoteClassifiesSourceEntries() {
    Pair pair;
    auto& follower = pair.follower;
    const auto source = follower.dir.path() / "tables" / "f";
    const auto push = TwoChunkCommit(pair);
    assert(follower.Apply(push) == "+applied\r\n");
    follower.catalog->Require("f")->Acquire()->store().CheckpointForTests(0, 0);
    const auto before = Form(follower.Run("GET CHUNK 0 0 FROM f"));
    SaveBytes(source / "L_notes", {1U});
    follower.Restart();
    SaveBytes(source / "L_1malformed", {1U});
    ExpectError(follower.Run("PROMOTE TABLE f"), "INTERNAL ");
    assert(!TableSwapPending(follower.dir.path()));
    assert(std::filesystem::remove(source / "L_1malformed"));
    assert(follower.Run("RECOVER TABLE f") == "+OK\r\n");
    assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") == pair.epoch);
    assert(follower.Run("PROMOTE TABLE f").starts_with("%4\r\n"));
    assert(Form(follower.Run("GET CHUNK 0 0 FROM f")).substr(16U) == before.substr(16U));
    assert(follower.Run("SHOW TABLE STATS f").find("$14\r\npresent_blocks\r\n:2\r\n") != std::string::npos);
}

void TestPromoteCopyAllowsOtherCatalogChanges() {
    struct PauseCopy final : MigrationTestHook {
        std::promise<void> paused;
        std::promise<void> release;
        std::future<void> released = release.get_future();
        void Run(Point point, std::string_view name) override {
            if (point != Point::kBeforePromotionCopy || name != "f") return;
            paused.set_value();
            released.get();
        }
    } hook;
    Pair pair;
    auto& follower = pair.follower;
    auto paused = hook.paused.get_future();
    follower.catalog->SetMigrationTestHook(&hook);
    auto promotion = std::async(std::launch::async, [&] {
        auto admin = Greeted(*follower.engine);
        return follower.engine->Execute(*admin, "PROMOTE TABLE f");
    });
    assert(paused.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    auto ddl = std::async(std::launch::async, [&] {
        assert(follower.Run(std::string("CREATE TABLE local ") + kColumns) == "+OK\r\n");
        assert(follower.Run("SET BLOCK 0 0 IN local n = 1").front() == ':');
        assert(follower.Run("DROP TABLE local") == "+OK\r\n");
        const auto manifest = ReadDataDirManifest(follower.dir.path());
        assert(manifest);
        return DataDirVersionFloor(*manifest);
    });
    const auto ddl_status = ddl.wait_for(std::chrono::seconds(10));
    hook.release.set_value();
    assert(ddl_status == std::future_status::ready);
    const auto floor = ddl.get();
    assert(floor > 1U && promotion.get().starts_with("%4\r\n"));
    follower.catalog->SetMigrationTestHook(nullptr);
    const auto manifest = ReadStoreManifest(follower.dir.path() / "tables" / "f");
    assert(manifest && manifest->name_floor == floor);
}

void TestPromoteReplayAllowsOtherCatalogChanges(bool fail_before_publish) {
    class PauseReplay final : public CoordinateArtifactTestHook {
      public:
        std::promise<void> paused;
        std::promise<void> release;
        std::future<void> released = release.get_future();
        void BeforeStatus(const std::filesystem::path& path) override {
            if (path.parent_path().parent_path().filename() != "f" || entered_.exchange(true)) return;
            paused.set_value();
            released.get();
        }
      private:
        std::atomic<bool> entered_{false};
    } hook;
    Pair pair;
    auto& follower = pair.follower;
    assert(follower.Apply(TwoChunkCommit(pair)) == "+applied\r\n");
    const auto path = follower.dir.path() / "tables" / "f";
    std::optional<ScopedEnv> failure;
    if (fail_before_publish) failure.emplace("CHUNKDB_FAILPOINT_PROMOTE_BEFORE_GUARD_FAIL_ONCE", "1");
    auto paused = hook.paused.get_future();
    SetCoordinateArtifactTestHook(&hook);
    auto promotion = std::async(std::launch::async, [&] {
        auto admin = Greeted(*follower.engine);
        return follower.engine->Execute(*admin, "PROMOTE TABLE f");
    });
    assert(paused.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    const auto replaying = ReadStoreManifest(path);
    assert(replaying && replaying->follower.has_value() == fail_before_publish);
    auto ddl = std::async(std::launch::async, [&] {
        const auto duplicate = std::string("CREATE TABLE duplicate ") + kColumns + " WITH follower = '" +
            StoreIdHex(replaying->store_id) + "'";
        ExpectError(follower.Run(duplicate), "INVALID_ARGUMENT reason=epoch_in_use ");
        assert(follower.Run(std::string("CREATE TABLE local ") + kColumns) == "+OK\r\n");
        assert(follower.Run("SET BLOCK 0 0 IN local n = 1").front() == ':');
        assert(follower.Run("DROP TABLE local") == "+OK\r\n");
        return DataDirVersionFloor(*ReadDataDirManifest(follower.dir.path()));
    });
    const auto status = ddl.wait_for(std::chrono::seconds(10));
    hook.release.set_value();
    assert(status == std::future_status::ready);
    const auto floor = ddl.get();
    const auto reply = promotion.get();
    SetCoordinateArtifactTestHook(nullptr);
    if (fail_before_publish) {
        ExpectError(reply, "INTERNAL ");
        pair.ExpectSameChunk(0, 0);
    } else {
        assert(reply.starts_with("%4\r\n") && floor > replaying->name_floor);
        assert(ReadStoreManifest(path)->name_floor == floor);
        const auto form = Form(follower.Run("GET CHUNK 0 0 FROM f"));
        assert(FormVersion(form) == floor);
        assert(follower.Run("SET BLOCK 0 0 IN f n = 10").front() == ':');
        assert(FormVersion(Form(follower.Run("GET CHUNK 0 0 FROM f"))) > floor);
    }
}

int RunPromoteCrashChild(const std::filesystem::path& dir, const char* failpoint) {
    CatalogConfig config;
    config.data_dir = dir;
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    auto session = Greeted(engine);
    const ScopedEnv armed(failpoint, "1");
    const auto reply = engine.Execute(*session, "PROMOTE TABLE f\r\n");
    std::fprintf(stderr, "promotion replied before crash: %s\n", reply.c_str());
    return 3;
}

void TestReadOnlyOpenDuringPromotion(const std::string& executable, bool complete) {
    struct PauseInventory final : MigrationTestHook {
        std::promise<void> paused;
        std::promise<void> release;
        std::future<void> released = release.get_future();
        void Run(Point point, std::string_view) override {
            if (point != Point::kBeforeReadOnlyTableInventory) return;
            paused.set_value();
            released.get();
        }
    } hook;
    Pair pair;
    auto& follower = pair.follower;
    const auto root = follower.dir.path();
    follower.Close();
    auto paused = hook.paused.get_future();
    auto reader = std::async(std::launch::async, [&] {
        CatalogConfig config;
        config.data_dir = root;
        config.access_mode = AccessMode::kReadOnly;
        try {
            const TableCatalog opened(config, &hook);
            return std::to_string(opened.TableCount());
        } catch (const std::runtime_error& error) {
            return std::string(error.what());
        }
    });
    assert(paused.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    if (complete) {
        follower.Open();
        assert(follower.Run("PROMOTE TABLE f").starts_with("%4\r\n"));
        follower.Close();
        assert(!TableSwapPending(root));
    } else {
        assert(RunChild(executable, {"--promote-crash-child", root.string(),
            "CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_PARK_ONCE"}) == kCrashExit);
        assert(TableSwapPending(root) && !std::filesystem::exists(root / "tables" / "f"));
    }
    hook.release.set_value();
    assert(reader.get().find(complete ? "publication changed during read-only startup" : "pending swap") != std::string::npos);
    follower.Open();
    assert(follower.catalog->ReplicationRole() == "primary");
}

void TestParkedPromotionRequiresAllWalBytes(const std::string& executable, bool missing) {
    Pair pair;
    auto& follower = pair.follower;
    assert(follower.Apply(TwoChunkCommit(pair)) == "+applied\r\n");
    const auto geometry = follower.catalog->Require("f")->geometry();
    const auto root = follower.dir.path();
    follower.Close();
    const auto original = root / "tables" / "f";
    const auto first_size = std::filesystem::file_size(ChunkWalPath(original, geometry, ChunkCoord{0, 0}));
    const auto second_size = std::filesystem::file_size(ChunkWalPath(original, geometry, ChunkCoord{1, 0}));
    assert(RunChild(executable, {"--promote-crash-child", root.string(),
        "CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_PARK_ONCE"}) == kCrashExit);
    PendingPromotion pending;
    assert(ValidatePendingTableSwap(root, nullptr, &pending));
    const auto wal = ChunkWalPath(pending.successor, geometry, ChunkCoord{0, 0});
    const auto size = std::filesystem::file_size(wal);
    assert(size > ChunkWalHeaderBytes(geometry.dims()));
    if (missing) assert(std::filesystem::remove(wal));
    else std::filesystem::resize_file(wal, size - 1U);
    const std::string_view expected = missing ? "missing promotion artifact" : "promotion inventory length or file type mismatch";
    std::ostringstream damaged;
    assert(VerifyDataDirectory(root, damaged).errors != 0U && damaged.str().find(expected) != std::string::npos);
    assert(damaged.str().find("swap_recovery_pending") == std::string::npos);
    bool refused = false;
    try {
        follower.Open();
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find(expected) != std::string_view::npos;
    }
    assert(refused && TableSwapPending(root) && !std::filesystem::exists(root / "tables" / "f"));
    auto parked = pending.successor;
    parked += ".old";
    assert(std::filesystem::file_size(ChunkWalPath(parked, geometry, ChunkCoord{0, 0})) == first_size);
    assert(std::filesystem::file_size(ChunkWalPath(parked, geometry, ChunkCoord{1, 0})) == second_size);
}

void TestVerifyOversizedPromotionRecords(const std::string& executable) {
    Pair pair;
    auto& follower = pair.follower;
    const auto root = follower.dir.path();
    follower.Close();
    assert(RunChild(executable, {"--promote-crash-child", root.string(),
        "CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_PARK_ONCE"}) == kCrashExit);
    PendingPromotion pending;
    assert(ValidatePendingTableSwap(root, nullptr, &pending));
    for (const auto* file : {"chunkdb.snapshot", ".chunkdb.initialized"})
        std::filesystem::resize_file(pending.successor / file, 1024U * 1024U);
    std::ostringstream damaged;
    assert(VerifyDataDirectory(root, damaged).errors != 0U);
    const auto findings = damaged.str();
    for (const auto* code : {"snapshot_generation_invalid", "initialized_marker_invalid"}) {
        const auto at = findings.find(code);
        assert(at != std::string::npos);
        const auto line = findings.substr(at, findings.find('\n', at) - at);
        assert(line.find("expected exactly 16 bytes") != std::string::npos);
    }
    bool refused = false;
    try {
        follower.Open();
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find("promotion inventory length or file type mismatch") != std::string_view::npos;
    }
    assert(refused && TableSwapPending(root));
}

void TestVerifyParkedPromotion(const std::string& executable) {
    Pair pair;
    auto& follower = pair.follower;
    assert(follower.Apply(TwoChunkCommit(pair)) == "+applied\r\n");
    {
        const auto lease = follower.catalog->Require("f")->Acquire();
        assert(lease);
        lease->store().CheckpointForTests(0, 0);
    }
    const auto geometry = follower.catalog->Require("f")->geometry();
    const auto root = follower.dir.path();
    assert(std::filesystem::is_regular_file(ChunkDataPath(root / "tables" / "f", geometry, ChunkCoord{0, 0})));
    follower.Close();
    assert(RunChild(executable, {"--promote-crash-child", root.string(),
        "CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_PARK_ONCE"}) == kCrashExit);
    assert(!std::filesystem::exists(root / "tables" / "f"));
    PendingPromotion pending;
    assert(ValidatePendingTableSwap(root, nullptr, &pending) && pending.successor.parent_path() == root / ".chunkdb.staging");
    std::ostringstream healthy;
    assert(VerifyDataDirectory(root, healthy).errors == 0U && healthy.str().find("swap_recovery_pending") != std::string::npos);
    const auto image = ChunkDataPath(pending.successor, geometry, ChunkCoord{0, 0});
    assert(std::filesystem::is_regular_file(image));
    {
        std::fstream damaged_image(image, std::ios::binary | std::ios::in | std::ios::out);
        damaged_image.put('\0');  // Damage the magic without shortening the file.
        damaged_image.close();
        assert(damaged_image);
    }
    std::ostringstream damaged;
    assert(VerifyDataDirectory(root, damaged).errors != 0U);
    assert(damaged.str().find("chunk_image_invalid") != std::string::npos);
    assert(damaged.str().find("swap_recovery_pending") == std::string::npos);
    bool refused = false;
    try {
        follower.Open();
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find("promotion inventory checksum mismatch") != std::string_view::npos;
    }
    assert(refused && TableSwapPending(root) && !std::filesystem::exists(root / "tables" / "f"));
}

void TestRecoverFirstMoveRefusal(const std::string& executable) {
    Pair pair;
    auto& follower = pair.follower;
    const auto root = follower.dir.path();
    follower.Close();
    assert(RunChild(executable, {"--promote-crash-child", root.string(),
        "CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_GUARD_SYNC_ONCE"}) == kCrashExit);
    assert(TableSwapPending(root));
    {
        const ScopedEnv failure("CHUNKDB_FAILPOINT_PROMOTE_PARK_FIRST_FAIL_ONCE", "1");
        follower.Open();
    }
    assert(!TableSwapPending(root));
    assert(follower.catalog->ReplicationRole() == "follower");
    assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") == pair.epoch);
}

void TestCrashDuringPromotion(const std::string& executable) {
    struct Case {
        const char* failpoint;
        bool promoted;
    };
    for (const auto& item : std::vector<Case>{
             {"CHUNKDB_FAILPOINT_CRASH_RESTORE_AFTER_REWRITE_TABLE_ONCE", false},
             {"CHUNKDB_FAILPOINT_CRASH_PROMOTE_BEFORE_GUARD_ONCE", false},
             {"CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_GUARD_PUBLISH_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_GUARD_SYNC_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_PARK_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_MOVE_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_SYNC_ONCE", true},
             {"CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_GUARD_UNLINK_ONCE", true}}) {
        Pair pair;
        auto& follower = pair.follower;
        assert(follower.Run("ALTER TABLE f SET durability_mode = 'relaxed'") == "+OK\r\n");
        const auto push = TwoChunkCommit(pair);
        assert(follower.Apply(push) == "+applied\r\n");
        const auto before = Form(follower.Run("GET CHUNK 0 0 FROM f"));
        const auto other = Form(follower.Run("GET CHUNK 1 0 FROM f"));
        follower.Close();
        assert(RunChild(executable, {"--promote-crash-child", follower.dir.path().string(), item.failpoint}) == kCrashExit);
        follower.Open();
        const auto epoch = DescribeField(follower.Run("DESCRIBE f"), "epoch");
        const auto after = Form(follower.Run("GET CHUNK 0 0 FROM f"));
        assert(after.substr(16U) == before.substr(16U));
        assert(Form(follower.Run("GET CHUNK 1 0 FROM f")).substr(16U) == other.substr(16U));
        assert((epoch != pair.epoch) == item.promoted);
        assert(follower.catalog->ReplicationRole() == (item.promoted ? "primary" : "follower"));
        assert(!std::filesystem::exists(follower.dir.path() / "chunkdb.swap.pending"));
        assert(std::filesystem::is_empty(follower.dir.path() / ".chunkdb.staging"));
        follower.Restart();
        assert(DescribeField(follower.Run("DESCRIBE f"), "epoch") == epoch);
        if (item.promoted) {
            const auto lineage = follower.catalog->Require("f")->lineage();
            assert(lineage && StoreIdHex(lineage->parent_epoch) == pair.epoch && lineage->fork_revision == FormVersion(before));
            ExpectError(follower.Apply(push), "NO_TABLE ");
            assert(follower.Run("SET BLOCK 0 0 IN f n = 11").front() == ':');
        } else {
            ExpectError(follower.Run("SET BLOCK 0 0 IN f n = 11"), "INVALID_ARGUMENT reason=follower ");
            assert(follower.Apply(push) == "+skipped\r\n");
        }
    }
}

// A backup of a follower restores as a writable table with a new epoch whose
// lineage is the primary's epoch at the cut.
void TestRestoreFollowerWritable() {
    test::ScopedTempDir backups("chunkdb-apply-backups");
    Pair pair(backups.path());
    assert(pair.primary.Run("SET BLOCK 0 0 IN t n = 6").front() == ':');
    assert(pair.ApplyForms({{0, 0}}) == "+applied\r\n");
    auto& follower = pair.follower;
    follower.catalog->Require("f")->Acquire()->store().CheckpointForTests(0, 0);
    assert(follower.Run("BACKUP TO 'b1'").front() == '%');
    assert(follower.Run("RESTORE TABLE f FROM 'b1' AS g").front() == '%');
    const auto describe = follower.Run("DESCRIBE g");
    assert(describe.find("follower") == std::string::npos);
    assert(DescribeField(describe, "epoch") != pair.epoch);
    const auto cut = std::stoull(DescribeField(describe, "revision").substr(1U));
    assert(follower.Run("GET CHUNK 0 0 FROM g") == pair.primary.Run("GET CHUNK 0 0 FROM t"));
    assert(follower.Run("SHOW TABLE STATS g").find("$14\r\npresent_blocks\r\n:1\r\n") != std::string::npos);
    const auto written = follower.Run("SET BLOCK 1 1 IN g n = 7");
    assert(written.front() == ':' && std::stoull(written.substr(1U)) > cut);
    // The follower itself stays a follower.
    ExpectError(follower.Run("SET BLOCK 1 1 IN f n = 7"), "INVALID_ARGUMENT reason=follower ");
}

// Option type 14 is moved out of the options area and written back.
void TestManifestFollower() {
    GeometryConfig geometry;
    geometry.block_bits = 8U;
    StoreManifest manifest{.geometry = geometry, .store_id = NewStoreId(), .options = EncodeTableOptions(TableOptions{}),
        .schema = SingleBitsColumnSchema(8)};
    manifest.follower = 42U;
    const auto parsed = ParseStoreManifest(SerializeStoreManifest(manifest));
    assert(parsed.follower == std::optional<std::uint64_t>(42U));
    assert(parsed.options == manifest.options);
    manifest.follower.reset();
    assert(!ParseStoreManifest(SerializeStoreManifest(manifest)).follower.has_value());
    const auto option = [](std::uint16_t length) {
        std::vector<std::uint8_t> bytes{14U, 0U, static_cast<std::uint8_t>(length), 0U};
        bytes.resize(bytes.size() + length, 0U);
        return bytes;
    };
    for (const auto& [extra, reason] : std::vector<std::pair<std::vector<std::uint8_t>, std::string>>{
             {option(4U), "follower option has invalid length"}, {[&] {
                 auto twice = option(8U);
                 const auto again = option(8U);
                 twice.insert(twice.end(), again.begin(), again.end());
                 return twice;
             }(), "follower option appears twice"}}) {
        auto damaged = manifest;
        damaged.options.insert(damaged.options.end(), extra.begin(), extra.end());
        const auto bytes = SerializeStoreManifest(damaged);
        bool refused = false;
        try {
            (void)ParseStoreManifest(bytes);
        } catch (const std::runtime_error& error) {
            refused = std::string(error.what()).find(reason) != std::string::npos;
        }
        assert(refused);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--promote-crash-child")
        return RunPromoteCrashChild(argv[2], argv[3]);
    if (argc == 6 && std::string(argv[1]) == "--apply-crash-child")
        return RunApplyCrashChild(argv[2], argv[3], argv[4], argv[5], "APPLY $1\r\n");
    if (argc == 6 && std::string(argv[1]) == "--group-apply-crash-child")
        return RunApplyCrashChild(argv[2], argv[3], argv[4], argv[5], "APPLY GROUP $1 $2\r\n");
    if (argc == 6 && std::string(argv[1]) == "--catalog-apply-crash-child")
        return RunApplyCrashChild(argv[2], argv[3], argv[4], argv[5], "APPLY CATALOG $1\r\n");
    if (argc == 6 && std::string(argv[1]) == "--tables-apply-crash-child")
        return RunTablesCrashChild(argv[2], argv[3], argv[4], argv[5]);
    assert(argc >= 1);
    if (argc == 2 && std::string_view(argv[1]) == "--crash") {
        TestCrashDuringApplyCatalog(argv[0]);
        for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal, DurabilityMode::kFsyncCheckpoint})
            TestCrashDuringApply(argv[0], mode);
        for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal})
            TestCrashDuringTablesApply(argv[0], mode);
        return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--promote-crash") {
        TestCrashDuringPromotion(argv[0]);
        TestVerifyParkedPromotion(argv[0]);
        TestRecoverFirstMoveRefusal(argv[0]);
        TestParkedPromotionRequiresAllWalBytes(argv[0], false);
        TestParkedPromotionRequiresAllWalBytes(argv[0], true);
        TestReadOnlyOpenDuringPromotion(argv[0], false);
        TestReadOnlyOpenDuringPromotion(argv[0], true);
        TestVerifyOversizedPromotionRecords(argv[0]);
        return 0;
    }
    TestManifestFollower();
    TestDecoder();
    TestFollowerTable();
    TestFollowerRequiresFeedSlots();
    TestFencedFollowerReservesEpoch();
    TestDuplicateEpochRefusesStartup();
    TestApplyForms();
    TestApplyTags();
    TestApplyTagRequiresFeature();
    TestApplyTxnTables();
    TestReplicationWatchOnFollower();
    TestFollowerRevisionCeiling();
    TestApplyRows();
    TestApplyCommitTimeAndExpiry();
    TestApplyRefusals();
    TestProgressAndRestart();
    TestApplyDiskLimitAndFence();
    TestFollowerRefusalBeforeDiskAdmission();
    TestDdlRacingReopen();
    TestFollowerCheckpoint();
    TestApplyRollbackCanRetry();
    TestApplyGroup();
    TestApplyGroupBesideLocalIds();
    TestAppliedAuthorSurvivesReopen();
    TestOutcomeUnknownResend(false);
    TestOutcomeUnknownResend(true);
    TestApplyResendOnSnapshotFence();
    TestPromoteFollower();
    TestPromoteUnknownOutcome();
    TestPromoteReopenFailure();
    TestPromoteFirstMoveRefused();
    TestPromoteCopyAllowsOtherCatalogChanges();
    TestPromoteReplayAllowsOtherCatalogChanges(false);
    TestPromoteReplayAllowsOtherCatalogChanges(true);
    TestPromoteReplyFailure();
    TestPromoteClassifiesSourceEntries();
    TestRestoreFollowerWritable();
    TestFollowerAfterNameMoves();
    TestApplyCatalog();
    TestApplyCatalogRefusals();
    TestCatalogOverlapKeepsRenameTogether();
    TestCatalogSeedsCoalescedCreateAndAlter();
    TestCatalogSubnormalAndOversizedDefaults();
    TestCatalogRecoversVisibleCursorAfterSyncFailure();
    TestCatalogDropSkipsFencedWritableTable();
    TestRestoreAllowsCatalogApplyFromProgress();
    TestCatalogWaitsForDropRecovery();
    TestCatalogWaitsForUnconfirmedRename();
    TestCatalogChecksExplicitOptionsBeforeChangingNames();
    TestCatalogHoldsTopologyThroughPositionPublication();
    TestCatalogExcludesLegacyNameAndRejectsBooleanMarker();
    TestCatalogReplacesEpochInCoalescedAlter();
    TestTwoTableMirrorAcrossRestart();
    TestCrossTableMirror();
    TestApplyMaintenanceRefusals();
    TestApplyCollectionDuringBackup();
    TestApplyMaintenanceAgainAfterRestart();
    TestCatalogChecksSeedBeforeChangingNames();
    TestCatalogChecksUnmanagedDestinationBeforeDrop();
    return 0;
}
