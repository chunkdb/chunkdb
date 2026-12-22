#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunkdb/protocol.hpp"
#include "migrations_test_utils.hpp"
#include "../src/checkpoint.hpp"
#include "../src/chunk_store_internal.hpp"
#include "../src/feed_slot_records.hpp"
#include "../src/store_manifest.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::migration_test;

// files counts replacements after the decision. For cross-table units the
// ledger is the decision itself, so it is not replaced during redo.
struct Operation { const char* name; const char* statement; std::size_t files; bool directory; bool cross_table = false; };
const Operation kOperations[] = {
    {"noop_create", "CREATE TABLE IF NOT EXISTS realm (ignored i8 DEFAULT 1000) CHUNK 8 x 8", 1U, false},
    {"noop_add", "ALTER TABLE realm ADD COLUMN IF NOT EXISTS v u8", 1U, false},
    {"noop_drop_column", "ALTER TABLE realm DROP COLUMN IF EXISTS absent", 1U, false},
    {"noop_create_slot", "CREATE SLOT IF NOT EXISTS 'first' ON realm", 1U, false},
    {"noop_drop_slot", "DROP SLOT IF EXISTS 'absent' ON realm", 1U, false},
    {"noop_drop", "DROP TABLE IF EXISTS absent", 1U, false},
    {"create", kCreate, 2U, true},
    {"add", "ALTER TABLE realm ADD COLUMN extra u8 NULL", 2U, false},
    {"rename", "ALTER TABLE realm RENAME COLUMN v TO renamed", 2U, false},
    {"drop_column", "ALTER TABLE realm DROP COLUMN extra", 2U, false},
    {"narrow", "ALTER TABLE realm ALTER COLUMN v TYPE u8", 2U, false},
    {"clamp", "ALTER TABLE realm ALTER COLUMN v TYPE u8 USING CLAMP", 2U, false},
    {"option", "ALTER TABLE realm SET checkpoint_updates = 64", 2U, false},
    {"drop", "DROP TABLE realm", 3U, true},
    {"grant", "GRANT WRITE ON realm TO limited", 2U, false},
    {"revoke", "REVOKE READ ON realm FROM limited", 2U, false},
    {"create_slot", "CREATE SLOT 'second' ON realm", 3U, false},
    {"create_slot_owner", "CREATE SLOT 'second' ON realm OWNER limited", 3U, false},
    {"create_slot_space", "CREATE SLOT 'second' ON space AREA 0 0 -1 TO 1 1 1 CHUNKS OWNER limited", 3U, false},
    {"drop_slot", "DROP SLOT 'second' ON realm", 2U, false},
    // Migrations of several steps on one table, decided as one unit.
    {"noop_unit", "ALTER TABLE realm ADD COLUMN IF NOT EXISTS v u8; DROP SLOT IF EXISTS 'absent' ON realm", 1U, false},
    {"unit_alter", "ALTER TABLE realm ADD COLUMN a u8 NULL; ALTER TABLE realm RENAME COLUMN v TO renamed; ALTER TABLE realm SET checkpoint_updates = 64", 2U, false},
    {"unit_narrow", "ALTER TABLE realm ALTER COLUMN v TYPE u8; ALTER TABLE realm ADD COLUMN a u8 NULL", 2U, false},
    // CREATE is conditional on the existing table so this unit can also change a slot.
    {"unit_slot", "CREATE TABLE IF NOT EXISTS realm (v u16 REQUIRED) CHUNK 2 x 2 LARGE 1 x 1; "
                  "ALTER TABLE realm ADD COLUMN a u8 NULL; "
                  "CREATE SLOT 'second' ON realm AREA 2 2 TO 3 3, AREA 0 0 TO 1 1 COLUMNS (a); "
                  "GRANT WRITE ON realm TO limited", 4U, false},
    {"unit_create", "CREATE TABLE realm (v u16 REQUIRED) CHUNK 2 x 2 LARGE 1 x 1; ALTER TABLE realm ADD COLUMN a u8 NULL; GRANT WRITE ON realm TO limited", 4U, true},
    {"unit_check", "ALTER TABLE realm ADD CHECK (v < 100); ALTER TABLE realm ADD COLUMN a u8 NULL", 2U, false},
    {"unit_drop_null", "ALTER TABLE realm ALTER COLUMN extra DROP NULL; ALTER TABLE realm ADD COLUMN a u8 NULL", 2U, false},
    {"unit_grants", "REVOKE READ ON realm FROM limited; GRANT ADMIN ON realm TO limited", 2U, false},
    {"cross_slot", "ALTER TABLE realm ALTER COLUMN v TYPE u8; ALTER TABLE other ADD COLUMN b u8 NULL; "
                   "ALTER TABLE realm ADD COLUMN a u8 NULL; CREATE SLOT 'second' ON other COLUMNS (b); "
                   "GRANT WRITE ON realm TO limited; CREATE SLOT 'second' ON realm COLUMNS (a); "
                   "GRANT READ ON other TO limited", 5U, false, true},
    {"cross_create", "CREATE TABLE fresh (v u8) CHUNK 2 x 2; ALTER TABLE realm ADD COLUMN a u8 NULL; "
                     "ALTER TABLE fresh ADD COLUMN b u8 NULL; GRANT WRITE ON realm TO limited", 4U, true, true},
    {"cross_noop", "ALTER TABLE realm ADD COLUMN IF NOT EXISTS v u8; DROP SLOT IF EXISTS 'absent' ON other",
        0U, false, true},
};

// The number of steps of a migration statement.
std::size_t Steps(const Operation& operation) {
    return 1U + static_cast<std::size_t>(std::count(operation.statement, operation.statement + std::strlen(operation.statement), ';'));
}

const Operation& Find(const std::string& name) {
    for (const auto& op : kOperations) if (op.name == name) return op;
    std::abort();
}

int RunChild(const std::string& executable, const std::vector<std::string>& arguments) {
    std::string command = "\"" + executable + "\"";
    for (const auto& argument : arguments) command += " \"" + argument + "\"";
#ifdef _WIN32
    command = "\"" + command + "\"";
    return std::system(command.c_str());
#else
    const auto result = std::system(command.c_str());
    return WIFEXITED(result) ? WEXITSTATUS(result) : -1;
#endif
}

int CrashChild(const std::filesystem::path& root, const Operation& operation, const std::string& point) {
    Engine e(root, true);
    txn_test::ScopedEnv armed(point.c_str(), "1");
    const auto reply = e.Run(std::string("MIGRATE 'once' ") + operation.statement);
    if (point.find("SYNC_FAIL") != std::string::npos) {
        Error(reply, "OUTCOME_UNKNOWN");
        assert(reply.find(" stage=migration_completion ") != std::string::npos);
        assert(reply.find(" reason=outcome_unknown ") != std::string::npos);
        assert(ReadMigrationJournal(root));
        ExitAbruptly(86);
    }
    return 3;  // Every named point must have actually terminated the process.
}

StoreId Seed(const std::filesystem::path& root, const Operation& operation) {
    Engine e(root, true);
    e.users->Create("limited", scram::MakeVerifier("pw", crypto::RandomBytes(16), scram::kMinIterations), false);
    e.users->Grant("limited", "realm", Right::kRead);
    if (std::string(operation.name) == "noop_drop") e.users->Grant("limited", "absent", Right::kRead);
    if (std::string(operation.name) == "create" || std::string(operation.name) == "unit_create") return {};
    Reply(e.Run(kCreate), "+OK\r\n");
    assert(e.Run(std::string("SET BLOCK 0 0 IN realm v=") + (std::string(operation.name) == "clamp" ? "300" : "7")).front() == ':');
    if (operation.cross_table && std::string_view(operation.name) != "cross_create") {
        Reply(e.Run("CREATE TABLE other (v u8) CHUNK 2 x 2 x 2"), "+OK\r\n");
        assert(e.Run("SET BLOCK 0 0 0 IN other v = 8").front() == ':');
    }
    Reply(e.Run("FLUSH WAL"), "+OK\r\n");
    if (std::string(operation.name) == "drop_column") Reply(e.Run("ALTER TABLE realm ADD COLUMN extra u8 NULL"), "+OK\r\n");
    if (std::string(operation.name) == "unit_drop_null") {
        Reply(e.Run("ALTER TABLE realm ADD COLUMN extra u8 NULL"), "+OK\r\n");
        assert(e.Run("SET BLOCK 0 0 IN realm v = 7, extra = 1").front() == ':');
        Reply(e.Run("FLUSH WAL"), "+OK\r\n");
    }
    if (std::string(operation.name).find("slot") != std::string::npos) {
        Reply(e.Run("CREATE SLOT 'first' ON realm"), "+OK\r\n");
        if (std::string(operation.name) == "drop_slot") Reply(e.Run("CREATE SLOT 'second' ON realm"), "+OK\r\n");
        if (std::string(operation.name) == "create_slot_space") {
            Reply(e.Run("CREATE TABLE space (v u8) CHUNK 2 x 2 x 2 CHUNK COLUMNS (tag u8 NULL)"), "+OK\r\n");
            assert(e.Run("SET CHUNK 0 0 -1 IN space META tag = 3").front() == ':');
            Reply(e.Run("CREATE SLOT 'first' ON space"), "+OK\r\n");
        }
    }
    return e.catalog->Find("realm")->store_id();
}

void CheckListing(Engine& e, const Operation& operation, const MigrationRecord& record) {
    std::string expected = "*1\r\n%6\r\n";
    Protocol::AppendBulk(expected, "name"); Protocol::AppendBulk(expected, "once");
    Protocol::AppendBulk(expected, "applied_ms"); Protocol::AppendInteger(expected, record.applied_ms);
    Protocol::AppendBulk(expected, "user"); Protocol::AppendBulk(expected, "admin");
    Protocol::AppendBulk(expected, "statement"); Protocol::AppendBulk(expected, operation.statement);
    Protocol::AppendBulk(expected, "outcome"); Protocol::AppendBulk(expected, "applied");
    Protocol::AppendBulk(expected, "steps"); Protocol::AppendArrayHeader(expected, Steps(operation));
    // The fixture statements only use semicolons to separate steps.
    std::string_view remaining = operation.statement;
    while (true) {
        const auto separator = remaining.find("; ");
        Protocol::AppendBulk(expected, remaining.substr(0U, separator));
        if (separator == std::string_view::npos) break;
        remaining.remove_prefix(separator + 2U);
    }
    Reply(e.Run("SHOW MIGRATIONS"), expected);
}

void Check(const std::filesystem::path& root, const Operation& operation, const StoreId& before, bool applied) {
    Engine e(root, true);
    assert(!ReadMigrationJournal(root));
    const auto records = e.catalog->Migrations();
    assert(records.size() == (applied ? 1U : 0U));
    if (applied) {
        assert(records[0].name == "once" && records[0].statement == operation.statement && records[0].user == "admin");
        CheckListing(e, operation, records[0]);
        Reply(e.Run(std::string("MIGRATE 'once' ") + operation.statement), "+skipped\r\n");
        CheckListing(e, operation, records[0]);
    } else {
        Reply(e.Run("SHOW MIGRATIONS"), "*0\r\n");
    }
    const std::string name = operation.name;
    if (name == "create_slot_space") {
        // The slot record of a three-dimensional table keeps its dimensionality,
        // its three-axis area and the owner the migration decided.
        const auto space = e.catalog->Find("space");
        const auto slots = space->ListFeedSlots();
        assert(slots.size() == (applied ? 2U : 1U) && slots[0].name == "first" && slots[0].owner == "admin");
        const auto records = ReadFeedSlotRecords(root / "tables/space", space->store_id(), 3U);
        assert(records && records->dims == 3U && records->slots.size() == slots.size());
        assert(ReadLe16(LoadFile(root / "tables/space" / kFeedSlotsFileName), 4U) == 4U);
        if (applied) {
            const auto& filters = slots[1].filters;
            assert(slots[1].owner == "limited" && filters.chunks && filters.areas.size() == 1U && filters.areas[0].dims == 3U);
            assert(filters.areas[0].first.z == -1 && filters.areas[0].last.z == 1);
        }
        auto lease = space->Acquire();
        assert(lease && lease->store().ReadChunkState(ChunkCoord{0, 0, -1}).written);
        return;
    }
    const auto table = e.catalog->Find("realm");
    if (operation.cross_table) {
        const bool change = applied && name != "cross_noop";
        const bool with_slots = applied && name == "cross_slot";
        assert(table && table->store_id() == before);
        const auto realm = table->Info();
        assert(!realm.schema.pending && !ReadStoreManifest(root / "tables/realm")->schema.pending);
        assert(realm.schema.columns.size() == (change ? 2U : 1U));
        assert(realm.schema.columns.front().type.size == (with_slots ? 8U : 16U));
        if (change) assert(realm.schema.columns.back().name == "a");
        const auto grants = e.users->Find("limited")->grants;
        assert(grants.at("realm") == (change ? Right::kWrite : Right::kRead));
        assert(grants.contains("other") == with_slots);
        assert(e.Run("GET BLOCK 0 0 FROM realm COLUMNS v").find(":7\r\n") != std::string::npos);
        if (name == "cross_create") {
            const auto fresh = e.catalog->Find("fresh");
            assert(static_cast<bool>(fresh) == applied);
            if (fresh) assert(fresh->Info().schema.columns.back().name == "b");
        } else {
            const auto other = e.catalog->Require("other");
            assert(other->Info().schema.columns.size() == (change ? 2U : 1U));
            if (change) assert(other->Info().schema.columns.back().name == "b");
            assert(e.Run("GET BLOCK 0 0 0 FROM other COLUMNS v").find(":8\r\n") != std::string::npos);
            for (const auto& member : {table, other}) {
                const auto slots = member->ListFeedSlots();
                const auto seeded = name == "cross_slot" && member == table ? 1U : 0U;
                assert(slots.size() == seeded + (with_slots ? 1U : 0U));
                if (seeded != 0U) assert(slots.front().name == "first");
                if (with_slots) {
                    assert(slots.back().name == "second" && slots.back().filters.column_ids);
                    assert(slots.back().filters.column_ids->front() == member->Info().schema.columns.back().id);
                }
            }
        }
        return;
    }
    if (name == "unit_create") {
        // Every step or none: the table, its added column and the grant.
        assert(static_cast<bool>(table) == applied);
        assert(e.users->Find("limited")->grants.at("realm") == (applied ? Right::kWrite : Right::kRead));
        if (applied) {
            const auto info = table->Info();
            assert(info.schema.version == 2U && info.schema.columns.size() == 2U && info.schema.columns[1].name == "a");
            const auto image = ReadStoreManifest(root / "tables" / "realm");
            assert(image && image->store_id == table->store_id() && image->schema == info.schema);
            const auto catalog = ReadDataDirManifest(root);
            assert(catalog && catalog->commit_owner && image->commit_owner == catalog->commit_owner);
        } else {
            assert(!std::filesystem::exists(root / "tables" / "realm"));
        }
        return;
    }
    if (name.starts_with("unit_")) {
        assert(table && table->store_id() == before);
        const auto info = table->Info();
        assert(!info.schema.pending && !ReadStoreManifest(root / "tables" / "realm")->schema.pending);
        if (name == "unit_grants") {
            // GRANT and REVOKE steps only: one users change, no table file.
            assert(info.schema.version == 1U && info.schema.columns.size() == 1U);
            assert(e.users->Find("limited")->grants.at("realm") == (applied ? Right::kAdmin : Right::kRead));
            assert(e.Run("GET BLOCK 0 0 FROM realm COLUMNS v").find(":7\r\n") != std::string::npos);
            return;
        }
        const std::size_t seeded = name == "unit_drop_null" ? 2U : 1U;
        assert(info.schema.columns.size() == seeded + (applied ? 1U : 0U));
        if (applied) assert(info.schema.columns.back().name == "a");
        if (name == "unit_check") assert(info.schema.checks.size() == (applied ? 1U : 0U));
        if (name == "unit_drop_null") assert(info.schema.columns[1].name == "extra" && info.schema.columns[1].nullable != applied);
        if (name == "unit_alter") {
            assert(info.schema.columns.front().name == (applied ? "renamed" : "v"));
            assert(info.options.checkpoint_update_interval == (applied ? 64U : Config(root).default_options.checkpoint_update_interval));
        }
        if (name == "unit_narrow") assert(info.schema.columns.front().type.size == (applied ? 8U : 16U));
        if (name == "unit_slot") {
            const auto slots = table->ListFeedSlots();
            assert(slots.size() == (applied ? 2U : 1U) && slots[0].name == "first");
            if (applied) {
                const auto& filters = slots[1].filters;
                assert(slots[1].name == "second" && filters.column_ids && filters.column_ids->size() == 1U);
                assert(filters.column_ids->front() == info.schema.columns[1].id);
                assert(filters.areas.size() == 2U && filters.areas[0].first.x == 0 && filters.areas[1].first.x == 2);
            }
            assert(e.users->Find("limited")->grants.at("realm") == (applied ? Right::kWrite : Right::kRead));
        }
        const auto read = e.Run(name == "unit_alter" && applied ? "GET BLOCK 0 0 FROM realm COLUMNS renamed" : "GET BLOCK 0 0 FROM realm COLUMNS v");
        assert(read.find(":7\r\n") != std::string::npos);
        return;
    }
    if (name == "create") {
        assert(static_cast<bool>(table) == applied);
        if (applied) {
            const auto info = table->Info();
            assert(info.schema.version == 1U && info.schema.columns.size() == 1U);
            assert(info.schema.columns.front().name == "v" && info.schema.columns.front().type.size == 16U);
            assert(info.geometry.chunk_width_blocks == 2U && info.geometry.chunk_height_blocks == 2U);
            assert(info.geometry.large_chunk_width_chunks == 1U && info.geometry.large_chunk_height_chunks == 1U);
            const auto image = ReadStoreManifest(root / "tables" / "realm");
            assert(image && image->store_id == table->store_id());
        }
        return;
    }
    if (name == "drop") {
        assert(static_cast<bool>(table) != applied);
        assert(e.users->Find("limited")->grants.contains("realm") != applied);
        return;
    }
    assert(table && table->store_id() == before);
    const auto info = table->Info();
    if (name.starts_with("noop_")) {
        assert(info.schema.version == 1U && info.schema.columns.size() == 1U);
        assert(info.schema.columns.front().name == "v" && info.schema.columns.front().type.size == 16U);
        assert(e.users->Find("limited")->grants.at("realm") == Right::kRead);
        if (name.find("slot") != std::string::npos) {
            const auto slots = table->ListFeedSlots();
            assert(slots.size() == 1U && slots.front().name == "first");
        }
        assert(e.Run("GET BLOCK 0 0 FROM realm COLUMNS v").find(":7\r\n") != std::string::npos);
        assert(!e.catalog->Find("absent"));
        if (name == "noop_drop") assert(e.users->Find("limited")->grants.at("absent") == Right::kRead);
        return;
    }
    if (name == "add" || name == "rename" || name == "narrow" || name == "clamp") {
        assert(info.schema.version == (applied ? 2U : 1U));
        if (name == "add") assert(info.schema.columns.size() == (applied ? 2U : 1U));
        if (name == "rename") assert(info.schema.columns.front().name == (applied ? "renamed" : "v"));
        if (name == "narrow" || name == "clamp") assert(info.schema.columns.front().type.size == (applied ? 8U : 16U));
        if (name == "narrow" || name == "clamp")
            assert(!info.schema.pending && !ReadStoreManifest(root / "tables" / "realm")->schema.pending);
    } else if (name == "drop_column") {
        assert(info.schema.version == (applied ? 3U : 2U));
        assert(info.schema.columns.size() == (applied ? 1U : 2U));
    } else if (name == "option") {
        assert(info.options.checkpoint_update_interval == (applied ? 64U : Config(root).default_options.checkpoint_update_interval));
    } else if (name == "grant") {
        assert(e.users->Find("limited")->grants.at("realm") == (applied ? Right::kWrite : Right::kRead));
    } else if (name == "revoke") {
        assert(e.users->Find("limited")->grants.contains("realm") != applied);
    } else {
        const auto slots = table->ListFeedSlots();
        const auto expected = name.starts_with("create_slot") ? (applied ? 2U : 1U) : (applied ? 1U : 2U);
        assert(slots.size() == expected && slots[0].name == "first" && slots[0].owner == "admin");
        // Recovery publishes the owner the migration decided: its caller or OWNER.
        if (slots.size() == 2U) assert(slots[1].owner == (name == "create_slot_owner" ? "limited" : "admin"));
    }
    const auto read = e.Run(name == "rename" && applied ? "GET BLOCK 0 0 FROM realm COLUMNS renamed" : "GET BLOCK 0 0 FROM realm COLUMNS v");
    const auto value = name == "clamp" ? (applied ? 255U : 300U) : 7U;
    assert(read.find(":" + std::to_string(value) + "\r\n") != std::string::npos);
}

void Matrix(const std::string& executable) {
    std::size_t cases = 0;
    for (const auto& operation : kOperations) {
        std::vector<std::string> points{
            "CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_DECISION_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_MIGRATION_AFTER_DECISION_ONCE",
            "CHUNKDB_FAILPOINT_MIGRATION_DECISION_SYNC_FAIL_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_PENDING_REMOVE_ONCE",
            "CHUNKDB_FAILPOINT_CRASH_MIGRATION_AFTER_PENDING_REMOVE_ONCE"};
        if (operation.cross_table) {
            points.push_back("CHUNKDB_FAILPOINT_CRASH_MIGRATION_PREPARE_AFTER_RENAME_ONCE");
            points.push_back("CHUNKDB_FAILPOINT_CRASH_MIGRATION_LEDGER_AFTER_RENAME_ONCE");
        }
        for (std::size_t i = 0; i < operation.files; ++i) {
            const auto base = "CHUNKDB_FAILPOINT_CRASH_MIGRATION_FILE_" + std::to_string(i);
            points.push_back(base + "_BEFORE_PUBLISH_ONCE"); points.push_back(base + "_AFTER_PUBLISH_ONCE");
            points.push_back("CHUNKDB_FAILPOINT_MIGRATION_FILE_" + std::to_string(i) + "_SYNC_FAIL_ONCE");
        }
        if (operation.directory) {
            points.push_back("CHUNKDB_FAILPOINT_CRASH_MIGRATION_DIRECTORY_BEFORE_PUBLISH_ONCE");
            points.push_back("CHUNKDB_FAILPOINT_CRASH_MIGRATION_DIRECTORY_AFTER_PUBLISH_ONCE");
        }
        for (const auto& point : points) {
            test::ScopedTempDir dir("chunkdb-migration-crash");
            const auto before = Seed(dir.path(), operation);
            const bool no_op = std::string(operation.name).starts_with("noop_");
            const auto users_before = no_op ? LoadFile(dir.path() / "chunkdb.users") : std::vector<std::uint8_t>{};
            const auto table_before = no_op ? LoadFile(dir.path() / "tables/realm/table.manifest") : std::vector<std::uint8_t>{};
            const auto slots_before = no_op && std::string(operation.name).find("slot") != std::string::npos ?
                LoadFile(dir.path() / "tables/realm/chunkdb.slots") : std::vector<std::uint8_t>{};
            std::cout << operation.name << ' ' << point << '\n' << std::flush;
            assert(RunChild(executable, {"--crash", dir.path().string(), operation.name, point}) == 86);
            const bool applied = point != "CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_DECISION_ONCE" &&
                                 point != "CHUNKDB_FAILPOINT_CRASH_MIGRATION_PREPARE_AFTER_RENAME_ONCE";
            if (operation.cross_table) {
                assert(ReadMigrationRecords(dir.path()).size() == (applied ? 1U : 0U));
                if (point != "CHUNKDB_FAILPOINT_CRASH_MIGRATION_AFTER_PENDING_REMOVE_ONCE") {
                    const auto journal = ReadMigrationJournal(dir.path());
                    assert(journal && journal->cross_table() && journal->files.size() == operation.files + 1U);
                    const auto state = ValidateMigrationJournal(dir.path(), *journal);
                    assert(state == (applied ? MigrationJournalState::kDecided : MigrationJournalState::kPrepared));
                }
            }
            std::optional<StoreId> planned_id;
            if (const auto pending = ReadMigrationJournal(dir.path())) planned_id = pending->table_id;
            Check(dir.path(), operation, before, applied);
            if (no_op) {
                assert(LoadFile(dir.path() / "chunkdb.users") == users_before);
                assert(LoadFile(dir.path() / "tables/realm/table.manifest") == table_before);
                if (!slots_before.empty()) assert(LoadFile(dir.path() / "tables/realm/chunkdb.slots") == slots_before);
            }
            const auto first_image = ReadStoreManifest(dir.path() / "tables" / "realm");
            Check(dir.path(), operation, before, applied);
            if ((std::string(operation.name) == "create" || std::string(operation.name) == "unit_create") && applied) {
                const auto second_image = ReadStoreManifest(dir.path() / "tables" / "realm");
                assert(first_image && second_image && first_image->store_id == second_image->store_id);
                if (planned_id) assert(first_image->store_id == *planned_id);
            }
            ++cases;
        }
    }
    std::cout << "migration crash cases: " << cases << '\n';
}

void UnitBoundaries(const std::string& executable) {
    for (const auto& operation : kOperations) {
        const auto steps = Steps(operation);
        if (steps < 2U) continue;
        for (std::size_t step = 1U; step <= steps; ++step) {
            test::ScopedTempDir dir("chunkdb-migration-unit-crash");
            const auto before = Seed(dir.path(), operation);
            const auto point = "CHUNKDB_FAILPOINT_CRASH_MIGRATION_UNIT_STEP_" + std::to_string(step) + "_ONCE";
            std::cout << operation.name << ' ' << point << '\n' << std::flush;
            assert(RunChild(executable, {"--crash", dir.path().string(), operation.name, point}) == 86);
            assert(!ReadMigrationJournal(dir.path()));
            if (std::string_view(operation.name) == "unit_create") {
                const auto staging = dir.path() / ".chunkdb.staging";
                const bool staged = std::filesystem::exists(staging) && !std::filesystem::is_empty(staging);
                // CREATE and ALTER stop while the manifest is in memory. GRANT runs after staging.
                assert(staged == (step == steps));
            }
            Check(dir.path(), operation, before, false);
            {
                Engine e(dir.path(), true);
                Reply(e.Run(std::string("MIGRATE 'once' ") + operation.statement), "+applied\r\n");
            }
            Check(dir.path(), operation, before, true);
        }
    }
}

int RecoverAddUntilManifestSync(const std::filesystem::path& root) {
    bool decision_file = false;
    bool decision_name = false;
    SetFileSyncObserverForTests([&](const auto& path) {
        if (path == root / kMigrationPendingFileName) decision_file = true;
    });
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == root && decision_file) decision_name = true;
        // A durable table directory alone does not preserve the journal
        // rename in the root. Stop here, before the ledger is published.
        if (path == root / "tables/realm") ExitAbruptly(decision_name ? 86 : 87);
    });
    RecoverMigrations(root, AccessMode::kReadWrite);
    return 3;
}

void RecoveryAfterUnsyncedDecision(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-migration-decision-recovery");
    const auto operation = Find("add");
    const auto before = Seed(dir.path(), operation);
    const auto manifest = StoreManifestPath(dir.path() / "tables/realm");
    const auto original = LoadFile(manifest);
    assert(RunChild(executable, {"--crash", dir.path().string(), operation.name,
        "CHUNKDB_FAILPOINT_MIGRATION_DECISION_SYNC_FAIL_ONCE"}) == 86);
    const auto pending = dir.path() / kMigrationPendingFileName;
    const auto decision = LoadFile(pending);
    for (const auto* point : {"CHUNKDB_FAILPOINT_FULL_SYNC_FILE_FAIL_ONCE",
                              "CHUNKDB_FAILPOINT_FULL_SYNC_DIRECTORY_FAIL_ONCE"}) {
        txn_test::ScopedEnv failure(point, "1");
        bool refused = false;
        try { RecoverMigrations(dir.path(), AccessMode::kReadWrite); }
        catch (const SyncFailedError&) { refused = true; }
        assert(refused && LoadFile(manifest) == original && LoadFile(pending) == decision);
        assert(ReadMigrationRecords(dir.path()).empty());
    }
    assert(RunChild(executable, {"--recover-add", dir.path().string()}) == 86);
    assert(LoadFile(manifest) != original && LoadFile(pending) == decision);
    assert(ReadMigrationRecords(dir.path()).empty());
    Check(dir.path(), operation, before, true);
}

void RecoveryCrash(const std::string& executable) {
    for (const auto& operation : kOperations) {
        test::ScopedTempDir dir("chunkdb-migration-recovery-crash");
        const auto before = Seed(dir.path(), operation);
        assert(RunChild(executable, {"--crash", dir.path().string(), operation.name,
            "CHUNKDB_FAILPOINT_CRASH_MIGRATION_AFTER_DECISION_ONCE"}) == 86);
        const auto image = LoadFile(dir.path() / kMigrationPendingFileName);
        auto read_only = Config(dir.path()); read_only.access_mode = AccessMode::kReadOnly;
        bool refused = false;
        try { TableCatalog catalog(read_only); } catch (const std::runtime_error&) { refused = true; }
        assert(refused && LoadFile(dir.path() / kMigrationPendingFileName) == image);
        auto multi = Config(dir.path()); multi.allow_multiple_processes = true;
        refused = false;
        try { TableCatalog catalog(multi); } catch (const std::runtime_error&) { refused = true; }
        assert(refused && LoadFile(dir.path() / kMigrationPendingFileName) == image);
        const auto replacements = operation.cross_table ? operation.files : 1U;
        for (std::size_t i = 0; i < replacements; ++i) {
            const auto point = "CHUNKDB_FAILPOINT_CRASH_MIGRATION_FILE_" + std::to_string(i) + "_AFTER_PUBLISH_ONCE";
            assert(RunChild(executable, {"--recover", dir.path().string(), operation.name, point}) == 86);
            assert(LoadFile(dir.path() / kMigrationPendingFileName) == image);
        }
        Check(dir.path(), operation, before, true);
        Check(dir.path(), operation, before, true);
    }
}

[[noreturn]] void RejectUnitsChild(const std::filesystem::path& root) {
    Engine e(root, true);
    txn_test::ScopedEnv step("CHUNKDB_FAILPOINT_CRASH_MIGRATION_UNIT_STEP_1_ONCE", "1");
    txn_test::ScopedEnv decision("CHUNKDB_FAILPOINT_CRASH_MIGRATION_BEFORE_DECISION_ONCE", "1");
    struct Case { const char* statement; const char* code; const char* detail; };
    const Case cases[] = {
        {"SET BLOCK 0 0 IN realm v = 9; DELETE BLOCK 0 0 FROM other", "SYNTAX", "MIGRATE step 1 must be"},
        {"ALTER TABLE realm ADD COLUMN extra u8 NULL; SET BLOCK 0 0 IN other v = 9", "SYNTAX", "MIGRATE step 2 must be"},
        {"TRUNCATE TABLE realm", "SYNTAX", "MIGRATE step 1 at column"},
        {"ALTER TABLE realm ADD COLUMN extra u8 NULL; TRUNCATE TABLE other", "SYNTAX", "MIGRATE step 2 at column"},
        {"ALTER TABLE realm ADD COLUMN extra u8 NULL; DROP TABLE other",
            "INVALID_ARGUMENT", "run DROP TABLE as a migration of its own"},
        {"GRANT WRITE ON realm TO limited; REVOKE READ ON other FROM limited",
            "INVALID_ARGUMENT", "use one grant target"},
        {"CREATE SLOT 'second' ON realm; GRANT WRITE ON other TO limited",
            "INVALID_ARGUMENT", "outside the migration's tables"},
    };
    for (const auto& test : cases) {
        const auto reply = e.Run(std::string("MIGRATE 'refused' ") + test.statement);
        Error(reply, test.code);
        assert(reply.find(test.detail) != std::string::npos);
        Reply(e.Run("SHOW MIGRATIONS"), "*0\r\n");
        assert(!ReadMigrationJournal(root));
    }
    // Distinct from a crash at a preparation or decision failpoint.
    ExitAbruptly(87);
}

void RejectedUnitsLeaveNoChanges(const std::string& executable) {
    test::ScopedTempDir dir("chunkdb-migration-rejected-units");
    std::string first_block, second_block;
    {
        Engine e(dir.path(), true);
        e.users->Create("limited", scram::MakeVerifier("pw", crypto::RandomBytes(16), scram::kMinIterations), false);
        e.users->Grant("limited", "realm", Right::kRead);
        e.users->Grant("limited", "other", Right::kRead);
        Reply(e.Run(kCreate), "+OK\r\n");
        Reply(e.Run("CREATE TABLE other (v u8) CHUNK 2 x 2"), "+OK\r\n");
        assert(e.Run("SET BLOCK 0 0 IN realm v = 7").front() == ':');
        assert(e.Run("SET BLOCK 0 0 IN other v = 8").front() == ':');
        Reply(e.Run("FLUSH WAL"), "+OK\r\n");
        first_block = e.Run("GET BLOCK 0 0 FROM realm COLUMNS v");
        second_block = e.Run("GET BLOCK 0 0 FROM other COLUMNS v");
        assert(first_block.find(":7\r\n") != std::string::npos);
        assert(second_block.find(":8\r\n") != std::string::npos);
    }
    const auto manifest = [&](const char* name) { return LoadFile(StoreManifestPath(dir.path() / "tables" / name)); };
    const auto first_manifest = manifest("realm");
    const auto second_manifest = manifest("other");
    const auto users = LoadFile(dir.path() / "chunkdb.users");
    assert(RunChild(executable, {"--reject-units", dir.path().string()}) == 87);
    Engine e(dir.path(), true);
    Reply(e.Run("SHOW MIGRATIONS"), "*0\r\n");
    assert(!ReadMigrationJournal(dir.path()));
    assert(manifest("realm") == first_manifest && manifest("other") == second_manifest);
    assert(LoadFile(dir.path() / "chunkdb.users") == users);
    assert(e.catalog->Find("realm")->ListFeedSlots().empty());
    Reply(e.Run("GET BLOCK 0 0 FROM realm COLUMNS v"), first_block);
    Reply(e.Run("GET BLOCK 0 0 FROM other COLUMNS v"), second_block);
}

}  // namespace
int main(int argc, char** argv) {
    if (argc == 2 && std::string(argv[1]) == "--unit-boundaries") { UnitBoundaries(argv[0]); return 0; }
    if (argc == 5 && std::string(argv[1]) == "--crash") return CrashChild(argv[2], Find(argv[3]), argv[4]);
    if (argc == 3 && std::string(argv[1]) == "--recover-add") return RecoverAddUntilManifestSync(argv[2]);
    if (argc == 5 && std::string(argv[1]) == "--recover") {
        txn_test::ScopedEnv armed(argv[4], "1");
        Engine e(argv[2], true);
        return 3;
    }
    if (argc == 3 && std::string(argv[1]) == "--reject-units") RejectUnitsChild(argv[2]);
    RejectedUnitsLeaveNoChanges(argv[0]);
    RecoveryAfterUnsyncedDecision(argv[0]);
    Matrix(argv[0]); RecoveryCrash(argv[0]);
}
