// Tables (#41): a data directory holds named tables, each with its own
// geometry and options, sharing one writer lock and one cache budget.

#include <atomic>
#include <barrier>
#include <future>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <new>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "change_feed.hpp"
#include "chunkdb/chunk_store.hpp"
#include "checkpoint.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "store_manifest.hpp"
#include "statement_control.hpp"
#include "populated_index_format.hpp"
#include "feature_flags.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_coordinate_index.hpp"
#include "test_utils.hpp"
#include "catalog_test_utils.hpp"
#include "maintenance_pool.hpp"

namespace {

using chunkdb::CatalogConfig;
using chunkdb::GeometryConfig;
using chunkdb::TableCatalog;
using chunkdb::TableOptions;

constexpr GeometryConfig kDefaultGeometry{
    .large_chunk_width_chunks = 4,
    .large_chunk_height_chunks = 4,
    .chunk_width_blocks = 8,
    .chunk_height_blocks = 8,
    .block_bits = 4,
};

constexpr GeometryConfig kTerrainGeometry{
    .large_chunk_width_chunks = 2,
    .large_chunk_height_chunks = 3,
    .chunk_width_blocks = 16,
    .chunk_height_blocks = 4,
    .block_bits = 9,
};

CatalogConfig Config(const std::filesystem::path& data_dir) {
    CatalogConfig config;
    config.data_dir = data_dir;
    return config;
}

bool Contains(const std::string& text, const std::string& part) {
    return text.find(part) != std::string::npos;
}

template <typename Fn>
std::string ErrorOf(Fn&& fn) {
    try {
        fn();
    } catch (const std::exception& e) {
        return e.what();
    }
    return {};
}

std::vector<std::string> Names(const std::filesystem::path& dir) {
    std::vector<std::string> names;
    if (!std::filesystem::exists(dir)) {
        return names;
    }
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        names.push_back(entry.path().filename().string());
    }
    std::sort(names.begin(), names.end());
    return names;
}

void WriteBits(TableCatalog& catalog, const std::string& table, std::int64_t x, std::int64_t y,
               const std::string& bits) {
    auto handle = catalog.Find(table);
    assert(handle != nullptr);
    auto lease = handle->Acquire();
    assert(lease.has_value());
    lease->store().SetBlockBits(x, y, bits);
}

std::string ReadBits(TableCatalog& catalog, const std::string& table, std::int64_t x,
                     std::int64_t y) {
    auto handle = catalog.Find(table);
    assert(handle != nullptr);
    auto lease = handle->Acquire();
    assert(lease.has_value());
    return lease->store().GetBlockBits(x, y);
}

// An entry of tables/ with a table name that is a symlink is skipped with a
// warning in a catalog without commit_groups, as before owners existed, and
// refuses opening in a catalog with them.
void TestSymlinkedTableEntry() {
#ifndef _WIN32
    chunkdb::test::ScopedTempDir ungrouped("chunkdb-catalog-link-ungrouped");
    const auto plain = std::filesystem::canonical(ungrouped.path());
    chunkdb::DataDirManifest manifest{.data_dir_id = chunkdb::NewStoreId(), .options = {}};
    {
        const auto bytes = chunkdb::SerializeDataDirManifest(manifest);
        std::ofstream out(chunkdb::DataDirManifestPath(plain), std::ios::binary);
        out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    }
    std::filesystem::create_directories(plain / "tables");
    std::filesystem::create_directories(plain / "elsewhere");
    std::filesystem::create_directory_symlink(plain / "elsewhere", plain / "tables" / "linked");
    {
        TableCatalog catalog(Config(plain));
        assert(catalog.Find("linked") == nullptr);
    }
    chunkdb::test::ScopedTempDir grouped("chunkdb-catalog-link-grouped");
    const auto owned = std::filesystem::canonical(grouped.path());
    { TableCatalog catalog(Config(owned)); }
    assert((chunkdb::ReadDataDirManifest(owned)->features.incompat & chunkdb::kFeatureCommitGroups) != 0U);
    std::filesystem::create_directories(owned / "elsewhere");
    std::filesystem::create_directory_symlink(owned / "elsewhere", owned / "tables" / "linked");
    assert(Contains(ErrorOf([&] { TableCatalog catalog(Config(owned)); }), "redirected managed table directory"));
#endif
}

void TestInterruptedOperationsRequireWriterLockForCleanup() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-interrupted-operations");
    const auto exclusive = Config(dir.path());
    { TableCatalog catalog(exclusive); }

    const auto staging = dir.path() / ".chunkdb.staging" / "creating.0123456789abcdef";
    const auto dropped = dir.path() / ".chunkdb.dropped" / "dropping.0123456789abcdef";
    for (const auto& operation : {staging, dropped}) {
        std::filesystem::create_directories(operation);
        std::ofstream(operation / "sentinel") << "in use";
    }
    auto shared = exclusive;
    shared.allow_multiple_processes = true;
    {
        TableCatalog catalog(shared);
        assert(std::filesystem::is_regular_file(staging / "sentinel"));
        assert(std::filesystem::is_regular_file(dropped / "sentinel"));
    }
    {
        TableCatalog catalog(exclusive);
        assert(!std::filesystem::exists(staging));
        assert(!std::filesystem::exists(dropped));
    }
}

void TestMixedWriterModesCannotRaceTablePublication() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-mixed-writers");
    const auto exclusive = Config(dir.path());
    auto shared = exclusive;
    shared.allow_multiple_processes = true;
    const auto active_writer = "already has an active writer";
    {
        TableCatalog writer(shared);
        // A second shared writer can join the newly initialized catalog.
        TableCatalog peer(shared);
        bool entered = false;
        bool observed_stage = false;
        const auto staging = dir.path() / ".chunkdb.staging";
        chunkdb::ScopedDecisionHook hook([&] {
            const auto before = Names(staging);
            assert(before.size() == 1U && before.front().starts_with("creating."));
            assert(Contains(ErrorOf([&] { TableCatalog cleanup(exclusive); }), active_writer));
            assert(Names(staging) == before);
            observed_stage = true;
        }, entered);
        assert(writer.Create("creating", kDefaultGeometry, writer.default_options()));
        assert(entered && observed_stage && writer.Find("creating"));
    }
    {
        TableCatalog writer(exclusive);
        assert(writer.Find("creating"));
        assert(Contains(ErrorOf([&] { TableCatalog peer(shared); }), active_writer));
    }
}

void TestNewDataDirectoryStartsEmpty() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-new");
    {
        TableCatalog catalog(Config(dir.path()));
        assert(catalog.TableCount() == 0U);
        assert(catalog.List().empty());
        assert(catalog.Find("default") == nullptr);
    }
    assert(std::filesystem::is_regular_file(dir.path() / "chunkdb.manifest"));
    assert(Names(dir.path() / "tables").empty());
    for (const auto& name : Names(dir.path())) {
        assert(name == "chunkdb.manifest" || name == "tables" || name == ".chunkdb.lock" ||
               name == ".chunkdb.staging" || name == "chunkdb.groups.owner");
    }
    const auto manifest = chunkdb::ReadDataDirManifest(dir.path());
    assert(manifest && manifest->commit_owner);
    chunkdb::CommitOwnerRoot inactive; inactive.scope = *manifest->commit_owner;
    assert(chunkdb::ParseCommitOwnerRoot(chunkdb::LoadFile(dir.path() / "chunkdb.groups.owner"),
        *manifest->commit_owner) == inactive);
    { TableCatalog reopened(Config(dir.path())); assert(reopened.TableCount() == 0U); }
    auto read_only = Config(dir.path());
    read_only.access_mode = chunkdb::AccessMode::kReadOnly;
    { TableCatalog reader(read_only); assert(reader.List().empty()); }
    // "default" is an ordinary name: its geometry comes from explicit creation.
    {
        TableCatalog catalog(Config(dir.path()));
        (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
        WriteBits(catalog, "default", 3, -5, "1011");
    }
    TableCatalog reopened(Config(dir.path()));
    assert(reopened.TableCount() == 1U);
    assert(chunkdb::SameGeometry(reopened.Find("default")->geometry().config(), kDefaultGeometry));
    assert(ReadBits(reopened, "default", 3, -5) == "1011");
}

void TestTablesWithDifferentGeometry() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-two");
    chunkdb::StoreId terrain_id{};
    {
        TableCatalog catalog(Config(dir.path()));
        (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
        TableOptions options;
        options.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
        options.checkpoint_update_interval = 7;
        const auto terrain = catalog.Create("terrain", kTerrainGeometry, options);
        terrain_id = terrain->store_id();
        assert(terrain_id != catalog.Find("default")->store_id());
        WriteBits(catalog, "terrain", -40, 17, "110011001");
        WriteBits(catalog, "default", -40, 17, "0110");
        // Same coordinates, independent worlds.
        assert(ReadBits(catalog, "terrain", -40, 17) == "110011001");
        assert(ReadBits(catalog, "default", -40, 17) == "0110");
    }
    TableCatalog reopened(Config(dir.path()));
    const auto tables = reopened.List();
    assert(tables.size() == 2U);
    assert(tables[0].name == "default" && tables[1].name == "terrain");
    assert(chunkdb::SameGeometry(tables[1].geometry, kTerrainGeometry));
    assert(tables[1].store_id == terrain_id);
    assert(tables[1].options.durability_mode == chunkdb::DurabilityMode::kFsyncWal);
    assert(tables[1].options.checkpoint_update_interval == 7U);
    assert(ReadBits(reopened, "terrain", -40, 17) == "110011001");
    assert(ReadBits(reopened, "default", -40, 17) == "0110");
    {
        auto lease = reopened.Find("terrain")->Acquire();
        assert(lease->store().durability_mode() == chunkdb::DurabilityMode::kFsyncWal);
    }
}

void TestTableNames() {
    for (const std::string& valid : std::vector<std::string>{
             "a", "0", "terrain", "world_2", "my-table", "com", "com10", "lpt", "connect",
             std::string(64, 'x')}) {
        assert(chunkdb::IsValidTableName(valid));
    }
    for (const std::string& invalid : std::vector<std::string>{
             "", "Terrain", "-x", "_x", "a.b", "a b", "a/b", "..", "con", "nul", "aux", "prn",
             "com1", "lpt9", std::string(65, 'x'), "t\xc3\xa9"}) {
        assert(!chunkdb::IsValidTableName(invalid));
    }

    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-names");
    TableCatalog catalog(Config(dir.path()));
    (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
    assert(Contains(ErrorOf([&] { (void)catalog.Create("Bad", kTerrainGeometry, {}); }),
                    "invalid table name"));
    bool exists = false;
    try {
        (void)catalog.Create("default", kTerrainGeometry, {});
    } catch (const chunkdb::TableExistsError&) {
        exists = true;
    }
    assert(exists);
    GeometryConfig bad = kTerrainGeometry;
    bad.block_bits = 0;
    assert(!ErrorOf([&] { (void)catalog.Create("bad", bad, {}); }).empty());
    TableOptions bad_options;
    bad_options.checkpoint_wal_bytes = 0;
    assert(Contains(ErrorOf([&] { (void)catalog.Create("bad", kTerrainGeometry, bad_options); }),
                    "checkpoint_wal_bytes"));
    // Refused creates leave nothing behind.
    assert(Names(dir.path() / "tables") == std::vector<std::string>{"default"});
    assert(Names(dir.path() / ".chunkdb.staging").empty());
}

// A table that reached tables/ but could not be made durable is taken back
// out: the command fails and the name stays free.
void TestCreateUndoneWhenNotDurable() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-create-undo");
    TableCatalog catalog(Config(dir.path()));
#ifdef _WIN32
    _putenv_s("CHUNKDB_FAILPOINT_TABLE_CREATE_SYNC_FAIL_ONCE", "1");
#else
    setenv("CHUNKDB_FAILPOINT_TABLE_CREATE_SYNC_FAIL_ONCE", "1", 1);
#endif
    assert(Contains(ErrorOf([&] { (void)catalog.Create("terrain", kTerrainGeometry, {}); }),
                    "injected directory sync failure"));
    assert(catalog.Find("terrain") == nullptr);
    assert(!std::filesystem::exists(dir.path() / "tables" / "terrain"));
    assert(Names(dir.path() / ".chunkdb.dropped").empty());
    const auto created = catalog.Create("terrain", kTerrainGeometry, {});
    assert(created != nullptr);
}

// What serving a created table needs is allocated before the table reaches
// tables/, and a failure while it is served is undone like a failed sync.
void TestCreateUndoneWhenNotServed() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-create-serve");
    TableCatalog catalog(Config(dir.path()));
    const auto create_fails = [&](const char* failpoint) {
#ifdef _WIN32
        _putenv_s(failpoint, "1");
#else
        setenv(failpoint, "1", 1);
#endif
        bool failed = false;
        try {
            (void)catalog.Create("terrain", kTerrainGeometry, {});
        } catch (const std::bad_alloc&) {
            failed = true;
        }
        assert(failed);
        assert(catalog.Find("terrain") == nullptr);
        assert(!catalog.Fence("terrain"));
        assert(!std::filesystem::exists(dir.path() / "tables" / "terrain"));
        assert(Names(dir.path() / ".chunkdb.staging").empty());
        assert(Names(dir.path() / ".chunkdb.dropped").empty());
    };
    create_fails("CHUNKDB_FAILPOINT_TABLE_FENCE_ALLOC_FAIL_ONCE");
    create_fails("CHUNKDB_FAILPOINT_TABLE_CREATE_SERVE_ALLOC_FAIL_ONCE");
    const auto created = catalog.Create("terrain", kTerrainGeometry, {});
    assert(created != nullptr && catalog.Find("terrain") == created);
    WriteBits(catalog, "terrain", 1, 1, "110000011");
    assert(ReadBits(catalog, "terrain", 1, 1) == "110000011");
}

// A created table leaves tables/, or its name is fenced, before the failure
// is logged: a log line that cannot be written does not keep the table there.
void TestCreateUndoneBeforeItsLog() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-create-undo-log");
    TableCatalog catalog(Config(dir.path()));
    struct FailingErrorLog {
        FailingErrorLog() {
            chunkdb::SetLogSinkForTests([](const std::string& line) {
                if (line.find(" ERROR ") != std::string::npos) throw std::bad_alloc();
            });
        }
        ~FailingErrorLog() { chunkdb::ResetLogSinkForTests(); }
    };
    const auto set = [](const char* failpoint) {
#ifdef _WIN32
        _putenv_s(failpoint, "1");
#else
        setenv(failpoint, "1", 1);
#endif
    };
    {
        FailingErrorLog log;
        set("CHUNKDB_FAILPOINT_TABLE_CREATE_SYNC_FAIL_ONCE");
        assert(!ErrorOf([&] { (void)catalog.Create("terrain", kTerrainGeometry, {}); }).empty());
    }
    assert(catalog.Find("terrain") == nullptr);
    assert(!catalog.Fence("terrain"));
    assert(!std::filesystem::exists(dir.path() / "tables" / "terrain"));
    {
        FailingErrorLog log;
        set("CHUNKDB_FAILPOINT_TABLE_CREATE_SYNC_FAIL_ONCE");
        set("CHUNKDB_FAILPOINT_TABLE_CREATE_UNDO_FAIL_ONCE");
        assert(!ErrorOf([&] { (void)catalog.Create("terrain", kTerrainGeometry, {}); }).empty());
    }
    assert(catalog.Find("terrain") == nullptr);
    assert(catalog.Fence("terrain"));
    assert(std::filesystem::exists(dir.path() / "tables" / "terrain"));
    catalog.RecoverTable("terrain");
    WriteBits(catalog, "terrain", 1, 1, "110000011");
    assert(ReadBits(catalog, "terrain", 1, 1) == "110000011");
}

// A created table is served before its success is logged: a log line that
// cannot be written does not turn the CREATE into a failure.
void TestCreateSucceedsWhenItsLogFails() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-create-log");
    TableCatalog catalog(Config(dir.path()));
    std::shared_ptr<chunkdb::Table> created;
    const auto level = chunkdb::GetLogLevel();
    chunkdb::SetLogLevel(chunkdb::LogLevel::kInfo);
    chunkdb::SetLogSinkForTests([](const std::string& line) {
        if (line.find("table created") != std::string::npos) throw std::bad_alloc();
    });
    const auto error = ErrorOf([&] { created = catalog.Create("terrain", kTerrainGeometry, {}); });
    chunkdb::ResetLogSinkForTests();
    chunkdb::SetLogLevel(level);
    assert(error.empty());
    assert(created != nullptr && catalog.Find("terrain") == created);
    WriteBits(catalog, "terrain", 1, 1, "110000011");
    assert(ReadBits(catalog, "terrain", 1, 1) == "110000011");
}

void TestDrop() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-drop");
    {
        TableCatalog catalog(Config(dir.path()));
        (void)catalog.Create("scratch", kTerrainGeometry, {});
        WriteBits(catalog, "scratch", 1, 1, "111111111");
        const auto handle = catalog.Find("scratch");

        catalog.Drop("scratch");
        assert(catalog.Find("scratch") == nullptr);
        assert(!handle->Acquire().has_value());
        assert(!std::filesystem::exists(dir.path() / "tables" / "scratch"));
        assert(Names(dir.path() / ".chunkdb.dropped").empty());
        bool not_found = false;
        try {
            catalog.Drop("scratch");
        } catch (const chunkdb::TableNotFoundError&) {
            not_found = true;
        }
        assert(not_found);

        // A new table of the same name is another table: the old handle stays
        // gone, and the data is not resurrected.
        GeometryConfig other = kTerrainGeometry;
        other.block_bits = 3;
        const auto recreated = catalog.Create("scratch", other, {});
        assert(recreated->store_id() != handle->store_id());
        assert(!handle->Acquire().has_value());
        {
            auto lease = recreated->Acquire();
            assert(!lease->store().BlockExists(1, 1));
        }

        // The last drop stays empty across writer and read-only reopen.
        catalog.Drop("scratch");
        assert(catalog.TableCount() == 0U);
    }
    { TableCatalog reopened(Config(dir.path())); assert(reopened.List().empty()); }
    auto config = Config(dir.path());
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    TableCatalog reader(config);
    assert(reader.TableCount() == 0U);
    assert(reader.Find("default") == nullptr);
}

void TestDropWaitsForRunningCommands() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-drop-wait");
    TableCatalog catalog(Config(dir.path()));
    (void)catalog.Create("busy", kTerrainGeometry, {});
    const auto handle = catalog.Find("busy");
    std::atomic<bool> dropped{false};
    std::thread dropper;
    {
        auto lease = handle->Acquire();
        assert(lease.has_value());
        dropper = std::thread([&] {
            catalog.Drop("busy");
            dropped.store(true);
        });
        // The drop cannot finish while the command holds its lease, and the
        // store stays usable until the command ends.
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        assert(!dropped.load());
        lease->store().SetBlockBits(0, 0, "101010101");
    }
    dropper.join();
    assert(dropped.load());
    assert(!handle->Acquire().has_value());
}

// A command that arrives while a drop waits for running commands waits too,
// and then finds the table gone.
void TestAcquireDuringDropWaitsThenFails() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-drop-acquire");
    TableCatalog catalog(Config(dir.path()));
    (void)catalog.Create("busy", kTerrainGeometry, {});
    const auto handle = catalog.Find("busy");
    std::atomic<int> late_result{-1};  // -1 pending, 0 gone, 1 leased
    std::thread dropper;
    std::thread late;
    {
        auto lease = handle->Acquire();
        dropper = std::thread([&] { catalog.Drop("busy"); });
        // Give the drop time to mark the table busy (it then blocks on this
        // lease), then start a command.
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        late = std::thread([&] {
            auto late_lease = handle->Acquire();
            late_result.store(late_lease.has_value() ? 1 : 0);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        assert(late_result.load() == -1);
    }
    dropper.join();
    late.join();
    assert(late_result.load() == 0);
}

// Option changes and drops never leave a table busy: whatever fails, the
// table is served again or taken out of service, and commands do not hang.
void TestFailedTableOperationsDoNotHang() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-failures");
    TableCatalog catalog(Config(dir.path()));
    (void)catalog.Create("terrain", kTerrainGeometry, {});
    WriteBits(catalog, "terrain", 4, 4, "110000011");
    const auto manifest = dir.path() / "tables" / "terrain" / "table.manifest";

    // A damaged manifest fails TABLESET before anything changes.
    std::ifstream in(manifest, std::ios::binary);
    std::vector<char> good((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    in.close();
    {
        auto damaged = good;
        damaged[20] ^= 0x01;
        std::ofstream(manifest, std::ios::binary | std::ios::trunc)
            .write(damaged.data(), static_cast<std::streamsize>(damaged.size()));
    }
    chunkdb::TableOptionsUpdate update;
    update.checkpoint_update_interval = 9;
    assert(Contains(ErrorOf([&] { catalog.SetOptions("terrain", update); }), "damaged"));
    assert(ReadBits(catalog, "terrain", 4, 4) == "110000011");
    std::ofstream(manifest, std::ios::binary | std::ios::trunc)
        .write(good.data(), static_cast<std::streamsize>(good.size()));

    // A drop that fails before its rename serves the table again.
#ifdef _WIN32
    _putenv_s("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE", "1");
#else
    setenv("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE", "1", 1);
#endif
    assert(Contains(ErrorOf([&] { catalog.Drop("terrain"); }), "injected failure"));
    assert(ReadBits(catalog, "terrain", 4, 4) == "110000011");

    // A table whose new store cannot open is fenced until recovery.
    // Connections holding the old handle stop waiting for it.
    const auto handle = catalog.Find("terrain");
#ifdef _WIN32
    _putenv_s("CHUNKDB_FAILPOINT_TABLESET_REOPEN_FAIL_ONCE", "1");
#else
    setenv("CHUNKDB_FAILPOINT_TABLESET_REOPEN_FAIL_ONCE", "1", 1);
#endif
    assert(Contains(ErrorOf([&] { catalog.SetOptions("terrain", update); }), "injected failure"));
    assert(!handle->Acquire().has_value());
    assert(catalog.Find("terrain") == nullptr);
    assert(catalog.Fence("terrain"));
    try {
        catalog.WalBarrier();
        assert(false);
    } catch (const chunkdb::TableFencedError& error) {
        assert(Contains(error.what(), "RECOVER TABLE terrain"));
    }
    catalog.RecoverTable("terrain");
    catalog.WalBarrier();
    assert(ReadBits(catalog, "terrain", 4, 4) == "110000011");
}

// A failure to allocate the fallback of an option change comes before the
// manifest is replaced: the table keeps serving its old options.
void TestSetOptionsFenceAllocationFailureKeepsTable() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-fence-alloc");
    TableCatalog catalog(Config(dir.path()));
    (void)catalog.Create("terrain", kTerrainGeometry, {});
    WriteBits(catalog, "terrain", 4, 4, "110000011");
    const auto handle = catalog.Find("terrain");
    const auto manifest_path = chunkdb::StoreManifestPath(dir.path() / "tables" / "terrain");
    const auto read_manifest = [&] {
        std::ifstream in(manifest_path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), {});
    };
    const auto manifest = read_manifest();
    assert(!manifest.empty());
    const auto interval = handle->Info().options.checkpoint_update_interval;
    chunkdb::TableOptionsUpdate update;
    update.checkpoint_update_interval = interval + 7U;
#ifdef _WIN32
    _putenv_s("CHUNKDB_FAILPOINT_TABLE_FENCE_ALLOC_FAIL_ONCE", "1");
#else
    setenv("CHUNKDB_FAILPOINT_TABLE_FENCE_ALLOC_FAIL_ONCE", "1", 1);
#endif
    bool failed = false;
    try {
        catalog.SetOptions("terrain", update);
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    assert(failed);
    // Not left busy: commands on it would wait until a restart.
    assert(!chunkdb::FeedTestAccess::WaitLingerDraining(*handle, std::chrono::milliseconds(0)));
    assert(catalog.Find("terrain") == handle);
    assert(!catalog.Fence("terrain"));
    assert(handle->Info().options.checkpoint_update_interval == interval);
    assert(read_manifest() == manifest);
    assert(ReadBits(catalog, "terrain", 4, 4) == "110000011");
    catalog.SetOptions("terrain", update);
    assert(handle->Info().options.checkpoint_update_interval == interval + 7U);
}

// A failure to allocate the fallback of a drop comes before the table is
// closed: the table keeps serving.
void TestDropFenceAllocationFailureKeepsTable() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-drop-fence-alloc");
    TableCatalog catalog(Config(dir.path()));
    (void)catalog.Create("terrain", kTerrainGeometry, {});
    WriteBits(catalog, "terrain", 4, 4, "110000011");
    const auto handle = catalog.Find("terrain");
#ifdef _WIN32
    _putenv_s("CHUNKDB_FAILPOINT_TABLE_FENCE_ALLOC_FAIL_ONCE", "1");
#else
    setenv("CHUNKDB_FAILPOINT_TABLE_FENCE_ALLOC_FAIL_ONCE", "1", 1);
#endif
    bool failed = false;
    try {
        catalog.Drop("terrain");
    } catch (const std::bad_alloc&) {
        failed = true;
    }
    assert(failed);
    // Not left busy: commands on it would wait until a restart.
    assert(!chunkdb::FeedTestAccess::WaitLingerDraining(*handle, std::chrono::milliseconds(0)));
    assert(catalog.Find("terrain") == handle);
    assert(!catalog.Fence("terrain"));
    assert(ReadBits(catalog, "terrain", 4, 4) == "110000011");
    catalog.Drop("terrain");
    assert(catalog.Find("terrain") == nullptr);
    assert(!std::filesystem::exists(dir.path() / "tables" / "terrain"));
}

// TABLESET changes only the options it names.
void TestOptionUpdatesArePatches() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-patch");
    TableCatalog catalog(Config(dir.path()));
    (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
    chunkdb::TableOptionsUpdate first;
    first.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    chunkdb::TableOptionsUpdate second;
    second.checkpoint_update_interval = 5;
    assert(second.ApplyTo(TableOptions{}).durability_mode == chunkdb::DurabilityMode::kRelaxed);
    catalog.SetOptions("default", first);
    catalog.SetOptions("default", second);
    const auto options = catalog.Find("default")->Info().options;
    assert(options.durability_mode == chunkdb::DurabilityMode::kFsyncWal);
    assert(options.checkpoint_update_interval == 5U);
    assert(chunkdb::TableOptionsUpdate{}.empty());
}

void TestSetOptions() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-set");
    {
        TableCatalog catalog(Config(dir.path()));
        (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
        WriteBits(catalog, "default", 2, 2, "0011");
        TableOptions options;
        options.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
        options.checkpoint_update_interval = 3;
        options.checkpoint_wal_bytes = 4096;
        options.wal_group_commit_updates = 2;
        options.checkpoint_compression = chunkdb::CheckpointCompression::kZrle;
        const auto handle = catalog.Find("default");
        catalog.SetOptions("default", options);
        // The handle a connection holds keeps working, on the reopened store.
        auto lease = handle->Acquire();
        assert(lease.has_value());
        assert(lease->store().durability_mode() == chunkdb::DurabilityMode::kFsyncCheckpoint);
        assert(lease->store().checkpoint_compression() == chunkdb::CheckpointCompression::kZrle);
        assert(lease->store().GetBlockBits(2, 2) == "0011");
        lease->store().SetBlockBits(2, 3, "1100");
        assert(Contains(ErrorOf([&] {
                            TableOptions invalid;
                            invalid.checkpoint_update_interval = 0;
                            catalog.SetOptions("default", invalid);
                        }),
                        "checkpoint_updates"));
        bool not_found = false;
        try {
            catalog.SetOptions("missing", options);
        } catch (const chunkdb::TableNotFoundError&) {
            not_found = true;
        }
        assert(not_found);
    }
    TableCatalog reopened(Config(dir.path()));
    const auto info = reopened.Find("default")->Info();
    assert(info.options.durability_mode == chunkdb::DurabilityMode::kFsyncCheckpoint);
    assert(info.options.checkpoint_update_interval == 3U);
    assert(info.options.checkpoint_wal_bytes == 4096U);
    assert(info.options.wal_group_commit_updates == 2U);
    assert(info.options.checkpoint_compression == chunkdb::CheckpointCompression::kZrle);
    assert(ReadBits(reopened, "default", 2, 2) == "0011");
    assert(ReadBits(reopened, "default", 2, 3) == "1100");
}

void TestPersistedOptionFlags() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-flags");
    auto config = Config(dir.path());
    // Explicit durability/checkpoint flags must match every stored table.
    {
        TableCatalog catalog(config);
        (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
        TableOptions sky;
        sky.checkpoint_update_interval = 64;
        (void)catalog.Create("sky", kTerrainGeometry, sky);
    }
    const auto before = Names(dir.path() / "tables" / "sky");
    config.default_options.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    config.default_options.checkpoint_update_interval = 7;
    config.default_option_fields =
        chunkdb::kOptionFieldDurabilityMode | chunkdb::kOptionFieldCheckpointUpdates;
    const auto refused = ErrorOf([&] { TableCatalog catalog(config); });
    assert(Contains(refused, "--durability fsync-wal (table 'default' stores relaxed)"));
    assert(Contains(refused, "--durability fsync-wal (table 'sky' stores relaxed)"));
    assert(Contains(refused, "--checkpoint-updates 7 (table 'sky' stores 64)"));
    assert(Names(dir.path() / "tables" / "sky") == before);

    // Flags that are not given, or that match, open as usual.
    config.default_options.durability_mode = chunkdb::DurabilityMode::kRelaxed;
    config.default_options.checkpoint_update_interval = 64;
    config.default_option_fields = chunkdb::kOptionFieldDurabilityMode;
    { TableCatalog catalog(config); }
    config.default_option_fields = chunkdb::kOptionFieldCheckpointUpdates;
    assert(Contains(ErrorOf([&] { TableCatalog catalog(config); }),
                    "--checkpoint-updates 64 (table 'default' stores 256)"));
    config.default_option_fields = 0;
    {
        TableCatalog reopened(config);
        assert(reopened.TableCount() == 2U);
        TableOptions durable;
        durable.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
        (void)reopened.Create("safe", kTerrainGeometry, durable);
    }
    // --durability relaxed promises nothing that a synced table lacks; the
    // table keeps its own mode.
    config.default_option_fields = chunkdb::kOptionFieldDurabilityMode;
    {
        TableCatalog relaxed(config);
        assert(relaxed.Find("safe")->Info().options.durability_mode == chunkdb::DurabilityMode::kFsyncWal);
    }
    config.default_options.durability_mode = chunkdb::DurabilityMode::kFsyncCheckpoint;
    assert(Contains(ErrorOf([&] { TableCatalog catalog(config); }),
                    "--durability fsync-checkpoint (table 'safe' stores fsync-wal)"));
}

void TestDirectoryRules() {
    {
        // Something chunkdb writes, without a data-directory manifest.
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-unknown");
        std::filesystem::create_directories(dir.path() / "L_0_0");
        const auto error = ErrorOf([&] { TableCatalog catalog(Config(dir.path())); });
        assert(Contains(error, "has no chunkdb.manifest but holds chunkdb data (found 'L_0_0')"));
        assert(Contains(error, "opens only the 2.0 storage format"));
        // Refused before the writer lock: the directory is not changed.
        assert(Names(dir.path()) == (std::vector<std::string>{"L_0_0"}));
        chunkdb::CatalogConfig read_only = Config(dir.path());
        read_only.access_mode = chunkdb::AccessMode::kReadOnly;
        assert(Contains(ErrorOf([&] { TableCatalog catalog(read_only); }), "opens only the 2.0 storage format"));
        assert(Names(dir.path()) == (std::vector<std::string>{"L_0_0"}));
    }
    {
        // A former single-store layout must be recreated.
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-single-store");
        chunkdb::StoreManifest manifest{
            .features = {.incompat = chunkdb::kFeatureChunkModel},
            .geometry = kDefaultGeometry,
            .store_id = chunkdb::NewStoreId(),
            .options = {},
            .schema = chunkdb::SingleBitsColumnSchema(kDefaultGeometry.block_bits),
        };
        const auto bytes = chunkdb::SerializeStoreManifest(manifest);
        std::ofstream(dir.path() / "chunkdb.manifest", std::ios::binary)
            .write(reinterpret_cast<const char*>(bytes.data()),
                   static_cast<std::streamsize>(bytes.size()));
        const auto error = ErrorOf([&] { TableCatalog catalog(Config(dir.path())); });
        assert(Contains(error, "written in an earlier format"));
        assert(Contains(error, "recreate the data directory"));
    }
    {
        // Entries chunkdb never creates are not chunkdb's.
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-foreign");
        std::filesystem::create_directories(dir.path() / "lost+found");
        std::ofstream(dir.path() / "notes.txt") << "x";
        TableCatalog catalog(Config(dir.path()));
        assert(catalog.TableCount() == 0U);
    }
    {
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-tables-dir");
        { TableCatalog catalog(Config(dir.path())); }
        // An OS metadata file in tables/ is ignored ...
        std::ofstream(dir.path() / "tables" / ".DS_Store") << "x";
        { TableCatalog catalog(Config(dir.path())); }
        // ... but a table directory without a manifest is damage: tables are
        // only ever published complete.
        std::filesystem::create_directories(dir.path() / "tables" / "orphan");
        const auto error = ErrorOf([&] { TableCatalog catalog(Config(dir.path())); });
        assert(Contains(error, "managed table manifest is missing"));
        assert(std::filesystem::is_directory(dir.path() / "tables" / "orphan"));
    }
}

void TestReadOnly() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-read-only");
    auto config = Config(dir.path());
    config.access_mode = chunkdb::AccessMode::kReadOnly;
    assert(Contains(ErrorOf([&] { TableCatalog catalog(config); }), "has no chunkdb.manifest"));
    {
        TableCatalog writer(Config(dir.path()));
        (void)writer.Create("terrain", kTerrainGeometry, {});
        WriteBits(writer, "terrain", 5, 5, "000111000");
    }
    TableCatalog reader(config);
    assert(reader.TableCount() == 1U);
    assert(ReadBits(reader, "terrain", 5, 5) == "000111000");
    {
        // A table the writer drops is not read as an empty one: its
        // generation record, which a writer never removes, is gone.
        TableCatalog writer(Config(dir.path()));
        WriteBits(writer, "terrain", 900, 900, "111111111");
        writer.WalBarrier();
        writer.Drop("terrain");
    }
    const auto terrain = reader.Find("terrain");
    auto lease = terrain->Acquire();
    assert(Contains(ErrorOf([&] { (void)lease->store().GetBlockBits(900, 900); }),
                    "disappeared after the store was opened"));
    assert(Contains(ErrorOf([&] { (void)lease->store().ScanPopulatedChunks(false, {}, 10); }),
                    "the table was dropped"));
    lease.reset();
    {
        // Created again under the same name it is another table: the reader
        // still fails instead of reading the new, empty one.
        TableCatalog writer(Config(dir.path()));
        (void)writer.Create("terrain", kTerrainGeometry, {});
        WriteBits(writer, "terrain", 5, 5, "111000111");
    }
    {
        auto again = terrain->Acquire();
        // The reader kept chunk (5, 5) of the dropped table, and the new table
        // may repeat its snapshot generation: the copy is not served.
        assert(Contains(ErrorOf([&] { (void)again->store().GetBlockBits(5, 5); }), "the table was dropped"));
        assert(Contains(ErrorOf([&] { (void)again->store().GetBlockBits(3000, 3000); }), "the table was dropped"));
        assert(Contains(ErrorOf([&] { (void)again->store().ScanPopulatedChunks(false, {}, 10); }),
                        "the table was dropped"));
    }
    assert(Contains(ErrorOf([&] { (void)reader.Create("x", kTerrainGeometry, {}); }),
                    "read-only"));
    assert(Contains(ErrorOf([&] { reader.Drop("terrain"); }), "read-only"));
    assert(Contains(ErrorOf([&] { reader.SetOptions("terrain", TableOptions{}); }), "read-only"));
}

void TestSingleWriter() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-lock");
    TableCatalog writer(Config(dir.path()));
    (void)chunkdb::test::CreateBitsTable(writer, kDefaultGeometry);
    assert(Contains(ErrorOf([&] { TableCatalog second(Config(dir.path())); }),
                    "already has an active writer"));
    // The tables are not separately lockable: their stores never take the
    // process writer lock. Each table keeps only its snapshot ownership lock.
    assert(!std::filesystem::exists(dir.path() / "tables" / "default" / ".chunkdb.lock" / "writer.lock"));
    assert(std::filesystem::exists(dir.path() / "tables" / "default" / ".chunkdb.lock" / "snapshot.writer"));
    // An isolated catalog table has no checked directory admission, even if
    // its path or an alias resolves to the existing writer's table.
    chunkdb::StoreConfig store_config;
    store_config.geometry = kDefaultGeometry;
    store_config.data_dir = dir.path() / "tables" / "default";
    const auto manifest = chunkdb::LoadFile(chunkdb::StoreManifestPath(store_config.data_dir));
    const auto inventory = chunkdb::LoadFile(store_config.data_dir / chunkdb::kChunkIndexFileName);
    assert(Contains(ErrorOf([&] { chunkdb::ChunkStore store(store_config); }),
                    "catalog-owned table requires its checked directory admission"));
    // The same through other names for that directory.
    std::vector<std::filesystem::path> aliases = {dir.path() / "tables" / "." / "default"};
    if (std::filesystem::exists(dir.path() / "TABLES")) {  // case-insensitive file system
        aliases.push_back(dir.path() / "TABLES" / "default");
    }
#ifndef _WIN32
    std::filesystem::create_directory_symlink(dir.path() / "tables" / "default", dir.path() / "alias");
    aliases.push_back(dir.path() / "alias");
#endif
    for (const auto& alias : aliases) {
        store_config.data_dir = alias;
        assert(Contains(ErrorOf([&] { chunkdb::ChunkStore store(store_config); }),
                        "catalog-owned table requires its checked directory admission"));
        assert(chunkdb::LoadFile(chunkdb::StoreManifestPath(store_config.data_dir)) == manifest);
        assert(chunkdb::LoadFile(store_config.data_dir / chunkdb::kChunkIndexFileName) == inventory);
        assert(!std::filesystem::exists(store_config.data_dir / ".chunkdb.lock/writer.lock"));
    }
}

// One cache budget for all tables: a busy table takes the memory an idle one
// does not use.
void TestSharedCacheBudget() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-cache");
    auto config = Config(dir.path());
    config.max_loaded_chunks = 750;  // evicts 256 chunks when exceeded
    TableCatalog catalog(config);
    (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
    (void)catalog.Create("hot", kTerrainGeometry, {});
    const auto& geometry = kDefaultGeometry;
    const auto& hot_geometry = kTerrainGeometry;
    {
        auto cold = catalog.Find("default")->Acquire();
        for (std::int64_t i = 0; i < 600; ++i) {
            cold->store().SetBlockBits(i * geometry.chunk_width_blocks, 0, "0001");
        }
        assert(cold->store().ApproxLoadedChunkCount() == 600U);
    }
    auto hot = catalog.Find("hot")->Acquire();
    // The hot set fits by itself but pushes the combined set over the budget.
    for (std::int64_t i = 0; i < 300; ++i) {
        hot->store().SetBlockBits(i * hot_geometry.chunk_width_blocks, 0, "000000001");
    }
    const auto resources = catalog.resources();
    assert(resources->LoadedChunkCount() <= 750U);
    assert(hot->store().ApproxLoadedChunkCount() == 300U);
    {
        auto cold = catalog.Find("default")->Acquire();
        const auto cold_loaded = cold->store().ApproxLoadedChunkCount();
        assert(cold_loaded < 600U);
        assert(cold_loaded + 300U == resources->LoadedChunkCount());
        // Evicted chunks were flushed, not lost.
        for (std::int64_t i = 0; i < 600; i += 37) {
            assert(cold->store().GetBlockBits(i * geometry.chunk_width_blocks, 0) == "0001");
        }
    }
    // A dropped table's chunks leave the shared count with it.
    hot.reset();
    const auto before = resources->LoadedChunkCount();
    catalog.Drop("hot");
    assert(resources->LoadedChunkCount() == before - 300U);
}

// File descriptors belong to the process: one stream budget for all tables.
void TestSharedWalStreamBudget() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-streams");
    auto config = Config(dir.path());
    config.max_open_wal_streams = 4;
    config.default_options.wal_group_commit_updates = 1;
    TableCatalog catalog(config);
    (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
    (void)catalog.Create("other", kTerrainGeometry, config.default_options);
    const auto resources = catalog.resources();
    {
        auto lease = catalog.Find("default")->Acquire();
        for (std::int64_t i = 0; i < 4; ++i) {
            lease->store().SetBlockBits(i * kDefaultGeometry.chunk_width_blocks, 0, "0101");
        }
        assert(lease->store().OpenWalStreamCountForTests() == 4U);
    }
    {
        auto lease = catalog.Find("other")->Acquire();
        for (std::int64_t i = 0; i < 3; ++i) {
            lease->store().SetBlockBits(i * kTerrainGeometry.chunk_width_blocks, 0, "010101010");
        }
        assert(lease->store().OpenWalStreamCountForTests() == 3U);
    }
    assert(resources->OpenWalStreamCount() <= 4U);
    {
        auto lease = catalog.Find("default")->Acquire();
        assert(lease->store().OpenWalStreamCountForTests() == 1U);
    }
    catalog.Drop("other");
    assert(resources->OpenWalStreamCount() == 1U);
}

// Streams opened concurrently by several tables stay within the shared cap.
void TestSharedWalStreamCapUnderConcurrency() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-streams-concurrent");
    auto config = Config(dir.path());
    config.max_open_wal_streams = 3;
    config.default_options.wal_group_commit_updates = 1;
    TableCatalog catalog(config);
    (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
    for (const auto* name : {"a", "b", "c"}) {
        (void)catalog.Create(name, kDefaultGeometry, config.default_options);
    }
    const auto resources = catalog.resources();
    std::atomic<bool> done{false};
    std::atomic<std::size_t> peak{0};
    std::thread sampler([&] {
        while (!done.load()) {
            const auto open = resources->OpenWalStreamCount();
            if (open > peak.load()) {
                peak.store(open);
            }
        }
    });
    std::vector<std::thread> writers;
    for (const auto* name : {"default", "a", "b", "c"}) {
        writers.emplace_back([&, name] {
            const auto table = catalog.Find(name);
            for (std::int64_t i = 0; i < 60; ++i) {
                auto lease = table->Acquire();
                lease->store().SetBlockBits(i * kDefaultGeometry.chunk_width_blocks, 0, "1001");
            }
        });
    }
    for (auto& writer : writers) {
        writer.join();
    }
    done.store(true);
    sampler.join();
    assert(peak.load() <= 3U);
    for (const auto* name : {"default", "a", "b", "c"}) {
        assert(ReadBits(catalog, name, 59 * kDefaultGeometry.chunk_width_blocks, 0) == "1001");
    }
}

void TestWalBarrierCoversAllTables() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-barrier");
    TableCatalog catalog(Config(dir.path()));
    (void)chunkdb::test::CreateBitsTable(catalog, kDefaultGeometry);
    (void)catalog.Create("second", kTerrainGeometry, {});
    WriteBits(catalog, "default", 0, 0, "1111");
    WriteBits(catalog, "second", 0, 0, "111111111");
    catalog.WalBarrier();
    for (const auto& name : {"default", "second"}) {
        auto lease = catalog.Find(name)->Acquire();
        assert(lease->store().RuntimeStats().wal_barriers == 1U);
    }
}

void TestWalBarriersRunInParallelAndReleaseFinishedLeases() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-parallel-barriers");
    auto config = Config(dir.path());
    config.maintenance_workers = 2U;
    TableCatalog catalog(config);
    auto alpha = catalog.Create("alpha", kDefaultGeometry, {});
    auto beta = catalog.Create("beta", kDefaultGeometry, {});
    auto alpha_lease = alpha->Acquire();
    auto beta_lease = beta->Acquire();
    auto* first = &alpha_lease->store();
    auto* second = &beta_lease->store();
    first->ArmBarrierBeforeDrainPauseForTests();
    second->ArmBarrierBeforeDrainPauseForTests();
    alpha_lease.reset();
    beta_lease.reset();
    auto flush = std::async(std::launch::async, [&] { catalog.WalBarrier(); });
    assert(first->WaitForBarrierBeforeDrainForTests());
    assert(second->WaitForBarrierBeforeDrainForTests());
    auto drop = std::async(std::launch::async, [&] { catalog.Drop("alpha"); });
    first->ResumeBarrierBeforeDrainForTests();
    assert(drop.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    drop.get();
    assert(catalog.Find("alpha") == nullptr);
    second->ResumeBarrierBeforeDrainForTests();
    assert(flush.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    flush.get();
    assert(beta->Acquire()->store().RuntimeStats().wal_barriers == 1U);
}

// Crash boundaries: a child process opens the catalog with one failpoint
// armed and dies there (exit code 86).
int RunCrashChild(const std::filesystem::path& data_dir, const std::string& action) {
    CatalogConfig config = Config(data_dir);
    TableCatalog catalog(config);
    if (action == "create") {
        (void)catalog.Create("terrain", kTerrainGeometry, {});
    } else if (action == "drop") {
        catalog.Drop("terrain");
    }
    return 0;
}

void RunChild(const std::string& executable, const std::filesystem::path& data_dir,
              const std::string& action, const char* failpoint) {
    std::string command = "\"" + executable + "\" --crash-child \"" + data_dir.string() + "\" " +
                          action;
#ifdef _WIN32
    _putenv_s(failpoint, "1");
    command = "\"" + command + "\"";
#else
    setenv(failpoint, "1", 1);
#endif
    const int status = std::system(command.c_str());
#ifdef _WIN32
    _putenv_s(failpoint, "");
    assert(status == 86);
#else
    unsetenv(failpoint);
    assert(status != -1 && WIFEXITED(status) && WEXITSTATUS(status) == 86);
#endif
}

void TestCrashBoundaries(const std::string& executable) {
    {
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-crash-manifest-before");
        RunChild(executable, dir.path(), "open",
                 "CHUNKDB_FAILPOINT_CRASH_DATA_DIR_MANIFEST_BEFORE_PUBLISH_ONCE");
        assert(!std::filesystem::exists(dir.path() / "chunkdb.manifest"));
        TableCatalog catalog(Config(dir.path()));
        assert(catalog.TableCount() == 0U);
        for (const auto& name : Names(dir.path())) {
            assert(name.rfind("chunkdb.manifest.tmp.", 0) != 0);
        }
    }
    {
        // Publishing the data-directory manifest does not create a table.
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-crash-manifest-after");
        RunChild(executable, dir.path(), "open",
                 "CHUNKDB_FAILPOINT_CRASH_DATA_DIR_MANIFEST_AFTER_PUBLISH_ONCE");
        assert(std::filesystem::exists(dir.path() / "chunkdb.manifest"));
        assert(!std::filesystem::exists(dir.path() / "tables"));
        TableCatalog catalog(Config(dir.path()));
        assert(catalog.Find("default") == nullptr);
        assert(catalog.TableCount() == 0U);
    }
    {
        // Before the rename: no table, and the staging leftover goes away.
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-crash-create-before");
        { TableCatalog catalog(Config(dir.path())); }
        RunChild(executable, dir.path(), "create",
                 "CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_BEFORE_PUBLISH_ONCE");
        assert(!std::filesystem::exists(dir.path() / "tables" / "terrain"));
        assert(Names(dir.path() / ".chunkdb.staging").size() == 1U);
        TableCatalog catalog(Config(dir.path()));
        assert(catalog.Find("terrain") == nullptr);
        assert(Names(dir.path() / ".chunkdb.staging").empty());
        (void)catalog.Create("terrain", kTerrainGeometry, {});
    }
    {
        // After the rename: the complete table.
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-crash-create-after");
        { TableCatalog catalog(Config(dir.path())); }
        RunChild(executable, dir.path(), "create",
                 "CHUNKDB_FAILPOINT_CRASH_TABLE_CREATE_AFTER_PUBLISH_ONCE");
        const auto table_dir = dir.path() / "tables" / "terrain";
        assert((Names(table_dir) == std::vector<std::string>{"chunkdb.index", "table.manifest"}));
        const auto manifest = chunkdb::ReadStoreManifest(table_dir);
        assert(manifest && manifest->chunk_schema);
        const chunkdb::Geometry geometry(manifest->geometry, manifest->schema, *manifest->chunk_schema);
        std::ifstream inventory(table_dir / "chunkdb.index", std::ios::binary);
        unsigned members = 0;
        const auto header = chunkdb::ReadIndexInventory(inventory, std::filesystem::file_size(table_dir / "chunkdb.index"),
            geometry, manifest->store_id, [&](const auto&) { ++members; });
        assert(header.table_id == manifest->store_id && header.dims == geometry.dims() && header.generation == 1U &&
            header.count == 0U && members == 0U && !header.compaction_pending && header.compaction_through == 0U &&
            header.retained_deletion_floor == 0U);
        TableCatalog catalog(Config(dir.path()));
        const auto terrain = catalog.Find("terrain");
        assert(terrain != nullptr);
        assert(chunkdb::SameGeometry(terrain->geometry().config(), kTerrainGeometry));
        WriteBits(catalog, "terrain", 1, 2, "100000001");
        assert(ReadBits(catalog, "terrain", 1, 2) == "100000001");
    }
    {
        // After the drop's rename (its commit point): the table is gone and
        // its leftovers are removed at the next start.
        chunkdb::test::ScopedTempDir dir("chunkdb-catalog-crash-drop");
        {
            TableCatalog catalog(Config(dir.path()));
            (void)catalog.Create("terrain", kTerrainGeometry, {});
            WriteBits(catalog, "terrain", 1, 2, "100000001");
        }
        RunChild(executable, dir.path(), "drop",
                 "CHUNKDB_FAILPOINT_CRASH_TABLE_DROP_AFTER_RENAME_ONCE");
        assert(!std::filesystem::exists(dir.path() / "tables" / "terrain"));
        assert(Names(dir.path() / ".chunkdb.dropped").size() == 1U);
        TableCatalog catalog(Config(dir.path()));
        assert(catalog.Find("terrain") == nullptr);
        assert(Names(dir.path() / ".chunkdb.dropped").empty());
    }
}

}  // namespace

void SetFailpoint(const char* name) {
#ifdef _WIN32
    _putenv_s(name, "1");
#else
    setenv(name, "1", 1);
#endif
}

void ClearFailpoint(const char* name) {
#ifdef _WIN32
    _putenv_s(name, "");
#else
    unsetenv(name);
#endif
}

void TestParallelBarrierFailureStillFlushesOtherTables() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-barrier-failure");
    auto config = Config(dir.path());
    // Consume the existing process-wide failure hook on one worker.
    config.maintenance_workers = 1U;
    TableCatalog catalog(config);
    auto first = catalog.Create("alpha", kDefaultGeometry, {});
    auto second = catalog.Create("beta", kDefaultGeometry, {});
    WriteBits(catalog, "alpha", 0, 0, "1111");
    WriteBits(catalog, "beta", 0, 0, "1001");
    SetFailpoint("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE");
    const auto error = ErrorOf([&] { catalog.WalBarrier(); });
    ClearFailpoint("CHUNKDB_FAILPOINT_BARRIER_FSYNC_EIO_ONCE");
    assert(Contains(error, "injected barrier fsync failure"));
    const auto barriers = [&] {
        return first->Acquire()->store().RuntimeStats().wal_barriers +
            second->Acquire()->store().RuntimeStats().wal_barriers;
    };
    assert(barriers() == 1U);
    assert(Contains(ErrorOf([&] { catalog.WalBarrier(); }), "fail-closed"));
    assert(barriers() == 2U);
    assert(catalog.Fence("alpha") && !catalog.Fence("beta"));
    assert(ReadBits(catalog, "alpha", 0, 0) == "1111");
    catalog.RecoverTable("alpha");
    catalog.WalBarrier();
}

// Holds the single maintenance worker after the next turn it ends.
std::atomic<bool> turn_end_pause_armed{false};
std::promise<void> turn_end_paused;
std::shared_future<void> turn_end_released;

void PauseAfterTurnEnd() {
    if (!turn_end_pause_armed.exchange(false)) return;
    turn_end_paused.set_value();
    turn_end_released.wait();
}

// A table dropped during FLUSH WAL belongs to its last owner once the barrier
// returns: the worker that ran its barrier keeps no reference to it, and the
// catalog can then close while that worker is still busy.
void TestWalBarrierLeavesNoDroppedTableOnWorker() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-barrier-drop-close");
    auto config = Config(dir.path());
    config.maintenance_workers = 1U;
    config.background_maintenance = true;
    auto catalog = std::make_unique<TableCatalog>(config);
    catalog->Create("alpha", kDefaultGeometry, {});
    auto beta = catalog->Create("beta", kDefaultGeometry, {});
    WriteBits(*catalog, "alpha", 0, 0, "1111");
    WriteBits(*catalog, "beta", 0, 0, "1001");
    const std::weak_ptr<chunkdb::Table> dropped = beta;
    chunkdb::ChunkStore* store = nullptr;
    {
        auto lease = beta->Acquire();
        store = &lease->store();
        store->ArmBarrierBeforeDrainPauseForTests();
    }
    std::promise<void> release;
    turn_end_paused = std::promise<void>();
    turn_end_released = release.get_future().share();
    chunkdb::MaintenancePool::SetTurnEndHookForTests(&PauseAfterTurnEnd);
    // One worker runs alpha's barrier and then beta's, which pauses.
    auto flush = std::async(std::launch::async, [&] { catalog->WalBarrier(); });
    assert(store->WaitForBarrierBeforeDrainForTests());
    turn_end_pause_armed = true;
    auto drop = std::async(std::launch::async, [&] { catalog->Drop("beta"); });
    store->ResumeBarrierBeforeDrainForTests();
    assert(turn_end_paused.get_future().wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    assert(flush.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    flush.get();
    assert(drop.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    drop.get();
    beta.reset();
    assert(dropped.expired());
    auto close = std::async(std::launch::async, [&] { catalog.reset(); });
    release.set_value();
    assert(close.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    close.get();
    chunkdb::MaintenancePool::SetTurnEndHookForTests(nullptr);
}

// TABLESET and a failed TABLEDROP replace the table's store. Acknowledged
// writes still in a group-commit batch are flushed first (a failed drain
// leaves the original store serving), and what the old store wrote
// without a sync is still synced by the next WALFLUSH.
void TestReopenKeepsAcknowledgedWrites() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-reopen-batch");
    TableOptions options;
    options.durability_mode = chunkdb::DurabilityMode::kRelaxed;
    options.wal_group_commit_updates = 100;
    {
        TableCatalog catalog(Config(dir.path()));
        (void)catalog.Create("t", kDefaultGeometry, options);
        WriteBits(catalog, "t", 0, 0, "0011");  // batch only
        chunkdb::TableOptionsUpdate interval;
        interval.checkpoint_update_interval = 50;
        SetFailpoint("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE");
        assert(Contains(ErrorOf([&] { catalog.SetOptions("t", interval); }), "injected WAL open failure"));
        ClearFailpoint("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE");
        assert(catalog.Find("t")->Info().options.checkpoint_update_interval != 50U);
        assert(ReadBits(catalog, "t", 0, 0) == "0011");

        // The old store hands its unsynced files over instead of syncing
        // them while the table is exclusive: the failpoint stays armed.
        SetFailpoint("CHUNKDB_FAILPOINT_BARRIER_SYNC_FAIL_ONCE");
        catalog.SetOptions("t", interval);
        const char* armed = std::getenv("CHUNKDB_FAILPOINT_BARRIER_SYNC_FAIL_ONCE");
        assert(armed != nullptr && armed[0] != '\0');
        ClearFailpoint("CHUNKDB_FAILPOINT_BARRIER_SYNC_FAIL_ONCE");
        assert(catalog.Find("t")->Info().options.checkpoint_update_interval == 50U);
        {
            auto lease = catalog.Find("t")->Acquire();
            assert(lease->store().UnsyncedTrackedCountForTests() > 0U);
        }
        catalog.WalBarrier();
        {
            auto lease = catalog.Find("t")->Acquire();
            assert(lease->store().UnsyncedTrackedCountForTests() == 0U);
        }

        // A drop that fails after its flush reopens the table, which keeps
        // the batched write and what the flush wrote without a sync.
        WriteBits(catalog, "t", 1, 0, "0101");  // batch only
        SetFailpoint("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE");
        assert(Contains(ErrorOf([&] { catalog.Drop("t"); }), "injected failure before moving a dropped table"));
        ClearFailpoint("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE");
        {
            auto lease = catalog.Find("t")->Acquire();
            assert(lease->store().UnsyncedTrackedCountForTests() > 0U);
            assert(lease->store().GetBlockBits(1, 0) == "0101");
        }
    }
    {
        TableCatalog catalog(Config(dir.path()));
        assert(ReadBits(catalog, "t", 0, 0) == "0011");
        assert(ReadBits(catalog, "t", 1, 0) == "0101");
        // A fresh chunk has no WAL. Closing on the first failure would lose
        // the batch if the close drain and the directory move both failed.
        WriteBits(catalog, "t", 8, 0, "1111");
        SetFailpoint("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE");
        SetFailpoint("CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE");
        SetFailpoint("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE");
        const auto failure = ErrorOf([&] { catalog.Drop("t"); });
        ClearFailpoint("CHUNKDB_FAILPOINT_WAL_OPEN_ONCE");
        assert(ReadBits(catalog, "t", 8, 0) == "1111");
        assert(Contains(failure, "injected WAL open failure"));
        assert(Contains(ErrorOf([&] { catalog.Drop("t"); }), "injected WAL failure after open"));
        ClearFailpoint("CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE");
        assert(ReadBits(catalog, "t", 8, 0) == "1111");
        assert(Contains(ErrorOf([&] { catalog.Drop("t"); }), "injected failure before moving a dropped table"));
        ClearFailpoint("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE");
        catalog.WalBarrier();
    }
    {
        TableCatalog catalog(Config(dir.path()));
        assert(ReadBits(catalog, "t", 8, 0) == "1111");
        // A failed repair of the drain fences the store. This drop is
        // refused with a definite outcome, and the fenced table can go.
        WriteBits(catalog, "t", 64, 0, "1111");
        SetFailpoint("CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE");
        SetFailpoint("CHUNKDB_FAILPOINT_WAL_REMOVE_FAIL_ONCE");
        const auto refused = ErrorOf([&] { catalog.Drop("t"); });
        ClearFailpoint("CHUNKDB_FAILPOINT_WAL_AFTER_OPEN_FAIL_ONCE");
        ClearFailpoint("CHUNKDB_FAILPOINT_WAL_REMOVE_FAIL_ONCE");
        assert(refused.starts_with("table 't' was not dropped: "));
        assert(catalog.Find("t") != nullptr);
        catalog.Drop("t");
        assert(catalog.Find("t") == nullptr);
    }
}

// TABLESET refuses a table that failed closed: its memory holds state its
// files lack, which a reopened store would not have. TABLEDROP still works.
void TestSetOptionsRefusesFailClosedTable(bool shared_log) {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-fail-closed");
    auto config = Config(dir.path());
    config.shared_durability_log_for_new_tables = shared_log;
    TableCatalog catalog(config);
    TableOptions options;
    options.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    (void)catalog.Create("p", kDefaultGeometry, options);
    WriteBits(catalog, "p", 0, 0, "0001");
    const auto* sync_failure = shared_log ? "CHUNKDB_FAILPOINT_SHARED_LOG_SYNC_FAIL_ONCE" :
        "CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE";
    SetFailpoint(sync_failure);
    SetFailpoint("CHUNKDB_FAILPOINT_WAL_RESIZE_FAIL_ONCE");
    assert(!ErrorOf([&] { WriteBits(catalog, "p", 0, 0, "0010"); }).empty());
    ClearFailpoint(sync_failure);
    ClearFailpoint("CHUNKDB_FAILPOINT_WAL_RESIZE_FAIL_ONCE");
    chunkdb::TableOptionsUpdate interval;
    interval.checkpoint_update_interval = 50;
    assert(Contains(ErrorOf([&] { catalog.SetOptions("p", interval); }), "fail-closed"));
    bool callback_ran = false;
    assert(Contains(ErrorOf([&] {
        (void)catalog.ChangeColumnsIfNeeded("p", [&](const chunkdb::TableSchema&) {
            callback_ran = true;
            return std::optional<chunkdb::TableSchema>{};
        });
    }), "fail-closed"));
    assert(!callback_ran);
    assert(ReadBits(catalog, "p", 0, 0) == "0001");
    catalog.Drop("p");
    assert(catalog.Find("p") == nullptr);
}

void TestFailedDropCannotReopenAfterSyncError(bool shared_log) {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-fenced-drop");
    auto config = Config(dir.path());
    config.shared_durability_log_for_new_tables = shared_log;
    TableCatalog catalog(config);
    TableOptions options;
    options.durability_mode = chunkdb::DurabilityMode::kFsyncWal;
    (void)catalog.Create("p", kDefaultGeometry, options);
    WriteBits(catalog, "p", 0, 0, "0001");
    const auto* sync_failure = shared_log ? "CHUNKDB_FAILPOINT_SHARED_LOG_SYNC_FAIL_ONCE" :
        "CHUNKDB_FAILPOINT_WAL_BATCH_FSYNC_EIO_ONCE";
    SetFailpoint(sync_failure);
    assert(!ErrorOf([&] { WriteBits(catalog, "p", 0, 0, "0010"); }).empty());
    ClearFailpoint(sync_failure);
    SetFailpoint("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE");
    assert(!ErrorOf([&] { catalog.Drop("p"); }).empty());
    ClearFailpoint("CHUNKDB_FAILPOINT_TABLE_DROP_RENAME_FAIL_ONCE");
    assert(catalog.Fence("p") && !catalog.Find("p"));
    catalog.RecoverTable("p");
    assert(ReadBits(catalog, "p", 0, 0) == "0001");
}

void TestSnapshotCloseSyncFailureFencesManifestReopen() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-close-sync");
    TableCatalog catalog(Config(dir.path()));
    (void)catalog.Create("p", kDefaultGeometry, {});
    const auto table_dir = std::filesystem::weakly_canonical(dir.path() / "tables" / "p");
    bool armed = false;
    chunkdb::SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == table_dir && !armed) {
            // The new manifest is already durable. Fail the directory sync
            // of the outgoing store's snapshot session record.
            armed = true;
            SetFailpoint("CHUNKDB_FAILPOINT_FULL_SYNC_DIRECTORY_FAIL_ONCE");
        }
    });
    chunkdb::TableOptionsUpdate update;
    update.checkpoint_update_interval = 50;
    const auto failure = ErrorOf([&] { catalog.SetOptions("p", update); });
    chunkdb::SetDirectorySyncObserverForTests({});
    ClearFailpoint("CHUNKDB_FAILPOINT_FULL_SYNC_DIRECTORY_FAIL_ONCE");
    assert(armed && Contains(failure, "fail-closed"));
    assert(catalog.Fence("p") && !catalog.Find("p"));
    catalog.RecoverTable("p");
    assert(catalog.Find("p")->Info().options.checkpoint_update_interval == 50U);
}

std::uint64_t ChunkVersion(TableCatalog& catalog, const std::string& table) {
    auto lease = catalog.Find(table)->Acquire();
    return lease->store().GetChunkVersion(0, 0);
}

// A table dropped and created again under the same name never reuses a
// version token of the earlier one, also after a restart: a stale IF token
// cannot match the new table's chunk.
void TestRecreatedTableNeverReusesVersionTokens() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-version-floor");
    std::uint64_t highest = 0;
    {
        TableCatalog catalog(Config(dir.path()));
        (void)catalog.Create("t", kDefaultGeometry, {});
        for (const char* bits : {"0001", "0010", "0011"}) {
            WriteBits(catalog, "t", 0, 0, bits);
        }
        highest = ChunkVersion(catalog, "t");
        catalog.Drop("t");
        (void)catalog.Create("t", kDefaultGeometry, {});
        WriteBits(catalog, "t", 0, 0, "0001");
        assert(ChunkVersion(catalog, "t") > highest);
        highest = ChunkVersion(catalog, "t");
        catalog.Drop("t");
    }
    {
        // The floor is in chunkdb.manifest.
        TableCatalog catalog(Config(dir.path()));
        (void)catalog.Create("t", kDefaultGeometry, {});
        WriteBits(catalog, "t", 0, 0, "0001");
        assert(ChunkVersion(catalog, "t") > highest);
        // A drop that cannot record the floor does not happen.
        SetFailpoint("CHUNKDB_FAILPOINT_VERSION_FLOOR_WRITE_FAIL_ONCE");
        assert(Contains(ErrorOf([&] { catalog.Drop("t"); }), "injected version floor write failure"));
        ClearFailpoint("CHUNKDB_FAILPOINT_VERSION_FLOOR_WRITE_FAIL_ONCE");
        assert(ReadBits(catalog, "t", 0, 0) == "0001");
    }
}

// A table whose clock is below the data directory's version floor opens at
// it, with its clock record raised before its first version; its feed still
// continues from just below its old clock, since the skipped versions hold no
// change.
void TestOpenRaisesClockToVersionFloor() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-open-floor");
    std::uint64_t floor = 0;
    {
        TableCatalog catalog(Config(dir.path()));
        (void)catalog.Create("low", kDefaultGeometry, {});
        (void)catalog.Create("high", kDefaultGeometry, {});
        WriteBits(catalog, "high", 0, 0, "0001");
        catalog.Drop("high");
        floor = chunkdb::DataDirVersionFloor(*chunkdb::ReadDataDirManifest(dir.path()));
    }
    std::uint64_t ceiling = 0;
    const auto record = dir.path() / "tables" / "low" / "chunkdb.version";
    assert(chunkdb::TryParseVersionClockRecord(chunkdb::LoadFile(record), &ceiling) && ceiling < floor);
    TableCatalog catalog(Config(dir.path()));
    assert(chunkdb::TryParseVersionClockRecord(chunkdb::LoadFile(record), &ceiling) && ceiling > floor);
    const auto table = catalog.Find("low");
    chunkdb::FeedOptions after;
    after.after = chunkdb::FeedPosition{table->store_id(), 0U};
    auto watch = table->SubscribeFeed(after);
    WriteBits(catalog, "low", 0, 0, "0001");
    const auto version = ChunkVersion(catalog, "low");
    assert(version >= floor);
    const auto change = watch->Next(std::chrono::seconds(5));
    assert(change && change->kind == chunkdb::FeedEntry::Kind::kChange && change->position.revision == version);
}

void TestConditionalCatalogOperations() {
    chunkdb::test::ScopedTempDir dir("chunkdb-catalog-conditional");
    TableCatalog catalog(Config(dir.path()));
    std::barrier start(3);
    std::atomic<unsigned> definitions = 0;
    const auto create = [&] {
        start.arrive_and_wait();
        return catalog.Create("same", [&] {
            ++definitions;
            return chunkdb::TableDefinition{kDefaultGeometry, {}, std::nullopt};
        }, true);
    };
    auto first = std::async(std::launch::async, create);
    auto second = std::async(std::launch::async, create);
    start.arrive_and_wait();
    const auto table = first.get();
    assert(second.get() == table && definitions == 1U);
    const auto before = table->Info();
    assert(catalog.Create("same", []() -> chunkdb::TableDefinition {
        throw std::runtime_error("existing definition must not be evaluated");
    }, true) == table);
    auto invalid = kDefaultGeometry; invalid.block_bits = 0;
    assert(catalog.Create("same", invalid, {}, std::nullopt, true) == table);
    WriteBits(catalog, "same", 0, 0, "1011");
    const auto manifest = chunkdb::LoadFile(dir.path() / "tables/same/table.manifest");
    auto held = table->Acquire();
    const auto* store = &held->store();
    const auto version = held->store().GetChunkVersion(0, 0);
    auto no_op = std::async(std::launch::async, [&] {
        return catalog.ChangeColumnsIfNeeded("same", [](const chunkdb::TableSchema&) {
            return std::optional<chunkdb::TableSchema>{};
        });
    });
    // A no-op may finish while another command keeps this exact store open.
    assert(no_op.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    assert(!no_op.get());
    assert(table->Info().schema == before.schema);
    assert(chunkdb::SameGeometry(table->Info().geometry, before.geometry));
    assert(chunkdb::LoadFile(dir.path() / "tables/same/table.manifest") == manifest);
    assert(&held->store() == store && held->store().GetChunkVersion(0, 0) == version);
    assert(held->store().GetBlockBits(0, 0) == "1011");
    held.reset();
    catalog.ChangeColumns("same", [](const chunkdb::TableSchema& schema) {
        chunkdb::Column column;
        column.name = "extra"; column.type = {chunkdb::ColumnKind::kUnsigned, 8U}; column.nullable = true;
        return chunkdb::AddColumn(schema, column);
    });
    assert(table->Info().schema.version == before.schema.version + 1U);
    catalog.Drop("absent", true);
    catalog.Drop("same", true);
    catalog.Drop("same", true);
    assert(!catalog.Find("same"));
    assert(Contains(ErrorOf([&] { catalog.Drop("same"); }), "does not exist"));
}

int main(int argc, char** argv) {
    if (argc == 4 && std::string(argv[1]) == "--crash-child") {
        return RunCrashChild(argv[2], argv[3]);
    }
    chunkdb::SetLogLevel(chunkdb::LogLevel::kWarn);
    TestConditionalCatalogOperations();
    TestNewDataDirectoryStartsEmpty();
    TestInterruptedOperationsRequireWriterLockForCleanup();
    TestMixedWriterModesCannotRaceTablePublication();
    TestSymlinkedTableEntry();
    TestTablesWithDifferentGeometry();
    TestTableNames();
    TestCreateUndoneWhenNotDurable();
    TestCreateUndoneWhenNotServed();
    TestCreateUndoneBeforeItsLog();
    TestCreateSucceedsWhenItsLogFails();
    TestDrop();
    TestDropWaitsForRunningCommands();
    TestAcquireDuringDropWaitsThenFails();
    TestFailedTableOperationsDoNotHang();
    TestSetOptionsFenceAllocationFailureKeepsTable();
    TestDropFenceAllocationFailureKeepsTable();
    TestOptionUpdatesArePatches();
    TestSetOptions();
    TestPersistedOptionFlags();
    TestDirectoryRules();
    TestReadOnly();
    TestSingleWriter();
    TestSharedCacheBudget();
    TestSharedWalStreamBudget();
    TestSharedWalStreamCapUnderConcurrency();
    TestWalBarrierCoversAllTables();
    TestWalBarriersRunInParallelAndReleaseFinishedLeases();
    TestParallelBarrierFailureStillFlushesOtherTables();
    TestWalBarrierLeavesNoDroppedTableOnWorker();
    TestReopenKeepsAcknowledgedWrites();
    for (const bool shared_log : {false, true}) {
        TestSetOptionsRefusesFailClosedTable(shared_log);
        TestFailedDropCannotReopenAfterSyncError(shared_log);
    }
    TestSnapshotCloseSyncFailureFencesManifestReopen();
    TestRecreatedTableNeverReusesVersionTokens();
    TestOpenRaisesClockToVersionFloor();
    TestCrashBoundaries(argv[0]);
    std::cout << "table catalog tests passed\n";
    return 0;
}
